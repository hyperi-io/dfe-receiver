// Project:   dfe-receiver
// File:      src/server/charged.rs
// Purpose:   Charge a request's body to its reservation as it is read
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The memory of one HTTP or gRPC request, from its first body byte.
//!
//! [`ReserveLayer`] gives a request a reservation on its own task. The body
//! grows it as it arrives, the listener raises it to an estimate before it
//! parses anything, and the pipeline takes it over with the records. A gRPC
//! codec is built with no argument and tonic inflates a message before the
//! codec sees it, so both reach the reservation through the task.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use http::Request;
use hyper::body::{Body, Frame, SizeHint};
use parking_lot::Mutex;
use tokio::task::futures::TaskLocalFuture;
use tonic::Status;

use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::pipeline::reserve::{DEFAULT_CAP, Growth, SMALL};
use crate::pipeline::{PipelineState, Reservation};
use crate::server::estimate::{self, UNCOUNTED};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The message on a retryable answer to a request there is no room for.
const NO_ROOM: &str = "server is overloaded, retry later";

/// The most bytes gzip makes of one.
pub(crate) const GZIP_RATIO: usize = 1032;

/// The compression flag and length ahead of a gRPC message.
const PREFIX: usize = 5;

/// What every request on one listener is charged through.
struct Listener {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    transport: &'static str,
    /// The most a gRPC message may inflate to, `None` for an HTTP listener.
    inflates_to: Option<usize>,
}

/// One request's memory.
#[derive(Clone)]
pub(crate) struct Here {
    listener: Arc<Listener>,
    held: Arc<Mutex<Held>>,
}

#[derive(Default)]
struct Held {
    reservation: Option<Reservation>,
    /// Why the body stopped being read.
    refused: Option<Error>,
}

tokio::task_local! {
    static HERE: Here;
}

impl Here {
    /// Raise what this request holds to `bytes`.
    fn raise(&self, bytes: usize, growth: Growth) -> Result<()> {
        let mut held = self.held.lock();
        let pipeline = &self.listener.pipeline;
        let reservation = held
            .reservation
            .get_or_insert_with(|| pipeline.reservation());
        pipeline.raise(reservation, bytes, growth)
    }

    /// Count a request refused with `e` before any handler counted it, and the
    /// status a gRPC sender gets.
    fn refuse(&self, e: &Error) -> Status {
        let (metrics, transport) = (&self.listener.metrics, self.listener.transport);
        tracing::debug!(transport, error = %e, "Request refused");
        metrics.inc_requests_total(transport);
        count_refusal(metrics, transport, e);
        if e.is_retryable() {
            Status::unavailable(NO_ROOM)
        } else {
            Status::invalid_argument(e.to_string())
        }
    }
}

/// Count a request `transport` already counted as refused with `e`.
pub(crate) fn count_refusal(metrics: &Metrics, transport: &str, e: &Error) {
    metrics.inc_requests_error(transport);
    if e.is_retryable() {
        metrics.record_backpressure();
    }
}

/// The most memory a request on this task may take: [`DEFAULT_CAP`] where no
/// [`ReserveLayer`] named a pipeline.
pub(crate) fn cap_here() -> usize {
    HERE.try_with(|here| here.listener.pipeline.request_cap())
        .unwrap_or(DEFAULT_CAP)
}

/// Hold `bytes` in all for the request on this task, ahead of allocating them.
/// A request that takes no more than [`SMALL`] is charged with its records.
///
/// # Errors
///
/// [`Error::Buffer`], which a sender retries, when there is no room yet, and
/// [`Error::Validation`] when there never will be.
pub(crate) fn hold_here(bytes: usize) -> Result<()> {
    if bytes <= SMALL {
        return Ok(());
    }
    HERE.try_with(|here| here.raise(bytes, Growth::Ahead))
        .unwrap_or(Ok(()))
}

/// [`hold_here`] what parsing `body` is estimated to take, where it's large
/// enough to count.
///
/// # Errors
///
/// As [`hold_here`], and [`Error::Validation`] past the most one request may
/// take.
pub(crate) fn hold_parsed(
    body: &[u8],
    what: &str,
    estimate: impl FnOnce(&[u8]) -> usize,
) -> Result<()> {
    if body.len() <= UNCOUNTED {
        return Ok(());
    }
    hold_here(estimate::admit(estimate(body), what, cap_here())?)
}

/// [`hold_here`] for a gRPC codec, which runs before any handler.
///
/// # Errors
///
/// `UNAVAILABLE` where a sender retries, `INVALID_ARGUMENT` where it doesn't.
pub(crate) fn hold_decoding(bytes: usize) -> std::result::Result<(), Status> {
    hold_here(bytes).map_err(|e| {
        HERE.try_with(|here| here.refuse(&e))
            .unwrap_or_else(|_| Status::unavailable(NO_ROOM))
    })
}

/// Take what the request on this task holds, to hand to `pipeline` with its
/// records.
pub(crate) fn take_here(pipeline: &PipelineState) -> Reservation {
    HERE.try_with(|here| here.held.lock().reservation.take())
        .ok()
        .flatten()
        .unwrap_or_else(|| pipeline.reservation())
}

/// Why the request on this task had its body refused, once.
pub(crate) fn refused_here() -> Option<Error> {
    HERE.try_with(|here| here.held.lock().refused.take())
        .ok()
        .flatten()
}

/// A tower layer that charges each request's memory to `pipeline`.
#[derive(Clone)]
pub(crate) struct ReserveLayer(Arc<Listener>);

impl ReserveLayer {
    /// For any listener but a gRPC one.
    pub(crate) fn new(
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        transport: &'static str,
    ) -> Self {
        Self(Arc::new(Listener {
            pipeline,
            metrics,
            transport,
            inflates_to: None,
        }))
    }

    /// For a gRPC listener that takes messages of at most `max_message_size`.
    pub(crate) fn grpc(
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        transport: &'static str,
        max_message_size: usize,
    ) -> Self {
        Self(Arc::new(Listener {
            pipeline,
            metrics,
            transport,
            inflates_to: Some(max_message_size),
        }))
    }

    /// Run `read` as a request of its own, for a listener that isn't a tower
    /// service. Returns what it read and what it holds.
    pub(crate) fn run<T>(&self, read: impl FnOnce() -> T) -> (T, Reservation) {
        let here = Here {
            listener: Arc::clone(&self.0),
            held: Arc::default(),
        };
        HERE.sync_scope(here, || (read(), take_here(&self.0.pipeline)))
    }
}

impl<S> tower::Layer<S> for ReserveLayer {
    type Service = Reserving<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Reserving {
            inner,
            listener: Arc::clone(&self.0),
        }
    }
}

/// The service [`ReserveLayer`] makes.
#[derive(Clone)]
pub(crate) struct Reserving<S> {
    inner: S,
    listener: Arc<Listener>,
}

impl<S, B> tower::Service<Request<B>> for Reserving<S>
where
    S: tower::Service<Request<ChargedBody<B>>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = TaskLocalFuture<Here, S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        let here = Here {
            listener: Arc::clone(&self.listener),
            held: Arc::default(),
        };
        let request = request.map(|body| ChargedBody {
            body,
            here: here.clone(),
            arrived: 0,
            charged: SMALL,
            frames: 0,
            prefix: [0; PREFIX],
        });
        HERE.scope(here, self.inner.call(request))
    }
}

/// A request body charged to its request's reservation as it is read, in steps
/// past the first [`SMALL`] bytes.
pub(crate) struct ChargedBody<B> {
    body: B,
    here: Here,
    /// Bytes read so far.
    arrived: usize,
    /// Bytes charged for, or let past uncharged.
    charged: usize,
    frames: usize,
    /// The bytes ahead of the first gRPC message, as far as they arrived.
    prefix: [u8; PREFIX],
}

impl<B> ChargedBody<B> {
    fn arrive(&mut self, data: &[u8]) -> Result<()> {
        self.frames += 1;
        let before = self.arrived;
        self.arrived += data.len();
        if let Some(limit) = self.here.listener.inflates_to {
            for (at, &byte) in data.iter().enumerate().take(PREFIX.saturating_sub(before)) {
                self.prefix[before + at] = byte;
            }
            if let Some(inflated) = self.inflates(before, limit) {
                self.charged = self.arrived;
                return self
                    .here
                    .raise(self.arrived.saturating_add(inflated), Growth::Ahead);
            }
        }
        if self.arrived <= self.charged {
            return Ok(());
        }
        self.charged = self.arrived + (self.arrived / 8).max(SMALL);
        self.here.raise(self.charged, Growth::Arrived)
    }

    /// The most the first gRPC message takes to inflate, once the read that
    /// followed `before` bytes completed it. tonic decodes it next, into a
    /// buffer that doubles as it grows.
    fn inflates(&self, before: usize, limit: usize) -> Option<usize> {
        let [compressed, length @ ..] = self.prefix;
        let length = usize::try_from(u32::from_be_bytes(length)).unwrap_or(usize::MAX);
        let end = PREFIX.saturating_add(length);
        (compressed == 1 && before < end && end <= self.arrived).then(|| {
            length
                .saturating_mul(GZIP_RATIO)
                .min(limit)
                .saturating_mul(2)
        })
    }
}

impl<B> Body for ChargedBody<B>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, BoxError>>> {
        let this = self.get_mut();
        let charge = match ready!(Pin::new(&mut this.body).poll_frame(cx)) {
            Some(Ok(frame)) => match frame.data_ref().map(|data| this.arrive(data)) {
                Some(Err(e)) => e,
                Some(Ok(())) | None => return Poll::Ready(Some(Ok(frame))),
            },
            Some(Err(e)) => return Poll::Ready(Some(Err(e.into()))),
            // An extractor copies a body of several frames into one buffer.
            None if this.frames > 1 && this.arrived > SMALL => {
                match this.here.raise(2 * this.arrived, Growth::Ahead) {
                    Ok(()) => return Poll::Ready(None),
                    Err(e) => e,
                }
            }
            None => return Poll::Ready(None),
        };
        let answer = this.here.refuse(&charge);
        this.here.held.lock().refused = Some(charge);
        Poll::Ready(Some(Err(answer.into())))
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::VecDeque;
    use std::convert::Infallible;
    use std::future::poll_fn;
    use std::time::Duration;

    use axum::http::StatusCode;
    use axum::http::header::{CONTENT_LENGTH, RETRY_AFTER};
    use tonic::Code;
    use tonic::codec::Codec;
    use tower::{Layer, Service};

    use super::*;
    use crate::pipeline::reserve::tests::pipeline;
    use crate::server::budget::{BudgetCodec, Budgeted, admit};
    use crate::server::grpc::pb::vector::PushEventsRequest as Push;

    const KB: usize = 1024;

    /// A body that arrives in these frames.
    struct Frames(VecDeque<Bytes>);

    impl Frames {
        fn of(sizes: &[usize]) -> Self {
            Self(sizes.iter().map(|&n| Bytes::from(vec![b'x'; n])).collect())
        }
    }

    impl Body for Frames {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<std::result::Result<Frame<Bytes>, Infallible>>> {
            Poll::Ready(self.0.pop_front().map(|data| Ok(Frame::data(data))))
        }
    }

    /// What `pipeline` has reserved after each read of `body`, its end the last
    /// of them, and the error that stopped it.
    async fn reserved_as_read(
        pipeline: &Arc<PipelineState>,
        layer: &ReserveLayer,
        body: Frames,
    ) -> (Vec<u64>, Option<Status>) {
        let mut service = layer.layer(tower::service_fn(|request: Request<_>| async move {
            let mut body: ChargedBody<Frames> = request.into_body();
            let (mut reserved, mut more) = (Vec::new(), true);
            while more {
                match poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                    Some(Err(e)) => {
                        return Ok((reserved, Some(*e.downcast::<Status>().unwrap())));
                    }
                    frame => more = frame.is_some(),
                }
                reserved.push(pipeline.memory_guard().reserved_bytes());
            }
            Ok::<_, Infallible>((reserved, None))
        }));
        let read = service.call(Request::new(body)).await.unwrap();
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 0, "given back");
        read
    }

    fn http(pipeline: &Arc<PipelineState>) -> ReserveLayer {
        ReserveLayer::new(Arc::clone(pipeline), Arc::default(), "http")
    }

    /// A small body is never charged, and a larger one is charged for no less
    /// than has arrived, in few steps, and for its copy at the end.
    #[tokio::test]
    async fn a_body_is_charged_as_it_arrives() {
        let pipeline = Arc::new(pipeline(64 << 20, 0).await);
        let layer = http(&pipeline);

        let small = Frames::of(&[SMALL / 2, SMALL / 2]);
        assert_eq!(
            reserved_as_read(&pipeline, &layer, small).await.0,
            [0, 0, 0]
        );
        let whole = Frames::of(&[4 * SMALL]);
        let read = reserved_as_read(&pipeline, &layer, whole).await.0;
        assert_eq!(read, [5 * SMALL as u64; 2], "one frame is not copied");

        let frames = 640;
        let body = Frames::of(&vec![16 * KB; frames]);
        let (reserved, refused) = reserved_as_read(&pipeline, &layer, body).await;
        assert!(refused.is_none(), "{refused:?}");
        for (read, &held) in reserved[..frames].iter().enumerate() {
            let arrived = ((read + 1) * 16 * KB) as u64;
            let charged = if arrived <= SMALL as u64 { 0 } else { arrived };
            assert!(held >= charged, "{held} held with {arrived} read");
        }
        assert_eq!(reserved[frames], (2 * frames * 16 * KB) as u64);
        let mut steps = reserved.clone();
        steps.dedup();
        assert!(steps.len() < 40, "{} steps", steps.len());
    }

    /// A body there is no room for stops being read, with an answer that says
    /// whether to send it again.
    #[tokio::test]
    async fn a_body_past_the_room_left_stops_being_read() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let layer = http(&pipeline);
        let mut other = pipeline.reserve(512 * KB).unwrap();
        other.keep(512 * KB);
        let mut service = layer.layer(tower::service_fn(|request: Request<_>| async move {
            let mut body: ChargedBody<Frames> = request.into_body();
            while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                if let Err(e) = frame {
                    return Ok((
                        body.arrived,
                        *e.downcast::<Status>().unwrap(),
                        refused_here(),
                    ));
                }
            }
            Err("read to its end")
        }));
        let body = Request::new(Frames::of(&[64 * KB; 32]));
        let (arrived, status, refused) = service.call(body).await.unwrap();
        assert!(
            (256 * KB..640 * KB).contains(&arrived),
            "stopped at {arrived}"
        );
        assert_eq!(status.code(), Code::Unavailable);
        assert!(refused.unwrap().is_retryable());
        assert_eq!(
            pipeline.memory_guard().reserved_bytes(),
            512 * KB as u64,
            "the refused request holds nothing"
        );
        drop(other);
    }

    const MB: usize = KB * KB;

    /// A gRPC message is charged for what it may inflate to once it has all
    /// arrived, however its first bytes are cut up.
    #[tokio::test]
    async fn a_compressed_message_is_charged_before_it_inflates() {
        let pipeline = Arc::new(pipeline(64 << 20, 0).await);
        let limit = 2 * MB;
        let layer = ReserveLayer::grpc(Arc::clone(&pipeline), Arc::default(), "otlp", limit);
        let message = |compressed: u8, length: usize| {
            let mut bytes = vec![compressed];
            bytes.extend(u32::try_from(length).unwrap().to_be_bytes());
            bytes.resize(PREFIX + length, 0);
            bytes
        };
        for (name, bytes, cuts, want) in [
            ("plain", message(0, 1000), vec![], [0, 0]),
            (
                "whole",
                message(1, 1000),
                vec![],
                [1005 + 2 * 1_032_000, 1005 + 2 * 1_032_000],
            ),
            (
                "cut in its prefix",
                message(1, 1000),
                vec![1, 2, 1000],
                [0, 1005 + 2 * 1_032_000],
            ),
            (
                "held to the limit",
                message(1, 10_000),
                vec![4],
                [0, 10_005 + 2 * limit],
            ),
        ] {
            let mut rest = Bytes::from(bytes);
            let mut frames = VecDeque::new();
            for cut in cuts {
                frames.push_back(rest.split_to(cut));
            }
            frames.push_back(rest);
            let (reserved, refused) = reserved_as_read(&pipeline, &layer, Frames(frames)).await;
            assert!(refused.is_none(), "{name}: {refused:?}");
            assert_eq!(reserved[0], want[0] as u64, "{name}: the first frame");
            assert_eq!(reserved[reserved.len() - 1], want[1] as u64, "{name}");
        }
    }

    /// Requests on every HTTP listener's own limits, beside one that holds half
    /// the memory: the sender is told to retry what would fit alone and not what
    /// never would.
    #[tokio::test]
    async fn an_http_sender_is_told_whether_to_send_again() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let read = |body: Bytes| async move { body.len().to_string() };
        let mut app = crate::server::http::apply_request_limits(
            axum::Router::new().route("/", axum::routing::post(read)),
            Arc::clone(&pipeline),
            8 * MB,
            Duration::from_secs(5),
            Arc::default(),
            "http",
        );
        let mut send = async |bytes: usize| {
            let request = Request::post("/")
                .header(CONTENT_LENGTH, bytes)
                .body(axum::body::Body::from(vec![b'x'; bytes]));
            let answer = app.call(request.unwrap()).await.unwrap();
            (answer.status(), answer.headers().contains_key(RETRY_AFTER))
        };
        assert_eq!(send(700 * KB).await, (StatusCode::OK, false));
        let mut other = pipeline.reserve(512 * KB).unwrap();
        other.keep(512 * KB);
        assert_eq!(send(100 * KB).await, (StatusCode::OK, false));
        assert_eq!(
            send(700 * KB).await,
            (StatusCode::SERVICE_UNAVAILABLE, true)
        );
        assert_eq!(send(9 * MB).await, (StatusCode::PAYLOAD_TOO_LARGE, false));
        drop(other);
    }

    /// A call the sender gives up on gives back what it holds.
    #[tokio::test]
    async fn a_cancelled_request_gives_its_reservation_back() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let mut service = http(&pipeline).layer(tower::service_fn(|_: Request<_>| async {
            hold_decoding(300 * KB)?;
            std::future::pending::<std::result::Result<(), Status>>().await
        }));
        let mut call = Box::pin(service.call(Request::new(Frames::of(&[]))));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(call.as_mut().poll(&mut cx).is_pending());
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 300 * KB as u64);

        drop(call);
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 0);
    }

    /// A body large enough to count is held at its estimate before the parse,
    /// and one past the cap is refused for good.
    #[tokio::test]
    async fn a_body_is_held_at_its_estimate_before_the_parse() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let reserved = || pipeline.memory_guard().reserved_bytes();
        let body = [b'x'; UNCOUNTED + 1];
        let ((), held) = http(&pipeline).run(|| {
            hold_parsed(&body[1..], "body", |_| usize::MAX).unwrap();
            assert_eq!(reserved(), 0, "a small body is not estimated");
            hold_parsed(&body, "body", |_| 300 * KB).unwrap();
            assert_eq!(reserved(), 300 * KB as u64);
            let refused = hold_parsed(&body, "body", |_| MB).unwrap_err();
            assert!(!refused.is_retryable(), "{refused}");
        });
        assert_eq!(reserved(), 300 * KB as u64);
        drop(held);
    }

    /// A gRPC message is held at its estimate before it is decoded.
    #[tokio::test]
    async fn a_message_is_held_at_its_estimate_before_the_decode() {
        let pipeline = Arc::new(pipeline(64 << 20, 0).await);
        let events = 1000;
        // Each event is field 1 and empty.
        let message = [0x0a, 0].repeat(events);
        let estimate = admit(&message, Push::shape(), Push::WHAT, DEFAULT_CAP).unwrap();
        assert!(estimate > SMALL, "{estimate} is not counted");
        let mut wire = vec![0];
        wire.extend(u32::try_from(message.len()).unwrap().to_be_bytes());
        wire.extend(message);

        let layer = ReserveLayer::grpc(Arc::clone(&pipeline), Arc::default(), "grpc", 4 * MB);
        let mut service = layer.layer(tower::service_fn(|request: Request<_>| async {
            let body: ChargedBody<Frames> = request.into_body();
            let decoder = BudgetCodec::<Push, Push>::default().decoder();
            let mut stream = tonic::Streaming::new_request(decoder, body, None, None);
            let push = stream.message().await?.unwrap();
            let reserved = pipeline.memory_guard().reserved_bytes();
            Ok::<_, Status>((push.events.len(), reserved))
        }));
        let body = Frames(VecDeque::from([Bytes::from(wire)]));
        let read = service.call(Request::new(body)).await.unwrap();
        assert_eq!(read, (events, estimate as u64));
    }

    /// Outside a request there is a cap and nothing to charge, and inside one
    /// what it takes no more than [`SMALL`] for is left to its records.
    #[tokio::test]
    async fn only_a_request_holds_memory() {
        assert_eq!(cap_here(), DEFAULT_CAP);
        assert!(hold_here(usize::MAX).is_ok());

        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        assert!(take_here(&pipeline).is_empty());
        let (held, reserved) = http(&pipeline).run(|| {
            hold_here(SMALL).unwrap();
            let small = pipeline.memory_guard().reserved_bytes();
            hold_here(SMALL + 1).unwrap();
            hold_here(SMALL + 1).unwrap();
            (small, cap_here())
        });
        assert_eq!(held, (0, MB / 4 * 3));
        assert_eq!(pipeline.memory_guard().reserved_bytes(), SMALL as u64 + 1);
        drop(reserved);
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 0);
    }
}
