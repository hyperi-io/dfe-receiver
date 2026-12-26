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
use std::task::{Context, Poll};

use bytes::Bytes;
use http::Request;
use hyper::body::{Body, Frame, SizeHint};
use parking_lot::Mutex;
use tokio::task::futures::TaskLocalFuture;
use tonic::Status;

use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::pipeline::reserve::{DEFAULT_CAP, Growth, SMALL, Waiting};
use crate::pipeline::{PipelineState, Reservation};
use crate::server::estimate::{self, UNCOUNTED};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The message on a retryable answer to a request there is no room for.
const NO_ROOM: &str = "server is overloaded, retry later";

/// The most bytes gzip makes of one.
pub(crate) const GZIP_RATIO: usize = 1032;

/// The gRPC method that says whether the receiver is ready.
const HEALTH_CHECK: &str = "/vector.Vector/HealthCheck";

/// The compression flag and length ahead of a gRPC message.
const PREFIX: usize = 5;

/// Charged for a request that waits for its body, besides the body. It covers
/// the handler and the request's place on the connection twice over.
const WAITING: usize = 16 * 1024;

/// How a listener's request bodies are read.
#[derive(Clone, Copy)]
enum Reads {
    /// Whole, by a handler that takes at most this many bytes.
    Whole(usize),
    /// As one gRPC message, which inflates to at most this many bytes.
    Message(usize),
}

/// What every request on one listener is charged through.
struct Listener {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    transport: &'static str,
    reads: Reads,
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
    /// A request on `listener` that holds nothing yet.
    fn new(listener: &Arc<Listener>) -> Self {
        Self {
            listener: Arc::clone(listener),
            held: Arc::default(),
        }
    }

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
        answer(e)
    }
}

/// The status a gRPC sender refused with `e` gets: `UNAVAILABLE` where it
/// retries, `INVALID_ARGUMENT` where it doesn't.
fn answer(e: &Error) -> Status {
    if e.is_retryable() {
        Status::unavailable(NO_ROOM)
    } else {
        Status::invalid_argument(e.to_string())
    }
}

/// Count a request `transport` already counted as refused with `e`.
pub(crate) fn count_refusal(metrics: &Metrics, transport: &'static str, e: &Error) {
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

/// What a gRPC codec, which runs before any handler, answers a message it
/// refuses with `e`. The request on this task is counted.
pub(crate) fn refuse_here(e: &Error) -> Status {
    HERE.try_with(|here| here.refuse(e))
        .unwrap_or_else(|_| answer(e))
}

/// As [`refuse_here`], for a message the decoder couldn't read.
pub(crate) fn unreadable_here(e: &Error) -> Status {
    let _ = HERE.try_with(|here| {
        let listener = &here.listener;
        listener.metrics.inc_parse_failure(listener.transport);
    });
    refuse_here(e)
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
    /// For any listener but a gRPC one, whose handlers take a body of at most
    /// `max_body_size`. A longer one is handed on for the limit to refuse.
    pub(crate) fn new(
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        transport: &'static str,
        max_body_size: usize,
    ) -> Self {
        Self(Arc::new(Listener {
            pipeline,
            metrics,
            transport,
            reads: Reads::Whole(max_body_size),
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
            reads: Reads::Message(max_message_size),
        }))
    }

    /// Run `read` as a request of its own, for a listener that isn't a tower
    /// service. Returns what it read and what it holds.
    pub(crate) fn run<T>(&self, read: impl FnOnce() -> T) -> (T, Reservation) {
        HERE.sync_scope(Here::new(&self.0), || (read(), take_here(&self.0.pipeline)))
    }

    /// Count a message of `bytes` that waits for room to be read.
    pub(crate) fn waiting(&self, bytes: usize) -> Waiting {
        self.0.pipeline.waiting(bytes, self.0.transport)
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
        let here = Here::new(&self.listener);
        let health_check = matches!(self.listener.reads, Reads::Message(_))
            && request.uri().path() == HEALTH_CHECK;
        let request = request.map(|body| ChargedBody {
            body,
            here: here.clone(),
            arrived: 0,
            charged: None,
            whole: Vec::new(),
            prefix: [0; PREFIX],
            health_check,
            ended: false,
        });
        HERE.scope(here, self.inner.call(request))
    }
}

/// A request body charged to its request's reservation as it is read. One that
/// is all there when it is first read is charged past [`SMALL`] bytes, and one
/// that is waited for is charged from then on, with [`WAITING`] for the wait.
///
/// A body a handler reads whole is copied into one buffer. The connection's own
/// reads are larger than the bytes they bring, and a body kept as it arrived
/// would keep every one of them.
pub(crate) struct ChargedBody<B> {
    body: B,
    here: Here,
    /// Bytes read so far.
    arrived: usize,
    /// Bytes charged for, `None` until any are.
    charged: Option<usize>,
    /// The body so far, for a handler that reads it whole.
    whole: Vec<u8>,
    /// The bytes ahead of a gRPC message, as far as they arrived.
    prefix: [u8; PREFIX],
    /// A gRPC health check, which is answered with no room to wait for its body.
    health_check: bool,
    ended: bool,
}

impl<B> ChargedBody<B> {
    /// Charge for `bytes` of body in all, and for the wait.
    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.charged = Some(bytes);
        self.here
            .raise(WAITING.saturating_add(bytes), Growth::Arrived)
    }

    /// Charge for what a gRPC message holds once `data` of it arrived, in steps
    /// that grow with it.
    fn arrive(&mut self, data: &[u8], limit: usize) -> Result<()> {
        let before = self.arrived;
        self.arrived += data.len();
        for (at, &byte) in data.iter().enumerate().take(PREFIX.saturating_sub(before)) {
            self.prefix[before + at] = byte;
        }
        let [compressed, length @ ..] = self.prefix;
        let length = usize::try_from(u32::from_be_bytes(length)).unwrap_or(usize::MAX);
        let end = PREFIX.saturating_add(length);
        // Every method takes one message. tonic decodes a second before it
        // refuses it, with the first still held.
        if self.arrived > PREFIX && self.arrived > end {
            return Err(Error::Validation(
                "the request holds more than one message".into(),
            ));
        }
        if compressed == 1 && before < end && end == self.arrived {
            // tonic decodes it next, into a buffer that doubles as it grows.
            let most = length.saturating_mul(GZIP_RATIO).min(limit);
            let bytes = self.arrived.saturating_add(most.saturating_mul(2));
            self.charged = Some(bytes);
            return self.here.raise(bytes, Growth::Ahead);
        }
        if self.arrived <= self.charged.unwrap_or(SMALL) {
            return Ok(());
        }
        self.charge(self.arrived + (self.arrived / 8).max(self.arrived.min(SMALL)))
    }
}

impl<B: Body> ChargedBody<B> {
    /// Add `data` to the body, or return the body where that is all of it, or
    /// more than `limit`.
    fn gather(&mut self, data: Bytes, limit: usize) -> Result<Option<Bytes>> {
        self.arrived += data.len();
        let done = self.arrived > limit || self.body.is_end_stream();
        if self.whole.is_empty() && done {
            if data.len() > SMALL {
                self.charge(data.len())?;
            }
            return Ok(Some(data));
        }
        let held = self.whole.capacity();
        if self.arrived > held {
            let still_to_come = self.body.size_hint().upper();
            let most = still_to_come
                .and_then(|rest| usize::try_from(rest).ok())
                .map_or(usize::MAX, |rest| self.arrived.saturating_add(rest));
            let room = self.arrived.max(2 * held).min(most);
            // Both buffers are held while the bytes move from one to the other.
            self.charge(held + room)?;
            self.whole.reserve_exact(room - self.whole.len());
        }
        self.whole.extend_from_slice(&data);
        Ok(done.then(|| self.take_whole()))
    }

    fn take_whole(&mut self) -> Bytes {
        Bytes::from(std::mem::take(&mut self.whole))
    }

    /// Charge once for a request that has to wait for more of its body.
    fn wait(&mut self) -> Result<()> {
        if self.charged.is_some() {
            return Ok(());
        }
        self.charge(2 * self.arrived)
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
        let refused = loop {
            if this.ended {
                return Poll::Ready(None);
            }
            let frame = match Pin::new(&mut this.body).poll_frame(cx) {
                Poll::Pending => match this.wait() {
                    Ok(()) => return Poll::Pending,
                    // The message has no fields, so the handler can answer without it.
                    Err(_) if this.health_check && this.arrived == 0 => {
                        this.ended = true;
                        let empty = Bytes::from_static(&[0; PREFIX]);
                        return Poll::Ready(Some(Ok(Frame::data(empty))));
                    }
                    Err(e) => break e,
                },
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e.into()))),
                Poll::Ready(Some(Ok(frame))) => frame,
                Poll::Ready(None) => {
                    this.ended = true;
                    let whole = (!this.whole.is_empty()).then(|| this.take_whole());
                    return Poll::Ready(whole.map(|whole| Ok(Frame::data(whole))));
                }
            };
            let limits = this.here.listener.reads;
            match (frame.into_data(), limits) {
                (Ok(data), Reads::Message(limit)) => match this.arrive(&data, limit) {
                    Ok(()) => return Poll::Ready(Some(Ok(Frame::data(data)))),
                    Err(e) => break e,
                },
                (Ok(data), Reads::Whole(limit)) => match this.gather(data, limit) {
                    Ok(Some(whole)) => return Poll::Ready(Some(Ok(Frame::data(whole)))),
                    Ok(None) => {}
                    Err(e) => break e,
                },
                (Err(trailers), Reads::Message(_)) => return Poll::Ready(Some(Ok(trailers))),
                // No handler that reads its body whole reads trailers.
                (Err(_), Reads::Whole(_)) => {}
            }
        };
        this.ended = true;
        let answer = this.here.refuse(&refused);
        this.here.held.lock().refused = Some(refused);
        Poll::Ready(Some(Err(answer.into())))
    }

    fn is_end_stream(&self) -> bool {
        self.ended || self.whole.is_empty() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let (held, rest) = (self.whole.len() as u64, self.body.size_hint());
        let mut hint = SizeHint::new();
        hint.set_lower(rest.lower() + held);
        if let Some(upper) = rest.upper() {
            hint.set_upper(upper + held);
        }
        hint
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

    /// A body that arrives in these frames, `None` a wait for the next.
    struct Frames(VecDeque<Option<Bytes>>);

    impl Frames {
        fn of(sizes: &[usize]) -> Self {
            let frame = |&n| Some(Bytes::from(vec![b'x'; n]));
            Self(sizes.iter().map(frame).collect())
        }

        /// These frames with a wait after each but the last.
        fn apart(sizes: &[usize]) -> Self {
            let mut frames: VecDeque<_> = Self::of(sizes)
                .0
                .into_iter()
                .flat_map(|frame| [frame, None])
                .collect();
            frames.pop_back();
            Self(frames)
        }
    }

    impl Body for Frames {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<std::result::Result<Frame<Bytes>, Infallible>>> {
            match self.0.pop_front() {
                Some(None) => Poll::Pending,
                frame => Poll::Ready(frame.flatten().map(|data| Ok(Frame::data(data)))),
            }
        }

        fn is_end_stream(&self) -> bool {
            self.0.is_empty()
        }

        fn size_hint(&self) -> SizeHint {
            SizeHint::with_exact(self.0.iter().flatten().map(|data| data.len() as u64).sum())
        }
    }

    /// What `pipeline` has reserved after each poll of `body`, its end the last
    /// of them, and the error that stopped it.
    async fn reserved_as_read(
        pipeline: &Arc<PipelineState>,
        layer: &ReserveLayer,
        request: Request<Frames>,
    ) -> (Vec<u64>, Option<Status>) {
        let mut service = layer.layer(tower::service_fn(|request: Request<_>| async move {
            let mut body: ChargedBody<Frames> = request.into_body();
            let (mut reserved, mut more) = (Vec::new(), true);
            while more {
                match poll_fn(|cx| Poll::Ready(Pin::new(&mut body).poll_frame(cx))).await {
                    Poll::Ready(Some(Err(e))) => {
                        return Ok((reserved, Some(*e.downcast::<Status>().unwrap())));
                    }
                    polled => more = !matches!(polled, Poll::Ready(None)),
                }
                reserved.push(pipeline.memory_guard().reserved_bytes());
            }
            Ok::<_, Infallible>((reserved, None))
        }));
        let read = service.call(request).await.unwrap();
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 0, "given back");
        read
    }

    fn http(pipeline: &Arc<PipelineState>) -> ReserveLayer {
        ReserveLayer::new(Arc::clone(pipeline), Arc::default(), "http", 64 * MB)
    }

    fn grpc(pipeline: &Arc<PipelineState>, limit: usize) -> ReserveLayer {
        ReserveLayer::grpc(Arc::clone(pipeline), Arc::default(), "grpc", limit)
    }

    /// A body that is there when it is read is charged once it is large, and one
    /// that is waited for from the wait on.
    #[tokio::test]
    async fn a_body_is_charged_as_it_arrives() {
        let pipeline = Arc::new(pipeline(64 << 20, 0).await);
        let (http, grpc) = (http(&pipeline), grpc(&pipeline, 4 * MB));
        let nothing_yet = || Frames(VecDeque::from([None, Some(Bytes::from_static(b"x"))]));
        let part = WAITING + 100;
        for (name, layer, body, want) in [
            ("small and whole", &http, Frames::of(&[SMALL]), vec![0, 0]),
            (
                "large and whole",
                &http,
                Frames::of(&[4 * SMALL]),
                vec![WAITING + 4 * SMALL; 2],
            ),
            (
                "small and in two parts",
                &http,
                Frames::apart(&[100, 100]),
                vec![part, part + 200, part + 200],
            ),
            (
                "a message in two parts",
                &grpc,
                Frames::apart(&[4, 1]),
                vec![0, WAITING + 8, WAITING + 8, WAITING + 8],
            ),
            ("not begun", &http, nothing_yet(), vec![WAITING; 3]),
            (
                "a message not begun",
                &grpc,
                nothing_yet(),
                vec![WAITING, WAITING + 2, WAITING + 2],
            ),
        ] {
            let request = Request::new(body);
            let (reserved, refused) = reserved_as_read(&pipeline, layer, request).await;
            assert!(refused.is_none(), "{name}: {refused:?}");
            let want: Vec<_> = want.into_iter().map(|bytes| bytes as u64).collect();
            assert_eq!(reserved, want, "{name}");
        }

        let frames = 640;
        for (layer, polls) in [(&http, 1), (&grpc, 2)] {
            let body = Request::new(Frames::apart(&vec![16 * KB; frames]));
            let (reserved, refused) = reserved_as_read(&pipeline, layer, body).await;
            assert!(refused.is_none(), "{refused:?}");
            for (read, held) in reserved.chunks(polls).take(frames).enumerate() {
                let arrived = ((read + 1) * 16 * KB) as u64;
                let held = held[polls - 1];
                assert!(held > arrived, "{held} held with {arrived} read");
            }
            let mut steps = reserved.clone();
            steps.dedup();
            assert!(steps.len() < 40, "{} steps", steps.len());
        }
    }

    /// A handler that reads a body whole gets it in one piece, and one past the
    /// limit without waiting for the rest.
    #[tokio::test]
    async fn a_body_read_whole_is_one_frame() {
        let pipeline = Arc::new(pipeline(64 << 20, 0).await);
        let layer = ReserveLayer::new(Arc::clone(&pipeline), Arc::default(), "http", 1000);
        for (sizes, want) in [
            (vec![300; 3], vec![900]),
            (vec![0, 1000], vec![1000]),
            (vec![600; 4], vec![1200, 600, 600]),
        ] {
            let mut service = layer.layer(tower::service_fn(|request: Request<_>| async move {
                let mut body: ChargedBody<Frames> = request.into_body();
                let mut frames = Vec::new();
                while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                    frames.push(frame?.into_data().unwrap().len());
                }
                Ok::<_, BoxError>(frames)
            }));
            let body = Request::new(Frames::of(&sizes));
            assert_eq!(service.call(body).await.unwrap(), want, "{sizes:?}");
        }
    }

    /// A call that holds a second message ends before that one is read.
    #[tokio::test]
    async fn a_call_holds_one_message() {
        let pipeline = Arc::new(pipeline(64 << 20, 0).await);
        let layer = grpc(&pipeline, 4 * MB);
        let one = message(0, 10);
        let both = Bytes::from([one.clone(), message(1, 1000)].concat());
        let apart = [Some(both.slice(..one.len())), Some(both.slice(one.len()..))];
        for (frames, want) in [(vec![Some(both)], vec![]), (apart.to_vec(), vec![0])] {
            let body = Request::new(Frames(frames.into()));
            let (reserved, refused) = reserved_as_read(&pipeline, &layer, body).await;
            assert_eq!(refused.unwrap().code(), Code::InvalidArgument);
            assert_eq!(reserved, want);
        }
    }

    /// `length` zero bytes as a gRPC message on the wire.
    fn message(compressed: u8, length: usize) -> Vec<u8> {
        let mut bytes = vec![compressed];
        bytes.extend(u32::try_from(length).unwrap().to_be_bytes());
        bytes.resize(PREFIX + length, 0);
        bytes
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
        let layer = grpc(&pipeline, limit);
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
                frames.push_back(Some(rest.split_to(cut)));
            }
            frames.push_back(Some(rest));
            let body = Request::new(Frames(frames));
            let (reserved, refused) = reserved_as_read(&pipeline, &layer, body).await;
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
            hold_here(300 * KB)?;
            std::future::pending::<Result<()>>().await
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

        let layer = grpc(&pipeline, 4 * MB);
        let mut service = layer.layer(tower::service_fn(|request: Request<_>| async {
            let body: ChargedBody<Frames> = request.into_body();
            let decoder = BudgetCodec::<Push, Push>::default().decoder();
            let mut stream = tonic::Streaming::new_request(decoder, body, None, None);
            let push = stream.message().await?.unwrap();
            let reserved = pipeline.memory_guard().reserved_bytes();
            Ok::<_, Status>((push.events.len(), reserved))
        }));
        let body = Frames(VecDeque::from([Some(Bytes::from(wire))]));
        let read = service.call(Request::new(body)).await.unwrap();
        assert_eq!(read, (events, estimate as u64));
    }

    /// What a gRPC handler for `path` reads of `frames`.
    async fn call(layer: &ReserveLayer, path: &str, frames: Frames) -> Option<Status> {
        let mut service = layer.layer(tower::service_fn(|request: Request<_>| async {
            let body: ChargedBody<Frames> = request.into_body();
            let decoder = BudgetCodec::<Push, Push>::default().decoder();
            tonic::Streaming::new_request(decoder, body, None, None)
                .message()
                .await
        }));
        let request = Request::post(path).body(frames).unwrap();
        service.call(request).await.err()
    }

    /// Under pressure a health check whose body is still to come reaches its
    /// handler, which says so. A push stops being read.
    #[tokio::test]
    async fn a_health_check_is_answered_under_pressure() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let layer = grpc(&pipeline, 4 * MB);
        let _other = pipeline.reserve(900 * KB).unwrap();
        assert!(!pipeline.is_ready());
        for (path, refused) in [
            (HEALTH_CHECK, None),
            ("/vector.Vector/PushEvents", Some(Code::Unavailable)),
        ] {
            let frames = Frames(VecDeque::from([None, Some(Bytes::from(message(0, 0)))]));
            let got = call(&layer, path, frames).await.map(|e| e.code());
            assert_eq!(got, refused, "{path}");
        }
    }

    /// A message the codec can't take never reaches a handler, so it's counted
    /// here, and its sender is told not to send it again.
    #[tokio::test]
    async fn a_message_the_codec_refuses_is_counted() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let totals = crate::metrics::testing::CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        for (name, body, unreadable) in [
            ("past the cap", [0x0a, 0].repeat(20_000), 0),
            ("not protobuf", vec![0xff; 3], 1),
        ] {
            let metrics = Arc::new(Metrics::default());
            let layer =
                ReserveLayer::grpc(Arc::clone(&pipeline), Arc::clone(&metrics), "grpc", 4 * MB);
            let mut wire = message(0, body.len());
            wire[PREFIX..].copy_from_slice(&body);
            let frames = Frames(VecDeque::from([Some(Bytes::from(wire))]));
            let refused = call(&layer, "/vector.Vector/PushEvents", frames).await;
            assert_eq!(refused.unwrap().code(), Code::InvalidArgument, "{name}");
            let counted = (metrics.get_requests_total(), metrics.get_requests_error());
            assert_eq!(counted, (1, 1), "{name}");
            let failures = totals.total("receiver_parse_failures_total");
            assert_eq!(failures, unreadable, "{name}");
        }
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
