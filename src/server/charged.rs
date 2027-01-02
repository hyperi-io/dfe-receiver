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
//! codec is built with no argument, so it reaches the reservation through the
//! task. The body inflates a gzipped message itself, charging for it as it goes,
//! and hands tonic a plain one.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use flate2::write::MultiGzDecoder;
use http::Request;
use hyper::body::{Body, Frame, SizeHint};
use parking_lot::Mutex;
use scalo::transport::{ByteHold, ByteSource, BytesKind, NoRoom};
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

/// The gRPC method that says whether the receiver is ready, in each service.
const HEALTH_CHECK: &str = "/HealthCheck";

/// The compression flag and length ahead of a gRPC message.
const PREFIX: usize = 5;

/// Charged for a request that waits for its body, besides the body. It covers
/// the handler and the request's place on the connection twice over.
const WAITING: usize = 16 * 1024;

/// Charged for a gzip decoder while the rest of its message is waited for: its
/// window, its state, the output it holds back and the header field it allocates
/// before any of it arrives.
const DECODER: usize = 160 * 1024;

/// The most a gzip decoder keeps of the header it reads as it arrives.
const HEADER: usize = 128 * 1024;

/// The least and the most an inflated message grows by at a time.
const PART: std::ops::RangeInclusive<usize> = 4 * 1024..=64 * 1024;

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
    /// Bytes of body charged for, `None` until any are.
    body: Option<usize>,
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

    /// The bytes this request holds.
    fn bytes(&self) -> usize {
        let held = self.held.lock();
        held.reservation.as_ref().map_or(0, Reservation::bytes)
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

    /// Charge for `bytes` of body in all, and for the wait.
    fn charge(&self, bytes: usize) -> Result<()> {
        self.held.lock().body = Some(bytes);
        self.raise(WAITING.saturating_add(bytes), Growth::Arrived)
    }

    /// Charge for the `bytes` of body read so far, in steps that grow with it.
    /// `reader` is what reading it holds besides.
    fn grow(&self, bytes: usize, reader: usize) -> Result<()> {
        let charged = self.held.lock().body;
        if charged.map_or(bytes <= SMALL, |charged| reader + bytes <= charged) {
            return Ok(());
        }
        self.charge(reader + bytes + (bytes / 8).max(bytes.min(SMALL)))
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
/// retries, `RESOURCE_EXHAUSTED` past the size limit and `INVALID_ARGUMENT` for
/// anything else.
fn answer(e: &Error) -> Status {
    match e {
        e if e.is_retryable() => Status::unavailable(NO_ROOM),
        Error::TooLarge(why) => Status::resource_exhausted(why),
        e => Status::invalid_argument(e.to_string()),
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

    /// Run `request` as one whose body scalo reads, through this as its
    /// [`ByteSource`].
    #[cfg(feature = "otlp")]
    pub(crate) fn scope<F: Future>(&self, request: F) -> TaskLocalFuture<Here, F> {
        HERE.scope(Here::new(&self.0), request)
    }

    /// Count a message of `bytes` that waits for room to be read.
    pub(crate) fn waiting(&self, bytes: usize) -> Waiting {
        self.0.pipeline.waiting(bytes, self.0.transport)
    }
}

impl fmt::Debug for ReserveLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReserveLayer")
            .field(&self.0.transport)
            .finish()
    }
}

/// The memory guard's total, for a listener whose bodies scalo reads.
impl ByteSource for ReserveLayer {
    fn max_bytes(&self) -> usize {
        self.0.pipeline.request_cap()
    }

    fn available(&self) -> usize {
        let guard = self.0.pipeline.memory_guard();
        let free = match guard.limit_bytes() {
            0 => u64::MAX,
            limit => limit.saturating_sub(guard.reserved_bytes()),
        };
        usize::try_from(free)
            .unwrap_or(usize::MAX)
            .min(self.max_bytes())
    }

    /// The hold is the task's own request where there is one, so [`take_here`]
    /// can move it on with the records.
    fn open(&self) -> Box<dyn ByteHold> {
        let here = HERE.try_with(Here::clone);
        Box::new(Hold {
            here: here.unwrap_or_else(|_| Here::new(&self.0)),
            bytes: 0,
        })
    }
}

/// What scalo asks for, out of a reservation the body may have grown already.
struct Hold {
    here: Here,
    bytes: usize,
}

impl ByteHold for Hold {
    fn bytes(&self) -> usize {
        self.bytes.min(self.here.bytes())
    }

    fn try_grow(&mut self, bytes: usize, kind: BytesKind) -> std::result::Result<(), NoRoom> {
        let growth = match kind {
            BytesKind::Arrived => Growth::Arrived,
            _ => Growth::Ahead,
        };
        let needed = self.bytes().saturating_add(bytes);
        let braked = if self.here.bytes() == 0 {
            self.here.listener.pipeline.brake()
        } else {
            Ok(())
        };
        braked
            .and_then(|()| self.here.raise(needed, growth))
            .map_err(|e| {
                if !e.is_retryable() {
                    return NoRoom::never(e.public_message());
                }
                // scalo decodes a gRPC message before any handler counts it.
                if matches!(self.here.listener.reads, Reads::Message(_)) {
                    let _ = self.here.refuse(&e);
                }
                NoRoom::now(NO_ROOM)
            })?;
        self.bytes = needed;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: usize) {
        self.bytes = self.bytes.min(bytes);
        if let Some(reservation) = &mut self.here.held.lock().reservation {
            reservation.shrink(bytes);
        }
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
        let grpc = matches!(self.listener.reads, Reads::Message(_));
        let health_check = grpc && request.uri().path().ends_with(HEALTH_CHECK);
        let encoding = request.headers().get("grpc-encoding");
        let gzip = grpc && encoding.is_some_and(|name| name == "gzip");
        let request = request.map(|body| ChargedBody {
            body,
            here: here.clone(),
            arrived: 0,
            whole: Vec::new(),
            prefix: [0; PREFIX],
            gzip,
            inflating: None,
            next: VecDeque::new(),
            brake: match self.listener.reads {
                // An HTTP listener asks in a layer of its own, inside its auth.
                Reads::Whole(_) => Brake::Asked,
                Reads::Message(_) if health_check => Brake::Exempt,
                Reads::Message(_) => Brake::Unasked,
            },
            ended: false,
        });
        HERE.scope(here, self.inner.call(request))
    }
}

/// Whether a request still has to pass the inbound brake.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Brake {
    Unasked,
    Asked,
    /// A gRPC health check, which is answered with no room to wait for its body.
    Exempt,
}

/// A request body charged to its request's reservation as it is read. One that
/// is all there when it is first read is charged past [`SMALL`] bytes, and one
/// that is waited for is charged from then on, with [`WAITING`] for the wait.
///
/// A body a handler reads whole is copied into one buffer. The connection's own
/// reads are larger than the bytes they bring, and a body kept as it arrived
/// would keep every one of them.
///
/// A gzipped gRPC message is inflated as it arrives and handed on plain, so it
/// is charged by its real size and not by the largest it could have.
pub(crate) struct ChargedBody<B> {
    body: B,
    here: Here,
    /// Bytes read so far.
    arrived: usize,
    /// The body so far, for a handler that reads it whole.
    whole: Vec<u8>,
    /// The bytes ahead of a gRPC message, as far as they arrived.
    prefix: [u8; PREFIX],
    /// A gRPC call whose messages may be gzipped.
    gzip: bool,
    inflating: Option<Box<MultiGzDecoder<Inflated>>>,
    /// Frames to hand on before any more are read.
    next: VecDeque<Bytes>,
    brake: Brake,
    ended: bool,
}

impl<B> ChargedBody<B> {
    /// Take the next `data` of a gRPC message, and charge for what is held of it.
    /// Returns what tonic reads of it now.
    fn arrive(&mut self, mut data: Bytes, limit: usize) -> Result<Option<Bytes>> {
        let before = self.arrived;
        self.arrived += data.len();
        let ahead = PREFIX.saturating_sub(before).min(data.len());
        if ahead > 0 {
            self.prefix[before..before + ahead].copy_from_slice(&data[..ahead]);
        }
        let (length, end) = self.declared();
        // Every method takes one message. tonic decodes a second before it
        // refuses it, with the first still held.
        if self.arrived > PREFIX && self.arrived > end {
            return Err(Error::Validation(
                "the request holds more than one message".into(),
            ));
        }
        if !self.compressed() {
            self.here.grow(self.arrived, 0)?;
            return Ok(Some(data));
        }
        if self.arrived >= PREFIX && length > limit {
            // tonic refuses the length it reads here, before any of the message.
            return Ok(Some(Bytes::copy_from_slice(&self.prefix)));
        }
        // A sender may end its call with an empty frame.
        let whole = before < end && self.arrived >= PREFIX && self.arrived == end;
        self.inflate(&data.split_off(ahead), whole, limit)?;
        Ok(self.next.pop_front())
    }

    /// Whether a gzipped message has begun and isn't all here.
    fn part_way(&self) -> bool {
        self.compressed() && (self.arrived < PREFIX || self.arrived < self.declared().1)
    }

    /// Whether this is a gzipped message, which it is once its first byte says so.
    fn compressed(&self) -> bool {
        self.gzip && self.prefix[0] == 1
    }

    /// The length its prefix gives the message, and where that has it end.
    fn declared(&self) -> (usize, usize) {
        let [_, length @ ..] = self.prefix;
        let length = usize::try_from(u32::from_be_bytes(length)).unwrap_or(usize::MAX);
        (length, PREFIX.saturating_add(length))
    }

    /// Inflate the next `data` of a message, and queue the message for tonic
    /// where that is the `whole` of it.
    fn inflate(&mut self, data: &[u8], whole: bool, limit: usize) -> Result<()> {
        if data.is_empty() && !whole {
            return Ok(());
        }
        let decoder = self.inflating.get_or_insert_with(|| {
            let inflated = Inflated::new(self.here.clone(), limit);
            Box::new(MultiGzDecoder::new(inflated))
        });
        decoder.get_mut().packed += data.len();
        let mut read = decoder.write_all(data);
        if whole {
            read = read.and_then(|()| decoder.try_finish());
        }
        if let Err(e) = read {
            return Err(decoder.get_mut().refused.take().unwrap_or_else(|| {
                let listener = &self.here.listener;
                listener.metrics.inc_parse_failure(listener.transport);
                Error::Validation(format!("the message is not valid gzip: {e}"))
            }));
        }
        if whole {
            let inflated = decoder.get_mut();
            if inflated.length > SMALL {
                // tonic copies the parts into a buffer the size of the message.
                let both = WAITING.saturating_add(inflated.length.saturating_mul(2));
                self.here.raise(both, Growth::Ahead)?;
            }
            let length = u32::try_from(inflated.length).unwrap_or(u32::MAX);
            let [a, b, c, d] = length.to_be_bytes();
            self.next
                .push_back(Bytes::copy_from_slice(&[0, a, b, c, d]));
            self.next.extend(inflated.parts.drain(..).map(Bytes::from));
            self.inflating = None;
        }
        Ok(())
    }

    /// Charge for a request that has to wait for more of its body.
    fn wait(&mut self) -> Result<()> {
        let (read, reader) = match &self.inflating {
            Some(decoder) => (decoder.get_ref().length, decoder.get_ref().reader()),
            None => (self.arrived, 0),
        };
        if self.here.held.lock().body.is_some() {
            return self.here.grow(read, reader);
        }
        self.here.charge(reader + 2 * read)
    }
}

/// What a gzipped message inflated to so far, charged for ahead of each part.
struct Inflated {
    here: Here,
    /// The most it may inflate to.
    limit: usize,
    /// Bytes of gzip read.
    packed: usize,
    length: usize,
    parts: Vec<Vec<u8>>,
    /// Why it stopped, where the gzip isn't at fault.
    refused: Option<Error>,
}

impl Inflated {
    fn new(here: Here, limit: usize) -> Self {
        Self {
            here,
            limit,
            packed: 0,
            length: 0,
            parts: Vec::new(),
            refused: None,
        }
    }

    /// The most the decoder holds besides what it handed on.
    fn reader(&self) -> usize {
        // A buffer that doubles as it fills has room for twice what is in it.
        DECODER + 2 * self.packed.min(HEADER)
    }

    fn add(&mut self, mut data: &[u8]) -> Result<()> {
        let length = self.length + data.len();
        if length > self.limit {
            // tonic's own words, which scalo's sender tells from a full receiver's.
            return Err(Error::TooLarge(format!(
                "Error decompressing: size limit, of {} bytes, exceeded",
                self.limit
            )));
        }
        self.here.grow(length, self.reader())?;
        while !data.is_empty() {
            let last = self.parts.pop_if(|part| part.len() < part.capacity());
            let size = self.length.clamp(*PART.start(), *PART.end());
            let mut part = last.unwrap_or_else(|| Vec::with_capacity(size));
            let room = (part.capacity() - part.len()).min(data.len());
            part.extend_from_slice(&data[..room]);
            self.parts.push(part);
            self.length += room;
            data = &data[room..];
        }
        Ok(())
    }
}

impl Write for Inflated {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.add(data).map_err(|e| {
            self.refused = Some(e);
            // A decoder writes what it has left as it drops.
            self.limit = 0;
            io::Error::other("the message was refused")
        })?;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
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
                self.here.charge(data.len())?;
            }
            return Ok(Some(data));
        }
        let held = self.whole.capacity();
        if self.arrived > limit {
            // The handler refuses these two frames, so they are never joined.
            self.here.charge(held + data.len())?;
            self.next.push_back(data);
            return Ok(Some(self.take_whole()));
        }
        if self.arrived > held {
            let still_to_come = self.body.size_hint().upper();
            let most = still_to_come
                .and_then(|rest| usize::try_from(rest).ok())
                .map_or(usize::MAX, |rest| self.arrived.saturating_add(rest));
            let room = self.arrived.max(2 * held).min(most);
            // Both buffers are held while the bytes move from one to the other.
            self.here.charge(held + room)?;
            self.whole.reserve_exact(room - self.whole.len());
        }
        self.whole.extend_from_slice(&data);
        Ok(done.then(|| self.take_whole()))
    }

    fn take_whole(&mut self) -> Bytes {
        Bytes::from(std::mem::take(&mut self.whole))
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
            if let Some(data) = this.next.pop_front() {
                return Poll::Ready(Some(Ok(Frame::data(data))));
            }
            if this.ended {
                return Poll::Ready(None);
            }
            // The first read is after a gRPC listener's own auth.
            if this.brake == Brake::Unasked {
                this.brake = Brake::Asked;
                if let Err(e) = this.here.listener.pipeline.brake() {
                    break e;
                }
            }
            let frame = match Pin::new(&mut this.body).poll_frame(cx) {
                Poll::Pending => match this.wait() {
                    Ok(()) => return Poll::Pending,
                    // The message has no fields, so the handler can answer without it.
                    Err(_) if this.brake == Brake::Exempt && this.arrived == 0 => {
                        this.ended = true;
                        let empty = Bytes::from_static(&[0; PREFIX]);
                        return Poll::Ready(Some(Ok(Frame::data(empty))));
                    }
                    Err(e) => break e,
                },
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e.into()))),
                Poll::Ready(Some(Ok(frame))) => frame,
                Poll::Ready(None) => {
                    if this.part_way() {
                        let listener = &this.here.listener;
                        listener.metrics.inc_parse_failure(listener.transport);
                        break Error::Validation("the message ends part way through".into());
                    }
                    this.ended = true;
                    let whole = (!this.whole.is_empty()).then(|| this.take_whole());
                    return Poll::Ready(whole.map(|whole| Ok(Frame::data(whole))));
                }
            };
            let limits = this.here.listener.reads;
            match (frame.into_data(), limits) {
                (Ok(data), Reads::Message(limit)) => match this.arrive(data, limit) {
                    Ok(Some(data)) => return Poll::Ready(Some(Ok(Frame::data(data)))),
                    Ok(None) => {}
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
        let nothing_held = self.next.is_empty() && self.whole.is_empty();
        nothing_held && (self.ended || (self.body.is_end_stream() && !self.part_way()))
    }

    fn size_hint(&self) -> SizeHint {
        if self.gzip {
            return SizeHint::default();
        }
        let next: usize = self.next.iter().map(Bytes::len).sum();
        let held = (self.whole.len() + next) as u64;
        let rest = self.body.size_hint();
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
    use scalo::transport::InFlightBudget;
    use tonic::Code;
    use tonic::codec::Codec;
    use tower::{Layer, Service};

    use super::*;
    use crate::pipeline::reserve::tests::{Usage, pipeline, pipeline_reading};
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
            (vec![600; 4], vec![600; 4]),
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

    /// `plain` gzipped, as a gRPC message on the wire.
    fn gzipped(plain: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(plain).unwrap();
        let packed = encoder.finish().unwrap();
        let mut wire = message(1, packed.len());
        wire[PREFIX..].copy_from_slice(&packed);
        wire
    }

    /// `wire` in frames cut at `cuts`, as a call that names gzip.
    fn gzip_call(wire: Vec<u8>, cuts: &[usize]) -> Request<Frames> {
        let mut rest = Bytes::from(wire);
        let mut frames = VecDeque::new();
        for cut in cuts {
            frames.push_back(Some(rest.split_to(*cut)));
        }
        frames.push_back(Some(rest));
        frames.push_back(Some(Bytes::new()));
        let call = Request::builder().header("grpc-encoding", "gzip");
        call.body(Frames(frames)).unwrap()
    }

    /// Every byte `layer` hands on of `request`, or the status it ends with, the
    /// most reserved on the way, and what a message it stopped at had inflated to.
    async fn handed_on(
        pipeline: &Arc<PipelineState>,
        layer: &ReserveLayer,
        request: Request<Frames>,
    ) -> (std::result::Result<Vec<u8>, Status>, usize, usize) {
        let (most, stopped) = (std::cell::Cell::new(0), std::cell::Cell::new(0));
        let mut service = layer.layer(tower::service_fn(|request: Request<_>| async {
            let mut body: ChargedBody<Frames> = request.into_body();
            let mut read = Vec::new();
            while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                most.set(most.get().max(pipeline.memory_guard().reserved_bytes()));
                let inflating = body.inflating.as_ref();
                stopped.set(inflating.map_or(0, |decoder| decoder.get_ref().length));
                read.extend(frame?.into_data().unwrap());
            }
            assert!(body.is_end_stream());
            Ok::<_, BoxError>(read)
        }));
        let read = service.call(request).await;
        let read = read.map_err(|e| *e.downcast::<Status>().unwrap());
        (read, usize::try_from(most.get()).unwrap(), stopped.get())
    }

    /// A gzipped message is handed on plain however it is cut up, charged for
    /// itself and for tonic's copy of it.
    #[tokio::test]
    async fn a_compressed_message_is_charged_as_it_inflates() {
        let pipeline = Arc::new(pipeline(64 << 20, 0).await);
        let limit = 2 * MB;
        let layer = grpc(&pipeline, limit);
        let mixed: Vec<u8> = (0..300 * KB as u32)
            .flat_map(|n| n.wrapping_mul(2_654_435_761).to_le_bytes())
            .collect();
        for (name, plain, cuts) in [
            ("empty", vec![], vec![]),
            ("small", vec![b'x'; 1000], vec![]),
            ("cut in its prefix", vec![b'x'; 1000], vec![1, 2]),
            ("cut after its prefix", vec![b'x'; 1000], vec![5, 3]),
            ("packed tight", vec![b'x'; limit], vec![]),
            ("packed loosely", mixed, vec![700, 16 * KB, 100 * KB]),
        ] {
            let call = gzip_call(gzipped(&plain), &cuts);
            let (read, reserved, _) = handed_on(&pipeline, &layer, call).await;
            let mut want = message(0, plain.len());
            want[PREFIX..].copy_from_slice(&plain);
            assert!(read.unwrap() == want, "{name}: not the plain message");
            if plain.len() <= SMALL {
                assert_eq!(reserved, 0, "{name}");
                continue;
            }
            assert_eq!(reserved, WAITING + 2 * plain.len(), "{name}");
        }
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 0);
    }

    /// Small gzipped messages are taken beside other requests, whatever the
    /// size limit allows one to be.
    #[tokio::test]
    async fn a_small_compressed_message_needs_little_room() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let layer = grpc(&pipeline, 16 * MB);
        let mut other = pipeline.reserve(512 * KB).unwrap();
        other.keep(512 * KB);
        let call = gzip_call(gzipped(&vec![b'x'; 100 * KB]), &[]);
        let (read, ..) = handed_on(&pipeline, &layer, call).await;
        assert_eq!(read.unwrap().len(), PREFIX + 100 * KB);
        drop(other);
    }

    /// A gzipped message that can't be read stops there, with an answer that
    /// says why, and is counted.
    #[tokio::test]
    async fn a_compressed_message_that_cannot_be_read_is_refused() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let whole = gzipped(&[b'x'; 1000]);
        let cut_short = {
            let mut wire = message(1, whole.len() - PREFIX - 1);
            let length = wire.len();
            wire[PREFIX..].copy_from_slice(&whole[PREFIX..length]);
            wire
        };
        let totals = crate::metrics::testing::CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let mut unreadable = 0;
        let early = whole[..whole.len() - 1].to_vec();
        let large = gzipped(&vec![b'x'; 2 * MB]);
        let mut other = pipeline.reserve(512 * KB).unwrap();
        other.keep(512 * KB);
        for (name, wire, limit, code, failed) in [
            ("not gzip", message(1, 100), MB, Code::InvalidArgument, 1),
            ("cut short", cut_short, MB, Code::InvalidArgument, 1),
            ("ends early", early, MB, Code::InvalidArgument, 1),
            (
                "ends in its prefix",
                vec![1, 0],
                MB,
                Code::InvalidArgument,
                1,
            ),
            ("past the limit", whole, 999, Code::ResourceExhausted, 0),
            ("past the room left", large, 4 * MB, Code::Unavailable, 0),
        ] {
            let metrics = Arc::new(Metrics::default());
            let layer =
                ReserveLayer::grpc(Arc::clone(&pipeline), Arc::clone(&metrics), "grpc", limit);
            let (read, _, inflated) = handed_on(&pipeline, &layer, gzip_call(wire, &[])).await;
            assert_eq!(read.unwrap_err().code(), code, "{name}");
            assert!(inflated < 512 * KB, "{name}: {inflated} inflated");
            let counted = (metrics.get_requests_total(), metrics.get_requests_error());
            assert_eq!(counted, (1, 1), "{name}");
            unreadable += failed;
            let failures = totals.total("receiver_parse_failures_total");
            assert_eq!(failures, unreadable, "{name}");
        }
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 512 * KB as u64);
        drop(other);
    }

    /// A gzip call may still send a message plain, and one that names no
    /// encoding has its flag left for tonic to refuse.
    #[tokio::test]
    async fn only_a_compressed_message_is_inflated() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let layer = grpc(&pipeline, MB);
        let packed = gzipped(b"x");
        let unnamed = Request::new(Frames(VecDeque::from([Some(Bytes::from(packed.clone()))])));
        for (call, want) in [
            (gzip_call(message(0, 100), &[3]), message(0, 100)),
            (unnamed, packed),
        ] {
            let (read, ..) = handed_on(&pipeline, &layer, call).await;
            assert_eq!(read.unwrap(), want);
        }
    }

    /// A gzipped message still on its way is charged for its decoder, whether or
    /// not its call was waited for before.
    #[tokio::test]
    async fn a_compressed_message_waited_for_is_charged_for_its_decoder() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let layer = grpc(&pipeline, MB);
        for waits in [vec![1], vec![0, 2]] {
            let mut call = gzip_call(gzipped(&[b'x'; 1000]), &[PREFIX + 12]);
            for &at in &waits {
                call.body_mut().0.insert(at, None);
            }
            let (reserved, refused) = reserved_as_read(&pipeline, &layer, call).await;
            assert!(refused.is_none(), "{refused:?}");
            let want = (WAITING + DECODER + 2 * 12) as u64;
            assert_eq!(reserved[waits.len() - 1], want, "{waits:?}");
        }
    }

    /// A decoder is charged for the gzip it may hold, up to the most it keeps.
    #[tokio::test]
    async fn a_decoder_is_charged_for_the_gzip_it_may_hold() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let mut inflated = Inflated::new(Here::new(&grpc(&pipeline, MB).0), MB);
        for (packed, more) in [(0, 0), (100, 200), (MB, 2 * HEADER)] {
            inflated.packed = packed;
            assert_eq!(inflated.reader(), DECODER + more);
        }
    }

    /// A gzipped message that says it is over the limit goes no further than its
    /// prefix, which tonic refuses.
    #[tokio::test]
    async fn a_compressed_message_declared_over_the_limit_is_not_inflated() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let layer = grpc(&pipeline, 100);
        let wire = message(1, 101);
        for cuts in [vec![], vec![2]] {
            let mut service = layer.layer(tower::service_fn(|request: Request<_>| async {
                let mut body: ChargedBody<Frames> = request.into_body();
                let first = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
                let first = first.unwrap().map(|frame| frame.into_data().unwrap());
                Ok::<_, BoxError>((first?, body.inflating.is_none()))
            }));
            let call = gzip_call(wire.clone(), &cuts);
            let (handed_on, untouched) = service.call(call).await.unwrap();
            assert_eq!(handed_on, wire[..PREFIX], "{cuts:?}");
            assert!(untouched, "{cuts:?}");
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

    /// Under pressure a health check reaches its handler, which says so, and a
    /// push isn't read, its body there already or still to come.
    #[tokio::test]
    async fn a_health_check_is_answered_under_pressure() {
        let pipeline = Arc::new(pipeline(MB as u64, 0).await);
        let layer = grpc(&pipeline, 4 * MB);
        let _other = pipeline.reserve(900 * KB).unwrap();
        assert!(!pipeline.is_ready());
        for (path, refused) in [
            ("/vector.Vector/HealthCheck", None),
            ("/scalo.transport.v1.Transport/HealthCheck", None),
            ("/vector.Vector/PushEvents", Some(Code::Unavailable)),
        ] {
            let body = Some(Bytes::from(message(0, 0)));
            for frames in [vec![body.clone()], vec![None, body]] {
                let got = call(&layer, path, Frames(frames.into())).await;
                assert_eq!(got.map(|e| e.code()), refused, "{path}");
            }
        }
    }

    /// scalo's hold counts the body it decodes once, and covers what it keeps.
    #[tokio::test]
    async fn a_message_scalo_decodes_is_charged_once() {
        let pipeline = Arc::new(pipeline(4 * MB as u64, 0).await);
        let reserved = || pipeline.memory_guard().reserved_bytes();
        let metrics = Arc::new(Metrics::default());
        let layer = ReserveLayer::grpc(Arc::clone(&pipeline), metrics, "grpc", 4 * MB);
        let budget = InFlightBudget::from_source(Arc::new(layer.clone()));
        let (held, taken) = layer.run(|| {
            HERE.with(|here| here.charge(MB)).unwrap();
            let mut held = budget.try_reserve(0).unwrap();
            held.grow(MB, BytesKind::Arrived).unwrap();
            assert_eq!(reserved(), (MB + WAITING) as u64, "as the body arrived");
            held.grow(MB, BytesKind::ToAllocate).unwrap();
            assert_eq!(reserved(), 2 * MB as u64, "while it decodes");
            held.shrink_to(MB + KB);
            assert_eq!(reserved(), (MB + KB) as u64, "what the records keep");
            held
        });
        drop(held);
        assert_eq!(reserved(), (MB + KB) as u64, "the records have it now");
        drop(taken);
        assert_eq!(reserved(), 0);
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

    /// A budget over the guard's total grows and shrinks that total, says which
    /// refusal is for good, and leaves a request's bytes for its records.
    #[tokio::test]
    async fn a_byte_source_draws_on_the_guards_total() {
        let pipeline = Arc::new(pipeline(1000, 0).await);
        let reserved = || pipeline.memory_guard().reserved_bytes();
        let layer = http(&pipeline);
        let budget = InFlightBudget::from_source(Arc::new(layer.clone()));
        assert_eq!((budget.max_bytes(), budget.available()), (750, 750));

        let (held, taken) = layer.run(|| {
            let mut held = budget.try_reserve(0).unwrap();
            held.grow(300, BytesKind::Arrived).unwrap();
            held.grow(400, BytesKind::ToAllocate).unwrap();
            assert_eq!(
                (held.bytes(), reserved(), budget.available()),
                (700, 700, 300)
            );
            held.shrink_to(500);
            held.shrink_to(600);
            assert_eq!((held.bytes(), reserved()), (500, 500));

            let past_the_cap = held.grow(251, BytesKind::ToAllocate);
            assert!(matches!(past_the_cap, Err(NoRoom::Never { .. })));
            let other = pipeline.reserve(400).unwrap();
            let beside = held.grow(200, BytesKind::ToAllocate);
            assert!(matches!(beside, Err(NoRoom::Now { .. })), "{beside:?}");
            assert_eq!(held.bytes(), 500, "a refusal takes nothing");
            drop(other);
            held
        });
        assert_eq!((held.bytes(), taken.bytes()), (0, 500));
        drop(held);
        assert_eq!(reserved(), 500, "the records have it now");
        drop(taken);

        let outside = budget.try_reserve(600).unwrap();
        assert_eq!(reserved(), 600);
        drop(outside);
        assert_eq!(reserved(), 0);
    }

    /// The brake turns a request down at its first byte, and one already being
    /// read goes on.
    #[tokio::test]
    async fn a_byte_source_brakes_before_the_first_byte() {
        let (usage, source) = Usage::of(100);
        let pipeline = Arc::new(pipeline_reading(source, 1000, 0).await);
        let budget = InFlightBudget::from_source(Arc::new(http(&pipeline)));
        let mut first = budget.try_reserve(0).unwrap();
        first.grow(50, BytesKind::Arrived).unwrap();
        usage.set(850);
        first.grow(50, BytesKind::Arrived).unwrap();
        drop(first);
        let mut second = budget.try_reserve(0).unwrap();
        let braked = second.grow(1, BytesKind::Arrived);
        assert!(matches!(braked, Err(NoRoom::Now { .. })), "{braked:?}");
        usage.set(100);
        second.grow(1, BytesKind::Arrived).unwrap();
    }

    /// A request alone may pass the guard's limit, whatever it gave back itself
    /// a moment ago.
    #[tokio::test]
    async fn a_request_does_not_wait_for_its_own_freed_bytes() {
        let pipeline = Arc::new(pipeline(1000, 0).await);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(60)).await;
        let mut hold = http(&pipeline).open();
        hold.try_grow(900, BytesKind::ToAllocate).unwrap();
        hold.shrink_to(800);
        hold.try_grow(300, BytesKind::ToAllocate).unwrap();
        assert_eq!(hold.bytes(), 1100);
    }
}
