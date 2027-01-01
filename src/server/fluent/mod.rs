// Project:   dfe-receiver
// File:      src/server/fluent/mod.rs
// Purpose:   Fluent Forward protocol handler (msgpack over TCP)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Fluent Forward protocol handler.
//!
//! Accepts data from Fluentd and Fluent Bit agents over the Forward
//! protocol (msgpack over TCP). Supports Message, Forward, PackedForward and
//! gzip CompressedPackedForward modes.
//!
//! Standard port: 24224

pub mod convert;
pub mod scan;

use std::borrow::Cow;
use std::future::poll_fn;
use std::io;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::task::{Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use scalo::backoff::Backoff;
use scalo::logger::log_debounced;
use scalo::tls::ServerTlsOptions;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::buffer::Disposal;
use crate::config::FluentConfig;
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::reserve::REFUSAL_LOG_INTERVAL_MS;
use crate::pipeline::{Acks, PipelineState, Reservation, growing, trim};
use crate::server::charged::ReserveLayer;
use crate::server::estimate::{Tally, UNCOUNTED};
use crate::server::frame_clock::{Clocked, Quiet};
use crate::server::hold::hold_until_settled;
use crate::server::http::Accept;
use crate::server::listen::{Sampled, listen};
use crate::server::raw_tcp::{RawTcp, Serve};
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};
use convert::{Converted, Refused, Wire, extract_chunk_id, unsupported_compression};
use scan::{Scan, Scanner};

/// The transport label the Fluent Forward listener counts under.
const TRANSPORT: &str = "fluent";

static NOT_TAKEN_LOGGED: AtomicU64 = AtomicU64::new(0);
static READ_FAILED: Sampled = Sampled::new();
static ACK_FAILED: Sampled = Sampled::new();
static UNREADABLE: Sampled = Sampled::new();
static OVERSIZE: Sampled = Sampled::new();
static UNSUPPORTED: Sampled = Sampled::new();
static NO_ROOM: Sampled = Sampled::new();

// ---------------------------------------------------------------------------
// TCP per-connection handler
// ---------------------------------------------------------------------------

/// Write the `{"ack": chunk}` response the Forward protocol returns for a chunk
/// the server took.
async fn send_ack<S: AsyncWrite + Unpin>(stream: &mut S, chunk: &str, peer_addr: SocketAddr) {
    let ack = rmpv::Value::Map(vec![(
        rmpv::Value::String("ack".into()),
        rmpv::Value::String(chunk.into()),
    )]);
    let mut ack_buf = Vec::new();
    if rmpv::encode::write_value(&mut ack_buf, &ack).is_err() {
        return;
    }
    let sent = async {
        stream.write_all(&ack_buf).await?;
        // TLS holds a write back until it is flushed.
        stream.flush().await
    };
    if let Err(e) = sent.await
        && let Some(total) = ACK_FAILED.due()
    {
        warn!(peer = %peer_addr, error = %e, total, "Failed to send Fluent ACK (1 in 100)");
    }
}

/// Count and log a message of `bytes`, whole or not yet, that is over `limit`.
fn refuse_oversize(bytes: usize, limit: usize, peer_addr: SocketAddr, metrics: &Metrics) {
    metrics.inc_body_size_rejected(TRANSPORT);
    if let Some(total) = OVERSIZE.due() {
        warn!(peer = %peer_addr, bytes, limit, total, "Fluent Forward message exceeded max size, closing connection (1 in 100)");
    }
}

/// Count a message refused for `reason` before the end of it was found.
fn refuse_unfinished(reason: DropReason, metrics: &Metrics) {
    metrics.inc_requests_total(TRANSPORT);
    metrics.inc_requests_error(TRANSPORT);
    metrics.add_records_dropped(TRANSPORT, reason, 1);
}

/// Count and log a whole message not taken for `e`, and return the reason its
/// records are dropped for.
fn refuse_whole(
    e: &Refused,
    sent_again: bool,
    peer_addr: SocketAddr,
    metrics: &Metrics,
) -> DropReason {
    if log_debounced(&NOT_TAKEN_LOGGED, REFUSAL_LOG_INTERVAL_MS) {
        warn!(peer = %peer_addr, error = %e, sent_again, "Fluent Forward message not taken");
    }
    metrics.inc_requests_error(TRANSPORT);
    if matches!(e, Refused::TooBig(_)) {
        metrics.inc_body_size_rejected(TRANSPORT);
        DropReason::Rejected
    } else {
        metrics.record_backpressure();
        DropReason::Unavailable
    }
}

/// Bytes off the wire that no record could be made of.
struct Unread<'a> {
    bytes: Cow<'a, [u8]>,
    why: String,
    records: u64,
}

impl<'a> Unread<'a> {
    /// All of `message` where it isn't Forward, or the entries of it that
    /// aren't records, taken from `records`.
    fn in_message(
        message: &'a [u8],
        records: &mut std::result::Result<Converted, Refused>,
        peer_addr: SocketAddr,
    ) -> Option<Self> {
        let (bytes, why, records) = match records {
            Ok(converted) if converted.skips > 0 => {
                let why = if converted.cut {
                    "an entry is not a time and a map, cut to its start"
                } else {
                    "an entry is not a time and a map"
                };
                let skipped = std::mem::take(&mut converted.skipped);
                (Cow::Owned(skipped), why.to_owned(), converted.skips)
            }
            Err(Refused::Malformed(e)) => {
                let records = Wire::of(message).records() as u64;
                (Cow::Borrowed(message), e.public_message(), records)
            }
            _ => return None,
        };
        debug!(peer = %peer_addr, error = %why, "Fluent Forward parse error");
        Some(Self {
            bytes,
            why,
            records,
        })
    }

    /// Dead-letter them, which comes before their message is acknowledged.
    /// While the DLQ can't take them the connection is held, for no longer than
    /// `patience` where the sender keeps the message. An error is why the
    /// connection has to close, with nothing counted yet.
    async fn set_aside(
        &self,
        pipeline: &PipelineState,
        metrics: &Metrics,
        shutdown: &CancellationToken,
        patience: Option<Duration>,
        ingest: &Ingest,
    ) -> std::result::Result<(), DropReason> {
        let started = Instant::now();
        let ingest = &pipeline.pin(ingest.clone());
        let mut failures = 0_u32;
        loop {
            match pipeline
                .set_aside(self.bytes.to_vec(), &self.why, ingest)
                .await
            {
                Disposal::Refused => metrics.record_backpressure(),
                settled => {
                    metrics.add_parse_failures(TRANSPORT, self.records);
                    if settled == Disposal::Dropped {
                        metrics.add_records_dropped(TRANSPORT, DropReason::Rejected, self.records);
                    }
                    return Ok(());
                }
            }
            if patience.is_some_and(|patience| started.elapsed() >= patience) {
                return Err(DropReason::Unavailable);
            }
            failures = failures.saturating_add(1);
            let wait = tokio::time::sleep(Backoff::TRANSIENT.delay(failures));
            if shutdown.run_until_cancelled(wait).await.is_none() {
                return Err(DropReason::Shutdown);
            }
        }
    }
}

/// What one message off the wire came to.
enum Read {
    /// Its chunk id, and its records or why there are none.
    Message(Option<String>, std::result::Result<Converted, Refused>),
    /// Compressed with a codec the receiver can't read.
    Unsupported(String),
}

/// Decode `message` and make its records, holding the memory each step takes
/// ahead of it, and `room` bytes to start with.
fn read_message(message: &[u8], tally: Option<&Tally>, room: usize, limit: usize) -> Read {
    let decoded = tally.map_or(0, |tally| tally.decoded);
    if let Err(refused) = convert::hold(decoded.max(room)) {
        return Read::Message(None, Err(refused));
    }
    let (chunk, records) = match rmpv::decode::read_value(&mut &message[..]) {
        Ok(msg) => {
            if let Some(codec) = unsupported_compression(&msg) {
                return Read::Unsupported(codec);
            }
            (extract_chunk_id(&msg), convert::records(&msg, tally, limit))
        }
        Err(e) => {
            let e = Error::Validation(format!("Fluent Forward message does not decode: {e}"));
            let chunk = Wire::of(message).chunk().map(str::to_owned);
            (chunk, Err(e.into()))
        }
    };
    if matches!(records, Err(Refused::Malformed(_)))
        && let Err(refused) = convert::hold_aside(0, message)
    {
        return Read::Message(chunk, Err(refused));
    }
    Read::Message(chunk, records)
}

/// How a connection's messages find room in memory.
#[derive(Clone)]
struct Room {
    reserve: ReserveLayer,
    /// How long a message with a `chunk` waits for it:
    /// `server.connections.frame_timeout_ms`.
    patience: Duration,
}

impl Room {
    /// Read `message` with the memory it takes reserved. One there is no room
    /// for is tried again, and reserves nothing between tries, so two
    /// connections can't block each other. A message with a `chunk` gives up
    /// once the wait runs out, because its sender keeps the chunk. One without
    /// gives up only where it couldn't fit beside the others that wait. `None`
    /// at shutdown.
    async fn read(
        &self,
        message: &[u8],
        limit: usize,
        metrics: &Metrics,
        shutdown: &CancellationToken,
    ) -> Option<(Read, Reservation)> {
        let tally = (message.len() > UNCOUNTED).then(|| Tally::of(message));
        let started = Instant::now();
        let (mut sent_again, mut waiting) = (None, None);
        let (mut room, mut failures) = (0, 0_u32);
        loop {
            let (read, mut reserved) = self
                .reserve
                .run(|| read_message(message, tally.as_ref(), room, limit));
            let Read::Message(_, Err(Refused::NoRoom(bytes))) = &read else {
                return Some((read, reserved));
            };
            room = room.max(*bytes);
            // What it got so far isn't another request's.
            reserved.keep(0);
            let sent_again = *sent_again.get_or_insert_with(|| Wire::of(message).chunk().is_some());
            let waiting = waiting.get_or_insert_with(|| self.reserve.waiting(message.len()));
            let gives_up = if sent_again {
                started.elapsed() >= self.patience
            } else {
                waiting.give_up(room)
            };
            if gives_up {
                return Some((read, reserved));
            }
            drop((read, reserved));
            failures = failures.saturating_add(1);
            metrics.record_backpressure();
            let wait = tokio::time::sleep(Backoff::TRANSIENT.delay(failures));
            shutdown.run_until_cancelled(wait).await?;
        }
    }
}

/// Count what `buffered` holds and nobody has, as the connection ends for
/// `reason`. A message with a `chunk` is its sender's to send again.
fn count_unread(buffered: &[u8], reason: DropReason, metrics: &Metrics) {
    let (mut read, mut records) = (0, 0);
    for message in convert::values(buffered) {
        read += message.len();
        let message = Wire::of(message);
        if message.chunk().is_none() {
            records += message.records() as u64;
        }
    }
    metrics.add_records_dropped(TRANSPORT, reason, records);
    let cut = u64::from(read < buffered.len());
    metrics.add_records_dropped(TRANSPORT, DropReason::Incomplete, cut);
}

/// Send a chunk's records, then dead-letter the entries of it that aren't. An
/// error is why it gets no ack.
#[expect(clippy::too_many_arguments, reason = "one value from each side")]
async fn settle_chunk(
    pipeline: &PipelineState,
    metrics: &Metrics,
    shutdown: &CancellationToken,
    patience: Duration,
    acks: &Acks,
    ingest: &Ingest,
    mut reserved: Reservation,
    payloads: Vec<Bytes>,
    unread: Option<Unread<'_>>,
) -> std::result::Result<(), DropReason> {
    // One chunk's records and its bad entries go to one org across a reload.
    let ingest = &pipeline.pin(ingest.clone());
    let aside = unread.map(|unread| (reserved.split(convert::aside(&unread.bytes)), unread));
    let outcome = pipeline
        .process_reserved(reserved, payloads, acks, None, ingest)
        .await
        .resend_unread();
    if let Some(e) = outcome.unavailable {
        debug!(error = %e, accepted = outcome.accepted, "Fluent Forward chunk's records not taken");
        metrics.record_backpressure();
        return Err(DropReason::Unavailable);
    }
    if let Some((_held, unread)) = aside {
        unread
            .set_aside(pipeline, metrics, shutdown, Some(patience), ingest)
            .await?;
    }
    // The ack covers a record refused for good too: Forward has no refusal,
    // and a resend would be refused again.
    metrics.add_records_dropped(TRANSPORT, DropReason::Rejected, outcome.rejected as u64);
    if outcome.rejected == 0 {
        metrics.inc_requests_success(TRANSPORT);
    } else {
        metrics.inc_requests_error(TRANSPORT);
    }
    Ok(())
}

/// Read more of `stream` onto `pending`, through the stack: a connection
/// waiting for its sender holds no read buffer, and `pending` gives back what it
/// grew by.
async fn read_more<S: AsyncRead + Unpin>(
    stream: &mut S,
    pending: &mut Vec<u8>,
) -> io::Result<usize> {
    poll_fn(|cx| {
        let mut chunk = [const { MaybeUninit::uninit() }; 16 * 1024];
        let mut read = ReadBuf::uninit(&mut chunk);
        let polled = Pin::new(&mut *stream).poll_read(cx, &mut read);
        if polled.is_pending() {
            trim(pending);
        }
        ready!(polled)?;
        pending.extend_from_slice(read.filled());
        Poll::Ready(Ok(read.filled().len()))
    })
    .await
}

/// Handle a single Fluent Forward TCP connection.
///
/// Reads msgpack values from the stream, converts them to JSON, and
/// processes through the pipeline.
///
/// A message carrying the `chunk` option is acknowledged only once the
/// pipeline has settled every record in it, and, with `acks` holding, every
/// destination confirmed them. One it could not take gets no ack and the
/// connection closes, which the Forward protocol's senders read as "resend the
/// chunk". So does one past a limit, or that finds no room to decode once
/// [`Room`] gives up. A message without `chunk` has no ack to withhold, so it is
/// held, and the socket not read, until there is room for it and the pipeline
/// takes its records. One past a limit, or that [`Room`] gives up on, is dropped
/// and the next one read. A message that isn't Forward, and an entry that isn't
/// a record, is dead-lettered before the ack. The connection closes on one that
/// isn't an array.
#[allow(clippy::too_many_arguments)]
async fn handle_tcp_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: Clocked<S>,
    room: Room,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
    shutdown: CancellationToken,
    peer_addr: SocketAddr,
    max_buffer_size: usize,
) {
    // A Forward frame carries no credential, and the converter writes `_source`.
    let ingest = Ingest::built(Principal::Listener(TRANSPORT), convert::SOURCE).without_refusals();
    let clock = stream.clock();
    let mut pending = Vec::new();
    let mut scanner = Scanner::default();
    // What is buffered between reads, charged against the memory guard.
    let mut buffered = pipeline.buffer_lease();

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                debug!(peer = %peer_addr, "Fluent Forward connection closing (shutdown)");
                break;
            }
            result = read_more(&mut stream, &mut pending) => {
                let n = match result {
                    Ok(0) => {
                        debug!(peer = %peer_addr, "Fluent Forward client disconnected");
                        break;
                    }
                    Ok(n) => n,
                    // A TLS client that left without a `close_notify`.
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && pending.is_empty() => {
                        debug!(peer = %peer_addr, "Fluent Forward client disconnected");
                        break;
                    }
                    Err(e) => {
                        if let Some(total) = READ_FAILED.due() {
                            warn!(peer = %peer_addr, error = %e, total, "Fluent Forward read error (1 in 100)");
                        }
                        break;
                    }
                };

                buffered.resize(0);
                let mut done = 0;
                metrics.add_bytes_received("fluent", n as u64);

                // Decode each value once the scan finds its end, so a value is
                // decoded once rather than on every read until it completes.
                loop {
                    let consumed = match scanner.scan(&pending[done..]) {
                        Scan::Complete(len) => len,
                        Scan::Incomplete => break,
                        refused @ (Scan::OverBudget | Scan::Malformed) => {
                            if let Some(total) = UNREADABLE.due() {
                                warn!(peer = %peer_addr, error = ?refused, total, "Fluent Forward message can't be read, closing the connection (1 in 100)");
                            }
                            // Where the next message starts isn't known either.
                            metrics.inc_parse_failure("fluent");
                            refuse_unfinished(DropReason::Rejected, &metrics);
                            return;
                        }
                    };
                    metrics.inc_requests_total("fluent");
                    if consumed > max_buffer_size {
                        refuse_oversize(consumed, max_buffer_size, peer_addr, &metrics);
                        metrics.inc_requests_error("fluent");
                        count_unread(&pending[done..], DropReason::Oversize, &metrics);
                        return;
                    }
                    let message = &pending[done..done + consumed];
                    let Some((read, mut reserved)) = room.read(message, max_buffer_size, &metrics, &shutdown).await else {
                        debug!(peer = %peer_addr, "Fluent Forward connection closing (shutdown before a message had room)");
                        metrics.inc_requests_error("fluent");
                        count_unread(&pending[done..], DropReason::Shutdown, &metrics);
                        return;
                    };
                    let (chunk_id, mut records) = match read {
                        Read::Message(chunk_id, records) => (chunk_id, records),
                        // Not acknowledged, so the sender keeps the chunk and resends.
                        Read::Unsupported(codec) => {
                            if let Some(total) = UNSUPPORTED.due() {
                                warn!(peer = %peer_addr, codec = ?codec, total, "Fluent Forward chunk uses an unsupported compression codec (gzip only), closing the connection without an ack (1 in 100)");
                            }
                            metrics.inc_parse_failure("fluent");
                            metrics.inc_requests_error("fluent");
                            count_unread(&pending[done..], DropReason::Rejected, &metrics);
                            return;
                        }
                    };
                    let mut unread = Unread::in_message(message, &mut records, peer_addr);
                    // A sender that keeps the message sends the bad entries again with
                    // the records, so they wait until those are taken.
                    let with_records = unread.take_if(|_| chunk_id.is_some() && records.is_ok());
                    if let Some(unread) = unread {
                        let patience = chunk_id.is_some().then_some(Duration::ZERO);
                        if let Err(reason) = unread.set_aside(&pipeline, &metrics, &shutdown, patience, &ingest).await {
                            debug!(peer = %peer_addr, reason = reason.label(), "Fluent Forward connection closing (the dead-letter queue didn't take a message)");
                            metrics.inc_requests_error("fluent");
                            count_unread(&pending[done..], reason, &metrics);
                            return;
                        }
                    }

                    match (records.map(|converted| converted.payloads), chunk_id.as_deref()) {
                        (Ok(payloads), Some(chunk)) => {
                            let taken = settle_chunk(
                                &pipeline, &metrics, &shutdown, room.patience, &acks, &ingest, reserved, payloads, with_records,
                            );
                            if let Err(reason) = taken.await {
                                // No ack is the Forward protocol's retry signal; closing makes the
                                // sender see it now rather than at its ack timeout.
                                debug!(peer = %peer_addr, reason = reason.label(), "Fluent Forward chunk not taken; withholding the ack");
                                metrics.inc_requests_error("fluent");
                                count_unread(&pending[done + consumed..], reason, &metrics);
                                return;
                            }
                            send_ack(&mut stream, chunk, peer_addr).await;
                        }
                        (Ok(payloads), None) => {
                            if !hold_until_settled(&pipeline, &mut reserved, &payloads, &metrics, "fluent", &shutdown, &acks, &ingest).await {
                                debug!(peer = %peer_addr, "Fluent Forward connection closing (shutdown during a hold)");
                                count_unread(&pending[done + consumed..], DropReason::Shutdown, &metrics);
                                return;
                            }
                        }
                        (Err(e @ (Refused::NoRoom(_) | Refused::TooBig(_))), _) => {
                            // One not decoded has no chunk id read yet.
                            let sent_again = Wire::of(message).chunk().is_some();
                            let reason = refuse_whole(&e, sent_again, peer_addr, &metrics);
                            // Closing with no ack tells the sender to send it again.
                            if sent_again {
                                count_unread(&pending[done..], reason, &metrics);
                                return;
                            }
                            count_unread(message, reason, &metrics);
                        }
                        // A malformed message fails the same way every time it is sent.
                        (Err(Refused::Malformed(_)), chunk) => {
                            metrics.inc_requests_error("fluent");
                            if !convert::is_array(message) {
                                // The peer isn't speaking Forward, so what follows isn't dead-lettered.
                                let behind = u64::from(pending.len() > done + consumed);
                                metrics.add_records_dropped(TRANSPORT, DropReason::Rejected, behind);
                                return;
                            }
                            if let Some(chunk) = chunk {
                                send_ack(&mut stream, chunk, peer_addr).await;
                            }
                        }
                    }

                    done += consumed;
                    scanner = Scanner::default();
                    clock.frame_ended();
                }
                pending.drain(..done);
                // The limit is on what is left: whole messages read with it are gone.
                if pending.len() > max_buffer_size {
                    refuse_oversize(pending.len(), max_buffer_size, peer_addr, &metrics);
                    refuse_unfinished(DropReason::Oversize, &metrics);
                    return;
                }
                if !buffered.resize(growing(pending.len())) {
                    if let Some(total) = NO_ROOM.due() {
                        warn!(peer = %peer_addr, bytes = pending.len(), total, "Fluent Forward message does not fit the memory limit, closing connection (1 in 100)");
                    }
                    metrics.record_backpressure();
                    refuse_unfinished(DropReason::Unavailable, &metrics);
                    return;
                }
                clock.holding(!pending.is_empty());
            }
        }
    }
    // A message its connection ended part way through.
    let cut = u64::from(!pending.is_empty());
    metrics.add_records_dropped(TRANSPORT, DropReason::Incomplete, cut);
}

/// What each connection reads with.
#[derive(Clone)]
struct Connection {
    room: Room,
    pipeline: Arc<PipelineState>,
    acks: Acks,
    max_buffer_size: usize,
    idle: Option<Duration>,
}

impl Serve for Connection {
    async fn serve<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        self,
        stream: S,
        peer: SocketAddr,
        accept: Accept,
        shutdown: CancellationToken,
    ) {
        handle_tcp_connection(
            accept.clock(stream).closing_idle(self.idle),
            self.room,
            self.pipeline,
            accept.metrics,
            self.acks,
            shutdown,
            peer,
            self.max_buffer_size,
        )
        .await;
    }
}

// ---------------------------------------------------------------------------
// Protocol handler
// ---------------------------------------------------------------------------

/// Fluent Forward protocol handler.
pub struct FluentHandler {
    config: FluentConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl FluentHandler {
    pub fn new(config: FluentConfig, pipeline: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        Self {
            config,
            pipeline,
            metrics,
            bound: BoundAddr::default(),
        }
    }

    /// The address the listener bound, once [`ProtocolHandler::start`] binds it.
    #[must_use]
    pub fn bound_addr(&self) -> BoundAddr {
        self.bound.clone()
    }
}

#[async_trait::async_trait]
impl ProtocolHandler for FluentHandler {
    fn name(&self) -> &'static str {
        "fluent-forward"
    }

    fn bind_address(&self) -> &str {
        &self.config.bind_address
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        let addr: SocketAddr = self
            .config
            .bind_address
            .parse()
            .map_err(|e| Error::Config(format!("invalid Fluent Forward bind address: {e}")))?;

        let server = self.pipeline.config().server;
        let options = ServerTlsOptions::default();
        let tls =
            super::tls::load_server_tls(&self.config.tls, &server.connections, options).await?;

        let acks = self
            .pipeline
            .acks("fluent", self.config.acknowledgements, None);

        let listener = listen(addr)
            .map_err(|e| Error::Server(format!("failed to bind Fluent Forward listener: {e}")))?;
        let _serving = self.bound.publish(&listener.local_addr());
        info!(addr = %addr, tls = tls.is_some(), "Fluent Forward listener started");

        let max_buffer_size = self.config.max_message_size;
        let quiet = Quiet::new(self.config.idle_timeout_ms, self.config.tcp_keepalive_secs);
        let connection = Connection {
            room: Room {
                reserve: ReserveLayer::new(
                    self.pipeline.clone(),
                    self.metrics.clone(),
                    TRANSPORT,
                    max_buffer_size,
                ),
                patience: Duration::from_millis(server.connections.frame_timeout_ms),
            },
            pipeline: self.pipeline.clone(),
            acks,
            max_buffer_size,
            idle: quiet.idle,
        };
        let listening = RawTcp {
            name: "Fluent Forward listener".into(),
            // Forward carries no credential, so the IP filter and the TLS
            // handshake are the whole admission surface on this port.
            accept: Accept::new(&server, self.metrics.clone(), TRANSPORT),
            tls,
            keepalive: quiet.keepalive,
        };
        listening.run(listener, connection, shutdown).await;

        info!("Fluent Forward server stopped");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;
    use crate::pipeline::reserve::tests::pipeline;
    #[cfg(feature = "otlp")]
    use crate::relay::testing;

    /// A reload while a chunk's records are being stored moves neither them nor
    /// its bad entries to the org the listener has next.
    #[cfg(feature = "otlp")]
    #[tokio::test]
    async fn a_chunk_goes_to_one_org_across_a_reload() {
        let dir = testing::folder();
        let mut config = testing::config(dir.path());
        config.routing.default_org_id = "acme".to_string();
        let state = PipelineState::with_governor(
            scalo::config::shared::SharedConfig::new(config.clone()),
            CancellationToken::new(),
            None,
            None,
        );
        let state = Arc::new(Box::pin(state).await.unwrap());
        let reserve = ReserveLayer::new(Arc::clone(&state), Arc::default(), TRANSPORT, 1 << 20);
        let ((), reserved) = reserve.run(|| ());
        let (metrics, shutdown, acks) = (
            Metrics::default(),
            CancellationToken::new(),
            Acks::at_enqueue(),
        );
        let ingest =
            Ingest::built(Principal::Listener(TRANSPORT), convert::SOURCE).without_refusals();
        let unread = Unread {
            bytes: b"bad entry".into(),
            why: "not a record".to_string(),
            records: 1,
        };
        let payloads = vec![Bytes::from_static(br#"{"n":1}"#)];
        let mut settled = std::pin::pin!(settle_chunk(
            &state,
            &metrics,
            &shutdown,
            Duration::ZERO,
            &acks,
            &ingest,
            reserved,
            payloads,
            Some(unread),
        ));
        let first = poll_fn(|cx| Poll::Ready(settled.as_mut().poll(cx).is_pending()));
        assert!(first.await, "stored before the reload");

        config.routing.default_org_id = "beta".to_string();
        state.rebuild_components(&config).await.unwrap();
        settled.await.unwrap();

        let stored = testing::stored(dir.path()).await.concat();
        let orgs: Vec<_> = stored.iter().map(|record| &record["_org_id"]).collect();
        assert_eq!(orgs, ["acme", "acme"], "{stored:?}");
    }

    #[test]
    fn test_default_config() {
        let config = FluentConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.bind_address, "0.0.0.0:24224");
        assert_eq!(config.max_message_size, 32 * 1024 * 1024);
        assert!(!config.tls.enabled);
    }

    /// `[tag, [[time, {"m": text}], ...], {"chunk": chunk}?]` on the wire.
    fn forward(entries: usize, chunk: Option<&str>) -> Vec<u8> {
        use rmpv::Value;
        let record = Value::Map(vec![("m".into(), "x".repeat(100).into())]);
        let entry = Value::Array(vec![1_700_000_000.into(), record]);
        let mut message = vec!["tag".into(), Value::Array(vec![entry; entries])];
        message.extend(chunk.map(|chunk| Value::Map(vec![("chunk".into(), chunk.into())])));
        let mut wire = Vec::new();
        rmpv::encode::write_value(&mut wire, &Value::Array(message)).unwrap();
        wire
    }

    /// A message with no room for its decoded values is refused before they
    /// are made.
    #[tokio::test]
    async fn a_message_is_held_at_its_decoded_size_before_the_decode() {
        let pipeline = Arc::new(pipeline(4 << 20, 0).await);
        let reserve = ReserveLayer::new(Arc::clone(&pipeline), Arc::default(), TRANSPORT, 1 << 20);
        let message = forward(1000, None);
        let tally = Tally::of(&message);
        let _other = pipeline.reserve((4 << 20) - tally.decoded + 1).unwrap();
        let (read, _) = reserve.run(|| read_message(&message, Some(&tally), 0, 1 << 20));
        let Read::Message(None, Err(Refused::NoRoom(bytes))) = read else {
            panic!("read with no room");
        };
        assert_eq!(bytes, tally.decoded);
    }

    /// A bad entry too large to copy whole is kept by its start, and the record
    /// beside it is taken.
    #[tokio::test]
    async fn a_large_bad_entry_costs_no_record_beside_it() {
        use rmpv::Value;
        let record = Value::Map(vec![("m".into(), "x".into())]);
        let good = Value::Array(vec![1.into(), record]);
        let bad = Value::from("x".repeat(100_000));
        let packed = [&good, &bad]
            .into_iter()
            .fold(Vec::new(), |mut wire, entry| {
                rmpv::encode::write_value(&mut wire, entry).unwrap();
                wire
            });
        for entries in [Value::Array(vec![good.clone(), bad.clone()]), packed.into()] {
            let mut message = Vec::new();
            let parts = Value::Array(vec!["tag".into(), entries]);
            rmpv::encode::write_value(&mut message, &parts).unwrap();
            let tally = Tally::of(&message);
            let mut cap = 3 << 20;
            for cut in [false, true] {
                let pipeline = Arc::new(pipeline(4 << 20, cap).await);
                let reserve = ReserveLayer::new(pipeline, Arc::default(), TRANSPORT, 1 << 20);
                let (read, held) = reserve.run(|| read_message(&message, Some(&tally), 0, 1 << 20));
                let Read::Message(None, Ok(converted)) = read else {
                    panic!("not read with a cap of {cap}");
                };
                assert_eq!((converted.payloads.len(), converted.skips), (1, 1));
                assert_eq!(converted.cut, cut);
                assert_eq!(converted.skipped.len() == UNCOUNTED, cut);
                // One byte short of what it takes with the whole entry aside.
                cap = held.bytes() - 1;
            }
        }
    }

    /// Two messages with no room wait for it holding nothing, so either could
    /// be read. Each is read once there is room, holding what it takes. One
    /// that never gets it gives up where its sender keeps it, and waits on
    /// where nobody does.
    #[tokio::test(start_paused = true)]
    async fn a_message_with_no_room_waits_and_holds_nothing() {
        let pipeline = Arc::new(pipeline(4 << 20, 0).await);
        let guard = Arc::clone(pipeline.memory_guard());
        let metrics = Arc::new(Metrics::default());
        let room = Room {
            reserve: ReserveLayer::new(
                Arc::clone(&pipeline),
                Arc::clone(&metrics),
                TRANSPORT,
                1 << 20,
            ),
            patience: Duration::from_secs(30),
        };
        let shutdown = CancellationToken::new();
        let (message, sent_again) = (forward(500, None), forward(500, Some("id")));
        let read = |message| room.read(message, 1 << 20, &metrics, &shutdown);
        let records = |read: Option<(Read, Reservation)>| match read {
            Some((Read::Message(None, Ok(records)), held)) => {
                (records.payloads.len(), !held.is_empty())
            }
            _ => (0, false),
        };

        let other = pipeline.reserve(3 << 20).unwrap();
        let mut waiting = (Box::pin(read(&message)), Box::pin(read(&message)));
        for wait in [&mut waiting.0, &mut waiting.1] {
            assert!(
                tokio::time::timeout(Duration::from_secs(60), wait)
                    .await
                    .is_err(),
                "read with no room"
            );
        }
        assert_eq!(guard.reserved_bytes(), 3 << 20, "held while waiting");
        drop(other);
        assert_eq!(records(waiting.0.await), (500, true));
        assert_eq!(records(waiting.1.await), (500, true));
        assert_eq!(guard.reserved_bytes(), 0);

        let _other = pipeline.reserve(3 << 20).unwrap();
        let gave_up = tokio::time::timeout(Duration::from_secs(40), read(&sent_again)).await;
        assert!(matches!(
            gave_up.unwrap(),
            Some((Read::Message(_, Err(Refused::NoRoom(_))), _))
        ));
        let stopped = Box::pin(read(&message));
        shutdown.cancel();
        assert!(stopped.await.is_none(), "waited past the shutdown");
    }

    /// A connection to `pipeline`, and the task that serves it.
    fn connect(
        pipeline: &Arc<PipelineState>,
        metrics: &Arc<Metrics>,
        shutdown: &CancellationToken,
    ) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
        let room = Room {
            reserve: ReserveLayer::new(
                Arc::clone(pipeline),
                Arc::clone(metrics),
                TRANSPORT,
                1 << 20,
            ),
            patience: Duration::from_millis(300),
        };
        let (client, server) = tokio::io::duplex(1 << 20);
        let stream = Clocked::new(
            server,
            Duration::from_secs(30),
            Arc::clone(metrics),
            TRANSPORT,
        );
        let connection = handle_tcp_connection(
            stream,
            room,
            Arc::clone(pipeline),
            Arc::clone(metrics),
            Acks::at_enqueue(),
            shutdown.clone(),
            "127.0.0.1:24224".parse().unwrap(),
            1 << 20,
        );
        (client, tokio::spawn(connection))
    }

    /// A message past the memory one may take is counted and dropped, and the
    /// ones behind it are taken. One its sender keeps closes the connection to
    /// say so, and what is lost behind it is counted.
    #[tokio::test]
    async fn a_message_past_the_cap_costs_no_other_uncounted() {
        for (chunk, taken, dropped) in [(None, 1, 2_000), (Some("id"), 0, 3)] {
            let pipeline = Arc::new(pipeline(4 << 20, 200_000).await);
            let metrics = Arc::new(Metrics::default());
            let shutdown = CancellationToken::new();
            let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
            let sent = [forward(2_000, chunk), forward(3, None)].concat();
            client.write_all(&sent).await.unwrap();
            drop(client);
            tokio::time::timeout(Duration::from_secs(5), connection)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (
                    metrics.get_requests_success(),
                    metrics.get_records_dropped()
                ),
                (taken, dropped),
                "{chunk:?}"
            );
        }
    }

    /// A message refused before it is whole counts as a failed request, and as
    /// one record dropped for the reason it was refused.
    #[tokio::test]
    async fn an_unfinished_message_counts_for_the_reason_it_is_refused() {
        for (limit, other, oversize, reason) in [
            (64 << 20, 0, 1, "oversize"),
            (4 << 20, 4 << 20, 0, "unavailable"),
        ] {
            let keys = crate::buffer::rejects::CountedKeys::default();
            let _recorder = metrics::set_default_local_recorder(&keys);
            let pipeline = Arc::new(pipeline(limit, 0).await);
            let _other = pipeline.reserve(other).unwrap();
            let metrics = Arc::new(Metrics::default());
            let shutdown = CancellationToken::new();
            let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
            let message = forward(12_000, None);
            assert!(message.len() > 1 << 20);
            // The connection may close before it has read all of this.
            let _ = client.write_all(&message[..message.len() - 1]).await;
            drop(client);
            connection.await.unwrap();
            let counted = (
                metrics.get_body_size_rejected_total(),
                metrics.get_requests_total(),
                metrics.get_requests_error(),
                metrics.get_records_dropped(),
            );
            assert_eq!(counted, (oversize, 1, 1, 1), "{reason}");
            let key = format!("receiver_records_dropped_total{{transport=fluent,reason={reason}}}");
            assert_eq!(keys.get(&key), 1, "{reason}");
        }
    }

    /// A pipeline that dead-letters to files under `dir`.
    async fn dead_lettering(dir: &std::path::Path) -> Arc<PipelineState> {
        let mut config = crate::config::test_config();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".into();
        config.routing.dlq.mode = "file_only".into();
        config.routing.dlq.kafka_enabled = false;
        config.routing.dlq.file_path = dir.display().to_string();
        let shared = crate::config::SharedConfig::new(config);
        let guard = scalo::memory::MemoryGuard::with_usage_source(
            scalo::memory::MemoryGuardConfig {
                limit_bytes: 4 << 20,
                ..Default::default()
            },
            scalo::memory::UsageSource::Reservations,
        );
        let guard = Some(Arc::new(guard));
        let state = PipelineState::with_governor(shared, CancellationToken::new(), None, guard);
        Arc::new(state.await.unwrap())
    }

    /// What can't be read as a record is dead-lettered before its message is
    /// acknowledged, and costs no other record. While the queue takes nothing,
    /// a message its sender keeps gets no ack, and another one is held.
    #[tokio::test]
    async fn what_is_no_record_is_dead_lettered_before_the_ack() {
        use rmpv::Value;
        let wire = |message: Vec<Value>| {
            let mut wire = Vec::new();
            rmpv::encode::write_value(&mut wire, &Value::Array(message)).unwrap();
            wire
        };
        let options = |chunk: Option<&str>| {
            chunk.map(|chunk| Value::Map(vec![("chunk".into(), chunk.into())]))
        };
        let part = |chunk| {
            let record = Value::Map(vec![("m".into(), "x".into())]);
            let good = Value::Array(vec![1.into(), record]);
            let mut message = vec!["tag".into(), Value::Array(vec![good, "bad entry".into()])];
            message.extend(options(chunk));
            wire(message)
        };
        let whole = |chunk| {
            let mut message = vec!["tag".into(), 1.into(), "bad record".into()];
            message.extend(options(chunk));
            wire(message)
        };
        let cases = [
            ("an entry", part(Some("id")), part(None), 2),
            ("a message", whole(Some("id")), whole(None), 1),
        ];
        for (case, kept, unkept, taken) in cases {
            let dir = tempfile::tempdir().unwrap();
            let pipeline = dead_lettering(dir.path()).await;
            let metrics = Arc::new(Metrics::default());
            let shutdown = CancellationToken::new();
            let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
            let sent = [&kept[..], &forward(1, None)].concat();
            client.write_all(&sent).await.unwrap();
            let ack = rmpv::decode::read_value(&mut &read_ack(&mut client).await[..]).unwrap();
            assert_eq!(ack["ack"].as_str(), Some("id"), "{case}");
            let file = dir.path().join("receiver/dlq.ndjson");
            let written = std::fs::read_to_string(&file).unwrap();
            assert_eq!(written.lines().count(), 1, "{case}: {written}");
            drop(client);
            connection.await.unwrap();
            assert_eq!(metrics.get_requests_success(), taken, "{case}");

            let dir = tempfile::tempdir().unwrap();
            let pipeline = dead_lettering(dir.path()).await;
            let metrics = Arc::new(Metrics::default());
            let blocked = dir.path().join("receiver");
            let _ = std::fs::remove_dir_all(&blocked);
            std::fs::write(&blocked, b"not a directory").unwrap();
            let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
            client.write_all(&kept).await.unwrap();
            connection.await.unwrap();
            assert_eq!(client.read(&mut [0; 64]).await.unwrap(), 0, "{case}: acked");
            assert_eq!(metrics.get_records_dropped(), 0, "{case}");

            let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
            client.write_all(&unkept).await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(!connection.is_finished(), "{case}: not held");
            std::fs::remove_file(&blocked).unwrap();
            std::fs::create_dir(&blocked).unwrap();
            drop(client);
            connection.await.unwrap();
            assert_eq!(metrics.get_records_dropped(), 0, "{case}");
            let written = std::fs::read_to_string(blocked.join("dlq.ndjson")).unwrap();
            assert_eq!(written.lines().count(), 1, "{case}: {written}");
        }
    }

    /// A bad entry is dead-lettered and counted once, however often its message
    /// is sent while the records beside it can't be taken.
    #[tokio::test]
    async fn a_message_sent_again_is_dead_lettered_once() {
        use rmpv::Value;
        let totals = crate::metrics::testing::CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let dir = tempfile::tempdir().unwrap();
        let pipeline = dead_lettering(dir.path()).await;
        let (metrics, shutdown) = (Arc::new(Metrics::default()), CancellationToken::new());
        let record = Value::Map(vec![("m".into(), "x".into())]);
        let entries = vec![Value::Array(vec![1.into(), record]), "bad entry".into()];
        let options = Value::Map(vec![("chunk".into(), "id".into())]);
        let message = Value::Array(vec!["tag".into(), Value::Array(entries), options]);
        let mut wire = Vec::new();
        rmpv::encode::write_value(&mut wire, &message).unwrap();
        let dead_letters = || {
            let written = std::fs::read_to_string(dir.path().join("receiver/dlq.ndjson"));
            written.unwrap_or_default().lines().count()
        };

        pipeline.memory_guard().add_bytes(4 << 20);
        for _ in 0..3 {
            let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
            client.write_all(&wire).await.unwrap();
            connection.await.unwrap();
            assert_eq!(client.read(&mut [0; 64]).await.unwrap(), 0, "acknowledged");
        }
        assert_eq!(dead_letters(), 0);
        pipeline.memory_guard().release(4 << 20);

        let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
        client.write_all(&wire).await.unwrap();
        assert_ne!(read_ack(&mut client).await, b"", "not acknowledged");
        drop(client);
        connection.await.unwrap();
        assert_eq!(dead_letters(), 1);
        assert_eq!(totals.total("receiver_parse_failures_total"), 1);
    }

    /// A peer that doesn't speak Forward leaves one dead letter and is closed.
    #[tokio::test]
    async fn a_peer_that_is_not_forward_is_closed() {
        let dir = tempfile::tempdir().unwrap();
        let pipeline = dead_lettering(dir.path()).await;
        let (metrics, shutdown) = (Arc::new(Metrics::default()), CancellationToken::new());
        let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
        client.write_all(b"plain text\n").await.unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(5), connection);
        closed.await.unwrap().unwrap();
        let written = std::fs::read_to_string(dir.path().join("receiver/dlq.ndjson"));
        assert_eq!(written.unwrap().lines().count(), 1);
        assert_eq!(metrics.get_records_dropped(), 1);
    }

    /// The bytes of the next ack.
    async fn read_ack(client: &mut tokio::io::DuplexStream) -> Vec<u8> {
        let mut ack = vec![0; 64];
        let read = tokio::time::timeout(Duration::from_secs(5), client.read(&mut ack));
        let n = read.await.unwrap().unwrap();
        ack.truncate(n);
        ack
    }

    /// A connection that fails is logged for an operator, sampled.
    #[tokio::test]
    async fn a_connection_that_fails_is_logged() {
        let lines = crate::metrics::testing::capture_logs();
        let pipeline = Arc::new(pipeline(4 << 20, 0).await);
        let metrics = Arc::new(Metrics::default());
        let shutdown = CancellationToken::new();
        let unreadable = vec![0x91, 0xc1];
        for (sent, logged) in [
            (unreadable, "Fluent Forward message can't be read"),
            (forward(1, Some("id")), "Failed to send Fluent ACK"),
        ] {
            // One in 100 is logged.
            for _ in 0..100 {
                let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
                client.write_all(&sent).await.unwrap();
                drop(client);
                connection.await.unwrap();
            }
            assert!(lines.text().contains(logged), "{logged}");
        }
    }

    /// Records a connection has read and can't hand on at shutdown are counted
    /// as dropped, but for those their sender keeps.
    #[tokio::test]
    async fn records_with_no_room_are_counted_at_shutdown() {
        let pipeline = Arc::new(pipeline(4 << 20, 0).await);
        let _other = pipeline.reserve(3 << 20).unwrap();
        let metrics = Arc::new(Metrics::default());
        let shutdown = CancellationToken::new();
        let (mut client, connection) = connect(&pipeline, &metrics, &shutdown);
        let first = forward(500, None);
        let (whole, cut) = first.split_at(first.len() - 1);
        client.write_all(whole).await.unwrap();
        // In one read with the end of the first: 3 records, 7 its sender keeps, and a part.
        let behind = [cut, &forward(3, None), &forward(7, Some("id")), &whole[..9]].concat();
        client.write_all(&behind).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while pipeline.memory_guard().reserved_bytes() != 3 << 20
                || metrics.get_requests_total() == 0
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        shutdown.cancel();
        connection.await.unwrap();
        assert_eq!(metrics.get_records_dropped(), 500 + 3 + 1);
    }
}
