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
use scalo::tls::{ServerTls, ServerTlsOptions};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::FluentConfig;
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::reserve::REFUSAL_LOG_INTERVAL_MS;
use crate::pipeline::{Acks, PipelineState, Reservation, growing, trim};
use crate::server::charged::ReserveLayer;
use crate::server::drain::Connections;
use crate::server::estimate::{Tally, UNCOUNTED};
use crate::server::frame_clock::{Clocked, Quiet, keep_alive};
use crate::server::hold::hold_until_settled;
use crate::server::http::{Accept, ConnectionLimits};
use crate::server::ip_filter::IpFilter;
use crate::server::listen::{Sampled, listen};
use crate::server::tls::handshake;
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};
use convert::{Refused, Wire, extract_chunk_id, unsupported_compression};
use scan::{Scan, Scanner};

/// The transport label the Fluent Forward listener counts under.
const TRANSPORT: &str = "fluent";

static NOT_TAKEN_LOGGED: AtomicU64 = AtomicU64::new(0);
static READ_FAILED: Sampled = Sampled::new();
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
    if rmpv::encode::write_value(&mut ack_buf, &ack).is_ok()
        && let Err(e) = stream.write_all(&ack_buf).await
    {
        debug!(peer = %peer_addr, error = %e, "Failed to send Fluent ACK");
    }
}

/// What one message off the wire came to.
enum Read {
    /// Its chunk id, and its records or why there are none.
    Message(Option<String>, std::result::Result<Vec<Bytes>, Refused>),
    /// Not MessagePack.
    Undecodable(rmpv::decode::Error),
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
    let msg = match rmpv::decode::read_value(&mut &message[..]) {
        Ok(msg) => msg,
        Err(e) => return Read::Undecodable(e),
    };
    if let Some(codec) = unsupported_compression(&msg) {
        return Read::Unsupported(codec);
    }
    Read::Message(extract_chunk_id(&msg), convert::records(&msg, tally, limit))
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
            let sent_again = *sent_again.get_or_insert_with(|| Wire::of(message).names_chunk());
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
        if !message.names_chunk() {
            records += message.records() as u64;
        }
    }
    metrics.add_records_dropped(TRANSPORT, reason, records);
    let cut = u64::from(read < buffered.len());
    metrics.add_records_dropped(TRANSPORT, DropReason::Incomplete, cut);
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
/// takes its records. One that can't be read is dropped, and the next one read.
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
    let ingest = Ingest::built(Principal::Listener(TRANSPORT), convert::SOURCE);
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
                    Err(e) => {
                        READ_FAILED.warn(peer_addr, e, "Fluent Forward read error");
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
                            debug!(peer = %peer_addr, scan = ?refused, "Fluent Forward message refused, closing the connection");
                            metrics.inc_requests_total("fluent");
                            metrics.inc_parse_failure("fluent");
                            metrics.inc_requests_error("fluent");
                            return;
                        }
                    };
                    metrics.inc_requests_total("fluent");
                    if consumed > max_buffer_size {
                        OVERSIZE.warn(peer_addr, format_args!("{consumed} bytes, over {max_buffer_size}"), "Fluent Forward message exceeded max size, closing connection");
                        metrics.inc_requests_error("fluent");
                        metrics.inc_body_size_rejected("fluent");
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
                    let (chunk_id, records) = match read {
                        Read::Message(chunk_id, records) => (chunk_id, records),
                        Read::Undecodable(e) => {
                            debug!(peer = %peer_addr, error = %e, "Fluent Forward message does not decode, closing the connection");
                            metrics.inc_parse_failure("fluent");
                            metrics.inc_requests_error("fluent");
                            return;
                        }
                        // Not acknowledged, so the sender keeps the chunk and resends.
                        Read::Unsupported(codec) => {
                            UNSUPPORTED.warn(peer_addr, format_args!("codec {codec:?}"), "Fluent Forward chunk uses an unsupported compression codec (gzip only), closing the connection without an ack");
                            metrics.inc_parse_failure("fluent");
                            metrics.inc_requests_error("fluent");
                            return;
                        }
                    };

                    match (records, chunk_id.as_deref()) {
                        (Ok(payloads), Some(chunk)) => {
                            let outcome = pipeline.process_reserved(reserved, payloads, &acks, None, &ingest).await.resend_unread();
                            if let Some(e) = outcome.unavailable {
                                // No ack is the Forward protocol's retry signal; closing makes the
                                // sender see it now rather than at its ack timeout.
                                debug!(peer = %peer_addr, error = %e, accepted = outcome.accepted, "Fluent Forward chunk not taken; withholding the ack");
                                metrics.inc_requests_error("fluent");
                                metrics.record_backpressure();
                                return;
                            }
                            // The ack covers a record refused for good too: Forward has no refusal,
                            // and a resend would be refused again.
                            metrics.add_records_dropped("fluent", DropReason::Rejected, outcome.rejected as u64);
                            if outcome.rejected == 0 {
                                metrics.inc_requests_success("fluent");
                            } else {
                                metrics.inc_requests_error("fluent");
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
                            let sent_again = Wire::of(message).names_chunk();
                            if log_debounced(&NOT_TAKEN_LOGGED, REFUSAL_LOG_INTERVAL_MS) {
                                warn!(peer = %peer_addr, error = %e, sent_again, "Fluent Forward message not taken");
                            }
                            metrics.inc_requests_error("fluent");
                            let reason = if matches!(e, Refused::TooBig(_)) {
                                metrics.inc_body_size_rejected("fluent");
                                DropReason::Rejected
                            } else {
                                metrics.record_backpressure();
                                DropReason::Unavailable
                            };
                            // Closing with no ack tells the sender to send it again.
                            if sent_again {
                                count_unread(&pending[done..], reason, &metrics);
                                return;
                            }
                            count_unread(message, reason, &metrics);
                        }
                        (Err(Refused::Malformed(e)), chunk) => {
                            debug!(peer = %peer_addr, error = %e, "Fluent Forward parse error");
                            metrics.inc_parse_failure("fluent");
                            metrics.inc_requests_error("fluent");
                            // A malformed message fails the same way every time it is sent.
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
                    let error = format_args!("{} bytes, over {max_buffer_size}", pending.len());
                    OVERSIZE.warn(peer_addr, error, "Fluent Forward buffer exceeded max size, closing connection");
                    break;
                }
                if !buffered.resize(growing(pending.len())) {
                    let error = format_args!("{} bytes", pending.len());
                    NO_ROOM.warn(peer_addr, error, "Fluent Forward message does not fit the memory limit, closing connection");
                    metrics.record_backpressure();
                    break;
                }
                clock.holding(!pending.is_empty());
            }
        }
    }
    // A message its connection ended part way through.
    let cut = u64::from(!pending.is_empty());
    metrics.add_records_dropped(TRANSPORT, DropReason::Incomplete, cut);
}

// ---------------------------------------------------------------------------
// TCP listener
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn run_tcp(
    bind_addr: SocketAddr,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
    shutdown: CancellationToken,
    tls: Option<ServerTls>,
    max_buffer_size: usize,
    ip_filter: IpFilter,
    bound: BoundAddr,
    quiet: Quiet,
) -> Result<()> {
    let listener = listen(bind_addr)
        .map_err(|e| Error::Server(format!("failed to bind Fluent Forward listener: {e}")))?;
    let _serving = bound.publish(&listener.local_addr());

    let tls_enabled = tls.is_some();
    info!(addr = %bind_addr, tls = tls_enabled, "Fluent Forward listener started");

    let limits = pipeline.config().server.connections;
    let accept = Accept {
        ip_filter,
        metrics: metrics.clone(),
        transport: TRANSPORT,
        limits: ConnectionLimits::new(&limits),
    };
    let room = Room {
        reserve: ReserveLayer::new(
            pipeline.clone(),
            metrics.clone(),
            TRANSPORT,
            max_buffer_size,
        ),
        patience: Duration::from_millis(limits.frame_timeout_ms),
    };

    let connections = Connections::default();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                info!("Fluent Forward listener stopping");
                break;
            }
            result = listener.accept() => {
                let (stream, peer_addr) = match result {
                    Ok(conn) => conn,
                    Err(e) => {
                        accept.failed(&e).await;
                        continue;
                    }
                };

                // Reject before the TLS handshake and before any msgpack is read.
                let Some(open) = accept.admit(peer_addr) else {
                    drop(stream);
                    continue;
                };
                if let Some(idle) = quiet.keepalive
                    && let Err(e) = keep_alive(&stream, idle)
                {
                    debug!(peer = %peer_addr, error = %e, "keepalive not set");
                }

                let room = room.clone();
                let pipeline = pipeline.clone();
                let metrics = metrics.clone();
                let acks = acks.clone();
                let conn_shutdown = shutdown.clone();
                let accept = accept.clone();

                if let Some(ref tls) = tls {
                    let tls = tls.clone();
                    let stopping = shutdown.clone();
                    connections.spawn(async move {
                        let _open = open;
                        if !accept.first_byte(&stream, &stopping).await {
                            return;
                        }
                        let secured = handshake(&tls, stream, peer_addr, &metrics);
                        let Some(Some(tls_stream)) = stopping.run_until_cancelled(secured).await else {
                            return;
                        };

                        handle_tcp_connection(
                            accept.clock(tls_stream).closing_idle(quiet.idle), room, pipeline, metrics, acks, conn_shutdown, peer_addr,
                            max_buffer_size,
                        ).await;
                    });
                } else {
                    let stopping = shutdown.clone();
                    connections.spawn(async move {
                        let _open = open;
                        if !accept.first_byte(&stream, &stopping).await {
                            return;
                        }
                        handle_tcp_connection(
                            accept.clock(stream).closing_idle(quiet.idle), room, pipeline, metrics, acks, conn_shutdown, peer_addr,
                            max_buffer_size,
                        ).await;
                    });
                }
            }
        }
    }

    drop(listener);
    connections.drain(TRANSPORT).await;

    Ok(())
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

        let tls = super::tls::load_server_tls(
            &self.config.tls,
            &self.pipeline.config().server.connections,
            ServerTlsOptions::default(),
        )
        .await?;

        // Forward carries no credential, so the IP filter and the TLS
        // handshake are the whole admission surface on this port.
        let ip_filter = IpFilter::from_config(&self.pipeline.config().server.ip_filter);

        let acks = self
            .pipeline
            .acks("fluent", self.config.acknowledgements, None);

        run_tcp(
            addr,
            self.pipeline.clone(),
            self.metrics.clone(),
            acks,
            shutdown,
            tls,
            self.config.max_message_size,
            ip_filter,
            self.bound.clone(),
            Quiet::new(self.config.idle_timeout_ms, self.config.tcp_keepalive_secs),
        )
        .await?;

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
    use super::*;
    use crate::pipeline::reserve::tests::pipeline;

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
            Some((Read::Message(None, Ok(records)), held)) => (records.len(), !held.is_empty()),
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
            patience: Duration::from_secs(30),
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
