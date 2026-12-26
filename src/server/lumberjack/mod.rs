// Project:   dfe-receiver
// File:      src/server/lumberjack/mod.rs
// Purpose:   Lumberjack v2 (Beats) protocol handler
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Lumberjack v2 (Beats) protocol handler.
//!
//! Accepts data from Elastic Beats agents (Filebeat, Winlogbeat, etc.)
//! over TCP/TLS using the Lumberjack v2 wire protocol.
//!
//! Standard port: 5044

pub mod codec;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use scalo::tls::ServerTlsOptions;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::config::LumberjackConfig;
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::reserve::{Growth, SMALL};
use crate::pipeline::{Acks, PipelineState, Reservation, growing, trim};
use crate::server::drain::Connections;
use crate::server::frame_clock::{Clocked, Quiet, keep_alive};
use crate::server::http::Accept;
use crate::server::listen::{Sampled, listen};
use crate::server::tls::handshake;
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};
use codec::{CompressedFrames, Frame, encode_ack, read_frame_held};

/// The transport label the Lumberjack listener counts under.
const TRANSPORT: &str = "lumberjack";

static NOT_TAKEN: Sampled = Sampled::new();
static ACK_FAILED: Sampled = Sampled::new();
static NO_ROOM: Sampled = Sampled::new();
static BAD_FRAME: Sampled = Sampled::new();

// ---------------------------------------------------------------------------
// Per-connection handler
// ---------------------------------------------------------------------------

/// Most memory a connection's unsettled events take. A window past it is
/// settled, and ACKed, in parts: a client may announce 100 000 events of up to
/// 16 MiB each.
const MAX_HELD_BYTES: usize = 16 * 1024 * 1024;

/// What an event takes besides its bytes: its place in two lists that double as
/// they grow, and the smallest allocation.
const EVENT: usize = 3 * (size_of::<bytes::Bytes>() + size_of::<u32>()) + 32;

/// The events read since the last ACK, with their sequence numbers.
#[derive(Default)]
struct Window {
    /// Events the current `Window` frame announced; zero before one arrives.
    size: u32,
    /// Events of the current window read so far, settled or not.
    received: u32,
    sequences: Vec<u32>,
    payloads: Vec<bytes::Bytes>,
    /// Memory the unsettled events take.
    held: usize,
    /// When the first unsettled event arrived.
    since: Option<Instant>,
}

impl Window {
    /// Begin a window of `size` events.
    fn open(&mut self, size: u32) {
        self.size = size;
        self.received = 0;
    }

    fn push(&mut self, sequence: u32, payload: bytes::Bytes) {
        self.received = self.received.saturating_add(1);
        self.held += payload.len() + EVENT;
        self.since.get_or_insert_with(Instant::now);
        self.sequences.push(sequence);
        self.payloads.push(payload);
    }

    /// Whether every event the window announced has arrived.
    fn is_complete(&self) -> bool {
        self.received >= self.size
    }

    /// Whether the events held should be settled now: the window is complete,
    /// or holding more would pass [`MAX_HELD_BYTES`].
    fn is_due(&self) -> bool {
        self.is_complete() || self.held >= MAX_HELD_BYTES
    }

    /// What the unsettled events take besides their bytes.
    fn places(&self) -> usize {
        EVENT * self.sequences.len()
    }

    fn clear(&mut self) {
        self.sequences.clear();
        trim(&mut self.sequences);
        self.payloads.clear();
        self.held = 0;
        self.since = None;
    }
}

/// The pipeline, and when the connection's events count as taken.
struct Intake<'a> {
    pipeline: &'a PipelineState,
    metrics: &'a Metrics,
    acks: &'a Acks,
    peer_addr: SocketAddr,
    /// How long events wait for the rest of their window:
    /// `server.connections.frame_timeout_ms`.
    patience: Duration,
}

impl Intake<'_> {
    /// Bring the connection's reservation to `bytes`, [`SMALL`] at a time where
    /// that fits, so a small event takes no lock. False when there is no room.
    fn reserve(&self, held: &mut Reservation, bytes: usize) -> bool {
        [bytes.next_multiple_of(SMALL), bytes]
            .into_iter()
            .any(|most| self.pipeline.raise(held, most, Growth::Arrived).is_ok())
    }

    /// Offer the window's events to the pipeline and ACK the last one it
    /// settled, leaving `held` at the `frame` bytes still being read. False
    /// when the connection must close, after a partial ACK for the events
    /// before the first it could not take.
    ///
    /// An event refused for good counts as settled: Lumberjack has no refusal,
    /// and a resend would be refused again. A window too big for the receiver's
    /// memory does not: Beats sends a smaller one after a failure.
    async fn settle<W: AsyncWrite + Unpin>(
        &self,
        window: &mut Window,
        held: &mut Reservation,
        frame: usize,
        writer: &mut W,
    ) -> bool {
        // The send's own reservation counts the events' bytes.
        held.keep(frame + window.places());
        let open = self.offer(window, writer).await;
        held.keep(frame);
        open
    }

    async fn offer<W: AsyncWrite + Unpin>(&self, window: &mut Window, writer: &mut W) -> bool {
        if window.payloads.is_empty() {
            return true;
        }
        for payload in &window.payloads {
            self.metrics.inc_requests_total("lumberjack");
            self.metrics
                .add_bytes_received("lumberjack", payload.len() as u64);
        }

        // A Beats frame carries no credential, and its events are the sender's own JSON.
        let outcome = self
            .pipeline
            .process_reserved(
                self.pipeline.reservation(),
                std::mem::take(&mut window.payloads),
                self.acks,
                None,
                &Ingest::sent(Principal::Listener(TRANSPORT)),
            )
            .await
            .resend_unread();
        for _ in 0..outcome.accepted {
            self.metrics.inc_requests_success("lumberjack");
        }
        for _ in 0..outcome.rejected {
            self.metrics.inc_requests_error("lumberjack");
        }
        self.metrics.add_records_dropped(
            "lumberjack",
            DropReason::Rejected,
            outcome.rejected as u64,
        );
        let taken = outcome
            .settled()
            .checked_sub(1)
            .map_or(0, |last| window.sequences[last]);
        let events = window.sequences.len();
        window.clear();

        let Some(e) = outcome.unavailable else {
            return ack(writer, taken, self.peer_addr).await;
        };
        NOT_TAKEN.warn(
            self.peer_addr,
            format_args!("{e} ({events} events)"),
            "Lumberjack window not taken",
        );
        self.metrics.inc_requests_error("lumberjack");
        self.metrics.record_backpressure();
        ack_and_close(writer, taken, self.peer_addr).await;
        false
    }
}

/// Acknowledge every event up to `sequence`. False when the write failed.
async fn ack<W: AsyncWrite + Unpin>(writer: &mut W, sequence: u32, peer_addr: SocketAddr) -> bool {
    if sequence == 0 {
        return true;
    }
    match writer.write_all(&encode_ack(sequence)).await {
        Ok(()) => true,
        Err(e) => {
            ACK_FAILED.warn(peer_addr, e, "Failed to send ACK");
            false
        }
    }
}

/// Acknowledge every event up to `sequence`, then close: the client resends
/// the rest of its window on a new connection.
///
/// The go-lumber client that Beats uses reads a partial ACK as progress and a
/// closed connection as an error, on which Beats re-queues the window's
/// unacknowledged events.
async fn ack_and_close<W: AsyncWrite + Unpin>(
    writer: &mut W,
    sequence: u32,
    peer_addr: SocketAddr,
) {
    if sequence > 0
        && let Err(e) = writer.write_all(&encode_ack(sequence)).await
    {
        debug!(peer = %peer_addr, error = %e, "Failed to send partial ACK");
    }
    debug!(peer = %peer_addr, acked = sequence, "Lumberjack event not taken; closing so the client resends");
}

/// What a connection does next.
enum Next {
    Frame(Frame),
    /// The events it holds have waited long enough for the rest of their window.
    Overdue,
    Closed,
}

/// Read a frame as [`read_frame_held`] does, waiting for it to begin no later
/// than `overdue`. Only a frame's first byte is waited for against the clock,
/// because no other read can stop part way.
async fn next_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    overdue: Option<Instant>,
    held: impl FnMut(usize) -> bool,
) -> Result<Next> {
    let mut first = [0_u8; 1];
    let read = reader.read(&mut first);
    let read = match overdue {
        Some(overdue) => match tokio::time::timeout_at(overdue, read).await {
            Ok(read) => read,
            Err(_) => return Ok(Next::Overdue),
        },
        None => read.await,
    };
    if read? == 0 {
        return Ok(Next::Closed);
    }
    let frame = read_frame_held(&mut first.as_slice().chain(reader), held).await?;
    Ok(frame.map_or(Next::Closed, Next::Frame))
}

/// Handle a single Lumberjack v2 client connection.
///
/// Reads frames in a loop and hands each window's events to the pipeline
/// together once the window is complete, at the end of a compressed frame, or
/// once they have waited for the rest of the window as long as a frame may
/// take, then ACKs them. With `acks` holding, the ACK waits until every destination
/// confirmed the events. A window the pipeline cannot take ends the connection
/// after a partial ACK for the events before the first it could not take, so
/// the client resends the rest and nothing behind it is acknowledged.
async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut reader: Clocked<BufReader<S>>,
    intake: Intake<'_>,
    shutdown: CancellationToken,
) {
    let peer_addr = intake.peer_addr;
    let clock = reader.clock();
    let mut window = Window::default();
    // The unsettled events and the frame arriving, charged against the memory guard.
    let mut held = intake.pipeline.reservation();

    loop {
        let unsettled = window.held;
        let overdue = window.since.map(|since| since + intake.patience);
        let frame = tokio::select! {
            _ = shutdown.cancelled() => {
                debug!(peer = %peer_addr, "Lumberjack connection closing (shutdown)");
                break;
            }
            result = next_frame(&mut reader, overdue, |arrived| intake.reserve(&mut held, unsettled + growing(arrived))) => {
                match result {
                    Ok(Next::Frame(frame)) => {
                        clock.frame_ended();
                        frame
                    }
                    Ok(Next::Overdue) => {
                        if !intake.settle(&mut window, &mut held, 0, &mut reader).await {
                            return;
                        }
                        continue;
                    }
                    Ok(Next::Closed) => {
                        debug!(peer = %peer_addr, "Lumberjack client disconnected");
                        break;
                    }
                    Err(crate::error::Error::Io(e)) if e.kind() == std::io::ErrorKind::OutOfMemory => {
                        NO_ROOM.warn(peer_addr, e, "Lumberjack frame does not fit the memory limit, closing connection");
                        intake.metrics.record_backpressure();
                        // Acknowledged first, so the client's resend starts past them.
                        intake.settle(&mut window, &mut held, 0, &mut reader).await;
                        break;
                    }
                    Err(e) => {
                        BAD_FRAME.warn(peer_addr, &e, "Lumberjack frame not read, closing connection");
                        if matches!(e, Error::Validation(_)) {
                            intake.metrics.inc_parse_failure(TRANSPORT);
                        }
                        break;
                    }
                }
            }
        };

        match frame {
            Frame::Window { size } => {
                // Events of a window the client left short are settled before the next.
                if !intake.settle(&mut window, &mut held, 0, &mut reader).await {
                    return;
                }
                window.open(size);
                debug!(peer = %peer_addr, window_size = size, "Lumberjack window started");
            }

            Frame::JsonData { sequence, payload } => {
                window.push(sequence, payload);
                let fits = intake.reserve(&mut held, window.held);
                if (!fits || window.is_due())
                    && !intake.settle(&mut window, &mut held, 0, &mut reader).await
                {
                    return;
                }
            }

            Frame::Compressed { data } => {
                for inner in CompressedFrames::new(&data) {
                    let due = match inner {
                        Ok(Frame::Window { size }) => {
                            if !intake
                                .settle(&mut window, &mut held, data.len(), &mut reader)
                                .await
                            {
                                return;
                            }
                            window.open(size);
                            false
                        }
                        Ok(Frame::JsonData { sequence, payload }) => {
                            window.push(sequence, payload);
                            !intake.reserve(&mut held, data.len() + window.held)
                                || window.held >= MAX_HELD_BYTES
                        }
                        Ok(Frame::Compressed { .. }) => {
                            BAD_FRAME.warn(
                                peer_addr,
                                "nested compression",
                                "Lumberjack compressed frame rejected",
                            );
                            intake.metrics.inc_parse_failure(TRANSPORT);
                            break;
                        }
                        // The events before the bad frame were sent whole, so they are settled first.
                        Err(e) => {
                            BAD_FRAME.warn(peer_addr, e, "Failed to decompress Lumberjack frame");
                            intake.metrics.inc_parse_failure(TRANSPORT);
                            let _ = intake
                                .settle(&mut window, &mut held, data.len(), &mut reader)
                                .await;
                            return;
                        }
                    };
                    if due
                        && !intake
                            .settle(&mut window, &mut held, data.len(), &mut reader)
                            .await
                    {
                        return;
                    }
                }

                // ACK after processing all events in compressed batch
                drop(data);
                if !intake.settle(&mut window, &mut held, 0, &mut reader).await {
                    return;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Protocol handler
// ---------------------------------------------------------------------------

/// Lumberjack v2 protocol handler.
pub struct LumberjackHandler {
    config: LumberjackConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl LumberjackHandler {
    pub fn new(
        config: LumberjackConfig,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
    ) -> Self {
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
impl ProtocolHandler for LumberjackHandler {
    fn name(&self) -> &'static str {
        "lumberjack"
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
            .map_err(|e| Error::Config(format!("invalid Lumberjack bind address: {e}")))?;

        let listener = listen(addr)
            .map_err(|e| Error::Server(format!("failed to bind Lumberjack listener: {e}")))?;

        // A Lumberjack frame carries no credential, so the IP filter and the
        // TLS handshake are the whole admission surface on this port.
        let accept = Accept::new(
            &self.pipeline.config().server,
            self.metrics.clone(),
            TRANSPORT,
        );
        let connections = self.pipeline.config().server.connections;
        let patience = Duration::from_millis(connections.frame_timeout_ms);
        let acks = self
            .pipeline
            .acks("lumberjack", self.config.acknowledgements, None);

        let tls = super::tls::load_server_tls(
            &self.config.tls,
            &self.pipeline.config().server.connections,
            ServerTlsOptions::default(),
        )
        .await?;
        info!(addr = %addr, tls = tls.is_some(), "Lumberjack server listening");

        // Published once TLS is ready, so a failed TLS setup never reads as serving.
        let _serving = self.bound.publish(&listener.local_addr());

        let connections = Connections::default();
        let quiet = Quiet::new(self.config.idle_timeout_ms, self.config.tcp_keepalive_secs);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Lumberjack server stopping");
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

                    // Reject before the TLS handshake and before any frame is read.
                    let Some(open) = accept.admit(peer_addr) else {
                        drop(stream);
                        continue;
                    };
                    if let Some(idle) = quiet.keepalive
                        && let Err(e) = keep_alive(&stream, idle)
                    {
                        debug!(peer = %peer_addr, error = %e, "keepalive not set");
                    }

                    let pipeline = self.pipeline.clone();
                    let metrics = self.metrics.clone();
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
                            let intake = Intake { pipeline: &pipeline, metrics: &metrics, acks: &acks, peer_addr, patience };
                            handle_connection(accept.clock(BufReader::new(tls_stream)).closing_idle(quiet.idle), intake, conn_shutdown).await;
                        });
                    } else {
                        let stopping = shutdown.clone();
                        connections.spawn(async move {
                            let _open = open;
                            if !accept.first_byte(&stream, &stopping).await {
                                return;
                            }
                            let intake = Intake { pipeline: &pipeline, metrics: &metrics, acks: &acks, peer_addr, patience };
                            handle_connection(accept.clock(BufReader::new(stream)).closing_idle(quiet.idle), intake, conn_shutdown).await;
                        });
                    }
                }
            }
        }

        drop(listener);
        connections.drain(TRANSPORT).await;
        info!("Lumberjack server stopped");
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

    #[test]
    fn test_default_config() {
        let config = LumberjackConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.bind_address, "0.0.0.0:5044");
        assert!(!config.tls.enabled);
    }

    /// A JSON data frame of `bytes` bytes.
    fn data_frame(sequence: u32, bytes: usize) -> Vec<u8> {
        let mut payload = vec![b' '; bytes];
        payload[0] = b'{';
        payload[bytes - 1] = b'}';
        let mut frame = vec![codec::PROTOCOL_VERSION, codec::FRAME_JSON_DATA];
        frame.extend_from_slice(&sequence.to_be_bytes());
        frame.extend_from_slice(&u32::try_from(bytes).unwrap().to_be_bytes());
        frame.extend_from_slice(&payload);
        frame
    }

    /// A window bigger than [`MAX_HELD_BYTES`] is settled and ACKed in parts,
    /// plain or inside one compressed frame, so a client cannot make a
    /// connection hold more than that unsettled.
    #[tokio::test]
    async fn a_window_past_the_held_byte_limit_is_acked_in_parts() {
        use std::io::Write as _;

        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        use crate::config::{Config, SharedConfig};

        const EVENT: usize = 6 * 1024 * 1024;
        let mut config = Config::default();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".to_string();
        let pipeline = PipelineState::new(SharedConfig::new(config), CancellationToken::new())
            .await
            .unwrap();
        let metrics = Metrics::default();
        let acks = Acks::at_enqueue();

        for compressed in [false, true] {
            let mut window = vec![codec::PROTOCOL_VERSION, codec::FRAME_WINDOW];
            window.extend_from_slice(&4_u32.to_be_bytes());
            let events: Vec<u8> = (1..=4).flat_map(|seq| data_frame(seq, EVENT)).collect();
            let sent = if compressed {
                let mut encoder =
                    flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
                encoder.write_all(&events).unwrap();
                let block = encoder.finish().unwrap();
                let mut frame = vec![codec::PROTOCOL_VERSION, codec::FRAME_COMPRESSED];
                frame.extend_from_slice(&u32::try_from(block.len()).unwrap().to_be_bytes());
                frame.extend_from_slice(&block);
                [window, frame].concat()
            } else {
                [window, events].concat()
            };

            let (mut client, server) = tokio::io::duplex(1 << 20);
            let intake = Intake {
                pipeline: &pipeline,
                metrics: &metrics,
                acks: &acks,
                peer_addr: "127.0.0.1:5044".parse().unwrap(),
                patience: Duration::from_secs(30),
            };
            let shutdown = CancellationToken::new();
            let client_side = async {
                client.write_all(&sent).await.unwrap();
                let mut acked = Vec::new();
                for _ in 0..2 {
                    let mut ack = [0_u8; 6];
                    tokio::time::timeout(Duration::from_secs(10), client.read_exact(&mut ack))
                        .await
                        .unwrap()
                        .unwrap();
                    acked.push(u32::from_be_bytes([ack[2], ack[3], ack[4], ack[5]]));
                }
                shutdown.cancel();
                acked
            };
            let reader = Clocked::new(
                BufReader::new(server),
                Duration::from_secs(30),
                Arc::new(Metrics::default()),
                TRANSPORT,
            );
            let (acked, ()) = tokio::join!(
                client_side,
                handle_connection(reader, intake, shutdown.clone())
            );
            assert_eq!(acked, [3, 4], "compressed: {compressed}");
        }
    }

    /// The log has 1 in 100 of these, so the counter has to have them all.
    #[tokio::test]
    async fn every_unreadable_frame_is_counted() {
        let totals = crate::metrics::testing::CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let pipeline = crate::pipeline::reserve::tests::pipeline(64 << 20, 0).await;
        for (counted, sent) in [&b"2?"[..], b"2C\0\0\0\x04text"].iter().enumerate() {
            let intake = Intake {
                pipeline: &pipeline,
                metrics: &Metrics::default(),
                acks: &Acks::at_enqueue(),
                peer_addr: "127.0.0.1:5044".parse().unwrap(),
                patience: Duration::from_secs(30),
            };
            let (mut client, server) = tokio::io::duplex(1 << 16);
            client.write_all(sent).await.unwrap();
            let clocked = Clocked::new(
                BufReader::new(server),
                Duration::from_secs(30),
                Arc::default(),
                TRANSPORT,
            );
            handle_connection(clocked, intake, CancellationToken::new()).await;
            let total = totals.total("receiver_parse_failures_total");
            assert_eq!(total, counted as u64 + 1, "{sent:?}");
        }
    }

    /// Events of a window its client leaves short are taken and acknowledged
    /// once they have waited, and the rest is read on the same connection.
    #[tokio::test(start_paused = true)]
    async fn a_window_left_short_is_settled() {
        use tokio::io::AsyncReadExt;

        let pipeline = crate::pipeline::reserve::tests::pipeline(64 << 20, 0).await;
        let intake = Intake {
            pipeline: &pipeline,
            metrics: &Metrics::default(),
            acks: &Acks::at_enqueue(),
            peer_addr: "127.0.0.1:5044".parse().unwrap(),
            patience: Duration::from_secs(30),
        };
        let (mut client, server) = tokio::io::duplex(1 << 16);
        let clocked = Clocked::new(
            BufReader::new(server),
            Duration::from_secs(30),
            Arc::default(),
            TRANSPORT,
        );
        let shutdown = CancellationToken::new();
        let sender = async {
            let mut acks = Vec::new();
            client.write_all(b"2W\0\0\0\x05").await.unwrap();
            for events in [1..=2, 3..=5] {
                let sent: Vec<u8> = events.flat_map(|seq| data_frame(seq, 2)).collect();
                client.write_all(&sent).await.unwrap();
                let (began, mut ack) = (tokio::time::Instant::now(), [0_u8; 6]);
                tokio::time::timeout(Duration::from_secs(60), client.read_exact(&mut ack))
                    .await
                    .expect("held for the rest of the window")
                    .unwrap();
                acks.push((ack[5], began.elapsed().as_secs()));
                assert_eq!(pipeline.memory_guard().reserved_bytes(), 0);
            }
            shutdown.cancel();
            acks
        };
        let (acks, ()) = tokio::join!(sender, handle_connection(clocked, intake, shutdown.clone()));
        assert_eq!(acks, [(2, 30), (5, 0)], "last event, seconds it waited");
    }

    /// Events waiting for the rest of their window are charged for their places
    /// as well as their bytes, and a part frame for its buffer's copies.
    #[tokio::test]
    async fn a_connection_is_charged_for_the_memory_it_holds() {
        const EVENTS: u32 = 1000;
        const PART: usize = 512 * 1024;
        let pipeline = crate::pipeline::reserve::tests::pipeline(64 << 20, 0).await;
        let (metrics, acks) = (Metrics::default(), Acks::at_enqueue());
        let intake = Intake {
            pipeline: &pipeline,
            metrics: &metrics,
            acks: &acks,
            peer_addr: "127.0.0.1:5044".parse().unwrap(),
            patience: Duration::from_secs(30),
        };
        let (mut client, server) = tokio::io::duplex(1 << 20);
        let clocked = Clocked::new(
            BufReader::new(server),
            Duration::from_secs(30),
            Arc::default(),
            TRANSPORT,
        );
        let shutdown = CancellationToken::new();
        let reserves = async |bytes: usize| {
            while pipeline.memory_guard().reserved_bytes() < bytes as u64 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let sender = async {
            let mut window = vec![codec::PROTOCOL_VERSION, codec::FRAME_WINDOW];
            window.extend_from_slice(&(EVENTS + 1).to_be_bytes());
            window.extend((1..=EVENTS).flat_map(|seq| data_frame(seq, 2)));
            client.write_all(&window).await.unwrap();
            let held = 1000 * EVENT;
            reserves(held).await;

            let part = data_frame(EVENTS + 1, 2 * PART);
            client.write_all(&part[..PART]).await.unwrap();
            reserves(held + 3 * PART / 2).await;
            shutdown.cancel();
        };
        let both =
            async { tokio::join!(sender, handle_connection(clocked, intake, shutdown.clone())) };
        let done = tokio::time::timeout(Duration::from_secs(10), both).await;
        assert!(done.is_ok(), "charged for less than it holds");
        assert_eq!(pipeline.memory_guard().reserved_bytes(), 0);
    }
}
