// Project:   dfe-receiver
// File:      src/server/gelf/mod.rs
// Purpose:   GELF protocol handler (TCP, null-byte delimited)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! GELF (Graylog Extended Log Format) protocol handler.
//!
//! Accepts GELF messages over TCP using null-byte (`\0`) delimiters.
//! Standard port: 12201

pub mod convert;
#[cfg(test)]
mod oracle;

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::{Bytes, BytesMut};
use scalo::grippo::framing::{StreamConfig, StreamSplit};
use scalo::logger::log_debounced;
use scalo::tls::{ServerTls, ServerTlsOptions};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Decoder, FramedRead};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::GelfConfig;
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::reserve::REFUSAL_LOG_INTERVAL_MS;
use crate::pipeline::{Acks, PipelineState, Reservation};
use crate::server::drain::Connections;
use crate::server::estimate::{self, UNCOUNTED};
use crate::server::frame_clock::{Clocked, Framing, Quiet, keep_alive, next_frame};
use crate::server::frame_scan::FrameScan;
use crate::server::hold::{hold_until_settled, reserve_when_free};
use crate::server::http::{Accept, ConnectionLimits};
use crate::server::ip_filter::IpFilter;
use crate::server::listen::{Sampled, listen};
use crate::server::tls::handshake;
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};
use convert::gelf_to_json;

/// The transport label the GELF listener counts under.
const TRANSPORT: &str = "gelf";

static DROPPED_LOGGED: AtomicU64 = AtomicU64::new(0);
static READ_FAILED: Sampled = Sampled::new();

// ---------------------------------------------------------------------------
// Null-byte framing codec
// ---------------------------------------------------------------------------

/// GELF TCP framing decoder: grippo's NUL-delimited stream scanner as a codec.
///
/// A message over the size limit costs that message and never the connection.
/// It is counted for [`GelfFrameDecoder::take_discarded`] once it passes the
/// limit, and an empty message between two delimiters is no message. Bytes
/// with no delimiter after them when the stream ends are an error.
pub struct GelfFrameDecoder {
    frames: FrameScan,
}

impl GelfFrameDecoder {
    pub fn new(max_length: usize) -> Self {
        let mut config = StreamConfig::default();
        config.split = StreamSplit::Nul;
        config.max_bytes = max_length;
        Self {
            frames: FrameScan::new(&config),
        }
    }

    /// Messages discarded for their size since the last call.
    pub fn take_discarded(&mut self) -> u64 {
        self.frames.take_discarded()
    }
}

impl crate::server::frame_clock::Framing for GelfFrameDecoder {
    fn mid_frame(&self) -> bool {
        self.frames.discarding()
    }
}

impl Decoder for GelfFrameDecoder {
    type Item = Bytes;
    type Error = io::Error;

    /// The next message, as a slice of the read that held it. The default
    /// `decode_eof` makes bytes left after the last delimiter an error.
    fn decode(
        &mut self,
        src: &mut BytesMut,
    ) -> std::result::Result<Option<Self::Item>, Self::Error> {
        Ok(self.frames.next(src, false))
    }
}

// ---------------------------------------------------------------------------
// TCP per-connection handler
// ---------------------------------------------------------------------------

/// The memory `raw` takes to convert and send, reserved once there is room.
/// `None` at shutdown.
async fn room(
    raw: &[u8],
    pipeline: &PipelineState,
    metrics: &Metrics,
    shutdown: &CancellationToken,
) -> Option<Result<Reservation>> {
    if raw.len() <= UNCOUNTED {
        return Some(Ok(pipeline.reservation()));
    }
    match estimate::admit(estimate::gelf(raw), "GELF message", pipeline.request_cap()) {
        Ok(bytes) => {
            reserve_when_free(pipeline, raw.len(), bytes, metrics, TRANSPORT, shutdown).await
        }
        Err(e) => Some(Err(e)),
    }
}

/// Handle a single GELF TCP connection.
///
/// A message there is no room for, or that the pipeline cannot take, is held,
/// and the socket is not read, until it can be taken: null-delimited GELF has
/// no acknowledgement to ask for a retry.
async fn handle_tcp_connection<S: AsyncRead + AsyncWrite + Unpin>(
    stream: Clocked<S>,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    peer_addr: SocketAddr,
    max_message_size: usize,
) {
    let decoder = stream
        .decoder(GelfFrameDecoder::new(max_message_size))
        .charging(pipeline.buffer_lease());
    let mut framed = FramedRead::new(stream, decoder);

    loop {
        if !crate::server::hold::until_ready(&pipeline, &metrics, &shutdown).await {
            break;
        }
        tokio::select! {
            _ = shutdown.cancelled() => {
                debug!(peer = %peer_addr, "GELF TCP connection closing (shutdown)");
                break;
            }
            result = next_frame(&mut framed) => {
                let oversize = framed.decoder_mut().get_mut().take_discarded();
                metrics.add_records_dropped(TRANSPORT, DropReason::Oversize, oversize);
                match result {
                    Some(Ok(raw)) => {
                        metrics.inc_requests_total("gelf");
                        metrics.add_bytes_received("gelf", raw.len() as u64);

                        let mut reserved = match room(&raw, &pipeline, &metrics, &shutdown).await {
                            Some(Ok(reserved)) => reserved,
                            Some(Err(e)) => {
                                if log_debounced(&DROPPED_LOGGED, REFUSAL_LOG_INTERVAL_MS) {
                                    warn!(peer = %peer_addr, error = %e, "GELF message dropped, no room to read it");
                                }
                                let reason = if e.is_retryable() {
                                    DropReason::Unavailable
                                } else {
                                    DropReason::Rejected
                                };
                                metrics.add_records_dropped(TRANSPORT, reason, 1);
                                metrics.inc_requests_error("gelf");
                                continue;
                            }
                            None => {
                                debug!(peer = %peer_addr, "GELF TCP connection closing (shutdown before a message had room)");
                                metrics.add_records_dropped(TRANSPORT, DropReason::Shutdown, 1);
                                metrics.inc_requests_error("gelf");
                                break;
                            }
                        };
                        let converted = gelf_to_json(&raw);
                        drop(raw);

                        match converted {
                            Ok(payload) => {
                                let held = [payload];
                                if !hold_until_settled(&pipeline, &mut reserved, &held, &metrics, "gelf", &shutdown, &Acks::at_enqueue(), &Ingest::built(Principal::Listener(TRANSPORT), convert::SOURCE)).await {
                                    debug!(peer = %peer_addr, "GELF TCP connection closing (shutdown during a hold)");
                                    break;
                                }
                            }
                            Err(e) => {
                                debug!(peer = %peer_addr, error = %e, "GELF parse error");
                                metrics.inc_parse_failure("gelf");
                                metrics.inc_requests_error("gelf");
                            }
                        }
                    }
                    Some(Err(e)) => {
                        if e.kind() == io::ErrorKind::OutOfMemory {
                            metrics.record_backpressure();
                        }
                        READ_FAILED.warn(peer_addr, e, "GELF TCP read error");
                        break;
                    }
                    None => {
                        debug!(peer = %peer_addr, "GELF TCP client disconnected");
                        break;
                    }
                }
            }
        }
    }
    // Only a shutdown leaves whole messages behind the one in hand.
    let mut left = std::mem::take(framed.read_buffer_mut());
    let decoder = framed.decoder_mut().get_mut();
    let whole = std::iter::from_fn(|| decoder.decode(&mut left).ok().flatten()).count();
    metrics.add_records_dropped(TRANSPORT, DropReason::Shutdown, whole as u64);
    metrics.add_records_dropped(TRANSPORT, DropReason::Oversize, decoder.take_discarded());
    // A message its connection ended before delimiting.
    let cut = !left.is_empty() && !decoder.mid_frame();
    metrics.add_records_dropped(TRANSPORT, DropReason::Incomplete, u64::from(cut));
}

// ---------------------------------------------------------------------------
// TCP listener
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn run_tcp(
    bind_addr: SocketAddr,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    tls: Option<ServerTls>,
    max_message_size: usize,
    ip_filter: IpFilter,
    bound: BoundAddr,
    quiet: Quiet,
) -> Result<()> {
    let listener = listen(bind_addr)
        .map_err(|e| Error::Server(format!("failed to bind GELF TCP listener: {e}")))?;
    let _serving = bound.publish(&listener.local_addr());

    let tls_enabled = tls.is_some();
    info!(addr = %bind_addr, tls = tls_enabled, "GELF TCP listener started");

    let accept = Accept {
        ip_filter,
        metrics: metrics.clone(),
        transport: TRANSPORT,
        limits: ConnectionLimits::new(&pipeline.config().server.connections),
    };

    let connections = Connections::default();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                info!("GELF TCP listener stopping");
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

                // Reject before the TLS handshake and before any framing.
                let Some(open) = accept.admit(peer_addr) else {
                    drop(stream);
                    continue;
                };
                if let Some(idle) = quiet.keepalive
                    && let Err(e) = keep_alive(&stream, idle)
                {
                    debug!(peer = %peer_addr, error = %e, "keepalive not set");
                }

                let pipeline = pipeline.clone();
                let metrics = metrics.clone();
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
                            accept.clock(tls_stream).closing_idle(quiet.idle), pipeline, metrics, conn_shutdown, peer_addr,
                            max_message_size,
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
                            accept.clock(stream).closing_idle(quiet.idle), pipeline, metrics, conn_shutdown, peer_addr,
                            max_message_size,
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

/// GELF protocol handler.
pub struct GelfHandler {
    config: GelfConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl GelfHandler {
    pub fn new(config: GelfConfig, pipeline: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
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
impl ProtocolHandler for GelfHandler {
    fn name(&self) -> &'static str {
        "gelf"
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
            .map_err(|e| Error::Config(format!("invalid GELF bind address: {e}")))?;

        let max_msg = self.config.max_message_size;

        let tls = super::tls::load_server_tls(
            &self.config.tls,
            &self.pipeline.config().server.connections,
            ServerTlsOptions::default(),
        )
        .await?;

        // GELF carries no credential, so the IP filter and the TLS handshake
        // are the whole admission surface on this port.
        let ip_filter = IpFilter::from_config(&self.pipeline.config().server.ip_filter);

        run_tcp(
            addr,
            self.pipeline.clone(),
            self.metrics.clone(),
            shutdown,
            tls,
            max_msg,
            ip_filter,
            self.bound.clone(),
            Quiet::new(self.config.idle_timeout_ms, self.config.tcp_keepalive_secs),
        )
        .await?;

        info!("GELF server stopped");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::server::frame_clock::Framing;
    use crate::server::frame_scan::equivalence::{Read, chunks, read};

    #[test]
    fn test_default_config() {
        let config = GelfConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.bind_address, "0.0.0.0:12201");
        assert_eq!(config.max_message_size, 1024 * 1024);
        assert!(!config.tls.enabled);
    }

    #[test]
    fn test_frame_decoder_single() {
        let mut decoder = GelfFrameDecoder::new(1024);
        let mut buf = BytesMut::from(&br#"{"version":"1.1","host":"h","short_message":"m"}"#[..]);
        buf.extend_from_slice(b"\0");
        let result = decoder.decode(&mut buf).unwrap().unwrap();
        let json: serde_json::Value = serde_json::from_slice(&result).unwrap();
        assert_eq!(json["host"], "h");
    }

    #[test]
    fn test_frame_decoder_multiple() {
        let mut decoder = GelfFrameDecoder::new(1024);
        let mut buf = BytesMut::new();
        buf.extend_from_slice(br#"{"version":"1.1","host":"a","short_message":"1"}"#);
        buf.extend_from_slice(b"\0");
        buf.extend_from_slice(br#"{"version":"1.1","host":"b","short_message":"2"}"#);
        buf.extend_from_slice(b"\0");

        let msg1 = decoder.decode(&mut buf).unwrap().unwrap();
        let msg2 = decoder.decode(&mut buf).unwrap().unwrap();
        let j1: serde_json::Value = serde_json::from_slice(&msg1).unwrap();
        let j2: serde_json::Value = serde_json::from_slice(&msg2).unwrap();
        assert_eq!(j1["host"], "a");
        assert_eq!(j2["host"], "b");
    }

    #[test]
    fn test_frame_decoder_partial() {
        let mut decoder = GelfFrameDecoder::new(1024);
        let mut buf = BytesMut::from(&b"partial data"[..]);
        assert!(decoder.decode(&mut buf).unwrap().is_none());
    }

    /// Messages in hand at shutdown are counted one by one: the one that waits
    /// for room, the whole ones read with it and a part.
    #[tokio::test]
    async fn every_message_in_hand_at_shutdown_is_counted() {
        let pipeline = crate::pipeline::reserve::tests::pipeline(4 << 20, 0).await;
        let pipeline = Arc::new(pipeline);
        let _other = pipeline.reserve(3 << 20).unwrap();
        let mut sent = format!(r#"{{"short_message":"{}"}}"#, "x".repeat(250_000)).into_bytes();
        let takes = estimate::gelf(&sent);
        assert!((1 << 20..3 << 20).contains(&takes), "{takes}");
        sent.extend_from_slice(b"\0{\"a\":1}\0{\"a\":2}\0{\"a\":");

        let (metrics, shutdown) = (Arc::new(Metrics::default()), CancellationToken::new());
        let (mut client, server) = tokio::io::duplex(1 << 20);
        client.write_all(&sent).await.unwrap();
        let limit = std::time::Duration::from_secs(30);
        let connection = tokio::spawn(handle_tcp_connection(
            Clocked::new(server, limit, Arc::clone(&metrics), TRANSPORT),
            pipeline,
            Arc::clone(&metrics),
            shutdown.clone(),
            "127.0.0.1:12201".parse().unwrap(),
            1 << 20,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while metrics.get_requests_total() == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        shutdown.cancel();
        connection.await.unwrap();
        assert_eq!(metrics.get_records_dropped(), 1 + 2 + 1);
    }

    fn read_new(max: usize, chunks: &[&[u8]]) -> Read {
        read(
            GelfFrameDecoder::new(max),
            chunks,
            GelfFrameDecoder::take_discarded,
            GelfFrameDecoder::mid_frame,
        )
    }

    fn read_old(max: usize, chunks: &[&[u8]]) -> Read {
        read(
            oracle::GelfFrameDecoder::new(max),
            chunks,
            oracle::GelfFrameDecoder::take_discarded,
            oracle::GelfFrameDecoder::mid_frame,
        )
    }

    /// An oversize message costs itself and nothing after it, whether its
    /// delimiter arrives in the same read or several reads later. Part of a
    /// message held, or one being discarded, keeps the frame timeout running.
    /// Each case reads the same through the pre-swap decoder.
    #[test]
    fn an_oversize_message_is_discarded_and_counted() {
        struct Case {
            name: &'static str,
            chunks: &'static [&'static [u8]],
            frames: &'static [&'static str],
            discarded: u64,
            holding: bool,
        }
        let cases = [
            Case {
                name: "oversize with its delimiter in the same read",
                chunks: &[b"a\0this is too long\0b\0"],
                frames: &["a", "b"],
                discarded: 1,
                holding: false,
            },
            Case {
                name: "oversize split across reads",
                chunks: &[b"a\0this is too", b" long and still going", b" on\0b\0"],
                frames: &["a", "b"],
                discarded: 1,
                holding: false,
            },
            Case {
                name: "oversize still arriving",
                chunks: &[b"a\0this is too long", b" and no delimiter yet"],
                frames: &["a"],
                discarded: 1,
                holding: true,
            },
            Case {
                name: "two oversize messages back to back",
                chunks: &[b"this is too long\0and so is this\0b\0"],
                frames: &["b"],
                discarded: 2,
                holding: false,
            },
            Case {
                name: "exactly the limit is kept",
                chunks: &[b"0123456789\0"],
                frames: &["0123456789"],
                discarded: 0,
                holding: false,
            },
            Case {
                name: "empty messages are skipped",
                chunks: &[b"\0\0a\0", b"\0b\0"],
                frames: &["a", "b"],
                discarded: 0,
                holding: false,
            },
            Case {
                name: "a partial message waits",
                chunks: &[b"a\0par"],
                frames: &["a"],
                discarded: 0,
                holding: true,
            },
            Case {
                name: "a message a byte at a time, then one past the limit",
                chunks: &[
                    b"a", b"b", b"c", b"\0", b"0", b"1", b"2", b"3", b"4", b"5", b"6", b"7", b"8",
                    b"9", b"x", b"\0", b"d", b"\0",
                ],
                frames: &["abc", "d"],
                discarded: 1,
                holding: false,
            },
        ];
        let mut failed = Vec::new();
        for case in cases {
            let mut decoder = GelfFrameDecoder::new(10);
            let mut buf = BytesMut::new();
            let mut frames = Vec::new();
            for chunk in case.chunks {
                buf.extend_from_slice(chunk);
                while let Some(frame) = decoder.decode(&mut buf).unwrap() {
                    frames.push(String::from_utf8_lossy(&frame).into_owned());
                }
            }
            let holding = !buf.is_empty() || decoder.mid_frame();
            let got = (frames, decoder.take_discarded(), holding);
            let want = (
                case.frames
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
                case.discarded,
                case.holding,
            );
            if got != want {
                failed.push(format!("{}: got {got:?}, want {want:?}", case.name));
            }
            if read_new(10, case.chunks) != read_old(10, case.chunks) {
                failed.push(format!("{}: differs from the pre-swap decoder", case.name));
            }
        }
        assert!(failed.is_empty(), "{}", failed.join("\n"));
    }

    /// The bytes after the last delimiter are an error at the end of the
    /// stream, unless they are part of an oversize message being discarded.
    #[test]
    fn the_stream_ends_as_it_did() {
        let cases: [(&str, &[&[u8]], bool); 4] = [
            ("ends on a delimiter", &[b"a\0"], false),
            ("ends inside a message", &[b"a\0par"], true),
            ("ends on whitespace", &[b"a\0 \n"], true),
            (
                "ends inside an oversize message",
                &[b"a\0this is far too long"],
                false,
            ),
        ];
        for (name, chunks, unended) in cases {
            let got = read_new(10, chunks);
            assert_eq!(got.unended, unended, "{name}");
            assert_eq!(got, read_old(10, chunks), "{name}");
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(20_000))]

        /// Any stream, cut into reads anywhere, gives the pre-swap decoder's
        /// messages, discard counts, held state and end of stream after every read.
        #[test]
        fn every_stream_reads_as_the_pre_swap_decoder_read_it(
            tokens in proptest::collection::vec(
                proptest::sample::select(vec![
                    &b"\0"[..], b"\n", b" ", b"\t", b"\r", b"a", b"b", b"x", b"{", b"}", b"\xe9",
                ]),
                0..48,
            ),
            cuts in proptest::collection::vec(0usize..64, 0..8),
            max in 1usize..12,
        ) {
            let data: Vec<u8> = tokens.concat();
            let reads = chunks(&data, cuts);
            proptest::prop_assert_eq!(read_new(max, &reads), read_old(max, &reads));
        }
    }
}
