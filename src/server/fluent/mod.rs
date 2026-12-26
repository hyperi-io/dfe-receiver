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
use std::task::{Poll, ready};

use scalo::tls::{ServerTls, ServerTlsOptions};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::FluentConfig;
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::{Acks, PipelineState};
use crate::server::drain::Connections;
use crate::server::frame_clock::{Clocked, Quiet, keep_alive};
use crate::server::hold::hold_until_settled;
use crate::server::http::{Accept, ConnectionLimits};
use crate::server::ip_filter::IpFilter;
use crate::server::tls::handshake;
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};
use convert::{Refused, extract_chunk_id, fluent_to_json, unsupported_compression};
use scan::{Scan, Scanner};

/// The transport label the Fluent Forward listener counts under.
const TRANSPORT: &str = "fluent";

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

/// Read more of `stream` onto `pending`, through the stack: a connection
/// waiting for its sender holds no read buffer.
async fn read_more<S: AsyncRead + Unpin>(
    stream: &mut S,
    pending: &mut Vec<u8>,
) -> io::Result<usize> {
    poll_fn(|cx| {
        let mut chunk = [const { MaybeUninit::uninit() }; 16 * 1024];
        let mut read = ReadBuf::uninit(&mut chunk);
        ready!(Pin::new(&mut *stream).poll_read(cx, &mut read))?;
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
/// chunk". A message without `chunk` has no ack to withhold, so it is held, and
/// the socket not read, until the pipeline takes it.
#[allow(clippy::too_many_arguments)]
async fn handle_tcp_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: Clocked<S>,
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
                        warn!(peer = %peer_addr, error = %e, "Fluent Forward read error");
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
                    let msg = match rmpv::decode::read_value(&mut &pending[done..done + consumed]) {
                        Ok(val) => val,
                        Err(e) => {
                            debug!(peer = %peer_addr, error = %e, "Fluent Forward message does not decode, closing the connection");
                            metrics.inc_requests_total("fluent");
                            metrics.inc_parse_failure("fluent");
                            metrics.inc_requests_error("fluent");
                            return;
                        }
                    };
                    metrics.inc_requests_total("fluent");

                    // A chunk compressed with a codec the receiver cannot read is not
                    // acknowledged, so the sender keeps it and resends.
                    if let Some(codec) = unsupported_compression(&msg) {
                        warn!(peer = %peer_addr, codec = ?codec, "Fluent Forward chunk uses an unsupported compression codec (gzip only), closing the connection without an ack");
                        metrics.inc_parse_failure("fluent");
                        metrics.inc_requests_error("fluent");
                        return;
                    }

                    // Check for chunk ACK before processing
                    let chunk_id = extract_chunk_id(&msg);

                    match (fluent_to_json(&msg, max_buffer_size), chunk_id.as_deref()) {
                        (Ok(payloads), Some(chunk)) => {
                            let outcome = pipeline.process_batch_acked(&payloads, &acks, None, &ingest).await;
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
                            if !hold_until_settled(&pipeline, &payloads, &metrics, "fluent", &shutdown, &acks, &ingest).await {
                                debug!(peer = %peer_addr, "Fluent Forward connection closing (shutdown during a hold)");
                                return;
                            }
                        }
                        (Err(Refused::TooBig(reason)), _) => {
                            warn!(peer = %peer_addr, reason = %reason, "Fluent Forward message past a limit, closing the connection without an ack");
                            metrics.inc_body_size_rejected("fluent");
                            metrics.inc_requests_error("fluent");
                            return;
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
                    warn!(
                        peer = %peer_addr,
                        size = pending.len(),
                        limit = max_buffer_size,
                        "Fluent Forward buffer exceeded max size, closing connection"
                    );
                    break;
                }
                if !buffered.resize(pending.len()) {
                    warn!(peer = %peer_addr, size = pending.len(), "Fluent Forward message does not fit the memory limit, closing connection");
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
    let listener = TcpListener::bind(bind_addr)
        .await
        .map_err(|e| Error::Server(format!("failed to bind Fluent Forward listener: {e}")))?;
    let _serving = bound.publish(&listener.local_addr());

    let tls_enabled = tls.is_some();
    info!(addr = %bind_addr, tls = tls_enabled, "Fluent Forward listener started");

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
                            accept.clock(tls_stream).closing_idle(quiet.idle), pipeline, metrics, acks, conn_shutdown, peer_addr,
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
                            accept.clock(stream).closing_idle(quiet.idle), pipeline, metrics, acks, conn_shutdown, peer_addr,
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

    #[test]
    fn test_default_config() {
        let config = FluentConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.bind_address, "0.0.0.0:24224");
        assert_eq!(config.max_message_size, 32 * 1024 * 1024);
        assert!(!config.tls.enabled);
    }
}
