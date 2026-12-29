// Project:   dfe-receiver
// File:      src/server/one_way_udp/mod.rs
// Purpose:   One-way UDP protocol handler over scalo's UdpReceiver
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Records sent one way over UDP (scalo's `transport-udp`).
//!
//! Each record a sender packed is one JSON record, taken as `/ingest` takes
//! one. Nothing is confirmed, so while the pipeline cannot take records the
//! listener stops calling `recv`, scalo's byte limits fill, and scalo counts
//! what it turns away.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use scalo::logger::log_debounced;
use scalo::transport::udp::{UdpReceiver, UdpToken};
use scalo::transport::{RecvLimits, TransportError, TransportReceiver, WorkBatch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::{error, info, warn};

use crate::config::OneWayUdpConfig;
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::reserve::REFUSAL_LOG_INTERVAL_MS;
use crate::pipeline::{Acks, PipelineState, Reservation};
use crate::server::drain::CONNECTION_DRAIN;
use crate::server::hold::{Held, Stop, hold, reserve_when_free, until_ready};
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::server::{budget, estimate};
use crate::tenancy::{Ingest, Principal};

/// The label the listener counts under, and the name a config binds it by.
const TRANSPORT: &str = "one_way_udp";

/// What one `recv` takes at most.
const TAKE: RecvLimits = RecvLimits {
    max_records: 1000,
    max_bytes: 1024 * 1024,
};

/// The wait before a listener that failed is bound again.
const REBIND_PAUSE: Duration = Duration::from_secs(1);

static DROP_LOGGED: AtomicU64 = AtomicU64::new(0);

/// The one-way UDP listener.
pub struct OneWayUdpHandler {
    config: OneWayUdpConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl OneWayUdpHandler {
    pub fn new(
        config: OneWayUdpConfig,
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

    /// Bind the address and start receiving.
    fn bind(&self) -> Result<(UdpReceiver, SocketAddr)> {
        let server = self.pipeline.config().server.ip_filter;
        let listen = self.config.resolved(&server, self.pipeline.request_cap())?;
        let receiver = UdpReceiver::with_pressure(&listen, self.pipeline.pressure())
            .map_err(|e| Error::Server(format!("failed to start one-way UDP listener: {e}")))?;
        let Some(address) = receiver.local_addr() else {
            return Err(Error::Server("one-way UDP listener has no address".into()));
        };
        info!(
            port = address.port(),
            max_in_flight_bytes = listen.max_in_flight_bytes,
            "One-way UDP listener started on port {}; nothing sent to it is confirmed",
            address.port()
        );
        Ok((receiver, address))
    }

    /// Take records from what `bind` returns until `shutdown`, and bind again
    /// where receiving fails. Only the first bind that fails ends the listener.
    async fn serve<R, B>(&self, bind: B, shutdown: &CancellationToken) -> Result<()>
    where
        R: TransportReceiver<Token = UdpToken>,
        B: Fn() -> Result<(R, SocketAddr)> + Send + Sync,
    {
        // What is held at shutdown gets as long as a connection does.
        let overdue = CancellationToken::new();
        let _timer = AbortOnDropHandle::new(tokio::spawn({
            let (shutdown, overdue) = (shutdown.clone(), overdue.clone());
            async move {
                shutdown.cancelled().await;
                tokio::time::sleep(CONNECTION_DRAIN).await;
                overdue.cancel();
            }
        }));
        let (mut receiver, mut address) = bind()?;
        loop {
            let serving = self.bound.publish(&Ok(address));
            let ended = self.take(&receiver, shutdown, &overdue).await;
            drop((serving, receiver));
            match ended {
                Err(e) if !shutdown.is_cancelled() => {
                    error!(error = %e, "One-way UDP listener failed; binding it again");
                }
                ended => return ended,
            }
            let mut told = false;
            (receiver, address) = loop {
                let pause = tokio::time::sleep(REBIND_PAUSE);
                if shutdown.run_until_cancelled(pause).await.is_none() {
                    return Ok(());
                }
                match bind() {
                    Ok(bound) => break bound,
                    Err(e) if !told => {
                        error!(error = %e, "One-way UDP listener can't bind again; retrying");
                        told = true;
                    }
                    Err(_) => {}
                }
            };
        }
    }

    /// Hand the receiver's records on until `shutdown` or an error, then hand on
    /// what it still holds. It is closed as soon as `shutdown` comes, and the
    /// records left once `overdue` is cancelled are dropped.
    async fn take<R>(
        &self,
        receiver: &R,
        shutdown: &CancellationToken,
        overdue: &CancellationToken,
    ) -> Result<()>
    where
        R: TransportReceiver<Token = UdpToken>,
    {
        let stop = Stop::AtOnce { shutdown, overdue };
        let mut live = std::pin::pin!(self.receive(receiver, shutdown, stop));
        // An offer under way mustn't keep the socket open past the stop.
        let ((mut left, mut failed), closed) = tokio::select! {
            ended = &mut live => (ended, receiver.close().await),
            () = shutdown.cancelled() => {
                let (closed, ended) = tokio::join!(receiver.close(), live);
                (ended, closed)
            }
        };

        let mut drained = 0;
        loop {
            match receiver.recv_limited(TAKE).await {
                Ok(batch) => {
                    let idle = batch.records.is_empty() && batch.dlq_entries.is_empty();
                    drained += batch.records.iter().map(|r| r.payload.len()).sum::<usize>();
                    left += self.offer(batch, stop).await;
                    // One that didn't close never answers `Closed`, and holds less
                    // than a request may take.
                    if closed.is_err() && (idle || drained > self.pipeline.request_cap()) {
                        break;
                    }
                }
                Err(TransportError::Closed) => break,
                Err(e) => {
                    failed.get_or_insert(e);
                    break;
                }
            }
        }
        if left > 0 {
            error!(
                records = left,
                "One-way UDP records dropped: the pipeline could not take them before shutdown"
            );
        }
        if let Some(e) = failed {
            return Err(Error::Server(format!("one-way UDP receive: {e}")));
        }
        closed.map_err(|e| Error::Server(format!("one-way UDP close: {e}")))
    }

    /// Offer what the receiver returns until `shutdown` or a receive error.
    /// Returns how many records shutdown left untaken, and the error.
    async fn receive<R>(
        &self,
        receiver: &R,
        shutdown: &CancellationToken,
        stop: Stop<'_>,
    ) -> (usize, Option<TransportError>)
    where
        R: TransportReceiver<Token = UdpToken>,
    {
        let mut left = 0;
        while until_ready(&self.pipeline, &self.metrics, shutdown).await
            && let Some(taken) = shutdown
                .run_until_cancelled(receiver.recv_limited(TAKE))
                .await
        {
            match taken {
                Ok(batch) => left += self.offer(batch, stop).await,
                Err(e) => return (left, Some(e)),
            }
        }
        (left, None)
    }

    /// Offer one batch until the pipeline settles it or `stop` comes.
    /// Returns how many of its records shutdown left untaken.
    async fn offer(&self, batch: WorkBatch<UdpToken>, stop: Stop<'_>) -> usize {
        // The sender wrote the record, and its name proves nothing.
        let ingest = Ingest::sent(Principal::Listener(TRANSPORT)).without_refusals();
        let ingest = self.pipeline.pin(ingest);
        let mut filtered: Vec<(String, Vec<Bytes>)> = Vec::new();
        for entry in batch.dlq_entries {
            let payload = entry.payload.into();
            match filtered.last_mut() {
                Some((reason, run)) if *reason == entry.reason => run.push(payload),
                _ => filtered.push((entry.reason, vec![payload])),
            }
        }
        let mut left = 0;
        for (reason, payloads) in &filtered {
            left += self.settle(payloads, Some(reason), &ingest, stop).await;
        }
        let payloads: Vec<Bytes> = batch
            .records
            .into_iter()
            .map(|record| record.payload)
            .collect();
        left + self.settle(&payloads, None, &ingest, stop).await
    }

    /// Offer `payloads` in the largest parts there is room for, and drop a
    /// record there is none for alone. `filtered` dead-letters them all for that
    /// reason, or drops them with no DLQ. Returns how many shutdown left
    /// untaken.
    async fn settle(
        &self,
        payloads: &[Bytes],
        filtered: Option<&str>,
        ingest: &Ingest,
        stop: Stop<'_>,
    ) -> usize {
        if payloads.is_empty() {
            return 0;
        }
        for payload in payloads {
            self.metrics.inc_requests_total(TRANSPORT);
            self.metrics
                .add_bytes_received(TRANSPORT, payload.len() as u64);
        }
        // With no queue the pipeline would route a dead letter to a destination.
        if filtered.is_some() && !self.pipeline.has_dlq() {
            let count = payloads.len() as u64;
            self.metrics
                .add_records_dropped(TRANSPORT, DropReason::Filtered, count);
            self.metrics.add_requests_error(TRANSPORT, count);
            return 0;
        }
        let (mut lost, mut left) = (0, 0);
        let mut parts = vec![payloads];
        while let Some(part) = parts.pop() {
            let mut reserved = match self.room(part, stop).await {
                Some(Ok(reserved)) => reserved,
                Some(Err(_)) if part.len() > 1 => {
                    let (first, rest) = part.split_at(part.len() / 2);
                    parts.extend([rest, first]);
                    continue;
                }
                // Given up, or past what the receiver can ever hold. `/ingest`
                // answers either one, and nothing can be answered here.
                Some(Err(e)) => {
                    let reason = if e.is_retryable() {
                        DropReason::Unavailable
                    } else {
                        DropReason::Oversize
                    };
                    if log_debounced(&DROP_LOGGED, REFUSAL_LOG_INTERVAL_MS) {
                        warn!(error = %e, "One-way UDP record dropped, no room for it in memory");
                    }
                    self.metrics.add_records_dropped(TRANSPORT, reason, 1);
                    lost += 1;
                    continue;
                }
                // Past the deadline, so the hold counts it and offers nothing.
                None => self.pipeline.reservation(),
            };
            let held = hold(
                &self.pipeline,
                &mut reserved,
                part,
                &self.metrics,
                TRANSPORT,
                stop,
                &Acks::at_enqueue(),
                ingest,
                filtered,
            )
            .await;
            match held {
                Held::Settled { rejected } => lost += rejected,
                Held::Shutdown {
                    dropped,
                    left: untaken,
                } => {
                    lost += dropped;
                    left += untaken;
                }
            }
        }
        self.metrics
            .add_requests_success(TRANSPORT, (payloads.len() - lost) as u64);
        self.metrics.add_requests_error(TRANSPORT, lost as u64);
        left
    }

    /// The memory the send of `part` takes, reserved once there is room. `None`
    /// once `stop` comes.
    async fn room(&self, part: &[Bytes], stop: Stop<'_>) -> Option<Result<Reservation>> {
        let bytes = part.iter().map(Bytes::len).sum();
        let send = budget::send_bytes(bytes, part.len());
        match estimate::admit(send, "one-way UDP batch", self.pipeline.request_cap()) {
            Ok(send) => {
                let (pipeline, metrics) = (&self.pipeline, &self.metrics);
                reserve_when_free(pipeline, bytes, send, metrics, TRANSPORT, stop).await
            }
            Err(e) => Some(Err(e)),
        }
    }
}

#[async_trait::async_trait]
impl ProtocolHandler for OneWayUdpHandler {
    fn name(&self) -> &'static str {
        "one-way-udp"
    }

    fn bind_address(&self) -> &str {
        &self.config.listen.address
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        Box::pin(self.serve(|| self.bind(), &shutdown)).await?;
        info!("One-way UDP listener stopped");
        Ok(())
    }
}

#[cfg(test)]
mod tests;
