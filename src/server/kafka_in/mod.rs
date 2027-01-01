// Project:   dfe-receiver
// File:      src/server/kafka_in/mod.rs
// Purpose:   Records from a Kafka cluster, over scalo's KafkaTransport
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Records read from topics on a Kafka cluster.
//!
//! Each record is taken as `/ingest` takes one. A block's offsets are released
//! once every record in it is stored or confirmed in the dead letters. Until
//! then the block is offered again and nothing more is fetched, while the
//! consumer is polled to keep its place in the group.

use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use scalo::backoff::Backoff;
use scalo::governor::{Hysteresis, InboundGate, Pressure, PressureSource, UnifiedPressure};
use scalo::transport::kafka::KafkaToken;
use scalo::transport::{
    AcknowledgementsConfig, KafkaTransport, RecvLimits, TransportBase, TransportError,
    TransportReceiver, WorkBatch,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::buffer::rejects::Refusal;
use crate::config::KafkaInConfig;
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::outage::Outage;
use crate::pipeline::{Acks, BatchOutcome, PipelineState};
use crate::server::hold::{Stop, reserve_when_free};
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::server::{budget, estimate};
use crate::tenancy::{Ingest, Listener, Principal};

/// The label the listener counts under, and the name a config binds it by.
const TRANSPORT: &str = Listener::KafkaIn.label();

/// What one receive takes at most.
const TAKE: RecvLimits = RecvLimits {
    max_records: 10_000,
    max_bytes: 4 * 1024 * 1024,
};

/// How long a block may take before the consumer is polled beside it: a pause
/// throws away what librdkafka fetched ahead.
const UNPOLLED: Duration = Duration::from_secs(2);

/// How long a stop waits for the offsets of the block in hand to commit.
const LAST_COMMIT: Duration = Duration::from_secs(2);

/// The wait after a receive that failed.
const RETRY_PAUSE: Duration = Duration::from_secs(1);

/// Holds the consumer's partitions paused while a block is in hand or the
/// pipeline takes nothing.
struct Full {
    in_hand: Arc<AtomicBool>,
    pipeline: Arc<PipelineState>,
}

impl PressureSource for Full {
    fn name(&self) -> &'static str {
        TRANSPORT
    }

    fn sample(&self) -> Pressure {
        let full = self.in_hand.load(Ordering::Relaxed) || !self.pipeline.is_ready();
        Pressure::new(f64::from(u8::from(full)))
    }

    fn is_hard(&self) -> bool {
        true
    }

    fn hold_expires(&self) -> bool {
        false
    }
}

/// The shutdown came before the records were settled, so their offsets stay held.
struct Stopped;

/// The listener that reads a Kafka cluster.
pub struct KafkaInHandler {
    config: KafkaInConfig,
    brokers: String,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
    in_hand: Arc<AtomicBool>,
    outage: Outage,
    bound: BoundAddr,
}

impl KafkaInHandler {
    pub fn new(config: KafkaInConfig, pipeline: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        Self {
            brokers: config.kafka.brokers.join(","),
            acks: pipeline.acks(TRANSPORT, AcknowledgementsConfig::default(), None),
            config,
            pipeline,
            metrics,
            in_hand: Arc::default(),
            outage: Outage::new(),
            bound: BoundAddr::default(),
        }
    }

    /// Build the consumer, holding every offset it hands out until released.
    async fn connect(&self) -> Result<KafkaTransport> {
        let kafka = self.config.resolved(self.pipeline.request_cap())?;
        let failed = |e: TransportError| Error::Server(format!("Kafka consumer: {e}"));
        let receiver = Box::pin(KafkaTransport::receiver(&kafka))
            .await
            .map_err(failed)?
            .with_acknowledgements(AcknowledgementsConfig::default());
        let full = Full {
            in_hand: Arc::clone(&self.in_hand),
            pipeline: Arc::clone(&self.pipeline),
        };
        let edges = Hysteresis::new(0.9, 0.5).map_err(Error::Server)?;
        let pressure = UnifiedPressure::new(vec![Arc::new(full)], edges);
        let gate = InboundGate::new(Arc::new(pressure), receiver.gate_actuator());
        let receiver = receiver.with_inbound_gate(gate);
        let Some(offsets) = receiver.ack_control() else {
            return Err(Error::Server("Kafka consumer holds no offsets".into()));
        };
        offsets.arm();
        info!(
            brokers = %self.brokers,
            topics = ?kafka.topics,
            group = %kafka.group,
            "Reading records from Kafka"
        );
        Ok(receiver)
    }

    /// One receive, `None` where it brought nothing.
    async fn receive(&self, receiver: &KafkaTransport) -> Option<WorkBatch<KafkaToken>> {
        match receiver.recv_limited(TAKE).await {
            Ok(batch) => {
                if let Some(left_out) = self.outage.worked() {
                    info!(left_out, "Reading from Kafka again");
                }
                (!batch.commit_tokens.is_empty()).then_some(batch)
            }
            Err(e) => {
                if self.outage.failed() {
                    error!(error = %e, "Reading from Kafka failed; retrying");
                }
                tokio::time::sleep(RETRY_PAUSE).await;
                None
            }
        }
    }

    /// Settle `batch`, and what a receive under way still brings, polling the
    /// paused consumer once that takes longer than [`UNPOLLED`].
    async fn settle(
        &self,
        receiver: &KafkaTransport,
        batch: WorkBatch<KafkaToken>,
        shutdown: &CancellationToken,
    ) -> std::result::Result<(), Stopped> {
        let mut waiting = VecDeque::from([batch]);
        while let Some(batch) = waiting.pop_front() {
            let mut storing = pin!(self.store(receiver, batch, shutdown));
            let poll_from = tokio::time::Instant::now() + UNPOLLED;
            loop {
                let polled = async {
                    tokio::time::sleep_until(poll_from).await;
                    self.in_hand.store(true, Ordering::Relaxed);
                    self.receive(receiver).await
                };
                tokio::select! {
                    biased;
                    stored = &mut storing => {
                        stored?;
                        break;
                    }
                    more = polled => waiting.extend(more),
                }
            }
        }
        self.in_hand.store(false, Ordering::Relaxed);
        Ok(())
    }

    /// Store every record of `batch`, then release its offsets.
    async fn store(
        &self,
        receiver: &KafkaTransport,
        batch: WorkBatch<KafkaToken>,
        shutdown: &CancellationToken,
    ) -> std::result::Result<(), Stopped> {
        // A record's writer proved nothing, so its key and headers are left behind.
        let ingest = Ingest::sent(Principal::Listener(TRANSPORT))
            .without_refusals()
            .with_one_answer();
        let ingest = self.pipeline.pin(ingest);
        let payloads: Vec<Bytes> = batch.records.into_iter().map(|r| r.payload).collect();
        let filtered = batch.dlq_entries;
        let bytes: usize = payloads.iter().map(Bytes::len).sum::<usize>()
            + filtered.iter().map(|f| f.payload.len()).sum::<usize>();
        self.metrics.inc_requests_total(TRANSPORT);
        self.metrics.add_bytes_received(TRANSPORT, bytes as u64);
        self.pipeline
            .count_received(payloads.len() + filtered.len());

        let mut is_refused = false;
        let settled = async {
            for entry in filtered {
                let payload = [entry.payload.into()];
                self.dead_letter(&payload, &entry.reason, &ingest, shutdown)
                    .await?;
            }
            is_refused = self.store_all(&payloads, &ingest, shutdown).await?;
            Ok(())
        }
        .await;
        if settled.is_err() || is_refused {
            self.metrics.inc_requests_error(TRANSPORT);
        } else {
            self.metrics.inc_requests_success(TRANSPORT);
        }
        settled?;
        // The next commit covers this one, and a restart before it reads the block again.
        let overdue = async {
            shutdown.cancelled().await;
            tokio::time::sleep(LAST_COMMIT).await;
        };
        tokio::select! {
            biased;
            committed = receiver.commit(&batch.commit_tokens) => {
                if let Err(e) = committed {
                    warn!(error = %e, "Kafka offsets not committed");
                }
            }
            () = overdue => warn!("Kafka offsets not committed before the stop"),
        }
        Ok(())
    }

    /// Store `payloads`, each the pipeline refuses as a dead letter. Returns
    /// whether it refused a whole part.
    async fn store_all(
        &self,
        payloads: &[Bytes],
        ingest: &Ingest,
        shutdown: &CancellationToken,
    ) -> std::result::Result<bool, Stopped> {
        let mut is_refused = false;
        let mut parts = vec![payloads];
        while let Some(part) = parts.pop() {
            if part.is_empty() {
                continue;
            }
            let outcome = self.offer(part, None, ingest, shutdown).await?;
            for left in outcome.left {
                let record = &part[left.record()..=left.record()];
                self.dead_letter(record, &left.reason, ingest, shutdown)
                    .await?;
            }
            let Some(reason) = outcome.first_rejection else {
                is_refused |= outcome.accepted == 0;
                continue;
            };
            // What is left is a part that needs more memory than there will be.
            if part.len() > 1 {
                let (first, rest) = part.split_at(part.len() / 2);
                parts.extend([rest, first]);
            } else {
                is_refused = true;
                // The wording a record refused beside good ones gets.
                let reason = Refusal::new(0, &reason).reason;
                self.dead_letter(part, &reason, ingest, shutdown).await?;
            }
        }
        Ok(is_refused)
    }

    /// Dead-letter `payload` for `reason`, however long that takes.
    async fn dead_letter(
        &self,
        payload: &[Bytes],
        reason: &str,
        ingest: &Ingest,
        shutdown: &CancellationToken,
    ) -> std::result::Result<(), Stopped> {
        let offer = self.offer(payload, Some(reason), ingest, shutdown);
        offer.await.map(drop)
    }

    /// Offer `part` until the pipeline settles it. `filtered` dead-letters it
    /// for that reason, and then no refusal settles it.
    async fn offer(
        &self,
        part: &[Bytes],
        filtered: Option<&str>,
        ingest: &Ingest,
        shutdown: &CancellationToken,
    ) -> std::result::Result<BatchOutcome, Stopped> {
        let refused = |e| BatchOutcome {
            first_rejection: Some(e),
            ..BatchOutcome::default()
        };
        let (pipeline, metrics) = (&self.pipeline, &self.metrics);
        let bytes = part.iter().map(Bytes::len).sum();
        let send = budget::send_bytes(bytes, part.len());
        let mut reserved = match estimate::admit(send, "Kafka block", pipeline.request_cap()) {
            Ok(send) => loop {
                let stop = Stop::BetweenOffers(shutdown);
                let room = reserve_when_free(pipeline, bytes, send, metrics, TRANSPORT, stop);
                match room.await.ok_or(Stopped)? {
                    Ok(reserved) => break reserved,
                    Err(e) if e.is_retryable() => {}
                    Err(_) if filtered.is_some() => break pipeline.reservation(),
                    Err(e) => return Ok(refused(e)),
                }
            },
            Err(_) if filtered.is_some() => pipeline.reservation(),
            Err(e) => return Ok(refused(e)),
        };
        let mut failures = 0_u32;
        loop {
            let offer = pipeline.offer_reserved(&mut reserved, part, &self.acks, ingest, filtered);
            let outcome = offer.await;
            let refusal = filtered.and(outcome.first_rejection.as_ref());
            let Some(e) = outcome.unavailable.as_ref().or(refusal) else {
                return Ok(outcome);
            };
            failures = failures.saturating_add(1);
            metrics.record_backpressure();
            if filtered.is_some() && failures == 1 {
                error!(error = %e, "Kafka record held: the dead letters can't take it");
            } else {
                debug!(error = %e, held = part.len(), "Kafka records not stored; offering them again");
            }
            self.pause(failures, shutdown).await?;
        }
    }

    async fn pause(
        &self,
        failures: u32,
        shutdown: &CancellationToken,
    ) -> std::result::Result<(), Stopped> {
        let wait = tokio::time::sleep(Backoff::TRANSIENT.delay(failures));
        shutdown.run_until_cancelled(wait).await.ok_or(Stopped)
    }
}

#[async_trait::async_trait]
impl ProtocolHandler for KafkaInHandler {
    fn name(&self) -> &'static str {
        "kafka-in"
    }

    fn bind_address(&self) -> &str {
        &self.brokers
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        let receiver = self.connect().await?;
        let _serving = self
            .bound
            .publish(&Err(std::io::Error::other("a consumer has no socket")));
        while let Some(taken) = shutdown.run_until_cancelled(self.receive(&receiver)).await {
            if let Some(batch) = taken
                && self.settle(&receiver, batch, &shutdown).await.is_err()
            {
                break;
            }
        }
        receiver
            .close()
            .await
            .map_err(|e| Error::Server(format!("Kafka consumer close: {e}")))?;
        info!("Stopped reading from Kafka");
        Ok(())
    }
}
