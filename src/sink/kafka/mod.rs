// Project:   dfe-receiver
// File:      src/sink/kafka/mod.rs
// Purpose:   Kafka producer sink that observes librdkafka delivery reports
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka sink over a receiver-owned librdkafka producer.
//!
//! Batching and compression stay librdkafka's, configured by scalo's
//! `producer_client_config`, the builder scalo's `KafkaProducer` uses. The
//! producer is constructed here rather than taken from scalo because a delivery
//! report has to settle the record it is for, and scalo's context sends no
//! opaque with one to say which that is. That builder applies no provider
//! preset and checks only the TLS settings, so the config goes through
//! [`crate::config::checked_client_config`] first, as `KafkaTransport::new`
//! checks its own.
//!
//! `send` returns once the record is QUEUED. Whether a broker ever took it
//! arrives later on the delivery report, where
//! `receiver_kafka_delivery_failures_total` and the sink's health flag come
//! from. [`KafkaSink::confirm`] carries a confirmation with the record, for a
//! held request or a spooled record, and the report answers it. A record
//! answered at enqueue that librdkafka gives up on is queued again, and one the
//! report refuses otherwise is dead-lettered, since its sender holds no copy.
//! Enqueue counters and the per-send duration histogram stay on the enqueue.

pub(crate) mod brokers;
mod producer;

use crossbeam_utils::CachePadded;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use rdkafka::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer, ProducerContext};
use rdkafka::util::Timeout;
use rustc_hash::{FxHashMap, FxHashSet};
use scalo::transport::kafka::{PRODUCER_HIGH_THROUGHPUT, producer_client_config};
use tokio::sync::{Notify, oneshot};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, info, trace, warn};

use self::brokers::BROKERS;
use self::producer::{ProducerSlot, rebuild_ended};
use crate::buffer::{Disposal, Keep, Rejects};
use crate::config::KafkaConfig;
use crate::error::{Error, Result};
use crate::sink::{Confirmation, FailureLatch, SINK_RETRY_AFTER, Sink};

/// What a record's delivery report settles: librdkafka's delivery opaque.
enum Settling {
    /// Nothing: the sender was answered at enqueue.
    Answered,
    /// The confirmation a caller keeping its copy waits on: a held request,
    /// or a spooled record.
    Confirmed(oneshot::Sender<Result<()>>),
}

/// The opaque as librdkafka carries it.
type Settlement = Box<Settling>;

/// How long the shutdown flush gives librdkafka to drain. With the pre-stop
/// delay and the listeners' drain before it, and closing the DLQ after, it has
/// to fit in the pod's termination grace.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(20);

/// Sampled counter for failures to build the one-record producer.
static NO_ALONE_PRODUCER: AtomicU64 = AtomicU64::new(0);

/// Sampled counter for Kafka enqueue errors (log 1 in 1000).
static KAFKA_ERRORS: AtomicU64 = AtomicU64::new(0);

/// Sampled counter for delivery reports naming a topic the cluster does not
/// serve (log 1 in 1000).
static MISSING_TOPIC: AtomicU64 = AtomicU64::new(0);

/// Sampled counter for delivery reports refusing the receiver's own access
/// (log 1 in 1000).
static NOT_AUTHORISED: AtomicU64 = AtomicU64::new(0);

/// Topics the cluster reported it does not serve, each with when it last said so.
///
/// Per topic, because a missing topic is one source's fault: it must not mark
/// the whole sink down and refuse every other source's records with it.
struct UnservedTopics {
    /// How many topics are listed, so a record's check reads one atomic while
    /// every topic is served.
    listed: AtomicUsize,
    topics: RwLock<FxHashMap<Box<str>, FailureLatch>>,
}

impl UnservedTopics {
    fn new() -> Self {
        Self {
            listed: AtomicUsize::new(0),
            topics: RwLock::new(FxHashMap::default()),
        }
    }

    /// The cluster does not serve `topic`.
    fn mark(&self, topic: &str) {
        if let Some(latch) = self.topics.read().get(topic) {
            latch.trip();
            return;
        }
        let mut topics = self.topics.write();
        topics.entry(Box::from(topic)).or_default().trip();
        self.listed.store(topics.len(), Ordering::Relaxed);
    }

    /// A broker took a record for `topic`, so it is served.
    fn clear(&self, topic: &str) {
        if self.listed.load(Ordering::Relaxed) == 0 || !self.topics.read().contains_key(topic) {
            return;
        }
        let mut topics = self.topics.write();
        topics.remove(topic);
        self.listed.store(topics.len(), Ordering::Relaxed);
    }

    /// Whether records for `topic` are refused unsent: the cluster said it
    /// does not serve it less than [`SINK_RETRY_AFTER`] ago. After that one
    /// attempt goes through to ask again.
    fn refuses(&self, topic: &str) -> bool {
        if self.listed.load(Ordering::Relaxed) == 0 {
            return false;
        }
        self.topics
            .read()
            .get(topic)
            .is_some_and(|latch| !latch.admits(SINK_RETRY_AFTER))
    }

    /// Whether no broker has taken a record for `topic` since the cluster said
    /// it does not serve it.
    fn lists(&self, topic: &str) -> bool {
        self.listed.load(Ordering::Relaxed) > 0 && self.topics.read().contains_key(topic)
    }
}

/// What the broker did with the records the sink queued.
///
/// Written by [`DeliveryObserver`] on librdkafka's own polling thread, read by
/// [`KafkaSink::is_healthy`].
struct DeliveryState {
    /// Tripped by a failed delivery report, cleared by the next successful
    /// one. Kept apart from the enqueue latch because a queue that still
    /// accepts records would otherwise mask a broker that refuses every one of
    /// them. A topic the cluster does not serve is kept apart from it too, in
    /// `unserved`.
    failures: FailureLatch,

    /// Topics the cluster reported it does not serve.
    unserved: UnservedTopics,

    /// Topics whose first delivery failure has been logged. A refusing broker
    /// reports per record, so the log gets one line per topic and the counters
    /// carry the volume. Bounded by the configured topic set.
    logged: RwLock<FxHashSet<Box<str>>>,

    /// Records librdkafka has queued whose delivery report is not recorded yet.
    /// Its own out-queue length also counts the stats, log and error events on
    /// its main queue, so it is not a record count.
    ///
    /// Padded: every enqueue and every report writes it, beside fields every
    /// send only reads.
    awaiting_report: CachePadded<AtomicU64>,

    /// Tripped when librdkafka refuses to take a record into its queue,
    /// cleared by the next accepted enqueue.
    refusing: FailureLatch,

    /// Records answered at enqueue that librdkafka gave up on, waiting to be
    /// queued again. Their senders hold no copy, so nothing else would send
    /// them.
    given_up: Waiting<()>,

    /// Whether tasks resend `given_up` and dead-letter `condemned`. Without
    /// them a record librdkafka gives up on is lost, as it was counted.
    resends: AtomicBool,

    /// Records of a batch the broker refused for its size, each with what its
    /// report settles, waiting to be produced one to a request.
    oversize: Waiting<Settlement>,

    /// Records answered at enqueue that no resend can deliver, each with the
    /// broker's reason, waiting for the DLQ. Each stays listed until it is
    /// settled.
    condemned: Waiting<Box<str>>,

    /// Set while the DLQ refuses the record at the front of `condemned`.
    dlq_refusing: AtomicBool,

    /// Where `condemned` records go. Unset, they are dropped and counted.
    rejects: OnceLock<Rejects>,
}

/// A record waiting on one of the sink's tasks, with what that task needs.
#[derive(Clone)]
struct Waiter<X> {
    topic: Box<str>,
    payload: Bytes,
    with: X,
}

/// How many records may wait in a list before new ones are refused.
const WAITING_MAX: usize = 1000;

/// How many payload bytes may wait in a list before new records are refused.
/// The records the producer already holds can still join it.
const WAITING_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Records waiting on one of the sink's tasks, oldest first.
struct Waiting<X> {
    records: Mutex<VecDeque<Waiter<X>>>,

    /// The records and payload bytes in `records`, written under its lock and
    /// read without it, since every send checks them.
    len: AtomicUsize,
    bytes: AtomicUsize,

    /// Woken when a record joins.
    wake: Notify,
}

impl<X> Waiting<X> {
    fn new() -> Self {
        Self {
            records: Mutex::new(VecDeque::new()),
            len: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            wake: Notify::new(),
        }
    }

    fn push(&self, record: Waiter<X>) {
        let mut records = self.records.lock();
        self.bytes
            .fetch_add(record.payload.len(), Ordering::Relaxed);
        records.push_back(record);
        self.len.store(records.len(), Ordering::Relaxed);
        drop(records);
        self.wake.notify_one();
    }

    fn is_empty(&self) -> bool {
        self.len.load(Ordering::Relaxed) == 0
    }

    /// Whether new records must wait for this list to shorten.
    fn is_full(&self) -> bool {
        self.len.load(Ordering::Relaxed) >= WAITING_MAX
            || self.bytes.load(Ordering::Relaxed) >= WAITING_MAX_BYTES
    }

    /// Hand the oldest record to `take`, which gives it back to keep it at the
    /// front: `None` when the list is empty, else whether it left. The list
    /// stays locked, so [`DeliveryState::outstanding`] counts the record
    /// throughout.
    fn move_oldest(&self, take: impl FnOnce(Waiter<X>) -> Option<Waiter<X>>) -> Option<bool> {
        let mut records = self.records.lock();
        let oldest = records.pop_front()?;
        let bytes = oldest.payload.len();
        if let Some(kept) = take(oldest) {
            records.push_front(kept);
            return Some(false);
        }
        self.bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.len.store(records.len(), Ordering::Relaxed);
        Some(true)
    }
}

impl DeliveryState {
    fn new() -> Self {
        Self {
            failures: FailureLatch::default(),
            unserved: UnservedTopics::new(),
            logged: RwLock::new(FxHashSet::default()),
            awaiting_report: CachePadded::new(AtomicU64::new(0)),
            refusing: FailureLatch::default(),
            given_up: Waiting::new(),
            resends: AtomicBool::new(false),
            oversize: Waiting::new(),
            condemned: Waiting::new(),
            dlq_refusing: AtomicBool::new(false),
            rejects: OnceLock::new(),
        }
    }

    /// Records queued or in flight, and those waiting to be queued again, sent
    /// alone or dead-lettered.
    ///
    /// A record moves from `given_up` or `oversize` to `awaiting_report` under
    /// its list's lock, so both are locked, in this order, before the reports
    /// are read.
    fn outstanding(&self) -> u64 {
        let given_up = self.given_up.records.lock();
        let oversize = self.oversize.records.lock();
        // A report lists its record before it counts itself done.
        let awaiting = self.awaiting_report.load(Ordering::Acquire);
        let listed = given_up.len() + oversize.len() + self.condemned.records.lock().len();
        awaiting + listed as u64
    }

    /// Whether all that is outstanding is records the DLQ is refusing, which
    /// no broker will take.
    fn waits_on_the_dlq_alone(&self) -> bool {
        self.dlq_refusing.load(Ordering::Relaxed)
            && self.given_up.is_empty()
            && self.oversize.is_empty()
            && self.awaiting_report.load(Ordering::Acquire) == 0
    }

    /// Whether this is the first delivery failure seen on `topic`.
    fn first_failure_on(&self, topic: &str) -> bool {
        if self.logged.read().contains(topic) {
            return false;
        }
        self.logged.write().insert(Box::from(topic))
    }
}

/// The producer context librdkafka calls once a record has been acknowledged,
/// refused or timed out.
struct DeliveryObserver {
    state: Arc<DeliveryState>,

    /// Set on the producer that sends one record to a request, where a size
    /// refusal names its record.
    alone: bool,

    /// Where the producer it reports for is, until the next one replaces it.
    slot: Weak<ProducerSlot>,

    /// Which of the slot's producers that is, counted from 0.
    build: u64,
}

impl DeliveryObserver {
    /// Whether a fatal error ended the producer it reports for.
    fn has_ended(&self) -> bool {
        let Some(slot) = self.slot.upgrade() else {
            return false;
        };
        let has_ended = slot.has_ended(self.build);
        slot.release();
        has_ended
    }

    /// A broker took the record.
    fn delivered(&self, topic: &str) {
        metrics::counter!("receiver_kafka_delivered_total").increment(1);
        BROKERS.answered();
        self.state.failures.clear();
        self.state.unserved.clear(topic);
    }

    /// No broker confirmed the record. A message timeout can expire while a
    /// produce request is in flight, so a broker may still have appended it.
    fn failed(&self, topic: &str, err: &KafkaError) {
        metrics::counter!(
            "receiver_kafka_delivery_failures_total",
            "reason" => failure_reason(err)
        )
        .increment(1);
        if topic_missing(err) {
            self.state.unserved.mark(topic);
        } else if !refused_for_good(err) && !size_refused(err) {
            // A refusal of one record says nothing about the next one.
            self.state.failures.trip();
        }
        if topic_missing(err) && scalo::logger::log_sampled(&MISSING_TOPIC, 1000) {
            let total = MISSING_TOPIC.load(Ordering::Relaxed);
            error!(
                topic,
                error = %err,
                total,
                "Kafka topic not served by the cluster; its records are kept and \
                 offered again until it is (logged 1 in 1000)"
            );
        }
        if authorization_failed(err) && scalo::logger::log_sampled(&NOT_AUTHORISED, 1000) {
            let total = NOT_AUTHORISED.load(Ordering::Relaxed);
            error!(
                topic,
                error = %err,
                total,
                "Kafka broker refused the receiver's credentials or ACLs; its records \
                 are kept and offered again until the ACL is fixed (logged 1 in 1000)"
            );
        }
        if self.state.first_failure_on(topic) {
            error!(
                topic,
                error = %err,
                "Kafka delivery failed -- no broker confirmed a record \
                 (first failure on this topic)"
            );
        }
    }
}

impl ClientContext for DeliveryObserver {
    fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
        brokers::log(level, facility, message);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        BROKERS.error(&error, reason);
        // A fatal error comes with the broker's own code.
        self.has_ended();
    }
}

impl ProducerContext for DeliveryObserver {
    type DeliveryOpaque = Settlement;

    fn delivery(&self, result: &DeliveryResult<'_>, settlement: Self::DeliveryOpaque) {
        match result {
            Ok(msg) => self.delivered(msg.topic()),
            Err((err, msg)) => {
                self.failed(msg.topic(), err);
                // The refusal fails the whole batch, so it names no record yet.
                if !self.alone && size_refused(err) && self.state.resends.load(Ordering::Relaxed) {
                    self.state.oversize.push(Waiter {
                        topic: Box::from(msg.topic()),
                        payload: Bytes::copy_from_slice(msg.payload().unwrap_or_default()),
                        with: settlement,
                    });
                    self.state.awaiting_report.fetch_sub(1, Ordering::Release);
                    return;
                }
                if matches!(*settlement, Settling::Answered) {
                    self.give_up(msg, err);
                }
            }
        }
        match *settlement {
            Settling::Answered => {}
            Settling::Confirmed(answer) => {
                let confirmed = result.as_ref().map(|_| ()).map_err(|(err, _)| {
                    if self.alone && size_refused(err) {
                        Error::Rejected(format!("kafka refused the record: {err}"))
                    } else {
                        refusal(err)
                    }
                });
                // The receiver is gone once its sender gave up waiting.
                let _ = answer.send(confirmed);
            }
        }
        self.state.awaiting_report.fetch_sub(1, Ordering::Release);
    }
}

impl DeliveryObserver {
    /// Keep a record answered at enqueue that librdkafka gave up on, to be
    /// queued again or dead-lettered.
    ///
    /// It is queued again after a message timeout, a topic the cluster does
    /// not serve yet, which a new or unpropagated topic reads as, an
    /// authorization failure, which an ACL change clears, or a fatal error that
    /// ended the producer. librdkafka retries every other retriable failure
    /// itself until the timeout, so any other code is a refusal no resend
    /// clears, and the record goes to the DLQ.
    fn give_up(&self, msg: &rdkafka::message::BorrowedMessage<'_>, err: &KafkaError) {
        if !self.state.resends.load(Ordering::Relaxed) {
            return;
        }
        let topic: Box<str> = Box::from(msg.topic());
        let payload = Bytes::copy_from_slice(msg.payload().unwrap_or_default());
        let resend = err.rdkafka_error_code() == Some(RDKafkaErrorCode::MessageTimedOut)
            || topic_missing(err)
            || authorization_failed(err)
            || (!refused_for_good(err) && !size_refused(err) && self.has_ended());
        if resend {
            metrics::counter!("receiver_kafka_resends_total").increment(1);
            self.state.given_up.push(Waiter {
                topic,
                payload,
                with: (),
            });
        } else {
            self.state.condemned.push(Waiter {
                topic,
                payload,
                with: format!("kafka refused the record: {err}").into(),
            });
        }
    }
}

/// Whether a delivery report's failure is the broker refusing THIS record for
/// good, so sending it again cannot succeed.
///
/// Anything librdkafka can retry, or a code not listed, is not: the record is
/// offered again rather than dead-lettered. A broker's size refusal is not
/// listed because it fails the whole batch librdkafka sent, so it names no
/// record until that record is sent alone, see [`size_refused`]. A topic
/// the cluster does not serve is not listed either, see [`topic_missing`]. An
/// authorization failure is not listed: it is the receiver's ACL, not the
/// record, and the next record fails the same way until an operator fixes it,
/// see [`authorization_failed`].
fn refused_for_good(err: &KafkaError) -> bool {
    matches!(
        err.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::InvalidRecord
                | RDKafkaErrorCode::InvalidTimestamp
                | RDKafkaErrorCode::InvalidTopic
                | RDKafkaErrorCode::UnknownPartition
        )
    )
}

/// Whether a delivery report is the broker refusing a batch for its size.
fn size_refused(err: &KafkaError) -> bool {
    err.rdkafka_error_code() == Some(RDKafkaErrorCode::MessageSizeTooLarge)
}

/// Whether an enqueue or a delivery report names a topic the cluster does not
/// serve.
///
/// A topic just created, or not yet propagated to the broker asked, reads the
/// same as one that will never exist, so its records are kept and offered
/// again rather than refused for good. One that never exists is a config
/// error, shown by the log, the `reason` on
/// `receiver_kafka_delivery_failures_total` and its held records refused unsent.
fn topic_missing(err: &KafkaError) -> bool {
    matches!(
        err.rdkafka_error_code(),
        Some(RDKafkaErrorCode::UnknownTopic | RDKafkaErrorCode::UnknownTopicOrPartition)
    )
}

/// Whether a delivery report is the broker refusing the receiver's own access
/// (topic or cluster ACL).
///
/// The record is sound and a corrected ACL takes it, so it is kept and
/// offered again rather than refused for good and acknowledged as lost.
fn authorization_failed(err: &KafkaError) -> bool {
    matches!(
        err.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::TopicAuthorizationFailed
                | RDKafkaErrorCode::ClusterAuthorizationFailed
        )
    )
}

/// A failed delivery report as the error a confirmation answers with.
fn refusal(err: &KafkaError) -> Error {
    if refused_for_good(err) {
        Error::Rejected(format!("kafka refused the record: {err}"))
    } else {
        Error::Transport(format!("kafka did not deliver the record: {err}"))
    }
}

/// The `reason` label for a delivery failure.
///
/// librdkafka's error codes are a closed enum, so the label cannot explode.
fn failure_reason(err: &KafkaError) -> String {
    match err {
        KafkaError::MessageProduction(code) => format!("{code:?}"),
        // A delivery report always carries a production error. Anything else is
        // librdkafka surprising us and does not deserve a label of its own.
        _ => "other".to_string(),
    }
}

/// Build the producer's librdkafka config with scalo's producer builder.
///
/// scalo's high-throughput profile and `message_timeout`, as
/// `message.timeout.ms`, form the profile-defaults layer, so the sizing
/// surface and an operator's override under either librdkafka name win over both.
///
/// # Errors
///
/// [`Error::Config`] when scalo refuses the TLS settings, including a TLS
/// client with `OPENSSL_CONF` unset and no `versions: tls12` exception.
fn producer_config(
    config: &scalo::transport::KafkaConfig,
    message_timeout: Option<Duration>,
) -> Result<ClientConfig> {
    let timeout_ms = message_timeout.map(|timeout| timeout.as_millis().to_string());
    let propagation_ms = HELD_TOPIC_PROPAGATION.as_millis().to_string();
    let mut defaults = PRODUCER_HIGH_THROUGHPUT.to_vec();
    if let Some(ref ms) = timeout_ms {
        defaults.push((MESSAGE_TIMEOUT_KEY, ms.as_str()));
        defaults.push((TOPIC_PROPAGATION_KEY, propagation_ms.as_str()));
    }
    producer_client_config(config, &defaults).map_err(|e| Error::Config(e.to_string()))
}

/// The librdkafka key bounding how long a topic the cluster does not serve is
/// waited for before its records fail with that reason.
const TOPIC_PROPAGATION_KEY: &str = "topic.metadata.propagation.max.ms";

/// How long a record for a topic the cluster does not serve waits for it, on
/// a producer whose records are held for an answer.
///
/// librdkafka's own wait is 30 s, past the message timeout and past what a
/// sender waits, so a missing topic would otherwise end as a message timeout
/// that names no cause. Short of the sender's own timeout, the report names
/// the topic and the sender is told to retry.
const HELD_TOPIC_PROPAGATION: Duration = Duration::from_secs(2);

/// The librdkafka key bounding how long a record may wait for its broker.
const MESSAGE_TIMEOUT_KEY: &str = "message.timeout.ms";

/// librdkafka's other name for [`MESSAGE_TIMEOUT_KEY`].
const DELIVERY_TIMEOUT_KEY: &str = "delivery.timeout.ms";

/// The override, under either librdkafka name, that keeps a record queued at
/// least as long as a listener holds its answer.
fn outlives_the_hold(
    overrides: &std::collections::HashMap<String, String>,
    held: Duration,
) -> Option<(&'static str, &str)> {
    [MESSAGE_TIMEOUT_KEY, DELIVERY_TIMEOUT_KEY]
        .into_iter()
        .find_map(|key| {
            let set = overrides.get(key)?;
            set.parse::<u128>()
                .is_ok_and(|ms| ms >= held.as_millis())
                .then_some((key, set.as_str()))
        })
}

/// How long the resend task waits after librdkafka refuses a record it is
/// queuing again, before it offers it again.
const RESEND_BACKOFF: Duration = Duration::from_millis(100);

/// Hand one record to librdkafka's queue, with the piece its report settles.
fn enqueue(
    producer: &ProducerSlot,
    delivery: &DeliveryState,
    topic: &str,
    payload: &Bytes,
    settlement: Settlement,
) -> std::result::Result<(), (Error, Settlement)> {
    let start = Instant::now();
    let bytes = payload.len() as u64;

    trace!(topic, bytes, "Kafka produce enqueue");

    let record: BaseRecord<'_, (), [u8], Settlement> =
        BaseRecord::with_opaque_to(topic, settlement).payload(payload.as_ref());
    // Counted before the enqueue, since the report can land before `send` returns.
    delivery.awaiting_report.fetch_add(1, Ordering::Relaxed);
    let sent = match producer.current.read().as_ref() {
        Some(current) => current.send(record),
        None => Err((
            KafkaError::MessageProduction(RDKafkaErrorCode::State),
            record,
        )),
    };
    match sent {
        Ok(()) => {
            let elapsed = start.elapsed();
            metrics::histogram!("receiver_kafka_send_duration_seconds")
                .record(elapsed.as_secs_f64());
            metrics::counter!("receiver_kafka_sends_total").increment(1);
            metrics::counter!("receiver_kafka_bytes_sent_total").increment(bytes);
            debug!(
                topic,
                bytes,
                duration_us = elapsed.as_micros(),
                "Kafka message enqueued"
            );
            delivery.refusing.clear();
            Ok(())
        }
        Err((e, record)) => {
            delivery.awaiting_report.fetch_sub(1, Ordering::Relaxed);
            metrics::counter!("receiver_kafka_send_errors_total").increment(1);
            // librdkafka refuses the same bytes on every retry, and the queue itself is fine.
            if e.rdkafka_error_code() == Some(RDKafkaErrorCode::MessageSizeTooLarge) {
                return Err((
                    Error::Rejected(format!("kafka refused the record: {e}")),
                    record.delivery_opaque,
                ));
            }
            if scalo::logger::log_sampled(&KAFKA_ERRORS, 1000) {
                let total = KAFKA_ERRORS.load(Ordering::Relaxed);
                error!(error = %e, topic, total_errors = total, "Kafka send failed (1 in 1000)");
            }
            if topic_missing(&e) {
                delivery.unserved.mark(topic);
            } else if e.rdkafka_error_code() != Some(RDKafkaErrorCode::QueueFull) {
                // A full queue is librdkafka's backpressure under load, not a producer that is down.
                delivery.refusing.trip();
            }
            Err((
                Error::Transport(format!("kafka send failed: {e}")),
                record.delivery_opaque,
            ))
        }
    }
}

/// Queue again, oldest first, every record answered at enqueue that
/// librdkafka gave up on, until the sink is dropped.
async fn resend_given_up(producer: Arc<ProducerSlot>, delivery: Arc<DeliveryState>) {
    loop {
        delivery.given_up.wake.notified().await;
        while let Some(taken) = send_oldest_given_up(&producer, &delivery) {
            if !taken {
                tokio::time::sleep(RESEND_BACKOFF).await;
            }
        }
    }
}

/// Queue the oldest record in `given_up`: `None` when there is none, `false`
/// when librdkafka takes none now.
fn send_oldest_given_up(producer: &ProducerSlot, delivery: &DeliveryState) -> Option<bool> {
    if producer.is_ended() {
        return (!delivery.given_up.is_empty()).then_some(false);
    }
    delivery.given_up.move_oldest(|record| {
        let answered = Box::new(Settling::Answered);
        match enqueue(producer, delivery, &record.topic, &record.payload, answered) {
            Ok(()) => None,
            // Bytes the queue took once cannot be over its ceiling, so this is unreachable in practice.
            Err((Error::Rejected(reason), _)) => {
                error!(topic = %record.topic, reason, "A record queued again was refused for good and dropped");
                None
            }
            Err((e, _)) => {
                debug!(error = %e, "Kafka refused a record queued again; retrying");
                Some(record)
            }
        }
    })
}

/// The librdkafka key bounding how many records share one batch.
const BATCH_MESSAGES_KEY: &str = "batch.num.messages";

/// Produce, one to a request and oldest first, every record in `oversize`,
/// until the sink is dropped. The producer is built on the first refusal.
async fn produce_alone(producer: Arc<ProducerSlot>, delivery: Arc<DeliveryState>) {
    loop {
        delivery.oversize.wake.notified().await;
        while !delivery.oversize.is_empty() {
            if !producer.is_built()
                && let Err(e) = producer.build()
            {
                delivery.failures.trip();
                if scalo::logger::log_sampled(&NO_ALONE_PRODUCER, 100) {
                    error!(error = %e, "No Kafka producer for size-refused records");
                }
            }
            if !producer.is_built() || !send_oldest_alone(&producer, &delivery) {
                tokio::time::sleep(RESEND_BACKOFF).await;
            }
        }
    }
}

/// Queue the oldest record in `oversize`, or `false` when librdkafka takes
/// none now.
fn send_oldest_alone(producer: &ProducerSlot, delivery: &DeliveryState) -> bool {
    if producer.is_ended() {
        return false;
    }
    let left = delivery.oversize.move_oldest(|record| {
        let Waiter {
            topic,
            payload,
            with,
        } = record;
        let (e, with) = enqueue(producer, delivery, &topic, &payload, with).err()?;
        debug!(error = %e, "Kafka refused a record sent alone; retrying");
        Some(Waiter {
            topic,
            payload,
            with,
        })
    });
    left.unwrap_or(true)
}

/// How long the dead-letter task waits after the DLQ refuses a record.
const DLQ_BACKOFF: Duration = Duration::from_secs(1);

/// Dead-letter, oldest first, every record in `condemned`, until the sink is
/// dropped. A record the DLQ refuses stays listed and is offered again.
async fn dead_letter_condemned(delivery: Arc<DeliveryState>) {
    loop {
        delivery.condemned.wake.notified().await;
        loop {
            let Some(record) = delivery.condemned.records.lock().front().cloned() else {
                break;
            };
            let rejects = delivery.rejects.get_or_init(Rejects::default);
            match rejects
                .dispose(&record.topic, &record.payload, &record.with, Keep::Start)
                .await
            {
                Disposal::DeadLettered | Disposal::Dropped => {
                    delivery.condemned.move_oldest(|_| None);
                    delivery.dlq_refusing.store(false, Ordering::Relaxed);
                }
                Disposal::Refused => {
                    delivery.dlq_refusing.store(true, Ordering::Relaxed);
                    tokio::time::sleep(DLQ_BACKOFF).await;
                }
            }
        }
    }
}

/// The refusal while records the broker refused wait for the DLQ.
fn dead_lettering() -> Error {
    Error::Transport("kafka is waiting for the DLQ to take records a broker refused".into())
}

/// The refusal while records librdkafka gave up on wait to be queued again.
fn queuing_again() -> Error {
    Error::Transport("kafka is queuing again records no broker confirmed".into())
}

/// Kafka sink backed by a `ThreadedProducer` and its delivery reports.
pub struct KafkaSink {
    producer: Arc<ProducerSlot>,
    delivery: Arc<DeliveryState>,

    /// Queues again the records answered at enqueue that librdkafka gave up
    /// on. Absent where the sink was built outside a Tokio runtime.
    _resender: Option<AbortOnDropHandle<()>>,

    /// Dead-letters the records answered at enqueue that the broker refused.
    _dead_letterer: Option<AbortOnDropHandle<()>>,

    /// Produces one to a request the records of a size-refused batch.
    _alone: Option<AbortOnDropHandle<()>>,

    /// Rebuild this producer and the one-record one after a fatal error.
    _rebuilders: Option<[AbortOnDropHandle<()>; 2]>,

    /// The `message.timeout.ms` this producer runs with for held answers,
    /// `None` for librdkafka's own.
    #[cfg(test)]
    held_message_timeout: Option<Duration>,
}

impl KafkaSink {
    /// Create a new Kafka sink.
    ///
    /// `held_message_timeout` is the `message.timeout.ms` to run with while
    /// some listener holds its answer for a delivery report, unless the
    /// operator set one: a request whose hold ran out is resent, and a first
    /// copy still queued past it would reach the broker as well.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the config names an unknown provider, or a
    /// transport or TLS settings scalo refuses. No client is built then.
    /// [`Error::Transport`] when librdkafka refuses to create the producer.
    pub fn new(config: &KafkaConfig, held_message_timeout: Option<Duration>) -> Result<Self> {
        let scalo_config = config.to_scalo_kafka_config_for_producer()?;
        let delivery = Arc::new(DeliveryState::new());

        if let Some(held) = held_message_timeout
            && let Some((key, set)) = outlives_the_hold(&scalo_config.librdkafka_overrides, held)
        {
            warn!(
                key,
                timeout_ms = %set,
                held_ms = held.as_millis(),
                "kafka.librdkafka_overrides sets the message timeout past the time a \
                 listener holds its answer, so a request can be answered unavailable \
                 while its record is still queued and later lands twice"
            );
        }

        let client = producer_config(&scalo_config, held_message_timeout)?;
        let mut one_record = client.clone();
        one_record.set(BATCH_MESSAGES_KEY, "1");
        let producer = Arc::new(ProducerSlot::new(client, Arc::clone(&delivery), false));
        producer
            .build()
            .map_err(|e| Error::Transport(format!("failed to create Kafka producer: {e}")))?;

        info!(
            brokers = ?config.brokers,
            profile = "high_throughput",
            held_message_timeout_ms = held_message_timeout.map(|t| t.as_millis()),
            "Kafka producer initialised"
        );

        let (resender, dead_letterer, alone, rebuilders) = tokio::runtime::Handle::try_current()
            .ok()
            .map(|runtime| {
                delivery.resends.store(true, Ordering::Relaxed);
                let resender = resend_given_up(Arc::clone(&producer), Arc::clone(&delivery));
                let dead_letterer = dead_letter_condemned(Arc::clone(&delivery));
                let one_record =
                    Arc::new(ProducerSlot::new(one_record, Arc::clone(&delivery), true));
                let alone = produce_alone(Arc::clone(&one_record), Arc::clone(&delivery));
                let rebuilders = [Arc::clone(&producer), one_record]
                    .map(|slot| AbortOnDropHandle::new(runtime.spawn(rebuild_ended(slot))));
                (
                    Some(AbortOnDropHandle::new(runtime.spawn(resender))),
                    Some(AbortOnDropHandle::new(runtime.spawn(dead_letterer))),
                    Some(AbortOnDropHandle::new(runtime.spawn(alone))),
                    Some(rebuilders),
                )
            })
            .unwrap_or_default();

        Ok(Self {
            producer,
            delivery,
            _resender: resender,
            _dead_letterer: dead_letterer,
            _alone: alone,
            _rebuilders: rebuilders,
            #[cfg(test)]
            held_message_timeout,
        })
    }

    /// Dead-letter to `rejects` the records answered at enqueue that the broker
    /// refuses. Without it they are dropped and counted.
    #[must_use]
    pub fn with_rejects(self, rejects: Rejects) -> Self {
        // Set once, on the sink just built.
        let _ = self.delivery.rejects.set(rejects);
        self
    }

    /// The `message.timeout.ms` this producer was built with for held answers.
    #[cfg(test)]
    pub(crate) fn held_message_timeout(&self) -> Option<Duration> {
        self.held_message_timeout
    }

    /// Refuse new records while as many as may wait are to be sent alone.
    fn room_to_send_alone(&self) -> Result<()> {
        if self.delivery.oversize.is_full() {
            return Err(Error::Transport(
                "kafka is sending a size-refused batch one record at a time".into(),
            ));
        }
        Ok(())
    }

    /// Queue a record whose delivery report answers the confirmation:
    /// [`Error::Rejected`] when the broker refused this record for good, and
    /// [`Error::Transport`] for any other failure.
    ///
    /// # Errors
    ///
    /// The enqueue error: [`Error::Rejected`] for a record librdkafka refuses
    /// for good, [`Error::Transport`] otherwise.
    pub fn confirm(&self, topic: &str, payload: &Bytes) -> Result<Confirmation> {
        self.room_to_send_alone()?;
        let (answer, confirmation) = Confirmation::pending();
        enqueue(
            &self.producer,
            &self.delivery,
            topic,
            payload,
            Box::new(Settling::Confirmed(answer)),
        )
        .map_err(|(e, _)| e)?;
        Ok(confirmation)
    }

    /// Whether to send a held record: refused for [`SINK_RETRY_AFTER`] after a
    /// failure [`is_healthy`](Sink::is_healthy) reports, then let through to
    /// try the bus again.
    pub(crate) fn admits(&self) -> bool {
        self.delivery.refusing.admits(SINK_RETRY_AFTER)
            && self.delivery.failures.admits(SINK_RETRY_AFTER)
    }

    /// Whether the cluster said less than [`SINK_RETRY_AFTER`] ago that it does
    /// not serve `topic`, so a held record for it is refused unsent. Every
    /// other topic is unaffected.
    #[must_use]
    pub fn topic_unserved(&self, topic: &str) -> bool {
        self.delivery.unserved.refuses(topic)
    }

    /// Whether the last thing the cluster said of `topic` is that it does not
    /// serve it, however long ago.
    #[must_use]
    pub fn topic_listed_unserved(&self, topic: &str) -> bool {
        self.delivery.unserved.lists(topic)
    }

    /// Records the producer holds that no broker has confirmed yet: queued
    /// or in flight, and those waiting to be queued again or for the DLQ.
    #[must_use]
    pub fn outstanding(&self) -> u64 {
        self.delivery.outstanding()
    }

    /// [`Sink::flush`] with the timeout as a parameter.
    ///
    /// `rd_kafka_flush` blocks until every record is delivered or the timeout
    /// expires, so it runs on the blocking pool. The shutdown path awaits this,
    /// and holding a runtime worker for the whole budget stalls the other
    /// listeners' shutdown and the metrics server with them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transport`] when the timeout expires with records still
    /// in flight -- those are lost when the process exits.
    pub(crate) async fn flush_within(&self, timeout: Duration) -> Result<()> {
        // A clone shares the producer; only the last one dropped stops the
        // polling thread, so the sink keeps its producer while this runs.
        let producer = self.producer.current.read().clone();
        let deadline = tokio::time::Instant::now() + timeout;
        tokio::task::spawn_blocking(move || {
            // An Err only says the timeout expired, so the count says how many records it stranded.
            let _ = producer.map(|producer| producer.flush(Timeout::After(timeout)));
        })
        .await
        .map_err(|e| Error::Transport(format!("kafka flush task failed: {e}")))?;
        // The reports the flush delivered may have listed records to send alone
        // or for the DLQ.
        while self.outstanding() > 0
            && !self.delivery.waits_on_the_dlq_alone()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let remaining = self.outstanding();

        if remaining > 0 {
            error!(remaining, "Kafka flush timed out with messages in flight");
            self.delivery.failures.trip();
            return Err(Error::Transport(format!(
                "kafka flush timed out with {remaining} messages still in flight -- \
                 they are lost on exit"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl Sink for KafkaSink {
    /// Queue a record for delivery.
    ///
    /// Returns once librdkafka has taken the record into its own queue, which
    /// is not delivery: `DeliveryObserver` reports what a broker made of it
    /// later, and a record it gives up on is queued again.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] while records librdkafka gave up on wait to be
    /// queued again, so the buffer in front holds new ones and the two cannot
    /// outgrow librdkafka's queue together, and while as many as may wait are
    /// waiting to be sent alone or for the DLQ. The enqueue error otherwise.
    async fn send(&self, topic: &str, payload: Bytes) -> Result<()> {
        if !self.delivery.given_up.is_empty() {
            return Err(queuing_again());
        }
        self.room_to_send_alone()?;
        if self.delivery.condemned.is_full() {
            return Err(dead_lettering());
        }
        enqueue(
            &self.producer,
            &self.delivery,
            topic,
            &payload,
            Box::new(Settling::Answered),
        )
        .map_err(|(e, _)| e)
    }

    /// Queue a record whose delivery report answers the confirmation:
    /// [`Error::Rejected`] when the broker refused this record for good, and
    /// [`Error::Transport`] for any other failure.
    ///
    /// # Errors
    ///
    /// As [`send`](Self::send).
    async fn send_confirmed(&self, topic: &str, payload: &Bytes) -> Result<Confirmation> {
        if !self.delivery.given_up.is_empty() {
            return Err(queuing_again());
        }
        self.confirm(topic, payload)
    }

    /// Flush queued records, then report what librdkafka could not deliver.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transport`] when the timeout expires with records still
    /// in flight -- those are lost when the process exits.
    async fn flush(&self) -> Result<()> {
        self.flush_within(FLUSH_TIMEOUT).await
    }

    /// Up while librdkafka takes records AND a broker delivers them, down from
    /// a failure of either until its next success.
    ///
    /// Two latches rather than one: an accepted enqueue says nothing about the
    /// broker, so it must not clear a delivery failure. Down too from a fatal
    /// error until the producer is rebuilt.
    fn is_healthy(&self) -> bool {
        !self.producer.is_ended()
            && !self.delivery.refusing.is_tripped()
            && !self.delivery.failures.is_tripped()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// TEST-NET-1 (RFC 5737), reserved for documentation -- never routable.
    const UNROUTABLE_BROKER: &str = "192.0.2.1:9092";

    /// A sink config pointed at nothing, with the local message timeout set so
    /// a test does not wait out librdkafka's five-minute default.
    /// The default config with a broker, which scalo requires of every client.
    fn brokered() -> KafkaConfig {
        KafkaConfig {
            brokers: vec![UNROUTABLE_BROKER.to_string()],
            ..KafkaConfig::default()
        }
    }

    fn unroutable_config(message_timeout_ms: &str) -> KafkaConfig {
        let mut config = brokered();
        config.librdkafka_overrides.insert(
            "message.timeout.ms".to_string(),
            message_timeout_ms.to_string(),
        );
        config
    }

    fn timed_out() -> KafkaError {
        KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut)
    }

    fn waiter<X>(payload: &'static [u8], with: X) -> Waiter<X> {
        Waiter {
            topic: Box::from("events"),
            payload: Bytes::from_static(payload),
            with,
        }
    }

    fn waiting_alone() -> Waiter<Settlement> {
        waiter(b"{}", Box::new(Settling::Answered))
    }

    /// Move the one record `list` holds as the producer's queue takes it, with
    /// a count under way, and return the count.
    fn counted_mid_move<X>(state: &Arc<DeliveryState>, list: &Waiting<X>) -> u64 {
        let mut counting = None;
        list.move_oldest(|_| {
            let state_seen = Arc::clone(state);
            let (started, starts) = std::sync::mpsc::channel();
            counting = Some(std::thread::spawn(move || {
                let _ = started.send(());
                state_seen.outstanding()
            }));
            starts.recv().unwrap();
            // Long enough for the count to reach the lock.
            std::thread::sleep(Duration::from_millis(200));
            state.awaiting_report.fetch_add(1, Ordering::Relaxed);
            None
        });
        counting.unwrap().join().unwrap()
    }

    /// A record on its way from a list to the producer is still counted: a
    /// count taken mid-move waits for the list and then sees its report.
    #[test]
    fn a_record_moving_to_the_producer_is_counted() {
        let state = Arc::new(DeliveryState::new());
        state.given_up.push(waiter(b"{}", ()));
        assert_eq!(counted_mid_move(&state, &state.given_up), 1);

        let state = Arc::new(DeliveryState::new());
        state.oversize.push(waiting_alone());
        assert_eq!(counted_mid_move(&state, &state.oversize), 1);
    }

    /// Records waiting to be sent alone, or for the DLQ, turn new ones away at
    /// a count or a size, and take them again once one has left. A held record
    /// never waits for the DLQ here, so that list leaves it alone.
    #[tokio::test]
    async fn a_full_list_refuses_new_records_until_one_leaves() {
        static LARGE: [u8; WAITING_MAX_BYTES / 4] = [b'x'; WAITING_MAX_BYTES / 4];
        let small = Bytes::from_static(b"{}");
        for (payload, fills) in [(&b"{}"[..], WAITING_MAX), (&LARGE[..], 4)] {
            for alone in [true, false] {
                // One worker, so no task takes a record between two awaits
                // that never yield.
                let sink = KafkaSink::new(&brokered(), None).unwrap();
                let push = || {
                    if alone {
                        let answered = Box::new(Settling::Answered);
                        sink.delivery.oversize.push(waiter(payload, answered));
                    } else {
                        let reason = Box::from("refused");
                        sink.delivery.condemned.push(waiter(payload, reason));
                    }
                };
                let case = format!("alone {alone}, {fills} of {} bytes", payload.len());

                (1..fills).for_each(|_| push());
                assert!(sink.send("events", small.clone()).await.is_ok(), "{case}");

                push();
                let refused = sink.send("events", small.clone()).await;
                assert!(matches!(refused, Err(Error::Transport(_))), "{case}");
                assert_eq!(sink.confirm("events", &small).is_err(), alone, "{case}");

                if alone {
                    sink.delivery.oversize.move_oldest(|_| None);
                } else {
                    sink.delivery.condemned.move_oldest(|_| None);
                }
                assert!(sink.send("events", small.clone()).await.is_ok(), "{case}");
            }
        }
    }

    /// While the one-record producer does not build, the sink reads unhealthy.
    #[tokio::test]
    async fn a_one_record_producer_that_does_not_build_reads_unhealthy() {
        let delivery = Arc::new(DeliveryState::new());
        delivery.oversize.push(waiting_alone());
        assert!(delivery.failures.admits(SINK_RETRY_AFTER));
        let mut unbuildable = ClientConfig::new();
        unbuildable.set("security.protocol", "no-such-protocol");

        let slot = ProducerSlot::new(unbuildable, Arc::clone(&delivery), true);
        let task = AbortOnDropHandle::new(tokio::spawn(produce_alone(
            Arc::new(slot),
            Arc::clone(&delivery),
        )));

        tokio::time::timeout(Duration::from_secs(5), async {
            while delivery.failures.admits(SINK_RETRY_AFTER) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the sink still reads healthy");
        assert!(!delivery.oversize.is_empty(), "the record is kept");
        drop(task);
    }

    #[test]
    fn failure_reason_is_the_librdkafka_error_code() {
        assert_eq!(failure_reason(&timed_out()), "MessageTimedOut");
    }

    /// A PLAIN password over a plaintext transport is refused before
    /// librdkafka gets a client that could send it.
    #[test]
    fn plain_over_a_plaintext_transport_builds_no_producer() {
        let mut config = unroutable_config("1000");
        config.sasl = Some(crate::config::SaslConfig {
            enabled: true,
            mechanism: "PLAIN".to_string(),
            username: "dfe".to_string(),
            password: scalo::SensitiveString::new("secret"),
        });

        let refused = KafkaSink::new(&config, None);

        let Err(Error::Config(message)) = refused else {
            panic!("expected a config refusal, got {:?}", refused.err());
        };
        assert!(message.contains("SASL PLAIN"), "{message}");
    }

    /// The producer runs the transport a provider preset names, not the one
    /// the receiver derived.
    #[test]
    fn a_provider_preset_reaches_the_producer() {
        let mut client = brokered().to_scalo_kafka_config_for_producer().unwrap();
        client.provider = Some("confluent-cloud".to_string());
        let checked = crate::config::checked_client_config(client).unwrap();

        // scalo refuses a Kafka TLS client with no TLS 1.3 floor file.
        let dir = tempfile::tempdir().unwrap();
        let floor = dir.path().join("openssl.cnf");
        let producer = temp_env::with_var("OPENSSL_CONF", Some(&floor), || {
            producer_config(&checked, None)
        })
        .unwrap();

        assert_eq!(producer.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(producer.get("sasl.mechanism"), Some("PLAIN"));
    }

    /// The default config turns librdkafka stats off on the client the sink
    /// builds, over the profile's own interval: nothing here reads them.
    #[test]
    fn the_default_client_builds_no_stats() {
        assert!(
            PRODUCER_HIGH_THROUGHPUT
                .iter()
                .any(|(key, _)| *key == "statistics.interval.ms"),
            "the profile no longer sets a stats interval, so this test proves nothing"
        );
        let scalo_config = brokered().to_scalo_kafka_config_for_producer().unwrap();
        let client = producer_config(&scalo_config, None).unwrap();
        assert_eq!(client.get("statistics.interval.ms"), Some("0"));
    }

    /// Holding answers bounds how long a record waits for its broker, and an
    /// operator's own setting still wins, under either librdkafka name.
    #[test]
    fn a_held_message_timeout_applies_unless_the_operator_set_one() {
        let held = Some(Duration::from_secs(20));
        let scalo_config = brokered().to_scalo_kafka_config_for_producer().unwrap();
        assert_eq!(
            producer_config(&scalo_config, None)
                .unwrap()
                .get(MESSAGE_TIMEOUT_KEY),
            None,
            "answers at enqueue keep librdkafka's own timeout"
        );
        assert_eq!(
            producer_config(&scalo_config, held)
                .unwrap()
                .get(MESSAGE_TIMEOUT_KEY),
            Some("20000")
        );

        let overridden = unroutable_config("5000")
            .to_scalo_kafka_config_for_producer()
            .unwrap();
        assert_eq!(
            producer_config(&overridden, held)
                .unwrap()
                .get(MESSAGE_TIMEOUT_KEY),
            Some("5000")
        );

        let mut by_alias = brokered();
        by_alias
            .librdkafka_overrides
            .insert("delivery.timeout.ms".to_string(), "5000".to_string());
        let client = producer_config(
            &by_alias.to_scalo_kafka_config_for_producer().unwrap(),
            held,
        )
        .unwrap();
        assert_eq!(client.get("delivery.timeout.ms"), Some("5000"));
        assert_eq!(
            client.get(MESSAGE_TIMEOUT_KEY),
            None,
            "both names set leave the timeout to hash order"
        );
    }

    /// A timeout at or past the hold is caught under either librdkafka name,
    /// and one inside the hold, or none, is not.
    #[test]
    fn a_timeout_outliving_the_hold_is_caught_under_either_name() {
        let held = Duration::from_secs(20);
        for key in [MESSAGE_TIMEOUT_KEY, DELIVERY_TIMEOUT_KEY] {
            let mut overrides = std::collections::HashMap::new();
            overrides.insert(key.to_string(), "20000".to_string());
            assert_eq!(outlives_the_hold(&overrides, held), Some((key, "20000")));

            overrides.insert(key.to_string(), "19999".to_string());
            assert_eq!(
                outlives_the_hold(&overrides, held),
                None,
                "{key} inside the hold"
            );
        }
        let defaults = brokered().to_scalo_kafka_config_for_producer().unwrap();
        assert_eq!(
            outlives_the_hold(&defaults.librdkafka_overrides, held),
            None
        );
    }

    /// The value librdkafka itself runs for `key` once it takes `client`.
    fn librdkafka_runs(client: &ClientConfig, key: &str) -> String {
        client
            .create_native_config()
            .expect("librdkafka takes every key the config sets")
            .get(key)
            .expect("librdkafka knows the key")
    }

    /// An operator's override wins over the sizing surface, and one under the
    /// other librdkafka name replaces the sizing default instead of racing it.
    #[test]
    fn an_override_wins_over_sizing_under_either_librdkafka_name() {
        let sized = brokered()
            .to_scalo_kafka_config_for_producer()
            .unwrap()
            .sizing
            .resolved_producer_map();
        assert_eq!(
            sized.get("compression.type").map(String::as_str),
            Some("zstd"),
            "sizing no longer sets the codec, so this test proves nothing"
        );
        assert!(
            sized.get("linger.ms").is_some_and(|ms| ms != "5"),
            "sizing no longer sets a linger other than 5, so this test proves nothing"
        );

        let mut named = brokered();
        for (key, value) in [("compression.type", "lz4"), ("linger.ms", "5")] {
            named
                .librdkafka_overrides
                .insert(key.to_string(), value.to_string());
        }
        let client =
            producer_config(&named.to_scalo_kafka_config_for_producer().unwrap(), None).unwrap();
        assert_eq!(client.get("compression.type"), Some("lz4"));
        assert_eq!(client.get("linger.ms"), Some("5"));
        assert_eq!(
            client.get("compression.level"),
            None,
            "zstd's level stays off another codec"
        );
        assert_eq!(librdkafka_runs(&client, "compression.codec"), "lz4");
        assert_eq!(librdkafka_runs(&client, "linger.ms"), "5");

        let mut by_alias = brokered();
        by_alias
            .librdkafka_overrides
            .insert("compression.codec".to_string(), "lz4".to_string());
        let client = producer_config(
            &by_alias.to_scalo_kafka_config_for_producer().unwrap(),
            None,
        )
        .unwrap();
        assert_eq!(client.get("compression.codec"), Some("lz4"));
        assert_eq!(
            client.get("compression.type"),
            None,
            "both names set leave the codec to hash order"
        );
        assert_eq!(librdkafka_runs(&client, "compression.codec"), "lz4");
    }

    /// A record no broker confirms answers its confirmation with a transient
    /// failure, so its sender is told to retry.
    ///
    /// No broker and no Docker: `message.timeout.ms` expires locally against an
    /// unroutable address, and the failed report answers the confirmation.
    #[tokio::test]
    async fn a_delivery_failure_answers_the_confirmation() {
        let sink = KafkaSink::new(&unroutable_config("1000"), None).unwrap();

        let confirmation = sink
            .confirm("stranded", &Bytes::from_static(b"{}"))
            .unwrap_or_else(|e| panic!("librdkafka queues locally: {e}"));

        let confirmed = tokio::time::timeout(Duration::from_secs(20), confirmation.confirmed())
            .await
            .expect("the report arrives once the message timeout expires");
        assert!(
            matches!(confirmed, Err(Error::Transport(_))),
            "a record no broker confirmed must not answer success: {confirmed:?}"
        );
    }

    /// A record answered at enqueue that librdkafka gives up on is queued
    /// again, every time, so the sink still holds it after several message
    /// timeouts, and new records wait in the buffer in front meanwhile.
    #[tokio::test]
    async fn an_enqueued_record_is_queued_again_each_time_librdkafka_gives_it_up() {
        let config = KafkaConfig {
            brokers: vec![UNROUTABLE_BROKER.to_string()],
            ..KafkaConfig::default()
        };
        let sink = KafkaSink::new(&config, Some(Duration::from_millis(300))).unwrap();
        sink.send("stranded", Bytes::from_static(b"{}"))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !sink.delivery.failures.is_tripped() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            sink.delivery.failures.is_tripped(),
            "no report gave the record up"
        );
        // Past several message timeouts.
        tokio::time::sleep(Duration::from_secs(2)).await;
        // A report lists its record before it counts itself done, so one
        // landing now reads as two.
        assert!(
            sink.outstanding() > 0,
            "the sink no longer holds the record"
        );

        // A new record is refused while one waits to go back in. One worker, so
        // the resend task cannot take this one before the send runs.
        sink.delivery.given_up.push(waiter(b"{}", ()));
        let refused = sink.send("stranded", Bytes::from_static(b"{}")).await;
        assert!(
            matches!(refused, Err(Error::Transport(_))),
            "got {refused:?}"
        );
    }

    /// A record refused at enqueue is refused for good, so the caller can
    /// dead-letter it rather than fail the whole request.
    #[tokio::test]
    async fn a_record_refused_at_enqueue_is_refused_for_good() {
        let sink = KafkaSink::new(&unroutable_config("60000"), None).unwrap();
        let ceiling = scalo::transport::kafka::MESSAGE_MAX_BYTES as usize;

        let refused = sink.confirm("events", &Bytes::from(vec![b'x'; ceiling + 1]));

        assert!(
            matches!(refused, Err(Error::Rejected(_))),
            "got {refused:?}"
        );
    }

    /// A delivery report refusing this record for good answers its
    /// confirmation Rejected, for the reject path. One librdkafka retries, or
    /// any code not listed, answers Transport, so the record is offered again.
    #[test]
    fn a_delivery_failure_is_a_refusal_only_for_codes_permanent_to_the_record() {
        use RDKafkaErrorCode as Code;
        let cases = [
            (Code::MessageSizeTooLarge, false),
            (Code::InvalidMessageSize, false),
            (Code::InvalidRecord, true),
            (Code::InvalidTimestamp, true),
            (Code::TopicAuthorizationFailed, false),
            (Code::ClusterAuthorizationFailed, false),
            (Code::InvalidTopic, true),
            (Code::UnknownTopic, false),
            (Code::UnknownPartition, true),
            (Code::MessageTimedOut, false),
            (Code::UnknownTopicOrPartition, false),
            (Code::NotLeaderForPartition, false),
            (Code::NotEnoughReplicas, false),
            (Code::RequestTimedOut, false),
            (Code::InvalidMessage, false),
            (Code::PurgeQueue, false),
            (Code::PurgeInflight, false),
            (Code::AllBrokersDown, false),
        ];
        for (code, for_good) in cases {
            let refusal = refusal(&KafkaError::MessageProduction(code));
            assert_eq!(
                matches!(refusal, Error::Rejected(_)),
                for_good,
                "{code:?} answered {refusal:?}"
            );
            if !for_good {
                assert!(matches!(refusal, Error::Transport(_)), "{code:?}");
            }
        }
        assert!(matches!(
            refusal(&KafkaError::Canceled),
            Error::Transport(_)
        ));
    }

    #[test]
    fn failure_reason_falls_back_for_a_non_production_error() {
        assert_eq!(failure_reason(&KafkaError::Canceled), "other");
    }

    /// A broker refusing every record reports per record. Only the first line
    /// per topic is logged; the counters carry the rest.
    #[test]
    fn a_topic_logs_its_first_delivery_failure_only() {
        let state = DeliveryState::new();
        assert!(state.first_failure_on("events"));
        assert!(!state.first_failure_on("events"));
        assert!(state.first_failure_on("audit"));
    }

    #[test]
    fn health_follows_the_delivery_report_in_both_directions() {
        let state = Arc::new(DeliveryState::new());
        let observer = DeliveryObserver {
            state: Arc::clone(&state),
            alone: false,
            slot: Weak::new(),
            build: 0,
        };

        observer.failed("events", &timed_out());
        assert!(state.failures.is_tripped());

        observer.delivered("events");
        assert!(!state.failures.is_tripped());

        // A refusal of one record says nothing about the next.
        observer.failed(
            "events",
            &KafkaError::MessageProduction(RDKafkaErrorCode::InvalidRecord),
        );
        assert!(!state.failures.is_tripped());
    }

    /// A topic the cluster does not serve is refused on its own, and a broker
    /// taking a record for it lifts the refusal. The sink as a whole stays up.
    #[test]
    fn an_unserved_topic_is_refused_alone_until_a_broker_takes_a_record() {
        let state = Arc::new(DeliveryState::new());
        let observer = DeliveryObserver {
            state: Arc::clone(&state),
            alone: false,
            slot: Weak::new(),
            build: 0,
        };
        let unserved = KafkaError::MessageProduction(RDKafkaErrorCode::UnknownTopicOrPartition);

        assert!(!state.unserved.refuses("absent"), "nothing listed");
        observer.failed("absent", &unserved);

        assert!(state.unserved.refuses("absent"));
        assert!(!state.unserved.refuses("served"), "another topic");
        assert!(!state.failures.is_tripped(), "the sink as a whole is up");

        observer.delivered("served");
        assert!(state.unserved.refuses("absent"), "another topic's success");
        observer.delivered("absent");
        assert!(!state.unserved.refuses("absent"));
        assert_eq!(state.unserved.listed.load(Ordering::Relaxed), 0);
    }

    /// The refusal ends [`SINK_RETRY_AFTER`] after the cluster last said the
    /// topic is not served, so one attempt asks again.
    #[test]
    fn an_unserved_topic_is_asked_again_after_the_retry_wait() {
        let unserved = UnservedTopics::new();
        unserved.mark("absent");
        let topics = unserved.topics.read();
        let latch = topics.get("absent").expect("listed");
        assert!(!latch.admits(SINK_RETRY_AFTER));
        assert!(latch.admits(Duration::ZERO));
    }

    /// A held record waits longer than the refusals last, and its topic is
    /// still the reason it failed.
    #[tokio::test(start_paused = true)]
    async fn an_unserved_topic_stays_listed_past_the_retry_wait() {
        let unserved = UnservedTopics::new();
        unserved.mark("absent");
        assert!(unserved.refuses("absent") && unserved.lists("absent"));
        tokio::time::advance(SINK_RETRY_AFTER + Duration::from_millis(1)).await;
        assert!(!unserved.refuses("absent"), "still refused past the wait");
        assert!(unserved.lists("absent"), "no longer listed");
        unserved.clear("absent");
        assert!(!unserved.lists("absent"), "served, and still listed");
    }

    /// A cluster that serves one topic and not another, with no Docker:
    /// librdkafka's in-process mock broker. A held record for the missing
    /// topic is answered with the reason inside the sender's timeout, the next
    /// one is refused unsent, and the served topic is delivered throughout.
    #[tokio::test]
    async fn a_missing_topic_fails_fast_and_leaves_other_topics_alone() {
        let cluster = rdkafka::mocking::MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("served", 1, 1).expect("topic");
        let config = KafkaConfig {
            brokers: vec![cluster.bootstrap_servers()],
            ..KafkaConfig::default()
        };
        let sink = KafkaSink::new(&config, Some(Duration::from_secs(20))).unwrap();
        let record = Bytes::from_static(b"{}");

        let started = Instant::now();
        let first = sink.confirm("absent", &record).expect("queued locally");
        let answer = tokio::time::timeout(Duration::from_secs(10), first.confirmed())
            .await
            .expect("the report names the missing topic before the message timeout");
        assert!(matches!(answer, Err(Error::Transport(_))), "{answer:?}");
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "answered after {:?}",
            started.elapsed()
        );
        assert!(sink.topic_unserved("absent"));
        assert!(sink.is_healthy(), "one topic marked the whole sink down");

        // librdkafka now knows the topic is missing, and refuses it at the enqueue.
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Ok(again) = sink.confirm("absent", &record) {
                let answer = again.confirmed().await;
                assert!(matches!(answer, Err(Error::Transport(_))), "{answer:?}");
            }
        })
        .await
        .expect("an enqueue for the missing topic is refused");
        let fresh = DeliveryState::new();
        let asked = Instant::now();
        while enqueue(
            &sink.producer,
            &fresh,
            "absent",
            &record,
            Box::new(Settling::Answered),
        )
        .is_ok()
        {
            // librdkafka asks for a missing topic's metadata again once a second.
            assert!(asked.elapsed() < Duration::from_secs(10), "never refused");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(fresh.unserved.refuses("absent"));
        assert!(
            !fresh.refusing.is_tripped() && sink.is_healthy() && sink.admits(),
            "one topic's enqueue marked the whole sink down"
        );

        let served = sink.confirm("served", &record).expect("queued locally");
        tokio::time::timeout(Duration::from_secs(10), served.confirmed())
            .await
            .expect("the served topic's report arrives")
            .expect("the served topic is delivered");
        assert!(!sink.topic_unserved("served"));
        assert!(sink.topic_unserved("absent"), "another topic's success");
    }

    /// A record no broker ever takes has to reach the sink's health flag.
    ///
    /// No broker and no Docker: `message.timeout.ms` expires locally against an
    /// unroutable address, so this is librdkafka's own delivery report carrying
    /// its own error code, not a hand-built one.
    #[tokio::test]
    async fn a_broker_that_never_takes_a_record_makes_the_sink_unhealthy() {
        let sink = KafkaSink::new(&unroutable_config("1000"), None).unwrap();
        sink.send("stranded", Bytes::from_static(b"{}"))
            .await
            .expect("librdkafka queues locally regardless of broker reachability");
        assert!(
            sink.is_healthy(),
            "the record is only queued -- nothing is known about the broker yet"
        );

        // The report lands on librdkafka's polling thread once the local
        // message timeout expires.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while sink.is_healthy() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        assert!(
            !sink.is_healthy(),
            "the broker never took the record and the sink still reports healthy -- \
             a delivery failure is invisible to /readyz and to the dashboard"
        );
    }

    /// Through an outage the sink reports one state, while admission still lets
    /// traffic through every [`SINK_RETRY_AFTER`] to try it.
    #[tokio::test(start_paused = true)]
    async fn an_outage_reports_down_until_a_success() {
        let sink = KafkaSink::new(&unroutable_config("60000"), None).unwrap();
        for latch in [&sink.delivery.failures, &sink.delivery.refusing] {
            for retry in 0..3 {
                latch.trip();
                assert!(!sink.admits(), "retry {retry}: admitted at once");
                assert!(!sink.is_healthy(), "retry {retry}: up after a failure");
                tokio::time::advance(SINK_RETRY_AFTER).await;
                assert!(sink.admits(), "retry {retry}: nothing would try the bus");
                assert!(!sink.is_healthy(), "retry {retry}: up with no success");
            }
            latch.clear();
            assert!(sink.is_healthy() && sink.admits());
        }
    }

    /// An accepted enqueue says nothing about the broker, so it must not clear
    /// a delivery failure. One flag for both would go healthy again on the very
    /// next record, and a broker refusing every one of them would read as
    /// healthy for as long as the local queue had room.
    #[tokio::test]
    async fn an_accepted_enqueue_does_not_clear_a_delivery_failure() {
        let sink = KafkaSink::new(&unroutable_config("60000"), None).unwrap();
        sink.delivery.failures.trip();

        sink.send("stranded", Bytes::from_static(b"{}"))
            .await
            .expect("librdkafka queues locally regardless of broker reachability");

        assert!(
            !sink.is_healthy(),
            "a queued record cleared a broker-side delivery failure"
        );
    }

    /// A record over `message.max.bytes` is refused for good at enqueue, and
    /// the producer queue stays healthy: one oversized record says nothing
    /// about the next.
    #[tokio::test]
    async fn a_record_over_the_size_ceiling_is_rejected() {
        let sink = KafkaSink::new(&unroutable_config("60000"), None).unwrap();
        let ceiling = scalo::transport::kafka::MESSAGE_MAX_BYTES as usize;

        let result = sink
            .send("events", Bytes::from(vec![b'x'; ceiling + 1]))
            .await;

        assert!(matches!(result, Err(Error::Rejected(_))), "got {result:?}");
        assert!(sink.is_healthy());
    }

    /// A full producer queue refuses the record as retryable and leaves the
    /// sink healthy: it is backpressure, and the next record may fit.
    #[tokio::test]
    async fn a_full_queue_is_retryable_and_leaves_the_sink_healthy() {
        let mut config = unroutable_config("60000");
        config
            .librdkafka_overrides
            .insert("queue.buffering.max.messages".to_string(), "1".to_string());
        let sink = KafkaSink::new(&config, None).unwrap();
        let record = Bytes::from_static(b"{}");

        let _queued = sink
            .confirm("events", &record)
            .unwrap_or_else(|e| panic!("the first record fits the queue: {e}"));
        let refused = sink.confirm("events", &record);

        assert!(
            matches!(&refused, Err(Error::Transport(reason)) if reason.contains("full")),
            "got {:?}",
            refused.err()
        );
        assert!(sink.is_healthy(), "a full queue marked the producer down");
    }

    /// A record librdkafka refused never gets a delivery report, so it must not
    /// count as in flight at the shutdown flush.
    #[tokio::test]
    async fn a_refused_record_leaves_nothing_in_flight() {
        let sink = KafkaSink::new(&unroutable_config("60000"), None).unwrap();
        let ceiling = scalo::transport::kafka::MESSAGE_MAX_BYTES as usize;
        let refused = sink
            .send("events", Bytes::from(vec![b'x'; ceiling + 1]))
            .await;
        assert!(
            matches!(refused, Err(Error::Rejected(_))),
            "got {refused:?}"
        );

        let flushed = sink.flush_within(Duration::ZERO).await;
        assert!(
            flushed.is_ok(),
            "a refused record read as stranded: {flushed:?}"
        );
    }

    /// A timed-out flush reports the records still in flight, not librdkafka's
    /// out-queue length, which also counts the stats, log and error events
    /// waiting on the main queue.
    ///
    /// The test holds a read lock the first-failure log needs to write, so the
    /// polling thread stalls inside the one record's delivery report and stats
    /// events queue up behind it. A zero timeout flushes without polling them
    /// away.
    #[tokio::test]
    async fn a_timed_out_flush_counts_records_not_queued_events() {
        let mut config = unroutable_config("1000");
        config
            .librdkafka_overrides
            .insert("statistics.interval.ms".to_string(), "200".to_string());
        let sink = KafkaSink::new(&config, None).unwrap();
        sink.send("stranded", Bytes::from_static(b"{}"))
            .await
            .expect("librdkafka queues locally regardless of broker reachability");

        let state = Arc::clone(&sink.delivery);
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _read = state.logged.read();
            let _ = held_tx.send(());
            let _ = release_rx.recv();
        });
        held_rx.recv().expect("the lock holder started");

        // Health drops as the report starts, just before it blocks on the lock.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while sink.is_healthy() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let report_started = !sink.is_healthy();
        tokio::time::sleep(Duration::from_secs(1)).await;

        let result = sink.flush_within(Duration::ZERO).await;

        // Released before any assert: dropping the sink joins the stalled polling thread.
        let _ = release_tx.send(());
        holder.join().expect("the lock holder finished");

        assert!(report_started, "the record's delivery report never arrived");
        let message = result
            .expect_err("the record's report has not finished, so it is still in flight")
            .to_string();
        assert!(message.contains("with 1 messages"), "{message}");
    }

    /// The shutdown flush must not hold a runtime worker.
    ///
    /// One worker, so an inline `rd_kafka_flush` starves every other task for
    /// the whole timeout. On the real shutdown path those tasks are the other
    /// listeners and the metrics server.
    #[tokio::test(flavor = "current_thread")]
    async fn flush_leaves_the_runtime_worker_free() {
        let sink = KafkaSink::new(&unroutable_config("60000"), None).unwrap();
        sink.send("stranded", Bytes::from_static(b"{}"))
            .await
            .expect("librdkafka queues locally regardless of broker reachability");

        let ticks = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&ticks);
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                counter.fetch_add(1, Ordering::Relaxed);
            }
        });

        let result = sink.flush_within(Duration::from_millis(500)).await;
        ticker.abort();

        assert!(
            result.is_err(),
            "the record cannot be delivered, so the flush has to time out"
        );
        assert!(
            ticks.load(Ordering::Relaxed) > 0,
            "no other task ran during the flush -- it held the only runtime worker"
        );
    }
}
