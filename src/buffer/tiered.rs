// Project:   dfe-receiver
// File:      src/buffer/tiered.rs
// Purpose:   InMemoryBuffer wrapper with circuit breaker
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! In-memory buffer with circuit breaker for sink unavailability.
//!
//! Uses scalo's CircuitBreaker for health tracking with half-open state support.
//! Messages are buffered in memory during outages and drained when the downstream
//! sink recovers.
//!
//! This is the default buffer backend (no disk I/O). For opt-in disk spillover,
//! see `SinkBackend::Tiered` which uses scalo's `TieredSink` with a disk spool.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use scalo::tiered_sink::{CircuitBreaker, CircuitState};
use tracing::{debug, warn};

use crate::buffer::{Disposal, Keep, Rejects};
use crate::config::{BufferConfig, QueueBound};
use crate::error::{Error, Result};
use crate::sink::{Sent, Sink};

/// Messages taken per drain cycle.
const DRAIN_BATCH: usize = 100;

/// How long `flush` keeps draining before it gives up and reports what is left.
/// Sits under a Kubernetes `terminationGracePeriodSeconds` of 30.
pub(crate) const FLUSH_DEADLINE: Duration = Duration::from_secs(10);

/// Message queued during sink unavailability.
#[derive(Clone)]
struct SpillMessage {
    topic: String,
    payload: Bytes,
}

impl SpillMessage {
    /// Bytes this message holds, for the queue's byte bound.
    fn weight(&self) -> usize {
        self.topic.len() + self.payload.len()
    }
}

/// What `messages` weigh together.
fn weight<'a>(messages: impl IntoIterator<Item = &'a SpillMessage>) -> usize {
    messages.into_iter().map(SpillMessage::weight).sum()
}

/// The spill queue and the bytes it holds, under one lock.
#[derive(Default)]
struct SpillQueue {
    messages: VecDeque<SpillMessage>,
    /// Messages a drain has out, which can all come back, so they count
    /// against the bound until it ends.
    draining: usize,
    /// What `messages` and those out on a drain weigh.
    bytes: usize,
    /// Set while the queue's last offer did not fit and nothing has left since.
    refusing: bool,
}

impl SpillQueue {
    /// Messages not delivered yet, those out on a drain among them.
    fn len(&self) -> usize {
        self.messages.len() + self.draining
    }

    /// Whether one more message fits under `bound`.
    fn accepts(&self, bound: QueueBound, weight: usize) -> bool {
        match bound {
            QueueBound::Records(max) => self.len() < max,
            QueueBound::Bytes(max) => self.bytes + weight <= max,
        }
    }

    /// Whether the queue is at its bound and can take nothing more.
    fn is_full(&self, bound: QueueBound) -> bool {
        !self.accepts(bound, 1)
    }

    fn push_back(&mut self, msg: SpillMessage) {
        self.bytes += msg.weight();
        self.messages.push_back(msg);
    }

    /// Hand a drain the first `count` messages, until it calls
    /// [`end_drain`](Self::end_drain).
    fn begin_drain(&mut self, count: usize) -> Vec<SpillMessage> {
        self.draining += count;
        self.messages.drain(0..count).collect()
    }

    /// Settle a drain of `count` messages that weighed `weight`, with the
    /// `undelivered` ones back at the front, in the order they left.
    fn end_drain(&mut self, count: usize, weight: usize, undelivered: Vec<SpillMessage>) {
        self.draining -= count;
        self.bytes -= weight;
        for msg in undelivered.into_iter().rev() {
            self.bytes += msg.weight();
            self.messages.push_front(msg);
        }
    }

    fn take_all(&mut self) -> VecDeque<SpillMessage> {
        self.bytes -= weight(&self.messages);
        std::mem::take(&mut self.messages)
    }
}

/// InMemoryBuffer wraps a primary sink with circuit breaker and in-memory buffering.
///
/// Uses scalo's CircuitBreaker for health tracking with half-open state support.
/// When the primary sink fails, messages are buffered in memory and automatically
/// drained when the sink recovers.
pub struct InMemoryBuffer<S: Sink> {
    /// Primary sink (hot path).
    primary: Arc<S>,
    /// In-memory spillover queue.
    spill_queue: Mutex<SpillQueue>,
    /// Held by the one drain that runs at a time, so a flush waits for the
    /// messages another has out.
    turn: tokio::sync::Mutex<()>,
    /// What the queue refuses at, from `buffer.memory_limit` and
    /// `buffer.pressure_threshold`.
    bound: QueueBound,
    /// Circuit breaker from scalo with half-open state support.
    circuit: CircuitBreaker,
    /// Where records the primary refuses for good go instead of the queue.
    rejects: Rejects,
    /// Messages queued during outage.
    queued_count: AtomicU64,
    /// Messages drained after recovery.
    drained_count: AtomicU64,
}

impl<S: Sink + Send + Sync + 'static> InMemoryBuffer<S> {
    /// Create a new tiered sink that drops what the primary refuses for good.
    pub fn new(primary: Arc<S>, config: &BufferConfig) -> Self {
        let bound = config.queue_bound();
        debug!(?bound, "In-memory buffer bound");
        Self {
            primary,
            spill_queue: Mutex::new(SpillQueue::default()),
            turn: tokio::sync::Mutex::default(),
            bound,
            // Use scalo CircuitBreaker with proper half-open state
            circuit: CircuitBreaker::new(5, Duration::from_secs(30)),
            rejects: Rejects::default(),
            queued_count: AtomicU64::new(0),
            drained_count: AtomicU64::new(0),
        }
    }

    /// Send records the primary refuses for good to `rejects`.
    #[must_use]
    pub fn with_rejects(mut self, rejects: Rejects) -> Self {
        self.rejects = rejects;
        self
    }

    /// Check if we should attempt the hot path.
    async fn should_use_hot_path(&self) -> bool {
        let state = self.circuit.state().await;
        // Allow traffic when closed or half-open (probe request)
        matches!(state, CircuitState::Closed | CircuitState::HalfOpen)
    }

    /// Queue every payload for later delivery, stopping at a full queue. The
    /// ones queued before it stay queued, so a retry duplicates them.
    fn queue_all(&self, topic: &str, payloads: &[Bytes]) -> Result<()> {
        for payload in payloads {
            if !self.queue_message(topic.to_string(), payload.clone()) {
                return Err(Error::Transport(
                    "in-memory queue full, backpressure".into(),
                ));
            }
        }
        Ok(())
    }

    /// Queue a message for later delivery. Returns false if queue is full.
    fn queue_message(&self, topic: String, payload: Bytes) -> bool {
        let msg = SpillMessage { topic, payload };
        let weight = msg.weight();
        let mut queue = self.spill_queue.lock();
        if !queue.accepts(self.bound, weight) {
            warn!(
                queue_size = queue.len(),
                queue_bytes = queue.bytes,
                bound = ?self.bound,
                "In-memory queue full, rejecting message"
            );
            // A record too big for an empty queue says nothing about room.
            queue.refusing = queue.len() > 0;
            return false;
        }
        queue.refusing = false;
        queue.push_back(msg);
        self.queued_count.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Try to drain queued messages.
    ///
    /// Returns how many left the queue, delivered or refused for good: a batch
    /// of refusals is progress, and `drain_until_idle` stops on zero.
    async fn try_drain(&self) -> usize {
        // Only drain when circuit allows traffic
        if !self.should_use_hot_path().await {
            return 0;
        }

        let messages: Vec<SpillMessage> = {
            let mut queue = self.spill_queue.lock();
            let count = queue.messages.len().min(DRAIN_BATCH);
            if count == 0 {
                return 0;
            }
            queue.begin_drain(count)
        };

        let (count, weight) = (messages.len(), weight(&messages));
        let mut drained = 0;
        let mut rejected = 0;
        let mut pending = messages.into_iter().peekable();
        let mut restore: Vec<SpillMessage> = Vec::new();

        // Neighbours bound for one topic go to the primary as a block.
        while restore.is_empty()
            && let Some(first) = pending.next()
        {
            let mut block = VecDeque::from([first]);
            while let Some(msg) = pending.next_if(|msg| msg.topic == block[0].topic) {
                block.push_back(msg);
            }

            // Records behind a rejected one are sent once it is settled.
            while restore.is_empty() && !block.is_empty() {
                let payloads: Vec<Bytes> = block.iter().map(|msg| msg.payload.clone()).collect();
                let answers = self.primary.send_each(&block[0].topic, &payloads).await;
                if answers.is_empty() {
                    restore.extend(block.drain(..));
                }
                for answer in answers {
                    let Some(msg) = block.pop_front() else {
                        break;
                    };
                    match answer {
                        Ok(()) => {
                            drained += 1;
                            self.circuit.record_success().await;
                        }
                        // It leaves once the DLQ has it. Its sender was answered
                        // when it was queued, so nobody else holds a copy.
                        Err(Error::Rejected(reason)) => {
                            match self
                                .rejects
                                .dispose(&msg.topic, &msg.payload, &reason, Keep::Start)
                                .await
                            {
                                Disposal::DeadLettered | Disposal::Dropped => rejected += 1,
                                Disposal::Refused => restore.push(msg),
                            }
                        }
                        Err(e) => {
                            self.circuit.record_failure().await;
                            debug!(error = %e, "Drain failed, re-queuing message");
                            restore.push(msg);
                        }
                    }
                }
            }
            // Whatever the block still holds follows the failure back.
            restore.extend(block);
        }

        // The failed message and everything behind it go back at the front, so a
        // mid-batch failure loses nothing.
        restore.extend(pending);
        {
            let mut queue = self.spill_queue.lock();
            queue.end_drain(count, weight, restore);
            if drained > 0 || rejected > 0 {
                queue.refusing = false;
            }
        }

        if drained > 0 || rejected > 0 {
            self.drained_count
                .fetch_add(drained as u64, Ordering::Relaxed);
            debug!(
                drained = drained,
                rejected = rejected,
                remaining = count - drained - rejected,
                "Drained queued messages"
            );
        }

        drained + rejected
    }

    /// Whether the queue can take no more: it is at its bound, or refused its
    /// last offer and has sent nothing on since.
    #[must_use]
    pub fn is_full(&self) -> bool {
        let queue = self.spill_queue.lock();
        queue.refusing || queue.is_full(self.bound)
    }

    /// Get statistics.
    pub async fn stats(&self) -> InMemoryBufferStats {
        let queue_size = self.spill_queue.lock().len();
        InMemoryBufferStats {
            circuit_state: self.circuit.state().await,
            consecutive_failures: self.circuit.consecutive_failures(),
            queue_size,
            queued_total: self.queued_count.load(Ordering::Relaxed),
            drained_total: self.drained_count.load(Ordering::Relaxed),
        }
    }

    /// Move queued records into the primary until the queue empties, a drain
    /// stops making progress, or the deadline passes.
    async fn drain_until_idle(&self) {
        let deadline = tokio::time::Instant::now() + FLUSH_DEADLINE;
        let turn = tokio::time::timeout_at(deadline, self.turn.lock()).await;
        loop {
            // Nothing left, or nothing the destination or the circuit takes.
            if turn.is_ok() && self.try_drain().await == 0 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                let remaining = self.spill_queue.lock().len();
                warn!(remaining, "Drain deadline reached, records still queued");
                break;
            }
        }
    }

    /// Drain queued records into the primary, leaving the primary's own
    /// in-flight records alone.
    ///
    /// This is what the periodic drain runs. A queued record waiting on a
    /// broker outage is not a lost record, so this path must not call
    /// [`Sink::flush`], whose timeout reports records lost on exit.
    pub async fn drain_queued(&self) {
        self.drain_until_idle().await;
    }

    /// Take every queued record out of the buffer, oldest first, as
    /// `(topic, payload)`, for a caller that delivers or dead-letters them
    /// itself.
    pub(crate) fn take_queued(&self) -> Vec<(String, Bytes)> {
        let queued = self.spill_queue.lock().take_all();
        queued
            .into_iter()
            .map(|msg| (msg.topic, msg.payload))
            .collect()
    }
}

/// Statistics for the tiered sink.
#[derive(Debug, Clone)]
pub struct InMemoryBufferStats {
    /// Current circuit breaker state.
    pub circuit_state: CircuitState,
    /// Consecutive failures.
    pub consecutive_failures: u32,
    /// Current queue size.
    pub queue_size: usize,
    /// Total messages queued during outages.
    pub queued_total: u64,
    /// Total messages drained after recovery.
    pub drained_total: u64,
}

impl InMemoryBufferStats {
    /// Check if circuit is open.
    #[must_use]
    pub fn circuit_open(&self) -> bool {
        self.circuit_state == CircuitState::Open
    }
}

#[async_trait]
impl<S: Sink + Send + Sync + 'static> Sink for InMemoryBuffer<S> {
    /// Send a message, queuing on failure.
    async fn send(&self, topic: &str, payload: Bytes) -> Result<()> {
        self.offer(topic, payload, Keep::Start).await.map(drop)
    }

    async fn offer(&self, topic: &str, payload: Bytes, keep: Keep) -> Result<Sent> {
        // Fast path: if circuit is open, queue immediately
        if !self.should_use_hot_path().await {
            return self
                .queue_all(topic, std::slice::from_ref(&payload))
                .map(|()| Sent::Taken);
        }

        // Try primary sink
        match self.primary.send(topic, payload.clone()).await {
            Ok(()) => {
                self.circuit.record_success().await;
                Ok(Sent::Taken)
            }
            // Queued, a record refused for good would hold up every record behind it.
            Err(Error::Rejected(reason)) => self
                .rejects
                .dispose(topic, &payload, &reason, keep)
                .await
                .answer(reason),
            Err(e) => {
                self.circuit.record_failure().await;
                debug!(error = %e, topic = topic, "Primary send failed, queuing");
                self.queue_all(topic, std::slice::from_ref(&payload))
                    .map(|()| Sent::Taken)
            }
        }
    }

    /// Send the payloads to the primary together, queuing them all on a
    /// failure.
    async fn send_batch(&self, topic: &str, payloads: &[Bytes]) -> Result<()> {
        if !self.should_use_hot_path().await {
            return self.queue_all(topic, payloads);
        }
        match self.primary.send_batch(topic, payloads).await {
            Ok(()) => {
                self.circuit.record_success().await;
                Ok(())
            }
            // The destination is up and refuses some of them, so each gets its
            // own answer and the rest still go.
            Err(Error::Rejected(_)) => {
                for payload in payloads {
                    match self.offer(topic, payload.clone(), Keep::Start).await {
                        // `Rejects` has settled and counted it.
                        Ok(_) | Err(Error::Rejected(_)) => {}
                        Err(e) => return Err(e),
                    }
                }
                Ok(())
            }
            Err(e) => {
                self.circuit.record_failure().await;
                debug!(error = %e, records = payloads.len(), "Primary batch send failed, queuing");
                self.queue_all(topic, payloads)
            }
        }
    }

    /// Why the primary refuses `payload` for good.
    fn refuses(&self, payload: &Bytes) -> Option<String> {
        self.primary.refuses(payload)
    }

    /// Drain queued messages into the primary, then flush the primary, so the
    /// records drained last are flushed too.
    ///
    /// # Errors
    ///
    /// [`Error::Buffer`] naming the records still queued once the drain
    /// stops, which were answered at enqueue and are lost when the process
    /// exits: the circuit was open or the primary still refused them. Else
    /// the primary's own flush failure.
    async fn flush(&self) -> Result<()> {
        // try_drain moves at most DRAIN_BATCH per call, so one call leaves the
        // rest of the queue behind.
        self.drain_until_idle().await;

        let flushed = self.primary.flush().await;

        let remaining = self.spill_queue.lock().len();
        if remaining > 0 {
            return Err(Error::Buffer(format!(
                "{remaining} queued records were not delivered"
            )));
        }
        flushed
    }

    /// Healthy while the primary is up and the queue can still take a record.
    ///
    /// A primary whose broker refuses every record can still take them into
    /// its own queue, so the spill queue stays empty: counting its room as
    /// health would keep answering success for records nothing will deliver.
    fn is_healthy(&self) -> bool {
        self.primary.is_healthy() && !self.spill_queue.lock().is_full(self.bound)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scalo::transport::{SendResult, TransportError};
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    /// Test sink that can be configured to fail.
    struct TestSink {
        fail_count: AtomicUsize,
        success_after: usize,
        #[allow(dead_code)]
        sent: Mutex<Vec<(String, Bytes)>>,
    }

    impl TestSink {
        fn new(success_after: usize) -> Self {
            Self {
                fail_count: AtomicUsize::new(0),
                success_after,
                sent: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Sink for TestSink {
        async fn send(&self, topic: &str, payload: Bytes) -> Result<()> {
            let count = self.fail_count.fetch_add(1, Ordering::Relaxed);
            if count < self.success_after {
                return Err(Error::Transport("test failure".into()));
            }
            self.sent.lock().push((topic.to_string(), payload));
            Ok(())
        }

        async fn flush(&self) -> Result<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            true
        }
    }

    fn test_config() -> BufferConfig {
        BufferConfig {
            memory_limit: 0,
            pressure_threshold: 0.8,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_tiered_sink_success() {
        let primary = TestSink::new(0); // Always succeed
        let tiered = InMemoryBuffer::new(Arc::new(primary), &test_config());

        let result = tiered.send("test", Bytes::from("data")).await;
        assert!(result.is_ok());

        let stats = tiered.stats().await;
        assert_eq!(stats.queued_total, 0);
    }

    #[tokio::test]
    async fn test_tiered_sink_failure_queues() {
        let primary = TestSink::new(100); // Always fail
        let tiered = InMemoryBuffer::new(Arc::new(primary), &test_config());

        let result = tiered.send("test", Bytes::from("data")).await;
        assert!(result.is_ok()); // Should return Ok (queued)

        let stats = tiered.stats().await;
        assert_eq!(stats.queued_total, 1);
        assert_eq!(stats.queue_size, 1);
    }

    /// Taking the queue hands back every record in the order it was queued,
    /// and leaves nothing behind for the drain.
    #[tokio::test]
    async fn taking_the_queue_hands_back_every_record_in_order() {
        let buffer = InMemoryBuffer::new(Arc::new(TestSink::new(usize::MAX)), &test_config());
        for id in 0..3 {
            buffer
                .send("t", Bytes::from(format!("{id}")))
                .await
                .unwrap();
        }

        let taken = buffer.take_queued();

        let payloads: Vec<&[u8]> = taken.iter().map(|(_, p)| p.as_ref()).collect();
        assert_eq!(payloads, [b"0", b"1", b"2"]);
        assert!(taken.iter().all(|(topic, _)| topic == "t"));
        assert_eq!(buffer.stats().await.queue_size, 0);
        assert_eq!(buffer.take_queued(), Vec::<(String, Bytes)>::new());
    }

    #[tokio::test]
    async fn test_tiered_sink_circuit_breaker() {
        let primary = TestSink::new(100); // Always fail
        let config = test_config();
        let tiered = InMemoryBuffer::new(Arc::new(primary), &config);

        // Send enough to trip circuit breaker (threshold is 5)
        for _ in 0..6 {
            let _ = tiered.send("test", Bytes::from("data")).await;
        }

        let stats = tiered.stats().await;
        assert!(stats.circuit_open());
        assert!(stats.consecutive_failures >= 5);
    }

    /// Fill a buffer whose primary always fails, and return how many records it
    /// took before it refused.
    async fn fill_until_refused(config: &BufferConfig, limit: usize) -> usize {
        let buffer = InMemoryBuffer::new(Arc::new(TestSink::new(usize::MAX)), config);
        for held in 0..limit {
            if buffer.send("t", Bytes::from("123456789")).await.is_err() {
                return held;
            }
        }
        limit
    }

    /// An auto-detected memory limit gives no byte figure, so the queue counts
    /// records -- 1000 of them.
    #[tokio::test]
    async fn default_config_holds_a_thousand_records() {
        let held = fill_until_refused(&BufferConfig::default(), 1_200).await;
        assert_eq!(held, 1_000, "default queue took {held} records");
    }

    /// A configured memory limit bounds the queue in bytes, and the share of it
    /// the queue may take comes from `pressure_threshold`.
    #[tokio::test]
    async fn a_configured_memory_limit_bounds_the_queue_in_bytes() {
        let config = BufferConfig {
            // 10 bytes per record: the "t" topic plus a 9-byte payload.
            memory_limit: 100,
            pressure_threshold: 0.5,
            ..Default::default()
        };
        let held = fill_until_refused(&config, 100).await;
        assert_eq!(held, 5, "a 50-byte budget took {held} records");

        // Refusing a record no queue could hold leaves an empty one not full.
        let down = InMemoryBuffer::new(Arc::new(TestSink::new(usize::MAX)), &config);
        assert!(down.send("t", Bytes::from(vec![b'x'; 200])).await.is_err());
        assert!(!down.is_full(), "an oversized record filled an empty queue");
    }

    #[tokio::test]
    async fn a_higher_pressure_threshold_holds_more() {
        let config = BufferConfig {
            memory_limit: 100,
            pressure_threshold: 1.0,
            ..Default::default()
        };
        let held = fill_until_refused(&config, 100).await;
        assert_eq!(held, 10, "a 100-byte budget took {held} records");
    }

    /// Sink that accepts a set number of messages, then fails for good.
    struct CapSink {
        remaining: AtomicUsize,
    }

    #[async_trait]
    impl Sink for CapSink {
        async fn send(&self, _topic: &str, _payload: Bytes) -> Result<()> {
            if self
                .remaining
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_err()
            {
                return Err(Error::Transport("cap reached".into()));
            }
            Ok(())
        }

        async fn flush(&self) -> Result<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            true
        }
    }

    /// A mid-batch drain failure returns the rest of the batch to the queue
    /// rather than dropping it.
    #[tokio::test]
    async fn a_failed_drain_keeps_the_records_behind_it() {
        let buffer = InMemoryBuffer::new(
            Arc::new(CapSink {
                remaining: AtomicUsize::new(0),
            }),
            &test_config(),
        );

        // Four sends fail and queue -- one short of tripping the circuit.
        for _ in 0..4 {
            let _ = buffer.send("t", Bytes::from("data")).await;
        }
        assert_eq!(buffer.stats().await.queue_size, 4);

        // The primary takes one more, then fails for the rest of the batch.
        buffer.primary.remaining.store(1, Ordering::Relaxed);
        assert_eq!(buffer.try_drain().await, 1);
        assert_eq!(
            buffer.stats().await.queue_size,
            3,
            "the records behind the failure were dropped"
        );
    }

    /// Sink that refuses until `accept` is set, counts its flushes, and counts
    /// the records it took since the last flush.
    struct FlakySink {
        accept: AtomicBool,
        flushes: AtomicUsize,
        taken_since_flush: AtomicUsize,
    }

    #[async_trait]
    impl Sink for FlakySink {
        async fn send(&self, _topic: &str, _payload: Bytes) -> Result<()> {
            if self.accept.load(Ordering::Relaxed) {
                self.taken_since_flush.fetch_add(1, Ordering::Relaxed);
                Ok(())
            } else {
                Err(Error::Transport("refusing".into()))
            }
        }

        async fn flush(&self) -> Result<()> {
            self.flushes.fetch_add(1, Ordering::Relaxed);
            self.taken_since_flush.store(0, Ordering::Relaxed);
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            true
        }
    }

    /// Queue more than one drain batch, with the circuit opened by the failures
    /// that queued them.
    async fn buffer_with_a_full_queue(queued: usize) -> InMemoryBuffer<FlakySink> {
        let buffer = InMemoryBuffer::new(
            Arc::new(FlakySink {
                accept: AtomicBool::new(false),
                flushes: AtomicUsize::new(0),
                taken_since_flush: AtomicUsize::new(0),
            }),
            &test_config(),
        );

        for _ in 0..queued {
            let _ = buffer.send("t", Bytes::from("data")).await;
        }
        assert_eq!(buffer.stats().await.queue_size, queued);

        // Let the primary take them, and close the circuit those failures opened.
        buffer.primary.accept.store(true, Ordering::Relaxed);
        buffer.circuit.reset().await;
        buffer
    }

    /// `flush` empties the queue rather than stopping after `DRAIN_BATCH`.
    #[tokio::test]
    async fn flush_drains_past_a_single_batch() {
        let queued = DRAIN_BATCH * 2 + 7;
        let buffer = buffer_with_a_full_queue(queued).await;

        buffer.flush().await.unwrap();

        assert_eq!(
            buffer.stats().await.queue_size,
            0,
            "flush stopped short of the whole queue"
        );
        assert_eq!(buffer.stats().await.drained_total, queued as u64);
    }

    /// The periodic drain moves the queue without flushing the primary, whose
    /// timeout reports records lost on exit.
    #[tokio::test]
    async fn the_periodic_drain_does_not_flush_the_primary() {
        let buffer = buffer_with_a_full_queue(DRAIN_BATCH + 1).await;

        buffer.drain_queued().await;

        assert_eq!(buffer.stats().await.queue_size, 0);
        assert_eq!(
            buffer.primary.flushes.load(Ordering::Relaxed),
            0,
            "the periodic drain flushed the primary"
        );

        buffer.flush().await.unwrap();
        assert_eq!(buffer.primary.flushes.load(Ordering::Relaxed), 1);
    }

    /// The shutdown flush drains the queue into the primary first, then
    /// flushes the primary, so the records drained last are flushed too.
    #[tokio::test]
    async fn the_flush_follows_the_drain() {
        let buffer = buffer_with_a_full_queue(DRAIN_BATCH + 1).await;

        buffer.flush().await.unwrap();

        assert_eq!(buffer.stats().await.queue_size, 0);
        assert_eq!(buffer.primary.flushes.load(Ordering::Relaxed), 1);
        assert_eq!(
            buffer.primary.taken_since_flush.load(Ordering::Relaxed),
            0,
            "records reached the primary after its flush, so nothing flushed them"
        );
    }

    /// A primary that is down makes the buffer unhealthy with room left in
    /// the queue, so admission stops answering success for records nothing
    /// will deliver.
    #[tokio::test]
    async fn a_down_primary_is_unhealthy_however_much_room_the_queue_has() {
        let buffer = InMemoryBuffer::new(Arc::new(RefusingSink::down()), &test_config());
        assert_eq!(buffer.stats().await.queue_size, 0);
        assert!(!buffer.is_healthy());

        buffer.primary.up.store(true, Ordering::Relaxed);
        assert!(buffer.is_healthy());
    }

    /// A batch the primary fails goes into the queue whole, and a full queue
    /// refuses the batch.
    #[tokio::test]
    async fn a_failed_batch_is_queued_whole() {
        let buffer = InMemoryBuffer::new(Arc::new(RefusingSink::down()), &test_config());
        let batch = [Bytes::from_static(b"one"), Bytes::from_static(b"two")];

        buffer.send_batch("t", &batch).await.unwrap();

        assert_eq!(buffer.stats().await.queue_size, 2);

        let full = InMemoryBuffer::new(
            Arc::new(RefusingSink::down()),
            // Room for one 4-byte record ("t" plus a 3-byte payload), not two.
            &BufferConfig {
                memory_limit: 5,
                pressure_threshold: 1.0,
                ..Default::default()
            },
        );
        assert!(full.send_batch("t", &batch).await.is_err());
    }

    /// A batch refused for good costs the refused records alone, however often
    /// it comes: the destination is up, so the breaker stays shut.
    #[tokio::test]
    async fn a_refused_batch_is_settled_a_record_at_a_time() {
        let sink = RefusingSink::down();
        sink.up.store(true, Ordering::Relaxed);
        let buffer = InMemoryBuffer::new(Arc::new(sink), &test_config());
        let batch = [Bytes::from_static(b"bad"), Bytes::from_static(b"good")];

        for _ in 0..10 {
            buffer.send_batch("t", &batch).await.unwrap();
        }

        let stats = buffer.stats().await;
        assert_eq!((stats.queued_total, stats.circuit_open()), (0, false));
        assert_eq!(*buffer.primary.taken.lock(), vec![batch[1].clone(); 10]);
    }

    /// Sink that is down until `up` is set, then refuses a `bad` payload for
    /// good, fails `flaky` once as a transient error, answers `fatal` with a
    /// scalo `Fatal` through the gRPC sink's own mapping until it is cleared,
    /// and takes the rest.
    struct RefusingSink {
        up: AtomicBool,
        flaky: Mutex<Option<Bytes>>,
        fatal: Mutex<Option<Bytes>>,
        taken: Mutex<Vec<Bytes>>,
    }

    impl RefusingSink {
        fn down() -> Self {
            Self {
                up: AtomicBool::new(false),
                flaky: Mutex::new(None),
                fatal: Mutex::new(None),
                taken: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Sink for RefusingSink {
        async fn send(&self, _topic: &str, payload: Bytes) -> Result<()> {
            if !self.up.load(Ordering::Relaxed) {
                return Err(Error::Transport("destination down".into()));
            }
            if payload.as_ref() == b"bad" {
                return Err(Error::Rejected("destination refused the record".into()));
            }
            if self.fatal.lock().as_ref() == Some(&payload) {
                return crate::sink::grpc::push_outcome(SendResult::Fatal(TransportError::Send(
                    "destination refused the record".into(),
                )));
            }
            let mut flaky = self.flaky.lock();
            if flaky.as_ref() == Some(&payload) {
                *flaky = None;
                return Err(Error::Transport("transient failure".into()));
            }
            drop(flaky);
            self.taken.lock().push(payload);
            Ok(())
        }

        async fn flush(&self) -> Result<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            self.up.load(Ordering::Relaxed)
        }
    }

    /// Queue `payloads` against a destination that is down, then bring it up
    /// and close the circuit the outage opened.
    async fn queued_behind_an_outage(payloads: &[&'static str]) -> InMemoryBuffer<RefusingSink> {
        let buffer = InMemoryBuffer::new(Arc::new(RefusingSink::down()), &test_config());
        for payload in payloads {
            buffer
                .send("t", Bytes::from_static(payload.as_bytes()))
                .await
                .unwrap();
        }
        assert_eq!(buffer.stats().await.queue_size, payloads.len());
        buffer.primary.up.store(true, Ordering::Relaxed);
        buffer.circuit.reset().await;
        buffer
    }

    /// Fails every send but those a permit lets through, which it holds until
    /// then.
    struct Gated {
        answering: AtomicBool,
        gate: tokio::sync::Semaphore,
    }

    #[async_trait]
    impl Sink for Gated {
        async fn send(&self, _topic: &str, payload: Bytes) -> Result<()> {
            if self.answering.load(Ordering::Relaxed) {
                self.gate.acquire().await.unwrap().forget();
                if payload.as_ref() == b"lost" {
                    return Err(Error::Transport("destination down".into()));
                }
                return Ok(());
            }
            Err(Error::Transport("destination down".into()))
        }

        async fn flush(&self) -> Result<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            true
        }
    }

    /// Records out on a drain can all come back, so they count against the
    /// queue's bound, and a flush waits for the drain that has them.
    #[tokio::test]
    async fn records_out_on_a_drain_are_still_the_queues() {
        // Three records of a 1-byte topic and 4 bytes.
        let config = BufferConfig {
            memory_limit: 15,
            pressure_threshold: 1.0,
            ..Default::default()
        };
        for first in ["kept", "lost"] {
            let gated = Gated {
                answering: AtomicBool::new(false),
                gate: tokio::sync::Semaphore::new(0),
            };
            let buffer = Arc::new(InMemoryBuffer::new(Arc::new(gated), &config));
            for payload in [first, "more", "last"] {
                let payload = Bytes::from_static(payload.as_bytes());
                buffer.send("t", payload).await.unwrap();
            }
            buffer.primary.answering.store(true, Ordering::Relaxed);
            let draining = Arc::clone(&buffer);
            let drain = tokio::spawn(async move { draining.drain_queued().await });
            while buffer.spill_queue.lock().draining == 0 {
                tokio::task::yield_now().await;
            }
            assert!(buffer.is_full(), "{first}");
            assert!(!buffer.queue_message("t".into(), Bytes::from_static(b"over")));
            assert_eq!(buffer.stats().await.queue_size, 3, "{first}");

            let flushing = Arc::clone(&buffer);
            let flush = tokio::spawn(async move { flushing.flush().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!flush.is_finished(), "{first}: called the queue empty");
            buffer.primary.gate.add_permits(100);
            drain.await.unwrap();
            let flushed = flush.await.unwrap();
            assert_eq!(flushed.is_ok(), first == "kept", "{first}");
            let queue = buffer.spill_queue.lock();
            let left = if first == "kept" { 0 } else { 3 };
            assert_eq!((queue.len(), queue.bytes), (left, left * 5), "{first}");
        }
    }

    /// A whole drain batch of refusals is still progress, so the flush carries
    /// on to the records behind it.
    #[tokio::test]
    async fn a_batch_of_rejected_records_does_not_stop_the_flush() {
        let mut payloads = vec!["bad"; DRAIN_BATCH];
        payloads.push("good");
        let buffer = queued_behind_an_outage(&payloads).await;

        buffer.flush().await.unwrap();

        assert_eq!(
            buffer.stats().await.queue_size,
            0,
            "the flush stopped at a batch of refused records"
        );
        assert_eq!(*buffer.primary.taken.lock(), [Bytes::from_static(b"good")]);
    }

    /// A record the destination refuses for good leaves the queue, so the
    /// records behind it still drain, in order.
    #[tokio::test]
    async fn a_rejected_record_does_not_hold_up_the_records_behind_it() {
        let buffer = queued_behind_an_outage(&["bad", "good-1", "good-2"]).await;

        assert_eq!(buffer.try_drain().await, 3);
        assert_eq!(
            buffer.stats().await.queue_size,
            0,
            "the rejected record is still at the head of the queue"
        );
        assert_eq!(
            *buffer.primary.taken.lock(),
            [Bytes::from_static(b"good-1"), Bytes::from_static(b"good-2")]
        );
        assert_eq!(buffer.stats().await.drained_total, 2);
    }

    /// A scalo `Fatal` cannot say whether the destination refuses this record
    /// or every record, so the record stays queued, in order, until the
    /// destination takes it: a refusing destination backpressures, never drops.
    #[tokio::test]
    async fn a_destination_refusal_stays_queued_in_order() {
        let buffer = queued_behind_an_outage(&["one", "two", "three"]).await;
        *buffer.primary.fatal.lock() = Some(Bytes::from_static(b"one"));

        assert_eq!(buffer.try_drain().await, 0);
        buffer.drain_queued().await;
        assert_eq!(
            buffer.stats().await.queue_size,
            3,
            "a record refused with Fatal left the queue"
        );
        assert!(buffer.primary.taken.lock().is_empty());

        *buffer.primary.fatal.lock() = None;
        assert_eq!(buffer.try_drain().await, 3);
        assert_eq!(
            *buffer.primary.taken.lock(),
            [
                Bytes::from_static(b"one"),
                Bytes::from_static(b"two"),
                Bytes::from_static(b"three"),
            ]
        );
    }

    /// A transient failure mid-drain keeps the failed record and everything
    /// behind it, and they go out in their original order on the next drain.
    #[tokio::test]
    async fn a_transient_failure_keeps_drain_order() {
        let buffer = queued_behind_an_outage(&["one", "two", "three"]).await;
        *buffer.primary.flaky.lock() = Some(Bytes::from_static(b"two"));

        assert_eq!(buffer.try_drain().await, 1);
        assert_eq!(buffer.stats().await.queue_size, 2);
        assert_eq!(buffer.try_drain().await, 2);
        assert_eq!(
            *buffer.primary.taken.lock(),
            [
                Bytes::from_static(b"one"),
                Bytes::from_static(b"two"),
                Bytes::from_static(b"three"),
            ]
        );
    }

    /// A queued record refused for good that the DLQ does not take stays at
    /// the front, and leaves once the DLQ holds it.
    #[tokio::test]
    async fn a_dlq_refusal_keeps_the_record_queued_until_the_dlq_takes_it() {
        let dir = tempfile::tempdir().unwrap();
        let buffer = queued_behind_an_outage(&["bad", "good"])
            .await
            .with_rejects(Rejects::new(
                Some(crate::buffer::rejects::test_dlq::refusing_dlq(dir.path())),
                None,
            ));

        assert_eq!(buffer.try_drain().await, 0);
        assert_eq!(
            buffer.stats().await.queue_size,
            2,
            "the record the DLQ did not take left the queue"
        );
        assert!(
            buffer.primary.taken.lock().is_empty(),
            "drained out of order"
        );

        std::fs::remove_file(dir.path().join("receiver")).unwrap();
        std::fs::create_dir(dir.path().join("receiver")).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while buffer.stats().await.queue_size > 0 && tokio::time::Instant::now() < deadline {
            buffer.drain_queued().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(buffer.stats().await.queue_size, 0);
        assert_eq!(*buffer.primary.taken.lock(), [Bytes::from_static(b"good")]);
    }

    /// A record refused on the direct path never enters the queue.
    #[tokio::test]
    async fn a_record_rejected_on_the_direct_path_is_not_queued() {
        let buffer = InMemoryBuffer::new(Arc::new(RefusingSink::down()), &test_config());
        buffer.primary.up.store(true, Ordering::Relaxed);

        let answer = buffer.send("t", Bytes::from_static(b"bad")).await;

        assert!(matches!(answer, Err(Error::Rejected(_))), "{answer:?}");
        assert_eq!(buffer.stats().await.queue_size, 0);
        assert!(buffer.primary.taken.lock().is_empty());
    }

    #[tokio::test]
    async fn test_tiered_sink_drain() {
        let primary = TestSink::new(3); // Fail first 3, then succeed
        let tiered = InMemoryBuffer::new(Arc::new(primary), &test_config());

        // First 3 will fail and queue
        for _ in 0..3 {
            let _ = tiered.send("test", Bytes::from("data")).await;
        }

        let stats = tiered.stats().await;
        assert_eq!(stats.queue_size, 3);

        // Now try to drain - should succeed
        let drained = tiered.try_drain().await;
        assert!(drained > 0);
    }

    /// Records each block it is handed and fails from the record `bad` on.
    #[derive(Default)]
    struct BlockSink {
        blocks: Mutex<Vec<(String, Vec<Bytes>)>>,
    }

    #[async_trait]
    impl Sink for BlockSink {
        async fn send(&self, _topic: &str, _payload: Bytes) -> Result<()> {
            Err(Error::Transport("the drain sends blocks".into()))
        }

        async fn send_each(&self, topic: &str, payloads: &[Bytes]) -> Vec<Result<()>> {
            self.blocks
                .lock()
                .push((topic.to_string(), payloads.to_vec()));
            let mut answers = Vec::new();
            for payload in payloads {
                if payload.as_ref() == b"bad" {
                    answers.push(Err(Error::Transport("down".into())));
                    break;
                }
                answers.push(Ok(()));
            }
            answers
        }

        async fn flush(&self) -> Result<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            true
        }
    }

    /// The drain hands neighbours of one topic over together, and keeps what
    /// follows the first failure, in order.
    #[tokio::test]
    async fn the_drain_sends_each_topic_run_as_a_block() {
        let sink = Arc::new(BlockSink::default());
        let buffer = InMemoryBuffer::new(Arc::clone(&sink), &test_config());
        for (topic, payload) in [("a", "1"), ("a", "2"), ("b", "3"), ("b", "bad"), ("b", "5")] {
            assert!(buffer.queue_message(topic.to_string(), Bytes::from(payload)));
        }

        assert_eq!(buffer.try_drain().await, 3);

        let sizes: Vec<(String, usize)> = sink
            .blocks
            .lock()
            .iter()
            .map(|(topic, block)| (topic.clone(), block.len()))
            .collect();
        assert_eq!(sizes, [("a".to_string(), 2), ("b".to_string(), 3)]);
        let kept: Vec<Bytes> = buffer.take_queued().into_iter().map(|(_, p)| p).collect();
        assert_eq!(kept, ["bad", "5"]);
    }

    #[tokio::test]
    async fn test_stats() {
        let primary = TestSink::new(0);
        let tiered = InMemoryBuffer::new(Arc::new(primary), &test_config());

        let stats = tiered.stats().await;
        assert!(!stats.circuit_open());
        assert_eq!(stats.consecutive_failures, 0);
        assert_eq!(stats.queue_size, 0);
        assert_eq!(stats.queued_total, 0);
        assert_eq!(stats.drained_total, 0);
    }
}
