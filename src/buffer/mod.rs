// Project:   dfe-receiver
// File:      src/buffer/mod.rs
// Purpose:   Memory buffer and disk spillover
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The buffer in front of each destination: an in-memory queue, or a disk
//! spool with `buffer.spillover`, holding records while the destination is
//! failing.

pub mod adapter;
pub mod rejects;
pub mod tiered;

pub use rejects::{Disposal, Keep, Rejects};
pub use scalo::tiered_sink::CircuitState;
pub use tiered::{InMemoryBuffer, InMemoryBufferStats};

use std::sync::Arc;

use scalo::tiered_sink::TieredSinkError;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::error::Error;
use crate::sink::{Sent, Sink as ReceiverSink};

/// Backend for message delivery -- in-memory only or with disk spillover.
pub enum SinkBackend<S: ReceiverSink + 'static> {
    /// In-memory buffer with circuit breaker (default, no disk).
    InMemory(Box<InMemoryBuffer<S>>),
    /// scalo TieredSink with disk spool (opt-in via spillover config).
    Tiered(Box<scalo::tiered_sink::TieredSink<adapter::ScaloSinkAdapter<S>>>),
}

#[async_trait]
impl<S: ReceiverSink + 'static> ReceiverSink for SinkBackend<S> {
    async fn send(&self, topic: &str, payload: Bytes) -> crate::error::Result<()> {
        self.offer(topic, payload, Keep::Start).await.map(drop)
    }

    async fn offer(&self, topic: &str, payload: Bytes, keep: Keep) -> crate::error::Result<Sent> {
        match self {
            SinkBackend::InMemory(buf) => buf.offer(topic, payload, keep).await,
            SinkBackend::Tiered(tiered) => {
                // Record-native spill: carry the topic as the routing key so the
                // TieredSink spills the whole Record (key + payload) and replays
                // it to the right topic on drain -- no bespoke byte framing.
                let record = scalo::transport::Record {
                    payload,
                    key: Some(Arc::from(topic)),
                    headers: Vec::new(),
                    metadata: scalo::transport::RecordMeta {
                        timestamp_ms: None,
                        // Every record the receiver forwards is JSON.
                        format: scalo::transport::PayloadFormat::Json,
                    },
                };
                // Every sender of this path is answered once its record is queued.
                let (sent, refused) =
                    adapter::answered_at_enqueue(keep, tiered.send(&record)).await;
                if let Err(e) = sent {
                    // A record too big for an empty spool says nothing about room.
                    if matches!(e, TieredSinkError::SpoolFull(_)) && tiered.spool_len().await > 0 {
                        tiered.inner().mark_full();
                    }
                    return Err(Error::Transport(e.to_string()));
                }
                match refused {
                    Some((disposal, reason)) => disposal.answer(reason),
                    None => Ok(Sent::Taken),
                }
            }
        }
    }

    async fn send_batch(&self, topic: &str, payloads: &[Bytes]) -> crate::error::Result<()> {
        match self {
            SinkBackend::InMemory(buf) => buf.send_batch(topic, payloads).await,
            // TieredSink decides hot path or spool per record.
            SinkBackend::Tiered(_) => {
                for payload in payloads {
                    match self.send(topic, payload.clone()).await {
                        // `Rejects` has settled and counted it, so the rest still go.
                        Ok(()) | Err(Error::Rejected(_)) => {}
                        Err(e) => return Err(e),
                    }
                }
                Ok(())
            }
        }
    }

    fn refuses(&self, payload: &Bytes) -> Option<String> {
        match self {
            SinkBackend::InMemory(buf) => buf.refuses(payload),
            SinkBackend::Tiered(tiered) => tiered.inner().inner().refuses(payload),
        }
    }

    /// Flush the buffer into the primary, then the primary. The spool keeps
    /// what it holds for the next start.
    async fn flush(&self) -> crate::error::Result<()> {
        match self {
            SinkBackend::InMemory(buf) => buf.flush().await,
            SinkBackend::Tiered(tiered) => tiered.inner().inner().flush().await,
        }
    }

    fn is_healthy(&self) -> bool {
        match self {
            SinkBackend::InMemory(buf) => buf.is_healthy(),
            SinkBackend::Tiered(tiered) => {
                // Healthy if disk is available (sync check -- cannot call async from sync)
                tiered.is_disk_available()
            }
        }
    }
}

impl<S: ReceiverSink + 'static> SinkBackend<S> {
    /// Get stats from the active backend.
    pub async fn stats(&self) -> InMemoryBufferStats {
        match self {
            SinkBackend::InMemory(buf) => buf.stats().await,
            SinkBackend::Tiered(tiered) => {
                // Map scalo stats into InMemoryBufferStats for compatibility
                let circuit_state = tiered.circuit_state().await;
                let queue_size = tiered.spool_len().await;
                let queued_total = tiered.cold_path_count();
                InMemoryBufferStats {
                    circuit_state,
                    consecutive_failures: 0, // scalo doesn't expose this directly
                    queue_size,
                    queued_total,
                    // scalo counts no drain, so it is what this process spooled and no longer holds.
                    drained_total: queued_total.saturating_sub(queue_size as u64),
                }
            }
        }
    }

    /// Whether the buffer or spool can take no more records. A disk past its
    /// usage limit counts only while the spool is in use, because a record the
    /// destination takes never touches the disk.
    #[must_use]
    pub fn is_full(&self) -> bool {
        match self {
            SinkBackend::InMemory(buf) => buf.is_full(),
            SinkBackend::Tiered(tiered) => {
                let spooling = tiered.spool_state().entries > 0;
                (spooling && !tiered.is_disk_available()) || tiered.inner().is_full()
            }
        }
    }

    /// Start background drain task, returning it where one was spawned.
    ///
    /// For InMemory: spawns the existing drain loop from `InMemoryBuffer`, which
    /// flushes the buffer once `shutdown` is cancelled and then ends.
    /// For Tiered: scalo manages its own drain task internally - this is a no-op.
    pub fn start_drain_task(
        self: Arc<Self>,
        shutdown: CancellationToken,
    ) -> Option<JoinHandle<()>> {
        match self.as_ref() {
            SinkBackend::InMemory(_) => {
                // InMemoryBuffer needs its own drain loop: the tick moves the
                // queue, and only shutdown flushes the primary as well.
                let backend = Arc::clone(&self);
                Some(tokio::spawn(async move {
                    let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
                    loop {
                        tokio::select! {
                            _ = shutdown.cancelled() => {
                                info!("Drain task stopping");
                                if let SinkBackend::InMemory(buf) = backend.as_ref() {
                                    let _ = buf.flush().await;
                                }
                                break;
                            }
                            _ = interval.tick() => {
                                if let SinkBackend::InMemory(buf) = backend.as_ref() {
                                    buf.drain_queued().await;
                                }
                            }
                        }
                    }
                }))
            }
            // scalo TieredSink starts its own drain task in TieredSink::new()
            SinkBackend::Tiered(_) => None,
        }
    }
}

pub use scalo::memory::{MemoryGuard, MemoryGuardConfig, MemoryPressure};

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    /// Counts the flushes that reach it.
    #[derive(Default)]
    struct Flushes(AtomicUsize);

    #[async_trait]
    impl ReceiverSink for Flushes {
        async fn send(&self, _topic: &str, _payload: Bytes) -> crate::error::Result<()> {
            Ok(())
        }

        async fn flush(&self) -> crate::error::Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            true
        }
    }

    /// Refuses every record for good.
    struct Refuses;

    #[async_trait]
    impl ReceiverSink for Refuses {
        async fn send(&self, _topic: &str, _payload: Bytes) -> crate::error::Result<()> {
            Err(Error::Rejected("too large".into()))
        }

        async fn flush(&self) -> crate::error::Result<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            true
        }
    }

    /// A spool's hot path answers a refused record as the in-memory buffer does,
    /// and a batch with one in it still goes through.
    #[tokio::test]
    async fn a_spilling_backend_answers_a_refused_record_as_refused() {
        let dir = tempfile::tempdir().expect("dirs");
        let dlq = Rejects::new(
            Some(rejects::test_dlq::file_dlq(&dir.path().join("dlq"))),
            None,
        );
        let record = Bytes::from_static(b"{}");

        for (spool, rejects, dead_lettered) in
            [("dropped", Rejects::default(), false), ("kept", dlq, true)]
        {
            let tiered = scalo::tiered_sink::TieredSink::new(
                adapter::ScaloSinkAdapter::new(Arc::new(Refuses), rejects),
                scalo::tiered_sink::TieredSinkConfig::new(dir.path().join(spool)),
            )
            .await
            .expect("tiered sink");
            let backend = SinkBackend::Tiered(Box::new(tiered));

            let offered = backend.offer("events", record.clone(), Keep::Start).await;

            if dead_lettered {
                assert!(matches!(offered, Ok(Sent::DeadLettered)), "{offered:?}");
            } else {
                assert!(matches!(offered, Err(Error::Rejected(_))), "{offered:?}");
            }
            backend
                .send_batch("events", &[record.clone(), record.clone()])
                .await
                .expect("a refused record does not fail the batch");
            if let SinkBackend::Tiered(tiered) = backend {
                (*tiered).shutdown().await;
            }
        }
    }

    /// A record its sender still holds is refused where the DLQ can't keep all of
    /// it, by either backend, and cut where nobody else has it.
    #[tokio::test]
    async fn a_record_the_dlq_would_cut_is_refused_to_a_waiting_sender() {
        let dir = tempfile::tempdir().expect("dirs");
        let config = crate::config::DlqConfig {
            mode: "file_only".into(),
            file_path: dir.path().join("dlq").display().to_string(),
            file_max_bytes: 4 << 20,
            kafka_enabled: false,
            ..crate::config::DlqConfig::default()
        }
        .to_scalo_config(&crate::config::WecConfig::default());
        let record = Bytes::from(vec![b'x'; config.max_payload_bytes.unwrap() + 1]);
        let dlq = scalo::dlq::Dlq::spawn(&config, "receiver", None, CancellationToken::new());
        let rejects = Rejects::new(Some(Arc::new(dlq.unwrap())), None);
        let buffer = crate::config::BufferConfig::default();
        let memory = InMemoryBuffer::new(Arc::new(Refuses), &buffer).with_rejects(rejects.clone());
        let tiered = scalo::tiered_sink::TieredSink::new(
            adapter::ScaloSinkAdapter::new(Arc::new(Refuses), rejects),
            scalo::tiered_sink::TieredSinkConfig::new(dir.path().join("spool")),
        );
        let tiered = tiered.await.expect("tiered sink");
        for (name, backend) in [
            ("in memory", SinkBackend::InMemory(Box::new(memory))),
            ("spooling", SinkBackend::Tiered(Box::new(tiered))),
        ] {
            for (keep, taken) in [(Keep::Whole, false), (Keep::Start, true)] {
                let offered = backend.offer("events", record.clone(), keep).await;
                assert_eq!(offered.is_ok(), taken, "{name}, {keep:?}: {offered:?}");
            }
            if let SinkBackend::Tiered(tiered) = backend {
                (*tiered).shutdown().await;
            }
        }
    }

    /// Refuses every record for a retry until it is up.
    #[derive(Default)]
    struct Outage {
        up: AtomicBool,
    }

    #[async_trait]
    impl ReceiverSink for Outage {
        async fn send(&self, _topic: &str, _payload: Bytes) -> crate::error::Result<()> {
            if self.up.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(Error::Transport("down".into()))
            }
        }

        async fn flush(&self) -> crate::error::Result<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            self.up.load(Ordering::SeqCst)
        }
    }

    async fn spooling(
        primary: Arc<Outage>,
        mut config: scalo::tiered_sink::TieredSinkConfig,
    ) -> SinkBackend<Outage> {
        // The default is longer than a test waits for the drain.
        config.circuit_reset_timeout_ms = 200;
        let adapter = adapter::ScaloSinkAdapter::new(primary, Rejects::default());
        let tiered = scalo::tiered_sink::TieredSink::new(adapter, config)
            .await
            .expect("tiered sink");
        SinkBackend::Tiered(Box::new(tiered))
    }

    /// Wait until `done` holds, or fail the test naming `what`.
    async fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// A buffer or spool filled in an outage reads full until the destination
    /// is back and it drains. One record too large for it, turned away while
    /// it is empty, never does.
    #[tokio::test]
    async fn a_backend_reads_full_until_it_drains() {
        let dir = tempfile::tempdir().expect("spool dir");
        for spool in [false, true] {
            let primary = Arc::new(Outage::default());
            let backend = if spool {
                let mut config =
                    scalo::tiered_sink::TieredSinkConfig::new(dir.path().join("spool"))
                        .max_spool_bytes(4096);
                config.compression = scalo::compression::Compression::NONE;
                spooling(Arc::clone(&primary), config).await
            } else {
                let config = crate::config::BufferConfig {
                    memory_limit: 4096,
                    pressure_threshold: 1.0,
                    ..Default::default()
                };
                let buffer = InMemoryBuffer::new(Arc::clone(&primary), &config);
                SinkBackend::InMemory(Box::new(buffer))
            };
            let backend = Arc::new(backend);
            let _drain = Arc::clone(&backend).start_drain_task(CancellationToken::new());

            let oversize = backend.send("t", Bytes::from(vec![b'x'; 8192])).await;
            assert!(oversize.is_err() && !backend.is_full(), "spool {spool}");
            let mut sent = 0;
            // Few enough failures to leave the in-memory buffer's breaker shut.
            while backend
                .send("t", Bytes::from(vec![b'x'; 1500]))
                .await
                .is_ok()
            {
                sent += 1;
                assert!(sent < 100, "spool {spool}: never filled");
            }
            assert!(backend.is_full(), "spool {spool}: filled and not full");

            primary.up.store(true, Ordering::SeqCst);
            wait_until("the drain", || !backend.is_full()).await;
        }
    }

    /// A disk past its usage limit is no reason to turn records away while the
    /// destination takes them, and is one once some are waiting on it.
    #[tokio::test]
    async fn a_full_disk_counts_only_while_the_spool_is_in_use() {
        let dir = tempfile::tempdir().expect("spool dir");
        let config = || scalo::tiered_sink::TieredSinkConfig::new(dir.path().join("spool"));
        let primary = Arc::new(Outage::default());
        let backend = spooling(Arc::clone(&primary), config()).await;
        backend
            .send("t", Bytes::from_static(b"{}"))
            .await
            .expect("spooled");
        if let SinkBackend::Tiered(tiered) = backend {
            (*tiered).shutdown().await;
        }

        let full_disk = scalo::tiered_sink::DiskAwareConfig {
            max_usage_percent: f64::EPSILON,
            poll_interval_secs: 1,
        };
        let backend = spooling(Arc::clone(&primary), config().disk_aware(full_disk)).await;
        let SinkBackend::Tiered(tiered) = &backend else {
            unreachable!("built as a spool");
        };
        wait_until("the disk check", || !tiered.is_disk_available()).await;
        assert!(backend.is_full(), "a record waits and no more fit");

        primary.up.store(true, Ordering::SeqCst);
        wait_until("the drain", || !backend.is_full()).await;
        assert!(!tiered.is_disk_available());
        // The spool reads empty just before its breaker closes, and a record sent
        // in between is turned away.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while let Err(e) = backend.send("t", Bytes::from_static(b"{}")).await {
            assert!(tokio::time::Instant::now() < deadline, "never taken: {e}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!tiered.is_disk_available() && !backend.is_full());
    }

    /// The spool keeps its records across a restart; the producer's queue
    /// drains only through the primary's flush.
    #[tokio::test]
    async fn a_spilling_backend_flushes_its_primary() {
        let dir = tempfile::tempdir().expect("spool dir");
        let primary = Arc::new(Flushes::default());
        let tiered = scalo::tiered_sink::TieredSink::new(
            adapter::ScaloSinkAdapter::new(Arc::clone(&primary), Rejects::default()),
            scalo::tiered_sink::TieredSinkConfig::new(dir.path().join("spool")),
        )
        .await
        .expect("tiered sink");
        let backend = SinkBackend::Tiered(Box::new(tiered));

        backend.flush().await.expect("flush");
        assert_eq!(primary.0.load(Ordering::SeqCst), 1);
        if let SinkBackend::Tiered(tiered) = backend {
            (*tiered).shutdown().await;
        }
    }
}
