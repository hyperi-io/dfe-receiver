// Project:   dfe-receiver
// File:      src/server/one_way_udp/tests.rs
// Purpose:   Tests of the one-way UDP listener over a scripted receiver
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used)]
#![allow(clippy::large_futures)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use scalo::dlq::DlqEntry;
use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
use scalo::transport::filter::FilteredDlqEntry;
use scalo::transport::grpc::{GrpcConfig, GrpcTransport};
use scalo::transport::{
    DeliveryGuarantee, PayloadFormat, Record, RecordMeta, TransportBase, TransportResult,
};

use super::*;
use crate::config::{Config, OrgBinding, SharedConfig};
use crate::metrics::testing::{CounterTotals, capture_logs};
use crate::tenancy::Listener;

/// What the pipeline's guard may hold, and what puts it under pressure.
const LIMIT: u64 = 1_000_000;
const PRESSURE: u64 = 900_000;

/// A receiver that returns `live`, waits for good once that is empty, and
/// returns `held` after it is closed.
struct Scripted {
    live: Mutex<VecDeque<TransportResult<WorkBatch<UdpToken>>>>,
    held: Mutex<VecDeque<WorkBatch<UdpToken>>>,
    closed: AtomicBool,
    /// Its close fails, so it returns empty batches after `held`.
    close_fails: bool,
    /// Put under pressure as each `live` batch is taken.
    presses: Option<Arc<MemoryGuard>>,
}

impl Scripted {
    fn new(
        live: impl IntoIterator<Item = TransportResult<WorkBatch<UdpToken>>>,
        held: impl IntoIterator<Item = WorkBatch<UdpToken>>,
    ) -> Self {
        Self {
            live: Mutex::new(live.into_iter().collect()),
            held: Mutex::new(held.into_iter().collect()),
            closed: AtomicBool::new(false),
            close_fails: false,
            presses: None,
        }
    }
}

impl TransportBase for Scripted {
    fn close(&self) -> impl Future<Output = TransportResult<()>> {
        self.closed.store(true, Ordering::Release);
        std::future::ready(if self.close_fails {
            Err(TransportError::Connection("socket stuck".into()))
        } else {
            Ok(())
        })
    }

    fn is_healthy(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "scripted"
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        DeliveryGuarantee::FireAndForget
    }
}

impl TransportReceiver for Scripted {
    type Token = UdpToken;

    async fn recv(&self, _max: usize) -> TransportResult<WorkBatch<UdpToken>> {
        if self.closed.load(Ordering::Acquire) {
            let next = self.held.lock().pop_front();
            if self.close_fails {
                return Ok(next.unwrap_or_else(|| batch(0)));
            }
            return next.ok_or(TransportError::Closed);
        }
        let next = self.live.lock().pop_front();
        match next {
            Some(next) => {
                if let Some(guard) = &self.presses {
                    guard.add_bytes(PRESSURE);
                }
                next
            }
            None => std::future::pending().await,
        }
    }

    fn commit(&self, _tokens: &[UdpToken]) -> impl Future<Output = TransportResult<()>> {
        std::future::ready(Ok(()))
    }
}

fn record(payload: Vec<u8>) -> Record {
    Record {
        payload: payload.into(),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

/// A stop once `overdue` is cancelled, with no shutdown before it.
fn until(overdue: &CancellationToken) -> Stop<'_> {
    Stop::AtOnce {
        shutdown: overdue,
        overdue,
    }
}

fn batch(count: usize) -> WorkBatch<UdpToken> {
    WorkBatch::from_records((0..count).map(|_| record(br#"{"n":1}"#.to_vec())).collect())
}

/// A listener on the memory transport whose guard counts reservations alone.
async fn handler(set: impl FnOnce(&mut Config)) -> OneWayUdpHandler {
    let mut config = crate::config::test_config();
    config.destinations.default = "loader".into();
    config.loader.transport = "memory".to_string();
    set(&mut config);
    let guard = MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes: LIMIT,
            pressure_threshold: 0.8,
            ..Default::default()
        },
        UsageSource::Reservations,
    );
    let pipeline = PipelineState::with_governor(
        SharedConfig::new(config),
        CancellationToken::new(),
        None,
        Some(Arc::new(guard)),
    )
    .await
    .unwrap();
    OneWayUdpHandler::new(
        OneWayUdpConfig::default(),
        Arc::new(pipeline),
        Arc::new(Metrics::default()),
    )
}

/// Shutdown ends a receive that waits for nothing, and what the receiver still
/// holds is handed on.
#[tokio::test]
async fn shutdown_ends_a_waiting_receive_and_drains() {
    let handler = handler(|_| {}).await;
    let receiver = Scripted::new([Ok(batch(2))], [batch(3), batch(4)]);
    let (shutdown, overdue) = (CancellationToken::new(), CancellationToken::new());
    let stop = async {
        while handler.metrics.get_requests_success() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        shutdown.cancel();
    };
    let took = async { tokio::join!(handler.take(&receiver, &shutdown, &overdue), stop) };
    let (ended, ()) = tokio::time::timeout(Duration::from_secs(5), took)
        .await
        .expect("still waiting for records after shutdown");
    ended.unwrap();
    assert_eq!(handler.metrics.get_requests_success(), 9);
    assert_eq!(handler.metrics.get_records_dropped(), 0);
}

/// Past the deadline every record left is counted, and their number is logged
/// once.
#[tokio::test]
async fn records_left_at_the_deadline_are_counted_and_logged_once() {
    let logs = capture_logs();
    let totals = CounterTotals::default();
    let _recorder = metrics::set_default_local_recorder(&totals);
    let handler = handler(|_| {}).await;
    handler.pipeline.memory_guard().add_bytes(PRESSURE);
    let receiver = Scripted::new([], [batch(3), batch(4), batch(5)]);
    let (shutdown, overdue) = (CancellationToken::new(), CancellationToken::new());
    shutdown.cancel();
    let late = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(handler.metrics.get_records_dropped(), 0, "gave up early");
        overdue.cancel();
    };
    let took = async { tokio::join!(handler.take(&receiver, &shutdown, &overdue), late) };
    let (ended, ()) = tokio::time::timeout(Duration::from_secs(5), took)
        .await
        .expect("still draining past the deadline");
    ended.unwrap();
    assert_eq!(handler.metrics.get_records_dropped(), 12);
    assert_eq!(handler.metrics.get_requests_error(), 12);
    let shutdown = totals.reason("receiver_records_dropped_total", "shutdown");
    assert_eq!(shutdown, 12);
    let text = logs.text();
    assert_eq!(text.matches("records=12").count(), 1, "{text}");
}

/// The receiver is closed at the stop, while an offer is still under way.
#[tokio::test]
async fn the_receiver_closes_at_the_stop_while_an_offer_waits() {
    let handler = handler(|_| {}).await;
    let mut receiver = Scripted::new([Ok(batch(1))], []);
    receiver.presses = Some(Arc::clone(handler.pipeline.memory_guard()));
    let (shutdown, overdue) = (CancellationToken::new(), CancellationToken::new());
    let stop = async {
        while handler.pipeline.is_ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        shutdown.cancel();
        while !receiver.closed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(handler.metrics.get_requests_success(), 0, "no offer waited");
        handler.pipeline.memory_guard().release(PRESSURE);
    };
    let took = async { tokio::join!(handler.take(&receiver, &shutdown, &overdue), stop) };
    let (ended, ()) = tokio::time::timeout(Duration::from_secs(5), took)
        .await
        .expect("still open with an offer under way");
    ended.unwrap();
    assert_eq!(handler.metrics.get_requests_success(), 1);
}

/// A close that fails still hands on or counts what the receiver held.
#[tokio::test]
async fn a_failed_close_still_drains_and_counts() {
    let logs = capture_logs();
    let handler = handler(|_| {}).await;
    handler.pipeline.memory_guard().add_bytes(PRESSURE);
    let mut receiver = Scripted::new([], [batch(3), batch(4)]);
    receiver.close_fails = true;
    let (shutdown, overdue) = (CancellationToken::new(), CancellationToken::new());
    shutdown.cancel();
    overdue.cancel();
    let took = handler.take(&receiver, &shutdown, &overdue);
    let ended = tokio::time::timeout(Duration::from_secs(5), took)
        .await
        .expect("still draining a receiver that didn't close");
    let error = ended.unwrap_err().to_string();
    assert!(error.contains("socket stuck"), "{error}");
    assert_eq!(handler.metrics.get_records_dropped(), 7);
    let text = logs.text();
    assert_eq!(text.matches("records=7").count(), 1, "{text}");
}

/// A record the memory reserve gives up on is counted and dropped, and the one
/// beside it is still taken.
#[tokio::test(start_paused = true)]
async fn a_record_given_up_for_memory_is_dropped_and_counted() {
    let handler = handler(|_| {}).await;
    // Another request and the messages that wait leave a 70 KB record no room.
    let mut other = handler.pipeline.reserve(700_000).unwrap();
    // Its body has arrived, so only what it holds is in the way.
    other.keep(700_000);
    let _waiting = handler.pipeline.waiting(900_000, "gelf");
    let sized = |bytes| record(format!(r#"{{"pad":"{}"}}"#, "x".repeat(bytes)).into_bytes());
    let records = WorkBatch::from_records(vec![sized(70_000), sized(10)]);
    let overdue = CancellationToken::new();
    let offer = handler.offer(records, until(&overdue));
    let left = tokio::time::timeout(Duration::from_secs(300), offer)
        .await
        .expect("held for good");
    assert_eq!(left, 0);
    assert_eq!(handler.metrics.get_requests_success(), 1);
    assert_eq!(handler.metrics.get_requests_error(), 1);
    assert_eq!(handler.metrics.get_records_dropped(), 1);
}

/// A receive error closes the receiver, hands on what it held and binds again,
/// however often that fails. A first bind that fails ends the listener.
#[tokio::test]
async fn a_receive_error_drains_and_binds_again() {
    let logs = capture_logs();
    let handler = handler(|_| {}).await;
    let broken = || Err(TransportError::Recv("socket gone".into()));
    let receivers = Mutex::new(VecDeque::from([
        Some(Scripted::new([Ok(batch(1)), broken()], [batch(2)])),
        None,
        None,
        Some(Scripted::new([Ok(batch(4))], [])),
    ]));
    let address = SocketAddr::from(([127, 0, 0, 1], 7400));
    let bound = handler.bound_addr();
    let bind = || {
        assert!(!bound.is_serving(), "serving with nothing bound");
        let next = receivers.lock().pop_front().flatten();
        next.map(|receiver| (receiver, address))
            .ok_or_else(|| Error::Server("port taken".into()))
    };
    let shutdown = CancellationToken::new();
    let stop = async {
        while handler.metrics.get_requests_success() < 7 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(bound.is_serving());
        shutdown.cancel();
    };
    let served = async { tokio::join!(handler.serve(bind, &shutdown), stop) };
    let (ended, ()) = tokio::time::timeout(Duration::from_secs(10), served)
        .await
        .expect("never bound again");
    ended.unwrap();
    assert!(!bound.is_serving());
    let text = logs.text();
    assert_eq!(text.matches("socket gone").count(), 1, "{text}");
    assert_eq!(text.matches("port taken").count(), 1, "{text}");

    let shutdown = CancellationToken::new();
    let first = handler.serve(bind, &shutdown).await;
    assert!(first.unwrap_err().to_string().contains("port taken"));
}

/// A batch past the memory one request may take is split until it fits, and only
/// a record too big alone is dropped.
#[tokio::test]
async fn a_batch_that_can_never_fit_is_split() {
    let logs = capture_logs();
    let handler = handler(|config| config.server.max_request_memory = 64 * 1024).await;
    // The send of 4 KiB takes about 21 KiB, so three such records fit at once.
    let sized = |bytes| record(format!(r#"{{"pad":"{}"}}"#, "x".repeat(bytes)).into_bytes());
    let mut records: Vec<Record> = (0..20).map(|_| sized(4096)).collect();
    records.insert(7, sized(100_000));
    let overdue = CancellationToken::new();
    let offer = handler.offer(WorkBatch::from_records(records), until(&overdue));
    let left = tokio::time::timeout(Duration::from_secs(5), offer)
        .await
        .expect("a batch that never fits was held");
    assert_eq!(left, 0);
    assert_eq!(handler.metrics.get_requests_success(), 20);
    assert_eq!(handler.metrics.get_requests_error(), 1);
    assert_eq!(handler.metrics.get_records_dropped(), 1);
    let text = logs.text();
    assert_eq!(text.matches("no room").count(), 1, "{text}");
}

/// A batch held across a reload lands in the org its listener had when it came.
#[tokio::test]
async fn a_batch_held_across_a_reload_keeps_its_org() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("taken.ndjson");
    let bind = |config: &mut Config, org: &str| {
        let binding = OrgBinding {
            orgs: vec![org.to_string()],
            default_org: None,
            relay: None,
        };
        let listeners = &mut config.ingest_bindings.listeners;
        listeners.insert(Listener::OneWayUdp, binding);
    };
    let handler = handler(|config| {
        config.file_sink.enabled = true;
        config.file_sink.path = path.display().to_string();
        bind(config, "before");
    })
    .await;
    handler.pipeline.memory_guard().add_bytes(PRESSURE);
    let overdue = CancellationToken::new();
    let reload = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut config = handler.pipeline.config();
        bind(&mut config, "after");
        handler.pipeline.rebuild_components(&config).await.unwrap();
        handler.pipeline.memory_guard().release(PRESSURE);
    };
    // Boxed: the rebuild future passes clippy's large_futures bound.
    let held = Box::pin(async { tokio::join!(handler.offer(batch(1), until(&overdue)), reload) });
    let (left, ()) = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("still held with the pressure gone");
    assert_eq!(left, 0);
    assert_eq!(handler.offer(batch(1), until(&overdue)).await, 0);

    // The sink writes its buffer out as it drops.
    drop(handler);
    let taken = std::fs::read_to_string(&path).unwrap();
    let orgs: Vec<serde_json::Value> = taken
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["_org_id"].take())
        .collect();
    assert_eq!(orgs, ["before", "after"], "{taken}");
}

/// A filtered record is dead-lettered as one posted to `/ingest` is, and
/// dropped and counted with no dead letter queue.
#[tokio::test]
async fn a_filtered_record_is_dead_lettered_as_on_ingest() {
    const REFUSED: &[u8] = br#"{"a":1,"_org_id":"site-a"}"#;
    const REASON: &str = "missing required field: org_id";
    for enabled in [true, false] {
        let loader = GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0")).await;
        let loader = loader.unwrap();
        let endpoint = format!("http://{}", loader.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        let handler = handler(|config| {
            config.loader.transport = "grpc".into();
            config.loader.grpc_endpoint = Some(endpoint);
            config.routing.dlq.enabled = enabled;
            config.routing.dlq.mode = "file_only".into();
            config.routing.dlq.file_path = dir.path().display().to_string();
            config.routing.dlq.kafka_enabled = false;
            config.validation.required_fields = vec!["org_id".into()];
        })
        .await;
        let posted = [Bytes::from_static(REFUSED)];
        let sender = Ingest::sent(Principal::Listener("http"));
        let posted = handler.pipeline.process_batch(&posted, &sender).await;
        assert_eq!(posted.accepted, 1, "{posted:?}");

        let filtered = [REASON, REASON, "has(a)"].map(|reason| FilteredDlqEntry {
            payload: REFUSED.to_vec(),
            key: None,
            reason: reason.into(),
        });
        let batch = WorkBatch::from_records(vec![record(br#"{"org_id":1}"#.to_vec())])
            .with_dlq_entries(filtered.into());
        assert_eq!(
            handler.offer(batch, until(&CancellationToken::new())).await,
            0
        );
        let (taken, dropped) = if enabled { (4, 0) } else { (1, 3) };
        assert_eq!(handler.metrics.get_requests_success(), taken, "{enabled}");
        assert_eq!(handler.metrics.get_requests_error(), dropped, "{enabled}");
        assert_eq!(handler.metrics.get_records_dropped(), dropped, "{enabled}");
        if !enabled {
            // The posted record and the good one, then nothing for a while.
            let mut landed = Vec::new();
            let quiet = Duration::from_secs(2);
            let mut from = tokio::time::Instant::now();
            while from.elapsed() < quiet {
                let came = loader.recv(5).await.unwrap().records;
                if !came.is_empty() {
                    from = tokio::time::Instant::now();
                }
                landed.extend(came.into_iter().map(|record| record.payload));
            }
            assert_eq!(landed.len(), 2, "{landed:?}");
            continue;
        }

        let written = dir.path().join("receiver").join("dlq.ndjson");
        let read = || std::fs::read_to_string(&written).unwrap_or_default();
        tokio::time::timeout(Duration::from_secs(5), async {
            while read().lines().count() < 4 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fewer than four dead letters");
        let entries: Vec<DlqEntry> = read()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let reasons: Vec<&str> = entries.iter().map(|entry| entry.reason.as_str()).collect();
        assert_eq!(reasons, [REASON, REASON, REASON, "has(a)"]);
        for entry in &entries {
            assert_eq!(entry.payload, entries[0].payload, "{}", read());
        }
    }
}

/// On a site a filtered record goes to the queue as a dead letter.
#[cfg(feature = "otlp")]
#[tokio::test]
async fn a_site_queues_a_filtered_record_as_a_dead_letter() {
    use crate::relay::testing;

    let dir = testing::folder();
    let relay = testing::relay(dir.path(), testing::NO_CENTRAL);
    let handler = handler(|config| config.relay = Some(relay)).await;
    let filtered = FilteredDlqEntry {
        payload: br#"{"a":1,"_org_id":"other"}"#.to_vec(),
        key: None,
        reason: "has(a)".into(),
    };
    let batch = WorkBatch::from_records(vec![record(br#"{"n":1}"#.to_vec())])
        .with_dlq_entries(vec![filtered]);

    // A record nothing takes is offered again for good.
    let stop = CancellationToken::new();
    let offered = handler.offer(batch, until(&stop));
    let left = tokio::time::timeout(Duration::from_secs(10), offered).await;

    assert_eq!(left.expect("a record was never taken"), 0);
    assert_eq!(handler.metrics.get_requests_success(), 2);
    assert_eq!(handler.metrics.get_records_dropped(), 0);
    let calls = testing::stored(dir.path()).await;
    let [letters, records] = calls.as_slice() else {
        panic!("{calls:?}");
    };
    let letter = serde_json::json!({
        "_dead_letter": "has(a)", "_org_id": "default", "_raw": r#"{"a":1}"#,
    });
    assert_eq!(*letters, [letter]);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["n"], 1);
}
