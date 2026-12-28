// Project:   dfe-receiver
// File:      tests/integration/kafka_sink.rs
// Purpose:   End-to-end Kafka sink tests against a real broker
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka sink integration tests.
//!
//! These tests produce through the sink to the run's shared broker, then consume
//! it back and verify the payload round-trips correctly. A test that pauses its
//! broker holds one of its own, removed when it drops.
//!
//! Tests skip when Docker is unavailable outside CI, and fail in it.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use dfe_receiver::buffer::Rejects;
use dfe_receiver::buffer::adapter::ScaloSinkAdapter;
use dfe_receiver::sink::Sink;
use dfe_receiver::sink::kafka::KafkaSink;
use scalo::tiered_sink::{TieredSink, TieredSinkConfig};
use scalo::transport::{PayloadFormat, Record, RecordMeta};
use tokio_util::sync::CancellationToken;

use crate::common::{
    create_topic, kafka_backend, kafka_consume_next, kafka_consumer, kafka_plain_config,
    start_kafka_container, test_topic,
};
use crate::{skip_if_no_docker, test_name};

/// Build a KafkaSink pointed at the given test backend config.
fn make_sink(kf: &crate::common::KafkaTestConfig) -> KafkaSink {
    let cfg = kf.to_receiver_kafka_config();
    KafkaSink::new(&cfg, None).expect("KafkaSink creation failed")
}

#[tokio::test]
async fn test_kafka_sink_send_and_consume() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };

    let topic = test_topic("send");
    create_topic(&kf, &topic, &[]).await;
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let sink = make_sink(&kf);
    let payload = format!(
        r#"{{"test":"kafka-sink","ts":"{}","id":{}}}"#,
        jiff::Timestamp::now().display_with_offset(jiff::tz::Offset::UTC),
        uuid::Uuid::new_v4()
    );

    sink.send(&topic, Bytes::from(payload.clone()))
        .await
        .expect("send failed");
    sink.flush().await.expect("flush failed");

    let received = kafka_consume_next(&consumer, Duration::from_secs(30))
        .await
        .expect("message never arrived on topic");

    assert_eq!(received, payload.as_bytes(), "round-trip payload mismatch");
    assert!(sink.is_healthy(), "sink should be healthy after success");
}

#[tokio::test]
async fn test_kafka_sink_send_many() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };

    let topic = test_topic("batch");
    create_topic(&kf, &topic, &[]).await;
    // Subscribe and wait for consumer to actually join the group
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_secs(2)).await;

    let sink = make_sink(&kf);

    for i in 0..100 {
        let payload = format!(r#"{{"seq":{i},"data":"batch-test"}}"#);
        sink.send(&topic, Bytes::from(payload))
            .await
            .expect("batch send failed");
    }
    sink.flush().await.expect("flush failed");

    // The flush confirmed every record, so every one is on the topic.
    let mut seen = std::collections::BTreeSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
    while tokio::time::Instant::now() < deadline && seen.len() < 100 {
        if let Some(payload) = kafka_consume_next(&consumer, Duration::from_secs(5)).await {
            let record: serde_json::Value = serde_json::from_slice(&payload).expect("JSON record");
            seen.insert(record["seq"].as_u64().expect("seq"));
        }
    }
    assert_eq!(
        seen.len(),
        100,
        "only {} of 100 records arrived",
        seen.len()
    );
}

#[tokio::test]
async fn test_kafka_sink_binary_payload() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };

    let topic = test_topic("binary");
    create_topic(&kf, &topic, &[]).await;
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let sink = make_sink(&kf);
    // Binary payload (null bytes, high bytes) must survive Kafka
    let payload: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
    sink.send(&topic, Bytes::from(payload.clone()))
        .await
        .expect("binary send failed");
    sink.flush().await.expect("flush failed");

    let received = kafka_consume_next(&consumer, Duration::from_secs(30))
        .await
        .expect("binary payload never arrived");
    assert_eq!(received, payload, "binary payload corrupted in transit");
}

#[tokio::test]
async fn test_kafka_sink_large_payload() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };

    let topic = test_topic("large");
    create_topic(&kf, &topic, &[]).await;
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let sink = make_sink(&kf);
    // 512 KiB -- exercises librdkafka's internal batching/chunking
    let payload: Vec<u8> = (0..512 * 1024).map(|i| (i % 256) as u8).collect();
    sink.send(&topic, Bytes::from(payload.clone()))
        .await
        .expect("large send failed");
    sink.flush().await.expect("flush failed");

    let received = kafka_consume_next(&consumer, Duration::from_mins(1))
        .await
        .expect("large payload never arrived");
    assert_eq!(received.len(), payload.len(), "large payload size mismatch");
    assert_eq!(received, payload, "large payload content mismatch");
}

#[tokio::test]
async fn test_kafka_sink_multiple_topics() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };

    let topics = [
        test_topic("multi-a"),
        test_topic("multi-b"),
        test_topic("multi-c"),
    ];
    for topic in &topics {
        create_topic(&kf, topic, &[]).await;
    }

    let consumers: Vec<_> = topics
        .iter()
        .map(|t| kafka_consumer(&kf, t).expect("consumer setup"))
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let sink = make_sink(&kf);
    for (i, topic) in topics.iter().enumerate() {
        let payload = format!(r#"{{"topic_idx":{i}}}"#);
        sink.send(topic, Bytes::from(payload))
            .await
            .expect("multi-topic send failed");
    }
    sink.flush().await.expect("flush failed");

    for (i, (topic, consumer)) in topics.iter().zip(consumers.iter()).enumerate() {
        let received = kafka_consume_next(consumer, Duration::from_secs(30))
            .await
            .unwrap_or_else(|| panic!("topic {topic} has no message"));
        let text = String::from_utf8_lossy(&received);
        assert!(
            text.contains(&format!("\"topic_idx\":{i}")),
            "topic {topic} got wrong payload: {text}"
        );
    }
}

#[tokio::test]
async fn test_kafka_sink_invalid_topic_recoverable() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };

    let sink = make_sink(&kf);
    // Null bytes in topic name are invalid. The sink must surface as error
    // (not panic) and remain usable for subsequent sends.
    let _ = sink.send("topic\0with\0nulls", Bytes::from(r#"{}"#)).await;

    // Recovery test: valid send should still work
    let good_topic = test_topic("recovery");
    create_topic(&kf, &good_topic, &[]).await;
    sink.send(&good_topic, Bytes::from(r#"{"recovered":true}"#))
        .await
        .expect("sink unusable after invalid topic attempt");
    sink.flush().await.expect("flush should succeed");
}

/// A record answered at enqueue outlives a broker outage longer than the
/// producer's message timeout: librdkafka gives it up, the sink queues it
/// again, and it lands once the broker is back.
#[tokio::test]
async fn an_enqueued_record_survives_an_outage_past_the_message_timeout() {
    const RECORDS: i64 = 20;
    skip_if_no_docker!();
    let (broker, bootstrap) = start_kafka_container(test_name!())
        .await
        .expect("Kafka container");
    let kf = kafka_plain_config(&bootstrap);
    let topic = test_topic("outage");
    create_topic(&kf, &topic, &[]).await;
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");

    tokio::time::sleep(Duration::from_secs(2)).await;

    // Paused before the sink first reaches it, so no produce request is ever
    // in flight: a record the broker already holds would land whatever the
    // sink did with its delivery report.
    broker.pause().await.expect("pause the broker");
    let mut cfg = kf.to_receiver_kafka_config();
    cfg.librdkafka_overrides
        .insert("message.timeout.ms".to_string(), "2000".to_string());
    let sink = KafkaSink::new(&cfg, None).expect("KafkaSink creation failed");
    for seq in 0..RECORDS {
        sink.send(&topic, Bytes::from(format!(r#"{{"seq":{seq}}}"#)))
            .await
            .expect("librdkafka queues locally while the broker is paused");
    }
    // Past message.timeout.ms, so librdkafka has given every record up.
    tokio::time::sleep(Duration::from_secs(6)).await;
    broker.unpause().await.expect("unpause the broker");

    let mut seen = std::collections::BTreeSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while seen.len() < RECORDS as usize && tokio::time::Instant::now() < deadline {
        let Some(payload) = kafka_consume_next(&consumer, Duration::from_secs(5)).await else {
            continue;
        };
        let record: serde_json::Value = serde_json::from_slice(&payload).expect("JSON record");
        if let Some(seq) = record["seq"].as_i64() {
            seen.insert(seq);
        }
    }
    assert_eq!(
        seen.len(),
        RECORDS as usize,
        "only {seen:?} of {RECORDS} records outlived the outage"
    );
}

/// The spool a [`KafkaSink`] drains through, at `dir`: a pass every 5 ms, and
/// a probe one send timeout after its circuit opens.
fn kafka_spool(dir: &std::path::Path) -> TieredSinkConfig {
    let mut config = TieredSinkConfig::new(dir.join("kafka"));
    config.drain_interval_ms = 5;
    config.circuit_reset_timeout_ms = config.send_timeout_ms;
    config
}

/// The record a [`SinkBackend`](dfe_receiver::buffer::SinkBackend) spools for
/// `payload` on `topic`.
fn spooled_record(topic: &str, payload: String) -> Record {
    Record {
        payload: Bytes::from(payload),
        key: Some(Arc::from(topic)),
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

/// Spool each `(topic, payload)` record at `dir`, in order.
///
/// The producer behind the spool can hold one record and is already holding
/// it, against a broker that does not exist, so every record it is offered
/// is refused and spooled.
async fn spool_records(dir: &std::path::Path, records: &[(&str, String)]) {
    let mut cfg = dfe_receiver::config::KafkaConfig {
        brokers: vec!["192.0.2.1:9092".to_string()],
        ..dfe_receiver::config::KafkaConfig::default()
    };
    cfg.librdkafka_overrides
        .insert("queue.buffering.max.messages".to_string(), "1".to_string());
    let full = KafkaSink::new(&cfg, None).expect("KafkaSink creation failed");
    full.send("filler", Bytes::from_static(b"{}"))
        .await
        .expect("librdkafka queues one record locally");
    let spool = TieredSink::new(
        ScaloSinkAdapter::new(Arc::new(full), Rejects::default()),
        kafka_spool(dir),
    )
    .await
    .expect("spool opens");
    for (topic, payload) in records {
        spool
            .send(&spooled_record(topic, payload.clone()))
            .await
            .expect("a full producer queue spools the record");
    }
    assert_eq!(
        spool.spool_len().await,
        records.len(),
        "not every record spooled"
    );
    spool.shutdown().await;
}

/// A spooled record leaves the spool only once a broker confirms it.
///
/// A record the drain hands to librdkafka is held in memory until its delivery
/// report, so a crash in between loses it unless the spool still has it. With
/// the broker paused no report arrives, so every record stays spooled, and
/// each lands once the broker is back.
#[tokio::test]
async fn a_spooled_record_stays_spooled_until_a_broker_confirms_it() {
    const RECORDS: usize = 5;
    skip_if_no_docker!();
    let (broker, bootstrap) = start_kafka_container(test_name!())
        .await
        .expect("Kafka container");
    let kf = kafka_plain_config(&bootstrap);
    let topic = test_topic("spool-ack");
    create_topic(&kf, &topic, &[]).await;
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_secs(2)).await;

    let dir = tempfile::tempdir().expect("spool dir");
    let records: Vec<(&str, String)> = (0..RECORDS)
        .map(|seq| (topic.as_str(), format!(r#"{{"seq":{seq}}}"#)))
        .collect();
    spool_records(dir.path(), &records).await;

    // Paused before the sink first reaches it, so no produce request is in
    // flight when the drain starts.
    broker.pause().await.expect("pause the broker");
    let mut cfg = kf.to_receiver_kafka_config();
    cfg.librdkafka_overrides
        .insert("message.timeout.ms".to_string(), "60000".to_string());
    let sink = KafkaSink::new(&cfg, None).expect("KafkaSink creation failed");
    let spool = TieredSink::new(
        ScaloSinkAdapter::new(Arc::new(sink), Rejects::default()),
        kafka_spool(dir.path()),
    )
    .await
    .expect("the spool reopens");
    // Long enough for the drain to offer every record, and for none to get a
    // delivery report.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let held = spool.spool_len().await;
    broker.unpause().await.expect("unpause the broker");
    assert_eq!(
        held, RECORDS,
        "the spool let go of records no broker confirmed"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
    while !spool.spool_is_empty().await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        spool.spool_is_empty().await,
        "{} records still spooled a minute after the broker came back",
        spool.spool_len().await
    );
    spool.shutdown().await;

    let mut seen = std::collections::BTreeSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
    while seen.len() < RECORDS && tokio::time::Instant::now() < deadline {
        let Some(payload) = kafka_consume_next(&consumer, Duration::from_secs(5)).await else {
            continue;
        };
        let record: serde_json::Value = serde_json::from_slice(&payload).expect("JSON record");
        if let Some(seq) = record["seq"].as_u64() {
            seen.insert(seq);
        }
    }
    assert_eq!(
        seen.len(),
        RECORDS,
        "only {seen:?} of {RECORDS} records landed"
    );
}

/// Producer settings under which librdkafka refuses a record over 1024 bytes
/// at enqueue.
const REFUSED_AT_ENQUEUE: &[(&str, &str)] = &[("message.max.bytes", "1024")];

/// A topic name the broker refuses as invalid, on the delivery report of
/// every record sent to it.
const REFUSED_AT_DELIVERY: &str = "a topic name the broker refuses!";

/// Producer settings under which a topic missing from the cluster's metadata
/// for a second fails its records' delivery reports.
const MISSING_FOR_GOOD_AFTER_A_SECOND: &[(&str, &str)] = &[
    ("allow.auto.create.topics", "false"),
    ("topic.metadata.propagation.max.ms", "1000"),
];

/// Rejects that dead-letter to a file DLQ under `dir`.
fn file_rejects(dir: &std::path::Path) -> Rejects {
    let dlq = scalo::dlq::Dlq::spawn(
        &dfe_receiver::config::DlqConfig {
            mode: "file_only".to_string(),
            kafka_enabled: false,
            file_path: dir.display().to_string(),
            ..dfe_receiver::config::DlqConfig::default()
        }
        .to_scalo_config(&dfe_receiver::config::WecConfig::default()),
        "receiver",
        None,
        CancellationToken::new(),
    )
    .expect("file DLQ");
    Rejects::new(Some(Arc::new(dlq)), None)
}

/// A spooled record the broker refuses for good leaves the spool through the
/// reject path, so the records spooled behind it still drain.
#[tokio::test]
async fn a_spooled_record_the_broker_refuses_for_good_leaves_the_spool() {
    let Some((_broker, kf)) = kafka_backend().await else {
        return;
    };
    let topic = test_topic("spool-refused");
    create_topic(&kf, &topic, &[]).await;
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_secs(2)).await;

    let dir = tempfile::tempdir().expect("spool dir");
    let dlq_dir = dir.path().join("dlq");
    spool_records(
        dir.path(),
        &[
            (REFUSED_AT_DELIVERY, r#"{"seq":0}"#.to_string()),
            (topic.as_str(), r#"{"seq":1}"#.to_string()),
        ],
    )
    .await;

    let sink = make_sink(&kf);
    let spool = TieredSink::new(
        ScaloSinkAdapter::new(Arc::new(sink), file_rejects(&dlq_dir)),
        kafka_spool(dir.path()),
    )
    .await
    .expect("the spool reopens");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !spool.spool_is_empty().await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let left = spool.spool_len().await;
    spool.shutdown().await;
    assert_eq!(left, 0, "the refused record holds up the spool");
    let letters = dead_letter_text(&dlq_dir);
    assert_eq!(letters.lines().count(), 1, "dead letters: {letters}");

    let landed = kafka_consume_next(&consumer, Duration::from_secs(30))
        .await
        .unwrap_or_else(|| panic!("the record behind the refused one never landed: {letters}"));
    let record: serde_json::Value = serde_json::from_slice(&landed).expect("JSON record");
    assert_eq!(record["seq"], 1, "{record}");
}

/// A receiver whose every record goes to `topic`, its producer run with
/// `overrides`, writing dead letters under `dlq`.
fn bus_to(
    kf: &crate::common::KafkaTestConfig,
    topic: &str,
    overrides: &[(&str, &str)],
    dlq: Option<&std::path::Path>,
) -> dfe_receiver::config::Config {
    use dfe_receiver::config::{Config, DestinationRef, DestinationSpec, KafkaDestination};

    let mut config = Config::default();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.kafka = kf.to_receiver_kafka_config();
    // Compressed, the padding would fit under the topic's limit.
    config
        .kafka
        .librdkafka_overrides
        .insert("compression.type".to_string(), "none".to_string());
    for (key, value) in overrides {
        config
            .kafka
            .librdkafka_overrides
            .insert((*key).to_string(), (*value).to_string());
    }
    config.destinations.named.insert(
        "refusing".to_string(),
        DestinationSpec {
            grpc: None,
            kafka: Some(KafkaDestination {
                topic: Some(topic.to_string()),
            }),
        },
    );
    config.destinations.default = DestinationRef::One("refusing".to_string());
    config.routing.dlq.enabled = dlq.is_some();
    if let Some(dir) = dlq {
        config.routing.dlq.mode = "file_only".to_string();
        config.routing.dlq.kafka_enabled = false;
        config.routing.dlq.file_path = dir.display().to_string();
    }
    config
}

/// The HTTP status a request of one `record` is answered with, through
/// [`bus_to`] with the same arguments, its listener holding the answer when
/// `held` and answering at enqueue otherwise.
async fn http_answer(
    kf: &crate::common::KafkaTestConfig,
    topic: &str,
    overrides: &[(&str, &str)],
    dlq: Option<&std::path::Path>,
    held: bool,
    record: String,
) -> reqwest::StatusCode {
    use dfe_receiver::config::SharedConfig;
    use dfe_receiver::pipeline::PipelineState;
    use dfe_receiver::server::http::HttpHandler;
    use dfe_receiver::server::traits::ProtocolHandler;

    let mut config = bus_to(kf, topic, overrides, dlq);
    config.server.acknowledgements.enabled = held;
    let pipeline = Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("pipeline init"),
    );
    let handler = HttpHandler::new(
        config.server.bind_address.clone(),
        pipeline,
        Arc::new(dfe_receiver::metrics::Metrics::default()),
    );
    let bound = handler.bound_addr();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(server_shutdown).await });
    let addr = crate::common::bound_addr("HTTP", &bound, &mut task).await;

    let status = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .header("content-type", "application/json")
        .body(record)
        .send()
        .await
        .expect("request failed")
        .status();
    shutdown.cancel();
    status
}

/// The dead letters written under `dir`, one per line of every file in it.
/// Every dead letter under `dir`, one per line.
fn dead_letter_text(dir: &std::path::Path) -> String {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return String::new();
    };
    entries
        .flatten()
        .map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                dead_letter_text(&path)
            } else {
                std::fs::read_to_string(&path).unwrap_or_default()
            }
        })
        .collect()
}

fn dead_letters(dir: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                dead_letters(&path)
            } else {
                std::fs::read_to_string(&path).map_or(0, |text| text.lines().count())
            }
        })
        .sum()
}

/// A held request whose record the broker refuses for good on its delivery
/// report is answered as one librdkafka refuses at enqueue: accepted once a
/// DLQ holds it, a bad request where none is configured. Neither is retried.
#[tokio::test]
async fn a_held_record_refused_at_delivery_is_answered_as_one_refused_at_enqueue() {
    let Some((_broker, kf)) = kafka_backend().await else {
        return;
    };
    let topic = test_topic("held-refused");
    create_topic(&kf, &topic, &[]).await;
    let record = || format!(r#"{{"pad":"{}"}}"#, "x".repeat(4096));

    for (case, with_dlq, want) in [
        ("no DLQ", false, reqwest::StatusCode::BAD_REQUEST),
        ("file DLQ", true, reqwest::StatusCode::OK),
    ] {
        let dir = tempfile::tempdir().expect("DLQ dir");
        let enqueue_dlq = dir.path().join("enqueue");
        let delivery_dlq = dir.path().join("delivery");
        let dlq_at = |path: &std::path::PathBuf| with_dlq.then_some(path.clone());

        let at_enqueue = http_answer(
            &kf,
            &topic,
            REFUSED_AT_ENQUEUE,
            dlq_at(&enqueue_dlq).as_deref(),
            true,
            record(),
        )
        .await;
        let at_delivery = http_answer(
            &kf,
            REFUSED_AT_DELIVERY,
            &[],
            dlq_at(&delivery_dlq).as_deref(),
            true,
            record(),
        )
        .await;
        let unheld_dlq = dir.path().join("unheld");
        let unheld = http_answer(
            &kf,
            &topic,
            REFUSED_AT_ENQUEUE,
            dlq_at(&unheld_dlq).as_deref(),
            false,
            record(),
        )
        .await;
        assert_eq!(unheld, want, "{case}: a listener answering at enqueue");
        assert_eq!(dead_letters(&unheld_dlq), usize::from(with_dlq), "{case}");

        assert_eq!(at_enqueue, want, "{case}: the enqueue-time answer moved");
        assert_eq!(
            at_delivery, at_enqueue,
            "{case}: a refusal on the delivery report is answered differently"
        );
        let want_letters = usize::from(with_dlq);
        assert_eq!(dead_letters(&enqueue_dlq), want_letters, "{case}: enqueue");
        assert_eq!(
            dead_letters(&delivery_dlq),
            want_letters,
            "{case}: delivery"
        );
    }
}

/// A broker's size refusal fails the whole batch librdkafka sent, so each
/// record is sent again alone: the one still refused is rejected once, and the
/// records batched with it are delivered.
#[tokio::test]
async fn only_the_record_over_the_broker_limit_is_refused() {
    use dfe_receiver::config::SharedConfig;
    use dfe_receiver::pipeline::PipelineState;

    let Some((_broker, kf)) = kafka_backend().await else {
        return;
    };
    let topic = test_topic("size-refused");
    create_topic(&kf, &topic, &[("max.message.bytes", "1024")]).await;
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    let oversized = || Bytes::from(format!(r#"{{"pad":"{}"}}"#, "x".repeat(4096)));

    // A held request is answered for each record.
    let state = PipelineState::new(
        SharedConfig::new(bus_to(&kf, &topic, &[], None)),
        CancellationToken::new(),
    )
    .await
    .expect("pipeline init");
    let acks = state.acks(
        "http",
        scalo::transport::AcknowledgementsConfig::default(),
        Some(Duration::from_secs(30)),
    );
    let outcome = state
        .process_reserved(
            state.reservation(),
            vec![Bytes::from_static(br#"{"n":1}"#), oversized()],
            &acks,
            None,
            &crate::common::http_ingest(),
        )
        .await;
    assert_eq!(outcome.rejected, 1, "{outcome:?}");
    assert!(outcome.unavailable.is_none(), "{outcome:?}");

    // A record answered at enqueue has only the DLQ.
    let dir = tempfile::tempdir().expect("DLQ dir");
    let uncompressed = bus_to(&kf, &topic, &[], None).kafka;
    let sink = KafkaSink::new(&uncompressed, None)
        .expect("KafkaSink creation failed")
        .with_rejects(file_rejects(dir.path()));
    sink.send(&topic, Bytes::from_static(br#"{"n":2}"#))
        .await
        .expect("the record that fits is queued");
    sink.send(&topic, oversized())
        .await
        .expect("the producer takes the oversized record");
    sink.flush().await.expect("every record settles");

    assert_eq!(dead_letters(dir.path()), 1);
    let mut delivered = Vec::new();
    while let Some(payload) = kafka_consume_next(&consumer, Duration::from_secs(10)).await {
        delivered.push(String::from_utf8(payload).expect("UTF-8 record"));
    }
    assert_eq!(delivered.len(), 2, "{delivered:?}");
    assert!(
        delivered.iter().all(|r| r.contains(r#""n":"#)),
        "{delivered:?}"
    );
}

/// A recorder summing every series of one counter, whatever its labels.
struct CounterTotal {
    name: &'static str,
    total: Arc<std::sync::atomic::AtomicU64>,
}

impl CounterTotal {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            total: Arc::default(),
        }
    }

    fn get(&self) -> u64 {
        self.total.load(std::sync::atomic::Ordering::Relaxed)
    }
}

struct Adds(Arc<std::sync::atomic::AtomicU64>);

impl metrics::CounterFn for Adds {
    fn increment(&self, value: u64) {
        self.0
            .fetch_add(value, std::sync::atomic::Ordering::Relaxed);
    }

    fn absolute(&self, _: u64) {}
}

impl metrics::Recorder for CounterTotal {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        if key.name() == self.name {
            metrics::Counter::from_arc(Arc::new(Adds(Arc::clone(&self.total))))
        } else {
            metrics::Counter::noop()
        }
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

/// A record refused for good adds no usage, whether it was dropped or
/// dead-lettered, on its delivery report as at enqueue.
#[tokio::test]
async fn a_record_refused_for_good_counts_no_usage() {
    use dfe_receiver::config::SharedConfig;
    use dfe_receiver::pipeline::PipelineState;

    let Some((_broker, kf)) = kafka_backend().await else {
        return;
    };
    let topic = test_topic("refused-usage");
    create_topic(&kf, &topic, &[]).await;
    let small = Bytes::from_static(br#"{"n":1}"#);
    let oversized = Bytes::from(format!(r#"{{"pad":"{}"}}"#, "x".repeat(4096)));
    let at_delivery = (REFUSED_AT_DELIVERY, &[][..], &small);
    let at_enqueue = (topic.as_str(), REFUSED_AT_ENQUEUE, &oversized);

    for (case, (to, overrides, record), with_dlq, held, want) in [
        (
            "taken",
            (topic.as_str(), &[][..], &small),
            false,
            true,
            (1, 0, small.len()),
        ),
        ("dropped at enqueue", at_enqueue, false, true, (0, 1, 0)),
        ("dropped at delivery", at_delivery, false, true, (0, 1, 0)),
        (
            "dead-lettered at enqueue",
            at_enqueue,
            true,
            true,
            (1, 0, 0),
        ),
        (
            "dead-lettered at delivery",
            at_delivery,
            true,
            true,
            (1, 0, 0),
        ),
        ("unheld, dropped", at_enqueue, false, false, (0, 1, 0)),
        ("unheld, dead-lettered", at_enqueue, true, false, (1, 0, 0)),
    ] {
        let dir = tempfile::tempdir().expect("DLQ dir");
        let usage = CounterTotal::new("usage_ingested_bytes_total");
        let _local = metrics::set_default_local_recorder(&usage);
        let mut config = bus_to(&kf, to, overrides, with_dlq.then_some(dir.path()));
        config.server.acknowledgements.enabled = held;
        let state = PipelineState::new(SharedConfig::new(config), CancellationToken::new())
            .await
            .expect("pipeline init");
        let records = std::slice::from_ref(record);
        let ingest = crate::common::http_ingest();

        let outcome = if held {
            let acks = state.acks(
                "http",
                scalo::transport::AcknowledgementsConfig::default(),
                Some(Duration::from_secs(30)),
            );
            state
                .process_reserved(state.reservation(), records.to_vec(), &acks, None, &ingest)
                .await
        } else {
            state.process_batch(records, &ingest).await
        };

        assert_eq!(
            (outcome.accepted, outcome.rejected, usage.get() as usize),
            want,
            "{case}: (accepted, rejected, usage bytes) from {outcome:?}"
        );
    }
}

/// A record answered at enqueue that the broker refuses on its delivery report
/// is dead-lettered: its sender holds no copy. One the DLQ refuses is kept until
/// the DLQ takes it, and other records are still delivered.
#[tokio::test]
async fn a_record_refused_after_its_answer_is_dead_lettered() {
    use dfe_receiver::config::SharedConfig;
    use dfe_receiver::pipeline::PipelineState;

    let Some((_broker, kf)) = kafka_backend().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("DLQ dir");
    let mut config = bus_to(&kf, REFUSED_AT_DELIVERY, &[], Some(dir.path()));
    config.server.acknowledgements.enabled = false;
    let state = PipelineState::new(SharedConfig::new(config), CancellationToken::new())
        .await
        .expect("pipeline init");

    let outcome = state
        .process_batch(
            &[Bytes::from_static(br#"{"n":1}"#)],
            &crate::common::http_ingest(),
        )
        .await;
    assert_eq!(outcome.accepted, 1, "{outcome:?}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while dead_letters(dir.path()) == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(dead_letters(dir.path()), 1, "the record was dropped");

    let refusing = tempfile::tempdir().expect("DLQ dir");
    let rejects = file_rejects(refusing.path());
    let service_dir = refusing.path().join("receiver");
    let _ = std::fs::remove_dir_all(&service_dir);
    std::fs::write(&service_dir, b"not a directory").expect("block the DLQ");
    let sink = make_sink(&kf).with_rejects(rejects);
    let record = Bytes::from_static(br#"{"n":2}"#);
    sink.send(REFUSED_AT_DELIVERY, record)
        .await
        .expect("queued");
    assert!(sink.flush().await.is_err(), "the DLQ holds no copy");
    assert_eq!(sink.outstanding(), 1, "the refused record was let go");

    let topic = test_topic("beside");
    create_topic(&kf, &topic, &[]).await;
    sink.send(&topic, Bytes::from_static(br#"{"n":3}"#))
        .await
        .expect("queued");
    let wait = Duration::from_secs(30);
    assert!(
        crate::common::eventually(wait, || sink.outstanding() == 1).await,
        "a record behind the refused one was not delivered"
    );

    std::fs::remove_file(&service_dir).expect("unblock the DLQ");
    // The writer never makes a missing directory again: its volume may be unmounted.
    std::fs::create_dir(&service_dir).expect("restore the DLQ directory");
    assert!(
        crate::common::eventually(wait, || sink.outstanding() == 0).await,
        "the DLQ came back and the record is still waiting"
    );
    assert_eq!(dead_letters(refusing.path()), 1);
}

/// A flush that times out with messages in flight must return `Err`.
///
/// `PipelineOrchestrator::run` gates its shutdown handling on
/// `if let Err(e) = kafka.flush().await`. An `error!` line plus `Ok(())`
/// leaves that branch unreachable however many messages are stranded, and the
/// process exits reporting a clean shutdown while losing every undelivered
/// record.
///
/// No broker and no Docker needed, deliberately: librdkafka accepts produce
/// calls into its local queue whether or not a broker is reachable, so an
/// unroutable address leaves messages in flight -- and this rule has to hold
/// in the configuration where container tests skip.
///
/// Takes as long as `KafkaSink::flush` waits: the profile's
/// `message.timeout.ms` is longer than that, so the records are still queued
/// when the flush gives up.
#[tokio::test]
async fn test_kafka_sink_flush_timeout_is_an_error_not_a_clean_shutdown() {
    use dfe_receiver::config::KafkaConfig;

    // TEST-NET-1 (RFC 5737), reserved for documentation -- never routable.
    let cfg = KafkaConfig {
        brokers: vec!["192.0.2.1:9092".to_string()],
        ..KafkaConfig::default()
    };
    let sink = KafkaSink::new(&cfg, None).expect("producer construction is local-only");

    sink.send("unreachable-topic", Bytes::from(r#"{"stranded":true}"#))
        .await
        .expect("librdkafka queues locally regardless of broker reachability");

    let result = sink.flush().await;
    assert!(
        result.is_err(),
        "flush reported success with messages still in flight -- the \
         orchestrator's shutdown-flush check cannot fire and the records are \
         lost silently"
    );
    assert!(
        !sink.is_healthy(),
        "a sink that could not flush must not report healthy"
    );
}

/// A record to a topic the broker does not serve yet stays spooled and lands
/// once the topic exists: a topic that is new, or not yet propagated, is
/// never taken as gone for good.
#[tokio::test]
async fn a_spooled_record_to_a_topic_not_yet_served_lands_once_it_is() {
    let Some((_broker, kf)) = kafka_backend().await else {
        return;
    };
    let topic = test_topic("not-yet");
    let dir = tempfile::tempdir().expect("spool dir");
    let dlq_dir = dir.path().join("dlq");
    spool_records(dir.path(), &[(topic.as_str(), r#"{"seq":0}"#.to_string())]).await;

    let mut cfg = kf.to_receiver_kafka_config();
    for (key, value) in MISSING_FOR_GOOD_AFTER_A_SECOND {
        cfg.librdkafka_overrides
            .insert((*key).to_string(), (*value).to_string());
    }
    let sink = Arc::new(KafkaSink::new(&cfg, None).expect("KafkaSink creation failed"));
    let spool = TieredSink::new(
        ScaloSinkAdapter::new(Arc::clone(&sink), file_rejects(&dlq_dir)),
        kafka_spool(dir.path()),
    )
    .await
    .expect("the spool reopens");

    // Past the producer's propagation window, so the topic reads as missing.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !sink.topic_unserved(&topic) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        sink.topic_unserved(&topic),
        "the missing topic never failed a delivery"
    );
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    create_topic(&kf, &topic, &[]).await;

    let landed = kafka_consume_next(&consumer, Duration::from_secs(60)).await;
    let left = spool.spool_len().await;
    spool.shutdown().await;
    let letters = dead_letter_text(&dlq_dir);
    assert_eq!(letters, "", "the record was dead-lettered");
    let landed = landed.unwrap_or_else(|| panic!("the record never landed, {left} still spooled"));
    let record: serde_json::Value = serde_json::from_slice(&landed).expect("JSON record");
    assert_eq!(record["seq"], 0, "{record}");
}

/// A record answered at enqueue to a topic the broker does not serve yet is
/// queued again until the topic exists, since its sender holds no copy.
#[tokio::test]
async fn an_answered_record_to_a_topic_not_yet_served_lands_once_it_is() {
    let Some((_broker, kf)) = kafka_backend().await else {
        return;
    };
    let topic = test_topic("answered-not-yet");
    let mut cfg = kf.to_receiver_kafka_config();
    for (key, value) in MISSING_FOR_GOOD_AFTER_A_SECOND {
        cfg.librdkafka_overrides
            .insert((*key).to_string(), (*value).to_string());
    }
    let sink = KafkaSink::new(&cfg, None).expect("KafkaSink creation failed");
    sink.send(&topic, Bytes::from_static(br#"{"seq":0}"#))
        .await
        .expect("librdkafka queues the record");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !sink.topic_unserved(&topic) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        sink.topic_unserved(&topic),
        "the missing topic never failed a delivery"
    );
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    create_topic(&kf, &topic, &[]).await;

    let landed = kafka_consume_next(&consumer, Duration::from_secs(60))
        .await
        .expect("the record never landed");
    let record: serde_json::Value = serde_json::from_slice(&landed).expect("JSON record");
    assert_eq!(record["seq"], 0, "{record}");
}
