// Project:   dfe-receiver
// File:      tests/integration/protocol_kafka_roundtrip.rs
// Purpose:   End-to-end protocol -> receiver -> Kafka roundtrip tests
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! End-to-end tests that exercise the full path from an external protocol
//! client (Prometheus RW, Splunk HEC) through the receiver to Kafka, using
//! the run's shared Kafka broker.
//!
//! For OTLP, see `otlp.rs` (the existing tests already cover OTLP->pipeline).
//! Adding Kafka to every handler test would multiply test time; instead we
//! cover the representative cases here and rely on the unit+convert tests
//! for protocol-specific details.
//!
//! Containers are auto-stopped when the test function returns.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dfe_receiver::config::AuthMode;
use dfe_receiver::config::{Config, SharedConfig};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::prometheus_rw::PrometheusRwHandler;
use dfe_receiver::server::prometheus_rw::convert::PrometheusRwMode;
use dfe_receiver::server::prometheus_rw::proto;
use dfe_receiver::server::splunk_hec::SplunkHecHandler;
use dfe_receiver::server::traits::ProtocolHandler;
use dfe_receiver::server::webhook::WebhookHandler;
use prost::Message;
use tokio_util::sync::CancellationToken;

use crate::common::{create_topic, kafka_backend, kafka_consume_next, kafka_consumer, test_topic};

/// Build a config wired to route via Kafka (rather than the in-memory loader).
fn kafka_config(kf: &crate::common::KafkaTestConfig, topic: &str) -> Config {
    let mut config = crate::common::config();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.server.auth.mode = AuthMode::None;

    config.kafka = kf.to_receiver_kafka_config();
    config.destinations.default = "kafka".into();
    // Route all traffic to the test topic (no _land suffix by overriding default_source)
    config.routing.default_source = topic.trim_end_matches("_land").to_string();
    config.routing.topic_suffix = "_land".to_string();
    if !topic.ends_with("_land") {
        // Use an empty suffix so the topic name is verbatim
        config.routing.topic_suffix = String::new();
        config.routing.default_source = topic.to_string();
    }

    config
}

// =========================================================================
// Prometheus Remote Write -> Kafka
// =========================================================================

#[tokio::test]
async fn test_prometheus_rw_to_kafka_roundtrip() {
    let Some((_handle, kf)) = kafka_backend().await else {
        eprintln!("Skipping: no Kafka backend available");
        return;
    };

    let topic = test_topic("promrw");
    create_topic(&kf, &topic, &[]).await;
    let mut config = kafka_config(&kf, &topic);
    config.prometheus_rw.enabled = true;
    config.prometheus_rw.bind_address = "127.0.0.1:0".to_string();
    config.prometheus_rw.mode = PrometheusRwMode::Native;
    config.prometheus_rw.auth.mode = AuthMode::None;

    // Subscribe BEFORE sending
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Start receiver
    let metrics = Arc::new(Metrics::default());
    let shutdown = CancellationToken::new();
    let pipeline = Arc::new(
        PipelineState::new(
            SharedConfig::new(config.clone()),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("pipeline init"),
    );
    let handler = PrometheusRwHandler::new(config.prometheus_rw.clone(), pipeline, metrics.clone());
    let bound = handler.bound_addr();
    let handler_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(handler_shutdown).await });
    let rw = crate::common::bound_addr("remote write", &bound, &mut task).await;

    // Build a valid Prometheus RW WriteRequest
    let request = proto::WriteRequest {
        timeseries: vec![proto::TimeSeries {
            labels: vec![
                proto::Label {
                    name: "__name__".to_string(),
                    value: "cpu_usage".to_string(),
                },
                proto::Label {
                    name: "host".to_string(),
                    value: "server-1".to_string(),
                },
            ],
            samples: vec![proto::Sample {
                value: 42.5,
                timestamp: 1_771_459_200_000,
            }],
            exemplars: vec![],
            histograms: vec![],
        }],
        metadata: vec![],
    };

    let encoded = request.encode_to_vec();
    let compressed = snap::raw::Encoder::new().compress_vec(&encoded).unwrap();

    // POST to receiver
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{rw}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .header("X-Prometheus-Remote-Write-Version", "0.1.0")
        .body(compressed)
        .send()
        .await
        .expect("POST failed");
    assert!(
        resp.status().is_success(),
        "receiver rejected: {}",
        resp.status()
    );

    // Verify message arrived on Kafka topic
    let received = kafka_consume_next(&consumer, Duration::from_secs(30))
        .await
        .expect("no message arrived on Kafka topic");

    // The message should be a JSON representation of the metric
    let json_text = String::from_utf8_lossy(&received);
    assert!(
        json_text.contains("cpu_usage"),
        "expected metric name in payload: {json_text}"
    );

    shutdown.cancel();
}

// =========================================================================
// Splunk HEC -> Kafka
// =========================================================================

#[tokio::test]
async fn test_splunk_hec_to_kafka_roundtrip() {
    let Some((_handle, kf)) = kafka_backend().await else {
        eprintln!("Skipping: no Kafka backend available");
        return;
    };

    let topic = test_topic("hec");
    create_topic(&kf, &topic, &[]).await;
    let mut config = kafka_config(&kf, &topic);
    config.splunk_hec.enabled = true;
    config.splunk_hec.bind_address = "127.0.0.1:0".to_string();
    config.splunk_hec.auth.mode = AuthMode::None;

    // Subscribe to Kafka
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Start HEC handler
    let metrics = Arc::new(Metrics::default());
    let shutdown = CancellationToken::new();
    let pipeline = Arc::new(
        PipelineState::new(
            SharedConfig::new(config.clone()),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("pipeline init"),
    );
    let handler = SplunkHecHandler::new(
        config.splunk_hec.clone(),
        config.raw_capture_for(&config.splunk_hec.raw_capture),
        pipeline,
        metrics.clone(),
    );
    let bound = handler.bound_addr();
    let handler_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(handler_shutdown).await });
    let hec = crate::common::bound_addr("HEC", &bound, &mut task).await;

    // Send an HEC event
    let event = serde_json::json!({
        "event": {"message": "test event", "level": "info"},
        "source": "test-source",
        "sourcetype": "test:type",
    });
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{hec}/services/collector/event"))
        .header("Content-Type", "application/json")
        .body(event.to_string())
        .send()
        .await
        .expect("POST failed");
    assert!(
        resp.status().is_success(),
        "HEC rejected: {}",
        resp.status()
    );

    // Verify Kafka delivery
    let received = kafka_consume_next(&consumer, Duration::from_secs(30))
        .await
        .expect("no message arrived on Kafka topic");
    let text = String::from_utf8_lossy(&received);
    assert!(text.contains("test event"), "payload mismatch: {text}");

    shutdown.cancel();
}

// =========================================================================
// Webhook -> Kafka
// =========================================================================

/// The captured runZero alert-rule webhook, delivered in `header` mode (the
/// only mode runZero can drive: its webhook channel carries a URL and static
/// headers, nothing signed), lands on the caller's topic stamped with
/// `_source` and `_timestamp_receiver`.
#[tokio::test]
async fn test_webhook_to_kafka_roundtrip() {
    use std::io::Write;

    use dfe_receiver::config::{
        WebhookAuthConfig, WebhookAuthMode, WebhookBody, WebhookCallerConfig,
    };

    let Some((_handle, kf)) = kafka_backend().await else {
        eprintln!("Skipping: no Kafka backend available");
        return;
    };

    // The fixture: method, headers (secret redacted) and the body as posted.
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/webhook/runzero-alert.json"))
            .expect("fixture parses");
    assert_eq!(fixture["method"], "POST");
    assert_eq!(fixture["path"], "/webhook/runzero");
    // Over several lines, and it lands on one.
    let body = serde_json::to_vec_pretty(&fixture["body"]).unwrap();

    // The caller's secret lives in a file, as a mounted Secret would.
    let mut secret_file = tempfile::NamedTempFile::new().unwrap();
    writeln!(secret_file, "runzero-webhook-shared-secret").unwrap();
    secret_file.flush().unwrap();

    // The caller's topic is fixed by config and carries no suffix.
    let topic = test_topic("webhook");
    create_topic(&kf, &topic, &[]).await;
    let mut config = kafka_config(&kf, &topic);
    config.webhook.enabled = true;
    config.webhook.bind_address = Some("127.0.0.1:0".to_string());
    config.webhook.callers = vec![WebhookCallerConfig {
        name: "runzero".to_string(),
        topic: topic.clone(),
        auth: WebhookAuthConfig {
            mode: WebhookAuthMode::Header,
            secret_source: format!("file:{}", secret_file.path().display()),
            refresh_interval_secs: 0,
            header: "x-webhook-secret".to_string(),
            ..WebhookAuthConfig::default()
        },
        body: WebhookBody::Single,
        filter: String::new(),
    }];
    // The caller's name is its credential id, bound here to one org.
    config.ingest_bindings.credentials.insert(
        "runzero".to_string(),
        dfe_receiver::config::OrgBinding {
            orgs: vec!["acme".to_string()],
            default_org: None,
            relay: None,
        },
    );

    // Subscribe BEFORE sending
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_secs(1)).await;

    let metrics = Arc::new(Metrics::default());
    let shutdown = CancellationToken::new();
    let pipeline = Arc::new(
        PipelineState::new(
            SharedConfig::new(config.clone()),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("pipeline init"),
    );
    let handler = WebhookHandler::new(config, pipeline, metrics.clone());
    let bound = handler.bound_addr();
    let handler_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(handler_shutdown).await });
    let webhook = crate::common::bound_addr("webhook", &bound, &mut task).await;

    // Replay the capture: runZero's headers, the shared secret in place of
    // the redacted value.
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{webhook}/webhook/runzero"))
        .header("content-type", "application/json")
        .header(
            "user-agent",
            fixture["headers"]["user-agent"].as_str().unwrap(),
        )
        .header("accept-encoding", "gzip")
        .header("x-webhook-secret", "runzero-webhook-shared-secret")
        .body(body.clone())
        .send()
        .await
        .expect("POST failed");
    assert_eq!(
        resp.status(),
        200,
        "webhook rejected: {}",
        resp.text().await.unwrap()
    );

    let received = kafka_consume_next(&consumer, Duration::from_secs(30))
        .await
        .expect("no message arrived on the caller's topic");
    assert!(!received.contains(&b'\n'), "over several lines");
    let record: serde_json::Value =
        serde_json::from_slice(&received).expect("the record on Kafka is JSON");
    assert_eq!(record["_source"], "runzero", "record: {record}");
    assert_eq!(record["_org_id"], "acme", "record: {record}");
    assert!(
        record["_timestamp_received"].is_u64(),
        "record must carry the receiver timestamp: {record}"
    );
    assert!(
        record.get("_timestamp_receiver").is_none(),
        "record: {record}"
    );
    assert_eq!(
        record["text"], fixture["body"]["text"],
        "the product's fields must arrive untouched: {record}"
    );

    shutdown.cancel();
}

// =========================================================================
// Bodies of good and bad records -> Kafka and the DLQ
// =========================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Listener {
    Ingest,
    /// A webhook caller in `body: array` mode.
    Webhook,
}

/// The DLQ a row's receiver writes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Letters {
    /// A Kafka topic of its own.
    Topic,
    /// The same topic, created once the sender has its first answer.
    LateTopic,
    Off,
}

/// Whether the listener holds its answer until the broker confirms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    Held,
    AtEnqueue,
}

/// One body, and what becomes of it. A good record has an `n`.
struct Row {
    case: &'static str,
    to: (Listener, Answer, Letters),
    body: String,
    /// The answer the sender gets before a 200, if any.
    refusal: Option<u16>,
    /// Whether it ever gets the 200.
    taken: bool,
    /// The `n` of each record on the topic.
    stored: &'static [u64],
    /// Each dead letter's bytes and the start of its reason.
    dead: Vec<(String, &'static str)>,
    dropped: u64,
}

const NOT_JSON: &str = "invalid JSON";
const NOT_AN_OBJECT: &str = "record_not_an_object";
const NO_N: &str = "missing required field: n";
const TOO_DEEP: &str = "payload nesting exceeds the maximum parse depth of 64";

/// The record a row's sender posts last, to mark the end of the topic.
const LAST: u64 = 99;

/// The records a topic holds, read to its end.
async fn topic_records(kf: &crate::common::KafkaTestConfig, topic: &str) -> Vec<Vec<u8>> {
    use rdkafka::consumer::Consumer;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};

    let consumer = kafka_consumer(kf, topic).expect("consumer setup");
    // The broker call blocks, and every row shares this runtime.
    let asked = topic.to_string();
    let (consumer, end) = tokio::task::spawn_blocking(move || {
        // A topic just created has no leader for a moment.
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            match consumer.fetch_watermarks(&asked, 0, Duration::from_secs(10)) {
                Ok((_, end)) => break (consumer, end),
                Err(KafkaError::MetadataFetch(RDKafkaErrorCode::UnknownPartition))
                    if Instant::now() < until =>
                {
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(error) => panic!("the end of {asked}: {error}"),
            }
        }
    })
    .await
    .expect("watermark task");
    let mut records = Vec::new();
    for read in 0..end {
        let record = kafka_consume_next(&consumer, Duration::from_secs(30))
            .await
            .unwrap_or_else(|| panic!("{read} of {end} records on {topic}"));
        records.push(record);
    }
    records
}

async fn check_row(kf: Arc<crate::common::KafkaTestConfig>, row: Row) {
    use std::io::Write;

    use dfe_receiver::config::{
        WebhookAuthConfig, WebhookAuthMode, WebhookBody, WebhookCallerConfig,
    };
    use dfe_receiver::server::http::HttpHandler;

    const SECRET: &str = "bulk-webhook-shared-secret";

    let case = row.case;
    let (listener, answer, letters) = row.to;
    let (topic, dlq_topic) = (test_topic("mixed"), test_topic("mixed-dlq"));
    create_topic(&kf, &topic, &[("max.message.bytes", "2048")]).await;
    if letters == Letters::Topic {
        create_topic(&kf, &dlq_topic, &[]).await;
    }

    let mut config = kafka_config(&kf, &topic);
    // Compressed, the padding would fit under the topic's limit.
    config
        .kafka
        .librdkafka_overrides
        .insert("compression.type".to_string(), "none".to_string());
    config.validation.required_fields = vec!["n".to_string()];
    // The refusal it asks for is not to be had beside a record that was taken.
    config.validation.dlq_on_invalid = false;
    config.routing.dlq.enabled = letters != Letters::Off;
    config.routing.dlq.mode = "kafka_only".to_string();
    config.routing.dlq.topic.clone_from(&dlq_topic);
    config.routing.dlq.kafka_send_timeout_ms = Some(3_000);
    config.server.acknowledgements.enabled = answer == Answer::Held;
    config.webhook.acknowledgements.enabled = answer == Answer::Held;
    let mut secret_file = tempfile::NamedTempFile::new().unwrap();
    writeln!(secret_file, "{SECRET}").unwrap();
    secret_file.flush().unwrap();
    if listener == Listener::Webhook {
        config.webhook.enabled = true;
        config.webhook.bind_address = Some("127.0.0.1:0".to_string());
        config.webhook.callers = vec![WebhookCallerConfig {
            name: "bulk".to_string(),
            topic: topic.clone(),
            auth: WebhookAuthConfig {
                mode: WebhookAuthMode::Header,
                secret_source: format!("file:{}", secret_file.path().display()),
                refresh_interval_secs: 0,
                header: "x-webhook-secret".to_string(),
                ..WebhookAuthConfig::default()
            },
            body: WebhookBody::Array,
            filter: String::new(),
        }];
    }

    let metrics = Arc::new(Metrics::default());
    let shutdown = CancellationToken::new();
    let pipeline = Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("pipeline init"),
    );
    let stop = shutdown.clone();
    let (bound, mut task, path) = match listener {
        Listener::Ingest => {
            let bind = config.server.bind_address.clone();
            let handler = HttpHandler::new(bind, pipeline, metrics.clone());
            let bound = handler.bound_addr();
            let task = tokio::spawn(async move { handler.start(stop).await });
            (bound, task, "ingest")
        }
        Listener::Webhook => {
            let handler = WebhookHandler::new(config, pipeline, metrics.clone());
            let bound = handler.bound_addr();
            let task = tokio::spawn(async move { handler.start(stop).await });
            (bound, task, "webhook/bulk")
        }
    };
    let addr = crate::common::bound_addr(case, &bound, &mut task).await;

    let client = reqwest::Client::new();
    let post = |body: String| {
        let request = client
            .post(format!("http://{addr}/{path}"))
            .header("content-type", "application/json")
            .header("x-webhook-secret", SECRET)
            .body(body);
        async move {
            let answer = request.send().await.expect("POST failed");
            (answer.status().as_u16(), answer.text().await.unwrap())
        }
    };

    // The sender posts the body again on any answer but a 200, and gives up in time.
    let tries = if letters == Letters::LateTopic { 10 } else { 2 };
    let mut taken = false;
    for attempt in 0..tries {
        let (status, text) = post(row.body.clone()).await;
        if status == 200 {
            assert!(
                attempt > 0 || row.refusal.is_none(),
                "{case}: taken at once"
            );
            taken = true;
            break;
        }
        assert_eq!(Some(status), row.refusal, "{case}: {text}");
        if status == 400 {
            assert!(text.contains(NOT_AN_OBJECT), "{case}: {text}");
        }
        if letters == Letters::LateTopic {
            create_topic(&kf, &dlq_topic, &[]).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    assert_eq!(taken, row.taken, "{case}");
    assert_eq!(metrics.get_records_dropped(), row.dropped, "{case}");

    // What the DLQ holds the moment the sender has its answer.
    let mut dead = Vec::new();
    if letters != Letters::Off {
        for written in topic_records(&kf, &dlq_topic).await {
            let entry: scalo::dlq::DlqEntry =
                serde_json::from_slice(&written).expect("a DLQ entry");
            let record = String::from_utf8(entry.payload).expect("the record's bytes");
            dead.push((record, entry.reason));
        }
    }
    assert_eq!(dead.len(), row.dead.len(), "{case}: {dead:?}");
    for ((record, reason), (want, why)) in dead.iter().zip(&row.dead) {
        assert_eq!(record, want, "{case}");
        assert!(reason.starts_with(why), "{case}: {record}: {reason}");
    }

    // Behind a last record on the one partition, the topic holds nothing more of the body.
    let last = format!(r#"[{{"n":{LAST}}}]"#);
    assert_eq!(post(last).await.0, 200, "{case}: the last record");
    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    let mut stored = Vec::new();
    loop {
        let landed = kafka_consume_next(&consumer, Duration::from_secs(30))
            .await
            .unwrap_or_else(|| panic!("{case}: only {stored:?} on the topic"));
        assert!(
            !landed.contains(&b'\n') && !landed.contains(&b'\r'),
            "{case}: over several lines"
        );
        let record: serde_json::Value = serde_json::from_slice(&landed).expect("JSON record");
        assert_eq!(record["_org_id"], "default", "{case}: {record}");
        match record["n"].as_u64().expect("a good record") {
            LAST => break,
            n => stored.push(n),
        }
    }
    stored.sort_unstable();
    // A 503 has the sender post the good records again, and each time they land.
    if row.refusal == Some(503) {
        stored.dedup();
    }
    assert_eq!(stored, row.stored, "{case}");

    shutdown.cancel();
}

/// A body of several records gets one answer. With a good record in it that is
/// a 200, its good records are on the topic once, and each bad one is in the
/// DLQ, or counted as dropped where there is none. With none it is a 400, and
/// nothing is kept.
#[tokio::test]
async fn a_body_of_good_and_bad_records_gets_one_answer() {
    use Answer::{AtEnqueue, Held};
    use Letters::{LateTopic, Off, Topic};
    use Listener::{Ingest, Webhook};

    let Some((_handle, kf)) = kafka_backend().await else {
        eprintln!("Skipping: no Kafka backend available");
        return;
    };
    let kf = Arc::new(kf);

    let deep = format!("{{\"n\":{}1{}}}", "[".repeat(64), "]".repeat(64));
    let oversize = format!(r#"{{"n":7,"pad":"{}"}}"#, "x".repeat(4096));
    let lines = || {
        let body = "{\"n\":2\n5\n{\"n\":1}\n{\"m\":0}\n{\"n\":3}\n{\"n\":4}{\"n\":5}";
        format!("{body}\n{deep}")
    };
    let dead_lines = || {
        vec![
            ("{\"n\":2".to_string(), NOT_JSON),
            ("5".to_string(), NOT_AN_OBJECT),
            ("{\"m\":0}".to_string(), NO_N),
            ("{\"n\":4}{\"n\":5}".to_string(), NOT_JSON),
            (deep.clone(), TOO_DEEP),
        ]
    };
    let array = || "[\"x\",{\r\n\"n\":\n1},{\"m\":0},{\"n\":3},[7]]".to_string();
    let dead_array = || {
        vec![
            ("\"x\"".to_string(), NOT_AN_OBJECT),
            ("{\"m\":0}".to_string(), NO_N),
            ("[7]".to_string(), NOT_AN_OBJECT),
        ]
    };
    let mixed = |case, to, body, dead| Row {
        case,
        to,
        body,
        refusal: None,
        taken: true,
        stored: &[1, 3],
        dead,
        dropped: 0,
    };
    let all_bad = |case, to, body: &str| Row {
        refusal: Some(400),
        taken: false,
        stored: &[],
        ..mixed(case, to, body.to_string(), vec![])
    };

    let mut rows = tokio::task::JoinSet::new();
    for row in [
        mixed("lines", (Ingest, Held, Topic), lines(), dead_lines()),
        mixed(
            "lines at enqueue",
            (Ingest, AtEnqueue, Topic),
            lines(),
            dead_lines(),
        ),
        mixed("array", (Ingest, Held, Topic), array(), dead_array()),
        mixed(
            "events",
            (Ingest, Held, Topic),
            r#"{"events":[{"n":1},{"m":0},{"n":3}]}"#.to_string(),
            vec![("{\"m\":0}".to_string(), NO_N)],
        ),
        all_bad(
            "bad lines at enqueue",
            (Ingest, AtEnqueue, Topic),
            "5\n{\"n\":2\n{\"m\":0}",
        ),
        mixed("webhook", (Webhook, Held, Topic), array(), dead_array()),
        mixed(
            "webhook at enqueue",
            (Webhook, AtEnqueue, Topic),
            array(),
            dead_array(),
        ),
        all_bad("bad lines", (Ingest, Held, Topic), "5\n{\"n\":2\n{\"m\":0}"),
        all_bad("bad array", (Ingest, Held, Topic), r#"["x",{"m":0},[7]]"#),
        all_bad(
            "bad webhook",
            (Webhook, Held, Topic),
            r#"["x",{"m":0},[7]]"#,
        ),
        all_bad("bad webhook, no DLQ", (Webhook, Held, Off), "[5,6]"),
        Row {
            dropped: 5,
            ..mixed("lines, no DLQ", (Ingest, Held, Off), lines(), vec![])
        },
        Row {
            dropped: 3,
            ..mixed(
                "webhook at enqueue, no DLQ",
                (Webhook, AtEnqueue, Off),
                array(),
                vec![],
            )
        },
        Row {
            dropped: 1,
            ..mixed(
                "a record over the topic's limit, no DLQ",
                (Ingest, Held, Off),
                format!("{{\"n\":1}}\n{oversize}\n{{\"n\":3}}"),
                vec![],
            )
        },
        Row {
            refusal: Some(503),
            ..mixed(
                "lines, DLQ down",
                (Ingest, Held, LateTopic),
                lines(),
                dead_lines(),
            )
        },
        Row {
            refusal: Some(503),
            ..mixed(
                "lines at enqueue, DLQ down",
                (Ingest, AtEnqueue, LateTopic),
                lines(),
                dead_lines(),
            )
        },
        Row {
            refusal: Some(503),
            ..mixed(
                "webhook at enqueue, DLQ down",
                (Webhook, AtEnqueue, LateTopic),
                array(),
                dead_array(),
            )
        },
        Row {
            refusal: Some(503),
            ..mixed(
                "webhook, DLQ down",
                (Webhook, Held, LateTopic),
                array(),
                dead_array(),
            )
        },
    ] {
        rows.spawn(check_row(kf.clone(), row));
    }
    rows.join_all().await;
}

// =========================================================================
// HTTP ingest -> Kafka (validates the primary HTTP path with real Kafka)
// =========================================================================

#[tokio::test]
async fn test_http_to_kafka_roundtrip() {
    let Some((_handle, kf)) = kafka_backend().await else {
        eprintln!("Skipping: no Kafka backend available");
        return;
    };

    let topic = test_topic("http");
    create_topic(&kf, &topic, &[]).await;
    let config = kafka_config(&kf, &topic);

    let consumer = kafka_consumer(&kf, &topic).expect("consumer setup");
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Process payload directly through the pipeline (skipping the HTTP server
    // since we have no HTTP handler to spin up here easily -- the goal is
    // validating Kafka delivery, not HTTP parsing).
    let pipeline = Arc::new(
        PipelineState::new(
            SharedConfig::new(config),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("pipeline init"),
    );

    let payload = Bytes::from(r#"{"event":"http-to-kafka-test","id":42,"source":"integration"}"#);
    pipeline
        .process(payload.clone(), &crate::common::http_ingest())
        .await
        .expect("pipeline processing failed");

    // Verify Kafka delivery
    let received = kafka_consume_next(&consumer, Duration::from_secs(30))
        .await
        .expect("no message arrived on Kafka topic");
    let text = String::from_utf8_lossy(&received);
    assert!(
        text.contains("http-to-kafka-test"),
        "payload mismatch: {text}"
    );
}
