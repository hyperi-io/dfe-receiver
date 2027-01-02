// Project:   dfe-receiver
// File:      tests/integration/refused_records.rs
// Purpose:   What each listener tells its sender when a record is not taken
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What each listener tells its sender when the pipeline cannot take a record.
//!
//! Two failures stand in for the ones production sees:
//!
//! - [`refusing_bus`]: a bus that has stopped taking records. The broker is
//!   unroutable, librdkafka queues one record and refuses the rest, and the
//!   receiver's own queue is filled to one record short of its bound, so a
//!   request's first record is taken and every one after it is refused.
//! - [`pressured`]: a pipeline under memory pressure that the test lifts, for
//!   the listeners that hold a record and offer it again.
//!
//! Either way the sender must be told to retry, and a record the pipeline did
//! not take must never be answered as accepted.
//!
//! The refusing bus runs with acknowledgements off, the path that can take part
//! of a request; a held answer retries the whole request instead.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::large_futures)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use dfe_receiver::config::AuthMode;
use dfe_receiver::config::{
    BUS_DESTINATION, Config, DEFAULT_QUEUE_RECORDS, SharedConfig, WebhookAuthConfig,
    WebhookAuthMode, WebhookBody, WebhookCallerConfig,
};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::fluent::FluentHandler;
use dfe_receiver::server::gelf::GelfHandler;
use dfe_receiver::server::grpc::{GrpcVectorHandler, pb as grpc_pb};
use dfe_receiver::server::lumberjack::LumberjackHandler;
use dfe_receiver::server::prometheus_rw::{PrometheusRwHandler, proto as rw_proto};
use dfe_receiver::server::splunk_hec::SplunkHecHandler;
use dfe_receiver::server::syslog::SyslogHandler;
use dfe_receiver::server::traits::ProtocolHandler;
use dfe_receiver::server::webhook::WebhookHandler;
use prost::Message;
use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
use scalo::transport::grpc::GrpcTransport;
use scalo::transport::{AcknowledgementsConfig, TransportReceiver};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

/// TEST-NET-1 (RFC 5737): never routable, so no broker here takes a record.
const UNROUTABLE_BROKER: &str = "192.0.2.1:9092";

/// Bytes the pressure guard allows; reserving all of them puts it under
/// pressure.
const GUARD_LIMIT: u64 = 1_000_000;

/// How long a test waits for something it expects to happen.
const DEADLINE: Duration = Duration::from_secs(10);

/// How long a held record is watched to prove it was not let through.
const HELD_FOR: Duration = Duration::from_millis(400);

// ---------------------------------------------------------------------------
// Pipelines
// ---------------------------------------------------------------------------

/// Records the refusing bus's producer holds before it refuses the next.
const PRODUCER_HOLDS: u64 = 1;

/// A config routing every record to a bus that takes nothing.
fn bus_config() -> Config {
    let mut config = crate::common::config();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.server.auth.mode = AuthMode::None;
    config.destinations.default = BUS_DESTINATION.into();
    config.kafka.brokers = vec![UNROUTABLE_BROKER.to_string()];
    // librdkafka takes one record, then refuses the next with QueueFull.
    config.kafka.librdkafka_overrides.insert(
        "queue.buffering.max.messages".to_string(),
        PRODUCER_HOLDS.to_string(),
    );
    config.routing.dlq.enabled = false;
    answer_at_enqueue(&mut config);
    config
}

/// Turn every listener's acknowledgements off, so a record is answered once
/// queued and the buffer these tests fill exists.
fn answer_at_enqueue(config: &mut Config) {
    let off = AcknowledgementsConfig::new(false);
    config.server.acknowledgements = off;
    config.grpc.acknowledgements = off;
    #[cfg(feature = "otlp")]
    {
        config.otlp.acknowledgements = off;
    }
    config.lumberjack.acknowledgements = off;
    config.splunk_hec.acknowledgements = off;
    config.prometheus_rw.acknowledgements = off;
    config.fluent.acknowledgements = off;
    config.webhook.acknowledgements = off;
}

/// Build the pipeline for `config` and fill its queue to one record short of
/// its bound, so the next record is taken and every one after it is refused.
async fn refusing_bus(config: &Config) -> Arc<PipelineState> {
    let pipeline = pipeline_for(config).await;
    let gauge = Metrics::default();
    // The queue depth counts the record the producer holds as well as the buffer's.
    let room_for_one = (DEFAULT_QUEUE_RECORDS - 1) as u64 + PRODUCER_HOLDS;
    for _ in 0..=DEFAULT_QUEUE_RECORDS {
        pipeline.update_metrics(&gauge).await;
        if gauge.get_batch_queue_size() >= room_for_one {
            break;
        }
        pipeline
            .process(
                Bytes::from_static(br#"{"filler":true}"#),
                &crate::common::http_ingest(),
            )
            .await
            .expect("the queue still has room");
    }
    pipeline.update_metrics(&gauge).await;
    assert_eq!(
        gauge.get_batch_queue_size(),
        room_for_one,
        "the queue must have room for exactly one more record"
    );
    pipeline
}

/// A brokerless config that refuses, for good, any record without `must_have`.
fn requiring_config() -> Config {
    let mut config = crate::common::config();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.server.auth.mode = AuthMode::None;
    config.destinations.default = "loader".into();
    config.loader.transport = "memory".to_string();
    config.routing.dlq.enabled = false;
    config.validation.required_fields = vec!["must_have".to_string()];
    config.validation.dlq_on_invalid = false;
    config
}

/// Build the pipeline for `config`.
async fn pipeline_for(config: &Config) -> Arc<PipelineState> {
    Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("pipeline init"),
    )
}

/// A config delivering every record to the gRPC destination at `endpoint`.
fn delivering_config(endpoint: &str) -> Config {
    let mut config = crate::common::config();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.server.auth.mode = AuthMode::None;
    config.destinations.default = "loader".into();
    config.loader.transport = "grpc".to_string();
    config.loader.grpc_endpoint = Some(endpoint.to_string());
    config.routing.dlq.enabled = false;
    config
}

/// Build the pipeline for `config` with a guard of `limit_bytes` that counts only
/// its own reservations.
async fn guarded(config: &Config, limit_bytes: u64, pressure_threshold: f64) -> Arc<PipelineState> {
    let guard = MemoryGuard::with_usage_source(
        MemoryGuardConfig {
            limit_bytes,
            pressure_threshold,
            ..Default::default()
        },
        UsageSource::Reservations,
    );
    Arc::new(
        PipelineState::with_governor(
            SharedConfig::new(config.clone()),
            CancellationToken::new(),
            None,
            Some(Arc::new(guard)),
        )
        .await
        .expect("pipeline init"),
    )
}

/// Build the pipeline for `config` under memory pressure, which [`lift`] ends.
async fn pressured(config: &Config) -> Arc<PipelineState> {
    let pipeline = guarded(config, GUARD_LIMIT, 0.8).await;
    pipeline.memory_guard().add_bytes(GUARD_LIMIT);
    assert!(pipeline.should_apply_backpressure());
    pipeline
}

/// End the pressure [`pressured`] applied.
fn lift(pipeline: &PipelineState) {
    pipeline.memory_guard().release(GUARD_LIMIT);
    assert!(!pipeline.should_apply_backpressure());
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

/// Start `handler` and return the addresses its listeners bound, in the order
/// `listeners()` names them.
async fn serve<H: ProtocolHandler + 'static>(handler: H) -> (Vec<SocketAddr>, CancellationToken) {
    let name = handler.name();
    let listeners = handler.listeners();
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(token).await });
    let mut addrs = Vec::with_capacity(listeners.len());
    for bound in &listeners {
        addrs.push(crate::common::bound_addr(name, bound, &mut task).await);
    }
    (addrs, shutdown)
}

/// Wait until `done` holds, or fail the test at the deadline.
async fn wait_until(what: &str, done: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Whether a record containing `marker` reaches `destination` in time.
async fn delivered(destination: &GrpcTransport, marker: &str) -> bool {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while tokio::time::Instant::now() < deadline {
        if let Ok(batch) = destination.recv(100).await
            && batch
                .records
                .iter()
                .any(|r| String::from_utf8_lossy(&r.payload).contains(marker))
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

/// Read what the server sends until it closes the connection or goes quiet.
/// Returns the bytes and whether the server closed.
async fn read_until_closed(stream: &mut TcpStream) -> (Vec<u8>, bool) {
    let mut received = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        match tokio::time::timeout(Duration::from_secs(3), stream.read(&mut buf)).await {
            Ok(Ok(0) | Err(_)) => return (received, true),
            Ok(Ok(n)) => received.extend_from_slice(&buf[..n]),
            Err(_) => return (received, false),
        }
    }
}

fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<&str> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
}

// ---------------------------------------------------------------------------
// HTTP listeners
// ---------------------------------------------------------------------------

/// Splunk HEC answers 503 "Server is busy" (code 9) when part of a batch was
/// not taken, as Splunk does, never 200 "Success" once any one event landed.
#[tokio::test]
async fn hec_answers_busy_when_part_of_a_batch_is_not_taken() {
    let mut config = bus_config();
    config.splunk_hec.enabled = true;
    config.splunk_hec.bind_address = "127.0.0.1:0".to_string();
    config.splunk_hec.auth.mode = AuthMode::None;
    let pipeline = refusing_bus(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = SplunkHecHandler::new(
        config.splunk_hec.clone(),
        config.raw_capture_for(&config.splunk_hec.raw_capture),
        pipeline,
        metrics.clone(),
    );
    let (addrs, shutdown) = serve(handler).await;

    let resp = reqwest::Client::new()
        .post(format!("http://{}/services/collector/event", addrs[0]))
        .body(r#"{"event":"one"}{"event":"two"}{"event":"three"}"#)
        .send()
        .await
        .unwrap();

    let status = resp.status();
    let retry = retry_after(resp.headers()).map(str::to_string);
    let body: serde_json::Value = resp.json().await.unwrap();
    shutdown.cancel();

    assert_eq!(status, 503, "body: {body}");
    assert_eq!(body["code"], 9, "{body}");
    assert!(retry.is_some(), "a busy answer must carry Retry-After");
    assert_eq!(metrics.get_requests_success(), 0);
}

/// A raw HEC request the receiver could not place answers in HEC's own words
/// and nothing of the cause, so no receiver error text reaches the body.
#[tokio::test]
async fn hec_raw_refusal_carries_no_internal_detail() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = requiring_config();
    config.validation.dlq_on_invalid = true;
    config.routing.dlq.enabled = true;
    config.routing.dlq.mode = "file_only".to_string();
    config.routing.dlq.kafka_enabled = false;
    config.routing.dlq.file_path = dir.path().display().to_string();
    config.splunk_hec.enabled = true;
    config.splunk_hec.bind_address = "127.0.0.1:0".to_string();
    config.splunk_hec.auth.mode = AuthMode::None;
    let pipeline = pipeline_for(&config).await;
    // A plain file where the DLQ's folder was fails its writes, even as root.
    let service = dir.path().join("receiver");
    let _ = std::fs::remove_dir_all(&service);
    std::fs::write(&service, b"not a directory").unwrap();
    let metrics = Arc::new(Metrics::default());
    let handler = SplunkHecHandler::new(
        config.splunk_hec.clone(),
        config.raw_capture_for(&config.splunk_hec.raw_capture),
        pipeline,
        metrics.clone(),
    );
    let (addrs, shutdown) = serve(handler).await;

    let resp = reqwest::Client::new()
        .post(format!("http://{}/services/collector/raw", addrs[0]))
        .body("a raw line without the required field")
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    shutdown.cancel();

    let text = body["text"].as_str().unwrap_or_default();
    assert!(
        ["Server is busy", "Internal server error"].contains(&text),
        "the answer must be HEC's own wording and nothing of the cause: {body}"
    );
    assert_eq!(metrics.get_requests_success(), 0);
}

/// Prometheus Remote Write answers 503 when part of a write was not taken:
/// senders MUST retry a 5xx, so it never answers 204 once any sample landed.
#[tokio::test]
async fn remote_write_answers_503_when_part_of_a_write_is_not_taken() {
    let mut config = bus_config();
    config.prometheus_rw.enabled = true;
    config.prometheus_rw.bind_address = "127.0.0.1:0".to_string();
    config.prometheus_rw.auth.mode = AuthMode::None;
    let pipeline = refusing_bus(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = PrometheusRwHandler::new(config.prometheus_rw.clone(), pipeline, metrics.clone());
    let (addrs, shutdown) = serve(handler).await;

    let series = |name: &str| rw_proto::TimeSeries {
        labels: vec![rw_proto::Label {
            name: "__name__".to_string(),
            value: name.to_string(),
        }],
        samples: vec![rw_proto::Sample {
            value: 1.0,
            timestamp: 1_709_540_000_000,
        }],
        exemplars: vec![],
        histograms: vec![],
    };
    let request = rw_proto::WriteRequest {
        timeseries: vec![series("a"), series("b"), series("c")],
        metadata: vec![],
    };
    let body = snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .unwrap();

    let resp = reqwest::Client::new()
        .post(format!("http://{}/api/v1/write", addrs[0]))
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(body)
        .send()
        .await
        .unwrap();
    shutdown.cancel();

    assert_eq!(resp.status(), 503);
    assert!(retry_after(resp.headers()).is_some());
    assert_eq!(metrics.get_requests_success(), 0);
}

/// The webhook answers 503 when part of an array body was not taken, though
/// other records of it landed.
#[tokio::test]
async fn webhook_answers_503_when_part_of_a_body_is_not_taken() {
    const SECRET: &str = "a-static-shared-secret";
    let mut secret = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut secret, SECRET.as_bytes()).unwrap();

    let mut config = bus_config();
    config.webhook.enabled = true;
    config.webhook.bind_address = Some("127.0.0.1:0".to_string());
    config.webhook.callers = vec![WebhookCallerConfig {
        name: "bulk".to_string(),
        topic: "bulk_land".to_string(),
        auth: WebhookAuthConfig {
            mode: WebhookAuthMode::Header,
            secret_source: format!("file:{}", secret.path().display()),
            refresh_interval_secs: 0,
            header: "x-webhook-secret".to_string(),
            ..WebhookAuthConfig::default()
        },
        body: WebhookBody::Array,
        filter: String::new(),
    }];
    let pipeline = refusing_bus(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = WebhookHandler::new(config, pipeline, metrics.clone());
    let (addrs, shutdown) = serve(handler).await;

    let resp = reqwest::Client::new()
        .post(format!("http://{}/webhook/bulk", addrs[0]))
        .header("x-webhook-secret", SECRET)
        .body(r#"[{"n":1},{"n":2},{"n":3}]"#)
        .send()
        .await
        .unwrap();
    shutdown.cancel();

    assert_eq!(resp.status(), 503);
    assert!(retry_after(resp.headers()).is_some());
    assert_eq!(metrics.get_requests_success(), 0);
}

// ---------------------------------------------------------------------------
// OTLP
// ---------------------------------------------------------------------------

#[cfg(feature = "otlp")]
mod otlp {
    use dfe_receiver::server::otlp::{OtlpHandler, pb};

    use super::*;

    /// A logs export carrying three log records.
    fn three_logs() -> pb::collector::logs::v1::ExportLogsServiceRequest {
        use pb::common::v1::{AnyValue, any_value};
        use pb::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};

        let record = |text: &str| LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000,
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(text.into())),
            }),
            ..LogRecord::default()
        };
        pb::collector::logs::v1::ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: None,
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![record("one"), record("two"), record("three")],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    }

    async fn otlp_on_a_refusing_bus() -> (Vec<SocketAddr>, CancellationToken, Arc<Metrics>) {
        let mut config = bus_config();
        config.otlp.enabled = true;
        config.otlp.grpc_bind_address = "127.0.0.1:0".to_string();
        config.otlp.http_bind_address = "127.0.0.1:0".to_string();
        config.otlp.auth.mode = AuthMode::None;
        let pipeline = refusing_bus(&config).await;
        let metrics = Arc::new(Metrics::default());
        let handler = OtlpHandler::new(config.otlp.clone(), pipeline, metrics.clone());
        let (addrs, shutdown) = serve(handler).await;
        (addrs, shutdown, metrics)
    }

    /// OTLP gRPC answers UNAVAILABLE, which the specification makes retryable,
    /// when part of an export was not taken, never OK once any record landed
    /// or INTERNAL, which clients must not retry.
    #[tokio::test]
    async fn otlp_grpc_answers_unavailable_when_part_of_an_export_is_not_taken() {
        use pb::collector::logs::v1::logs_service_client::LogsServiceClient;

        let (addrs, shutdown, metrics) = otlp_on_a_refusing_bus().await;
        let mut client = LogsServiceClient::connect(format!("http://{}", addrs[0]))
            .await
            .unwrap();

        let answer = client.export(three_logs()).await;
        shutdown.cancel();

        let status = answer.expect_err("a partly taken export must not answer OK");
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
        assert_eq!(metrics.get_requests_success(), 0);
    }

    /// OTLP/HTTP answers 503 with Retry-After when part of an export was not
    /// taken.
    #[tokio::test]
    async fn otlp_http_answers_503_with_retry_after_when_part_of_an_export_is_not_taken() {
        let (addrs, shutdown, metrics) = otlp_on_a_refusing_bus().await;

        let resp = reqwest::Client::new()
            .post(format!("http://{}/v1/logs", addrs[1]))
            .header("content-type", "application/x-protobuf")
            .body(three_logs().encode_to_vec())
            .send()
            .await
            .unwrap();
        shutdown.cancel();

        assert_eq!(resp.status(), 503);
        assert!(
            retry_after(resp.headers()).is_some(),
            "the specification asks clients to honour Retry-After on a 503"
        );
        assert_eq!(metrics.get_requests_success(), 0);
    }
}

// ---------------------------------------------------------------------------
// gRPC push listener
// ---------------------------------------------------------------------------

/// A log event carrying `fields`, as the push protocol's peer sends it.
fn log_event(fields: &[(&str, &str)]) -> grpc_pb::event::EventWrapper {
    use grpc_pb::event::{EventWrapper, Log, Value, event_wrapper, value};

    let fields = fields
        .iter()
        .map(|(key, text)| {
            let value = Value {
                kind: Some(value::Kind::RawBytes(text.as_bytes().to_vec())),
            };
            ((*key).to_string(), value)
        })
        .collect();
    EventWrapper {
        event: Some(event_wrapper::Event::Log(Log {
            fields,
            ..Log::default()
        })),
    }
}

/// Push `events` to the listener at `addr` and return the gRPC status code.
async fn push(addr: SocketAddr, events: Vec<grpc_pb::event::EventWrapper>) -> tonic::Code {
    use grpc_pb::vector::{PushEventsRequest, PushEventsResponse};

    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    let codec = tonic_prost::ProstCodec::<PushEventsRequest, PushEventsResponse>::default();
    let path = http::uri::PathAndQuery::from_static("/vector.Vector/PushEvents");
    match client
        .unary(
            tonic::Request::new(PushEventsRequest { events }),
            path,
            codec,
        )
        .await
    {
        Ok(_) => tonic::Code::Ok,
        Err(status) => status.code(),
    }
}

/// The codes a push of `messages` over Vector's protocol and one over scalo's own
/// get, each from a listener over a pipeline of its own.
async fn both_pushes(
    config: &Config,
    pipelines: [Arc<PipelineState>; 2],
    messages: &[&str],
) -> [tonic::Code; 2] {
    let [vector, native] = pipelines;
    let (addr, shutdown, metrics) = grpc_listener(config.clone(), vector).await;
    let events = messages.iter().map(|text| log_event(&[("message", text)]));
    let vector = push(addr, events.collect()).await;
    shutdown.cancel();
    assert_eq!(metrics.get_requests_success(), 0);

    let (addr, shutdown, metrics) = grpc_listener(config.clone(), native).await;
    let records: Vec<String> = messages
        .iter()
        .map(|text| serde_json::json!({ "message": text }).to_string())
        .collect();
    let records: Vec<&str> = records.iter().map(String::as_str).collect();
    let native = crate::common::push_native(addr, &records, None).await;
    shutdown.cancel();
    assert_eq!(metrics.get_requests_success(), 0);
    [
        vector,
        native.map_or_else(|e| e.code(), |_| tonic::Code::Ok),
    ]
}

async fn grpc_listener(
    mut config: Config,
    pipeline: Arc<PipelineState>,
) -> (SocketAddr, CancellationToken, Arc<Metrics>) {
    config.grpc.enabled = true;
    config.grpc.bind_address = "127.0.0.1:0".to_string();
    let metrics = Arc::new(Metrics::default());
    let handler = GrpcVectorHandler::new(config, pipeline, metrics.clone());
    let (addrs, shutdown) = serve(handler).await;
    (addrs[0], shutdown, metrics)
}

/// The gRPC push listener answers UNAVAILABLE, which the peer retries, when
/// part of a push was not taken, never INTERNAL.
#[tokio::test]
async fn grpc_push_answers_unavailable_when_part_of_a_push_is_not_taken() {
    let config = bus_config();
    let pipelines = [refusing_bus(&config).await, refusing_bus(&config).await];

    let codes = both_pushes(&config, pipelines, &["one", "two", "three"]).await;

    assert_eq!(codes, [tonic::Code::Unavailable; 2]);
}

/// Under memory pressure a push is one to send again, and it's taken once the
/// pressure lifts.
#[tokio::test]
async fn grpc_push_under_memory_pressure_is_sent_again() {
    let (endpoint, destination) = crate::common::grpc_destination().await;
    let config = delivering_config(&endpoint);
    let pipeline = pressured(&config).await;
    let (addr, shutdown, _) = grpc_listener(config, Arc::clone(&pipeline)).await;
    let record = [r#"{"message":"after the pressure"}"#];

    let refused = crate::common::push_native(addr, &record, None).await;
    assert_eq!(refused.unwrap_err().code(), tonic::Code::Unavailable);
    lift(&pipeline);
    let taken = crate::common::push_native(addr, &record, None).await;
    shutdown.cancel();

    taken.expect("the pressure has lifted");
    assert!(delivered(&destination, "after the pressure").await);
}

/// A batch over scalo's protocol that isn't taken is one refused request, and its
/// code says whether to send it again.
#[tokio::test]
async fn a_native_batch_is_counted_once_however_it_is_refused() {
    use tonic::Code;

    const KIB: usize = 1024;
    const MIB: u64 = 1024 * 1024;
    let (endpoint, _destination) = crate::common::grpc_destination().await;
    let mut config = delivering_config(&endpoint);
    config.server.max_request_memory = 4 * KIB * KIB;

    for (size, reserved, code) in [
        (512 * KIB, 0, Code::Ok),
        // It decodes within the cap, and sending it takes more.
        (1024 * KIB, 0, Code::InvalidArgument),
        (1536 * KIB, 0, Code::OutOfRange),
        // Its body fits beside the rest, and decoding it doesn't.
        (1024 * KIB, 14 * MIB, Code::Unavailable),
    ] {
        let pipeline = guarded(&config, 16 * MIB, 0.99).await;
        pipeline.memory_guard().add_bytes(reserved);
        let (addr, shutdown, metrics) = grpc_listener(config.clone(), Arc::clone(&pipeline)).await;
        let record = format!(r#"{{"message":"{}"}}"#, "x".repeat(size));
        let answer = crate::common::push_native(addr, &[&record], None).await;
        shutdown.cancel();

        let got = answer.map_or_else(|status| status.code(), |_| Code::Ok);
        let counted = (metrics.get_requests_total(), metrics.get_requests_error());
        let refused = u64::from(code != Code::Ok);
        assert_eq!((got, counted), (code, (1, refused)), "{size} bytes");
        assert_eq!(pipeline.memory_guard().reserved_bytes(), reserved, "{size}");
    }
}

/// A batch over scalo's protocol that isn't protobuf is one refused request and a
/// parse failure.
#[tokio::test]
async fn a_native_batch_that_is_not_protobuf_counts_as_a_parse_failure() {
    let totals = crate::record_counts::CounterTotals::default();
    let _recorder = metrics::set_default_local_recorder(&totals);
    let config = requiring_config();
    let pipeline = pipeline_for(&config).await;
    let (addr, shutdown, metrics) = grpc_listener(config, pipeline).await;

    let client = reqwest::Client::builder().http2_prior_knowledge().build();
    let answer = client
        .unwrap()
        .post(format!(
            "http://{addr}/scalo.transport.v1.Transport/RouteBatch"
        ))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        // A field that says it's longer than the message.
        .body(vec![0, 0, 0, 0, 2, 0x0a, 5])
        .send()
        .await
        .unwrap();
    shutdown.cancel();

    assert_eq!(answer.headers()["grpc-status"], "13");
    let counted = (metrics.get_requests_total(), metrics.get_requests_error());
    assert_eq!(counted, (1, 1));
    assert_eq!(totals.total("receiver_parse_failures_total"), 1);
}

/// A batch holds what sending it takes until it's answered, and nothing after.
#[tokio::test]
async fn a_native_batch_is_reserved_in_full_while_it_is_sent() {
    // It takes a connection and never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = delivering_config(&format!("http://{}", silent.local_addr().unwrap()));
    let pipeline = guarded(&config, 64 * 1024 * 1024, 0.99).await;
    let (addr, shutdown, _) = grpc_listener(config, Arc::clone(&pipeline)).await;
    let record = format!(r#"{{"message":"{}"}}"#, "x".repeat(1024 * 1024));
    // Two copies of its records, three of the encoded batch and its row.
    let in_full = 5 * record.len() as u64 + 768;
    let reserves = async |bytes: u64| {
        let reserved = || pipeline.memory_guard().reserved_bytes();
        let reached = tokio::time::timeout(Duration::from_secs(10), async {
            while reserved() != bytes {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        let reached = reached.await;
        assert!(reached.is_ok(), "{} reserved, not {bytes}", reserved());
    };

    let push =
        tokio::spawn(async move { crate::common::push_native(addr, &[&record], None).await });
    reserves(in_full).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    reserves(in_full).await;
    push.abort();
    reserves(0).await;
    shutdown.cancel();
}

/// The gRPC push listener answers INVALID_ARGUMENT, which the peer drops, for
/// a record refused for good, never INTERNAL, which the peer retries with a
/// record that can never land.
#[tokio::test]
async fn grpc_push_answers_invalid_argument_for_a_record_refused_for_good() {
    let config = requiring_config();
    let pipelines = [pipeline_for(&config).await, pipeline_for(&config).await];

    let codes = both_pushes(&config, pipelines, &["no required field"]).await;

    assert_eq!(codes, [tonic::Code::InvalidArgument; 2]);
}

/// The gRPC push listener counts a push in an encoding it doesn't read, which is
/// answered `UNIMPLEMENTED`, and no other.
#[tokio::test]
async fn grpc_push_counts_an_encoding_it_does_not_read() {
    let config = requiring_config();
    let pipeline = pipeline_for(&config).await;
    let (addr, shutdown, metrics) = grpc_listener(config, pipeline).await;

    let client = reqwest::Client::builder().http2_prior_knowledge().build();
    let client = client.unwrap();
    let mut counted = 0;
    for path in [
        "vector.Vector/PushEvents",
        "scalo.transport.v1.Transport/RouteBatch",
    ] {
        for (name, status) in [
            ("identity", "0"),
            ("gzip", "0"),
            ("zstd", "12"),
            ("GZIP", "12"),
        ] {
            let answer = client
                .post(format!("http://{addr}/{path}"))
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .header("grpc-encoding", name)
                .body(vec![0_u8; 5])
                .send()
                .await
                .unwrap();
            // A status that follows an answer is in trailers, which reqwest drops.
            let got = answer.headers().get("grpc-status");
            let got = got.map_or("0", |v| v.to_str().unwrap());
            assert_eq!(got, status, "{path} {name}");
            counted += u64::from(status == "12");
            let total = metrics.get_unsupported_encoding_total();
            assert_eq!(total, counted, "{path} {name}");
        }
    }
    shutdown.cancel();
}

// ---------------------------------------------------------------------------
// Acknowledged TCP protocols
// ---------------------------------------------------------------------------

/// A Lumberjack v2 frame header: version `2` and the frame type.
fn lumberjack_frame(kind: u8) -> Vec<u8> {
    vec![b'2', kind]
}

/// Lumberjack acknowledges only the events it took, then closes, so Beats
/// resends the rest, never the whole window.
#[tokio::test]
async fn lumberjack_acknowledges_only_the_events_it_took() {
    let mut config = bus_config();
    config.lumberjack.enabled = true;
    config.lumberjack.bind_address = "127.0.0.1:0".to_string();
    let pipeline = refusing_bus(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = LumberjackHandler::new(config.lumberjack.clone(), pipeline, metrics.clone());
    let (addrs, shutdown) = serve(handler).await;

    let mut window = lumberjack_frame(b'W');
    window.extend_from_slice(&3u32.to_be_bytes());
    for sequence in 1..=3u32 {
        let payload = format!(r#"{{"message":"event {sequence}"}}"#);
        window.extend_from_slice(&lumberjack_frame(b'J'));
        window.extend_from_slice(&sequence.to_be_bytes());
        window.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
        window.extend_from_slice(payload.as_bytes());
    }
    let mut stream = TcpStream::connect(addrs[0]).await.unwrap();
    stream.write_all(&window).await.unwrap();

    let (received, closed) = read_until_closed(&mut stream).await;
    shutdown.cancel();

    let acked: Vec<u32> = received
        .as_chunks::<6>()
        .0
        .iter()
        .filter(|ack| ack[..2] == *b"2A")
        .map(|ack| u32::from_be_bytes([ack[2], ack[3], ack[4], ack[5]]))
        .collect();
    assert_eq!(
        acked.iter().max(),
        Some(&1),
        "only the first event was taken, got ACKs {acked:?}"
    );
    assert!(
        closed,
        "the connection must close so Beats resends the rest"
    );
    assert_eq!(metrics.get_requests_success(), 1);
}

/// A Fluent Forward message in Message mode carrying `chunk`.
fn fluent_message(text: &str, chunk: Option<&str>) -> Vec<u8> {
    use rmpv::Value;

    let mut fields = vec![
        Value::String("app.log".into()),
        Value::Integer(1_700_000_000.into()),
        Value::Map(vec![(
            Value::String("message".into()),
            Value::String(text.into()),
        )]),
    ];
    if let Some(chunk) = chunk {
        fields.push(Value::Map(vec![(
            Value::String("chunk".into()),
            Value::String(chunk.into()),
        )]));
    }
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &Value::Array(fields)).unwrap();
    buf
}

fn fluent_config(config: &mut Config) {
    config.fluent.enabled = true;
    config.fluent.bind_address = "127.0.0.1:0".to_string();
    config.fluent.tls.enabled = false;
}

/// Fluent Forward withholds the ack for a chunk it could not take, and the
/// sender resends it.
#[tokio::test]
async fn fluent_withholds_the_ack_for_a_chunk_it_could_not_take() {
    let mut config = bus_config();
    fluent_config(&mut config);
    let pipeline = pressured(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = FluentHandler::new(config.fluent.clone(), pipeline, metrics.clone());
    let (addrs, shutdown) = serve(handler).await;

    let mut stream = TcpStream::connect(addrs[0]).await.unwrap();
    stream
        .write_all(&fluent_message("not taken", Some("Y2h1bmstMQ==")))
        .await
        .unwrap();

    let (received, closed) = read_until_closed(&mut stream).await;
    shutdown.cancel();

    assert!(
        received.is_empty(),
        "a chunk the pipeline did not take was acknowledged: {received:?}"
    );
    assert!(
        closed,
        "the connection must close so the sender resends now"
    );
    assert_eq!(metrics.get_requests_success(), 0);
}

// ---------------------------------------------------------------------------
// Unacknowledged TCP protocols: hold and retry
// ---------------------------------------------------------------------------

/// Where a listener keeps a record the pipeline cannot take yet.
#[derive(Clone, Copy)]
enum HeldIn {
    /// Read, then held by the listener until the pipeline takes it.
    Listener,
    /// Left unread in the socket while the listener waits out the pressure.
    Socket,
}

/// Write `bytes` to the TCP listener, hold pressure while the record waits
/// where `held_in` says, check nothing was taken, lift the pressure, and report
/// whether the record carrying `marker` then reached the destination and was
/// counted as taken.
async fn held_then_delivered(
    pipeline: &PipelineState,
    metrics: &Metrics,
    destination: &GrpcTransport,
    listener: SocketAddr,
    bytes: &[u8],
    marker: &str,
    held_in: HeldIn,
) -> bool {
    let mut stream = TcpStream::connect(listener).await.unwrap();
    stream.write_all(bytes).await.unwrap();

    match held_in {
        HeldIn::Listener => {
            wait_until("the listener read the record", || {
                metrics.get_requests_total() == 1
            })
            .await;
            tokio::time::sleep(HELD_FOR).await;
        }
        HeldIn::Socket => {
            tokio::time::sleep(HELD_FOR).await;
            assert_eq!(
                metrics.get_requests_total(),
                0,
                "the listener read a record under pressure"
            );
        }
    }
    assert_eq!(
        metrics.get_requests_success(),
        0,
        "a record the pipeline could not take was counted as taken"
    );

    lift(pipeline);
    let arrived = delivered(destination, marker).await;
    // The destination can see the record before the listener counts it.
    if arrived {
        wait_until("the listener counted the record as taken", || {
            metrics.get_requests_success() == 1
        })
        .await;
    }
    arrived
}

/// Syslog over TCP holds a line the pipeline cannot take and delivers it once
/// the pipeline recovers.
#[tokio::test]
async fn syslog_tcp_holds_a_line_until_the_pipeline_takes_it() {
    let (endpoint, destination) = crate::common::grpc_destination().await;
    let mut config = delivering_config(&endpoint);
    config.syslog.enabled = true;
    config.syslog.udp_bind_address = "127.0.0.1:0".to_string();
    config.syslog.tcp_bind_address = "127.0.0.1:0".to_string();
    config.syslog.tls.enabled = false;
    let pipeline = pressured(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = SyslogHandler::new(
        config.syslog.clone(),
        config.raw_capture_for(&config.syslog.raw_capture),
        pipeline.clone(),
        metrics.clone(),
    );
    let (addrs, shutdown) = serve(handler).await;

    let marker = "held-syslog-line";
    let line = format!("<14>Sep 25 10:00:00 host app: {marker}\n");
    let arrived = held_then_delivered(
        &pipeline,
        &metrics,
        &destination,
        addrs[1],
        line.as_bytes(),
        marker,
        HeldIn::Socket,
    )
    .await;
    shutdown.cancel();

    assert!(
        arrived,
        "the held syslog line never reached the destination"
    );
}

/// GELF over TCP holds a message the pipeline cannot take and delivers it once
/// the pipeline recovers.
#[tokio::test]
async fn gelf_tcp_holds_a_message_until_the_pipeline_takes_it() {
    let (endpoint, destination) = crate::common::grpc_destination().await;
    let mut config = delivering_config(&endpoint);
    config.gelf.enabled = true;
    config.gelf.bind_address = "127.0.0.1:0".to_string();
    config.gelf.tls.enabled = false;
    let pipeline = pressured(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = GelfHandler::new(config.gelf.clone(), pipeline.clone(), metrics.clone());
    let (addrs, shutdown) = serve(handler).await;

    let marker = "held-gelf-message";
    let message = format!(r#"{{"version":"1.1","host":"h","short_message":"{marker}"}}"#);
    let mut frame = message.into_bytes();
    frame.push(0);
    let arrived = held_then_delivered(
        &pipeline,
        &metrics,
        &destination,
        addrs[0],
        &frame,
        marker,
        HeldIn::Socket,
    )
    .await;
    shutdown.cancel();

    assert!(
        arrived,
        "the held GELF message never reached the destination"
    );
}

/// Fluent Forward without `chunk` has no ack to withhold, so it holds the
/// message and delivers it once the pipeline recovers.
#[tokio::test]
async fn fluent_without_chunk_holds_a_message_until_the_pipeline_takes_it() {
    let (endpoint, destination) = crate::common::grpc_destination().await;
    let mut config = delivering_config(&endpoint);
    fluent_config(&mut config);
    let pipeline = pressured(&config).await;
    let metrics = Arc::new(Metrics::default());
    let handler = FluentHandler::new(config.fluent.clone(), pipeline.clone(), metrics.clone());
    let (addrs, shutdown) = serve(handler).await;

    let marker = "held-fluent-message";
    let arrived = held_then_delivered(
        &pipeline,
        &metrics,
        &destination,
        addrs[0],
        &fluent_message(marker, None),
        marker,
        HeldIn::Listener,
    )
    .await;
    shutdown.cancel();

    assert!(
        arrived,
        "the held Fluent message never reached the destination"
    );
}
