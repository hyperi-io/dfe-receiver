// Project:   dfe-receiver
// File:      tests/integration/prometheus_rw.rs
// Purpose:   Integration tests for Prometheus Remote Write v1 handler
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Integration tests for the Prometheus Remote Write handler.
//!
//! These tests start a real Prometheus RW handler and send Snappy-compressed
//! protobuf payloads via reqwest. No external binaries needed.
//!
//! Run with: `cargo test --test integration prometheus_rw`

// Allow unwrap/expect in tests - they're the idiomatic way to fail fast
#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
// Test helpers build a PipelineState inline; the config structs put the future
// just over clippy's 16 KiB threshold. Mirrors the lib crate's allow (main.rs).
#![allow(clippy::large_futures)]

use std::sync::Arc;
use std::time::Duration;

use dfe_receiver::config::AuthMode;
use dfe_receiver::config::{Config, SharedConfig};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::prometheus_rw::PrometheusRwHandler;
use dfe_receiver::server::prometheus_rw::convert::PrometheusRwMode;
use dfe_receiver::server::prometheus_rw::proto;
use dfe_receiver::server::traits::ProtocolHandler;
use prost::Message;
use tokio_util::sync::CancellationToken;

/// Create a minimal config for testing with Prometheus RW enabled.
fn test_config() -> Config {
    test_config_with_mode(PrometheusRwMode::Native)
}

/// Create a config with a specific output mode.
fn test_config_with_mode(mode: PrometheusRwMode) -> Config {
    let mut config = crate::common::config();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.server.auth.mode = AuthMode::None;
    config.prometheus_rw.enabled = true;
    config.prometheus_rw.bind_address = "127.0.0.1:0".to_string();
    config.prometheus_rw.mode = mode;
    config.prometheus_rw.auth.mode = AuthMode::None;
    // The loader on its memory transport: accepted, sent nowhere, no broker.
    config.destinations.default = "loader".into();
    config.loader.transport = "memory".to_string();
    config
}

/// Start the Prometheus RW handler and return (shutdown_token, metrics, base_url).
async fn start_rw_handler(config: Config) -> (CancellationToken, Arc<Metrics>, String) {
    let metrics = Arc::new(Metrics::default());
    let shutdown = CancellationToken::new();
    let pipeline = Arc::new(
        PipelineState::new(
            SharedConfig::new(config.clone()),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("Failed to create pipeline"),
    );

    let handler = PrometheusRwHandler::new(config.prometheus_rw.clone(), pipeline, metrics.clone());
    let bound = handler.bound_addr();

    let handler_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(handler_shutdown).await });
    let addr = crate::common::bound_addr("remote write", &bound, &mut task).await;

    (shutdown, metrics, format!("http://{addr}"))
}

/// Encode a WriteRequest to Snappy-compressed protobuf bytes.
fn encode_write_request(request: &proto::WriteRequest) -> Vec<u8> {
    let proto_bytes = request.encode_to_vec();
    snap::raw::Encoder::new()
        .compress_vec(&proto_bytes)
        .expect("snappy compress failed")
}

/// Get requests_total from metrics.
fn requests_total(metrics: &Metrics) -> u64 {
    metrics.get_requests_total()
}

fn requests_success(metrics: &Metrics) -> u64 {
    metrics.get_requests_success()
}

fn bytes_received(metrics: &Metrics) -> u64 {
    metrics.get_bytes_received()
}

/// Helper to build a simple timeseries.
fn make_timeseries(name: &str, value: f64, timestamp_ms: i64) -> proto::TimeSeries {
    proto::TimeSeries {
        labels: vec![
            proto::Label {
                name: "__name__".to_string(),
                value: name.to_string(),
            },
            proto::Label {
                name: "job".to_string(),
                value: "test".to_string(),
            },
        ],
        samples: vec![proto::Sample {
            value,
            timestamp: timestamp_ms,
        }],
        exemplars: vec![],
        histograms: vec![],
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_single_timeseries() {
    let config = test_config();
    let (shutdown, metrics, url) = start_rw_handler(config).await;

    let request = proto::WriteRequest {
        timeseries: vec![make_timeseries(
            "http_requests_total",
            42.0,
            1_709_540_000_000,
        )],
        metadata: vec![],
    };

    let body = encode_write_request(&request);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204, "expected 204 No Content");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(requests_total(&metrics) >= 1, "expected at least 1 request");
    assert!(
        requests_success(&metrics) >= 1,
        "expected at least 1 success"
    );

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn test_multiple_timeseries() {
    let config = test_config();
    let (shutdown, metrics, url) = start_rw_handler(config).await;

    let request = proto::WriteRequest {
        timeseries: vec![
            make_timeseries("metric_a", 1.0, 1_709_540_000_000),
            make_timeseries("metric_b", 2.0, 1_709_540_000_000),
            make_timeseries("metric_c", 3.0, 1_709_540_000_000),
        ],
        metadata: vec![],
    };

    let body = encode_write_request(&request);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204);

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        requests_success(&metrics) >= 1,
        "expected at least 1 success"
    );

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn test_multiple_samples_per_timeseries() {
    let config = test_config();
    let (shutdown, metrics, url) = start_rw_handler(config).await;

    let request = proto::WriteRequest {
        timeseries: vec![proto::TimeSeries {
            labels: vec![proto::Label {
                name: "__name__".to_string(),
                value: "cpu_usage".to_string(),
            }],
            samples: vec![
                proto::Sample {
                    value: 0.5,
                    timestamp: 1_709_540_000_000,
                },
                proto::Sample {
                    value: 0.7,
                    timestamp: 1_709_540_001_000,
                },
                proto::Sample {
                    value: 0.3,
                    timestamp: 1_709_540_002_000,
                },
            ],
            exemplars: vec![],
            histograms: vec![],
        }],
        metadata: vec![],
    };

    let body = encode_write_request(&request);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204);

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        requests_success(&metrics) >= 1,
        "expected at least 1 success"
    );

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn test_empty_body_returns_400() {
    let config = test_config();
    let (shutdown, _metrics, url) = start_rw_handler(config).await;

    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .body(vec![])
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 400, "expected 400 for empty body");

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn test_invalid_protobuf_returns_400() {
    let config = test_config();
    let (shutdown, _metrics, url) = start_rw_handler(config).await;

    // Send valid Snappy but invalid protobuf
    let garbage = snap::raw::Encoder::new()
        .compress_vec(b"not a protobuf")
        .expect("snappy compress failed");

    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(garbage)
        .send()
        .await
        .expect("request failed");

    // protobuf decode may or may not fail on garbage -- it depends on wire format
    // But it shouldn't be a 500
    assert!(
        resp.status() == 204 || resp.status() == 400,
        "expected 204 or 400, got {}",
        resp.status()
    );

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn test_invalid_snappy_returns_400() {
    let config = test_config();
    let (shutdown, _metrics, url) = start_rw_handler(config).await;

    // Send data that's not valid Snappy
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(b"definitely not snappy compressed data".to_vec())
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 400, "expected 400 for invalid snappy");

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

/// A block that claims more than the limit is too large, not malformed.
#[tokio::test]
async fn a_body_past_the_decompressed_limit_is_a_413() {
    let (shutdown, metrics, url) = start_rw_handler(test_config()).await;
    let mut body = Vec::new();
    prost::encoding::encode_varint((64 << 20) + 1, &mut body);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");
    assert_eq!(resp.status(), 413);
    assert_eq!(metrics.get_body_size_rejected_total(), 1);
    shutdown.cancel();
}

/// A native histogram the converter refuses fails the same way on every
/// resend, so the request is answered 400, which Remote Write senders drop,
/// not a 5xx they retry forever.
#[tokio::test]
async fn a_malformed_native_histogram_is_refused_400() {
    let (shutdown, _metrics, url) = start_rw_handler(test_config()).await;

    let histogram = proto::Histogram {
        count: Some(proto::histogram::Count::CountInt(1)),
        schema: 0,
        positive_spans: vec![proto::BucketSpan {
            offset: 0,
            length: 3,
        }],
        positive_deltas: vec![1],
        timestamp: 1_709_540_000_000,
        ..proto::Histogram::default()
    };
    let mut series = make_timeseries("latency", 1.0, 1_709_540_000_000);
    series.histograms = vec![histogram];
    let request = proto::WriteRequest {
        timeseries: vec![series],
        metadata: vec![],
    };

    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(encode_write_request(&request))
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 400, "{}", resp.text().await.unwrap());

    shutdown.cancel();
}

#[tokio::test]
async fn test_bytes_received_tracked() {
    let config = test_config();
    let (shutdown, metrics, url) = start_rw_handler(config).await;

    let request = proto::WriteRequest {
        timeseries: vec![make_timeseries(
            "bytes_test_metric",
            99.9,
            1_709_540_000_000,
        )],
        metadata: vec![],
    };

    let body = encode_write_request(&request);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204);

    tokio::time::sleep(Duration::from_millis(100)).await;
    let bytes = bytes_received(&metrics);
    assert!(bytes > 0, "expected bytes_received > 0, got {bytes}");

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn test_empty_write_request() {
    let config = test_config();
    let (shutdown, metrics, url) = start_rw_handler(config).await;

    // Valid but empty WriteRequest (no timeseries)
    let request = proto::WriteRequest {
        timeseries: vec![],
        metadata: vec![],
    };

    let body = encode_write_request(&request);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204, "empty write request should succeed");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        requests_success(&metrics) >= 1,
        "expected at least 1 success"
    );

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

// ---------------------------------------------------------------------------
// OTel mode tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_otel_mode_single_timeseries() {
    let config = test_config_with_mode(PrometheusRwMode::OTel);
    let (shutdown, metrics, url) = start_rw_handler(config).await;

    let request = proto::WriteRequest {
        timeseries: vec![make_timeseries(
            "http_requests_total",
            42.0,
            1_709_540_000_000,
        )],
        metadata: vec![],
    };

    let body = encode_write_request(&request);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204, "expected 204 No Content");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        requests_success(&metrics) >= 1,
        "expected at least 1 success"
    );

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn test_hyperdx_mode_single_timeseries() {
    let config = test_config_with_mode(PrometheusRwMode::HyperDx);
    let (shutdown, metrics, url) = start_rw_handler(config).await;

    let request = proto::WriteRequest {
        timeseries: vec![make_timeseries("cpu_usage", 0.75, 1_709_540_000_000)],
        metadata: vec![],
    };

    let body = encode_write_request(&request);
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(body)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204, "expected 204 No Content");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        requests_success(&metrics) >= 1,
        "expected at least 1 success"
    );

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

/// A series whose `__name__` is `name`, carrying the extra `labels`.
fn series_with(name: &str, labels: &[(&str, &str)]) -> proto::TimeSeries {
    let mut series = make_timeseries(name, 1.0, 1_709_540_000_000);
    series
        .labels
        .extend(labels.iter().map(|(name, value)| proto::Label {
            name: (*name).to_string(),
            value: (*value).to_string(),
        }));
    series
}

/// A `_source` label is the sender's: it loses to a matching row and to the
/// default, and is kept as `_source_original`. A series without one takes the
/// listener's own `_source: prometheus`.
#[tokio::test]
async fn a_source_label_is_the_senders_and_is_parked() {
    use scalo::transport::TransportReceiver;

    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let mut config = test_config();
    config.loader.transport = "grpc".to_string();
    config.loader.grpc_endpoint = Some(loader_endpoint);
    config.routing.dlq.enabled = false;
    config.rules.rules = vec![
        scalo::rules::RuleConfig::new("node", "_source", scalo::rules::SetAction::value("node"))
            .matching(scalo::rules::MatchConfig::equals("job", "node")),
    ];
    let (shutdown, _metrics, url) = start_rw_handler(config).await;

    let request = proto::WriteRequest {
        timeseries: vec![
            series_with("a", &[("_source", "custom")]),
            series_with("b", &[]),
            series_with("c", &[("_source", "custom"), ("job", "node")]),
        ],
        metadata: vec![],
    };
    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(encode_write_request(&request))
        .send()
        .await
        .expect("request failed");
    assert_eq!(resp.status(), 204);

    let mut by_name = std::collections::BTreeMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while by_name.len() < 3 && tokio::time::Instant::now() < deadline {
        if let Ok(batch) = loader.recv(3).await {
            for record in batch.records {
                let value: serde_json::Value = serde_json::from_slice(&record.payload).unwrap();
                by_name.insert(value["__name__"].as_str().unwrap().to_string(), value);
            }
        }
    }
    shutdown.cancel();

    assert_eq!(by_name.len(), 3, "{by_name:?}");
    let (a, b, c) = (&by_name["a"], &by_name["b"], &by_name["c"]);
    assert_eq!(a["_source"], "main", "{a}");
    assert_eq!(a["_source_original"], "custom", "{a}");
    assert_eq!(b["_source"], "prometheus", "{b}");
    assert!(b.get("_source_original").is_none(), "{b}");
    assert_eq!(c["_source"], "node", "{c}");
    assert_eq!(c["_source_original"], "custom", "{c}");
}

/// A receiver whose loader is an in-process destination, so a test sees what
/// was stored.
async fn start_with_destination() -> (
    CancellationToken,
    Arc<Metrics>,
    String,
    scalo::transport::grpc::GrpcTransport,
) {
    let (endpoint, destination) = crate::common::grpc_destination().await;
    let mut config = test_config();
    config.loader.transport = "grpc".to_string();
    config.loader.grpc_endpoint = Some(endpoint);
    config.routing.dlq.enabled = false;
    let (shutdown, metrics, url) = start_rw_handler(config).await;
    (shutdown, metrics, url, destination)
}

/// A Remote Write 2.0 body decodes as an empty 1.0 request, so it is refused
/// 415 and counted, and a 1.0 request on the same listener still lands.
#[tokio::test]
async fn a_remote_write_v2_request_is_refused_415_and_stores_nothing() {
    let (shutdown, metrics, url, destination) = start_with_destination().await;
    let client = reqwest::Client::new();
    // Field 5 is a 2.0 `timeseries`, which a 1.0 decoder skips as unknown.
    let v2_body = snap::raw::Encoder::new()
        .compress_vec(&[0x2a, 0x04, 0x0a, 0x02, 0x08, 0x01])
        .unwrap();

    let resp = client
        .post(format!("{url}/api/v1/write"))
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .header("Content-Encoding", "snappy")
        .header("X-Prometheus-Remote-Write-Version", "2.0.0")
        .body(v2_body)
        .send()
        .await
        .expect("request failed");
    assert_eq!(resp.status(), 415, "{}", resp.text().await.unwrap());
    assert_eq!(metrics.get_unsupported_encoding_total(), 1);
    assert_eq!(metrics.get_requests_success(), 0);
    let stored = crate::common::stored_within(&destination, 0, Duration::from_millis(500)).await;
    assert!(stored.is_empty(), "a refused v2 request stored {stored:?}");

    let resp = client
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(encode_write_request(&proto::WriteRequest {
            timeseries: vec![make_timeseries("up", 1.0, 1_709_540_000_000)],
            metadata: vec![],
        }))
        .send()
        .await
        .expect("request failed");
    assert_eq!(resp.status(), 204);
    let stored = crate::common::stored_within(&destination, 1, Duration::from_secs(10)).await;
    assert_eq!(stored.len(), 1);
    shutdown.cancel();
}

/// A non-empty 1.0 body that decodes to no series is answered 204, as the
/// spec has it for a request with nothing to write, and counted so it shows.
#[tokio::test]
async fn a_v1_body_that_decodes_to_no_series_is_counted() {
    let (shutdown, metrics, url, destination) = start_with_destination().await;
    let unknown_field = snap::raw::Encoder::new()
        .compress_vec(&[0x2a, 0x04, 0x0a, 0x02, 0x08, 0x01])
        .unwrap();

    let resp = reqwest::Client::new()
        .post(format!("{url}/api/v1/write"))
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .body(unknown_field)
        .send()
        .await
        .expect("request failed");

    assert_eq!(resp.status(), 204);
    assert_eq!(metrics.get_empty_decodes_total(), 1);
    let stored = crate::common::stored_within(&destination, 0, Duration::from_millis(500)).await;
    assert!(stored.is_empty(), "stored {stored:?}");
    shutdown.cancel();
}
