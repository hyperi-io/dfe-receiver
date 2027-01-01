// Project:   dfe-receiver
// File:      tests/integration/source_routing.rs
// Purpose:   gRPC ingest -> source routing -> loader forward, in-process
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Ingest through the router to the loader, with no external infrastructure.
//!
//! Two origins share one rule set. A fetcher-based source is matched on the
//! top-level `_source` dfe-fetcher stamps on every record; a receiver-based
//! source is matched on a field of its own and needs `_source` written into the
//! record on the way past, because dfe-loader reads it to pick the table.
//! Every record also leaves with the `_org_id` its sender's binding allows.
//!
//! The gRPC tests drive the receiver's own listener with scalo's
//! `VectorCompatClient`, the client dfe-fetcher's extractors use, and with its
//! `GrpcTransport`, which another receiver sends with. The HTTP tests POST to
//! `/ingest`. Both assert what reaches the loader.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
// The config structs put the inline PipelineState future just over clippy's
// 16 KiB threshold, as in tests/integration/vector.rs.
#![allow(clippy::large_futures)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dfe_receiver::config::AuthMode;
use dfe_receiver::config::{Config, OrgBinding, SharedConfig};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::grpc::GrpcVectorHandler;
use dfe_receiver::server::http::HttpHandler;
use dfe_receiver::server::traits::ProtocolHandler;
use dfe_receiver::tenancy::Listener;
use scalo::compression::{Codec, Compression};
use scalo::rules::{MatchConfig, RuleConfig, SetAction};
use scalo::transport::grpc::{GrpcConfig, GrpcTransport};
use scalo::transport::{
    PayloadFormat, Record, RecordMeta, SendResult, TransportReceiver, TransportSender,
    VectorCompatClient,
};
use tokio_util::sync::CancellationToken;

/// A row setting `target` to `set` on a record whose `field` equals `value`.
fn row(id: &str, field: &str, value: &str, target: &str, set: &str) -> RuleConfig {
    RuleConfig::new(id, target, SetAction::value(set)).matching(MatchConfig::equals(field, value))
}

/// The row the engine compiles for a fetcher-origin source on its own topic.
fn fetcher_source_rule(source: &str) -> RuleConfig {
    row(source, "_source", source, "_source", source)
}

/// One enriched record as dfe-fetcher emits it.
fn fetcher_record(source: &str) -> serde_json::Value {
    serde_json::json!({
        "crate": "dfe-fetcher",
        "downloads": 42,
        "_timestamp_fetcher": 1_757_000_000_000_u64,
        "_timestamp_received": 1_757_000_000_000_u64,
        "_source": source,
        "_source_fetcher": "crates_io.crates",
    })
}

/// scalo's sender to the receiver at `addr`, gzipping what it sends.
async fn native_sender(addr: SocketAddr) -> GrpcTransport {
    let config = GrpcConfig::client(&format!("http://{addr}"))
        .with_compression(Compression::new(Codec::Gzip))
        .with_max_message_size(64 << 20);
    GrpcTransport::new(&config).await.expect("a sender")
}

/// Push `record` gzipped over Vector's protocol, then over scalo's own.
async fn push_both(addr: SocketAddr, record: &serde_json::Value) {
    VectorCompatClient::connect_lazy(&format!("http://{addr}"))
        .expect("vector client")
        .send_events(std::slice::from_ref(record))
        .await
        .expect("push_events must be taken");
    let sent = native_sender(addr).await;
    let sent = sent.send("ignored", record.to_string().into()).await;
    assert!(sent.is_ok(), "{sent:?}");
}

/// Start the receiver's gRPC listener over a pipeline built from `config`.
async fn start_receiver_grpc(config: Config) -> (SocketAddr, CancellationToken) {
    let metrics = Arc::new(Metrics::default());
    let shutdown = CancellationToken::new();
    let pipeline = Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("pipeline"),
    );

    // The default gRPC auth mode is none, so the handler registers no interceptor.
    let handler = GrpcVectorHandler::new(config, pipeline, metrics);
    let bound = handler.bound_addr();
    let server_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(server_shutdown).await });
    let addr = crate::common::bound_addr("gRPC", &bound, &mut task).await;
    (addr, shutdown)
}

/// Start the receiver's HTTP listener over a pipeline built from `config`.
async fn start_receiver_http(config: Config) -> (SocketAddr, CancellationToken) {
    start_receiver_http_counted(config, Arc::new(Metrics::default())).await
}

/// [`start_receiver_http`], counting into `metrics`.
async fn start_receiver_http_counted(
    config: Config,
    metrics: Arc<Metrics>,
) -> (SocketAddr, CancellationToken) {
    let shutdown = CancellationToken::new();
    let pipeline = Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("pipeline"),
    );

    let handler = HttpHandler::new(config.server.bind_address.clone(), pipeline, metrics);
    let bound = handler.bound_addr();
    let server_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(server_shutdown).await });
    let addr = crate::common::bound_addr("HTTP", &bound, &mut task).await;
    (addr, shutdown)
}

/// A receiver-based source: routed on a field of its own, not on `_source`.
fn kvproof_config(loader_endpoint: String) -> Config {
    let mut config = crate::common::config();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.server.auth.mode = AuthMode::None;
    config.destinations.default = "loader".into();
    config.loader.transport = "grpc".to_string();
    config.loader.grpc_endpoint = Some(loader_endpoint);
    config.routing.dlq.enabled = false;
    config.rules.rules = vec![row("kvproof", "app", "kvproof", "_source", "kvproof")];
    config
}

/// Collect up to `want` records from the mock loader, or give up after 10s.
async fn drain_loader(server: &GrpcTransport, want: usize) -> Vec<bytes::Bytes> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while out.len() < want && tokio::time::Instant::now() < deadline {
        if let Ok(batch) = server.recv(want).await {
            out.extend(batch.records.into_iter().map(|r| r.payload));
        }
    }
    out
}

/// A record pushed over either gRPC protocol reaches the loader with its
/// `_source` intact.
///
/// This is the no-Kafka forward: `destinations.default = loader` with
/// `loader.transport = grpc`. The loader maps `_source` to the table, so the
/// receiver must hand the field through untouched.
#[tokio::test]
async fn test_grpc_push_forwards_source_to_the_loader() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;

    let mut config = crate::common::config();
    config.grpc.enabled = true;
    config.grpc.bind_address = "127.0.0.1:0".to_string();
    config.destinations.default = "loader".into();
    config.loader.transport = "grpc".to_string();
    config.loader.grpc_endpoint = Some(loader_endpoint);
    config.rules.rules = vec![fetcher_source_rule("crates_audit")];
    config.routing.dlq.enabled = false;

    let (addr, shutdown) = start_receiver_grpc(config).await;

    push_both(addr, &fetcher_record("crates_audit")).await;

    let received = drain_loader(&loader, 2).await;
    shutdown.cancel();

    assert_eq!(received.len(), 2, "one record from each protocol");
    for payload in &received {
        let parsed: serde_json::Value =
            serde_json::from_slice(payload).expect("loader payload is JSON");
        assert_eq!(parsed["_source"], "crates_audit");
        assert!(parsed.get("_source_original").is_none(), "{parsed}");
        assert_eq!(parsed["_source_fetcher"], "crates_io.crates");
        assert_eq!(parsed["crate"], "dfe-fetcher");
        // The receiver writes its own receive time, once, and keeps the sender's beside it.
        assert!(
            parsed["_timestamp_received"].as_u64() > Some(1_757_000_000_000),
            "{parsed}"
        );
        assert_eq!(
            parsed["_timestamp_received_original"],
            1_757_000_000_000_u64
        );
        assert_eq!(parsed["_org_id"], "default");
        let body = std::str::from_utf8(payload).expect("utf8");
        assert_eq!(body.matches("\"_timestamp_received\"").count(), 1, "{body}");
    }
}

/// A batch from scalo's own sender lands whole but for the records that never
/// can: the sender dead-letters one over `grpc.max_message_size`, and hears why
/// one that isn't JSON was rejected.
#[tokio::test]
async fn a_native_batch_lands_whole_but_for_the_records_that_never_can() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;

    let mut config = crate::common::config();
    config.grpc.enabled = true;
    config.grpc.bind_address = "127.0.0.1:0".to_string();
    config.destinations.default = "loader".into();
    config.loader.transport = "grpc".to_string();
    config.loader.grpc_endpoint = Some(loader_endpoint);
    config.routing.dlq.enabled = false;

    let (addr, shutdown) = start_receiver_grpc(config).await;

    let record = |payload: String| Record {
        payload: payload.into(),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    };
    let good = |n: u64| record(serde_json::json!({ "n": n }).to_string());
    let too_large = record(format!(r#"{{"blob":"{}"}}"#, "x".repeat(20 << 20)));
    let batch = [
        good(1),
        too_large,
        good(2),
        record("not json".into()),
        good(3),
    ];
    let results = native_sender(addr).await.send_batch_each(&batch).await;
    let received = drain_loader(&loader, 3).await;
    shutdown.cancel();

    let refused: Vec<usize> = (0..batch.len()).filter(|&n| !results[n].is_ok()).collect();
    assert_eq!(refused, [1, 3], "{results:?}");
    assert!(matches!(results[1], SendResult::FilteredDlq), "{results:?}");
    assert!(matches!(results[3], SendResult::Reject(_)), "{results:?}");
    let landed: Vec<serde_json::Value> = received
        .iter()
        .map(|payload| serde_json::from_slice::<serde_json::Value>(payload).unwrap()["n"].take())
        .collect();
    assert_eq!(landed, [1, 2, 3]);
}

/// A 10 MiB push is taken: the gRPC listener decodes up to
/// `grpc.max_message_size` (16 MiB), past tonic's own 4 MiB default.
#[tokio::test]
async fn test_grpc_push_takes_ten_mebibytes() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;

    let mut config = crate::common::config();
    config.grpc.enabled = true;
    config.grpc.bind_address = "127.0.0.1:0".to_string();
    config.destinations.default = "loader".into();
    config.loader.transport = "grpc".to_string();
    config.loader.grpc_endpoint = Some(loader_endpoint);
    config.routing.dlq.enabled = false;

    let (addr, shutdown) = start_receiver_grpc(config).await;

    let mut record = fetcher_record("main");
    record["blob"] = serde_json::Value::String("x".repeat(10 * 1024 * 1024));
    push_both(addr, &record).await;
    let received = drain_loader(&loader, 2).await;
    shutdown.cancel();

    assert_eq!(received.len(), 2);
}

/// A receiver-based source reaches the loader with `_source` written in.
///
/// The loader route computes no topic, so the matched rule is only recoverable
/// from the record. Without the stamp the row lands in the default table with
/// `_source` NULL, which is what a live slim deploy showed.
#[tokio::test]
async fn test_http_ingest_stamps_the_matched_source_for_the_loader() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let (addr, shutdown) = start_receiver_http(kvproof_config(loader_endpoint)).await;

    let response = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .header("content-type", "application/json")
        .body(r#"{"app":"kvproof","message":"hello"}"#)
        .send()
        .await
        .expect("POST /ingest");
    assert!(
        response.status().is_success(),
        "ingest rejected: {}",
        response.status()
    );

    let received = drain_loader(&loader, 1).await;
    shutdown.cancel();

    assert_eq!(
        received.len(),
        1,
        "loader should receive exactly one record"
    );
    let parsed: serde_json::Value =
        serde_json::from_slice(&received[0]).expect("loader payload is JSON");
    assert_eq!(parsed["_source"], "kvproof");
    assert_eq!(parsed["app"], "kvproof");
    assert_eq!(parsed["message"], "hello");
    assert!(parsed["_timestamp_received"].is_number());
    assert!(parsed.get("_timestamp_receiver").is_none());
    assert_eq!(parsed["_org_id"], "default");
}

/// A payload no rule matches reaches the loader stamped with the catch-all.
///
/// The loader route carries no topic, so an unstamped record lands with
/// `_source` NULL and a table picked by the loader's own fallback.
#[tokio::test]
async fn test_http_ingest_stamps_the_catch_all_source_when_no_rule_matches() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let (addr, shutdown) = start_receiver_http(kvproof_config(loader_endpoint)).await;

    let response = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .header("content-type", "application/json")
        .body(r#"{"app":"something_else","message":"hello"}"#)
        .send()
        .await
        .expect("POST /ingest");
    assert!(response.status().is_success());

    let received = drain_loader(&loader, 1).await;
    shutdown.cancel();

    assert_eq!(received.len(), 1);
    let parsed: serde_json::Value =
        serde_json::from_slice(&received[0]).expect("loader payload is JSON");
    assert_eq!(parsed["_source"], "main");
    assert_eq!(parsed["app"], "something_else");
    assert_eq!(parsed["message"], "hello");
}

/// A sender's own `_source` loses to a matching rule and is kept as `_source_original`.
///
/// A second top-level key of the same name makes the loader's ClickHouse JSON
/// column reject the whole record, so the rule's value replaces it in place.
#[tokio::test]
async fn test_http_ingest_parks_a_sender_source_a_rule_replaces() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let (addr, shutdown) = start_receiver_http(kvproof_config(loader_endpoint)).await;

    let response = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .header("content-type", "application/json")
        .body(r#"{"app":"kvproof","_source":"crates_audit"}"#)
        .send()
        .await
        .expect("POST /ingest");
    assert!(response.status().is_success());

    let received = drain_loader(&loader, 1).await;
    shutdown.cancel();

    assert_eq!(received.len(), 1);
    let body = std::str::from_utf8(&received[0]).expect("utf8");
    assert_eq!(
        body.matches("\"_source\"").count(),
        1,
        "exactly one _source must reach the loader: {body}"
    );
    let parsed: serde_json::Value =
        serde_json::from_slice(&received[0]).expect("loader payload is JSON");
    assert_eq!(parsed["_source"], "kvproof");
    assert_eq!(parsed["_source_original"], "crates_audit");
}

/// POST one body to `/ingest` and return the record the loader received.
async fn ingest_one(
    config: Config,
    loader: &GrpcTransport,
    body: &'static str,
) -> serde_json::Value {
    let (addr, shutdown) = start_receiver_http(config).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .expect("POST /ingest");
    assert!(response.status().is_success());

    let received = drain_loader(loader, 1).await;
    shutdown.cancel();
    assert_eq!(received.len(), 1);
    serde_json::from_slice(&received[0]).expect("loader payload is JSON")
}

/// A sender's `_org_id` is removed by default, so it cannot pick another org's tenant.
#[tokio::test]
async fn test_http_ingest_drops_a_sender_org_id_by_default() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let body = r#"{"app":"kvproof","_org_id":"victim","org":"kept"}"#;
    let parsed = ingest_one(kvproof_config(loader_endpoint), &loader, body).await;

    assert_eq!(
        parsed["_org_id"], "default",
        "the sender's _org_id reached the loader: {parsed}"
    );
    assert_eq!(parsed["org"], "kept");
    assert_eq!(parsed["_source"], "kvproof");
}

/// `kvproof_config` with sender `_org_id` allowed and the HTTP listener bound to `orgs`.
fn allowing(loader_endpoint: String, orgs: &[&str]) -> Config {
    let mut config = kvproof_config(loader_endpoint);
    config.routing.source_org_id = dfe_receiver::config::SourceOrgId::Allow;
    if !orgs.is_empty() {
        config.ingest_bindings.listeners.insert(
            Listener::Http,
            OrgBinding {
                orgs: orgs.iter().map(ToString::to_string).collect(),
                default_org: None,
                relay: None,
            },
        );
    }
    config
}

/// With `source_org_id: allow`, a sender's `_org_id` inside its listener's binding reaches the loader.
#[tokio::test]
async fn test_http_ingest_keeps_a_sender_org_id_when_allowed_and_bound() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let config = allowing(loader_endpoint, &["acme"]);
    let parsed = ingest_one(config, &loader, r#"{"app":"kvproof","_org_id":"acme"}"#).await;

    assert_eq!(parsed["_org_id"], "acme");
}

/// Allowed or not, an unbound listener's records land in the default org only.
#[tokio::test]
async fn test_http_ingest_clamps_an_allowed_sender_org_id_on_an_unbound_listener() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let config = allowing(loader_endpoint, &[]);
    let parsed = ingest_one(config, &loader, r#"{"app":"kvproof","_org_id":"acme"}"#).await;

    assert_eq!(parsed["_org_id"], "default", "{parsed}");
}

/// A key spelled with JSON escapes is the same key once decoded, so it is stripped too.
#[tokio::test]
async fn test_http_ingest_drops_a_sender_org_id_spelled_with_escapes() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let body = "{\"app\":\"kvproof\",\"\\u005forg_id\":\"victim\",\"org\":\"kept\"}";
    let parsed = ingest_one(kvproof_config(loader_endpoint), &loader, body).await;

    assert_eq!(
        parsed["_org_id"], "default",
        "the sender's _org_id reached the loader: {parsed}"
    );
    assert_eq!(parsed["org"], "kept");
}

/// The bearer entries every tenancy test below authenticates with.
const TOKENS: [&str; 2] = ["acme-ingest:token-acme-1", "token-unnamed-1"];

/// `kvproof_config` behind bearer auth, the `acme-ingest` credential bound to
/// `acme`, and rows that try to land records in `globex` and `acme`.
fn bearer_tenancy(loader_endpoint: String) -> Config {
    let mut config = kvproof_config(loader_endpoint);
    config.server.auth.mode = AuthMode::Bearer;
    config.server.auth.bearer.tokens = TOKENS.map(scalo::SensitiveString::new).to_vec();
    config.server.auth.bearer.refresh_interval_secs = 0;
    config.ingest_bindings.credentials.insert(
        "acme-ingest".to_string(),
        OrgBinding {
            orgs: vec!["acme".to_string()],
            default_org: None,
            relay: None,
        },
    );
    config.rules.rules.extend([
        row("to-globex", "app", "steal", "_org_id", "globex"),
        row("to-acme", "app", "own", "_org_id", "acme"),
    ]);
    config
}

/// POST each body with `token` and return the records the loader received, in order.
async fn ingest_as(
    config: Config,
    loader: &GrpcTransport,
    token: &str,
    bodies: &[&'static str],
) -> Vec<serde_json::Value> {
    let (addr, shutdown) = start_receiver_http(config).await;
    let client = reqwest::Client::new();
    for body in bodies {
        let response = client
            .post(format!("http://{addr}/ingest"))
            .header("content-type", "application/json")
            .bearer_auth(token)
            .body(*body)
            .send()
            .await
            .expect("POST /ingest");
        assert!(response.status().is_success(), "{}", response.status());
    }
    let received = drain_loader(loader, bodies.len()).await;
    shutdown.cancel();
    assert_eq!(received.len(), bodies.len());
    received
        .iter()
        .map(|record| serde_json::from_slice(record).expect("loader payload is JSON"))
        .collect()
}

/// A bound token cannot land a record outside its orgs, whatever a row or the sender says.
#[tokio::test]
async fn test_a_bound_token_cannot_land_a_record_outside_its_orgs() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let records = ingest_as(
        bearer_tenancy(loader_endpoint),
        &loader,
        "token-acme-1",
        &[
            r#"{"app":"steal","n":1}"#,
            r#"{"app":"own","n":2}"#,
            r#"{"app":"other","_org_id":"globex","n":3}"#,
        ],
    )
    .await;

    let orgs: Vec<&str> = records
        .iter()
        .map(|record| record["_org_id"].as_str().expect("an org"))
        .collect();
    assert_eq!(orgs, ["acme", "acme", "acme"], "{records:?}");
}

/// A token whose entry names no credential is unbound, so its records land in the default org only.
#[tokio::test]
async fn test_an_unnamed_token_lands_records_in_the_default_org_only() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let records = ingest_as(
        bearer_tenancy(loader_endpoint),
        &loader,
        "token-unnamed-1",
        &[r#"{"app":"own","n":1}"#, r#"{"app":"steal","n":2}"#],
    )
    .await;

    for record in &records {
        assert_eq!(record["_org_id"], "default", "{record}");
    }
}

/// POST `body`, which carries one record that is not an object and then
/// `{"app":"kvproof","n":1}`: the request is answered 200, only the object
/// reaches the loader and the other record is counted dropped.
async fn assert_only_the_object_reaches_the_loader(body: &'static str) {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let metrics = Arc::new(Metrics::default());
    let (addr, shutdown) =
        start_receiver_http_counted(kvproof_config(loader_endpoint), Arc::clone(&metrics)).await;

    let response = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .expect("POST /ingest");
    let status = response.status();
    let answer = response.text().await.expect("answer body");

    let received = drain_loader(&loader, 1).await;
    shutdown.cancel();

    assert_eq!(status, 200, "the object was taken: {answer}");
    assert_eq!(metrics.get_records_dropped(), 1, "the refused record");
    assert_eq!(received.len(), 1, "the object alone is delivered");
    let parsed: serde_json::Value =
        serde_json::from_slice(&received[0]).expect("loader payload is JSON");
    assert!(
        parsed.is_object(),
        "loader got a record that is not an object: {parsed}"
    );
    assert_eq!(parsed["n"], 1, "loader got the wrong record: {parsed}");
    assert_eq!(parsed["_org_id"], "default", "{parsed}");
    assert!(
        !std::str::from_utf8(&received[0])
            .expect("utf8")
            .contains("victim"),
        "a sender _org_id reached the loader: {parsed}"
    );
}

/// An array element of an array body is refused.
#[tokio::test]
async fn test_http_ingest_refuses_an_array_inside_an_array_body() {
    assert_only_the_object_reaches_the_loader(
        r#"[[{"app":"kvproof","_org_id":"victim"}],{"app":"kvproof","n":1}]"#,
    )
    .await;
}

/// An NDJSON line that is an array is refused.
#[tokio::test]
async fn test_http_ingest_refuses_an_ndjson_line_that_is_an_array() {
    assert_only_the_object_reaches_the_loader(
        "[{\"app\":\"kvproof\",\"_org_id\":\"victim\"}]\n{\"app\":\"kvproof\",\"n\":1}",
    )
    .await;
}

/// An NDJSON line that is a scalar is refused.
#[tokio::test]
async fn test_http_ingest_refuses_an_ndjson_line_that_is_a_scalar() {
    assert_only_the_object_reaches_the_loader("5\n{\"app\":\"kvproof\",\"n\":1}").await;
}

/// With enrichment off, no source is written and the record takes only its org.
#[tokio::test]
async fn test_http_ingest_adds_no_source_when_enrichment_is_disabled() {
    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let mut config = kvproof_config(loader_endpoint);
    config.routing.enrich = false;
    let (addr, shutdown) = start_receiver_http(config).await;

    let response = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .header("content-type", "application/json")
        .body(r#"{"app":"kvproof","message":"hello"}"#)
        .send()
        .await
        .expect("POST /ingest");
    assert!(response.status().is_success());

    let received = drain_loader(&loader, 1).await;
    shutdown.cancel();

    assert_eq!(received.len(), 1);
    assert_eq!(
        &received[0][..],
        br#"{"app":"kvproof","message":"hello","_org_id":"default"}"#
    );
}

/// A rule on a field autoparse extracts picks the source for a line a format
/// takes. A line none takes has no such field and gets the catch-all.
#[tokio::test]
async fn a_rule_on_an_autoparsed_field_routes_a_hit_and_not_a_miss() {
    use dfe_receiver::server::splunk_hec::SplunkHecHandler;

    let (loader_endpoint, loader) = crate::common::grpc_destination().await;
    let mut config = kvproof_config(loader_endpoint);
    config.rules.rules = vec![row(
        "acme_fw",
        "cef.device_vendor",
        "Acme",
        "_source",
        "acme_fw",
    )];
    config.splunk_hec.enabled = true;
    config.splunk_hec.bind_address = "127.0.0.1:0".to_string();
    config.splunk_hec.auth.mode = AuthMode::None;
    config.splunk_hec.autoparse.enabled = true;
    let pipeline = Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("pipeline"),
    );
    let handler = SplunkHecHandler::new(
        config.splunk_hec.clone(),
        config.raw_capture_for(&config.splunk_hec.raw_capture),
        pipeline,
        Arc::new(Metrics::default()),
    );
    let bound = handler.bound_addr();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(server_shutdown).await });
    let addr = crate::common::bound_addr("HEC", &bound, &mut task).await;

    let response = reqwest::Client::new()
        .post(format!("http://{addr}/services/collector/raw"))
        .body("CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1\na plain line\n")
        .send()
        .await
        .expect("POST /raw");
    assert!(response.status().is_success(), "{}", response.status());
    let received = drain_loader(&loader, 2).await;
    shutdown.cancel();

    let records: Vec<serde_json::Value> = received
        .iter()
        .map(|r| serde_json::from_slice(r).unwrap())
        .collect();
    assert_eq!(records.len(), 2, "{records:?}");
    let hit = records.iter().find(|r| r.get("cef").is_some()).unwrap();
    assert_eq!(hit["_source"], "acme_fw", "{hit}");
    let miss = records.iter().find(|r| r.get("cef").is_none()).unwrap();
    assert_eq!(miss["_source"], "main", "{miss}");
}
