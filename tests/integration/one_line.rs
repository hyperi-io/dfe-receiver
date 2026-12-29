// Project:   dfe-receiver
// File:      tests/integration/one_line.rs
// Purpose:   A record reaches its destination on one line, whichever listener took it
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each listener takes a value with line breaks in it, and the record that
//! reaches the in-process loader holds the same value on one line. The webhook
//! intake is held to it in `protocol_kafka_roundtrip.rs`, because its records
//! go to a Kafka topic alone.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::large_futures)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dfe_receiver::config::{AuthMode, Config, SharedConfig};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::fluent::FluentHandler;
use dfe_receiver::server::gelf::GelfHandler;
use dfe_receiver::server::grpc::GrpcVectorHandler;
use dfe_receiver::server::http::HttpHandler;
use dfe_receiver::server::lumberjack::LumberjackHandler;
#[cfg(feature = "otlp")]
use dfe_receiver::server::otlp::{OtlpHandler, pb};
use dfe_receiver::server::splunk_hec::SplunkHecHandler;
use dfe_receiver::server::syslog::SyslogHandler;
use dfe_receiver::server::traits::{BoundAddr, ProtocolHandler};
#[cfg(feature = "otlp")]
use prost::Message;
use scalo::transport::grpc::GrpcTransport;
use scalo::transport::{TransportReceiver, VectorCompatClient};
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

const ANY: &str = "127.0.0.1:0";

fn config(loader: String) -> Config {
    let mut config = crate::common::config();
    config.destinations.default = "loader".into();
    config.loader.transport = "grpc".into();
    config.loader.grpc_endpoint = Some(loader);
    config.server.auth.mode = AuthMode::None;
    config.grpc.enabled = true;
    config.grpc.bind_address = ANY.into();
    #[cfg(feature = "otlp")]
    {
        config.otlp.enabled = true;
        config.otlp.grpc_bind_address = ANY.into();
        config.otlp.http_bind_address = ANY.into();
        config.otlp.auth.mode = AuthMode::None;
    }
    config.splunk_hec.enabled = true;
    config.splunk_hec.bind_address = ANY.into();
    config.splunk_hec.auth.mode = AuthMode::None;
    config.syslog.enabled = true;
    config.syslog.udp_bind_address = ANY.into();
    config.syslog.tcp_bind_address = ANY.into();
    config.syslog.accept_unauthenticated = true;
    config.syslog.autoparse.enabled = true;
    config.gelf.enabled = true;
    config.gelf.bind_address = ANY.into();
    config.gelf.accept_unauthenticated = true;
    config.fluent.enabled = true;
    config.fluent.bind_address = ANY.into();
    config.fluent.accept_unauthenticated = true;
    config.lumberjack.enabled = true;
    config.lumberjack.bind_address = ANY.into();
    config.lumberjack.accept_unauthenticated = true;
    config
}

/// Start `handler` until `shutdown`, and wait for `bound`.
async fn serve<H: ProtocolHandler + 'static>(
    handler: H,
    bound: &BoundAddr,
    shutdown: &CancellationToken,
) -> SocketAddr {
    let name = handler.name();
    let shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(shutdown).await });
    crate::common::bound_addr(name, bound, &mut task).await
}

/// A value that names its `case` and holds a break inside a string, and the
/// same value printed over several lines.
fn printed(case: &str) -> (Value, String) {
    let value = json!({ "case": case, "text": "one\r\ntwo", "list": [1, { "a": null }] });
    let printed = serde_json::to_string_pretty(&value).unwrap();
    (value, printed.replace("\n  ", "\r\n\t"))
}

/// Text of two lines that names its `case`.
fn lines(case: &str) -> String {
    format!("{case} one\ntwo")
}

fn octet_counted(message: &str) -> Vec<u8> {
    format!("{} {message}", message.len()).into_bytes()
}

fn lumberjack(event: &str) -> Vec<u8> {
    let mut frame = b"2W\0\0\0\x012J\0\0\0\x01".to_vec();
    frame.extend_from_slice(&u32::try_from(event.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(event.as_bytes());
    frame
}

fn fluent(text: &str) -> Vec<u8> {
    let record = rmpv::Value::Map(vec![("message".into(), text.into())]);
    let message = rmpv::Value::Array(vec!["tag".into(), 1_700_000_000.into(), record]);
    let mut frame = Vec::new();
    rmpv::encode::write_value(&mut frame, &message).unwrap();
    frame
}

#[cfg(feature = "otlp")]
fn otlp(text: &str) -> Vec<u8> {
    use pb::common::v1::{AnyValue, any_value::Value::StringValue};
    use pb::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    let record = LogRecord {
        body: Some(AnyValue {
            value: Some(StringValue(text.into())),
        }),
        ..LogRecord::default()
    };
    let scope_logs = vec![ScopeLogs {
        log_records: vec![record],
        ..ScopeLogs::default()
    }];
    let resource_logs = vec![ResourceLogs {
        scope_logs,
        ..ResourceLogs::default()
    }];
    pb::collector::logs::v1::ExportLogsServiceRequest { resource_logs }.encode_to_vec()
}

/// Whether `want` is `value`, or anywhere in it.
fn holds(value: &Value, want: &Value) -> bool {
    value == want
        || match value {
            Value::Object(members) => members.values().any(|value| holds(value, want)),
            Value::Array(items) => items.iter().any(|value| holds(value, want)),
            _ => false,
        }
}

#[tokio::test]
async fn every_listener_hands_a_record_on_as_one_line() {
    let (endpoint, loader) = crate::common::grpc_destination().await;
    let config = config(endpoint);
    let shared = SharedConfig::new(config.clone());
    let pipeline = PipelineState::new(shared, CancellationToken::new()).await;
    let pipeline = Arc::new(pipeline.unwrap());
    let metrics = Arc::new(Metrics::default());
    let shutdown = CancellationToken::new();
    let parts = || (Arc::clone(&pipeline), Arc::clone(&metrics));

    let (state, counts) = parts();
    let handler = HttpHandler::new(ANY.into(), state, counts);
    let bound = handler.bound_addr();
    let http = serve(handler, &bound, &shutdown).await;
    let (state, counts) = parts();
    let capture = config.raw_capture_for(&config.splunk_hec.raw_capture);
    let handler = SplunkHecHandler::new(config.splunk_hec.clone(), capture, state, counts);
    let bound = handler.bound_addr();
    let hec = serve(handler, &bound, &shutdown).await;
    #[cfg(feature = "otlp")]
    let otlp_http = {
        let (state, counts) = parts();
        let handler = OtlpHandler::new(config.otlp.clone(), state, counts);
        let bound = handler.http_bound_addr();
        serve(handler, &bound, &shutdown).await
    };
    let (state, counts) = parts();
    let handler = GrpcVectorHandler::new(config.clone(), state, counts);
    let bound = handler.bound_addr();
    let vector = serve(handler, &bound, &shutdown).await;
    let (state, counts) = parts();
    let capture = config.raw_capture_for(&config.syslog.raw_capture);
    let handler = SyslogHandler::new(config.syslog.clone(), capture, state, counts);
    let bound = handler.tcp_bound_addr();
    let syslog = serve(handler, &bound, &shutdown).await;
    let (state, counts) = parts();
    let handler = GelfHandler::new(config.gelf.clone(), state, counts);
    let bound = handler.bound_addr();
    let gelf = serve(handler, &bound, &shutdown).await;
    let (state, counts) = parts();
    let handler = FluentHandler::new(config.fluent.clone(), state, counts);
    let bound = handler.bound_addr();
    let fluentd = serve(handler, &bound, &shutdown).await;
    let (state, counts) = parts();
    let handler = LumberjackHandler::new(config.lumberjack.clone(), state, counts);
    let bound = handler.bound_addr();
    let beats = serve(handler, &bound, &shutdown).await;

    let mut wanted = Vec::new();
    let mut object = |case: &str| {
        let (value, text) = printed(case);
        wanted.push(value);
        format!("{{\r\n\"in\":\n{text}}}")
    };
    let element = object("http array");
    let batched = object("http events");
    let event = object("hec event");
    let posts = [
        (http, "/ingest", "application/json", object("http object")),
        (
            http,
            "/ingest",
            "application/json",
            format!("[\n{element}\n]"),
        ),
        (
            http,
            "/ingest",
            "application/json",
            format!("{{\"events\":\n[{batched}]}}"),
        ),
        (
            hec,
            "/services/collector/event",
            "application/json",
            format!("{{\"event\":\n{event}}}"),
        ),
    ];
    let client = reqwest::Client::new();
    let post = async |addr: SocketAddr, path: &str, kind: &str, body: Vec<u8>| {
        let request = client
            .post(format!("http://{addr}{path}"))
            .header("content-type", kind);
        let status = request.body(body).send().await.unwrap().status();
        assert!(status.is_success(), "{path}: {status}");
    };
    for (addr, path, kind, body) in posts {
        post(addr, path, kind, body.into_bytes()).await;
    }
    // `/raw` splits on a line feed alone, so the other break is left in the line.
    let raw = object("hec raw").replace('\n', "\r");
    post(
        hec,
        "/services/collector/raw",
        "text/plain",
        raw.clone().into_bytes(),
    )
    .await;
    let (pushed, _) = printed("vector");
    let sent = VectorCompatClient::connect_lazy(&format!("http://{vector}"))
        .unwrap()
        .send_events(&[json!({ "in": pushed })])
        .await;
    sent.unwrap();
    let in_syslog = object("syslog");
    let in_beats = object("lumberjack");
    let gelf_message = json!({"version": "1.1", "host": "h", "short_message": lines("gelf")});
    let gelf_message = serde_json::to_string_pretty(&gelf_message).unwrap() + "\0";
    let frames = [
        (
            syslog,
            octet_counted(&format!("<14>Oct 31 10:00:00 host app: {in_syslog}")),
        ),
        (beats, lumberjack(&in_beats)),
        (gelf, gelf_message.into_bytes()),
        (fluentd, fluent(&lines("fluent"))),
    ];
    let mut connections = Vec::new();
    for (addr, frame) in frames {
        let mut connection = TcpStream::connect(addr).await.unwrap();
        connection.write_all(&frame).await.unwrap();
        connections.push(connection);
    }
    #[cfg(feature = "otlp")]
    {
        let body = otlp(&lines("otlp"));
        post(otlp_http, "/v1/logs", "application/x-protobuf", body).await;
        wanted.push(lines("otlp").into());
    }
    let body = format!("<feed>\n<entry>{}</entry>\n</feed>", lines("xml"));
    post(http, "/ingest", "application/xml", body.into_bytes()).await;

    // `/raw` takes the line as text.
    wanted.retain(|value| value["case"] != "hec raw");
    wanted.push(raw.into());
    wanted.push(pushed);
    wanted.extend(["gelf", "fluent", "xml"].map(|case| lines(case).into()));

    let landed = landed(&loader, wanted.len()).await;
    shutdown.cancel();
    for want in &wanted {
        let found = landed.iter().filter(|record| holds(record, want)).count();
        assert_eq!(found, 1, "{want} in {landed:?}");
    }
    assert_eq!(landed.len(), wanted.len(), "{landed:?}");
}

/// The records `loader` receives, each on one line, until it has `wanted` of
/// them and no more come.
async fn landed(loader: &GrpcTransport, wanted: usize) -> Vec<Value> {
    let mut landed: Vec<Value> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        let batch = loader.recv(wanted).await;
        let before = landed.len();
        for record in batch.into_iter().flat_map(|batch| batch.records) {
            let text = std::str::from_utf8(&record.payload).unwrap();
            assert!(!text.contains(['\n', '\r']), "over several lines: {text}");
            landed.push(serde_json::from_str(text).unwrap());
        }
        if landed.len() >= wanted && landed.len() == before {
            break;
        }
    }
    landed
}

/// A record that fails validation goes to a destination where there is no
/// dead-letter queue, changed as one that passes is.
#[tokio::test]
async fn a_record_with_no_dead_letter_queue_is_handed_on_as_one_line() {
    let (endpoint, loader) = crate::common::grpc_destination().await;
    let mut config = config(endpoint);
    config.routing.dlq.enabled = false;
    config.validation.required_fields = vec!["missing".into()];
    let state = PipelineState::new(SharedConfig::new(config), CancellationToken::new()).await;
    let handler = HttpHandler::new(ANY.into(), Arc::new(state.unwrap()), Arc::default());
    let bound = handler.bound_addr();
    let shutdown = CancellationToken::new();
    let http = serve(handler, &bound, &shutdown).await;

    let sent = json!({ "message": "m", "event": { "original": "m" }, "list": [1, 2] });
    let answer = reqwest::Client::new()
        .post(format!("http://{http}/ingest"))
        .header("content-type", "application/json")
        .body(serde_json::to_string_pretty(&sent).unwrap())
        .send()
        .await
        .unwrap();
    assert!(answer.status().is_success(), "{}", answer.status());
    let landed = landed(&loader, 1).await;
    shutdown.cancel();
    assert_eq!(landed.len(), 1);
    assert_eq!(landed[0]["list"], sent["list"]);
    assert!(landed[0].get("event").is_none(), "{landed:?}");
}
