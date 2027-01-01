// Project:   dfe-receiver
// File:      tests/integration/relay_otlp.rs
// Purpose:   A relay's blocks over both OTLP ports, to a real broker
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! scalo's OTLP sender, which counts a block as delivered only on an answer
//! with the number of its records, against both OTLP ports of the receiver.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use dfe_receiver::config::{AuthMode, Config};
use dfe_receiver::relay::block::{RECORDS_HEADER, STORED_HEADER, now_ms};
use dfe_receiver::relay::metrics::{
    DEAD_LETTERED, LAST_CONTACT, LETTERS, REFUSED, SITE_GAUGES, SITE_LAST_STORED, SITE_QUEUE,
    STORED,
};
use dfe_receiver::relay::outbound::dead_letter;
use dfe_receiver::relay::site::MAX_RECORD;
use dfe_receiver::server::otlp::pb;
use pb::collector::logs::v1::ExportLogsServiceRequest;
use pb::collector::logs::v1::logs_service_client::LogsServiceClient;
use pb::collector::metrics::v1::ExportMetricsServiceRequest;
use pb::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use pb::collector::trace::v1::ExportTraceServiceRequest;
use pb::common::v1::{AnyValue, KeyValue, any_value::Value as Body};
use pb::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use pb::metrics::v1::metric::Data;
use pb::metrics::v1::number_data_point::Value as Number;
use pb::metrics::v1::{Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics};
use pb::resource::v1::Resource;
use pb::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use reqwest::StatusCode;
use scalo::transport::otlp::{OtlpConfig, OtlpProtocol, OtlpTransport, StoredCount};
use scalo::transport::{
    LinkFault, PayloadFormat, Record, RecordMeta, SendResult, TransportError, TransportSender,
};
use serde_json::Value;

use super::{
    Changes, DEAD, PLAIN, TOKEN, config, dead_letters, held, landed, numbers, proxy, record,
    refused, with_token,
};
use crate::common::peers::{Cases, Receiver, Reload, free_addr};
use crate::common::{
    KafkaTestConfig, create_topic, eventually, kafka_backend, kafka_consumer, test_topic_suffix,
};

/// One OTLP port of a receiver.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Port {
    pub(crate) protocol: OtlpProtocol,
    pub(crate) addr: SocketAddr,
}

/// `base` listening for HTTP, OTLP over gRPC and OTLP over HTTP on `addrs`, each
/// with the auth `base` gives it.
fn on_ports(base: &Config, addrs: [SocketAddr; 3]) -> Config {
    let [http, otlp_grpc, otlp_http] = addrs.map(|addr| addr.to_string());
    let mut config = base.clone();
    config.server.bind_address = http;
    config.otlp.enabled = true;
    config.otlp.grpc_bind_address = otlp_grpc;
    config.otlp.http_bind_address = otlp_http;
    config.otlp.acknowledgements.enabled = true;
    config
}

/// `base` with the auth of its HTTP port on the OTLP ports, and none on `/ingest`.
fn otlp_alone(base: &Config) -> Config {
    let mut config = base.clone();
    config.otlp.auth = std::mem::take(&mut config.server.auth);
    config.server.auth.mode = AuthMode::None;
    config
}

/// `base` listening on `addrs`, as [`on_ports`] and [`otlp_alone`] set it.
pub(crate) fn listening(base: &Config, addrs: [SocketAddr; 3]) -> Config {
    on_ports(&otlp_alone(base), addrs)
}

/// Start the built receiver on `base` with both OTLP ports, as [`listening`]
/// sets them.
async fn start(base: &Config) -> (Receiver, [Port; 2]) {
    let (receiver, _, ports) = launch(otlp_alone(base), None).await;
    (receiver, ports)
}

/// Start the built receiver on `base` with `/ingest` and both OTLP ports, each
/// with the auth `base` gives it. No file it writes grows past `largest_file`
/// 512-byte blocks, where given.
async fn launch(base: Config, largest_file: Option<u32>) -> (Receiver, SocketAddr, [Port; 2]) {
    let started = Receiver::start_as_is(largest_file, || {
        let [http, otlp_grpc, otlp_http] = [free_addr(), free_addr(), free_addr()];
        let config = on_ports(&base, [http, otlp_grpc, otlp_http]);
        let ports = [
            (OtlpProtocol::Grpc, otlp_grpc),
            (OtlpProtocol::Http, otlp_http),
        ];
        let ports = ports.map(|(protocol, addr)| Port { protocol, addr });
        (config, vec![http, otlp_grpc, otlp_http], (http, ports))
    });
    let (receiver, (ingest, ports)) = started.await.expect("receiver");
    (receiver, ingest, ports)
}

/// Send `payloads` to `port` as one block of `site-a`, as a site does.
async fn send(port: Port, payloads: Vec<String>) -> SendResult {
    let payloads = payloads.into_iter();
    let records: Vec<Record> = payloads.map(|payload| record_of(payload, &[])).collect();
    send_as(port, TOKEN, &records).await
}

/// `payload` as a site sends it, with `headers`.
pub(crate) fn record_of(payload: String, headers: &[(&str, &str)]) -> Record {
    let headers = headers.iter();
    Record {
        payload: payload.into(),
        key: None,
        headers: headers
            .map(|(name, value)| ((*name).into(), value.to_string().into()))
            .collect(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

/// Send `records` to `port` as one block of the site whose token is `token`.
pub(crate) async fn send_as(port: Port, token: &str, records: &[Record]) -> SendResult {
    sender_of(port, token).send_batch(records).await
}

/// The sender the site whose token is `token` sends its blocks to `port` with.
fn sender_of(port: Port, token: &str) -> OtlpTransport {
    OtlpTransport::new(&OtlpConfig {
        endpoint: format!("http://{}", port.addr),
        protocol: port.protocol,
        headers: BTreeMap::from([("authorization".into(), format!("Bearer {token}").into())]),
        stored_count: Some(StoredCount::new(RECORDS_HEADER, STORED_HEADER)),
        timeout_ms: 60_000,
        ..OtlpConfig::default()
    })
    .expect("a sender")
}

/// One log record for each of `bodies`.
fn logs(bodies: Vec<Body>) -> ExportLogsServiceRequest {
    let log_records = bodies
        .into_iter()
        .map(|body| LogRecord {
            body: Some(AnyValue { value: Some(body) }),
            ..LogRecord::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records,
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    }
}

/// `POST body` to `path` with `counts`. Returns what the sender is told and
/// the number answered.
async fn post(
    addr: SocketAddr,
    path: &str,
    token: &str,
    counts: &[&str],
    body: Vec<u8>,
) -> (String, Option<String>) {
    let mut request = reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("content-type", "application/x-protobuf")
        .bearer_auth(token)
        .body(body);
    for count in counts {
        request = request.header(RECORDS_HEADER, *count);
    }
    let answer = request.send().await.expect("an answer");
    let stored = answer.headers().get(STORED_HEADER);
    let stored = stored.map(|count| count.to_str().unwrap().to_owned());
    let told = match answer.status() {
        StatusCode::OK if answer.bytes().await.unwrap().is_empty() => "taken".into(),
        StatusCode::BAD_REQUEST => "refused".into(),
        StatusCode::PAYLOAD_TOO_LARGE => "too large".into(),
        StatusCode::SERVICE_UNAVAILABLE => "busy".into(),
        other => other.to_string(),
    };
    (told, stored)
}

/// Send `logs` to `port` with `counts`, as [`post`] does.
async fn export(
    port: Port,
    token: &str,
    counts: &[&str],
    logs: ExportLogsServiceRequest,
) -> (String, Option<String>) {
    if matches!(port.protocol, OtlpProtocol::Http) {
        return post(port.addr, "/v1/logs", token, counts, logs.encode_to_vec()).await;
    }
    let client = LogsServiceClient::connect(format!("http://{}", port.addr)).await;
    let request = with_counts(logs, token, counts);
    let answer = client.unwrap().export(request).await;
    told(answer, |answer| answer.partial_success.is_none())
}

/// Send `metrics` to `port` with `counts`, as [`post`] does.
async fn export_metrics(
    port: Port,
    token: &str,
    counts: &[&str],
    metrics: ExportMetricsServiceRequest,
) -> (String, Option<String>) {
    if matches!(port.protocol, OtlpProtocol::Http) {
        let body = metrics.encode_to_vec();
        return post(port.addr, "/v1/metrics", token, counts, body).await;
    }
    let client = MetricsServiceClient::connect(format!("http://{}", port.addr)).await;
    let request = with_counts(metrics, token, counts);
    let answer = client.unwrap().export(request).await;
    told(answer, |answer| answer.partial_success.is_none())
}

fn with_counts<T>(message: T, token: &str, counts: &[&str]) -> tonic::Request<T> {
    let mut request = with_token(message, token);
    for count in counts {
        let count = count.parse().unwrap();
        request.metadata_mut().append(RECORDS_HEADER, count);
    }
    request
}

/// What a gRPC sender is told, in the words of [`post`], and the number answered.
fn told<T>(
    answer: Result<tonic::Response<T>, tonic::Status>,
    is_whole: impl Fn(&T) -> bool,
) -> (String, Option<String>) {
    let (told, metadata) = match answer {
        Ok(answer) => {
            let whole = is_whole(answer.get_ref());
            let told = if whole { "taken" } else { "partly taken" };
            (told.to_owned(), answer.metadata().clone())
        }
        Err(status) => {
            let told = match status.code() {
                tonic::Code::InvalidArgument => "refused".into(),
                tonic::Code::ResourceExhausted if status.message().contains("too large") => {
                    "too large".into()
                }
                tonic::Code::Unavailable => "busy".into(),
                other => format!("{other:?} {}", status.message()),
            };
            (told, status.metadata().clone())
        }
    };
    let stored = metadata.get(STORED_HEADER);
    let stored = stored.map(|count| count.to_str().unwrap().to_owned());
    (told, stored)
}

/// The `site-a` series `name`, with `labels` after its site.
pub(crate) async fn counted(receiver: &Receiver, name: &str, labels: &str) -> f64 {
    let series = format!("{name}{{site=\"site-a\"{labels}}}");
    receiver.metric(&series).await.unwrap_or_default()
}

/// A block is stored and counted on each port, its good records as they were
/// sent. A sender that is no site gets the answer and the record it always did.
#[tokio::test]
async fn a_block_over_each_otlp_port_is_stored_and_counted() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let [web, dns, main] = ["web", "dns", "main"].map(|source| format!("{source}{suffix}"));
    for topic in [&web, &dns, &main] {
        create_topic(&kf, topic, &[]).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let (receiver, ports) = start(&config(&kf, &suffix, dir.path())).await;

    let mut cases = Cases::default();
    for (done, port) in (0_u32..).zip(ports) {
        let n = u64::from(done) * 10;
        let mut padded = record("acme", "web", n + 1).to_string();
        padded.push(' ');
        let block = vec![
            padded,
            record("beta", "dns", n + 2).to_string(),
            record("other", "web", n + 3).to_string(),
            // A record with nothing in it is still one of the block's.
            String::new(),
        ];
        let sent = send(port, block).await;
        cases.check(&format!("{port:?} confirms"), sent.is_ok(), || {
            format!("{sent:?}")
        });
        let blocks = f64::from(done + 1);
        for (name, labels, expected) in [
            (STORED, "", 2.0 * blocks),
            (DEAD_LETTERED, ",reason=\"not_allowed\"", blocks),
            (DEAD_LETTERED, ",reason=\"invalid\"", blocks),
        ] {
            let count = counted(&receiver, name, labels).await;
            cases.check(
                &format!("{port:?} {name}{labels}"),
                (count - expected).abs() < 0.5,
                || format!("{count}, not {expected}"),
            );
        }

        let marker = format!("ordinary-{done}");
        let ordinary = logs(vec![Body::StringValue(marker.clone())]);
        let answer = export(port, PLAIN, &[], ordinary).await;
        cases.check(
            &format!("{port:?} takes an ordinary export"),
            answer == ("taken".into(), None),
            || format!("{answer:?}"),
        );
    }
    for (topic, org, source, expected) in [
        (&web, "acme", "web", [1, 11]),
        (&dns, "beta", "dns", [2, 12]),
    ] {
        for (mut stored, n) in landed(&kf, topic, 2).await.into_iter().zip(expected) {
            let relayed = stored.as_object_mut().unwrap().remove("_timestamp_relayed");
            cases.check(
                &format!("record {n}"),
                relayed.is_some() && stored == record(org, source, n),
                || format!("{relayed:?} {stored}"),
            );
        }
    }
    let ordinary = landed(&kf, &main, 2).await;
    for done in 0..2 {
        let marker = format!("ordinary-{done}");
        // It went through the converter and the rules, unlike a block's record.
        let converted = ordinary.iter().any(|record: &Value| {
            record["_source"] == "main"
                && record["_timestamp_relayed"].is_null()
                && record.to_string().contains(&marker)
        });
        cases.check(&marker, converted, || format!("{ordinary:?}"));
    }
    cases.finish(|| receiver.log_text());
}

/// A block that isn't what its count says, or that can't be stored, is refused
/// whole on each port and counted by why. A site halves the ones too large.
#[tokio::test]
async fn a_block_over_otlp_that_cannot_be_stored_is_refused_whole() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&kf, &suffix, dir.path());
    let overrides = &mut config.kafka.librdkafka_overrides;
    overrides.insert("allow.auto.create.topics".into(), "false".into());
    let (receiver, ports) = start(&config).await;

    let text = |record: Value| Body::StringValue(record.to_string());
    let good = || text(record("acme", "web", 1));
    let two = || vec![good(), Body::BytesValue(b"not json".to_vec())];
    let mut long = record("acme", "web", 2);
    long["fill"] = "x".repeat(MAX_RECORD).into();
    let unserved = record("beta", "dns", 3);
    // (case, token, counts, bodies, what the sender is told, what it is counted under)
    let refusals = || {
        [
            ("no count", TOKEN, &[][..], two(), "refused", "no_count"),
            ("zero", TOKEN, &["0"], two(), "refused", "bad_count"),
            (
                "two counts",
                TOKEN,
                &["2", "2"],
                two(),
                "refused",
                "bad_count",
            ),
            ("too low", TOKEN, &["1"], two(), "refused", "wrong_count"),
            ("too high", TOKEN, &["3"], two(), "refused", "wrong_count"),
            (
                "a body that is a number",
                TOKEN,
                &["2"],
                vec![good(), Body::IntValue(1)],
                "refused",
                "broken_body",
            ),
            (
                "too many records",
                TOKEN,
                &["100001"],
                two(),
                "too large",
                "too_many",
            ),
            (
                "a record too long",
                TOKEN,
                &["2"],
                vec![good(), text(long.clone())],
                "too large",
                "record_too_large",
            ),
            ("no site", PLAIN, &["2"], two(), "refused", ""),
        ]
    };
    let mut cases = Cases::default();
    for port in ports {
        for (case, token, counts, bodies, told, reason) in refusals() {
            let before = refused(&receiver, reason).await;
            let all = receiver.metrics(REFUSED_SERIES).await;
            let answer = export(port, token, counts, logs(bodies)).await;
            // A sender that is no site moves no site's series.
            let counted = if reason.is_empty() {
                f64::from(u8::from(receiver.metrics(REFUSED_SERIES).await != all))
            } else {
                refused(&receiver, reason).await - before
            };
            let expected = if reason.is_empty() { 0.0 } else { 1.0 };
            cases.check(
                &format!("{port:?}, {case}"),
                answer == (told.to_owned(), None) && (counted - expected).abs() < 0.5,
                || format!("{answer:?}, counted {counted}"),
            );
        }
        let sent = send(port, vec![long.to_string()]).await;
        let too_large = matches!(
            sent,
            SendResult::Reject(TransportError::MessageTooLarge { .. })
        );
        cases.check(&format!("{port:?} names the size"), too_large, || {
            format!("{sent:?}")
        });
        let sent = send(port, vec![unserved.to_string()]).await;
        let waits = matches!(sent, SendResult::RetryAfter(_));
        cases.check(&format!("{port:?} names a wait"), waits, || {
            format!("{sent:?}")
        });
    }

    let [_, http] = ports;
    let spans = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span::default()],
                ..ScopeSpans::default()
            }],
            ..ResourceSpans::default()
        }],
    };
    for (path, body, reason) in [
        ("/v1/traces", spans.encode_to_vec(), "not_logs"),
        ("/v1/logs", vec![0xff; 3], "broken_body"),
    ] {
        let before = refused(&receiver, reason).await;
        let answer = post(http.addr, path, TOKEN, &["1"], body).await;
        let counted = refused(&receiver, reason).await - before;
        cases.check(
            reason,
            answer == ("refused".into(), None) && (counted - 1.0).abs() < 0.5,
            || format!("{answer:?}, counted {counted}"),
        );
    }

    let landed = held(&kf, &web).await;
    cases.check("nothing landed", landed == 0, || landed.to_string());
    for port in ports {
        let before = refused(&receiver, "no_topic").await;
        let bodies = vec![good(), text(unserved.clone())];
        let answer = export(port, TOKEN, &["2"], logs(bodies)).await;
        let counted = refused(&receiver, "no_topic").await - before;
        cases.check(
            &format!("{port:?}, a topic not served"),
            answer == ("busy".to_owned(), None) && (counted - 1.0).abs() < 0.5,
            || format!("{answer:?}, counted {counted}"),
        );
    }

    let landed = held(&kf, &web).await;
    // The good record beside one with no topic may be delivered before the block is refused.
    let beside_unserved = ports.len() as u64;
    cases.check("nothing else landed", landed <= beside_unserved, || {
        landed.to_string()
    });
    let dead = dir.path().join(DEAD);
    let dead = if dead.exists() {
        dead_letters(&dead)
    } else {
        String::new()
    };
    cases.check("nothing is dead-lettered", dead.is_empty(), || dead.clone());
    cases.finish(|| receiver.log_text());
}

const REFUSED_SERIES: &str = "receiver_relay_blocks_refused_total";

/// A block over a port's size limit, or over what one request may take in
/// memory, is stored in the halves its site sends next.
#[tokio::test]
async fn a_block_over_a_limit_is_stored_in_halves() {
    const KIB: usize = 1024;
    const RECORDS: u64 = 8;
    type Limit = fn(&mut Config);
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let limits: [(&str, &str, usize, Limit); 2] = [
        ("the size limit", "broken_body", 20 * KIB, |config| {
            config.otlp.max_message_size = 64 * KIB;
            config.server.max_body_size = 64 * KIB;
        }),
        ("memory", "not_stored", 700 * KIB, |config| {
            config.server.max_request_memory = 16 * KIB * KIB;
        }),
    ];
    let mut cases = Cases::default();
    for (limit, reason, fill, set) in limits {
        let suffix = test_topic_suffix();
        let web = format!("web{suffix}");
        create_topic(&kf, &web, &[]).await;
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&kf, &suffix, dir.path());
        set(&mut config);
        let (receiver, ports) = start(&config).await;
        for (first, port) in [0, RECORDS].into_iter().zip(ports) {
            let before = refused(&receiver, reason).await;
            let block = (first..first + RECORDS).map(|n| {
                let mut record = record("acme", "web", n);
                record["fill"] = "x".repeat(fill).into();
                record.to_string()
            });
            let sent = send(port, block.collect()).await;
            let halved = refused(&receiver, reason).await - before;
            let stored: BTreeSet<u64> = numbers(&kf, &web).await;
            cases.check(
                &format!("{port:?}, {limit}"),
                sent.is_ok() && halved >= 1.0 && stored == (0..first + RECORDS).collect(),
                || {
                    format!(
                        "{sent:?}, {halved} refused, {stored:?}\n{}",
                        receiver.log_text()
                    )
                },
            );
        }
    }
    cases.finish(String::new);
}

/// `otlp.http_max_hold_ms` is an exporter's wait. A block's sender is held for
/// as long as its records take.
#[tokio::test]
async fn a_block_over_http_outwaits_the_hold_of_an_exporter() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    for source in ["web", "main"] {
        create_topic(&kf, &format!("{source}{suffix}"), &[]).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&kf, &suffix, dir.path());
    config.otlp.http_max_hold_ms = 200;
    let overrides = &mut config.kafka.librdkafka_overrides;
    overrides.insert("linger.ms".into(), "2000".into());
    let (receiver, [_, http]) = start(&config).await;

    let exporter = logs(vec![Body::StringValue("ordinary".into())]);
    let answer = export(http, PLAIN, &[], exporter).await;
    assert_eq!(answer, ("busy".into(), None), "{}", receiver.log_text());

    let started = tokio::time::Instant::now();
    let sent = send(http, vec![record("acme", "web", 1).to_string()]).await;
    assert!(sent.is_ok(), "{sent:?}\n{}", receiver.log_text());
    assert!(started.elapsed() > Duration::from_millis(200));
}

/// A site's own dead letters go to central's under the site's name and reason,
/// whichever way their block came, and count as records of it. A block is
/// refused while one of them can't be written.
#[tokio::test]
async fn a_sites_dead_letters_are_kept_in_centrals() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&kf, &suffix, dir.path());
    // A dead letter has no `n`, and is none the worse for it.
    config.validation.required_fields = vec!["n".into()];
    config.otlp.auth = config.server.auth.clone();
    // 64 KiB a file, and one letter of each block is over it.
    let (receiver, ingest, ports) = launch(config, Some(128)).await;

    let block = |way: usize| {
        let letter = |raw: &[u8], reason: &str, org: Option<&str>, source: Option<&str>| {
            let raw = [format!("{way} ").as_bytes(), raw].concat();
            let letter = dead_letter(&raw, reason, org, source).payload;
            String::from_utf8(letter.to_vec()).unwrap()
        };
        vec![
            record("acme", "web", way as u64).to_string(),
            letter(br#"{"_org_id":"beta"}"#, "too\u{7}_large", None, None),
            letter(b"\xff", "invalid", Some("acme"), Some("web")),
            letter(&[b'x'; 100 * 1024], "too_large", None, Some("dns")),
            letter(b"off the list", "invalid", Some("other"), None),
        ]
    };
    let offer = async |way: usize| match way {
        0 => {
            let lines = block(way).join("\n") + "\n";
            let (status, stored) = super::post(ingest, TOKEN, &["5"], lines).await;
            assert!(status.is_success() || status == StatusCode::SERVICE_UNAVAILABLE);
            stored == Some("5".into())
        }
        way => send(ports[way - 1], block(way)).await.is_ok(),
    };
    let mut cases = Cases::default();
    for way in 0..3 {
        let before = refused(&receiver, "not_stored").await;
        let confirmed = offer(way).await;
        let counted = refused(&receiver, "not_stored").await - before;
        cases.check(
            &format!("way {way} is refused"),
            !confirmed && counted > 0.5,
            || format!("confirmed: {confirmed}, refused {counted}"),
        );
    }
    receiver.lift_file_limit().await.expect("lift the limit");
    for way in 0..3 {
        let confirmed = offer(way).await;
        cases.check(&format!("way {way} is confirmed"), confirmed, String::new);
    }

    let dead = dead_letters(&dir.path().join(DEAD));
    // The write that failed can leave a part of a line.
    let entries = dead
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok());
    let entries: Vec<Value> = entries.collect();
    let off_list = "site site-a: relayed record's _org_id and _source are not on its site's list";
    for way in 0..3 {
        let expected = [
            ("site site-a: too_large", Value::Null, Value::Null),
            ("site site-a: invalid", "acme".into(), "web".into()),
            ("site site-a: too_large", Value::Null, "dns".into()),
            (off_list, Value::Null, Value::Null),
        ];
        for (letter, (reason, org, source)) in block(way)[1..].iter().zip(expected) {
            let mut letter: Value = serde_json::from_str(letter).unwrap();
            let text = letter["_raw"].take();
            let kept = entries.iter().find(|entry| entry["_json"]["_raw"] == text);
            let is_kept = kept.is_some_and(|entry| {
                entry["reason"] == reason && entry["_org_id"] == org && entry["_source"] == source
            });
            let said = kept.map(|entry| (&entry["reason"], &entry["_org_id"], &entry["_source"]));
            cases.check(
                &format!("way {way}, {letter}"),
                is_kept && !dead.contains("\\u0007"),
                || format!("{said:?}"),
            );
        }
    }
    for (name, labels, expected) in [
        (STORED, "", 3.0),
        (LETTERS, "", 9.0),
        (DEAD_LETTERED, ",reason=\"not_allowed\"", 3.0),
        (DEAD_LETTERED, ",reason=\"invalid\"", 0.0),
    ] {
        let count = counted(&receiver, name, labels).await;
        cases.check(
            &format!("{name}{labels}"),
            (count - expected).abs() < 0.5,
            || format!("{count}, not {expected}"),
        );
    }
    let landed = numbers(&kf, &web).await;
    cases.check(
        "the good records",
        landed == BTreeSet::from([0, 1, 2]),
        || format!("{landed:?}"),
    );
    cases.finish(|| receiver.log_text());
}

/// A site takes a block as stored on central's own count of it alone, whatever a
/// proxy between them says.
#[tokio::test]
async fn a_block_over_otlp_is_confirmed_by_its_count_alone() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    create_topic(&kf, &format!("web{suffix}"), &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let (receiver, ports) = start(&config(&kf, &suffix, dir.path())).await;

    let mut cases = Cases::default();
    for port in ports {
        // (what the proxy changes, the fault the site is left with, the records central stores)
        for (changes, fault, expected) in [
            (Changes::Nothing, None, 2.0),
            (Changes::UnknownHeaders, Some(LinkFault::Unconfirmed), 2.0),
            (Changes::Claimed, Some(LinkFault::Refused), 0.0),
            (Changes::Stored, Some(LinkFault::Unconfirmed), 2.0),
            (Changes::Everything, Some(LinkFault::Unconfirmed), 0.0),
        ] {
            let through = Port {
                addr: proxy(port.addr, changes).await,
                ..port
            };
            let before = counted(&receiver, STORED, "").await;
            let block = [1, 2].map(|n| record_of(record("acme", "web", n).to_string(), &[]));
            let sender = sender_of(through, TOKEN);
            let sent = sender.send_batch(&block).await;
            let left = sender.link_fault();
            let stored = counted(&receiver, STORED, "").await - before;
            cases.check(
                &format!("{:?}, {changes:?}", port.protocol),
                sent.is_ok() == fault.is_none() && left == fault && (stored - expected).abs() < 0.5,
                || format!("{sent:?}, {left:?}, {stored} stored"),
            );
        }
    }
    cases.finish(|| receiver.log_text());
}

/// One gauge for each of `values`, from a resource and points that say they
/// are `site-b`'s.
fn gauges(values: &[(&str, Number)]) -> ExportMetricsServiceRequest {
    let says_site_b = || {
        vec![KeyValue {
            key: "site".into(),
            value: Some(AnyValue {
                value: Some(Body::StringValue("site-b".into())),
            }),
            ..KeyValue::default()
        }]
    };
    let metrics = values.iter().map(|(name, value)| Metric {
        name: (*name).into(),
        data: Some(Data::Gauge(Gauge {
            data_points: vec![NumberDataPoint {
                attributes: says_site_b(),
                time_unix_nano: 1,
                value: Some(*value),
                ..NumberDataPoint::default()
            }],
        })),
        ..Metric::default()
    });
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: says_site_b(),
                ..Resource::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: metrics.collect(),
                ..ScopeMetrics::default()
            }],
            ..ResourceMetrics::default()
        }],
    }
}

/// The most points one export may carry.
const MAX_POINTS: usize = 100_000;

/// One gauge of `count` points.
fn points(count: usize) -> ExportMetricsServiceRequest {
    let mut export = gauges(&[(SITE_QUEUE, Number::AsInt(1))]);
    let metric = &mut export.resource_metrics[0].scope_metrics[0].metrics[0];
    let point = NumberDataPoint {
        value: Some(Number::AsInt(1)),
        ..NumberDataPoint::default()
    };
    metric.data = Some(Data::Gauge(Gauge {
        data_points: vec![point; count],
    }));
    export
}

/// `base` with one more relay credential, `site`, whose token is `token`.
fn with_site(base: &Config, site: &str, token: &str) -> Config {
    let mut config = base.clone();
    let source = config.server.auth.bearer.secret_source.as_deref().unwrap();
    let path = source.trim_start_matches("file:");
    let mut tokens = std::fs::read_to_string(path).unwrap();
    tokens.push_str(&format!("{site}:{token}\n"));
    std::fs::write(path, tokens).unwrap();
    let credentials = &mut config.ingest_bindings.credentials;
    let like = credentials["site-a"].clone();
    credentials.insert(site.into(), like);
    config
}

/// When each site last made contact, by its series on `/metrics`.
async fn contacts(receiver: &Receiver) -> BTreeMap<String, f64> {
    receiver.metrics(&format!("{LAST_CONTACT}{{")).await
}

fn contact_of(site: &str) -> String {
    format!("{LAST_CONTACT}{{site=\"{site}\"}}")
}

/// Every record on the topics of `suffix`, by topic.
async fn all_held(kf: &KafkaTestConfig, suffix: &str) -> BTreeMap<String, u64> {
    use rdkafka::consumer::Consumer;

    let consumer = kafka_consumer(kf, &format!("main{suffix}")).expect("consumer");
    let names = tokio::task::spawn_blocking(move || {
        let cluster = consumer.fetch_metadata(None, Duration::from_secs(30));
        let cluster = cluster.expect("the cluster's topics");
        let names = cluster.topics().iter().map(|topic| topic.name().to_owned());
        names.collect::<Vec<_>>()
    });
    let mut all = BTreeMap::new();
    for name in names.await.unwrap() {
        if name.ends_with(suffix) {
            let records = held(kf, &name).await;
            all.insert(name, records);
        }
    }
    all
}

/// Each request that signs in as a site moves that site's last contact and no
/// other's, on `/ingest` and both OTLP ports, whether or not its block is stored.
#[tokio::test]
async fn a_sites_last_contact_is_any_request_it_signed_in_for() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    for source in ["main", "web", "dns"] {
        create_topic(&kf, &format!("{source}{suffix}"), &[]).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut config = with_site(
        &config(&kf, &suffix, dir.path()),
        "site-b",
        "token-site-b-1",
    );
    // Behind site-a, so it never signs in here and has no last contact.
    config = with_site(&config, "site-d", "token-site-d-1");
    let credentials = &mut config.ingest_bindings.credentials;
    let site_a = credentials.get_mut("site-a").and_then(|a| a.relay.as_mut());
    site_a.unwrap().forwards = vec!["site-d".into()];
    config.otlp.auth = config.server.auth.clone();
    let (receiver, ingest, ports) = launch(config.clone(), None).await;

    let mut cases = Cases::default();
    let started = contacts(&receiver).await;
    let never = BTreeMap::from([(contact_of("site-a"), 0.0), (contact_of("site-b"), 0.0)]);
    cases.check("both at 0 from the start", started == never, || {
        format!("{started:?}")
    });

    let good = record("acme", "web", 1).to_string();
    let stored = ("taken".to_owned(), Some("1".to_owned()));
    let refused = ("refused".to_owned(), None);
    let unknown = ("401 Unauthorized".to_owned(), None);
    // (case, token, count, the answer, the site that made contact)
    let blocks = [
        ("a good block", TOKEN, "1", Some(&stored), Some("site-a")),
        (
            "a refused block",
            TOKEN,
            "0",
            Some(&refused),
            Some("site-a"),
        ),
        (
            "another site",
            "token-site-b-1",
            "1",
            Some(&stored),
            Some("site-b"),
        ),
        ("a wrong token", "token-site-a-2", "1", None, None),
        ("no site", PLAIN, "1", Some(&refused), None),
    ];
    for door in [None, Some(ports[0]), Some(ports[1])] {
        for (case, token, count, expected, site) in &blocks {
            let before = contacts_gone_by(&receiver).await;
            let from = seconds(now_ms());
            let answer = if let Some(port) = door {
                let block = logs(vec![Body::StringValue(good.clone())]);
                export(port, token, &[count], block).await
            } else {
                let body = format!("{good}\n").into_bytes();
                post(ingest, "/ingest", token, &[count], body).await
            };
            let as_told = match expected {
                Some(expected) => answer == **expected,
                None => answer == unknown || answer.0.starts_with("Unauthenticated"),
            };
            cases.check(&format!("{door:?}, {case}: the answer"), as_told, || {
                format!("{answer:?}")
            });
            let after = contacts(&receiver).await;
            let moved = moved(&before, &after, from);
            let expected: Vec<String> = site.iter().map(|site| contact_of(site)).collect();
            cases.check(&format!("{door:?}, {case}"), moved == expected, || {
                format!("{moved:?} moved: {before:?} to {after:?}")
            });
        }
    }

    // A site a reload takes out reads NaN until a restart.
    let before = contacts(&receiver).await;
    let addrs = [ingest, ports[0].addr, ports[1].addr];
    let mut added = with_site(&config, "site-c", "token-site-c-1");
    added.ingest_bindings.credentials.remove("site-b");
    let reloaded = receiver.reload(&on_ports(&added, addrs)).await;
    cases.check("the reload", reloaded == Ok(Reload::Live), || {
        format!("{reloaded:?}")
    });
    let mut expected = before;
    expected.insert(contact_of("site-c"), 0.0);
    expected.remove(&contact_of("site-b"));
    let mut after = contacts(&receiver).await;
    let gone = after.remove(&contact_of("site-b"));
    cases.check(
        "the site it took out",
        gone.is_some_and(f64::is_nan),
        || format!("{gone:?}"),
    );
    cases.check("the sites after it", after == expected, || {
        format!("{after:?}, not {expected:?}")
    });
    cases.finish(|| receiver.log_text());
}

#[allow(clippy::cast_precision_loss)]
fn seconds(epoch_ms: u64) -> f64 {
    epoch_ms as f64 / 1_000.0
}

/// [`contacts`], once the clock is past the newest of them.
async fn contacts_gone_by(receiver: &Receiver) -> BTreeMap<String, f64> {
    let contacts = contacts(receiver).await;
    let newest = contacts.values().copied().fold(0.0, f64::max);
    let is_past = || seconds(now_ms()) > newest;
    assert!(
        eventually(Duration::from_secs(5), is_past).await,
        "the clock"
    );
    contacts
}

/// The series that differ between the two, gone ones included, and marked where
/// the new value isn't a time since `from`.
fn moved(before: &BTreeMap<String, f64>, after: &BTreeMap<String, f64>, from: f64) -> Vec<String> {
    let sites: std::collections::BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    let bits = |at: &f64| at.to_bits();
    let moved = sites
        .into_iter()
        .filter(|site| before.get(*site).map(bits) != after.get(*site).map(bits));
    moved
        .map(|site| match after.get(site) {
            Some(at) if *at >= from => site.clone(),
            _ => format!("{site}, not to a time since {from}"),
        })
        .collect()
}

/// A site's metrics are contact, are served under the credential that sent
/// them whatever they say, and reach no topic. One that counts its points is told
/// that number.
#[tokio::test]
async fn a_sites_metrics_are_served_under_its_credential_and_reach_no_topic() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    for source in ["main", "web", "dns"] {
        create_topic(&kf, &format!("{source}{suffix}"), &[]).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let base = with_site(
        &config(&kf, &suffix, dir.path()),
        "site-b",
        "token-site-b-1",
    );
    let (receiver, ports) = start(&base).await;

    let mut cases = Cases::default();
    let later = "receiver_relay_site_from_a_later_version";
    let taken = ("taken".to_owned(), None);
    let counted = ("taken".to_owned(), Some("3".to_owned()));
    for (n, port) in (1_u32..).zip(ports) {
        // The third claims more points than it has.
        for (counts, step, told) in [
            (&[][..], 0, &taken),
            (&["3"], 1, &counted),
            (&["5"], 2, &counted),
        ] {
            let queue = n * 10 + step;
            let sent = gauges(&[
                (SITE_QUEUE, Number::AsInt(i64::from(queue))),
                (SITE_LAST_STORED, Number::AsDouble(f64::from(queue) + 0.5)),
                (later, Number::AsInt(1)),
            ]);
            let before = contacts_gone_by(&receiver).await;
            let from = seconds(now_ms());
            let answer = export_metrics(port, TOKEN, counts, sent).await;
            let case = format!("{port:?}, counts {counts:?}");
            cases.check(&case, answer == *told, || format!("{answer:?}"));
            let after = contacts(&receiver).await;
            let moved = moved(&before, &after, from);
            cases.check(
                &format!("{case}: contact"),
                moved == [contact_of("site-a")],
                || format!("{moved:?} moved: {before:?} to {after:?}"),
            );
            let mut served = receiver.metrics("receiver_relay_site_").await;
            served.retain(|series, _| {
                let name = series.split('{').next().unwrap_or_default();
                series.contains('{') && (SITE_GAUGES.contains(&name) || name == later)
            });
            let expected = BTreeMap::from([
                (format!("{SITE_QUEUE}{{site=\"site-a\"}}"), f64::from(queue)),
                (
                    format!("{SITE_LAST_STORED}{{site=\"site-a\"}}"),
                    f64::from(queue) + 0.5,
                ),
            ]);
            cases.check(&format!("{case}: served"), served == expected, || {
                format!("{served:?}, not {expected:?}")
            });
        }
        // Metrics are held to the point limit every sender's are, and a refusal
        // of them is no refused block.
        let over = export_metrics(port, TOKEN, &[], points(MAX_POINTS + 1)).await;
        cases.check(
            &format!("{port:?}, over the point limit"),
            over.0.contains("too large") || over.0.contains("carries more than"),
            || format!("{over:?}"),
        );
        if matches!(port.protocol, OtlpProtocol::Http) {
            let broken = post(port.addr, "/v1/metrics", TOKEN, &[], vec![0xff; 8]).await;
            cases.check("a broken body", broken.0 == "refused", || {
                format!("{broken:?}")
            });
        }
        let refused = receiver.metrics(REFUSED).await;
        cases.check(
            &format!("{port:?}, no refused block"),
            refused.values().sum::<f64>() < 1.0,
            || format!("{refused:?}"),
        );
        // Metrics of a sender that is no site go to a topic, after the site's.
        let ordinary = gauges(&[(SITE_QUEUE, Number::AsInt(1))]);
        let answer = export_metrics(port, PLAIN, &[], ordinary).await;
        cases.check(&format!("{port:?}, no site"), answer == taken, || {
            format!("{answer:?}")
        });
    }

    let all = all_held(&kf, &suffix).await;
    let of = |source: &str, records| (format!("{source}{suffix}"), records);
    let ordinary = BTreeMap::from([of("main", 2), of("web", 0), of("dns", 0)]);
    cases.check("only the ordinary metrics landed", all == ordinary, || {
        format!("{all:?}")
    });
    let dead = dir.path().join(DEAD);
    let dead = if dead.exists() {
        dead_letters(&dead)
    } else {
        String::new()
    };
    cases.check("nothing is dead-lettered", dead.is_empty(), || dead.clone());
    cases.finish(|| receiver.log_text());
}
