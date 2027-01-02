// Project:   dfe-receiver
// File:      tests/integration/relay.rs
// Purpose:   A relay's blocks over POST /ingest, to a real broker
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A relay's block is answered with the number of its records stored, once each
//! is on its source's topic or in the dead letter queue.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::large_futures)]

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dfe_receiver::config::{
    AuthMode, Config, OrgBinding, SharedConfig, WebhookAuthConfig, WebhookAuthMode,
    WebhookCallerConfig,
};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::relay::block::{self, RECORDS_HEADER, STORED_HEADER};
use dfe_receiver::relay::config::{RelayBinding, RelayWrites};
use dfe_receiver::relay::metrics::{
    DEAD_LETTERED, LAST_CONTACT, LAST_STORED, LETTERS, REFUSED, STORED,
};
use dfe_receiver::relay::site::MAX_RECORD;
use dfe_receiver::server::http::HttpHandler;
use dfe_receiver::server::traits::ProtocolHandler;
use http::header::{CONTENT_TYPE, HOST, HeaderName};
use http::{HeaderMap, Request, Response, Version};
use http_body_util::{BodyExt, Collected, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use prost::Message;
use reqwest::StatusCode;
use scalo::rules::{RuleConfig, SetAction};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::common::peers::{Cases, Receiver, Reload, Sink, free_addr};
use crate::common::{
    KafkaTestConfig, create_topic, kafka_backend, kafka_consume_next, kafka_consumer,
    kafka_plain_config, start_kafka_container, test_topic_suffix,
};
use crate::{skip_if_no_docker, test_name};

#[cfg(feature = "otlp")]
#[path = "relay_otlp.rs"]
pub(crate) mod over_otlp;

pub(crate) const TOKEN: &str = "token-site-a-1";
/// A credential that is no relay's.
const PLAIN: &str = "token-plain-1";
/// The folder of a test's directory its dead letters go to.
pub(crate) const DEAD: &str = "dead";
const RECEIVED: u64 = 1_700_000_000_000;

/// A receiver taking blocks of `site-a`, which writes `web` of `acme` and `dns`
/// of `beta`, with its dead letters in files under `dir`. Its rules change the
/// source and org of every record they run on.
pub(crate) fn config(kf: &KafkaTestConfig, suffix: &str, dir: &Path) -> Config {
    let tokens = dir.join("tokens");
    std::fs::write(&tokens, format!("site-a:{TOKEN}\nplain:{PLAIN}\n")).expect("token file");
    let mut config = crate::common::config();
    config.kafka = kf.to_receiver_kafka_config();
    config.loader.transport = "kafka".into();
    config.routing.topic_suffix = suffix.into();
    config.routing.dlq.enabled = true;
    config.routing.dlq.mode = "file_only".into();
    config.routing.dlq.file_enabled = true;
    config.routing.dlq.file_durable = Some(true);
    config.routing.dlq.file_path = dir.join(DEAD).display().to_string();
    config.server.bind_address = "127.0.0.1:0".into();
    config.server.acknowledgements.enabled = true;
    config.server.auth.mode = AuthMode::Bearer;
    config.server.auth.bearer.secret_source = Some(format!("file:{}", tokens.display()));
    config.server.auth.bearer.refresh_interval_secs = 0;
    let writes = |org: &str, source: &str| RelayWrites {
        org: org.into(),
        sources: vec![source.into()],
    };
    config.ingest_bindings.credentials.insert(
        "site-a".into(),
        OrgBinding {
            relay: Some(RelayBinding {
                writes: vec![writes("acme", "web"), writes("beta", "dns")],
                forwards: Vec::new(),
            }),
            ..OrgBinding::default()
        },
    );
    // Any other record's source is `main` already.
    config.rules.rules = [("_source", "main"), ("_org_id", "ruled")]
        .map(|(field, to)| RuleConfig::new(format!("set{field}"), field, SetAction::value(to)))
        .to_vec();
    config.validate().expect("a valid relay config");
    config
}

async fn start(config: Config) -> (SocketAddr, CancellationToken) {
    let shutdown = CancellationToken::new();
    let pipeline = PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
        .await
        .expect("pipeline");
    let handler = HttpHandler::new(
        config.server.bind_address,
        Arc::new(pipeline),
        Arc::new(Metrics::default()),
    );
    let bound = handler.bound_addr();
    let server_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(server_shutdown).await });
    let addr = crate::common::bound_addr("HTTP", &bound, &mut task).await;
    (addr, shutdown)
}

/// Start the built receiver on `config` and its own address. No file it writes
/// grows past `largest_file` 512-byte blocks, where given.
async fn start_process(config: &Config, largest_file: Option<u32>) -> (Receiver, SocketAddr) {
    Receiver::start_as_is(largest_file, || {
        let addr = free_addr();
        let mut config = config.clone();
        config.server.bind_address = addr.to_string();
        (config, vec![addr], addr)
    })
    .await
    .expect("receiver")
}

/// One record a line, the last with its line end too.
fn body(records: &[Value]) -> String {
    let mut lines: Vec<String> = records.iter().map(Value::to_string).collect();
    lines.push(String::new());
    lines.join("\n")
}

/// Send `records` as one block. Returns the status and the number answered.
async fn send(addr: SocketAddr, records: &[Value]) -> (StatusCode, Option<String>) {
    post(addr, TOKEN, &[&records.len().to_string()], body(records)).await
}

/// [`send`] with any token, body and values of the count's header.
async fn post(
    addr: SocketAddr,
    token: &str,
    counts: &[&str],
    body: String,
) -> (StatusCode, Option<String>) {
    let mut request = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .bearer_auth(token)
        .body(body);
    for count in counts {
        request = request.header(RECORDS_HEADER, *count);
    }
    answered(request).await
}

/// The status `request` is answered with, and the number stored.
async fn answered(request: reqwest::RequestBuilder) -> (StatusCode, Option<String>) {
    let response = request.send().await.expect("POST /ingest");
    let stored = response
        .headers()
        .get(STORED_HEADER)
        .map(|count| count.to_str().unwrap().to_owned());
    let status = response.status();
    if !status.is_success() {
        eprintln!("{status}: {}", response.text().await.unwrap_or_default());
    }
    (status, stored)
}

/// Send `records` until they are stored, as a relay does. No refusal may name
/// a number stored.
async fn resend(addr: SocketAddr, records: &[Value]) {
    let deadline = tokio::time::Instant::now() + Duration::from_mins(2);
    loop {
        match send(addr, records).await {
            (StatusCode::OK, stored) => {
                assert_eq!(stored, Some(records.len().to_string()));
                return;
            }
            refused => assert_eq!(refused, (StatusCode::SERVICE_UNAVAILABLE, None)),
        }
        assert!(tokio::time::Instant::now() < deadline, "never stored");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// How many blocks of `site-a` were refused for `reason`.
async fn refused(receiver: &Receiver, reason: &str) -> f64 {
    let series = format!("{REFUSED}{{site=\"site-a\",reason=\"{reason}\"}}");
    receiver.metric(&series).await.unwrap_or_default()
}

fn record(org: &str, source: &str, n: u64) -> Value {
    json!({"_org_id": org, "_source": source, "_timestamp_received": RECEIVED, "n": n})
}

/// `expected` records of `topic`, by their `n`.
pub(crate) async fn landed(kf: &KafkaTestConfig, topic: &str, expected: usize) -> Vec<Value> {
    let consumer = kafka_consumer(kf, topic).expect("consumer");
    let mut records = Vec::new();
    while records.len() < expected {
        let payload = kafka_consume_next(&consumer, Duration::from_secs(30))
            .await
            .unwrap_or_else(|| panic!("{topic} holds {records:?} alone"));
        records.push(serde_json::from_slice(&payload).expect("JSON"));
    }
    records.sort_by_key(|record: &Value| record["n"].as_u64());
    records
}

/// Everything in the files under `dir`.
pub(crate) fn dead_letters(dir: &Path) -> String {
    let mut found = String::new();
    for entry in std::fs::read_dir(dir).expect("dead letter directory") {
        let path = entry.unwrap().path();
        found += &if path.is_dir() {
            dead_letters(&path)
        } else {
            std::fs::read_to_string(&path).unwrap()
        };
    }
    found
}

#[tokio::test]
async fn a_relay_block_of_two_orgs_and_sources_lands_and_is_counted() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let (web, dns) = (format!("web{suffix}"), format!("dns{suffix}"));
    create_topic(&kf, &web, &[]).await;
    create_topic(&kf, &dns, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let (addr, shutdown) = start(config(&kf, &suffix, dir.path())).await;

    let before = u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let block = [
        record("acme", "web", 1),
        record("beta", "dns", 2),
        record("acme", "web", 3),
    ];
    assert_eq!(send(addr, &block).await, (StatusCode::OK, Some("3".into())));

    for (topic, org, source, expected) in [
        (&web, "acme", "web", &[1, 3][..]),
        (&dns, "beta", "dns", &[2]),
    ] {
        let records = landed(&kf, topic, expected.len()).await;
        for (record, n) in records.iter().zip(expected) {
            assert_eq!(record["n"], *n, "{topic}");
            assert_eq!(record["_org_id"], org);
            assert_eq!(record["_source"], source);
            assert_eq!(record["_timestamp_received"], RECEIVED);
            let relayed = record["_timestamp_relayed"].as_u64().expect("a time");
            assert!(relayed >= before, "{relayed} is before {before}");
        }
    }
    shutdown.cancel();
}

#[tokio::test]
async fn a_relay_record_off_its_sites_list_is_dead_lettered_and_counted() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let (addr, shutdown) = start(config(&kf, &suffix, dir.path())).await;
    let refused = || {
        dead_letters(&dir.path().join(DEAD))
            .matches("are not on its site's list")
            .count()
    };

    let beside_good = [record("acme", "dns", 1), record("acme", "web", 2)];
    let answer = send(addr, &beside_good).await;
    assert_eq!(answer, (StatusCode::OK, Some("2".into())));
    assert_eq!(refused(), 1);

    // With no good record in it the block is still confirmed.
    let all_bad = [record("other", "web", 3), record("beta", "web", 4)];
    let answer = send(addr, &all_bad).await;
    assert_eq!(answer, (StatusCode::OK, Some("2".into())));
    assert_eq!(refused(), 3);

    // The topic holds the good records alone.
    let last = [record("acme", "web", 5)];
    assert_eq!(send(addr, &last).await, (StatusCode::OK, Some("1".into())));
    let records = landed(&kf, &web, 2).await;
    assert_eq!(records[0]["n"], 2, "{records:?}");
    assert_eq!(records[1]["n"], 5, "{records:?}");
    shutdown.cancel();
}

/// Records on `topic`, by the broker's own count.
pub(crate) async fn held(kf: &KafkaTestConfig, topic: &str) -> u64 {
    use rdkafka::consumer::Consumer;

    let consumer = kafka_consumer(kf, topic).expect("consumer");
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || {
        // A broker that has just come back can answer without the topic at first.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match consumer.fetch_watermarks(&topic, 0, Duration::from_secs(10)) {
                Ok((low, high)) => return u64::try_from(high - low).unwrap(),
                Err(e) => assert!(std::time::Instant::now() < deadline, "watermarks: {e}"),
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    })
    .await
    .unwrap()
}

/// The `n` of every record on `topic`, each once.
pub(crate) async fn numbers(kf: &KafkaTestConfig, topic: &str) -> BTreeSet<u64> {
    let count = usize::try_from(held(kf, topic).await).unwrap();
    let records = landed(kf, topic, count).await;
    records.iter().filter_map(|r| r["n"].as_u64()).collect()
}

/// A block the broker goes away in the middle of is not confirmed. Once the
/// broker is back the receiver stores a block, and one that batches as it does
/// by default stores the same block. A record can land twice.
#[tokio::test]
async fn a_relay_block_cut_off_by_a_broker_outage_is_stored_when_resent() {
    const RECORDS: u64 = 5_000;
    skip_if_no_docker!();
    let (broker, bootstrap) = start_kafka_container(test_name!())
        .await
        .expect("Kafka container");
    let kf = kafka_plain_config(&bootstrap);
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let batching = config(&kf, &suffix, dir.path());
    let mut config = batching.clone();
    // One record to a request and one request at a time, so the block takes seconds.
    for key in [
        "batch.num.messages",
        "max.in.flight.requests.per.connection",
    ] {
        let overrides = &mut config.kafka.librdkafka_overrides;
        overrides.insert(key.into(), "1".into());
    }
    let (receiver, addr) = start_process(&config, None).await;

    let block: Vec<Value> = (0..RECORDS).map(|n| record("acme", "web", n)).collect();
    let sent = block.clone();
    let answer = tokio::spawn(async move { send(addr, &sent).await });
    while held(&kf, &web).await == 0 {
        assert!(!answer.is_finished(), "answered with nothing on the topic");
    }
    broker.pause().await.expect("pause the broker");
    assert!(!answer.is_finished(), "answered before the pause");
    let answer = answer.await.unwrap();
    broker.unpause().await.expect("unpause the broker");

    assert_eq!(answer, (StatusCode::SERVICE_UNAVAILABLE, None));
    assert!(refused(&receiver, "not_stored").await >= 1.0);
    let landed = held(&kf, &web).await;
    assert!((1..RECORDS).contains(&landed), "{landed} landed");

    resend(addr, &[record("acme", "web", RECORDS)]).await;
    drop(receiver);
    // A request a record needs 250 a second to store this block in one hold.
    let (_receiver, addr) = start_process(&batching, None).await;
    resend(addr, &block).await;
    assert_eq!(numbers(&kf, &web).await, (0..=RECORDS).collect());
}

/// A record no dead letter queue holds refuses its block, and the same block is
/// stored once the queue can write.
#[tokio::test]
async fn a_relay_block_is_refused_while_a_dead_letter_cannot_be_written() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    // 64 KiB a file, and the dead letter is over it.
    let (receiver, addr) = start_process(&config(&kf, &suffix, dir.path()), Some(128)).await;

    let mut large = record("other", "web", 2);
    large["fill"] = "x".repeat(100 * 1024).into();
    let block = [record("acme", "web", 1), large.clone()];
    let answer = send(addr, &block).await;
    assert_eq!(answer, (StatusCode::SERVICE_UNAVAILABLE, None));
    assert_eq!(refused(&receiver, "not_stored").await, 1.0);

    receiver.lift_file_limit().await.expect("lift the limit");
    resend(addr, &block).await;
    // No dead letter names an org.
    large.as_object_mut().unwrap().remove("_org_id");
    let dead = dead_letters(&dir.path().join(DEAD));
    let kept = dead
        .lines()
        .any(|line| serde_json::from_str::<Value>(line).is_ok_and(|entry| entry["_json"] == large));
    assert!(kept, "no whole dead letter in {} bytes", dead.len());
    assert_eq!(numbers(&kf, &web).await, BTreeSet::from([1]));
}

/// A record whose topic the cluster does not serve refuses the block, and the
/// log says which topic. The same block is stored once the topic is there.
#[tokio::test]
async fn a_relay_block_is_refused_while_the_cluster_does_not_serve_a_topic() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let (web, dns) = (format!("web{suffix}"), format!("dns{suffix}"));
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&kf, &suffix, dir.path());
    let overrides = &mut config.kafka.librdkafka_overrides;
    overrides.insert("allow.auto.create.topics".into(), "false".into());
    let (receiver, addr) = start_process(&config, None).await;

    let block = [record("acme", "web", 1), record("beta", "dns", 2)];
    for refusals in 1..=2_u32 {
        let answer = send(addr, &block).await;
        assert_eq!(answer, (StatusCode::SERVICE_UNAVAILABLE, None));
        let is_named = || {
            let log = receiver.log_text();
            let refused = log
                .lines()
                .filter(|line| line.contains("Relay block refused"));
            let named = refused.filter(|line| line.contains("site-a") && line.contains(&dns));
            named.count() == refusals as usize
        };
        let named = crate::common::eventually(Duration::from_secs(10), is_named).await;
        assert!(named, "refusal {refusals}. Log:\n{}", receiver.log_text());
        assert_eq!(refused(&receiver, "no_topic").await, f64::from(refusals));
    }

    create_topic(&kf, &dns, &[]).await;
    resend(addr, &block).await;
    assert_eq!(numbers(&kf, &web).await, BTreeSet::from([1]));
    assert_eq!(numbers(&kf, &dns).await, BTreeSet::from([2]));
}

/// The answer headers a proxy that drops the ones it doesn't know lets through.
const KNOWN: [&str; 3] = ["content-type", "content-length", "date"];

/// What a proxy changes on the way to central and back.
#[derive(Debug, Clone, Copy)]
#[cfg_attr(
    not(feature = "otlp"),
    expect(dead_code, reason = "only the OTLP tests use every change")
)]
enum Changes {
    Nothing,
    /// Drops each answer header it does not know.
    UnknownHeaders,
    /// Adds one to the records a block says it holds.
    Claimed,
    /// Adds one to the records central says it stored.
    Stored,
    /// Asks central nothing, and answers that all is well.
    Everything,
}

/// A proxy in front of `upstream`, for HTTP/1.1 and for gRPC's HTTP/2.
async fn proxy(upstream: SocketAddr, changes: Changes) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let service = service_fn(move |request| forward(request, upstream, changes));
            tokio::spawn(async move {
                let server = auto::Builder::new(TokioExecutor::new());
                let _ = server.serve_connection(TokioIo::new(client), service).await;
            });
        }
    });
    addr
}

async fn forward(
    request: Request<Incoming>,
    upstream: SocketAddr,
    changes: Changes,
) -> Result<Response<Collected<Bytes>>, Infallible> {
    let is_grpc = request.version() == Version::HTTP_2;
    let (mut head, body) = request.into_parts();
    let body = body.collect().await.expect("a whole request").to_bytes();
    if matches!(changes, Changes::Everything) {
        return Ok(all_well(is_grpc).await);
    }
    head.uri = format!("http://{upstream}{}", head.uri.path())
        .parse()
        .unwrap();
    head.headers.remove(HOST);
    if matches!(changes, Changes::Claimed) {
        add_one(&mut head.headers, RECORDS_HEADER);
    }
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new())
        .http2_only(is_grpc)
        .build_http();
    let request = Request::from_parts(head, Full::new(body));
    let (mut head, body) = client.request(request).await.unwrap().into_parts();
    let body = body.collect().await.expect("a whole answer");
    match changes {
        Changes::UnknownHeaders => {
            let unknown: Vec<HeaderName> = head.headers.keys().cloned().collect();
            for name in unknown
                .iter()
                .filter(|name| !KNOWN.contains(&name.as_str()))
            {
                head.headers.remove(name);
            }
        }
        Changes::Stored => add_one(&mut head.headers, STORED_HEADER),
        Changes::Nothing | Changes::Claimed | Changes::Everything => {}
    }
    Ok(Response::from_parts(head, body))
}

/// A success for an export, with nothing in it.
async fn all_well(is_grpc: bool) -> Response<Collected<Bytes>> {
    let (content, message, trailers) = if is_grpc {
        let status = HeaderMap::from_iter([(HeaderName::from_static("grpc-status"), 0.into())]);
        // An empty message, with its frame.
        ("application/grpc", &[0; 5][..], Some(Ok(status)))
    } else {
        ("application/x-protobuf", &[][..], None)
    };
    let body = Full::new(Bytes::from_static(message)).with_trailers(async { trailers });
    let body = body.collect().await.unwrap_or_else(|never| match never {});
    Response::builder()
        .header(CONTENT_TYPE, content)
        .body(body)
        .unwrap()
}

/// Add one to the number in the header `name`, where there is one.
fn add_one(headers: &mut HeaderMap, name: &'static str) {
    if let Some(count) = headers.get_mut(name) {
        let records: usize = count.to_str().unwrap().parse().unwrap();
        *count = (records + 1).into();
    }
}

/// A proxy that drops the header a stored block is confirmed by leaves a bare
/// 200, which confirms nothing.
#[tokio::test]
async fn a_relay_block_is_confirmed_by_its_header_alone() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let (_receiver, addr) = start_process(&config(&kf, &suffix, dir.path()), None).await;

    let block = [record("acme", "web", 1), record("acme", "web", 2)];
    for (changes, stored) in [
        (Changes::UnknownHeaders, None),
        (Changes::Nothing, Some("2".into())),
    ] {
        let answer = send(proxy(addr, changes).await, &block).await;
        assert_eq!(answer, (StatusCode::OK, stored), "{changes:?}");
    }
    assert_eq!(numbers(&kf, &web).await, BTreeSet::from([1, 2]));
}

/// The listeners that take no blocks.
#[derive(Debug, Clone, Copy)]
enum Other {
    Grpc,
    /// scalo's own protocol, on the port `Grpc` opened.
    Native,
    Hec,
    Prometheus,
}

impl Other {
    const ALL: &[Self] = &[Self::Grpc, Self::Native, Self::Hec, Self::Prometheus];

    /// Turn this listener on at `addr`, with the tokens of `config`'s HTTP one.
    fn enable(self, config: &mut Config, addr: SocketAddr) {
        let auth = config.server.auth.clone();
        let addr = addr.to_string();
        match self {
            Self::Grpc => {
                config.grpc.enabled = true;
                config.grpc.auth = auth;
                config.grpc.bind_address = addr;
            }
            Self::Native => {}
            Self::Hec => {
                config.splunk_hec.enabled = true;
                config.splunk_hec.auth = auth;
                config.splunk_hec.bind_address = addr;
            }
            Self::Prometheus => {
                config.prometheus_rw.enabled = true;
                config.prometheus_rw.auth = auth;
                config.prometheus_rw.bind_address = addr;
            }
        }
    }

    /// Send one record holding `marker` with `token`.
    async fn send(self, addr: SocketAddr, token: &str, marker: &str) -> Answer {
        let post = |path: &str| {
            let request = reqwest::Client::new().post(format!("http://{addr}{path}"));
            request.header("content-type", "application/x-protobuf")
        };
        match self {
            Self::Grpc => push(addr, token, marker).await,
            Self::Native => {
                let record = json!({ "message": marker }).to_string();
                Answer::rpc(crate::common::push_native(addr, &[&record], Some(token)).await)
            }
            Self::Hec => {
                let request = post("/services/collector/event")
                    .header("authorization", format!("Splunk {token}"))
                    .body(json!({ "event": marker }).to_string());
                Answer::of(request).await
            }
            Self::Prometheus => {
                let request = post("/api/v1/write")
                    .header("content-encoding", "snappy")
                    .body(series(marker));
                Answer::of(request.bearer_auth(token)).await
            }
        }
    }
}

/// What a sender is told.
#[derive(Debug, PartialEq, Eq)]
struct Answer {
    taken: bool,
    text: String,
}

impl Answer {
    async fn of(request: reqwest::RequestBuilder) -> Self {
        let response = request.send().await.expect("an answer");
        let status = response.status();
        let mut headers = response.headers().clone();
        headers.remove("date");
        let body = response.text().await.unwrap();
        Self {
            taken: status.is_success(),
            text: format!("{status} {headers:?} {body}"),
        }
    }

    fn rpc<T>(answer: Result<tonic::Response<T>, tonic::Status>) -> Self {
        let refusal = answer.err();
        Self {
            taken: refusal.is_none(),
            text: refusal
                .map(|status| format!("{:?} {}", status.code(), status.message()))
                .unwrap_or_default(),
        }
    }
}

fn with_token<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    let bearer = format!("Bearer {token}").parse().unwrap();
    request.metadata_mut().insert("authorization", bearer);
    request
}

/// One sample whose `marker` label is `marker`, as remote write sends it.
fn series(marker: &str) -> Vec<u8> {
    use dfe_receiver::server::prometheus_rw::proto::{Label, Sample, TimeSeries, WriteRequest};

    let label = |name: &str, value: &str| Label {
        name: name.into(),
        value: value.into(),
    };
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "up"), label("marker", marker)],
            samples: vec![Sample {
                value: 1.0,
                timestamp: i64::try_from(RECEIVED).unwrap(),
            }],
            ..TimeSeries::default()
        }],
        ..WriteRequest::default()
    };
    let mut encoder = snap::raw::Encoder::new();
    encoder.compress_vec(&request.encode_to_vec()).unwrap()
}

/// One log event over Vector's push protocol.
async fn push(addr: SocketAddr, token: &str, marker: &str) -> Answer {
    use dfe_receiver::server::grpc::pb::event::{
        EventWrapper, Log, Value, event_wrapper::Event, value::Kind,
    };
    use dfe_receiver::server::grpc::pb::vector::{PushEventsRequest, PushEventsResponse};

    let value = Value {
        kind: Some(Kind::RawBytes(marker.as_bytes().to_vec())),
    };
    let log = Log {
        fields: [("message".to_owned(), value)].into_iter().collect(),
        ..Log::default()
    };
    let events = vec![EventWrapper {
        event: Some(Event::Log(log)),
    }];
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}")).unwrap();
    let mut client = tonic::client::Grpc::new(channel.connect().await.unwrap());
    client.ready().await.unwrap();
    let codec = tonic_prost::ProstCodec::<PushEventsRequest, PushEventsResponse>::default();
    let path = http::uri::PathAndQuery::from_static("/vector.Vector/PushEvents");
    let request = with_token(PushEventsRequest { events }, token);
    Answer::rpc(client.unary(request, path, codec).await)
}

/// Each listener that takes no blocks answers a relay's credential as it does a
/// token nobody has, and takes the record of a credential that is no relay's.
#[tokio::test]
async fn a_relay_credential_is_an_unknown_token_on_every_other_listener() {
    let sink = Sink::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut base = config(&kafka_plain_config("127.0.0.1:1"), "_land", dir.path());
    base.destinations.default = "loader".into();
    base.loader.transport = "grpc".into();
    base.loader.grpc_endpoint = Some(sink.endpoint().into());
    // The org of `plain` alone.
    base.rules.rules.clear();
    let plant = OrgBinding {
        orgs: vec!["plant".into()],
        ..OrgBinding::default()
    };
    let credentials = &mut base.ingest_bindings.credentials;
    credentials.insert("plain".into(), plant);
    let (receiver, addrs) = Receiver::start_as_is(None, || {
        let mut config = base.clone();
        let http = free_addr();
        config.server.bind_address = http.to_string();
        let mut addrs = vec![free_addr()];
        for listener in &Other::ALL[1..] {
            let on_grpc = matches!(listener, Other::Native);
            addrs.push(if on_grpc { addrs[0] } else { free_addr() });
        }
        for (listener, addr) in Other::ALL.iter().zip(&addrs) {
            listener.enable(&mut config, *addr);
        }
        let listening = addrs.iter().copied().chain([http]).collect();
        (config, listening, addrs)
    })
    .await
    .expect("receiver");

    let mut cases = Cases::default();
    for (listener, addr) in Other::ALL.iter().zip(addrs) {
        let marker = |who: &str| format!("{who}-{listener:?}").to_lowercase();
        let unknown = listener.send(addr, "token-nobody", &marker("nobody")).await;
        let relay = listener.send(addr, TOKEN, &marker("relay")).await;
        let plain = listener.send(addr, PLAIN, &marker("plain")).await;
        let landed = sink
            .wait_for_all(&[&marker("plain"), "plant"], Duration::from_secs(10))
            .await;
        cases.check(
            &format!("{listener:?}"),
            !unknown.taken && relay == unknown && plain.taken && landed,
            || format!("nobody {unknown:?}\nrelay {relay:?}\nplain {plain:?}, landed {landed}"),
        );
        cases.check(
            &format!("{listener:?} delivers nothing of the relay's"),
            sink.count(&marker("relay")) == 0,
            || sink.dump(),
        );
    }
    cases.finish(|| receiver.log_text());
}

/// A webhook caller named as a relay is answered as it would be with a wrong
/// secret, whichever way it signs in. Any other caller's record is taken.
#[tokio::test]
async fn a_relay_credential_is_a_wrong_secret_on_a_webhook() {
    const SECRET: &str = "a-webhook-secret";
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let topic = format!("hook{suffix}");
    create_topic(&kf, &topic, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let secret = dir.path().join("secret");
    std::fs::write(&secret, SECRET).unwrap();
    let mut base = config(&kf, &suffix, dir.path());
    let site = base.ingest_bindings.credentials["site-a"].clone();
    let credentials = &mut base.ingest_bindings.credentials;
    credentials.insert("site-b".into(), site);
    base.webhook.enabled = true;
    let callers = [
        ("site-a", WebhookAuthMode::Header),
        ("site-b", WebhookAuthMode::Hmac),
        ("other-a", WebhookAuthMode::Header),
        ("other-b", WebhookAuthMode::Hmac),
    ];
    base.webhook.callers = callers
        .iter()
        .map(|(name, mode)| WebhookCallerConfig {
            name: (*name).into(),
            topic: topic.clone(),
            auth: WebhookAuthConfig {
                mode: *mode,
                secret_source: format!("file:{}", secret.display()),
                header: "x-sender".into(),
                ..WebhookAuthConfig::default()
            },
            ..WebhookCallerConfig::default()
        })
        .collect();
    let (receiver, addr) = start_process(&base, None).await;

    let post = async |caller: &str, mode: &WebhookAuthMode, secret: &str| {
        let body = json!({ "caller": caller }).to_string();
        let request = reqwest::Client::new().post(format!("http://{addr}/webhook/{caller}"));
        let request = if matches!(mode, WebhookAuthMode::Hmac) {
            let at = block::now_ms() / 1_000;
            let signature = signed(secret, &format!("{at}.{body}"));
            request
                .header("x-timestamp", at)
                .header("x-sender", signature)
        } else {
            request.header("x-sender", secret)
        };
        Answer::of(request.body(body)).await
    };
    let mut cases = Cases::default();
    for (caller, mode) in &callers {
        let wrong = post(caller, mode, "another-secret").await;
        let right = post(caller, mode, SECRET).await;
        let ok = if caller.starts_with("site") {
            right == wrong
        } else {
            right.taken
        };
        cases.check(caller, !wrong.taken && ok, || {
            format!("wrong {wrong:?}\nright {right:?}")
        });
    }
    // Only a signature waits for the body, a relay's no less than another's.
    let wrong_signature = signed("another-secret", "x");
    for (caller, sender, first) in [
        ("site-a", SECRET, "HTTP/1.1 401"),
        ("site-b", &wrong_signature, "HTTP/1.1 100"),
        ("other-b", &wrong_signature, "HTTP/1.1 100"),
    ] {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let head = format!(
            "POST /webhook/{caller} HTTP/1.1\r\nhost: central\r\nx-timestamp: {}\r\n\
             x-sender: {sender}\r\nexpect: 100-continue\r\ncontent-length: 64\r\n\r\n",
            block::now_ms() / 1_000
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        let mut status = [0; 12];
        let answer = tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut status));
        let answered = answer.await.is_ok();
        let status = String::from_utf8_lossy(&status);
        let case = format!("{caller} with no body");
        cases.check(&case, answered && status == first, || status.to_string());
    }
    let landed = held(&kf, &topic).await;
    cases.check("two records landed", landed == 2, || landed.to_string());
    cases.finish(|| receiver.log_text());
}

/// HMAC-SHA256 of `message` in hex.
fn signed(secret: &str, message: &str) -> String {
    use aws_lc_rs::hmac;

    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let tag = hmac::sign(&key, message.as_bytes());
    data_encoding::HEXLOWER.encode(tag.as_ref())
}

/// A block whose count is missing, doubled or wrong is refused whole, and so is
/// a count from a credential that is no relay's. A wrong one alone is a 413.
/// Nothing of it is written.
#[tokio::test]
async fn a_block_with_a_bad_count_is_refused_whole() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    // Where a record goes that no rule places.
    create_topic(&kf, &format!("main{suffix}"), &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let (receiver, addr) = start_process(&config(&kf, &suffix, dir.path()), None).await;

    let two = body(&[record("acme", "web", 1), record("acme", "web", 2)]);
    let cut = two.trim_end();
    let cut_in_a_record = &two[..two.len() - 5];
    let mut cases = Cases::default();
    // (case, token, counts, body, what the site's refusals are counted under)
    for (case, token, counts, body, reason) in [
        ("no count", TOKEN, &[][..], &*two, Some("no_count")),
        ("zero", TOKEN, &["0"], &two, Some("bad_count")),
        ("two counts", TOKEN, &["2", "2"], &two, Some("bad_count")),
        ("a count too low", TOKEN, &["1"], &two, Some("wrong_count")),
        ("a count too high", TOKEN, &["3"], &two, Some("wrong_count")),
        ("no last line end", TOKEN, &["2"], cut, Some("cut_short")),
        (
            "half a record",
            TOKEN,
            &["2"],
            cut_in_a_record,
            Some("cut_short"),
        ),
        ("no relay's credential", PLAIN, &["2"], &two, None),
    ] {
        let before = match reason {
            Some(reason) => refused(&receiver, reason).await,
            None => 0.0,
        };
        let answer = post(addr, token, counts, body.to_owned()).await;
        let counted = match reason {
            Some(reason) => refused(&receiver, reason).await - before,
            None => 1.0,
        };
        let status = match reason {
            Some("wrong_count") => StatusCode::PAYLOAD_TOO_LARGE,
            _ => StatusCode::BAD_REQUEST,
        };
        cases.check(
            case,
            answer == (status, None) && (counted - 1.0).abs() < 0.5,
            || format!("{answer:?}, counted {counted}"),
        );
    }
    let landed = held(&kf, &web).await;
    cases.check("nothing landed", landed == 0, || landed.to_string());
    let dead = dir.path().join(DEAD);
    let dead = if dead.exists() {
        dead_letters(&dead)
    } else {
        String::new()
    };
    cases.check("nothing is dead-lettered", dead.is_empty(), || dead.clone());

    // With no count, a credential that is no relay's sends records as ever.
    let answer = post(addr, PLAIN, &[], two).await;
    cases.check(
        "no count from no relay",
        answer == (StatusCode::OK, None),
        || format!("{answer:?}"),
    );
    cases.finish(|| receiver.log_text());
}

/// Send `records` as one block, and each half of a block answered with a 413 by
/// itself, down to one record. Returns the first answer and the records that
/// were refused alone.
async fn halved<'r>(
    client: &reqwest::Client,
    url: &str,
    records: &'r [String],
) -> (StatusCode, Vec<&'r str>) {
    let mut first = None;
    let mut alone = Vec::new();
    let mut blocks = vec![records];
    while let Some(block) = blocks.pop() {
        let request = client
            .post(url)
            .bearer_auth(TOKEN)
            .header(RECORDS_HEADER, block.len())
            .body(block.join("\n") + "\n");
        let answer = answered(request).await;
        first.get_or_insert(answer.0);
        if answer.0 == StatusCode::OK {
            assert_eq!(answer.1, Some(block.len().to_string()));
            continue;
        }
        assert_eq!(answer, (StatusCode::PAYLOAD_TOO_LARGE, None));
        if let [record] = block {
            alone.push(record.as_str());
        } else {
            let (left, right) = block.split_at(block.len() / 2);
            blocks.extend([right, left]);
        }
    }
    (first.expect("an answer"), alone)
}

/// Over HTTPS, a sender that halves a refused block gets every record to the
/// broker once, with line breaks in it or not, and only empty ones are refused.
#[tokio::test]
async fn a_block_halved_on_each_413_lands_every_record() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&kf, &suffix, dir.path());
    let (cert, key) = crate::common::self_signed_cert(dir.path());
    config.server.tls.enabled = true;
    config.server.tls.cert_file = Some(cert.display().to_string());
    config.server.tls.key_file = Some(key.display().to_string());
    config.server.max_request_memory = 16 * 1024 * 1024;
    let (receiver, addr) = start_process(&config, None).await;
    let url = format!("https://{addr}/ingest");
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .expect("client");

    let plain = |n: u64| record("acme", "web", n).to_string();
    let pretty = |n: u64| serde_json::to_string_pretty(&record("acme", "web", n)).unwrap();
    let on_two_lines = |n: u64| plain(n).replacen('{', "{\n", 1);
    let large = |n: u64| {
        let mut record = record("acme", "web", n);
        record["fill"] = "x".repeat(700 * 1024).into();
        record.to_string()
    };
    let empty = String::new;
    let (stored, refused) = (StatusCode::OK, StatusCode::PAYLOAD_TOO_LARGE);
    let mut cases = Cases::default();
    let mut sent = 0;
    // (case, block, first answer, empty records in it), each record numbered in turn
    for (case, block, expected, empties) in [
        ("ordinary", vec![plain(1), plain(2), plain(3)], stored, 0),
        ("one ordinary", vec![plain(4)], stored, 0),
        (
            "a pretty-printed one among them",
            vec![plain(5), plain(6), pretty(7), plain(8), plain(9)],
            refused,
            0,
        ),
        (
            "a pretty-printed one with an empty line in it",
            vec![pretty(10).replacen('\n', "\n\n", 1), plain(11)],
            refused,
            0,
        ),
        (
            "an empty line",
            vec![plain(12), empty(), plain(13)],
            refused,
            1,
        ),
        (
            "as many lines as records",
            vec![plain(14), on_two_lines(15), empty()],
            refused,
            1,
        ),
        ("blanks alone", vec![empty(), empty()], refused, 2),
        ("one blank", vec![empty()], refused, 1),
        (
            "more than one request may take in memory",
            (16..=23).map(large).collect(),
            refused,
            0,
        ),
    ] {
        let (first, alone) = halved(&client, &url, &block).await;
        sent += block.len() - empties;
        let landed = held(&kf, &web).await;
        cases.check(
            case,
            first == expected && alone == vec![""; empties] && landed == sent as u64,
            || format!("{first}, refused alone {alone:?}, landed {landed} of {sent}"),
        );
    }
    let found = numbers(&kf, &web).await;
    cases.check("every record", found == (1..=23).collect(), || {
        format!("{found:?}")
    });
    cases.finish(|| receiver.log_text());
}

fn gzip(data: &[u8]) -> Vec<u8> {
    use std::io::Write;

    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

/// A gzip block is stored and counted as the same one sent plain. One that ends
/// early, or opens to more than a body may hold, is refused whole.
#[tokio::test]
async fn a_gzip_block_is_stored_as_the_plain_one_is_or_refused_whole() {
    const LARGEST_BODY: usize = 64 * 1024;
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&kf, &suffix, dir.path());
    config.server.max_body_size = LARGEST_BODY;
    let (receiver, addr) = start_process(&config, None).await;

    // One record of each block is stored and one dead-lettered.
    let block = |bytes: usize| {
        let mut good = record("acme", "web", 1);
        good["fill"] = "".into();
        let empty = body(&[good.clone(), record("other", "web", 2)]).len();
        good["fill"] = "x".repeat(bytes.saturating_sub(empty)).into();
        body(&[good, record("other", "web", 2)]).into_bytes()
    };
    let small = block(0);
    let packed = gzip(&small);
    let first_line = small.iter().position(|byte| *byte == b'\n').unwrap() + 1;
    let (one, other) = small.split_at(first_line);
    let members = [gzip(one), gzip(other)].concat();
    let cut = |bytes: &[u8], by: usize| bytes[..bytes.len() - by].to_vec();
    let stored = (StatusCode::OK, Some("2".to_owned()));
    let broken = (StatusCode::BAD_REQUEST, None);
    let too_large = (StatusCode::PAYLOAD_TOO_LARGE, None);

    let dead = dir.path().join(DEAD);
    let counts = async || {
        let dead = if dead.exists() {
            dead_letters(&dead).lines().count()
        } else {
            0
        };
        let delivered = format!("{STORED}{{site=\"site-a\"}}");
        let delivered = receiver.metric(&delivered).await.unwrap_or_default();
        let broken = refused(&receiver, "broken_body").await;
        (held(&kf, &web).await, dead, delivered, broken)
    };
    let mut cases = Cases::default();
    for (case, encoding, body, expected) in [
        ("plain", "identity", small.clone(), &stored),
        ("gzip", "gzip", packed.clone(), &stored),
        ("two gzip members", "gzip", members.clone(), &stored),
        ("the most", "gzip", gzip(&block(LARGEST_BODY)), &stored),
        (
            "a byte over the most",
            "gzip",
            gzip(&block(LARGEST_BODY + 1)),
            &too_large,
        ),
        ("no last byte", "gzip", cut(&packed, 1), &broken),
        ("no trailer", "gzip", cut(&packed, 8), &broken),
        ("half", "gzip", cut(&packed, packed.len() / 2), &broken),
        ("no last trailer", "gzip", cut(&members, 8), &broken),
        ("not gzip", "gzip", small.clone(), &broken),
    ] {
        let before = counts().await;
        let request = reqwest::Client::new()
            .post(format!("http://{addr}/ingest"))
            .bearer_auth(TOKEN)
            .header("content-encoding", encoding)
            .header(RECORDS_HEADER, "2")
            .body(body);
        let answer = answered(request).await;
        let after = counts().await;
        let added = (
            after.0 - before.0,
            after.1 - before.1,
            after.2 - before.2,
            after.3 - before.3,
        );
        let expected_added = if expected == &stored {
            (1, 1, 1.0, 0.0)
        } else {
            (0, 0, 0.0, 1.0)
        };
        cases.check(case, answer == *expected && added == expected_added, || {
            format!("{answer:?}, added (landed, dead, stored, broken) {added:?}")
        });
    }
    cases.finish(|| receiver.log_text());
}

/// A record of the most bytes one may have is stored, or dead-lettered whole. A
/// block with one a byte longer is refused with none of it stored.
#[tokio::test]
async fn a_relay_block_with_a_record_over_the_limit_is_refused_whole() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let web = format!("web{suffix}");
    create_topic(&kf, &web, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let (receiver, addr) = start_process(&config(&kf, &suffix, dir.path()), None).await;

    let of_length = |org: &str, bytes: usize, n: u64| {
        let mut record = record(org, "web", n);
        record["fill"] = "".into();
        let empty = record.to_string().len();
        record["fill"] = "x".repeat(bytes - empty).into();
        assert_eq!(record.to_string().len(), bytes);
        record
    };
    let longest = of_length("acme", MAX_RECORD, 1);
    let mut off_list = of_length("other", MAX_RECORD, 2);
    for record in [&longest, &off_list] {
        let answer = send(addr, std::slice::from_ref(record)).await;
        let stored = (StatusCode::OK, Some("1".into()));
        assert_eq!(answer, stored, "{}", record["n"]);
    }
    let over = [
        record("acme", "web", 3),
        record("other", "web", 4),
        of_length("acme", MAX_RECORD + 1, 5),
    ];
    let answer = send(addr, &over).await;
    assert_eq!(answer, (StatusCode::PAYLOAD_TOO_LARGE, None));
    assert_eq!(refused(&receiver, "record_too_large").await, 1.0);
    // The same limit for a record with a line break in it, by itself.
    let broken = of_length("acme", MAX_RECORD, 6).to_string();
    let broken = broken.replacen('{', "{\n", 1) + "\n";
    let answer = post(addr, TOKEN, &["1"], broken).await;
    assert_eq!(answer, (StatusCode::PAYLOAD_TOO_LARGE, None));
    assert_eq!(refused(&receiver, "record_too_large").await, 2.0);

    assert_eq!(held(&kf, &web).await, 1);
    let mut stored = landed(&kf, &web, 1).await.remove(0);
    let relayed = stored.as_object_mut().unwrap().remove("_timestamp_relayed");
    assert!(relayed.is_some());
    assert!(stored == longest, "the stored record is not the one sent");

    // No dead letter names an org.
    off_list.as_object_mut().unwrap().remove("_org_id");
    let dead = dead_letters(&dir.path().join(DEAD));
    let entries: Vec<Value> = dead
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(entries.len(), 1);
    assert!(
        entries[0]["_json"] == off_list,
        "not whole in {} bytes. Log:\n{}",
        dead.len(),
        receiver.log_text()
    );
}

/// Every relay metric after a known set of blocks from two sites.
#[tokio::test]
async fn the_relay_metrics_count_each_sites_blocks() {
    const OTHER_TOKEN: &str = "token-site-b-1";
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    create_topic(&kf, &format!("web{suffix}"), &[]).await;
    // Too small for the record of `dns` that is sent.
    let small = [("max.message.bytes", "1000")];
    create_topic(&kf, &format!("dns{suffix}"), &small).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(&kf, &suffix, dir.path());
    let tokens = format!("site-a:{TOKEN}\nsite-b:{OTHER_TOKEN}\n");
    std::fs::write(dir.path().join("tokens"), tokens).unwrap();
    let credentials = &mut config.ingest_bindings.credentials;
    let mut other = credentials["site-a"].clone();
    other.relay.as_mut().unwrap().writes[0].sources = vec!["web".into(), "none".into()];
    credentials.insert("site-b".into(), other);
    let overrides = &mut config.kafka.librdkafka_overrides;
    overrides.insert("allow.auto.create.topics".into(), "false".into());
    let (receiver, addr) = start_process(&config, None).await;

    let good = record("acme", "web", 1).to_string();
    let without = |field: &str| {
        let mut record = record("acme", "web", 1);
        record.as_object_mut().unwrap().remove(field);
        record.to_string()
    };
    let filled = |org: &str, source: &str, fill: String| {
        let mut record = record(org, source, 1);
        record["fill"] = fill.into();
        record.to_string()
    };
    // The topic's limit is on compressed bytes.
    let random: String = (0..100).map(|_| Uuid::new_v4().to_string()).collect();
    let lines = |records: &[&str]| records.join("\n") + "\n";
    let letter = json!({ "_dead_letter": "invalid", "_source": "dns", "_raw": "not json" });
    let letter = letter.to_string();
    let mixed = [
        &*good,
        &good,
        &letter,
        "not json",
        r#"{"_org_id":"acme","_org_id":"beta","_source":"web"}"#,
        &without("_org_id"),
        &without("_source"),
        &record("beta", "web", 1).to_string(),
        &record("other", "web", 1).to_string(),
        &filled("beta", "dns", random),
    ];
    let mixed = lines(&mixed);
    let over = lines(&[&good, &filled("acme", "web", "x".repeat(MAX_RECORD))]);
    let three = lines(&[&good, &good, &good]);
    let one = lines(&[&good]);
    let unserved = lines(&[&record("acme", "none", 1).to_string()]);

    let ok = |stored: &str| (StatusCode::OK, Some(stored.to_owned()));
    let refusal = |status: StatusCode| (status, None);
    let bad = refusal(StatusCode::BAD_REQUEST);
    let started = block::now_ms();
    let mut stored_by = started;
    // (token, counts, body, answer), the stored blocks first
    for (token, counts, body, expected) in [
        (TOKEN, &["10"][..], &mixed, ok("10")),
        (TOKEN, &["3"], &three, ok("3")),
        (OTHER_TOKEN, &["1"], &one, ok("1")),
        (TOKEN, &[], &one, bad.clone()),
        (TOKEN, &["0"], &one, bad.clone()),
        (TOKEN, &["1", "1"], &one, bad.clone()),
        (TOKEN, &["2"], &one, refusal(StatusCode::PAYLOAD_TOO_LARGE)),
        (TOKEN, &["1"], &good, bad),
        (
            TOKEN,
            &["100001"],
            &one,
            refusal(StatusCode::PAYLOAD_TOO_LARGE),
        ),
        (TOKEN, &["2"], &over, refusal(StatusCode::PAYLOAD_TOO_LARGE)),
        (
            OTHER_TOKEN,
            &["1"],
            &unserved,
            refusal(StatusCode::SERVICE_UNAVAILABLE),
        ),
    ] {
        let answer = post(addr, token, counts, body.clone()).await;
        assert_eq!(answer, expected, "{counts:?}\n{}", receiver.log_text());
        if answer.0 == StatusCode::OK {
            stored_by = block::now_ms();
            // So a refused block would be seen to move the time.
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    let mut metrics = receiver.metrics("receiver_relay_").await;
    #[allow(clippy::cast_precision_loss)]
    let between = started as f64 / 1_000.0..=stored_by as f64 / 1_000.0;
    for site in ["site-a", "site-b"] {
        let last = metrics.remove(&format!("{LAST_STORED}{{site=\"{site}\"}}"));
        let last = last.expect("a time");
        assert!(
            between.contains(&last),
            "{site}: {last} outside {between:?}"
        );
        // The last block of each was refused.
        let contact = metrics.remove(&format!("{LAST_CONTACT}{{site=\"{site}\"}}"));
        assert!(contact > Some(last), "{site}: {contact:?} not after {last}");
    }
    let stored = |site: &str| format!("{STORED}{{site=\"{site}\"}}");
    let dead = |reason: &str| format!("{DEAD_LETTERED}{{site=\"site-a\",reason=\"{reason}\"}}");
    let refused =
        |site: &str, reason: &str| format!("{REFUSED}{{site=\"{site}\",reason=\"{reason}\"}}");
    let expected = BTreeMap::from([
        (stored("site-a"), 5.0),
        (stored("site-b"), 1.0),
        (format!("{LETTERS}{{site=\"site-a\"}}"), 1.0),
        (dead("invalid"), 1.0),
        (dead("repeated_key"), 1.0),
        (dead("org_missing"), 1.0),
        (dead("source_missing"), 1.0),
        (dead("not_allowed"), 2.0),
        (dead("destination"), 1.0),
        (refused("site-a", "no_count"), 1.0),
        (refused("site-a", "bad_count"), 2.0),
        (refused("site-a", "wrong_count"), 1.0),
        (refused("site-a", "cut_short"), 1.0),
        (refused("site-a", "too_many"), 1.0),
        (refused("site-a", "record_too_large"), 1.0),
        (refused("site-b", "no_topic"), 1.0),
    ]);
    assert_eq!(metrics, expected);
}

/// A receiver started on settings that could lose a confirmed record refuses a
/// reload that adds a relay, says which key and that it takes a restart, and
/// keeps the config it has.
#[tokio::test]
async fn a_reload_with_a_relay_is_refused_where_the_start_could_lose_its_records() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let main = format!("main{suffix}");
    create_topic(&kf, &main, &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let mut next = config(&kf, &suffix, dir.path());
    let mut started = next.clone();
    started.ingest_bindings.credentials.clear();
    started.routing.dlq.file_durable = Some(false);
    let (receiver, addr) = start_process(&started, None).await;

    next.server.bind_address = addr.to_string();
    let reload = receiver.reload(&next).await.expect("an answer");
    let Reload::Refused(line) = reload else {
        panic!("{reload:?}. Log:\n{}", receiver.log_text());
    };
    assert!(line.contains("routing.dlq.file_durable"), "{line}");
    assert!(line.contains("takes a restart"), "{line}");

    let block = [record("acme", "web", 1)];
    assert_eq!(send(addr, &block).await, (StatusCode::BAD_REQUEST, None));
    let plain = post(addr, PLAIN, &[], body(&block)).await;
    assert_eq!(plain, (StatusCode::OK, None));
    assert_eq!(held(&kf, &main).await, 1);
}

/// A receiver started on [`config`], its address, and the config to change and
/// reload.
async fn reloadable(
    kf: &KafkaTestConfig,
    suffix: &str,
    dir: &Path,
) -> (Receiver, SocketAddr, Config) {
    for source in ["main", "web", "dns"] {
        create_topic(kf, &format!("{source}{suffix}"), &[]).await;
    }
    let mut config = config(kf, suffix, dir);
    let (receiver, addr) = start_process(&config, None).await;
    config.server.bind_address = addr.to_string();
    (receiver, addr, config)
}

/// A pair a reload takes off its site's list is dead-lettered from the next
/// block on, and the site's other pair still lands.
#[tokio::test]
async fn a_reload_takes_a_pair_off_its_sites_list() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let dir = tempfile::tempdir().unwrap();
    let (receiver, addr, mut config) = reloadable(&kf, &suffix, dir.path()).await;
    let stored = (StatusCode::OK, Some("2".into()));
    let block = |n| [record("acme", "web", n), record("beta", "dns", n + 1)];
    assert_eq!(send(addr, &block(1)).await, stored);

    let credentials = &mut config.ingest_bindings.credentials;
    let site = credentials.get_mut("site-a").unwrap();
    let writes = &mut site.relay.as_mut().unwrap().writes;
    writes.retain(|pair| pair.org == "acme");
    assert_eq!(receiver.reload(&config).await, Ok(Reload::Live));

    assert_eq!(send(addr, &block(3)).await, stored);
    assert_eq!(held(&kf, &format!("web{suffix}")).await, 2);
    assert_eq!(held(&kf, &format!("dns{suffix}")).await, 1);
    let dead = dead_letters(&dir.path().join(DEAD));
    let off_list = dead.matches("are not on its site's list").count();
    assert_eq!(off_list, 1, "{dead}");
}

/// A site taken out of the config and the token file has no more blocks
/// stored, and its token soon stops working. Every other credential keeps
/// working.
#[tokio::test]
async fn a_reload_takes_out_a_site_and_its_token() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let dir = tempfile::tempdir().unwrap();
    let (receiver, addr, mut config) = reloadable(&kf, &suffix, dir.path()).await;
    let block = [record("acme", "web", 1)];
    assert_eq!(send(addr, &block).await, (StatusCode::OK, Some("1".into())));

    config.ingest_bindings.credentials.clear();
    std::fs::write(dir.path().join("tokens"), format!("plain:{PLAIN}\n")).unwrap();
    assert_eq!(receiver.reload(&config).await, Ok(Reload::Live));

    // The routes change first, and a block of no known site is a 400.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match send(addr, &block).await {
            (StatusCode::UNAUTHORIZED, None) => break,
            answer => assert_eq!(answer, (StatusCode::BAD_REQUEST, None)),
        }
        let late = tokio::time::Instant::now() > deadline;
        assert!(
            !late,
            "the token still works. Log:\n{}",
            receiver.log_text()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(held(&kf, &format!("web{suffix}")).await, 1);
    let plain = post(addr, PLAIN, &[], body(&block)).await;
    assert_eq!(plain, (StatusCode::OK, None));
}

/// A reload that finds no token file keeps the tokens in use.
#[tokio::test]
async fn a_reload_with_no_token_file_keeps_a_sites_token() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let dir = tempfile::tempdir().unwrap();
    let (receiver, addr, config) = reloadable(&kf, &suffix, dir.path()).await;

    std::fs::remove_file(dir.path().join("tokens")).unwrap();
    assert_eq!(receiver.reload(&config).await, Ok(Reload::Live));
    let failed = || receiver.log_text().contains("Token refresh failed");
    crate::common::eventually(Duration::from_secs(10), failed).await;
    assert!(failed(), "never read. Log:\n{}", receiver.log_text());

    let block = [record("acme", "web", 1)];
    assert_eq!(send(addr, &block).await, (StatusCode::OK, Some("1".into())));
}

/// A reload to a mode that reads no token is refused, and the site's token
/// keeps working.
#[tokio::test]
async fn a_reload_to_a_mode_with_no_token_is_refused_with_a_relay() {
    let Some((_handle, kf)) = kafka_backend().await else {
        return;
    };
    let suffix = test_topic_suffix();
    let dir = tempfile::tempdir().unwrap();
    let (receiver, addr, mut config) = reloadable(&kf, &suffix, dir.path()).await;

    config.server.auth.mode = AuthMode::None;
    let reload = receiver.reload(&config).await.expect("an answer");
    let Reload::Refused(line) = reload else {
        panic!("{reload:?}. Log:\n{}", receiver.log_text());
    };
    assert!(line.contains("server.auth.mode"), "{line}");

    let block = [record("acme", "web", 1)];
    assert_eq!(send(addr, &block).await, (StatusCode::OK, Some("1".into())));
}

/// A block goes unconfirmed while a destination that confirms delivery hasn't,
/// though the receiver started on one that never does.
#[tokio::test]
async fn a_relay_added_by_a_reload_waits_for_a_destination_that_now_confirms() {
    let dir = tempfile::tempdir().unwrap();
    // It takes a connection and never answers.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = format!("http://{}", silent.local_addr().unwrap());
    let sink = Sink::start().await;
    let to = |endpoint: &str, confirms: bool| {
        let mut config = config(&kafka_plain_config("127.0.0.1:1"), "_land", dir.path());
        let archive = json!({"grpc": {"endpoint": endpoint, "confirms_delivery": confirms}});
        let archive = serde_json::from_value(archive).unwrap();
        config.destinations.named.insert("archive".into(), archive);
        let sources = json!({"web": "archive"});
        config.destinations.sources = serde_json::from_value(sources).unwrap();
        config
    };
    let mut started = to(&silent, false);
    started.ingest_bindings.credentials.clear();
    let (receiver, addr) = start_process(&started, None).await;
    let gives = async |guarantee: &str, reason: &str| {
        let labels = format!(
            "guarantee=\"{guarantee}\",reason=\"{reason}\",listener=\"http\",source=\"web\""
        );
        let series = format!("pipeline_delivery_guarantee{{{labels}}}");
        receiver.metric(&series).await.unwrap_or_default()
    };
    let guarantee = async || {
        (
            gives("at_least_once", "confirmed").await,
            gives("best_effort", "sink_cannot_confirm").await,
        )
    };
    assert_eq!(guarantee().await, (0.0, 1.0), "at the start");

    for (endpoint, marker, answer) in [
        (&*silent, "silent", (StatusCode::SERVICE_UNAVAILABLE, None)),
        (sink.endpoint(), "sunk", (StatusCode::OK, Some("1".into()))),
    ] {
        let mut next = to(endpoint, true);
        next.server.bind_address = addr.to_string();
        assert_eq!(receiver.reload(&next).await, Ok(Reload::Live), "{marker}");
        assert_eq!(guarantee().await, (1.0, 0.0), "{marker}");
        let mut one = record("acme", "web", 1);
        one["marker"] = marker.into();
        assert_eq!(send(addr, &[one]).await, answer, "{marker}");
    }
    assert!(sink.wait_for("sunk", Duration::from_secs(10)).await);

    started.server.bind_address = addr.to_string();
    assert_eq!(receiver.reload(&started).await, Ok(Reload::Live));
    assert_eq!(guarantee().await, (0.0, 1.0), "reloaded as it started");
}
