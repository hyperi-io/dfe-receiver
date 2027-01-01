// Project:   dfe-receiver
// File:      tests/integration/relay_site.rs
// Purpose:   The binary started with a `relay` section
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A receiver that sends its records to another, run as its own process.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::large_futures)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::{Range, RangeInclusive};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use dfe_receiver::config::{AuthMode, Config, KafkaInConfig, OrgBinding, RelayConfig};
use dfe_receiver::relay::block::now_ms;
use dfe_receiver::relay::config::{RelayBinding, RelayWrites};
use dfe_receiver::relay::metrics::{
    SITE_DISK_FREE, SITE_LAST_STORED, SITE_OLDEST, SITE_QUEUE, SITE_SET_ASIDE, STORED,
};
use dfe_receiver::tenancy::Listener;
use reqwest::StatusCode;
use scalo::rules::{MatchConfig, RuleConfig, SetAction};
use scalo::transport::otlp::OtlpProtocol;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::common::peers::{Pki, Receiver, free_addr};
use crate::common::{
    KafkaHandle, KafkaTestConfig, create_topic, eventually, kafka_backend, kafka_consume_next,
    kafka_consumer, test_topic_suffix,
};
use crate::kafka_in::Bed;
use crate::relay::over_otlp::{counted, listening};
use crate::relay::{DEAD, TOKEN, config, dead_letters, held};
use crate::relay_outbound::Way;

/// How long the slowest build host gets to move every record.
pub(crate) const PATIENCE: Duration = Duration::from_mins(3);
/// Records in one request.
pub(crate) const REQUEST: u64 = 100;
/// Records sent over each of `/ingest` and syslog.
const HALF: u64 = 10_000;
const GRPC: Way = Way::Otlp(OtlpProtocol::Grpc);

/// The receiver at the centre, with a real Kafka behind it.
struct Central {
    receiver: Receiver,
    base: Config,
    addrs: [SocketAddr; 3],
    kf: KafkaTestConfig,
    _broker: KafkaHandle,
    suffix: String,
    dir: tempfile::TempDir,
    /// Its certificate's, where it takes `/ingest` over HTTPS.
    pki: Option<Pki>,
}

impl Central {
    /// `None` only where Docker is down outside CI.
    async fn start() -> Option<Self> {
        let (broker, kf) = kafka_backend().await?;
        let suffix = test_topic_suffix();
        for source in ["web", "syslog"] {
            create_topic(&kf, &format!("{source}{suffix}"), &[]).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut base = config(&kf, &suffix, dir.path());
        let writes = [("acme", "web"), ("beta", "syslog")].map(|(org, source)| RelayWrites {
            org: org.into(),
            sources: vec![source.into()],
        });
        let binding = OrgBinding {
            relay: Some(RelayBinding {
                writes: writes.to_vec(),
                forwards: Vec::new(),
            }),
            ..OrgBinding::default()
        };
        let credentials = &mut base.ingest_bindings.credentials;
        credentials.insert("site-a".into(), binding);
        let (receiver, addrs) = Self::open(&base, None).await;
        Some(Self {
            receiver,
            base,
            addrs,
            kf,
            _broker: broker,
            suffix,
            dir,
            pki: None,
        })
    }

    async fn open(base: &Config, addrs: Option<[SocketAddr; 3]>) -> (Receiver, [SocketAddr; 3]) {
        Receiver::start_as_is(None, || {
            let addrs = addrs.unwrap_or_else(|| [free_addr(), free_addr(), free_addr()]);
            let mut config = listening(base, addrs);
            config.server.auth = base.server.auth.clone();
            (config, addrs.to_vec(), addrs)
        })
        .await
        .expect("central")
    }

    /// Start it again where its site looks for it.
    async fn restart(&mut self) {
        (self.receiver, _) = Self::open(&self.base, Some(self.addrs)).await;
    }

    /// Kill it once it has stored part of what its site sends.
    async fn kill_part_way(&mut self) {
        let deadline = Instant::now() + PATIENCE;
        while counted(&self.receiver, STORED, "").await < 1.0 {
            assert!(Instant::now() < deadline, "central stored nothing");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.receiver.kill().await;
    }

    /// How many records of `source` are on Kafka, repeats included.
    async fn held(&self, source: &str) -> u64 {
        held(&self.kf, &format!("{source}{}", self.suffix)).await
    }

    /// Every record of `source`, as [`landed`] reads them.
    async fn landed(&self, source: &str, expected: BTreeSet<u64>) -> BTreeMap<u64, Vec<Value>> {
        let topic = format!("{source}{}", self.suffix);
        landed(&self.kf, &topic, expected, &self.receiver).await
    }

    /// Wait until central serves that its site holds nothing and had a block
    /// stored since `started`.
    async fn check_gauges(&self, started: u64) {
        let since = Duration::from_millis(started).as_secs_f64();
        self.wait_for_gauges(|of| {
            [SITE_OLDEST, SITE_QUEUE, SITE_SET_ASIDE]
                .iter()
                .all(|name| of(name) == Some(0.0))
                && of(SITE_LAST_STORED).is_some_and(|at| at >= since)
                && of(SITE_DISK_FREE).is_some_and(|room| room > 0.0)
        })
        .await;
    }

    /// Wait until what central serves of its site's gauges is as `expected`.
    async fn wait_for_gauges(&self, expected: impl Fn(&dyn Fn(&str) -> Option<f64>) -> bool) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let served = self.receiver.metrics("receiver_relay_site_").await;
            let of = |name: &str| served.get(&format!("{name}{{site=\"site-a\"}}")).copied();
            if expected(&of) {
                return;
            }
            assert!(Instant::now() < deadline, "the site's gauges: {served:?}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Check that all of `posted` landed as the site stamped it.
    async fn check_posted(&self, posted: &[Posted]) -> BTreeMap<u64, Vec<Value>> {
        let expected = posted.iter().flat_map(|request| request.numbers.clone());
        let landed = self.landed("web", expected.collect()).await;
        for request in posted {
            for n in request.numbers.clone() {
                for record in &landed[&n] {
                    check(record, "acme", "web", request.sent..=request.answered);
                }
            }
        }
        landed
    }
}

/// Every record on `topic` by its number, once all of `expected` are there.
pub(crate) async fn landed(
    kf: &KafkaTestConfig,
    topic: &str,
    expected: BTreeSet<u64>,
    central: &Receiver,
) -> BTreeMap<u64, Vec<Value>> {
    let consumer = kafka_consumer(kf, topic).unwrap();
    let deadline = Instant::now() + PATIENCE;
    let mut landed: BTreeMap<u64, Vec<Value>> = BTreeMap::new();
    let mut missing = expected;
    let mut read = 0;
    let mut total = u64::MAX;
    while read < total {
        let left = deadline.saturating_duration_since(Instant::now());
        let Some(payload) = kafka_consume_next(&consumer, left).await else {
            let first: Vec<&u64> = missing.iter().take(5).collect();
            panic!(
                "{topic}: {} are missing, first {first:?}, in {read} read. Central's log:\n{}",
                missing.len(),
                central.log_text()
            );
        };
        let record: Value = serde_json::from_slice(&payload).expect("JSON");
        let n = number(&record);
        landed.entry(n).or_default().push(record);
        read += 1;
        missing.remove(&n);
        if missing.is_empty() && total == u64::MAX {
            total = held(kf, topic).await;
        }
    }
    eprintln!("{topic}: {} records in {read} arrivals", landed.len());
    landed
}

/// Check where `record` is filed, and that the site received it `within`.
pub(crate) fn check(record: &Value, org: &str, source: &str, within: RangeInclusive<u64>) {
    assert_eq!(record["_org_id"], org, "{record}");
    assert_eq!(record["_source"], source, "{record}");
    let received = record["_timestamp_received"].as_u64().unwrap();
    assert!(within.contains(&received), "not in {within:?}: {record}");
    let relayed = record["_timestamp_relayed"].as_u64().unwrap();
    assert!(received <= relayed, "{record}");
}

/// The number of a record of either source.
fn number(record: &Value) -> u64 {
    let in_message = || record["message"].as_str()?.strip_prefix("n=")?.parse().ok();
    record["n"]
        .as_u64()
        .or_else(in_message)
        .unwrap_or_else(|| panic!("no number: {record}"))
}

/// One request the site answered, and when.
#[derive(Debug)]
pub(crate) struct Posted {
    pub(crate) numbers: Range<u64>,
    pub(crate) sent: u64,
    pub(crate) answered: u64,
}

/// A sender to a site's `/ingest`.
#[derive(Clone)]
pub(crate) struct Sender {
    client: reqwest::Client,
    url: String,
}

impl Sender {
    /// A sender to the receiver whose HTTP listener is at `addr`.
    pub(crate) fn to(addr: SocketAddr) -> Self {
        let client = reqwest::Client::builder().timeout(PATIENCE).build();
        Self {
            client: client.unwrap(),
            url: format!("http://{addr}/ingest"),
        }
    }

    /// Send request number `request`, with `broken` as its second line. An error
    /// is no answer, and an answer has to be a 200.
    pub(crate) async fn post(&self, request: u64, broken: Option<&str>) -> reqwest::Result<Posted> {
        let numbers = request * REQUEST..(request + 1) * REQUEST;
        let mut lines: Vec<String> = numbers
            .clone()
            .map(|n| json!({"kind": "web", "n": n}).to_string())
            .collect();
        if let Some(broken) = broken {
            lines.insert(1, broken.into());
        }
        let sent = now_ms();
        let post = self.client.post(&self.url).body(lines.join("\n"));
        let response = post.send().await?;
        let answered = now_ms();
        let status = response.status();
        let said = response.text().await?;
        assert_eq!(status, StatusCode::OK, "{numbers:?}: {said}");
        Ok(Posted {
            numbers,
            sent,
            answered,
        })
    }

    /// Send `requests`, each answered before the next.
    pub(crate) async fn post_all(&self, requests: Range<u64>) -> Vec<Posted> {
        let mut posted = Vec::new();
        for request in requests {
            posted.push(self.post(request, None).await.expect("an answer"));
        }
        posted
    }
}

/// The config of the receiver `id`, whose queue and token are in `dir`, sending
/// to `endpoint` by `way`. Its HTTP listener asks for no token.
pub(crate) fn sending(
    dir: &Path,
    (id, token): (&str, &str),
    endpoint: SocketAddr,
    way: Way,
) -> Config {
    let token_file = dir.join(format!("{id}-token"));
    std::fs::write(&token_file, format!("{id}:{token}\n")).unwrap();
    let mut config = crate::common::config();
    let relay = RelayConfig {
        path: dir.join(id),
        ..RelayConfig::default()
    };
    config.relay = Some(way.of(relay, endpoint, token_file));
    config.server.auth.mode = AuthMode::None;
    config.server.acknowledgements.enabled = true;
    config
}

/// A receiver at a remote site.
struct Site {
    receiver: Receiver,
    sender: Sender,
    syslog: SocketAddr,
}

impl Site {
    /// Start it on the one site folder `central` has, sending by `way`.
    async fn start(central: &Central, way: Way) -> Self {
        Self::reading(central, way, KafkaInConfig::default()).await
    }

    /// [`Self::start`], reading Kafka as `kafka_in` says.
    async fn reading(central: &Central, way: Way, kafka_in: KafkaInConfig) -> Self {
        let [ingest, grpc, http] = central.addrs;
        let endpoint = match way {
            Way::Otlp(OtlpProtocol::Grpc) => grpc,
            Way::Otlp(OtlpProtocol::Http) => http,
            Way::Ndjson => ingest,
        };
        let mut config = sending(central.dir.path(), ("site-a", TOKEN), endpoint, way);
        let http = config.relay.as_mut().and_then(|relay| relay.http.as_mut());
        if let (Some(pki), Some(http)) = (&central.pki, http) {
            http.endpoint = http.endpoint.replacen("http:", "https:", 1);
            http.allow_insecure_transport = false;
            http.tls.ca_paths = vec![pki.file("ca.crt").into()];
        }
        config.kafka_in = kafka_in;
        config.syslog.enabled = true;
        config.syslog.accept_unauthenticated = true;
        config.syslog.tls.enabled = false;
        for (listener, org) in [
            (Listener::Http, "acme"),
            (Listener::KafkaIn, "acme"),
            (Listener::Syslog, "beta"),
        ] {
            let binding = OrgBinding {
                orgs: vec![org.into()],
                ..OrgBinding::default()
            };
            config.ingest_bindings.listeners.insert(listener, binding);
        }
        let web = RuleConfig::new("web", "_source", SetAction::value("web"));
        config.rules.rules = vec![web.matching(MatchConfig::equals("kind", "web"))];
        let (receiver, [http, syslog]) = Receiver::start_as_is(None, || {
            let [http, syslog] = [free_addr(), free_addr()];
            config.server.bind_address = http.to_string();
            config.syslog.tcp_bind_address = syslog.to_string();
            config.syslog.udp_bind_address = syslog.to_string();
            config.validate().expect("a valid site config");
            (config.clone(), vec![http, syslog], [http, syslog])
        })
        .await
        .expect("site");
        Self {
            receiver,
            sender: Sender::to(http),
            syslog,
        }
    }

    /// Send `numbers` over one syslog TCP connection.
    async fn log(&self, numbers: Range<u64>) {
        let lines: Vec<String> = numbers
            .map(|n| format!("<14>1 2026-01-02T03:04:05Z host-a numbers - - - n={n}\n"))
            .collect();
        let write = async {
            let mut stream = TcpStream::connect(self.syslog).await?;
            stream.write_all(lines.concat().as_bytes()).await?;
            stream.shutdown().await
        };
        let written = tokio::time::timeout(PATIENCE, write).await;
        written.expect("the site reads").expect("syslog");
    }
}

/// Every record a site takes is on Kafka at central under its org, its source
/// and the time the site received it, and a broken line beside good ones is
/// with central's dead letters.
async fn every_record_lands(way: Way) {
    let Some(mut central) = Central::start().await else {
        return;
    };
    if matches!(way, Way::Ndjson) {
        let pki = Pki::generate().await;
        central.base.server.tls = pki.server_tls("none");
        central.pki = Some(pki);
        central.receiver.kill().await;
        central.restart().await;
    }
    let site = Site::start(&central, way).await;
    let broken = format!("broken-{}", uuid::Uuid::new_v4());
    let last = HALF / REQUEST - 1;
    let started = now_ms();
    let (mut posted, more, mixed, ()) = tokio::join!(
        site.sender.post_all(0..last / 2),
        site.sender.post_all(last / 2..last),
        site.sender.post(last, Some(&broken)),
        site.log(HALF..2 * HALF),
    );
    posted.extend(more);
    posted.push(mixed.expect("an answer"));

    let web = central.check_posted(&posted).await;
    assert!(web.keys().copied().eq(0..HALF), "numbers nobody sent");
    let logged = central.landed("syslog", (HALF..2 * HALF).collect()).await;
    assert!(logged.keys().copied().eq(HALF..2 * HALF));
    let ended = now_ms();
    for record in logged.values().flatten() {
        check(record, "beta", "syslog", started..=ended);
    }

    let dead = central.dir.path().join(DEAD);
    let is_there = || dead.exists() && dead_letters(&dead).contains(&broken);
    assert!(
        eventually(PATIENCE, is_there).await,
        "no letter of {broken}"
    );
    if matches!(way, Way::Otlp(_)) {
        central.check_gauges(started).await;
    }
}

#[tokio::test]
async fn every_record_of_a_site_lands_at_central_over_grpc() {
    every_record_lands(GRPC).await;
}

#[tokio::test]
async fn every_record_of_a_site_lands_at_central_over_http() {
    every_record_lands(Way::Otlp(OtlpProtocol::Http)).await;
}

#[tokio::test]
async fn every_record_of_a_site_lands_at_central_as_ndjson() {
    every_record_lands(Way::Ndjson).await;
}

/// Central is killed part way, comes back with no topic for the records and then
/// with one. The site answers 200 throughout, central serves how far behind it
/// is, and no record is missing.
#[tokio::test]
async fn a_site_takes_records_while_central_is_down() {
    let Some(mut central) = Central::start().await else {
        return;
    };
    let site = Site::start(&central, GRPC).await;
    let (mut posted, ()) = tokio::join!(site.sender.post_all(0..100), central.kill_part_way());
    posted.extend(site.sender.post_all(100..200).await);
    let before = central.held("web").await;
    assert!(before < 200 * REQUEST, "central was never behind");

    let suffix = central.base.routing.topic_suffix.clone();
    central.base.routing.topic_suffix = format!("{suffix}-none");
    central.restart().await;
    central
        .wait_for_gauges(|of| {
            [SITE_OLDEST, SITE_QUEUE]
                .iter()
                .all(|name| of(name).is_some_and(|value| value > 0.0))
        })
        .await;
    central.receiver.kill().await;
    central.base.routing.topic_suffix = suffix;
    central.restart().await;
    posted.extend(site.sender.post_all(200..250).await);
    let landed = central.check_posted(&posted).await;
    assert!(landed.keys().copied().eq(0..250 * REQUEST));
}

/// A site killed with a backlog, in the middle of requests, sends all it
/// answered for once it starts again. A kill keeps the page cache, so this
/// doesn't show that an answer waited for the sync.
#[tokio::test]
async fn a_killed_site_sends_its_backlog_when_it_starts_again() {
    let Some(mut central) = Central::start().await else {
        return;
    };
    central.receiver.kill().await;
    let mut site = Site::start(&central, GRPC).await;
    let (answered, mut answers) = mpsc::unbounded_channel();
    let mut lanes = JoinSet::new();
    for lane in 0..4 {
        let (sender, answered) = (site.sender.clone(), answered.clone());
        lanes.spawn(async move {
            for request in (lane..).step_by(4) {
                let Ok(posted) = sender.post(request, None).await else {
                    return;
                };
                answered.send(posted).expect("the test reads");
            }
        });
    }
    drop(answered);
    let mut posted = Vec::new();
    while posted.len() < 100 {
        posted.push(answers.recv().await.expect("the site answers"));
    }
    site.receiver.kill().await;
    while let Some(late) = answers.recv().await {
        posted.push(late);
    }
    while let Some(lane) = lanes.join_next().await {
        lane.expect("only 200s");
    }
    assert_eq!(central.held("web").await, 0, "no backlog");

    let _site = Site::start(&central, GRPC).await;
    central.restart().await;
    central.check_posted(&posted).await;
}

/// A site commits a Kafka record's offset once the record is in its queue, a
/// broken one too, so a kill with central away loses none of them.
#[tokio::test]
async fn a_killed_site_still_has_what_it_read_from_kafka() {
    const RECORDS: u64 = 500;
    let Some(mut central) = Central::start().await else {
        return;
    };
    let Some((_broker, bed)) = Bed::shared(1024 * 1024).await else {
        return;
    };
    central.receiver.kill().await;
    let started = now_ms();
    let mut site = Site::reading(&central, GRPC, bed.config.kafka_in.clone()).await;
    let broken = format!("broken-{}", uuid::Uuid::new_v4());
    let numbered = |n: u64| json!({"n": n, "kind": "web"}).to_string();
    let mut payloads: Vec<Vec<u8>> = (0..RECORDS).map(|n| numbered(n).into_bytes()).collect();
    payloads.push(format!("{{\"{broken}\": ").into_bytes());
    bed.produce(payloads).await;
    bed.wait_until_read().await;
    site.receiver.kill().await;
    assert_eq!(central.held("web").await, 0, "no backlog");

    let _site = Site::start(&central, GRPC).await;
    central.restart().await;
    let landed = central.landed("web", (0..RECORDS).collect()).await;
    for record in landed.values().flatten() {
        check(record, "acme", "web", started..=now_ms());
    }
    let dead = central.dir.path().join(DEAD);
    let is_there = || dead.exists() && dead_letters(&dead).contains(&broken);
    assert!(eventually(PATIENCE, is_there).await, "no letter of it");
}

/// In a pod, a `relay.path` with no volume mounted there stops the start.
#[tokio::test]
async fn a_site_with_no_volume_does_not_start_in_a_pod() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("receiver.yaml");
    std::fs::write(
        &config,
        r#"
server: { bind_address: "127.0.0.1:0" }
relay:
  path: /no-such-folder/relay
  otlp: { endpoint: "https://127.0.0.1:1", token_file: /no-such-folder/token }
"#,
    )
    .unwrap();
    // A clean environment keeps this machine's variables and .env out of the run.
    let run = Command::new(env!("CARGO_BIN_EXE_dfe-receiver"))
        .env_clear()
        .env("HOME", dir.path())
        .env("KUBERNETES_SERVICE_HOST", "10.0.0.1")
        .env("DFE_RECEIVER_VERSION_CHECK__ENABLED", "false")
        .current_dir(dir.path())
        .arg("--config")
        .arg(&config)
        .args([
            "--metrics-addr",
            "127.0.0.1:0",
            "--log-format",
            "text",
            "run",
        ])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the receiver exits")
        .expect("the receiver runs");
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output.status.success(), "it started: {printed}");
    assert!(
        printed.contains("relay.path /no-such-folder/relay is on the container's own disk"),
        "{printed}"
    );
}
