// Project:   dfe-receiver
// File:      tests/integration/one_way_udp.rs
// Purpose:   scalo one-way UDP senders against the receiver binary
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A real `UdpTransport` sends over loopback to the receiver binary, whose
//! records are read back from a gRPC destination standing in for dfe-loader and
//! whose counters are scraped from `/metrics`.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::panic)]
#![allow(clippy::large_futures)]

use std::collections::BTreeSet;
use std::io::Write as _;
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use scalo::transport::grpc::{GrpcConfig, GrpcTransport};
use scalo::transport::udp::{UdpConfig, UdpTransport};
use scalo::transport::{
    PayloadFormat, Record, RecordMeta, SendResult, TransportBase, TransportReceiver,
    TransportSender,
};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::common::eventually;
use crate::common::peers::free_addr;

/// How long anything here may take before the test fails.
const PATIENCE: Duration = Duration::from_secs(60);

/// How long the destination stays quiet before it is taken to have it all.
const QUIET: Duration = Duration::from_secs(5);

/// Longer than the 30 s the pipeline's circuit stays open.
const PAST_THE_CIRCUIT: Duration = Duration::from_secs(40);

/// A receiver process, killed when the test ends.
struct Receiver {
    child: Child,
    listener: SocketAddr,
    ingest: SocketAddr,
    metrics: String,
    dir: tempfile::TempDir,
}

impl Drop for Receiver {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A destination whose own queue holds `room` records.
async fn destination(room: usize) -> (String, GrpcTransport) {
    let config = GrpcConfig {
        recv_buffer_size: room,
        ..GrpcConfig::server("127.0.0.1:0")
    };
    let transport = GrpcTransport::new(&config).await.unwrap();
    let address = transport.local_addr().unwrap();
    (format!("http://{address}"), transport)
}

/// A loopback address no UDP socket holds.
fn free_udp_addr() -> SocketAddr {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap()
}

/// Run the binary with its records going to `loader`. `section` is the
/// `one_way_udp` keys after `listen.address`, and `rest` more top-level keys.
fn spawn(loader: &str, udp: SocketAddr, section: &str, rest: &str) -> Receiver {
    let dir = tempfile::tempdir().unwrap();
    let (ingest, metrics) = (free_addr(), free_addr());
    let config = dir.path().join("receiver.yaml");
    let dlq = dir.path().join("dlq");
    let yaml = format!(
        r#"server:
  bind_address: "{ingest}"
  auth:
    mode: none
{rest}
destinations:
  default: loader
loader:
  transport: grpc
  grpc_endpoint: "{loader}"
routing:
  dlq:
    file_path: "{}"
ingest_bindings:
  listeners:
    one_way_udp:
      orgs: [netops]
one_way_udp:
  listen:
    address: "{udp}"
{section}
"#,
        dlq.display()
    );
    std::fs::File::create(&config)
        .unwrap()
        .write_all(yaml.as_bytes())
        .unwrap();
    let log = std::fs::File::create(dir.path().join("receiver.log")).unwrap();
    // A clean environment keeps this machine's variables and .env out of the run.
    let child = Command::new(env!("CARGO_BIN_EXE_dfe-receiver"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", dir.path())
        .env("DFE_RECEIVER_VERSION_CHECK__ENABLED", "false")
        .envs([crate::common::pod_memory()])
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
        .current_dir(dir.path())
        .arg("--config")
        .arg(&config)
        .arg("--metrics-addr")
        .arg(metrics.to_string())
        .args(["--log-format", "text", "run"])
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(log)
        .spawn()
        .unwrap();
    Receiver {
        child,
        listener: udp,
        ingest,
        metrics: format!("http://{metrics}/metrics"),
        dir,
    }
}

/// An enabled listener, once it has bound.
async fn start(loader: &str, listen: &str, rest: &str) -> Receiver {
    let receiver = spawn(
        loader,
        free_udp_addr(),
        &format!("{listen}\n  enabled: true"),
        rest,
    );
    receiver.logged("One-way UDP listener started").await;
    receiver
}

impl Receiver {
    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("receiver.log")).unwrap_or_default()
    }

    async fn logged(&self, line: &str) {
        let came = eventually(PATIENCE, || self.log().contains(line)).await;
        assert!(came, "never logged {line:?}: {}", self.log());
    }

    /// The sum of the series `name` whose labels hold `label`.
    async fn counter(&self, name: &str, label: &str) -> u64 {
        let text = reqwest::get(&self.metrics)
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        text.lines()
            .filter(|line| !line.starts_with('#') && line.contains(label))
            .filter_map(|line| {
                let (series, value) = line.rsplit_once(' ')?;
                let series = series.split('{').next()?;
                series
                    .ends_with(name)
                    .then(|| value.parse::<f64>().ok())
                    .flatten()
            })
            .sum::<f64>() as u64
    }

    async fn counts(&self, name: &str, label: &str, least: u64) {
        let deadline = Instant::now() + PATIENCE;
        while self.counter(name, label).await < least {
            assert!(
                Instant::now() < deadline,
                "{name} {label} stayed under {least}: {}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The process's `VmRSS` or `VmHWM`, in bytes.
    fn memory(&self, field: &str) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.child.id())).unwrap();
        let line = status.lines().find(|l| l.starts_with(field)).unwrap();
        line.split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u64>()
            .unwrap()
            * 1024
    }

    fn terminate(&self) {
        let sent = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
    }

    /// How the process ended, by `deadline`.
    async fn exited(&mut self, deadline: Instant) -> ExitStatus {
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "still running: {}", self.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// The records the destination takes, until `count` have come or it goes quiet.
async fn taken(loader: &GrpcTransport, count: usize) -> Vec<serde_json::Value> {
    taken_within(loader, count, QUIET).await
}

/// [`taken`] with the quiet that ends it.
async fn taken_within(
    loader: &GrpcTransport,
    count: usize,
    quiet: Duration,
) -> Vec<serde_json::Value> {
    let mut records = Vec::new();
    let mut quiet_from = Instant::now();
    while records.len() < count && quiet_from.elapsed() < quiet {
        let batch = loader.recv(1000).await.unwrap();
        if !batch.records.is_empty() {
            quiet_from = Instant::now();
        }
        for record in batch.records {
            records.push(serde_json::from_slice(&record.payload).unwrap());
        }
    }
    records
}

/// The `n` of each record, checked to have come once each.
fn numbers(records: &[serde_json::Value]) -> BTreeSet<u64> {
    let numbers: BTreeSet<u64> = records.iter().map(|r| r["n"].as_u64().unwrap()).collect();
    assert_eq!(numbers.len(), records.len(), "a record arrived twice");
    numbers
}

fn record(payload: impl Into<Bytes>) -> Record {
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

/// The records numbered `from`, `count` of them, each padded by `pad` bytes.
fn numbered(from: usize, count: usize, pad: usize) -> Vec<Record> {
    let pad = "x".repeat(pad);
    (from..from + count)
        .map(|n| record(format!(r#"{{"n":{n},"pad":"{pad}"}}"#)))
        .collect()
}

fn sender(to: SocketAddr) -> UdpTransport {
    UdpTransport::new(&UdpConfig {
        address: to.to_string(),
        sender: Some("site-a".into()),
        ..UdpConfig::default()
    })
    .unwrap()
}

async fn send(sender: &UdpTransport, records: &[Record]) {
    let sent = sender.send_batch(records).await;
    assert!(matches!(sent, SendResult::Ok), "{sent:?}");
}

/// Every record arrives once, as one posted to `/ingest` does.
#[tokio::test]
async fn every_record_arrives_once_as_ingest_delivers_it() {
    let (endpoint, loader) = destination(10_000).await;
    let receiver = start(&endpoint, "", "").await;
    let udp = sender(receiver.listener);
    for batch in 0..10 {
        send(&udp, &numbered(batch * 500, 500, 0)).await;
    }
    // About 1 MiB in one record, as much as a sender's largest message holds.
    send(&udp, &numbered(5000, 1, 1_000_000)).await;
    udp.close().await.unwrap();

    let records = taken(&loader, 5001).await;
    assert_eq!(numbers(&records), (0..=5000).collect());
    assert!(records.iter().all(|r| r["_org_id"] == "netops"));
    let large = records.iter().find(|r| r["n"] == 5000).unwrap();
    assert_eq!(large["pad"].as_str().unwrap().len(), 1_000_000);

    let posted = reqwest::Client::new()
        .post(format!("http://{}/ingest", receiver.ingest))
        .body(r#"{"n":0,"pad":""}"#)
        .send()
        .await
        .unwrap();
    assert!(posted.status().is_success(), "{}", posted.status());
    let by_http = taken(&loader, 1).await;
    let keys = |r: &serde_json::Value| -> BTreeSet<String> {
        r.as_object().unwrap().keys().cloned().collect()
    };
    let by_udp = records.iter().find(|r| r["n"] == 0).unwrap();
    assert_eq!(keys(by_udp), keys(&by_http[0]));

    let label = r#"transport="one_way_udp""#;
    receiver
        .counts("receiver_requests_success_total", label, 5001)
        .await;
    assert_eq!(receiver.counter("udp_records_lost_total", "").await, 0);
}

/// A link that drops the datagrams whose place in the stream is in `drop`.
struct Link {
    address: SocketAddr,
    drop_from: Arc<AtomicUsize>,
    drop_to: Arc<AtomicUsize>,
    passed: Arc<AtomicUsize>,
}

impl Link {
    /// Forward to `to` from a socket bound on `from`.
    async fn open(from: &str, to: SocketAddr) -> Self {
        let inside = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let outside = UdpSocket::bind(format!("{from}:0")).await.unwrap();
        let link = Self {
            address: inside.local_addr().unwrap(),
            drop_from: Arc::new(AtomicUsize::new(usize::MAX)),
            drop_to: Arc::new(AtomicUsize::new(usize::MAX)),
            passed: Arc::new(AtomicUsize::new(0)),
        };
        let (drop_from, drop_to) = (link.drop_from.clone(), link.drop_to.clone());
        let passed = link.passed.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; 64 * 1024];
            while let Ok((len, _)) = inside.recv_from(&mut buffer).await {
                let at = passed.fetch_add(1, Ordering::SeqCst);
                let lost = (drop_from.load(Ordering::SeqCst)..drop_to.load(Ordering::SeqCst))
                    .contains(&at);
                if !lost {
                    outside.send_to(&buffer[..len], to).await.unwrap();
                }
            }
        });
        link
    }

    /// Drop the `count` datagrams that follow the next `after`.
    fn lose(&self, after: usize, count: usize) {
        let from = self.passed.load(Ordering::SeqCst) + after;
        self.drop_to.store(from + count, Ordering::SeqCst);
        self.drop_from.store(from, Ordering::SeqCst);
    }
}

/// A gap inside the repair limit costs nothing, and one past it costs whole
/// messages, counted to the record.
#[tokio::test]
async fn a_gap_past_the_repair_limit_costs_whole_messages_and_is_counted() {
    const EACH: usize = 100;
    const MESSAGES: usize = 20;
    let (endpoint, loader) = destination(10_000).await;
    let receiver = start(&endpoint, "    message_idle_ms: 500", "").await;
    let link = Link::open("127.0.0.1", receiver.listener).await;
    let udp = sender(link.address);
    // Each message is about 73 data packets and as many repair packets again.
    link.lose(10, 40);
    for batch in 0..MESSAGES {
        send(&udp, &numbered(batch * EACH, EACH, 1000)).await;
    }
    let records = taken(&loader, MESSAGES * EACH).await;
    assert_eq!(numbers(&records).len(), MESSAGES * EACH);
    receiver
        .counts("udp_messages_total", r#"outcome="repaired""#, 1)
        .await;
    assert_eq!(receiver.counter("udp_records_lost_total", "").await, 0);

    // Past what one message's repair packets cover, several messages over.
    link.lose(100, 600);
    for batch in MESSAGES..2 * MESSAGES {
        send(&udp, &numbered(batch * EACH, EACH, 1000)).await;
    }
    udp.close().await.unwrap();
    let records = taken(&loader, MESSAGES * EACH).await;
    let came = numbers(&records);
    let lost = MESSAGES * EACH - came.len();
    assert!(lost > 0 && lost.is_multiple_of(EACH), "lost {lost}");
    let newest = (2 * MESSAGES * EACH - 1) as u64;
    assert!(came.contains(&newest), "nothing came after the gap");
    for batch in MESSAGES..2 * MESSAGES {
        let of_it = came.range((batch * EACH) as u64..((batch + 1) * EACH) as u64);
        let of_it = of_it.count();
        assert!(of_it == 0 || of_it == EACH, "message {batch} came in part");
    }
    receiver
        .counts("udp_records_lost_total", "", lost as u64)
        .await;
    assert_eq!(
        receiver.counter("udp_records_lost_total", "").await,
        lost as u64
    );
}

/// One sender more than `max_sessions` is turned away and counted.
#[tokio::test]
async fn a_sender_past_max_sessions_is_turned_away_and_counted() {
    let (endpoint, loader) = destination(10_000).await;
    let receiver = start(&endpoint, "    max_sessions: 199", "").await;
    let senders: Vec<UdpTransport> = (0..200).map(|_| sender(receiver.listener)).collect();
    for (n, udp) in senders.iter().enumerate() {
        send(udp, &numbered(n, 1, 0)).await;
    }
    let records = taken(&loader, 200).await;
    assert_eq!(numbers(&records).len(), 199);
    receiver
        .counts("transport_dropped_total", r#"reason="sessions_full""#, 1)
        .await;
    receiver.counts("udp_sessions", "", 199).await;
}

/// Whether a file under `path` holds `text`.
fn holds(path: &std::path::Path, text: &str) -> bool {
    match std::fs::read_dir(path) {
        Ok(entries) => entries.flatten().any(|e| holds(&e.path(), text)),
        Err(_) => std::fs::read_to_string(path).is_ok_and(|s| s.contains(text)),
    }
}

/// What the receiver does not take is counted, whichever filter is set.
#[tokio::test]
async fn an_outsider_junk_and_bad_records_are_counted() {
    const OWN: &str = "    ip_filter: {mode: allowlist, cidrs: [127.0.0.1/32]}";
    const SERVERS: &str = "  ip_filter: {mode: allowlist, cidrs: [127.0.0.1/32]}";
    const DLQ: &str = "    filters_in: [{expression: 'has(poison)', action: dlq}]";
    for (listen, server) in [(OWN, ""), ("", SERVERS)] {
        let (endpoint, loader) = destination(10_000).await;
        let udp = free_udp_addr();
        let section = format!("{listen}\n{DLQ}\n  enabled: true");
        // `server` is spliced in where the `server` section ends.
        let receiver = spawn(&endpoint, udp, &section, server);
        receiver.logged("One-way UDP listener started").await;

        let outsider = Link::open("127.0.0.2", receiver.listener).await;
        send(&sender(outsider.address), &numbered(1, 1, 0)).await;
        receiver
            .counts("transport_dropped_total", r#"reason="ip_filter""#, 1)
            .await;

        let junk = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for datagram in [&b"junk"[..], &[0xAB; 900]] {
            junk.send_to(datagram, receiver.listener).await.unwrap();
        }
        receiver
            .counts("transport_dropped_total", r#"reason="malformed""#, 2)
            .await;

        let good = sender(receiver.listener);
        let records = [
            record("not json"),
            record("[1,2]"),
            record(r#"{"n":2,"_org_id":"someone-else"}"#),
            record(r#"{"n":3,"poison":"filtered"}"#),
        ];
        send(&good, &records).await;
        good.close().await.unwrap();

        let records = taken(&loader, 2).await;
        assert_eq!(numbers(&records), BTreeSet::from([2]), "{listen}{server}");
        assert_eq!(records[0]["_org_id"], "netops");
        assert!(records[0].get("sender").is_none());
        let set_aside = eventually(PATIENCE, || {
            holds(&receiver.dir.path().join("dlq"), r#""poison":"filtered""#)
        })
        .await;
        assert!(set_aside, "no dead letter: {}", receiver.log());
        receiver
            .counts("receiver_validation_failures_total", "", 2)
            .await;
        // A record the filter set aside failed no validation.
        let failed = receiver.counter("receiver_validation_failures_total", "");
        assert_eq!(failed.await, 2);
    }
}

/// Send 60 MiB from `senders` at a destination that takes nothing until they are
/// done, and check every record is delivered or counted and neither limit is
/// passed.
async fn stopped_destination(senders: usize, in_flight_mib: usize, session_mib: usize) {
    const EACH: usize = 500;
    const BATCHES: usize = 120;
    let (endpoint, loader) = destination(2000).await;
    let limits = format!(
        "    max_in_flight_bytes: {}\n    max_session_bytes: {}\n    message_idle_ms: 500",
        in_flight_mib << 20,
        session_mib << 20
    );
    let receiver = start(&endpoint, &limits, "buffer:\n  memory_limit: 4194304").await;
    let before = receiver.memory("VmRSS:");
    let udps: Vec<UdpTransport> = (0..senders).map(|_| sender(receiver.listener)).collect();
    for batch in 0..BATCHES {
        send(&udps[batch % senders], &numbered(batch * EACH, EACH, 1000)).await;
    }
    receiver
        .counts("udp_messages_total", r#"outcome="refused""#, 1)
        .await;
    for udp in &udps {
        udp.close().await.unwrap();
    }

    let records = taken_within(&loader, BATCHES * EACH, PAST_THE_CIRCUIT).await;
    // A batch the full queue took part of is offered again whole.
    let came: BTreeSet<u64> = records.iter().map(|r| r["n"].as_u64().unwrap()).collect();
    let came = came.len();
    let grown = receiver.memory("VmHWM:").saturating_sub(before);
    let lost = receiver.counter("udp_records_lost_total", "").await as usize;
    let seen = format!("{senders} senders: came {came} lost {lost} grown {grown}");
    assert!(lost > 0, "{seen}");
    assert_eq!(came + lost, BATCHES * EACH, "{seen}");
    // Within both limits about 8,500 records and 20 MiB, with either one out of
    // force 30,000 records and 46 MiB or more.
    assert!(came < 15_000, "{seen}");
    assert!(grown < 32 << 20, "{seen}");
    assert!(!receiver.log().contains("panicked"), "{}", receiver.log());
}

/// A destination that stops costs counted records at the sender's end of the
/// link, and the receiver holds no more than either byte limit.
#[tokio::test]
async fn a_stopped_destination_turns_records_away_and_counts_them() {
    // Only one limit is in the way of each: a session's under a large total, and
    // the total over eight sessions that are each within their own.
    tokio::join!(stopped_destination(1, 64, 4), stopped_destination(8, 4, 4));
}

/// A TCP link to `to` that takes a connection at once and carries nothing until
/// the token is cancelled.
async fn gated(to: &str) -> (String, CancellationToken) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let open = CancellationToken::new();
    let (opened, to) = (open.clone(), to.trim_start_matches("http://").to_string());
    tokio::spawn(async move {
        while let Ok((mut inside, _)) = listener.accept().await {
            let (opened, to) = (opened.clone(), to.clone());
            tokio::spawn(async move {
                opened.cancelled().await;
                let mut outside = TcpStream::connect(to).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut inside, &mut outside).await;
            });
        }
    });
    (format!("http://{address}"), open)
}

/// Records whole in the receiver at SIGTERM reach a destination that takes them
/// again. One that never does costs every record, counted in one log line, and
/// the process still ends inside the pod's 45 s of grace.
#[tokio::test]
async fn a_drain_delivers_or_counts_the_records_already_whole() {
    const EACH: usize = 500;
    const BATCHES: usize = 12;
    const ALL: usize = BATCHES * EACH;
    const GRACE: Duration = Duration::from_secs(45);
    const DROPPED: &str = "One-way UDP records dropped";
    for opens in [true, false] {
        let (endpoint, loader) = destination(10_000).await;
        let (link, open) = gated(&endpoint).await;
        let mut receiver = start(&link, "", "").await;
        let udp = sender(receiver.listener);
        for batch in 0..BATCHES {
            send(&udp, &numbered(batch * EACH, EACH, 500)).await;
        }
        udp.close().await.unwrap();
        // A message that needed a repair packet is counted apart.
        let deadline = Instant::now() + PATIENCE;
        loop {
            let mut whole = 0;
            for outcome in [r#"outcome="received""#, r#"outcome="repaired""#] {
                whole += receiver.counter("udp_messages_total", outcome).await;
            }
            if whole == BATCHES as u64 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{whole} whole: {}",
                receiver.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        receiver.terminate();
        let signalled = Instant::now();
        receiver
            .logged("Shutdown signal received, cancelling all tasks")
            .await;

        if opens {
            open.cancel();
            let records = taken(&loader, ALL).await;
            assert_eq!(numbers(&records).len(), ALL, "{}", receiver.log());
        }
        let status = receiver.exited(signalled + GRACE).await;
        let log = receiver.log();
        assert!(status.success(), "{status}: {log}");
        if opens {
            assert!(!log.contains(DROPPED), "{log}");
        } else {
            let counted: Vec<&str> = log.lines().filter(|l| l.contains(DROPPED)).collect();
            assert_eq!(counted.len(), 1, "{log}");
            let records = counted[0]
                .split_whitespace()
                .find_map(|field| field.strip_prefix("records="));
            assert_eq!(records, Some(ALL.to_string().as_str()), "{}", counted[0]);
        }
    }
}

/// Nothing is bound while the section is off, and a taken port fails the
/// listener where it is on.
#[tokio::test]
async fn off_binds_nothing_and_a_taken_port_fails_the_start() {
    let (endpoint, _loader) = destination(16).await;
    for enabled in [false, true] {
        let held = enabled.then(|| std::net::UdpSocket::bind("127.0.0.1:0").unwrap());
        let udp = held
            .as_ref()
            .map_or_else(free_udp_addr, |s| s.local_addr().unwrap());
        let section = if enabled { "  enabled: true" } else { "" };
        let receiver = spawn(&endpoint, udp, section, "");
        let ready = receiver.ingest;
        let url = format!("http://{ready}/readyz");
        receiver.logged("Protocol handler enabled").await;
        if enabled {
            receiver.logged("Protocol handler failed").await;
            let log = receiver.log();
            let failure = log
                .lines()
                .find(|line| line.contains("Protocol handler failed"))
                .unwrap();
            for part in ["one-way-udp", "one-way UDP listener", "in use"] {
                assert!(failure.contains(part), "{failure}");
            }
            let deadline = Instant::now() + PATIENCE;
            let status = loop {
                if let Ok(answer) = reqwest::get(&url).await {
                    break answer.status();
                }
                assert!(Instant::now() < deadline, "{}", receiver.log());
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            assert!(!status.is_success(), "ready with the port taken: {status}");
        } else {
            let deadline = Instant::now() + PATIENCE;
            while !reqwest::get(&url)
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                assert!(Instant::now() < deadline, "{}", receiver.log());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            std::net::UdpSocket::bind(udp).expect("the port is free while the listener is off");
        }
    }
}
