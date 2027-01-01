// Project:   dfe-receiver
// File:      tests/integration/relay_outbound.rs
// Purpose:   A site's queue sending to central through a proxy that fails it
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Every record a site stores is at central, over OTLP and as NDJSON, whatever
//! a proxy between them, the site's disk or a kill does.
//!
//! The proxy counts the records central confirms, so a test knows how many
//! arrivals there have to be, repeats included.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::SocketAddr;
use std::ops::Range;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use dfe_receiver::config::{RelayConfig, RelayHttp, RelayOtlp};
use dfe_receiver::relay::block::{RECORDS_HEADER, STORED_HEADER};
use dfe_receiver::relay::outbound::{self, Outbound, StoreError};
use dfe_receiver::relay::site::MAX_RECORD;
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode, Uri, Version, request};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use scalo::framing::FramingConfig;
use scalo::spool::StoreForwardError;
use scalo::transport::http::HttpReceiveAuth;
use scalo::transport::otlp::{OtlpListenConfig, OtlpProtocol, OtlpReceiver, ReceiveToken};
use scalo::transport::{
    AcknowledgementsConfig, DeliveryStatus, HttpTransport, HttpTransportConfig, PayloadFormat,
    Record, RecordMeta, StoredCount, TransportReceiver,
};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::Instant;
use uuid::Uuid;

use crate::common::eventually;

const TOKEN: &str = "token-site-a-0123456789";
const NEXT_TOKEN: &str = "token-site-a-9876543210";
/// Those that share a queue, as each sends under `relay.otlp`.
const PROTOCOLS: [OtlpProtocol; 2] = [OtlpProtocol::Grpc, OtlpProtocol::Http];
const WAYS: [Way; 3] = [
    Way::Otlp(OtlpProtocol::Grpc),
    Way::Otlp(OtlpProtocol::Http),
    Way::Ndjson,
];
/// For the slowest build host.
const PATIENCE: Duration = Duration::from_mins(1);
/// The largest request scalo's receiver takes unless told otherwise.
const LARGE: usize = 16 * 1024 * 1024;
/// Room for a few hundred small records in a request.
const SMALL: usize = 64 * 1024;

/// Set in a site's own process: its folder, the first number to store, the
/// proxy and which of [`PROTOCOLS`].
const SITE_DIR: &str = "RELAY_SITE_DIR";
const SITE_FIRST: &str = "RELAY_SITE_FIRST";
const SITE_PROXY: &str = "RELAY_SITE_PROXY";
const SITE_PROTOCOL: &str = "RELAY_SITE_PROTOCOL";
/// Set to the folder in the process that has mounts of its own.
const MOUNTED: &str = "RELAY_MOUNTED";

/// How a site sends.
#[derive(Clone, Copy)]
pub(crate) enum Way {
    Otlp(OtlpProtocol),
    Ndjson,
}

impl Way {
    fn name(self) -> &'static str {
        match self {
            Self::Otlp(protocol) => protocol.as_str(),
            Self::Ndjson => "NDJSON",
        }
    }

    /// `relay`, sending to `endpoint` with the token in `token_file`.
    pub(crate) fn of(
        self,
        relay: RelayConfig,
        endpoint: SocketAddr,
        token_file: PathBuf,
    ) -> RelayConfig {
        let endpoint = format!("http://{endpoint}");
        match self {
            Self::Otlp(protocol) => RelayConfig {
                otlp: Some(RelayOtlp {
                    endpoint,
                    protocol,
                    token_file,
                    allow_insecure_transport: true,
                    ..RelayOtlp::default()
                }),
                ..relay
            },
            Self::Ndjson => RelayConfig {
                http: Some(RelayHttp {
                    endpoint,
                    token_file,
                    allow_insecure_transport: true,
                    ..RelayHttp::default()
                }),
                ..relay
            },
        }
    }
}

/// Record `n`, with `padding` more bytes in it.
fn record(n: usize, padding: usize) -> Record {
    record_with(n, &"x".repeat(padding))
}

/// Record `n`, with `padding` more bytes that zstd can only halve.
pub(crate) fn noise(n: usize, padding: usize) -> Record {
    let mut word = n as u64 + 1;
    let mut text = String::with_capacity(padding + 16);
    while text.len() < padding {
        word ^= word << 13;
        word ^= word >> 7;
        word ^= word << 17;
        write!(text, "{word:016x}").expect("text");
    }
    record_with(n, &text)
}

fn record_with(n: usize, padding: &str) -> Record {
    Record {
        payload: Bytes::from(format!(r#"{{"n":{n},"padding":"{padding}"}}"#)),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

fn records(numbers: Range<usize>) -> Vec<Record> {
    numbers.map(|n| record(n, 250)).collect()
}

pub(crate) fn number(payload: &[u8]) -> usize {
    let record: serde_json::Value = serde_json::from_slice(payload).expect("a whole record");
    record["n"]
        .as_u64()
        .and_then(|n| n.try_into().ok())
        .expect("its number")
}

/// A receiver that takes the site's token and confirms each request it holds
/// the records of.
struct Central {
    address: SocketAddr,
    arrived: Arc<Mutex<Vec<usize>>>,
}

impl Central {
    /// `counts` is whether its answers say how many records it stored.
    async fn start(way: Way, counts: bool, max_body_bytes: usize) -> Self {
        let arrived = Arc::default();
        Self::start_with(way, TOKEN, counts, max_body_bytes, arrived).await
    }

    async fn start_with(
        way: Way,
        token: &str,
        counts: bool,
        max_body_bytes: usize,
        arrived: Arc<Mutex<Vec<usize>>>,
    ) -> Self {
        const ANY_PORT: &str = "127.0.0.1:0";
        let stored_count = counts.then(|| StoredCount::new(RECORDS_HEADER, STORED_HEADER));
        let address = match way {
            Way::Otlp(_) => {
                let config = OtlpListenConfig {
                    address: ANY_PORT.into(),
                    tokens: vec![ReceiveToken {
                        id: "site-a".into(),
                        value: Some(token.into()),
                        path: None,
                    }],
                    stored_count,
                    max_body_bytes,
                    ..OtlpListenConfig::default()
                };
                let receiver = OtlpReceiver::builder(&config).armed(true).start().await;
                let receiver = receiver.expect("central starts");
                let address = receiver.local_addr();
                tokio::spawn(take(receiver, Arc::clone(&arrived)));
                address
            }
            Way::Ndjson => {
                let mut config = HttpTransportConfig::receiver(ANY_PORT);
                config.framing = FramingConfig::default();
                config.recv_auth = HttpReceiveAuth::Bearer {
                    tokens: vec![token.into()],
                };
                config.stored_count = stored_count;
                config.max_body_bytes = max_body_bytes;
                let receiver = HttpTransport::builder(&config)
                    .acknowledgements(AcknowledgementsConfig::new(true))
                    .armed(true)
                    .start()
                    .await
                    .expect("central starts");
                let address = receiver.local_addr().expect("its address");
                tokio::spawn(take(receiver, Arc::clone(&arrived)));
                address
            }
        };
        Self { address, arrived }
    }

    fn arrivals(&self) -> usize {
        self.arrived.lock().len()
    }

    fn distinct(&self) -> BTreeSet<usize> {
        self.arrived.lock().iter().copied().collect()
    }
}

/// Confirm each request `receiver` takes, once its records are in `arrived`.
async fn take<R: TransportReceiver>(receiver: R, arrived: Arc<Mutex<Vec<usize>>>) {
    while let Ok(batch) = receiver.recv(10_000).await {
        let numbers = batch.records.iter().map(|record| number(&record.payload));
        arrived.lock().extend(numbers);
        let released = receiver.release(&batch.commit_tokens, DeliveryStatus::Delivered);
        released.await.expect("central answers");
    }
}

/// What the proxy does with a request.
#[derive(Clone, Copy)]
pub(crate) enum Turn {
    /// Passes it to central, and the answer back.
    Pass,
    /// Passes it to central, then cuts the link with the answer still to go.
    Cut,
    /// Passes it to another receiver, and adds one too many to the answer as the
    /// count when `miscounts`.
    Astray { to: SocketAddr, miscounts: bool },
}

type Answer = Response<UnsyncBoxBody<Bytes, hyper::Error>>;

fn answer(status: StatusCode) -> Answer {
    let body = Full::default().map_err(|never: Infallible| match never {});
    let mut answer = Response::new(body.boxed_unsync());
    *answer.status_mut() = status;
    answer
}

/// Whether a request is a site's metrics, which it sends beside its blocks.
fn is_report(request: &request::Parts) -> bool {
    let path = request.uri.path();
    path == "/v1/metrics" || path.ends_with(".MetricsService/Export")
}

/// The records a request says it holds.
fn claimed(headers: &HeaderMap) -> usize {
    let records = headers.get(RECORDS_HEADER).expect("a count");
    records
        .to_str()
        .ok()
        .and_then(|n| n.parse().ok())
        .expect("a number")
}

/// A proxy between a site and central, for HTTP/1 and gRPC's HTTP/2.
pub(crate) struct Proxy {
    pub(crate) address: SocketAddr,
    central: Mutex<SocketAddr>,
    /// What to do with each block, by how many came before it.
    turn: Box<dyn Fn(usize) -> Turn + Send + Sync>,
    asked: AtomicUsize,
    /// Records in the requests central confirmed.
    confirmed: AtomicUsize,
    /// Records in the requests that went astray and were taken there.
    astray: AtomicUsize,
    /// The records in the request whose answer a cut lost.
    lost: AtomicUsize,
    is_up: watch::Sender<bool>,
    http1: Client<HttpConnector, Full<Bytes>>,
    http2: Client<HttpConnector, Full<Bytes>>,
}

impl Proxy {
    pub(crate) async fn start(
        central: SocketAddr,
        turn: impl Fn(usize) -> Turn + Send + Sync + 'static,
    ) -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let proxy = Arc::new(Self {
            address: listener.local_addr().expect("its address"),
            central: Mutex::new(central),
            turn: Box::new(turn),
            asked: AtomicUsize::new(0),
            confirmed: AtomicUsize::new(0),
            astray: AtomicUsize::new(0),
            lost: AtomicUsize::new(0),
            is_up: watch::Sender::new(true),
            http1: Client::builder(TokioExecutor::new()).build_http(),
            http2: Client::builder(TokioExecutor::new())
                .http2_only(true)
                .build_http(),
        });
        let accepting = Arc::clone(&proxy);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let proxy = Arc::clone(&accepting);
                let mut link = proxy.is_up.subscribe();
                if !*link.borrow_and_update() {
                    continue;
                }
                tokio::spawn(async move {
                    let service = service_fn(move |request| Arc::clone(&proxy).serve(request));
                    let server = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                    tokio::select! {
                        _ = server.serve_connection(TokioIo::new(stream), service) => {}
                        _ = link.wait_for(|is_up| !is_up) => {}
                    }
                });
            }
        });
        proxy
    }

    async fn serve(self: Arc<Self>, request: Request<Incoming>) -> Result<Answer, Infallible> {
        let (head, body) = request.into_parts();
        let Ok(body) = body.collect().await else {
            return Ok(answer(StatusCode::BAD_REQUEST));
        };
        let turn = if is_report(&head) {
            Turn::Pass
        } else {
            (self.turn)(self.asked.fetch_add(1, Ordering::SeqCst))
        };
        // A task of its own, so a cut link doesn't stop a request part way to central.
        let passed = tokio::spawn(self.pass_on(turn, head, body.to_bytes())).await;
        Ok(passed.expect("the proxy passed it on"))
    }

    async fn pass_on(self: Arc<Self>, turn: Turn, head: request::Parts, body: Bytes) -> Answer {
        let (to, taken) = match turn {
            Turn::Pass | Turn::Cut => (*self.central.lock(), &self.confirmed),
            Turn::Astray { to, .. } => (to, &self.astray),
        };
        let records = if is_report(&head) {
            0
        } else {
            claimed(&head.headers)
        };
        let client = if head.version == Version::HTTP_2 {
            &self.http2
        } else {
            &self.http1
        };
        let mut request = Request::new(Full::new(body));
        *request.method_mut() = head.method;
        *request.uri_mut() =
            Uri::try_from(format!("http://{to}{}", head.uri.path())).expect("a URI");
        *request.headers_mut() = head.headers;
        request.headers_mut().remove(http::header::HOST);
        let Ok(answered) = client.request(request).await else {
            return answer(StatusCode::BAD_GATEWAY);
        };
        // A gRPC refusal is a 200 with its status beside it.
        let refusal = answered.headers().get("grpc-status");
        if answered.status() == StatusCode::OK && refusal.is_none_or(|status| status == "0") {
            taken.fetch_add(records, Ordering::SeqCst);
        }
        let mut answered = answered.map(BodyExt::boxed_unsync);
        match turn {
            Turn::Pass
            | Turn::Astray {
                miscounts: false, ..
            } => {}
            Turn::Cut => {
                self.lost.store(records, Ordering::SeqCst);
                self.cut();
                // An answer returned here can leave before the connection is dropped.
                std::future::pending::<()>().await;
            }
            Turn::Astray {
                miscounts: true, ..
            } => {
                let count = HeaderValue::from(records + 1);
                answered.headers_mut().insert(STORED_HEADER, count);
            }
        }
        answered
    }

    /// Wait until a [`Turn::Cut`] has taken the link down.
    pub(crate) async fn expect_cut(&self) {
        let mut link = self.is_up.subscribe();
        let cut = tokio::time::timeout(PATIENCE, link.wait_for(|is_up| !is_up)).await;
        assert!(cut.is_ok(), "the link was never cut");
    }

    fn cut(&self) {
        self.is_up.send_replace(false);
    }

    fn mend(&self) {
        self.is_up.send_replace(true);
    }

    pub(crate) fn confirmed(&self) -> usize {
        self.confirmed.load(Ordering::SeqCst)
    }

    /// Wait for `count` more requests.
    pub(crate) async fn expect_requests(&self, count: usize, name: &str) {
        let enough = self.asked.load(Ordering::SeqCst) + count;
        let is_done = || self.asked.load(Ordering::SeqCst) >= enough;
        assert!(eventually(PATIENCE, is_done).await, "{name}: no request");
    }
}

/// The queue under `dir` of a site that sends to `proxy`.
async fn site(dir: &Path, proxy: &Proxy, way: Way) -> Outbound {
    open_site(dir, proxy.address, way, 0).await
}

async fn open_site(dir: &Path, proxy: SocketAddr, way: Way, max_disk_bytes: u64) -> Outbound {
    let relay = RelayConfig {
        path: dir.join("relay"),
        max_disk_bytes,
        ..RelayConfig::default()
    };
    let relay = way.of(relay, proxy, write_site_token(dir, TOKEN));
    outbound::open(&relay).await.expect("the queue opens")
}

fn write_site_token(dir: &Path, token: &str) -> PathBuf {
    let file = dir.join("token");
    std::fs::write(&file, format!("site-a:{token}\n")).expect("the token file");
    file
}

async fn close(site: &Outbound) {
    let closed = site.close(Instant::now() + PATIENCE).await;
    closed.expect("the queue closes");
}

/// The entries the queue under `dir` set aside.
fn entries_aside(dir: &Path) -> Vec<Vec<u8>> {
    let mut entries = Vec::new();
    for folder in std::fs::read_dir(dir.join("relay/queue")).expect("the queue") {
        let folder = folder.expect("an entry");
        if !folder.file_name().to_string_lossy().starts_with("corrupt-") {
            continue;
        }
        for file in std::fs::read_dir(folder.path()).expect("what is kept") {
            let file = file.expect("a file").path();
            if file.extension().is_some_and(|kind| kind == "entry") {
                entries.push(std::fs::read(file).expect("its bytes"));
            }
        }
    }
    entries
}

/// The numbers of the records the queue under `dir` gave up on.
fn set_aside(dir: &Path) -> Vec<usize> {
    let mut numbers = Vec::new();
    for entry in entries_aside(dir) {
        let mut rest = entry.as_slice();
        // Each record is a 4-byte length and its frame.
        while let Some((length, after)) = rest.split_first_chunk::<4>() {
            let (frame, after) = after.split_at(u32::from_le_bytes(*length) as usize);
            let record = Record::decode(frame).expect("a record");
            numbers.push(number(&record.payload));
            rest = after;
        }
    }
    numbers
}

/// The one file the queue under `dir` has its entries in.
fn segment(dir: &Path) -> PathBuf {
    let files = std::fs::read_dir(dir.join("relay/queue")).expect("the queue");
    let mut files: Vec<PathBuf> = files
        .map(|file| file.expect("a file").path())
        .filter(|file| file.extension().is_some_and(|kind| kind == "q"))
        .collect();
    let file = files.pop().expect("a segment");
    assert!(files.is_empty(), "{files:?} beside {file:?}");
    file
}

/// Wait for central to have `expected` and no other record, each as often as the
/// proxy saw it confirmed.
async fn expect_all(central: &Central, proxy: &Proxy, expected: &BTreeSet<usize>, name: &str) {
    let is_done = || {
        central.arrivals() == proxy.confirmed()
            && central.arrivals() >= expected.len()
            && central.distinct() == *expected
    };
    let done = eventually(PATIENCE, is_done).await;
    let (arrivals, distinct) = (central.arrivals(), central.distinct());
    assert!(
        done,
        "{name}: {arrivals} arrived and {} were confirmed. Of {} records, {} are missing and {} \
         weren't stored",
        proxy.confirmed(),
        expected.len(),
        expected.difference(&distinct).count(),
        distinct.difference(expected).count(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_record_arrives_when_the_link_is_cut_part_way() {
    const RECORDS: usize = 100_000;
    /// Over the 4 MiB a block holds, so each call is stored in two.
    const EACH: usize = 20_000;
    for way in WAYS {
        let name = way.name();
        let dir = tempfile::tempdir().expect("a folder");
        let central = Central::start(way, true, LARGE).await;
        let proxy = Proxy::start(central.address, |before| match before {
            2 => Turn::Cut,
            _ => Turn::Pass,
        })
        .await;
        let queue = site(dir.path(), &proxy, way).await;

        let calls: Vec<_> = (0..RECORDS)
            .step_by(EACH)
            .map(|first| records(first..first + EACH))
            .collect();
        let (before, after) = calls.split_at(3);
        for call in before {
            queue.store(call).await.expect("stored");
        }
        let mut link = proxy.is_up.subscribe();
        // The flag stays locked for as long as the answer is kept.
        let is_cut = tokio::time::timeout(PATIENCE, link.wait_for(|is_up| !is_up))
            .await
            .is_ok();
        assert!(is_cut, "{name}: the link was never cut");
        for call in after {
            queue.store(call).await.expect("stored with the link down");
        }
        assert!(queue.takes_records(), "{name}: only the link is down");
        let arrived = central.distinct().len();
        assert!(arrived > 0 && arrived < RECORDS, "{name}: {arrived}");

        let seen = central.arrived.lock().clone();
        let lost = proxy.lost.load(Ordering::SeqCst);
        let unanswered = &seen[seen.len() - lost..];

        // What is left has to come from the disk alone.
        close(&queue).await;
        let queue = site(dir.path(), &proxy, way).await;
        proxy.mend();
        expect_all(&central, &proxy, &(0..RECORDS).collect(), name).await;
        close(&queue).await;
        let arrived = central.arrived.lock().clone();
        assert!(
            arrived[seen.len()..].starts_with(unanswered),
            "{name}: the block whose answer was lost isn't the first sent again"
        );
        let mut firsts = BTreeSet::new();
        let order: Vec<usize> = arrived.into_iter().filter(|n| firsts.insert(*n)).collect();
        assert!(order.is_sorted(), "{name}: not oldest first");
        assert_eq!(set_aside(dir.path()), [0; 0], "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_without_the_right_count_keeps_the_records() {
    const RECORDS: usize = 1_000;
    for way in WAYS {
        let name = way.name();
        let dir = tempfile::tempdir().expect("a folder");
        let central = Central::start(way, true, LARGE).await;
        let other = Central::start(way, false, LARGE).await;
        let to = other.address;
        let proxy = Proxy::start(central.address, move |before| match before {
            0 => Turn::Astray {
                to,
                miscounts: false,
            },
            1 => Turn::Astray {
                to,
                miscounts: true,
            },
            _ => Turn::Pass,
        })
        .await;
        let queue = site(dir.path(), &proxy, way).await;

        queue.store(&records(0..RECORDS)).await.expect("stored");
        expect_all(&central, &proxy, &(0..RECORDS).collect(), name).await;
        close(&queue).await;
        let astray = proxy.astray.load(Ordering::SeqCst);
        assert!(astray > 0, "{name}: no request went astray");
        assert_eq!(other.arrivals(), astray, "{name}: answered 200 for each");
        assert_eq!(set_aside(dir.path()), [0; 0], "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_as_too_large_gives_up_on_one_record_at_most() {
    const RECORDS: usize = 2_000;
    /// Over what central takes here, and under what a site stores.
    const LONG: usize = 700;
    for way in WAYS {
        for (case, long) in [("a block", None), ("one record", Some(LONG))] {
            let name = format!("{} {case}", way.name());
            let dir = tempfile::tempdir().expect("a folder");
            let central = Central::start(way, true, SMALL).await;
            let proxy = Proxy::start(central.address, |_| Turn::Pass).await;
            let queue = site(dir.path(), &proxy, way).await;

            // Refused whole, so none of these is ever at central.
            let mut over = records(RECORDS..RECORDS + 4);
            over[1] = record(RECORDS + 1, MAX_RECORD);
            over[3] = record(RECORDS + 3, MAX_RECORD);
            let refused = queue.store(&over).await;
            assert!(
                matches!(&refused, Err(StoreError::TooLarge(indexes)) if *indexes == [1, 3]),
                "{name}: {refused:?}"
            );

            let mut stored = records(0..RECORDS);
            let mut expected: BTreeSet<usize> = (0..RECORDS).collect();
            if let Some(long) = long {
                stored[long] = record(long, SMALL);
                expected.remove(&long);
            }
            queue.store(&stored).await.expect("stored");
            expect_all(&central, &proxy, &expected, &name).await;
            let gave_up = eventually(PATIENCE, || {
                set_aside(dir.path()).len() == usize::from(long.is_some())
            });
            assert!(gave_up.await, "{name}: {:?}", set_aside(dir.path()));
            close(&queue).await;
            assert_eq!(set_aside(dir.path()), Vec::from_iter(long), "{name}");
        }
    }
}

/// In a site's own process, stores what `call` makes of each range of numbers and
/// prints the numbers once `store` has returned, until it is killed. False in
/// the test's own.
pub(crate) async fn ran_as_site<O: Future<Output = Outbound>>(
    open: impl FnOnce(PathBuf) -> O,
    call: impl Fn(Range<usize>) -> Vec<Record>,
) -> bool {
    /// Records in one call.
    const EACH: usize = 20;
    let Ok(dir) = std::env::var(SITE_DIR) else {
        return false;
    };
    let queue = open(dir.into()).await;
    for first in (number_in(SITE_FIRST)..).step_by(EACH) {
        let numbers = first..first + EACH;
        queue.store(&call(numbers.clone())).await.expect("stored");
        let mut out = std::io::stdout().lock();
        for n in numbers {
            writeln!(out, "stored {n}").expect("report it");
        }
        out.flush().expect("flush the report");
    }
    true
}

/// The number in the environment variable `name`.
fn number_in(name: &str) -> usize {
    let value = std::env::var(name).expect(name);
    value.parse().expect(name)
}

/// A child process, killed and reaped when dropped.
struct Running(std::process::Child);

impl Drop for Running {
    fn drop(&mut self) {
        // Both fail where the child is already reaped.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Runs `test`, which calls [`ran_as_site`], as a site's own process that stores
/// from `first` on. Kills it once `moment` returns, and returns the numbers it
/// printed.
pub(crate) fn run_and_kill(
    test: &str,
    dir: &Path,
    first: usize,
    environment: &[(&str, String)],
    moment: impl FnOnce(),
) -> Vec<usize> {
    let mut site = Command::new(std::env::current_exe().expect("the test binary"));
    site.args(["--exact", test, "--nocapture"])
        .env(SITE_DIR, dir)
        .env(SITE_FIRST, first.to_string())
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .stdout(Stdio::piped());
    let mut site = Running(site.spawn().expect("the site starts"));
    let mut out = BufReader::new(site.0.stdout.take().expect("its output"));
    let reading = std::thread::spawn(move || {
        let mut numbers = Vec::new();
        let mut line = String::new();
        while out.read_line(&mut line).expect("a line") > 0 {
            // The harness prints lines too, and the kill can cut one short.
            let stored = line
                .strip_suffix('\n')
                .and_then(|line| line.split_once("stored "));
            if let Some(n) = stored.and_then(|(_, n)| n.parse().ok()) {
                numbers.push(n);
            }
            line.clear();
        }
        numbers
    });
    moment();
    let is_running = site.0.try_wait().expect("its state").is_none();
    site.0.kill().expect("SIGKILL");
    site.0.wait().expect("its end");
    assert!(is_running, "the site ended by itself");
    reading.join().expect("its output")
}

/// The folder in a process [`run_mounted`] started, `None` in the test's own.
pub(crate) fn mounted() -> Option<PathBuf> {
    std::env::var_os(MOUNTED).map(PathBuf::from)
}

/// Runs `test` again in a mount namespace of its own, once the shell command
/// `mount` has run there with `dir` as `$0`.
///
/// The namespace comes from `unshare -rm`, or from `sudo -n` where a plain user
/// can't have one. With neither it panics if `CI` is set and is skipped if not.
pub(crate) async fn run_mounted(test: &str, mount: &str, dir: &Path) {
    let owner = std::fs::metadata(dir).expect("the folder");
    let as_user = format!(r#"{mount} && exec "$@""#);
    // Root hands back what it made, so the test can remove its folder.
    let as_root = format!(
        r#"{mount} && {{ "$@"; ended=$?; chown -R {}:{} "$0"; exit $ended; }}"#,
        owner.uid(),
        owner.gid()
    );
    let ways: [(&[&str], &str); 2] = [
        (&["unshare", "-rm"], &as_user),
        (&["sudo", "-n", "unshare", "-m"], &as_root),
    ];
    let namespace = |enter: &[&str], script: &str, command: &[&str]| {
        let mut run = tokio::process::Command::new(enter[0]);
        // Named to `env`, as sudo passes few variables on.
        run.args(&enter[1..]).arg("env");
        run.arg(format!("{MOUNTED}={}", dir.display()));
        if let Ok(libraries) = std::env::var("LD_LIBRARY_PATH") {
            run.arg(format!("LD_LIBRARY_PATH={libraries}"));
        }
        run.args(["sh", "-c", script]).arg(dir).args(command);
        run
    };
    let binary = std::env::current_exe().expect("the test binary");
    let binary = binary.to_str().expect("a UTF-8 path");
    let mut refused = Vec::new();
    for (enter, script) in ways {
        let why = match namespace(enter, script, &["true"]).output().await {
            Ok(ended) if ended.status.success() => {
                let again = [binary, "--exact", test, "--nocapture"];
                let ended = namespace(enter, script, &again).status().await;
                assert!(ended.expect("it ran").success(), "{test} on its own mounts");
                return;
            }
            Ok(ended) => String::from_utf8_lossy(&ended.stderr).trim().to_owned(),
            Err(e) => e.to_string(),
        };
        refused.push(format!("{}: {why}", enter.join(" ")));
    }
    let why = refused.join(", ");
    let what = format!("{test} needs a mount namespace, and this host gives none: {why}");
    assert!(std::env::var_os("CI").is_none(), "{what}");
    eprintln!("skipped: {what}");
}

/// A killed process leaves the page cache, so this shows each record was written
/// before its answer and not that it was synced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_killed_site_answered_for_arrives() {
    const KILLS: usize = 20;
    const LATEST_MS: u128 = 1_500;
    const TEST: &str = "relay_outbound::what_a_killed_site_answered_for_arrives";
    let open = async |dir: PathBuf| {
        let proxy = std::env::var(SITE_PROXY).expect("the proxy");
        let proxy: SocketAddr = proxy.parse().expect("its address");
        open_site(
            &dir,
            proxy,
            Way::Otlp(PROTOCOLS[number_in(SITE_PROTOCOL)]),
            0,
        )
        .await
    };
    if ran_as_site(open, records).await {
        return;
    }
    let dir = tempfile::tempdir().expect("a folder");
    let central = Central::start(Way::Otlp(OtlpProtocol::Grpc), true, LARGE).await;
    let proxy = Proxy::start(central.address, |_| Turn::Pass).await;
    let mut printed = BTreeSet::new();
    let mut moments = Vec::new();
    for kill in 0..KILLS {
        // Away for one run in three, so a later run has a backlog to send.
        if kill % 3 == 1 {
            proxy.cut();
        } else {
            proxy.mend();
        }
        let moment = u64::try_from(Uuid::new_v4().as_u128() % LATEST_MS).expect("under it");
        moments.push(moment);
        let folder = dir.path().to_path_buf();
        let environment = [
            (SITE_PROXY, proxy.address.to_string()),
            (SITE_PROTOCOL, (kill % PROTOCOLS.len()).to_string()),
        ];
        let first = kill * 1_000_000;
        let run = move || {
            let sleep = || std::thread::sleep(Duration::from_millis(moment));
            run_and_kill(TEST, &folder, first, &environment, sleep)
        };
        let numbers = tokio::task::spawn_blocking(run).await;
        printed.extend(numbers.expect("the site ran"));
    }
    assert!(
        !printed.is_empty(),
        "no kill came after a store: {moments:?}"
    );

    proxy.mend();
    let queue = site(dir.path(), &proxy, Way::Otlp(OtlpProtocol::Grpc)).await;
    let is_done = || printed.is_subset(&central.distinct());
    let done = eventually(PATIENCE, is_done).await;
    close(&queue).await;
    let distinct = central.distinct();
    let missing = printed.difference(&distinct).count();
    let repeats = central.arrivals() - distinct.len();
    eprintln!("{} printed, {repeats} came again", printed.len());
    assert!(
        done,
        "{missing} of {} are missing after kills at {moments:?} ms",
        printed.len()
    );
    assert_eq!(set_aside(dir.path()), [0; 0], "kills at {moments:?} ms");
}

/// Fills the disk with central away, then has central take what it holds.
async fn fill_and_drain(dir: &Path, max_disk_bytes: u64, name: &str) {
    /// Records in one call, which is one block.
    const EACH: usize = 4;
    const BYTES: usize = 768 * 1024;
    /// Longer than the queue takes to check the disk again.
    const CHECKED: Duration = Duration::from_millis(2_500);
    let central = Central::start(Way::Otlp(OtlpProtocol::Grpc), true, LARGE).await;
    let proxy = Proxy::start(central.address, |_| Turn::Pass).await;
    proxy.cut();
    let queue = open_site(
        dir,
        proxy.address,
        Way::Otlp(OtlpProtocol::Grpc),
        max_disk_bytes,
    )
    .await;

    let mut stored = 0;
    let (call, error) = loop {
        let call: Vec<Record> = (stored..stored + EACH).map(|n| noise(n, BYTES)).collect();
        match queue.store(&call).await {
            Ok(()) => stored += EACH,
            Err(error) => break (call, error),
        }
        assert!(stored < 100, "{name}: it never filled");
    };
    assert!(
        matches!(&error, StoreError::Queue(StoreForwardError::Disk(_))),
        "{name}: {error:?}"
    );
    assert!(stored > 0, "{name}: nothing fitted");
    let took = eventually(CHECKED, || queue.takes_records()).await;
    assert!(!took, "{name}: it takes records with {stored} waiting");

    proxy.mend();
    let takes = eventually(PATIENCE, || queue.takes_records()).await;
    assert!(takes, "{name}: central has {}", central.arrivals());
    queue.store(&call).await.expect("stored once there is room");
    expect_all(&central, &proxy, &(0..stored + EACH).collect(), name).await;
    close(&queue).await;
    assert_eq!(set_aside(dir), [0; 0], "{name}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_disk_keeps_what_it_has_and_takes_records_again() {
    const TEST: &str = "relay_outbound::a_full_disk_keeps_what_it_has_and_takes_records_again";
    /// The least the queue takes: two full blocks.
    const LEAST: u64 = 8 * 1024 * 1024;
    const MOUNT: &str = r#"mount -t tmpfs -o size=16m tmpfs "$0""#;
    if let Some(dir) = mounted() {
        return fill_and_drain(&dir, 0, "a full file system").await;
    }
    let dir = tempfile::tempdir().expect("a folder");
    fill_and_drain(dir.path(), LEAST, "max_disk_bytes").await;

    let dir = tempfile::tempdir().expect("a folder");
    run_mounted(TEST, MOUNT, dir.path()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_entry_is_set_aside_and_the_rest_arrive() {
    const EACH: usize = 100;
    /// More than the queue writes ahead of an entry's own bytes.
    const FRAME: usize = 32;
    let call = |range: Range<usize>| -> Vec<Record> { range.map(|n| noise(n, 250)).collect() };
    let dir = tempfile::tempdir().expect("a folder");
    let central = Central::start(Way::Otlp(OtlpProtocol::Grpc), true, LARGE).await;
    let proxy = Proxy::start(central.address, |_| Turn::Pass).await;
    proxy.cut();
    let queue = site(dir.path(), &proxy, Way::Otlp(OtlpProtocol::Grpc)).await;
    let mut ends = Vec::new();
    for first in [0, EACH, 2 * EACH] {
        let stored = queue.store(&call(first..first + EACH)).await;
        stored.expect("stored with central away");
        let held = std::fs::read(segment(dir.path())).expect("the segment");
        ends.push(held.len());
    }
    close(&queue).await;

    let file = segment(dir.path());
    let mut held = std::fs::read(&file).expect("the segment");
    let middle = ends[0]..ends[1];
    let at = middle.start + middle.len() / 2;
    for byte in &mut held[at..at + 8] {
        *byte ^= 0xff;
    }
    std::fs::write(&file, &held).expect("the damage");

    proxy.mend();
    let queue = site(dir.path(), &proxy, Way::Otlp(OtlpProtocol::Grpc)).await;
    let mut expected: BTreeSet<usize> = (0..EACH).chain(2 * EACH..3 * EACH).collect();
    expect_all(&central, &proxy, &expected, "beside the damage").await;
    let aside = entries_aside(dir.path());
    assert_eq!(aside.len(), 1, "only the damaged entry is set aside");
    assert!(
        aside[0].len() + FRAME >= middle.len() && held[middle.clone()].ends_with(&aside[0]),
        "{} bytes kept of an entry of {}",
        aside[0].len(),
        middle.len()
    );

    let after = 3 * EACH..4 * EACH;
    let stored = queue.store(&call(after.clone())).await;
    stored.expect("stored after the damage");
    expected.extend(after);
    expect_all(&central, &proxy, &expected, "after the damage").await;
    close(&queue).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_waits_for_the_next_token_and_arrives_without_a_restart() {
    const BEFORE: usize = 100;
    const RECORDS: usize = 1_100;
    for way in WAYS {
        let name = way.name();
        let dir = tempfile::tempdir().expect("a folder");
        let central = Central::start(way, true, LARGE).await;
        let proxy = Proxy::start(central.address, |_| Turn::Pass).await;
        let queue = site(dir.path(), &proxy, way).await;
        let before: BTreeSet<usize> = (0..BEFORE).collect();
        queue.store(&records(0..BEFORE)).await.expect("stored");
        expect_all(&central, &proxy, &before, name).await;

        proxy.cut();
        // Central comes back, with the site's next token.
        let arrived = Arc::clone(&central.arrived);
        let central = Central::start_with(way, NEXT_TOKEN, true, LARGE, arrived).await;
        *proxy.central.lock() = central.address;
        let backlog = queue.store(&records(BEFORE..RECORDS)).await;
        backlog.expect("stored with the link down");
        proxy.mend();
        proxy.expect_requests(2, name).await;
        assert_eq!(central.distinct(), before, "{name}: with the old token");

        std::fs::write(dir.path().join("token"), "").expect("an empty token file");
        proxy.expect_requests(2, name).await;
        assert_eq!(central.distinct(), before, "{name}: with an empty file");
        assert!(queue.takes_records(), "{name}: only the token is wrong");

        write_site_token(dir.path(), NEXT_TOKEN);
        expect_all(&central, &proxy, &(0..RECORDS).collect(), name).await;
        close(&queue).await;
        assert_eq!(set_aside(dir.path()), [0; 0], "{name}");
    }
}
