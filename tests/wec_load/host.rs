// Project:   dfe-receiver
// File:      tests/wec_load/host.rs
// Purpose:   One Windows host of the load test
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A host sends its next batch only once the last is answered, and the same
//! batch again after a refusal or a lost connection.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep};
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::Settings;
use crate::rig::{NAME, Site};

const ENUMERATION: &str = "http://schemas.xmlsoap.org/ws/2004/09/enumeration";
const WSMAN_BASE: &str = "http://schemas.dmtf.org/wbem/wsman/1/wsman";
const MANAGER: &str = "/wsman/SubscriptionManager/WEC";
const CONTENT: &str = "application/soap+xml;charset=UTF-16";
/// The listener closes a connection quiet this long.
const IDLE: Duration = Duration::from_secs(10);
/// What a host waits for an answer: its own `OperationTimeout` and a margin.
const ANSWER: Duration = Duration::from_secs(70);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Steady,
    /// Hosts hang up part way through a batch.
    HangUp,
    /// Hosts come back with an old position.
    OldPos,
    BrokerStop,
    /// Every host signs in at once and for every batch, over the connection cap.
    Rush,
    Restart,
}

impl Mode {
    pub const ALL: [Self; 6] = [
        Self::Steady,
        Self::HangUp,
        Self::OldPos,
        Self::BrokerStop,
        Self::Rush,
        Self::Restart,
    ];

    pub fn name(self) -> String {
        format!("{self:?}").to_lowercase()
    }

    pub fn named(name: &str) -> Self {
        let mode = Self::ALL.into_iter().find(|mode| mode.name() == name);
        mode.unwrap_or_else(|| panic!("WEC_LOAD_MODE: '{name}' is no mode"))
    }
}

/// What the hosts of a run met.
#[derive(Default)]
pub struct Counters {
    /// Records answered for the first time.
    pub events: AtomicU64,
    /// Answers other than an acknowledgement, by status.
    pub refused: Mutex<BTreeMap<u16, u64>>,
    pub dropped: AtomicU64,
    pub hung: AtomicU64,
    pub rewound: AtomicU64,
    pub longest_us: AtomicU64,
    /// From [`Load::mark`] to the first batch answered.
    pub back_us: AtomicU64,
}

/// What every host of a run shares: what to do, and what they met.
pub struct Load {
    set: Arc<Settings>,
    mode: Mode,
    address: SocketAddr,
    /// Set once the load stops: when a host gives up on the batch in hand.
    ends: Mutex<Option<Instant>>,
    /// When the broker or the receiver came back.
    marked: Mutex<Option<Instant>>,
    pub met: Counters,
}

fn micros(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_micros()).unwrap_or(u64::MAX)
}

impl Load {
    pub fn new(set: Arc<Settings>, mode: Mode, address: SocketAddr) -> Self {
        Self {
            set,
            mode,
            address,
            ends: Mutex::default(),
            marked: Mutex::default(),
            met: Counters::default(),
        }
    }

    pub fn stop(&self, drain: Duration) {
        *self.ends.lock() = Some(Instant::now() + drain);
    }

    pub fn mark(&self) {
        *self.marked.lock() = Some(Instant::now());
    }

    fn is_over(&self) -> bool {
        self.ends.lock().is_some_and(|ends| Instant::now() >= ends)
    }
}

/// A subscription as this host holds it.
struct Subscription {
    path: String,
    version: String,
    /// The number of the next record to send.
    next: u64,
}

/// What a host was told is stored: every record up to this number, for each
/// subscription.
pub struct Done {
    pub answered: [u64; 2],
    /// It was not left waiting for an answer.
    pub finished: bool,
}

pub struct Host {
    number: u32,
    name: String,
    random: u64,
    tls: Arc<ClientConfig>,
    client: reqwest::Client,
    events: Arc<[String]>,
    subscriptions: Vec<Subscription>,
    answered: [u64; 2],
}

/// The text between `from` and `to`.
fn between<'a>(text: &'a str, from: &str, to: &str) -> Option<&'a str> {
    let (_, rest) = text.split_once(from)?;
    Some(rest.split_once(to)?.0)
}

fn utf16(text: &str) -> Vec<u8> {
    let units = [0xFEFF].into_iter().chain(text.encode_utf16());
    units.flat_map(u16::to_le_bytes).collect()
}

impl Host {
    pub fn new(number: u32, load: &Load, site: &Site) -> Self {
        let name = format!("h{number}.corp.acme.example");
        let tls = site.host_tls(&name);
        let keep = usize::from(load.mode != Mode::Rush);
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured((*tls).clone())
            .resolve(NAME, load.address)
            .no_proxy()
            .timeout(ANSWER)
            .pool_max_idle_per_host(keep)
            .pool_idle_timeout(IDLE.saturating_sub(Duration::from_secs(1)));
        Self {
            number,
            tls,
            client: client.build().unwrap(),
            events: site.events(),
            name,
            random: load.set.seed ^ (u64::from(number) << 32),
            subscriptions: Vec::new(),
            answered: [0; 2],
        }
    }

    /// `splitmix64`, below `bound`.
    fn random(&mut self, bound: u64) -> u64 {
        self.random = self.random.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % bound.max(1)
    }

    fn envelope(&self, path: &str, action: &str, header: &str, body: &str) -> Bytes {
        let envelope = include_str!("../fixtures/wec/load.xml")
            .replace("{path}", path)
            .replace("{host}", &self.name)
            .replace("{action}", action)
            .replace("{header}", header)
            .replace("{body}", body);
        Bytes::from(utf16(&envelope))
    }

    /// Post `body` and read the answer.
    async fn post(&self, load: &Load, path: &str, body: Bytes) -> reqwest::Result<(u16, String)> {
        let started = Instant::now();
        let url = format!("https://{NAME}:{}{path}", load.address.port());
        let request = self.client.post(url).header("content-type", CONTENT);
        let response = request.body(body).send().await?;
        let status = response.status().as_u16();
        let answer = response.bytes().await?;
        load.met
            .longest_us
            .fetch_max(micros(started), Ordering::Relaxed);
        let units = answer.as_chunks::<2>().0.iter();
        let units: Vec<_> = units.map(|&unit| u16::from_le_bytes(unit)).collect();
        Ok((status, String::from_utf16_lossy(&units)))
    }

    /// Send half of `body` on a connection of its own, then hang up.
    async fn hang_up(&self, load: &Load, path: &str, body: &[u8]) -> io::Result<()> {
        let stream = TcpStream::connect(load.address).await?;
        let server = ServerName::try_from(NAME).map_err(io::Error::other)?;
        let connector = TlsConnector::from(Arc::clone(&self.tls));
        let mut stream = connector.connect(server, stream).await?;
        let length = body.len();
        let head = format!(
            "POST {path} HTTP/1.1\r\nhost: {NAME}\r\ncontent-type: {CONTENT}\r\ncontent-length: {length}\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(&body[..length / 2]).await?;
        stream.flush().await
    }

    fn refused(load: &Load, status: u16) {
        *load.met.refused.lock().entry(status).or_default() += 1;
    }

    /// Ask what to send, and go on from the place the receiver names.
    async fn enumerate(&mut self, load: &Load) -> io::Result<()> {
        let body = "<n:Enumerate><w:OptimizeEnumeration/><w:MaxElements>32000</w:MaxElements></n:Enumerate>";
        let action = format!("{ENUMERATION}/Enumerate");
        let body = self.envelope(MANAGER, &action, "", body);
        let answer = self.post(load, MANAGER, body).await;
        let (status, answer) = answer.map_err(io::Error::other)?;
        let unusable = || io::Error::other(format!("{status} to Enumerate: {answer:.300}"));
        if status != 200 {
            Self::refused(load, status);
            return Err(unusable());
        }
        let mut subscriptions = Vec::new();
        for (index, offer) in answer.split("<u:Subscription>").skip(1).take(2).enumerate() {
            let path = between(offer, "<a:Address>https://", "</a:Address>")
                .and_then(|address| Some(&address[address.find('/')?..]));
            let version = between(offer, "<e:Identifier>", "</e:Identifier>");
            let (Some(path), Some(version)) = (path, version) else {
                return Err(unusable());
            };
            let place = between(offer, "RecordId=\"", "\"").and_then(|id| id.parse::<u64>().ok());
            // A place past what was answered stands for records the receiver
            // has, so they're checked with the rest.
            self.answered[index] = self.answered[index].max(place.unwrap_or(0));
            subscriptions.push(Subscription {
                path: path.to_owned(),
                version: version.to_owned(),
                next: place.unwrap_or(0) + 1,
            });
        }
        if subscriptions.is_empty() {
            return Err(unusable());
        }
        self.subscriptions = subscriptions;
        Ok(())
    }

    fn batch(&self, index: usize, count: u64) -> Bytes {
        let subscription = &self.subscriptions[index];
        let (first, host) = (subscription.next, self.number);
        let last = first + count - 1;
        let events: String = (first..=last)
            .map(|number| {
                let kind = usize::try_from(number).unwrap_or(0) % self.events.len();
                let event = self.events[kind]
                    .replace("{id}", &number.to_string())
                    .replace("{host}", &self.name)
                    .replace("{mark}", &format!("LOADREC:{host}:{index}:{number};"));
                ["<w:Event><![CDATA[", &event, "]]></w:Event>"].concat()
            })
            .collect();
        let version = &subscription.version;
        let header = format!(
            r#"<e:Identifier>{version}</e:Identifier><w:Bookmark><BookmarkList><Bookmark Channel="Security" RecordId="{last}" IsCurrent="true"/></BookmarkList></w:Bookmark><w:AckRequested/>"#
        );
        let body = format!("<w:Events>{events}</w:Events>");
        let action = format!("{WSMAN_BASE}/Events");
        self.envelope(&subscription.path, &action, &header, &body)
    }

    /// Send one batch until it's answered. False where the run ended first.
    async fn deliver(&mut self, load: &Load, turn: usize) -> bool {
        let count = 1 + self.random(load.set.events);
        let mut cut = load.mode == Mode::HangUp && self.random(5) == 0;
        // The batch and its first number, built again only after an Enumerate.
        let mut built = None;
        let mut failures = 0_u32;
        while !load.is_over() {
            if self.subscriptions.is_empty() {
                built = None;
                if self.enumerate(load).await.is_err() {
                    load.met.dropped.fetch_add(1, Ordering::Relaxed);
                    self.wait_to_retry(load).await;
                    continue;
                }
            }
            let index = turn % self.subscriptions.len();
            let (first, path, body) = built.take().unwrap_or_else(|| {
                let subscription = &self.subscriptions[index];
                let body = self.batch(index, count);
                (subscription.next, subscription.path.clone(), body)
            });
            if std::mem::take(&mut cut) {
                if self.hang_up(load, &path, &body).await.is_ok() {
                    load.met.hung.fetch_add(1, Ordering::Relaxed);
                }
                built = Some((first, path, body));
                continue;
            }
            match self.post(load, &path, body.clone()).await {
                Ok((200, text)) if text.contains("/wsman/Ack") => {
                    let last = first + count - 1;
                    let new = last.saturating_sub(self.answered[index].max(first - 1));
                    self.answered[index] = self.answered[index].max(last);
                    self.subscriptions[index].next = last + 1;
                    load.met.events.fetch_add(new, Ordering::Relaxed);
                    if let Some(marked) = load.marked.lock().take() {
                        load.met.back_us.store(micros(marked), Ordering::Relaxed);
                    }
                    return true;
                }
                Ok((status, _)) => Self::refused(load, status),
                Err(_) => {
                    load.met.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
            built = Some((first, path, body));
            failures += 1;
            // A host that keeps failing asks again what to send.
            if failures.is_multiple_of(5) {
                self.subscriptions.clear();
            }
            self.wait_to_retry(load).await;
        }
        false
    }

    /// Wait between half and one and a half of the retry pause.
    async fn wait_to_retry(&mut self, load: &Load) {
        let retry = u64::try_from(load.set.retry.as_millis()).unwrap_or(u64::MAX);
        sleep(Duration::from_millis(retry / 2 + self.random(retry))).await;
    }

    /// Send batches until the load stops.
    pub async fn run(mut self, load: Arc<Load>) -> Done {
        let every = u64::try_from(load.set.every.as_millis()).unwrap_or(u64::MAX);
        if load.mode != Mode::Rush {
            sleep(Duration::from_millis(self.random(every))).await;
        }
        let mut finished = true;
        let mut turn = 0;
        while finished && load.ends.lock().is_none() {
            finished = self.deliver(&load, turn).await;
            turn += 1;
            if load.mode == Mode::OldPos && finished && self.random(10) == 0 {
                let index = turn % self.subscriptions.len().max(1);
                let back = 1 + self.random(3 * load.set.events);
                if let Some(subscription) = self.subscriptions.get_mut(index) {
                    subscription.next = subscription.next.saturating_sub(back).max(1);
                    load.met.rewound.fetch_add(1, Ordering::Relaxed);
                }
            }
            // Between three quarters and five quarters of the pause.
            let pause = every * 3 / 4 + self.random(every / 2);
            sleep(Duration::from_millis(pause)).await;
        }
        Done {
            answered: self.answered,
            finished,
        }
    }
}
