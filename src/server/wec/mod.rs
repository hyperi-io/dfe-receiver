// Project:   dfe-receiver
// File:      src/server/wec/mod.rs
// Purpose:   Take Windows Event Forwarding from Windows hosts over HTTPS
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Windows event collection.
//!
//! Each address of `wec.listeners` is a port of its own, on HTTP/1.1 inside TLS
//! alone. `post` answers what comes in on one.

pub mod bookmark;
pub mod envelope;
pub mod identity;
pub mod kerberos;
pub mod position;
mod post;
pub mod queries;
pub mod reply;
pub mod subscription;
#[cfg(test)]
mod tests;
mod watch;

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use aws_lc_rs::digest::{Context, SHA256};
use axum::{Extension, Router};
use jiff::{SignedDuration, Timestamp};
use parking_lot::Mutex;
use scalo::backoff::Backoff;
use scalo::logger::log_debounced;
use scalo::tls::{KeyShare, ProfileSettings, ServerTls, ServerTlsOptions};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::sign::CertifiedKey;
use tokio_rustls::rustls::{ProtocolVersion, ServerConnection, SignatureAlgorithm};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{error, info};

use self::bookmark::file::Files;
use self::bookmark::kafka::Topic;
use self::envelope::Bookmark;
use self::identity::{Hash, Rows, SignIn, dns_names, server_hash, usable_cas};
use self::kerberos::{Connection, Replays};
use self::reply::{DeliverySignIn, Fault, Offer};
use self::subscription::Subscribed;
use self::watch::{Agreed, HostKey, Hosts, Watch};
use crate::config::wec::{WecListener, WecStore};
use crate::config::{Config, ConnectionsConfig, ServerConfig, WecConfig};
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::pipeline::{Acks, PipelineState, acks};
use crate::server::drain::Connections;
use crate::server::http::{Accept, Admitted, apply_server_limits, serve_connection};
use crate::server::listen::listen_with;
use crate::server::tls::{handshake, load_server_tls, reload_interval_secs};
use crate::server::traits::{BoundAddr, Listeners, ProtocolHandler, Serving};

/// The transport label.
const TRANSPORT: &str = "wec";

/// The memory limit's share for each connection, where none is configured.
const LIMIT_PER_CONNECTION: u64 = 512 * 1024;
/// The connections a port takes where the memory limit isn't known.
const DEFAULT_CONNECTIONS: usize = 1024;
/// Most connections one signed-in name holds.
const CONNECTIONS_PER_HOST: usize = 8;
/// `SO_RCVBUF`, small because hosts hold hundreds of idle connections.
const RECEIVE_BUFFER: u32 = 32 * 1024;

/// How long after shutdown starts a batch may still wait for its destinations,
/// inside the pod's 45 s of grace.
const SHUTDOWN_HOLD: Duration = Duration::from_secs(35);
/// How long a refusal for want of room shows in the scaling pressure: KEDA's
/// shim averages the last 120 s of a figure sent every 60 s.
const REFUSAL_SHOWS: Duration = Duration::from_secs(180);
/// When a start that failed is tried again.
const RETRY_START: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_mins(1));
static START_LOGGED: AtomicU64 = AtomicU64::new(0);
/// How often a start that goes on failing is logged, in milliseconds.
const LOGGED_EVERY_MS: u64 = 3_600_000;
/// How soon passwords and CA files that couldn't be read are tried again.
const RETRY_SECRETS: Duration = Duration::from_secs(10);

/// The start of the SHA-256 of `parts`, none of which can pass for two.
fn hash<const N: usize>(parts: &[&[u8]]) -> [u8; N] {
    const { assert!(N <= 32) };
    let mut context = Context::new(&SHA256);
    for part in parts {
        context.update(&part.len().to_be_bytes());
        context.update(part);
    }
    let hash = context.finish();
    hash.as_ref().first_chunk().copied().unwrap_or([0; N])
}

/// A signed-in host, as its subscriptions and bookmarks are kept.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Sender {
    /// Its row's credential id.
    pub credential: Arc<str>,
    /// The name it signed in with.
    pub host: Arc<str>,
    /// `MachineID`, its own claim, in lower case.
    pub machine: Arc<str>,
}

/// One event of a batch, as a position knows it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Seen {
    /// The log it came from, in lower case.
    pub channel: Arc<str>,
    /// Its record number, `None` where that can't be read.
    pub record: Option<u64>,
    /// Half the SHA-256 of its text, since a log whose numbers started again
    /// uses them twice.
    pub hash: [u8; 16],
}

/// Hosts that send less than they should, each as how many and one to name.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Missing {
    /// Quiet for longer than the config allows, the one that went quiet last.
    pub silent: (usize, Option<Arc<str>>),
    /// Still calling, asked for the Security log a day ago or more, with no event
    /// of it yet.
    pub no_security: (usize, Option<Arc<str>>),
}

/// A batch on its way to the destinations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    /// Who sent it.
    pub sender: Sender,
    /// The subscription's name.
    pub subscription: Arc<str>,
    /// The version it was sent under.
    pub version: String,
    /// The [`Offer::run`] its host took, its own claim.
    pub run: String,
    /// The place it gives in each log.
    pub bookmark: Option<Bookmark>,
    /// Every event in it, the ones that came before included.
    pub events: Vec<Seen>,
}

/// What a host says about a subscription without a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Note {
    /// It has nothing to send.
    Heartbeat,
    /// It has dropped events, this many since the subscription began.
    Dropped(Option<u64>),
    /// It has ended the subscription.
    Ended,
}

/// The subscriptions each host has, and where it is up to in each.
pub trait Subscriptions: Send + Sync + 'static {
    /// Take the subscriptions of `config` in place of the ones there are, which
    /// stay when that fails.
    ///
    /// # Errors
    ///
    /// The subscription whose query can't be used.
    fn reload(
        &self,
        config: &WecConfig,
    ) -> impl Future<Output = std::result::Result<(), String>> + Send;

    /// Whether where hosts are up to can be read and stored.
    fn is_ready(&self) -> bool;

    /// Forget the hosts and computers `config` keeps no longer.
    fn expire(&self, config: &WecConfig) -> impl Future<Output = ()> + Send;

    /// The hosts that send less than they should. `None` when another replica may
    /// have heard from them.
    fn missing(&self, config: &WecConfig) -> impl Future<Output = Option<Missing>> + Send;

    /// Every subscription of `sender`, who signs in as `sign_in` says and takes
    /// `most` of them in `room` bytes, or the fault it gets.
    fn offers(
        &self,
        sender: &Sender,
        sign_in: &DeliverySignIn,
        most: usize,
        room: usize,
    ) -> impl Future<Output = std::result::Result<Vec<Offer>, Fault<'static>>> + Send;

    /// The name of the subscription `sender` posts to under `id`, `None` where
    /// `version` isn't one of its.
    fn find(&self, sender: &Sender, id: &str, version: &str) -> Option<Arc<str>>;

    /// For each event of a batch that has just come, whether it is stored already.
    fn stored(&self, batch: &Batch) -> impl Future<Output = Vec<bool>> + Send;

    /// Every event of `batch` is stored. `late` is past the host's hearing it.
    /// It may be dropped once polled, and the host then hears nothing good.
    fn confirmed(&self, batch: Batch, late: bool) -> impl Future<Output = ()> + Send;

    /// `batch` was refused.
    fn refused(&self, batch: &Batch) -> impl Future<Output = ()> + Send;

    /// `sender` says `note` about the subscription `name` under `version`.
    fn noted(
        &self,
        sender: &Sender,
        name: &str,
        version: &str,
        note: Note,
    ) -> impl Future<Output = ()> + Send;

    /// `sender` rejects our message `message_id`. Whether it was a bookmark of
    /// ours, which it is then not given again.
    fn rejected(&self, sender: &Sender, message_id: &str) -> impl Future<Output = bool> + Send;
}

/// Windows event collection, one port for each of `wec.listeners`.
pub struct WecHandler<S> {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    subscriptions: Arc<S>,
    ports: Vec<BoundAddr>,
    addresses: String,
    /// Counts the reloads that are done.
    #[cfg(test)]
    reloads: tokio::sync::watch::Sender<u64>,
}

/// Windows event collection, opened only once it starts. So nothing wrong with it
/// holds up another protocol.
pub struct Collector {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    addresses: String,
}

impl Collector {
    /// The one for `pipeline`'s `wec` section.
    pub fn new(pipeline: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        Self {
            addresses: addresses(&pipeline.config().wec),
            pipeline,
            metrics,
        }
    }

    /// The handler over the store the config names, or what can't be used.
    async fn open(&self) -> std::result::Result<Box<dyn ProtocolHandler>, String> {
        let (pipeline, metrics) = (Arc::clone(&self.pipeline), Arc::clone(&self.metrics));
        let config = pipeline.config();
        let positions = Arc::default();
        let (wec, own) = (&config.wec, Arc::clone(&positions));
        match wec.store(!config.kafka.brokers.is_empty())? {
            WecStore::File => {
                let store = Files::open(&wec.bookmarks, own);
                let own = Subscribed::new(wec, positions, store).await?;
                Ok(Box::new(WecHandler::new(pipeline, metrics, own.into())))
            }
            WecStore::Kafka => {
                let kafka = config.kafka.to_scalo_kafka_config_for_producer();
                let kafka = kafka.map_err(|e| e.to_string())?;
                let store = Topic::open(&kafka, &wec.bookmarks, own)?;
                let own = Subscribed::new(wec, positions, store).await?;
                Ok(Box::new(WecHandler::new(pipeline, metrics, own.into())))
            }
        }
    }
}

#[async_trait::async_trait]
impl ProtocolHandler for Collector {
    fn name(&self) -> &'static str {
        TRANSPORT
    }

    fn bind_address(&self) -> &str {
        &self.addresses
    }

    /// None, because readiness would wait for them and it's every protocol's.
    fn listeners(&self) -> Vec<BoundAddr> {
        Vec::new()
    }

    /// Runs until shutdown. A start that fails is tried again, at the latest when the
    /// config changes, because nobody may be there to start the receiver again.
    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        let mut changes = self.pipeline.shared_config().subscribe();
        let mut failures = 0;
        loop {
            let mut wait = None;
            if self.pipeline.takes_windows().is_some() {
                let start = Box::pin(async {
                    // A file that is slow to load doesn't hold a shutdown up.
                    let Some(own) = shutdown.run_until_cancelled(Box::pin(self.open())).await
                    else {
                        return Ok(());
                    };
                    let own = own.map_err(|e| Error::Config(format!("wec.{e}")))?;
                    own.start(shutdown.clone()).await
                });
                let ended = start.await;
                if shutdown.is_cancelled() {
                    return ended;
                }
                store_ready(false);
                failures += 1;
                wait = Some(RETRY_START.delay(failures));
                if let Err(error) = ended
                    && log_debounced(&START_LOGGED, LOGGED_EVERY_MS)
                {
                    error!(%error, "wec: Windows event collection can't start, and is tried again");
                }
            }
            tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                () = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
                _ = changes.changed() => {}
            }
        }
    }
}

/// Whether hosts can start, and the ones that run have what they send remembered.
fn store_ready(is_ready: bool) {
    metrics::gauge!("receiver_wec_store_ready").set(f64::from(u8::from(is_ready)));
}

fn addresses(config: &WecConfig) -> String {
    let addresses: Vec<_> = config
        .listeners
        .iter()
        .map(|own| &*own.bind_address)
        .collect();
    addresses.join(", ")
}

impl<S: Subscriptions> WecHandler<S> {
    /// The handler for `pipeline`'s `wec` section.
    pub fn new(pipeline: Arc<PipelineState>, metrics: Arc<Metrics>, subscriptions: Arc<S>) -> Self {
        let listeners = pipeline.config().wec.listeners;
        Self {
            ports: listeners.iter().map(|_| BoundAddr::default()).collect(),
            addresses: addresses(&pipeline.config().wec),
            pipeline,
            metrics,
            subscriptions,
            #[cfg(test)]
            reloads: tokio::sync::watch::Sender::default(),
        }
    }
}

#[async_trait::async_trait]
impl<S: Subscriptions> ProtocolHandler for WecHandler<S> {
    fn name(&self) -> &'static str {
        TRANSPORT
    }

    fn bind_address(&self) -> &str {
        &self.addresses
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        self.ports.clone()
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        let config = self.pipeline.config();
        let shared = Arc::new(Shared::new(self, &config, &shutdown));
        let mut ports = Vec::new();
        for (own, bound) in config.wec.listeners.iter().zip(&self.ports) {
            let named =
                |e: String| Error::Config(format!("wec listener {}: {e}", own.bind_address));
            let address: SocketAddr = own
                .bind_address
                .parse()
                .map_err(|e| named(format!("{e}")))?;
            let port = Port::open(&shared, own, &config);
            let Some(port) = shutdown.run_until_cancelled(port).await else {
                return Ok(());
            };
            let port = Arc::new(port.map_err(named)?);
            let listener = listen_with(address, RECEIVE_BUFFER)
                .map_err(|e| Error::Server(format!("wec failed to bind {address}: {e}")))?;
            ports.push((port, listener, address, bound));
        }
        // Nothing runs until every port is open, so a failed start leaves nothing behind.
        let mut listeners = Listeners::default();
        let mut open = Vec::new();
        for (port, listener, address, bound) in ports {
            let serving = bound.publish(&listener.local_addr());
            info!(addr = %address, method = port.sign_in.label(), "WEC server listening");
            let serve = Arc::clone(&port).serve(listener, serving, config.server.clone());
            listeners.spawn(format!("wec {address}"), serve);
            listeners.spawn(format!("wec {address} reload"), Arc::clone(&port).reload());
            open.push(port);
        }
        shared.end_late();
        listeners.spawn("wec upkeep", upkeep(Arc::clone(&shared), open));
        let outcome = listeners.run(&shutdown).await;
        // A batch whose host has gone may still be on its way.
        shared.batches.close();
        shared.batches.wait().await;
        outcome
    }
}

/// What every port shares.
struct Shared<S> {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    subscriptions: Arc<S>,
    acks: Acks,
    replays: Replays,
    watch: Watch,
    room: Room,
    batches: TaskTracker,
    /// The receiver is stopping.
    leaving: CancellationToken,
    /// Cancelled [`SHUTDOWN_HOLD`] after that.
    over: CancellationToken,
    #[cfg(test)]
    reloads: tokio::sync::watch::Sender<u64>,
}

impl<S: Subscriptions> Shared<S> {
    /// End what still runs [`SHUTDOWN_HOLD`] after the receiver is told to stop.
    fn end_late(&self) {
        let (leaving, over) = (self.leaving.clone(), self.over.clone());
        tokio::spawn(async move {
            leaving.cancelled().await;
            tokio::time::sleep(SHUTDOWN_HOLD).await;
            over.cancel();
        });
    }

    fn new(handler: &WecHandler<S>, config: &Config, leaving: &CancellationToken) -> Self {
        let pipeline = &handler.pipeline;
        let over = CancellationToken::new();
        // With several receivers a used token works at another one anyway.
        let alone = config.wec.store(!config.kafka.brokers.is_empty()) == Ok(WecStore::File);
        Self {
            acks: pipeline
                .acks(TRANSPORT, config.wec.acknowledgements, None)
                .held_until(over.clone()),
            replays: Replays::new(pipeline.memory_guard(), alone.then(Timestamp::now)),
            watch: Watch::default(),
            room: Room {
                budget: acks::max_held_bytes(pipeline.memory_guard().limit_bytes()),
                ..Room::default()
            },
            batches: TaskTracker::new(),
            leaving: leaving.clone(),
            over,
            #[cfg(test)]
            reloads: handler.reloads.clone(),
            subscriptions: Arc::clone(&handler.subscriptions),
            metrics: Arc::clone(&handler.metrics),
            pipeline: Arc::clone(pipeline),
        }
    }
}

/// The batches waiting on a destination, and whether there was room for more.
#[derive(Default)]
struct Room {
    waiting: Mutex<HashSet<(Sender, Arc<str>)>>,
    bytes: AtomicU64,
    budget: u64,
    refused: Mutex<Option<Instant>>,
}

impl Room {
    /// A place for the one batch of `subscription` that `sender` may have
    /// waiting, `None` while it has one.
    fn claim<S>(shared: &Arc<Shared<S>>, batch: &Batch, bytes: usize) -> Option<Claim<S>> {
        let key = (batch.sender.clone(), Arc::clone(&batch.subscription));
        if !shared.room.waiting.lock().insert(key.clone()) {
            return None;
        }
        let bytes = bytes as u64;
        shared.room.bytes.fetch_add(bytes, Ordering::Relaxed);
        Some(Claim {
            shared: Arc::clone(shared),
            key,
            bytes,
        })
    }

    /// Start showing a refusal in [`pressure`](Self::pressure).
    fn refused(&self) {
        *self.refused.lock() = Some(Instant::now());
    }

    /// How badly another replica is wanted, from 0 to 1, with `taken` of the
    /// connections in use.
    fn pressure(&self, taken: f64) -> f64 {
        if self
            .refused
            .lock()
            .is_some_and(|at| at.elapsed() < REFUSAL_SHOWS)
        {
            return 1.0;
        }
        #[expect(clippy::cast_precision_loss, reason = "a share for a gauge")]
        let waiting = self.bytes.load(Ordering::Relaxed) as f64 / self.budget.max(1) as f64;
        taken.max(waiting).min(1.0)
    }
}

/// The place of one waiting batch, given up on drop.
struct Claim<S> {
    shared: Arc<Shared<S>>,
    key: (Sender, Arc<str>),
    bytes: u64,
}

impl<S> Drop for Claim<S> {
    fn drop(&mut self) {
        self.shared.room.waiting.lock().remove(&self.key);
        self.shared
            .room
            .bytes
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// What a reload swaps whole, so that one request sees one config.
struct Loaded {
    rows: Rows,
    tls: ServerTls,
    /// The CA files `tls` was built with, and a hash of each.
    cas: BTreeMap<String, Hash>,
    /// The hash of its certificate and key.
    server: Option<Hash>,
    /// No CA can be used, so there is no host to answer.
    shut: bool,
    /// The `tls` block it was built from.
    block: serde_json::Value,
    skew: SignedDuration,
}

/// One address, whose rows all sign hosts in the same way.
struct Port<S> {
    shared: Arc<Shared<S>>,
    address: String,
    sign_in: SignIn,
    loaded: ArcSwap<Loaded>,
    accept: Accept,
    /// The connections nobody has signed in on yet, half the cap at most.
    strangers: Arc<Semaphore>,
}

impl<S: Subscriptions> Port<S> {
    async fn open(
        shared: &Arc<Shared<S>>,
        own: &WecListener,
        config: &Config,
    ) -> std::result::Result<Self, String> {
        let limit = shared.pipeline.memory_guard().limit_bytes();
        let most = config.wec.max_connections.unwrap_or(match limit {
            0 => DEFAULT_CONNECTIONS,
            limit => usize::try_from(limit / LIMIT_PER_CONNECTION).unwrap_or(DEFAULT_CONNECTIONS),
        });
        let most = most.clamp(1, Semaphore::MAX_PERMITS);
        let server = ServerConfig {
            connections: ConnectionsConfig {
                max_per_listener: most,
                idle_timeout_ms: config.wec.idle_timeout_ms,
                ..config.server.connections.clone()
            },
            ..config.server.clone()
        };
        let mut accept = Accept::new(&server, Arc::clone(&shared.metrics), TRANSPORT);
        accept.limits.http1_only = true;
        let sign_in = sign_in_of(own);
        let loaded = load(shared, own, config, sign_in, None).await?;
        Ok(Self {
            shared: Arc::clone(shared),
            address: own.bind_address.clone(),
            sign_in,
            loaded: ArcSwap::from_pointee(loaded),
            accept,
            strangers: Arc::new(Semaphore::new(most.div_ceil(2))),
        })
    }

    /// Read the rows, their secrets and their CAs again at every config change
    /// and every refresh interval.
    async fn reload(self: Arc<Self>) -> Result<()> {
        let shared = &self.shared;
        let config = shared.pipeline.shared_config();
        let mut changes = config.subscribe();
        loop {
            let own = |config: &Config| {
                let mut all = config.wec.listeners.iter();
                all.find(|own| own.bind_address == self.address && sign_in_of(own) == self.sign_in)
                    .cloned()
            };
            let refresh = own(&config.get()).map_or(0, |own| reload_interval_secs(&own.tls));
            let mut wait = Duration::from_secs(refresh);
            if self.loaded.load().rows.unread() {
                wait = wait.min(RETRY_SECRETS);
            }
            tokio::select! {
                () = shared.leaving.cancelled() => return Ok(()),
                // 0 turns it off.
                () = tokio::time::sleep(wait), if refresh > 0 => {}
                seen = changes.changed() => if seen.is_err() {
                    shared.leaving.cancelled().await;
                    return Ok(());
                },
            }
            let config = config.get();
            if let Some(own) = own(&config) {
                self.renew(&own, &config).await;
            }
            #[cfg(test)]
            shared.reloads.send_modify(|reloads| *reloads += 1);
        }
    }

    /// Load what `own` names now, and keep what there is when that fails.
    async fn renew(&self, own: &WecListener, config: &Config) {
        let (shared, address) = (&self.shared, &self.address);
        let before = self.loaded.load_full();
        match load(shared, own, config, self.sign_in, Some(&before)).await {
            Ok(loaded) => self.loaded.store(Arc::new(loaded)),
            Err(error) => {
                if shared.watch.due(address, "tls", watch::DAY) {
                    error!(
                        address,
                        error, "wec: the reload failed, and what was loaded stays"
                    );
                }
            }
        }
    }

    async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        serving: Serving,
        server: ServerConfig,
    ) -> Result<()> {
        let app = Router::new()
            .fallback(post::answer::<S>)
            .with_state(Arc::clone(&self));
        let metrics = Arc::clone(&self.shared.metrics);
        let app = apply_server_limits(app, &server, metrics, TRANSPORT)?;
        let connections = Connections::default();
        loop {
            let accepted = tokio::select! {
                () = self.shared.leaving.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let (stream, peer) = match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    self.accept.failed(&e).await;
                    continue;
                }
            };
            if let Some(open) = self.accept.admit_or(peer, || self.shared.room.refused()) {
                let own = Arc::clone(&self);
                connections.spawn(own.connection(stream, peer, app.clone(), open));
            }
        }
        drop((listener, serving));
        let limit = SHUTDOWN_HOLD + Duration::from_secs(1);
        connections.drain_within(limit, TRANSPORT).await;
        Ok(())
    }

    async fn connection(
        self: Arc<Self>,
        stream: TcpStream,
        peer: SocketAddr,
        app: Router,
        _open: Admitted,
    ) {
        let metrics = &self.shared.metrics;
        let Ok(stranger) = Arc::clone(&self.strangers).try_acquire_owned() else {
            metrics.inc_connection_closed(TRANSPORT, "not_signed_in");
            return;
        };
        let leaving = &self.shared.leaving;
        if !self.accept.first_byte(&stream, leaving).await {
            return;
        }
        let loaded = self.loaded.load_full();
        if loaded.shut {
            return;
        }
        let tls = loaded.tls.clone();
        drop(loaded);
        let given = tls.resolver().current();
        let secured = handshake(&tls, stream, peer, metrics);
        let Some(Some(stream)) = leaving.run_until_cancelled(secured).await else {
            return;
        };
        // Which of two certificates the host was given can't be told, and its
        // token is bound to one of them.
        if !Arc::ptr_eq(&given, &tls.resolver().current()) {
            return;
        }
        let Some(link) = Link::new(
            self.sign_in,
            peer.ip(),
            given,
            stream.get_ref().1,
            stranger,
            &self.shared.watch.hosts,
        ) else {
            return;
        };
        let app = app.layer(Extension(Arc::new(link)));
        let io = hyper_util::rt::TokioIo::new(stream);
        serve_connection(io, app, peer, &self.accept, leaving).await;
    }
}

fn sign_in_of(own: &WecListener) -> SignIn {
    match own.identities.first() {
        Some(row) if row.kerberos.is_none() => SignIn::Certificate,
        _ => SignIn::Kerberos,
    }
}

/// Load what `own` names, keeping what it can of `before`.
async fn load<S>(
    shared: &Shared<S>,
    own: &WecListener,
    config: &Config,
    sign_in: SignIn,
    before: Option<&Loaded>,
) -> std::result::Result<Loaded, String> {
    let settings = ProfileSettings::new(own.tls.profile, KeyShare::Profile);
    let settings = match &own.tls.exception {
        Some(exception) => settings
            .with_exception(exception)
            .map_err(|e| format!("tls.exception: {e}"))?,
        None => settings,
    };
    let provider = settings.provider();
    let cas = usable_cas(own, &provider).await;
    let server = server_hash(&own.tls).await;
    let block = serde_json::to_value(&own.tls).map_err(|e| e.to_string())?;
    // A file that can't be read for now leaves its hosts the handshake they had,
    // until something else is changed.
    let same = |before: &&Loaded| {
        let named: HashSet<_> = own
            .identities
            .iter()
            .flat_map(|row| &row.ca_files)
            .collect();
        let same_cas = cas
            .iter()
            .all(|(file, hash)| before.cas.get(file) == Some(hash))
            && before.cas.keys().all(|file| named.contains(file));
        let same_server = server.is_none() || server == before.server;
        same_cas && same_server && before.block == block
    };
    let (tls, cas, server) = match before.filter(same) {
        Some(before) => (before.tls.clone(), before.cas.clone(), before.server),
        None => {
            let mut block = own.tls.clone();
            block.ca_files = cas.keys().cloned().collect();
            // With no CA nobody gets as far as this handshake.
            let asks = sign_in == SignIn::Certificate && !cas.is_empty();
            block.client_auth = if asks { "required" } else { "none" }.to_owned();
            let options = ServerTlsOptions {
                alpn_protocols: vec![b"http/1.1".to_vec()],
                ..ServerTlsOptions::default()
            }
            .with_connection(TRANSPORT);
            let tls = load_server_tls(&block, &config.server.connections, options)
                .await
                .map_err(|e| e.to_string())?
                .ok_or("tls.enabled is off")?;
            (tls, cas, server)
        }
    };
    usable(&tls, sign_in)?;

    let none = Rows::default();
    let old = before.map_or(&none, |before| &before.rows);
    let (rows, failures) = Rows::load(own, &config.ingest_bindings, &provider, old).await;
    let watch = &shared.watch;
    watch.passwords(&rows, old);
    for row in &own.identities {
        let failure = failures.iter().find(|own| own.credential == row.credential);
        // A host whose CA the handshake doesn't know gets no further.
        let is_known =
            row.ca_files.is_empty() || row.ca_files.iter().any(|own| cas.contains_key(own));
        let is_open = rows.is_open(&row.credential) && is_known;
        watch.reloaded(&row.credential, failure.map(|own| &*own.error), is_open);
    }
    Ok(Loaded {
        rows,
        tls,
        block,
        shut: sign_in == SignIn::Certificate && cas.is_empty(),
        skew: SignedDuration::from_secs(config.wec.kerberos.max_clock_skew_secs.into()),
        cas,
        server,
    })
}

/// Refuse a server certificate no host could use here.
fn usable(tls: &ServerTls, sign_in: SignIn) -> std::result::Result<(), String> {
    let ours = tls.resolver().current();
    let schemes = tls.profile_settings().signatures().supported_schemes();
    if ours.key.choose_scheme(&schemes).is_none() {
        return Err(
            "the server certificate's key isn't one tls allows. Use an ECDSA P-384 key, or add \
             signatures: public_pki to tls.exception"
                .to_owned(),
        );
    }
    let names = ours
        .cert
        .first()
        .map(|der| dns_names(der))
        .unwrap_or_default();
    if names.is_empty() {
        return Err("the server certificate names no host".to_owned());
    }
    // Another server with the same certificate could pass a host's token on.
    if sign_in == SignIn::Kerberos && names.iter().any(|name| name.contains('*')) {
        return Err(
            "the server certificate is a wildcard, which Kerberos rows can't use".to_owned(),
        );
    }
    Ok(())
}

/// Report what no request brings up: how full the ports are, hosts that never
/// came back with a ticket, and what is about to end.
async fn upkeep<S: Subscriptions>(shared: Arc<Shared<S>>, ports: Vec<Arc<Port<S>>>) -> Result<()> {
    let mut second = tokio::time::interval(Duration::from_secs(1));
    second.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut seconds = 0_u32;
    loop {
        tokio::select! {
            () = shared.leaving.cancelled() => return Ok(()),
            _ = second.tick() => {}
        }
        let taken = ports.iter().map(|port| port.accept.limits.taken());
        let pressure = shared.room.pressure(taken.fold(0.0, f64::max));
        shared.metrics.set_wec_pressure(pressure);
        let is_on = shared.pipeline.takes_windows().is_some();
        store_ready(is_on && shared.subscriptions.is_ready());
        if seconds.is_multiple_of(60) {
            let config = shared.pipeline.config().wec;
            shared
                .watch
                .sweep(watch::DAY * config.bookmarks.expire_after_days);
            if let Err(error) = shared.subscriptions.reload(&config).await
                && shared.watch.due("", "subscriptions", watch::HOUR)
            {
                error!(
                    error,
                    "wec: the subscriptions can't be loaded, and the ones there were stay"
                );
            }
            if seconds.is_multiple_of(3600) {
                shared.subscriptions.expire(&config).await;
            }
            if let Some(missing) = shared.subscriptions.missing(&config).await {
                shared.watch.missing(missing);
            }
            for port in &ports {
                shared.watch.cas(&port.loaded.load().rows);
            }
        }
        seconds = seconds.wrapping_add(1);
    }
}

/// One TLS connection, as its requests see it.
struct Link {
    /// What a ticket is checked against.
    connection: Connection,
    given: Arc<CertifiedKey>,
    /// The host's certificate and the ones after it, none on a Kerberos port.
    chain: Vec<CertificateDer<'static>>,
    agreed: Agreed,
    /// Held until a host signs in.
    stranger: Mutex<Option<OwnedSemaphorePermit>>,
    /// The name its latest request signed in with.
    host: Mutex<Option<HostKey>>,
    /// Whether the request before was turned away.
    refused: AtomicBool,
    hosts: Hosts,
}

impl Link {
    fn new(
        sign_in: SignIn,
        peer: IpAddr,
        given: Arc<CertifiedKey>,
        tls: &ServerConnection,
        stranger: OwnedSemaphorePermit,
        hosts: &Hosts,
    ) -> Option<Self> {
        let group = tls.negotiated_key_exchange_group();
        let agreed = Agreed {
            sign_in,
            tls: match tls.protocol_version() {
                Some(ProtocolVersion::TLSv1_3) => "1.3",
                _ => "1.2",
            },
            key_exchange: group.map_or_else(String::new, |group| format!("{:?}", group.name())),
            signature: match given.key.algorithm() {
                SignatureAlgorithm::RSA => "rsa",
                SignatureAlgorithm::ECDSA => "ecdsa",
                _ => "other",
            },
        };
        let chain = tls.peer_certificates().unwrap_or_default();
        Some(Self {
            connection: Connection::new(peer, given.cert.first()?),
            chain: chain.iter().map(|der| der.clone().into_owned()).collect(),
            agreed,
            stranger: Mutex::new(Some(stranger)),
            host: Mutex::default(),
            refused: AtomicBool::new(false),
            hosts: Arc::clone(hosts),
            given,
        })
    }

    /// Count this connection as `host`'s. False when that host has its most.
    fn signed_in(&self, host: &HostKey) -> bool {
        self.stranger.lock().take();
        let mut own = self.host.lock();
        if own.as_ref() == Some(host) {
            return true;
        }
        let mut hosts = self.hosts.lock();
        let known = hosts.entry(host.clone()).or_default();
        if known.open >= CONNECTIONS_PER_HOST {
            return false;
        }
        known.open += 1;
        if let Some(known) = own
            .replace(host.clone())
            .and_then(|own| hosts.get_mut(&own))
        {
            known.open = known.open.saturating_sub(1);
        }
        true
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        if let Some(host) = self.host.lock().take()
            && let Some(known) = self.hosts.lock().get_mut(&host)
        {
            known.open = known.open.saturating_sub(1);
        }
    }
}
