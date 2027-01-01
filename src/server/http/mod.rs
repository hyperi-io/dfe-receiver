// Project:   dfe-receiver
// File:      src/server/http/mod.rs
// Purpose:   HTTP server using axum
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! HTTP server implementation using axum.
//!
//! Handles the primary `/ingest` endpoint for receiving JSON payloads.
//! Supports TLS termination and mTLS client certificate validation.
//!
//! `docs/hardening.md` lists what it refuses, and in which order.

mod header_clock;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use axum::body::Bytes;
use axum::error_handling::HandleErrorLayer;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Router};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{MissedTickBehavior, timeout};
use tokio_util::sync::CancellationToken;
use tower::BoxError;
use tower::limit::GlobalConcurrencyLimitLayer;
use tower::load_shed::LoadShedLayer;
use tower_governor::governor::GovernorConfigBuilder;
use tower_governor::{GovernorError, GovernorLayer};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::timeout::TimeoutLayer;
use tracing::{debug, error, info};

use scalo::grippo::xml::XmlConfig;
use scalo::logger::{log_debounced, security};
use scalo::tls::{ServerTls, ServerTlsOptions};

use self::header_clock::HeaderClock;
use crate::config::{AuthConfig, AuthMode, SharedConfig, autoparse};
use crate::error::{Error, Result, unavailable_response};
use crate::metrics::{ConnectionGuard, DropReason, Metrics};
use crate::pipeline::{Acks, PipelineState};
use crate::relay::{self, gate::Gate};
use crate::server::auth::{
    AuthState, BearerTokenProvider, TokenAuth, principal_or_listener, token_auth_middleware,
};
use crate::server::autoparse::{Autoparser, Place, opens_json};
use crate::server::charged::{self, ReserveLayer, count_refusal, hold_parsed, take_here};
use crate::server::client_ip::{ClientIpKey, TrustedProxies, attribute_client};
use crate::server::content_encoding::{self, Unread};
use crate::server::drain::Connections;
use crate::server::estimate;
use crate::server::frame_clock::Clocked;
use crate::server::ip_filter::IpFilter;
use crate::server::listen::listen;
use crate::server::rows::exact;
use crate::server::tls::{Handshake, handshake, load_server_tls};
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::server::xml;
use crate::tenancy::{Ingest, Principal};
use crate::validation::depth::{MAX_BATCH_DEPTH, json_depth_within};
use crate::validation::is_json;

/// The transport label the `/ingest` listener counts under.
const TRANSPORT: &str = "http";

/// How often each listener's rate limiter forgets the clients whose budget has refilled.
const RATE_LIMIT_PRUNE_INTERVAL: Duration = Duration::from_secs(5);

/// Most an HTTP/1 connection buffers of a request, and so the most its headers
/// may take: nothing else bounds what a connection holds before its request.
const HTTP1_BUFFER: usize = 64 * 1024;

/// How long an HTTP/2 keep-alive ping may go unanswered before the connection
/// is closed.
pub(crate) const KEEP_ALIVE_PING_TIMEOUT: Duration = Duration::from_secs(20);

/// How many times per idle timeout a connection is checked for idleness.
const IDLE_CHECKS_PER_TIMEOUT: u32 = 4;

/// Nanoseconds in a second, the numerator of the rate limiter's period.
const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// Most events one batched POST may carry.
///
/// `max_body_size` alone does not bound the split: a body of `[1,1,1,...]`
/// yields one `Bytes` per two input bytes, so a 10 MiB body would allocate a
/// vector tens of times its size. At this cap a full body still allows about
/// 100 bytes per event, well under any real one.
pub(crate) const MAX_BATCH_EVENTS: usize = 100_000;

/// Build a hyper HTTP connection builder with hardened timeouts.
///
/// Used by both TLS and plain-text server paths, on a stream in a
/// [`HeaderClock`], which has the deadline for request headers.
fn hardened_http_builder(
    limits: &ConnectionLimits,
) -> hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor> {
    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    builder
        .http1()
        .header_read_timeout(None)
        .max_buf_size(HTTP1_BUFFER)
        .keep_alive(true)
        .timer(hyper_util::rt::TokioTimer::new());
    builder
        .http2()
        .keep_alive_interval(limits.http2_keep_alive)
        .keep_alive_timeout(KEEP_ALIVE_PING_TIMEOUT)
        .max_concurrent_streams(limits.http2_max_streams)
        .timer(hyper_util::rt::TokioTimer::new());
    if limits.http1_only {
        builder = builder.http1_only();
    }
    builder
}

/// HTTP protocol handler wrapping the existing axum server.
pub struct HttpHandler {
    bind_address: String,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl HttpHandler {
    /// Create a new HTTP handler.
    pub fn new(bind_address: String, pipeline: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        Self {
            bind_address,
            pipeline,
            metrics,
            bound: BoundAddr::default(),
        }
    }

    /// The address the listener bound, once [`ProtocolHandler::start`] binds it.
    #[must_use]
    pub fn bound_addr(&self) -> BoundAddr {
        self.bound.clone()
    }
}

#[async_trait::async_trait]
impl ProtocolHandler for HttpHandler {
    fn name(&self) -> &'static str {
        "http"
    }

    fn bind_address(&self) -> &str {
        &self.bind_address
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        serve(
            &self.bind_address,
            self.pipeline.clone(),
            self.metrics.clone(),
            shutdown,
            &self.bound,
        )
        .await
    }
}

/// The auth state `config` describes, with an optional bearer token provider,
/// for a listener whose TLS runs `handshake`. `running` is the provider a reload
/// would replace.
///
/// # Errors
///
/// A mode with a certificate half (`mtls`, `both`) over a handshake that admits
/// any client is refused: nothing else would check the certificate.
async fn build_auth_state(
    config: &AuthConfig,
    handshake: Handshake,
    running: Option<&BearerTokenProvider>,
) -> Result<AuthState> {
    if config.mode.requires_client_certificate() && handshake == Handshake::AdmitsAnyClient {
        return Err(Error::Config(format!(
            "auth.mode '{}' checks a client certificate, which only the TLS handshake \
             does, and this listener's TLS does not require one (tls.enabled, \
             tls.client_auth: required, and tls.ca_files or tls.ca_secret). A tls change \
             takes effect on a restart, not a reload",
            config.mode
        )));
    }

    // Check if bearer auth is configured
    let has_bearer_tokens =
        !config.bearer.tokens.is_empty() || config.bearer.secret_source.is_some();

    if has_bearer_tokens
        && matches!(
            config.mode,
            AuthMode::Bearer | AuthMode::Both | AuthMode::Header
        )
    {
        let provider = BearerTokenProvider::reload_from_config(&config.bearer, running).await?;
        let provider = Arc::new(provider);

        // Start background refresh if secret source is configured
        if let Some(ref source) = config.bearer.secret_source {
            let refresh_interval =
                std::time::Duration::from_secs(config.bearer.refresh_interval_secs);
            provider
                .clone()
                .start_refresh_task(source.clone(), refresh_interval);
        }

        Ok(AuthState::with_bearer_provider_arc(
            config.clone(),
            provider,
        ))
    } else {
        Ok(AuthState::new(config.clone()))
    }
}

/// Create a listener's auth state from `started`, the auth section it starts
/// with. Until `shutdown`, a config reload that changes the section `section`
/// picks replaces the state whole. Any other reload reads the current section's
/// token secret again, and a failed read keeps the tokens in use.
///
/// The replacement is built as at startup, secret source and refresh task
/// included, so a revoked token, header value or secret source stops working
/// on the reload that drops it. A replacement that does not build leaves the
/// current one in place, and so does one needing a client certificate that
/// the listener's running `handshake` does not require.
///
/// # Errors
///
/// `started` needs a client certificate that `handshake` does not require, or
/// its token secret can't be read and it has no static tokens.
pub async fn create_auth_state(
    shared_config: SharedConfig,
    started: &AuthConfig,
    section: fn(&crate::config::Config) -> &AuthConfig,
    handshake: Handshake,
    listener: &'static str,
    shutdown: CancellationToken,
) -> Result<AuthState> {
    // Taken before the secret is read, and compared with `started`, so a reload
    // during that read is seen.
    let mut rx = shared_config.subscribe();
    let created = build_auth_state(started, handshake, None).await?;
    let auth_state = created.clone();
    let mut current_auth = started.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                result = rx.changed() => {
                    if result.is_err() {
                        break; // Channel closed
                    }
                    let new_config = shared_config.get();
                    let new_auth = section(&new_config);
                    let running = auth_state.current();
                    if *new_auth == current_auth {
                        running.refresh_tokens().await;
                        continue;
                    }
                    let provider = running.bearer_provider.as_deref();
                    match build_auth_state(new_auth, handshake, provider).await {
                        Ok(fresh) => {
                            auth_state.replace(&fresh);
                            info!(listener, "Auth configuration reloaded");
                            security::config_changed(
                                "auth_reload",
                                "system",
                                &format!("{listener} auth configuration updated via config reload"),
                            );
                            current_auth = new_auth.clone();
                        }
                        Err(e) => {
                            error!(
                                listener,
                                error = %e,
                                "Reloaded auth configuration does not build; keeping the current one"
                            );
                            running.refresh_tokens().await;
                        }
                    }
                }
            }
        }

        debug!(listener, "Auth reload watcher stopped");
    });
    Ok(created)
}

/// Shared state for HTTP handlers.
#[derive(Clone)]
pub struct HttpState {
    pub pipeline: Arc<PipelineState>,
    pub metrics: Arc<Metrics>,
    pub auth: AuthState,
    pub ip_filter: IpFilter,
    /// When `/ingest` answers: once every destination confirmed, or at enqueue.
    pub acks: Acks,
    /// Bound on a request body once its `Content-Encoding` is undone.
    pub max_body_size: usize,
    /// How a body sent with an XML `Content-Type` is read.
    pub xml: Arc<XmlConfig>,
    /// Parses each line of a body that does not open JSON, when on.
    pub autoparse: Option<Arc<Autoparser>>,
}

/// Run the HTTP server with optional TLS.
pub async fn run_server(
    addr: &str,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) -> Result<()> {
    serve(addr, pipeline, metrics, shutdown, &BoundAddr::default()).await
}

/// Run the HTTP server, publishing the address it binds to `bound`.
async fn serve(
    addr: &str,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    bound: &BoundAddr,
) -> Result<()> {
    let config = pipeline.config();

    let auth_state = create_auth_state(
        pipeline.shared_config(),
        &config.server.auth,
        |config| &config.server.auth,
        Handshake::of(&config.server.tls),
        TRANSPORT,
        shutdown.clone(),
    )
    .await?;

    let ip_filter = IpFilter::from_config(&config.server.ip_filter);
    let request_timeout = Duration::from_millis(config.server.request_timeout_ms);

    let state = HttpState {
        pipeline: pipeline.clone(),
        metrics: metrics.clone(),
        auth: auth_state.clone(),
        ip_filter: ip_filter.clone(),
        acks: pipeline.acks(
            TRANSPORT,
            config.server.acknowledgements,
            Some(request_timeout),
        ),
        max_body_size: config.server.max_body_size,
        xml: Arc::new(xml::reader(&config.server.xml, config.server.max_body_size)),
        autoparse: Autoparser::build(&config.server.autoparse, &autoparse::INGEST)?,
    };

    let tls = load_server_tls(
        &config.server.tls,
        &config.server.connections,
        ServerTlsOptions::default(),
    )
    .await?;

    // Security configuration
    let max_body_size = config.server.max_body_size;

    info!(
        max_body_size = max_body_size,
        request_timeout_ms = config.server.request_timeout_ms,
        max_concurrent_requests = config.server.max_concurrent_requests,
        rate_limit_enabled = config.server.rate_limit.enabled,
        ip_filter_mode = %config.server.ip_filter.mode,
        "Security limits configured"
    );

    // The cheapest refusal comes first: rate limit, concurrency, memory, timeout,
    // body size, auth, then pressure, behind the accept loop's IP filter.
    //
    // /livez + /readyz are the whole probe surface, matching scalo. No aliases:
    // an alias that keeps answering 200 hides a probe still aimed at a retired
    // name, which is how this service's chart and image drifted apart for six
    // days and three thousand restarts. A startupProbe targets /livez.
    //
    // These are registered HERE rather than inherited from scalo's HttpServer
    // because this server is hand-rolled on hyper's low-level API for
    // connection control -- it will never pick up scalo's routes automatically.
    let app = Router::new()
        .route("/ingest", post(ingest_handler))
        .route("/livez", get(liveness_handler))
        .route("/readyz", get(readiness_handler))
        .layer(middleware::from_fn_with_state(
            (pipeline.clone(), metrics.clone(), TRANSPORT),
            shed_under_pressure,
        ))
        .layer(middleware::from_fn_with_state(
            TokenAuth::new(auth_state, metrics.clone(), TRANSPORT, Gate::of(&pipeline)),
            token_auth_middleware,
        ))
        .with_state(state);
    let mut app = apply_request_limits(
        app,
        pipeline.clone(),
        max_body_size,
        request_timeout,
        metrics.clone(),
        TRANSPORT,
    );

    // The webhook routes join here, after the auth middleware and body limit
    // above have been applied to the ingest routes, so they keep their own
    // per-caller auth and body limit while sharing everything applied below.
    if config.webhook.enabled && config.webhook.bind_address.is_none() {
        let webhook = crate::server::webhook::build_router(
            &config.webhook,
            pipeline.clone(),
            metrics.clone(),
        )
        .await?;
        app = app.merge(webhook);
        info!(
            callers = config.webhook.callers.len(),
            "Webhook intake sharing the ingest listener"
        );
    }

    let app = apply_server_limits(app, &config.server, metrics.clone(), TRANSPORT)?;

    // The IP filter runs in the accept loops below, before any HTTP work, and
    // `connection_service` hands each request the peer address the client is
    // attributed from.

    let addr: SocketAddr = addr
        .parse()
        .map_err(|e| Error::Config(format!("invalid bind address: {e}")))?;

    let listener = listen(addr).map_err(|e| Error::Server(format!("failed to bind: {e}")))?;
    let _serving = bound.publish(&listener.local_addr());

    let accept = Accept {
        ip_filter,
        metrics,
        transport: TRANSPORT,
        limits: ConnectionLimits::new(&config.server.connections),
    };
    if let Some(tls) = tls {
        info!(addr = %addr, tls = true, "HTTP server listening");
        run_tls_server(listener, app, tls, accept, shutdown).await
    } else {
        info!(addr = %addr, tls = false, "HTTP server listening");
        run_plain_server(listener, app, accept, shutdown).await
    }
}

/// Bound every request on `app` to `max_body_size` bytes, `request_timeout` and
/// the memory `pipeline` has room for, counting each 413 and 408 on `metrics`
/// under `transport`.
///
/// Every HTTP listener's own limits go through here. `DefaultBodyLimit` holds
/// the body extractors to the same limit as the tower layer, which would
/// otherwise stop at axum's 2 MiB whatever the configuration says.
pub(crate) fn apply_request_limits(
    app: Router,
    pipeline: Arc<PipelineState>,
    max_body_size: usize,
    request_timeout: Duration,
    metrics: Arc<Metrics>,
    transport: &'static str,
) -> Router {
    app.layer(DefaultBodyLimit::max(max_body_size))
        .layer(RequestBodyLimitLayer::new(max_body_size))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            request_timeout,
        ))
        .layer(middleware::map_response_with_state(
            (metrics.clone(), transport),
            answer_limits,
        ))
        .layer(ReserveLayer::new(
            pipeline,
            metrics,
            transport,
            max_body_size,
        ))
}

/// What [`shed_under_pressure`] reads: the pipeline, and where to count a refusal.
pub(crate) type ShedState = (Arc<PipelineState>, Arc<Metrics>, &'static str);

/// Answer a POST with 503 while the pipeline is under pressure, before its body
/// is read, so a pod near its memory limit takes no more bodies in. Probes are
/// GETs and pass. A listener adds it inside its auth layer, so only an
/// authenticated caller learns the pipeline's state.
pub(crate) async fn shed_under_pressure(
    State((pipeline, metrics, transport)): State<ShedState>,
    request: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    if request.method() == axum::http::Method::POST && !pipeline.is_ready() {
        metrics.inc_requests_total(transport);
        metrics.inc_requests_error(transport);
        metrics.record_backpressure();
        return unavailable_response("server is overloaded");
    }
    next.run(request).await
}

/// Count a 413 or a 408 from the layers [`apply_request_limits`] adds: they
/// answer before any handler runs, so nothing else records them. A body there
/// was no room for is a 400 by its extractor, and gets its own answer here.
async fn answer_limits(
    State((metrics, transport)): State<(Arc<Metrics>, &'static str)>,
    response: Response,
) -> Response {
    match response.status() {
        StatusCode::PAYLOAD_TOO_LARGE => metrics.inc_body_size_rejected(transport),
        StatusCode::REQUEST_TIMEOUT => metrics.inc_request_timeout(transport),
        StatusCode::BAD_REQUEST => {
            if let Some(refused) = charged::refused_here() {
                return refused.into_response();
            }
        }
        _ => {}
    }
    response
}

/// What an accept loop checks and counts for each connection it takes.
#[derive(Clone)]
pub(crate) struct Accept {
    pub(crate) ip_filter: IpFilter,
    pub(crate) metrics: Arc<Metrics>,
    /// The listener, as its connections and refusals are labelled.
    pub(crate) transport: &'static str,
    pub(crate) limits: ConnectionLimits,
}

/// A connection an accept loop took: counted open, and holding its place
/// under the listener's cap, until it drops.
#[must_use]
pub(crate) struct Admitted {
    _open: ConnectionGuard,
    _slot: OwnedSemaphorePermit,
}

impl Accept {
    /// The accept loop of listener `transport`, under `server`'s IP filter and
    /// connection limits.
    pub(crate) fn new(
        server: &crate::config::ServerConfig,
        metrics: Arc<Metrics>,
        transport: &'static str,
    ) -> Self {
        Self {
            ip_filter: IpFilter::from_config(&server.ip_filter),
            metrics,
            transport,
            limits: ConnectionLimits::new(&server.connections),
        }
    }

    /// Admit a connection from `peer`, counted open until it drops; `None`
    /// when the IP filter refuses it or the listener holds its most.
    pub(crate) fn admit(&self, peer: SocketAddr) -> Option<Admitted> {
        self.admit_or(peer, || {})
    }

    /// [`admit`](Self::admit), calling `full` when the listener holds its most.
    pub(crate) fn admit_or(&self, peer: SocketAddr, full: impl FnOnce()) -> Option<Admitted> {
        if !self.ip_filter.admits(peer, self.transport, &self.metrics) {
            return None;
        }
        let Some(slot) = self.limits.slot() else {
            self.metrics
                .inc_connection_closed(self.transport, "over_limit");
            full();
            return None;
        };
        Some(Admitted {
            _open: self.metrics.open_connection(self.transport),
            _slot: slot,
        })
    }

    /// Wait for `stream`'s first byte. False when none arrives within the
    /// first byte timeout, counted, or the peer closes first, or `shutdown`
    /// comes while there is still no frame to finish.
    pub(crate) async fn first_byte(
        &self,
        stream: &TcpStream,
        shutdown: &CancellationToken,
    ) -> bool {
        shutdown.run_until_cancelled(self.peek_first(stream)).await == Some(true)
    }

    async fn peek_first(&self, stream: &TcpStream) -> bool {
        let mut byte = [0_u8; 1];
        match timeout(self.limits.first_byte, stream.peek(&mut byte)).await {
            Ok(Ok(read)) => read > 0,
            Ok(Err(_)) => false,
            Err(_) => {
                self.metrics
                    .inc_connection_closed(self.transport, "no_first_byte");
                false
            }
        }
    }

    /// `stream` on a raw TCP listener, closed once a frame that has begun
    /// takes longer than the frame timeout.
    pub(crate) fn clock<S>(&self, stream: S) -> Clocked<S> {
        Clocked::new(
            stream,
            self.limits.frame,
            Arc::clone(&self.metrics),
            self.transport,
        )
    }

    /// Log a failed accept at most once a second, then pause the loop: with
    /// the process out of file descriptors the next accept fails at once, and
    /// retrying without a pause spins a core.
    pub(crate) async fn failed(&self, error: &std::io::Error) {
        if log_debounced(&ACCEPT_FAILURE_LOGGED, ACCEPT_FAILURE_LOG_INTERVAL_MS) {
            error!(transport = self.transport, error = %error, "Failed to accept a connection");
        }
        tokio::time::sleep(ACCEPT_RETRY_PAUSE).await;
    }
}

/// How long an accept loop waits after a failed accept.
const ACCEPT_RETRY_PAUSE: Duration = Duration::from_millis(100);

/// The most often a failed accept is logged, across every listener.
const ACCEPT_FAILURE_LOG_INTERVAL_MS: u64 = 1_000;

/// When a failed accept was last logged.
static ACCEPT_FAILURE_LOGGED: AtomicU64 = AtomicU64::new(0);

/// The connection limits of one listener, from `server.connections`.
#[derive(Clone)]
pub(crate) struct ConnectionLimits {
    places: Arc<Semaphore>,
    pub(crate) first_byte: Duration,
    pub(crate) frame: Duration,
    pub(crate) idle: Duration,
    pub(crate) http2_keep_alive: Duration,
    pub(crate) http2_max_streams: u32,
    /// Refuse HTTP/2 even from a client that starts with it unasked.
    pub(crate) http1_only: bool,
    most: usize,
}

impl ConnectionLimits {
    pub(crate) fn new(config: &crate::config::ConnectionsConfig) -> Self {
        let places = match config.max_per_listener {
            0 => Semaphore::MAX_PERMITS,
            max => max.min(Semaphore::MAX_PERMITS),
        };
        Self {
            places: Arc::new(Semaphore::new(places)),
            first_byte: Duration::from_millis(config.first_byte_timeout_ms),
            frame: Duration::from_millis(config.frame_timeout_ms),
            idle: Duration::from_millis(config.idle_timeout_ms),
            http2_keep_alive: Duration::from_millis(config.http2_keep_alive_interval_ms),
            http2_max_streams: config.http2_max_concurrent_streams,
            http1_only: false,
            most: places,
        }
    }

    /// How much of the cap is taken, from 0 to 1.
    pub(crate) fn taken(&self) -> f64 {
        let free = self.places.available_permits();
        #[expect(clippy::cast_precision_loss, reason = "a share for a gauge")]
        let free = free as f64 / self.most.max(1) as f64;
        1.0 - free
    }

    /// A place under the cap until it drops, `None` when the listener holds its most.
    fn slot(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.places).try_acquire_owned().ok()
    }
}

/// Requests in flight on one HTTP connection, and when the last one ended.
#[derive(Default)]
struct Activity {
    in_flight: AtomicUsize,
    /// Requests whose headers have all arrived.
    begun: AtomicUsize,
    last: parking_lot::Mutex<Option<tokio::time::Instant>>,
}

impl Activity {
    fn begin(self: &Arc<Self>) -> InFlight {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        self.begun.fetch_add(1, Ordering::AcqRel);
        InFlight(Arc::clone(self))
    }

    /// Whether the connection has had no request in flight for `idle`,
    /// counted from `opened` until its first request ends.
    fn idle_since(&self, opened: tokio::time::Instant, idle: Duration) -> bool {
        self.in_flight.load(Ordering::Acquire) == 0
            && self.last.lock().unwrap_or(opened).elapsed() >= idle
    }
}

/// One request in flight, until its response is ready or it is dropped.
struct InFlight(Arc<Activity>);

impl Drop for InFlight {
    fn drop(&mut self) {
        *self.0.last.lock() = Some(tokio::time::Instant::now());
        self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Serve one HTTP connection on `stream` until it ends, closing it gracefully at
/// shutdown or once it has had no request in flight for the idle timeout, and
/// outright when the peer has not let the graceful close finish by the next check.
pub(crate) async fn serve_connection<S>(
    stream: S,
    app: Router,
    peer_addr: SocketAddr,
    accept: &Accept,
    shutdown: &CancellationToken,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let activity = Arc::new(Activity::default());
    let clocked = HeaderClock::new(stream, Arc::clone(&activity));
    let io = hyper_util::rt::TokioIo::new(clocked);
    let service = connection_service(app, peer_addr, Arc::clone(&activity));
    let builder = hardened_http_builder(&accept.limits);
    // One that takes upgrades ignores `http1_only`.
    let conn = builder.serve_connection(io, service);
    tokio::pin!(conn);

    let idle = accept.limits.idle;
    let opened = tokio::time::Instant::now();
    let mut check =
        tokio::time::interval((idle / IDLE_CHECKS_PER_TIMEOUT).max(Duration::from_millis(1)));
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut closing = false;
    let mut stopping = false;
    loop {
        tokio::select! {
            // The request in flight is answered before the connection closes.
            () = shutdown.cancelled(), if !stopping => {
                conn.as_mut().graceful_shutdown();
                stopping = true;
            }
            result = conn.as_mut() => {
                if let Err(e) = result {
                    debug!(peer = %peer_addr, error = %e, "Connection error");
                }
                return;
            }
            _ = check.tick(), if !stopping => {
                // A peer that does not finish the graceful close is dropped a check later.
                if closing {
                    return;
                }
                if activity.idle_since(opened, idle) {
                    accept.metrics.inc_connection_closed(accept.transport, "idle");
                    conn.as_mut().graceful_shutdown();
                    closing = true;
                }
            }
        }
    }
}

/// Apply the server-wide admission limits: the global concurrency cap and the
/// per-IP GCRA rate limit, behind the layer that attributes each request to
/// its client.
///
/// Outermost layers, added last so they wrap every route on the router,
/// including ones merged in after the ingest routes' own middleware. Every HTTP
/// listener calls this -- ingest, the webhook's own listener, Splunk HEC,
/// Prometheus remote write and OTLP HTTP -- so none of them bypasses a limit
/// `server.*` reads as covering the whole ingest surface.
///
/// Each call builds its own governor, so the per-IP budget is per listener: a
/// client saturating HEC does not consume the OTLP budget for the same IP. The
/// key is the TCP peer, or the client a `server.trusted_proxies` peer names.
///
/// `requests_per_second` is a rate, and the governor is configured by the
/// interval between replenishments -- see [`replenish_period`].
///
/// The governor holds one entry per client key it has seen, so every
/// [`RATE_LIMIT_PRUNE_INTERVAL`] it drops the keys whose budget has refilled.
///
/// Each 429 the rate limit answers counts on `metrics` under `transport`.
pub(crate) fn apply_server_limits(
    app: Router,
    server: &crate::config::ServerConfig,
    metrics: Arc<Metrics>,
    transport: &'static str,
) -> Result<Router> {
    limit_server(app, server, metrics, transport, RATE_LIMIT_PRUNE_INTERVAL).map(|(app, _)| app)
}

/// How many client keys a listener's rate limiter holds; 0 with rate limiting off.
type RateLimitKeys = Box<dyn Fn() -> usize + Send + Sync>;

/// [`apply_server_limits`], pruning the rate limiter every `prune_every`.
fn limit_server(
    mut app: Router,
    server: &crate::config::ServerConfig,
    metrics: Arc<Metrics>,
    transport: &'static str,
    prune_every: Duration,
) -> Result<(Router, RateLimitKeys)> {
    let mut keys: RateLimitKeys = Box::new(|| 0);
    let proxies = TrustedProxies::parse(&server.trusted_proxies)
        .map_err(|e| Error::Config(format!("server.trusted_proxies: {e}")))?;

    // Concurrency limit (0 = unlimited). A request past it is answered at once,
    // since the limit alone queues it with no bound on the wait.
    if server.max_concurrent_requests > 0 {
        let shed = metrics.clone();
        app = app.layer(
            tower::ServiceBuilder::new()
                .layer(HandleErrorLayer::new(move |_: BoxError| {
                    let metrics = shed.clone();
                    async move {
                        metrics.record_backpressure();
                        crate::error::unavailable_response("too many requests in flight")
                    }
                }))
                .layer(LoadShedLayer::new())
                .layer(GlobalConcurrencyLimitLayer::new(
                    server.max_concurrent_requests,
                )),
        );
    }

    // Per-IP rate limiting via GCRA (tower-governor), keyed on the ClientIp
    // the attribution layer below sets.
    let rate_limit_config = &server.rate_limit;
    if rate_limit_config.enabled {
        let period = replenish_period(rate_limit_config.requests_per_second).ok_or_else(|| {
            Error::Config(format!(
                "server.rate_limit.requests_per_second is {}, which has no replenish \
                 period -- it must be between 1 and {NANOS_PER_SECOND}",
                rate_limit_config.requests_per_second
            ))
        })?;
        let governor_conf = GovernorConfigBuilder::default()
            .period(period)
            .burst_size(rate_limit_config.burst)
            .key_extractor(ClientIpKey)
            .finish()
            .ok_or_else(|| Error::Config("invalid rate_limit configuration".into()))?;

        let limiter = Arc::downgrade(governor_conf.limiter());
        spawn_pruner(limiter.clone(), prune_every, |limiter| {
            limiter.retain_recent();
            limiter.shrink_to_fit();
        });
        keys = Box::new(move || limiter.upgrade().map_or(0, |limiter| limiter.len()));

        // The governor answers before any inner layer runs, so its refusals are counted here.
        app = app.layer(GovernorLayer::new(governor_conf).error_handler(
            move |err: GovernorError| {
                if matches!(err, GovernorError::TooManyRequests { .. }) {
                    metrics.inc_rate_limited(transport);
                }
                Response::from(err)
            },
        ));
        info!(
            rps = rate_limit_config.requests_per_second,
            burst = rate_limit_config.burst,
            period_ms = period.as_secs_f64() * 1000.0,
            trusted_proxies = server.trusted_proxies.len(),
            "Per-IP rate limiting enabled"
        );
    }

    // Outermost, so the rate limiter and the auth middleware read one attribution.
    app = app.layer(middleware::from_fn_with_state(proxies, attribute_client));

    Ok((app, keys))
}

/// Run `prune` against `limiter` every `interval`, until the last handle to it drops.
fn spawn_pruner<T: Send + Sync + 'static>(limiter: Weak<T>, interval: Duration, prune: fn(&T)) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tick.tick().await;
            let Some(limiter) = limiter.upgrade() else {
                break;
            };
            prune(&limiter);
        }
    });
}

/// The interval after which the governor replenishes one request of the quota.
///
/// `GovernorConfigBuilder` is configured by that interval, not by a rate:
/// `per_second(n)` sets the period to n SECONDS, which is one request every n
/// seconds. A sustained rate of n requests per second is its reciprocal, so the
/// period is derived here rather than handed to a setter that reads the rate as
/// an interval.
///
/// `None` for a rate with no usable period: zero has none, and a rate finer than
/// one request per nanosecond rounds down to none.
fn replenish_period(requests_per_second: u64) -> Option<Duration> {
    let nanos = NANOS_PER_SECOND.checked_div(requests_per_second)?;
    (nanos > 0).then(|| Duration::from_nanos(nanos))
}

/// Run HTTP server without TLS.
///
/// Uses hyper low-level APIs (instead of `axum::serve`) to gain control over
/// connection-level timeouts. This protects against slowloris attacks where
/// `axum::serve` has no native defence.
///
/// Every plaintext HTTP listener runs here rather than on `axum::serve`, so
/// each gets the accept-loop IP filter, the connection count, the request
/// header deadline, and the peer address each request is attributed from.
pub(crate) async fn run_plain_server(
    listener: TcpListener,
    app: Router,
    accept: Accept,
    shutdown: CancellationToken,
) -> Result<()> {
    let connections = Connections::default();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                info!("HTTP server stopping");
                break;
            }
            result = listener.accept() => {
                let (stream, peer_addr) = match result {
                    Ok(conn) => conn,
                    Err(e) => {
                        accept.failed(&e).await;
                        continue;
                    }
                };

                // IP filter and connection cap -- reject before any HTTP work
                let Some(open) = accept.admit(peer_addr) else {
                    drop(stream);
                    continue;
                };

                let app = app.clone();
                let shutdown = shutdown.clone();
                let accept = accept.clone();

                connections.spawn(async move {
                    let _open = open;
                    if !accept.first_byte(&stream, &shutdown).await {
                        return;
                    }
                    serve_connection(stream, app, peer_addr, &accept, &shutdown).await;
                });
            }
        }
    }

    drop(listener);
    connections.drain(accept.transport).await;

    info!("HTTP server stopped");
    Ok(())
}

/// The router as a hyper service for one connection, with the peer address
/// on every request (the rate limiter refuses a request that carries none),
/// and each request counted in flight on `activity` until its response is ready.
fn connection_service(
    app: Router,
    peer_addr: SocketAddr,
    activity: Arc<Activity>,
) -> hyper_util::service::TowerToHyperService<
    impl tower::Service<
        axum::extract::Request<hyper::body::Incoming>,
        Response = Response,
        Error = std::convert::Infallible,
        Future: Send + 'static,
    > + Clone
    + Send
    + 'static,
> {
    let addressed = tower::ServiceExt::map_request(
        app,
        move |mut request: axum::extract::Request<hyper::body::Incoming>| {
            request
                .extensions_mut()
                .insert(axum::extract::ConnectInfo(peer_addr));
            request
        },
    );
    hyper_util::service::TowerToHyperService::new(tower::ServiceExt::map_future(
        addressed,
        move |answer| {
            let in_flight = activity.begin();
            async move {
                let response = answer.await;
                drop(in_flight);
                response
            }
        },
    ))
}

/// Run HTTP server with TLS.
///
/// Each connection's handshake runs on `tls`, so a certificate it has reloaded
/// is served from the next connection.
pub(crate) async fn run_tls_server(
    listener: TcpListener,
    app: Router,
    tls: ServerTls,
    accept: Accept,
    shutdown: CancellationToken,
) -> Result<()> {
    let connections = Connections::default();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                info!("HTTP TLS server stopping");
                break;
            }
            result = listener.accept() => {
                let (stream, peer_addr) = match result {
                    Ok(conn) => conn,
                    Err(e) => {
                        accept.failed(&e).await;
                        continue;
                    }
                };

                // IP filter and connection cap -- reject before the TLS handshake
                let Some(open) = accept.admit(peer_addr) else {
                    drop(stream);
                    continue;
                };

                let tls = tls.clone();
                let app = app.clone();
                let shutdown = shutdown.clone();
                let accept = accept.clone();

                connections.spawn(async move {
                    let _open = open;
                    if !accept.first_byte(&stream, &shutdown).await {
                        return;
                    }
                    let secured = handshake(&tls, stream, peer_addr, &accept.metrics);
                    let Some(Some(tls_stream)) = shutdown.run_until_cancelled(secured).await else {
                        return;
                    };
                    serve_connection(tls_stream, app, peer_addr, &accept, &shutdown).await;
                });
            }
        }
    }

    drop(listener);
    connections.drain(accept.transport).await;

    info!("HTTP TLS server stopped");
    Ok(())
}

/// Main ingest endpoint handler (HOT PATH).
///
/// Receives JSON payloads, or XML bodies by `Content-Type`, validates them,
/// routes to destination, and responds with appropriate status codes.
///
/// Returns 503 with Retry-After header when the pipeline is not ready
/// (memory pressure, sink failure, shutdown). This gives clients a clear
/// backpressure signal to back off rather than accepting and dropping.
///
/// The success answer is a 200, because senders exist that take no other 2xx
/// but 201 and 204 as delivered. With `server.acknowledgements` on it waits
/// until every destination confirmed the records. A 503 then says they were
/// not confirmed, and some may still land, so a resend can duplicate them. With
/// it off, a 200 says the records were taken.
///
/// A record refused for good beside others that were taken is dead-lettered,
/// and the answer is still a 200. A 400 says none of the body was taken.
#[inline]
async fn ingest_handler(
    State(state): State<HttpState>,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<impl axum::response::IntoResponse, Error> {
    let ingest = Ingest::sent(principal_or_listener(
        principal.as_ref().map(|Extension(p)| p),
        TRANSPORT,
    ))
    .with_one_answer();
    let body_len = body.len();
    debug!(
        transport = "http",
        bytes = body_len,
        "HTTP ingest request received"
    );

    // Record metrics
    state.metrics.inc_requests_total("http");
    state.metrics.add_bytes_received("http", body_len as u64);

    // Note: Auth is validated in middleware layer (token_auth_middleware)
    // No additional validation here - middleware handles all auth modes

    if relay::block::concerns(&state.pipeline, ingest.principal(), &headers) {
        return relay::http::ingest(&state, ingest.principal(), &headers, body).await;
    }

    // gzip is undone, any other encoding is refused: compressed bytes would
    // otherwise be stored as the event.
    let body = match content_encoding::decode_here(&headers, body, state.max_body_size) {
        Ok(decoded) => decoded,
        Err(Unread::NoRoom(e)) => {
            count_refusal(&state.metrics, TRANSPORT, &e);
            return Err(e);
        }
        Err(Unread::Encoding(e)) => {
            e.count(&state.metrics, TRANSPORT);
            state.metrics.inc_requests_error("http");
            let answer = axum::Json(serde_json::json!({ "error": e.to_string() }));
            return Ok((e.status(), answer).into_response());
        }
    };

    // Process through pipeline (timed)
    let start = std::time::Instant::now();
    let is_xml = xml::is_xml_request(&headers);
    let autoparser = state.autoparse.as_ref().filter(|_| !opens_json(&body));
    let estimate = |body: &[u8]| match autoparser {
        _ if is_xml => estimate::xml_records(body, &state.xml),
        Some(_) => estimate::parsed_lines(body),
        None => estimate::batch_rows(body),
    };
    hold_parsed(&body, "batch", estimate)
        .inspect_err(|e| count_refusal(&state.metrics, TRANSPORT, e))?;
    let batch = match autoparser {
        _ if is_xml => Some(xml::records(
            &body,
            &state.xml,
            MAX_BATCH_EVENTS,
            TRANSPORT,
            &state.metrics,
        )),
        Some(autoparser) => autoparse_lines(autoparser, &body),
        None => split_batch_body(&body),
    };
    let events = match &batch {
        Some(Ok(payloads)) => payloads.len(),
        _ => 1,
    };
    // A retryable failure is the answer over an earlier refusal, so the sender
    // resends rather than dropping the batch.
    let (accepted, result) = match batch {
        Some(Err(oversize)) => (0, Err(oversize)),
        Some(Ok(payloads)) => {
            drop(body);
            ingest_records(&state, payloads, &ingest).await
        }
        None => ingest_records(&state, vec![body], &ingest).await,
    };
    let elapsed = start.elapsed();
    state
        .metrics
        .record_request_duration("http", elapsed.as_secs_f64());

    match result {
        Ok(()) => {
            debug!(
                transport = "http",
                bytes = body_len,
                events,
                duration_us = elapsed.as_micros(),
                "HTTP ingest request accepted"
            );
            state.metrics.inc_requests_success("http");
            Ok(StatusCode::OK.into_response())
        }
        Err(e) => {
            debug!(
                transport = "http",
                bytes = body_len,
                events,
                accepted,
                duration_us = elapsed.as_micros(),
                error = %e,
                "HTTP ingest request failed"
            );
            state.metrics.inc_requests_error("http");
            Err(e)
        }
    }
}

/// Run one request's events from `ingest` through the pipeline: how many it
/// took, and the one error the answer reports.
async fn ingest_records(
    state: &HttpState,
    payloads: Vec<Bytes>,
    ingest: &Ingest,
) -> (usize, Result<()>) {
    let reserved = take_here(&state.pipeline);
    let outcome = state
        .pipeline
        .process_reserved(reserved, payloads, &state.acks, None, ingest)
        .await;
    state
        .metrics
        .add_records_dropped(TRANSPORT, DropReason::Rejected, outcome.dropped as u64);
    (outcome.accepted, outcome.into_error().map_or(Ok(()), Err))
}

/// Split a batched ingest body into one payload per event.
///
/// Covers the three shapes a single POST can carry more than one event in: a
/// top-level JSON array, an object of `events` alone, and newline-delimited
/// JSON. Returns None for a body that is one event, which takes the unsplit
/// path.
///
/// Bytes reach sonic-rs only as a `&str`, because from a byte slice it reads
/// keys and string values without checking they are UTF-8.
pub fn split_batch_body(body: &Bytes) -> Option<Result<Vec<Bytes>>> {
    split_json_array(body)
        .or_else(|| split_events_object(body))
        .or_else(|| split_ndjson(body))
}

/// Split `{"events":[{...},{...}]}` as the array it holds. `None` for an
/// object with another key, or with an element that is not an object.
fn split_events_object(body: &Bytes) -> Option<Result<Vec<Bytes>>> {
    let array = body.slice_ref(events_array(body)?);
    split_array(&array, |element| element.starts_with('{'))
}

/// What `events` holds where it opens as an array and `body` could be an
/// object of it alone. Anything after that array is in here too, so only a
/// parse says which.
pub(crate) fn events_array(body: &[u8]) -> Option<&[u8]> {
    let key = trim_json(body).strip_prefix(b"{")?.strip_suffix(b"}")?;
    let colon = trim_json(key).strip_prefix(br#""events""#)?;
    let array = trim_json(trim_json(colon).strip_prefix(b":")?);
    array.starts_with(b"[").then_some(array)
}

/// `text` without the whitespace JSON allows around a value.
fn trim_json(mut text: &[u8]) -> &[u8] {
    while let [b' ' | b'\t' | b'\n' | b'\r', rest @ ..]
    | [rest @ .., b' ' | b'\t' | b'\n' | b'\r'] = text
    {
        text = rest;
    }
    text
}

/// One payload per non-blank line of a text body: the line's fields as JSON
/// when a format takes it, else the line as it came, which the pipeline
/// refuses as not JSON. `None` for a blank body.
pub fn autoparse_lines(autoparser: &Autoparser, body: &Bytes) -> Option<Result<Vec<Bytes>>> {
    let mut payloads = Vec::new();
    let lines = body
        .split(|&b| b == b'\n')
        .map(<[u8]>::trim_ascii)
        .filter(|line| !line.is_empty());
    for line in lines {
        if payloads.len() == MAX_BATCH_EVENTS {
            return Some(Err(Error::Validation(format!(
                "batch exceeds {MAX_BATCH_EVENTS} events"
            ))));
        }
        let mut out = String::new();
        payloads.push(match autoparser.parse(line, Place::Whole, &mut out) {
            Some(_) => exact(out.into_bytes()),
            None => body.slice_ref(line),
        });
    }
    (!payloads.is_empty()).then_some(Ok(payloads))
}

/// Split a newline-delimited JSON body into one payload per line.
///
/// The deployment contract advertises NDJSON on this endpoint, but an
/// unsplit NDJSON body fails validation as a whole and lands in the DLQ, so
/// the client sees 200 and no data.
///
/// Splitting needs a rule that a pretty-printed single object cannot trip, whole
/// or broken: a body splits when it has more than one non-blank line and the
/// first of them that [`is_record`] holds for follows none left open
/// ([`is_closed`]). The pipeline then refuses a malformed line alone and keeps
/// the rest of the batch.
///
/// Each payload shares the body's buffer, so the body stays allocated until
/// the last event of the batch is dropped.
fn split_ndjson(body: &Bytes) -> Option<Result<Vec<Bytes>>> {
    let lines = || {
        body.split(|&b| b == b'\n')
            .map(<[u8]>::trim_ascii)
            .filter(|line| !line.is_empty())
    };
    lines().nth(1)?;
    let mut records = false;
    for (n, line) in lines().enumerate() {
        records = is_record(n == 0, line);
        if records || !is_closed(line) {
            break;
        }
    }
    if !records {
        return None;
    }
    let mut payloads = Vec::new();
    for line in lines() {
        // Checked per line, so a body of "1\n" repeated stops at the cap.
        if payloads.len() == MAX_BATCH_EVENTS {
            return Some(Err(Error::Validation(format!(
                "batch exceeds {MAX_BATCH_EVENTS} events"
            ))));
        }
        payloads.push(body.slice_ref(line));
    }
    Some(Ok(payloads))
}

/// Whether `line` is a record by itself: any JSON value on the first line, and
/// after that an object.
fn is_record(first: bool, line: &[u8]) -> bool {
    (first || line.starts_with(b"{")) && is_json(line)
}

/// Whether `line` leaves nothing open for the next to continue: it doesn't end
/// in `{`, `[`, `,` or `:`, and its unescaped quotes pair up.
fn is_closed(line: &[u8]) -> bool {
    let mut escaped = false;
    let mut in_string = false;
    for &byte in line {
        if !escaped && byte == b'"' {
            in_string = !in_string;
        }
        escaped = !escaped && byte == b'\\';
    }
    !in_string && !matches!(line.last(), Some(b'{' | b'[' | b',' | b':'))
}

/// Split a top-level JSON array body into one payload per element.
///
/// A batched POST carries `[{...},{...}]`; forwarded whole it becomes one
/// message holding an array, which downstream reads as a single event and
/// rejects. Returns None for anything that is not a well-formed array, which
/// stays a single event. Every other transport already splits before the
/// pipeline.
///
/// Each element keeps its original bytes, as a view into the body's buffer:
/// an integer wider than `u64` does not survive a parse to a value tree and
/// back.
///
/// `Some(Err(..))` is an array that exceeded `MAX_BATCH_EVENTS` and must be
/// rejected rather than forwarded whole.
pub fn split_json_array(body: &Bytes) -> Option<Result<Vec<Bytes>>> {
    split_array(body, |_| true)
}

/// [`split_json_array`], with `None` for an element `takes` turns down.
fn split_array(body: &Bytes, takes: impl Fn(&str) -> bool) -> Option<Result<Vec<Bytes>>> {
    if *body.iter().find(|b| !b.is_ascii_whitespace())? != b'[' {
        return None;
    }
    // Too deep to split stays whole, and the pipeline refuses it.
    if !json_depth_within(body, MAX_BATCH_DEPTH) {
        return None;
    }
    // The element iterator stops at the closing bracket, so anything trailing
    // it would be dropped silently; this rejects the whole body instead.
    let text: &str = std::str::from_utf8(body).ok()?;
    sonic_rs::from_str::<sonic_rs::LazyValue>(text).ok()?;
    // A &str input keeps every LazyValue borrowed from the body, which
    // slice_ref needs. A &Bytes input would copy it into a FastStr first.
    let mut payloads = Vec::new();
    for element in sonic_rs::to_array_iter(text) {
        let element = element.ok()?;
        if !takes(element.as_raw_str()) {
            return None;
        }
        if payloads.len() == MAX_BATCH_EVENTS {
            return Some(Err(Error::Validation(format!(
                "batch exceeds {MAX_BATCH_EVENTS} events"
            ))));
        }
        payloads.push(body.slice_ref(element.as_raw_str().as_bytes()));
    }
    Some(Ok(payloads))
}

/// Liveness probe handler.
async fn liveness_handler() -> &'static str {
    "OK"
}

/// Readiness probe handler: the same status as the kubelet's `/readyz` on the
/// metrics port. The 503 body names each handler that is down and nothing more:
/// this port is internet-facing and the probe is unauthenticated, so the error
/// text stays in the log.
async fn readiness_handler(State(state): State<HttpState>) -> Response {
    if state.pipeline.probe_ready() {
        return StatusCode::OK.into_response();
    }
    let listeners: Vec<serde_json::Value> = state
        .pipeline
        .failed_handlers()
        .into_iter()
        .map(|handler| serde_json::json!({ "handler": handler }))
        .collect();
    let body = serde_json::json!({ "status": "not_ready", "listeners": listeners });
    (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AcceptedHeader, AuthConfig, BearerConfig};
    use crate::server::tls::tests::Localhost;
    use crate::validation::depth::MAX_PARSE_DEPTH;
    use scalo::transport::AcknowledgementsConfig;

    /// POST one record to `/ingest` on a receiver whose only destination is a
    /// Kafka broker nothing reaches, and return the answer.
    async fn ingest_with_an_unreachable_broker(
        acknowledgements: AcknowledgementsConfig,
    ) -> axum::response::Response {
        let mut config = crate::config::test_config();
        config.kafka.brokers = vec!["192.0.2.1:9092".to_string()];
        // A local timeout, so the failed delivery report lands in a second.
        config
            .kafka
            .librdkafka_overrides
            .insert("message.timeout.ms".to_string(), "1000".to_string());
        config.server.acknowledgements = acknowledgements;
        let pipeline = Arc::new(
            PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
                .await
                .unwrap(),
        );
        let state = HttpState {
            acks: pipeline.acks(
                "http",
                acknowledgements,
                Some(Duration::from_millis(config.server.request_timeout_ms)),
            ),
            pipeline,
            metrics: Arc::new(Metrics::default()),
            auth: AuthState::new(config.server.auth.clone()),
            ip_filter: IpFilter::from_config(&config.server.ip_filter),
            max_body_size: config.server.max_body_size,
            xml: Arc::new(xml::reader(&config.server.xml, config.server.max_body_size)),
            autoparse: None,
        };
        let app = Router::new()
            .route("/ingest", post(ingest_handler))
            .with_state(state);
        let request = axum::http::Request::post("/ingest")
            .body(axum::body::Body::from(r#"{"a":1}"#))
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(20),
            tower::ServiceExt::oneshot(app, request),
        )
        .await
        .expect("answered inside the hold")
        .unwrap()
    }

    /// Held, a record Kafka never confirms is answered 503 with Retry-After,
    /// so the sender keeps it and resends.
    #[tokio::test]
    async fn a_held_ingest_answers_503_when_kafka_does_not_confirm() {
        let response = ingest_with_an_unreachable_broker(AcknowledgementsConfig::default()).await;

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some(crate::error::RETRY_AFTER_SECS.to_string().as_str())
        );
    }

    /// A request held on a destination that never answers is answered 503
    /// with Retry-After at shutdown, not cut off with its connection.
    #[tokio::test]
    async fn a_request_held_at_shutdown_is_answered_503() {
        for scheme in ["http", "https"] {
            let shutdown = CancellationToken::new();
            let acknowledgements = AcknowledgementsConfig::default();
            let serving = ingest_server(&shutdown, acknowledgements, scheme == "https").await;
            let client = reqwest::Client::builder()
                .tls_danger_accept_invalid_certs(true)
                .build()
                .unwrap();
            let url = format!("{scheme}://{}/ingest", serving.addr);
            let request = tokio::spawn(client.post(url).body(r#"{"a":1}"#).send());
            let taken = async {
                while serving.accept.metrics.get_requests_total() == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(30), taken)
                .await
                .expect("the handler has the request");
            assert!(!request.is_finished(), "{scheme}: answered before shutdown");
            shutdown.cancel();

            let response = request
                .await
                .unwrap()
                .expect("an answer, not a dropped connection");
            assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
            assert!(response.headers().contains_key("retry-after"));
            serving.task.await.unwrap().unwrap();
        }
    }

    /// A server for `ingest_handler`, and what a test watches on it.
    struct Serving {
        task: tokio::task::JoinHandle<Result<()>>,
        accept: Accept,
        addr: std::net::SocketAddr,
        /// Told of each request once its headers are read.
        begun: Arc<tokio::sync::Notify>,
        _localhost: Localhost,
    }

    async fn ingest_server(
        shutdown: &CancellationToken,
        acknowledgements: AcknowledgementsConfig,
        secure: bool,
    ) -> Serving {
        let mut config = crate::config::test_config();
        config.kafka.brokers = vec!["192.0.2.1:9092".to_string()];
        config.server.acknowledgements = acknowledgements;
        let pipeline = Arc::new(
            PipelineState::new(SharedConfig::new(config.clone()), shutdown.clone())
                .await
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let metrics = Arc::new(Metrics::default());
        let accept = Accept {
            ip_filter: IpFilter::from_config(&config.server.ip_filter),
            metrics: Arc::clone(&metrics),
            transport: TRANSPORT,
            limits: ConnectionLimits::new(&config.server.connections),
        };
        let state = HttpState {
            acks: pipeline.acks("http", config.server.acknowledgements, None),
            pipeline,
            metrics,
            auth: AuthState::new(config.server.auth.clone()),
            ip_filter: IpFilter::from_config(&config.server.ip_filter),
            max_body_size: config.server.max_body_size,
            xml: Arc::new(xml::reader(&config.server.xml, config.server.max_body_size)),
            autoparse: None,
        };
        let begun = Arc::new(tokio::sync::Notify::new());
        let tell = Arc::clone(&begun);
        let app = Router::new()
            .route("/ingest", post(ingest_handler))
            .with_state(state)
            .layer(middleware::from_fn(
                move |request: axum::extract::Request, next: middleware::Next| {
                    tell.notify_one();
                    next.run(request)
                },
            ));
        let localhost = Localhost::new();
        let (accepting, stop) = (accept.clone(), shutdown.clone());
        let task = if secure {
            let (tls, connections) = (localhost.block(), &config.server.connections);
            let tls = load_server_tls(&tls, connections, ServerTlsOptions::default())
                .await
                .unwrap()
                .unwrap();
            tokio::spawn(run_tls_server(listener, app, tls, accepting, stop))
        } else {
            tokio::spawn(run_plain_server(listener, app, accepting, stop))
        };
        Serving {
            task,
            accept,
            addr,
            begun,
            _localhost: localhost,
        }
    }

    /// A request still sending its body when the drain ends is cut off with
    /// its connection: it is never accepted after the server returned.
    #[tokio::test]
    async fn a_slow_body_at_shutdown_is_not_accepted_after_the_server_returns() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let shutdown = CancellationToken::new();
        let serving = ingest_server(&shutdown, AcknowledgementsConfig::new(false), false).await;
        let places = Arc::clone(&serving.accept.limits.places);
        let free = places.available_permits();
        let mut client = TcpStream::connect(serving.addr).await.unwrap();
        client
            .write_all(b"POST /ingest HTTP/1.1\r\nhost: x\r\ncontent-length: 7\r\n\r\n{\"a\"")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), serving.begun.notified())
            .await
            .expect("the server is reading the body");
        shutdown.cancel();
        serving.task.await.unwrap().unwrap();
        assert_eq!(places.available_permits(), free, "a task is left");

        // The connection may be gone already, so neither call has to work.
        let _ = client.write_all(b":1}").await;
        let mut answer = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut answer)).await;
        let answer = String::from_utf8_lossy(&answer);
        assert!(!answer.starts_with("HTTP/1.1 2"), "accepted: {answer}");
    }

    /// A connection that has sent nothing does not hold the stop for the drain.
    #[tokio::test]
    async fn a_silent_connection_does_not_delay_the_stop() {
        let shutdown = CancellationToken::new();
        let serving = ingest_server(&shutdown, AcknowledgementsConfig::new(false), false).await;
        let places = Arc::clone(&serving.accept.limits.places);
        let free = places.available_permits();
        let _silent = TcpStream::connect(serving.addr).await.unwrap();
        while places.available_permits() == free {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        shutdown.cancel();

        tokio::time::timeout(crate::pipeline::acks::SHUTDOWN_HOLD, serving.task)
            .await
            .expect("stopped before the drain ran out")
            .unwrap()
            .unwrap();
    }

    /// With acknowledgements off the same record is answered 200 once queued.
    #[tokio::test]
    async fn an_ingest_at_enqueue_answers_200_before_kafka_confirms() {
        let response = ingest_with_an_unreachable_broker(AcknowledgementsConfig::new(false)).await;

        assert_eq!(response.status(), StatusCode::OK);
    }

    fn split_ok(body: &Bytes) -> Vec<Bytes> {
        let payloads = split_json_array(body)
            .expect("an array body splits")
            .expect("within the batch cap");
        assert_shares_body(body, &payloads);
        payloads
    }

    fn batch_ok(body: &Bytes) -> Vec<Bytes> {
        let payloads = split_batch_body(body)
            .expect("a batched body splits")
            .expect("within the batch cap");
        assert_shares_body(body, &payloads);
        payloads
    }

    /// Every payload is a view into the body's buffer, never a copy.
    fn assert_shares_body(body: &Bytes, payloads: &[Bytes]) {
        let body = body.as_ptr_range();
        for payload in payloads {
            let part = payload.as_ptr_range();
            assert!(
                body.start <= part.start && part.end <= body.end,
                "payload copied out of the body"
            );
        }
    }

    #[test]
    fn an_ndjson_body_becomes_one_event_per_line() {
        let body = Bytes::from("{\"a\":1}\n{\"a\":2}\n{\"a\":3}");
        let payloads = batch_ok(&body);
        assert_eq!(payloads.len(), 3);
        assert_eq!(payloads[0], Bytes::from(r#"{"a":1}"#));
        assert_eq!(payloads[2], Bytes::from(r#"{"a":3}"#));
    }

    #[test]
    fn ndjson_blank_and_crlf_lines_do_not_become_events() {
        let body = Bytes::from("{\"a\":1}\r\n\r\n{\"a\":2}\n\n");
        let payloads = batch_ok(&body);
        assert_eq!(payloads.len(), 2);
        assert_eq!(payloads[0], Bytes::from(r#"{"a":1}"#));
        assert_eq!(payloads[1], Bytes::from(r#"{"a":2}"#));
    }

    #[test]
    fn a_pretty_printed_object_is_not_shredded_into_lines() {
        // Its first line is not a complete JSON value, which is what keeps a
        // multi-line single object off the NDJSON path.
        for body in [
            "{\n  \"a\": 1,\n  \"b\": 2\n}",
            "{\n\"a\": [\n{\"b\":1},\n{\"b\":2}\n],\n\"c\":\n{\"d\":3}\n}",
            // Cut short, so no part of it is a record either.
            "{\n\"a\": [\n{\"b\":1},\n{\"b\":2}\n",
            "[\n{\"b\":1}\n",
            // A record below a line left open is part of what holds it, even
            // after a later line that could be a record.
            "{\n\"items\": [\n{\"b\":1}\n]\n}\n{\"c\":2}",
            "{\n\"a\": [\n{\"b\":1}\n{\"b\":2}\n]\n}",
            "{\"msg\":\"x\n{\"y\":1}\nz\"}",
        ] {
            assert!(split_batch_body(&Bytes::from(body)).is_none(), "{body}");
        }
    }

    #[test]
    fn a_malformed_ndjson_line_still_splits_for_per_event_validation() {
        let nested = MAX_PARSE_DEPTH + 1;
        let deep = format!("{}{}", "[".repeat(nested), "]".repeat(nested));
        for bad in ["not json", "{\"a\":1", "{\"a\":1}{\"b\":2}", deep.as_str()] {
            let first = format!("{bad}\n{bad}\n{{\"a\":2}}");
            let later = format!("{{\"a\":1}}\n{bad}\n{{\"a\":2}}");
            for (body, at) in [(first, 0), (later, 1)] {
                let payloads = batch_ok(&Bytes::from(body));
                assert_eq!(payloads.len(), 3, "{bad:.20} at {at}");
                assert_eq!(payloads[at], bad.as_bytes(), "{bad:.20} at {at}");
            }
        }
    }

    #[test]
    fn bytes_that_are_not_utf8_never_reach_sonic_rs() {
        // What sonic-rs parses to decide on a split must be UTF-8.
        let unsplit: [&[u8]; 2] = [
            b"{\"a\xFF\":1}\n{\"b\xFF\":2}",
            b"[{\"a\xFF\":1},{\"b\":2}]",
        ];
        for body in unsplit {
            assert!(
                split_batch_body(&Bytes::from_static(body)).is_none(),
                "{body:?} was split"
            );
        }
        // A line beside a good one is only sliced, and per-event validation
        // refuses it alone.
        for body in [b"{\"a\":1}\n{\"b\xFF\":2}", b"{\"a\xFF\":1}\n{\"b\":2}"] {
            assert_eq!(batch_ok(&Bytes::from_static(body)).len(), 2);
        }
    }

    #[test]
    fn a_single_line_object_takes_the_unsplit_path() {
        assert!(split_batch_body(&Bytes::from(r#"{"a":1}"#)).is_none());
        assert!(split_batch_body(&Bytes::from("{\"a\":1}\n")).is_none());
    }

    #[test]
    fn ndjson_over_the_cap_is_rejected() {
        let body = Bytes::from(vec!["1"; MAX_BATCH_EVENTS + 1].join("\n"));
        let err = split_batch_body(&body)
            .expect("still a batch")
            .expect_err("over the cap");
        assert!(matches!(err, Error::Validation(_)), "{err}");
    }

    #[test]
    fn a_json_array_body_splits_into_one_payload_per_element() {
        let body = Bytes::from(r#"[{"a":1},{"a":2},{"a":3}]"#);
        let payloads = split_ok(&body);
        assert_eq!(payloads.len(), 3);
        assert_eq!(payloads[0], Bytes::from(r#"{"a":1}"#));
        assert_eq!(payloads[2], Bytes::from(r#"{"a":3}"#));
    }

    /// An object of `events` alone splits as the array it holds, each member as
    /// sent, and any other object stays one event. Each row: the body and the
    /// events it holds.
    #[test]
    fn an_object_of_events_alone_splits_as_its_array() {
        let rows: [(&str, Option<&[&str]>); 21] = [
            (
                r#"{"events":[{"a":1},{"a":2}]}"#,
                Some(&[r#"{"a":1}"#, r#"{"a":2}"#]),
            ),
            (
                " {\n \"events\" :\t[ { \"a\": 1.0 } , {\"b\":[{}]} ]\r\n}\n",
                Some(&["{ \"a\": 1.0 }", r#"{"b":[{}]}"#]),
            ),
            (
                r#"{"events":[{"id":123456789012345678901234,"a":1,"a":2}]}"#,
                Some(&[r#"{"id":123456789012345678901234,"a":1,"a":2}"#]),
            ),
            (
                r#"{"events":[{"events":[{"a":1}]}]}"#,
                Some(&[r#"{"events":[{"a":1}]}"#]),
            ),
            (r#"{"events":[]}"#, Some(&[])),
            // Another key, on either side.
            (r#"{"events":[{"a":1}],"host":"x"}"#, None),
            (r#"{"host":"x","events":[{"a":1}]}"#, None),
            (r#"{"events":[{"a":1}],"events":[{"a":2}]}"#, None),
            (r#"{"event":[{"a":1}]}"#, None),
            (r#"{"Events":[{"a":1}]}"#, None),
            // Not an array.
            (r#"{"events":{"a":[1]}}"#, None),
            (r#"{"events":null}"#, None),
            (r#"{"events":"[]"}"#, None),
            // A member that is not an object.
            (r#"{"events":[{"a":1},2]}"#, None),
            (r#"{"events":[[{"a":1}]]}"#, None),
            (r#"{"events":["{}"]}"#, None),
            // Not JSON.
            (r#"{"events":[{"a":1},]}"#, None),
            (r#"{"events":[{"a":1}]"#, None),
            (r#"{"events":[{"a":1}]}}"#, None),
            ("\u{c}{\"events\":[{\"a\":1}]}", None),
            // Each line is an event.
            (
                "{\"events\":[{\"a\":1}]}\n{\"b\":2}",
                Some(&[r#"{"events":[{"a":1}]}"#, r#"{"b":2}"#]),
            ),
        ];
        for (body, events) in rows {
            let body = Bytes::from(body);
            let split = split_batch_body(&body).map(|split| split.expect("within the batch cap"));
            assert_shares_body(&body, split.as_deref().unwrap_or_default());
            let events: Option<Vec<Bytes>> =
                events.map(|events| events.iter().map(|e| Bytes::from(*e)).collect());
            assert_eq!(split, events, "{body:?}");
        }
    }

    /// The array's own limits hold inside `events`: the count, and the nesting
    /// each member may have.
    #[test]
    fn an_object_of_events_is_held_to_the_limits_of_an_array() {
        let count = |events| {
            Bytes::from(format!(
                r#"{{"events":[{}]}}"#,
                vec!["{}"; events].join(",")
            ))
        };
        assert_eq!(batch_ok(&count(MAX_BATCH_EVENTS)).len(), MAX_BATCH_EVENTS);
        let over = split_batch_body(&count(MAX_BATCH_EVENTS + 1)).expect("still a batch");
        assert!(matches!(over, Err(Error::Validation(_))), "{over:?}");

        let nested = |depth| {
            let member = format!("{}{}", "{\"a\":".repeat(depth - 1) + "{", "}".repeat(depth));
            Bytes::from(format!(r#"{{"events":[{member}]}}"#))
        };
        assert_eq!(batch_ok(&nested(MAX_PARSE_DEPTH)).len(), 1);
        assert!(split_batch_body(&nested(MAX_PARSE_DEPTH + 1)).is_none());
    }

    #[test]
    fn leading_whitespace_does_not_hide_an_array() {
        let body = Bytes::from("  \n\t[{\"a\":1}]");
        assert_eq!(split_ok(&body).len(), 1);
    }

    #[test]
    fn a_single_object_stays_one_event() {
        let body = Bytes::from(r#"{"a":1}"#);
        assert!(split_json_array(&body).is_none());
    }

    #[test]
    fn a_non_json_body_stays_one_event() {
        assert!(split_json_array(&Bytes::from("not json at all")).is_none());
        assert!(split_json_array(&Bytes::from("")).is_none());
    }

    #[test]
    fn a_malformed_array_is_not_split_and_is_left_to_validation() {
        let body = Bytes::from(r#"[{"a":1},"#);
        assert!(split_json_array(&body).is_none());
    }

    #[test]
    fn an_element_reaches_kafka_byte_identical_to_the_same_object_posted_alone() {
        // Each case reaches the destination untouched when posted alone, so it
        // must survive batching too.
        let cases = [
            r#"{"id":123456789012345678901234}"#,
            r#"{"a":"A"}"#,
            r#"{"a":1,"a":2}"#,
            r#"{"a":1.0,"b":1e2}"#,
        ];
        for object in cases {
            let body = Bytes::from(format!("[{object}]"));
            let payloads = split_ok(&body);
            assert_eq!(payloads.len(), 1);
            assert_eq!(
                payloads[0],
                Bytes::from(object),
                "batching rewrote the element"
            );
        }
    }

    #[test]
    fn an_empty_array_carries_no_events() {
        assert_eq!(split_ok(&Bytes::from("[]")), [] as [bytes::Bytes; 0]);
    }

    #[test]
    fn an_array_at_the_cap_still_splits() {
        let body = Bytes::from(format!("[{}]", vec!["1"; MAX_BATCH_EVENTS].join(",")));
        assert_eq!(split_ok(&body).len(), MAX_BATCH_EVENTS);
    }

    #[test]
    fn an_array_over_the_cap_is_rejected_rather_than_forwarded_whole() {
        // Without the cap a body of two-byte elements allocates a vector many
        // times the body size, which max_body_size does not bound.
        let body = Bytes::from(format!("[{}]", vec!["1"; MAX_BATCH_EVENTS + 1].join(",")));
        let err = split_json_array(&body)
            .expect("still an array")
            .expect_err("over the cap");
        assert!(
            matches!(err, Error::Validation(_)),
            "an oversize batch must be a client error: {err}"
        );
    }

    #[test]
    fn trailing_content_after_the_array_is_not_split() {
        let body = Bytes::from(r#"[{"a":1}] and then some"#);
        assert!(split_json_array(&body).is_none());
    }

    #[test]
    fn nested_arrays_split_only_at_the_top_level() {
        let body = Bytes::from(r#"[[1,2],{"a":[3]}]"#);
        let payloads = split_ok(&body);
        assert_eq!(payloads.len(), 2);
        assert_eq!(payloads[0], Bytes::from("[1,2]"));
        assert_eq!(payloads[1], Bytes::from(r#"{"a":[3]}"#));
    }

    fn test_auth_config() -> AuthConfig {
        AuthConfig {
            mode: AuthMode::None,
            accepted_headers: vec![AcceptedHeader {
                name: "x-api-key".to_string(),
                values: vec!["test".into()],
            }],
            bearer: BearerConfig::default(),
            header_name: String::new(),
            header_values: Vec::new(),
        }
    }

    #[test]
    fn test_http_state_clone() {
        // Verify HttpState can be cloned (required for axum)
        let auth = AuthState::new(test_auth_config());
        let auth2 = auth.clone();
        assert_eq!(auth.current().config.mode, auth2.current().config.mode);
    }

    #[test]
    fn the_replenish_period_is_the_reciprocal_of_the_rate() {
        // The trap this guards: the builder's per_second(n) sets the period to
        // n SECONDS, so a rate handed straight to it delivers one request every
        // n seconds -- n squared times tighter than asked. At the documented
        // default of 100 the period is 10ms, not 100s.
        assert_eq!(replenish_period(100), Some(Duration::from_millis(10)));
        assert_eq!(replenish_period(4), Some(Duration::from_millis(250)));
        assert_eq!(replenish_period(1000), Some(Duration::from_millis(1)));
    }

    #[test]
    fn a_rate_of_one_is_the_one_value_a_period_and_a_rate_agree_on() {
        // The single rate where the two readings coincide, so a test set here
        // cannot tell them apart.
        assert_eq!(replenish_period(1), Some(Duration::from_secs(1)));
    }

    /// A GET on `/` from `peer`, as `connection_service` hands it to the router,
    /// carrying `forwarded_for` when given.
    fn request_from(
        peer: [u8; 4],
        forwarded_for: Option<&str>,
    ) -> axum::http::Request<axum::body::Body> {
        let mut request = axum::http::Request::get("/");
        if let Some(value) = forwarded_for {
            request = request.header("x-forwarded-for", value);
        }
        let mut request = request.body(axum::body::Body::empty()).unwrap();
        request
            .extensions_mut()
            .insert(axum::extract::ConnectInfo(SocketAddr::from((peer, 40_000))));
        request
    }

    async fn status_of(app: &Router, request: axum::http::Request<axum::body::Body>) -> StatusCode {
        tower::ServiceExt::oneshot(app.clone(), request)
            .await
            .unwrap()
            .status()
    }

    /// Send one request per client through `app`, each from its own peer address.
    async fn one_request_per_client(app: &Router, clients: u8) {
        for client in 0..clients {
            let request = request_from([198, 51, 100, client], None);
            assert_eq!(status_of(app, request).await, StatusCode::OK);
        }
    }

    /// A rate limit of one request a second with no burst above it.
    fn one_per_second(trusted_proxies: &[&str]) -> crate::config::ServerConfig {
        crate::config::ServerConfig {
            max_concurrent_requests: 0,
            rate_limit: crate::config::RateLimitConfig {
                enabled: true,
                requests_per_second: 1,
                burst: 1,
            },
            trusted_proxies: trusted_proxies.iter().map(ToString::to_string).collect(),
            ..Default::default()
        }
    }

    fn limited(server: &crate::config::ServerConfig) -> Router {
        let routes = Router::new().route("/", get(|| async { "ok" }));
        limit_server(
            routes,
            server,
            Arc::new(Metrics::default()),
            TRANSPORT,
            RATE_LIMIT_PRUNE_INTERVAL,
        )
        .unwrap()
        .0
    }

    /// A client that writes a new `X-Forwarded-For` on every request still
    /// spends its own peer's budget.
    #[tokio::test]
    async fn a_forged_forwarding_header_does_not_buy_a_fresh_budget() {
        let app = limited(&one_per_second(&[]));
        let peer = [198, 51, 100, 7];

        let first = request_from(peer, Some("203.0.113.1"));
        assert_eq!(status_of(&app, first).await, StatusCode::OK);
        for victim in 2..6 {
            let forged = request_from(peer, Some(&format!("203.0.113.{victim}")));
            assert_eq!(
                status_of(&app, forged).await,
                StatusCode::TOO_MANY_REQUESTS,
                "a forged X-Forwarded-For picked a fresh bucket"
            );
        }
    }

    /// Through a trusted proxy each client has its own budget, and a client
    /// cannot spend another's by naming it left of the proxy's entry.
    #[tokio::test]
    async fn a_trusted_proxy_gives_each_client_its_own_budget() {
        let app = limited(&one_per_second(&["10.0.0.0/8"]));
        let proxy = [10, 0, 0, 5];

        for client in ["198.51.100.1", "198.51.100.2", "198.51.100.3"] {
            let request = request_from(proxy, Some(client));
            assert_eq!(status_of(&app, request).await, StatusCode::OK, "{client}");
        }
        let again = request_from(proxy, Some("198.51.100.1"));
        assert_eq!(status_of(&app, again).await, StatusCode::TOO_MANY_REQUESTS);

        let spend_another = request_from(proxy, Some("198.51.100.9, 198.51.100.2"));
        assert_eq!(
            status_of(&app, spend_another).await,
            StatusCode::TOO_MANY_REQUESTS,
            "the proxy appended 198.51.100.2, whose budget is spent"
        );
    }

    /// With no peer address there is no client to key on, and the request is refused.
    #[tokio::test]
    async fn a_request_with_no_peer_address_is_refused_by_the_rate_limit() {
        let app = limited(&one_per_second(&[]));
        let request = axum::http::Request::get("/")
            .header("x-forwarded-for", "198.51.100.7")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(
            status_of(&app, request).await,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn a_trusted_proxy_that_is_not_a_cidr_refuses_to_build_the_listener() {
        let routes = Router::new().route("/", get(|| async { "ok" }));
        let Err(err) = limit_server(
            routes,
            &one_per_second(&["not-a-cidr"]),
            Arc::new(Metrics::default()),
            TRANSPORT,
            RATE_LIMIT_PRUNE_INTERVAL,
        ) else {
            panic!("a listener built with an unparseable trusted proxy");
        };
        assert!(err.to_string().contains("server.trusted_proxies"), "{err}");
    }

    /// A client whose budget has refilled leaves the limiter's key map at the
    /// next prune, and nothing else removes it.
    #[tokio::test]
    async fn the_rate_limiter_forgets_clients_whose_budget_refilled() {
        let server = crate::config::ServerConfig {
            max_concurrent_requests: 0,
            // One request per millisecond, so a client's entry is stale 2 ms after it last sent.
            rate_limit: crate::config::RateLimitConfig {
                enabled: true,
                requests_per_second: 1_000,
                burst: 1,
            },
            ..Default::default()
        };
        let routes = || Router::new().route("/", get(|| async { "ok" }));

        let metrics = Arc::new(Metrics::default());
        let (unpruned, unpruned_keys) = limit_server(
            routes(),
            &server,
            metrics.clone(),
            TRANSPORT,
            Duration::from_secs(3_600),
        )
        .unwrap();
        let (pruned, pruned_keys) = limit_server(
            routes(),
            &server,
            metrics,
            TRANSPORT,
            Duration::from_millis(20),
        )
        .unwrap();
        one_request_per_client(&unpruned, 100).await;
        one_request_per_client(&pruned, 100).await;
        assert_eq!(unpruned_keys(), 100);

        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(
            unpruned_keys(),
            100,
            "a stale client stays in the map until a prune removes it"
        );
        assert_eq!(pruned_keys(), 0, "every stale client was pruned");
    }

    /// With rate limiting off there is no limiter, and nothing to count.
    #[tokio::test]
    async fn no_rate_limit_holds_no_client_keys() {
        let server = crate::config::ServerConfig::default();
        assert!(!server.rate_limit.enabled);
        let routes = Router::new().route("/", get(|| async { "ok" }));
        let (app, keys) = limit_server(
            routes,
            &server,
            Arc::new(Metrics::default()),
            TRANSPORT,
            RATE_LIMIT_PRUNE_INTERVAL,
        )
        .unwrap();
        one_request_per_client(&app, 3).await;
        assert_eq!(keys(), 0);
    }

    /// Every 429 the rate limit answers is counted, and a request it lets
    /// through is not.
    #[tokio::test(flavor = "current_thread")]
    async fn every_429_the_rate_limit_answers_is_counted() {
        let totals = crate::metrics::testing::CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let server = crate::config::ServerConfig {
            max_concurrent_requests: 0,
            // One request a second per client, so the three sent straight after the first are refused.
            rate_limit: crate::config::RateLimitConfig {
                enabled: true,
                requests_per_second: 1,
                burst: 1,
            },
            ..Default::default()
        };
        let metrics = Arc::new(Metrics::default());
        let routes = Router::new().route("/", get(|| async { "ok" }));
        let (app, _keys) = limit_server(
            routes,
            &server,
            metrics.clone(),
            "splunk_hec",
            RATE_LIMIT_PRUNE_INTERVAL,
        )
        .unwrap();

        let mut statuses = Vec::new();
        for _ in 0..4 {
            statuses.push(status_of(&app, request_from([198, 51, 100, 7], None)).await);
        }

        assert_eq!(
            statuses,
            [
                StatusCode::OK,
                StatusCode::TOO_MANY_REQUESTS,
                StatusCode::TOO_MANY_REQUESTS,
                StatusCode::TOO_MANY_REQUESTS,
            ]
        );
        assert_eq!(metrics.get_rate_limited_total(), 3);
        assert_eq!(totals.total("receiver_rate_limited_total"), 3);
    }

    /// A mode with a certificate half builds only over a handshake that
    /// requires a client certificate. Every other mode builds over either.
    #[tokio::test]
    async fn a_certificate_mode_needs_a_handshake_that_requires_one() {
        use Handshake::{AdmitsAnyClient, RequiresClientCertificate};
        let cases = [
            (AuthMode::Mtls, AdmitsAnyClient, false),
            (AuthMode::Both, AdmitsAnyClient, false),
            (AuthMode::Mtls, RequiresClientCertificate, true),
            (AuthMode::Both, RequiresClientCertificate, true),
            (AuthMode::Bearer, AdmitsAnyClient, true),
            (AuthMode::None, AdmitsAnyClient, true),
        ];
        for (mode, handshake, builds) in cases {
            let config = AuthConfig {
                mode,
                bearer: BearerConfig {
                    tokens: vec!["tok".into()],
                    ..BearerConfig::default()
                },
                ..AuthConfig::default()
            };
            let built = build_auth_state(&config, handshake, None).await;
            assert_eq!(built.is_ok(), builds, "{mode} over {handshake:?}");
        }
    }

    #[test]
    fn a_rate_with_no_usable_period_is_refused_rather_than_dividing_by_zero() {
        assert_eq!(replenish_period(0), None);
        assert_eq!(replenish_period(NANOS_PER_SECOND + 1), None);
        assert_eq!(
            replenish_period(NANOS_PER_SECOND),
            Some(Duration::from_nanos(1))
        );
    }
}
