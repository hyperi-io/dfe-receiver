// Project:   dfe-receiver
// File:      src/server/webhook/mod.rs
// Purpose:   Generic authenticated webhook intake (POST /webhook/{caller})
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Generic authenticated webhook intake.
//!
//! One route per declared caller, `POST /webhook/{caller}`, each with its own
//! secret, topic and body shape (see [`WebhookConfig`]). A record that passes
//! the caller's authentication and optional CEL filter is delivered to the
//! caller's topic through [`PipelineState::process_batch_to_topic`], which
//! stamps `_source` (the caller name) and `_timestamp_received` as it does a
//! routed record, and `_org_id` held to the orgs `ingest_bindings` binds the
//! caller to.
//!
//! With `webhook.bind_address` unset the routes are merged into the main
//! ingest listener by `server::http::run_server`, so they sit under its TLS,
//! IP filter, rate limit and concurrency cap while keeping their own body
//! limit and skipping its server-wide auth middleware. Set, the intake runs as
//! its own [`ProtocolHandler`] with the same accept loops the ingest listener
//! uses, so it inherits the slowloris hardening and the IP filter rather than
//! bypassing them.

pub mod auth;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, SystemTime};

use axum::body::Bytes;
use axum::extract::{FromRequest, Path, Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use rustc_hash::FxHashMap;
use scalo::tls::ServerTlsOptions;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::{Config, WebhookBody, WebhookCallerConfig, WebhookConfig};
use crate::error::{Error, Result, brief, unavailable_response};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::{Acks, BatchOutcome, PipelineState};
use crate::server::auth::record_auth_failure;
use crate::server::charged::{count_refusal, hold_parsed, take_here};
use crate::server::estimate;
use crate::server::http::{Accept, apply_request_limits, split_json_array};
use crate::server::json::Members;
use crate::server::listen::listen;
use crate::server::tls::load_server_tls;
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};
use crate::validation::depth::{self, MAX_BATCH_DEPTH, MAX_PARSE_DEPTH};
use crate::validation::is_json_object;

use self::auth::{AuthFailure, CallerAuth};

/// The transport label every webhook metric carries.
const TRANSPORT: &str = "webhook";

/// Webhook protocol handler on its own listener.
///
/// Built only when `webhook.bind_address` is set; the shared-listener case
/// never constructs one.
pub struct WebhookHandler {
    config: Config,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl WebhookHandler {
    /// Create the handler. `config` is the whole receiver config: the listener
    /// takes `webhook.*` for itself and `server.ip_filter`,
    /// `server.rate_limit` and `server.max_concurrent_requests` as its
    /// admission limits.
    pub fn new(config: Config, pipeline: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        Self {
            config,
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
impl ProtocolHandler for WebhookHandler {
    fn name(&self) -> &'static str {
        "webhook"
    }

    fn bind_address(&self) -> &str {
        self.config.webhook.bind_address.as_deref().unwrap_or("")
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        run_webhook_server(
            &self.config,
            self.pipeline.clone(),
            self.metrics.clone(),
            shutdown,
            &self.bound,
        )
        .await
    }
}

/// Sampled counter for requests refused because a filter could not judge a
/// record (log 1 in 100).
static FILTER_FAILURES: AtomicU64 = AtomicU64::new(0);

/// One declared caller, compiled for the request path.
struct Caller {
    name: Arc<str>,
    topic: String,
    auth: CallerAuth,
    body: WebhookBody,
    filter: Option<scalo::expression::Expression>,
}

impl Caller {
    async fn build(config: &WebhookCallerConfig) -> Result<Self> {
        let filter = match config.filter.trim() {
            "" => None,
            expr => Some(scalo::expression::compile(expr).map_err(|e| {
                Error::Config(format!(
                    "webhook caller '{}': filter rejected: {e}",
                    config.name
                ))
            })?),
        };
        Ok(Self {
            name: Arc::from(config.name.as_str()),
            topic: config.topic.clone(),
            auth: CallerAuth::from_config(&config.name, &config.auth).await?,
            body: config.body,
            filter,
        })
    }

    /// Filter every record before any is delivered. One that is not a JSON
    /// object, or that the filter can't read as JSON, is kept for the pipeline
    /// to refuse.
    ///
    /// # Errors
    ///
    /// Why the filter could not judge a record: one it was never going to
    /// deliver must not be acknowledged, so the request is refused and none is
    /// prepared.
    fn prepare(&self, records: Vec<Bytes>) -> std::result::Result<Prepared, String> {
        let mut prepared = Prepared {
            records: Vec::with_capacity(records.len()),
            unread: Vec::new(),
            dropped: 0,
        };
        for record in records {
            if is_json_object(&record) {
                match self.verdict(&record)? {
                    Verdict::Keep => {}
                    Verdict::Drop => {
                        prepared.dropped += 1;
                        continue;
                    }
                    Verdict::Unread => prepared.unread.push(prepared.records.len()),
                }
            }
            prepared.records.push(record);
        }
        Ok(prepared)
    }

    /// The filter's verdict on one record: a boolean as itself, a number by
    /// non-zero. A filter that errors on the record, or answers with anything
    /// else, is a failure and not a drop. The cause is logged, not sent: it
    /// names the receiver's own configuration.
    fn verdict(&self, record: &[u8]) -> std::result::Result<Verdict, String> {
        let Some(expression) = &self.filter else {
            return Ok(Verdict::Keep);
        };
        let Ok(Members(map)) = serde_json::from_slice(record) else {
            return Ok(Verdict::Unread);
        };
        let kept = match expression.evaluate(&map) {
            Ok(serde_json::Value::Bool(b)) => b,
            Ok(serde_json::Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0),
            // The answer can be a field of the record, so its type is named and not its text.
            Ok(serde_json::Value::Null) => return Err(no_verdict("null")),
            Ok(serde_json::Value::String(_)) => return Err(no_verdict("a string")),
            Ok(serde_json::Value::Array(_)) => return Err(no_verdict("an array")),
            Ok(serde_json::Value::Object(_)) => return Err(no_verdict("an object")),
            Err(e) => return Err(brief(e)),
        };
        Ok(if kept { Verdict::Keep } else { Verdict::Drop })
    }
}

/// Why a filter that answered with `what` could not judge a record.
fn no_verdict(what: &str) -> String {
    format!("answered {what}, not a boolean or a number")
}

/// What a caller's filter makes of one record.
enum Verdict {
    Keep,
    Drop,
    /// It does not read as JSON, so the filter can't judge it.
    Unread,
}

/// The records of one request ready for delivery, the index of each the filter
/// could not read, and how many it dropped.
#[derive(Debug)]
struct Prepared {
    records: Vec<Bytes>,
    unread: Vec<usize>,
    dropped: usize,
}

/// Shared state for the webhook routes.
#[derive(Clone)]
struct WebhookState {
    callers: Arc<FxHashMap<String, Caller>>,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
}

/// Build the webhook routes with their own body limit and timeout.
///
/// Loads every caller's secret, so a caller whose secret cannot be read
/// refuses the whole intake at startup rather than answering 401 forever.
///
/// # Errors
///
/// Returns an error when a caller's secret cannot be loaded, a header name is
/// invalid, or a filter does not compile.
pub async fn build_router(
    config: &WebhookConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
) -> Result<Router> {
    let mut callers = FxHashMap::default();
    for caller in &config.callers {
        callers.insert(caller.name.clone(), Caller::build(caller).await?);
        info!(
            caller = %caller.name,
            topic = %caller.topic,
            auth = ?caller.auth.mode,
            body = ?caller.body,
            filtered = !caller.filter.trim().is_empty(),
            "webhook caller registered"
        );
    }

    // Every webhook route runs under its own timeout, on either listener.
    let request_timeout = Duration::from_millis(config.request_timeout_ms);
    let state = WebhookState {
        callers: Arc::new(callers),
        acks: pipeline.acks(TRANSPORT, config.acknowledgements, Some(request_timeout)),
        pipeline: Arc::clone(&pipeline),
        metrics: metrics.clone(),
    };

    let app = Router::new()
        .route("/webhook/{caller}", post(webhook_handler))
        .with_state(state);
    let app = apply_request_limits(
        app,
        pipeline,
        config.max_body_size,
        request_timeout,
        metrics.clone(),
        TRANSPORT,
    );
    // Outside the body limit, so a 413 it answers still reaches this counter.
    Ok(app.layer(axum::middleware::from_fn_with_state(
        metrics,
        count_oversize,
    )))
}

/// Count a 413 from the body limit as a failed webhook request: the handler,
/// which counts every other request, never sees it.
async fn count_oversize(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    let response = next.run(request).await;
    if response.status() == StatusCode::PAYLOAD_TOO_LARGE {
        metrics.inc_requests_total(TRANSPORT);
        metrics.inc_requests_error(TRANSPORT);
    }
    response
}

/// Run the webhook intake on its own listener.
async fn run_webhook_server(
    config: &Config,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    bound: &BoundAddr,
) -> Result<()> {
    let webhook = &config.webhook;
    let Some(bind_address) = webhook.bind_address.as_deref() else {
        return Err(Error::Config(
            "webhook handler started without webhook.bind_address".into(),
        ));
    };

    let app = build_router(webhook, pipeline, metrics.clone()).await?;
    let app =
        crate::server::http::apply_server_limits(app, &config.server, metrics.clone(), TRANSPORT)?;

    let addr: SocketAddr = bind_address
        .parse()
        .map_err(|e| Error::Config(format!("invalid webhook bind address: {e}")))?;
    let listener =
        listen(addr).map_err(|e| Error::Server(format!("webhook failed to bind: {e}")))?;

    let accept = Accept::new(&config.server, metrics, TRANSPORT);

    let tls = load_server_tls(
        &webhook.tls,
        &config.server.connections,
        ServerTlsOptions::default(),
    )
    .await?;

    // Published once TLS is ready, so a failed TLS setup never reads as serving.
    let _serving = bound.publish(&listener.local_addr());

    if let Some(tls) = tls {
        info!(addr = %addr, tls = true, "webhook server listening");
        crate::server::http::run_tls_server(listener, app, tls, accept, shutdown).await
    } else {
        info!(addr = %addr, tls = false, "webhook server listening");
        crate::server::http::run_plain_server(listener, app, accept, shutdown).await
    }
}

/// A request refused before it reached the pipeline.
struct Refused {
    status: StatusCode,
    reason: &'static str,
}

impl IntoResponse for Refused {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(serde_json::json!({ "error": self.reason })),
        )
            .into_response()
    }
}

/// The answer to a request that failed the `caller`'s authentication, counted.
/// The security event is written once an interval for each reason, so a
/// credential spray can't drive the log.
fn unauthenticated(metrics: &Metrics, caller: &Caller, failure: AuthFailure) -> Response {
    debug!(
        transport = TRANSPORT,
        caller = %caller.name,
        reason = failure.label(),
        "webhook request refused"
    );
    metrics.inc_requests_error(TRANSPORT);
    record_auth_failure(
        metrics,
        TRANSPORT,
        failure.metric_reason(),
        None,
        Some(&caller.name),
    );
    Error::Auth(failure.label().to_string()).into_response()
}

/// The answer to an authenticated request under memory pressure, counted.
fn overloaded(metrics: &Metrics, caller: &Caller) -> Response {
    debug!(transport = TRANSPORT, caller = %caller.name, "webhook request rejected -- pipeline not ready");
    metrics.inc_requests_error(TRANSPORT);
    metrics.record_backpressure();
    unavailable_response("server is overloaded")
}

/// `POST /webhook/{caller}`.
///
/// Order: caller lookup, authentication, readiness, nesting depth, body split,
/// then every record is checked, filtered and stamped before any is delivered.
/// Authentication runs before the readiness check so an unauthenticated
/// client learns nothing about the pipeline's state. All of it but a signature
/// runs before the body is read.
async fn webhook_handler(
    State(state): State<WebhookState>,
    Path(caller_name): Path<String>,
    request: Request,
) -> Response {
    let (mut parts, body) = request.into_parts();
    // The listener's body limit is one of its extensions.
    let mut unread = Request::new(body);
    std::mem::swap(unread.extensions_mut(), &mut parts.extensions);
    let Some(caller) = state.callers.get(&caller_name) else {
        debug!(transport = TRANSPORT, caller = %brief(&caller_name), "webhook request for an unknown caller");
        state.metrics.inc_requests_total(TRANSPORT);
        state.metrics.inc_requests_error(TRANSPORT);
        return Refused {
            status: StatusCode::NOT_FOUND,
            reason: "unknown_caller",
        }
        .into_response();
    };

    let signed = match caller
        .auth
        .verify_headers(&parts.headers, SystemTime::now())
    {
        Ok(signed) => signed,
        Err(failure) => {
            state.metrics.inc_requests_total(TRANSPORT);
            return unauthenticated(&state.metrics, caller, failure);
        }
    };
    let sender = Principal::Credential(Arc::clone(&caller.name));
    let is_relay = state.pipeline.is_relay(&sender);
    if is_relay && signed.is_none() {
        state.metrics.inc_requests_total(TRANSPORT);
        return unauthenticated(&state.metrics, caller, AuthFailure::InvalidHeader);
    }
    // Read before the body adds to the pressure it's asked about.
    let ready = state.pipeline.is_ready();
    if signed.is_none() && !ready {
        state.metrics.inc_requests_total(TRANSPORT);
        return overloaded(&state.metrics, caller);
    }

    // Layers count a request whose body is refused or never finishes.
    let body = match Bytes::from_request(unread, &()).await {
        Ok(body) => body,
        Err(refused) => return refused.into_response(),
    };
    state.metrics.inc_requests_total(TRANSPORT);
    state
        .metrics
        .add_bytes_received(TRANSPORT, body.len() as u64);
    if let Some(signed) = signed {
        if let Err(failure) = signed.verify(&body) {
            return unauthenticated(&state.metrics, caller, failure);
        }
        // After the signature, so a relay is answered as any wrong secret is.
        if is_relay {
            return unauthenticated(&state.metrics, caller, AuthFailure::InvalidSignature);
        }
        if !ready {
            return overloaded(&state.metrics, caller);
        }
    }

    // The split and the stamp both parse lazily, so depth is settled before either.
    let max_depth = match caller.body {
        WebhookBody::Single => MAX_PARSE_DEPTH,
        WebhookBody::Array => MAX_BATCH_DEPTH,
    };
    if let Err(e) = depth::admit(&body, max_depth, Some(&state.metrics)) {
        state.metrics.inc_requests_error(TRANSPORT);
        return e.into_response();
    }

    if let Err(e) = hold_parsed(&body, "webhook body", estimate::json_rows) {
        count_refusal(&state.metrics, TRANSPORT, &e);
        return e.into_response();
    }
    let records = match caller.body {
        WebhookBody::Single => vec![body.clone()],
        WebhookBody::Array => match split_json_array(&body) {
            Some(Ok(records)) => records,
            Some(Err(e)) => {
                state.metrics.inc_requests_error(TRANSPORT);
                return e.into_response();
            }
            None => {
                state.metrics.inc_requests_error(TRANSPORT);
                return Refused {
                    status: StatusCode::BAD_REQUEST,
                    reason: "body_not_an_array",
                }
                .into_response();
            }
        },
    };

    // A filter reads one record at a time as a value.
    if caller.filter.is_some() {
        let largest = |body: &[u8]| {
            let filtered = records.iter().map(|record| estimate::json_value(record));
            estimate::json_rows(body) + filtered.max().unwrap_or(0)
        };
        if let Err(e) = hold_parsed(&body, "webhook body", largest) {
            count_refusal(&state.metrics, TRANSPORT, &e);
            return e.into_response();
        }
    }
    drop(body);

    let Prepared {
        records,
        unread,
        dropped,
    } = match caller.prepare(records) {
        Ok(prepared) => prepared,
        // A 5xx, so the sender keeps the request and the failure shows on its side.
        Err(cause) => {
            state.metrics.inc_requests_error(TRANSPORT);
            if scalo::logger::log_sampled(&FILTER_FAILURES, 100) {
                warn!(caller = %caller.name, error = %cause, "webhook filter could not judge a record; request refused (1 in 100)");
            }
            return Refused {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                reason: "filter_error",
            }
            .into_response();
        }
    };

    // The caller is the credential: its name binds its records to their orgs.
    let ingest = Ingest::sent(sender).with_one_answer();
    let start = std::time::Instant::now();
    let outcome = state
        .pipeline
        .process_batch_to_topic(
            take_here(&state.pipeline),
            records,
            &unread,
            &caller.topic,
            &caller.name,
            &state.acks,
            &ingest,
        )
        .await;
    let elapsed = start.elapsed();
    state
        .metrics
        .record_request_duration(TRANSPORT, elapsed.as_secs_f64());
    debug!(
        transport = TRANSPORT,
        caller = %caller.name,
        accepted = outcome.accepted,
        rejected = outcome.rejected,
        dropped,
        duration_us = elapsed.as_micros(),
        "webhook request sent on"
    );
    state
        .metrics
        .add_records_dropped(TRANSPORT, DropReason::Rejected, outcome.dropped as u64);
    answer(&state.metrics, caller, outcome)
}

/// The answer to a request by what became of its records, counted.
fn answer(metrics: &Metrics, caller: &Caller, outcome: BatchOutcome) -> Response {
    // A record not taken answers 503 even when others landed: the retry
    // duplicates those, where a 200 would lose the rest.
    if let Some(e) = outcome.unavailable {
        debug!(
            transport = TRANSPORT,
            caller = %caller.name,
            error = %e,
            "webhook request not fully taken"
        );
        metrics.inc_requests_error(TRANSPORT);
        metrics.record_backpressure();
        return unavailable_response("server is overloaded");
    }
    if let Some(e) = outcome.first_rejection {
        debug!(
            transport = TRANSPORT,
            caller = %caller.name,
            error = %e,
            "webhook request carried records refused for good"
        );
        metrics.inc_requests_error(TRANSPORT);
        return e.into_response();
    }
    metrics.inc_requests_success(TRANSPORT);
    StatusCode::OK.into_response()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn default_config_shares_the_ingest_listener() {
        let config = WebhookConfig::default();
        assert!(!config.enabled);
        assert!(config.bind_address.is_none());
        assert_eq!(config.max_body_size, 1024 * 1024);
    }

    fn array_caller(filter: Option<&str>) -> Caller {
        let verifier =
            auth::HmacVerifier::new("bulk", &crate::config::WebhookAuthConfig::default(), b"s")
                .unwrap();
        Caller {
            name: Arc::from("bulk"),
            topic: "bulk_land".to_string(),
            auth: CallerAuth::Hmac(Arc::new(verifier)),
            body: WebhookBody::Array,
            filter: filter.map(|expr| scalo::expression::compile(expr).unwrap()),
        }
    }

    #[test]
    fn a_bad_element_is_left_for_the_pipeline_to_refuse() {
        // The filter's reader refuses the last one's lone surrogate.
        let records = [r#"{"a":1}"#, "5", r#"{"a":0}"#, r#"{"a":"\ud83d"}"#];
        for (filter, kept, unread) in [
            (None, vec![0, 1, 2, 3], vec![]),
            (Some("a == 1"), vec![0, 1, 3], vec![2]),
        ] {
            let prepared = array_caller(filter)
                .prepare(records.map(Bytes::from).to_vec())
                .unwrap();
            let want: Vec<Bytes> = kept.iter().map(|&at| Bytes::from(records[at])).collect();
            assert_eq!(prepared.records, want, "{filter:?}");
            assert_eq!(prepared.unread, unread, "{filter:?}");
        }
    }

    #[test]
    fn a_filter_answer_that_is_no_verdict_is_named_by_its_type() {
        let record = r#"{"text":"private","list":["private"],"map":{"a":"private"},"none":null}"#;
        for (filter, what) in [
            ("text", "a string"),
            ("list", "an array"),
            ("map", "an object"),
            ("none", "null"),
        ] {
            let refused = array_caller(Some(filter))
                .prepare(vec![Bytes::from(record)])
                .unwrap_err();
            let want = format!("answered {what}, not a boolean or a number");
            assert_eq!(refused, want, "{filter}");
        }
    }

    #[test]
    fn every_kept_element_is_kept_whole_and_the_drops_are_counted() {
        // A boolean verdict, and a number read as kept when non-zero.
        for filter in ["n != 2", "n - 2"] {
            let records = vec![
                Bytes::from(r#"{"n":1}"#),
                Bytes::from(r#"{"n":2}"#),
                Bytes::from(r#"{"n":3}"#),
            ];
            let prepared = array_caller(Some(filter)).prepare(records).unwrap();
            assert_eq!(prepared.dropped, 1, "{filter}");
            let texts: Vec<String> = prepared
                .records
                .iter()
                .map(|r| String::from_utf8(r.to_vec()).unwrap())
                .collect();
            assert_eq!(texts, [r#"{"n":1}"#, r#"{"n":3}"#], "{filter}");
        }
    }
}
