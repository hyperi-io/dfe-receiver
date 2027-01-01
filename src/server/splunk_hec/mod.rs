// Project:   dfe-receiver
// File:      src/server/splunk_hec/mod.rs
// Purpose:   Splunk HEC (HTTP Event Collector) protocol handler
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Splunk HEC protocol handler.
//!
//! Implements a Splunk HEC-compatible HTTP server that accepts events via:
//! - `POST /services/collector/event` (and the bare `/services/collector`) -- JSON events with metadata
//! - `POST /services/collector/raw` -- Raw text events
//! - `GET  /services/collector/health` -- Health check
//!
//! Supports `Authorization: Splunk <token>` and `Authorization: Bearer <token>`.

pub mod convert;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use scalo::tls::ServerTlsOptions;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::{RawCapture, SplunkHecConfig, autoparse};
use crate::error::{Error, RETRY_AFTER_SECS, Result};
use crate::metrics::Metrics;
use crate::pipeline::{Acks, BatchOutcome, PipelineState};
use crate::relay::gate::Gate;
use crate::server::auth::{TokenAuth, principal_or_listener};
use crate::server::autoparse::Autoparser;
use crate::server::charged::{count_refusal, hold_parsed, take_here};
use crate::server::content_encoding::{self, EncodingError, Unread};
use crate::server::estimate;
use crate::server::http::{Accept, create_auth_state};
use crate::server::listen::listen;
use crate::server::tls::{Handshake, load_server_tls};
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};

use self::convert::{RawMetadata, hec_event_to_json, parse_hec_events, raw_lines, raw_to_json};

/// The transport label the HEC listener counts under.
const TRANSPORT: &str = "splunk_hec";

/// Sampled counter for HEC event conversion failures (log 1 in 100).
static HEC_CONVERSION_ERRORS: AtomicU64 = AtomicU64::new(0);

/// Splunk HEC protocol handler.
pub struct SplunkHecHandler {
    config: SplunkHecConfig,
    /// Raw capture already resolved against the common `raw_capture` block.
    raw_capture: RawCapture,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl SplunkHecHandler {
    /// Create a new Splunk HEC handler.
    pub fn new(
        config: SplunkHecConfig,
        raw_capture: RawCapture,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            config,
            raw_capture,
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
impl ProtocolHandler for SplunkHecHandler {
    fn name(&self) -> &'static str {
        "splunk-hec"
    }

    fn bind_address(&self) -> &str {
        &self.config.bind_address
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        run_hec_server(
            &self.config,
            self.raw_capture,
            self.pipeline.clone(),
            self.metrics.clone(),
            shutdown,
            &self.bound,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// HEC response types
// ---------------------------------------------------------------------------

/// Standard HEC JSON response.
#[derive(Debug, Serialize)]
pub(crate) struct HecResponse {
    text: String,
    code: i32,
}

impl HecResponse {
    fn success() -> Self {
        Self {
            text: "Success".into(),
            code: 0,
        }
    }
}

/// HEC error with HTTP status code and HEC-format JSON body.
struct HecError {
    status: StatusCode,
    response: HecResponse,
}

impl HecError {
    fn no_data() -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            response: HecResponse {
                text: "No data".into(),
                code: 5,
            },
        }
    }

    fn invalid_data(detail: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            response: HecResponse {
                text: format!("Invalid data format: {detail}"),
                code: 6,
            },
        }
    }

    fn event_required() -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            response: HecResponse {
                text: "Event field is required".into(),
                code: 12,
            },
        }
    }

    /// Code 8, with no detail: the cause is the receiver's, and it is logged.
    fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            response: HecResponse {
                text: "Internal server error".into(),
                code: 8,
            },
        }
    }

    /// The answer for an event the receiver could not turn into a record.
    ///
    /// Only a fault of the event itself names its cause; the receiver's own
    /// failure is logged and answered with the bare code 8.
    fn conversion_failed(e: &Error) -> Self {
        if e.is_retryable() {
            if scalo::logger::log_sampled(&HEC_CONVERSION_ERRORS, 100) {
                warn!(error = %e, "HEC event conversion failed (1 in 100)");
            }
            Self::internal()
        } else {
            Self::invalid_data(&e.public_message())
        }
    }

    /// The answer for a body whose `Content-Encoding` could not be undone: 415
    /// for an encoding the receiver does not read, 400 for a bad gzip body,
    /// 413 for one over the limit once decompressed.
    fn encoding(e: &EncodingError) -> Self {
        Self {
            status: e.status(),
            response: HecResponse {
                text: format!("Invalid data format: {e}"),
                code: 6,
            },
        }
    }

    /// Splunk's own answer when it cannot take every event: 503, code 9. HEC
    /// senders retry a 503 and honour `Retry-After`.
    fn server_busy() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            response: HecResponse {
                text: "Server is busy".into(),
                code: 9,
            },
        }
    }
}

impl IntoResponse for HecError {
    fn into_response(self) -> Response {
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            let retry_after = axum::http::HeaderValue::from(RETRY_AFTER_SECS);
            return (
                self.status,
                [(axum::http::header::RETRY_AFTER, retry_after)],
                Json(self.response),
            )
                .into_response();
        }
        (self.status, Json(self.response)).into_response()
    }
}

/// The HEC answer to a batch: busy if any event could not be taken, so the
/// sender resends the request; invalid data if any was refused for good.
fn batch_answer(
    state: &HecState,
    transport: &str,
    events: usize,
    outcome: BatchOutcome,
) -> std::result::Result<Json<HecResponse>, HecError> {
    if let Some(e) = outcome.unavailable {
        debug!(transport, events, accepted = outcome.accepted, error = %e, "HEC request not fully taken; answering busy");
        state.metrics.inc_requests_error("splunk_hec");
        state.metrics.record_backpressure();
        return Err(HecError::server_busy());
    }
    if let Some(e) = outcome.first_rejection {
        debug!(transport, events, rejected = outcome.rejected, error = %e, "HEC request carried events refused for good");
        state.metrics.inc_requests_error("splunk_hec");
        return Err(HecError::invalid_data(&e.public_message()));
    }
    state.metrics.inc_requests_success("splunk_hec");
    Ok(Json(HecResponse::success()))
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct HecState {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    /// Raw capture already resolved against the common `raw_capture` block.
    raw_capture: RawCapture,
    /// When a request is answered: once every destination confirmed, or at
    /// enqueue.
    acks: Acks,
    /// Bound on a request body once its `Content-Encoding` is undone.
    max_body_size: usize,
    /// Parses each raw line, when on.
    autoparse: Option<Arc<Autoparser>>,
}

// ---------------------------------------------------------------------------
// Server setup
// ---------------------------------------------------------------------------

/// Run the Splunk HEC HTTP server.
async fn run_hec_server(
    config: &SplunkHecConfig,
    raw_capture: RawCapture,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    bound: &BoundAddr,
) -> Result<()> {
    // Create auth state (reuse HTTP handler's bearer token loading)
    let auth_state = create_auth_state(
        pipeline.shared_config(),
        &config.auth,
        |config| &config.splunk_hec.auth,
        Handshake::of(&config.tls),
        TRANSPORT,
        shutdown.clone(),
    )
    .await?;

    // `server.ip_filter` and `server.rate_limit` govern the ingest surface, not
    // one port of it.
    let server = pipeline.config().server;

    // Security configuration
    let max_body_size = config.max_body_size;
    let request_timeout = Duration::from_millis(config.request_timeout_ms);

    let state = HecState {
        acks: pipeline.acks("splunk_hec", config.acknowledgements, Some(request_timeout)),
        pipeline: pipeline.clone(),
        metrics: metrics.clone(),
        raw_capture,
        max_body_size,
        autoparse: Autoparser::build(&config.autoparse, &autoparse::HEC_RAW)?,
    };

    // Build router with HEC endpoints
    let app = Router::new()
        // Splunk answers the bare path as `/event`; the OTel Collector's
        // splunkhec exporter and Splunk's own forwarders post to it.
        .route("/services/collector", post(event_handler))
        .route("/services/collector/event", post(event_handler))
        .route("/services/collector/event/1.0", post(event_handler))
        .route("/services/collector/raw", post(raw_handler))
        .route("/services/collector/raw/1.0", post(raw_handler))
        .route("/services/collector/health", get(health_handler))
        .route("/services/collector/health/1.0", get(health_handler))
        .layer(axum::middleware::from_fn_with_state(
            (Arc::clone(&pipeline), metrics.clone(), TRANSPORT),
            crate::server::http::shed_under_pressure,
        ))
        // Auth middleware -- validates Splunk/Bearer tokens via existing auth system
        .layer(axum::middleware::from_fn_with_state(
            TokenAuth::new(auth_state, metrics.clone(), TRANSPORT, Gate::of(&pipeline)),
            crate::server::auth::token_auth_middleware,
        ))
        .with_state(state);

    let app = crate::server::http::apply_request_limits(
        app,
        pipeline,
        max_body_size,
        request_timeout,
        metrics.clone(),
        TRANSPORT,
    );
    let app = crate::server::http::apply_server_limits(app, &server, metrics.clone(), TRANSPORT)?;

    let addr: SocketAddr = config
        .bind_address
        .parse()
        .map_err(|e| Error::Config(format!("invalid HEC bind address: {e}")))?;

    let listener = listen(addr).map_err(|e| Error::Server(format!("HEC failed to bind: {e}")))?;

    let tls = load_server_tls(
        &config.tls,
        &server.connections,
        ServerTlsOptions::default(),
    )
    .await?;

    let accept = Accept::new(&server, metrics, TRANSPORT);

    // Published once TLS is ready, so a failed TLS setup never reads as serving.
    let _serving = bound.publish(&listener.local_addr());

    if let Some(tls) = tls {
        info!(addr = %addr, tls = true, "Splunk HEC server listening");
        crate::server::http::run_tls_server(listener, app, tls, accept, shutdown).await
    } else {
        info!(addr = %addr, tls = false, "Splunk HEC server listening");
        // The shared accept loop, not `axum::serve`: it runs the IP filter and
        // puts the peer address on each request for the rate limiter.
        crate::server::http::run_plain_server(listener, app, accept, shutdown).await?;
        info!("Splunk HEC server stopped");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Route handlers
// ---------------------------------------------------------------------------

/// Who sent a HEC request: its token's credential, else the listener.
fn sender(principal: Option<&Extension<Principal>>) -> Ingest {
    Ingest::sent(principal_or_listener(
        principal.map(|Extension(p)| p),
        TRANSPORT,
    ))
}

/// `POST /services/collector/event` -- JSON events with metadata.
#[inline]
async fn event_handler(
    State(state): State<HecState>,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<Json<HecResponse>, HecError> {
    let ingest = sender(principal.as_ref());
    let body_len = body.len();
    debug!(
        transport = "splunk_hec",
        bytes = body_len,
        "HEC event request received"
    );

    state.metrics.inc_requests_total("splunk_hec");
    state
        .metrics
        .add_bytes_received("splunk_hec", body_len as u64);

    if body.is_empty() {
        debug!(
            transport = "splunk_hec",
            "HEC event request rejected -- empty body"
        );
        state.metrics.inc_requests_error("splunk_hec");
        return Err(HecError::no_data());
    }

    let body = decode_body(&state, &headers, body)?;
    hold_parsed(&body, "HEC request", estimate::hec_events).map_err(|e| no_room(&state, &e))?;

    let events = parse_hec_events(&body).map_err(|e| {
        state.metrics.inc_parse_failure("splunk_hec");
        state.metrics.inc_requests_error("splunk_hec");
        let msg = e.to_string();
        debug!(transport = "splunk_hec", error = %msg, "HEC event parse failed");
        if msg.contains("blank") {
            HecError::event_required()
        } else if msg.contains("no data") {
            HecError::no_data()
        } else {
            HecError::invalid_data(&msg)
        }
    })?;

    let event_count = events.len();
    debug!(
        transport = "splunk_hec",
        events = event_count,
        "HEC events parsed, dispatching to pipeline"
    );

    // Convert all events to JSON payloads first, then batch-process.
    // Amortises backpressure check and memory tracking across all events.
    let mut payloads = Vec::with_capacity(events.len());
    for event in events {
        let json = hec_event_to_json(event).map_err(|e| {
            state.metrics.inc_requests_error("splunk_hec");
            HecError::conversion_failed(&e)
        })?;
        payloads.push(json);
    }
    // The events own their text, so the body isn't held through the send.
    drop(body);

    let start = std::time::Instant::now();
    let reserved = take_here(&state.pipeline);
    let outcome = state
        .pipeline
        .process_reserved(reserved, payloads, &state.acks, None, &ingest)
        .await;
    debug!(
        transport = "splunk_hec",
        events = event_count,
        duration_us = start.elapsed().as_micros(),
        "HEC event request completed"
    );
    batch_answer(&state, "splunk_hec", event_count, outcome)
}

/// `POST /services/collector/raw` -- Raw text events.
#[inline]
async fn raw_handler(
    State(state): State<HecState>,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> std::result::Result<Json<HecResponse>, HecError> {
    let ingest = sender(principal.as_ref());
    let body_len = body.len();
    debug!(
        transport = "splunk_hec_raw",
        bytes = body_len,
        "HEC raw request received"
    );

    state.metrics.inc_requests_total("splunk_hec");
    state
        .metrics
        .add_bytes_received("splunk_hec", body_len as u64);

    if body.is_empty() {
        debug!(
            transport = "splunk_hec_raw",
            "HEC raw request rejected -- empty body"
        );
        state.metrics.inc_requests_error("splunk_hec");
        return Err(HecError::no_data());
    }

    let body = decode_body(&state, &headers, body)?;

    // Extract metadata from query parameters, falling back to headers
    let metadata = RawMetadata {
        host: params
            .get("host")
            .cloned()
            .or_else(|| header_str(&headers, "x-splunk-request-host")),
        source: params
            .get("source")
            .cloned()
            .or_else(|| header_str(&headers, "x-splunk-request-source")),
        sourcetype: params
            .get("sourcetype")
            .cloned()
            .or_else(|| header_str(&headers, "x-splunk-request-sourcetype")),
        index: params
            .get("index")
            .cloned()
            .or_else(|| header_str(&headers, "x-splunk-request-index")),
    };

    let estimate = |body: &[u8]| {
        estimate::hec_lines(
            body,
            metadata.copied_bytes(),
            state.raw_capture.enabled,
            state.autoparse.is_some(),
        )
    };
    hold_parsed(&body, "HEC raw request", estimate).map_err(|e| no_room(&state, &e))?;

    let lines = raw_lines(&body, &metadata).map_err(|e| {
        state.metrics.inc_parse_failure("splunk_hec");
        state.metrics.inc_requests_error("splunk_hec");
        HecError::invalid_data(&e.public_message())
    })?;

    // Convert all lines to JSON payloads first, then batch-process.
    let mut payloads = Vec::with_capacity(lines.len());
    for line in lines {
        let json = raw_to_json(
            line,
            &metadata,
            state.raw_capture,
            state.autoparse.as_deref(),
        )
        .map_err(|e| {
            state.metrics.inc_requests_error("splunk_hec");
            HecError::conversion_failed(&e)
        })?;
        payloads.push(json);
    }
    let line_count = payloads.len();
    drop(body);

    let start = std::time::Instant::now();
    let reserved = take_here(&state.pipeline);
    let outcome = state
        .pipeline
        .process_reserved(reserved, payloads, &state.acks, None, &ingest)
        .await;
    debug!(
        transport = "splunk_hec_raw",
        lines = line_count,
        bytes = body_len,
        duration_us = start.elapsed().as_micros(),
        "HEC raw request completed"
    );
    batch_answer(&state, "splunk_hec_raw", line_count, outcome)
}

/// The answer to a request there is no memory for, counted.
fn no_room(state: &HecState, e: &Error) -> HecError {
    debug!(transport = TRANSPORT, error = %e, "HEC request refused");
    count_refusal(&state.metrics, TRANSPORT, e);
    if e.is_retryable() {
        HecError::server_busy()
    } else {
        HecError::invalid_data(&e.public_message())
    }
}

/// Undo the request's `Content-Encoding` (gzip is what the OTel Collector's
/// splunkhec exporter and Splunk's forwarders send), refusing any other so the
/// compressed bytes are never read as events.
fn decode_body(
    state: &HecState,
    headers: &HeaderMap,
    body: Bytes,
) -> std::result::Result<Bytes, HecError> {
    let decoded =
        content_encoding::decode_here(headers, body, state.max_body_size).map_err(|e| match e {
            Unread::Encoding(e) => {
                e.count(&state.metrics, TRANSPORT);
                state.metrics.inc_requests_error(TRANSPORT);
                HecError::encoding(&e)
            }
            Unread::NoRoom(e) => no_room(state, &e),
        })?;
    if decoded.is_empty() {
        state.metrics.inc_requests_error(TRANSPORT);
        return Err(HecError::no_data());
    }
    Ok(decoded)
}

/// `GET /services/collector/health` -- Health check.
async fn health_handler(State(state): State<HecState>) -> (StatusCode, Json<HecResponse>) {
    health(&state.pipeline)
}

pub(crate) fn health(pipeline: &PipelineState) -> (StatusCode, Json<HecResponse>) {
    if pipeline.is_healthy() {
        (
            StatusCode::OK,
            Json(HecResponse {
                text: "HEC is healthy".into(),
                code: 17,
            }),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(HecResponse {
                text: "HEC is unhealthy".into(),
                code: 18,
            }),
        )
    }
}

/// Extract a header value as a String.
fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(String::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = SplunkHecConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.bind_address, "0.0.0.0:8088");
        assert_eq!(config.max_body_size, 10 * 1024 * 1024);
        assert_eq!(config.request_timeout_ms, 30_000);
    }

    #[test]
    fn test_hec_response_success() {
        let resp = HecResponse::success();
        assert_eq!(resp.code, 0);
        assert_eq!(resp.text, "Success");
    }

    /// A conversion the receiver itself failed is code 8 with nothing of the
    /// cause in the body; the cause goes to the log.
    #[test]
    fn a_receiver_side_conversion_failure_names_nothing_internal() {
        let err = Error::Server("JSON serialize: /etc/dfe/secret.yaml".into());

        let answer = HecError::conversion_failed(&err);

        assert_eq!(answer.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(answer.response.code, 8);
        assert_eq!(answer.response.text, "Internal server error");
    }

    /// An event at fault is told why, in its own terms.
    #[test]
    fn an_event_at_fault_is_told_why() {
        let err = Error::Validation("event field cannot be blank".into());

        let answer = HecError::conversion_failed(&err);

        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        assert_eq!(answer.response.code, 6);
        assert!(answer.response.text.contains("event field cannot be blank"));
    }
}
