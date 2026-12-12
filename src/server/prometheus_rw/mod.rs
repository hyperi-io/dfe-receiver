// Project:   dfe-receiver
// File:      src/server/prometheus_rw/mod.rs
// Purpose:   Prometheus Remote Write v1 protocol handler
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Prometheus Remote Write v1 protocol handler.
//!
//! Accepts `POST /api/v1/write` with Snappy-compressed protobuf payload
//! per the [Remote Write specification](https://prometheus.io/docs/specs/prw/remote_write_spec/).
//!
//! Wire format: HTTP POST -> Snappy block decompress -> protobuf decode -> JSON -> pipeline.

pub mod convert;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod convert_histogram_tests;

/// Generated protobuf types for Prometheus Remote Write v1.
pub mod proto {
    tonic::include_proto!("prometheus");
}

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Router};
use prost::Message;
use scalo::tls::ServerTlsOptions;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::PrometheusRwConfig;
use crate::error::{Error, RETRY_AFTER_SECS, Result};
use crate::metrics::Metrics;
use crate::pipeline::{Acks, PipelineState};
use crate::server::auth::{TokenAuth, principal_or_listener};
use crate::server::budget::Shape;
use crate::server::http::{Accept, create_auth_state};
use crate::server::tls::{Handshake, load_server_tls};
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};

use self::convert::{PrometheusRwMode, write_request_to_json};

/// The transport label the remote-write listener counts under.
const TRANSPORT: &str = "prometheus_rw";

/// Sampled counter for bodies that decoded to no series (log 1 in 100).
static EMPTY_DECODES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

// A series' labels are copied into every sample event it emits.
static LABEL: Shape = Shape::of(&[]);
static SERIES_LABEL: Shape = Shape::shared(&[]);
static SAMPLE: Shape = Shape::record(&[]);
static EXEMPLAR: Shape = Shape::of(&[(1, &LABEL)]);
static BUCKET_SPAN: Shape = Shape::of(&[]);
static HISTOGRAM: Shape = Shape::record(&[(8, &BUCKET_SPAN), (11, &BUCKET_SPAN)]);
static TIME_SERIES: Shape = Shape::of(&[
    (1, &SERIES_LABEL),
    (2, &SAMPLE),
    (3, &EXEMPLAR),
    (4, &HISTOGRAM),
]);
static METADATA: Shape = Shape::of(&[]);
static WRITE_REQUEST: Shape = Shape::of(&[(1, &TIME_SERIES), (3, &METADATA)]);

/// Prometheus Remote Write protocol handler.
pub struct PrometheusRwHandler {
    config: PrometheusRwConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    bound: BoundAddr,
}

impl PrometheusRwHandler {
    pub fn new(
        config: PrometheusRwConfig,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
    ) -> Self {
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
impl ProtocolHandler for PrometheusRwHandler {
    fn name(&self) -> &'static str {
        "prometheus-remote-write"
    }

    fn bind_address(&self) -> &str {
        &self.config.bind_address
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        run_prometheus_rw_server(
            &self.config,
            self.pipeline.clone(),
            self.metrics.clone(),
            shutdown,
            &self.bound,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct RwState {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    mode: PrometheusRwMode,
    /// When a write is answered: once every destination confirmed, or at
    /// enqueue.
    acks: Acks,
}

// ---------------------------------------------------------------------------
// Server setup
// ---------------------------------------------------------------------------

/// Run the Prometheus Remote Write HTTP server.
async fn run_prometheus_rw_server(
    config: &PrometheusRwConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    bound: &BoundAddr,
) -> Result<()> {
    let handshake = Handshake::of(&config.tls);
    let auth_state = create_auth_state(&config.auth, handshake).await?;
    crate::server::http::spawn_auth_reload_watcher(
        pipeline.shared_config(),
        auth_state.clone(),
        |config| &config.prometheus_rw.auth,
        handshake,
        TRANSPORT,
        shutdown.clone(),
    );
    let mode = PrometheusRwMode::from_str(&config.mode);

    // `server.ip_filter` and `server.rate_limit` govern the ingest surface, not
    // one port of it.
    let server = pipeline.config().server;

    let max_body_size = config.max_body_size;
    let request_timeout = Duration::from_millis(config.request_timeout_ms);

    let state = RwState {
        acks: pipeline.acks(
            "prometheus_rw",
            config.acknowledgements,
            Some(request_timeout),
        ),
        pipeline: pipeline.clone(),
        metrics: metrics.clone(),
        mode,
    };

    let app = Router::new()
        .route("/api/v1/write", post(write_handler))
        .layer(axum::middleware::from_fn_with_state(
            (pipeline, metrics.clone(), TRANSPORT),
            crate::server::http::shed_under_pressure,
        ))
        .layer(axum::middleware::from_fn_with_state(
            TokenAuth::new(auth_state, metrics.clone(), TRANSPORT),
            crate::server::auth::token_auth_middleware,
        ))
        .with_state(state);

    let app = crate::server::http::apply_request_limits(
        app,
        max_body_size,
        request_timeout,
        metrics.clone(),
        TRANSPORT,
    );
    let app = crate::server::http::apply_server_limits(app, &server, metrics.clone(), TRANSPORT)?;

    let addr: SocketAddr = config
        .bind_address
        .parse()
        .map_err(|e| Error::Config(format!("invalid Prometheus RW bind address: {e}")))?;

    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| Error::Server(format!("Prometheus RW failed to bind: {e}")))?;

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
        info!(addr = %addr, tls = true, "Prometheus Remote Write server listening");
        crate::server::http::run_tls_server(listener, app, tls, accept, shutdown).await
    } else {
        info!(addr = %addr, tls = false, "Prometheus Remote Write server listening");
        // The shared accept loop, not `axum::serve`: it runs the IP filter and
        // puts the peer address on each request for the rate limiter.
        crate::server::http::run_plain_server(listener, app, accept, shutdown).await?;
        info!("Prometheus Remote Write server stopped");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Route handler
// ---------------------------------------------------------------------------

/// Largest write request accepted once decompressed.
const MAX_DECOMPRESSED_SIZE: usize = 64 * 1024 * 1024;

/// Most bytes a snappy block can decode to per byte: a 3-byte copy writes at most 64.
const SNAPPY_MAX_RATIO: usize = 22;

/// Why a snappy body's claimed length was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum Claim {
    /// The header is not a length, or claims more than the body could decode to.
    Malformed(String),
    /// A length past [`MAX_DECOMPRESSED_SIZE`].
    TooBig(usize),
}

/// The decompressed length `body` claims. `decompress_vec` allocates the claim
/// before reading a byte, so a claim the body's own size can't reach is refused.
pub fn claimed_len(body: &[u8]) -> std::result::Result<usize, Claim> {
    let len = snap::raw::decompress_len(body).map_err(|e| Claim::Malformed(e.to_string()))?;
    if len > MAX_DECOMPRESSED_SIZE {
        return Err(Claim::TooBig(len));
    }
    if len > body.len().saturating_mul(SNAPPY_MAX_RATIO) {
        return Err(Claim::Malformed(format!(
            "a {}-byte body can't decode to {len} bytes",
            body.len()
        )));
    }
    Ok(len)
}

/// `POST /api/v1/write` -- Prometheus Remote Write v1.
///
/// Expects Snappy-compressed protobuf `WriteRequest` in the body.
/// Returns 204 No Content on success.
async fn write_handler(
    State(state): State<RwState>,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<StatusCode, RwError> {
    // A `_source` label is the sender's: only the converter's own stamp stands when no rule sets one.
    let ingest = Ingest::built(
        principal_or_listener(principal.as_ref().map(|Extension(p)| p), TRANSPORT),
        convert::SOURCE,
    );
    state.metrics.inc_requests_total("prometheus_rw");
    state
        .metrics
        .add_bytes_received("prometheus_rw", body.len() as u64);

    if body.is_empty() {
        state.metrics.inc_requests_error("prometheus_rw");
        return Err(RwError::bad_request("empty request body"));
    }

    // A v2 body would decode as an empty v1 request and be answered 204 with
    // every sample unread. The spec lets a receiver answer 415, which a
    // Prometheus 3 sender takes as the cue to fall back to v1.
    if is_write_v2(&headers) {
        state.metrics.inc_unsupported_encoding("prometheus_rw");
        state.metrics.inc_requests_error("prometheus_rw");
        return Err(RwError::unsupported_media(
            "Remote Write 2.0 is not supported; send Remote Write 1.0 \
             (application/x-protobuf, Content-Encoding: snappy)",
        ));
    }

    match claimed_len(&body) {
        Ok(_) => {}
        Err(Claim::Malformed(e)) => {
            state.metrics.inc_parse_failure("prometheus_rw");
            state.metrics.inc_requests_error("prometheus_rw");
            return Err(RwError::bad_request(&format!(
                "snappy decompression failed: {e}"
            )));
        }
        Err(Claim::TooBig(len)) => {
            state.metrics.inc_requests_error("prometheus_rw");
            return Err(RwError::bad_request(&format!(
                "decompressed size {len} exceeds limit {MAX_DECOMPRESSED_SIZE}"
            )));
        }
    }

    let decompressed = snap::raw::Decoder::new()
        .decompress_vec(&body)
        .map_err(|e| {
            state.metrics.inc_parse_failure("prometheus_rw");
            state.metrics.inc_requests_error("prometheus_rw");
            RwError::bad_request(&format!("snappy decompression failed: {e}"))
        })?;

    // Before the decode, which an over-budget request could make gigabytes of.
    crate::server::budget::admit(&decompressed, &WRITE_REQUEST, "remote write request").map_err(
        |e| {
            state.metrics.inc_requests_error("prometheus_rw");
            RwError::bad_request(&e.to_string())
        },
    )?;

    // Protobuf decode
    let request = proto::WriteRequest::decode(decompressed.as_slice()).map_err(|e| {
        state.metrics.inc_parse_failure("prometheus_rw");
        state.metrics.inc_requests_error("prometheus_rw");
        RwError::bad_request(&format!("protobuf decode failed: {e}"))
    })?;

    // A body that held bytes and no series or metadata read as nothing we
    // know, and the sender is told it was taken. Counted so it shows.
    if request.timeseries.is_empty() && request.metadata.is_empty() && !decompressed.is_empty() {
        state.metrics.inc_empty_decode("prometheus_rw");
        if scalo::logger::log_sampled(&EMPTY_DECODES, 100) {
            warn!(
                bytes = decompressed.len(),
                "Remote Write body decoded to no series (1 in 100)"
            );
        }
    }

    // A series the converter refuses fails the same way on every resend, so it is a 400.
    let events = write_request_to_json(request, state.mode).map_err(|e| {
        state.metrics.inc_requests_error("prometheus_rw");
        if e.is_retryable() {
            warn!(error = %e, "Remote Write conversion failed");
            return RwError::service_unavailable("server could not convert the request");
        }
        state.metrics.inc_parse_failure("prometheus_rw");
        debug!(error = %e, "Remote Write request refused at conversion");
        RwError::bad_request(&e.public_message())
    })?;

    // Remote Write senders MUST retry a 5xx and MUST NOT retry a 4xx other
    // than 429, so a sample the pipeline could not take answers 503 and one it
    // refused for good answers 400.
    let outcome = state
        .pipeline
        .process_batch_acked(&events, &state.acks, None, &ingest)
        .await;
    if let Some(e) = outcome.unavailable {
        debug!(samples = events.len(), accepted = outcome.accepted, error = %e, "Remote Write request not fully taken");
        state.metrics.inc_requests_error("prometheus_rw");
        state.metrics.record_backpressure();
        return Err(RwError::service_unavailable("server is overloaded"));
    }
    if let Some(e) = outcome.first_rejection {
        state.metrics.inc_requests_error("prometheus_rw");
        return Err(RwError::bad_request(&e.public_message()));
    }

    state.metrics.inc_requests_success("prometheus_rw");
    Ok(StatusCode::NO_CONTENT)
}

/// Whether the request declares Remote Write 2.0 in its `Content-Type`
/// (`proto=io.prometheus.write.v2.Request`).
fn is_write_v2(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("io.prometheus.write.v2"))
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

/// Prometheus Remote Write error response.
///
/// Per spec: 400 for bad data (non-retriable), 5xx for transient errors (retriable).
/// Body is a human-readable error string (not JSON).
struct RwError {
    status: StatusCode,
    message: String,
}

impl RwError {
    fn bad_request(msg: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: msg.to_string(),
        }
    }

    fn unsupported_media(msg: &str) -> Self {
        Self {
            status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
            message: msg.to_string(),
        }
    }

    fn service_unavailable(msg: &str) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: msg.to_string(),
        }
    }
}

impl IntoResponse for RwError {
    fn into_response(self) -> Response {
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            let retry_after = axum::http::HeaderValue::from(RETRY_AFTER_SECS);
            return (
                self.status,
                [(axum::http::header::RETRY_AFTER, retry_after)],
                self.message,
            )
                .into_response();
        }
        (self.status, self.message).into_response()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = PrometheusRwConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.bind_address, "0.0.0.0:9091");
        assert_eq!(config.mode, "native");
        assert_eq!(config.max_body_size, 10 * 1024 * 1024);
        assert_eq!(config.request_timeout_ms, 30_000);
    }

    /// A request inside the 64 MiB decompressed limit that would decode into
    /// gigabytes is refused before the decode: one series of empty samples
    /// past the record cap, and a 1 MiB label the native conversion copies
    /// into each of 100 samples. A real series is admitted.
    #[test]
    fn a_write_request_over_its_decode_budget_is_refused() {
        use crate::server::budget::{MAX_COPIED_BYTES, MAX_RECORDS, admit};

        let series = |labels: Vec<proto::Label>, samples: usize| proto::WriteRequest {
            timeseries: vec![proto::TimeSeries {
                labels,
                samples: vec![proto::Sample::default(); samples],
                ..Default::default()
            }],
            ..Default::default()
        };
        let label = |value: String| proto::Label {
            name: "__name__".to_string(),
            value,
        };
        const { assert!(100 << 20 > MAX_COPIED_BYTES) };
        for (name, request, refused) in [
            ("a real series", series(vec![label("up".into())], 100), None),
            (
                "samples past the cap",
                series(vec![], MAX_RECORDS + 1),
                Some("records"),
            ),
            (
                "a large label over many samples",
                series(vec![label("x".repeat(1 << 20))], 100),
                Some("shared bytes"),
            ),
        ] {
            let body = request.encode_to_vec();
            match (
                admit(&body, &WRITE_REQUEST, "remote write request"),
                refused,
            ) {
                (Ok(()), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (got, want) => panic!("{name}: got {got:?}, want refusal {want:?}"),
            }
        }
    }

    // -----------------------------------------------------------------
    // Security: decompression bomb protection
    // -----------------------------------------------------------------

    /// Build a valid snappy block with a specific reported uncompressed size.
    /// The snappy block format is: varint(uncompressed_length) + compressed_data.
    /// We construct a blob that claims a very large uncompressed size.
    fn snappy_blob_claiming_size(size: u64) -> Vec<u8> {
        let mut blob = Vec::new();
        // Encode `size` as varint
        let mut n = size;
        while n >= 0x80 {
            blob.push(((n & 0x7f) | 0x80) as u8);
            n >>= 7;
        }
        blob.push(n as u8);
        // Append a valid but minimal compressed section (single literal zero byte).
        // 0x00 = tag byte for 1-byte literal, 0x00 = the literal byte
        blob.push(0x00);
        blob.push(0x00);
        blob
    }

    /// A claim is refused past the size limit, or past what the body's own bytes
    /// could decode to, before anything is allocated. Real encoder output passes,
    /// zeros included, which compress as far as snappy goes.
    #[test]
    fn a_claimed_length_is_held_to_the_limit_and_the_body() {
        let compress = |raw: &[u8]| snap::raw::Encoder::new().compress_vec(raw).unwrap();
        let metrics = br#"{"metric":"http_requests_total","value":42}"#.repeat(100);
        let zeros = vec![0u8; 1 << 20];
        let at_limit = vec![0u8; MAX_DECOMPRESSED_SIZE / SNAPPY_MAX_RATIO + 16];
        let mut padded_at_limit = snappy_blob_claiming_size(MAX_DECOMPRESSED_SIZE as u64);
        padded_at_limit.extend_from_slice(&at_limit);

        let cases: [(&str, Vec<u8>, std::result::Result<usize, ()>); 7] = [
            ("encoded metrics", compress(&metrics), Ok(metrics.len())),
            ("encoded zeros", compress(&zeros), Ok(zeros.len())),
            ("empty", vec![], Ok(0)),
            (
                "a body that can reach the limit",
                padded_at_limit,
                Ok(MAX_DECOMPRESSED_SIZE),
            ),
            (
                "a 6-byte body claiming 64 MiB",
                snappy_blob_claiming_size(64 << 20),
                Err(()),
            ),
            (
                "a claim past the limit",
                snappy_blob_claiming_size(1 << 30),
                Err(()),
            ),
            ("a length that never ends", vec![0xff; 10], Err(())),
        ];
        for (name, body, want) in cases {
            assert_eq!(claimed_len(&body).map_err(|_| ()), want, "{name}");
        }
        assert_eq!(
            claimed_len(&snappy_blob_claiming_size(1 << 30)),
            Err(Claim::TooBig(1 << 30))
        );
        assert!(matches!(
            claimed_len(&snappy_blob_claiming_size(64 << 20)),
            Err(Claim::Malformed(_))
        ));
    }
}
