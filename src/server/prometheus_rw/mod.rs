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
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Router};
use prost::Message;
use scalo::compression::{Codec, Compression, CompressionError, CompressorPool};
use scalo::tls::ServerTlsOptions;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::config::PrometheusRwConfig;
use crate::error::{Error, RETRY_AFTER_SECS, Result};
use crate::metrics::Metrics;
use crate::pipeline::{Acks, PipelineState};
use crate::server::auth::{TokenAuth, principal_or_listener};
use crate::server::budget::{self, Field, Shape};
use crate::server::charged::{count_refusal, hold_here, take_here};
use crate::server::http::{Accept, create_auth_state};
use crate::server::listen::listen;
use crate::server::tls::{Handshake, load_server_tls};
use crate::server::traits::{BoundAddr, ProtocolHandler};
use crate::tenancy::{Ingest, Principal};

use self::convert::{PrometheusRwMode, write_request_to_json};

/// The transport label the remote-write listener counts under.
const TRANSPORT: &str = "prometheus_rw";

/// Sampled counter for bodies that decoded to no series (log 1 in 100).
static EMPTY_DECODES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

static LABEL: Shape = Shape::entry(&[]);
// A series' labels are copied into every record it makes.
static SERIES_LABEL: Shape = Shape::shared(&[]);
static SAMPLE: Shape = Shape::record(256, 14, &[]);
// A record of its own in native mode, and part of the series' last in the rest.
static EXEMPLAR: Shape = Shape::record(256, 14, &[Field::many::<proto::Label>(1, &LABEL)]).rides();
static BUCKET_SPAN: Shape = Shape::value(0, 0, &[]).gaps();
static HISTOGRAM: Shape = Shape::record(
    800,
    40,
    &[
        Field::many::<proto::BucketSpan>(8, &BUCKET_SPAN),
        Field::varints(9).valued(0, 1),
        Field::fixed64s(10).valued(0, 1),
        Field::many::<proto::BucketSpan>(11, &BUCKET_SPAN),
        Field::varints(12).valued(0, 1),
        Field::fixed64s(13).valued(0, 1),
        Field::fixed64s(16).valued(0, 1),
    ],
);
static TIME_SERIES: Shape = Shape::group(&[
    Field::many::<proto::Label>(1, &SERIES_LABEL),
    Field::many::<proto::Sample>(2, &SAMPLE),
    Field::many::<proto::Exemplar>(3, &EXEMPLAR),
    Field::many::<proto::Histogram>(4, &HISTOGRAM),
]);
static METADATA: Shape = Shape::unwritten(&[]);
static WRITE_REQUEST: Shape = Shape::group(&[
    Field::many::<proto::TimeSeries>(1, &TIME_SERIES),
    // Each is indexed by its metric's name as well.
    Field::many::<(proto::MetricMetadata, [u64; 8])>(3, &METADATA),
]);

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
    let mode = config.mode;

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
            (Arc::clone(&pipeline), metrics.clone(), TRANSPORT),
            crate::server::http::shed_under_pressure,
        ))
        .layer(axum::middleware::from_fn_with_state(
            TokenAuth::new(auth_state, metrics.clone(), TRANSPORT),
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
        .map_err(|e| Error::Config(format!("invalid Prometheus RW bind address: {e}")))?;

    let listener =
        listen(addr).map_err(|e| Error::Server(format!("Prometheus RW failed to bind: {e}")))?;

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

/// The snappy decoders write requests share.
static SNAPPY: LazyLock<std::result::Result<CompressorPool, CompressionError>> =
    LazyLock::new(|| CompressorPool::new(Compression::new(Codec::Snappy)));

/// A Remote Write body's snappy block, decoded. The length the block claims
/// is checked against the 64 MiB limit and against what the body's
/// own size could decode to before anything is allocated.
///
/// # Errors
///
/// `FileTooLarge` for a claim past the limit, `InvalidData` for a block that
/// is not snappy or claims more than its bytes could hold.
pub fn decompress(body: &[u8]) -> std::io::Result<Vec<u8>> {
    let pool = SNAPPY.as_ref().map_err(std::io::Error::other)?;
    let mut out = Vec::new();
    pool.decompress_into(body, &mut out, MAX_DECOMPRESSED_SIZE)?;
    Ok(out)
}

/// The message on a retryable answer.
const OVERLOADED: &str = "server is overloaded";

/// The memory a decompressed write request takes, refused past `cap` bytes.
///
/// # Errors
///
/// [`Error::Validation`] naming what the request is over.
pub fn admit(body: &[u8], cap: usize) -> Result<usize> {
    budget::admit(body, &WRITE_REQUEST, "remote write request", cap)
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

    let no_room = |e: Error| {
        debug!(error = %e, "Remote Write request refused");
        count_refusal(&state.metrics, TRANSPORT, &e);
        if e.is_retryable() {
            RwError::service_unavailable(OVERLOADED)
        } else {
            RwError::bad_request(&e.to_string())
        }
    };
    // A block opens with its decoded length. A longer claim is refused below.
    let claimed = prost::decode_length_delimiter(&*body).unwrap_or(0);
    if claimed <= MAX_DECOMPRESSED_SIZE {
        hold_here(body.len() + claimed).map_err(no_room)?;
    }
    let decompressed = decompress(&body).map_err(|e| {
        state.metrics.inc_requests_error("prometheus_rw");
        let mut refused = RwError::bad_request(&format!("snappy decompression failed: {e}"));
        // A claim past the limit is valid snappy, so only a bad block is a parse failure.
        if e.kind() == std::io::ErrorKind::FileTooLarge {
            refused.status = StatusCode::PAYLOAD_TOO_LARGE;
        } else {
            state.metrics.inc_parse_failure("prometheus_rw");
        }
        refused
    })?;
    drop(body);

    // Before the decode, which an over-budget request could make gigabytes of.
    admit(&decompressed, state.pipeline.request_cap())
        .and_then(hold_here)
        .map_err(no_room)?;

    // Protobuf decode
    let request = proto::WriteRequest::decode(decompressed.as_slice()).map_err(|e| {
        state.metrics.inc_parse_failure("prometheus_rw");
        state.metrics.inc_requests_error("prometheus_rw");
        RwError::bad_request(&format!("protobuf decode failed: {e}"))
    })?;

    let decoded_from = decompressed.len();
    drop(decompressed);

    // A body that held bytes and no series or metadata read as nothing we
    // know, and the sender is told it was taken. Counted so it shows.
    if request.timeseries.is_empty() && request.metadata.is_empty() && decoded_from > 0 {
        state.metrics.inc_empty_decode("prometheus_rw");
        if scalo::logger::log_sampled(&EMPTY_DECODES, 100) {
            warn!(
                bytes = decoded_from,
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
    let samples = events.len();
    let reserved = take_here(&state.pipeline);
    let outcome = state
        .pipeline
        .process_reserved(reserved, events, &state.acks, None, &ingest)
        .await;
    if let Some(e) = outcome.unavailable {
        debug!(samples, accepted = outcome.accepted, error = %e, "Remote Write request not fully taken");
        state.metrics.inc_requests_error("prometheus_rw");
        state.metrics.record_backpressure();
        return Err(RwError::service_unavailable(OVERLOADED));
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
        assert_eq!(config.mode, PrometheusRwMode::Native);
        assert_eq!(config.max_body_size, 10 * 1024 * 1024);
        assert_eq!(config.request_timeout_ms, 30_000);
    }

    /// A request past the memory cap is refused before the decode, and a real
    /// one is admitted.
    #[test]
    fn a_write_request_over_its_budget_is_refused() {
        use crate::pipeline::reserve::DEFAULT_CAP;
        use crate::server::budget::MAX_RECORDS;

        let series = |labels: Vec<proto::Label>, samples: usize| proto::TimeSeries {
            labels,
            samples: vec![proto::Sample::default(); samples],
            ..Default::default()
        };
        let label = |value: String| proto::Label {
            name: "__name__".to_string(),
            value,
        };
        let long = || vec![label("x".repeat(1 << 20))];
        let gaps = proto::Histogram {
            positive_spans: vec![
                proto::BucketSpan {
                    offset: 1000,
                    length: 0,
                };
                4
            ],
            ..Default::default()
        };
        let over = Some("server.max_request_memory");
        for (name, timeseries, refused) in [
            ("a real series", series(vec![label("up".into())], 100), None),
            (
                "samples past the limit",
                series(vec![], MAX_RECORDS + 1),
                Some("records"),
            ),
            ("a large label over many samples", series(long(), 128), over),
            (
                "a large label over many exemplars",
                proto::TimeSeries {
                    exemplars: vec![proto::Exemplar::default(); 128],
                    ..series(long(), 1)
                },
                over,
            ),
            (
                "histograms of nothing but gaps",
                proto::TimeSeries {
                    histograms: vec![gaps; 10_000],
                    ..Default::default()
                },
                over,
            ),
        ] {
            let body = proto::WriteRequest {
                timeseries: vec![timeseries],
                ..Default::default()
            }
            .encode_to_vec();
            match (admit(&body, DEFAULT_CAP), refused) {
                (Ok(_), None) => {}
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

    /// A claim past the size limit, or past what the body's own bytes could
    /// decode to, is refused before anything is allocated. Real encoder output
    /// decodes, zeros included, which compress as far as snappy goes.
    #[test]
    fn a_claimed_length_is_held_to_the_limit_and_the_body() {
        use std::io::ErrorKind::{FileTooLarge, InvalidData};
        let compress = |raw: &[u8]| snap::raw::Encoder::new().compress_vec(raw).unwrap();
        let metrics = br#"{"metric":"http_requests_total","value":42}"#.repeat(100);
        let zeros = vec![0u8; 1 << 20];

        let cases: [(
            &str,
            Vec<u8>,
            std::result::Result<usize, std::io::ErrorKind>,
        ); 5] = [
            ("encoded metrics", compress(&metrics), Ok(metrics.len())),
            ("encoded zeros", compress(&zeros), Ok(zeros.len())),
            (
                "a 6-byte body claiming 64 MiB",
                snappy_blob_claiming_size(64 << 20),
                Err(InvalidData),
            ),
            (
                "a claim past the limit",
                snappy_blob_claiming_size(1 << 30),
                Err(FileTooLarge),
            ),
            ("a length that never ends", vec![0xff; 10], Err(InvalidData)),
        ];
        for (name, body, want) in cases {
            let got = decompress(&body).map(|d| d.len()).map_err(|e| e.kind());
            assert_eq!(got, want, "{name}");
        }
    }
}
