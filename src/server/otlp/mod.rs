// Project:   dfe-receiver
// File:      src/server/otlp/mod.rs
// Purpose:   OTLP gRPC + HTTP receiver (OpenTelemetry Protocol)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! OTLP (OpenTelemetry Protocol) receiver.
//!
//! Accepts logs, metrics, and traces via:
//! - gRPC on port 4317 (standard OTLP gRPC port)
//! - HTTP on port 4318 (standard OTLP HTTP port)
//!
//! Converts OTLP protobuf messages to JSON and feeds them into the
//! processing pipeline. Supports two conversion modes:
//!
//! - **`hyperdx`**: JSON matching the OTel ClickHouse exporter schema
//!   for direct dfe-hyperdx compatibility
//! - **`generic`**: Normalised JSON envelope for custom routing

pub mod convert;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod convert_metric_detail_tests;
pub mod estimate;
mod service;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::Request;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{Next, from_fn, from_fn_with_state, map_response};
use axum::response::{IntoResponse, Response};
use scalo::tls::ServerTlsOptions;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tonic::service::{InterceptorLayer, Routes};
use tonic::transport::server::TcpIncoming;
use tower_http::timeout::TimeoutLayer;
use tracing::info;

use crate::config::{AuthMode, OtlpConfig};
use crate::error::{Error, RETRY_AFTER_SECS, Result};
use crate::metrics::Metrics;
use crate::pipeline::{Acks, PipelineState};
use crate::relay::gate::Gate;
use crate::server::auth::{TokenAuth, grpc_auth_interceptor, token_auth_middleware};
use crate::server::drain::{Cutter, drain_or_cut};
use crate::server::grpc::{plain_connections, tls_connections};
use crate::server::http::{Accept, ShedState, create_auth_state, shed_under_pressure};
use crate::server::listen::listen;
use crate::server::tls::{Handshake, grpc_options, load_server_tls};
use crate::server::traits::{BoundAddr, Listeners, ProtocolHandler};
use service::Exports;

/// The transport label both OTLP listeners count under.
const TRANSPORT: &str = "otlp";

#[doc(hidden)]
pub use scalo::transport::otlp::proto as pb;

// ---------------------------------------------------------------------------
// gRPC server runner
// ---------------------------------------------------------------------------

/// Answer OTLP/HTTP, which has a port of its own, as a method that isn't there.
async fn grpc_paths_alone(request: Request, next: Next) -> Response {
    if request.uri().path().starts_with("/v1/") {
        return Status::unimplemented("").into_http();
    }
    next.run(request).await
}

/// Run the OTLP gRPC server on the specified address.
async fn run_grpc_server(
    config: &OtlpConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
    shutdown: CancellationToken,
    bound: &BoundAddr,
) -> Result<()> {
    let addr: SocketAddr = config
        .grpc_bind_address
        .parse()
        .map_err(|e| Error::Config(format!("invalid OTLP gRPC bind address: {e}")))?;

    let mode = config.mode;
    let pipeline_server = pipeline.config().server;
    let shared_config = pipeline.shared_config();
    let request_timeout =
        Duration::from_millis(pipeline_server.request_timeout_ms) + acks.max_hold();
    let relays = Gate::of(&pipeline);
    let exports = Exports {
        pipeline,
        metrics: metrics.clone(),
        mode,
        block_acks: acks.clone(),
        acks,
        retry_after: None,
    };
    let mut routes = service::router(exports, config.max_message_size, request_timeout)?;

    let tls = load_server_tls(&config.tls, &pipeline_server.connections, grpc_options()).await?;

    // Build auth interceptor if configured.
    //
    // A failure here is fatal, not a downgrade: `auth_state: None` registers
    // the logs/traces/metrics routes with no interceptor, so degrading would
    // serve three wide-open OTLP endpoints and report a successful start.
    // A service registered with no interceptor takes no reload: turning auth on
    // or off on this port is a restart.
    let auth_state = if config.auth.mode != AuthMode::None {
        let created = create_auth_state(
            shared_config,
            &config.auth,
            |config| &config.otlp.auth,
            Handshake::of(&config.tls),
            TRANSPORT,
            shutdown.clone(),
        );
        Some(created.await?)
    } else {
        None
    };
    if let Some(auth) = auth_state {
        let interceptor = grpc_auth_interceptor(auth, metrics.clone(), TRANSPORT, relays);
        routes = routes.route_layer(InterceptorLayer::new(interceptor));
    }
    let routes = routes.route_layer(from_fn(grpc_paths_alone));
    // tonic's own fallback answers a method that isn't there.
    let routes = Routes::default().into_axum_router().merge(routes);

    let accept = Accept::new(&pipeline_server, metrics.clone(), TRANSPORT);
    let port = crate::server::grpc::tonic_limits(
        tonic::transport::Server::builder(),
        &accept.limits,
        request_timeout,
    )
    .add_routes(Routes::from(routes));

    // Bound here rather than inside tonic, which keeps the address it took to itself.
    // serve_with_incoming_shutdown drops the builder's TCP settings, so they go on the TcpIncoming.
    let listener =
        listen(addr).map_err(|e| Error::Server(format!("OTLP gRPC server error: {e}")))?;
    let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
    let _serving = bound.publish(&incoming.local_addr());

    info!(addr = %addr, mode = ?mode, tls = tls.is_some(), "OTLP gRPC server listening");

    let cut = Cutter::default();
    let stop = shutdown.clone().cancelled_owned();
    let serving = async {
        match tls {
            Some(tls) => {
                let connections = tls_connections(incoming, accept, &cut, &shutdown, tls);
                port.serve_with_incoming_shutdown(connections, stop).await
            }
            None => {
                let connections = plain_connections(incoming, accept, &cut, &shutdown);
                port.serve_with_incoming_shutdown(connections, stop).await
            }
        }
    };
    let served = drain_or_cut(serving, &shutdown, &cut, TRANSPORT).await;
    served.map_err(|e| Error::Server(format!("OTLP gRPC server error: {e}")))?;

    info!("OTLP gRPC server stopped");
    Ok(())
}

// ---------------------------------------------------------------------------
// HTTP server runner (OTLP HTTP on port 4318)
// ---------------------------------------------------------------------------

/// Answer the gRPC methods, which have a port of their own, as paths that aren't
/// there, and read an export that doesn't say it is JSON as protobuf.
async fn http_paths_alone(mut request: Request, next: Next) -> Response {
    if !request.uri().path().starts_with("/v1/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let media = request.headers().get(CONTENT_TYPE);
    let is_json = media
        .and_then(|media| media.to_str().ok())
        .is_some_and(|media| media.contains("json"));
    if !is_json {
        let protobuf = HeaderValue::from_static("application/x-protobuf");
        request.headers_mut().insert(CONTENT_TYPE, protobuf);
    }
    next.run(request).await
}

/// Answer a request on `app` that takes longer than `limit` with a 408, and
/// count it.
fn time_out(app: Router, limit: Duration, metrics: Arc<Metrics>) -> Router {
    let count = move |response: Response| {
        if response.status() == StatusCode::REQUEST_TIMEOUT {
            metrics.inc_request_timeout(TRANSPORT);
            metrics.inc_requests_error(TRANSPORT);
        }
        std::future::ready(response)
    };
    app.layer(TimeoutLayer::with_status_code(
        StatusCode::REQUEST_TIMEOUT,
        limit,
    ))
    .layer(map_response(count))
}

/// Run the OTLP HTTP server for `/v1/logs`, `/v1/metrics`, `/v1/traces`.
async fn run_http_server(
    config: &OtlpConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
    shutdown: CancellationToken,
    bound: &BoundAddr,
) -> Result<()> {
    let addr: SocketAddr = config
        .http_bind_address
        .parse()
        .map_err(|e| Error::Config(format!("invalid OTLP HTTP bind address: {e}")))?;

    let mode = config.mode;

    // `server.ip_filter` and `server.rate_limit` govern the ingest surface, not
    // one port of it. The gRPC endpoint on 4317 takes the filter in its accept
    // stream and no rate limit: there is no HTTP layer there to count.
    let server = pipeline.config().server;

    let request_timeout = Duration::from_millis(server.request_timeout_ms);
    let block_acks = acks.clone();
    // An HTTP exporter sends no deadline, so its hold is configured.
    let acks = acks.holding_at_most(Duration::from_millis(config.http_max_hold_ms));
    let max_hold = request_timeout + acks.max_hold();
    let shed: ShedState = (Arc::clone(&pipeline), Arc::clone(&metrics), TRANSPORT);
    let relays = Gate::of(&pipeline);
    let shared_config = pipeline.shared_config();
    let exports = Exports {
        pipeline,
        metrics: metrics.clone(),
        mode,
        acks,
        block_acks,
        retry_after: Some(Duration::from_secs(RETRY_AFTER_SECS)),
    };
    let routes = service::router(exports, server.max_body_size, max_hold)?;

    // `otlp.auth` and `otlp.tls` describe the OTLP receiver, not one half of
    // it. Both endpoints carry the same signals, so applying either to the gRPC
    // server alone leaves 4318 as an unauthenticated plaintext door beside a
    // closed 4317 -- with the config, and the startup log, reading as though
    // both were shut.
    let auth_state = create_auth_state(
        shared_config,
        &config.auth,
        |config| &config.otlp.auth,
        Handshake::of(&config.tls),
        TRANSPORT,
        shutdown.clone(),
    )
    .await?;

    let app = routes
        .route_layer(from_fn(http_paths_alone))
        .layer(from_fn_with_state(shed, shed_under_pressure))
        .layer(from_fn_with_state(
            TokenAuth::new(auth_state, metrics.clone(), TRANSPORT, relays),
            token_auth_middleware,
        ));
    let app = time_out(app, request_timeout, metrics.clone());
    let app = crate::server::http::apply_server_limits(app, &server, metrics.clone(), TRANSPORT)?;

    let listener =
        listen(addr).map_err(|e| Error::Server(format!("failed to bind OTLP HTTP: {e}")))?;

    // The same `tls:` block the gRPC endpoint uses.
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
        info!(addr = %addr, mode = ?mode, tls = true, "OTLP HTTP server listening");
        crate::server::http::run_tls_server(listener, app, tls, accept, shutdown).await?;
    } else {
        info!(addr = %addr, mode = ?mode, tls = false, "OTLP HTTP server listening");
        // The shared accept loop, not `axum::serve`: it runs the IP filter and
        // puts the peer address on each request for the rate limiter.
        crate::server::http::run_plain_server(listener, app, accept, shutdown).await?;
    }

    info!("OTLP HTTP server stopped");
    Ok(())
}

// ---------------------------------------------------------------------------
// ProtocolHandler implementation
// ---------------------------------------------------------------------------

/// OTLP protocol handler -- runs gRPC (4317) and HTTP (4318) servers.
pub struct OtlpHandler {
    config: OtlpConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    grpc_bound: BoundAddr,
    http_bound: BoundAddr,
}

impl OtlpHandler {
    pub fn new(config: OtlpConfig, pipeline: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        Self {
            config,
            pipeline,
            metrics,
            grpc_bound: BoundAddr::default(),
            http_bound: BoundAddr::default(),
        }
    }

    /// The address the gRPC listener bound, once [`ProtocolHandler::start`] binds it.
    #[must_use]
    pub fn grpc_bound_addr(&self) -> BoundAddr {
        self.grpc_bound.clone()
    }

    /// The address the HTTP listener bound, once [`ProtocolHandler::start`] binds it.
    #[must_use]
    pub fn http_bound_addr(&self) -> BoundAddr {
        self.http_bound.clone()
    }
}

#[async_trait::async_trait]
impl ProtocolHandler for OtlpHandler {
    fn name(&self) -> &'static str {
        "otlp"
    }

    fn bind_address(&self) -> &str {
        &self.config.grpc_bind_address
    }

    fn listeners(&self) -> Vec<BoundAddr> {
        vec![self.grpc_bound.clone(), self.http_bound.clone()]
    }

    async fn start(&self, shutdown: CancellationToken) -> Result<()> {
        let mut listeners = Listeners::default();
        // One setting and one held-byte ceiling for both endpoints, holding no
        // longer than the server-wide request timeout both run under.
        let request_timeout =
            Duration::from_millis(self.pipeline.config().server.request_timeout_ms);
        let acks = self
            .pipeline
            .acks("otlp", self.config.acknowledgements, Some(request_timeout));

        let grpc_config = self.config.clone();
        let grpc_pipeline = self.pipeline.clone();
        let grpc_metrics = self.metrics.clone();
        let grpc_acks = acks.clone();
        let grpc_shutdown = shutdown.clone();
        let grpc_bound = self.grpc_bound.clone();
        listeners.spawn("OTLP gRPC", async move {
            run_grpc_server(
                &grpc_config,
                grpc_pipeline,
                grpc_metrics,
                grpc_acks,
                grpc_shutdown,
                &grpc_bound,
            )
            .await
        });

        let http_config = self.config.clone();
        let http_pipeline = self.pipeline.clone();
        let http_metrics = self.metrics.clone();
        let http_shutdown = shutdown.clone();
        let http_bound = self.http_bound.clone();
        listeners.spawn("OTLP HTTP", async move {
            run_http_server(
                &http_config,
                http_pipeline,
                http_metrics,
                acks,
                http_shutdown,
                &http_bound,
            )
            .await
        });

        listeners.run(&shutdown).await?;

        info!("OTLP handler stopped");
        Ok(())
    }
}
