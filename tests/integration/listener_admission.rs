// Project:   dfe-receiver
// File:      tests/integration/listener_admission.rs
// Purpose:   server.ip_filter and server.rate_limit reach every listener
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `server.ip_filter` and `server.rate_limit` read as controls on the
//! receiver's ingest surface, so every listener has to honour them.
//!
//! Every filter test here runs its listener twice: once with the peer admitted,
//! which proves the listener bound and answers, and once with it barred. The
//! first half is what tells a rejection apart from a listener that never
//! started -- both refuse a connection, and the assertion on its own cannot see
//! the difference.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
// Test helpers build a PipelineState inline; the config structs put the future
// just over clippy's 16 KiB threshold. Mirrors the lib crate's allow (main.rs).
#![allow(clippy::large_futures)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dfe_receiver::config::AuthMode;
use dfe_receiver::config::{Config, SharedConfig};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::fluent::FluentHandler;
use dfe_receiver::server::gelf::GelfHandler;
use dfe_receiver::server::grpc::GrpcVectorHandler;
use dfe_receiver::server::lumberjack::LumberjackHandler;
#[cfg(feature = "otlp")]
use dfe_receiver::server::otlp::OtlpHandler;
use dfe_receiver::server::prometheus_rw::PrometheusRwHandler;
use dfe_receiver::server::splunk_hec::SplunkHecHandler;
use dfe_receiver::server::syslog::SyslogHandler;
use dfe_receiver::server::traits::{BoundAddr, ProtocolHandler};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpStream, UdpSocket};
use tokio_util::sync::CancellationToken;

/// A config that starts, with nothing but the always-on HTTP listener enabled.
fn base_config() -> Config {
    let mut config = Config::default();
    config.server.bind_address = "127.0.0.1:0".to_string();
    config.server.auth.mode = AuthMode::None;
    // The loader on its memory transport: accepted, sent nowhere, no broker.
    config.destinations.default = "loader".into();
    config.loader.transport = "memory".to_string();
    config
}

/// Bar every loopback source, which is where the test client connects from.
fn deny_loopback(config: &mut Config) {
    config.server.ip_filter.mode = "denylist".to_string();
    config.server.ip_filter.cidrs = vec!["127.0.0.0/8".to_string(), "::1/128".to_string()];
}

/// Admit one range and nothing else.
fn allow_only(config: &mut Config, cidr: &str) {
    config.server.ip_filter.mode = "allowlist".to_string();
    config.server.ip_filter.cidrs = vec![cidr.to_string()];
}

/// Four requests a second with a burst of two, so a handful in parallel
/// overruns it.
///
/// Deliberately not one per second: that is the single value where reading
/// `requests_per_second` as a rate and reading it as an interval agree, so a
/// test set there cannot tell the two apart.
fn throttle_hard(config: &mut Config) {
    config.server.rate_limit.enabled = true;
    config.server.rate_limit.requests_per_second = 4;
    config.server.rate_limit.burst = 2;
}

async fn pipeline_for(config: &Config) -> Arc<PipelineState> {
    Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("build pipeline"),
    )
}

/// Spawn a handler and wait for the listener behind `bound` to bind.
///
/// Knowing the bind landed is what tells a listener that rejected the peer
/// from one that never started: both refuse a connection.
async fn spawn(
    handler: Box<dyn ProtocolHandler>,
    bound: BoundAddr,
) -> (CancellationToken, SocketAddr) {
    let name = handler.name();
    let shutdown = CancellationToken::new();
    let handler_shutdown = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(handler_shutdown).await });
    let addr = crate::common::bound_addr(name, &bound, &mut task).await;
    (shutdown, addr)
}

/// Whether an admitted peer keeps its session.
///
/// A listener that admits the connection waits for the client to speak first,
/// so the read blocks until the timeout. One that rejected it has already
/// dropped the stream and the read returns EOF.
async fn session_held(addr: SocketAddr) -> bool {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("the listener must be bound");
    let mut buf = [0u8; 1];
    tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf))
        .await
        .is_err()
}

/// Whether a barred peer sees the connection close with nothing sent.
///
/// Connecting must succeed: the kernel completes the handshake for a bound
/// port whatever the accept loop then does with the stream, so a refused
/// connection means no listener, not a rejection.
async fn connection_closed_immediately(addr: SocketAddr) -> bool {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("the listener must be bound -- a refused connection is not a rejection");
    let mut buf = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
    // EOF or a reset both say the listener let go of the connection.
    matches!(read, Ok(Ok(0) | Err(_)))
}

/// Fire requests in parallel from the loopback peer and report the statuses.
///
/// The `X-Forwarded-For` differs per request and comes from an untrusted peer,
/// so every request still spends the one loopback budget.
async fn parallel_post(url: String, count: usize) -> Vec<u16> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    let mut handles = Vec::with_capacity(count);
    for n in 0..count {
        let client = client.clone();
        let url = url.clone();
        handles.push(tokio::spawn(async move {
            client
                .post(url)
                .header("x-forwarded-for", format!("192.0.2.{n}"))
                .body("{}")
                .send()
                .await
                .expect("request")
                .status()
                .as_u16()
        }));
    }

    let mut statuses = Vec::with_capacity(count);
    for handle in handles {
        statuses.push(handle.await.expect("task"));
    }
    statuses
}

/// One POST, with the transport error kept rather than unwrapped.
async fn post_once(url: &str, content_type: &str, body: &'static [u8]) -> reqwest::Result<u16> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap()
        .post(url)
        .header("content-type", content_type)
        .body(body)
        .send()
        .await
        .map(|r| r.status().as_u16())
}

/// Build a protocol handler over a config and the pipeline behind it, with
/// the address cell of the listener under test.
type Build = dyn Fn(&Config, Arc<PipelineState>) -> (Box<dyn ProtocolHandler>, BoundAddr);

/// Start one handler and wait for the listener under test to bind.
async fn start(config: &Config, build: &Build) -> (CancellationToken, SocketAddr) {
    let pipeline = pipeline_for(config).await;
    let (handler, bound) = build(config, pipeline);
    spawn(handler, bound).await
}

/// The ingest endpoint of one HTTP listener.
struct Endpoint {
    protocol: &'static str,
    path: &'static str,
    content_type: &'static str,
    body: &'static [u8],
}

/// A raw TCP listener holds a session for an admitted peer and drops a barred
/// one.
async fn tcp_honours_the_shared_ip_filter(
    protocol: &str,
    configure: &dyn Fn(&mut Config),
    build: &Build,
) {
    // Positive control: no filter, so the peer is admitted.
    let mut config = base_config();
    configure(&mut config);
    let (shutdown, addr) = start(&config, build).await;
    assert!(
        session_held(addr).await,
        "{protocol} must hold a session for an admitted peer"
    );
    shutdown.cancel();

    // Same listener, loopback barred.
    let mut config = base_config();
    configure(&mut config);
    deny_loopback(&mut config);
    let (shutdown, addr) = start(&config, build).await;
    assert!(
        connection_closed_immediately(addr).await,
        "a denied peer must not hold a {protocol} session"
    );
    shutdown.cancel();
}

/// An HTTP listener answers an admitted peer and drops a barred one.
async fn http_honours_the_shared_ip_filter(
    endpoint: &Endpoint,
    configure: &dyn Fn(&mut Config),
    build: &Build,
) {
    let Endpoint {
        protocol,
        path,
        content_type,
        body,
    } = *endpoint;

    // Positive control: no filter, so the request is served.
    let mut config = base_config();
    configure(&mut config);
    let (shutdown, addr) = start(&config, build).await;
    let answered = post_once(&format!("http://{addr}{path}"), content_type, body).await;
    assert!(
        answered.is_ok(),
        "{protocol} must answer an admitted peer, got: {:?}",
        answered.err()
    );
    shutdown.cancel();

    // Same listener, loopback barred.
    let mut config = base_config();
    configure(&mut config);
    deny_loopback(&mut config);
    let (shutdown, addr) = start(&config, build).await;
    let response = post_once(&format!("http://{addr}{path}"), content_type, body).await;
    assert!(
        response.is_err(),
        "a denied peer must not reach {protocol}, got: {:?}",
        response.ok()
    );
    shutdown.cancel();
}

/// An HTTP listener serves inside the configured rate and answers 429 over it.
async fn http_honours_the_shared_rate_limit(
    endpoint: &Endpoint,
    configure: &dyn Fn(&mut Config),
    build: &Build,
) {
    let mut config = base_config();
    configure(&mut config);
    throttle_hard(&mut config);

    let (shutdown, addr) = start(&config, build).await;
    let statuses = parallel_post(format!("http://{addr}{}", endpoint.path), 20).await;

    assert!(
        statuses.iter().any(|status| *status != 429),
        "{} must serve the requests inside the burst, got: {statuses:?}",
        endpoint.protocol
    );
    assert!(
        statuses.contains(&429),
        "{} must throttle a source over the configured rate, got: {statuses:?}",
        endpoint.protocol
    );
    shutdown.cancel();
}

// ---------------------------------------------------------------------------
// Splunk HEC
// ---------------------------------------------------------------------------

const HEC: Endpoint = Endpoint {
    protocol: "HEC",
    path: "/services/collector/event",
    content_type: "application/json",
    body: br#"{"event":"x"}"#,
};

fn configure_hec(config: &mut Config) {
    config.splunk_hec.enabled = true;
    config.splunk_hec.bind_address = "127.0.0.1:0".to_string();
    config.splunk_hec.auth.mode = AuthMode::None;
}

fn build_hec(
    config: &Config,
    pipeline: Arc<PipelineState>,
) -> (Box<dyn ProtocolHandler>, BoundAddr) {
    let handler = SplunkHecHandler::new(
        config.splunk_hec.clone(),
        config.raw_capture_for(&config.splunk_hec.raw_capture),
        pipeline,
        Arc::new(Metrics::default()),
    );
    let bound = handler.bound_addr();
    (Box::new(handler), bound)
}

#[tokio::test]
async fn hec_applies_the_configured_ip_filter() {
    http_honours_the_shared_ip_filter(&HEC, &configure_hec, &build_hec).await;
}

#[tokio::test]
async fn hec_applies_the_configured_rate_limit() {
    http_honours_the_shared_rate_limit(&HEC, &configure_hec, &build_hec).await;
}

// ---------------------------------------------------------------------------
// Prometheus remote write
// ---------------------------------------------------------------------------

const PROMETHEUS_RW: Endpoint = Endpoint {
    protocol: "remote write",
    path: "/api/v1/write",
    content_type: "application/x-protobuf",
    body: b"x",
};

fn configure_rw(config: &mut Config) {
    config.prometheus_rw.enabled = true;
    config.prometheus_rw.bind_address = "127.0.0.1:0".to_string();
    config.prometheus_rw.auth.mode = AuthMode::None;
}

fn build_rw(
    config: &Config,
    pipeline: Arc<PipelineState>,
) -> (Box<dyn ProtocolHandler>, BoundAddr) {
    let handler = PrometheusRwHandler::new(
        config.prometheus_rw.clone(),
        pipeline,
        Arc::new(Metrics::default()),
    );
    let bound = handler.bound_addr();
    (Box::new(handler), bound)
}

#[tokio::test]
async fn prometheus_rw_applies_the_configured_ip_filter() {
    http_honours_the_shared_ip_filter(&PROMETHEUS_RW, &configure_rw, &build_rw).await;
}

#[tokio::test]
async fn prometheus_rw_applies_the_configured_rate_limit() {
    http_honours_the_shared_rate_limit(&PROMETHEUS_RW, &configure_rw, &build_rw).await;
}

// ---------------------------------------------------------------------------
// OTLP HTTP
// ---------------------------------------------------------------------------

#[cfg(feature = "otlp")]
const OTLP_HTTP: Endpoint = Endpoint {
    protocol: "OTLP HTTP",
    path: "/v1/logs",
    content_type: "application/x-protobuf",
    body: b"",
};

#[cfg(feature = "otlp")]
fn configure_otlp(config: &mut Config) {
    config.otlp.enabled = true;
    config.otlp.grpc_bind_address = "127.0.0.1:0".to_string();
    config.otlp.http_bind_address = "127.0.0.1:0".to_string();
    config.otlp.auth.mode = AuthMode::None;
}

#[cfg(feature = "otlp")]
fn build_otlp(
    config: &Config,
    pipeline: Arc<PipelineState>,
) -> (Box<dyn ProtocolHandler>, BoundAddr) {
    let handler = OtlpHandler::new(config.otlp.clone(), pipeline, Arc::new(Metrics::default()));
    let bound = handler.http_bound_addr();
    (Box::new(handler), bound)
}

#[cfg(feature = "otlp")]
#[tokio::test]
async fn otlp_http_applies_the_configured_ip_filter() {
    http_honours_the_shared_ip_filter(&OTLP_HTTP, &configure_otlp, &build_otlp).await;
}

#[cfg(feature = "otlp")]
#[tokio::test]
async fn otlp_http_applies_the_configured_rate_limit() {
    http_honours_the_shared_rate_limit(&OTLP_HTTP, &configure_otlp, &build_otlp).await;
}

// ---------------------------------------------------------------------------
// Raw TCP listeners
// ---------------------------------------------------------------------------

fn configure_fluent(config: &mut Config) {
    config.fluent.enabled = true;
    config.fluent.bind_address = "127.0.0.1:0".to_string();
}

fn build_fluent(
    config: &Config,
    pipeline: Arc<PipelineState>,
) -> (Box<dyn ProtocolHandler>, BoundAddr) {
    let handler = FluentHandler::new(
        config.fluent.clone(),
        pipeline,
        Arc::new(Metrics::default()),
    );
    let bound = handler.bound_addr();
    (Box::new(handler), bound)
}

fn configure_gelf(config: &mut Config) {
    config.gelf.enabled = true;
    config.gelf.bind_address = "127.0.0.1:0".to_string();
}

fn build_gelf(
    config: &Config,
    pipeline: Arc<PipelineState>,
) -> (Box<dyn ProtocolHandler>, BoundAddr) {
    let handler = GelfHandler::new(config.gelf.clone(), pipeline, Arc::new(Metrics::default()));
    let bound = handler.bound_addr();
    (Box::new(handler), bound)
}

fn configure_lumberjack(config: &mut Config) {
    config.lumberjack.enabled = true;
    config.lumberjack.bind_address = "127.0.0.1:0".to_string();
}

fn build_lumberjack(
    config: &Config,
    pipeline: Arc<PipelineState>,
) -> (Box<dyn ProtocolHandler>, BoundAddr) {
    let handler = LumberjackHandler::new(
        config.lumberjack.clone(),
        pipeline,
        Arc::new(Metrics::default()),
    );
    let bound = handler.bound_addr();
    (Box::new(handler), bound)
}

fn configure_syslog(config: &mut Config) {
    config.syslog.enabled = true;
    config.syslog.udp_bind_address = "127.0.0.1:0".to_string();
    config.syslog.tcp_bind_address = "127.0.0.1:0".to_string();
}

fn build_syslog(
    config: &Config,
    pipeline: Arc<PipelineState>,
) -> (Box<dyn ProtocolHandler>, BoundAddr) {
    let handler = SyslogHandler::new(
        config.syslog.clone(),
        config.raw_capture_for(&config.syslog.raw_capture),
        pipeline,
        Arc::new(Metrics::default()),
    );
    let bound = handler.tcp_bound_addr();
    (Box::new(handler), bound)
}

#[tokio::test]
async fn fluent_applies_the_configured_ip_filter() {
    tcp_honours_the_shared_ip_filter("Fluent Forward", &configure_fluent, &build_fluent).await;
}

#[tokio::test]
async fn gelf_applies_the_configured_ip_filter() {
    tcp_honours_the_shared_ip_filter("GELF", &configure_gelf, &build_gelf).await;
}

#[tokio::test]
async fn lumberjack_applies_the_configured_ip_filter() {
    tcp_honours_the_shared_ip_filter("Lumberjack", &configure_lumberjack, &build_lumberjack).await;
}

#[tokio::test]
async fn syslog_applies_the_configured_ip_filter_on_tcp() {
    tcp_honours_the_shared_ip_filter("syslog TCP", &configure_syslog, &build_syslog).await;
}

#[tokio::test]
async fn an_allowlist_admits_only_the_sources_it_names() {
    // The other arm of the filter enum, and the one an operator reaches for
    // first. A denylist test never runs it: an allowlist bars every source it
    // does not name, which is the opposite default.
    let mut config = base_config();
    configure_gelf(&mut config);
    allow_only(&mut config, "127.0.0.0/8");
    let (shutdown, addr) = start(&config, &build_gelf).await;
    assert!(
        session_held(addr).await,
        "an allowlisted peer must hold a session"
    );
    shutdown.cancel();

    let mut config = base_config();
    configure_gelf(&mut config);
    allow_only(&mut config, "10.0.0.0/8");
    let (shutdown, addr) = start(&config, &build_gelf).await;
    assert!(
        connection_closed_immediately(addr).await,
        "a peer outside the allowlist must be dropped"
    );
    shutdown.cancel();
}

// ---------------------------------------------------------------------------
// gRPC listeners
// ---------------------------------------------------------------------------

/// A gRPC listener, with how it is configured, built and called.
#[derive(Clone, Copy)]
enum GrpcPort {
    Vector,
    #[cfg(feature = "otlp")]
    Otlp,
}

impl GrpcPort {
    fn name(self) -> &'static str {
        match self {
            Self::Vector => "gRPC (Vector)",
            #[cfg(feature = "otlp")]
            Self::Otlp => "OTLP gRPC",
        }
    }

    fn configure(self, config: &mut Config) {
        match self {
            Self::Vector => {
                config.grpc.enabled = true;
                config.grpc.bind_address = "127.0.0.1:0".to_string();
                config.grpc.auth.mode = AuthMode::None;
            }
            #[cfg(feature = "otlp")]
            Self::Otlp => configure_otlp(config),
        }
    }

    /// A handler over `config` reporting to `metrics`, and the address cell of
    /// its gRPC listener.
    fn build(
        self,
        config: &Config,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
    ) -> (Box<dyn ProtocolHandler>, BoundAddr) {
        match self {
            Self::Vector => {
                let handler = GrpcVectorHandler::new(config.clone(), pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
            #[cfg(feature = "otlp")]
            Self::Otlp => {
                let handler = OtlpHandler::new(config.otlp.clone(), pipeline, metrics);
                let bound = handler.grpc_bound_addr();
                (Box::new(handler), bound)
            }
        }
    }

    /// One RPC the listener answers when it admits the caller, `Err` with the
    /// failure when the call does not complete.
    async fn call(self, addr: SocketAddr) -> Result<(), String> {
        match self {
            Self::Vector => vector_health_check(addr).await,
            #[cfg(feature = "otlp")]
            Self::Otlp => otlp_empty_export(addr).await,
        }
    }
}

async fn vector_health_check(addr: SocketAddr) -> Result<(), String> {
    use dfe_receiver::server::grpc::pb::vector::{HealthCheckRequest, HealthCheckResponse};

    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .map_err(|e| e.to_string())?;
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.map_err(|e| e.to_string())?;
    let codec = tonic_prost::ProstCodec::<HealthCheckRequest, HealthCheckResponse>::default();
    let path = http::uri::PathAndQuery::from_static("/vector.Vector/HealthCheck");
    client
        .unary(tonic::Request::new(HealthCheckRequest {}), path, codec)
        .await
        .map(|_| ())
        .map_err(|status| status.to_string())
}

#[cfg(feature = "otlp")]
async fn otlp_empty_export(addr: SocketAddr) -> Result<(), String> {
    use dfe_receiver::server::otlp::pb::collector::logs::v1::ExportLogsServiceRequest;
    use dfe_receiver::server::otlp::pb::collector::logs::v1::logs_service_client::LogsServiceClient;

    let mut client = LogsServiceClient::connect(format!("http://{addr}"))
        .await
        .map_err(|e| e.to_string())?;
    client
        .export(ExportLogsServiceRequest::default())
        .await
        .map(|_| ())
        .map_err(|status| status.to_string())
}

/// One filter setting, and whether the loopback test client passes it.
struct FilterCase {
    name: &'static str,
    apply: fn(&mut Config),
    admitted: bool,
}

const FILTER_CASES: [FilterCase; 4] = [
    FilterCase {
        name: "no filter",
        apply: |_| {},
        admitted: true,
    },
    FilterCase {
        name: "a denylist naming the peer",
        apply: deny_loopback,
        admitted: false,
    },
    FilterCase {
        name: "an allowlist naming the peer",
        apply: |config| allow_only(config, "127.0.0.0/8"),
        admitted: true,
    },
    FilterCase {
        name: "an allowlist not naming the peer",
        apply: |config| allow_only(config, "10.0.0.0/8"),
        admitted: false,
    },
];

/// A gRPC listener answers a call from an admitted peer and closes on a barred
/// one, counting each refusal.
///
/// The admitted cases prove the listener answers, so a barred case is a
/// refusal and not a listener that never started.
async fn grpc_honours_the_shared_ip_filter(port: GrpcPort) {
    for FilterCase {
        name: case,
        apply,
        admitted,
    } in FILTER_CASES
    {
        let mut config = base_config();
        port.configure(&mut config);
        apply(&mut config);

        let metrics = Arc::new(Metrics::default());
        let pipeline = pipeline_for(&config).await;
        let (handler, bound) = port.build(&config, pipeline, metrics.clone());
        let (shutdown, addr) = spawn(handler, bound).await;
        let answer = tokio::time::timeout(Duration::from_secs(5), port.call(addr))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{} with {case}: the call neither completed nor failed",
                    port.name()
                )
            });
        shutdown.cancel();

        assert_eq!(
            answer.is_ok(),
            admitted,
            "{} with {case}: the call returned {answer:?}",
            port.name()
        );
        assert_eq!(
            metrics.get_ip_filter_rejected_total() > 0,
            !admitted,
            "{} with {case}: receiver_ip_filter_rejected_total counts a refusal exactly when the peer is barred",
            port.name()
        );
    }
}

#[tokio::test]
async fn grpc_applies_the_configured_ip_filter() {
    grpc_honours_the_shared_ip_filter(GrpcPort::Vector).await;
}

#[cfg(feature = "otlp")]
#[tokio::test]
async fn otlp_grpc_applies_the_configured_ip_filter() {
    grpc_honours_the_shared_ip_filter(GrpcPort::Otlp).await;
}

/// Start a syslog handler on `config` and wait for its UDP listener to bind.
async fn start_syslog_udp(
    config: &Config,
    metrics: Arc<Metrics>,
) -> (CancellationToken, SocketAddr) {
    let pipeline = pipeline_for(config).await;
    let handler = SyslogHandler::new(
        config.syslog.clone(),
        config.raw_capture_for(&config.syslog.raw_capture),
        pipeline,
        metrics,
    );
    let bound = handler.udp_bound_addr();
    spawn(Box::new(handler), bound).await
}

#[tokio::test]
async fn syslog_applies_the_configured_ip_filter_per_udp_datagram() {
    // Positive control: no filter, so the datagram is counted and parsed.
    let mut config = base_config();
    configure_syslog(&mut config);

    let metrics = Arc::new(Metrics::default());
    let (shutdown, udp) = start_syslog_udp(&config, metrics.clone()).await;
    send_syslog_datagram(udp).await;
    assert_eq!(
        counted_requests(&metrics).await,
        1,
        "an admitted datagram must be counted"
    );
    shutdown.cancel();

    // Same listener, loopback barred.
    let mut config = base_config();
    configure_syslog(&mut config);
    deny_loopback(&mut config);

    let metrics = Arc::new(Metrics::default());
    let (shutdown, udp) = start_syslog_udp(&config, metrics.clone()).await;
    send_syslog_datagram(udp).await;
    assert_eq!(
        counted_requests(&metrics).await,
        0,
        "a denied datagram must not be counted or parsed"
    );
    shutdown.cancel();
}

/// Send one well-formed syslog line to the UDP listener.
async fn send_syslog_datagram(udp: SocketAddr) {
    let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind sender");
    socket
        .send_to(b"<34>1 2026-01-01T00:00:00Z host app - - - hello", udp)
        .await
        .expect("send datagram");
}

/// Requests the handler has counted, once it has had the chance to count one.
///
/// Returns as soon as a request lands, so the admitted half is quick; the
/// barred half spends the whole budget proving nothing arrives.
async fn counted_requests(metrics: &Metrics) -> u64 {
    // 40 x 50ms = 2s, long enough that a slow loopback datagram is not read as
    // a rejection.
    for _ in 0..40 {
        let seen = metrics.get_requests_total();
        if seen > 0 {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    metrics.get_requests_total()
}
