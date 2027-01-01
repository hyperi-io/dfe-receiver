// Project:   dfe-receiver
// File:      tests/integration/auth_reload.rs
// Purpose:   A reloaded credential takes effect on every authenticating listener
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A config reload that revokes a credential stops it working, and one that
//! adds a credential starts it working, on every listener that authenticates,
//! with no restart. So does a token file rewritten before the reload.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::large_futures)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dfe_receiver::config::AuthMode;
use dfe_receiver::config::{AcceptedHeader, AuthConfig, Config, SharedConfig};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::grpc::{GrpcVectorHandler, pb as grpc_pb};
use dfe_receiver::server::http::HttpHandler;
use dfe_receiver::server::prometheus_rw::PrometheusRwHandler;
use dfe_receiver::server::splunk_hec::SplunkHecHandler;
use dfe_receiver::server::traits::ProtocolHandler;
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

/// How long a reload may take to reach a listener before the test fails.
const RELOAD_DEADLINE: Duration = Duration::from_secs(5);

/// A listener that authenticates.
#[derive(Debug, Clone, Copy)]
enum Listener {
    Http,
    SplunkHec,
    PrometheusRw,
    #[cfg(feature = "otlp")]
    OtlpHttp,
    #[cfg(feature = "otlp")]
    OtlpGrpc,
    Grpc,
}

impl Listener {
    fn all() -> Vec<Self> {
        vec![
            Self::Http,
            Self::SplunkHec,
            Self::PrometheusRw,
            #[cfg(feature = "otlp")]
            Self::OtlpHttp,
            #[cfg(feature = "otlp")]
            Self::OtlpGrpc,
            Self::Grpc,
        ]
    }

    /// The auth section of `config` this listener reads.
    fn auth(self, config: &mut Config) -> &mut AuthConfig {
        match self {
            Self::Http => &mut config.server.auth,
            Self::SplunkHec => &mut config.splunk_hec.auth,
            Self::PrometheusRw => &mut config.prometheus_rw.auth,
            #[cfg(feature = "otlp")]
            Self::OtlpHttp | Self::OtlpGrpc => &mut config.otlp.auth,
            Self::Grpc => &mut config.grpc.auth,
        }
    }

    /// Enable this listener in `config` on a free port.
    fn enable(self, config: &mut Config) {
        let any = "127.0.0.1:0".to_string();
        match self {
            Self::Http => config.server.bind_address = any,
            Self::SplunkHec => {
                config.splunk_hec.enabled = true;
                config.splunk_hec.bind_address = any;
            }
            Self::PrometheusRw => {
                config.prometheus_rw.enabled = true;
                config.prometheus_rw.bind_address = any;
            }
            #[cfg(feature = "otlp")]
            Self::OtlpHttp | Self::OtlpGrpc => {
                config.otlp.enabled = true;
                config.otlp.grpc_bind_address.clone_from(&any);
                config.otlp.http_bind_address = any;
            }
            Self::Grpc => {
                config.grpc.enabled = true;
                config.grpc.bind_address = any;
            }
        }
    }

    /// Start the listener over `pipeline` and return its address.
    async fn start(
        self,
        config: &Config,
        pipeline: Arc<PipelineState>,
    ) -> (SocketAddr, CancellationToken) {
        let metrics = Arc::new(Metrics::default());
        match self {
            Self::Http => {
                let handler =
                    HttpHandler::new(config.server.bind_address.clone(), pipeline, metrics);
                serve(handler, 0).await
            }
            Self::SplunkHec => {
                let handler = SplunkHecHandler::new(
                    config.splunk_hec.clone(),
                    config.raw_capture_for(&config.splunk_hec.raw_capture),
                    pipeline,
                    metrics,
                );
                serve(handler, 0).await
            }
            Self::PrometheusRw => {
                let handler =
                    PrometheusRwHandler::new(config.prometheus_rw.clone(), pipeline, metrics);
                serve(handler, 0).await
            }
            #[cfg(feature = "otlp")]
            Self::OtlpGrpc | Self::OtlpHttp => {
                let handler = dfe_receiver::server::otlp::OtlpHandler::new(
                    config.otlp.clone(),
                    pipeline,
                    metrics,
                );
                let index = usize::from(matches!(self, Self::OtlpHttp));
                serve(handler, index).await
            }
            Self::Grpc => serve(GrpcVectorHandler::new(config.clone(), pipeline, metrics), 0).await,
        }
    }

    /// Whether the listener at `addr` lets a request carrying `header: value`
    /// past authentication. What it then makes of the request does not matter.
    async fn admits(self, addr: SocketAddr, header: &str, value: &str) -> bool {
        let path = match self {
            Self::Http => "/ingest",
            Self::SplunkHec => "/services/collector/event",
            Self::PrometheusRw => "/api/v1/write",
            #[cfg(feature = "otlp")]
            Self::OtlpHttp => "/v1/logs",
            #[cfg(feature = "otlp")]
            Self::OtlpGrpc => return otlp_grpc_admits(addr, header, value).await,
            Self::Grpc => return grpc_admits(addr, header, value).await,
        };
        let status = reqwest::Client::new()
            .post(format!("http://{addr}{path}"))
            .header(header, value)
            .body("{}")
            .send()
            .await
            .expect("request")
            .status();
        status != reqwest::StatusCode::UNAUTHORIZED
    }
}

/// Start `handler` and return the address of its `index`th listener.
async fn serve<H: ProtocolHandler + 'static>(
    handler: H,
    index: usize,
) -> (SocketAddr, CancellationToken) {
    let name = handler.name();
    let listeners = handler.listeners();
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let mut task = tokio::spawn(async move { handler.start(token).await });
    let mut addrs = Vec::with_capacity(listeners.len());
    for bound in &listeners {
        addrs.push(crate::common::bound_addr(name, bound, &mut task).await);
    }
    (addrs[index], shutdown)
}

/// A gRPC request carrying `header: value` as metadata.
fn with_metadata<T>(message: T, header: &str, value: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request.metadata_mut().insert(
        tonic::metadata::MetadataKey::from_bytes(header.as_bytes()).unwrap(),
        value.parse().unwrap(),
    );
    request
}

async fn grpc_admits(addr: SocketAddr, header: &str, value: &str) -> bool {
    use grpc_pb::vector::{PushEventsRequest, PushEventsResponse};

    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    let codec = tonic_prost::ProstCodec::<PushEventsRequest, PushEventsResponse>::default();
    let path = http::uri::PathAndQuery::from_static("/vector.Vector/PushEvents");
    let answer = client
        .unary(
            with_metadata(PushEventsRequest { events: vec![] }, header, value),
            path,
            codec,
        )
        .await;
    !matches!(answer, Err(ref status) if status.code() == tonic::Code::Unauthenticated)
}

#[cfg(feature = "otlp")]
async fn otlp_grpc_admits(addr: SocketAddr, header: &str, value: &str) -> bool {
    use dfe_receiver::server::otlp::pb::collector::logs::v1::ExportLogsServiceRequest;
    use dfe_receiver::server::otlp::pb::collector::logs::v1::logs_service_client::LogsServiceClient;

    let mut client = LogsServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let request = with_metadata(ExportLogsServiceRequest::default(), header, value);
    let answer = client.export(request).await;
    !matches!(answer, Err(ref status) if status.code() == tonic::Code::Unauthenticated)
}

/// The credential a reload revokes, the one it adds, and how each is sent.
struct Credentials {
    mode: AuthMode,
    header: &'static str,
    old: &'static str,
    new: &'static str,
    set: fn(&mut AuthConfig, &str),
}

const BEARER: Credentials = Credentials {
    mode: AuthMode::Bearer,
    header: "authorization",
    old: "Bearer old-token",
    new: "Bearer new-token",
    set: |auth, value| {
        auth.bearer.tokens = vec![value.trim_start_matches("Bearer ").into()];
    },
};

const HEADER: Credentials = Credentials {
    mode: AuthMode::Header,
    header: "x-ingest-key",
    old: "old-key",
    new: "new-key",
    set: |auth, value| {
        auth.accepted_headers = vec![AcceptedHeader {
            name: "x-ingest-key".to_string(),
            values: vec![value.into()],
        }];
    },
};

/// A reload revoking `credentials.old` and adding `credentials.new` reaches
/// `listener` within [`RELOAD_DEADLINE`], with no restart.
async fn revocation(listener: Listener, credentials: &Credentials) {
    let mut config = crate::common::config();
    listener.enable(&mut config);
    let auth = listener.auth(&mut config);
    auth.mode = credentials.mode;
    (credentials.set)(auth, credentials.old);
    let pipeline = Arc::new(
        PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
            .await
            .expect("pipeline init"),
    );
    let (addr, shutdown) = listener.start(&config, Arc::clone(&pipeline)).await;
    let header = credentials.header;
    assert!(
        listener.admits(addr, header, credentials.old).await,
        "{listener:?}: the configured credential is refused"
    );
    assert!(
        !listener.admits(addr, header, credentials.new).await,
        "{listener:?}: an unconfigured credential is admitted"
    );

    let mut reloaded = config.clone();
    (credentials.set)(listener.auth(&mut reloaded), credentials.new);
    pipeline.shared_config().update(reloaded);

    let (revoked, added) = swapped(listener, addr, credentials).await;
    shutdown.cancel();
    assert!(revoked, "{listener:?}: the revoked credential still works");
    assert!(added, "{listener:?}: the added credential does not work");
}

/// Whether `listener` stops taking `credentials.old`, and starts taking
/// `credentials.new`, within [`RELOAD_DEADLINE`].
async fn swapped(listener: Listener, addr: SocketAddr, credentials: &Credentials) -> (bool, bool) {
    let deadline = tokio::time::Instant::now() + RELOAD_DEADLINE;
    loop {
        let revoked = !listener
            .admits(addr, credentials.header, credentials.old)
            .await;
        let added = listener
            .admits(addr, credentials.header, credentials.new)
            .await;
        if (revoked && added) || tokio::time::Instant::now() > deadline {
            return (revoked, added);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// With no refresh timer, a reload of the same config reads the token file
/// again on every listener. A file that can't be read keeps the tokens in use,
/// whether the auth section changed or not.
#[tokio::test]
async fn every_reload_reads_the_token_file_again() {
    const STATIC: &str = "Bearer static-token";
    let mut failures: Vec<String> = Vec::new();
    for listener in Listener::all() {
        let dir = tempfile::tempdir().unwrap();
        let tokens = dir.path().join("tokens");
        let put = |token: &str| {
            std::fs::write(&tokens, token.trim_start_matches("Bearer ")).unwrap();
        };
        put(BEARER.old);
        let mut config = crate::common::config();
        listener.enable(&mut config);
        let auth = listener.auth(&mut config);
        auth.mode = BEARER.mode;
        (BEARER.set)(auth, STATIC);
        auth.bearer.secret_source = Some(format!("file:{}", tokens.display()));
        auth.bearer.refresh_interval_secs = 0;
        let pipeline = Arc::new(
            PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
                .await
                .expect("pipeline init"),
        );
        let (addr, shutdown) = listener.start(&config, Arc::clone(&pipeline)).await;
        assert!(
            listener.admits(addr, BEARER.header, BEARER.old).await,
            "{listener:?}: the token in the file is refused"
        );

        put(BEARER.new);
        pipeline.shared_config().update(config.clone());
        let read_again = swapped(listener, addr, &BEARER).await;
        if read_again != (true, true) {
            failures.push(format!("{listener:?}: (revoked, added) is {read_again:?}"));
        }

        std::fs::remove_file(&tokens).unwrap();
        let mut changed = config.clone();
        listener.auth(&mut changed).bearer.refresh_interval_secs = 3600;
        for (section, reloaded) in [("same", &config), ("changed", &changed)] {
            pipeline.shared_config().update(reloaded.clone());
            let deadline = tokio::time::Instant::now() + REFUSED_RELOAD_WINDOW;
            while tokio::time::Instant::now() < deadline {
                let kept = listener.admits(addr, BEARER.header, BEARER.new).await;
                let fell_back = listener.admits(addr, BEARER.header, STATIC).await;
                if !kept || fell_back {
                    failures.push(format!(
                        "{listener:?}, no file, {section} section: kept {kept}, static {fell_back}"
                    ));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        // A listener that had stopped taking reloads would keep its tokens too.
        put("Bearer third-token");
        pipeline.shared_config().update(changed);
        let third = Credentials {
            old: BEARER.new,
            new: "Bearer third-token",
            ..BEARER
        };
        let still_reloads = swapped(listener, addr, &third).await;
        if still_reloads != (true, true) {
            failures.push(format!(
                "{listener:?}, the file back: (revoked, added) is {still_reloads:?}"
            ));
        }
        shutdown.cancel();
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A reload that changes a listener's auth section while the listener starts,
/// its first token file still being read, takes effect once it runs.
#[tokio::test]
async fn a_reload_during_the_first_token_read_takes_effect() {
    let mut failures: Vec<String> = Vec::new();
    for listener in Listener::all() {
        let dir = tempfile::tempdir().unwrap();
        let (tokens, rest) = (dir.path().join("tokens"), dir.path().join("rest"));
        let made = std::process::Command::new("mkfifo").arg(&tokens).status();
        assert!(made.unwrap().success(), "mkfifo");
        std::fs::write(&rest, "old-token\n").unwrap();
        let mut config = crate::common::config();
        listener.enable(&mut config);
        let auth = listener.auth(&mut config);
        auth.mode = BEARER.mode;
        (BEARER.set)(auth, BEARER.old);
        let mut reloaded = config.clone();
        (BEARER.set)(listener.auth(&mut reloaded), BEARER.new);
        let auth = listener.auth(&mut config);
        auth.bearer.secret_source = Some(format!("file:{}", tokens.display()));
        let pipeline = Arc::new(
            PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
                .await
                .expect("pipeline init"),
        );

        let reload = async {
            // Opening a pipe to write waits for its reader.
            let mut pipe = tokio::fs::File::options()
                .write(true)
                .open(&tokens)
                .await
                .unwrap();
            pipeline.shared_config().update(reloaded);
            // A later read finds a file, and never waits on the pipe.
            tokio::fs::rename(&rest, &tokens).await.unwrap();
            pipe.write_all(b"old-token\n").await.unwrap();
            pipe.shutdown().await.unwrap();
        };
        let started = listener.start(&config, Arc::clone(&pipeline));
        let ((addr, shutdown), ()) = tokio::join!(started, reload);

        let taken = swapped(listener, addr, &BEARER).await;
        if taken != (true, true) {
            failures.push(format!("{listener:?}: (revoked, added) is {taken:?}"));
        }
        shutdown.cancel();
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// How long a refused reload is watched for any change in what a listener admits.
const REFUSED_RELOAD_WINDOW: Duration = Duration::from_secs(1);

/// A reload switching every plaintext listener from bearer to `mtls` is
/// refused: the token still works and a request with no credential is still
/// turned away, because the running handshake checks no certificate.
#[tokio::test]
async fn a_reload_into_mtls_over_plaintext_keeps_the_current_auth() {
    let mut failures: Vec<String> = Vec::new();
    for listener in Listener::all() {
        let mut config = crate::common::config();
        listener.enable(&mut config);
        let auth = listener.auth(&mut config);
        auth.mode = BEARER.mode;
        (BEARER.set)(auth, BEARER.old);
        let pipeline = Arc::new(
            PipelineState::new(SharedConfig::new(config.clone()), CancellationToken::new())
                .await
                .expect("pipeline init"),
        );
        let (addr, shutdown) = listener.start(&config, Arc::clone(&pipeline)).await;

        // A running listener ignores a reloaded tls block, so it is left as started.
        let mut reloaded = config.clone();
        listener.auth(&mut reloaded).mode = AuthMode::Mtls;
        pipeline.shared_config().update(reloaded);

        let deadline = tokio::time::Instant::now() + REFUSED_RELOAD_WINDOW;
        while tokio::time::Instant::now() < deadline {
            if listener.admits(addr, "x-no-credential", "1").await {
                failures.push(format!(
                    "{listener:?}: a request with no credential is admitted"
                ));
                break;
            }
            if !listener.admits(addr, BEARER.header, BEARER.old).await {
                failures.push(format!("{listener:?}: the current token stopped working"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        shutdown.cancel();
    }
    assert!(
        failures.is_empty(),
        "after a reload into mtls: {failures:#?}"
    );
}

#[tokio::test]
async fn a_reloaded_bearer_token_reaches_http() {
    revocation(Listener::Http, &BEARER).await;
}

#[tokio::test]
async fn a_reloaded_header_credential_reaches_http() {
    revocation(Listener::Http, &HEADER).await;
}

#[tokio::test]
async fn a_reloaded_bearer_token_reaches_splunk_hec() {
    revocation(Listener::SplunkHec, &BEARER).await;
}

#[tokio::test]
async fn a_reloaded_bearer_token_reaches_prometheus_remote_write() {
    revocation(Listener::PrometheusRw, &BEARER).await;
}

#[cfg(feature = "otlp")]
#[tokio::test]
async fn a_reloaded_bearer_token_reaches_otlp_http() {
    revocation(Listener::OtlpHttp, &BEARER).await;
}

#[cfg(feature = "otlp")]
#[tokio::test]
async fn a_reloaded_bearer_token_reaches_otlp_grpc() {
    revocation(Listener::OtlpGrpc, &BEARER).await;
}

#[tokio::test]
async fn a_reloaded_bearer_token_reaches_grpc() {
    revocation(Listener::Grpc, &BEARER).await;
}
