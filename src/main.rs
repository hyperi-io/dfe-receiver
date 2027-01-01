// Project:   dfe-receiver
// File:      src/main.rs
// Purpose:   CLI entry point and runtime initialisation
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! dfe-receiver CLI entry point.
//!
//! Aligned with dfe-loader's pattern: `command: Option<StandardCommand>`
//! delegates the standard subcommand surface (run, version, config-check,
//! generate-artefacts, emit-dockerfile, metrics-manifest) to scalo's `run_app()`.

#![forbid(unsafe_code)]
#![allow(clippy::large_futures)]

// =============================================================================
// Global Allocator -- DFE policy: jemalloc only.
// =============================================================================
// hyperi-ci's release-track build adds `--features jemalloc` automatically on
// every channel. For local builds, opt in with: `cargo build --features jemalloc`.
#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// A build at the x86-64-v3 floor refuses an older CPU with a message instead of SIGILL.
scalo::require_cpu_floor!();

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use scalo::cli::{CliError, CommonArgs, ServiceApp, StandardCommand, VersionInfo, run_app};
use tracing::{debug, error, info};

use dfe_receiver::config::Config;
use dfe_receiver::deployment;
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::Orchestrator;
use dfe_receiver::server::Server;

/// dfe-receiver: high-performance HTTP/gRPC receiver for data ingestion.
#[derive(Parser, Debug)]
#[command(name = "dfe-receiver")]
#[command(about = "High-performance HTTP/gRPC receiver for PB/s scale data ingestion")]
#[command(version)]
struct App {
    #[command(flatten)]
    common: CommonArgs,

    #[command(subcommand)]
    command: Option<StandardCommand>,
}

impl ServiceApp for App {
    type Config = Config;

    fn name(&self) -> &'static str {
        "dfe-receiver"
    }

    fn env_prefix(&self) -> &'static str {
        "DFE_RECEIVER"
    }

    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("dfe-receiver", env!("CARGO_PKG_VERSION"))
    }

    fn common_args(&self) -> &CommonArgs {
        &self.common
    }

    fn command(&self) -> Option<&StandardCommand> {
        self.command.as_ref()
    }

    fn load_config(&self, path: Option<&str>) -> Result<Self::Config, CliError> {
        let config = Config::load(path).map_err(|e| CliError::Config(e.to_string()))?;
        config
            .validate()
            .map_err(|e| CliError::Config(e.to_string()))?;
        Ok(config)
    }

    /// Not ready until `run_service` installs the pipeline's check.
    fn readiness_check(&self, _config: &Self::Config) -> Option<scalo::metrics::ReadinessFn> {
        Some(Arc::new(|| false))
    }

    async fn run_service(
        &self,
        config: Self::Config,
        mut runtime: scalo::cli::ServiceRuntime,
    ) -> Result<(), CliError> {
        info!(version = env!("CARGO_PKG_VERSION"), "Starting dfe-receiver");

        // Log resolved config at debug level (sensitive fields already redacted by SensitiveString)
        debug!(
            bind_address = %config.server.bind_address,
            grpc_enabled = config.grpc.enabled,
            kafka_brokers = ?config.kafka.brokers,
            routing_default_source = %config.routing.default_source,
            routing_default_destination = %config.destinations.default,
            buffer_memory_limit = config.buffer.memory_limit,
            config_reload_secs = config.config_reload_secs,
            "Config resolved"
        );

        // Register receiver-specific metric groups on the runtime's existing manager.
        // ServiceRuntime already installed the global recorder and ServiceMetrics.
        //
        // Share the runtime's ScalingPressure engine (registered via
        // `scaling_components` above and served at `/scaling/pressure` to KEDA)
        // so the once-per-second `update_scaling` feed drives the gauge KEDA
        // scales on. The `scaling` feature is on, so the runtime always builds it.
        let scaling = runtime
            .scaling
            .clone()
            .ok_or_else(|| CliError::Service("the runtime built no scaling engine".into()))?;
        let metrics = Arc::new(Metrics::register_on(scaling, &runtime.metrics));

        // Use runtime's shutdown token (signal handler + K8s pre-stop delay)
        let shutdown_token = runtime.shutdown.clone();

        // Create and run the pipeline orchestrator.
        //
        // Originator self-regulation: thread the runtime's self-regulation
        // governor (built default-ON before transports) into the pipeline so
        // the HTTP/gRPC ingest handlers shed (503 / UNAVAILABLE) under the
        // governor's UnifiedPressure latch -- the inbound brake for a push
        // source. Ingest byte tracking lands on the guard that latch watches.
        // When self_regulation.enabled = false the governor is None and the
        // brake reads this same runtime guard's own threshold
        // (DFE_RECEIVER_MEMORY_PRESSURE_THRESHOLD); buffer.* bounds only the
        // destinations' in-memory queues.
        // Horizontal scaling pressure is driven by the once-per-second
        // `update_scaling` feed on the shared engine above (connections,
        // queue_depth, request_rate, memory, spill, circuit), served at
        // `/scaling/pressure`.
        let orchestrator = Orchestrator::with_governor(
            config.clone(),
            metrics.clone(),
            shutdown_token.clone(),
            runtime.governor.as_ref(),
            Some(runtime.memory_guard.clone()),
        )
        .await
        .map_err(|e| CliError::Service(e.to_string()))?;

        // Start config hot-reload (SIGHUP + periodic + file polling via scalo ConfigReloader)
        {
            orchestrator.watch_config(config.config_path.as_deref(), config.config_reload_secs);

            if config.config_path.is_none() {
                info!(
                    "Config hot-reload re-reads the startup cascade, so an edit to its files takes a restart (or start with --config)"
                );
            } else if config.config_reload_secs > 0 {
                info!(
                    interval_secs = config.config_reload_secs,
                    "Config hot-reload enabled (SIGHUP + periodic + file polling)"
                );
            } else {
                info!("Config hot-reload enabled (SIGHUP + file polling)");
            }
        }

        // Create HTTP/gRPC server. If flow is enabled (unified or split), build
        // FlowMetrics against the global recorder; otherwise skip.
        let server = if config.flow.enabled || config.flow.split.is_some() {
            match dfe_receiver::server::flow::metrics::FlowMetrics::register(&runtime.metrics) {
                Ok(flow_metrics) => {
                    Server::with_flow_metrics(orchestrator.state(), metrics.clone(), flow_metrics)
                }
                Err(e) => {
                    error!(error = %e, "FlowMetrics::register failed; the flow handler cannot start");
                    Server::new(orchestrator.state(), metrics.clone())
                }
            }
        } else {
            Server::new(orchestrator.state(), metrics.clone())
        };

        // Set readiness check on runtime's metrics manager (already serving).
        // takes_records, not sink health: the probe must not evict this pod for
        // a sink outage while its buffer still has room.
        let pipeline_for_ready = orchestrator.state();
        runtime.set_readiness_check(move || pipeline_for_ready.takes_records());

        // Start the background tasks before the listeners accept a byte: the
        // drains and the metrics feed run for the whole serving window.
        if let Err(e) = orchestrator.start() {
            error!(error = %e, "Pipeline start error");
            return Err(CliError::Service(e.to_string()));
        }

        // Run main server (blocks until shutdown)
        let serve_outcome = server.run(shutdown_token.clone()).await;

        // Flush even when the server failed: an early return drops queued records.
        if let Err(e) = orchestrator.shutdown().await {
            error!(error = %e, "Pipeline shutdown error");
        }

        if let Err(e) = serve_outcome {
            error!(error = %e, "Server error");
            return Err(CliError::Service(e.to_string()));
        }

        info!("Shutdown complete");
        Ok(())
    }

    fn scaling_components(&self, config: &Self::Config) -> Vec<scalo::scaling::ScalingComponent> {
        // Register the receiver's weighted KEDA components on the runtime's
        // ScalingPressure -- the engine `/scaling/pressure` serves -- so the
        // once-per-second `update_scaling` feed drives the gauge KEDA scales on.
        config.scaling.components()
    }

    fn register_metrics(&self, manager: &scalo::metrics::MetricsManager) {
        // `metrics-manifest` and `generate-artefacts` read the registry without
        // starting the service, so the catalogue is empty until the receiver's
        // own metrics are built against their manager.
        let scaling = Arc::new(Config::default().scaling.build_pressure());
        let _ = Metrics::register_on(scaling, manager);
    }

    fn deployment_contract(&self) -> Option<scalo::deployment::DeploymentContract> {
        Some(crate::deployment::contract())
    }

    fn version_check_defaults(&self) -> scalo::version_check::VersionCheckConfig {
        // The runtime overlays the version_check cascade keys on this, so a
        // deployment's explicit enabled: false always wins.
        scalo::version_check::VersionCheckConfig {
            api_url: "https://releases.hyperi.io/api/v1/check".into(),
            tls: scalo::tls::ClientTlsConfig {
                exception: Some(
                    scalo::tls::TlsException::new(
                        "releases",
                        "the releases endpoint serves a public CA chain on ECDSA P-256",
                    )
                    .signatures(["public_pki"]),
                ),
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

/// How long a task still running once shutdown completes may hold the
/// process open: a request handler stuck in a long decode is dropped, not waited on.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

fn main() -> ExitCode {
    scalo::tls::install_default_provider();
    let runtime = match async_runtime() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("fatal: the async runtime could not start: {e}");
            return ExitCode::FAILURE;
        }
    };
    let code = runtime.block_on(run());
    runtime.shutdown_timeout(SHUTDOWN_GRACE);
    code
}

/// The process's async runtime, never on fewer than 2 workers: on one, a call
/// that blocks it stops the probes answering.
fn async_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    scalo::runtime::multi_thread().build()
}

async fn run() -> ExitCode {
    let app = App::parse();

    if let Err(e) = run_app(app).await {
        eprintln!("fatal: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use scalo::version_check::VersionCheckConfig;

    /// The env opt-out the charts render from the app's own prefix.
    const ENABLED_VAR: &str = "DFE_RECEIVER_VERSION_CHECK__ENABLED";

    /// A config that passes `validate`, plus `extra` top-level YAML.
    fn config_yaml(extra: &str) -> String {
        format!("kafka:\n  brokers: [\"localhost:9092\"]\n{extra}")
    }

    /// The version check `ServiceRuntime::build` resolves once `run_app` has
    /// set the cascade up from `yaml` as the `--config` file, with the env
    /// opt-out at `enabled`.
    ///
    /// The cascade is a process-global `OnceLock`, so each caller needs its own
    /// process, which nextest gives every test.
    fn resolved_version_check(yaml: &str, enabled: Option<&str>) -> VersionCheckConfig {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, yaml).expect("write config");
        let path = path.to_str().expect("utf-8 path");

        temp_env::with_var(ENABLED_VAR, enabled, || {
            let app = App::parse_from(["dfe-receiver", "--config", path]);
            scalo::config::setup(app.common_args().to_config_options(app.env_prefix()))
                .expect("cascade sets up");
            app.load_config(Some(path)).expect("config loads");
            VersionCheckConfig::from_cascade_or(app.name(), "0.0.0", app.version_check_defaults())
        })
    }

    /// A CPU limit of 1 leaves tokio one worker, and a call that blocks it stops `/livez` answering.
    #[test]
    fn a_blocked_worker_leaves_another_for_the_probes() {
        temp_env::with_var("TOKIO_WORKER_THREADS", Some("1"), || {
            let runtime = async_runtime().expect("the runtime builds");
            let (blocked, started) = std::sync::mpsc::channel();
            let (release, held) = std::sync::mpsc::channel::<()>();
            runtime.spawn(async move {
                let _ = blocked.send(());
                let _ = held.recv();
            });
            started.recv().expect("the blocking task starts");

            let (answer, probe) = std::sync::mpsc::channel();
            runtime.spawn(async move {
                let _ = answer.send(());
            });
            let answered = probe.recv_timeout(Duration::from_secs(5));
            drop(release);
            assert!(
                answered.is_ok(),
                "{} worker(s): the probe task waited on the blocked one",
                runtime.metrics().num_workers()
            );
        });
    }

    #[test]
    fn version_check_env_opt_out_stops_the_check() {
        let resolved = resolved_version_check(&config_yaml(""), Some("false"));
        assert!(
            !resolved.enabled,
            "{ENABLED_VAR}=false must stop the check under --config"
        );
    }

    #[test]
    fn version_check_config_file_opt_out_stops_the_check() {
        let yaml = config_yaml("version_check:\n  enabled: false\n");
        let resolved = resolved_version_check(&yaml, None);
        assert!(
            !resolved.enabled,
            "version_check.enabled: false in the --config file must stop the check"
        );
    }

    #[test]
    fn version_check_stays_on_by_default() {
        let resolved = resolved_version_check(&config_yaml(""), None);
        assert!(resolved.enabled, "phone-home is on unless opted out");
        assert_eq!(resolved.api_url, "https://releases.hyperi.io/api/v1/check");
        let exception = resolved
            .tls
            .exception
            .expect("the releases endpoint's public CA chain needs an exception on cnsa2");
        assert_eq!(
            exception.names(scalo::tls::ExceptionAxis::Signatures),
            ["public_pki"]
        );
    }

    /// `metrics-manifest` builds a manager, calls `register_metrics` and prints
    /// the registry, so an app that leaves the no-op default in place emits an
    /// empty catalogue.
    #[test]
    fn register_metrics_fills_the_manifest() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("dfe-receiver"),
        );
        let app = App::parse_from(["dfe-receiver"]);

        app.register_metrics(&manager);

        assert!(
            !manager.registry().manifest().metrics.is_empty(),
            "register_metrics must put the receiver's metric groups in the manifest"
        );
    }

    /// The series the receiver records under its own names reach the manifest
    /// `metrics-manifest` prints, each with the type and labels it is recorded with.
    #[test]
    fn register_metrics_lists_the_receiver_series() {
        use scalo::metrics::MetricType::{Counter, Gauge, Histogram};

        let manager =
            scalo::metrics::MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        App::parse_from(["dfe-receiver"]).register_metrics(&manager);
        let manifest = manager.registry().manifest();

        for (name, kind, labels) in [
            ("receiver_requests_total", Counter, &["transport"][..]),
            ("receiver_requests_success_total", Counter, &["transport"]),
            ("receiver_requests_error_total", Counter, &["transport"]),
            ("receiver_parse_failures_total", Counter, &["transport"]),
            ("receiver_bytes_received_total", Counter, &["transport"]),
            (
                "receiver_records_dropped_total",
                Counter,
                &["transport", "reason"],
            ),
            (
                "receiver_request_duration_seconds",
                Histogram,
                &["transport"],
            ),
            ("receiver_active_connections", Gauge, &["transport"]),
            ("receiver_messages_waiting", Gauge, &["transport"]),
            ("receiver_auth_failures_total", Counter, &["reason"]),
            ("receiver_validation_failures_total", Counter, &["reason"]),
            ("receiver_request_timeouts_total", Counter, &["transport"]),
            ("receiver_body_size_rejected_total", Counter, &["transport"]),
            ("receiver_ip_filter_rejected_total", Counter, &["transport"]),
            ("receiver_lossy_decodes_total", Counter, &["transport"]),
            ("receiver_tls_handshake_failures_total", Counter, &[]),
            ("receiver_records_rejected_total", Counter, &["outcome"]),
            ("receiver_messages_spilled_total", Counter, &[]),
            ("receiver_messages_drained_total", Counter, &[]),
            ("receiver_kafka_send_duration_seconds", Histogram, &[]),
            ("receiver_kafka_sends_total", Counter, &[]),
            ("receiver_kafka_bytes_sent_total", Counter, &[]),
            ("receiver_kafka_send_errors_total", Counter, &[]),
            ("receiver_kafka_delivered_total", Counter, &[]),
            (
                "receiver_kafka_delivery_failures_total",
                Counter,
                &["reason"],
            ),
            ("receiver_source_org_id_stripped_total", Counter, &[]),
            ("receiver_original_stripped_total", Counter, &[]),
            ("receiver_relay_records_stored_total", Counter, &["site"]),
            (
                "receiver_relay_records_dead_lettered_total",
                Counter,
                &["site", "reason"],
            ),
            ("receiver_relay_site_dead_letters_total", Counter, &["site"]),
            (
                "receiver_relay_blocks_refused_total",
                Counter,
                &["site", "reason"],
            ),
            (
                "receiver_relay_last_stored_timestamp_seconds",
                Gauge,
                &["site"],
            ),
            (
                "receiver_relay_last_contact_timestamp_seconds",
                Gauge,
                &["site"],
            ),
            (
                "receiver_relay_site_oldest_record_seconds",
                Gauge,
                &["site"],
            ),
            (
                "receiver_relay_site_last_stored_timestamp_seconds",
                Gauge,
                &["site"],
            ),
            ("receiver_relay_site_queue_bytes", Gauge, &["site"]),
            ("receiver_relay_site_disk_free_bytes", Gauge, &["site"]),
            ("receiver_relay_site_set_aside_records", Gauge, &["site"]),
            ("usage_ingested_bytes_total", Counter, &["org_id"]),
            ("rules_hits_total", Counter, &["rule_set", "rule"]),
            ("rules_clamped_total", Counter, &["rule_set", "rule"]),
            ("receiver_events_per_second", Gauge, &[]),
            (
                "receiver_destination_send_failures_total",
                Counter,
                &["reason"],
            ),
            ("flow_rate_limited_total", Counter, &["transport"]),
            (
                "flow_records_emitted_total",
                Counter,
                &["transport", "mode"],
            ),
            ("transport_drops_total", Counter, &["transport", "reason"]),
            ("udp_messages_total", Counter, &["outcome"]),
            ("udp_records_lost_total", Counter, &[]),
            ("udp_sessions", Gauge, &[]),
            ("udp_sessions_ended_total", Counter, &["tail"]),
            ("udp_sessions_joined_late_total", Counter, &[]),
            ("transport_dropped_total", Counter, &["transport", "reason"]),
        ] {
            let entry = manifest
                .metrics
                .iter()
                .find(|m| m.name == name)
                .unwrap_or_else(|| panic!("{name} is not in the manifest"));
            assert_eq!(entry.metric_type, kind, "{name}");
            assert_eq!(entry.labels, labels, "{name}");
            assert!(!entry.description.is_empty(), "{name} has no description");
        }
    }
}
