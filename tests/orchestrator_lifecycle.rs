// Project:   dfe-receiver
// File:      tests/orchestrator_lifecycle.rs
// Purpose:   The orchestrator's background tasks must run while serving
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Drives the built binary rather than the library, because the defect this
//! guards is the order of two calls in `main.rs`: the server blocked until
//! shutdown and the orchestrator only started afterwards, so every drain task
//! and the KEDA scaling feed ran for the shutdown window alone. A test that
//! calls `Orchestrator::start` itself cannot catch that order coming back.

use std::fs::File;
use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio::time::Instant;

use common::peers::free_port;

#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

/// Kills the receiver on the way out so a failed assertion cannot leave it
/// holding its ports.
struct ServerProcess(Child);

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The orchestrator must be running while the listeners serve, not only once
/// they stop.
///
/// `receiver_events_per_second` reads above 0 only once the orchestrator's
/// once-per-second feed (`PipelineState::update_metrics`) has copied a request
/// rate into it, as startup registers it at 0.
#[tokio::test]
async fn orchestrator_runs_while_the_listeners_serve() {
    run_receiver_and_read_metrics()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
}

/// Start the binary, post to it, and wait for the orchestrator's gauge on
/// `/metrics` to read above 0.
async fn run_receiver_and_read_metrics() -> Result<(), String> {
    let ingest_port = free_port();
    let metrics_port = free_port();

    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("receiver.yaml");
    let log_path = dir.path().join("receiver.log");

    let mut config = File::create(&config_path).unwrap();
    write!(
        config,
        // The broker is never reached: rdkafka resolves it in the background, so
        // the process serves without one and this test needs no container.
        r#"server:
  bind_address: "127.0.0.1:{ingest_port}"
metrics:
  enabled: true
  address: "127.0.0.1:{metrics_port}"
kafka:
  brokers:
    - "127.0.0.1:9092"
dlq:
  enabled: false
"#
    )
    .unwrap();
    config.flush().unwrap();

    let log = File::create(&log_path).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_dfe-receiver"))
        .arg("--config")
        .arg(&config_path)
        .arg("--metrics-addr")
        .arg(format!("127.0.0.1:{metrics_port}"))
        .arg("run")
        .envs([common::pod_memory()])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .expect("receiver binary should start");
    let mut guard = ServerProcess(child);

    let url = format!("http://127.0.0.1:{metrics_port}/metrics");
    let ingest = format!("http://127.0.0.1:{ingest_port}/ingest");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut body = String::new();

    while Instant::now() < deadline {
        if let Some(status) = guard.0.try_wait().unwrap() {
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            return Err(format!("receiver exited early with {status}:\n{log}"));
        }

        // The rate is sampled every 100th request and takes two samples. An
        // empty body is counted and sends nothing to the broker.
        for _ in 0..100 {
            if client.post(&ingest).send().await.is_err() {
                break;
            }
        }

        if let Ok(response) = client.get(&url).send().await {
            body = response.text().await.unwrap_or_default();
            let is_fed = body
                .lines()
                .filter(|line| line.starts_with("receiver_events_per_second"))
                .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
                .any(|rate| rate > 0.0);
            if is_fed {
                return Ok(());
            }
        }

        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let log = std::fs::read_to_string(&log_path).unwrap_or_default();
    Err(format!(
        "receiver_events_per_second not above 0 after 30s of requests while the \
         listeners were serving, so the orchestrator never fed it.\n\
         --- /metrics ---\n{body}\n--- stderr ---\n{log}"
    ))
}
