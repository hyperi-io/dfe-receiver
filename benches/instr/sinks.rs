// Project:   dfe-receiver
// File:      benches/instr/sinks.rs
// Purpose:   The config, metrics, discarding pipeline and fixture readers every workload's arms share
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The receiver as the arms run it: rules matching each Elastic dataset in the
//! fixtures, one org bound to the HTTP listener, and the loader on the discard
//! transport. That is an in-process sink with no buffer, not scalo's bounded
//! memory transport, so occupancy is the same at every iteration's start.
//!
//! Each step returns the bytes and the records it made, so teardown's sum is N
//! times the bytes of the fixture's expected records. Setup checks the records
//! themselves on the warm-up step, outside the count.

use std::sync::Arc;
use std::time::Duration;

use bench_harness::fixture;
use bytes::Bytes;
use dfe_receiver::config::{Config, DISCARD_TRANSPORT, OrgBinding};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::{Acks, BatchOutcome, Orchestrator, PipelineState};
use dfe_receiver::routing::{self, Router};
use dfe_receiver::tenancy::{Ingest, Listener};
use dfe_receiver::validation::depth::{self, MAX_PARSE_DEPTH};
use dfe_receiver::validation::{ValidationResult, Validator};
use scalo::metrics::{MetricsConfig, MetricsManager};
use scalo::rules::{MatchConfig, RuleConfig, SetAction};
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

/// The org the HTTP listener's records land in.
pub const ORG: &str = "acme";

/// A fixed arrival time, so every step writes the same bytes.
pub const NOW_MS: u128 = 1_760_000_000_000;

/// A row setting `_source` to `source` on a record whose `field` equals `value`.
fn source(id: &str, field: &str, value: &str, source: &str) -> RuleConfig {
    RuleConfig::new(id, "_source", SetAction::value(source))
        .matching(MatchConfig::equals(field, value))
}

/// The config every arm builds from.
pub fn config() -> Config {
    let mut config = Config::default();
    config.rules.rules = vec![
        source(
            "cisco-ios",
            "data_stream.dataset",
            "cisco_ios.log",
            "cisco_ios",
        ),
        source(
            "cylance",
            "data_stream.dataset",
            "cylance.protect",
            "cylance",
        ),
        source("panw", "event.dataset", "panw.panos", "panw"),
        RuleConfig::new("cisco-ios-org", "_org_id", SetAction::value(ORG))
            .matching(MatchConfig::equals("_source", "cisco_ios")),
    ];
    config.ingest_bindings.listeners.insert(
        Listener::Http,
        OrgBinding {
            orgs: vec![ORG.to_string()],
            default_org: None,
            relay: None,
        },
    );
    config.destinations.default = "loader".into();
    config.loader.transport = DISCARD_TRANSPORT.to_string();
    config.routing.dlq.enabled = false;
    config
}

/// The receiver's metrics on an offline manager, with the manager kept alive.
pub struct Instruments {
    _manager: MetricsManager,
    pub metrics: Arc<Metrics>,
}

/// The metrics the service registers, on a Prometheus recorder with no export.
pub fn instruments(config: &Config) -> Instruments {
    let manager = MetricsManager::with_config(MetricsConfig::offline("dfe"));
    let metrics = Arc::new(Metrics::register_on(
        Arc::new(config.scaling.build_pressure()),
        &manager,
    ));
    Instruments {
        _manager: manager,
        metrics,
    }
}

/// The stages the pipeline runs on each record before dispatch, built from
/// the config as the pipeline builds its own.
pub struct Stages {
    validator: Validator,
    router: Router,
    pub instruments: Instruments,
}

impl Stages {
    /// # Panics
    ///
    /// When the router can't be built from `config`.
    pub fn new(config: &Config) -> Self {
        let router = match Router::new(config, &config.resolved_destinations()) {
            Ok(router) => router,
            Err(e) => panic!("router: {e}"),
        };
        Self {
            validator: Validator::new(config.validation.clone()),
            router,
            instruments: instruments(config),
        }
    }

    /// Whether `record` passes the nesting-depth check.
    pub fn depth_ok(&self, record: &[u8]) -> bool {
        depth::admit(record, MAX_PARSE_DEPTH, Some(&self.instruments.metrics)).is_ok()
    }

    /// Whether `record` passes the depth check and validates as a JSON object.
    pub fn valid(&self, record: &Bytes) -> bool {
        self.depth_ok(record) && self.validator.validate(record) == ValidationResult::Valid
    }

    /// Validate, strip and route `records` from `ingest` under one tally, as
    /// the pipeline runs one batch, and add each routed record to `out`.
    pub fn route_into(&self, records: Vec<Bytes>, ingest: &Ingest, out: &mut Vec<Bytes>) {
        let mut tally = self.router.tally();
        for record in records {
            if !self.valid(&record) {
                continue;
            }
            let record = if self.router.strips_org_id() {
                match routing::strip_org_id(record) {
                    Ok(record) => record,
                    Err(_) => continue,
                }
            } else {
                record
            };
            let record = routing::one_line(routing::strip_original(record));
            if let Ok(routed) = self.router.route(record, ingest, NOW_MS, &mut tally) {
                out.push(routed.payload);
            }
        }
    }
}

/// The pipeline on a current-thread runtime, which makes no thread of its own.
pub struct Pipeline {
    state: Arc<PipelineState>,
    _orchestrator: Orchestrator,
    // Dropped last, after everything holding a handle to it.
    runtime: Runtime,
}

impl Pipeline {
    /// Build the pipeline over `config` and `metrics`. Its background tasks
    /// are never started, as no arm reads what they maintain.
    ///
    /// # Panics
    ///
    /// When the runtime or the pipeline can't be built.
    pub fn start(config: &Config, metrics: &Arc<Metrics>) -> Self {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(e) => panic!("runtime: {e}"),
        };
        let built = runtime.block_on(Orchestrator::new(
            config.clone(),
            Arc::clone(metrics),
            CancellationToken::new(),
        ));
        let orchestrator = match built {
            Ok(orchestrator) => orchestrator,
            Err(e) => panic!("pipeline: {e}"),
        };
        Self {
            state: orchestrator.state(),
            _orchestrator: orchestrator,
            runtime,
        }
    }

    /// The acknowledgement setting a listener named `transport` runs with,
    /// built as the HTTP listener builds its own.
    pub fn acks(&self, transport: &'static str, config: &Config) -> Acks {
        self.state.acks(
            transport,
            config.server.acknowledgements,
            Some(Duration::from_millis(config.server.request_timeout_ms)),
        )
    }

    /// One batch through the pipeline, run to completion on this thread.
    pub fn offer(&self, payloads: Vec<Bytes>, acks: &Acks, ingest: &Ingest) -> BatchOutcome {
        let reserved = self.state.reservation();
        self.runtime.block_on(
            self.state
                .process_reserved(reserved, payloads, acks, None, ingest),
        )
    }
}

/// `count` lines of the fixture at `relative`, cycled in order, each without its LF.
pub fn records(relative: &str, count: usize) -> Vec<Vec<u8>> {
    let bytes = fixture(relative);
    let lines: Vec<&[u8]> = bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    lines
        .iter()
        .cycle()
        .take(count)
        .map(|line| line.to_vec())
        .collect()
}

/// What a step made, as its iteration returns it: the bytes, then the records.
pub fn made(out: &[Bytes]) -> (u64, u64) {
    let bytes = out.iter().map(|record| record.len() as u64).sum();
    (bytes, out.len() as u64)
}

/// The sum teardown expects of `n` steps that each make `records`.
#[allow(
    dead_code,
    reason = "the unit tests call it, and cargo bench compiles them out"
)]
pub fn total(records: &[Vec<u8>], n: usize) -> u64 {
    let bytes: u64 = records.iter().map(|record| record.len() as u64).sum();
    bytes * n as u64
}

/// Check the warm-up step of `arm` made `expected`, record for record.
///
/// # Panics
///
/// When it made other records, so the run never counts a wrong result.
pub fn check(arm: &str, out: &[Bytes], expected: &[Vec<u8>]) {
    let same = out.len() == expected.len()
        && out
            .iter()
            .zip(expected)
            .all(|(made, want)| made[..] == want[..]);
    assert!(
        same,
        "{arm}: the warm-up made {} records that differ from the {} expected",
        out.len(),
        expected.len()
    );
}

/// Check the warm-up step of `arm` made `expected`, record for record, each equal as JSON whatever
/// the order of its keys, because the receiver's byte swap and its splice write members
/// in different places.
///
/// # Panics
///
/// When it made other records, so the run never counts a wrong result.
pub fn check_json(arm: &str, out: &[Bytes], expected: &[Vec<u8>]) {
    let same = out.len() == expected.len()
        && out.iter().zip(expected).all(|(made, want)| {
            match (
                serde_json::from_slice::<serde_json::Value>(made),
                serde_json::from_slice::<serde_json::Value>(want),
            ) {
                (Ok(made), Ok(want)) => made == want,
                _ => false,
            }
        });
    assert!(
        same,
        "{arm}: the warm-up made {} records that differ from the {} expected",
        out.len(),
        expected.len()
    );
}
