// Project:   dfe-receiver
// File:      benches/instr/w4.rs
// Purpose:   W4, one OTLP logs export written as HyperDX log rows
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One decoded OTLP logs export of B records under one resource and scope, taken a stage further
//! by each arm as both OTLP listeners run it. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each expected row, which no receiver change touches. A copied row.
//! - `convert_batch_b100`: the export's records as rows of the OTel logs table. A converted record.
//! - `route_batch_b100`: the depth check, validation, the strips, the rules, the org clamp and the header fields. A routed record.

use bench_harness::{Arm, BatchIteration, fixture, select_all};
use bytes::Bytes;
use dfe_receiver::server::otlp::convert::{OtlpMode, convert_logs};
use dfe_receiver::server::otlp::pb::collector::logs::v1::ExportLogsServiceRequest;
use dfe_receiver::tenancy::{Ingest, Principal};
use prost::Message;

use crate::sinks::{self, Stages};

/// N: the batches each arm counts.
const N: usize = 5_000;

/// B: the records one export carries.
const B: usize = 100;

/// The listener the export arrives on.
const TRANSPORT: &str = "otlp";

/// The export as sent, its records cycled to B.
const EXPORT: &str = "w4/logs.binpb";

/// The rows the converter makes, one a line.
const CONVERTED: &str = "w4/converted.ndjson";

/// One step through an arm's work, returning the bytes and the records it made.
type Step = fn(&mut Otlp) -> (u64, u64);

/// Each arm's name, path, step, expected rows and digest, the control first. The digest is the
/// bytes one step makes, and a unit test holds it to the fixtures.
const ARMS: [(&str, &str, Step, &str, u64); 3] = [
    (
        "control_copy_batch_b100",
        "control",
        copy_step,
        CONVERTED,
        75_000,
    ),
    (
        "convert_batch_b100",
        "hyperdx",
        convert_step,
        CONVERTED,
        75_000,
    ),
    (
        "route_batch_b100",
        "hyperdx, sent",
        route_step,
        "w4/routed.ndjson",
        82_300,
    ),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    ARMS.iter()
        .enumerate()
        .map(|(at, &(name, path, step, expected, digest))| {
            let arm = Arm::batch(name, N, B, move || build(name, step, expected))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// One arm's state, built outside the count.
struct Otlp {
    request: ExportLogsServiceRequest,
    rows: Vec<Bytes>,
    stages: Stages,
    ingest: Ingest,
    out: Vec<Bytes>,
}

/// The export with its records cycled in order to B.
fn export() -> ExportLogsServiceRequest {
    let mut request = match ExportLogsServiceRequest::decode(&fixture(EXPORT)[..]) {
        Ok(request) => request,
        Err(e) => panic!("{EXPORT}: {e}"),
    };
    for resource in &mut request.resource_logs {
        for scope in &mut resource.scope_logs {
            scope.log_records = scope.log_records.iter().cycle().take(B).cloned().collect();
        }
    }
    request
}

/// What the arms read, fingerprinted so that runs on other inputs don't compare: the whole export,
/// then the rows the control copies.
fn inputs(request: &ExportLogsServiceRequest, rows: &[Bytes]) -> Vec<Bytes> {
    std::iter::once(Bytes::from(request.encode_to_vec()))
        .chain(rows.iter().cloned())
        .collect()
}

/// Read the fixtures, build the receiver's parts and the arm's state, then
/// warm one step and check what it made.
fn build(name: &str, step: Step, expected: &str) -> BatchIteration {
    let expected = sinks::records(expected, B);
    let request = export();
    let rows: Vec<Bytes> = sinks::records(CONVERTED, B)
        .into_iter()
        .map(Bytes::from)
        .collect();
    select_all(inputs(&request, &rows));
    let mut otlp = Otlp {
        request,
        rows,
        stages: Stages::new(&sinks::config()),
        ingest: Ingest::sent(Principal::Listener(TRANSPORT)),
        out: Vec::with_capacity(B),
    };
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    step(&mut otlp);
    sinks::check_json(name, &otlp.out, &expected);
    Box::new(move |_| step(&mut otlp))
}

/// The export's rows, as either listener's handler makes them.
fn converted(otlp: &Otlp) -> Vec<Bytes> {
    convert_logs(&otlp.request, OtlpMode::HyperDx).unwrap_or_default()
}

fn copy_step(otlp: &mut Otlp) -> (u64, u64) {
    otlp.out.clear();
    for row in &otlp.rows {
        otlp.out.push(Bytes::copy_from_slice(row));
    }
    sinks::made(&otlp.out)
}

fn convert_step(otlp: &mut Otlp) -> (u64, u64) {
    otlp.out = converted(otlp);
    sinks::made(&otlp.out)
}

fn route_step(otlp: &mut Otlp) -> (u64, u64) {
    let records = converted(otlp);
    otlp.out.clear();
    otlp.stages.route_into(records, &otlp.ingest, &mut otlp.out);
    sinks::made(&otlp.out)
}

// The bench target has `harness = false`, so it compiles this module without its tests: each
// test holds its own imports.
#[cfg(test)]
mod tests {
    /// Building an arm checks its rows against the fixture, so a step that makes other rows, or
    /// other bytes, fails here without a bench run.
    #[test]
    fn each_arms_step_makes_its_fixtures_rows_and_digest() {
        use super::{ARMS, B, build};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            for (name, _, step, expected, digest) in ARMS {
                let made = build(name, step, expected)(0);
                assert_eq!(made, (digest, B as u64), "{name}: bytes and records a step");
            }
        });
    }

    #[test]
    fn a_change_anywhere_in_the_export_changes_the_inputs() {
        use super::{ExportLogsServiceRequest, export, inputs};

        type Change = fn(&mut ExportLogsServiceRequest);
        let changes: [(&str, Change); 4] = [
            ("resource", |sent| sent.resource_logs[0].resource = None),
            ("resource schema URL", |sent| {
                sent.resource_logs[0].schema_url.push('x');
            }),
            ("scope", |sent| {
                sent.resource_logs[0].scope_logs[0].scope = None;
            }),
            ("scope schema URL", |sent| {
                sent.resource_logs[0].scope_logs[0].schema_url.push('x');
            }),
        ];
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            let as_sent = inputs(&export(), &[]);
            for (part, change) in changes {
                let mut other = export();
                change(&mut other);
                assert_ne!(inputs(&other, &[]), as_sent, "{part}");
            }
        });
    }
}
