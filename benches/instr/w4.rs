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

/// Read the fixtures, build the receiver's parts and the arm's state, then
/// warm one step and check what it made.
fn build(name: &str, step: Step, expected: &str) -> BatchIteration {
    let expected = sinks::records(expected, B);
    let request = export();
    let sent: Vec<Vec<u8>> = request
        .resource_logs
        .iter()
        .flat_map(|resource| &resource.scope_logs)
        .flat_map(|scope| &scope.log_records)
        .map(Message::encode_to_vec)
        .collect();
    select_all(&sent);
    let mut otlp = Otlp {
        request,
        rows: sinks::records(CONVERTED, B)
            .into_iter()
            .map(Bytes::from)
            .collect(),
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

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        use super::{ARMS, B, sinks};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            for (name, _, _, expected, digest) in ARMS {
                let bytes = sinks::total(&sinks::records(expected, B), 1);
                assert_eq!(
                    bytes, digest,
                    "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in ARMS"
                );
            }
        });
    }
}
