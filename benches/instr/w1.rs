// Project:   dfe-receiver
// File:      benches/instr/w1.rs
// Purpose:   W1, an HTTP NDJSON body of Elastic Agent and Filebeat records
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One POST body of B records, taken a stage further by each arm in the order
//! the ingest handler and the pipeline run them. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each record, which no receiver change touches. A copied record.
//! - `split_batch_b100`: the NDJSON split of the body, one payload a record. A split payload.
//! - `split_events_batch_b100`: the same records split out of an object of `events`. A split payload.
//! - `depth_batch_b100`: the nesting-depth check on each record. An admitted payload.
//! - `validate_batch_b100`: validation of each record as a JSON object. A valid payload.
//! - `route_batch_b100`: the `_org_id` and original-event strips, the rules, the org clamp and the header fields. A routed record.
//! - `route_lines_batch_b100`: the same stages on records printed over several lines. A routed record on one line.
//! - `pipeline_batch_b100`: the pipeline's batch handling and dispatch, in place of the stages run by hand. The discard destination.

use bench_harness::{Arm, BatchIteration, select_all};
use bytes::Bytes;
use dfe_receiver::bench_internals;
use dfe_receiver::pipeline::Acks;
use dfe_receiver::tenancy::{Ingest, Principal};

use crate::sinks::{self, Pipeline, Stages};

/// N: the batches each arm counts.
const N: usize = 20_000;

/// B: the records one POST body carries.
const B: usize = 100;

/// The listener the records arrive on.
const TRANSPORT: &str = "http";

/// The records as sent, one a line.
const EVENTS: &str = "w1/events.ndjson";

/// One step through an arm's work, returning the bytes and the records it made.
pub type Step = fn(&mut Http) -> (u64, u64);

/// What each step's records are checked against.
#[derive(Clone, Copy)]
pub enum Expect {
    /// The records as sent.
    Sent,
    /// A hand-checked file, one record a line.
    File(&'static str),
    /// A hand-checked file, one JSON record a line, equal as JSON whatever the key order.
    Json(&'static str),
    /// Dropped at the discard destination, so the count alone is checked.
    Count,
}

impl Expect {
    /// The records one step must make, or none where the count alone is checked.
    pub fn records(self) -> Option<Vec<Vec<u8>>> {
        match self {
            Self::Sent => Some(sinks::records(EVENTS, B)),
            Self::File(path) | Self::Json(path) => Some(sinks::records(path, B)),
            Self::Count => None,
        }
    }
}

/// Each arm's name, path, step, check and digest, the control first. The digest is the bytes one
/// step makes (none where the count alone is checked), and a unit test holds it to the fixtures.
const ARMS: [(&str, &str, Step, Expect, u64); 8] = [
    (
        "control_copy_batch_b100",
        "control",
        copy_step,
        Expect::Sent,
        73_450,
    ),
    (
        "split_batch_b100",
        "ndjson",
        split_step,
        Expect::Sent,
        73_450,
    ),
    (
        "split_events_batch_b100",
        "events",
        split_events_step,
        Expect::Sent,
        73_450,
    ),
    (
        "depth_batch_b100",
        "ndjson",
        depth_step,
        Expect::Sent,
        73_450,
    ),
    (
        "validate_batch_b100",
        "ndjson",
        validate_step,
        Expect::Sent,
        73_450,
    ),
    (
        "route_batch_b100",
        "ndjson, sent",
        route_step,
        Expect::File("w1/routed.ndjson"),
        80_650,
    ),
    (
        "route_lines_batch_b100",
        "events, printed, sent",
        route_lines_step,
        Expect::File("w1/routed-lines.ndjson"),
        82_150,
    ),
    // Interference-sensitive: the HTTP listener holds its answer, so each batch runs under a timeout on the runtime's timer.
    (
        "pipeline_batch_b100",
        "ndjson, sent, discard",
        pipeline_step,
        Expect::Count,
        0,
    ),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    ARMS.iter()
        .enumerate()
        .map(|(at, &(name, path, step, expect, digest))| {
            let arm = Arm::batch(name, N, B, move || build(EVENTS, name, step, expect))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// One arm's state, built outside the count.
pub struct Http {
    pub step: Step,
    pub body: Bytes,
    /// The same records as an object of `events`.
    pub events: Bytes,
    /// `events` with a line break ahead of each key but a record's first.
    pub printed: Bytes,
    pub lines: Vec<Bytes>,
    pub stages: Stages,
    pub ingest: Ingest,
    pipeline: Option<(Pipeline, Acks)>,
    pub out: Vec<Bytes>,
}

/// Read the fixtures, build the receiver's parts and the arm's state, then
/// warm one step and check what it made.
pub fn build(events: &str, name: &str, step: Step, expect: Expect) -> BatchIteration {
    let records = sinks::records(events, B);
    select_all(&records);
    let mut body = Vec::new();
    for record in &records {
        body.extend_from_slice(record);
        body.push(b'\n');
    }

    let events = [br#"{"events":["#.as_slice(), &records.join(&b','), b"]}"].concat();
    // A quote inside a string is escaped, so this pair is always ahead of a key.
    let printed = String::from_utf8_lossy(&events).replace(",\"", ",\n\"");

    let config = sinks::config();
    let stages = Stages::new(&config);
    let pipeline = matches!(expect, Expect::Count).then(|| {
        let pipeline = Pipeline::start(&config, &stages.instruments.metrics);
        let acks = pipeline.acks(TRANSPORT, &config);
        (pipeline, acks)
    });
    let mut http = Http {
        step,
        body: Bytes::from(body),
        events: Bytes::from(events),
        printed: Bytes::from(printed),
        lines: records.into_iter().map(Bytes::from).collect(),
        stages,
        ingest: Ingest::sent(Principal::Listener(TRANSPORT)),
        pipeline,
        out: Vec::with_capacity(B),
    };
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    (http.step)(&mut http);
    if let Some(expected) = expect.records() {
        match expect {
            Expect::Json(_) => sinks::check_json(name, &http.out, &expected),
            _ => sinks::check(name, &http.out, &expected),
        }
    }
    Box::new(move |_| (http.step)(&mut http))
}

/// The body split as the ingest handler splits it, or no records.
fn split_body(body: &Bytes) -> Vec<Bytes> {
    match bench_internals::split_batch_body(body) {
        Some(Ok(payloads)) => payloads,
        _ => Vec::new(),
    }
}

pub fn copy_step(http: &mut Http) -> (u64, u64) {
    http.out.clear();
    for line in &http.lines {
        http.out.push(Bytes::copy_from_slice(line));
    }
    sinks::made(&http.out)
}

pub fn split_step(http: &mut Http) -> (u64, u64) {
    http.out = split_body(&http.body);
    sinks::made(&http.out)
}

fn split_events_step(http: &mut Http) -> (u64, u64) {
    http.out = split_body(&http.events);
    sinks::made(&http.out)
}

fn depth_step(http: &mut Http) -> (u64, u64) {
    http.out = split_body(&http.body);
    http.out.retain(|record| http.stages.depth_ok(record));
    sinks::made(&http.out)
}

fn validate_step(http: &mut Http) -> (u64, u64) {
    http.out = split_body(&http.body);
    http.out.retain(|record| http.stages.valid(record));
    sinks::made(&http.out)
}

pub fn route_step(http: &mut Http) -> (u64, u64) {
    http.out.clear();
    http.stages
        .route_into(split_body(&http.body), &http.ingest, &mut http.out);
    sinks::made(&http.out)
}

fn route_lines_step(http: &mut Http) -> (u64, u64) {
    http.out.clear();
    http.stages
        .route_into(split_body(&http.printed), &http.ingest, &mut http.out);
    sinks::made(&http.out)
}

fn pipeline_step(http: &mut Http) -> (u64, u64) {
    let Some((pipeline, acks)) = &http.pipeline else {
        return (0, 0);
    };
    let outcome = pipeline.offer(split_body(&http.body), acks, &http.ingest);
    (0, outcome.accepted as u64)
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        use super::{ARMS, sinks};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            for (name, _, _, expect, digest) in ARMS {
                let bytes = expect
                    .records()
                    .map_or(0, |records| sinks::total(&records, 1));
                assert_eq!(
                    bytes, digest,
                    "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in ARMS"
                );
            }
        });
    }
}
