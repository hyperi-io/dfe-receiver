// Project:   dfe-receiver
// File:      benches/instr/w1.rs
// Purpose:   W1, an HTTP NDJSON body of Elastic Agent and Filebeat records
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One POST body of B records, taken a stage further by each arm: the split,
//! the depth check, validation, the strips and routing, then the pipeline to
//! the discard destination, in the order the ingest handler and the pipeline
//! run them.

use bytes::Bytes;
use dfe_receiver::bench_internals;
use dfe_receiver::pipeline::Acks;
use dfe_receiver::tenancy::{Ingest, Principal};

use crate::harness::{self, Arm, Built, Done, Expected, Iteration, Unit, Workload};
use crate::sinks::{self, Pipeline, Stages};

/// B: the records one POST body carries.
const B: u64 = 100;

/// The listener the records arrive on.
const TRANSPORT: &str = "http";

/// The HTTP NDJSON workload.
pub static WORKLOAD: Workload = Workload {
    name: "w1_http",
    n: 20_000,
    arms: &[
        Arm {
            name: "control_copy_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: true,
            adds: "a copy of each record, which no receiver change touches",
            path: "control",
            boundary: "copied record",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: control,
        },
        Arm {
            name: "split_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the NDJSON split of the body, one payload a record",
            path: "ndjson",
            boundary: "split payload",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: split,
        },
        Arm {
            name: "depth_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the nesting-depth check on each record",
            path: "ndjson",
            boundary: "admitted payload",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: depth_check,
        },
        Arm {
            name: "validate_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "validation of each record as a JSON object",
            path: "ndjson",
            boundary: "valid payload",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: validate,
        },
        Arm {
            name: "route_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the _org_id and original-event strips, the rules, the org clamp and the header fields",
            path: "ndjson, sent",
            boundary: "routed record",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: route,
        },
        Arm {
            name: "pipeline_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the pipeline's batch handling and dispatch, in place of the stages run by hand",
            path: "ndjson, sent, discard",
            boundary: "discard destination",
            threads: &[],
            // The HTTP listener holds its answer, so each batch runs under a timeout on the runtime's timer.
            interference_sensitive: true,
            sink_only: None,
            setup: pipeline,
        },
    ],
};

/// What each step compares against.
#[derive(Clone, Copy)]
enum Expect {
    /// The records as sent.
    Sent,
    /// A hand-checked file, one record a line.
    File(&'static str),
    /// Nothing kept: the count alone is checked.
    Count,
}

/// One arm's state, built outside the count.
struct Http {
    step: fn(&mut Http) -> Done,
    body: Bytes,
    lines: Vec<Bytes>,
    stages: Stages,
    ingest: Ingest,
    pipeline: Option<(Pipeline, Acks)>,
    out: Vec<Bytes>,
}

impl Iteration for Http {
    fn step(&mut self) -> Done {
        (self.step)(self)
    }

    fn last(&self) -> Vec<Vec<u8>> {
        self.out.iter().map(|record| record.to_vec()).collect()
    }
}

fn control(_: &Arm) -> Built {
    build(copy_step, Expect::Sent, false)
}

fn split(_: &Arm) -> Built {
    build(split_step, Expect::Sent, false)
}

fn depth_check(_: &Arm) -> Built {
    build(depth_step, Expect::Sent, false)
}

fn validate(_: &Arm) -> Built {
    build(validate_step, Expect::Sent, false)
}

fn route(_: &Arm) -> Built {
    build(route_step, Expect::File("w1/routed.ndjson"), false)
}

fn pipeline(_: &Arm) -> Built {
    build(pipeline_step, Expect::Count, true)
}

/// Read the fixtures, and build the receiver's parts and the arm's state.
fn build(step: fn(&mut Http) -> Done, expect: Expect, with_pipeline: bool) -> Built {
    let records = harness::cycle(&harness::lines(&harness::read("w1/events.ndjson")), B);
    let fingerprint = harness::fingerprint(&records);
    let mut body = Vec::new();
    for record in &records {
        body.extend_from_slice(record);
        body.push(b'\n');
    }
    let expected = match expect {
        Expect::Sent => Expected::records(&records),
        Expect::File(path) => {
            Expected::records(&harness::cycle(&harness::lines(&harness::read(path)), B))
        }
        Expect::Count => Expected::Count,
    };

    let config = sinks::config();
    let stages = Stages::new(&config);
    let pipeline = with_pipeline.then(|| {
        let pipeline = Pipeline::start(&config, &stages.instruments.metrics);
        let acks = pipeline.acks(TRANSPORT, &config);
        (pipeline, acks)
    });
    let http = Http {
        step,
        body: Bytes::from(body),
        lines: records.into_iter().map(Bytes::from).collect(),
        stages,
        ingest: Ingest::sent(Principal::Listener(TRANSPORT)),
        pipeline,
        out: Vec::with_capacity(B as usize),
    };
    Built {
        iteration: Box::new(http),
        fingerprint,
        expected,
    }
}

/// The body split as the ingest handler splits it, or no records.
fn split_body(body: &Bytes) -> Vec<Bytes> {
    match bench_internals::split_batch_body(body) {
        Some(Ok(payloads)) => payloads,
        _ => Vec::new(),
    }
}

fn copy_step(http: &mut Http) -> Done {
    http.out.clear();
    for line in &http.lines {
        http.out.push(Bytes::copy_from_slice(line));
    }
    harness::made(&http.out)
}

fn split_step(http: &mut Http) -> Done {
    http.out = split_body(&http.body);
    harness::made(&http.out)
}

fn depth_step(http: &mut Http) -> Done {
    http.out = split_body(&http.body);
    http.out.retain(|record| http.stages.depth_ok(record));
    harness::made(&http.out)
}

fn validate_step(http: &mut Http) -> Done {
    http.out = split_body(&http.body);
    http.out.retain(|record| http.stages.valid(record));
    harness::made(&http.out)
}

fn route_step(http: &mut Http) -> Done {
    http.out.clear();
    http.stages
        .route_into(split_body(&http.body), &http.ingest, &mut http.out);
    harness::made(&http.out)
}

fn pipeline_step(http: &mut Http) -> Done {
    let Some((pipeline, acks)) = &http.pipeline else {
        return Done::default();
    };
    let outcome = pipeline.offer(&split_body(&http.body), acks, &http.ingest);
    Done {
        records: outcome.accepted as u64,
        bytes: 0,
    }
}
