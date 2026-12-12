// Project:   dfe-receiver
// File:      benches/instr/w2.rs
// Purpose:   W2, a syslog TCP stream of RFC 3164 and RFC 5424 lines
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! B lines off one TCP read, taken a stage further by each arm: framing, the
//! text decode and the conversion to JSON, the per-record stages and routing,
//! then the pipeline to the discard destination, as the TCP listener runs them.

use bytes::{Bytes, BytesMut};
use dfe_receiver::bench_internals;
use dfe_receiver::pipeline::Acks;
use dfe_receiver::server::syslog::convert::{Converter, SOURCE};
use dfe_receiver::server::syslog::framing::SyslogFrameDecoder;
use dfe_receiver::tenancy::{Ingest, Principal};
use tokio_util::codec::Decoder;

use crate::harness::{self, Arm, Built, Done, Expected, Iteration, Unit, Workload};
use crate::sinks::{self, Pipeline, Stages};

/// B: the lines one read brings in.
const B: u64 = 100;

/// The listener the lines arrive on.
const TRANSPORT: &str = "syslog";

/// The syslog TCP workload.
pub static WORKLOAD: Workload = Workload {
    name: "w2_syslog",
    n: 20_000,
    arms: &[
        Arm {
            name: "control_copy_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: true,
            adds: "a copy of each line, which no receiver change touches",
            path: "control",
            boundary: "copied line",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: control,
        },
        Arm {
            name: "frame_lf_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "RFC 6587 framing of an LF-delimited stream",
            path: "lf",
            boundary: "frame",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: frame_lf,
        },
        Arm {
            name: "frame_octet_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "RFC 6587 framing of an octet-counted stream",
            path: "octet",
            boundary: "frame",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: frame_octet,
        },
        Arm {
            name: "convert_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the text decode and the RFC 3164 or RFC 5424 parse to JSON, over LF framing",
            path: "lf, 3164 and 5424",
            boundary: "converted record",
            threads: &[],
            interference_sensitive: false,
            sink_only: None,
            setup: convert,
        },
        Arm {
            name: "route_batch_b100",
            unit: Unit::Batch,
            batch: B,
            control: false,
            adds: "the depth check, validation, the strips, the rules, the org clamp and the header fields",
            path: "lf, 3164 and 5424, built",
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
            path: "lf, 3164 and 5424, built, discard",
            boundary: "discard destination",
            threads: &[],
            // Syslog answers at enqueue, so no batch waits on the runtime's timer.
            interference_sensitive: false,
            sink_only: None,
            setup: pipeline,
        },
    ],
};

/// What each step compares against.
#[derive(Clone, Copy)]
enum Expect {
    /// The lines as sent.
    Sent,
    /// A hand-checked file, one record a line.
    File(&'static str),
    /// Nothing kept: the count alone is checked.
    Count,
}

/// How the lines are framed on the stream.
#[derive(Clone, Copy)]
enum Framing {
    /// Each line ends in LF.
    Lf,
    /// Each line follows its length and a space.
    Octet,
}

/// One arm's state, built outside the count.
struct Syslog {
    step: fn(&mut Syslog) -> Done,
    stream: Vec<u8>,
    lines: Vec<Bytes>,
    decoder: SyslogFrameDecoder,
    converter: Converter,
    stages: Stages,
    ingest: Ingest,
    pipeline: Option<(Pipeline, Acks)>,
    out: Vec<Bytes>,
}

impl Iteration for Syslog {
    fn step(&mut self) -> Done {
        (self.step)(self)
    }

    fn last(&self) -> Vec<Vec<u8>> {
        self.out.iter().map(|record| record.to_vec()).collect()
    }
}

fn control(_: &Arm) -> Built {
    build(copy_step, Framing::Lf, Expect::Sent, false)
}

fn frame_lf(_: &Arm) -> Built {
    build(frame_step, Framing::Lf, Expect::Sent, false)
}

fn frame_octet(_: &Arm) -> Built {
    build(frame_step, Framing::Octet, Expect::Sent, false)
}

fn convert(_: &Arm) -> Built {
    build(
        convert_step,
        Framing::Lf,
        Expect::File("w2/converted.ndjson"),
        false,
    )
}

fn route(_: &Arm) -> Built {
    build(
        route_step,
        Framing::Lf,
        Expect::File("w2/routed.ndjson"),
        false,
    )
}

fn pipeline(_: &Arm) -> Built {
    build(pipeline_step, Framing::Lf, Expect::Count, true)
}

/// Read the fixtures, and build the receiver's parts and the arm's state.
fn build(
    step: fn(&mut Syslog) -> Done,
    framing: Framing,
    expect: Expect,
    with_pipeline: bool,
) -> Built {
    let lines = harness::cycle(&harness::lines(&harness::read("w2/lines.txt")), B);
    let fingerprint = harness::fingerprint(&lines);
    let mut stream = Vec::new();
    for line in &lines {
        match framing {
            Framing::Lf => {
                stream.extend_from_slice(line);
                stream.push(b'\n');
            }
            Framing::Octet => {
                stream.extend_from_slice(format!("{} ", line.len()).as_bytes());
                stream.extend_from_slice(line);
            }
        }
    }
    let expected = match expect {
        Expect::Sent => Expected::records(&lines),
        Expect::File(path) => {
            Expected::records(&harness::cycle(&harness::lines(&harness::read(path)), B))
        }
        Expect::Count => Expected::Count,
    };

    let config = sinks::config();
    let stages = Stages::new(&config);
    let pipeline = with_pipeline.then(|| {
        let pipeline = Pipeline::start(&config, &stages.instruments.metrics);
        (pipeline, Acks::at_enqueue())
    });
    let syslog = Syslog {
        step,
        stream,
        lines: lines.into_iter().map(Bytes::from).collect(),
        decoder: SyslogFrameDecoder::with_max_frame(
            config.syslog.max_message_size,
            config.syslog.max_frame_size,
        ),
        converter: Converter::new(
            config.syslog.timezone.offset(),
            config.raw_capture_for(&config.syslog.raw_capture),
        ),
        stages,
        ingest: Ingest::built(Principal::Listener(TRANSPORT), SOURCE),
        pipeline,
        out: Vec::with_capacity(B as usize),
    };
    Built {
        iteration: Box::new(syslog),
        fingerprint,
        expected,
    }
}

/// Every frame in the stream, as the listener's decoder yields them.
fn frames(syslog: &mut Syslog) -> Vec<Bytes> {
    let mut buffer = BytesMut::from(&syslog.stream[..]);
    let mut frames = Vec::with_capacity(B as usize);
    while let Ok(Some(frame)) = syslog.decoder.decode(&mut buffer) {
        frames.push(frame);
    }
    frames
}

/// Each frame decoded as text and converted to JSON as it comes off the
/// stream, as the listener's push does.
fn converted(syslog: &mut Syslog) -> Vec<Bytes> {
    let mut buffer = BytesMut::from(&syslog.stream[..]);
    let mut records = Vec::with_capacity(B as usize);
    while let Ok(Some(frame)) = syslog.decoder.decode(&mut buffer) {
        let raw = bench_internals::decode_lossy(&frame, &syslog.stages.instruments.metrics);
        if let Ok(record) = syslog.converter.convert(&raw) {
            records.push(record);
        }
    }
    records
}

fn copy_step(syslog: &mut Syslog) -> Done {
    syslog.out.clear();
    for line in &syslog.lines {
        syslog.out.push(Bytes::copy_from_slice(line));
    }
    harness::made(&syslog.out)
}

fn frame_step(syslog: &mut Syslog) -> Done {
    syslog.out = frames(syslog);
    harness::made(&syslog.out)
}

fn convert_step(syslog: &mut Syslog) -> Done {
    syslog.out = converted(syslog);
    harness::made(&syslog.out)
}

fn route_step(syslog: &mut Syslog) -> Done {
    let records = converted(syslog);
    syslog.out.clear();
    syslog
        .stages
        .route_into(records, &syslog.ingest, &mut syslog.out);
    harness::made(&syslog.out)
}

fn pipeline_step(syslog: &mut Syslog) -> Done {
    let records = converted(syslog);
    let Some((pipeline, acks)) = &syslog.pipeline else {
        return Done::default();
    };
    let outcome = pipeline.offer(&records, acks, &syslog.ingest);
    Done {
        records: outcome.accepted as u64,
        bytes: 0,
    }
}
