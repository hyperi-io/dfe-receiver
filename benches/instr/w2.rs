// Project:   dfe-receiver
// File:      benches/instr/w2.rs
// Purpose:   W2, a syslog TCP stream of RFC 3164 and RFC 5424 lines
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! B lines off one TCP read, taken a stage further by each arm as the TCP
//! listener runs them. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each line, which no receiver change touches. A copied line.
//! - `frame_lf_batch_b100`: RFC 6587 framing of an LF-delimited stream. A frame.
//! - `frame_octet_batch_b100`: RFC 6587 framing of an octet-counted stream. A frame.
//! - `convert_batch_b100`: the text decode and the RFC 3164 or RFC 5424 parse to JSON, over LF framing. A converted record.
//! - `route_batch_b100`: the depth check, validation, the strips, the rules, the org clamp and the header fields. A routed record.
//! - `pipeline_batch_b100`: the pipeline's batch handling and dispatch, in place of the stages run by hand. The discard destination.

use bench_harness::{Arm, BatchIteration, select_all};
use bytes::{Bytes, BytesMut};
use dfe_receiver::bench_internals;
use dfe_receiver::pipeline::Acks;
use dfe_receiver::server::syslog::convert::{Converter, SOURCE};
use dfe_receiver::server::syslog::framing::SyslogFrameDecoder;
use dfe_receiver::tenancy::{Ingest, Principal};
use tokio_util::codec::Decoder;

use crate::sinks::{self, Pipeline, Stages};

/// N: the batches each arm counts.
const N: usize = 20_000;

/// B: the lines one read brings in.
const B: usize = 100;

/// The listener the lines arrive on.
const TRANSPORT: &str = "syslog";

/// The lines as sent.
const LINES: &str = "w2/lines.txt";

/// One step through an arm's work, returning the bytes and the records it made.
type Step = fn(&mut Syslog) -> (u64, u64);

/// What each step's records are checked against.
#[derive(Clone, Copy)]
enum Expect {
    /// The lines as sent.
    Sent,
    /// A hand-checked file, one record a line.
    File(&'static str),
    /// Dropped at the discard destination, so the count alone is checked.
    Count,
}

impl Expect {
    /// The records one step must make, or none where the count alone is checked.
    fn records(self) -> Option<Vec<Vec<u8>>> {
        match self {
            Self::Sent => Some(sinks::records(LINES, B)),
            Self::File(path) => Some(sinks::records(path, B)),
            Self::Count => None,
        }
    }
}

/// How the lines are framed on the stream.
#[derive(Clone, Copy)]
enum Framing {
    /// Each line ends in LF.
    Lf,
    /// Each line follows its length and a space.
    Octet,
}

/// Each arm's name, path, step, framing, check and digest, the control first. The digest is the
/// bytes one step makes (none where the count alone is checked), and a unit test holds it to the fixtures.
const ARMS: [(&str, &str, Step, Framing, Expect, u64); 6] = [
    (
        "control_copy_batch_b100",
        "control",
        copy_step,
        Framing::Lf,
        Expect::Sent,
        30_172,
    ),
    (
        "frame_lf_batch_b100",
        "lf",
        frame_step,
        Framing::Lf,
        Expect::Sent,
        30_172,
    ),
    (
        "frame_octet_batch_b100",
        "octet",
        frame_step,
        Framing::Octet,
        Expect::Sent,
        30_172,
    ),
    (
        "convert_batch_b100",
        "lf, 3164 and 5424",
        convert_step,
        Framing::Lf,
        Expect::File("w2/converted.ndjson"),
        40_272,
    ),
    (
        "route_batch_b100",
        "lf, 3164 and 5424, built",
        route_step,
        Framing::Lf,
        Expect::File("w2/routed.ndjson"),
        45_872,
    ),
    // Syslog answers at enqueue, so no batch waits on the runtime's timer.
    (
        "pipeline_batch_b100",
        "lf, 3164 and 5424, built, discard",
        pipeline_step,
        Framing::Lf,
        Expect::Count,
        0,
    ),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    ARMS.iter()
        .enumerate()
        .map(|(at, &(name, path, step, framing, expect, digest))| {
            let setup = move || build(name, step, framing, expect);
            let arm = Arm::batch(name, N, B, setup).path(path).expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// One arm's state, built outside the count.
struct Syslog {
    step: Step,
    stream: Vec<u8>,
    lines: Vec<Bytes>,
    decoder: SyslogFrameDecoder,
    converter: Converter,
    stages: Stages,
    ingest: Ingest,
    pipeline: Option<(Pipeline, Acks)>,
    out: Vec<Bytes>,
}

/// Read the fixtures, build the receiver's parts and the arm's state, then
/// warm one step and check what it made.
fn build(name: &str, step: Step, framing: Framing, expect: Expect) -> BatchIteration {
    let lines = sinks::records(LINES, B);
    select_all(&lines);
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

    let config = sinks::config();
    let stages = Stages::new(&config);
    let pipeline = matches!(expect, Expect::Count).then(|| {
        let pipeline = Pipeline::start(&config, &stages.instruments.metrics);
        (pipeline, Acks::at_enqueue())
    });
    let mut syslog = Syslog {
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
        out: Vec::with_capacity(B),
    };
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    (syslog.step)(&mut syslog);
    if let Some(expected) = expect.records() {
        sinks::check(name, &syslog.out, &expected);
    }
    Box::new(move |_| (syslog.step)(&mut syslog))
}

/// Every frame in the stream, as the listener's decoder yields them.
fn frames(syslog: &mut Syslog) -> Vec<Bytes> {
    let mut buffer = BytesMut::from(&syslog.stream[..]);
    let mut frames = Vec::with_capacity(B);
    while let Ok(Some(frame)) = syslog.decoder.decode(&mut buffer) {
        frames.push(frame);
    }
    frames
}

/// Each frame decoded as text and converted to JSON as it comes off the
/// stream, as the listener's push does.
fn converted(syslog: &mut Syslog) -> Vec<Bytes> {
    let mut buffer = BytesMut::from(&syslog.stream[..]);
    let mut records = Vec::with_capacity(B);
    while let Ok(Some(frame)) = syslog.decoder.decode(&mut buffer) {
        let raw = bench_internals::decode_lossy(&frame, &syslog.stages.instruments.metrics);
        if let Ok(record) = syslog.converter.convert(&raw) {
            records.push(record);
        }
    }
    records
}

fn copy_step(syslog: &mut Syslog) -> (u64, u64) {
    syslog.out.clear();
    for line in &syslog.lines {
        syslog.out.push(Bytes::copy_from_slice(line));
    }
    sinks::made(&syslog.out)
}

fn frame_step(syslog: &mut Syslog) -> (u64, u64) {
    syslog.out = frames(syslog);
    sinks::made(&syslog.out)
}

fn convert_step(syslog: &mut Syslog) -> (u64, u64) {
    syslog.out = converted(syslog);
    sinks::made(&syslog.out)
}

fn route_step(syslog: &mut Syslog) -> (u64, u64) {
    let records = converted(syslog);
    syslog.out.clear();
    syslog
        .stages
        .route_into(records, &syslog.ingest, &mut syslog.out);
    sinks::made(&syslog.out)
}

fn pipeline_step(syslog: &mut Syslog) -> (u64, u64) {
    let records = converted(syslog);
    let Some((pipeline, acks)) = &syslog.pipeline else {
        return (0, 0);
    };
    let outcome = pipeline.offer(&records, acks, &syslog.ingest);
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
            for (name, _, _, _, expect, digest) in ARMS {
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
