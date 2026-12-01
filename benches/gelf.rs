// Project:   dfe-receiver
// File:      benches/gelf.rs
// Purpose:   GELF TCP framing and conversion throughput
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::hint::black_box;

use bytes::BytesMut;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use dfe_receiver::server::gelf::GelfFrameDecoder;
use dfe_receiver::server::gelf::convert::gelf_to_json;
use tokio_util::codec::Decoder;

/// Messages a framing run decodes.
const MESSAGES: usize = 2_000;

/// The listener's default message limit.
const MAX_MESSAGE: usize = 1024 * 1024;

/// GELF messages as a Docker log driver and an application logger send them.
const CORPUS: &[(&str, &str)] = &[
    (
        "docker",
        r#"{"version":"1.1","host":"web01","short_message":"GET /index.html 200 512","timestamp":1764460800.123,"level":6,"_container_id":"3f2a9c1b7d4e","_container_name":"nginx","_image_name":"nginx:1.29","_tag":"nginx","_command":"nginx -g daemon off;"}"#,
    ),
    (
        "app_error",
        r#"{"version":"1.1","host":"api-7c9d","short_message":"payment declined","full_message":"PaymentError: card declined\n  at charge (billing.js:88)\n  at handler (routes.js:41)","timestamp":1764460800.5,"level":3,"_request_id":"9b1f0c2e-4c1a-4d7e-a9f3-1c2b3d4e5f60","_user_id":"u-18342","_env":"prod"}"#,
    ),
];

/// `MESSAGES` messages from the corpus, each NUL-terminated.
fn stream() -> Vec<u8> {
    let mut out = Vec::new();
    for (_, message) in CORPUS.iter().cycle().take(MESSAGES) {
        out.extend_from_slice(message.as_bytes());
        out.push(0);
    }
    out
}

fn framing(c: &mut Criterion) {
    let mut group = c.benchmark_group("gelf_framing");
    let stream = stream();
    group.throughput(Throughput::Elements(MESSAGES as u64));
    // `whole` is one buffer holding every message, `reads` the 8 KiB reads a
    // socket hands over, which cut messages across reads.
    for (name, read) in [("whole", stream.len()), ("reads", 8 * 1024)] {
        group.bench_with_input(BenchmarkId::from_parameter(name), &stream, |b, stream| {
            b.iter(|| {
                let mut decoder = GelfFrameDecoder::new(MAX_MESSAGE);
                let mut buf = BytesMut::new();
                let mut n = 0usize;
                for chunk in stream.chunks(read) {
                    buf.extend_from_slice(chunk);
                    while let Ok(Some(frame)) = decoder.decode(&mut buf) {
                        n += frame.len();
                    }
                }
                black_box(n)
            });
        });
    }
    group.finish();
}

fn convert(c: &mut Criterion) {
    let mut group = c.benchmark_group("gelf_convert");
    group.throughput(Throughput::Elements(1));
    for (name, message) in CORPUS {
        group.bench_with_input(BenchmarkId::from_parameter(name), message, |b, message| {
            b.iter(|| gelf_to_json(black_box(message.as_bytes())));
        });
    }
    group.finish();
}

criterion_group!(benches, framing, convert);
criterion_main!(benches);
