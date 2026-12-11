// Project:   dfe-receiver
// File:      benches/instr/main.rs
// Purpose:   Instruction counts for the receiver's ingest paths, one workload a listener
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! W1 is an HTTP NDJSON body and W2 a syslog TCP stream, each taken through
//! the receiver one stage further an arm. Gungraun counts each arm's N
//! iterations in perf direct mode, with setup and teardown outside the count:
//!
//! ```text
//! cargo bench --bench instr --features jemalloc,bench-internals -- --default-tool=perf --nocapture
//! ```

#![allow(
    clippy::missing_panics_doc,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
mod harness;
#[cfg(target_os = "linux")]
mod sinks;
#[cfg(target_os = "linux")]
mod w1;
#[cfg(target_os = "linux")]
mod w2;

/// The allocator this bench links, as the release build links it.
#[cfg(target_os = "linux")]
const ALLOCATOR: harness::Allocator = if cfg!(feature = "jemalloc") {
    harness::Allocator::Jemalloc
} else {
    harness::Allocator::Glibc
};

/// The `library_benchmark_group!` name below, the second part of every row id.
#[cfg(target_os = "linux")]
const GROUP: &str = "instr";

#[cfg(target_os = "linux")]
mod linux {
    use std::hint::black_box;

    use gungraun::{library_benchmark, library_benchmark_group};

    use crate::ALLOCATOR;
    use crate::harness::{self, Case, Ran};
    use crate::{w1, w2};

    fn setup_w1(name: &str) -> Case {
        harness::case(ALLOCATOR, crate::GROUP, &w1::WORKLOAD, name)
    }

    fn setup_w2(name: &str) -> Case {
        harness::case(ALLOCATOR, crate::GROUP, &w2::WORKLOAD, name)
    }

    #[library_benchmark(setup = setup_w1, teardown = harness::finish)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::split_batch_b100("split_batch_b100")]
    #[bench::depth_batch_b100("depth_batch_b100")]
    #[bench::validate_batch_b100("validate_batch_b100")]
    #[bench::route_batch_b100("route_batch_b100")]
    #[bench::pipeline_batch_b100("pipeline_batch_b100")]
    fn w1_http(case: Case) -> Ran {
        black_box(harness::run(case))
    }

    #[library_benchmark(setup = setup_w2, teardown = harness::finish)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::frame_lf_batch_b100("frame_lf_batch_b100")]
    #[bench::frame_octet_batch_b100("frame_octet_batch_b100")]
    #[bench::convert_batch_b100("convert_batch_b100")]
    #[bench::route_batch_b100("route_batch_b100")]
    #[bench::pipeline_batch_b100("pipeline_batch_b100")]
    fn w2_syslog(case: Case) -> Ran {
        black_box(harness::run(case))
    }

    library_benchmark_group!(name = instr, benchmarks = [w1_http, w2_syslog]);
}

#[cfg(target_os = "linux")]
use gungraun::main;
#[cfg(target_os = "linux")]
use linux::instr;

#[cfg(target_os = "linux")]
main!(
    config = harness::config(ALLOCATOR, GROUP, &[&w1::WORKLOAD, &w2::WORKLOAD]),
    library_benchmark_groups = instr
);

#[cfg(not(target_os = "linux"))]
fn main() {}
