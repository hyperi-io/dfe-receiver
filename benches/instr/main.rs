// Project:   dfe-receiver
// File:      benches/instr/main.rs
// Purpose:   Instruction counts for the receiver's ingest paths, one workload a listener
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! W1 is an HTTP NDJSON body, W2 a syslog TCP stream, W3 a body of relayed records that clash with
//! the receiver's header fields and W4 an OTLP logs export. Each is taken through the receiver one
//! stage further an arm. Gungraun counts each arm's N
//! iterations in perf direct mode, and bench-harness keeps setup and
//! teardown outside the count:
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
mod sinks;
#[cfg(target_os = "linux")]
mod w1;
#[cfg(target_os = "linux")]
mod w2;
#[cfg(target_os = "linux")]
mod w3;
#[cfg(target_os = "linux")]
mod w4;

#[cfg(target_os = "linux")]
mod linux {
    use std::hint::black_box;
    use std::path::Path;

    use bench_harness::{Allocator, Case, Done, case, gungraun, run, teardown};
    use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group};

    use crate::{w1, w2, w3, w4};

    /// The allocator this bench links, as the release build links it.
    const ALLOCATOR: Allocator = if cfg!(feature = "jemalloc") {
        Allocator::Named("jemalloc")
    } else {
        Allocator::glibc()
    };

    /// The bench target and its group as Gungraun prints them, the front of every bench key.
    const MODULE: &str = "instr::instr";

    /// The fixtures a `cargo bench` in this checkout reads.
    const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");

    /// The harness's config, with each workload's label, bench function and arms.
    pub fn config() -> LibraryBenchmarkConfig {
        let workloads = [
            ("W1", "w1_http", w1::arms()),
            ("W2", "w2_syslog", w2::arms()),
            ("W3", "w3_relayed", w3::arms()),
            ("W4", "w4_otlp_logs", w4::arms()),
        ];
        let mut config = bench_harness::config(ALLOCATOR, MODULE, &workloads, Path::new(CHECKOUT));
        // The harness fails a run with a thread no arm started, such as jemalloc's own.
        config.env("_RJEM_MALLOC_CONF", "background_thread:false");
        config
    }

    fn setup_w1(name: &str) -> Case {
        case("W1", &w1::arms(), name)
    }

    fn setup_w2(name: &str) -> Case {
        case("W2", &w2::arms(), name)
    }

    fn setup_w3(name: &str) -> Case {
        case("W3", &w3::arms(), name)
    }

    fn setup_w4(name: &str) -> Case {
        case("W4", &w4::arms(), name)
    }

    #[library_benchmark(setup = setup_w1, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::split_batch_b100("split_batch_b100")]
    #[bench::split_events_batch_b100("split_events_batch_b100")]
    #[bench::depth_batch_b100("depth_batch_b100")]
    #[bench::validate_batch_b100("validate_batch_b100")]
    #[bench::route_batch_b100("route_batch_b100")]
    #[bench::route_lines_batch_b100("route_lines_batch_b100")]
    #[bench::pipeline_batch_b100("pipeline_batch_b100")]
    fn w1_http(arm: Case) -> Done {
        black_box(run(arm))
    }

    #[library_benchmark(setup = setup_w2, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::frame_lf_batch_b100("frame_lf_batch_b100")]
    #[bench::frame_octet_batch_b100("frame_octet_batch_b100")]
    #[bench::convert_batch_b100("convert_batch_b100")]
    #[bench::route_batch_b100("route_batch_b100")]
    #[bench::pipeline_batch_b100("pipeline_batch_b100")]
    fn w2_syslog(arm: Case) -> Done {
        black_box(run(arm))
    }

    #[library_benchmark(setup = setup_w3, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::split_batch_b100("split_batch_b100")]
    #[bench::route_batch_b100("route_batch_b100")]
    fn w3_relayed(arm: Case) -> Done {
        black_box(run(arm))
    }

    #[library_benchmark(setup = setup_w4, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::convert_batch_b100("convert_batch_b100")]
    #[bench::route_batch_b100("route_batch_b100")]
    fn w4_otlp_logs(arm: Case) -> Done {
        black_box(run(arm))
    }

    library_benchmark_group!(
        name = instr,
        benchmarks = [w1_http, w2_syslog, w3_relayed, w4_otlp_logs]
    );
}

#[cfg(target_os = "linux")]
use bench_harness::gungraun::main;
#[cfg(target_os = "linux")]
use linux::instr;

#[cfg(target_os = "linux")]
main!(config = linux::config(), library_benchmark_groups = instr);

#[cfg(not(target_os = "linux"))]
fn main() {}
