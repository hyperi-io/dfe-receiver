# Performance Optimisation Guide

How the published binary is optimised, the dials that change throughput at run time, and how to profile the receiver. The allocator is jemalloc and nothing else.

It also holds the `instr` bench's instruction counts for the ingest paths. Every count table shares this provenance:

- CPU: x86_64. The bench host is a 12th-generation Intel Core mobile CPU with performance and efficiency cores, the run pinned to one logical CPU on each of two performance cores, their SMT siblings idle. DFE's default nodes are arm64 and there is no arm64 bench host, so there are no arm64 counts.
- Host for the current rows: a 13th-generation Intel Core mobile CPU, pinned as above under the bench lease, each the median of three or more runs. They stay provisional and out of the TSV, because no reading shows the host was free of other jobs throughout.
- Build: the `bench` profile, which is the release profile's opt-level 3 and one codegen unit with thin LTO and unwinding panics. The shipped release build adds fat LTO, PGO and BOLT and aborts on panic, so a count here is not the shipped binary's.
- Allocator: jemalloc, through the `jemalloc` feature, as shipped but for its background thread, which the bench turns off.
- Runner: Gungraun and `gungraun-runner` at the version `Cargo.lock` resolves, recorded with each row.
- Backend and event: Gungraun's perf backend in direct mode, counting `instructions:u`. That is every userspace instruction any thread of the process runs between the start and the end of an arm's iterations.

## Running the instruction counts

On the quiet bench mule, in this order:

1. Take the lease, `hyperi-ai coord lease take bench-<mule> --mode exclusive`, and read `hyperi-ai coord lease show`.
2. Check the 1-minute load average is under 0.1.
3. Build unpinned: `cargo bench --bench instr --features jemalloc,bench-internals --no-run`.
4. Pick one logical CPU on each of two physical performance cores (`/sys/devices/cpu_core/cpus`, cores from the `lscpu -e` CORE column) and leave their SMT siblings idle.
5. Warm both together for 45 s, one `taskset -c <cpu> timeout 45 sh -c 'while :; do :; done'` on each.
6. Run pinned to both, with `perf` on `PATH` and the `gungraun-runner` `Cargo.lock` resolves (`hyperi-ci bench install-runner`).
7. Read `hyperi-ai remote who --host <mule>` each minute of the run and `coord lease show` after it, then release the lease.

An agent sends steps 2 to 6 as one `hyperi-ai remote run --quiet -- <cmd>` job. The `bench:` block in `.hyperi-ci.yaml` names the target and its features for the `hyperi-ci bench` verbs. `hyperi-ci bench table --before <rev> --after <rev> --build-only --out <dir>` builds both revisions into one bundle, `--wait-load <dir> --cpus <a>,<b>` waits for a quiet host and warms the CPUs, and `--reuse <dir> --cpus <a>,<b>` reads both sides in three ABBA blocks and writes `table.tsv`. A repo with no baseline adds `--first-baseline` to the build and the read. Without the verbs:

```bash
taskset -c <a>,<b> cargo bench -p dfe-receiver --bench instr --features jemalloc,bench-internals -- --default-tool=perf --nocapture
```

perf's `cpu_core` and `cpu_atom` lines are summed. The harness is `bench-harness`, a dev-dependency on bench-harness-rs at the rev `Cargo.toml` pins. Fixtures come from `BENCH_FIXTURES`, else `corpus` beside the executable, else `benches/instr/fixtures` when cargo started the bench.

Each arm's setup warms one step and checks its records against the fixtures. The arm's digest, the bytes of one step, is committed in its workload's `ARMS` table because the harness reads it before any fixture is open. A unit test holds each digest to the fixtures, so a fixture change fails `cargo nextest run --features jemalloc,bench-internals` with the new value. Teardown checks the count is N x B, the bytes the steps made and the thread set, then appends one `BENCH_ROW` JSON line, record `observed`, to the file `BENCH_ROWS_FILE` names. The row's `cpus` has the pinned CPU, its SMT sibling and their `/proc/stat` ticks across the counted run.

With `BENCH_ROWS_FILE` set, a run not pinned to one CPU stops in setup. With it unset, the checks still run, no row is written and stderr says so. The run writes an `inventory` row an arm to `instr-inventory.jsonl` in Gungraun's home, `target/gungraun` under cargo. Rows the bench host counts under a confirmed lease go in [performance.tsv](performance.tsv), one row an arm a revision.

`bench-internals` exposes two crate-private functions to the bench, the HTTP body split and the syslog text decode. The shipped build never enables it.

## Techniques

Techniques that won on a W bench, carried to the rest of the code. None yet: a row needs a conclusive win against a baseline.

| Technique | What it does | Where it won | Gain | Code it needs |
|---|---|---|---|---|

## Tried and lost

None yet.

| Technique | Where | What it cost |
|---|---|---|

## Workloads

W1 is one HTTP POST body of B = 100 NDJSON records, cycled from 4 Elastic Agent and Filebeat records (`benches/instr/fixtures/w1/events.ndjson`), taken one stage further by each arm. The router runs a rule for each record's dataset, and the HTTP listener is bound to one org.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each record, the drift check no receiver change touches | control | 20,000 | 100 | batch | 25,579 | - | 5e36b7e | 11377643564894113087 | provisional (#1751) | no | none |
| `split_batch_b100` | The NDJSON split, one payload a record | ndjson | 20,000 | 100 | batch | 463,805 | - | 5e36b7e | 11377643564894113087 | provisional (#1751) | no | none |
| `split_events_batch_b100` | The split of the same records in an object of `events` | events | 20,000 | 100 | batch | 997,887 | - | 979b329 | 11377643564894113087 | provisional (#1751) | no | none |
| `depth_batch_b100` | The nesting-depth check | ndjson | 20,000 | 100 | batch | 558,953 | - | 979b329 | 11377643564894113087 | provisional (#1751) | no | none |
| `validate_batch_b100` | Validation as a JSON object | ndjson | 20,000 | 100 | batch | 1,108,171 | - | 979b329 | 11377643564894113087 | provisional (#1751) | no | none |
| `route_batch_b100` | The `_org_id` and original-event strips, the rules, the org clamp and the header fields | ndjson, sent | 20,000 | 100 | batch | 3,040,656 | - | 979b329 | 11377643564894113087 | provisional (#1751) | no | none |
| `route_lines_batch_b100` | The same stages on records printed over several lines, each made one line | events, printed, sent | 20,000 | 100 | batch | 3,932,184 | - | 979b329 | 11377643564894113087 | provisional (#1751) | no | none |
| `pipeline_batch_b100` | The pipeline's own batch handling and dispatch to the discard destination | ndjson, sent, discard | 20,000 | 100 | batch | 3,149,183 | - | 979b329 | 11377643564894113087 | provisional (#1751) | no | none |

The pipeline arm runs the pipeline on a current-thread Tokio runtime, one `block_on` a batch, with `loader.transport: memory`. The receiver maps that to an in-process sink that drops each routed record at dispatch, with no buffer and no scalo transport behind it. That sink has no tap and the pipeline stamps each record with the clock, so the pipeline arms check their count with no digest. The HTTP listener holds its answer, so each batch runs under a timeout on the runtime's timer: the arm is interference-sensitive and every verdict on it stays provisional. Outside every arm: the socket, the HTTP handler's admission check, its request metrics, the gzip decode and the gRPC or Kafka wire framing.

W1 path files: `src/server/http/mod.rs` (the body split), `src/validation/`, `src/routing/`, `src/tenancy.rs`, `src/pipeline/` and `src/metrics/mod.rs`.

W2 is a syslog TCP stream: B = 100 lines off one TCP read, cycled from 8 lines (`benches/instr/fixtures/w2/lines.txt`): each W1 record's device log line as RFC 3164, then the same line under an RFC 5424 header. The frame arms are A/B, LF against octet-counted framing. The convert arm and every arm after it frame on LF.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each line, the drift check no receiver change touches | control | 20,000 | 100 | batch | 17,308 | - | 979b329 | 10103384585704683555 | provisional (#1751) | no | none |
| `frame_lf_batch_b100` | RFC 6587 framing of an LF-delimited stream | lf | 20,000 | 100 | batch | 40,493 | - | 979b329 | 10103384585704683555 | provisional (#1751) | no | none |
| `frame_octet_batch_b100` | RFC 6587 framing of an octet-counted stream | octet | 20,000 | 100 | batch | 38,156 | - | 979b329 | 10103384585704683555 | provisional (#1751) | no | none |
| `convert_batch_b100` | The text decode and the RFC 3164 or RFC 5424 parse to JSON | lf, 3164 and 5424 | 20,000 | 100 | batch | 1,126,057 | - | 979b329 | 10103384585704683555 | provisional (#1751) | no | none |
| `route_batch_b100` | The depth check, validation, the strips, the rules, the org clamp and the header fields | lf, 3164 and 5424, built | 20,000 | 100 | batch | 2,978,153 | - | 979b329 | 10103384585704683555 | provisional (#1751) | no | none |
| `pipeline_batch_b100` | The pipeline's own batch handling and dispatch to the discard destination | lf, 3164 and 5424, built, discard | 20,000 | 100 | batch | 3,079,482 | - | 979b329 | 10103384585704683555 | provisional (#1751) | no | none |

The pipeline arm runs as W1's does and checks its count alone, but syslog answers at enqueue, so no batch waits on the timer and the arm isn't interference-sensitive. Outside every arm: the socket read, the listener's per-frame metrics and the hold loop around the pipeline.

W2 path files: `src/server/syslog/framing.rs`, `src/server/frame_scan.rs`, `src/server/syslog/mod.rs` (the text decode), `src/server/syslog/convert.rs`, `src/server/time_text.rs`, `src/server/raw_capture.rs`, and W1's `src/validation/`, `src/routing/`, `src/tenancy.rs`, `src/pipeline/` and `src/metrics/mod.rs`.

W3 is one HTTP POST body of B = 100 records dfe-fetcher relayed, cycled from 4 (`benches/instr/fixtures/w3/events.ndjson`). Each holds a `_timestamp_received`, a `_source` or an `_org_id` of its own, so the header write replaces it and parks the sender's value. One takes the byte swap and three the splice, which `receiver_header_replaced_total{path}` counts.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each record, the drift check no receiver change touches | control | 20,000 | 100 | batch | 14,888 | - | 979b329 | 3933362418750683004 | provisional (#1751) | no | none |
| `split_batch_b100` | The NDJSON split, one payload a record | ndjson | 20,000 | 100 | batch | 106,307 | - | 979b329 | 3933362418750683004 | provisional (#1751) | no | none |
| `route_batch_b100` | The strips, the rules, the org clamp and the header fields, the sender's values replaced | ndjson, relayed, replaced | 20,000 | 100 | batch | 2,640,436 | - | 979b329 | 3933362418750683004 | provisional (#1751) | no | none |

W3 runs W1's stages on other records, so its path files are W1's, and `src/routing/header.rs` (`Header::write`, `swap` and `rewrite`) is the code it exists for.

W4 is one OTLP logs export of B = 100 records under one resource and scope, cycled from 4 (`benches/instr/fixtures/w4/logs.txtpb`). The export is decoded in setup, and both OTLP listeners run the same conversion on it.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each row, the drift check no receiver change touches | control | 5,000 | 100 | batch | - | - | - | - | none | no | none |
| `convert_batch_b100` | The export's records as `otel_logs` rows | hyperdx | 5,000 | 100 | batch | - | - | - | - | none | no | none |
| `route_batch_b100` | The depth check, validation, the strips, the rules, the org clamp and the header fields | hyperdx, sent | 5,000 | 100 | batch | - | - | - | - | none | no | none |

Outside every arm: the socket, the gzip decode, the memory reservation and the protobuf decode. W4 path files: `src/server/otlp/convert.rs`, scalo's `src/transport/otlp/log_table.rs`, and W1's `src/validation/`, `src/routing/`, `src/tenancy.rs` and `src/metrics/mod.rs`. The rows have no counts yet, as no quiet-host `table` run has read them.

## The build

hyperi-ci builds the binary at an optimisation tier set by the release channel, with no opt-in. The rules are in hyperi-ci's [docs/runtime/pgo-bolt.md](https://github.com/hyperi-io/hyperi-ci/blob/main/docs/runtime/pgo-bolt.md).

| Channel | Allocator | LTO | PGO and BOLT |
|---|---|---|---|
| alpha | jemalloc | thin | no |
| beta | jemalloc | fat | no |
| release | jemalloc | fat | yes, when `scripts/pgo-workload.sh` exists |

`.hyperi-ci.yaml` sets how the PGO driver is built (`build.rust.optimize.pgo.workload_setup_cmd`) and no other optimisation key, and `build.rust.optimize` can override a channel's defaults key by key. hyperi-ci passes `--features jemalloc` itself, so a local `cargo build --release` links the system allocator unless it asks for jemalloc as well.

`Cargo.toml`'s release profile, which every channel starts from:

```toml
[profile.release]
lto = "thin"           # hyperi-ci sets fat on beta and release
codegen-units = 1
strip = true
panic = "abort"
opt-level = 3
```

`jemalloc` is the one allocator feature, wired in `src/main.rs` as the `#[global_allocator]`. Release builds are stripped, so `nm` sees no symbols: `strings <binary> | grep -ci jemalloc` shows the allocator is linked. Its background thread and decay times are built in, and `scripts/check-allocator.sh <binary>` reads them back from the binary itself.

A PGO workload MUST exercise the receiver's data-processing hot paths -- parse, validate, route, produce to the Kafka sink. Port checks, health probes or one-shot sends make PGO worse than not running it, because the compiler then optimises startup paths over production hot paths. `scripts/pgo-workload.sh` is the orchestrator and `src/bin/pgo_driver.rs` the load generator. The workload needs Docker, for its broker, and the driver binary at `target/release/pgo-driver` or `$PGO_DRIVER_PATH`.

To run it locally:

```bash
cargo install cargo-pgo
rustup component add llvm-tools-preview

# The load generator, then an instrumented receiver
cargo build --release --features pgo-driver --bin pgo-driver
cargo pgo build -- --features jemalloc

# Drive it (PGO_WORKLOAD_DURATION_SECS, default 300)
bash scripts/pgo-workload.sh ./target/x86_64-unknown-linux-gnu/release/dfe-receiver

# Build with the profile, then add BOLT (Linux only)
cargo pgo optimize build -- --features jemalloc
cargo pgo bolt optimize --with-pgo -- --features jemalloc
```

## Benchmarks, dials and profiling

The benchmarks:

| Bench | What it times |
|---|---|
| `throughput` | JSON validation, field extraction, routing and the metric calls |
| `routing` | Per-record routing and header stamping, as the pipeline runs them |
| `json_depth` | The nesting-depth guard, alone and inside the per-record path |
| `flow_decode` | NetFlow v5 and sFlow v5 decode and envelope rendering |
| `syslog` | Framing and conversion over eight lines: five RFC 3164 device formats, two RFC 5424 and one CEF over syslog |
| `syslog_allocs` | Heap allocations per syslog message |

```bash
cargo bench --bench throughput -- --save-baseline system-allocator
cargo bench --bench throughput --features jemalloc -- --baseline system-allocator
cargo bench --bench syslog -- --save-baseline before   # on the old code
cargo bench --bench syslog -- --baseline before        # on the new code
cargo bench --bench syslog_allocs
```

Criterion micro-benchmarks do little allocation per iteration, so they say little about an allocator. Compare allocators on a load run instead.

The run-time dials:

- `server.max_concurrent_requests` (default 10,000) caps in-flight requests on each HTTP listener. Lower it if the destinations cannot keep up, or memory grows instead.
- `server.rate_limit` is a per-IP GCRA limit, off by default. It is a hardening dial ([hardening.md](hardening.md)).
- The Kafka producer runs scalo's `throughput` sizing profile: `batch.size` 128 KiB, `linger.ms` 20, zstd level 3, a 64 MiB queue. `kafka.librdkafka_overrides` changes any of it per deployment.
- The memory guard reads `DFE_RECEIVER_MEMORY_PRESSURE_THRESHOLD` (default 0.80) and `DFE_RECEIVER_MEMORY_CGROUP_HEADROOM` (default 0.85, the share of the cgroup limit it counts as available). Past the threshold, HTTP ingest answers 503 with `Retry-After: 5` and gRPC `UNAVAILABLE`.

The `profiling` profile inherits release and keeps debug info:

```bash
cargo build --profile profiling --features jemalloc
perf record -g --call-graph dwarf ./target/profiling/dfe-receiver --config config.yaml
# drive load with scripts/pgo-workload.sh, then
perf report

cargo install flamegraph
cargo flamegraph --profile profiling --features jemalloc --bin dfe-receiver -- --config config.yaml
```

Heap profiling with jeprof needs a build with profiling compiled into jemalloc: tikv-jemalloc-sys's `profiling` feature, which the receiver's `jemalloc` feature does not turn on. Such a build reads its options from `_RJEM_MALLOC_CONF`, the prefixed name, not `MALLOC_CONF`.

A production release is hyperi-ci's to build: a squash merge carrying `Release: true`, or a `from-head` dispatch, runs the pipeline above. A local build at the release tier is `cargo build --release --features jemalloc`, with the PGO and BOLT steps above when wanted.

Further reading:

- [cargo-pgo](https://github.com/Kobzol/cargo-pgo)
- [The Rust Performance Book](https://nnethercote.github.io/perf-book/)
- [LLVM BOLT](https://github.com/llvm/llvm-project/tree/main/bolt)
- [tikv-jemallocator](https://crates.io/crates/tikv-jemallocator)
