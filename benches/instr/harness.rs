// SHORTCUT: until grippo-bench-harness lands, then take it as a git-rev dev-dependency.
// Project:   dfe-receiver
// File:      benches/instr/harness.rs
// Purpose:   What every workload shares: arms, the run loop, teardown's checks and the inventory
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A case's setup reads its fixtures and builds its state outside the counted
//! region, and returns an [`Iteration`] the bench steps N times. [`run`] hands
//! the case back, so neither building nor freeing the setup reaches the count,
//! and [`finish`], the Gungraun teardown, checks the result after counting stops.
//!
//! An arm that keeps its output returns it from [`Iteration::last`], and
//! teardown digests the last step's. An arm whose output is dropped ends in a
//! [`Sink`], which checks every iteration's digest inside the window. Its
//! sink-only arm replays the arm's captured calls into the same sink, from a
//! [`Replay`], so the net row subtracts the sink's cost.
//!
//! [`case`] pins the main thread to the first P-core CPU in the process's mask,
//! and teardown fails a run whose thread left it. The pinned cores' SMT siblings
//! are read from /proc/stat around the window, and busy siblings mark the row
//! inconclusive. An arm under 200 ticks is judged on those readings summed
//! across its reads, so its row has the ticks and leaves `siblings_quiet` null.

#![allow(
    dead_code,
    reason = "the harness API every repo shares, of which this repo's arms use part"
)]

use std::hint::black_box;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

use gungraun::LibraryBenchmarkConfig;
use rustix::thread::{CpuSet, sched_getaffinity, sched_getcpu, sched_setaffinity};
use serde_json::{Map, Value, json};

/// glibc's malloc cache raised to 4,096 entries, as every published A/B ran with it.
pub const TCACHE: &str = "glibc.malloc.tcache_count=4096";

/// The fixture root a run names, passed through Gungraun's cleared environment.
pub const CORPUS_ENV: &str = "BENCH_CORPUS";

/// Rounds of known work teardown runs first, to show teardown sits outside the count.
pub const TEARDOWN_WORK_ENV: &str = "BENCH_TEARDOWN_WORK";

/// The prefix of every row line, inventory and observed alike, so one reader finds them all.
pub const ROW_PREFIX: &str = "BENCH_ROW ";

/// The checkout's fixtures, read only when cargo started this process.
const CHECKOUT_CORPUS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");

/// Written to /dev/null as `case` returns, just before Gungraun enables counting.
const MARK_ENABLE: &[u8] = b"BENCH_MARK enable\n";

/// Written to /dev/null as `finish` starts, just after Gungraun disables counting.
const MARK_DISABLE: &[u8] = b"BENCH_MARK disable\n";

/// The bench kind, tool and build class every row names.
const KIND: &str = "w";
const TOOL: &str = "gungraun";
const BUILD_CLASS: &str = "bench";

/// Sibling busy time past one hundredth of the arm's elapsed time, or this many ticks if more, is interference.
const SIBLING_FLOOR_TICKS: u128 = 2;

/// An arm shorter than this is judged on its siblings' busy time summed across its reads, not one read.
const SHORT_ARM_TICKS: u128 = 200;

/// The strayed-CPU slot before the thread has left its CPU.
const NO_CPU: usize = usize::MAX;

/// The global allocator the bench links, as the repo ships it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Allocator {
    /// glibc malloc, run with [`TCACHE`].
    Glibc,
    /// jemalloc through tikv-jemallocator.
    Jemalloc,
}

impl Allocator {
    /// The name rows and the inventory carry.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Glibc => "glibc",
            Self::Jemalloc => "jemalloc",
        }
    }
}

/// What one counted operation is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    /// One record, B = 1.
    Record,
    /// One batch of B records.
    Batch,
    /// One compile, load or build.
    Prepare,
}

impl Unit {
    /// The name rows and the inventory carry.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Record => "record",
            Self::Batch => "batch",
            Self::Prepare => "prepare",
        }
    }

    /// The operations N iterations of B records make: a row's count divides by it.
    pub const fn divisor(self, n: u64, batch: u64) -> u64 {
        match self {
            Self::Record => n * batch,
            Self::Batch | Self::Prepare => n,
        }
    }
}

/// What one step completed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Done {
    /// Records past the arm's completion boundary.
    pub records: u64,
    /// The bytes those records made there.
    pub bytes: u64,
}

/// What `out` holds, as a step reports it.
pub fn made<T: AsRef<[u8]>>(out: &[T]) -> Done {
    Done {
        records: out.len() as u64,
        bytes: out.iter().map(|record| record.as_ref().len() as u64).sum(),
    }
}

/// How a sink folds each call into its digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Framing {
    /// Each call is a record: its length as a little-endian u64, then its bytes.
    Records,
    /// Each call is a piece of one byte stream: its bytes alone.
    Bytes,
}

/// What one step must make.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expected {
    /// Records with these bytes between them and this digest.
    Output {
        /// Bytes across the step's records.
        bytes: u64,
        /// The step's records in order, each folded as its length then its bytes.
        digest: u64,
    },
    /// The completion count alone, for output that leaves through code with no hook to digest it.
    Count,
}

impl Expected {
    /// What `records` make, read from an independent source such as a hand-checked file.
    pub fn records<T: AsRef<[u8]>>(records: &[T]) -> Self {
        Self::Output {
            bytes: records
                .iter()
                .map(|record| record.as_ref().len() as u64)
                .sum(),
            digest: fingerprint(records),
        }
    }

    /// The digest a step's output must have, where one is checked.
    pub const fn digest(self) -> Option<u64> {
        match self {
            Self::Output { digest, .. } => Some(digest),
            Self::Count => None,
        }
    }
}

/// One arm's work, built by its setup.
pub trait Iteration {
    /// One batch through the arm's work, drained to its completion boundary.
    fn step(&mut self) -> Done;

    /// The records the last step made, for teardown to digest. Empty where the
    /// arm ends in a sink or checks a count alone.
    fn last(&self) -> Vec<Vec<u8>> {
        Vec::new()
    }

    /// The sink the arm ends in, where it ends in one.
    fn sink(&mut self) -> Option<&mut Sink> {
        None
    }
}

/// An arm as its setup builds it.
pub struct Built {
    /// The work the bench steps.
    pub iteration: Box<dyn Iteration>,
    /// A digest of the records setup selected, in order.
    pub fingerprint: u64,
    /// What each step must make.
    pub expected: Expected,
}

/// One arm of a workload.
pub struct Arm {
    /// The bench id: a Rust identifier, stable across revisions.
    pub name: &'static str,
    /// What the count divides by.
    pub unit: Unit,
    /// B: records an iteration, 1 for a record or prepare arm.
    pub batch: u64,
    /// The workload's drift check, which the change under test never touches.
    pub control: bool,
    /// What the arm adds to the one before it.
    pub adds: &'static str,
    /// The path (tier or branch) the arm runs.
    pub path: &'static str,
    /// Where each step's work is drained to.
    pub boundary: &'static str,
    /// The threads besides main its setup makes, by name.
    pub threads: &'static [&'static str],
    /// Whether other load on the host can move the count: a second thread, or a timer, retry or poll path.
    pub interference_sensitive: bool,
    /// The arm of the same workload that feeds this arm's captured output to its sink alone,
    /// written to the inventory's `sink_arm` as a full row id.
    pub sink_only: Option<&'static str>,
    /// Reads the fixtures and builds the arm.
    pub setup: fn(&Arm) -> Built,
}

/// A workload: its arms, every one run for the same N.
pub struct Workload {
    /// The name its bench function and rows carry.
    pub name: &'static str,
    /// Iterations a run counts, sized so the cheapest arm counts at least 1e8 instructions.
    pub n: usize,
    /// Its arms, the control first.
    pub arms: &'static [Arm],
}

/// What an arm's dropped output goes into: its [`Sink`] in the count, a [`Recorder`] at setup.
pub trait Out {
    /// Take one call's bytes.
    fn take(&mut self, bytes: &[u8]);
}

/// Where an arm's dropped output ends. It folds each call into a fixed-size
/// digest and the call schedule, never allocates, and checks the digest at
/// each iteration's end.
pub struct Sink {
    framing: Framing,
    expected: u64,
    digest: u64,
    schedule: u64,
    calls: u64,
    bytes: u64,
    iteration: u64,
    missed: u64,
}

impl Sink {
    /// A sink that has taken nothing.
    pub const fn new(framing: Framing) -> Self {
        Self {
            framing,
            expected: 0,
            digest: FNV_OFFSET,
            schedule: FNV_OFFSET,
            calls: 0,
            bytes: 0,
            iteration: 0,
            missed: 0,
        }
    }

    /// Start an iteration, so its digest and schedule cover it alone.
    #[inline(never)]
    pub fn begin(&mut self) {
        self.digest = FNV_OFFSET;
        self.schedule = FNV_OFFSET;
        self.calls = 0;
        self.bytes = 0;
    }

    /// End an iteration: number it, note it if its digest missed, and report what it took.
    #[inline(never)]
    pub fn end(&mut self) -> Done {
        self.iteration += 1;
        if self.digest != self.expected && self.missed == 0 {
            self.missed = self.iteration;
        }
        Done {
            records: self.calls,
            bytes: self.bytes,
        }
    }

    /// The digest of the calls taken since [`Sink::begin`].
    pub const fn digest(&self) -> u64 {
        self.digest
    }

    /// Each call's length since [`Sink::begin`], folded in order.
    pub const fn schedule(&self) -> u64 {
        self.schedule
    }

    /// The calls taken since [`Sink::begin`].
    pub const fn calls(&self) -> u64 {
        self.calls
    }

    /// The first iteration, counted from 1, whose digest missed.
    pub const fn missed(&self) -> Option<u64> {
        if self.missed == 0 {
            None
        } else {
            Some(self.missed)
        }
    }

    /// Check each iteration against `digest` from now on.
    fn expect(&mut self, digest: u64) {
        self.expected = digest;
    }

    /// Forget the warm-up, so the counted iterations number from 1.
    fn restart(&mut self) {
        self.iteration = 0;
        self.missed = 0;
    }
}

impl Out for Sink {
    #[inline(never)]
    fn take(&mut self, bytes: &[u8]) {
        let length = (bytes.len() as u64).to_le_bytes();
        if self.framing == Framing::Records {
            self.digest = fold(self.digest, &length);
        }
        self.digest = fold(self.digest, bytes);
        self.schedule = fold(self.schedule, &length);
        self.calls += 1;
        self.bytes += bytes.len() as u64;
    }
}

/// An arm's calls into its sink, captured at setup, each with its offset mod 64.
#[derive(Default)]
pub struct Recorder {
    calls: Vec<(usize, Vec<u8>)>,
}

impl Out for Recorder {
    fn take(&mut self, bytes: &[u8]) {
        self.calls
            .push((bytes.as_ptr().addr() % 64, bytes.to_vec()));
    }
}

/// Captured calls laid out in one buffer, each at its own offset mod 64, so a
/// replay feeds the sink the arm's bytes, lengths and alignment with no copy.
pub struct Replay {
    buffer: Vec<u8>,
    spans: Vec<(usize, usize)>,
}

impl Replay {
    /// Lay out the calls `recorder` captured.
    pub fn new(recorder: &Recorder) -> Self {
        let mut spans = Vec::with_capacity(recorder.calls.len());
        let mut end = 0;
        for (offset, bytes) in &recorder.calls {
            let start = end + (offset + 64 - end % 64) % 64;
            spans.push((start, start + bytes.len()));
            end = start + bytes.len();
        }
        let mut buffer = vec![0_u8; end + 64];
        let base = (64 - buffer.as_ptr().addr() % 64) % 64;
        for ((start, stop), (_, bytes)) in spans.iter_mut().zip(&recorder.calls) {
            *start += base;
            *stop += base;
            buffer[*start..*stop].copy_from_slice(bytes);
        }
        Self { buffer, spans }
    }

    /// Each captured call's bytes, in order.
    pub fn calls(&self) -> impl Iterator<Item = &[u8]> {
        self.spans
            .iter()
            .map(|&(start, stop)| &self.buffer[start..stop])
    }
}

/// Where a case runs: the CPU its main thread is pinned to, the second
/// P-core's CPU a worker would take, and both cores' SMT siblings.
#[derive(Clone, Debug)]
struct Placement {
    driver: usize,
    worker: Option<usize>,
    siblings: Vec<usize>,
}

/// One logical CPU, as `lscpu -p` lists it.
struct Cpu {
    id: usize,
    core: usize,
    max_mhz: String,
}

/// An arm ready to count: built, warmed, pinned, and its threads recorded.
pub struct Case {
    group: &'static str,
    workload: &'static Workload,
    arm: &'static Arm,
    allocator: Allocator,
    built: Built,
    threads: Vec<String>,
    placement: Placement,
    schedule: Option<u64>,
    busy: u64,
    started: Instant,
}

/// A case after its N iterations, with what they completed.
pub struct Ran {
    case: Case,
    total: Done,
    strayed: usize,
}

/// The config every workload's `main!` takes, and the static inventory.
///
/// [`TCACHE`] applies under glibc alone. This process resolves
/// [`corpus_root`] and passes it on as [`CORPUS_ENV`], because the runner sits
/// between cargo and the counted process. Gungraun's `--list` runs no harness
/// code, so this, the one harness code the runner's parent process runs,
/// writes one `inventory` row an arm to `<target>-inventory.jsonl` in the run's
/// output directory. `group` is the `library_benchmark_group!` name the
/// workloads run under.
///
/// # Panics
///
/// When an arm's sink-only arm isn't another non-control arm of its workload,
/// there are no fixtures, or the inventory can't be written.
pub fn config(
    allocator: Allocator,
    group: &str,
    workloads: &[&Workload],
) -> LibraryBenchmarkConfig {
    for workload in workloads {
        for arm in workload.arms {
            if let Some(name) = arm.sink_only {
                let found = workload
                    .arms
                    .iter()
                    .any(|other| other.name == name && other.name != arm.name && !other.control);
                assert!(
                    found,
                    "{}/{}: sink-only arm {name} isn't another non-control arm of the workload",
                    workload.name, arm.name
                );
            }
        }
    }
    let mut config = LibraryBenchmarkConfig::default();
    if allocator == Allocator::Glibc {
        config.env("GLIBC_TUNABLES", TCACHE);
    }
    let corpus = corpus_root();
    config.env(CORPUS_ENV, corpus.as_os_str());
    config.pass_through_env(TEARDOWN_WORK_ENV);
    let path = write_inventory(allocator, group, workloads);
    eprintln!(
        "{}: allocator {}, corpus {}, inventory {}",
        env!("CARGO_CRATE_NAME"),
        allocator.name(),
        corpus.display(),
        path.display()
    );
    config
}

/// The row id of arm `name` of `workload`: Gungraun's summary id,
/// `<bench>::<group>::<function>::<bench id>`, the key rows join on.
fn id(group: &str, workload: &Workload, name: &str) -> String {
    format!(
        "{}::{group}::{}::{name}",
        env!("CARGO_CRATE_NAME"),
        workload.name
    )
}

/// The fields every row of `record`'s kind carries for `arm` of `workload`,
/// with no metric: the metric rows are the verb's.
fn row(record: &str, group: &str, workload: &Workload, arm: &Arm) -> Map<String, Value> {
    let n = workload.n as u64;
    let mut row = Map::new();
    row.insert("record".into(), record.into());
    row.insert("id".into(), id(group, workload, arm.name).into());
    row.insert("kind".into(), KIND.into());
    row.insert("tool".into(), TOOL.into());
    row.insert("build_class".into(), BUILD_CLASS.into());
    row.insert("n".into(), n.into());
    row.insert("b".into(), arm.batch.into());
    row.insert("unit".into(), arm.unit.name().into());
    row.insert("path_label".into(), arm.path.into());
    row.insert("metric".into(), Value::Null);
    row.insert("value".into(), Value::Null);
    row.insert("workload".into(), workload.name.into());
    row.insert("arm".into(), arm.name.into());
    row.insert("divisor".into(), arm.unit.divisor(n, arm.batch).into());
    row
}

/// Write the inventory and return where it went.
fn write_inventory(allocator: Allocator, group: &str, workloads: &[&Workload]) -> PathBuf {
    let mut lines = String::new();
    for workload in workloads {
        for arm in workload.arms {
            let mut row = row("inventory", group, workload, arm);
            row.insert("required".into(), true.into());
            row.insert("control".into(), arm.control.into());
            row.insert("threads".into(), json!(arm.threads));
            row.insert(
                "interference_sensitive".into(),
                arm.interference_sensitive.into(),
            );
            row.insert(
                "sink_arm".into(),
                arm.sink_only.map(|name| id(group, workload, name)).into(),
            );
            row.insert("adds".into(), arm.adds.into());
            row.insert("boundary".into(), arm.boundary.into());
            row.insert("allocator".into(), allocator.name().into());
            lines.push_str(ROW_PREFIX);
            lines.push_str(&Value::Object(row).to_string());
            lines.push('\n');
        }
    }
    let dir = gungraun_home()
        .join(env!("CARGO_PKG_NAME"))
        .join(env!("CARGO_CRATE_NAME"));
    let path = dir.join(concat!(env!("CARGO_CRATE_NAME"), "-inventory.jsonl"));
    let written = std::fs::create_dir_all(&dir).and_then(|()| std::fs::write(&path, lines));
    if let Err(e) = written {
        panic!("inventory {}: {e}", path.display());
    }
    path
}

/// Gungraun's output root, found as the runner finds it: `--home`, then
/// `GUNGRAUN_HOME`, then `CARGO_TARGET_DIR`, then the target directory this
/// executable was built in.
fn gungraun_home() -> PathBuf {
    let mut args = std::env::args();
    while let Some(arg) = args.next() {
        if let Some(home) = arg.strip_prefix("--home=") {
            return PathBuf::from(home);
        }
        if arg == "--home"
            && let Some(home) = args.next()
        {
            return PathBuf::from(home);
        }
    }
    if let Some(home) = std::env::var_os("GUNGRAUN_HOME") {
        return PathBuf::from(home);
    }
    if let Some(target) = std::env::var_os("CARGO_TARGET_DIR") {
        return PathBuf::from(target).join("gungraun");
    }
    // The executable sits in <target>/<profile>/deps.
    let exe = std::env::current_exe().unwrap_or_default();
    let target = exe
        .ancestors()
        .nth(3)
        .map(PathBuf::from)
        .unwrap_or_default();
    target.join("gungraun")
}

/// Pin the main thread, build arm `name` of `workload`, which runs under
/// `group`, warm it with one step, and check its threads.
///
/// # Panics
///
/// When `workload` has no arm `name`, the arm declares threads, the run's
/// `GLIBC_TUNABLES` lacks [`TCACHE`] under glibc, the pin fails, an arm ending
/// in a sink has no expected digest, the warm-up's sink digest misses, or
/// setup made threads its arm doesn't declare.
pub fn case(
    allocator: Allocator,
    group: &'static str,
    workload: &'static Workload,
    name: &str,
) -> Case {
    if allocator == Allocator::Glibc {
        let tunables = std::env::var("GLIBC_TUNABLES").unwrap_or_default();
        assert!(
            tunables.contains(TCACHE),
            "GLIBC_TUNABLES lacks {TCACHE}: {tunables:?}"
        );
    }
    let Some(arm) = workload.arms.iter().find(|arm| arm.name == name) else {
        panic!("{} has no arm {name}", workload.name);
    };
    assert!(
        arm.threads.is_empty(),
        "{}/{name} declares threads {:?}: this copy pins the main thread alone",
        workload.name,
        arm.threads
    );
    let placement = place();
    let mut built = (arm.setup)(arm);
    let expected = built.expected.digest();
    if let Some(sink) = built.iteration.sink() {
        let Some(digest) = expected else {
            panic!(
                "{}/{name} ends in a sink, which needs an expected digest",
                workload.name
            );
        };
        sink.expect(digest);
    }
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    black_box(built.iteration.step());
    let mut schedule = None;
    if let Some(sink) = built.iteration.sink() {
        assert!(
            sink.missed().is_none(),
            "{}/{name}: the warm-up's sink digest {:016x} isn't the expected {:016x}",
            workload.name,
            sink.digest(),
            sink.expected
        );
        schedule = Some(sink.schedule());
        sink.restart();
    }
    let threads = threads();
    let mut declared: Vec<String> = arm.threads.iter().map(ToString::to_string).collect();
    declared.sort();
    assert_eq!(
        threads, declared,
        "{}/{name}: setup made threads {threads:?}, the arm declares {declared:?}",
        workload.name
    );
    let busy = busy_ticks(&placement.siblings);
    let started = Instant::now();
    mark(MARK_ENABLE);
    Case {
        group,
        workload,
        arm,
        allocator,
        built,
        threads,
        placement,
        schedule,
        busy,
        started,
    }
}

/// Write `text` to /dev/null, so `strace -e trace=write` shows where the
/// counted window opens and closes. A thread made between the two marks is
/// work the count includes.
fn mark(text: &[u8]) {
    if let Ok(mut null) = std::fs::OpenOptions::new().write(true).open("/dev/null") {
        let _ = null.write_all(text);
    }
}

/// Step `case` N times and hand it back with the total, so nothing is
/// optimised away and its setup data is freed after the count stops. After
/// each step the thread notes its CPU, and the first one that isn't its pin
/// sticks.
pub fn run(mut case: Case) -> Ran {
    let pinned = case.placement.driver;
    let mut strayed = NO_CPU;
    let mut total = Done::default();
    for _ in 0..case.workload.n {
        let done = black_box(case.built.iteration.step());
        total.records = total.records.wrapping_add(done.records);
        total.bytes = total.bytes.wrapping_add(done.bytes);
        let cpu = sched_getcpu();
        if cpu != pinned && strayed == NO_CPU {
            strayed = cpu;
        }
    }
    Ran {
        case,
        total,
        strayed,
    }
}

/// The teardown: check the threads, the count, the bytes, the result digest,
/// the sink's iterations and schedule and the pin, read the siblings, print
/// one `observed` row, and fail the run on any failed check.
///
/// # Panics
///
/// On any failed check, so a different result is never read as a win.
pub fn finish(ran: Ran) {
    mark(MARK_DISABLE);
    let Ran {
        case,
        total,
        strayed,
    } = ran;
    let elapsed = case.started.elapsed();
    let busy = busy_ticks(&case.placement.siblings).saturating_sub(case.busy);
    teardown_work();
    let Case {
        group,
        workload,
        arm,
        allocator,
        mut built,
        threads: before,
        placement,
        schedule: warm_schedule,
        ..
    } = case;
    let n = workload.n as u64;
    let sunk = built
        .iteration
        .sink()
        .map(|sink| (sink.digest(), sink.schedule(), sink.calls(), sink.missed()));
    let got = match (sunk, built.expected) {
        (_, Expected::Count) => None,
        (Some((digest, ..)), Expected::Output { .. }) => Some(digest),
        (None, Expected::Output { .. }) => Some(fingerprint(&built.iteration.last())),
    };
    let after = threads();

    let mut failures = Vec::new();
    if after != before {
        failures.push(format!(
            "threads {after:?} at teardown, {before:?} at setup"
        ));
    }
    let want_records = arm.batch * n;
    if total.records != want_records {
        failures.push(format!(
            "count {} is not N x B = {want_records}",
            total.records
        ));
    }
    if let Expected::Output { bytes, digest } = built.expected {
        if total.bytes != bytes * n {
            failures.push(format!(
                "bytes {} where {} were expected",
                total.bytes,
                bytes * n
            ));
        }
        if got != Some(digest) {
            let from = if sunk.is_some() { "sink" } else { "last step" };
            failures.push(format!(
                "{from} digest {} where {digest:016x} was expected",
                got.map(hex).unwrap_or_default()
            ));
        }
    }
    if let Some((_, schedule, _, missed)) = sunk {
        if let Some(iteration) = missed {
            failures.push(format!(
                "iteration {iteration} of {n}: the sink digest missed"
            ));
        }
        if Some(schedule) != warm_schedule {
            failures.push(format!(
                "call schedule {schedule:016x}, the warm-up's {}",
                warm_schedule.map(hex).unwrap_or_default()
            ));
        }
    }
    if strayed != NO_CPU {
        failures.push(format!(
            "the main thread ran on CPU {strayed}, pinned to {}",
            placement.driver
        ));
    }

    let ticks_per_second = u128::from(rustix::param::clock_ticks_per_second());
    let elapsed_ticks = elapsed.as_nanos() * ticks_per_second / 1_000_000_000;
    let limit = (elapsed_ticks / 100).max(SIBLING_FLOOR_TICKS);
    let quiet = (elapsed_ticks >= SHORT_ARM_TICKS).then_some(u128::from(busy) <= limit);
    if quiet == Some(false) {
        eprintln!(
            "{}/{}: siblings {:?} were busy {busy} ticks, past the {limit}-tick limit, so the row is inconclusive",
            workload.name, arm.name, placement.siblings
        );
    }

    let mut row = row("observed", group, workload, arm);
    row.insert("fingerprint".into(), hex(built.fingerprint).into());
    row.insert("count".into(), total.records.into());
    row.insert("bytes".into(), total.bytes.into());
    row.insert("digest".into(), got.map(hex).into());
    row.insert(
        "expected_digest".into(),
        built.expected.digest().map(hex).into(),
    );
    row.insert("allocator".into(), allocator.name().into());
    row.insert("threads".into(), json!(before));
    row.insert("cpu".into(), placement.driver.into());
    row.insert("worker_cpu".into(), json!(placement.worker));
    row.insert("siblings".into(), json!(placement.siblings));
    row.insert("sibling_busy_ticks".into(), busy.into());
    row.insert(
        "sibling_limit_ticks".into(),
        u64::try_from(limit).unwrap_or(u64::MAX).into(),
    );
    row.insert("elapsed_s".into(), elapsed.as_secs_f64().into());
    row.insert(
        "elapsed_ticks".into(),
        u64::try_from(elapsed_ticks).unwrap_or(u64::MAX).into(),
    );
    row.insert("siblings_quiet".into(), json!(quiet));
    row.insert(
        "strayed_cpu".into(),
        json!((strayed != NO_CPU).then_some(strayed)),
    );
    if let Some((_, schedule, calls, missed)) = sunk {
        row.insert("schedule".into(), hex(schedule).into());
        row.insert("warm_schedule".into(), warm_schedule.map(hex).into());
        row.insert("calls".into(), calls.into());
        row.insert("missed_iteration".into(), json!(missed));
    }
    row.insert("ok".into(), failures.is_empty().into());
    println!("{ROW_PREFIX}{}", Value::Object(row));
    assert!(
        failures.is_empty(),
        "{}/{}: {}",
        workload.name,
        arm.name,
        failures.join("; ")
    );
}

/// `value` as 16 hex digits.
fn hex(value: u64) -> String {
    format!("{value:016x}")
}

/// Teardown's own known work, run when [`TEARDOWN_WORK_ENV`] names a count.
fn teardown_work() {
    let Some(rounds) = std::env::var(TEARDOWN_WORK_ENV)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    else {
        return;
    };
    let mut sum = 0_u64;
    for i in 0..rounds {
        sum = black_box(sum.wrapping_add(i));
    }
    eprintln!("teardown ran {rounds} rounds of known work ({sum})");
}

/// Pin the calling thread to the first P-core CPU in its mask, and name the
/// next P-core's CPU and both cores' SMT siblings.
///
/// # Panics
///
/// When the mask holds no P-core CPU, or the pin doesn't read back.
fn place() -> Placement {
    let mask = match sched_getaffinity(None) {
        Ok(mask) => mask,
        Err(e) => panic!("sched_getaffinity: {e}"),
    };
    let cpus = topology();
    let performance = performance_cpus(&cpus);
    let core_of = |id: usize| cpus.iter().find(|cpu| cpu.id == id).map(|cpu| cpu.core);
    let allowed: Vec<usize> = performance
        .iter()
        .copied()
        .filter(|&id| id < CpuSet::MAX_CPU && mask.is_set(id))
        .collect();
    let Some(&driver) = allowed.first() else {
        panic!("the CPU mask holds none of the P-core CPUs {performance:?}");
    };
    let worker = allowed
        .iter()
        .copied()
        .find(|&id| core_of(id) != core_of(driver));
    let cores: Vec<usize> = [Some(driver), worker]
        .into_iter()
        .flatten()
        .filter_map(core_of)
        .collect();
    let siblings: Vec<usize> = cpus
        .iter()
        .filter(|cpu| cores.contains(&cpu.core) && cpu.id != driver && Some(cpu.id) != worker)
        .map(|cpu| cpu.id)
        .collect();
    let mut pin = CpuSet::new();
    pin.set(driver);
    if let Err(e) = sched_setaffinity(None, &pin) {
        panic!("sched_setaffinity to CPU {driver}: {e}");
    }
    match sched_getaffinity(None) {
        Ok(read) if read == pin => {}
        Ok(_) => panic!("the mask read back after pinning to CPU {driver} differs"),
        Err(e) => panic!("sched_getaffinity after the pin: {e}"),
    }
    Placement {
        driver,
        worker,
        siblings,
    }
}

/// Every logical CPU with its core and top clock, from `lscpu -p=CPU,CORE,MAXMHZ`.
///
/// # Panics
///
/// When lscpu can't run, or lists no CPU.
fn topology() -> Vec<Cpu> {
    let output = match std::process::Command::new("lscpu")
        .arg("-p=CPU,CORE,MAXMHZ")
        .output()
    {
        Ok(output) if output.status.success() => output.stdout,
        Ok(output) => panic!("lscpu -p=CPU,CORE,MAXMHZ exited {}", output.status),
        Err(e) => panic!("lscpu: {e}"),
    };
    let cpus: Vec<Cpu> = String::from_utf8_lossy(&output)
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| {
            let mut fields = line.split(',');
            let id: usize = fields.next()?.parse().ok()?;
            let core: usize = fields.next()?.parse().ok()?;
            let max_mhz = fields.next().unwrap_or_default().to_string();
            Some(Cpu { id, core, max_mhz })
        })
        .collect();
    assert!(!cpus.is_empty(), "lscpu -p=CPU,CORE,MAXMHZ listed no CPU");
    cpus
}

/// The CPUs on performance cores: the kernel's hybrid list where there is
/// one, else every CPU of a host with one core type.
///
/// # Panics
///
/// On a host that lists efficiency cores but no performance cores, or one with
/// no hybrid list whose CPUs report more than one top clock.
fn performance_cpus(cpus: &[Cpu]) -> Vec<usize> {
    if let Ok(list) = std::fs::read_to_string("/sys/devices/cpu_core/cpus") {
        return cpu_list(&list);
    }
    assert!(
        !Path::new("/sys/devices/cpu_atom").exists(),
        "/sys/devices/cpu_atom exists with no /sys/devices/cpu_core/cpus, so the P-cores are unknown"
    );
    let mut clocks: Vec<&str> = cpus
        .iter()
        .map(|cpu| cpu.max_mhz.as_str())
        .filter(|clock| !clock.is_empty())
        .collect();
    clocks.sort_unstable();
    clocks.dedup();
    assert!(
        clocks.len() <= 1,
        "no hybrid CPU list and lscpu shows top clocks {clocks:?}, so the P-cores are unknown"
    );
    cpus.iter().map(|cpu| cpu.id).collect()
}

/// The CPUs a kernel CPU list such as `0-7,16` names.
fn cpu_list(text: &str) -> Vec<usize> {
    let mut cpus = Vec::new();
    for part in text.trim().split(',').filter(|part| !part.is_empty()) {
        let (first, last) = part.split_once('-').unwrap_or((part, part));
        if let (Ok(first), Ok(last)) = (first.parse::<usize>(), last.parse::<usize>()) {
            cpus.extend(first..=last);
        }
    }
    cpus
}

/// The busy ticks /proc/stat shows for `cpus` between them: user, nice,
/// system, irq, softirq and steal.
///
/// # Panics
///
/// When /proc/stat can't be read.
fn busy_ticks(cpus: &[usize]) -> u64 {
    let stat = match std::fs::read_to_string("/proc/stat") {
        Ok(stat) => stat,
        Err(e) => panic!("/proc/stat: {e}"),
    };
    stat.lines()
        .filter_map(|line| {
            let mut fields = line.split_ascii_whitespace();
            let id: usize = fields.next()?.strip_prefix("cpu")?.parse().ok()?;
            if !cpus.contains(&id) {
                return None;
            }
            let values: Vec<u64> = fields.map(|field| field.parse().unwrap_or(0)).collect();
            Some(
                [0, 1, 2, 5, 6, 7]
                    .iter()
                    .map(|&i| values.get(i).copied().unwrap_or(0))
                    .sum::<u64>(),
            )
        })
        .sum()
}

/// The entry `arm` has in the `expected.json` at `relative` under the corpus root.
///
/// # Panics
///
/// When the file or the arm's entry is missing, or the entry is malformed or
/// names another B than the arm.
pub fn expected_entry(relative: &str, arm: &Arm) -> Expected {
    let document: Value = match serde_json::from_slice(&read(relative)) {
        Ok(document) => document,
        Err(e) => panic!("{relative}: {e}"),
    };
    let Some(entry) = document.get(arm.name) else {
        panic!("{relative} has no entry for {}", arm.name);
    };
    let number = |key: &str| entry.get(key).and_then(Value::as_u64);
    let digest = entry
        .get("digest")
        .and_then(Value::as_str)
        .and_then(|hex| u64::from_str_radix(hex, 16).ok());
    let (Some(records), Some(bytes), Some(digest)) = (number("records"), number("bytes"), digest)
    else {
        panic!("{relative}: the entry for {} is malformed", arm.name);
    };
    assert_eq!(
        records, arm.batch,
        "{relative}: {} expects {records} records a step, the arm's B is {}",
        arm.name, arm.batch
    );
    Expected::Output { bytes, digest }
}

/// FNV-1a 64's offset basis, the state of an empty digest.
pub const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// `state` after FNV-1a 64 folds in `bytes`.
#[inline]
pub fn fold(mut state: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        state = (state ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    state
}

/// `state` after `record` folds in as its length (8 bytes, little endian) then its bytes.
#[inline]
pub fn fold_record(state: u64, record: &[u8]) -> u64 {
    fold(fold(state, &(record.len() as u64).to_le_bytes()), record)
}

/// A digest of `records` in order, each as its length then its bytes. It is
/// both the fingerprint of a selection and the digest an arm's output is
/// checked against.
pub fn fingerprint<T: AsRef<[u8]>>(records: &[T]) -> u64 {
    records.iter().fold(FNV_OFFSET, |state, record| {
        fold_record(state, record.as_ref())
    })
}

/// The names of this process's threads besides main, sorted.
fn threads() -> Vec<String> {
    let main = std::process::id().to_string();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return vec!["<no /proc/self/task>".to_string()];
    };
    let mut names: Vec<String> = tasks
        .filter_map(Result::ok)
        .filter(|task| task.file_name().to_string_lossy() != main)
        .map(|task| {
            std::fs::read_to_string(task.path().join("comm"))
                .map(|comm| comm.trim_end().to_string())
                .unwrap_or_default()
        })
        .collect();
    names.sort();
    names
}

/// Where the fixtures live: [`CORPUS_ENV`] when the run sets it, else a
/// bundle's `fixtures` beside the executable or beside its `bin` directory,
/// else the checkout's when cargo started this process. Never the working
/// directory, where a saved executable could read another corpus with no error.
///
/// # Panics
///
/// When none of them applies, so a run never counts without its fixtures.
pub fn corpus_root() -> PathBuf {
    if let Some(root) = std::env::var_os(CORPUS_ENV) {
        return PathBuf::from(root);
    }
    if let Some(bundle) = bundle_corpus() {
        return bundle;
    }
    if started_by_cargo() {
        return PathBuf::from(CHECKOUT_CORPUS);
    }
    panic!(
        "no fixtures: set {CORPUS_ENV}, or run from a bundle with its fixtures beside the executable"
    );
}

/// A bundle's `fixtures` directory, beside the executable or beside its `bin` directory.
fn bundle_corpus() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    let dir = exe.parent()?;
    [dir.join("fixtures"), dir.parent()?.join("fixtures")]
        .into_iter()
        .find(|candidate| candidate.is_dir())
}

/// Whether this process's parent is cargo, as under `cargo bench`.
fn started_by_cargo() -> bool {
    let parent = std::os::unix::process::parent_id();
    std::fs::read_to_string(format!("/proc/{parent}/comm"))
        .is_ok_and(|comm| comm.trim_end() == "cargo")
}

/// The fixture at `relative` under [`corpus_root`].
///
/// # Panics
///
/// When it can't be read.
pub fn read(relative: &str) -> Vec<u8> {
    let path = corpus_root().join(relative);
    match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) => panic!("fixture {}: {e}", path.display()),
    }
}

/// The non-empty lines of `bytes`, each without its LF.
pub fn lines(bytes: &[u8]) -> Vec<Vec<u8>> {
    bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect()
}

/// `count` records taken from `records` in order, cycling.
pub fn cycle(records: &[Vec<u8>], count: u64) -> Vec<Vec<u8>> {
    records
        .iter()
        .cycle()
        .take(usize::try_from(count).unwrap_or(usize::MAX))
        .cloned()
        .collect()
}
