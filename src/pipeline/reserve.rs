// Project:   dfe-receiver
// File:      src/pipeline/reserve.rs
// Purpose:   Reserve a request's estimated memory before it is decoded
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One request's memory, held on the memory guard from its body to its answer.
//!
//! A request holds one [`Reservation`]. It grows as the body arrives, is raised
//! to an estimate before the body is parsed, and shrinks to what the send takes
//! once the records are made. `crate::server::charged` does the first two for
//! every HTTP and gRPC listener.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use parking_lot::Mutex;
use scalo::config::flat_env::flat_env_parsed;
use scalo::logger::log_debounced;
use scalo::memory::{MemoryGuard, MemoryGuardConfig, detect_memory_high, detect_memory_limit};
use tokio::time::Instant;

use super::{BufferLease, PipelineState};
use crate::config::ENV_PREFIX;
use crate::error::{Error, Result};

/// Most memory one request may take where the memory guard knows no limit, and
/// for a request that reached its handler with no pipeline named.
pub const DEFAULT_CAP: usize = 320 * 1024 * 1024;

/// A request that takes no more than this is charged once, with its records.
pub(crate) const SMALL: usize = 64 * 1024;

/// How long freed memory can still show in the kernel's figure: twice the decay
/// `.cargo/config.toml` builds the allocator with.
const SETTLE: Duration = Duration::from_secs(2);

/// How long a message waits for memory to be given back before it can be given
/// up.
const PATIENCE: Duration = Duration::from_secs(30);

/// Kept free under the pod's limit for the receiver's own file pages, which the
/// kernel charges and the guard's figure leaves out.
const FILE_PAGES: u64 = 32 * 1024 * 1024;

/// The most often a request or a message refused for good is logged.
pub(crate) const REFUSAL_LOG_INTERVAL_MS: u64 = 1_000;

static REFUSAL_LOGGED: AtomicU64 = AtomicU64::new(0);

/// What the reservations are weighed against, beside the memory guard's own
/// figures.
pub(super) struct Ledger {
    /// What the receiver holds without its requests, at the last idle moment.
    idle: u64,
    /// The least it has held without them, read first before a listener opens.
    floor: u64,
    /// Reserved by requests that may not have allocated all of it yet.
    converting: u64,
    /// Held by whole messages that wait for room, which nothing reserves.
    waiting: u64,
    /// When a request last gave memory back.
    freed: Instant,
    /// Most a request alone may bring the receiver to, past the guard's limit.
    ceiling: u64,
}

/// Whether a request is taken.
#[derive(Debug, PartialEq, Eq)]
enum Room {
    Yes,
    /// Once other requests end, or freed memory goes back.
    Later,
    /// Once the receiver holds less, with no request to wait for.
    Idle,
    /// An idle receiver couldn't take it either.
    Never,
}

impl Ledger {
    /// `used` is what the receiver holds before any request, and `ceiling` the
    /// most a request alone may bring it to.
    pub(super) fn new(used: u64, ceiling: u64) -> Self {
        Self {
            idle: used,
            floor: used,
            converting: 0,
            waiting: 0,
            freed: Instant::now(),
            ceiling,
        }
    }

    /// Whether a request holding `ask.mine` can hold `ask.bytes` in the guard's
    /// `limit`, zero for none, with `used` the kernel's figure and `reserved`
    /// every request's reservation, its own included.
    ///
    /// The kernel's figure holds memory freed and not yet handed back, and
    /// misses what a converting request has still to allocate. The reservations
    /// are the other way round, so the larger sum decides.
    fn room(&self, used: u64, reserved: u64, ask: Ask, limit: u64) -> Room {
        let more = ask.bytes.saturating_sub(ask.mine);
        let by_reservation = self.idle.saturating_add(reserved);
        let by_usage = used.saturating_add(self.converting);
        if limit == 0 || by_reservation.max(by_usage).saturating_add(more) <= limit {
            Room::Yes
        } else if reserved > ask.mine || self.freed.elapsed() < SETTLE {
            Room::Later
        } else if used.saturating_add(more) <= self.ceiling {
            Room::Yes
        } else if self.floor.saturating_add(ask.bytes) <= self.ceiling {
            Room::Idle
        } else {
            Room::Never
        }
    }
}

/// The most a request alone may bring the receiver to: the pod's own limit less
/// [`FILE_PAGES`], or the memory limit the operator set where that is lower.
pub(super) fn ceiling() -> u64 {
    let set = [
        MemoryGuardConfig::from_env(ENV_PREFIX).limit_bytes,
        // Startup fails on a `memory` section that doesn't parse.
        MemoryGuardConfig::from_cascade().map_or(0, |memory| memory.limit_bytes),
    ];
    let set = set.into_iter().find(|&limit| limit > 0);
    let pod = [Some(detect_memory_limit()), detect_memory_high()];
    lowest(set, pod.into_iter().flatten().filter(|&limit| limit > 0))
}

/// [`PipelineState::request_cap`] before there is a pipeline, from the memory
/// settings scalo's runtime builds its guard from.
///
/// # Errors
///
/// [`Error::Config`] for a `memory` section that doesn't parse.
pub(crate) fn cap_at_load(max_request_memory: usize) -> Result<usize> {
    let mut memory = MemoryGuardConfig::from_cascade().map_err(|e| Error::Config(e.to_string()))?;
    if let Some(limit) = flat_env_parsed(ENV_PREFIX, "MEMORY_LIMIT_BYTES") {
        memory.limit_bytes = limit;
    }
    if let Some(headroom) = flat_env_parsed(ENV_PREFIX, "MEMORY_CGROUP_HEADROOM") {
        memory.cgroup_headroom = headroom;
    }
    let limit = MemoryGuard::new(memory).limit_bytes();
    Ok(cap_under(limit, max_request_memory))
}

/// `max_request_memory` held to three quarters of the memory guard's `limit`.
fn cap_under(limit: u64, max_request_memory: usize) -> usize {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let most = if limit == 0 {
        DEFAULT_CAP
    } else {
        limit / 4 * 3
    };
    match max_request_memory {
        0 => most,
        set => set.min(most),
    }
}

/// [`ceiling`] of the limit `set` and every limit on the `pod`.
fn lowest(set: Option<u64>, pod: impl Iterator<Item = u64>) -> u64 {
    pod.map(|limit| limit.saturating_sub(FILE_PAGES))
        .chain(set)
        .min()
        .unwrap_or(u64::MAX)
}

/// What one request asks for: `bytes` in all, of which it already holds `mine`.
#[derive(Debug, Clone, Copy)]
struct Ask {
    mine: u64,
    bytes: u64,
}

/// The memory one request holds, given back when it drops.
#[must_use]
pub struct Reservation {
    lease: BufferLease,
    ledger: Arc<Mutex<Ledger>>,
    converting: u64,
}

impl Reservation {
    pub(crate) fn is_empty(&self) -> bool {
        self.lease.bytes == 0
    }

    /// The bytes of memory reserved, whether or not they are allocated yet.
    pub(crate) fn bytes(&self) -> usize {
        usize::try_from(self.lease.bytes).unwrap_or(usize::MAX)
    }

    /// Give back all but `bytes`, once the request is converted.
    pub(crate) fn keep(&mut self, bytes: usize) {
        if self.is_empty() {
            return;
        }
        self.converted();
        self.shrink(bytes);
    }

    /// Give back all but `bytes` while the request is read. What it frees of its
    /// own must not count as another's memory to wait for.
    pub(crate) fn shrink(&mut self, bytes: usize) {
        self.ledger.lock().converting -= std::mem::take(&mut self.converting);
        if (bytes as u64) < self.lease.bytes {
            self.lease.resize(bytes);
        }
    }

    /// Move `bytes` of this, or all it holds where that is less, to a
    /// reservation of their own.
    pub(crate) fn split(&mut self, bytes: usize) -> Self {
        let bytes = self.lease.bytes.min(bytes as u64);
        let converting = self.converting.min(bytes);
        self.lease.bytes -= bytes;
        self.converting -= converting;
        Self {
            lease: BufferLease {
                guard: Arc::clone(&self.lease.guard),
                bytes,
            },
            ledger: Arc::clone(&self.ledger),
            converting,
        }
    }

    fn converted(&mut self) {
        let mut ledger = self.ledger.lock();
        ledger.converting -= std::mem::take(&mut self.converting);
        ledger.freed = Instant::now();
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.is_empty() {
            self.converted();
        }
    }
}

/// A whole message with no room to be read. What it holds is counted until it
/// finds room or is given up.
#[must_use]
pub(crate) struct Waiting {
    ledger: Arc<Mutex<Ledger>>,
    guard: Arc<MemoryGuard>,
    bytes: u64,
    since: Instant,
    shown: metrics::Gauge,
}

impl Waiting {
    /// Whether the message has to be given up: it has waited [`PATIENCE`], and
    /// the `asked` bytes it needs couldn't fit beside the messages that wait,
    /// whatever else is freed. One given up is no longer counted, so no more go
    /// than have to.
    pub(crate) fn give_up(&mut self, asked: usize) -> bool {
        let mut ledger = self.ledger.lock();
        let least = ledger
            .floor
            .saturating_add(ledger.waiting)
            .saturating_add(asked as u64);
        // Only a request alone may pass the guard's limit.
        let most = match self.guard.limit_bytes() {
            limit if limit > 0 && self.guard.reserved_bytes() > 0 => limit,
            _ => ledger.ceiling,
        };
        if self.since.elapsed() < PATIENCE || least <= most {
            return false;
        }
        ledger.waiting -= std::mem::take(&mut self.bytes);
        true
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.ledger.lock().waiting -= self.bytes;
        self.shown.decrement(1.0);
    }
}

/// How a request's reservation grows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Growth {
    /// The bytes are in memory already, as a body's are once read.
    Arrived,
    /// The request allocates them next.
    Ahead,
}

impl PipelineState {
    /// Most memory one request may take: `server.max_request_memory`, held to
    /// three quarters of the memory guard's limit.
    #[must_use]
    pub fn request_cap(&self) -> usize {
        cap_under(self.memory_guard.limit_bytes(), self.max_request_memory)
    }

    /// Reserve `bytes` for one request.
    ///
    /// # Errors
    ///
    /// [`Error::Buffer`], which a sender retries, when there is no room yet, and
    /// [`Error::Validation`] when an idle receiver would have none.
    pub fn reserve(&self, bytes: usize) -> Result<Reservation> {
        let mut held = self.reservation();
        self.raise(&mut held, bytes, Growth::Ahead)?;
        Ok(held)
    }

    /// A reservation that holds nothing yet.
    pub fn reservation(&self) -> Reservation {
        Reservation {
            lease: self.buffer_lease(),
            ledger: Arc::clone(&self.ledger),
            converting: 0,
        }
    }

    /// Count a message of `bytes` on `transport` that waits for room to be read.
    pub(crate) fn waiting(&self, bytes: usize, transport: &'static str) -> Waiting {
        let bytes = bytes as u64;
        self.ledger.lock().waiting += bytes;
        let shown = metrics::gauge!("receiver_messages_waiting", "transport" => transport);
        shown.increment(1.0);
        Waiting {
            ledger: Arc::clone(&self.ledger),
            guard: Arc::clone(&self.memory_guard),
            bytes,
            since: Instant::now(),
            shown,
        }
    }

    /// Raise what one request holds to `bytes` in all, or leave it where it
    /// holds that much.
    ///
    /// # Errors
    ///
    /// As [`reserve`](Self::reserve), with `held` as it was.
    pub(crate) fn raise(&self, held: &mut Reservation, bytes: usize, growth: Growth) -> Result<()> {
        let (mine, bytes) = (held.lease.bytes, bytes as u64);
        if bytes <= mine {
            return Ok(());
        }
        let guard = &self.memory_guard;
        // Two requests must not both be weighed against the same room.
        let mut ledger = self.ledger.lock();
        let reserved = guard.reserved_bytes();
        let used = guard.current_bytes();
        if reserved == 0 {
            ledger.idle = used;
            ledger.floor = ledger.floor.min(used);
        } else {
            if reserved > mine {
                self.brake()?;
            }
            // Memory freed since the last idle moment.
            ledger.idle = used.min(ledger.idle);
        }
        let room = ledger.room(used, reserved, Ask { mine, bytes }, guard.limit_bytes());
        if matches!(room, Room::Idle | Room::Never)
            && log_debounced(&REFUSAL_LOGGED, REFUSAL_LOG_INTERVAL_MS)
        {
            tracing::warn!(
                bytes,
                used,
                idle = ledger.floor,
                ceiling = ledger.ceiling,
                retryable = room == Room::Idle,
                "Request refused with nothing else under way: past the pod's memory"
            );
        }
        match room {
            Room::Yes => {}
            Room::Later | Room::Idle => {
                return Err(Error::Buffer("request would pass the memory limit".into()));
            }
            Room::Never => {
                return Err(Error::Validation(format!(
                    "request would take {bytes} bytes of memory, more than the receiver can hold, \
                     send smaller batches"
                )));
            }
        }
        guard.add_bytes(bytes - mine);
        held.lease.bytes = bytes;
        if growth == Growth::Ahead {
            ledger.converting += bytes - mine;
            held.converting += bytes - mine;
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use bytes::Bytes;
    use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::config::SharedConfig;
    use crate::pipeline::Acks;
    use crate::tenancy::{Ingest, Principal};

    /// A pipeline whose guard counts only reservations, against `limit`.
    pub(crate) async fn pipeline(limit: u64, max_request_memory: usize) -> PipelineState {
        pipeline_reading(UsageSource::Reservations, limit, max_request_memory).await
    }

    pub(crate) async fn pipeline_reading(
        source: UsageSource,
        limit: u64,
        max_request_memory: usize,
    ) -> PipelineState {
        let mut config = crate::config::test_config();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".into();
        config.server.max_request_memory = max_request_memory;
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: limit,
                pressure_threshold: 0.8,
                ..Default::default()
            },
            source,
        );
        PipelineState::with_governor(
            SharedConfig::new(config),
            CancellationToken::new(),
            None,
            Some(Arc::new(guard)),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn the_cap_is_the_setting_held_to_the_guards_limit() {
        for (limit, set, want) in [(1000, 0, 750), (1000, 500, 500), (1000, 900, 750)] {
            let got = pipeline(limit, set).await.request_cap();
            assert_eq!(got, want, "limit {limit}, set {set}");
        }
    }

    /// The cap a config is checked against follows the memory variables the
    /// runtime's guard is built from.
    #[test]
    fn the_cap_at_load_reads_the_memory_variables() {
        let cap = |name: &str, value: &str, set| {
            let vars = ["LIMIT_BYTES", "CGROUP_HEADROOM"].map(|var| {
                let held = (var == name).then_some(value);
                (format!("{ENV_PREFIX}_MEMORY_{var}"), held)
            });
            temp_env::with_vars(vars, || cap_at_load(set).unwrap())
        };
        assert_eq!(cap("LIMIT_BYTES", "1000", 0), 750);
        assert_eq!(cap("LIMIT_BYTES", "1000", 500), 500);
        let whole = cap("CGROUP_HEADROOM", "1.0", 0);
        assert!(cap("CGROUP_HEADROOM", "0.1", 0) < whole / 2, "{whole}");
    }

    /// The first request is taken whatever it needs, one beside it only where
    /// it fits, and each gives its bytes back as it drops.
    #[tokio::test]
    async fn a_request_is_refused_only_beside_others() {
        let state = pipeline(1000, 0).await;
        let guard = Arc::clone(state.memory_guard());

        // Past the pressure threshold.
        let alone = state.reserve(900).unwrap();
        assert!(state.reserve(1).is_err(), "taken under pressure");
        drop(alone);

        let mut first = state.reserve(700).unwrap();
        let refused = state.reserve(400).err().unwrap();
        assert!(refused.is_retryable(), "{refused}");
        assert_eq!(
            guard.reserved_bytes(),
            700,
            "a refusal gives its bytes back"
        );

        first.keep(900);
        assert_eq!(guard.reserved_bytes(), 700, "kept no more than it had");
        first.keep(100);
        let second = state.reserve(400).unwrap();
        assert_eq!(guard.reserved_bytes(), 500);
        drop((first, second));
        assert_eq!(guard.reserved_bytes(), 0);
    }

    /// Each part of a split reservation gives its own bytes back, and leaves
    /// nothing counted as converting.
    #[tokio::test]
    async fn a_split_reservation_gives_back_each_part() {
        for (split, left) in [(0, 500), (200, 300), (500, 0), (900, 0)] {
            let state = pipeline(1000, 0).await;
            let guard = Arc::clone(state.memory_guard());
            let mut held = state.reserve(500).unwrap();
            let part = held.split(split);
            assert_eq!((held.bytes(), part.bytes()), (left, 500 - left), "{split}");
            assert_eq!(guard.reserved_bytes(), 500, "{split}");
            drop(part);
            assert_eq!(guard.reserved_bytes(), left as u64, "{split}");
            drop(held);
            assert_eq!(guard.reserved_bytes(), 0, "{split}");
            assert_eq!(state.ledger.lock().converting, 0, "{split}");
        }
    }

    /// Sets what the kernel says a guard's cgroup holds, and waits out the
    /// guard's own cache of the last reading.
    pub(crate) struct Usage(tempfile::TempDir);

    impl Usage {
        pub(crate) fn of(bytes: u64) -> (Self, UsageSource) {
            let dir = tempfile::tempdir().unwrap();
            let source = UsageSource::CgroupV2(dir.path().to_path_buf());
            let usage = Self(dir);
            usage.set(bytes);
            (usage, source)
        }

        pub(crate) fn set(&self, bytes: u64) {
            std::fs::write(self.0.path().join("memory.current"), bytes.to_string()).unwrap();
            std::thread::sleep(Duration::from_millis(60));
        }
    }

    /// What a request reserved counts until its answer, before it allocates
    /// any of it and after the kernel's figure is read again.
    #[tokio::test]
    async fn a_reservation_outlives_the_next_usage_reading() {
        let (usage, source) = Usage::of(100);
        let state = pipeline_reading(source, 1000, 0).await;

        let mut first = state.reserve(500).unwrap();
        for used in [100, 300, 600] {
            usage.set(used);
            let refused = state.reserve(401).err();
            assert!(
                refused.is_some_and(|e| e.is_retryable()),
                "took 401 beside 500 with {used} of 1000 in use"
            );
        }
        usage.set(300);
        first.keep(500);
        let mut second = state.reserve(400).unwrap();
        second.keep(400);
        usage.set(300);
        assert!(state.reserve(1).is_err(), "took a third with all reserved");
        drop((first, second));
    }

    /// What decides between taking a request, a retry and a refusal for good.
    /// Each row: used, reserved, still converting, asked for by a request that
    /// holds nothing, whether freed memory may still go back, and the answer in
    /// a limit of 1000 and a ceiling of 1100, with 100 held idle and never less
    /// than 90.
    #[tokio::test]
    async fn room_counts_freed_memory_and_a_converting_request() {
        for (used, reserved, converting, bytes, freed, room) in [
            // 400 freed, none of the 400 reserved allocated yet.
            (500, 400, 400, 200, true, Room::Later),
            (500, 400, 400, 100, true, Room::Yes),
            // The same once that request is converted.
            (500, 400, 0, 400, true, Room::Yes),
            // One converted and holding its memory, one converting.
            (400, 600, 300, 300, true, Room::Yes),
            (400, 600, 300, 301, true, Room::Later),
            (500, 600, 300, 300, true, Room::Later),
            // Reserved and converted, not yet in the kernel's figure.
            (100, 700, 0, 300, true, Room::Later),
            // Alone and fits.
            (400, 0, 0, 600, true, Room::Yes),
            // Alone past the limit, while freed memory may still go back.
            (400, 0, 0, 700, true, Room::Later),
            // Alone, up to the ceiling and past it.
            (400, 0, 0, 700, false, Room::Yes),
            (400, 0, 0, 701, false, Room::Idle),
            // Alone, the most an idle receiver could take, and one more.
            (400, 0, 0, 1010, false, Room::Idle),
            (400, 0, 0, 1011, false, Room::Never),
            (400, 0, 0, 1011, true, Room::Later),
            // Past the limit beside a connection's buffer.
            (400, 1, 0, 700, false, Room::Later),
            (400, 1, 0, 701, false, Room::Later),
        ] {
            assert_eq!(
                ledger(converting, freed).room(used, reserved, Ask { mine: 0, bytes }, 1000),
                room,
                "{bytes} beside {used} used, {reserved} reserved, {converting} converting"
            );
        }
        let ask = Ask {
            mine: 0,
            bytes: 700,
        };
        let unlimited = Ledger::new(0, u64::MAX);
        assert_eq!(unlimited.room(400, 0, ask, 0), Room::Yes, "no limit");
    }

    /// The operator's own memory limit is the ceiling, and the pod's where that
    /// is lower or none is set.
    #[test]
    fn the_ceiling_is_the_lowest_limit_there_is() {
        const MB: u64 = 1 << 20;
        for (set, pod, want) in [
            (None, vec![], u64::MAX),
            (None, vec![512 * MB], 480 * MB),
            (None, vec![512 * MB, 400 * MB], 368 * MB),
            (Some(256 * MB), vec![512 * MB], 256 * MB),
            (Some(512 * MB), vec![512 * MB], 480 * MB),
            (Some(256 * MB), vec![], 256 * MB),
        ] {
            let row = format!("{set:?} set in a pod of {pod:?}");
            assert_eq!(lowest(set, pod.into_iter()), want, "{row}");
        }
        temp_env::with_var("DFE_RECEIVER_MEMORY_LIMIT_BYTES", Some("1048576"), || {
            assert_eq!(ceiling(), MB);
        });
    }

    fn ledger(converting: u64, freed: bool) -> Ledger {
        let now = Instant::now();
        Ledger {
            idle: 100,
            floor: 90,
            converting,
            waiting: 0,
            freed: if freed { now } else { now - SETTLE },
            ceiling: 1100,
        }
    }

    /// What a request already holds is not counted against it twice, and it's
    /// alone where nothing but its own is reserved. Each row: used, reserved,
    /// what the request holds of that and asks for in all, and the answer.
    #[tokio::test]
    async fn a_request_that_grows_is_weighed_by_what_it_adds() {
        for (used, reserved, mine, bytes, room) in [
            (300, 200, 200, 900, Room::Yes),
            (300, 200, 200, 1000, Room::Yes),
            (300, 200, 200, 1001, Room::Idle),
            (300, 200, 200, 1010, Room::Idle),
            (300, 200, 200, 1011, Room::Never),
            (300, 300, 200, 800, Room::Yes),
            (300, 300, 200, 801, Room::Later),
        ] {
            assert_eq!(
                ledger(0, false).room(used, reserved, Ask { mine, bytes }, 1000),
                room,
                "{mine} of {reserved} raised to {bytes} with {used} used"
            );
        }
    }

    /// A record the memory limit has no room for is refused for good, and can
    /// still be dead-lettered, as its bytes are in hand.
    #[tokio::test]
    async fn a_record_too_large_to_take_can_be_dead_lettered() {
        let state = pipeline(100_000, 0).await;
        {
            let mut ledger = state.ledger.lock();
            (ledger.ceiling, ledger.freed) = (100_000, Instant::now() - SETTLE);
        }
        let acks = Acks::at_enqueue();
        let ingest = Ingest::sent(Principal::Listener("kafka_in"));
        let record = [Bytes::from(format!(r#"{{"a":"{}"}}"#, "x".repeat(60_000)))];
        for (filtered, taken) in [(None, 0), (Some("too large"), 1)] {
            let mut reserved = state.reservation();
            let offer = state.offer_reserved(&mut reserved, &record, &acks, &ingest, filtered);
            let outcome = offer.await;
            assert_eq!(outcome.accepted, taken, "{filtered:?}: {outcome:?}");
            assert_eq!(outcome.first_rejection.is_none(), taken == 1);
        }
    }

    /// A request counts as converting until its reservation shrinks or drops.
    #[tokio::test]
    async fn converting_ends_as_the_reservation_shrinks() {
        let state = pipeline(1000, 0).await;
        let converting = || state.ledger.lock().converting;

        let mut first = state.reserve(300).unwrap();
        let second = state.reserve(200).unwrap();
        assert_eq!(converting(), 500);
        first.keep(400);
        assert_eq!(converting(), 200, "ends even where nothing is given back");
        first.keep(100);
        drop(first);
        assert_eq!(converting(), 200);
        drop(second);
        assert_eq!(converting(), 0);
    }

    /// A request alone that is larger than what's left waits while freed memory
    /// may still be handed back, then is taken up to the ceiling. Past that it's
    /// refused for good only where an idle receiver couldn't take it either.
    #[tokio::test(start_paused = true)]
    async fn a_request_alone_does_not_wait_for_ever() {
        let (usage, source) = Usage::of(200);
        let state = pipeline_reading(source, 1000, 0).await;
        state.ledger.lock().ceiling = 1100;

        drop(state.reserve(100).unwrap());
        usage.set(700);
        let refused = state.reserve(400).err().unwrap();
        assert!(refused.is_retryable(), "memory was freed just now");
        tokio::time::advance(SETTLE).await;
        for (bytes, retryable) in [(401, true), (900, true), (901, false)] {
            let refused = state.reserve(bytes).err().unwrap();
            assert_eq!(refused.is_retryable(), retryable, "{bytes}: {refused}");
        }
        let alone = state.reserve(400).unwrap();
        let refused = state.reserve(400).err().unwrap();
        assert!(refused.is_retryable(), "another is under way");
        drop(alone);
    }

    /// Messages of 100 bytes that wait are given up after a while where they
    /// can't fit beside each other, and no more of them than leaves room for the
    /// rest. Each row: what the receiver holds, what another request reserves,
    /// what each message asks for, and which are given up.
    #[tokio::test(start_paused = true)]
    async fn waiting_messages_that_cannot_fit_are_given_up() {
        let rows: [(u64, usize, usize, &[bool]); 7] = [
            // Memory in use may be freed.
            (900, 0, 910, &[false]),
            (190, 0, 911, &[true]),
            (290, 0, 810, &[false, false]),
            (290, 0, 811, &[true, false]),
            // Beside another request there is less.
            (190, 1, 810, &[false]),
            (190, 1, 811, &[true]),
            (290, 1, 711, &[true, false]),
        ];
        for (used, reserved, asked, want) in rows {
            let row = format!("{asked} asked with {used} used, {reserved} reserved");
            let (_usage, source) = Usage::of(used);
            let state = pipeline_reading(source, 1000, 0).await;
            {
                let mut ledger = state.ledger.lock();
                (ledger.floor, ledger.ceiling) = (90, 1100);
            }
            let mut other = state.buffer_lease();
            assert!(other.resize(reserved));

            let mut waiting: Vec<_> = want.iter().map(|_| state.waiting(100, "gelf")).collect();
            let mut give_up =
                || -> Vec<bool> { waiting.iter_mut().map(|one| one.give_up(asked)).collect() };
            assert_eq!(give_up(), vec![false; want.len()], "{row}: at once");
            tokio::time::advance(PATIENCE).await;
            assert_eq!(give_up(), want, "{row}");
            drop(waiting);
            assert_eq!(state.ledger.lock().waiting, 0);
        }
    }

    /// Bodies still arriving are in the kernel's figure with nothing reserved
    /// for them, and go as they finish. The first request beside them is told to
    /// retry, and only one an empty receiver couldn't hold is refused for good.
    #[tokio::test(start_paused = true)]
    async fn memory_nobody_reserved_never_refuses_for_good() {
        let (usage, source) = Usage::of(100);
        let state = pipeline_reading(source, 1000, 0).await;
        state.ledger.lock().ceiling = 1100;
        tokio::time::advance(SETTLE).await;

        usage.set(900);
        for (bytes, retryable) in [(400, true), (1000, true), (1001, false)] {
            let refused = state.reserve(bytes).err().unwrap();
            assert_eq!(refused.is_retryable(), retryable, "{bytes}: {refused}");
        }
        usage.set(100);
        drop(state.reserve(400).unwrap());
    }

    /// Bytes a request has read are not counted as still to allocate, and what
    /// it asks for ahead of allocating them is.
    #[tokio::test]
    async fn only_memory_asked_for_ahead_counts_as_converting() {
        let state = pipeline(1000, 0).await;
        let mut held = state.reservation();
        assert!(held.is_empty());
        state.raise(&mut held, 300, Growth::Arrived).unwrap();
        assert_eq!(state.ledger.lock().converting, 0);
        state.raise(&mut held, 500, Growth::Ahead).unwrap();
        state.raise(&mut held, 400, Growth::Ahead).unwrap();
        assert_eq!(state.ledger.lock().converting, 200);
        assert_eq!(state.memory_guard().reserved_bytes(), 500);
        drop(held);
        assert_eq!(state.ledger.lock().converting, 0);
        assert_eq!(state.memory_guard().reserved_bytes(), 0);
    }

    /// A record that notes what is reserved as it's freed.
    struct Record(Arc<MemoryGuard>, Arc<AtomicU64>);

    impl AsRef<[u8]> for Record {
        fn as_ref(&self) -> &[u8] {
            br#"{"a":1}"#
        }
    }

    impl Drop for Record {
        fn drop(&mut self) {
            self.1.store(self.0.reserved_bytes(), Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn the_records_are_freed_before_their_reservation() {
        let state = pipeline(1000, 0).await;
        let guard = Arc::clone(state.memory_guard());
        let at_drop = Arc::new(AtomicU64::new(0));
        let record = Bytes::from_owner(Record(Arc::clone(&guard), Arc::clone(&at_drop)));
        let reserved = state.reserve(500).unwrap();

        let acks = Acks::at_enqueue();
        let ingest = Ingest::sent(Principal::Listener("http"));
        let outcome = state
            .process_reserved(reserved, vec![record], &acks, None, &ingest)
            .await;
        assert_eq!(outcome.accepted, 1, "{outcome:?}");
        assert!(
            at_drop.load(Ordering::Relaxed) > 0,
            "freed with nothing reserved"
        );
        assert_eq!(guard.reserved_bytes(), 0);
    }

    /// A batch no idle receiver could hold is refused for good, and is one to
    /// send again where the protocol can only acknowledge it.
    #[tokio::test(start_paused = true)]
    async fn a_batch_too_big_to_read_can_be_sent_again() {
        let state = pipeline(1000, 0).await;
        state.ledger.lock().ceiling = 1100;
        tokio::time::advance(SETTLE).await;
        let ingest = Ingest::sent(Principal::Listener("lumberjack"));
        let payloads = vec![Bytes::from(vec![b' '; SMALL]); 2];
        let outcome = state
            .process_reserved(
                state.reservation(),
                payloads,
                &Acks::at_enqueue(),
                None,
                &ingest,
            )
            .await;
        assert_eq!(outcome.rejected, 2, "{outcome:?}");
        let outcome = outcome.resend_unread();
        assert_eq!(outcome.settled(), 0, "{outcome:?}");
        assert!(outcome.unavailable.is_some(), "{outcome:?}");
    }

    /// Memory in use leaves an idle receiver no room until it's handed back,
    /// and memory freed while a request is under way makes room for more.
    #[tokio::test]
    async fn an_idle_receiver_has_room_once_memory_is_handed_back() {
        let (usage, source) = Usage::of(700);
        let state = pipeline_reading(source, 1000, 0).await;

        let refused = state.reserve(400).err().unwrap();
        assert!(refused.is_retryable(), "{refused}");
        assert_eq!(state.memory_guard().reserved_bytes(), 0);
        let mut first = state.reserve(300).unwrap();
        first.keep(300);

        usage.set(100);
        let second = state.reserve(500).unwrap();
        drop((first, second));
    }
}
