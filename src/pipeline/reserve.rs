// Project:   dfe-receiver
// File:      src/pipeline/reserve.rs
// Purpose:   Reserve a request's estimated memory before it is decoded
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A protobuf request's memory, reserved from the memory guard before the
//! request is decoded and held until its answer.
//!
//! An HTTP handler reserves for itself. On gRPC tonic decodes a message before
//! any handler runs, through a codec it builds with no argument, so
//! `ReserveLayer` names the pipeline to that request's own task and the codec
//! reserves through it.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::task::{Context, Poll};
use std::time::Duration;

use parking_lot::Mutex;
use scalo::logger::log_debounced;
use scalo::memory::detect_memory_limit;
use tokio::time::Instant;
use tonic::Status;

use super::{BufferLease, PipelineState};
use crate::error::{Error, Result};
use crate::metrics::Metrics;

/// Most memory one request may take where the memory guard knows no limit, and
/// for a gRPC service served without `ReserveLayer`.
pub const DEFAULT_CAP: usize = 320 * 1024 * 1024;

/// The message on a retryable answer to a request there is no room for.
const NO_ROOM: &str = "server is overloaded, retry later";

/// How long freed memory can still show in the kernel's figure: twice the decay
/// `.cargo/config.toml` builds the allocator with.
const SETTLE: Duration = Duration::from_secs(2);

/// Kept free under the pod's limit for the receiver's own file pages, which the
/// kernel charges and the guard's figure leaves out.
const FILE_PAGES: u64 = 32 * 1024 * 1024;

/// The most often a request refused for good is logged.
const REFUSAL_LOG_INTERVAL_MS: u64 = 1_000;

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
    /// When a request last gave memory back.
    freed: Instant,
    /// Most a request alone may bring the receiver to, past the guard's limit.
    ceiling: u64,
}

/// Whether a request is taken.
#[derive(Debug, PartialEq, Eq)]
enum Room {
    Yes,
    /// Once other requests end, or the receiver holds less.
    Later,
    /// An idle receiver couldn't take it either.
    Never,
}

impl Ledger {
    /// `used` is what the receiver holds before any request.
    pub(super) fn new(used: u64) -> Self {
        Self {
            idle: used,
            floor: used,
            converting: 0,
            freed: Instant::now(),
            ceiling: match detect_memory_limit() {
                0 => u64::MAX,
                limit => limit.saturating_sub(FILE_PAGES),
            },
        }
    }

    /// Whether `bytes` more fit in the guard's `limit`, zero for none, with
    /// `used` the kernel's figure.
    ///
    /// That figure holds memory freed and not yet handed back, and misses what
    /// a converting request has still to allocate. The reservations are the
    /// other way round, so the larger sum decides.
    fn room(&self, used: u64, reserved: u64, bytes: u64, limit: u64) -> Room {
        let by_reservation = self.idle.saturating_add(reserved);
        let by_usage = used.saturating_add(self.converting);
        if limit == 0 || by_reservation.max(by_usage).saturating_add(bytes) <= limit {
            Room::Yes
        } else if reserved > 0 || self.freed.elapsed() < SETTLE {
            Room::Later
        } else if used.saturating_add(bytes) <= self.ceiling {
            Room::Yes
        } else if self.floor.saturating_add(bytes) <= self.ceiling {
            Room::Later
        } else {
            Room::Never
        }
    }
}

/// The memory one request holds, given back when it drops.
#[must_use]
pub struct Reservation {
    lease: BufferLease,
    ledger: Arc<Mutex<Ledger>>,
    converting: u64,
}

impl Reservation {
    /// Give back all but `bytes`, once the request is converted.
    pub(super) fn keep(&mut self, bytes: usize) {
        self.converted();
        if (bytes as u64) < self.lease.bytes {
            self.lease.resize(bytes);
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
        self.converted();
    }
}

impl PipelineState {
    /// Most memory one request may take: `server.max_request_memory`, held to
    /// three quarters of the memory guard's limit.
    #[must_use]
    pub fn request_cap(&self) -> usize {
        let limit = usize::try_from(self.memory_guard.limit_bytes()).unwrap_or(usize::MAX);
        let most = if limit == 0 {
            DEFAULT_CAP
        } else {
            limit / 4 * 3
        };
        match self.max_request_memory {
            0 => most,
            set => set.min(most),
        }
    }

    /// Reserve `bytes` for one request.
    ///
    /// # Errors
    ///
    /// [`Error::Buffer`], which a sender retries, when there is no room yet, and
    /// [`Error::Validation`] when an idle receiver would have none.
    pub fn reserve(&self, bytes: usize) -> Result<Reservation> {
        let bytes = bytes as u64;
        let guard = &self.memory_guard;
        // Two requests must not both be weighed against the same room.
        let mut ledger = self.ledger.lock();
        let reserved = guard.reserved_bytes();
        let used = guard.current_bytes();
        if reserved == 0 {
            ledger.idle = used;
            ledger.floor = ledger.floor.min(used);
        } else {
            self.brake()?;
            // Memory freed since the last idle moment.
            ledger.idle = used.min(ledger.idle);
        }
        match ledger.room(used, reserved, bytes, guard.limit_bytes()) {
            Room::Yes => {}
            Room::Later => {
                return Err(Error::Buffer("request would pass the memory limit".into()));
            }
            Room::Never => {
                let (idle, ceiling) = (ledger.floor, ledger.ceiling);
                if log_debounced(&REFUSAL_LOGGED, REFUSAL_LOG_INTERVAL_MS) {
                    tracing::warn!(
                        bytes,
                        idle,
                        ceiling,
                        "Request refused: past the pod's memory"
                    );
                }
                return Err(Error::Validation(format!(
                    "request would take {bytes} bytes of memory, more than the receiver can hold, \
                     send smaller batches"
                )));
            }
        }
        guard.add_bytes(bytes);
        ledger.converting += bytes;
        Ok(Reservation {
            lease: BufferLease {
                guard: Arc::clone(&self.memory_guard),
                bytes,
            },
            ledger: Arc::clone(&self.ledger),
            converting: bytes,
        })
    }
}

/// The pipeline one gRPC request reserves from, and what it holds.
#[derive(Clone)]
pub(crate) struct Here {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    transport: &'static str,
    held: Arc<Mutex<Option<Reservation>>>,
}

tokio::task_local! {
    static HERE: Here;
}

/// The most memory a request on this task may take: [`DEFAULT_CAP`] where no
/// [`ReserveLayer`] named a pipeline.
pub(crate) fn cap_here() -> usize {
    HERE.try_with(|here| here.pipeline.request_cap())
        .unwrap_or(DEFAULT_CAP)
}

/// Reserve `bytes` for the request on this task.
///
/// # Errors
///
/// `UNAVAILABLE`, which a sender retries, when there is no room yet, and
/// `INVALID_ARGUMENT` when there never will be.
pub(crate) fn hold_here(bytes: usize) -> std::result::Result<(), Status> {
    HERE.try_with(|here| match here.pipeline.reserve(bytes) {
        Ok(reservation) => {
            *here.held.lock() = Some(reservation);
            Ok(())
        }
        Err(e) => {
            tracing::debug!(transport = here.transport, error = %e, "gRPC request refused");
            here.metrics.inc_requests_total(here.transport);
            here.metrics.inc_requests_error(here.transport);
            if !e.is_retryable() {
                return Err(Status::invalid_argument(e.to_string()));
            }
            here.metrics.record_backpressure();
            Err(Status::unavailable(NO_ROOM))
        }
    })
    .unwrap_or(Ok(()))
}

/// Take what the request on this task holds, to hand to the pipeline.
pub(crate) fn take_here() -> Option<Reservation> {
    HERE.try_with(|here| here.held.lock().take()).ok().flatten()
}

/// A tonic server layer that reserves each request's memory from `pipeline`.
#[derive(Clone)]
pub(crate) struct ReserveLayer {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    transport: &'static str,
}

impl ReserveLayer {
    pub(crate) fn new(
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        transport: &'static str,
    ) -> Self {
        Self {
            pipeline,
            metrics,
            transport,
        }
    }
}

impl<S> tower::Layer<S> for ReserveLayer {
    type Service = Reserving<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Reserving {
            inner,
            layer: self.clone(),
        }
    }
}

/// The service [`ReserveLayer`] makes.
#[derive(Clone)]
pub(crate) struct Reserving<S> {
    inner: S,
    layer: ReserveLayer,
}

impl<S, R> tower::Service<R> for Reserving<S>
where
    S: tower::Service<R>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = tokio::task::futures::TaskLocalFuture<Here, S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: R) -> Self::Future {
        let here = Here {
            pipeline: Arc::clone(&self.layer.pipeline),
            metrics: Arc::clone(&self.layer.metrics),
            transport: self.layer.transport,
            held: Arc::default(),
        };
        HERE.scope(here, self.inner.call(request))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use bytes::Bytes;
    use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::config::{Config, SharedConfig};
    use crate::pipeline::Acks;
    use crate::tenancy::{Ingest, Principal};

    /// A pipeline whose guard counts only reservations, against `limit`.
    async fn pipeline(limit: u64, max_request_memory: usize) -> PipelineState {
        pipeline_reading(UsageSource::Reservations, limit, max_request_memory).await
    }

    async fn pipeline_reading(
        source: UsageSource,
        limit: u64,
        max_request_memory: usize,
    ) -> PipelineState {
        let mut config = Config::default();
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

    /// Sets what the kernel says a guard's cgroup holds, and waits out the
    /// guard's own cache of the last reading.
    struct Usage(tempfile::TempDir);

    impl Usage {
        fn of(bytes: u64) -> (Self, UsageSource) {
            let dir = tempfile::tempdir().unwrap();
            let source = UsageSource::CgroupV2(dir.path().to_path_buf());
            let usage = Self(dir);
            usage.set(bytes);
            (usage, source)
        }

        fn set(&self, bytes: u64) {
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
    /// Each row: used, reserved, still converting and asked for, whether memory
    /// was freed just now, and the answer in a limit of 1000 and a ceiling of
    /// 1100, with 100 held idle and never less than 90.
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
            (400, 0, 0, 701, false, Room::Later),
            // Alone, the most an idle receiver could take, and one more.
            (400, 0, 0, 1010, false, Room::Later),
            (400, 0, 0, 1011, false, Room::Never),
            (400, 0, 0, 1011, true, Room::Later),
            // Past the limit beside a connection's buffer.
            (400, 1, 0, 700, false, Room::Later),
            (400, 1, 0, 701, false, Room::Later),
        ] {
            let now = Instant::now();
            let ledger = Ledger {
                idle: 100,
                floor: 90,
                converting,
                freed: if freed { now } else { now - SETTLE },
                ceiling: 1100,
            };
            assert_eq!(
                ledger.room(used, reserved, bytes, 1000),
                room,
                "{bytes} beside {used} used, {reserved} reserved, {converting} converting"
            );
        }
        assert_eq!(Ledger::new(0).room(400, 0, 700, 0), Room::Yes, "no limit");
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

    /// A gRPC call the sender gives up on gives back what it reserved.
    #[tokio::test]
    async fn a_cancelled_grpc_call_gives_its_reservation_back() {
        let state = Arc::new(pipeline(1000, 0).await);
        let layer = ReserveLayer::new(Arc::clone(&state), Arc::new(Metrics::default()), "otlp");
        let service = tower::service_fn(|bytes: usize| async move {
            hold_here(bytes)?;
            std::future::pending::<std::result::Result<(), Status>>().await
        });
        let mut call = Box::pin(tower::Service::call(
            &mut tower::Layer::layer(&layer, service),
            500,
        ));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(call.as_mut().poll(&mut cx).is_pending());
        assert_eq!(state.memory_guard().reserved_bytes(), 500);

        drop(call);
        assert_eq!(state.memory_guard().reserved_bytes(), 0);
        assert_eq!(state.ledger.lock().converting, 0);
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
            .process_reserved(vec![record], &acks, None, &ingest, Some(reserved))
            .await;
        assert_eq!(outcome.accepted, 1, "{outcome:?}");
        assert!(
            at_drop.load(Ordering::Relaxed) > 0,
            "freed with nothing reserved"
        );
        assert_eq!(guard.reserved_bytes(), 0);
    }

    /// A gRPC sender is told to retry only where a retry can be taken.
    #[tokio::test(start_paused = true)]
    async fn a_grpc_refusal_says_whether_to_retry() {
        let (usage, source) = Usage::of(200);
        let state = Arc::new(pipeline_reading(source, 1000, 0).await);
        state.ledger.lock().ceiling = 1100;
        drop(state.reserve(100).unwrap());
        usage.set(700);
        let here = Here {
            pipeline: Arc::clone(&state),
            metrics: Arc::new(Metrics::default()),
            transport: "otlp",
            held: Arc::default(),
        };

        let answers = HERE
            .scope(here, async {
                let early = hold_here(400);
                tokio::time::advance(SETTLE).await;
                [early, hold_here(401), hold_here(901), hold_here(400)]
                    .map(|answer| answer.err().map(|e| e.code()))
            })
            .await;
        let (retry, never) = (tonic::Code::Unavailable, tonic::Code::InvalidArgument);
        assert_eq!(answers, [Some(retry), Some(retry), Some(never), None]);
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

    /// A gRPC service served without the layer still has a cap.
    #[tokio::test]
    async fn without_the_layer_a_request_has_the_default_cap() {
        assert_eq!(cap_here(), DEFAULT_CAP);
        assert!(hold_here(1).is_ok());
        assert!(take_here().is_none());
    }
}
