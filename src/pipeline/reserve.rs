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
use std::task::{Context, Poll};

use parking_lot::Mutex;
use tonic::Status;

use super::{BufferLease, PipelineState};
use crate::error::{Error, Result};
use crate::metrics::Metrics;

/// Most memory one request may take where the memory guard knows no limit, and
/// for a gRPC service served without `ReserveLayer`.
pub const DEFAULT_CAP: usize = 320 * 1024 * 1024;

/// The message on a retryable answer to a request there is no room for.
const NO_ROOM: &str = "server is overloaded, retry later";

/// The memory one request holds, given back when it drops.
#[must_use]
pub struct Reservation(BufferLease);

impl Reservation {
    /// Give back all but `bytes`.
    pub(super) fn keep(&mut self, bytes: usize) {
        if (bytes as u64) < self.0.bytes {
            self.0.resize(bytes);
        }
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
    /// A request under way may not have allocated what it reserved yet, so the
    /// reservations count on top of what the receiver holds without them. The
    /// kernel's figure is a second check, which can only refuse more.
    ///
    /// # Errors
    ///
    /// [`Error::Buffer`], which a sender retries, when there is no room.
    pub fn reserve(&self, bytes: usize) -> Result<Reservation> {
        let bytes = bytes as u64;
        let guard = &self.memory_guard;
        // Two requests must not both be weighed against the same room.
        let mut idle = self.idle_usage.lock();
        let reserved = guard.reserved_bytes();
        let used = guard.current_bytes();
        if reserved == 0 {
            *idle = used;
        } else {
            self.brake()?;
            // Memory freed since the last idle moment.
            *idle = used.min(*idle);
        }
        let held = idle.saturating_add(reserved).max(used);
        if held.saturating_add(bytes) > guard.limit_bytes() {
            return Err(Error::Buffer("request would pass the memory limit".into()));
        }
        guard.add_bytes(bytes);
        Ok(Reservation(BufferLease {
            guard: Arc::clone(&self.memory_guard),
            bytes,
        }))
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
/// `UNAVAILABLE`, which a sender retries, when there is no room.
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
    use std::time::Duration;

    use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::config::{Config, SharedConfig};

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

        let first = state.reserve(500).unwrap();
        for used in [100, 300, 600] {
            usage.set(used);
            let refused = state.reserve(401).err();
            assert!(
                refused.is_some_and(|e| e.is_retryable()),
                "took 401 beside 500 with {used} of 1000 in use"
            );
        }
        usage.set(300);
        let second = state.reserve(400).unwrap();
        usage.set(300);
        assert!(state.reserve(1).is_err(), "took a third with all reserved");
        drop((first, second));
    }

    /// Memory in use leaves an idle receiver no room, for as long as it's in
    /// use, and memory freed while a request is under way makes room for more.
    #[tokio::test]
    async fn an_idle_receiver_has_room_once_memory_is_handed_back() {
        let (usage, source) = Usage::of(700);
        let state = pipeline_reading(source, 1000, 0).await;

        let refused = state.reserve(400).err().unwrap();
        assert!(refused.is_retryable(), "{refused}");
        assert_eq!(state.memory_guard().reserved_bytes(), 0);
        let first = state.reserve(300).unwrap();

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
