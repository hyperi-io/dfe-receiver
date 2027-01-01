// Project:   dfe-receiver
// File:      src/server/hold.rs
// Purpose:   Hold records on a stream that carries no acknowledgement
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Holding records on a stream that cannot tell its sender to retry.
//!
//! Syslog over TCP (RFC 6587 defines framing and nothing else), GELF over TCP,
//! and Fluent Forward without the `chunk` option carry no acknowledgement, so
//! TCP flow control is the only signal the sender reads. A listener that cannot
//! hand a record to the pipeline keeps it and stops reading the socket: the
//! kernel buffers fill, the sender's writes block, and the record is offered
//! again until the pipeline takes it. A listener that holds its answers reads
//! on only once every destination confirmed the records.

use std::time::Duration;

use bytes::Bytes;
use scalo::backoff::Backoff;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::error::Result;
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::{Acks, PipelineState, Reservation};
use crate::tenancy::Ingest;

/// How a hold ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Held {
    /// Every record was settled, and this many were refused for good.
    Settled { rejected: usize },
    /// Shutdown came first, with `dropped` refused or not yet taken, all of them
    /// dropped, and `left` of those not yet taken.
    Shutdown { dropped: usize, left: usize },
}

/// The longest wait between offers once shutdown has begun.
const DRAIN_PAUSE: Duration = Duration::from_millis(500);

/// When a hold gives up at shutdown.
#[derive(Clone, Copy)]
pub(crate) enum Stop<'a> {
    /// Between offers, once the one under way ends by itself.
    BetweenOffers(&'a CancellationToken),
    /// At once when `overdue` is cancelled, waiting [`DRAIN_PAUSE`] at most
    /// between offers from `shutdown` on. A record the cut offer had handed on
    /// counts as dropped and may still arrive.
    AtOnce {
        shutdown: &'a CancellationToken,
        overdue: &'a CancellationToken,
    },
}

impl Stop<'_> {
    /// The offer's outcome, `None` where it was cut.
    async fn offer<T>(self, offer: impl Future<Output = T>) -> Option<T> {
        match self {
            Self::BetweenOffers(_) => Some(offer.await),
            Self::AtOnce { overdue, .. } => overdue.run_until_cancelled(offer).await,
        }
    }

    /// Wait before the next offer, `None` where the hold gives up first.
    async fn pause(self, wait: Duration) -> Option<()> {
        let wait = tokio::time::sleep(wait);
        match self {
            Self::BetweenOffers(shutdown) => shutdown.run_until_cancelled(wait).await,
            Self::AtOnce { shutdown, overdue } => {
                let capped = async {
                    shutdown.cancelled().await;
                    tokio::time::sleep(DRAIN_PAUSE).await;
                };
                let first = async {
                    tokio::select! {
                        () = wait => {}
                        () = capped => {}
                    }
                };
                overdue.run_until_cancelled(first).await
            }
        }
    }
}

/// Offer `payloads` from `ingest` to the pipeline until every one is settled
/// -- taken, or refused for good -- holding the caller, and the socket it
/// reads, until then.
///
/// `reserved` is what the records hold already, and shrinks as they settle.
/// `filtered` dead-letters them all for that reason.
///
/// Counts every record dropped. The pipeline counts each record as received on
/// the first offer alone. The caller counts the request, and on
/// [`Held::Shutdown`] must stop reading.
#[expect(clippy::too_many_arguments, reason = "one value from each listener")]
pub(crate) async fn hold(
    pipeline: &PipelineState,
    reserved: &mut Reservation,
    payloads: &[Bytes],
    metrics: &Metrics,
    transport: &'static str,
    stop: Stop<'_>,
    acks: &Acks,
    ingest: &Ingest,
    filtered: Option<&str>,
) -> Held {
    let mut pending = payloads;
    let mut rejected = 0;
    let mut failures = 0_u32;
    pipeline.count_received(payloads.len());
    let left = loop {
        let offer = pipeline.offer_reserved(reserved, pending, acks, ingest, filtered);
        let Some(outcome) = stop.offer(offer).await else {
            break pending.len();
        };
        rejected += outcome.rejected;
        let settled = outcome.settled();
        let Some(e) = outcome.unavailable else {
            break 0;
        };
        pending = &pending[settled..];
        failures = failures.saturating_add(1);
        metrics.record_backpressure();
        debug!(
            transport,
            error = %e,
            held = pending.len(),
            "Pipeline could not take the records; holding the connection"
        );
        let wait = Backoff::TRANSIENT.delay(failures);
        if stop.pause(wait).await.is_none() {
            break pending.len();
        }
    };

    // Nothing in these protocols can carry a refusal back to the sender.
    metrics.add_records_dropped(transport, DropReason::Rejected, rejected as u64);
    metrics.add_records_dropped(transport, DropReason::Shutdown, left as u64);
    if left == 0 {
        Held::Settled { rejected }
    } else {
        Held::Shutdown {
            dropped: rejected + left,
            left,
        }
    }
}

/// [`hold`], counting the whole batch as one request. Returns false when
/// shutdown came first, and the caller must stop reading.
#[expect(clippy::too_many_arguments, reason = "one value from each listener")]
pub(crate) async fn hold_until_settled(
    pipeline: &PipelineState,
    reserved: &mut Reservation,
    payloads: &[Bytes],
    metrics: &Metrics,
    transport: &'static str,
    shutdown: &CancellationToken,
    acks: &Acks,
    ingest: &Ingest,
) -> bool {
    let stop = Stop::BetweenOffers(shutdown);
    let ingest = &pipeline.pin(ingest.clone());
    match hold(
        pipeline, reserved, payloads, metrics, transport, stop, acks, ingest, None,
    )
    .await
    {
        Held::Settled { rejected: 0 } => {
            metrics.inc_requests_success(transport);
            true
        }
        Held::Settled { .. } => {
            metrics.inc_requests_error(transport);
            true
        }
        Held::Shutdown { .. } => {
            metrics.inc_requests_error(transport);
            false
        }
    }
}

/// Reserve `bytes` for a message of `held` bytes its sender can't be told to
/// send again, waiting until there is room and holding the socket until then.
/// `None` means `stop` came first. An error is for good: retryable where the
/// message was given up because it couldn't fit beside the others that wait.
pub(crate) async fn reserve_when_free(
    pipeline: &PipelineState,
    held: usize,
    bytes: usize,
    metrics: &Metrics,
    transport: &'static str,
    stop: Stop<'_>,
) -> Option<Result<Reservation>> {
    let mut failures = 0_u32;
    let mut waiting = None;
    loop {
        match pipeline.reserve(bytes) {
            Err(e) if e.is_retryable() => {
                let waiting = waiting.get_or_insert_with(|| pipeline.waiting(held, transport));
                if waiting.give_up(bytes) {
                    return Some(Err(e));
                }
                failures = failures.saturating_add(1);
                metrics.record_backpressure();
                stop.pause(Backoff::TRANSIENT.delay(failures)).await?;
            }
            settled => return Some(settled),
        }
    }
}

/// Wait out pipeline pressure before a stream listener reads more, so the
/// sender is held by TCP flow control rather than by a buffer filling here.
/// Returns false when shutdown came first, and the caller must stop reading.
pub(crate) async fn until_ready(
    pipeline: &PipelineState,
    metrics: &Metrics,
    shutdown: &CancellationToken,
) -> bool {
    let mut failures = 0_u32;
    while !pipeline.is_ready() {
        failures = failures.saturating_add(1);
        metrics.record_backpressure();
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return false,
            () = tokio::time::sleep(Backoff::TRANSIENT.delay(failures)) => {}
        }
    }
    true
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};

    use super::*;
    use crate::config::SharedConfig;
    use crate::tenancy::Principal;

    /// Records a listener built, from a sender it cannot name.
    fn test_ingest() -> Ingest {
        Ingest::built(Principal::Listener("syslog"), "syslog")
    }

    /// A pipeline on the memory transport whose guard counts only its own
    /// reservations, so a test can put it under pressure and take it off.
    async fn pipeline() -> Arc<PipelineState> {
        let mut config = crate::config::test_config();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".to_string();
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 1_000_000,
                pressure_threshold: 0.8,
                ..Default::default()
            },
            UsageSource::Reservations,
        );
        Arc::new(
            PipelineState::with_governor(
                SharedConfig::new(config),
                CancellationToken::new(),
                None,
                Some(Arc::new(guard)),
            )
            .await
            .unwrap(),
        )
    }

    /// A held record counts as received once, however often it is offered.
    #[tokio::test]
    async fn a_held_record_counts_once_however_often_it_is_offered() {
        let totals = crate::metrics::testing::CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let manager =
            scalo::metrics::MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        let scaling = Arc::new(crate::config::ScalingConfig::default().build_pressure());
        let metrics = Arc::new(Metrics::register_on(scaling, &manager));
        let mut config = crate::config::test_config();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".to_string();
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 1_000_000,
                pressure_threshold: 0.8,
                ..Default::default()
            },
            UsageSource::Reservations,
        );
        let pipeline = crate::pipeline::Orchestrator::with_governor(
            config,
            Arc::clone(&metrics),
            CancellationToken::new(),
            None,
            Some(Arc::new(guard)),
        )
        .await
        .unwrap()
        .state();
        pipeline.memory_guard().add_bytes(900_000);

        let held = tokio::spawn({
            let pipeline = Arc::clone(&pipeline);
            let metrics = Arc::clone(&metrics);
            async move {
                hold_until_settled(
                    &pipeline,
                    &mut pipeline.reservation(),
                    &[Bytes::from_static(br#"{"held":true}"#)],
                    &metrics,
                    "test",
                    &CancellationToken::new(),
                    &Acks::at_enqueue(),
                    &test_ingest(),
                )
                .await
            }
        });
        // Each offer the pipeline turns away is one backpressure event.
        tokio::time::timeout(Duration::from_secs(5), async {
            while totals.total("backpressure_events_total") < 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the record was not offered three times");
        pipeline.memory_guard().release(900_000);
        let kept_reading = tokio::time::timeout(Duration::from_secs(5), held)
            .await
            .unwrap()
            .unwrap();

        assert!(kept_reading);
        assert_eq!(totals.total("records_received_total"), 1, "received once");
        assert_eq!(totals.total("records_delivered_total"), 1, "taken once");
    }

    /// A record the pipeline cannot take is held, then taken once it can.
    #[tokio::test]
    async fn a_held_record_is_taken_once_the_pipeline_recovers() {
        let pipeline = pipeline().await;
        let metrics = Arc::new(Metrics::default());
        pipeline.memory_guard().add_bytes(900_000);

        let held = tokio::spawn({
            let pipeline = Arc::clone(&pipeline);
            let metrics = Arc::clone(&metrics);
            async move {
                hold_until_settled(
                    &pipeline,
                    &mut pipeline.reservation(),
                    &[Bytes::from_static(br#"{"held":true}"#)],
                    &metrics,
                    "test",
                    &CancellationToken::new(),
                    &Acks::at_enqueue(),
                    &test_ingest(),
                )
                .await
            }
        });

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!held.is_finished(), "the record was let go under pressure");
        assert_eq!(metrics.get_requests_success(), 0);

        pipeline.memory_guard().release(900_000);
        let kept_reading = tokio::time::timeout(Duration::from_secs(5), held)
            .await
            .unwrap()
            .unwrap();

        assert!(kept_reading);
        assert_eq!(metrics.get_requests_success(), 1);
        assert_eq!(metrics.get_records_dropped(), 0);
    }

    /// Shutdown during a hold drops the record and counts it.
    #[tokio::test]
    async fn shutdown_during_a_hold_drops_and_counts_the_record() {
        let pipeline = pipeline().await;
        let metrics = Metrics::default();
        pipeline.memory_guard().add_bytes(900_000);
        let shutdown = CancellationToken::new();
        shutdown.cancel();

        let kept_reading = hold_until_settled(
            &pipeline,
            &mut pipeline.reservation(),
            &[Bytes::from_static(br#"{"held":true}"#)],
            &metrics,
            "test",
            &shutdown,
            &Acks::at_enqueue(),
            &test_ingest(),
        )
        .await;

        assert!(!kept_reading);
        assert_eq!(metrics.get_records_dropped(), 1);
        assert_eq!(metrics.get_requests_success(), 0);
    }

    /// Only a stop at once cuts the offer under way.
    #[tokio::test]
    async fn a_stop_at_once_cuts_the_offer_under_way() {
        let (shutdown, overdue) = (CancellationToken::new(), CancellationToken::new());
        shutdown.cancel();
        let slow = || tokio::time::sleep(Duration::from_millis(50));
        let at_once = Stop::AtOnce {
            shutdown: &shutdown,
            overdue: &overdue,
        };
        assert!(at_once.offer(slow()).await.is_some(), "cut at shutdown");
        overdue.cancel();
        assert!(at_once.offer(slow()).await.is_none());
        assert!(Stop::BetweenOffers(&shutdown).offer(slow()).await.is_some());
    }

    /// From shutdown on, a wait ends within half a second, one begun before it
    /// included. Any other wait runs its course.
    #[tokio::test(start_paused = true)]
    async fn a_wait_past_shutdown_is_half_a_second_at_most() {
        let ms = Duration::from_millis;
        for (stopped_at, wait, took) in [
            (0, 2000, 500),
            (0, 200, 200),
            (1000, 2000, 1500),
            (1800, 2000, 2000),
            (5000, 2000, 2000),
        ] {
            let (shutdown, overdue) = (CancellationToken::new(), CancellationToken::new());
            let stop = Stop::AtOnce {
                shutdown: &shutdown,
                overdue: &overdue,
            };
            let from = tokio::time::Instant::now();
            let pause = async {
                let ended = stop.pause(ms(wait)).await;
                (ended, from.elapsed())
            };
            let stopping = async {
                tokio::time::sleep(ms(stopped_at)).await;
                shutdown.cancel();
            };
            let ((ended, elapsed), ()) = tokio::join!(pause, stopping);
            assert_eq!(ended, Some(()), "{stopped_at} {wait}");
            // The paused clock rounds each sleep up to a millisecond.
            assert!(
                (ms(took)..=ms(took + 5)).contains(&elapsed),
                "stopped at {stopped_at}, {wait} took {elapsed:?}"
            );
            overdue.cancel();
            assert!(stop.pause(ms(wait)).await.is_none());
        }
    }

    /// From shutdown on, records and messages that wait are taken within half a
    /// second of the pressure going.
    #[tokio::test]
    async fn a_hold_past_shutdown_soon_sees_the_pressure_go() {
        let pipeline = pipeline().await;
        let metrics = Metrics::default();
        let (shutdown, overdue) = (CancellationToken::new(), CancellationToken::new());
        shutdown.cancel();
        let stop = Stop::AtOnce {
            shutdown: &shutdown,
            overdue: &overdue,
        };
        tokio::time::pause();
        // The waits are jittered, so one round could pass by chance.
        for for_room in [true, false].repeat(5) {
            pipeline.memory_guard().add_bytes(900_000);
            let waiting = async {
                if for_room {
                    let room = reserve_when_free(&pipeline, 1, 400_000, &metrics, "test", stop);
                    drop(room.await.unwrap().unwrap());
                } else {
                    let mut reserved = pipeline.reservation();
                    let payloads = [Bytes::from_static(br#"{"held":true}"#)];
                    let (acks, ingest) = (Acks::at_enqueue(), test_ingest());
                    let held = hold(
                        &pipeline,
                        &mut reserved,
                        &payloads,
                        &metrics,
                        "test",
                        stop,
                        &acks,
                        &ingest,
                        None,
                    );
                    assert_eq!(held.await, Held::Settled { rejected: 0 });
                }
                tokio::time::Instant::now()
            };
            let going = async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                pipeline.memory_guard().release(900_000);
                tokio::time::Instant::now()
            };
            let (taken, gone) = tokio::join!(waiting, going);
            let late = taken.duration_since(gone);
            assert!(late <= Duration::from_millis(510), "{for_room} {late:?}");
        }
    }

    /// A message waits for the memory it takes until others give it back or the
    /// listener stops, and one that could never have it isn't waited for.
    #[tokio::test]
    async fn a_message_waits_for_room_until_shutdown() {
        let pipeline = pipeline().await;
        let metrics = Metrics::default();
        let shutdown = CancellationToken::new();
        let stop = Stop::BetweenOffers(&shutdown);
        let reserve = || reserve_when_free(&pipeline, 1_000, 400_000, &metrics, "gelf", stop);

        pipeline.memory_guard().add_bytes(700_000);
        let waited = tokio::time::timeout(Duration::from_millis(300), reserve()).await;
        assert!(waited.is_err(), "took room there is none of");
        pipeline.memory_guard().release(700_000);
        let reserved = reserve().await.unwrap().unwrap();
        assert_eq!(reserved.bytes(), 400_000);
        drop(reserved);

        pipeline.memory_guard().add_bytes(700_000);
        shutdown.cancel();
        assert!(reserve().await.is_none(), "waited past shutdown");
    }

    /// A stream reads on at once with no pressure, waits while there is some,
    /// and stops reading at shutdown.
    #[tokio::test]
    async fn a_stream_waits_out_pressure_before_it_reads() {
        let pipeline = pipeline().await;
        let metrics = Arc::new(Metrics::default());
        let shutdown = CancellationToken::new();
        assert!(until_ready(&pipeline, &metrics, &shutdown).await);

        pipeline.memory_guard().add_bytes(900_000);
        let waiting = tokio::spawn({
            let (pipeline, metrics, shutdown) =
                (pipeline.clone(), metrics.clone(), shutdown.clone());
            async move { until_ready(&pipeline, &metrics, &shutdown).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!waiting.is_finished(), "read on under pressure");
        pipeline.memory_guard().release(900_000);
        let read_on = tokio::time::timeout(Duration::from_secs(3), waiting).await;
        assert!(read_on.unwrap().unwrap(), "pressure lifted");

        pipeline.memory_guard().add_bytes(900_000);
        shutdown.cancel();
        assert!(!until_ready(&pipeline, &metrics, &shutdown).await);
    }

    /// A record refused for good is not retried: it is counted as dropped.
    #[tokio::test]
    async fn a_rejected_record_is_not_held() {
        let pipeline = pipeline().await;
        let metrics = Metrics::default();
        let mut config = pipeline.config();
        config.validation.dlq_on_invalid = false;
        pipeline.rebuild_components(&config).await.unwrap();

        let kept_reading = tokio::time::timeout(
            Duration::from_secs(1),
            hold_until_settled(
                &pipeline,
                &mut pipeline.reservation(),
                &[Bytes::from_static(b"not json")],
                &metrics,
                "test",
                &CancellationToken::new(),
                &Acks::at_enqueue(),
                &test_ingest(),
            ),
        )
        .await
        .unwrap();

        assert!(kept_reading);
        assert_eq!(metrics.get_records_dropped(), 1);
        assert_eq!(metrics.get_requests_error(), 1);
    }

    /// Holding, the socket is read on only once the records are confirmed.
    #[tokio::test]
    async fn a_held_listener_reads_on_once_the_records_are_confirmed() {
        let pipeline = pipeline().await;
        let metrics = Metrics::default();
        let acks = pipeline.acks(
            "test",
            scalo::transport::AcknowledgementsConfig::default(),
            None,
        );

        let kept_reading = tokio::time::timeout(
            Duration::from_secs(5),
            hold_until_settled(
                &pipeline,
                &mut pipeline.reservation(),
                &[Bytes::from_static(br#"{"held":true}"#)],
                &metrics,
                "test",
                &CancellationToken::new(),
                &acks,
                &test_ingest(),
            ),
        )
        .await
        .unwrap();

        assert!(kept_reading);
        assert_eq!(metrics.get_requests_success(), 1);
    }
}
