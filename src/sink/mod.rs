// Project:   dfe-receiver
// File:      src/sink/mod.rs
// Purpose:   Sink trait and destination dispatching
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Sink module for message delivery to destinations.
//!
//! Provides the `Sink` trait and implementations for the bus, a gRPC listener
//! and a debug file.

pub mod file;
pub mod grpc;
pub mod kafka;

use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::buffer::Keep;
use crate::error::{Error, RETRY_AFTER_SECS, Result};

/// What a sink did with a record it answered without an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sent {
    /// Delivered, queued or spooled.
    Taken,
    /// Refused for good and held by the DLQ, so it was not ingested.
    DeadLettered,
}

/// Trait for message sinks (Kafka, gRPC, file).
#[async_trait]
pub trait Sink: Send + Sync {
    /// Send a message to the sink.
    async fn send(&self, topic: &str, payload: Bytes) -> Result<()>;

    /// [`send`](Self::send) for a sender not yet answered, saying whether the
    /// record was taken, or dead-lettered as `_keep` asks. The default never
    /// dead-letters.
    ///
    /// # Errors
    ///
    /// As [`send`](Self::send).
    async fn offer(&self, topic: &str, payload: Bytes, _keep: Keep) -> Result<Sent> {
        self.send(topic, payload).await.map(|()| Sent::Taken)
    }

    /// Send `payloads` to `topic` together. The default sends each in turn and
    /// stops at the first failure.
    async fn send_batch(&self, topic: &str, payloads: &[Bytes]) -> Result<()> {
        for payload in payloads {
            self.send(topic, payload.clone()).await?;
        }
        Ok(())
    }

    /// Send `payloads` to `topic`, answering each record in order.
    ///
    /// The answers stop after the first failure, so a record with none was
    /// not sent and the caller decides what follows. The default sends one at
    /// a time.
    async fn send_each(&self, topic: &str, payloads: &[Bytes]) -> Vec<Result<()>> {
        one_at_a_time(self, topic, payloads).await
    }

    /// Send a message and hand back the sink's later answer on whether it was
    /// delivered, for a caller that keeps its copy until then. The default
    /// answers delivered once [`send`](Self::send) returns, so it confirms
    /// what `send` does.
    ///
    /// # Errors
    ///
    /// The send error, when the message was not taken.
    async fn send_confirmed(&self, topic: &str, payload: &Bytes) -> Result<Confirmation> {
        self.send(topic, payload.clone()).await?;
        Ok(Confirmation::settled(Ok(())))
    }

    /// Why this sink refuses `payload` for good, known before it is sent. The
    /// default refuses nothing up front.
    fn refuses(&self, payload: &Bytes) -> Option<String> {
        let _ = payload;
        None
    }

    /// Flush pending messages.
    async fn flush(&self) -> Result<()>;

    /// Whether the sink is up, as reported: down from a failure until the next
    /// success, however long that takes. Admission is the sink's own `admits`.
    fn is_healthy(&self) -> bool;
}

/// Send `payloads` in turn, with each answer up to the first failure.
async fn one_at_a_time<S: Sink + ?Sized>(
    sink: &S,
    topic: &str,
    payloads: &[Bytes],
) -> Vec<Result<()>> {
    let mut answers = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let answer = sink.send(topic, payload.clone()).await;
        let stops = answer.is_err();
        answers.push(answer);
        if stops {
            break;
        }
    }
    answers
}

/// A sink's answer, once it has one, on whether a message it took was
/// delivered.
#[must_use = "a confirmation says nothing until it is awaited"]
#[derive(Debug)]
pub struct Confirmation(oneshot::Receiver<Result<()>>);

impl Confirmation {
    /// A confirmation answered through the returned sender.
    pub fn pending() -> (oneshot::Sender<Result<()>>, Self) {
        let (answer, confirmation) = oneshot::channel();
        (answer, Self(confirmation))
    }

    /// A confirmation already answered with `result`.
    pub fn settled(result: Result<()>) -> Self {
        let (answer, confirmation) = Self::pending();
        // The receiver is held here, so the send cannot fail.
        let _ = answer.send(result);
        confirmation
    }

    /// Wait for the answer.
    ///
    /// # Errors
    ///
    /// [`Error::Rejected`] for a message the destination refuses for good,
    /// and [`Error::Transport`] for any other failure, including an answer
    /// dropped unsent.
    pub async fn confirmed(self) -> Result<()> {
        self.0.await.unwrap_or_else(|_| {
            Err(Error::Transport(
                "the sink dropped a delivery confirmation unanswered".into(),
            ))
        })
    }
}

/// How long a sink that failed refuses held traffic before some is let through
/// to try it again: the wait a refused sender is asked for.
pub const SINK_RETRY_AFTER: Duration = Duration::from_secs(RETRY_AFTER_SECS);

/// Process start, the zero of [`FailureLatch`]'s clock.
static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

/// A sink's last failure, read two ways.
///
/// [`is_tripped`](Self::is_tripped) is what is reported: down until a success.
/// [`admits`](Self::admits) decides whether to send. A held record bound for a
/// down sink is refused unsent, so refusing until a success would refuse for
/// ever. Once [`SINK_RETRY_AFTER`] has passed since the last failure the latch
/// admits traffic again, and the next result sets or clears it.
#[derive(Debug, Default)]
pub struct FailureLatch {
    /// Milliseconds since [`EPOCH`] of the last failure, plus one; zero is
    /// clear.
    failed_at: AtomicU64,
}

impl FailureLatch {
    /// Record a failure now.
    pub fn trip(&self) {
        let now = u64::try_from(EPOCH.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.failed_at
            .store(now.saturating_add(1), Ordering::Relaxed);
    }

    /// Record a success.
    pub fn clear(&self) {
        // Every delivery calls this, and a store takes the cache line from the
        // other cores even when nothing changes.
        if self.failed_at.load(Ordering::Relaxed) != 0 {
            self.failed_at.store(0, Ordering::Relaxed);
        }
    }

    /// Whether the last result recorded was a failure.
    #[must_use]
    pub fn is_tripped(&self) -> bool {
        self.failed_at.load(Ordering::Relaxed) != 0
    }

    /// Whether traffic may go through: no failure since the last success, or
    /// `retry_after` since the last failure.
    #[must_use]
    pub fn admits(&self, retry_after: Duration) -> bool {
        let failed_at = self.failed_at.load(Ordering::Relaxed);
        if failed_at == 0 {
            return true;
        }
        let now = u64::try_from(EPOCH.elapsed().as_millis()).unwrap_or(u64::MAX);
        let waited = now.saturating_add(1).saturating_sub(failed_at);
        u128::from(waited) >= retry_after.as_millis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_tripped_latch_admits_again_after_the_retry_wait() {
        let latch = FailureLatch::default();
        assert!(latch.admits(SINK_RETRY_AFTER));
        assert!(!latch.is_tripped());

        latch.trip();
        assert!(latch.is_tripped());
        assert!(!latch.admits(SINK_RETRY_AFTER), "refused while fresh");
        tokio::time::advance(SINK_RETRY_AFTER).await;
        assert!(latch.admits(SINK_RETRY_AFTER), "the wait has passed");
        assert!(latch.is_tripped(), "only a success clears it");

        latch.clear();
        assert!(!latch.is_tripped());
        assert!(latch.admits(SINK_RETRY_AFTER));
    }
}
