// Project:   dfe-receiver
// File:      src/outage.rs
// Purpose:   Log one line when a dependency goes and one when it's back
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! An outage as two log lines, however many failures are in it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use scalo::logger::log_state_change;
use tokio::time::Instant;

/// How long nothing may have failed before an outage is over. With one broker of three
/// down the other two go on taking records.
const QUIET: Duration = Duration::from_mins(1);

/// Whether something that is depended on fails.
pub(crate) struct Outage {
    is_on: AtomicBool,
    failures: Mutex<Failures>,
}

struct Failures {
    last: Option<Instant>,
    /// How many since the one that was logged.
    left_out: u64,
}

impl Outage {
    pub(crate) const fn new() -> Self {
        Self {
            is_on: AtomicBool::new(false),
            failures: Mutex::new(Failures {
                last: None,
                left_out: 0,
            }),
        }
    }

    /// Count a failure, and return whether it begins an outage. The caller logs that
    /// one.
    pub(crate) fn failed(&self) -> bool {
        let mut failures = self.failures.lock();
        failures.last = Some(Instant::now());
        let is_first = log_state_change(&self.is_on, true);
        failures.left_out = if is_first { 0 } else { failures.left_out + 1 };
        is_first
    }

    /// Something worked. Where that ends an outage, return how many failures weren't
    /// logged, for the caller's line.
    pub(crate) fn worked(&self) -> Option<u64> {
        // Asked for every record, and nearly always the answer.
        if !self.is_on.load(Ordering::Relaxed) {
            return None;
        }
        let failures = self.failures.lock();
        if failures.last.is_some_and(|last| last.elapsed() < QUIET) {
            return None;
        }
        log_state_change(&self.is_on, false).then_some(failures.left_out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_outage_ends_a_minute_after_its_last_failure() {
        let outage = Outage::new();
        assert_eq!(outage.worked(), None, "nothing failed yet");
        // The second is within the hour of the first, and is one of its own.
        for left_out in [2, 0] {
            assert!(outage.failed());
            for _ in 0..left_out {
                tokio::time::advance(QUIET / 2).await;
                assert!(!outage.failed());
                assert_eq!(outage.worked(), None, "it failed just now");
            }
            tokio::time::advance(QUIET).await;
            assert_eq!(outage.worked(), Some(left_out));
            assert_eq!(outage.worked(), None, "said once");
        }
    }
}
