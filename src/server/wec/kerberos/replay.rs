// Project:   dfe-receiver
// File:      src/server/wec/kerberos/replay.rs
// Purpose:   Refuse a Kerberos token that was used before
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The replay memory RFC 4120 3.2.3 asks for.
//!
//! Each replica has its own, so a token replayed to another replica within the
//! clock skew is taken. So is one from a host whose clock is ahead of ours, once
//! more, after a lone receiver starts again.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use parking_lot::Mutex;
use scalo::memory::{MemoryGuard, MemoryLease};
use tokio::time::Instant;

use super::super::identity::Reason;

/// The start of the SHA-256 of a sealed authenticator.
pub type Mark = [u8; 16];

/// The most tokens one host has here.
const PER_HOST: usize = 8192;
const MAX_BYTES: usize = 8 << 20;
/// What a mark and its time take in a table at its emptiest.
const TOKEN_BYTES: usize = 64;
/// What a host takes, its name and its tokens apart.
const HOST_BYTES: usize = 128;
/// The least time between two sweeps.
const SWEEP_EVERY: Duration = Duration::from_mins(1);

/// The tokens this replica has taken.
#[derive(Debug)]
pub struct Replays {
    /// The oldest token taken, where there is one receiver.
    since: Option<Timestamp>,
    seen: Mutex<Seen>,
    _held: MemoryLease,
}

#[derive(Debug, Default)]
struct Seen {
    hosts: HashMap<Arc<str>, HashMap<Mark, Timestamp>>,
    bytes: usize,
    swept: Option<Instant>,
}

impl Replays {
    /// An empty memory, its whole size held on `guard`. `since` is when a
    /// lone receiver started. One of several has none, because refusing there
    /// would turn hosts with slow clocks away from each new replica.
    #[must_use]
    pub fn new(guard: &Arc<MemoryGuard>, since: Option<Timestamp>) -> Self {
        Self {
            since,
            seen: Mutex::default(),
            _held: guard.lease_unchecked(MAX_BYTES as u64),
        }
    }

    /// Take the token `host` made at `made`, once.
    ///
    /// # Errors
    ///
    /// The [`Reason`] it can't be taken.
    pub fn take(
        &self,
        host: &str,
        (made, mark): (Timestamp, Mark),
        now: Timestamp,
        skew: SignedDuration,
    ) -> Result<(), Reason> {
        // One from before may have been used before.
        if self.since.is_some_and(|since| made < since) {
            return Err(Reason::BeforeStart);
        }
        let mut seen = self.seen.lock();
        if seen.swept.is_none_or(|at| at.elapsed() >= SWEEP_EVERY) {
            seen.sweep(now, skew);
        }
        if let Some(marks) = seen.hosts.get(host) {
            if marks.contains_key(&mark) {
                return Err(Reason::Replayed);
            }
            if marks.len() >= PER_HOST {
                return Err(Reason::TooManyTokens);
            }
        }
        if seen.is_full() {
            return Err(Reason::NoRoom);
        }
        if !seen.hosts.contains_key(host) {
            seen.hosts.insert(host.into(), HashMap::new());
            seen.bytes += HOST_BYTES + host.len();
        }
        if let Some(marks) = seen.hosts.get_mut(host) {
            marks.insert(mark, made);
            seen.bytes += TOKEN_BYTES;
        }
        Ok(())
    }
}

impl Seen {
    const fn is_full(&self) -> bool {
        self.bytes >= MAX_BYTES - 1024
    }

    /// Forget each token whose time is outside the skew, which the clock check
    /// refuses by itself.
    fn sweep(&mut self, now: Timestamp, skew: SignedDuration) {
        self.hosts.retain(|_, marks| {
            marks.retain(|_, made| now.duration_since(*made) <= skew);
            // Only what's counted below may stay.
            if marks.capacity() > 4 * marks.len().max(PER_HOST / 64) {
                marks.shrink_to_fit();
            }
            !marks.is_empty()
        });
        let bytes = |(host, marks): (&Arc<str>, &HashMap<_, _>)| {
            HOST_BYTES + host.len() + TOKEN_BYTES * marks.len()
        };
        self.bytes = self.hosts.iter().map(bytes).sum();
        self.swept = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SKEW: SignedDuration = SignedDuration::from_secs(300);

    fn mark(n: usize) -> Mark {
        (n as u128).to_be_bytes()
    }

    #[tokio::test(start_paused = true)]
    async fn a_token_is_taken_once_and_forgotten_when_its_time_is_up() {
        let guard = Arc::new(MemoryGuard::new(scalo::memory::MemoryGuardConfig::default()));
        let start = Timestamp::UNIX_EPOCH + SignedDuration::from_secs(1_000_000);
        let at = |seconds| start + SignedDuration::from_secs(seconds);
        let replays = Replays::new(&guard, Some(start));
        assert_eq!(guard.reserved_bytes(), MAX_BYTES as u64);
        // (host, made, mark, now, what it gets)
        let cases = [
            ("a", 0, 1, 0, Ok(())),
            ("a", 0, 1, 0, Err(Reason::Replayed)),
            ("a", 0, 1, 299, Err(Reason::Replayed)),
            ("b", 0, 1, 299, Ok(())),
            ("a", 0, 2, 299, Ok(())),
            ("a", -1, 3, 0, Err(Reason::BeforeStart)),
            // From a host whose clock is ahead, so it lasts longer.
            ("c", 300, 1, 0, Ok(())),
            ("c", 300, 1, 590, Err(Reason::Replayed)),
        ];
        for (host, made, n, now, want) in cases {
            let got = replays.take(host, (at(made), mark(n)), at(now), SKEW);
            assert_eq!(got, want, "{host} {made} {n} {now}");
        }
        let shared = Replays::new(&guard, None);
        assert_eq!(shared.take("a", (at(-1), mark(3)), at(0), SKEW), Ok(()));

        tokio::time::advance(SWEEP_EVERY).await;
        let _ = replays.take("d", (at(900), mark(1)), at(900), SKEW);
        let bytes = replays.seen.lock().bytes;
        assert_eq!(bytes, HOST_BYTES + 1 + TOKEN_BYTES, "only the last is left");

        for n in 0..PER_HOST {
            assert_eq!(
                replays.take("loud", (at(900), mark(n)), at(901), SKEW),
                Ok(())
            );
        }
        let take = |host, now| replays.take(host, (at(now), mark(PER_HOST)), at(now), SKEW);
        assert_eq!(take("loud", 901), Err(Reason::TooManyTokens));
        assert_eq!(take("quiet", 901), Ok(()), "another host still gets in");
        assert_eq!(take("loud", 1300), Err(Reason::TooManyTokens));
        tokio::time::advance(SWEEP_EVERY).await;
        assert_eq!(take("loud", 1300), Ok(()), "once the old ones are gone");

        assert!(!replays.seen.lock().is_full());
        let most = MAX_BYTES / TOKEN_BYTES;
        let hosts = most / PER_HOST + 1;
        let taken = (0..hosts * PER_HOST)
            .filter(|n| {
                let host = format!("many{}", n / PER_HOST);
                replays
                    .take(&host, (at(2000), mark(*n)), at(2000), SKEW)
                    .is_ok()
            })
            .count();
        assert!(taken < most && taken > most - 100, "{taken}");
        let more = replays.take("z", (at(2000), mark(0)), at(2000), SKEW);
        assert_eq!(more, Err(Reason::NoRoom));
    }
}
