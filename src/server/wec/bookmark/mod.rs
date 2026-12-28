// Project:   dfe-receiver
// File:      src/server/wec/bookmark/mod.rs
// Purpose:   The records a bookmark store keeps of each Windows host
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What is kept of each Windows host.
//!
//! No write can undo another: each count is in the key, and the highest wins.

use std::collections::BTreeSet;
use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;

use jiff::Timestamp;
use litemap::LiteMap;
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::Sender;

pub mod file;
pub mod kafka;
pub mod queue;

/// What a host waits for while its store can't be read.
pub(super) const NOT_READ: &str = "Where this host starts could not be read yet.";

/// Where the records are kept.
///
/// Whatever lands goes to the positions the store was opened over, through
/// [`Positions::read`](super::position::Positions::read).
pub trait Store: Send + Sync + 'static {
    /// Bring those positions up to everything the store holds at this moment.
    ///
    /// # Errors
    ///
    /// What a host is told to wait for, when that can't be read.
    fn read(&self) -> impl Future<Output = Result<(), &'static str>> + Send;

    /// Write `writes` in the background and try until they land. One host's go
    /// one at a time, each once the one before it has landed, and the newest of a key
    /// alone waits.
    fn write(&self, writes: Vec<Write>);

    /// Once nothing of `sender` is waiting to land, removals included and
    /// [`Key::Heard`] apart.
    fn landed(&self, sender: &Sender) -> impl Future<Output = ()> + Send;

    /// Whether it was read when last looked at, and no host's last write failed.
    fn is_ready(&self) -> bool;
}

fn text(e: impl Display) -> String {
    e.to_string()
}

/// Count and log the record at `place`, which can't be read.
fn damaged(place: &dyn Display) {
    metrics::counter!("receiver_wec_bookmarks_damaged_total").increment(1);
    warn!(
        %place,
        "wec: a bookmark record is damaged. Its host sends events again, or misses the first \
         ones of a log that began again"
    );
}

/// One subscription of one host.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Owner {
    /// The host.
    pub sender: Sender,
    /// The subscription's name.
    pub subscription: Arc<str>,
}

/// How often a subscription has started again, both ways.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Counts {
    /// Times a log's numbers began again.
    pub restarts: u32,
    /// Times it was given a new version at the stored position.
    pub starts: u32,
}

/// Half the SHA-256 of a query's text.
pub type QueryHash = [u8; 16];

/// A record's key, unique within one deployment.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Key {
    /// Where one query is up to.
    Position(Owner, QueryHash, Counts),
    /// The logs whose numbers began again, by [`Counts::restarts`].
    Restart(Owner, u32),
    /// A start at the stored position, by [`Counts::starts`].
    Start(Owner, u32),
    /// When a host was last heard from.
    Heard(Sender),
}

impl Key {
    /// The host the record is of.
    #[must_use]
    pub const fn sender(&self) -> &Sender {
        match self {
            Self::Position(owner, ..) | Self::Restart(owner, _) | Self::Start(owner, _) => {
                &owner.sender
            }
            Self::Heard(sender) => sender,
        }
    }
}

/// What a key holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Value {
    /// For [`Key::Position`].
    Position(Position),
    /// For [`Key::Restart`].
    Restart(Restart),
    /// For [`Key::Start`].
    Start,
    /// For [`Key::Heard`].
    Heard(Machine),
    /// For any of them, which goes with the host last heard from then, unless it
    /// has been heard from again by the time this lands.
    #[serde(skip)]
    Expired(Option<Timestamp>),
}

/// A record to write, or a key to remove where there is no value.
pub type Write = (Key, Option<Value>);

/// What `value` leaves under its key.
pub(super) fn kept(value: Option<&Value>) -> Option<&Value> {
    value.filter(|value| !matches!(value, Value::Expired(_)))
}

/// Where one query is up to in each log it reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    /// The last record passed in each log, 0 for one with none.
    pub logs: LiteMap<Arc<str>, u64>,
    /// When this query became the one given out.
    pub since: Timestamp,
    /// When the first number after `since` was confirmed. A later one takes its
    /// place until one has landed.
    pub stored: Option<Timestamp>,
    /// The last two versions given out, the newest last, and when.
    pub versions: Vec<(String, Timestamp)>,
}

/// Logs that begin at record 0.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Restart {
    /// Which, `None` for every one.
    pub logs: Option<BTreeSet<Arc<str>>>,
    /// When that was seen.
    pub at: Timestamp,
}

/// When a computer was last heard from.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Machine {
    /// When it last asked for its subscriptions.
    pub asked: Option<Timestamp>,
    /// Each subscription it has been given.
    pub subscriptions: LiteMap<Arc<str>, Known>,
}

impl Machine {
    /// When it was last heard from.
    pub fn last(&self) -> Option<Timestamp> {
        let known = self.subscriptions.values().map(|known| known.at);
        known.chain(self.asked).max()
    }
}

/// One subscription of a computer's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Known {
    /// When it last had a batch or a heartbeat.
    pub at: Timestamp,
    /// The query it was last given, and since when.
    pub given: Option<(Timestamp, QueryHash)>,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(super) mod tests {
    use std::time::Duration;

    use jiff::SignedDuration;
    use parking_lot::Mutex;

    use super::*;
    use crate::server::wec::position::{Definition, Positions};
    use crate::server::wec::reply::Start;

    const LOG: &str = "security";
    const QUERY: QueryHash = [7; 16];
    const WITHIN: Duration = Duration::from_secs(30);

    /// A store and the positions it was opened over.
    pub(super) struct Replica<S> {
        pub(super) store: S,
        positions: Arc<Mutex<Positions>>,
    }

    pub(super) fn replica<S>(open: impl FnOnce(Arc<Mutex<Positions>>) -> S) -> Replica<S> {
        let positions = Arc::default();
        Replica {
            store: open(Arc::clone(&positions)),
            positions,
        }
    }

    fn sender(host: &str) -> Sender {
        Sender {
            credential: "acme-windows".into(),
            host: host.into(),
            machine: host.into(),
        }
    }

    fn owner(host: &str) -> Owner {
        Owner {
            sender: sender(host),
            subscription: "windows".into(),
        }
    }

    /// `host` is up to `number`, or its position goes.
    fn position(host: &str, number: Option<u64>) -> Write {
        let at = "2026-12-27T00:00:00Z".parse().unwrap();
        let value = number.map(|number| {
            Value::Position(Position {
                logs: [(LOG.into(), number)].into_iter().collect(),
                since: at,
                stored: Some(at),
                versions: Vec::new(),
            })
        });
        let key = Key::Position(owner(host), QUERY, Counts::default());
        (key, value)
    }

    impl<S: Store> Replica<S> {
        /// Read the store, once it can be.
        pub(super) async fn reads(&self) {
            let since = std::time::Instant::now();
            while let Err(error) = self.store.read().await {
                assert!(since.elapsed() < WITHIN, "{error}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }

        pub(super) async fn stores(&self, host: &str, number: u64) {
            self.store.write(vec![position(host, Some(number))]);
            self.lands(host).await;
        }

        async fn lands(&self, host: &str) {
            let landed = tokio::time::timeout(WITHIN, self.store.landed(&sender(host))).await;
            landed.unwrap_or_else(|_| panic!("the writes of {host} never land"));
        }

        /// The record `host` would start after, 0 for its whole log.
        pub(super) fn number(&self, host: &str) -> u64 {
            let definition = Definition {
                name: "windows".into(),
                query: QUERY,
                logs: [(LOG.into(), "Security".to_owned())].into_iter().collect(),
                told: [0; 32],
                max_latency: Duration::from_secs(300),
            };
            let mut positions = self.positions.lock();
            let (given, _) = positions.offer(Timestamp::now(), &sender(host), &definition);
            match given.start {
                Start::Earliest => 0,
                Start::After(bookmark) => bookmark.logs["Security"].record,
            }
        }
    }

    /// What every store does, each opened by `open` for the deployment it's given.
    pub(super) async fn keeps<S: Store>(open: impl Fn(&str, Arc<Mutex<Positions>>) -> S) {
        let one = replica(|positions| open("acme-prod", positions));
        one.reads().await;
        // The writes of one host land in the order they came.
        one.store.write(vec![
            position("removed-between", Some(5)),
            position("removed-between", None),
            position("removed-between", Some(3)),
            position("removed-last", Some(4)),
            position("removed-last", Some(9)),
            position("removed-last", None),
        ]);
        for number in 1..=200 {
            let host = format!("srv{number}");
            one.store.write(vec![
                position("busy", Some(number)),
                position(&host, Some(number)),
            ]);
        }
        let restart = Restart {
            logs: Some([LOG.into()].into()),
            at: Timestamp::now(),
        };
        let restart = (
            Key::Restart(owner("restarted"), 1),
            Some(Value::Restart(restart)),
        );
        one.store
            .write(vec![position("restarted", Some(8)), restart]);
        let now = Timestamp::now();
        // Seen, and with no position to say so.
        let heard = one.positions.lock().heard(now, &sender("seen"), None);
        one.store.write(vec![
            heard,
            position("seen", Some(1)),
            position("seen", None),
        ]);

        let named = ["removed-between", "removed-last", "busy", "restarted"];
        let hosts = (1..=200).map(|number| format!("srv{number}"));
        for host in hosts.chain(named.map(str::to_owned)) {
            one.lands(&host).await;
        }
        one.lands("seen").await;
        one.reads().await;
        assert_eq!(one.number("busy"), 200);
        drop(one);

        let two = replica(|positions| open("acme-prod", positions));
        two.reads().await;
        assert_eq!(named.map(|host| two.number(host)), [3, 0, 200, 0]);
        for number in 1..=200 {
            assert_eq!(two.number(&format!("srv{number}")), number);
        }
        let later = now + SignedDuration::from_hours(91 * 24);
        let after = SignedDuration::from_hours(90 * 24);
        let gone = two.positions.lock().expire(later, after);
        let is_seen = |(key, _): &Write| matches!(key, Key::Heard(own) if *own.host == *"seen");
        assert!(gone.iter().any(is_seen), "{gone:?}");
        drop(two);

        let other = replica(|positions| open("acme-test", positions));
        other.reads().await;
        assert_eq!(other.number("busy"), 0);
    }
}
