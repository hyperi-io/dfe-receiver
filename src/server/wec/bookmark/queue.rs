// Project:   dfe-receiver
// File:      src/server/wec/bookmark/queue.rs
// Purpose:   Land the writes of each Windows host in order
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What every bookmark store does over the place it keeps its records.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use scalo::backoff::Backoff;
use tokio::sync::Notify;
use tokio::time::sleep;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{error, info};

use super::{Key, NOT_READ, Store, Value, Write, kept};
use crate::outage::Outage;
use crate::server::wec::Sender;

/// How often a store is looked after.
const EVERY: Duration = Duration::from_secs(5);

/// Where records are kept.
pub trait Sink: Send + Sync + 'static {
    /// Open what isn't open yet, and give the positions everything the store
    /// holds at this moment. Positions begun again have what's `waiting` to land as
    /// well. What that leaves goes to `write` under their lock.
    ///
    /// # Errors
    ///
    /// What is wrong, and what to change where that would help.
    fn keep(
        &self,
        waiting: impl Fn() -> Vec<Write> + Send + Sync,
        write: impl Fn(Vec<Write>) + Send + Sync,
    ) -> impl Future<Output = Result<(), String>> + Send;

    /// Store `value` under `key`, or remove what's there, and return once a crash
    /// can't undo it.
    ///
    /// # Errors
    ///
    /// Why it has to be tried again.
    fn put(
        &self,
        key: &Key,
        value: Option<&Value>,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

/// A host: its row's credential id and its name.
type Host = (Arc<str>, Arc<str>);

/// A store over `K`.
pub struct Queued<K> {
    queue: Arc<Queue<K>>,
    /// A write that fails after this goes isn't tried again.
    _stop: DropGuard,
}

struct Queue<K> {
    sink: K,
    /// Every host's writes that haven't landed. The first of each is on its way.
    hosts: Mutex<HashMap<Host, VecDeque<Write>>>,
    landed: Notify,
    /// Hosts whose last write tried didn't land.
    failing: AtomicUsize,
    /// Whether it was read when last looked at.
    is_kept: AtomicBool,
    outage: Outage,
    stop: CancellationToken,
}

fn host(sender: &Sender) -> Host {
    (Arc::clone(&sender.credential), Arc::clone(&sender.host))
}

/// Put a write behind the first of `waiting`, which is on its way. Of its key only a
/// value waits, or a removal, or a removal and the value after it.
pub(in crate::server::wec) fn enqueue(waiting: &mut VecDeque<Write>, (key, value): Write) {
    let is_value = |value: &Option<Value>| kept(value.as_ref()).is_some();
    let last = |waiting: &VecDeque<Write>| {
        let mut behind = waiting.iter().skip(1);
        behind.rposition(|(own, _)| *own == key).map(|at| at + 1)
    };
    if let Some(at) = last(waiting)
        && let Some((_, own)) = waiting.get_mut(at)
    {
        // A removal behind a value can rest on it, so the newest takes its place.
        if is_value(own) == is_value(&value) {
            *own = value;
            return;
        }
        if is_value(own) {
            waiting.remove(at);
            if last(waiting).is_some() {
                return;
            }
        }
    }
    waiting.push_back((key, value));
}

impl<K: Sink> Queued<K> {
    pub(super) fn new(sink: K) -> Self {
        let stop = CancellationToken::new();
        let queue = Arc::new(Queue {
            sink,
            hosts: Mutex::default(),
            landed: Notify::new(),
            failing: AtomicUsize::new(0),
            is_kept: AtomicBool::new(false),
            outage: Outage::new(),
            stop: stop.clone(),
        });
        let weak = Arc::downgrade(&queue);
        tokio::spawn(async move {
            while let Some(own) = weak.upgrade() {
                let kept = own.keep().await;
                own.is_kept.store(kept.is_ok(), Ordering::Relaxed);
                if let Err(error) = kept
                    && own.outage.failed()
                {
                    error!(
                        error,
                        "wec: the bookmark store can't be read, so new hosts wait"
                    );
                }
                if own.is_ready()
                    && let Some(left_out) = own.outage.worked()
                {
                    info!(left_out, "wec: the bookmark store works again");
                }
                drop(own);
                sleep(EVERY).await;
            }
        });
        Self {
            queue,
            _stop: stop.drop_guard(),
        }
    }
}

impl<K: Sink> Store for Queued<K> {
    async fn read(&self) -> Result<(), &'static str> {
        self.queue.keep().await.map_err(|_| NOT_READ)
    }

    fn write(&self, writes: Vec<Write>) {
        self.queue.write(writes);
    }

    async fn landed(&self, sender: &Sender) {
        let host = host(sender);
        loop {
            // Taken before the look, so one that lands in between isn't missed.
            let landed = self.queue.landed.notified();
            let waits = |(key, _): &Write| !matches!(key, Key::Heard(_));
            let is_waiting = {
                let hosts = self.queue.hosts.lock();
                hosts.get(&host).is_some_and(|own| own.iter().any(waits))
            };
            if !is_waiting {
                return;
            }
            landed.await;
        }
    }

    fn is_ready(&self) -> bool {
        self.queue.is_ready()
    }
}

impl<K: Sink> Queue<K> {
    fn is_ready(&self) -> bool {
        self.is_kept.load(Ordering::Relaxed) && self.failing.load(Ordering::Relaxed) == 0
    }

    async fn keep(self: &Arc<Self>) -> Result<(), String> {
        let waiting = || {
            let hosts = self.hosts.lock();
            hosts.values().flatten().cloned().collect()
        };
        self.sink.keep(waiting, |writes| self.write(writes)).await
    }

    fn write(self: &Arc<Self>, writes: Vec<Write>) {
        let mut hosts = self.hosts.lock();
        for (key, value) in writes {
            let host = host(key.sender());
            let waiting = hosts.entry(host.clone()).or_default();
            if waiting.is_empty() {
                tokio::spawn(Arc::clone(self).drain(host));
            }
            enqueue(waiting, (key, value));
        }
    }

    /// Land the writes of `host` until there are none.
    async fn drain(self: Arc<Self>, host: Host) {
        loop {
            let first = self
                .hosts
                .lock()
                .get(&host)
                .and_then(|own| own.front().cloned());
            let Some((key, value)) = first else { return };
            let mut is_failing = false;
            for wait in Backoff::TRANSIENT.delays() {
                let put = self.sink.put(&key, value.as_ref()).await;
                match (is_failing, put.is_err()) {
                    (false, true) => drop(self.failing.fetch_add(1, Ordering::Relaxed)),
                    (true, false) => drop(self.failing.fetch_sub(1, Ordering::Relaxed)),
                    _ => {}
                }
                is_failing = put.is_err();
                let Err(error) = put else { break };
                if self.outage.failed() {
                    let hosts = self.hosts.lock().len();
                    error!(
                        hosts,
                        error,
                        "wec: bookmarks can't be stored, so new hosts wait and a restart now \
                         would repeat events"
                    );
                }
                if self.stop.run_until_cancelled(sleep(wait)).await.is_none() {
                    return;
                }
            }
            let is_last = {
                let mut hosts = self.hosts.lock();
                let left = hosts.get_mut(&host).map_or(0, |own| {
                    own.pop_front();
                    own.len()
                });
                left == 0 && hosts.remove(&host).is_some()
            };
            self.landed.notify_waiters();
            if is_last {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::testing::capture_logs;
    use crate::server::wec::bookmark::{Counts, Machine, Owner};

    /// Reads or writes nothing while told so.
    #[derive(Clone, Default)]
    struct Fails {
        reads: Arc<AtomicBool>,
        writes: Arc<AtomicBool>,
    }

    fn result(fails: &AtomicBool) -> impl Future<Output = Result<(), String>> + Send + use<> {
        let fails = fails.load(Ordering::Relaxed);
        std::future::ready(if fails { Err("why".into()) } else { Ok(()) })
    }

    impl Sink for Fails {
        fn keep(
            &self,
            _: impl Fn() -> Vec<Write> + Send + Sync,
            _: impl Fn(Vec<Write>) + Send + Sync,
        ) -> impl Future<Output = Result<(), String>> + Send {
            result(&self.reads)
        }

        fn put(
            &self,
            _: &Key,
            _: Option<&Value>,
        ) -> impl Future<Output = Result<(), String>> + Send {
            result(&self.writes)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn each_outage_of_the_store_is_a_line_when_it_begins_and_one_when_it_ends() {
        let logs = capture_logs();
        let sink = Fails::default();
        let queued = Queued::new(sink.clone());
        sleep(EVERY).await;
        assert_eq!(logs.text(), "", "a good start");
        let sender = Sender {
            credential: "acme-windows".into(),
            host: "srv1".into(),
            machine: "srv1".into(),
        };
        // All within an hour. A store that can be read may still take no write.
        for (fails, says) in [
            (&sink.reads, "can't be read"),
            (&sink.writes, "can't be stored"),
            (&sink.reads, "can't be read"),
        ] {
            let before = logs.text().len();
            fails.store(true, Ordering::Relaxed);
            queued.write(vec![(Key::Heard(sender.clone()), None)]);
            sleep(Duration::from_mins(5)).await;
            let said = logs.text().split_off(before);
            assert_eq!(said.lines().count(), 1, "{said}");
            assert!(said.contains(says), "{said}");
            fails.store(false, Ordering::Relaxed);
            sleep(Duration::from_mins(5)).await;
            let said = logs.text().split_off(before);
            assert_eq!(said.lines().count(), 2, "{said}");
            assert!(said.contains("works again left_out="), "{said}");
            assert!(!said.contains("left_out=0"), "{said}");
        }
    }

    /// However long the store is down, what waits is bounded by the keys.
    #[test]
    fn a_key_never_has_more_than_a_removal_and_a_value_waiting() {
        let sender = Sender {
            credential: "acme-windows".into(),
            host: "srv1".into(),
            machine: "srv1".into(),
        };
        let owner = Owner {
            sender: sender.clone(),
            subscription: "windows".into(),
        };
        let heard = || Some(Value::Heard(Machine::default()));
        let position = Key::Position(owner, [0; 16], Counts::default());
        // What is put in turn, and what waits behind the first then.
        let cases = [
            (vec![heard(), heard()], vec![true]),
            (vec![heard(), None], vec![false]),
            (vec![None, heard()], vec![false, true]),
            (vec![None, Some(Value::Expired(None))], vec![false]),
            (
                vec![None, heard(), None, heard(), heard()],
                vec![false, true],
            ),
            (vec![None, heard(), None], vec![false]),
        ];
        for (writes, left) in cases {
            let mut waiting = VecDeque::from([(position.clone(), None)]);
            for value in writes {
                enqueue(&mut waiting, (Key::Heard(sender.clone()), value));
            }
            let behind = waiting.iter().skip(1);
            let behind: Vec<_> = behind
                .map(|(_, value)| kept(value.as_ref()).is_some())
                .collect();
            assert_eq!(behind, left);
        }
    }
}
