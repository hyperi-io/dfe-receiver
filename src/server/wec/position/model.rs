// Project:   dfe-receiver
// File:      src/server/wec/position/model.rs
// Purpose:   Hold the position rules to a model of a Windows host
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A Windows host, three replicas and their store, taken through every row of
//! the state table and then through steps picked at random.
//!
//! The host does what real ones were seen to do. A full batch leaves up to 40
//! records out and sends them first in the next one, while its bookmark says
//! they were passed. A refused batch is never sent again: the host starts from
//! the bookmark it's given next.

#![allow(clippy::unwrap_used)]

use std::collections::VecDeque;
use std::fmt::{Debug, Write as _};

use proptest::prelude::Rng;
use proptest::test_runner::{RngAlgorithm, TestRng};

use super::*;
use crate::server::wec::bookmark::{kept, queue::enqueue};

const SECURITY: &str = "Security";
const SYSTEM: &str = "System";
const LOGS: [&str; 2] = [SECURITY, SYSTEM];
/// The events in a full batch.
const FULL: usize = 60;
/// The most a batch leaves out.
const LEFT_OUT: usize = 40;
const LATENCY: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Event {
    /// Unique, whatever happens to its log's numbers.
    id: u32,
    log: &'static str,
    record: u64,
    /// Which queries select it.
    kind: u8,
}

impl Event {
    fn seen(self) -> Seen {
        let mut hash = [0; 16];
        hash[..4].copy_from_slice(&self.id.to_be_bytes());
        Seen {
            channel: self.log.to_lowercase().into(),
            record: Some(self.record),
            hash,
        }
    }
}

/// A subscription: the kinds it selects in each log.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Query {
    name: &'static str,
    selects: Vec<(&'static str, &'static [u8])>,
    definition: Arc<Definition>,
}

impl Query {
    fn takes(&self, event: &Event) -> bool {
        let mut all = self.selects.iter();
        all.any(|(log, kinds)| *log == event.log && kinds.contains(&event.kind))
    }

    /// The kinds it selects in `log`.
    fn kinds(&self, log: &str) -> &'static [u8] {
        let mut all = self.selects.iter();
        all.find(|(own, _)| *own == log).map_or(&[], |(_, all)| all)
    }

    fn new(name: &'static str, selects: Vec<(&'static str, &'static [u8])>) -> Self {
        let hash = digest(&SHA256, format!("{name} {selects:?}").as_bytes());
        let logs = selects.iter();
        let logs = logs.map(|(log, _)| (log.to_lowercase().into(), (*log).to_owned()));
        let definition = Definition {
            name: name.into(),
            query: hash.as_ref().first_chunk().copied().unwrap(),
            logs: logs.collect(),
            told: hash.as_ref().first_chunk().copied().unwrap(),
            max_latency: LATENCY,
        };
        Self {
            name,
            selects,
            definition: definition.into(),
        }
    }
}

/// What a running subscription has sent.
#[derive(Debug, Clone)]
struct Run {
    version: String,
    /// The answer it subscribed on.
    answer: u32,
    query: Query,
    /// The last record passed in each log.
    at: BTreeMap<&'static str, u64>,
    /// Left out of the last batch.
    owed: Vec<Event>,
    /// What the bookmark of the last batch says of each log.
    marks: BTreeMap<&'static str, u64>,
    /// Whether what's owed was left out once already.
    again: Option<Vec<Event>>,
    /// The batch it waits on, sent already in all of the above.
    waits: Option<usize>,
}

#[derive(Debug, Default)]
struct Host {
    logs: BTreeMap<&'static str, Vec<Event>>,
    runs: BTreeMap<&'static str, Run>,
    /// The versions it has ended, and may still say so.
    ended: BTreeMap<&'static str, String>,
    /// The events it was told are confirmed.
    acked: BTreeSet<u32>,
    /// The query it was last given for each subscription.
    had: BTreeMap<&'static str, Query>,
    /// Logs whose numbers started again since a replica took in one of their events,
    /// by subscription, and why what's missed of each would be let go.
    renumbered: BTreeMap<(&'static str, &'static str), Excuse>,
    /// By the same, what such a log logs with nobody the wiser.
    unread: BTreeMap<(&'static str, &'static str), Unread>,
    /// By the same, the number held as a log's numbers started again inside a run,
    /// how much of the store was there by then, and the kinds the run selects.
    held: BTreeMap<(&'static str, &'static str), (u64, usize, &'static [u8])>,
}

/// Events let go until a restart of their log lands.
#[derive(Debug, Clone, Copy)]
struct Unread {
    /// The highest number they have.
    number: u64,
    /// The kinds they have.
    kinds: &'static [u8],
    why: Excuse,
    /// How much of the store was there before them.
    since: usize,
}

/// Why the design lets an event go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Excuse {
    /// Its log went before the host heard it was confirmed.
    Unsent,
    /// Logged up to the first event its log sent once its numbers had started again,
    /// which was at or past the stored number.
    Past,
    /// The same, once a number that was still on its way had landed.
    OnItsWay,
    /// Logged after that first event, up to the number, before the restart a
    /// later batch showed had landed.
    Unread,
    /// Up to the number held as its log's numbers started again inside a run, once
    /// that number was stored. Counted where nothing else lets the event go.
    Held,
    /// Of a kind that a changed query took over, up to the number it starts after,
    /// before the subscription that had the kind sent an event of a log whose
    /// numbers started again. Counted where nothing else lets the event go.
    Moved,
    /// The store lost the one record that says its log began again, or that its
    /// host was given another query since.
    Lost,
}

/// A record left out of a batch.
type Left = (&'static str, u64);

#[derive(Debug, Default)]
struct Replica {
    positions: Positions,
    /// How much of the store's log it has read.
    read: usize,
    waiting: VecDeque<Write>,
    /// Batches whose events are still on their way.
    pending: Vec<Pending>,
}

#[derive(Debug)]
struct Pending {
    batch: Batch,
    events: Vec<Event>,
    /// The events of it that go on to a destination.
    new: Vec<u32>,
    refused: bool,
    /// The replica sees its host stop waiting.
    seen: bool,
    /// As in [`Run::waits`].
    ticket: usize,
    firsts: Vec<First>,
}

/// The first event of a log whose numbers started again, as a replica got it.
#[derive(Debug, Clone, Copy)]
struct First {
    log: &'static str,
    record: u64,
    /// The number the replica had stored for the log.
    known: u64,
    /// The highest it hadn't seen.
    unseen: u64,
    /// The kinds its subscription selects.
    kinds: &'static [u8],
}

/// Whether `write` stores `number` for a log of a subscription.
fn stores((key, value): &Write, name: &str, log: &str, number: u64) -> bool {
    match (key, value) {
        (Key::Position(owner, ..), Some(Value::Position(own))) => {
            *owner.subscription == *name && own.logs.get(&*log.to_lowercase()) == Some(&number)
        }
        _ => false,
    }
}

fn is_heard(key: &Key) -> bool {
    matches!(key, Key::Heard(_))
}

impl Replica {
    fn write(&mut self, writes: Vec<Write>) {
        for write in writes {
            enqueue(&mut self.waiting, write);
        }
    }

    /// The next `most` writes to land, up to the last a host's answer waits for
    /// unless `heard`. `newest` lands the newest of them first.
    fn land(&mut self, most: usize, heard: bool, newest: bool) -> Vec<Write> {
        let mut landed = Vec::new();
        while landed.len() < most && (heard || self.waiting.iter().any(|(key, _)| !is_heard(key))) {
            // Two writes of one key stay in order whatever else doesn't.
            let first = |at: &usize| {
                let mut ahead = self.waiting.iter().take(*at);
                !ahead.any(|(key, _)| *key == self.waiting[*at].0)
            };
            let next = if newest {
                (0..self.waiting.len()).rev().find(first)
            } else {
                Some(0)
            };
            let Some(next) = next.and_then(|at| self.waiting.remove(at)) else {
                break;
            };
            let (key, value) = next;
            if !self.positions.is_back(&key, value.as_ref()) {
                let value = kept(value.as_ref()).cloned();
                landed.push((key, value));
            }
        }
        landed
    }
}

/// How a batch goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Goes {
    /// Confirmed, and the host hears it.
    Ack,
    /// Refused once this many of its events are stored.
    Refused(usize),
    /// Refused, and then stored after all.
    Late,
    /// Not answered yet. Whether the replica sees the host stop waiting.
    Waits(bool),
    /// Stored after its connection has closed.
    Closed,
    /// Confirmed in time by a replica whose answer is lost.
    Unheard,
    /// The same, and the host sends it once more.
    Resent,
    /// The replica dies with this many of its events stored.
    Dies(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    /// Windows logs this many events, of a kind.
    Log(&'static str, usize, u8),
    Ask(usize),
    /// It asks a replica that dies with this many of its records in the store.
    AskDying(usize, usize),
    /// To a replica, for a subscription: events at most, records left out.
    Post(usize, &'static str, usize, Vec<Left>, Goes),
    /// The host tells a replica which version it has ended.
    End(usize, &'static str),
    /// What a replica refused, or hasn't answered, is stored.
    Store(usize),
    Reboot,
    /// A log goes with its events, and its numbers start again.
    Renumber(&'static str),
    /// A replica's oldest waiting writes land, this many at most.
    Land(usize, usize),
    /// A replica reads what has landed.
    Read(usize),
    Kill(usize),
    Config(usize),
    /// The store goes down, or comes back.
    Down(bool),
    /// The newest write lands first from here on, which no store may do.
    NewestFirst,
    /// The host is off for 91 days, and a replica forgets it.
    Expire(usize),
    /// Every replica starts again, and one record is gone from the store.
    Lose(usize),
    /// The store keeps the newest record of each key alone.
    Compact,
    /// A replica reads the store again from its start.
    Again(usize),
    /// A running host takes each new address from here on.
    Moves,
    Wait(i64),
}

#[expect(clippy::struct_excessive_bools, reason = "each is a switch of its own")]
struct World {
    now: Timestamp,
    configs: Vec<Vec<Query>>,
    config: usize,
    host: Host,
    replicas: Vec<Replica>,
    /// Every write that landed, in order, but for those a compaction took.
    store: Vec<Option<Write>>,
    newest_first: bool,
    events: Vec<Event>,
    stored: BTreeSet<u32>,
    excused: BTreeMap<u32, Excuse>,
    /// The events a held number hides.
    hidden: BTreeSet<u32>,
    /// The events a changed query passes over.
    moved: BTreeSet<u32>,
    /// Whether a running host takes the address of an answer with its own version.
    moves: bool,
    /// Enumerates answered.
    answers: u32,
    /// Batches sent.
    batches: usize,
    /// The store takes no write and answers no read.
    down: bool,
    /// The host never got to the end of its logs.
    is_stuck: bool,
    /// What happened, kept when `Some`.
    trace: Option<String>,
}

fn sender() -> Sender {
    Sender {
        credential: "acme-windows".into(),
        host: "srv1.corp.acme.example".into(),
        machine: "srv1".into(),
    }
}

/// One subscription that reads both logs, and the same with another delay.
fn one() -> Vec<Vec<Query>> {
    let own = Query::new("windows", vec![(SECURITY, &[0, 1]), (SYSTEM, &[0, 1])]);
    let mut slower = own.clone();
    slower.definition = Arc::new(Definition {
        told: [0; 32],
        max_latency: LATENCY * 3,
        ..(*own.definition).clone()
    });
    vec![vec![own], vec![slower]]
}

/// Two subscriptions, and the same with a kind of event moved between them.
fn moved() -> Vec<Vec<Query>> {
    let config = |urgent: &'static [u8], rest: &'static [u8]| {
        vec![
            Query::new("urgent", vec![(SECURITY, urgent)]),
            Query::new("windows", vec![(SECURITY, rest), (SYSTEM, &[0, 1])]),
        ]
    };
    vec![config(&[0], &[1]), config(&[0, 1], &[]), config(&[1], &[0])]
}

impl World {
    fn new(configs: Vec<Vec<Query>>, replicas: usize) -> Self {
        Self {
            now: "2026-12-27T00:00:00Z".parse().unwrap(),
            configs,
            config: 0,
            host: Host::default(),
            replicas: (0..replicas).map(|_| Replica::default()).collect(),
            store: Vec::new(),
            newest_first: false,
            events: Vec::new(),
            stored: BTreeSet::new(),
            excused: BTreeMap::new(),
            hidden: BTreeSet::new(),
            moved: BTreeSet::new(),
            moves: false,
            answers: 0,
            batches: 0,
            down: false,
            is_stuck: false,
            trace: None,
        }
    }

    fn say(&mut self, what: &str, that: &impl Debug) {
        if let Some(trace) = &mut self.trace {
            writeln!(trace, "{what} {that:?}").unwrap();
        }
    }

    fn queries(&self) -> Vec<Query> {
        self.configs[self.config].clone()
    }

    fn definition(&self, name: &str) -> Option<Arc<Definition>> {
        let mut all = self.configs[self.config].iter();
        all.find(|own| own.name == name)
            .map(|own| Arc::clone(&own.definition))
    }

    /// Nothing more is let go of a log whose restart has landed.
    fn restarts(&mut self) {
        let store = &self.store;
        let began = |name: &str, log: &str, since: usize| {
            store[since..]
                .iter()
                .flatten()
                .any(|(key, value)| match (key, value) {
                    (Key::Restart(owner, _), Some(Value::Restart(own))) => {
                        let logs = own.logs.as_ref();
                        let has = logs.is_none_or(|all| all.contains(&*log.to_lowercase()));
                        has && *owner.subscription == *name
                    }
                    _ => false,
                })
        };
        let host = &mut self.host;
        host.unread
            .retain(|(name, log), unread| !began(name, log, unread.since));
        host.held
            .retain(|(name, log), (_, since, _)| !began(name, log, *since));
        for ((name, log), (number, since, kinds)) in &host.held {
            let mut landed = store[*since..].iter().flatten();
            if landed.any(|write| stores(write, name, log, *number)) {
                let events = host.logs.get(log).into_iter().flatten();
                let hidden =
                    events.filter(|own| own.record <= *number && kinds.contains(&own.kind));
                self.hidden.extend(hidden.map(|own| own.id));
            }
        }
    }

    fn act(&mut self, op: &Op) {
        self.say("", op);
        self.restarts();
        match op {
            Op::Log(log, count, kind) => {
                let unread = self.host.unread.iter().filter(|((_, own), _)| own == log);
                let unread: Vec<_> = unread.map(|(_, own)| *own).collect();
                for _ in 0..*count {
                    let own = self.host.logs.entry(log).or_default();
                    let event = Event {
                        id: u32::try_from(self.events.len()).unwrap(),
                        log,
                        record: own.last().map_or(1, |last| last.record + 1),
                        kind: *kind,
                    };
                    own.push(event);
                    self.events.push(event);
                    let has =
                        |own: &&Unread| event.record <= own.number && own.kinds.contains(kind);
                    for own in unread.iter().filter(has) {
                        self.excused.insert(event.id, own.why);
                    }
                }
            }
            Op::Ask(to) => self.ask(*to, None),
            Op::AskDying(to, lands) => self.ask(*to, Some(*lands)),
            Op::Post(to, name, most, leave, goes) => {
                if self.host.runs.contains_key(name) {
                    self.post(*to, name, *most, leave, *goes);
                } else {
                    self.ask(*to, None);
                }
            }
            Op::End(to, name) => {
                if let Some(version) = self.host.ended.get(name).cloned()
                    && let Some(definition) = self.definition(name)
                {
                    let own = &mut self.replicas[*to];
                    let write = own.positions.ended(&sender(), &definition, &version);
                    own.write(write.into_iter().collect());
                }
            }
            Op::Store(at) => {
                for pending in std::mem::take(&mut self.replicas[*at].pending) {
                    self.settle(*at, pending);
                }
            }
            Op::Reboot => {
                for (name, run) in std::mem::take(&mut self.host.runs) {
                    self.host.ended.insert(name, run.version);
                }
            }
            Op::Renumber(log) => self.renumber(log),
            Op::Land(at, most) if !self.down => {
                let landed = self.replicas[*at].land(*most, true, self.newest_first);
                self.store.extend(landed.into_iter().map(Some));
            }
            Op::Read(at) if !self.down => self.read(*at),
            Op::Again(at) if !self.down => {
                let own = &mut self.replicas[*at];
                (own.positions, own.read) = (Positions::default(), 0);
                self.read(*at);
            }
            Op::Land(..) | Op::Read(_) | Op::Again(_) => {}
            Op::Kill(at) => self.replicas[*at] = Replica::default(),
            Op::Moves => self.moves = true,
            Op::NewestFirst => self.newest_first = true,
            Op::Expire(at) => {
                self.now += SignedDuration::from_hours(91 * 24);
                if self.down {
                    return;
                }
                self.land();
                self.read(*at);
                let own = &mut self.replicas[*at];
                let after = SignedDuration::from_hours(90 * 24);
                let writes = own.positions.expire(self.now, after);
                own.write(writes);
            }
            Op::Lose(which) => self.lose(*which),
            Op::Compact => self.compact(),
            Op::Down(down) => self.down = *down,
            Op::Config(to) => self.config = *to % self.configs.len(),
            Op::Wait(secs) => self.now += SignedDuration::from_secs(*secs),
        }
    }

    fn lose(&mut self, which: usize) {
        let mut kept: Vec<Write> = Vec::new();
        for (key, value) in std::mem::take(&mut self.store).into_iter().flatten() {
            kept.retain(|(own, _)| *own != key);
            kept.extend(value.map(|value| (key, Some(value))));
        }
        for unread in self.host.unread.values_mut() {
            unread.since = kept.len().saturating_sub(1);
        }
        if !kept.is_empty() {
            let gone = kept.remove(which % kept.len());
            self.say("  gone", &gone);
            self.forgets(&gone, &kept);
        }
        for ((name, log), (number, since, _)) in &mut self.host.held {
            let mut all = kept.iter();
            let at = all.position(|write| stores(write, name, log, *number));
            *since = at.unwrap_or(kept.len());
        }
        self.store = kept.into_iter().map(Some).collect();
        for own in &mut self.replicas {
            *own = Replica::default();
        }
    }

    /// The record `gone` is no longer in the store, which has `kept`.
    fn forgets(&mut self, gone: &Write, kept: &[Write]) {
        let every = LOGS.map(|log| Arc::from(log.to_lowercase()));
        let (owner, logs, is_known) = match gone {
            (Key::Restart(owner, count), Some(Value::Restart(gone))) => {
                let rests = |(key, _): &Write| match key {
                    Key::Position(own, _, counts) => own == owner && counts.restarts >= *count,
                    Key::Restart(own, other) => own == owner && other > count,
                    _ => false,
                };
                let logs = gone.logs.clone().unwrap_or(every.into());
                (owner, logs, kept.iter().any(rests))
            }
            (Key::Position(owner, query, _), Some(Value::Position(gone))) => {
                let says = |(key, value): &Write| match (key, value) {
                    (Key::Position(own, ..), Some(Value::Position(at))) => {
                        own == owner && at.since > gone.since
                    }
                    (_, Some(Value::Heard(own))) => {
                        let mut all = own.subscriptions.iter();
                        all.any(|(name, known)| {
                            let given = known.given.map(|(_, given)| given);
                            *name == owner.subscription && given == Some(*query)
                        })
                    }
                    _ => false,
                };
                (owner, every.into(), kept.iter().any(says))
            }
            _ => return,
        };
        if is_known {
            return;
        }
        let mut names = self.configs.iter().flatten().map(|own| own.name);
        let name = names.find(|name| **name == *owner.subscription).unwrap();
        for log in LOGS {
            let lower = log.to_lowercase();
            if !logs.contains(&*lower) {
                continue;
            }
            let number = kept.iter().filter_map(|(key, value)| match (key, value) {
                (Key::Position(own, ..), Some(Value::Position(at))) if own == owner => {
                    at.logs.get(&*lower).copied()
                }
                _ => None,
            });
            let number = number.max().unwrap_or(0);
            for own in self.host.logs.get(log).into_iter().flatten() {
                if own.record <= number {
                    self.excused.entry(own.id).or_insert(Excuse::Lost);
                }
            }
            let unread = Unread {
                number,
                kinds: &[0, 1],
                why: Excuse::Lost,
                since: kept.len(),
            };
            self.host.unread.insert((name, log), unread);
        }
    }

    fn read(&mut self, at: usize) {
        let own = &mut self.replicas[at];
        let is_first = own.read == 0;
        for (key, value) in self.store[own.read..].iter().flatten() {
            own.positions.read(key, value.as_ref());
        }
        own.read = self.store.len();
        let mut writes = Vec::new();
        if is_first {
            let waiting = own.waiting.make_contiguous();
            writes = own.positions.read_again(self.now, waiting);
        }
        writes.extend(own.positions.repairs());
        own.write(writes);
    }

    /// Nothing is left of a record under a newer one.
    fn compact(&mut self) {
        let mut newer = HashSet::new();
        for own in self.store.iter_mut().rev() {
            *own = own.take().filter(|(key, _)| newer.insert(key.clone()));
        }
    }

    /// The host asks `to`, which dies once `lands` of the records its answer
    /// rests on are in the store.
    fn ask(&mut self, to: usize, lands: Option<usize>) {
        if self.down {
            return;
        }
        let landed = self.replicas[to].land(usize::MAX, false, self.newest_first);
        self.store.extend(landed.into_iter().map(Some));
        self.read(to);
        let queries = self.queries();
        self.host
            .runs
            .retain(|name, _| queries.iter().any(|own| own.name == *name));
        let mut offers = Vec::new();
        for query in queries {
            let own = &mut self.replicas[to];
            let (given, writes) = own.positions.offer(self.now, &sender(), &query.definition);
            own.write(writes);
            self.say(query.name, &given);
            offers.push((query, given));
        }
        let own = &mut self.replicas[to];
        let landed = own.land(lands.unwrap_or(usize::MAX), false, self.newest_first);
        self.store.extend(landed.into_iter().map(Some));
        if lands.is_some() {
            self.replicas[to] = Replica::default();
            return;
        }
        let own = &mut self.replicas[to];
        let heard = own.positions.heard(self.now, &sender(), None);
        own.write(vec![heard]);
        self.answers += 1;
        for (query, given) in &offers {
            self.moves_kinds(query, given);
        }
        for (query, _) in &offers {
            self.host.had.insert(query.name, query.clone());
        }
        for (query, given) in offers {
            let running = self.host.runs.get(query.name);
            if running.is_some_and(|run| run.version == given.version) {
                let moves = self.moves;
                let run = self.host.runs.get_mut(query.name).unwrap();
                run.answer = if moves { self.answers } else { run.answer };
                continue;
            }
            if let Some(old) = running {
                self.host.ended.insert(query.name, old.version.clone());
            }
            self.begin(query, given);
        }
    }

    /// `query` is given out, perhaps with kinds another subscription had.
    fn moves_kinds(&mut self, query: &Query, given: &Given) {
        let Start::After(bookmark) = &given.start else {
            return;
        };
        let host = &self.host;
        for (log, all) in &host.logs {
            let Some(place) = bookmark.logs.get(*log) else {
                continue;
            };
            let number = place.record.saturating_sub(u64::from(!place.is_current));
            let is_moved = |event: &&Event| {
                let mut had = host.had.values().filter(|own| own.takes(event));
                had.any(|own| {
                    // Once a replica knows, it isn't the gap this excuse is for.
                    let unknown = host.renumbered.get(&(own.name, *log));
                    own.name != query.name && unknown == Some(&Excuse::Past)
                })
            };
            let passed = all.iter().filter(|own| own.record <= number);
            let passed = passed.filter(|own| query.takes(own)).filter(is_moved);
            self.moved.extend(passed.map(|own| own.id));
        }
    }

    /// The host starts `query` where it's told to.
    fn begin(&mut self, query: Query, given: Given) {
        let mut at = BTreeMap::new();
        for (log, _) in &query.selects {
            let newest = self.host.logs.get(log).and_then(|own| own.last());
            let newest = newest.map_or(0, |own| own.record);
            let from = match &given.start {
                Start::Earliest => 0,
                Start::After(bookmark) => match bookmark.logs.get(*log) {
                    Some(place) => place.record.saturating_sub(u64::from(!place.is_current)),
                    None => newest,
                },
            };
            at.insert(*log, from.min(newest));
        }
        let run = Run {
            version: given.version,
            answer: self.answers,
            at,
            owed: Vec::new(),
            marks: BTreeMap::new(),
            again: None,
            waits: None,
            query,
        };
        self.host.runs.insert(run.query.name, run);
    }

    fn renumber(&mut self, log: &'static str) {
        let Some(events) = self.host.logs.get_mut(log) else {
            return;
        };
        let had = |id: &u32| self.stored.contains(id) || self.host.acked.contains(id);
        let unsent = events.iter().map(|own| own.id).filter(|id| !had(id));
        for id in unsent {
            self.excused.entry(id).or_insert(Excuse::Unsent);
        }
        events.clear();
        self.host.unread.retain(|(_, own), _| *own != log);
        self.host.held.retain(|(_, own), _| *own != log);
        for (name, run) in &self.host.runs {
            let held = self.replicas.iter().filter_map(|own| {
                let live = &own.positions.place(&sender(), name)?.live;
                let live = live.get(&run.version)?;
                let held = live.held.get(&*log.to_lowercase())?;
                (live.run == run.answer.to_string()).then_some(held.number)
            });
            if let Some(number) = held.max() {
                let since = self.store.len();
                let held = (number, since, run.query.kinds(log));
                self.host.held.insert((*name, log), held);
            }
        }
        for config in &self.configs {
            let names = config.iter().map(|query| ((query.name, log), Excuse::Past));
            self.host.renumbered.extend(names);
        }
        for own in &mut self.replicas {
            for pending in &mut own.pending {
                pending.firsts.retain(|own| own.log != log);
            }
        }
        for run in self.host.runs.values_mut() {
            for own in [&mut run.at, &mut run.marks] {
                own.entry(log).and_modify(|at| *at = 0);
            }
            run.owed.retain(|own| own.log != log);
            if let Some(again) = &mut run.again {
                again.retain(|own| own.log != log);
            }
        }
    }

    /// The next batch of `run`, and the run once it's acked.
    fn batch(&self, run: &Run, most: usize, leave: &[Left]) -> (Vec<Event>, Run) {
        let mut next = run.clone();
        if let Some(again) = &run.again {
            next.again = None;
            return (again.clone(), next);
        }
        let mut new: Vec<Event> = Vec::new();
        for (log, at) in &run.at {
            let events = self.host.logs.get(log).into_iter().flatten();
            let ahead = events.filter(|own| own.record > *at && run.query.takes(own));
            new.extend(ahead.copied());
        }
        new.sort_by_key(|own| own.id);
        new.truncate(most.saturating_sub(run.owed.len()));
        for event in &new {
            next.at.insert(event.log, event.record);
        }
        let (left, sent): (Vec<_>, Vec<_>) = new
            .into_iter()
            .partition(|own| leave.contains(&(own.log, own.record)));
        next.marks.clone_from(&next.at);
        if sent.is_empty() {
            // One of left-out records alone has its own newest.
            let owed = run.owed.iter().map(|own| (own.log, own.record));
            next.marks.extend(owed);
        }
        next.owed = left;
        let mut events = run.owed.clone();
        events.extend(sent);
        (events, next)
    }

    fn post(&mut self, to: usize, name: &'static str, most: usize, leave: &[Left], goes: Goes) {
        let run = self.host.runs[name].clone();
        if run.waits.is_some() {
            self.drops(name);
            return;
        }
        self.batches += 1;
        let ticket = self.batches;
        let (events, next) = self.batch(&run, most, leave);
        let ids =
            |all: &[Event]| -> Vec<_> { all.iter().map(|own| (own.log, own.record)).collect() };
        if self.trace.is_some() {
            self.say("  sends", &ids(&events));
            self.say("  owes", &ids(&next.owed));
        }
        let own = &mut self.replicas[to];
        if !own.positions.takes(self.now, &sender(), name, &run.version) {
            self.drops(name);
            return;
        }
        let subscription: Arc<str> = name.into();
        let heard = own
            .positions
            .heard(self.now, &sender(), Some(&subscription));
        own.write(vec![heard]);
        if events.is_empty() {
            return;
        }
        let last = events.last().unwrap().log;
        let places = next
            .marks
            .iter()
            .filter(|(_, at)| **at > 0)
            .map(|(log, at)| {
                let is_current = *log == last;
                let record = at + u64::from(!is_current);
                (log.to_lowercase(), Mark { record, is_current })
            });
        let batch = Batch {
            sender: sender(),
            subscription,
            version: run.version.clone(),
            run: run.answer.to_string(),
            bookmark: Some(Bookmark {
                logs: places.collect(),
            }),
            events: events.iter().map(|own| own.seen()).collect(),
        };
        if !self.down {
            self.read(to);
        }
        let firsts = self.firsts(to, &batch, &events, &run.query);
        let own = &mut self.replicas[to];
        let (known, writes) = own.positions.came(self.now, &batch);
        own.write(writes);
        let new = events.iter().zip(known).filter(|(_, known)| !known);
        let new: Vec<u32> = new.map(|(own, _)| own.id).collect();
        let reach = |count: usize| new.iter().copied().take(count);
        match goes {
            Goes::Ack | Goes::Waits(_) => {
                let pending = Pending {
                    batch,
                    events,
                    new,
                    refused: false,
                    seen: goes == Goes::Waits(true),
                    ticket,
                    firsts,
                };
                let waits = Some(ticket);
                self.host.runs.insert(name, Run { waits, ..next });
                if goes == Goes::Ack {
                    self.settle(to, pending);
                } else {
                    self.replicas[to].pending.push(pending);
                }
            }
            Goes::Unheard | Goes::Resent => {
                self.stored.extend(new);
                self.confirmed(to, &batch, false);
                self.takes_in(name, &firsts);
                if goes == Goes::Resent {
                    let again = Some(events);
                    self.host.runs.insert(name, Run { again, ..next });
                } else {
                    self.drops(name);
                }
            }
            Goes::Refused(count) => {
                self.stored.extend(reach(count));
                self.refuse(to, &batch);
                self.takes_in(name, &firsts);
                self.drops(name);
            }
            Goes::Late => {
                self.refuse(to, &batch);
                self.takes_in(name, &firsts);
                self.replicas[to].pending.push(Pending {
                    batch,
                    events,
                    new,
                    refused: true,
                    seen: true,
                    ticket,
                    firsts,
                });
                self.drops(name);
            }
            Goes::Closed => {
                self.stored.extend(new);
                self.confirmed(to, &batch, true);
                self.takes_in(name, &firsts);
                self.drops(name);
            }
            Goes::Dies(count) => {
                self.stored.extend(reach(count));
                self.replicas[to] = Replica::default();
                self.drops(name);
            }
        }
    }

    /// Every event of `pending` is stored at last.
    fn settle(&mut self, at: usize, pending: Pending) {
        let Pending {
            batch,
            events,
            new,
            refused,
            seen,
            ticket,
            firsts,
        } = pending;
        self.stored.extend(new);
        let mut runs = self.host.runs.iter();
        let waits = runs.find(|(_, run)| run.waits == Some(ticket) && !refused);
        let Some((&name, _)) = waits else {
            self.confirmed(at, &batch, refused || seen);
            let mut names = self.configs.iter().flatten().map(|own| own.name);
            let name = names.find(|name| **name == *batch.subscription).unwrap();
            self.takes_in(name, &firsts);
            return;
        };
        let heard = self.confirmed(at, &batch, false);
        self.takes_in(name, &firsts);
        if !heard {
            self.drops(name);
            return;
        }
        self.host.acked.extend(events.iter().map(|own| own.id));
        self.host.runs.get_mut(name).unwrap().waits = None;
    }

    /// The highest number for `log` that `replica` hasn't seen, because it was
    /// never read, waits for the store or comes with a batch another replica hasn't
    /// confirmed yet. A log that began again below it goes unnoticed.
    fn unseen(&self, replica: usize, name: &str, log: &str) -> u64 {
        let of = |(key, value): &Write| match (key, value) {
            (Key::Position(owner, ..), Some(Value::Position(own)))
                if *owner.subscription == *name =>
            {
                own.logs.get(&*log.to_lowercase()).copied()
            }
            _ => None,
        };
        let unread = self.store[self.replicas[replica].read..].iter().flatten();
        let others = self.replicas.iter().enumerate();
        let others = others.filter(|(at, _)| *at != replica);
        let waiting = others.clone().flat_map(|(_, own)| &own.waiting);
        let coming = others.flat_map(|(_, own)| {
            let pending = own.pending.iter().filter(|pending| {
                !pending.refused && !pending.seen && *pending.batch.subscription == *name
            });
            pending.filter_map(|pending| {
                let live = &own.positions.place(&sender(), name)?.live;
                let live = live.get(&pending.batch.version)?;
                let is_run = live.run == pending.batch.run;
                let held = live.held.get(&*log.to_lowercase()).filter(|_| is_run);
                held.map(|held| held.number)
            })
        });
        let stored = unread.chain(waiting).filter_map(of);
        stored.chain(coming).max().unwrap_or(0)
    }

    /// The first event in `batch` of each log whose numbers started again since the
    /// last one.
    fn firsts(&self, replica: usize, batch: &Batch, events: &[Event], query: &Query) -> Vec<First> {
        let name = &*batch.subscription;
        let renumbered = self.host.renumbered.keys().filter(|(own, _)| *own == name);
        let firsts = renumbered.filter_map(|(_, log)| {
            let own = events.iter().filter(|own| own.log == *log);
            let place = self.replicas[replica].positions.place(&sender(), name)?;
            let given = place.positions.get(&place.given(&batch.version)?)?;
            Some(First {
                log,
                record: own.map(|own| own.record).min()?,
                known: *given.logs.get(&*log.to_lowercase())?,
                unseen: self.unseen(replica, name, log),
                kinds: query.kinds(log),
            })
        });
        firsts.collect()
    }

    /// A replica has taken in `firsts`. It can tell a log began again only by a
    /// number below the one it knows, so what a higher first number skips is let
    /// go.
    fn takes_in(&mut self, name: &'static str, firsts: &[First]) {
        let restarts = |(key, _): &Write| matches!(key, Key::Restart(owner, _) if *owner.subscription == *name);
        let mut waiting = self.replicas.iter().flat_map(|own| &own.waiting);
        let waits = waiting.any(restarts);
        for first in firsts {
            let key = (name, first.log);
            let Some(why) = self.host.renumbered.remove(&key) else {
                continue;
            };
            if first.record < first.known {
                // Until the restart lands, no other replica knows of it.
                if waits {
                    self.host.renumbered.insert(key, Excuse::OnItsWay);
                }
                continue;
            }
            let all = self.host.logs[first.log].iter();
            for own in all.filter(|own| first.kinds.contains(&own.kind)) {
                if own.record < first.record || own.record == first.known {
                    self.excused.entry(own.id).or_insert(why);
                } else if own.record <= first.unseen {
                    self.excused.entry(own.id).or_insert(Excuse::OnItsWay);
                }
            }
            let unread = Unread {
                number: first.unseen,
                kinds: first.kinds,
                why: Excuse::Unread,
                since: self.store.len(),
            };
            self.host.unread.insert(key, unread);
        }
    }

    fn refuse(&mut self, at: usize, batch: &Batch) {
        let own = &mut self.replicas[at];
        let write = own.positions.refused(batch);
        own.write(write.into_iter().collect());
    }

    /// Whether the host may hear that `batch` is confirmed.
    fn confirmed(&mut self, at: usize, batch: &Batch, late: bool) -> bool {
        let own = &mut self.replicas[at];
        let settled = own.positions.confirmed(self.now, batch.clone(), late);
        for (key, value) in &settled.writes {
            if let Some(trace) = &mut self.trace {
                writeln!(trace, "  writes {key:?} {value:?}").unwrap();
            }
        }
        own.write(settled.writes);
        if !settled.waits {
            return true;
        }
        // The answer waits for a restart to land, and it is behind the others.
        if !self.down {
            let landed = own.land(usize::MAX, true, self.newest_first);
            self.store.extend(landed.into_iter().map(Some));
        }
        !self.down
    }

    /// The host gives a subscription up, and asks again before it sends more.
    fn drops(&mut self, name: &'static str) {
        if let Some(run) = self.host.runs.remove(name) {
            self.host.ended.insert(name, run.version);
        }
    }

    /// Everything the host still holds goes, with nothing in the way.
    fn drain(&mut self) {
        let mut quiet = 0;
        for turn in 0..400 {
            let to = turn % self.replicas.len();
            self.act(&Op::Ask(to));
            self.land();
            // A host whose log has begun again says nothing until its next event.
            if turn == 0 {
                for log in LOGS {
                    self.act(&Op::Log(log, 1, 0));
                    self.act(&Op::Log(log, 1, 1));
                }
            }
            for query in self.queries() {
                self.act(&Op::Post(to, query.name, FULL, Vec::new(), Goes::Ack));
                self.land();
            }
            self.act(&Op::Wait(60));
            let sent = |run: &Run| run.waits.is_none() && self.batch(run, FULL, &[]).0.is_empty();
            let done = self.host.runs.len() == self.queries().len();
            quiet = if done && self.host.runs.values().all(sent) {
                quiet + 1
            } else {
                0
            };
            if quiet == 2 {
                return;
            }
        }
        self.is_stuck = true;
    }

    fn land(&mut self) {
        for own in &mut self.replicas {
            let landed = own.land(usize::MAX, true, self.newest_first);
            self.store.extend(landed.into_iter().map(Some));
        }
    }

    /// Why the design lets an event go, if it does.
    fn excuse(&self, id: u32) -> Option<Excuse> {
        let held = self.hidden.contains(&id).then_some(Excuse::Held);
        let moved = self.moved.contains(&id).then_some(Excuse::Moved);
        self.excused.get(&id).copied().or(held).or(moved)
    }

    /// The events no destination has.
    fn gone(&self) -> impl Iterator<Item = &Event> {
        let all = self.events.iter();
        all.filter(|own| !self.stored.contains(&own.id))
    }

    /// The events no destination has, that the design doesn't excuse. All of them
    /// for a host that goes round for ever.
    fn lost(&self) -> Vec<Event> {
        if self.is_stuck {
            return self.events.clone();
        }
        let lost = self.gone().filter(|own| self.excuse(own.id).is_none());
        lost.copied().collect()
    }

    /// The events no destination has, that the design does excuse.
    fn missed(&self) -> Vec<(u32, Excuse)> {
        let missed = self.gone();
        missed
            .filter_map(|own| Some((own.id, self.excuse(own.id)?)))
            .collect()
    }

    /// The number stored for `log`, as a replica that has read it all sees it.
    fn number(&self, name: &str, log: &str) -> u64 {
        let mut positions = Positions::default();
        for (key, value) in self.store.iter().flatten() {
            positions.read(key, value.as_ref());
        }
        let host = positions.hosts.entry(sender()).or_default();
        let definition = self.definition(name).unwrap();
        start(host, None, &definition)[&log.to_lowercase().into()]
    }

    /// The number `replica` holds for `log`.
    fn held(&self, replica: usize, name: &str, log: &str) -> Option<u64> {
        let place = self.replicas[replica].positions.place(&sender(), name)?;
        let run = self.host.runs.get(name)?;
        place
            .live
            .get(&run.version)?
            .held
            .get(&*log.to_lowercase())
            .map(|own| own.number)
    }
}

/// What `ops` leave behind once the host has sent all it holds, started again
/// and sent all it's asked for.
fn after_all(configs: &[Vec<Query>], replicas: usize, ops: &[Op], loud: bool) -> World {
    let mut world = World::new(configs.to_vec(), replicas);
    world.trace = loud.then(String::new);
    for op in ops {
        world.act(op);
    }
    world.act(&Op::Down(false));
    world.drain();
    // A log that began again within the hour waits for it.
    world.act(&Op::Wait(3700));
    world.act(&Op::Reboot);
    world.drain();
    world
}

fn loses_nothing(name: &str, configs: &[Vec<Query>], replicas: usize, ops: &[Op]) -> World {
    outcome(name, configs, replicas, ops).unwrap_or_else(|lost| panic!("{lost}"))
}

/// What `ops` leave behind, or the fewest of them that lose an event.
fn outcome(
    name: &str,
    configs: &[Vec<Query>],
    replicas: usize,
    ops: &[Op],
) -> Result<World, String> {
    let loses = |ops: &[Op]| !after_all(configs, replicas, ops, false).lost().is_empty();
    let world = after_all(configs, replicas, ops, false);
    if world.lost().is_empty() {
        return Ok(world);
    }
    let mut fewest = ops.to_vec();
    let mut at = fewest.len();
    while at > 0 {
        at -= 1;
        let gone = fewest.remove(at);
        if loses(&fewest) {
            at = fewest.len().min(at + 1);
        } else {
            fewest.insert(at, gone);
        }
    }
    let world = after_all(configs, replicas, &fewest, true);
    let (lost, trace) = (world.lost(), world.trace.unwrap());
    let steps: Vec<_> = fewest.iter().map(|op| format!("{op:?}")).collect();
    let steps = steps.join("\n");
    let how = if world.is_stuck {
        "never ends"
    } else {
        "loses"
    };
    Err(format!("{name} {how} {lost:?}\n{steps}\n{trace}"))
}

/// Run `script` with a kill after every step, or none, and the messages after it
/// at any replica, with every write landed at once, or one of them, or none.
fn torture(name: &str, configs: &[Vec<Query>], script: &[Op]) {
    for (cut, kill) in (0..script.len()).flat_map(|cut| [(cut, false), (cut, true)]) {
        for (next, rest) in (0..9).map(|route| (route / 3, route % 3)) {
            for landed in [0, 1, usize::MAX] {
                let mut ops = Vec::new();
                let mut after = [next, rest].into_iter();
                for (step, op) in script.iter().enumerate() {
                    let mut op = op.clone();
                    if let Op::Ask(to) | Op::Post(to, ..) | Op::End(to, _) = &mut op
                        && step > cut
                    {
                        *to = after.next().unwrap_or(rest);
                    }
                    ops.push(op);
                    if kill && step == cut {
                        ops.push(Op::Kill(0));
                    }
                    ops.extend((0..3).map(|at| Op::Land(at, landed)));
                    ops.extend((0..3).map(Op::Read));
                }
                loses_nothing(name, configs, 3, &ops);
                ops.extend([Op::Kill(0), Op::Kill(1), Op::Kill(2), Op::Reboot]);
                loses_nothing(name, configs, 3, &ops);
            }
        }
    }
}

/// Run each of `jobs` on one of a few threads.
fn share<T: Send>(jobs: impl Iterator<Item = T> + Send, run: impl Fn(T) + Sync) {
    let jobs = std::sync::Mutex::new(jobs);
    let threads = std::thread::available_parallelism().map_or(1, |all| all.get().min(8));
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let job = jobs.lock().unwrap().next();
                    let Some(job) = job else { return };
                    run(job);
                }
            });
        }
    });
}

/// `records` of both logs.
fn both(records: &[u64]) -> Vec<Left> {
    let left = records.iter().flat_map(|own| LOGS.map(|log| (log, *own)));
    left.collect()
}

/// To the first replica, all it can hold, with `leave` left out.
fn send(leave: &[u64], goes: Goes) -> Op {
    Op::Post(0, "windows", FULL, both(leave), goes)
}

fn log(count: usize) -> Op {
    Op::Log(SECURITY, count, 0)
}

/// Batch A of ten records with 5 left out, and B with 5 first and 15 left out.
fn two_batches(b: Goes) -> Vec<Op> {
    vec![
        log(10),
        Op::Ask(0),
        send(&[5], Goes::Ack),
        log(10),
        send(&[15], b),
    ]
}

fn after(mut start: Vec<Op>, more: &[Op]) -> Vec<Op> {
    start.extend_from_slice(more);
    start
}

/// One row of the state table: what's stored and what's held once it has run
/// with every write landed and every message at one replica.
struct Row {
    name: &'static str,
    script: Vec<Op>,
    stored: u64,
    held: Option<u64>,
}

#[expect(clippy::too_many_lines, reason = "one table")]
fn table() -> Vec<Row> {
    let two = |goes| two_batches(goes);
    let row = |name, script, stored, held| Row {
        name,
        script,
        stored,
        held,
    };
    let c = |goes| [log(10), send(&[], goes)];
    let silent = [Op::Ask(0), Op::Wait(601), Op::Ask(0)];
    // The host drops B without a word and sends its records again.
    let changes = [
        Op::Config(1),
        Op::Ask(0),
        Op::Store(0),
        send(&[15], Goes::Ack),
    ];
    vec![
        row("1 B not all confirmed", two(Goes::Dies(3)), 0, None),
        row("2 B confirmed", two(Goes::Ack), 10, Some(20)),
        row(
            "3 C confirmed",
            after(two(Goes::Ack), &c(Goes::Ack)),
            20,
            Some(30),
        ),
        row(
            "4 the log goes quiet",
            after(
                two(Goes::Ack),
                &[
                    Op::Log(SYSTEM, 5, 0),
                    send(&[], Goes::Ack),
                    send(&[], Goes::Ack),
                ],
            ),
            10,
            // 15 came with them, and nothing past 20.
            Some(20),
        ),
        row(
            "5 B refused",
            after(two(Goes::Refused(3)), &[Op::End(0, "windows"), Op::Ask(0)]),
            0,
            None,
        ),
        row(
            "5 B gets no answer",
            after(two(Goes::Closed), &[Op::End(0, "windows"), Op::Ask(0)]),
            0,
            None,
        ),
        row(
            "6 the host goes silent",
            after(two(Goes::Refused(0)), &silent),
            0,
            None,
        ),
        row(
            "7 B confirmed after its refusal",
            after(two(Goes::Late), &[Op::Store(0), Op::Ask(0)]),
            0,
            None,
        ),
        row(
            "7 B refused, asked for and then confirmed",
            after(
                two(Goes::Late),
                &[Op::Ask(0), Op::Store(0), send(&[15], Goes::Ack)],
            ),
            0,
            Some(20),
        ),
        row(
            "8 the host starts again while b is held",
            after(
                two(Goes::Ack),
                &[Op::Reboot, Op::Ask(0), log(5), send(&[15], Goes::Ack)],
            ),
            10,
            Some(25),
        ),
        row(
            "8 it says it ended the version it goes on with",
            after(
                two(Goes::Ack),
                &[
                    Op::Reboot,
                    Op::End(0, "windows"),
                    Op::Ask(0),
                    log(5),
                    send(&[15], Goes::Ack),
                ],
            ),
            10,
            Some(25),
        ),
        row(
            "8 it says so once it goes on",
            after(
                two(Goes::Ack),
                &[
                    Op::Reboot,
                    Op::Ask(0),
                    Op::End(0, "windows"),
                    log(5),
                    send(&[15], Goes::Ack),
                    Op::Ask(0),
                    send(&[15], Goes::Ack),
                ],
            ),
            10,
            Some(25),
        ),
        row(
            "9 C confirmed after the host started again",
            after(
                two(Goes::Ack),
                &[
                    log(10),
                    send(&[25], Goes::Closed),
                    Op::Ask(0),
                    send(&[15], Goes::Ack),
                ],
            ),
            10,
            Some(30),
        ),
        row(
            "10 another replica stored past b",
            after(
                two(Goes::Ack),
                &[
                    log(10),
                    Op::Post(1, "windows", FULL, both(&[25]), Goes::Ack),
                    log(10),
                    Op::Post(1, "windows", FULL, both(&[35]), Goes::Ack),
                    log(10),
                    send(&[45], Goes::Ack),
                ],
            ),
            30,
            Some(50),
        ),
        row(
            "17 the version changes while B waits and its connection closes",
            after(two(Goes::Waits(true)), &changes),
            0,
            Some(20),
        ),
        row(
            "17 the same with nobody told that it closed",
            after(two(Goes::Waits(false)), &changes),
            0,
            Some(20),
        ),
        row(
            "12 the version before is given out again",
            after(
                two(Goes::Ack),
                &[
                    Op::Config(1),
                    Op::Ask(0),
                    Op::Config(0),
                    Op::Ask(0),
                    log(10),
                    send(&[25], Goes::Ack),
                    log(10),
                    send(&[], Goes::Ack),
                ],
            ),
            30,
            Some(40),
        ),
        row(
            "16 a batch comes again once it's confirmed",
            after(
                two(Goes::Ack),
                &[log(10), send(&[25], Goes::Resent), send(&[], Goes::Ack)],
            ),
            20,
            Some(30),
        ),
    ]
}

/// The same with the numbers of a log beginning again.
fn renumbered() -> Vec<Row> {
    let row = |name, more: &[Op], stored, held| Row {
        name,
        script: after(two_batches(Goes::Ack), more),
        stored,
        held,
    };
    vec![
        row(
            "13 the numbers begin again",
            &[
                send(&[], Goes::Ack),
                Op::Renumber(SECURITY),
                log(4),
                send(&[], Goes::Ack),
            ],
            0,
            None,
        ),
        row(
            "14 they begin again while the host is off",
            &[
                send(&[], Goes::Ack),
                Op::Reboot,
                Op::Renumber(SECURITY),
                log(4),
                Op::Ask(0),
                log(1),
                send(&[], Goes::Ack),
            ],
            0,
            None,
        ),
        row(
            "a new event has the number of one confirmed late",
            &[
                log(5),
                send(&[], Goes::Late),
                Op::Store(0),
                Op::Renumber(SECURITY),
                log(25),
                Op::Ask(0),
                send(&[], Goes::Ack),
            ],
            10,
            Some(25),
        ),
    ]
}

#[test]
fn each_row_stores_and_holds_what_the_table_says() {
    for Row {
        name,
        script,
        stored,
        held,
    } in table().into_iter().chain(renumbered())
    {
        let mut world = World::new(one(), 3);
        world.trace = Some(String::new());
        for op in &script {
            world.act(op);
            (0..3).for_each(|at| world.act(&Op::Land(at, usize::MAX)));
            (0..3).for_each(|at| world.act(&Op::Read(at)));
        }
        let got = (
            world.number("windows", SECURITY),
            world.held(0, "windows", SECURITY),
        );
        assert_eq!(got, (stored, held), "{name}\n{}", world.trace.unwrap());
    }
}

#[test]
fn no_row_loses_an_event_whatever_dies() {
    let rows = table().into_iter().chain(renumbered());
    share(rows, |row| torture(row.name, &one(), &row.script));
}

fn part(name: &'static str, leave: &[u64]) -> Op {
    Op::Post(0, name, FULL, both(leave), Goes::Ack)
}

/// Two subscriptions part way through one log.
fn before() -> Vec<Op> {
    vec![
        Op::Log(SECURITY, 6, 0),
        Op::Log(SECURITY, 6, 1),
        Op::Ask(0),
        part("urgent", &[3]),
        part("windows", &[9]),
        Op::Log(SECURITY, 6, 0),
        Op::Log(SECURITY, 6, 1),
        part("urgent", &[]),
    ]
}

/// The same, then one takes the other's events.
fn changed() -> Vec<Op> {
    let changed = [
        Op::Config(1),
        Op::Ask(0),
        part("urgent", &[]),
        Op::Log(SECURITY, 3, 1),
        part("urgent", &[]),
    ];
    after(before(), &changed)
}

/// Rows 11 and 12, and the hard cases beside them.
#[test]
fn an_event_that_moves_between_queries_is_not_lost() {
    let back = [Op::Config(0), Op::Ask(0), part("windows", &[])];
    let swapped = [Op::Config(2), Op::Ask(0), part("windows", &[])];
    torture("11 the query changed", &moved(), &changed());
    torture("12 rolled back", &moved(), &after(changed(), &back));
    torture(
        "11 two queries changed",
        &moved(),
        &after(before(), &swapped),
    );
}

/// The one loss the rules rest on Windows for.
#[test]
fn a_record_left_out_of_two_batches_running_is_the_one_lost() {
    let mut world = World::new(one(), 1);
    for op in [log(10), Op::Ask(0), send(&[5], Goes::Ack), log(10)] {
        world.act(&op);
    }
    // 5 stays out of B as well.
    let run = world.host.runs.get_mut("windows").unwrap();
    let owed = std::mem::take(&mut run.owed);
    world.act(&send(&[], Goes::Ack));
    world.act(&Op::Land(0, 1));
    world.act(&Op::Reboot);
    world.drain();
    assert_eq!(world.lost(), owed);
}

/// A whole number below `sides`.
fn roll(rng: &mut TestRng, sides: usize) -> usize {
    rng.next_u32() as usize % sides
}

/// One step a host, a replica or an operator could take next. `loses` lets the
/// store lose a record.
fn pick(world: &World, rng: &mut TestRng, loses: bool) -> Op {
    let replicas = world.replicas.len();
    let to = roll(rng, replicas);
    let queries = world.queries();
    let name = queries[roll(rng, queries.len())].name;
    match roll(rng, 100) {
        0..25 => {
            let log = LOGS[roll(rng, LOGS.len())];
            Op::Log(log, 1 + roll(rng, 90), u8::from(roll(rng, 2) == 0))
        }
        25..31 => Op::Ask(to),
        31 => Op::AskDying(to, roll(rng, 4)),
        32..64 => {
            let goes = match roll(rng, 20) {
                0 => Goes::Refused(roll(rng, FULL)),
                1 => Goes::Late,
                2 => Goes::Closed,
                3 => Goes::Unheard,
                4 => Goes::Resent,
                5 => Goes::Dies(roll(rng, FULL + 1)),
                6 | 7 => Goes::Waits(roll(rng, 2) == 0),
                _ => Goes::Ack,
            };
            // How many events fill a batch depends on their size.
            let most = FULL - roll(rng, FULL - LEFT_OUT);
            let mut leave = Vec::new();
            if let Some(run) = world.host.runs.get(name).filter(|run| run.again.is_none()) {
                let (all, _) = world.batch(run, usize::MAX, &[]);
                let (events, _) = world.batch(run, most, &[]);
                let new = &events[run.owed.len().min(events.len())..];
                // A batch that isn't full leaves nothing out.
                if all.len() > events.len() && !new.is_empty() {
                    let many = roll(rng, LEFT_OUT + 1);
                    let picked = (0..many).map(|_| new[roll(rng, new.len())]);
                    let picked = picked.map(|own| (own.log, own.record));
                    leave.extend(picked);
                }
            }
            Op::Post(to, name, most, leave, goes)
        }
        64..67 => Op::End(to, name),
        67..70 => Op::Store(to),
        70..73 => Op::Reboot,
        73 => Op::Renumber(LOGS[roll(rng, LOGS.len())]),
        74..88 => Op::Land(to, 1 + roll(rng, 3)),
        88..91 => Op::Read(to),
        91 => Op::Again(to),
        92 => Op::Compact,
        93 => Op::Kill(to),
        94 => Op::Down(!world.down),
        95 => Op::Config(roll(rng, world.configs.len())),
        96 if loses => Op::Lose(roll(rng, 20)),
        97 => match roll(rng, 4) {
            0 => Op::Expire(to),
            _ => Op::Wait(25 * 3600),
        },
        _ => Op::Wait(1 + roll(rng, 1200) as i64),
    }
}

/// Runs of steps picked at random, each from a seed it prints when it fails, and
/// the rest go on.
fn wander(seeds: std::ops::Range<u64>) {
    let excused = std::sync::Mutex::new(BTreeMap::new());
    let failed = std::sync::Mutex::new(Vec::new());
    share(seeds.clone(), |seed| {
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&seed.to_be_bytes());
        let mut rng = TestRng::from_seed(RngAlgorithm::ChaCha, &bytes);
        let configs = if seed % 2 == 0 { one() } else { moved() };
        let replicas = if seed % 5 == 0 { 1 } else { 3 };
        let loses = seed % 3 == 0;
        let mut world = World::new(configs.clone(), replicas);
        let mut ops = Vec::new();
        if roll(&mut rng, 4) == 0 {
            ops.push(Op::Moves);
        }
        for op in &ops {
            world.act(op);
        }
        for _ in 0..10 + roll(&mut rng, 70) {
            // More than one lost record is a store nobody can rest on.
            let loses = loses && !ops.iter().any(|op| matches!(op, Op::Lose(_)));
            let op = pick(&world, &mut rng, loses);
            world.act(&op);
            ops.push(op);
        }
        if roll(&mut rng, 2) == 0 {
            ops.extend((0..replicas).map(Op::Kill));
        }
        ops.push(Op::Reboot);
        let world = match outcome(&format!("seed {seed}"), &configs, replicas, &ops) {
            Ok(world) => world,
            Err(lost) => return failed.lock().unwrap().push(lost),
        };
        let kinds: BTreeSet<_> = world.missed().into_iter().map(|(_, why)| why).collect();
        let mut excused = excused.lock().unwrap();
        for why in kinds {
            *excused.entry(why).or_insert(0_u64) += 1;
        }
    });
    let (failed, excused) = (failed.into_inner(), excused.into_inner());
    let (failed, excused) = (failed.unwrap(), excused.unwrap());
    println!(
        "seeds {seeds:?}: {} ran, {} lost an event, and this many had one excused: {excused:?}",
        seeds.end - seeds.start,
        failed.len(),
    );
    assert!(failed.is_empty(), "{}", failed.join("\n\n"));
}

#[test]
fn no_random_run_loses_an_event() {
    wander(0..10_000);
}

#[test]
#[ignore = "minutes of random runs"]
fn no_long_random_run_loses_an_event() {
    let from = std::env::var("WEC_SEEDS_FROM").map_or(1_000_000, |from| from.parse().unwrap());
    let count = std::env::var("WEC_SEEDS").map_or(100_000, |count| count.parse().unwrap());
    wander(from..from + count);
}

/// The first three seeds that lost an event, a step each.
#[test]
fn a_log_renumbered_again_a_rollback_and_a_lost_position_lose_nothing() {
    let post = |to, name, most, leave: &[u64], goes| Op::Post(to, name, most, both(leave), goes);
    let ack = |to, name, most, leave: &[u64]| post(to, name, most, leave, Goes::Ack);
    let system = |count| Op::Log(SYSTEM, count, 1);
    let cases = [
        (
            "1009825 a log whose numbers started again twice within the hour",
            1,
            vec![
                Op::Ask(0),
                log(62),
                ack(
                    0,
                    "urgent",
                    56,
                    &[23, 55, 25, 17, 39, 28, 4, 11, 29, 12, 36, 14],
                ),
                ack(0, "urgent", 49, &[]),
                Op::Renumber(SECURITY),
                log(16),
                ack(0, "urgent", 45, &[]),
                log(52),
                Op::Ask(0),
                ack(
                    0,
                    "urgent",
                    58,
                    &[
                        37, 30, 15, 40, 8, 12, 50, 39, 38, 41, 13, 52, 32, 27, 14, 6, 19, 43, 57,
                        22, 10, 17, 7, 34, 42,
                    ],
                ),
                ack(
                    0,
                    "urgent",
                    58,
                    &[87, 83, 88, 86, 85, 66, 79, 62, 76, 75, 72, 63, 78],
                ),
                Op::Renumber(SECURITY),
                log(73),
                ack(
                    0,
                    "urgent",
                    46,
                    &[
                        9, 1, 33, 17, 30, 21, 16, 19, 44, 4, 12, 36, 24, 3, 6, 42, 34, 20,
                    ],
                ),
                Op::Land(0, 2),
                post(0, "urgent", 52, &[], Goes::Waits(false)),
                Op::Kill(0),
            ],
        ),
        (
            "1065331 rolled back past a log whose numbers started again",
            3,
            vec![
                system(35),
                post(0, "urgent", 58, &[], Goes::Closed),
                Op::Config(1),
                post(1, "urgent", 45, &[], Goes::Unheard),
                post(1, "urgent", 52, &[], Goes::Late),
                ack(1, "windows", 50, &[]),
                system(88),
                ack(1, "windows", 51, &[47, 46, 80, 71, 77, 67, 45, 74, 86, 59]),
                Op::Reboot,
                ack(1, "urgent", 50, &[]),
                Op::Log(SECURITY, 57, 1),
                Op::Config(0),
                Op::Renumber(SYSTEM),
                system(65),
                Op::Ask(2),
                ack(1, "windows", 59, &[33, 46, 1, 28, 57, 5, 29]),
                Op::Config(1),
                ack(
                    2,
                    "windows",
                    42,
                    &[1, 16, 24, 72, 11, 27, 26, 5, 69, 2, 4, 9, 7, 29, 18],
                ),
            ],
        ),
        (
            "1087953 a position lost before the query changed",
            3,
            vec![
                Op::Config(2),
                log(49),
                Op::Log(SECURITY, 12, 1),
                ack(0, "windows", 60, &[]),
                ack(0, "urgent", 44, &[]),
                Op::Log(SECURITY, 9, 1),
                ack(0, "urgent", 52, &[]),
                Op::Ask(0),
                Op::Config(0),
            ],
        ),
    ];
    for (name, replicas, ops) in cases {
        loses_nothing(name, &moved(), replicas, &ops);
        for which in 0..12 {
            let ops = after(ops.clone(), &[Op::Lose(which)]);
            loses_nothing(name, &moved(), replicas, &ops);
        }
    }
}

/// A name, the configs it moves between and its steps.
type Script = (&'static str, Vec<Vec<Query>>, Vec<Op>);

/// Every row's steps, and those of a query that changes, with all of it landed.
fn scripts() -> Vec<Script> {
    let rows = table().into_iter().chain(renumbered());
    let mut all: Vec<_> = rows.map(|row| (row.name, one(), row.script)).collect();
    all.push(("11 the query changed", moved(), changed()));
    for (_, _, script) in &mut all {
        let lands = [Op::Land(0, usize::MAX), Op::Read(1), Op::Read(2)];
        *script = script
            .iter()
            .flat_map(|op| std::iter::once(op.clone()).chain(lands.clone()))
            .collect();
    }
    all
}

/// The steps of `script`, then an expiry whose replica dies with `landed` of
/// its writes in the store.
fn half_expired(script: &[Op], landed: usize) -> Vec<Op> {
    let mut ops = script.to_vec();
    ops.extend([Op::Expire(0), Op::Land(0, landed)]);
    ops.extend((0..3).map(Op::Kill));
    ops
}

#[test]
fn a_host_that_comes_back_to_half_an_expiry_loses_nothing() {
    share(scripts().into_iter(), |(name, configs, script)| {
        for landed in 0..12 {
            let mut ops = half_expired(&script, landed);
            loses_nothing(name, &configs, 3, &ops);
            ops.push(Op::Reboot);
            loses_nothing(name, &configs, 3, &ops);
        }
    });
}

/// Why one host's writes go one at a time: a position that outlives the restart
/// above it skips the new log.
#[test]
fn an_expiry_that_lands_out_of_order_loses_events() {
    let start = [
        log(80),
        Op::Ask(0),
        part("windows", &[]),
        part("windows", &[]),
    ];
    let again = [
        Op::Renumber(SECURITY),
        log(7),
        part("windows", &[]),
        log(80),
    ];
    let script = after(start.to_vec(), &again);
    let lost = |order: &[Op]| -> Vec<usize> {
        let lost = (0..6).map(|landed| {
            let ops = after(order.to_vec(), &half_expired(&script, landed));
            after_all(&one(), 3, &ops, false).lost().len()
        });
        lost.collect()
    };
    assert_eq!(lost(&[]), [0; 6]);
    let any = lost(&[Op::NewestFirst]);
    assert!(any.iter().any(|lost| *lost > 0), "{any:?}");
}

#[test]
fn a_record_gone_from_the_store_costs_repeats_alone() {
    share(scripts().into_iter(), |(name, configs, script)| {
        for (at, which) in (0..=script.len()).flat_map(|at| (0..8).map(move |which| (at, which))) {
            let mut ops = script.clone();
            ops.insert(at, Op::Lose(which));
            loses_nothing(name, &configs, 3, &ops);
            ops.insert(at + 1, Op::Reboot);
            loses_nothing(name, &configs, 3, &ops);
        }
    });
}

/// Steps that lose an event as soon as a host is told what isn't in the store,
/// or a number is let go without asking which run a batch is from.
#[test]
fn the_steps_that_need_each_rule_lose_nothing() {
    let post = |to, name, most, leave: &[u64]| Op::Post(to, name, most, both(leave), Goes::Ack);
    let first = |most, leave: &[u64], goes| Op::Post(0, "windows", most, both(leave), goes);
    let other = |count, kind| Op::Log(SYSTEM, count, kind);
    let cases = [
        (
            "11 a replica dies before what it gives is stored",
            moved(),
            vec![
                Op::Log(SECURITY, 20, 1),
                Op::Log(SECURITY, 40, 0),
                Op::AskDying(2, 0),
                Op::Ask(0),
                post(0, "urgent", 20, &[]),
                post(0, "urgent", 20, &[]),
                Op::Reboot,
            ],
        ),
        (
            "14 the same with a log that begins again",
            one(),
            vec![
                Op::Log(SECURITY, 10, 0),
                Op::Ask(0),
                post(0, "windows", 20, &[5]),
                Op::Log(SECURITY, 10, 0),
                post(0, "windows", 20, &[15]),
                Op::Reboot,
                Op::Renumber(SECURITY),
                Op::Log(SECURITY, 4, 0),
                Op::AskDying(0, 0),
                Op::Log(SECURITY, 1, 0),
                Op::Ask(0),
                post(0, "windows", 20, &[]),
            ],
        ),
        (
            "8 the host starts again and leaves out all the held batch had",
            one(),
            vec![
                Op::Log(SECURITY, 20, 0),
                Op::Ask(0),
                post(0, "windows", 3, &[3]),
                Op::Reboot,
                Op::Ask(0),
                post(0, "windows", 4, &[1, 2, 3]),
                Op::Reboot,
            ],
        ),
        (
            "8 the same with two logs",
            one(),
            vec![
                other(3, 1),
                Op::Ask(0),
                Op::Log(SECURITY, 18, 0),
                other(28, 1),
                first(15, &[1, 3, 9], Goes::Ack),
                first(20, &[7, 8, 9, 10, 11, 15, 17, 18], Goes::Ack),
                first(13, &[13, 14, 15, 16, 17], Goes::Ack),
                Op::Reboot,
                Op::Ask(0),
                first(18, &[13, 15, 20, 22], Goes::Unheard),
            ],
        ),
        (
            "8 the same after a refusal",
            one(),
            vec![
                Op::Ask(0),
                other(25, 0),
                Op::Log(SECURITY, 5, 1),
                other(23, 1),
                first(19, &[2, 3, 5, 6, 8, 14, 15], Goes::Ack),
                first(14, &[1, 20, 21, 23, 24], Goes::Resent),
                first(20, &[], Goes::Late),
                Op::Ask(0),
                first(16, &[1, 5, 21, 22, 23, 25, 26, 27, 28], Goes::Ack),
                first(14, &[33, 34, 35], Goes::Unheard),
                Op::Ask(0),
                first(16, &[1, 2, 5, 31, 32, 34, 38, 41], Goes::Ack),
                Op::End(0, "windows"),
            ],
        ),
    ];
    for (name, configs, ops) in cases {
        loses_nothing(name, &configs, 3, &ops);
    }
}

/// Seed 25180: a host comes back while its removal waits. What it's given then
/// must not be read on top of what was to be removed.
#[test]
fn a_host_that_comes_back_before_it_is_forgotten_starts_from_its_oldest_event() {
    let mut ops = vec![log(80), Op::Ask(0)];
    ops.extend([part("windows", &[]), part("windows", &[])]);
    ops.extend([Op::Renumber(SECURITY), log(7), part("windows", &[])]);
    ops.extend([Op::Expire(0), part("windows", &[]), log(80), Op::Ask(0)]);
    let mut world = World::new(one(), 1);
    for op in &ops {
        world.act(op);
    }
    assert_eq!(world.host.runs["windows"].at[SECURITY], 0);
    ops.push(Op::Kill(0));
    loses_nothing("25180", &one(), 1, &ops);
}

/// Seeds 4985 and 9895: a position waits for the store when its subscription
/// starts afresh, and the replica dies before the new one lands.
#[test]
fn a_position_is_not_removed_before_the_one_that_replaces_it() {
    let ends = [
        (
            "4985 a batch refused",
            vec![Op::Post(0, "windows", FULL, Vec::new(), Goes::Late)],
        ),
        (
            "9895 a host that says it ended the version it goes on with",
            vec![Op::End(0, "windows")],
        ),
    ];
    for (name, end) in ends {
        for lands in 0..8 {
            let mut ops = vec![
                Op::Ask(0),
                Op::Reboot,
                Op::Ask(0),
                Op::Log(SECURITY, 10, 1),
                part("windows", &[5]),
                Op::Log(SECURITY, 10, 1),
                part("windows", &[15]),
                Op::Log(SECURITY, 5, 0),
                part("urgent", &[]),
                Op::Log(SECURITY, 5, 0),
                part("urgent", &[]),
                Op::Log(SECURITY, 5, 0),
                part("urgent", &[]),
            ];
            ops.extend(end.clone());
            ops.push(Op::AskDying(0, lands));
            loses_nothing(name, &moved(), 1, &ops);
        }
    }
}

/// The one loss the design takes: a log that began again while the store was
/// still to hear how far the old one had got.
#[test]
fn a_number_still_on_its_way_hides_a_log_that_began_again() {
    let post = |to, leave: &[u64]| Op::Post(to, "windows", 20, both(leave), Goes::Ack);
    let ops = [
        Op::Log(SECURITY, 30, 0),
        Op::Ask(2),
        Op::Read(1),
        post(2, &[]),
        post(2, &[]),
        Op::Renumber(SECURITY),
        Op::Log(SECURITY, 28, 0),
        post(1, &[5]),
        Op::Land(2, usize::MAX),
        Op::Reboot,
    ];
    let world = after_all(&one(), 3, &ops, false);
    let missed = vec![(34, Excuse::OnItsWay)];
    assert_eq!((world.lost(), world.missed()), (vec![], missed));
}

/// Seed 6290260: a number held in a run is stored though its log's numbers have started
/// again, and hides the records left out of the batch that stored it.
#[test]
fn a_number_held_as_its_log_begins_again_hides_what_is_left_out() {
    let start = [log(5), Op::Ask(0), send(&[5], Goes::Ack)];
    for (restarts, missed) in [
        (vec![], vec![(8, Excuse::Held), (9, Excuse::Held)]),
        (vec![Op::Reboot, Op::Ask(0)], vec![]),
    ] {
        let mut ops = after(start.to_vec(), &[send(&[], Goes::Ack)]);
        ops.extend(restarts);
        ops.extend([Op::Renumber(SECURITY), log(39), send(&[4, 5], Goes::Ack)]);
        ops.extend([Op::Land(0, usize::MAX), Op::Kill(0), Op::Reboot]);
        let world = loses_nothing("6290260", &one(), 1, &ops);
        assert_eq!(world.missed(), missed);
    }
}

/// Seed 6429856: a host comes back to one replica as another forgets it, and what the
/// first still had must not be stored over the host's fresh start.
#[test]
fn a_replica_does_not_bring_back_what_another_forgot() {
    let post = |to, name, most, left: &[(&'static str, &[u64])], goes| {
        let left = left.iter();
        let left = left.flat_map(|(log, all)| all.iter().map(move |own| (*log, *own)));
        Op::Post(to, name, most, left.collect(), goes)
    };
    let ops = [
        Op::Log(SYSTEM, 65, 1),
        post(2, "windows", 56, &[], Goes::Ack),
        post(
            0,
            "windows",
            44,
            &[(
                SYSTEM,
                &[
                    1, 2, 5, 6, 7, 8, 10, 12, 15, 18, 20, 24, 25, 26, 30, 31, 35, 39, 40, 41, 42,
                    44,
                ][..],
            )],
            Goes::Ack,
        ),
        Op::Log(SECURITY, 76, 1),
        post(1, "windows", 53, &[], Goes::Ack),
        Op::Read(0),
        post(
            0,
            "windows",
            49,
            &[(
                SYSTEM,
                &[
                    48, 50, 51, 53, 54, 55, 60, 62, 63, 64, 65, 67, 69, 71, 73, 75, 77, 78, 79, 80,
                    82, 83,
                ][..],
            )],
            Goes::Ack,
        ),
        post(
            0,
            "windows",
            45,
            &[(SYSTEM, &[84, 85, 87, 92, 94, 97, 101, 103, 104, 105][..])],
            Goes::Ack,
        ),
        Op::Renumber(SYSTEM),
        post(
            0,
            "windows",
            44,
            &[(
                SECURITY,
                &[
                    1, 2, 3, 4, 5, 6, 12, 14, 17, 18, 19, 20, 22, 24, 25, 26, 27, 28, 30, 31, 33,
                    35, 36, 37, 38, 39, 42, 43, 44,
                ][..],
            )],
            Goes::Refused(49),
        ),
        Op::Ask(0),
        post(
            2,
            "windows",
            50,
            &[(
                SECURITY,
                &[1, 3, 7, 8, 10, 16, 19, 21, 31, 33, 35, 41, 43, 46, 48, 50][..],
            )],
            Goes::Ack,
        ),
        post(2, "windows", 42, &[], Goes::Ack),
        Op::Expire(2),
        post(
            0,
            "windows",
            53,
            &[(
                SECURITY,
                &[
                    2, 5, 7, 9, 10, 12, 14, 15, 16, 19, 22, 23, 24, 25, 26, 32, 34, 35, 36, 38, 40,
                    44, 45, 48, 49, 50, 53,
                ][..],
            )],
            Goes::Late,
        ),
        post(2, "windows", 50, &[], Goes::Ack),
        Op::Log(SYSTEM, 60, 0),
        Op::Log(SYSTEM, 38, 1),
        post(
            0,
            "windows",
            53,
            &[(
                SECURITY,
                &[
                    2, 7, 11, 14, 15, 16, 19, 22, 23, 24, 28, 31, 37, 39, 43, 48, 49, 50, 51, 52,
                ][..],
            )],
            Goes::Ack,
        ),
        post(1, "windows", 56, &[], Goes::Ack),
        post(
            2,
            "windows",
            47,
            &[(
                SECURITY,
                &[
                    1, 3, 4, 5, 6, 10, 11, 16, 17, 18, 28, 29, 30, 31, 33, 34, 35, 36, 38, 40, 42,
                    44, 45, 46,
                ][..],
            )],
            Goes::Waits(true),
        ),
        post(
            1,
            "windows",
            44,
            &[(SECURITY, &[56, 59, 60, 61, 62, 63, 65][..])],
            Goes::Late,
        ),
        post(1, "windows", 51, &[], Goes::Ack),
        Op::Renumber(SECURITY),
        post(
            1,
            "windows",
            41,
            &[(
                SYSTEM,
                &[1, 4, 8, 10, 11, 12, 13, 16, 20, 24, 28, 29, 35, 36, 39][..],
            )],
            Goes::Unheard,
        ),
    ];
    loses_nothing("6429856", &one(), 3, &ops);
}

/// Seeds 6152605, 6245215, 6366445 and 1243447: a query takes over a kind of event
/// before the subscription that had it sends one of a log whose numbers started again.
#[test]
fn a_changed_query_passes_over_the_start_of_a_log_that_began_again() {
    // Batches of "urgent" before, what begins the log again, what comes after it,
    // whether the query changes then, and the events that go.
    type Case<'a> = (usize, &'a [Op], &'a [Op], bool, usize);

    let before = |count| {
        let mut ops = vec![log(8), Op::Log(SECURITY, 85, 1), Op::Ask(0)];
        ops.extend([part("windows", &[]), part("windows", &[])]);
        ops.extend((0..count).flat_map(|_| [part("urgent", &[]), log(3)]));
        ops
    };
    let rebuilt = [Op::Reboot, Op::Renumber(SECURITY), Op::Ask(0)];
    let grows = [Op::Log(SECURITY, 80, 1), log(4), part("urgent", &[])];
    let sends = [part("windows", &[])];
    let cases: [Case<'_>; 6] = [
        (2, &rebuilt, &[], true, 8),
        (2, &rebuilt, &[], false, 0),
        (2, &rebuilt, &sends, true, 0),
        // The first record of "urgent" is below its number, which shows it.
        (3, &rebuilt, &[], true, 0),
        (2, &rebuilt[1..2], &[], true, 8),
        (2, &rebuilt[1..2], &sends, true, 0),
    ];
    for (at, (count, begins, last, changes, gone)) in cases.into_iter().enumerate() {
        let mut ops = after(before(count), begins);
        ops.extend(grows.iter().chain(last).cloned());
        ops.extend(changes.then_some(Op::Config(2)));
        let missed = loses_nothing(&format!("case {at}"), &moved(), 1, &ops).missed();
        let moved = missed.iter().filter(|(_, why)| *why == Excuse::Moved);
        assert_eq!(moved.count(), gone, "case {at}: {missed:?}");
        assert!(
            missed
                .iter()
                .all(|(_, why)| matches!(why, Excuse::Moved | Excuse::Unsent))
        );
    }
}

/// Seeds 1026509 and 1187687: a replica reads the store again while a removal waits
/// that never lands, because its host has been heard from.
#[test]
fn a_replica_that_reads_again_keeps_a_host_that_is_back() {
    let part = |to, name| Op::Post(to, name, FULL, Vec::new(), Goes::Ack);
    let ops = [
        Op::Ask(1),
        Op::Wait(806),
        Op::Ask(1),
        Op::Expire(0),
        part(0, "windows"),
        Op::Again(0),
        log(80),
    ];
    loses_nothing("1026509", &one(), 3, &ops);
    let ops = [
        Op::Post(1, "urgent", 57, Vec::new(), Goes::Dies(22)),
        Op::Wait(806),
        Op::Post(2, "urgent", 47, Vec::new(), Goes::Closed),
        Op::Post(1, "urgent", 47, Vec::new(), Goes::Unheard),
        Op::Expire(0),
        part(0, "windows"),
        Op::Again(0),
        log(80),
    ];
    loses_nothing("1026509", &moved(), 3, &ops);
}

/// Seed 9238749: two replicas give a host its queries, the "seen" record of the one
/// that had none to read lands last, and then a position is gone from the store.
#[test]
fn a_seen_record_made_from_the_positions_says_what_was_given() {
    let mut ops = vec![Op::Ask(0), Op::Ask(2), Op::Log(SECURITY, 17, 1), log(89)];
    ops.extend([part("urgent", &[]), part("urgent", &[])]);
    ops.extend([Op::Land(0, 3), Op::Land(2, 1)]);
    for which in 0..8 {
        let ops = after(ops.clone(), &[Op::Lose(which), Op::Config(1)]);
        let world = loses_nothing("9238749", &moved(), 3, &ops);
        assert!(world.missed().iter().all(|(_, why)| *why != Excuse::Lost));
    }
}

/// Seed 1204366: a replica that hasn't read the number takes the first batch after
/// the log's numbers started again, and the host asks again before its next.
#[test]
fn a_log_that_began_again_is_seen_by_a_replica_that_had_yet_to_read() {
    let post = |to, goes| Op::Post(to, "windows", FULL, Vec::new(), goes);
    let ops = [
        Op::Ask(2),
        Op::Ask(1),
        log(41),
        post(1, Goes::Ack),
        log(8),
        post(1, Goes::Ack),
        Op::Land(1, usize::MAX),
        Op::Renumber(SECURITY),
        log(23),
        post(2, Goes::Unheard),
        Op::Read(2),
        log(15),
        Op::Reboot,
    ];
    let world = loses_nothing("1204366", &one(), 3, &ops);
    assert_eq!(world.missed(), []);
}

/// Seed 2066400: the store loses the one record that says a log began again.
#[test]
fn a_restart_lost_before_a_position_rests_on_it_is_the_one_excused() {
    let mut ops = vec![Op::Ask(0), log(45), send(&[], Goes::Ack), log(5)];
    ops.extend([send(&[], Goes::Ack), Op::Renumber(SECURITY), log(49)]);
    ops.push(send(&[11], Goes::Ack));
    let mut excused = 0;
    for which in 0..3 {
        let ops = after(ops.clone(), &[Op::Lose(which), Op::Reboot]);
        let missed = loses_nothing("2066400", &one(), 1, &ops).missed();
        if !missed.is_empty() {
            assert_eq!(missed, [(60, Excuse::Lost)]);
            excused += 1;
        }
    }
    assert_eq!(excused, 1);
}

/// Case 1065331: the store loses the position of the query a host was given last,
/// and the one before it is given out again. "Seen" says so once it has landed.
#[test]
fn a_position_lost_after_a_rollback_is_known_from_what_was_heard() {
    let system = |count| Op::Log(SYSTEM, count, 1);
    let post = |to, leave: &[u64]| Op::Post(to, "windows", FULL, both(leave), Goes::Ack);
    for heard in [true, false] {
        let mut ops = vec![Op::Ask(0), Op::Config(1), system(35), Op::Ask(1)];
        ops.push(post(1, &[]));
        ops.extend([system(50), post(1, &[]), Op::Land(1, usize::MAX)]);
        ops.extend([Op::Config(0), Op::Renumber(SYSTEM), system(65), Op::Ask(2)]);
        ops.extend(heard.then_some(Op::Land(2, usize::MAX)));
        ops.extend([post(2, &[5]), Op::Config(1)]);
        let mut kinds = BTreeSet::new();
        for which in 0..12 {
            let ops = after(ops.clone(), &[Op::Lose(which)]);
            let missed = loses_nothing("1065331", &moved(), 3, &ops).missed();
            kinds.extend(missed.into_iter().map(|(_, why)| why));
        }
        assert_eq!(kinds.contains(&Excuse::Lost), !heard, "heard: {heard}");
    }
}

#[test]
fn a_subscription_is_silent_past_two_of_its_own_latencies() {
    for (at, config) in one().iter().enumerate() {
        let twice = 2 * config[0].definition.max_latency.as_secs().cast_signed();
        let mut world = World::new(one(), 1);
        let mut version = |ops: &[Op]| {
            for op in ops {
                world.act(op);
            }
            world.host.runs["windows"].version.clone()
        };
        let first = version(&[Op::Config(at), Op::Ask(0)]);
        assert_eq!(first, version(&[Op::Wait(twice), Op::Ask(0)]));
        assert_ne!(first, version(&[Op::Wait(1), Op::Ask(0)]));
    }
}

/// A real host's bookmark went from 198 back to 87, the record a batch held alone.
#[test]
fn a_bookmark_that_goes_back_loses_nothing() {
    let alone = |to| Op::Post(to, "windows", 1, Vec::new(), Goes::Ack);
    let kills: [&[Op]; 2] = [&[], &[Op::Land(0, usize::MAX), Op::Kill(0), Op::Ask(0)]];
    for (to, kill) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
        for first in [true, false] {
            let mut ops = vec![Op::Ask(0), log(60), send(&[27], Goes::Ack)];
            ops.extend(kills[kill].iter().filter(|_| first).cloned());
            // A replica takes only what it has read of.
            ops.extend([Op::Land(0, usize::MAX), Op::Read(1), alone(to)]);
            let mut world = World::new(one(), 3);
            for op in &ops {
                world.act(op);
            }
            let runs = &world.host.runs;
            assert!(runs.contains_key("windows"), "{to} {kill} {first}");
            ops.extend(kills[kill].iter().filter(|_| !first).cloned());
            ops.extend([log(20), send(&[], Goes::Ack), log(5)]);
            let world = loses_nothing("a bookmark goes back", &one(), 3, &ops);
            assert_eq!(world.missed(), []);
            let restarts = |(key, _): &Write| matches!(key, Key::Restart(..));
            assert!(
                !world.store.iter().flatten().any(restarts),
                "{to} {kill} {first}"
            );
        }
    }
}

/// A host comes back to one replica while another forgets it, whose removals land
/// between that one's steps.
#[test]
fn a_host_that_comes_back_as_another_replica_forgets_it_loses_nothing() {
    let to = |name, goes| Op::Post(1, name, FULL, Vec::new(), goes);
    let back: [&[Op]; 6] = [
        &[to("windows", Goes::Ack), to("windows", Goes::Ack)],
        &[to("windows", Goes::Waits(false)), Op::Store(1)],
        &[
            Op::Ask(1),
            to("windows", Goes::Ack),
            to("windows", Goes::Ack),
        ],
        &[Op::Ask(1), to("urgent", Goes::Ack), to("urgent", Goes::Ack)],
        &[Op::Ask(1), to("windows", Goes::Waits(false)), Op::Store(1)],
        &[
            Op::Renumber(SECURITY),
            Op::Ask(1),
            log(3),
            to("urgent", Goes::Ack),
        ],
    ];
    let cases = back.iter().enumerate().flat_map(|(at, back)| {
        let len = back.len();
        let lands = (0..=len).flat_map(move |one| (one..=len).map(move |two| [one, two]));
        let lands = lands.flat_map(|[one, two]| (0..6).map(move |many| [one, two, many]));
        let lands =
            lands.flat_map(move |[one, two, many]| (0..=len).map(move |own| [one, two, many, own]));
        lands.flat_map(move |lands| (0..3).map(move |config| (at, *back, lands, config)))
    });
    let steps = |back: &[Op], [one, two, many, own]: [usize; 4], gone: bool| {
        let mut ops = after(before(), &[part("windows", &[])]);
        ops.extend((0..3).map(|at| Op::Land(at, usize::MAX)));
        ops.extend((0..3).map(Op::Read));
        ops.extend([Op::Log(SECURITY, 70, 0), Op::Log(SECURITY, 70, 1)]);
        ops.extend(gone.then_some(Op::Expire(0)));
        for step in 0..=back.len() {
            let lands = [
                (step == one && gone).then_some(Op::Land(0, many)),
                (step == own).then_some(Op::Land(1, usize::MAX)),
                (step == two && gone).then_some(Op::Land(0, usize::MAX)),
            ];
            ops.extend(lands.into_iter().flatten());
            ops.extend(back.get(step).cloned());
        }
        ops
    };
    let failed = std::sync::Mutex::new(Vec::new());
    share(cases, |(at, back, lands, config)| {
        let run = |gone| {
            let mut ops = steps(back, lands, gone);
            ops.push(Op::Config(config));
            outcome(&format!("{at} {config} {lands:?}"), &moved(), 3, &ops)
        };
        // An excuse holds only for what goes without the expiry as well.
        let lost = match (run(true), run(false)) {
            (Ok(world), Ok(calm)) => {
                let calm = calm.missed();
                let more = world.missed().into_iter().filter(|own| !calm.contains(own));
                let more: Vec<_> = more.collect();
                (!more.is_empty()).then(|| format!("{at} {config} {lands:?} also loses {more:?}"))
            }
            (Err(lost), _) | (_, Err(lost)) => Some(lost),
        };
        failed.lock().unwrap().extend(lost);
    });
    let failed = failed.into_inner().unwrap();
    let shortest = failed.iter().min_by_key(|own| own.len());
    let count = failed.len();
    assert!(failed.is_empty(), "{count} lose:\n{}", shortest.unwrap());
}
