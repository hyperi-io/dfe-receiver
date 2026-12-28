// Project:   dfe-receiver
// File:      src/server/wec/position.rs
// Purpose:   Track how far each Windows host's logs are confirmed
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Where each host is up to in each log it reads.
//!
//! Everything at or before a stored number is confirmed. A batch's bookmark can
//! be ahead of its events, and what it left out comes first in the next batch.
//! So a batch's number is held until its host's next batch of the same log is
//! confirmed. A host that started again since sends under another run.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::digest::{SHA256, digest};
use jiff::{SignedDuration, Timestamp};
use litemap::LiteMap;

use super::bookmark::{
    Counts, Key, Known, Machine, Owner, Position, QueryHash, Restart, Value, Write,
};
use super::envelope::{Bookmark, Place as Mark};
use super::queries::Logs;
use super::reply::{Start, guid};
use super::{Batch, Seen, Sender};

#[cfg(test)]
mod model;

/// A log begins again at most this often, since two computers under one name
/// would set it off for ever.
const RESTART_EVERY: SignedDuration = SignedDuration::from_hours(1);
/// How long a query that's no longer given out keeps its position.
const ROLLBACK: SignedDuration = SignedDuration::from_hours(24);
/// How long a computer isn't heard from before another of its name takes its place.
const IDLE: SignedDuration = SignedDuration::from_hours(24);
/// The most events of late batches remembered, every host's together.
const MOST_LATE: usize = 100_000;

/// What a position depends on in a subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Definition {
    /// Its name.
    pub name: Arc<str>,
    /// Its query.
    pub query: QueryHash,
    /// Every log the query reads.
    pub logs: Logs,
    /// A hash of all a host is told, the bookmark apart.
    pub told: [u8; 32],
    /// The longest a host holds an event or stays quiet.
    pub max_latency: Duration,
}

impl Definition {
    fn version(&self, counts: Counts) -> String {
        let mut text = self.told.to_vec();
        text.extend(counts.restarts.to_be_bytes());
        text.extend(counts.starts.to_be_bytes());
        let hash = digest(&SHA256, &text);
        guid(hash.as_ref().first_chunk().copied().unwrap_or_default())
    }
}

/// What a host is given for one subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Given {
    /// The version, new when it has to start again.
    pub version: String,
    /// Where it starts.
    pub start: Start,
}

/// What a confirmed batch leaves to write.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Settled {
    /// In the order they have to land.
    pub writes: Vec<Write>,
    /// A log began again, and the answer waits until all of its host's writes
    /// have landed.
    pub waits: bool,
}

/// Every host's positions, as this replica knows them.
#[derive(Debug, Default)]
pub struct Positions {
    hosts: HashMap<Sender, Host>,
    /// Each computer heard from, by its row's credential id and its name.
    heard: HashMap<Name, Machines>,
    /// The logs a store has named, one copy for every host.
    logs: BTreeSet<Arc<str>>,
    /// Records this replica knows more of than what landed last.
    repairs: HashSet<Key>,
}

type Host = LiteMap<Arc<str>, Place>;
type Name = (Arc<str>, Arc<str>);
/// By `MachineID`.
type Machines = LiteMap<Arc<str>, Machine>;

/// One subscription of one host: what's stored, and what this replica holds.
#[derive(Debug, Default)]
struct Place {
    positions: LiteMap<(Counts, QueryHash), Position>,
    /// The first number of each that landed: its [`Position::since`], and when
    /// it was confirmed.
    landed: LiteMap<(Counts, QueryHash), (Timestamp, Timestamp)>,
    restarts: BTreeMap<u32, Restart>,
    starts: BTreeSet<u32>,
    /// What's held for each version, by its GUID.
    live: LiteMap<String, Live>,
    /// Events confirmed after their host stopped waiting, by [`Seen::hash`].
    late: HashMap<[u8; 16], Late>,
}

#[derive(Debug, Default)]
struct Live {
    /// The run every held number is from.
    run: String,
    /// What the last batch gave each log, which no later one has confirmed.
    held: LiteMap<Arc<str>, Held>,
    /// The [`Seen::hash`] of each event of the last batch confirmed that's below
    /// the stored number, sorted.
    last: Box<[[u8; 16]]>,
}

#[derive(Debug)]
struct Held {
    number: u64,
    /// The low half of each of the batch's records of this log, sorted. One that
    /// comes again under a higher number is a log that began again, and one that
    /// matches by chance costs repeats.
    records: Box<[u32]>,
}

#[derive(Debug)]
struct Late {
    channel: Arc<str>,
    record: u64,
    /// When it was confirmed.
    at: Timestamp,
}

impl Place {
    fn counts(&self) -> Counts {
        let of = |count: fn(&Counts) -> u32| self.positions.keys().map(|(at, _)| count(at)).max();
        Counts {
            restarts: of(|at| at.restarts)
                .max(self.restarts.keys().last().copied())
                .unwrap_or(0),
            starts: of(|at| at.starts)
                .max(self.starts.last().copied())
                .unwrap_or(0),
        }
    }

    /// The newest position of `query`, with every restart since.
    fn resolve(&self, query: QueryHash) -> Option<Position> {
        let mut newest = self.positions.iter().rev();
        let ((at, _), position) = newest.find(|((_, own), _)| *own == query)?;
        let mut position = position.clone();
        for count in at.restarts + 1..=self.counts().restarts {
            // One that was lost could have named any log.
            let named = self.restarts.get(&count).and_then(|own| own.logs.as_ref());
            for (log, number) in &mut position.logs {
                if named.is_none_or(|logs| logs.contains(log)) {
                    *number = 0;
                }
            }
        }
        Some(position)
    }

    /// The counts and the query `version` was given out under.
    fn given(&self, version: &str) -> Option<(Counts, QueryHash)> {
        let gave = |own: &Position| own.versions.iter().any(|(own, _)| own == version);
        let mut newest = self.positions.iter().rev();
        newest.find(|(_, own)| gave(own)).map(|(at, _)| *at)
    }

    /// Whether nothing of it is kept.
    fn is_empty(&self) -> bool {
        self.positions.is_empty() && self.restarts.is_empty() && self.starts.is_empty()
    }

    /// The key of everything kept, a position ahead of the restarts it needs.
    fn keys(&self, owner: &Owner) -> Vec<Key> {
        let of =
            |(counts, query): &(Counts, QueryHash)| Key::Position(owner.clone(), *query, *counts);
        let restarts = self.restarts.keys();
        let starts = self.starts.iter();
        self.positions
            .keys()
            .map(of)
            .chain(restarts.map(|count| Key::Restart(owner.clone(), *count)))
            .chain(starts.map(|count| Key::Start(owner.clone(), *count)))
            .collect()
    }

    /// Whether the query its host was last given still has a position, by what was
    /// `known`. One without has lost it.
    fn is_whole(&self, known: &Known) -> bool {
        match known.given {
            Some((_, given)) => self.positions.keys().any(|(_, query)| *query == given),
            None => !self.positions.is_empty(),
        }
    }

    /// What its host was given last.
    fn last(&self) -> Option<(&(Counts, QueryHash), &Position)> {
        self.positions.iter().max_by_key(|(_, own)| own.since)
    }

    /// Whether anything under later counts than `counts` was given out.
    fn is_past(&self, counts: Counts) -> bool {
        let is_new = |(at, _): &(Counts, QueryHash)| at.restarts > counts.restarts;
        counts.starts != self.counts().starts || self.positions.keys().any(is_new)
    }

    /// Whether a version under `counts` is still good. A restart that waits for
    /// its time leaves it so until something else gives out a new one.
    fn holds(&self, counts: Counts, now: Timestamp) -> bool {
        !self.is_past(counts) && self.since(counts).all(|own| own.at > now)
    }

    /// The restarts written since `counts`.
    fn since(&self, counts: Counts) -> impl Iterator<Item = &Restart> {
        let new = self.restarts.range(counts.restarts.saturating_add(1)..);
        new.map(|(_, own)| own)
    }

    /// The counts `query` is given out under now.
    fn current(&self, query: QueryHash, now: Timestamp) -> Counts {
        match self.last() {
            Some(((own, last), _)) if *last == query && self.holds(*own, now) => *own,
            _ => self.counts(),
        }
    }

    /// Start afresh from the stored position, unless `counts` is behind already.
    fn start_afresh(&mut self, owner: &Owner, counts: Counts) -> Option<Write> {
        if counts.starts != self.counts().starts {
            return None;
        }
        let count = counts.starts.checked_add(1)?;
        self.starts.insert(count);
        self.live.clear();
        Some((Key::Start(owner.clone(), count), Some(Value::Start)))
    }

    /// Begin `logs` at record 0 from `at` on, or in the next version if sooner.
    fn restart(&mut self, owner: &Owner, logs: Option<BTreeSet<Arc<str>>>, at: Timestamp) -> Write {
        let count = self.counts().restarts.saturating_add(1);
        let restart = Restart { logs, at };
        self.restarts.insert(count, restart.clone());
        let key = Key::Restart(owner.clone(), count);
        (key, Some(Value::Restart(restart)))
    }

    /// The logs of `batch` that began again, by a record below the stored number
    /// of the version it's sent under.
    fn below(&self, batch: &Batch) -> BTreeSet<Arc<str>> {
        let given = self.given(&batch.version);
        let Some(position) = given.and_then(|key| self.positions.get(&key)) else {
            return BTreeSet::new();
        };
        let last = self.live.get(&batch.version).map(|live| &live.last);
        let events = batch.events.iter();
        let below = events.filter_map(|event| {
            let stored = position.logs.get(&event.channel)?;
            let new = last.is_none_or(|last| last.binary_search(&event.hash).is_err());
            (event.record? < *stored && new).then(|| event.channel.clone())
        });
        below.collect()
    }

    /// `logs` began again under `counts`. One whose restart hasn't been given
    /// out needs no other.
    fn again(
        &mut self,
        owner: &Owner,
        counts: Counts,
        mut logs: BTreeSet<Arc<str>>,
        now: Timestamp,
    ) -> Option<Write> {
        let names = |own: &Restart, log: &Arc<str>| {
            let logs = own.logs.as_ref();
            logs.is_none_or(|logs| logs.contains(log))
        };
        logs.retain(|log| !self.since(counts).any(|own| names(own, log)));
        if logs.is_empty() {
            return None;
        }
        let at = self.next(counts, now, |own| logs.iter().any(|log| names(own, log)));
        Some(self.restart(owner, Some(logs), at))
    }

    /// When logs may begin again next, by the last time the `same` ones did.
    fn next(&self, counts: Counts, now: Timestamp, same: impl Fn(&Restart) -> bool) -> Timestamp {
        let next = |own: &Restart| own.at.saturating_add(RESTART_EVERY).unwrap_or(own.at);
        let last = self.restarts.values().filter(|own| same(own)).map(next);
        let waits = self.since(counts).map(|own| own.at);
        last.chain(waits).fold(now, Timestamp::max)
    }

    /// Drop what's held under versions no position lists.
    fn forget_dead(&mut self) {
        let versions = self.positions.values().flat_map(|own| &own.versions);
        let versions: HashSet<_> = versions.map(|(version, _)| version).collect();
        self.live.retain(|version, _| versions.contains(version));
    }

    /// When the first number of `position` that landed was confirmed.
    fn landed(&self, key: &(Counts, QueryHash), position: &Position) -> Option<Timestamp> {
        let (since, at) = self.landed.get(key)?;
        (*since == position.since).then_some(*at)
    }

    /// Remove what the position of `query` at `counts` has replaced.
    fn tidy(
        &mut self,
        owner: &Owner,
        query: QueryHash,
        counts: Counts,
        now: Timestamp,
    ) -> Vec<Write> {
        let Some(current) = self.positions.get(&(counts, query)) else {
            return Vec::new();
        };
        let settled = self
            .landed(&(counts, query), current)
            .is_some_and(|at| now.duration_since(at) > ROLLBACK);
        let mut newest: HashMap<QueryHash, Counts> = HashMap::new();
        for (at, own) in self.positions.keys() {
            newest.insert(*own, *at);
        }
        let mut gone = Vec::new();
        self.positions.retain(|(at, own), _| {
            let keep = (newest.get(own) == Some(at)) && (*own == query || !settled);
            if !keep {
                self.landed.remove(&(*at, *own));
                gone.push(Key::Position(owner.clone(), *own, *at));
            }
            keep
        });
        let oldest = self.positions.keys().map(|(at, _)| at.restarts).min();
        self.restarts.retain(|count, own| {
            let keep = oldest.is_none_or(|oldest| *count > oldest)
                || now.duration_since(own.at) < RESTART_EVERY;
            if !keep {
                gone.push(Key::Restart(owner.clone(), *count));
            }
            keep
        });
        self.starts.retain(|count| {
            let keep = *count > counts.starts;
            if !keep {
                gone.push(Key::Start(owner.clone(), *count));
            }
            keep
        });
        self.forget_dead();
        gone.into_iter().map(|key| (key, None)).collect()
    }
}

/// The lowest number any subscription of a host has stored for `log`. One whose
/// last query has none, by what was `heard`, lost it.
fn lowest(host: &Host, heard: Option<&Machine>, log: &str) -> Option<u64> {
    let has = |(name, known): (&Arc<str>, &Known)| {
        host.get(name).is_some_and(|place| place.is_whole(known))
    };
    if heard.is_some_and(|own| !own.subscriptions.iter().all(has)) {
        return None;
    }
    let stored = host.values().flat_map(|place| {
        let queries: BTreeSet<_> = place.positions.keys().map(|(_, query)| *query).collect();
        queries.into_iter().filter_map(|query| place.resolve(query))
    });
    stored.filter_map(|own| own.logs.get(log).copied()).min()
}

/// Where `definition` starts, with every log it reads named in lower case.
fn start(host: &Host, heard: Option<&Machine>, definition: &Definition) -> LiteMap<Arc<str>, u64> {
    let place = host.get(&definition.name);
    let last = place.and_then(Place::last).map(|((_, query), _)| *query);
    let own = place.and_then(|place| place.resolve(definition.query));
    let known = heard.and_then(|own| own.subscriptions.get(&definition.name));
    let is_whole = place
        .zip(known)
        .is_none_or(|(place, known)| place.is_whole(known));
    let at = |log: &Arc<str>| match (last, &own) {
        // One with no position at all is new, or has lost it. Another's number
        // would skip what it never sent.
        (None, _) => None,
        (Some(last), Some(own)) if last == definition.query && is_whole => {
            own.logs.get(log).copied()
        }
        _ => lowest(host, heard, log),
    };
    let logs = definition.logs.keys();
    logs.map(|log| (Arc::clone(log), at(log).unwrap_or(0)))
        .collect()
}

/// The bookmark a host takes back. One entry alone may say it has been read, so
/// each other log sends its stored record once more. `names` spells the logs.
fn bookmark(logs: &LiteMap<Arc<str>, u64>, names: &Logs) -> Start {
    let mut begun = logs.iter().filter(|(_, record)| **record > 0);
    let Some((read, _)) = begun.next() else {
        return Start::Earliest;
    };
    let places = names.iter().filter_map(|(log, name)| {
        let record = *logs.get(log)?;
        let is_current = log == read;
        Some((name.clone(), Mark { record, is_current }))
    });
    Start::After(Bookmark {
        logs: places.collect(),
    })
}

impl Positions {
    /// Take in what has landed under `key`, this replica's own writes included.
    pub fn read(&mut self, key: &Key, value: Option<&Value>) {
        self.repairs.remove(key);
        let (owner, value) = match (key, value) {
            (Key::Heard(sender), Some(Value::Heard(new))) => {
                let machines = self.heard.entry(name(sender)).or_default();
                let own = machines.entry(Arc::clone(&sender.machine));
                merge_heard(own.or_default(), new);
                return;
            }
            (Key::Heard(sender), _) => {
                self.leave(sender);
                return;
            }
            (Key::Position(owner, ..) | Key::Restart(owner, _) | Key::Start(owner, _), value) => {
                (owner, value)
            }
        };
        if value.is_none() && self.place(&owner.sender, &owner.subscription).is_none() {
            return;
        }
        let host = self.hosts.entry(owner.sender.clone()).or_default();
        let place = host.entry(Arc::clone(&owner.subscription)).or_default();
        match (key, value) {
            (Key::Position(_, query, counts), Some(Value::Position(new))) => {
                let key = (*counts, *query);
                if let Some(at) = new.stored {
                    let landed = place.landed.entry(key).or_insert((new.since, at));
                    if new.since > landed.0 {
                        *landed = (new.since, at);
                    }
                }
                let logs = new.logs.iter().map(|(log, number)| {
                    if !self.logs.contains(log) {
                        self.logs.insert(Arc::clone(log));
                    }
                    (self.logs.get(log).unwrap_or(log).clone(), *number)
                });
                let logs = logs.collect();
                let new = Position {
                    logs,
                    ..new.clone()
                };
                match place.positions.get_mut(&key) {
                    Some(own) => merge_position(own, &new),
                    None => drop(place.positions.insert(key, new)),
                }
            }
            (Key::Position(_, query, counts), _) => {
                place.positions.remove(&(*counts, *query));
                place.landed.remove(&(*counts, *query));
            }
            (Key::Restart(_, count), Some(Value::Restart(new))) => {
                let own = place.restarts.entry(*count);
                let own = own
                    .and_modify(|own| merge_restart(own, new))
                    .or_insert_with(|| new.clone());
                if own.logs != new.logs {
                    self.repairs.insert(key.clone());
                }
            }
            (Key::Restart(_, count), _) => {
                place.restarts.remove(count);
            }
            (Key::Start(_, count), Some(_)) => {
                place.starts.insert(*count);
            }
            (Key::Start(_, count), None) => {
                place.starts.remove(count);
            }
            (Key::Heard(_), _) => {}
        }
        place.forget_dead();
        if place.is_empty() && place.late.is_empty() {
            host.remove(&owner.subscription);
            if host.is_empty() {
                self.hosts.remove(&owner.sender);
            }
        }
    }

    /// Whether `value` removes a host that has been heard from since.
    #[must_use]
    pub fn is_back(&self, key: &Key, value: Option<&Value>) -> bool {
        let last = || self.machine(key.sender()).and_then(Machine::last);
        matches!(value, Some(Value::Expired(at)) if last() > *at)
    }

    /// This replica has read the store from its start, and knows `waiting` as well. A
    /// host's removal isn't among that, because it's dropped if the host comes back.
    pub fn read_again(&mut self, now: Timestamp, waiting: &[Write]) -> Vec<Write> {
        for (key, value) in waiting {
            if !matches!(value, Some(Value::Expired(_))) {
                self.read(key, value.as_ref());
            }
        }
        self.unseen(now)
    }

    /// What to write again, now that everything has been read.
    pub fn repairs(&mut self) -> Vec<Write> {
        let repairs = std::mem::take(&mut self.repairs).into_iter();
        let repairs = repairs.filter_map(|key| {
            let value = self.value(&key)?;
            Some((key, Some(value)))
        });
        repairs.collect()
    }

    fn value(&self, key: &Key) -> Option<Value> {
        let place = |own: &Owner| self.place(&own.sender, &own.subscription);
        match key {
            Key::Position(owner, query, counts) => {
                let own = place(owner)?.positions.get(&(*counts, *query));
                own.cloned().map(Value::Position)
            }
            Key::Restart(owner, count) => {
                let own = place(owner)?.restarts.get(count);
                own.cloned().map(Value::Restart)
            }
            Key::Start(owner, count) => {
                place(owner)?.starts.contains(count).then_some(Value::Start)
            }
            Key::Heard(sender) => self.machine(sender).cloned().map(Value::Heard),
        }
    }

    /// A host with a position that nothing says was heard from is heard from `now`,
    /// so that it counts and expires like any other.
    pub fn unseen(&mut self, now: Timestamp) -> Vec<Write> {
        let hosts = self.hosts.iter();
        let hosts = hosts.filter(|(sender, _)| self.machine(sender).is_none());
        let hosts = hosts.map(|(sender, host)| {
            // Another replica's record can land before this one, so it says as much.
            let subscriptions = host.iter().filter_map(|(name, place)| {
                let ((_, query), own) = place.last()?;
                let known = Known {
                    at: own.since,
                    given: Some((own.since, *query)),
                };
                Some((Arc::clone(name), known))
            });
            let machine = Machine {
                asked: Some(now),
                subscriptions: subscriptions.collect(),
            };
            (Key::Heard(sender.clone()), Some(Value::Heard(machine)))
        });
        let writes: Vec<Write> = hosts.collect();
        for (key, value) in &writes {
            self.read(key, value.as_ref());
        }
        writes
    }

    /// What `sender` is given for `definition` when it asks.
    pub fn offer(
        &mut self,
        now: Timestamp,
        sender: &Sender,
        definition: &Definition,
    ) -> (Given, Vec<Write>) {
        let owner = Owner {
            sender: sender.clone(),
            subscription: Arc::clone(&definition.name),
        };
        let heard = self.heard.get(&name(sender));
        let heard = heard.and_then(|own| own.get(&sender.machine));
        let host = self.hosts.entry(sender.clone()).or_default();
        let place = host.entry(Arc::clone(&definition.name)).or_default();
        let mut writes = Vec::new();

        let counts = place.current(definition.query, now);
        let version = definition.version(counts);
        let gave = place.positions.get(&(counts, definition.query));
        let gave = gave.and_then(|own| own.versions.iter().find(|(own, _)| *own == version));
        if let Some((_, gave)) = gave {
            let last = heard.and_then(|own| own.subscriptions.get(&definition.name));
            let quiet = now.duration_since(last.map_or(*gave, |last| last.at.max(*gave)));
            if quiet.is_positive() && quiet.unsigned_abs() > definition.max_latency * 2 {
                writes.extend(place.start_afresh(&owner, counts));
            }
        }

        let counts = place.current(definition.query, now);
        let version = definition.version(counts);
        let logs = start(host, heard, definition);
        let given = Given {
            start: bookmark(&logs, &definition.logs),
            version: version.clone(),
        };
        let place = host.entry(Arc::clone(&definition.name)).or_default();
        let last = place.last().map(|((_, query), own)| (*query, own.since));
        let known = heard.and_then(|own| own.subscriptions.get(&definition.name));
        let is_whole = known.is_none_or(|known| place.is_whole(known));
        let changed = last.filter(|(query, _)| *query != definition.query || !is_whole);
        let mut own = place.positions.iter().rev();
        let own = own.find(|((_, query), _)| *query == definition.query);
        let mut position = own.map(|(_, own)| own.clone()).unwrap_or(Position {
            logs: LiteMap::new(),
            since: now,
            stored: None,
            versions: Vec::new(),
        });
        // A version under other counts is dead.
        let fresh = !place.positions.contains_key(&(counts, definition.query));
        if fresh {
            position.versions.clear();
        }
        if fresh || changed.is_some() {
            position.logs = logs;
        }
        if let Some((_, last)) = changed {
            position.since = now.max(just_after(last));
            position.stored = None;
        }
        if position
            .versions
            .last()
            .is_none_or(|(own, _)| *own != version)
        {
            let last = position.versions.last().map(|(_, at)| just_after(*at));
            position.versions.retain(|(own, _)| *own != version);
            position
                .versions
                .push((version, last.map_or(now, |last| now.max(last))));
            let old = position.versions.len().saturating_sub(2);
            position.versions.drain(..old);
        }
        let key = (counts, definition.query);
        if place.positions.get(&key) != Some(&position) {
            place.positions.insert(key, position.clone());
            let key = Key::Position(owner.clone(), definition.query, counts);
            writes.push((key, Some(Value::Position(position))));
        }
        writes.extend(place.tidy(&owner, definition.query, counts, now));
        let machines = self.heard.entry(name(sender)).or_default();
        let machine = machines.entry(Arc::clone(&sender.machine)).or_default();
        let known = machine.subscriptions.entry(owner.subscription);
        let known = known.or_insert(Known {
            at: now,
            given: None,
        });
        if known
            .given
            .is_none_or(|(_, query)| query != definition.query)
        {
            let since = known.given.map_or(now, |(at, _)| now.max(just_after(at)));
            known.given = Some((since, definition.query));
        }
        (given, writes)
    }

    /// Whether `sender` may go on with the subscription `name` under `version`.
    #[must_use]
    pub fn takes(&self, now: Timestamp, sender: &Sender, name: &str, version: &str) -> bool {
        self.place(sender, name).is_some_and(|place| {
            let given = place.given(version);
            given.is_some_and(|(counts, _)| place.holds(counts, now))
        })
    }

    /// `batch` has come, and what becomes of it isn't known yet. For each of its
    /// events, whether it was confirmed after its host had stopped waiting.
    pub fn came(&mut self, now: Timestamp, batch: &Batch) -> (Vec<bool>, Vec<Write>) {
        let owner = owner(batch);
        let host = self.hosts.get_mut(&batch.sender);
        let Some(place) = host.and_then(|host| host.get_mut(&batch.subscription)) else {
            return (vec![false; batch.events.len()], Vec::new());
        };
        let events = batch.events.iter();
        let late = events
            .map(|own| place.late.contains_key(&own.hash))
            .collect();
        let given = place.given(&batch.version);
        let restart = given.and_then(|(counts, _)| {
            let logs = place.below(batch);
            place.again(&owner, counts, logs, now)
        });
        (late, restart.into_iter().collect())
    }

    /// Every event of `batch` is confirmed. `late` is past its host's hearing it.
    pub fn confirmed(&mut self, now: Timestamp, batch: Batch, late: bool) -> Settled {
        let owner = owner(&batch);
        let mut settled = Settled::default();
        let host = self.hosts.entry(batch.sender.clone()).or_default();
        let place = host.entry(Arc::clone(&batch.subscription)).or_default();
        let given = place.given(&batch.version);
        if late {
            let stored = given.and_then(|key| place.positions.get(&key));
            let events = batch.events.into_iter().filter_map(|own| {
                let stored = stored.and_then(|stored| stored.logs.get(&own.channel));
                let stored = stored.copied().unwrap_or(0);
                let late = Late {
                    record: own.record.filter(|record| *record > stored)?,
                    channel: Arc::clone(self.logs.get(&own.channel)?),
                    at: now,
                };
                Some((own.hash, late))
            });
            let events: Vec<_> = events.collect();
            place.late.extend(events);
            self.forget_late();
            return settled;
        }
        let Some(key) = given else {
            return settled;
        };
        let (counts, query) = key;
        let Some(mut position) = place.positions.get(&key).cloned() else {
            return settled;
        };
        settled.waits = !place.below(&batch).is_empty();
        if place.is_past(counts) {
            return settled;
        }
        // One the host has moved on from can only bring it back to a number past
        // where it starts, which looks like a log that began again.
        let last = place.last().and_then(|(_, own)| own.versions.last());
        let is_last = last.is_some_and(|(version, _)| *version == batch.version);
        let mut live = place.live.remove(&batch.version).unwrap_or_else(|| Live {
            held: LiteMap::with_capacity(position.logs.len()),
            ..Live::default()
        });
        if live.run != batch.run {
            live.held.clear();
            live.run.clone_from(&batch.run);
        }

        let readable = batch.events.iter().all(|event| event.record.is_some());
        let mut passed: Vec<(Arc<str>, u64)> = Vec::new();
        for log in position.logs.keys() {
            let events = batch.events.iter().filter(|event| event.channel == *log);
            #[expect(clippy::cast_possible_truncation, reason = "the low half")]
            let records = events.map(|event| event.record.unwrap_or(0) as u32);
            let mut records: Box<[u32]> = records.collect();
            if records.is_empty() {
                continue;
            }
            records.sort_unstable();
            let given = batch.bookmark.as_ref().and_then(|own| own.logs.get(&**log));
            let held = live.held.remove(log);
            let Some(given) = given else { continue };
            // Without `is_current` it's the next to read, which may not exist yet.
            let next = u64::from(!given.is_current);
            let number = given.record.saturating_sub(next);
            if let Some(held) = held
                && readable
                && is_last
                && number > held.number
                && !records
                    .iter()
                    .any(|own| held.records.binary_search(own).is_ok())
            {
                passed.push((Arc::clone(log), held.number));
            }
            live.held.insert(Arc::clone(log), Held { number, records });
        }

        let before = position.logs.clone();
        for (log, number) in passed {
            if let Some(own) = position.logs.get_mut(&log)
                && *own < number
            {
                *own = number;
                let late = &mut place.late;
                late.retain(|_, own| own.channel != log || own.record > number);
                late.shrink_to_fit();
            }
        }
        let below = |own: &&Seen| own.record < position.logs.get(&own.channel).copied();
        let last = batch.events.iter().filter(below).map(|own| own.hash);
        live.last = last.collect();
        live.last.sort_unstable();
        place.live.insert(batch.version, live);
        if position.logs != before {
            if place.landed(&key, &position).is_none() {
                position.stored = Some(now);
            }
            place.positions.insert(key, position.clone());
            let key = Key::Position(owner.clone(), query, counts);
            settled.writes.push((key, Some(Value::Position(position))));
        }
        if !place.holds(counts, now) {
            place.live.clear();
        }
        settled
    }

    /// `batch` was refused, so its host never sends it again.
    pub fn refused(&mut self, batch: &Batch) -> Option<Write> {
        let owner = owner(batch);
        let host = self.hosts.get_mut(&owner.sender)?;
        let place = host.get_mut(&owner.subscription)?;
        let (counts, _) = place.given(&batch.version)?;
        place.start_afresh(&owner, counts)
    }

    /// `sender` has ended the subscription it had under `version`.
    pub fn ended(
        &mut self,
        sender: &Sender,
        definition: &Definition,
        version: &str,
    ) -> Option<Write> {
        let owner = Owner {
            sender: sender.clone(),
            subscription: Arc::clone(&definition.name),
        };
        let place = self.hosts.get_mut(sender)?.get_mut(&definition.name)?;
        let (counts, query) = place.given(version)?;
        // An older version is the host changing over, which would go round for ever.
        let position = place.positions.get(&(counts, query))?;
        let newest = position
            .versions
            .last()
            .is_some_and(|(own, _)| own == version);
        (newest && query == definition.query)
            .then(|| place.start_afresh(&owner, counts))
            .flatten()
    }

    /// The version `sender` was last given of the subscription `name`, where that
    /// came with a bookmark it hasn't been let off since.
    #[must_use]
    pub fn last_given(&self, sender: &Sender, name: &str) -> Option<&str> {
        let place = self.place(sender, name)?;
        let ((counts, _), position) = place.last()?;
        let is_off = place.since(*counts).any(|own| own.logs.is_none());
        let begun = position.logs.values().any(|number| *number > 0);
        let (version, _) = position.versions.last()?;
        (begun && !is_off).then_some(version)
    }

    /// `sender` won't take the bookmark it was given, so it gets every event, once an
    /// hour at most.
    pub fn rejected(&mut self, now: Timestamp, owner: &Owner) -> Write {
        let host = self.hosts.entry(owner.sender.clone()).or_default();
        let place = host.entry(Arc::clone(&owner.subscription)).or_default();
        let counts = place
            .last()
            .map_or(place.counts(), |((counts, _), _)| *counts);
        let at = place.next(counts, now, |own| own.logs.is_none());
        place.restart(owner, None, at)
    }

    /// `sender` has been heard from, about `subscription` or to ask for them all.
    pub fn heard(
        &mut self,
        now: Timestamp,
        sender: &Sender,
        subscription: Option<&Arc<str>>,
    ) -> Write {
        let machines = self.heard.entry(name(sender)).or_default();
        let machine = machines.entry(Arc::clone(&sender.machine)).or_default();
        match subscription {
            Some(name) => {
                let known = machine.subscriptions.entry(Arc::clone(name));
                known.or_default().at = now;
            }
            None => machine.asked = Some(now),
        }
        let heard = Value::Heard(machine.clone());
        (Key::Heard(sender.clone()), Some(heard))
    }

    /// The removal of each computer unseen for longer than `after`.
    pub fn expire(&mut self, now: Timestamp, after: SignedDuration) -> Vec<Write> {
        let gone = self
            .heard
            .iter()
            .flat_map(|((credential, host), machines)| {
                let last = machines.iter().map(|(id, machine)| (id, machine.last()));
                let gone =
                    last.filter(|(_, last)| last.is_none_or(|at| now.duration_since(at) > after));
                gone.map(move |(id, last)| {
                    let sender = Sender {
                        credential: Arc::clone(credential),
                        host: Arc::clone(host),
                        machine: Arc::clone(id),
                    };
                    (sender, last)
                })
            });
        let writes = gone.flat_map(|(sender, last)| self.forget(&sender, last));
        let writes = writes.collect();
        self.logs.retain(|log| Arc::strong_count(log) > 1);
        writes
    }

    /// Make room for `sender` among the `most` computers its name may have, in place
    /// of the ones idle for longest. `None` when they aren't idle.
    pub fn admit(&self, now: Timestamp, sender: &Sender, most: usize) -> Option<Vec<Write>> {
        let machines = self.heard.get(&name(sender));
        let Some(machines) = machines.filter(|own| !own.contains_key(&sender.machine)) else {
            return Some(Vec::new());
        };
        let over = (machines.len() + 1).saturating_sub(most);
        let machines = machines.iter();
        let mut oldest: Vec<_> = machines
            .map(|(id, own)| (own.last(), Arc::clone(id)))
            .collect();
        oldest.sort_unstable();
        oldest.truncate(over);
        let is_idle = |at: Timestamp| now.duration_since(at) > IDLE;
        if !oldest.iter().all(|(last, _)| last.is_none_or(is_idle)) {
            return None;
        }
        let writes = oldest.into_iter().flat_map(|(last, machine)| {
            let old = Sender {
                machine,
                ..sender.clone()
            };
            self.forget(&old, last)
        });
        Some(writes.collect())
    }

    /// Each host not heard from for over `least`, and for how long.
    pub fn quiet(&self, now: Timestamp, least: SignedDuration) -> Vec<(Arc<str>, SignedDuration)> {
        let hosts = self.heard.iter().filter_map(|((_, host), machines)| {
            let at = machines.values().filter_map(Machine::last).max()?;
            let quiet = now.duration_since(at);
            (quiet > least).then(|| (Arc::clone(host), quiet))
        });
        hosts.collect()
    }

    /// Each host heard from in the last `span` with no event of `log`, given one of
    /// the subscriptions `names` at least `span` ago.
    pub fn without(
        &self,
        log: &str,
        names: &BTreeSet<Arc<str>>,
        now: Timestamp,
        span: SignedDuration,
    ) -> Vec<Arc<str>> {
        let lacks = |own: &Name, machine: &Arc<str>, known: &Machine| {
            let last = known.last();
            let calls = last.is_some_and(|at| now.duration_since(at) < span);
            let given = names
                .iter()
                .filter_map(|name| known.subscriptions.get(name)?.given);
            let mut given = given.map(|(since, _)| now.duration_since(since));
            let sender = Sender {
                credential: Arc::clone(&own.0),
                host: Arc::clone(&own.1),
                machine: Arc::clone(machine),
            };
            let places = self.hosts.get(&sender).into_iter().flat_map(Host::values);
            let mut stored = places.flat_map(|place| place.positions.values());
            calls
                && given.any(|since| since >= span)
                && !stored.any(|own| own.logs.get(log).is_some_and(|number| *number > 0))
        };
        let hosts = self.heard.iter().filter(|(own, machines)| {
            let mut machines = machines.iter();
            machines.any(|(machine, known)| lacks(own, machine, known))
        });
        hosts.map(|((_, host), _)| Arc::clone(host)).collect()
    }

    /// Forget the oldest events of late batches past [`MOST_LATE`], which can cost
    /// repeats.
    fn forget_late(&mut self) {
        let places = self.hosts.values().flat_map(Host::values);
        let count: usize = places.clone().map(|place| place.late.len()).sum();
        if count <= MOST_LATE {
            return;
        }
        let late = places.flat_map(|place| place.late.values().map(|own| own.at));
        let mut times: Vec<Timestamp> = late.collect();
        // A tenth more than needed, so that not every late batch looks at them all.
        let (_, newest, _) = times.select_nth_unstable(count - MOST_LATE / 10 * 9);
        for (_, place) in self.hosts.values_mut().flatten() {
            place.late.retain(|_, own| own.at > *newest);
            place.late.shrink_to_fit();
        }
    }

    fn place(&self, sender: &Sender, name: &str) -> Option<&Place> {
        self.hosts.get(sender)?.get(name)
    }

    fn machine(&self, sender: &Sender) -> Option<&Machine> {
        self.heard.get(&name(sender))?.get(&sender.machine)
    }

    /// `sender` is no longer one of the computers of its name.
    fn leave(&mut self, sender: &Sender) {
        let name = name(sender);
        if let Some(machines) = self.heard.get_mut(&name) {
            machines.remove(&sender.machine);
            if machines.is_empty() {
                self.heard.remove(&name);
            }
        }
        // Its late events go with it, once nothing else is left.
        if let Some(host) = self.hosts.get_mut(sender) {
            host.retain(|_, place| !place.is_empty());
            if host.is_empty() {
                self.hosts.remove(sender);
            }
        }
    }

    /// The removal of all there is of `sender`, last heard from at `at`: its
    /// positions first, since one left behind without its restart would skip events.
    /// It's known here until that has landed, so what's given meanwhile isn't new.
    fn forget(&self, sender: &Sender, at: Option<Timestamp>) -> Vec<Write> {
        let own = self.hosts.get(sender).into_iter().flat_map(LiteMap::iter);
        let keys = own.flat_map(|(subscription, place)| {
            place.keys(&Owner {
                sender: sender.clone(),
                subscription: Arc::clone(subscription),
            })
        });
        let keys = keys.chain([Key::Heard(sender.clone())]);
        keys.map(|key| (key, Some(Value::Expired(at)))).collect()
    }
}

fn name(sender: &Sender) -> Name {
    (Arc::clone(&sender.credential), Arc::clone(&sender.host))
}

fn owner(batch: &Batch) -> Owner {
    Owner {
        sender: batch.sender.clone(),
        subscription: Arc::clone(&batch.subscription),
    }
}

fn just_after(at: Timestamp) -> Timestamp {
    at.saturating_add(SignedDuration::from_nanos(1))
        .unwrap_or(at)
}

fn merge_position(own: &mut Position, new: &Position) {
    if new.since > own.since {
        // Given out again since, perhaps from a lower number.
        own.logs.clone_from(&new.logs);
        (own.since, own.stored) = (new.since, new.stored);
    } else if new.since == own.since {
        for (log, number) in &new.logs {
            let own = own.logs.entry(log.clone()).or_default();
            *own = (*own).max(*number);
        }
        own.stored = own.stored.into_iter().chain(new.stored).min();
    }
    for (version, at) in &new.versions {
        match own.versions.iter_mut().find(|(own, _)| own == version) {
            Some((_, own)) => *own = (*own).max(*at),
            None => own.versions.push((version.clone(), *at)),
        }
    }
    own.versions.sort_by_key(|(_, at)| *at);
    let old = own.versions.len().saturating_sub(2);
    own.versions.drain(..old);
}

fn merge_restart(own: &mut Restart, new: &Restart) {
    own.logs = match (own.logs.take(), &new.logs) {
        (Some(own), Some(new)) => Some(own.union(new).cloned().collect()),
        _ => None,
    };
    own.at = own.at.max(new.at);
}

fn merge_heard(own: &mut Machine, new: &Machine) {
    own.asked = own.asked.max(new.asked);
    for (name, new) in &new.subscriptions {
        let own = own.subscriptions.entry(Arc::clone(name)).or_insert(*new);
        (own.at, own.given) = (own.at.max(new.at), own.given.max(new.given));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::server::wec::hash;

    fn sender() -> Sender {
        Sender {
            credential: "acme-windows".into(),
            host: "srv1.corp.acme.example".into(),
            machine: "srv1".into(),
        }
    }

    /// What's kept for a host that is late for ever has an end.
    #[test]
    fn late_events_are_forgotten_oldest_first_and_once_passed() {
        let mut positions = Positions::default();
        let start = Timestamp::UNIX_EPOCH;
        let definition = Definition {
            name: "windows".into(),
            query: [1; 16],
            logs: [("security".into(), "Security".to_owned())]
                .into_iter()
                .collect(),
            told: [1; 32],
            max_latency: Duration::from_mins(15),
        };
        let (given, writes) = positions.offer(start, &sender(), &definition);
        for (key, value) in &writes {
            positions.read(key, value.as_ref());
        }
        let batch = |records: std::ops::RangeInclusive<u64>| Batch {
            sender: sender(),
            subscription: "windows".into(),
            version: given.version.clone(),
            run: "R1".to_owned(),
            bookmark: Some(Bookmark {
                logs: [(
                    "security".to_owned(),
                    Mark {
                        record: *records.end(),
                        is_current: true,
                    },
                )]
                .into(),
            }),
            events: records
                .map(|record| Seen {
                    channel: "security".into(),
                    record: Some(record),
                    hash: hash(&[&record.to_be_bytes()]),
                })
                .collect(),
        };
        let kept = |positions: &mut Positions, records| {
            let (known, _) = positions.came(start, &batch(records));
            known.iter().filter(|known| **known).count()
        };

        for (at, records) in [101..=60_100, 60_101..=120_100].into_iter().enumerate() {
            let now = start + SignedDuration::from_secs(i64::try_from(at).unwrap());
            positions.confirmed(now, batch(records), true);
        }
        assert_eq!(kept(&mut positions, 101..=60_100), 0);
        assert_eq!(kept(&mut positions, 60_101..=120_100), 60_000);

        positions.confirmed(start, batch(60_101..=90_000), false);
        positions.confirmed(start, batch(90_001..=90_100), false);
        let left = kept(&mut positions, 60_101..=120_100);
        assert_eq!(left, 30_100, "90,000 is stored");
        positions.confirmed(start, batch(80_000..=90_010), true);
        assert_eq!(kept(&mut positions, 80_000..=90_000), 0);
    }

    /// A compacted topic keeps the last of two records alone, so a replica that knows
    /// more than the last writes it again.
    #[test]
    fn what_a_later_record_leaves_out_is_written_again() {
        let now: Timestamp = "2026-12-27T00:00:00Z".parse().unwrap();
        let owner = Owner {
            sender: sender(),
            subscription: "windows".into(),
        };
        let key = Key::Restart(owner.clone(), 1);
        let restart = |logs: &[&str]| {
            let logs = logs.iter().map(|log| Arc::from(*log)).collect();
            Value::Restart(Restart {
                logs: Some(logs),
                at: now,
            })
        };
        let both = restart(&["security", "system"]);
        let mut positions = Positions::default();
        positions.read(&key, Some(&restart(&["security"])));
        assert_eq!(positions.repairs(), []);
        positions.read(&key, Some(&restart(&["system"])));
        assert_eq!(positions.repairs(), [(key.clone(), Some(both.clone()))]);
        positions.read(&key, Some(&restart(&["system"])));
        positions.read(&key, Some(&both));
        assert_eq!(positions.repairs(), [], "another replica wrote it first");

        // The host may be heard from while its removal waits.
        let seen = |hours| {
            Some(Value::Expired(Some(
                now - SignedDuration::from_hours(hours),
            )))
        };
        positions.heard(now, &sender(), None);
        assert!(positions.is_back(&key, seen(1).as_ref()));
        assert!(!positions.is_back(&key, seen(0).as_ref()));
        assert!(!positions.is_back(&key, None), "one that replaced it");
    }

    /// The sizing in the docs comes from what this prints.
    #[test]
    fn a_host_takes_no_more_memory_than_it_is_sized_for() {
        const HOSTS: usize = 1000;
        const LOGS: usize = 17;
        let name = |at| format!("Microsoft-Windows-Component-{at:02}/Operational");
        let logs = (0..LOGS).map(|at| (name(at).to_lowercase().into(), name(at)));
        let logs: Logs = logs.collect();
        let definitions = [1, 2].map(|at| Definition {
            name: format!("windows-{at}").into(),
            query: [at; 16],
            logs: logs.clone(),
            told: [at; 32],
            max_latency: Duration::from_mins(15),
        });
        let channels: Vec<_> = logs.keys().cloned().collect();
        let record = |at: usize| (at / LOGS + 1) as u64;
        // The first leaves 40 out, and the second sends them.
        let (left, first): (Vec<_>, Vec<_>) = (0..290).partition(|at| at % 29 < 4);
        let batches = [
            (290, first),
            (500, left.into_iter().chain(290..500).collect()),
        ];
        let now = Timestamp::UNIX_EPOCH;
        let mut positions = Positions::default();
        let mut send = |sender: &Sender, definition: &Definition| {
            let (given, _) = positions.offer(now, sender, definition);
            for (end, events) in &batches {
                let place = |at: usize| Mark {
                    record: record(end - 1 - at),
                    is_current: true,
                };
                let places = channels.iter().enumerate();
                let places = places.map(|(at, log)| (log.to_string(), place(at)));
                let events = events.iter().map(|at| Seen {
                    channel: Arc::clone(&channels[at % LOGS]),
                    record: Some(record(*at)),
                    hash: hash(&[&at.to_be_bytes()]),
                });
                let batch = Batch {
                    sender: sender.clone(),
                    subscription: Arc::clone(&definition.name),
                    version: given.version.clone(),
                    run: "0123456789abcdef".to_owned(),
                    bookmark: Some(Bookmark {
                        logs: places.collect(),
                    }),
                    events: events.collect(),
                };
                positions.heard(now, sender, Some(&definition.name));
                positions.confirmed(now, batch, false);
            }
        };
        let info = allocation_counter::measure(|| {
            for host in 0..HOSTS {
                let name: Arc<str> = format!("srv{host}.corp.acme.example").into();
                let sender = Sender {
                    host: Arc::clone(&name),
                    machine: name,
                    ..sender()
                };
                for definition in &definitions {
                    send(&sender, definition);
                }
            }
        });
        let places = || positions.hosts.values().flat_map(Host::values);
        assert_eq!(places().count(), HOSTS * 2);
        let mut live = places().flat_map(|place| place.live.values());
        assert!(live.all(|live| live.last.len() == 40 && live.held.len() == LOGS));
        let each = info.bytes_current / (HOSTS as i64 * 2);
        println!("{each} bytes for each host and subscription");
        assert!(each <= 5 * 1024, "{each}");
    }

    #[test]
    fn a_removal_leaves_no_host_behind() {
        let mut positions = Positions::default();
        let owner = Owner {
            sender: sender(),
            subscription: "windows".into(),
        };
        let key = Key::Start(owner, 1);
        positions.read(&key, None);
        assert!(positions.hosts.is_empty());
        positions.read(&key, Some(&Value::Start));
        assert_eq!(positions.hosts.len(), 1);
        positions.read(&key, None);
        assert!(positions.hosts.is_empty());
    }

    /// A host that rejects one bookmark after another gets every event once an hour.
    #[test]
    fn a_host_that_rejects_a_bookmark_waits_for_the_next_one_it_does() {
        let start: Timestamp = "2026-12-27T00:00:00Z".parse().unwrap();
        let at = |minutes| start + SignedDuration::from_mins(minutes);
        let owner = Owner {
            sender: sender(),
            subscription: "windows".into(),
        };
        let mut positions = Positions::default();
        for (minutes, waits) in [(0, 0), (1, 60), (200, 200)] {
            let (_, write) = positions.rejected(at(minutes), &owner);
            let Some(Value::Restart(own)) = write else {
                panic!("no restart")
            };
            assert_eq!((own.logs, own.at), (None, at(waits)));
        }
    }

    /// A clock that was put back says nothing of how long a host was quiet.
    #[test]
    fn only_a_quiet_host_starts_afresh() {
        let definition = Definition {
            name: "windows".into(),
            query: [1; 16],
            logs: [("security".into(), "Security".to_owned())]
                .into_iter()
                .collect(),
            told: [1; 32],
            max_latency: Duration::from_mins(15),
        };
        let start = Timestamp::UNIX_EPOCH + SignedDuration::from_hours(24);
        for (hours, afresh) in [(-1, false), (0, false), (1, true)] {
            let mut positions = Positions::default();
            let mut ask = |at| positions.offer(at, &sender(), &definition).0.version;
            let first = ask(start);
            let again = ask(start + SignedDuration::from_hours(hours));
            assert_eq!(again != first, afresh, "{hours}");
        }
    }

    #[test]
    fn a_name_has_only_so_many_computers() {
        let now: Timestamp = "2026-12-27T00:00:00Z".parse().unwrap();
        let of = |machine: &str| Sender {
            machine: machine.into(),
            ..sender()
        };
        let definition = Definition {
            name: "windows".into(),
            query: [1; 16],
            logs: [("security".into(), "Security".to_owned())]
                .into_iter()
                .collect(),
            told: [1; 32],
            max_latency: Duration::from_mins(15),
        };
        let mut positions = Positions::default();
        let mut busy = String::new();
        for (at, machine) in ["old", "older", "busy"].into_iter().enumerate() {
            let hours = [30, 40, 23][at];
            let then = now - SignedDuration::from_hours(hours);
            assert_eq!(positions.admit(then, &of(machine), 3), Some(vec![]));
            let (given, _) = positions.offer(then, &of(machine), &definition);
            busy = given.version;
            positions.heard(then, &of(machine), None);
        }
        // One it knows always has its place.
        assert_eq!(positions.admit(now, &of("older"), 3), Some(vec![]));
        for (new, gone) in [("one", "older"), ("two", "old")] {
            let writes = positions.admit(now, &of(new), 3).unwrap();
            let is_gone = |(key, value): &Write| {
                matches!(key, Key::Position(..) | Key::Heard(_))
                    && *key.sender() == of(gone)
                    && matches!(value, Some(Value::Expired(Some(_))))
            };
            assert!(
                writes.len() == 2 && writes.iter().all(is_gone),
                "{writes:?}"
            );
            for (key, _) in &writes {
                positions.read(key, None);
            }
            positions.heard(now, &of(new), None);
        }
        assert_eq!(positions.admit(now, &of("three"), 3), None);
        // One of the two it would replace isn't idle, so neither goes.
        let later = now + SignedDuration::from_hours(2);
        assert_eq!(positions.admit(later, &of("three"), 2), None);
        assert!(positions.takes(later, &of("busy"), "windows", &busy));
        assert_eq!(positions.admit(now, &of("three"), 4), Some(vec![]));
    }
}
