// Project:   dfe-receiver
// File:      src/server/wec/subscription.rs
// Purpose:   Give each Windows host its subscriptions, and take what it says of them
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The subscriptions each host has.
//!
//! [`Positions`] says where a host is up to. This puts it between the listener
//! and a [`Store`], and builds what a host is told.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use jiff::{SignedDuration, Timestamp};
use parking_lot::Mutex;
use tokio::time::{Instant, timeout_at};

use super::bookmark::{NOT_READ, Owner, Store, Write};
use super::envelope::{Bookmark, Place};
use super::position::{Definition, Positions};
use super::reply::{self, DeliverySignIn, Fault, Later, MAX_RUN, Offer, Start, fresh_run, guid};
use super::{Batch, Missing, Note, Sender, Subscriptions, hash, queries};
use crate::config::WecConfig;
use crate::config::wec::{Names, SILENT_UNTIL_SECS};

/// How long an answer waits for the store, inside the 60 s a host gives it.
const STORE_WITHIN: Duration = Duration::from_secs(20);
/// How long a batch waits for it, and then goes on without it.
const BATCH_WITHIN: Duration = Duration::from_secs(2);
/// How long batches don't wait at all once that has failed.
const NOT_TRIED: Duration = Duration::from_secs(5);
/// The most bytes every subscription together may take in one answer, under
/// what a host does.
const LARGEST_ANSWER: usize = 400_000;
/// The smallest envelope DSP0226 lets a host ask for.
const SMALLEST_ENVELOPE: usize = 8192;
/// What a computer gets whose name is held by as many as it may be.
pub(super) const NAME_TAKEN: Later =
    Later::new("machines", "Too many computers sign in under this name.");
/// How long a quiet host is counted for.
const LET_GO: SignedDuration = SignedDuration::from_secs(SILENT_UNTIL_SECS.cast_signed());
const NOT_STORED: Later = Later::new("store", "Where this host starts could not be stored yet.");

/// The subscriptions, over the store that remembers where hosts are up to.
pub struct Subscribed<S> {
    definitions: ArcSwap<Vec<Defined>>,
    /// The most computers of one name.
    machines: AtomicUsize,
    positions: Arc<Mutex<Positions>>,
    store: S,
    /// When a batch last failed to read the store.
    failed: Mutex<Option<Instant>>,
}

/// One subscription of the config, ready to be given out.
#[derive(Debug)]
struct Defined {
    definition: Definition,
    /// The GUID its deliveries are posted under.
    id: String,
    query: Arc<str>,
    /// The most bytes it takes in an answer.
    bytes: usize,
    /// The hosts it's for, `None` for every one.
    names: Option<Names>,
}

impl Defined {
    async fn all(config: &WecConfig) -> Result<Vec<Self>, String> {
        let mut all = Vec::new();
        for (name, own) in &config.resolved_subscriptions() {
            let named = |e: String| format!("subscriptions.{name}: {e}");
            let (query, logs) = queries::load(own).await.map_err(named)?;
            let seconds = own.max_latency_secs.to_be_bytes();
            let id = guid(hash(&[b"id", name.as_bytes()]));
            all.push(Self {
                bytes: largest(name, &id, &query, &logs),
                id,
                definition: Definition {
                    name: name.as_str().into(),
                    query: hash(&[query.as_bytes()]),
                    logs,
                    told: hash(&[name.as_bytes(), query.as_bytes(), &seconds]),
                    max_latency: Duration::from_secs(own.max_latency_secs),
                },
                names: (!own.names.is_empty())
                    .then(|| Names::parse(&own.names))
                    .transpose()
                    .map_err(named)?,
                query,
            });
        }
        let bytes: usize = all.iter().map(|own| own.bytes).sum();
        if bytes > LARGEST_ANSWER {
            return Err(format!(
                "the subscriptions can take {bytes} bytes in one answer, over the {LARGEST_ANSWER} \
                 that fit"
            ));
        }
        Ok(all)
    }

    fn is_for(&self, host: &str) -> bool {
        self.names.as_ref().is_none_or(|names| names.take(host))
    }

    /// The definition as a host that signs in as `sign_in` says is told it.
    fn told(&self, sign_in: &DeliverySignIn) -> Definition {
        let mut parts: Vec<&[u8]> = vec![&self.definition.told];
        if let DeliverySignIn::Certificate(thumbprint) = sign_in {
            parts.push(b"certificate");
            parts.push(thumbprint.as_bytes());
        }
        Definition {
            told: hash(&parts),
            ..self.definition.clone()
        }
    }
}

/// The most bytes an answer with one subscription alone can take in UTF-16.
fn largest(name: &str, id: &str, query: &Arc<str>, logs: &queries::Logs) -> usize {
    let place = Place {
        record: u64::MAX,
        is_current: false,
    };
    let logs = logs.values().map(|log| (log.clone(), place));
    let offer = Offer {
        name: name.into(),
        id: id.to_owned(),
        version: guid([0; 16]),
        run: "0".repeat(MAX_RUN),
        message_id: guid([0; 16]),
        query: Arc::clone(query),
        max_latency: Duration::MAX,
        start: Start::After(Bookmark {
            logs: logs.collect(),
        }),
    };
    let sign_in = DeliverySignIn::Certificate("0".repeat(40));
    let base = format!("https://{}:65535", "a".repeat(253));
    let answer = reply::enumerate(Some(&base), &base, &sign_in, &[offer]);
    2 * answer.encode_utf16().count()
}

/// Our Subscribe's `MessageID`: a hash any replica can match, then 4 random
/// bytes.
fn message_id(sender: &Sender, name: &str, version: &str) -> String {
    let mut id = known(sender, name, version);
    if let Some((_, random)) = id.split_last_chunk_mut::<4>() {
        // A failed read leaves the hash's own bytes, and nothing compares them.
        let _ = aws_lc_rs::rand::fill(random);
    }
    guid(id)
}

fn known(sender: &Sender, name: &str, version: &str) -> [u8; 16] {
    hash(&[
        sender.credential.as_bytes(),
        sender.host.as_bytes(),
        sender.machine.as_bytes(),
        name.as_bytes(),
        version.as_bytes(),
    ])
}

impl<S: Store> Subscribed<S> {
    /// The subscriptions `config` has, over `store`, which was opened over
    /// `positions`.
    ///
    /// # Errors
    ///
    /// A message naming the subscription whose query can't be used.
    pub async fn new(
        config: &WecConfig,
        positions: Arc<Mutex<Positions>>,
        store: S,
    ) -> Result<Self, String> {
        Ok(Self {
            definitions: ArcSwap::from_pointee(Defined::all(config).await?),
            machines: AtomicUsize::new(config.bookmarks.max_machines),
            positions,
            store,
            failed: Mutex::default(),
        })
    }

    /// Run `change` on the positions and have what it leaves written.
    fn write<T>(&self, change: impl FnOnce(&mut Positions, Timestamp) -> (T, Vec<Write>)) -> T {
        let mut positions = self.positions.lock();
        let (out, writes) = change(&mut positions, Timestamp::now());
        // Queued under the lock, so no older write of a key comes after a newer.
        self.store.write(writes);
        out
    }

    /// Bring the positions up to what the store has, by `ends`.
    async fn read(&self, ends: Instant) -> Result<(), &'static str> {
        let read = timeout_at(ends, self.store.read());
        read.await.map_err(|_| NOT_READ)?
    }
}

impl<S: Store> Subscriptions for Subscribed<S> {
    async fn reload(&self, config: &WecConfig) -> Result<(), String> {
        self.definitions.store(Defined::all(config).await?.into());
        let machines = config.bookmarks.max_machines;
        self.machines.store(machines, Ordering::Relaxed);
        Ok(())
    }

    fn is_ready(&self) -> bool {
        self.store.is_ready()
    }

    async fn expire(&self, config: &WecConfig) {
        // Another replica may have heard from a host this one hasn't.
        if self.read(Instant::now() + BATCH_WITHIN).await.is_ok() {
            let days = i64::from(config.bookmarks.expire_after_days);
            let after = SignedDuration::from_hours(24 * days);
            self.write(|positions, now| ((), positions.expire(now, after)));
        }
    }

    async fn missing(&self, config: &WecConfig) -> Option<Missing> {
        self.read(Instant::now() + BATCH_WITHIN).await.ok()?;
        let secs = |own: u64| SignedDuration::try_from(Duration::from_secs(own));
        let allowed = |host: &str| secs(config.silent_after_secs(host)).unwrap_or(LET_GO);
        let least = config.silent_after.iter().map(|own| own.secs);
        let least = secs(least.min().unwrap_or(u64::MAX)).unwrap_or(LET_GO);
        let least = least.min(allowed(""));
        let definitions = self.definitions.load_full();
        let own = definitions.iter().map(|own| &own.definition);
        let own = own.filter(|own| own.logs.contains_key("security"));
        let names: BTreeSet<_> = own.map(|own| Arc::clone(&own.name)).collect();
        let (mut quiet, no_security) = {
            let (positions, now) = (self.positions.lock(), Timestamp::now());
            let day = SignedDuration::from_hours(24);
            (
                positions.quiet(now, least),
                positions.without("security", &names, now, day),
            )
        };
        quiet.retain(|(host, quiet)| *quiet > allowed(host) && *quiet <= LET_GO);
        let newest = quiet.iter().min_by_key(|(_, quiet)| *quiet);
        Some(Missing {
            silent: (quiet.len(), newest.map(|(host, _)| Arc::clone(host))),
            no_security: (no_security.len(), no_security.into_iter().min()),
        })
    }

    async fn offers(
        &self,
        sender: &Sender,
        sign_in: &DeliverySignIn,
        most: usize,
        room: usize,
    ) -> Result<Vec<Offer>, Fault<'static>> {
        let definitions = self.definitions.load_full();
        let own = definitions.iter().filter(|own| own.is_for(&sender.host));
        let own: Vec<_> = own.collect();
        if room < SMALLEST_ENVELOPE {
            return Err(Fault::EncodingLimit("MinimumEnvelopeLimit"));
        }
        if own.iter().map(|own| own.bytes).sum::<usize>() > room {
            return Err(Fault::EncodingLimit("MaxEnvelopeSize"));
        }
        if own.len() > most {
            return Err(Fault::NoPull);
        }
        let ends = Instant::now() + STORE_WITHIN;
        let landed = async || {
            let landed = timeout_at(ends, self.store.landed(sender));
            landed.await.map_err(|_| Fault::TimedOut(NOT_STORED))
        };
        // What it's given can't rest on a record whose removal still waits.
        landed().await?;
        let read = self.read(ends).await;
        read.map_err(|text| Fault::TimedOut(Later::new("store", text)))?;
        let run = fresh_run();
        let machines = self.machines.load(Ordering::Relaxed);
        let offers = self.write(|positions, now| {
            let Some(mut writes) = positions.admit(now, sender, machines) else {
                return (None, Vec::new());
            };
            let offers: Vec<Offer> = own
                .iter()
                .map(|own| {
                    let definition = own.told(sign_in);
                    let (given, more) = positions.offer(now, sender, &definition);
                    writes.extend(more);
                    Offer {
                        name: Arc::clone(&definition.name),
                        id: own.id.clone(),
                        message_id: message_id(sender, &definition.name, &given.version),
                        run: run.clone(),
                        query: Arc::clone(&own.query),
                        max_latency: definition.max_latency,
                        version: given.version,
                        start: given.start,
                    }
                })
                .collect();
            writes.push(positions.heard(now, sender, None));
            (Some(offers), writes)
        });
        let offers = offers.ok_or(Fault::TimedOut(NAME_TAKEN))?;
        // A host told what no other replica can know loses events when this one dies.
        landed().await?;
        Ok(offers)
    }

    fn find(&self, sender: &Sender, id: &str, version: &str) -> Option<Arc<str>> {
        let definitions = self.definitions.load();
        let mut all = definitions.iter();
        let own = all.find(|own| own.id.eq_ignore_ascii_case(id))?;
        let name = &own.definition.name;
        let now = Timestamp::now();
        let takes = self.positions.lock().takes(now, sender, name, version);
        takes.then(|| Arc::clone(name))
    }

    async fn stored(&self, batch: &Batch) -> Vec<bool> {
        let tries = {
            let mut failed = self.failed.lock();
            let tries = failed.is_none_or(|at| at.elapsed() >= NOT_TRIED);
            if tries && failed.is_some() {
                // The others go on while this one tries again.
                *failed = Some(Instant::now());
            }
            tries
        };
        if tries {
            // Only the newest number, which another replica may have stored, shows
            // that a log began again.
            let read = self.read(Instant::now() + BATCH_WITHIN).await;
            *self.failed.lock() = read.is_err().then(Instant::now);
        }
        self.write(|positions, now| positions.came(now, batch))
    }

    async fn confirmed(&self, batch: Batch, late: bool) {
        let sender = batch.sender.clone();
        let waits = self.write(|positions, now| {
            let heard = positions.heard(now, &sender, Some(&batch.subscription));
            let mut settled = positions.confirmed(now, batch, late);
            settled.writes.push(heard);
            (settled.waits, settled.writes)
        });
        if waits {
            self.store.landed(&sender).await;
        }
    }

    async fn refused(&self, batch: &Batch) {
        self.write(|positions, _| ((), positions.refused(batch).into_iter().collect()));
    }

    async fn noted(&self, sender: &Sender, name: &str, version: &str, note: Note) {
        let definitions = self.definitions.load_full();
        let mut all = definitions.iter();
        let Some(own) = all.find(|own| *own.definition.name == *name) else {
            return;
        };
        self.write(|positions, now| {
            let write = match note {
                Note::Ended => positions.ended(sender, &own.definition, version),
                Note::Heartbeat | Note::Dropped(_) => {
                    Some(positions.heard(now, sender, Some(&own.definition.name)))
                }
            };
            ((), write.into_iter().collect())
        });
    }

    async fn rejected(&self, sender: &Sender, message_id: &str) -> bool {
        // Another replica may have given it out.
        if self.read(Instant::now() + STORE_WITHIN).await.is_err() {
            return false;
        }
        let definitions = self.definitions.load_full();
        let id = message_id.rsplit(':').next().unwrap_or_default();
        let id = id.to_ascii_uppercase();
        self.write(|positions, now| {
            let mut writes = Vec::new();
            for own in definitions.iter() {
                let name = &own.definition.name;
                let ours = positions.last_given(sender, name).is_some_and(|version| {
                    let known = guid(known(sender, name, version));
                    // Two digits for each random byte at the end.
                    let hash = known.len() - 8;
                    id.get(..hash) == known.get(..hash)
                });
                if ours {
                    let owner = Owner {
                        sender: sender.clone(),
                        subscription: Arc::clone(name),
                    };
                    writes.push(positions.rejected(now, &owner));
                }
            }
            (!writes.is_empty(), writes)
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(super) mod tests {
    use std::future::ready;
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::config::wec::{WecSilentAfter, WecSubscription};
    use crate::server::wec::Seen;
    use crate::server::wec::bookmark::{Key, Value, kept};
    use crate::server::wec::envelope::Bookmark;

    /// A replica's share of a store in memory.
    pub(in crate::server::wec) struct Share {
        memory: Arc<Memory>,
        positions: Arc<Mutex<Positions>>,
    }

    /// A store in memory that replicas share.
    #[derive(Default)]
    pub(in crate::server::wec) struct Memory {
        written: Mutex<Vec<Write>>,
        /// It can't be read.
        down: AtomicBool,
        /// Nothing it's given lands, which it was given something of.
        stuck: AtomicBool,
        waits: AtomicBool,
    }

    impl Memory {
        pub(in crate::server::wec) async fn replica(
            self: &Arc<Self>,
            config: &WecConfig,
        ) -> Subscribed<Share> {
            let positions = Arc::default();
            let share = Share {
                memory: Arc::clone(self),
                positions: Arc::clone(&positions),
            };
            Subscribed::new(config, positions, share).await.unwrap()
        }
    }

    impl Store for Share {
        fn read(&self) -> impl Future<Output = Result<(), &'static str>> + Send {
            if self.memory.down.load(Ordering::Relaxed) {
                return ready(Err("down"));
            }
            let mut positions = self.positions.lock();
            for (key, value) in self.memory.written.lock().iter() {
                positions.read(key, kept(value.as_ref()));
            }
            ready(Ok(()))
        }

        fn write(&self, writes: Vec<Write>) {
            if self.memory.stuck.load(Ordering::Relaxed) {
                self.memory.waits.store(true, Ordering::Relaxed);
            } else {
                self.memory.written.lock().extend(writes);
            }
        }

        async fn landed(&self, _: &Sender) {
            if self.memory.waits.load(Ordering::Relaxed) {
                std::future::pending::<()>().await;
            }
        }

        fn is_ready(&self) -> bool {
            true
        }
    }

    const HOST: &str = "srv1.corp.acme.example";
    const KERBEROS: DeliverySignIn = DeliverySignIn::Kerberos;

    fn sender(host: &str) -> Sender {
        Sender {
            credential: "acme-windows".into(),
            host: host.into(),
            machine: host.into(),
        }
    }

    fn a_set() -> WecSubscription {
        WecSubscription {
            query_set: Some("windows-medium".to_owned()),
            ..WecSubscription::default()
        }
    }

    async fn ask(
        own: &Subscribed<Share>,
        host: &Sender,
        sign_in: &DeliverySignIn,
    ) -> Result<Vec<Offer>, Fault<'static>> {
        own.offers(host, sign_in, 32_000, reply::MAX_ENVELOPE).await
    }

    fn batch(offer: &Offer, records: std::ops::RangeInclusive<u64>) -> Batch {
        let newest = records.end();
        let list = format!(
            r#"<BookmarkList><Bookmark Channel="Security" RecordId="{newest}" IsCurrent="true"/></BookmarkList>"#
        );
        let event = |record: u64| Seen {
            channel: "security".into(),
            record: Some(record),
            hash: hash(&[&record.to_be_bytes()]),
        };
        Batch {
            sender: sender(HOST),
            subscription: Arc::clone(&offer.name),
            version: offer.version.clone(),
            run: offer.run.clone(),
            bookmark: Bookmark::parse(&list),
            events: records.map(event).collect(),
        }
    }

    fn number(offer: &Offer) -> u64 {
        match &offer.start {
            Start::Earliest => 0,
            Start::After(bookmark) => bookmark.logs["Security"].record,
        }
    }

    #[tokio::test]
    async fn a_host_goes_on_at_any_replica_from_where_it_was() {
        let store = Arc::new(Memory::default());
        let config = WecConfig::default();
        let one = store.replica(&config).await;
        let two = store.replica(&config).await;
        let host = sender(HOST);

        let offers = ask(&one, &host, &KERBEROS).await.unwrap();
        let names: Vec<_> = offers.iter().map(|own| &*own.name).collect();
        assert_eq!(names, ["windows", "windows-urgent"]);
        assert!(offers.iter().all(|own| own.start == Start::Earliest));
        let windows = &offers[0];

        let other = sender("srv2.corp.acme.example");
        ask(&two, &other, &KERBEROS).await.unwrap();
        let (id, version) = (windows.id.to_lowercase(), &windows.version);
        for own in [&one, &two] {
            assert_eq!(own.find(&host, &id, version).as_deref(), Some("windows"));
            assert_eq!(own.find(&host, &id, &offers[1].version), None);
            assert_eq!(own.find(&host, "another", version), None);
            assert_eq!(own.find(&sender("srv3"), &id, version), None);
        }

        one.confirmed(batch(windows, 1..=10), false).await;
        one.confirmed(batch(windows, 11..=20), false).await;
        let again = ask(&two, &host, &KERBEROS).await.unwrap();
        assert_eq!(number(&again[0]), 10);
        assert_eq!(again[0].version, *version);
        assert_ne!(again[0].run, windows.run);
    }

    /// A replica that never read a host's number takes the first batch of a log
    /// whose numbers started again.
    #[tokio::test]
    async fn a_batch_is_held_to_what_another_replica_stored() {
        for (down, starts) in [(false, 0), (true, 10)] {
            let store = Arc::new(Memory::default());
            let config = WecConfig::default();
            let one = store.replica(&config).await;
            let two = store.replica(&config).await;
            let host = sender(HOST);
            ask(&two, &host, &KERBEROS).await.unwrap();
            let offer = ask(&one, &host, &KERBEROS).await.unwrap().remove(0);
            one.confirmed(batch(&offer, 1..=10), false).await;
            one.confirmed(batch(&offer, 11..=20), false).await;

            store.down.store(down, Ordering::Relaxed);
            let first = batch(&offer, 1..=5);
            assert_eq!(two.stored(&first).await, [false; 5], "it goes on anyway");
            two.confirmed(first, false).await;
            store.down.store(false, Ordering::Relaxed);
            let next = ask(&two, &host, &KERBEROS).await.unwrap().remove(0);
            assert_eq!(number(&next), starts, "down: {down}");
        }
    }

    #[tokio::test]
    async fn a_host_is_given_a_new_version_when_what_it_was_told_changes() {
        let store = Arc::new(Memory::default());
        let config = WecConfig::default();
        let own = store.replica(&config).await;
        let host = sender(HOST);
        let certificate = |ca: &str| DeliverySignIn::Certificate(ca.to_owned());
        let cases = [
            KERBEROS,
            certificate(""),
            certificate("AB"),
            certificate("CD"),
        ];
        let mut versions = Vec::new();
        for sign_in in &cases {
            let offer = ask(&own, &host, sign_in).await.unwrap().remove(0);
            versions.push(offer.version);
        }
        let sign_in = certificate("CD");
        let offer = ask(&own, &host, &sign_in).await.unwrap().remove(0);
        assert_eq!(offer.version, versions[3]);
        for (version, takes) in versions.iter().zip([false, false, true, true]) {
            let found = own.find(&host, &offer.id, version).is_some();
            assert_eq!(found, takes, "{version}");
        }

        // The host drops the version before once it has the new one.
        for (ended, starts_afresh) in [(2, false), (3, true)] {
            let version = &versions[ended];
            own.noted(&host, "windows", version, Note::Ended).await;
            let offer = ask(&own, &host, &sign_in).await.unwrap().remove(0);
            assert_eq!(offer.version != versions[3], starts_afresh, "{ended}");
            if starts_afresh {
                versions.push(offer.version);
            }
        }

        let mut slower = config.clone();
        slower.subscriptions = config.resolved_subscriptions();
        let windows = slower.subscriptions.get_mut("windows").unwrap();
        windows.max_latency_secs = 60;
        own.reload(&slower).await.unwrap();
        let offer = ask(&own, &host, &sign_in).await.unwrap().remove(0);
        assert!(!versions.contains(&offer.version));
    }

    #[tokio::test]
    async fn a_renamed_subscription_is_a_new_version_at_a_new_address() {
        let one = a_set();
        let named = |names: [&str; 2]| WecConfig {
            subscriptions: names.map(|name| (name.to_owned(), one.clone())).into(),
            ..WecConfig::default()
        };
        let store = Arc::new(Memory::default());
        let own = store.replica(&named(["a", "b"])).await;
        let host = sender(HOST);
        let before = ask(&own, &host, &KERBEROS).await.unwrap();
        assert_ne!(before[0].version, before[1].version);
        own.reload(&named(["b", "c"])).await.unwrap();
        let after = ask(&own, &host, &KERBEROS).await.unwrap();
        assert_eq!(
            (&after[0].id, &after[0].version),
            (&before[1].id, &before[1].version)
        );
        assert!(before.iter().all(|own| own.version != after[1].version));
    }

    #[tokio::test]
    async fn a_host_that_can_not_take_the_answer_is_told_before_anything_is_written() {
        let store = Arc::new(Memory::default());
        let own = store.replica(&WecConfig::default()).await;
        let host = sender(HOST);
        let small = Fault::EncodingLimit("MinimumEnvelopeLimit");
        let whole = Fault::EncodingLimit("MaxEnvelopeSize");
        for (most, room, fault) in [
            (2, 8191, small),
            (2, 8192, whole),
            (1, 512_000, Fault::NoPull),
        ] {
            let answer = own.offers(&host, &KERBEROS, most, room).await;
            assert_eq!(answer.err(), Some(fault), "{most} {room}");
        }
        assert!(store.written.lock().is_empty());
        let definitions = own.definitions.load_full();
        let room = definitions.iter().map(|own| own.bytes).sum();
        assert!(room < 100_000, "{room}");
        let offers = own.offers(&host, &KERBEROS, 2, room).await.unwrap();
        let answer = reply::enumerate(None, "https://a", &KERBEROS, &offers);
        assert!(2 * answer.len() < room);

        // Too much for any host.
        let own = |at| (format!("s{at}"), a_set());
        let config = WecConfig {
            subscriptions: (0..40).map(own).collect(),
            ..WecConfig::default()
        };
        let refused = Defined::all(&config).await.unwrap_err();
        assert!(refused.contains("that fit"), "{refused}");
    }

    #[tokio::test]
    async fn a_bookmark_its_host_rejects_is_not_given_again() {
        for ended in [false, true] {
            let store = Arc::new(Memory::default());
            let own = store.replica(&WecConfig::default()).await;
            let host = sender(HOST);
            let first = ask(&own, &host, &KERBEROS).await.unwrap().remove(0);
            assert!(!own.rejected(&host, &first.message_id).await, "no bookmark");
            own.confirmed(batch(&first, 1..=10), false).await;
            own.confirmed(batch(&first, 11..=20), false).await;

            let second = ask(&own, &host, &KERBEROS).await.unwrap().remove(0);
            assert_eq!(number(&second), 10);
            if ended {
                let version = &second.version;
                own.noted(&host, "windows", version, Note::Ended).await;
            }
            for not_ours in ["", "uuid:", "\u{e9}", &fresh_run()] {
                assert!(!own.rejected(&host, not_ours).await, "{not_ours}");
            }
            let ours = format!("UUID:{}", second.message_id.to_lowercase());
            assert!(!own.rejected(&sender("srv2"), &ours).await);
            // The host may fault at a replica that never gave it anything, after
            // more of its events are confirmed.
            own.confirmed(batch(&second, 21..=30), false).await;
            let other = store.replica(&WecConfig::default()).await;
            assert!(other.rejected(&host, &ours).await, "{ended}");
            assert!(!other.rejected(&host, &ours).await, "said at once twice");

            let third = ask(&own, &host, &KERBEROS).await.unwrap().remove(0);
            assert_eq!(third.start, Start::Earliest);
            assert_ne!(third.version, second.version);
            assert!(!own.rejected(&host, &ours).await, "said twice");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_host_is_told_nothing_the_store_does_not_have() {
        let store = Arc::new(Memory::default());
        let own = store.replica(&WecConfig::default()).await;
        let host = sender(HOST);
        store.stuck.store(true, Ordering::Relaxed);
        // What it's given waits to land, and then so does what it was given before.
        for _ in 0..2 {
            assert!(!store.waits.load(Ordering::Relaxed) || store.written.lock().is_empty());
            let answer = ask(&own, &host, &KERBEROS).await;
            assert_eq!(answer.err(), Some(Fault::TimedOut(NOT_STORED)));
            assert!(store.waits.load(Ordering::Relaxed));
        }
        store.waits.store(false, Ordering::Relaxed);
        store.down.store(true, Ordering::Relaxed);
        assert_eq!(
            ask(&own, &host, &KERBEROS).await.err(),
            Some(Fault::TimedOut(Later::new("store", "down")))
        );
    }

    #[tokio::test]
    async fn a_subscription_goes_to_the_hosts_it_names() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("query.xml");
        let mut config = WecConfig::default();
        let one = WecSubscription {
            query_file: Some(file.to_str().unwrap().to_owned()),
            names: vec!["dc*.corp.acme.example".to_owned()],
            ..WecSubscription::default()
        };
        config.subscriptions.insert("dc".to_owned(), one);
        let query =
            r#"<QueryList><Query Id="0"><Select Path="Security">*</Select></Query></QueryList>"#;
        std::fs::write(&file, query).unwrap();
        let store = Arc::new(Memory::default());
        let own = store.replica(&config).await;
        for (host, want) in [("dc1.corp.acme.example", 1), (HOST, 0)] {
            let offers = ask(&own, &sender(host), &KERBEROS).await.unwrap();
            assert_eq!(offers.len(), want, "{host}");
        }
        let written = store.written.lock().clone();
        let positions = written
            .iter()
            .filter(|(key, _)| matches!(key, Key::Position(..)));
        assert_eq!(positions.count(), 1);

        std::fs::remove_file(&file).unwrap();
        let refused = own.reload(&config).await.unwrap_err();
        assert!(refused.starts_with("subscriptions.dc: "), "{refused}");
        let host = sender("dc1.corp.acme.example");
        assert_eq!(ask(&own, &host, &KERBEROS).await.unwrap().len(), 1);
    }

    /// Windows' own event 111 comes with no log and no number.
    #[tokio::test]
    async fn an_event_of_no_log_stores_nothing() {
        let store = Arc::new(Memory::default());
        let own = store.replica(&WecConfig::default()).await;
        let host = sender(HOST);
        let offer = ask(&own, &host, &KERBEROS).await.unwrap().remove(0);
        let list = r#"<BookmarkList Direction="backward"><Bookmark Channel="Security" RecordId="717" IsCurrent="true"/></BookmarkList>"#;
        let bookmark = Bookmark::parse(list);
        assert!(bookmark.is_some());
        for hash in [[1; 16], [2; 16]] {
            let event = Seen {
                channel: "".into(),
                record: None,
                hash,
            };
            let batch = Batch {
                bookmark: bookmark.clone(),
                events: vec![event],
                ..batch(&offer, 1..=1)
            };
            assert_eq!(own.stored(&batch).await, [false]);
            own.confirmed(batch, false).await;
        }
        let other = store.replica(&WecConfig::default()).await;
        let again = ask(&other, &host, &KERBEROS).await.unwrap().remove(0);
        assert_eq!(number(&again), 0);
    }

    /// A host is counted while it calls and has sent no Security event for a day
    /// since it was asked for them.
    #[tokio::test]
    async fn a_host_whose_security_log_never_arrives_is_counted() {
        let config = WecConfig::default();
        let own = Arc::new(Memory::default()).replica(&config).await;
        let given = own.definitions.load()[0].definition.clone();
        for (host, asked, heard, log) in [
            ("no-log", 25, 0, None),
            ("other-log", 25, 0, Some("system")),
            ("has-it", 25, 0, Some("security")),
            ("new", 23, 0, None),
            ("gone", 60, 25, None),
        ] {
            let sender = sender(host);
            let offer = own.write(|positions, now| {
                let then = now - SignedDuration::from_hours(asked);
                let (offer, mut writes) = positions.offer(then, &sender, &given);
                let last = now - SignedDuration::from_hours(heard);
                writes.push(positions.heard(last, &sender, Some(&given.name)));
                (offer, writes)
            });
            let run = fresh_run();
            for newest in [1, 2] {
                let Some(log) = log else { break };
                let list = format!(
                    r#"<BookmarkList><Bookmark Channel="{log}" RecordId="{newest}" IsCurrent="true"/></BookmarkList>"#
                );
                let batch = Batch {
                    sender: sender.clone(),
                    subscription: Arc::clone(&given.name),
                    version: offer.version.clone(),
                    run: run.clone(),
                    bookmark: Bookmark::parse(&list),
                    events: vec![Seen {
                        channel: log.into(),
                        record: Some(newest),
                        hash: hash(&[&newest.to_be_bytes()]),
                    }],
                };
                own.confirmed(batch, false).await;
            }
        }
        let missing = own.missing(&config).await.unwrap();
        assert_eq!(missing.no_security, (2, Some("no-log".into())));
    }

    /// Hosts are counted once quiet for as long as they may be, and forgotten after
    /// the days they're kept.
    #[tokio::test]
    async fn quiet_hosts_are_counted_and_then_forgotten() {
        let config = WecConfig {
            silent_after: vec![WecSilentAfter {
                names: vec!["dc*".to_owned()],
                secs: 2700,
            }],
            ..WecConfig::default()
        };
        let store = Arc::new(Memory::default());
        let own = store.replica(&config).await;
        for (host, hours) in [
            ("dc1", 1),
            ("dc2", 0),
            ("srv1", 95),
            ("srv2", 97),
            ("srv3", 15 * 24),
            ("srv4", 91 * 24),
        ] {
            own.write(|positions, now| {
                let then = now - SignedDuration::from_hours(hours);
                ((), vec![positions.heard(then, &sender(host), None)])
            });
        }
        let silent = (2, Some("dc1".into()));
        assert_eq!(own.missing(&config).await.unwrap().silent, silent);
        store.down.store(true, Ordering::Relaxed);
        assert_eq!(own.missing(&config).await, None);
        store.down.store(false, Ordering::Relaxed);
        own.expire(&config).await;
        let written = store.written.lock();
        let is_gone = |(key, value): &&Write| {
            matches!(key, Key::Heard(own) if *own.host == *"srv4")
                && matches!(value, Some(Value::Expired(_)))
        };
        assert_eq!(written.iter().filter(is_gone).count(), 1);
        assert_eq!(
            written
                .iter()
                .filter(|(_, value)| matches!(value, Some(Value::Expired(_))))
                .count(),
            1
        );
    }
}
