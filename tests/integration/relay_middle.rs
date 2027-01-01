// Project:   dfe-receiver
// File:      tests/integration/relay_middle.rs
// Purpose:   Sites that reach central through a receiver between them
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each site, the middle and central run as processes of their own, and central
//! writes to a real Kafka.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::large_futures)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use dfe_receiver::config::{AuthMode, Config, OrgBinding};
use dfe_receiver::relay::block::{HOPS_HEADER, SITE_HEADER, now_ms};
use dfe_receiver::relay::config::{RelayBinding, RelayWrites};
use dfe_receiver::relay::metrics::{DEAD_LETTERED, LETTERS, STORED};
use dfe_receiver::tenancy::Listener;
use scalo::rules::{MatchConfig, RuleConfig, SetAction};
use scalo::transport::otlp::OtlpProtocol;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::common::peers::{Cases, Receiver, Reload, free_addr};
use crate::common::{
    KafkaHandle, KafkaTestConfig, create_topic, eventually, kafka_backend, test_topic_suffix,
};
use crate::relay::over_otlp::{Port, listening, record_of, send_as};
use crate::relay::{DEAD, config, dead_letters, held};
use crate::relay_outbound::{Proxy, Turn, Way};
use crate::relay_site::{PATIENCE, Posted, REQUEST, Sender, check, landed, sending};

/// A receiver with a name, and the one pair its own records are filed under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Party {
    id: &'static str,
    org: &'static str,
    source: &'static str,
    /// The first of its requests, which keeps its numbers apart from the others'.
    first: u64,
}

const MIDDLE: Party = Party {
    id: "middle",
    org: "hq",
    source: "mail",
    first: 0,
};
const SITE_A: Party = Party {
    id: "site-a",
    org: "acme",
    source: "web",
    first: 1_000,
};
const SITE_B: Party = Party {
    id: "site-b",
    org: "beta",
    source: "dns",
    first: 2_000,
};
/// Shares a topic with [`SITE_A`].
const SITE_C: Party = Party {
    id: "site-c",
    org: "gamma",
    source: "web",
    first: 3_000,
};
/// The middle learns of it on a reload.
const SITE_D: Party = Party {
    id: "site-d",
    org: "delta",
    source: "dns",
    first: 4_000,
};
/// A middle itself, which passes on the records of [`SITE_A`].
const OUTER: Party = Party {
    id: "outer",
    org: "rim",
    source: "mail",
    first: 5_000,
};
const THREE: [Party; 3] = [SITE_A, SITE_B, SITE_C];
/// Every site central knows behind the middle.
const BEHIND: [Party; 5] = [SITE_A, SITE_B, SITE_C, SITE_D, OUTER];

impl Party {
    fn token(self) -> String {
        format!("token-{}-0123456789", self.id)
    }

    /// Its credential, which may pass on the records of `forwards`.
    fn credential(self, forwards: &[Self]) -> (String, OrgBinding) {
        let relay = RelayBinding {
            writes: vec![RelayWrites {
                org: self.org.into(),
                sources: vec![self.source.into()],
            }],
            forwards: forwards.iter().map(|site| site.id.into()).collect(),
        };
        let binding = OrgBinding {
            relay: Some(relay),
            ..OrgBinding::default()
        };
        (self.id.into(), binding)
    }

    /// Its config, for sending to `endpoint`. A record of kind `web` is filed
    /// under its source, and one of kind `stray` under `stray`.
    fn sending(self, dir: &Path, endpoint: SocketAddr, protocol: OtlpProtocol) -> Config {
        let mut config = sending(dir, (self.id, &self.token()), endpoint, Way::Otlp(protocol));
        let binding = OrgBinding {
            orgs: vec![self.org.into()],
            ..OrgBinding::default()
        };
        let listeners = &mut config.ingest_bindings.listeners;
        listeners.insert(Listener::Http, binding);
        config.rules.rules = [("web", self.source), ("stray", "stray")]
            .map(|(kind, source)| {
                RuleConfig::new(kind, "_source", SetAction::value(source))
                    .matching(MatchConfig::equals("kind", kind))
            })
            .to_vec();
        config
    }
}

/// Have `config` take blocks from `credentials`, with a token for each of `known`.
fn admit(
    config: &mut Config,
    tokens: &Path,
    known: &[Party],
    credentials: impl IntoIterator<Item = (String, OrgBinding)>,
) {
    let lines = known
        .iter()
        .map(|party| format!("{}:{}\n", party.id, party.token()));
    std::fs::write(tokens, lines.collect::<String>()).expect("token file");
    let auth = &mut config.server.auth;
    auth.mode = AuthMode::Bearer;
    auth.bearer.secret_source = Some(format!("file:{}", tokens.display()));
    auth.bearer.refresh_interval_secs = 0;
    config.ingest_bindings.credentials = credentials.into_iter().collect();
}

/// Have the middle `config` take blocks from `sites` and from [`OUTER`].
fn admit_to_middle(config: &mut Config, dir: &Path, sites: &[Party]) {
    let known: Vec<Party> = sites.iter().copied().chain([OUTER]).collect();
    let credentials = sites.iter().map(|site| site.credential(&[]));
    let credentials = credentials.chain([OUTER.credential(&[SITE_A])]);
    admit(config, &dir.join("middle-tokens"), &known, credentials);
}

/// A running receiver that can be started again where it was.
struct Node {
    receiver: Receiver,
    base: Config,
    addrs: [SocketAddr; 3],
}

impl Node {
    async fn open(base: Config, at: Option<[SocketAddr; 3]>) -> Self {
        let (receiver, addrs) = Receiver::start_as_is(None, || {
            let addrs = at.unwrap_or_else(|| [free_addr(), free_addr(), free_addr()]);
            let config = Self::on(&base, addrs);
            config.validate().expect("a valid config");
            let listeners = if config.otlp.enabled { 3 } else { 1 };
            (config, addrs[..listeners].to_vec(), addrs)
        })
        .await
        .expect("a receiver");
        Self {
            receiver,
            base,
            addrs,
        }
    }

    /// `base` on `addrs`, with OTLP only where it takes blocks.
    fn on(base: &Config, addrs: [SocketAddr; 3]) -> Config {
        if !base.ingest_bindings.credentials.is_empty() {
            return listening(base, addrs);
        }
        let mut config = base.clone();
        config.server.bind_address = addrs[0].to_string();
        config.otlp.enabled = false;
        config
    }

    async fn restart(&mut self) {
        *self = Self::open(self.base.clone(), Some(self.addrs)).await;
    }

    /// Its gRPC port.
    fn port(&self) -> Port {
        Port {
            protocol: OtlpProtocol::Grpc,
            addr: self.addrs[1],
        }
    }

    /// Stop it as a pod is stopped.
    async fn stop(&mut self) {
        self.receiver.stop_as_a_pod().await;
    }

    /// Its series `name` for `site`, with `labels` after that.
    async fn counted(&self, name: &str, site: Party, labels: &str) -> f64 {
        let series = format!("{name}{{site=\"{}\"{labels}}}", site.id);
        self.receiver.metric(&series).await.unwrap_or_default()
    }

    /// Whether that series gets to `least` in time.
    async fn reaches(&self, name: &str, site: Party, labels: &str, least: u64) -> bool {
        let least = f64::from(u32::try_from(least).unwrap());
        let deadline = Instant::now() + PATIENCE;
        while self.counted(name, site, labels).await + 0.5 < least {
            if Instant::now() > deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        true
    }

    /// Wait until it has stored `records` of `site`.
    async fn stores(&self, site: Party, records: u64) {
        let is_stored = self.reaches(STORED, site, "", records).await;
        let log = || self.receiver.log_text();
        assert!(is_stored, "not {records} of {site:?}. Log:\n{}", log());
    }
}

/// Sites that send to a middle, which sends to central.
struct Chain {
    central: Node,
    middle: Node,
    sites: Vec<(Party, Node)>,
    kf: KafkaTestConfig,
    _broker: KafkaHandle,
    suffix: String,
    /// Dropped last, as each queue is in it.
    dir: tempfile::TempDir,
}

impl Chain {
    /// `None` only where Docker is down outside CI.
    async fn start() -> Option<Self> {
        let (broker, kf) = kafka_backend().await?;
        let suffix = test_topic_suffix();
        for source in ["mail", "web", "dns"] {
            create_topic(&kf, &format!("{source}{suffix}"), &[]).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut base = config(&kf, &suffix, dir.path());
        let named = BEHIND.map(|site| site.credential(&[]));
        let credentials = named.into_iter().chain([MIDDLE.credential(&BEHIND)]);
        // Central knows no token of a site behind the middle.
        let tokens = dir.path().join("tokens");
        admit(&mut base, &tokens, &[MIDDLE], credentials);
        let central = Node::open(base, None).await;

        let [_, grpc, _] = central.addrs;
        let mut base = MIDDLE.sending(dir.path(), grpc, OtlpProtocol::Grpc);
        admit_to_middle(&mut base, dir.path(), &THREE);
        let middle = Node::open(base, None).await;

        let mut chain = Self {
            central,
            middle,
            sites: Vec::new(),
            kf,
            _broker: broker,
            suffix,
            dir,
        };
        for site in THREE {
            chain.join(site).await;
        }
        Some(chain)
    }

    /// Start `site`, sending to the middle.
    async fn join(&mut self, site: Party) {
        let [_, grpc, http] = self.middle.addrs;
        let (endpoint, protocol) = if site == SITE_B {
            (http, OtlpProtocol::Http)
        } else {
            (grpc, OtlpProtocol::Grpc)
        };
        let base = site.sending(self.dir.path(), endpoint, protocol);
        self.sites.push((site, Node::open(base, None).await));
    }

    fn at(&self, judge: Judge) -> &Node {
        match judge {
            Judge::Middle => &self.middle,
            Judge::Central => &self.central,
        }
    }

    /// How many records are on Kafka, repeats included.
    async fn held(&self) -> u64 {
        let mut total = 0;
        for source in ["mail", "web", "dns"] {
            total += held(&self.kf, &format!("{source}{}", self.suffix)).await;
        }
        total
    }

    /// The number of each record in central's dead letters, and why it's there.
    fn dead(&self) -> BTreeMap<u64, BTreeSet<String>> {
        let folder = self.dir.path().join(DEAD);
        let mut found: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
        if !folder.exists() {
            return found;
        }
        for line in dead_letters(&folder).lines() {
            // The last line can still be on its way to disk.
            let Ok(entry) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            let letter = &entry["_json"];
            let record: Value = match letter["_raw"].as_str() {
                Some(raw) => serde_json::from_str(raw).expect("the record it wraps"),
                None => letter.clone(),
            };
            let n = record["n"].as_u64().expect("a number");
            let reason = entry["reason"].as_str().expect("a reason").to_owned();
            found.entry(n).or_default().insert(reason);
        }
        found
    }

    /// Have the middle take blocks from `sites` and [`OUTER`] alone.
    async fn reload_middle(&mut self, sites: &[Party]) {
        admit_to_middle(&mut self.middle.base, self.dir.path(), sites);
        let next = Node::on(&self.middle.base, self.middle.addrs);
        let reloaded = self.middle.receiver.reload(&next).await;
        assert!(matches!(reloaded, Ok(Reload::Live)), "{reloaded:?}");
    }

    /// A sender to each site.
    fn at_sites(&self) -> Vec<(Party, Sender)> {
        let sites = self.sites.iter();
        sites
            .map(|(site, node)| (*site, Sender::to(node.addrs[0])))
            .collect()
    }

    /// A sender to the middle's own listener.
    fn at_middle(&self) -> Vec<(Party, Sender)> {
        vec![(MIDDLE, Sender::to(self.middle.addrs[0]))]
    }

    /// Check that all of `posted` and nothing else landed, each as the receiver
    /// it was sent to stamped it.
    async fn check(&self, posted: &[(Party, Posted)]) {
        let mut expected = ["mail", "web", "dns"]
            .map(|source| (source, BTreeSet::new()))
            .into_iter()
            .collect::<BTreeMap<&str, BTreeSet<u64>>>();
        for (party, request) in posted {
            let numbers = expected.entry(party.source).or_default();
            numbers.extend(request.numbers.clone());
        }
        let mut found = BTreeMap::new();
        for (source, numbers) in expected {
            let topic = format!("{source}{}", self.suffix);
            if numbers.is_empty() {
                let copies = held(&self.kf, &topic).await;
                assert_eq!(copies, 0, "{source}: records nobody sent there");
                continue;
            }
            let central = &self.central.receiver;
            let records = landed(&self.kf, &topic, numbers.clone(), central).await;
            assert!(records.keys().eq(&numbers), "{source}: numbers nobody sent");
            found.insert(source, records);
        }
        for (party, request) in posted {
            for n in request.numbers.clone() {
                for record in &found[party.source][&n] {
                    let within = request.sent..=request.answered;
                    check(record, party.org, party.source, within);
                    assert!(!record.to_string().contains("dfe-relay"), "{record}");
                }
            }
        }
    }
}

/// Send `requests` of each party at once, counted from its first.
async fn post(senders: Vec<(Party, Sender)>, requests: Range<u64>) -> Vec<(Party, Posted)> {
    let mut lanes = JoinSet::new();
    for (party, sender) in senders {
        let requests = party.first + requests.start..party.first + requests.end;
        lanes.spawn(async move {
            let posted = sender.post_all(requests).await.into_iter();
            posted.map(|posted| (party, posted)).collect::<Vec<_>>()
        });
    }
    lanes.join_all().await.into_iter().flatten().collect()
}

/// Every record of three sites, and of the middle they go through, is on Kafka
/// at central under its own org, source and time, and counted under its site.
#[tokio::test]
async fn every_record_of_three_sites_lands_through_a_middle() {
    const REQUESTS: u64 = 30;
    let Some(chain) = Chain::start().await else {
        return;
    };
    let (mut posted, own) = tokio::join!(
        post(chain.at_sites(), 0..REQUESTS),
        post(chain.at_middle(), 0..REQUESTS),
    );
    posted.extend(own);
    chain.check(&posted).await;
    for site in THREE {
        chain.middle.stores(site, REQUESTS * REQUEST).await;
        chain.central.stores(site, REQUESTS * REQUEST).await;
    }
    chain.central.stores(MIDDLE, REQUESTS * REQUEST).await;
}

const NOT_ALLOWED: &str = "relayed record's _org_id and _source are not on its site's list";
const BAD_SITE: &str = "relayed record names a site its sender may not pass on";
const LOOP: &str = "relayed record was passed on by too many receivers";

/// Which receiver finds a fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Judge {
    Middle,
    Central,
}

/// Records `sender` passes on, and where they have to end.
struct Claimed {
    case: &'static str,
    sender: Party,
    /// The receiver they're sent to.
    to: Judge,
    /// What their headers say, each where they have that header.
    site: Option<&'static str>,
    hops: Option<&'static str>,
    /// Whose org and source they have.
    writes: Party,
    /// The site they're counted under.
    counted: Party,
    /// The label and reason they're dead-lettered with, `None` where they land.
    fault: Option<(&'static str, &'static str)>,
    judge: Judge,
}

fn claims() -> Vec<Claimed> {
    let bad_site = Some(("bad_site", BAD_SITE));
    let looped = Some(("loop", LOOP));
    let of_site_a = |case, hops, fault, judge| Claimed {
        case,
        sender: OUTER,
        to: Judge::Middle,
        site: Some("site-a"),
        hops,
        writes: SITE_A,
        counted: SITE_A,
        fault,
        judge,
    };
    let refused = |case, site, hops| Claimed {
        site,
        counted: OUTER,
        ..of_site_a(case, hops, bad_site, Judge::Middle)
    };
    let one = Some("1");
    vec![
        of_site_a("8 hops at central", Some("7"), None, Judge::Central),
        of_site_a("9 hops at central", Some("8"), looped, Judge::Central),
        of_site_a("9 hops at the middle", Some("9"), looped, Judge::Middle),
        refused("no hop count", Some("site-a"), None),
        refused("0 hops", Some("site-a"), Some("0")),
        refused("hops alone", None, one),
        refused("a site off its list", Some("site-b"), one),
        Claimed {
            writes: OUTER,
            ..of_site_a(
                "the sender's own pair under a site's name",
                one,
                Some(("not_allowed", NOT_ALLOWED)),
                Judge::Middle,
            )
        },
        Claimed {
            sender: SITE_A,
            writes: SITE_B,
            counted: SITE_A,
            ..refused("one site as another", Some("site-b"), one)
        },
        Claimed {
            sender: MIDDLE,
            to: Judge::Central,
            writes: MIDDLE,
            ..of_site_a(
                "the middle's own pair under a site's name",
                one,
                Some(("not_allowed", NOT_ALLOWED)),
                Judge::Central,
            )
        },
        Claimed {
            sender: MIDDLE,
            to: Judge::Central,
            counted: MIDDLE,
            judge: Judge::Central,
            ..refused("a site central doesn't know", Some("site-z"), one)
        },
    ]
}

/// A false name, a source off its site's list and one hop too many each end in
/// central's dead letters under the site they're judged as, and the records
/// beside them land. Each record sent is in one place or the other.
#[tokio::test]
async fn a_bad_record_through_a_middle_is_dead_lettered_beside_the_good() {
    const REQUESTS: u64 = 5;
    let Some(chain) = Chain::start().await else {
        return;
    };
    let mut posted = Vec::new();
    let mut dead: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
    let mut strays = 900_000..;
    for (site, sender) in chain.at_sites() {
        for request in site.first..site.first + REQUESTS {
            let n = strays.next().unwrap();
            let stray = json!({"kind": "stray", "n": n}).to_string();
            let answer = sender.post(request, Some(&stray)).await;
            posted.push((site, answer.expect("an answer")));
            let reason = format!("site {}: {NOT_ALLOWED}", site.id);
            dead.insert(n, BTreeSet::from([reason]));
        }
    }

    let mut cases = Cases::default();
    for (claim, request) in claims().into_iter().zip(OUTER.first..) {
        let numbers = request * REQUEST..(request + 1) * REQUEST;
        let headers = [(SITE_HEADER, claim.site), (HOPS_HEADER, claim.hops)];
        let headers: Vec<_> = headers
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?)))
            .collect();
        let sent = now_ms();
        let record = |n: u64| {
            let record = json!({
                "_org_id": claim.writes.org, "_source": claim.writes.source,
                "_timestamp_received": sent, "n": n,
            });
            record_of(record.to_string(), &headers)
        };
        let records: Vec<_> = numbers.clone().map(record).collect();
        let labels = claim
            .fault
            .map(|(label, _)| format!(",reason=\"{label}\""))
            .unwrap_or_default();
        // Cases share a series, so each waits for it to rise by its own records.
        let before = chain
            .at(claim.judge)
            .counted(DEAD_LETTERED, claim.counted, &labels)
            .await;
        let port = chain.at(claim.to).port();
        let answer = send_as(port, &claim.sender.token(), &records).await;
        cases.check(claim.case, answer.is_ok(), || format!("{answer:?}"));
        let Some((label, reason)) = claim.fault else {
            let answered = now_ms();
            let request = Posted {
                numbers,
                sent,
                answered,
            };
            posted.push((claim.writes, request));
            continue;
        };
        let reason = format!("site {}: {reason}", claim.counted.id);
        dead.extend(numbers.map(|n| (n, BTreeSet::from([reason.clone()]))));
        let risen = format!("{:.0}", before).parse::<u64>().expect("a count") + REQUEST;
        let is_counted = chain
            .at(claim.judge)
            .reaches(DEAD_LETTERED, claim.counted, &labels, risen)
            .await;
        cases.check(claim.case, is_counted, || format!("not counted as {label}"));
    }

    chain.check(&posted).await;
    eventually(PATIENCE, || chain.dead().len() >= dead.len()).await;
    let found = chain.dead();
    eprintln!(
        "{} records in Kafka and {} in dead letters accounted for",
        posted.len() as u64 * REQUEST,
        found.len()
    );
    for (n, reasons) in &dead {
        let kept = found.get(n);
        cases.check(&format!("record {n}"), kept == Some(reasons), || {
            format!("{kept:?}, not {reasons:?}")
        });
    }
    let others: Vec<_> = found.keys().filter(|n| !dead.contains_key(n)).collect();
    cases.check("no other dead letter", others.is_empty(), || {
        format!("{others:?}")
    });
    let is_counted = chain.central.reaches(LETTERS, SITE_B, "", REQUESTS).await;
    cases.check("site-b's letters", is_counted, || "not counted".into());
    cases.finish(|| chain.middle.receiver.log_text());
}

/// A middle killed with SIGKILL, first with everything waiting and then part way
/// through sending it, passes on all it answered for.
#[tokio::test]
async fn a_killed_middle_sends_what_was_waiting() {
    let Some(mut chain) = Chain::start().await else {
        return;
    };
    chain.central.receiver.kill().await;
    let mut posted = post(chain.at_sites(), 0..20).await;
    posted.extend(post(chain.at_middle(), 0..20).await);
    for site in THREE {
        chain.middle.stores(site, 20 * REQUEST).await;
    }
    chain.middle.receiver.kill().await;
    posted.extend(post(chain.at_sites(), 20..40).await);
    assert_eq!(chain.held().await, 0, "it wasn't all waiting");

    let proxy = Proxy::start(chain.central.addrs[1], |_| Turn::Cut).await;
    let mut through = MIDDLE.sending(chain.dir.path(), proxy.address, OtlpProtocol::Grpc);
    admit_to_middle(&mut through, chain.dir.path(), &THREE);
    let direct = std::mem::replace(&mut chain.middle.base, through);
    chain.central.restart().await;
    chain.middle.restart().await;
    proxy.expect_cut().await;
    chain.middle.receiver.kill().await;
    chain.middle.base = direct;
    let held = chain.held().await;
    let all = posted.len() as u64 * REQUEST;
    eprintln!("{held} of {all} records in Kafka at the second kill");
    assert!((1..all).contains(&held), "{held} of {all} had landed");
    posted.extend(post(chain.at_sites(), 40..50).await);

    chain.middle.restart().await;
    posted.extend(post(chain.at_middle(), 20..30).await);
    chain.check(&posted).await;
}

/// Central is stopped while the sites send, stays down while they send more, and
/// starts while they still do.
#[tokio::test]
async fn sites_behind_a_middle_send_on_while_central_is_down() {
    let Some(mut chain) = Chain::start().await else {
        return;
    };
    let mut senders = chain.at_sites();
    senders.extend(chain.at_middle());
    let stop = async {
        chain.central.stores(SITE_A, 1).await;
        chain.central.stop().await;
    };
    let (mut posted, ()) = tokio::join!(post(senders.clone(), 0..60), stop);
    posted.extend(post(senders.clone(), 60..80).await);
    let held = chain.held().await;
    let all = posted.len() as u64 * REQUEST;
    eprintln!("{held} of {all} records in Kafka while central is down");
    assert!((1..all).contains(&held), "{held} of {all} had landed");

    let (more, ()) = tokio::join!(post(senders, 80..120), chain.central.restart());
    posted.extend(more);
    chain.check(&posted).await;
}

/// The middle's list of sites changes while records of theirs wait in it. What
/// it took lands whether or not its site is still on the list, a new site's
/// records follow, and a site taken off keeps its own until it's back.
#[tokio::test]
async fn records_waiting_in_a_middle_outlast_a_change_of_its_sites() {
    let Some(mut chain) = Chain::start().await else {
        return;
    };
    chain.join(SITE_D).await;
    chain.central.receiver.kill().await;
    let mut posted = post(chain.at_sites(), 0..20).await;
    for site in THREE {
        chain.middle.stores(site, 20 * REQUEST).await;
    }
    let unknown = chain.middle.counted(STORED, SITE_D, "").await;
    assert!(unknown < 0.5, "{unknown} stored for a site it doesn't know");

    chain.reload_middle(&[SITE_A, SITE_B, SITE_D]).await;
    chain.middle.stores(SITE_D, 20 * REQUEST).await;
    let before = chain.middle.counted(STORED, SITE_C, "").await;
    // Site C sends through a proxy, which shows each attempt it makes.
    let proxy = Proxy::start(chain.middle.addrs[1], |_| Turn::Pass).await;
    let through = SITE_C.sending(chain.dir.path(), proxy.address, OtlpProtocol::Grpc);
    let (_, site) = chain
        .sites
        .iter_mut()
        .find(|(party, _)| *party == SITE_C)
        .expect("site C");
    site.base = through;
    site.stop().await;
    site.restart().await;
    let senders = chain.at_sites().into_iter();
    let taken_off = senders.filter(|(site, _)| *site == SITE_C).collect();
    let kept = post(taken_off, 20..30).await;
    proxy.expect_requests(2, "site C off the list").await;
    assert_eq!(proxy.confirmed(), 0, "taken from a site off the list");
    chain.central.restart().await;
    chain.check(&posted).await;
    let after = chain.middle.counted(STORED, SITE_C, "").await;
    assert!((after - before).abs() < 0.5, "{before}, then {after}");

    chain.reload_middle(&[SITE_A, SITE_B, SITE_C, SITE_D]).await;
    posted.extend(kept);
    chain.check(&posted).await;
}

/// Two middles that send to each other pass a record round until it's a dead
/// letter, and that round until it's dropped, counted and logged. Both still
/// take records.
#[tokio::test]
async fn two_middles_that_send_to_each_other_drop_a_record() {
    const EACH: u32 = 10;
    const LAST: Party = Party {
        id: "last",
        ..MIDDLE
    };
    let dir = tempfile::tempdir().unwrap();
    let at = [free_addr(), free_addr(), free_addr()];
    let open = async |one: Party, other: Party, endpoint, at| {
        let mut base = one.sending(dir.path(), endpoint, OtlpProtocol::Grpc);
        let tokens = dir.path().join(format!("{}-tokens", one.id));
        let credentials = [SITE_A.credential(&[]), other.credential(&[SITE_A])];
        admit(&mut base, &tokens, &[SITE_A, other], credentials);
        Node::open(base, at).await
    };
    let first = open(MIDDLE, LAST, at[1], None).await;
    let last = open(LAST, MIDDLE, first.addrs[1], Some(at)).await;
    let nodes = [&first, &last];

    let mut sent = 0;
    for node in nodes {
        let record = |n: u32| {
            let record = json!({"_org_id": SITE_A.org, "_source": SITE_A.source, "n": n});
            record_of(record.to_string(), &[])
        };
        let records: Vec<_> = (sent..sent + EACH).map(record).collect();
        let answer = send_as(node.port(), &SITE_A.token(), &records).await;
        assert!(answer.is_ok(), "{answer:?}");
        sent += EACH;
        for reason in ["loop", "loop_ended"] {
            let labels = format!(",reason=\"{reason}\"");
            let deadline = Instant::now() + PATIENCE;
            loop {
                let mut counted = 0.0;
                for node in nodes {
                    counted += node.counted(DEAD_LETTERED, SITE_A, &labels).await;
                }
                if counted + 0.5 > f64::from(sent) {
                    break;
                }
                let log = || last.receiver.log_text();
                assert!(Instant::now() < deadline, "{counted} {reason}\n{}", log());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    let logged = || {
        let logs = nodes.map(|node| node.receiver.log_text()).concat();
        logs.matches("Dropped a dead letter").count()
    };
    let all = eventually(PATIENCE, || logged() >= sent as usize).await;
    assert!(all, "{} logged of {sent}", logged());
}
