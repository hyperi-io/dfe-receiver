// Project:   dfe-receiver
// File:      tests/wec_load/main.rs
// Purpose:   Load test: Windows hosts against one receiver of a given memory size
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! How many Windows hosts one dfe-receiver takes, and whether any event is lost.
//!
//! The receiver runs in a container with a memory limit, on the host's network,
//! against a Kafka broker of the run's own. Every record has a number, and each
//! number a host was told is stored has to be in a topic at the end. Each run
//! prints one tab-separated line, the first under a header.
//!
//! | Variable | Default | |
//! |---|---|---|
//! | `WEC_LOAD_MODE` | `steady` | `steady`, `hangup`, `oldpos`, `brokerstop`, `rush`, `restart`, a list of them, or `all` |
//! | `WEC_LOAD_STORE` | `kafka,file` | where hosts' positions are kept |
//! | `WEC_LOAD_HOSTS` | 100 | |
//! | `WEC_LOAD_SECS` | 30 | time under load, without the broker's outage |
//! | `WEC_LOAD_MEM_MIB` | 512 | the receiver's memory limit |
//! | `WEC_LOAD_EVERY_MS` | 1000 | a host's pause between batches. It alternates two subscriptions |
//! | `WEC_LOAD_RETRY_MS` | 1000 | a host's pause after a failure. The subscription asks a real one for 60000 |
//! | `WEC_LOAD_EVENTS` | 20 | the most events in a batch |
//! | `WEC_LOAD_OUTAGE_SECS` | 120 | how long `brokerstop` keeps the broker stopped |
//! | `WEC_LOAD_SEED` | 1 | the same seed gives the same batch sizes, pauses and faults |
//! | `WEC_LOAD_BIN` | this build's | the receiver binary. Pass a release build for figures |
//!
//! ```text
//! cargo test --release --test wec_load -- --ignored --nocapture
//! ```

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../common/mod.rs"]
#[allow(dead_code)]
mod common;
mod host;
mod rig;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::time::{Instant, sleep};

use host::{Host, Load, Mode};
use rig::{Broker, Peaks, Receiver, Site, Stored, control};

/// The bookmark topic.
const BOOKMARKS: &str = "dfe_receiver_wec_bookmarks";
const DEAD_LETTERS: &str = "dfe_receiver_dlq";
/// Where the receiver puts the events of a sender that names no source.
const EVENTS: &str = "main_land";
const COLUMNS: &str = "mode\tstore\tmem_mib\thosts\tsecs\tseed\tevents_per_s\tanswered\tdoubles\tlost\t\
    dead_lettered\tunanswered\trefused\tdropped\thung\trewound\tlongest_ms\tback_ms\trss_peak_mib\t\
    mem_peak_mib\toom_kills\tdown_lines\tup_lines\teof_lines";
/// How long hosts have to finish the batch in hand once the load stops.
const DRAIN: Duration = Duration::from_mins(2);

struct Settings {
    modes: Vec<Mode>,
    stores: Vec<String>,
    hosts: u32,
    secs: u64,
    memory_mib: u64,
    every: Duration,
    retry: Duration,
    events: u64,
    outage: Duration,
    seed: u64,
    binary: PathBuf,
}

fn text(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn number(name: &str, default: u64) -> u64 {
    let value = text(name, &default.to_string()).parse();
    value.unwrap_or_else(|e| panic!("{name}: {e}"))
}

impl Settings {
    fn read() -> Self {
        let modes = match text("WEC_LOAD_MODE", "steady").as_str() {
            "all" => Mode::ALL.to_vec(),
            list => list.split(',').map(Mode::named).collect(),
        };
        let stores = text("WEC_LOAD_STORE", "kafka,file");
        let built = || PathBuf::from(env!("CARGO_BIN_EXE_dfe-receiver"));
        Self {
            modes,
            stores: stores.split(',').map(str::to_owned).collect(),
            hosts: u32::try_from(number("WEC_LOAD_HOSTS", 100)).unwrap(),
            secs: number("WEC_LOAD_SECS", 30),
            memory_mib: number("WEC_LOAD_MEM_MIB", 512),
            every: Duration::from_millis(number("WEC_LOAD_EVERY_MS", 1000)),
            retry: Duration::from_millis(number("WEC_LOAD_RETRY_MS", 1000)),
            events: number("WEC_LOAD_EVENTS", 20).max(1),
            outage: Duration::from_secs(number("WEC_LOAD_OUTAGE_SECS", 120)),
            seed: number("WEC_LOAD_SEED", 1),
            binary: std::env::var_os("WEC_LOAD_BIN").map_or_else(built, PathBuf::from),
        }
    }
}

/// Stand up a broker and a receiver, load it in `mode`, print the run's line, and
/// return what should have held and didn't.
async fn run(set: &Arc<Settings>, store: &str, mode: Mode, header: bool) -> Vec<String> {
    let tag = format!("{}-{store}", mode.name());
    let broker = Broker::start(&tag);
    broker
        .create_topics(BOOKMARKS, &[EVENTS, DEAD_LETTERS])
        .await;
    let site = Site::new();
    let receiver = Receiver::start(&tag, set, &site, &broker, store, mode);

    let load = Arc::new(Load::new(Arc::clone(set), mode, site.address()));
    let hosts: Vec<_> = (0..set.hosts).map(|n| Host::new(n, &load, &site)).collect();
    let answers = || std::net::TcpStream::connect(site.address()).is_ok();
    let listens = common::eventually(Duration::from_mins(1), answers).await;
    assert!(listens, "no listener:\n{}", receiver.log_tail());
    let mut peaks = Peaks::default();
    let started = Instant::now();
    let fleet: Vec<_> = hosts
        .into_iter()
        .map(|host| tokio::spawn(host.run(Arc::clone(&load))))
        .collect();

    let half = Duration::from_secs(set.secs) / 2;
    sleep(half).await;
    match mode {
        Mode::BrokerStop => {
            control("stop", broker.name());
            sleep(set.outage).await;
            control("start", broker.name());
            load.mark();
        }
        Mode::Restart => {
            receiver.read(&mut peaks);
            control("kill", receiver.name());
            sleep(Duration::from_secs(2)).await;
            control("start", receiver.name());
            load.mark();
        }
        _ => {}
    }
    sleep(half).await;
    let under_load = u64::try_from(started.elapsed().as_millis()).unwrap().max(1);
    load.stop(DRAIN + set.retry * 2);
    let mut done = Vec::with_capacity(fleet.len());
    for host in fleet {
        done.push(host.await.expect("a host's task"));
    }
    let running = receiver.read(&mut peaks);
    let Stored {
        lost,
        first_lost,
        doubles,
        dead_lettered,
    } = broker.stored(&[BOOKMARKS], DEAD_LETTERS, &done);

    let log = receiver.log();
    let lines = |texts: &[&str]| {
        let found = log.lines();
        let found = found.filter(|line| texts.iter().any(|text| line.contains(text)));
        found.count().to_string()
    };
    let unanswered = done.iter().filter(|host| !host.finished).count();
    let silent = done.iter().filter(|host| host.answered == [0, 0]).count();
    let answered: u64 = done.iter().flat_map(|host| host.answered).sum();
    let met = &load.met;
    let [events, dropped, hung, rewound, longest, back] = [
        &met.events,
        &met.dropped,
        &met.hung,
        &met.rewound,
        &met.longest_us,
        &met.back_us,
    ]
    .map(|count| count.load(Ordering::Relaxed));
    let (rate, longest, back) = (events * 1000 / under_load, longest / 1000, back / 1000);
    let refused = met.refused.lock();
    let refused: Vec<_> = refused.iter().map(|(s, n)| format!("{s}:{n}")).collect();
    let refused = if refused.is_empty() {
        "0".to_owned()
    } else {
        refused.join(",")
    };
    let (rss, cgroup) = (peaks.rss_kib / 1024, peaks.cgroup_bytes >> 20);
    let (ooms, memory, hosts) = (peaks.oom_kills, set.memory_mib, set.hosts);
    let down = lines(&["broker can't be reached", "bookmarks can't be stored"]);
    let up = lines(&["brokers are reached again", "bookmark store works again"]);
    let eof = lines(&["PartitionEOF"]);
    let (mode, secs, seed) = (mode.name(), set.secs, set.seed);
    if header {
        println!("{COLUMNS}");
    }
    println!(
        "{mode}\t{store}\t{memory}\t{hosts}\t{secs}\t{seed}\t{rate}\t{answered}\t{doubles}\t{lost}\t\
         {dead_lettered}\t{unanswered}\t{refused}\t{dropped}\t{hung}\t{rewound}\t{longest}\t{back}\t\
         {rss}\t{cgroup}\t{ooms}\t{down}\t{up}\t{eof}"
    );

    let mut failed = Vec::new();
    let mut hold = |held: bool, what: String| {
        if !held {
            failed.push(format!("{tag}: {what}"));
        }
    };
    let gone = format!("{lost} answered records are in no topic, the first {first_lost}");
    hold(lost == 0, gone);
    hold(running, "the receiver is not running".into());
    hold(ooms == 0, "the receiver ran out of memory".into());
    let resident = format!("{rss} MiB resident at its peak");
    hold(rss > 0 && rss < memory, resident);
    let waiting = format!("{unanswered} hosts still wait for an answer");
    hold(unanswered == 0, waiting);
    let quiet = format!("{silent} hosts never had a batch answered");
    hold(silent == 0, quiet);
    if !failed.is_empty() {
        println!("{}", receiver.log_tail());
    }
    failed
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker and a while -- run: cargo test --release --test wec_load -- --ignored --nocapture"]
async fn windows_hosts_load_one_receiver_and_no_answered_event_is_lost() {
    skip_if_no_docker!();
    let set = Arc::new(Settings::read());
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    println!(
        "# test build: {profile}, receiver: {}",
        set.binary.display()
    );
    let mut failed = Vec::new();
    let mut header = true;
    for store in &set.stores {
        for &mode in &set.modes {
            failed.extend(run(&set, store, mode, header).await);
            header = false;
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
