// Project:   dfe-receiver
// File:      tests/integration/relay_files.rs
// Purpose:   A site's signed files on real disks, read back as central reads them
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Every record a site stores comes out of its signed files, whatever a kill, a
//! full disk or a read-only one does.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use dfe_receiver::config::{AuthMode, OrgBinding, RelayConfig, RelayFiles};
use dfe_receiver::relay::block::DEAD_LETTER_FIELD;
use dfe_receiver::relay::outbound::{self, Outbound};
use dfe_receiver::tenancy::Listener;
use scalo::transport::{
    Record, SignedFileReceiver, SignedFilesListenConfig, TransportReceiver as _,
};
use serde_json::Value;
use tokio::time::Instant;

use crate::common::eventually;
use crate::common::peers::{Receiver, free_addr};
use crate::relay_outbound::{mounted, noise, number, ran_as_site, run_and_kill, run_mounted};

/// For the slowest build host, with the minute a part-full file waits.
const PATIENCE: Duration = Duration::from_mins(3);
/// Well before the minute after which a file goes out however small it is.
const BEFORE_THE_MINUTE: Duration = Duration::from_secs(45);
/// Bytes of padding in a record.
const PADDING: usize = 16 * 1024;
/// Over 64 MiB of records, so they fill one file and start a second.
const RECORDS: usize = 5_000;
/// How long the reader waits before it calls a file missing.
const SETTLE: Duration = Duration::from_millis(200);

/// The `relay` section of a site with its queue and files under `dir`.
fn relay(dir: &Path) -> RelayConfig {
    RelayConfig {
        path: dir.join("relay"),
        files: Some(RelayFiles {
            path: dir.join("files"),
            signing_key_file: dir.join("site.key"),
            site: "north-1".into(),
        }),
        ..RelayConfig::default()
    }
}

fn make_keys(dir: &Path) {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).expect("a key pair");
    std::fs::write(dir.join("site.key"), key.serialize_pem()).expect("the private key");
    std::fs::write(dir.join("site.pub"), key.public_key_pem()).expect("the public key");
}

async fn open_site(dir: &Path) -> Outbound {
    outbound::open(&relay(dir)).await.expect("the site opens")
}

async fn close(site: &Outbound) {
    let closed = site.close(Instant::now() + PATIENCE).await;
    closed.expect("the site closes");
}

fn records(numbers: Range<usize>) -> Vec<Record> {
    numbers.map(|n| noise(n, PADDING)).collect()
}

async fn store(site: &Outbound, numbers: Range<usize>) {
    const EACH: usize = 100;
    for first in numbers.clone().step_by(EACH) {
        let call = first..numbers.end.min(first + EACH);
        site.store(&records(call)).await.expect("stored");
    }
}

/// What `folder` holds, nothing where it isn't made yet.
fn entries(folder: &Path) -> Vec<std::fs::DirEntry> {
    match std::fs::read_dir(folder) {
        Ok(entries) => entries.map(|entry| entry.expect("an entry")).collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("{}: {e}", folder.display()),
    }
}

/// The numbers of the files with `ending` in `folder` under `dir/files`, in
/// order.
fn numbers_in(dir: &Path, folder: &str, ending: &str) -> Vec<u64> {
    let mut numbers: Vec<u64> = entries(&dir.join("files").join(folder))
        .into_iter()
        .filter_map(|entry| {
            let name = entry.file_name().into_string();
            let name = name.expect("a UTF-8 name");
            let (_, number) = name.strip_suffix(ending)?.rsplit_once('.')?;
            Some(number.parse().expect("a file's number"))
        })
        .collect();
    numbers.sort_unstable();
    numbers
}

/// The files ready to be copied away: a manifest comes after its data.
fn files_out(dir: &Path) -> Vec<u64> {
    numbers_in(dir, "outbox", ".manifest")
}

fn files_being_made(dir: &Path) -> Vec<u64> {
    numbers_in(dir, "staged", ".ndjson.zst")
}

/// Whether `staged/` has a file with this extension written to since `start`.
/// What an earlier kill left there is older.
fn is_staged_since(dir: &Path, extension: &str, start: SystemTime) -> bool {
    entries(&dir.join("files/staged")).into_iter().any(|entry| {
        let is_kind = entry.path().extension().is_some_and(|end| end == extension);
        let written = entry.metadata().and_then(|about| about.modified());
        is_kind && written.is_ok_and(|at| at > start)
    })
}

/// Central's end, and how often each record has come.
struct Central {
    reader: SignedFileReceiver,
    /// A record's bytes by its number, and how many times it came.
    seen: BTreeMap<usize, (Bytes, usize)>,
    dead_letters: Vec<Value>,
}

impl Central {
    async fn open(dir: &Path) -> Self {
        let mut config = SignedFilesListenConfig::default();
        config.path = dir.join("files/outbox");
        config.state_path = dir.join("read");
        config.sites = [("north-1".to_string(), dir.join("site.pub"))].into();
        config.scan_interval_ms = 20;
        config.settle_ms = SETTLE.as_millis().try_into().expect("a small number");
        let reader = SignedFileReceiver::open(&config).await;
        Self {
            reader: reader.expect("the reader opens"),
            seen: BTreeMap::new(),
            dead_letters: Vec::new(),
        }
    }

    async fn read_some(&mut self) {
        let batch = self.reader.recv(500).await.expect("what has come");
        for record in batch.records {
            let text: Value = serde_json::from_slice(&record.payload).expect("JSON");
            if text.get(DEAD_LETTER_FIELD).is_some() {
                self.dead_letters.push(text);
                continue;
            }
            let n = number(&record.payload);
            let (bytes, times) = self.seen.entry(n).or_insert((record.payload.clone(), 0));
            assert!(
                *bytes == record.payload,
                "record {n} came with two contents"
            );
            *times += 1;
        }
        let released = self.reader.commit(&batch.commit_tokens).await;
        released.expect("released");
    }

    /// Read until every one of `numbers` has come, or no new one does.
    async fn read_all(&mut self, numbers: &[usize]) {
        let mut deadline = Instant::now() + PATIENCE;
        let mut held = 0;
        loop {
            if self.seen.len() > held {
                held = self.seen.len();
                deadline = Instant::now() + PATIENCE;
            }
            let missing = numbers.iter().filter(|n| !self.seen.contains_key(n));
            let missing = missing.count();
            if missing == 0 {
                return;
            }
            let gaps = self.reader.gaps().await.expect("the gaps");
            assert!(
                Instant::now() < deadline,
                "{missing} of {} never came, and these files are missing: {gaps:?}",
                numbers.len()
            );
            self.read_some().await;
        }
    }

    /// Read every file of the closed site under `dir`, and check that they are
    /// numbered from 1 with none missing.
    async fn finish(&mut self, dir: &Path) {
        let out = files_out(dir);
        let last = u64::try_from(out.len()).expect("a count");
        assert_eq!(out, Vec::from_iter(1..=last), "the numbers in outbox/");
        assert_eq!(files_being_made(dir), [0; 0], "left in staged/");
        let deadline = Instant::now() + PATIENCE;
        loop {
            let sites = self.reader.sites().await.expect("the sites");
            assert!(sites.len() <= 1, "more than one start: {sites:?}");
            let mut finished = Vec::new();
            if let Some(site) = sites.first() {
                let runs = self.reader.finished(&site.site, site.generation).await;
                finished = runs.expect("the finished files");
            }
            if finished == [(1, last)] {
                break;
            }
            let late = Instant::now() >= deadline;
            assert!(!late, "read {finished:?} of the {last} files");
            self.read_some().await;
        }
        tokio::time::sleep(2 * SETTLE).await;
        let gaps = self.reader.gaps().await.expect("the gaps");
        assert!(gaps.is_empty(), "{gaps:?}");
    }

    /// Each record that came is the one [`records`] makes, byte for byte.
    fn check_bytes(&self) {
        for (n, (bytes, _)) in &self.seen {
            assert!(*bytes == noise(*n, PADDING).payload, "record {n} changed");
        }
    }

    fn repeats(&self) -> usize {
        self.seen.values().map(|(_, times)| times - 1).sum()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_file_goes_out_at_once_and_the_rest_at_the_next_start() {
    let dir = tempfile::tempdir().expect("a folder");
    let dir = dir.path();
    make_keys(dir);
    let site = open_site(dir).await;
    let started = Instant::now();
    store(&site, 0..RECORDS).await;
    let came = eventually(BEFORE_THE_MINUTE, || !files_out(dir).is_empty()).await;
    let took = started.elapsed();
    assert!(came && took < BEFORE_THE_MINUTE, "{came} after {took:?}");
    assert_eq!(files_out(dir), [1], "one file of 64 MiB");
    eprintln!("the first file came {took:?} after the first record");
    close(&site).await;
    drop(site);
    assert_eq!(
        files_out(dir),
        [1],
        "a close wrote the file that wasn't full"
    );

    let site = open_site(dir).await;
    let mut central = Central::open(dir).await;
    central.read_all(&Vec::from_iter(0..RECORDS)).await;
    close(&site).await;
    central.finish(dir).await;
    assert_eq!(central.seen.len(), RECORDS);
    central.check_bytes();
    eprintln!("{} came again", central.repeats());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_site_killed_while_a_file_closes_loses_no_record_and_no_number() {
    const TEST: &str =
        "relay_files::a_site_killed_while_a_file_closes_loses_no_record_and_no_number";
    const KILLS: usize = 6;
    let slowly = |numbers| {
        // Faster than this, the queue outgrows what a debug build writes out.
        std::thread::sleep(Duration::from_millis(100));
        records(numbers)
    };
    if ran_as_site(async |dir: PathBuf| open_site(&dir).await, slowly).await {
        return;
    }
    let dir = tempfile::tempdir().expect("a folder");
    make_keys(dir.path());
    let mut printed: Vec<usize> = Vec::new();
    let (mut data_left, mut manifest_left) = (0, 0);
    for kill in 0..KILLS {
        let folder = dir.path().to_path_buf();
        let first = kill * 1_000_000;
        let run = move || {
            let start = SystemTime::now();
            let wait = |is_now: &dyn Fn() -> bool| {
                let deadline = Instant::now() + PATIENCE;
                while !is_now() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
            };
            let [outbox, away] = ["outbox", "away"].map(|name| folder.join("files").join(name));
            // As its data is begun, once it's signed, and as it moves to outbox/.
            let moment = || {
                wait(&|| is_staged_since(&folder, "zst", start));
                match kill % 3 {
                    0 => {}
                    1 => {
                        // With no outbox/ to move to, a signed file stays in staged/.
                        std::fs::rename(&outbox, &away).expect("outbox/ goes");
                        wait(&|| is_staged_since(&folder, "manifest", start));
                    }
                    _ => {
                        let out = files_out(&folder).len();
                        wait(&|| files_out(&folder).len() > out);
                    }
                }
            };
            let numbers = run_and_kill(TEST, &folder, first, &[], moment);
            if away.exists() {
                std::fs::rename(&away, &outbox).expect("outbox/ comes back");
            }
            numbers
        };
        let numbers = tokio::task::spawn_blocking(run).await;
        printed.extend(numbers.expect("the site ran"));
        let is_signed = !numbers_in(dir.path(), "staged", ".manifest").is_empty();
        manifest_left += usize::from(is_signed);
        data_left += usize::from(!is_signed && !files_being_made(dir.path()).is_empty());
    }
    let finished = files_out(dir.path()).len();
    assert!(!printed.is_empty(), "no kill came after a store");
    assert!(data_left > 0, "no kill in {KILLS} left a file unsigned");
    assert!(
        manifest_left > 0,
        "no kill in {KILLS} left a signed file in staged/"
    );
    assert!(finished > 0, "no file was finished between the kills");

    let site = open_site(dir.path()).await;
    let mut central = Central::open(dir.path()).await;
    central.read_all(&printed).await;
    close(&site).await;
    central.finish(dir.path()).await;
    central.check_bytes();
    eprintln!(
        "{} printed, {} came again, {finished} then {} files, of {KILLS} kills {data_left} left \
         data and {manifest_left} a manifest",
        printed.len(),
        central.repeats(),
        files_out(dir.path()).len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_disk_for_the_files_does_not_stop_the_site() {
    const TEST: &str = "relay_files::a_full_disk_for_the_files_does_not_stop_the_site";
    /// Room for the 257 MiB scalo holds and what this test writes.
    const MOUNT: &str = r#"mkdir -p "$0/files" && mount -t tmpfs -o size=400m tmpfs "$0/files""#;
    const FILLER: usize = 200 * 1024 * 1024;
    /// Longer than the 10 s the sender waits before it tries a full disk again.
    const TRIED: Duration = Duration::from_secs(12);
    let Some(dir) = mounted() else {
        let dir = tempfile::tempdir().expect("a folder");
        make_keys(dir.path());
        return run_mounted(TEST, MOUNT, dir.path()).await;
    };
    let filler = dir.join("files/filler");
    std::fs::write(&filler, vec![b'x'; FILLER]).expect("the filler fits");
    let log = dir.join("site.log");
    let written = std::fs::File::create(&log).expect("a log");
    tracing_subscriber::fmt()
        .with_writer(std::sync::Mutex::new(written))
        .init();
    let site = open_site(&dir).await;
    store(&site, 0..RECORDS).await;
    let is_refused = || {
        let said = std::fs::read_to_string(&log).expect("the log");
        said.contains("the disk has no room")
    };
    let refused = eventually(PATIENCE, is_refused).await;
    assert!(refused, "the full disk refused no write");
    let went = eventually(TRIED, || {
        !site.takes_records() || !files_out(&dir).is_empty()
    });
    assert!(!went.await, "it stopped, or wrote {:?}", files_out(&dir));
    let more = RECORDS..RECORDS + 100;
    store(&site, more.clone()).await;

    std::fs::remove_file(&filler).expect("the filler goes");
    let mut central = Central::open(&dir).await;
    central.read_all(&Vec::from_iter(0..more.end)).await;
    close(&site).await;
    central.finish(&dir).await;
    central.check_bytes();
}

fn remount(files: &Path, mode: &str) {
    let mut last = String::new();
    // A write still under way on the disk refuses it.
    for _ in 0..50 {
        let mut mount = Command::new("mount");
        let mount = mount
            .args(["-o", &format!("remount,bind,{mode}")])
            .arg(files);
        let ended = mount.output().expect("mount runs");
        if ended.status.success() {
            return;
        }
        last = String::from_utf8_lossy(&ended.stderr).into_owned();
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("no remount as {mode}: {last}");
}

/// A real receiver, from its HTTP port to its files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receiver_is_ready_while_its_files_cannot_be_written() {
    const TEST: &str = "relay_files::a_receiver_is_ready_while_its_files_cannot_be_written";
    const MOUNT: &str = r#"mkdir -p "$0/files" && mount -t tmpfs -o size=600m tmpfs "$0/files""#;
    /// Records in one request.
    const EACH: usize = 100;
    const BROKEN: &str = "not json";
    let Some(dir) = mounted() else {
        let dir = tempfile::tempdir().expect("a folder");
        make_keys(dir.path());
        return run_mounted(TEST, MOUNT, dir.path()).await;
    };
    let mut config = crate::common::config();
    config.relay = Some(relay(&dir));
    // Not under the build folder, where root would keep what it made.
    config.routing.dlq.file_path = dir.join("dlq").to_string_lossy().into_owned();
    config.server.auth.mode = AuthMode::None;
    config.server.acknowledgements.enabled = true;
    let binding = OrgBinding {
        orgs: vec!["acme".into()],
        ..OrgBinding::default()
    };
    config
        .ingest_bindings
        .listeners
        .insert(Listener::Http, binding);
    let started = Receiver::start_as_is(None, || {
        let http = free_addr();
        config.server.bind_address = http.to_string();
        config.validate().expect("a valid site config");
        (config.clone(), vec![http], http)
    });
    let (mut receiver, http) = started.await.expect("the receiver starts");
    remount(&dir.join("files"), "ro");

    let client = reqwest::Client::builder().timeout(PATIENCE).build();
    let client = client.expect("a client");
    for first in (0..RECORDS).step_by(EACH) {
        let mut body = Vec::new();
        for record in records(first..first + EACH) {
            body.extend_from_slice(&record.payload);
            body.push(b'\n');
        }
        if first == 0 {
            body.extend_from_slice(BROKEN.as_bytes());
        }
        let post = client.post(format!("http://{http}/ingest")).body(body);
        let answer = post.send().await.expect("an answer");
        let status = answer.status();
        let said = answer.text().await.unwrap_or_default();
        assert_eq!(status, 200, "from record {first}: {said}");
    }
    let failing = || receiver.log_text().contains("Read-only file system");
    let failed = eventually(PATIENCE, failing).await;
    assert!(failed, "no write failed: {}", receiver.log_text());
    let ready = client.get(format!("http://{http}/readyz")).send().await;
    assert_eq!(ready.expect("an answer").status(), 200, "the HTTP port");
    assert_eq!(receiver.readyz().await, 200, "the metrics port");
    assert_eq!(files_out(&dir), [0; 0], "written to a read-only disk");

    remount(&dir.join("files"), "rw");
    let mut central = Central::open(&dir).await;
    central.read_all(&Vec::from_iter(0..RECORDS)).await;
    receiver.stop_as_a_pod().await;
    central.finish(&dir).await;
    for (n, (bytes, _)) in &central.seen {
        let sent: Value = serde_json::from_slice(&noise(*n, PADDING).payload).expect("JSON");
        let came: Value = serde_json::from_slice(bytes).expect("JSON");
        assert!(came["padding"] == sent["padding"], "record {n} changed");
    }
    let letters = &central.dead_letters;
    assert!(!letters.is_empty(), "no dead letter came");
    for letter in letters {
        assert_eq!(letter["_raw"], BROKEN, "{letter}");
        let reason = letter[DEAD_LETTER_FIELD].as_str().expect("a reason");
        assert!(reason.starts_with("invalid JSON"), "{letter}");
    }
}
