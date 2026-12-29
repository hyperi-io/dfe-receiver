// Project:   dfe-receiver
// File:      tests/wec_load/rig.rs
// Purpose:   What the load test stands up: certificates, a broker, the receiver
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    PKCS_ECDSA_P384_SHA384,
};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Message, Offset, TopicPartitionList};
use scalo::deployment::test_support::shared_service::{self, OwnedContainer};
use scalo::transport::kafka::test_support::{KAFKA_PORT, kafka_spec};
use tokio::task::block_in_place;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{self, ClientConfig, RootCertStore};

use crate::Settings;
use crate::common::{SUITE, create_topic, kafka_plain_config};
use crate::host::{Done, Mode};

/// The name every host dials.
pub const NAME: &str = "wec.corp.acme.example";

/// The image the receiver's own image is built from.
const IMAGE: &str =
    "ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd";

/// The libraries glibc brings, which have to be the image's own.
const GLIBC: [&str; 6] = [
    "libc.so",
    "libm.so",
    "libdl.so",
    "librt.so",
    "libpthread.so",
    "libresolv.so",
];

/// Copy the libraries `binary` loads into `to`, glibc's left out.
fn lend_libraries(binary: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    let listed = Command::new("ldd").arg(binary).output().unwrap();
    assert!(listed.status.success(), "ldd reads {}", binary.display());
    for line in String::from_utf8(listed.stdout).unwrap().lines() {
        let Some((name, found)) = line.trim().split_once(" => ") else {
            continue;
        };
        let lent = to.join(name);
        // A receiver of this site may be running on the copy already there.
        if GLIBC.iter().any(|own| name.starts_with(own)) || lent.exists() {
            continue;
        }
        let path = found.split_whitespace().next().unwrap();
        fs::copy(path, lent).unwrap_or_else(|e| panic!("{name} at {path}: {e}"));
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// What a docker command printed, or `None` where it failed.
fn docker(arguments: &[&str]) -> Option<String> {
    let out = block_in_place(|| shared_service::docker(arguments));
    if !out.status.success() {
        let error = String::from_utf8_lossy(&out.stderr);
        eprintln!("docker {}: {error}", arguments[0]);
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// `docker stop`, `start` or `kill` on one container, which has to work.
pub fn control(verb: &str, name: &str) {
    assert!(docker(&[verb, name]).is_some(), "docker {verb} {name}");
}

/// The certificates of a run, the files the receiver reads, and the events hosts
/// send.
pub struct Site {
    dir: tempfile::TempDir,
    server: CertificateDer<'static>,
    ca: (CertificateParams, KeyPair),
    events: Arc<[String]>,
    port: u16,
}

/// The events a recorded Windows host sent, with places for a number, a name and
/// a mark.
fn recorded_events() -> Arc<[String]> {
    let bytes = include_bytes!("../fixtures/wec/certificate/events.request.bin");
    let units = bytes.as_chunks::<2>().0.iter();
    let units: Vec<_> = units.map(|&unit| u16::from_le_bytes(unit)).collect();
    let text = String::from_utf16(&units).unwrap();
    let replaced = |event: &str, tag: &str, with: &str| {
        let (head, rest) = event.split_once(&format!("<{tag}>")).unwrap();
        let (_, tail) = rest.split_once(&format!("</{tag}>")).unwrap();
        format!("{head}<{tag}>{with}</{tag}>{tail}")
    };
    let events = text.split("<![CDATA[").skip(1).map(|rest| {
        let (event, _) = rest.split_once("]]>").unwrap();
        let event = replaced(event, "EventRecordID", "{id}");
        let event = replaced(&event, "Computer", "{host}");
        let event = replaced(&event, "Channel", "Security");
        event.replace("</EventData>", "<Data>{mark}</Data></EventData>")
    });
    let events: Arc<[String]> = events.filter(|event| event.contains("{mark}")).collect();
    assert!(!events.is_empty(), "the recorded batch holds events");
    events
}

impl Site {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let key = || KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).unwrap();
        let server_key = key();
        let server = CertificateParams::new(vec![NAME.to_owned()]).unwrap();
        let server = server.self_signed(&server_key).unwrap();
        let mut ca = CertificateParams::new(Vec::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = key();
        let ca_pem = ca.clone().self_signed(&ca_key).unwrap().pem();
        let write = |name: &str, content: &str| fs::write(dir.path().join(name), content).unwrap();
        write("tls.crt", &server.pem());
        write("tls.key", &server_key.serialize_pem());
        write("ca.pem", &ca_pem);
        fs::create_dir(dir.path().join("bookmarks")).unwrap();
        Self {
            server: server.der().to_owned(),
            ca: (ca, ca_key),
            events: recorded_events(),
            port: free_port(),
            dir,
        }
    }

    pub fn address(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.port))
    }

    pub fn events(&self) -> Arc<[String]> {
        Arc::clone(&self.events)
    }

    /// A TLS client with a certificate of its own for `name`.
    pub fn host_tls(&self, name: &str) -> Arc<ClientConfig> {
        let mut params = CertificateParams::new(vec![name.to_owned()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).unwrap();
        let issuer = Issuer::from_params(&self.ca.0, &self.ca.1);
        let certificate = params.signed_by(&key, &issuer).unwrap();
        let key = PrivateKeyDer::from_pem_slice(key.serialize_pem().as_bytes()).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(self.server.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![certificate.der().to_owned()], key);
        Arc::new(client.unwrap())
    }
}

/// A Kafka broker of this run's own, on a port that stays when it's stopped.
pub struct Broker {
    owned: OwnedContainer,
    address: String,
}

/// What the topics held.
pub struct Stored {
    pub lost: usize,
    pub first_lost: String,
    pub doubles: u64,
    pub dead_lettered: u64,
}

impl Broker {
    pub fn start(tag: &str) -> Self {
        let name = shared_service::container_name(&SUITE, Some(tag), "kafka");
        let spec = kafka_spec(Some(free_port()));
        let owned = block_in_place(|| shared_service::start_alone(&SUITE, &spec, &name));
        let address = owned.container.addr(KAFKA_PORT);
        Self { owned, address }
    }

    /// The topics the run uses, none of which the receiver makes for itself.
    pub async fn create_topics(&self, bookmarks: &str, others: &[&str]) {
        let kafka = kafka_plain_config(&self.address);
        let settings = [
            ("cleanup.policy", "compact"),
            ("delete.retention.ms", "86400000"),
        ];
        create_topic(&kafka, bookmarks, &settings).await;
        for &topic in others {
            create_topic(&kafka, topic, &[]).await;
        }
    }

    pub fn name(&self) -> &str {
        &self.owned.container.name
    }

    /// Read every topic but `skip`, and set what hosts were answered for against
    /// what is there.
    pub fn stored(&self, skip: &[&str], dead_letters: &str, done: &[Done]) -> Stored {
        block_in_place(|| read_back(&self.address, skip, dead_letters, done))
    }
}

fn read_back(address: &str, skip: &[&str], dead: &str, done: &[Done]) -> Stored {
    let wait = Duration::from_secs(30);
    let mut config = rdkafka::ClientConfig::new();
    config
        .set("bootstrap.servers", address)
        .set("group.id", "wec-load");
    let consumer: BaseConsumer = config.set("enable.auto.commit", "false").create().unwrap();
    let metadata = consumer.fetch_metadata(None, wait).unwrap();
    let mut assigned = TopicPartitionList::new();
    let mut left = 0;
    for topic in metadata.topics() {
        let name = topic.name();
        if name.starts_with("__") || skip.contains(&name) {
            continue;
        }
        for partition in topic.partitions() {
            let marks = consumer.fetch_watermarks(name, partition.id(), wait);
            let (low, high) = marks.unwrap();
            left += high - low;
            let added = assigned.add_partition_offset(name, partition.id(), Offset::Beginning);
            added.unwrap();
        }
    }
    consumer.assign(&assigned).unwrap();
    let flags = |most: u64| vec![false; usize::try_from(most).unwrap()];
    let mut seen: Vec<_> = done.iter().map(|host| host.answered.map(flags)).collect();
    let (mut doubles, mut dead_lettered) = (0, 0);
    while left > 0 {
        let message = consumer.poll(wait).expect("a record below the watermark");
        let message = message.expect("a readable record");
        left -= 1;
        let payload = String::from_utf8_lossy(message.payload().unwrap_or_default());
        let Some((_, rest)) = payload.split_once("LOADREC:") else {
            continue;
        };
        if message.topic() == dead {
            dead_lettered += 1;
            continue;
        }
        let mut parts = rest.split([':', ';']);
        let mut next = || parts.next().and_then(|part| part.parse::<usize>().ok());
        let (Some(host), Some(index), Some(number)) = (next(), next(), next()) else {
            panic!("a mark without its numbers: {payload}");
        };
        // Past what was answered, a stored record is neither lost nor a double.
        if let Some(stored) = seen[host][index].get_mut(number - 1) {
            doubles += u64::from(std::mem::replace(stored, true));
        }
    }
    let missing: Vec<_> = seen
        .iter()
        .enumerate()
        .flat_map(|(host, subscriptions)| {
            let numbers = subscriptions.iter().enumerate();
            numbers.flat_map(move |(index, stored)| {
                let missing = stored.iter().enumerate().filter(|(_, stored)| !**stored);
                missing.map(move |(at, _)| format!("LOADREC:{host}:{index}:{}", at + 1))
            })
        })
        .collect();
    Stored {
        lost: missing.len(),
        first_lost: missing.first().cloned().unwrap_or_default(),
        doubles,
        dead_lettered,
    }
}

/// The receiver in a container of its own, held to the memory under test.
pub struct Receiver {
    name: String,
}

/// The most memory the receiver was seen to hold.
#[derive(Default)]
pub struct Peaks {
    pub rss_kib: u64,
    pub cgroup_bytes: u64,
    pub oom_kills: u64,
}

/// The number after `name` in a `/proc` or cgroup file.
fn field(path: &str, name: &str) -> u64 {
    let text = fs::read_to_string(path).unwrap_or_default();
    let line = text.lines().find_map(|line| line.strip_prefix(name));
    let value = line.and_then(|line| line.split_whitespace().next());
    value.and_then(|value| value.parse().ok()).unwrap_or(0)
}

impl Peaks {
    fn read(&mut self, pid: &str) {
        let status = format!("/proc/{pid}/status");
        self.rss_kib = self.rss_kib.max(field(&status, "VmHWM:"));
        let group = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default();
        let Some(group) = group.trim().strip_prefix("0::") else {
            return;
        };
        let group = format!("/sys/fs/cgroup{group}");
        let peak = field(&format!("{group}/memory.peak"), "");
        self.cgroup_bytes = self.cgroup_bytes.max(peak);
        let kills = field(&format!("{group}/memory.events"), "oom_kill ");
        self.oom_kills = self.oom_kills.max(kills);
    }
}

impl Receiver {
    pub fn start(
        tag: &str,
        set: &Settings,
        site: &Site,
        broker: &Broker,
        store: &str,
        mode: Mode,
    ) -> Self {
        // A rush has to meet the cap, which a short run is too small to reach.
        // Otherwise the cap is the listener's own for this memory.
        let cap = match mode {
            Mode::Rush => (set.hosts / 4).max(8).to_string(),
            _ => "null".to_owned(),
        };
        let config = include_str!("../fixtures/wec/load.yaml")
            .replace("{http}", &free_port().to_string())
            .replace("{broker}", &broker.address)
            .replace("{dead}", crate::DEAD_LETTERS)
            .replace("{port}", &site.port.to_string())
            .replace("{store}", store)
            .replace("{cap}", &cap);
        fs::write(site.dir.path().join("receiver.yaml"), config).unwrap();

        let name = shared_service::container_name(&SUITE, Some(tag), "receiver");
        let owner = fs::metadata(site.dir.path()).unwrap();
        // A test build links librdkafka dynamically and the image has none.
        lend_libraries(&set.binary, &site.dir.path().join("lib"));
        // `timeout` ends the receiver where this process is killed and can't
        // remove it.
        let run = format!(
            "run --detach --name {name} --network host --workdir /work --user {}:{} \
             --memory {memory}m --memory-swap {memory}m --ulimit nofile=65536:65536 \
             --volume {}:/usr/local/bin/dfe-receiver:ro --volume {}:/work \
             --env DFE_RECEIVER_VERSION_CHECK__ENABLED=false \
             --env OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1 \
             {IMAGE} timeout --signal=KILL {} \
             env LD_LIBRARY_PATH=/work/lib /usr/local/bin/dfe-receiver \
             --config /work/receiver.yaml --metrics-addr 127.0.0.1:{} --log-format text",
            owner.uid(),
            owner.gid(),
            set.binary.display(),
            site.dir.path().display(),
            set.secs + set.outage.as_secs() + 900,
            free_port(),
            memory = set.memory_mib,
        );
        let arguments: Vec<_> = run.split_whitespace().collect();
        assert!(docker(&arguments).is_some(), "the receiver starts");
        Self { name }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Add its peaks so far, and say whether it runs. Both marks are the
    /// kernel's high-water ones, and a killed container takes them with it.
    pub fn read(&self, peaks: &mut Peaks) -> bool {
        let top = docker(&["top", &self.name, "-eo", "pid,comm"]).unwrap_or_default();
        let line = top.lines().find(|line| line.ends_with("dfe-receiver"));
        if let Some(pid) = line.and_then(|line| line.split_whitespace().next()) {
            peaks.read(pid);
        }
        let format = "{{.State.Running}} {{.State.OOMKilled}}";
        let state = docker(&["inspect", "--format", format, &self.name]).unwrap_or_default();
        if state.trim().ends_with("true") {
            peaks.oom_kills = peaks.oom_kills.max(1);
        }
        state.starts_with("true")
    }

    pub fn log(&self) -> String {
        let out = shared_service::docker(&["logs", &self.name]);
        let both = [out.stdout, out.stderr].concat();
        String::from_utf8_lossy(&both).into_owned()
    }

    pub fn log_tail(&self) -> String {
        let log = self.log();
        let lines: Vec<_> = log.lines().collect();
        lines[lines.len().saturating_sub(15)..].join("\n")
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        let _ = shared_service::docker(&["rm", "--force", "--volumes", &self.name]);
    }
}
