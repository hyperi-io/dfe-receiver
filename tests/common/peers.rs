// Project:   dfe-receiver
// File:      tests/common/peers.rs
// Purpose:   Real external peers in Docker, the built receiver binary, and a stand-in destination
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Harness for tests whose counterpart is a real tool, not our own code.
//!
//! A peer (Fluent Bit, Filebeat, Logstash, Vector, the OpenTelemetry Collector,
//! `openssl s_client`) runs in one Docker container for the whole test, driven
//! by the docker CLI. The receiver under test is the built `dfe-receiver`
//! binary started with a config file, the path an operator takes, so the
//! binary's own start-up code runs, including the rustls provider install.
//! Records are read from a gRPC destination the test stands up in its place.
//!
//! nextest gives each test its own process, so a container is shared by the
//! cases inside one test, not across tests. Each peer therefore has one test
//! with a table of cases, which keeps it to one container per tool.
//!
//! Peers run on the Docker host's network (`--network host`), so they reach the
//! receiver on `127.0.0.1`, the same assumption the Kafka and OpenBao helpers
//! make about the daemon.

use std::collections::BTreeMap;
#[cfg(target_os = "linux")]
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dfe_receiver::config::{Config, TlsConfig};
use scalo::transport::TransportReceiver;
use tokio::process::Command;

use scalo::deployment::test_support::shared_service;

use super::{ClosedPort, SUITE, grpc_destination};

/// Throwaway certificates are made by this image, so the host needs no openssl.
///
/// renovate: datasource=docker depName=alpine/openssl
pub const OPENSSL_IMAGE: &str =
    "alpine/openssl:3.5.9@sha256:1c361a204e9791bec6202bccbd1065eafaa65cb5a1a9a06ae000238569fba6a2";

/// renovate: datasource=docker depName=fluent/fluent-bit
pub const FLUENT_BIT_IMAGE: &str = "fluent/fluent-bit:5.1.5@sha256:2740f387f6e68fab66d28e4fa6a853387b9cab6ffb4cb78958f69bba4eb0e7b4";

/// renovate: datasource=docker depName=fluent/fluentd
pub const FLUENTD_IMAGE: &str = "fluent/fluentd:v1.20.1-1.0@sha256:188ca130e9998adb2587cfa09416336b6d3bc309153b4564c48f9023fda12124";

/// renovate: datasource=docker depName=otel/opentelemetry-collector-contrib
pub const OTEL_COLLECTOR_IMAGE: &str = "otel/opentelemetry-collector-contrib:0.164.0@sha256:340c9ca6a36617084c6661bdc4f0fe92b7cda5a805d61673ec8db375fddc522b";

/// Elastic's Filebeat, from Elastic's registry.
///
/// renovate: datasource=docker depName=docker.elastic.co/beats/filebeat
pub const FILEBEAT_IMAGE: &str = "docker.elastic.co/beats/filebeat:9.5.5@sha256:4b2042fcbeb781800bc7271d400f764bb7d670310dfd4fe03ade53d6c7ab78aa";

/// Elastic's Logstash, from Elastic's registry.
///
/// renovate: datasource=docker depName=docker.elastic.co/logstash/logstash
pub const LOGSTASH_IMAGE: &str = "docker.elastic.co/logstash/logstash:9.5.5@sha256:d170c92166492ff82433395734121dcd2c73140038a03e252299384a01c9aae5";

/// renovate: datasource=docker depName=timberio/vector
pub const VECTOR_IMAGE: &str = "timberio/vector:0.60.0-distroless-libc@sha256:a9ed9a4710bdc2efa66e94c1e8edc7b439709e6e50079f1e1b2b1bf479d387da";

/// Directory inside a peer container the test's files are copied to.
pub const PEER_DIR: &str = "/dfe-test";

/// How long a container image may take to pull.
const PEER_START_DEADLINE: Duration = Duration::from_secs(300);

/// How many times a peer's container is created before the test fails.
const CREATE_ATTEMPTS: usize = 3;

/// How long to wait before creating it again.
const CREATE_RETRY_DELAY: Duration = Duration::from_secs(5);

/// How long one command in a peer may run before the test fails it.
const EXEC_DEADLINE: Duration = Duration::from_secs(90);

/// How long the receiver binary gets to open its listeners.
const RECEIVER_START_DEADLINE: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------
// Ports
// ---------------------------------------------------------------------------

/// The first port the kernel gives an outgoing connection.
fn first_outgoing_port() -> u16 {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .ok()
        .and_then(|range| range.split_whitespace().next()?.parse().ok())
        .unwrap_or(32_768)
}

/// A loopback TCP port held for this process until it ends.
///
/// The receiver binary is told its ports before it binds them, and may stop and
/// start again on them. The socket held here never listens, and shares its port
/// only with a listener that sets `SO_REUSEADDR`, as ours do. Another test's walk
/// binds without it and passes the port by. The port sits below the ones the
/// kernel gives outgoing connections, so no connection takes the UDP port of the
/// same number, and a port whose UDP side is in use is passed by.
///
/// # Panics
///
/// When no loopback port can be bound.
#[must_use]
pub fn free_port() -> u16 {
    held_port(first_outgoing_port()).lend().port()
}

/// The highest port under `limit` that is free for TCP and UDP, or one the
/// kernel picks where there is none.
///
/// # Panics
///
/// When no loopback port can be bound.
#[must_use]
pub fn held_port(limit: u16) -> ClosedPort {
    (2_048..limit)
        .rev()
        .find_map(|port| {
            let held = ClosedPort::hold(port).ok()?;
            std::net::UdpSocket::bind(("127.0.0.1", port)).ok()?;
            Some(held)
        })
        .or_else(|| ClosedPort::loopback().ok())
        .expect("a free loopback port")
}

/// A loopback address on a fresh free port.
#[must_use]
pub fn free_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], free_port()))
}

// ---------------------------------------------------------------------------
// Certificates
// ---------------------------------------------------------------------------

/// Certificates for a test, made by `openssl` in a container.
///
/// `ca.crt` signs `server` (valid for `localhost` and `127.0.0.1`) and `client`.
/// `rogue-ca.crt` is an unrelated CA that signs `rogue-client`, for the cases
/// where a peer must refuse or be refused. Keys are P-384 signed with SHA-384,
/// which the listeners' default `cnsa2` profile takes. `client-rsa` and
/// `rogue-client-rsa` are the same pair on RSA keys, for Logstash's HTTP
/// client, which reads no other kind. Every file is world-readable, since a
/// peer container may run as any user and these keys are throwaway.
pub struct Pki {
    dir: tempfile::TempDir,
}

const PKI_SCRIPT: &str = r#"set -e
mkdir /pki && cd /pki
key() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out "$1"; }
rsakey() { openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$1"; }
ca() {
  key "$1.key"
  openssl req -x509 -new -sha384 -key "$1.key" -subj "/CN=$1" -days 2 \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" -out "$1.crt"
}
leaf() {
  "${4:-key}" "$1.key"
  openssl req -new -key "$1.key" -subj "/CN=$1" -out "$1.csr"
  printf '%s\n' "basicConstraints=CA:FALSE" "$3" > "$1.ext"
  openssl x509 -req -sha384 -in "$1.csr" -CA "$2.crt" -CAkey "$2.key" -CAcreateserial -days 2 -extfile "$1.ext" -out "$1.crt"
}
ca ca
ca rogue-ca
leaf server ca "subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth"
leaf client ca "extendedKeyUsage=clientAuth"
leaf rogue-client rogue-ca "extendedKeyUsage=clientAuth"
leaf client-rsa ca "extendedKeyUsage=clientAuth" rsakey
leaf rogue-client-rsa rogue-ca "extendedKeyUsage=clientAuth" rsakey
rm -f *.csr *.ext *.srl
chmod 644 *
tar -cf - .
"#;

impl Pki {
    /// Generate the certificates.
    ///
    /// # Panics
    ///
    /// When Docker or the openssl image fails: a TLS test that cannot make its
    /// certificates has nothing to test.
    pub async fn generate() -> Self {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("temp dir: {e}"));
        let out = Command::new("docker")
            .args(["run", "--rm", "--entrypoint", "sh", OPENSSL_IMAGE, "-c"])
            .arg(PKI_SCRIPT)
            .stdin(Stdio::null())
            .output()
            .await
            .unwrap_or_else(|e| panic!("docker could not run: {e}"));
        assert!(
            out.status.success(),
            "the openssl container could not make certificates: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let tar = dir.path().join("pki.tar");
        std::fs::write(&tar, &out.stdout).unwrap_or_else(|e| panic!("write pki.tar: {e}"));
        let status = std::process::Command::new("tar")
            .arg("-xf")
            .arg(&tar)
            .arg("-C")
            .arg(dir.path())
            .status()
            .unwrap_or_else(|e| panic!("tar could not run: {e}"));
        assert!(status.success(), "tar could not unpack the certificates");
        std::fs::remove_file(&tar).unwrap_or_else(|e| panic!("remove pki.tar: {e}"));
        Self { dir }
    }

    /// The directory holding the files, to copy into a peer.
    #[must_use]
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// Path of a generated file on the host, such as `ca.crt` or `server.key`.
    #[must_use]
    pub fn file(&self, name: &str) -> String {
        self.dir.path().join(name).to_string_lossy().into_owned()
    }

    /// Path of a generated file inside a peer given [`Pki::dir`] as its files.
    #[must_use]
    pub fn in_peer(name: &str) -> String {
        format!("{PEER_DIR}/{name}")
    }

    /// Receiver-side TLS for a listener: the server certificate, and unless
    /// `client_auth` is `none`, the CA its clients' certificates must chain to.
    #[must_use]
    pub fn server_tls(&self, client_auth: &str) -> TlsConfig {
        TlsConfig {
            enabled: true,
            cert_file: Some(self.file("server.crt")),
            key_file: Some(self.file("server.key")),
            ca_files: (client_auth != "none")
                .then(|| self.file("ca.crt"))
                .into_iter()
                .collect(),
            client_auth: client_auth.to_string(),
            ..TlsConfig::default()
        }
    }
}

// ---------------------------------------------------------------------------
// Peer containers
// ---------------------------------------------------------------------------

/// What to start as a peer.
pub struct PeerSpec<'a> {
    /// The owning test, from `test_name!()`.
    pub test: &'a str,
    /// The tool, as it appears in the container name and its label.
    pub service: &'a str,
    /// Image reference pinned by digest.
    pub image: &'a str,
    /// Replaces the image's entrypoint when set.
    pub entrypoint: Option<&'a str>,
    /// Arguments after the image.
    pub args: Vec<String>,
    /// Host directory copied to [`PEER_DIR`] before the container starts.
    pub files: Option<&'a Path>,
    /// User to run as, such as `0:0`, when the image's default cannot read the files.
    pub user: Option<&'a str>,
    /// Environment variables for the container.
    pub env: Vec<(&'a str, &'a str)>,
    /// Single files copied in before the container starts, as host path and container path.
    pub extra_files: Vec<(PathBuf, String)>,
}

/// A running peer container, removed when dropped.
pub struct Peer {
    name: String,
}

/// The outcome of a command run in a peer.
#[derive(Debug)]
pub struct Exec {
    /// Exit status.
    pub code: Option<i32>,
    /// Standard output and error, in that order.
    pub output: String,
}

async fn docker(args: &[&str]) -> Result<std::process::Output, String> {
    Command::new("docker")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| format!("docker could not run: {e}"))
}

impl Peer {
    /// Create, fill and start the container.
    ///
    /// # Errors
    ///
    /// The docker CLI's complaint when the image cannot be pulled, the files
    /// cannot be copied in, or the container will not start.
    pub async fn start(spec: PeerSpec<'_>) -> Result<Self, String> {
        let name = shared_service::container_name(&SUITE, Some(spec.test), spec.service);
        let mut create: Vec<String> = ["create", "--name", &name, "--network", "host"]
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        for (key, value) in shared_service::labels(&SUITE, spec.service, std::process::id()) {
            create.extend(["--label".to_string(), format!("{key}={value}")]);
        }
        if let Some(user) = spec.user {
            create.extend(["--user".to_string(), user.to_string()]);
        }
        for (key, value) in &spec.env {
            create.extend(["--env".to_string(), format!("{key}={value}")]);
        }
        if let Some(entrypoint) = spec.entrypoint {
            create.extend(["--entrypoint".to_string(), entrypoint.to_string()]);
        }
        create.push(spec.image.to_string());
        create.extend(spec.args);

        let refs: Vec<&str> = create.iter().map(String::as_str).collect();
        // `create` pulls a missing image, and a registry can fail one request with a 5xx.
        let create_retried = async {
            let mut created = docker(&refs).await?;
            for _ in 1..CREATE_ATTEMPTS {
                if created.status.success() {
                    break;
                }
                tokio::time::sleep(CREATE_RETRY_DELAY).await;
                created = docker(&refs).await?;
            }
            Ok::<_, String>(created)
        };
        let created = tokio::time::timeout(PEER_START_DEADLINE, create_retried)
            .await
            .map_err(|_| format!("{} did not pull within {PEER_START_DEADLINE:?}", spec.image))??;
        if !created.status.success() {
            return Err(format!(
                "docker create {} failed: {}",
                spec.image,
                String::from_utf8_lossy(&created.stderr)
            ));
        }
        // From here the Drop impl removes the container on any early return.
        let peer = Self { name };

        if let Some(dir) = spec.files {
            let src = format!("{}/.", dir.display());
            let dest = format!("{}:{PEER_DIR}", peer.name);
            let copied = docker(&["cp", &src, &dest]).await?;
            if !copied.status.success() {
                return Err(format!(
                    "docker cp into {} failed: {}",
                    peer.name,
                    String::from_utf8_lossy(&copied.stderr)
                ));
            }
        }
        for (host, inside) in &spec.extra_files {
            let dest = format!("{}:{inside}", peer.name);
            let copied = docker(&["cp", &host.to_string_lossy(), &dest]).await?;
            if !copied.status.success() {
                return Err(format!(
                    "docker cp {} into {} failed: {}",
                    host.display(),
                    peer.name,
                    String::from_utf8_lossy(&copied.stderr)
                ));
            }
        }
        let started = docker(&["start", &peer.name]).await?;
        if !started.status.success() {
            return Err(format!(
                "docker start {} failed: {}",
                peer.name,
                String::from_utf8_lossy(&started.stderr)
            ));
        }
        Ok(peer)
    }

    /// The container's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Run a command in the container.
    ///
    /// # Panics
    ///
    /// When the docker CLI cannot run.
    pub async fn exec(&self, args: &[&str]) -> Exec {
        let mut full = vec!["exec", self.name.as_str()];
        full.extend_from_slice(args);
        let out = tokio::time::timeout(EXEC_DEADLINE, docker(&full))
            .await
            .unwrap_or_else(|_| panic!("docker exec {full:?} ran past {EXEC_DEADLINE:?}"))
            .unwrap_or_else(|e| panic!("docker exec: {e}"));
        let mut output = String::from_utf8_lossy(&out.stdout).into_owned();
        output.push_str(&String::from_utf8_lossy(&out.stderr));
        Exec {
            code: out.status.code(),
            output,
        }
    }

    /// Start a command in the container and leave it running.
    ///
    /// # Panics
    ///
    /// When docker cannot start the command.
    pub async fn exec_detached(&self, args: &[&str]) {
        let mut full = vec!["exec", "--detach", self.name.as_str()];
        full.extend_from_slice(args);
        let out = docker(&full)
            .await
            .unwrap_or_else(|e| panic!("docker exec --detach: {e}"));
        assert!(
            out.status.success(),
            "docker exec --detach {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// Everything the container has written to stdout and stderr.
    pub async fn logs(&self) -> String {
        match docker(&["logs", &self.name]).await {
            Ok(out) => {
                let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
                text.push_str(&String::from_utf8_lossy(&out.stderr));
                text
            }
            Err(e) => e,
        }
    }

    /// Whether the container is still running.
    pub async fn running(&self) -> bool {
        docker(&["inspect", "--format", "{{.State.Running}}", &self.name])
            .await
            .is_ok_and(|out| String::from_utf8_lossy(&out.stdout).trim() == "true")
    }

    /// Wait until the container's logs contain `needle`.
    ///
    /// # Errors
    ///
    /// The log so far, when the container exits first or the wait runs out.
    pub async fn wait_for_log(&self, needle: &str, within: Duration) -> Result<(), String> {
        let deadline = Instant::now() + within;
        loop {
            let logs = self.logs().await;
            if logs.contains(needle) {
                return Ok(());
            }
            let running = self.running().await;
            if !running || Instant::now() > deadline {
                return Err(format!(
                    "{} never logged {needle:?} (running: {running}). Log:\n{logs}",
                    self.name
                ));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "--force", "--volumes", &self.name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

// ---------------------------------------------------------------------------
// Stand-in destination
// ---------------------------------------------------------------------------

/// Whether `record` holds `marker` as a whole token, so `case-a` does not match inside `case-a-wrong-ca`.
fn has_marker(record: &str, marker: &str) -> bool {
    record.match_indices(marker).any(|(start, _)| {
        record[start + marker.len()..]
            .chars()
            .next()
            .is_none_or(|next| !(next.is_alphanumeric() || next == '-' || next == '_'))
    })
}

/// A gRPC Push listener standing in for dfe-loader, collecting every record
/// the receiver delivers to it as text.
pub struct Sink {
    endpoint: String,
    seen: Arc<parking_lot::Mutex<Vec<String>>>,
    collector: tokio::task::JoinHandle<()>,
}

impl Sink {
    /// Start the listener on a free loopback port.
    pub async fn start() -> Self {
        let (endpoint, transport) = grpc_destination().await;
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let collected = Arc::clone(&seen);
        let collector = tokio::spawn(async move {
            loop {
                if let Ok(batch) = transport.recv(100).await {
                    let mut seen = collected.lock();
                    for record in batch.records {
                        seen.push(String::from_utf8_lossy(&record.payload).into_owned());
                    }
                } else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        });
        Self {
            endpoint,
            seen,
            collector,
        }
    }

    /// The `http://host:port` the receiver delivers to.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// How many records so far contain `marker`.
    #[must_use]
    pub fn count(&self, marker: &str) -> usize {
        self.seen
            .lock()
            .iter()
            .filter(|r| has_marker(r, marker))
            .count()
    }

    /// Wait until one record contains every one of `markers`.
    pub async fn wait_for_all(&self, markers: &[&str], within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            if self
                .seen
                .lock()
                .iter()
                .any(|r| markers.iter().all(|m| has_marker(r, m)))
            {
                return true;
            }
            if Instant::now() > deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// A record containing `marker`, if one has arrived.
    #[must_use]
    pub fn find(&self, marker: &str) -> Option<String> {
        self.seen
            .lock()
            .iter()
            .find(|r| has_marker(r, marker))
            .cloned()
    }

    /// Wait until a record containing `marker` has arrived.
    pub async fn wait_for(&self, marker: &str, within: Duration) -> bool {
        self.wait_for_count(marker, 1, within).await
    }

    /// Wait until `want` records containing `marker` have arrived.
    pub async fn wait_for_count(&self, marker: &str, want: usize, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            if self.count(marker) >= want {
                return true;
            }
            if Instant::now() > deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The first records received, for a failure message.
    #[must_use]
    pub fn dump(&self) -> String {
        let seen = self.seen.lock();
        let shown: Vec<&str> = seen.iter().take(20).map(String::as_str).collect();
        format!(
            "destination holds {} records, first {}:\n{}",
            seen.len(),
            shown.len(),
            shown.join("\n")
        )
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.collector.abort();
    }
}

// ---------------------------------------------------------------------------
// Receiver binary
// ---------------------------------------------------------------------------

/// Whether process `pid` itself holds a listening TCP socket on the port of
/// every one of `addrs`. A connection that succeeds proves less, since another
/// process may hold the port.
#[cfg(target_os = "linux")]
fn listens_on(pid: u32, addrs: &[SocketAddr]) -> bool {
    let Ok(open) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
        return false;
    };
    let sockets: HashSet<String> = open
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter_map(|target| {
            let inode = target
                .to_str()?
                .strip_prefix("socket:[")?
                .strip_suffix(']')?;
            Some(inode.to_string())
        })
        .collect();
    // Fields: slot, local address, remote address, state, ..., inode in the tenth.
    let held: HashSet<u16> = ["tcp", "tcp6"]
        .iter()
        .filter_map(|table| std::fs::read_to_string(format!("/proc/{pid}/net/{table}")).ok())
        .flat_map(|table| {
            table
                .lines()
                .filter_map(|line| {
                    let fields: Vec<&str> = line.split_whitespace().collect();
                    let listening = fields.get(3) == Some(&"0A");
                    let ours = fields.get(9).is_some_and(|inode| sockets.contains(*inode));
                    let port = fields.get(1)?.rsplit(':').next()?;
                    (listening && ours).then(|| u16::from_str_radix(port, 16).ok())?
                })
                .collect::<Vec<_>>()
        })
        .collect();
    addrs.iter().all(|addr| held.contains(&addr.port()))
}

/// Whether every one of `addrs` takes a connection, where no `/proc` says
/// which process holds it.
#[cfg(not(target_os = "linux"))]
fn listens_on(_pid: u32, addrs: &[SocketAddr]) -> bool {
    addrs
        .iter()
        .all(|addr| std::net::TcpStream::connect(addr).is_ok())
}

/// Put `config` at `path` whole, as the receiver can read it at any moment.
fn write_config(path: &Path, config: &Config) -> Result<(), String> {
    let text = serde_json::to_string_pretty(config).map_err(|e| format!("config: {e}"))?;
    let beside = path.with_extension("new");
    std::fs::write(&beside, text)
        .and_then(|()| std::fs::rename(&beside, path))
        .map_err(|e| format!("write config: {e}"))
}

async fn run(command: &str, args: &[&str]) -> Result<(), String> {
    let status = Command::new(command)
        .args(args)
        .status()
        .await
        .map_err(|e| format!("{command}: {e}"))?;
    status
        .success()
        .then_some(())
        .ok_or_else(|| format!("{command} {args:?}: {status}"))
}

/// What a running receiver made of a new config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reload {
    /// Its routes are live.
    Live,
    /// The config before it stays. Holds the log line that says why.
    Refused(String),
}

impl Reload {
    fn of(line: &str) -> Option<Self> {
        if line.contains("Config reload refused") || line.contains("keeping current config") {
            return Some(Self::Refused(line.to_owned()));
        }
        // scalo logs the same words, with an `old_version`, before the pipeline has the config.
        let reloaded = line.contains("Configuration reloaded successfully");
        (reloaded && !line.contains("old_version")).then_some(Self::Live)
    }
}

/// The built receiver, started with a config file as an operator would, and
/// killed when dropped.
pub struct Receiver {
    child: tokio::process::Child,
    log: PathBuf,
    config: PathBuf,
    metrics: SocketAddr,
    _dir: tempfile::TempDir,
}

impl Receiver {
    /// Build a config from freshly held addresses, start the binary on it, and
    /// wait until it listens on every address `build` returns.
    ///
    /// `build` returns the config, the addresses to wait on, and whatever
    /// addresses the caller needs afterwards. The last of those comes back with
    /// the receiver. The sink becomes the only destination.
    ///
    /// # Errors
    ///
    /// The binary's log when it exits before its listeners open, or when they
    /// do not open in time.
    pub async fn start<T>(
        sink: &Sink,
        build: impl FnOnce() -> (Config, Vec<SocketAddr>, T),
    ) -> Result<(Self, T), String> {
        Self::start_as_is(None, || {
            let (mut config, listeners, addrs) = build();
            config.destinations.default = "loader".into();
            config.loader.transport = "grpc".to_string();
            config.loader.grpc_endpoint = Some(sink.endpoint().to_string());
            config.routing.dlq.enabled = false;
            (config, listeners, addrs)
        })
        .await
    }

    /// [`Self::start`] on the config `build` returns, unchanged. No file the
    /// receiver writes grows past `largest_file` 512-byte blocks, where given:
    /// the write fails, as on a full disk, until [`Self::lift_file_limit`].
    ///
    /// # Errors
    ///
    /// As [`Self::start`].
    pub async fn start_as_is<T>(
        largest_file: Option<u32>,
        build: impl FnOnce() -> (Config, Vec<SocketAddr>, T),
    ) -> Result<(Self, T), String> {
        let (config, listeners, addrs) = build();
        let receiver = Box::pin(Self::spawn(config, largest_file, &listeners)).await?;
        Ok((receiver, addrs))
    }

    async fn spawn(
        config: Config,
        largest_file: Option<u32>,
        listeners: &[SocketAddr],
    ) -> Result<Self, String> {
        let dir = tempfile::tempdir().map_err(|e| format!("temp dir: {e}"))?;
        let config_path = dir.path().join("receiver.yaml");
        write_config(&config_path, &config)?;
        let metrics = free_addr();
        let log = dir.path().join("receiver.log");
        let log_file = std::fs::File::create(&log).map_err(|e| format!("create log: {e}"))?;
        let log_err = log_file
            .try_clone()
            .map_err(|e| format!("clone log: {e}"))?;

        let binary = env!("CARGO_BIN_EXE_dfe-receiver");
        let mut command = if let Some(blocks) = largest_file {
            // With SIGXFSZ ignored, a write past the limit is an error and not a kill.
            let limited = format!("trap '' XFSZ; ulimit -S -f {blocks}; exec \"$0\" \"$@\"");
            let mut shell = Command::new("sh");
            shell.args(["-c", &limited, binary]);
            shell
        } else {
            Command::new(binary)
        };
        // A clean environment keeps this machine's DFE_RECEIVER_* and .env out of the run.
        let child = command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", dir.path())
            .env("DFE_RECEIVER_VERSION_CHECK__ENABLED", "false")
            .envs([super::pod_memory()])
            // The default span export target is localhost:4317, which another service on the host may own.
            .env("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
            .arg("--config")
            .arg(&config_path)
            .args([
                "--metrics-addr",
                &metrics.to_string(),
                "--log-format",
                "text",
            ])
            .current_dir(dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(log_err))
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("the receiver binary could not start: {e}"))?;
        let mut receiver = Self {
            child,
            log,
            config: config_path,
            metrics,
            _dir: dir,
        };
        receiver.wait_for_listeners(listeners).await?;
        Ok(receiver)
    }

    async fn wait_for_listeners(&mut self, listeners: &[SocketAddr]) -> Result<(), String> {
        let deadline = Instant::now() + RECEIVER_START_DEADLINE;
        loop {
            if let Ok(Some(status)) = self.child.try_wait() {
                return Err(format!(
                    "the receiver exited with {status} before its listeners opened. Log:\n{}",
                    self.log_text()
                ));
            }
            // A listener that cannot bind leaves the process up, so the log is the only sign.
            if self.log_text().contains("Protocol handler failed") {
                return Err(format!(
                    "a receiver listener failed to start. Log:\n{}",
                    self.log_text()
                ));
            }
            if self
                .child
                .id()
                .is_some_and(|pid| listens_on(pid, listeners))
            {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(format!(
                    "the receiver did not open {listeners:?} within {RECEIVER_START_DEADLINE:?}. Log:\n{}",
                    self.log_text()
                ));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Everything the binary has logged so far.
    #[must_use]
    pub fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// The value of `series`, its labels included as `/metrics` spells them,
    /// or `None` where it isn't there. Panics as [`Self::metrics`] does.
    pub async fn metric(&self, series: &str) -> Option<f64> {
        self.metrics(series).await.remove(series)
    }

    /// The status `/readyz` on the metrics port answers, which counts the health
    /// of what the receiver sends to. Panics when it doesn't answer.
    pub async fn readyz(&self) -> u16 {
        let url = format!("http://{}/readyz", self.metrics);
        let answer = reqwest::get(url).await;
        let answer = answer.unwrap_or_else(|e| panic!("no /readyz: {e:?}"));
        answer.status().as_u16()
    }

    /// Every series on `/metrics` that starts with `prefix`, and its value.
    ///
    /// # Panics
    ///
    /// When `/metrics` doesn't answer with a page.
    pub async fn metrics(&self, prefix: &str) -> BTreeMap<String, f64> {
        let url = format!("http://{}/metrics", self.metrics);
        let page = async { reqwest::get(url).await?.error_for_status()?.text().await }.await;
        page.unwrap_or_else(|e| panic!("no metrics: {e:?}. Log:\n{}", self.log_text()))
            .lines()
            .filter(|line| line.starts_with(prefix))
            .filter_map(|line| line.rsplit_once(' '))
            .filter_map(|(series, value)| Some((series.to_owned(), value.parse().ok()?)))
            .collect()
    }

    /// Swap the config file for `config`, and wait until its routes are live or
    /// it's refused. Listeners take up their auth section just after.
    ///
    /// # Errors
    ///
    /// The log, when neither happens within 30 seconds.
    pub async fn reload(&self, config: &Config) -> Result<Reload, String> {
        let seen = self.log_text().len();
        write_config(&self.config, config)?;
        run("kill", &["-HUP", &self.pid()?]).await?;
        // The receiver also polls the file, so an earlier reload can end after `seen`.
        let answer = || {
            let log = self.log_text();
            let (_, ours) = log.get(seen..)?.split_once("SIGHUP received")?;
            ours.lines().find_map(Reload::of)
        };
        super::eventually(Duration::from_secs(30), || answer().is_some()).await;
        answer().ok_or_else(|| format!("no reload. Log:\n{}", self.log_text()))
    }

    /// Let files grow past the limit [`Self::start_as_is`] set.
    ///
    /// # Errors
    ///
    /// When `prlimit` fails.
    pub async fn lift_file_limit(&self) -> Result<(), String> {
        let pid = self.pid()?;
        run("prlimit", &["--fsize=unlimited", "--pid", &pid]).await
    }

    /// Send SIGKILL and wait until the process is gone, its ports with it.
    ///
    /// # Panics
    ///
    /// When it can't be killed.
    pub async fn kill(&mut self) {
        self.child.kill().await.expect("kill the receiver");
    }

    /// Whether the process is still running.
    pub fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    /// The most resident memory the process has held, in KiB, from `VmHWM`.
    #[must_use]
    pub fn peak_rss_kib(&self) -> Option<u64> {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.child.id()?)).ok()?;
        status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))?
            .trim()
            .trim_end_matches("kB")
            .trim()
            .parse()
            .ok()
    }

    fn pid(&self) -> Result<String, String> {
        let pid = self.child.id().ok_or("the receiver has exited")?;
        Ok(pid.to_string())
    }

    /// Send SIGTERM, as a pod's kubelet does, and wait up to `within` for the
    /// process to exit. False unless it exits in time with a success status.
    pub async fn terminate(&mut self, within: Duration) -> bool {
        if let Some(pid) = self.child.id() {
            let sent = Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status()
                .await;
            if !sent.is_ok_and(|status| status.success()) {
                return false;
            }
        }
        let ended = tokio::time::timeout(within, self.child.wait()).await;
        matches!(ended, Ok(Ok(status)) if status.success())
    }

    /// Stop the receiver inside the pod's grace period, with nothing given up.
    ///
    /// # Panics
    ///
    /// When it is late, fails, or logs a queue it couldn't close or a drain it
    /// abandoned.
    pub async fn stop_as_a_pod(&mut self) {
        let grace = dfe_receiver::deployment::contract().termination_grace_seconds;
        let stopped = self.terminate(Duration::from_secs(grace.into())).await;
        let log = self.log_text();
        assert!(stopped, "no clean exit in {grace} s. Log:\n{log}");
        for given_up in [
            "Failed to close",
            "drain deadline",
            "A second shutdown signal",
        ] {
            assert!(!log.contains(given_up), "{given_up}. Log:\n{log}");
        }
    }
}

// ---------------------------------------------------------------------------
// Table results
// ---------------------------------------------------------------------------

/// Collects the outcome of each case in a table, so one run reports every
/// failing case and not only the first.
#[derive(Default)]
pub struct Cases {
    passed: Vec<String>,
    failed: Vec<String>,
}

impl Cases {
    /// Record one case.
    pub fn check(&mut self, name: &str, ok: bool, detail: impl FnOnce() -> String) {
        if ok {
            self.passed.push(name.to_string());
        } else {
            self.failed.push(format!("{name}: {}", detail()));
        }
    }

    /// Print what passed and fail on anything that did not.
    ///
    /// # Panics
    ///
    /// When any case failed, with every failure listed.
    pub fn finish(self, context: impl FnOnce() -> String) {
        for name in &self.passed {
            eprintln!("case ok: {name}");
        }
        assert!(
            self.failed.is_empty(),
            "{} of {} cases failed:\n{}\n\n{}",
            self.failed.len(),
            self.failed.len() + self.passed.len(),
            self.failed.join("\n"),
            context()
        );
    }
}
