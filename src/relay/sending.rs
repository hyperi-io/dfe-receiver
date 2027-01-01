// Project:   dfe-receiver
// File:      src/relay/sending.rs
// Purpose:   What a config with a `relay` section needs
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The checks on a receiver that sends its records to another, a site.

#[cfg(feature = "otlp")]
use std::io;
#[cfg(feature = "otlp")]
use std::path::Path;

#[cfg(feature = "otlp")]
use scalo::Environment;
#[cfg(feature = "otlp")]
use scalo::tls::ClientTlsConfig;
#[cfg(feature = "otlp")]
use tracing::warn;

#[cfg(feature = "otlp")]
use crate::config::Remote;
use crate::config::{Config, DestinationRef, RelayConfig};
#[cfg(feature = "otlp")]
use crate::relay::outbound::QUEUE;

/// The folder under `relay.path` that Windows event bookmarks go in.
pub(crate) const WINDOWS: &str = "windows";

/// The smallest limit scalo's queue opens with, twice its 4 MiB block.
const LEAST_DISK_BYTES: u64 = 2 * 4 * 1024 * 1024;

/// A site's senders, as scalo's health registry names them.
const WAYS_OUT: [&str; 2] = ["transport:otlp", "transport:http"];

/// The health of the consumer `kafka_in` reads with. The Kafka sink registers none.
const KAFKA_IN: &str = "transport:kafka";

/// Refuse a `relay` section that is written wrong, or one beside a setting it
/// can't work with.
///
/// # Errors
///
/// A message naming the key to change.
pub(crate) fn validate(config: &Config) -> Result<(), String> {
    let Some(relay) = &config.relay else {
        return Ok(());
    };
    check_section(relay)?;
    check_beside(config)
}

fn check_section(relay: &RelayConfig) -> Result<(), String> {
    if !relay.path.is_absolute() {
        return Err("relay.path has to be an absolute path".into());
    }
    if (1..LEAST_DISK_BYTES).contains(&relay.max_disk_bytes) {
        return Err(format!(
            "relay.max_disk_bytes has to be {LEAST_DISK_BYTES} or more, or 0 for all the disk has free"
        ));
    }
    #[cfg(feature = "otlp")]
    if let Some(remote) = relay.remote() {
        if relay.otlp.is_some() && relay.http.is_some() {
            return Err("relay takes one of otlp and http, as records go out one way".into());
        }
        return check_remote(&remote);
    }
    Err("one of relay.otlp and relay.http has to be set, as it's where the records go".into())
}

/// Refuse a way out that can't be sent to. The refusals leave the endpoint's
/// value out, as a URL can hold a password.
///
/// # Errors
///
/// A message naming the key to change.
#[cfg(feature = "otlp")]
pub(crate) fn check_remote(remote: &Remote<'_>) -> Result<(), String> {
    let key = remote.key;
    if remote.has_scheme("http://") {
        if !remote.allows_clear {
            return Err(format!(
                "{key}.endpoint is http://, which sends the token and the records in the clear: \
                 use https://, or set {key}.allow_insecure_transport"
            ));
        }
        if *remote.tls != ClientTlsConfig::default() {
            return Err(format!("{key}.tls can't be set with an http:// endpoint"));
        }
    } else if !remote.has_scheme("https://") {
        return Err(format!("{key}.endpoint has to start with https://"));
    } else if !remote.takes_server_name && remote.tls.server_name.is_some() {
        return Err(format!(
            "{key}.tls.server_name can't be set, as only relay.otlp with protocol grpc takes it"
        ));
    }
    let host = remote.endpoint.split_once("://").unwrap_or_default().1;
    if host.is_empty() || host.starts_with(['/', ':', '?', '#']) {
        return Err(format!("{key}.endpoint names no host"));
    }
    if remote.token_file.as_os_str().is_empty() {
        return Err(format!(
            "{key}.token_file has to name the file with this site's token"
        ));
    }
    Ok(())
}

fn check_beside(config: &Config) -> Result<(), String> {
    let refuse = |key: &str| {
        Err(format!(
            "{key} can't be set beside relay, which is where every record goes"
        ))
    };
    if !config.kafka.brokers.is_empty() {
        return refuse("kafka.brokers");
    }
    // `transport: grpc` fills in `destinations.default`, so it's named first.
    if config.is_direct() {
        return refuse("transport: grpc");
    }
    let destinations = &config.destinations;
    if let Some(name) = destinations.named.keys().min() {
        return refuse(&format!("destinations.{name}"));
    }
    if !destinations.sources.is_empty() {
        return refuse("destinations.sources");
    }
    if destinations.default != DestinationRef::default() {
        return refuse("destinations.default");
    }
    if !config.routing.enrich {
        return Err(
            "routing.enrich has to be true with relay, as the receiver it sends to turns away a \
             record with no _source"
                .into(),
        );
    }
    if config.routing.default_source.is_empty() {
        return Err(
            "routing.default_source can't be empty with relay, as the receiver it sends to turns \
             away a record with no _source"
                .into(),
        );
    }
    if !config.server.acknowledgements.enabled {
        return Err(
            "server.acknowledgements.enabled has to be true with relay, so a sender is answered \
             once its records are on disk"
                .into(),
        );
    }
    Ok(())
}

/// Refuse a reload from `current` to `next` that changes the `relay` section.
///
/// # Errors
///
/// A message naming the section.
pub(crate) fn check_reload(current: &Config, next: &Config) -> Result<(), String> {
    if current.relay == next.relay {
        Ok(())
    } else {
        Err("relay has changed, which takes a restart".into())
    }
}

/// Hand `config.health` to scalo's registry. A site is ready while its queue
/// takes records, so its way out is reported and never fails readiness, and
/// nor does the Kafka cluster `kafka_in` reads.
pub(crate) fn apply_health(config: &Config) {
    let mut health = config.health.clone();
    if config.relay.is_some() {
        health.report_only.extend(WAYS_OUT.map(String::from));
    }
    if config.kafka_in.enabled {
        health.report_only.push(KAFKA_IN.into());
    }
    health.apply();
}

/// Refuse a queue on a container's own disk, and log a warning of one on a
/// host's system disk.
///
/// # Errors
///
/// A message naming `relay.path`, also where it can't be read.
#[cfg(feature = "otlp")]
pub(crate) async fn check_folders(
    relay: &RelayConfig,
    environment: Environment,
) -> Result<(), String> {
    if let Some(warning) = shared_disk(relay, environment).await? {
        warn!("{warning}");
    }
    Ok(())
}

/// The warning of [`check_folders`].
#[cfg(feature = "otlp")]
async fn shared_disk(
    relay: &RelayConfig,
    environment: Environment,
) -> Result<Option<String>, String> {
    let advice = if relay.max_disk_bytes > 0 {
        "give it a disk of its own"
    } else {
        "give it a disk of its own, or set relay.max_disk_bytes"
    };
    let path = check_disk(&relay.path, advice, environment).await?;
    // The queue's own folder can be a link to another disk.
    let queue = check_disk(&relay.path.join(QUEUE), advice, environment).await?;
    Ok(path.or(queue))
}

/// Refuse `path` on a container's own disk, and return a warning with `advice`
/// for one on a host's system disk.
///
/// # Errors
///
/// A message naming `relay.path`, also where the path can't be read.
#[cfg(feature = "otlp")]
async fn check_disk(
    path: &Path,
    advice: &str,
    environment: Environment,
) -> Result<Option<String>, String> {
    let shown = path.display();
    let disk = disk_of(path).await?;
    if disk.is_none() || disk != disk_of(Path::new("/")).await? {
        return Ok(None);
    }
    if environment.is_container() {
        return Err(format!(
            "relay.path {shown} is on the container's own disk, which is deleted with the \
             container: mount a volume there"
        ));
    }
    Ok(Some(format!(
        "relay.path {shown} is on the system disk, which the records can fill: {advice}"
    )))
}

/// The device of `path`, or of the nearest folder above it that exists. `None`
/// where the platform names none.
#[cfg(all(unix, feature = "otlp"))]
async fn disk_of(path: &Path) -> Result<Option<u64>, String> {
    use std::os::unix::fs::MetadataExt;

    for folder in path.ancestors() {
        match tokio::fs::metadata(folder).await {
            Ok(found) => return Ok(Some(found.dev())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("relay.path {} can't be read: {e}", path.display())),
        }
    }
    Ok(None)
}

#[cfg(all(not(unix), feature = "otlp"))]
#[expect(clippy::unused_async, reason = "Unix reads the disk here")]
async fn disk_of(_path: &Path) -> Result<Option<u64>, String> {
    Ok(None)
}

#[cfg(all(test, feature = "otlp"))]
mod tests {
    use super::*;

    /// A site's config.
    const SITE: &str = r#"
relay:
  path: /var/lib/dfe-receiver/relay
  otlp: { endpoint: "https://central.example.com:4317", token_file: /run/secrets/relay-token }
"#;

    /// The config of a site that posts NDJSON.
    const HTTP: &str = r#"
relay:
  path: /var/lib/dfe-receiver/relay
  http: { endpoint: "https://central.example.com:8443", token_file: /run/secrets/relay-token }
"#;

    const WEBHOOK: &str = r#"
webhook:
  enabled: true
  callers: [{ name: runzero, topic: runzero_land, auth: { secret_source: "env:RUNZERO" } }]
"#;

    const WINDOWS_EVENTS: &str = r#"
wec:
  enabled: true
  listeners:
    - bind_address: "0.0.0.0:5986"
      tls: { enabled: true, cert_file: /etc/tls.crt, key_file: /etc/tls.key }
      identities: [{ credential: hosts, ca_files: [/etc/ca.pem], names: ["*.example.com"] }]
"#;

    /// A credential for a site that sends to this one.
    const OTHER_SITE: &str = "ingest_bindings: { credentials: { site-b: { relay: { writes: [{ org: acme, sources: [web] }] } } } }\n";

    /// Load `yaml` as `--config` does, then check it as the start does.
    fn load(yaml: &str) -> Result<Config, String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, yaml).unwrap();
        let config = Config::load_from_file(path.to_str().unwrap()).map_err(|e| e.to_string())?;
        config.validate().map_err(|e| e.to_string())?;
        Ok(config)
    }

    /// [`SITE`] with `from` replaced.
    fn swap(from: &str, to: &str) -> String {
        assert!(SITE.contains(from), "{from}");
        SITE.replace(from, to)
    }

    fn with(more: &str) -> String {
        format!("{SITE}{more}\n")
    }

    #[test]
    fn a_site_loads_with_no_broker() {
        for (case, yaml) in [
            ("the example", SITE.to_owned()),
            ("NDJSON", HTTP.to_owned()),
            (
                "http in the clear, on purpose",
                swap(
                    "endpoint: \"https:",
                    "allow_insecure_transport: true, endpoint: \"http:",
                ),
            ),
            (
                "a scheme in capitals",
                swap("\"https://central", "\" HTTPS://central"),
            ),
            (
                "the smallest limit",
                swap("  otlp:", "  max_disk_bytes: 8388608\n  otlp:"),
            ),
            ("a webhook", with(WEBHOOK)),
            (
                "another site, with no durable dead-letter file",
                with(&format!(
                    "{OTHER_SITE}server: {{ auth: {{ mode: bearer, bearer: {{ tokens: [\"site-b:token-site-b-0123456789\"] }} }} }}\n\
                     routing: {{ dlq: {{ enabled: false }} }}"
                )),
            ),
            ("Windows events", with(WINDOWS_EVENTS)),
            (
                "Windows events with no dead-letter queue",
                with(&format!(
                    "{WINDOWS_EVENTS}routing: {{ dlq: {{ enabled: false }} }}"
                )),
            ),
        ] {
            let loaded = load(&yaml);
            assert!(loaded.is_ok(), "{case}: {:?}", loaded.err());
        }
    }

    /// Without `relay` the same configs still need their broker.
    #[test]
    fn a_receiver_with_no_relay_still_needs_a_broker() {
        for yaml in ["{}", WEBHOOK] {
            let refused = load(yaml).expect_err(yaml);
            assert!(refused.contains("kafka.brokers"), "{refused}");
        }
        assert!(Config::default().relay.is_none());
    }

    #[test]
    fn each_refusal_names_the_key_to_change() {
        let grpc = "{ grpc: { endpoint: \"http://a:6000\" } }";
        let windows = |more: &str| with(&format!("{WINDOWS_EVENTS}{more}"));
        let mut wrong = Vec::new();
        for (key, yaml) in [
            ("relay.path", swap("/var/lib", "var/lib")),
            (
                "relay.path",
                swap("  path: /var/lib/dfe-receiver/relay\n", ""),
            ),
            (
                "one of relay.otlp and relay.http",
                "relay: { path: /data/relay }\n".into(),
            ),
            (
                "relay.max_disk_bytes",
                swap("  otlp:", "  max_disk_bytes: 8388607\n  otlp:"),
            ),
            (
                "relay takes one of",
                swap("  otlp:", "  http: { endpoint: x }\n  otlp:"),
            ),
            ("relay.http.endpoint", HTTP.replace("https://", "")),
            (
                "relay.http.allow_insecure_transport",
                HTTP.replace("https:", "http:"),
            ),
            (
                "relay.http.tls.server_name",
                HTTP.replace("endpoint:", "tls: { server_name: central }, endpoint:"),
            ),
            (
                "relay.http.token_file",
                HTTP.replace(", token_file: /run/secrets/relay-token", ""),
            ),
            (
                "relay.http can't be set beside a relay credential",
                format!("{HTTP}{OTHER_SITE}"),
            ),
            ("relay.otlp.endpoint", swap("https://", "")),
            (
                "relay.otlp.endpoint",
                swap("https://central.example.com:4317", ""),
            ),
            (
                "relay.otlp.allow_insecure_transport",
                swap("https:", "http:"),
            ),
            (
                "relay.otlp.tls can't be set",
                swap(
                    "endpoint: \"https:",
                    "tls: { server_name: central }, allow_insecure_transport: true, endpoint: \"http:",
                ),
            ),
            (
                "relay.otlp.tls.server_name",
                swap(
                    "endpoint:",
                    "protocol: http, tls: { server_name: central }, endpoint:",
                ),
            ),
            (
                "relay.otlp.token_file",
                swap(", token_file: /run/secrets/relay-token", ""),
            ),
            (
                "kafka.brokers",
                with("kafka: { brokers: [\"kafka:9092\"] }"),
            ),
            ("transport: grpc", with("transport: grpc")),
            (
                "destinations.archiver",
                with(&format!("destinations: {{ archiver: {grpc} }}")),
            ),
            (
                "destinations.sources",
                with("destinations: { sources: { web: loader } }"),
            ),
            (
                "destinations.default",
                with("destinations: { default: loader }"),
            ),
            ("routing.enrich", with("routing: { enrich: false }")),
            (
                "routing.default_source",
                with("routing: { default_source: \"\" }"),
            ),
            (
                "server.acknowledgements.enabled",
                with("server: { acknowledgements: { enabled: false } }"),
            ),
            (
                "server.auth.mode has to read a bearer token",
                with(OTHER_SITE),
            ),
            (
                "wec.acknowledgements.enabled",
                windows("  acknowledgements: { enabled: false }"),
            ),
            (
                "wec.bookmarks.store",
                windows("  bookmarks: { store: kafka }"),
            ),
            (
                "wec.bookmarks.file.path has to be under relay.path",
                windows("  bookmarks: { file: { path: /var/lib/elsewhere } }"),
            ),
            (
                "wec.bookmarks.file.path has to be under relay.path",
                windows(
                    "  bookmarks: { file: { path: /var/lib/dfe-receiver/relay/../elsewhere } }",
                ),
            ),
        ] {
            match load(&yaml) {
                Err(refused) if refused.contains(key) => {}
                other => wrong.push((key, other.err())),
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Windows event bookmarks sit on the volume the records wait on.
    #[test]
    fn a_sites_bookmarks_go_under_its_path() {
        let own = "  bookmarks: { file: { path: /var/lib/dfe-receiver/relay/hosts } }\n";
        for (more, path) in [
            ("", "/var/lib/dfe-receiver/relay/windows"),
            (own, "/var/lib/dfe-receiver/relay/hosts"),
        ] {
            let config = load(&with(&format!("{WINDOWS_EVENTS}{more}"))).unwrap();
            assert_eq!(config.wec.bookmarks.file.path, Path::new(path));
        }
        let central = format!("kafka: {{ brokers: [\"kafka:9092\"] }}\n{WINDOWS_EVENTS}");
        let config = load(&central).unwrap();
        let path = Path::new("/var/lib/dfe-receiver/wec");
        assert_eq!(config.wec.bookmarks.file.path, path);
    }

    /// A site with its queue at `queue`.
    fn queued_at(queue: &Path) -> RelayConfig {
        RelayConfig {
            path: queue.into(),
            ..RelayConfig::default()
        }
    }

    /// A container's own disk stops the start, and a host's only warns.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_path_on_the_containers_own_disk_is_refused() {
        let missing = Path::new("/no-such-folder/relay");
        for environment in [
            Environment::Docker,
            Environment::Kubernetes,
            Environment::Container,
        ] {
            let refused = check_folders(&queued_at(missing), environment).await;
            let refused = refused.unwrap_err();
            assert!(
                refused.contains("relay.path /no-such-folder/relay is on"),
                "{environment}: {refused}"
            );
        }
        let on_a_host = check_folders(&queued_at(missing), Environment::BareMetal).await;
        assert_eq!(on_a_host, Ok(()), "a plain host");
        let below_a_file = Path::new("/etc/passwd/relay");
        let below = queued_at(below_a_file);
        let refused = check_folders(&below, Environment::BareMetal).await;
        assert!(refused.unwrap_err().contains("relay.path /etc/passwd"));
    }

    /// `/dev/shm` is a real tmpfs, so it stands in for a mounted volume.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_path_on_a_volume_starts_in_a_container() {
        use std::os::unix::fs::MetadataExt;

        let device = |path: &str| std::fs::metadata(path).map(|found| found.dev()).ok();
        let Ok(volume) = tempfile::tempdir_in("/dev/shm") else {
            eprintln!("skipped: this host has no writable /dev/shm");
            return;
        };
        if device("/dev/shm") == device("/") {
            eprintln!("skipped: /dev/shm is not a mount here");
            return;
        }
        for path in [volume.path().to_owned(), volume.path().join("not/made/yet")] {
            let queue = queued_at(&path);
            let checked = check_folders(&queue, Environment::Kubernetes).await;
            assert_eq!(checked, Ok(()), "{}", path.display());
        }

        // The volume holds a link to a folder on the container's own disk.
        std::os::unix::fs::symlink("/etc", volume.path().join(QUEUE)).unwrap();
        let linked = queued_at(volume.path());
        let refused = check_folders(&linked, Environment::Kubernetes).await;
        assert!(refused.unwrap_err().contains("the container's own disk"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_warning_of_the_system_disk_names_what_to_change() {
        let mut site = queued_at(Path::new("/no-such-folder/relay"));
        let uncapped = shared_disk(&site, Environment::BareMetal).await;
        let uncapped = uncapped.unwrap().unwrap();
        assert!(uncapped.contains("or set relay.max_disk_bytes"));
        site.max_disk_bytes = LEAST_DISK_BYTES;
        let capped = shared_disk(&site, Environment::BareMetal).await;
        let capped = capped.unwrap().unwrap();
        assert!(capped.contains("relay.path"), "{capped}");
        assert!(!capped.contains("max_disk_bytes"), "{capped}");
    }
}
