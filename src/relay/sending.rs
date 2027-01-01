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
use std::path::Component;
#[cfg(feature = "otlp")]
use std::path::{Path, PathBuf};

#[cfg(feature = "otlp")]
use scalo::Environment;
#[cfg(feature = "otlp")]
use scalo::tls::ClientTlsConfig;
#[cfg(feature = "otlp")]
use tracing::warn;

#[cfg(feature = "otlp")]
use crate::config::Remote;
use crate::config::{Config, DestinationRef, RelayConfig, RelayFiles};
#[cfg(feature = "otlp")]
use crate::relay::outbound::QUEUE;

/// The folder under `relay.path` that Windows event bookmarks go in.
pub(crate) const WINDOWS: &str = "windows";

/// The smallest limit scalo's queue opens with, twice its 4 MiB block.
const LEAST_DISK_BYTES: u64 = 2 * 4 * 1024 * 1024;

/// The smallest limit it opens with for signed files, twice what one holds.
const LEAST_DISK_BYTES_FOR_FILES: u64 = 2 * 64 * 1024 * 1024;

/// The longest site name scalo's signed files take.
const MOST_SITE_BYTES: usize = 64;

/// A site's senders, as scalo's health registry names them.
const WAYS_OUT: [&str; 3] = ["transport:otlp", "transport:http", "transport:signed-files"];

/// The health of the consumer `kafka_in` reads with. The Kafka sink registers none.
const KAFKA_IN: &str = "transport:kafka";

const OVERLAP: &str =
    "relay.files.path has to be a folder apart from relay.path: neither can be inside the other";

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
    let (least, beside) = match relay.files {
        Some(_) => (LEAST_DISK_BYTES_FOR_FILES, " with relay.files"),
        None => (LEAST_DISK_BYTES, ""),
    };
    if (1..least).contains(&relay.max_disk_bytes) {
        return Err(format!(
            "relay.max_disk_bytes has to be {least} or more{beside}, or 0 for all the disk has free"
        ));
    }
    #[cfg(feature = "otlp")]
    if let Some(remote) = relay.remote() {
        if relay.files.is_some() || (relay.otlp.is_some() && relay.http.is_some()) {
            return Err(
                "relay takes one of otlp, http and files, as records go out one way".into(),
            );
        }
        return check_remote(&remote);
    }
    let Some(files) = &relay.files else {
        return Err(
            "one of relay.otlp, relay.http and relay.files has to be set, as it's where the \
             records go"
                .into(),
        );
    };
    if !cfg!(feature = "transport-signed-files") {
        return Err(
            "relay.files can't be set, as this build has no transport-signed-files feature".into(),
        );
    }
    check_files(relay, files)
}

fn check_files(relay: &RelayConfig, files: &RelayFiles) -> Result<(), String> {
    if !files.path.is_absolute() {
        return Err("relay.files.path has to be an absolute path".into());
    }
    for (key, path) in [
        ("relay.path", &relay.path),
        ("relay.files.path", &files.path),
    ] {
        if path.components().any(|part| part == Component::ParentDir) {
            return Err(format!("{key} can't have .. in it with relay.files"));
        }
    }
    if relay.path.starts_with(&files.path) || files.path.starts_with(&relay.path) {
        return Err(OVERLAP.into());
    }
    if files.signing_key_file.as_os_str().is_empty() {
        return Err(
            "relay.files.signing_key_file has to name the file with this site's private key".into(),
        );
    }
    let is_plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    if !(1..=MOST_SITE_BYTES).contains(&files.site.len()) || !files.site.bytes().all(is_plain) {
        return Err(format!(
            "relay.files.site has to be 1 to {MOST_SITE_BYTES} of a-z, 0-9 and -"
        ));
    }
    Ok(())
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

/// Refuse a folder of `relay` on a container's own disk, and folders that links
/// make one or put inside the other. Log a warning of each disk they share.
///
/// # Errors
///
/// A message naming the folder's key, also where it can't be read.
#[cfg(feature = "otlp")]
pub(crate) async fn check_folders(
    relay: &RelayConfig,
    environment: Environment,
) -> Result<(), String> {
    for warning in shared_disks(relay, environment).await? {
        warn!("{warning}");
    }
    Ok(())
}

/// The warnings of [`check_folders`].
#[cfg(feature = "otlp")]
async fn shared_disks(
    relay: &RelayConfig,
    environment: Environment,
) -> Result<Vec<String>, String> {
    let (queue_key, out_key) = ("relay.path", "relay.files.path");
    // The queue's own folder can be a link to another disk.
    let queue = relay.path.join(QUEUE);
    let apart = "give it a disk of its own";
    let capped = format!("{apart}, or set relay.max_disk_bytes");
    let advice = if relay.max_disk_bytes > 0 {
        apart
    } else {
        &capped
    };
    let path = check_disk(queue_key, &relay.path, advice, environment).await?;
    let linked = check_disk(queue_key, &queue, advice, environment).await?;
    let mut warnings = Vec::from_iter(path.or(linked));
    let Some(files) = &relay.files else {
        return Ok(warnings);
    };
    warnings.extend(check_disk(out_key, &files.path, apart, environment).await?);
    let out = resolved(out_key, &files.path).await?;
    for held in [&relay.path, &queue] {
        let held = resolved(queue_key, held).await?;
        if held.starts_with(&out) || out.starts_with(&held) {
            return Err(format!("{OVERLAP}, and links put them there"));
        }
    }
    let disk = disk_of(queue_key, &queue).await?;
    if disk.is_some() && disk == disk_of(out_key, &files.path).await? {
        warnings.push(format!(
            "{queue_key} and {out_key} are on one disk, so signed files can leave no room for \
             new records: give each a disk of its own"
        ));
    }
    Ok(warnings)
}

/// The `path` of `key` with the links followed in the part of it that exists.
#[cfg(feature = "otlp")]
async fn resolved(key: &str, path: &Path) -> Result<PathBuf, String> {
    for folder in path.ancestors() {
        match tokio::fs::canonicalize(folder).await {
            Ok(real) => {
                let rest = path.strip_prefix(folder).unwrap_or(Path::new(""));
                return Ok(real.join(rest));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{key} {} can't be read: {e}", path.display())),
        }
    }
    Ok(path.to_owned())
}

/// Refuse the `path` of `key` on a container's own disk, and return a warning
/// with `advice` for one on a host's system disk.
///
/// # Errors
///
/// A message naming `key`, also where the path can't be read.
#[cfg(feature = "otlp")]
async fn check_disk(
    key: &str,
    path: &Path,
    advice: &str,
    environment: Environment,
) -> Result<Option<String>, String> {
    let shown = path.display();
    let disk = disk_of(key, path).await?;
    if disk.is_none() || disk != disk_of(key, Path::new("/")).await? {
        return Ok(None);
    }
    if environment.is_container() {
        return Err(format!(
            "{key} {shown} is on the container's own disk, which is deleted with the \
             container: mount a volume there"
        ));
    }
    Ok(Some(format!(
        "{key} {shown} is on the system disk, which the records can fill: {advice}"
    )))
}

/// The device of the `path` of `key`, or of the nearest folder above it that
/// exists. `None` where the platform names none.
#[cfg(all(unix, feature = "otlp"))]
async fn disk_of(key: &str, path: &Path) -> Result<Option<u64>, String> {
    use std::os::unix::fs::MetadataExt;

    for folder in path.ancestors() {
        match tokio::fs::metadata(folder).await {
            Ok(found) => return Ok(Some(found.dev())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{key} {} can't be read: {e}", path.display())),
        }
    }
    Ok(None)
}

#[cfg(all(not(unix), feature = "otlp"))]
#[expect(clippy::unused_async, reason = "Unix reads the disk here")]
async fn disk_of(_key: &str, _path: &Path) -> Result<Option<u64>, String> {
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

    /// The config of a site that writes signed files.
    const FILES: &str = r#"
relay:
  path: /var/lib/dfe-receiver/relay
  files: { path: /var/lib/dfe-receiver/relay-files, signing_key_file: /run/secrets/site.key, site: "north-1" }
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
                "one of relay.otlp, relay.http and relay.files",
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
            (
                "relay takes one of",
                swap("  otlp:", "  files: { path: x }\n  otlp:"),
            ),
            (
                "relay takes one of",
                HTTP.replace("  http:", "  files: { path: x }\n  http:"),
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

    /// A site with its queue at `queue`, and its signed files at `out`.
    fn folders(queue: &Path, out: Option<&Path>) -> RelayConfig {
        RelayConfig {
            path: queue.into(),
            files: out.map(|path| RelayFiles {
                path: path.into(),
                ..RelayFiles::default()
            }),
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
            let refused = check_folders(&folders(missing, None), environment).await;
            let refused = refused.unwrap_err();
            assert!(
                refused.contains("relay.path /no-such-folder/relay is on"),
                "{environment}: {refused}"
            );
        }
        let on_a_host = check_folders(&folders(missing, None), Environment::BareMetal).await;
        assert_eq!(on_a_host, Ok(()), "a plain host");
        let below_a_file = Path::new("/etc/passwd/relay");
        let below = folders(below_a_file, None);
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
            let queue = folders(&path, None);
            let checked = check_folders(&queue, Environment::Kubernetes).await;
            assert_eq!(checked, Ok(()), "{}", path.display());
        }
        let out = Path::new("/no-such-folder/files");
        let own_disk = folders(volume.path(), Some(out));
        let refused = check_folders(&own_disk, Environment::Kubernetes).await;
        let refused = refused.unwrap_err();
        assert!(
            refused.contains("relay.files.path /no-such-folder/files is on the container's own"),
            "{refused}"
        );

        // The volume holds a link to a folder on the container's own disk.
        std::os::unix::fs::symlink("/etc", volume.path().join(QUEUE)).unwrap();
        let linked = folders(volume.path(), None);
        let refused = check_folders(&linked, Environment::Kubernetes).await;
        assert!(refused.unwrap_err().contains("the container's own disk"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn each_warning_of_a_shared_disk_names_what_to_change() {
        let mut site = folders(Path::new("/no-such-folder/relay"), None);
        let uncapped = shared_disks(&site, Environment::BareMetal).await.unwrap();
        assert!(uncapped[0].contains("or set relay.max_disk_bytes"));
        site.max_disk_bytes = LEAST_DISK_BYTES;
        let capped = shared_disks(&site, Environment::BareMetal).await.unwrap();
        assert!(capped[0].contains("relay.path"), "{capped:?}");
        assert!(!capped[0].contains("max_disk_bytes"), "{capped:?}");

        let dir = tempfile::tempdir().unwrap();
        let site = folders(&dir.path().join("a"), Some(&dir.path().join("b")));
        let warnings = shared_disks(&site, Environment::BareMetal).await.unwrap();
        let both = "relay.path and relay.files.path are on one disk";
        assert!(warnings.iter().any(|w| w.contains(both)), "{warnings:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn links_that_put_one_folder_inside_the_other_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let [queue, out] = ["queue", "out"].map(|name| dir.path().join(name));
        for folder in [queue.join("sub"), out.join("sub")] {
            std::fs::create_dir_all(folder).unwrap();
        }
        let link = |name: &str, to: &Path| {
            let link = dir.path().join(name);
            std::os::unix::fs::symlink(to, &link).unwrap();
            link
        };
        let to_queue = link("to-queue", &queue);
        let to_queue_sub = link("to-queue-sub", &queue.join("sub"));
        let to_out_sub = link("to-out-sub", &out.join("sub"));
        // (queue, files, whether they are apart)
        for (queue, out, is_apart) in [
            (&queue, &out, true),
            (&queue, &to_out_sub, true),
            (&queue, &to_queue, false),
            (&queue, &to_queue_sub, false),
            (&queue, &to_queue.join("not/made/yet"), false),
            (&to_out_sub, &out, false),
        ] {
            let relay = folders(queue, Some(out));
            let checked = check_folders(&relay, Environment::BareMetal).await;
            let case = format!("{} and {}", queue.display(), out.display());
            match checked {
                Ok(()) => assert!(is_apart, "{case}"),
                Err(refused) => {
                    assert!(!is_apart, "{case}: {refused}");
                    assert!(refused.contains("and links put them there"), "{refused}");
                }
            }
        }
    }

    #[cfg(not(feature = "transport-signed-files"))]
    #[test]
    fn a_build_without_signed_files_says_so() {
        let refused = load(FILES).unwrap_err();
        assert!(refused.contains("relay.files can't be set"), "{refused}");
        assert!(refused.contains("transport-signed-files"), "{refused}");
    }

    #[cfg(feature = "transport-signed-files")]
    mod files {
        use super::*;
        use crate::relay::{outbound, testing};

        /// [`FILES`] with `from` replaced.
        fn swap(from: &str, to: &str) -> String {
            assert_eq!(FILES.matches(from).count(), 1, "{from}");
            FILES.replace(from, to)
        }

        #[test]
        fn a_site_that_writes_files_loads_with_no_broker() {
            for (case, yaml) in [
                ("the example", FILES.to_owned()),
                (
                    "the smallest limit",
                    swap("  files:", "  max_disk_bytes: 134217728\n  files:"),
                ),
                ("the longest name", swap("north-1", &"n".repeat(64))),
            ] {
                let loaded = load(&yaml);
                assert!(loaded.is_ok(), "{case}: {:?}", loaded.err());
            }
        }

        #[test]
        fn each_refusal_names_the_key_to_change() {
            let out = |path: &str| swap("/var/lib/dfe-receiver/relay-files", path);
            let mut cases = vec![
                (
                    "relay.max_disk_bytes has to be 134217728",
                    swap("  files:", "  max_disk_bytes: 134217727\n  files:"),
                ),
                (
                    "relay.files.signing_key_file",
                    swap(" signing_key_file: /run/secrets/site.key,", ""),
                ),
                (
                    "relay.files.path has to be an absolute path",
                    out("relay-files"),
                ),
                (
                    "relay.files.path can't have ..",
                    out("/var/lib/dfe-receiver/x/../relay/files"),
                ),
                (
                    "relay.path can't have ..",
                    swap("/relay\n", "/x/../relay-files/queue\n"),
                ),
            ];
            for path in [
                "/var/lib/dfe-receiver/relay",
                "/var/lib/dfe-receiver/relay/",
                "/var/lib/dfe-receiver/relay/files",
                "/var/lib/dfe-receiver",
            ] {
                cases.push(("relay.files.path has to be a folder apart", out(path)));
            }
            let too_long = "n".repeat(65);
            for name in ["", "North-1", "a_b", "north.1", &too_long] {
                cases.push(("relay.files.site", swap("north-1", name)));
            }
            let mut wrong = Vec::new();
            for (key, yaml) in cases {
                match load(&yaml) {
                    Err(refused) if refused.contains(key) => {}
                    other => wrong.push((key, yaml, other.err())),
                }
            }
            assert!(wrong.is_empty(), "{wrong:#?}");
        }

        #[tokio::test]
        async fn a_start_that_fails_names_the_key_to_change() {
            for (key, fault) in [
                ("signing_key_file", "no key"),
                ("signing_key_file", "not a key"),
                ("path", "a file for a folder"),
            ] {
                let dir = testing::folder();
                let relay = testing::relay_files(dir.path());
                let files = relay.files.as_ref().unwrap();
                match fault {
                    "no key" => std::fs::remove_file(&files.signing_key_file).unwrap(),
                    "not a key" => std::fs::write(&files.signing_key_file, "x").unwrap(),
                    _ => std::fs::write(&files.path, "x").unwrap(),
                }
                let Err(refused) = outbound::open(&relay).await else {
                    panic!("{fault}: it opened");
                };
                let refused = refused.to_string();
                let named = format!("relay.files.{key} can't be used");
                assert!(refused.contains(&named), "{fault}: {refused}");
            }
        }
    }
}
