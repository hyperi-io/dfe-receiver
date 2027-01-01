// Project:   dfe-receiver
// File:      src/config/wec.rs
// Purpose:   Windows event collection's config, and what makes one a load error
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `wec` section.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};

use scalo::dlq::DlqMode;
use scalo::grippo::Tier;
use scalo::grippo::strmatch::GlobMatcher;
use scalo::tls::ClientAuth;
use scalo::transport::AcknowledgementsConfig;
use serde::{Deserialize, Serialize};

use super::{Config, TlsConfig};
use crate::secrets;
use crate::server::tls::parse_client_auth;
use crate::server::wec::queries;
use crate::server::wec::reply::MAX_ENVELOPE;
use crate::tenancy::is_credential_id;

/// The most one event takes as a record: a whole envelope with every byte
/// escaped, then the fields copied out of it.
pub const LARGEST_EVENT: usize = 2 * MAX_ENVELOPE + 65_536;

/// Windows event collection: Windows hosts push their event logs here over
/// HTTPS, told what to send by Group Policy and this section.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecConfig {
    /// Take events from Windows hosts.
    pub enabled: bool,

    /// Answer a batch once every destination has stored it. It has to be on:
    /// a host forgets what we acknowledge.
    pub acknowledgements: AcknowledgementsConfig,

    /// The listeners. All rows of one sign hosts in the same way.
    pub listeners: Vec<WecListener>,

    /// What each host is asked to send, by a name that ends up in the records.
    /// A new name is a new start: hosts send their whole log for it. Empty is
    /// `windows-urgent`, the `windows-medium-urgent` set within 300 s, and
    /// `windows`, the `windows-medium` set within 900 s.
    pub subscriptions: BTreeMap<String, WecSubscription>,

    /// Where each host's place in its logs is kept.
    pub bookmarks: WecBookmarks,

    /// What every Kerberos row shares.
    pub kerberos: WecKerberos,

    /// Most connections one listener holds open. Unset, one for each 512 KiB
    /// of the memory limit.
    pub max_connections: Option<usize>,

    /// How long a connection may stay open with no request in flight, in
    /// milliseconds.
    pub idle_timeout_ms: u64,

    /// When a host that has stopped calling is reported. The first entry with
    /// a name that matches decides, and a host none names has 4 days.
    pub silent_after: Vec<WecSilentAfter>,
}

/// One port Windows hosts send to.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecListener {
    /// The address to listen on.
    pub bind_address: String,

    /// The certificate hosts are given. It names every name they dial.
    /// `client_auth` and the CAs come from the rows.
    pub tls: TlsConfig,

    /// Who may send, a row for each domain or CA.
    pub identities: Vec<WecIdentity>,
}

/// One row: the hosts of one domain, or the hosts one site's CAs sign for.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecIdentity {
    /// The credential id `ingest_bindings.credentials` binds to one org. A row
    /// it doesn't bind refuses its hosts.
    pub credential: String,

    /// Sign hosts in with Kerberos. Set this or `ca_files`.
    pub kerberos: Option<WecKerberosRow>,

    /// Sign hosts in with a certificate from one of these CAs, in PEM.
    pub ca_files: Vec<String>,

    /// The hosts this row takes, by full name in lower case, where `*` stands
    /// for any characters: `*.corp.acme.example` is every one in that domain.
    pub names: Vec<String>,

    /// The hosts it refuses all the same, by name or by the SHA-256 of a
    /// certificate in hex.
    pub denied: Vec<String>,
}

/// The service account of one Active Directory domain.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecKerberosRow {
    /// The domain's DNS name, such as `CORP.ACME.EXAMPLE`.
    pub realm: String,

    /// The service account's name, as Active Directory spells it.
    pub account: String,

    /// A secret reference, such as `vault:secret/wec:passwords`. The secret
    /// holds one password a line, the current one first and the one it
    /// replaced after it.
    pub passwords_secret: String,

    /// The account's salt, only where the setup script printed one.
    pub salt: Option<String>,
}

/// One set of events, asked of every host or of some.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecSubscription {
    /// A built-in query set: `windows-medium-urgent` or `windows-medium`. Set
    /// this or `query_file`.
    pub query_set: Option<String>,

    /// A file holding a `QueryList` of your own.
    pub query_file: Option<String>,

    /// The longest a host keeps an event before it sends it, in seconds.
    pub max_latency_secs: u64,

    /// The hosts it goes to, written as in a row. Empty is every host.
    pub names: Vec<String>,
}

/// Where bookmarks are kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum WecStore {
    /// A compacted topic, which any number of receivers share.
    Kafka,
    /// Files, for one receiver. A token from a host whose clock is ahead can be used
    /// once more after a restart.
    File,
}

/// The bookmark store.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecBookmarks {
    /// `kafka` or `file`. Unset is `kafka` when `kafka.brokers` is set.
    pub store: Option<WecStore>,

    /// This deployment's name, which keeps two on one cluster apart.
    pub deployment: String,

    /// Most machine IDs one host name may have.
    pub max_machines: usize,

    /// Days after its last call that a host is forgotten. One that comes back
    /// sends its whole log.
    pub expire_after_days: u32,

    /// The Kafka store.
    pub kafka: WecBookmarkTopic,

    /// The file store.
    pub file: WecBookmarkFiles,
}

/// The Kafka store's topic.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecBookmarkTopic {
    /// Its name, which ends in `_bookmarks`.
    pub topic: String,
}

/// The file store's directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecBookmarkFiles {
    /// An absolute path on a disk that outlives the receiver. With `relay` it
    /// has to be under `relay.path`, and the default is `windows` there.
    pub path: PathBuf,
}

/// What every Kerberos row shares.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecKerberos {
    /// How far a host's clock may be from ours, in seconds, 1 to 900.
    pub max_clock_skew_secs: u32,
}

/// How long some hosts may stay quiet.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct WecSilentAfter {
    /// The hosts, written as in a row.
    pub names: Vec<String>,

    /// How long after its last call a host is reported, in seconds, under 14 days.
    pub secs: u64,
}

/// A long weekend.
const SILENT_AFTER_SECS: u64 = 4 * 86_400;
/// How long a quiet host is counted for.
pub(crate) const SILENT_UNTIL_SECS: u64 = 14 * 86_400;

/// The end of a bookmark topic's name, which dfe-archiver leaves out by.
const BOOKMARK_TOPIC: &str = "_bookmarks";
/// The longest name Kafka gives a topic.
const LONGEST_TOPIC: usize = 249;

impl Default for WecConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            acknowledgements: AcknowledgementsConfig::default(),
            listeners: Vec::new(),
            subscriptions: BTreeMap::new(),
            bookmarks: WecBookmarks::default(),
            kerberos: WecKerberos::default(),
            max_connections: None,
            idle_timeout_ms: 10_000,
            silent_after: Vec::new(),
        }
    }
}

impl Default for WecListener {
    fn default() -> Self {
        Self {
            bind_address: "0.0.0.0:5986".to_owned(),
            tls: TlsConfig::default(),
            identities: Vec::new(),
        }
    }
}

impl Default for WecSubscription {
    fn default() -> Self {
        Self {
            query_set: None,
            query_file: None,
            max_latency_secs: 900,
            names: Vec::new(),
        }
    }
}

impl Default for WecBookmarks {
    fn default() -> Self {
        Self {
            store: None,
            deployment: String::new(),
            max_machines: 4,
            expire_after_days: 90,
            kafka: WecBookmarkTopic::default(),
            file: WecBookmarkFiles::default(),
        }
    }
}

impl Default for WecBookmarkTopic {
    fn default() -> Self {
        Self {
            topic: "dfe_receiver_wec_bookmarks".to_owned(),
        }
    }
}

impl Default for WecBookmarkFiles {
    fn default() -> Self {
        Self {
            path: "/var/lib/dfe-receiver/wec".into(),
        }
    }
}

impl Default for WecKerberos {
    fn default() -> Self {
        Self {
            max_clock_skew_secs: 300,
        }
    }
}

/// Host names, each a whole name or one with a single `*`.
#[derive(Debug, Default)]
pub struct Names(Vec<GlobMatcher>);

impl Names {
    /// Compile `names`.
    ///
    /// # Errors
    ///
    /// A message naming the first that isn't lower case, or takes more than
    /// comparing bytes to match.
    pub fn parse(names: &[String]) -> Result<Self, String> {
        let globs = names.iter().map(|name| {
            let glob = GlobMatcher::new(name)
                .ok()
                .filter(|glob| matches!(glob.tier(), Tier::Fixed | Tier::Byte | Tier::Literal))
                .filter(|_| !name.contains(char::is_uppercase))
                .filter(|_| !name.contains(char::is_whitespace));
            glob.ok_or_else(|| {
                format!("'{name}' is not a host name in lower case with one `*` at most")
            })
        });
        globs.collect::<Result<_, _>>().map(Self)
    }

    /// Whether any of them is `name`'s.
    #[must_use]
    pub fn take(&self, name: &str) -> bool {
        self.0.iter().any(|glob| glob.is_match(name.as_bytes()))
    }
}

/// Whether `text` is a certificate's SHA-256 in hex.
#[must_use]
pub fn is_fingerprint(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| b.is_ascii_hexdigit())
}

impl WecConfig {
    /// The subscriptions an operator set, else the ones hosts get by default.
    /// The default isn't in [`Default`], where a layer of the config that set
    /// one of its own would be merged with it.
    #[must_use]
    pub fn resolved_subscriptions(&self) -> BTreeMap<String, WecSubscription> {
        if !self.subscriptions.is_empty() {
            return self.subscriptions.clone();
        }
        let sets = [
            ("windows-urgent", "windows-medium-urgent", 300),
            ("windows", "windows-medium", 900),
        ];
        sets.map(|(name, set, max_latency_secs)| {
            let subscription = WecSubscription {
                query_set: Some(set.to_owned()),
                max_latency_secs,
                ..WecSubscription::default()
            };
            (name.to_owned(), subscription)
        })
        .into()
    }

    /// How long `host` may stay quiet, in seconds.
    #[must_use]
    pub fn silent_after_secs(&self, host: &str) -> u64 {
        let matching = |entry: &&WecSilentAfter| {
            Names::parse(&entry.names).is_ok_and(|names| names.take(host))
        };
        self.silent_after
            .iter()
            .find(matching)
            .map_or(SILENT_AFTER_SECS, |entry| entry.secs)
    }

    /// The bookmark store, given whether there is a Kafka.
    ///
    /// # Errors
    ///
    /// A message for `kafka` with no brokers.
    pub fn store(&self, brokers: bool) -> Result<WecStore, String> {
        match (self.bookmarks.store, brokers) {
            (Some(WecStore::Kafka), false) => {
                Err("bookmarks.store is kafka and kafka.brokers is empty".to_owned())
            }
            (Some(store), _) => Ok(store),
            (None, true) => Ok(WecStore::Kafka),
            (None, false) => Ok(WecStore::File),
        }
    }

    /// Refuse a section that would lose events, or let in or turn away the
    /// wrong hosts.
    pub(super) fn validate(&self, config: &Config) -> Result<(), String> {
        // Off or on, because one that's turned off goes on by most of it.
        self.validate_limits()?;
        if !self.enabled {
            return Ok(());
        }
        if self.listeners.is_empty() {
            return Err("listeners is empty".to_owned());
        }
        let mut seen = Seen::default();
        for (at, listener) in self.listeners.iter().enumerate() {
            listener
                .validate(config, &mut seen)
                .map_err(|e| format!("listeners[{at}].{e}"))?;
        }
        self.validate_store(config)?;
        self.validate_delivery(config)
    }

    /// Refuse what's wrong whatever else the config says.
    fn validate_limits(&self) -> Result<(), String> {
        if self.idle_timeout_ms == 0 || self.max_connections == Some(0) {
            return Err("idle_timeout_ms and max_connections can't be 0".to_owned());
        }
        if !(1..=900).contains(&self.kerberos.max_clock_skew_secs) {
            return Err("kerberos.max_clock_skew_secs is not 1 to 900".to_owned());
        }
        if self.bookmarks.max_machines == 0 || self.bookmarks.expire_after_days == 0 {
            return Err("bookmarks.max_machines and expire_after_days can't be 0".to_owned());
        }
        for (name, subscription) in &self.resolved_subscriptions() {
            subscription
                .validate(name)
                .map_err(|e| format!("subscriptions.{name}: {e}"))?;
        }
        for (at, entry) in self.silent_after.iter().enumerate() {
            Names::parse(&entry.names).map_err(|e| format!("silent_after[{at}].names: {e}"))?;
            if entry.names.is_empty() || !(1..SILENT_UNTIL_SECS).contains(&entry.secs) {
                return Err(format!(
                    "silent_after[{at}] needs names, and secs over 0 and under 14 days"
                ));
            }
        }
        Ok(())
    }

    fn validate_store(&self, config: &Config) -> Result<(), String> {
        let store = self.store(!config.kafka.brokers.is_empty())?;
        let WecBookmarks {
            kafka: WecBookmarkTopic { topic },
            file,
            ..
        } = &self.bookmarks;
        match store {
            WecStore::File if !file.path.is_absolute() => {
                Err("bookmarks.file.path is not an absolute path".to_owned())
            }
            WecStore::File
                if config
                    .relay_path()
                    .is_some_and(|relay| !is_below(&file.path, relay)) =>
            {
                Err("bookmarks.file.path has to be under relay.path".to_owned())
            }
            WecStore::Kafka
                if !topic.ends_with(BOOKMARK_TOPIC)
                    || topic.starts_with('_')
                    || topic.len() > LONGEST_TOPIC
                    || !topic
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)) =>
            {
                Err(format!(
                    "bookmarks.kafka.topic '{topic}' has to end in {BOOKMARK_TOPIC}, not start \
                     with _, and be {LONGEST_TOPIC} letters, digits, _ and - at most"
                ))
            }
            WecStore::Kafka
                if config
                    .writes_records_to(topic)
                    .map_err(|e| e.to_string())?
                    .is_some() =>
            {
                Err(format!(
                    "bookmarks.kafka.topic '{topic}' also takes records"
                ))
            }
            _ => Ok(()),
        }
    }

    /// What we acknowledge has to be stored, wherever it goes.
    fn validate_delivery(&self, config: &Config) -> Result<(), String> {
        if !self.acknowledgements.enabled {
            return Err(
                "acknowledgements.enabled is off, and a host forgets what we acknowledge"
                    .to_owned(),
            );
        }
        // A site's events and its dead letters both go to its own queue.
        if config.relay_path().is_some() {
            return Ok(());
        }
        let destinations = config.resolved_destinations();
        let unconfirmed = destinations.referenced_names().find(|name| {
            destinations
                .named
                .get(*name)
                .and_then(|spec| spec.grpc.as_ref())
                .is_some_and(|grpc| !grpc.confirms_delivery)
        });
        if let Some(name) = unconfirmed {
            return Err(format!(
                "destinations.{name} has confirms_delivery off, so it can lose an event the host \
                 has forgotten. For dfe-archiver, turn its spool on"
            ));
        }
        let dlq = &config.routing.dlq;
        let scalo = dlq.to_scalo_config(self);
        let file = dlq.file_enabled && scalo.mode != DlqMode::KafkaOnly;
        let kafka = dlq.kafka_enabled
            && scalo.mode != DlqMode::FileOnly
            && !config.kafka.brokers.is_empty();
        if !dlq.enabled || !(file || kafka) {
            return Err(
                "routing.dlq is off, so an event a destination refuses would hold its host up \
                 until the host's log overwrites it"
                    .to_owned(),
            );
        }
        if file && !scalo.file.write.durable {
            return Err(
                "routing.dlq.file_durable is off, so a power cut loses dead letters the host has \
                 forgotten. Take the key out, or set routing.dlq.mode: kafka_only"
                    .to_owned(),
            );
        }
        if file
            && scalo
                .max_payload_bytes
                .is_some_and(|most| most < LARGEST_EVENT)
        {
            return Err(format!(
                "routing.dlq.file_max_bytes is too small to keep an event of {LARGEST_EVENT} bytes"
            ));
        }
        Ok(())
    }
}

/// What may be in the section once.
#[derive(Default)]
struct Seen<'a> {
    credentials: HashSet<&'a str>,
    accounts: HashSet<String>,
    ports: HashSet<u16>,
}

impl WecListener {
    fn validate<'a>(&'a self, config: &Config, seen: &mut Seen<'a>) -> Result<(), String> {
        let address: SocketAddr = self
            .bind_address
            .parse()
            .map_err(|_| "bind_address is not an address and a port".to_owned())?;
        if address.port() != 0 && !seen.ports.insert(address.port()) {
            return Err(format!("port {} is another listener's", address.port()));
        }
        let tls = &self.tls;
        if !tls.enabled {
            return Err("tls.enabled is off, and Windows sends events over HTTPS here".to_owned());
        }
        if parse_client_auth(&tls.client_auth) != Some(ClientAuth::None)
            || !tls.ca_files.is_empty()
            || tls.ca_secret.is_some()
        {
            return Err(
                "tls.client_auth, ca_files and ca_secret come from the identities, so leave them \
                 out"
                .to_owned(),
            );
        }
        let Some(first) = self.identities.first() else {
            return Err("identities is empty, so no host could sign in".to_owned());
        };
        for (at, row) in self.identities.iter().enumerate() {
            if row.kerberos.is_some() != first.kerberos.is_some() {
                return Err(
                    "identities has rows of both kinds. A host picks the wrong way to sign in \
                     when it's offered two, so give each kind a listener of its own"
                        .to_owned(),
                );
            }
            row.validate(config, seen)
                .map_err(|e| format!("identities[{at}]: {e}"))?;
        }
        Ok(())
    }
}

impl WecIdentity {
    fn validate<'a>(&'a self, config: &Config, seen: &mut Seen<'a>) -> Result<(), String> {
        let credential = &self.credential;
        if !is_credential_id(credential) {
            return Err(format!("credential '{credential}' is not a credential id"));
        }
        if !seen.credentials.insert(credential) {
            return Err(format!("credential '{credential}' is on another row"));
        }
        let bound = config.ingest_bindings.credentials.get(credential);
        if bound.is_some_and(|binding| binding.relay.is_some()) {
            return Err(format!(
                "ingest_bindings.credentials.{credential} has relay, and a row's hosts aren't a \
                 relay"
            ));
        }
        if bound.is_some_and(|binding| binding.orgs.len() > 1) {
            return Err(format!(
                "ingest_bindings.credentials.{credential} has more than one org, and a row's \
                 hosts go to one"
            ));
        }
        Names::parse(&self.names).map_err(|e| format!("names: {e}"))?;
        let denied: Vec<String> = self
            .denied
            .iter()
            .filter(|entry| !is_fingerprint(entry))
            .cloned()
            .collect();
        Names::parse(&denied).map_err(|e| format!("denied: {e}"))?;
        match (&self.kerberos, self.ca_files.is_empty()) {
            (Some(_), false) => Err("kerberos and ca_files are both set".to_owned()),
            (None, true) => Err("set kerberos or ca_files".to_owned()),
            (None, false) if self.names.is_empty() => {
                Err("names is empty, so the row would take no host".to_owned())
            }
            (None, false) => Ok(()),
            (Some(row), true) => {
                if row.realm.is_empty() || row.account.is_empty() {
                    return Err("kerberos.realm and kerberos.account are required".to_owned());
                }
                if self.names.is_empty() {
                    return Err(format!(
                        "names is empty. For every computer in the domain write '*.{}'",
                        row.realm.to_lowercase()
                    ));
                }
                if row.salt.as_deref() == Some("") {
                    return Err("kerberos.salt is empty".to_owned());
                }
                secrets::check_reference(&row.passwords_secret)
                    .map_err(|e| format!("kerberos.passwords_secret: {e}"))?;
                let account = format!("{}@{}", row.account, row.realm).to_lowercase();
                if seen.accounts.contains(&account) {
                    return Err(format!(
                        "account {account} is on another row, and its key would pick either"
                    ));
                }
                seen.accounts.insert(account);
                Ok(())
            }
        }
    }
}

impl WecSubscription {
    fn validate(&self, name: &str) -> Result<(), String> {
        if !is_credential_id(name) {
            return Err(
                "a name is letters, digits, '.', '_' or '-', and starts with a letter or digit"
                    .to_owned(),
            );
        }
        match (&self.query_set, &self.query_file) {
            (Some(set), None) if queries::set(set).is_none() => Err(format!(
                "query_set '{set}' is not one of {}",
                queries::names().join(", ")
            )),
            (Some(_), None) | (None, Some(_)) => Ok(()),
            _ => Err("set one of query_set and query_file".to_owned()),
        }?;
        if !(1..=86_400).contains(&self.max_latency_secs) {
            return Err("max_latency_secs is not 1 to 86,400".to_owned());
        }
        Names::parse(&self.names)
            .map(drop)
            .map_err(|e| format!("names: {e}"))
    }
}

/// Whether `path` is `folder` or under it, with no `..` to lead out again.
fn is_below(path: &Path, folder: &Path) -> bool {
    path.strip_prefix(folder)
        .is_ok_and(|rest| rest.components().all(|part| part != Component::ParentDir))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// The design's Kerberos example.
    const KERBEROS: &str = r#"
wec:
  enabled: true
  listeners:
    - bind_address: "0.0.0.0:5986"
      tls:
        enabled: true
        cert_file: /etc/dfe-receiver/wec/tls.crt
        key_file: /etc/dfe-receiver/wec/tls.key
        exception: { name: older-windows, reason: "Windows 10 and Server 2019 or older have no TLS 1.3", versions: tls12 }
      identities:
        - credential: acme-windows
          kerberos: { realm: CORP.ACME.EXAMPLE, account: svc-dfe-wec, passwords_secret: "vault:secret/wec:passwords" }
          names: ["*.corp.acme.example"]
  bookmarks: { store: kafka, deployment: acme-prod, kafka: { topic: dfe_receiver_wec_bookmarks } }
  subscriptions:
    windows-urgent: { query_set: windows-medium-urgent, max_latency_secs: 300 }
    windows: { query_set: windows-medium, max_latency_secs: 900 }
ingest_bindings:
  credentials:
    acme-windows: { orgs: [acme], default_org: acme }
kafka: { brokers: ["kafka-1:9092"] }
routing:
  dlq: { enabled: true, mode: kafka_only, topic: dfe_receiver_dlq }
"#;

    const KERBEROS_ROW: &str = r#"kerberos: { realm: CORP.ACME.EXAMPLE, account: svc-dfe-wec, passwords_secret: "vault:secret/wec:passwords" }"#;
    const NAMES: &str = r#"names: ["*.corp.acme.example"]"#;
    const CA: &str = "ca_files: [/etc/dfe-receiver/wec/acme-issuing-ca.pem]";

    fn load(yaml: &str) -> Result<Config, String> {
        scalo::yaml::from_str(yaml, "wec test", scalo::yaml::Profile::Config)
            .map_err(|e| e.to_string())
    }

    fn verdict(yaml: &str) -> Result<(), String> {
        load(yaml)?.validate().map_err(|e| e.to_string())
    }

    /// The example with a second row on its listener.
    fn second_row(credential: &str, sign_in: &str) -> String {
        let row =
            format!("        - credential: {credential}\n          {sign_in}\n          {NAMES}\n");
        KERBEROS.replace("  bookmarks:", &format!("{row}  bookmarks:"))
    }

    #[test]
    #[expect(clippy::too_many_lines, reason = "one table")]
    fn both_ways_to_sign_in_load_and_each_mistake_is_named() {
        let swap = |from: &str, to: &str| {
            assert!(KERBEROS.contains(from), "{from}");
            KERBEROS.replace(from, to)
        };
        let other_domain = KERBEROS_ROW.replace("ACME", "BETA");
        let file_store = |more: &str| {
            swap("store: kafka", "store: file").replace(
                "kafka: { topic: dfe_receiver_wec_bookmarks }",
                &format!("file: {{ path: {more} }}"),
            )
        };
        // (case, config, part of the error, empty when it loads)
        let cases = [
            ("the example", KERBEROS.to_owned(), ""),
            ("certificates", swap(KERBEROS_ROW, CA), ""),
            (
                "off, however wrong",
                swap(
                    "enabled: true\n  listeners:",
                    "enabled: false\n  listeners:",
                )
                .replace(NAMES, "names: []"),
                "",
            ),
            (
                "a row no org is bound to",
                swap("acme-windows: { orgs", "other: { orgs"),
                "",
            ),
            (
                "two rows of two domains",
                second_row("beta-windows", &other_domain),
                "",
            ),
            (
                "the channel binding can't be turned off",
                swap(
                    "  bookmarks:",
                    "  kerberos: { require_channel_binding: false }\n  bookmarks:",
                ),
                "require_channel_binding",
            ),
            (
                "both ways on a row",
                swap(NAMES, &format!("{NAMES}\n          {CA}")),
                "both set",
            ),
            (
                "no way on a row",
                swap(KERBEROS_ROW, "ca_files: []"),
                "set kerberos or ca_files",
            ),
            (
                "both ways on a listener",
                second_row("beta-windows", CA),
                "a listener of its own",
            ),
            (
                "no rows",
                swap(
                    &format!(
                        "identities:\n        - credential: acme-windows\n          {KERBEROS_ROW}\n          {NAMES}\n"
                    ),
                    "identities: []\n",
                ),
                "identities is empty",
            ),
            (
                "one credential twice",
                second_row("acme-windows", &other_domain),
                "on another row",
            ),
            (
                "one account twice",
                second_row("beta-windows", &KERBEROS_ROW.replace("svc", "SVC")),
                "its key would pick either",
            ),
            (
                "a credential with two orgs",
                swap("orgs: [acme]", "orgs: [acme, beta]"),
                "more than one org",
            ),
            (
                "a relay's credential",
                swap(
                    "acme-windows: { orgs: [acme], default_org: acme }",
                    "acme-windows: { relay: { writes: [{ org: acme, sources: [windows] }] } }",
                )
                .replace("mode: kafka_only", "mode: cascade")
                    + "server:\n  auth: { mode: bearer, bearer: { tokens: [\"acme-windows:t\"] } }\n  \
                       acknowledgements: { enabled: true }\nloader: { transport: kafka }\n",
                "aren't a relay",
            ),
            ("no names", swap(NAMES, ""), "write '*.corp.acme.example'"),
            (
                "no names on a certificate row",
                swap(KERBEROS_ROW, CA).replace(NAMES, ""),
                "take no host",
            ),
            (
                "a name in capitals",
                swap(NAMES, r#"names: ["*.CORP.acme.example"]"#),
                "lower case",
            ),
            (
                "a name that takes a regex",
                swap(NAMES, r#"names: ["srv?.corp.acme.example"]"#),
                "one `*` at most",
            ),
            (
                "a denied name that takes one",
                swap(NAMES, &format!("{NAMES}\n          denied: [\"a*b*c\"]")),
                "denied",
            ),
            (
                "a password in place of a reference",
                swap("vault:secret/wec:passwords", "hunter2"),
                "passwords_secret",
            ),
            (
                "no realm",
                swap("realm: CORP.ACME.EXAMPLE, ", ""),
                "kerberos.realm",
            ),
            (
                "no TLS",
                swap(
                    "enabled: true\n        cert_file",
                    "enabled: false\n        cert_file",
                ),
                "tls.enabled",
            ),
            (
                "client certificates asked for by hand",
                swap("cert_file:", "client_auth: required\n        cert_file:"),
                "come from the identities",
            ),
            (
                "an exception that isn't one",
                swap("versions: tls12", "versions: tls11"),
                "tls.exception",
            ),
            (
                "an unknown query set",
                swap("query_set: windows-medium-urgent", "query_set: windows-dc"),
                "windows-medium-urgent, windows-medium",
            ),
            (
                "a query set and a file",
                swap(
                    "query_set: windows-medium-urgent",
                    "query_file: /a, query_set: windows-medium",
                ),
                "one of query_set and query_file",
            ),
            (
                "no latency",
                swap("max_latency_secs: 300", "max_latency_secs: 0"),
                "max_latency_secs",
            ),
            (
                "no clock skew",
                swap(
                    "  bookmarks:",
                    "  kerberos: { max_clock_skew_secs: 0 }\n  bookmarks:",
                ),
                "1 to 900",
            ),
            (
                "too much of it",
                swap(
                    "  bookmarks:",
                    "  kerberos: { max_clock_skew_secs: 901 }\n  bookmarks:",
                ),
                "1 to 900",
            ),
            (
                "silent hosts with no time",
                swap(
                    "  bookmarks:",
                    "  silent_after: [{ names: [\"dc*\"] }]\n  bookmarks:",
                ),
                "secs over 0",
            ),
            (
                "acknowledgements off",
                swap(
                    "  bookmarks:",
                    "  acknowledgements: { enabled: false }\n  bookmarks:",
                ),
                "acknowledgements.enabled",
            ),
            ("the file store", file_store("/var/lib/wec"), ""),
            ("a relative path", file_store("wec"), "absolute path"),
            (
                "an unknown store",
                swap("store: kafka", "store: redis"),
                "expected one of kafka, file",
            ),
            (
                "Kafka with no brokers",
                swap("brokers: [\"kafka-1:9092\"]", "brokers: []")
                    .replace("mode: kafka_only", "mode: file_only")
                    + "transport: grpc\nloader: { transport: grpc }\ndestinations: { default: loader }\n",
                "kafka.brokers is empty",
            ),
            (
                "a topic no bookmarks go in",
                swap("dfe_receiver_wec_bookmarks", "wec"),
                "_bookmarks",
            ),
            (
                "a topic with a dot",
                swap("dfe_receiver_wec_bookmarks", "dfe.wec_bookmarks"),
                "letters, digits, _ and -",
            ),
            (
                "a topic with a space",
                swap("dfe_receiver_wec_bookmarks", "acme wec_bookmarks"),
                "letters, digits, _ and -",
            ),
            (
                "a topic with a letter Kafka doesn't take",
                swap("dfe_receiver_wec_bookmarks", "\u{e9}_wec_bookmarks"),
                "letters, digits, _ and -",
            ),
            (
                "a topic longer than Kafka takes",
                swap(
                    "dfe_receiver_wec_bookmarks",
                    &format!("{}_bookmarks", "a".repeat(240)),
                ),
                "249 letters",
            ),
            (
                "the longest one it takes",
                swap(
                    "dfe_receiver_wec_bookmarks",
                    &format!("{}_bookmarks", "a".repeat(239)),
                ),
                "",
            ),
            (
                "an address with no port",
                swap("0.0.0.0:5986", "0.0.0.0"),
                "listeners[0].bind_address is not an address and a port",
            ),
            (
                "two listeners on one port",
                swap(
                    "  bookmarks:",
                    "    - { bind_address: \"127.0.0.1:5986\" }\n  bookmarks:",
                ),
                "listeners[1].port 5986 is another listener's",
            ),
            (
                "Kafka's own kind of name",
                swap("dfe_receiver_wec_bookmarks", "_wec_bookmarks"),
                "not start with _",
            ),
            (
                "the dead-letter topic",
                swap(
                    "topic: dfe_receiver_dlq",
                    "topic: dfe_receiver_wec_bookmarks",
                ),
                "also takes records",
            ),
            (
                "the topic of a source",
                swap(
                    "topic: dfe_receiver_wec_bookmarks",
                    "topic: acme_wec_bookmarks",
                )
                .replace("routing:\n", "routing:\n  topic_suffix: _bookmarks\n"),
                "also takes records",
            ),
            (
                "the topic a source is given",
                KERBEROS.replace(
                    "routing:\n",
                    "routing:\n  topic_suffix: \"\"\n  source_to_topic: { x: dfe_receiver_wec_bookmarks }\n",
                ),
                "also takes records",
            ),
            (
                "a destination's dead-letter topic",
                swap(
                    "topic: dfe_receiver_dlq",
                    "topic: \"\", topic_suffix: _bookmarks",
                ),
                "also takes records",
            ),
            (
                "a zero limit",
                swap("deployment:", "max_machines: 0, deployment:"),
                "can't be 0",
            ),
            (
                "no dead-letter queue",
                swap("dlq: { enabled: true", "dlq: { enabled: false"),
                "routing.dlq is off",
            ),
            (
                "a file one a power cut empties",
                swap("mode: kafka_only", "mode: cascade, file_durable: false"),
                "file_durable",
            ),
            (
                "a file one that says it lasts",
                swap("mode: kafka_only", "mode: cascade, file_durable: true"),
                "",
            ),
            (
                "a file one beside Kafka that doesn't say",
                swap("mode: kafka_only", "mode: cascade"),
                "",
            ),
            (
                "a file one alone that doesn't say",
                swap("mode: kafka_only", "mode: file_only"),
                "",
            ),
            (
                "a file one too small for an event",
                swap("mode: kafka_only", "mode: cascade, file_max_bytes: 1048576"),
                "too small to keep an event",
            ),
            (
                "a destination that answers on receipt",
                KERBEROS.to_owned()
                    + "destinations:\n  default: archiver\n  archiver: { grpc: { endpoint: \"http://a:6000\", confirms_delivery: false } }\n",
                "destinations.archiver has confirms_delivery off",
            ),
        ];
        for (case, yaml, want) in cases {
            let nowhere = ["APP_ENV", "ENVIRONMENT", "ENV"].map(|name| (name, None::<&str>));
            match temp_env::with_vars(nowhere, || verdict(&yaml)) {
                Ok(()) => assert_eq!(want, "", "{case} loaded"),
                Err(e) => {
                    assert!(!want.is_empty() && e.contains(want), "{case}: {e}");
                    assert!(!e.contains("hunter2"), "{case}: {e}");
                }
            }
        }
    }

    /// Loaded from a file and the environment, as at start.
    #[test]
    fn an_operators_subscriptions_replace_the_default_ones() {
        const MINE: &str = "DFE_RECEIVER_WEC__SUBSCRIPTIONS__MINE__QUERY_SET";
        let by_default = [
            ("windows", "windows-medium", 900),
            ("windows-urgent", "windows-medium-urgent", 300),
        ];
        type Want<'a> = &'a [(&'a str, &'a str, u64)];
        // (case, the section, a set in the environment, the subscriptions)
        let cases: [(&str, &str, Option<&str>, Want<'_>); 4] = [
            ("unset", "{ enabled: true }", None, &by_default),
            ("empty", "{ subscriptions: {} }", None, &by_default),
            (
                "one of their own",
                "{ subscriptions: { windows: { query_set: windows-medium-urgent } } }",
                None,
                &[("windows", "windows-medium-urgent", 900)],
            ),
            (
                "one in the environment",
                "{ enabled: true }",
                Some("windows-medium"),
                &[("mine", "windows-medium", 900)],
            ),
        ];
        let dir = tempfile::tempdir().unwrap();
        for (case, section, mine, want) in cases {
            let path = dir.path().join("config.yaml");
            std::fs::write(&path, format!("wec: {section}\n")).unwrap();
            let config = temp_env::with_var(MINE, mine, || {
                Config::load_from_file(path.to_str().unwrap()).unwrap()
            });
            let subscriptions = config.wec.resolved_subscriptions();
            let got: Vec<_> = subscriptions
                .iter()
                .map(|(name, own)| {
                    let set = own.query_set.as_deref().unwrap();
                    (name.as_str(), set, own.max_latency_secs)
                })
                .collect();
            assert_eq!(got, want, "{case}");
        }
    }

    #[test]
    fn the_store_follows_kafka_unless_it_is_named() {
        // (store, brokers, what it is)
        let cases = [
            (None, true, Some(WecStore::Kafka)),
            (None, false, Some(WecStore::File)),
            (Some(WecStore::Kafka), true, Some(WecStore::Kafka)),
            (Some(WecStore::Kafka), false, None),
            (Some(WecStore::File), true, Some(WecStore::File)),
            (Some(WecStore::File), false, Some(WecStore::File)),
        ];
        for (store, brokers, want) in cases {
            let mut wec = WecConfig::default();
            wec.bookmarks.store = store;
            assert_eq!(wec.store(brokers).ok(), want, "{store:?} {brokers}");
        }
    }

    #[test]
    fn the_first_entry_that_names_a_host_says_when_it_is_silent() {
        let entry = |name: &str, secs| WecSilentAfter {
            names: vec![name.to_owned()],
            secs,
        };
        let wec = WecConfig {
            silent_after: vec![entry("dc*", 2700), entry("*.corp.acme.example", 86_400)],
            ..WecConfig::default()
        };
        for (host, want) in [
            ("dc1.corp.acme.example", 2700),
            ("srv1.corp.acme.example", 86_400),
            ("srv1.other.example", SILENT_AFTER_SECS),
        ] {
            assert_eq!(wec.silent_after_secs(host), want, "{host}");
        }
    }
}
