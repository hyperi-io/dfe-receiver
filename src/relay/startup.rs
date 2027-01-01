// Project:   dfe-receiver
// File:      src/relay/startup.rs
// Purpose:   What a config with a relay credential needs
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The checks a config with a relay credential has to pass. A relay deletes a
//! block once it's confirmed, so each record has to be safe by then. A receiver
//! that is a site too has them safe in its queue, so only its listeners count.

use std::fs::File;
use std::io;
use std::path::Path;

use scalo::SensitiveString;
use scalo::dlq::DlqMode;
use scalo::io::FileMode;
use scalo::transport::AcknowledgementsConfig;

use crate::config::{
    AuthConfig, AuthMode, Config, DlqConfig, IngestBindingsConfig, KafkaConfig, LOADER_DESTINATION,
    OrgBinding, RelayConfig, WecConfig,
};
use crate::pipeline::unconfirmed_destination;
use crate::relay::config::RelayBinding;
use crate::relay::metrics::direct_sites;
use crate::relay::site::MAX_RECORD;
use crate::server::auth::parse_token_entries;
use crate::server::tls::Handshake;

/// The producer settings that say how many replicas have to hold a record.
const ACKS: [&str; 4] = [
    "acks",
    "request.required.acks",
    "topic.acks",
    "topic.request.required.acks",
];

/// The producer setting that leaves a delivered record with no report.
const ERRORS_ONLY: &str = "delivery.report.only.error";

/// Refuse a relay credential that is written wrong, or one in a config where no
/// token names its site or a confirmed record could be lost.
///
/// # Errors
///
/// A message naming the first key to change.
pub(crate) fn validate(config: &Config) -> Result<(), String> {
    let bindings = &config.ingest_bindings;
    for (listener, binding) in &bindings.listeners {
        if binding.relay.is_some() {
            return Err(format!(
                "ingest_bindings.listeners.{}.relay: a relay is a credential, so it goes under \
                 ingest_bindings.credentials",
                listener.label()
            ));
        }
    }
    for (site, binding) in &bindings.credentials {
        if let Some(relay) = &binding.relay {
            check_site(bindings, site, binding, relay)
                .map_err(|e| format!("ingest_bindings.credentials.{site}.{e}"))?;
        }
    }
    if !has_relay(config) {
        return Ok(());
    }
    if let Some(key) = config.relay.as_ref().and_then(names_one_site) {
        return Err(format!(
            "{key} can't be set beside a relay credential, as it names no site but its own"
        ));
    }
    let delivery = Delivery::of(config);
    let listeners = delivery.check_listeners(config);
    if !delivers(config) {
        return listeners.map_err(|e| needed(&e));
    }
    listeners
        .and_then(|()| check_destinations(config))
        .and_then(|()| delivery.check())
        .map_err(|e| needed(&e))
}

/// The key of `relay`'s way out, where that can't carry another site's name.
fn names_one_site(relay: &RelayConfig) -> Option<&'static str> {
    #[cfg(feature = "otlp")]
    if relay.http.is_some() {
        return Some("relay.http");
    }
    relay.files.is_some().then_some("relay.files")
}

fn needed(refusal: &str) -> String {
    format!("{refusal} (needed by a relay credential)")
}

fn has_relay(config: &Config) -> bool {
    let mut bindings = config.ingest_bindings.credentials.values();
    bindings.any(|binding| binding.relay.is_some())
}

/// Whether a site's records are delivered or dead-lettered by this receiver.
/// One with a `relay` section passes them on.
fn delivers(config: &Config) -> bool {
    has_relay(config) && config.relay_path().is_none()
}

fn check_site(
    bindings: &IngestBindingsConfig,
    site: &str,
    binding: &OrgBinding,
    relay: &RelayBinding,
) -> Result<(), String> {
    if !binding.orgs.is_empty() {
        return Err("orgs: a credential has orgs or relay, never both".into());
    }
    if binding.default_org.is_some() {
        return Err("default_org: a relay's record is never moved to a default org".into());
    }
    if relay.writes.is_empty() && relay.forwards.is_empty() {
        return Err("relay.writes is empty; it names the orgs and sources the site writes".into());
    }
    for writes in &relay.writes {
        if writes.org.is_empty() {
            return Err("relay.writes holds an empty org".into());
        }
        if writes.sources.is_empty() || writes.sources.iter().any(String::is_empty) {
            return Err(format!(
                "relay.writes: org '{}' has no sources, or an empty one",
                writes.org
            ));
        }
    }
    for other in &relay.forwards {
        if other == site {
            return Err("relay.forwards names its own site".into());
        }
        let known = bindings.credentials.get(other);
        if known.is_none_or(|binding| binding.relay.is_none()) {
            return Err(format!(
                "relay.forwards: '{other}' is not a relay credential here"
            ));
        }
    }
    Ok(())
}

/// Refuse the `auth` of listener `scope` where it can't read the token of
/// `site`, as a block's site is its token's id.
fn reads_token(scope: &str, auth: &AuthConfig, site: &str) -> Result<(), String> {
    let mode = auth.mode;
    if !matches!(mode, AuthMode::Bearer | AuthMode::Both) {
        return Err(format!(
            "{scope}.auth.mode has to read a bearer token, which '{mode}' doesn't"
        ));
    }
    if auth.bearer.secret_source.is_some() {
        return Ok(());
    }
    let tokens = auth.bearer.tokens.iter().map(SensitiveString::expose);
    let entries =
        parse_token_entries(tokens).map_err(|e| format!("{scope}.auth.bearer.tokens: {e}"))?;
    if entries.iter().any(|entry| entry.credential == Some(site)) {
        Ok(())
    } else {
        Err(format!(
            "{scope}.auth.bearer has to have a secret_source, or a token for '{site}'"
        ))
    }
}

/// Refuse a destination that doesn't confirm delivery. A reload builds its
/// sender again, so what the receiver started with doesn't matter.
fn check_destinations(config: &Config) -> Result<(), String> {
    match unconfirmed_destination(config).map_err(|e| e.to_string())? {
        None => Ok(()),
        Some(name)
            if name == LOADER_DESTINATION && !config.destinations.named.contains_key(&name) =>
        {
            Err("loader.transport has to be one that confirms delivery".into())
        }
        Some(name) => Err(format!(
            "destinations.{name}.grpc.confirms_delivery has to be true"
        )),
    }
}

/// The settings that decide whether a confirmed record is safe. A receiver
/// keeps the ones it started with until it restarts.
#[derive(Debug)]
pub(crate) struct Delivery {
    acknowledgements: AcknowledgementsConfig,
    kafka: KafkaConfig,
    dlq: DlqConfig,
    /// Settles an unset `routing.dlq.file_durable`.
    wec: Box<WecConfig>,
    handshake: Handshake,
    #[cfg(feature = "otlp")]
    otlp: OtlpStart,
    /// Why the DLQ runs without its file, where it does.
    file: Result<(), String>,
}

/// What the OTLP ports started with.
#[cfg(feature = "otlp")]
#[derive(Debug)]
struct OtlpStart {
    enabled: bool,
    auth: AuthMode,
    acknowledgements: AcknowledgementsConfig,
}

impl Delivery {
    /// The settings `config` gives, before the DLQ has opened its file.
    pub(crate) fn of(config: &Config) -> Self {
        Self {
            acknowledgements: config.server.acknowledgements,
            kafka: config.kafka.clone(),
            dlq: config.routing.dlq.clone(),
            wec: config.wec.clone(),
            handshake: Handshake::of(&config.server.tls),
            #[cfg(feature = "otlp")]
            otlp: OtlpStart {
                enabled: config.otlp.enabled,
                auth: config.otlp.auth.mode,
                acknowledgements: config.otlp.acknowledgements,
            },
            file: Ok(()),
        }
    }

    /// Refuse a reload to `next` where it has a relay credential and the
    /// receiver started with settings that could lose a confirmed record.
    ///
    /// # Errors
    ///
    /// A message naming the first key that was wrong at the start.
    pub(crate) fn check_reload(&self, next: &Config) -> Result<(), String> {
        if !has_relay(next) {
            return Ok(());
        }
        let mode = next.server.auth.mode;
        let no_certificate =
            mode.requires_client_certificate() && self.handshake == Handshake::AdmitsAnyClient;
        let delivers = delivers(next);
        let no_broker =
            delivers && self.kafka.brokers.is_empty() && next.resolved_destinations().uses_bus();
        let checked = if no_broker {
            Err("kafka.brokers has to name a broker".into())
        } else if no_certificate {
            Err(format!(
                "server.tls has to require a client certificate for server.auth.mode '{mode}'"
            ))
        } else {
            let listeners = self.check_listeners(next);
            if delivers {
                listeners
                    .and_then(|()| self.check())
                    .and_then(|()| self.file.clone())
            } else {
                listeners
            }
        };
        checked.map_err(|e| {
            format!(
                "{}, and the receiver started without that, so the change takes a restart",
                needed(&e)
            )
        })
    }

    /// Record whether the DLQ that has just started has its file, and refuse
    /// `config` where it delivers a site's records and the DLQ doesn't.
    ///
    /// # Errors
    ///
    /// A message naming the file.
    pub(crate) fn check_start(&mut self, config: &Config) -> Result<(), String> {
        self.file = self.open_file();
        if delivers(config) {
            self.file.clone().map_err(|e| needed(&e))
        } else {
            Ok(())
        }
    }

    /// Refuse a reload to `next` where it delivers a site's records and the
    /// dead-letter file can't be opened now.
    ///
    /// # Errors
    ///
    /// A message naming the file.
    pub(crate) fn check_file(&self, next: &Config) -> Result<(), String> {
        if delivers(next) {
            self.open_file().map_err(|e| needed(&e))
        } else {
            Ok(())
        }
    }

    /// Open the dead-letter file, as the DLQ runs on without one beside Kafka and
    /// a file can be gone by a reload.
    fn open_file(&self) -> Result<(), String> {
        let scalo = self.dlq.to_scalo_config(&self.wec);
        let (to_file, _) = self.holders(scalo.mode);
        if !self.dlq.enabled || !to_file {
            return Ok(());
        }
        let path = scalo.file.path.join("receiver").join("dlq.ndjson");
        open(&path, scalo.file.to_writer_config().write.file_mode).map_err(|e| {
            format!(
                "routing.dlq.file_path: {} can't be opened: {e}",
                path.display()
            )
        })
    }

    /// Whether a file holds dead letters, and whether Kafka does.
    fn holders(&self, mode: DlqMode) -> (bool, bool) {
        let to_file = self.dlq.file_enabled && mode != DlqMode::KafkaOnly;
        let has_kafka = self.dlq.kafka_enabled && !self.kafka.brokers.is_empty();
        (to_file, has_kafka && mode != DlqMode::FileOnly)
    }

    /// Refuse `next` where no running listener could read the token of a site
    /// that signs in here, or where one that could read a relay's has its answers
    /// not wait for the records.
    #[cfg_attr(
        not(feature = "otlp"),
        expect(
            clippy::unused_self,
            reason = "only OTLP's switch is kept from the start"
        )
    )]
    fn check_listeners(&self, next: &Config) -> Result<(), String> {
        #[cfg(feature = "otlp")]
        if self.otlp.enabled && !self.otlp.acknowledgements.enabled {
            let mut bindings = next.ingest_bindings.credentials.iter();
            if bindings.any(|(site, binding)| {
                binding.relay.is_some() && reads_token("otlp", &next.otlp.auth, site).is_ok()
            }) {
                return Err("otlp.acknowledgements.enabled has to be true".into());
            }
        }
        for site in direct_sites(&next.ingest_bindings) {
            let most = next.server.max_request_memory;
            if (1..LEAST_REQUEST_MEMORY).contains(&most) {
                return Err(format!(
                    "server.max_request_memory has to be 0 or at least {LEAST_REQUEST_MEMORY}, to \
                     read a block a site sends"
                ));
            }
            let http = reads_token("server", &next.server.auth, site);
            #[cfg(feature = "otlp")]
            if http.is_err()
                && (self.otlp.enabled || next.otlp.enabled)
                && next.otlp.auth.mode == AuthMode::Bearer
            {
                reads_token("otlp", &next.otlp.auth, site)?;
                if !self.otlp.enabled {
                    return Err("otlp.enabled has to be true".into());
                }
                // The gRPC port reads no token until a restart where it started with no auth.
                if self.otlp.auth == AuthMode::None {
                    return Err("otlp.auth.mode has to read a bearer token".into());
                }
                continue;
            }
            http?;
        }
        Ok(())
    }

    fn check(&self) -> Result<(), String> {
        if !self.acknowledgements.enabled {
            return Err("server.acknowledgements.enabled has to be true".into());
        }
        if !self.kafka.brokers.is_empty() {
            for (key, value) in &self.kafka.librdkafka_overrides {
                let waits = matches!(value.trim(), "all" | "-1");
                if ACKS.contains(&key.trim()) && !waits {
                    return Err(format!("kafka.librdkafka_overrides.{key} has to be all"));
                }
                if key.trim() == ERRORS_ONLY && value.trim() != "false" {
                    return Err(format!("kafka.librdkafka_overrides.{key} has to be false"));
                }
            }
        }
        let dlq = &self.dlq;
        let scalo = dlq.to_scalo_config(&self.wec);
        let (to_file, to_kafka) = self.holders(scalo.mode);
        if !dlq.enabled {
            return Err("routing.dlq.enabled has to be true".into());
        }
        if !(to_file || to_kafka) {
            return Err(
                "routing.dlq.file_enabled has to be true, as nothing else holds dead \
                        letters"
                    .into(),
            );
        }
        if to_file && !scalo.file.write.durable {
            return Err("routing.dlq.file_durable has to be true".into());
        }
        // Unset, a file keeps a dead letter whole and Kafka gets its first 512 KiB.
        let whole = match scalo.max_payload_bytes {
            Some(most) => most >= MAX_RECORD + LETTER_LABELS,
            None => to_file && !to_kafka,
        };
        if !whole {
            let key = match (to_file, scalo.max_payload_bytes) {
                (false, _) => {
                    "mode has no file for a dead letter Kafka refuses, so it is too small"
                }
                (true, Some(_)) => "file_max_bytes is too small",
                (true, None) => "file_max_bytes has to be over 0, or Kafka's copy is too small",
            };
            return Err(format!(
                "routing.dlq.{key} to hold a record of {MAX_RECORD} bytes"
            ));
        }
        Ok(())
    }
}

/// Room for the 4 MiB of a block as it arrives, while its buffer grows. A block
/// refused there is a 400, which holds the site's queue.
const LEAST_REQUEST_MEMORY: usize = 16 * 1024 * 1024;

/// Room for a dead letter's org and source, which scalo writes beside a payload
/// only where both fit the cap.
const LETTER_LABELS: usize = 1024;

/// Open the dead-letter file at `path`, made with `mode` where it's missing.
#[cfg_attr(not(unix), allow(unused_variables, reason = "only Unix sets a mode"))]
fn open(path: &Path, mode: Option<FileMode>) -> io::Result<()> {
    // Opening a pipe waits for its other end.
    if path.metadata().is_ok_and(|found| !found.is_file()) {
        return Err(io::Error::other("it isn't a file"));
    }
    // scalo reads the file too, for a line a crash cut short.
    let mut options = File::options();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    if let Some(mode) = mode {
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, mode.bits());
    }
    options.open(path)?;
    // scalo syncs the folder of a file it makes, never of one it finds.
    #[cfg(unix)]
    if let Some(folder) = path.parent() {
        File::open(folder)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::relay::config::RelayWrites;
    use crate::tenancy::Listener;

    fn relay(org: &str, sources: &[&str], forwards: &[&str]) -> OrgBinding {
        OrgBinding {
            relay: Some(RelayBinding {
                writes: vec![RelayWrites {
                    org: org.into(),
                    sources: sources.iter().map(ToString::to_string).collect(),
                }],
                forwards: forwards.iter().map(ToString::to_string).collect(),
            }),
            ..OrgBinding::default()
        }
    }

    fn put(config: &mut Config, id: &str, binding: OrgBinding) {
        config
            .ingest_bindings
            .credentials
            .insert(id.into(), binding);
    }

    /// A config a relay credential is accepted in.
    fn config() -> Config {
        let mut config = Config::default();
        put(&mut config, "site-a", relay("acme", &["web"], &["site-b"]));
        put(&mut config, "site-b", relay("beta", &["dns"], &[]));
        config.server.auth.mode = AuthMode::Bearer;
        config.server.auth.bearer.tokens = vec!["site-a:token-a".into()];
        config.server.acknowledgements.enabled = true;
        config.kafka.brokers = vec!["localhost:9092".into()];
        config.loader.transport = "kafka".into();
        config.routing.dlq.enabled = true;
        config.routing.dlq.file_enabled = true;
        config.routing.dlq.file_durable = Some(true);
        config
    }

    /// `config` with a `relay` section, so it passes each record on.
    #[cfg(feature = "otlp")]
    fn passing_on(mut config: Config) -> Config {
        config.relay = Some(crate::config::RelayConfig::default());
        config
    }

    #[test]
    fn each_refusal_names_the_key_to_change() {
        assert_eq!(validate(&config()), Ok(()));
        let mut only_forwards = relay("", &[], &["site-a"]);
        only_forwards.relay.as_mut().unwrap().writes.clear();
        let mut passes_on = config();
        put(&mut passes_on, "middle", only_forwards);
        passes_on.server.auth.bearer.tokens = vec!["middle:token-m".into()];
        assert_eq!(validate(&passes_on), Ok(()));
        type Change = fn(&mut Config);
        let cases: [(&str, Change); 30] = [
            ("listeners.syslog.relay", |c| {
                let listeners = &mut c.ingest_bindings.listeners;
                listeners.insert(Listener::Syslog, relay("acme", &["web"], &[]));
            }),
            ("credentials.x.orgs", |c| {
                let orgs = vec!["acme".into()];
                let both = relay("acme", &["web"], &[]);
                put(c, "x", OrgBinding { orgs, ..both });
            }),
            ("credentials.x.default_org", |c| {
                let mut both = relay("acme", &["web"], &[]);
                both.default_org = Some("acme".into());
                put(c, "x", both);
            }),
            ("credentials.x.relay.writes is empty", |c| {
                let relay = Some(RelayBinding::default());
                let empty = OrgBinding {
                    relay,
                    ..OrgBinding::default()
                };
                put(c, "x", empty);
            }),
            ("relay.writes holds an empty org", |c| {
                put(c, "x", relay("", &["web"], &[]));
            }),
            ("relay.writes: org 'acme'", |c| {
                put(c, "x", relay("acme", &[], &[]));
            }),
            ("relay.writes: org 'acme'", |c| {
                put(c, "x", relay("acme", &[""], &[]));
            }),
            ("relay.forwards names its own", |c| {
                put(c, "x", relay("acme", &["web"], &["x"]));
            }),
            ("relay.forwards: 'nobody'", |c| {
                put(c, "x", relay("acme", &["web"], &["nobody"]));
            }),
            (
                "server.auth.mode has to read a bearer token, which 'none'",
                |c| {
                    c.server.auth.mode = AuthMode::None;
                },
            ),
            (
                "server.auth.mode has to read a bearer token, which 'mtls'",
                |c| {
                    c.server.auth.mode = AuthMode::Mtls;
                },
            ),
            (
                "server.auth.mode has to read a bearer token, which 'header'",
                |c| {
                    c.server.auth.mode = AuthMode::Header;
                },
            ),
            ("server.auth.bearer has to have a secret_source", |c| {
                c.server.auth.mode = AuthMode::Both;
                c.server.auth.bearer.tokens.clear();
            }),
            ("server.auth.bearer has to have a secret_source", |c| {
                c.server.auth.bearer.tokens.clear();
            }),
            ("or a token for 'site-a'", |c| {
                c.server.auth.bearer.tokens = vec!["ordinary:token".into(), "bare".into()];
            }),
            ("server.acknowledgements", |c| {
                c.server.acknowledgements.enabled = false;
            }),
            ("loader.transport", |c| {
                c.destinations.default = "loader".into();
                c.loader.transport = "memory".into();
            }),
            ("destinations.archive.grpc.confirms_delivery", |c| {
                let archive = json!({"grpc": {
                    "endpoint": "http://localhost:1", "confirms_delivery": false,
                }});
                let archive = serde_json::from_value(archive).unwrap();
                c.destinations.named.insert("archive".into(), archive);
                let sources = json!({"web": "archive"});
                c.destinations.sources = serde_json::from_value(sources).unwrap();
            }),
            ("librdkafka_overrides.acks", |c| {
                let overrides = &mut c.kafka.librdkafka_overrides;
                overrides.insert("acks".into(), "1".into());
            }),
            ("librdkafka_overrides.request.required.acks", |c| {
                let overrides = &mut c.kafka.librdkafka_overrides;
                overrides.insert("request.required.acks".into(), "0".into());
            }),
            ("librdkafka_overrides.topic.acks", |c| {
                let overrides = &mut c.kafka.librdkafka_overrides;
                overrides.insert("topic.acks".into(), "0".into());
            }),
            ("librdkafka_overrides.topic.request.required.acks", |c| {
                let overrides = &mut c.kafka.librdkafka_overrides;
                overrides.insert("topic.request.required.acks".into(), "1".into());
            }),
            ("delivery.report.only.error has to be false", |c| {
                let overrides = &mut c.kafka.librdkafka_overrides;
                overrides.insert("delivery.report.only.error".into(), "true".into());
            }),
            ("server.max_request_memory", |c| {
                c.server.max_request_memory = LEAST_REQUEST_MEMORY - 1;
            }),
            ("routing.dlq.enabled", |c| c.routing.dlq.enabled = false),
            ("routing.dlq.file_enabled", |c| {
                c.routing.dlq.file_enabled = false;
                c.routing.dlq.kafka_enabled = false;
            }),
            ("routing.dlq.file_durable", |c| {
                c.routing.dlq.file_durable = None;
            }),
            ("routing.dlq.file_max_bytes is too small", |c| {
                c.routing.dlq.file_max_bytes = 1_234_263;
            }),
            ("routing.dlq.file_max_bytes has to be over 0", |c| {
                c.routing.dlq.file_max_bytes = 0;
                c.routing.dlq.kafka_enabled = true;
            }),
            ("routing.dlq.mode", |c| {
                c.routing.dlq.kafka_enabled = true;
                c.routing.dlq.mode = "kafka_only".into();
            }),
        ];
        for (key, change) in cases {
            let mut config = config();
            change(&mut config);
            let refused = validate(&config).expect_err(key);
            assert!(refused.contains(key), "{key}: {refused}");
        }

        // The load checks a listener's orgs before it gets here.
        let mut config = config();
        let listeners = &mut config.ingest_bindings.listeners;
        listeners.insert(Listener::Syslog, relay("acme", &["web"], &[]));
        let refused = config.validate().expect_err("a relay listener").to_string();
        assert!(refused.contains("a relay is a credential"), "{refused}");
    }

    #[test]
    fn a_reload_with_a_relay_needs_what_the_receiver_started_with() {
        assert_eq!(Delivery::of(&config()).check_reload(&config()), Ok(()));
        type Change = fn(&mut Config);
        let cases: [(&str, Change); 8] = [
            ("server.acknowledgements.enabled", |c| {
                c.server.acknowledgements.enabled = false;
            }),
            ("kafka.brokers", |c| c.kafka.brokers.clear()),
            ("kafka.librdkafka_overrides.acks", |c| {
                let overrides = &mut c.kafka.librdkafka_overrides;
                overrides.insert("acks".into(), "1".into());
            }),
            ("routing.dlq.enabled", |c| c.routing.dlq.enabled = false),
            ("routing.dlq.file_enabled", |c| {
                c.routing.dlq.file_enabled = false;
                c.routing.dlq.kafka_enabled = false;
            }),
            ("routing.dlq.file_durable", |c| {
                c.routing.dlq.file_durable = Some(false);
            }),
            // Unset, the file is durable where `wec` is on.
            ("routing.dlq.file_durable", |c| {
                c.routing.dlq.file_durable = None;
            }),
            ("routing.dlq.file_max_bytes", |c| {
                c.routing.dlq.file_max_bytes = 1024 * 1024;
            }),
        ];
        for (key, change) in cases {
            let mut started = config();
            change(&mut started);
            let running = Delivery::of(&started);
            let mut next = config();
            next.wec.enabled = true;
            let refused = running.check_reload(&next).expect_err(key);
            assert!(refused.starts_with(key), "{key}: {refused}");
            assert!(refused.contains("takes a restart"), "{key}: {refused}");

            #[cfg(feature = "otlp")]
            {
                let next = passing_on(next.clone());
                let running = Delivery::of(&passing_on(started));
                assert_eq!(running.check_reload(&next), Ok(()), "{key}, passed on");
            }

            next.ingest_bindings.credentials.clear();
            assert_eq!(running.check_reload(&next), Ok(()), "{key}, no relay");
        }
    }

    #[test]
    fn a_reload_with_a_relay_needs_a_certificate_the_running_tls_asks_for() {
        for (tls, accepted) in [(false, false), (true, true)] {
            let mut started = config();
            started.server.tls.enabled = tls;
            started.server.tls.client_auth = "required".into();
            started.server.tls.ca_files = vec!["ca.pem".into()];
            let mut next = config();
            next.server.auth.mode = AuthMode::Both;
            next.server.auth.bearer.tokens = vec!["site-a:token".into()];
            next.server.tls.enabled = true;
            let checked = Delivery::of(&started).check_reload(&next);
            assert_eq!(checked.is_ok(), accepted, "{checked:?}");
            if let Err(refused) = checked {
                assert!(refused.starts_with("server.tls"), "{refused}");
            }
        }
    }

    /// A site may sign in over OTLP alone, on ports that started with a token
    /// to read and with answers that wait for the records.
    #[cfg(feature = "otlp")]
    #[test]
    fn a_site_signs_in_over_otlp_where_its_ports_started_ready() {
        type Change = fn(&mut Config);
        let ready = |server: AuthMode| {
            let mut config = config();
            config.server.auth.mode = server;
            config.otlp.enabled = true;
            config.otlp.auth.mode = AuthMode::Bearer;
            config.otlp.auth.bearer.tokens = vec!["site-a:token-a".into()];
            config.otlp.acknowledgements.enabled = true;
            config
        };
        // (the key, what the receiver started with, refused beside a server.auth that reads tokens)
        let cases: [(&str, Change, bool); 3] = [
            (
                "otlp.acknowledgements.enabled",
                |c| c.otlp.acknowledgements.enabled = false,
                true,
            ),
            ("otlp.enabled", |c| c.otlp.enabled = false, false),
            (
                "otlp.auth.mode",
                |c| c.otlp.auth.mode = AuthMode::None,
                false,
            ),
        ];
        for server in [AuthMode::None, AuthMode::Bearer] {
            let next = ready(server);
            assert_eq!(validate(&next), Ok(()), "{server}");
            assert_eq!(Delivery::of(&next).check_reload(&next), Ok(()), "{server}");
            for (key, change, always) in cases {
                let mut started = ready(server);
                change(&mut started);
                let refused = always || server == AuthMode::None;
                let start = validate(&started);
                assert_eq!(start.is_err(), refused, "{key}, {server}: {start:?}");
                let reload = Delivery::of(&started).check_reload(&next);
                assert_eq!(reload.is_err(), refused, "{key}, {server}: {reload:?}");
                if let Err(e) = reload {
                    assert!(e.starts_with(key), "{key}, {server}: {e}");
                }
                if always {
                    let start = start.expect_err(key);
                    assert!(start.starts_with(key), "{key}, {server}: {start}");
                }
            }
        }
    }

    /// Each site needs a port that reads its own token.
    #[cfg(feature = "otlp")]
    #[test]
    fn one_ports_tokens_say_nothing_of_the_others() {
        let mut ordinary = config();
        ordinary.otlp.enabled = true;
        ordinary.otlp.auth.mode = AuthMode::Bearer;
        ordinary.otlp.auth.bearer.tokens = vec!["ordinary:token-o".into()];
        ordinary.otlp.acknowledgements.enabled = false;
        assert_eq!(validate(&ordinary), Ok(()), "no site signs in over OTLP");
        assert_eq!(Delivery::of(&ordinary).check_reload(&ordinary), Ok(()));

        let mut next = ordinary.clone();
        next.otlp.acknowledgements.enabled = true;
        next.otlp.auth.bearer.tokens = vec!["site-c:token-c".into()];
        put(&mut next, "site-c", relay("acme", &["web"], &[]));
        assert_eq!(validate(&next), Ok(()), "a site on each port");
        let mut started = next.clone();
        started.otlp.auth.mode = AuthMode::None;
        let refused = Delivery::of(&started).check_reload(&next).unwrap_err();
        assert!(refused.starts_with("otlp.auth.mode"), "{refused}");
        next.otlp.auth.bearer.tokens.clear();
        let refused = validate(&next).unwrap_err();
        assert!(refused.starts_with("otlp.auth.bearer"), "{refused}");
    }

    /// scalo reads the dead-letter file as well as writing it.
    #[cfg(unix)]
    #[test]
    fn a_dead_letter_path_scalo_cannot_use_is_refused() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("receiver");
        std::fs::create_dir(&folder).unwrap();
        let mut config = config();
        config.routing.dlq.kafka_enabled = false;
        config.routing.dlq.file_path = dir.path().to_str().unwrap().into();
        let running = Delivery::of(&config);
        assert_eq!(running.check_file(&config), Ok(()));

        let path = folder.join("dlq.ndjson");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o200)).unwrap();
        // Root reads any file.
        if File::open(&path).is_err() {
            running
                .check_file(&config)
                .expect_err("a file it can't read");
        }
        std::fs::remove_file(&path).unwrap();
        let made = std::process::Command::new("mkfifo").arg(&path).status();
        assert!(made.unwrap().success());
        let refused = running.check_file(&config).expect_err("a pipe");
        assert!(refused.contains("it isn't a file"), "{refused}");
    }

    #[test]
    fn a_file_with_no_limit_is_accepted_where_kafka_takes_no_dead_letter() {
        type Change = fn(&mut Config);
        let cases: [(&str, Change); 3] = [
            ("kafka_enabled off", |c| c.routing.dlq.kafka_enabled = false),
            ("file_only", |c| c.routing.dlq.mode = "file_only".into()),
            ("no broker", |c| {
                c.kafka.brokers.clear();
                c.loader.transport = "grpc".into();
            }),
        ];
        for (case, change) in cases {
            let mut config = config();
            config.routing.dlq.kafka_enabled = true;
            config.routing.dlq.file_max_bytes = 0;
            change(&mut config);
            assert_eq!(validate(&config), Ok(()), "{case}");
        }
    }

    #[test]
    fn a_config_with_no_relay_needs_none_of_it() {
        assert_eq!(validate(&Config::default()), Ok(()));
    }

    /// A receiver that passes records on writes no dead letter to a file.
    #[cfg(feature = "otlp")]
    #[test]
    fn a_dead_letter_file_that_cannot_be_opened_stops_central_alone() {
        let dir = tempfile::tempdir().unwrap();
        let not_a_folder = dir.path().join("file");
        std::fs::write(&not_a_folder, "").unwrap();
        let mut central = config();
        central.routing.dlq.kafka_enabled = true;
        central.routing.dlq.file_path = not_a_folder.to_str().unwrap().into();
        let middle = passing_on(central.clone());
        for (config, is_refused) in [(&central, true), (&middle, false)] {
            let mut running = Delivery::of(config);
            for checked in [
                running.check_start(config),
                running.check_reload(config),
                running.check_file(config),
            ] {
                assert_eq!(checked.is_err(), is_refused, "{checked:?}");
                if let Err(refused) = checked {
                    assert!(refused.starts_with("routing.dlq.file_path"), "{refused}");
                }
            }
        }

        let mut to_files = middle.clone();
        to_files.relay.as_mut().unwrap().files = Some(crate::config::RelayFiles::default());
        let refused = validate(&to_files).expect_err("a file can't name the site behind it");
        assert!(refused.starts_with("relay.files can't be set"), "{refused}");

        // It reads the tokens of the sites that send to it, as central does.
        let mut no_tokens = middle.clone();
        no_tokens.server.auth.mode = AuthMode::None;
        for checked in [
            validate(&no_tokens),
            Delivery::of(&middle).check_reload(&no_tokens),
        ] {
            let refused = checked.expect_err("no token to read");
            assert!(refused.starts_with("server.auth.mode"), "{refused}");
        }
    }
}
