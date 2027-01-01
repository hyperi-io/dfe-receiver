// Project:   dfe-receiver
// File:      src/config/kafka_in.rs
// Purpose:   Settings of the listener that reads a Kafka cluster
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `kafka_in` section: scalo's Kafka receiver as a listener.

use std::collections::BTreeSet;

use scalo::transport::KafkaConfig;
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use super::one_way_udp::{compiled, known, with_defaults};
use crate::error::{Error, Result};

/// The port a broker address with none is reached on.
const BROKER_PORT: &str = ":9092";

/// librdkafka's limit on what a consumer fetches ahead, in KiB.
const FETCHED_AHEAD: &str = "queued.max.messages.kbytes";

/// Its limit on one fetch, which can go over [`FETCHED_AHEAD`] by a whole one.
const FETCHED_AT_ONCE: &str = "fetch.max.bytes";

/// The most [`FETCHED_AHEAD`] defaults to, as the memory guard doesn't count it.
const FETCHED_AHEAD_KIB: usize = 16 * 1024;

/// The default `client_id`, which the consumer's metric series carry.
const CLIENT_ID: &str = "dfe-receiver-kafka-in";

/// Records read from topics on a Kafka cluster, each one JSON object, handled as
/// a line of an NDJSON body on `/ingest`.
///
/// The records' org comes from `ingest_bindings.listeners.kafka_in`. Their keys
/// and headers are not read.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct KafkaInConfig {
    /// Enable the listener. Needs `routing.dlq.enabled`, except on a site.
    pub enabled: bool,

    /// scalo's Kafka settings: `brokers`, `topics`, `group`, `security_protocol`,
    /// `sasl_*`, `tls` and `librdkafka_overrides` among them. `topics` names each
    /// topic in full, `topic_pins` stays empty, and `auto_discover` and
    /// `enable_auto_commit` stay off.
    #[serde(deserialize_with = "known_keys")]
    #[schemars(schema_with = "kafka_schema")]
    pub kafka: KafkaConfig,
}

impl Default for KafkaInConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            kafka: default_kafka(),
        }
    }
}

fn default_kafka() -> KafkaConfig {
    KafkaConfig {
        client_id: CLIENT_ID.into(),
        // scalo's default is a broker on localhost.
        brokers: Vec::new(),
        ..KafkaConfig::default()
    }
}

/// scalo's schema of the section, with [`default_kafka`]'s values.
fn kafka_schema(generator: &mut SchemaGenerator) -> Schema {
    let mut schema = KafkaConfig::json_schema(generator);
    with_defaults(&mut schema, &default_kafka());
    schema
}

impl KafkaInConfig {
    /// The settings scalo's receiver is built from, holding ahead, and fetching
    /// at once, no more than 16 MiB or a quarter of `cap`, the most one request
    /// may take, unless a setting says so.
    ///
    /// # Errors
    ///
    /// [`Error::Config`], naming the key, for what scalo refuses, topics not
    /// named in full, and commits the listener doesn't make itself.
    pub(crate) fn resolved(&self, cap: usize) -> Result<KafkaConfig> {
        let mut kafka = self.kafka.clone();
        if kafka.topics.is_empty() {
            return Err(fault(".topics is empty"));
        }
        if let Some(topic) = kafka
            .topics
            .iter()
            .find(|topic| topic.trim().is_empty() || topic.starts_with('^'))
        {
            return Err(fault(&format!(
                ".topics holds '{topic}', and each topic has to be named in full"
            )));
        }
        // Subscribed beside `topics`, where no check on a topic would see them.
        if !kafka.topic_pins.is_empty() {
            return Err(fault(
                ".topic_pins has to be empty: name each topic in topics",
            ));
        }
        if kafka.auto_discover {
            return Err(fault(".auto_discover has to be off"));
        }
        let commits = |key: &&str| {
            self.raw(key)
                .any(|value| !value.eq_ignore_ascii_case("false"))
        };
        let own = ["enable.auto.commit", "enable.auto.offset.store"];
        if kafka.enable_auto_commit || own.iter().any(commits) {
            return Err(fault(
                ".enable_auto_commit has to be off: an offset is committed once its record is stored",
            ));
        }
        if kafka.group.is_empty() {
            return Err(fault(".group is empty"));
        }
        kafka
            .apply_provider()
            .map_err(|e| fault(&format!(": {e}")))?;
        kafka
            .validate(scalo::env::is_production())
            .map_err(|e| fault(&format!(": {e}")))?;
        // scalo checks these two as it connects, once the receiver is up.
        if kafka.sizing.effective_poll_cap() == 0 {
            return Err(fault(".sizing.consumer.max_poll_records must be above 0"));
        }
        compiled(&kafka.filters_in, "kafka_in.kafka")?;
        let kib = (cap / 4 / 1024).clamp(1, FETCHED_AHEAD_KIB);
        let mut limit = |key: &str, is_set: bool, most: usize| {
            if !is_set && self.raw(key).next().is_none() {
                let overrides = &mut kafka.librdkafka_overrides;
                overrides.insert(key.into(), most.to_string());
            }
        };
        let fetch = self.kafka.sizing.consumer.fetch_max_bytes;
        limit(FETCHED_AHEAD, false, kib);
        limit(FETCHED_AT_ONCE, fetch.is_some(), kib * 1024);
        Ok(kafka)
    }

    /// What each of scalo's raw setting maps gives `key`, the one it applies first.
    #[expect(deprecated, reason = "scalo still applies `extra_config`")]
    fn raw<'a>(&'a self, key: &str) -> impl Iterator<Item = &'a str> + use<'a> {
        let kafka = &self.kafka;
        [
            kafka.librdkafka_overrides.get(key),
            kafka.sizing.consumer_librdkafka.get(key),
            kafka.extra_config.get(key),
        ]
        .into_iter()
        .flatten()
        .map(String::as_str)
    }

    /// Whether one of its brokers is one of `kafka`'s, going by the addresses.
    pub(crate) fn shares_brokers(&self, kafka: &super::KafkaConfig) -> bool {
        let raw = |map: &std::collections::HashMap<String, String>| {
            ["bootstrap.servers", "metadata.broker.list"]
                .into_iter()
                .find_map(|key| map.get(key).cloned())
        };
        let ours = ["bootstrap.servers", "metadata.broker.list"]
            .into_iter()
            .find_map(|key| self.raw(key).next().map(str::to_owned))
            .map_or_else(|| addresses(&self.kafka.brokers), |own| addresses(&[own]));
        let theirs = raw(&kafka.librdkafka_overrides)
            .map_or_else(|| addresses(&kafka.brokers), |own| addresses(&[own]));
        !ours.is_disjoint(&theirs)
    }
}

/// The addresses in `brokers`, each entry of which may be a list, in one spelling.
fn addresses(brokers: &[String]) -> BTreeSet<String> {
    brokers
        .iter()
        .flat_map(|entry| entry.split(','))
        .map(|address| {
            let address = address.trim().to_ascii_lowercase();
            let address = address.rsplit("://").next().unwrap_or_default().to_owned();
            let has_port = address
                .rsplit_once(':')
                .is_some_and(|(_, port)| port.parse::<u16>().is_ok());
            if address.is_empty() || has_port {
                address
            } else {
                address + BROKER_PORT
            }
        })
        .filter(|address| !address.is_empty())
        .collect()
}

/// An error in the `kafka` section.
fn fault(what: &str) -> Error {
    Error::Config(format!("kafka_in.kafka{what}"))
}

/// scalo's Kafka section, refusing a key it doesn't have, which scalo passes over.
fn known_keys<'de, D: Deserializer<'de>>(section: D) -> std::result::Result<KafkaConfig, D::Error> {
    let mut set = Map::<String, Value>::deserialize(section)?;
    set.entry("client_id").or_insert_with(|| CLIENT_ID.into());
    set.entry("brokers")
        .or_insert_with(|| Value::Array(Vec::new()));
    // scalo names what replaced a key it removed.
    let kafka = serde_json::from_value(Value::Object(set.clone()))
        .map_err(|e| D::Error::custom(format!("kafka_in.kafka: {e}")))?;
    let all = serde_json::to_value(default_kafka()).map_err(D::Error::custom)?;
    known(&set, &all, "kafka_in.kafka").map_err(D::Error::custom)?;
    Ok(kafka)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::config::{AcknowledgementsConfig, Config, test_config};

    fn section(kafka: &Value) -> KafkaInConfig {
        serde_json::from_value(json!({"enabled": true, "kafka": kafka})).unwrap()
    }

    /// A receiver writing to the brokers of `b1`, and reading `topic` from `brokers`.
    fn reading(topic: &str, brokers: &str) -> Config {
        let mut config = test_config();
        config.kafka.brokers = vec!["b1:9092".into()];
        config.routing.dlq.enabled = true;
        config.kafka_in = section(&json!({"brokers": [brokers], "topics": [topic]}));
        config
    }

    /// A topic the receiver writes to is refused on the same brokers however
    /// they're spelt, by its name and both places, and taken on others.
    #[test]
    fn a_topic_the_receiver_writes_to_is_refused() {
        for (topic, brokers, place) in [
            ("dfe_receiver_dlq", "b1:9092", Some("routing.dlq")),
            ("dfe_receiver_dlq", "B1", Some("routing.dlq")),
            ("dfe_receiver_dlq", "b0:9092, b1:9092", Some("routing.dlq")),
            ("dfe_receiver_dlq", "b2:9092", None),
            ("dfe_receiver_dlq", "b1:9093", None),
            ("events_land", "b1:9092", Some("routing.topic_suffix")),
            ("mapped_land", "b1:9092", Some("routing.")),
            ("site_records", "b1:9092", None),
        ] {
            let checked = reading(topic, brokers).check_kafka_in(1 << 30);
            match place {
                None => assert!(checked.is_ok(), "{topic} {brokers} {checked:?}"),
                Some(place) => {
                    let error = checked.unwrap_err().to_string();
                    for part in [topic, "kafka_in.kafka.topics", place] {
                        assert!(error.contains(part), "{topic} {brokers}: {error}");
                    }
                }
            }
        }
    }

    /// Each setting the listener can't keep its records by is refused by name.
    #[test]
    fn a_section_the_listener_cannot_run_is_refused() {
        for (kafka, key) in [
            (json!({}), ".topics"),
            (json!({"topics": ["^site.*"]}), ".topics"),
            (json!({"topics": [" "]}), ".topics"),
            (
                json!({"topics": ["t"], "auto_discover": true}),
                ".auto_discover",
            ),
            (
                json!({"topics": ["t"], "enable_auto_commit": true}),
                ".enable_auto_commit",
            ),
            (
                json!({"topics": ["t"], "librdkafka_overrides": {"enable.auto.commit": "true"}}),
                ".enable_auto_commit",
            ),
            (json!({"topics": ["t"], "topic_pins": ["p"]}), ".topic_pins"),
            (
                json!({
                    "topics": ["t"],
                    "extra_config": {"enable.auto.commit": "false"},
                    "sizing": {"consumer_librdkafka": {"enable.auto.commit": "true"}},
                }),
                ".enable_auto_commit",
            ),
            (
                json!({"brokers": ["b"], "topics": ["t"], "sizing": {"consumer": {"max_poll_records": 0}}}),
                ".max_poll_records",
            ),
            (
                json!({"brokers": ["b"], "topics": ["t"], "filters_in": [{"expression": "has("}]}),
                ".filters_in",
            ),
            (json!({"topics": ["t"]}), "brokers"),
            (json!({"topics": ["t"], "group": ""}), ".group"),
            (json!({"topics": ["t"], "brokers": []}), "brokers"),
        ] {
            let error = section(&kafka).resolved(1 << 30).unwrap_err().to_string();
            assert!(error.contains(key), "{kafka}: {error}");
        }
        for (kafka, named) in [
            (json!({"topic": "t"}), ".topic is not a setting"),
            (json!({"tls": {"ca": "f"}}), ": unknown field `ca`"),
            (
                json!({"sizing": {"consumer": {"polls": 1}}}),
                ".sizing.consumer.polls is not a setting",
            ),
            (
                json!({"filters_in": [{"expression": "has(a)", "acton": "dlq"}]}),
                ".filters_in[0].acton is not a setting",
            ),
        ] {
            let unknown = json!({"kafka": kafka});
            let error = serde_json::from_value::<KafkaInConfig>(unknown).unwrap_err();
            let named = format!("kafka_in.kafka{named}");
            assert!(error.to_string().contains(&named), "{error}");
        }
        section(&json!({
            "brokers": ["b"],
            "topics": ["t"],
            "tls": {"profile": "cnsa2-strict"},
            "sizing": {"consumer": {"max_poll_records": 5}, "consumer_librdkafka": {"check.crcs": "true"}},
            "filters_in": [{"expression": "has(a)", "action": "dlq"}],
        }))
        .resolved(1 << 30)
        .unwrap();

        let mut config = reading("site_records", "b1");
        config.routing.dlq.enabled = false;
        let error = config.check_kafka_in(1 << 30).unwrap_err().to_string();
        assert!(error.contains("routing.dlq.enabled"), "{error}");
    }

    /// Its offsets wait for the destinations with every other listener's
    /// acknowledgements off.
    #[test]
    fn the_listener_holds_its_answers() {
        let mut config = reading("site_records", "b2");
        config.server.acknowledgements = AcknowledgementsConfig::new(false);
        assert!(config.holds_answers());
        config.kafka_in.enabled = false;
        assert!(!config.holds_answers());
    }

    /// The published schema gives the listener's defaults and takes no other key.
    #[test]
    fn the_schemas_defaults_are_the_listeners() {
        let schema = schemars::schema_for!(KafkaInConfig).to_value();
        let kafka = &schema["properties"]["kafka"];
        assert_eq!(kafka["properties"]["client_id"]["default"], CLIENT_ID);
        assert_eq!(kafka["additionalProperties"], false);
    }

    /// What librdkafka fetches ahead follows the memory limit, and an override wins.
    #[test]
    fn what_is_fetched_ahead_follows_the_memory_limit() {
        for (cap, set, kib) in [
            (64 << 20, None, "16384"),
            (8 << 30, None, "16384"),
            (16 << 20, None, "4096"),
            (64 << 20, Some("2048"), "2048"),
        ] {
            let mut own = section(&json!({"brokers": ["b"], "topics": ["t"]}));
            if let Some(set) = set {
                let overrides = &mut own.kafka.librdkafka_overrides;
                overrides.insert(FETCHED_AHEAD.into(), set.into());
            }
            let kafka = own.resolved(cap).unwrap();
            assert_eq!(kafka.librdkafka_overrides[FETCHED_AHEAD], kib, "{cap}");
            let at_once = (cap / 4).min(16 << 20).to_string();
            assert_eq!(
                kafka.librdkafka_overrides[FETCHED_AT_ONCE], at_once,
                "{cap}"
            );
            assert_eq!(kafka.client_id, CLIENT_ID);
        }
        let sized = section(&json!({
            "brokers": ["b"], "topics": ["t"], "sizing": {"consumer": {"fetch_max_bytes": 1024}},
        }));
        let overrides = sized.resolved(64 << 20).unwrap().librdkafka_overrides;
        assert!(!overrides.contains_key(FETCHED_AT_ONCE));
    }
}
