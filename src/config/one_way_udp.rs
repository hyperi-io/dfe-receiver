// Project:   dfe-receiver
// File:      src/config/one_way_udp.rs
// Purpose:   Settings of the one-way UDP listener
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `one_way_udp` section: scalo's one-way UDP receiver as a listener.

use scalo::transport::filter::{FilterRule, TransportFilterEngine, TransportFilterTierConfig};
use scalo::transport::udp::UdpListenConfig;
use scalo::transport::{IpFilterConfig as SenderFilter, IpFilterMode};
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};

use super::IpFilterConfig;
use crate::error::{Error, Result};
use crate::server::ip_filter::cidrs_for_scalo;

/// The port the listener takes unless `listen.address` names another.
pub const DEFAULT_PORT: u16 = 7400;

/// Messages of the largest size the derived `max_in_flight_bytes` is sized by,
/// before what scalo charges on top of each.
const LEAST_MESSAGES: usize = 4;

/// One-way UDP receiver, for senders on a network with no path back.
///
/// Nothing sent to it is confirmed. The records' org comes from
/// `ingest_bindings.listeners.one_way_udp`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct OneWayUdpConfig {
    /// Enable the listener.
    pub enabled: bool,

    /// scalo's `udp.listen` settings. Here `address` defaults to
    /// `0.0.0.0:7400`, and `max_in_flight_bytes` and `max_session_bytes` to 0,
    /// which takes them from the memory limit: in all a quarter of the most one
    /// request may take (`server.max_request_memory`), up to 256 MiB, and for
    /// one sender session 32 MiB of that, or two messages of `max_message_bytes` where
    /// that is more. Four such messages have to fit in a total taken this way,
    /// and a limit set by hand is at most half of what one request may take. A
    /// `disabled` `ip_filter` takes `server.ip_filter`.
    #[serde(deserialize_with = "over_defaults")]
    #[schemars(schema_with = "listen_schema")]
    pub listen: UdpListenConfig,
}

impl Default for OneWayUdpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: default_listen(),
        }
    }
}

fn default_listen() -> UdpListenConfig {
    UdpListenConfig {
        address: format!("0.0.0.0:{DEFAULT_PORT}"),
        max_in_flight_bytes: 0,
        max_session_bytes: 0,
        ..UdpListenConfig::default()
    }
}

const DESCRIPTIONS: [(&str, &str); 5] = [
    (
        "recv_timeout_ms",
        "How long `recv` waits for a first record, in ms. Above 0. Default 100.",
    ),
    (
        "address",
        "Listen address, `ip:port`. Default `0.0.0.0:7400`.",
    ),
    (
        "ip_filter",
        "Which senders datagrams are taken from. It's the only check there is: nothing is \
         signed. Default `disabled`, which takes `server.ip_filter`.",
    ),
    (
        "max_in_flight_bytes",
        "Bytes held at once, from a message's first packet until its records are read. A \
         message that doesn't fit is lost, and counted `refused`. Default 0, a quarter of the \
         most one request may take, up to 256 MiB. Set by hand, at most half of it.",
    ),
    (
        "max_session_bytes",
        "The same for one sender session, so one can't use up what the rest need, though a \
         host may run several. Default 0: 32 MiB, or two messages of `max_message_bytes` where \
         that is more, and no more than `max_in_flight_bytes`. Set by hand, at most half of \
         what one request may take.",
    ),
];

/// scalo's schema of the section, with [`default_listen`]'s value as each
/// field's default, and this listener's text where scalo's default differs.
fn listen_schema(generator: &mut SchemaGenerator) -> Schema {
    let mut schema = UdpListenConfig::json_schema(generator);
    with_defaults(&mut schema, &default_listen());
    if let Some(Value::Object(fields)) = schema.get_mut("properties") {
        for (key, text) in DESCRIPTIONS {
            if let Some(Value::Object(field)) = fields.get_mut(key) {
                field.insert("description".into(), text.into());
            }
        }
    }
    schema
}

impl OneWayUdpConfig {
    /// The settings scalo's receiver is built from, with a `disabled` filter
    /// taken from `server`, and each byte limit left at 0 from `cap`, the most
    /// one request may take.
    ///
    /// # Errors
    ///
    /// [`Error::Config`], naming the key, for what scalo's receiver can't be
    /// built from, a zero receive timeout and byte limits over half of `cap`.
    pub(crate) fn resolved(&self, server: &IpFilterConfig, cap: usize) -> Result<UdpListenConfig> {
        let mut listen = self.listen.clone();
        if listen.ip_filter.mode == IpFilterMode::Disabled {
            listen.ip_filter = inherited(server)
                .map_err(|e| Error::Config(format!("server.ip_filter for one_way_udp: {e}")))?;
        }
        // A receive that waits for nothing is called again at once, for good.
        if listen.recv_timeout_ms == 0 {
            return Err(fault(".recv_timeout_ms must be above 0"));
        }
        let listen = with_budgets(listen, cap).map_err(|e| fault(&e))?;
        listen.validate().map_err(|e| fault(&format!(": {e}")))?;
        compiled(&listen.filters_in, "one_way_udp.listen")?;
        Ok(listen)
    }
}

/// An error in the `listen` section.
fn fault(what: &str) -> Error {
    Error::Config(format!("one_way_udp.listen{what}"))
}

/// `server.ip_filter` as scalo's filter.
fn inherited(server: &IpFilterConfig) -> std::result::Result<SenderFilter, String> {
    let mode: IpFilterMode =
        serde_json::from_value(Value::String(server.mode.to_ascii_lowercase()))
            .map_err(|e| e.to_string())?;
    Ok(SenderFilter {
        mode,
        cidrs: cidrs_for_scalo(&server.cidrs)?,
    })
}

/// `listen` with each byte limit left at 0 taken from `cap`.
fn with_budgets(
    mut listen: UdpListenConfig,
    cap: usize,
) -> std::result::Result<UdpListenConfig, String> {
    for (key, set) in [
        ("max_in_flight_bytes", listen.max_in_flight_bytes),
        ("max_session_bytes", listen.max_session_bytes),
    ] {
        // What waits in the receiver leaves as much again for the send that drains it.
        let most = cap / 2;
        if set > most {
            return Err(format!(
                ".{key} is {set}, over the {most} bytes it may hold: half of what one request \
                 may take (server.max_request_memory)"
            ));
        }
    }
    let scalo = UdpListenConfig::default();
    let message = listen.max_message_bytes;
    if listen.max_in_flight_bytes == 0 {
        let total = (cap / 4).min(scalo.max_in_flight_bytes);
        if message > total / LEAST_MESSAGES {
            return Err(format!(
                ".max_message_bytes is {message}, and {LEAST_MESSAGES} of them don't fit the \
                 {total} bytes max_in_flight_bytes takes from the memory limit: lower \
                 max_message_bytes, or set max_in_flight_bytes"
            ));
        }
        listen.max_in_flight_bytes = total;
    }
    let total = listen.max_in_flight_bytes;
    if listen.max_session_bytes == 0 {
        // scalo charges a message a little more than its own bytes.
        listen.max_session_bytes = scalo
            .max_session_bytes
            .max(message.saturating_mul(2))
            .min(total);
    }
    Ok(listen)
}

/// A `listen` section read over [`default_listen`], so a key it leaves out
/// takes this listener's default and not scalo's. A key scalo doesn't have is
/// an error.
fn over_defaults<'de, D: Deserializer<'de>>(
    section: D,
) -> std::result::Result<UdpListenConfig, D::Error> {
    let mut set = Map::<String, Value>::deserialize(section)?;
    let mut all = serde_json::to_value(default_listen()).map_err(D::Error::custom)?;
    known(&set, &all, "one_way_udp.listen").map_err(D::Error::custom)?;
    // `server.ip_filter.mode` is read without regard to case too.
    if let Some(Value::Object(filter)) = set.get_mut("ip_filter")
        && let Some(Value::String(mode)) = filter.get_mut("mode")
    {
        mode.make_ascii_lowercase();
    }
    if let Some(all) = all.as_object_mut() {
        all.extend(set);
    }
    serde_json::from_value(all).map_err(D::Error::custom)
}

/// Refuse a key of `set` that `all`, every key of the section `scope`, lacks, in
/// the sections inside it and its `filters_in` too. scalo passes over such a
/// key, and a filter with no `action` drops. A map empty by default takes any.
pub(super) fn known(
    set: &Map<String, Value>,
    all: &Value,
    scope: &str,
) -> std::result::Result<(), String> {
    for (key, value) in set {
        let inner = format!("{scope}.{key}");
        match (all.get(key), value) {
            (None, _) => return Err(format!("{inner} is not a setting")),
            (Some(all), Value::Object(set))
                if all.as_object().is_some_and(|all| !all.is_empty()) =>
            {
                known(set, all, &inner)?;
            }
            (Some(_), Value::Array(rules)) if key == "filters_in" => {
                let rule = json!({"expression": "", "action": ""});
                for (index, set) in rules.iter().filter_map(Value::as_object).enumerate() {
                    known(set, &rule, &format!("{inner}[{index}]"))?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Refuse `filters_in` of the section `scope` that scalo can't compile.
pub(super) fn compiled(filters: &[FilterRule], scope: &str) -> Result<()> {
    let tiers = TransportFilterTierConfig::from_cascade()
        .map_err(|e| Error::Config(format!("transport.filter_tiers: {e}")))?;
    TransportFilterEngine::new(filters, &[], &tiers)
        .map_err(|e| Error::Config(format!("{scope}.filters_in: {e}")))?;
    Ok(())
}

/// Give each field of a scalo section's `schema` the listener's own default,
/// and refuse a key it lacks, as the load does.
pub(super) fn with_defaults(schema: &mut Schema, own: &impl Serialize) {
    if let Some(Value::Object(fields)) = schema.get_mut("properties")
        && let Ok(Value::Object(defaults)) = serde_json::to_value(own)
    {
        for (key, default) in defaults {
            if let Some(Value::Object(field)) = fields.get_mut(&key) {
                field.insert("default".into(), default);
            }
        }
    }
    schema.insert("additionalProperties".into(), false.into());
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::net::IpAddr;

    use scalo::grippo::ip::IpSet;
    use serde_json::json;

    use super::*;
    use crate::config::{Config, test_config};
    use crate::server::ip_filter::IpFilter;

    const MIB: usize = 1024 * 1024;

    fn section(listen: &Value) -> serde_json::Result<OneWayUdpConfig> {
        serde_json::from_value(json!({"enabled": true, "listen": listen}))
    }

    fn server(mode: &str, cidrs: &[&str]) -> IpFilterConfig {
        IpFilterConfig {
            mode: mode.into(),
            cidrs: cidrs.iter().map(ToString::to_string).collect(),
        }
    }

    /// Whether scalo's receiver takes a datagram from `sender`.
    fn takes(filter: &SenderFilter, sender: IpAddr) -> bool {
        filter.mode == IpFilterMode::Disabled
            || IpSet::new(&filter.cidrs).unwrap().contains(sender)
                == (filter.mode == IpFilterMode::Allowlist)
    }

    const SENDERS: [&str; 6] = [
        "10.0.0.1",
        "::ffff:10.0.0.1",
        "192.0.2.1",
        "::1",
        "::fffe:a00:1",
        "2001:db8::1",
    ];

    /// A `disabled` filter of its own takes the senders `server.ip_filter`
    /// admits on every other listener, whatever its `cidrs` holds.
    #[test]
    fn a_disabled_filter_takes_the_servers() {
        for (mode, cidrs) in [
            ("disabled", &["10.0.0.0/8"][..]),
            ("allowlist", &["10.0.0.0/8"]),
            ("AllowList", &["::ffff:10.0.0.0/104"]),
            ("DENYLIST", &[" 10.0.0.0/8 ", "::1/128"]),
            ("allowlist", &["::/0"]),
            ("denylist", &["::/0"]),
            ("denylist", &["::fffe:0:0/95"]),
        ] {
            let server = server(mode, cidrs);
            let servers = IpFilter::parse(&server).unwrap();
            for own in [
                json!({}),
                json!({"ip_filter": {"mode": "Disabled", "cidrs": ["192.0.2.0/24"]}}),
            ] {
                let config = section(&own).unwrap();
                let filter = config.resolved(&server, 512 * MIB).unwrap().ip_filter;
                for sender in SENDERS {
                    let sender = sender.parse().unwrap();
                    assert_eq!(
                        takes(&filter, sender),
                        servers.is_allowed(sender),
                        "{mode} {cidrs:?}, {own}, {sender}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_filter_of_its_own_stands_whatever_its_case() {
        for (mode, taken) in [("AllowList", [false, true]), ("DENYLIST", [true, false])] {
            let own = json!({"ip_filter": {"mode": mode, "cidrs": ["192.0.2.0/24"]}});
            let filter = section(&own)
                .unwrap()
                .resolved(&server("allowlist", &["10.0.0.0/8"]), 512 * MIB)
                .unwrap()
                .ip_filter;
            let got = ["10.0.0.1", "192.0.2.1"].map(|ip| takes(&filter, ip.parse().unwrap()));
            assert_eq!(got, taken, "{mode}");
        }
    }

    /// `Config::validate` refuses what the listener couldn't start on, and
    /// names the key, only while the listener is on.
    #[test]
    fn a_section_that_cannot_work_fails_the_load() {
        for (listen, named) in [
            (
                json!({"address": "host:7400"}),
                "address `host:7400` is not ip:port",
            ),
            (
                json!({"ip_filter": {"mode": "allowlist"}}),
                "ip_filter: an allowlist with no cidrs takes no sender",
            ),
            (
                json!({"ip_filter": {"mode": "denylist", "cidrs": ["10.0.0/8"]}}),
                "ip_filter: `10.0.0/8`",
            ),
            (
                json!({"max_in_flight_bytes": 32 * MIB + 1}),
                "listen.max_in_flight_bytes is 33554433, over the 33554432",
            ),
            (
                json!({"max_session_bytes": 32 * MIB + 1}),
                "listen.max_session_bytes is 33554433, over the 33554432",
            ),
            (
                json!({"filters_in": [{"expression": "not valid ((( CEL", "action": "drop"}]}),
                "listen.filters_in",
            ),
            (
                json!({"recv_timeout_ms": 0}),
                "listen.recv_timeout_ms must be above 0",
            ),
            (
                json!({"max_message_bytes": 4 * MIB + 1}),
                "listen.max_message_bytes is 4194305, and 4 of them don't fit the 16777216 \
                 bytes max_in_flight_bytes",
            ),
            (
                json!({"max_session_bytes": MIB - 1}),
                "max_session_bytes must be at least",
            ),
            (
                json!({"max_session_bytes": 17 * MIB}),
                "max_in_flight_bytes at least max_session_bytes",
            ),
        ] {
            let mut config: Config = test_config();
            config.kafka.brokers = vec!["localhost:9092".into()];
            config.server.max_request_memory = 64 * MIB;
            config.one_way_udp = section(&listen).unwrap();
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains(named), "{listen}: {error}");
            config.one_way_udp.enabled = false;
            config.validate().unwrap();
        }
    }

    #[test]
    fn a_key_or_value_scalo_does_not_have_is_an_error() {
        for (listen, named) in [
            (
                json!({"adress": "[::]:9000"}),
                "one_way_udp.listen.adress is not a setting",
            ),
            (
                json!({"ip_filter": {"cidr": ["10.0.0.0/8"]}}),
                "one_way_udp.listen.ip_filter.cidr is not a setting",
            ),
            (
                json!({"filters_in": [
                    {"expression": "has(a)"},
                    {"expression": "has(b)", "acton": "dlq"},
                ]}),
                "one_way_udp.listen.filters_in[1].acton is not a setting",
            ),
            (
                json!({"filters_in": [{"expression": "has(a)", "action": "deadletter"}]}),
                "unknown variant `deadletter`",
            ),
        ] {
            let error = section(&listen).unwrap_err().to_string();
            assert!(error.contains(named), "{error}");
        }
    }

    #[test]
    fn the_byte_limits_follow_the_memory_cap() {
        // 512 MiB pod: 85% to the guard, three quarters of that to one request.
        let pod = 512 * MIB * 85 / 100 / 4 * 3;
        // (cap, message, total and session as set, and as they come out)
        for (cap, message, set, want) in [
            (pod, MIB, (0, 0), Some((pod / 4, 32 * MIB))),
            (8192 * MIB, MIB, (0, 0), Some((256 * MIB, 32 * MIB))),
            (64 * MIB, MIB, (0, 0), Some((16 * MIB, 16 * MIB))),
            (16 * MIB, MIB, (0, 0), Some((4 * MIB, 4 * MIB))),
            (16 * MIB - 1, MIB, (0, 0), None),
            (1024 * MIB, 20 * MIB, (0, 0), Some((256 * MIB, 40 * MIB))),
            (pod, MIB, (100 * MIB, 2 * MIB), Some((100 * MIB, 2 * MIB))),
            (pod, 2 * MIB, (3 * MIB, 0), Some((3 * MIB, 3 * MIB))),
        ] {
            let listen = UdpListenConfig {
                max_message_bytes: message,
                max_in_flight_bytes: set.0,
                max_session_bytes: set.1,
                ..default_listen()
            };
            let got = with_budgets(listen, cap)
                .ok()
                .map(|listen| (listen.max_in_flight_bytes, listen.max_session_bytes));
            assert_eq!(got, want, "{cap} {message} {set:?}");
        }
    }

    #[test]
    fn the_schemas_defaults_are_the_listeners() {
        let schema = schemars::schema_for!(OneWayUdpConfig).to_value();
        let fields = schema["properties"]["listen"]["properties"]
            .as_object()
            .unwrap();
        let defaults: Map<String, Value> = fields
            .iter()
            .map(|(key, field)| (key.clone(), field["default"].clone()))
            .collect();
        let own = serde_json::to_value(default_listen()).unwrap();
        assert_eq!(Value::Object(defaults), own);
    }

    #[test]
    fn a_key_left_out_takes_the_listeners_default() {
        for (written, address, in_flight) in [
            ("{}", "0.0.0.0:7400", 0),
            (r#"{"listen":{}}"#, "0.0.0.0:7400", 0),
            (r#"{"listen":{"address":"[::]:9000"}}"#, "[::]:9000", 0),
            (r#"{"listen":{"max_in_flight_bytes":5}}"#, "0.0.0.0:7400", 5),
        ] {
            let config: OneWayUdpConfig = serde_json::from_str(written).unwrap();
            assert!(!config.enabled, "{written}");
            assert_eq!(config.listen.address, address, "{written}");
            assert_eq!(config.listen.max_in_flight_bytes, in_flight, "{written}");
            assert_eq!(config.listen.max_session_bytes, 0, "{written}");
            assert_eq!(config.listen.max_message_bytes, 1 << 20, "{written}");
        }
    }
}
