// Project:   dfe-receiver
// File:      src/routing/mod.rs
// Purpose:   The rules, the tenancy clamp and the destinations for each record
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Message routing.
//!
//! The `rules` section is a scalo rule set that sets each record's `_source`,
//! then its `_org_id`, first match per field in declared order. The clamp then
//! holds `_org_id` to the orgs the sender's principal is bound to, so a record
//! lands only in an org its credential or listener may write. The `_source` a
//! row set, else `routing.default_source`, picks the record's destinations and
//! topic, and every header field is written back into the record in one pass.
//!
//! For `_org_id`, in order: the sender's own value under
//! `routing.source_org_id: allow`, the configured rows, then the binding's
//! default. The `_source` written: the configured rows, the listener's own
//! stamp on a record the listener built, then `routing.default_source`. A
//! listener's stamp alone never moves a record off the default topic, and any
//! other `_source` a record carries is the sender's, replaced and parked.

mod header;
mod original;
mod relayed;

use std::borrow::Cow;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use memchr::memchr2;
use rustc_hash::FxHashMap;
use scalo::grippo::json::Edit;
use scalo::rules::{
    Batch, Clamp, CompileOptions, FieldPath, FieldSource, JsonPayload, Lookup, Outcome, RuleConfig,
    RuleSet, SetAction, TargetId,
};
use sonic_rs::get_from_slice;

pub use self::header::{Header, RECEIVED_ORIGINAL, Received, Write};
pub use self::original::{PRESERVE_TAG, strip_original};
pub use self::relayed::RELAYED_FIELD;
pub(crate) use self::relayed::Relayed;
#[cfg(feature = "otlp")]
pub(crate) use self::relayed::{Judged, is_letter, judged, park_dead_letter};
use crate::config::{Config, DestinationRef, DestinationsConfig, SourceOrgId};
use crate::error::{Error, Result};
use crate::tenancy::{Binding, Bindings, Ingest};

/// The field a record's source travels in, which dfe-loader picks the table from.
pub const SOURCE_FIELD: &str = "_source";

/// The field a record's tenant travels in.
pub const ORG_FIELD: &str = "_org_id";

/// When DFE first received the record, in epoch milliseconds.
pub const RECEIVED_FIELD: &str = "_timestamp_received";

/// The fields the rules set, in evaluation order, so an org row can test the
/// source the same pass chose.
pub const RULE_TARGETS: [&str; 2] = [SOURCE_FIELD, ORG_FIELD];

/// The row that keeps a sender's own `_org_id` under `routing.source_org_id: allow`.
pub const SENDER_ORG_RULE: &str = "receiver.sender-org-id";

/// How a record spells each header key, from one pass over its bytes with no parse.
///
/// Spelled with no escape, a key is its quoted name in the bytes, so a record
/// with no `\` that never quotes a name holds no such key at any depth and its
/// lookup is skipped: a lookup that misses builds an error, the dearest step
/// on the hot path. Any `\` sends every key to its lookup.
///
/// A lookup reads only the first of two keys of one name, so a value it finds
/// is the record's only copy just when the key is spelled [`once`](Self::once).
/// It reads a number or boolean as its JSON text, so that copy is a string
/// only when the key's value also opens with a quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Spelled {
    escapes: bool,
    source: u32,
    org: u32,
    received: u32,
    received_original: u32,
    /// Whether the last `_source` spelled opens a string value.
    source_string: bool,
    /// Whether the last `_org_id` spelled opens a string value.
    org_string: bool,
}

impl Spelled {
    fn of(raw: &[u8]) -> Self {
        let mut spelled = Self {
            escapes: raw.contains(&b'\\'),
            source: 0,
            org: 0,
            received: 0,
            received_original: 0,
            source_string: false,
            org_string: false,
        };
        for (at, pair) in raw.windows(2).enumerate() {
            if pair == b"\"_" {
                let key = &raw[at + 1..];
                if let Some(after) = after_quoted(key, SOURCE_FIELD) {
                    spelled.source += 1;
                    spelled.source_string = opens_string(after);
                }
                if let Some(after) = after_quoted(key, ORG_FIELD) {
                    spelled.org += 1;
                    spelled.org_string = opens_string(after);
                }
                spelled.received += u32::from(after_quoted(key, RECEIVED_FIELD).is_some());
                spelled.received_original +=
                    u32::from(after_quoted(key, RECEIVED_ORIGINAL).is_some());
            }
        }
        spelled
    }

    /// Whether a key spelled `count` times may be in the record at all.
    fn may_hold(self, count: u32) -> bool {
        self.escapes || count > 0
    }

    /// Whether a key spelled `count` times is spelled once, and with no escape.
    fn once(self, count: u32) -> bool {
        !self.escapes && count == 1
    }
}

/// What follows `name` and its closing quote, when `rest` opens with them.
fn after_quoted<'a>(rest: &'a [u8], name: &str) -> Option<&'a [u8]> {
    rest.strip_prefix(name.as_bytes())?.strip_prefix(b"\"")
}

/// Whether `after_key`, the bytes after a key's closing quote, opens a string value.
fn opens_string(after_key: &[u8]) -> bool {
    after_key
        .trim_ascii_start()
        .strip_prefix(b":")
        .is_some_and(|value| value.trim_ascii_start().first() == Some(&b'"'))
}

/// Remove a top-level `_org_id` the sender wrote, so only DFE's org rules pick the tenant.
///
/// A record without one, the common case, is returned untouched after one
/// pass over its bytes.
///
/// `payload` must be UTF-8, as [`crate::validation::Validator::validate`]
/// leaves it, because sonic-rs reads its keys without checking.
///
/// # Errors
///
/// [`Error::Validation`] when the record may carry one and does not parse
/// whole, so it would reach the rules with a tenant the sender picked.
pub fn strip_org_id(payload: Bytes) -> Result<Bytes> {
    let spelled = Spelled::of(&payload);
    // Only "no such key" passes the record on: any other lookup failure goes to the whole parse.
    if !spelled.may_hold(spelled.org)
        || get_from_slice(payload.as_ref(), [ORG_FIELD].as_slice()).is_err_and(|e| e.is_not_found())
    {
        return Ok(payload);
    }
    let stripped = header::splice(&payload, &[Edit::strip(ORG_FIELD)])
        .map_err(|e| header::unspliced("record carries an _org_id that cannot be removed", &e))?;
    // The key was spelled in a value or nested, so nothing was written.
    if stripped.len() == payload.len() {
        return Ok(stripped);
    }
    metrics::counter!("receiver_source_org_id_stripped_total").increment(1);
    Ok(stripped)
}

/// `payload` on one line, each line break in it turned into a space.
///
/// `payload` must be valid JSON, where a raw break only ever stands between
/// tokens. A record with none is returned uncopied.
#[must_use]
pub fn one_line(payload: Bytes) -> Bytes {
    let Some(first) = memchr2(b'\n', b'\r', &payload) else {
        return payload;
    };
    let mut line = BytesMut::from(payload);
    for byte in &mut line[first..] {
        if matches!(byte, b'\n' | b'\r') {
            *byte = b' ';
        }
    }
    line.freeze()
}

/// The rule set `config` routes by.
///
/// It sets `_source` then `_org_id` whatever targets the config lists, and
/// under `routing.source_org_id: allow` a first `_org_id` row keeps the
/// sender's own value, ahead of every configured row.
///
/// # Errors
///
/// [`Error::Config`] naming every finding when the rows do not compile, or
/// when the config lists other targets.
pub fn compile_rules(config: &Config) -> Result<RuleSet> {
    let mut rules = config.rules.clone();
    if rules.targets.is_empty() {
        rules.targets = RULE_TARGETS.map(String::from).to_vec();
    } else if rules.targets != RULE_TARGETS {
        return Err(Error::Config(format!(
            "rules.targets is {:?}; the receiver sets {RULE_TARGETS:?}, in that order",
            rules.targets
        )));
    }
    // `_source` names the Kafka topic, so a sender's own text there could name any number of topics.
    if let Some(row) = rules.rules.iter().find(|row| {
        row.set
            .get(SOURCE_FIELD)
            .is_some_and(|action| action.from.is_some() && action.lookup.is_none())
    }) {
        return Err(Error::Config(format!(
            "rules: row '{}' copies a record field into {SOURCE_FIELD}, which names the \
             topic. Set a value, or map the field through a lookup table",
            row.id
        )));
    }
    let options =
        CompileOptions::from_cascade().map_err(|e| Error::Config(format!("rules: {e}")))?;
    let invalid = |e: scalo::rules::RulesError| Error::Config(format!("rules: {e}"));
    if config.routing.source_org_id == SourceOrgId::Allow {
        // Checked before the receiver's row goes in, so each finding names the operator's own row.
        let found = RuleSet::check(&rules, &options);
        if found.iter().any(scalo::rules::RuleDiagnostic::is_error) {
            return Err(invalid(scalo::rules::RulesError::Invalid(found)));
        }
        rules.rules.insert(
            0,
            RuleConfig::new(SENDER_ORG_RULE, ORG_FIELD, SetAction::from(ORG_FIELD)),
        );
    }
    RuleSet::compile_with(&rules, &options).map_err(invalid)
}

/// The named destinations a record is bound for.
///
/// Shared, not copied: the list is resolved once per source at config time, so
/// routing a record is a refcount bump rather than an allocation.
pub type Destinations = Arc<[Arc<str>]>;

/// Routing result: the named destinations, and the wire topic when one of them
/// is on the bus.
#[derive(Debug, Clone, PartialEq)]
pub enum RouteResult {
    /// Deliver to every named destination.
    Send {
        /// Destination names, resolved by the pipeline to sinks.
        destinations: Destinations,
        /// Topic for bus destinations. `None` when no destination needs one --
        /// a gRPC listener takes the record, not a topic name.
        topic: Option<String>,
    },
    /// Route to DLQ.
    Dlq(String),
}

impl RouteResult {
    /// The destination names, or empty for a DLQ route.
    #[must_use]
    pub fn destinations(&self) -> &[Arc<str>] {
        match self {
            Self::Send { destinations, .. } => destinations,
            Self::Dlq(_) => &[],
        }
    }

    /// The bus topic, when the route has one.
    #[must_use]
    pub fn topic(&self) -> Option<&str> {
        match self {
            Self::Send { topic, .. } => topic.as_deref(),
            Self::Dlq(topic) => Some(topic),
        }
    }
}

/// One record routed.
#[derive(Debug)]
pub struct Routed<'r> {
    /// Where it goes.
    pub route: RouteResult,
    /// The record with its header fields written.
    pub payload: Bytes,
    /// The org it lands in.
    pub org: &'r str,
}

/// A destination list resolved at config time, with whether any member is on
/// the bus and therefore needs a topic computed per record.
#[derive(Clone)]
struct ResolvedDestinations {
    names: Destinations,
    needs_topic: bool,
}

impl ResolvedDestinations {
    fn new(reference: &DestinationRef, destinations: &DestinationsConfig) -> Self {
        Self {
            names: reference
                .names()
                .iter()
                .map(|n| Arc::from(n.as_str()))
                .collect(),
            needs_topic: reference
                .names()
                .iter()
                .any(|name| destinations.is_bus(name)),
        }
    }
}

/// The header fields the router reads from a record before the rules run.
struct Found<'j> {
    source: Lookup<'j>,
    /// Whether `source` is the record's only `_source`, and a JSON string.
    source_once: bool,
    org: Lookup<'j>,
    /// Whether `org` is the record's only `_org_id`, and a JSON string.
    org_once: bool,
    /// Whether the record already carries `_timestamp_received`.
    has_received: bool,
    /// Where that value sits in the bytes, when it can be swapped there: the
    /// key spelled once with no escape, and no `_timestamp_received_original`.
    received_at: Option<(usize, usize)>,
}

/// A record as the rules read it: the header fields the router already read,
/// and every other field from the bytes.
struct Record<'j> {
    json: &'j JsonPayload<'j>,
    found: &'j Found<'j>,
    /// Whether the record's `_source` is the listener's own stamp.
    stamped: bool,
}

impl<'j> Record<'j> {
    fn new(json: &'j JsonPayload<'j>, found: &'j Found<'j>, ingest: &Ingest) -> Self {
        let stamped = ingest
            .listener_stamp()
            .is_some_and(|stamp| text(&found.source) == Some(stamp));
        Self {
            json,
            found,
            stamped,
        }
    }
}

impl FieldSource for Record<'_> {
    fn lookup(&self, path: &FieldPath) -> Lookup<'_> {
        match path.as_str() {
            SOURCE_FIELD => self.found.source.clone(),
            ORG_FIELD => self.found.org.clone(),
            _ => self.json.lookup(path),
        }
    }

    fn json(&self) -> Option<Cow<'_, [u8]>> {
        self.json.json()
    }

    /// Another target's rows see a `_source` no row set only when the listener
    /// stamped it, and never a sender's `_org_id`.
    fn unassigned_target(&self, path: &FieldPath) -> Lookup<'_> {
        match path.as_str() {
            SOURCE_FIELD if self.stamped => self.found.source.clone(),
            SOURCE_FIELD | ORG_FIELD => Lookup::Missing,
            _ => self.json.lookup(path),
        }
    }
}

/// The text a lookup found, when it found non-empty text: a string, boolean or number.
fn text<'a>(found: &'a Lookup<'_>) -> Option<&'a str> {
    found.text().filter(|text| !text.is_empty())
}

/// Router: the compiled rules, the bindings they are clamped to, and the
/// destinations each source resolves to.
pub struct Router {
    rules: RuleSet,
    source: TargetId,
    org: TargetId,
    bindings: Bindings,
    source_path: FieldPath,
    org_path: FieldPath,
    received_path: FieldPath,
    /// Topic suffix (e.g., "_land").
    topic_suffix: Box<str>,
    /// `_source` for a record no rule matches.
    default_source: Box<str>,
    /// Pre-computed default topic (avoids format!() on every message).
    default_topic: String,
    /// Source-to-topic remapping (pre-computed with suffix).
    source_to_topic: FxHashMap<Box<str>, String>,
    /// The topic a listener's own config names, by the `_source` it stamps.
    listener_topics: FxHashMap<&'static str, String>,
    /// DLQ topic.
    dlq_topic: String,
    /// DLQ enabled.
    dlq_enabled: bool,
    /// Destination for a record whose source names none of its own.
    default_destination: ResolvedDestinations,
    /// Destinations by the record's final `_source`.
    source_destinations: FxHashMap<Box<str>, ResolvedDestinations>,
    /// Whether `_source` and `_timestamp_received` are written.
    enrichment_enabled: bool,
    /// Whether a sender's `_org_id` is removed before routing.
    strips_org_id: bool,
}

impl Router {
    /// The router `config` describes, sending to `destinations`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the rules do not compile.
    pub fn new(config: &Config, destinations: &DestinationsConfig) -> Result<Self> {
        let rules = compile_rules(config)?;
        for warning in rules.warnings() {
            tracing::warn!(rule_set = rules.name(), %warning, "rule set compiled with a warning");
        }
        let (Some(source), Some(org)) = (rules.target(SOURCE_FIELD), rules.target(ORG_FIELD))
        else {
            return Err(Error::Config(
                "rules: the set assigns neither _source nor _org_id".into(),
            ));
        };
        let path = |field: &str| {
            FieldPath::parse(field)
                .ok_or_else(|| Error::Config(format!("{field} is not a field path")))
        };
        let routing = &config.routing;
        Ok(Self {
            source,
            org,
            bindings: Bindings::new(&config.ingest_bindings, &routing.default_org_id),
            source_path: path(SOURCE_FIELD)?,
            org_path: path(ORG_FIELD)?,
            received_path: path(RECEIVED_FIELD)?,
            topic_suffix: routing.topic_suffix.as_str().into(),
            default_source: routing.default_source.as_str().into(),
            default_topic: format!("{}{}", routing.default_source, routing.topic_suffix),
            source_to_topic: routing
                .source_to_topic
                .iter()
                .map(|(k, v)| {
                    (
                        Box::from(k.as_str()),
                        format!("{v}{}", routing.topic_suffix),
                    )
                })
                .collect(),
            listener_topics: listener_topics(&config.flow, &routing.topic_suffix),
            dlq_topic: routing.dlq.topic.clone(),
            dlq_enabled: routing.dlq.enabled,
            default_destination: ResolvedDestinations::new(&destinations.default, destinations),
            source_destinations: destinations
                .sources
                .iter()
                .map(|(name, reference)| {
                    (
                        Box::from(name.as_str()),
                        ResolvedDestinations::new(reference, destinations),
                    )
                })
                .collect(),
            enrichment_enabled: routing.enrich,
            strips_org_id: routing.source_org_id == SourceOrgId::Disallow,
            rules,
        })
    }

    /// Whether a sender's `_org_id` is removed before routing.
    #[must_use]
    pub fn strips_org_id(&self) -> bool {
        self.strips_org_id
    }

    /// The compiled rule set.
    #[must_use]
    pub fn rules(&self) -> &RuleSet {
        &self.rules
    }

    /// A tally of the rows that fire, added to the rule counters when it drops.
    /// Route a request's records through one, from this router.
    pub fn tally(&self) -> Batch<'_> {
        self.rules.batch()
    }

    /// Whether a binding of its own holds the records of `ingest`.
    pub(crate) fn binds(&self, ingest: &Ingest) -> bool {
        self.bindings.binds(ingest.principal())
    }

    /// The binding that holds the records of `ingest`: the one it is pinned to,
    /// else its principal's.
    pub(crate) fn binding<'b>(&'b self, ingest: &'b Ingest) -> &'b Binding {
        ingest
            .pinned()
            .unwrap_or_else(|| self.bindings.resolve(ingest.principal()))
    }

    /// Route one record from `ingest`: run the rules, hold its `_org_id` to
    /// the sender's binding, write its header fields, and pick its destinations.
    ///
    /// This is a HOT PATH function. `received_ms` is written as
    /// `_timestamp_received`, and one the record already carries is kept as
    /// `_timestamp_received_original`. `tally` comes from [`tally`](Self::tally)
    /// on this router.
    ///
    /// # Errors
    ///
    /// [`Error::Validation`] when a header field must be replaced and the
    /// record does not parse as a JSON object.
    pub fn route<'r: 'b, 'b>(
        &'r self,
        payload: Bytes,
        ingest: &'b Ingest,
        received_ms: u128,
        tally: &mut Batch<'r>,
    ) -> Result<Routed<'b>> {
        let bytes = payload.clone();
        let json = JsonPayload::trusted(&bytes);
        let found = self.found(&json, &bytes, self.enrichment_enabled);
        let binding = self.binding(ingest);
        let record = Record::new(&json, &found, ingest);
        let clamp = Clamp::new(self.org, binding.orgs(), binding.default_org());
        let outcome = tally.evaluate_clamped(&record, &clamp);
        let org = self.final_org(&outcome, &found, binding);
        let assigned = outcome.get(self.source).map(|row| row.clone().into_value());
        // A row picks the destinations and topic, else the default does, whatever `_source` is
        // written. A listener naming a topic of its own sends there what no row routed.
        let mut route = self.destination(
            self.enrichment_enabled
                .then(|| assigned.as_deref().unwrap_or(&self.default_source)),
        );
        if assigned.is_none()
            && let Some(listener_topic) = ingest
                .listener_stamp()
                .and_then(|stamp| self.listener_topics.get(stamp))
            && let RouteResult::Send {
                topic: Some(topic), ..
            } = &mut route
        {
            topic.clone_from(listener_topic);
        }
        let source = self
            .enrichment_enabled
            .then(|| self.final_source(assigned, &found, ingest));
        let header = Header {
            received: self.received(&found, received_ms),
            source: source.as_deref().map_or(Write::Keep, |source| {
                Write::of(&found.source, found.source_once, source, true)
            }),
            org: Write::of(&found.org, found.org_once, org, false),
        };
        Ok(Routed {
            route,
            payload: header.write(payload)?,
            org,
        })
    }

    /// Hold one record's `_org_id` to `ingest`'s binding and write it, leaving
    /// every other field as it is.
    ///
    /// # Errors
    ///
    /// [`Error::Validation`] when the record holds another `_org_id` and does
    /// not parse as a JSON object.
    pub fn assign_org<'r: 'b, 'b>(
        &'r self,
        payload: Bytes,
        ingest: &'b Ingest,
        tally: &mut Batch<'r>,
    ) -> Result<(Bytes, &'b str)> {
        self.assign(payload, ingest, None, tally)
    }

    /// The header pass for a record bound for a topic its listener chose:
    /// `source` and `_timestamp_received` written as [`route`](Self::route)
    /// writes a source and receive time, and `_org_id` held to `ingest`'s
    /// binding. With enrichment off only `_org_id` is written.
    ///
    /// # Errors
    ///
    /// [`Error::Validation`] when a header field must be replaced and the
    /// record does not parse as a JSON object.
    pub fn stamp_for_topic<'r: 'b, 'b>(
        &'r self,
        payload: Bytes,
        ingest: &'b Ingest,
        source: &str,
        received_ms: u128,
        tally: &mut Batch<'r>,
    ) -> Result<(Bytes, &'b str)> {
        let stamp = self.enrichment_enabled.then_some((source, received_ms));
        self.assign(payload, ingest, stamp, tally)
    }

    /// Clamp and write `_org_id`, and `_source` and `_timestamp_received` from
    /// `stamp` when given.
    fn assign<'r: 'b, 'b>(
        &'r self,
        payload: Bytes,
        ingest: &'b Ingest,
        stamp: Option<(&str, u128)>,
        tally: &mut Batch<'r>,
    ) -> Result<(Bytes, &'b str)> {
        let bytes = payload.clone();
        let json = JsonPayload::trusted(&bytes);
        let found = self.found(&json, &bytes, stamp.is_some());
        let binding = self.binding(ingest);
        let record = Record::new(&json, &found, ingest);
        let clamp = Clamp::new(self.org, binding.orgs(), binding.default_org());
        let outcome = tally.evaluate_clamped(&record, &clamp);
        let org = self.final_org(&outcome, &found, binding);
        let header = Header {
            received: stamp.map_or(Received::Skip, |(_, ms)| self.received(&found, ms)),
            source: stamp.map_or(Write::Keep, |(source, _)| {
                Write::of(&found.source, found.source_once, source, true)
            }),
            org: Write::of(&found.org, found.org_once, org, false),
        };
        Ok((header.write(payload)?, org))
    }

    /// The `_timestamp_received` write for a record with header fields `found`.
    fn received(&self, found: &Found<'_>, received_ms: u128) -> Received {
        match (self.enrichment_enabled, found.received_at) {
            (false, _) => Received::Skip,
            (true, Some(at)) => Received::Swap {
                ms: received_ms,
                at,
            },
            (true, None) => Received::of(found.has_received, received_ms),
        }
    }

    /// Route a message to DLQ.
    #[inline]
    pub fn route_dlq(&self, _reason: &str) -> RouteResult {
        if self.dlq_enabled {
            RouteResult::Dlq(self.dlq_topic.clone())
        } else {
            RouteResult::Send {
                destinations: Arc::clone(&self.default_destination.names),
                topic: self
                    .default_destination
                    .needs_topic
                    .then(|| self.default_topic.clone()),
            }
        }
    }

    /// The header fields of `json`, whose bytes are `raw`, routing reads.
    /// `_timestamp_received` only when `check_received`.
    fn found<'j>(&self, json: &'j JsonPayload<'_>, raw: &[u8], check_received: bool) -> Found<'j> {
        let spelled = Spelled::of(raw);
        let received_at =
            (check_received && spelled.once(spelled.received) && spelled.received_original == 0)
                .then(|| header::value_span(raw, RECEIVED_FIELD))
                .flatten();
        Found {
            source: if spelled.may_hold(spelled.source) {
                json.lookup(&self.source_path)
            } else {
                Lookup::Missing
            },
            source_once: spelled.once(spelled.source) && spelled.source_string,
            // The strip has removed the sender's, so there is nothing to read.
            org: if self.strips_org_id || !spelled.may_hold(spelled.org) {
                Lookup::Missing
            } else {
                json.lookup(&self.org_path)
            },
            org_once: spelled.once(spelled.org) && spelled.org_string,
            has_received: received_at.is_some()
                || (check_received
                    && spelled.may_hold(spelled.received)
                    && !matches!(json.lookup(&self.received_path), Lookup::Missing)),
            received_at,
        }
    }

    /// The org a record lands in: the clamped assignment, else the record's
    /// own value the clamp kept.
    fn final_org<'b>(
        &self,
        outcome: &Outcome<'_>,
        found: &Found<'_>,
        binding: &'b Binding,
    ) -> &'b str {
        outcome
            .value(self.org)
            .or_else(|| text(&found.org))
            .and_then(|org| binding.org(org))
            .unwrap_or(binding.default_org())
    }

    /// The `_source` a record is written with: the row's, else the listener's
    /// own stamp when the record carries it, else the default. A value the
    /// listener did not stamp is the sender's, and is parked like one.
    fn final_source<'a>(
        &'a self,
        assigned: Option<Cow<'a, str>>,
        found: &Found<'_>,
        ingest: &Ingest,
    ) -> Cow<'a, str> {
        if let Some(assigned) = assigned {
            return assigned;
        }
        match ingest.listener_stamp() {
            Some(stamp) if text(&found.source) == Some(stamp) => Cow::Borrowed(stamp),
            _ => Cow::Borrowed(&self.default_source),
        }
    }

    /// The topic of a record with `source`, where a destination is on the bus.
    pub(crate) fn topic_of(&self, source: &str) -> String {
        if let Some(topic) = self.source_to_topic.get(source) {
            topic.clone()
        } else if source == &*self.default_source {
            self.default_topic.clone()
        } else {
            format!("{source}{}", self.topic_suffix)
        }
    }

    /// The topics the listeners' own config names.
    pub(crate) fn listener_topics(&self) -> impl Iterator<Item = &String> {
        self.listener_topics.values()
    }

    /// The destinations of each source that names its own, and of every other
    /// source as `None`.
    pub(crate) fn reach(&self) -> impl Iterator<Item = (Option<&str>, &[Arc<str>])> {
        let sources = self.source_destinations.iter();
        sources
            .map(|(source, to)| (Some(source.as_ref()), &*to.names))
            .chain([(None, &*self.default_destination.names)])
    }

    /// Where a record routed as `source` goes, and its topic when a destination
    /// is on the bus. A record with no source (enrichment off) takes the defaults.
    fn destination(&self, source: Option<&str>) -> RouteResult {
        let destination = source
            .and_then(|s| self.source_destinations.get(s))
            .unwrap_or(&self.default_destination);
        let topic = destination.needs_topic.then(|| match source {
            Some(source) => self.topic_of(source),
            None => self.default_topic.clone(),
        });
        RouteResult::Send {
            destinations: Arc::clone(&destination.names),
            topic,
        }
    }
}

/// The topic each enabled flow listener names, by the `_source` it stamps. A
/// listener naming none takes its source plus `topic_suffix`.
fn listener_topics(
    flow: &crate::server::flow::config::FlowConfig,
    topic_suffix: &str,
) -> FxHashMap<&'static str, String> {
    let mut named = Vec::new();
    if let Some(split) = &flow.split {
        for (source, listener) in [("netflow", &split.netflow), ("sflow", &split.sflow)] {
            if listener.enabled {
                named.push((source, &listener.topic));
            }
        }
    } else if flow.enabled {
        if flow.netflow.enabled {
            named.push(("netflow", &flow.netflow.topic));
        }
        if flow.sflow.enabled {
            named.push(("sflow", &flow.sflow.topic));
        }
    }
    named
        .into_iter()
        .map(|(source, topic)| {
            let topic = if topic.is_empty() {
                format!("{source}{topic_suffix}")
            } else {
                topic.clone()
            };
            (source, topic)
        })
        .collect()
}

#[cfg(test)]
#[allow(clippy::uninlined_format_args)]
mod tests {
    use std::collections::BTreeMap;

    use scalo::rules::MatchConfig;

    use super::*;
    use crate::config::{DlqConfig, IngestBindingsConfig, OrgBinding};
    use crate::tenancy::{Listener, Principal};

    /// A fixed arrival time.
    const NOW: u128 = 1_760_000_000_000;

    fn listener(name: &'static str) -> Ingest {
        Ingest::sent(Principal::Listener(name))
    }

    #[test]
    fn a_record_with_no_break_is_not_copied() {
        let record = Bytes::from_static(br#"{"a": "b\nc"}"#);
        assert_eq!(one_line(record.clone()).as_ptr(), record.as_ptr());
        let broken = Bytes::from_static(b"{\r\n\"a\":\n\"b\\nc\"\n}");
        assert_eq!(&one_line(broken)[..], br#"{  "a": "b\nc" }"#);
    }

    fn credential(id: &str) -> Ingest {
        Ingest::sent(Principal::Credential(Arc::from(id)))
    }

    fn equals(id: &str, field: &str, value: &str, target: &str, set: &str) -> RuleConfig {
        RuleConfig::new(id, target, SetAction::value(set))
            .matching(MatchConfig::equals(field, value))
    }

    fn config_with(rows: Vec<RuleConfig>) -> Config {
        let mut config = Config::default();
        config.rules.rules = rows;
        config
    }

    fn router(config: &Config) -> Router {
        Router::new(config, &config.destinations).expect("router builds")
    }

    /// Route `record` and return its route, the record as written, and its org.
    fn route(
        router: &Router,
        ingest: &Ingest,
        record: &str,
    ) -> (RouteResult, serde_json::Value, String) {
        let mut tally = router.tally();
        let done = router
            .route(Bytes::from(record.to_string()), ingest, NOW, &mut tally)
            .expect("routes");
        let value = serde_json::from_slice(&done.payload).expect("valid JSON");
        (done.route, value, done.org.to_string())
    }

    fn bound(orgs: &[&str]) -> OrgBinding {
        OrgBinding {
            orgs: orgs.iter().map(ToString::to_string).collect(),
            default_org: None,
            relay: None,
        }
    }

    fn with_bindings(mut config: Config) -> Config {
        config.ingest_bindings = IngestBindingsConfig {
            credentials: BTreeMap::from([
                ("acme-agents".to_string(), bound(&["acme", "acme-dev"])),
                ("beta-agents".to_string(), bound(&["beta"])),
            ]),
            listeners: BTreeMap::from([(Listener::Syslog, bound(&["netops"]))]),
        };
        config
    }

    // --- the flow listeners' topics ---

    /// A flow record no row routed goes to the topic its listener names, in
    /// either mode.
    #[test]
    fn a_flow_record_goes_to_its_listeners_topic() {
        let flow = |record: &str, stamp: &'static str, config: &Config| {
            let r = router(config);
            let (route, ..) = route(
                &r,
                &Ingest::built(Principal::Listener(stamp), stamp),
                record,
            );
            route.topic().map(str::to_string)
        };
        let mut unified = Config::default();
        unified.flow.enabled = true;
        unified.flow.netflow.topic = "routers_flows".to_string();
        unified.flow.sflow.topic = "switch_samples".to_string();
        assert_eq!(
            flow(r#"{"_source":"netflow"}"#, "netflow", &unified).as_deref(),
            Some("routers_flows")
        );
        assert_eq!(
            flow(r#"{"_source":"sflow"}"#, "sflow", &unified).as_deref(),
            Some("switch_samples")
        );

        let mut split = Config::default();
        split.flow.split = Some(
            scalo::yaml::from_str(
                "netflow:\n  ports: [2055]\n  topic: edge_flows\n\
                 sflow:\n  ports: [6343]\n  topic: edge_samples\n",
                "flow.yaml",
                scalo::yaml::Profile::Config,
            )
            .expect("split config"),
        );
        assert_eq!(
            flow(r#"{"_source":"netflow"}"#, "netflow", &split).as_deref(),
            Some("edge_flows")
        );

        assert_eq!(
            flow(r#"{"_source":"netflow"}"#, "netflow", &Config::default()).as_deref(),
            Some("main_land"),
            "with no flow listener the default routes it"
        );
    }

    /// A flow listener with no topic of its own takes its source plus
    /// `routing.topic_suffix`, as a routed record's topic does.
    #[test]
    fn a_flow_listeners_default_topic_follows_the_topic_suffix() {
        let mut config = Config::default();
        config.flow.enabled = true;
        config.routing.topic_suffix = "_raw".to_string();
        let r = router(&config);
        let topic = |record: &str, stamp: &'static str| {
            let (route, ..) = route(
                &r,
                &Ingest::built(Principal::Listener(stamp), stamp),
                record,
            );
            route.topic().map(str::to_string)
        };

        assert_eq!(
            topic(r#"{"_source":"netflow"}"#, "netflow").as_deref(),
            Some("netflow_raw")
        );
        assert_eq!(
            topic(r#"{"_source":"sflow"}"#, "sflow").as_deref(),
            Some("sflow_raw")
        );
    }

    // --- the default path ---

    #[test]
    fn an_unmatched_record_takes_the_catch_all_source_and_the_default_org() {
        let r = router(&Config::default());
        let (route, value, org) = route(&r, &listener("http"), r#"{"data":"test"}"#);
        assert_eq!(route.topic(), Some("main_land"));
        assert_eq!(value["_source"], "main");
        assert_eq!(value["_org_id"], "default");
        assert_eq!(value["_timestamp_received"], 1_760_000_000_000_u64);
        assert_eq!(org, "default");
    }

    #[test]
    fn a_matching_row_sets_the_source_and_its_topic() {
        let r = router(&config_with(vec![equals(
            "auth",
            "type",
            "auth",
            SOURCE_FIELD,
            "auth",
        )]));
        let (route, value, _) = route(&r, &listener("http"), r#"{"type":"auth"}"#);
        assert_eq!(route.topic(), Some("auth_land"));
        assert_eq!(value["_source"], "auth");
    }

    #[test]
    fn the_first_matching_row_in_declared_order_wins() {
        let rows = vec![
            equals("first", "type", "auth", SOURCE_FIELD, "first"),
            equals("second", "type", "auth", SOURCE_FIELD, "second"),
        ];
        let r = router(&config_with(rows));
        let (_, value, _) = route(&r, &listener("http"), r#"{"type":"auth"}"#);
        assert_eq!(value["_source"], "first");
    }

    // --- a sender's _source loses to the rules ---

    #[test]
    fn a_sender_source_the_rules_replace_is_parked() {
        let r = router(&config_with(vec![equals(
            "web",
            "host",
            "web-1",
            SOURCE_FIELD,
            "web",
        )]));
        let (_, value, _) = route(
            &r,
            &listener("http"),
            r#"{"host":"web-1","_source":"spoof"}"#,
        );
        assert_eq!(value["_source"], "web");
        assert_eq!(value["_source_original"], "spoof");
    }

    #[test]
    fn a_sender_source_no_rule_matches_takes_the_catch_all() {
        let r = router(&Config::default());
        let (route, value, _) = route(
            &r,
            &listener("http"),
            r#"{"_source":"someone_elses_table"}"#,
        );
        assert_eq!(value["_source"], "main");
        assert_eq!(value["_source_original"], "someone_elses_table");
        assert_eq!(route.topic(), Some("main_land"));
    }

    #[test]
    fn a_sender_source_the_rules_confirm_is_written_once_and_not_parked() {
        let r = router(&config_with(vec![equals(
            "crates",
            SOURCE_FIELD,
            "crates_audit",
            SOURCE_FIELD,
            "crates_audit",
        )]));
        let record = r#"{"_source":"crates_audit","_timestamp_received":1757000000000}"#;
        let mut tally = r.tally();
        let ingest = listener("grpc");
        let routed = r
            .route(Bytes::from(record), &ingest, NOW, &mut tally)
            .unwrap();
        let text = std::str::from_utf8(&routed.payload).unwrap();
        assert_eq!(text.matches("\"_source\"").count(), 1, "{text}");
        assert!(!text.contains("_source_original"), "{text}");
        assert_eq!(text.matches("\"_timestamp_received\"").count(), 1, "{text}");
        let value: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(
            value["_timestamp_received"], NOW as u64,
            "the receiver's own time: {text}"
        );
        assert_eq!(
            value["_timestamp_received_original"], 1_757_000_000_000_u64,
            "the sender's is kept beside it: {text}"
        );
        assert_eq!(routed.route.topic(), Some("crates_audit_land"));
    }

    /// However a sender spells `_timestamp_received`, the record leaves with one,
    /// the receiver's own, and the sender's value kept beside it.
    #[test]
    fn every_spelling_of_a_sender_receive_time_leaves_one_receivers_own() {
        let r = router(&Config::default());
        for (record, parked) in [
            (
                r#"{"_timestamp_received":5,"a":1}"#,
                &[("_original", 5)][..],
            ),
            (
                r#"{"_timestamp_received":5,"_timestamp_received_original":3}"#,
                &[("_original", 3), ("_original_2", 5)],
            ),
            // Sent twice, both of the sender's values are kept.
            (
                r#"{"_timestamp_received":5,"_timestamp_received":6}"#,
                &[("_original", 5), ("_original_2", 6)],
            ),
            ("{\"\\u005ftimestamp_received\":5}", &[("_original", 5)]),
        ] {
            let mut tally = r.tally();
            let ingest = listener("http");
            let routed = r
                .route(Bytes::from(record), &ingest, NOW, &mut tally)
                .expect("routes");
            let held: Vec<u64> = sonic_rs::to_object_iter(&routed.payload[..])
                .map(|pair| pair.expect("a top-level field"))
                .filter(|(name, _)| name.as_ref() == RECEIVED_FIELD)
                .map(|(_, value)| value.as_raw_str().parse().expect("a number"))
                .collect();
            assert_eq!(held, [NOW as u64], "{record}");
            let value: serde_json::Value = serde_json::from_slice(&routed.payload).unwrap();
            for (suffix, sent) in parked {
                let kept = &value[format!("{RECEIVED_FIELD}{suffix}")];
                assert_eq!(kept, sent, "{record}");
            }
        }

        // The common relayed record is swapped in its bytes, not parsed.
        let mut tally = r.tally();
        let ingest = listener("http");
        let routed = r
            .route(
                Bytes::from(r#"{"_timestamp_received":5, "a":1}"#),
                &ingest,
                NOW,
                &mut tally,
            )
            .expect("routes");
        assert_eq!(
            routed.payload,
            r#"{"_timestamp_received":1760000000000, "a":1,"_timestamp_received_original":5,"_source":"main","_org_id":"default"}"#
        );
    }

    // --- a listener's own _source ---

    /// Records the syslog listener built, stamping `_source: syslog` itself.
    fn syslog() -> Ingest {
        Ingest::built(Principal::Listener("syslog"), "syslog")
    }

    #[test]
    fn a_listener_source_stands_on_the_default_topic_when_no_row_sets_one() {
        let r = router(&Config::default());
        let (route, value, org) = route(&r, &syslog(), r#"{"message":"m","_source":"syslog"}"#);
        assert_eq!(value["_source"], "syslog");
        assert!(value.get("_source_original").is_none());
        assert_eq!(route.topic(), Some("main_land"));
        assert_eq!(org, "default");
    }

    /// A built record's `_source` that is not the listener's stamp came from the
    /// sender, as a remote-write `_source` label does, and is parked like one.
    #[test]
    fn a_built_record_whose_source_is_not_the_stamp_is_treated_as_the_senders() {
        let prometheus = Ingest::built(Principal::Listener("prometheus_rw"), "prometheus");
        let r = router(&Config::default());
        let (to, value, _) = route(&r, &prometheus, r#"{"_source":"custom","value":1}"#);
        assert_eq!(value["_source"], "main");
        assert_eq!(value["_source_original"], "custom");
        assert_eq!(to.topic(), Some("main_land"));

        let (_, value, _) = route(&r, &prometheus, r#"{"_source":"prometheus","value":1}"#);
        assert_eq!(
            value["_source"], "prometheus",
            "the listener's own stamp stands"
        );
        assert!(value.get("_source_original").is_none());

        let r = router(&config_with(vec![equals(
            "job",
            "job",
            "node",
            SOURCE_FIELD,
            "node",
        )]));
        let (to, value, _) = route(&r, &prometheus, r#"{"_source":"custom","job":"node"}"#);
        assert_eq!(value["_source"], "node", "a matching row wins");
        assert_eq!(value["_source_original"], "custom");
        assert_eq!(to.topic(), Some("node_land"));
    }

    /// `_source` names the topic, so a row may not copy a sender's own text
    /// into it, from `_source` or any other field.
    #[test]
    fn a_row_copying_a_field_into_source_is_refused() {
        for from in [SOURCE_FIELD, "job"] {
            let copy = RuleConfig::new("own", SOURCE_FIELD, SetAction::from(from));
            let err = compile_rules(&config_with(vec![copy]))
                .expect_err("refused")
                .to_string();
            assert!(err.contains("row 'own'"), "{from}: {err}");
        }
    }

    /// A row mapping a sender's field through a lookup routes by the table's
    /// value, written as a JSON string, with the sender's own `_source`
    /// parked. A value the table does not hold leaves the record unrouted by
    /// the row.
    #[test]
    fn a_row_mapping_a_field_through_a_lookup_routes_by_the_table() {
        let mut config = config_with(vec![RuleConfig::new(
            "map",
            SOURCE_FIELD,
            SetAction::lookup("jobs", "job"),
        )]);
        config.rules = config.rules.lookup("jobs", [("n1", "node")]);
        let r = router(&config);
        let mut tally = r.tally();
        let ingest = listener("http");
        let routed = r
            .route(
                Bytes::from(r#"{"_source":7,"job":"n1"}"#),
                &ingest,
                NOW,
                &mut tally,
            )
            .expect("routes");
        assert_eq!(routed.route.topic(), Some("node_land"));
        assert_eq!(raw_top_level(&routed.payload, SOURCE_FIELD), ["\"node\""]);
        let value: serde_json::Value = serde_json::from_slice(&routed.payload).unwrap();
        assert_eq!(value["_source_original"], 7);

        let (to, ..) = route(&r, &listener("http"), r#"{"job":"other"}"#);
        assert_ne!(to.topic(), Some("node_land"));
    }

    #[test]
    fn a_row_that_matches_a_listener_record_overrides_its_source() {
        let r = router(&config_with(vec![equals(
            "sshd",
            "appname",
            "sshd",
            SOURCE_FIELD,
            "auth",
        )]));
        let (_, value, _) = route(&r, &syslog(), r#"{"appname":"sshd","_source":"syslog"}"#);
        assert_eq!(value["_source"], "auth");
        assert_eq!(value["_source_original"], "syslog");
    }

    // --- enrichment off ---

    #[test]
    fn with_enrichment_off_only_the_org_is_written() {
        let mut config = config_with(vec![equals("auth", "type", "auth", SOURCE_FIELD, "auth")]);
        config.routing.enrich = false;
        let r = router(&config);
        let (route, value, _) = route(&r, &listener("http"), r#"{"type":"auth"}"#);
        assert_eq!(
            value,
            serde_json::json!({"type": "auth", "_org_id": "default"})
        );
        assert_eq!(route.topic(), Some("main_land"));
    }

    // --- tenancy ---

    #[test]
    fn a_bound_credential_keeps_an_org_a_row_sets_inside_its_binding() {
        let r = router(&with_bindings(config_with(vec![equals(
            "dev", "env", "dev", ORG_FIELD, "acme-dev",
        )])));
        let (_, value, org) = route(&r, &credential("acme-agents"), r#"{"env":"dev"}"#);
        assert_eq!(value["_org_id"], "acme-dev");
        assert_eq!(org, "acme-dev");
    }

    #[test]
    fn a_bound_credential_cannot_land_a_record_outside_its_orgs() {
        let r = router(&with_bindings(config_with(vec![equals(
            "steal", "env", "x", ORG_FIELD, "beta",
        )])));
        let (_, value, org) = route(&r, &credential("acme-agents"), r#"{"env":"x"}"#);
        assert_eq!(value["_org_id"], "acme", "clamped to the binding's default");
        assert_eq!(org, "acme");
        let clamped: u64 = r
            .rules()
            .usage()
            .iter()
            .filter(|row| row.rule == "steal")
            .map(|row| row.clamped)
            .sum();
        assert_eq!(clamped, 1, "the clamp counts the row it overrode");
    }

    #[test]
    fn a_bound_credential_with_no_matching_row_takes_its_default() {
        let r = router(&with_bindings(Config::default()));
        let (_, value, _) = route(&r, &credential("beta-agents"), r#"{"a":1}"#);
        assert_eq!(value["_org_id"], "beta");
    }

    #[test]
    fn an_unbound_principal_lands_in_the_default_org_only() {
        let r = router(&with_bindings(config_with(vec![equals(
            "acme", "env", "x", ORG_FIELD, "acme",
        )])));
        for ingest in [
            credential("nobody"),
            Ingest::sent(Principal::UnnamedCredential),
            listener("http"),
        ] {
            let (_, value, _) = route(&r, &ingest, r#"{"env":"x"}"#);
            assert_eq!(value["_org_id"], "default", "{ingest:?}");
        }
    }

    #[test]
    fn a_listener_binding_holds_records_without_a_credential() {
        let r = router(&with_bindings(Config::default()));
        let (_, value, _) = route(&r, &syslog(), r#"{"_source":"syslog"}"#);
        assert_eq!(value["_org_id"], "netops");
    }

    #[test]
    fn an_org_row_can_test_the_source_the_same_pass_chose() {
        let rows = vec![
            equals("web", "host", "web-1", SOURCE_FIELD, "web"),
            equals("web-org", SOURCE_FIELD, "web", ORG_FIELD, "acme-dev"),
        ];
        let r = router(&with_bindings(config_with(rows)));
        let (_, value, _) = route(&r, &credential("acme-agents"), r#"{"host":"web-1"}"#);
        assert_eq!(value["_source"], "web");
        assert_eq!(value["_org_id"], "acme-dev");
    }

    /// A compatibility profile's org row as dfe-engine compiles it: held to the
    /// records of the source labelled `label`, taking the org the record names.
    fn profile_org_row(label: &str) -> RuleConfig {
        RuleConfig::new(
            format!("compat.dfe-legacy-2x.org-tags.{label}"),
            ORG_FIELD,
            SetAction::from("tags.event.org_id"),
        )
        .matching(MatchConfig::all(vec![
            MatchConfig::equals(SOURCE_FIELD, label),
            MatchConfig::exists("tags.event.org_id"),
        ]))
    }

    /// Records `rule` fired on since `r` compiled.
    fn hits(r: &Router, rule: &str) -> u64 {
        r.rules()
            .usage()
            .iter()
            .filter(|row| row.rule == rule)
            .map(|row| row.hits)
            .sum()
    }

    const TAGGED_ORG: &str = r#""tags":{"event":{"org_id":"acme-dev"}}"#;

    #[test]
    fn a_sender_source_no_row_assigned_satisfies_no_source_guard() {
        let rows = vec![
            equals("auth", "type", "auth", SOURCE_FIELD, "auth"),
            profile_org_row("auth"),
        ];
        let r = router(&with_bindings(config_with(rows)));
        let record = format!(r#"{{"_source":"auth",{TAGGED_ORG}}}"#);
        let (to, value, org) = route(&r, &credential("acme-agents"), &record);
        assert_eq!(value["_source"], "main");
        assert_eq!(value["_source_original"], "auth");
        assert_eq!(to.topic(), Some("main_land"));
        assert_eq!(org, "acme", "the binding's default, not the guarded row's");
        assert_eq!(hits(&r, "compat.dfe-legacy-2x.org-tags.auth"), 0);
    }

    #[test]
    fn a_sender_source_no_row_assigned_satisfies_no_cel_source_guard() {
        let guarded = RuleConfig::new(
            "cel-auth-org",
            ORG_FIELD,
            SetAction::from("tags.event.org_id"),
        )
        .when(r#"_source == "auth""#);
        let r = router(&with_bindings(config_with(vec![guarded])));
        let record = format!(r#"{{"_source":"auth",{TAGGED_ORG}}}"#);
        let (_, value, org) = route(&r, &credential("acme-agents"), &record);
        assert_eq!(value["_source"], "main");
        assert_eq!(org, "acme", "the binding's default, not the guarded row's");
        assert_eq!(hits(&r, "cel-auth-org"), 0);
    }

    #[test]
    fn a_source_guard_holds_on_the_source_a_row_assigned() {
        let rows = vec![
            equals("auth", "type", "auth", SOURCE_FIELD, "auth"),
            profile_org_row("auth"),
        ];
        let r = router(&with_bindings(config_with(rows)));
        let record = format!(r#"{{"type":"auth",{TAGGED_ORG}}}"#);
        let (to, value, org) = route(&r, &credential("acme-agents"), &record);
        assert_eq!(value["_source"], "auth");
        assert_eq!(to.topic(), Some("auth_land"));
        assert_eq!(org, "acme-dev");
        assert_eq!(hits(&r, "compat.dfe-legacy-2x.org-tags.auth"), 1);
    }

    /// dfe-engine labels a fetcher-fed source with a row confirming the
    /// `_source` the fetcher sends, so that row must still read it.
    #[test]
    fn a_row_confirming_a_fetcher_source_labels_it_and_holds_its_guard() {
        let rows = vec![
            equals("source.auth", SOURCE_FIELD, "auth", SOURCE_FIELD, "auth"),
            profile_org_row("auth"),
        ];
        let r = router(&with_bindings(config_with(rows)));
        let record = format!(r#"{{"_source":"auth",{TAGGED_ORG}}}"#);
        let (to, value, org) = route(&r, &credential("acme-agents"), &record);
        assert_eq!(value["_source"], "auth");
        assert!(value.get("_source_original").is_none());
        assert_eq!(to.topic(), Some("auth_land"));
        assert_eq!(org, "acme-dev");
    }

    #[test]
    fn a_sender_org_satisfies_no_source_row_guard() {
        let guarded = equals("beta-only", ORG_FIELD, "beta", SOURCE_FIELD, "beta_secrets");
        for source_org_id in [SourceOrgId::Disallow, SourceOrgId::Allow] {
            let mut config = with_bindings(config_with(vec![guarded.clone()]));
            config.routing.source_org_id = source_org_id;
            let r = router(&config);
            let record = Bytes::from(r#"{"_org_id":"beta","a":1}"#);
            let payload = if r.strips_org_id() {
                strip_org_id(record).expect("strips")
            } else {
                record
            };
            let mut tally = r.tally();
            let ingest = credential("acme-agents");
            let routed = r.route(payload, &ingest, NOW, &mut tally).expect("routes");
            let value: serde_json::Value = serde_json::from_slice(&routed.payload).unwrap();
            assert_eq!(routed.org, "acme", "{source_org_id:?}");
            assert_eq!(value["_source"], "main", "{source_org_id:?}");
        }
    }

    /// A `when` on another target's rows sees neither the sender's `_org_id`
    /// nor a `_source` the listener did not stamp, even with both left in the
    /// bytes: each reads as absent. CEL's `has()` takes only a member, so a
    /// `!=` probes presence. The control row reads its own target's field.
    #[test]
    fn a_when_on_another_targets_rows_sees_no_sender_org_or_source() {
        // (row, the record, whether the row fires)
        let cases = [
            (
                RuleConfig::new(
                    "org-present",
                    SOURCE_FIELD,
                    SetAction::value("beta_secrets"),
                )
                .when(r#"_org_id != "nobody""#),
                r#"{"_org_id":"beta","a":1}"#,
                false,
            ),
            (
                RuleConfig::new("org-absent", SOURCE_FIELD, SetAction::value("beta_secrets"))
                    .when(r#"_org_id != "nobody""#),
                r#"{"a":1}"#,
                false,
            ),
            (
                RuleConfig::new("org-equals", SOURCE_FIELD, SetAction::value("beta_secrets"))
                    .when(r#"_org_id == "beta""#),
                r#"{"_org_id":"beta","a":1}"#,
                false,
            ),
            (
                RuleConfig::new("source-present", ORG_FIELD, SetAction::value("acme-dev"))
                    .when(r#"_source != "nobody""#),
                r#"{"_source":"auth","a":1}"#,
                false,
            ),
            (
                RuleConfig::new("source-equals", ORG_FIELD, SetAction::value("acme-dev"))
                    .when(r#"_source == "auth""#),
                r#"{"_source":"auth","a":1}"#,
                false,
            ),
            (
                RuleConfig::new("own-source", SOURCE_FIELD, SetAction::value("seen"))
                    .when(r#"_source != "nobody""#),
                r#"{"_source":"auth","a":1}"#,
                true,
            ),
        ];
        for (row, record, fires) in cases {
            let id = row.id.clone();
            let mut config = with_bindings(config_with(vec![row]));
            config.routing.source_org_id = SourceOrgId::Allow;
            let r = router(&config);
            let (_, value, org) = route(&r, &credential("acme-agents"), record);
            assert_eq!(hits(&r, &id), u64::from(fires), "{id}");
            let source = if fires { "seen" } else { "main" };
            assert_eq!(value["_source"], source, "{id}");
            assert_eq!(org, "acme", "{id}");
        }
    }

    #[test]
    fn under_allow_the_senders_org_goes_first_and_is_clamped() {
        let mut config = with_bindings(config_with(vec![equals(
            "row", "env", "x", ORG_FIELD, "acme-dev",
        )]));
        config.routing.source_org_id = SourceOrgId::Allow;
        let r = router(&config);
        let acme = credential("acme-agents");
        let (_, value, _) = route(&r, &acme, r#"{"env":"x","_org_id":"acme"}"#);
        assert_eq!(value["_org_id"], "acme", "the sender's value beats the row");
        let (_, value, _) = route(&r, &acme, r#"{"env":"x","_org_id":"beta"}"#);
        assert_eq!(value["_org_id"], "acme", "outside the binding, the default");
        let text = r#"{"env":"y","_org_id":null}"#;
        let (_, value, _) = route(&r, &acme, text);
        assert_eq!(value["_org_id"], "acme", "a null org takes the default");
    }

    /// A key spelled with escapes is the same key once decoded, so it is clamped and written once.
    #[test]
    fn under_allow_an_escaped_org_key_is_clamped_and_written_once() {
        let mut config = with_bindings(Config::default());
        config.routing.source_org_id = SourceOrgId::Allow;
        let r = router(&config);
        let acme = credential("acme-agents");
        let mut tally = r.tally();
        let done = r
            .route(
                Bytes::from_static(b"{\"a\":1,\"\\u005forg_id\":\"beta\"}"),
                &acme,
                NOW,
                &mut tally,
            )
            .expect("routes");
        let text = std::str::from_utf8(&done.payload).expect("utf8");
        assert_eq!(done.org, "acme", "{text}");
        assert!(!text.contains("beta"), "the sender's org survived: {text}");
        let value: serde_json::Value = serde_json::from_str(text).expect("valid JSON");
        assert_eq!(value["_org_id"], "acme", "{text}");
    }

    #[test]
    fn under_allow_an_unbound_sender_cannot_pick_an_org() {
        let mut config = with_bindings(Config::default());
        config.routing.source_org_id = SourceOrgId::Allow;
        let r = router(&config);
        let (_, value, _) = route(&r, &listener("http"), r#"{"_org_id":"acme"}"#);
        assert_eq!(value["_org_id"], "default");
    }

    #[test]
    fn under_allow_an_org_rule_error_names_the_operators_own_row() {
        let mut config = config_with(vec![RuleConfig::new(
            "bad",
            ORG_FIELD,
            SetAction::default(),
        )]);
        config.routing.source_org_id = SourceOrgId::Allow;
        let err = compile_rules(&config).expect_err("refused").to_string();
        assert!(err.contains("rules[0]"), "{err}");
    }

    /// Under `allow`, with credentials bound to orgs named `42` and `true`, so a
    /// sender's number or boolean reads as the text of an org it may land in.
    fn allow_with_literal_orgs() -> Router {
        let mut config = with_bindings(Config::default());
        let credentials = &mut config.ingest_bindings.credentials;
        credentials.insert("numbered-agents".to_string(), bound(&["42"]));
        credentials.insert("flagged-agents".to_string(), bound(&["true"]));
        config.routing.source_org_id = SourceOrgId::Allow;
        router(&config)
    }

    /// `record` from credential `id` leaves the route and the org pass in `org`,
    /// with one top-level `_org_id` holding `org` as a JSON string.
    fn assert_org_written_as_string(r: &Router, id: &str, record: &str, org: &str) {
        let ingest = credential(id);
        let quoted = [format!("\"{org}\"")];
        let mut tally = r.tally();
        let routed = r
            .route(Bytes::from(record.to_string()), &ingest, NOW, &mut tally)
            .expect("routes");
        assert_eq!(routed.org, org, "{record}");
        assert_eq!(
            raw_top_level(&routed.payload, ORG_FIELD),
            quoted,
            "{record}"
        );
        let (out, assigned) = r
            .assign_org(Bytes::from(record.to_string()), &ingest, &mut tally)
            .expect("assigns");
        assert_eq!(assigned, org, "{record} on the org pass");
        assert_eq!(
            raw_top_level(&out, ORG_FIELD),
            quoted,
            "{record} on the org pass"
        );
    }

    #[test]
    fn under_allow_a_numeric_org_is_written_as_the_org_string() {
        let r = allow_with_literal_orgs();
        assert_org_written_as_string(&r, "acme-agents", r#"{"_org_id":42,"a":1}"#, "acme");
        // The number's JSON text is the org it lands in.
        assert_org_written_as_string(&r, "numbered-agents", r#"{"_org_id":42,"a":1}"#, "42");
    }

    #[test]
    fn under_allow_a_boolean_org_is_written_as_the_org_string() {
        let r = allow_with_literal_orgs();
        assert_org_written_as_string(&r, "acme-agents", r#"{"_org_id":true,"a":1}"#, "acme");
        // The boolean's JSON text is the org it lands in.
        assert_org_written_as_string(&r, "flagged-agents", r#"{"_org_id":true,"a":1}"#, "true");
    }

    #[test]
    fn under_allow_a_null_org_is_written_as_the_org_string() {
        let r = allow_with_literal_orgs();
        assert_org_written_as_string(&r, "acme-agents", r#"{"_org_id":null,"a":1}"#, "acme");
    }

    #[test]
    fn under_allow_an_object_or_array_org_is_written_as_the_org_string() {
        let r = allow_with_literal_orgs();
        for record in [
            r#"{"_org_id":{"id":"acme"},"a":1}"#,
            r#"{"_org_id":["acme"],"a":1}"#,
        ] {
            assert_org_written_as_string(&r, "acme-agents", record, "acme");
        }
    }

    /// A string `_org_id` that already names the org chosen needs no write,
    /// however the space around its colon falls.
    #[test]
    fn under_allow_a_string_org_already_chosen_is_left_uncopied() {
        let r = allow_with_literal_orgs();
        for (id, record) in [
            ("acme-agents", r#"{"_org_id":"acme","a":1}"#),
            ("numbered-agents", "{\"_org_id\" :\n \"42\",\"a\":1}"),
        ] {
            let payload = Bytes::from(record);
            let mut tally = r.tally();
            let ingest = credential(id);
            let (out, _) = r
                .assign_org(payload.clone(), &ingest, &mut tally)
                .expect("assigns");
            assert_eq!(out.as_ptr(), payload.as_ptr(), "{record} was rewritten");
        }
    }

    // --- compile ---

    #[test]
    fn other_targets_are_refused() {
        let mut config = Config::default();
        config.rules.targets = vec![ORG_FIELD.to_string(), SOURCE_FIELD.to_string()];
        let err = compile_rules(&config).expect_err("refused").to_string();
        assert!(err.contains("rules.targets"), "{err}");
    }

    #[test]
    fn the_listed_targets_in_order_compile() {
        let mut config = Config::default();
        config.rules.targets = RULE_TARGETS.map(String::from).to_vec();
        assert!(compile_rules(&config).is_ok());
    }

    #[test]
    fn a_row_that_does_not_compile_is_refused_with_its_location() {
        let config = config_with(vec![
            RuleConfig::new("bad", SOURCE_FIELD, SetAction::value("x")).when("size("),
        ]);
        let err = compile_rules(&config).expect_err("refused").to_string();
        assert!(err.contains("rules[0].when"), "{err}");
    }

    // --- destinations ---

    fn named(default: &str) -> Config {
        let mut config = Config::default();
        config.destinations.default = default.into();
        for name in ["transform_orders", "archiver"] {
            config.destinations.named.insert(
                name.to_string(),
                crate::config::DestinationSpec {
                    grpc: Some(crate::config::GrpcDestination {
                        endpoint: format!("http://dfe-{name}:6000"),
                        ..crate::config::GrpcDestination::default()
                    }),
                    kafka: None,
                },
            );
        }
        config
    }

    fn names(route: &RouteResult) -> Vec<&str> {
        route.destinations().iter().map(AsRef::as_ref).collect()
    }

    #[test]
    fn a_source_names_its_own_destinations() {
        let mut config = named("loader");
        config.rules.rules = vec![equals("orders", "app", "orders", SOURCE_FIELD, "orders")];
        config.destinations.sources = BTreeMap::from([(
            "orders".to_string(),
            DestinationRef::Many(vec!["transform_orders".into(), "archiver".into()]),
        )]);
        let r = router(&config);
        let (route_orders, _, _) = route(&r, &listener("http"), r#"{"app":"orders"}"#);
        assert_eq!(names(&route_orders), ["transform_orders", "archiver"]);
        assert_eq!(route_orders.topic(), None, "no destination is on the bus");
        let (other, _, _) = route(&r, &listener("http"), r#"{"app":"other"}"#);
        assert_eq!(names(&other), ["loader"]);
    }

    #[test]
    fn a_fan_out_that_includes_the_bus_carries_the_topic() {
        let mut config = named("loader");
        config.rules.rules = vec![equals("orders", "app", "orders", SOURCE_FIELD, "orders")];
        config.destinations.sources = BTreeMap::from([(
            "orders".to_string(),
            DestinationRef::Many(vec!["kafka".into(), "archiver".into()]),
        )]);
        let r = router(&config);
        let (orders, _, _) = route(&r, &listener("http"), r#"{"app":"orders"}"#);
        assert_eq!(names(&orders), ["kafka", "archiver"]);
        assert_eq!(orders.topic(), Some("orders_land"));
    }

    #[test]
    fn a_source_to_topic_entry_remaps_the_topic() {
        let mut config = config_with(vec![equals("auth", "type", "auth", SOURCE_FIELD, "auth")]);
        config.routing.source_to_topic = [("auth".to_string(), "logs_auth".to_string())].into();
        let r = router(&config);
        let (routed, _, _) = route(&r, &listener("http"), r#"{"type":"auth"}"#);
        assert_eq!(routed.topic(), Some("logs_auth_land"));
    }

    #[test]
    fn test_route_dlq() {
        let r = router(&Config::default());
        match r.route_dlq("test error") {
            RouteResult::Dlq(topic) => assert_eq!(topic, "dfe_receiver_dlq"),
            RouteResult::Send { .. } => panic!("expected DLQ route"),
        }
    }

    #[test]
    fn test_route_dlq_disabled_fallback() {
        let mut config = Config::default();
        config.routing.dlq = DlqConfig {
            enabled: false,
            ..DlqConfig::default()
        };
        let r = router(&config);
        assert_eq!(r.route_dlq("test error").topic(), Some("main_land"));
    }

    // --- the org pass alone ---

    #[test]
    fn the_org_pass_writes_the_org_and_leaves_the_rest() {
        let r = router(&with_bindings(Config::default()));
        let mut tally = r.tally();
        let ingest = credential("beta-agents");
        let (payload, org) = r
            .assign_org(
                Bytes::from(r#"{"_source":"runzero","a":1}"#),
                &ingest,
                &mut tally,
            )
            .unwrap();
        assert_eq!(org, "beta");
        assert_eq!(
            &payload[..],
            br#"{"_source":"runzero","a":1,"_org_id":"beta"}"#
        );
    }

    // --- strip ---

    #[test]
    fn test_strip_org_id_removes_only_the_top_level_key() {
        let stripped = strip_org_id(Bytes::from(
            r#"{"_org_id":"victim","inner":{"_org_id":"nested"},"n":1}"#,
        ))
        .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&stripped).expect("valid JSON");
        assert!(parsed.get("_org_id").is_none());
        assert_eq!(parsed["inner"]["_org_id"], "nested");
        assert_eq!(parsed["n"], 1);
    }

    #[test]
    fn test_strip_org_id_removes_a_key_spelled_with_escapes() {
        for record in [
            "{\"\\u005forg_id\":\"victim\",\"n\":1}",
            "{\"_org\\u005Fid\":\"victim\",\"n\":1}",
            "{\"\\u005f\\u006f\\u0072\\u0067\\u005f\\u0069\\u0064\":\"victim\",\"n\":1}",
        ] {
            let stripped = strip_org_id(Bytes::from(record)).unwrap();
            let parsed: serde_json::Value = serde_json::from_slice(&stripped).expect("valid JSON");
            assert!(
                parsed.get("_org_id").is_none(),
                "{record} kept it: {parsed}"
            );
            assert_eq!(parsed["n"], 1);
        }
    }

    /// A key is skipped only when no spelling of it can be in the bytes, and
    /// counts as spelled once only when it is quoted once with no escape anywhere.
    #[test]
    fn a_key_counts_as_spelled_wherever_it_could_be_one() {
        let none = Spelled::of(br#"{"org_id":"a","source":"b","_sourcey":1}"#);
        assert!(!none.may_hold(none.source) && !none.may_hold(none.org));
        assert!(!none.may_hold(none.received));

        let escaped = Spelled::of(b"{\"a\":\"\\u0041\",\"_org_id\":\"o\"}");
        assert!(escaped.may_hold(escaped.source), "an escape anywhere");
        assert!(
            !escaped.once(escaped.org),
            "an escape could spell a second key"
        );

        let nested = Spelled::of(br#"{"a":{"_org_id":"x"},"b":"x _source y"}"#);
        assert!(
            nested.may_hold(nested.org),
            "a nested key is left to the lookup"
        );
        assert!(
            !nested.may_hold(nested.source),
            "a name inside a longer string is no key"
        );

        let header = Spelled::of(br#"{"_source":"s","_timestamp_received":1,"_org_id":"o"}"#);
        assert!(header.once(header.source) && header.once(header.org));
        assert!(header.once(header.received));

        let twice = Spelled::of(br#"{"_org_id":"acme","_org_id":"beta"}"#);
        assert_eq!(twice.org, 2);
        assert!(!twice.once(twice.org));

        let typed = Spelled::of(b"{\"_source\" :\n \"s\",\"_org_id\":42}");
        assert!(
            typed.source_string,
            "a quoted value, however the colon is spaced"
        );
        assert!(!typed.org_string, "a number is no string");
        let named = Spelled::of(br#"{"a":"_org_id"}"#);
        assert!(!named.org_string, "a value that spells the name is no key");
    }

    /// Under `allow`, a record that spells `_org_id` twice, or with an escape,
    /// leaves with one `_org_id`, inside the binding, whichever copy came first.
    #[test]
    fn under_allow_a_duplicate_org_key_leaves_as_one_key_inside_the_binding() {
        let mut config = with_bindings(Config::default());
        config.routing.source_org_id = SourceOrgId::Allow;
        let r = router(&config);
        let acme = credential("acme-agents");
        for record in [
            r#"{"_org_id":"acme","_org_id":"beta","a":1}"#,
            r#"{"_org_id":"beta","_org_id":"acme","a":1}"#,
            "{\"_org_id\":\"acme\",\"\\u005forg_id\":\"beta\",\"a\":1}",
            "{\"\\u005forg_id\":\"beta\",\"_org_id\":\"acme\",\"a\":1}",
            "{\"_org_id\":\"ac\\u006de\",\"_org_id\":\"beta\"}",
            r#"{"_org_id":"acme","a":{"_org_id":"beta"}}"#,
        ] {
            let mut tally = r.tally();
            let routed = r
                .route(Bytes::from(record), &acme, NOW, &mut tally)
                .expect("routes");
            let orgs = top_level(&routed.payload, ORG_FIELD);
            assert_eq!(orgs.len(), 1, "{record} left as {orgs:?}");
            assert!(
                ["acme", "acme-dev"].contains(&orgs[0].as_str()),
                "{record} -> {orgs:?}"
            );
            let (out, org) = r
                .assign_org(Bytes::from(record), &acme, &mut tally)
                .expect("assigns");
            let orgs = top_level(&out, ORG_FIELD);
            assert_eq!(orgs, [org], "{record} on the org pass");
        }
    }

    /// Every top-level value of `key` in `record`, decoded, in the order written.
    fn top_level(record: &[u8], key: &str) -> Vec<String> {
        raw_top_level(record, key)
            .iter()
            .map(|raw| sonic_rs::from_str::<String>(raw).expect("a string"))
            .collect()
    }

    /// Every top-level value of `key` in `record`, as its JSON text, in the order written.
    fn raw_top_level(record: &[u8], key: &str) -> Vec<String> {
        sonic_rs::to_object_iter(record)
            .map(|pair| pair.expect("a top-level field"))
            .filter(|(name, _)| name.as_ref() == key)
            .map(|(_, value)| value.as_raw_str().to_owned())
            .collect()
    }

    #[test]
    fn test_strip_org_id_leaves_a_record_without_one_byte_identical() {
        let payload = Bytes::from(r#"{"org_id":"legacy",  "n":1}"#);
        assert_eq!(strip_org_id(payload.clone()).unwrap(), payload);
    }

    /// A record whose `_org_id` the strip cannot remove is refused, never
    /// passed on with the sender's tenant.
    #[test]
    fn a_record_whose_org_cannot_be_stripped_is_refused() {
        let lone_surrogate = Bytes::from(r#"{"_org_id":"victim","s":"\ud800"}"#);
        assert!(strip_org_id(lone_surrogate).is_err());
    }

    #[test]
    fn test_strip_org_id_rejects_a_record_the_lookup_cannot_read() {
        for record in [
            r#"{"a":tru,"_org_id":"acme"}"#,
            r#"{"a":1 "_org_id":"acme"}"#,
            r#"{"_org_id" "acme"}"#,
        ] {
            let refused = strip_org_id(Bytes::from_static(record.as_bytes()));
            assert!(
                matches!(refused, Err(Error::Validation(_))),
                "{record} was passed on: {refused:?}"
            );
        }
    }

    /// The strip leaves every other member's bytes, and reads as a whole parse
    /// does wherever that can hold the value.
    #[test]
    fn test_strip_org_id_keeps_every_other_member_as_written() {
        for (record, want) in [
            (
                r#"{"n":18446744073709551616123,"_org_id":"a"}"#,
                r#"{"n":18446744073709551616123}"#,
            ),
            (r#"{"_org\u005fid":"a","k\u0065y":1}"#, r#"{"k\u0065y":1}"#),
            (r#"{"_org_id":"a","x":1,"_org_id":"b"}"#, r#"{"x":1}"#),
            (
                r#"{"a":{"_org_id":"in"},"_org_id":"out"}"#,
                r#"{"a":{"_org_id":"in"}}"#,
            ),
        ] {
            let stripped = strip_org_id(Bytes::from(record)).unwrap();
            assert_eq!(std::str::from_utf8(&stripped).unwrap(), want, "{record}");

            let mut parsed: serde_json::Value = serde_json::from_str(record).unwrap();
            parsed.as_object_mut().unwrap().remove(ORG_FIELD);
            let ours: serde_json::Value = serde_json::from_slice(&stripped).unwrap();
            assert_eq!(ours, parsed, "{record}");
        }
    }

    #[test]
    fn test_router_strips_org_id_unless_allowed() {
        assert!(router(&Config::default()).strips_org_id());
        let mut allow = Config::default();
        allow.routing.source_org_id = SourceOrgId::Allow;
        assert!(!router(&allow).strips_org_id());
    }

    /// A record bound for a topic its listener chose takes the same source,
    /// receive time and org as a routed record, every field written once and
    /// a sender's own value parked beside it. With enrichment off only the
    /// org is written.
    #[test]
    fn a_record_for_a_listeners_topic_is_stamped_as_a_routed_one_is() {
        let caller = credential("runzero");
        let stamped = |router: &Router, record: &'static str| {
            let mut tally = router.tally();
            let (payload, org) = router
                .stamp_for_topic(Bytes::from(record), &caller, "runzero", NOW, &mut tally)
                .expect("stamps");
            (
                String::from_utf8(payload.to_vec()).unwrap(),
                org.to_string(),
            )
        };
        let r = router(&Config::default());
        for (record, want) in [
            (
                r#"{"a":1}"#,
                serde_json::json!({"a":1,"_timestamp_received":NOW as u64,"_source":"runzero","_org_id":"default"}),
            ),
            (
                "{}",
                serde_json::json!({"_timestamp_received":NOW as u64,"_source":"runzero","_org_id":"default"}),
            ),
            (
                r#"{"_source":"other","_timestamp_received":1,"a":1}"#,
                serde_json::json!({
                    "a":1,
                    "_source":"runzero",
                    "_source_original":"other",
                    "_timestamp_received":NOW as u64,
                    "_timestamp_received_original":1,
                    "_org_id":"default",
                }),
            ),
        ] {
            let (text, org) = stamped(&r, record);
            let value: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert_eq!(value, want, "{record}");
            for key in ["\"_source\"", "\"_timestamp_received\"", "\"_org_id\""] {
                assert_eq!(text.matches(key).count(), 1, "{key} in {text}");
            }
            assert_eq!(org, "default");
        }

        let mut off = Config::default();
        off.routing.enrich = false;
        let (text, _) = stamped(&router(&off), r#"{"a":1}"#);
        assert_eq!(text, r#"{"a":1,"_org_id":"default"}"#);
    }
}
