// Project:   dfe-receiver
// File:      src/tenancy.rs
// Purpose:   Ingest principals and the orgs each may land records in
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Who sent a record, and which orgs its records may land in.
//!
//! Every batch reaches the pipeline with a [`Principal`]: the credential that
//! authenticated it, or the listener it arrived on when it carried none.
//! `ingest_bindings` binds credential ids and listeners to orgs, and the
//! routing clamp holds each record's `_org_id` to its principal's
//! [`Binding`]. A principal with no binding may assign the deployment's
//! default org alone.

use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};

use crate::buffer::rejects::Keep;
use crate::config::{IngestBindingsConfig, OrgBinding};
use crate::relay::origin::Claim;
use crate::relay::site::Site;

/// A listener a binding can name.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Listener {
    Http,
    Grpc,
    Otlp,
    SplunkHec,
    PrometheusRw,
    Syslog,
    Fluent,
    Lumberjack,
    Gelf,
    OneWayUdp,
    KafkaIn,
    Netflow,
    Sflow,
}

impl Listener {
    /// The transport label its records count under, the name a config binds it by.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Grpc => "grpc",
            Self::Otlp => "otlp",
            Self::SplunkHec => "splunk_hec",
            Self::PrometheusRw => "prometheus_rw",
            Self::Syslog => "syslog",
            Self::Fluent => "fluent",
            Self::Lumberjack => "lumberjack",
            Self::Gelf => "gelf",
            Self::OneWayUdp => "one_way_udp",
            Self::KafkaIn => "kafka_in",
            Self::Netflow => "netflow",
            Self::Sflow => "sflow",
        }
    }
}

/// Longest credential id.
const MAX_CREDENTIAL_ID_LEN: usize = 128;

/// Who sent a batch of records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Principal {
    /// A credential with this id authenticated the request.
    Credential(Arc<str>),
    /// A credential with no id authenticated the request: a bearer token
    /// listed without one, or an accepted header value.
    UnnamedCredential,
    /// The request carried no credential the receiver can name, so the
    /// listener it arrived on stands for its sender.
    Listener(&'static str),
}

/// Where a batch came from, as routing reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ingest {
    principal: Principal,
    stamp: Option<&'static str>,
    hears_refusals: bool,
    one_answer: bool,
    pinned: Option<Binding>,
    reached_ms: Option<u64>,
    claims: Vec<Claim>,
}

impl Ingest {
    /// Records their sender wrote, from `principal`.
    #[must_use]
    pub fn sent(principal: Principal) -> Self {
        Self {
            principal,
            stamp: None,
            hears_refusals: true,
            one_answer: false,
            pinned: None,
            reached_ms: None,
            claims: Vec::new(),
        }
    }

    /// A relay's block, which reached the receiver at `reached_ms`. Its one
    /// answer is the number of records stored, so none is refused by itself.
    #[must_use]
    pub fn relayed(principal: Principal, reached_ms: u64) -> Self {
        Self {
            reached_ms: Some(reached_ms),
            ..Self::sent(principal).with_one_answer()
        }
    }

    /// The same with what each record says of the site it came from, in the
    /// block's order.
    #[must_use]
    pub(crate) fn claiming(self, claims: Vec<Claim>) -> Self {
        Self { claims, ..self }
    }

    /// What the record at `record` says of the site it came from.
    pub(crate) fn claim(&self, record: usize) -> &Claim {
        static OWN: Claim = Claim::Own;
        self.claims.get(record).unwrap_or(&OWN)
    }

    /// When a relay's block reached the receiver, `None` for any other batch.
    #[must_use]
    pub fn reached_ms(&self) -> Option<u64> {
        self.reached_ms
    }

    /// Records the listener built from its wire protocol, stamping `_source`
    /// `stamp` itself. That `_source` stands when no rule sets one. Any other
    /// value the record carries came from the sender, and is treated as one.
    #[must_use]
    pub fn built(principal: Principal, stamp: &'static str) -> Self {
        Self {
            principal,
            stamp: Some(stamp),
            hears_refusals: true,
            one_answer: false,
            pinned: None,
            reached_ms: None,
            claims: Vec::new(),
        }
    }

    /// The same for a protocol that can't tell its sender a record is refused.
    /// The dead letter of a record too big to keep whole then keeps its start.
    #[must_use]
    pub fn without_refusals(self) -> Self {
        Self {
            hears_refusals: false,
            ..self
        }
    }

    /// The same for a protocol whose one answer covers every record of a
    /// request. A record refused for good beside one that was taken is
    /// dead-lettered, because a refusal would have the sender resend both.
    #[must_use]
    pub fn with_one_answer(self) -> Self {
        Self {
            one_answer: true,
            ..self
        }
    }

    /// The same held to `binding`, whatever a reload binds its principal to.
    #[must_use]
    pub(crate) fn held_to(self, binding: Binding) -> Self {
        Self {
            pinned: Some(binding),
            ..self
        }
    }

    /// The binding [`held_to`](Self::held_to) gave it.
    pub(crate) fn pinned(&self) -> Option<&Binding> {
        self.pinned.as_ref()
    }

    /// Whether one answer covers every record of a request.
    #[must_use]
    pub fn has_one_answer(&self) -> bool {
        self.one_answer
    }

    /// Whether the sender can be told a record is refused for good.
    #[must_use]
    pub fn hears_refusals(&self) -> bool {
        self.hears_refusals
    }

    /// How much of a refused record its dead letter has to hold. A source that
    /// hears one answer and no refusal, as a Kafka topic does, keeps the record.
    pub(crate) fn keep(&self) -> Keep {
        match (self.hears_refusals, self.one_answer) {
            (true, _) => Keep::Whole,
            (false, false) => Keep::Start,
            (false, true) => Keep::Held,
        }
    }

    /// Who sent the batch.
    #[must_use]
    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    /// The `_source` the listener stamps on the records it builds.
    #[must_use]
    pub fn listener_stamp(&self) -> Option<&'static str> {
        self.stamp
    }
}

/// The orgs one principal's records may land in, and the org they take otherwise.
/// A clone shares them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    orgs: Arc<FxHashSet<String>>,
    default_org: Arc<str>,
}

impl Binding {
    fn new(orgs: impl IntoIterator<Item = String>, default_org: String) -> Self {
        let mut orgs: FxHashSet<String> = orgs.into_iter().collect();
        orgs.insert(default_org.clone());
        Self {
            orgs: Arc::new(orgs),
            default_org: default_org.into(),
        }
    }

    /// The orgs a record may land in, the default included.
    #[must_use]
    pub fn orgs(&self) -> &FxHashSet<String> {
        &self.orgs
    }

    /// The org a record takes when no rule picks one it may land in.
    #[must_use]
    pub fn default_org(&self) -> &str {
        &self.default_org
    }

    /// `name` as the binding holds it, `None` when it is not one of its orgs.
    #[must_use]
    pub fn org(&self, name: &str) -> Option<&str> {
        self.orgs.get(name).map(String::as_str)
    }
}

/// Every principal's binding, resolved once per config.
#[derive(Debug, Clone)]
pub struct Bindings {
    credentials: FxHashMap<Box<str>, Binding>,
    listeners: FxHashMap<Box<str>, Binding>,
    /// The sites of relay credentials, which are in no other map here.
    sites: FxHashMap<Box<str>, Site>,
    unbound: Binding,
}

impl Bindings {
    /// The bindings `config` declares. A principal it does not bind may assign
    /// `default_org_id` alone. [`validate`] has refused a config that does not bind.
    #[must_use]
    pub fn new(config: &IngestBindingsConfig, default_org_id: &str) -> Self {
        let build = |binding: &OrgBinding| {
            let default_org = binding
                .default_org
                .clone()
                .or_else(|| binding.orgs.first().cloned())
                .unwrap_or_else(|| default_org_id.to_string());
            Binding::new(binding.orgs.iter().cloned(), default_org)
        };
        let credentials: FxHashMap<Box<str>, Binding> = config
            .credentials
            .iter()
            .filter(|(_, binding)| binding.relay.is_none())
            .map(|(id, binding)| (Box::from(id.as_str()), build(binding)))
            .collect();
        let sites = config
            .credentials
            .iter()
            .filter_map(|(id, binding)| {
                Some((Box::from(id.as_str()), Site::new(binding.relay.as_ref()?)))
            })
            .collect();
        let listeners: FxHashMap<Box<str>, Binding> = config
            .listeners
            .iter()
            .map(|(listener, binding)| (Box::from(listener.label()), build(binding)))
            .collect();
        let unbound = Binding::new([], default_org_id.to_string());
        Self {
            credentials,
            listeners,
            sites,
            unbound,
        }
    }

    /// The binding `principal`'s records are held to.
    #[must_use]
    pub fn resolve(&self, principal: &Principal) -> &Binding {
        let bound = match principal {
            Principal::Credential(id) => self.credentials.get(id.as_ref()),
            Principal::Listener(name) => self.listeners.get(*name),
            Principal::UnnamedCredential => None,
        };
        bound.unwrap_or(&self.unbound)
    }

    /// Whether a binding of its own holds `principal`'s records.
    #[must_use]
    pub fn binds(&self, principal: &Principal) -> bool {
        !std::ptr::eq(self.resolve(principal), &raw const self.unbound)
    }

    /// The site `principal` names, where it is a relay's credential.
    #[must_use]
    pub fn site(&self, principal: &Principal) -> Option<&Site> {
        match principal {
            Principal::Credential(id) => self.site_named(id),
            Principal::Listener(_) | Principal::UnnamedCredential => None,
        }
    }

    /// The site whose credential is `id`.
    #[must_use]
    pub fn site_named(&self, id: &str) -> Option<&Site> {
        self.sites.get(id)
    }
}

/// Whether `id` can name a credential: 1 to 128 letters, digits, `.`, `_` or
/// `-`, starting with a letter or digit. A `:` would split a token entry.
#[must_use]
pub fn is_credential_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_CREDENTIAL_ID_LEN
        && id.starts_with(|c: char| c.is_ascii_alphanumeric())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Refuse bindings that would not hold records where they read as holding them.
///
/// # Errors
///
/// A message naming the first binding with no org, an empty org, a default
/// outside its orgs, or a malformed credential id.
pub fn validate(config: &IngestBindingsConfig) -> Result<(), String> {
    for (id, binding) in &config.credentials {
        if !is_credential_id(id) {
            return Err(format!(
                "ingest_bindings.credentials.{id}: a credential id is 1 to \
                 {MAX_CREDENTIAL_ID_LEN} letters, digits, '.', '_' or '-', starting with a \
                 letter or digit"
            ));
        }
        // A relay's own checks are in `crate::relay`.
        if binding.relay.is_none() {
            validate_binding(&format!("ingest_bindings.credentials.{id}"), binding)?;
        }
    }
    for (listener, binding) in &config.listeners {
        if binding.relay.is_none() {
            validate_binding(
                &format!("ingest_bindings.listeners.{}", listener.label()),
                binding,
            )?;
        }
    }
    Ok(())
}

fn validate_binding(scope: &str, binding: &OrgBinding) -> Result<(), String> {
    if binding.orgs.is_empty() {
        return Err(format!(
            "{scope}.orgs is empty; a binding names the orgs its records may land in"
        ));
    }
    if binding.orgs.iter().any(String::is_empty) {
        return Err(format!("{scope}.orgs holds an empty org id"));
    }
    if let Some(default_org) = &binding.default_org
        && !binding.orgs.contains(default_org)
    {
        return Err(format!(
            "{scope}.default_org '{default_org}' is not one of {scope}.orgs"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn binding(orgs: &[&str], default_org: Option<&str>) -> OrgBinding {
        OrgBinding {
            orgs: orgs.iter().map(ToString::to_string).collect(),
            default_org: default_org.map(ToString::to_string),
            relay: None,
        }
    }

    fn config() -> IngestBindingsConfig {
        IngestBindingsConfig {
            credentials: BTreeMap::from([
                (
                    "acme-agents".to_string(),
                    binding(&["acme", "acme-dev"], None),
                ),
                ("beta".to_string(), binding(&["beta"], Some("beta"))),
            ]),
            listeners: BTreeMap::from([(Listener::Syslog, binding(&["netops"], None))]),
        }
    }

    #[test]
    fn a_bound_credential_holds_its_orgs_and_takes_the_first_as_default() {
        let bindings = Bindings::new(&config(), "default");
        let bound = bindings.resolve(&Principal::Credential(Arc::from("acme-agents")));
        assert_eq!(bound.default_org(), "acme");
        assert!(bound.orgs().contains("acme-dev"));
        assert!(!bound.orgs().contains("default"));
    }

    #[test]
    fn an_unbound_principal_may_assign_the_default_org_alone() {
        let bindings = Bindings::new(&config(), "default");
        for principal in [
            Principal::Credential(Arc::from("nobody")),
            Principal::UnnamedCredential,
            Principal::Listener("http"),
        ] {
            let unbound = bindings.resolve(&principal);
            assert_eq!(unbound.default_org(), "default", "{principal:?}");
            assert_eq!(unbound.orgs().len(), 1, "{principal:?}");
        }
    }

    #[test]
    fn a_listener_binding_covers_its_listener_only() {
        let bindings = Bindings::new(&config(), "default");
        assert_eq!(
            bindings
                .resolve(&Principal::Listener("syslog"))
                .default_org(),
            "netops"
        );
        assert_eq!(
            bindings
                .resolve(&Principal::Listener("fluent"))
                .default_org(),
            "default"
        );
    }

    #[test]
    fn a_binding_names_its_own_orgs_alone() {
        let bindings = Bindings::new(&config(), "default");
        let bound = bindings.resolve(&Principal::Credential(Arc::from("acme-agents")));
        for org in ["acme", "acme-dev"] {
            assert_eq!(bound.org(org), Some(org));
        }
        for org in ["beta", "netops", "default", "victim"] {
            assert_eq!(bound.org(org), None);
        }
    }

    #[test]
    fn a_binding_that_does_not_bind_is_refused() {
        let refused = [
            ("acme", binding(&[], None)),
            ("acme", binding(&["acme", ""], None)),
            ("acme", binding(&["acme"], Some("beta"))),
            ("acme:prod", binding(&["acme"], None)),
            ("-acme", binding(&["acme"], None)),
        ];
        for (id, bad) in refused {
            let mut config = IngestBindingsConfig::default();
            config.credentials.insert(id.to_string(), bad);
            assert!(validate(&config).is_err(), "credentials.{id} was accepted");
        }
        let mut config = IngestBindingsConfig::default();
        config
            .listeners
            .insert(Listener::Syslog, binding(&[], None));
        assert!(validate(&config).is_err(), "an empty listener binding");
        assert!(validate(&self::config()).is_ok());
    }

    /// The name a config binds a listener by is the label its records count under.
    #[test]
    fn every_listener_is_bound_by_its_label() {
        for label in [
            "http",
            "grpc",
            "otlp",
            "splunk_hec",
            "prometheus_rw",
            "syslog",
            "fluent",
            "lumberjack",
            "gelf",
            "one_way_udp",
            "kafka_in",
            "netflow",
            "sflow",
        ] {
            let listener: Listener = serde_json::from_value(label.into()).expect(label);
            assert_eq!(listener.label(), label);
        }
    }
}
