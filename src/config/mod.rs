// Project:   dfe-receiver
// File:      src/config/mod.rs
// Purpose:   Configuration loading and validation
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Configuration management using scalo's 7-layer cascade.
//!
//! Priority (highest to lowest):
//! 1. CLI arguments
//! 2. Environment variables (DFE_RECEIVER_*)
//! 3. `./.env` in the working directory, never a parent's, when no `--config`
//!    is given
//! 4. settings.{env}.yaml
//! 5. settings.yaml
//! 6. defaults.yaml
//! 7. Hard-coded defaults

pub mod autoparse;
mod kafka_in;
mod one_way_udp;
pub mod raw_capture;
mod relay;
mod shared;
pub mod utc_offset;
pub mod wec;

pub use autoparse::AutoparseConfig;
pub use kafka_in::KafkaInConfig;
pub use one_way_udp::OneWayUdpConfig;
pub use raw_capture::{OversizePolicy, RawCapture, RawCaptureConfig};
#[cfg(feature = "otlp")]
pub(crate) use relay::Remote;
pub use relay::{RelayConfig, RelayFiles};
#[cfg(feature = "otlp")]
pub use relay::{RelayHttp, RelayOtlp};
pub use shared::SharedConfig;
pub use utc_offset::UtcOffset;
pub use wec::WecConfig;

use std::collections::HashMap;

use scalo::SensitiveString;
use scalo::config;
use scalo::config::flat_env::{self, ApplyFlatEnv, Normalize};
use scalo::crypto::{CryptoProfile, TlsException};
use scalo::grippo::xml::XmlConfig;
use scalo::tls_config::Removed;
use scalo::transport::AcknowledgementsConfig;
use serde::{Deserialize, Serialize};

use scalo::scaling::{ScalingComponent, ScalingPressure, ScalingPressureConfig};

use crate::error::{Error, Result};
use crate::routing::{Router, SOURCE_FIELD};
#[cfg(feature = "otlp")]
use crate::server::otlp::convert::OtlpMode;
use crate::server::prometheus_rw::convert::PrometheusRwMode;
use crate::server::tls::{Handshake, parse_client_auth};
use crate::tenancy::Listener;
use scalo::tls::{ClientAuth, KeyShare, ProfileSettings};

/// Environment variable prefix for configuration.
pub const ENV_PREFIX: &str = "DFE_RECEIVER";

/// The setting named for a topic that only a record's own source could pick.
const ANY_SOURCE: &str = "routing.topic_suffix, as a record can name any source";

/// Main configuration struct.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct Config {
    /// Which transport carries records out: `kafka` (a broker holds them between stages) or `grpc` (the loader's Push listener, point to point). Same two spellings as dfe-loader's and dfe-archiver's `transport`.
    ///
    /// `grpc` sets `destinations.default` to `loader` and `loader.transport` to `grpc` where the config leaves them unset. A config that sets either against it fails to load.
    pub transport: String,

    /// HTTP server configuration.
    pub server: ServerConfig,

    /// gRPC server configuration.
    pub grpc: GrpcConfig,

    /// OTLP receiver configuration.
    #[cfg(feature = "otlp")]
    pub otlp: OtlpConfig,

    /// Lumberjack v2 (Beats) receiver configuration.
    pub lumberjack: LumberjackConfig,

    /// Splunk HEC receiver configuration.
    pub splunk_hec: SplunkHecConfig,

    /// Syslog receiver configuration.
    pub syslog: SyslogConfig,

    /// Prometheus Remote Write receiver configuration.
    pub prometheus_rw: PrometheusRwConfig,

    /// Fluent Forward protocol receiver configuration.
    pub fluent: FluentConfig,

    /// GELF receiver configuration.
    pub gelf: GelfConfig,

    /// One-way UDP receiver configuration.
    pub one_way_udp: OneWayUdpConfig,

    /// Records read from topics on a Kafka cluster.
    pub kafka_in: KafkaInConfig,

    /// Flow (NetFlow v5/v9 + IPFIX + sFlow v5) receiver configuration.
    pub flow: crate::server::flow::config::FlowConfig,

    /// Generic authenticated webhook intake (`POST /webhook/{caller}`).
    pub webhook: WebhookConfig,

    /// Windows event collection: Windows hosts push their event logs over HTTPS.
    pub wec: Box<WecConfig>,

    /// Components whose failure never fails `/readyz`, read at startup. The
    /// default names the buffers' circuit breaker, so a pod stays in its
    /// Service while its buffer or spool still takes records. `report_only: []`
    /// turns that off.
    pub health: scalo::health::HealthConfig,

    /// Common raw-payload capture default, inherited by every transport that
    /// carries raw data: syslog, the Splunk HEC `/raw` endpoint and flow.
    /// Per-transport `raw_capture:` blocks override it field by field. See
    /// [`raw_capture`].
    pub raw_capture: RawCaptureConfig,

    /// Validation rules.
    pub validation: ValidationConfig,

    /// Routing configuration.
    pub routing: RoutingConfig,

    /// The ordered rule set that sets each record's `_source` and then its
    /// `_org_id`, first match per field in declared order. Reloads with no
    /// restart.
    pub rules: scalo::rules::RuleSetConfig,

    /// The orgs each credential's and each listener's records may land in.
    /// Reloads with no restart. The one exception is a `relay` credential: it
    /// needs a restart where the receiver started with `server.acknowledgements`,
    /// `kafka` or `routing.dlq` settings that could lose a confirmed record, or
    /// with `otlp.enabled`, `otlp.acknowledgements` or `otlp.auth.mode`
    /// settings that can't take the site's blocks and confirm them.
    pub ingest_bindings: IngestBindingsConfig,

    /// Send every record to another receiver, and keep it on disk until that
    /// one has stored it, or it's in a signed file. Unset, records go to
    /// `destinations`. A change takes a restart.
    pub relay: Option<RelayConfig>,

    /// Destination configuration.
    pub destinations: DestinationsConfig,

    /// Kafka producer configuration.
    pub kafka: KafkaConfig,

    /// dfe-loader connection configuration.
    pub loader: LoaderConfig,

    /// Buffer and memory configuration.
    pub buffer: BufferConfig,

    /// Scaling pressure configuration for KEDA autoscaling.
    pub scaling: ScalingConfig,

    /// Periodic config reload interval in seconds (0 = disabled, SIGHUP only).
    #[serde(default)]
    pub config_reload_secs: u64,

    /// Path to the config file (set by loader, not deserialized).
    #[serde(skip)]
    pub config_path: Option<String>,

    /// Debug file sink -- writes all processed messages to a file.
    pub file_sink: FileSinkConfig,
}

/// The `health` section of a config that names none.
fn default_health() -> scalo::health::HealthConfig {
    scalo::health::HealthConfig {
        report_only: vec!["circuit_breaker".to_string()],
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            transport: default_transport(),
            server: ServerConfig::default(),
            grpc: GrpcConfig::default(),
            #[cfg(feature = "otlp")]
            otlp: OtlpConfig::default(),
            lumberjack: LumberjackConfig::default(),
            splunk_hec: SplunkHecConfig::default(),
            syslog: SyslogConfig::default(),
            prometheus_rw: PrometheusRwConfig::default(),
            fluent: FluentConfig::default(),
            gelf: GelfConfig::default(),
            one_way_udp: OneWayUdpConfig::default(),
            kafka_in: KafkaInConfig::default(),
            flow: crate::server::flow::config::FlowConfig::default(),
            webhook: WebhookConfig::default(),
            wec: Box::default(),
            health: default_health(),
            raw_capture: RawCaptureConfig::default(),
            validation: ValidationConfig::default(),
            routing: RoutingConfig::default(),
            rules: scalo::rules::RuleSetConfig::default(),
            ingest_bindings: IngestBindingsConfig::default(),
            relay: None,
            destinations: DestinationsConfig::default(),
            kafka: KafkaConfig::default(),
            loader: LoaderConfig::default(),
            buffer: BufferConfig::default(),
            scaling: ScalingConfig::default(),
            config_reload_secs: 0,
            config_path: None,
            file_sink: FileSinkConfig::default(),
        }
    }
}

/// `transport` value selecting the bus: a broker holds records between stages.
pub const TRANSPORT_KAFKA: &str = "kafka";

/// `transport` value selecting the direct form: the scalo Push listener.
pub const TRANSPORT_GRPC: &str = "grpc";

fn default_transport() -> String {
    TRANSPORT_KAFKA.to_string()
}

/// The keys `transport: grpc` fills, read from the config source only for whether it sets them.
#[derive(Debug, Default, Deserialize)]
struct TransportKeys {
    destinations: Option<DestinationsKeys>,
    loader: Option<LoaderKeys>,
}

/// `destinations.default`, present or absent.
#[derive(Debug, Default, Deserialize)]
struct DestinationsKeys {
    default: Option<serde::de::IgnoredAny>,
}

/// `loader.transport`, present or absent.
#[derive(Debug, Default, Deserialize)]
struct LoaderKeys {
    transport: Option<serde::de::IgnoredAny>,
}

impl TransportKeys {
    /// Whether the source sets `destinations.default`.
    fn sets_default_destination(&self) -> bool {
        self.destinations
            .as_ref()
            .is_some_and(|keys| keys.default.is_some())
    }

    /// Whether the source sets `loader.transport`.
    fn sets_loader_transport(&self) -> bool {
        self.loader
            .as_ref()
            .is_some_and(|keys| keys.transport.is_some())
    }
}

impl Config {
    /// Load configuration with cascade: CLI -> ENV -> .env -> file -> defaults
    ///
    /// Priority (highest to lowest):
    /// 1. CLI arguments (handled by caller, merged after)
    /// 2. Environment variables (DFE_RECEIVER_ prefix)
    /// 3. `.env`: with no `config_path`, scalo's cascade reads `./.env` and no
    ///    parent directory's. A `config_path` load reads none
    /// 4. Config file (YAML)
    /// 5. Hard-coded defaults
    pub fn load(config_path: Option<&str>) -> Result<Self> {
        if let Some(path) = config_path {
            return Self::load_from_file(path);
        }

        // Otherwise, read scalo's 7-layer cascade, which run_app sets up.
        let cfg = config::try_get().ok_or_else(|| {
            Error::Config("the config cascade is not set up: scalo's run_app sets it up".into())
        })?;
        Self::from_cascade(cfg)
    }

    /// The config the cascade `cfg` holds, with the flat env overrides applied.
    fn from_cascade(cfg: &config::Config) -> Result<Self> {
        // A config that does not fit fails startup: running on defaults would
        // ingest somewhere the operator never configured.
        let mut config: Config = cfg.unmarshal().map_err(|e| {
            Error::Config(autoparse::explain_duplicate(format!("invalid config: {e}")))
        })?;
        let keys: TransportKeys = cfg
            .unmarshal()
            .map_err(|e| Error::Config(format!("invalid config: {e}")))?;

        // Only `load_from_file` names a file to reload from.
        config.config_path = None;

        // Apply flat env var overrides (DFE_RECEIVER_*)
        config.apply_flat_env(ENV_PREFIX);
        config.normalize();
        config.apply_transport(&keys);

        Ok(config)
    }

    /// Load configuration from a YAML file as the settings layer of scalo's
    /// cascade, so nested (`DFE_RECEIVER_LOADER__TRANSPORT`) and flat env
    /// overrides both reach its fields.
    pub fn load_from_file(path: &str) -> Result<Self> {
        // Built per call, so a reload rereads the file and the config and its transport keys share one read.
        let loaded =
            config::load_typed_cascade::<Self>(Some(path), ENV_PREFIX, None).map_err(|e| {
                Error::Config(autoparse::explain_duplicate(format!(
                    "invalid config file '{path}': {e}"
                )))
            })?;
        let mut config = Self::from_cascade(&loaded.cascade)?;
        config.config_path = Some(path.to_string());
        Ok(config)
    }

    /// Whether `transport` selects the direct form, the scalo Push listener, rather than the bus.
    #[must_use]
    pub fn is_direct(&self) -> bool {
        self.transport == TRANSPORT_GRPC
    }

    /// Fill the keys `transport: grpc` implies where the config source leaves them unset.
    fn apply_transport(&mut self, keys: &TransportKeys) {
        if !self.is_direct() {
            return;
        }
        if !keys.sets_default_destination() {
            self.destinations.default = DestinationRef::from(LOADER_DESTINATION);
        }
        if !keys.sets_loader_transport() {
            self.loader.transport = TRANSPORT_GRPC.to_string();
        }
    }

    /// Resolve a transport's raw-capture override against the common block.
    ///
    /// Called once per handler at construction, so the effective settings are
    /// computed in one place rather than re-derived on the hot path.
    pub fn raw_capture_for(&self, transport: &RawCaptureConfig) -> RawCapture {
        transport.resolve(&self.raw_capture)
    }

    /// The destination set with the built-in `loader` compiled into a declared
    /// destination, so every consumer sees one kind of destination.
    ///
    /// `loader.transport: kafka` is a bus destination with no fixed topic --
    /// the record lands on the topic its source resolves to, exactly as the
    /// built-in `kafka` destination does. `grpc` is a gRPC destination at the
    /// loader's endpoint. `memory` stays unresolved: it has no transport, so
    /// the pipeline discards what reaches it.
    #[must_use]
    pub fn resolved_destinations(&self) -> DestinationsConfig {
        let mut resolved = self.destinations.clone();
        let referenced = resolved
            .referenced_names()
            .any(|name| name == LOADER_DESTINATION);
        if !referenced || resolved.named.contains_key(LOADER_DESTINATION) {
            return resolved;
        }

        let spec = match self.loader.transport.as_str() {
            TRANSPORT_KAFKA => DestinationSpec {
                grpc: None,
                kafka: Some(KafkaDestination::default()),
            },
            TRANSPORT_GRPC => DestinationSpec {
                grpc: Some(GrpcDestination {
                    endpoint: self.loader.effective_grpc_endpoint(),
                    tls: self.loader.grpc_tls.clone(),
                    ..GrpcDestination::default()
                }),
                kafka: None,
            },
            _ => return resolved,
        };
        resolved.named.insert(LOADER_DESTINATION.to_string(), spec);
        resolved
    }

    /// Whether some enabled listener holds its answer until every destination
    /// confirmed delivery.
    #[must_use]
    pub fn holds_answers(&self) -> bool {
        self.ack_capable_listeners().any(|acks| acks.enabled)
    }

    /// Whether some enabled listener answers once a record is queued, so each
    /// destination needs its buffer, and its spool when spillover is on.
    ///
    /// Syslog, GELF, one-way UDP and flow carry no acknowledgement, so they
    /// always count.
    #[must_use]
    pub fn answers_at_enqueue(&self) -> bool {
        self.syslog.enabled
            || self.gelf.enabled
            || self.one_way_udp.enabled
            || self.flow.enabled
            || self.flow.split.is_some()
            || self.ack_capable_listeners().any(|acks| !acks.enabled)
    }

    /// The folder a site keeps its records in, `None` where this isn't one.
    pub(crate) fn relay_path(&self) -> Option<&std::path::Path> {
        self.relay.as_ref().map(|relay| relay.path.as_path())
    }

    /// The `acknowledgements` section of every enabled listener that has one.
    fn ack_capable_listeners(&self) -> impl Iterator<Item = AcknowledgementsConfig> + '_ {
        #[cfg(feature = "otlp")]
        let otlp = self.otlp.enabled.then_some(self.otlp.acknowledgements);
        #[cfg(not(feature = "otlp"))]
        let otlp = None;
        [
            Some(self.server.acknowledgements),
            self.grpc.enabled.then_some(self.grpc.acknowledgements),
            otlp,
            self.lumberjack
                .enabled
                .then_some(self.lumberjack.acknowledgements),
            self.splunk_hec
                .enabled
                .then_some(self.splunk_hec.acknowledgements),
            self.prometheus_rw
                .enabled
                .then_some(self.prometheus_rw.acknowledgements),
            self.fluent.enabled.then_some(self.fluent.acknowledgements),
            self.webhook
                .enabled
                .then_some(self.webhook.acknowledgements),
            self.wec.enabled.then_some(self.wec.acknowledgements),
            // Its offsets always wait for the destinations.
            self.kafka_in
                .enabled
                .then_some(AcknowledgementsConfig::new(true)),
        ]
        .into_iter()
        .flatten()
    }

    /// The setting that has records or dead letters land on Kafka topic
    /// `topic`, `None` where none does.
    ///
    /// # Errors
    ///
    /// Rules that don't compile.
    fn writes_records_to(&self, topic: &str) -> Result<Option<String>> {
        let router = Router::new(self, &self.resolved_destinations())?;
        let (routing, dlq) = (&self.routing, &self.routing.dlq);
        let dead = if dlq.topic.is_empty() {
            !dlq.topic_suffix.is_empty() && topic.ends_with(&dlq.topic_suffix)
        } else {
            topic == dlq.topic
        };
        if dead {
            return Ok(Some("routing.dlq".into()));
        }
        for (name, spec) in &self.destinations.named {
            if spec.kafka.as_ref().and_then(|own| own.topic.as_deref()) == Some(topic) {
                return Ok(Some(format!("destinations.{name}.kafka.topic")));
            }
        }
        if let Some(caller) = self.webhook.callers.iter().find(|own| own.topic == topic) {
            return Ok(Some(format!("webhook.callers {}", caller.name)));
        }
        if router.listener_topics().any(|own| own == topic) {
            return Ok(Some("flow.split".into()));
        }
        let rows = self.rules.rules.iter();
        let rows = rows.filter_map(|row| row.set.get(SOURCE_FIELD)?.value.as_deref());
        // A row may copy its source out of a record, so any name can come with the suffix.
        let suffix = &*routing.topic_suffix;
        let any = topic.strip_suffix(suffix).filter(|_| !suffix.is_empty());
        let mapped = routing.source_to_topic.keys();
        let mut sources = [("routing.default_source", &*routing.default_source)]
            .into_iter()
            .chain(mapped.map(|source| ("routing.source_to_topic", source.as_str())))
            .chain(rows.map(|source| ("rules", source)))
            .chain(any.map(|source| (ANY_SOURCE, source)));
        Ok(sources
            .find(|(_, source)| router.topic_of(source) == topic)
            .map(|(place, _)| place.into()))
    }

    /// Refuse a `kafka_in` section that can't run, or that would read a topic
    /// this config writes to on the same brokers. `cap` is the most one request
    /// may take.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] naming the key, and for such a topic both places.
    pub(crate) fn check_kafka_in(&self, cap: usize) -> Result<()> {
        if !self.kafka_in.enabled {
            return Ok(());
        }
        let is_site = self.relay_path().is_some();
        if !is_site && !self.routing.dlq.enabled {
            return Err(Error::Config(
                "kafka_in needs routing.dlq.enabled: a record that can't be taken is dead-lettered"
                    .into(),
            ));
        }
        let kafka = self.kafka_in.resolved(cap)?;
        if !self.kafka_in.shares_brokers(&self.kafka) {
            return Ok(());
        }
        let bookmarks = self.wec.enabled.then_some(&self.wec.bookmarks.kafka.topic);
        for topic in &kafka.topics {
            let place = if bookmarks == Some(topic) {
                Some("wec.bookmarks.kafka.topic".into())
            } else if is_site {
                None
            } else {
                self.writes_records_to(topic)?
            };
            if let Some(place) = place {
                return Err(Error::Config(format!(
                    "kafka_in.kafka.topics names '{topic}', which the receiver also writes to on \
                     the same brokers ({place})"
                )));
            }
        }
        Ok(())
    }

    /// Validate the configuration.
    pub fn validate(&self) -> Result<()> {
        // Validate server config
        if self.server.bind_address.is_empty() {
            return Err(Error::Config("server.bind_address is required".into()));
        }

        crate::relay::sending::validate(self).map_err(Error::Config)?;
        // A site's records all go to its own queue, so none needs a broker.
        let needs_brokers = self.relay_path().is_none() && self.kafka.brokers.is_empty();

        let known_transports = [TRANSPORT_KAFKA, TRANSPORT_GRPC];
        if !known_transports.contains(&self.transport.as_str()) {
            return Err(Error::Config(format!(
                "transport must be one of: {} (got '{}')",
                known_transports.join(", "),
                self.transport
            )));
        }

        if !LOADER_TRANSPORTS.contains(&self.loader.transport.as_str()) {
            return Err(Error::Config(format!(
                "loader.transport '{}' is not one of {}",
                self.loader.transport,
                DELIVERING_LOADER_TRANSPORTS.join(", ")
            )));
        }

        // The discard transport reads as a working config and delivers nothing,
        // so startup refuses it. A test that wants a brokerless pipeline builds
        // the Config directly and never comes through here.
        if self.loader.transport == DISCARD_TRANSPORT {
            return Err(Error::Config(format!(
                "loader.transport '{DISCARD_TRANSPORT}' accepts records and drops them; \
                 use one of {}",
                DELIVERING_LOADER_TRANSPORTS.join(", ")
            )));
        }

        // Loading fills both keys under `transport: grpc`, so a value that contradicts it came from the config.
        if self.is_direct() && self.loader.transport != TRANSPORT_GRPC {
            return Err(Error::Config(format!(
                "loader.transport is '{}' but transport is 'grpc': set loader.transport to grpc \
                 or leave it unset",
                self.loader.transport
            )));
        }
        if self.is_direct()
            && self
                .destinations
                .default
                .names()
                .iter()
                .any(|name| self.destinations.is_bus(name))
        {
            return Err(Error::Config(format!(
                "destinations.default '{}' reaches the bus but transport is 'grpc': name a gRPC \
                 destination such as loader or leave destinations.default unset",
                self.destinations.default
            )));
        }

        self.destinations.validate()?;

        // `loader` with `loader.transport: kafka` is a bus destination, so a
        // brokerless config that routes there is refused here rather than per
        // record under traffic.
        if needs_brokers && self.resolved_destinations().uses_bus() {
            return Err(Error::Config(
                "kafka.brokers is required when a destination is on the bus \
                 (destinations, or loader.transport: kafka)"
                    .into(),
            ));
        }

        // Every Kafka client, the DLQ's included, is built only when brokers are set.
        if !self.kafka.brokers.is_empty() {
            self.kafka.to_scalo_kafka_config_for_producer()?;
        }

        // An empty default would stamp every unbound record into no org at all.
        if self.routing.default_org_id.is_empty() {
            return Err(Error::Config(
                "routing.default_org_id is empty; it is the org an unbound sender's records \
                 land in"
                    .into(),
            ));
        }
        crate::tenancy::validate(&self.ingest_bindings).map_err(Error::Config)?;
        crate::relay::validate(self).map_err(Error::Config)?;
        // A reload whose rules do not compile is refused here, so the running set stays.
        crate::routing::compile_rules(self)?;

        self.validate_auth()?;
        self.validate_ip_filters()?;
        if self.one_way_udp.enabled {
            let cap = crate::pipeline::reserve::cap_at_load(self.server.max_request_memory)?;
            self.one_way_udp.resolved(&self.server.ip_filter, cap)?;
        }
        if self.kafka_in.enabled {
            let cap = crate::pipeline::reserve::cap_at_load(self.server.max_request_memory)?;
            self.check_kafka_in(cap)?;
        }
        crate::server::client_ip::TrustedProxies::parse(&self.server.trusted_proxies)
            .map_err(|e| Error::Config(format!("server.trusted_proxies: {e}")))?;
        crate::server::xml::validate(&self.server.xml)
            .map_err(|e| Error::Config(format!("server.xml: {e}")))?;
        // A zero hold answers every held OTLP HTTP export as not confirmed.
        #[cfg(feature = "otlp")]
        if self.otlp.enabled
            && self.otlp.acknowledgements.enabled
            && self.otlp.http_max_hold_ms == 0
        {
            return Err(Error::Config(
                "otlp.http_max_hold_ms must be greater than zero while acknowledgements are on"
                    .into(),
            ));
        }
        self.webhook.validate()?;
        self.wec
            .validate(self)
            .map_err(|e| Error::Config(format!("wec.{e}")))?;
        self.validate_autoparse()?;
        // The flow handler refuses this block at build, so it has to fail startup here.
        self.flow
            .validate()
            .map_err(|e| Error::Config(format!("flow: {e}")))?;
        // A caller's topic is a Kafka topic; without brokers every accepted
        // record would fail at delivery.
        if self.webhook.enabled && needs_brokers {
            return Err(Error::Config(
                "webhook.enabled is true but kafka.brokers is empty -- every webhook \
                 caller delivers to a Kafka topic"
                    .into(),
            ));
        }

        // A rate of zero has no interval between replenishments, so the limiter
        // has nothing to build a quota from and the derivation would divide by
        // it. An operator who wants no requests through disables the listener.
        if self.server.rate_limit.enabled && self.server.rate_limit.requests_per_second == 0 {
            return Err(Error::Config(
                "server.rate_limit.requests_per_second is 0 -- the limiter replenishes one \
                 request every 1/requests_per_second of a second, which zero does not \
                 describe. Set a rate, or server.rate_limit.enabled: false"
                    .into(),
            ));
        }

        connection_limits_are_set(&self.server.connections)?;

        // Validate buffer config
        if self.buffer.pressure_threshold < 0.0 || self.buffer.pressure_threshold > 1.0 {
            return Err(Error::Config(
                "buffer.pressure_threshold must be between 0.0 and 1.0".into(),
            ));
        }

        // Validate spillover config
        if self.buffer.spillover.enabled {
            let pct = self.buffer.spillover.max_usage_percent;
            if pct <= 0.0 || pct > 1.0 {
                return Err(Error::Config(format!(
                    "buffer.spillover.max_usage_percent must be in (0.0, 1.0], got {pct}"
                )));
            }
        }

        Ok(())
    }

    /// Compile every enabled `autoparse` block, so one that can't detect
    /// fails the load or the reload rather than the listener's start.
    fn validate_autoparse(&self) -> Result<()> {
        for (block, site) in [
            (&self.syslog.autoparse, autoparse::SYSLOG),
            (&self.server.autoparse, autoparse::INGEST),
            (&self.splunk_hec.autoparse, autoparse::HEC_RAW),
        ] {
            block.plan(&site)?;
        }
        Ok(())
    }

    /// Refuse an auth mode the listener that carries it does not enforce.
    ///
    /// The listeners below own an `auth:` block of the same shape, but they do
    /// not all read the same amount of it, and a mode a listener ignores is not
    /// a weaker door -- it is an open one that reads as shut. Each rule below
    /// names the code that does or does not run.
    fn validate_auth(&self) -> Result<()> {
        // A client certificate mode the TLS builders do not recognise reads
        // as no client certificate at all, so it is refused like a mode typo.
        for (scope, tls) in [
            ("server", &self.server.tls),
            ("grpc", &self.grpc.tls),
            #[cfg(feature = "otlp")]
            ("otlp", &self.otlp.tls),
            ("lumberjack", &self.lumberjack.tls),
            ("splunk_hec", &self.splunk_hec.tls),
            ("syslog", &self.syslog.tls),
            ("prometheus_rw", &self.prometheus_rw.tls),
            ("fluent", &self.fluent.tls),
            ("gelf", &self.gelf.tls),
            ("webhook", &self.webhook.tls),
        ] {
            known_client_auth(scope, tls)?;
            one_source_each(scope, tls)?;
            exception_resolves(scope, tls)?;
        }
        let wec = self.wec.enabled.then_some(&self.wec.listeners);
        for listener in wec.into_iter().flatten() {
            one_source_each("wec.listeners", &listener.tls)?;
            exception_resolves("wec.listeners", &listener.tls)?;
        }

        bearer_entries_parse("server", &self.server.auth)?;
        bearer_entries_parse("grpc", &self.grpc.auth)?;
        #[cfg(feature = "otlp")]
        bearer_entries_parse("otlp", &self.otlp.auth)?;
        bearer_entries_parse("splunk_hec", &self.splunk_hec.auth)?;
        bearer_entries_parse("prometheus_rw", &self.prometheus_rw.auth)?;

        // Always-on HTTP listener.
        cert_half_is_enforced("server", &self.server.auth, &self.server.tls)?;
        header_credentials_configured("server", &self.server.auth)?;

        // gRPC and OTLP authenticate through a tonic interceptor that only
        // calls validate_bearer_auth, so `header` and `both` never reach
        // validate_header_auth on those ports.
        if self.grpc.enabled {
            bearer_only("grpc", &self.grpc.auth)?;
            cert_half_is_enforced("grpc", &self.grpc.auth, &self.grpc.tls)?;
        }
        #[cfg(feature = "otlp")]
        if self.otlp.enabled {
            bearer_only("otlp", &self.otlp.auth)?;
            cert_half_is_enforced("otlp", &self.otlp.auth, &self.otlp.tls)?;
        }

        // Both run the shared token_auth_middleware, so every mode but the
        // certificate half is enforced.
        if self.splunk_hec.enabled {
            cert_half_is_enforced("splunk_hec", &self.splunk_hec.auth, &self.splunk_hec.tls)?;
            header_credentials_configured("splunk_hec", &self.splunk_hec.auth)?;
        }
        if self.prometheus_rw.enabled {
            cert_half_is_enforced(
                "prometheus_rw",
                &self.prometheus_rw.auth,
                &self.prometheus_rw.tls,
            )?;
            header_credentials_configured("prometheus_rw", &self.prometheus_rw.auth)?;
        }

        // Nothing in either module reads its auth block at all.
        if self.lumberjack.enabled {
            no_application_auth("lumberjack", &self.lumberjack.auth)?;
            unauthenticated_is_accepted(
                "lumberjack",
                "a Lumberjack frame",
                &self.lumberjack.tls,
                self.lumberjack.accept_unauthenticated,
            )?;
        }
        if self.syslog.enabled {
            no_application_auth("syslog", &self.syslog.auth)?;
            syslog_is_accepted(self.syslog.accept_unauthenticated)?;
            if self.syslog.udp_queue_size == 0 {
                return Err(Error::Config("syslog.udp_queue_size must not be 0".into()));
            }
        }
        if self.fluent.enabled {
            unauthenticated_is_accepted(
                "fluent",
                "a Forward frame",
                &self.fluent.tls,
                self.fluent.accept_unauthenticated,
            )?;
        }
        if self.gelf.enabled {
            unauthenticated_is_accepted(
                "gelf",
                "a GELF message",
                &self.gelf.tls,
                self.gelf.accept_unauthenticated,
            )?;
        }

        Ok(())
    }

    /// Refuse an IP filter that would not filter what it reads as filtering.
    ///
    /// Checked wherever the filter takes effect: `server.ip_filter` on every
    /// accept loop, a flow listener's own filter while that listener is on.
    fn validate_ip_filters(&self) -> Result<()> {
        ip_filter_parses("server.ip_filter", &self.server.ip_filter)?;
        if self.flow.enabled
            && let Some(filter) = &self.flow.ip_filter
        {
            ip_filter_parses("flow.ip_filter", filter)?;
        }
        if let Some(split) = &self.flow.split {
            for (side, listener) in [("netflow", &split.netflow), ("sflow", &split.sflow)] {
                if listener.enabled
                    && let Some(filter) = &listener.ip_filter
                {
                    ip_filter_parses(&format!("flow.split.{side}.ip_filter"), filter)?;
                }
            }
        }
        Ok(())
    }
}

/// Refuse a zero connection timeout, which would close every connection or
/// ping without pause, and a zero HTTP/2 stream cap, which would refuse every
/// request.
fn connection_limits_are_set(connections: &ConnectionsConfig) -> Result<()> {
    for (key, ms) in [
        ("first_byte_timeout_ms", connections.first_byte_timeout_ms),
        ("frame_timeout_ms", connections.frame_timeout_ms),
        ("idle_timeout_ms", connections.idle_timeout_ms),
        (
            "tls_handshake_timeout_ms",
            connections.tls_handshake_timeout_ms,
        ),
        (
            "http2_keep_alive_interval_ms",
            connections.http2_keep_alive_interval_ms,
        ),
    ] {
        if ms == 0 {
            return Err(Error::Config(format!(
                "server.connections.{key} is 0, which would close every connection; \
                 set a time in milliseconds"
            )));
        }
    }
    if connections.http2_max_concurrent_streams == 0 {
        return Err(Error::Config(
            "server.connections.http2_max_concurrent_streams is 0, which would refuse \
             every HTTP/2 request"
                .into(),
        ));
    }
    Ok(())
}

/// Refuse an IP filter [`IpFilter::parse`](crate::server::ip_filter::IpFilter::parse)
/// rejects: an unknown mode, an entry that is not a CIDR, an empty allowlist.
fn ip_filter_parses(scope: &str, filter: &IpFilterConfig) -> Result<()> {
    crate::server::ip_filter::IpFilter::parse(filter)
        .map(drop)
        .map_err(|e| Error::Config(format!("{scope}: {e}")))
}

/// Refuse a static bearer token entry whose credential id is malformed.
///
/// The message names the listener and never the entry, which holds the token.
fn bearer_entries_parse(scope: &str, auth: &AuthConfig) -> Result<()> {
    crate::server::auth::parse_token_entries(auth.bearer.tokens.iter().map(SensitiveString::expose))
        .map(drop)
        .map_err(|e| Error::Config(format!("{scope}.auth.bearer.tokens: {e}")))
}

/// Refuse `header` / `both` with no credential to compare a request against.
///
/// No header is accepted implicitly, so without `accepted_headers`, the
/// legacy `header_name` or a bearer token, every request is answered 500.
fn header_credentials_configured(scope: &str, auth: &AuthConfig) -> Result<()> {
    let mode = auth.mode;
    if !matches!(mode, AuthMode::Header | AuthMode::Both) {
        return Ok(());
    }
    let headers = auth.effective_headers();
    if let Some(open) = headers.iter().find(|header| header.values.is_empty()) {
        return Err(Error::Config(format!(
            "{scope}.auth.accepted_headers lists '{}' with no values, which would accept \
             nothing. List the values to accept",
            open.name
        )));
    }
    let has_bearer = !auth.bearer.tokens.is_empty() || auth.bearer.secret_source.is_some();
    if has_bearer || !headers.is_empty() {
        return Ok(());
    }
    Err(Error::Config(format!(
        "{scope}.auth.mode is '{mode}' but {scope}.auth.accepted_headers is empty and no \
         bearer token is configured -- every request would be refused. List the \
         headers to accept in {scope}.auth.accepted_headers"
    )))
}

/// Refuse a `tls.client_auth` the TLS builders do not recognise, an empty one included.
fn known_client_auth(scope: &str, tls: &TlsConfig) -> Result<()> {
    if parse_client_auth(&tls.client_auth).is_some() {
        return Ok(());
    }
    Err(Error::Config(format!(
        "{scope}.tls.client_auth is '{}', which is not one of none, optional, required",
        tls.client_auth
    )))
}

/// Refuse an enabled TLS block that sets the certificate, the key or the CA both
/// as a file and as a secret: scalo's `ServerTls` reads one source for each, and
/// which of two to prefer is not a guess a listener should make.
fn one_source_each(scope: &str, tls: &TlsConfig) -> Result<()> {
    if !tls.enabled {
        return Ok(());
    }
    for (file, has_file, part, secret) in [
        (
            "cert_file",
            tls.cert_file.is_some(),
            "cert",
            &tls.cert_secret,
        ),
        ("key_file", tls.key_file.is_some(), "key", &tls.key_secret),
        ("ca_files", !tls.ca_files.is_empty(), "ca", &tls.ca_secret),
    ] {
        if has_file && secret.is_some() {
            return Err(Error::Config(format!(
                "{scope}.tls.{file} and {scope}.tls.{part}_secret are both set -- \
                 set one, the secret to read it from a secret manager or the file to read \
                 it from disk"
            )));
        }
    }
    Ok(())
}

/// Refuse an enabled listener's TLS exception that its profile can't take or
/// that names something the TLS stack doesn't have, as the listener would at start.
fn exception_resolves(scope: &str, tls: &TlsConfig) -> Result<()> {
    let (true, Some(exception)) = (tls.enabled, &tls.exception) else {
        return Ok(());
    };
    ProfileSettings::new(tls.profile, KeyShare::Profile)
        .with_exception(exception)
        .map(|_| ())
        .map_err(|e| Error::Config(format!("{scope}.tls.exception: {e}")))
}

/// Refuse a listener whose wire protocol carries no credential unless its
/// clients are authenticated at the handshake or `accept_unauthenticated` is set.
fn unauthenticated_is_accepted(
    scope: &str,
    unit: &str,
    tls: &TlsConfig,
    accept_unauthenticated: bool,
) -> Result<()> {
    if accept_unauthenticated || Handshake::of(tls) == Handshake::RequiresClientCertificate {
        return Ok(());
    }
    Err(Error::Config(format!(
        "{scope} accepts any client that can reach its port -- {unit} carries no \
         credential. Authenticate clients at the handshake with {scope}.tls.enabled: \
         true, {scope}.tls.client_auth: required and {scope}.tls.ca_files (or \
         {scope}.tls.ca_secret) naming the CA their certificates are issued from, or \
         set {scope}.accept_unauthenticated: true and restrict the senders with \
         server.ip_filter.cidrs"
    )))
}

/// Refuse syslog unless `syslog.accept_unauthenticated` is set.
///
/// The UDP and plain TCP listeners bind whenever syslog is on, and neither has
/// a handshake, so client certificates on the TLS listener cannot close them.
fn syslog_is_accepted(accept_unauthenticated: bool) -> Result<()> {
    if accept_unauthenticated {
        return Ok(());
    }
    Err(Error::Config(
        "syslog accepts any sender that can reach its ports -- the UDP and plain TCP \
         listeners always bind and have no handshake to authenticate at, so \
         syslog.tls.client_auth: required closes only the TLS listener. Set \
         syslog.accept_unauthenticated: true and restrict the senders with \
         server.ip_filter.cidrs"
            .into(),
    ))
}

/// Require the TLS half of `mtls` / `both` to actually be armed.
///
/// Neither mode checks a certificate in the request path: `mtls` skips it
/// entirely and `both` runs only
/// its token half there. The certificate half is the TLS handshake, so without
/// `tls.enabled` and a REQUIRED client certificate it authenticates nobody
/// while reading as though it does. `optional` is not enough -- it validates a
/// certificate when one is offered and admits clients that offer none.
fn cert_half_is_enforced(scope: &str, auth: &AuthConfig, tls: &TlsConfig) -> Result<()> {
    let mode = auth.mode;
    if !mode.requires_client_certificate() {
        return Ok(());
    }
    if !tls.enabled {
        return Err(Error::Config(format!(
            "{scope}.auth.mode is '{mode}' but {scope}.tls.enabled is false -- the \
             certificate half of that mode is enforced at the TLS handshake, so it \
             accepts every client unauthenticated"
        )));
    }
    if parse_client_auth(&tls.client_auth) != Some(ClientAuth::Required) {
        return Err(Error::Config(format!(
            "{scope}.auth.mode is '{mode}' but {scope}.tls.client_auth is '{}' -- \
             it must be 'required', or clients presenting no certificate are \
             admitted",
            tls.client_auth
        )));
    }
    Ok(())
}

/// Refuse `header` and `both` on a listener whose interceptor is bearer-only.
///
/// `grpc_auth_interceptor` in server/auth.rs builds a HeaderMap
/// holding one key, `authorization`, and calls `validate_bearer_auth`. It never
/// calls `validate_header_auth`, so an `accepted_headers` list configured
/// against those ports is never consulted.
fn bearer_only(scope: &str, auth: &AuthConfig) -> Result<()> {
    let mode = auth.mode;
    if !matches!(mode, AuthMode::Header | AuthMode::Both) {
        return Ok(());
    }
    Err(Error::Config(format!(
        "{scope}.auth.mode is '{mode}' but the {scope} interceptor validates bearer \
         tokens only -- accepted_headers is never consulted on this listener. Use \
         'bearer', or 'mtls' with {scope}.tls.client_auth: required"
    )))
}

/// Refuse any real mode on a listener that has no application auth at all.
///
/// The lumberjack and syslog modules contain no reference to their `auth`
/// block: neither wire protocol carries a credential to check. A mode written
/// there changed nothing and reported nothing.
fn no_application_auth(scope: &str, auth: &AuthConfig) -> Result<()> {
    let mode = auth.mode;
    if mode == AuthMode::None {
        return Ok(());
    }
    Err(Error::Config(format!(
        "{scope}.auth.mode is '{mode}' but the {scope} listener has no application \
         auth -- the wire protocol carries no credential and nothing reads this \
         field. Authenticate clients at the handshake instead, with \
         {scope}.tls.enabled: true and {scope}.tls.client_auth: required"
    )))
}

/// Reload configuration from the same source, for hot-reload via SIGHUP or
/// the periodic timer. The caller validates it.
///
/// Started with `--config`, the file is read again with the env overrides.
/// Started without one, the cascade scalo built at startup is read again, so
/// an edit to its files takes a restart.
pub fn reload_config(current: &Config) -> Result<Config> {
    Config::load(current.config_path.as_deref())
}

impl ApplyFlatEnv for Config {
    fn apply_flat_env(&mut self, prefix: &str) {
        // Transport
        if let Some(v) = flat_env::flat_env_string(prefix, "TRANSPORT") {
            self.transport = v;
        }

        // Server
        if let Some(v) = flat_env::flat_env_string(prefix, "BIND_ADDRESS") {
            self.server.bind_address = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "MAX_BODY_SIZE") {
            self.server.max_body_size = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "REQUEST_TIMEOUT_MS") {
            self.server.request_timeout_ms = v;
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "ENRICH") {
            self.routing.enrich = v;
        }

        // Kafka
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_BROKERS") {
            self.kafka.brokers = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_CLIENT_ID") {
            self.kafka.client_id = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SASL_MECHANISM") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.mechanism = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SECURITY_PROTOCOL") {
            self.kafka.tls.enabled = v.to_uppercase().contains("SSL");
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "KAFKA_SASL_USER") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.username = v;
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "KAFKA_SASL_PASSWORD") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.password = v.into();
        }

        // Routing
        if let Some(v) = flat_env::flat_env_string(prefix, "DEFAULT_SOURCE") {
            self.routing.default_source = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "TOPIC_SUFFIX") {
            self.routing.topic_suffix = v;
        }

        // DLQ (fleet-uniform names: DLQ_ENABLED / DLQ_TOPIC / DLQ_MODE)
        if let Some(v) = flat_env::flat_env_bool(prefix, "DLQ_ENABLED") {
            self.routing.dlq.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_TOPIC") {
            self.routing.dlq.topic = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_MODE") {
            self.routing.dlq.mode = v;
        }

        // Buffer
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "MEMORY_LIMIT") {
            self.buffer.memory_limit = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<f64>(prefix, "PRESSURE_THRESHOLD") {
            self.buffer.pressure_threshold = v;
        }

        // Spillover
        if let Some(v) = flat_env::flat_env_bool(prefix, "BUFFER_SPILLOVER_ENABLED") {
            self.buffer.spillover.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "BUFFER_SPILLOVER_PATH") {
            self.buffer.spillover.path = std::path::PathBuf::from(v);
        }

        // Config reload
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "CONFIG_RELOAD_SECS") {
            self.config_reload_secs = v;
        }

        // Flow (NetFlow + sFlow)
        if let Some(v) = flat_env::flat_env_bool(prefix, "FLOW_ENABLED") {
            self.flow.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_list(prefix, "FLOW_PORTS") {
            self.flow.ports = v.iter().filter_map(|s| s.parse::<u16>().ok()).collect();
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "FLOW_OUTPUT_MODE") {
            // A typo'd mode must not silently pick an output shape. The YAML
            // path errors on an unknown variant; this one warns and keeps the
            // configured value, so both routes are loud.
            match crate::server::flow::config::OutputMode::parse(&v) {
                Some(mode) => self.flow.output.mode = mode,
                None => tracing::warn!(
                    mode = %v,
                    current = self.flow.output.mode.label(),
                    "unknown flow.output.mode, keeping current value \
                     (canonical_with_raw was removed -- use flow.raw_capture.enabled)"
                ),
            }
        }
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "FLOW_RECV_BUFFER_BYTES") {
            self.flow.recv_buffer_bytes = v;
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "FLOW_NETFLOW_ENABLED") {
            self.flow.netflow.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "FLOW_SFLOW_ENABLED") {
            self.flow.sflow.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "FLOW_RATE_LIMIT_ENABLED") {
            self.flow.rate_limit.enabled = v;
        }
        if let Some(v) =
            flat_env::flat_env_parsed::<u32>(prefix, "FLOW_RATE_LIMIT_PACKETS_PER_SECOND")
        {
            self.flow.rate_limit.packets_per_second = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<u32>(prefix, "FLOW_RATE_LIMIT_BURST") {
            self.flow.rate_limit.burst = v;
        }

        // Webhook intake. The caller table is structured and comes from the
        // config file; only the two switches an operator flips per deployment
        // are reachable from the environment.
        if let Some(v) = flat_env::flat_env_bool(prefix, "WEBHOOK_ENABLED") {
            self.webhook.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "WEBHOOK_BIND_ADDRESS") {
            self.webhook.bind_address = Some(v);
        }

        // Raw capture -- common block, then one override per transport that
        // carries raw data (syslog, the Splunk HEC raw endpoint, flow). Both
        // levels are reachable from the environment so a container can turn
        // capture on for a single transport without shipping a config file.
        apply_raw_capture_env(&mut self.raw_capture, prefix, "RAW_CAPTURE");
        apply_raw_capture_env(
            &mut self.splunk_hec.raw_capture,
            prefix,
            "SPLUNK_HEC_RAW_CAPTURE",
        );
        apply_raw_capture_env(&mut self.syslog.raw_capture, prefix, "SYSLOG_RAW_CAPTURE");
        apply_raw_capture_env(&mut self.flow.raw_capture, prefix, "FLOW_RAW_CAPTURE");
    }
}

/// Apply the three raw-capture keys for one cascade level.
///
/// `key` is the flat-env stem, e.g. `SYSLOG_RAW_CAPTURE`, giving
/// `DFE_RECEIVER_SYSLOG_RAW_CAPTURE_ENABLED` and friends. An absent variable
/// leaves the field unset, so it keeps inheriting rather than pinning a value.
fn apply_raw_capture_env(cfg: &mut RawCaptureConfig, prefix: &str, key: &str) {
    if let Some(v) = flat_env::flat_env_bool(prefix, &format!("{key}_ENABLED")) {
        cfg.enabled = Some(v);
    }
    if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, &format!("{key}_MAX_BYTES")) {
        cfg.max_bytes = Some(v);
    }
    if let Some(v) = flat_env::flat_env_string(prefix, &format!("{key}_ON_OVERSIZE")) {
        match OversizePolicy::parse(&v) {
            Some(policy) => cfg.on_oversize = Some(policy),
            // Silently defaulting to truncate would keep oversized payloads
            // an operator asked to drop, so say so and leave the setting be.
            None => tracing::warn!(
                key = %format!("{prefix}_{key}_ON_OVERSIZE"),
                value = %v,
                "unknown raw_capture.on_oversize, keeping current value (expected truncate|omit)"
            ),
        }
    }
}

impl Normalize for Config {
    fn normalize(&mut self) {
        // SASL credentials present -> enable SASL (regardless of how they arrived)
        if let Some(ref mut sasl) = self.kafka.sasl
            && (!sasl.username.is_empty() || !sasl.mechanism.is_empty())
        {
            sasl.enabled = true;
        }
        if let Some(relay) = &self.relay
            && self.wec.bookmarks.file == wec::WecBookmarkFiles::default()
        {
            self.wec.bookmarks.file.path = relay.path.join(crate::relay::sending::WINDOWS);
        }
    }
}

/// HTTP server configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ServerConfig {
    /// Bind address (e.g., "0.0.0.0:443").
    pub bind_address: String,

    /// Maximum request body size in bytes.
    pub max_body_size: usize,

    /// Most memory in bytes one request, or one Fluent Forward or GELF message,
    /// may take while it is decoded, converted and sent, estimated from its wire
    /// form before it is decoded. A request past it gets a 400 or
    /// `INVALID_ARGUMENT`. A Fluent Forward message with a `chunk` closes its
    /// connection, and any other message is dropped alone. Zero, the default, is
    /// three quarters of the memory guard's limit, which is also the most it can
    /// be.
    pub max_request_memory: usize,

    /// How long a request may take, in milliseconds, on the HTTP and OTLP
    /// HTTP listeners (408). A held answer ends inside it. Both gRPC listeners
    /// add their acknowledgement hold to it, which starts once the body is
    /// decoded, and answer `CANCELLED` past the sum.
    pub request_timeout_ms: u64,

    /// Most requests one HTTP listener serves at once (0 = no limit). A
    /// request past it is answered 503 with `Retry-After`.
    pub max_concurrent_requests: usize,

    /// Per-IP rate limiting for every HTTP listener.
    pub rate_limit: RateLimitConfig,

    /// Proxies, as CIDRs, whose `X-Forwarded-For` or `X-Real-IP` names the
    /// client on every HTTP listener. Empty (the default) believes neither
    /// header from anyone: a request is the TCP peer's.
    ///
    /// The rate limit keys on that client and auth-failure events report it.
    /// List only proxies that append `X-Forwarded-For` or overwrite
    /// `X-Real-IP`; a listed proxy that passes a client's own header through
    /// lets that client pick its rate-limit bucket.
    pub trusted_proxies: Vec<String>,

    /// IP filter (allowlist/denylist) for every listener the receiver owns an
    /// accept loop for.
    pub ip_filter: IpFilterConfig,

    /// Connection limits for every TCP listener the receiver owns an accept
    /// loop for.
    pub connections: ConnectionsConfig,

    /// TLS configuration.
    pub tls: TlsConfig,

    /// Authentication configuration.
    pub auth: AuthConfig,

    /// Answer `/ingest` only once every destination confirmed the records
    /// (default on). Off answers once they are queued.
    pub acknowledgements: AcknowledgementsConfig,

    /// How an XML body on `/ingest` becomes records. A request is read as XML
    /// by its `Content-Type` alone (`application/xml`, `text/xml` or any
    /// `+xml` type). grippo's XML reader config: every key is optional, and
    /// a record or read-ahead past `max_body_size` is held to it.
    pub xml: XmlConfig,
    /// Autoparse on `/ingest`: a body that does not open JSON splits into
    /// lines, and a line a format takes is sent as its fields (off by
    /// default). `autowash` is the same key. See [`autoparse`].
    #[serde(alias = "autowash")]
    pub autoparse: AutoparseConfig,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_address: "0.0.0.0:8080".to_string(),
            max_body_size: 10 * 1024 * 1024, // 10MB
            max_request_memory: 0,
            request_timeout_ms: 30_000,
            max_concurrent_requests: 10_000, // safe default for high-throughput ingest
            rate_limit: RateLimitConfig::default(),
            trusted_proxies: Vec::new(),
            ip_filter: IpFilterConfig::default(),
            connections: ConnectionsConfig::default(),
            tls: TlsConfig::default(),
            auth: AuthConfig::default(),
            acknowledgements: AcknowledgementsConfig::default(),
            xml: XmlConfig::default(),
            autoparse: AutoparseConfig::default(),
        }
    }
}

/// Connection limits for every TCP listener the receiver accepts on: the HTTP
/// listeners (ingest, webhook, Splunk HEC, remote write, OTLP HTTP), the gRPC
/// listeners (gRPC, OTLP gRPC), and syslog TCP and TLS, Lumberjack, Fluent
/// Forward and GELF. A setting that covers only some of them names them.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ConnectionsConfig {
    /// Most connections one listener holds open at once. A connection past
    /// it is closed as it is accepted. 0 holds no limit.
    pub max_per_listener: usize,

    /// How long a new connection may wait before its first byte arrives, in
    /// milliseconds. A connection that has sent nothing by then is closed.
    pub first_byte_timeout_ms: u64,

    /// How long the rest of a frame may take to arrive once its first byte
    /// has, in milliseconds, on syslog TCP and TLS, Lumberjack, Fluent Forward
    /// and GELF. A connection whose frame is still not whole by then is
    /// closed. Time between whole frames is not counted. A peer has as long to
    /// take an acknowledgement.
    pub frame_timeout_ms: u64,

    /// How long an HTTP connection may stay open with no request in flight,
    /// in milliseconds, HTTP/1 keep-alive and HTTP/2 alike.
    pub idle_timeout_ms: u64,

    /// How long a TLS client has to finish its handshake, in milliseconds.
    pub tls_handshake_timeout_ms: u64,

    /// How often an HTTP/2 connection is pinged to find a peer that has gone,
    /// in milliseconds.
    pub http2_keep_alive_interval_ms: u64,

    /// Most streams one HTTP/2 connection may have open at once, on every
    /// HTTP listener and both gRPC listeners. The client is told the cap, and
    /// a stream past it is refused.
    pub http2_max_concurrent_streams: u32,
}

impl Default for ConnectionsConfig {
    fn default() -> Self {
        Self {
            max_per_listener: 10_000,
            first_byte_timeout_ms: 30_000,
            frame_timeout_ms: 30_000,
            idle_timeout_ms: 300_000,
            tls_handshake_timeout_ms: 10_000,
            http2_keep_alive_interval_ms: 60_000,
            http2_max_concurrent_streams: 200,
        }
    }
}

/// Per-IP rate limiting configuration using GCRA (token bucket variant).
///
/// Applies to `/ingest`, the webhook intake, Splunk HEC, Prometheus remote
/// write and OTLP HTTP. Each listener keeps its own budget, so the figures
/// below are per source IP per listener, not a receiver-wide total.
///
/// The source IP is the TCP peer, or the client a `server.trusted_proxies`
/// peer names. On Kubernetes a Service with `externalTrafficPolicy: Cluster`
/// (the default) rewrites every external source to a node address, so each
/// node's clients share one budget; set `externalTrafficPolicy: Local`, or
/// front the receiver with a proxy listed in `server.trusted_proxies`.
///
/// It cannot apply to the raw TCP and UDP listeners (syslog, Lumberjack, Fluent
/// Forward, GELF) or to the gRPC ports: there is no HTTP request there to count.
/// Flow has its own per-source packet limit under `flow.rate_limit`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RateLimitConfig {
    /// Enable per-IP rate limiting.
    pub enabled: bool,

    /// Maximum sustained requests per second per source IP.
    ///
    /// A rate, not an interval: the limiter replenishes one request of the
    /// quota every `1/requests_per_second` of a second. At 100 that is one
    /// every 10ms. Must be at least 1 while `enabled` is true.
    pub requests_per_second: u64,

    /// Burst capacity above the sustained rate.
    pub burst: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            requests_per_second: 100,
            burst: 500,
        }
    }
}

/// IP filter (allowlist / denylist) configuration.
///
/// Enforced in the accept loop, before the TLS handshake and before any
/// protocol work: `/ingest`, the webhook intake, Splunk HEC, Prometheus remote
/// write, OTLP HTTP, the gRPC ports (`grpc`, and OTLP on 4317), syslog (UDP per
/// datagram, TCP and TLS per connection), Lumberjack, Fluent Forward and GELF.
/// Flow has its own optional `flow.ip_filter` per listener, and one-way UDP
/// takes this one where `one_way_udp.listen.ip_filter` is `disabled`.
///
/// One filter governs every listener, so an allowlist written for the `/ingest`
/// senders also decides which sources syslog, Lumberjack, Fluent Forward, GELF,
/// Splunk HEC, Prometheus remote write, OTLP HTTP and the gRPC ports are
/// accepted from. Widen `cidrs` to cover every sender, or those events are
/// dropped in the accept loop.
///
/// Each refusal counts on `receiver_ip_filter_rejected_total`, labelled with
/// the listener's transport, or for one-way UDP on
/// `transport_dropped_total{transport="udp",reason="ip_filter"}`.
///
/// Startup is refused for an unknown `mode`, an entry in `cidrs` that is not a
/// CIDR, or an `allowlist` with no `cidrs`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct IpFilterConfig {
    /// Filter mode: "disabled", "allowlist", "denylist".
    pub mode: String,

    /// CIDR ranges (e.g., `["10.0.0.0/8", "192.168.0.0/16"]`).
    pub cidrs: Vec<String>,
}

impl Default for IpFilterConfig {
    fn default() -> Self {
        Self {
            mode: "disabled".to_string(),
            cidrs: Vec::new(),
        }
    }
}

/// TLS configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct TlsConfig {
    /// Enable TLS.
    pub enabled: bool,

    /// The TLS profile: `cnsa2` (default) or `cnsa2-strict`, both TLS 1.3 only.
    /// See scalo's tls-profiles.md.
    pub profile: CryptoProfile,

    /// What this listener adds to `cnsa2` for senders that can't meet it:
    /// `name`, `reason`, and any of `versions`, `ciphers`, `groups` and
    /// `signatures`. `versions: tls12` takes TLS 1.2 senders. Logged at start.
    pub exception: Option<TlsException>,

    /// Path to the PEM certificate chain, leaf first. Set this or `cert_secret`, not both.
    pub cert_file: Option<String>,

    /// Path to the PEM private key. Set this or `key_secret`, not both.
    pub key_file: Option<String>,

    /// Paths to the PEM CA certificates client certificates must chain to (mTLS). Set this or `ca_secret`, not both.
    pub ca_files: Vec<String>,

    /// Client certificate requirement (none, optional, required).
    pub client_auth: String,

    /// Secret source for the certificate, instead of `cert_file`.
    /// Format: "provider:path:key" (e.g., "vault:secret/tls:cert")
    pub cert_secret: Option<String>,

    /// Secret source for the private key, instead of `key_file`.
    /// Format: "provider:path:key" (e.g., "vault:secret/tls:key")
    pub key_secret: Option<String>,

    /// Secret source for the CA certificate, instead of `ca_files`.
    /// Format: "provider:path:key" (e.g., "vault:secret/tls:ca")
    pub ca_secret: Option<String>,

    /// How often the certificate, key and CA are re-read, in seconds, from files and secrets alike.
    /// A rotated certificate is served from the next handshake, with no restart. 0 turns reload off.
    /// Unset, scalo's default applies.
    pub refresh_interval_secs: Option<u64>,

    /// Removed: `ca_files`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_listener_ca_file")]
    #[schemars(skip)]
    pub ca_file: Removed,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            profile: CryptoProfile::default(),
            exception: None,
            cert_file: None,
            key_file: None,
            ca_files: Vec::new(),
            client_auth: "none".to_string(),
            cert_secret: None,
            key_secret: None,
            ca_secret: None,
            refresh_interval_secs: None,
            ca_file: Removed,
        }
    }
}

/// The error for a TLS key the `tls` sections replaced. Any value for it fails
/// the load, so a config written for the old shape can't run with its CA or
/// client certificate dropped.
fn removed<E: serde::de::Error>(old: &str, new: &str) -> E {
    E::custom(format!("`{old}` is removed: set {new}"))
}

fn removed_listener_ca_file<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<Removed, D::Error> {
    Err(removed("ca_file", "ca_files, a list"))
}

fn removed_kafka_ca_file<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<Removed, D::Error> {
    Err(removed("ca_file", "ca_paths with trust: bundle"))
}

fn removed_kafka_cert_file<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<Removed, D::Error> {
    Err(removed("cert_file", "client_cert_path"))
}

fn removed_kafka_key_file<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<Removed, D::Error> {
    Err(removed("key_file", "client_key_path"))
}

/// How a listener authenticates a request.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    /// No authentication required.
    #[default]
    None,
    /// Header-based authentication (static values).
    Header,
    /// Bearer token authentication (supports secret manager).
    Bearer,
    /// mTLS client certificate authentication.
    Mtls,
    /// Both header/bearer and mTLS required.
    Both,
}

impl AuthMode {
    /// The name the config spells this mode with.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Header => "header",
            Self::Bearer => "bearer",
            Self::Mtls => "mtls",
            Self::Both => "both",
        }
    }

    /// Whether this mode's certificate half is checked, which only the TLS
    /// handshake does.
    #[must_use]
    pub const fn requires_client_certificate(self) -> bool {
        matches!(self, Self::Mtls | Self::Both)
    }
}

impl std::fmt::Display for AuthMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// Authentication configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct AuthConfig {
    /// Auth mode: `none`, `header`, `bearer`, `mtls` or `both`.
    pub mode: AuthMode,

    /// List of accepted headers (any one must match).
    /// Each entry defines a header name and its allowed values.
    pub accepted_headers: Vec<AcceptedHeader>,

    /// Bearer token configuration.
    pub bearer: BearerConfig,

    /// Legacy: Single header name for header-based auth.
    /// Deprecated: Use `accepted_headers` instead.
    #[serde(default)]
    pub header_name: String,

    /// Legacy: Allowed header values for single header.
    /// Deprecated: Use `accepted_headers` instead.
    #[serde(default)]
    pub header_values: Vec<SensitiveString>,
}

fn default_true() -> bool {
    true
}

/// Bearer token authentication configuration.
#[derive(Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct BearerConfig {
    /// Static tokens (for dev/simple deployments).
    /// In production, use `secret_source` instead.
    ///
    /// Each entry is `<credential-id>:<token>`, or a bare `<token>` bound to
    /// no org. The id names the credential in `ingest_bindings.credentials`.
    #[serde(default)]
    pub tokens: Vec<SensitiveString>,

    /// Secret source for dynamic token loading.
    /// Format: `provider:path[:key]` (e.g. "vault:secret/auth:bearer_tokens").
    /// The secret holds entries as `tokens` takes them, one per line. A comma
    /// is part of a token, never a separator.
    pub secret_source: Option<String>,

    /// Seconds between reads of `secret_source`. 0 reads it at startup and on
    /// each config reload alone. A failed read keeps the tokens in use.
    /// Default: 300 (5 minutes)
    pub refresh_interval_secs: u64,
}

impl Default for BearerConfig {
    fn default() -> Self {
        Self {
            tokens: Vec::new(),
            secret_source: None,
            refresh_interval_secs: 300,
        }
    }
}

/// `config-check` prints this Debug dump, and scalo's masker does not match a
/// `tokens:` field name, so the values are redacted here.
impl std::fmt::Debug for BearerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BearerConfig")
            .field("tokens", &format_args!("<{} redacted>", self.tokens.len()))
            .field("secret_source", &self.secret_source)
            .field("refresh_interval_secs", &self.refresh_interval_secs)
            .finish()
    }
}

/// Defines an accepted authentication header.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AcceptedHeader {
    /// Header name (e.g., "x-hyperi-agent", "Authorization").
    pub name: String,

    /// Allowed values for this header. An empty list refuses the config.
    #[serde(default)]
    pub values: Vec<SensitiveString>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: AuthMode::None,
            accepted_headers: vec![],
            bearer: BearerConfig::default(),
            // Legacy fields for backwards compatibility
            header_name: String::new(),
            header_values: Vec::new(),
        }
    }
}

impl AuthConfig {
    /// The headers header auth accepts: `accepted_headers` plus the legacy
    /// `header_name`. Nothing is added implicitly.
    pub fn effective_headers(&self) -> Vec<AcceptedHeader> {
        let mut headers = self.accepted_headers.clone();

        // Add legacy header if configured and not empty
        if !self.header_name.is_empty() {
            let already_exists = headers.iter().any(|h| h.name == self.header_name);
            if !already_exists {
                headers.push(AcceptedHeader {
                    name: self.header_name.clone(),
                    values: self.header_values.clone(),
                });
            }
        }

        headers
    }
}

/// gRPC server configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GrpcConfig {
    /// Enable gRPC server.
    pub enabled: bool,

    /// Bind address for gRPC.
    pub bind_address: String,

    /// TLS configuration for gRPC server.
    pub tls: TlsConfig,

    /// Authentication configuration for gRPC server.
    pub auth: AuthConfig,

    /// Largest decoded push the server takes, in bytes.
    pub max_message_size: usize,

    /// Answer a push only once every destination confirmed its events
    /// (default on). Off answers once they are queued.
    pub acknowledgements: AcknowledgementsConfig,
}

/// The largest decoded gRPC message the receiver's gRPC listeners take.
pub const DEFAULT_GRPC_MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: "0.0.0.0:6000".to_string(),
            tls: TlsConfig::default(),
            auth: AuthConfig {
                mode: AuthMode::None,
                ..AuthConfig::default()
            },
            max_message_size: DEFAULT_GRPC_MAX_MESSAGE_SIZE,
            acknowledgements: AcknowledgementsConfig::default(),
        }
    }
}

/// OTLP (OpenTelemetry Protocol) receiver configuration.
#[cfg(feature = "otlp")]
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct OtlpConfig {
    /// Enable OTLP receiver.
    pub enabled: bool,

    /// Bind address for OTLP gRPC (standard port 4317).
    pub grpc_bind_address: String,

    /// Bind address for OTLP HTTP (standard port 4318).
    pub http_bind_address: String,

    /// Conversion mode: `hyperdx` (default) or `generic`.
    ///
    /// - `hyperdx`: JSON matching the OTel ClickHouse exporter schema
    ///   for direct dfe-hyperdx compatibility.
    /// - `generic`: Normalised JSON envelope with routing fields.
    pub mode: OtlpMode,

    /// TLS configuration for OTLP endpoints.
    pub tls: TlsConfig,

    /// Authentication configuration for OTLP endpoints.
    pub auth: AuthConfig,

    /// Largest decoded export the gRPC endpoint takes, in bytes.
    pub max_message_size: usize,

    /// Answer an export, on either endpoint, only once every destination
    /// confirmed its records (default on). Off answers once they are queued.
    pub acknowledgements: AcknowledgementsConfig,

    /// The longest an HTTP export is held for its destinations to confirm, in
    /// milliseconds. OTel exporters give up after 10 s by default, so a longer
    /// hold keeps the bytes of a request nobody is waiting on. Raise it with
    /// the exporters' `timeout`. A gRPC export is bounded by its own
    /// `grpc-timeout` instead. A relay site's block isn't bounded by this: it
    /// is held up to 25 s.
    pub http_max_hold_ms: u64,
}

/// The OTLP HTTP hold: a second inside the OTel exporters' 10 s default timeout.
#[cfg(feature = "otlp")]
pub const DEFAULT_OTLP_HTTP_MAX_HOLD_MS: u64 = 9_000;

#[cfg(feature = "otlp")]
impl Default for OtlpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            grpc_bind_address: "0.0.0.0:4317".to_string(),
            http_bind_address: "0.0.0.0:4318".to_string(),
            mode: OtlpMode::HyperDx,
            tls: TlsConfig::default(),
            auth: AuthConfig {
                mode: AuthMode::None,
                ..AuthConfig::default()
            },
            max_message_size: DEFAULT_GRPC_MAX_MESSAGE_SIZE,
            acknowledgements: AcknowledgementsConfig::default(),
            http_max_hold_ms: DEFAULT_OTLP_HTTP_MAX_HOLD_MS,
        }
    }
}

/// Lumberjack v2 (Beats) protocol configuration.
///
/// Accepts data from Elastic Beats agents (Filebeat, Winlogbeat, etc.)
/// over the Lumberjack v2 wire protocol on TCP/TLS.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct LumberjackConfig {
    /// Enable Lumberjack/Beats receiver.
    pub enabled: bool,

    /// Bind address for Lumberjack TCP listener (standard port 5044).
    pub bind_address: String,

    /// TLS configuration (Beats clients typically require TLS).
    pub tls: TlsConfig,

    /// Authentication configuration.
    pub auth: AuthConfig,

    /// Start without client certificates, accepting every client that can
    /// reach the port. Without it, an enabled listener refuses to start unless
    /// `tls.client_auth` is `required`.
    pub accept_unauthenticated: bool,

    /// Acknowledge a window only once every destination confirmed its events
    /// (default on). Off acknowledges once they are queued.
    pub acknowledgements: AcknowledgementsConfig,

    /// Seconds a connection may be quiet before keepalive probes start, one
    /// probe per this interval. 0 turns keepalive off.
    pub tcp_keepalive_secs: u64,

    /// How long a connection may go with no frame before it is closed, in
    /// milliseconds. A frame part way in is the frame timeout's
    /// (`server.connections.frame_timeout_ms`). 0, the default, keeps idle
    /// connections.
    pub idle_timeout_ms: u64,
}

impl Default for LumberjackConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: "0.0.0.0:5044".to_string(),
            tls: TlsConfig::default(),
            auth: AuthConfig {
                mode: AuthMode::None,
                ..AuthConfig::default()
            },
            accept_unauthenticated: false,
            acknowledgements: AcknowledgementsConfig::default(),
            tcp_keepalive_secs: 60,
            idle_timeout_ms: 0,
        }
    }
}

/// Splunk HEC (HTTP Event Collector) receiver configuration.
///
/// Accepts data from Splunk forwarders and HTTP clients over the HEC protocol.
/// Supports both `Authorization: Splunk <token>` and `Authorization: Bearer <token>`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SplunkHecConfig {
    /// Enable Splunk HEC receiver.
    pub enabled: bool,

    /// Bind address for Splunk HEC HTTP listener (standard port 8088).
    pub bind_address: String,

    /// Maximum request body size in bytes.
    pub max_body_size: usize,

    /// Request timeout in milliseconds.
    pub request_timeout_ms: u64,

    /// TLS configuration.
    pub tls: TlsConfig,

    /// Authentication configuration.
    pub auth: AuthConfig,

    /// Raw-payload capture override (inherits the common `raw_capture` block).
    ///
    /// Applies to `/services/collector/raw`, where `_raw` carries the original
    /// line bytes. An `/event` payload is JSON, which the loader keeps whole in
    /// `_json`, so it is never copied into `_raw`.
    pub raw_capture: RawCaptureConfig,

    /// Answer a request only once every destination confirmed its events
    /// (default on). Off answers once they are queued.
    pub acknowledgements: AcknowledgementsConfig,

    /// Autoparse on `/services/collector/raw`: a line a format takes is sent
    /// as its fields under the format's name in place of `message` (off by
    /// default). `/event` is never parsed. `autowash` is the same key. See
    /// [`autoparse`].
    #[serde(alias = "autowash")]
    pub autoparse: AutoparseConfig,
}

impl Default for SplunkHecConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: "0.0.0.0:8088".to_string(),
            max_body_size: 10 * 1024 * 1024,
            request_timeout_ms: 30_000,
            raw_capture: RawCaptureConfig::default(),
            tls: TlsConfig::default(),
            auth: AuthConfig {
                mode: AuthMode::None,
                ..AuthConfig::default()
            },
            acknowledgements: AcknowledgementsConfig::default(),
            autoparse: AutoparseConfig::default(),
        }
    }
}

/// Syslog receiver configuration (RFC 5424 + RFC 3164).
///
/// Accepts syslog messages over UDP, TCP, and TLS/TCP.
/// Auto-detects message format (RFC 5424 vs RFC 3164) per message.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SyslogConfig {
    /// Enable syslog receiver.
    pub enabled: bool,

    /// Bind address for UDP listener (standard port 514).
    pub udp_bind_address: String,

    /// Bind address for TCP listener (standard port 514).
    pub tcp_bind_address: String,

    /// Bind address for TLS/TCP listener (standard port 6514, RFC 5425).
    pub tls_bind_address: String,

    /// Maximum syslog message size in bytes. A larger message is counted as
    /// dropped and skipped, and the connection carries on.
    pub max_message_size: usize,

    /// Largest octet count read as one on TCP and TLS (RFC 6587), in bytes.
    /// A message over `max_message_size` with a count up to this is skipped
    /// by its count. A count above it is not trusted, and that frame is read
    /// as an LF-terminated line. Never below `max_message_size`.
    pub max_frame_size: usize,

    /// The UTC offset for an RFC 3164 stamp that carries none: `UTC`, or an
    /// offset like `+10:00`. RFC 5424 and RFC 3339 stamps keep their own.
    pub timezone: UtcOffset,

    /// UDP socket receive buffer (`SO_RCVBUF`), in bytes. The kernel may grant
    /// less, capped by `net.core.rmem_max`, and the listener logs what it got.
    /// Datagrams the full buffer cannot take count as dropped, reason `kernel`.
    pub udp_recv_buffer_size: usize,

    /// Most datagrams read in one go and handed to the pipeline as one batch.
    pub udp_batch_size: usize,

    /// Most bytes of UDP datagrams read and not yet through the pipeline, per
    /// UDP listener, on top of the pod's other memory. A read that doesn't fit
    /// counts as dropped, reason `queue_full`. Must not be 0.
    pub udp_queue_size: usize,

    /// Seconds a TCP or TLS connection may be quiet before keepalive probes
    /// start, one probe per this interval. 0 turns keepalive off.
    pub tcp_keepalive_secs: u64,

    /// How long a TCP or TLS connection may go with no frame before it is
    /// closed, in milliseconds. A frame part way in is the frame timeout's
    /// (`server.connections.frame_timeout_ms`). 0 keeps idle connections.
    pub idle_timeout_ms: u64,

    /// TLS configuration (for secure syslog on port 6514).
    pub tls: TlsConfig,

    /// Authentication configuration.
    pub auth: AuthConfig,

    /// Start the UDP and plain TCP listeners, which accept every sender that
    /// can reach them. Required whenever syslog is enabled: neither has a
    /// handshake to authenticate at.
    pub accept_unauthenticated: bool,

    /// Add `message_xml` beside `message` when the message is XML (it opens
    /// with `<`): the whole document as one JSON object, read with the `xml`
    /// block's defaults and a SOAP envelope as plain XML. A message that
    /// opens with `<` and does not parse is counted as a parse failure and
    /// keeps its `message` alone. Off by default.
    pub message_xml: bool,

    /// Raw-payload capture override (inherits the common `raw_capture` block).
    ///
    /// The strongest case for capture: `_raw` holds the wire line including
    /// the PRI and header, none of which survives into the parsed envelope.
    pub raw_capture: RawCaptureConfig,

    /// Autoparse on the message: one a format takes is sent as its fields
    /// under the format's name in place of `message`, and one that is a JSON
    /// document goes under `json` as it is (off by default). `autowash` is the
    /// same key. See [`autoparse`].
    #[serde(alias = "autowash")]
    pub autoparse: AutoparseConfig,
}

impl Default for SyslogConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            udp_bind_address: "0.0.0.0:514".to_string(),
            tcp_bind_address: "0.0.0.0:514".to_string(),
            tls_bind_address: "0.0.0.0:6514".to_string(),
            max_message_size: crate::server::syslog::framing::DEFAULT_MAX_LENGTH,
            max_frame_size: crate::server::syslog::framing::DEFAULT_MAX_FRAME,
            timezone: UtcOffset::default(),
            udp_recv_buffer_size: 8 * 1024 * 1024,
            udp_batch_size: 64,
            udp_queue_size: 16 * 1024 * 1024,
            tcp_keepalive_secs: 60,
            idle_timeout_ms: 600_000,
            raw_capture: RawCaptureConfig::default(),
            tls: TlsConfig::default(),
            auth: AuthConfig {
                mode: AuthMode::None,
                ..AuthConfig::default()
            },
            accept_unauthenticated: false,
            message_xml: false,
            autoparse: AutoparseConfig::default(),
        }
    }
}

/// Prometheus Remote Write receiver configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct PrometheusRwConfig {
    /// Enable Prometheus Remote Write receiver.
    pub enabled: bool,

    /// Bind address for HTTP listener.
    pub bind_address: String,

    /// Output mode: `native` (default), `otel` or `hyperdx`.
    /// - `native`: Flat JSON with labels as top-level fields.
    /// - `otel`: Generic OTel JSON envelope (snake_case, RFC 3339).
    /// - `hyperdx`: dfe-hyperdx ClickHouse-compatible JSON (PascalCase, DateTime64).
    pub mode: PrometheusRwMode,

    /// Maximum request body size in bytes.
    pub max_body_size: usize,

    /// Request timeout in milliseconds.
    pub request_timeout_ms: u64,

    /// TLS configuration.
    pub tls: TlsConfig,

    /// Authentication configuration.
    pub auth: AuthConfig,

    /// Answer a write only once every destination confirmed its samples
    /// (default on). Off answers once they are queued.
    pub acknowledgements: AcknowledgementsConfig,
}

impl Default for PrometheusRwConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: "0.0.0.0:9091".to_string(),
            mode: PrometheusRwMode::Native,
            max_body_size: 10 * 1024 * 1024,
            request_timeout_ms: 30_000,
            tls: TlsConfig::default(),
            auth: AuthConfig {
                mode: AuthMode::None,
                ..AuthConfig::default()
            },
            acknowledgements: AcknowledgementsConfig::default(),
        }
    }
}

/// Fluent Forward protocol configuration.
///
/// Accepts data from Fluentd and Fluent Bit agents over the Forward
/// protocol (msgpack over TCP) on the standard port 24224.
///
/// There is no `auth` block: the Forward frames this handler reads carry no
/// credential. Close the port at the handshake with `tls.client_auth:
/// required`, or set `accept_unauthenticated` and restrict the senders with a
/// `server.ip_filter` allowlist.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct FluentConfig {
    /// Enable Fluent Forward receiver.
    pub enabled: bool,

    /// Bind address for TCP listener (standard port 24224).
    pub bind_address: String,

    /// Maximum message size in bytes.
    pub max_message_size: usize,

    /// TLS configuration.
    pub tls: TlsConfig,

    /// Start without client certificates, accepting every client that can
    /// reach the port. Without it, an enabled listener refuses to start unless
    /// `tls.client_auth` is `required`.
    pub accept_unauthenticated: bool,

    /// Acknowledge a chunk, or read past a message without one, only once
    /// every destination confirmed its records (default on). Off does so once
    /// they are queued.
    pub acknowledgements: AcknowledgementsConfig,

    /// Seconds a connection may be quiet before keepalive probes start, one
    /// probe per this interval. 0 turns keepalive off.
    pub tcp_keepalive_secs: u64,

    /// How long a connection may go with no frame before it is closed, in
    /// milliseconds. A frame part way in is the frame timeout's
    /// (`server.connections.frame_timeout_ms`). 0, the default, keeps idle
    /// connections.
    pub idle_timeout_ms: u64,
}

impl Default for FluentConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: "0.0.0.0:24224".to_string(),
            max_message_size: 32 * 1024 * 1024,
            tls: TlsConfig::default(),
            accept_unauthenticated: false,
            acknowledgements: AcknowledgementsConfig::default(),
            tcp_keepalive_secs: 60,
            idle_timeout_ms: 0,
        }
    }
}

/// GELF (Graylog Extended Log Format) receiver configuration.
///
/// Accepts GELF messages over TCP (null-byte delimited JSON)
/// on the standard port 12201.
///
/// There is no `auth` block: GELF has no in-protocol authentication. Close the
/// port at the handshake with `tls.client_auth: required`, or set
/// `accept_unauthenticated` and restrict the senders with a `server.ip_filter`
/// allowlist.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GelfConfig {
    /// Enable GELF receiver.
    pub enabled: bool,

    /// Bind address for TCP listener (standard port 12201).
    pub bind_address: String,

    /// Maximum message size in bytes.
    pub max_message_size: usize,

    /// TLS configuration.
    pub tls: TlsConfig,

    /// Start without client certificates, accepting every client that can
    /// reach the port. Without it, an enabled listener refuses to start unless
    /// `tls.client_auth` is `required`.
    pub accept_unauthenticated: bool,

    /// Seconds a connection may be quiet before keepalive probes start, one
    /// probe per this interval. 0 turns keepalive off.
    pub tcp_keepalive_secs: u64,

    /// How long a connection may go with no frame before it is closed, in
    /// milliseconds. A frame part way in is the frame timeout's
    /// (`server.connections.frame_timeout_ms`). 0, the default, keeps idle
    /// connections.
    pub idle_timeout_ms: u64,
}

impl Default for GelfConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: "0.0.0.0:12201".to_string(),
            max_message_size: 1024 * 1024,
            tls: TlsConfig::default(),
            accept_unauthenticated: false,
            tcp_keepalive_secs: 60,
            idle_timeout_ms: 0,
        }
    }
}

/// Generic authenticated webhook intake.
///
/// One `POST /webhook/{caller}` route per declared caller. Each caller is a
/// product that pushes events (an alert rule, a SaaS notification hook) and
/// carries its own secret, its own topic and its own body fields, so callers
/// never share a credential and a wrong secret is only ever tried against the
/// caller the path names.
///
/// With `bind_address` unset the routes are served on the main ingest listener
/// under `server.tls`, `server.ip_filter` and `server.rate_limit`. Set it and
/// the intake gets its own listener under `webhook.tls`, so a deployment can
/// expose only this port to a product's egress and keep `/ingest` internal;
/// `server.ip_filter`, `server.rate_limit` and `server.max_concurrent_requests`
/// still apply to it.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct WebhookConfig {
    /// Enable the webhook intake.
    pub enabled: bool,

    /// Own listener address. Unset shares the main ingest listener.
    pub bind_address: Option<String>,

    /// Maximum request body size in bytes. Alerts are small; agents that post
    /// bulk data use `/ingest`, so this is deliberately far below
    /// `server.max_body_size`.
    pub max_body_size: usize,

    /// Request timeout in milliseconds, on either listener. It bounds the
    /// held answer, so the default keeps the hold past the Kafka message
    /// timeout.
    pub request_timeout_ms: u64,

    /// TLS for the own listener. Refused when `bind_address` is unset, since
    /// the shared listener is under `server.tls`.
    pub tls: TlsConfig,

    /// The callers, one entry per product.
    pub callers: Vec<WebhookCallerConfig>,

    /// Answer a request only once Kafka confirmed its records (default on).
    /// Off answers once they are queued.
    pub acknowledgements: AcknowledgementsConfig,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: None,
            max_body_size: 1024 * 1024,
            request_timeout_ms: 30_000,
            tls: TlsConfig::default(),
            callers: Vec::new(),
            acknowledgements: AcknowledgementsConfig::default(),
        }
    }
}

/// One webhook caller: a product identity, its secret, its topic.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct WebhookCallerConfig {
    /// The path segment (`POST /webhook/{name}`) and the `_source` stamped on
    /// every record. Lowercase letters, digits, `_` and `-` only.
    pub name: String,

    /// Kafka topic the caller's records land on, verbatim -- no
    /// `routing.topic_suffix` is applied.
    pub topic: String,

    /// How the caller authenticates.
    pub auth: WebhookAuthConfig,

    /// Whether a body is one record or a JSON array of records.
    pub body: WebhookBody,

    /// Optional CEL expression over the record; a false result drops it. An
    /// empty string keeps every record. Compiled once at load.
    pub filter: String,
}

impl Default for WebhookCallerConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            topic: String::new(),
            auth: WebhookAuthConfig::default(),
            body: WebhookBody::Single,
            filter: String::new(),
        }
    }
}

/// Per-caller authentication.
///
/// `hmac` is the strong mode: the product signs `"{timestamp}.{body}"` with
/// HMAC-SHA256 and the timestamp must be within `tolerance_secs` of the
/// receiver's clock, so a captured request cannot be replayed later. `header`
/// is for products that can only attach static headers to a webhook (runZero
/// alert rules are one): the named header carries a shared secret compared as
/// a SHA-256 hash, exactly as bearer tokens are. It has no integrity or replay
/// protection, which is why it is opt-in per caller rather than the default.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct WebhookAuthConfig {
    /// `hmac` or `header`.
    pub mode: WebhookAuthMode,

    /// Where the secret lives: `provider:path[:key]` as for bearer tokens
    /// (`file:`, `vault:` / `bao:` / `openbao:`, `aws:`, `env:`). Required. There is no
    /// static secret field on purpose: a secret in YAML surfaces in the
    /// config-schema dump and in every `config-check`.
    pub secret_source: String,

    /// Refresh interval for the secret in seconds.
    pub refresh_interval_secs: u64,

    /// `hmac`: the header carrying the signature (`sha256=<hex>` or bare
    /// hex). `header`: the header carrying the shared secret.
    pub header: String,

    /// `hmac` only: the header carrying the unix-seconds timestamp that was
    /// signed with the body.
    pub timestamp_header: String,

    /// `hmac` only: how far the signed timestamp may be from the receiver's
    /// clock, in seconds, in either direction.
    pub tolerance_secs: u64,
}

impl Default for WebhookAuthConfig {
    fn default() -> Self {
        Self {
            mode: WebhookAuthMode::Hmac,
            secret_source: String::new(),
            refresh_interval_secs: 300,
            header: "x-signature".to_string(),
            timestamp_header: "x-timestamp".to_string(),
            tolerance_secs: 300,
        }
    }
}

/// The two ways a webhook caller can prove itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum WebhookAuthMode {
    /// HMAC-SHA256 over `"{timestamp}.{body}"`, with a replay window.
    Hmac,
    /// A static header carrying a shared secret.
    Header,
}

/// What one POST body holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum WebhookBody {
    /// One JSON object, one record.
    Single,
    /// A JSON array; every element is a record.
    Array,
}

impl WebhookConfig {
    /// Refuse a webhook section that would start and then not do what it says.
    ///
    /// Only runs its checks when the intake is enabled -- a disabled block is
    /// inert, which is the one case where inert is honest.
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.callers.is_empty() {
            return Err(Error::Config(
                "webhook.enabled is true but webhook.callers is empty -- the intake \
                 would answer 404 to everything"
                    .into(),
            ));
        }
        if self.bind_address.is_none() && self.tls.enabled {
            return Err(Error::Config(
                "webhook.tls.enabled is true but webhook.bind_address is unset -- the \
                 shared ingest listener is under server.tls, so this block would \
                 configure nothing. Set webhook.bind_address for an own TLS listener"
                    .into(),
            ));
        }
        if let Some(addr) = &self.bind_address
            && addr.parse::<std::net::SocketAddr>().is_err()
        {
            return Err(Error::Config(format!(
                "webhook.bind_address '{addr}' is not a socket address"
            )));
        }
        if self.max_body_size == 0 {
            return Err(Error::Config(
                "webhook.max_body_size must be greater than zero".into(),
            ));
        }

        let mut seen = std::collections::HashSet::new();
        for caller in &self.callers {
            let scope = format!("webhook.callers[{}]", caller.name);
            if caller.name.is_empty() {
                return Err(Error::Config("webhook.callers[].name is required".into()));
            }
            if !caller
                .name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
            {
                return Err(Error::Config(format!(
                    "{scope}.name must be lowercase letters, digits, '_' or '-' -- it is a \
                     path segment and the record's _source"
                )));
            }
            if !seen.insert(caller.name.as_str()) {
                return Err(Error::Config(format!(
                    "{scope} is declared twice -- one route cannot serve two callers"
                )));
            }
            if caller.topic.is_empty() {
                return Err(Error::Config(format!("{scope}.topic is required")));
            }
            if caller.auth.secret_source.is_empty() {
                return Err(Error::Config(format!(
                    "{scope}.auth.secret_source is required -- every caller carries its \
                     own secret, and there is no static secret field"
                )));
            }
            if caller.auth.header.is_empty() {
                return Err(Error::Config(format!("{scope}.auth.header is required")));
            }
            if http::HeaderName::from_bytes(caller.auth.header.as_bytes()).is_err() {
                return Err(Error::Config(format!(
                    "{scope}.auth.header '{}' is not a valid header name",
                    caller.auth.header
                )));
            }
            if caller.auth.mode == WebhookAuthMode::Hmac {
                if caller.auth.timestamp_header.is_empty() {
                    return Err(Error::Config(format!(
                        "{scope}.auth.timestamp_header is required in hmac mode -- the \
                         timestamp is what stops a captured request being replayed"
                    )));
                }
                if http::HeaderName::from_bytes(caller.auth.timestamp_header.as_bytes()).is_err() {
                    return Err(Error::Config(format!(
                        "{scope}.auth.timestamp_header '{}' is not a valid header name",
                        caller.auth.timestamp_header
                    )));
                }
                if caller.auth.tolerance_secs == 0 {
                    return Err(Error::Config(format!(
                        "{scope}.auth.tolerance_secs must be greater than zero"
                    )));
                }
            }
            if !caller.filter.trim().is_empty() {
                let errors = scalo::expression::validate(&caller.filter);
                if !errors.is_empty() {
                    return Err(Error::Config(format!(
                        "{scope}.filter is not a valid CEL expression: {}",
                        errors.join("; ")
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Validation configuration.
///
/// JSON is the only payload format: a record that is not JSON is refused with a
/// 400 and counted. In a body where another record was taken it goes to the DLQ
/// instead, and the answer is 200.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ValidationConfig {
    /// Required fields (reject if missing).
    pub required_fields: Vec<String>,

    /// Send a record missing a required field to the DLQ instead of refusing it.
    pub dlq_on_invalid: bool,
}

impl Default for ValidationConfig {
    fn default() -> Self {
        Self {
            required_fields: vec![],
            dlq_on_invalid: true,
        }
    }
}

/// Routing configuration.
///
/// An unknown key is refused: a routing key nothing reads would change where
/// records land without a word.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RoutingConfig {
    /// The `_source` a record takes when no rule sets one, unless its listener
    /// wrote one itself.
    pub default_source: String,

    /// The `_org_id` a record whose sender is bound to no org takes, and the
    /// only org such a sender's records may land in.
    pub default_org_id: String,

    /// Suffix appended to source to form topic name.
    pub topic_suffix: String,

    /// Source-to-topic remapping (optional).
    #[serde(default)]
    pub source_to_topic: HashMap<String, String>,

    /// Whether a sender may set `_org_id`, the field that picks the tenant downstream.
    #[serde(default)]
    pub source_org_id: SourceOrgId,

    /// Whether routed records get `_timestamp_received` and `_source`, and the
    /// `_source` rules choose their destination. Off, a record is stamped with
    /// its `_org_id` alone and takes the default destination. Independent of
    /// authentication. Default: true.
    pub enrich: bool,

    /// DLQ configuration.
    pub dlq: DlqConfig,
}

/// The orgs each ingest principal's records may land in.
///
/// A record's `_org_id` is held to its sender's binding: one the rules set
/// outside it is replaced by the binding's default. A credential or listener
/// with no entry may assign `routing.default_org_id` alone.
///
/// ```yaml
/// ingest_bindings:
///   credentials:
///     acme-agents: { orgs: [acme, acme-dev], default_org: acme }
///   listeners:
///     syslog: { orgs: [netops] }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct IngestBindingsConfig {
    /// By credential id: the id a bearer token carries in its entry, or a
    /// webhook caller's name.
    pub credentials: std::collections::BTreeMap<String, OrgBinding>,

    /// By listener, for a request that carries no credential the receiver can
    /// name: `http`, `grpc`, `otlp`, `splunk_hec`, `prometheus_rw`, `syslog`,
    /// `fluent`, `lumberjack`, `gelf`, `one_way_udp`, `kafka_in`, `netflow`, `sflow`.
    pub listeners: std::collections::BTreeMap<Listener, OrgBinding>,
}

/// The orgs one principal's records may land in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct OrgBinding {
    /// The orgs a record may land in.
    pub orgs: Vec<String>,

    /// The org a record takes when no rule picks one of `orgs`. Unset is the
    /// first of `orgs`.
    pub default_org: Option<String>,

    /// The credential is a relay's: a receiver at another site. It has this in
    /// place of `orgs`, and is taken on `POST /ingest` and both OTLP ports.
    pub relay: Option<crate::relay::config::RelayBinding>,
}

/// What the receiver does with an `_org_id` the sender put in the record.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum SourceOrgId {
    /// Remove it, so only DFE's own org rules set the tenant.
    #[default]
    Disallow,
    /// Keep it.
    Allow,
}

/// The org a record lands in when nothing binds its sender.
pub const DEFAULT_ORG_ID: &str = "default";

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            default_source: "main".to_string(),
            default_org_id: DEFAULT_ORG_ID.to_string(),
            topic_suffix: "_land".to_string(),
            source_to_topic: HashMap::new(),
            source_org_id: SourceOrgId::default(),
            enrich: true,
            dlq: DlqConfig::default(),
        }
    }
}

/// DLQ (Dead Letter Queue) configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct DlqConfig {
    /// Enable DLQ.
    pub enabled: bool,

    /// Backend mode: cascade (default), fan_out, file_only, kafka_only.
    pub mode: String,

    /// DLQ topic name: when non-empty, every Kafka DLQ write routes here
    /// (routing=common). Empty selects per-destination `{dest}{topic_suffix}`
    /// routing -- reachable via config file only (flat-env drops empty values).
    pub topic: String,

    /// Topic suffix for per-table routing.
    pub topic_suffix: String,

    /// File backend settings.
    pub file_enabled: bool,
    pub file_path: String,

    /// Rotate the DLQ file before a write that would take it past this many
    /// bytes. It rotates each day as well, and keeps a little under three
    /// quarters of this of one record, and 1 KiB at least. 0 = by day alone,
    /// each record whole.
    pub file_max_bytes: u64,

    /// Rotated DLQ files kept, the oldest deleted first. These and the one
    /// being written, each up to `file_max_bytes`, are the disk the file DLQ
    /// takes, so keep the total under the volume's limit. 0 = no limit but the
    /// 30 days every rotated file has.
    pub file_max_files: u32,

    /// Sync each write to the DLQ file to disk, so a dead letter that was
    /// confirmed outlives a power cut. It costs a disk flush a write. Unset is
    /// `true` when `wec.enabled` is, because a Windows host forgets what we
    /// acknowledge, and `false` otherwise.
    pub file_durable: Option<bool>,

    /// Kafka backend settings.
    pub kafka_enabled: bool,

    /// How long a DLQ flush or shutdown waits for Kafka to ack queued entries,
    /// in milliseconds: scalo's `KafkaDlqConfig::send_timeout_ms`. Unset keeps
    /// scalo's default.
    pub kafka_send_timeout_ms: Option<u64>,
}

/// Room in a DLQ file for an entry's own fields, beside its payload.
const DLQ_ENTRY_FIELDS: usize = 4 * 1024;

/// The least of a record the file DLQ keeps, however small its files.
const DLQ_LEAST_KEPT: usize = 1024;

/// Where the file DLQ writes by default, and where the deployment contract
/// mounts a writable volume for it.
pub const DEFAULT_DLQ_FILE_PATH: &str = "/var/spool/dfe/dlq";

impl Default for DlqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            mode: "cascade".to_string(),
            topic: "dfe_receiver_dlq".to_string(),
            topic_suffix: ".dlq".to_string(),
            file_enabled: true,
            file_path: DEFAULT_DLQ_FILE_PATH.to_string(),
            file_max_bytes: 32 << 20,
            file_max_files: 29,
            file_durable: None,
            kafka_enabled: true,
            kafka_send_timeout_ms: None,
        }
    }
}

impl DlqConfig {
    /// Convert to scalo DlqConfig for the unified DLQ module. `wec` settles an
    /// unset [`file_durable`](Self::file_durable).
    pub fn to_scalo_config(&self, wec: &WecConfig) -> scalo::dlq::DlqConfig {
        use scalo::dlq::{DlqMode, FileDlqConfig, KafkaDlqConfig, RotationPeriod};
        use scalo::io::FileWriteOptions;

        let mode = match self.mode.as_str() {
            "fan_out" => DlqMode::FanOut,
            "file_only" => DlqMode::FileOnly,
            "kafka_only" => DlqMode::KafkaOnly,
            "cascade" | "" => DlqMode::Cascade,
            other => {
                // A typo'd mode runs the default cascade, so it must not pass without a warning.
                tracing::warn!(mode = %other, "unknown dlq.mode, using cascade");
                DlqMode::Cascade
            }
        };

        let kafka_defaults = KafkaDlqConfig::default();
        let defaults = scalo::dlq::DlqConfig::default();
        let to_file = self.file_enabled && mode != DlqMode::KafkaOnly;
        let file_max_bytes = usize::try_from(self.file_max_bytes).unwrap_or(usize::MAX);
        scalo::dlq::DlqConfig {
            enabled: self.enabled,
            // The file holds what Kafka refuses for its size, up to what base64 makes a file of.
            max_payload_bytes: if to_file {
                let kept = file_max_bytes.saturating_sub(DLQ_ENTRY_FIELDS) / 4 * 3;
                (file_max_bytes > 0).then_some(kept.max(DLQ_LEAST_KEPT))
            } else {
                defaults.max_payload_bytes
            },
            // The file backend writes a batch in one piece, whatever its size. Beside a
            // Kafka backend the batch is worth more than the file's exact limit.
            batch_size: if mode == DlqMode::FileOnly || (to_file && !self.kafka_enabled) {
                1
            } else {
                defaults.batch_size
            },
            mode,
            file: FileDlqConfig {
                enabled: self.file_enabled,
                path: self.file_path.clone().into(),
                // The default count of hourly files would keep little over a day.
                rotation: RotationPeriod::Daily,
                write: FileWriteOptions {
                    max_bytes: (self.file_max_bytes > 0).then_some(self.file_max_bytes),
                    max_files: (self.file_max_files > 0).then_some(self.file_max_files),
                    durable: self.file_durable.unwrap_or(wec.enabled),
                    ..FileWriteOptions::default()
                },
                ..FileDlqConfig::default()
            },
            kafka: KafkaDlqConfig {
                enabled: self.kafka_enabled,
                topic_suffix: self.topic_suffix.clone(),
                common_topic: Some(self.topic.clone()),
                routing: if self.topic.is_empty() {
                    scalo::dlq::DlqRouting::PerTable
                } else {
                    scalo::dlq::DlqRouting::Common
                },
                send_timeout_ms: self
                    .kafka_send_timeout_ms
                    .unwrap_or(kafka_defaults.send_timeout_ms),
                ..kafka_defaults
            },
            ..defaults
        }
    }
}

impl KafkaConfig {
    /// Convert to scalo transport KafkaConfig with a given client ID suffix.
    fn to_scalo_config_with_suffix(&self, suffix: &str) -> scalo::transport::KafkaConfig {
        // Receiver's Kafka transports are produce-only (syslog -> Kafka). scalo
        // 2.9 dropped the explicit role field for a profile-based config: an
        // empty group (and no topics) means scalo builds no idle consumer (#44).
        let mut config = scalo::transport::KafkaConfig {
            brokers: self.brokers.clone(),
            client_id: format!("{}{}", self.client_id, suffix),
            group: String::new(),
            allow_insecure_transport: self.allow_insecure_transport,
            ..Default::default()
        };

        // SASL
        if let Some(ref sasl) = self.sasl
            && sasl.enabled
        {
            let protocol = if self.tls.enabled {
                "sasl_ssl"
            } else {
                "sasl_plaintext"
            };
            config.security_protocol = protocol.to_string();
            // librdkafka names mechanisms with hyphens, and the config documents underscores.
            config.sasl_mechanism = Some(sasl.mechanism.to_ascii_uppercase().replace('_', "-"));
            config.sasl_username = Some(sasl.username.clone());
            config.sasl_password = Some(sasl.password.clone());
        }

        // TLS
        if self.tls.enabled && self.sasl.as_ref().map_or(true, |s| !s.enabled) {
            config.security_protocol = "ssl".to_string();
        }
        config.tls = self.tls.client.clone();

        config.librdkafka_overrides = self.librdkafka_overrides.clone();

        config
    }

    /// The scalo client config for the main producer sink, checked as
    /// [`checked_client_config`] checks it.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the config names an unknown provider or a
    /// transport scalo refuses.
    pub fn to_scalo_kafka_config_for_producer(&self) -> Result<scalo::transport::KafkaConfig> {
        checked_client_config(self.to_scalo_config_with_suffix(""))
    }

    /// The scalo client config for the DLQ producer, checked as
    /// [`checked_client_config`] checks it.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the config names an unknown provider or a
    /// transport scalo refuses.
    pub fn to_scalo_kafka_config(&self) -> Result<scalo::transport::KafkaConfig> {
        checked_client_config(self.to_scalo_config_with_suffix("-dlq"))
    }
}

/// Apply `config`'s provider preset and refuse what scalo's `KafkaTransport`
/// refuses, before any client is built from it: a client built first could
/// send a PLAIN password in the clear before a later check refused it.
///
/// # Errors
///
/// [`Error::Config`] for an unknown provider, SASL PLAIN on anything but
/// `sasl_ssl` in any environment, and in production (`scalo::env::is_production`)
/// `ssl_skip_verify`, or an unencrypted transport without
/// `kafka.allow_insecure_transport`.
pub fn checked_client_config(
    mut config: scalo::transport::KafkaConfig,
) -> Result<scalo::transport::KafkaConfig> {
    config
        .apply_provider()
        .map_err(|e| Error::Config(format!("kafka: {e}")))?;
    config.validate(scalo::env::is_production()).map_err(|e| {
        Error::Config(format!(
            "{e} (the receiver sets security_protocol from kafka.tls.enabled and \
                 kafka.sasl.enabled)"
        ))
    })?;
    Ok(config)
}

/// The named destination set: where a record goes, by the `_source` the rules
/// gave it.
///
/// `kafka` and `loader` are always available without being declared -- the bus
/// (the record's own topic) and the app named by the `loader` block. Any other
/// name is declared here as a sibling key, so a source can send its records to
/// a transform's Push listener, or fan them out to several destinations at once:
///
/// ```yaml
/// destinations:
///   default: loader
///   sources:
///     orders: [transform-orders, archiver]
///   transform-orders:
///     grpc:
///       endpoint: "http://dfe-transform-orders:6000"
///   archiver:
///     grpc:
///       endpoint: "http://dfe-archiver:6000"
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct DestinationsConfig {
    /// Destination for a record whose source names none in `sources`. Unset, it is `loader` under the top-level `transport: grpc` and `kafka` otherwise.
    pub default: DestinationRef,

    /// Destinations by the `_source` a rule row set, so a record is labelled
    /// and routed by the one rule evaluation.
    pub sources: std::collections::BTreeMap<String, DestinationRef>,

    /// Declared destinations, keyed by name.
    #[serde(flatten)]
    pub named: std::collections::HashMap<String, DestinationSpec>,
}

/// The bus destination, available without being declared.
pub const BUS_DESTINATION: &str = "kafka";

/// The loader destination, available without being declared: it takes its
/// transport and address from the `loader` config block.
pub const LOADER_DESTINATION: &str = "loader";

/// The transports `loader.transport` accepts.
pub const LOADER_TRANSPORTS: [&str; 3] = [TRANSPORT_KAFKA, TRANSPORT_GRPC, DISCARD_TRANSPORT];

/// The transports that deliver a record somewhere.
pub const DELIVERING_LOADER_TRANSPORTS: [&str; 2] = [TRANSPORT_KAFKA, TRANSPORT_GRPC];

/// The transport that accepts a record and drops it. It exists so an ingest
/// test needs no broker; `Config::validate` refuses it, so it never starts.
pub const DISCARD_TRANSPORT: &str = "memory";

impl Default for DestinationsConfig {
    fn default() -> Self {
        Self {
            default: DestinationRef::from(BUS_DESTINATION),
            sources: std::collections::BTreeMap::new(),
            named: std::collections::HashMap::new(),
        }
    }
}

impl DestinationsConfig {
    /// Refuse a declared destination without exactly one transport, an empty
    /// destination list, and a name nothing declares: each leaves a matched
    /// record nowhere to go, found only under traffic, and an empty list
    /// answers it delivered.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] naming the key at fault.
    pub fn validate(&self) -> Result<()> {
        for (name, spec) in &self.named {
            match (&spec.grpc, &spec.kafka) {
                (Some(grpc), None) if grpc.endpoint.is_empty() => {
                    return Err(Error::Config(format!(
                        "destinations.{name}.grpc.endpoint is required"
                    )));
                }
                (Some(_), None) | (None, Some(_)) => {}
                _ => {
                    return Err(Error::Config(format!(
                        "destinations.{name} needs exactly one of grpc or kafka"
                    )));
                }
            }
        }
        let lists = std::iter::once(("default".to_string(), &self.default)).chain(
            self.sources
                .iter()
                .map(|(source, list)| (format!("sources.{source}"), list)),
        );
        for (key, list) in lists {
            if list.names().is_empty() {
                return Err(Error::Config(format!(
                    "destinations.{key} is an empty list: name at least one destination"
                )));
            }
        }
        for name in self.referenced_names() {
            if !self.named.contains_key(name)
                && name != BUS_DESTINATION
                && name != LOADER_DESTINATION
            {
                return Err(Error::Config(format!(
                    "destination '{name}' is not declared under destinations"
                )));
            }
        }
        Ok(())
    }

    /// Every destination name the config refers to, default and per source.
    pub fn referenced_names(&self) -> impl Iterator<Item = &str> {
        self.default
            .names()
            .iter()
            .chain(self.sources.values().flat_map(DestinationRef::names))
            .map(String::as_str)
    }

    /// Whether `name` resolves to the bus: the built-in `kafka`, or a declared
    /// destination with a `kafka` block.
    pub fn is_bus(&self, name: &str) -> bool {
        match self.named.get(name) {
            Some(spec) => spec.kafka.is_some(),
            None => name == BUS_DESTINATION,
        }
    }

    /// Whether any referenced destination reaches the bus, so the config needs
    /// brokers.
    pub fn uses_bus(&self) -> bool {
        self.referenced_names().any(|name| self.is_bus(name))
    }
}

/// One destination name, or a list of them to fan a matched record out to.
///
/// A fan-out is delivered when every destination has accepted it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum DestinationRef {
    /// A single destination name.
    One(String),
    /// Several destination names -- the record goes to all of them.
    Many(Vec<String>),
}

impl DestinationRef {
    /// The names, one or many.
    pub fn names(&self) -> &[String] {
        match self {
            Self::One(name) => std::slice::from_ref(name),
            Self::Many(names) => names,
        }
    }
}

impl Default for DestinationRef {
    fn default() -> Self {
        Self::One(BUS_DESTINATION.to_string())
    }
}

impl From<&str> for DestinationRef {
    fn from(name: &str) -> Self {
        Self::One(name.to_string())
    }
}

impl From<String> for DestinationRef {
    fn from(name: String) -> Self {
        Self::One(name)
    }
}

impl std::fmt::Display for DestinationRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.names().join(","))
    }
}

/// A declared destination: exactly one transport block.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct DestinationSpec {
    /// Deliver over gRPC to a scalo Push listener (a transform, the loader, the
    /// archiver).
    pub grpc: Option<GrpcDestination>,

    /// Deliver over the bus.
    pub kafka: Option<KafkaDestination>,
}

/// A gRPC destination -- the address of a scalo Push listener.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GrpcDestination {
    /// Endpoint URI, e.g. `http://dfe-transform-orders:6000`.
    pub endpoint: String,

    /// Whether the listener answers a push only once its records are durable.
    /// Set false for one that answers on receipt, as the archiver's direct
    /// listener does: every listener whose records can reach it then reports
    /// `best_effort` in `pipeline_delivery_guarantee`. Delivery is unchanged.
    #[serde(default = "default_true")]
    pub confirms_delivery: bool,

    /// Client TLS for an `https://` endpoint: scalo's client `tls` section. An
    /// `https://` endpoint with none takes scalo's defaults, and a section
    /// beside an `http://` endpoint is refused when the sink is built.
    #[serde(default)]
    pub tls: Option<scalo::tls_config::ClientTlsConfig>,
}

impl Default for GrpcDestination {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            confirms_delivery: true,
            tls: None,
        }
    }
}

/// A bus destination.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KafkaDestination {
    /// Fixed topic for this destination. Unset means the topic the record's
    /// source resolves to, which is what the built-in `kafka` destination does.
    pub topic: Option<String>,
}

/// Kafka producer configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KafkaConfig {
    /// Broker addresses.
    pub brokers: Vec<String>,

    /// Client ID.
    pub client_id: String,

    /// SASL configuration.
    pub sasl: Option<SaslConfig>,

    /// TLS configuration.
    pub tls: KafkaTlsConfig,

    /// Let production produce over `plaintext` or `sasl_plaintext`, for
    /// in-cluster traffic a mesh already encrypts. Default `false`. SASL PLAIN
    /// still needs TLS.
    pub allow_insecure_transport: bool,

    /// Raw librdkafka configuration overrides (highest priority), the one
    /// place producer batching, linger, compression and acks are tuned.
    pub librdkafka_overrides: std::collections::HashMap<String, String>,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        let mut overrides = std::collections::HashMap::new();
        // "0" rather than absent: scalo's producer profiles turn stats on at 1 s, and no context here reads them.
        overrides.insert("statistics.interval.ms".to_string(), "0".to_string());

        Self {
            // Empty on purpose: a bus destination with no brokers refuses to
            // boot in `validate` rather than dial a guessed localhost.
            brokers: vec![],
            client_id: "dfe-receiver".to_string(),
            sasl: None,
            tls: KafkaTlsConfig::default(),
            allow_insecure_transport: false,
            librdkafka_overrides: overrides,
        }
    }
}

/// SASL authentication configuration.
#[derive(Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SaslConfig {
    /// Enable SASL.
    pub enabled: bool,

    /// SASL mechanism (plain, scram_sha_256, scram_sha_512).
    pub mechanism: String,

    /// Username.
    pub username: String,

    /// Password, redacted wherever it is printed or serialised.
    pub password: SensitiveString,
}

impl std::fmt::Debug for SaslConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaslConfig")
            .field("enabled", &self.enabled)
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"***REDACTED***")
            .finish()
    }
}

/// Kafka TLS configuration: `enabled` beside scalo's client `tls` section
/// (`profile`, `exception`, `trust`, `ca_paths`, `client_cert_path`, `client_key_path`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KafkaTlsConfig {
    /// Enable TLS for Kafka.
    pub enabled: bool,

    /// The client TLS section. A private CA is `trust: bundle` with `ca_paths`.
    #[serde(flatten)]
    pub client: scalo::tls_config::ClientTlsConfig,

    /// Removed: `ca_paths` with `trust: bundle`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_kafka_ca_file")]
    #[schemars(skip)]
    pub ca_file: Removed,

    /// Removed: `client_cert_path`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_kafka_cert_file")]
    #[schemars(skip)]
    pub cert_file: Removed,

    /// Removed: `client_key_path`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_kafka_key_file")]
    #[schemars(skip)]
    pub key_file: Removed,
}

/// dfe-loader connection configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct LoaderConfig {
    /// Loader address, the manifest's `endpoints.push` port (apps.yaml).
    /// Override with grpc_endpoint to dial a different URI.
    pub address: String,

    /// Transport type, kafka or grpc. `memory` discards and is refused at startup. Unset, it is `grpc` under the top-level `transport: grpc` and `kafka` otherwise.
    pub transport: String,

    /// Per-RPC deadline for the gRPC loader client, in milliseconds (0 = none).
    /// The default sits inside the hold a listener gives its sender.
    pub timeout_ms: u64,

    /// gRPC endpoint URI for loader (only used when transport = "grpc").
    /// Defaults to `https://{address}` when `grpc_tls` is set, else
    /// `http://{address}`.
    pub grpc_endpoint: Option<String>,

    /// Client TLS for the gRPC loader: scalo's client `tls` section. Set, the
    /// derived endpoint is `https://`. A section beside an `http://`
    /// `grpc_endpoint` is refused when the sink is built.
    pub grpc_tls: Option<scalo::tls_config::ClientTlsConfig>,
}

impl Default for LoaderConfig {
    fn default() -> Self {
        Self {
            address: "dfe-loader:6000".to_string(),
            transport: TRANSPORT_KAFKA.to_string(),
            timeout_ms: crate::pipeline::acks::next_hop_deadline_ms(),
            grpc_endpoint: None,
            grpc_tls: None,
        }
    }
}

impl LoaderConfig {
    /// Returns the effective gRPC endpoint URI.
    ///
    /// Uses `grpc_endpoint` if set, otherwise derives `https://{address}` with
    /// `grpc_tls` set and `http://{address}` without.
    pub fn effective_grpc_endpoint(&self) -> String {
        if let Some(ref ep) = self.grpc_endpoint {
            ep.clone()
        } else if self.grpc_tls.is_some() {
            format!("https://{}", self.address)
        } else {
            format!("http://{}", self.address)
        }
    }
}

/// Debug file sink configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct FileSinkConfig {
    /// Enable writing all processed messages to a file.
    pub enabled: bool,

    /// Path to the output file (NDJSON format, appended).
    pub path: String,
}

impl Default for FileSinkConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            path: "/tmp/dfe-receiver-debug.ndjson".to_string(),
        }
    }
}

/// The in-memory queue a destination holds records in while its sink is
/// unavailable, and its optional disk spillover.
///
/// These settings bound that queue and nothing else. The 503 a listener
/// answers under process memory pressure comes from the memory guard, set by
/// `DFE_RECEIVER_MEMORY_LIMIT_BYTES` and `DFE_RECEIVER_MEMORY_PRESSURE_THRESHOLD`,
/// and from `self_regulation` when it is on.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct BufferConfig {
    /// Bytes the in-memory queue is sized from. 0 bounds the queue at 1000
    /// records instead.
    pub memory_limit: usize,

    /// Share of `memory_limit` the in-memory queue may hold (0.0-1.0). A record
    /// past it is refused and its request answered as retryable (HTTP 503,
    /// gRPC UNAVAILABLE). Unused while `memory_limit` is 0.
    pub pressure_threshold: f64,

    /// Optional disk spillover configuration.
    /// When enabled, messages are spilled to disk via scalo's TieredSink
    /// when the primary sink is unavailable (instead of in-memory only).
    #[serde(default)]
    pub spillover: SpilloverConfig,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            memory_limit: 0,
            pressure_threshold: 0.8,
            spillover: SpilloverConfig::default(),
        }
    }
}

/// Records the in-memory queue holds when `memory_limit` is auto-detected.
pub const DEFAULT_QUEUE_RECORDS: usize = 1000;

/// What the in-memory queue refuses at.
///
/// One bound, picked by the config: an auto-detected `memory_limit` gives the
/// queue no byte figure to work from, so it counts records instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueBound {
    /// Hold at most this many records.
    Records(usize),
    /// Hold at most this many queued payload bytes.
    Bytes(usize),
}

impl BufferConfig {
    /// The bound the in-memory queue refuses at, so an unreachable destination
    /// back-pressures the ingest instead of holding without limit.
    ///
    /// `pressure_threshold` is the share of `memory_limit` the queue may take,
    /// leaving the rest of the limit for records in flight.
    #[must_use]
    pub fn queue_bound(&self) -> QueueBound {
        if self.memory_limit == 0 {
            return QueueBound::Records(DEFAULT_QUEUE_RECORDS);
        }
        QueueBound::Bytes((self.memory_limit as f64 * self.pressure_threshold) as usize)
    }
}

/// Disk spillover configuration (opt-in, default disabled).
///
/// When enabled, failed sends are spilled to disk via scalo's TieredSink
/// instead of being held in an in-memory queue. This provides crash-resilient
/// buffering at the cost of disk I/O on the failure path.
///
/// Only records a listener answers at enqueue are spooled. With every enabled
/// listener holding its answer (`acknowledgements.enabled`, the default) no
/// spool is opened: the sender keeps its copy until a destination confirms it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
#[serde(default)]
pub struct SpilloverConfig {
    /// Enable disk spillover (default: false).
    pub enabled: bool,

    /// Directory for spool files. The bus spools under `kafka/` and each gRPC
    /// destination under `grpc/<name>/`, since two sinks cannot share a spool.
    pub path: std::path::PathBuf,

    /// Maximum filesystem usage percentage (0.0-1.0) before pausing spool writes.
    pub max_usage_percent: f64,

    /// How often to check disk usage, in seconds.
    pub poll_interval_secs: u64,

    /// Most bytes each sink's spool holds. Unset on Kubernetes, the cap is 90%
    /// of the size limit of the writable volume the spool sits on, and a spool
    /// on no such volume is refused at startup.
    pub max_spool_bytes: Option<u64>,
}

/// Where the disk spillover spools by default, and where the deployment
/// contract mounts a writable volume for it while spillover is on.
pub const DEFAULT_SPILLOVER_PATH: &str = "/var/spool/dfe-receiver";

fn default_spillover_path() -> std::path::PathBuf {
    std::path::PathBuf::from(DEFAULT_SPILLOVER_PATH)
}

fn default_max_usage_percent() -> f64 {
    0.8
}

fn default_poll_interval_secs() -> u64 {
    5
}

impl Default for SpilloverConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            path: default_spillover_path(),
            max_usage_percent: default_max_usage_percent(),
            poll_interval_secs: default_poll_interval_secs(),
            max_spool_bytes: None,
        }
    }
}

/// Scaling pressure configuration for KEDA autoscaling.
///
/// Configures the weighted composite metric that KEDA uses to scale the receiver.
/// Each component has a weight (relative importance) and saturation point (value
/// at which it contributes its full weight to the composite).
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ScalingConfig {
    /// Enable scaling pressure calculation.
    pub enabled: bool,

    /// Memory usage ratio that triggers the memory gate (0.0-1.0).
    pub memory_gate_threshold: f64,

    /// Weight for request rate component (default 0.30).
    pub weight_request_rate: f64,

    /// Weight for queue depth component (default 0.25).
    pub weight_queue_depth: f64,

    /// Weight for memory component (default 0.25).
    pub weight_memory: f64,

    /// Weight for active connections component (default 0.10).
    pub weight_connections: f64,

    /// Weight for spilled messages component (default 0.10).
    pub weight_spill: f64,

    /// Saturation point for request rate (req/s).
    pub saturation_request_rate: f64,

    /// Saturation point for queue depth (messages).
    pub saturation_queue_depth: f64,

    /// Saturation point for active connections.
    pub saturation_connections: f64,

    /// Saturation point for spilled messages.
    pub saturation_spill: f64,
}

impl Default for ScalingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            memory_gate_threshold: 0.8,
            weight_request_rate: 0.30,
            weight_queue_depth: 0.25,
            weight_memory: 0.25,
            weight_connections: 0.10,
            weight_spill: 0.10,
            saturation_request_rate: 100_000.0,
            saturation_queue_depth: 10_000.0,
            saturation_connections: 1_000.0,
            saturation_spill: 1_000.0,
        }
    }
}

impl ScalingConfig {
    /// The scalo `ScalingPressureConfig` (gate thresholds) from this config.
    #[must_use]
    pub fn pressure_config(&self) -> ScalingPressureConfig {
        ScalingPressureConfig {
            enabled: self.enabled,
            memory_gate_threshold: self.memory_gate_threshold,
            runtime_feed: false,
        }
    }

    /// The weighted components KEDA scores against.
    ///
    /// Shared between [`build_pressure`](Self::build_pressure) and the
    /// `ServiceApp::scaling_components` hook so the runtime's
    /// `ScalingPressure` (the engine `/scaling/pressure` serves to KEDA) and
    /// any standalone engine register the SAME set. `queue_depth` is the sum of
    /// all sink producer queues (the outbound term) and `connections` is the
    /// per-pod inbound concurrency proxy.
    #[must_use]
    pub fn components(&self) -> Vec<ScalingComponent> {
        vec![
            ScalingComponent::new(
                "request_rate",
                self.weight_request_rate,
                self.saturation_request_rate,
            ),
            ScalingComponent::new(
                "queue_depth",
                self.weight_queue_depth,
                self.saturation_queue_depth,
            ),
            ScalingComponent::new("memory", self.weight_memory, 1.0),
            ScalingComponent::new(
                "connections",
                self.weight_connections,
                self.saturation_connections,
            ),
            ScalingComponent::new("spill", self.weight_spill, self.saturation_spill),
            // Already a share of what one replica takes, so it can ask alone.
            ScalingComponent::new("wec", 1.0, 1.0),
        ]
    }

    /// Build a standalone `ScalingPressure` engine from this config.
    ///
    /// Used by tests / standalone contexts. Production shares the runtime's
    /// engine (registered via `ServiceApp::scaling_components`).
    #[must_use]
    pub fn build_pressure(&self) -> ScalingPressure {
        ScalingPressure::new(self.pressure_config(), self.components())
    }
}

/// The default config with a dead-letter folder a test can write.
#[cfg(test)]
pub(crate) fn test_config() -> Config {
    let mut config = Config::default();
    let folder = std::env::temp_dir().join("dfe-receiver-tests/dlq");
    config.routing.dlq.file_path = folder.display().to_string();
    config
}

#[cfg(test)]
mod tests {
    use super::*;
    use temp_env;

    /// An operator's `health` section replaces the default, an empty list
    /// included.
    #[test]
    fn the_health_section_replaces_the_report_only_default() {
        let dir = tempfile::tempdir().expect("config dir");
        for (yaml, want) in [
            ("{}\n", vec!["circuit_breaker"]),
            ("health:\n  report_only: []\n", vec![]),
            (
                "health:\n  report_only: [tiered_sink_drain]\n",
                vec!["tiered_sink_drain"],
            ),
        ] {
            let path = dir.path().join("config.yaml");
            std::fs::write(&path, yaml).expect("write");
            let config = Config::load_from_file(path.to_str().expect("utf-8")).expect("loads");
            assert_eq!(config.health.report_only, want, "{yaml}");
        }
    }

    /// A cascade built as `run_app` builds one with no `--config`, from the
    /// environment the test has set. Built per test, because the global
    /// cascade keeps the environment of whichever test set it up first.
    fn cascade() -> config::Config {
        config::Config::new(config::ConfigOptions {
            env_prefix: ENV_PREFIX.to_string(),
            ..Default::default()
        })
        .expect("the cascade builds")
    }

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.server.bind_address, "0.0.0.0:8080");
    }

    /// The producer is tuned through scalo's builder alone: a removed
    /// `kafka.producer` block in an old config parses and changes nothing.
    #[test]
    fn a_leftover_producer_block_changes_nothing() {
        let with_block: KafkaConfig = scalo::yaml::from_str(
            "brokers: [\"localhost:9092\"]\nproducer:\n  compression: lz4\n  linger_ms: 20\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        let client = with_block.to_scalo_kafka_config_for_producer().unwrap();
        assert_eq!(
            client.librdkafka_overrides,
            KafkaConfig::default().librdkafka_overrides
        );
    }

    #[test]
    fn test_config_validation() {
        let mut config = Config::default();
        // Default destination is kafka, so we need brokers
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        assert!(config.validate().is_ok());
    }

    /// An OTLP HTTP export is held a second inside the exporters' default
    /// timeout, and a zero hold is refused while acknowledgements are on.
    #[cfg(feature = "otlp")]
    #[test]
    fn the_otlp_http_hold_defaults_inside_the_exporter_timeout() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.otlp.enabled = true;
        assert_eq!(config.otlp.http_max_hold_ms, 9_000);
        assert!(config.validate().is_ok());

        config.otlp.http_max_hold_ms = 0;
        let err = config.validate().expect_err("a zero hold is refused");
        assert!(err.to_string().contains("otlp.http_max_hold_ms"), "{err}");

        config.otlp.acknowledgements = AcknowledgementsConfig::new(false);
        assert!(config.validate().is_ok(), "no hold to bound with acks off");
    }

    /// A config that passes every rule outside the flow block.
    fn flow_base() -> Config {
        let mut config = Config::default();
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        config
    }

    #[test]
    fn an_invalid_flow_block_fails_startup() {
        // Unified and split at once, which the flow handler refuses at build.
        let mut config = flow_base();
        config.flow = scalo::yaml::from_str(
            "enabled: true\nsplit:\n  netflow:\n    ports: [2055]\n    topic: n\n  \
             sflow:\n    ports: [6343]\n    topic: s\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("flow yaml");

        let err = config.validate().expect_err("must not start");
        assert!(err.to_string().contains("flow"), "{err}");
    }

    #[test]
    fn overlapping_split_flow_ports_fail_startup() {
        let mut config = flow_base();
        config.flow = scalo::yaml::from_str(
            "split:\n  netflow:\n    ports: [2055, 6343]\n    topic: n\n  \
             sflow:\n    ports: [6343]\n    topic: s\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("flow yaml");

        let err = config.validate().expect_err("must not start");
        assert!(err.to_string().contains("overlap"), "{err}");
    }

    #[test]
    fn flow_enabled_with_no_ports_fails_startup() {
        // DFE_RECEIVER_FLOW_PORTS drops every entry that is not a port, so a typo lands here too.
        let mut config = flow_base();
        config.flow.enabled = true;
        config.flow.ports = Vec::new();

        let err = config.validate().expect_err("must not start");
        assert!(err.to_string().contains("flow.ports"), "{err}");
    }

    #[test]
    fn a_valid_flow_block_starts() {
        let mut config = flow_base();
        config.flow.enabled = true;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn mtls_mode_without_tls_is_refused() {
        // The trap: this reads as mutual TLS and enforces nothing, because the
        // request path short-circuits for mtls and the handshake is not doing
        // the work either.
        let mut config = Config::default();
        // Direct gRPC, so validate() does not stop at the brokers rule first
        // and each test below fails only on the auth rule it is about.
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        config.server.auth.mode = AuthMode::Mtls;

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string().contains("tls.enabled is false"),
            "the error must name the missing half, got: {err}"
        );
    }

    #[test]
    fn mtls_mode_with_optional_client_auth_is_refused() {
        // `optional` validates a certificate when one is offered and admits
        // clients that offer none, which is not authentication.
        let mut config = Config::default();
        // Direct gRPC, so validate() does not stop at the brokers rule first
        // and each test below fails only on the auth rule it is about.
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        config.server.auth.mode = AuthMode::Mtls;
        config.server.tls.enabled = true;
        config.server.tls.client_auth = "optional".to_string();

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string().contains("must be 'required'"),
            "the error must say what to set, got: {err}"
        );
    }

    #[test]
    fn mtls_mode_with_required_client_auth_is_accepted() {
        let mut config = Config::default();
        // Direct gRPC, so validate() does not stop at the brokers rule first
        // and each test below fails only on the auth rule it is about.
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        config.server.auth.mode = AuthMode::Mtls;
        config.server.tls.enabled = true;
        config.server.tls.client_auth = "required".to_string();

        assert!(config.validate().is_ok());
    }

    // -- auth modes a listener does not enforce --
    //
    // One shape, checked per listener: a mode that parses cleanly, changes the
    // config that reaches the handler, and changes nothing about who gets in.

    /// A config that validates, so each test below fails only on its own rule.
    fn auth_base() -> Config {
        let mut config = Config::default();
        // Direct gRPC, so validate() does not stop at the brokers rule first
        // and each test below fails only on the auth rule it is about.
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        config
    }

    #[test]
    fn both_mode_without_tls_is_refused() {
        // `both` means token auth AND mTLS (see AuthMode's docs). Only the
        // token half runs in the request path, so with TLS off the deployment
        // gets one of the two things it asked for and no word about the other.
        let mut config = auth_base();
        config.server.auth.mode = AuthMode::Both;
        config.server.auth.accepted_headers = vec![AcceptedHeader {
            name: "x-api-key".to_string(),
            values: vec!["k".into()],
        }];

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string().contains("server.tls.enabled is false"),
            "the error must name the missing half, got: {err}"
        );
    }

    #[test]
    fn both_mode_with_required_client_auth_is_accepted() {
        let mut config = auth_base();
        config.server.auth.mode = AuthMode::Both;
        config.server.auth.accepted_headers = vec![AcceptedHeader {
            name: "x-api-key".to_string(),
            values: vec!["k".into()],
        }];
        config.server.tls.enabled = true;
        config.server.tls.client_auth = "required".to_string();

        assert!(config.validate().is_ok());
    }

    /// The engine compiles each listener's bearer source as an `aws:` spec, so
    /// validation must take one whole.
    #[test]
    fn an_aws_bearer_secret_source_is_accepted() {
        let mut config = auth_base();
        config.server.auth.mode = AuthMode::Bearer;
        config.server.auth.bearer.secret_source =
            Some("aws:dfe/ingest/bearer-tokens/http".to_string());

        assert!(config.validate().is_ok());
    }

    #[test]
    fn mtls_on_an_enabled_hec_listener_is_refused() {
        // splunk_hec runs the same token_auth_middleware, which short-circuits
        // for mtls -- so this admitted every HEC post on 8088.
        let mut config = auth_base();
        config.splunk_hec.enabled = true;
        config.splunk_hec.auth.mode = AuthMode::Mtls;

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string().contains("splunk_hec.tls.enabled is false"),
            "the error must name the listener, got: {err}"
        );
    }

    #[test]
    fn mtls_on_an_enabled_prometheus_rw_listener_is_refused() {
        let mut config = auth_base();
        config.prometheus_rw.enabled = true;
        config.prometheus_rw.auth.mode = AuthMode::Mtls;

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string()
                .contains("prometheus_rw.tls.enabled is false"),
            "the error must name the listener, got: {err}"
        );
    }

    #[test]
    fn a_disabled_listener_does_not_block_startup() {
        // The block is inert because the listener is not running, which is the
        // one case where inert is honest. Refusing here would be noise.
        let mut config = auth_base();
        config.splunk_hec.enabled = false;
        config.splunk_hec.auth.mode = AuthMode::Mtls;
        config.syslog.enabled = false;
        config.syslog.auth.mode = AuthMode::Bearer;

        assert!(config.validate().is_ok());
    }

    #[test]
    fn header_mode_on_grpc_is_refused() {
        // make_auth_interceptor builds a HeaderMap carrying only
        // `authorization` and calls validate_bearer_auth. An accepted_headers
        // list configured here is never read.
        let mut config = auth_base();
        config.grpc.enabled = true;
        config.grpc.auth.mode = AuthMode::Header;
        config.grpc.auth.accepted_headers = vec![AcceptedHeader {
            name: "x-api-key".to_string(),
            values: vec!["k".into()],
        }];

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string().contains("bearer tokens only"),
            "the error must say what the interceptor does, got: {err}"
        );
    }

    #[test]
    fn bearer_mode_on_grpc_is_accepted() {
        let mut config = auth_base();
        config.grpc.enabled = true;
        config.grpc.auth.mode = AuthMode::Bearer;
        config.grpc.auth.bearer.tokens = vec!["t".into()];

        assert!(config.validate().is_ok());
    }

    #[test]
    fn an_auth_mode_on_syslog_is_refused() {
        // Nothing in server/syslog references its auth block: there is no
        // credential on a syslog line to check. Writing a mode here bought a
        // wide-open 514 that read as authenticated.
        let mut config = auth_base();
        config.syslog.enabled = true;
        config.syslog.auth.mode = AuthMode::Bearer;
        config.syslog.auth.bearer.tokens = vec!["t".into()];

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string().contains("no application auth"),
            "the error must say the listener has none, got: {err}"
        );
        assert!(
            err.to_string().contains("syslog.tls.client_auth: required"),
            "the error must name the way that does work, got: {err}"
        );
    }

    #[test]
    fn an_auth_mode_on_lumberjack_is_refused() {
        let mut config = auth_base();
        config.lumberjack.enabled = true;
        config.lumberjack.auth.mode = AuthMode::Bearer;

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string().contains("no application auth"),
            "the error must say the listener has none, got: {err}"
        );
    }

    #[test]
    fn syslog_with_no_auth_mode_starts_once_unauthenticated_senders_are_accepted() {
        let mut config = auth_base();
        config.syslog.enabled = true;
        config.syslog.accept_unauthenticated = true;

        assert!(config.validate().is_ok());

        config.syslog.udp_queue_size = 0;
        let err = config.validate().expect_err("no datagram could wait");
        assert!(err.to_string().contains("syslog.udp_queue_size"), "{err}");
    }

    // -- listeners whose wire protocol carries no credential --
    //
    // Lumberjack, Fluent Forward and GELF start only with client certificates
    // required at the handshake or accept_unauthenticated set. Syslog's UDP and
    // plain TCP listeners have no handshake, so it needs the opt-out always.

    /// A TLS block that refuses clients presenting no certificate.
    fn client_certificates_required() -> TlsConfig {
        TlsConfig {
            enabled: true,
            cert_file: Some("/etc/ssl/receiver.crt".to_string()),
            key_file: Some("/etc/ssl/receiver.key".to_string()),
            ca_files: vec!["/etc/ssl/ca.crt".to_string()],
            client_auth: "required".to_string(),
            ..TlsConfig::default()
        }
    }

    /// `auth_base` with one credential-less listener enabled, as `tls` and the opt-out say.
    fn with_listener(scope: &str, tls: TlsConfig, accept_unauthenticated: bool) -> Config {
        let mut config = auth_base();
        match scope {
            "lumberjack" => {
                config.lumberjack.enabled = true;
                config.lumberjack.tls = tls;
                config.lumberjack.accept_unauthenticated = accept_unauthenticated;
            }
            "fluent" => {
                config.fluent.enabled = true;
                config.fluent.tls = tls;
                config.fluent.accept_unauthenticated = accept_unauthenticated;
            }
            "gelf" => {
                config.gelf.enabled = true;
                config.gelf.tls = tls;
                config.gelf.accept_unauthenticated = accept_unauthenticated;
            }
            "syslog" => {
                config.syslog.enabled = true;
                config.syslog.tls = tls;
                config.syslog.accept_unauthenticated = accept_unauthenticated;
            }
            other => panic!("no such listener: {other}"),
        }
        config
    }

    #[test]
    fn a_credential_less_listener_with_no_client_certificates_is_refused() {
        for scope in ["lumberjack", "fluent", "gelf", "syslog"] {
            let err = with_listener(scope, TlsConfig::default(), false)
                .validate()
                .expect_err(scope)
                .to_string();
            assert!(
                err.contains(&format!("{scope}.accept_unauthenticated: true")),
                "the error must name the opt-out key, got: {err}"
            );
            assert!(
                err.contains("server.ip_filter.cidrs"),
                "the error must name the allowlist, got: {err}"
            );
        }
    }

    #[test]
    fn the_refusal_names_every_key_the_handshake_needs() {
        let err = with_listener("gelf", TlsConfig::default(), false)
            .validate()
            .expect_err("must not start")
            .to_string();
        for key in [
            "gelf.tls.enabled: true",
            "gelf.tls.client_auth: required",
            "gelf.tls.ca_files",
        ] {
            assert!(err.contains(key), "{key} is missing from: {err}");
        }
    }

    #[test]
    fn client_certificates_required_at_the_handshake_start_the_listener() {
        for scope in ["lumberjack", "fluent", "gelf"] {
            let config = with_listener(scope, client_certificates_required(), false);
            assert!(config.validate().is_ok(), "{scope}");
        }
    }

    /// `optional` admits a client with no certificate, and `required` with no
    /// CA has nothing to verify a certificate against.
    #[test]
    fn a_handshake_that_admits_certificate_less_clients_is_not_enough() {
        let optional = TlsConfig {
            client_auth: "optional".to_string(),
            ..client_certificates_required()
        };
        let no_ca = TlsConfig {
            ca_files: Vec::new(),
            ..client_certificates_required()
        };
        let off = TlsConfig {
            enabled: false,
            ..client_certificates_required()
        };
        for tls in [optional, no_ca, off] {
            assert!(
                with_listener("fluent", tls.clone(), false)
                    .validate()
                    .is_err(),
                "{tls:?}"
            );
        }
    }

    #[test]
    fn a_ca_secret_names_the_ca_as_well_as_ca_files() {
        let tls = TlsConfig {
            ca_files: Vec::new(),
            ca_secret: Some("vault:secret/tls:ca".to_string()),
            ..client_certificates_required()
        };
        assert!(with_listener("lumberjack", tls, false).validate().is_ok());
    }

    /// scalo's `ServerTls` reads one source for the certificate, key and CA, so a
    /// block that sets both is refused at config load, on every listener that has TLS.
    #[test]
    fn a_tls_part_set_as_file_and_secret_is_refused_on_every_listener() {
        let both = |part: &str| {
            let mut tls = client_certificates_required();
            let spec = Some("vault:secret/tls:value".to_string());
            match part {
                "cert" => tls.cert_secret = spec,
                "key" => tls.key_secret = spec,
                _ => tls.ca_secret = spec,
            }
            tls
        };
        for scope in ["lumberjack", "fluent", "gelf", "syslog"] {
            for part in ["cert", "key", "ca"] {
                let err = with_listener(scope, both(part), true)
                    .validate()
                    .expect_err(scope)
                    .to_string();
                assert!(
                    err.contains(&format!("{scope}.tls.{part}_file"))
                        && err.contains(&format!("{scope}.tls.{part}_secret")),
                    "{scope} {part}: {err}"
                );
            }
        }

        let mut config = auth_base();
        config.server.tls = both("cert");
        assert!(config.validate().is_err(), "server.tls");

        // A disabled block is not read, so what it holds is not refused.
        config.server.tls.enabled = false;
        assert!(config.validate().is_ok());
    }

    /// Client certificates on syslog's TLS listener leave UDP and plain TCP open.
    #[test]
    fn syslog_needs_the_opt_out_even_with_client_certificates() {
        let err = with_listener("syslog", client_certificates_required(), false)
            .validate()
            .expect_err("UDP and TCP are still open")
            .to_string();
        assert!(err.contains("syslog.accept_unauthenticated"), "{err}");
    }

    #[test]
    fn accepting_unauthenticated_clients_starts_the_listener() {
        for scope in ["lumberjack", "fluent", "gelf", "syslog"] {
            let config = with_listener(scope, TlsConfig::default(), true);
            assert!(config.validate().is_ok(), "{scope}");
        }
    }

    #[test]
    fn a_disabled_credential_less_listener_needs_no_opt_out() {
        let mut config = auth_base();
        config.lumberjack.enabled = false;
        config.fluent.enabled = false;
        config.gelf.enabled = false;
        config.syslog.enabled = false;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn the_opt_out_parses_from_yaml() {
        let config: Config = scalo::yaml::from_str(
            "fluent:\n  enabled: true\n  accept_unauthenticated: true\n\
             syslog:\n  enabled: true\n  accept_unauthenticated: true\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        assert!(config.fluent.accept_unauthenticated);
        assert!(config.syslog.accept_unauthenticated);
        assert!(!config.gelf.accept_unauthenticated, "off unless written");
    }

    #[test]
    fn a_rate_limit_of_zero_requests_per_second_is_refused() {
        // The limiter is configured by the interval between replenishments,
        // which is 1/rate: zero has no such interval and the derivation would
        // divide by it.
        let mut config = auth_base();
        config.server.rate_limit.enabled = true;
        config.server.rate_limit.requests_per_second = 0;

        let err = config.validate().expect_err("must not start");
        assert!(
            err.to_string()
                .contains("server.rate_limit.requests_per_second"),
            "the error must name the field, got: {err}"
        );
    }

    #[test]
    fn a_rate_limit_of_zero_is_inert_while_the_limiter_is_off() {
        let mut config = auth_base();
        config.server.rate_limit.enabled = false;
        config.server.rate_limit.requests_per_second = 0;
        assert!(config.validate().is_ok());
    }

    /// Load each `(yaml, value, allowed, line)` as `--config` does and assert the
    /// load fails with the line and the allowed names, and never prints `value`.
    fn assert_refused_at_load(cases: &[(&str, &str, &str, u32)]) {
        for (yaml, value, allowed, line) in cases {
            let err = load_with_transport_env(yaml, None)
                .expect_err(yaml)
                .to_string();
            assert!(err.contains(allowed), "{yaml}: got {err}");
            assert!(
                err.contains(&format!("at line {line}, ")),
                "{yaml}: got {err}"
            );
            assert!(!err.contains(value), "{yaml}: got {err}");
        }
    }

    const AUTH_MODES: &str = "none, header, bearer, mtls, both";

    /// A mode, or a listener binding, outside the documented set fails the
    /// load, on every listener's block and whether or not the listener runs:
    /// enabling it later must not be what surfaces a typo.
    #[test]
    fn a_value_outside_the_documented_set_is_refused_at_load() {
        assert_refused_at_load(&[
            (
                "server:\n  auth:\n    mode: bearrer\n",
                "bearrer",
                AUTH_MODES,
                3,
            ),
            ("server:\n  auth:\n    mode: \"\"\n", "\"\"", AUTH_MODES, 3),
            (
                "grpc:\n  auth:\n    mode: Bearer Token\n",
                "Bearer Token",
                AUTH_MODES,
                3,
            ),
            (
                "lumberjack:\n  auth:\n    mode: bearrer\n",
                "bearrer",
                AUTH_MODES,
                3,
            ),
            (
                "splunk_hec:\n  auth:\n    mode: bearrer\n",
                "bearrer",
                AUTH_MODES,
                3,
            ),
            (
                "syslog:\n  auth:\n    mode: bearrer\n",
                "bearrer",
                AUTH_MODES,
                3,
            ),
            (
                "prometheus_rw:\n  auth:\n    mode: bearrer\n",
                "bearrer",
                AUTH_MODES,
                3,
            ),
            ("prometheus_rw:\n  mode: native2\n", "native2", "native", 2),
            (
                "ingest_bindings:\n  listeners:\n    syslogd:\n      orgs: [acme]\n",
                "syslogd",
                "splunk_hec",
                3,
            ),
        ]);
    }

    #[cfg(feature = "otlp")]
    #[test]
    fn an_otlp_value_outside_the_documented_set_is_refused_at_load() {
        assert_refused_at_load(&[
            (
                "otlp:\n  auth:\n    mode: bearrer\n",
                "bearrer",
                AUTH_MODES,
                3,
            ),
            ("otlp:\n  mode: hyperdx2\n", "hyperdx2", "generic", 2),
        ]);
    }

    /// A client certificate mode the TLS builders do not know starts a
    /// listener that asks for no certificate, so it is refused on every
    /// listener's TLS block, and each spelling they do know starts.
    #[test]
    fn a_client_auth_the_tls_builders_do_not_know_is_refused() {
        for value in ["requried", "mtls", "true", ""] {
            for scope in ["server", "gelf", "webhook"] {
                let mut config = auth_base();
                let tls = match scope {
                    "server" => &mut config.server.tls,
                    "gelf" => &mut config.gelf.tls,
                    _ => &mut config.webhook.tls,
                };
                tls.client_auth = value.to_string();
                let err = config.validate().expect_err(value).to_string();
                assert!(
                    err.contains(&format!("{scope}.tls.client_auth is '{value}'")),
                    "{err}"
                );
            }
        }
        for value in ["none", "optional", "required", "Require", "REQUEST"] {
            let mut config = auth_base();
            config.server.tls.client_auth = value.to_string();
            config.validate().unwrap_or_else(|e| panic!("{value}: {e}"));
        }
    }

    /// An enabled listener's exception that its profile can't take, or that
    /// names a suite the TLS stack lacks, is refused naming the listener.
    #[test]
    fn a_listener_exception_the_listener_would_refuse_is_refused() {
        use CryptoProfile::{Cnsa2, Cnsa2Strict};

        let tls12 = TlsException::new("old-senders", "a reason").versions(["tls12"]);
        let unknown = TlsException::new("old-senders", "a reason").ciphers(["TLS_NO_SUCH_SUITE"]);
        // (case, profile, exception, listener enabled, refused)
        let cases = [
            ("tls12 on cnsa2", Cnsa2, &tls12, true, false),
            ("on cnsa2-strict", Cnsa2Strict, &tls12, true, true),
            ("an unknown suite", Cnsa2, &unknown, true, true),
            ("a disabled listener", Cnsa2Strict, &tls12, false, false),
        ];
        for (case, profile, exception, enabled, refused) in cases {
            let mut config = auth_base();
            config.server.tls = TlsConfig {
                enabled,
                profile,
                exception: Some(exception.clone()),
                ..TlsConfig::default()
            };
            match config.validate() {
                Ok(()) => assert!(!refused, "{case}: accepted"),
                Err(e) => {
                    assert!(refused, "{case}: {e}");
                    assert!(
                        e.to_string().contains("server.tls.exception"),
                        "{case}: {e}"
                    );
                }
            }
        }
    }

    /// A zero connection timeout would close every connection, so it refuses
    /// startup, and the defaults start.
    #[test]
    fn a_zero_connection_timeout_is_refused() {
        auth_base().validate().unwrap();
        type Field = fn(&mut ConnectionsConfig) -> &mut u64;
        let fields: [(&str, Field); 5] = [
            ("first_byte_timeout_ms", |c| &mut c.first_byte_timeout_ms),
            ("frame_timeout_ms", |c| &mut c.frame_timeout_ms),
            ("idle_timeout_ms", |c| &mut c.idle_timeout_ms),
            ("tls_handshake_timeout_ms", |c| {
                &mut c.tls_handshake_timeout_ms
            }),
            ("http2_keep_alive_interval_ms", |c| {
                &mut c.http2_keep_alive_interval_ms
            }),
        ];
        for (key, field) in fields {
            let mut config = auth_base();
            *field(&mut config.server.connections) = 0;
            let err = config.validate().expect_err(key).to_string();
            assert!(
                err.contains(&format!("server.connections.{key} is 0")),
                "{err}"
            );
        }

        let mut config = auth_base();
        config.server.connections.http2_max_concurrent_streams = 0;
        let err = config.validate().expect_err("no streams").to_string();
        assert!(
            err.contains("server.connections.http2_max_concurrent_streams is 0"),
            "{err}"
        );
    }

    /// With no implicit header, `header` mode needs one written down.
    #[test]
    fn header_mode_with_nothing_to_accept_is_refused() {
        let mut config = auth_base();
        config.server.auth.mode = AuthMode::Header;
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("server.auth.accepted_headers"), "{err}");

        config.server.auth.bearer.tokens = vec!["t".into()];
        assert!(config.validate().is_ok(), "a bearer token is a credential");

        config.server.auth.bearer.tokens.clear();
        config.server.auth.header_name = "x-legacy".to_string();
        config.server.auth.header_values = vec!["v".into()];
        assert!(
            config.validate().is_ok(),
            "the legacy header is a credential"
        );

        config.server.auth.header_values.clear();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("'x-legacy' with no values"), "{err}");

        config.server.auth.header_name.clear();
        config.server.auth.bearer.tokens = vec!["t".into()];
        config.server.auth.accepted_headers = vec![AcceptedHeader {
            name: "x-api-key".to_string(),
            values: vec![],
        }];
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("'x-api-key' with no values"), "{err}");
    }

    #[test]
    fn header_mode_with_nothing_to_accept_is_refused_on_hec_and_remote_write() {
        let mut config = auth_base();
        config.splunk_hec.enabled = true;
        config.splunk_hec.auth.mode = AuthMode::Header;
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("splunk_hec.auth.accepted_headers"), "{err}");

        let mut config = auth_base();
        config.prometheus_rw.enabled = true;
        config.prometheus_rw.auth.mode = AuthMode::Header;
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("prometheus_rw.auth.accepted_headers"), "{err}");
    }

    #[test]
    fn every_documented_auth_mode_is_accepted_on_the_server_listener() {
        for mode in [AuthMode::None, AuthMode::Header, AuthMode::Bearer] {
            let mut config = auth_base();
            config.server.auth.mode = mode;
            config.server.auth.accepted_headers = vec![AcceptedHeader {
                name: "x-api-key".to_string(),
                values: vec!["k".into()],
            }];
            assert!(config.validate().is_ok(), "{mode} must be accepted");
        }
        for mode in [AuthMode::Mtls, AuthMode::Both] {
            let mut config = auth_base();
            config.server.auth.mode = mode;
            config.server.auth.accepted_headers = vec![AcceptedHeader {
                name: "x-api-key".to_string(),
                values: vec!["k".into()],
            }];
            config.server.tls.enabled = true;
            config.server.tls.client_auth = "required".to_string();
            assert!(config.validate().is_ok(), "{mode} must be accepted");
        }
    }

    // -- the IP filter fails closed --

    fn ip_filter(mode: &str, cidrs: &[&str]) -> IpFilterConfig {
        IpFilterConfig {
            mode: mode.to_string(),
            cidrs: cidrs.iter().map(ToString::to_string).collect(),
        }
    }

    /// Each of these reads as a filter and would admit what it names as barred.
    #[test]
    fn an_ip_filter_that_would_not_filter_refuses_to_start() {
        for (filter, says) in [
            (ip_filter("allowlist", &[]), "cidrs is empty"),
            (ip_filter("allow", &["10.0.0.0/8"]), "'allow'"),
            (
                ip_filter("allowlist", &["10.0.0.0/8", "10.0.0/8"]),
                "'10.0.0/8'",
            ),
            (ip_filter("denylist", &["192.0.2.1"]), "'192.0.2.1'"),
        ] {
            let mut config = auth_base();
            config.server.ip_filter = filter.clone();
            let err = config.validate().expect_err("must not start").to_string();
            assert!(err.contains("server.ip_filter"), "{filter:?}: {err}");
            assert!(err.contains(says), "{filter:?}: {err}");
        }
    }

    #[test]
    fn a_valid_ip_filter_starts() {
        for filter in [
            ip_filter("disabled", &[]),
            ip_filter("allowlist", &["10.0.0.0/8", "fd00::/8"]),
            ip_filter("denylist", &[]),
        ] {
            let mut config = auth_base();
            config.server.ip_filter = filter.clone();
            assert!(config.validate().is_ok(), "{filter:?}");
        }
    }

    #[test]
    fn an_enabled_flow_listeners_ip_filter_is_checked_too() {
        let mut config = flow_base();
        config.flow.enabled = true;
        config.flow.ip_filter = Some(ip_filter("allowlist", &[]));
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("flow.ip_filter"), "{err}");

        config.flow.enabled = false;
        assert!(config.validate().is_ok(), "an inert block is not checked");
    }

    #[test]
    fn a_split_flow_listeners_ip_filter_is_checked_too() {
        let mut config = flow_base();
        config.flow = scalo::yaml::from_str(
            "split:\n  netflow:\n    ports: [2055]\n    topic: n\n  \
             sflow:\n    ports: [6343]\n    topic: s\n    \
             ip_filter:\n      mode: allowlist\n      cidrs: [\"not-a-cidr\"]\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("flow yaml");
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("flow.split.sflow.ip_filter"), "{err}");
    }

    // -- trusted proxies --

    #[test]
    fn a_trusted_proxy_that_is_not_a_cidr_refuses_to_start() {
        let mut config = auth_base();
        config.server.trusted_proxies = vec!["10.0.0.0/8".to_string(), "proxy".to_string()];
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("server.trusted_proxies"), "{err}");
        assert!(err.contains("'proxy'"), "{err}");
    }

    #[test]
    fn trusted_proxies_default_to_none_and_parse_from_yaml() {
        assert_eq!(
            Config::default().server.trusted_proxies,
            [] as [std::string::String; 0]
        );
        let config: Config = scalo::yaml::from_str(
            "server:\n  trusted_proxies: [\"10.0.0.0/8\"]\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        assert_eq!(config.server.trusted_proxies, ["10.0.0.0/8"]);
    }

    // -- the webhook caller table --
    //
    // Every rule here refuses a config that would start and then do something
    // other than what it reads as: a caller with no secret, two callers on one
    // path, a filter that never compiles, a TLS block nothing listens under.

    fn webhook_caller(name: &str) -> WebhookCallerConfig {
        WebhookCallerConfig {
            name: name.to_string(),
            topic: format!("{name}_land"),
            auth: WebhookAuthConfig {
                secret_source: "file:/run/secrets/webhook".to_string(),
                ..WebhookAuthConfig::default()
            },
            ..WebhookCallerConfig::default()
        }
    }

    fn webhook_base() -> Config {
        let mut config = auth_base();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.webhook.enabled = true;
        config.webhook.callers = vec![webhook_caller("runzero")];
        config
    }

    #[test]
    fn a_webhook_caller_with_a_secret_and_a_topic_is_accepted() {
        assert!(webhook_base().validate().is_ok());
    }

    #[test]
    fn a_webhook_caller_secret_held_in_aws_is_accepted() {
        let mut config = webhook_base();
        config.webhook.callers[0].auth.secret_source = "aws:dfe/webhooks/runzero".to_string();

        assert!(config.validate().is_ok());
    }

    #[test]
    fn an_enabled_webhook_without_brokers_is_refused() {
        let mut config = webhook_base();
        config.kafka.brokers.clear();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("kafka.brokers is empty"), "got: {err}");
    }

    #[test]
    fn a_disabled_webhook_block_is_not_checked() {
        let mut config = auth_base();
        config.webhook.enabled = false;
        config.webhook.callers = vec![WebhookCallerConfig::default()];
        assert!(config.validate().is_ok());
    }

    #[test]
    fn an_enabled_webhook_with_no_callers_is_refused() {
        let mut config = webhook_base();
        config.webhook.callers.clear();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("webhook.callers is empty"), "got: {err}");
    }

    #[test]
    fn duplicate_webhook_caller_names_are_refused() {
        let mut config = webhook_base();
        config.webhook.callers.push(webhook_caller("runzero"));
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("declared twice"), "got: {err}");
    }

    #[test]
    fn a_webhook_caller_name_that_is_not_a_path_segment_is_refused() {
        for bad in ["Run Zero", "runzero/alerts", "RUNZERO", ""] {
            let mut config = webhook_base();
            config.webhook.callers[0].name = bad.to_string();
            assert!(
                config.validate().is_err(),
                "caller name {bad:?} must be refused"
            );
        }
    }

    #[test]
    fn a_webhook_caller_without_a_topic_is_refused() {
        let mut config = webhook_base();
        config.webhook.callers[0].topic = String::new();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("topic is required"), "got: {err}");
    }

    #[test]
    fn a_webhook_caller_without_a_secret_source_is_refused() {
        let mut config = webhook_base();
        config.webhook.callers[0].auth.secret_source = String::new();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("secret_source is required"), "got: {err}");
    }

    #[test]
    fn an_hmac_caller_without_a_timestamp_header_is_refused() {
        let mut config = webhook_base();
        config.webhook.callers[0].auth.timestamp_header = String::new();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("timestamp_header is required"), "got: {err}");
    }

    #[test]
    fn a_header_caller_needs_no_timestamp_header() {
        let mut config = webhook_base();
        config.webhook.callers[0].auth.mode = WebhookAuthMode::Header;
        config.webhook.callers[0].auth.timestamp_header = String::new();
        config.webhook.callers[0].auth.tolerance_secs = 0;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_webhook_header_that_is_not_a_header_name_is_refused() {
        let mut config = webhook_base();
        config.webhook.callers[0].auth.header = "not a header".to_string();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("not a valid header name"), "got: {err}");
    }

    #[test]
    fn a_webhook_filter_that_does_not_compile_is_refused() {
        let mut config = webhook_base();
        config.webhook.callers[0].filter = "severity ==".to_string();
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("not a valid CEL expression"), "got: {err}");
    }

    #[test]
    fn a_webhook_filter_that_compiles_is_accepted() {
        let mut config = webhook_base();
        config.webhook.callers[0].filter = r#"severity == "high""#.to_string();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn webhook_tls_on_the_shared_listener_is_refused() {
        // The shared listener is under server.tls; a webhook.tls block there
        // configures nothing and reads as though the intake were encrypted.
        let mut config = webhook_base();
        config.webhook.tls.enabled = true;
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("webhook.bind_address is unset"), "got: {err}");
    }

    #[test]
    fn webhook_tls_on_an_own_listener_is_accepted() {
        let mut config = webhook_base();
        config.webhook.bind_address = Some("0.0.0.0:8090".to_string());
        config.webhook.tls.enabled = true;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_webhook_bind_address_that_is_not_a_socket_address_is_refused() {
        let mut config = webhook_base();
        config.webhook.bind_address = Some("8090".to_string());
        let err = config.validate().expect_err("must not start").to_string();
        assert!(err.contains("not a socket address"), "got: {err}");
    }

    #[test]
    fn the_webhook_section_parses_from_yaml() {
        let yaml = r#"
webhook:
  enabled: true
  max_body_size: 65536
  callers:
    - name: runzero
      topic: runzero_alerts_land
      auth:
        mode: header
        secret_source: "file:/run/secrets/runzero-webhook"
        header: x-webhook-secret
      body: single
    - name: pager
      topic: pager_land
      auth:
        mode: hmac
        secret_source: "vault:kv/data/dfe/webhooks:pager"
        header: x-signature
        timestamp_header: x-timestamp
        tolerance_secs: 120
      body: array
      filter: 'severity == "high"'
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert!(config.webhook.enabled);
        assert!(config.webhook.bind_address.is_none());
        assert_eq!(config.webhook.max_body_size, 65536);
        assert_eq!(config.webhook.callers.len(), 2);
        assert_eq!(config.webhook.callers[0].auth.mode, WebhookAuthMode::Header);
        assert_eq!(config.webhook.callers[0].body, WebhookBody::Single);
        assert_eq!(config.webhook.callers[1].auth.mode, WebhookAuthMode::Hmac);
        assert_eq!(config.webhook.callers[1].auth.tolerance_secs, 120);
        assert_eq!(config.webhook.callers[1].body, WebhookBody::Array);
        assert_eq!(config.webhook.callers[1].filter, r#"severity == "high""#);
    }

    #[test]
    fn test_env_override_webhook() {
        with_env(
            &[
                ("DFE_RECEIVER_WEBHOOK_ENABLED", "true"),
                ("DFE_RECEIVER_WEBHOOK_BIND_ADDRESS", "0.0.0.0:8090"),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                assert!(config.webhook.enabled);
                assert_eq!(config.webhook.bind_address.as_deref(), Some("0.0.0.0:8090"));
            },
        );
    }

    #[test]
    fn test_config_validation_no_brokers_required_for_loader() {
        let mut config = Config::default();
        // Direct gRPC, so validate() does not stop at the brokers rule first
        // and each test below fails only on the auth rule it is about.
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        config.loader.transport = "grpc".to_string();
        assert!(config.validate().is_ok());
    }

    /// The loader over the bus needs brokers, and says which two keys put it
    /// there rather than dropping records under traffic.
    #[test]
    fn the_loader_on_the_bus_needs_brokers() {
        let mut config = Config::default();
        // Direct gRPC, so validate() does not stop at the brokers rule first
        // and each test below fails only on the auth rule it is about.
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        config.loader.transport = "kafka".to_string();

        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("kafka.brokers"), "got: {err}");
        assert!(err.contains("loader.transport"), "got: {err}");
    }

    #[test]
    fn an_unknown_loader_transport_is_refused() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.loader.transport = "Kafka".to_string();

        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("loader.transport 'Kafka'"), "got: {err}");
        assert!(err.contains("kafka, grpc"), "got: {err}");
        assert!(!err.contains(DISCARD_TRANSPORT), "got: {err}");
    }

    /// The discard transport reads as a working config and delivers nothing, so
    /// it never starts -- whatever else the config says.
    #[test]
    fn the_discard_transport_is_refused_at_startup() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.loader.transport = DISCARD_TRANSPORT.to_string();

        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("accepts records and drops them"), "got: {err}");
        assert!(err.contains("kafka, grpc"), "got: {err}");
    }

    // -- the top-level transport --

    /// Load `yaml` as `--config` does, with `DFE_RECEIVER_TRANSPORT` set to `env`.
    fn load_with_transport_env(yaml: &str, env: Option<&str>) -> Result<Config> {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, yaml).expect("write config");
        let path = path.to_str().expect("utf-8 path");
        temp_env::with_var("DFE_RECEIVER_TRANSPORT", env, || {
            Config::load_from_file(path)
        })
    }

    /// Load `yaml` as `--config` does, with no transport in the environment.
    fn load_yaml(yaml: &str) -> Config {
        load_with_transport_env(yaml, None).expect("config loads")
    }

    #[test]
    fn the_transport_defaults_to_kafka() {
        assert_eq!(Config::default().transport, TRANSPORT_KAFKA);

        let config = load_yaml("kafka:\n  brokers: [\"localhost:9092\"]\n");
        assert_eq!(config.transport, TRANSPORT_KAFKA);
        assert!(!config.is_direct());
        assert_eq!(
            config.destinations.default,
            DestinationRef::from(BUS_DESTINATION)
        );
        assert_eq!(config.loader.transport, TRANSPORT_KAFKA);
        config.validate().unwrap();
    }

    /// `transport: grpc` alone sends every record no source routes to the
    /// loader's Push listener, with no broker configured.
    #[test]
    fn transport_grpc_sends_to_the_loader_over_grpc() {
        let config = load_yaml("transport: grpc\n");
        assert!(config.is_direct());
        assert_eq!(
            config.destinations.default,
            DestinationRef::from(LOADER_DESTINATION)
        );
        assert_eq!(config.loader.transport, TRANSPORT_GRPC);
        config.validate().unwrap();

        let resolved = config.resolved_destinations();
        let loader = resolved.named[LOADER_DESTINATION]
            .grpc
            .as_ref()
            .expect("the loader is a gRPC destination");
        assert_eq!(loader.endpoint, "http://dfe-loader:6000");
        assert!(!resolved.uses_bus());
    }

    /// Settings that agree with `transport: grpc` are kept as written.
    #[test]
    fn settings_that_agree_with_transport_grpc_are_kept() {
        let both = load_yaml(
            "transport: grpc\ndestinations:\n  default: loader\nloader:\n  transport: grpc\n",
        );
        assert_eq!(
            both.destinations.default,
            DestinationRef::from(LOADER_DESTINATION)
        );
        assert_eq!(both.loader.transport, TRANSPORT_GRPC);
        both.validate().unwrap();

        let archiver = load_yaml(
            "transport: grpc\ndestinations:\n  default: archiver\n  archiver:\n    grpc:\n      \
             endpoint: \"http://dfe-archiver:6000\"\n",
        );
        assert_eq!(
            archiver.destinations.default,
            DestinationRef::from("archiver")
        );
        assert_eq!(archiver.loader.transport, TRANSPORT_GRPC);
        archiver.validate().unwrap();
    }

    /// `loader.transport: kafka` puts the loader on the bus, which
    /// `transport: grpc` says it is not.
    #[test]
    fn loader_transport_kafka_against_transport_grpc_is_refused() {
        for yaml in [
            "transport: grpc\nloader:\n  transport: kafka\n",
            "transport: grpc\ndestinations:\n  default: loader\nloader:\n  transport: kafka\n",
        ] {
            let err = load_yaml(yaml)
                .validate()
                .expect_err("contradicts transport")
                .to_string();
            assert_eq!(
                err,
                "configuration error: loader.transport is 'kafka' but transport is 'grpc': set \
                 loader.transport to grpc or leave it unset",
                "{yaml}"
            );
        }
    }

    /// A default destination on the bus contradicts `transport: grpc`, alone or
    /// as one leg of a fan-out.
    #[test]
    fn a_default_destination_on_the_bus_against_transport_grpc_is_refused() {
        let err = load_yaml("transport: grpc\ndestinations:\n  default: kafka\n")
            .validate()
            .expect_err("the bus contradicts transport")
            .to_string();
        assert_eq!(
            err,
            "configuration error: destinations.default 'kafka' reaches the bus but transport \
             is 'grpc': name a gRPC destination such as loader or leave destinations.default \
             unset"
        );

        for yaml in [
            "transport: grpc\ndestinations:\n  default: [loader, kafka]\n",
            "transport: grpc\ndestinations:\n  default: audit_bus\n  audit_bus:\n    kafka:\n      \
             topic: audit_land\n",
        ] {
            let err = load_yaml(yaml)
                .validate()
                .expect_err("the bus contradicts transport")
                .to_string();
            assert!(
                err.contains("reaches the bus but transport is 'grpc'"),
                "{yaml}: {err}"
            );
        }
    }

    /// An empty destination list routes a record nowhere and answers it
    /// delivered, so it is refused for the default and for a source, and the
    /// same configs with a destination in the list validate.
    #[test]
    fn an_empty_destination_list_is_refused() {
        let brokers = "kafka:\n  brokers: [\"localhost:9092\"]\n";
        for (empty, filled, names) in [
            (
                "destinations:\n  default: []\n",
                "destinations:\n  default: [kafka]\n",
                "destinations.default",
            ),
            (
                "destinations:\n  sources:\n    orders: []\n",
                "destinations:\n  sources:\n    orders: [kafka]\n",
                "destinations.sources.orders",
            ),
        ] {
            // The plaintext broker is refused in production, so the app environment is pinned.
            in_app_env(None, || {
                let err = load_yaml(&format!("{brokers}{empty}"))
                    .validate()
                    .expect_err("an empty list delivers nowhere")
                    .to_string();
                assert!(err.contains(names), "{empty}: {err}");
                load_yaml(&format!("{brokers}{filled}"))
                    .validate()
                    .unwrap_or_else(|e| panic!("{filled}: {e}"));
            });
        }
    }

    /// A config with no `transport` key loads exactly as parse, flat env and
    /// normalize leave it, so the two-key gRPC form dfe-engine renders keeps working.
    #[test]
    fn a_config_without_transport_loads_unchanged() {
        for yaml in [
            "destinations:\n  default: loader\nloader:\n  transport: grpc\n",
            "kafka:\n  brokers: [\"localhost:9092\"]\n",
            "kafka:\n  brokers: [\"localhost:9092\"]\ndestinations:\n  default: loader\n",
        ] {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("config.yaml");
            std::fs::write(&path, yaml).expect("write config");
            let path = path.to_str().expect("utf-8 path");
            // The load with no transport step: parse, flat env, normalize.
            temp_env::with_var("DFE_RECEIVER_TRANSPORT", None::<&str>, || {
                let mut before: Config =
                    scalo::yaml::from_str(yaml, path, scalo::yaml::Profile::Config).unwrap();
                before.apply_flat_env(ENV_PREFIX);
                before.normalize();
                let now = Config::load_from_file(path).unwrap();
                assert_eq!(
                    serde_json::to_value(&now).unwrap(),
                    serde_json::to_value(&before).unwrap(),
                    "{yaml}"
                );
                now.validate().unwrap();
            });
        }

        // Both forms send the default to the loader over gRPC.
        let two_keys = load_yaml("destinations:\n  default: loader\nloader:\n  transport: grpc\n");
        let one_key = load_yaml("transport: grpc\n");
        assert_eq!(two_keys.transport, TRANSPORT_KAFKA);
        assert_eq!(two_keys.loader.transport, one_key.loader.transport);
        assert_eq!(
            serde_json::to_value(two_keys.resolved_destinations()).unwrap(),
            serde_json::to_value(one_key.resolved_destinations()).unwrap()
        );
    }

    #[test]
    fn an_unknown_transport_is_refused() {
        for (yaml, value) in [
            ("transport: Grpc\n", "Grpc"),
            ("transport: memory\n", "memory"),
            ("transport: \"\"\n", ""),
        ] {
            let config = load_yaml(yaml);
            assert_eq!(
                config.destinations.default,
                DestinationRef::from(BUS_DESTINATION),
                "an unknown transport fills nothing"
            );
            let err = config.validate().expect_err(yaml).to_string();
            assert_eq!(
                err,
                format!(
                    "configuration error: transport must be one of: kafka, grpc (got '{value}')"
                )
            );
        }
    }

    /// `DFE_RECEIVER_TRANSPORT` picks the transport under `--config` as the key
    /// does, and beats the key in the file.
    #[test]
    fn the_transport_env_var_selects_the_transport_under_a_config_file() {
        let config =
            load_with_transport_env("kafka:\n  brokers: [\"localhost:9092\"]\n", Some("grpc"))
                .unwrap();
        assert_eq!(config.transport, TRANSPORT_GRPC);
        assert_eq!(
            config.destinations.default,
            DestinationRef::from(LOADER_DESTINATION)
        );
        assert_eq!(config.loader.transport, TRANSPORT_GRPC);
        config.validate().unwrap();

        let err = load_with_transport_env("loader:\n  transport: kafka\n", Some("grpc"))
            .unwrap()
            .validate()
            .expect_err("the file contradicts the environment")
            .to_string();
        assert!(
            err.contains("loader.transport is 'kafka' but transport is 'grpc'"),
            "{err}"
        );

        let config = load_with_transport_env(
            "transport: grpc\nkafka:\n  brokers: [\"localhost:9092\"]\n",
            Some("kafka"),
        )
        .unwrap();
        assert_eq!(config.transport, TRANSPORT_KAFKA);
        assert_eq!(
            config.destinations.default,
            DestinationRef::from(BUS_DESTINATION)
        );
        assert_eq!(config.loader.transport, TRANSPORT_KAFKA);
    }

    /// The cascade with no `--config` tells a key the environment sets from one
    /// left to its default.
    #[test]
    fn the_cascade_tells_a_set_loader_transport_from_a_default() {
        temp_env::with_vars(
            [
                ("DFE_RECEIVER__TRANSPORT", Some("grpc")),
                ("DFE_RECEIVER__LOADER__TRANSPORT", Some("kafka")),
            ],
            || {
                let config = Config::from_cascade(&cascade()).expect("the cascade loads");
                assert_eq!(config.transport, TRANSPORT_GRPC);
                assert_eq!(
                    config.destinations.default,
                    DestinationRef::from(LOADER_DESTINATION),
                    "unset, the default destination follows transport"
                );
                assert_eq!(config.loader.transport, TRANSPORT_KAFKA, "set, it is kept");
                let err = config.validate().unwrap_err().to_string();
                assert!(
                    err.contains("loader.transport is 'kafka' but transport is 'grpc'"),
                    "{err}"
                );
            },
        );
    }

    /// The loader's default address is the port the manifest gives its Push
    /// listener (dfe-infra apps.yaml `dfe-loader.endpoints.push`).
    #[test]
    fn the_loader_default_address_is_the_manifest_push_port() {
        let config = Config::default();
        assert_eq!(config.loader.address, "dfe-loader:6000");
        assert_eq!(
            config.loader.effective_grpc_endpoint(),
            "http://dfe-loader:6000"
        );
    }

    /// `loader.grpc_tls` and a named destination's `grpc.tls` load from the
    /// file and reach the resolved destinations, and `grpc_tls` turns the
    /// derived loader endpoint to `https://`.
    #[test]
    fn grpc_tls_sections_reach_the_resolved_destinations() {
        use scalo::tls::{CryptoProfile, TrustChoice};

        let yaml = "loader:\n  transport: grpc\n  grpc_tls:\n    profile: cnsa2\n    \
                    trust: bundle\n    ca_paths: /etc/tls/ca.crt\n\
                    destinations:\n  default: [loader, archive]\n  archive:\n    \
                    grpc:\n      endpoint: https://dfe-archiver:6000\n      tls:\n        \
                    profile: cnsa2\n";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        let expected = scalo::tls_config::ClientTlsConfig {
            profile: CryptoProfile::Cnsa2,
            trust: TrustChoice::Bundle,
            ca_paths: vec!["/etc/tls/ca.crt".into()],
            ..scalo::tls_config::ClientTlsConfig::default()
        };
        assert_eq!(
            config.loader.effective_grpc_endpoint(),
            "https://dfe-loader:6000"
        );

        let resolved = config.resolved_destinations();
        let loader = resolved.named[LOADER_DESTINATION].grpc.as_ref().unwrap();
        assert_eq!(loader.endpoint, "https://dfe-loader:6000");
        assert_eq!(loader.tls.as_ref(), Some(&expected));
        let archive = resolved.named["archive"].grpc.as_ref().unwrap();
        assert_eq!(archive.endpoint, "https://dfe-archiver:6000");
        assert_eq!(
            archive.tls.as_ref().map(|tls| tls.profile),
            Some(CryptoProfile::Cnsa2)
        );

        let mut explicit = config.loader.clone();
        explicit.grpc_endpoint = Some("https://loader.example:7000".into());
        assert_eq!(
            explicit.effective_grpc_endpoint(),
            "https://loader.example:7000",
            "an explicit endpoint wins"
        );
    }

    #[test]
    fn test_invalid_pressure_threshold() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.buffer.pressure_threshold = 1.5;

        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("buffer.pressure_threshold"), "got: {err}");
    }

    /// An auto-detected memory limit leaves the queue counting records.
    #[test]
    fn the_default_buffer_bound_counts_records() {
        assert_eq!(
            BufferConfig::default().queue_bound(),
            QueueBound::Records(DEFAULT_QUEUE_RECORDS)
        );
    }

    /// A configured memory limit bounds the queue in bytes, scaled by the
    /// pressure threshold.
    #[test]
    fn a_configured_memory_limit_bounds_the_queue_in_bytes() {
        let config = BufferConfig {
            memory_limit: 8 * 1024 * 1024,
            pressure_threshold: 0.75,
            ..Default::default()
        };
        assert_eq!(config.queue_bound(), QueueBound::Bytes(6 * 1024 * 1024));
    }

    // -- env override tests --
    // Each test sets env vars, runs apply_flat_env on a default config,
    // then cleans up. Tests are serial-safe because they use unique var names.

    fn with_env<F: FnOnce()>(vars: &[(&str, &str)], f: F) {
        // temp_env handles unsafe set_var/remove_var internally with a mutex guard.
        let owned: Vec<(&str, Option<&str>)> = vars.iter().map(|(k, v)| (*k, Some(*v))).collect();
        temp_env::with_vars(owned, f);
    }

    #[test]
    fn test_env_override_transport() {
        with_env(&[("DFE_RECEIVER_TRANSPORT", "grpc")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.transport, TRANSPORT_GRPC);
        });
    }

    #[test]
    fn test_env_override_bind_address() {
        with_env(&[("DFE_RECEIVER_BIND_ADDRESS", "127.0.0.1:9999")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.server.bind_address, "127.0.0.1:9999");
        });
    }

    #[test]
    fn test_env_override_max_body_size() {
        with_env(&[("DFE_RECEIVER_MAX_BODY_SIZE", "5242880")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.server.max_body_size, 5_242_880);
        });
    }

    #[test]
    fn test_env_override_request_timeout_ms() {
        with_env(&[("DFE_RECEIVER_REQUEST_TIMEOUT_MS", "60000")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.server.request_timeout_ms, 60_000);
        });
    }

    #[test]
    fn test_env_override_enrich() {
        with_env(&[("DFE_RECEIVER_ENRICH", "false")], || {
            let mut config = Config::default();
            assert!(config.routing.enrich);
            config.apply_flat_env(ENV_PREFIX);
            assert!(!config.routing.enrich);
        });

        with_env(&[("DFE_RECEIVER_ENRICH", "true")], || {
            let mut config = Config::default();
            config.routing.enrich = false;
            config.apply_flat_env(ENV_PREFIX);
            assert!(config.routing.enrich);
        });
    }

    /// Bearer tokens come from each listener's `auth.bearer.secret_source`
    /// alone, so a variable under the old name changes nothing.
    #[test]
    fn a_bearer_tokens_variable_sets_no_token() {
        with_env(&[("DFE_RECEIVER_BEARER_TOKENS", "alpha\nbeta")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(
                config.server.auth.bearer.tokens,
                Vec::<SensitiveString>::new()
            );
        });
    }

    #[test]
    fn test_env_override_dlq() {
        with_env(
            &[
                ("DFE_RECEIVER_DLQ_ENABLED", "true"),
                ("DFE_RECEIVER_DLQ_TOPIC", "dfe_receiver_dlq"),
                ("DFE_RECEIVER_DLQ_MODE", "kafka_only"),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                assert!(config.routing.dlq.enabled);
                assert_eq!(config.routing.dlq.topic, "dfe_receiver_dlq");
                assert_eq!(config.routing.dlq.mode, "kafka_only");
            },
        );
    }

    #[test]
    fn dlq_to_scalo_topic_selects_common_routing() {
        let cfg = DlqConfig {
            topic: "dfe_receiver_dlq".to_string(),
            ..DlqConfig::default()
        };
        let rc = cfg.to_scalo_config(&WecConfig::default());
        assert_eq!(rc.kafka.common_topic.as_deref(), Some("dfe_receiver_dlq"));
        assert_eq!(rc.kafka.routing, scalo::dlq::DlqRouting::Common);
    }

    #[test]
    fn dlq_to_scalo_empty_topic_keeps_per_table_routing() {
        let cfg = DlqConfig {
            topic: String::new(),
            ..DlqConfig::default()
        };
        let rc = cfg.to_scalo_config(&WecConfig::default());
        assert_eq!(rc.kafka.routing, scalo::dlq::DlqRouting::PerTable);
        // An empty topic stays set, so scalo does not swap in its `<service>.dlq` default.
        assert_eq!(rc.kafka.common_topic.as_deref(), Some(""));
    }

    #[test]
    fn dlq_to_scalo_unknown_mode_falls_back_to_cascade() {
        let cfg = DlqConfig {
            mode: "kafka-only".to_string(),
            ..DlqConfig::default()
        };
        let rc = cfg.to_scalo_config(&WecConfig::default());
        assert_eq!(rc.mode, scalo::dlq::DlqMode::Cascade);
        assert!(rc.enabled);
    }

    #[test]
    fn dlq_kafka_send_timeout_reaches_the_scalo_kafka_backend() {
        let config: Config = scalo::yaml::from_str(
            "routing:\n  dlq:\n    kafka_send_timeout_ms: 250\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        let rc = config.routing.dlq.to_scalo_config(&config.wec);
        assert_eq!(rc.kafka.send_timeout_ms, 250);
    }

    #[test]
    fn the_dlq_file_limits_reach_the_scalo_file_backend() {
        for (set, max_bytes, max_files) in [
            ("{}", Some(32 << 20), Some(29)),
            (
                r#"{"file_max_bytes":1024,"file_max_files":3}"#,
                Some(1024),
                Some(3),
            ),
            (r#"{"file_max_bytes":0,"file_max_files":0}"#, None, None),
        ] {
            let dlq: DlqConfig = serde_json::from_str(set).unwrap();
            let write = dlq.to_scalo_config(&WecConfig::default()).file.write;
            assert_eq!(
                (write.max_bytes, write.max_files),
                (max_bytes, max_files),
                "{set}"
            );
        }
    }

    #[test]
    fn dead_letters_are_synced_to_disk_when_windows_events_are_on() {
        for (set, windows, durable) in [
            (None, false, false),
            (None, true, true),
            (Some(false), true, false),
            (Some(true), false, true),
        ] {
            let dlq = DlqConfig {
                file_durable: set,
                ..DlqConfig::default()
            };
            let wec = WecConfig {
                enabled: windows,
                ..WecConfig::default()
            };
            let write = dlq.to_scalo_config(&wec).file.write;
            assert_eq!(write.durable, durable, "{set:?}, wec {windows}");
        }
    }

    /// What the file DLQ keeps of a record fits a file with the entry's fields,
    /// and a tiny file still keeps some. Entries go to a broker in batches.
    #[test]
    fn the_dlq_payload_cap_and_batch_follow_its_backends() {
        let kafka = scalo::dlq::DlqConfig::default();
        let (whole, both) = (Some(25_162_752), kafka.batch_size);
        for (mode, kafka_enabled, file_max_bytes, cap, batch) in [
            ("cascade", true, 32 << 20, whole, both),
            ("fan_out", true, 32 << 20, whole, both),
            ("cascade", false, 32 << 20, whole, 1),
            ("fan_out", false, 32 << 20, whole, 1),
            ("file_only", true, 32 << 20, whole, 1),
            ("file_only", true, 1, Some(1024), 1),
            ("file_only", true, 0, None, 1),
            ("kafka_only", true, 32 << 20, kafka.max_payload_bytes, both),
        ] {
            let dlq = DlqConfig {
                mode: mode.into(),
                kafka_enabled,
                file_max_bytes,
                ..DlqConfig::default()
            };
            let got = dlq.to_scalo_config(&WecConfig::default());
            assert_eq!(
                (got.max_payload_bytes, got.batch_size),
                (cap, batch),
                "{mode}, kafka {kafka_enabled}, files of {file_max_bytes}"
            );
        }
    }

    #[test]
    fn an_unset_dlq_kafka_send_timeout_keeps_the_scalo_default() {
        let rc = DlqConfig::default().to_scalo_config(&WecConfig::default());
        assert_eq!(
            rc.kafka.send_timeout_ms,
            scalo::dlq::KafkaDlqConfig::default().send_timeout_ms
        );
    }

    #[test]
    fn test_env_override_kafka_brokers() {
        with_env(
            &[("DFE_RECEIVER_KAFKA_BROKERS", "broker1:9092, broker2:9092")],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                assert_eq!(
                    config.kafka.brokers,
                    vec!["broker1:9092".to_string(), "broker2:9092".to_string()]
                );
            },
        );
    }

    #[test]
    fn test_env_override_kafka_client_id() {
        with_env(&[("DFE_RECEIVER_KAFKA_CLIENT_ID", "my-receiver")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.kafka.client_id, "my-receiver");
        });
    }

    #[test]
    fn test_env_override_kafka_sasl() {
        with_env(
            &[
                ("DFE_RECEIVER_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
                ("DFE_RECEIVER_KAFKA_SASL_USER", "admin"),
                ("DFE_RECEIVER_KAFKA_SASL_PASSWORD", "secret"),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                config.normalize();
                let sasl = config.kafka.sasl.unwrap();
                assert!(sasl.enabled);
                assert_eq!(sasl.mechanism, "SCRAM-SHA-512");
                assert_eq!(sasl.username, "admin");
                assert_eq!(sasl.password.expose(), "secret");
            },
        );
    }

    #[test]
    fn test_env_override_kafka_security_protocol() {
        // SSL variant
        with_env(
            &[("DFE_RECEIVER_KAFKA_SECURITY_PROTOCOL", "SASL_SSL")],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                assert!(config.kafka.tls.enabled);
            },
        );
        // PLAINTEXT variant
        with_env(
            &[("DFE_RECEIVER_KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);
                assert!(!config.kafka.tls.enabled);
            },
        );
    }

    #[test]
    fn test_env_override_default_source() {
        with_env(&[("DFE_RECEIVER_DEFAULT_SOURCE", "firewall")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.routing.default_source, "firewall");
        });
    }

    #[test]
    fn test_env_override_topic_suffix() {
        with_env(&[("DFE_RECEIVER_TOPIC_SUFFIX", "_raw")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.routing.topic_suffix, "_raw");
        });
    }

    #[test]
    fn test_env_override_memory_limit() {
        with_env(&[("DFE_RECEIVER_MEMORY_LIMIT", "1073741824")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.buffer.memory_limit, 1_073_741_824);
        });
    }

    #[test]
    fn test_env_override_pressure_threshold() {
        with_env(&[("DFE_RECEIVER_PRESSURE_THRESHOLD", "0.9")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert!((config.buffer.pressure_threshold - 0.9).abs() < f64::EPSILON);
        });
    }

    /// scalo's runtime reads the scaling gate from the cascade, never from the
    /// receiver's typed config, so a flat name for it would set a field nothing
    /// reads. Left unread, scalo warns about it.
    #[test]
    fn flat_env_names_for_cascade_sections_set_nothing() {
        let env = [
            ("DFE_RECEIVER_SCALING_ENABLED", "false"),
            ("DFE_RECEIVER_SCALING_MEMORY_GATE_THRESHOLD", "0.5"),
        ];
        with_env(&env, || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            let default = Config::default();
            assert_eq!(config.scaling.enabled, default.scaling.enabled);
            assert!(
                (config.scaling.memory_gate_threshold - default.scaling.memory_gate_threshold)
                    .abs()
                    < f64::EPSILON
            );
        });
    }

    #[test]
    fn test_env_override_config_reload_secs() {
        with_env(&[("DFE_RECEIVER_CONFIG_RELOAD_SECS", "60")], || {
            let mut config = Config::default();
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.config_reload_secs, 60);
        });
    }

    #[test]
    fn test_env_override_invalid_number_ignored() {
        with_env(&[("DFE_RECEIVER_MAX_BODY_SIZE", "not_a_number")], || {
            let mut config = Config::default();
            let original_size = config.server.max_body_size;
            config.apply_flat_env(ENV_PREFIX);
            assert_eq!(config.server.max_body_size, original_size);
        });
    }

    #[test]
    fn test_kafka_default_turns_stats_off() {
        // The sink's and the DLQ producer's contexts have no stats handler, so
        // librdkafka building the JSON is work nothing reads.
        let config = KafkaConfig::default();
        assert_eq!(
            config.librdkafka_overrides.get("statistics.interval.ms"),
            Some(&"0".to_string()),
        );
    }

    #[test]
    fn test_kafka_overrides_passed_to_scalo() {
        let mut config = KafkaConfig {
            brokers: vec!["localhost:9092".to_string()],
            ..KafkaConfig::default()
        };
        config
            .librdkafka_overrides
            .insert("message.max.bytes".to_string(), "2097152".to_string());

        let scalo = config.to_scalo_kafka_config_for_producer().unwrap();
        assert_eq!(
            scalo.librdkafka_overrides.get("statistics.interval.ms"),
            Some(&"0".to_string()),
        );
        assert_eq!(
            scalo.librdkafka_overrides.get("message.max.bytes"),
            Some(&"2097152".to_string()),
        );
    }

    #[test]
    fn test_kafka_yaml_overrides_stats() {
        let yaml = r#"
kafka:
  brokers:
    - "localhost:9092"
  librdkafka_overrides:
    statistics.interval.ms: "5000"
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        let scalo = config.kafka.to_scalo_kafka_config_for_producer().unwrap();
        assert_eq!(
            scalo.librdkafka_overrides.get("statistics.interval.ms"),
            Some(&"5000".to_string()),
            "user config must override the default"
        );
    }

    /// Run `f` with scalo's app environment resolving from `app_env` alone.
    fn in_app_env<R>(app_env: Option<&str>, f: impl FnOnce() -> R) -> R {
        temp_env::with_vars(
            [("APP_ENV", app_env), ("ENVIRONMENT", None), ("ENV", None)],
            f,
        )
    }

    /// A bus config authenticating with SASL `mechanism`, over TLS or not.
    fn sasl_bus(mechanism: &str, tls: bool) -> Config {
        let mut config = Config::default();
        config.kafka.brokers = vec!["kafka:9092".to_string()];
        config.kafka.sasl = Some(SaslConfig {
            enabled: true,
            mechanism: mechanism.to_string(),
            username: "dfe".to_string(),
            password: SensitiveString::new("secret"),
        });
        config.kafka.tls.enabled = tls;
        config
    }

    /// `kafka.tls` is scalo's client section beside `enabled`, and reaches the
    /// producer whole.
    #[test]
    fn the_kafka_tls_section_reaches_the_producer() {
        let config: Config = scalo::yaml::from_str(
            "kafka:\n  brokers: [kafka:9093]\n  tls:\n    enabled: true\n    trust: bundle\n    \
             ca_paths: /etc/tls/ca.pem\n    client_cert_path: /etc/tls/client.pem\n    \
             client_key_path: /etc/tls/client.key\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        let tls = config
            .kafka
            .to_scalo_kafka_config_for_producer()
            .unwrap()
            .tls;
        assert_eq!(tls.trust, scalo::tls_config::TrustChoice::Bundle);
        assert_eq!(tls.ca_paths, [std::path::PathBuf::from("/etc/tls/ca.pem")]);
        assert_eq!(
            tls.client_cert_path.as_deref(),
            Some("/etc/tls/client.pem".as_ref())
        );
        assert_eq!(
            tls.client_key_path.as_deref(),
            Some("/etc/tls/client.key".as_ref())
        );
    }

    /// Every TLS key the `tls` sections replaced fails the load, naming the key
    /// to set, so an old config never runs with its CA or client certificate
    /// dropped.
    #[test]
    fn a_removed_tls_key_fails_the_load_naming_its_replacement() {
        for (yaml, replacement) in [
            (
                "kafka:\n  tls:\n    ca_file: /ca.pem\n",
                "ca_paths with trust: bundle",
            ),
            (
                "kafka:\n  tls:\n    cert_file: /c.pem\n",
                "client_cert_path",
            ),
            ("kafka:\n  tls:\n    key_file: /k.pem\n", "client_key_path"),
            (
                "kafka:\n  tls:\n    ca_file: null\n",
                "ca_paths with trust: bundle",
            ),
            (
                "server:\n  tls:\n    ca_file: /ca.pem\n",
                "ca_files, a list",
            ),
            (
                "syslog:\n  tls:\n    ca_file: /ca.pem\n",
                "ca_files, a list",
            ),
            (
                "lumberjack:\n  tls:\n    ca_file: /ca.pem\n",
                "ca_files, a list",
            ),
            ("kafka:\n  tls:\n    ca_path: /ca.pem\n", "ca_paths"),
        ] {
            let error =
                scalo::yaml::from_str::<Config>(yaml, "config.yaml", scalo::yaml::Profile::Config)
                    .err()
                    .unwrap_or_else(|| panic!("loaded without error: {yaml}"))
                    .to_string();
            assert!(error.contains(replacement), "{yaml}: {error}");
        }
    }

    /// A PLAIN password never crosses a plaintext transport, whatever the
    /// environment: startup refuses it and names the setting that fixes it.
    #[test]
    fn plain_over_a_plaintext_transport_is_refused_in_any_environment() {
        for app_env in [None, Some("development"), Some("production")] {
            for allow_insecure_transport in [false, true] {
                in_app_env(app_env, || {
                    let mut config = sasl_bus("plain", false);
                    config.kafka.allow_insecure_transport = allow_insecure_transport;
                    let message = config
                        .validate()
                        .expect_err("PLAIN over sasl_plaintext")
                        .to_string();
                    assert!(
                        message.contains("SASL PLAIN requires security_protocol=sasl_ssl"),
                        "{app_env:?}: {message}"
                    );
                    assert!(message.contains("kafka.tls.enabled"), "{message}");
                    assert!(
                        sasl_bus("plain", true).validate().is_ok(),
                        "{app_env:?}: PLAIN over TLS"
                    );
                });
            }
        }
    }

    /// SCRAM over a plaintext transport starts outside production. In
    /// production the unencrypted transport is refused unless
    /// `kafka.allow_insecure_transport` opts in.
    #[test]
    fn an_unencrypted_transport_is_refused_in_production_without_the_opt_in() {
        in_app_env(None, || {
            assert!(sasl_bus("SCRAM-SHA-512", false).validate().is_ok());
        });
        in_app_env(Some("production"), || {
            let message = sasl_bus("SCRAM-SHA-512", false)
                .validate()
                .expect_err("sasl_plaintext in production")
                .to_string();
            assert!(message.contains("not permitted in production"), "{message}");
            assert!(message.contains("allow_insecure_transport"), "{message}");
            assert!(sasl_bus("SCRAM-SHA-512", true).validate().is_ok());

            let mut opted_in = sasl_bus("SCRAM-SHA-512", false);
            opted_in.kafka.allow_insecure_transport = true;
            opted_in
                .validate()
                .expect("the opt-in starts over sasl_plaintext");
            for producer in [
                opted_in.kafka.to_scalo_kafka_config_for_producer(),
                opted_in.kafka.to_scalo_kafka_config(),
            ] {
                assert!(
                    producer
                        .expect("the opt-in builds")
                        .allow_insecure_transport
                );
            }
        });
    }

    /// `kafka.allow_insecure_transport` is off by default and reaches the
    /// config from both double-underscore env forms.
    #[test]
    fn the_kafka_opt_in_reaches_the_config_from_the_env() {
        assert!(!Config::default().kafka.allow_insecure_transport);
        for name in [
            "DFE_RECEIVER_KAFKA__ALLOW_INSECURE_TRANSPORT",
            "DFE_RECEIVER__KAFKA__ALLOW_INSECURE_TRANSPORT",
        ] {
            let config =
                temp_env::with_var(name, Some("true"), || Config::from_cascade(&cascade()))
                    .unwrap();
            assert!(config.kafka.allow_insecure_transport, "{name}");
        }
    }

    /// A number under `one_way_udp.listen` is read from the env, beside the
    /// listener's own defaults.
    #[test]
    fn a_one_way_udp_number_reaches_the_config_from_the_env() {
        for name in [
            "DFE_RECEIVER_ONE_WAY_UDP__LISTEN__MAX_SESSION_BYTES",
            "DFE_RECEIVER__ONE_WAY_UDP__LISTEN__MAX_SESSION_BYTES",
        ] {
            let config =
                temp_env::with_var(name, Some("3145728"), || Config::from_cascade(&cascade()))
                    .unwrap();
            let listen = config.one_way_udp.listen;
            assert_eq!(listen.max_session_bytes, 3 << 20, "{name}");
            assert_eq!(listen.address, "0.0.0.0:7400", "{name}");
            assert_eq!(listen.max_in_flight_bytes, 0, "{name}");
        }
    }

    /// A site is set up from the env alone, in both double-underscore forms.
    #[cfg(feature = "otlp")]
    #[test]
    fn a_relay_reaches_the_config_from_the_env() {
        use scalo::transport::otlp::OtlpProtocol;

        for prefix in ["DFE_RECEIVER_RELAY", "DFE_RECEIVER__RELAY"] {
            let vars = [
                ("PATH", "/data/relay"),
                ("MAX_DISK_BYTES", "8589934592"),
                ("OTLP__ENDPOINT", "http://central.example.com:4318"),
                ("OTLP__PROTOCOL", "http"),
                ("OTLP__TOKEN_FILE", "/run/secrets/relay-token"),
                ("OTLP__ALLOW_INSECURE_TRANSPORT", "true"),
            ]
            .map(|(key, value)| (format!("{prefix}__{key}"), Some(value)));
            let config = temp_env::with_vars(vars, || Config::from_cascade(&cascade())).unwrap();
            let want = RelayConfig {
                path: "/data/relay".into(),
                max_disk_bytes: 8 << 30,
                otlp: Some(RelayOtlp {
                    endpoint: "http://central.example.com:4318".into(),
                    protocol: OtlpProtocol::Http,
                    token_file: "/run/secrets/relay-token".into(),
                    allow_insecure_transport: true,
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(config.relay, Some(want), "{prefix}");

            let vars = [
                ("PATH", "/data/relay"),
                ("HTTP__ENDPOINT", "https://central.example.com:8443"),
                ("HTTP__TOKEN_FILE", "/run/secrets/relay-token"),
            ]
            .map(|(key, value)| (format!("{prefix}__{key}"), Some(value)));
            let config = temp_env::with_vars(vars, || Config::from_cascade(&cascade())).unwrap();
            let want = RelayConfig {
                path: "/data/relay".into(),
                http: Some(RelayHttp {
                    endpoint: "https://central.example.com:8443".into(),
                    token_file: "/run/secrets/relay-token".into(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(config.relay, Some(want), "{prefix}");

            let vars = [
                ("PATH", "/data/relay"),
                ("FILES__PATH", "/data/files"),
                ("FILES__SIGNING_KEY_FILE", "/run/secrets/site.key"),
                ("FILES__SITE", "north-1"),
            ]
            .map(|(key, value)| (format!("{prefix}__{key}"), Some(value)));
            let config = temp_env::with_vars(vars, || Config::from_cascade(&cascade())).unwrap();
            let want = RelayConfig {
                path: "/data/relay".into(),
                files: Some(RelayFiles {
                    path: "/data/files".into(),
                    signing_key_file: "/run/secrets/site.key".into(),
                    site: "north-1".into(),
                }),
                ..Default::default()
            };
            assert_eq!(config.relay, Some(want), "{prefix}");
        }
    }

    /// `autowash` reads as `autoparse` in a file. Both in one block, or an
    /// environment override spelt AUTOWASH, fails with an error naming both.
    #[test]
    fn autowash_is_autoparse_spelt_for_the_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        let load = |yaml: &str| {
            std::fs::write(&file, yaml).unwrap();
            Config::load_from_file(file.to_str().unwrap())
        };
        let config = load("syslog:\n  autowash:\n    enabled: true\n").unwrap();
        assert!(config.syslog.autoparse.enabled);

        let both = "syslog:\n  autoparse:\n    enabled: true\n  autowash:\n    enabled: true\n";
        let env = |name| {
            temp_env::with_var(name, Some("true"), || {
                load("syslog:\n  autoparse:\n    enabled: false\n")
            })
        };
        for (case, got) in [
            ("both in the file", load(both).map(drop)),
            (
                "AUTOWASH in the env",
                env("DFE_RECEIVER_SYSLOG__AUTOWASH__ENABLED").map(drop),
            ),
        ] {
            let err = got.unwrap_err().to_string();
            assert!(err.contains("`autowash`"), "{case}: {err}");
            assert!(err.contains("AUTOPARSE"), "{case}: {err}");
        }

        let config = env("DFE_RECEIVER_SYSLOG__AUTOPARSE__ENABLED").unwrap();
        assert!(config.syslog.autoparse.enabled, "AUTOPARSE in the env");
    }

    /// The documented underscore spellings reach librdkafka as its hyphenated names.
    #[test]
    fn the_sasl_mechanism_reaches_librdkafka_in_its_own_spelling() {
        for (configured, expected) in [
            ("scram_sha_512", "SCRAM-SHA-512"),
            ("scram_sha_256", "SCRAM-SHA-256"),
            ("SCRAM-SHA-512", "SCRAM-SHA-512"),
            ("plain", "PLAIN"),
        ] {
            let client = sasl_bus(configured, true)
                .kafka
                .to_scalo_config_with_suffix("");
            assert_eq!(
                client.sasl_mechanism.as_deref(),
                Some(expected),
                "{configured}"
            );
        }
    }

    /// No brokers builds no Kafka client, so there is nothing to refuse.
    #[test]
    fn a_brokerless_config_skips_the_kafka_check() {
        let mut config = sasl_bus("plain", false);
        config.kafka.brokers.clear();
        config.destinations.default = "loader".into();
        config.loader.transport = "grpc".to_string();
        in_app_env(None, || assert!(config.validate().is_ok()));
    }

    /// The contract's published default config, a plaintext broker with no
    /// SASL, still starts and builds a plaintext client.
    #[cfg(feature = "otlp")]
    #[test]
    fn the_published_default_config_still_starts() {
        let published = crate::deployment::contract()
            .default_config
            .expect("the contract publishes a default config");
        let config: Config = serde_json::from_value(published).unwrap();
        assert_eq!(
            config.kafka.brokers,
            ["kafka:9092"],
            "the published default moved"
        );
        assert!(config.kafka.sasl.is_none(), "the published default moved");

        in_app_env(None, || {
            config.validate().expect("the shipped default starts");
            let client = config.kafka.to_scalo_kafka_config_for_producer().unwrap();
            assert_eq!(client.security_protocol, "plaintext");
            assert_eq!(client.sasl_mechanism, None);
        });
    }

    /// A provider preset replaces the transport the receiver derived.
    #[test]
    fn a_provider_preset_is_applied() {
        let mut client = KafkaConfig {
            brokers: vec!["kafka:9092".to_string()],
            ..KafkaConfig::default()
        }
        .to_scalo_config_with_suffix("");
        assert_eq!(client.security_protocol, "plaintext");
        client.provider = Some("strimzi".to_string());

        let checked = in_app_env(None, || checked_client_config(client)).unwrap();
        assert_eq!(checked.security_protocol, "sasl_ssl");
        assert_eq!(checked.sasl_mechanism.as_deref(), Some("SCRAM-SHA-512"));
    }

    #[test]
    fn an_unknown_provider_is_refused() {
        let mut client = KafkaConfig::default().to_scalo_config_with_suffix("");
        client.provider = Some("kinesis".to_string());

        let message = in_app_env(None, || checked_client_config(client))
            .expect_err("an unknown provider")
            .to_string();
        assert!(
            message.contains(r#"unknown kafka provider "kinesis""#),
            "{message}"
        );
    }

    /// A config written for a release that had `validation.require_json` still
    /// loads, and a body that is not JSON is refused whatever it said.
    #[test]
    fn a_config_setting_the_removed_require_json_still_loads() {
        let yaml = r#"
validation:
  require_json: false
  required_fields: ["org_id"]
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(
            config.validation.required_fields,
            vec!["org_id".to_string()]
        );
        let validator = crate::validation::Validator::new(config.validation);
        assert!(matches!(
            validator.validate(&bytes::Bytes::from("not json")),
            crate::validation::ValidationResult::NotJson(_)
        ));
    }

    #[test]
    fn test_kafka_yaml_other_override_loses_stats_default() {
        // When user provides librdkafka_overrides in YAML, serde replaces
        // the entire map -- the default stats.interval.ms=0 is NOT merged.
        // This is acceptable: users who set overrides are advanced and can
        // add statistics.interval.ms themselves if needed.
        let yaml = r#"
kafka:
  brokers:
    - "localhost:9092"
  librdkafka_overrides:
    message.max.bytes: "2097152"
"#;
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(
            config
                .kafka
                .librdkafka_overrides
                .get("statistics.interval.ms"),
            None,
            "serde replaces default map -- only user-specified keys present"
        );
    }

    #[test]
    fn test_env_override_no_vars_set() {
        // Must go through temp_env even though it sets nothing: temp_env's
        // guard is what serialises against the other env tests, and reading
        // the process env unguarded means a concurrent with_env sets the very
        // variables this asserts are absent.
        temp_env::with_vars(
            [
                ("DFE_RECEIVER_BIND_ADDRESS", None::<&str>),
                ("DFE_RECEIVER_KAFKA_BROKERS", None),
                ("DFE_RECEIVER_DEFAULT_SOURCE", None),
                ("DFE_RECEIVER_CONFIG_RELOAD_SECS", None),
                ("DFE_RECEIVER_TRANSPORT", None),
            ],
            || {
                let mut config = Config::default();
                let original = config.clone();
                config.apply_flat_env(ENV_PREFIX);
                config.normalize();
                assert_eq!(config.transport, original.transport);
                assert_eq!(config.server.bind_address, original.server.bind_address);
                assert_eq!(config.kafka.brokers, original.kafka.brokers);
                assert_eq!(
                    config.routing.default_source,
                    original.routing.default_source
                );
                assert_eq!(config.config_reload_secs, original.config_reload_secs);
            },
        );
    }

    // ---------------------------------------------------------------------
    // Raw capture: flat env at both cascade levels
    // ---------------------------------------------------------------------

    #[test]
    fn test_env_override_raw_capture_common() {
        with_env(
            &[
                ("DFE_RECEIVER_RAW_CAPTURE_ENABLED", "true"),
                ("DFE_RECEIVER_RAW_CAPTURE_MAX_BYTES", "2048"),
                ("DFE_RECEIVER_RAW_CAPTURE_ON_OVERSIZE", "omit"),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);

                let resolved = config.raw_capture_for(&config.syslog.raw_capture);
                assert!(resolved.enabled);
                assert_eq!(resolved.max_bytes, 2048);
                assert_eq!(resolved.on_oversize, OversizePolicy::Omit);
            },
        );
    }

    #[test]
    fn test_env_override_raw_capture_per_transport() {
        with_env(
            &[("DFE_RECEIVER_SYSLOG_RAW_CAPTURE_ENABLED", "true")],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);

                // Only the named transport is switched on; the rest still inherit
                // the common block, which is still off.
                assert!(config.raw_capture_for(&config.syslog.raw_capture).enabled);
                assert!(!config.raw_capture_for(&config.flow.raw_capture).enabled);
            },
        );
    }

    #[test]
    fn test_env_override_raw_capture_transport_beats_common() {
        with_env(
            &[
                ("DFE_RECEIVER_RAW_CAPTURE_ENABLED", "true"),
                ("DFE_RECEIVER_FLOW_RAW_CAPTURE_ENABLED", "false"),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);

                assert!(config.raw_capture_for(&config.syslog.raw_capture).enabled);
                assert!(!config.raw_capture_for(&config.flow.raw_capture).enabled);
            },
        );
    }

    #[test]
    fn test_env_override_raw_capture_unknown_policy_keeps_current() {
        // A typo must not silently switch to truncate and retain payloads the
        // operator asked to drop.
        with_env(
            &[
                ("DFE_RECEIVER_RAW_CAPTURE_ON_OVERSIZE", "omit"),
                ("DFE_RECEIVER_SYSLOG_RAW_CAPTURE_ON_OVERSIZE", "drop"),
            ],
            || {
                let mut config = Config::default();
                config.apply_flat_env(ENV_PREFIX);

                assert!(config.syslog.raw_capture.on_oversize.is_none());
                assert_eq!(
                    config
                        .raw_capture_for(&config.syslog.raw_capture)
                        .on_oversize,
                    OversizePolicy::Omit
                );
            },
        );
    }

    // ---------------------------------------------------------------------
    // Security: SASL password redaction in Debug output
    // ---------------------------------------------------------------------

    #[test]
    fn bearer_debug_redacts_tokens() {
        let bearer = BearerConfig {
            tokens: vec!["super-secret-token".into(), "another".into()],
            secret_source: Some("file:/etc/secrets/tokens".to_string()),
            refresh_interval_secs: 300,
        };
        let debug_output = format!("{bearer:?}");

        assert!(
            !debug_output.contains("super-secret-token") && !debug_output.contains("another"),
            "token values must not appear in debug: {debug_output}"
        );
        assert!(
            debug_output.contains('2'),
            "token count should be visible: {debug_output}"
        );
        assert!(
            debug_output.contains("file:/etc/secrets/tokens"),
            "secret_source should stay visible: {debug_output}"
        );
    }

    #[test]
    fn test_sasl_debug_redacts_password() {
        let sasl = SaslConfig {
            enabled: true,
            mechanism: "SCRAM-SHA-512".to_string(),
            username: "kafka-admin".to_string(),
            password: "super-secret-production-password".into(),
        };
        let debug_output = format!("{sasl:?}");

        // Username and mechanism remain visible for operational debugging
        assert!(
            debug_output.contains("kafka-admin"),
            "username should be visible in debug: {debug_output}"
        );
        assert!(
            debug_output.contains("SCRAM-SHA-512"),
            "mechanism should be visible in debug: {debug_output}"
        );

        // Password must never appear, even partially
        assert!(
            !debug_output.contains("super-secret-production-password"),
            "password leaked in debug output: {debug_output}"
        );
        assert!(
            !debug_output.contains("super-secret"),
            "password prefix leaked in debug output: {debug_output}"
        );
        assert!(
            debug_output.contains("REDACTED"),
            "debug should explicitly mark redacted field: {debug_output}"
        );
    }

    #[test]
    fn test_sasl_debug_redacts_empty_password() {
        // Edge case: empty password is still redacted (never expose field content)
        let sasl = SaslConfig {
            enabled: false,
            mechanism: String::new(),
            username: String::new(),
            password: SensitiveString::default(),
        };
        let debug_output = format!("{sasl:?}");
        assert!(debug_output.contains("REDACTED"));
        // Empty password must not render as `password: ""` anywhere
        assert!(!debug_output.contains("password: \"\""));
    }

    #[test]
    fn test_sasl_debug_nested_in_kafka_config() {
        // Verify redaction survives nested Debug formatting
        let kafka = KafkaConfig {
            sasl: Some(SaslConfig {
                enabled: true,
                mechanism: "PLAIN".to_string(),
                username: "u".to_string(),
                password: "leakable-password-xyz".into(),
            }),
            ..KafkaConfig::default()
        };
        let debug_output = format!("{kafka:?}");
        assert!(!debug_output.contains("leakable-password-xyz"));
        assert!(debug_output.contains("REDACTED"));
    }

    // ---------------------------------------------------------------------
    // The receiver's `scaling:` YAML reaches the scalo ScalingPressure model.
    //
    // scalo's `ScalingPressure` takes weighted components. The receiver feeds
    // those components onto the runtime's shared engine (served
    // at `/scaling/pressure` to KEDA) via `ServiceApp::scaling_components`.
    // This loads a real `--config` file -- the deployed k8s path -- and asserts
    // the section yields the expected weighted components. No mocks.
    // ---------------------------------------------------------------------

    #[test]
    fn test_scaling_section_yields_pressure_components() {
        let dir = std::env::temp_dir().join(format!(
            "dfe-receiver-scaling-cascade-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("config.yaml");
        std::fs::write(
            &file,
            r"
scaling:
  enabled: true
  weight_request_rate: 0.30
  saturation_request_rate: 100000.0
  memory_gate_threshold: 0.8
",
        )
        .unwrap();

        let config = Config::load_from_file(file.to_str().unwrap())
            .expect("load receiver config from --config file");

        assert!(config.scaling.enabled);
        assert!((config.scaling.memory_gate_threshold - 0.8).abs() < f64::EPSILON);

        // The components the runtime's ScalingPressure registers for KEDA.
        let components = config.scaling.components();
        let names: Vec<&str> = components.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"request_rate"));
        assert!(names.contains(&"queue_depth"));
        assert!(names.contains(&"connections"));
        assert!(names.contains(&"memory"));
        assert!(names.contains(&"spill"));
        // The receiver is a push originator: no inbound Kafka lag component.
        assert!(!names.contains(&"lag"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A nested env var reaches its field beside a `--config` file, over what
    /// the file sets and where the file sets nothing.
    #[test]
    fn nested_env_reaches_a_field_under_a_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(
            &file,
            "kafka:\n  brokers: [kafka:9093]\n  tls:\n    enabled: true\n    trust: bundle\n    \
             client_cert_path: /file/client.pem\n",
        )
        .unwrap();
        temp_env::with_vars(
            [
                ("DFE_RECEIVER_KAFKA__TLS__CA_PATHS", Some("/env/ca.pem")),
                (
                    "DFE_RECEIVER_KAFKA__TLS__CLIENT_CERT_PATH",
                    Some("/env/client.pem"),
                ),
            ],
            || {
                let config = Config::load(Some(file.to_str().unwrap())).unwrap();
                let tls = config.kafka.tls.client.clone();
                assert_eq!(tls.ca_paths, [std::path::PathBuf::from("/env/ca.pem")]);
                assert_eq!(
                    tls.client_cert_path.as_deref(),
                    Some("/env/client.pem".as_ref())
                );
                assert_eq!(config.kafka.brokers, ["kafka:9093"]);
                assert_eq!(config.config_path.as_deref(), file.to_str());
            },
        );
    }

    #[test]
    fn test_receiver_scaling_config_tolerates_engine_keys() {
        // The receiver's OWN ScalingConfig must still deserialise when the YAML
        // also carries the engine's transport/params keys (no deny_unknown).
        let yaml = r"
scaling:
  enabled: true
  memory_gate_threshold: 0.8
  transport:
    inbound: http
    outbound: kafka
  params:
    cpu_target: 0.70
";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert!(config.scaling.enabled);
        assert!((config.scaling.memory_gate_threshold - 0.8).abs() < f64::EPSILON);
        // Legacy weighted defaults preserved (the engine keys were ignored).
        assert!((config.scaling.weight_request_rate - 0.30).abs() < f64::EPSILON);
    }

    /// Every key the example config sets under `scaling:` is one the receiver
    /// reads, so the example offers no knob that tunes nothing.
    #[test]
    fn every_scaling_key_in_the_example_is_read() {
        let example: serde_json::Value = scalo::yaml::from_str(
            include_str!("../../config.example.yaml"),
            "config.example.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        let read = serde_json::to_value(ScalingConfig::default()).unwrap();
        let read = read.as_object().unwrap();
        let example = example["scaling"]
            .as_object()
            .expect("the example has a scaling section");

        let unread: Vec<&String> = example
            .keys()
            .filter(|key| !read.contains_key(*key))
            .collect();
        assert!(
            unread.is_empty(),
            "example scaling keys nothing reads: {unread:?}"
        );
    }

    /// A cascade value that does not fit its field fails the load rather than
    /// starting the receiver on defaults.
    #[test]
    fn a_config_that_does_not_fit_fails_the_load() {
        temp_env::with_var(
            "DFE_RECEIVER__SERVER__MAX_BODY_SIZE",
            Some("not-a-number"),
            || {
                let err = Config::from_cascade(&cascade())
                    .expect_err("a value that does not fit fails the load");
                assert!(
                    matches!(err, Error::Config(ref msg) if msg.starts_with("invalid config")),
                    "{err}"
                );
            },
        );
    }

    /// Every key the example sets under `routing:` is one the receiver reads.
    #[test]
    fn every_routing_key_in_the_example_is_read() {
        let example: serde_json::Value = scalo::yaml::from_str(
            include_str!("../../config.example.yaml"),
            "config.example.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        let read = serde_json::to_value(RoutingConfig::default()).unwrap();
        let unread: Vec<&String> = example["routing"]
            .as_object()
            .expect("the example has a routing section")
            .keys()
            .filter(|key| read.get(key.as_str()).is_none())
            .collect();
        assert!(
            unread.is_empty(),
            "example routing keys nothing reads: {unread:?}"
        );
    }

    /// A routing key nothing reads refuses the config rather than routing by the defaults.
    #[test]
    fn a_routing_key_nothing_reads_is_refused() {
        for key in [
            "source_rules: []",
            "legacy_compat: false",
            "sorce_to_topic: {}",
        ] {
            let yaml = format!("routing:\n  {key}\n");
            let read: std::result::Result<Config, _> =
                scalo::yaml::from_str(&yaml, "config.yaml", scalo::yaml::Profile::Config);
            assert!(read.is_err(), "{key} was read");
        }
    }

    /// The rows and bindings the example documents in its comments read and check.
    #[test]
    fn the_documented_rules_and_bindings_read() {
        let yaml = r"
rules:
  rules:
    - id: crates-audit
      match: { field: _source, op: equals, value: crates_audit }
      set: { _source: { value: crates_audit } }
    - id: acme-firewall
      match: { field: data_stream.dataset, op: equals, value: cisco_asa.log }
      set: { _org_id: { value: acme } }
ingest_bindings:
  credentials:
    acme-ingest:
      orgs: [acme, acme-lab]
      default_org: acme
  listeners:
    syslog:
      orgs: [acme]
";
        let config: Config =
            scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();
        assert_eq!(config.rules.rules.len(), 2);
        assert_eq!(
            config.ingest_bindings.credentials["acme-ingest"].orgs,
            ["acme", "acme-lab"]
        );
        assert_eq!(
            config.ingest_bindings.listeners[&Listener::Syslog].orgs,
            ["acme"]
        );
        crate::routing::compile_rules(&config).unwrap();
        crate::tenancy::validate(&config.ingest_bindings).unwrap();
    }

    /// The example config parses and validates as the receiver loads it.
    #[test]
    fn the_example_config_loads() {
        let config: Config = scalo::yaml::from_str(
            include_str!("../../config.example.yaml"),
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        config.validate().unwrap();
    }

    /// The raw TCP listeners' idle and keepalive defaults, which the example
    /// config shows.
    #[test]
    fn the_example_shows_each_listeners_idle_and_keepalive_defaults() {
        let example: serde_json::Value = scalo::yaml::from_str(
            include_str!("../../config.example.yaml"),
            "config.example.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap();
        let defaults = serde_json::to_value(Config::default()).unwrap();
        for (listener, idle_ms) in [
            ("syslog", 600_000),
            ("lumberjack", 0),
            ("fluent", 0),
            ("gelf", 0),
        ] {
            assert_eq!(defaults[listener]["idle_timeout_ms"], idle_ms, "{listener}");
            for key in ["idle_timeout_ms", "tcp_keepalive_secs"] {
                assert_eq!(
                    example[listener][key], defaults[listener][key],
                    "{listener}.{key}"
                );
            }
        }
    }

    /// The example's `transport` flipped to grpc starts, so the example sets
    /// neither key that `transport: grpc` fills.
    #[test]
    fn the_example_config_loads_on_grpc() {
        let example = include_str!("../../config.example.yaml");
        let on_grpc = example.replace("\ntransport: \"kafka\"\n", "\ntransport: \"grpc\"\n");
        assert_ne!(on_grpc, example, "the example sets a top-level transport");

        let config = load_yaml(&on_grpc);
        assert_eq!(
            config.destinations.default,
            DestinationRef::from(LOADER_DESTINATION)
        );
        assert_eq!(config.loader.transport, TRANSPORT_GRPC);
        config.validate().unwrap();
    }
}
