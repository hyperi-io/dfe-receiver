// Project:   dfe-receiver
// File:      src/deployment.rs
// Purpose:   Deployment contract (SSoT for Docker, Helm, Compose artefacts)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Deployment contract for dfe-receiver.
//!
//! Defines the single source of truth used by scalo's deployment generators
//! to produce the Dockerfile and Docker Compose fragments, and that the
//! release emits for the thin chart it assembles on the scalo-service library
//! chart.

use scalo::deployment::{
    DeploymentContract, HealthContract, ImageProfile, KafkaLagTrigger, KedaConfig, KedaContract,
    NativeDepsContract, OciLabels, PortCondition, PortContract, ResourceList, ResourcesContract,
    SecretEnvContract, SecretGroupContract, WritablePath, base_image_from_cascade,
};

use crate::config::{DEFAULT_DLQ_FILE_PATH, DEFAULT_SPILLOVER_PATH};

/// Build the deployment contract for dfe-receiver.
///
/// Captures all deployment-facing configuration: ports, health paths,
/// secrets, writable paths, resources, KEDA scaling, and default config.
/// Artefact generators (`generate_dockerfile`, `generate_compose_fragment`)
/// and the released thin chart use this contract as their single source of
/// truth.
#[allow(clippy::too_many_lines)]
pub fn contract() -> DeploymentContract {
    // Resolve the base image via the scalo cascade helper so the org-wide
    // `deployment.base_image` override (config or env) wins before falling
    // back to scalo's DEFAULT_BASE_IMAGE. NEVER hardcode a distro here, which
    // would miss both.
    let base_image = base_image_from_cascade();
    DeploymentContract {
        app_name: "dfe-receiver".into(),
        binary_name: "dfe-receiver".into(),
        native_deps: {
            // The scalo features Cargo.toml declares, read where the binary was built.
            let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
            let mut deps = NativeDepsContract::from_cargo_toml(&manifest, &base_image);
            // The wait-for-engine init container probes /readyz with curl from this image.
            deps.apt_packages.push("curl".into());
            deps
        },
        base_image,
        image_profile: ImageProfile::Production,
        description: "High-performance HTTP/gRPC receiver for PB/s scale data ingestion".into(),
        metrics_port: 9090,
        health: HealthContract {
            startup_budget_seconds: 60,
            ..HealthContract::default()
        },
        env_prefix: "DFE_RECEIVER".into(),
        metric_prefix: "receiver".into(),
        config_mount_path: "/etc/dfe-receiver/config.yaml".into(),
        image_registry: "ghcr.io/hyperi-io".into(),
        // Every listener but HTTP binds only while its section's `enabled` switch
        // is on. The ingest listeners are public, and gRPC is the in-cluster hop.
        extra_ports: vec![
            PortContract::tcp("http", 8080)
                .bound_from("server.bind_address")
                .public(),
            // Cleartext gRPC, so a proxy in front of it must speak h2c.
            PortContract::tcp("grpc", 6000)
                .when_equals("config.grpc.enabled", "true")
                .bound_from("grpc.bind_address")
                .app_protocol("kubernetes.io/h2c"),
            PortContract::tcp("otlp-grpc", 4317)
                .when_equals("config.otlp.enabled", "true")
                .bound_from("otlp.grpc_bind_address")
                .public(),
            PortContract::tcp("otlp-http", 4318)
                .when_equals("config.otlp.enabled", "true")
                .bound_from("otlp.http_bind_address")
                .public(),
            PortContract::tcp("beats", 5044)
                .when_equals("config.lumberjack.enabled", "true")
                .bound_from("lumberjack.bind_address")
                .public(),
            PortContract::tcp("hec", 8088)
                .when_equals("config.splunk_hec.enabled", "true")
                .bound_from("splunk_hec.bind_address")
                .public(),
            PortContract::tcp("prometheus-rw", 9091)
                .when_equals("config.prometheus_rw.enabled", "true")
                .bound_from("prometheus_rw.bind_address")
                .public(),
            PortContract::tcp("webhook", 8090)
                .when_equals("config.webhook.enabled", "true")
                .bound_from("webhook.bind_address")
                .public(),
            // An address of `wec.listeners` for each way to sign in, which no
            // one path names. A port with no listener takes no connection.
            PortContract::tcp("wec", 5986)
                .when_equals("config.wec.enabled", "true")
                .public(),
            PortContract::tcp("wec-certificate", 5987)
                .when_equals("config.wec.enabled", "true")
                .public(),
            PortContract::tcp("syslog", 514)
                .when_equals("config.syslog.enabled", "true")
                .bound_from("syslog.tcp_bind_address")
                .public(),
            PortContract::udp("syslog-udp", 514)
                .when_equals("config.syslog.enabled", "true")
                .bound_from("syslog.udp_bind_address")
                .public(),
            // Binds only when syslog.tls.enabled is also on; one gate path cannot say both.
            PortContract::tcp("syslog-tls", 6514)
                .when_equals("config.syslog.enabled", "true")
                .bound_from("syslog.tls_bind_address")
                .public(),
            PortContract::tcp("fluent", 24224)
                .when_equals("config.fluent.enabled", "true")
                .bound_from("fluent.bind_address")
                .public(),
            PortContract::tcp("gelf", 12201)
                .when_equals("config.gelf.enabled", "true")
                .bound_from("gelf.bind_address")
                .public(),
            PortContract::udp("one-way-udp", 7400)
                .when_equals("config.one_way_udp.enabled", "true")
                .bound_from("one_way_udp.listen.address")
                .public(),
            // Unified flow mode only: split mode binds its own operator-chosen ports.
            PortContract::udp("netflow", 2055)
                .when_equals("config.flow.enabled", "true")
                .bound_from("flow.bind_address")
                .public(),
            PortContract::udp("netflow-ipfix", 4739)
                .when_equals("config.flow.enabled", "true")
                .bound_from("flow.bind_address")
                .public(),
            PortContract::udp("sflow", 6343)
                .when_equals("config.flow.enabled", "true")
                .bound_from("flow.bind_address")
                .public(),
        ],
        // The config reloader takes an edit to each, so it needs no pod roll. The one
        // exception is a relay credential, which needs a restart where the pod started
        // with settings `relay::Delivery` refuses.
        hot_paths: vec!["rules".into(), "ingest_bindings".into()],
        entrypoint_args: vec!["--config".into(), "/etc/dfe-receiver/config.yaml".into()],
        secrets: secrets(),
        default_config: default_config(),
        depends_on: vec!["kafka".into()],
        oci_labels: OciLabels {
            title: "dfe-receiver".into(),
            description: "High-performance HTTP/gRPC receiver for PB/s scale data ingestion".into(),
            vendor: "HYPERI PTY LIMITED".into(),
            label_namespace: "io.hyperi".into(),
            // Drive the OCI licence label and the Dockerfile `# License:` and `# Copyright:` headers.
            licenses: "BUSL-1.1".into(),
            copyright: "(c) 2026 HYPERI PTY LIMITED".into(),
            ..OciLabels::default()
        },
        keda: Some(
            KedaContract::from_config(&KedaConfig {
                min_replicas: 1,
                max_replicas: 10,
                polling_interval: 15,
                cooldown_period: 120,
                cpu_enabled: true,
                cpu_threshold: 80,
                ..Default::default()
            })
            // The trigger reads one topic and group, and most receivers consume none.
            .with_kafka_trigger(KafkaLagTrigger::disabled()),
        ),
        // Reflectable config (scalo-rs#6): the derived JSON Schema of the full
        // Config (all ingest protocols + destinations, secret fields marked
        // x-scalo-secret) plus a capability catalog of the ingest protocols the
        // receiver accepts and the destinations it writes to.
        config_schema: Some(scalo::deployment::config_schema_json::<crate::config::Config>()),
        capabilities: capabilities(),
        // The spool and the file DLQ: the directories the app writes under a read-only root.
        writable_paths: vec![
            WritablePath::new("spool", DEFAULT_SPILLOVER_PATH)
                .size_limit("10Gi")
                .when(PortCondition::Equals {
                    path: "config.buffer.spillover.enabled".into(),
                    value: "true".into(),
                }),
            // Ungated: three dlq settings decide the file backend, and a gate reads one path.
            WritablePath::new("dlq", DEFAULT_DLQ_FILE_PATH).size_limit("2Gi"),
        ],
        termination_grace_seconds: 45,
        resources: ResourcesContract {
            requests: ResourceList {
                cpu: "200m".into(),
                memory: "256Mi".into(),
            },
            limits: ResourceList {
                cpu: "1".into(),
                memory: "512Mi".into(),
            },
        },
        ..DeploymentContract::default()
    }
}

/// The config keys the contract advertises as the deployment default. Each
/// value is read from `Config::default()`, so the two cannot drift.
const DEFAULT_CONFIG_KEYS: [&str; 49] = [
    "/server/bind_address",
    "/server/max_body_size",
    "/server/max_request_memory",
    "/server/request_timeout_ms",
    "/server/auth/mode",
    "/grpc/enabled",
    "/grpc/bind_address",
    "/otlp/enabled",
    "/otlp/grpc_bind_address",
    "/otlp/http_bind_address",
    "/otlp/mode",
    "/lumberjack/enabled",
    "/lumberjack/bind_address",
    "/splunk_hec/enabled",
    "/splunk_hec/bind_address",
    "/prometheus_rw/enabled",
    "/prometheus_rw/bind_address",
    "/webhook/enabled",
    "/wec/enabled",
    "/syslog/enabled",
    "/syslog/udp_bind_address",
    "/syslog/tcp_bind_address",
    "/syslog/tls_bind_address",
    "/fluent/enabled",
    "/fluent/bind_address",
    "/gelf/enabled",
    "/gelf/bind_address",
    "/one_way_udp/enabled",
    "/one_way_udp/listen/address",
    "/kafka_in/enabled",
    "/flow/enabled",
    "/flow/bind_address",
    "/flow/ports",
    "/flow/output/mode",
    "/flow/output/max_records_per_packet",
    "/flow/recv_buffer_bytes",
    "/flow/rate_limit/enabled",
    "/flow/rate_limit/packets_per_second",
    "/flow/rate_limit/burst",
    "/flow/rate_limit/cache_size",
    "/flow/netflow/enabled",
    "/flow/netflow/template_cache/max_per_exporter",
    "/flow/netflow/template_cache/max_exporters",
    "/flow/netflow/topic",
    "/flow/sflow/enabled",
    "/flow/sflow/topic",
    "/kafka/client_id",
    "/routing/default_source",
    "/routing/topic_suffix",
];

/// The deployment default config: [`DEFAULT_CONFIG_KEYS`] from
/// `Config::default()`, plus the values a deployment decides. The app has no
/// default broker, it serves the webhook on the HTTP listener unless
/// `webhook.bind_address` gives it its own, which the chart exposes on 8090,
/// and scalo's runtime owns the metrics address.
///
/// `None` when `Config::default()` does not serialise or a listed key is not in
/// it, which the contract tests refuse.
fn default_config() -> Option<serde_json::Value> {
    let defaults = serde_json::to_value(crate::config::Config::default()).ok()?;
    let mut config = serde_json::Value::Object(serde_json::Map::new());
    for pointer in DEFAULT_CONFIG_KEYS {
        set_at(&mut config, pointer, defaults.pointer(pointer)?.clone());
    }
    set_at(
        &mut config,
        "/kafka/brokers",
        serde_json::json!(["kafka:9092"]),
    );
    set_at(
        &mut config,
        "/webhook/bind_address",
        serde_json::json!("0.0.0.0:8090"),
    );
    set_at(
        &mut config,
        "/metrics/address",
        serde_json::json!(scalo::CommonArgs::DEFAULT_METRICS_ADDR),
    );
    Some(config)
}

/// Set `value` at the JSON pointer `pointer` in `root`, creating the objects on the way.
fn set_at(root: &mut serde_json::Value, pointer: &str, value: serde_json::Value) {
    let mut node = root;
    let mut keys = pointer.trim_start_matches('/').split('/').peekable();
    while let Some(key) = keys.next() {
        let Some(object) = node.as_object_mut() else {
            return;
        };
        if keys.peek().is_none() {
            object.insert(key.to_owned(), value);
            return;
        }
        node = object
            .entry(key.to_owned())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
    }
}

/// The Secrets the chart mounts as env vars.
///
/// `Config::apply_flat_env` reads these names: flat env joins the prefix and
/// the key with ONE underscore, and the user key is `USER`, not `USERNAME`.
/// A `--config` load takes the cascade's double-underscore form too, but these
/// flat names are the contract. No group carries bearer tokens: each listener reads
/// its own from `auth.bearer.secret_source`.
fn secrets() -> Vec<SecretGroupContract> {
    let env = |env_var: &str, key_name: &str, secret_key: &str| SecretEnvContract {
        env_var: env_var.into(),
        key_name: key_name.into(),
        secret_key: secret_key.into(),
    };
    vec![SecretGroupContract::new(
        "kafka",
        vec![
            env("DFE_RECEIVER_KAFKA_SASL_USER", "username", "kafka-username"),
            env(
                "DFE_RECEIVER_KAFKA_SASL_PASSWORD",
                "password",
                "kafka-password",
            ),
            env(
                "DFE_RECEIVER_KAFKA_SASL_MECHANISM",
                "mechanism",
                "kafka-sasl-mechanism",
            ),
        ],
    )]
}

/// Capability catalog for dfe-receiver: the ingest protocols it accepts and the
/// output destinations it writes to. Grounded in `config::Config` -- the typed
/// per-protocol knobs live in the derived schema; this lists the protocols +
/// their maturity for the control plane's endpoint picker.
fn capabilities() -> Vec<scalo::deployment::Capability> {
    use scalo::deployment::Capability;
    let ingest = |name: &str, desc: &str| {
        Capability::new("ingest", name)
            .description(desc.to_string())
            .maturity("stable")
    };
    vec![
        Capability::source("receiver")
            .description("Multi-protocol ingest receiver: accepts data over many wire protocols and routes to Kafka / the loader.")
            .maturity("stable")
            .children(vec![
                ingest("http", "HTTP/JSON + NDJSON ingest (the ServerConfig endpoint)."),
                ingest("grpc", "gRPC ingest (Vector's protocol and scalo's own)."),
                ingest("otlp", "OpenTelemetry OTLP logs/metrics/traces (feature-gated)."),
                ingest("lumberjack", "Elastic Beats / Lumberjack v2 frames."),
                ingest("splunk_hec", "Splunk HTTP Event Collector."),
                ingest("syslog", "Syslog RFC3164/RFC5424 over TCP/UDP/TLS."),
                ingest("prometheus_rw", "Prometheus Remote Write."),
                ingest("fluent", "Fluent Forward protocol."),
                ingest("gelf", "Graylog Extended Log Format."),
                ingest("one_way_udp", "scalo one-way UDP, for links with no path back."),
                ingest("kafka_in", "Topics on a Kafka cluster, each record one JSON object."),
                ingest("flow", "NetFlow v5/v9 + IPFIX + sFlow v5."),
                ingest("webhook", "Generic authenticated webhook intake: POST /webhook/{caller}, per-caller HMAC or static-header auth, per-caller topic."),
                ingest("wec", "Windows event collection: Windows hosts push their event logs under Group Policy, signed in with Kerberos or a machine certificate."),
            ]),
        Capability::sink("destinations")
            .description("The named destination set: a match rule sends accepted events to one destination or fans them out to several.")
            .maturity("stable")
            .children(vec![
                Capability::service("kafka").description("The bus, under the topic the event's source resolves to."),
                Capability::service("loader").description("dfe-loader, over gRPC or the bus per the loader block."),
                Capability::service("grpc").description("Any declared scalo Push listener -- a transform, the archiver -- by name."),
                Capability::service("file_sink").description("Debug file sink (writes processed messages to a file)."),
            ]),
    ]
}

// The contract describes the published build, which has `otlp`.
#[cfg(all(test, feature = "otlp"))]
mod tests {
    use super::*;
    use crate::config::Config;
    use scalo::config::flat_env::ApplyFlatEnv;
    use scalo::deployment::test_support::memory_quantity_bytes;
    use scalo::dlq::DlqMode;

    #[test]
    fn test_contract_fields() {
        let c = contract();
        assert_eq!(c.app_name, "dfe-receiver");
        assert_eq!(c.binary(), "dfe-receiver");
        assert_eq!(c.metrics_port, 9090);
        assert_eq!(c.env_prefix, "DFE_RECEIVER");
        assert_eq!(c.metric_prefix, "receiver");
        assert_eq!(c.config_mount_path, "/etc/dfe-receiver/config.yaml");
        assert_eq!(c.config_filename(), "config.yaml");
        assert_eq!(c.config_dir(), "/etc/dfe-receiver");
    }

    /// The advertised default is the app's own default plus the in-cluster
    /// broker, the webhook's own listener and the metrics address scalo's
    /// runtime reads from the cascade, and it loads and validates as a config
    /// file. A key the contract hand-wrote would differ from `Config::default()` here.
    #[test]
    fn the_default_config_is_the_apps_default_and_loads() {
        let advertised = contract().default_config.expect("default_config");
        let defaults = serde_json::to_value(crate::config::Config::default()).expect("config");

        let mut differing = Vec::new();
        let mut stack = vec![(String::new(), &advertised)];
        while let Some((path, node)) = stack.pop() {
            match node {
                serde_json::Value::Object(map) => {
                    stack.extend(map.iter().map(|(k, v)| (format!("{path}/{k}"), v)));
                }
                leaf if defaults.pointer(&path) != Some(leaf) => differing.push(path),
                _ => {}
            }
        }
        differing.sort();
        assert_eq!(
            differing,
            [
                "/kafka/brokers",
                "/metrics/address",
                "/webhook/bind_address"
            ]
        );

        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, serde_json::to_string(&advertised).expect("json")).expect("write");
        let config = crate::config::Config::load_from_file(file.to_str().expect("utf-8"))
            .expect("the default config loads");
        config.validate().expect("the default config validates");
        assert_eq!(config.kafka.brokers, ["kafka:9092"]);
    }

    #[test]
    fn test_contract_carries_reflectable_config() {
        let c = contract();
        assert_eq!(c.schema_version, scalo::deployment::CONTRACT_SCHEMA_VERSION);
        assert!(c.config_schema.is_some());
        let recv = c
            .capabilities
            .iter()
            .find(|cap| cap.name == "receiver")
            .expect("receiver ingest capability");
        let protos: Vec<&str> = recv.children.iter().map(|s| s.name.as_str()).collect();
        assert!(protos.contains(&"syslog") && protos.contains(&"grpc") && protos.contains(&"flow"));
    }

    /// Committed reflectable artefacts under docs/ must not drift. Regenerate
    /// with `dfe-receiver config-schema --dir docs`.
    #[test]
    fn test_config_artifacts_do_not_drift() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs");
        scalo::deployment::assert_no_config_artifact_drift(&contract(), dir);
    }

    /// A consumer of the schema masks a field only when it carries the secret marker.
    #[test]
    fn credential_fields_carry_the_secret_marker() {
        let schema = scalo::deployment::config_schema_json::<crate::config::Config>();
        for (def, field) in [
            ("BearerConfig", "tokens"),
            ("AcceptedHeader", "values"),
            ("AuthConfig", "header_values"),
        ] {
            let items = &schema["$defs"][def]["properties"][field]["items"];
            assert_eq!(
                items["x-scalo-secret"],
                serde_json::Value::Bool(true),
                "{def}.{field}"
            );
        }
        assert_eq!(
            schema["$defs"]["SaslConfig"]["properties"]["password"]["x-scalo-secret"],
            serde_json::Value::Bool(true),
            "SaslConfig.password"
        );
    }

    #[test]
    fn test_contract_base_image() {
        // The cascade helper resolves the org-wide `deployment.base_image`
        // override (config or env) when set, else falls back to scalo's
        // DEFAULT_BASE_IMAGE (debian:trixie-slim). In CI / local-dev with no
        // overrides the default applies. Assert it is non-empty and carries an
        // explicit tag -- never pin a distro here.
        let c = contract();
        assert_ne!(c.base_image, "");
        assert!(
            c.base_image.contains(':'),
            "base_image must include an explicit tag: {}",
            c.base_image
        );
    }

    /// A deployment names these ports to wire its own listeners, so a rename
    /// breaks every deployment that refers to the old name.
    #[test]
    fn test_contract_ports() {
        let c = contract();
        let port_names: Vec<&str> = c.extra_ports.iter().map(|p| p.name.as_str()).collect();
        assert_eq!(
            port_names,
            [
                "http",
                "grpc",
                "otlp-grpc",
                "otlp-http",
                "beats",
                "hec",
                "prometheus-rw",
                "webhook",
                "wec",
                "wec-certificate",
                "syslog",
                "syslog-udp",
                "syslog-tls",
                "fluent",
                "gelf",
                "one-way-udp",
                "netflow",
                "netflow-ipfix",
                "sflow",
            ]
        );

        let udp: Vec<&str> = c
            .extra_ports
            .iter()
            .filter(|p| p.protocol == "UDP")
            .map(|p| p.name.as_str())
            .collect();
        assert_eq!(
            udp,
            [
                "syslog-udp",
                "one-way-udp",
                "netflow",
                "netflow-ipfix",
                "sflow"
            ]
        );
    }

    /// The public ports are the ingest surface a load balancer may expose, so
    /// the in-cluster gRPC hop stays off it.
    #[test]
    fn every_ingest_port_is_public_and_grpc_is_not() {
        let c = contract();
        let internal: Vec<&str> = c
            .extra_ports
            .iter()
            .filter(|p| !p.public)
            .map(|p| p.name.as_str())
            .collect();
        assert_eq!(internal, ["grpc"]);

        let grpc = c
            .extra_ports
            .iter()
            .find(|p| p.name == "grpc")
            .expect("the gRPC listener is a declared port");
        // The gRPC listener is cleartext, so a proxy in front of it must speak h2c.
        assert_eq!(grpc.app_protocol, "kubernetes.io/h2c");
        for port in c.extra_ports.iter().filter(|p| p.name != "grpc") {
            assert_eq!(port.app_protocol, "", "{} names an app protocol", port.name);
        }
    }

    /// The root filesystem is read-only, so the default spool directory must
    /// sit under a writable path mounted exactly while spillover is on.
    #[test]
    fn the_spool_has_somewhere_to_write_while_spillover_is_on() {
        let c = contract();
        assert!(c.security.read_only_root_filesystem);

        let spool = &Config::default().buffer.spillover.path;
        let spillover_on = PortCondition::Equals {
            path: "config.buffer.spillover.enabled".into(),
            value: "true".into(),
        };
        let covering: Vec<&WritablePath> = c
            .writable_paths
            .iter()
            .filter(|writable| spool.starts_with(&writable.path))
            .collect();
        assert_eq!(covering.len(), 1, "{:?}", c.writable_paths);
        assert_eq!(covering[0].when.as_ref(), Some(&spillover_on));
        assert!(!covering[0].persistent);
        assert_eq!(covering[0].size_limit, "10Gi");

        // The gate reads the same switch the binary reads.
        let mut on = c.default_config.clone().expect("default_config present");
        on["buffer"] = serde_json::json!({ "spillover": { "enabled": true } });
        assert_eq!(spillover_on.holds_in(&on), Some(true));
        let read: Config = serde_json::from_value(on).expect("deserialises into Config");
        assert!(read.buffer.spillover.enabled);
    }

    /// The root filesystem is read-only, so every DLQ mode that writes the file
    /// backend needs a writable path over the DLQ directory, mounted while that
    /// mode is set.
    #[test]
    fn every_file_dlq_mode_has_somewhere_to_write() {
        let c = contract();
        assert!(c.security.read_only_root_filesystem);
        let published = c.default_config.clone().expect("default_config present");

        // The modes scalo builds a file backend for. An unknown mode runs as cascade.
        let file_modes = [DlqMode::Cascade, DlqMode::FanOut, DlqMode::FileOnly];
        // `None` is the published default, which sets no mode at all.
        let modes = [
            None,
            Some("cascade"),
            Some("fan_out"),
            Some("file_only"),
            Some("kafka_only"),
            Some(""),
            Some("not-a-mode"),
        ];
        let mut writing = Vec::new();
        for mode in modes {
            let mut values = published.clone();
            if let Some(mode) = mode {
                values["routing"]["dlq"] = serde_json::json!({ "mode": mode });
            }
            let read: Config =
                serde_json::from_value(values.clone()).expect("deserialises into Config");
            let dlq = read.routing.dlq.to_scalo_config(&read.wec);
            if !(dlq.enabled && dlq.file.enabled && file_modes.contains(&dlq.mode)) {
                continue;
            }
            writing.push(mode);

            let mounted: Vec<&WritablePath> = c
                .writable_paths
                .iter()
                .filter(|writable| dlq.file.path.starts_with(&writable.path))
                .filter(|writable| {
                    writable
                        .when
                        .as_ref()
                        .is_none_or(|gate| gate.holds_in(&values) == Some(true))
                })
                .collect();
            assert_eq!(
                mounted.len(),
                1,
                "dlq.mode {mode:?}: {:?}",
                c.writable_paths
            );
            assert!(!mounted[0].persistent);

            // Kubernetes evicts a pod that writes past its volume's limit.
            let limit = memory_quantity_bytes(&mounted[0].size_limit).expect("a size limit");
            let write = dlq.file.write;
            // The open file is empty while a rotated one is copied to compress it.
            let files = u64::from(write.max_files.expect("a file count limit")) + 1;
            let most = files * write.max_bytes.expect("a file size limit");
            assert!(most < limit, "{most} bytes of dead letters");
        }
        assert_eq!(
            writing,
            [
                None,
                Some("cascade"),
                Some("fan_out"),
                Some("file_only"),
                Some(""),
                Some("not-a-mode")
            ]
        );
    }

    /// Every hot path names a config section the binary reads, or an edit to it reaches nothing.
    #[test]
    fn hot_paths_are_what_the_reloader_takes() {
        let c = contract();
        assert_eq!(c.hot_paths, ["rules", "ingest_bindings"]);
        let read = serde_json::to_value(Config::default()).expect("config serialises");
        for path in &c.hot_paths {
            let pointer = format!("/{}", path.replace('.', "/"));
            assert!(
                read.pointer(&pointer).is_some(),
                "{path} is not a config key"
            );
        }
    }

    /// The startup probe, the grace period and the pod's resources.
    #[test]
    fn test_contract_pod_settings() {
        let c = contract();
        assert_eq!(c.health.startup_budget_seconds, 60);
        assert_eq!(c.termination_grace_seconds, 45);
        assert_eq!(c.resources.requests.cpu, "200m");
        assert_eq!(c.resources.requests.memory, "256Mi");
        assert_eq!(c.resources.limits.cpu, "1");
        assert_eq!(c.resources.limits.memory, "512Mi");
        assert!(!c.singleton);
    }

    /// `generate-artefacts` writes nothing for a contract that fails these
    /// checks.
    #[test]
    fn test_contract_passes_the_generate_artefacts_checks() {
        let c = contract();
        c.validate()
            .expect("every generator must accept the contract");
        scalo::deployment::assert_listeners_declared(&c);
        let unresolved = c.unresolved_values_paths();
        assert!(
            unresolved.is_empty(),
            "the chart reads values default_config never sets: {unresolved:?}"
        );
    }

    /// Each port follows the switch of the section it serves: off in the
    /// published default, on once the binary itself reads that switch as on.
    #[test]
    fn test_every_gated_port_follows_its_own_section_switch() {
        let c = contract();
        let published = c.default_config.clone().expect("default_config present");
        for port in &c.extra_ports {
            let section = port
                .bound_from
                .as_deref()
                .and_then(|path| path.split('.').next())
                // Its addresses are a list, which no one path names.
                .or_else(|| port.name.starts_with("wec").then_some("wec"))
                .expect("every port names the listener it serves");
            let Some(gate) = port.when.as_ref() else {
                assert_eq!(
                    section, "server",
                    "{} is published unconditionally",
                    port.name
                );
                continue;
            };
            assert_eq!(
                gate.path(),
                format!("config.{section}.enabled"),
                "{} is gated on another section's switch",
                port.name
            );
            assert_eq!(
                gate.holds_in(&published),
                Some(false),
                "{} is published by the default install",
                port.name
            );

            let mut on = published.clone();
            on[section]["enabled"] = serde_json::json!(true);
            assert_eq!(
                gate.holds_in(&on),
                Some(true),
                "{} stays unpublished with its switch on",
                port.name
            );
            let read: Config =
                serde_json::from_value(on).expect("published default deserialises into Config");
            let read = serde_json::to_value(&read).expect("config serialises");
            assert_eq!(
                read[section]["enabled"],
                serde_json::json!(true),
                "the binary does not read {section}.enabled, so {} gates on nothing",
                port.name
            );
        }
    }

    /// KEDA stays on with CPU as its only trigger: the receiver consumes no
    /// topic, so a consumer-lag trigger has nothing to read.
    #[test]
    fn test_keda_has_no_kafka_lag_trigger() {
        let c = contract();
        let keda = c.keda.as_ref().expect("keda contract");
        assert!(keda.enabled);
        assert!(keda.cpu_enabled);
        assert_eq!(keda.cpu_threshold, 80);
        assert!(!keda.kafka_trigger.enabled, "a raw-lag trigger is declared");
        assert!(keda.min_replicas >= 1, "CPU alone cannot scale from zero");
    }

    /// The pod cannot produce without its broker credentials, so the Kafka
    /// group is required, and it is the only one.
    #[test]
    fn test_contract_secrets() {
        let c = contract();
        let groups: Vec<(&str, bool)> = c
            .secrets
            .iter()
            .map(|g| (g.group_name.as_str(), g.optional))
            .collect();
        assert_eq!(groups, [("kafka", false)]);

        let kafka: Vec<(&str, &str, &str)> = c.secrets[0]
            .env_vars
            .iter()
            .map(|e| {
                (
                    e.env_var.as_str(),
                    e.key_name.as_str(),
                    e.secret_key.as_str(),
                )
            })
            .collect();
        assert_eq!(
            kafka,
            [
                ("DFE_RECEIVER_KAFKA_SASL_USER", "username", "kafka-username"),
                (
                    "DFE_RECEIVER_KAFKA_SASL_PASSWORD",
                    "password",
                    "kafka-password"
                ),
                (
                    "DFE_RECEIVER_KAFKA_SASL_MECHANISM",
                    "mechanism",
                    "kafka-sasl-mechanism"
                ),
            ]
        );
    }

    /// The config field each Secret env var the contract declares must fill.
    ///
    /// The flat names do not spell their fields (`..._SASL_USER` fills
    /// `kafka.sasl.username`), so the field is named here rather than derived.
    const SECRET_FIELDS: &[(&str, &str)] = &[
        ("DFE_RECEIVER_KAFKA_SASL_USER", "/kafka/sasl/username"),
        ("DFE_RECEIVER_KAFKA_SASL_PASSWORD", "/kafka/sasl/password"),
        ("DFE_RECEIVER_KAFKA_SASL_MECHANISM", "/kafka/sasl/mechanism"),
    ];

    /// Every Secret env var the contract declares lands on the one config
    /// field it fills.
    ///
    /// The chart mounts a Secret under every declared name, so a name the
    /// config never reads leaves the credential silently unused, and a name
    /// read into another field connects with the wrong value.
    #[test]
    fn every_declared_secret_env_var_reaches_the_config() {
        let contract = contract();
        let declared: std::collections::BTreeSet<&str> = contract
            .secrets
            .iter()
            .flat_map(|group| group.env_vars.iter().map(|env| env.env_var.as_str()))
            .collect();
        let named: std::collections::BTreeSet<&str> =
            SECRET_FIELDS.iter().map(|(env_var, _)| *env_var).collect();
        assert_eq!(
            declared, named,
            "every env var the contract declares needs its field in SECRET_FIELDS"
        );

        for group in &contract.secrets {
            for env in &group.env_vars {
                let field = SECRET_FIELDS
                    .iter()
                    .find(|(env_var, _)| *env_var == env.env_var)
                    .map(|(_, field)| *field)
                    .expect("checked against SECRET_FIELDS above");
                let sentinel = format!("sentinel-{}", env.key_name);
                let mut config = Config::default();
                temp_env::with_var(&env.env_var, Some(sentinel.as_str()), || {
                    config.apply_flat_env(&contract.env_prefix);
                });

                // A credential field redacts on every other serialise path.
                let applied = scalo::expose_during(|| serde_json::to_value(&config))
                    .expect("config serialises");
                let reached = applied.pointer(field).and_then(serde_json::Value::as_str)
                    == Some(sentinel.as_str());
                // The message carries the env var and group names only, never a value.
                assert!(
                    reached,
                    "{} ({}) was set and the config field it fills did not read it",
                    env.env_var, group.group_name
                );
            }
        }
    }

    #[test]
    fn test_contract_serialises() {
        let c = contract();
        let json = c.to_json().expect("contract serialises to JSON");
        assert!(json.contains("dfe-receiver"));
        let yaml = c.to_yaml().expect("contract serialises to YAML");
        assert!(yaml.contains("dfe-receiver"));
    }

    /// The Dockerfile `dfe-receiver emit-dockerfile` prints: scalo renders it
    /// from the contract with no contract-identity labels.
    fn emit_dockerfile() -> String {
        scalo::deployment::generate_dockerfile(&contract(), None).expect("the contract is valid")
    }

    #[test]
    fn emit_dockerfile_produces_valid_output() {
        let dockerfile = emit_dockerfile();
        // Base image is cascade-resolved (debian:trixie-slim by default), so
        // assert the FROM line matches the contract's resolved base_image
        // rather than pinning a distro.
        assert!(
            dockerfile.contains(&format!("FROM {}", contract().base_image)),
            "missing/incorrect base image FROM line in Dockerfile",
        );
        // BUSL-1.1 from the contract's oci_labels.licenses drives the header.
        assert!(
            dockerfile.contains("# License:   BUSL-1.1"),
            "Dockerfile missing BUSL-1.1 license header",
        );
        assert!(
            dockerfile.contains("COPY dfe-receiver /usr/local/bin/dfe-receiver"),
            "missing binary COPY in Dockerfile",
        );
    }

    #[test]
    fn checked_in_dockerfile_matches_emit_dockerfile() {
        // A Dockerfile that drifts from the contract publishes a stale image,
        // such as a base-image or licence change that never got regenerated.
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Dockerfile");
        let on_disk = std::fs::read_to_string(&path).expect("read Dockerfile");
        let emitted = emit_dockerfile();
        assert_eq!(
            on_disk.trim(),
            emitted.trim(),
            "Dockerfile on disk does not match emit-dockerfile output -- \
             regenerate with: `dfe-receiver emit-dockerfile > Dockerfile`",
        );
    }
}
