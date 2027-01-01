// Project:   dfe-receiver
// File:      tests/integration/doc_examples.rs
// Purpose:   The config examples on the pages load as written
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each config example of `docs/relay.md`, `docs/nxlog.md` and
//! `docs/kafka-in.md` through the binary's `config-check`, in production.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use dfe_receiver::config::Config;

const RELAY: &str = include_str!("../../docs/relay.md");
const NXLOG: &str = include_str!("../../docs/nxlog.md");
const KAFKA_IN: &str = include_str!("../../docs/kafka-in.md");

/// The YAML blocks of `page`, in order.
fn yaml_blocks(page: &str) -> Vec<&str> {
    let fenced = page.split("\n```yaml\n").skip(1);
    fenced
        .map(|rest| rest.split_once("\n```").expect("a closing fence").0)
        .collect()
}

/// `base` with each top-level section of `part` in place of its own.
fn with(base: &str, part: &str) -> String {
    fn name(line: &str) -> Option<&str> {
        let is_key = !line.starts_with([' ', '#']);
        is_key.then(|| line.split_once(':')).flatten().map(|k| k.0)
    }
    let replaced: Vec<&str> = part.lines().filter_map(name).collect();
    let mut kept = String::new();
    let mut is_replaced = false;
    for line in base.lines() {
        if let Some(name) = name(line) {
            is_replaced = replaced.contains(&name);
        }
        if !is_replaced {
            kept.push_str(line);
            kept.push('\n');
        }
    }
    kept + part + "\n"
}

/// Load `yaml` as the binary does in production, and return it.
fn loaded(name: &str, yaml: &str) -> Config {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.yaml");
    std::fs::write(&path, yaml).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_dfe-receiver"))
        .arg("--config")
        .arg(&path)
        .arg("config-check")
        .current_dir(dir.path())
        .env("APP_ENV", "production")
        .output()
        .expect("the binary runs");
    assert!(
        out.status.success(),
        "{name} doesn't load:\n{}{}\n{yaml}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Config::load_from_file(path.to_str().unwrap()).expect("it loads")
}

#[test]
fn the_relay_page_examples_load() {
    let [central, site, ndjson, middle, files] =
        <[&str; 5]>::try_from(yaml_blocks(RELAY)).expect("five YAML examples in docs/relay.md");

    let centre = loaded("central", central);
    loaded("central with a middle", &with(central, middle));

    let sends = loaded("a site", site);
    let writes = &centre.ingest_bindings.credentials["site-a"];
    let writes = &writes.relay.as_ref().expect("a relay credential").writes;
    let routing = &sends.routing;
    assert!(
        writes.iter().any(|allowed| {
            allowed.org == routing.default_org_id
                && allowed.sources.contains(&routing.default_source)
        }),
        "central doesn't take what the site stamps: {} / {}",
        routing.default_org_id,
        routing.default_source
    );
    assert!(centre.otlp.enabled, "central opens no OTLP port");
    let posts = loaded("a site sending NDJSON", &with(site, ndjson));
    let otlp = sends.relay.and_then(|relay| relay.otlp);
    let http = posts.relay.and_then(|relay| relay.http);
    for (endpoint, address) in [
        (
            otlp.expect("relay.otlp").endpoint,
            &centre.otlp.grpc_bind_address,
        ),
        (
            http.expect("relay.http").endpoint,
            &centre.server.bind_address,
        ),
    ] {
        let port = &address[address.rfind(':').expect("a port")..];
        assert!(endpoint.ends_with(port), "{endpoint} isn't port {port}");
    }

    #[cfg(feature = "transport-signed-files")]
    loaded("a site writing files", &with(site, files));
    #[cfg(not(feature = "transport-signed-files"))]
    let _ = files;
}

#[test]
fn the_kafka_in_example_loads() {
    const PASSWORD: &str = "DFE_RECEIVER_KAFKA_IN__KAFKA__SASL_PASSWORD";
    assert!(KAFKA_IN.contains(PASSWORD));
    let [example] =
        <[&str; 1]>::try_from(yaml_blocks(KAFKA_IN)).expect("one YAML example in docs/kafka-in.md");
    let config = temp_env::with_var(PASSWORD, Some("secret"), || loaded("kafka_in", example));
    assert!(config.kafka_in.enabled);
    assert!(config.kafka_in.kafka.sasl_password.is_some());
}

#[test]
fn the_nxlog_routing_example_loads() {
    let [rule] =
        <[&str; 1]>::try_from(yaml_blocks(NXLOG)).expect("one YAML example in docs/nxlog.md");
    let kafka = "kafka:\n  brokers: [\"kafka:9093\"]\n  tls:\n    enabled: true";
    let config = loaded("nxlog", &format!("{kafka}\n{rule}\n"));
    assert_eq!(config.rules.rules.len(), 1);
}
