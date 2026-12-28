// Project:   dfe-receiver
// File:      tests/integration/fuzz_seeds.rs
// Purpose:   Run every fuzz target body over its committed seeds on stable
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The libFuzzer targets need nightly. This runs the same bodies over every
//! file in `fuzz/corpus/<target>/`, so CI catches a seed or a crash
//! regression that panics again.

#![allow(clippy::expect_used)]

#[path = "../../fuzz/fuzz_targets/bodies.rs"]
mod bodies;

use std::path::Path;

type Body = fn(&[u8]);

const TARGETS: &[(&str, Body)] = &[
    ("http_batch", bodies::http_batch),
    ("content_encoding", bodies::content_encoding),
    #[cfg(feature = "otlp")]
    ("otlp", bodies::otlp),
    ("prometheus_rw", bodies::prometheus_rw),
    ("splunk_hec", bodies::splunk_hec),
    ("syslog", bodies::syslog),
    ("gelf", bodies::gelf),
    ("fluent", bodies::fluent),
    ("lumberjack", bodies::lumberjack),
    ("flow", bodies::flow),
    ("client_ip", bodies::client_ip),
    ("routing", bodies::routing),
    ("wec_envelope", bodies::wec_envelope),
    ("wec_kerberos", bodies::wec_kerberos),
];

#[test]
fn every_target_survives_its_seeds() {
    let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/corpus");
    for (name, body) in TARGETS {
        let dir = corpus.join(name);
        let mut seeds = 0;
        for entry in std::fs::read_dir(&dir).expect("seed directory") {
            let path = entry.expect("seed entry").path();
            let data = std::fs::read(&path).expect("seed file");
            body(&data);
            seeds += 1;
        }
        assert!(seeds > 0, "{name} has no seeds in {}", dir.display());
    }
}
