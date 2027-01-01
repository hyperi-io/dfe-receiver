// Project:   dfe-receiver
// File:      tests/integration.rs
// Purpose:   Single-binary integration test -- all protocol + security tests as submodules
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Integration tests consolidated into a single binary for compile-time efficiency.
//!
//! Each `tests/*.rs` file compiles as a separate binary (separate link cycle).
//! One entry point with submodules = 1 link cycle = ~3x faster test compilation.

// A test that spawns a whole receiver nests past the default of 128.
#![recursion_limit = "256"]

#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[path = "integration/allocator.rs"]
mod allocator;
#[path = "integration/auth_reload.rs"]
mod auth_reload;
#[path = "integration/config_dotenv.rs"]
mod config_dotenv;
// A leak check has to fail the test when the container is still there, and the
// poll loop it sits after cannot express that as an assert.
#[allow(clippy::panic)]
#[path = "integration/container_hygiene.rs"]
mod container_hygiene;
#[cfg(feature = "otlp")]
#[path = "integration/doc_examples.rs"]
mod doc_examples;
#[path = "integration/flow_corpus.rs"]
mod flow_corpus;
#[path = "integration/flow_netflow_e2e.rs"]
mod flow_netflow_e2e;
#[path = "integration/flow_sflow_e2e.rs"]
mod flow_sflow_e2e;
#[path = "integration/fluent.rs"]
mod fluent;
// Its OpenTelemetry output case ships to the OTLP listener.
#[cfg(feature = "otlp")]
#[path = "integration/fluent_bit.rs"]
mod fluent_bit;
#[path = "integration/fluentd.rs"]
mod fluentd;
#[path = "integration/fuzz_seeds.rs"]
mod fuzz_seeds;
#[path = "integration/gelf.rs"]
mod gelf;
#[path = "integration/grpc_outage.rs"]
mod grpc_outage;
#[path = "integration/grpc_sink.rs"]
mod grpc_sink;
#[path = "integration/http_ingest.rs"]
mod http_ingest;
#[path = "integration/http_security.rs"]
mod http_security;
#[path = "integration/json_depth.rs"]
mod json_depth;
#[path = "integration/json_only.rs"]
mod json_only;
#[path = "integration/kafka_in.rs"]
mod kafka_in;
#[path = "integration/kafka_sink.rs"]
mod kafka_sink;
#[path = "integration/kafka_tls.rs"]
mod kafka_tls;
#[path = "integration/listener_admission.rs"]
mod listener_admission;
#[path = "integration/listener_failures.rs"]
mod listener_failures;
#[path = "integration/logstash.rs"]
mod logstash;
#[path = "integration/lumberjack.rs"]
mod lumberjack;
#[path = "integration/named_destinations.rs"]
mod named_destinations;
#[path = "integration/one_line.rs"]
mod one_line;
#[cfg(target_os = "linux")]
#[path = "integration/one_way_udp.rs"]
mod one_way_udp;
#[path = "integration/original_event.rs"]
mod original_event;
#[cfg(feature = "otlp")]
#[path = "integration/otel_collector.rs"]
mod otel_collector;
#[path = "integration/otlp.rs"]
mod otlp;
#[cfg(feature = "otlp")]
#[path = "integration/otlp_metric_tables.rs"]
mod otlp_metric_tables;
#[path = "integration/prometheus_rw.rs"]
mod prometheus_rw;
#[path = "integration/protocol_kafka_roundtrip.rs"]
mod protocol_kafka_roundtrip;
#[path = "integration/raw_capture.rs"]
mod raw_capture;
#[path = "integration/record_counts.rs"]
mod record_counts;
#[path = "integration/refused_records.rs"]
mod refused_records;
#[path = "integration/relay.rs"]
mod relay;
#[cfg(all(target_os = "linux", feature = "transport-signed-files"))]
#[path = "integration/relay_files.rs"]
mod relay_files;
#[cfg(feature = "otlp")]
#[path = "integration/relay_middle.rs"]
mod relay_middle;
#[cfg(feature = "otlp")]
#[path = "integration/relay_outbound.rs"]
mod relay_outbound;
#[cfg(feature = "otlp")]
#[path = "integration/relay_site.rs"]
mod relay_site;
#[path = "integration/reload_destinations.rs"]
mod reload_destinations;
// A loader that never answers has to fail the test, and the poll loop cannot express that as an assert.
#[allow(clippy::panic)]
#[path = "integration/rules_reload.rs"]
mod rules_reload;
#[path = "integration/source_routing.rs"]
mod source_routing;
#[path = "integration/splunk_hec.rs"]
mod splunk_hec;
#[path = "integration/syslog.rs"]
mod syslog;
#[path = "integration/tls_openssl.rs"]
mod tls_openssl;
#[path = "integration/tls_reload.rs"]
mod tls_reload;
#[path = "integration/untrusted_input.rs"]
mod untrusted_input;
#[path = "integration/vault_auth.rs"]
mod vault_auth;
#[path = "integration/vector.rs"]
mod vector;
#[path = "integration/webhook.rs"]
mod webhook;
