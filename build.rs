// Project:   dfe-receiver
// File:      build.rs
// Purpose:   Build script for proto compilation (Vector + OTLP + Prometheus)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile Vector proto definitions (event.proto + vector.proto)
    // The codec refuses a push over its record budget before prost decodes it.
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(false)
        .codec_path("crate::server::budget::BudgetCodec")
        .compile_protos(&["proto/vector.proto", "proto/event.proto"], &["proto"])?;

    // Compile OTLP proto definitions (logs, metrics, traces services)
    // Vendored from https://github.com/open-telemetry/opentelemetry-proto v1.5.0
    if std::env::var("CARGO_FEATURE_OTLP").is_ok() {
        tonic_prost_build::configure()
            .build_server(true)
            .build_client(true)
            .codec_path("crate::server::budget::BudgetCodec")
            // scalo's `log_rows` reads opentelemetry-proto's own messages.
            .extern_path(
                ".opentelemetry.proto.common.v1",
                "::opentelemetry_proto::tonic::common::v1",
            )
            .extern_path(
                ".opentelemetry.proto.resource.v1",
                "::opentelemetry_proto::tonic::resource::v1",
            )
            .extern_path(
                ".opentelemetry.proto.logs.v1",
                "::opentelemetry_proto::tonic::logs::v1",
            )
            .extern_path(
                ".opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest",
                "::opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest",
            )
            .compile_protos(
                &[
                    "proto/opentelemetry/proto/collector/logs/v1/logs_service.proto",
                    "proto/opentelemetry/proto/collector/metrics/v1/metrics_service.proto",
                    "proto/opentelemetry/proto/collector/trace/v1/trace_service.proto",
                ],
                &["proto"],
            )?;
    }

    // Compile Prometheus Remote Write proto (v1)
    // Vendored from https://github.com/prometheus/prometheus prompb/
    tonic_prost_build::configure()
        .build_server(false)
        .build_client(false)
        .compile_protos(&["proto/prometheus/remote.proto"], &["proto"])?;

    // Tell cargo to rerun if protos change
    println!("cargo:rerun-if-changed=proto/vector.proto");
    println!("cargo:rerun-if-changed=proto/event.proto");
    println!("cargo:rerun-if-changed=proto/google/");
    println!("cargo:rerun-if-changed=proto/opentelemetry/");
    println!("cargo:rerun-if-changed=proto/prometheus/");

    Ok(())
}
