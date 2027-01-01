// Project:   dfe-receiver
// File:      build.rs
// Purpose:   Build script for proto compilation (Vector + Prometheus)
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
    println!("cargo:rerun-if-changed=proto/prometheus/");

    Ok(())
}
