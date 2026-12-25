// Project:   dfe-receiver
// File:      tests/allocator.rs
// Purpose:   The binary runs jemalloc with the options the build sets
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used)]
#![cfg(all(target_os = "linux", feature = "jemalloc"))]

use std::process::Command;

/// The same check runs on each architecture's release build, from
/// `scripts/pgo-workload.sh`.
#[test]
fn the_binary_runs_jemalloc_with_the_options_the_build_sets() {
    let out = Command::new("scripts/check-allocator.sh")
        .arg(env!("CARGO_BIN_EXE_dfe-receiver"))
        .env_remove("_RJEM_MALLOC_CONF")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
}
