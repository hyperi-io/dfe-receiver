// Project:   dfe-receiver
// File:      fuzz/fuzz_targets/prometheus_rw.rs
// Purpose:   Fuzz target for the prometheus_rw parsers
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::prometheus_rw(data));
