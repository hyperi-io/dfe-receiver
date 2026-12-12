// Project:   dfe-receiver
// File:      fuzz/fuzz_targets/http_batch.rs
// Purpose:   Fuzz target for the http_batch parsers
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::http_batch(data));
