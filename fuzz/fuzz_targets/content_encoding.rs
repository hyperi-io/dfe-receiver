// Project:   dfe-receiver
// File:      fuzz/fuzz_targets/content_encoding.rs
// Purpose:   Fuzz target for the content_encoding parsers
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::content_encoding(data));
