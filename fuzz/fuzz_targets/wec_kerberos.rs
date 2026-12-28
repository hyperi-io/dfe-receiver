// Project:   dfe-receiver
// File:      fuzz/fuzz_targets/wec_kerberos.rs
// Purpose:   Fuzz target for the wec_kerberos parsers
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::wec_kerberos(data));
