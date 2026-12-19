// Project:   dfe-receiver
// File:      benches/instr/w3.rs
// Purpose:   W3, relayed NDJSON records whose header fields clash with the receiver's own
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One POST body of B records dfe-fetcher relayed, each holding a `_timestamp_received`, a
//! `_source` or an `_org_id` of its own, which the receiver replaces and parks. It runs W1's
//! stages on other records. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each record, which no receiver change touches. A copied record.
//! - `split_batch_b100`: the NDJSON split of the body, one payload a record. A split payload.
//! - `route_batch_b100`: the strips, the rules, the org clamp and the header fields, written by the byte swap or the parse fallback. A routed record.

use bench_harness::Arm;

use crate::sinks;
use crate::w1::{Expect, Step, build, copy_step, route_step, split_step};

/// N: the batches each arm counts.
const N: usize = 20_000;

/// B: the records one POST body carries.
const B: usize = 100;

/// The records as relayed, one a line.
const EVENTS: &str = "w3/events.ndjson";

/// Each arm's name, path, step, check and digest, the control first. The digest is the bytes one
/// step makes, and a unit test holds it to the fixtures.
const ARMS: [(&str, &str, Step, Expect, u64); 3] = [
    (
        "control_copy_batch_b100",
        "control",
        copy_step,
        Expect::File(EVENTS),
        14_650,
    ),
    (
        "split_batch_b100",
        "ndjson",
        split_step,
        Expect::File(EVENTS),
        14_650,
    ),
    (
        "route_batch_b100",
        "ndjson, relayed, replaced",
        route_step,
        Expect::Json("w3/routed.ndjson"),
        22_450,
    ),
];

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    ARMS.iter()
        .enumerate()
        .map(|(at, &(name, path, step, expect, digest))| {
            let arm = Arm::batch(name, N, B, move || build(EVENTS, name, step, expect))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        use super::{ARMS, sinks};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            for (name, _, _, expect, digest) in ARMS {
                let bytes = expect
                    .records()
                    .map_or(0, |records| sinks::total(&records, 1));
                assert_eq!(
                    bytes, digest,
                    "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in ARMS"
                );
            }
        });
    }
}
