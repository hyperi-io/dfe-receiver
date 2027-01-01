// Project:   dfe-receiver
// File:      src/relay/testing.rs
// Purpose:   Test helpers that set up a site and read its queue
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A site for tests, and what its queue holds on disk.

use std::path::Path;

use scalo::Environment;
use scalo::spool::{Spool, SpoolConfig};
use scalo::transport::Record;
use serde_json::Value;
use tempfile::TempDir;

#[cfg(feature = "transport-signed-files")]
use crate::config::RelayFiles;
use crate::config::{Config, RelayConfig, RelayHttp, RelayOtlp};

/// Nothing listens here.
pub(crate) const NO_CENTRAL: &str = "http://127.0.0.1:1";

/// A folder that a site takes for its queue. In a container the temporary
/// folder can be on the container's own disk, which a site refuses.
pub(crate) fn folder() -> TempDir {
    if Environment::detect().is_container() {
        tempfile::tempdir_in("/dev/shm").unwrap()
    } else {
        tempfile::tempdir().unwrap()
    }
}

/// The `relay` section of a site with its queue under `dir`, sending to
/// `endpoint`.
pub(crate) fn relay(dir: &Path, endpoint: &str) -> RelayConfig {
    let token_file = dir.join("token");
    std::fs::write(&token_file, "site-a:token-site-a-0123456789").unwrap();
    RelayConfig {
        path: dir.join("relay"),
        otlp: Some(RelayOtlp {
            endpoint: endpoint.into(),
            token_file,
            allow_insecure_transport: true,
            ..RelayOtlp::default()
        }),
        ..RelayConfig::default()
    }
}

/// [`relay`], posting NDJSON to `endpoint`.
pub(crate) fn posting(dir: &Path, endpoint: &str) -> RelayConfig {
    let mut site = relay(dir, endpoint);
    site.http = site.otlp.take().map(|otlp| RelayHttp {
        endpoint: otlp.endpoint,
        token_file: otlp.token_file,
        allow_insecure_transport: true,
        ..RelayHttp::default()
    });
    site
}

/// The `relay` section of a site with its queue under `dir`, writing signed
/// files to `dir/files`. Its public key is `dir/site.pub`.
#[cfg(feature = "transport-signed-files")]
pub(crate) fn relay_files(dir: &Path) -> RelayConfig {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).unwrap();
    let signing_key_file = dir.join("site.key");
    std::fs::write(&signing_key_file, key.serialize_pem()).unwrap();
    std::fs::write(dir.join("site.pub"), key.public_key_pem()).unwrap();
    RelayConfig {
        path: dir.join("relay"),
        files: Some(RelayFiles {
            path: dir.join("files"),
            signing_key_file,
            site: "north-1".into(),
        }),
        ..RelayConfig::default()
    }
}

/// A receiver's config as a site under `dir` with no central.
pub(crate) fn config(dir: &Path) -> Config {
    let mut config = crate::config::test_config();
    config.relay = Some(relay(dir, NO_CENTRAL));
    config
}

/// The payloads of [`records`].
pub(crate) async fn stored(dir: &Path) -> Vec<Vec<Value>> {
    let payload = |record: &Record| serde_json::from_slice(&record.payload).unwrap();
    let calls = records(dir).await;
    calls
        .iter()
        .map(|call| call.iter().map(payload).collect())
        .collect()
}

/// The records of each store call in the queue under `dir`, as a restart would
/// find them now.
pub(crate) async fn records(dir: &Path) -> Vec<Vec<Record>> {
    // Copied before the first await, so on a current-thread runtime the queue's
    // task gets no turn first.
    let copy = tempfile::tempdir().unwrap();
    copy_queue(&dir.join("relay/queue"), copy.path());
    let config = SpoolConfig::new(copy.path()).compress(true);
    let mut spool = Spool::open(config).await.unwrap();
    let mut calls = Vec::new();
    while let Some(entry) = spool.pop_front().await.unwrap() {
        let mut records = Vec::new();
        let mut rest = entry.as_slice();
        // Each record is a 4-byte length and its frame.
        while let Some((length, after)) = rest.split_first_chunk::<4>() {
            let (frame, after) = after.split_at(u32::from_le_bytes(*length) as usize);
            records.push(Record::decode(frame).unwrap());
            rest = after;
        }
        assert!(
            rest.is_empty(),
            "{} bytes after the last record",
            rest.len()
        );
        // A disk check writes an entry with no record.
        if !records.is_empty() {
            calls.push(records);
        }
    }
    calls
}

/// Copy the queue at `from` to `to` without its locks, which name this process
/// as the owner.
fn copy_queue(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let target = to.join(&name);
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir(&target).unwrap();
            copy_queue(&entry.path(), &target);
        } else if !name.to_string_lossy().ends_with(".lock") {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}
