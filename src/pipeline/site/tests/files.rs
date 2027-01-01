// Project:   dfe-receiver
// File:      src/pipeline/site/tests/files.rs
// Purpose:   Tests of a site that writes signed files
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use scalo::health::{HealthRegistry, HealthStatus};
use scalo::transport::{
    PayloadFormat, Record, RecordMeta, SignedFileReceiver, SignedFilesListenConfig,
    TransportReceiver,
};
use tokio::time::Instant;

use super::{send, sensor, site, two_orgs};
use crate::config::Config;
use crate::pipeline::PipelineState;
use crate::pipeline::tests::readyz;
use crate::relay::block::DEAD_LETTER_FIELD;
use crate::relay::outbound::Outbound;
use crate::relay::site::MAX_RECORD;
use crate::relay::testing::{folder, records, relay_files};

/// Long enough for the slowest build host.
const PATIENCE: Duration = Duration::from_mins(1);

fn files_site(dir: &Path) -> Config {
    let mut config = two_orgs(dir);
    config.relay = Some(relay_files(dir));
    config
}

fn outbound(state: &PipelineState) -> &Outbound {
    state.outbound.as_ref().unwrap()
}

async fn close(state: &PipelineState) {
    let deadline = Instant::now() + PATIENCE;
    outbound(state).close(deadline).await.unwrap();
}

/// What central runs over the files, with the site's public key.
async fn reader(dir: &Path) -> SignedFileReceiver {
    let mut config = SignedFilesListenConfig::default();
    config.path = dir.join("files/outbox");
    config.state_path = dir.join("read");
    config.sites = [("north-1".to_string(), dir.join("site.pub"))].into();
    config.scan_interval_ms = 20;
    SignedFileReceiver::open(&config).await.unwrap()
}

/// The time in the site's newest list, once it is later than `after`.
async fn listed_after(reader: &SignedFileReceiver, after: Option<i64>) -> Option<i64> {
    let newer = async {
        loop {
            let sites = reader.sites().await.unwrap();
            let listed = sites.first().and_then(|site| site.listed_ms);
            if listed > after {
                return listed;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let listed = tokio::time::timeout(PATIENCE, newer).await;
    listed.expect("no newer list came")
}

#[tokio::test]
async fn a_requests_records_come_out_of_the_signed_files_byte_for_byte() {
    let dir = folder();
    let config = files_site(dir.path());
    let (state, _) = site(config.clone()).await;
    let sent = [
        Bytes::from_static(br#"{"app":"web","n":1}"#),
        Bytes::from_static(b"not json"),
        Bytes::from_static(br#"{"app":"dns", "n":2.50}"#),
    ];
    let outcome = send(&state, &sent, &sensor().with_one_answer()).await;
    assert_eq!(outcome.accepted, 2, "{outcome:?}");
    let expected: Vec<Bytes> = records(dir.path())
        .await
        .into_iter()
        .flatten()
        .map(|record| record.payload)
        .collect();
    assert_eq!(expected.len(), sent.len());
    let is_letter = |payload: &&Bytes| String::from_utf8_lossy(payload).contains(DEAD_LETTER_FIELD);
    assert_eq!(expected.iter().filter(is_letter).count(), 1);
    close(&state).await;
    drop(state);

    // What a queue holds when it opens goes out without the minute's wait.
    let (_state, _) = site(config).await;
    let reader = reader(dir.path()).await;
    let mut read: Vec<Bytes> = Vec::new();
    let all = async {
        while read.len() < expected.len() {
            let batch = reader.recv(10).await.unwrap();
            read.extend(batch.records.into_iter().map(|record| record.payload));
            reader.commit(&batch.commit_tokens).await.unwrap();
        }
    };
    let arrived = tokio::time::timeout(PATIENCE, all).await;
    assert!(arrived.is_ok(), "only {read:?} came");
    assert_eq!(read, expected);
}

/// The lists are an hour apart, so only the close can write the second.
#[tokio::test]
async fn closing_a_site_writes_its_last_signed_list() {
    let dir = folder();
    let (state, _) = site(files_site(dir.path())).await;
    let reader = reader(dir.path()).await;
    let first = listed_after(&reader, None).await;
    close(&state).await;
    listed_after(&reader, first).await;
}

#[tokio::test]
async fn a_site_that_cannot_write_its_files_is_still_ready() {
    let dir = folder();
    let (state, _) = site(files_site(dir.path())).await;
    state.watch_listeners(Vec::new());
    // A file where the folder was fails for root too.
    let staged = dir.path().join("files/staged");
    std::fs::rename(&staged, dir.path().join("moved")).unwrap();
    std::fs::write(&staged, "").unwrap();
    let record = Record {
        payload: Bytes::from(vec![b'x'; MAX_RECORD]),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Auto,
        },
    };
    // Over the 64 MiB that makes a file due at once.
    let records = vec![record; 75];
    outbound(&state).store(&records).await.unwrap();

    let failing = async {
        loop {
            let is_failing = HealthRegistry::components().iter().any(|(name, status)| {
                name == "transport:signed-files" && *status == HealthStatus::Unhealthy
            });
            if is_failing {
                return readyz(&state);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let is_ready = tokio::time::timeout(PATIENCE, failing).await;
    assert!(is_ready.expect("the files never failed"), "not ready");
}
