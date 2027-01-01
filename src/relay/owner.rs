// Project:   dfe-receiver
// File:      src/relay/owner.rs
// Purpose:   Who the records in a site's queue belong to
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A record without a site of its own is stored under the name its queue is
//! sent under, so a queue with records in it goes out the way it was filled.

use std::fs;
use std::io;
use std::path::Path;

use scalo::io::write_durable;
use scalo::spool::{CorruptionPolicy, Spool, SpoolConfig, SpoolError};

use crate::error::{Error, Result};

/// The file beside the queue that names its owner.
const OWNER: &str = "owner";

/// The most entries looked at for a record. A disk check leaves an empty one.
const LOOKED_AT: usize = 64;

/// Name `owner` as the one the records in `queue`, a folder of `folder`, belong
/// to.
///
/// # Errors
///
/// [`Error::Config`] where the queue holds the records of another owner, and
/// [`Error::Buffer`] where the folder can't be read or written.
pub(crate) async fn claim(folder: &Path, queue: &Path, owner: &str) -> Result<()> {
    let shown = folder.display();
    let failed = |e: &dyn std::fmt::Display| Error::Buffer(format!("relay.path {shown}: {e}"));
    let file = folder.join(OWNER);
    let named = match fs::read_to_string(&file) {
        Ok(named) => Some(named),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(failed(&e)),
    };
    if named.as_deref() == Some(owner) {
        return Ok(());
    }
    if let Some(named) = named
        && holds_records(queue).await.map_err(|e| failed(&e))?
    {
        return Err(Error::Config(format!(
            "relay.path {shown} holds records of {named}, and the config now has {owner}: put the \
             old settings back until the queue is empty, or move the folder away"
        )));
    }
    fs::create_dir_all(folder)
        .and_then(|()| write_durable(&file, owner.as_bytes()))
        .map_err(|e| failed(&e))
}

async fn holds_records(queue: &Path) -> std::result::Result<bool, SpoolError> {
    if !queue.exists() {
        return Ok(false);
    }
    let config = SpoolConfig::new(queue)
        .compress(true)
        .on_corruption(CorruptionPolicy::Hold);
    let mut spool = Spool::open(config).await?;
    let holds = match spool.peek_many(LOOKED_AT, u64::MAX).await {
        Ok(entries) => entries.iter().any(|entry| !entry.is_empty()) || entries.len() < spool.len(),
        Err(SpoolError::Corrupted { .. }) => true,
        Err(e) => return Err(e),
    };
    spool.close().await?;
    Ok(holds)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use scalo::transport::{PayloadFormat, Record, RecordMeta};
    use tokio::time::Instant;

    use super::*;
    use crate::config::RelayConfig;
    use crate::relay::outbound;
    use crate::relay::testing::{NO_CENTRAL, folder, posting, relay};

    /// Start a site, store `records` and stop it.
    async fn run(site: &RelayConfig, records: &[Record]) -> Result<()> {
        let outbound = outbound::open(site).await?;
        outbound.store(records).await.unwrap();
        let deadline = Instant::now() + Duration::from_mins(1);
        outbound.close(deadline).await
    }

    fn record() -> Record {
        Record {
            payload: Bytes::from_static(b"{\"n\":1}"),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        }
    }

    /// The same site under another credential, posting NDJSON and as signed files.
    fn others(dir: &Path) -> Vec<(&'static str, RelayConfig)> {
        let mut renamed = relay(dir, NO_CENTRAL);
        let token_file = dir.join("token-b");
        fs::write(&token_file, "site-b:token-site-b-0123456789").unwrap();
        renamed.otlp.as_mut().unwrap().token_file = token_file;
        vec![
            ("relay.otlp as site-b", renamed),
            ("relay.http as site-a", posting(dir, NO_CENTRAL)),
            #[cfg(feature = "transport-signed-files")]
            (
                "relay.files as north-1",
                crate::relay::testing::relay_files(dir),
            ),
        ]
    }

    #[tokio::test]
    async fn a_queue_with_records_goes_out_the_way_it_was_filled() {
        let dir = folder();
        let site = relay(dir.path(), NO_CENTRAL);
        run(&site, &[record()]).await.unwrap();
        for (now, other) in others(dir.path()) {
            let refused = run(&other, &[]).await.expect_err(now).to_string();
            for part in ["relay.path", "relay.otlp as site-a", now] {
                assert!(refused.contains(part), "{part}: {refused}");
            }
        }
        run(&site, &[]).await.unwrap();
    }

    #[tokio::test]
    async fn an_empty_queue_takes_a_new_owner() {
        let dir = folder();
        run(&relay(dir.path(), NO_CENTRAL), &[]).await.unwrap();
        for (now, other) in others(dir.path()) {
            run(&other, &[]).await.expect(now);
            let named = fs::read_to_string(other.path.join(OWNER)).unwrap();
            assert_eq!(named, now);
        }
    }

    #[tokio::test]
    async fn a_token_file_that_cannot_be_used_is_named() {
        let dir = folder();
        let site = relay(dir.path(), NO_CENTRAL);
        fs::remove_file(dir.path().join("token")).unwrap();
        let refused = run(&site, &[]).await.expect_err("no token").to_string();
        assert!(refused.contains("relay.otlp.token_file"), "{refused}");
    }
}
