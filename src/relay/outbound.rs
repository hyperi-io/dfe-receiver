// Project:   dfe-receiver
// File:      src/relay/outbound.rs
// Purpose:   A site's queue and its way out
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Where a site's records wait on disk, and what sends them on to central.
//!
//! [`Outbound::store`] answers once the records are synced, and scalo's queue
//! keeps each block until central says how many of its records it stored, or
//! until they are in a signed file. A record can arrive twice.
//!
//! Over OTLP, central gets one log record for each record. Its bytes are the
//! body, and each header an attribute. The routing key isn't sent. Over HTTP it
//! gets NDJSON, which carries the bytes alone.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use scalo::compression::{Codec, Compression};
use scalo::framing::FramingConfig;
#[cfg(feature = "transport-signed-files")]
use scalo::spool::Gather;
use scalo::spool::{SpoolError, StoreForward, StoreForwardConfig, StoreForwardError};
use scalo::transport::otlp::{OtlpConfig, OtlpTransport};
use scalo::transport::{
    HeaderFile, HttpTransport, HttpTransportConfig, PayloadFormat, Record, RecordMeta, StoredCount,
};
#[cfg(feature = "transport-signed-files")]
use scalo::transport::{SignedFileSender, SignedFilesConfig, TransportBase, TransportError};
use serde_json::{Map, Value};
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;

#[cfg(feature = "transport-signed-files")]
use crate::config::RelayFiles;
use crate::config::{RelayConfig, RelayHttp, RelayOtlp, Remote};
use crate::error::{Error, Result};
use crate::relay::block::{DEAD_LETTER_FIELD, RECORDS_HEADER, STORED_HEADER};
use crate::relay::owner;
use crate::relay::report::Reported;
use crate::relay::sending::check_remote;
use crate::relay::site::MAX_RECORD;
use crate::routing::{ORG_FIELD, SOURCE_FIELD};
use crate::server::auth::{TokenEntry, parse_token_entries, secret_entries};
use crate::server::raw_capture::{RAW_FIELD, RAW_LOSSY_FIELD, RAW_TRUNCATED_FIELD};

/// The folder under `relay.path` that the queue is in.
pub(crate) const QUEUE: &str = "queue";

/// The longest one send can take: a single record gets 4 times scalo's 60 s.
const SEND_TIMEOUT_MS: u64 = 240_000;

/// A signed file is written once this many encoded bytes wait, the most scalo
/// gathers, or once the oldest has waited a minute.
#[cfg(feature = "transport-signed-files")]
const FILE: Gather = Gather::new(64 * 1024 * 1024, std::time::Duration::from_mins(1));

/// The most a dead letter's reason takes, as it can name a required field of any
/// length.
const MAX_REASON: usize = 512;

/// Why [`Outbound::store`] didn't store its records.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The records at these indexes are too large, and none of the call's
    /// records was stored.
    #[error("{} of the records are over {MAX_RECORD} bytes", .0.len())]
    TooLarge(Vec<usize>),
    /// The queue failed. Some of the records may be stored, so a caller that
    /// tries again can send them twice.
    #[error(transparent)]
    Queue(#[from] StoreForwardError),
}

/// A site's queue, sending on what it holds.
pub struct Outbound {
    queue: Arc<StoreForward>,
    max_block_bytes: usize,
    /// What tells central how the queue is, over OTLP alone.
    reports: Option<AbortOnDropHandle<()>>,
    /// Kept here because the queue doesn't close its sender.
    #[cfg(feature = "transport-signed-files")]
    files: Option<Arc<SignedFileSender>>,
}

/// Open the queue under `relay.path` and send what it holds.
///
/// # Errors
///
/// [`Error::Config`] for a way out that is missing or can't be used, or isn't
/// the one the queue's records were stored for, and
/// [`Error::Buffer`] when the queue doesn't open.
pub async fn open(relay: &RelayConfig) -> Result<Outbound> {
    let queue = relay.path.join(QUEUE);
    owner::claim(&relay.path, &queue, &owner_of(relay)?).await?;
    let mut config = StoreForwardConfig::new(queue);
    config.max_size_bytes = (relay.max_disk_bytes > 0).then_some(relay.max_disk_bytes);
    #[cfg(feature = "transport-signed-files")]
    if let Some(files) = &relay.files {
        let sender = Arc::new(open_files(files).await?);
        let opened = StoreForward::open_gathering(&config, Arc::clone(&sender), FILE).await;
        let mut outbound = Outbound::new(opened, &config)?;
        outbound.files = Some(sender);
        return Ok(outbound);
    }
    if let Some(http) = &relay.http {
        let sender = HttpTransport::builder(&http_config(http)?)
            .header_reader(read_token)
            .start()
            .await
            .map_err(|e| Error::Config(format!("relay.http: {e}")))?;
        return Outbound::new(StoreForward::open(&config, Arc::new(sender)).await, &config);
    }
    let otlp = relay
        .otlp
        .as_ref()
        .ok_or_else(|| Error::Config("relay has no way out set".into()))?;
    let sender = OtlpTransport::builder(&otlp_config(otlp)?)
        .header_reader(read_token)
        .build()
        .map_err(|e| Error::Config(format!("relay.otlp: {e}")))?;
    let sender = Arc::new(sender);
    let opened = StoreForward::open(&config, Arc::clone(&sender)).await;
    let mut outbound = Outbound::new(opened, &config)?;
    let reported = Reported {
        queue: Arc::clone(&outbound.queue),
        path: config.path,
        max_bytes: config.max_size_bytes,
    };
    outbound.reports = Some(AbortOnDropHandle::new(tokio::spawn(reported.run(sender))));
    Ok(outbound)
}

/// The way out of `relay` and the name it sends under.
fn owner_of(relay: &RelayConfig) -> Result<String> {
    if let Some(files) = &relay.files {
        return Ok(format!("relay.files as {}", files.site));
    }
    let Some(Remote {
        key,
        token_file: path,
        ..
    }) = relay.remote()
    else {
        return Ok(String::new());
    };
    let name = read_entry(path, |entry| {
        entry.credential.unwrap_or("no name").to_string()
    });
    let name = name.map_err(|e| {
        let shown = path.display();
        Error::Config(format!("{key}.token_file {shown} can't be used: {e}"))
    })?;
    Ok(format!("{key} as {name}"))
}

/// Open the folder the signed files go in.
#[cfg(feature = "transport-signed-files")]
async fn open_files(files: &RelayFiles) -> Result<SignedFileSender> {
    let mut config = SignedFilesConfig::default();
    config.path.clone_from(&files.path);
    config.site.clone_from(&files.site);
    config.signing_key_file.clone_from(&files.signing_key_file);
    SignedFileSender::open(&config).await.map_err(|e| {
        // scalo names the folder first in every fault of the folder.
        let folder = format!("signed files: {}: ", files.path.display());
        let is_folder = matches!(&e, TransportError::Config(why) if why.starts_with(&folder));
        let key = if is_folder {
            "path"
        } else {
            "signing_key_file"
        };
        Error::Config(format!("relay.files.{key} can't be used: {e}"))
    })
}

impl Outbound {
    fn new(
        opened: std::result::Result<StoreForward, SpoolError>,
        config: &StoreForwardConfig,
    ) -> Result<Self> {
        Ok(Self {
            queue: Arc::new(opened.map_err(|e| Error::Buffer(format!("relay queue: {e}")))?),
            reports: None,
            max_block_bytes: usize::try_from(config.max_block_bytes).unwrap_or(usize::MAX),
            #[cfg(feature = "transport-signed-files")]
            files: None,
        })
    }

    /// Store `records`, in as many blocks as they need, and return once all of
    /// them are synced.
    ///
    /// # Errors
    ///
    /// [`StoreError::TooLarge`] with every record that is too large, before
    /// anything is stored, and [`StoreError::Queue`] at the first block that
    /// isn't stored.
    pub async fn store(&self, records: &[Record]) -> std::result::Result<(), StoreError> {
        let over: Vec<usize> = records
            .iter()
            .enumerate()
            .filter(|(_, record)| {
                record.payload.len() > MAX_RECORD || encoded_len(record) > self.max_block_bytes
            })
            .map(|(index, _)| index)
            .collect();
        if !over.is_empty() {
            return Err(StoreError::TooLarge(over));
        }
        for block in blocks(records, self.max_block_bytes) {
            self.queue.store(block).await?;
        }
        Ok(())
    }

    /// Whether the disk takes records. A link that is down doesn't change it.
    #[must_use]
    pub fn takes_records(&self) -> bool {
        self.queue.takes_records()
    }

    /// Stop at once, and wait until `deadline` for the queue to close and the
    /// last signed list to be written. What the queue still holds goes out when
    /// it's next opened.
    ///
    /// # Errors
    ///
    /// [`Error::Buffer`] when the last sync fails, or something is still closing
    /// at `deadline`.
    pub async fn close(&self, deadline: Instant) -> Result<()> {
        if let Some(reports) = &self.reports {
            reports.abort();
        }
        let close = async {
            let closed = self.queue.close().await;
            #[cfg(feature = "transport-signed-files")]
            if let Some(files) = &self.files {
                let closed = files.close().await;
                closed.map_err(|e| Error::Buffer(format!("relay.files: {e}")))?;
            }
            closed.map_err(|e| Error::Buffer(format!("relay queue: {e}")))
        };
        match tokio::time::timeout_at(deadline, close).await {
            Ok(closed) => closed,
            Err(_) => Err(Error::Buffer(
                "relay queue: still closing at the deadline".into(),
            )),
        }
    }
}

/// A record in place of one that can't be sent as it is: `reason`, and as much
/// of `raw` as [`MAX_RECORD`] leaves room for.
///
/// `org` and `source` aren't cut, so they have to be short.
#[must_use]
pub fn dead_letter(raw: &[u8], reason: &str, org: Option<&str>, source: Option<&str>) -> Record {
    let text = String::from_utf8_lossy(raw);
    let mut letter = Map::new();
    letter.insert(DEAD_LETTER_FIELD.into(), cut(reason, MAX_REASON).into());
    for (field, value) in [(ORG_FIELD, org), (SOURCE_FIELD, source)] {
        if let Some(value) = value {
            letter.insert(field.into(), value.into());
        }
    }
    if matches!(text, Cow::Owned(_)) {
        letter.insert(RAW_LOSSY_FIELD.into(), true.into());
    }
    letter.insert(RAW_TRUNCATED_FIELD.into(), true.into());
    letter.insert(RAW_FIELD.into(), "".into());
    // Every byte but the text's own, with the mark of a cut counted in.
    let mut letter = Value::Object(letter);
    let kept = cut(&text, MAX_RECORD.saturating_sub(letter.to_string().len()));
    if let Value::Object(letter) = &mut letter {
        if kept.len() == text.len() {
            letter.remove(RAW_TRUNCATED_FIELD);
        }
        letter.insert(RAW_FIELD.into(), kept.into());
    }
    Record {
        payload: Bytes::from(letter.to_string()),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

/// The start of `text` that takes at most `room` bytes in a JSON string.
fn cut(text: &str, room: usize) -> &str {
    let mut used = 0;
    for (at, c) in text.char_indices() {
        used += match c {
            '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
            '\0'..='\u{1f}' => 6,
            c => c.len_utf8(),
        };
        if used > room {
            return &text[..at];
        }
    }
    text
}

/// `records` in order, in slices of at most `most` encoded bytes. A record over
/// `most` has a slice to itself.
fn blocks(records: &[Record], most: usize) -> impl Iterator<Item = &[Record]> {
    let mut rest = records;
    std::iter::from_fn(move || {
        let mut bytes = 0;
        let fit = rest
            .iter()
            .take_while(|record| {
                bytes += encoded_len(record);
                bytes <= most
            })
            .count();
        let (block, after) = rest.split_at(fit.max(1).min(rest.len()));
        rest = after;
        (!block.is_empty()).then_some(block)
    })
}

/// At least what `record` takes in a block: scalo's frame, with its key and
/// timestamp counted whether or not it has them.
fn encoded_len(record: &Record) -> usize {
    const FRAME: usize = 28;
    let key = record.key.as_ref().map_or(0, |key| key.len());
    let headers = record.headers.iter().map(|(k, v)| 8 + k.len() + v.len());
    FRAME + record.payload.len() + key + headers.sum::<usize>()
}

/// scalo's sender for `otlp`.
fn otlp_config(otlp: &RelayOtlp) -> Result<OtlpConfig> {
    let remote = otlp.remote();
    check_remote(&remote).map_err(Error::Config)?;
    Ok(OtlpConfig {
        endpoint: remote.endpoint.to_string(),
        protocol: otlp.protocol,
        header_files: token_header(&remote),
        stored_count: Some(StoredCount::new(RECORDS_HEADER, STORED_HEADER)),
        timeout_ms: SEND_TIMEOUT_MS,
        compression: Compression::new(Codec::Gzip),
        service_name: Some(env!("CARGO_PKG_NAME").to_string()),
        tls: remote.has_scheme("https://").then(|| otlp.tls.clone()),
        ..OtlpConfig::default()
    })
}

/// scalo's sender for `http`.
fn http_config(http: &RelayHttp) -> Result<HttpTransportConfig> {
    let remote = http.remote();
    check_remote(&remote).map_err(Error::Config)?;
    let mut address = remote.endpoint.trim_end_matches('/').to_owned();
    // A host can have the name too.
    let (_, after_scheme) = address.split_once("://").unwrap_or_default();
    if !(after_scheme.contains('/') && address.ends_with("/ingest")) {
        address.push_str("/ingest");
    }
    let mut config = HttpTransportConfig::sender(&address);
    config.header_files = token_header(&remote);
    // NDJSON.
    config.framing = FramingConfig::default();
    config.stored_count = Some(StoredCount::new(RECORDS_HEADER, STORED_HEADER));
    // Another 2xx would come from something in between.
    config.success_status = vec![http::StatusCode::OK.as_u16()];
    config.compression = Compression::new(Codec::Gzip);
    config.send_timeout_ms = SEND_TIMEOUT_MS;
    config.tls = http.tls.clone();
    Ok(config)
}

/// The site's token as each request carries it.
fn token_header(remote: &Remote<'_>) -> BTreeMap<String, HeaderFile> {
    let file = HeaderFile {
        path: remote.token_file.to_path_buf(),
        prefix: "Bearer ".into(),
    };
    BTreeMap::from([(http::header::AUTHORIZATION.to_string(), file)])
}

/// The token in the file at `path`, without the `<credential>:` before it,
/// which central doesn't take.
fn read_token(path: &Path) -> io::Result<String> {
    read_entry(path, |entry| entry.token.to_string())
}

/// What `pick` takes from the one entry in the file at `path`.
fn read_entry(path: &Path, pick: impl Fn(&TokenEntry) -> String) -> io::Result<String> {
    let content = std::fs::read_to_string(path)?;
    let entries = parse_token_entries(secret_entries(&content)).map_err(io::Error::other)?;
    match entries.as_slice() {
        [entry] => Ok(pick(entry)),
        entries => Err(io::Error::other(format!(
            "it has to hold one token, and holds {}",
            entries.len()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(payload: &str) -> Record {
        Record {
            payload: Bytes::copy_from_slice(payload.as_bytes()),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        }
    }

    #[test]
    fn a_record_is_never_counted_under_what_the_queue_writes() {
        let plain = record("{}");
        let mut full = record("{\"a\":1}");
        full.key = Some("a-topic".into());
        full.headers = vec![
            ("severity".into(), Bytes::from_static(b"INFO")),
            ("".into(), Bytes::new()),
        ];
        full.metadata.timestamp_ms = Some(1);
        for (name, record) in [("plain", plain), ("full", full)] {
            // The queue puts a 4-byte length before each.
            let written = record.encode().len() + 4;
            assert!(
                encoded_len(&record) >= written,
                "{name}: {} of {written}",
                encoded_len(&record)
            );
        }
    }

    #[test]
    fn records_are_split_in_order_into_blocks_that_fit() {
        // 100 encoded bytes each.
        let small = "x".repeat(72);
        let large = "x".repeat(272);
        for (name, payloads, expected) in [
            ("none", vec![], vec![]),
            ("one", vec![&small], vec![1]),
            ("just fit", vec![&small, &small], vec![2]),
            ("one more", vec![&small, &small, &small], vec![2, 1]),
            ("too large", vec![&small, &large, &small], vec![1, 1, 1]),
        ] {
            let records: Vec<Record> = payloads.into_iter().map(|p| record(p)).collect();
            let split: Vec<&[Record]> = blocks(&records, 200).collect();
            let lengths: Vec<usize> = split.iter().map(|block| block.len()).collect();
            assert_eq!(lengths, expected, "{name}");
            assert_eq!(split.concat(), records, "{name}");
        }
    }

    #[test]
    fn a_dead_letter_is_cut_to_what_central_takes() {
        for (name, raw, is_cut, is_lossy) in [
            ("short", b"a \"quoted\"\tline\n\x01".to_vec(), false, false),
            ("empty", Vec::new(), false, false),
            ("plain", vec![b'x'; MAX_RECORD], true, false),
            ("quotes", vec![b'"'; MAX_RECORD], true, false),
            ("controls", vec![1; MAX_RECORD], true, false),
            ("not UTF-8", vec![0xff; MAX_RECORD], true, true),
            (
                "accents",
                "\u{e9}".repeat(MAX_RECORD).into_bytes(),
                true,
                false,
            ),
        ] {
            let letter = dead_letter(&raw, "too_large", Some("acme"), Some("web"));
            let size = letter.payload.len();
            assert!(size <= MAX_RECORD, "{name}: {size}");
            // Nothing takes more than 6 bytes escaped.
            assert!(!is_cut || size > MAX_RECORD - 6, "{name}: {size}");

            let fields: Value = serde_json::from_slice(&letter.payload).expect(name);
            assert_eq!(fields[DEAD_LETTER_FIELD], "too_large", "{name}");
            assert_eq!(fields[ORG_FIELD], "acme", "{name}");
            assert_eq!(fields[SOURCE_FIELD], "web", "{name}");
            assert_eq!(fields.get(RAW_TRUNCATED_FIELD).is_some(), is_cut, "{name}");
            assert_eq!(fields.get(RAW_LOSSY_FIELD).is_some(), is_lossy, "{name}");
            let kept = fields[RAW_FIELD].as_str().expect(name);
            let whole = String::from_utf8_lossy(&raw);
            assert!(whole.starts_with(kept), "{name}");
            assert_eq!(kept.len() < whole.len(), is_cut, "{name}");
        }

        let letter = dead_letter(b"raw", &"r".repeat(MAX_RECORD), None, None);
        let fields: Value = serde_json::from_slice(&letter.payload).expect("JSON");
        let reason = "r".repeat(MAX_REASON);
        let expected = serde_json::json!({ DEAD_LETTER_FIELD: reason, RAW_FIELD: "raw" });
        assert_eq!(fields, expected, "a long reason");

        let letter = dead_letter(b"raw", "invalid", None, None);
        let fields: Value = serde_json::from_slice(&letter.payload).expect("JSON");
        let expected = serde_json::json!({ DEAD_LETTER_FIELD: "invalid", RAW_FIELD: "raw" });
        assert_eq!(fields, expected);
    }

    #[test]
    fn only_https_is_sent_to_unless_the_config_allows_the_clear() {
        for (endpoint, allowed, expected) in [
            ("https://central:4317", false, Some(true)),
            (" HTTPS://central:4317", false, Some(true)),
            ("http://central:4317", false, None),
            ("http://central:4317", true, Some(false)),
            ("central:4317", false, None),
            ("https:/central", false, None),
            ("", false, None),
        ] {
            let token_file = "/run/secrets/relay-token".into();
            let sender = otlp_config(&RelayOtlp {
                endpoint: endpoint.into(),
                token_file,
                allow_insecure_transport: allowed,
                ..RelayOtlp::default()
            });
            let has_tls = sender.ok().map(|sender| sender.tls.is_some());
            assert_eq!(has_tls, expected, "{endpoint:?}, allowed: {allowed}");
        }
    }

    #[test]
    fn records_are_posted_to_ingest() {
        for (endpoint, expected) in [
            ("https://central:8443", "https://central:8443/ingest"),
            (" https://central:8443/ ", "https://central:8443/ingest"),
            ("https://central:8443/ingest", "https://central:8443/ingest"),
            ("https://central/ingest/", "https://central/ingest"),
            ("https://gateway/dfe", "https://gateway/dfe/ingest"),
            ("https://ingest", "https://ingest/ingest"),
            ("https://ingest/", "https://ingest/ingest"),
            ("https://ingest/ingest", "https://ingest/ingest"),
        ] {
            let sender = http_config(&RelayHttp {
                endpoint: endpoint.into(),
                token_file: "/run/secrets/relay-token".into(),
                ..RelayHttp::default()
            });
            let sender = sender.expect(endpoint);
            assert_eq!(sender.endpoint.as_deref(), Some(expected), "{endpoint:?}");
        }
    }

    #[test]
    fn a_token_file_holds_one_token_with_or_without_its_credential() {
        let dir = tempfile::tempdir().expect("a folder");
        let path = dir.path().join("token");
        for (content, expected) in [
            ("site-a:s3cret\n", Some("s3cret")),
            ("s3cret", Some("s3cret")),
            ("\n", None),
            ("site-a:s3cret\nsite-b:s3cret-2\n", None),
            ("site a:s3cret", None),
        ] {
            std::fs::write(&path, content).expect("write the file");
            let read = read_token(&path);
            if let Err(e) = &read {
                assert!(!e.to_string().contains("s3cret"), "{content:?}: {e}");
            }
            assert_eq!(read.ok().as_deref(), expected, "{content:?}");
        }
    }
}
