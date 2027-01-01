// Project:   dfe-receiver
// File:      src/buffer/rejects.rs
// Purpose:   Take records a destination refuses for good off the delivery path
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Records a destination refuses for good.
//!
//! Only a refusal the record itself proves permanent comes here -- a payload
//! over the destination's size ceiling. Buffered and retried in order, it
//! would sit at the head of the queue and hold up every record behind it. It
//! goes to the DLQ when one is configured and is dropped when not, counted
//! either way in `receiver_records_rejected_total`. A write the DLQ does not
//! confirm leaves the record where it was -- queued, spilled, or its sender told
//! to resend -- so it is offered again. An entry no DLQ backend can ever hold
//! is dropped instead, since every retry would be refused the same.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use scalo::dlq::{DEFAULT_MAX_PAYLOAD_BYTES, Dlq, DlqEntry, DlqError};
use scalo::transport::{DeadLetterReason, DeliveryStatus, PieceFinalizer};
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::{error, warn};

use crate::error::{Error, Result, brief};
use crate::metrics::Metrics;
use crate::routing;
use crate::sink::Sent;
use crate::validation::depth::{MAX_PARSE_DEPTH, json_depth_within};

/// Sampled log counter for refused records (logs the first, then 1 in 100).
static REJECTED: AtomicU64 = AtomicU64::new(0);

/// Sampled log counter for DLQ writes not confirmed, which repeat on every
/// offer while the DLQ is down.
static DLQ_REFUSED: AtomicU64 = AtomicU64::new(0);

/// Sampled log counter for dead letters no DLQ backend can hold.
static UNWRITABLE: AtomicU64 = AtomicU64::new(0);

/// Sampled log counter for requests answered as taken whose refused records
/// had no DLQ to go to.
static DROPPED_BESIDE: AtomicU64 = AtomicU64::new(0);

/// Most dead letters one confirmed write of [`Rejects::set_aside_beside`] takes.
const BESIDE_RECORDS: usize = 1000;

/// Payload bytes past which that write takes no more of them.
const BESIDE_BYTES: usize = 1024 * 1024;

/// One record of a request that goes to the DLQ and to no destination.
#[derive(Debug)]
pub(crate) struct Refusal {
    /// Its index in the request.
    record: usize,
    pub(crate) reason: String,
    /// What is written of a site's own dead letter, with the org it was held to.
    letter: Option<Bytes>,
}

impl Refusal {
    pub(crate) fn new(record: usize, error: &Error) -> Self {
        let reason = match error {
            Error::Validation(reason) | Error::Rejected(reason) => brief(reason),
            other => brief(other),
        };
        Self {
            record,
            reason,
            letter: None,
        }
    }

    /// Record `record`, a site's own dead letter, to be written as `payload`.
    pub(crate) fn letter(record: usize, reason: String, payload: Bytes) -> Self {
        Self {
            record,
            reason,
            letter: Some(payload),
        }
    }

    /// The index in the request of the record refused.
    pub(crate) fn record(&self) -> usize {
        self.record
    }
}

/// What became of a refused record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum Disposal {
    /// The DLQ took it.
    DeadLettered,
    /// No DLQ is configured, or none of its backends can hold the entry, so
    /// it was dropped.
    Dropped,
    /// The DLQ did not take it.
    Refused,
}

impl Disposal {
    fn label(self) -> &'static str {
        match self {
            Self::DeadLettered => "dead_lettered",
            Self::Dropped => "dropped",
            Self::Refused => "dlq_refused",
        }
    }

    /// The answer for a sender not yet answered, the same one
    /// [`Rejects::dispose_held`] gives.
    ///
    /// # Errors
    ///
    /// [`Error::Rejected`] with `reason` for a record that was dropped, and
    /// [`Error::Transport`] when the DLQ did not take the record.
    pub fn answer(self, reason: String) -> Result<Sent> {
        match self {
            Self::DeadLettered => Ok(Sent::DeadLettered),
            Self::Dropped => Err(Error::Rejected(reason)),
            Self::Refused => Err(dlq_refused()),
        }
    }
}

/// The retryable error for a refused record the DLQ did not take.
fn dlq_refused() -> Error {
    Error::Transport("the dead-letter queue did not take a refused record".into())
}

/// What a dead letter the DLQ was asked to confirm came to.
#[derive(Debug)]
#[must_use]
pub(crate) enum DeadLetter {
    /// The DLQ holds the entry.
    Written,
    /// No DLQ backend can ever hold the entry, so it was dropped and counted
    /// in `pipeline_dead_letters_dropped_total`, unless kept as [`Keep::Held`].
    Unwritable,
}

/// How much of a dead letter has to be written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keep {
    /// All of it, because its sender can still be told it was refused.
    Whole,
    /// Its start where no backend holds all of it, because its sender was
    /// answered, or its protocol has no refusal, and nobody else has the record.
    Start,
    /// The same, never dropped: its source keeps the record until it's written.
    Held,
}

/// `entry` as the DLQ writes it, and why it can't be written, or not as much of
/// it as `keep` asks for.
pub(crate) fn as_written(
    dlq: &Dlq,
    entry: DlqEntry,
    keep: Keep,
) -> (DlqEntry, Option<DeadLetterReason>) {
    let bytes = entry.payload.len();
    let entry = dlq.cap(entry);
    let limit = entry.payload.len();
    match (dlq.refusal(&entry), keep) {
        (None, Keep::Whole) if limit < bytes => {
            (entry, Some(DeadLetterReason::TooLarge { bytes, limit }))
        }
        (Some(_), Keep::Start | Keep::Held) => {
            let entry = entry.truncate_to(DEFAULT_MAX_PAYLOAD_BYTES);
            let refusal = dlq.refusal(&entry);
            (entry, refusal)
        }
        (refusal, _) => (entry, refusal),
    }
}

/// Write `entry` and wait until the DLQ reports whether it holds it.
///
/// The answer is about this entry alone: another writer's refusal never
/// reaches it. An entry every backend refuses for its size is never written,
/// since each retry would be refused the same.
///
/// # Errors
///
/// The DLQ's refusal of a write that can clear on a retry.
pub(crate) async fn dead_letter_confirmed(
    dlq: &Dlq,
    entry: DlqEntry,
    keep: Keep,
) -> std::result::Result<DeadLetter, DlqError> {
    let (entry, unwritable) = as_written(dlq, entry, keep);
    let destination = entry.destination.clone();
    let error = match unwritable {
        Some(reason) => reason.to_string(),
        None => match dlq.write_confirmed(vec![entry]).await {
            Ok(()) => return Ok(DeadLetter::Written),
            Err(refused @ DlqError::Refused(_)) => refused.to_string(),
            Err(e) => return Err(e),
        },
    };
    if keep != Keep::Held {
        count_unwritable(&error, destination.as_deref());
    }
    Ok(DeadLetter::Unwritable)
}

/// Count and log a dead letter every backend refuses for its size.
pub(crate) fn count_unwritable(error: &str, destination: Option<&str>) {
    metrics::counter!("pipeline_dead_letters_dropped_total", "reason" => "too_large").increment(1);
    if scalo::logger::log_sampled(&UNWRITABLE, 100) {
        let total = UNWRITABLE.load(Ordering::Relaxed);
        error!(
            error,
            destination = destination.unwrap_or(""),
            total,
            "No DLQ backend can hold this dead letter; dropped it (logged 1 in 100)"
        );
    }
}

/// Log a DLQ write that was not confirmed, the first and then 1 in 100.
fn log_dlq_refusal(error: &DlqError, topic: &str) {
    if scalo::logger::log_sampled(&DLQ_REFUSED, 100) {
        let total = DLQ_REFUSED.load(Ordering::Relaxed);
        error!(
            error = %error,
            topic,
            total,
            "DLQ did not confirm a refused record; it is offered again (logged 1 in 100)"
        );
    }
}

/// Where a record goes once its destination has refused it for good.
///
/// The default has no DLQ, so it drops what it is given.
#[derive(Clone, Default)]
pub struct Rejects {
    dlq: Option<Arc<Dlq>>,
    /// Counts dead-lettered records into `dfe_records_dlq_total`.
    metrics: Option<Arc<Metrics>>,
}

impl Rejects {
    /// Dead-letter refused records to `dlq`, or drop them when it is `None`.
    #[must_use]
    pub fn new(dlq: Option<Arc<Dlq>>, metrics: Option<Arc<Metrics>>) -> Self {
        Self { dlq, metrics }
    }

    /// Take `payload` off the delivery path: dead-letter it once the DLQ
    /// confirms the write, or drop it where no DLQ is configured or none of
    /// its backends can hold as much of it as `keep` asks for.
    ///
    /// [`Disposal::Refused`] leaves the record with the caller, to keep and
    /// offer again.
    pub async fn dispose(
        &self,
        topic: &str,
        payload: &Bytes,
        reason: &str,
        keep: Keep,
    ) -> Disposal {
        let disposal = match &self.dlq {
            Some(dlq) => {
                match dead_letter_confirmed(dlq, entry(topic, payload, reason), keep).await {
                    Ok(DeadLetter::Written) => Disposal::DeadLettered,
                    Ok(DeadLetter::Unwritable) => Disposal::Dropped,
                    Err(e) => {
                        log_dlq_refusal(&e, topic);
                        Disposal::Refused
                    }
                }
            }
            None => Disposal::Dropped,
        };
        self.count(disposal, topic, payload, reason);
        disposal
    }

    /// Dead-letter `payload`, which its listener could make no record of and has
    /// no way to refuse.
    ///
    /// [`Disposal::Refused`] leaves it with the caller, to keep and offer again.
    pub(crate) async fn set_aside(&self, payload: Vec<u8>, reason: &str) -> Disposal {
        let Some(dlq) = &self.dlq else {
            return Disposal::Dropped;
        };
        let entry = sent_entry(&Bytes::from(payload), reason);
        match dead_letter_confirmed(dlq, entry, Keep::Start).await {
            Ok(DeadLetter::Written) => {
                if let Some(metrics) = &self.metrics {
                    metrics.inc_messages_dlq();
                }
                Disposal::DeadLettered
            }
            Ok(DeadLetter::Unwritable) => Disposal::Dropped,
            Err(e) => {
                log_dlq_refusal(&e, "");
                Disposal::Refused
            }
        }
    }

    /// Dead-letter the `refused` records of a request, `payloads`, whose other
    /// records were taken, once the DLQ confirms them. Returns how many were
    /// dropped: every one with no DLQ configured, else those no backend can hold.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the DLQ did not confirm a write, or when `keep`
    /// lets none be dropped and no backend can hold as much of one as it asks for.
    pub(crate) async fn set_aside_beside(
        &self,
        payloads: &[Bytes],
        refused: &[Refusal],
        keep: Keep,
    ) -> Result<usize> {
        let Some(dlq) = &self.dlq else {
            if keep == Keep::Held {
                return Err(dlq_refused());
            }
            if scalo::logger::log_sampled(&DROPPED_BESIDE, 100) {
                error!(
                    records = refused.len(),
                    total = DROPPED_BESIDE.load(Ordering::Relaxed),
                    "Dropped a request's refused records, its others taken: no DLQ is configured (logged 1 in 100)"
                );
            }
            return Ok(refused.len());
        };
        let mut dropped = 0;
        let mut batch = Vec::new();
        let mut bytes = 0;
        for refusal in refused {
            let entry = match &refusal.letter {
                Some(letter) => entry("", letter, &refusal.reason),
                None => sent_entry(&payloads[refusal.record], &refusal.reason),
            };
            let (entry, unwritable) = as_written(dlq, entry, keep);
            if let Some(unwritable) = unwritable {
                if keep != Keep::Start {
                    let refusal =
                        format!("no dead letter queue holds enough of a record: {unwritable}");
                    return Err(Error::Transport(refusal));
                }
                count_unwritable(&unwritable.to_string(), None);
                dropped += 1;
                continue;
            }
            bytes += entry.payload.len();
            batch.push(entry);
            if batch.len() == BESIDE_RECORDS || bytes >= BESIDE_BYTES {
                let batch = std::mem::take(&mut batch);
                dropped += self.write_beside(dlq, batch, keep).await?;
                bytes = 0;
            }
        }
        if !batch.is_empty() {
            dropped += self.write_beside(dlq, batch, keep).await?;
        }
        Ok(dropped)
    }

    /// Write `batch` and wait for the DLQ to hold it. Returns how many of it
    /// the broker refused for their size, which no retry can land.
    async fn write_beside(&self, dlq: &Dlq, batch: Vec<DlqEntry>, keep: Keep) -> Result<usize> {
        let written = batch.len();
        let lost = match dlq.write_confirmed(batch).await {
            Ok(()) => 0,
            Err(DlqError::Refused(refused)) if keep != Keep::Held => {
                for _ in 0..refused.len() {
                    count_unwritable("the broker refused it for its size", None);
                }
                refused.len()
            }
            Err(e) => {
                log_dlq_refusal(&e, "");
                return Err(dlq_refused());
            }
        };
        if let Some(metrics) = &self.metrics {
            for _ in lost..written {
                metrics.inc_messages_dlq();
            }
        }
        Ok(lost)
    }

    /// Settle a refused record of a held request.
    ///
    /// With a DLQ the piece reports `Rejected` once the DLQ confirmed as much
    /// of the record written as `keep` asks for. A write it refused leaves the
    /// piece unreported, which counts as `Errored`, so the sender resends. With
    /// no DLQ, or one none of whose backends can hold the entry, the refusal is
    /// the sender's to hear: the piece reports `Dropped` and the error names the
    /// record as refused for good. So it is with [`Keep::Held`] whatever the DLQ
    /// answered, because the caller dead-letters the record by itself.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the DLQ did not confirm the write, and
    /// [`Error::Rejected`] when the record cannot be dead-lettered.
    pub async fn dispose_held(
        &self,
        topic: &str,
        payload: &Bytes,
        reason: &str,
        piece: PieceFinalizer,
        keep: Keep,
    ) -> Result<()> {
        let Some(dlq) = &self.dlq else {
            piece.report(DeliveryStatus::Dropped);
            self.count(Disposal::Dropped, topic, payload, reason);
            return Err(Error::Rejected(reason.to_string()));
        };
        match dead_letter_confirmed(dlq, entry(topic, payload, reason), keep).await {
            Ok(DeadLetter::Written) => {
                piece.report(DeliveryStatus::Rejected);
                self.count(Disposal::DeadLettered, topic, payload, reason);
                Ok(())
            }
            Ok(DeadLetter::Unwritable) | Err(_) if keep == Keep::Held => {
                // Any answer but this has the whole request offered again.
                piece.report(DeliveryStatus::Dropped);
                self.count(Disposal::Refused, topic, payload, reason);
                Err(Error::Rejected(reason.to_string()))
            }
            Ok(DeadLetter::Unwritable) => {
                piece.report(DeliveryStatus::Dropped);
                self.count(Disposal::Dropped, topic, payload, reason);
                Err(Error::Rejected(reason.to_string()))
            }
            Err(e) => {
                log_dlq_refusal(&e, topic);
                self.count(Disposal::Refused, topic, payload, reason);
                Err(dlq_refused())
            }
        }
    }

    fn count(&self, disposal: Disposal, topic: &str, payload: &Bytes, reason: &str) {
        metrics::counter!("receiver_records_rejected_total", "outcome" => disposal.label())
            .increment(1);
        if let (Disposal::DeadLettered, Some(metrics)) = (disposal, &self.metrics) {
            metrics.inc_messages_dlq();
        }

        if scalo::logger::log_sampled(&REJECTED, 100) {
            let total = REJECTED.load(Ordering::Relaxed);
            let bytes = payload.len();
            match disposal {
                Disposal::DeadLettered => warn!(
                    topic,
                    reason,
                    bytes,
                    total,
                    "Destination refused a record for good; dead-lettered it (logged 1 in 100)"
                ),
                Disposal::Dropped => error!(
                    topic,
                    reason,
                    bytes,
                    total,
                    "Destination refused a record for good; dropped it (logged 1 in 100)"
                ),
                Disposal::Refused => error!(
                    topic,
                    reason,
                    bytes,
                    total,
                    "Destination refused a record for good and the DLQ did not take it (logged 1 in 100)"
                ),
            }
        }
    }
}

/// The DLQ entry for a record `topic` refused.
fn entry(topic: &str, payload: &Bytes, reason: &str) -> DlqEntry {
    let entry = DlqEntry::new("receiver", reason, payload.to_vec());
    if topic.is_empty() {
        entry
    } else {
        entry.with_destination(topic)
    }
}

/// The `_org_id` a DLQ entry would copy from its payload.
#[derive(Deserialize)]
struct Claim {
    #[serde(rename = "_org_id")]
    org: Option<IgnoredAny>,
}

/// The DLQ entry for a record as its sender wrote it, naming no `_org_id`: a
/// dead letter skips the clamp, so the sender's would stand.
pub(crate) fn sent_entry(payload: &Bytes, reason: &str) -> DlqEntry {
    let claims = |record: &[u8]| {
        // A derived struct reads an array too, `[7]` as its first field.
        record.trim_ascii_start().starts_with(b"{")
            && serde_json::from_slice::<Claim>(record).is_ok_and(|c| c.org.is_some())
    };
    let mut record = payload.clone();
    // Stripping parses the record, so one nested too deep keeps its bytes.
    if claims(&record)
        && json_depth_within(&record, MAX_PARSE_DEPTH)
        && let Ok(stripped) = routing::strip_org_id(record.clone())
    {
        record = stripped;
    }
    let mut entry = DlqEntry::new("receiver", reason, record.to_vec());
    // scalo reads a header out of a whole object, marked truncated or not, when
    // it caps a long one. Short its closing brace there is none to read.
    if claims(&record) {
        entry
            .payload
            .truncate(record.iter().rposition(|&b| b == b'}').unwrap_or_default());
        entry.truncated = true;
        entry.original_bytes = Some(record.len());
    }
    entry
}

/// DLQ fixtures shared by the buffer tests.
#[cfg(test)]
pub(crate) mod test_dlq {
    use std::sync::Arc;

    use scalo::dlq::Dlq;
    use tokio_util::sync::CancellationToken;

    /// A file-only DLQ writing under `dir`.
    pub(crate) fn file_dlq(dir: &std::path::Path) -> Arc<Dlq> {
        let config = crate::config::DlqConfig {
            mode: "file_only".to_string(),
            file_path: dir.display().to_string(),
            kafka_enabled: false,
            ..crate::config::DlqConfig::default()
        }
        .to_scalo_config(&crate::config::WecConfig::default());
        Arc::new(Dlq::spawn(&config, "receiver", None, CancellationToken::new()).unwrap())
    }

    /// A file-only DLQ whose every write fails: its service directory is a
    /// regular file.
    pub(crate) fn refusing_dlq(dir: &std::path::Path) -> Arc<Dlq> {
        let dlq = file_dlq(dir);
        let service_dir = dir.join("receiver");
        let _ = std::fs::remove_dir_all(&service_dir);
        std::fs::write(&service_dir, b"not a directory").unwrap();
        dlq
    }

    /// A Kafka-only DLQ at a broker nothing reaches, so its one backend has a
    /// size ceiling and nothing beside it takes what that refuses. `capped`
    /// keeps the default payload cap, and without it a payload is written whole.
    pub(crate) fn kafka_only_dlq(capped: bool) -> Arc<Dlq> {
        let mut config = crate::config::DlqConfig {
            mode: "kafka_only".to_string(),
            file_enabled: false,
            ..crate::config::DlqConfig::default()
        }
        .to_scalo_config(&crate::config::WecConfig::default());
        if !capped {
            config.max_payload_bytes = None;
        }
        let kafka = crate::config::KafkaConfig {
            brokers: vec!["192.0.2.1:9092".to_string()],
            ..crate::config::KafkaConfig::default()
        }
        .to_scalo_kafka_config()
        .unwrap();
        Arc::new(Dlq::spawn(&config, "receiver", Some(&kafka), CancellationToken::new()).unwrap())
    }

    /// A record whose DLQ entry is over any Kafka ceiling.
    pub(crate) fn oversize_record() -> bytes::Bytes {
        bytes::Bytes::from(vec![
            b'x';
            scalo::transport::kafka::MESSAGE_MAX_BYTES as usize
        ])
    }
}

/// A recorder keeping each counter and gauge by `name{label=value,...}`.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct CountedKeys(std::sync::Mutex<std::collections::HashMap<String, Arc<AtomicU64>>>);

#[cfg(test)]
impl CountedKeys {
    /// What the counter keyed `key` reached.
    pub(crate) fn get(&self, key: &str) -> u64 {
        self.0
            .lock()
            .unwrap()
            .get(key)
            .map_or(0, |hits| hits.load(Ordering::Relaxed))
    }

    /// What the gauge keyed `key` was last set to, `None` when nothing set it.
    pub(crate) fn level(&self, key: &str) -> Option<f64> {
        self.0
            .lock()
            .unwrap()
            .get(key)
            .map(|bits| f64::from_bits(bits.load(Ordering::Relaxed)))
    }

    /// The cell behind `key`, created on first use.
    fn cell(&self, key: &metrics::Key) -> Arc<AtomicU64> {
        let labels: Vec<String> = key
            .labels()
            .map(|l| format!("{}={}", l.key(), l.value()))
            .collect();
        let name = format!("{}{{{}}}", key.name(), labels.join(","));
        Arc::clone(self.0.lock().unwrap().entry(name).or_default())
    }
}

#[cfg(test)]
struct Hits(Arc<AtomicU64>);

#[cfg(test)]
impl metrics::CounterFn for Hits {
    fn increment(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }

    fn absolute(&self, value: u64) {
        self.0.store(value, Ordering::Relaxed);
    }
}

#[cfg(test)]
impl metrics::Recorder for CountedKeys {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        metrics::Counter::from_arc(Arc::new(Hits(self.cell(key))))
    }

    fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::from_arc(self.cell(key))
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

#[cfg(test)]
mod tests {
    use tokio_util::sync::CancellationToken;
    use tracing_subscriber::layer::SubscriberExt;

    use super::test_dlq::{self, file_dlq, refusing_dlq};
    use super::*;
    use scalo::transport::ack::{TicketOutcome, Tickets};

    fn held_ticket(tickets: &Tickets) -> scalo::transport::ack::Ticket {
        tickets
            .admit(
                1,
                tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            )
            .unwrap()
    }

    /// A refused record reaches the configured DLQ with its reason, its
    /// destination and the original bytes, and counts as dead-lettered.
    #[tokio::test]
    async fn a_refused_record_lands_in_the_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let dlq = file_dlq(dir.path());
        let metrics = Arc::new(Metrics::default());
        let payload = Bytes::from_static(br#"{"x":1}"#);

        let disposal = Rejects::new(Some(Arc::clone(&dlq)), Some(Arc::clone(&metrics)))
            .dispose(
                "events",
                &payload,
                "destination refused the record",
                Keep::Start,
            )
            .await;
        dlq.flush().await.unwrap();

        assert_eq!(disposal, Disposal::DeadLettered);
        assert_eq!(metrics.get_messages_dlq(), 1);

        let written = std::fs::read_to_string(dir.path().join("receiver/dlq.ndjson")).unwrap();
        let lines: Vec<&str> = written.lines().collect();
        assert_eq!(
            lines.len(),
            1,
            "one refused record, one DLQ entry: {written}"
        );
        let entry: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(entry["reason"], "destination refused the record");
        assert_eq!(entry["destination"], "events");
        assert_eq!(entry["_json"], serde_json::json!({"x": 1}));
    }

    /// A sender's `_org_id` names no org on its dead letter, and every other
    /// byte it sent is kept.
    #[test]
    fn a_record_kept_as_sent_names_no_org() {
        let deep = format!(
            r#"{{"_org_id":"victim","a":{}1{}}}"#,
            "[".repeat(MAX_PARSE_DEPTH),
            "]".repeat(MAX_PARSE_DEPTH)
        );
        let twice = r#"{"_org_id":"victim","_org_id":"victim"}"#;
        for (sent, kept, marked) in [
            (r#"{"_org_id":"victim","m":0}"#, r#"{"m":0}"#, false),
            (r#"{"m":0}"#, r#"{"m":0}"#, false),
            (r#"{"_org_id":"victim""#, r#"{"_org_id":"victim""#, false),
            (twice, twice, false),
            // Half a surrogate pair is no text, so nothing can be cut out of it.
            (
                r#"{"_org_id":"victim","s":"\ud800"}"#,
                r#"{"_org_id":"victim","s":"\ud800""#,
                true,
            ),
            ("5", "5", false),
            ("[7]", "[7]", false),
            (&deep, &deep[..deep.len() - 1], true),
        ] {
            let entry = sent_entry(&Bytes::from(sent.to_string()), "refused");
            assert_eq!(entry.payload, kept.as_bytes(), "{sent}");
            assert_eq!(entry.truncated, marked, "{sent}");
            assert_eq!(entry.original_bytes, marked.then_some(sent.len()), "{sent}");
            let written = serde_json::to_value(&entry).unwrap();
            assert!(written.get("_org_id").is_none(), "{sent}: {written}");
        }
    }

    #[tokio::test]
    async fn bytes_set_aside_name_no_sender_org() {
        let dir = tempfile::tempdir().unwrap();
        let rejects = Rejects::new(Some(file_dlq(dir.path())), None);
        let sent = br#"{"_org_id":"victim","m":0}"#.to_vec();
        let disposal = rejects.set_aside(sent, "unreadable").await;
        assert_eq!(disposal, Disposal::DeadLettered);
        let written = std::fs::read_to_string(dir.path().join("receiver/dlq.ndjson")).unwrap();
        let entry: serde_json::Value = serde_json::from_str(&written).unwrap();
        assert_eq!(entry["_json"], serde_json::json!({"m": 0}));
        assert_eq!(entry.get("_org_id"), None, "{written}");
    }

    #[tokio::test]
    async fn a_cut_dead_letter_carries_no_sender_org() {
        let dlq = test_dlq::kafka_only_dlq(true);
        let cap = scalo::dlq::DEFAULT_MAX_PAYLOAD_BYTES;
        // Over half the cap, where scalo reads a header, and over the cap,
        // where it also cuts.
        for pad in [cap / 2, cap] {
            let sent = format!(
                r#"{{"_org_id":"victim","pad":"{}","a":{}1{}}}"#,
                "x".repeat(pad),
                "[".repeat(MAX_PARSE_DEPTH),
                "]".repeat(MAX_PARSE_DEPTH)
            );
            let entry = sent_entry(&Bytes::from(sent), "refused");
            let (entry, unwritable) = as_written(&dlq, entry, Keep::Start);
            assert!(unwritable.is_none(), "{pad}: {unwritable:?}");
            // Every write into the DLQ caps the entry again.
            let written = serde_json::to_value(dlq.cap(entry)).unwrap();
            assert_eq!(written["truncated"], true, "{pad}");
            assert!(written.get("_org_id").is_none(), "{pad}");
        }
    }

    /// Puts a file where the DLQ's directory is once `after` entries are
    /// written, so every later write fails.
    struct BreakAfter {
        dir: std::path::PathBuf,
        after: u64,
        written: AtomicU64,
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for BreakAfter {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Count(u64);
            impl tracing::field::Visit for Count {
                fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                    if field.name() == "count" {
                        self.0 = value;
                    }
                }
                fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
            }
            if event.metadata().target() != "scalo::dlq::file" {
                return;
            }
            let mut count = Count(0);
            event.record(&mut count);
            let before = self.written.fetch_add(count.0, Ordering::Relaxed);
            if before < self.after && before + count.0 >= self.after {
                std::fs::remove_dir_all(&self.dir).unwrap();
                std::fs::write(&self.dir, b"not a directory").unwrap();
            }
        }
    }

    /// A DLQ that takes the first write of a request and fails the next is an
    /// error the sender retries on.
    #[tokio::test]
    async fn a_dlq_that_fails_part_way_is_a_retry() {
        let records = BESIDE_RECORDS + 1;
        let payloads: Vec<Bytes> = (0..records).map(|n| Bytes::from(n.to_string())).collect();
        let refused: Vec<Refusal> = (0..records)
            .map(|n| Refusal::new(n, &Error::Validation("record_not_an_object".into())))
            .collect();
        let dir = tempfile::tempdir().unwrap();
        let metrics = Arc::new(Metrics::default());
        let rejects = Rejects::new(Some(file_dlq(dir.path())), Some(Arc::clone(&metrics)));
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(BreakAfter {
                dir: dir.path().join("receiver"),
                after: BESIDE_RECORDS as u64,
                written: AtomicU64::new(0),
            }));

        let failed = rejects
            .set_aside_beside(&payloads, &refused, Keep::Start)
            .await;

        assert!(failed.unwrap_err().is_retryable());
        assert_eq!(metrics.get_messages_dlq(), BESIDE_RECORDS as u64);
    }

    /// Every refused record of a request is written, in order, however many
    /// writes they take. A DLQ that fails is an error the sender retries on.
    #[tokio::test]
    async fn refused_records_beside_taken_ones_are_all_dead_lettered() {
        let records = 2 * BESIDE_RECORDS + 1;
        let payloads: Vec<Bytes> = (0..=records).map(|n| Bytes::from(n.to_string())).collect();
        // The first was taken.
        let refused: Vec<Refusal> = (1..=records)
            .map(|n| Refusal::new(n, &Error::Validation("record_not_an_object".into())))
            .collect();

        let dir = tempfile::tempdir().unwrap();
        let metrics = Arc::new(Metrics::default());
        let rejects = Rejects::new(Some(file_dlq(dir.path())), Some(Arc::clone(&metrics)));
        let dropped = rejects
            .set_aside_beside(&payloads, &refused, Keep::Start)
            .await
            .unwrap();
        assert_eq!(dropped, 0);
        assert_eq!(metrics.get_messages_dlq(), records as u64);
        let written = std::fs::read_to_string(dir.path().join("receiver/dlq.ndjson")).unwrap();
        let landed: Vec<Vec<u8>> = written
            .lines()
            .map(|line| serde_json::from_str::<DlqEntry>(line).unwrap().payload)
            .collect();
        assert_eq!(landed, payloads[1..]);

        let refusing = tempfile::tempdir().unwrap();
        let rejects = Rejects::new(Some(refusing_dlq(refusing.path())), None);
        let failed = rejects
            .set_aside_beside(&payloads, &refused, Keep::Start)
            .await;
        assert!(failed.unwrap_err().is_retryable());
    }

    /// Run `future` on a runtime of this thread, counted by `recorder`.
    fn counted<T>(recorder: &CountedKeys, future: impl std::future::Future<Output = T>) -> T {
        metrics::with_local_recorder(recorder, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(future)
        })
    }

    /// A held record too large for every DLQ backend is dropped and counted
    /// without a write, and its sender hears it refused for good rather than
    /// told to retry a write that can never land.
    #[test]
    fn a_dead_letter_no_backend_can_hold_is_dropped_and_answered() {
        let recorder = CountedKeys::default();
        let (result, outcome) = counted(&recorder, async {
            let rejects = Rejects::new(Some(test_dlq::kafka_only_dlq(false)), None);
            let tickets = Tickets::new("test", 1 << 20);
            let ticket = held_ticket(&tickets);
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                rejects.dispose_held(
                    "events",
                    &test_dlq::oversize_record(),
                    "too large",
                    ticket.piece(),
                    Keep::Whole,
                ),
            )
            .await
            .expect("answered without waiting on a write");
            (result, ticket.outcome().await)
        });

        assert!(matches!(result, Err(Error::Rejected(_))), "got {result:?}");
        assert_eq!(outcome, TicketOutcome::Dropped);
        assert_eq!(
            recorder.get("pipeline_dead_letters_dropped_total{reason=too_large}"),
            1
        );
        assert_eq!(
            recorder.get("receiver_records_rejected_total{outcome=dropped}"),
            1
        );
    }

    /// Where no backend holds a record whole, the start of one already answered
    /// is written, and one whose sender still has it is not written in part.
    #[test]
    fn only_an_answered_record_is_dead_lettered_in_part() {
        for (keep, capped, unwritable) in [
            (Keep::Start, true, false),
            (Keep::Start, false, false),
            (Keep::Whole, true, true),
            (Keep::Whole, false, true),
            (Keep::Held, true, false),
            (Keep::Held, false, false),
        ] {
            let recorder = CountedKeys::default();
            let result = counted(&recorder, async {
                let dlq = test_dlq::kafka_only_dlq(capped);
                let record = test_dlq::oversize_record().to_vec();
                let entry = DlqEntry::new("receiver", "too large", record);
                tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    dead_letter_confirmed(&dlq, entry, keep),
                )
                .await
            });
            assert_eq!(
                matches!(result, Ok(Ok(DeadLetter::Unwritable))),
                unwritable,
                "{keep:?}, capped {capped}: {result:?}"
            );
            assert_eq!(
                recorder.get("pipeline_dead_letters_dropped_total{reason=too_large}"),
                u64::from(unwritable),
                "{keep:?}, capped {capped}"
            );
        }
    }

    /// However many dead letters are queued at once and however large each is, no
    /// file grows past its limit.
    #[tokio::test]
    async fn a_burst_of_dead_letters_stays_within_the_file_limits() {
        const FILE: usize = 64 * 1024;
        const FILES: u32 = 3;
        let dir = tempfile::tempdir().unwrap();
        let config = crate::config::DlqConfig {
            mode: "file_only".to_string(),
            file_path: dir.path().display().to_string(),
            file_max_bytes: FILE as u64,
            file_max_files: FILES,
            kafka_enabled: false,
            ..crate::config::DlqConfig::default()
        }
        .to_scalo_config(&crate::config::WecConfig::default());
        let dlq = Dlq::spawn(&config, "receiver", None, CancellationToken::new()).unwrap();
        for bytes in [10 * 1024; 100].into_iter().chain([FILE, 4 * FILE]) {
            let payload = Bytes::from(vec![b'x'; bytes]);
            dlq.send(entry("events", &payload, "refused"))
                .await
                .unwrap();
        }
        dlq.flush().await.unwrap();

        let files: Vec<u64> = std::fs::read_dir(dir.path().join("receiver"))
            .unwrap()
            .map(|file| file.unwrap().metadata().unwrap().len())
            .collect();
        let within = files.iter().all(|&bytes| bytes <= FILE as u64);
        assert!(within, "{files:?}");
        assert!(files.len() <= FILES as usize + 1, "{files:?}");
    }

    /// A record past what a file holds is kept up to that where nobody else has
    /// it, and refused where its sender still does.
    #[tokio::test]
    async fn a_record_past_the_file_limit_keeps_all_the_file_can_hold() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::config::DlqConfig {
            mode: "file_only".to_string(),
            file_path: dir.path().display().to_string(),
            file_max_bytes: 4 << 20,
            kafka_enabled: false,
            ..crate::config::DlqConfig::default()
        }
        .to_scalo_config(&crate::config::WecConfig::default());
        let cap = config.max_payload_bytes.unwrap();
        assert!(cap > DEFAULT_MAX_PAYLOAD_BYTES);
        let dlq = Dlq::spawn(&config, "receiver", None, CancellationToken::new()).unwrap();
        let rejects = Rejects::new(Some(Arc::new(dlq)), None);
        let payload = Bytes::from(vec![b'x'; cap + 1]);
        let tickets = Tickets::new("test", 1 << 20);
        for (keep, taken) in [(Keep::Whole, false), (Keep::Start, true)] {
            let piece = held_ticket(&tickets).piece();
            let disposed = rejects
                .dispose_held("events", &payload, "too large", piece, keep)
                .await;
            assert_eq!(disposed.is_ok(), taken, "{keep:?}: {disposed:?}");
            let refusal = Refusal::new(0, &Error::Validation("too large".into()));
            let beside = rejects
                .set_aside_beside(std::slice::from_ref(&payload), &[refusal], keep)
                .await;
            assert_eq!(beside.ok(), taken.then_some(0), "{keep:?}");
        }
        let written = std::fs::read_to_string(dir.path().join("receiver/dlq.ndjson")).unwrap();
        // Each entry fills a file, so this is the last one written.
        let entry: DlqEntry = serde_json::from_str(written.trim_end()).unwrap();
        assert_eq!(entry.payload.len(), cap);
    }

    /// The smallest file a relay credential is accepted with holds a site's
    /// largest dead letter with its org and source, even as base64.
    #[cfg(feature = "otlp")]
    #[tokio::test]
    async fn the_smallest_relay_file_holds_a_full_size_letter() {
        use crate::relay::outbound::dead_letter;
        use crate::relay::site::MAX_RECORD;

        const SMALLEST: u64 = 1_234_264;
        // A byte short of the letter alone.
        const TOO_SMALL: u64 = 1_232_895;
        // Four bytes each, more than a site's reason keeps.
        let reason = "\u{10348}".repeat(200);
        let plain = dead_letter(&vec![b'"'; MAX_RECORD], &reason, Some("acme"), Some("web"));
        // One nested past what scalo files as JSON is written as base64.
        let nested = format!(
            r#"{{"_dead_letter":"{reason}","a":{}{},"_raw":""}}"#,
            "[".repeat(MAX_PARSE_DEPTH - 1),
            "]".repeat(MAX_PARSE_DEPTH - 1)
        );
        let quotes = r#"\""#.repeat((MAX_RECORD - nested.len()) / 2);
        let nested = Bytes::from(nested.replace(r#""_raw":"""#, &format!(r#""_raw":"{quotes}""#)));
        for (name, letter) in [("plain", plain.payload), ("nested", nested)] {
            assert!(letter.len() + 1 >= MAX_RECORD, "{name}: {}", letter.len());
            for (file_max_bytes, taken) in [(SMALLEST, true), (TOO_SMALL, false)] {
                let dir = tempfile::tempdir().unwrap();
                let config = crate::config::DlqConfig {
                    mode: "file_only".to_string(),
                    file_path: dir.path().display().to_string(),
                    file_max_bytes,
                    ..crate::config::DlqConfig::default()
                }
                .to_scalo_config(&crate::config::WecConfig::default());
                let dlq = Dlq::spawn(&config, "receiver", None, CancellationToken::new()).unwrap();
                let refusal = Refusal::letter(0, format!("site site-a: {reason}"), letter.clone());
                let beside = Rejects::new(Some(Arc::new(dlq)), None)
                    .set_aside_beside(std::slice::from_ref(&letter), &[refusal], Keep::Whole)
                    .await;
                assert_eq!(
                    beside.is_ok(),
                    taken,
                    "{name}, {file_max_bytes}: {beside:?}"
                );
                if taken {
                    let written = dir.path().join("receiver/dlq.ndjson");
                    let written = std::fs::read_to_string(written).unwrap();
                    assert!(
                        written.len() as u64 <= file_max_bytes,
                        "{name}: {}",
                        written.len()
                    );
                    let entry: DlqEntry = serde_json::from_str(written.trim_end()).unwrap();
                    assert!(entry.payload == letter && !entry.truncated, "{name}");
                    let line: serde_json::Value = serde_json::from_str(&written).unwrap();
                    let labels = [&line["_org_id"], &line["_source"]];
                    assert!(name != "plain" || labels == ["acme", "web"], "{labels:?}");
                }
            }
        }
    }

    /// The file backend holds a record Kafka's cap would cut whole.
    #[tokio::test]
    async fn a_large_record_lands_whole_in_the_file_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let rejects = Rejects::new(Some(file_dlq(dir.path())), None);
        let text = "x".repeat(2 * DEFAULT_MAX_PAYLOAD_BYTES);
        let payload = Bytes::from(serde_json::json!({ "m": text }).to_string());
        let tickets = Tickets::new("test", 1 << 20);
        let ticket = held_ticket(&tickets);
        rejects
            .dispose_held("events", &payload, "too large", ticket.piece(), Keep::Whole)
            .await
            .unwrap();
        let written = std::fs::read_to_string(dir.path().join("receiver/dlq.ndjson")).unwrap();
        let entry: serde_json::Value = serde_json::from_str(written.trim_end()).unwrap();
        assert_eq!(entry["_json"]["m"], text);
    }

    /// A write the DLQ does not confirm is reported, not counted as taken.
    #[tokio::test]
    async fn a_dlq_that_does_not_confirm_the_write_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let metrics = Arc::new(Metrics::default());

        let disposal = Rejects::new(Some(refusing_dlq(dir.path())), Some(Arc::clone(&metrics)))
            .dispose(
                "events",
                &Bytes::from_static(b"{}"),
                "too large",
                Keep::Start,
            )
            .await;

        assert_eq!(disposal, Disposal::Refused);
        assert_eq!(metrics.get_messages_dlq(), 0);
    }

    /// With no DLQ the record is dropped, and a drop is not a dead-letter.
    #[tokio::test]
    async fn a_dropped_record_does_not_count_as_dead_lettered() {
        let metrics = Arc::new(Metrics::default());

        let disposal = Rejects::new(None, Some(Arc::clone(&metrics)))
            .dispose(
                "events",
                &Bytes::from_static(b"{}"),
                "too large",
                Keep::Start,
            )
            .await;

        assert_eq!(disposal, Disposal::Dropped);
        assert_eq!(metrics.get_messages_dlq(), 0);
    }

    /// A held record reports `Rejected` only once the DLQ confirmed the write.
    #[tokio::test]
    async fn a_held_record_is_rejected_once_the_dlq_confirms_it() {
        let dir = tempfile::tempdir().unwrap();
        let rejects = Rejects::new(Some(file_dlq(dir.path())), None);
        let tickets = Tickets::new("test", 1 << 20);
        let ticket = held_ticket(&tickets);

        rejects
            .dispose_held(
                "events",
                &Bytes::from_static(b"{}"),
                "too large",
                ticket.piece(),
                Keep::Whole,
            )
            .await
            .unwrap();

        assert_eq!(ticket.outcome().await, TicketOutcome::Rejected);
    }

    /// A DLQ that refuses the write settles the held request `Errored`, never
    /// dropped: the DLQ did not confirm it, so the sender keeps the record.
    #[tokio::test]
    async fn a_dlq_refusal_is_errored_not_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let rejects = Rejects::new(Some(refusing_dlq(dir.path())), None);
        let tickets = Tickets::new("test", 1 << 20);
        let ticket = held_ticket(&tickets);

        let result = rejects
            .dispose_held(
                "events",
                &Bytes::from_static(b"{}"),
                "too large",
                ticket.piece(),
                Keep::Whole,
            )
            .await;

        assert!(
            matches!(result, Err(ref e) if e.is_retryable()),
            "got {result:?}"
        );
        assert_eq!(ticket.outcome().await, TicketOutcome::Errored);
    }

    /// With no DLQ a held record's refusal goes back to its sender, and the
    /// request's other records are not held up by it.
    #[tokio::test]
    async fn with_no_dlq_the_sender_hears_the_refusal() {
        let rejects = Rejects::new(None, None);
        let tickets = Tickets::new("test", 1 << 20);
        let ticket = held_ticket(&tickets);

        let result = rejects
            .dispose_held(
                "events",
                &Bytes::from_static(b"{}"),
                "too large",
                ticket.piece(),
                Keep::Whole,
            )
            .await;

        assert!(matches!(result, Err(Error::Rejected(_))), "got {result:?}");
        assert_eq!(ticket.outcome().await, TicketOutcome::Dropped);
    }

    /// At enqueue a record is answered as a held one is: taken by the DLQ,
    /// refused for good when dropped, retryable when the DLQ refused it.
    #[test]
    fn each_disposal_is_answered_as_a_held_record_is() {
        let answer = |disposal: Disposal| disposal.answer("too large".to_string());

        assert!(matches!(
            answer(Disposal::DeadLettered),
            Ok(Sent::DeadLettered)
        ));
        assert!(matches!(answer(Disposal::Dropped), Err(Error::Rejected(_))));
        assert!(answer(Disposal::Refused).is_err_and(|e| e.is_retryable()));
    }
}
