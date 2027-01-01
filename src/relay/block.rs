// Project:   dfe-receiver
// File:      src/relay/block.rs
// Purpose:   A block of records and its count
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One block: the number of records its sender says it holds, the records
//! found in it, and the number stored.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::HeaderMap;
use bytes::Bytes;
use memchr::memchr_iter;

use crate::error::Error;
use crate::metrics::Metrics;
use crate::pipeline::{Acks, PipelineState, Reservation};
use crate::relay::metrics;
use crate::relay::origin::Claim;
use crate::relay::site::{MAX_RECORD, Tally};
use crate::tenancy::{Ingest, Principal};
use crate::validation::is_json;

/// How many records a relay says its block holds.
pub const RECORDS_HEADER: &str = "dfe-relay";

/// How many records of the block were stored, on a confirmed block alone.
pub const STORED_HEADER: &str = "dfe-relay-stored";

/// The record header that names the site a record passed on came from.
pub const SITE_HEADER: &str = "dfe-relay-site";

/// The record header with how many receivers have passed the record on.
pub const HOPS_HEADER: &str = "dfe-relay-hops";

/// Why a site dead-lettered a record, on the record it sends in its place.
pub const DEAD_LETTER_FIELD: &str = "_dead_letter";

/// The `reason` a body that can't be read is counted under.
pub(crate) const BROKEN_BODY: &str = "broken_body";

/// The `reason` a block there was no room or no time to store is counted under.
pub(crate) const NOT_STORED: &str = "not_stored";

/// Why a block is refused whole. Nothing in it is confirmed, so its sender
/// keeps it.
#[derive(Debug, thiserror::Error)]
pub enum Refused {
    /// A relay's credential with no count.
    #[error("a relay credential has to send {RECORDS_HEADER} with the number of records")]
    NoCount,
    /// A count that is no number of records.
    #[error("{RECORDS_HEADER} has to be one whole number above zero")]
    BadCount,
    /// A count from a credential that is no relay's.
    #[error("{RECORDS_HEADER} is for relay credentials, and this is not one")]
    NotARelay,
    /// Traces from a relay.
    #[error("a relay sends its records as logs")]
    NotLogs,
    /// An OTLP log record that carries no bytes of a record.
    #[error("each log record's body has to be the record, as a string or bytes")]
    BrokenBody,
    /// The body holds another number of records.
    #[error("{RECORDS_HEADER} does not match the number of records in the body")]
    WrongCount,
    /// The body does not end in a line end.
    #[error("the body is cut short: each record has to end in a line end")]
    CutShort,
    /// More records than one block may hold.
    #[error("a block holds at most {0} records")]
    TooMany(usize),
    /// A record is over [`MAX_RECORD`].
    #[error("a record holds at most {MAX_RECORD} bytes")]
    RecordTooLarge,
    /// A record is bound for a topic the cluster does not serve.
    #[error("no topic for a record: {0}")]
    NoTopic(#[source] Error),
    /// The records could not all be stored.
    #[error("not stored: {0}")]
    Unstored(#[from] Error),
}

impl Refused {
    /// The `reason` it is counted under.
    #[must_use]
    pub const fn label(&self) -> &'static str {
        match self {
            Self::NoCount => "no_count",
            Self::BadCount => "bad_count",
            Self::NotARelay => "not_a_relay",
            Self::NotLogs => "not_logs",
            Self::BrokenBody => BROKEN_BODY,
            Self::WrongCount => "wrong_count",
            Self::CutShort => "cut_short",
            Self::TooMany(_) => "too_many",
            Self::RecordTooLarge => "record_too_large",
            Self::NoTopic(_) => "no_topic",
            Self::Unstored(_) => NOT_STORED,
        }
    }

    /// Count this refusal of a block from `site`.
    pub(crate) fn count(&self, site: &str, receiver: &Metrics) {
        metrics::refused(site, self.label());
        if matches!(self, Self::Unstored(Error::Buffer(_))) {
            receiver.record_backpressure();
        }
        tracing::debug!(%site, error = %self, "relay block refused");
    }
}

/// Whether a request from `principal` is a relay's, or says it is.
pub(crate) fn concerns(
    pipeline: &PipelineState,
    principal: &Principal,
    headers: &HeaderMap,
) -> bool {
    headers.contains_key(RECORDS_HEADER) || pipeline.is_relay(principal)
}

/// The site `principal` is the relay credential of.
///
/// # Errors
///
/// [`Refused::NotARelay`] for anyone else.
pub(crate) fn site_of<'p>(
    pipeline: &PipelineState,
    principal: &'p Principal,
) -> Result<&'p Arc<str>, Refused> {
    match principal {
        Principal::Credential(id) if pipeline.is_relay(principal) => Ok(id),
        _ => Err(Refused::NotARelay),
    }
}

/// The number of records claimed by `values`, every [`RECORDS_HEADER`] a
/// request carries.
///
/// # Errors
///
/// [`Refused::NoCount`] with none, [`Refused::BadCount`] with more than one or
/// with one that isn't a whole number above zero.
pub fn claimed<'v>(mut values: impl Iterator<Item = &'v [u8]>) -> Result<usize, Refused> {
    let value = values.next().ok_or(Refused::NoCount)?;
    if values.next().is_some() || !value.iter().all(u8::is_ascii_digit) {
        return Err(Refused::BadCount);
    }
    std::str::from_utf8(value)
        .ok()
        .and_then(|digits| digits.parse().ok())
        .filter(|records| *records > 0)
        .ok_or(Refused::BadCount)
}

/// The records of `body`, one a line. A record claimed by itself may have line
/// breaks in it, and blank lines around it.
///
/// # Errors
///
/// [`Refused::TooMany`] past `most`, [`Refused::CutShort`] when the last line
/// has no line end, and [`Refused::WrongCount`] when there are not `claimed`,
/// or when two or more have a blank line among them.
pub fn records(body: &Bytes, claimed: usize, most: usize) -> Result<Vec<Bytes>, Refused> {
    if claimed > most {
        return Err(Refused::TooMany(most));
    }
    if body.last() != Some(&b'\n') {
        return Err(Refused::CutShort);
    }
    if claimed == 1 {
        return Ok(vec![only_record(body)?]);
    }
    // Sized by the body too, so a count alone reserves nothing.
    let mut records = Vec::with_capacity(claimed.min(body.len() / 2));
    let mut start = 0;
    for end in memchr_iter(b'\n', body) {
        let line = body[start..end].trim_ascii();
        start = end + 1;
        if line.is_empty() || records.len() == claimed {
            return Err(Refused::WrongCount);
        }
        records.push(body.slice_ref(line));
    }
    if records.len() == claimed {
        Ok(records)
    } else {
        Err(Refused::WrongCount)
    }
}

/// The one record of `body`: its first line that isn't blank where that is
/// whole JSON, and otherwise all of `body` before its last line end.
fn only_record(body: &Bytes) -> Result<Bytes, Refused> {
    let mut lines = body
        .split(|byte| *byte == b'\n')
        .map(<[u8]>::trim_ascii)
        .filter(|line| !line.is_empty());
    let first = lines.next().ok_or(Refused::WrongCount)?;
    if !is_json(first) {
        return Ok(body.slice(..body.len() - 1));
    }
    if lines.next().is_some() {
        return Err(Refused::WrongCount);
    }
    Ok(body.slice_ref(first))
}

/// The records of a block, each with what it says of the site it came from.
#[derive(Debug, Default)]
pub struct Block {
    /// The records.
    pub records: Vec<Bytes>,
    /// The claim of each, or none at all where every record is its sender's own.
    pub claims: Vec<Claim>,
}

/// Now, in epoch milliseconds: when a block reached the receiver.
#[must_use]
pub fn now_ms() -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(now.as_millis()).unwrap_or(u64::MAX)
}

/// Store `block`, which reached the receiver from `site` at `reached_ms`, in
/// at most `hold` where the sender has a deadline. Returns how many, once each
/// is delivered or dead-lettered.
///
/// # Errors
///
/// [`Refused::RecordTooLarge`] before any is sent, and [`Refused::NoTopic`] or
/// [`Refused::Unstored`] when any record is neither. With those two, some may still have been delivered, so a resend can duplicate them.
pub async fn store(
    pipeline: &PipelineState,
    reserved: Reservation,
    block: Block,
    acks: &Acks,
    hold: Option<Duration>,
    site: &Arc<str>,
    reached_ms: u64,
) -> Result<usize, Refused> {
    if !acks.holds() {
        let off = "a relay's block needs server.acknowledgements on";
        return Err(Error::Config(off.into()).into());
    }
    let Block { records, claims } = block;
    if records.iter().any(|record| record.len() > MAX_RECORD) {
        return Err(Refused::RecordTooLarge);
    }
    let count = records.len();
    let sender = Principal::Credential(Arc::clone(site));
    let ingest = Ingest::relayed(sender, reached_ms).claiming(claims);
    let mut outcome = pipeline
        .process_reserved(reserved, records, acks, hold, &ingest)
        .await
        .resend_unread();
    let unserved = outcome.unserved.take();
    let (settled, tallies) = (outcome.settled(), std::mem::take(&mut outcome.tallies));
    // Each bad record is dead-lettered by now, so an error left is the whole block's.
    if let Some(e) = outcome.into_error() {
        let Some(topic) = unserved else {
            return Err(Refused::Unstored(e));
        };
        tracing::warn!(%site, %topic, "Relay block refused: the cluster does not serve the topic of a record");
        return Err(Refused::NoTopic(e));
    }
    if settled != count {
        let short = format!("{settled} of {count} records settled");
        return Err(Error::Server(short).into());
    }
    // The sender was heard from, whoever's records its block holds.
    if tallies.iter().all(|tally| *tally.site != **site) {
        metrics::stored(&Tally::new(site), reached_ms);
    }
    for tally in tallies.iter() {
        metrics::stored(tally, reached_ms);
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_count_is_one_whole_number_above_zero() {
        let read = |values: &[&str]| {
            claimed(values.iter().map(|value| value.as_bytes())).map_err(|e| e.label())
        };
        for (values, expected) in [
            (&["1"][..], Ok(1)),
            (&["0042"], Ok(42)),
            (&[], Err("no_count")),
            (&[""], Err("bad_count")),
            (&["0"], Err("bad_count")),
            (&["+1"], Err("bad_count")),
            (&["-1"], Err("bad_count")),
            (&[" 1"], Err("bad_count")),
            (&["1.0"], Err("bad_count")),
            (&["99999999999999999999999"], Err("bad_count")),
            (&["1", "1"], Err("bad_count")),
        ] {
            assert_eq!(read(values), expected, "{values:?}");
        }
    }

    #[test]
    fn a_block_holds_the_records_its_count_says() {
        for (body, claimed, expected) in [
            ("{\"a\":1}\n", 1, Ok(1)),
            ("{\"a\":1}\r\n{\"a\":2}\n", 2, Ok(2)),
            // Not JSON, and still a record of the block.
            ("{\"a\":1}\nnot json\n", 2, Ok(2)),
            ("{\"a\":1}\n", 2, Err("wrong_count")),
            ("{\"a\":1}\n{\"a\":2}\n", 1, Err("wrong_count")),
            ("{\"a\":1}\n\n{\"a\":2}\n", 2, Err("wrong_count")),
            ("{\"a\":1}\n  \n{\"a\":2}\n", 3, Err("wrong_count")),
            // As many lines with text in them as records, and one record on two.
            ("{\n\"a\":1}\n\n", 2, Err("wrong_count")),
            ("{\"a\":1}\n{\n\"a\":2\n}\n", 2, Err("wrong_count")),
            ("\n{\"a\":1}\n \n", 1, Ok(1)),
            ("{\n\n  \"a\": 1\n}\n", 1, Ok(1)),
            ("\n", 1, Err("wrong_count")),
            (" \n\r\n", 1, Err("wrong_count")),
            ("\n\n", 2, Err("wrong_count")),
            ("", 1, Err("cut_short")),
            ("{\"a\":1}", 1, Err("cut_short")),
            ("{\"a\":1}\n{\"a\":2", 2, Err("cut_short")),
            ("{\"a\":1}\n", 4, Err("too_many")),
        ] {
            let found = records(&Bytes::from(body), claimed, 3)
                .map(|records| records.len())
                .map_err(|e| e.label());
            assert_eq!(found, expected, "{claimed} in {body:?}");
        }
    }

    #[test]
    fn a_record_is_its_line_or_the_whole_body_by_itself() {
        for (body, claimed, first) in [
            (" {\"a\":1} \r\n", 1, "{\"a\":1}"),
            ("\n {\"a\":1}\n\n", 1, "{\"a\":1}"),
            (" {\"a\":1} \r\n{\"a\":2}\n", 2, "{\"a\":1}"),
            ("\n{\r\n\n  \"a\": 1\n} \n", 1, "\n{\r\n\n  \"a\": 1\n} "),
            (" not json \n", 1, " not json "),
            ("not json\n{\"a\":1}\n", 1, "not json\n{\"a\":1}"),
        ] {
            let found = records(&Bytes::from(body), claimed, 2).expect(body);
            assert_eq!(found[0], first, "{claimed} in {body:?}");
        }
    }
}
