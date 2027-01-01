// Project:   dfe-receiver
// File:      src/pipeline/site.rs
// Purpose:   Putting a site's records and dead letters in its queue
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! On a site, one store on disk covers all of a request: its stamped records
//! and its dead letters. Central picks each record's topic. A record of another
//! site goes in as it came, with two headers that say whose it is.

use bytes::Bytes;
use scalo::transport::ack::Ticket;
use scalo::transport::{DeliveryStatus, PayloadFormat, Record, RecordMeta};
use sonic_rs::{JsonValueTrait, get_from_slice};

use super::relayed::Object;
use super::{BatchOutcome, Dispatch, PipelineState, Target, now_millis};
use crate::buffer::Disposal;
use crate::buffer::rejects::{Keep, Refusal};
use crate::error::{Error, Result};
use crate::relay::block::{HOPS_HEADER, SITE_HEADER};
use crate::relay::origin::Origin;
use crate::relay::outbound::{Outbound, dead_letter};
use crate::relay::site::{Fault, MAX_RECORD};
use crate::routing::{self, Judged, Routed, SOURCE_FIELD};
use crate::tenancy::Ingest;
use crate::validation::depth::{MAX_PARSE_DEPTH, json_depth_within};

/// What a request stores.
#[derive(Default)]
pub(super) struct Pending {
    records: Vec<Record>,
    /// How many of `records` are dead letters.
    letters: usize,
    /// The labels of each record refused once it was stamped, by its index.
    refused: Vec<(usize, Labels)>,
    /// The last record `dlq_on_invalid: false` keeps out of the dead letters.
    declined: Option<usize>,
}

impl Pending {
    pub(super) fn decline(&mut self, record: usize) {
        self.declined = Some(record);
    }

    fn add_letter(&mut self, raw: &Bytes, reason: &str, labels: &Labels) {
        self.records.push(labels.letter(raw, reason));
        self.letters += 1;
    }

    /// Add `record` of the site `name`, which `hops` receivers have passed on,
    /// this one included.
    fn add_passed_on(&mut self, mut record: Record, name: &str, hops: u64) {
        record.headers = vec![
            (SITE_HEADER.into(), Bytes::copy_from_slice(name.as_bytes())),
            (HOPS_HEADER.into(), Bytes::from(hops.to_string())),
        ];
        self.records.push(record);
    }
}

/// The org and source a dead letter names, each where the site knows it.
#[derive(Default)]
struct Labels {
    org: Option<String>,
    source: Option<String>,
}

impl Labels {
    /// For a record that wasn't stamped: the org where its sender has only one,
    /// and the source where its listener picked it.
    fn of_sender(target: Target<'_>, ingest: &Ingest, dispatch: &Dispatch<'_>) -> Self {
        let source = match target {
            Target::Topic { source, .. } => Some(source.to_string()),
            Target::Routed | Target::Filtered(_) => None,
        };
        let org = only_org(ingest, &dispatch.routes.router);
        Self { org, source }
    }

    fn of_stamped(org: &str, stamped: &[u8]) -> Self {
        let source = get_from_slice(stamped, [SOURCE_FIELD].as_slice()).ok();
        Self {
            org: Some(org.to_string()),
            source: source.and_then(|source| source.as_str().map(str::to_string)),
        }
    }

    /// `raw` as a dead letter, with no `_org_id` its sender wrote.
    fn letter(&self, raw: &Bytes, reason: &str) -> Record {
        let is_readable =
            std::str::from_utf8(raw).is_ok() && json_depth_within(raw, MAX_PARSE_DEPTH);
        let stripped = is_readable
            .then(|| routing::strip_org_id(raw.clone()).ok())
            .flatten();
        let raw = stripped.as_ref().unwrap_or(raw);
        dead_letter(raw, reason, self.org.as_deref(), self.source.as_deref())
    }
}

/// The org of every record of `ingest`, where it can write only one.
fn only_org(ingest: &Ingest, router: &routing::Router) -> Option<String> {
    let binding = router.binding(ingest);
    (binding.orgs().len() == 1).then(|| binding.default_org().to_string())
}

/// Write the org, source and receive time in a valid record. Returns it with
/// its org.
fn stamp<'a: 'b, 'b>(
    payload: Bytes,
    target: Target<'_>,
    ingest: &'b Ingest,
    dispatch: &mut Dispatch<'a>,
) -> Result<(Bytes, &'b str)> {
    let router = &dispatch.routes.router;
    let tally = &mut dispatch.tally;
    if let Target::Topic { source, .. } = target {
        return router.stamp_for_topic(payload, ingest, source, now_millis(), tally);
    }
    let Routed { payload, org, .. } = router.route(payload, ingest, now_millis(), tally)?;
    Ok((payload, org))
}

/// Stamp a valid record and add it to what `dispatch` stores. Returns it as
/// stamped, or `None` where it goes in as a dead letter.
///
/// A `_dead_letter` its sender wrote is parked. One over [`MAX_RECORD`] becomes a dead letter, except where one answer
/// covers the request.
///
/// # Errors
///
/// [`Error::Rejected`] for a record over the limit of a request with one
/// answer, and [`Error::Validation`] for one that can't be stamped.
pub(super) fn add_record(
    payload: Bytes,
    target: Target<'_>,
    ingest: &Ingest,
    dispatch: &mut Dispatch<'_>,
) -> Result<Option<Bytes>> {
    let decoded = payload.len() as u64;
    let payload = routing::park_dead_letter(payload)?;
    let (stamped, org) = stamp(payload, target, ingest, dispatch)?;
    let bytes = stamped.len();
    if bytes <= MAX_RECORD {
        dispatch.site.records.push(json_record(stamped.clone()));
        dispatch.count_usage(org, decoded);
        return Ok(Some(stamped));
    }
    let reason = format!("{bytes} bytes is over the limit of {MAX_RECORD} for one record");
    let labels = Labels::of_stamped(org, &stamped);
    if ingest.has_one_answer() {
        dispatch.site.refused.push((dispatch.record, labels));
        return Err(Error::Rejected(reason));
    }
    dispatch.site.add_letter(&stamped, &reason, &labels);
    Ok(None)
}

/// Add a record refused for good as `e` to what `dispatch` stores, as a dead
/// letter, where its protocol can't tell the sender.
///
/// # Errors
///
/// `e`, where the sender hears it, can send the record again, or the operator
/// wants no dead letter of it.
pub(super) fn settle_refusal(
    e: Error,
    payload: &Bytes,
    target: Target<'_>,
    ingest: &Ingest,
    dispatch: &mut Dispatch<'_>,
) -> Result<()> {
    let is_declined = dispatch.site.declined == Some(dispatch.record);
    if ingest.hears_refusals() || e.is_retryable() || is_declined {
        return Err(e);
    }
    let labels = Labels::of_sender(target, ingest, dispatch);
    let refusal = Refusal::new(dispatch.record, &e);
    dispatch.site.add_letter(payload, &refusal.reason, &labels);
    Ok(())
}

fn json_record(payload: Bytes) -> Record {
    Record {
        payload,
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

/// Add `payload`, a record of another site, to what `dispatch` stores, or a dead
/// letter of that site's in its place. `object` is `None` where it's no JSON
/// object. Returns whether it goes on as a record.
///
/// A dead letter that has been round a loop is dropped, as every way on leads
/// back here.
pub(super) fn add_relayed(
    payload: &Bytes,
    object: Option<&Object>,
    origin: &Origin<'_>,
    dispatch: &mut Dispatch<'_>,
) -> bool {
    let plain = |fault: Fault| (fault, fault.reason());
    let judged = match (object, origin.fault) {
        (None, _) => Err(plain(Fault::Invalid)),
        (Some(_), Some(fault)) => Err(plain(fault)),
        (Some(Object { refusal }), None) => {
            match (routing::judged(payload, origin.site), refusal) {
                (Ok(Judged::Record { .. }), Some(reason)) => Err((Fault::Invalid, reason.as_str())),
                (judged, _) => judged.map_err(plain),
            }
        }
    };
    let hops = origin.hops.saturating_add(1);
    let (fault, reason) = match judged {
        Ok(judged) => {
            let passed_on = json_record(payload.clone());
            dispatch.site.add_passed_on(passed_on, origin.name, hops);
            return match judged {
                Judged::Record { org, .. } => {
                    dispatch.count_usage(org, payload.len() as u64);
                    true
                }
                Judged::Letter(_) => {
                    dispatch.tallies.letter(dispatch.record);
                    false
                }
            };
        }
        Err(refused) => refused,
    };
    let is_letter = object.is_some() && routing::is_letter(payload);
    if is_letter && fault == Fault::Loop {
        dispatch.tallies.fault(dispatch.record, Fault::LoopEnded);
        tracing::error!(site = %origin.name, hops = origin.hops, "Dropped a dead letter that came back round a loop of receivers: check where the relay endpoint of each one points");
        return false;
    }
    dispatch.tallies.fault(dispatch.record, fault);
    // A new letter gets a count of its own, so it can go as far as a record.
    let hops = if is_letter { hops } else { 1 };
    let letter = dead_letter(payload, reason, None, None);
    dispatch.site.add_passed_on(letter, origin.name, hops);
    dispatch.site.letters += 1;
    false
}

/// Add a record that is dead-lettered for `reason` to what `dispatch` stores.
pub(super) fn add_dead_letter(
    payload: &Bytes,
    reason: &str,
    target: Target<'_>,
    ingest: &Ingest,
    dispatch: &mut Dispatch<'_>,
) {
    // A filter picks records before anything has checked that they're JSON.
    let stamped = match target {
        Target::Filtered(_) => None,
        Target::Routed | Target::Topic { .. } => {
            stamp(payload.clone(), target, ingest, dispatch).ok()
        }
    };
    let labels = match stamped {
        Some((stamped, org)) => Labels::of_stamped(org, &stamped),
        None => Labels::of_sender(target, ingest, dispatch),
    };
    dispatch.site.add_letter(payload, reason, &labels);
}

/// Add the refused records of a request with one answer to what `dispatch`
/// stores, in the order they came, once others in it are taken. With none taken
/// the refusal stands.
pub(super) fn add_refused(
    payloads: &[Bytes],
    target: Target<'_>,
    ingest: &Ingest,
    dispatch: &mut Dispatch<'_>,
    outcome: &mut BatchOutcome,
) {
    // With none taken the sender hears it, unless its source keeps the records.
    let stands = outcome.accepted == 0 && dispatch.keep != Keep::Held;
    if dispatch.refused.is_empty() || stands || outcome.unavailable.is_some() {
        return;
    }
    let of_sender = Labels::of_sender(target, ingest, dispatch);
    let of_stamped = std::mem::take(&mut dispatch.site.refused);
    let mut refused = std::mem::take(&mut dispatch.refused).into_iter().peekable();
    let site = &mut dispatch.site;
    // Each record of the request is in one of the two, in the order it came.
    let mut taken = std::mem::take(&mut site.records).into_iter();
    for (record, payload) in payloads.iter().enumerate() {
        let Some(refusal) = refused.next_if(|refusal| refusal.record() == record) else {
            site.records.extend(taken.next());
            continue;
        };
        let labels = of_stamped
            .iter()
            .find(|(index, _)| *index == record)
            .map_or(&of_sender, |(_, labels)| labels);
        site.add_letter(payload, &refusal.reason, labels);
    }
    outcome.first_rejection = None;
}

impl PipelineState {
    /// Store what `dispatch` holds, in one call.
    ///
    /// # Errors
    ///
    /// [`Error::Buffer`] when it isn't stored. Some of it may be, so a request
    /// sent again can arrive twice.
    pub(super) async fn store(
        &self,
        outbound: &Outbound,
        dispatch: &mut Dispatch<'_>,
    ) -> Result<()> {
        let pending = std::mem::take(&mut dispatch.site);
        if pending.records.is_empty() {
            return Ok(());
        }
        let piece = dispatch.ticket.map(Ticket::piece);
        // Each record was measured before it was added, so only the queue can fail.
        outbound
            .store(&pending.records)
            .await
            .map_err(|e| Error::Buffer(format!("relay queue: {e}")))?;
        if let Some(piece) = piece {
            piece.report(DeliveryStatus::Delivered);
        }
        self.count_letters(pending.letters);
        Ok(())
    }

    /// Store `payload` of `ingest` as a dead letter by itself.
    pub(super) async fn store_aside(
        &self,
        outbound: &Outbound,
        payload: Vec<u8>,
        reason: &str,
        ingest: &Ingest,
    ) -> Disposal {
        let labels = Labels {
            org: only_org(ingest, &self.routes().router),
            source: None,
        };
        let letter = labels.letter(&payload.into(), reason);
        if outbound.store(&[letter]).await.is_err() {
            return Disposal::Refused;
        }
        self.count_letters(1);
        Disposal::DeadLettered
    }

    fn count_letters(&self, letters: usize) {
        if let Some(metrics) = &self.metrics {
            for _ in 0..letters {
                metrics.inc_messages_dlq();
            }
        }
    }
}

#[cfg(test)]
mod tests;
