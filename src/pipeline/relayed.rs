// Project:   dfe-receiver
// File:      src/pipeline/relayed.rs
// Purpose:   Checking and sending a relay's records
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A relay's record: checked against its site, stamped and sent. A dead letter
//! of the site's own is kept for central's dead letters. On a receiver that is a
//! site too, both go in its queue as they came.

use bytes::Bytes;
use scalo::transport::ack::SinkConfirmation;

use super::{Dispatch, PipelineState, Sent, Wiring};
use crate::buffer::rejects::Refusal;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::relay::site::{Fault, Site};
use crate::routing::{Relayed, RouteResult};
use crate::tenancy::{Ingest, Principal};
use crate::validation::ValidationResult;
use crate::validation::depth::{self, MAX_PARSE_DEPTH};

/// The first destination a record can reach that does not confirm delivery.
///
/// # Errors
///
/// [`Error::Config`] when a destination names no transport.
pub(crate) fn unconfirmed_destination(config: &Config) -> Result<Option<String>> {
    let destinations = config.resolved_destinations();
    for name in destinations.referenced_names() {
        let wiring = Wiring::of(name, &destinations, config.loader.timeout_ms)?;
        if matches!(wiring.confirms(), SinkConfirmation::None) {
            return Ok(Some(name.to_owned()));
        }
    }
    Ok(None)
}

impl PipelineState {
    /// Whether `principal` is a relay's credential, as the config stands.
    #[must_use]
    pub fn is_relay(&self, principal: &Principal) -> bool {
        self.routes().router.site(principal).is_some()
    }

    /// Check, stamp and send one record of `site`'s block, which arrived at
    /// `reached_ms`. No rule runs: the record's own `_source` picks its topic
    /// and destinations. A dead letter of the site's own counts as taken, and
    /// is written with the block's refused records.
    pub(super) async fn process_relayed(
        &self,
        payload: Bytes,
        ingest: &Ingest,
        sender: &Site,
        reached_ms: u64,
        dispatch: &mut Dispatch<'_>,
    ) -> Result<()> {
        let routes = dispatch.routes;
        let origin = routes.router.origin(ingest, sender, dispatch.record);
        dispatch.tallies.add(origin.name);
        let object = self.read_relayed(&payload, dispatch);
        #[cfg(feature = "otlp")]
        if self.is_site() {
            if super::site::add_relayed(&payload, object.as_ref(), &origin, dispatch) {
                self.tap(payload).await;
            }
            return Ok(());
        }
        let Some(Object { refusal }) = object else {
            return Err(dispatch.fault(origin.name, Fault::Invalid));
        };
        if let Some(fault) = origin.fault {
            return Err(dispatch.fault(origin.name, fault));
        }
        let decoded = payload.len() as u64;
        let relayed = match (routes.router).route_relayed(&payload, origin.site, reached_ms) {
            Ok(Relayed::Letter { reason, payload }) => {
                dispatch.tallies.letter(dispatch.record);
                let reason = format!("site {}: {reason}", origin.name);
                let letter = Refusal::letter(dispatch.record, reason, payload);
                dispatch.refused.push(letter);
                return Ok(());
            }
            Ok(Relayed::Record(checked)) => match refusal {
                None => checked,
                Some(reason) => return Err(dispatch.refuse(origin.name, Fault::Invalid, &reason)),
            },
            Err(fault) => return Err(dispatch.fault(origin.name, fault)),
        };
        let RouteResult::Send {
            ref destinations,
            ref topic,
        } = relayed.route
        else {
            return Err(Error::Config("a relayed record has no destination".into()));
        };
        let sent = self
            .send_to_destinations(destinations, topic.as_deref(), &relayed.payload, dispatch)
            .await;
        match sent {
            Ok(Sent::Taken) => dispatch.count_usage(relayed.org, decoded),
            Ok(Sent::DeadLettered) => {
                dispatch.tallies.fault(dispatch.record, Fault::Destination);
            }
            Err(e) => {
                if !e.is_retryable() {
                    dispatch.tallies.fault(dispatch.record, Fault::Destination);
                }
                return Err(e);
            }
        }
        self.tap(relayed.payload).await;
        Ok(())
    }

    /// What `payload` is where it's a JSON object no deeper than this receiver
    /// reads.
    fn read_relayed(&self, payload: &Bytes, dispatch: &Dispatch<'_>) -> Option<Object> {
        depth::admit(payload, MAX_PARSE_DEPTH, self.metrics.as_deref()).ok()?;
        let refusal = match dispatch.routes.validator.validate(payload) {
            ValidationResult::Valid => None,
            // An object, so it can still be a dead letter, which has fields of its own.
            ValidationResult::Dlq(reason) | ValidationResult::Reject(reason) => Some(reason),
            ValidationResult::NotJson(_) | ValidationResult::NotObject(_) => return None,
        };
        Some(Object { refusal })
    }
}

/// A relay's record that is a JSON object.
#[derive(Debug)]
pub(super) struct Object {
    /// Why `validation` refuses it as a record.
    pub(super) refusal: Option<String>,
}

impl Dispatch<'_> {
    /// Count `fault` of `site`, and make the refusal that dead-letters its record.
    fn fault(&mut self, site: &str, fault: Fault) -> Error {
        self.refuse(site, fault, fault.reason())
    }

    /// As [`Self::fault`], where the dead letter says `reason`.
    fn refuse(&mut self, site: &str, fault: Fault, reason: &str) -> Error {
        self.tallies.fault(self.record, fault);
        Error::Validation(format!("site {site}: {reason}"))
    }
}
