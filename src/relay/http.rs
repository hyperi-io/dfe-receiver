// Project:   dfe-receiver
// File:      src/relay/http.rs
// Purpose:   A relay's block over POST /ingest
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A relay's block over `POST /ingest`: NDJSON, one record a line.

use std::sync::Arc;

use axum::Json;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde_json::json;

use crate::error::{Error, Result};
use crate::relay::block::{self, BROKEN_BODY, Block, RECORDS_HEADER, Refused, STORED_HEADER};
use crate::relay::metrics;
use crate::server::charged::{hold_parsed, take_here};
use crate::server::content_encoding::{self, Unread};
use crate::server::estimate;
use crate::server::http::{HttpState, MAX_BATCH_EVENTS};
use crate::tenancy::{Listener, Principal};

const TRANSPORT: &str = Listener::Http.label();

/// Store the block in `body` and answer with the number stored. No other
/// answer carries [`STORED_HEADER`].
pub(crate) async fn ingest(
    state: &HttpState,
    principal: &Principal,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let start = std::time::Instant::now();
    let site = match block::site_of(&state.pipeline, principal) {
        Ok(site) => site,
        Err(refused) => {
            state.metrics.inc_requests_error(TRANSPORT);
            return Ok(answer(StatusCode::BAD_REQUEST, &refused));
        }
    };
    let result = store(state, site, headers, body).await;
    state
        .metrics
        .record_request_duration(TRANSPORT, start.elapsed().as_secs_f64());
    match result {
        Ok(stored) => {
            state.metrics.inc_requests_success(TRANSPORT);
            let header = (STORED_HEADER, HeaderValue::from(stored));
            Ok((StatusCode::OK, [header]).into_response())
        }
        Err(answer) => {
            state.metrics.inc_requests_error(TRANSPORT);
            answer
        }
    }
}

/// The number of records stored, or the answer to a block that isn't.
async fn store(
    state: &HttpState,
    site: &Arc<str>,
    headers: &HeaderMap,
    body: Bytes,
) -> std::result::Result<usize, Result<Response>> {
    let reached_ms = block::now_ms();
    let refused = |refused: Refused| {
        refused.count(site, &state.metrics);
        match refused {
            // Over what one request may take, as half the block may not be.
            Refused::Unstored(Error::Validation(why)) => Err(Error::TooLarge(why)),
            Refused::Unstored(e) | Refused::NoTopic(e) => Err(e),
            Refused::TooMany(_) | Refused::RecordTooLarge => {
                Err(Error::TooLarge(refused.to_string()))
            }
            // A relay halves a block on a 413, and holds its queue on a 400.
            Refused::WrongCount => Ok(answer(StatusCode::PAYLOAD_TOO_LARGE, &refused)),
            _ => Ok(answer(StatusCode::BAD_REQUEST, &refused)),
        }
    };
    let counts = headers.get_all(RECORDS_HEADER).iter();
    let claimed = block::claimed(counts.map(HeaderValue::as_bytes)).map_err(refused)?;
    let body = match content_encoding::decode_here(headers, body, state.max_body_size) {
        Ok(body) => body,
        Err(Unread::NoRoom(e)) => return Err(refused(e.into())),
        Err(Unread::Encoding(e)) => {
            e.count(&state.metrics, TRANSPORT);
            metrics::refused(site, BROKEN_BODY);
            let answer = Json(json!({ "error": e.to_string() }));
            return Err(Ok((e.status(), answer).into_response()));
        }
    };
    hold_parsed(&body, "relay block", estimate::batch_rows).map_err(|e| refused(e.into()))?;
    let records = block::records(&body, claimed, MAX_BATCH_EVENTS).map_err(refused)?;
    drop(body);
    let reserved = take_here(&state.pipeline);
    block::store(
        &state.pipeline,
        reserved,
        Block {
            records,
            claims: Vec::new(),
        },
        &state.acks,
        None,
        site,
        reached_ms,
    )
    .await
    .map_err(refused)
}

fn answer(status: StatusCode, refused: &Refused) -> Response {
    let answer = Json(json!({ "error": refused.to_string() }));
    (status, answer).into_response()
}
