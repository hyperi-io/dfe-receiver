// Project:   dfe-receiver
// File:      src/server/grpc/native.rs
// Purpose:   scalo's own gRPC protocol, beside Vector's on one port
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `scalo.transport.v1.Transport`, which another DFE receiver or any scalo app
//! sends with. scalo reads the protocol, and this stores the records.
//!
//! A record's key and headers aren't read, because the sender sets them.

use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::Response;
use bytes::Bytes;
use http::HeaderValue;
use scalo::http_server::{Refusal, Service as _, ServiceLimits};
use scalo::transport::InFlightBudget;
use scalo::transport::grpc::{RecordHandler, RecordRequest, RecordService};
use tonic::{Code, Status};
use tracing::debug;

use super::{OVERLOADED, TRANSPORT};
use crate::error::Error;
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::{Acks, PipelineState};
use crate::server::auth::principal_or_listener;
use crate::server::budget::{FIXED, send_bytes};
use crate::server::charged::{ReserveLayer, cap_here, take_here};
use crate::server::estimate;
use crate::tenancy::Ingest;

/// Stores what scalo's senders push.
struct Native {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
}

/// The routes of the protocol, for messages of at most `max_message_size` that
/// decode within `reserve`.
pub(super) fn routes(
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    acks: Acks,
    max_message_size: usize,
    reserve: ReserveLayer,
) -> axum::Router {
    let count = from_fn_with_state(Arc::clone(&metrics), count_refused);
    let handler = Native {
        pipeline,
        metrics,
        acks,
    };
    // The server's own limits cover the time a message takes and how many are read.
    let mut limits = ServiceLimits::default();
    limits.max_body_bytes = max_message_size;
    limits.body_timeout = None;
    limits.budget = InFlightBudget::from_source(Arc::new(reserve));
    let routes = Arc::new(RecordService::native(handler).with_limits(limits)).routes();
    routes.layer(count).layer(from_fn(gzip_alone))
}

/// Count a message scalo refuses before [`Native::take`] runs, which is the
/// only one answered with either code.
async fn count_refused(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    let response = next.run(request).await;
    let code = Status::from_header_map(response.headers()).map(|status| status.code());
    if code == Some(Code::Internal) {
        metrics.inc_parse_failure(TRANSPORT);
    }
    if matches!(code, Some(Code::Internal | Code::OutOfRange)) {
        metrics.inc_requests_total(TRANSPORT);
        metrics.inc_requests_error(TRANSPORT);
    }
    response
}

/// Answer an encoding the memory charge can't unpack as Vector's service does.
async fn gzip_alone(request: Request, next: Next) -> Response {
    let encoding = request.headers().get("grpc-encoding");
    if encoding.is_none_or(|name| name == "gzip" || name == "identity") {
        return next.run(request).await;
    }
    let status = Status::unimplemented("this port reads gzip or no compression");
    let mut response: Response = status.into_http();
    response.headers_mut().insert(
        "grpc-accept-encoding",
        HeaderValue::from_static("identity,gzip"),
    );
    response
}

impl Native {
    async fn store(&self, request: RecordRequest) -> Result<(), Refusal> {
        let bytes = usize::try_from(request.bytes).unwrap_or(usize::MAX);
        let needed = send_bytes(bytes, request.records.len()).saturating_add(FIXED);
        estimate::admit(needed, "gRPC batch", cap_here()).map_err(|e| self.refused(&e))?;
        self.metrics.add_bytes_received(TRANSPORT, request.bytes);

        // As on `/ingest`, a bad record beside good ones is dead-lettered.
        let principal = principal_or_listener(request.extensions.get(), TRANSPORT);
        let ingest = Ingest::sent(principal).with_one_answer();
        let deadline = request.sender_deadline;
        let payloads: Vec<Bytes> = request.records.into_iter().map(|r| r.payload).collect();
        let reserved = take_here(&self.pipeline);
        let outcome = self
            .pipeline
            .process_reserved(reserved, payloads, &self.acks, deadline, &ingest)
            .await;
        self.metrics
            .add_records_dropped(TRANSPORT, DropReason::Rejected, outcome.dropped as u64);
        match outcome.into_error() {
            None => Ok(()),
            Some(e) => Err(self.refused(&e)),
        }
    }

    /// What the sender of a batch that failed with `e` is told.
    fn refused(&self, e: &Error) -> Refusal {
        debug!(transport = TRANSPORT, error = %e, "gRPC batch refused");
        if e.is_retryable() {
            self.metrics.record_backpressure();
            Refusal::busy(OVERLOADED)
        } else {
            Refusal::invalid(e.public_message())
        }
    }
}

impl RecordHandler for Native {
    async fn take(&self, request: RecordRequest) -> Result<(), Refusal> {
        self.metrics.inc_requests_total(TRANSPORT);
        let start = Instant::now();
        let stored = self.store(request).await;
        self.metrics
            .record_request_duration(TRANSPORT, start.elapsed().as_secs_f64());
        match &stored {
            Ok(()) => self.metrics.inc_requests_success(TRANSPORT),
            Err(_) => self.metrics.inc_requests_error(TRANSPORT),
        }
        stored
    }

    fn is_ready(&self) -> bool {
        self.pipeline.is_healthy()
    }
}
