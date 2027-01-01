// Project:   dfe-receiver
// File:      src/server/otlp/service.rs
// Purpose:   Take the OTLP exports scalo decodes into the pipeline
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What happens to an export between scalo's OTLP service and the pipeline.
//!
//! [`router`] serves scalo's routes with [`count`] around each request, inside
//! the port's own auth. [`Exports`] is the one place a request's [`Principal`]
//! is known and its records are taken.

use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::Response;
use bytes::Bytes;
use scalo::transport::InFlightBudget;
use scalo::transport::otlp::{
    OtlpAnswer, OtlpExport, OtlpHandler, OtlpListenConfig, OtlpRequest, OtlpService,
};
use tokio::time::Instant;
use tokio_stream::StreamExt;
use tonic::Code;
use tracing::debug;

use super::convert::{self, OtlpMode};
use super::{TRANSPORT, estimate};
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::pipeline::{Acks, BatchOutcome, PipelineState};
use crate::relay::block::{BROKEN_BODY, NOT_STORED};
use crate::relay::{self, block};
use crate::server::auth::principal_or_listener;
use crate::server::budget::MAX_RECORDS;
use crate::server::charged::{ReserveLayer, take_here};
use crate::tenancy::{Ingest, Principal};

tokio::task_local! {
    /// Who sent the request on this task.
    static SENDER: RefCell<Option<Principal>>;
    /// Whether the request on this task was counted by what became of it.
    static SETTLED: Cell<bool>;
}

/// Run `request` with its sender known to [`take_sender`].
async fn with_sender<F: Future>(sender: Principal, request: F) -> F::Output {
    SENDER.scope(RefCell::new(Some(sender)), request).await
}

/// Who sent the request on this task, else the listener.
fn take_sender() -> Principal {
    let sender = SENDER.try_with(RefCell::take).ok().flatten();
    principal_or_listener(sender.as_ref(), TRANSPORT)
}

/// Converts each export and sends its records on.
pub(super) struct Exports {
    pub(super) pipeline: Arc<PipelineState>,
    pub(super) metrics: Arc<Metrics>,
    pub(super) mode: OtlpMode,
    pub(super) acks: Acks,
    /// The hold on a relay's block, which waits as long as the listener may.
    pub(super) block_acks: Acks,
    /// How long a sender is told to wait before it retries an export that
    /// wasn't taken.
    pub(super) retry_after: Option<Duration>,
}

impl Exports {
    /// Count an export of `records` by its `outcome`, and answer it.
    ///
    /// A sender must not retry an export answered as partly taken, so one
    /// record that may yet be taken makes the whole export retryable.
    fn settle(&self, records: usize, outcome: BatchOutcome) -> OtlpAnswer {
        // Debug, not warn: the pipeline logs the pressure edge once, and a line
        // per refused export would flood the log for as long as it lasts.
        if let Some(e) = outcome.unavailable {
            debug!(
                records,
                accepted = outcome.accepted,
                error = %e,
                "OTLP export not fully taken; answering retryable"
            );
            self.metrics.inc_requests_error(TRANSPORT);
            self.metrics.record_backpressure();
            return OtlpAnswer::busy(self.retry_after);
        }
        let Some(e) = outcome.first_rejection else {
            self.metrics.inc_requests_success(TRANSPORT);
            return OtlpAnswer::stored();
        };
        self.metrics.inc_requests_error(TRANSPORT);
        if outcome.accepted == 0 {
            return OtlpAnswer::refused(e.public_message());
        }
        OtlpAnswer::partial(outcome.rejected, e.public_message())
    }
}

/// What a request on one port is counted and charged through.
#[derive(Clone)]
struct Port {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    reserve: ReserveLayer,
}

/// The routes that hand `exports` its requests, each of at most `max_bytes` and
/// answered within `max_hold`.
///
/// # Errors
///
/// [`Error::Config`] for a limit scalo doesn't take.
pub(super) fn router(exports: Exports, max_bytes: usize, max_hold: Duration) -> Result<Router> {
    let metrics = Arc::clone(&exports.metrics);
    let pipeline = Arc::clone(&exports.pipeline);
    // The most a gRPC message can declare.
    let max_bytes = max_bytes.clamp(1, u32::MAX as usize);
    let reserve = ReserveLayer::new(
        Arc::clone(&pipeline),
        Arc::clone(&metrics),
        TRANSPORT,
        max_bytes,
    );
    let config = OtlpListenConfig {
        max_body_bytes: max_bytes,
        // Checked against the body limit. The byte source has the real total.
        max_in_flight_bytes: max_bytes.saturating_mul(2),
        // The port's own request timeout covers the body.
        body_timeout_ms: 0,
        ..OtlpListenConfig::default()
    };
    let service = OtlpService::builder(&config, exports)
        .map_err(|e| Error::Config(e.to_string()))?
        .budget(InFlightBudget::from_source(Arc::new(reserve.clone())))
        .max_hold(max_hold)
        .build();
    let port = Port {
        pipeline,
        metrics,
        reserve,
    };
    Ok(service
        .router()
        .route_layer(from_fn_with_state(port, count)))
}

/// Count a request, by its answer where [`Exports`] didn't settle it.
async fn count(State(port): State<Port>, request: Request, next: Next) -> Response {
    if request.method() != Method::POST {
        return next.run(request).await;
    }
    port.metrics.inc_requests_total(TRANSPORT);
    let mut request = request.map(|body| count_bytes(body, Arc::clone(&port.metrics)));
    let sender: Option<Principal> = request.extensions_mut().remove();
    let sender = principal_or_listener(sender.as_ref(), TRANSPORT);
    // Metrics are no block, so a refused export of them is no refused block.
    let is_metrics = ["/v1/metrics", "MetricsService/Export"]
        .iter()
        .any(|path| request.uri().path().ends_with(path));
    let answered = SETTLED.scope(Cell::new(false), async {
        let response = next.run(request).await;
        (response, SETTLED.with(Cell::get))
    });
    let answered = with_sender(sender.clone(), answered);
    let (response, settled) = port.reserve.scope(answered).await;
    if !settled {
        count_refusal(&port.metrics, &response);
        if !is_metrics && let Ok(site) = block::site_of(&port.pipeline, &sender) {
            let reason = if is_busy(&response) {
                NOT_STORED
            } else {
                BROKEN_BODY
            };
            relay::metrics::refused(site, reason);
        }
    }
    response
}

/// Count the bytes of `body` as sent, once it has all been read.
fn count_bytes(body: Body, metrics: Arc<Metrics>) -> Body {
    let read = Arc::new(AtomicU64::new(0));
    let so_far = Arc::clone(&read);
    let parts = body.into_data_stream().map(move |part| {
        part.inspect(|part| {
            so_far.fetch_add(part.len() as u64, Ordering::Relaxed);
        })
    });
    let whole = std::iter::once_with(move || {
        metrics.add_bytes_received(TRANSPORT, read.load(Ordering::Relaxed));
        Ok(Bytes::new())
    });
    Body::from_stream(parts.chain(tokio_stream::iter(whole)))
}

/// The gRPC status of `response`, where it has one.
fn grpc_code(response: &Response) -> Option<Code> {
    let status = response.headers().get("grpc-status")?;
    Some(Code::from_bytes(status.as_bytes()))
}

/// Whether `response` asks for the same request again.
fn is_busy(response: &Response) -> bool {
    matches!(
        (grpc_code(response), response.status()),
        (Some(Code::Unavailable), _) | (None, StatusCode::SERVICE_UNAVAILABLE)
    )
}

/// Count a request refused with `response` before its records were taken.
fn count_refusal(metrics: &Metrics, response: &Response) {
    metrics.inc_requests_error(TRANSPORT);
    match (grpc_code(response), response.status()) {
        _ if is_busy(response) => metrics.record_backpressure(),
        (Some(Code::Unimplemented), _) | (None, StatusCode::UNSUPPORTED_MEDIA_TYPE) => {
            metrics.inc_unsupported_encoding(TRANSPORT);
        }
        (Some(Code::InvalidArgument), _) | (None, StatusCode::BAD_REQUEST) => {
            metrics.inc_parse_failure(TRANSPORT);
        }
        _ => {}
    }
}

impl OtlpHandler for Exports {
    async fn receive(&self, mut request: OtlpRequest) -> OtlpAnswer {
        let sender = take_sender();
        let is_metrics = matches!(request.export, OtlpExport::Metrics(_));
        let is_over = is_metrics && request.export.len() > MAX_RECORDS;
        if !is_over && block::concerns(&self.pipeline, &sender, &request.headers) {
            let (pipeline, metrics, acks) = (&self.pipeline, &self.metrics, &self.block_acks);
            let answer = relay::otlp::receive(request, &sender, pipeline, metrics, acks).await;
            let _ = SETTLED.try_with(|settled| settled.set(true));
            return answer;
        }
        let ingest = Ingest::sent(sender);
        if request.export.len() > MAX_RECORDS {
            // The counter scalo keeps for the limits it holds an export to.
            metrics::counter!(
                "transport_message_too_large_total",
                "transport" => TRANSPORT,
                "reason" => "records"
            )
            .increment(1);
            let why = format!("the export carries more than {MAX_RECORDS} records");
            return OtlpAnswer::too_large(why);
        }
        let held = request.in_flight.bytes();
        let needed = estimate::request_bytes(&request.export, held, self.mode);
        if let Err(no_room) = request.reserve(needed.saturating_sub(held)) {
            return no_room;
        }
        let OtlpRequest {
            export, deadline, ..
        } = request;
        let converted = match &export {
            OtlpExport::Logs(logs) => convert::convert_logs(logs, self.mode),
            OtlpExport::Traces(traces) => convert::convert_traces(traces, self.mode),
            OtlpExport::Metrics(metrics) => convert::convert_metrics(metrics, self.mode),
            _ => return OtlpAnswer::refused("not logs, traces or metrics"),
        };
        // The decoded export isn't held through the send.
        drop(export);
        let payloads = match converted {
            Ok(payloads) => payloads,
            Err(e) => return OtlpAnswer::refused(e.public_message()),
        };

        let records = payloads.len();
        let reserved = take_here(&self.pipeline);
        // scalo answers for us at the deadline, so our hold ends before it.
        let left = deadline.saturating_duration_since(Instant::now());
        let outcome = self
            .pipeline
            .process_reserved(reserved, payloads, &self.acks, Some(left), &ingest)
            .await;
        let _ = SETTLED.try_with(|settled| settled.set(true));
        self.settle(records, outcome)
    }
}
