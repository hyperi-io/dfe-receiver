// Project:   dfe-receiver
// File:      src/server/otlp/budget.rs
// Purpose:   The memory an OTLP export takes, before it is decoded
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What an OTLP export takes in memory, as [`crate::server::budget`] walks it.
//!
//! [`budget::BudgetCodec`] runs the walk on the gRPC listener, [`admit`] on
//! OTLP/HTTP.

use super::pb;
use crate::error::Result;
use crate::server::budget::{self, Budgeted, Field, Shape};
use pb::common::v1::{AnyValue, KeyValue};
use pb::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use pb::metrics::v1::{
    Exemplar, ExponentialHistogramDataPoint, HistogramDataPoint, Metric, NumberDataPoint,
    ResourceMetrics, ScopeMetrics, SummaryDataPoint, summary_data_point::ValueAtQuantile,
};
use pb::trace::v1::{ResourceSpans, ScopeSpans, Span, span};

static EMPTY: Shape = Shape::unwritten(&[]);
static KEY_VALUE: Shape = Shape::entry(&[Field::one(2, &ANY_VALUE)]);
static ANY_VALUE: Shape = Shape::value(
    1,
    1,
    &[
        Field::one(5, &ARRAY_VALUE),
        Field::one(6, &KEY_VALUE_LIST),
        Field::hex(7),
    ],
);
static ARRAY_VALUE: Shape = Shape::value(4, 0, &[Field::many::<AnyValue>(1, &ANY_VALUE)]).as_text();
static KEY_VALUE_LIST: Shape =
    Shape::value(4, 0, &[Field::many::<KeyValue>(1, &KEY_VALUE)]).as_text();
// HyperDX rows carry the service name in `ServiceName` as well.
static RESOURCE: Shape =
    Shape::shared(&[Field::many::<KeyValue>(1, &KEY_VALUE)]).column("service.name");
static SCOPE: Shape = Shape::shared(&[Field::many::<KeyValue>(3, &KEY_VALUE)]);

static LOG_RECORD: Shape = Shape::record(
    400,
    16,
    &[
        Field::one(5, &ANY_VALUE),
        Field::many::<KeyValue>(6, &KEY_VALUE),
        Field::hex(9),
        Field::hex(10),
    ],
);
static SCOPE_LOGS: Shape = Shape::group(&[
    Field::one(1, &SCOPE),
    Field::many::<LogRecord>(2, &LOG_RECORD),
]);
static RESOURCE_LOGS: Shape = Shape::group(&[
    Field::one(1, &RESOURCE),
    Field::many::<ScopeLogs>(2, &SCOPE_LOGS),
]);
static LOGS: Shape = Shape::group(&[Field::many::<ResourceLogs>(1, &RESOURCE_LOGS)]);

// Its values are built as an object and then copied into a list a column.
static SPAN_EVENT: Shape = Shape::value(64, 8, &[Field::many::<KeyValue>(3, &KEY_VALUE)]);
static SPAN_LINK: Shape = Shape::value(
    32,
    10,
    &[
        Field::hex(1),
        Field::hex(2),
        Field::many::<KeyValue>(4, &KEY_VALUE),
    ],
);
static STATUS: Shape = Shape::value(0, 0, &[]);
static SPAN: Shape = Shape::record(
    640,
    28,
    &[
        Field::hex(1),
        Field::hex(2),
        Field::hex(4),
        Field::many::<KeyValue>(9, &KEY_VALUE),
        Field::many::<span::Event>(11, &SPAN_EVENT),
        Field::many::<span::Link>(13, &SPAN_LINK),
        Field::one(15, &STATUS),
    ],
);
static SCOPE_SPANS: Shape = Shape::group(&[Field::one(1, &SCOPE), Field::many::<Span>(2, &SPAN)]);
static RESOURCE_SPANS: Shape = Shape::group(&[
    Field::one(1, &RESOURCE),
    Field::many::<ScopeSpans>(2, &SCOPE_SPANS),
]);
static TRACES: Shape = Shape::group(&[Field::many::<ResourceSpans>(1, &RESOURCE_SPANS)]);

static EXEMPLAR: Shape = Shape::value(
    128,
    10,
    &[
        Field::hex(4),
        Field::hex(5),
        Field::many::<KeyValue>(7, &KEY_VALUE),
    ],
);
static NUMBER_POINT: Shape = Shape::record(
    512,
    28,
    &[
        Field::many::<Exemplar>(5, &EXEMPLAR),
        Field::many::<KeyValue>(7, &KEY_VALUE),
    ],
);
static HISTOGRAM_POINT: Shape = Shape::record(
    640,
    32,
    &[
        Field::fixed64s(6),
        Field::fixed64s(7),
        Field::many::<Exemplar>(8, &EXEMPLAR),
        Field::many::<KeyValue>(9, &KEY_VALUE),
    ],
);
static BUCKETS: Shape = Shape::value(0, 0, &[Field::varints(2)]);
static EXPONENTIAL_POINT: Shape = Shape::record(
    800,
    36,
    &[
        Field::many::<KeyValue>(1, &KEY_VALUE),
        Field::one(8, &BUCKETS),
        Field::one(9, &BUCKETS),
        Field::many::<Exemplar>(11, &EXEMPLAR),
    ],
);
static QUANTILE: Shape = Shape::value(32, 4, &[]);
static SUMMARY_POINT: Shape = Shape::record(
    512,
    28,
    &[
        Field::many::<ValueAtQuantile>(6, &QUANTILE),
        Field::many::<KeyValue>(7, &KEY_VALUE),
    ],
);
static NUMBER_POINTS: Shape = Shape::group(&[Field::many::<NumberDataPoint>(1, &NUMBER_POINT)]);
static HISTOGRAM_POINTS: Shape =
    Shape::group(&[Field::many::<HistogramDataPoint>(1, &HISTOGRAM_POINT)]);
static EXPONENTIAL_POINTS: Shape = Shape::group(&[Field::many::<ExponentialHistogramDataPoint>(
    1,
    &EXPONENTIAL_POINT,
)]);
static SUMMARY_POINTS: Shape = Shape::group(&[Field::many::<SummaryDataPoint>(1, &SUMMARY_POINT)]);
static METADATA: Shape = Shape::unwritten(&[Field::one(2, &ANY_VALUE)]);
// Its name, description and unit are copied into every data point.
static METRIC: Shape = Shape::copying(&[
    Field::one(5, &NUMBER_POINTS),
    Field::one(7, &NUMBER_POINTS),
    Field::one(9, &HISTOGRAM_POINTS),
    Field::one(10, &EXPONENTIAL_POINTS),
    Field::one(11, &SUMMARY_POINTS),
    Field::many::<KeyValue>(12, &METADATA),
]);
// Each level's schema URL is copied into every data point.
static SCOPE_METRICS: Shape =
    Shape::copying(&[Field::one(1, &SCOPE), Field::many::<Metric>(2, &METRIC)]);
static RESOURCE_METRICS: Shape = Shape::copying(&[
    Field::one(1, &RESOURCE),
    Field::many::<ScopeMetrics>(2, &SCOPE_METRICS),
]);
static METRICS: Shape = Shape::group(&[Field::many::<ResourceMetrics>(1, &RESOURCE_METRICS)]);

impl Budgeted for pb::collector::logs::v1::ExportLogsServiceRequest {
    const WHAT: &'static str = "OTLP export";
    fn shape() -> &'static Shape {
        &LOGS
    }
}

impl Budgeted for pb::collector::trace::v1::ExportTraceServiceRequest {
    const WHAT: &'static str = "OTLP export";
    fn shape() -> &'static Shape {
        &TRACES
    }
}

impl Budgeted for pb::collector::metrics::v1::ExportMetricsServiceRequest {
    const WHAT: &'static str = "OTLP export";
    fn shape() -> &'static Shape {
        &METRICS
    }
}

// The generated client decodes the responses through the same codec.
impl Budgeted for pb::collector::logs::v1::ExportLogsServiceResponse {
    const WHAT: &'static str = "OTLP export";
    fn shape() -> &'static Shape {
        &EMPTY
    }
}

impl Budgeted for pb::collector::trace::v1::ExportTraceServiceResponse {
    const WHAT: &'static str = "OTLP export";
    fn shape() -> &'static Shape {
        &EMPTY
    }
}

impl Budgeted for pb::collector::metrics::v1::ExportMetricsServiceResponse {
    const WHAT: &'static str = "OTLP export";
    fn shape() -> &'static Shape {
        &EMPTY
    }
}

/// The memory an export takes, refused past `cap` bytes.
///
/// # Errors
///
/// [`crate::error::Error::Validation`] naming what the export is over.
pub fn admit<T: Budgeted>(body: &[u8], cap: usize) -> Result<usize> {
    budget::admit(body, T::shape(), T::WHAT, cap)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use prost::Message;
    use prost::encoding::WireType;

    use super::*;
    use crate::pipeline::reserve::DEFAULT_CAP;
    use crate::server::budget::MAX_RECORDS;
    use pb::collector::logs::v1::ExportLogsServiceRequest;
    use pb::collector::metrics::v1::ExportMetricsServiceRequest;
    use pb::collector::trace::v1::ExportTraceServiceRequest;

    fn field(tag: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        prost::encoding::encode_key(tag, WireType::LengthDelimited, &mut out);
        prost::encoding::encode_varint(payload.len() as u64, &mut out);
        out.extend_from_slice(payload);
        out
    }

    /// `count` copies of the empty message at field `tag`.
    fn empties(tag: u32, count: usize) -> Vec<u8> {
        field(tag, &[]).repeat(count)
    }

    /// A logs export whose one scope holds `records`.
    fn logs(records: &[u8]) -> Vec<u8> {
        field(1, &field(2, records))
    }

    type Admit = fn(&[u8], usize) -> Result<usize>;

    /// Each OTLP layout past the memory cap or the record limit, and prost
    /// decoding what the walk admits.
    #[test]
    fn an_export_over_budget_is_refused_before_it_decodes() {
        const MANY: usize = 1_000_000;
        let logs_admit: Admit = admit::<ExportLogsServiceRequest>;
        let metrics_admit: Admit = admit::<ExportMetricsServiceRequest>;
        let traces_admit: Admit = admit::<ExportTraceServiceRequest>;
        let nested = field(2, &field(5, &field(5, &empties(1, MANY))));
        let spans = |spans: &[u8]| field(1, &field(2, spans));
        // Data points of one kind: field 5 a gauge, 11 a summary.
        let points =
            |kind: u32, points: &[u8]| field(1, &field(2, &field(2, &field(kind, points))));
        // One 1 MiB schema URL over 128 data points, at either level above them.
        let url = field(3, &vec![b'x'; 1 << 20]);
        let gauges = field(2, &field(5, &empties(1, 128)));
        let resource_url = field(1, &[url.clone(), field(2, &gauges)].concat());
        let scope_url = field(1, &field(2, &[url, gauges].concat()));
        // The same megabyte as a metric's description or unit.
        let metric_text = |tag: u32| {
            let text = field(tag, &vec![b'x'; 1 << 20]);
            let metric = [text, field(5, &empties(1, 128))].concat();
            field(1, &field(2, &field(2, &metric)))
        };
        // 80 MiB of copies under any key but the one written twice.
        let named = |key: &str| {
            let value = field(2, &field(1, &vec![b'x'; 80 << 20 >> 5]));
            let entry = field(1, &[field(1, key.as_bytes()), value].concat());
            field(1, &[field(1, &entry), field(2, &empties(2, 32))].concat())
        };
        let over = Some("server.max_request_memory");
        let cases: [(&str, Vec<u8>, Admit, Option<&str>); 16] = [
            (
                "a service name written twice",
                named("service.name"),
                logs_admit,
                over,
            ),
            (
                "the same text under another key",
                named("service.host"),
                logs_admit,
                None,
            ),
            ("a resource schema url", resource_url, metrics_admit, over),
            ("a scope schema url", scope_url, metrics_admit, over),
            ("a metric name", metric_text(1), metrics_admit, over),
            ("a description", metric_text(2), metrics_admit, over),
            ("a unit", metric_text(3), metrics_admit, over),
            (
                "records at the limit",
                logs(&empties(2, MAX_RECORDS)),
                logs_admit,
                None,
            ),
            (
                "records past the limit",
                logs(&empties(2, MAX_RECORDS + 1)),
                logs_admit,
                Some("records"),
            ),
            (
                "one record of many attributes",
                logs(&field(2, &empties(6, MANY))),
                logs_admit,
                over,
            ),
            (
                "one body of many nested values",
                logs(&nested),
                logs_admit,
                over,
            ),
            (
                "spans past the limit",
                spans(&empties(2, MAX_RECORDS + 1)),
                traces_admit,
                Some("records"),
            ),
            (
                "one span of many links",
                spans(&field(2, &empties(13, MANY))),
                traces_admit,
                over,
            ),
            (
                "data points past the limit",
                points(5, &empties(1, MAX_RECORDS + 1)),
                metrics_admit,
                Some("records"),
            ),
            (
                "one summary of many quantiles",
                points(11, &field(1, &empties(6, MANY))),
                metrics_admit,
                over,
            ),
            ("empty", Vec::new(), logs_admit, None),
        ];
        for (name, body, admit, refused) in cases {
            match (admit(&body, DEFAULT_CAP), refused) {
                (Ok(_), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (got, want) => panic!("{name}: got {got:?}, want refusal {want:?}"),
            }
        }

        let admitted =
            ExportLogsServiceRequest::decode(&logs(&empties(2, MAX_RECORDS))[..]).unwrap();
        assert_eq!(
            admitted.resource_logs[0].scope_logs[0].log_records.len(),
            MAX_RECORDS
        );
    }
}
