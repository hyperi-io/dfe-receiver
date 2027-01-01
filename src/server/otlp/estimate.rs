// Project:   dfe-receiver
// File:      src/server/otlp/estimate.rs
// Purpose:   What converting a decoded OTLP export takes in memory
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What converting and sending a decoded OTLP export takes in memory.
//!
//! The numbers on each message are the most the converter writes for it in
//! either [`OtlpMode`], besides what its fields hold.

use scalo::transport::otlp::OtlpExport;

use super::convert::OtlpMode;
use super::pb;
use crate::server::budget::{
    FIXED, LONG_FLOAT, MEMBER, NUMBER, Rows, Written, float_len, send_bytes,
};
use pb::common::v1::any_value::Value;
use pb::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use pb::logs::v1::LogRecord;
use pb::metrics::v1::exponential_histogram_data_point::Buckets;
use pb::metrics::v1::metric::Data;
use pb::metrics::v1::{
    Exemplar, ExponentialHistogramDataPoint, HistogramDataPoint, Metric, NumberDataPoint,
    SummaryDataPoint,
};
use pb::resource::v1::Resource;
use pb::trace::v1::Span;
use pb::trace::v1::span::{Event, Link};

/// The attribute `HyperDX` rows also carry as a column of its own.
const COLUMN: &str = "service.name";

/// The most a request that holds `held` bytes with `export` decoded holds, in
/// all, until its records are sent as `mode` writes them.
#[must_use]
pub fn request_bytes(export: &OtlpExport, held: usize, mode: OtlpMode) -> usize {
    let rows = rows(export, mode);
    held.saturating_add(rows.converting())
        .max(send_bytes(rows.text, rows.count))
        .saturating_add(FIXED)
}

fn rows(export: &OtlpExport, mode: OtlpMode) -> Rows {
    let none = Written::default();
    let schema = |url: &str| match mode {
        OtlpMode::HyperDx => column(url),
        OtlpMode::Generic => none,
    };
    match export {
        OtlpExport::Logs(export) => {
            let resources = export.resource_logs.iter().map(|group| {
                let scopes = group.scope_logs.iter().map(|group| {
                    let shared = scope(group.scope.as_ref()).and(schema(&group.schema_url));
                    Rows::of(group.log_records.iter().map(log_record), shared)
                });
                let shared = resource(group.resource.as_ref()).and(schema(&group.schema_url));
                Rows::beneath(scopes, shared)
            });
            Rows::beneath(resources, none)
        }
        OtlpExport::Traces(export) => {
            let resources = export.resource_spans.iter().map(|group| {
                let scopes = group.scope_spans.iter().map(|group| {
                    let spans = group.spans.iter().map(span);
                    Rows::of(spans, scope(group.scope.as_ref()))
                });
                Rows::beneath(scopes, resource(group.resource.as_ref()))
            });
            Rows::beneath(resources, none)
        }
        OtlpExport::Metrics(export) => {
            let resources = export.resource_metrics.iter().map(|group| {
                let scopes = group.scope_metrics.iter().map(|group| {
                    let shared = scope(group.scope.as_ref()).and(schema(&group.schema_url));
                    Rows::beneath(group.metrics.iter().map(metric), shared)
                });
                let shared = resource(group.resource.as_ref()).and(schema(&group.schema_url));
                Rows::beneath(scopes, shared)
            });
            Rows::beneath(resources, none)
        }
        // Refused before it's converted.
        _ => Rows::default(),
    }
}

/// A string copied into every record beneath the message that holds it.
fn column(text: &str) -> Written {
    if text.is_empty() {
        return Written::default();
    }
    Written::new(MEMBER, 1).and(string(text))
}

fn string(text: &str) -> Written {
    Written::string(text.as_bytes(), false)
}

fn hex(id: &[u8]) -> Written {
    Written {
        text: 2 * id.len(),
        tree: 2 * id.len(),
    }
}

/// `as_text` is whether it sits in a value written as text.
fn entry(entry: &KeyValue, as_text: bool) -> Written {
    let value = entry.value.as_ref();
    Written::new(MEMBER, 1)
        .quoted(as_text)
        .and(Written::string(entry.key.as_bytes(), as_text))
        .and(value.map_or_else(Written::default, |value| any_value(value, as_text)))
}

fn entries(attributes: &[KeyValue]) -> Written {
    Written::sum(attributes.iter().map(|attribute| entry(attribute, false)))
}

fn any_value(value: &AnyValue, as_text: bool) -> Written {
    let number = |text| Written { text, tree: 0 };
    let held = match &value.value {
        Some(Value::StringValue(text)) => Written::string(text.as_bytes(), as_text),
        Some(Value::BytesValue(bytes)) => hex(bytes),
        Some(Value::BoolValue(_) | Value::IntValue(_)) => number(NUMBER),
        Some(Value::DoubleValue(value)) => number(float_len(*value, as_text)),
        Some(Value::ArrayValue(list)) => {
            let values = list.values.iter().map(|value| any_value(value, true));
            nested(Written::sum(values), as_text)
        }
        Some(Value::KvlistValue(list)) => {
            let values = list.values.iter().map(|value| entry(value, true));
            nested(Written::sum(values), as_text)
        }
        Some(Value::StringValueStrindex(_)) | None => Written::default(),
    };
    Written::new(1, 1).quoted(as_text).and(held)
}

/// A list or a map of `values`, written as JSON inside a string.
fn nested(values: Written, as_text: bool) -> Written {
    let mut written = Written::new(4, 0).quoted(true).and(values);
    if !as_text {
        written.hold_as_string();
    }
    written
}

fn resource(resource: Option<&Resource>) -> Written {
    let Some(resource) = resource else {
        return Written::default();
    };
    let columns = resource.attributes.iter().filter(|a| a.key == COLUMN);
    Written::new(MEMBER, 1)
        .and(entries(&resource.attributes))
        .and(Written::sum(columns.map(|column| entry(column, false))))
}

fn scope(scope: Option<&InstrumentationScope>) -> Written {
    let Some(scope) = scope else {
        return Written::default();
    };
    Written::new(MEMBER, 1)
        .and(string(&scope.name))
        .and(string(&scope.version))
        .and(entries(&scope.attributes))
}

fn log_record(log: &LogRecord) -> Written {
    let body = log.body.as_ref();
    Written::new(400, 16)
        .and(body.map_or_else(Written::default, |body| any_value(body, false)))
        .and(string(&log.severity_text))
        .and(string(&log.event_name))
        .and(hex(&log.trace_id))
        .and(hex(&log.span_id))
        .and(entries(&log.attributes))
}

fn span(span: &Span) -> Written {
    let status = span.status.as_ref();
    Written::new(640, 28)
        .and(hex(&span.trace_id))
        .and(hex(&span.span_id))
        .and(hex(&span.parent_span_id))
        .and(string(&span.trace_state))
        .and(string(&span.name))
        .and(status.map_or_else(Written::default, |status| string(&status.message)))
        .and(entries(&span.attributes))
        .and(Written::sum(span.events.iter().map(event)))
        .and(Written::sum(span.links.iter().map(link)))
}

fn event(event: &Event) -> Written {
    Written::new(64 + 2 * NUMBER, 8)
        .and(string(&event.name))
        .and(entries(&event.attributes))
}

fn link(link: &Link) -> Written {
    Written::new(32 + NUMBER, 10)
        .and(hex(&link.trace_id))
        .and(hex(&link.span_id))
        .and(string(&link.trace_state))
        .and(entries(&link.attributes))
}

fn metric(metric: &Metric) -> Rows {
    let copied = [&metric.name, &metric.description, &metric.unit];
    let shared = Written::sum(copied.map(|text| column(text)));
    match &metric.data {
        Some(Data::Gauge(data)) => Rows::of(data.data_points.iter().map(number_point), shared),
        Some(Data::Sum(data)) => Rows::of(data.data_points.iter().map(number_point), shared),
        Some(Data::Histogram(data)) => {
            Rows::of(data.data_points.iter().map(histogram_point), shared)
        }
        Some(Data::ExponentialHistogram(data)) => {
            Rows::of(data.data_points.iter().map(exponential_point), shared)
        }
        Some(Data::Summary(data)) => Rows::of(data.data_points.iter().map(summary_point), shared),
        None => Rows::default(),
    }
}

fn exemplars(exemplars: &[Exemplar]) -> Written {
    Written::sum(exemplars.iter().map(|exemplar| {
        // Its value may be a float, and its time is a number.
        Written::new(128 + LONG_FLOAT + NUMBER, 10)
            .and(hex(&exemplar.span_id))
            .and(hex(&exemplar.trace_id))
            .and(entries(&exemplar.filtered_attributes))
    }))
}

fn number_point(point: &NumberDataPoint) -> Written {
    Written::new(512, 28)
        .and(exemplars(&point.exemplars))
        .and(entries(&point.attributes))
}

fn histogram_point(point: &HistogramDataPoint) -> Written {
    let numbers = point.bucket_counts.len() + point.explicit_bounds.len();
    Written::new(640 + NUMBER * numbers, 32)
        .and(exemplars(&point.exemplars))
        .and(entries(&point.attributes))
}

fn exponential_point(point: &ExponentialHistogramDataPoint) -> Written {
    let text = |side: &Option<Buckets>| side.as_ref().map_or(0, buckets_text);
    let sides = text(&point.positive) + text(&point.negative);
    Written::new(800 + sides, 36)
        .and(exemplars(&point.exemplars))
        .and(entries(&point.attributes))
}

/// The offset of one side, then its counts, each with a comma.
fn buckets_text(side: &Buckets) -> usize {
    let digits = |count: u64| count.checked_ilog10().unwrap_or(0) as usize + 1;
    let counts = side.bucket_counts.iter().map(|&count| digits(count) + 1);
    NUMBER + counts.sum::<usize>()
}

fn summary_point(point: &SummaryDataPoint) -> Written {
    let quantiles = point.quantile_values.iter().map(|at| {
        let numbers = float_len(at.quantile, false) + float_len(at.value, false);
        Written::new(32 + numbers, 4)
    });
    Written::new(512, 28)
        .and(Written::sum(quantiles))
        .and(entries(&point.attributes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::otlp::convert::convert_logs;
    use pb::collector::logs::v1::ExportLogsServiceRequest;
    use pb::common::v1::{ArrayValue, KeyValueList};
    use pb::logs::v1::{ResourceLogs, ScopeLogs};

    /// The text reserved for log rows covers what each mode writes, and a schema
    /// URL is reserved only where it's written.
    #[test]
    fn the_text_of_log_rows_is_reserved_as_each_mode_writes_it() {
        let text = |unit: &str| Some(Value::StringValue(unit.repeat(1_000)));
        let list = |unit: &str| {
            let values = vec![AnyValue { value: text(unit) }];
            Some(Value::ArrayValue(ArrayValue { values }))
        };
        let map = |unit: &str| {
            let values = vec![KeyValue {
                key: unit.repeat(1_000),
                ..KeyValue::default()
            }];
            Some(Value::KvlistValue(KeyValueList { values }))
        };
        let url = "u".repeat(4_096);
        for (case, body, schema_url) in [
            ("U+2028", text("\u{2028}"), ""),
            ("U+2028 in a list", list("\u{2028}"), ""),
            ("U+2029 in a list", list("\u{2029}"), ""),
            ("U+2028 in a key", map("\u{2028}"), ""),
            ("a schema URL", text("x"), url.as_str()),
        ] {
            let record = LogRecord {
                body: Some(AnyValue { value: body }),
                ..LogRecord::default()
            };
            let logs = ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    scope_logs: vec![ScopeLogs {
                        log_records: vec![record; 3],
                        schema_url: schema_url.into(),
                        ..ScopeLogs::default()
                    }],
                    schema_url: schema_url.into(),
                    ..ResourceLogs::default()
                }],
            };
            for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
                let written = convert_logs(&logs, mode).expect(case);
                let written: usize = written.iter().map(bytes::Bytes::len).sum();
                let reserved = rows(&OtlpExport::Logs(logs.clone()), mode).text;
                let told = format!("{case}, {mode:?}: {reserved} for {written}");
                assert!(reserved >= written, "{told}");
                if !schema_url.is_empty() {
                    let copies = 6 * url.len();
                    assert_eq!(reserved > copies, written > copies, "{told}");
                }
            }
        }
    }
}
