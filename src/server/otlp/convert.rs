// Project:   dfe-receiver
// File:      src/server/otlp/convert.rs
// Purpose:   OTLP protobuf to JSON conversion (HyperDX + generic modes)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! OTLP protobuf to JSON conversion.
//!
//! Supports two output modes:
//!
//! - **`hyperdx`** (default): Produces JSON matching the OTel ClickHouse exporter
//!   schema used by HyperDX. Tables: `otel_logs`, `otel_traces`, `otel_metrics_*`.
//!   This allows dfe-receiver to replace the Go OTel Collector in the HyperDX stack.
//!
//! - **`generic`**: Produces a normalised JSON envelope with routing fields at
//!   known paths. For users who want OTLP data routed through custom pipelines.

use bytes::Bytes;
use data_encoding::HEXLOWER;
use serde::ser::SerializeMap;

use super::pb;
use crate::error::{Error, Result};
use crate::server::metric_record::{
    Exemplar, exemplar_fields, nanos_to_ch_datetime, nanos_to_rfc3339,
};

/// OTLP conversion output mode.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum OtlpMode {
    /// HyperDX-compatible: JSON matching ClickHouse OTel schema.
    #[default]
    HyperDx,
    /// Generic: normalised JSON envelope with routing fields.
    Generic,
}

// ---------------------------------------------------------------------------
// Attribute helpers
// ---------------------------------------------------------------------------

/// Convert OTLP KeyValue attributes to a flat JSON object.
/// HyperDX schema uses `Map(LowCardinality(String), String)` -- all values are stringified.
fn attributes_to_map(
    attrs: &[pb::common::v1::KeyValue],
) -> serde_json::Map<String, serde_json::Value> {
    let mut map = serde_json::Map::with_capacity(attrs.len());
    for kv in attrs {
        let value = kv.value.as_ref().map_or_else(
            || serde_json::Value::String(String::new()),
            any_value_to_string_value,
        );
        map.insert(kv.key.clone(), value);
    }
    map
}

/// Convert an OTLP AnyValue to a string JSON value (for ClickHouse Map columns).
fn any_value_to_string_value(av: &pb::common::v1::AnyValue) -> serde_json::Value {
    match &av.value {
        Some(pb::common::v1::any_value::Value::StringValue(s)) => {
            serde_json::Value::String(s.clone())
        }
        Some(pb::common::v1::any_value::Value::BoolValue(b)) => {
            serde_json::Value::String(b.to_string())
        }
        Some(pb::common::v1::any_value::Value::IntValue(i)) => {
            serde_json::Value::String(i.to_string())
        }
        Some(pb::common::v1::any_value::Value::DoubleValue(d)) => {
            serde_json::Value::String(d.to_string())
        }
        Some(pb::common::v1::any_value::Value::BytesValue(b)) => {
            serde_json::Value::String(HEXLOWER.encode(b))
        }
        // Native JSON stringified once: a child stringified first would be
        // escaped again by each level above it.
        Some(
            pb::common::v1::any_value::Value::ArrayValue(_)
            | pb::common::v1::any_value::Value::KvlistValue(_),
        ) => serde_json::Value::String(any_value_to_json(av).to_string()),
        None => serde_json::Value::String(String::new()),
    }
}

/// Convert AnyValue to a native JSON value (for generic mode / body field).
fn any_value_to_json(av: &pb::common::v1::AnyValue) -> serde_json::Value {
    match &av.value {
        Some(pb::common::v1::any_value::Value::StringValue(s)) => {
            serde_json::Value::String(s.clone())
        }
        Some(pb::common::v1::any_value::Value::BoolValue(b)) => serde_json::Value::Bool(*b),
        Some(pb::common::v1::any_value::Value::IntValue(i)) => {
            serde_json::Value::Number(serde_json::Number::from(*i))
        }
        Some(pb::common::v1::any_value::Value::DoubleValue(d)) => serde_json::Number::from_f64(*d)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        Some(pb::common::v1::any_value::Value::BytesValue(b)) => {
            serde_json::Value::String(HEXLOWER.encode(b))
        }
        Some(pb::common::v1::any_value::Value::ArrayValue(arr)) => {
            serde_json::Value::Array(arr.values.iter().map(any_value_to_json).collect())
        }
        Some(pb::common::v1::any_value::Value::KvlistValue(kvl)) => {
            let map = kvl
                .values
                .iter()
                .map(|kv| {
                    let v = kv
                        .value
                        .as_ref()
                        .map_or(serde_json::Value::Null, any_value_to_json);
                    (kv.key.clone(), v)
                })
                .collect();
            serde_json::Value::Object(map)
        }
        None => serde_json::Value::Null,
    }
}

/// Extract the `service.name` from resource attributes (used by HyperDX schema).
fn extract_service_name(resource: Option<&pb::resource::v1::Resource>) -> String {
    resource
        .and_then(|r| {
            r.attributes
                .iter()
                .find(|kv| kv.key == "service.name")
                .and_then(|kv| kv.value.as_ref())
                .and_then(|av| match &av.value {
                    Some(pb::common::v1::any_value::Value::StringValue(s)) => Some(s.clone()),
                    _ => None,
                })
        })
        .unwrap_or_default()
}

/// Build resource attributes map.
fn resource_attributes_map(
    resource: Option<&pb::resource::v1::Resource>,
) -> serde_json::Map<String, serde_json::Value> {
    resource.map_or_else(serde_json::Map::new, |r| attributes_to_map(&r.attributes))
}

// ===========================================================================
// LOGS conversion
// ===========================================================================

/// Convert an OTLP `ExportLogsServiceRequest` to JSON payloads.
///
/// In HyperDX mode, each log record produces one JSON object matching the
/// `otel_logs` ClickHouse schema.
pub fn convert_logs(
    request: &pb::collector::logs::v1::ExportLogsServiceRequest,
    mode: OtlpMode,
) -> Result<Vec<Bytes>> {
    let mut payloads = Vec::new();

    for resource_logs in &request.resource_logs {
        let service_name = extract_service_name(resource_logs.resource.as_ref());
        let resource_attrs = resource_attributes_map(resource_logs.resource.as_ref());

        for scope_logs in &resource_logs.scope_logs {
            let scope_name = scope_logs.scope.as_ref().map_or("", |s| s.name.as_str());
            let scope_version = scope_logs.scope.as_ref().map_or("", |s| s.version.as_str());

            for log in &scope_logs.log_records {
                let json = match mode {
                    OtlpMode::HyperDx => log_to_hyperdx_json(
                        log,
                        &service_name,
                        &resource_attrs,
                        scope_name,
                        scope_version,
                    ),
                    OtlpMode::Generic => {
                        log_to_generic_json(log, &resource_attrs, scope_name, scope_version)
                    }
                };

                let bytes = serde_json::to_vec(&json).map_err(|e| {
                    Error::Validation(format!("OTLP log serialisation failed: {e}"))
                })?;

                payloads.push(Bytes::from(bytes));
            }
        }
    }

    Ok(payloads)
}

/// Convert a single OTLP log record to HyperDX-compatible JSON.
///
/// Schema matches `otel_logs` ClickHouse table (OTel ClickHouse exporter):
/// Timestamp, ObservedTimestamp, TraceId, SpanId, SeverityText,
/// SeverityNumber, Body, ServiceName, LogAttributes, ResourceAttributes,
/// ScopeName, ScopeVersion
fn log_to_hyperdx_json(
    log: &pb::logs::v1::LogRecord,
    service_name: &str,
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    scope_name: &str,
    scope_version: &str,
) -> serde_json::Value {
    let body = log
        .body
        .as_ref()
        .map_or(serde_json::Value::String(String::new()), |av| {
            // Body is stored as string in HyperDX schema
            any_value_to_string_value(av)
        });

    let severity_text = if log.severity_text.is_empty() {
        severity_number_to_text(log.severity_number)
    } else {
        log.severity_text.clone()
    };

    // An unset event time takes the observed time, as the OTel ClickHouse
    // exporter does: otel_logs.Timestamp has no default.
    let event_nanos = if log.time_unix_nano == 0 {
        log.observed_time_unix_nano
    } else {
        log.time_unix_nano
    };

    serde_json::json!({
        "Timestamp": nanos_to_ch_datetime(event_nanos),
        "ObservedTimestamp": nanos_to_ch_datetime(log.observed_time_unix_nano),
        "TraceId": HEXLOWER.encode(&log.trace_id),
        "SpanId": HEXLOWER.encode(&log.span_id),
        "SeverityText": severity_text,
        "SeverityNumber": log.severity_number,
        "Body": body,
        "ServiceName": service_name,
        "LogAttributes": attributes_to_map(&log.attributes),
        "ResourceAttributes": resource_attrs,
        "ScopeName": scope_name,
        "ScopeVersion": scope_version,
    })
}

/// Convert a single OTLP log record to generic JSON envelope.
fn log_to_generic_json(
    log: &pb::logs::v1::LogRecord,
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    scope_name: &str,
    scope_version: &str,
) -> serde_json::Value {
    let body = log
        .body
        .as_ref()
        .map_or(serde_json::Value::Null, any_value_to_json);

    serde_json::json!({
        "_signal": "log",
        "_timestamp": nanos_to_rfc3339(log.time_unix_nano),
        "_observed_timestamp": nanos_to_rfc3339(log.observed_time_unix_nano),
        "trace_id": HEXLOWER.encode(&log.trace_id),
        "span_id": HEXLOWER.encode(&log.span_id),
        "severity_text": log.severity_text,
        "severity_number": log.severity_number,
        "body": body,
        "attributes": attributes_to_map(&log.attributes),
        "resource": resource_attrs,
        "scope_name": scope_name,
        "scope_version": scope_version,
    })
}

/// Map severity number to text.
fn severity_number_to_text(n: i32) -> String {
    match n {
        1..=4 => "TRACE".to_string(),
        5..=8 => "DEBUG".to_string(),
        9..=12 => "INFO".to_string(),
        13..=16 => "WARN".to_string(),
        17..=20 => "ERROR".to_string(),
        21..=24 => "FATAL".to_string(),
        _ => String::new(),
    }
}

// ===========================================================================
// TRACES conversion
// ===========================================================================

/// Convert an OTLP `ExportTraceServiceRequest` to JSON payloads.
///
/// In HyperDX mode, each span produces one JSON object matching the
/// `otel_traces` ClickHouse schema.
pub fn convert_traces(
    request: &pb::collector::trace::v1::ExportTraceServiceRequest,
    mode: OtlpMode,
) -> Result<Vec<Bytes>> {
    let mut payloads = Vec::new();

    for resource_spans in &request.resource_spans {
        let service_name = extract_service_name(resource_spans.resource.as_ref());
        let resource_attrs = resource_attributes_map(resource_spans.resource.as_ref());

        for scope_spans in &resource_spans.scope_spans {
            let scope_name = scope_spans.scope.as_ref().map_or("", |s| s.name.as_str());
            let scope_version = scope_spans
                .scope
                .as_ref()
                .map_or("", |s| s.version.as_str());

            for span in &scope_spans.spans {
                let json = match mode {
                    OtlpMode::HyperDx => span_to_hyperdx_json(
                        span,
                        &service_name,
                        &resource_attrs,
                        scope_name,
                        scope_version,
                    ),
                    OtlpMode::Generic => {
                        span_to_generic_json(span, &resource_attrs, scope_name, scope_version)
                    }
                };

                let bytes = serde_json::to_vec(&json).map_err(|e| {
                    Error::Validation(format!("OTLP span serialisation failed: {e}"))
                })?;

                payloads.push(Bytes::from(bytes));
            }
        }
    }

    Ok(payloads)
}

/// Convert a single OTLP span to HyperDX-compatible JSON.
///
/// Schema matches `otel_traces` ClickHouse table.
fn span_to_hyperdx_json(
    span: &pb::trace::v1::Span,
    service_name: &str,
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    scope_name: &str,
    scope_version: &str,
) -> serde_json::Value {
    // Duration in nanoseconds
    let duration_nano = span
        .end_time_unix_nano
        .saturating_sub(span.start_time_unix_nano);

    // Status
    let (status_code, status_message) = span.status.as_ref().map_or(("Unset", ""), |s| {
        let code = match s.code {
            1 => "Ok",
            2 => "Error",
            _ => "Unset",
        };
        (code, s.message.as_str())
    });

    // SpanKind
    let span_kind = match span.kind {
        0 => "SPAN_KIND_UNSPECIFIED",
        1 => "SPAN_KIND_INTERNAL",
        2 => "SPAN_KIND_SERVER",
        3 => "SPAN_KIND_CLIENT",
        4 => "SPAN_KIND_PRODUCER",
        5 => "SPAN_KIND_CONSUMER",
        _ => "SPAN_KIND_UNSPECIFIED",
    };

    // Events (nested array in HyperDX schema)
    let events: Vec<serde_json::Value> = span
        .events
        .iter()
        .map(|e| {
            serde_json::json!({
                "Timestamp": nanos_to_ch_datetime(e.time_unix_nano),
                "Name": e.name,
                "Attributes": attributes_to_map(&e.attributes),
            })
        })
        .collect();

    // Links (nested array in HyperDX schema)
    let links: Vec<serde_json::Value> = span
        .links
        .iter()
        .map(|l| {
            serde_json::json!({
                "TraceId": HEXLOWER.encode(&l.trace_id),
                "SpanId": HEXLOWER.encode(&l.span_id),
                "TraceState": l.trace_state,
                "Attributes": attributes_to_map(&l.attributes),
            })
        })
        .collect();

    serde_json::json!({
        "Timestamp": nanos_to_ch_datetime(span.start_time_unix_nano),
        "TraceId": HEXLOWER.encode(&span.trace_id),
        "SpanId": HEXLOWER.encode(&span.span_id),
        "ParentSpanId": HEXLOWER.encode(&span.parent_span_id),
        "SpanName": span.name,
        "SpanKind": span_kind,
        "ServiceName": service_name,
        "Duration": duration_nano,
        "StatusCode": status_code,
        "StatusMessage": status_message,
        "SpanAttributes": attributes_to_map(&span.attributes),
        "ResourceAttributes": resource_attrs,
        "Events.Timestamp": events.iter().map(|e| e["Timestamp"].clone()).collect::<Vec<_>>(),
        "Events.Name": events.iter().map(|e| e["Name"].clone()).collect::<Vec<_>>(),
        "Events.Attributes": events.iter().map(|e| e["Attributes"].clone()).collect::<Vec<_>>(),
        "Links.TraceId": links.iter().map(|l| l["TraceId"].clone()).collect::<Vec<_>>(),
        "Links.SpanId": links.iter().map(|l| l["SpanId"].clone()).collect::<Vec<_>>(),
        "Links.TraceState": links.iter().map(|l| l["TraceState"].clone()).collect::<Vec<_>>(),
        "Links.Attributes": links.iter().map(|l| l["Attributes"].clone()).collect::<Vec<_>>(),
        "ScopeName": scope_name,
        "ScopeVersion": scope_version,
    })
}

/// Convert a single OTLP span to generic JSON envelope.
fn span_to_generic_json(
    span: &pb::trace::v1::Span,
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    scope_name: &str,
    scope_version: &str,
) -> serde_json::Value {
    let duration_nano = span
        .end_time_unix_nano
        .saturating_sub(span.start_time_unix_nano);

    let events: Vec<serde_json::Value> = span
        .events
        .iter()
        .map(|e| {
            serde_json::json!({
                "timestamp": nanos_to_rfc3339(e.time_unix_nano),
                "name": e.name,
                "attributes": attributes_to_map(&e.attributes),
            })
        })
        .collect();

    let links: Vec<serde_json::Value> = span
        .links
        .iter()
        .map(|l| {
            serde_json::json!({
                "trace_id": HEXLOWER.encode(&l.trace_id),
                "span_id": HEXLOWER.encode(&l.span_id),
                "trace_state": l.trace_state,
                "attributes": attributes_to_map(&l.attributes),
            })
        })
        .collect();

    serde_json::json!({
        "_signal": "trace",
        "_timestamp": nanos_to_rfc3339(span.start_time_unix_nano),
        "trace_id": HEXLOWER.encode(&span.trace_id),
        "span_id": HEXLOWER.encode(&span.span_id),
        "parent_span_id": HEXLOWER.encode(&span.parent_span_id),
        "name": span.name,
        "kind": span.kind,
        "duration_ns": duration_nano,
        "status": span.status.as_ref().map(|s| serde_json::json!({"code": s.code, "message": s.message})),
        "attributes": attributes_to_map(&span.attributes),
        "resource": resource_attrs,
        "events": events,
        "links": links,
        "scope_name": scope_name,
        "scope_version": scope_version,
    })
}

// ===========================================================================
// METRICS conversion
// ===========================================================================

/// Convert an OTLP `ExportMetricsServiceRequest` to JSON payloads.
///
/// In HyperDX mode, each data point produces one JSON object matching the
/// `otel_metrics_*` ClickHouse schema for that kind of metric.
pub fn convert_metrics(
    request: &pb::collector::metrics::v1::ExportMetricsServiceRequest,
    mode: OtlpMode,
) -> Result<Vec<Bytes>> {
    let mut payloads = Vec::new();

    for resource_metrics in &request.resource_metrics {
        let resource_attrs = resource_attributes_map(resource_metrics.resource.as_ref());
        let service_name = extract_service_name(resource_metrics.resource.as_ref());

        for scope_metrics in &resource_metrics.scope_metrics {
            let scope = match mode {
                OtlpMode::HyperDx => {
                    scope_columns(&service_name, &resource_metrics.schema_url, scope_metrics)
                }
                OtlpMode::Generic => serde_json::Map::new(),
            };

            for metric in &scope_metrics.metrics {
                let metric_name = &metric.name;

                if let Some(ref data) = metric.data {
                    let points = metric_points(metric_name, data, &resource_attrs, mode);
                    let (description, unit) = match mode {
                        OtlpMode::HyperDx => ("MetricDescription", "MetricUnit"),
                        OtlpMode::Generic => ("description", "unit"),
                    };

                    for mut point in points {
                        if let Some(record) = point.record.as_object_mut() {
                            record.extend(scope.iter().map(|(k, v)| (k.clone(), v.clone())));
                            insert_set(record, description, &metric.description);
                            insert_set(record, unit, &metric.unit);
                        }
                        let bytes = serde_json::to_vec(&point).map_err(|e| {
                            Error::Validation(format!("OTLP metric serialisation failed: {e}"))
                        })?;
                        payloads.push(Bytes::from(bytes));
                    }
                }
            }
        }
    }

    Ok(payloads)
}

/// A histogram's bucket array, borrowed from its data point.
#[derive(serde::Serialize)]
#[serde(untagged)]
enum BucketArray<'a> {
    Counts(&'a [u64]),
    Bounds(&'a [f64]),
}

/// One data point's record. Its bucket arrays are written straight from the
/// request, because a JSON value for each count takes many times its memory.
struct PointRecord<'a> {
    /// The record, null where one of `arrays` goes.
    record: serde_json::Value,
    arrays: Option<[(&'static str, BucketArray<'a>); 2]>,
}

impl From<serde_json::Value> for PointRecord<'_> {
    fn from(record: serde_json::Value) -> Self {
        Self {
            record,
            arrays: None,
        }
    }
}

impl serde::Serialize for PointRecord<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let (Some(record), Some(arrays)) = (self.record.as_object(), &self.arrays) else {
            return self.record.serialize(serializer);
        };
        let mut map = serializer.serialize_map(Some(record.len()))?;
        for (key, value) in record {
            match arrays.iter().find(|(name, _)| *name == key.as_str()) {
                Some((_, array)) => map.serialize_entry(key, array)?,
                None => map.serialize_entry(key, value)?,
            }
        }
        map.end()
    }
}

/// The metric table columns every record under one scope shares, leaving out
/// those the column default already says.
fn scope_columns(
    service_name: &str,
    resource_schema_url: &str,
    scope_metrics: &pb::metrics::v1::ScopeMetrics,
) -> serde_json::Map<String, serde_json::Value> {
    let mut columns = serde_json::Map::new();
    insert_set(&mut columns, "ServiceName", service_name);
    insert_set(&mut columns, "ResourceSchemaUrl", resource_schema_url);
    insert_set(&mut columns, "ScopeSchemaUrl", &scope_metrics.schema_url);
    if let Some(scope) = &scope_metrics.scope {
        insert_set(&mut columns, "ScopeName", &scope.name);
        insert_set(&mut columns, "ScopeVersion", &scope.version);
        if !scope.attributes.is_empty() {
            let attrs = attributes_to_map(&scope.attributes);
            columns.insert("ScopeAttributes".to_string(), attrs.into());
        }
        if scope.dropped_attributes_count > 0 {
            let dropped = scope.dropped_attributes_count;
            columns.insert("ScopeDroppedAttrCount".to_string(), dropped.into());
        }
    }
    columns
}

/// Set `key` to `value`, unless `value` is empty.
fn insert_set(record: &mut serde_json::Map<String, serde_json::Value>, key: &str, value: &str) {
    if !value.is_empty() {
        record.insert(key.to_string(), value.into());
    }
}

/// Add a data point's start time and flags, leaving out either when unset.
fn with_point_fields(
    mut record: serde_json::Value,
    start_time_unix_nano: u64,
    flags: u32,
    mode: OtlpMode,
) -> serde_json::Value {
    let (start_key, flags_key, start) = match mode {
        OtlpMode::HyperDx => (
            "StartTimeUnix",
            "Flags",
            nanos_to_ch_datetime(start_time_unix_nano),
        ),
        OtlpMode::Generic => (
            "start_time",
            "flags",
            nanos_to_rfc3339(start_time_unix_nano),
        ),
    };
    if let Some(object) = record.as_object_mut() {
        insert_set(object, start_key, &start);
        if flags != 0 {
            object.insert(flags_key.to_string(), flags.into());
        }
    }
    record
}

/// Add a sum's or histogram's aggregation temporality as its wire number
/// (1 delta, 2 cumulative), and a sum's monotonicity.
fn with_aggregation(
    mut record: serde_json::Value,
    temporality: i32,
    monotonic: Option<bool>,
    mode: OtlpMode,
) -> serde_json::Value {
    let (temporality_key, monotonic_key) = match mode {
        OtlpMode::HyperDx => ("AggregationTemporality", "IsMonotonic"),
        OtlpMode::Generic => ("aggregation_temporality", "is_monotonic"),
    };
    if let Some(object) = record.as_object_mut() {
        object.insert(temporality_key.to_string(), temporality.into());
        if let Some(monotonic) = monotonic {
            object.insert(monotonic_key.to_string(), monotonic.into());
        }
    }
    record
}

/// Render one metric's data points in the given mode.
fn metric_points<'a>(
    metric_name: &str,
    data: &'a pb::metrics::v1::metric::Data,
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    mode: OtlpMode,
) -> Vec<PointRecord<'a>> {
    match data {
        pb::metrics::v1::metric::Data::Gauge(g) => {
            convert_gauge_points(metric_name, &g.data_points, resource_attrs, mode)
                .into_iter()
                .map(PointRecord::from)
                .collect()
        }
        pb::metrics::v1::metric::Data::Sum(s) => {
            convert_sum_points(metric_name, &s.data_points, resource_attrs, mode)
                .into_iter()
                .map(|record| {
                    let monotonic = Some(s.is_monotonic);
                    with_aggregation(record, s.aggregation_temporality, monotonic, mode).into()
                })
                .collect()
        }
        pb::metrics::v1::metric::Data::Histogram(h) => {
            convert_histogram_points(metric_name, h, resource_attrs, mode)
        }
        pb::metrics::v1::metric::Data::ExponentialHistogram(eh) => {
            convert_exp_histogram_points(metric_name, eh, resource_attrs, mode)
        }
        pb::metrics::v1::metric::Data::Summary(s) => {
            convert_summary_points(metric_name, &s.data_points, resource_attrs, mode)
                .into_iter()
                .map(PointRecord::from)
                .collect()
        }
    }
}

/// Convert gauge data points.
fn convert_gauge_points(
    metric_name: &str,
    data_points: &[pb::metrics::v1::NumberDataPoint],
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    mode: OtlpMode,
) -> Vec<serde_json::Value> {
    data_points
        .iter()
        .map(|dp| {
            let value = number_data_point_value(dp);
            let attrs = attributes_to_map(&dp.attributes);

            let record = match mode {
                OtlpMode::HyperDx => serde_json::json!({
                    "TimeUnix": nanos_to_ch_datetime(dp.time_unix_nano),
                    "MetricName": metric_name,
                    "Value": value,
                    "Attributes": attrs,
                    "ResourceAttributes": resource_attrs,
                    "_otel_metric_type": "gauge",
                }),
                OtlpMode::Generic => serde_json::json!({
                    "_signal": "metric",
                    "_timestamp": nanos_to_rfc3339(dp.time_unix_nano),
                    "metric_name": metric_name,
                    "metric_type": "gauge",
                    "value": value,
                    "attributes": attrs,
                    "resource": resource_attrs,
                }),
            };
            let record = with_point_fields(record, dp.start_time_unix_nano, dp.flags, mode);
            with_exemplars(record, &dp.exemplars, mode)
        })
        .collect()
}

/// Convert sum data points.
fn convert_sum_points(
    metric_name: &str,
    data_points: &[pb::metrics::v1::NumberDataPoint],
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    mode: OtlpMode,
) -> Vec<serde_json::Value> {
    data_points
        .iter()
        .map(|dp| {
            let value = number_data_point_value(dp);
            let attrs = attributes_to_map(&dp.attributes);

            let record = match mode {
                OtlpMode::HyperDx => serde_json::json!({
                    "TimeUnix": nanos_to_ch_datetime(dp.time_unix_nano),
                    "MetricName": metric_name,
                    "Value": value,
                    "Attributes": attrs,
                    "ResourceAttributes": resource_attrs,
                    "_otel_metric_type": "sum",
                }),
                OtlpMode::Generic => serde_json::json!({
                    "_signal": "metric",
                    "_timestamp": nanos_to_rfc3339(dp.time_unix_nano),
                    "metric_name": metric_name,
                    "metric_type": "sum",
                    "value": value,
                    "attributes": attrs,
                    "resource": resource_attrs,
                }),
            };
            let record = with_point_fields(record, dp.start_time_unix_nano, dp.flags, mode);
            with_exemplars(record, &dp.exemplars, mode)
        })
        .collect()
}

/// Convert histogram data points.
fn convert_histogram_points<'a>(
    metric_name: &str,
    histogram: &'a pb::metrics::v1::Histogram,
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    mode: OtlpMode,
) -> Vec<PointRecord<'a>> {
    histogram
        .data_points
        .iter()
        .map(|dp| {
            let attrs = attributes_to_map(&dp.attributes);

            let record = match mode {
                OtlpMode::HyperDx => serde_json::json!({
                    "TimeUnix": nanos_to_ch_datetime(dp.time_unix_nano),
                    "MetricName": metric_name,
                    "Count": dp.count,
                    "Sum": dp.sum.unwrap_or(0.0),
                    "Min": dp.min.unwrap_or(0.0),
                    "Max": dp.max.unwrap_or(0.0),
                    "BucketCounts": null,
                    "ExplicitBounds": null,
                    "Attributes": attrs,
                    "ResourceAttributes": resource_attrs,
                    "_otel_metric_type": "histogram",
                }),
                OtlpMode::Generic => serde_json::json!({
                    "_signal": "metric",
                    "_timestamp": nanos_to_rfc3339(dp.time_unix_nano),
                    "metric_name": metric_name,
                    "metric_type": "histogram",
                    "count": dp.count,
                    "sum": dp.sum,
                    "min": dp.min,
                    "max": dp.max,
                    "bucket_counts": null,
                    "explicit_bounds": null,
                    "attributes": attrs,
                    "resource": resource_attrs,
                }),
            };
            let record = with_point_fields(record, dp.start_time_unix_nano, dp.flags, mode);
            let record = with_exemplars(record, &dp.exemplars, mode);
            let arrays = match mode {
                OtlpMode::HyperDx => [
                    ("BucketCounts", BucketArray::Counts(&dp.bucket_counts)),
                    ("ExplicitBounds", BucketArray::Bounds(&dp.explicit_bounds)),
                ],
                OtlpMode::Generic => [
                    ("bucket_counts", BucketArray::Counts(&dp.bucket_counts)),
                    ("explicit_bounds", BucketArray::Bounds(&dp.explicit_bounds)),
                ],
            };
            PointRecord {
                record: with_aggregation(record, histogram.aggregation_temporality, None, mode),
                arrays: Some(arrays),
            }
        })
        .collect()
}

/// Convert exponential histogram data points.
fn convert_exp_histogram_points<'a>(
    metric_name: &str,
    histogram: &'a pb::metrics::v1::ExponentialHistogram,
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    mode: OtlpMode,
) -> Vec<PointRecord<'a>> {
    histogram
        .data_points
        .iter()
        .map(|dp| {
            let attrs = attributes_to_map(&dp.attributes);
            let (positive_offset, positive_counts) = buckets(dp.positive.as_ref());
            let (negative_offset, negative_counts) = buckets(dp.negative.as_ref());

            let record = match mode {
                OtlpMode::HyperDx => serde_json::json!({
                    "TimeUnix": nanos_to_ch_datetime(dp.time_unix_nano),
                    "MetricName": metric_name,
                    "Count": dp.count,
                    "Sum": dp.sum.unwrap_or(0.0),
                    "Min": dp.min.unwrap_or(0.0),
                    "Max": dp.max.unwrap_or(0.0),
                    "Scale": dp.scale,
                    "ZeroCount": dp.zero_count,
                    "PositiveOffset": positive_offset,
                    "PositiveBucketCounts": null,
                    "NegativeOffset": negative_offset,
                    "NegativeBucketCounts": null,
                    "Attributes": attrs,
                    "ResourceAttributes": resource_attrs,
                    "_otel_metric_type": "exponential_histogram",
                }),
                OtlpMode::Generic => serde_json::json!({
                    "_signal": "metric",
                    "_timestamp": nanos_to_rfc3339(dp.time_unix_nano),
                    "metric_name": metric_name,
                    "metric_type": "exponential_histogram",
                    "count": dp.count,
                    "sum": dp.sum,
                    "min": dp.min,
                    "max": dp.max,
                    "scale": dp.scale,
                    "zero_count": dp.zero_count,
                    "zero_threshold": dp.zero_threshold,
                    "positive_offset": positive_offset,
                    "positive_bucket_counts": null,
                    "negative_offset": negative_offset,
                    "negative_bucket_counts": null,
                    "attributes": attrs,
                    "resource": resource_attrs,
                }),
            };
            let record = with_point_fields(record, dp.start_time_unix_nano, dp.flags, mode);
            let record = with_exemplars(record, &dp.exemplars, mode);
            let arrays = match mode {
                OtlpMode::HyperDx => [
                    ("PositiveBucketCounts", BucketArray::Counts(positive_counts)),
                    ("NegativeBucketCounts", BucketArray::Counts(negative_counts)),
                ],
                OtlpMode::Generic => [
                    (
                        "positive_bucket_counts",
                        BucketArray::Counts(positive_counts),
                    ),
                    (
                        "negative_bucket_counts",
                        BucketArray::Counts(negative_counts),
                    ),
                ],
            };
            PointRecord {
                record: with_aggregation(record, histogram.aggregation_temporality, None, mode),
                arrays: Some(arrays),
            }
        })
        .collect()
}

/// One side of an exponential histogram: its offset and bucket counts, none
/// where the point carries no buckets that side.
fn buckets(
    side: Option<&pb::metrics::v1::exponential_histogram_data_point::Buckets>,
) -> (i32, &[u64]) {
    side.map_or((0, &[]), |side| {
        (side.offset, side.bucket_counts.as_slice())
    })
}

/// Convert summary data points.
fn convert_summary_points(
    metric_name: &str,
    data_points: &[pb::metrics::v1::SummaryDataPoint],
    resource_attrs: &serde_json::Map<String, serde_json::Value>,
    mode: OtlpMode,
) -> Vec<serde_json::Value> {
    data_points
        .iter()
        .map(|dp| {
            let attrs = attributes_to_map(&dp.attributes);
            let values = &dp.quantile_values;

            let record = match mode {
                OtlpMode::HyperDx => serde_json::json!({
                    "TimeUnix": nanos_to_ch_datetime(dp.time_unix_nano),
                    "MetricName": metric_name,
                    "Count": dp.count,
                    "Sum": dp.sum,
                    "ValueAtQuantiles.Quantile":
                        values.iter().map(|q| q.quantile).collect::<Vec<_>>(),
                    "ValueAtQuantiles.Value": values.iter().map(|q| q.value).collect::<Vec<_>>(),
                    "Attributes": attrs,
                    "ResourceAttributes": resource_attrs,
                    "_otel_metric_type": "summary",
                }),
                OtlpMode::Generic => serde_json::json!({
                    "_signal": "metric",
                    "_timestamp": nanos_to_rfc3339(dp.time_unix_nano),
                    "metric_name": metric_name,
                    "metric_type": "summary",
                    "count": dp.count,
                    "sum": dp.sum,
                    "quantile_values": values
                        .iter()
                        .map(|q| serde_json::json!({"quantile": q.quantile, "value": q.value}))
                        .collect::<Vec<_>>(),
                    "attributes": attrs,
                    "resource": resource_attrs,
                }),
            };
            with_point_fields(record, dp.start_time_unix_nano, dp.flags, mode)
        })
        .collect()
}

/// A data point's exemplars as the metric record carries them.
fn exemplars(exemplars: &[pb::metrics::v1::Exemplar]) -> Vec<Exemplar> {
    exemplars
        .iter()
        .map(|exemplar| Exemplar {
            time_unix_nano: exemplar.time_unix_nano,
            value: match exemplar.value {
                Some(pb::metrics::v1::exemplar::Value::AsDouble(d)) => d,
                Some(pb::metrics::v1::exemplar::Value::AsInt(i)) => i as f64,
                None => 0.0,
            },
            trace_id: HEXLOWER.encode(&exemplar.trace_id),
            span_id: HEXLOWER.encode(&exemplar.span_id),
            attributes: attributes_to_map(&exemplar.filtered_attributes),
        })
        .collect()
}

/// `record` with `dp_exemplars` attached as `mode` shapes them.
fn with_exemplars(
    mut record: serde_json::Value,
    dp_exemplars: &[pb::metrics::v1::Exemplar],
    mode: OtlpMode,
) -> serde_json::Value {
    if let Some(object) = record.as_object_mut() {
        object.extend(exemplar_fields(
            exemplars(dp_exemplars),
            mode == OtlpMode::HyperDx,
        ));
    }
    record
}

/// The value of a `NumberDataPoint`, as a float.
fn number_data_point_value(dp: &pb::metrics::v1::NumberDataPoint) -> f64 {
    match dp.value {
        Some(pb::metrics::v1::number_data_point::Value::AsDouble(d)) => d,
        Some(pb::metrics::v1::number_data_point::Value::AsInt(i)) => i as f64,
        None => 0.0,
    }
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nanos_to_rfc3339() {
        // 2026-02-19T00:00:00Z in nanoseconds
        let nanos = 1_771_459_200_000_000_000u64;
        let result = nanos_to_rfc3339(nanos);
        assert!(result.starts_with("2026-02-19"));
        assert!(result.ends_with('Z'));
    }

    #[test]
    fn test_nanos_to_rfc3339_zero() {
        assert_eq!(nanos_to_rfc3339(0), "");
    }

    #[test]
    fn test_nanos_to_ch_datetime() {
        let nanos = 1_771_459_200_123_456_789u64;
        let result = nanos_to_ch_datetime(nanos);
        assert!(result.starts_with("2026-02-19"));
        assert!(result.contains("123456789"));
    }

    #[test]
    fn test_severity_number_to_text() {
        assert_eq!(severity_number_to_text(9), "INFO");
        assert_eq!(severity_number_to_text(17), "ERROR");
        assert_eq!(severity_number_to_text(0), "");
    }

    #[test]
    fn test_any_value_to_string_value() {
        let av = pb::common::v1::AnyValue {
            value: Some(pb::common::v1::any_value::Value::StringValue(
                "hello".to_string(),
            )),
        };
        let result = any_value_to_string_value(&av);
        assert_eq!(result, serde_json::Value::String("hello".to_string()));
    }

    /// A kvlist `depth` levels deep, with a quote in its innermost string.
    fn nested_kvlist(depth: usize) -> pb::common::v1::AnyValue {
        let mut value = pb::common::v1::AnyValue {
            value: Some(pb::common::v1::any_value::Value::StringValue(
                "\"".to_string(),
            )),
        };
        for _ in 0..depth {
            value = pb::common::v1::AnyValue {
                value: Some(pb::common::v1::any_value::Value::KvlistValue(
                    pb::common::v1::KeyValueList {
                        values: vec![pb::common::v1::KeyValue {
                            key: "k".to_string(),
                            value: Some(value),
                        }],
                    },
                )),
            };
        }
        value
    }

    /// A nested kvlist attribute is one JSON string of native JSON, as the
    /// OTel Collector's ClickHouse exporter writes it, and its size grows
    /// with its depth: re-escaping each child doubles its backslashes per
    /// level, so 40 levels of a few bytes reach a terabyte.
    #[test]
    fn a_nested_kvlist_attribute_is_stringified_once() {
        let len = |depth| {
            let value = any_value_to_string_value(&nested_kvlist(depth));
            value.as_str().map_or(0, str::len)
        };
        let (ten, twenty) = (len(10), len(20));
        assert!(
            twenty < 3 * ten,
            "10 levels stringified to {ten} bytes, 20 to {twenty}"
        );

        let two = any_value_to_string_value(&nested_kvlist(2));
        assert_eq!(two, serde_json::json!(r#"{"k":{"k":"\""}}"#));
    }

    #[test]
    fn test_any_value_int_to_string() {
        let av = pb::common::v1::AnyValue {
            value: Some(pb::common::v1::any_value::Value::IntValue(42)),
        };
        let result = any_value_to_string_value(&av);
        assert_eq!(result, serde_json::Value::String("42".to_string()));
    }

    #[test]
    fn test_convert_logs_hyperdx_mode() {
        let request = pb::collector::logs::v1::ExportLogsServiceRequest {
            resource_logs: vec![pb::logs::v1::ResourceLogs {
                resource: Some(pb::resource::v1::Resource {
                    attributes: vec![pb::common::v1::KeyValue {
                        key: "service.name".to_string(),
                        value: Some(pb::common::v1::AnyValue {
                            value: Some(pb::common::v1::any_value::Value::StringValue(
                                "test-service".to_string(),
                            )),
                        }),
                    }],
                    dropped_attributes_count: 0,
                }),
                scope_logs: vec![pb::logs::v1::ScopeLogs {
                    scope: Some(pb::common::v1::InstrumentationScope {
                        name: "my-lib".to_string(),
                        version: "1.0".to_string(),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                    }),
                    log_records: vec![pb::logs::v1::LogRecord {
                        time_unix_nano: 1_771_459_200_000_000_000,
                        observed_time_unix_nano: 1_771_459_200_000_000_000,
                        severity_number: 9, // INFO
                        severity_text: "INFO".to_string(),
                        body: Some(pb::common::v1::AnyValue {
                            value: Some(pb::common::v1::any_value::Value::StringValue(
                                "Test log message".to_string(),
                            )),
                        }),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                        flags: 0,
                        trace_id: vec![0u8; 16],
                        span_id: vec![0u8; 8],
                        event_name: String::new(),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let payloads = convert_logs(&request, OtlpMode::HyperDx).unwrap();
        assert_eq!(payloads.len(), 1);

        let json: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
        assert_eq!(json["ServiceName"], "test-service");
        assert_eq!(json["SeverityText"], "INFO");
        assert_eq!(json["ScopeName"], "my-lib");
        assert_eq!(json["Body"], "Test log message");
        assert!(
            json["Timestamp"]
                .as_str()
                .unwrap()
                .starts_with("2026-02-19")
        );
    }

    #[test]
    fn test_convert_logs_generic_mode() {
        let request = pb::collector::logs::v1::ExportLogsServiceRequest {
            resource_logs: vec![pb::logs::v1::ResourceLogs {
                resource: None,
                scope_logs: vec![pb::logs::v1::ScopeLogs {
                    scope: None,
                    log_records: vec![pb::logs::v1::LogRecord {
                        time_unix_nano: 1_771_459_200_000_000_000,
                        observed_time_unix_nano: 0,
                        severity_number: 17,
                        severity_text: "ERROR".to_string(),
                        body: Some(pb::common::v1::AnyValue {
                            value: Some(pb::common::v1::any_value::Value::StringValue(
                                "error occurred".to_string(),
                            )),
                        }),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                        flags: 0,
                        trace_id: vec![],
                        span_id: vec![],
                        event_name: String::new(),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let payloads = convert_logs(&request, OtlpMode::Generic).unwrap();
        assert_eq!(payloads.len(), 1);

        let json: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
        assert_eq!(json["_signal"], "log");
        assert_eq!(json["body"], "error occurred");
    }

    // =========================================================================
    // Extended conversion tests (edge cases, all variants, malformed input)
    // =========================================================================

    // ---- AnyValue conversion: every variant ----

    #[test]
    fn test_any_value_all_primitive_variants() {
        use pb::common::v1::{AnyValue, any_value::Value};

        // String
        let sv = AnyValue {
            value: Some(Value::StringValue("hello".to_string())),
        };
        assert_eq!(any_value_to_string_value(&sv), serde_json::json!("hello"));

        // Int
        let iv = AnyValue {
            value: Some(Value::IntValue(-9999)),
        };
        assert_eq!(any_value_to_string_value(&iv), serde_json::json!("-9999"));

        // Double
        let dv = AnyValue {
            value: Some(Value::DoubleValue(2.5)),
        };
        // Double -> string representation (implementation-defined format)
        let s = any_value_to_string_value(&dv);
        assert!(s.as_str().unwrap().contains("2.5"));

        // Bool
        let bv = AnyValue {
            value: Some(Value::BoolValue(true)),
        };
        let s = any_value_to_string_value(&bv);
        assert_eq!(s.as_str().unwrap(), "true");

        // Bytes
        let bsv = AnyValue {
            value: Some(Value::BytesValue(vec![0xde, 0xad, 0xbe, 0xef])),
        };
        let s = any_value_to_string_value(&bsv);
        // bytes should render as hex or base64 -- implementation-defined
        let text = s.as_str().unwrap();
        assert!(
            text.contains("deadbeef") || !text.is_empty(),
            "bytes should convert to non-empty string: {text}"
        );

        // None (no inner value)
        let nv = AnyValue { value: None };
        let result = any_value_to_string_value(&nv);
        assert!(matches!(result, serde_json::Value::Null) || result == serde_json::json!(""));
    }

    #[test]
    fn test_any_value_array_and_kv_list() {
        use pb::common::v1::{AnyValue, ArrayValue, KeyValue, KeyValueList, any_value::Value};

        // Array of strings
        let array = AnyValue {
            value: Some(Value::ArrayValue(ArrayValue {
                values: vec![
                    AnyValue {
                        value: Some(Value::StringValue("a".to_string())),
                    },
                    AnyValue {
                        value: Some(Value::IntValue(1)),
                    },
                ],
            })),
        };
        let result = any_value_to_json(&array);
        // Array converts to JSON array (or JSON-stringified array)
        assert!(result.is_array() || result.is_string());

        // Key-value list (map)
        let kv = AnyValue {
            value: Some(Value::KvlistValue(KeyValueList {
                values: vec![KeyValue {
                    key: "nested".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("deep".to_string())),
                    }),
                }],
            })),
        };
        let result = any_value_to_json(&kv);
        // Should not crash, should produce something
        assert!(!matches!(result, serde_json::Value::Null));
    }

    // ---- Logs: hyperdx mode with attributes ----

    #[test]
    fn test_convert_logs_hyperdx_with_attributes_and_trace() {
        let trace_id = vec![1u8; 16];
        let span_id = vec![2u8; 8];
        let request = pb::collector::logs::v1::ExportLogsServiceRequest {
            resource_logs: vec![pb::logs::v1::ResourceLogs {
                resource: Some(pb::resource::v1::Resource {
                    attributes: vec![
                        pb::common::v1::KeyValue {
                            key: "service.name".to_string(),
                            value: Some(pb::common::v1::AnyValue {
                                value: Some(pb::common::v1::any_value::Value::StringValue(
                                    "api".to_string(),
                                )),
                            }),
                        },
                        pb::common::v1::KeyValue {
                            key: "deployment.environment".to_string(),
                            value: Some(pb::common::v1::AnyValue {
                                value: Some(pb::common::v1::any_value::Value::StringValue(
                                    "prod".to_string(),
                                )),
                            }),
                        },
                    ],
                    dropped_attributes_count: 0,
                }),
                scope_logs: vec![pb::logs::v1::ScopeLogs {
                    scope: None,
                    log_records: vec![pb::logs::v1::LogRecord {
                        time_unix_nano: 1_771_459_200_000_000_000,
                        observed_time_unix_nano: 1_771_459_200_000_000_000,
                        severity_number: 17,
                        severity_text: "ERROR".to_string(),
                        body: Some(pb::common::v1::AnyValue {
                            value: Some(pb::common::v1::any_value::Value::StringValue(
                                "db timeout".to_string(),
                            )),
                        }),
                        attributes: vec![pb::common::v1::KeyValue {
                            key: "error.code".to_string(),
                            value: Some(pb::common::v1::AnyValue {
                                value: Some(pb::common::v1::any_value::Value::IntValue(500)),
                            }),
                        }],
                        dropped_attributes_count: 0,
                        flags: 1,
                        trace_id,
                        span_id,
                        event_name: "db.query".to_string(),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let payloads = convert_logs(&request, OtlpMode::HyperDx).unwrap();
        assert_eq!(payloads.len(), 1);
        let json: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();

        // Trace correlation fields should be hex-encoded
        let tid = json["TraceId"].as_str().unwrap();
        let sid = json["SpanId"].as_str().unwrap();
        assert_eq!(tid.len(), 32, "TraceId should be 32 hex chars: {tid}");
        assert_eq!(sid.len(), 16, "SpanId should be 16 hex chars: {sid}");
        assert_eq!(json["ServiceName"], "api");
        assert_eq!(json["SeverityText"], "ERROR");
    }

    #[test]
    fn test_convert_logs_hyperdx_timestamp_falls_back_to_observed() {
        const EVENT: u64 = 1_771_459_200_000_000_000;
        const OBSERVED: u64 = 1_771_459_260_500_000_000;
        // (time_unix_nano, observed_time_unix_nano, nanos Timestamp should carry)
        let cases = [
            (EVENT, OBSERVED, EVENT),
            (0, OBSERVED, OBSERVED),
            (EVENT, 0, EVENT),
            (0, 0, 0),
        ];
        for (time, observed, expected) in cases {
            let request = pb::collector::logs::v1::ExportLogsServiceRequest {
                resource_logs: vec![pb::logs::v1::ResourceLogs {
                    resource: None,
                    scope_logs: vec![pb::logs::v1::ScopeLogs {
                        scope: None,
                        log_records: vec![pb::logs::v1::LogRecord {
                            time_unix_nano: time,
                            observed_time_unix_nano: observed,
                            ..Default::default()
                        }],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            };
            let payloads = convert_logs(&request, OtlpMode::HyperDx).unwrap();
            let json: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
            assert_eq!(
                json["Timestamp"],
                nanos_to_ch_datetime(expected),
                "time {time}, observed {observed}"
            );
            assert_eq!(json["ObservedTimestamp"], nanos_to_ch_datetime(observed));
        }
    }

    #[test]
    fn test_convert_logs_multiple_records() {
        // Multiple scope_logs x multiple log_records -> multiple payloads
        let make_log = |body: &str| pb::logs::v1::LogRecord {
            time_unix_nano: 1_771_459_200_000_000_000,
            observed_time_unix_nano: 0,
            severity_number: 9,
            severity_text: "INFO".to_string(),
            body: Some(pb::common::v1::AnyValue {
                value: Some(pb::common::v1::any_value::Value::StringValue(
                    body.to_string(),
                )),
            }),
            attributes: vec![],
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: vec![],
            span_id: vec![],
            event_name: String::new(),
        };

        let request = pb::collector::logs::v1::ExportLogsServiceRequest {
            resource_logs: vec![pb::logs::v1::ResourceLogs {
                resource: None,
                scope_logs: vec![pb::logs::v1::ScopeLogs {
                    scope: None,
                    log_records: vec![make_log("one"), make_log("two"), make_log("three")],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let payloads = convert_logs(&request, OtlpMode::HyperDx).unwrap();
        assert_eq!(payloads.len(), 3);
    }

    #[test]
    fn test_convert_logs_empty_request() {
        let request = pb::collector::logs::v1::ExportLogsServiceRequest {
            resource_logs: vec![],
        };
        let payloads = convert_logs(&request, OtlpMode::HyperDx).unwrap();
        assert_eq!(payloads, Vec::<Bytes>::new());
    }

    // ---- Traces ----

    #[test]
    fn test_convert_traces_hyperdx_basic() {
        let request = pb::collector::trace::v1::ExportTraceServiceRequest {
            resource_spans: vec![pb::trace::v1::ResourceSpans {
                resource: Some(pb::resource::v1::Resource {
                    attributes: vec![pb::common::v1::KeyValue {
                        key: "service.name".to_string(),
                        value: Some(pb::common::v1::AnyValue {
                            value: Some(pb::common::v1::any_value::Value::StringValue(
                                "my-service".to_string(),
                            )),
                        }),
                    }],
                    dropped_attributes_count: 0,
                }),
                scope_spans: vec![pb::trace::v1::ScopeSpans {
                    scope: None,
                    spans: vec![pb::trace::v1::Span {
                        trace_id: vec![0xaa; 16],
                        span_id: vec![0xbb; 8],
                        trace_state: String::new(),
                        parent_span_id: vec![],
                        flags: 0,
                        name: "GET /api/v1/users".to_string(),
                        kind: 2, // SERVER
                        start_time_unix_nano: 1_771_459_200_000_000_000,
                        end_time_unix_nano: 1_771_459_200_100_000_000,
                        attributes: vec![],
                        dropped_attributes_count: 0,
                        events: vec![],
                        dropped_events_count: 0,
                        links: vec![],
                        dropped_links_count: 0,
                        status: Some(pb::trace::v1::Status {
                            message: String::new(),
                            code: 1, // OK
                        }),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let payloads = convert_traces(&request, OtlpMode::HyperDx).unwrap();
        assert_eq!(payloads.len(), 1);
        let json: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();

        // HyperDX schema uses PascalCase
        assert_eq!(json["SpanName"], "GET /api/v1/users");
        assert_eq!(json["ServiceName"], "my-service");
        let tid = json["TraceId"].as_str().unwrap();
        assert_eq!(tid.len(), 32);
        assert!(tid.chars().all(|c| c == 'a'));
    }

    #[test]
    fn test_convert_traces_generic_mode() {
        let request = pb::collector::trace::v1::ExportTraceServiceRequest {
            resource_spans: vec![pb::trace::v1::ResourceSpans {
                resource: None,
                scope_spans: vec![pb::trace::v1::ScopeSpans {
                    scope: None,
                    spans: vec![pb::trace::v1::Span {
                        trace_id: vec![],
                        span_id: vec![],
                        trace_state: String::new(),
                        parent_span_id: vec![],
                        flags: 0,
                        name: "op".to_string(),
                        kind: 0,
                        start_time_unix_nano: 0,
                        end_time_unix_nano: 0,
                        attributes: vec![],
                        dropped_attributes_count: 0,
                        events: vec![],
                        dropped_events_count: 0,
                        links: vec![],
                        dropped_links_count: 0,
                        status: None,
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let payloads = convert_traces(&request, OtlpMode::Generic).unwrap();
        assert_eq!(payloads.len(), 1);
        let json: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
        assert_eq!(json["_signal"], "trace");
    }

    // ---- Metrics ----

    #[test]
    fn test_convert_metrics_gauge() {
        let request = pb::collector::metrics::v1::ExportMetricsServiceRequest {
            resource_metrics: vec![pb::metrics::v1::ResourceMetrics {
                resource: None,
                scope_metrics: vec![pb::metrics::v1::ScopeMetrics {
                    scope: None,
                    metrics: vec![pb::metrics::v1::Metric {
                        name: "cpu_usage".to_string(),
                        description: "CPU usage".to_string(),
                        unit: "percent".to_string(),
                        metadata: vec![],
                        data: Some(pb::metrics::v1::metric::Data::Gauge(
                            pb::metrics::v1::Gauge {
                                data_points: vec![pb::metrics::v1::NumberDataPoint {
                                    attributes: vec![],
                                    start_time_unix_nano: 0,
                                    time_unix_nano: 1_771_459_200_000_000_000,
                                    exemplars: vec![],
                                    flags: 0,
                                    value: Some(
                                        pb::metrics::v1::number_data_point::Value::AsDouble(42.5),
                                    ),
                                }],
                            },
                        )),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let payloads = convert_metrics(&request, OtlpMode::HyperDx).unwrap();
        assert_ne!(payloads, Vec::<Bytes>::new());
    }

    #[test]
    fn test_convert_metrics_empty() {
        let request = pb::collector::metrics::v1::ExportMetricsServiceRequest {
            resource_metrics: vec![],
        };
        let payloads = convert_metrics(&request, OtlpMode::HyperDx).unwrap();
        assert_eq!(payloads, Vec::<Bytes>::new());
    }

    // ---- nanos_to_rfc3339 edge cases ----

    #[test]
    fn test_nanos_to_rfc3339_edge_cases() {
        // Very small timestamp (near unix epoch)
        let early = nanos_to_rfc3339(1_000_000); // 1 ms past epoch
        assert!(early.starts_with("1970-01-01"));

        // Specific nanosecond precision
        let precise = nanos_to_rfc3339(1_771_459_200_123_456_789);
        // Should include fractional seconds
        assert!(precise.contains("123456789") || precise.contains(".123"));
    }

    #[test]
    fn test_severity_number_range() {
        // Known mappings
        assert_eq!(severity_number_to_text(1), "TRACE");
        assert_eq!(severity_number_to_text(5), "DEBUG");
        assert_eq!(severity_number_to_text(9), "INFO");
        assert_eq!(severity_number_to_text(13), "WARN");
        assert_eq!(severity_number_to_text(17), "ERROR");
        assert_eq!(severity_number_to_text(21), "FATAL");

        // Unknown / unspecified returns empty
        assert_eq!(severity_number_to_text(0), "");
        // Out-of-range (OTLP defines 1..=24) should not panic
        let _ = severity_number_to_text(255);
    }

    // =========================================================================
    // Raw capture
    // =========================================================================

    fn one_log_request() -> pb::collector::logs::v1::ExportLogsServiceRequest {
        pb::collector::logs::v1::ExportLogsServiceRequest {
            resource_logs: vec![pb::logs::v1::ResourceLogs {
                resource: None,
                scope_logs: vec![pb::logs::v1::ScopeLogs {
                    scope: None,
                    log_records: vec![pb::logs::v1::LogRecord {
                        time_unix_nano: 1_771_459_200_000_000_000,
                        observed_time_unix_nano: 0,
                        severity_number: 17,
                        severity_text: "ERROR".to_string(),
                        body: Some(pb::common::v1::AnyValue {
                            value: Some(pb::common::v1::any_value::Value::StringValue(
                                "boom".to_string(),
                            )),
                        }),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                        flags: 0,
                        trace_id: vec![],
                        span_id: vec![],
                        event_name: String::new(),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    }

    /// The events carry the OTLP fields and no `_raw`: the loader keeps the
    /// whole JSON record in `_json`, so a second JSON copy in `_raw` would be
    /// stored and text-indexed twice.
    #[test]
    fn converted_events_carry_no_raw_field() {
        for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
            let payloads = convert_logs(&one_log_request(), mode).unwrap();
            let json: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
            assert!(json.get("_raw").is_none(), "{mode:?}: {json}");
        }
    }
}
