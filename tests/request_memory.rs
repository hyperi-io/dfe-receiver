// Project:   dfe-receiver
// File:      tests/request_memory.rs
// Purpose:   A request's memory estimate covers what it allocates
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Generated requests for every listener that takes one, each decoded and
//! converted under a counting allocator: the most it held never passes what was
//! estimated from its wire form.
//!
//! A test binary of its own because the allocator counts everything in it.
//! `REQUEST_MEMORY_CASES` sets how many requests each listener gets.

#![allow(clippy::unwrap_used)]
#![cfg(feature = "otlp")]

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use axum::http::header::CONTENT_ENCODING;
use bytes::Bytes;
use dfe_receiver::config::raw_capture::{OversizePolicy, RawCaptureConfig};
use dfe_receiver::config::{Config, SharedConfig, autoparse};
use dfe_receiver::error::Result;
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::pipeline::reserve::DEFAULT_CAP;
use dfe_receiver::server::autoparse::Autoparser;
use dfe_receiver::server::budget::{self, Budgeted, MAX_RECORDS};
use dfe_receiver::server::content_encoding;
use dfe_receiver::server::estimate::{self, Tally};
use dfe_receiver::server::flow::decoder::FlowDecoder;
use dfe_receiver::server::flow::dispatch::ProtocolKind;
use dfe_receiver::server::fluent::convert::fluent_to_json;
use dfe_receiver::server::gelf::convert::gelf_to_json;
use dfe_receiver::server::http::{autoparse_lines, split_batch_body};
use dfe_receiver::server::lumberjack::codec::{CompressedFrames, read_frame};
use dfe_receiver::server::otlp::convert::{
    OtlpMode, convert_logs, convert_metrics, convert_traces,
};
use dfe_receiver::server::prometheus_rw::convert::{PrometheusRwMode, write_request_to_json};
use dfe_receiver::server::prometheus_rw::{self, proto};
use dfe_receiver::server::sflow::decoder::SflowDecoder;
use dfe_receiver::server::splunk_hec::convert::{
    RawMetadata, hec_event_to_json, parse_hec_events, raw_lines, raw_to_json,
};
use dfe_receiver::server::{grpc, otlp, xml};
use otlp::pb::collector::logs::v1::ExportLogsServiceRequest;
use otlp::pb::collector::metrics::v1::ExportMetricsServiceRequest;
use otlp::pb::collector::trace::v1::ExportTraceServiceRequest;
use otlp::pb::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
use otlp::pb::resource::v1::Resource;
use otlp::pb::{logs::v1 as logs, metrics::v1 as metrics, trace::v1 as trace};
use prost::Message;
use prost::encoding::WireType;
use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
use scalo::transport::otlp::OtlpExport;
use tokio_util::sync::CancellationToken;

/// Most messages and bytes of text one generated request is built from, and
/// most bytes the copies of one element may add, about the largest body a
/// listener takes.
const MESSAGES: usize = 60_000;
const TEXT: usize = 4 << 20;
const COPIES: usize = 12 << 20;

/// Builds one request from a seed, leaning on counts either side of a power
/// of two, where a list has just doubled.
struct Maker {
    state: u64,
    messages: usize,
    text: usize,
    copies: usize,
}

impl Maker {
    fn new(seed: u64) -> Self {
        Self {
            state: seed,
            messages: MESSAGES,
            text: TEXT,
            copies: COPIES,
        }
    }

    /// SplitMix64.
    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % n as u64).unwrap()
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    /// A count: usually a few, sometimes thousands.
    fn count(&mut self) -> usize {
        let power = match self.below(12) {
            0..4 => return self.below(3),
            4..9 => self.below(6),
            9..11 => self.below(10),
            _ => self.below(16),
        };
        let near = (1_usize << power) + self.below(3);
        let count = near.saturating_sub(1).min(self.messages);
        self.messages -= count;
        count
    }

    fn list<T>(&mut self, mut make: impl FnMut(&mut Self) -> T) -> Vec<T> {
        let count = self.count();
        // Collected with no spare room: only the wire form is used.
        (0..count).map(|_| make(self)).collect()
    }

    /// Half of all lists hold one element over and over.
    fn records<T: Clone + Message>(&mut self, mut make: impl FnMut(&mut Self) -> T) -> Vec<T> {
        if self.one_in(2) {
            let one = make(self);
            let size = one.encoded_len() + 2;
            let count = self.count().min(self.copies / size);
            self.copies -= count * size;
            return vec![one; count];
        }
        self.list(make)
    }

    fn string(&mut self) -> String {
        let length = match self.below(16) {
            0..2 => 0,
            2..10 => self.below(12),
            10..15 => self.below(200),
            _ => self.below(40_000),
        }
        .min(self.text);
        self.text -= length;
        let unit = [
            "a",
            "7",
            "\u{1}",
            "\"",
            "\\",
            "\n",
            "\u{e9}",
            "\u{1f600}",
            "\u{2028}",
        ][self.below(9)];
        let mut text = unit.repeat(length / unit.len());
        if self.one_in(2) {
            // Distinct, so that keys do not collapse into one.
            text.push_str(&format!("{:x}", self.next() >> 44));
        }
        text
    }

    fn id(&mut self) -> Vec<u8> {
        let length = [0, 8, 16, 16, 300][self.below(5)];
        vec![0xab; length]
    }

    fn number(&mut self) -> f64 {
        [
            0.0,
            1.5,
            0.1,
            -1e300,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::NAN,
            f64::NEG_INFINITY,
        ][self.below(8)]
    }

    fn whole(&mut self) -> u64 {
        let shift = self.below(64);
        self.next() >> shift
    }

    fn value(&mut self, depth: usize) -> AnyValue {
        use any_value::Value;
        let nested = if depth < 4 { 8 } else { 6 };
        let value = match self.below(nested) {
            0 => None,
            1 => Some(Value::BoolValue(true)),
            2 => Some(Value::IntValue(self.whole().cast_signed())),
            3 => Some(Value::DoubleValue(self.number())),
            4 => Some(Value::BytesValue(self.id())),
            5 => Some(Value::StringValue(self.string())),
            6 => Some(Value::ArrayValue(ArrayValue {
                values: self.list(|m| m.value(depth + 1)),
            })),
            _ => Some(Value::KvlistValue(KeyValueList {
                values: self.list(|m| m.pair(depth + 1)),
            })),
        };
        AnyValue { value }
    }

    fn pair(&mut self, depth: usize) -> KeyValue {
        if self.one_in(6) {
            return KeyValue::default();
        }
        KeyValue {
            key: if self.one_in(8) {
                "service.name".to_string()
            } else {
                self.string()
            },
            value: Some(self.value(depth)),
            ..Default::default()
        }
    }

    fn pairs(&mut self) -> Vec<KeyValue> {
        self.list(|m| m.pair(0))
    }

    fn resource(&mut self) -> Option<Resource> {
        (!self.one_in(4)).then(|| Resource {
            attributes: self.pairs(),
            ..Default::default()
        })
    }

    fn scope(&mut self) -> Option<InstrumentationScope> {
        (!self.one_in(4)).then(|| InstrumentationScope {
            name: self.string(),
            version: self.string(),
            attributes: self.pairs(),
            ..Default::default()
        })
    }

    fn logs(&mut self) -> ExportLogsServiceRequest {
        let resource_logs = self.list(|m| logs::ResourceLogs {
            resource: m.resource(),
            scope_logs: m.list(|m| logs::ScopeLogs {
                scope: m.scope(),
                log_records: m.records(|m| logs::LogRecord {
                    time_unix_nano: m.whole(),
                    observed_time_unix_nano: m.whole(),
                    severity_number: 9,
                    severity_text: m.string(),
                    body: Some(m.value(0)),
                    attributes: m.pairs(),
                    trace_id: m.id(),
                    span_id: m.id(),
                    ..Default::default()
                }),
                schema_url: m.string(),
            }),
            schema_url: m.string(),
        });
        ExportLogsServiceRequest { resource_logs }
    }

    fn traces(&mut self) -> ExportTraceServiceRequest {
        let resource_spans = self.list(|m| trace::ResourceSpans {
            resource: m.resource(),
            scope_spans: m.list(|m| trace::ScopeSpans {
                scope: m.scope(),
                spans: m.records(|m| trace::Span {
                    trace_id: m.id(),
                    span_id: m.id(),
                    trace_state: m.string(),
                    parent_span_id: m.id(),
                    name: m.string(),
                    kind: 2,
                    start_time_unix_nano: m.whole(),
                    end_time_unix_nano: m.whole(),
                    attributes: m.pairs(),
                    events: m.records(|m| trace::span::Event {
                        time_unix_nano: m.whole(),
                        name: m.string(),
                        attributes: m.pairs(),
                        ..Default::default()
                    }),
                    links: m.records(|m| trace::span::Link {
                        trace_id: m.id(),
                        span_id: m.id(),
                        trace_state: m.string(),
                        attributes: m.pairs(),
                        ..Default::default()
                    }),
                    status: Some(trace::Status {
                        message: m.string(),
                        code: 1,
                    }),
                    ..Default::default()
                }),
                schema_url: m.string(),
            }),
            schema_url: m.string(),
        });
        ExportTraceServiceRequest { resource_spans }
    }

    fn exemplars(&mut self) -> Vec<metrics::Exemplar> {
        self.records(|m| metrics::Exemplar {
            filtered_attributes: m.pairs(),
            time_unix_nano: m.whole(),
            span_id: m.id(),
            trace_id: m.id(),
            value: Some(metrics::exemplar::Value::AsDouble(m.number())),
        })
    }

    fn number_points(&mut self) -> Vec<metrics::NumberDataPoint> {
        self.records(|m| metrics::NumberDataPoint {
            attributes: m.pairs(),
            start_time_unix_nano: m.whole(),
            time_unix_nano: m.whole(),
            exemplars: m.exemplars(),
            flags: 1,
            value: Some(metrics::number_data_point::Value::AsDouble(m.number())),
        })
    }

    fn data(&mut self) -> metrics::metric::Data {
        use metrics::exponential_histogram_data_point::Buckets;
        use metrics::metric::Data;
        match self.below(5) {
            0 => Data::Gauge(metrics::Gauge {
                data_points: self.number_points(),
            }),
            1 => Data::Sum(metrics::Sum {
                data_points: self.number_points(),
                aggregation_temporality: 2,
                is_monotonic: true,
            }),
            2 => Data::Histogram(metrics::Histogram {
                data_points: self.records(|m| metrics::HistogramDataPoint {
                    attributes: m.pairs(),
                    time_unix_nano: m.whole(),
                    count: m.whole(),
                    sum: Some(m.number()),
                    min: Some(m.number()),
                    max: Some(m.number()),
                    bucket_counts: m.list(Self::whole),
                    explicit_bounds: m.list(Self::number),
                    exemplars: m.exemplars(),
                    ..Default::default()
                }),
                aggregation_temporality: 1,
            }),
            3 => Data::ExponentialHistogram(metrics::ExponentialHistogram {
                data_points: self.records(|m| metrics::ExponentialHistogramDataPoint {
                    attributes: m.pairs(),
                    time_unix_nano: m.whole(),
                    count: m.whole(),
                    sum: Some(m.number()),
                    zero_threshold: m.number(),
                    positive: Some(Buckets {
                        offset: -4,
                        bucket_counts: m.list(Self::whole),
                    }),
                    negative: Some(Buckets {
                        offset: 4,
                        bucket_counts: m.list(Self::whole),
                    }),
                    exemplars: m.exemplars(),
                    ..Default::default()
                }),
                aggregation_temporality: 1,
            }),
            _ => Data::Summary(metrics::Summary {
                data_points: self.records(|m| metrics::SummaryDataPoint {
                    attributes: m.pairs(),
                    time_unix_nano: m.whole(),
                    quantile_values: m.list(|m| metrics::summary_data_point::ValueAtQuantile {
                        quantile: m.number(),
                        value: m.number(),
                    }),
                    ..Default::default()
                }),
            }),
        }
    }

    fn metrics(&mut self) -> ExportMetricsServiceRequest {
        let resource_metrics = self.list(|m| metrics::ResourceMetrics {
            resource: m.resource(),
            scope_metrics: m.list(|m| metrics::ScopeMetrics {
                scope: m.scope(),
                metrics: m.records(|m| metrics::Metric {
                    name: m.string(),
                    description: m.string(),
                    unit: m.string(),
                    metadata: m.pairs(),
                    data: Some(m.data()),
                }),
                schema_url: m.string(),
            }),
            schema_url: m.string(),
        });
        ExportMetricsServiceRequest { resource_metrics }
    }

    fn labels(&mut self) -> Vec<proto::Label> {
        self.list(|m| proto::Label {
            name: if m.one_in(8) {
                "__name__".to_string()
            } else {
                m.string()
            },
            value: m.string(),
        })
    }

    /// Spans, and the deltas they need: each gap is a run of empty buckets.
    fn spans(&mut self) -> (Vec<proto::BucketSpan>, Vec<i64>) {
        let spans: Vec<_> = (0..self.below(5))
            .map(|_| proto::BucketSpan {
                offset: [0, 1, 7, 500, 1000][self.below(5)],
                length: u32::try_from(self.below(9)).unwrap(),
            })
            .collect();
        let count = spans.iter().map(|span| span.length).sum::<u32>();
        (spans, vec![1; count as usize])
    }

    fn write(&mut self) -> proto::WriteRequest {
        proto::WriteRequest {
            timeseries: self.list(|m| proto::TimeSeries {
                labels: m.labels(),
                samples: m.records(|m| proto::Sample {
                    value: m.number(),
                    timestamp: 1_771_459_200_000,
                }),
                exemplars: m.records(|m| proto::Exemplar {
                    labels: m.labels(),
                    value: m.number(),
                    timestamp: 1_771_459_200_000,
                }),
                histograms: m.records(|m| {
                    let (positive_spans, positive_deltas) = m.spans();
                    let (negative_spans, negative_deltas) = m.spans();
                    let custom = m.one_in(4);
                    let float = m.one_in(2);
                    // A float histogram writes each bucket's count, a whole one its change.
                    let written = |deltas: Vec<i64>| {
                        if float {
                            (vec![], vec![2.5; deltas.len()])
                        } else {
                            (deltas, vec![])
                        }
                    };
                    let (positive_deltas, positive_counts) = written(positive_deltas);
                    let (negative_deltas, negative_counts) = written(negative_deltas);
                    proto::Histogram {
                        count: Some(if float {
                            proto::histogram::Count::CountFloat(m.number())
                        } else {
                            proto::histogram::Count::CountInt(m.whole())
                        }),
                        sum: m.number(),
                        schema: if custom { -53 } else { 3 },
                        positive_spans,
                        positive_deltas,
                        positive_counts,
                        negative_spans,
                        negative_deltas,
                        negative_counts,
                        custom_values: if custom { vec![1.5; 5000] } else { vec![] },
                        timestamp: 1_771_459_200_000,
                        ..Default::default()
                    }
                }),
            }),
            metadata: self.list(|m| proto::MetricMetadata {
                r#type: 1,
                metric_family_name: m.string(),
                help: m.string(),
                unit: m.string(),
            }),
        }
    }

    fn event_value(&mut self, depth: usize) -> grpc::pb::event::Value {
        use grpc::pb::event::{ValueArray, ValueMap, value::Kind};
        let nested = if depth < 4 { 9 } else { 7 };
        let kind = match self.below(nested) {
            0 => None,
            1 => Some(Kind::Boolean(false)),
            2 => Some(Kind::Integer(self.whole().cast_signed())),
            3 => Some(Kind::Float(self.number())),
            4 => Some(Kind::RawBytes(vec![0xff; self.below(400)])),
            5 => Some(Kind::RawBytes(self.string().into_bytes())),
            6 => Some(Kind::Timestamp(prost_types::Timestamp {
                seconds: 1_771_459_200,
                nanos: 123_456_789,
            })),
            7 => Some(Kind::Array(ValueArray {
                items: self.list(|m| m.event_value(depth + 1)),
            })),
            _ => Some(Kind::Map(ValueMap {
                fields: self.event_fields(depth + 1),
            })),
        };
        grpc::pb::event::Value { kind }
    }

    fn event_fields(
        &mut self,
        depth: usize,
    ) -> std::collections::HashMap<String, grpc::pb::event::Value> {
        self.list(|m| (m.string(), m.event_value(depth)))
            .into_iter()
            .collect()
    }

    fn event_metric(&mut self) -> grpc::pb::event::Metric {
        use grpc::pb::event::{self, metric::Value};
        let value = match self.below(9) {
            0 => Value::Counter(event::Counter {
                value: self.number(),
            }),
            1 => Value::Set(event::Set {
                values: self.list(Self::string),
            }),
            2 => {
                let count = self.count();
                Value::Distribution1(event::Distribution1 {
                    values: vec![self.number(); count],
                    sample_rates: vec![3; count],
                    statistic: 1,
                })
            }
            3 => Value::Distribution2(event::Distribution2 {
                samples: self.list(|m| event::DistributionSample {
                    value: m.number(),
                    rate: 7,
                }),
                statistic: 0,
            }),
            4 => {
                let count = self.count();
                Value::AggregatedHistogram1(event::AggregatedHistogram1 {
                    buckets: vec![self.number(); count],
                    counts: vec![u32::MAX; count],
                    ..Default::default()
                })
            }
            5 => Value::AggregatedHistogram3(event::AggregatedHistogram3 {
                buckets: self.list(|m| event::HistogramBucket3 {
                    upper_limit: m.number(),
                    count: m.whole(),
                }),
                ..Default::default()
            }),
            6 => {
                let count = self.count();
                Value::AggregatedSummary1(event::AggregatedSummary1 {
                    quantiles: vec![self.number(); count],
                    values: vec![self.number(); count],
                    ..Default::default()
                })
            }
            7 => Value::AggregatedSummary3(event::AggregatedSummary3 {
                quantiles: self.list(|m| event::SummaryQuantile {
                    quantile: m.number(),
                    value: m.number(),
                }),
                ..Default::default()
            }),
            _ => Value::Sketch(event::Sketch {
                sketch: Some(event::sketch::Sketch::AgentDdSketch(
                    event::sketch::AgentDdSketch {
                        k: vec![-1; self.count()],
                        n: vec![9; self.count()],
                        ..Default::default()
                    },
                )),
            }),
        };
        event::Metric {
            name: self.string(),
            tags_v1: self
                .list(|m| (m.string(), m.string()))
                .into_iter()
                .collect(),
            tags_v2: self
                .list(|m| {
                    let values = m.list(|m| event::TagValue {
                        value: Some(m.string()),
                    });
                    (m.string(), event::TagValues { values })
                })
                .into_iter()
                .collect(),
            namespace: self.string(),
            value: Some(value),
            ..Default::default()
        }
    }

    fn push(&mut self) -> grpc::pb::vector::PushEventsRequest {
        use grpc::pb::event::{EventWrapper, Log, Trace, event_wrapper::Event};
        grpc::pb::vector::PushEventsRequest {
            events: self.records(|m| EventWrapper {
                event: Some(match m.below(4) {
                    0 => Event::Log(Log {
                        value: Some(m.event_value(0)),
                        ..Default::default()
                    }),
                    1 => Event::Log(Log {
                        fields: m.event_fields(0),
                        ..Default::default()
                    }),
                    2 => Event::Metric(m.event_metric()),
                    _ => Event::Trace(Trace {
                        fields: m.event_fields(0),
                        ..Default::default()
                    }),
                }),
            }),
        }
    }
}

/// The text and MessagePack bodies.
impl Maker {
    fn quoted(&mut self) -> String {
        serde_json::to_string(&self.string()).unwrap()
    }

    fn write_json(&mut self, depth: usize, out: &mut String) {
        let nested = if depth < 4 { 7 } else { 5 };
        match self.below(nested) {
            0 => out.push_str(["null", "true"][self.below(2)]),
            1 => out.push_str(&self.whole().to_string()),
            2 => out.push_str(["1e300", "2E-5", "0.1", "-1e16"][self.below(4)]),
            3 | 4 => out.push_str(&self.quoted()),
            5 => self.write_all(['[', ']'], out, |m, out| m.write_json(depth + 1, out)),
            _ => self.write_object(depth + 1, out),
        }
    }

    fn write_object(&mut self, depth: usize, out: &mut String) {
        self.write_all(['{', '}'], out, |m, out| {
            out.push_str(&m.quoted());
            out.push(':');
            m.write_json(depth, out);
        });
    }

    /// One element over and over for half the lists, as [`Self::records`] is.
    fn write_all(
        &mut self,
        ends: [char; 2],
        out: &mut String,
        mut write: impl FnMut(&mut Self, &mut String),
    ) {
        out.push(ends[0]);
        let count = self.count();
        let repeats = self.one_in(2);
        let mut one = String::new();
        for index in 0..count {
            if index > 0 {
                out.push(',');
            }
            if repeats && index > 0 {
                if self.copies < one.len() + 1 {
                    out.pop();
                    break;
                }
                self.copies -= one.len() + 1;
            } else {
                one.clear();
                write(self, &mut one);
            }
            out.push_str(&one);
        }
        out.push(ends[1]);
    }

    /// Bytes joined from `lines` of `make`, half of them one over and over.
    fn lines(&mut self, between: &str, mut make: impl FnMut(&mut Self) -> String) -> Vec<u8> {
        let mut lines = Vec::new();
        for _ in 0..=self.below(3) {
            let line = make(self);
            let count = 1 + self.count().min(self.copies / (line.len() + 1));
            self.copies -= (count - 1) * (line.len() + 1);
            lines.resize(lines.len() + count, line);
        }
        lines.join(between).into_bytes()
    }

    fn hec(&mut self) -> Vec<u8> {
        let between = ["\n", ""][self.below(2)];
        self.lines(between, |m| {
            let mut event = r#"{"time":1447828325.123456,"host":"#.to_string();
            event.push_str(&m.quoted());
            if m.one_in(2) {
                event.push_str(r#","fields":"#);
                m.write_object(1, &mut event);
            }
            event.push_str(r#","event":"#);
            if m.one_in(4) {
                event.push('1');
            } else {
                m.write_object(0, &mut event);
            }
            event.push('}');
            event
        })
    }

    /// Lines of text, or of one of the formats a line is parsed as.
    fn text_lines(&mut self) -> Vec<u8> {
        let mut body = self.lines("\n", |m| match m.below(7) {
            0 | 1 => m.string().replace('\n', " "),
            5 => format!("CEF:0|a|b|c|1|name|5|{}", "a=1 ".repeat(m.count())),
            6 => {
                let (name, inner) = ("n".repeat(m.below(400)), "<a/>".repeat(m.count()));
                format!("<e{name}>{inner}</e{name}>")
            }
            2 => {
                let pairs = m.list(|m| format!("k{}={}", m.below(9999), m.below(99)));
                format!("CEF:0|a|b|c|1|name|5|{}", pairs.join(" "))
            }
            3 => {
                let pairs = m.list(|m| format!("k{}={}", m.below(9999), m.below(99)));
                format!("LEEF:1.0|a|b|1|id|{}", pairs.join("\t"))
            }
            _ => String::from_utf8(m.xml()).unwrap().replace('\n', " "),
        });
        if self.one_in(3) {
            // Not UTF-8, so its text isn't its bytes.
            body.iter_mut()
                .filter(|byte| **byte == b'a')
                .for_each(|byte| *byte = 0xff);
        }
        body
    }

    fn write_xml(&mut self, depth: usize, out: &mut String) {
        let name = if self.one_in(3) {
            "n".repeat(1 + self.below(200))
        } else {
            format!("e{}", self.below(3))
        };
        out.push('<');
        out.push_str(&name);
        for index in 0..self.below(4) {
            out.push_str(&format!(" a{index}='{}'", self.below(99)));
        }
        match self.below(if depth < 6 { 4 } else { 2 }) {
            0 => return out.push_str("/>"),
            1 => {
                out.push('>');
                out.push_str(&"t\\".repeat(self.below(200)));
            }
            _ => {
                out.push('>');
                let mut one = String::new();
                self.write_xml(depth + 1, &mut one);
                let count = 1 + self.count().min(self.copies / one.len());
                self.copies -= (count - 1) * one.len();
                out.push_str(&one.repeat(count));
            }
        }
        out.push_str("</");
        out.push_str(&name);
        out.push('>');
    }

    fn xml(&mut self) -> Vec<u8> {
        let mut out = "<feed>".to_string();
        self.write_xml(0, &mut out);
        out.push_str("</feed>");
        out.into_bytes()
    }

    fn unpacked(&mut self, depth: usize) -> rmpv::Value {
        use rmpv::Value;
        match self.below(if depth < 4 { 9 } else { 7 }) {
            0 => Value::Nil,
            1 => Value::from(self.whole()),
            2 => Value::F64(self.number()),
            3 => Value::F32(1e-30),
            4 => Value::Binary(vec![0xff; self.below(400)]),
            5 => Value::from(self.string()),
            // A string that isn't UTF-8, which only the wire can hold.
            6 => {
                let length = u8::try_from(self.below(256)).unwrap();
                let mut text = vec![0xd9, length];
                text.resize(2 + usize::from(length), 0xff);
                rmpv::decode::read_value(&mut &text[..]).unwrap()
            }
            7 => Value::Array(self.repeated(|m| m.unpacked(depth + 1))),
            _ => self.unpacked_map(depth + 1),
        }
    }

    fn unpacked_map(&mut self, depth: usize) -> rmpv::Value {
        rmpv::Value::Map(self.repeated(|m| {
            let key = if m.one_in(12) {
                m.unpacked(depth)
            } else {
                rmpv::Value::from(m.string())
            };
            (key, m.unpacked(depth))
        }))
    }

    fn repeated<T: Clone>(&mut self, mut make: impl FnMut(&mut Self) -> T) -> Vec<T> {
        if self.one_in(2) {
            let one = make(self);
            return vec![one; self.count().min(2000)];
        }
        self.list(make)
    }

    fn entries(&mut self) -> Vec<rmpv::Value> {
        self.repeated(|m| rmpv::Value::Array(vec![1_700_000_000.into(), m.unpacked_map(0)]))
    }
}

/// Every record of `request`, converted.
fn push_to_json(request: &grpc::pb::vector::PushEventsRequest) -> Result<Vec<Bytes>> {
    request
        .events
        .iter()
        .map(grpc::convert::event_wrapper_to_json)
        .collect()
}

fn estimate_of<T: Budgeted>(body: &[u8]) -> Result<usize> {
    budget::admit(body, T::shape(), T::WHAT, DEFAULT_CAP)
}

/// Decode and convert `body` as a listener does: the most it held, as a share
/// of `estimate`.
#[allow(clippy::cast_precision_loss)]
fn share<T: Message + Default>(
    body: &[u8],
    estimate: usize,
    convert: impl Fn(T) -> Result<Vec<Bytes>>,
) -> f64 {
    let info = allocation_counter::measure(|| {
        let held = body.to_vec();
        let request = T::decode(&held[..]).unwrap();
        drop(held);
        // A record the converter refuses ends the request there.
        let _ = std::hint::black_box(convert(request));
    });
    info.bytes_max as f64 / estimate as f64
}

/// Run `case`, the share of its estimate one request held, on each seed. A
/// request past the cap is never decoded, so it has none.
fn cases(name: &str, case: impl Fn(u64) -> Option<f64>) {
    let nightly = std::env::var("GITHUB_EVENT_NAME").is_ok_and(|event| event == "schedule");
    let cases = if nightly { 256 } else { 16 };
    let cases = std::env::var("REQUEST_MEMORY_CASES").map_or(cases, |n| n.parse().unwrap());
    let mut held: Vec<(f64, u64)> = (0..cases)
        .filter_map(|seed| Some((case(seed)?, seed)))
        .collect();
    held.sort_by(|a, b| b.0.total_cmp(&a.0));
    let over: Vec<_> = held.iter().take_while(|(share, _)| *share > 1.0).collect();
    assert!(
        over.is_empty(),
        "{name}: {} of {} past their estimate, as (share, seed) {:.3?}",
        over.len(),
        held.len(),
        &over[..over.len().min(8)]
    );
    assert!(
        held.len() * 2 >= cases as usize,
        "{name}: {} of {cases} admitted, too few to say anything",
        held.len()
    );
    println!(
        "{name}: {} of {cases} requests admitted, closest {:.3?}",
        held.len(),
        held.first()
    );
}

/// Decode `body`, then convert it as both OTLP ports do: the most it held, as a
/// share of what is reserved. A request past the cap is never converted.
#[allow(clippy::cast_precision_loss)]
fn converting(body: &[u8], decode: fn(&[u8]) -> OtlpExport, mode: OtlpMode) -> Option<f64> {
    let mut export = None;
    let info = allocation_counter::measure(|| export = Some(decode(body)));
    let (export, held) = (export?, usize::try_from(info.bytes_current).unwrap());
    let reserved = otlp::estimate::request_bytes(&export, held, mode);
    if reserved > DEFAULT_CAP {
        return None;
    }
    let info = allocation_counter::measure(|| {
        let records = match &export {
            OtlpExport::Logs(logs) => convert_logs(logs, mode),
            OtlpExport::Traces(traces) => convert_traces(traces, mode),
            OtlpExport::Metrics(metrics) => convert_metrics(metrics, mode),
            _ => unreachable!("the tests make no other export"),
        };
        // A record the converter refuses ends the request there.
        let _ = std::hint::black_box(records);
    });
    Some((held as f64 + info.bytes_max as f64) / reserved as f64)
}

fn decoded_logs(body: &[u8]) -> OtlpExport {
    OtlpExport::Logs(Message::decode(body).unwrap())
}

fn decoded_traces(body: &[u8]) -> OtlpExport {
    OtlpExport::Traces(Message::decode(body).unwrap())
}

fn decoded_metrics(body: &[u8]) -> OtlpExport {
    OtlpExport::Metrics(Message::decode(body).unwrap())
}

#[test]
fn a_decoded_export_converts_in_no_more_than_is_reserved() {
    for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
        cases(&format!("decoded logs {mode:?}"), |seed| {
            converting(&Maker::new(seed).logs().encode_to_vec(), decoded_logs, mode)
        });
        cases(&format!("decoded traces {mode:?}"), |seed| {
            let body = Maker::new(seed).traces().encode_to_vec();
            converting(&body, decoded_traces, mode)
        });
        cases(&format!("decoded metrics {mode:?}"), |seed| {
            let body = Maker::new(seed).metrics().encode_to_vec();
            converting(&body, decoded_metrics, mode)
        });
    }
}

/// One span under a resource whose nested attribute is most of the request,
/// its JSON just past the size a buffer doubles at.
#[test]
fn a_nested_attribute_is_estimated_as_the_string_it_becomes() {
    for byte in ['x', '"', '\u{1}'] {
        let byte = byte.to_string();
        let count = (1 << 17) / budget::json_len(byte.as_bytes()) + 1;
        let text = any_value::Value::StringValue(byte.repeat(count));
        let entry = |value| KeyValue {
            key: "key".into(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        };
        let list = KeyValueList {
            values: vec![entry(text)],
        };
        let resource = Resource {
            attributes: vec![entry(any_value::Value::KvlistValue(list))],
            ..Default::default()
        };
        let request = ExportTraceServiceRequest {
            resource_spans: vec![trace::ResourceSpans {
                resource: Some(resource),
                scope_spans: vec![trace::ScopeSpans {
                    spans: vec![trace::Span::default()],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let body = request.encode_to_vec();
        for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
            let share = converting(&body, decoded_traces, mode).unwrap();
            println!("nested {byte:?} {mode:?}: {share:.3}");
            assert!(share <= 1.0, "{byte:?} {mode:?}: {share}");
        }
    }
}

/// What a resource says is written once for each data point and never copied
/// for a scope.
#[test]
fn a_scope_does_not_copy_its_resource() {
    let large = "x".repeat(1 << 20);
    let resource = Resource {
        attributes: vec![KeyValue {
            key: "key".into(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(large.clone())),
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![metrics::ResourceMetrics {
            resource: Some(resource),
            scope_metrics: vec![metrics::ScopeMetrics::default(); 100],
            schema_url: large,
        }],
    };
    for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
        let info = allocation_counter::measure(|| {
            assert_eq!(convert_metrics(&request, mode).unwrap().len(), 0);
        });
        assert!(info.bytes_total < 4 << 20, "{mode:?}: {info:?}");
    }
}

#[test]
fn a_write_request_holds_no_more_than_its_estimate() {
    for mode in [
        PrometheusRwMode::Native,
        PrometheusRwMode::OTel,
        PrometheusRwMode::HyperDx,
    ] {
        cases(&format!("remote write {mode:?}"), |seed| {
            let body = Maker::new(seed).write().encode_to_vec();
            let estimate = prometheus_rw::admit(&body, DEFAULT_CAP).ok()?;
            Some(share(&body, estimate, |r| write_request_to_json(r, mode)))
        });
    }
}

#[test]
fn a_vector_push_holds_no_more_than_its_estimate() {
    cases("vector push", |seed| {
        let body = Maker::new(seed).push().encode_to_vec();
        let estimate = estimate_of::<grpc::pb::vector::PushEventsRequest>(&body).ok()?;
        let convert = |r: grpc::pb::vector::PushEventsRequest| push_to_json(&r);
        let share = share(&body, estimate, convert);
        if share > 1.0 {
            // A map is written in random order, so the seed alone can't rebuild it.
            let kept = format!("{}/push-{seed}.pb", env!("CARGO_TARGET_TMPDIR"));
            std::fs::write(&kept, &body).unwrap();
            println!("seed {seed} is kept at {kept}");
        }
        Some(share)
    });
}

/// The most `convert` held beside `body`, as a share of `estimate`.
#[allow(clippy::cast_precision_loss)]
fn share_of<T>(body: &Bytes, estimate: usize, convert: impl Fn(&Bytes) -> T) -> Option<f64> {
    if estimate > DEFAULT_CAP {
        return None;
    }
    let info = allocation_counter::measure(|| {
        // A record the converter refuses ends the request there.
        drop(std::hint::black_box(convert(body)));
    });
    Some((info.bytes_max as f64 + body.len() as f64) / estimate as f64)
}

#[test]
fn a_json_batch_holds_no_more_than_its_estimate() {
    cases("json batch", |seed| {
        let mut maker = Maker::new(seed);
        let body = if maker.one_in(2) {
            let mut body = String::new();
            maker.write_all(['[', ']'], &mut body, |m, out| m.write_object(0, out));
            if maker.one_in(2) {
                body = format!(r#"{{"events":{body}}}"#);
            }
            body.into()
        } else {
            maker.lines("\n", |m| {
                let mut line = String::new();
                m.write_object(0, &mut line);
                line
            })
        };
        let body = Bytes::from(body);
        share_of(&body, estimate::batch_rows(&body), split_batch_body)
    });
}

#[test]
fn a_hec_event_request_holds_no_more_than_its_estimate() {
    cases("hec events", |seed| {
        let body = Bytes::from(Maker::new(seed).hec());
        share_of(&body, estimate::hec_events(&body), |body| {
            let records = parse_hec_events(body)?.into_iter().map(hec_event_to_json);
            records.collect::<Result<Vec<Bytes>>>()
        })
    });
}

#[test]
fn a_gelf_message_holds_no_more_than_its_estimate() {
    cases("gelf", |seed| {
        let mut maker = Maker::new(seed);
        let mut body = r#"{"version":"1.1","host":"h","short_message":"#.to_string();
        if maker.one_in(3) {
            maker.write_object(0, &mut body);
        } else {
            body.push_str(&maker.quoted());
        }
        body.push_str(r#","_more":"#);
        maker.write_object(0, &mut body);
        body.push('}');
        let body = Bytes::from(body);
        share_of(&body, estimate::gelf(&body), |body| gelf_to_json(body))
    });
}

#[test]
fn a_hec_raw_request_holds_no_more_than_its_estimate() {
    for (captured, parsed) in [(false, false), (true, false), (true, true)] {
        let capture = RawCaptureConfig::new(captured, 0, OversizePolicy::Truncate);
        let capture = capture.resolve(&RawCaptureConfig::default());
        let parser = Autoparser::build(&parsing(parsed), &autoparse::HEC_RAW).unwrap();
        cases(&format!("hec raw {captured} {parsed}"), |seed| {
            let mut maker = Maker::new(seed);
            let metadata = RawMetadata {
                host: maker.one_in(2).then(|| maker.string()),
                source: maker.one_in(2).then(|| maker.string()),
                ..Default::default()
            };
            let body = Bytes::from(maker.text_lines());
            let copied = metadata.copied_bytes();
            let estimate = estimate::hec_lines(&body, copied, captured, parsed);
            share_of(&body, estimate, |body| {
                raw_lines(body, &metadata)?
                    .into_iter()
                    .map(|line| raw_to_json(line, &metadata, capture, parser.as_deref()))
                    .collect::<Result<Vec<Bytes>>>()
            })
        });
    }
}

fn parsing(enabled: bool) -> autoparse::AutoparseConfig {
    autoparse::AutoparseConfig {
        enabled,
        ..Default::default()
    }
}

#[test]
fn a_parsed_text_request_holds_no_more_than_its_estimate() {
    let parser = Autoparser::build(&parsing(true), &autoparse::INGEST).unwrap();
    let parser = parser.unwrap();
    cases("parsed lines", |seed| {
        let body = Bytes::from(Maker::new(seed).text_lines());
        let estimate = estimate::parsed_lines(&body);
        share_of(&body, estimate, |body| autoparse_lines(&parser, body))
    });
}

#[test]
fn an_xml_request_holds_no_more_than_its_estimate() {
    let reader = Arc::new(xml::reader(&Config::default().server.xml, 1 << 20));
    cases("xml", |seed| {
        let body = Bytes::from(Maker::new(seed).xml());
        share_of(&body, estimate::xml_records(&body, &reader), |body| {
            xml::records(body, &reader, MAX_RECORDS, "http", &Metrics::default())
        })
    });
}

/// Each Fluent mode against its estimate, and the decode on its own against
/// what is held before the entries are counted.
#[test]
fn a_fluent_message_holds_no_more_than_its_estimate() {
    use rmpv::Value;
    let packed_len = |value: &Value| {
        let mut bytes = Vec::new();
        rmpv::encode::write_value(&mut bytes, value).unwrap();
        bytes
    };
    for mode in ["message", "forward", "packed"] {
        cases(&format!("fluent {mode}"), |seed| {
            let mut maker = Maker::new(seed);
            let tag = maker.string();
            let mut entries = 1;
            let mut blob = Vec::new();
            let message = match mode {
                "message" => vec![Value::from(tag.clone()), 7.into(), maker.unpacked_map(0)],
                "forward" => {
                    let list = maker.entries();
                    entries = list.len();
                    vec![Value::from(tag.clone()), Value::Array(list)]
                }
                _ => {
                    let list = maker.entries();
                    entries = list.len();
                    blob = list.iter().flat_map(packed_len).collect();
                    vec![Value::from(tag.clone()), Value::Binary(blob.clone())]
                }
            };
            let body = Bytes::from(packed_len(&Value::Array(message)));
            let tally = Tally::of(&body);
            let estimate = match mode {
                "message" => tally.message(tag.as_bytes()),
                "forward" => tally.forward(tag.as_bytes(), entries),
                _ => Tally::packed(tally.decoded, &blob, tag.as_bytes(), entries),
            };
            let decode = |body: &Bytes| rmpv::decode::read_value(&mut &body[..]).unwrap();
            let decoded = share_of(&body, tally.decoded, decode)?;
            assert!(decoded <= 1.0, "{mode} {seed}: decodes to {decoded}");
            share_of(&body, estimate, |body| {
                fluent_to_json(&decode(body), 32 << 20)
            })
        });
    }
}

/// A request with one part of it `LONG` is refused in a short text, and in no
/// more memory than `copies` of that part.
#[allow(clippy::cast_precision_loss)]
fn refused_briefly(what: &str, copies: f64, read: impl Fn() -> std::result::Result<(), String>) {
    let mut refused = Ok(());
    let info = allocation_counter::measure(|| refused = read());
    let text = refused.expect_err(what);
    let start: String = text.chars().take(80).collect();
    assert!(
        text.len() < 1024,
        "{what}: {} bytes of `{start}`",
        text.len()
    );
    let held = info.bytes_total as f64 / LONG as f64;
    assert!(held < copies, "{what}: {held:.1} copies for `{start}`");
}

const LONG: usize = 1 << 20;

/// A refusal costs the listener next to nothing, whichever part of the request
/// is at fault and however long that part is.
#[test]
fn a_refusal_does_not_repeat_the_request() {
    use rmpv::Value;
    let text = "x".repeat(LONG);

    let bare = serde_json::Value::from(text.as_str()).to_string();
    refused_briefly("gelf", 0.1, || {
        gelf_to_json(bare.as_bytes())
            .map(drop)
            .map_err(|e| e.to_string())
    });
    let list = format!("[1{}]", ",1".repeat(LONG / 2));
    let escaped = format!(r#""\n{text}""#);
    let after_one = format!(r#"{{"event":"e"}}{bare}"#);
    let mut hec = vec![bare.clone(), escaped.clone(), after_one];
    for field in ["time", "fields"] {
        let wrong = [&bare, &escaped, &list];
        hec.extend(wrong.map(|long| format!(r#"{{"event":"e","{field}":{long}}}"#)));
    }
    refused_briefly("gelf escaped", 0.1, || {
        gelf_to_json(escaped.as_bytes())
            .map(drop)
            .map_err(|e| e.to_string())
    });
    for (at, body) in hec.iter().enumerate() {
        refused_briefly(&format!("hec {at}"), 0.1, || {
            parse_hec_events(body.as_bytes())
                .map(drop)
                .map_err(|e| e.to_string())
        });
    }

    let mut headers = axum::http::HeaderMap::new();
    headers.insert(CONTENT_ENCODING, text.parse().unwrap());
    refused_briefly("content encoding", 0.1, || {
        content_encoding::decode(&headers, &[], LONG)
            .map(drop)
            .map_err(|e| e.to_string())
    });

    let unreadable = vec![0xff; LONG];
    refused_briefly("otlp", 0.1, || {
        ExportLogsServiceRequest::decode(&unreadable[..])
            .map(drop)
            .map_err(|e| e.to_string())
    });
    refused_briefly("remote write", 0.1, || {
        prometheus_rw::decompress(&unreadable)
            .map(drop)
            .map_err(|e| e.to_string())
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    refused_briefly("lumberjack", 0.1, || {
        runtime
            .block_on(read_frame(&mut &unreadable[..]))
            .map(drop)
            .map_err(|e| e.to_string())
    });
    // Past the first frame, or the first field, of a request that begins well.
    let mut block = b"2J\0\0\0\x01\0\0\0\x02{}2?".to_vec();
    block.extend_from_slice(&unreadable);
    let mut deflated = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::none());
    std::io::Write::write_all(&mut deflated, &block).unwrap();
    let block = deflated.finish().unwrap();
    refused_briefly("lumberjack block", 0.1, || {
        CompressedFrames::new(&block)
            .collect::<Result<Vec<_>>>()
            .map(drop)
            .map_err(|e| e.to_string())
    });
    // A string field that isn't UTF-8, inside the messages named.
    let not_text = |field: u32, inside: &[u32]| {
        let mut wire = unreadable.clone();
        for &tag in std::iter::once(&field).chain(inside) {
            let mut outer = Vec::new();
            prost::encoding::encode_key(tag, WireType::LengthDelimited, &mut outer);
            prost::encoding::encode_varint(wire.len() as u64, &mut outer);
            outer.append(&mut wire);
            wire = outer;
        }
        wire
    };
    // A scope's schema URL, and a label's value.
    let export = not_text(3, &[2, 1]);
    refused_briefly("otlp text", 1.5, || {
        ExportLogsServiceRequest::decode(&export[..])
            .map(drop)
            .map_err(|e| e.to_string())
    });
    let write = not_text(2, &[1, 1]);
    refused_briefly("remote write text", 1.5, || {
        proto::WriteRequest::decode(&write[..])
            .map(drop)
            .map_err(|e| e.to_string())
    });
    refused_briefly("sflow", 0.1, || {
        SflowDecoder::new()
            .decode(
                &unreadable,
                Ipv4Addr::LOCALHOST.into(),
                ProtocolKind::SflowV5,
            )
            .map(drop)
            .map_err(|e| e.to_string())
    });

    let options = |codec: Value| Value::Map(vec![("compressed".into(), codec)]);
    let valid = [
        Value::from("tag"),
        Value::Binary(Vec::new()),
        options("text".into()),
    ];
    for long in [
        Value::from(text.as_str()),
        Value::Binary(text.clone().into_bytes()),
        Value::Array(vec![text.as_str().into()]),
        Value::Map(vec![(text.as_str().into(), text.as_str().into())]),
    ] {
        if !matches!(long, Value::Map(_)) {
            let message = Value::Array(vec!["tag".into(), 1.into(), long.clone()]);
            refused_briefly("fluent record", 0.1, || {
                fluent_to_json(&message, 32 << 20)
                    .map(drop)
                    .map_err(|e| e.to_string())
            });
        }
        for at in 0..=valid.len() {
            // A long tag, a list of entries, a record and unread options are all taken.
            if matches!(
                (at, &long),
                (0, Value::String(_)) | (1, Value::Array(_) | Value::Map(_)) | (2, _)
            ) {
                continue;
            }
            let mut message = valid.to_vec();
            if let Some(part) = message.get_mut(at) {
                *part = long.clone();
            } else {
                message[2] = options(long.clone());
            }
            let message = Value::Array(message);
            refused_briefly(&format!("fluent {at}"), 0.1, || {
                fluent_to_json(&message, 32 << 20)
                    .map(drop)
                    .map_err(|e| e.to_string())
            });
        }
    }

    let metric = grpc::pb::event::EventWrapper {
        event: Some(grpc::pb::event::event_wrapper::Event::Metric(
            grpc::pb::event::Metric {
                name: text.clone(),
                ..Default::default()
            },
        )),
    };
    refused_briefly("vector", 0.1, || {
        grpc::convert::event_wrapper_to_json(&metric)
            .map(drop)
            .map_err(|e| e.to_string())
    });

    // What the reader itself holds of a record is in this figure too.
    let reader = Arc::new(xml::reader(&Config::default().server.xml, 8 << 20));
    let whole = format!(r#"<r><{text} a="{text}">{text}</{text}></r>"#);
    for parts in 1..8 {
        let cut = &whole.as_bytes()[..whole.len() * parts / 8];
        refused_briefly(&format!("xml {parts}"), 32.0, || {
            xml::records(cut, &reader, MAX_RECORDS, "http", &Metrics::default())
                .map(drop)
                .map_err(|e| e.to_string())
        });
    }
}

/// The second of two requests is weighed against what the kernel says is used
/// and all that the first has still to allocate.
#[tokio::test]
async fn two_requests_are_both_taken_only_where_both_fit() {
    const FIRST: usize = 40 << 20;
    const SECOND: usize = 30 << 20;
    const USED: usize = 20 << 20;
    let both = USED + FIRST + SECOND;
    for (limit, taken) in [(both, true), (both - 1, false)] {
        let usage = tempfile::tempdir().unwrap();
        let current = usage.path().join("memory.current");
        std::fs::write(&current, "0").unwrap();
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: limit as u64,
                pressure_threshold: 1.0,
                ..Default::default()
            },
            UsageSource::CgroupV2(usage.path().to_path_buf()),
        );
        let mut config = Config::default();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".into();
        config.routing.dlq.enabled = false;
        let pipeline = PipelineState::with_governor(
            SharedConfig::new(config),
            CancellationToken::new(),
            None,
            Some(Arc::new(guard)),
        )
        .await
        .unwrap();

        let _under_way = pipeline.reserve(FIRST).unwrap();
        std::fs::write(&current, USED.to_string()).unwrap();
        // Past the guard's own cache of its reading.
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(pipeline.reserve(SECOND).is_ok(), taken, "limit {limit}");
    }
}
