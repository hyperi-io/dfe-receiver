// Project:   dfe-receiver
// File:      tests/request_memory.rs
// Purpose:   A protobuf request's memory estimate covers what it allocates
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Generated requests for every protobuf listener, each decoded and converted
//! under a counting allocator: the most it held never passes what the walk
//! estimated from its wire form.
//!
//! A test binary of its own because the allocator counts everything in it.
//! `REQUEST_MEMORY_CASES` sets how many requests each listener gets.

#![allow(clippy::unwrap_used)]
#![cfg(feature = "otlp")]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use dfe_receiver::config::{Config, SharedConfig};
use dfe_receiver::error::Result;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::pipeline::reserve::DEFAULT_CAP;
use dfe_receiver::server::budget::{self, Budgeted};
use dfe_receiver::server::otlp::convert::{
    OtlpMode, convert_logs, convert_metrics, convert_traces,
};
use dfe_receiver::server::prometheus_rw::convert::{PrometheusRwMode, write_request_to_json};
use dfe_receiver::server::prometheus_rw::{self, proto};
use dfe_receiver::server::{grpc, otlp};
use otlp::pb::collector::logs::v1::ExportLogsServiceRequest;
use otlp::pb::collector::metrics::v1::ExportMetricsServiceRequest;
use otlp::pb::collector::trace::v1::ExportTraceServiceRequest;
use otlp::pb::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
use otlp::pb::resource::v1::Resource;
use otlp::pb::{logs::v1 as logs, metrics::v1 as metrics, trace::v1 as trace};
use prost::Message;
use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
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
        let unit = ["a", "7", "\u{1}", "\"", "\\", "\n", "\u{e9}", "\u{1f600}"][self.below(8)];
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
    let cases = std::env::var("REQUEST_MEMORY_CASES").map_or(16, |n| n.parse().unwrap());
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

#[test]
fn a_logs_export_holds_no_more_than_its_estimate() {
    for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
        cases(&format!("logs {mode:?}"), |seed| {
            let body = Maker::new(seed).logs().encode_to_vec();
            let estimate = estimate_of::<ExportLogsServiceRequest>(&body).ok()?;
            Some(share(&body, estimate, |r| convert_logs(&r, mode)))
        });
    }
}

#[test]
fn a_trace_export_holds_no_more_than_its_estimate() {
    for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
        cases(&format!("traces {mode:?}"), |seed| {
            let body = Maker::new(seed).traces().encode_to_vec();
            let estimate = estimate_of::<ExportTraceServiceRequest>(&body).ok()?;
            Some(share(&body, estimate, |r| convert_traces(&r, mode)))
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
        let estimate = estimate_of::<ExportTraceServiceRequest>(&body).unwrap();
        for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
            let share = share(&body, estimate, |r| convert_traces(&r, mode));
            println!("nested {byte:?} {mode:?}: {share:.3}");
            assert!(share <= 1.0, "{byte:?} {mode:?}: {share}");
        }
    }
}

#[test]
fn a_metrics_export_holds_no_more_than_its_estimate() {
    for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
        cases(&format!("metrics {mode:?}"), |seed| {
            let body = Maker::new(seed).metrics().encode_to_vec();
            let estimate = estimate_of::<ExportMetricsServiceRequest>(&body).ok()?;
            Some(share(&body, estimate, |r| convert_metrics(&r, mode)))
        });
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
