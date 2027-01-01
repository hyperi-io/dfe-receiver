// Project:   dfe-receiver
// File:      src/server/otlp/convert_metric_detail_tests.rs
// Purpose:   OTLP metric detail reaches the record, under the metric tables' names
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

use serde_json::{Value, json};

use super::convert::{OtlpMode, convert_metrics};
use super::pb;
use super::pb::metrics::v1::{
    AggregationTemporality, Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge,
    Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    Summary, SummaryDataPoint, exponential_histogram_data_point::Buckets, metric::Data,
    number_data_point, summary_data_point::ValueAtQuantile,
};

const NOW: u64 = 1_771_459_200_000_000_000;

fn exemplar() -> Exemplar {
    Exemplar {
        filtered_attributes: vec![pb::common::v1::KeyValue {
            key: "route".to_string(),
            value: Some(pb::common::v1::AnyValue {
                value: Some(pb::common::v1::any_value::Value::StringValue("/api".into())),
            }),
            ..Default::default()
        }],
        time_unix_nano: NOW + 500_000_000,
        span_id: vec![0xde, 0xf4, 0x56, 0x00, 0x00, 0x00, 0x00, 0x01],
        trace_id: vec![0xab; 16],
        value: Some(pb::metrics::v1::exemplar::Value::AsDouble(0.95)),
    }
}

fn number_point() -> NumberDataPoint {
    NumberDataPoint {
        time_unix_nano: NOW,
        exemplars: vec![exemplar()],
        value: Some(number_data_point::Value::AsDouble(1.0)),
        ..NumberDataPoint::default()
    }
}

fn records(data: Data, mode: OtlpMode) -> Vec<Value> {
    let request = pb::collector::metrics::v1::ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![Metric {
                    name: "latency_seconds".to_string(),
                    data: Some(data),
                    ..Metric::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    convert_metrics(&request, mode)
        .expect("converts")
        .iter()
        .map(|payload| serde_json::from_slice(payload).expect("JSON"))
        .collect()
}

/// A histogram's buckets reach the record in both modes, keyed as remote write
/// keys them: the explicit bounds, or both sides of zero and its threshold.
#[test]
fn a_histogram_carries_its_buckets() {
    let point = ExponentialHistogramDataPoint {
        time_unix_nano: NOW,
        count: 7,
        sum: Some(12.5),
        scale: 2,
        zero_count: 1,
        zero_threshold: 0.001,
        positive: Some(Buckets {
            offset: 3,
            bucket_counts: vec![2, 0, 3],
        }),
        negative: Some(Buckets {
            offset: -1,
            bucket_counts: vec![1],
        }),
        ..ExponentialHistogramDataPoint::default()
    };
    let exponential = Data::ExponentialHistogram(ExponentialHistogram {
        data_points: vec![point],
        aggregation_temporality: 0,
    });
    let explicit = Data::Histogram(Histogram {
        data_points: vec![HistogramDataPoint {
            bucket_counts: vec![4, 0, u64::MAX],
            explicit_bounds: vec![0.5, f64::INFINITY],
            ..HistogramDataPoint::default()
        }],
        aggregation_temporality: 0,
    });
    let cases = [
        (
            OtlpMode::Generic,
            &explicit,
            json!({"bucket_counts": [4, 0, u64::MAX], "explicit_bounds": [0.5, null]}),
        ),
        (
            OtlpMode::HyperDx,
            &explicit,
            json!({"BucketCounts": [4, 0, u64::MAX], "ExplicitBounds": [0.5, null]}),
        ),
        (
            OtlpMode::Generic,
            &exponential,
            json!({
                "positive_offset": 3, "positive_bucket_counts": [2, 0, 3],
                "negative_offset": -1, "negative_bucket_counts": [1],
                "zero_threshold": 0.001,
            }),
        ),
        (
            OtlpMode::HyperDx,
            &exponential,
            json!({
                "PositiveOffset": 3, "PositiveBucketCounts": [2, 0, 3],
                "NegativeOffset": -1, "NegativeBucketCounts": [1],
            }),
        ),
    ];
    for (mode, data, want) in cases {
        let got = records(data.clone(), mode);
        assert_eq!(got.len(), 1, "{mode:?}");
        for (key, value) in want.as_object().unwrap() {
            assert_eq!(&got[0][key], value, "{mode:?}: {key} in {}", got[0]);
        }
    }
}

/// Every data point that carries exemplars keeps them on its record: the
/// trace and span ids as hex, the filtered attributes beside them.
#[test]
fn every_kind_of_data_point_keeps_its_exemplars() {
    let kinds = [
        (
            "gauge",
            Data::Gauge(Gauge {
                data_points: vec![number_point()],
            }),
        ),
        (
            "sum",
            Data::Sum(Sum {
                data_points: vec![number_point()],
                ..Sum::default()
            }),
        ),
        (
            "histogram",
            Data::Histogram(Histogram {
                data_points: vec![HistogramDataPoint {
                    time_unix_nano: NOW,
                    count: 1,
                    exemplars: vec![exemplar()],
                    ..HistogramDataPoint::default()
                }],
                aggregation_temporality: 0,
            }),
        ),
        (
            "exponential histogram",
            Data::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![ExponentialHistogramDataPoint {
                    time_unix_nano: NOW,
                    count: 1,
                    exemplars: vec![exemplar()],
                    ..ExponentialHistogramDataPoint::default()
                }],
                aggregation_temporality: 0,
            }),
        ),
    ];
    let trace_id = "ab".repeat(16);
    for (kind, data) in kinds {
        let generic = records(data.clone(), OtlpMode::Generic);
        let exemplars = &generic[0]["exemplars"];
        assert_eq!(exemplars[0]["value"], 0.95, "{kind}: {}", generic[0]);
        assert_eq!(exemplars[0]["trace_id"], trace_id, "{kind}");
        assert_eq!(exemplars[0]["span_id"], "def4560000000001", "{kind}");
        assert_eq!(exemplars[0]["attributes"]["route"], "/api", "{kind}");

        let hyperdx = records(data, OtlpMode::HyperDx);
        assert_eq!(hyperdx[0]["Exemplars.Value"], json!([0.95]), "{kind}");
        assert_eq!(hyperdx[0]["Exemplars.TraceId"], json!([trace_id]), "{kind}");
        assert_eq!(
            hyperdx[0]["Exemplars.SpanId"],
            json!(["def4560000000001"]),
            "{kind}"
        );
        assert_eq!(
            hyperdx[0]["Exemplars.FilteredAttributes"],
            json!([{"route": "/api"}]),
            "{kind}"
        );
        assert_eq!(
            hyperdx[0]["Exemplars.TimeUnix"],
            json!(["2026-02-19 00:00:00.500000000"]),
            "{kind}"
        );
    }
}

/// `data` under each of two scopes of each of two resources, with every shared
/// value set.
fn two_resources_of_two_scopes(
    data: Data,
) -> pb::collector::metrics::v1::ExportMetricsServiceRequest {
    let text = |v: &str| pb::common::v1::KeyValue {
        key: v.to_string(),
        value: Some(pb::common::v1::AnyValue {
            value: Some(pb::common::v1::any_value::Value::StringValue(v.into())),
        }),
        ..Default::default()
    };
    let scope = ScopeMetrics {
        scope: Some(pb::common::v1::InstrumentationScope {
            name: "meter".to_string(),
            version: "1.2".to_string(),
            attributes: vec![text("team")],
            dropped_attributes_count: 3,
            ..Default::default()
        }),
        metrics: vec![Metric {
            name: "latency".to_string(),
            description: "time taken".to_string(),
            unit: "s".to_string(),
            data: Some(data),
            ..Metric::default()
        }],
        schema_url: "https://scope.example".to_string(),
    };
    let resource = |attribute: &str| ResourceMetrics {
        resource: Some(pb::resource::v1::Resource {
            attributes: vec![text(attribute)],
            ..Default::default()
        }),
        scope_metrics: vec![scope.clone(); 2],
        schema_url: "https://resource.example".to_string(),
    };
    pb::collector::metrics::v1::ExportMetricsServiceRequest {
        resource_metrics: vec![resource("service.name"), resource("host")],
    }
}

/// Every column of the metric tables, for each kind of metric, in the record.
#[test]
fn every_kind_of_metric_fills_its_table_columns() {
    let start = NOW - 60_000_000_000;
    let number = NumberDataPoint {
        start_time_unix_nano: start,
        time_unix_nano: NOW,
        flags: 1,
        ..NumberDataPoint::default()
    };
    let histogram = HistogramDataPoint {
        start_time_unix_nano: start,
        time_unix_nano: NOW,
        flags: 1,
        ..HistogramDataPoint::default()
    };
    let exponential = ExponentialHistogramDataPoint {
        start_time_unix_nano: start,
        time_unix_nano: NOW,
        flags: 1,
        ..ExponentialHistogramDataPoint::default()
    };
    let summary = SummaryDataPoint {
        start_time_unix_nano: start,
        time_unix_nano: NOW,
        flags: 1,
        quantile_values: vec![ValueAtQuantile {
            quantile: 0.5,
            value: 2.0,
        }],
        ..SummaryDataPoint::default()
    };
    let delta = AggregationTemporality::Delta as i32;
    let cumulative = AggregationTemporality::Cumulative as i32;
    assert_eq!((delta, cumulative), (1, 2), "the OTLP wire values");

    let cases = [
        (
            Data::Gauge(Gauge {
                data_points: vec![number.clone()],
            }),
            json!({}),
            json!({}),
        ),
        (
            Data::Sum(Sum {
                data_points: vec![number],
                aggregation_temporality: delta,
                is_monotonic: true,
            }),
            json!({"AggregationTemporality": 1, "IsMonotonic": true}),
            json!({"aggregation_temporality": 1, "is_monotonic": true}),
        ),
        (
            Data::Histogram(Histogram {
                data_points: vec![histogram],
                aggregation_temporality: cumulative,
            }),
            json!({"AggregationTemporality": 2}),
            json!({"aggregation_temporality": 2}),
        ),
        (
            Data::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![exponential],
                aggregation_temporality: delta,
            }),
            json!({"AggregationTemporality": 1}),
            json!({"aggregation_temporality": 1}),
        ),
        (
            Data::Summary(Summary {
                data_points: vec![summary],
            }),
            json!({"ValueAtQuantiles.Quantile": [0.5], "ValueAtQuantiles.Value": [2.0]}),
            json!({}),
        ),
    ];

    for (data, own, own_generic) in cases {
        let request = two_resources_of_two_scopes(data);
        let read = |mode| -> Vec<Value> {
            let records = convert_metrics(&request, mode).expect("converts");
            let read = |record| serde_json::from_slice(record).expect("JSON");
            records.iter().map(|record| read(record)).collect()
        };
        let holds = |record: &Value, expected: &Value, own: &Value| {
            let fields = [expected, own].into_iter().filter_map(Value::as_object);
            for (field, value) in fields.flatten() {
                assert_eq!(&record[field.as_str()], value, "{field} of {record}");
            }
        };

        let records = read(OtlpMode::HyperDx);
        let resources: Vec<_> = records.iter().map(|r| &r["ResourceAttributes"]).collect();
        let (service, host) = (
            json!({"service.name": "service.name"}),
            json!({"host": "host"}),
        );
        assert_eq!(resources, [&service, &service, &host, &host]);
        let records_generic = read(OtlpMode::Generic);
        let resources: Vec<_> = records_generic.iter().map(|r| &r["resource"]).collect();
        assert_eq!(resources, [&service, &service, &host, &host]);

        let expected = json!({
            "metric_name": "latency",
            "description": "time taken",
            "unit": "s",
            "start_time": "2026-02-18T23:59:00.000000000Z",
            "_timestamp": "2026-02-19T00:00:00.000000000Z",
            "flags": 1,
        });
        holds(&records_generic[0], &expected, &own_generic);
        let expected = json!({
            "ServiceName": "service.name",
            "ResourceSchemaUrl": "https://resource.example",
            "ScopeName": "meter",
            "ScopeVersion": "1.2",
            "ScopeAttributes": {"team": "team"},
            "ScopeDroppedAttrCount": 3,
            "ScopeSchemaUrl": "https://scope.example",
            "MetricName": "latency",
            "MetricDescription": "time taken",
            "MetricUnit": "s",
            "StartTimeUnix": "2026-02-18 23:59:00.000000000",
            "TimeUnix": "2026-02-19 00:00:00.000000000",
            "Flags": 1,
        });
        holds(&records[0], &expected, &own);
    }
}

/// A value the sender left unset is left out of the record.
#[test]
fn an_unset_metric_value_is_left_out() {
    let data = Data::Gauge(Gauge {
        data_points: vec![NumberDataPoint::default()],
    });
    for (mode, unset) in [
        (
            OtlpMode::HyperDx,
            [
                "MetricDescription",
                "MetricUnit",
                "StartTimeUnix",
                "Flags",
                "ServiceName",
                "ResourceSchemaUrl",
                "ScopeName",
            ],
        ),
        (
            OtlpMode::Generic,
            [
                "description",
                "unit",
                "start_time",
                "flags",
                "exemplars",
                "ServiceName",
                "",
            ],
        ),
    ] {
        let record = &records(data.clone(), mode)[0];
        for key in unset {
            assert!(record.get(key).is_none(), "{key} in {record}");
        }
    }
}
