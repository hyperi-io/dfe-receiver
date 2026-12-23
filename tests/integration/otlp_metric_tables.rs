// Project:   dfe-receiver
// File:      tests/integration/otlp_metric_tables.rs
// Purpose:   OTLP metric records load into the metric tables' columns
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each kind of OTLP metric, converted and inserted into its table on a real
//! ClickHouse.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use dfe_receiver::server::otlp::convert::{OtlpMode, convert_metrics};
use dfe_receiver::server::otlp::pb;
use pb::metrics::v1::{
    AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary,
    SummaryDataPoint, metric::Data, summary_data_point::ValueAtQuantile,
};

use crate::common;

const NOW: u64 = 1_771_459_200_000_000_000;
const START: u64 = NOW - 60_000_000_000;

async fn query(url: &str, params: &[(&str, &str)], body: String) -> String {
    let url = reqwest::Url::parse_with_params(url, params).expect("a URL");
    let response = reqwest::Client::new()
        .post(url)
        .body(body)
        .send()
        .await
        .expect("ClickHouse answers");
    let status = response.status();
    let text = response.text().await.expect("a body");
    assert!(status.is_success(), "{status}: {text}");
    text
}

fn request(data: Data) -> pb::collector::metrics::v1::ExportMetricsServiceRequest {
    pb::collector::metrics::v1::ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: Some(pb::common::v1::InstrumentationScope {
                    name: "meter".to_string(),
                    ..Default::default()
                }),
                metrics: vec![Metric {
                    name: "latency".to_string(),
                    description: "time taken".to_string(),
                    unit: "s".to_string(),
                    data: Some(data),
                    ..Metric::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

/// What a row of each table reads back, for a delta sum, a cumulative
/// histogram and the rest.
#[tokio::test]
async fn each_kind_of_metric_loads_into_its_table() {
    crate::skip_if_no_docker!();
    let (_server, url) = common::shared_clickhouse().await;

    let number = NumberDataPoint {
        start_time_unix_nano: START,
        time_unix_nano: NOW,
        flags: 1,
        ..NumberDataPoint::default()
    };
    let delta = AggregationTemporality::Delta as i32;
    let cumulative = AggregationTemporality::Cumulative as i32;
    let common_columns = "MetricDescription, MetricUnit, ScopeName, \
                          toUnixTimestamp(TimeUnix) - toUnixTimestamp(StartTimeUnix), Flags";
    let read = "time taken\ts\tmeter\t60\t1";

    let cases = [
        (
            "gauge",
            include_str!("../fixtures/otel/metrics_gauge.sql"),
            Data::Gauge(Gauge {
                data_points: vec![number.clone()],
            }),
            "",
            "",
        ),
        (
            "sum",
            include_str!("../fixtures/otel/metrics_sum.sql"),
            Data::Sum(Sum {
                data_points: vec![number],
                aggregation_temporality: delta,
                is_monotonic: true,
            }),
            ", AggregationTemporality, IsMonotonic",
            "\t1\ttrue",
        ),
        (
            "histogram",
            include_str!("../fixtures/otel/metrics_histogram.sql"),
            Data::Histogram(Histogram {
                data_points: vec![HistogramDataPoint {
                    start_time_unix_nano: START,
                    time_unix_nano: NOW,
                    flags: 1,
                    ..HistogramDataPoint::default()
                }],
                aggregation_temporality: cumulative,
            }),
            ", AggregationTemporality",
            "\t2",
        ),
        (
            "exponential_histogram",
            include_str!("../fixtures/otel/metrics_exponential_histogram.sql"),
            Data::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![ExponentialHistogramDataPoint {
                    start_time_unix_nano: START,
                    time_unix_nano: NOW,
                    flags: 1,
                    ..ExponentialHistogramDataPoint::default()
                }],
                aggregation_temporality: delta,
            }),
            ", AggregationTemporality",
            "\t1",
        ),
        (
            "summary",
            include_str!("../fixtures/otel/metrics_summary.sql"),
            Data::Summary(Summary {
                data_points: vec![SummaryDataPoint {
                    start_time_unix_nano: START,
                    time_unix_nano: NOW,
                    flags: 1,
                    quantile_values: vec![ValueAtQuantile {
                        quantile: 0.5,
                        value: 2.0,
                    }],
                    ..SummaryDataPoint::default()
                }],
            }),
            ", `ValueAtQuantiles.Quantile`, `ValueAtQuantiles.Value`",
            "\t[0.5]\t[2]",
        ),
    ];

    for (kind, ddl, data, columns, expected) in cases {
        let database = format!("otlp_{kind}_{}", uuid::Uuid::new_v4().simple());
        query(&url, &[], format!("CREATE DATABASE {database}")).await;
        let in_database = [("database", database.as_str())];
        query(&url, &in_database, ddl.to_string()).await;

        let table = format!("otel_metrics_{kind}");
        let rows: Vec<String> = convert_metrics(&request(data), OtlpMode::HyperDx)
            .expect("converts")
            .iter()
            .map(|row| String::from_utf8(row.to_vec()).expect("UTF-8"))
            .collect();
        let insert = format!("INSERT INTO {table} FORMAT JSONEachRow");
        let params = [
            ("database", database.as_str()),
            ("query", insert.as_str()),
            // The record names its table in a key no column has.
            ("input_format_skip_unknown_fields", "1"),
            ("date_time_input_format", "best_effort"),
        ];
        query(&url, &params, rows.join("\n")).await;

        let select = format!("SELECT {common_columns}{columns} FROM {table}");
        let got = query(&url, &in_database, select).await;
        assert_eq!(got.trim_end(), format!("{read}{expected}"), "{kind}");

        query(&url, &[], format!("DROP DATABASE {database}")).await;
    }
}
