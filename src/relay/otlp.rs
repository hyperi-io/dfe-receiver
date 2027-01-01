// Project:   dfe-receiver
// File:      src/relay/otlp.rs
// Purpose:   A relay's block over the OTLP ports
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A relay's block over OTLP, gRPC or HTTP: logs, each record the body of one.
//! A site's metrics about itself come the same way, and are no block.

use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderName, HeaderValue};
use bytes::Bytes;
use scalo::transport::otlp::{OtlpAnswer, OtlpExport, OtlpRequest};
use tokio::time::Instant;

use crate::error::{Error, RETRY_AFTER_SECS};
use crate::metrics::Metrics;
use crate::pipeline::{Acks, PipelineState};
use crate::relay::block::{self, Block, RECORDS_HEADER, Refused, STORED_HEADER};
use crate::relay::metrics::{SITE_GAUGES, reported};
use crate::relay::origin::Claim;
use crate::server::budget::{FIXED, MAX_RECORDS, ROW, send_bytes};
use crate::server::charged::{cap_here, hold_here, take_here};
use crate::server::estimate;
use crate::server::otlp::pb::collector::logs::v1::ExportLogsServiceRequest;
use crate::server::otlp::pb::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::server::otlp::pb::common::v1::any_value::Value;
use crate::server::otlp::pb::metrics::v1::metric::Data;
use crate::server::otlp::pb::metrics::v1::number_data_point::Value as Number;
use crate::tenancy::{Listener, Principal};

const TRANSPORT: &str = Listener::Otlp.label();

/// Store the block in `request` and answer with the number stored, in
/// [`STORED_HEADER`]. A site's metrics get it where they came with a count.
pub(crate) async fn receive(
    request: OtlpRequest,
    sender: &Principal,
    pipeline: &PipelineState,
    metrics: &Metrics,
    acks: &Acks,
) -> OtlpAnswer {
    let site = match block::site_of(pipeline, sender) {
        Ok(site) => site,
        Err(refused) => {
            metrics.inc_requests_error(TRANSPORT);
            return answer(&refused);
        }
    };
    if let OtlpExport::Metrics(sent) = &request.export {
        report(site, sent);
        metrics.inc_requests_success(TRANSPORT);
        let answer = OtlpAnswer::stored();
        if !request.headers.contains_key(RECORDS_HEADER) {
            return answer;
        }
        let name = HeaderName::from_static(STORED_HEADER);
        return answer.header(name, HeaderValue::from(request.export.len()));
    }
    match store(request, site, pipeline, acks).await {
        Ok(stored) => {
            metrics.inc_requests_success(TRANSPORT);
            let name = HeaderName::from_static(STORED_HEADER);
            OtlpAnswer::stored().header(name, HeaderValue::from(stored))
        }
        Err(refused) => {
            metrics.inc_requests_error(TRANSPORT);
            refused.count(site, metrics);
            answer(&refused)
        }
    }
}

/// Serve what `site` says of itself in `sent`: the latest point of each gauge
/// in [`SITE_GAUGES`], where it is finite and not below zero.
fn report(site: &str, sent: &ExportMetricsServiceRequest) {
    let mut latest: [Option<(u64, f64)>; SITE_GAUGES.len()] = [None; SITE_GAUGES.len()];
    let scopes = sent
        .resource_metrics
        .iter()
        .flat_map(|of| &of.scope_metrics);
    for metric in scopes.flat_map(|scope| &scope.metrics) {
        let mut known = SITE_GAUGES.iter().zip(&mut latest);
        let Some((_, latest)) = known.find(|(name, _)| **name == metric.name) else {
            continue;
        };
        let Some(Data::Gauge(gauge)) = &metric.data else {
            continue;
        };
        for point in &gauge.data_points {
            let value = match point.value {
                Some(Number::AsDouble(value)) => value,
                #[expect(clippy::cast_precision_loss, reason = "a gauge is a double")]
                Some(Number::AsInt(value)) => value as f64,
                None => continue,
            };
            if latest.is_none_or(|(time, _)| time <= point.time_unix_nano) {
                *latest = Some((point.time_unix_nano, value));
            }
        }
    }
    for (name, latest) in SITE_GAUGES.into_iter().zip(latest) {
        if let Some((_, value)) = latest
            && value.is_finite()
            && value >= 0.0
        {
            reported(site, name, value);
        }
    }
}

/// The number of records stored.
async fn store(
    request: OtlpRequest,
    site: &Arc<str>,
    pipeline: &PipelineState,
    acks: &Acks,
) -> Result<usize, Refused> {
    let reached_ms = block::now_ms();
    if !matches!(request.export, OtlpExport::Logs(_)) {
        return Err(Refused::NotLogs);
    }
    let counts = request.headers.get_all(RECORDS_HEADER).iter();
    let claimed = block::claimed(counts.map(HeaderValue::as_bytes))?;
    if claimed > MAX_RECORDS {
        return Err(Refused::TooMany(MAX_RECORDS));
    }
    if request.export.len() != claimed {
        return Err(Refused::WrongCount);
    }
    // The records' text is at most the request's size.
    let needed = request
        .in_flight
        .bytes()
        .saturating_add(ROW * claimed)
        .max(send_bytes(request.bytes, claimed))
        .saturating_add(FIXED);
    hold_here(estimate::admit(needed, "relay block", cap_here())?)?;
    let OtlpExport::Logs(logs) = request.export else {
        return Err(Refused::NotLogs);
    };
    let block = records(logs, claimed)?;
    let reserved = take_here(pipeline);
    // scalo answers for us at the deadline, so our hold ends before it.
    let left = request.deadline.saturating_duration_since(Instant::now());
    let hold = Some(left);
    block::store(pipeline, reserved, block, acks, hold, site, reached_ms).await
}

/// The body of each of the `count` log records in `logs`, as it was sent, and
/// the site its attributes name.
fn records(logs: ExportLogsServiceRequest, count: usize) -> Result<Block, Refused> {
    let mut records = Vec::with_capacity(count);
    let mut claims = Vec::with_capacity(count);
    let scopes = logs.resource_logs.into_iter().flat_map(|of| of.scope_logs);
    for log in scopes.flat_map(|scope| scope.log_records) {
        let headers = log.attributes.into_iter().map(|attribute| {
            let value = match attribute.value.and_then(|value| value.value) {
                Some(Value::StringValue(text)) => Some(text),
                _ => None,
            };
            (attribute.key, value)
        });
        claims.push(Claim::read(headers));
        records.push(match log.body.and_then(|body| body.value) {
            Some(Value::StringValue(text)) => Bytes::from(text),
            Some(Value::BytesValue(bytes)) => Bytes::from(bytes),
            _ => return Err(Refused::BrokenBody),
        });
    }
    Ok(Block { records, claims })
}

/// What the site is told. It halves a block that is too large, and sends any
/// other one again whole.
fn answer(refused: &Refused) -> OtlpAnswer {
    match refused {
        Refused::TooMany(_) | Refused::RecordTooLarge => OtlpAnswer::too_large(refused.to_string()),
        Refused::Unstored(e @ (Error::Validation(_) | Error::TooLarge(_))) => {
            OtlpAnswer::too_large(e.public_message())
        }
        Refused::NoTopic(_) | Refused::Unstored(_) => {
            OtlpAnswer::busy(Some(Duration::from_secs(RETRY_AFTER_SECS)))
        }
        Refused::NoCount
        | Refused::BadCount
        | Refused::NotARelay
        | Refused::NotLogs
        | Refused::BrokenBody
        | Refused::WrongCount
        | Refused::CutShort => OtlpAnswer::refused(refused.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::metrics::testing::CounterTotals;
    use crate::relay::metrics::{SITE_DISK_FREE, SITE_QUEUE, SITE_SET_ASIDE};
    use crate::server::otlp::pb::common::v1::{AnyValue, KeyValue};
    use crate::server::otlp::pb::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    };
    use crate::server::otlp::pb::resource::v1::Resource;

    fn says_site_b() -> KeyValue {
        KeyValue {
            key: "site".into(),
            value: Some(AnyValue {
                value: Some(Value::StringValue("site-b".into())),
            }),
            ..KeyValue::default()
        }
    }

    /// A point for each time and value, every one saying it is `site-b`'s.
    fn points(points: &[(u64, Option<Number>)]) -> Vec<NumberDataPoint> {
        let point = |(time, value): &(u64, Option<Number>)| NumberDataPoint {
            attributes: vec![says_site_b()],
            time_unix_nano: *time,
            value: *value,
            ..NumberDataPoint::default()
        };
        points.iter().map(point).collect()
    }

    fn gauge(name: &str, of: &[(u64, Option<Number>)]) -> Metric {
        let data_points = points(of);
        Metric {
            name: name.into(),
            data: Some(Data::Gauge(Gauge { data_points })),
            ..Metric::default()
        }
    }

    /// `metrics`, each from a resource that says it is `site-b`.
    fn request(metrics: Vec<Metric>) -> ExportMetricsServiceRequest {
        let resource_metrics = metrics.into_iter().map(|metric| ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![says_site_b()],
                ..Resource::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..ScopeMetrics::default()
            }],
            ..ResourceMetrics::default()
        });
        ExportMetricsServiceRequest {
            resource_metrics: resource_metrics.collect(),
        }
    }

    #[test]
    fn a_sites_gauges_are_kept_by_name_under_its_credential() {
        let double = |value| Some(Number::AsDouble(value));
        let int = |value| Some(Number::AsInt(value));
        let sum = Metric {
            name: SITE_QUEUE.into(),
            data: Some(Data::Sum(Sum {
                data_points: points(&[(1, int(5))]),
                ..Sum::default()
            })),
            ..Metric::default()
        };
        for (case, sent, expected) in [
            ("an empty request", vec![], &[][..]),
            (
                "a double, an integer and an unknown name",
                vec![
                    gauge(SITE_QUEUE, &[(1, double(1.5))]),
                    gauge("receiver_relay_site_from_a_later_version", &[(1, int(3))]),
                    gauge(SITE_SET_ASIDE, &[(1, int(7))]),
                ],
                &[(SITE_QUEUE, 1.5), (SITE_SET_ASIDE, 7.0)],
            ),
            (
                "zero",
                vec![gauge(SITE_QUEUE, &[(1, int(0))])],
                &[(SITE_QUEUE, 0.0)],
            ),
            (
                "not a number, negative and infinite",
                vec![
                    gauge(SITE_QUEUE, &[(1, double(f64::NAN))]),
                    gauge(SITE_SET_ASIDE, &[(1, int(-1))]),
                    gauge(SITE_DISK_FREE, &[(1, double(f64::INFINITY))]),
                ],
                &[],
            ),
            (
                "two points in either order, in one metric or two",
                vec![
                    gauge(SITE_QUEUE, &[(2, int(20)), (1, int(10))]),
                    gauge(SITE_SET_ASIDE, &[(1, int(10))]),
                    gauge(SITE_SET_ASIDE, &[(2, int(20))]),
                ],
                &[(SITE_QUEUE, 20.0), (SITE_SET_ASIDE, 20.0)],
            ),
            (
                "a negative after a good point",
                vec![gauge(SITE_QUEUE, &[(1, int(10)), (2, double(-0.5))])],
                &[],
            ),
            (
                "a point with no value after a good one",
                vec![gauge(SITE_QUEUE, &[(1, int(10)), (2, None)])],
                &[(SITE_QUEUE, 10.0)],
            ),
            ("a sum", vec![sum], &[]),
        ] {
            let kept = CounterTotals::default();
            metrics::with_local_recorder(&kept, || report("site-a", &request(sent)));
            let expected: BTreeMap<String, f64> = expected
                .iter()
                .map(|(name, value)| (format!("{name}{{site=\"site-a\"}}"), *value))
                .collect();
            assert_eq!(kept.gauges(), expected, "{case}");
        }
    }
}
