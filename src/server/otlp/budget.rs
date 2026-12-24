// Project:   dfe-receiver
// File:      src/server/otlp/budget.rs
// Purpose:   Bound what an OTLP export may decode into, before it is decoded
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The decode budget of an OTLP export, as [`crate::server::budget`] walks it.
//!
//! A resource and an instrumentation scope are copied into every record
//! beneath them. [`budget::BudgetCodec`] runs the walk on the gRPC listener,
//! [`admit`] on OTLP/HTTP.

use super::pb;
use crate::error::Result;
use crate::server::budget::{self, Budgeted, Shape};

static EMPTY: Shape = Shape::of(&[]);
static KEY_VALUE: Shape = Shape::of(&[(2, &ANY_VALUE)]);
static ANY_VALUE: Shape = Shape::of(&[(5, &ARRAY_VALUE), (6, &KEY_VALUE_LIST)]).hex(7);
static ARRAY_VALUE: Shape = Shape::of(&[(1, &ANY_VALUE)]).as_text();
static KEY_VALUE_LIST: Shape = Shape::of(&[(1, &KEY_VALUE)]).as_text();
static ENTITY_KEY: Shape = Shape::string();
static ENTITY_REF: Shape = Shape::unwritten(&[(3, &ENTITY_KEY), (4, &ENTITY_KEY)]);
// HyperDX rows carry the service name in `ServiceName` as well.
static RESOURCE: Shape = Shape::shared(&[(1, &KEY_VALUE), (3, &ENTITY_REF)]).column("service.name");
static SCOPE: Shape = Shape::shared(&[(3, &KEY_VALUE)]);

static LOG_RECORD: Shape = Shape::record(&[(5, &ANY_VALUE), (6, &KEY_VALUE)]);
// Each level's schema URL is copied into every log row.
static SCOPE_LOGS: Shape = Shape::copying(&[(1, &SCOPE), (2, &LOG_RECORD)]);
static RESOURCE_LOGS: Shape = Shape::copying(&[(1, &RESOURCE), (2, &SCOPE_LOGS)]);
static LOGS: Shape = Shape::of(&[(1, &RESOURCE_LOGS)]);

static SPAN_EVENT: Shape = Shape::of(&[(3, &KEY_VALUE)]);
static SPAN_LINK: Shape = Shape::of(&[(4, &KEY_VALUE)]);
static SPAN: Shape = Shape::record(&[(9, &KEY_VALUE), (11, &SPAN_EVENT), (13, &SPAN_LINK)]);
static SCOPE_SPANS: Shape = Shape::of(&[(1, &SCOPE), (2, &SPAN)]);
static RESOURCE_SPANS: Shape = Shape::of(&[(1, &RESOURCE), (2, &SCOPE_SPANS)]);
static TRACES: Shape = Shape::of(&[(1, &RESOURCE_SPANS)]);

static EXEMPLAR: Shape = Shape::of(&[(7, &KEY_VALUE)]);
static NUMBER_POINT: Shape = Shape::record(&[(5, &EXEMPLAR), (7, &KEY_VALUE)]);
static HISTOGRAM_POINT: Shape = Shape::record(&[(8, &EXEMPLAR), (9, &KEY_VALUE)]);
static EXPONENTIAL_POINT: Shape =
    Shape::record(&[(1, &KEY_VALUE), (8, &EMPTY), (9, &EMPTY), (11, &EXEMPLAR)]);
static SUMMARY_POINT: Shape = Shape::record(&[(6, &EMPTY), (7, &KEY_VALUE)]);
static NUMBER_POINTS: Shape = Shape::of(&[(1, &NUMBER_POINT)]);
static HISTOGRAM_POINTS: Shape = Shape::of(&[(1, &HISTOGRAM_POINT)]);
static EXPONENTIAL_POINTS: Shape = Shape::of(&[(1, &EXPONENTIAL_POINT)]);
static SUMMARY_POINTS: Shape = Shape::of(&[(1, &SUMMARY_POINT)]);
// Its name, description and unit are copied into every data point.
static METRIC: Shape = Shape::copying(&[
    (5, &NUMBER_POINTS),
    (7, &NUMBER_POINTS),
    (9, &HISTOGRAM_POINTS),
    (10, &EXPONENTIAL_POINTS),
    (11, &SUMMARY_POINTS),
    (12, &KEY_VALUE),
]);
// Each level's schema URL is copied into every data point.
static SCOPE_METRICS: Shape = Shape::copying(&[(1, &SCOPE), (2, &METRIC)]);
static RESOURCE_METRICS: Shape = Shape::copying(&[(1, &RESOURCE), (2, &SCOPE_METRICS)]);
static METRICS: Shape = Shape::of(&[(1, &RESOURCE_METRICS)]);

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

/// Refuse an export over its decode budget.
///
/// # Errors
///
/// [`crate::error::Error::Validation`] naming the budget the export is over.
pub fn admit<T: Budgeted>(body: &[u8]) -> Result<()> {
    budget::admit(body, T::shape(), T::WHAT)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use prost::Message;
    use prost::encoding::WireType;

    use super::*;
    use crate::server::budget::{MAX_COPIED_BYTES, MAX_MESSAGES, MAX_RECORDS};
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

    type Admit = fn(&[u8]) -> Result<()>;

    /// Hold each body to its verdict: admitted, or refused with a message
    /// holding the text.
    fn check<const N: usize>(cases: [(&str, Vec<u8>, Admit, Option<&str>); N]) {
        for (name, body, admit, refused) in cases {
            match (admit(&body), refused) {
                (Ok(()), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (got, want) => panic!("{name}: got {got:?}, want refusal {want:?}"),
            }
        }
    }

    /// Each OTLP layout over its budget, and prost decoding what the budget admits.
    #[test]
    fn an_export_over_budget_is_refused_before_it_decodes() {
        let logs_admit: Admit = admit::<ExportLogsServiceRequest>;
        let attributes = field(2, &empties(6, MAX_MESSAGES));
        let nested = field(2, &field(5, &field(5, &empties(1, MAX_MESSAGES))));
        let spans = field(1, &field(2, &empties(2, MAX_RECORDS + 1)));
        let points = field(
            1,
            &field(2, &field(2, &field(5, &empties(1, MAX_RECORDS + 1)))),
        );
        // One 1 MiB resource attribute over 100 records is 100 MiB of copies.
        let resource = field(1, &field(1, &vec![b'x'; 1 << 20]));
        let records = field(2, &empties(2, 100));
        let shared = field(1, &[resource, records.clone()].concat());
        const { assert!(100 << 20 > MAX_COPIED_BYTES) };
        // One 1 MiB schema URL over 100 records, at either level above them.
        let url = field(3, &vec![b'x'; 1 << 20]);
        let gauges = field(2, &field(5, &empties(1, 100)));
        let resource_url = field(1, &[url.clone(), field(2, &gauges)].concat());
        let scope_url = field(1, &field(2, &[url.clone(), gauges].concat()));
        let logs_resource_url = field(1, &[url.clone(), records].concat());
        let logs_scope_url = field(1, &field(2, &[url, empties(2, 100)].concat()));
        let traces_admit: Admit = admit::<ExportTraceServiceRequest>;
        let metrics_admit: Admit = admit::<ExportMetricsServiceRequest>;
        // 40 MiB of copies under any key but the one written twice.
        let named = |key: &str| {
            let value = field(2, &field(1, &vec![b'x'; 40 << 20 >> 5]));
            let entry = field(1, &[field(1, key.as_bytes()), value].concat());
            field(1, &[field(1, &entry), field(2, &empties(2, 32))].concat())
        };
        let cases: [(&str, Vec<u8>, Admit, Option<&str>); 14] = [
            (
                "a service name written twice past the cap",
                named("service.name"),
                logs_admit,
                Some("shared bytes"),
            ),
            (
                "the same text under another key",
                named("service.host"),
                logs_admit,
                None,
            ),
            (
                "a logs resource schema url copied past the cap",
                logs_resource_url,
                logs_admit,
                Some("shared bytes"),
            ),
            (
                "a logs scope schema url copied past the cap",
                logs_scope_url,
                logs_admit,
                Some("shared bytes"),
            ),
            (
                "a resource schema url copied past the cap",
                resource_url,
                metrics_admit,
                Some("shared bytes"),
            ),
            (
                "a scope schema url copied past the cap",
                scope_url,
                metrics_admit,
                Some("shared bytes"),
            ),
            (
                "records at the cap",
                logs(&empties(2, MAX_RECORDS)),
                logs_admit,
                None,
            ),
            (
                "records past the cap",
                logs(&empties(2, MAX_RECORDS + 1)),
                logs_admit,
                Some("records"),
            ),
            (
                "one record, attributes past the cap",
                logs(&attributes),
                logs_admit,
                Some("messages"),
            ),
            (
                "one body, nested values past the cap",
                logs(&nested),
                logs_admit,
                Some("messages"),
            ),
            (
                "a resource copied past the cap",
                shared,
                logs_admit,
                Some("shared bytes"),
            ),
            ("spans past the cap", spans, traces_admit, Some("records")),
            (
                "data points past the cap",
                points,
                metrics_admit,
                Some("records"),
            ),
            ("empty", Vec::new(), logs_admit, None),
        ];
        check(cases);

        let admitted =
            ExportLogsServiceRequest::decode(&logs(&empties(2, MAX_RECORDS))[..]).unwrap();
        assert_eq!(
            admitted.resource_logs[0].scope_logs[0].log_records.len(),
            MAX_RECORDS
        );
    }

    /// Entity refs and their keys are counted, never copied and never read as
    /// messages.
    #[test]
    fn entity_refs_count_against_the_budget() {
        let logs_admit: Admit = admit::<ExportLogsServiceRequest>;
        let traces_admit: Admit = admit::<ExportTraceServiceRequest>;
        let metrics_admit: Admit = admit::<ExportMetricsServiceRequest>;
        let entity = field(1, &field(3, &field(2, &vec![b'x'; 1 << 20])));
        let entity = field(1, &[entity, field(2, &empties(2, 100))].concat());
        // `s` read as a message is a group, which the walk refuses.
        let keys =
            |tag, key: &[u8], count| field(1, &field(1, &field(3, &field(tag, key).repeat(count))));
        let refs = field(1, &field(1, &empties(3, MAX_MESSAGES)));
        check([
            ("an entity's text, never copied", entity, logs_admit, None),
            (
                "entity refs past the cap, logs",
                refs.clone(),
                logs_admit,
                Some("messages"),
            ),
            (
                "entity refs past the cap, traces",
                refs.clone(),
                traces_admit,
                Some("messages"),
            ),
            (
                "entity refs past the cap, metrics",
                refs,
                metrics_admit,
                Some("messages"),
            ),
            (
                "entity id keys past the cap",
                keys(3, b"", MAX_MESSAGES),
                logs_admit,
                Some("messages"),
            ),
            (
                "entity description keys past the cap",
                keys(4, b"", MAX_MESSAGES),
                logs_admit,
                Some("messages"),
            ),
            (
                "an entity id key",
                keys(3, b"service.name", 1),
                logs_admit,
                None,
            ),
            (
                "an entity description key",
                keys(4, b"service.name", 1),
                logs_admit,
                None,
            ),
        ]);
    }
}
