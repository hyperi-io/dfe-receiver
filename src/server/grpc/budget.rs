// Project:   dfe-receiver
// File:      src/server/grpc/budget.rs
// Purpose:   The memory a Vector push takes, before it is decoded
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What a Vector `PushEvents` request takes in memory, as
//! [`crate::server::budget`] walks it. Each event is a record.

use super::pb;
use crate::server::budget::{Budgeted, Field, Shape};
use pb::event::{
    DistributionSample, EventWrapper, HistogramBucket, HistogramBucket3, SummaryQuantile, TagValue,
    TagValues, Value,
};

static EMPTY: Shape = Shape::unwritten(&[]);
static TIMESTAMP: Shape = Shape::value(40, 0, &[]);
static VALUE_FIELDS: [Field; 4] = [
    Field::raw(1),
    Field::one(2, &TIMESTAMP),
    Field::one(7, &VALUE_MAP),
    Field::one(8, &VALUE_ARRAY),
];
static VALUE: Shape = Shape::value(1, 1, &VALUE_FIELDS);
static VALUE_ENTRY: Shape = Shape::entry(&[Field::one(2, &VALUE)]);
static VALUE_MAP: Shape = Shape::value(4, 1, &[Field::map::<Value>(1, &VALUE_ENTRY)]);
static VALUE_ARRAY: Shape = Shape::value(4, 1, &[Field::many::<Value>(1, &VALUE)]);
static UNWRITTEN_VALUE: Shape = Shape::unwritten(&VALUE_FIELDS);
static SECRETS: Shape = Shape::unwritten(&[Field::map::<String>(1, &EMPTY)]);
static METADATA: Shape =
    Shape::unwritten(&[Field::one(1, &UNWRITTEN_VALUE), Field::one(6, &SECRETS)]);
static LOG: Shape = Shape::value(
    8,
    1,
    &[
        Field::map::<Value>(1, &VALUE_ENTRY),
        Field::one(2, &VALUE),
        Field::one(3, &UNWRITTEN_VALUE),
        Field::one(4, &METADATA),
    ],
);
static TRACE: Shape = Shape::value(
    32,
    2,
    &[
        Field::map::<Value>(1, &VALUE_ENTRY),
        Field::one(2, &UNWRITTEN_VALUE),
        Field::one(3, &METADATA),
    ],
);
static TAG: Shape = Shape::entry(&[]);
static TAG_VALUE: Shape = Shape::value(5, 1, &[]);
static TAG_VALUES: Shape = Shape::value(4, 1, &[Field::many::<TagValue>(1, &TAG_VALUE)]);
static TAGS_V2_ENTRY: Shape = Shape::entry(&[Field::one(2, &TAG_VALUES)]);
static SET: Shape = Shape::value(32, 3, &[Field::strings(1)]);
// Each of these is an object of two numbers a pair.
static PAIR: Shape = Shape::value(32, 3, &[]);
static DISTRIBUTION_1: Shape = Shape::value(
    96,
    4,
    &[
        Field::fixed64s(1).valued(16, 2),
        Field::varints(2).valued(16, 2),
    ],
);
static DISTRIBUTION_2: Shape = Shape::value(96, 4, &[Field::many::<DistributionSample>(1, &PAIR)]);
static HISTOGRAM_1: Shape = Shape::value(
    96,
    5,
    &[
        Field::fixed64s(1).valued(16, 2),
        Field::varints(2).valued(16, 2),
    ],
);
static HISTOGRAM_2: Shape = Shape::value(96, 5, &[Field::many::<HistogramBucket>(1, &PAIR)]);
static HISTOGRAM_3: Shape = Shape::value(96, 5, &[Field::many::<HistogramBucket3>(1, &PAIR)]);
static SUMMARY_1: Shape = Shape::value(
    96,
    5,
    &[
        Field::fixed64s(1).valued(16, 2),
        Field::fixed64s(2).valued(16, 2),
    ],
);
static SUMMARY: Shape = Shape::value(96, 5, &[Field::many::<SummaryQuantile>(1, &PAIR)]);
static AGENT_SKETCH: Shape = Shape::value(
    96,
    10,
    &[
        Field::varints(6).valued(0, 1),
        Field::varints(7).valued(0, 1),
    ],
);
static SKETCH: Shape = Shape::value(32, 2, &[Field::one(1, &AGENT_SKETCH)]);
static METRIC: Shape = Shape::value(
    256,
    12,
    &[
        Field::one(2, &TIMESTAMP),
        Field::map::<String>(3, &TAG),
        Field::one(7, &SET),
        Field::one(8, &DISTRIBUTION_1),
        Field::one(9, &HISTOGRAM_1),
        Field::one(10, &SUMMARY_1),
        Field::one(12, &DISTRIBUTION_2),
        Field::one(13, &HISTOGRAM_2),
        Field::one(14, &SUMMARY),
        Field::one(15, &SKETCH),
        Field::one(16, &HISTOGRAM_3),
        Field::one(17, &SUMMARY),
        Field::one(19, &UNWRITTEN_VALUE),
        Field::map::<TagValues>(20, &TAGS_V2_ENTRY),
        Field::one(21, &METADATA),
    ],
);
static EVENT: Shape = Shape::record(
    16,
    1,
    &[
        Field::one(1, &LOG),
        Field::one(2, &METRIC),
        Field::one(3, &TRACE),
    ],
);
static PUSH: Shape = Shape::group(&[Field::many::<EventWrapper>(1, &EVENT)]);

impl Budgeted for pb::vector::PushEventsRequest {
    const WHAT: &'static str = "Vector push";

    fn shape() -> &'static Shape {
        &PUSH
    }
}

impl Budgeted for pb::vector::PushEventsResponse {
    const WHAT: &'static str = "Vector push response";

    fn shape() -> &'static Shape {
        &EMPTY
    }
}

impl Budgeted for pb::vector::HealthCheckRequest {
    const WHAT: &'static str = "Vector health check";

    fn shape() -> &'static Shape {
        &EMPTY
    }
}

impl Budgeted for pb::vector::HealthCheckResponse {
    const WHAT: &'static str = "Vector health check response";

    fn shape() -> &'static Shape {
        &EMPTY
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use prost::Message;

    use super::*;
    use crate::pipeline::reserve::DEFAULT_CAP;
    use crate::server::budget::{MAX_RECORDS, admit};
    use pb::event::{Log, event_wrapper};

    /// A push past the record limit or the memory cap is refused, and a real
    /// one is admitted.
    #[test]
    fn a_push_over_its_budget_is_refused() {
        let field = |tag: u32, payload: Vec<u8>| {
            let mut out = Vec::new();
            prost::encoding::bytes::encode(tag, &payload, &mut out);
            out
        };
        let values = |count: usize| field(8, field(1, Vec::new()).repeat(count));
        let log = EventWrapper {
            event: Some(event_wrapper::Event::Log(Log::default())),
        };
        let real = pb::vector::PushEventsRequest {
            events: vec![log; 100],
        };
        let over = Some("server.max_request_memory");
        for (name, body, refused) in [
            ("a real push", real.encode_to_vec(), None),
            (
                "events past the limit",
                field(1, Vec::new()).repeat(MAX_RECORDS + 1),
                Some("records"),
            ),
            (
                "one event of many values",
                field(1, field(1, field(2, values(1_000_000)))),
                over,
            ),
            // The schema deprecates field 19 and prost still decodes it.
            (
                "one metric of much deprecated metadata",
                field(1, field(2, field(19, values(8_000_000)))),
                over,
            ),
        ] {
            match (admit(&body, &PUSH, "Vector push", DEFAULT_CAP), refused) {
                (Ok(_), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (got, want) => panic!("{name}: got {got:?}, want refusal {want:?}"),
            }
        }
    }
}
