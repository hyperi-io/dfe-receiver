// Project:   dfe-receiver
// File:      src/server/budget.rs
// Purpose:   Bound what a protobuf request may decode into, before it is decoded
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The decode budget of one protobuf request, counted on the wire.
//!
//! A protobuf message can cost two bytes on the wire and hundreds once
//! decoded, and a message the converter copies into every record beneath it,
//! such as an OTLP resource or a remote-write series' labels, multiplies its
//! bytes by the record count. So a body within the size limit can still
//! decode into gigabytes. The walk here reads only tags and lengths, along the
//! messages a [`Shape`] names, and a request over budget is refused before
//! prost allocates anything. [`BudgetCodec`] runs it on a gRPC listener.

use std::marker::PhantomData;

use bytes::Buf;
use prost::Message;
use prost::encoding::{WireType, decode_key, decode_varint};
use tonic::Status;
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder};
use tonic_prost::ProstEncoder;

use crate::error::{Error, Result};

/// Most records -- log records, spans, metric data points, samples -- one
/// request may carry, the same as one batched `/ingest` request.
pub const MAX_RECORDS: usize = crate::server::http::MAX_BATCH_EVENTS;

/// Most messages of any kind one request may carry: records, their
/// attributes, every nested value and each string of a [`Shape::string`]
/// field, which is room for ten a record.
pub const MAX_MESSAGES: usize = 10 * MAX_RECORDS;

/// Most bytes of JSON text the converter may write from shared messages into
/// the records beneath them, summed over every record.
pub const MAX_COPIED_BYTES: usize = 64 * 1024 * 1024;

/// What one JSON member takes besides its text: `"":"",`.
const MEMBER: usize = 6;

/// [`MEMBER`] inside a value written as text, its quotes escaped.
const TEXT_MEMBER: usize = 10;

/// The longest text of a whole number.
const WHOLE: usize = 20;

/// The longest text of a float with an exponent, or of one near enough to 1
/// to need none.
const FLOAT: usize = 24;

/// The longest text of any float written without an exponent.
const LONG_FLOAT: usize = 327;

/// What each byte of a string takes in JSON.
static ESCAPED: [u8; 256] = escaped_lengths(false);

/// [`ESCAPED`] once more, for a string inside a value written as text.
static ESCAPED_TWICE: [u8; 256] = escaped_lengths(true);

const fn escaped_lengths(twice: bool) -> [u8; 256] {
    let mut lengths = [1; 256];
    let mut byte = 0;
    while byte < 0x20 {
        lengths[byte] = if twice { 7 } else { 6 };
        byte += 1;
    }
    let short = [0x08, b'\t', b'\n', 0x0c, b'\r'];
    let mut at = 0;
    while at < short.len() {
        lengths[short[at] as usize] = if twice { 3 } else { 2 };
        at += 1;
    }
    let own = if twice { 4 } else { 2 };
    lengths[b'"' as usize] = own;
    lengths[b'\\' as usize] = own;
    lengths
}

/// What the string `text` takes in JSON, its quotes left out.
#[must_use]
pub fn json_len(text: &[u8]) -> usize {
    sum_lengths(text, &ESCAPED)
}

fn sum_lengths(text: &[u8], lengths: &[u8; 256]) -> usize {
    text.iter()
        .map(|&byte| usize::from(lengths[usize::from(byte)]))
        .sum()
}

/// Deepest nesting walked, the depth past which prost refuses a message.
const MAX_DEPTH: u32 = 100;

/// What the converter does with one message type.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Plain,
    /// A record the converter emits.
    Record,
    /// Copied into every record beneath the message that holds it.
    Shared,
    /// Its own string and bytes fields are copied into every record beneath it.
    Copying,
    /// Decoded and never written, so none of its text is copied.
    Unwritten,
    /// One string of a repeated field, counted and never read as a message.
    String,
}

/// The fields of one message type that hold messages the walk descends into.
pub struct Shape {
    kind: Kind,
    /// Whether the converter writes this message as JSON inside a string.
    text: bool,
    /// The field holding bytes, which the converter writes as hex.
    hex: Option<u32>,
    /// The key of the entry the converter also writes as a column of its own.
    column: Option<&'static str>,
    children: &'static [(u32, &'static Shape)],
}

impl Shape {
    const fn new(kind: Kind, children: &'static [(u32, &'static Shape)]) -> Self {
        Self {
            kind,
            text: false,
            hex: None,
            column: None,
            children,
        }
    }

    /// A message holding `children`.
    pub const fn of(children: &'static [(u32, &'static Shape)]) -> Self {
        Self::new(Kind::Plain, children)
    }

    /// A record holding `children`.
    pub const fn record(children: &'static [(u32, &'static Shape)]) -> Self {
        Self::new(Kind::Record, children)
    }

    /// A message copied into every record beside it, holding `children`.
    pub const fn shared(children: &'static [(u32, &'static Shape)]) -> Self {
        Self::new(Kind::Shared, children)
    }

    /// A message whose own string and bytes fields are copied into every
    /// record beneath it, holding `children`.
    pub const fn copying(children: &'static [(u32, &'static Shape)]) -> Self {
        Self::new(Kind::Copying, children)
    }

    /// A message decoded and never written.
    pub const fn unwritten(children: &'static [(u32, &'static Shape)]) -> Self {
        Self::new(Kind::Unwritten, children)
    }

    /// One string of a repeated field.
    pub const fn string() -> Self {
        Self::new(Kind::String, &[])
    }

    /// This message, written as JSON inside a string.
    #[must_use]
    pub const fn as_text(mut self) -> Self {
        self.text = true;
        self
    }

    /// This message, its field `tag` holding bytes.
    #[must_use]
    pub const fn hex(mut self, tag: u32) -> Self {
        self.hex = Some(tag);
        self
    }

    /// This message, its entry under `key` written a second time as a column.
    #[must_use]
    pub const fn column(mut self, key: &'static str) -> Self {
        self.column = Some(key);
        self
    }

    fn child(&self, tag: u32) -> Option<&'static Shape> {
        self.children
            .iter()
            .find_map(|&(field, shape)| (field == tag).then_some(shape))
    }
}

/// What a request spent of its budget.
#[derive(Debug, Default)]
struct Spent {
    records: usize,
    messages: usize,
    copied: usize,
}

/// Refuse `body`, a `what` laid out as `shape`, when it carries more than
/// [`MAX_RECORDS`] records or [`MAX_MESSAGES`] messages, would copy more than
/// [`MAX_COPIED_BYTES`] into its records, or holds a group, which neither
/// OTLP nor remote write uses and prost would skip unread.
///
/// Any other body that is not valid protobuf is let through for prost to
/// refuse with its own error.
///
/// # Errors
///
/// [`Error::Validation`] naming the budget the request is over.
pub fn admit(body: &[u8], shape: &Shape, what: &str) -> Result<()> {
    let mut spent = Spent::default();
    walk(body, shape, 0, 0, &mut spent)
        .map_err(|over| Error::Validation(format!("{what} {over}, send smaller batches")))
}

/// One field: its tag and the bytes of a length-delimited value.
enum Field<'a> {
    Delimited(u32, &'a [u8]),
    Fixed64(f64),
    Scalar,
    Group,
}

/// The next field of `buf`, `None` at its end or where it stops parsing.
fn next_field<'a>(buf: &mut &'a [u8]) -> Option<Field<'a>> {
    if buf.is_empty() {
        return None;
    }
    let (tag, wire) = decode_key(buf).ok()?;
    let skip = match wire {
        WireType::Varint => {
            decode_varint(buf).ok()?;
            0
        }
        WireType::SixtyFourBit => {
            let (bits, rest) = buf.split_first_chunk()?;
            *buf = rest;
            return Some(Field::Fixed64(f64::from_le_bytes(*bits)));
        }
        WireType::ThirtyTwoBit => 4,
        WireType::LengthDelimited => {
            let len = usize::try_from(decode_varint(buf).ok()?).ok()?;
            let value = buf.get(..len)?;
            *buf = &buf[len..];
            return Some(Field::Delimited(tag, value));
        }
        WireType::StartGroup | WireType::EndGroup => return Some(Field::Group),
    };
    *buf = buf.get(skip..)?;
    Some(Field::Scalar)
}

/// Whether `entry` is a key and value under `key`.
fn is_entry(entry: &[u8], key: &str) -> bool {
    let mut fields = entry;
    std::iter::from_fn(|| next_field(&mut fields))
        .any(|field| matches!(field, Field::Delimited(1, name) if name == key.as_bytes()))
}

/// The most JSON text the converter writes from `buf`, a shared message of
/// `shape`, into one record. `text` is whether it sits in a value written as
/// text.
fn json_size(buf: &[u8], shape: &Shape, depth: u32, text: bool) -> usize {
    let text = text || shape.text;
    let (member, lengths) = if text {
        (TEXT_MEMBER, &ESCAPED_TWICE)
    } else {
        (MEMBER, &ESCAPED)
    };
    let mut size = member;
    let mut fields = buf;
    while let Some(field) = next_field(&mut fields) {
        let more = match field {
            Field::Delimited(tag, value) => match shape.child(tag) {
                Some(child) if child.kind == Kind::Unwritten => 0,
                Some(child) if depth < MAX_DEPTH => {
                    let once = json_size(value, child, depth + 1, text);
                    let twice = shape.column.is_some_and(|key| is_entry(value, key));
                    if twice { once.saturating_mul(2) } else { once }
                }
                // prost refuses a message nested past here.
                Some(_) => 0,
                None if shape.hex == Some(tag) => value.len().saturating_mul(2),
                None => sum_lengths(value, lengths),
            },
            Field::Fixed64(number) => {
                let near_one = number == 0.0 || (1e-5..1e17).contains(&number.abs());
                if text || near_one || !number.is_finite() {
                    FLOAT
                } else {
                    LONG_FLOAT
                }
            }
            Field::Scalar => WHOLE,
            Field::Group => 0,
        };
        size = size.saturating_add(more);
    }
    size
}

/// Walk one message of `shape`, whose records also carry `inherited` bytes of
/// JSON text from shared messages above.
fn walk(
    buf: &[u8],
    shape: &Shape,
    depth: u32,
    inherited: usize,
    spent: &mut Spent,
) -> std::result::Result<(), &'static str> {
    // A shared message may sit after the records on the wire, so it is sized first.
    let mut carried = inherited;
    let mut fields = buf;
    while let Some(field) = next_field(&mut fields) {
        if let Field::Delimited(tag, value) = field {
            let copied = match shape.child(tag) {
                Some(child) if child.kind == Kind::Shared => json_size(value, child, 0, false),
                None if shape.kind == Kind::Copying => json_len(value),
                _ => 0,
            };
            carried = carried.saturating_add(copied);
        }
    }

    let mut fields = buf;
    while let Some(field) = next_field(&mut fields) {
        let (tag, value) = match field {
            Field::Delimited(tag, value) => (tag, value),
            Field::Fixed64(_) | Field::Scalar => continue,
            Field::Group => return Err("carries a protobuf group"),
        };
        let Some(child) = shape.child(tag) else {
            continue;
        };
        spent.messages += 1;
        if child.kind == Kind::Record {
            spent.records += 1;
            spent.copied = spent.copied.saturating_add(carried);
        }
        if spent.records > MAX_RECORDS {
            return Err("carries more than the most records one request may");
        }
        if spent.messages > MAX_MESSAGES {
            return Err("carries more than the most messages one request may");
        }
        if spent.copied > MAX_COPIED_BYTES {
            return Err("copies more shared bytes into its records than one request may");
        }
        if depth < MAX_DEPTH && child.kind != Kind::String {
            walk(value, child, depth + 1, carried, spent)?;
        }
    }
    Ok(())
}

/// A protobuf message whose decoded size the budget bounds.
pub trait Budgeted {
    /// What a refusal calls the message.
    const WHAT: &'static str;

    /// Where its repeated messages sit.
    fn shape() -> &'static Shape;
}

/// The prost codec, with [`admit`] run on every message before it decodes.
#[derive(Debug, Clone, Copy)]
pub struct BudgetCodec<T, U>(PhantomData<(T, U)>);

impl<T, U> Default for BudgetCodec<T, U> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T, U> Codec for BudgetCodec<T, U>
where
    T: Message + Send + 'static,
    U: Message + Default + Budgeted + Send + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = ProstEncoder<T>;
    type Decoder = BudgetDecoder<U>;

    fn encoder(&mut self) -> Self::Encoder {
        ProstEncoder::default()
    }

    fn decoder(&mut self) -> Self::Decoder {
        BudgetDecoder(PhantomData)
    }
}

/// Decodes `U` once its budget admits it.
#[derive(Debug, Clone, Copy)]
pub struct BudgetDecoder<U>(PhantomData<U>);

impl<U: Message + Default + Budgeted> Decoder for BudgetDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> std::result::Result<Option<U>, Status> {
        let message = buf.copy_to_bytes(buf.remaining());
        admit(&message, U::shape(), U::WHAT)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        U::decode(message)
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))
    }

    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// The protobuf field `tag` holding `payload`.
    fn field(tag: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        prost::encoding::encode_key(tag, WireType::LengthDelimited, &mut out);
        prost::encoding::encode_varint(payload.len() as u64, &mut out);
        out.extend_from_slice(payload);
        out
    }

    static LEAF: Shape = Shape::of(&[]);
    static TEXT: Shape = Shape::of(&[]).as_text();
    static LABEL: Shape = Shape::shared(&[(2, &TEXT)]).hex(3);
    static ITEM: Shape = Shape::record(&[(1, &LEAF)]);
    static GROUP: Shape = Shape::of(&[(1, &LABEL), (2, &ITEM)]);
    static REQUEST: Shape = Shape::of(&[(1, &GROUP)]);
    static NAMED: Shape = Shape::copying(&[(2, &ITEM)]);
    static NAMED_REQUEST: Shape = Shape::of(&[(1, &NAMED)]);

    fn request(groups: &[Vec<u8>]) -> Vec<u8> {
        groups.iter().flat_map(|group| field(1, group)).collect()
    }

    /// Each body and its verdict: the three budgets at and past their edge,
    /// a shared message after its records, a group, a copying message's own
    /// field, shared text JSON lengthens, and bodies prost refuses.
    #[test]
    fn a_request_over_any_budget_is_refused() {
        let items = |n: usize| field(2, &[]).repeat(n);
        // A label of `count` bytes in its field `tag`.
        let text = |tag: u32, byte: u8, count: usize| field(1, &field(tag, &vec![byte; count]));
        let label = |length: usize| text(1, b'x', length - MEMBER);
        let nested = |byte: u8, count: usize| field(1, &field(2, &field(1, &vec![byte; count])));
        let floats = |number: f64, count: usize| {
            let mut float = Vec::new();
            prost::encoding::double::encode(1, &number, &mut float);
            field(1, &float.repeat(count))
        };
        // Each label is copied this often, so 1,024 bytes of JSON is the cap.
        let copies = MAX_COPIED_BYTES / 1024;
        let labelled = |label: Vec<u8>| request(&[[label, items(copies)].concat()]);
        let named = |byte: u8, bytes: usize| {
            field(1, &[field(3, &vec![byte; bytes]), items(copies)].concat())
        };
        let cases: [(&str, Vec<u8>, &Shape, Option<&str>); 23] = [
            (
                "records at the cap",
                request(&[items(MAX_RECORDS)]),
                &REQUEST,
                None,
            ),
            (
                "records past the cap",
                request(&[items(MAX_RECORDS + 1)]),
                &REQUEST,
                Some("most records"),
            ),
            (
                "messages past the cap",
                request(&[field(2, &field(1, &[]).repeat(MAX_MESSAGES))]),
                &REQUEST,
                Some("most messages"),
            ),
            (
                "shared bytes at the cap",
                labelled(label(1024)),
                &REQUEST,
                None,
            ),
            (
                "shared bytes past the cap",
                labelled(label(1025)),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "a shared message after its records",
                request(&[[items(copies), label(1025)].concat()]),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "a copying message's own field at the cap",
                named(b'x', 1024),
                &NAMED_REQUEST,
                None,
            ),
            (
                "a copying message's own field past the cap",
                named(b'x', 1025),
                &NAMED_REQUEST,
                Some("shared bytes"),
            ),
            (
                "shared control characters at the cap",
                labelled(text(1, 0x01, 169)),
                &REQUEST,
                None,
            ),
            (
                "shared control characters past the cap",
                labelled(text(1, 0x01, 170)),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "shared quotes past the cap",
                labelled(text(1, b'"', 510)),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "shared backslashes past the cap",
                labelled(text(1, b'\\', 510)),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "shared bytes written as hex past the cap",
                labelled(text(3, 0xff, 510)),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "a copying message's own control characters past the cap",
                named(0x01, 171),
                &NAMED_REQUEST,
                Some("shared bytes"),
            ),
            (
                "control characters in a value written as text at the cap",
                labelled(nested(0x01, 144)),
                &REQUEST,
                None,
            ),
            (
                "control characters in a value written as text past the cap",
                labelled(nested(0x01, 145)),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "quotes in a value written as text past the cap",
                labelled(nested(b'"', 253)),
                &REQUEST,
                Some("shared bytes"),
            ),
            ("short floats", labelled(floats(0.25, 40)), &REQUEST, None),
            (
                "floats 300 digits long past the cap",
                labelled(floats(f64::MIN_POSITIVE, 4)),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "empty shared messages past the cap",
                labelled(field(1, &field(2, &[]).repeat(102))),
                &REQUEST,
                Some("shared bytes"),
            ),
            (
                "a group ahead of the records",
                [vec![0x13, 0x14], request(&[items(MAX_RECORDS + 1)])].concat(),
                &REQUEST,
                Some("group"),
            ),
            ("not protobuf", vec![0xff, 0xff, 0xff], &REQUEST, None),
            ("empty", Vec::new(), &REQUEST, None),
        ];
        for (name, body, shape, refused) in cases {
            match (admit(&body, shape, "request"), refused) {
                (Ok(()), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (got, want) => panic!("{name}: got {got:?}, want refusal {want:?}"),
            }
        }
    }
}
