// Project:   dfe-receiver
// File:      src/server/budget.rs
// Purpose:   Estimate the memory a protobuf request takes, before it is decoded
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What one protobuf request takes in memory, estimated on the wire.
//!
//! A message can cost two bytes on the wire and hundreds once decoded, and a
//! message the converter copies into every record beneath it, such as an OTLP
//! resource, multiplies by the record count. So a body within the size limit
//! can still take gigabytes. The walk here reads the wire along the fields a
//! [`Shape`] names and adds up what prost will allocate, the JSON values the
//! converter builds and the text it writes. [`BudgetCodec`] runs it on a gRPC
//! listener, before prost allocates anything.

use std::marker::PhantomData;

use bytes::Buf;
use prost::Message;
use prost::encoding::decode_varint;
use tonic::Status;
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder};
use tonic_prost::ProstEncoder;

use crate::error::{Error, Result};
use crate::server::charged;

/// Most records -- log records, spans, metric data points, samples -- one
/// request may carry, the same as one batched `/ingest` request.
pub const MAX_RECORDS: usize = crate::server::http::MAX_BATCH_EVENTS;

/// Most values one Fluent Forward message may carry: records and everything
/// nested in them, which is room for ten a record.
pub const MAX_MESSAGES: usize = 10 * MAX_RECORDS;

/// Most bytes of JSON text a Splunk HEC request's metadata or a Fluent
/// Forward tag may add to the records beneath it, summed over every record.
pub const MAX_COPIED_BYTES: usize = 64 * 1024 * 1024;

/// The setting a refusal names.
pub(crate) const SETTING: &str = "server.max_request_memory";

/// Copies of a request's records the send holds beside the batch it encodes:
/// the converted records and the stamped ones.
const SEND_COPIES: usize = 2;

/// Copies of the records an encoded batch takes. Its buffer doubles as it
/// grows, with the old one held beside the new until the bytes have moved.
const ENCODED_COPIES: usize = 3;

/// The most one encoded batch takes: a gRPC destination's calls carry 16 MiB
/// each, one after the other.
const ENCODED: usize = ENCODED_COPIES * 16 * 1024 * 1024;

/// What a record takes in the send besides its text: its stamped fields, and
/// its place in each list that holds it.
const SEND_ROW: usize = 768;

/// What the send of `rows` records of `text` bytes in all takes.
pub(crate) fn send_bytes(text: usize, rows: usize) -> usize {
    // A Kafka producer copies every record.
    let encoded = text.saturating_mul(ENCODED_COPIES).min(ENCODED).max(text);
    text.saturating_mul(SEND_COPIES)
        .saturating_add(encoded)
        .saturating_add(SEND_ROW.saturating_mul(rows))
}

/// What a converted record takes besides its text: its place in the list,
/// which doubles as it grows.
pub(crate) const ROW: usize = 3 * size_of::<bytes::Bytes>();

/// Taken by any request, however small.
pub(crate) const FIXED: usize = 16 * 1024;

/// One JSON value in a list that doubles as it grows.
pub(crate) const VALUE: usize = 3 * size_of::<serde_json::Value>();

/// One member of a JSON object besides the text of its key and value: its
/// entry and its place in the index, both doubling as they grow, and the
/// smallest allocation for each string.
pub(crate) const ENTRY: usize = VALUE + 3 * size_of::<(usize, String)>() + 64;

/// What one JSON member takes besides its text: `"":"",`.
const MEMBER: usize = 6;

/// What escaping adds to a member's own quotes in a value written as text.
const TEXT_QUOTES: usize = 4;

/// The longest text of any JSON number and its comma.
const NUMBER: usize = 25;

/// The longest text of any float written without an exponent.
pub(crate) const LONG_FLOAT: usize = 327;

/// Most buckets one side of a remote-write histogram expands to.
const MAX_GAP: usize = crate::server::prometheus_rw::convert::MAX_HISTOGRAM_BUCKETS;

/// The text of an empty bucket: `0.0,`.
const EMPTY_BUCKET: usize = 4;

/// Deepest nesting walked, the depth past which prost refuses a message.
const MAX_DEPTH: u32 = 100;

/// Most fields one [`Shape`] names.
const MAX_FIELDS: usize = 15;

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
    let slow = |bytes: &[u8]| -> usize {
        bytes
            .iter()
            .map(|&byte| usize::from(lengths[usize::from(byte)]))
            .sum()
    };
    let (words, tail) = text.as_chunks::<8>();
    words
        .iter()
        .map(|word| {
            if holds_escaped(u64::from_ne_bytes(*word)) {
                slow(word)
            } else {
                word.len()
            }
        })
        .sum::<usize>()
        + slow(tail)
}

/// Whether any of the eight bytes of `word` is a control character, a quote
/// or a backslash.
const fn holds_escaped(word: u64) -> bool {
    const LOW: u64 = u64::MAX / 0xff;
    const HIGH: u64 = LOW * 0x80;
    /// The top bit of a byte of `word` below `n`, which is at most 0x80.
    const fn below(word: u64, n: u64) -> u64 {
        word.wrapping_sub(LOW * n) & !word & HIGH
    }
    below(word, 0x20) | below(word ^ (LOW * b'"' as u64), 1) | below(word ^ (LOW * b'\\' as u64), 1)
        != 0
}

/// What the converter does with one message type.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Holds records, and none of its own fields are written.
    Group,
    /// Holds records, its own strings copied into every one of them.
    Copying,
    /// A record the converter emits.
    Record,
    /// Copied into every record beneath the message that holds it.
    Shared,
    /// Written into the message that holds it.
    Value,
    /// Decoded and never written.
    Unwritten,
}

/// The JSON one message becomes: the bytes of text, and the bytes its values
/// take before they are written.
#[derive(Debug, Default, Clone, Copy)]
struct Written {
    text: usize,
    tree: usize,
}

impl Written {
    fn add(&mut self, other: Self) {
        self.text = self.text.saturating_add(other.text);
        self.tree = self.tree.saturating_add(other.tree);
    }
}

/// One message type: what the converter does with it and the fields the walk
/// has to know. Any other string or bytes field counts as one string.
pub struct Shape {
    kind: Kind,
    /// What one takes besides its fields.
    own: Written,
    /// Whether the converter writes this message as JSON inside a string.
    text: bool,
    /// Whether some mode writes this record into the last one beside it.
    rides: bool,
    /// Whether field 1 is a gap of empty buckets after the one before it.
    gaps: bool,
    /// The key of the entry the converter also writes as a column of its own.
    column: Option<&'static str>,
    fields: &'static [Field],
}

impl Shape {
    const fn new(kind: Kind, own: Written, fields: &'static [Field]) -> Self {
        assert!(fields.len() <= MAX_FIELDS);
        Self {
            kind,
            own,
            text: false,
            rides: false,
            gaps: false,
            column: None,
            fields,
        }
    }

    /// A message that holds records.
    pub const fn group(fields: &'static [Field]) -> Self {
        Self::new(Kind::Group, Written { text: 0, tree: 0 }, fields)
    }

    /// A message that holds records and copies its own strings into each.
    pub const fn copying(fields: &'static [Field]) -> Self {
        Self::new(Kind::Copying, Written { text: 0, tree: 0 }, fields)
    }

    /// A record, of at most `text` bytes and `members` JSON values besides
    /// what its fields hold.
    pub const fn record(text: usize, members: usize, fields: &'static [Field]) -> Self {
        let tree = members * ENTRY;
        Self::new(Kind::Record, Written { text, tree }, fields)
    }

    /// A message copied into every record beside it.
    pub const fn shared(fields: &'static [Field]) -> Self {
        let own = Written {
            text: MEMBER,
            tree: ENTRY,
        };
        Self::new(Kind::Shared, own, fields)
    }

    /// A message written into the one that holds it, as at most `text` bytes
    /// and `members` JSON values besides what its fields hold.
    pub const fn value(text: usize, members: usize, fields: &'static [Field]) -> Self {
        let tree = members * ENTRY;
        Self::new(Kind::Value, Written { text, tree }, fields)
    }

    /// The key and value of one JSON member.
    pub const fn entry(fields: &'static [Field]) -> Self {
        Self::value(MEMBER, 1, fields)
    }

    /// A message decoded and never written.
    pub const fn unwritten(fields: &'static [Field]) -> Self {
        Self::new(Kind::Unwritten, Written { text: 0, tree: 0 }, fields)
    }

    /// This message, written as JSON inside a string.
    #[must_use]
    pub const fn as_text(mut self) -> Self {
        self.text = true;
        self
    }

    /// This record, which some mode writes into the last one beside it.
    #[must_use]
    pub const fn rides(mut self) -> Self {
        self.rides = true;
        self
    }

    /// This message, its field 1 the gap of empty buckets after the one before.
    #[must_use]
    pub const fn gaps(mut self) -> Self {
        self.gaps = true;
        self
    }

    /// This message, its entry under `key` written a second time as a column.
    #[must_use]
    pub const fn column(mut self, key: &'static str) -> Self {
        self.column = Some(key);
        self
    }

    fn field(&self, tag: u32) -> Option<(usize, &'static Field)> {
        self.fields
            .iter()
            .enumerate()
            .find(|(_, field)| field.tag == tag)
    }
}

/// One field of a message the walk has to know.
pub struct Field {
    tag: u32,
    /// The bytes one element takes in the list or map it decodes into, zero
    /// for a field that holds one value.
    slot: usize,
    map: bool,
    holds: Holds,
}

/// What a [`Field`] holds.
enum Holds {
    Message(&'static Shape),
    /// A string of a list.
    Text,
    /// Bytes written as hex.
    Hex,
    /// Bytes written as a string where they are UTF-8, as base64 otherwise.
    Raw,
    /// Numbers: how each is laid out, and what each becomes besides its text
    /// where it isn't written straight to text.
    Numbers {
        fixed: bool,
        valued: Option<Written>,
    },
}

impl Field {
    const fn new(tag: u32, slot: usize, holds: Holds) -> Self {
        Self {
            tag,
            slot,
            map: false,
            holds,
        }
    }

    /// One message.
    pub const fn one(tag: u32, shape: &'static Shape) -> Self {
        Self::new(tag, 0, Holds::Message(shape))
    }

    /// A list of messages, each decoded as a `T`.
    pub const fn many<T>(tag: u32, shape: &'static Shape) -> Self {
        Self::new(tag, size_of::<T>(), Holds::Message(shape))
    }

    /// A map from strings to `T`, each entry a message on the wire.
    pub const fn map<T>(tag: u32, entry: &'static Shape) -> Self {
        let mut field = Self::many::<(String, T)>(tag, entry);
        // Each place in the table has a control byte.
        field.slot += 1;
        field.map = true;
        field
    }

    /// A list of strings.
    pub const fn strings(tag: u32) -> Self {
        Self::new(tag, size_of::<String>(), Holds::Text)
    }

    /// Bytes the converter writes as hex.
    pub const fn hex(tag: u32) -> Self {
        Self::new(tag, 0, Holds::Hex)
    }

    /// Bytes the converter writes as they are where they are UTF-8.
    pub const fn raw(tag: u32) -> Self {
        Self::new(tag, 0, Holds::Raw)
    }

    /// A list of varints.
    pub const fn varints(tag: u32) -> Self {
        Self::numbers(tag, false)
    }

    /// A list of doubles or 64-bit fixed numbers.
    pub const fn fixed64s(tag: u32) -> Self {
        Self::numbers(tag, true)
    }

    const fn numbers(tag: u32, fixed: bool) -> Self {
        let holds = Holds::Numbers {
            fixed,
            valued: None,
        };
        Self::new(tag, size_of::<u64>(), holds)
    }

    /// This list, each number of it made at most `members` JSON values and
    /// `text` bytes besides its own before it is written.
    #[must_use]
    pub const fn valued(mut self, text: usize, members: usize) -> Self {
        if let Holds::Numbers { fixed, .. } = self.holds {
            let valued = Some(Written {
                text,
                tree: members * ENTRY,
            });
            self.holds = Holds::Numbers { fixed, valued };
        }
        self
    }

    /// The most bytes `count` elements take in a list or map that doubled as
    /// it grew.
    fn held(&self, count: usize) -> usize {
        let places = if self.map {
            // A table is at most seven eighths full.
            count + count / 7 + 1
        } else {
            count
        };
        places.next_power_of_two().max(4).saturating_mul(self.slot)
    }
}

/// What a request takes, added up along the walk.
#[derive(Debug, Default)]
struct Spent {
    records: usize,
    /// What prost allocates for it.
    decoded: usize,
    /// The largest list, which is held twice while it grows.
    growing: usize,
}

/// The records beneath a message.
#[derive(Debug, Default)]
struct Rows {
    count: usize,
    text: usize,
    /// The largest of them.
    longest: Written,
}

impl Rows {
    fn add(&mut self, row: Written) {
        self.count += 1;
        self.text = self.text.saturating_add(row.text);
        self.largest(row);
    }

    fn merge(&mut self, other: &Self) {
        self.count += other.count;
        self.text = self.text.saturating_add(other.text);
        self.largest(other.longest);
    }

    fn largest(&mut self, row: Written) {
        self.longest.text = self.longest.text.max(row.text);
        self.longest.tree = self.longest.tree.max(row.tree);
    }

    /// Copy `shared` into every record.
    fn copy(&mut self, shared: Written) {
        self.text = self
            .text
            .saturating_add(shared.text.saturating_mul(self.count));
        self.longest.add(shared);
    }
}

/// The most bytes `body`, a `what` laid out as `shape`, takes in memory while
/// it is decoded, converted and sent.
///
/// A body that is not valid protobuf is estimated up to where it stops
/// parsing, for prost to refuse with its own error.
///
/// # Errors
///
/// [`Error::Validation`] for a body past `cap`, naming the setting, past
/// [`MAX_RECORDS`] records, or holding a group, which no listener's protocol
/// uses and prost would skip unread.
pub fn admit(body: &[u8], shape: &Shape, what: &str, cap: usize) -> Result<usize> {
    let refuse = |why: &str| Error::Validation(format!("{what} {why}, send smaller batches"));
    let mut spent = Spent::default();
    let (_, rows) = walk(body, shape, 0, false, &mut spent).map_err(refuse)?;
    let convert = rows
        .text
        .saturating_add(ROW.saturating_mul(rows.count))
        // A record's values are built beside the shared ones they copy, and
        // the text it is written into doubles as it grows.
        .saturating_add(rows.longest.tree.saturating_mul(2))
        .saturating_add(rows.longest.text.saturating_mul(3));
    let decode = spent.decoded.saturating_add(spent.growing);
    // The body is let go once it is decoded, and the decoded request once it
    // is converted.
    let convert = decode.saturating_add(convert.max(body.len().saturating_mul(2)));
    let estimate = convert
        .max(send_bytes(rows.text, rows.count))
        .saturating_add(FIXED);
    if estimate > cap {
        return Err(refuse(&format!(
            "would take {estimate} bytes of memory, past the {cap} of {SETTING}"
        )));
    }
    Ok(estimate)
}

/// One field on the wire: its tag and what it holds.
enum Wire<'a> {
    Delimited(u32, &'a [u8]),
    Varint(u32, u64),
    Fixed64(u32, f64),
    Fixed32,
    Group,
}

fn next_varint(buf: &mut &[u8]) -> Option<u64> {
    let (&first, rest) = buf.split_first()?;
    if first < 0x80 {
        *buf = rest;
        return Some(u64::from(first));
    }
    decode_varint(buf).ok()
}

/// The next field of `buf`, `None` at its end or where it stops parsing.
fn next_field<'a>(buf: &mut &'a [u8]) -> Option<Wire<'a>> {
    let key = u32::try_from(next_varint(buf)?).ok()?;
    let tag = key >> 3;
    if tag == 0 {
        return None;
    }
    match key & 7 {
        0 => Some(Wire::Varint(tag, next_varint(buf)?)),
        1 => {
            let (bits, rest) = buf.split_first_chunk()?;
            *buf = rest;
            Some(Wire::Fixed64(tag, f64::from_le_bytes(*bits)))
        }
        2 => {
            let len = usize::try_from(next_varint(buf)?).ok()?;
            let (value, rest) = buf.split_at_checked(len)?;
            *buf = rest;
            Some(Wire::Delimited(tag, value))
        }
        3 | 4 => Some(Wire::Group),
        5 => {
            *buf = buf.get(4..)?;
            Some(Wire::Fixed32)
        }
        _ => None,
    }
}

/// The most text a float takes. One in a value written as text, or near
/// enough to 1, needs no long run of zeros.
fn float_len(number: f64, as_text: bool) -> usize {
    let near_one = number == 0.0 || (1e-5..1e17).contains(&number.abs());
    if as_text || near_one || !number.is_finite() {
        NUMBER
    } else {
        LONG_FLOAT
    }
}

/// The most text a varint field takes: a whole number, or `false`.
fn whole_len(number: u64) -> usize {
    match number {
        0..100_000 => 5,
        _ => NUMBER,
    }
}

/// Whether `entry` is a key and value under `key`.
fn is_entry(entry: &[u8], key: &str) -> bool {
    let mut fields = entry;
    std::iter::from_fn(|| next_field(&mut fields))
        .any(|field| matches!(field, Wire::Delimited(1, name) if name == key.as_bytes()))
}

/// The empty buckets field 1 of `span` puts ahead of it.
fn gap_before(span: &[u8]) -> Written {
    let mut fields = span;
    let gap = std::iter::from_fn(|| next_field(&mut fields))
        .map(|field| match field {
            // Zigzag: an even number is the gap doubled.
            Wire::Varint(1, number) if number % 2 == 0 => number / 2,
            _ => 0,
        })
        .max()
        .unwrap_or(0);
    let gap = usize::try_from(gap).unwrap_or(MAX_GAP).min(MAX_GAP);
    Written {
        text: gap * EMPTY_BUCKET,
        tree: gap * VALUE,
    }
}

/// What the message `buf` of `shape` becomes, and the records beneath it.
/// `as_text` is whether it sits in a value written as text.
fn walk(
    buf: &[u8],
    shape: &Shape,
    depth: u32,
    as_text: bool,
    spent: &mut Spent,
) -> std::result::Result<(Written, Rows), &'static str> {
    let outermost = shape.text && !as_text;
    let as_text = as_text || shape.text;
    let lengths = if as_text { &ESCAPED_TWICE } else { &ESCAPED };
    let mut own = shape.own;
    if as_text {
        own.text += TEXT_QUOTES;
    }
    let mut shared = Written::default();
    let mut rows = Rows::default();
    let mut riding = Written::default();
    let mut counts = [0_usize; MAX_FIELDS];

    let mut fields = buf;
    while let Some(field) = next_field(&mut fields) {
        let (tag, value) = match field {
            Wire::Delimited(tag, value) => (tag, value),
            Wire::Group => return Err("carries a protobuf group"),
            Wire::Fixed32 => continue,
            Wire::Varint(tag, number) => {
                match shape.field(tag) {
                    Some((at, _)) => {
                        counts[at] += 1;
                        own.add(number_in_list());
                    }
                    None if shape.gaps && tag == 1 => {}
                    None if shape.kind == Kind::Value => own.text += whole_len(number),
                    None => {}
                }
                continue;
            }
            Wire::Fixed64(tag, number) => {
                if let Some((at, _)) = shape.field(tag) {
                    counts[at] += 1;
                    own.add(number_in_list());
                } else if shape.kind == Kind::Value {
                    own.text += float_len(number, as_text);
                }
                continue;
            }
        };
        let Some((at, field)) = shape.field(tag) else {
            spent.decoded += value.len().max(8);
            let string = Written {
                text: sum_lengths(value, lengths),
                tree: value.len(),
            };
            match shape.kind {
                Kind::Copying => shared.add(Written {
                    text: string.text + MEMBER,
                    tree: string.tree + ENTRY,
                }),
                Kind::Group | Kind::Unwritten => {}
                Kind::Record | Kind::Shared | Kind::Value => own.add(string),
            }
            continue;
        };
        match &field.holds {
            Holds::Message(child) => {
                counts[at] += 1;
                if child.kind == Kind::Record {
                    spent.records += 1;
                    if spent.records > MAX_RECORDS {
                        return Err("carries more than the most records one request may");
                    }
                }
                if depth >= MAX_DEPTH {
                    // prost refuses a message nested past here.
                    continue;
                }
                let (mut written, beneath) = walk(value, child, depth + 1, as_text, spent)?;
                // The first one's field is where the buckets start, which fills none.
                if child.gaps && counts[at] > 1 {
                    written.add(gap_before(value));
                }
                if shape.column.is_some_and(|key| is_entry(value, key)) {
                    let column = written;
                    written.add(column);
                }
                match child.kind {
                    Kind::Group | Kind::Copying => rows.merge(&beneath),
                    Kind::Record => {
                        rows.add(written);
                        if child.rides {
                            riding.add(written);
                        }
                    }
                    Kind::Shared => shared.add(written),
                    Kind::Value => own.add(written),
                    Kind::Unwritten => {}
                }
            }
            Holds::Text => {
                counts[at] += 1;
                spent.decoded += value.len().max(8);
                own.add(Written {
                    text: sum_lengths(value, lengths) + MEMBER,
                    tree: value.len() + VALUE,
                });
            }
            Holds::Hex => {
                spent.decoded += value.len().max(8);
                own.add(Written {
                    text: 2 * value.len(),
                    tree: 2 * value.len(),
                });
            }
            Holds::Raw => {
                spent.decoded += value.len().max(8);
                let base64 = value.len().div_ceil(3) * 4;
                own.add(Written {
                    text: sum_lengths(value, lengths).max(base64),
                    tree: base64,
                });
            }
            Holds::Numbers { fixed, valued } => {
                let count = if *fixed {
                    value.len() / size_of::<u64>()
                } else {
                    // The last byte of a varint has its top bit clear.
                    value.iter().filter(|&&byte| byte < 0x80).count()
                };
                counts[at] += count;
                own.text += if *fixed || valued.is_some() {
                    count * NUMBER
                } else {
                    // Seven bits write at most three digits.
                    3 * value.len() + count
                };
                if let Some(each) = valued {
                    own.text += count * each.text;
                    own.tree += count * each.tree;
                }
            }
        }
    }

    for (field, count) in shape.fields.iter().zip(counts) {
        if field.slot > 0 && count > 0 {
            spent.decoded = spent.decoded.saturating_add(field.held(count));
            spent.growing = spent.growing.max(count.saturating_mul(field.slot));
        }
    }
    if outermost {
        // Held as a string too, in a buffer that doubled as it grew.
        own.tree = own.tree.saturating_add(own.text.saturating_mul(2));
    }
    if shape.kind == Kind::Copying || shape.kind == Kind::Group {
        rows.copy(shared);
        rows.longest.add(riding);
    }
    Ok((own, rows))
}

/// One number of a list that is not packed, whatever its list makes of it.
const fn number_in_list() -> Written {
    Written {
        text: 2 * NUMBER,
        tree: 2 * ENTRY,
    }
}

/// A protobuf message whose memory the walk estimates.
pub trait Budgeted {
    /// What a refusal calls the message.
    const WHAT: &'static str;

    /// Its fields.
    fn shape() -> &'static Shape;
}

/// The prost codec, with every message estimated and its memory reserved
/// before it decodes.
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

/// Decodes `U` once its memory is reserved.
#[derive(Debug, Clone, Copy)]
pub struct BudgetDecoder<U>(PhantomData<U>);

impl<U: Message + Default + Budgeted> Decoder for BudgetDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> std::result::Result<Option<U>, Status> {
        let message = buf.copy_to_bytes(buf.remaining());
        admit(&message, U::shape(), U::WHAT, charged::cap_here())
            .and_then(charged::hold_here)
            .map_err(|e| charged::refuse_here(&e))?;
        U::decode(message).map(Some).map_err(|e| {
            let e = Error::Validation(format!("{} is not valid protobuf: {e}", U::WHAT));
            charged::unreadable_here(&e)
        })
    }

    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use prost::encoding::{WireType, encode_key, encode_varint};

    use super::*;

    /// The protobuf field `tag` holding `payload`.
    fn field(tag: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        encode_key(tag, WireType::LengthDelimited, &mut out);
        encode_varint(payload.len() as u64, &mut out);
        out.extend_from_slice(payload);
        out
    }

    type Slot = [u64; 4];
    static TEXT: Shape = Shape::value(0, 0, &[]).as_text();
    static LABEL: Shape = Shape::shared(&[Field::one(2, &TEXT), Field::hex(3)]);
    static NUMBERS: Shape = Shape::value(0, 0, &[]);
    static SPAN: Shape = Shape::value(0, 0, &[]).gaps();
    static ITEM: Shape = Shape::record(
        0,
        0,
        &[
            Field::one(2, &NUMBERS),
            Field::many::<Slot>(3, &SPAN),
            Field::raw(4),
        ],
    );
    static GROUP: Shape = Shape::group(&[Field::one(1, &LABEL), Field::many::<Slot>(2, &ITEM)]);
    static REQUEST: Shape = Shape::group(&[Field::many::<Slot>(1, &GROUP)]);
    static NAMED: Shape = Shape::copying(&[Field::many::<Slot>(2, &ITEM)]);
    static NAMED_REQUEST: Shape = Shape::group(&[Field::many::<Slot>(1, &NAMED)]);

    fn items(count: usize) -> Vec<u8> {
        field(2, &[]).repeat(count)
    }

    /// The text of the records each body makes: what every byte of a string
    /// becomes, and how often a shared message is written.
    #[test]
    fn a_records_text_is_what_the_converter_writes() {
        // A label holding 100 of `byte` in its field `tag`, over three records.
        let label = |tag: u32, byte: u8| field(1, &field(tag, &[byte; 100]));
        let labelled = |label: Vec<u8>| field(1, &[label, items(3)].concat());
        let nested = |byte: u8| labelled(field(1, &field(2, &field(1, &[byte; 100]))));
        let named = |byte: u8| field(1, &[field(3, &[byte; 100]), items(3)].concat());
        let item = |holds: Vec<u8>| field(1, &field(2, &holds));
        let double = |number: f64| {
            let mut out = Vec::new();
            prost::encoding::double::encode(1, &number, &mut out);
            item(field(2, &out))
        };
        let spans = |offsets: [i32; 2]| {
            let span = |offset| {
                let mut out = Vec::new();
                prost::encoding::sint32::encode(1, &offset, &mut out);
                field(3, &out)
            };
            item(offsets.map(span).concat())
        };
        let cases: [(&str, Vec<u8>, &Shape, usize); 21] = [
            ("shared text", labelled(label(1, b'x')), &REQUEST, 3 * 106),
            (
                "a shared message after its records",
                field(1, &[items(3), label(1, b'x')].concat()),
                &REQUEST,
                3 * 106,
            ),
            (
                "a shared message beside another group's records",
                [field(1, &label(1, b'x')), field(1, &items(3))].concat(),
                &REQUEST,
                0,
            ),
            (
                "control characters",
                labelled(label(1, 1)),
                &REQUEST,
                3 * 606,
            ),
            ("line feeds", labelled(label(1, b'\n')), &REQUEST, 3 * 206),
            ("quotes", labelled(label(1, b'"')), &REQUEST, 3 * 206),
            ("backslashes", labelled(label(1, b'\\')), &REQUEST, 3 * 206),
            ("high bytes", labelled(label(1, 0xc3)), &REQUEST, 3 * 106),
            ("hex", labelled(label(3, 0xff)), &REQUEST, 3 * 206),
            ("text in text", nested(b'x'), &REQUEST, 3 * 110),
            ("control characters in text", nested(1), &REQUEST, 3 * 710),
            ("line feeds in text", nested(b'\n'), &REQUEST, 3 * 310),
            ("quotes in text", nested(b'"'), &REQUEST, 3 * 410),
            (
                "a copying message's string",
                named(b'x'),
                &NAMED_REQUEST,
                3 * 106,
            ),
            ("a group's own string", named(b'x'), &REQUEST, 0),
            ("base64", item(field(4, &[0xff; 99])), &REQUEST, 132),
            ("a short float", double(0.25), &REQUEST, NUMBER),
            (
                "a float 300 digits long",
                double(f64::MIN_POSITIVE),
                &REQUEST,
                LONG_FLOAT,
            ),
            ("a gap of buckets", spans([0, 100]), &REQUEST, 400),
            ("a gap going back", spans([0, -100]), &REQUEST, 0),
            ("a first bucket far out", spans([5000, 0]), &REQUEST, 0),
        ];
        for (name, body, shape, want) in cases {
            let (_, rows) = walk(&body, shape, 0, false, &mut Spent::default()).unwrap();
            assert_eq!(rows.text, want, "{name}");
        }
    }

    /// The most the send of `rows` records of `each` bytes held, from the
    /// converted records to a gRPC destination's answer.
    fn held_to_send(rows: usize, each: usize) -> u64 {
        use bytes::Bytes;
        use scalo::transport::AcknowledgementsConfig;
        use tokio_util::sync::CancellationToken;

        use crate::config::{Config, DestinationSpec, GrpcDestination, SharedConfig};
        use crate::pipeline::PipelineState;
        use crate::sink::grpc::test_destination::TestDestination;
        use crate::tenancy::{Ingest, Principal};

        // The allocations of one thread are counted, and the destination's are not the receiver's.
        let elsewhere = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let destination = elsewhere.block_on(async { TestDestination::start() });
        let mut config = Config::default();
        config.destinations.default = "alpha".into();
        config.destinations.named.insert(
            "alpha".to_string(),
            DestinationSpec {
                grpc: Some(GrpcDestination {
                    endpoint: destination.endpoint().to_string(),
                    ..GrpcDestination::default()
                }),
                kafka: None,
            },
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let pipeline = PipelineState::new(SharedConfig::new(config), CancellationToken::new());
        let pipeline = runtime.block_on(pipeline).unwrap();
        let acks = pipeline.acks("test", AcknowledgementsConfig::default(), None);
        let ingest = Ingest::sent(Principal::Listener("test"));
        let send = |rows: usize| {
            let record = format!(r#"{{"a":"{}"}}"#, "x".repeat(each - 8));
            let records = (0..rows).map(|_| Bytes::from(record.clone())).collect();
            let sent =
                pipeline.process_reserved(pipeline.reservation(), records, &acks, None, &ingest);
            assert_eq!(runtime.block_on(sent).accepted, rows);
        };
        // The connection to the destination is made once.
        send(1);
        allocation_counter::measure(|| send(rows)).bytes_max
    }

    /// What a send holds is within what is reserved for it, for records of
    /// little text, where their places count most, and of much.
    #[test]
    fn a_send_holds_no_more_than_is_reserved_for_it() {
        for (rows, each) in [
            (20_000, 8),
            // Batches whose buffer has just doubled.
            (5_000, 137),
            (1_000, 1_000),
            (100, 11_250),
            // One call, and more than one.
            (15, 1_000_000),
            (60, 1_000_000),
        ] {
            let held = held_to_send(rows, each);
            let reserved = (send_bytes(rows * each, rows) + FIXED) as u64;
            assert!(
                held <= reserved,
                "{rows} records of {each} bytes: {held} of {reserved}"
            );
        }
    }

    /// Each body at a limit and past it, and bodies left for prost to refuse.
    #[test]
    fn a_request_past_a_limit_is_refused() {
        let labelled = field(
            1,
            &[field(1, &field(1, &[b'x'; 1000])), items(1000)].concat(),
        );
        let estimate = admit(&labelled, &REQUEST, "request", usize::MAX).unwrap();
        let cases: [(&str, Vec<u8>, usize, Option<&str>); 7] = [
            (
                "records at the limit",
                field(1, &items(MAX_RECORDS)),
                usize::MAX,
                None,
            ),
            (
                "records past the limit",
                field(1, &items(MAX_RECORDS + 1)),
                usize::MAX,
                Some("most records"),
            ),
            ("memory at the cap", labelled.clone(), estimate, None),
            ("memory past the cap", labelled, estimate - 1, Some(SETTING)),
            (
                "a group ahead of the records",
                [vec![0x13, 0x14], field(1, &items(1))].concat(),
                usize::MAX,
                Some("group"),
            ),
            ("not protobuf", vec![0xff; 3], usize::MAX, None),
            ("empty", Vec::new(), usize::MAX, None),
        ];
        for (name, body, cap, refused) in cases {
            match (admit(&body, &REQUEST, "request", cap), refused) {
                (Ok(_), None) => {}
                (Err(e), Some(text)) => assert!(e.to_string().contains(text), "{name}: {e}"),
                (got, want) => panic!("{name}: got {got:?}, want refusal {want:?}"),
            }
        }
    }
}
