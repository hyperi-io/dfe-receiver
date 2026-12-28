// Project:   dfe-receiver
// File:      src/server/estimate.rs
// Purpose:   Estimate the memory a text or MessagePack body takes, before it is parsed
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What a JSON, XML, line or MessagePack body takes in memory once parsed.
//!
//! One pass counts what allocates (values, elements, lines) and prices each at
//! the most it can take, so an estimate is over the truth and never under it.
//! [`crate::server::budget`] does the same for protobuf.

use memchr::{memchr, memchr_iter, memchr2, memchr3, memmem};
use rmp::Marker;
use scalo::grippo::xml::{EnvelopeSpec, Envelopes, RecordSpec, XmlConfig};

use crate::error::{Error, Result};
use crate::server::budget::{
    ENTRY, FIXED, LONG_FLOAT, MAX_RECORDS, ROW, SETTING, VALUE, json_len, send_bytes,
};
use crate::server::fluent::scan::head;
use crate::server::http::events_array;
use crate::server::splunk_hec::convert::HecEvent;
use crate::server::xml::FEED_BYTES;

/// A body no larger is parsed uncounted: it is converted without a pause, so
/// no more of them are in memory at once than there are worker threads.
pub(crate) const UNCOUNTED: usize = 4 * 1024;

/// What a container of JSON values takes besides its entries.
const CONTAINER: usize = 128;

/// The longest text of a JSON number written without its exponent.
const EXPONENT: usize = 24;

/// The text and heap of what a listener adds to a record.
const STAMP: usize = 256;

/// What a record of an XML document says of where it was, besides its path.
const XML_META: usize = 160;

/// What the XML reader holds for an element or attribute of the record it is
/// reading, besides its text.
const XML_PART: usize = 128;

/// The JSON punctuation of an XML element or attribute past its own markup.
const XML_MARKS: usize = 16;

/// The text of a log format's own field names, for a line it parsed.
const FORMAT_NAMES: usize = 1024;

/// How many times its own text a line's parsed fields take.
const FIELDS: usize = 4;

/// One field of a parsed line besides its name and text: its place in each of
/// the parser's lists, which double as they grow.
const FIELD: usize = 512;

/// What a line parser sets up for itself, whatever the line.
const PARSER: usize = 256 * 1024;

/// The most memory the fields of one line may take. A line that would take more
/// isn't parsed.
const LINE: usize = 32 * 1024 * 1024;

/// The deepest element of a line that is parsed as XML.
const LINE_DEPTH: usize = 64;

/// `estimate`, refused past `cap`.
///
/// # Errors
///
/// [`Error::Validation`] naming the setting.
pub(crate) fn admit(estimate: usize, what: &str, cap: usize) -> Result<usize> {
    if estimate > cap {
        return Err(Error::Validation(format!(
            "{what} would take {estimate} bytes of memory, past the {cap} of {SETTING}, \
             send smaller batches"
        )));
    }
    Ok(estimate)
}

/// Records of `text` bytes made while `parsed` bytes are held, then sent.
fn converted(parsed: usize, text: usize, rows: usize) -> usize {
    parsed
        .saturating_add(text)
        .saturating_add(ROW.saturating_mul(rows))
        .max(send_bytes(text, rows))
        .saturating_add(FIXED)
}

/// A batched `/ingest` body, an object of `events` among them.
#[must_use]
pub fn batch_rows(body: &[u8]) -> usize {
    // It may turn out to be lines, the first of them such an object.
    json_rows(body).max(events_array(body).map_or(0, json_rows))
}

/// A JSON array or lines of JSON, whose records are slices of `body`.
#[must_use]
pub fn json_rows(body: &[u8]) -> usize {
    let array = body.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'[');
    let mut between = memchr_iter(b'\n', body).count();
    if array {
        // A body that opens with `[` may still turn out to be lines.
        between = between.max(memchr_iter(b',', body).count());
    }
    let rows = (between + 1).min(MAX_RECORDS);
    converted(body.len(), body.len(), rows)
}

/// The lines of a text body that aren't empty.
fn lines(body: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut start = 0;
    let ends = memchr_iter(b'\n', body).chain([body.len()]);
    ends.filter_map(move |end| {
        let line = &body[start..end];
        start = end + 1;
        (!line.is_empty()).then_some(line)
    })
}

/// How many lines a text body has, and the longest.
fn measured(body: &[u8]) -> (usize, usize) {
    lines(body).fold((0, 0), |(count, longest), line| {
        ((count + 1).min(MAX_RECORDS + 1), longest.max(line.len()))
    })
}

/// What a log format's parser holds for the fields of `line` besides their
/// text, `None` for a line too large to parse. Each field has a name of its
/// own, and an XML element's is its whole path.
pub(crate) fn line_fields(line: &[u8]) -> Option<usize> {
    let xml = Xml::scan(line);
    let levels = xml.levels.iter().take(LINE_DEPTH);
    let deepest = levels.clone().map(|level| level.path).max().unwrap_or(0);
    let elements: usize = levels.map(|level| level.count * level.path).sum();
    let names = elements + xml.attributes * deepest;
    let fields = 16 + xml.elements + memchr_iter(b'=', line).count();
    // Each name is in two buffers that double.
    let held = 6 * names + FIELD * fields;
    (held <= LINE).then_some(held)
}

/// The most the parser of `body`'s lines holds at once.
fn most_fields(body: &[u8]) -> usize {
    PARSER + lines(body).filter_map(line_fields).max().unwrap_or(0)
}

/// The most `text` takes as a JSON string. A byte that isn't UTF-8 becomes
/// three.
fn string_len(text: &[u8]) -> usize {
    let lossy = if std::str::from_utf8(text).is_ok() {
        1
    } else {
        3
    };
    json_len(text).saturating_mul(lossy)
}

/// A text body, each line made a record of the fields a log format gives it.
#[must_use]
pub fn parsed_lines(body: &[u8]) -> usize {
    let (count, longest) = measured(body);
    let text = FIELDS * string_len(body) + count * FORMAT_NAMES;
    let one = most_fields(body) + 8 * FIELDS * longest;
    converted(2 * body.len() + one, text, count)
}

/// A Splunk HEC raw body, `copied` bytes of metadata written into the record of
/// every line, the line itself twice where it is captured.
#[must_use]
pub fn hec_lines(body: &[u8], copied: usize, captured: bool, autoparsed: bool) -> usize {
    let (count, longest) = measured(body);
    let line = string_len(body);
    let mut text = line * (1 + usize::from(captured)) + count * (copied + STAMP);
    // One line is a string, a lossy copy, a capture and a buffer that doubles.
    let mut one = 24 * longest + 4 * copied;
    if autoparsed {
        text += FIELDS * line + count * FORMAT_NAMES;
        one += most_fields(body) + 8 * FIELDS * longest;
    }
    let slices = 3 * size_of::<&[u8]>() * count;
    converted(2 * body.len() + slices + one, text, count)
}

/// What a JSON text parses to.
#[derive(Debug, Default, PartialEq, Eq)]
struct Json {
    members: usize,
    elements: usize,
    containers: usize,
    exponents: usize,
    /// Objects outside any other, and the longest of them.
    documents: usize,
    longest: usize,
}

impl Json {
    /// Count `body` up to its end, valid or not. A parser stops at the first
    /// error, so it allocates for no more than this counts.
    fn scan(body: &[u8]) -> Self {
        let mut found = Self::default();
        let (mut at, mut depth, mut start) = (0, 0_usize, 0);
        // One bit a level, set for an array. serde_json refuses a deeper text.
        let mut arrays = 0_u128;
        while let Some(&byte) = body.get(at) {
            match byte {
                b'"' => {
                    at = end_of_string(body, at + 1);
                    continue;
                }
                b'{' | b'[' => {
                    if depth == 0 {
                        found.documents += 1;
                        start = at;
                    }
                    found.containers += 1;
                    found.elements += usize::from(byte == b'[');
                    depth += 1;
                    arrays = arrays << 1 | u128::from(byte == b'[');
                }
                b'}' | b']' => {
                    depth = depth.saturating_sub(1);
                    arrays >>= 1;
                    if depth == 0 {
                        found.longest = found.longest.max(at + 1 - start);
                    }
                }
                b',' => found.elements += usize::from(arrays & 1 == 1),
                b':' => found.members += 1,
                b'e' | b'E' => found.exponents += 1,
                _ => {}
            }
            at += 1;
        }
        if depth > 0 {
            found.longest = found.longest.max(body.len() - start);
        }
        found
    }

    /// The bytes its values take, besides the text of its strings.
    fn tree(&self) -> usize {
        self.members * ENTRY + self.elements * (VALUE + 16) + self.containers * CONTAINER
    }
}

/// The offset past the quote that ends the string `body` holds from `at`.
fn end_of_string(body: &[u8], mut at: usize) -> usize {
    while let Some(found) = body.get(at..).and_then(|rest| memchr2(b'"', b'\\', rest)) {
        at += found + 1;
        if body[at - 1] == b'"' {
            return at;
        }
        at += 1;
    }
    body.len()
}

/// A Splunk HEC event body, every event parsed before the first is converted.
#[must_use]
pub fn hec_events(body: &[u8]) -> usize {
    let json = Json::scan(body);
    let events = json.documents.min(MAX_RECORDS + 1);
    let text = body.len() + json.exponents * EXPONENT + events * STAMP;
    let parsed = 3 * body.len()
        + json.tree()
        + events * 3 * size_of::<HecEvent>()
        // The buffer one record is written into doubles as it grows.
        + 3 * json.longest;
    converted(parsed, text, events)
}

/// A GELF message, its `short_message` in the record twice.
#[must_use]
pub fn gelf(body: &[u8]) -> usize {
    let json = Json::scan(body);
    let text = 2 * (body.len() + json.exponents * EXPONENT) + STAMP;
    // The record is written into a buffer that can double.
    converted(3 * body.len() + 2 * json.tree() + text, text, 1)
}

/// What a filter that reads one JSON record of `body` as a value takes.
pub(crate) fn json_value(body: &[u8]) -> usize {
    Json::scan(body).tree() + 4 * body.len()
}

/// What decoding a run of MessagePack and writing it as JSON takes.
#[derive(Debug, Default)]
pub struct Tally {
    /// The bytes themselves and the values decoded from them.
    pub decoded: usize,
    /// The most their JSON text takes.
    text: usize,
    /// The most one value at each of the outermost depths takes, decoded and
    /// converted on its own: a packed entry, a Message's record and a Forward
    /// entry.
    largest: [usize; 3],
}

/// One open array or map of a [`Tally`].
struct Open {
    left: u64,
    map: bool,
    /// Whether it is written out as text to make a map key.
    in_key: bool,
}

/// One MessagePack value in a list that doubles as it grows, and the smallest
/// allocation for its payload.
const UNPACKED: usize = 3 * size_of::<rmpv::Value>() + 16;

/// The most of a payload the MessagePack reader allocates before it reads any.
const PREALLOCATED: usize = 64 * 1024;

/// The longest JSON text of a number, or of what goes round any other value.
const PLAIN: usize = 31;

impl Tally {
    /// Tally `buf`, which a [`Scanner`](crate::server::fluent::scan::Scanner)
    /// passed.
    #[must_use]
    pub fn of(buf: &[u8]) -> Self {
        let mut found = Self {
            decoded: buf.len(),
            ..Self::default()
        };
        let mut open: Vec<Open> = Vec::new();
        // The cost so far, and what it was as the value at each depth began.
        let (mut cost, mut began) = (0, [0; 3]);
        let mut at = 0;
        while let Some(Ok(head)) = buf.get(at..).and_then(head) {
            let Some(value) = buf[at..].get(..head.len + head.payload) else {
                break;
            };
            let (header, payload) = value.split_at(head.len);
            at += value.len();
            if let Some(began) = began.get_mut(open.len()) {
                *began = cost;
            }

            let marker = Marker::from_u8(header[0]);
            let map = matches!(marker, Marker::FixMap(_) | Marker::Map16 | Marker::Map32);
            let in_key = open.last().is_some_and(|parent| {
                parent.in_key || parent.map && parent.left % 2 == 0 && head.children > 0
            });
            let text = PLAIN + unpacked_text(marker, header, payload, in_key);
            let grown = if payload.len() > PREALLOCATED { 3 } else { 1 };
            let tree = UNPACKED + grown * payload.len();
            found.text += text;
            found.decoded += tree;
            // Its JSON value, the text there and in a buffer that doubles, and
            // of a key in each piece it is joined from.
            cost += tree + ENTRY + text * if in_key { 8 } else { 4 };

            if head.children > 0 {
                open.push(Open {
                    left: head.children,
                    map,
                    in_key,
                });
                continue;
            }
            loop {
                if let Some(largest) = found.largest.get_mut(open.len()) {
                    *largest = (*largest).max(cost - began[open.len()]);
                }
                let Some(last) = open.last_mut() else { break };
                last.left -= 1;
                if last.left > 0 {
                    break;
                }
                open.pop();
            }
        }
        found
    }

    /// A Fluent Message, its record tagged `tag`.
    #[must_use]
    pub fn message(&self, tag: &[u8]) -> usize {
        self.records(self.decoded, 1, tag, 1)
    }

    /// A Fluent Forward message, its `entries` tagged `tag`.
    #[must_use]
    pub fn forward(&self, tag: &[u8], entries: usize) -> usize {
        self.records(self.decoded, 2, tag, entries)
    }

    /// The `packed` entries of a Fluent message that takes `message` bytes
    /// decoded. They may have been inflated into a buffer that doubled.
    #[must_use]
    pub fn packed(message: usize, packed: &[u8], tag: &[u8], entries: usize) -> usize {
        Self::of(packed).records(message + 2 * packed.len(), 0, tag, entries)
    }

    /// `entries` at `depth` made records one at a time, beside `held` bytes.
    fn records(&self, held: usize, depth: usize, tag: &[u8], entries: usize) -> usize {
        let stamped = string_len(tag) + STAMP;
        // One entry's stamp is a value, then in a buffer that doubles.
        let one = self.largest[depth] + 5 * stamped;
        converted(held + one, self.text + entries * stamped, entries)
    }
}

/// The most JSON text a MessagePack value takes past [`PLAIN`]. A map key that
/// isn't a string is written out as text, floats in full and bytes as a list.
fn unpacked_text(marker: Marker, header: &[u8], payload: &[u8], in_key: bool) -> usize {
    match marker {
        Marker::FixStr(_) | Marker::Str8 | Marker::Str16 | Marker::Str32 => {
            if in_key {
                // An escape, itself escaped.
                7 * payload.len()
            } else {
                string_len(payload)
            }
        }
        Marker::F64 => match header[1..].try_into().map(f64::from_be_bytes) {
            Ok(float) if float == 0.0 || (1e-5..1e17).contains(&float.abs()) => 0,
            _ => LONG_FLOAT,
        },
        Marker::F32 => 64,
        _ => 5 * payload.len(),
    }
}

/// What an XML text holds.
#[derive(Debug, Default, PartialEq, Eq)]
struct Xml {
    elements: usize,
    attributes: usize,
    /// The elements at each depth. The last also has every deeper one.
    levels: Vec<Level>,
}

/// The elements at one depth of an XML text.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Level {
    count: usize,
    /// The most bytes the names from the root to one of them take.
    path: usize,
    /// Where the second of them starts.
    second: Option<usize>,
}

/// The most depths told apart.
const LEVELS: usize = 256;

impl Xml {
    fn scan(body: &[u8]) -> Self {
        let mut found = Self::default();
        let (mut at, mut depth, mut path) = (0, 0_usize, 0_usize);
        while let Some(open) = body.get(at..).and_then(|rest| memchr(b'<', rest)) {
            at += open + 1;
            let tag = &body[at..];
            let skip = [
                (&b"!--"[..], &b"-->"[..]),
                (b"![CDATA[", b"]]>"),
                (b"?", b"?>"),
            ]
            .into_iter()
            .find(|(start, _)| tag.starts_with(start));
            if let Some((_, end)) = skip {
                at += memmem::find(tag, end).map_or(tag.len(), |found| found + end.len());
                continue;
            }
            let closing = tag.first() == Some(&b'/');
            let name = &tag[usize::from(closing)..];
            let name = name
                .iter()
                .position(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n' | b'/' | b'>'))
                .unwrap_or(name.len());
            let (end, quotes) = end_of_tag(tag);
            at += end;
            if closing {
                path = path.saturating_sub(name + 1);
                depth = depth.saturating_sub(1);
                continue;
            }
            found.elements += 1;
            found.attributes += quotes;
            let level = depth.min(LEVELS - 1);
            if found.levels.len() <= level {
                found.levels.resize(level + 1, Level::default());
            }
            let level = &mut found.levels[level];
            level.count += 1;
            level.path = level.path.max(path + name + 1);
            if level.count == 2 {
                level.second = Some(at - end);
            }
            if end < 2 || tag[end - 2] != b'/' {
                path += name + 1;
                depth += 1;
            }
        }
        found
    }
}

/// The offset past the `>` that ends `tag`, and the quoted values ahead of it.
fn end_of_tag(tag: &[u8]) -> (usize, usize) {
    let (mut at, mut quoted) = (0, 0);
    while let Some(found) = tag
        .get(at..)
        .and_then(|rest| memchr3(b'>', b'"', b'\'', rest))
    {
        at += found + 1;
        let byte = tag[at - 1];
        if byte == b'>' {
            return (at, quoted);
        }
        quoted += 1;
        at += memchr(byte, &tag[at..]).map_or(tag.len() - at, |end| end + 1);
    }
    (tag.len(), quoted)
}

/// The depths of `body` that may hold its records as `config` reads it.
///
/// Left to find them, the reader goes down while an element has one child, in
/// the text it holds by then, and an envelope puts them somewhere below it.
fn record_levels<'a>(xml: &'a Xml, body: &[u8], config: &XmlConfig) -> &'a [Level] {
    let last = xml.levels.len().saturating_sub(1);
    let repeats_by = |read: usize| {
        let repeats = |level: &Level| level.second.is_some_and(|at| at < read);
        xml.levels.iter().position(repeats)
    };
    let (first, last) = match &config.record {
        RecordSpec::Path(path) => {
            let level = path.len().saturating_sub(1).min(last);
            (level, level)
        }
        _ if config.dialects == Envelopes::Auto && opens_envelope(body, &config.envelopes) => {
            (0, last)
        }
        _ => {
            let read = config.limits.detect_bytes;
            (
                repeats_by(read.saturating_add(FEED_BYTES)).unwrap_or(0),
                repeats_by(read).unwrap_or(last),
            )
        }
    };
    xml.levels.get(first..=last).unwrap_or_default()
}

/// Whether the first element of `body` has the name of one of `envelopes`.
fn opens_envelope(body: &[u8], envelopes: &[EnvelopeSpec]) -> bool {
    memchr_iter(b'<', body)
        .map(|at| &body[at + 1..])
        .find(|tag| !matches!(tag.first(), Some(b'?' | b'!')))
        .is_some_and(|tag| {
            let ends = |byte: &u8| byte.is_ascii_whitespace() || matches!(byte, b'/' | b'>');
            let name = tag.split(ends).next().unwrap_or_default();
            let local = memchr(b':', name).map_or(name, |colon| &name[colon + 1..]);
            envelopes.iter().any(|e| e.element.as_bytes() == local)
        })
}

/// An XML body, its records the elements of one depth. The reader holds the
/// text while it looks for them.
#[must_use]
pub fn xml_records(body: &[u8], config: &XmlConfig) -> usize {
    let xml = Xml::scan(body);
    let levels = record_levels(&xml, body, config).iter();
    let records = levels.clone().map(|level| level.count).max().unwrap_or(0);
    let placed = levels.map(|level| level.count * (XML_META + 3 * level.path));
    let parts = xml.elements + xml.attributes;
    let text = json_len(body) + placed.max().unwrap_or(0) + parts * XML_MARKS;
    let found = 6 * body.len() + parts * XML_PART + text + ROW * records;
    found
        .max(send_bytes(text, records.min(MAX_RECORDS)))
        .saturating_add(FIXED)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each text, cut short or not, with its members, elements, containers,
    /// exponents and documents, and the longest document.
    #[test]
    fn a_json_scan_counts_what_a_parser_allocates() {
        for (text, [members, elements, containers, exponents, documents, longest]) in [
            ("", [0; 6]),
            ("7 null", [0; 6]),
            ("{}", [0, 0, 1, 0, 1, 2]),
            (r#"{"a":1,"b":[1,2,3]}"#, [2, 3, 2, 0, 1, 19]),
            (r#"{"a":{"b":[{},{}]}}"#, [2, 2, 5, 0, 1, 19]),
            (r#"{"a":1e9}{"bc":2E9}"#, [2, 0, 2, 2, 2, 10]),
            (r#"{"a":"{[,:e\"\\"}"#, [1, 0, 1, 0, 1, 17]),
            (r#"{"a":[1,2"#, [1, 2, 2, 0, 1, 9]),
            (r#"{"a":"never ends"#, [1, 0, 1, 0, 1, 16]),
            (r#"{"a":"ends in \"#, [1, 0, 1, 0, 1, 15]),
            // Not JSON from its first byte, so any count will do.
            ("]]}{", [0, 0, 1, 0, 1, 3]),
        ] {
            let want = Json {
                members,
                elements,
                containers,
                exponents,
                documents,
                longest,
            };
            assert_eq!(Json::scan(text.as_bytes()), want, "{text}");
        }
        // Deeper than the bits that say which containers are arrays.
        let deep = "[1,".repeat(1000);
        assert_eq!(Json::scan(deep.as_bytes()).containers, 1000);
    }

    /// Each text with its elements, its quoted values, and the elements at each
    /// depth with their longest path and where the second starts.
    #[test]
    fn an_xml_scan_counts_elements_and_not_what_only_looks_like_them() {
        type Levels = &'static [(usize, usize, Option<usize>)];
        for (text, elements, attributes, levels) in [
            ("", 0, 0, &[] as Levels),
            ("<a/>", 1, 0, &[(1, 2, None)]),
            (
                "<a><b/><cc>x</cc></a>",
                3,
                0,
                &[(1, 2, None), (2, 5, Some(8))],
            ),
            (
                "<a><b><c/></b><d><c/><c/></d></a>",
                6,
                0,
                &[(1, 2, None), (2, 4, Some(15)), (3, 6, Some(18))],
            ),
            ("<a x='1' y=\"/>\"/><b>", 2, 2, &[(2, 2, Some(18))]),
            (
                "<?xml v='1'?><!-- <a> --><a><![CDATA[<b>]]></a>",
                1,
                0,
                &[(1, 2, None)],
            ),
            ("<a><b", 2, 0, &[(1, 2, None), (1, 4, None)]),
            ("<a x='", 1, 1, &[(1, 2, None)]),
            ("</a></a><b>", 1, 0, &[(1, 2, None)]),
        ] {
            let level = |&(count, path, second)| Level {
                count,
                path,
                second,
            };
            let want = Xml {
                elements,
                attributes,
                levels: levels.iter().map(level).collect(),
            };
            assert_eq!(Xml::scan(text.as_bytes()), want, "{text}");
        }
        let levels = Xml::scan("<a>".repeat(1000).as_bytes()).levels;
        let last = levels.last().map(|level| (level.count, level.path));
        assert_eq!((levels.len(), last), (LEVELS, Some((745, 2000))));
    }

    /// Each text with how its reader is set, and how many elements it has at
    /// each depth its records may be at.
    #[test]
    fn xml_records_are_looked_for_at_the_depths_the_reader_may_find_them() {
        let auto = XmlConfig::default;
        let read_ahead = |bytes| {
            let mut config = auto();
            config.limits.detect_bytes = bytes;
            config
        };
        let path = |steps: &[&str]| {
            let mut config = auto();
            config.record = RecordSpec::Path(steps.iter().map(ToString::to_string).collect());
            config
        };
        let mut plain = auto();
        plain.dialects = Envelopes::Off;
        let feed = "<r><e><d/><d/></e><e><d/></e></r>";
        let envelope = "<?xml v='1'?><s:Envelope><b/><b/></s:Envelope>";
        for (text, config, counts) in [
            (feed, auto(), &[2][..]),
            ("<r><p><e/><e/><e/></p></r>", auto(), &[3]),
            ("<r><e/></r>", auto(), &[1, 1]),
            ("", auto(), &[]),
            // A later part may still show the reader another element.
            (feed, read_ahead(1), &[2, 3]),
            (feed, path(&["r"]), &[1]),
            (feed, path(&["r", "e", "d"]), &[3]),
            (envelope, auto(), &[1, 2]),
            (envelope, plain, &[2]),
        ] {
            let xml = Xml::scan(text.as_bytes());
            let levels = record_levels(&xml, text.as_bytes(), &config).iter();
            let found: Vec<usize> = levels.map(|level| level.count).collect();
            assert_eq!(found, counts, "{text}");
        }
    }

    #[test]
    fn a_line_past_what_its_fields_may_take_is_not_parsed() {
        let fields = |count: usize| "a=1 ".repeat(count);
        let most = LINE / FIELD - 16;
        assert!(line_fields(fields(2).as_bytes()).is_some_and(|held| held < 16 * 1024));
        assert_eq!(line_fields(fields(most).as_bytes()), Some(LINE));
        assert_eq!(line_fields(fields(most + 1).as_bytes()), None);
    }

    #[test]
    fn an_estimate_past_the_cap_is_refused_for_good() {
        assert_eq!(admit(10, "batch", 10).ok(), Some(10));
        let refused = admit(11, "batch", 10).err().map(|e| e.to_string());
        assert!(refused.is_some_and(|text| text.contains(SETTING)));
    }

    /// A body that opens with `[` may be lines, so each line is a row too.
    #[test]
    fn a_body_of_lines_that_opens_with_a_bracket_is_priced_a_row_a_line() {
        let lines = format!("[\n{}", "{}\n".repeat(1000));
        assert!(json_rows(lines.as_bytes()) >= ROW * 1000);
    }
}
