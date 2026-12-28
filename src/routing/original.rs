// Project:   dfe-receiver
// File:      src/routing/original.rs
// Purpose:   Drop the copy of the raw line Logstash and Beats add beside `message`
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `event.original` and `log.original`.
//!
//! With ECS compatibility on, which is Logstash 8's default, a Beats input or
//! plain codec stores the raw line in `[event][original]` as well as in
//! `message`. Left in, every row carries the line twice. The copy goes when
//! `message` holds the same text and the sender did not ask to keep it with the
//! `preserve_original_event` tag. One that says anything else is kept, as the
//! only copy. Raw capture never reaches here: it writes `_raw` on the syslog,
//! HEC `/raw` and flow records the receiver builds, none of which carry these
//! keys.

use std::borrow::Cow;
use std::sync::LazyLock;

use bytes::Bytes;
use memchr::memmem::Finder;
use scalo::grippo::json::{Edit, KeyError, KeyIndex, Kind, Members, Park, Raw, Text};

use super::header::written;

/// The tag a sender sets to keep `event.original` and `log.original`.
pub const PRESERVE_TAG: &str = "preserve_original_event";

/// The objects that hold an `original` copy, and the key itself.
const PARENTS: [&str; 2] = ["event", "log"];
const KEY: &str = "original";

/// Whether `raw` spells a key `"original"` anywhere, from one pass with no parse.
/// A record that does not is returned without being parsed. An `original`
/// spelled with a JSON escape is not found, and its copy stays.
fn names_original(raw: &[u8]) -> bool {
    static QUOTED: LazyLock<Finder<'static>> = LazyLock::new(|| Finder::new(r#""original""#));
    QUOTED.find(raw).is_some()
}

/// Whether the record asks to keep the copy.
fn preserves(record: &Members<'_, '_>) -> bool {
    let Some(tags) = record.last("tags").and_then(|tags| tags.value()) else {
        return false;
    };
    if let Some(tag) = tags.to_str() {
        return tag == PRESERVE_TAG;
    }
    sonic_rs::from_str::<Vec<sonic_rs::Value>>(tags.text()).is_ok_and(|tags| {
        tags.iter()
            .any(|tag| sonic_rs::JsonValueTrait::as_str(tag) == Some(PRESERVE_TAG))
    })
}

/// The text the record keeps in `message`, `None` where that is empty.
fn message<'a>(record: &Members<'_, 'a>) -> Option<Cow<'a, str>> {
    let message = record.last("message")?.value()?.to_str()?;
    (!message.is_empty()).then_some(message)
}

/// Whether `value` says no more than `message`. Logstash sends the copy as a
/// string or, from some pipelines, an array of them.
fn is_copy(value: Raw<'_>, message: &str) -> bool {
    if let Some(copy) = value.to_str() {
        return copy == message;
    }
    value.kind() == Kind::List
        && sonic_rs::from_str::<Vec<Cow<'_, str>>>(value.text())
            .is_ok_and(|copies| copies.iter().all(|copy| copy == message))
}

/// The object `parent` without its `original`: `None` where it holds no copy
/// of `message` to drop, and an empty string where that leaves it empty.
fn without_original(parent: &str, message: &str) -> Result<Option<String>, KeyError> {
    let mut index = KeyIndex::new();
    let mut fields = index.read(parent.as_bytes())?;
    let original = fields.last(KEY).and_then(|copy| copy.value());
    if !original.is_some_and(|copy| is_copy(copy, message)) {
        return Ok(None);
    }
    if fields.count(KEY) == fields.len() {
        return Ok(Some(String::new()));
    }
    let left = written(&mut fields, &[Edit::strip(KEY)])?;
    Ok(left.and_then(|fields| String::from_utf8(fields).ok()))
}

/// The record without the copies under [`PARENTS`], `None` where it keeps them.
fn without_copies(payload: &[u8]) -> Result<Option<Vec<u8>>, KeyError> {
    let mut index = KeyIndex::new();
    let mut record = index.read(payload)?;
    let Some(message) = message(&record).filter(|_| !preserves(&record)) else {
        return Ok(None);
    };
    record.check()?;
    let mut parents = Vec::new();
    for parent in PARENTS {
        let Some(value) = record
            .last(parent)
            .and_then(|member| member.value())
            .filter(|value| value.kind() == Kind::Map)
        else {
            continue;
        };
        if let Some(fields) = without_original(value.text(), &message)? {
            parents.push((parent, fields));
        }
    }
    let mut edits = Vec::with_capacity(parents.len());
    for (parent, fields) in &parents {
        edits.push(if fields.is_empty() {
            Edit::strip(parent)
        } else {
            Edit::set(parent, Text::json(fields)?, Park::Never)
        });
    }
    written(&mut record, &edits)
}

/// Remove an `event.original` and `log.original` that repeat the record's
/// `message`, unless it has the `preserve_original_event` tag.
///
/// A parent object left empty goes too. A record that holds neither key, the
/// common case, is returned untouched after one pass over its bytes, and so is
/// one the rules above keep or that does not parse. Every member kept keeps its
/// bytes.
#[must_use]
pub fn strip_original(payload: Bytes) -> Bytes {
    if !names_original(&payload) {
        return payload;
    }
    match without_copies(&payload) {
        Ok(Some(rewritten)) => {
            metrics::counter!("receiver_original_stripped_total").increment(1);
            Bytes::from(rewritten)
        }
        Ok(None) | Err(_) => payload,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::Value;

    use super::*;
    use crate::metrics::testing::CounterTotals;

    fn stripped(record: &str) -> (Value, u64) {
        let totals = CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let out = strip_original(Bytes::from(record.to_owned()));
        (
            serde_json::from_slice(&out).unwrap(),
            totals.total("receiver_original_stripped_total"),
        )
    }

    /// Each row is a record, the record it becomes, and whether it counts.
    #[test]
    fn the_copy_goes_only_beside_a_message_with_no_preserve_tag() {
        let cases = [
            (
                "event.original only, so the event object goes with it",
                r#"{"message":"a","event":{"original":"a"}}"#,
                r#"{"message":"a"}"#,
                1,
            ),
            (
                "event keeps its other fields",
                r#"{"message":"a","event":{"original":"a","dataset":"x"}}"#,
                r#"{"message":"a","event":{"dataset":"x"}}"#,
                1,
            ),
            (
                "log.original goes too, one record counted once",
                r#"{"message":"a","event":{"original":"a"},"log":{"original":"a","offset":3}}"#,
                r#"{"message":"a","log":{"offset":3}}"#,
                1,
            ),
            (
                "tags without the preserve tag",
                r#"{"message":"a","tags":["beats_input_codec_plain_applied"],"event":{"original":"a"}}"#,
                r#"{"message":"a","tags":["beats_input_codec_plain_applied"]}"#,
                1,
            ),
            (
                "the preserve tag keeps it",
                r#"{"message":"a","tags":["x","preserve_original_event"],"event":{"original":"a"}}"#,
                r#"{"message":"a","tags":["x","preserve_original_event"],"event":{"original":"a"}}"#,
                0,
            ),
            (
                "a lone preserve tag string keeps it",
                r#"{"message":"a","tags":"preserve_original_event","log":{"original":"a"}}"#,
                r#"{"message":"a","tags":"preserve_original_event","log":{"original":"a"}}"#,
                0,
            ),
            (
                "no message, so it is the only copy",
                r#"{"event":{"original":"a"},"log":{"original":"a"}}"#,
                r#"{"event":{"original":"a"},"log":{"original":"a"}}"#,
                0,
            ),
            (
                "an empty message is no message",
                r#"{"message":"","event":{"original":"a"}}"#,
                r#"{"message":"","event":{"original":"a"}}"#,
                0,
            ),
            (
                "a message that is not text is no message",
                r#"{"message":{"a":1},"event":{"original":"a"}}"#,
                r#"{"message":{"a":1},"event":{"original":"a"}}"#,
                0,
            ),
            (
                "an array of copies goes, as Logstash sends it",
                r#"{"message":"a","event":{"original":["a","a"],"dataset":"x"}}"#,
                r#"{"message":"a","event":{"dataset":"x"}}"#,
                1,
            ),
            (
                "a copy with its escapes spelled another way goes",
                r#"{"message":"a\u0062","log":{"original":"ab"}}"#,
                r#"{"message":"ab"}"#,
                1,
            ),
            (
                "a number is no copy",
                r#"{"message":"7","log":{"original":7}}"#,
                r#"{"message":"7","log":{"original":7}}"#,
                0,
            ),
            (
                "an original that says something else is kept",
                r#"{"message":"a","event":{"original":"b"},"log":{"original":"a"}}"#,
                r#"{"message":"a","event":{"original":"b"}}"#,
                1,
            ),
            (
                "an array with another line in it is kept",
                r#"{"message":"a","event":{"original":["a","b"]}}"#,
                r#"{"message":"a","event":{"original":["a","b"]}}"#,
                0,
            ),
            (
                "an original that is an object belongs to the sender",
                r#"{"message":"a","event":{"original":{"x":1}}}"#,
                r#"{"message":"a","event":{"original":{"x":1}}}"#,
                0,
            ),
            (
                "an original under another parent is left",
                r#"{"message":"a","other":{"original":"a"},"original":"a"}"#,
                r#"{"message":"a","other":{"original":"a"},"original":"a"}"#,
                0,
            ),
        ];
        for (name, record, want, count) in cases {
            let (got, counted) = stripped(record);
            assert_eq!(got, serde_json::from_str::<Value>(want).unwrap(), "{name}");
            assert_eq!(counted, count, "{name}");
        }
    }

    #[test]
    fn a_record_with_nothing_to_strip_is_returned_as_it_came() {
        for record in [
            &br#"{"message":"a",  "event":{"dataset":"x"}}"#[..],
            b"not json at all original",
            br#"["original"]"#,
            br#"{"message":"original","event":{"original":"a"#,
        ] {
            let payload = Bytes::copy_from_slice(record);
            assert_eq!(strip_original(payload.clone()), payload);
        }
    }

    /// Dropping the copy leaves every other member's bytes, in a parent as at
    /// the top.
    #[test]
    fn dropping_the_copy_leaves_every_other_member_as_written() {
        for (record, want) in [
            (
                r#"{"message":"m","n":18446744073709551616123,"event":{"original":"m","k":1.50}}"#,
                r#"{"message":"m","n":18446744073709551616123,"event":{"k":1.50}}"#,
            ),
            (
                r#"{"mess\u0061ge":"m","log":{"original":"m"}}"#,
                r#"{"mess\u0061ge":"m"}"#,
            ),
            (
                r#"{"message":"m","event":{"original":"m"},"event":{"original":"m","k":1}}"#,
                r#"{"message":"m","event":{"k":1}}"#,
            ),
            (
                r#"{"message":"m","x":{"event":{"original":"m"}}}"#,
                r#"{"message":"m","x":{"event":{"original":"m"}}}"#,
            ),
        ] {
            let out = strip_original(Bytes::from(record));
            assert_eq!(std::str::from_utf8(&out).unwrap(), want, "{record}");
        }
    }
}
