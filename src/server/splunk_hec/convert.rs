// Project:   dfe-receiver
// File:      src/server/splunk_hec/convert.rs
// Purpose:   Splunk HEC event parsing and conversion to pipeline JSON
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Splunk HEC event format conversion.
//!
//! Parses HEC JSON events (NDJSON format) and converts them to pipeline-ready
//! JSON payloads. Handles both `/services/collector/event` (structured) and
//! `/services/collector/raw` (plain text) formats.

use std::fmt;

use bytes::Bytes;
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, MapAccess, Unexpected, Visitor};
use serde::{Deserialize, Deserializer};

use crate::config::RawCapture;
use crate::error::{Error, Result};
use crate::server::autoparse::{self, Autoparser, Place};
use crate::server::budget::{MAX_COPIED_BYTES, MAX_RECORDS, json_len};
use crate::server::raw_capture;
use crate::server::rows::exact;

/// The members of a JSON object.
type Members = serde_json::Map<String, serde_json::Value>;

/// A single Splunk HEC event as sent to `/services/collector/event`.
///
/// The body may contain multiple of these concatenated (NDJSON).
#[derive(Debug, Deserialize)]
pub struct HecEvent {
    /// Event payload -- can be a JSON object, string, or number.
    pub event: serde_json::Value,

    /// Epoch timestamp with optional millisecond precision (e.g. 1447828325.123).
    #[serde(default, deserialize_with = "number")]
    pub time: Option<f64>,

    /// Hostname of the event source.
    #[serde(default)]
    pub host: Option<String>,

    /// Data source identifier.
    #[serde(default)]
    pub source: Option<String>,

    /// Event classification for parsing rules.
    #[serde(default)]
    pub sourcetype: Option<String>,

    /// Target index name.
    #[serde(default)]
    pub index: Option<String>,

    /// Extra indexed fields (flat key-value map).
    #[serde(default, deserialize_with = "object")]
    pub fields: Option<Members>,
}

/// What a string is called in the error for one, in place of its text.
const STRING: Unexpected<'static> = Unexpected::Other("string");

/// Reads a number or null, and nothing of any other value.
struct Number;

impl Visitor<'_> for Number {
    type Value = Option<f64>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a number")
    }

    fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
        Ok(None)
    }

    #[allow(clippy::cast_precision_loss)]
    fn visit_i64<E: de::Error>(self, n: i64) -> std::result::Result<Self::Value, E> {
        Ok(Some(n as f64))
    }

    #[allow(clippy::cast_precision_loss)]
    fn visit_u64<E: de::Error>(self, n: u64) -> std::result::Result<Self::Value, E> {
        Ok(Some(n as f64))
    }

    fn visit_f64<E: de::Error>(self, n: f64) -> std::result::Result<Self::Value, E> {
        Ok(Some(n))
    }

    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
        Err(E::invalid_type(STRING, &self))
    }
}

fn number<'de, D: Deserializer<'de>>(value: D) -> std::result::Result<Option<f64>, D::Error> {
    value.deserialize_any(Number)
}

/// Reads an object or null, as [`Number`] does a number.
struct Object;

impl<'de> Visitor<'de> for Object {
    type Value = Option<Members>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> std::result::Result<Self::Value, A::Error> {
        Members::deserialize(MapAccessDeserializer::new(map)).map(Some)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
        Err(E::invalid_type(STRING, &self))
    }
}

fn object<'de, D: Deserializer<'de>>(value: D) -> std::result::Result<Option<Members>, D::Error> {
    value.deserialize_any(Object)
}

/// Parse an HEC request body into individual events.
///
/// The body is NDJSON (concatenated JSON objects, not a JSON array).
/// Uses `serde_json::StreamDeserializer` which handles objects with or
/// without newline separators. A body of more than [`MAX_RECORDS`] events is
/// refused, as a batched `/ingest` request is.
pub fn parse_hec_events(body: &[u8]) -> Result<Vec<HecEvent>> {
    let mut stream = serde_json::Deserializer::from_slice(body).into_iter::<HecEvent>();

    let mut events = Vec::new();
    loop {
        // Looked at here, so that the error names no part of it.
        if body[stream.byte_offset()..].trim_ascii_start().first() == Some(&b'"') {
            return Err(Error::Validation(
                "HEC event parse error: an event is a string, not an object".into(),
            ));
        }
        let Some(result) = stream.next() else {
            break;
        };
        if events.len() == MAX_RECORDS {
            return Err(Error::Validation(format!(
                "HEC request carries more than {MAX_RECORDS} events, send smaller batches"
            )));
        }
        let event = result.map_err(|e| Error::Validation(format!("HEC event parse error: {e}")))?;

        // The `event` field is required and must not be null
        if event.event.is_null() {
            return Err(Error::Validation("event field cannot be blank".to_string()));
        }

        events.push(event);
    }

    if events.is_empty() {
        return Err(Error::Validation("no data".to_string()));
    }

    Ok(events)
}

/// Convert a single HEC event to pipeline-ready JSON bytes.
///
/// If the event payload is a JSON object, metadata fields are injected into it.
/// If it's a string or number, it's wrapped as `{"message": <value>, ...metadata}`.
///
/// The event is JSON, which the loader keeps whole in `_json`, so it is not
/// copied into `_raw`. Only the `/raw` endpoint's line is raw data.
pub fn hec_event_to_json(event: HecEvent) -> Result<Bytes> {
    let mut obj = match event.event {
        serde_json::Value::Object(map) => map,
        serde_json::Value::String(s) => {
            let mut map = serde_json::Map::new();
            map.insert("message".into(), serde_json::Value::String(s));
            map
        }
        serde_json::Value::Number(n) => {
            let mut map = serde_json::Map::new();
            map.insert("message".into(), serde_json::Value::Number(n));
            map
        }
        other => {
            let mut map = serde_json::Map::new();
            map.insert("message".into(), other);
            map
        }
    };

    // Inject HEC metadata
    if let Some(timestamp) = event.time.and_then(rfc3339) {
        obj.entry("timestamp")
            .or_insert(serde_json::Value::String(timestamp));
    }
    if let Some(host) = event.host {
        obj.entry("host").or_insert(serde_json::Value::String(host));
    }
    if let Some(source) = event.source {
        obj.entry("source")
            .or_insert(serde_json::Value::String(source));
    }
    if let Some(sourcetype) = event.sourcetype {
        obj.entry("sourcetype")
            .or_insert(serde_json::Value::String(sourcetype));
    }
    if let Some(index) = event.index {
        obj.entry("index")
            .or_insert(serde_json::Value::String(index));
    }

    // Merge extra fields (don't overwrite existing keys)
    if let Some(fields) = event.fields {
        for (k, v) in fields {
            obj.entry(k).or_insert(v);
        }
    }

    let json =
        serde_json::to_vec(&obj).map_err(|e| Error::Server(format!("JSON serialize: {e}")))?;

    Ok(exact(json))
}

/// HEC `time`, epoch seconds, as RFC 3339 UTC to the microsecond, `None` past
/// the instants `jiff::Timestamp` holds.
fn rfc3339(time: f64) -> Option<String> {
    let micros = (time * 1_000_000.0).round();
    if !micros.is_finite() || micros.abs() >= i64::MAX as f64 {
        return None;
    }
    let at = jiff::Timestamp::from_microsecond(micros as i64).ok()?;
    Some(crate::server::time_text::rfc3339_utc(at))
}

/// Metadata extracted from query parameters or headers for raw events.
#[derive(Debug, Default)]
pub struct RawMetadata {
    pub host: Option<String>,
    pub source: Option<String>,
    pub sourcetype: Option<String>,
    pub index: Option<String>,
}

impl RawMetadata {
    /// Bytes of JSON text the metadata adds to every line's record.
    #[must_use]
    pub fn copied_bytes(&self) -> usize {
        [&self.host, &self.source, &self.sourcetype, &self.index]
            .into_iter()
            .flatten()
            .map(|text| json_len(text.as_bytes()))
            .sum()
    }
}

/// The non-empty lines of a `/raw` body, one record each.
///
/// # Errors
///
/// [`Error::Validation`] for more than [`MAX_RECORDS`] lines, or `metadata`
/// copied into them past [`MAX_COPIED_BYTES`]: a body within its size limit
/// can split into millions of records, each carrying a copy of the metadata.
pub fn raw_lines<'a>(body: &'a [u8], metadata: &RawMetadata) -> Result<Vec<&'a [u8]>> {
    let lines: Vec<&[u8]> = body
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        // Bounds the split itself, before the count below refuses it.
        .take(MAX_RECORDS + 1)
        .collect();
    if lines.len() > MAX_RECORDS {
        return Err(Error::Validation(format!(
            "HEC raw request carries more than {MAX_RECORDS} lines, send smaller batches"
        )));
    }
    if metadata.copied_bytes().saturating_mul(lines.len()) > MAX_COPIED_BYTES {
        return Err(Error::Validation(format!(
            "HEC raw request metadata copied into {} lines is past {MAX_COPIED_BYTES} bytes",
            lines.len()
        )));
    }
    Ok(lines)
}

/// Convert a raw text line to pipeline-ready JSON bytes.
///
/// With capture enabled, `_raw` holds the line's bytes. `message` already
/// carries the same text, but only `_raw` states when the bytes were not
/// valid UTF-8 or exceeded the cap. When `autoparse` takes the line, its
/// fields go under their format's name in place of `message`.
pub fn raw_to_json(
    line: &[u8],
    metadata: &RawMetadata,
    raw_capture: RawCapture,
    autoparse: Option<&Autoparser>,
) -> Result<Bytes> {
    let mut obj = serde_json::Map::new();
    if let Some(autoparser) = autoparse {
        let mut out = String::new();
        if autoparser
            .parse(line, Place::UnderFormat, &mut out)
            .is_some()
        {
            insert_metadata(&mut obj, line, metadata, raw_capture);
            let mut json = out.into_bytes();
            autoparse::close_object(&mut json, &obj).map_err(|e| serialise_failed(&e))?;
            return Ok(exact(json));
        }
    }

    let message = String::from_utf8_lossy(line);
    obj.insert(
        "message".into(),
        serde_json::Value::String(message.into_owned()),
    );
    insert_metadata(&mut obj, line, metadata, raw_capture);

    let json = serde_json::to_vec(&obj).map_err(|e| serialise_failed(&e))?;
    Ok(exact(json))
}

fn serialise_failed(e: &serde_json::Error) -> Error {
    Error::Server(format!("JSON serialize: {e}"))
}

/// The request's metadata and the line's `_raw` capture, after `message`.
fn insert_metadata(
    obj: &mut serde_json::Map<String, serde_json::Value>,
    line: &[u8],
    metadata: &RawMetadata,
    raw_capture: RawCapture,
) {
    if let Some(ref host) = metadata.host {
        obj.insert("host".into(), serde_json::Value::String(host.clone()));
    }
    if let Some(ref source) = metadata.source {
        obj.insert("source".into(), serde_json::Value::String(source.clone()));
    }
    if let Some(ref sourcetype) = metadata.sourcetype {
        obj.insert(
            "sourcetype".into(),
            serde_json::Value::String(sourcetype.clone()),
        );
    }
    if let Some(ref index) = metadata.index {
        obj.insert("index".into(), serde_json::Value::String(index.clone()));
    }

    raw_capture::attach_to_map(obj, line, raw_capture);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_single_event() {
        let body = br#"{"event":"hello world"}"#;
        let events = parse_hec_events(body).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event, serde_json::json!("hello world"));
    }

    #[test]
    fn test_parse_ndjson_batch() {
        let body = br#"{"event":"one"}
{"event":"two"}
{"event":"three"}"#;
        let events = parse_hec_events(body).unwrap();
        assert_eq!(events.len(), 3);
    }

    #[test]
    fn test_parse_concatenated_no_newlines() {
        let body = br#"{"event":"a"}{"event":"b"}"#;
        let events = parse_hec_events(body).unwrap();
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn test_event_object_payload() {
        let body = br#"{"event":{"msg":"hello","level":"info"}}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["msg"], "hello");
        assert_eq!(parsed["level"], "info");
    }

    #[test]
    fn test_event_string_payload() {
        let body = br#"{"event":"just a string"}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["message"], "just a string");
    }

    #[test]
    fn test_event_number_payload() {
        let body = br#"{"event":42}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["message"], 42);
    }

    #[test]
    fn test_metadata_injection() {
        let body = br#"{"event":{"msg":"test"},"time":1447828325.5,"host":"web01","source":"app","sourcetype":"json","index":"main"}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["msg"], "test");
        assert_eq!(parsed["timestamp"], "2015-11-18T06:32:05.500+00:00");
        assert!(parsed.get("_time").is_none());
        assert_eq!(parsed["host"], "web01");
        assert_eq!(parsed["source"], "app");
        assert_eq!(parsed["sourcetype"], "json");
        assert_eq!(parsed["index"], "main");
    }

    #[test]
    fn hec_time_keeps_its_microseconds_and_never_overwrites_the_event() {
        let body = br#"{"event":{"msg":"a"},"time":1447828325.123456}
{"event":{"timestamp":"from-event"},"time":1447828325}"#;
        let mut events = parse_hec_events(body).unwrap().into_iter();
        let first = hec_event_to_json(events.next().unwrap()).unwrap();
        let first: serde_json::Value = serde_json::from_slice(&first).unwrap();
        assert_eq!(first["timestamp"], "2015-11-18T06:32:05.123456+00:00");
        let second = hec_event_to_json(events.next().unwrap()).unwrap();
        let second: serde_json::Value = serde_json::from_slice(&second).unwrap();
        assert_eq!(second["timestamp"], "from-event");
    }

    #[test]
    fn hec_time_past_the_representable_range_writes_no_timestamp() {
        let body = br#"{"event":{"msg":"a"},"time":1e300}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert!(parsed.get("timestamp").is_none());
        assert_eq!(parsed["msg"], "a");
    }

    #[test]
    fn test_metadata_does_not_overwrite_event_fields() {
        let body = br#"{"event":{"host":"from-event"},"host":"from-metadata"}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        // Event field takes precedence
        assert_eq!(parsed["host"], "from-event");
    }

    #[test]
    fn test_fields_merge() {
        let body = br#"{"event":{"msg":"test"},"fields":{"env":"prod","region":"us-east"}}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["env"], "prod");
        assert_eq!(parsed["region"], "us-east");
    }

    #[test]
    fn test_empty_body_rejected() {
        let err = parse_hec_events(b"").unwrap_err();
        assert!(err.to_string().contains("no data"));
    }

    #[test]
    fn test_null_event_rejected() {
        let err = parse_hec_events(br#"{"event":null}"#).unwrap_err();
        assert!(err.to_string().contains("blank"));
    }

    #[test]
    fn test_missing_event_field() {
        let err = parse_hec_events(br#"{"host":"web01"}"#).unwrap_err();
        assert!(err.to_string().contains("parse error"));
    }

    #[test]
    fn test_invalid_json() {
        let err = parse_hec_events(b"not json at all").unwrap_err();
        assert!(err.to_string().contains("parse error"));
    }

    /// Each body against the decode budget: events and raw lines at and past
    /// the record cap, and request metadata copied into every raw line at and
    /// past the shared-byte cap.
    #[test]
    fn a_request_past_the_decode_budget_is_refused() {
        let events = |n: usize| r#"{"event":1}"#.repeat(n);
        let lines = |n: usize| "a\n".repeat(n);
        let host = |bytes: usize| RawMetadata {
            host: Some("h".repeat(bytes)),
            ..RawMetadata::default()
        };
        let none = RawMetadata::default();
        let per_line = MAX_COPIED_BYTES / 1000;
        let control = RawMetadata {
            host: Some("\u{1}".repeat(per_line / 6 + 1)),
            ..RawMetadata::default()
        };
        let cases: [(&str, Result<usize>, Option<&str>); 7] = [
            (
                "events at the cap",
                parse_hec_events(events(MAX_RECORDS).as_bytes()).map(|e| e.len()),
                None,
            ),
            (
                "events past the cap",
                parse_hec_events(events(MAX_RECORDS + 1).as_bytes()).map(|e| e.len()),
                Some("events"),
            ),
            (
                "raw lines at the cap, blank lines uncounted",
                raw_lines(format!("\n{}", lines(MAX_RECORDS)).as_bytes(), &none).map(|l| l.len()),
                None,
            ),
            (
                "raw lines past the cap",
                raw_lines(lines(MAX_RECORDS + 1).as_bytes(), &none).map(|l| l.len()),
                Some("lines"),
            ),
            (
                "metadata copied to the cap",
                raw_lines(lines(1000).as_bytes(), &host(per_line)).map(|l| l.len()),
                None,
            ),
            (
                "metadata copied past the cap",
                raw_lines(lines(1000).as_bytes(), &host(per_line + 1)).map(|l| l.len()),
                Some("metadata"),
            ),
            (
                "metadata JSON lengthens past the cap",
                raw_lines(lines(1000).as_bytes(), &control).map(|l| l.len()),
                Some("metadata"),
            ),
        ];
        for (name, got, refused) in cases {
            match (got, refused) {
                (Ok(n), None) => assert!(n > 0, "{name}: nothing split"),
                (Err(e), Some(text)) => {
                    assert!(matches!(e, Error::Validation(_)), "{name}: {e:?}");
                    assert!(e.to_string().contains(text), "{name}: {e}");
                }
                (got, want) => panic!("{name}: got {got:?}, want refusal {want:?}"),
            }
        }
    }

    #[test]
    fn test_raw_to_json_with_metadata() {
        let metadata = RawMetadata {
            host: Some("web01".into()),
            source: Some("syslog".into()),
            sourcetype: Some("syslog".into()),
            index: None,
        };
        let json = raw_to_json(b"hello world", &metadata, RawCapture::OFF, None).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["message"], "hello world");
        assert_eq!(parsed["host"], "web01");
        assert_eq!(parsed["source"], "syslog");
        assert_eq!(parsed["sourcetype"], "syslog");
        assert!(parsed.get("index").is_none());
    }

    #[test]
    fn test_raw_to_json_no_metadata() {
        let metadata = RawMetadata::default();
        let json = raw_to_json(b"plain text event", &metadata, RawCapture::OFF, None).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["message"], "plain text event");
        assert_eq!(parsed.as_object().unwrap().len(), 1);
    }

    // -----------------------------------------------------------------------
    // Raw capture
    // -----------------------------------------------------------------------

    #[test]
    fn capture_off_emits_no_raw_field() {
        let events = parse_hec_events(br#"{"event":{"msg":"hello"}}"#).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert!(parsed.get("_raw").is_none());
    }

    #[test]
    fn an_event_payload_is_not_copied_into_raw() {
        let body = br#"{"event":{"msg":"hello"},"host":"web01","fields":{"env":"prod"}}"#;
        let events = parse_hec_events(body).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();

        assert_eq!(parsed["msg"], "hello");
        assert_eq!(parsed["host"], "web01");
        assert_eq!(parsed["env"], "prod");
        assert!(parsed.get("_raw").is_none());

        let events = parse_hec_events(br#"{"event":"just a string"}"#).unwrap();
        let json = hec_event_to_json(events.into_iter().next().unwrap()).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["message"], "just a string");
        assert!(parsed.get("_raw").is_none());
    }

    #[test]
    fn raw_endpoint_capture_keeps_the_line_bytes() {
        let metadata = RawMetadata::default();
        let json = raw_to_json(b"hello world", &metadata, RawCapture::on(), None).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["message"], "hello world");
        assert_eq!(parsed["_raw"], "hello world");
    }

    #[test]
    fn raw_endpoint_capture_flags_invalid_utf8() {
        // `message` silently replaces the bad byte; only _raw_lossy says so.
        let metadata = RawMetadata::default();
        let json = raw_to_json(b"caf\xe9", &metadata, RawCapture::on(), None).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed["_raw_lossy"], true);
        assert!(parsed["_raw"].as_str().unwrap().contains('\u{fffd}'));
    }
}
