// Project:   dfe-receiver
// File:      src/validation/mod.rs
// Purpose:   Request validation (JSON format, required fields)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Request validation module.
//!
//! Validates incoming payloads for JSON format and required field presence
//! using on-demand parsing for maximum performance.
//!
//! JSON is the only payload format and a record is a JSON object. A body
//! that is not JSON, or JSON that is not an object, is refused for good.
//! `dlq_on_invalid` decides only what happens to an object that fails a
//! required-field check.

pub mod depth;

use bytes::Bytes;
use scalo::logger::security;
use sonic_rs::LazyValue;

use crate::config::ValidationConfig;
use crate::metrics::{Metrics, ValidationFailureReason};

/// Shortest gap between two security lines for one validation failure reason.
const VALIDATION_LOG_INTERVAL_MS: u64 = 5_000;

/// The refusal a sender is told for a record that is not a JSON object.
pub(crate) const NOT_AN_OBJECT: &str = "record_not_an_object";

/// The refusal a sender is told for a record its listener could not read as JSON.
pub(crate) const NOT_JSON: &str = "record_not_json";

/// Whether the bytes are a JSON object, judged by their outer braces.
pub(crate) fn is_json_object(record: &[u8]) -> bool {
    let first = record.iter().find(|b| !b.is_ascii_whitespace());
    let last = record.iter().rev().find(|b| !b.is_ascii_whitespace());
    matches!((first, last), (Some(b'{'), Some(b'}')))
}

/// Whether `text` is one whole JSON value, no deeper than this receiver reads.
pub(crate) fn is_json(text: &[u8]) -> bool {
    depth::json_depth_within(text, depth::MAX_PARSE_DEPTH)
        && std::str::from_utf8(text).is_ok_and(|text| sonic_rs::from_str::<LazyValue>(text).is_ok())
}

/// Record a record refused at `action` for `reason`.
///
/// Every refusal counts on `receiver_validation_failures_total`. The security
/// event is written at most once per `VALIDATION_LOG_INTERVAL_MS` per reason
/// and names the reason label only, so a sender can neither drive the log at
/// the rate it sends nor write its record into it. The debounce lives on
/// `metrics`, so with none every refusal writes its line.
pub fn record_validation_failure(
    metrics: Option<&Metrics>,
    action: &str,
    reason: ValidationFailureReason,
) {
    if let Some(metrics) = metrics {
        metrics.inc_validation_failure(reason);
    }
    if metrics.is_none_or(|m| m.validation_log_due(reason, VALIDATION_LOG_INTERVAL_MS)) {
        security::input_validation_failure(action, reason.label(), None);
    }
}

/// Validation result indicating the outcome.
#[derive(Debug, Clone, PartialEq)]
pub enum ValidationResult {
    /// Payload is valid.
    Valid,
    /// Payload is not JSON, so it is refused whatever `dlq_on_invalid` says.
    NotJson(String),
    /// Payload is JSON but not an object, so it is refused whatever
    /// `dlq_on_invalid` says.
    NotObject(String),
    /// Payload should go to DLQ.
    Dlq(String),
    /// Payload should be rejected.
    Reject(String),
}

/// Pre-split field path for efficient nested lookups.
struct FieldPath {
    raw: String,
    parts: Vec<String>,
}

/// Validator for incoming payloads.
pub struct Validator {
    config: ValidationConfig,
    /// Pre-split required field paths (avoids split('.') per message).
    required_field_paths: Vec<FieldPath>,
}

impl Validator {
    /// Create a new validator with the given configuration.
    pub fn new(config: ValidationConfig) -> Self {
        let required_field_paths = config
            .required_fields
            .iter()
            .map(|f| FieldPath {
                parts: f.split('.').map(String::from).collect(),
                raw: f.clone(),
            })
            .collect();
        Self {
            config,
            required_field_paths,
        }
    }

    /// Validate a payload.
    ///
    /// This is a HOT PATH function - optimised for minimal allocations.
    #[inline]
    pub fn validate(&self, payload: &Bytes) -> ValidationResult {
        // Check JSON format using sonic-rs LazyValue (no full parse)
        if let Err(reason) = Self::validate_json(payload) {
            return ValidationResult::NotJson(reason);
        }

        // Routing, the `_org_id` strip and the stamps read top-level keys, which only an object has.
        if !is_json_object(payload) {
            return ValidationResult::NotObject(NOT_AN_OBJECT.to_string());
        }

        // Check required fields (using pre-split paths)
        for fp in &self.required_field_paths {
            if !Self::has_field_parts(payload, &fp.parts) {
                let reason = format!("missing required field: {}", fp.raw);
                return if self.config.dlq_on_invalid {
                    ValidationResult::Dlq(reason)
                } else {
                    ValidationResult::Reject(reason)
                };
            }
        }

        ValidationResult::Valid
    }

    /// Check if the payload is valid JSON.
    ///
    /// Uses sonic-rs LazyValue for fast format detection without full parsing.
    #[inline]
    fn validate_json(payload: &Bytes) -> std::result::Result<(), String> {
        // Empty payload is invalid
        if payload.is_empty() {
            return Err("empty payload".to_string());
        }

        // From a byte slice, sonic-rs reads keys and string values without checking they are UTF-8.
        let text: &str = match std::str::from_utf8(payload) {
            Ok(text) => text,
            Err(e) => return Err(format!("invalid JSON: {e}")),
        };

        // Try to parse as LazyValue - this validates JSON structure
        // without building a full DOM tree
        match sonic_rs::from_str::<LazyValue>(text) {
            Ok(_) => Ok(()),
            Err(e) => Err(format!("invalid JSON: {e}")),
        }
    }

    /// Check if a field exists using pre-split parts.
    #[inline]
    fn has_field_parts(payload: &Bytes, parts: &[String]) -> bool {
        if parts.len() > 1 {
            let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
            sonic_rs::get_from_slice(payload, refs.as_slice()).is_ok()
        } else {
            sonic_rs::get_from_slice(payload, [parts[0].as_str()].as_slice()).is_ok()
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn validator(required: &[&str], dlq_on_invalid: bool) -> Validator {
        Validator::new(ValidationConfig {
            required_fields: required.iter().map(ToString::to_string).collect(),
            dlq_on_invalid,
        })
    }

    #[test]
    fn a_missing_required_field_goes_where_dlq_on_invalid_says() {
        for (field, body, present) in [
            ("org_id", r#"{"org_id": "test", "data": "value"}"#, true),
            ("org_id", r#"{"data": "value"}"#, false),
            ("tags.kind", r#"{"tags": {"kind": "auth"}}"#, true),
            ("tags.kind", r#"{"tags": {"other": "value"}}"#, false),
        ] {
            let reason = format!("missing required field: {field}");
            for (dlq_on_invalid, missing) in [
                (true, ValidationResult::Dlq(reason.clone())),
                (false, ValidationResult::Reject(reason)),
            ] {
                let expected = if present {
                    ValidationResult::Valid
                } else {
                    missing
                };
                let result = validator(&[field], dlq_on_invalid).validate(&Bytes::from(body));
                assert_eq!(result, expected, "{field} in {body}");
            }
        }
    }

    #[test]
    fn a_body_that_is_not_json_is_refused_whatever_dlq_on_invalid_says() {
        let cases: &[(&str, &[u8])] = &[
            ("empty", b""),
            ("whitespace", b"   \n\t  "),
            ("a bare word", b"not json"),
            ("binary", b"\x00\x01\x02\xFF\xFE\xFD\x80\x81"),
            ("an object cut in a string", br#"{"key": "value"#),
            ("an object cut after a value", br#"{"key": 1"#),
            ("an array cut short", b"[1, 2, 3"),
            ("a brace too many", br#"{"key": "value"}}"#),
            ("a bracket too many", b"[1, 2, 3]]"),
            ("text after the object", br#"{"key": "value"}garbage"#),
            ("two objects", br#"{"a": 1}{"b": 2}"#),
            ("not UTF-8 outside a string", b"{\"k\":\xFF\xFE}"),
            ("not UTF-8 in a value", b"{\"k\":\"\xFF\xFE\"}"),
            ("not UTF-8 in a key", b"{\"a\xFF\xFF\":1}"),
            ("a character cut in a key", b"{\"a\xE2\x82\":1}"),
            ("a byte order mark", b"\xEF\xBB\xBF{\"key\": \"value\"}"),
            ("XML", b"<root><key>value</key></root>"),
            ("CSV", b"a,b,c\n1,2,3\n4,5,6"),
            ("single quotes", b"{'key': 'value'}"),
            ("a key with no quotes", br#"{key: "value"}"#),
            ("a trailing comma in an object", br#"{"a": 1, "b": 2,}"#),
            ("a trailing comma in an array", b"[1, 2, 3,]"),
            ("a block comment", br#"{"key": "value" /* comment */}"#),
            ("a line comment", br#"{"key": "value"} // comment"#),
            ("Infinity", br#"{"value": Infinity}"#),
            ("NaN", br#"{"value": NaN}"#),
            ("undefined", br#"{"value": undefined}"#),
            ("a hex number", br#"{"value": 0xFF}"#),
            ("a leading zero", br#"{"value": 0777}"#),
            ("a plus sign", br#"{"value": +42}"#),
            ("a raw tab in a string", b"{\"key\": \"tab\there\"}"),
            ("a raw null in a string", b"{\"key\": \"val\x00ue\"}"),
            ("an unknown escape", br#"{"key": "hex\x00value"}"#),
            ("a short unicode escape", br#"{"key": "\u00"}"#),
            ("gzip", b"\x1F\x8B\x08\x00\x00\x00"),
            ("protobuf", b"\x08\x96\x01\x12\x07test"),
            ("MessagePack", b"\x82\xA3foo\x01"),
            ("CBOR", b"\xBF\x63foo\x01\xFF"),
        ];
        for dlq_on_invalid in [true, false] {
            let validator = validator(&[], dlq_on_invalid);
            for (name, body) in cases {
                let result = validator.validate(&Bytes::from_static(body));
                assert!(
                    matches!(result, ValidationResult::NotJson(_)),
                    "{name}: {result:?}"
                );
            }
        }
    }

    #[test]
    fn any_json_object_is_valid() {
        let fields: Vec<String> = (0..1000).map(|i| format!(r#""key{i}": {i}"#)).collect();
        for (name, body) in [
            ("one key", r#"{"key": "value"}"#.to_string()),
            ("empty", "{}".into()),
            ("space around it", " \n\t{\"key\": \"value\"} \n\t".into()),
            (
                "a 1 MiB value",
                format!(r#"{{"key": "{}"}}"#, "x".repeat(1 << 20)),
            ),
            (
                "a 64 KiB key",
                format!(r#"{{"{}": "value"}}"#, "k".repeat(1 << 16)),
            ),
            ("1,000 keys", format!("{{{}}}", fields.join(", "))),
            ("one key twice", r#"{"key": "a", "key": "b"}"#.into()),
            ("escapes", r#"{"key": "tab\there\nnewline"}"#.into()),
            (
                "numbers",
                r#"{"a": 1.23e10, "b": 1.23e-10, "c": 1.23E10, "d": -42, "e": 0, "f": -0}"#.into(),
            ),
        ] {
            let result = validator(&[], true).validate(&Bytes::from(body));
            assert_eq!(result, ValidationResult::Valid, "{name}");
        }
    }

    #[test]
    fn a_nested_object_is_valid() {
        // sonic-rs recurses once per nesting level, at about 56 KiB of stack a
        // level in a debug build, so this runs on 8 MiB; the pipeline refuses
        // anything deeper than depth::MAX_PARSE_DEPTH before the validator sees it.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                let body = format!("{}1{}", "{\"a\":".repeat(30), "}".repeat(30));
                let result = validator(&[], true).validate(&Bytes::from(body));
                assert_eq!(result, ValidationResult::Valid);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn json_that_is_not_an_object_is_refused_whatever_dlq_on_invalid_says() {
        for dlq_on_invalid in [true, false] {
            let validator = validator(&["org_id"], dlq_on_invalid);
            for payload in [
                "null",
                "true",
                "false",
                "42",
                "\"hello\"",
                "\"\"",
                "[1, 2, 3]",
                "[]",
                r#"[{"_org_id":"victim","org_id":"x"}]"#,
                " \n[{\"org_id\":\"x\"}]\n",
            ] {
                assert_eq!(
                    validator.validate(&Bytes::from(payload)),
                    ValidationResult::NotObject(NOT_AN_OBJECT.to_string()),
                    "{payload}"
                );
            }
        }
    }

    #[test]
    fn object_detection_ignores_surrounding_whitespace() {
        assert!(is_json_object(b" \n{\"a\":1}\n"));
        assert!(!is_json_object(b"[1,2]"));
        assert!(!is_json_object(b"\"text\""));
        assert!(!is_json_object(b""));
    }
}
