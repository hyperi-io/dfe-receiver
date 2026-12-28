// Project:   dfe-receiver
// File:      src/server/gelf/convert.rs
// Purpose:   GELF message validation and conversion to pipeline JSON
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! GELF message conversion.
//!
//! Validates GELF 1.1 messages and converts them to pipeline-ready JSON.
//! Required fields: `version`, `host`, `short_message`.
//! Custom fields (prefixed with `_`) are preserved as-is.

use bytes::Bytes;
use scalo::grippo::format::syslog::severity_name;

use crate::error::{Error, Result};
use crate::server::json::Members;

/// The `_source` this listener stamps on every record it builds.
pub const SOURCE: &str = "gelf";

/// Convert a raw GELF JSON message to pipeline-ready JSON bytes.
///
/// Validates required fields and injects `_source: "gelf"` for routing.
/// The original GELF fields are preserved; `short_message` is also
/// copied to `message` for consistency with other handlers.
pub fn gelf_to_json(raw: &[u8]) -> Result<Bytes> {
    // Looked at here, so that the error names no part of it.
    if raw.trim_ascii_start().first() != Some(&b'{') {
        return Err(Error::Validation("GELF message is not an object".into()));
    }
    let Members(mut obj) = serde_json::from_slice(raw)
        .map_err(|e| Error::Validation(format!("GELF JSON parse failed: {e}")))?;

    // Validate required fields
    if !obj.contains_key("version") {
        return Err(Error::Validation(
            "GELF message missing required field: version".into(),
        ));
    }
    if !obj.contains_key("host") {
        return Err(Error::Validation(
            "GELF message missing required field: host".into(),
        ));
    }
    if !obj.contains_key("short_message") {
        return Err(Error::Validation(
            "GELF message missing required field: short_message".into(),
        ));
    }

    // Copy short_message to message for consistent downstream processing
    if let Some(short_msg) = obj.get("short_message").cloned() {
        obj.entry("message".to_string()).or_insert(short_msg);
    }

    // The syslog listener's names, so one filter matches both.
    if let Some(name) = obj
        .get("level")
        .and_then(serde_json::Value::as_u64)
        .and_then(|level| u8::try_from(level).ok())
        .and_then(severity_name)
    {
        obj.insert(
            "severity".to_string(),
            serde_json::Value::String(name.to_string()),
        );
    }

    // Source tag for routing
    obj.insert(
        "_source".to_string(),
        serde_json::Value::String(SOURCE.to_string()),
    );

    let mut json = Vec::with_capacity(raw.len() + raw.len() / 2);
    serde_json::to_writer(&mut json, &obj)
        .map_err(|e| Error::Validation(format!("GELF JSON serialisation failed: {e}")))?;
    Ok(json.into())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_gelf_message() {
        let raw = br#"{"version":"1.1","host":"web01","short_message":"Test message","level":6,"_user_id":"123"}"#;
        let result = gelf_to_json(raw).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&result).unwrap();

        assert_eq!(json["version"], "1.1");
        assert_eq!(json["host"], "web01");
        assert_eq!(json["short_message"], "Test message");
        assert_eq!(json["message"], "Test message");
        assert_eq!(json["level"], 6);
        assert_eq!(json["severity"], "info");
        assert_eq!(json["_source"], "gelf");
        assert_eq!(json["_user_id"], "123");
    }

    /// A field is forwarded as it came, whatever its keys are called.
    #[test]
    fn a_nested_field_is_forwarded_as_it_came() {
        let more = serde_json::json!({ "a.b": "[1]" });
        let raw = serde_json::json!({
            "version": "1.1", "host": "h", "short_message": "m", "_more": more,
        });
        let result = gelf_to_json(raw.to_string().as_bytes()).unwrap();
        let wanted = more.to_string();
        assert!(String::from_utf8_lossy(&result).contains(&wanted));
    }

    #[test]
    fn test_missing_version() {
        let raw = br#"{"host":"web01","short_message":"Test"}"#;
        assert!(gelf_to_json(raw).is_err());
    }

    #[test]
    fn test_missing_host() {
        let raw = br#"{"version":"1.1","short_message":"Test"}"#;
        assert!(gelf_to_json(raw).is_err());
    }

    #[test]
    fn test_missing_short_message() {
        let raw = br#"{"version":"1.1","host":"web01"}"#;
        assert!(gelf_to_json(raw).is_err());
    }

    #[test]
    fn test_invalid_json() {
        let raw = b"not json";
        assert!(gelf_to_json(raw).is_err());
    }

    #[test]
    fn test_source_always_set() {
        let raw = br#"{"version":"1.1","host":"h","short_message":"m"}"#;
        let result = gelf_to_json(raw).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&result).unwrap();
        assert_eq!(json["_source"], "gelf");
    }

    /// Every `level` names its RFC 5424 severity keyword, and one past 7,
    /// negative, fractional or not a number names none.
    #[test]
    fn test_severity_mapping() {
        const SEVERITY_NAMES: [&str; 8] = [
            "emerg", "alert", "crit", "err", "warning", "notice", "info", "debug",
        ];
        let levels = (0u64..=300)
            .map(|n| n.to_string())
            .chain(["18446744073709551615", "-1", "6.0", "\"6\"", "null"].map(String::from));
        for level in levels {
            let raw =
                format!(r#"{{"version":"1.1","host":"h","short_message":"m","level":{level}}}"#);
            let result = gelf_to_json(raw.as_bytes()).unwrap();
            let json: serde_json::Value = serde_json::from_slice(&result).unwrap();
            let want = level
                .parse::<u64>()
                .ok()
                .and_then(|n| SEVERITY_NAMES.get(n as usize));
            assert_eq!(
                json.get("severity").and_then(|s| s.as_str()),
                want.copied(),
                "{level}"
            );
        }
    }

    /// A GELF `level` and a syslog PRI severity at the same code write the same
    /// `severity`, so one filter matches both listeners.
    #[test]
    fn gelf_and_syslog_name_a_severity_alike() {
        use crate::config::RawCapture;
        use crate::server::syslog::convert::syslog_to_json;

        for code in 0u8..8 {
            let gelf =
                format!(r#"{{"version":"1.1","host":"h","short_message":"m","level":{code}}}"#);
            let gelf: serde_json::Value =
                serde_json::from_slice(&gelf_to_json(gelf.as_bytes()).unwrap()).unwrap();
            let syslog = format!("<{}>Jan  1 00:00:00 host app: m", 8 + code);
            let syslog: serde_json::Value =
                serde_json::from_slice(&syslog_to_json(&syslog, RawCapture::OFF).unwrap()).unwrap();
            assert_eq!(gelf["severity"], syslog["severity"], "code {code}");
        }
    }

    #[test]
    fn test_custom_fields_preserved() {
        let raw = br#"{"version":"1.1","host":"h","short_message":"m","_env":"prod","_request_id":"abc"}"#;
        let result = gelf_to_json(raw).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&result).unwrap();
        assert_eq!(json["_env"], "prod");
        assert_eq!(json["_request_id"], "abc");
    }

    #[test]
    fn test_full_message_preserved() {
        let raw = br#"{"version":"1.1","host":"h","short_message":"brief","full_message":"detailed error\nwith stacktrace"}"#;
        let result = gelf_to_json(raw).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&result).unwrap();
        assert_eq!(json["full_message"], "detailed error\nwith stacktrace");
    }

    #[test]
    fn test_timestamp_preserved() {
        let raw = br#"{"version":"1.1","host":"h","short_message":"m","timestamp":1678876543.123}"#;
        let result = gelf_to_json(raw).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&result).unwrap();
        assert!((json["timestamp"].as_f64().unwrap() - 1_678_876_543.123).abs() < 0.001);
    }

    // -----------------------------------------------------------------------
    // No `_raw`
    // -----------------------------------------------------------------------

    /// The message is JSON on the wire and in the event. The loader keeps the
    /// whole JSON record in `_json`, so a copy in `_raw` would be stored and
    /// text-indexed twice. A `_raw` the sender supplies is its own field and
    /// stays.
    #[test]
    fn the_event_carries_no_raw_field_unless_the_sender_sent_one() {
        let raw = br#"{"version":"1.1","host":"web01","short_message":"boom","level":3}"#;
        let json: serde_json::Value = serde_json::from_slice(&gelf_to_json(raw).unwrap()).unwrap();
        assert!(json.get("_raw").is_none());
        assert_eq!(json["message"], "boom");

        let raw = br#"{"version":"1.1","host":"h","short_message":"m","_raw":"sender's own"}"#;
        let json: serde_json::Value = serde_json::from_slice(&gelf_to_json(raw).unwrap()).unwrap();
        assert_eq!(json["_raw"], "sender's own");
    }
}
