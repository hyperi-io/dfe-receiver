// Project:   dfe-receiver
// File:      src/server/xml.rs
// Purpose:   XML request bodies as pipeline records, on grippo's XML reader
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! XML bodies as records.
//!
//! grippo's reader streams a document into JSON objects. It refuses a
//! `<!DOCTYPE>`, so no entity is ever expanded, and caps element depth,
//! attributes per element and the bytes one record may hold. This module picks
//! the requests it reads (by `Content-Type`, never by sniffing the body),
//! bounds the record count and answers what the reader refuses as a 400.

use std::sync::Arc;

use axum::http::{HeaderMap, header::CONTENT_TYPE};
use bytes::Bytes;
use scalo::grippo::xml::{XmlConfig, XmlError, XmlRecords, is_xml_media_type};

use crate::error::{Error, Result, brief};
use crate::metrics::Metrics;
use crate::server::rows::exact;

/// Bytes handed to the reader at a time, so a body of empty elements stops at
/// the record cap and is never expanded whole.
pub(crate) const FEED_BYTES: usize = 16 * 1024;

/// Whether the request's `Content-Type` is `application/xml`, `text/xml` or
/// any `+xml` type.
#[must_use]
pub fn is_xml_request(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(is_xml_media_type)
}

/// Refuse a `server.xml` block whose depth cap is zero, or that grippo's own
/// checks refuse.
///
/// # Errors
///
/// A message naming the key.
pub fn validate(config: &XmlConfig) -> std::result::Result<(), String> {
    if config.limits.max_depth == 0 {
        return Err("`limits.max_depth` must be > 0".into());
    }
    config.check().map_err(|e| e.to_string())
}

/// `config` with one record, and the bytes read ahead to find one, held to
/// at most `max_record_bytes`.
#[must_use]
pub fn reader(config: &XmlConfig, max_record_bytes: usize) -> XmlConfig {
    let held = max_record_bytes.max(1);
    let mut reader = config.clone();
    reader.limits.max_record_bytes = reader.limits.max_record_bytes.clamp(1, held);
    reader.limits.detect_bytes = reader.limits.detect_bytes.clamp(1, held);
    reader
}

/// The records of one XML body as JSON payloads.
///
/// A SOAP Fault is one record holding the fault. A body the reader refuses, or
/// that holds more than `max_records` records, is a [`Error::Validation`]. The
/// reader's refusals are counted as parse failures on `transport`.
///
/// # Errors
///
/// [`Error::Validation`] for a body that is not well-formed, has a DOCTYPE,
/// breaks a cap or holds too many records.
pub fn records(
    body: &[u8],
    reader: &Arc<XmlConfig>,
    max_records: usize,
    transport: &'static str,
    metrics: &Metrics,
) -> Result<Vec<Bytes>> {
    let mut stream = XmlRecords::new(Arc::clone(reader));
    let mut out: Vec<Vec<u8>> = Vec::new();
    let chunks = body
        .chunks(FEED_BYTES)
        .map(Some)
        .chain(std::iter::once(None));
    for chunk in chunks {
        let read = match chunk {
            Some(chunk) => stream.feed(chunk, &mut out),
            None => stream.finish(&mut out),
        };
        if out.len() > max_records {
            return Err(Error::Validation(format!(
                "batch exceeds {max_records} events"
            )));
        }
        match read {
            Ok(()) => {}
            Err(XmlError::SoapFault(fault)) => return Ok(vec![Bytes::from(fault.to_json())]),
            Err(refused) => {
                metrics.inc_parse_failure(transport);
                return Err(Error::Validation(brief(refused)));
            }
        }
    }
    Ok(out.into_iter().map(exact).collect())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use axum::http::HeaderValue;
    use serde_json::{Value, json};

    use super::*;
    use crate::metrics::testing::CounterTotals;

    const FEED: &str =
        r#"<feed><entry id="1"><a>x</a></entry><entry id="2"><a>y</a></entry></feed>"#;
    const FAULT: &str = r#"<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body><soap:Fault><faultcode>soap:Server</faultcode><faultstring>no such order</faultstring></soap:Fault></soap:Body></soap:Envelope>"#;

    fn reader() -> Arc<XmlConfig> {
        Arc::new(super::reader(&XmlConfig::default(), 1 << 20))
    }

    /// The records of `body` as JSON without their `_xml` metadata, or the
    /// error text, plus the parse failures it counted.
    fn read(body: &[u8], max_records: usize) -> (std::result::Result<Vec<Value>, String>, u64) {
        let totals = CounterTotals::default();
        let result = metrics::with_local_recorder(&totals, || {
            records(body, &reader(), max_records, "http", &Metrics::default())
        });
        let rows = result.map_err(|e| e.to_string()).map(|rows| {
            rows.iter()
                .map(|row| {
                    let mut value: Value = serde_json::from_slice(row).unwrap();
                    if let Some(map) = value.as_object_mut() {
                        map.remove("_xml");
                    }
                    value
                })
                .collect()
        });
        (rows, totals.total("receiver_parse_failures_total"))
    }

    #[test]
    fn only_the_content_type_decides_a_request_is_xml() {
        let cases = [
            ("application/xml", true),
            ("text/xml", true),
            ("application/soap+xml; charset=utf-8", true),
            ("application/atom+xml", true),
            ("Application/XML", true),
            ("application/json", false),
            ("text/plain", false),
            ("application/xml-dtd", false),
            ("", false),
        ];
        for (content_type, want) in cases {
            let mut headers = HeaderMap::new();
            headers.insert(CONTENT_TYPE, HeaderValue::from_str(content_type).unwrap());
            assert_eq!(is_xml_request(&headers), want, "{content_type:?}");
        }
        assert!(!is_xml_request(&HeaderMap::new()), "no Content-Type");
    }

    #[test]
    fn a_body_becomes_its_records_a_fault_becomes_one_and_a_bad_body_is_refused_and_counted() {
        let deep = format!("{}{}", "<a>".repeat(10_000), "</a>".repeat(10_000));
        let laughs = r#"<!DOCTYPE l [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;&a;&a;">]><l>&b;</l>"#;
        let external = r#"<!DOCTYPE d [<!ENTITY x SYSTEM "file:///etc/passwd">]><d>&x;</d>"#;
        let many = format!("<r>{}</r>", "<e/>".repeat(5));
        type Want<'a> = std::result::Result<Vec<Value>, &'a str>;
        // (case, body, records or the text the refusal holds, parse failures counted)
        let cases: Vec<(&str, &str, Want<'_>, u64)> = vec![
            (
                "records split on the repeated element",
                FEED,
                Ok(vec![
                    json!({"@id": "1", "a": ["x"]}),
                    json!({"@id": "2", "a": ["y"]}),
                ]),
                0,
            ),
            (
                "a SOAP Fault is one record holding the fault",
                FAULT,
                Ok(vec![json!({
                    "version": "1.1",
                    "code": "Server",
                    "reason": "no such order"
                })]),
                0,
            ),
            ("a deep nest", deep.as_str(), Err("nest deeper than 64"), 1),
            ("billion laughs", laughs, Err("DOCTYPE"), 1),
            ("an external entity", external, Err("DOCTYPE"), 1),
            ("a truncated body", &FEED[..40], Err("xml:"), 1),
            ("an empty body", "", Err("no element"), 1),
            ("text that is not XML", "not xml", Err("xml:"), 1),
            (
                "more records than the cap",
                many.as_str(),
                Err("batch exceeds 3 events"),
                0,
            ),
        ];
        let mut bad = Vec::new();
        for (case, body, want, counted) in cases {
            let (got, failures) = read(body.as_bytes(), 3);
            let ok = match (&got, &want) {
                (Ok(got), Ok(want)) => got == want,
                (Err(got), Err(needle)) => got.contains(needle),
                _ => false,
            };
            if !ok || failures != counted {
                bad.push(format!("{case}: got {got:?}, {failures} counted"));
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");
    }

    /// The block reads with grippo's key names, a zero depth cap or an empty
    /// attribute prefix is refused, and the reader never holds more than the
    /// caller's bound.
    #[test]
    fn the_block_is_validated_and_the_reader_held_to_the_bound() {
        let full: XmlConfig = serde_json::from_str(
            r#"{"record": "/feed/entry", "arrays": "auto", "namespaces": "expand",
                "dialects": "off", "limits": {"max_depth": 8}}"#,
        )
        .unwrap();
        assert!(validate(&full).is_ok());
        assert_eq!(full.limits.max_depth, 8);
        for bad in [
            r#"{"soap": false}"#,
            r#"{"max_depth": 8}"#,
            r#"{"record": "feed"}"#,
            r#"{"attr_prefix": ""}"#,
        ] {
            assert!(serde_json::from_str::<XmlConfig>(bad).is_err(), "{bad}");
        }
        let mut zero = XmlConfig::default();
        zero.limits.max_depth = 0;
        assert!(validate(&zero).unwrap_err().contains("max_depth"));

        // (bound, record cap held)
        for (bound, held) in [(1 << 10, 1 << 10), (0, 1), (usize::MAX, 16 << 20)] {
            let limits = super::reader(&XmlConfig::default(), bound).limits;
            assert_eq!(
                (limits.max_record_bytes, limits.detect_bytes),
                (held, held),
                "{bound}"
            );
        }
    }

    #[test]
    fn a_body_longer_than_one_feed_is_read_whole() {
        let big = format!(
            "<feed>{}</feed>",
            (0..2_000)
                .map(|i| format!(r#"<entry id="{i}"><a>x</a></entry>"#))
                .collect::<Vec<_>>()
                .concat()
        );
        assert!(big.len() > 2 * FEED_BYTES, "the body spans several feeds");
        let (rows, _) = read(big.as_bytes(), 100_000);
        assert_eq!(rows.unwrap().len(), 2_000);
    }
}
