// Project:   dfe-receiver
// File:      src/server/autoparse.rs
// Purpose:   Run a listener's autoparse plan over one text record
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A listener's autoparse plan and its counters.
//!
//! The plan is compiled once per listener. A record is parsed into field
//! buffers this thread keeps between records, so a record no format takes
//! allocates nothing, and a hit writes its fields' JSON straight into the
//! caller's record.

use std::cell::RefCell;
use std::fmt;
use std::sync::Arc;

use metrics::Counter;
use scalo::grippo::number::NumberReading;
use scalo::grippo::parse::{FieldBuffers, ParsePlan, ParseStatus};
use serde::Serialize;

use crate::config::AutoparseConfig;
use crate::config::autoparse::Site;
use crate::error::Result;
use crate::server::estimate::{UNCOUNTED, line_fields};

/// The most memory a record's fields may take for this thread to keep the
/// buffers that held them.
const KEPT: usize = 1024 * 1024;

thread_local! {
    /// The field buffers of the record this thread is parsing, kept between records.
    static BUFFERS: RefCell<FieldBuffers> = RefCell::new(FieldBuffers::new());
}

/// Where a hit's fields land in the record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// The fields are the record: `{...}`.
    Whole,
    /// The fields sit under their format's name in a record the caller
    /// finishes with [`close_object`]: `{"cef":{...}`.
    UnderFormat,
}

/// One listener's compiled plan.
pub struct Autoparser {
    plan: ParsePlan,
    transport: &'static str,
    /// A hit counter per format the plan can report, built once.
    hits: Vec<(&'static str, Counter)>,
    misses: Counter,
}

impl fmt::Debug for Autoparser {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Autoparser")
            .field("transport", &self.transport)
            .finish_non_exhaustive()
    }
}

impl Autoparser {
    /// The autoparser `config` asks for at `site`, `None` when it is off.
    ///
    /// # Errors
    ///
    /// [`crate::error::Error::Config`] when the block does not compile.
    pub fn build(config: &AutoparseConfig, site: &Site) -> Result<Option<Arc<Self>>> {
        let Some(plan) = config.plan(site)? else {
            return Ok(None);
        };
        let transport = site.transport;
        let hits = ["syslog", "cef", "leef", "xml", JSON]
            .into_iter()
            .map(|format| (format, hit_counter(transport, format)))
            .collect();
        Ok(Some(Arc::new(Self {
            plan,
            transport,
            hits,
            misses: metrics::counter!("receiver_autoparse_misses_total", "transport" => transport),
        })))
    }

    /// Parse `input` and, when a format takes it, append its fields' JSON to
    /// `out` as `place` says and return the format. On a miss `out` is left
    /// as it was. A record that opens a JSON document is a miss without a
    /// parse, as no candidate reads JSON, and so is one whose fields would
    /// take too much memory.
    pub fn parse(&self, input: &[u8], place: Place, out: &mut String) -> Option<&'static str> {
        let takes = if opens_json(input) {
            None
        } else if input.len() > UNCOUNTED {
            line_fields(input)
        } else {
            Some(0)
        };
        let Some(takes) = takes else {
            self.misses.increment(1);
            return None;
        };
        let format = BUFFERS.with_borrow_mut(|buffers| {
            let mut fields = std::mem::take(buffers).open(input);
            let outcome = self.plan.parse(input, &mut fields);
            let format = outcome
                .format()
                .filter(|_| outcome.layers() > 0 && outcome.status() != ParseStatus::Rejected);
            let written = format.filter(|format| {
                let start = out.len();
                out.reserve(input.len() * 2 + format.len() + 8);
                if place == Place::UnderFormat {
                    out.push_str("{\"");
                    out.push_str(format);
                    out.push_str("\":");
                }
                // A record the writer can't spell as JSON goes on as it came.
                let ok = fields.write_json(NumberReading::Exact, out).is_ok();
                if !ok {
                    out.truncate(start);
                }
                ok
            });
            if takes <= KEPT {
                *buffers = fields.close();
            }
            written
        });
        match format {
            Some(format) => self.count_hit(format),
            None => self.misses.increment(1),
        }
        format
    }

    /// Count a record `format` took.
    pub fn count_hit(&self, format: &'static str) {
        match self.hits.iter().find(|(name, _)| *name == format) {
            Some((_, counter)) => counter.increment(1),
            None => hit_counter(self.transport, format).increment(1),
        }
    }
}

/// The format a JSON syslog message is counted and nested under.
pub const JSON: &str = "json";

fn hit_counter(transport: &'static str, format: &'static str) -> Counter {
    metrics::counter!("receiver_autoparse_hits_total", "transport" => transport, "format" => format)
}

/// Whether `input` opens a JSON object or array, past any leading whitespace.
pub fn opens_json(input: &[u8]) -> bool {
    matches!(
        input.iter().find(|b| !b.is_ascii_whitespace()),
        Some(b'{' | b'[')
    )
}

/// Finish a record whose open object `out` holds, `{"cef":{...}`, with the
/// members `rest` serialises to.
///
/// # Errors
///
/// When `rest` does not serialise.
pub fn close_object<T: Serialize>(out: &mut Vec<u8>, rest: &T) -> serde_json::Result<()> {
    let at = out.len();
    serde_json::to_writer(&mut *out, rest)?;
    if out.len() - at == 2 {
        // `{}`: nothing to add but the close.
        out.truncate(at);
        out.push(b'}');
    } else {
        out[at] = b',';
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::config::autoparse::{INGEST, SYSLOG};

    fn autoparser(site: &Site) -> Arc<Autoparser> {
        let config = AutoparseConfig {
            enabled: true,
            candidates: None,
        };
        Autoparser::build(&config, site).unwrap().unwrap()
    }

    const CEF: &str = "CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1 act=deny";

    /// A CEF line under each place, a Windows event whose repeated `Data` is
    /// written as a list, and a plain line and a JSON line left alone.
    #[test]
    fn a_record_parses_to_its_fields_or_is_left_alone() {
        let body = autoparser(&SYSLOG);

        let mut out = String::new();
        assert_eq!(
            body.parse(CEF.as_bytes(), Place::Whole, &mut out),
            Some("cef")
        );
        let whole: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(whole["device_vendor"], "Acme", "{out}");
        assert_eq!(whole["src"], "10.0.0.1", "{out}");

        let mut out = String::new();
        assert_eq!(
            body.parse(CEF.as_bytes(), Place::UnderFormat, &mut out),
            Some("cef")
        );
        let mut bytes = out.into_bytes();
        close_object(&mut bytes, &serde_json::json!({ "host": "h" })).unwrap();
        let nested: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(nested["cef"]["device_vendor"], "Acme");
        assert_eq!(nested["host"], "h");

        let windows = "<Event><EventData><Data Name=\"a\">1</Data><Data Name=\"b\">2</Data>\
                       </EventData></Event>";
        let mut out = String::new();
        assert_eq!(
            body.parse(windows.as_bytes(), Place::Whole, &mut out),
            Some("xml")
        );
        let event: serde_json::Value = serde_json::from_str(&out).unwrap();
        let text = event.to_string();
        assert!(text.contains("\"1\"") && text.contains("\"2\""), "{out}");

        // Well formed, with more fields than a line may take memory for.
        let costly = format!("CEF:0|a|b|c|1|name|5|{}", "a=1 ".repeat(1 << 16));
        for miss in ["a plain message", r#"{"a":1}"#, "", &costly] {
            let mut out = String::from("kept");
            assert_eq!(
                body.parse(miss.as_bytes(), Place::UnderFormat, &mut out),
                None,
                "{miss}"
            );
            assert_eq!(out, "kept", "{miss}");
        }
    }

    /// A syslog line carrying CEF is taken as syslog, with the CEF under `cef`.
    #[test]
    fn a_syslog_line_carries_its_cef_body_under_cef() {
        let line = autoparser(&INGEST);
        let input = format!("<134>1 2026-12-12T10:00:00Z fw01 app - - - {CEF}");
        let mut out = String::new();
        assert_eq!(
            line.parse(input.as_bytes(), Place::Whole, &mut out),
            Some("syslog")
        );
        let record: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(record["cef"]["device_vendor"], "Acme", "{out}");
    }

    #[test]
    fn close_object_splices_members_or_closes_an_empty_rest() {
        for (rest, want) in [
            (serde_json::json!({}), r#"{"cef":{"a":1}}"#),
            (serde_json::json!({ "b": 2 }), r#"{"cef":{"a":1},"b":2}"#),
        ] {
            let mut out = br#"{"cef":{"a":1}"#.to_vec();
            close_object(&mut out, &rest).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), want);
        }
    }
}
