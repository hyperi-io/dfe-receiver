// Project:   dfe-receiver
// File:      src/config/autoparse.rs
// Purpose:   Opt-in format detection on the text transports
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Autoparse configuration.
//!
//! A listener with autoparse on runs grippo's format detection over each text
//! record and, when a candidate format takes it, sends the fields it holds
//! as JSON in place of the text. A record no candidate takes is sent as it
//! would be with autoparse off.
//!
//! ```yaml
//! syslog:
//!   autoparse:              # the syslog message, under its format: cef.*
//!     enabled: true
//!     candidates: [cef, leef, xml]
//! splunk_hec:
//!   autoparse:              # each /services/collector/raw line, under its format
//!     enabled: true
//! server:
//!   autoparse:              # each line of an /ingest body that is not JSON
//!     enabled: true
//! ```
//!
//! `autowash` reads as `autoparse` in a config file. A block that sets both
//! fails to load, and an environment override has to spell it `AUTOPARSE`.
//! The block is read when the listener starts, so a change takes a restart.

use scalo::grippo::format::Formats;
use scalo::grippo::parse::{ParseConfig, ParsePlan, Resolve};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Where a listener runs its autoparse block.
#[derive(Debug, Clone, Copy)]
pub struct Site {
    /// The block's config path, for errors.
    pub key: &'static str,
    /// The listener's `transport` label. The plan's counters are named
    /// `receiver.<transport>`.
    pub transport: &'static str,
    /// The formats tried when `candidates` is unset.
    pub defaults: &'static [&'static str],
}

/// The syslog message.
pub const SYSLOG: Site = Site {
    key: "syslog.autoparse",
    transport: "syslog",
    defaults: &["cef", "leef", "xml"],
};

/// Each line of an `/ingest` body that does not open JSON.
pub const INGEST: Site = Site {
    key: "server.autoparse",
    transport: "http",
    defaults: &["syslog", "cef", "leef", "xml"],
};

/// Each HEC `/services/collector/raw` line.
pub const HEC_RAW: Site = Site {
    key: "splunk_hec.autoparse",
    transport: "splunk_hec",
    defaults: &["syslog", "cef", "leef", "xml"],
};

/// One transport's `autoparse` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct AutoparseConfig {
    /// Detect each record's format and send the fields it holds. Off by default.
    pub enabled: bool,

    /// The grippo formats tried, in order. Unset takes the transport's
    /// default: `[cef, leef, xml]` for a syslog message, `[syslog, cef, leef,
    /// xml]` for a HEC raw line or an `/ingest` line. A JSON record is never
    /// parsed, so no JSON format is listed.
    pub candidates: Option<Vec<String>>,
}

impl AutoparseConfig {
    /// The plan for this block at `site`, `None` when it is off.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for an empty `candidates`, a name this build does not
    /// detect, or one grippo can't detect.
    pub fn plan(&self, site: &Site) -> Result<Option<ParsePlan>> {
        let Site {
            key,
            transport,
            defaults,
        } = *site;
        if !self.enabled {
            return Ok(None);
        }
        let candidates: Vec<String> = match &self.candidates {
            Some(names) if names.is_empty() => {
                return Err(Error::Config(format!(
                    "{key}.candidates is empty: list the formats to detect, or leave it unset"
                )));
            }
            Some(names) => names.clone(),
            None => defaults.iter().map(ToString::to_string).collect(),
        };
        let formats = Formats::stock();
        let mut config =
            ParseConfig::from_chain("auto").map_err(|e| Error::Config(format!("{key}: {e}")))?;
        config.name = Some(format!("receiver.{transport}"));
        config.candidates = Some(candidates);
        ParsePlan::compile(&config, &formats)
            .map(Some)
            .map_err(|e| {
                let known: Vec<String> = formats
                    .candidates()
                    .iter()
                    .map(|p| p.name().to_owned())
                    .collect();
                Error::Config(format!(
                    "{key}.candidates: {e} (this build has: {})",
                    known.join(", ")
                ))
            })
    }
}

/// `message` from a config load, with a line naming both spellings when the
/// load failed on `autoparse` set twice: scalo writes the loaded config back
/// under `autoparse` before it lays the environment over it, so an override
/// spelt `AUTOWASH` sets the key twice.
pub(crate) fn explain_duplicate(message: String) -> String {
    if message.contains("duplicate field `autoparse`") {
        format!(
            "{message} (`autowash` is `autoparse` spelt for the config file: set one of \
             them, and spell an environment override AUTOPARSE)"
        )
    } else {
        message
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn block(enabled: bool, candidates: Option<&[&str]>) -> AutoparseConfig {
        AutoparseConfig {
            enabled,
            candidates: candidates.map(|names| names.iter().map(ToString::to_string).collect()),
        }
    }

    /// Off builds no plan, the defaults and a named list build one, and every
    /// list that can't detect fails with the key and the formats on offer.
    #[test]
    fn a_block_builds_its_plan_or_names_what_is_wrong() {
        // (block, text the error holds, or None for a plan)
        let cases: [(AutoparseConfig, Option<&str>); 6] = [
            (block(true, None), None),
            (block(true, Some(&["cef"])), None),
            (
                block(true, Some(&[])),
                Some("syslog.autoparse.candidates is empty"),
            ),
            (
                block(true, Some(&["cef", "nope"])),
                Some("syslog.autoparse.candidates: "),
            ),
            (
                block(true, Some(&["kv"])),
                Some("syslog.autoparse.candidates: "),
            ),
            (
                block(true, Some(&["CEF"])),
                Some("syslog.autoparse.candidates: "),
            ),
        ];
        for (config, want) in cases {
            let got = config.plan(&SYSLOG);
            match (got, want) {
                (Ok(Some(_)), None) => {}
                (Err(e), Some(text)) => {
                    let message = e.to_string();
                    assert!(message.contains(text), "{config:?}: {message}");
                    if text.ends_with(": ") {
                        assert!(message.contains("this build has: "), "{message}");
                    }
                }
                (got, want) => panic!("{config:?}: got {got:?}, want {want:?}"),
            }
        }
        assert!(
            block(false, Some(&[])).plan(&SYSLOG).unwrap().is_none(),
            "off builds nothing and checks nothing"
        );
    }

    /// Every site's default list compiles on this build.
    #[test]
    fn the_default_candidates_compile() {
        for site in [SYSLOG, INGEST, HEC_RAW] {
            let plan = block(true, None).plan(&site).unwrap();
            assert!(plan.is_some(), "{site:?}");
        }
    }

    #[test]
    fn a_duplicate_autoparse_error_names_both_spellings() {
        let explained = explain_duplicate("syslog: duplicate field `autoparse`".to_string());
        assert!(explained.contains("autowash"), "{explained}");
        assert!(explained.contains("AUTOPARSE"), "{explained}");
        assert_eq!(explain_duplicate("other".to_string()), "other");
    }
}
