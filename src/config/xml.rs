// Project:   dfe-receiver
// File:      src/config/xml.rs
// Purpose:   The XML-to-JSON settings block, the same shape dfe-fetcher takes
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! How an XML body becomes JSON records.
//!
//! The block has the keys, names and defaults dfe-fetcher's `xml` block has,
//! so one YAML fragment configures both. grippo's own config type derives
//! `Deserialize` only, so this one carries `Serialize` and `JsonSchema` for
//! the generated config schema.

use scalo::grippo::xml::{Arrays, Envelopes, Namespaces, RecordSpec, XmlConfig};
use serde::{Deserialize, Serialize};

/// Which elements are records: `auto`, or a slash path of local names.
///
/// Parsed on load, so a path without a leading `/` fails there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmlRecord {
    text: String,
    spec: RecordSpec,
}

impl Default for XmlRecord {
    fn default() -> Self {
        Self {
            text: "auto".into(),
            spec: RecordSpec::Auto,
        }
    }
}

impl TryFrom<String> for XmlRecord {
    type Error = String;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        let spec = RecordSpec::try_from(text.clone())?;
        Ok(Self { text, spec })
    }
}

impl Serialize for XmlRecord {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.text)
    }
}

impl<'de> Deserialize<'de> for XmlRecord {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        Self::try_from(text).map_err(serde::de::Error::custom)
    }
}

impl schemars::JsonSchema for XmlRecord {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "XmlRecord".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "`auto`, or a slash path of local element names such as /feed/entry",
            "type": "string",
            "pattern": "^(auto|(/[^/]+)+)$"
        })
    }
}

/// When a child element is written as an array.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum XmlArrays {
    /// Always, so a key's JSON type never changes between one child and two.
    #[default]
    Always,
    /// Only when the name repeats. Readable, but a key's type can change.
    Auto,
}

/// How a namespaced name is written.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum XmlNamespaces {
    /// The local name, with `xmlns` declarations dropped.
    #[default]
    Strip,
    /// The name as sent, prefix and all.
    Keep,
    /// `{uri}local`.
    Expand,
}

/// How an XML document becomes JSON records. Every key is optional.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct XmlSettings {
    /// Which elements are records. `auto` takes the children of the first
    /// element down the document that repeats a child name, else the whole
    /// document.
    pub record: XmlRecord,
    /// When a child element is an array.
    pub arrays: XmlArrays,
    /// How namespaced names are written.
    pub namespaces: XmlNamespaces,
    /// Whether SOAP 1.1 and 1.2 envelopes are unwrapped, so the records come
    /// from inside `Body` and a Fault is one record holding the fault.
    pub soap: bool,
    /// The deepest element nesting a document may have.
    #[schemars(range(min = 1))]
    pub max_depth: usize,
}

impl Default for XmlSettings {
    fn default() -> Self {
        Self {
            record: XmlRecord::default(),
            arrays: XmlArrays::default(),
            namespaces: XmlNamespaces::default(),
            soap: true,
            max_depth: 64,
        }
    }
}

impl XmlSettings {
    /// Reject a depth cap of zero.
    ///
    /// # Errors
    ///
    /// A message naming the key.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_depth == 0 {
            return Err("`max_depth` must be > 0".into());
        }
        Ok(())
    }

    /// The reader's config, one record held to at most `max_record_bytes`.
    #[must_use]
    pub fn reader(&self, max_record_bytes: usize) -> XmlConfig {
        let mut config = XmlConfig::default();
        config.record = self.record.spec.clone();
        config.arrays = match self.arrays {
            XmlArrays::Always => Arrays::Always,
            XmlArrays::Auto => Arrays::Auto,
        };
        config.namespaces = match self.namespaces {
            XmlNamespaces::Strip => Namespaces::Strip,
            XmlNamespaces::Keep => Namespaces::Keep,
            XmlNamespaces::Expand => Namespaces::Expand,
        };
        config.dialects = if self.soap {
            Envelopes::Auto
        } else {
            Envelopes::Off
        };
        let held = max_record_bytes.max(1);
        config.limits.max_depth = self.max_depth;
        config.limits.max_record_bytes = held;
        config.limits.detect_bytes = held;
        config
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn every_key_is_optional_and_an_unknown_one_or_a_bad_path_is_refused() {
        let none: XmlSettings = serde_json::from_str("{}").unwrap();
        assert_eq!(none, XmlSettings::default());
        let full: XmlSettings = serde_json::from_str(
            r#"{"record": "/feed/entry", "arrays": "auto", "namespaces": "expand", "soap": false, "max_depth": 8}"#,
        )
        .unwrap();
        assert_eq!(full.arrays, XmlArrays::Auto);
        assert_eq!(full.namespaces, XmlNamespaces::Expand);
        assert!(!full.soap);
        assert_eq!(full.max_depth, 8);
        for bad in [
            r#"{"colour": 1}"#,
            r#"{"record": "feed"}"#,
            r#"{"arrays": "never"}"#,
            r#"{"max_depth": -1}"#,
        ] {
            assert!(serde_json::from_str::<XmlSettings>(bad).is_err(), "{bad}");
        }
        let zero = XmlSettings {
            max_depth: 0,
            ..XmlSettings::default()
        };
        assert!(zero.validate().unwrap_err().contains("max_depth"));
        assert!(XmlSettings::default().validate().is_ok());
    }
}
