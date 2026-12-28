// Project:   dfe-receiver
// File:      src/server/json.rs
// Purpose:   Read a sender's JSON with every key kept as data
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Reading a sender's JSON into a [`Value`].
//!
//! Every key is kept as data, so a record holds the members it was sent with.

use std::fmt;

use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

/// A JSON value whose keys and strings are all the sender's data.
#[derive(Debug)]
pub(crate) struct Plain(pub(crate) Value);

/// Read a field as [`Plain`] does.
pub(crate) fn plain<'de, D: Deserializer<'de>>(value: D) -> Result<Value, D::Error> {
    Plain::deserialize(value).map(|Plain(value)| value)
}

impl<'de> Deserialize<'de> for Plain {
    fn deserialize<D: Deserializer<'de>>(value: D) -> Result<Self, D::Error> {
        value.deserialize_any(PlainVisitor).map(Self)
    }
}

/// The members of a JSON object, each read as [`Plain`] does.
pub(crate) struct Members(pub(crate) Map<String, Value>);

impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: Deserializer<'de>>(value: D) -> Result<Self, D::Error> {
        value.deserialize_map(MembersVisitor).map(Self)
    }
}

/// The members of `object`, the last of a repeated key kept.
fn members<'de, A: MapAccess<'de>>(mut object: A) -> Result<Map<String, Value>, A::Error> {
    let mut members = Map::new();
    while let Some((key, Plain(value))) = object.next_entry()? {
        members.insert(key, value);
    }
    Ok(members)
}

struct MembersVisitor;

impl<'de> Visitor<'de> for MembersVisitor {
    type Value = Map<String, Value>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, object: A) -> Result<Self::Value, A::Error> {
        members(object)
    }
}

struct PlainVisitor;

impl<'de> Visitor<'de> for PlainVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(Number::from_f64(value).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut array: A) -> Result<Value, A::Error> {
        let mut elements = Vec::new();
        while let Some(Plain(element)) = array.next_element()? {
            elements.push(element);
        }
        Ok(Value::Array(elements))
    }

    fn visit_map<A: MapAccess<'de>>(self, object: A) -> Result<Value, A::Error> {
        members(object).map(Value::Object)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A key and its value are the sender's, whatever the key is and wherever it is.
    #[test]
    fn a_key_is_kept_as_its_sender_wrote_it() {
        for key in ["a", "", "1", "a.b", "@a", "_a", "\u{e9}"] {
            for value in [
                json!({ key: "[1]" }),
                json!({ key: "text", "more": 1 }),
                json!({ "outer": { key: "[1]" } }),
                json!([{ key: { key: "[1]" } }]),
            ] {
                let Plain(read) = serde_json::from_str(&value.to_string()).unwrap();
                assert_eq!(read, value);
                if let Value::Object(object) = &value {
                    let Members(read) = serde_json::from_str(&value.to_string()).unwrap();
                    assert_eq!(&read, object);
                }
            }
        }
    }

    /// Each text reads as `Value` reads it, or fails with the same error.
    #[test]
    fn json_reads_as_a_value_does() {
        let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
        for text in [
            "null",
            "true",
            "-1",
            "18446744073709551615",
            "1e3",
            "123456789012345678901234567890",
            r#""a\u00e9\n""#,
            r#"{"b":1,"a":[1,{"c":null}],"b":2}"#,
            r#"{"a":1"#,
            "{} {}",
            "1e999",
            &deep,
        ] {
            let want = serde_json::from_str::<Value>(text).map_err(|e| e.to_string());
            let got = serde_json::from_str::<Plain>(text).map_err(|e| e.to_string());
            assert_eq!(got.map(|Plain(value)| value), want, "{text}");
        }
    }
}
