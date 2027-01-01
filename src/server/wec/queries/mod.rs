// Project:   dfe-receiver
// File:      src/server/wec/queries/mod.rs
// Purpose:   The event queries Windows hosts are sent
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The built-in query sets, and an operator's own.
//!
//! `tools/wec_queries.py` writes the XML files here from a release of
//! edge-integration-windows.

use std::sync::{Arc, LazyLock};

use litemap::LiteMap;
use scalo::grippo::xml::{Envelopes, XmlConfig, to_json};
use serde_json::Value;

use crate::config::wec::WecSubscription;

const SETS: [(&str, &str); 2] = [
    (
        "windows-medium-urgent",
        include_str!("windows-medium-urgent.xml"),
    ),
    ("windows-medium", include_str!("windows-medium.xml")),
];

/// The most of a `query_file` that is read, comments and all.
const LARGEST_FILE: u64 = 1024 * 1024;

/// The built-in query sets, by name.
#[must_use]
pub fn names() -> [&'static str; 2] {
    SETS.map(|(name, _)| name)
}

/// The query set `name`, comments and all.
#[must_use]
pub fn set(name: &str) -> Option<&'static str> {
    SETS.iter()
        .find_map(|(known, xml)| (*known == name).then_some(*xml))
}

/// Every log a query reads: its name in lower case, and as the query spells it.
pub type Logs = LiteMap<Arc<str>, String>;

/// The query of `subscription` as a host is sent it, and every log it reads.
///
/// # Errors
///
/// A message for a file that can't be read, or that holds anything but one
/// `QueryList` whose every `Query` selects from a log.
pub async fn load(subscription: &WecSubscription) -> Result<(Arc<str>, Logs), String> {
    if let Some(path) = &subscription.query_file {
        let named = |e: std::io::Error| format!("query_file {path}: {e}");
        let file = tokio::fs::metadata(path).await.map_err(named)?;
        // A pipe with nobody writing to it never ends.
        if !file.is_file() || file.len() > LARGEST_FILE {
            return Err(format!(
                "query_file {path}: not a file of {LARGEST_FILE} bytes at most"
            ));
        }
        let xml = tokio::fs::read_to_string(path).await.map_err(named)?;
        return parse(&xml).map_err(|e| format!("query_file {path}: {e}"));
    }
    let name = subscription.query_set.as_deref().unwrap_or_default();
    parse(set(name).ok_or_else(|| format!("query_set '{name}' is not one we have"))?)
}

fn parse(xml: &str) -> Result<(Arc<str>, Logs), String> {
    let query = compact(xml)?;
    let logs = logs(&query)?;
    Ok((query, logs))
}

static READER: LazyLock<XmlConfig> = LazyLock::new(|| {
    let mut config = XmlConfig::default();
    config.dialects = Envelopes::Off;
    config.meta_key = None;
    config
});

/// `xml` without its comments, its declaration and the white space between
/// elements, which would count against the size of our reply.
fn compact(xml: &str) -> Result<Arc<str>, String> {
    to_json(xml.trim_start_matches('\u{FEFF}').as_bytes(), &READER)
        .map_err(|e| format!("not XML: {e}"))?;
    let mut out = String::with_capacity(xml.len());
    let mut rest = xml;
    while let Some((text, tag)) = rest.split_once('<') {
        if !text.trim_matches('\u{FEFF}').trim().is_empty() {
            out.push_str(text);
        }
        let (kept, end) = if tag.starts_with("!--") {
            (false, tag.find("-->").map(|at| at + 3))
        } else if tag.starts_with('?') {
            (false, tag.find("?>").map(|at| at + 2))
        } else if tag.starts_with('!') {
            return Err("it holds a CDATA section or a DOCTYPE".to_owned());
        } else {
            (true, tag_end(tag))
        };
        let (tag, after) = end
            .and_then(|end| tag.split_at_checked(end))
            .ok_or("a tag has no end")?;
        if kept {
            out.push('<');
            out.push_str(tag);
        }
        rest = after;
    }
    if out.starts_with("<QueryList>") && out.ends_with("</QueryList>") {
        Ok(out.into())
    } else {
        Err("not a QueryList".to_owned())
    }
}

/// Every log `query` selects from.
fn logs(query: &str) -> Result<Logs, String> {
    fn each(value: Option<&Value>) -> &[Value] {
        match value {
            Some(Value::Array(all)) => all,
            Some(one) => std::slice::from_ref(one),
            None => &[],
        }
    }
    let list = to_json(query.as_bytes(), &READER)
        .ok()
        .and_then(|json| serde_json::from_slice::<Value>(&json).ok())
        .unwrap_or_default();
    let path = |of: &Value| {
        let path = of.get("@Path").and_then(Value::as_str);
        path.filter(|path| !path.trim().is_empty())
            .map(ToOwned::to_owned)
    };
    let mut logs = Logs::new();
    for query in each(list.get("Query")) {
        let selects = each(query.get("Select"));
        if selects.is_empty() {
            return Err("a Query has no Select".to_owned());
        }
        for select in selects {
            // A Select with no Path reads the one its Query names.
            let log = path(select).or_else(|| path(query));
            let log = log.ok_or("a Select has no Path, and nor does its Query")?;
            logs.entry(log.to_lowercase().into()).or_insert(log);
        }
    }
    if logs.is_empty() {
        return Err("a QueryList that holds no Query".to_owned());
    }
    Ok(logs)
}

/// The offset past the `>` that ends `tag`, a `>` in an attribute left alone.
fn tag_end(tag: &str) -> Option<usize> {
    let mut quote = None;
    tag.bytes()
        .position(|b| match (quote, b) {
            (None, b'>') => true,
            (None, b'"' | b'\'') => {
                quote = Some(b);
                false
            }
            (Some(open), b) => {
                if open == b {
                    quote = None;
                }
                false
            }
            (None, _) => false,
        })
        .map(|at| at + 1)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_built_in_set_goes_out_as_one_query_list() {
        for name in names() {
            let xml = set(name).unwrap();
            let sent = compact(xml).unwrap();
            assert!(!sent.contains("<!--") && !sent.contains('\n'), "{name}");
            assert_eq!(
                sent.matches("<Select ").count(),
                xml.matches("<Select ").count(),
                "{name}"
            );
        }
        // (set, what it asks every host for, whatever the host does)
        for (name, event) in [
            ("windows-medium", "EventID=4688"),
            ("windows-medium", "EventID=4738"),
            ("windows-medium", "EventID=4768"),
            ("windows-medium-urgent", "EventID=4104"),
            ("windows-medium-urgent", "EventID=4698"),
            ("windows-medium-urgent", "EventID=4699"),
            ("windows-medium-urgent", "EventID=4794"),
            ("windows-medium-urgent", "Microsoft-Windows-DNSServer/Audit"),
        ] {
            let sent = compact(set(name).unwrap()).unwrap();
            assert!(sent.contains(event), "{name}: {event}");
        }
        assert!(set("windows-dc").is_none());
    }

    #[test]
    fn a_query_reads_each_log_its_selects_name_once() {
        let query = r#"<QueryList><Query Id="0" Path="Security"><Select>*</Select><Select Path="System">*[System[(EventID=1)]]</Select><Suppress Path="Setup">*</Suppress></Query><Query Id="1"><Select Path="security">*</Select></Query></QueryList>"#;
        let logs = logs(query).unwrap();
        assert_eq!(logs.values().collect::<Vec<_>>(), ["Security", "System"]);
        for name in names() {
            let (_, logs) = parse(set(name).unwrap()).unwrap();
            assert_eq!(
                logs.get("security").unwrap(),
                "Security",
                "{name}: {logs:?}"
            );
        }
    }

    #[test]
    fn an_operators_query_is_kept_word_for_word_or_refused() {
        // (case, file, what a host is sent, or part of the error)
        let cases = [
            (
                "comments and white space",
                "\u{FEFF}<?xml version=\"1.0\"?>\r\n<QueryList>\n <!-- a -->\n <Query Id=\"0\" Path=\"a>b\">\n  <Select Path='a>b'>*[System[(EventID &gt;= 1  or EventID=2)]]</Select>\n </Query>\n</QueryList>\n",
                Ok(
                    "<QueryList><Query Id=\"0\" Path=\"a>b\"><Select Path='a>b'>*[System[(EventID &gt;= 1  or EventID=2)]]</Select></Query></QueryList>",
                ),
            ),
            (
                "no queries",
                "<QueryList></QueryList>",
                Err("holds no Query"),
            ),
            (
                "a Query with no attributes",
                "<QueryList><Query><Select Path=\"a\">*</Select></Query></QueryList>",
                Ok("<QueryList><Query><Select Path=\"a\">*</Select></Query></QueryList>"),
            ),
            (
                "a Query that only suppresses, beside a good one",
                "<QueryList><Query><Select Path=\"a\">*</Select></Query><Query><Suppress Path=\"a\">*</Suppress></Query></QueryList>",
                Err("no Select"),
            ),
            (
                "an empty path",
                "<QueryList><Query Path=\"\"><Select Path=\" \">*</Select></Query></QueryList>",
                Err("no Path"),
            ),
            ("another document", "<Query Id=\"0\"/>", Err("QueryList")),
            ("cut short", "<QueryList><Query Id=\"0\">", Err("not XML")),
            (
                "a tag that closes the filter early",
                "<QueryList><Query Id=\"0\"/></QueryList></w:Filter>",
                Err("not XML"),
            ),
            ("nothing", "", Err("not XML")),
        ];
        for (case, file, want) in cases {
            match (parse(file), want) {
                (Ok((sent, _)), Ok(want)) => assert_eq!(&*sent, want, "{case}"),
                (Err(e), Err(want)) => assert!(e.contains(want), "{case}: {e}"),
                (got, _) => panic!("{case}: {got:?}"),
            }
        }
    }
}
