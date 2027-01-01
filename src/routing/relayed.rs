// Project:   dfe-receiver
// File:      src/routing/relayed.rs
// Purpose:   Check, route and stamp a relay's record
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A relay's record: held to its site's pairs, routed by its own `_source`
//! and stamped with when it reached here. A dead letter of the site's own is
//! held to the same pairs, and goes to central's dead letters.

use std::fmt::NumBuffer;

use bytes::Bytes;
use memchr::memmem;
#[cfg(feature = "otlp")]
use scalo::grippo::json::KeyIndex;
use scalo::grippo::json::{Edit, KeyError, Park, Text};
use sonic_rs::{JsonValueTrait, LazyValue, get_from_slice, to_object_iter};

use super::{
    ORG_FIELD, RECEIVED_FIELD, Routed, Router, SOURCE_FIELD, after_quoted, header, one_line,
};
use crate::error::{Error, Result};
use crate::relay::block::DEAD_LETTER_FIELD;
use crate::relay::origin::Origin;
use crate::relay::site::{Fault, Site};
use crate::server::raw_capture::RAW_FIELD;
use crate::tenancy::{Ingest, Principal};

/// When a relay's record reached this receiver, in epoch milliseconds.
pub const RELAYED_FIELD: &str = "_timestamp_relayed";

/// The fields a relay's record may hold once each.
const RESERVED: [&str; 5] = [
    ORG_FIELD,
    SOURCE_FIELD,
    RECEIVED_FIELD,
    RELAYED_FIELD,
    DEAD_LETTER_FIELD,
];

/// Most characters of a site's own reason that are kept.
const MAX_REASON: usize = 200;

/// Room for the two times an append adds, with their keys.
const APPEND_RESERVE: usize = 80;

/// The top-level value of each of [`RESERVED`], in that order.
type Values<'j> = [Option<LazyValue<'j>>; RESERVED.len()];

/// One record of a site's block, checked.
#[derive(Debug)]
pub(crate) enum Relayed<'r> {
    /// To send where its `_source` goes.
    Record(Routed<'r>),
    /// A record the site itself dead-lettered.
    Letter {
        /// The site's reason, short and on one line.
        reason: String,
        /// The letter as the site wrapped it, with that reason in it.
        payload: Bytes,
    },
}

/// One record of a site's block, held to what the site may write.
#[derive(Debug)]
pub(crate) enum Judged<'r, 'j> {
    /// A record, with the org and source the config spells.
    Record {
        org: &'r str,
        source: &'r str,
        received: Option<LazyValue<'j>>,
        relayed: Option<LazyValue<'j>>,
    },
    /// The site's own dead letter, by its `_dead_letter`.
    Letter(LazyValue<'j>),
}

/// Hold `raw`, a JSON object, to the pairs of `site`.
///
/// # Errors
///
/// The [`Fault`] it is to be dead-lettered for.
pub(crate) fn judged<'r, 'j>(
    raw: &'j [u8],
    site: &'r Site,
) -> std::result::Result<Judged<'r, 'j>, Fault> {
    let [org, source, received, relayed, letter] = reserved(raw)?;
    if let Some(letter) = letter.filter(JsonValueTrait::is_str)
        && wraps_text(raw)?
    {
        let org = named(org.as_ref(), Fault::NoOrg)?;
        let source = named(source.as_ref(), Fault::NoSource)?;
        return if site.may_name(org, source) {
            Ok(Judged::Letter(letter))
        } else {
            Err(Fault::NotAllowed)
        };
    }
    let org = text(org.as_ref()).ok_or(Fault::NoOrg)?;
    let source = text(source.as_ref()).ok_or(Fault::NoSource)?;
    let (org, source) = site.pair(org, source).ok_or(Fault::NotAllowed)?;
    Ok(Judged::Record {
        org,
        source,
        received,
        relayed,
    })
}

/// Whether `raw`, a JSON object, is a dead letter, whatever its org.
#[cfg(feature = "otlp")]
pub(crate) fn is_letter(raw: &[u8]) -> bool {
    let is_marked =
        reserved(raw).is_ok_and(|[.., letter]| letter.is_some_and(|letter| letter.is_str()));
    is_marked && wraps_text(raw) == Ok(true)
}

/// `payload`, a JSON object, with a top-level `_dead_letter` its sender wrote
/// kept as `_dead_letter_original`, so central reads it as a record.
///
/// # Errors
///
/// [`Error::Validation`] for one that has the field and can't be rewritten.
#[cfg(feature = "otlp")]
pub(crate) fn park_dead_letter(payload: Bytes) -> Result<Bytes> {
    // The one escape that can spell a character of the name is `\u00..`.
    if memmem::find(&payload, DEAD_LETTER_FIELD.as_bytes()).is_none()
        && memmem::find(&payload, b"\\u00").is_none()
    {
        return Ok(payload);
    }
    let failed = |e| header::unspliced("record carries a _dead_letter that cannot be parked", &e);
    let mut index = KeyIndex::new();
    if index
        .read(&payload)
        .map_err(failed)?
        .count(DEAD_LETTER_FIELD)
        == 0
    {
        return Ok(payload);
    }
    // A splice parks what it replaces, so a stand-in goes in and comes out.
    let stand_in = Text::json("null").map_err(failed)?;
    let park = Edit::set(DEAD_LETTER_FIELD, stand_in, Park::Always(header::PARK));
    let parked = header::splice(&payload, &[park]).map_err(failed)?;
    header::splice(&parked, &[Edit::strip(DEAD_LETTER_FIELD)]).map_err(failed)
}

/// Read each reserved field of `raw`, a JSON object in UTF-8.
fn reserved(raw: &[u8]) -> std::result::Result<Values<'_>, Fault> {
    let mut spelled = [0_u32; RESERVED.len()];
    for at in memmem::find_iter(raw, b"\"_") {
        let key = &raw[at + 1..];
        for (count, name) in spelled.iter_mut().zip(RESERVED) {
            *count += u32::from(after_quoted(key, name).is_some());
        }
    }
    // The one escape that can spell a character of these names is `\u00..`.
    if spelled.iter().any(|count| *count > 1) || memmem::find(raw, b"\\u00").is_some() {
        return walked(raw);
    }
    let mut values = Values::default();
    for ((value, name), count) in values.iter_mut().zip(RESERVED).zip(spelled) {
        if count == 0 {
            continue;
        }
        *value = match get_from_slice(raw, [name].as_slice()) {
            Ok(found) => Some(found),
            // Spelled nested or in a value, it is no field of the record's.
            Err(e) if e.is_not_found() => None,
            Err(_) => return Err(Fault::Invalid),
        };
    }
    Ok(values)
}

/// As [`reserved`], from every key of the record decoded.
fn walked(raw: &[u8]) -> std::result::Result<Values<'_>, Fault> {
    let mut values = Values::default();
    for member in to_object_iter(raw) {
        let (key, found) = member.map_err(|_| Fault::Invalid)?;
        let Some(at) = RESERVED.iter().position(|name| *name == &*key) else {
            continue;
        };
        if values[at].replace(found).is_some() {
            return Err(Fault::RepeatedKey);
        }
    }
    Ok(values)
}

/// The text of a field that holds a string with something in it.
fn text<'v>(value: Option<&'v LazyValue<'_>>) -> Option<&'v str> {
    value
        .and_then(JsonValueTrait::as_str)
        .filter(|text| !text.is_empty())
}

/// The start of `reason` without its control characters.
fn plain(reason: &str) -> String {
    let kept = reason.chars().filter(|c| !c.is_control());
    kept.take(MAX_REASON).collect()
}

/// Whether `raw` holds text in `_raw`, as a site's dead letter does.
fn wraps_text(raw: &[u8]) -> std::result::Result<bool, Fault> {
    let mut wraps = None;
    for member in to_object_iter(raw) {
        let (key, found) = member.map_err(|_| Fault::Invalid)?;
        if &*key == RAW_FIELD && wraps.replace(found.is_str()).is_some() {
            return Err(Fault::RepeatedKey);
        }
    }
    Ok(wraps == Some(true))
}

/// The text of a field a dead letter may leave out, or `missing` where it holds
/// anything else.
fn named<'v>(
    value: Option<&'v LazyValue<'_>>,
    missing: Fault,
) -> std::result::Result<Option<&'v str>, Fault> {
    value.map(|_| text(value).ok_or(missing)).transpose()
}

/// Whether `value` is a time in epoch milliseconds, from 2001 to 2286.
fn is_time(value: &LazyValue<'_>) -> bool {
    let raw = value.as_raw_str().as_bytes();
    raw.len() == 13 && raw[0] != b'0' && raw.iter().all(u8::is_ascii_digit)
}

/// `payload` with `reached_ms` as `_timestamp_relayed`, and as
/// `_timestamp_received` where `received` is no time. A `received` it replaces
/// is kept beside it.
fn stamped(
    payload: &Bytes,
    received: Option<&LazyValue<'_>>,
    relayed: Option<&LazyValue<'_>>,
    reached_ms: u64,
) -> std::result::Result<Bytes, KeyError> {
    let timed = received.is_some_and(is_time);
    let mut digits = NumBuffer::new();
    let own = reached_ms.format_into(&mut digits);
    if let Some(close) = payload.iter().rposition(|byte| *byte == b'}')
        && relayed.is_none()
        && (timed || received.is_none())
    {
        let mut out = Vec::with_capacity(payload.len() + APPEND_RESERVE);
        out.extend_from_slice(&payload[..close]);
        let received = received.is_none().then_some(RECEIVED_FIELD);
        // The record holds its org and source, so a comma always comes first.
        for name in received.into_iter().chain([RELAYED_FIELD]) {
            out.extend_from_slice(b",\"");
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(b"\":");
            out.extend_from_slice(own.as_bytes());
        }
        out.extend_from_slice(&payload[close..]);
        return Ok(Bytes::from(out));
    }
    let park = Park::IfChanged(header::PARK);
    let edits = [
        Edit::set(RELAYED_FIELD, Text::json(own)?, Park::Never),
        Edit::set(RECEIVED_FIELD, Text::json(own)?, park),
    ];
    header::splice(payload, if timed { &edits[..1] } else { &edits })
}

impl Router {
    /// The site `principal` names, where it is a relay's credential.
    pub(crate) fn site(&self, principal: &Principal) -> Option<&Site> {
        self.bindings.site(principal)
    }

    /// The site the record at `record` of `ingest` came from, whose sender is
    /// the site `own`.
    pub(crate) fn origin<'r>(
        &'r self,
        ingest: &'r Ingest,
        own: &'r Site,
        record: usize,
    ) -> Origin<'r> {
        let sender: &str = match ingest.principal() {
            Principal::Credential(id) => id,
            Principal::Listener(_) | Principal::UnnamedCredential => "",
        };
        Origin::of(&self.bindings, sender, own, ingest.claim(record))
    }

    /// The site a relay's batch is from and when it reached here, `None` for
    /// any other batch.
    ///
    /// # Errors
    ///
    /// [`Error::Auth`] when only one of the credential and `ingest` is a relay's.
    pub(crate) fn relay(&self, ingest: &Ingest) -> Result<Option<(&Site, u64)>> {
        match (self.site(ingest.principal()), ingest.reached_ms()) {
            (Some(site), Some(reached_ms)) => Ok(Some((site, reached_ms))),
            (None, None) => Ok(None),
            (Some(_), None) => Err(Error::Auth("a relay credential is not taken here".into())),
            (None, Some(_)) => Err(Error::Auth("not a relay credential".into())),
        }
    }

    /// Route one record of `site`, which reached here at `reached_ms`, by its
    /// own `_source`. No rule runs. A dead letter of the site's own has no
    /// route, and may name no org or source.
    ///
    /// `payload` must be a valid JSON object, as
    /// [`crate::validation::Validator::validate`] leaves it.
    ///
    /// # Errors
    ///
    /// The [`Fault`] it is to be dead-lettered for.
    pub(crate) fn route_relayed<'r>(
        &'r self,
        payload: &Bytes,
        site: &'r Site,
        reached_ms: u64,
    ) -> std::result::Result<Relayed<'r>, Fault> {
        let (org, source, received, relayed) = match judged(payload, site)? {
            Judged::Record {
                org,
                source,
                received,
                relayed,
            } => (org, source, received, relayed),
            Judged::Letter(letter) => {
                let sent = letter.as_str().ok_or(Fault::Invalid)?;
                let reason = plain(sent);
                let payload = if reason == sent {
                    payload.clone()
                } else {
                    let cut = Edit::set(DEAD_LETTER_FIELD, Text::string(&reason), Park::Never);
                    header::splice(payload, &[cut]).map_err(|_| Fault::Invalid)?
                };
                return Ok(Relayed::Letter { reason, payload });
            }
        };
        let payload = stamped(payload, received.as_ref(), relayed.as_ref(), reached_ms)
            .map_err(|_| Fault::Invalid)?;
        Ok(Relayed::Record(Routed {
            route: self.destination(Some(source)),
            payload: one_line(payload),
            org,
        }))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::config::Config;
    use crate::relay::config::{RelayBinding, RelayWrites};

    const NOW: u64 = 1_800_000_000_000;

    /// Where a record goes.
    #[derive(Debug, PartialEq)]
    enum Sent {
        /// The topic, and the bytes sent there.
        Topic(String, Bytes),
        /// Central's dead letters, for this reason and as these bytes.
        DeadLetters(String, Bytes),
    }

    /// Where `record` goes from a site that may write `web` of `acme`.
    fn sent(record: &str) -> std::result::Result<Sent, Fault> {
        let site = Site::new(&RelayBinding {
            writes: vec![RelayWrites {
                org: "acme".into(),
                sources: vec!["web".into()],
            }],
            forwards: Vec::new(),
        });
        let mut config = Config::default();
        config.loader.transport = "kafka".into();
        let router = Router::new(&config, &config.resolved_destinations()).expect("router");
        match router.route_relayed(&Bytes::from(record.to_owned()), &site, NOW)? {
            Relayed::Record(checked) => {
                assert_eq!(checked.org, "acme");
                let topic = checked.route.topic().unwrap_or_default().to_owned();
                Ok(Sent::Topic(topic, checked.payload))
            }
            Relayed::Letter { reason, payload } => Ok(Sent::DeadLetters(reason, payload)),
        }
    }

    /// The topic of `record` and the bytes sent there.
    fn route(record: &str) -> std::result::Result<(String, Bytes), Fault> {
        sent(record).map(|sent| match sent {
            Sent::Topic(topic, payload) => (topic, payload),
            Sent::DeadLetters(..) => panic!("{record} is a dead letter"),
        })
    }

    #[cfg(feature = "otlp")]
    #[test]
    fn a_sites_dead_letter_is_held_to_its_pairs_and_keeps_its_reason() {
        use crate::relay::outbound::dead_letter;
        use crate::relay::site::MAX_RECORD;

        let own = |raw: &[u8], reason: &str, org: Option<&str>, source: Option<&str>| {
            let letter = dead_letter(raw, reason, org, source);
            String::from_utf8(letter.payload.to_vec()).expect("text")
        };
        let short =
            |org: Option<&str>, source: Option<&str>| own(b"a \"b\"\n", "too_large", org, source);
        let inner = short(Some("beta"), Some("dns"));
        // (letter, the reason it's filed under, as it was sent)
        for (letter, reason) in [
            (short(None, None), "too_large"),
            (short(Some("acme"), Some("web")), "too_large"),
            (short(Some("acme"), None), "too_large"),
            (short(None, Some("web")), "too_large"),
            (own(b"\xff", "lossy", None, None), "lossy"),
            (
                own(&vec![b'"'; MAX_RECORD], "cut", None, Some("web")),
                "cut",
            ),
            (own(inner.as_bytes(), "within", None, None), "within"),
            (
                r#"{"\u005fdead_letter":"escaped","\u005fraw":"x"}"#.into(),
                "escaped",
            ),
            (r#"{"_dead_letter":"","_raw":""}"#.into(), ""),
        ] {
            assert!(letter.len() <= MAX_RECORD);
            let expected = Sent::DeadLetters(reason.into(), Bytes::from(letter.clone()));
            assert!(sent(&letter) == Ok(expected), "{letter:.200}");
        }

        for (letter, fault) in [
            (short(Some("beta"), Some("web")), Fault::NotAllowed),
            (short(Some("beta"), None), Fault::NotAllowed),
            (short(Some("acme"), Some("dns")), Fault::NotAllowed),
            (short(None, Some("dns")), Fault::NotAllowed),
            (
                r#"{"_dead_letter":"a","_raw":"x","_org_id":7}"#.into(),
                Fault::NoOrg,
            ),
            (
                r#"{"_dead_letter":"a","_raw":"x","_source":""}"#.into(),
                Fault::NoSource,
            ),
            (
                r#"{"_dead_letter":"a","_raw":"x","_org_id":"acme","\u005forg_id":"beta"}"#.into(),
                Fault::RepeatedKey,
            ),
            (
                r#"{"_dead_letter":"a","_raw":"x","_dead_letter":"b"}"#.into(),
                Fault::RepeatedKey,
            ),
            (
                r#"{"_dead_letter":"a","_raw":"x","_r\u0061w":"y"}"#.into(),
                Fault::RepeatedKey,
            ),
            // No letter, so a record with no org.
            (r#"{"_dead_letter":"a"}"#.into(), Fault::NoOrg),
            (r#"{"_dead_letter":"a","_raw":1}"#.into(), Fault::NoOrg),
            (r#"{"_dead_letter":1,"_raw":"x"}"#.into(), Fault::NoOrg),
            (
                r#"{"in":{"_dead_letter":"a"},"_raw":"x"}"#.into(),
                Fault::NoOrg,
            ),
        ] {
            assert_eq!(sent(&letter), Err(fault), "{letter}");
        }

        let record = r#"{"_org_id":"acme","_source":"web","_dead_letter":"a"}"#;
        let (topic, payload) = route(record).expect("a record");
        assert_eq!(topic, "web_land");
        let payload: Value = serde_json::from_slice(&payload).expect("JSON");
        assert_eq!(payload["_dead_letter"], "a");
    }

    #[test]
    fn a_sites_reason_is_cut_and_holds_no_control_character() {
        let long = "\u{1b}[31m\r\n\0\u{85}\u{e9}\"".repeat(1024);
        assert!(long.len() > 10 * 1024);
        let letter = json!({"_dead_letter": long, "_org_id": "acme", "_raw": "kept"});
        let Ok(Sent::DeadLetters(reason, payload)) = sent(&letter.to_string()) else {
            panic!("not a dead letter");
        };
        assert_eq!(reason.chars().count(), MAX_REASON);
        assert!(reason.starts_with("[31m\u{e9}\"[31m"), "{reason:?}");
        assert!(!reason.contains(char::is_control), "{reason:?}");
        let payload: Value = serde_json::from_slice(&payload).expect("JSON");
        let expected = json!({"_dead_letter": reason, "_org_id": "acme", "_raw": "kept"});
        assert_eq!(payload, expected);
    }

    #[test]
    fn a_record_is_held_to_its_sites_pairs_and_one_of_each_field() {
        for (head, expected) in [
            (r#""_org_id":"acme","_source":"web""#, None),
            // The same names and values, spelled with escapes.
            (r#""\u005forg_id":"acme","_s\u006furce":"web""#, None),
            (r#""_org_id":"\u0061cme","_source":"we\u0062""#, None),
            // Nested or in a value, a reserved name is the record's own data.
            (
                r#""_org_id":"acme","_source":"web","in":{"_org_id":"beta"},"key":"_source""#,
                None,
            ),
            (
                r#""in":{"_org_id":"acme"},"_source":"web""#,
                Some(Fault::NoOrg),
            ),
            (r#""_source":"web""#, Some(Fault::NoOrg)),
            (r#""_org_id":7,"_source":"web""#, Some(Fault::NoOrg)),
            (r#""_org_id":"","_source":"web""#, Some(Fault::NoOrg)),
            (r#""_org_id":"acme""#, Some(Fault::NoSource)),
            (r#""_org_id":"acme","_source":null"#, Some(Fault::NoSource)),
            (
                r#""_org_id":"beta","_source":"web""#,
                Some(Fault::NotAllowed),
            ),
            (
                r#""_org_id":"acme","_source":"dns""#,
                Some(Fault::NotAllowed),
            ),
            (
                r#""_org_id":"\u0062eta","_source":"web""#,
                Some(Fault::NotAllowed),
            ),
            (
                r#""_org_id":"acme","_org_id":"acme","_source":"web""#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_org_id":"acme","\u005Forg_id":"beta","_source":"web""#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_org_id":"acme","_source":"web","_\u0073ource":"dns""#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_org_id":"acme","_source":"web","_timestamp_received":1"#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_timestamp_relayed":1,"_org_id":"acme","_source":"web","_timestamp_relayed":1"#,
                Some(Fault::RepeatedKey),
            ),
        ] {
            let record = format!(r#"{{{head},"_timestamp_received":1700000000000,"a":1}}"#);
            match (route(&record), expected) {
                (Ok((topic, sent)), None) => {
                    assert_eq!(topic, "web_land", "{record}");
                    let sent: Value = serde_json::from_slice(&sent).expect("JSON");
                    assert_eq!(sent["_org_id"], "acme", "{record}");
                    assert_eq!(sent["_source"], "web", "{record}");
                    assert_eq!(sent["a"], 1, "{record}");
                }
                (found, expected) => assert_eq!(found.err(), expected, "{record}"),
            }
        }
    }

    #[test]
    fn a_record_keeps_its_own_receive_time_where_it_is_one() {
        let then = 1_700_000_000_000_u64;
        for (fields, received, original) in [
            (r#","_timestamp_received":1700000000000"#, then, None),
            ("", NOW, None),
            (r#","_timestamp_received":"soon""#, NOW, Some(json!("soon"))),
            (r#","_timestamp_received":17"#, NOW, Some(json!(17))),
            (r#","_timestamp_received":null"#, NOW, Some(json!(null))),
            (
                r#","_timestamp_received":1700000000000,"_timestamp_relayed":5"#,
                then,
                None,
            ),
            (r#","_timestamp_relayed":5"#, NOW, None),
        ] {
            let record = format!("{{\"_org_id\":\"acme\",\r\"_source\":\"web\"{fields} }}");
            let (_, sent) = route(&record).expect("routed");
            assert!(!sent.contains(&b'\r'), "{record:?} is not on one line");
            let sent: Value = serde_json::from_slice(&sent).expect("JSON");
            assert_eq!(sent["_timestamp_received"], received, "{record}");
            assert_eq!(sent["_timestamp_relayed"], NOW, "{record}");
            let kept = sent.get(header::RECEIVED_ORIGINAL);
            assert_eq!(kept, original.as_ref(), "{record}");
        }
    }
}
