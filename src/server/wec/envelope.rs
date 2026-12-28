// Project:   dfe-receiver
// File:      src/server/wec/envelope.rs
// Purpose:   Read the SOAP messages a Windows host sends
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The SOAP reader.
//!
//! A message is decoded to UTF-8, then read with grippo's path reader, which
//! refuses a DOCTYPE and hands back an event's bytes as the host wrote them.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt::{self, Display, Formatter};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use jiff::SignedDuration;
pub use scalo::grippo::xml::Slots;
use scalo::grippo::xml::{
    Envelopes, Namespaces, Paths, Raw, RecordSpec, Slot, Values, XmlConfig, XmlKind, XmlPath,
    XmlRecords, to_json,
};
use serde_json::Value;
use thiserror::Error;

/// SOAP 1.2, whose prefix is `s` in every message.
pub(super) const SOAP: &str = "http://www.w3.org/2003/05/soap-envelope";
pub(super) const ADDRESSING: &str = "http://schemas.xmlsoap.org/ws/2004/08/addressing";
pub(super) const EVENTING: &str = "http://schemas.xmlsoap.org/ws/2004/08/eventing";
pub(super) const ENUMERATION: &str = "http://schemas.xmlsoap.org/ws/2004/09/enumeration";
pub(super) const WSMAN: &str = "http://schemas.dmtf.org/wbem/wsman/1/wsman.xsd";
pub(super) const MACHINE_ID: &str = "http://schemas.microsoft.com/wbem/wsman/1/machineid";
pub(super) const SUBSCRIPTION: &str = "http://schemas.microsoft.com/wbem/wsman/1/subscription";
pub(super) const IDENTITY: &str = "http://schemas.dmtf.org/wbem/wsman/identity/1/wsmanidentity.xsd";
/// MS-WSMV 2.2.1 spells the Identify namespace this way.
const IDENTITY_AS_WSMV: &str = "http://schemas.dmtf.org/wbem/wsman/identify/1/wsmanidentity.xsd";
/// Windows' own header extensions.
const WSMAN_MS: &str = "http://schemas.microsoft.com/wbem/wsman/1/wsman.xsd";

/// The start of every WS-Management action and constant.
pub(super) const WSMAN_BASE: &str = "http://schemas.dmtf.org/wbem/wsman/1/wsman";

/// The header blocks this listener acts on or can leave alone. Any other
/// marked `mustUnderstand` gets that fault.
const UNDERSTOOD: &[(&str, &[&str])] = &[
    (
        ADDRESSING,
        &[
            "To",
            "Action",
            "MessageID",
            "ReplyTo",
            "FaultTo",
            "From",
            "RelatesTo",
        ],
    ),
    (
        WSMAN,
        &[
            "ResourceURI",
            "MaxEnvelopeSize",
            "OperationTimeout",
            "Locale",
            "AckRequested",
            "Bookmark",
        ],
    ),
    (EVENTING, &["Identifier"]),
    (MACHINE_ID, &["MachineID"]),
    (
        WSMAN_MS,
        &[
            "DataLocale",
            "SessionId",
            "OperationID",
            "SequenceId",
            "ActivityId",
        ],
    ),
];

/// Why a message can't be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum EnvelopeError {
    /// A charset other than UTF-8 and UTF-16.
    #[error("the body is in neither UTF-8 nor UTF-16")]
    Charset,
    /// Not a SOAP 1.2 envelope, cut short, or XML the reader refuses.
    #[error("the body isn't a SOAP 1.2 envelope")]
    Malformed,
}

/// The charsets a host sends. A reply goes back in the request's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Charset {
    /// UTF-8.
    #[default]
    Utf8,
    /// UTF-16, either byte order.
    Utf16,
}

/// A body as UTF-8.
#[derive(Debug)]
pub struct Decoded<'a> {
    /// The text, every character one XML allows.
    pub text: Cow<'a, str>,
    /// What it came in.
    pub charset: Charset,
    /// Characters replaced with U+FFFD: a broken code unit, or a control
    /// character XML forbids, written as itself or as a reference.
    pub replaced: usize,
}

/// The charset `content_type` names, `None` when it names none.
fn named_charset(content_type: &str) -> Option<&str> {
    content_type.split(';').skip(1).find_map(|parameter| {
        let (name, value) = parameter.split_once('=')?;
        name.trim()
            .eq_ignore_ascii_case("charset")
            .then(|| value.trim().trim_matches('"'))
    })
}

/// Whether XML 1.0 allows `c` in a document.
const fn allowed(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | ' '..='\u{FFFD}' | '\u{10000}'..)
}

/// Decode `body` by its byte order mark, else by what `content_type` names,
/// else as UTF-8.
///
/// # Errors
///
/// [`EnvelopeError::Charset`] for any other charset.
pub fn decode<'a>(
    body: &'a [u8],
    content_type: Option<&str>,
) -> Result<Decoded<'a>, EnvelopeError> {
    let (rest, big_endian) = match body {
        [0xFF, 0xFE, rest @ ..] => (rest, Some(false)),
        [0xFE, 0xFF, rest @ ..] => (rest, Some(true)),
        [0xEF, 0xBB, 0xBF, rest @ ..] => (rest, None),
        rest => match content_type.and_then(named_charset) {
            None => (rest, None),
            Some(name) if name.eq_ignore_ascii_case("utf-8") => (rest, None),
            Some(name) if name.eq_ignore_ascii_case("utf-16le") => (rest, Some(false)),
            Some(name) if name.eq_ignore_ascii_case("utf-16be") => (rest, Some(true)),
            // An envelope starts with `<`, so its zero byte gives the order.
            Some(name) if name.eq_ignore_ascii_case("utf-16") => {
                (rest, Some(rest.first() == Some(&0)))
            }
            Some(_) => return Err(EnvelopeError::Charset),
        },
    };
    let mut decoded = match big_endian {
        Some(big_endian) => from_utf16(rest, big_endian),
        None => from_utf8(rest),
    };
    let (text, references) = without_forbidden_references(decoded.text);
    decoded.text = text;
    decoded.replaced += references;
    Ok(decoded)
}

fn from_utf8(body: &[u8]) -> Decoded<'_> {
    let text = String::from_utf8_lossy(body);
    let broken = match &text {
        Cow::Borrowed(_) => 0,
        Cow::Owned(text) => text.matches(char::REPLACEMENT_CHARACTER).count(),
    };
    let forbidden = text.chars().filter(|&c| !allowed(c)).count();
    let text = if forbidden == 0 {
        text
    } else {
        Cow::Owned(text.chars().map(allowed_or_replaced).collect())
    };
    Decoded {
        text,
        charset: Charset::Utf8,
        replaced: broken + forbidden,
    }
}

fn from_utf16(body: &[u8], big_endian: bool) -> Decoded<'static> {
    let (units, odd) = body.as_chunks::<2>();
    let units = units.iter().map(|&unit| {
        if big_endian {
            u16::from_be_bytes(unit)
        } else {
            u16::from_le_bytes(unit)
        }
    });
    let mut replaced = usize::from(!odd.is_empty());
    let mut text = String::with_capacity(body.len() / 2);
    for unit in char::decode_utf16(units) {
        let c = unit.ok().filter(|&c| allowed(c));
        replaced += usize::from(c.is_none());
        text.push(c.unwrap_or(char::REPLACEMENT_CHARACTER));
    }
    Decoded {
        text: Cow::Owned(text),
        charset: Charset::Utf16,
        replaced,
    }
}

/// `text` with U+FFFD for each character reference XML forbids, and how many.
/// One would stop the reader, and take the batch with it.
fn without_forbidden_references(text: Cow<'_, str>) -> (Cow<'_, str>, usize) {
    let mut kept = 0;
    let mut out = String::new();
    let mut replaced = 0;
    // Where the last CDATA section found ends, or the last reference began.
    let mut past = 0;
    for (at, _) in text.match_indices("&#") {
        while let Some(open) = text.get(past..at).and_then(|own| own.find("<![CDATA[")) {
            let rest = text.get(past + open..).unwrap_or_default();
            past += open + rest.find("]]>").unwrap_or(rest.len());
        }
        let (Some(before), Some(after)) = (text.get(kept..at), text.get(at + 2..)) else {
            continue;
        };
        if at < past {
            continue;
        }
        past = at;
        let (digits, radix) = after.strip_prefix('x').map_or((after, 10), |hex| (hex, 16));
        let end = digits.find(|c: char| !c.is_digit(radix));
        let named = end.and_then(|end| digits.split_at_checked(end));
        let named = named.filter(|(code, rest)| !code.is_empty() && rest.starts_with(';'));
        let code = named.and_then(|(code, _)| u32::from_str_radix(code, radix).ok());
        if code.and_then(char::from_u32).is_some_and(allowed) {
            continue;
        }
        out.push_str(before);
        out.push(char::REPLACEMENT_CHARACTER);
        // One with no code or no end loses its first two characters alone.
        kept = named.map_or(at + 2, |(_, rest)| text.len() - rest.len() + 1);
        replaced += 1;
    }
    if replaced == 0 {
        return (text, 0);
    }
    out.push_str(text.get(kept..).unwrap_or_default());
    (Cow::Owned(out), replaced)
}

const fn allowed_or_replaced(c: char) -> char {
    if allowed(c) {
        c
    } else {
        char::REPLACEMENT_CHARACTER
    }
}

/// One message from a host.
#[derive(Debug)]
pub struct Envelope<'a> {
    /// `a:MessageID`, which the answer relates to.
    pub message_id: Option<Cow<'a, str>>,
    /// `a:Action`, empty when there is none.
    pub action: Cow<'a, str>,
    /// `a:To`, the URL the host dialled.
    pub to: Option<Cow<'a, str>>,
    /// `m:MachineID`, the host's own claim.
    pub machine_id: Option<Cow<'a, str>>,
    /// `e:Identifier`, the subscription version a delivery belongs to.
    pub identifier: Option<Cow<'a, str>>,
    /// `w:MaxEnvelopeSize`, the largest answer the host takes.
    pub max_envelope: Option<usize>,
    /// The content of `w:Bookmark`, as it came.
    pub bookmark: Option<&'a str>,
    /// `w:OperationTimeout`, how long the host waits for the answer.
    pub timeout: Option<Duration>,
    /// `a:RelatesTo`, the message of ours a fault answers.
    pub relates_to: Option<Cow<'a, str>>,
    /// The first header block marked `mustUnderstand` that we don't.
    pub not_understood: Option<String>,
    /// What it asks or brings.
    pub message: Message<'a>,
}

/// What a message is for.
#[derive(Debug)]
pub enum Message<'a> {
    /// Which protocol we speak.
    Identify,
    /// Which subscriptions the host has.
    Enumerate {
        /// Whether the reply may hold the items.
        optimize: bool,
        /// The most items the host takes in one reply, 1 when it names none
        /// (DSP0226 R8.2.3-3).
        max_elements: usize,
    },
    /// A batch of events.
    Events(Events<'a>),
    /// Nothing to send.
    Heartbeat,
    /// Events the host dropped, with no batch, as [`Event::Dropped`].
    Dropped(Option<u64>),
    /// The host has ended a subscription.
    SubscriptionEnd(Option<Cow<'a, str>>),
    /// The host refuses something we sent.
    Fault {
        /// The subcode, prefix and all.
        subcode: Option<Cow<'a, str>>,
        /// The reason's text.
        reason: Option<Cow<'a, str>>,
    },
    /// An action we don't serve.
    Unknown,
}

const PREFIXES: &[(&str, &str)] = &[
    ("s", SOAP),
    ("a", ADDRESSING),
    ("e", EVENTING),
    ("n", ENUMERATION),
    ("w", WSMAN),
    ("m", MACHINE_ID),
    ("i", IDENTITY),
    ("j", IDENTITY_AS_WSMV),
];

/// The paths read from every envelope. The consts below are their places.
const ENVELOPE_PATHS: [&str; 24] = [
    "s:Envelope.s:Header",
    "s:Envelope.s:Header.a:Action",
    "s:Envelope.s:Header.a:MessageID",
    "s:Envelope.s:Header.a:To",
    "s:Envelope.s:Header.a:RelatesTo",
    "s:Envelope.s:Header.m:MachineID",
    "s:Envelope.s:Header.e:Identifier",
    "s:Envelope.s:Header.w:MaxEnvelopeSize",
    "s:Envelope.s:Header.w:Bookmark",
    "s:Envelope.s:Header.w:OperationTimeout",
    "s:Envelope.s:Body",
    "s:Envelope.s:Body.i:Identify",
    "s:Envelope.s:Body.j:Identify",
    "s:Envelope.s:Body.n:Enumerate",
    "s:Envelope.s:Body.n:Enumerate.w:OptimizeEnumeration",
    "s:Envelope.s:Body.n:Enumerate.w:MaxElements",
    "s:Envelope.s:Body.w:Events",
    "s:Envelope.s:Body.w:DroppedEvents",
    "s:Envelope.s:Body.e:SubscriptionEnd.e:Status",
    "s:Envelope.s:Body.s:Fault",
    "s:Envelope.s:Body.s:Fault.s:Code.s:Subcode.s:Value",
    "s:Envelope.s:Body.s:Fault.s:Reason.s:Text",
    "s:Envelope.s:Body.e:SubscriptionEnd",
    "s:Envelope",
];
const HEADER: usize = 0;
const ACTION: usize = 1;
const MESSAGE_ID: usize = 2;
const TO: usize = 3;
const RELATES_TO: usize = 4;
const MACHINE: usize = 5;
const IDENTIFIER: usize = 6;
const MAX_ENVELOPE: usize = 7;
const BOOKMARK: usize = 8;
const TIMEOUT: usize = 9;
const BODY: usize = 10;
const IDENTIFY: usize = 11;
const IDENTIFY_AS_WSMV: usize = 12;
const ENUMERATE: usize = 13;
const OPTIMIZE: usize = 14;
const MAX_ELEMENTS: usize = 15;
const EVENTS: usize = 16;
const DROPPED: usize = 17;
const END_STATUS: usize = 18;
const FAULT: usize = 19;
const FAULT_SUBCODE: usize = 20;
const FAULT_REASON: usize = 21;
const SUBSCRIPTION_END: usize = 22;
const ENVELOPE: usize = 23;

/// `paths` compiled. A path that didn't parse would shift every place after
/// it, which the length test in this file catches.
fn compile(paths: &[&str]) -> Paths {
    Paths::new(
        paths
            .iter()
            .filter_map(|path| XmlPath::parse_prefixed(path, PREFIXES).ok()),
    )
    .checking_names()
}

static ENVELOPE_READER: LazyLock<Paths> = LazyLock::new(|| compile(&ENVELOPE_PATHS));

/// What the readers below may hold of a header or a bookmark. A bookmark with a
/// thousand logs takes half of it.
const LARGEST_RECORD: usize = 512 * 1024;
/// The longest tag in a header, with the text after it. A real one takes 200 bytes.
const LONGEST_TAG: usize = 4096;

/// The header blocks as one JSON object, `{namespace}name` for each key.
static HEADER_READER: LazyLock<Arc<XmlConfig>> = LazyLock::new(|| {
    let mut config = XmlConfig::default();
    config.record = RecordSpec::try_from("/Envelope/Header".to_owned()).unwrap_or_default();
    config.namespaces = Namespaces::Expand;
    config.dialects = Envelopes::Off;
    config.meta_key = None;
    config.limits.max_attributes = 16;
    config.limits.max_record_bytes = LARGEST_RECORD;
    Arc::new(config)
});

fn found<'a>(values: &Values<'_, 'a>, at: usize) -> Option<Raw<'a>> {
    values.get(at).and_then(Slot::found)
}

fn string<'a>(values: &Values<'_, 'a>, at: usize) -> Option<Cow<'a, str>> {
    found(values, at).and_then(Raw::to_str).map(trimmed)
}

fn trimmed(text: Cow<'_, str>) -> Cow<'_, str> {
    match text {
        Cow::Borrowed(text) => Cow::Borrowed(text.trim()),
        Cow::Owned(text) => Cow::Owned(text.trim().to_owned()),
    }
}

fn number<N: std::str::FromStr>(values: &Values<'_, '_>, at: usize) -> Option<N> {
    string(values, at)?.parse().ok()
}

/// Read one message.
///
/// # Errors
///
/// [`EnvelopeError::Malformed`] for anything but one whole SOAP 1.2 envelope.
pub fn read(text: &str) -> Result<Envelope<'_>, EnvelopeError> {
    let mut slots = Slots::new();
    let values = ENVELOPE_READER.read_with(text.as_bytes(), &mut slots);
    // Found only once `</s:Envelope>` was read, so a cut body stops here.
    if found(&values, ENVELOPE).is_none() || found(&values, BODY).is_none() {
        return Err(EnvelopeError::Malformed);
    }
    let action = string(&values, ACTION).unwrap_or_default();
    let has = |at| found(&values, at).is_some();
    let message = if has(FAULT) {
        Message::Fault {
            subcode: string(&values, FAULT_SUBCODE),
            reason: string(&values, FAULT_REASON),
        }
    } else if has(IDENTIFY) || has(IDENTIFY_AS_WSMV) {
        Message::Identify
    } else if has(ENUMERATE) && action.strip_prefix(ENUMERATION) == Some("/Enumerate") {
        Message::Enumerate {
            optimize: has(OPTIMIZE),
            max_elements: number(&values, MAX_ELEMENTS).unwrap_or(1),
        }
    } else if action.strip_prefix(EVENTING) == Some("/SubscriptionEnd") && has(SUBSCRIPTION_END) {
        Message::SubscriptionEnd(string(&values, END_STATUS))
    } else {
        match action.strip_prefix(WSMAN_BASE) {
            Some("/Events") => match found(&values, EVENTS) {
                Some(events) => Message::Events(Events::new(events.text())),
                None => return Err(EnvelopeError::Malformed),
            },
            Some("/Heartbeat") => Message::Heartbeat,
            Some("/DroppedEvents") => Message::Dropped(number(&values, DROPPED)),
            _ => Message::Unknown,
        }
    };
    Ok(Envelope {
        message_id: string(&values, MESSAGE_ID),
        to: string(&values, TO),
        machine_id: string(&values, MACHINE),
        identifier: string(&values, IDENTIFIER),
        max_envelope: number(&values, MAX_ENVELOPE),
        bookmark: found(&values, BOOKMARK).map(|raw| raw.text().trim()),
        timeout: number::<SignedDuration>(&values, TIMEOUT)
            .and_then(|timeout| timeout.try_into().ok()),
        relates_to: string(&values, RELATES_TO),
        not_understood: match found(&values, HEADER) {
            Some(header) if header.kind() == XmlKind::Element => {
                not_understood(text, header.span().end)?
            }
            _ => None,
        },
        action,
        message,
    })
}

/// The first block of the header ending at `end` that we have to understand
/// and don't.
fn not_understood(text: &str, end: usize) -> Result<Option<String>, EnvelopeError> {
    let whole = past_close(text, end).and_then(|past| text.get(..past));
    // Each prefix used is written out as its namespace, so no namespace may be long.
    let whole = whole.filter(|own| own.split('<').all(|tag| tag.len() <= LONGEST_TAG));
    // grippo refuses a declaration that names UTF-16, which this text no longer is.
    let whole = whole
        .map(|text| match text.trim_start().strip_prefix("<?xml") {
            Some(rest) => rest.split_once("?>").map_or(text, |(_, rest)| rest),
            None => text,
        })
        .ok_or(EnvelopeError::Malformed)?;
    let mut records = Vec::with_capacity(1);
    XmlRecords::new(Arc::clone(&HEADER_READER))
        .feed(whole.as_bytes(), &mut records)
        .map_err(|_| EnvelopeError::Malformed)?;
    let Some(Ok(Value::Object(blocks))) = records.first().map(|json| serde_json::from_slice(json))
    else {
        return Err(EnvelopeError::Malformed);
    };
    let must = format!("@{{{SOAP}}}mustUnderstand");
    let marked = |block: &Value| {
        matches!(
            block.get(&must).and_then(Value::as_str).map(str::trim),
            Some("true" | "1")
        )
    };
    Ok(blocks.iter().find_map(|(name, block)| {
        let must = match block {
            Value::Array(blocks) => blocks.iter().any(marked),
            block => marked(block),
        };
        (must && !understood(name)).then(|| name.clone())
    }))
}

fn understood(name: &str) -> bool {
    let Some((space, local)) = name.strip_prefix('{').and_then(|name| name.split_once('}')) else {
        return false;
    };
    UNDERSTOOD
        .iter()
        .any(|(known, names)| *known == space && names.contains(&local))
}

/// The offset past the close tag at `at`, `at` itself for an element that
/// closed itself.
fn past_close(text: &str, at: usize) -> Option<usize> {
    let rest = text.get(at..)?;
    if !rest.starts_with("</") {
        return Some(at);
    }
    Some(at + rest.find('>')? + 1)
}

/// One entry of a batch.
#[derive(Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// An event's XML, as the host wrote it.
    Xml(Cow<'a, str>),
    /// The host dropped an event here. The number is how many it has dropped
    /// since the subscription began (DSP0226 10.9).
    Dropped(Option<u64>),
}

/// The entries of one batch, read as they are asked for.
#[derive(Debug, Clone)]
pub struct Events<'a> {
    rest: &'a str,
    slots: Slots,
}

const EVENT_CONTENT: usize = 0;
const EVENT_ACTION: usize = 1;

/// Local names, because the prefixes are bound outside the slice they read.
static EVENT_READER: LazyLock<Paths> = LazyLock::new(|| compile(&["Event", "Event@Action"]));
/// A real host sends this in CDATA, as it does an event.
static DROPPED_READER: LazyLock<Paths> = LazyLock::new(|| compile(&["DroppedEvents"]));

impl<'a> Events<'a> {
    fn new(rest: &'a str) -> Self {
        Self {
            rest: rest.trim(),
            slots: Slots::new(),
        }
    }
}

impl<'a> Iterator for Events<'a> {
    type Item = Result<Event<'a>, EnvelopeError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let read = self.read();
        if read.is_none() {
            self.rest = "";
        }
        Some(read.ok_or(EnvelopeError::Malformed))
    }
}

impl<'a> Events<'a> {
    fn read(&mut self) -> Option<Event<'a>> {
        let values = EVENT_READER.read_with(self.rest.as_bytes(), &mut self.slots);
        let content = found(&values, EVENT_CONTENT)?;
        let dropped = string(&values, EVENT_ACTION)
            .is_some_and(|action| action.strip_prefix(WSMAN_BASE) == Some("/DroppedEvents"));
        let event = if dropped {
            let text = event_text(content);
            let mut slots = Slots::new();
            let values = DROPPED_READER.read_with(text.as_bytes(), &mut slots);
            Event::Dropped(number(&values, 0))
        } else {
            Event::Xml(event_text(content))
        };
        let past = past_close(self.rest, content.span().end)?;
        self.rest = self.rest.get(past..)?.trim_start();
        Some(event)
    }
}

/// An event's XML out of the element that carries it: CDATA sections joined,
/// a child element as its bytes are, and escaped text decoded.
fn event_text(content: Raw<'_>) -> Cow<'_, str> {
    let text = content.text().trim();
    if content.kind() == XmlKind::Element {
        return Cow::Borrowed(text);
    }
    match sections(text) {
        Some(joined) => joined,
        None => content.to_str().map(trimmed).unwrap_or_default(),
    }
}

/// The CDATA sections `text` consists of, joined, `None` when it holds
/// anything else. grippo's own join reads `\r\n` as `\n`, and a stored event
/// keeps its bytes.
fn sections(text: &str) -> Option<Cow<'_, str>> {
    let mut rest = text;
    let mut joined: Option<Cow<'_, str>> = None;
    while !rest.is_empty() {
        let (section, after) = rest.strip_prefix("<![CDATA[")?.split_once("]]>")?;
        joined = Some(match joined {
            None => Cow::Borrowed(section),
            Some(before) => Cow::Owned(before.into_owned() + section),
        });
        rest = after;
    }
    joined
}

/// The parts of an event's `System` element our sources route on.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct System<'a> {
    /// `Computer`.
    pub computer: Cow<'a, str>,
    /// `Channel`.
    pub channel: Cow<'a, str>,
    /// `Provider/@Name`.
    pub provider: Cow<'a, str>,
    /// `EventID`.
    pub event_id: Cow<'a, str>,
    /// `EventRecordID`.
    pub record_id: Cow<'a, str>,
    /// Whether `Computer` is there once and in plain characters, so that
    /// nobody who reads it another way gets another name.
    pub one_computer: bool,
}

static SYSTEM_READER: LazyLock<Paths> = LazyLock::new(|| {
    compile(&[
        "Event.System",
        "Event.System.Computer",
        "Event.System.Channel",
        "Event.System.Provider@Name",
        "Event.System.EventID",
        "Event.System.EventRecordID",
        "Event.System.Computer[1]",
    ])
});

impl<'a> System<'a> {
    /// The fields of `event`, read no further than `</System>`. `None` for an
    /// event with no `System` that can be read. `slots` is the reader's scratch.
    #[must_use]
    pub fn read(event: &'a str, slots: &mut Slots) -> Option<Self> {
        let values = SYSTEM_READER.read_with(event.as_bytes(), slots);
        found(&values, 0)?;
        let plain = found(&values, 1).is_some_and(|name| !name.text().contains(['&', '<']));
        let field = |at| string(&values, at).unwrap_or_default();
        Some(Self {
            computer: field(1),
            channel: field(2),
            provider: field(3),
            event_id: field(4),
            record_id: field(5),
            one_computer: plain && found(&values, 6).is_none(),
        })
    }
}

/// `text` with the characters XML gives a meaning escaped, for content and
/// for an attribute in double quotes.
pub(super) struct Escaped<'a>(pub(super) &'a str);

impl Display for Escaped<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for part in self.0.split_inclusive(['&', '<', '>', '"']) {
            let (plain, entity) = match part.as_bytes().last() {
                Some(b'&') => (part.trim_end_matches('&'), "&amp;"),
                Some(b'<') => (part.trim_end_matches('<'), "&lt;"),
                Some(b'>') => (part.trim_end_matches('>'), "&gt;"),
                Some(b'"') => (part.trim_end_matches('"'), "&quot;"),
                _ => (part, ""),
            };
            f.write_str(plain)?;
            f.write_str(entity)?;
        }
        Ok(())
    }
}

/// The place a bookmark gives in each log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bookmark {
    /// Each log's place, by its name: in lower case in what a host sent, and as
    /// the query spells it in what it gets back.
    pub logs: BTreeMap<String, Place>,
}

/// One log's place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Place {
    /// A record number.
    pub record: u64,
    /// Whether `record` has been read. Without it, it's the next to read.
    pub is_current: bool,
}

static BOOKMARK_READER: LazyLock<XmlConfig> = LazyLock::new(|| {
    let mut config = XmlConfig::default();
    config.dialects = Envelopes::Off;
    config.meta_key = None;
    config.limits.max_attributes = 4;
    config.limits.max_record_bytes = LARGEST_RECORD;
    config
});

impl Bookmark {
    /// What `xml` says, when it is one `BookmarkList` as MS-EVEN6 2.2.14
    /// defines it, with each log in it once.
    #[must_use]
    pub fn parse(xml: &str) -> Option<Self> {
        let xml = xml.trim();
        // The JSON below has no word of comments and processing instructions.
        let after = xml.strip_prefix("<BookmarkList")?;
        if !after.starts_with(['>', '/', ' ', '\t', '\r', '\n'])
            || xml.contains("<!")
            || xml.contains("<?")
        {
            return None;
        }
        let json = to_json(xml.as_bytes(), &BOOKMARK_READER).ok()?;
        let list: Value = serde_json::from_slice(&json).ok()?;
        let mut logs = BTreeMap::new();
        // An empty list comes back as a string.
        for (key, value) in list.as_object().into_iter().flatten() {
            match (key.as_str(), value) {
                ("Bookmark", Value::Array(places)) => {
                    for place in places {
                        let (channel, place) = Place::read(place)?;
                        match logs.entry(channel) {
                            Entry::Vacant(log) => log.insert(place),
                            Entry::Occupied(_) => return None,
                        };
                    }
                }
                ("@Direction", _) => {}
                _ => return None,
            }
        }
        Some(Self { logs })
    }
}

/// The `BookmarkList` a host takes back.
impl Display for Bookmark {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("<BookmarkList>")?;
        for (channel, place) in &self.logs {
            let current = if place.is_current {
                r#" IsCurrent="true""#
            } else {
                ""
            };
            write!(
                f,
                r#"<Bookmark Channel="{}" RecordId="{}"{current}/>"#,
                Escaped(channel),
                place.record
            )?;
        }
        f.write_str("</BookmarkList>")
    }
}

impl Place {
    fn read(place: &Value) -> Option<(String, Self)> {
        let place = place.as_object()?;
        let known = ["@Channel", "@RecordId", "@IsCurrent"];
        if place.keys().any(|key| !known.contains(&key.as_str())) {
            return None;
        }
        let read = Self {
            record: place.get("@RecordId")?.as_str()?.parse().ok()?,
            is_current: matches!(
                place.get("@IsCurrent").and_then(Value::as_str),
                Some("true" | "1")
            ),
        };
        let channel = place.get("@Channel")?.as_str()?;
        (!channel.contains(char::is_control)).then(|| (channel.to_lowercase(), read))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// An envelope with every prefix a host uses, `header` and `body` inside.
    fn envelope(header: &str, body: &str) -> String {
        format!(
            r#"<s:Envelope xmlns:s="{SOAP}" xmlns:a="{ADDRESSING}" xmlns:e="{EVENTING}" xmlns:n="{ENUMERATION}" xmlns:w="{WSMAN}" xmlns:m="{MACHINE_ID}" xmlns:p="{WSMAN_MS}"><s:Header>{header}</s:Header><s:Body>{body}</s:Body></s:Envelope>"#
        )
    }

    fn action(uri: &str) -> String {
        format!(r#"<a:Action s:mustUnderstand="true">{uri}</a:Action>"#)
    }

    fn utf16(text: &str, big_endian: bool, mark: bool) -> Vec<u8> {
        let units = mark
            .then_some(0xFEFF)
            .into_iter()
            .chain(text.encode_utf16());
        units
            .flat_map(|unit| {
                if big_endian {
                    unit.to_be_bytes()
                } else {
                    unit.to_le_bytes()
                }
            })
            .collect()
    }

    fn batch(events: &str) -> String {
        envelope(
            &action(&format!("{WSMAN_BASE}/Events")),
            &format!("<w:Events>{events}</w:Events>"),
        )
    }

    fn entries(text: &str) -> Result<Vec<Event<'_>>, EnvelopeError> {
        match read(text)?.message {
            Message::Events(events) => events.collect(),
            other => panic!("not a batch: {other:?}"),
        }
    }

    #[test]
    fn every_path_compiles() {
        assert_eq!(ENVELOPE_READER.len(), ENVELOPE_PATHS.len());
        let lens = [&EVENT_READER, &DROPPED_READER, &SYSTEM_READER].map(|own| own.len());
        assert_eq!(lens, [2, 1, 7]);
    }

    #[test]
    fn a_body_decodes_by_its_mark_then_its_content_type() {
        let text = "<a>\u{1F600}\u{e9}</a>";
        let soap = |charset: &str| format!("application/soap+xml;charset={charset}");
        let mut utf8_marked = b"\xEF\xBB\xBF".to_vec();
        utf8_marked.extend_from_slice(text.as_bytes());
        let mut lone = utf16("<a>", false, true);
        lone.extend_from_slice(&[0x00, 0xD8]);
        lone.extend_from_slice(&utf16("</a>\u{1}", false, false));
        lone.push(0);
        // (case, body, charset named, text and what it came in, characters replaced)
        type Want<'a> = Result<(&'a str, Charset, usize), EnvelopeError>;
        let cases: Vec<(&str, Vec<u8>, Option<String>, Want<'_>)> = vec![
            (
                "little endian with a mark, whatever the header says",
                utf16(text, false, true),
                Some(soap("UTF-8")),
                Ok((text, Charset::Utf16, 0)),
            ),
            (
                "big endian with a mark",
                utf16(text, true, true),
                None,
                Ok((text, Charset::Utf16, 0)),
            ),
            (
                "UTF-16 with no mark is little endian by its first byte",
                utf16(text, false, false),
                Some(soap("UTF-16")),
                Ok((text, Charset::Utf16, 0)),
            ),
            (
                "and big endian by its first byte",
                utf16(text, true, false),
                Some(soap("\"utf-16\"")),
                Ok((text, Charset::Utf16, 0)),
            ),
            (
                "UTF-8 with a mark",
                utf8_marked,
                None,
                Ok((text, Charset::Utf8, 0)),
            ),
            (
                "UTF-8 with no header",
                text.as_bytes().to_vec(),
                None,
                Ok((text, Charset::Utf8, 0)),
            ),
            (
                "a lone surrogate, a control character and half a unit",
                lone,
                None,
                Ok(("<a>\u{FFFD}</a>\u{FFFD}", Charset::Utf16, 3)),
            ),
            (
                "a broken byte and a control character in UTF-8",
                b"<a>\xFF\x00\t</a>".to_vec(),
                Some(soap("utf-8")),
                Ok(("<a>\u{FFFD}\u{FFFD}\t</a>", Charset::Utf8, 2)),
            ),
            (
                "references XML forbids, and ones it allows",
                b"<a>&#x1B;&#0;&#xD800;&#x110000;&#nope;&#10;&#x1F600;&amp;#1;</a>&#".to_vec(),
                None,
                Ok((
                    "<a>\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}nope;&#10;&#x1F600;&amp;#1;</a>\u{FFFD}",
                    Charset::Utf8,
                    6,
                )),
            ),
            (
                "references of any length, and CDATA, which holds none",
                b"&#x00000000000000000041;&#00000000000000000000;<![CDATA[&#0;]]>&#0;<![CDATA[&#0;"
                    .to_vec(),
                None,
                Ok((
                    "&#x00000000000000000041;\u{FFFD}<![CDATA[&#0;]]>\u{FFFD}<![CDATA[&#0;",
                    Charset::Utf8,
                    2,
                )),
            ),
            (
                "a charset we don't read",
                text.as_bytes().to_vec(),
                Some(soap("utf-7")),
                Err(EnvelopeError::Charset),
            ),
            ("nothing", vec![], None, Ok(("", Charset::Utf8, 0))),
        ];
        for (case, body, content_type, want) in cases {
            let got = decode(&body, content_type.as_deref());
            let got = got.as_ref().map(|d| (&*d.text, d.charset, d.replaced));
            assert_eq!(got, want.as_ref().map(|&w| w), "{case}");
        }
    }

    /// The bytes of an event come out as they went in, CDATA or inline, and a
    /// bad entry ends the batch.
    #[test]
    fn raw_event_bytes_come_out_of_a_batch() {
        const EVENT: &str = "<Event xmlns='http://schemas.microsoft.com/win/2004/08/events/event'><System><Provider Name='x'/></System>\r\n<EventData><Data Name=\"a\">1 &lt; 2 &#13; <!-- kept --></Data></EventData></Event>";
        let wrap = |body: &str| format!(r#"<w:Event Action="{WSMAN_BASE}/Event">{body}</w:Event>"#);
        let xml = |text: &'static str| Event::Xml(Cow::Borrowed(text));
        let dropped = |body: &str| {
            format!(r#"<w:Event Action="{WSMAN_BASE}/DroppedEvents">{body}</w:Event>"#)
        };
        type Want = Result<Vec<Event<'static>>, EnvelopeError>;
        let cases: Vec<(&str, String, Want)> = vec![
            ("none", String::new(), Ok(vec![])),
            (
                "CDATA",
                wrap(&format!("<![CDATA[{EVENT}]]>")),
                Ok(vec![xml(EVENT)]),
            ),
            ("inline", wrap(EVENT), Ok(vec![xml(EVENT)])),
            (
                "both, with white space around them",
                format!(
                    "\r\n  {}\n{}\t",
                    wrap(&format!("\n<![CDATA[{EVENT}]]>\n")),
                    wrap(&format!("\n{EVENT}\n"))
                ),
                Ok(vec![xml(EVENT), xml(EVENT)]),
            ),
            (
                "`]]>` split over two sections",
                wrap("<![CDATA[<Event>a]]]]><![CDATA[>b</Event>]]>"),
                Ok(vec![xml("<Event>a]]>b</Event>")]),
            ),
            (
                "tags inside CDATA don't end the entry",
                wrap("<![CDATA[<Event></w:Event></w:Events></Event>]]>"),
                Ok(vec![xml("<Event></w:Event></w:Events></Event>")]),
            ),
            (
                "escaped text",
                wrap("&lt;Event&gt;&amp;amp;&lt;/Event&gt;"),
                Ok(vec![xml("<Event>&amp;</Event>")]),
            ),
            (
                "an empty entry and one that closes itself keep their place",
                format!("{}<w:Event/>{}", wrap(""), wrap(EVENT)),
                Ok(vec![xml(""), xml(""), xml(EVENT)]),
            ),
            (
                "events the host dropped",
                format!(
                    "{}{}{}",
                    dropped("<w:DroppedEvents Action='x'>7</w:DroppedEvents>"),
                    dropped("<w:DroppedEvents/>"),
                    wrap(EVENT)
                ),
                Ok(vec![
                    Event::Dropped(Some(7)),
                    Event::Dropped(None),
                    xml(EVENT),
                ]),
            ),
            (
                "something that isn't an entry",
                format!("{}<w:Other/>", wrap(EVENT)),
                Err(EnvelopeError::Malformed),
            ),
            (
                "loose text",
                format!("{}loose", wrap(EVENT)),
                Err(EnvelopeError::Malformed),
            ),
        ];
        for (case, events, want) in cases {
            assert_eq!(entries(&batch(&events)), want, "{case}");
        }
    }

    #[test]
    fn a_message_is_known_by_its_action_and_its_body() {
        let end = "<e:SubscriptionEnd><e:Status>http://x/SourceShuttingDown</e:Status></e:SubscriptionEnd>";
        let enumerate = action(&format!("{ENUMERATION}/Enumerate"));
        let fault = "<s:Fault><s:Code><s:Value>s:Sender</s:Value><s:Subcode><s:Value>w:InvalidBookmark</s:Value></s:Subcode></s:Code><s:Reason><s:Text xml:lang=\"en-US\">The bookmark &amp; more</s:Text></s:Reason></s:Fault>";
        // (case, envelope, what its Debug form starts with)
        let cases = [
            (
                "Identify as DSP0226 spells it",
                envelope("", &format!(r#"<i:Identify xmlns:i="{IDENTITY}"/>"#)),
                "Identify",
            ),
            (
                "Identify as MS-WSMV spells it",
                envelope(
                    "",
                    &format!(r#"<i:Identify xmlns:i="{IDENTITY_AS_WSMV}"/>"#),
                ),
                "Identify",
            ),
            (
                "Enumerate",
                envelope(
                    &enumerate,
                    "<n:Enumerate><w:OptimizeEnumeration/><w:MaxElements>32000</w:MaxElements></n:Enumerate>",
                ),
                "Enumerate { optimize: true, max_elements: 32000 }",
            ),
            (
                "Enumerate with nothing asked",
                envelope(&enumerate, "<n:Enumerate/>"),
                "Enumerate { optimize: false, max_elements: 1 }",
            ),
            ("Events", batch(""), "Events("),
            (
                "Heartbeat",
                envelope(&action(&format!("{WSMAN_BASE}/Heartbeat")), ""),
                "Heartbeat",
            ),
            (
                "DroppedEvents alone",
                envelope(
                    &action(&format!("{WSMAN_BASE}/DroppedEvents")),
                    "<w:DroppedEvents Action='x'> 3 </w:DroppedEvents>",
                ),
                "Dropped(Some(3))",
            ),
            (
                "SubscriptionEnd",
                envelope(&action(&format!("{EVENTING}/SubscriptionEnd")), end),
                "SubscriptionEnd(Some(\"http://x/SourceShuttingDown\"))",
            ),
            (
                "a fault, whatever its action",
                envelope(&action("x"), fault),
                "Fault { subcode: Some(\"w:InvalidBookmark\"), reason: Some(\"The bookmark & more\") }",
            ),
            (
                "an action we don't serve",
                envelope(
                    &action("http://schemas.xmlsoap.org/ws/2004/09/transfer/Get"),
                    "",
                ),
                "Unknown",
            ),
            ("no header at all", envelope("", ""), "Unknown"),
        ];
        for (case, text, want) in cases {
            let got = format!("{:?}", read(&text).unwrap().message);
            assert!(got.starts_with(want), "{case}: {got}");
        }
    }

    #[test]
    fn the_header_is_read_and_what_we_must_understand_is_checked() {
        let bookmark = r#"<BookmarkList><Bookmark Channel="Security" RecordId="91" IsCurrent="true"/></BookmarkList>"#;
        let text = envelope(
            &format!(
                r#"<a:To> https://wec.corp.acme.example:5986/x?a&amp;b </a:To><m:MachineID s:mustUnderstand="false">srv1.corp.acme.example</m:MachineID><a:ReplyTo><a:Address s:mustUnderstand="true">x</a:Address></a:ReplyTo>{}<w:MaxEnvelopeSize s:mustUnderstand="true">512000</w:MaxEnvelopeSize><a:MessageID>uuid:1</a:MessageID><a:RelatesTo>uuid:0</a:RelatesTo><e:Identifier>V</e:Identifier><w:Bookmark>{bookmark}</w:Bookmark><w:OperationTimeout>PT0.500S</w:OperationTimeout><w:AckRequested/><p:SessionId s:mustUnderstand="false">uuid:2</p:SessionId><p:OperationID s:mustUnderstand="1">uuid:3</p:OperationID>"#,
                action(&format!("{WSMAN_BASE}/Heartbeat")),
            ),
            "",
        );
        let marked = format!("<?xml version=\"1.0\" encoding=\"UTF-16\"?>{text}");
        let got = read(&marked).unwrap();
        assert_eq!(
            (
                got.to.as_deref(),
                got.machine_id.as_deref(),
                got.message_id.as_deref(),
                got.relates_to.as_deref(),
                got.identifier.as_deref(),
                got.max_envelope,
                got.bookmark,
                got.timeout,
                got.not_understood,
            ),
            (
                Some("https://wec.corp.acme.example:5986/x?a&b"),
                Some("srv1.corp.acme.example"),
                Some("uuid:1"),
                Some("uuid:0"),
                Some("V"),
                Some(512_000),
                Some(bookmark),
                Some(Duration::from_millis(500)),
                None,
            )
        );

        // (a header block, what we fault for)
        let transfer = format!("{{{WSMAN}}}FragmentTransfer");
        let cases = [
            (
                r#"<w:FragmentTransfer s:mustUnderstand="true">x</w:FragmentTransfer>"#,
                Some(transfer.as_str()),
            ),
            (
                r#"<w:FragmentTransfer s:mustUnderstand="1">x</w:FragmentTransfer>"#,
                Some(transfer.as_str()),
            ),
            (
                r#"<w:FragmentTransfer/><w:FragmentTransfer s:mustUnderstand="true"/>"#,
                Some(transfer.as_str()),
            ),
            (
                r#"<w:FragmentTransfer s:mustUnderstand="false">x</w:FragmentTransfer>"#,
                None,
            ),
            (r"<w:FragmentTransfer>x</w:FragmentTransfer>", None),
            (
                r#"<To xmlns="urn:other" s:mustUnderstand="true">x</To>"#,
                Some("{urn:other}To"),
            ),
            (r#"<Bare s:mustUnderstand="true"/>"#, Some("Bare")),
        ];
        for (block, want) in cases {
            let text = envelope(block, "");
            assert_eq!(
                read(&text).unwrap().not_understood.as_deref(),
                want,
                "{block}"
            );
        }
    }

    /// Far past what a real host sends, and no further.
    #[test]
    fn a_header_and_its_bookmark_have_an_end() {
        let attributes = |count: usize| {
            let all: Vec<_> = (0..count).map(|at| format!("a{at}=''")).collect();
            envelope(&format!("<w:Locale {}/>", all.join(" ")), "")
        };
        let to = |length: usize| envelope(&format!("<a:To>{}</a:To>", "x".repeat(length)), "");
        for (text, is_read) in [
            (attributes(16), true),
            (attributes(17), false),
            (to(LONGEST_TAG - 5), true),
            (to(LONGEST_TAG - 4), false),
        ] {
            assert_eq!(read(&text).is_ok(), is_read, "{} bytes", text.len());
        }
        let place = |at: usize| {
            format!(
                r#"<Bookmark Channel="Microsoft-Windows-Component-{at:04}/Operational" RecordId="{}" IsCurrent="true"/>"#,
                u64::MAX
            )
        };
        let list: Vec<_> = (0..1000).map(place).collect();
        let list = format!("<BookmarkList>{}</BookmarkList>", list.concat());
        let text = envelope(&format!("<w:Bookmark>{list}</w:Bookmark>"), "");
        let read = read(&text).unwrap().bookmark.and_then(Bookmark::parse);
        assert_eq!(read.map(|own| own.logs.len()), Some(1000));
        let more = "<Bookmark Channel='a' RecordId='1' x='' y='' z=''/>";
        assert_eq!(
            Bookmark::parse(&format!("<BookmarkList>{more}</BookmarkList>")),
            None
        );
    }

    #[test]
    fn what_is_not_a_whole_soap_envelope_is_refused() {
        let whole = batch("<w:Event>x</w:Event>");
        let cut: Vec<String> = [20, whole.len() / 2, whole.len() - 14, whole.len() - 1]
            .iter()
            .map(|&at| whole[..at].to_owned())
            .collect();
        let mut cases = vec![
            String::new(),
            "not xml".to_owned(),
            "<Envelope/>".to_owned(),
            whole.replace(SOAP, "http://schemas.xmlsoap.org/soap/envelope/"),
            format!("<!DOCTYPE x [<!ENTITY e \"boom\">]>{whole}"),
            format!(r#"<s:Envelope xmlns:s="{SOAP}"><s:Header/></s:Envelope>"#),
            envelope(&action(&format!("{WSMAN_BASE}/Events")), ""),
            envelope(r#"<a:To s:mustUnderstand="true">&nope;</a:To>"#, ""),
            format!("{}{}", "<a>".repeat(100_000), "</a>".repeat(100_000)),
            envelope(&format!("{}{}", "<a>".repeat(200), "</a>".repeat(200)), ""),
        ];
        cases.extend(cut);
        for case in cases {
            let shown: String = case.chars().take(120).collect();
            assert_eq!(
                read(&case).map(|e| e.action.into_owned()),
                Err(EnvelopeError::Malformed),
                "{shown}"
            );
        }
    }

    #[test]
    fn system_fields_come_from_the_events_own_system_element() {
        let system = "<System><Provider Name='Microsoft-Windows-Security-Auditing' Guid='{0}'/><EventID Qualifiers='0'>4688</EventID><EventRecordID>91</EventRecordID><Channel>Security</Channel><Computer>srv1.corp.acme.example</Computer></System>";
        let fake = "<EventData><Data><System><Channel>Fake</Channel><Computer>dc1</Computer></System></Data></EventData>";
        let real = System {
            computer: "srv1.corp.acme.example".into(),
            channel: "Security".into(),
            provider: "Microsoft-Windows-Security-Auditing".into(),
            event_id: "4688".into(),
            record_id: "91".into(),
            one_computer: true,
        };
        // (case, event, its fields)
        let cases = [
            (
                "a fake one after the real one",
                format!("<Event xmlns='x'>{system}{fake}</Event>"),
                Some(real),
            ),
            ("a fake one alone", format!("<Event>{fake}</Event>"), None),
            (
                "fields that are missing stay empty",
                "<Event><System><Channel>Application</Channel></System></Event>".to_owned(),
                Some(System {
                    channel: "Application".into(),
                    ..System::default()
                }),
            ),
            (
                "an event cut after its System",
                "<Event><System><EventID>1</EventID></System><EventData><Da".to_owned(),
                Some(System {
                    event_id: "1".into(),
                    ..System::default()
                }),
            ),
            (
                "an event cut inside it",
                format!("<Event>{}", &system[..90]),
                None,
            ),
            ("no XML", "text".to_owned(), None),
            ("nothing", String::new(), None),
        ];
        for (case, event, want) in cases {
            assert_eq!(System::read(&event, &mut Slots::new()), want, "{case}");
        }

        // (what stands for the Computer element, whether it can be taken as one)
        let cases = [
            ("<Computer>srv1</Computer>", true),
            ("<Computer >srv1</Computer >", true),
            ("<Computer>srv1</Computer><Computer>dc1</Computer>", false),
            ("<Computer>srv&#49;</Computer>", false),
            ("<Computer><![CDATA[srv1]]></Computer>", false),
            ("<Computer><x>srv1</x></Computer>", false),
            // No host has an empty name.
            ("<Computer/>", true),
            ("", false),
        ];
        for (computer, want) in cases {
            let event = format!("<Event><System><EventID>1</EventID>{computer}</System></Event>");
            let system = System::read(&event, &mut Slots::new()).unwrap();
            assert_eq!(system.one_computer, want, "{computer}");
        }
    }

    #[test]
    fn a_bookmark_is_a_bookmark_list_and_nothing_else() {
        let place =
            |channel: &str, record, is_current| (channel.to_owned(), Place { record, is_current });
        // (a bookmark, its places)
        let cases = [
            ("<BookmarkList/>", Some(vec![])),
            ("<BookmarkList></BookmarkList>", Some(vec![])),
            (
                "<BookmarkList>\r\n  <Bookmark Channel='Security' RecordId='91' IsCurrent='true'/>\r\n  <Bookmark Channel='A &amp; B' RecordId='0'/>\r\n</BookmarkList>",
                Some(vec![place("security", 91, true), place("a & b", 0, false)]),
            ),
            (
                "<BookmarkList Direction='backward'><Bookmark Channel='a' RecordId='1' IsCurrent='false'></Bookmark></BookmarkList>",
                Some(vec![place("a", 1, false)]),
            ),
            ("", None),
            (
                "http://schemas.dmtf.org/wbem/wsman/1/wsman/bookmark/earliest",
                None,
            ),
            ("<Bookmarks/>", None),
            (
                "<BookmarkList><Bookmark Channel='a' RecordId='1'/><Bookmark Channel='A' RecordId='2'/></BookmarkList>",
                None,
            ),
            (
                "<BookmarkList><Bookmark Channel='a&#9;b' RecordId='1'/></BookmarkList>",
                None,
            ),
            (
                "<BookmarkListOld><Bookmark Channel='a' RecordId='1'/></BookmarkListOld>",
                None,
            ),
            ("<BookmarkList/><Other/>", None),
            ("<BookmarkList/></w:Bookmark><w:SendBookmarks/>", None),
            ("<BookmarkList><Bookmark Channel='a' RecordId='1'/>", None),
            ("<BookmarkList>text</BookmarkList>", None),
            ("<BookmarkList><!-- x --></BookmarkList>", None),
            ("<BookmarkList><Other/></BookmarkList>", None),
            (
                "<BookmarkList><Bookmark RecordId='1'/></BookmarkList>",
                None,
            ),
            ("<BookmarkList><Bookmark Channel='a'/></BookmarkList>", None),
            (
                "<BookmarkList><Bookmark Channel='a' RecordId='-1'/></BookmarkList>",
                None,
            ),
            (
                "<BookmarkList><Bookmark Channel='a' RecordId='1'><x/></Bookmark></BookmarkList>",
                None,
            ),
            (
                "<BookmarkList><Bookmark Channel='a' RecordId='1' Other='x'/></BookmarkList>",
                None,
            ),
        ];
        for (xml, want) in cases {
            let got = Bookmark::parse(xml);
            let want = want.map(|logs| Bookmark {
                logs: logs.into_iter().collect(),
            });
            assert_eq!(got, want, "{xml}");
            if let Some(got) = got {
                assert_eq!(Bookmark::parse(&got.to_string()), want, "{got}");
            }
        }
        let list = r#"<BookmarkList><Bookmark Channel="a &amp; &quot;b&quot;" RecordId="0"/><Bookmark Channel="security" RecordId="91" IsCurrent="true"/></BookmarkList>"#;
        assert_eq!(Bookmark::parse(list).unwrap().to_string(), list);
    }

    /// What a Server 2025 host sent, one body of each kind for each way to
    /// sign in.
    #[test]
    fn a_real_hosts_messages_are_read_whole() {
        macro_rules! sent {
            ($name:literal) => {
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/wec/",
                    $name,
                    ".request.bin"
                ))
            };
        }
        let cases: [(&str, &[u8]); 8] = [
            ("Enumerate", sent!("certificate/enumerate")),
            ("Enumerate", sent!("kerberos/enumerate")),
            ("Events", sent!("certificate/events")),
            ("Events", sent!("kerberos/events")),
            ("Heartbeat", sent!("certificate/heartbeat")),
            ("Heartbeat", sent!("kerberos/heartbeat")),
            ("SubscriptionEnd", sent!("certificate/subscription-end")),
            ("SubscriptionEnd", sent!("kerberos/subscription-end")),
        ];
        for (action, sent) in cases {
            let decoded = decode(sent, Some("application/soap+xml;charset=UTF-16")).unwrap();
            assert_eq!((decoded.charset, decoded.replaced), (Charset::Utf16, 0));
            let read = read(&decoded.text).unwrap();
            assert!(read.action.ends_with(action), "{}", read.action);
            assert_eq!(read.not_understood, None, "{action}");
            assert_eq!(read.machine_id.as_deref(), Some("srv1.corp.acme.example"));
            assert_eq!(read.max_envelope, Some(512_000));
            assert_eq!(read.identifier.is_some(), action != "Enumerate");
            let wait = if action == "SubscriptionEnd" {
                Duration::from_millis(500)
            } else {
                Duration::from_mins(1)
            };
            assert_eq!(read.timeout, Some(wait), "{action}");
            match read.message {
                Message::Enumerate {
                    optimize,
                    max_elements,
                } => assert_eq!((optimize, max_elements), (true, 32_000)),
                Message::Events(events) => {
                    let bookmark = read.bookmark.and_then(Bookmark::parse).unwrap();
                    let events: Vec<_> = events.collect::<Result<_, _>>().unwrap();
                    assert_eq!(events.len(), 5);
                    for (at, event) in events.iter().enumerate() {
                        let Event::Xml(xml) = event else {
                            panic!("{event:?}")
                        };
                        assert!(xml.starts_with("<Event ") && xml.ends_with("</Event>"));
                        let system = System::read(xml, &mut Slots::new()).unwrap();
                        assert_eq!(system.computer, "srv1.corp.acme.example");
                        assert_eq!(system.record_id, (at + 1).to_string());
                        let place = bookmark.logs[&system.channel.to_lowercase()];
                        assert_eq!((place.record, place.is_current), (5, true));
                    }
                }
                Message::Heartbeat => {}
                Message::SubscriptionEnd(status) => {
                    let status = status.unwrap();
                    assert!(status.contains("/eventing/Source"), "{status}");
                }
                other => panic!("{other:?}"),
            }
        }
    }
}
