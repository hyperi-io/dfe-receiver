// Project:   dfe-receiver
// File:      src/server/wec/reply.rs
// Purpose:   Write the SOAP answers a Windows host gets
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Every answer and fault.
//!
//! Each value that came from a host or from config is escaped, apart from a
//! query, which is checked XML.

use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::StatusCode;

use super::envelope::{
    ADDRESSING, Bookmark, Charset, ENUMERATION, EVENTING, Escaped, IDENTITY, MACHINE_ID, SOAP,
    SUBSCRIPTION, WSMAN, WSMAN_BASE,
};

/// The most bytes in one message, the figure Windows' own collector uses.
pub const MAX_ENVELOPE: usize = 512_000;

/// The longest [`Offer::run`].
pub const MAX_RUN: usize = 16;

const ANONYMOUS: &str = "http://schemas.xmlsoap.org/ws/2004/08/addressing/role/anonymous";
/// A real host drops the subscription for the namespace MS-WSMV 2.2.4.1 gives.
const AUTHENTICATION: &str = "http://schemas.microsoft.com/wbem/wsman/1/authentication";
const POLICY: &str = "http://schemas.xmlsoap.org/ws/2002/12/policy";
const EVENT_LOG: &str = "http://schemas.microsoft.com/wbem/wsman/1/windows/EventLog";
const EVENT_QUERY: &str = "http://schemas.microsoft.com/win/2004/08/events/eventquery";
const SCHEMA_INSTANCE: &str = "http://www.w3.org/2001/XMLSchema-instance";

/// `bytes` as Windows writes a GUID.
#[must_use]
pub fn guid(bytes: [u8; 16]) -> String {
    let hex = data_encoding::HEXUPPER.encode(&bytes);
    let mut out = String::with_capacity(36);
    for (at, digit) in hex.chars().enumerate() {
        if matches!(at, 8 | 12 | 16 | 20) {
            out.push('-');
        }
        out.push(digit);
    }
    out
}

/// A message ID nobody has used.
fn fresh_id() -> String {
    let mut bytes = [0; 16];
    // A failed read leaves zeros, and a host only echoes the ID.
    let _ = aws_lc_rs::rand::fill(&mut bytes);
    guid(bytes)
}

/// An [`Offer::run`] nobody has used.
#[must_use]
pub fn fresh_run() -> String {
    let mut bytes = [0; MAX_RUN / 2];
    // A failed read leaves zeros, which every answer then shares.
    let _ = aws_lc_rs::rand::fill(&mut bytes);
    data_encoding::HEXLOWER.encode(&bytes)
}

/// A whole envelope with the prefixes every message binds.
fn envelope(header: impl Display, body: impl Display) -> String {
    format!(
        concat!(
            r#"<s:Envelope xmlns:s="{}" xmlns:a="{}" xmlns:e="{}" xmlns:n="{}" xmlns:w="{}""#,
            r#" xmlns:m="{}" xmlns:u="{}" xmlns:i="{}">"#,
            "<s:Header>{}</s:Header><s:Body>{}</s:Body></s:Envelope>"
        ),
        SOAP,
        ADDRESSING,
        EVENTING,
        ENUMERATION,
        WSMAN,
        MACHINE_ID,
        SUBSCRIPTION,
        IDENTITY,
        header,
        body
    )
}

/// An answer to the message `relates_to`.
fn answer(action: &str, relates_to: Option<&str>, more: &str, body: impl Display) -> String {
    let relates_to = relates_to
        .map(|id| format!("<a:RelatesTo>{}</a:RelatesTo>", Escaped(id)))
        .unwrap_or_default();
    envelope(
        format_args!(
            "{more}<a:Action>{action}</a:Action><a:MessageID>uuid:{}</a:MessageID><a:To>{ANONYMOUS}</a:To>{relates_to}",
            fresh_id()
        ),
        body,
    )
}

/// The answer to Identify.
#[must_use]
pub fn identify() -> String {
    envelope(
        "",
        format_args!(
            "<i:IdentifyResponse><i:ProtocolVersion>{WSMAN}</i:ProtocolVersion><i:ProductVendor>HYPERI</i:ProductVendor></i:IdentifyResponse>"
        ),
    )
}

/// The answer to a batch or a heartbeat that asked for one.
#[must_use]
pub fn ack(relates_to: Option<&str>) -> String {
    answer(&format!("{WSMAN_BASE}/Ack"), relates_to, "", "")
}

/// How a host has to sign in when it delivers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliverySignIn {
    /// A Kerberos ticket inside HTTPS.
    Kerberos,
    /// A certificate from the CA with this SHA-1 thumbprint, in hex. A host
    /// given two reads one of them.
    Certificate(String),
}

/// Where a host starts reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Start {
    /// The oldest event it holds.
    Earliest,
    /// After this bookmark.
    After(Bookmark),
}

/// One subscription, as one host is given it.
#[derive(Debug, Clone)]
pub struct Offer {
    /// Its name in the config.
    pub name: Arc<str>,
    /// The GUID its deliveries are posted under.
    pub id: String,
    /// The GUID that changes when it has to start afresh.
    pub version: String,
    /// What this answer adds to the address its deliveries go to, so a batch
    /// says which answer its host subscribed on.
    pub run: String,
    /// The GUID a fault about it comes back with.
    pub message_id: String,
    /// The event query, a checked `QueryList`.
    pub query: Arc<str>,
    /// The longest a host holds an event or stays quiet.
    pub max_latency: Duration,
    /// Where to start.
    pub start: Start,
}

/// The answer to Enumerate: every one of `offers`. `base` is the scheme, name
/// and port the host dialled.
#[must_use]
pub fn enumerate(
    relates_to: Option<&str>,
    base: &str,
    sign_in: &DeliverySignIn,
    offers: &[Offer],
) -> String {
    let policy = policy(sign_in);
    let items: String = offers
        .iter()
        .map(|offer| subscription(base, &policy, offer))
        .collect();
    answer(
        &format!("{ENUMERATION}/EnumerateResponse"),
        relates_to,
        "",
        format_args!(
            "<n:EnumerateResponse><n:EnumerationContext/><w:Items>{items}</w:Items><w:EndOfSequence/></n:EnumerateResponse>"
        ),
    )
}

fn policy(sign_in: &DeliverySignIn) -> String {
    let (profile, certificates) = match sign_in {
        DeliverySignIn::Kerberos => ("spnego-kerberos", String::new()),
        DeliverySignIn::Certificate(thumbprint) => (
            "mutual",
            format!(
                r#"<auth:ClientCertificate><auth:Thumbprint Role="issuer">{}</auth:Thumbprint></auth:ClientCertificate>"#,
                Escaped(thumbprint)
            ),
        ),
    };
    format!(
        r#"<c:Policy xmlns:c="{POLICY}"><c:ExactlyOne><c:All><auth:Authentication xmlns:auth="{AUTHENTICATION}" Profile="{WSMAN_BASE}/secprofile/https/{profile}">{certificates}</auth:Authentication></c:All></c:ExactlyOne></c:Policy>"#
    )
}

fn subscription(base: &str, policy: &str, offer: &Offer) -> String {
    let Offer {
        name,
        id,
        version,
        run,
        message_id,
        query,
        max_latency,
        start,
    } = offer;
    let latency = max_latency.as_secs();
    let slash = if run.is_empty() { "" } else { "/" };
    let place = format!(
        "<a:Address>{}/wsman/subscriptions/{id}{slash}{run}</a:Address><a:ReferenceProperties><e:Identifier>{version}</e:Identifier></a:ReferenceProperties>",
        Escaped(base)
    );
    let bookmark = match start {
        Start::Earliest => format!("{WSMAN_BASE}/bookmark/earliest"),
        Start::After(bookmark) => bookmark.to_string(),
    };
    let subscribe = envelope(
        format_args!(
            concat!(
                "<a:To>{anonymous}</a:To>",
                r#"<w:ResourceURI s:mustUnderstand="true">{event_log}</w:ResourceURI>"#,
                r#"<a:ReplyTo><a:Address s:mustUnderstand="true">{anonymous}</a:Address></a:ReplyTo>"#,
                r#"<a:Action s:mustUnderstand="true">{eventing}/Subscribe</a:Action>"#,
                r#"<w:MaxEnvelopeSize s:mustUnderstand="true">{max}</w:MaxEnvelopeSize>"#,
                "<a:MessageID>uuid:{message_id}</a:MessageID>",
                r#"<w:Locale xml:lang="en-US" s:mustUnderstand="false"/>"#,
                r#"<w:OptionSet xmlns:xsi="{schema_instance}">"#,
                r#"<w:Option Name="SubscriptionName">{name}</w:Option>"#,
                r#"<w:Option Name="CDATA" xsi:nil="true"/>"#,
                r#"<w:Option Name="IgnoreChannelError" xsi:nil="true"/></w:OptionSet>"#
            ),
            anonymous = ANONYMOUS,
            event_log = EVENT_LOG,
            eventing = EVENTING,
            max = MAX_ENVELOPE,
            message_id = message_id,
            schema_instance = SCHEMA_INSTANCE,
            name = Escaped(name),
        ),
        format_args!(
            concat!(
                "<e:Subscribe><e:EndTo>{place}{policy}</e:EndTo>",
                r#"<e:Delivery Mode="{base}/Events"><w:Heartbeats>PT{latency}.000S</w:Heartbeats>"#,
                "<e:NotifyTo>{place}{policy}</e:NotifyTo>",
                r#"<w:ConnectionRetry Total="5">PT60S</w:ConnectionRetry>"#,
                "<w:MaxTime>PT{latency}.000S</w:MaxTime>",
                r#"<w:MaxEnvelopeSize Policy="Notify">{max}</w:MaxEnvelopeSize>"#,
                r#"<w:Locale xml:lang="en-US"/>"#,
                "<w:ContentEncoding>UTF-8</w:ContentEncoding></e:Delivery>",
                r#"<w:Filter Dialect="{dialect}">{query}</w:Filter>"#,
                "<w:Bookmark>{bookmark}</w:Bookmark><w:SendBookmarks/></e:Subscribe>"
            ),
            place = place,
            base = WSMAN_BASE,
            latency = latency,
            policy = policy,
            max = MAX_ENVELOPE,
            dialect = EVENT_QUERY,
            query = query,
            bookmark = bookmark,
        ),
    );
    format!("<u:Subscription><u:Version>uuid:{version}</u:Version>{subscribe}</u:Subscription>")
}

/// Why a host has to try again later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Later {
    /// The `fault` label.
    pub label: &'static str,
    /// What the host is told.
    pub text: &'static str,
}

impl Later {
    /// `text` under `label`.
    pub const fn new(label: &'static str, text: &'static str) -> Self {
        Self { label, text }
    }
}

/// A refusal in SOAP. Its subcode and code are DSP0226 14.6's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault<'a> {
    /// Try again.
    TimedOut(Later),
    /// The host takes too small an envelope, with DSP0226's name for how.
    EncodingLimit(&'static str),
    /// Enumerate without `OptimizeEnumeration`, or for fewer items than there
    /// are.
    NoPull,
    /// A header block marked `mustUnderstand`, as `{namespace}name`.
    NotUnderstood(&'a str),
    /// An action we don't serve.
    ActionNotSupported(&'a str),
    /// Not a message we can read.
    Unreadable,
    /// The host isn't one we take.
    AccessDenied,
}

impl Fault<'_> {
    /// The status it is sent with (DSP0226 C.3.9, SOAP 1.2 part 2 7.5.2.2).
    #[must_use]
    pub const fn status(self) -> StatusCode {
        match self {
            Self::TimedOut(_) | Self::NotUnderstood(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AccessDenied => StatusCode::FORBIDDEN,
            _ => StatusCode::BAD_REQUEST,
        }
    }

    /// The `fault` label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::TimedOut(why) => why.label,
            Self::EncodingLimit(_) => "envelope_size",
            Self::NoPull => "no_pull",
            Self::NotUnderstood(_) => "not_understood",
            Self::ActionNotSupported(_) => "action",
            Self::Unreadable => "unreadable",
            Self::AccessDenied => "denied",
        }
    }

    /// The fault as an answer to `relates_to`.
    #[must_use]
    pub fn to_xml(self, relates_to: Option<&str>) -> String {
        let ws = format!("{WSMAN_BASE}/fault");
        let addressing = format!("{ADDRESSING}/fault");
        let detail = |detail: &str| {
            format!("<w:FaultDetail>{WSMAN_BASE}/faultDetail/{detail}</w:FaultDetail>")
        };
        let mut header = String::new();
        let (action, code, subcode, reason, detail) = match self {
            Self::TimedOut(why) => (ws, "Receiver", "w:TimedOut", why.text, String::new()),
            Self::EncodingLimit(how) => (
                ws,
                "Sender",
                "w:EncodingLimit",
                "This host's subscriptions don't fit its envelope size.",
                detail(how),
            ),
            Self::NoPull => (
                ws,
                "Sender",
                "w:UnsupportedFeature",
                "Subscriptions come in one reply, and this request doesn't take that.",
                detail("MaxElements"),
            ),
            Self::NotUnderstood(name) => {
                let (space, local) = name
                    .strip_prefix('{')
                    .and_then(|name| name.split_once('}'))
                    .unwrap_or(("", name));
                header = if space.is_empty() {
                    format!(r#"<s:NotUnderstood qname="{}"/>"#, Escaped(local))
                } else {
                    format!(
                        r#"<s:NotUnderstood qname="h:{}" xmlns:h="{}"/>"#,
                        Escaped(local),
                        Escaped(space)
                    )
                };
                (
                    addressing,
                    "MustUnderstand",
                    "",
                    "Header not understood.",
                    String::new(),
                )
            }
            Self::ActionNotSupported(uri) => (
                addressing,
                "Sender",
                "a:ActionNotSupported",
                "The action is not supported by the service.",
                format!("<a:Action>{}</a:Action>", Escaped(uri)),
            ),
            Self::Unreadable => (
                ws,
                "Sender",
                "w:SchemaValidationError",
                "The message isn't a SOAP 1.2 envelope in UTF-8 or UTF-16.",
                String::new(),
            ),
            Self::AccessDenied => (
                ws,
                "Sender",
                "w:AccessDenied",
                "The sender was not authorized to access the resource.",
                String::new(),
            ),
        };
        let subcode = if subcode.is_empty() {
            String::new()
        } else {
            format!("<s:Subcode><s:Value>{subcode}</s:Value></s:Subcode>")
        };
        let detail = if detail.is_empty() {
            detail
        } else {
            format!("<s:Detail>{detail}</s:Detail>")
        };
        answer(
            &action,
            relates_to,
            &header,
            format_args!(
                r#"<s:Fault><s:Code><s:Value>s:{code}</s:Value>{subcode}</s:Code><s:Reason><s:Text xml:lang="en-US">{}</s:Text></s:Reason>{detail}</s:Fault>"#,
                Escaped(reason)
            ),
        )
    }
}

/// `text` in the charset a request came in, with its `Content-Type`.
#[must_use]
pub fn encode(text: String, charset: Charset) -> (&'static str, Bytes) {
    match charset {
        Charset::Utf8 => ("application/soap+xml;charset=UTF-8", text.into()),
        Charset::Utf16 => {
            let mut body = Vec::with_capacity(2 + 2 * text.len());
            body.extend_from_slice(&[0xFF, 0xFE]);
            body.extend(text.encode_utf16().flat_map(u16::to_le_bytes));
            ("application/soap+xml;charset=UTF-16", body.into())
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::envelope::{Message, Place, decode, read};
    use super::*;

    const BASE: &str = "https://wec.corp.acme.example:5986";
    const ID: &str = "11111111-1111-4111-8111-111111111111";
    const VERSION: &str = "22222222-2222-4222-8222-222222222222";
    const RUN: &str = "0123456789abcdef";

    /// `xml` with the message ID we made up blanked.
    fn settled(xml: &str) -> String {
        let (before, rest) = xml.split_once("<a:MessageID>uuid:").unwrap();
        let (id, after) = rest.split_once("</a:MessageID>").unwrap();
        assert_eq!(id.len(), 36, "{id}");
        format!("{before}<a:MessageID>uuid:OURS</a:MessageID>{after}")
    }

    fn body(xml: &str) -> &str {
        let (_, rest) = xml.split_once("</s:Header><s:Body>").unwrap();
        rest.strip_suffix("</s:Body></s:Envelope>").unwrap()
    }

    fn header(xml: &str) -> &str {
        let (_, rest) = xml.split_once("<s:Header>").unwrap();
        rest.split_once("</s:Header>").unwrap().0
    }

    fn offer(start: Start) -> Offer {
        Offer {
            name: "windows <1>".into(),
            id: ID.to_owned(),
            version: VERSION.to_owned(),
            run: RUN.to_owned(),
            message_id: "33333333-3333-4333-8333-333333333333".to_owned(),
            query:
                r#"<QueryList><Query Id="0"><Select Path="Security">*</Select></Query></QueryList>"#
                    .into(),
            max_latency: Duration::from_secs(300),
            start,
        }
    }

    #[test]
    fn a_guid_is_written_as_windows_writes_one() {
        let bytes = std::array::from_fn(|i| u8::try_from(i * 17).unwrap());
        assert_eq!(guid(bytes), "00112233-4455-6677-8899-AABBCCDDEEFF");
        assert_ne!(fresh_id(), fresh_id());
        assert_ne!(fresh_run(), fresh_run());
        assert_eq!(fresh_run().len(), MAX_RUN);
    }

    #[test]
    fn identify_and_ack_are_the_designs() {
        let identify = identify();
        assert_eq!(header(&identify), "");
        assert_eq!(
            body(&identify),
            "<i:IdentifyResponse><i:ProtocolVersion>http://schemas.dmtf.org/wbem/wsman/1/wsman.xsd</i:ProtocolVersion><i:ProductVendor>HYPERI</i:ProductVendor></i:IdentifyResponse>"
        );
        let ack = settled(&ack(Some("uuid:1&2")));
        assert_eq!(body(&ack), "");
        assert_eq!(
            header(&ack),
            "<a:Action>http://schemas.dmtf.org/wbem/wsman/1/wsman/Ack</a:Action><a:MessageID>uuid:OURS</a:MessageID><a:To>http://schemas.xmlsoap.org/ws/2004/08/addressing/role/anonymous</a:To><a:RelatesTo>uuid:1&amp;2</a:RelatesTo>"
        );
    }

    /// The whole Subscribe, compared as text, for each way in and each start.
    #[test]
    fn an_offer_is_the_designs_subscribe() {
        const LIST: &str = r#"<BookmarkList><Bookmark Channel="Security" RecordId="90" IsCurrent="true"/></BookmarkList>"#;
        let place = format!(
            "<a:Address>{BASE}/wsman/subscriptions/{ID}/{RUN}</a:Address><a:ReferenceProperties><e:Identifier>{VERSION}</e:Identifier></a:ReferenceProperties>"
        );
        let newest = Place {
            record: 90,
            is_current: true,
        };
        let cases = [
            (
                DeliverySignIn::Kerberos,
                Start::Earliest,
                "spnego-kerberos",
                String::new(),
                "http://schemas.dmtf.org/wbem/wsman/1/wsman/bookmark/earliest",
            ),
            (
                DeliverySignIn::Certificate("ab01".to_owned()),
                Start::After(Bookmark {
                    logs: [("Security".to_owned(), newest)].into(),
                }),
                "mutual",
                r#"<auth:ClientCertificate><auth:Thumbprint Role="issuer">ab01</auth:Thumbprint></auth:ClientCertificate>"#.to_owned(),
                LIST,
            ),
        ];
        for (sign_in, start, profile, certificates, bookmark) in cases {
            let got = settled(&enumerate(Some("uuid:9"), BASE, &sign_in, &[offer(start)]));
            assert!(
                header(&got).starts_with(
                    "<a:Action>http://schemas.xmlsoap.org/ws/2004/09/enumeration/EnumerateResponse</a:Action>"
                ),
                "{got}"
            );
            let item = body(&got)
                .strip_prefix("<n:EnumerateResponse><n:EnumerationContext/><w:Items>")
                .and_then(|got| {
                    got.strip_suffix("</w:Items><w:EndOfSequence/></n:EnumerateResponse>")
                })
                .unwrap();
            let subscribe = item
                .strip_prefix(&format!(
                    "<u:Subscription><u:Version>uuid:{VERSION}</u:Version>"
                ))
                .and_then(|item| item.strip_suffix("</u:Subscription>"))
                .unwrap();
            assert_eq!(
                header(subscribe),
                concat!(
                    "<a:To>http://schemas.xmlsoap.org/ws/2004/08/addressing/role/anonymous</a:To>",
                    r#"<w:ResourceURI s:mustUnderstand="true">http://schemas.microsoft.com/wbem/wsman/1/windows/EventLog</w:ResourceURI>"#,
                    r#"<a:ReplyTo><a:Address s:mustUnderstand="true">http://schemas.xmlsoap.org/ws/2004/08/addressing/role/anonymous</a:Address></a:ReplyTo>"#,
                    r#"<a:Action s:mustUnderstand="true">http://schemas.xmlsoap.org/ws/2004/08/eventing/Subscribe</a:Action>"#,
                    r#"<w:MaxEnvelopeSize s:mustUnderstand="true">512000</w:MaxEnvelopeSize>"#,
                    "<a:MessageID>uuid:33333333-3333-4333-8333-333333333333</a:MessageID>",
                    r#"<w:Locale xml:lang="en-US" s:mustUnderstand="false"/>"#,
                    r#"<w:OptionSet xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">"#,
                    r#"<w:Option Name="SubscriptionName">windows &lt;1&gt;</w:Option>"#,
                    r#"<w:Option Name="CDATA" xsi:nil="true"/><w:Option Name="IgnoreChannelError" xsi:nil="true"/></w:OptionSet>"#
                )
            );
            let policy = format!(
                concat!(
                    r#"<c:Policy xmlns:c="http://schemas.xmlsoap.org/ws/2002/12/policy"><c:ExactlyOne><c:All>"#,
                    r#"<auth:Authentication xmlns:auth="http://schemas.microsoft.com/wbem/wsman/1/authentication" "#,
                    r#"Profile="http://schemas.dmtf.org/wbem/wsman/1/wsman/secprofile/https/{}">{}</auth:Authentication>"#,
                    "</c:All></c:ExactlyOne></c:Policy>"
                ),
                profile, certificates
            );
            assert_eq!(
                body(subscribe),
                format!(
                    concat!(
                        "<e:Subscribe><e:EndTo>{place}{policy}</e:EndTo>",
                        r#"<e:Delivery Mode="http://schemas.dmtf.org/wbem/wsman/1/wsman/Events">"#,
                        "<w:Heartbeats>PT300.000S</w:Heartbeats><e:NotifyTo>{place}{policy}</e:NotifyTo>",
                        r#"<w:ConnectionRetry Total="5">PT60S</w:ConnectionRetry><w:MaxTime>PT300.000S</w:MaxTime>"#,
                        r#"<w:MaxEnvelopeSize Policy="Notify">512000</w:MaxEnvelopeSize><w:Locale xml:lang="en-US"/>"#,
                        "<w:ContentEncoding>UTF-8</w:ContentEncoding></e:Delivery>",
                        r#"<w:Filter Dialect="http://schemas.microsoft.com/win/2004/08/events/eventquery">"#,
                        r#"<QueryList><Query Id="0"><Select Path="Security">*</Select></Query></QueryList></w:Filter>"#,
                        "<w:Bookmark>{bookmark}</w:Bookmark><w:SendBookmarks/></e:Subscribe>"
                    ),
                    place = place,
                    policy = policy,
                    bookmark = bookmark
                )
            );
        }
        let none = enumerate(None, BASE, &DeliverySignIn::Kerberos, &[]);
        assert!(body(&none).contains("<w:Items></w:Items><w:EndOfSequence/>"));
        assert!(!none.contains("RelatesTo"));
    }

    /// Each fault reads back as one, with DSP0226's code, subcode and detail.
    #[test]
    fn a_fault_has_the_specs_codes() {
        const DETAIL: &str = "http://schemas.dmtf.org/wbem/wsman/1/wsman/faultDetail/";
        // (fault, code, subcode, what else it holds)
        let cases = [
            (
                Fault::TimedOut(Later::new(
                    "not_confirmed",
                    "The events were not confirmed in time.",
                )),
                "s:Receiver",
                Some("w:TimedOut"),
                "The events were not confirmed in time.".to_owned(),
            ),
            (
                Fault::EncodingLimit("MaxEnvelopeSize"),
                "s:Sender",
                Some("w:EncodingLimit"),
                format!("<w:FaultDetail>{DETAIL}MaxEnvelopeSize</w:FaultDetail>"),
            ),
            (
                Fault::NoPull,
                "s:Sender",
                Some("w:UnsupportedFeature"),
                format!("<w:FaultDetail>{DETAIL}MaxElements</w:FaultDetail>"),
            ),
            (
                Fault::NotUnderstood("{urn:x&\"y}Thing"),
                "s:MustUnderstand",
                None,
                r#"<s:NotUnderstood qname="h:Thing" xmlns:h="urn:x&amp;&quot;y"/>"#.to_owned(),
            ),
            (
                Fault::NotUnderstood("Bare"),
                "s:MustUnderstand",
                None,
                r#"<s:NotUnderstood qname="Bare"/>"#.to_owned(),
            ),
            (
                Fault::ActionNotSupported("</s:Detail>"),
                "s:Sender",
                Some("a:ActionNotSupported"),
                "<s:Detail><a:Action>&lt;/s:Detail&gt;</a:Action></s:Detail>".to_owned(),
            ),
            (
                Fault::Unreadable,
                "s:Sender",
                Some("w:SchemaValidationError"),
                "UTF-16".to_owned(),
            ),
            (
                Fault::AccessDenied,
                "s:Sender",
                Some("w:AccessDenied"),
                "not authorized".to_owned(),
            ),
        ];
        for (fault, code, want, holds) in cases {
            let xml = fault.to_xml(Some("uuid:7"));
            assert!(
                xml.contains(&format!("<s:Code><s:Value>{code}</s:Value>")),
                "{xml}"
            );
            assert!(xml.contains(&holds), "{xml}");
            assert!(xml.contains("/fault</a:Action>"), "{xml}");
            for charset in [Charset::Utf8, Charset::Utf16] {
                let (content_type, sent) = encode(xml.clone(), charset);
                let back = decode(&sent, Some(content_type)).unwrap();
                assert_eq!((back.charset, back.replaced), (charset, 0));
                let back = read(&back.text).unwrap();
                assert_eq!(back.relates_to.as_deref(), Some("uuid:7"));
                assert!(
                    matches!(&back.message, Message::Fault { subcode, .. } if subcode.as_deref() == want),
                    "{:?}",
                    back.message
                );
            }
        }
    }

    /// The replies a Server 2025 host took, but for what we add: the policy
    /// in `EndTo`, `ConnectionRetry`, and one time for both timers.
    #[test]
    fn our_replies_are_the_ones_a_real_host_took() {
        macro_rules! taken {
            ($name:literal) => {{
                let body = include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/wec/",
                    $name,
                    ".reply.bin"
                ));
                decode(body, None).unwrap().text.into_owned()
            }};
        }
        let between = |text: &str, open: &str, close: &str| {
            let (_, rest) = text.split_once(open).unwrap();
            rest.split_once(close).unwrap().0.to_owned()
        };
        for taken in [
            taken!("certificate/events"),
            taken!("certificate/heartbeat"),
            taken!("certificate/subscription-end"),
            taken!("kerberos/events"),
            taken!("kerberos/heartbeat"),
            taken!("kerberos/subscription-end"),
        ] {
            let relates_to = between(&taken, "<a:RelatesTo>", "</a:RelatesTo>");
            assert_eq!(settled(&ack(Some(&relates_to))), settled(&taken));
        }

        let thumbprint = "b30dfc785d6a80456bcd9287e5a4deecd86c1d93".to_owned();
        for (taken, sign_in) in [
            (
                taken!("certificate/enumerate"),
                DeliverySignIn::Certificate(thumbprint),
            ),
            (taken!("kerberos/enumerate"), DeliverySignIn::Kerberos),
        ] {
            let subscribe = between(&taken, "<u:Subscription>", "</u:Subscription>");
            let offer = Offer {
                name: between(&subscribe, r#""SubscriptionName">"#, "<").into(),
                id: between(&subscribe, "/wsman/subscriptions/", "<"),
                version: between(&subscribe, "<u:Version>uuid:", "<"),
                run: String::new(),
                message_id: between(&subscribe, "<a:MessageID>uuid:", "<"),
                query: between(&subscribe, "eventquery\">", "</w:Filter>").into(),
                max_latency: Duration::from_mins(1),
                start: Start::Earliest,
            };
            let policy = policy(&sign_in);
            let want = taken
                .replace("</e:EndTo>", &format!("{policy}</e:EndTo>"))
                .replace(
                    "<w:MaxTime>PT5.000S",
                    r#"<w:ConnectionRetry Total="5">PT60S</w:ConnectionRetry><w:MaxTime>PT60.000S"#,
                );
            let relates_to = between(&taken, "<a:RelatesTo>", "</a:RelatesTo>");
            let ours = enumerate(Some(&relates_to), BASE, &sign_in, &[offer]);
            assert_eq!(settled(&ours), settled(&want));
        }
    }
}
