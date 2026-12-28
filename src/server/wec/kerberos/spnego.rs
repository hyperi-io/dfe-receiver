// Project:   dfe-receiver
// File:      src/server/wec/kerberos/spnego.rs
// Purpose:   Take a Kerberos message out of a Negotiate token, and put one in
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The two wrappings round a Kerberos message, SPNEGO (RFC 4178) and the
//! GSS-API frame (RFC 2743 3.1).
//!
//! picky's `ApplicationTag0` reads the frame too, and panics on a malformed
//! one (picky-rs #637), so [`element`] reads it here.

use picky_asn1::wrapper::{ExplicitContextTag0, ObjectIdentifierAsn1, OctetStringAsn1, Optional};
use picky_asn1_der::application_tag::ApplicationTag;
use picky_asn1_der::{Asn1RawDer, from_bytes, to_vec};
use picky_krb::gss_api::{NegTokenInit, NegTokenTarg, NegTokenTarg1};

use super::{Reason, Refusal};

/// The most a token holds, Windows' own limit.
pub const MAX_TOKEN: usize = 48_000;

const SPNEGO: &[u8] = &[0x2B, 0x06, 0x01, 0x05, 0x05, 0x02];
/// 1.2.840.113554.1.2.2, then Microsoft's 1.2.840.48018.1.2.2.
const KERBEROS: [&[u8]; 2] = [
    &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x12, 0x01, 0x02, 0x02],
    &[0x2A, 0x86, 0x48, 0x82, 0xF7, 0x12, 0x01, 0x02, 0x02],
];
const NTLM: &[u8] = b"NTLMSSP\0";

const OID: u8 = 0x06;
const FRAME: u8 = 0x60;
const FIRST_TOKEN: u8 = 0xA0;

/// The message ID of an `AP-REQ` (RFC 4121 4.1).
const AP_REQ: [u8; 2] = [0x01, 0x00];
/// And of an `AP-REP`.
const AP_REP: [u8; 2] = [0x02, 0x00];
const ACCEPT_COMPLETED: [u8; 3] = [0x0A, 0x01, 0x00];

/// A host's token with both wrappings off.
#[derive(Debug, PartialEq, Eq)]
pub struct Opened {
    /// The `AP-REQ`.
    pub ap_req: Vec<u8>,
    /// The mechanism the answer names.
    pub mech: ObjectIdentifierAsn1,
}

/// One DER element at the start of `data`: its tag, its content and what is
/// after it.
fn element(data: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = data.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        // Four bytes of length are past anything a token holds.
        let (len, rest) = rest.split_at_checked(usize::from(first & 0x7F))?;
        if !(1..=4).contains(&len.len()) {
            return None;
        }
        let len = len.iter().fold(0, |sum, &b| sum << 8 | usize::from(b));
        (len, rest)
    };
    let (content, after) = rest.split_at_checked(len)?;
    Some((tag, content, after))
}

/// The mechanism a GSS frame names, and what follows it.
pub(super) fn unframe(token: &[u8]) -> Option<(&[u8], &[u8])> {
    let (tag, inside, _) = element(token)?;
    let (oid, mech, message) = element(inside)?;
    (tag == FRAME && oid == OID).then_some((mech, message))
}

fn malformed(detail: &'static str) -> Refusal {
    Refusal::new(Reason::Malformed, detail)
}

fn no_ticket(detail: &'static str) -> Refusal {
    Refusal::new(Reason::NoTicket, detail)
}

/// The `AP-REQ` in `token`.
///
/// # Errors
///
/// [`Reason::NoTicket`] for NTLM and any other way of signing in, else
/// [`Reason::TooLarge`] or [`Reason::Malformed`].
pub fn open(token: &[u8]) -> Result<Opened, Refusal> {
    if token.len() > MAX_TOKEN {
        return Err(Refusal::new(
            Reason::TooLarge,
            format!("the token has {} bytes", token.len()),
        ));
    }
    if token.starts_with(NTLM) {
        return Err(no_ticket("the host sent NTLM"));
    }
    let first = match unframe(token) {
        Some((SPNEGO, first)) if first.first() == Some(&FIRST_TOKEN) => first,
        _ => return Err(malformed("not a SPNEGO token")),
    };
    let first: ExplicitContextTag0<NegTokenInit> =
        from_bytes(first).map_err(|_| malformed("not a SPNEGO offer"))?;
    let mech = first
        .0
        .mech_types
        .0
        .and_then(|list| list.0.0.into_iter().next());
    // The ticket beside the list is for the first mechanism in it.
    let mech = mech
        .filter(is_kerberos)
        .ok_or_else(|| no_ticket("the host's first choice isn't Kerberos"))?;
    let inner = first.0.mech_token.0.map(|token| token.0.0);
    let inner = inner.ok_or_else(|| no_ticket("the host offered Kerberos with no ticket"))?;
    if inner.starts_with(NTLM) {
        return Err(no_ticket("the host sent NTLM"));
    }
    let ap_req = unframe(&inner)
        .filter(|(mech, _)| KERBEROS.contains(mech))
        .and_then(|(_, message)| message.strip_prefix(&AP_REQ))
        .ok_or_else(|| malformed("not a Kerberos sign-in"))?;
    Ok(Opened {
        ap_req: ap_req.to_vec(),
        mech,
    })
}

fn is_kerberos(mech: &ObjectIdentifierAsn1) -> bool {
    to_vec(mech).is_ok_and(|der| element(&der).is_some_and(|(_, mech, _)| KERBEROS.contains(&mech)))
}

/// The token that answers one whose mechanism was `mech`, with our `half` in it.
/// `None` when it can't be encoded.
#[must_use]
pub fn answer(mech: ObjectIdentifierAsn1, half: Option<Vec<u8>>) -> Option<Vec<u8>> {
    let half = match half {
        None => None,
        Some(half) => Some(frame(AP_REP, &half)?),
    };
    to_vec(&NegTokenTarg1::from(NegTokenTarg {
        neg_result: Optional(Some(Asn1RawDer(ACCEPT_COMPLETED.to_vec()).into())),
        supported_mech: Optional(Some(mech.into())),
        response_token: Optional(half.map(|token| OctetStringAsn1(token).into())),
        mech_list_mic: Optional(None),
    }))
    .ok()
}

/// `message` in a GSS frame, under its message ID.
pub(super) fn frame(id: [u8; 2], message: &[u8]) -> Option<Vec<u8>> {
    let oid = KERBEROS[0];
    let mut inside = vec![OID, u8::try_from(oid.len()).ok()?];
    inside.extend_from_slice(oid);
    inside.extend_from_slice(&id);
    inside.extend_from_slice(message);
    to_vec(&ApplicationTag::<Asn1RawDer, 0>(Asn1RawDer(inside))).ok()
}
