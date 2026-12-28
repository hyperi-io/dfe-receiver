// Project:   dfe-receiver
// File:      src/server/wec/kerberos/ticket.rs
// Purpose:   Check the Kerberos ticket a Windows host signs in with
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The ticket check, in the order of RFC 4120 3.2.3 but
//! for the clock.
//!
//! Nothing here calls a domain controller. The ticket holds all it needs, and
//! its group list, which only a domain controller can vouch for, is ignored.

use std::fmt::{self, Debug, Formatter};
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::sync::Arc;

use aws_lc_rs::digest::{SHA256, SHA384, SHA512, digest};
use jiff::tz::TimeZone;
use jiff::{SignedDuration, Timestamp, civil};
use md5::{Digest, Md5};
use picky_asn1::wrapper::{IntegerAsn1, OctetStringAsn1, Optional};
use picky_asn1_der::{from_bytes, to_vec};
use picky_krb::constants::key_usages::{AP_REP_ENC, AP_REQ_AUTHENTICATOR, TICKET_REP};
use picky_krb::crypto::CipherSuite;
use picky_krb::data_types::{
    Authenticator, AuthenticatorInner, Checksum, EncApRepPart, EncApRepPartInner, EncTicketPart,
    EncryptedData, HostAddress, KerberosStringAsn1, KerberosTime, PrincipalName,
};
use picky_krb::messages::{ApRep, ApRepInner, ApReq, ApReqInner};
use zeroize::Zeroizing;

use super::keys::{Age, Key};
use super::replay::Mark;
use super::{Reason, Refusal};
use crate::error::brief;
use crate::server::wec::identity::dns_names;

/// `aes256-cts-hmac-sha1-96` (RFC 3962), the one encryption type we take.
const AES256: u32 = 18;
/// The authenticator checksum that holds a channel binding (RFC 4121 4.1.1).
const GSS_CHECKSUM: u32 = 0x8003;
/// The least it holds: a length, the binding and the flags. Credentials a host
/// delegates come after them, and are never read.
const GSS_CHECKSUM_LEN: usize = 24;
/// `mutual-required` in the first byte of `ap-options`.
const MUTUAL: u8 = 0x20;
/// `use-session-key`, for a user-to-user ticket.
const USER_TO_USER: u8 = 0x40;
/// NT-PRINCIPAL, an account's own logon name (RFC 4120 6.2).
const PRINCIPAL: u32 = 1;
/// `invalid` in the first byte of the ticket's flags.
const INVALID: u8 = 0x01;

/// One row's realm and the keys that open its tickets.
#[derive(Clone)]
pub struct Realm {
    /// The domain's DNS name.
    pub name: String,
    /// The service account.
    pub account: String,
    /// The salts its passwords are tried with.
    pub salts: Vec<String>,
    /// Empty until its secret has been read.
    pub keys: Vec<Key>,
    /// The SHA-256 of the secret `keys` came from.
    pub read: [u8; 32],
}

impl Debug for Realm {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Realm")
            .field("name", &self.name)
            .field("account", &self.account)
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

/// A channel binding: the MD5 RFC 4121 4.1.1.2 makes of one.
pub type Binding = [u8; 16];

/// A host whose ticket passed.
#[derive(Debug)]
pub struct Checked {
    /// The place in [`Check::realms`] of the row whose key opened the ticket.
    pub row: usize,
    /// Which password that key came from.
    pub age: Age,
    /// The computer's name and its realm, in lower case.
    pub host: String,
    /// When the host made its authenticator, and its mark, for the replay
    /// memory.
    pub token: (Timestamp, Mark),
    /// Our half of the handshake, an `AP-REP`, when the host asked for it.
    pub half: Option<Vec<u8>>,
}

/// The TLS connection a token came on.
#[derive(Debug, Clone)]
pub struct Connection {
    /// The host's address.
    pub peer: IpAddr,
    /// The names in the certificate the host was given.
    pub names: Vec<String>,
    /// What the host may have bound its token to.
    pub bindings: [Binding; 3],
}

impl Connection {
    /// The connection from `peer`, which was given the certificate `der`.
    #[must_use]
    pub fn new(peer: IpAddr, der: &[u8]) -> Self {
        Self {
            peer: peer.to_canonical(),
            names: dns_names(der),
            bindings: bindings(der),
        }
    }

    /// Whether `service` is `http` and a name our certificate spells out. A
    /// wildcard could be another server's as well, which could then pass a
    /// token on to us.
    fn is(&self, service: &PrincipalName) -> bool {
        let [kind, name] = service.name_string.0.0.as_slice() else {
            return false;
        };
        text(kind).eq_ignore_ascii_case("http")
            && self
                .names
                .iter()
                .any(|ours| ours.eq_ignore_ascii_case(text(name)))
    }

    /// Whether `address`, IPv4 (2) or IPv6 (24), is the host's.
    fn is_from(&self, address: &HostAddress) -> bool {
        let bytes = address.address.0.0.as_slice();
        match self.peer {
            IpAddr::V4(peer) => {
                number(&address.addr_type.0) == Some(2) && bytes == peer.octets().as_slice()
            }
            IpAddr::V6(peer) => {
                number(&address.addr_type.0) == Some(24) && bytes == peer.octets().as_slice()
            }
        }
    }
}

/// What a ticket is checked against.
pub struct Check<'a> {
    /// The realms this listener takes.
    pub realms: &'a [Arc<Realm>],
    /// The connection the ticket came on.
    pub connection: &'a Connection,
    /// How far a host's clock may be from ours.
    pub skew: SignedDuration,
    /// Our time.
    pub now: Timestamp,
}

/// The bindings of a connection that was given the certificate `der`.
///
/// RFC 5929 picks the hash by the certificate's signature. Each of the three
/// proves the same certificate, so all are taken.
fn bindings(der: &[u8]) -> [Binding; 3] {
    [&SHA256, &SHA384, &SHA512].map(|hash| {
        let hash = digest(hash, der);
        let prefix = b"tls-server-end-point:";
        let len = u32::try_from(prefix.len() + hash.as_ref().len()).unwrap_or_default();
        // Four empty address fields, then the length and the data.
        let mut md5 = Md5::new_with_prefix([0; 16]);
        md5.update(len.to_le_bytes());
        md5.update(prefix);
        md5.update(hash.as_ref());
        md5.finalize().into()
    })
}

/// Whether the token was made for a connection with one of `ours`.
fn bound(theirs: Option<&Checksum>, ours: &[Binding]) -> Result<(), &'static str> {
    let theirs = theirs
        .filter(|sum| number(&sum.cksumtype.0) == Some(GSS_CHECKSUM))
        .filter(|sum| sum.checksum.0.0.len() >= GSS_CHECKSUM_LEN)
        .and_then(|sum| sum.checksum.0.0.strip_prefix(&16_u32.to_le_bytes()))
        .and_then(<[u8]>::first_chunk::<16>)
        .filter(|binding| **binding != [0; 16])
        .ok_or("the token is bound to no connection")?;
    if ours.contains(theirs) {
        Ok(())
    } else {
        Err("the token was made for another TLS connection")
    }
}

impl Check<'_> {
    /// The host whose `AP-REQ` this is. `allow` says whether the row at that
    /// place takes that host.
    ///
    /// # Errors
    ///
    /// A [`Refusal`] for the first check it fails. The clock comes last, so
    /// only a host we would take can say that ours is wrong.
    pub fn run(
        &self,
        ap_req: &[u8],
        allow: impl FnOnce(usize, &str) -> Result<(), Refusal>,
    ) -> Result<Checked, Refusal> {
        let ApReqInner {
            pvno,
            msg_type,
            ap_options,
            ticket,
            authenticator,
        } = from_bytes::<ApReq>(ap_req)
            .map_err(|_| Refusal::new(Reason::Malformed, "not an AP-REQ"))?
            .0;
        let ticket = ticket.0.0;
        let numbers = [&pvno.0, &msg_type.0, &ticket.tkt_vno.0].map(number);
        if numbers != [Some(5), Some(14), Some(5)] {
            return Err(Refusal::new(
                Reason::Malformed,
                "not an AP-REQ of Kerberos 5",
            ));
        }
        let options = ap_options.0.payload_view().first().copied().unwrap_or(0);
        if options & USER_TO_USER != 0 {
            return Err(Refusal::new(
                Reason::Malformed,
                "the ticket is a user-to-user one",
            ));
        }
        if !self.connection.is(&ticket.sname.0) {
            return Err(Refusal::new(
                Reason::Service,
                format!(
                    "the ticket is for {}, and our certificate has no such name",
                    brief(client(&ticket.sname.0))
                ),
            ));
        }
        aes256(&ticket.enc_part.0.etype.0, "ticket")?;
        let (row, key, part) = self.open(text(&ticket.realm.0), &ticket.enc_part.0)?;
        let realm = &self.realms[row].name;

        let unreadable = |_| Refusal::new(Reason::Malformed, "the ticket holds something else");
        let part = from_bytes::<EncTicketPart>(&part).map_err(unreadable)?.0;
        let client = client(&part.cname.0);
        let from = text(&part.crealm.0);
        // Nothing is kept for a name that isn't a computer's.
        let is_computer = host(&client, from).is_some();
        let named = |refusal: Refusal| {
            if is_computer {
                refusal.from(&client)
            } else {
                refusal
            }
        };
        let refuse = |reason, detail: String| named(Refusal::new(reason, detail));
        let session = part.key.0;
        aes256(&session.key_type.0, "session key").map_err(named)?;
        let session = Zeroizing::new(session.key_value.0.0);

        let authenticator = authenticator.0;
        let hash = digest(&SHA256, &authenticator.cipher.0.0);
        let mark = hash.as_ref().first_chunk().copied().unwrap_or_default();
        aes256(&authenticator.etype.0, "authenticator").map_err(named)?;
        let authenticator = unseal(&session, AP_REQ_AUTHENTICATOR, &authenticator)
            .and_then(|plain| from_bytes::<Authenticator>(&plain).ok())
            .ok_or_else(|| {
                refuse(
                    Reason::Malformed,
                    "the authenticator doesn't go with the ticket".to_owned(),
                )
            })?;
        let AuthenticatorInner {
            crealm,
            cname,
            cksum,
            cusec,
            ctime,
            subkey,
            ..
        } = authenticator.0;
        if !self::client(&cname.0).eq_ignore_ascii_case(&client)
            || !text(&crealm.0).eq_ignore_ascii_case(from)
        {
            return Err(refuse(
                Reason::Malformed,
                "the authenticator names another host".to_owned(),
            ));
        }
        if let Some(subkey) = subkey.0 {
            let _wiped = Zeroizing::new(subkey.0.key_value.0.0);
            aes256(&subkey.0.key_type.0, "subkey").map_err(named)?;
        }

        if let Some(addresses) = part.caddr.0
            && !addresses.0.0.iter().any(|at| self.connection.is_from(at))
        {
            return Err(refuse(
                Reason::Address,
                format!("the ticket isn't for a host at {}", self.connection.peer),
            ));
        }

        let made = instant(&ctime.0)
            .zip(number(&cusec.0).filter(|&micros| micros < 1_000_000))
            .map(|(made, micros)| made + SignedDuration::from_micros(micros.into()))
            .ok_or_else(|| refuse(Reason::Malformed, "no such time".to_owned()))?;
        let start = part.starttime.0.map_or(part.auth_time.0, |start| start.0);
        let flags = part.flags.0.payload_view().first().copied();
        let invalid = flags.is_none_or(|flags| flags & INVALID != 0);
        self.in_time(invalid, &start, &part.endtime.0)
            .map_err(|(reason, detail)| refuse(reason, detail.to_owned()))?;

        if !from.eq_ignore_ascii_case(realm) {
            return Err(refuse(
                Reason::Realm,
                format!("it is from {}, which needs a row of its own", brief(from)),
            ));
        }
        if !part.transited.0.contents.0.0.is_empty() {
            return Err(refuse(
                Reason::Realm,
                "its ticket crossed another domain".to_owned(),
            ));
        }
        bound(
            cksum.0.as_ref().map(|sum| &sum.0),
            &self.connection.bindings,
        )
        .map_err(|detail| refuse(Reason::Binding, detail.to_owned()))?;

        // Past the binding, so nobody between us and the host gets this.
        let half = (options & MUTUAL != 0)
            .then(|| half(&session, ctime.0, cusec.0))
            .flatten();
        let host = match computer(&client, &part.cname.0.name_type.0, realm) {
            Ok(host) => host,
            Err((reason, detail)) => return Err(refuse(reason, detail).answered(half)),
        };
        if let Err(refusal) = allow(row, &host) {
            return Err(refusal.from(&host).answered(half));
        }

        let off = made.duration_since(self.now);
        if off.abs() > self.skew {
            let side = if off.is_positive() {
                "ahead of"
            } else {
                "behind"
            };
            return Err(refuse(
                Reason::Clock,
                format!("its clock is {} s {side} ours", off.abs().as_secs()),
            ));
        }

        Ok(Checked {
            row,
            age: key,
            host,
            token: (made, mark),
            half,
        })
    }

    /// Whether a ticket for `start` to `end` can be used now.
    fn in_time(
        &self,
        invalid: bool,
        start: &KerberosTime,
        end: &KerberosTime,
    ) -> Result<(), (Reason, &'static str)> {
        // A time that isn't one was over long ago, or is still to come.
        let start = instant(start).unwrap_or(Timestamp::MAX);
        let end = instant(end).unwrap_or(Timestamp::MIN);
        if invalid || start.duration_since(self.now) > self.skew {
            Err((Reason::NotStarted, "the ticket can't be used yet"))
        } else if self.now.duration_since(end) > self.skew {
            Err((Reason::Expired, "the ticket has expired"))
        } else {
            Ok(())
        }
    }

    /// What the ticket holds, by the first key of `realm` that opens it.
    fn open(
        &self,
        realm: &str,
        sealed: &EncryptedData,
    ) -> Result<(usize, Age, Zeroizing<Vec<u8>>), Refusal> {
        let mut tried = Vec::new();
        let mut unread = false;
        for (row, ours) in self.realms.iter().enumerate() {
            if !ours.name.eq_ignore_ascii_case(realm) {
                continue;
            }
            unread |= ours.keys.is_empty();
            for key in &ours.keys {
                if let Some(plain) = unseal(key.bytes(), TICKET_REP, sealed) {
                    return Ok((row, key.age, plain));
                }
            }
            tried.push(format!(
                "account {}, salt {}",
                ours.account,
                ours.salts.join(" or ")
            ));
        }
        // The key it needs may be the one that isn't here.
        if unread {
            return Err(Refusal::new(
                Reason::NotReady,
                "a row's passwords haven't been read yet",
            ));
        }
        let detail = if tried.is_empty() {
            format!("no row takes tickets of the realm {}", brief(realm))
        } else {
            format!(
                "no key opens a ticket of the realm {realm}. Compare the check values: {}",
                tried.join(", ")
            )
        };
        Err(Refusal::new(Reason::Key, detail))
    }
}

/// Our half: the host's own time, under the key only its ticket holds. The
/// sequence number is random (RFC 4120 3.2.4) and no message after it has one.
fn half(session: &[u8], ctime: KerberosTime, cusec: IntegerAsn1) -> Option<Vec<u8>> {
    let mut sequence = [0; 4];
    aws_lc_rs::rand::fill(&mut sequence).ok()?;
    let part = to_vec(&EncApRepPart::from(EncApRepPartInner {
        ctime: ctime.into(),
        cusec: cusec.into(),
        subkey: Optional(None),
        seq_number: Optional(Some(integer(u32::from_be_bytes(sequence) >> 2).into())),
    }))
    .ok()?;
    let sealed = CipherSuite::Aes256CtsHmacSha196
        .encryptor(session, AP_REP_ENC)
        .and_then(|cipher| cipher.encrypt(&part))
        .ok()?;
    to_vec(&ApRep::from(ApRepInner {
        pvno: integer(5).into(),
        msg_type: integer(15).into(),
        enc_part: EncryptedData {
            etype: integer(AES256).into(),
            kvno: Optional(None),
            cipher: OctetStringAsn1(sealed).into(),
        }
        .into(),
    }))
    .ok()
}

/// What `sealed` holds, `None` when `key` or the HMAC is wrong.
fn unseal(key: &[u8], usage: NonZeroU32, sealed: &EncryptedData) -> Option<Zeroizing<Vec<u8>>> {
    CipherSuite::Aes256CtsHmacSha196
        .decryptor(key, usage)
        .and_then(|cipher| cipher.decrypt(&sealed.cipher.0.0))
        .ok()
        .map(Zeroizing::new)
}

/// Refuse any encryption type but AES-256. `what` says whose it is, because an
/// AES-256 ticket can hold an RC4 session key.
fn aes256(etype: &IntegerAsn1, what: &str) -> Result<(), Refusal> {
    let etype = number(etype);
    if etype == Some(AES256) {
        return Ok(());
    }
    let name = match etype {
        Some(1..=3) => "DES",
        Some(5 | 7 | 16) => "3DES",
        Some(17) => "AES-128",
        Some(19) => "AES-128 with SHA-256",
        Some(20) => "AES-256 with SHA-384",
        Some(23 | 24) => "RC4",
        _ => "a type we don't know",
    };
    Err(Refusal::new(
        Reason::Encryption,
        format!(
            "the {what} is {name}. Mark the account AES-256 alone, and give it a new password if \
             its own is older than that"
        ),
    ))
}

/// The host a computer account's name and realm make, in lower case. `None`
/// for an account with no `$` at its end, and for a name no host has.
fn host(client: &str, realm: &str) -> Option<String> {
    let name = client.strip_suffix('$')?;
    let plain = |c: char| c.is_ascii_graphic() && !matches!(c, '.' | '/' | '\\' | '@' | '$' | '*');
    (!name.is_empty() && name.chars().all(plain))
        .then(|| format!("{name}.{realm}").to_ascii_lowercase())
}

/// The host `client` names in a type of `kind`, or why it names none.
fn computer(client: &str, kind: &IntegerAsn1, realm: &str) -> Result<String, (Reason, String)> {
    let host = host(client, realm).ok_or_else(|| {
        let detail = format!(
            "the ticket is {}'s, which isn't a computer's",
            brief(client)
        );
        (Reason::NotAComputer, detail)
    })?;
    if number(kind) == Some(PRINCIPAL) {
        return Ok(host);
    }
    let detail = "the name in the ticket isn't the account's own";
    Err((Reason::NameType, detail.to_owned()))
}

/// A principal's name as Kerberos writes it.
fn client(name: &PrincipalName) -> String {
    let parts: Vec<&str> = name.name_string.0.0.iter().map(text).collect();
    parts.join("/")
}

fn text(text: &KerberosStringAsn1) -> &str {
    std::str::from_utf8(text.0.as_bytes()).unwrap_or_default()
}

/// A small unsigned integer, `None` for a negative or a longer one.
fn number(number: &IntegerAsn1) -> Option<u32> {
    let bytes = match number.0.as_slice() {
        [0, rest @ ..] => rest,
        [first, ..] if *first < 0x80 => &number.0,
        _ => return None,
    };
    (bytes.len() <= 4).then(|| bytes.iter().fold(0, |sum, &b| sum << 8 | u32::from(b)))
}

pub(super) fn integer(number: u32) -> IntegerAsn1 {
    IntegerAsn1::from_bytes_be_unsigned(number.to_be_bytes().to_vec())
}

pub(super) fn instant(time: &KerberosTime) -> Option<Timestamp> {
    let time = &time.0;
    let small = |part: u8| i8::try_from(part).ok();
    let time = civil::DateTime::new(
        i16::try_from(time.year()).ok()?,
        small(time.month())?,
        small(time.day())?,
        small(time.hour())?,
        small(time.minute())?,
        small(time.second())?,
        0,
    )
    .ok()?;
    TimeZone::UTC.to_timestamp(time).ok()
}
