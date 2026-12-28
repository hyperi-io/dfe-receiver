// Project:   dfe-receiver
// File:      src/server/wec/kerberos/maker.rs
// Purpose:   Tests: the sign-in header a Windows host would send
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A domain controller and a host in one, so no test needs either.

#![allow(clippy::unwrap_used)]

use std::num::NonZeroU32;

use data_encoding::BASE64;
use http::HeaderValue;
use jiff::tz::TimeZone;
use jiff::{SignedDuration, Timestamp};
use picky_asn1::bit_string::BitString;
use picky_asn1::date::Date;
use picky_asn1::restricted_string::Ia5String;
use picky_asn1::wrapper::{
    Asn1SequenceOf, BitStringAsn1, ExplicitContextTag0, OctetStringAsn1, Optional,
};
use picky_asn1_der::{Asn1RawDer, from_bytes, to_vec};
use picky_krb::crypto::CipherSuite;
use picky_krb::data_types::{
    Authenticator, AuthenticatorInner, AuthorizationDataInner, Checksum, EncApRepPart,
    EncTicketPart, EncTicketPartInner, EncryptedData, EncryptionKey, HostAddress,
    KerberosStringAsn1, KerberosTime, PrincipalName, Ticket, TicketInner, TransitedEncoding,
};
use picky_krb::gss_api::{NegTokenInit, NegTokenTarg1};
use picky_krb::messages::{ApRep, ApReq, ApReqInner};

use super::spnego;
use super::ticket::{Binding, instant, integer};
use super::{Age, Key, account_salt};

pub(crate) const REALM: &str = "CORP.ACME.EXAMPLE";
pub(crate) const ACCOUNT: &str = "svc-dfe-wec";

/// A password long enough to load, one for each `seed`.
pub(crate) fn password(seed: char) -> String {
    seed.to_string().repeat(64)
}

/// A host's request to sign in, good until a test changes it.
#[derive(Clone)]
pub(crate) struct SignIn {
    /// The time on the host's clock.
    pub(crate) now: Timestamp,
    pub(crate) password: String,
    /// The realm of the ticket, which is our account's.
    pub(crate) realm: &'static str,
    pub(crate) service: &'static [&'static str],
    /// The realm of the host.
    pub(crate) from: &'static str,
    pub(crate) client: &'static str,
    /// The type of that name.
    pub(crate) name_type: u32,
    /// Who the authenticator says it is.
    pub(crate) claims: &'static str,
    pub(crate) transited: &'static [u8],
    pub(crate) flags: u8,
    /// Seconds from `now` to the ticket's start and end.
    pub(crate) life: (i64, i64),
    pub(crate) ticket_type: u32,
    pub(crate) session_type: u32,
    pub(crate) authenticator_type: u32,
    pub(crate) subkey_type: Option<u32>,
    pub(crate) binding: Option<Binding>,
    pub(crate) checksum_type: u32,
    pub(crate) checksum_len: usize,
    /// The first byte of `ap-options`.
    pub(crate) options: u8,
    pub(crate) version: u32,
    /// The addresses the ticket lists, each with its type.
    pub(crate) addresses: Vec<(u32, Vec<u8>)>,
    /// How many bytes of groups the ticket has.
    pub(crate) groups: usize,
    /// The mechanisms it offers, in order.
    pub(crate) mechs: Vec<&'static [u8]>,
}

const MICROS: u32 = 250_000;
const SESSION: [u8; 32] = [7; 32];
pub(crate) const NTLM: &[u8] = &[
    0x06, 0x0A, 0x2B, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0A,
];
pub(crate) const KERBEROS: &[u8] = &[
    0x06, 0x09, 0x2A, 0x86, 0x48, 0x86, 0xF7, 0x12, 0x01, 0x02, 0x02,
];
const MS_KERBEROS: &[u8] = &[
    0x06, 0x09, 0x2A, 0x86, 0x48, 0x82, 0xF7, 0x12, 0x01, 0x02, 0x02,
];

impl SignIn {
    pub(crate) fn new(now: Timestamp, binding: Binding) -> Self {
        Self {
            now,
            password: password('a'),
            realm: REALM,
            service: &["HTTP", "wec.corp.acme.example"],
            from: REALM,
            client: "SRV1$",
            name_type: 1,
            claims: "SRV1$",
            transited: &[],
            flags: 0x40,
            life: (-60, 36_000),
            ticket_type: 18,
            session_type: 18,
            authenticator_type: 18,
            subkey_type: Some(18),
            binding: Some(binding),
            checksum_type: 0x8003,
            checksum_len: 24,
            options: 0x20,
            version: 5,
            addresses: Vec::new(),
            groups: 1200,
            // The order a real host uses.
            mechs: vec![MS_KERBEROS, KERBEROS, NTLM],
        }
    }

    fn at(&self, seconds: i64) -> KerberosTime {
        let at = TimeZone::UTC.to_datetime(self.now + SignedDuration::from_secs(seconds));
        let small = |part: i8| u8::try_from(part).unwrap();
        let (year, month, day) = (at.year(), small(at.month()), small(at.day()));
        let (hour, minute, second) = (small(at.hour()), small(at.minute()), small(at.second()));
        Date::new(
            u16::try_from(year).unwrap(),
            month,
            day,
            hour,
            minute,
            second,
        )
        .unwrap()
        .into()
    }

    /// The time in its authenticator.
    pub(crate) fn made(&self) -> Timestamp {
        Timestamp::from_second(self.now.as_second()).unwrap()
            + SignedDuration::from_micros(MICROS.into())
    }

    pub(crate) fn ap_req(&self) -> Vec<u8> {
        let ticket = EncTicketPart::from(EncTicketPartInner {
            flags: BitStringAsn1::from(BitString::with_bytes(vec![self.flags, 0xA1, 0, 0])).into(),
            key: key(self.session_type).into(),
            crealm: string(self.from).into(),
            cname: name(self.name_type, &[self.client]).into(),
            transited: TransitedEncoding {
                tr_type: integer(1).into(),
                contents: OctetStringAsn1(self.transited.to_vec()).into(),
            }
            .into(),
            auth_time: self.at(self.life.0).into(),
            starttime: Optional(Some(self.at(self.life.0).into())),
            endtime: self.at(self.life.1).into(),
            renew_till: Optional(Some(self.at(700_000).into())),
            caddr: Optional((!self.addresses.is_empty()).then(|| {
                let addresses = self.addresses.iter().map(|(kind, address)| HostAddress {
                    addr_type: integer(*kind).into(),
                    address: OctetStringAsn1(address.clone()).into(),
                });
                Asn1SequenceOf(addresses.collect()).into()
            })),
            authorization_data: Optional(Some(
                Asn1SequenceOf(vec![AuthorizationDataInner {
                    ad_type: integer(1).into(),
                    ad_data: OctetStringAsn1(vec![0x5A; self.groups]).into(),
                }])
                .into(),
            )),
        });
        let authenticator = Authenticator::from(AuthenticatorInner {
            authenticator_vno: integer(5).into(),
            crealm: string(self.from).into(),
            cname: name(1, &[self.claims]).into(),
            cksum: Optional(self.binding.map(|binding| {
                let mut sum = 16_u32.to_le_bytes().to_vec();
                sum.extend_from_slice(&binding);
                sum.extend_from_slice(&0x2_u32.to_le_bytes());
                sum.resize(self.checksum_len, 0);
                Checksum {
                    cksumtype: integer(self.checksum_type).into(),
                    checksum: OctetStringAsn1(sum).into(),
                }
                .into()
            })),
            cusec: integer(MICROS).into(),
            ctime: self.at(0).into(),
            subkey: Optional(self.subkey_type.map(|etype| key(etype).into())),
            seq_number: Optional(Some(integer(1).into())),
            authorization_data: Optional(None),
        });
        let service = Key::new(
            &self.password,
            &account_salt(self.realm, ACCOUNT),
            Age::Current,
        );
        to_vec(&ApReq::from(ApReqInner {
            pvno: integer(self.version).into(),
            msg_type: integer(14).into(),
            ap_options: BitStringAsn1::from(BitString::with_bytes(vec![self.options, 0, 0, 0]))
                .into(),
            ticket: Ticket::from(TicketInner {
                tkt_vno: integer(5).into(),
                realm: string(self.realm).into(),
                sname: name(2, self.service).into(),
                enc_part: seal(
                    service.bytes(),
                    2,
                    self.ticket_type,
                    &to_vec(&ticket).unwrap(),
                )
                .into(),
            })
            .into(),
            authenticator: seal(
                &SESSION,
                11,
                self.authenticator_type,
                &to_vec(&authenticator).unwrap(),
            )
            .into(),
        }))
        .unwrap()
    }

    pub(crate) fn token(&self) -> Vec<u8> {
        self.offer(spnego::frame([1, 0], &self.ap_req()).unwrap())
    }

    /// The first token of a host with `message` for its first mechanism.
    pub(crate) fn offer(&self, message: Vec<u8>) -> Vec<u8> {
        let mechs = self.mechs.iter().map(|der| from_bytes(der).unwrap());
        let offer = to_vec(&ExplicitContextTag0(NegTokenInit {
            mech_types: Optional(Some(Asn1SequenceOf(mechs.collect()).into())),
            req_flags: Optional(None),
            mech_token: Optional(Some(OctetStringAsn1(message).into())),
            mech_list_mic: Optional(None),
        }))
        .unwrap();
        let mut inside = vec![0x06, 0x06, 0x2B, 0x06, 0x01, 0x05, 0x05, 0x02];
        inside.extend(offer);
        to_vec(&picky_asn1_der::application_tag::ApplicationTag::<
            Asn1RawDer,
            0,
        >(Asn1RawDer(inside)))
        .unwrap()
    }

    pub(crate) fn header(&self) -> HeaderValue {
        header(&self.token())
    }
}

pub(crate) fn header(token: &[u8]) -> HeaderValue {
    HeaderValue::try_from(format!("Negotiate {}", BASE64.encode(token))).unwrap()
}

/// What a host finds in our `WWW-Authenticate`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    /// The word alone.
    Asked,
    /// Its own time back under its session key, seconds and microseconds.
    Half(Timestamp),
}

pub(crate) fn read(header: &HeaderValue) -> Answer {
    let header = header.to_str().unwrap();
    let Some(token) = header.strip_prefix("Negotiate ") else {
        assert_eq!(header, "Negotiate");
        return Answer::Asked;
    };
    let token = BASE64.decode(token.as_bytes()).unwrap();
    let token: NegTokenTarg1 = from_bytes(&token).unwrap();
    let state = token.0.neg_result.0.unwrap().0.0;
    let inner = token.0.response_token.0.unwrap().0.0;
    let (_, message) = spnego::unframe(&inner).unwrap();
    let time = |time, micros: &[u8]| {
        let micros = micros.iter().fold(0, |sum, &b| sum << 8 | i64::from(b));
        instant(time).unwrap() + SignedDuration::from_micros(micros)
    };
    match message.split_first_chunk::<2>().unwrap() {
        ([2, 0], half) => {
            assert_eq!(state, [0x0A, 1, 0], "accept-completed");
            let half: ApRep = from_bytes(half).unwrap();
            let plain = CipherSuite::Aes256CtsHmacSha196
                .decryptor(&SESSION, NonZeroU32::new(12).unwrap())
                .unwrap()
                .decrypt(&half.0.enc_part.0.cipher.0.0)
                .unwrap();
            let half: EncApRepPart = from_bytes(&plain).unwrap();
            Answer::Half(time(&half.0.ctime.0, &half.0.cusec.0.0))
        }
        (id, _) => panic!("message {id:?}"),
    }
}

fn string(text: &str) -> KerberosStringAsn1 {
    KerberosStringAsn1::from(Ia5String::from_string(text.to_owned()).unwrap())
}

fn name(kind: u32, parts: &[&str]) -> PrincipalName {
    let parts: Vec<_> = parts.iter().map(|part| string(part)).collect();
    PrincipalName {
        name_type: integer(kind).into(),
        name_string: Asn1SequenceOf(parts).into(),
    }
}

fn key(etype: u32) -> EncryptionKey {
    EncryptionKey {
        key_type: integer(etype).into(),
        key_value: OctetStringAsn1(SESSION.to_vec()).into(),
    }
}

/// `plain` under AES-256 whatever `etype` says it is.
fn seal(key: &[u8], usage: u32, etype: u32, plain: &[u8]) -> EncryptedData {
    let sealed = CipherSuite::Aes256CtsHmacSha196
        .encryptor(key, NonZeroU32::new(usage).unwrap())
        .unwrap()
        .encrypt(plain)
        .unwrap();
    EncryptedData {
        etype: integer(etype).into(),
        kvno: Optional(Some(integer(2).into())),
        cipher: OctetStringAsn1(sealed).into(),
    }
}
