// Project:   dfe-receiver
// File:      src/server/wec/kerberos/mod.rs
// Purpose:   Sign a Windows host in with the Kerberos ticket in its request
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kerberos sign-in, in the `Authorization: Negotiate` header of RFC 4559.
//!
//! Every request brings its own token and nothing carries over to the next, so
//! there is no signed-in connection to keep or to steal.

mod keys;
#[cfg(test)]
pub(crate) mod maker;
mod replay;
mod spnego;
mod ticket;

use data_encoding::BASE64;
use http::HeaderValue;

pub use keys::{Age, Key, KeyError, MIN_PASSWORD, account_salt, derive};
pub use replay::Replays;
pub use spnego::MAX_TOKEN;
pub use ticket::{Check, Checked, Connection, Realm};

use super::identity::{Reason, Refusal};

const SCHEME: &str = "Negotiate";

/// The token in an `Authorization` header.
fn token(header: Option<&HeaderValue>) -> Result<Vec<u8>, Refusal> {
    let header = header.ok_or_else(|| Refusal::new(Reason::NoToken, "no token"))?;
    let header = header.to_str().unwrap_or_default().trim();
    let (scheme, token) = header.split_once(' ').unwrap_or((header, ""));
    if !scheme.eq_ignore_ascii_case(SCHEME) {
        return Err(Refusal::new(
            Reason::NoTicket,
            "the host signs in some other way",
        ));
    }
    if token.is_empty() {
        return Err(Refusal::new(Reason::NoToken, "no token"));
    }
    BASE64
        .decode(token.trim().as_bytes())
        .map_err(|_| Refusal::new(Reason::Malformed, "the token isn't base64"))
}

/// Sign in the host that sent `header`, and the `WWW-Authenticate` its answer
/// has, whatever that answer is. `allow` says whether the row at that place
/// takes that host.
pub fn sign_in(
    header: Option<&HeaderValue>,
    check: &Check<'_>,
    allow: impl FnOnce(usize, &str) -> Result<(), Refusal>,
    replays: &Replays,
) -> (Result<Checked, Refusal>, HeaderValue) {
    let mut mech = None;
    let mut result = token(header).and_then(|token| {
        let opened = spnego::open(&token)?;
        mech = Some(opened.mech);
        let mut checked = check.run(&opened.ap_req, allow)?;
        replays
            .take(&checked.host, checked.token, check.now, check.skew)
            .map_err(|reason| {
                let detail = match reason {
                    Reason::Replayed => "the token was used before",
                    Reason::BeforeStart => "the token was made before this receiver started",
                    Reason::NoRoom => "all hosts together have sent more tokens than we remember",
                    _ => "the host has sent more tokens than we remember",
                };
                let refusal = Refusal::new(reason, detail).from(&checked.host);
                let is_good = reason == Reason::NoRoom;
                refusal.answered(checked.half.take().filter(|_| is_good))
            })?;
        Ok(checked)
    });
    let half = match &mut result {
        Ok(checked) => Some(checked.half.take()),
        Err(refusal) => refusal.half.take().map(Some),
    };
    let answer = half
        .zip(mech)
        .and_then(|(half, mech)| spnego::answer(mech, half))
        .map(|token| format!("{SCHEME} {}", BASE64.encode(&token)))
        .and_then(|value| HeaderValue::try_from(value).ok())
        .unwrap_or(HeaderValue::from_static(SCHEME));
    (result, answer)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use http::StatusCode;
    use jiff::{SignedDuration, Timestamp};
    use scalo::memory::{MemoryGuard, MemoryGuardConfig};

    use super::maker::{self, Answer, SignIn, password};
    use super::*;

    fn connection(name: &str) -> Connection {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        let certificate = rcgen::CertificateParams::new(vec![name.to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        Connection::new("::ffff:192.0.2.7".parse().unwrap(), certificate.der())
    }

    fn realm(name: &str, passwords: &str) -> Arc<Realm> {
        let salts = vec![account_salt(name, maker::ACCOUNT)];
        let keys = if passwords.is_empty() {
            Vec::new()
        } else {
            derive(passwords, &salts).unwrap()
        };
        Arc::new(Realm {
            name: name.to_owned(),
            account: maker::ACCOUNT.to_owned(),
            salts,
            keys,
            read: [0; 32],
        })
    }

    fn replays(started: Timestamp) -> Replays {
        let guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));
        Replays::new(&guard, Some(started))
    }

    /// Whether our answer to a refusal is the scheme alone, or our half as well.
    #[derive(Debug, PartialEq, Eq)]
    enum Holds {
        Asked,
        Half,
    }

    type Change = Box<dyn Fn(&mut SignIn)>;
    type Want = Result<Age, (Reason, u16, Holds, &'static str)>;

    /// Every way a ticket goes wrong, with no domain controller.
    #[test]
    #[expect(clippy::too_many_lines, reason = "one table")]
    fn a_host_signs_in_with_a_ticket_and_with_nothing_less() {
        let now: Timestamp = "2026-12-27T01:02:03.5Z".parse().unwrap();
        let both = format!("{}\n{}", password('b'), password('a'));
        let realms = [
            realm("corp.acme.example", &both),
            realm("OTHER.ACME.EXAMPLE", ""),
        ];
        let connection = connection("WEC.corp.acme.example");
        let refused = |reason, status, holds, detail| Err((reason, status, holds, detail));
        let malformed = |detail| refused(Reason::Malformed, 401, Holds::Asked, detail);
        let encryption = |detail| refused(Reason::Encryption, 401, Holds::Asked, detail);
        let binding = |detail| refused(Reason::Binding, 401, Holds::Asked, detail);
        // (case, what differs from a good sign-in, what it gets)
        let cases: Vec<(&str, Change, Want)> = vec![
            ("the password before", Box::new(|_| {}), Ok(Age::Previous)),
            (
                "the password now",
                Box::new(|s| s.password = password('b')),
                Ok(Age::Current),
            ),
            (
                "a clock 299 s behind",
                Box::new(|s| s.now -= SignedDuration::from_secs(299)),
                Ok(Age::Previous),
            ),
            (
                "a clock 301 s behind",
                Box::new(|s| s.now -= SignedDuration::from_secs(301)),
                refused(Reason::Clock, 401, Holds::Asked, "301 s behind"),
            ),
            (
                "a clock 301 s ahead",
                Box::new(|s| s.now += SignedDuration::from_secs(301)),
                refused(Reason::Clock, 401, Holds::Asked, "300 s ahead of"),
            ),
            (
                "NTLM first",
                Box::new(|s| s.mechs = vec![maker::NTLM, maker::KERBEROS]),
                refused(Reason::NoTicket, 401, Holds::Asked, "first choice"),
            ),
            (
                "the key of another password",
                Box::new(|s| s.password = password('c')),
                refused(
                    Reason::Key,
                    401,
                    Holds::Asked,
                    "account svc-dfe-wec, salt CORP.ACME.EXAMPLEsvc-dfe-wec",
                ),
            ),
            (
                "a realm no row has",
                Box::new(|s| s.realm = "X.EXAMPLE"),
                refused(Reason::Key, 401, Holds::Asked, "realm X.EXAMPLE"),
            ),
            (
                "a row with no keys yet",
                Box::new(|s| s.realm = "OTHER.ACME.EXAMPLE"),
                refused(Reason::NotReady, 503, Holds::Asked, "haven't been read"),
            ),
            (
                "an RC4 ticket",
                Box::new(|s| s.ticket_type = 23),
                encryption("the ticket is RC4"),
            ),
            (
                "a DES ticket",
                Box::new(|s| s.ticket_type = 3),
                encryption("the ticket is DES"),
            ),
            (
                "an AES-128 ticket",
                Box::new(|s| s.ticket_type = 17),
                encryption("the ticket is AES-128"),
            ),
            (
                "an RC4 session key",
                Box::new(|s| s.session_type = 23),
                encryption("the session key is RC4"),
            ),
            (
                "an RC4 authenticator",
                Box::new(|s| s.authenticator_type = 23),
                encryption("the authenticator is RC4"),
            ),
            (
                "an AES-128 subkey",
                Box::new(|s| s.subkey_type = Some(17)),
                encryption("the subkey is AES-128"),
            ),
            (
                "no subkey",
                Box::new(|s| s.subkey_type = None),
                Ok(Age::Previous),
            ),
            (
                "an expired ticket",
                Box::new(|s| s.life = (-36_000, -301)),
                refused(Reason::Expired, 401, Holds::Asked, "has expired"),
            ),
            (
                "a ticket for tomorrow",
                Box::new(|s| s.life = (301, 36_000)),
                refused(Reason::NotStarted, 401, Holds::Asked, "can't be used yet"),
            ),
            (
                "a ticket marked invalid",
                Box::new(|s| s.flags = 0x41),
                refused(Reason::NotStarted, 401, Holds::Asked, "can't be used yet"),
            ),
            (
                "a binding to another certificate",
                Box::new(|s| s.binding = Some([9; 16])),
                binding("another TLS connection"),
            ),
            (
                "a binding of zeros",
                Box::new(|s| s.binding = Some([0; 16])),
                binding("no connection"),
            ),
            (
                "no checksum",
                Box::new(|s| s.binding = None),
                binding("no connection"),
            ),
            (
                "a checksum of another kind",
                Box::new(|s| s.checksum_type = 16),
                binding("no connection"),
            ),
            (
                "a checksum cut before its flags",
                Box::new(|s| s.checksum_len = 23),
                binding("no connection"),
            ),
            (
                "credentials it delegates",
                Box::new(|s| s.checksum_len = 900),
                Ok(Age::Previous),
            ),
            (
                "a user",
                Box::new(|s| (s.client, s.claims) = ("alice", "alice")),
                refused(Reason::NotAComputer, 403, Holds::Half, "isn't a computer's"),
            ),
            (
                "a name no computer has",
                Box::new(|s| (s.client, s.claims) = ("SRV1.X$", "SRV1.X$")),
                refused(Reason::NotAComputer, 403, Holds::Half, "isn't a computer's"),
            ),
            (
                "a name that isn't its account's own",
                Box::new(|s| s.name_type = 10),
                refused(
                    Reason::NameType,
                    403,
                    Holds::Half,
                    "isn't the account's own",
                ),
            ),
            (
                "an authenticator of another host",
                Box::new(|s| s.claims = "SRV2$"),
                malformed("names another host"),
            ),
            (
                "a host of another domain",
                Box::new(|s| s.from = "OTHER.ACME.EXAMPLE"),
                refused(Reason::Realm, 403, Holds::Asked, "a row of its own"),
            ),
            (
                "a ticket that crossed another domain",
                Box::new(|s| s.transited = b"X.EXAMPLE"),
                refused(Reason::Realm, 403, Holds::Asked, "crossed another domain"),
            ),
            (
                "a ticket for another service",
                Box::new(|s| s.service = &["cifs", "wec.corp.acme.example"]),
                refused(Reason::Service, 401, Holds::Asked, "cifs/wec"),
            ),
            (
                "a ticket for another name",
                Box::new(|s| s.service = &["http", "wec.x.example"]),
                refused(Reason::Service, 401, Holds::Asked, "http/wec.x.example"),
            ),
            (
                "a ticket for no name",
                Box::new(|s| s.service = &["http"]),
                refused(Reason::Service, 401, Holds::Asked, "for http"),
            ),
            (
                "a user-to-user ticket",
                Box::new(|s| s.options = 0x60),
                malformed("user-to-user"),
            ),
            (
                "Kerberos 4",
                Box::new(|s| s.version = 4),
                malformed("Kerberos 5"),
            ),
            (
                "the host's own address among others",
                Box::new(|s| s.addresses = vec![(2, vec![192, 0, 2, 1]), (2, vec![192, 0, 2, 7])]),
                Ok(Age::Previous),
            ),
            (
                "another host's address",
                Box::new(|s| s.addresses = vec![(2, vec![192, 0, 2, 1])]),
                refused(Reason::Address, 401, Holds::Asked, "192.0.2.7"),
            ),
            (
                "an address of another kind with the same bytes",
                Box::new(|s| s.addresses = vec![(20, vec![192, 0, 2, 7])]),
                refused(Reason::Address, 401, Holds::Asked, "192.0.2.7"),
            ),
        ];
        for (case, change, want) in cases {
            let mut sign_in = SignIn::new(now, connection.bindings[1]);
            change(&mut sign_in);
            let check = Check {
                realms: &realms,
                connection: &connection,
                skew: SignedDuration::from_secs(300),
                now,
            };
            let replays = replays(now - SignedDuration::from_secs(600));
            let (got, header) =
                super::sign_in(Some(&sign_in.header()), &check, |_, _| Ok(()), &replays);
            let answer = maker::read(&header);
            match (got, want) {
                (Ok(got), Ok(age)) => {
                    assert_eq!((got.row, got.age), (0, age), "{case}");
                    assert_eq!(got.host, "srv1.corp.acme.example", "{case}");
                    assert_eq!(got.token.0, sign_in.made(), "{case}");
                    assert_eq!(answer, Answer::Half(sign_in.made()), "{case}");
                }
                (Err(got), Err((reason, status, holds, detail))) => {
                    assert_eq!(got.reason, reason, "{case}: {}", got.detail);
                    assert_eq!(got.reason.status(), StatusCode::from_u16(status).unwrap());
                    assert!(got.detail.contains(detail), "{case}: {}", got.detail);
                    // Only a computer's name is kept, and in one spelling.
                    let is_computer = reason != Reason::NotAComputer;
                    let is_kept = |own: String| is_computer && own.starts_with("srv1");
                    assert!(got.host.is_none_or(is_kept), "{case}");
                    let want = match holds {
                        Holds::Asked => Answer::Asked,
                        Holds::Half => Answer::Half(sign_in.made()),
                    };
                    assert_eq!(answer, want, "{case}");
                }
                (got, want) => panic!("{case}: {got:?}, not {want:?}"),
            }
        }
    }

    /// The key a ticket needs may be the one that hasn't been read.
    #[test]
    fn an_unread_row_holds_up_no_other_of_its_realm() {
        let now: Timestamp = "2026-12-27T01:02:03.5Z".parse().unwrap();
        let connection = connection("wec.corp.acme.example");
        let (read, unread) = (password('a'), String::new());
        for passwords in [[&read, &unread], [&unread, &read]] {
            let realms = passwords.map(|own| realm("CORP.ACME.EXAMPLE", own));
            let check = Check {
                realms: &realms,
                connection: &connection,
                skew: SignedDuration::from_secs(300),
                now,
            };
            for (sent, want) in [('a', None), ('c', Some(Reason::NotReady))] {
                let mut sign_in = SignIn::new(now, connection.bindings[1]);
                sign_in.password = password(sent);
                let replays = replays(now - SignedDuration::from_secs(600));
                let header = sign_in.header();
                let (got, _) = super::sign_in(Some(&header), &check, |_, _| Ok(()), &replays);
                assert_eq!(got.err().map(|refusal| refusal.reason), want, "{sent}");
            }
        }
    }

    /// The token round the ticket, from the header down.
    #[test]
    fn a_token_is_one_kerberos_message_in_a_negotiate_header() {
        let now: Timestamp = "2026-12-27T01:02:03.5Z".parse().unwrap();
        let realms = [realm("CORP.ACME.EXAMPLE", &password('a'))];
        let connection = connection("wec.corp.acme.example");
        let good = SignIn::new(now, connection.bindings[0]);
        let whole = good.token();
        let sized = |len: usize| {
            let mut sign_in = good.clone();
            sign_in.groups = len - 1000;
            sign_in.groups += len - sign_in.token().len();
            let token = sign_in.token();
            assert_eq!(token.len(), len);
            Some(maker::header(&token))
        };
        let text = |text: &str| Some(HeaderValue::from_str(text).unwrap());
        let token = |token: &[u8]| Some(maker::header(token));
        let mut other_mech = good.ap_req();
        other_mech.splice(..0, [0x60, 0x03, 0x06, 0x01, 0x2A]);
        // (case, header, `None` when it signs in)
        let cases = [
            ("no header", None, Some(Reason::NoToken)),
            ("no token", text("Negotiate"), Some(Reason::NoToken)),
            ("a space", text("Negotiate "), Some(Reason::NoToken)),
            ("a password", text("Basic YTpi"), Some(Reason::NoTicket)),
            ("not base64", text("Negotiate %%%"), Some(Reason::Malformed)),
            ("bare NTLM", token(b"NTLMSSP\0\x01"), Some(Reason::NoTicket)),
            (
                "NTLM where the ticket goes",
                token(&good.offer(b"NTLMSSP\0\x01".to_vec())),
                Some(Reason::NoTicket),
            ),
            (
                "another message where the ticket goes",
                token(&good.offer(other_mech)),
                Some(Reason::Malformed),
            ),
            (
                "a ticket in no wrapping",
                token(&good.ap_req()),
                Some(Reason::Malformed),
            ),
            ("nothing", token(&[]), Some(Reason::NoToken)),
            (
                "a length past the end",
                token(&[0x60, 0x84, 0xFF, 0xFF, 0xFF, 0xFF, 0x06]),
                Some(Reason::Malformed),
            ),
            (
                "one cut short",
                token(&whole[..whole.len() - 1]),
                Some(Reason::Malformed),
            ),
            ("one byte over", sized(48_001), Some(Reason::TooLarge)),
            ("the largest", sized(48_000), None),
            (
                "the scheme in capitals",
                Some(
                    maker::header(&whole)
                        .to_str()
                        .unwrap()
                        .replacen("Negotiate", "NEGOTIATE", 1)
                        .parse()
                        .unwrap(),
                ),
                None,
            ),
        ];
        let check = Check {
            realms: &realms,
            connection: &connection,
            skew: SignedDuration::from_secs(300),
            now,
        };
        for (case, header, want) in cases {
            let replays = replays(now - SignedDuration::from_secs(600));
            let (got, answer) = super::sign_in(header.as_ref(), &check, |_, _| Ok(()), &replays);
            assert_eq!(got.err().map(|refusal| refusal.reason), want, "{case}");
            let half = matches!(maker::read(&answer), Answer::Half(_));
            assert_eq!(half, want.is_none(), "{case}");
        }
    }

    /// After the ticket: what the row says, then the clock, then the memory.
    #[test]
    fn a_row_is_asked_before_the_clock_and_a_token_is_taken_once() {
        let now: Timestamp = "2026-12-27T01:02:03.5Z".parse().unwrap();
        let realms = [realm("CORP.ACME.EXAMPLE", &password('a'))];
        let connection = connection("wec.corp.acme.example");
        let check = Check {
            realms: &realms,
            connection: &connection,
            skew: SignedDuration::from_secs(300),
            now,
        };
        let good = SignIn::new(now, connection.bindings[2]);
        let mut late = good.clone();
        late.now -= SignedDuration::from_secs(400);
        let mut before = good.clone();
        before.now -= SignedDuration::from_secs(200);
        let replays = replays(now - SignedDuration::from_secs(100));
        // (case, sign-in, whether the row takes it, what it gets)
        let half = |sign_in: &SignIn| Answer::Half(sign_in.made());
        let cases = [
            (
                "a wrong clock the row doesn't take",
                &late,
                false,
                Some(Reason::Realm),
                half(&late),
            ),
            (
                "a wrong clock",
                &late,
                true,
                Some(Reason::Clock),
                Answer::Asked,
            ),
            (
                "refused, so not remembered",
                &good,
                false,
                Some(Reason::Realm),
                half(&good),
            ),
            ("the first time", &good, true, None, half(&good)),
            (
                "the second",
                &good,
                true,
                Some(Reason::Replayed),
                Answer::Asked,
            ),
            (
                "made before we started",
                &before,
                true,
                Some(Reason::BeforeStart),
                Answer::Asked,
            ),
        ];
        let mut first = None;
        for (case, sign_in, takes, want, answer) in cases {
            // The same bytes, because sealing twice makes two tokens.
            let header = if std::ptr::eq(sign_in, &raw const good) {
                first.get_or_insert_with(|| good.header()).clone()
            } else {
                sign_in.header()
            };
            let allow = |row, host: &str| {
                assert_eq!((row, host), (0, "srv1.corp.acme.example"));
                if takes {
                    Ok(())
                } else {
                    Err(Refusal::new(Reason::Realm, "not this one"))
                }
            };
            let (got, sent) = super::sign_in(Some(&header), &check, allow, &replays);
            assert_eq!(got.err().map(|refusal| refusal.reason), want, "{case}");
            assert_eq!(maker::read(&sent), answer, "{case}");
        }
    }
}
