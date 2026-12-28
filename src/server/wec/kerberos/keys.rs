// Project:   dfe-receiver
// File:      src/server/wec/kerberos/keys.rs
// Purpose:   Kerberos keys from the service account's passwords
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Keys from passwords.
//!
//! The secret holds one password a line, the current one first and the one it
//! replaced after it.

use std::fmt::{self, Debug, Formatter};

use aws_lc_rs::constant_time::verify_slices_are_equal;
use aws_lc_rs::hmac;
use picky_krb::crypto::CipherSuite;
use thiserror::Error;
use zeroize::Zeroizing;

/// The setup script signs the same text, so its check value matches ours.
const CHECK_TEXT: &[u8] = b"collector kerberos key check v1";

/// Any domain user can guess at the password offline. 43 letters and digits
/// hold 256 bits.
pub const MIN_PASSWORD: usize = 43;

/// Which password a key came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Age {
    /// The first in the secret.
    Current,
    /// The second, there until every host has a new ticket.
    Previous,
}

impl Age {
    /// The `password` label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Current => "current",
            Self::Previous => "previous",
        }
    }
}

/// Why a secret gives no keys. No variant holds any of the secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum KeyError {
    /// Nothing but white space.
    #[error("the secret holds no password")]
    Empty,
    /// One a guess could find.
    #[error("the password on line {0} has fewer than {MIN_PASSWORD} characters")]
    Short(usize),
    /// Windows would take the spaces, and an editor may have put them there.
    #[error("the password on line {0} starts or ends with a space")]
    Spaced(usize),
    /// More than the current one and the one it replaced.
    #[error("the secret holds more than two passwords")]
    TooMany,
}

/// One AES-256 key, wiped when it is dropped.
#[derive(Clone)]
pub struct Key {
    bytes: Zeroizing<Vec<u8>>,
    /// Which password it came from.
    pub age: Age,
    /// Eight hex digits that tell this key from another and give none of it.
    pub check: String,
}

impl Debug for Key {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Key")
            .field("age", &self.age)
            .field("check", &self.check)
            .finish_non_exhaustive()
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        verify_slices_are_equal(&self.bytes, &other.bytes).is_ok()
    }
}

impl Key {
    pub(super) fn new(password: &str, salt: &str, age: Age) -> Self {
        let bytes = CipherSuite::Aes256CtsHmacSha196
            .key_generator()
            .generate_key_from_password(password.as_bytes(), salt.as_bytes());
        let bytes = Zeroizing::new(bytes);
        let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA384, &bytes), CHECK_TEXT);
        let check: Vec<u8> = tag.as_ref().iter().copied().take(4).collect();
        Self {
            check: data_encoding::HEXLOWER.encode(&check),
            bytes,
            age,
        }
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// The salt Active Directory gives a user account: its realm in capitals, then
/// its name (MS-KILE 3.1.1.2).
#[must_use]
pub fn account_salt(realm: &str, account: &str) -> String {
    realm.to_uppercase() + account
}

/// The keys `secret` holds, one for each password and salt.
///
/// # Errors
///
/// [`KeyError`] for a secret with no password, a third one, or one that is short
/// or has a space at either end.
pub fn derive(secret: &str, salts: &[String]) -> Result<Vec<Key>, KeyError> {
    let mut ages = [Age::Current, Age::Previous].into_iter();
    let mut keys = Vec::with_capacity(2 * salts.len());
    // An editor on Windows leaves a byte order mark.
    let secret = secret.trim_start_matches('\u{FEFF}');
    for (line, password) in secret.lines().enumerate() {
        if password.is_empty() {
            continue;
        }
        if password.trim() != password {
            return Err(KeyError::Spaced(line + 1));
        }
        let age = ages.next().ok_or(KeyError::TooMany)?;
        if password.chars().count() < MIN_PASSWORD {
            return Err(KeyError::Short(line + 1));
        }
        keys.extend(salts.iter().map(|salt| Key::new(password, salt, age)));
    }
    if keys.is_empty() {
        return Err(KeyError::Empty);
    }
    Ok(keys)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::num::NonZeroU32;

    use aws_lc_rs::cipher::{self, EncryptingKey, UnboundCipherKey};
    use aws_lc_rs::pbkdf2;

    use super::*;

    const SALT: &str = "CORP.ACME.EXAMPLEsvc-dfe-wec";

    /// RFC 3962 section 4 with aws-lc-rs: PBKDF2, then its output encrypts the
    /// n-fold of `kerberos` (RFC 3961 A.1), and the result once more. Gives the
    /// PBKDF2 output and the key.
    fn reference(password: &[u8], salt: &[u8], rounds: u32, size: usize) -> (Vec<u8>, Vec<u8>) {
        let mut base = vec![0; size];
        let rounds = NonZeroU32::new(rounds).unwrap();
        pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA1, rounds, salt, password, &mut base);
        let algorithm = if size == 16 {
            &cipher::AES_128
        } else {
            &cipher::AES_256
        };
        let aes = EncryptingKey::ecb(UnboundCipherKey::new(algorithm, &base).unwrap()).unwrap();
        let mut block = hex("6b65726265726f737b9b5b2b93132b93");
        let mut key = Vec::new();
        while key.len() < size {
            aes.encrypt(&mut block).unwrap();
            key.extend_from_slice(&block);
        }
        (base, key)
    }

    fn hex(text: &str) -> Vec<u8> {
        data_encoding::HEXLOWER.decode(text.as_bytes()).unwrap()
    }

    /// The reference gives RFC 3962 Appendix B's AES-256 keys and MS-KILE 4.4's
    /// AES-128 one, and ours is the reference's at AD's 4,096 rounds.
    #[test]
    fn a_key_is_what_the_published_vectors_say() {
        let equals = "X".repeat(64);
        let exceeds = "X".repeat(65);
        let cases: [(&str, &[u8], u32, &str); 7] = [
            (
                "password",
                b"ATHENA.MIT.EDUraeburn",
                1,
                "fe697b52bc0d3ce14432ba036a92e65bbb52280990a2fa27883998d72af30161",
            ),
            (
                "password",
                b"ATHENA.MIT.EDUraeburn",
                2,
                "a2e16d16b36069c135d5e9d2e25f896102685618b95914b467c67622225824ff",
            ),
            (
                "password",
                b"ATHENA.MIT.EDUraeburn",
                1200,
                "55a6ac740ad17b4846941051e1e8b0a7548d93b0ab30a8bc3ff16280382b8c2a",
            ),
            (
                "password",
                &[0x12, 0x34, 0x56, 0x78, 0x78, 0x56, 0x34, 0x12],
                5,
                "97a4e786be20d81a382d5ebc96d5909cabcdadc87ca48f574504159f16c36e31",
            ),
            (
                &equals,
                b"pass phrase equals block size",
                1200,
                "89adee3608db8bc71f1bfbfe459486b05618b70cbae22092534e56c553ba4b34",
            ),
            (
                &exceeds,
                b"pass phrase exceeds block size",
                1200,
                "d78c5c9cb872a8c9dad4697f0bb5b2d21496c82beb2caeda2112fceea057401b",
            ),
            (
                "\u{1D11E}",
                b"EXAMPLE.COMpianist",
                50,
                "4b6d9839f84406df1f09cc166db4b83c571848b784a3d6bdc346589a3e393f9e",
            ),
        ];
        for (password, salt, rounds, want) in cases {
            let (_, key) = reference(password.as_bytes(), salt, rounds, 32);
            assert_eq!(key, hex(want), "{rounds} rounds, {salt:?}");
        }
        let password = "\u{FFFF}".repeat(120);
        let salt = b"DOMAIN.COMhostclient.domain.com";
        let (base, key) = reference(password.as_bytes(), salt, 1000, 16);
        assert_eq!(base, hex("c7730daa23521bc16ab83cbee3b37f41"));
        assert_eq!(key, hex("b82ee122531c2d94821ac755bccb5879"));

        let password = "a".repeat(MIN_PASSWORD);
        let ours = Key::new(&password, SALT, Age::Current);
        let (_, key) = reference(password.as_bytes(), SALT.as_bytes(), 4096, 32);
        assert_eq!(ours.bytes(), key);
    }

    #[test]
    fn a_secret_is_one_or_two_long_passwords() {
        let one = "a".repeat(MIN_PASSWORD);
        let two = "b".repeat(64);
        let short = "c".repeat(MIN_PASSWORD - 1);
        let salts = [account_salt("corp.acme.example", "svc-dfe-wec")];
        assert_eq!(salts, [SALT]);
        // (secret, the ages of its keys)
        let cases = [
            (one.clone(), Ok(vec![Age::Current])),
            (format!("\u{FEFF}{one}\r\n"), Ok(vec![Age::Current])),
            (
                format!("{two}\n{one}\n"),
                Ok(vec![Age::Current, Age::Previous]),
            ),
            (
                format!("\n{two}\n\n{one}\n"),
                Ok(vec![Age::Current, Age::Previous]),
            ),
            (String::new(), Err(KeyError::Empty)),
            ("\r\n\n".to_owned(), Err(KeyError::Empty)),
            (" \n".to_owned(), Err(KeyError::Spaced(1))),
            (format!("{two}\n {one}"), Err(KeyError::Spaced(2))),
            (format!("{two}\t"), Err(KeyError::Spaced(1))),
            (short.clone(), Err(KeyError::Short(1))),
            (format!("{one}\n{short}"), Err(KeyError::Short(2))),
            (format!("{one}\n{two}\n{one}"), Err(KeyError::TooMany)),
        ];
        for (at, (secret, want)) in cases.into_iter().enumerate() {
            let got = derive(&secret, &salts).map(|keys| keys.iter().map(|k| k.age).collect());
            assert_eq!(got, want, "case {at}");
        }

        let salts = [SALT.to_owned(), "CORP.ACME.EXAMPLEold-name".to_owned()];
        let keys = derive(&format!("{one}\n{two}"), &salts).unwrap();
        let first: Vec<usize> = keys
            .iter()
            .filter_map(|key| keys.iter().position(|other| other == key))
            .collect();
        assert_eq!(first, [0, 1, 2, 3], "four keys and no two alike");
    }

    /// The setup script's own worked example, so neither side can change alone.
    #[test]
    fn a_password_gives_the_setup_scripts_key_and_check_value() {
        let password = "Fa1rDinkum".repeat(6) + "Ab12";
        let salts = [account_salt("corp.example.com", "svc-wec")];
        assert_eq!(salts, ["CORP.EXAMPLE.COMsvc-wec"]);
        let keys = derive(&password, &salts).unwrap();
        assert_eq!(
            keys[0].bytes(),
            hex("b58214c655983ec3d64cf22be7045113921650e41f223ad57da789da2438fb0d")
        );
        assert_eq!(
            format!("{:?}", keys[0]),
            r#"Key { age: Current, check: "96dba797", .. }"#,
            "and the key itself reaches no log"
        );
    }
}
