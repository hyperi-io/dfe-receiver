// Project:   dfe-receiver
// File:      src/server/wec/identity.rs
// Purpose:   Which row a Windows host signs in as, and why one is turned away
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! From a certificate or a ticket to a credential.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA256, digest};
use data_encoding::{HEXLOWER, HEXUPPER};
use http::StatusCode;
use tokio::time::timeout;
use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, UnixTime};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::server::danger::ClientCertVerifier;
use tokio_rustls::rustls::{self, CertificateError, RootCertStore};
use x509_parser::extensions::GeneralName;
use x509_parser::parse_x509_certificate;
use zeroize::Zeroizing;

use super::hash;
use super::kerberos::{Realm, account_salt, derive};
use crate::config::wec::{Names, WecIdentity, WecKerberosRow, WecListener, is_fingerprint};
use crate::config::{IngestBindingsConfig, TlsConfig};
use crate::secrets;

/// How long a file or a secret has to be read, so that one that hangs holds up
/// no other row.
const READ_WITHIN: Duration = Duration::from_secs(10);

/// What tells one content of a file or a secret from another.
pub type Hash = [u8; 32];

/// Why a host was turned away.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// It brought no token. Not a fault until no sign-in follows.
    NoToken,
    /// It brought NTLM, or an offer with no ticket in it.
    NoTicket,
    /// No key opens the ticket.
    Key,
    /// A type of encryption we don't take.
    Encryption,
    /// The ticket is for a service that isn't ours.
    Service,
    /// The ticket lists addresses and the host's isn't one.
    Address,
    /// Its clock is too far from ours.
    Clock,
    /// The ticket can't be used yet.
    NotStarted,
    /// The ticket has expired.
    Expired,
    /// The token isn't bound to this TLS connection.
    Binding,
    /// The token was used before.
    Replayed,
    /// The token was made before this replica started, so it may have been.
    BeforeStart,
    /// The host has sent more tokens than we remember.
    TooManyTokens,
    /// All hosts together have, so this one's can't be remembered.
    NoRoom,
    /// The token is over [`super::kerberos::MAX_TOKEN`].
    TooLarge,
    /// The token isn't one.
    Malformed,
    /// The row's keys haven't been read yet.
    NotReady,
    /// The ticket is from another domain, or crossed one.
    Realm,
    /// The ticket is a user's.
    NotAComputer,
    /// The ticket's name isn't the account's own.
    NameType,
    /// No row's CA signed the certificate.
    Issuer,
    /// The row doesn't take a host of that name.
    Name,
    /// The row's `denied` names it.
    Denied,
    /// Two rows take the certificate, so its events have no one org.
    TwoRows,
    /// No org is bound to the row.
    Unbound,
    /// The host's `MachineID` is longer than a name can be.
    MachineId,
}

impl Reason {
    /// The `reason` label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::NoToken | Self::NoTicket => "no_ticket",
            Self::Key => "key",
            Self::Encryption => "encryption",
            Self::Service => "service",
            Self::Address => "address",
            Self::Clock => "clock",
            Self::NotStarted => "not_started",
            Self::Expired => "expired",
            Self::Binding => "binding",
            Self::Replayed => "replayed",
            Self::BeforeStart => "before_start",
            Self::TooManyTokens => "too_many_tokens",
            Self::NoRoom => "no_room",
            Self::TooLarge => "too_large",
            Self::Malformed => "malformed",
            Self::NotReady => "not_ready",
            Self::Realm => "realm",
            Self::NotAComputer => "not_a_computer",
            Self::NameType => "name_type",
            Self::Issuer => "issuer",
            Self::Name => "name",
            Self::Denied => "denied",
            Self::TwoRows => "two_rows",
            Self::Unbound => "org_unbound",
            Self::MachineId => "machine_id",
        }
    }

    /// What the host is answered. A 401 asks it to sign in again.
    #[must_use]
    pub const fn status(self) -> StatusCode {
        match self {
            Self::NotReady | Self::NoRoom => StatusCode::SERVICE_UNAVAILABLE,
            Self::Realm
            | Self::NotAComputer
            | Self::NameType
            | Self::Issuer
            | Self::Name
            | Self::Denied
            | Self::TwoRows
            | Self::Unbound
            | Self::MachineId => StatusCode::FORBIDDEN,
            _ => StatusCode::UNAUTHORIZED,
        }
    }
}

/// A host turned away.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// The kind, as the metric counts it.
    pub reason: Reason,
    /// The rest of the log line. Never a key, a password or a token.
    pub detail: String,
    /// The computer's name in the ticket, once a key has opened it.
    pub host: Option<String>,
    /// Our half of the handshake, for a host whose ticket is good.
    pub half: Option<Vec<u8>>,
}

impl Refusal {
    pub(super) fn new(reason: Reason, detail: impl Into<String>) -> Self {
        Self {
            reason,
            detail: detail.into(),
            host: None,
            half: None,
        }
    }

    pub(super) fn from(self, host: &str) -> Self {
        Self {
            host: Some(host.to_ascii_lowercase()),
            ..self
        }
    }

    pub(super) fn answered(self, half: Option<Vec<u8>>) -> Self {
        Self { half, ..self }
    }
}

/// The DNS names in the certificate `der`, in lower case. None from one that
/// can't be read.
pub(super) fn dns_names(der: &[u8]) -> Vec<String> {
    let Ok((_, certificate)) = parse_x509_certificate(der) else {
        return Vec::new();
    };
    let Ok(Some(names)) = certificate.subject_alternative_name() else {
        return Vec::new();
    };
    names
        .value
        .general_names
        .iter()
        .filter_map(|name| match name {
            GeneralName::DNSName(name) => Some(name.to_ascii_lowercase()),
            _ => None,
        })
        .collect()
}

/// When the certificate `der` ends, in Unix seconds.
fn ends(der: &[u8]) -> Option<i64> {
    let (_, certificate) = parse_x509_certificate(der).ok()?;
    Some(certificate.validity().not_after.timestamp())
}

/// How a host signs in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignIn {
    /// With a Kerberos ticket.
    Kerberos,
    /// With a certificate, in the TLS handshake.
    Certificate,
}

impl SignIn {
    /// The `method` label, and `wec.sign_in` in a record.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Kerberos => "kerberos",
            Self::Certificate => "certificate",
        }
    }
}

/// A host one row takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedIn {
    /// The row's credential id.
    pub credential: Arc<str>,
    /// How it signed in.
    pub sign_in: SignIn,
    /// The names of its own the row takes, sorted.
    pub names: Vec<String>,
    /// When its certificate ends, in Unix seconds.
    pub expires: Option<i64>,
}

impl SignedIn {
    /// The host's name: the one it calls itself where it proved that, so two
    /// cluster nodes that share a name stay apart, else its first.
    #[must_use]
    pub fn host(&self, machine: Option<&str>) -> &str {
        let claimed = machine.and_then(|machine| {
            self.names
                .iter()
                .find(|name| name.eq_ignore_ascii_case(machine))
        });
        claimed.or(self.names.first()).map_or("", String::as_str)
    }
}

/// How the `Computer` inside an event goes with the host that sent it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostMatch {
    /// The same host.
    Full,
    /// The same computer name in another domain, as where a DNS suffix isn't
    /// the realm.
    Short,
    /// Somebody else's name, or none that can be read.
    None,
}

impl HostMatch {
    /// The value of `wec.host_match`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Short => "short",
            Self::None => "none",
        }
    }

    /// Compare `computer`, as an event has it, with the signed-in `host`.
    #[must_use]
    pub fn of(computer: &str, host: &str, sign_in: SignIn) -> Self {
        let (ours, our_domain) = host.split_once('.').unwrap_or((host, ""));
        let (theirs, domain) = computer.split_once('.').unwrap_or((computer, ""));
        // Active Directory cuts the name a ticket has at 15 characters.
        let cut = match theirs.get(..15) {
            Some(cut) if sign_in == SignIn::Kerberos && ours.len() == 15 => cut,
            _ => theirs,
        };
        if theirs.is_empty() || !cut.eq_ignore_ascii_case(ours) {
            Self::None
        } else if domain.eq_ignore_ascii_case(our_domain) {
            Self::Full
        } else {
            Self::Short
        }
    }
}

/// The CAs of one certificate row.
#[derive(Debug, Clone)]
struct Cas {
    verifier: Arc<dyn ClientCertVerifier>,
    /// Each one alone, with its SHA-1 thumbprint in hex.
    each: Vec<(Arc<dyn ClientCertVerifier>, String)>,
    /// When the first of them ends, in Unix seconds.
    ends: Option<i64>,
}

#[derive(Debug)]
struct Row {
    credential: Arc<str>,
    /// Whether `ingest_bindings` gives its events an org.
    bound: bool,
    names: Names,
    denied: Names,
    fingerprints: Vec<String>,
    /// `None` on a Kerberos row, and until its files have been read.
    cas: Option<Cas>,
}

impl Row {
    fn new(row: &WecIdentity, bindings: &IngestBindingsConfig) -> Result<Self, String> {
        let (fingerprints, denied): (Vec<_>, Vec<_>) =
            row.denied.iter().cloned().partition(|e| is_fingerprint(e));
        Ok(Self {
            credential: row.credential.as_str().into(),
            bound: bindings.credentials.contains_key(&row.credential),
            names: Names::parse(&row.names)?,
            denied: Names::parse(&denied)?,
            fingerprints: fingerprints
                .iter()
                .map(|print| print.to_ascii_lowercase())
                .collect(),
            cas: None,
        })
    }

    /// The names of `all` this row takes.
    fn take(&self, all: &[String]) -> Result<Vec<String>, Refusal> {
        if let Some(name) = all.iter().find(|name| self.denied.take(name)) {
            return Err(Refusal::new(Reason::Denied, format!("{name} is denied")));
        }
        let taken: Vec<String> = all.iter().filter(|n| self.names.take(n)).cloned().collect();
        if taken.is_empty() {
            return Err(Refusal::new(
                Reason::Name,
                format!(
                    "no pattern in the names of {} takes {}",
                    self.credential,
                    all.join(", ")
                ),
            ));
        }
        if !self.bound {
            return Err(Refusal::new(
                Reason::Unbound,
                format!(
                    "ingest_bindings.credentials has no {}, so its events have no org",
                    self.credential
                ),
            ));
        }
        Ok(taken)
    }
}

/// Why a row's secret or certificates weren't taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The row's credential id.
    pub credential: String,
    /// The reason. Never a value.
    pub error: String,
}

/// One listener's rows, as one request sees them from start to finish.
#[derive(Debug, Default)]
pub struct Rows {
    rows: Vec<Row>,
    realms: Vec<Arc<Realm>>,
}

impl Rows {
    /// Read what the rows of `listener` need. A row whose secret or files can't
    /// be used keeps what it had in `before`, and with nothing there it is closed
    /// and the others carry on.
    pub async fn load(
        listener: &WecListener,
        bindings: &IngestBindingsConfig,
        provider: &Arc<CryptoProvider>,
        before: &Self,
    ) -> (Self, Vec<Failure>) {
        let mut loaded = Self::default();
        let mut failures = Vec::new();
        let mut realms = Vec::new();
        for config in &listener.identities {
            let mut failed = |error: String| {
                failures.push(Failure {
                    credential: config.credential.clone(),
                    error,
                });
            };
            let mut row = match Row::new(config, bindings) {
                Ok(row) => row,
                Err(error) => {
                    failed(error);
                    continue;
                }
            };
            if let Some(kerberos) = &config.kerberos {
                let mut realm = Realm::of(kerberos);
                let old = before.same(&realm);
                if let Err(error) = realm.read(&kerberos.passwords_secret, old).await {
                    failed(error);
                    realm.go_back(old);
                }
                realms.push((realm, true));
            } else {
                match Cas::read(&config.ca_files, provider).await {
                    Ok(cas) => row.cas = Some(cas),
                    Err(error) => {
                        let old = before.rows.iter().find(|r| r.credential == row.credential);
                        row.cas = old.and_then(|old| old.cas.clone());
                        failed(error);
                    }
                }
            }
            loaded.rows.push(row);
        }
        // Two rows with one key can't tell whose hosts are whose. Each goes back
        // to what it had, then to nothing.
        while let Some((at, other)) = shared_key(&realms) {
            for (at, other) in [(at, other), (other, at)] {
                let credential = loaded.rows[at].credential.to_string();
                let error = format!(
                    "kerberos.passwords_secret gives a key that {} has as well",
                    loaded.rows[other].credential
                );
                let (realm, can_go_back) = &mut realms[at];
                let old = std::mem::take(can_go_back).then(|| before.same(realm));
                realm.go_back(old.flatten());
                if !failures.iter().any(|own| own.credential == credential) {
                    failures.push(Failure { credential, error });
                }
            }
        }
        loaded.realms = realms.into_iter().map(|(realm, _)| realm.into()).collect();
        (loaded, failures)
    }

    /// Whether a row is closed until its secret or its CA files can be read.
    #[must_use]
    pub fn unread(&self) -> bool {
        self.realms.iter().any(|realm| realm.keys.is_empty())
            || (self.realms.is_empty() && self.rows.iter().any(|row| row.cas.is_none()))
    }

    /// Whether the row `credential` has what it needs to take a host.
    #[must_use]
    pub fn is_open(&self, credential: &str) -> bool {
        let at = self
            .rows
            .iter()
            .position(|row| *row.credential == *credential);
        at.is_some_and(|at| {
            self.rows[at].cas.is_some()
                || self.realms.get(at).is_some_and(|own| !own.keys.is_empty())
        })
    }

    /// The realms whose tickets are taken, each in its row's place.
    #[must_use]
    pub fn realms(&self) -> &[Arc<Realm>] {
        &self.realms
    }

    /// The credential of the row at `at`.
    #[must_use]
    pub fn credential(&self, at: usize) -> Option<Arc<str>> {
        self.rows.get(at).map(|row| Arc::clone(&row.credential))
    }

    /// The SHA-1 thumbprint of the CA of the row `credential` that signed the
    /// certificate at the head of `chain`. The one that signed it itself comes
    /// before one further up.
    #[must_use]
    pub fn issuer(
        &self,
        credential: &str,
        chain: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Option<String> {
        let row = self
            .rows
            .iter()
            .find(|row| *row.credential == *credential)?;
        let each = &row.cas.as_ref()?.each;
        let (leaf, between) = chain.split_first()?;
        let signed = |between: &[CertificateDer<'_>]| {
            let mut all = each.iter();
            all.find(|(ca, _)| ca.verify_client_cert(leaf, between, now).is_ok())
        };
        let (_, thumbprint) = signed(&[]).or_else(|| signed(between))?;
        Some(thumbprint.clone())
    }

    /// Each row with CAs, and when the first of them ends, in Unix seconds.
    pub fn ca_ends(&self) -> impl Iterator<Item = (&str, i64)> {
        self.rows.iter().filter_map(|row| {
            let ends = row.cas.as_ref()?.ends?;
            Some((&*row.credential, ends))
        })
    }

    /// Whether the row at `at` takes `host`, whose ticket its key opened.
    ///
    /// # Errors
    ///
    /// The [`Refusal`] the host gets.
    pub fn allow(&self, at: usize, host: &str) -> Result<(), Refusal> {
        let gone = || Refusal::new(Reason::Key, "its row is gone");
        let row = self.rows.get(at).ok_or_else(gone)?;
        row.take(std::slice::from_ref(&host.to_owned())).map(drop)
    }

    /// The host with the certificate at the head of `chain`.
    ///
    /// # Errors
    ///
    /// The [`Refusal`] it gets, one for a host two rows take included.
    pub fn certificate(
        &self,
        chain: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<SignedIn, Refusal> {
        let mut refusal = Refusal::new(Reason::Issuer, "no row's CA signed its certificate");
        let Some((leaf, between)) = chain.split_first() else {
            return Err(refusal);
        };
        let fingerprint = HEXLOWER.encode(digest(&SHA256, leaf).as_ref());
        let mut names = dns_names(leaf);
        names.sort();
        names.dedup();
        let first = names.first().cloned();
        let mut found = None;
        for row in &self.rows {
            let Some(cas) = &row.cas else {
                continue;
            };
            if let Err(e) = cas.verifier.verify_client_cert(leaf, between, now) {
                if let rustls::Error::InvalidCertificate(
                    CertificateError::Expired | CertificateError::ExpiredContext { .. },
                ) = e
                {
                    refusal = Refusal::new(Reason::Expired, "its certificate has expired");
                }
                continue;
            }
            if row.fingerprints.contains(&fingerprint) {
                refusal = Refusal::new(Reason::Denied, format!("{fingerprint} is denied"));
                found = None;
                break;
            }
            let answer = row.take(&names);
            let takes = answer
                .as_ref()
                .map_or_else(|e| e.reason == Reason::Unbound, |_| true);
            if takes && found.is_some() {
                refusal = Refusal::new(Reason::TwoRows, "two rows take its certificate");
                found = None;
                break;
            }
            match answer {
                Ok(names) => {
                    found = Some(Ok(SignedIn {
                        credential: Arc::clone(&row.credential),
                        sign_in: SignIn::Certificate,
                        names,
                        expires: ends(leaf),
                    }));
                }
                Err(e) if takes => found = Some(Err(e)),
                // One row's `denied` holds in every row with the same CA.
                Err(e) if e.reason == Reason::Denied => {
                    refusal = e;
                    found = None;
                    break;
                }
                Err(e) => refusal = e,
            }
        }
        found.unwrap_or(Err(refusal)).map_err(|refusal| Refusal {
            host: first,
            ..refusal
        })
    }

    /// The realm of the row that was the same as `realm`'s.
    fn same(&self, realm: &Realm) -> Option<&Realm> {
        let mut all = self.realms.iter().map(|own| &**own);
        all.find(|own| {
            own.name == realm.name && own.account == realm.account && own.salts == realm.salts
        })
    }
}

/// The places of two realms that have a key in common.
fn shared_key(realms: &[(Realm, bool)]) -> Option<(usize, usize)> {
    let mut all = realms.iter().enumerate();
    all.find_map(|(at, (own, _))| {
        let mut before = realms.iter().take(at);
        let other = before.position(|(other, _)| {
            let mut keys = other.keys.iter();
            keys.any(|key| own.keys.contains(key))
        })?;
        Some((other, at))
    })
}

impl Realm {
    fn of(row: &WecKerberosRow) -> Self {
        let built = account_salt(&row.realm, &row.account);
        let given = row.salt.iter().filter(|salt| **salt != built).cloned();
        let salts = std::iter::once(built.clone()).chain(given).collect();
        Self {
            name: row.realm.clone(),
            account: row.account.clone(),
            salts,
            keys: Vec::new(),
            read: [0; 32],
        }
    }

    /// Take the keys of `old`, or none.
    fn go_back(&mut self, old: Option<&Self>) {
        self.keys = old.map_or_default(|old| old.keys.clone());
        self.read = old.map_or([0; 32], |old| old.read);
    }

    /// Read the keys from `secret`, which are those of `old` where that hasn't
    /// changed.
    async fn read(&mut self, secret: &str, old: Option<&Self>) -> Result<(), String> {
        let named = |e: String| format!("kerberos.passwords_secret: {e}");
        let text = in_time(secrets::read(secret)).await.map_err(named)?;
        let text = Zeroizing::new(text);
        let hash = hash(&[text.as_bytes()]);
        if old.is_some_and(|old| old.read == hash && !old.keys.is_empty()) {
            self.go_back(old);
            return Ok(());
        }
        let salts = self.salts.clone();
        // Each password is hashed 4,096 times.
        let keys = tokio::task::spawn_blocking(move || derive(&text, &salts));
        let keys = keys.await.map_err(|e| named(e.to_string()))?;
        self.keys = keys.map_err(|e| named(e.to_string()))?;
        self.read = hash;
        Ok(())
    }
}

/// What `read` gives within [`READ_WITHIN`].
async fn in_time<T, E: Display>(read: impl Future<Output = Result<T, E>>) -> Result<T, String> {
    match timeout(READ_WITHIN, read).await {
        Ok(read) => read.map_err(|e| e.to_string()),
        Err(_) => Err(format!("not read within {} s", READ_WITHIN.as_secs())),
    }
}

impl Cas {
    async fn read(files: &[String], provider: &Arc<CryptoProvider>) -> Result<Self, String> {
        let mut all = Vec::new();
        for file in files {
            all.extend(read_cas(file, provider).await?);
        }
        let trusts = |cas: &[CertificateDer<'static>]| {
            let mut roots = RootCertStore::empty();
            for ca in cas {
                roots
                    .add(ca.clone())
                    .map_err(|e| format!("ca_files: {e}"))?;
            }
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(provider))
                .build()
                .map_err(|e| format!("ca_files: {e}"))
        };
        let mut each = Vec::new();
        for ca in &all {
            // The protocol's label for a CA. Nothing is trusted because of it.
            let label = digest(&SHA1_FOR_LEGACY_USE_ONLY, ca);
            let label = HEXUPPER.encode(label.as_ref());
            each.push((trusts(std::slice::from_ref(ca))?, label));
        }
        Ok(Self {
            verifier: trusts(&all)?,
            each,
            ends: all.iter().filter_map(|ca| ends(ca)).min(),
        })
    }
}

/// The CAs in `file`, when `provider` can check what each has signed.
async fn read_cas(
    file: &str,
    provider: &CryptoProvider,
) -> Result<Vec<CertificateDer<'static>>, String> {
    let pem = in_time(tokio::fs::read(file))
        .await
        .map_err(|e| format!("ca_files: {file}: {e}"))?;
    let cas: Vec<_> = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("ca_files: {file}: {e}"))?;
    if cas.is_empty() {
        return Err(format!("ca_files: {file} holds no certificate"));
    }
    if !cas.iter().all(|ca| signs_for(ca, provider)) {
        return Err(format!(
            "ca_files: {file} holds a CA whose signatures this listener doesn't take. Add \
             signatures: public_pki to tls.exception"
        ));
    }
    Ok(cas)
}

/// The CA files `listener` names that can be used, each with a hash of its CAs.
pub async fn usable_cas(
    listener: &WecListener,
    provider: &CryptoProvider,
) -> BTreeMap<String, Hash> {
    let mut files = BTreeMap::new();
    for file in listener.identities.iter().flat_map(|row| &row.ca_files) {
        // The row that names one that can't be used says why.
        if !files.contains_key(file)
            && let Ok(cas) = read_cas(file, provider).await
        {
            let parts: Vec<&[u8]> = cas.iter().map(AsRef::as_ref).collect();
            files.insert(file.clone(), hash(&parts));
        }
    }
    files
}

/// A hash of the server certificate and key `tls` names, `None` where they
/// can't be read.
pub async fn server_hash(tls: &TlsConfig) -> Option<Hash> {
    let mut read = Vec::new();
    for (file, secret) in [
        (&tls.cert_file, &tls.cert_secret),
        (&tls.key_file, &tls.key_secret),
    ] {
        let part = match (file, secret) {
            (Some(file), _) => in_time(tokio::fs::read(file)).await,
            (None, Some(secret)) => in_time(secrets::read(secret)).await.map(String::into_bytes),
            (None, None) => return None,
        };
        read.push(Zeroizing::new(part.ok()?));
    }
    let parts: Vec<&[u8]> = read.iter().map(|part| part.as_slice()).collect();
    Some(hash(&parts))
}

/// Whether `provider` checks signatures made with the key of `ca`.
fn signs_for(ca: &CertificateDer<'_>, provider: &CryptoProvider) -> bool {
    let Ok((_, ca)) = parse_x509_certificate(ca) else {
        return false;
    };
    let key = ca.public_key().raw;
    let taken = provider.signature_verification_algorithms.all;
    // The key's own algorithm stands at its head, in the form each of these has it.
    taken.iter().any(|algorithm| {
        let id = algorithm.public_key_alg_id();
        key.windows(id.len()).any(|part| part == id.as_ref())
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::path::Path;

    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        PKCS_ECDSA_P256_SHA256, PKCS_ECDSA_P384_SHA384, SignatureAlgorithm,
    };
    use scalo::crypto::{CryptoProfile, KeyShare};
    use scalo::tls::ProfileSettings;

    use super::*;
    use crate::config::OrgBinding;

    fn provider() -> Arc<CryptoProvider> {
        ProfileSettings::new(CryptoProfile::default(), KeyShare::Profile).provider()
    }

    struct Ca {
        issuer: Issuer<'static, KeyPair>,
        pem: String,
    }

    fn ca(algorithm: &'static SignatureAlgorithm) -> Ca {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate_for(algorithm).unwrap();
        let pem = params.self_signed(&key).unwrap().pem();
        Ca {
            issuer: Issuer::new(params, key),
            pem,
        }
    }

    impl Ca {
        fn host(&self, names: &[&str]) -> CertificateDer<'static> {
            let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
            let mut params = CertificateParams::new(names).unwrap();
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, "cn-only.corp.acme.example");
            let key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).unwrap();
            params
                .signed_by(&key, &self.issuer)
                .unwrap()
                .der()
                .to_owned()
        }
    }

    fn row(credential: &str, ca_file: &Path, names: &[&str], denied: &[&str]) -> WecIdentity {
        WecIdentity {
            credential: credential.to_owned(),
            ca_files: vec![ca_file.to_str().unwrap().to_owned()],
            names: names.iter().map(|&name| name.to_owned()).collect(),
            denied: denied.iter().map(|&name| name.to_owned()).collect(),
            ..WecIdentity::default()
        }
    }

    fn bound(credentials: &[&str]) -> IngestBindingsConfig {
        let mut bindings = IngestBindingsConfig::default();
        for &credential in credentials {
            let binding = OrgBinding {
                orgs: vec!["acme".to_owned()],
                default_org: None,
                relay: None,
            };
            bindings.credentials.insert(credential.to_owned(), binding);
        }
        bindings
    }

    #[tokio::test]
    async fn a_certificate_signs_in_as_the_one_row_that_takes_it() {
        let dir = tempfile::tempdir().unwrap();
        let (ours, theirs) = (ca(&PKCS_ECDSA_P384_SHA384), ca(&PKCS_ECDSA_P384_SHA384));
        let (our_file, their_file) = (dir.path().join("ours.pem"), dir.path().join("theirs.pem"));
        std::fs::write(&our_file, &ours.pem).unwrap();
        std::fs::write(&their_file, &theirs.pem).unwrap();
        let stolen = ours.host(&["srv9.corp.acme.example"]);
        let print = HEXLOWER.encode(digest(&SHA256, &stolen).as_ref());
        let listener = WecListener {
            identities: vec![
                row(
                    "acme",
                    &our_file,
                    &["*.corp.acme.example"],
                    &["bad.corp.acme.example", &print],
                ),
                row("acme-lab", &our_file, &["*.lab.acme.example"], &[]),
                row("beta", &their_file, &["*.corp.beta.example"], &[]),
                row("off", &their_file, &["*.off.beta.example"], &[]),
            ],
            ..WecListener::default()
        };
        let bindings = bound(&["acme", "acme-lab", "beta"]);
        let (rows, failures) =
            Rows::load(&listener, &bindings, &provider(), &Rows::default()).await;
        assert_eq!(failures, []);

        let host = |names: &[&str]| ours.host(names);
        // (case, certificate, machine ID, the credential and host, or the reason)
        let cases = [
            (
                "one name",
                host(&["SRV1.corp.acme.example"]),
                None,
                Ok(("acme", "srv1.corp.acme.example")),
            ),
            (
                "a cluster node by what it calls itself",
                host(&["cluster.corp.acme.example", "node2.corp.acme.example"]),
                Some("NODE2.corp.acme.example"),
                Ok(("acme", "node2.corp.acme.example")),
            ),
            (
                "a claim the certificate doesn't have",
                host(&["srv2.corp.acme.example", "srv1.corp.acme.example"]),
                Some("dc1.corp.acme.example"),
                Ok(("acme", "srv1.corp.acme.example")),
            ),
            (
                "a name the row doesn't take",
                host(&["srv1.corp.acme.example", "www.other.example"]),
                Some("www.other.example"),
                Ok(("acme", "srv1.corp.acme.example")),
            ),
            (
                "the other row of the same CA",
                host(&["srv1.lab.acme.example"]),
                None,
                Ok(("acme-lab", "srv1.lab.acme.example")),
            ),
            (
                "names of two rows",
                host(&["srv1.lab.acme.example", "srv1.corp.acme.example"]),
                None,
                Err(Reason::TwoRows),
            ),
            (
                "names of two rows, one of which has no org",
                theirs.host(&["srv1.off.beta.example", "srv1.corp.beta.example"]),
                None,
                Err(Reason::TwoRows),
            ),
            (
                "a denied second name",
                host(&["srv1.corp.acme.example", "bad.corp.acme.example"]),
                None,
                Err(Reason::Denied),
            ),
            ("a denied certificate", stolen, None, Err(Reason::Denied)),
            (
                "another org's CA with our name",
                theirs.host(&["srv1.corp.acme.example"]),
                None,
                Err(Reason::Name),
            ),
            ("a CN alone", host(&[]), None, Err(Reason::Name)),
            (
                "a row no org is bound to",
                theirs.host(&["srv1.off.beta.example"]),
                None,
                Err(Reason::Unbound),
            ),
            (
                "a CA nobody listed",
                ca(&PKCS_ECDSA_P384_SHA384).host(&["srv1.corp.acme.example"]),
                None,
                Err(Reason::Issuer),
            ),
        ];
        for (case, certificate, machine, want) in cases {
            let got = rows.certificate(&[certificate], UnixTime::now());
            let got = got.as_ref();
            let got = got
                .map(|got| (&*got.credential, got.host(machine)))
                .map_err(|refusal| refusal.reason);
            assert_eq!(got, want, "{case}");
        }
        let certificate = host(&["srv1.corp.acme.example"]);
        assert_eq!(
            rows.certificate(&[], UnixTime::now()).unwrap_err().reason,
            Reason::Issuer
        );
        let later =
            UnixTime::since_unix_epoch(std::time::Duration::from_secs(u32::MAX.into()) * 40);
        assert_eq!(
            rows.certificate(std::slice::from_ref(&certificate), later)
                .unwrap_err()
                .reason,
            Reason::Expired
        );

        // A file that breaks keeps the CA in use, and what config denies still counts.
        std::fs::write(&our_file, "nothing").unwrap();
        let mut denying = listener.clone();
        denying.identities[0].denied = vec!["srv1.*".to_owned()];
        let (after, failures) = Rows::load(&denying, &bindings, &provider(), &rows).await;
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert_eq!(
            after
                .certificate(&[certificate], UnixTime::now())
                .unwrap_err()
                .reason,
            Reason::Denied
        );
        assert!(
            after
                .certificate(&[host(&["srv2.corp.acme.example"])], UnixTime::now())
                .is_ok()
        );
        let chain = [host(&["srv2.corp.acme.example"])];
        let issuer = |rows: &Rows| rows.issuer("acme", &chain, UnixTime::now());
        assert_eq!(issuer(&after), issuer(&rows));
        assert_eq!(issuer(&rows).unwrap().len(), 40);
        assert_eq!(rows.issuer("beta", &chain, UnixTime::now()), None);
    }

    #[tokio::test]
    async fn a_ca_the_listener_cant_check_is_named_with_the_way_out() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("ca.pem");
        std::fs::write(&file, ca(&PKCS_ECDSA_P256_SHA256).pem).unwrap();
        let listener = WecListener {
            identities: vec![row("acme", &file, &["*"], &[])],
            ..WecListener::default()
        };
        let load = async |provider: Arc<CryptoProvider>| {
            let before = Rows::default();
            Rows::load(&listener, &bound(&["acme"]), &provider, &before)
                .await
                .1
        };
        let failures = load(provider()).await;
        let [failure] = &failures[..] else {
            panic!("{failures:?}")
        };
        assert!(failure.error.contains("signatures: public_pki"));
        let exception = scalo::tls::TlsException::new("rsa", "a test").signatures(["public_pki"]);
        let wider = ProfileSettings::new(CryptoProfile::default(), KeyShare::Profile)
            .with_exception(&exception)
            .unwrap();
        assert_eq!(load(wider.provider()).await, []);
    }

    #[tokio::test]
    async fn a_password_that_wont_load_leaves_the_keys_in_use() {
        let dir = tempfile::tempdir().unwrap();
        let secret = dir.path().join("passwords");
        let kerberos = |realm: &str, salt: Option<&str>| WecIdentity {
            credential: realm.to_lowercase(),
            kerberos: Some(WecKerberosRow {
                realm: realm.to_owned(),
                account: "svc-dfe-wec".to_owned(),
                passwords_secret: format!("file:{}", secret.display()),
                salt: salt.map(str::to_owned),
            }),
            names: vec!["*".to_owned()],
            ..WecIdentity::default()
        };
        let listener = |identities| WecListener {
            identities,
            ..WecListener::default()
        };
        let one = listener(vec![kerberos("CORP.ACME.EXAMPLE", None)]);
        let bindings = IngestBindingsConfig::default();
        let load = async |listener: &WecListener, before: &Rows| {
            Rows::load(listener, &bindings, &provider(), before).await
        };

        std::fs::write(&secret, "x".repeat(64)).unwrap();
        let (rows, failures) = load(&one, &Rows::default()).await;
        assert_eq!(failures, []);
        assert_eq!(rows.realms()[0].keys.len(), 1);

        std::fs::write(&secret, "hunter2").unwrap();
        let (after, failures) = load(&one, &rows).await;
        assert_eq!(after.realms()[0].keys, rows.realms()[0].keys);
        assert!(failures[0].error.contains("fewer than 43"));
        assert!(!failures[0].error.contains("hunter2"));
        let (fresh, _) = load(&one, &Rows::default()).await;
        assert!(fresh.realms()[0].keys.is_empty(), "it answers 503");

        // A salt of the other realm's gives its key, and nobody knows whose it is.
        std::fs::write(&secret, "x".repeat(64)).unwrap();
        let salt = account_salt("CORP.ACME.EXAMPLE", "svc-dfe-wec");
        let (acme, beta) = ("corp.acme.example", "corp.beta.example");
        let two = listener(vec![
            kerberos("CORP.ACME.EXAMPLE", None),
            kerberos("CORP.BETA.EXAMPLE", Some(&salt)),
        ]);
        let (closed, failures) = load(&two, &Rows::default()).await;
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert!(failures[0].error.contains(beta) && failures[1].error.contains(acme));
        assert!(!closed.is_open(acme) && !closed.is_open(beta));
        // One that was open goes on with the key it had.
        std::fs::write(&secret, "y".repeat(64)).unwrap();
        let (other, _) = load(&one, &Rows::default()).await;
        std::fs::write(&secret, "x".repeat(64)).unwrap();
        for before in [&rows, &other] {
            let (after, failures) = load(&two, before).await;
            assert_eq!(failures.len(), 2, "{failures:?}");
            assert!(after.is_open(acme) && !after.is_open(beta));
            assert_eq!(after.realms()[0].keys, before.realms()[0].keys);
        }

        // One whose secret can't be read counts by the key it kept.
        let mut unread = two.clone();
        let row = unread.identities[0].kerberos.as_mut().unwrap();
        row.passwords_secret += ".gone";
        let (after, failures) = load(&unread, &rows).await;
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert!(after.is_open(acme) && !after.is_open(beta));
    }

    #[test]
    fn an_events_computer_is_held_against_the_host_that_sent_it() {
        use HostMatch::{Full, None, Short};
        use SignIn::{Certificate, Kerberos};
        const HOST: &str = "srv1.corp.acme.example";
        const CUT: &str = "a-very-long-nam.corp.acme.example";
        const LONG: &str = "A-very-long-name-1.corp.acme.example";
        for (computer, host, sign_in, want) in [
            ("SRV1.corp.acme.example", HOST, Certificate, Full),
            ("srv1.corp.acme.example", HOST, Kerberos, Full),
            (LONG, CUT, Kerberos, Full),
            (LONG, CUT, Certificate, None),
            ("a-very-long-name-1.other.example", CUT, Kerberos, Short),
            ("srv1", HOST, Kerberos, Short),
            ("srv1.dns.acme.example", HOST, Certificate, Short),
            ("srv10.corp.acme.example", HOST, Kerberos, None),
            ("dc1.corp.acme.example", HOST, Kerberos, None),
            ("", HOST, Kerberos, None),
            (".corp.acme.example", HOST, Kerberos, None),
        ] {
            let got = HostMatch::of(computer, host, sign_in);
            assert_eq!(got, want, "{computer} {host} {sign_in:?}");
        }
    }
}
