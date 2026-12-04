// Project:   dfe-receiver
// File:      src/server/tls.rs
// Purpose:   Every listener's TLS: scalo ServerTls load and handshake
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! TLS for every receiver listener.
//!
//! A listener's `tls:` block loads into a scalo [`ServerTls`]. It reads the
//! certificate, key and client CA from files or from [`crate::secrets`]
//! specs (an OpenBao field with `vault:`, a mounted Kubernetes Secret with
//! `file:`), re-reads them every `tls.refresh_interval_secs`, and runs the
//! handshake. A rotated certificate is served from the next handshake on every
//! listener built from it, with no restart.
//!
//! The listeners take TLS 1.2 senders on the `standard` profile unless the
//! site's `tls.profiles.standard` says otherwise. The sinks the receiver dials
//! read `tls.profiles` as it is, so they stay TLS 1.3 only by default.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use scalo::crypto::{CryptoProfile, TlsProfiles};
use scalo::tls::{ClientAuth, ServerTls, ServerTlsConfig, ServerTlsOptions};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::rustls::ProtocolVersion;
use tokio_rustls::server::TlsStream;
use tracing::{debug, info};

use crate::config::{ConnectionsConfig, TlsConfig};
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::secrets;

/// The mode `s` names, `None` for a value that names none.
///
/// Case-insensitive, and `require` and `request` read as `required` and
/// `optional`.
#[must_use]
pub fn parse_client_auth(s: &str) -> Option<ClientAuth> {
    match s.to_ascii_lowercase().as_str() {
        "none" => Some(ClientAuth::None),
        "required" | "require" => Some(ClientAuth::Required),
        "optional" | "request" => Some(ClientAuth::Optional),
        _ => None,
    }
}

/// Whether a listener's TLS handshake turns away a client with no certificate.
///
/// Fixed when the listener starts: a reload changes neither `tls.client_auth`
/// nor `tls.enabled` on a running listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handshake {
    /// Every client presents a certificate that chains to the configured CA.
    RequiresClientCertificate,
    /// A client may connect with no certificate, or with no TLS at all.
    AdmitsAnyClient,
}

impl Handshake {
    /// The handshake a listener built from `tls` runs.
    #[must_use]
    pub fn of(tls: &TlsConfig) -> Self {
        if tls.enabled
            && parse_client_auth(&tls.client_auth) == Some(ClientAuth::Required)
            && (!tls.ca_files.is_empty() || tls.ca_secret.is_some())
        {
            Self::RequiresClientCertificate
        } else {
            Self::AdmitsAnyClient
        }
    }
}

/// `tls.refresh_interval_secs`, else the interval scalo's `ServerTls` defaults to.
fn reload_interval_secs(tls: &TlsConfig) -> u64 {
    tls.refresh_interval_secs
        .unwrap_or_else(|| ServerTlsConfig::default().reload_interval_secs)
}

/// What a gRPC listener's handshake offers: ALPN `h2`, which gRPC clients
/// require and tonic offered itself when it ran the handshake.
#[must_use]
pub fn grpc_options() -> ServerTlsOptions {
    ServerTlsOptions {
        alpn_protocols: vec![b"h2".to_vec()],
        ..ServerTlsOptions::default()
    }
}

/// The listeners' per-profile settings: `site`, with TLS 1.2 on for `standard`
/// unless the site sets that profile itself. rsyslog on RHEL 7 and Windows
/// Server 2016 and 2019 send TLS 1.2 only.
fn listener_profiles(site: TlsProfiles, site_sets_standard: bool) -> TlsProfiles {
    if site_sets_standard {
        site
    } else {
        site.with_tls12(CryptoProfile::Standard, true)
    }
}

/// Whether `cascade` sets `tls.profiles.standard`, or a retired name scalo
/// reads as it.
fn site_sets_standard(cascade: Option<&scalo::config::Config>) -> bool {
    cascade.is_some_and(|cfg| {
        ["standard", "strong", "commercial"]
            .iter()
            .any(|name| cfg.contains(&format!("tls.profiles.{name}")))
    })
}

/// How often the TLS 1.2 line repeats for one sender address. scalo counts
/// every TLS 1.2 handshake on `tls_tls12_handshakes_total`.
const TLS12_LOG_INTERVAL: Duration = Duration::from_secs(3600);

/// Sender addresses the TLS 1.2 line remembers before it starts over.
const TLS12_LOG_SENDERS: usize = 4096;

/// Log a TLS 1.2 sender, once per [`TLS12_LOG_INTERVAL`] for each address.
fn note_tls12(peer: SocketAddr, version: ProtocolVersion) {
    static LAST: LazyLock<Mutex<HashMap<IpAddr, Instant>>> = LazyLock::new(Mutex::default);
    let now = Instant::now();
    let due = {
        let mut last = LAST.lock();
        if last.len() >= TLS12_LOG_SENDERS {
            last.clear();
        }
        match last.get(&peer.ip()) {
            Some(at) if now.duration_since(*at) < TLS12_LOG_INTERVAL => false,
            _ => {
                last.insert(peer.ip(), now);
                true
            }
        }
    };
    if due {
        info!(
            peer = %peer,
            tls_version = ?version,
            "TLS 1.2 sender accepted. tls.profiles.standard.allow_tls12: false refuses it. \
             Repeats from this address are logged once an hour"
        );
    }
}

/// Load a listener's `tls:` block, `None` when `tls.enabled` is off.
///
/// The handshake timeout is `connections.tls_handshake_timeout_ms`. Call inside
/// the tokio runtime: the reload task starts here and stops once the last clone
/// of the returned `ServerTls` drops.
///
/// # Errors
///
/// A secret spec naming no provider, a certificate, key or CA set both as a
/// file and as a secret or set neither, a client CA missing for `optional` or
/// `required`, an unreadable or unparsable source, and a key that does not
/// match its certificate.
pub async fn load_server_tls(
    tls: &TlsConfig,
    connections: &ConnectionsConfig,
    options: ServerTlsOptions,
) -> Result<Option<ServerTls>> {
    if !tls.enabled {
        return Ok(None);
    }
    for spec in [&tls.cert_secret, &tls.key_secret, &tls.ca_secret]
        .into_iter()
        .flatten()
    {
        secrets::check_spec(spec)
            .map_err(|reason| Error::Config(format!("secret source: {reason}")))?;
    }
    let client_auth = parse_client_auth(&tls.client_auth).ok_or_else(|| {
        Error::Config(format!(
            "tls.client_auth is '{}', which is not one of none, optional, required",
            tls.client_auth
        ))
    })?;
    let config = ServerTlsConfig {
        profile: tls.profile,
        cert_file: tls.cert_file.as_ref().map(PathBuf::from),
        cert_secret: tls.cert_secret.clone(),
        key_file: tls.key_file.as_ref().map(PathBuf::from),
        key_secret: tls.key_secret.clone(),
        ca_files: tls.ca_files.iter().map(PathBuf::from).collect(),
        ca_secret: tls.ca_secret.clone(),
        client_auth,
        reload_interval_secs: reload_interval_secs(tls),
        handshake_timeout_ms: connections.tls_handshake_timeout_ms,
        ..ServerTlsConfig::default()
    };
    let options = match options.profiles {
        Some(_) => options,
        None => options.with_profiles(listener_profiles(
            TlsProfiles::from_cascade().map_err(Error::Config)?,
            site_sets_standard(scalo::config::try_get()),
        )),
    };
    // Boxed for the reason `secrets::read` boxes: the AWS provider's future, awaited
    // inline, overflows rustc's layout query depth in every listener's async block.
    Box::pin(ServerTls::load_with(&config, options))
        .await
        .map(Some)
        .map_err(|e| Error::Tls(e.to_string()))
}

/// Run the TLS handshake on `io` from `peer`, counting a failure on `metrics`.
///
/// `None` for a handshake that failed or timed out. [`ServerTls::accept`] has
/// logged it and counted it on scalo's own metrics, and the connection is
/// dropped.
pub(crate) async fn handshake<IO>(
    tls: &ServerTls,
    io: IO,
    peer: SocketAddr,
    metrics: &Metrics,
) -> Option<TlsStream<IO>>
where
    IO: AsyncRead + AsyncWrite + Unpin,
{
    match tls.accept(io, Some(peer)).await {
        Ok(stream) => {
            debug!(peer = %peer, "TLS connection established");
            if let Some(version @ ProtocolVersion::TLSv1_2) = stream.get_ref().1.protocol_version()
            {
                note_tls12(peer, version);
            }
            Some(stream)
        }
        Err(_) => {
            metrics.inc_tls_handshake_failure();
            None
        }
    }
}

/// Information extracted from a validated client certificate.
#[derive(Debug, Clone)]
pub struct ClientCertInfo {
    /// Subject common name.
    pub common_name: Option<String>,
    /// Full subject DN.
    pub subject: String,
    /// Certificate serial number (hex).
    pub serial: String,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn enabled() -> TlsConfig {
        TlsConfig {
            enabled: true,
            cert_file: Some("/etc/ssl/receiver.crt".into()),
            key_file: Some("/etc/ssl/receiver.key".into()),
            ..TlsConfig::default()
        }
    }

    #[test]
    fn client_auth_names_parse_case_insensitively() {
        for (name, mode) in [
            ("none", Some(ClientAuth::None)),
            ("optional", Some(ClientAuth::Optional)),
            ("request", Some(ClientAuth::Optional)),
            ("required", Some(ClientAuth::Required)),
            ("REQUIRED", Some(ClientAuth::Required)),
            ("Require", Some(ClientAuth::Required)),
            ("requried", None),
            ("unknown", None),
            ("", None),
        ] {
            assert_eq!(parse_client_auth(name), mode, "{name:?}");
        }
    }

    #[test]
    fn an_unset_refresh_interval_takes_scalos_default() {
        let set = TlsConfig {
            refresh_interval_secs: Some(7),
            ..TlsConfig::default()
        };
        assert_eq!(reload_interval_secs(&set), 7);
        assert_eq!(
            reload_interval_secs(&TlsConfig::default()),
            ServerTlsConfig::default().reload_interval_secs
        );
    }

    /// A listener on the shipped default takes TLS 1.2 senders (rsyslog on RHEL 7,
    /// Windows Server 2016 and 2019) and logs them, and takes TLS 1.3. A site
    /// that sets `tls.profiles.standard.allow_tls12: false`, and `cnsa2`, take
    /// 1.3 only.
    #[tokio::test]
    async fn a_listener_takes_tls_1_2_senders_unless_the_site_or_profile_refuses_them() {
        use std::sync::Arc;

        use rustls::pki_types::{CertificateDer, ServerName};
        use rustls::version::{TLS12, TLS13};

        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let dir = tempfile::TempDir::new().unwrap();
        let (cert_file, key_file) = (dir.path().join("tls.crt"), dir.path().join("tls.key"));
        std::fs::write(&cert_file, cert.pem()).unwrap();
        std::fs::write(&key_file, key.serialize_pem()).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from(cert.der().to_vec()))
            .unwrap();

        // The site's own setting, as an operator writes it in the environment.
        let forced = temp_env::with_var(
            "DFE_RECEIVER_TLS__PROFILES__STANDARD__ALLOW_TLS12",
            Some("false"),
            || {
                let cascade = scalo::config::Config::new(scalo::config::ConfigOptions {
                    env_prefix: crate::config::ENV_PREFIX.to_string(),
                    ..Default::default()
                })
                .unwrap();
                listener_profiles(TlsProfiles::default(), site_sets_standard(Some(&cascade)))
            },
        );
        assert_eq!(TlsConfig::default().profile, CryptoProfile::Standard);
        let lines = crate::metrics::testing::capture_logs();
        for (name, profile, site, version, served) in [
            (
                "default, TLS 1.2",
                CryptoProfile::Standard,
                None,
                &TLS12,
                true,
            ),
            (
                "default, TLS 1.3",
                CryptoProfile::Standard,
                None,
                &TLS13,
                true,
            ),
            (
                "site forces 1.3, TLS 1.2",
                CryptoProfile::Standard,
                Some(forced),
                &TLS12,
                false,
            ),
            ("cnsa2, TLS 1.2", CryptoProfile::Cnsa2, None, &TLS12, false),
        ] {
            let seen = lines.text().len();
            let tls = TlsConfig {
                profile,
                cert_file: Some(cert_file.to_string_lossy().into_owned()),
                key_file: Some(key_file.to_string_lossy().into_owned()),
                ..enabled()
            };
            let options = site.map_or_else(ServerTlsOptions::default, |profiles| {
                ServerTlsOptions::default().with_profiles(profiles)
            });
            let server = load_server_tls(&tls, &ConnectionsConfig::default(), options)
                .await
                .unwrap()
                .unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let accept = tokio::spawn(async move {
                let (stream, peer) = listener.accept().await.unwrap();
                handshake(&server, stream, peer, &Metrics::default())
                    .await
                    .is_some()
            });

            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let client = rustls::ClientConfig::builder_with_provider(provider)
                .with_protocol_versions(&[version])
                .unwrap()
                .with_root_certificates(roots.clone())
                .with_no_client_auth();
            let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            let connected = tokio_rustls::TlsConnector::from(Arc::new(client))
                .connect(ServerName::try_from("localhost").unwrap(), stream)
                .await;
            assert_eq!(connected.is_ok(), served, "{name}: client side");
            if let Ok(stream) = connected {
                assert_eq!(
                    stream.get_ref().1.protocol_version(),
                    Some(version.version),
                    "{name}"
                );
            }
            assert_eq!(accept.await.unwrap(), served, "{name}: server side");
            let log = lines.text().split_off(seen);
            let logged = log.contains("TLS 1.2 sender accepted");
            assert_eq!(logged, name == "default, TLS 1.2", "{name}: {log}");
            if logged {
                assert!(log.contains("127.0.0.1:"), "{name}: {log}");
                assert!(log.contains("TLSv1_2"), "{name}: {log}");
            }
        }
    }

    #[tokio::test]
    async fn a_disabled_block_loads_nothing() {
        let loaded = load_server_tls(
            &TlsConfig::default(),
            &ConnectionsConfig::default(),
            ServerTlsOptions::default(),
        )
        .await
        .unwrap();
        assert!(loaded.is_none());
    }

    /// Each refusal names the key the operator has to change.
    #[tokio::test]
    async fn a_block_that_cannot_be_served_is_refused_naming_the_key() {
        let cases = [
            (
                "cert as file and secret",
                TlsConfig {
                    cert_secret: Some("vault:secret/tls:cert".into()),
                    ..enabled()
                },
                "cert_secret",
            ),
            (
                "key as file and secret",
                TlsConfig {
                    key_secret: Some("file:/etc/ssl/receiver.key".into()),
                    ..enabled()
                },
                "key_secret",
            ),
            (
                "no certificate",
                TlsConfig {
                    cert_file: None,
                    ..enabled()
                },
                "cert_file",
            ),
            (
                "no key",
                TlsConfig {
                    key_file: None,
                    ..enabled()
                },
                "key_file",
            ),
            (
                "client certificates with no CA",
                TlsConfig {
                    client_auth: "required".into(),
                    ..enabled()
                },
                "ca_files",
            ),
            (
                "a secret naming no provider",
                TlsConfig {
                    cert_file: None,
                    cert_secret: Some("eyJhbGciOiJIUzI1NiJ9.pasted".into()),
                    ..enabled()
                },
                "provider",
            ),
            (
                "an unknown client_auth",
                TlsConfig {
                    client_auth: "requried".into(),
                    ..enabled()
                },
                "client_auth",
            ),
        ];
        for (case, tls, key) in cases {
            let err = load_server_tls(
                &tls,
                &ConnectionsConfig::default(),
                ServerTlsOptions::default(),
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("{case} must be refused"))
            .to_string();
            assert!(err.contains(key), "{case}: {err}");
        }
    }
}
