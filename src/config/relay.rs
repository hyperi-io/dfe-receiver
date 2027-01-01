// Project:   dfe-receiver
// File:      src/config/relay.rs
// Purpose:   Settings of a receiver that passes its records to another
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `relay` section: a receiver at a remote site.

#[cfg(feature = "otlp")]
use std::path::Path;
use std::path::PathBuf;

#[cfg(feature = "otlp")]
use scalo::tls::ClientTlsConfig;
#[cfg(feature = "otlp")]
use scalo::transport::otlp::OtlpProtocol;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A receiver at a remote site, which keeps its records on disk until they have
/// gone out by one of `otlp`, `http` and `files`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RelayConfig {
    /// The directory the records wait in, on a volume that outlives the
    /// receiver.
    pub path: PathBuf,

    /// The most bytes the waiting records may take, 8388608 or more, or
    /// 134217728 or more with `files`. 0 is all the disk has free. Full, the
    /// receiver turns new records away and keeps the old.
    pub max_disk_bytes: u64,

    /// Send over OTLP.
    #[cfg(feature = "otlp")]
    pub otlp: Option<RelayOtlp>,

    /// Send as NDJSON to the other receiver's `POST /ingest`.
    #[cfg(feature = "otlp")]
    pub http: Option<RelayHttp>,

    /// Write signed files, for a site with no network to the receiver its
    /// records go to.
    pub files: Option<RelayFiles>,
}

/// The signed files a site writes, each with up to 64 MiB of records or a
/// minute's.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RelayFiles {
    /// The directory the files are written in, on a volume that outlives the
    /// receiver. It can't be `relay.path`, or be inside it or hold it, and each
    /// of the two needs a disk of its own. The files to copy are in `outbox/`
    /// there.
    pub path: PathBuf,

    /// The file with this site's ML-DSA-87 private key, PKCS#8 in PEM. A new key
    /// takes a restart.
    pub signing_key_file: PathBuf,

    /// The name the reader has this site's public key under: 1 to 64 of `a-z`,
    /// `0-9` and `-`. No two sites share one.
    pub site: String,
}

/// The receiver a site sends to over OTLP.
#[cfg(feature = "otlp")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RelayOtlp {
    /// Its address, such as `https://central.example.com:4317`.
    pub endpoint: String,

    /// `grpc` (default) or `http`.
    #[schemars(with = "String")]
    pub protocol: OtlpProtocol,

    /// The file with this site's `<credential>:<token>`, read again when it
    /// changes.
    pub token_file: PathBuf,

    /// Client TLS for an `https://` endpoint.
    pub tls: ClientTlsConfig,

    /// Send the token and the records to an `http://` endpoint in the clear.
    pub allow_insecure_transport: bool,
}

/// The receiver a site posts to at `/ingest`.
#[cfg(feature = "otlp")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RelayHttp {
    /// Its address, such as `https://central.example.com:8443`. `/ingest` is
    /// added where it doesn't end in it.
    pub endpoint: String,

    /// The file with this site's `<credential>:<token>`, read again when it
    /// changes.
    pub token_file: PathBuf,

    /// Client TLS for an `https://` endpoint, without `server_name`.
    pub tls: ClientTlsConfig,

    /// Send the token and the records to an `http://` endpoint in the clear.
    pub allow_insecure_transport: bool,
}

/// The settings `relay.otlp` and `relay.http` share.
#[cfg(feature = "otlp")]
pub(crate) struct Remote<'a> {
    /// The section they were read from.
    pub(crate) key: &'static str,
    /// The endpoint, with no space round it.
    pub(crate) endpoint: &'a str,
    pub(crate) token_file: &'a Path,
    pub(crate) tls: &'a ClientTlsConfig,
    pub(crate) allows_clear: bool,
    /// Whether `tls.server_name` works on it.
    pub(crate) takes_server_name: bool,
}

#[cfg(feature = "otlp")]
impl Remote<'_> {
    /// Whether the endpoint starts with `scheme`, in either case.
    pub(crate) fn has_scheme(&self, scheme: &str) -> bool {
        let start = self.endpoint.get(..scheme.len());
        start.is_some_and(|start| start.eq_ignore_ascii_case(scheme))
    }
}

#[cfg(feature = "otlp")]
impl RelayOtlp {
    pub(crate) fn remote(&self) -> Remote<'_> {
        Remote {
            key: "relay.otlp",
            endpoint: self.endpoint.trim(),
            token_file: &self.token_file,
            tls: &self.tls,
            allows_clear: self.allow_insecure_transport,
            takes_server_name: self.protocol == OtlpProtocol::Grpc,
        }
    }
}

#[cfg(feature = "otlp")]
impl RelayHttp {
    pub(crate) fn remote(&self) -> Remote<'_> {
        Remote {
            key: "relay.http",
            endpoint: self.endpoint.trim(),
            token_file: &self.token_file,
            tls: &self.tls,
            allows_clear: self.allow_insecure_transport,
            takes_server_name: false,
        }
    }
}

#[cfg(feature = "otlp")]
impl RelayConfig {
    /// The way out over the network, `None` for signed files.
    pub(crate) fn remote(&self) -> Option<Remote<'_>> {
        let otlp = self.otlp.as_ref().map(RelayOtlp::remote);
        otlp.or_else(|| self.http.as_ref().map(RelayHttp::remote))
    }
}
