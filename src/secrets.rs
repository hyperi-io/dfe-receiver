// Project:   dfe-receiver
// File:      src/secrets.rs
// Purpose:   Credential-spec reads for the auth, webhook and TLS paths
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Reading a `provider:path[:key]` credential spec.
//!
//! Every spec the receiver accepts -- bearer tokens, webhook caller secrets,
//! TLS certificate material -- resolves through
//! [`scalo::secrets::resolve`], which owns the spec grammar, the OpenBao
//! connection and the cache policy. The receiver adds one rule in front of it:
//! scalo returns a spec whose prefix it does not recognise as a literal value,
//! so a token or a PEM body pasted into a spec field would otherwise be used as
//! the secret itself rather than refused. [`check_reference`] refuses it, and
//! scalo's own `check_spec` refuses a malformed one.
//!
//! `aws:` resolves through scalo's AWS Secrets Manager provider, which the
//! receiver builds with scalo's `secrets-aws` feature. The engine compiles each
//! listener's bearer source as `aws:<prefix>/ingest/bearer-tokens/<listener>`.

use crate::error::{Error, Result};

/// Check that a spec is a `provider:path[:key]` reference, returning why it is not.
///
/// The value is deliberately left out of the message. A spec with no
/// `provider:` prefix is most often the secret itself pasted into the field,
/// and this message reaches the log.
///
/// # Errors
///
/// Returns the reason the spec is not a reference scalo can resolve.
pub fn check_reference(spec: &str) -> std::result::Result<(), String> {
    if !scalo::secrets::is_reference(spec) {
        return Err(
            "not a 'provider:path[:key]' reference, such as file:/path or env:NAME. \
             The value is not repeated here because a spec naming no provider is usually \
             the secret itself"
                .to_string(),
        );
    }
    scalo::secrets::check_spec(spec).map_err(|e| e.to_string())
}

/// Resolve a `provider:path[:key]` spec to its text.
///
/// # Errors
///
/// Returns an error when the spec is not a reference, or when scalo cannot serve
/// it -- an unreachable OpenBao, an unreadable or empty file, a `vault:` spec
/// with no key, an `aws:` secret Secrets Manager does not hold.
pub async fn read(spec: &str) -> Result<String> {
    check_reference(spec).map_err(|reason| Error::Config(format!("secret source: {reason}")))?;
    // Boxed: the AWS provider's future nests deep enough that holding it inline
    // overflows rustc's layout query depth in the HTTP listeners' async blocks.
    Box::pin(scalo::secrets::resolve(spec))
        .await
        .map_err(|e| Error::Config(format!("secret source '{spec}' did not resolve: {e}")))
}

/// Resolve a `provider:path[:key]` spec to its bytes.
///
/// Certificate and key material is PEM, which is UTF-8, so the resolved text is
/// the byte payload.
///
/// # Errors
///
/// As [`read`].
pub async fn read_bytes(spec: &str) -> Result<Vec<u8>> {
    Ok(read(spec).await?.into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_provider_shape_is_accepted() {
        for spec in [
            "file:/mnt/secrets/token",
            "env:BEARER_TOKENS",
            "vault:secret/data/auth:bearer",
            "bao:secret/data/auth:bearer",
            "openbao:secret/data/auth:bearer",
            "aws:ingest/bearer-tokens/http",
        ] {
            assert!(check_reference(spec).is_ok(), "{spec}: must be accepted");
        }
    }

    /// scalo returns a spec it does not recognise as a literal, so without this
    /// check a pasted token would be used as the secret.
    #[test]
    fn a_value_that_is_not_a_reference_is_refused_without_being_echoed() {
        for (spec, pasted) in [
            ("eyJhbGciOiJIUzI1NiJ9.pasted-token", "pasted-token"),
            ("gcp:projects/p/secrets/pasted-token", "pasted-token"),
            ("Vault:secret/data/pasted-token:key", "pasted-token"),
            (" env:PASTED_TOKEN", "PASTED_TOKEN"),
        ] {
            let reason = check_reference(spec).unwrap_err();
            assert!(
                !reason.contains(pasted),
                "{spec}: the refusal must not echo the value: {reason}"
            );
        }
        let reason = check_reference("eyJhbGciOiJIUzI1NiJ9.pasted-token").unwrap_err();
        assert!(
            reason.contains("provider:path"),
            "the refusal must say what the field takes: {reason}"
        );
    }

    /// An `aws:` spec naming no secret is refused as malformed by scalo's
    /// resolver, so it is never read as a literal and used as the token.
    #[tokio::test]
    async fn an_aws_spec_with_no_secret_name_is_refused() {
        let err = read("aws:")
            .await
            .expect_err("an aws spec with no secret names nothing to read")
            .to_string();
        assert!(
            err.contains("invalid credential spec"),
            "aws: must be refused as malformed: {err}"
        );
    }

    /// The resolver this replaced read a keyless `vault:` spec as key `value`,
    /// which is a guess at which field of the secret was wanted.
    #[tokio::test]
    async fn a_keyless_vault_spec_is_refused() {
        for spec in ["vault:secret/data/auth", "vault:secret/data/auth:"] {
            let err = read(spec)
                .await
                .expect_err("a vault spec with no key names no field")
                .to_string();
            assert!(
                err.contains("invalid credential spec"),
                "{spec} must be refused as malformed: {err}"
            );
        }
    }

    #[tokio::test]
    async fn a_file_spec_reads_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "mounted-token").unwrap();

        let text = read(&format!("file:{}", path.display())).await.unwrap();
        assert_eq!(text, "mounted-token");
    }

    #[tokio::test]
    async fn read_bytes_hands_back_the_pem_body() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cert.pem");
        std::fs::write(&path, "-----BEGIN CERTIFICATE-----\n").unwrap();

        let bytes = read_bytes(&format!("file:{}", path.display()))
            .await
            .unwrap();
        assert_eq!(bytes, b"-----BEGIN CERTIFICATE-----\n");
    }
}
