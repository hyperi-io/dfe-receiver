// Project:   dfe-receiver
// File:      src/error.rs
// Purpose:   Centralised error types
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Centralised error types for dfe-receiver.
//!
//! Uses `thiserror` for ergonomic error derivation with automatic
//! `From` implementations for common conversions.

use std::fmt;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use thiserror::Error;

/// Main error type for dfe-receiver.
#[derive(Error, Debug)]
pub enum Error {
    /// Configuration loading or validation error.
    #[error("configuration error: {0}")]
    Config(String),

    /// JSON validation failed.
    #[error("JSON validation failed: {0}")]
    Validation(String),

    /// The request's media type or `Content-Encoding` is one the receiver does
    /// not read, so the sender is told to change it (415).
    #[error("unsupported media: {0}")]
    UnsupportedMedia(String),

    /// The request is over its listener's size limit once decompressed (413).
    #[error("request too large: {0}")]
    TooLarge(String),

    /// I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// TLS/certificate error.
    #[error("TLS error: {0}")]
    Tls(String),

    /// Authentication failed.
    #[error("authentication failed: {0}")]
    Auth(String),

    /// Server error.
    #[error("server error: {0}")]
    Server(String),

    /// Transport error (dfe-loader connection).
    #[error("transport error: {0}")]
    Transport(String),

    /// The record itself can never be delivered, proven from the record alone
    /// (over the destination's size ceiling, or routed to a DLQ by a transport
    /// filter). A destination refusal the record does not prove -- one that may
    /// apply to every record -- is `Transport`.
    #[error("record rejected by destination: {0}")]
    Rejected(String),

    /// Buffer/memory error.
    #[error("buffer error: {0}")]
    Buffer(String),
}

/// Result type alias for dfe-receiver operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Most bytes of a text with a sender's words in it that an error keeps.
const MAX_BRIEF_BYTES: usize = 256;

/// `text` up to [`MAX_BRIEF_BYTES`], with `...` where more was cut.
///
/// No more of it than that is formatted.
pub(crate) fn brief(text: impl fmt::Display) -> String {
    struct Cut(String);

    impl fmt::Write for Cut {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            let kept = s.floor_char_boundary(MAX_BRIEF_BYTES - self.0.len());
            self.0.push_str(&s[..kept]);
            if kept < s.len() {
                return Err(fmt::Error);
            }
            Ok(())
        }
    }

    let mut cut = Cut(String::new());
    if fmt::Write::write_fmt(&mut cut, format_args!("{text}")).is_err() {
        cut.0.push_str("...");
    }
    cut.0
}

/// Seconds a sender told to retry is asked to wait first.
pub const RETRY_AFTER_SECS: u64 = 5;

impl Error {
    /// Whether the same record, sent again, could be taken.
    ///
    /// False only where the record itself is the cause: malformed, refused by
    /// a destination for its content or size, or sent without valid
    /// credentials. Everything else is the receiver or what sits behind it,
    /// so the sender keeps the record and retries rather than losing it.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Validation(_)
            | Error::UnsupportedMedia(_)
            | Error::TooLarge(_)
            | Error::Rejected(_)
            | Error::Auth(_) => false,
            Error::Config(_)
            | Error::Io(_)
            | Error::Tls(_)
            | Error::Server(_)
            | Error::Transport(_)
            | Error::Buffer(_) => true,
        }
    }

    /// What a sender may be told about this error: the record's own fault in
    /// its own words, and nothing of the receiver's internals -- no endpoint,
    /// topic, path or configuration.
    #[must_use]
    pub fn public_message(&self) -> String {
        match self {
            Error::Validation(msg)
            | Error::UnsupportedMedia(msg)
            | Error::TooLarge(msg)
            | Error::Auth(msg) => msg.clone(),
            Error::Rejected(_) => "record rejected".to_string(),
            Error::Buffer(_) => "service under pressure".to_string(),
            Error::Config(_)
            | Error::Io(_)
            | Error::Tls(_)
            | Error::Server(_)
            | Error::Transport(_) => "service unavailable".to_string(),
        }
    }
}

/// A 503 with `Retry-After`, the answer every HTTP listener gives when it
/// could not take a record right now.
pub fn unavailable_response(message: &'static str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(
            axum::http::header::RETRY_AFTER,
            axum::http::HeaderValue::from(RETRY_AFTER_SECS),
        )],
        message,
    )
        .into_response()
}

impl From<scalo::yaml::YamlError> for Error {
    fn from(err: scalo::yaml::YamlError) -> Self {
        Error::Config(format!("YAML parse error: {err}"))
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Error::Validation(format!("JSON error: {}", brief(err)))
    }
}

/// Convert errors to HTTP responses for axum handlers.
///
/// A retryable error is a 503 with `Retry-After`, never a 500: most senders
/// treat a 500 as final, and a record they drop is lost.
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = if matches!(self, Error::Auth(_)) {
            StatusCode::UNAUTHORIZED
        } else if matches!(self, Error::UnsupportedMedia(_)) {
            StatusCode::UNSUPPORTED_MEDIA_TYPE
        } else if matches!(self, Error::TooLarge(_)) {
            StatusCode::PAYLOAD_TOO_LARGE
        } else if self.is_retryable() {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::BAD_REQUEST
        };

        let body = axum::Json(serde_json::json!({
            "error": self.public_message(),
        }));

        if status == StatusCode::SERVICE_UNAVAILABLE {
            let retry_after = axum::http::HeaderValue::from(RETRY_AFTER_SECS);
            return (
                status,
                [(axum::http::header::RETRY_AFTER, retry_after)],
                body,
            )
                .into_response();
        }
        (status, body).into_response()
    }
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;

    use super::*;

    #[test]
    fn test_error_display_all_variants() {
        // Every variant must produce a sensible Display format
        let cases = vec![
            (Error::Config("c".into()), "configuration error: c"),
            (Error::Validation("v".into()), "JSON validation failed: v"),
            (Error::UnsupportedMedia("m".into()), "unsupported media: m"),
            (Error::TooLarge("l".into()), "request too large: l"),
            (Error::Tls("t".into()), "TLS error: t"),
            (Error::Auth("a".into()), "authentication failed: a"),
            (Error::Server("s".into()), "server error: s"),
            (Error::Transport("tp".into()), "transport error: tp"),
            (
                Error::Rejected("rj".into()),
                "record rejected by destination: rj",
            ),
            (Error::Buffer("b".into()), "buffer error: b"),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected);
        }
    }

    #[test]
    fn a_brief_text_is_cut_on_a_character_and_says_so() {
        let full = "x".repeat(MAX_BRIEF_BYTES);
        for (text, want) in [
            ("short".to_owned(), "short".to_owned()),
            (full.clone(), full.clone()),
            (format!("{full}y"), format!("{full}...")),
            // A character across the limit is dropped whole.
            (
                format!("{}\u{e9}", &full[1..]),
                format!("{}...", &full[1..]),
            ),
        ] {
            assert_eq!(brief(&text), want);
        }
        // Written in pieces, it is cut the same.
        assert_eq!(
            brief(format_args!("{full}{}", "more")),
            format!("{full}...")
        );
    }

    #[test]
    fn test_error_from_serde_json() {
        // Real serde_json parse error
        let json_err = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
        let err: Error = json_err.into();
        assert!(matches!(err, Error::Validation(_)));
        assert!(err.to_string().contains("JSON"));
    }

    #[test]
    fn test_error_from_serde_yaml() {
        let yaml_err = scalo::yaml::from_str::<serde_json::Value>(
            "key: [unclosed\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap_err();
        let err: Error = yaml_err.into();
        assert!(matches!(err, Error::Config(_)));
        assert!(err.to_string().contains("YAML"));
    }

    #[test]
    fn test_error_from_io() {
        let io_err = std::io::Error::other("disk full");
        let err: Error = io_err.into();
        assert!(matches!(err, Error::Io(_)));
        assert!(err.to_string().contains("I/O"));
    }

    // ---------------------------------------------------------------------
    // HTTP response mapping -- verify security-critical status codes
    // ---------------------------------------------------------------------

    async fn response_status_and_body(err: Error) -> (StatusCode, String) {
        let resp = err.into_response();
        let status = resp.status();
        let body = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        (status, text)
    }

    #[tokio::test]
    async fn test_response_validation_returns_400_with_detail() {
        let (status, body) =
            response_status_and_body(Error::Validation("malformed JSON at offset 42".into())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // Validation errors may surface user-facing detail
        assert!(body.contains("malformed JSON"));
    }

    #[tokio::test]
    async fn test_response_auth_returns_401() {
        let (status, body) =
            response_status_and_body(Error::Auth("missing bearer token".into())).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(body.contains("missing bearer"));
    }

    #[tokio::test]
    async fn test_response_transport_masked() {
        let (status, body) = response_status_and_body(Error::Transport(
            "connection refused to grpc://loader.internal:6000".into(),
        ))
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(!body.contains("loader.internal"));
        assert!(!body.contains("grpc://"));
    }

    #[tokio::test]
    async fn test_response_buffer_returns_503() {
        let (status, body) =
            response_status_and_body(Error::Buffer("memory exhausted at 4GB".into())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        // Memory limits are sensitive infra info
        assert!(!body.contains("4GB"));
    }

    #[tokio::test]
    async fn test_response_config_returns_503_without_detail() {
        // Config errors are internal -- should never expose config contents
        let (status, body) = response_status_and_body(Error::Config(
            "failed to parse DATABASE_URL=postgres://secret:pass@host/db".into(),
        ))
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            !body.contains("DATABASE_URL"),
            "env var name leaked: {body}"
        );
        assert!(!body.contains("secret"), "credential leaked: {body}");
        assert!(!body.contains("pass@host"), "credential leaked: {body}");
    }

    #[tokio::test]
    async fn test_response_tls_returns_503_without_detail() {
        // TLS errors should NOT leak cert paths or key details
        let (status, body) = response_status_and_body(Error::Tls(
            "/etc/secrets/private-key.pem: permission denied".into(),
        ))
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(!body.contains("private-key.pem"), "key path leaked: {body}");
        assert!(!body.contains("/etc/secrets"));
    }

    #[tokio::test]
    async fn test_response_io_returns_503_without_path() {
        let io_err = std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "/var/secret/config.yaml: not found",
        );
        let err: Error = io_err.into();
        let (status, body) = response_status_and_body(err).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(!body.contains("/var/secret"));
    }

    /// One of every variant, for tests that must cover the whole enum.
    fn every_variant() -> Vec<Error> {
        vec![
            Error::Config("c".into()),
            Error::Validation("v".into()),
            Error::UnsupportedMedia("m".into()),
            Error::TooLarge("l".into()),
            Error::Io(std::io::Error::other("io")),
            Error::Tls("t".into()),
            Error::Auth("a".into()),
            Error::Server("s".into()),
            Error::Transport("tp".into()),
            Error::Rejected("rj".into()),
            Error::Buffer("b".into()),
        ]
    }

    /// Only a record's own fault is final; a sender keeps anything else and
    /// retries it.
    #[test]
    fn only_a_fault_of_the_record_itself_is_not_retryable() {
        for err in every_variant() {
            let record_at_fault = matches!(
                err,
                Error::Validation(_)
                    | Error::UnsupportedMedia(_)
                    | Error::TooLarge(_)
                    | Error::Rejected(_)
                    | Error::Auth(_)
            );
            assert_eq!(err.is_retryable(), !record_at_fault, "{err}");
        }
    }

    /// The HTTP answer and the classification agree: every retryable error is
    /// a 503 carrying `Retry-After`, and no final one is.
    #[tokio::test]
    async fn every_retryable_error_answers_503_with_retry_after() {
        for err in every_variant() {
            let retryable = err.is_retryable();
            let label = err.to_string();
            let response = err.into_response();
            assert_eq!(
                response.status() == StatusCode::SERVICE_UNAVAILABLE,
                retryable,
                "{label} answered {}",
                response.status()
            );
            let retry_after = response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .map(|v| v.to_str().unwrap().to_string());
            let expected = retryable.then(|| RETRY_AFTER_SECS.to_string());
            assert_eq!(retry_after, expected, "{label}");
        }
    }

    /// Only the record's own fault reaches the sender in its own words; every
    /// other variant's detail stays out of both the message and the HTTP body.
    #[tokio::test]
    async fn no_answer_carries_internal_detail() {
        const SECRET: &str = "kafka-internal.svc:9092/etc/secrets";
        let every = [
            Error::Config(SECRET.into()),
            Error::Io(std::io::Error::other(SECRET)),
            Error::Tls(SECRET.into()),
            Error::Server(SECRET.into()),
            Error::Transport(SECRET.into()),
            Error::Rejected(SECRET.into()),
            Error::Buffer(SECRET.into()),
        ];
        for err in every {
            let label = format!("{err:?}");
            assert!(
                !err.public_message().contains(SECRET),
                "{label} put its detail in the public message"
            );
            let (_, body) = response_status_and_body(err).await;
            assert!(
                !body.contains(SECRET),
                "{label} leaked into the body: {body}"
            );
        }
    }

    #[test]
    fn the_unavailable_response_carries_retry_after() {
        let response = unavailable_response("busy");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .unwrap(),
            &RETRY_AFTER_SECS.to_string()
        );
    }
}
