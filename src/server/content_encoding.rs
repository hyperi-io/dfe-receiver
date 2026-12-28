// Project:   dfe-receiver
// File:      src/server/content_encoding.rs
// Purpose:   Undo a request's Content-Encoding within a size bound
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `Content-Encoding` on an HTTP request body: `identity` and gzip, on
//! scalo's codecs. Any other encoding is refused, so the sender is told rather
//! than the compressed bytes being read as the payload.

use std::borrow::Cow;
use std::io;
use std::sync::LazyLock;

use axum::http::{HeaderMap, StatusCode, header::CONTENT_ENCODING};
use bytes::Bytes;
use scalo::compression::{Codec, Compression, CompressionError, CompressorPool};

use crate::error::{Error, brief};
use crate::metrics::Metrics;
use crate::server::charged::{GZIP_RATIO, hold_here};
use crate::server::rows::exact;

/// Why a request body could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EncodingError {
    /// An encoding the receiver does not decode (415).
    #[error("Content-Encoding '{0}' is not supported; use gzip or identity")]
    Unsupported(String),
    /// A body that is not valid gzip (400).
    #[error("gzip body is not valid: {0}")]
    Invalid(String),
    /// A body over the limit once decompressed (413).
    #[error("body is over the {0} byte limit once decompressed")]
    TooLarge(usize),
}

impl EncodingError {
    /// Why [`gunzip`] failed within `limit`.
    fn of_gzip(e: &io::Error, limit: usize) -> Self {
        if e.kind() == io::ErrorKind::FileTooLarge {
            Self::TooLarge(limit)
        } else {
            Self::Invalid(e.to_string())
        }
    }

    /// The HTTP status the refusal is answered with.
    #[must_use]
    pub fn status(&self) -> StatusCode {
        match self {
            Self::Unsupported(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::Invalid(_) => StatusCode::BAD_REQUEST,
            Self::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
        }
    }

    /// Count the refusal on `transport`: an unsupported encoding in
    /// `receiver_unsupported_encoding_total`, bad gzip as a parse failure. The
    /// layer that counts every 413 counts a body over the limit.
    pub fn count(&self, metrics: &Metrics, transport: &'static str) {
        match self {
            Self::Unsupported(_) => metrics.inc_unsupported_encoding(transport),
            Self::Invalid(_) => metrics.inc_parse_failure(transport),
            Self::TooLarge(_) => {}
        }
    }
}

impl From<EncodingError> for Error {
    fn from(e: EncodingError) -> Self {
        match e {
            EncodingError::Unsupported(_) => Error::UnsupportedMedia(e.to_string()),
            EncodingError::TooLarge(_) => Error::TooLarge(e.to_string()),
            EncodingError::Invalid(_) => Error::Validation(e.to_string()),
        }
    }
}

/// Undo the request's `Content-Encoding`, keeping the decoded body within `limit` bytes.
///
/// The decoder stops one byte past `limit`, so a small compressed body cannot
/// expand into memory beyond it.
///
/// # Errors
///
/// [`EncodingError`] for an encoding other than `identity` or gzip, a body that
/// is not valid gzip, or one over `limit` once decompressed.
pub fn decode<'a>(
    headers: &HeaderMap,
    body: &'a [u8],
    limit: usize,
) -> Result<Cow<'a, [u8]>, EncodingError> {
    let encoding = encoding(headers);
    if encoding.is_empty() || encoding.eq_ignore_ascii_case("identity") {
        return Ok(Cow::Borrowed(body));
    }
    if !encoding.eq_ignore_ascii_case("gzip") {
        return Err(EncodingError::Unsupported(brief(encoding)));
    }
    gunzip(body, limit)
        .map(Cow::Owned)
        .map_err(|e| EncodingError::of_gzip(&e, limit))
}

/// Why a request body was not read.
#[derive(Debug)]
pub(crate) enum Unread {
    /// The body is at fault.
    Encoding(EncodingError),
    /// There is no room for what it inflates to.
    NoRoom(Error),
}

/// [`decode`] for the request on this task, which holds the memory `body`
/// inflates to before it does.
///
/// # Errors
///
/// [`Unread::Encoding`] as [`decode`], and [`Unread::NoRoom`].
pub(crate) fn decode_here(headers: &HeaderMap, body: Bytes, limit: usize) -> Result<Bytes, Unread> {
    if !encoding(headers).eq_ignore_ascii_case("gzip") {
        // Taken as it is, or refused.
        decode(headers, &body, limit).map_err(Unread::Encoding)?;
        return Ok(body);
    }
    let hold = |inflated| hold_here(body.len() + inflated).map_err(Unread::NoRoom);
    gunzip_held(&body, limit, hold)?
        .map(exact)
        .map_err(|e| Unread::Encoding(EncodingError::of_gzip(&e, limit)))
}

/// The encoding a request names, `identity` where it names none.
fn encoding(headers: &HeaderMap) -> &str {
    headers
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map_or("identity", str::trim)
}

/// [`gunzip`], with `hold` asked for the memory it takes before it does: for
/// the length `body` claims, then for `limit` where it holds more.
///
/// # Errors
///
/// What `hold` refuses with.
pub(crate) fn gunzip_held<E>(
    body: &[u8],
    limit: usize,
    hold: impl Fn(usize) -> Result<(), E>,
) -> Result<io::Result<Vec<u8>>, E> {
    // The buffer doubles as it grows.
    let hold = |length: usize| hold(2 * length.min(body.len().saturating_mul(GZIP_RATIO)));
    if let Some(claimed) = claimed_length(body).filter(|&claimed| claimed < limit) {
        hold(claimed)?;
        let inflated = gunzip(body, claimed);
        if !matches!(&inflated, Err(e) if e.kind() == io::ErrorKind::FileTooLarge) {
            return Ok(inflated);
        }
    }
    hold(limit)?;
    Ok(gunzip(body, limit))
}

/// The inflated length a gzip `body` ends with, which is a hint: `limit` still
/// bounds what it inflates to.
fn claimed_length(body: &[u8]) -> Option<usize> {
    let length = body.last_chunk().copied().map(u32::from_le_bytes)?;
    usize::try_from(length).ok()
}

/// The gzip decoders request bodies share.
static GZIP: LazyLock<Result<CompressorPool, CompressionError>> =
    LazyLock::new(|| CompressorPool::new(Compression::new(Codec::Gzip)));

/// Every gzip member of `body` (RFC 1952 allows several), stopping one byte
/// past `limit`, so a small body can't expand in memory beyond it.
///
/// # Errors
///
/// `FileTooLarge` past `limit`, and `InvalidData` for bytes that are not gzip.
pub(crate) fn gunzip(body: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    let pool = GZIP.as_ref().map_err(io::Error::other)?;
    let mut decoded = Vec::new();
    pool.decompress_into(body, &mut decoded, limit)?;
    Ok(decoded)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::io::Write;

    use super::*;

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    /// Each request: its `Content-Encoding`, body and limit, against the
    /// decoded length or the refusal and status expected.
    #[test]
    fn content_encoding_cases() {
        let body = b"0123456789".repeat(100);
        let packed = gzip(&body);
        let bomb = gzip(&vec![0_u8; 1 << 20]);
        let members = [gzip(&body), gzip(&body)].concat();
        let ok = Ok(body.len());
        let too_large = |n| Err(EncodingError::TooLarge(n));
        let unsupported = |e: &str| Err(EncodingError::Unsupported(e.into()));
        let cases = [
            (None, &body, 1 << 20, ok.clone()),
            (Some("identity"), &body, 1 << 20, ok.clone()),
            (Some("gzip"), &packed, 1 << 20, ok.clone()),
            (Some("GZIP"), &packed, 1 << 20, ok.clone()),
            (Some("gzip"), &packed, body.len(), ok),
            (
                Some("gzip"),
                &packed,
                body.len() - 1,
                too_large(body.len() - 1),
            ),
            (Some("gzip"), &bomb, 1024, too_large(1024)),
            (Some("gzip"), &members, 1 << 20, Ok(2 * body.len())),
            (
                Some("gzip"),
                &members,
                body.len() + 1,
                too_large(body.len() + 1),
            ),
            (Some("zstd"), &packed, 1 << 20, unsupported("zstd")),
            (Some("gzip, br"), &packed, 1 << 20, unsupported("gzip, br")),
        ];
        for (encoding, payload, limit, want) in cases {
            let mut headers = HeaderMap::new();
            if let Some(encoding) = encoding {
                headers.insert(CONTENT_ENCODING, encoding.parse().unwrap());
            }
            let got = decode(&headers, payload, limit).map(|b| b.len());
            assert_eq!(got, want, "{encoding:?} limit {limit}");
        }
        let not_gzip = decode(&gzip_header(), b"not gzip at all", 1 << 20);
        assert!(matches!(not_gzip, Err(EncodingError::Invalid(_))));
    }

    fn gzip_header() -> HeaderMap {
        HeaderMap::from_iter([(CONTENT_ENCODING, "gzip".parse().unwrap())])
    }

    /// 415 for the encoding, 400 for a bad body, 413 for a decoded body over the limit.
    #[test]
    fn each_refusal_has_its_status() {
        for (e, status) in [
            (EncodingError::Unsupported("zstd".into()), 415),
            (EncodingError::Invalid("x".into()), 400),
            (EncodingError::TooLarge(1), 413),
        ] {
            assert_eq!(e.status().as_u16(), status, "{e}");
        }
    }
}
