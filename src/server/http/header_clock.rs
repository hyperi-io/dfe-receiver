// Project:   dfe-receiver
// File:      src/server/http/header_clock.rs
// Purpose:   Close an HTTP/1 connection whose request headers stop arriving
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The request header deadline of the HTTP listeners.
//!
//! hyper's own runs from the end of the last request, so it closes a kept
//! connection that is only idle. This one runs from a request's first byte.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep, sleep_until};

use super::Activity;

/// How long a request's headers may take to arrive once their first byte has.
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);

/// What only an HTTP/2 connection starts with: no HTTP/1 method is `PRI`.
const HTTP2_START: &[u8] = b"PRI";

/// Which protocol the peer's first bytes are.
enum Protocol {
    /// Every byte so far matches [`HTTP2_START`], and these are left of it.
    Unknown(&'static [u8]),
    Http1,
    /// Its frames are no request headers, so it has no deadline here.
    Http2,
}

/// A request whose headers have begun to arrive.
struct Arriving {
    /// How many requests the connection had begun before this one.
    after: usize,
    since: Instant,
    timer: Option<Pin<Box<Sleep>>>,
}

/// A connection's stream, which fails once a request's headers are late.
pub(super) struct HeaderClock<S> {
    stream: S,
    activity: Arc<Activity>,
    protocol: Protocol,
    arriving: Option<Arriving>,
}

impl<S> HeaderClock<S> {
    pub(super) fn new(stream: S, activity: Arc<Activity>) -> Self {
        Self {
            stream,
            activity,
            protocol: Protocol::Unknown(HTTP2_START),
            arriving: None,
        }
    }

    /// Start the clock where `read` is the first of a request's headers.
    fn heard(&mut self, read: &[u8]) {
        if read.is_empty() {
            return;
        }
        if let Protocol::Unknown(left) = self.protocol {
            let (seen, rest) = left.split_at(left.len().min(read.len()));
            self.protocol = match (read.starts_with(seen), rest.is_empty()) {
                (true, true) => Protocol::Http2,
                (true, false) => Protocol::Unknown(rest),
                (false, _) => Protocol::Http1,
            };
        }
        if matches!(self.protocol, Protocol::Http2) {
            self.arriving = None;
            return;
        }
        let after = self.activity.begun.load(Ordering::Acquire);
        let is_body = self.activity.in_flight.load(Ordering::Acquire) > 0;
        if !is_body && self.arriving.as_ref().is_none_or(|a| a.after != after) {
            self.arriving = Some(Arriving {
                after,
                since: Instant::now(),
                timer: None,
            });
        }
    }

    /// Ready once the headers that are arriving are late.
    fn late(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let begun = self.activity.begun.load(Ordering::Acquire);
        self.arriving.take_if(|a| a.after != begun);
        let Some(arriving) = &mut self.arriving else {
            return Poll::Pending;
        };
        let deadline = arriving.since + HEADER_TIMEOUT;
        arriving
            .timer
            .get_or_insert_with(|| Box::pin(sleep_until(deadline)))
            .as_mut()
            .poll(cx)
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for HeaderClock<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        if let Poll::Ready(read) = Pin::new(&mut this.stream).poll_read(cx, buf) {
            this.heard(&buf.filled()[before..]);
            return Poll::Ready(read);
        }
        ready!(this.late(cx));
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the request's headers took too long to arrive",
        )))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for HeaderClock<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use axum::Router;
    use axum::routing::post;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::sleep;
    use tokio_util::sync::CancellationToken;

    use super::super::{Accept, serve_connection};
    use super::HEADER_TIMEOUT;
    use crate::metrics::Metrics;

    const REQUEST: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\n{}";
    const HTTP2: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
    const PING: &[u8] = b"\0\0\x08\x06\0\0\0\0\0\0\0\0\0\0\0\0\0";

    const NOW: Duration = Duration::from_millis(10);
    const SOON: Duration = Duration::from_secs(4);
    const LATE: Duration = HEADER_TIMEOUT.saturating_add(NOW);
    const IDLE: Duration = Duration::from_secs(25);

    /// How many requests are answered when each part is sent and then its
    /// pause waited out, and whether the connection is open at the end.
    async fn sent(parts: &[(&[u8], Duration)]) -> (usize, bool) {
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let app = Router::new().route("/", post(|_: String| async { "stored" }));
        let config = crate::config::test_config().server;
        let accept = Accept::new(&config, Arc::new(Metrics::default()), "http");
        let serving = tokio::spawn(async move {
            let peer = ([127, 0, 0, 1], 9).into();
            serve_connection(server, app, peer, &accept, &CancellationToken::new()).await;
        });
        for (part, pause) in parts {
            // One sent once the connection has closed is lost, and not answered.
            let _ = client.write_all(part).await;
            sleep(*pause).await;
        }
        let open = !serving.is_finished();
        serving.abort();
        let mut answers = Vec::new();
        client.read_to_end(&mut answers).await.unwrap();
        let answers = String::from_utf8_lossy(&answers);
        (answers.matches("stored").count(), open)
    }

    #[tokio::test(start_paused = true)]
    async fn the_header_deadline_runs_from_a_requests_first_byte() {
        let (start, end) = REQUEST.split_at(20);
        let (head, body) = REQUEST.split_at(REQUEST.len() - 2);
        for (what, parts, answered, open) in [
            ("idle", vec![(REQUEST, IDLE), (REQUEST, NOW)], 2, true),
            ("in two parts", vec![(start, SOON), (end, NOW)], 1, true),
            ("late", vec![(start, LATE), (end, NOW)], 0, false),
            (
                "byte by byte",
                vec![(b"P", SOON), (b"O", SOON), (b"S", NOW)],
                0,
                false,
            ),
            (
                "the next late",
                vec![(REQUEST, IDLE), (start, LATE), (end, NOW)],
                1,
                false,
            ),
            ("a slow body", vec![(head, IDLE), (body, NOW)], 1, true),
            (
                "late after a slow body",
                vec![(head, IDLE), (body, NOW), (start, LATE)],
                1,
                false,
            ),
            ("HTTP/2 idle", vec![(HTTP2, IDLE), (PING, IDLE)], 0, true),
            (
                "HTTP/2 in parts",
                vec![(&HTTP2[..1], SOON), (&HTTP2[1..], IDLE)],
                0,
                true,
            ),
        ] {
            assert_eq!(sent(&parts).await, (answered, open), "{what}");
        }
    }
}
