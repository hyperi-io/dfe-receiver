// Project:   dfe-receiver
// File:      src/server/frame_clock.rs
// Purpose:   Close a raw TCP connection whose frame stops arriving part way
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The incomplete-frame deadline of the raw TCP listeners: syslog TCP and TLS,
//! GELF, Fluent Forward and Lumberjack.
//!
//! Once a frame's first byte arrives the rest of it has
//! `server.connections.frame_timeout_ms` to follow, or the connection closes and
//! frees its place under the listener's cap. The clock runs only while the
//! listener waits on the socket with part of a frame in hand, so a connection
//! idle between whole frames is kept, and a hold on the pipeline is not counted.
//!
//! [`Clocked`] wraps the socket and starts the clock on a frame's first byte. A
//! listener that buffers bytes above it says where its frames end, through
//! [`FrameClock`] or through [`ClockedDecoder`] around its framing codec.

use crate::pipeline::{BufferLease, KEPT, growing};
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::BytesMut;
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::{Instant, Sleep};
use tokio_stream::Stream;
use tokio_util::codec::{Decoder, FramedRead};

use crate::metrics::Metrics;

/// No word from the listener since the socket last looked.
const HELD_UNKNOWN: u8 = 0;
/// The listener holds no part of a frame.
const HELD_NOTHING: u8 = 1;
/// The listener holds the start of a frame not yet whole.
const HELD_PART: u8 = 2;

/// What the listener last said about its frames. It and its socket run on one
/// task, so relaxed ordering is enough.
#[derive(Default)]
struct Signals {
    ended: AtomicBool,
    held: AtomicU8,
}

/// A listener's word to its [`Clocked`] socket on where its frames end.
#[derive(Clone)]
pub(crate) struct FrameClock(Arc<Signals>);

impl FrameClock {
    /// A frame ended, so the next one has a deadline of its own.
    pub(crate) fn frame_ended(&self) {
        self.0.ended.store(true, Ordering::Relaxed);
    }

    /// Whether the listener's own buffer holds the start of a frame not yet whole.
    pub(crate) fn holding(&self, part: bool) {
        let held = if part { HELD_PART } else { HELD_NOTHING };
        self.0.held.store(held, Ordering::Relaxed);
    }
}

/// What ends a connection that has gone quiet.
#[derive(Clone, Copy)]
pub(crate) struct Quiet {
    /// How long a connection may wait with no frame in hand.
    pub(crate) idle: Option<Duration>,
    /// Probe a peer this long after its last traffic, and this often after.
    pub(crate) keepalive: Option<Duration>,
}

impl Quiet {
    /// A listener's `idle_timeout_ms` and `tcp_keepalive_secs`, 0 turning
    /// each off.
    pub(crate) fn new(idle_timeout_ms: u64, tcp_keepalive_secs: u64) -> Self {
        Self {
            idle: (idle_timeout_ms > 0).then(|| Duration::from_millis(idle_timeout_ms)),
            keepalive: (tcp_keepalive_secs > 0).then(|| Duration::from_secs(tcp_keepalive_secs)),
        }
    }
}

/// Turn on keepalive for `stream`: probes start after `idle` with no traffic
/// and repeat every `idle`.
pub(crate) fn keep_alive(stream: &TcpStream, idle: Duration) -> io::Result<()> {
    let params = TcpKeepalive::new().with_time(idle);
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    let params = params.with_interval(idle);
    SockRef::from(stream).set_tcp_keepalive(&params)
}

/// A raw TCP listener's socket, failing a read with [`io::ErrorKind::TimedOut`]
/// once a frame has taken longer than its deadline or, told to, once it has sat
/// idle. A write the peer does not take within the frame deadline fails too.
pub(crate) struct Clocked<S> {
    inner: S,
    signals: Arc<Signals>,
    limit: Duration,
    deadline: Pin<Box<Sleep>>,
    armed: bool,
    /// The idle limit, its timer, and whether the timer is running.
    idle: Option<(Duration, Pin<Box<Sleep>>, bool)>,
    /// The timer of a write the peer has not taken, while one waits.
    write_deadline: Option<Pin<Box<Sleep>>>,
    metrics: Arc<Metrics>,
    transport: &'static str,
}

impl<S> Clocked<S> {
    /// `inner`, whose frames each have `limit` to arrive whole, counting a
    /// close on `metrics` under `transport`.
    pub(crate) fn new(
        inner: S,
        limit: Duration,
        metrics: Arc<Metrics>,
        transport: &'static str,
    ) -> Self {
        Self {
            inner,
            signals: Arc::default(),
            limit,
            deadline: Box::pin(tokio::time::sleep(Duration::ZERO)),
            armed: false,
            idle: None,
            write_deadline: None,
            metrics,
            transport,
        }
    }

    /// Close this socket once it has waited `idle` with no frame in hand.
    pub(crate) fn closing_idle(mut self, idle: Option<Duration>) -> Self {
        self.idle = idle.map(|limit| (limit, Box::pin(tokio::time::sleep(limit)), false));
        self
    }

    /// How a listener that buffers bytes itself says where its frames end.
    pub(crate) fn clock(&self) -> FrameClock {
        FrameClock(Arc::clone(&self.signals))
    }

    /// `codec`, telling this socket where each frame it decodes ends.
    pub(crate) fn decoder<D>(&self, codec: D) -> ClockedDecoder<D> {
        ClockedDecoder {
            inner: codec,
            clock: self.clock(),
            lease: None,
            grown: 0,
        }
    }

    /// `polled`, or an error once the peer has left writes pending for the limit.
    fn taken<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if polled.is_ready() {
            self.write_deadline = None;
            return polled;
        }
        let limit = self.limit;
        let deadline = self
            .write_deadline
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        if deadline.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        self.write_deadline = None;
        self.metrics
            .inc_connection_closed(self.transport, "write_timeout");
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the peer did not take a write within the frame timeout",
        )))
    }

    fn arm(&mut self) {
        self.deadline.as_mut().reset(Instant::now() + self.limit);
        self.armed = true;
    }

    /// Apply what the listener said since the last read.
    fn take_signals(&mut self) {
        if self.signals.ended.swap(false, Ordering::Relaxed) {
            self.armed = false;
        }
        match self.signals.held.swap(HELD_UNKNOWN, Ordering::Relaxed) {
            HELD_NOTHING => self.armed = false,
            HELD_PART if !self.armed => self.arm(),
            _ => {}
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Clocked<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        this.take_signals();
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if buf.filled().len() > before {
                    if let Some((_, _, waiting)) = &mut this.idle {
                        *waiting = false;
                    }
                    if !this.armed {
                        this.arm();
                    }
                }
                Poll::Ready(Ok(()))
            }
            Poll::Pending if this.armed && this.deadline.as_mut().poll(cx).is_ready() => {
                this.armed = false;
                this.metrics
                    .inc_connection_closed(this.transport, "frame_timeout");
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "a frame did not arrive whole within the frame timeout",
                )))
            }
            Poll::Pending if !this.armed => {
                let Some((limit, timer, waiting)) = &mut this.idle else {
                    return Poll::Pending;
                };
                if !*waiting {
                    timer.as_mut().reset(Instant::now() + *limit);
                    *waiting = true;
                }
                if timer.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                this.metrics.inc_connection_closed(this.transport, "idle");
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the connection sat idle past its limit",
                )))
            }
            other => other,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Clocked<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        let written = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.taken(cx, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        let written = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.taken(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let flushed = Pin::new(&mut this.inner).poll_flush(cx);
        this.taken(cx, flushed)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// A framing codec that tells its [`Clocked`] socket where each frame ends.
pub(crate) struct ClockedDecoder<D> {
    inner: D,
    clock: FrameClock,
    lease: Option<BufferLease>,
    /// Most bytes the current buffer has held.
    grown: usize,
}

impl<D> ClockedDecoder<D> {
    /// Move what is left in `src` to a new buffer once the old one has held
    /// more than [`KEPT`]. An emptied `BytesMut` keeps its whole allocation,
    /// and its `capacity` does not say so.
    fn renew(&mut self, src: &mut BytesMut) {
        if self.grown > KEPT && src.len() < self.grown {
            let mut fresh = BytesMut::with_capacity(KEPT.max(src.len()));
            fresh.extend_from_slice(src);
            *src = fresh;
            self.grown = src.len();
        }
    }

    /// Charge the bytes waiting for the rest of a frame to `lease`: the
    /// decode fails as out of memory once they do not fit.
    pub(crate) fn charging(mut self, lease: BufferLease) -> Self {
        self.lease = Some(lease);
        self
    }

    /// The codec inside.
    pub(crate) fn get_ref(&self) -> &D {
        &self.inner
    }

    /// The codec inside, to read what it counted.
    pub(crate) fn get_mut(&mut self) -> &mut D {
        &mut self.inner
    }
}

/// The next frame of `framed`. While the socket has nothing to read, the read
/// buffer gives back what it grew by.
pub(crate) async fn next_frame<S, D>(
    framed: &mut FramedRead<S, ClockedDecoder<D>>,
) -> Option<Result<D::Item, D::Error>>
where
    S: AsyncRead + Unpin,
    D: Framing,
{
    poll_fn(|cx| {
        let next = Pin::new(&mut *framed).poll_next(cx);
        if next.is_pending() {
            let mut buffer = std::mem::take(framed.read_buffer_mut());
            framed.decoder_mut().renew(&mut buffer);
            *framed.read_buffer_mut() = buffer;
        }
        next
    })
    .await
}

/// A codec that may be inside a frame whose bytes it has already consumed,
/// such as one it is discarding, so an empty buffer does not stop the clock.
pub(crate) trait Framing: Decoder {
    /// Inside a frame whose bytes are no longer in the buffer.
    fn mid_frame(&self) -> bool {
        false
    }
}

impl<D: Framing> Decoder for ClockedDecoder<D> {
    type Item = D::Item;
    type Error = D::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.grown = self.grown.max(src.len());
        let frame = self.inner.decode(src)?;
        if frame.is_some() {
            self.clock.frame_ended();
            // Its listener charges it, and must not find a request beside it here.
            if let Some(lease) = &mut self.lease {
                lease.resize(0);
            }
            // The frame alone keeps the buffer it grew.
            if self.grown > KEPT && src.len() <= KEPT {
                self.renew(src);
            }
        } else {
            self.clock
                .holding(!src.is_empty() || self.inner.mid_frame());
            if let Some(lease) = &mut self.lease
                && !lease.resize(growing(src.len()))
            {
                return Err(io::Error::from(io::ErrorKind::OutOfMemory).into());
            }
        }
        Ok(frame)
    }

    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.inner.decode_eof(src)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use bytes::Bytes;
    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::server::gelf::GelfFrameDecoder;
    use crate::server::syslog::framing::SyslogFrameDecoder;

    const LIMIT: Duration = Duration::from_millis(500);

    /// What the client does next: send bytes, or wait.
    enum Step {
        Send(&'static [u8]),
        Wait(Duration),
    }

    /// The frames a listener read, and whether one timed out.
    #[derive(Debug, PartialEq)]
    struct Read {
        frames: Vec<String>,
        timed_out: bool,
    }

    /// Run `steps` against a listener framed by `codec` that holds each frame
    /// for `hold` before it reads on, until a frame times out or the client closes.
    async fn run<D>(codec: D, steps: Vec<Step>, hold: Duration) -> Read
    where
        D: Framing<Item = Bytes, Error = io::Error>,
    {
        let (mut client, server) = tokio::io::duplex(1024);
        let socket = Clocked::new(server, LIMIT, Arc::new(Metrics::default()), "test");
        let decoder = socket.decoder(codec);
        let mut framed = FramedRead::new(socket, decoder);
        let mut read = Read {
            frames: Vec::new(),
            timed_out: false,
        };
        let sender = tokio::spawn(async move {
            for step in steps {
                match step {
                    Step::Send(bytes) => client.write_all(bytes).await.unwrap(),
                    Step::Wait(wait) => tokio::time::sleep(wait).await,
                }
            }
        });
        let listen = async {
            while let Some(frame) = next_frame(&mut framed).await {
                let Ok(frame) = frame else {
                    read.timed_out = true;
                    return;
                };
                read.frames
                    .push(String::from_utf8_lossy(&frame).into_owned());
                tokio::time::sleep(hold).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), listen)
            .await
            .unwrap();
        sender.abort();
        read
    }

    /// A frame that stops part way, or trickles in slower than the limit, times
    /// out. Waiting between whole frames, after a stray newline the codec
    /// skips, or while the frame before the next one is held does not count.
    #[tokio::test]
    async fn only_a_frame_in_progress_runs_the_clock() {
        let quiet = LIMIT * 3;
        let trickle = (0..12)
            .flat_map(|_| [Step::Send(b"x"), Step::Wait(LIMIT / 4)])
            .collect();
        let read = |frames: &[&str], timed_out: bool| Read {
            frames: frames.iter().map(ToString::to_string).collect(),
            timed_out,
        };
        let oversize_trickle = std::iter::once(Step::Send(b"70000 <"))
            .chain((0..12).flat_map(|_| [Step::Send(b"x"), Step::Wait(LIMIT / 4)]))
            .collect();
        let long_line: &'static [u8] = Box::leak(vec![b'b'; 70_000].into_boxed_slice());
        let long_line_trickle = std::iter::once(Step::Send(long_line))
            .chain((0..12).flat_map(|_| [Step::Send(b"b"), Step::Wait(LIMIT / 4)]))
            .collect();
        let cases: [(&str, Vec<Step>, Duration, Read); 7] = [
            (
                "an oversize octet frame trickled in while it is skipped",
                oversize_trickle,
                Duration::ZERO,
                read(&[], true),
            ),
            (
                "an oversize line trickled in while it is discarded",
                long_line_trickle,
                Duration::ZERO,
                read(&[], true),
            ),
            (
                "a frame that stops part way",
                vec![Step::Send(b"a\npar"), Step::Wait(quiet)],
                Duration::ZERO,
                read(&["a"], true),
            ),
            (
                "a frame trickled in slower than the limit",
                trickle,
                Duration::ZERO,
                read(&[], true),
            ),
            (
                "idle between whole frames",
                vec![Step::Send(b"a\n"), Step::Wait(quiet), Step::Send(b"b\n")],
                Duration::ZERO,
                read(&["a", "b"], false),
            ),
            (
                "idle after a stray newline",
                vec![
                    Step::Send(b"a\n"),
                    Step::Wait(quiet),
                    Step::Send(b"\n"),
                    Step::Wait(quiet),
                    Step::Send(b"b\n"),
                ],
                Duration::ZERO,
                read(&["a", "b"], false),
            ),
            (
                "the next frame begun behind a held one",
                vec![
                    Step::Send(b"a\nb"),
                    Step::Wait(quiet + LIMIT / 5),
                    Step::Send(b"\n"),
                ],
                quiet,
                read(&["a", "b"], false),
            ),
        ];
        let mut failed = Vec::new();
        for (name, steps, hold, want) in cases {
            let got = run(SyslogFrameDecoder::default(), steps, hold).await;
            if got != want {
                failed.push(format!("{name}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failed.is_empty(), "{}", failed.join("\n"));
    }

    /// A GELF message over the limit trickled in while it is discarded times
    /// out. One whose delimiter arrives in time costs itself and nothing after it.
    #[tokio::test]
    async fn a_gelf_message_being_discarded_runs_the_clock() {
        let oversize: &'static [u8] = Box::leak(vec![b'x'; 2_000].into_boxed_slice());
        let trickle = std::iter::once(Step::Send(oversize))
            .chain((0..12).flat_map(|_| [Step::Send(b"x"), Step::Wait(LIMIT / 4)]))
            .collect();
        let whole = vec![Step::Send(oversize), Step::Send(b"\0ok\0")];
        let cases: [(&str, Vec<Step>, Read); 2] = [
            (
                "trickled in while it is discarded",
                trickle,
                Read {
                    frames: Vec::new(),
                    timed_out: true,
                },
            ),
            (
                "its delimiter arrives in time",
                whole,
                Read {
                    frames: vec!["ok".to_string()],
                    timed_out: false,
                },
            ),
        ];
        let mut failed = Vec::new();
        for (name, steps, want) in cases {
            let got = run(GelfFrameDecoder::new(1_024), steps, Duration::ZERO).await;
            if got != want {
                failed.push(format!("{name}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failed.is_empty(), "{}", failed.join("\n"));
    }

    /// A connection keeps neither the buffer a frame grew nor the charge for it
    /// once the frame is whole, whatever was read behind it.
    #[tokio::test]
    async fn a_whole_frame_takes_its_buffer_with_it() {
        for (len, charged, behind) in [
            (12_000, 12_000, 4),
            (100_000, 200_000, 4),
            (100_000, 200_000, 20_000),
        ] {
            let pipeline = crate::pipeline::reserve::tests::pipeline(1 << 30, 0).await;
            let reserved = || pipeline.memory_guard().reserved_bytes();
            let (_client, server) = tokio::io::duplex(8);
            let mut decoder = Clocked::new(server, LIMIT, Arc::new(Metrics::default()), "test")
                .decoder(GelfFrameDecoder::new(1 << 20))
                .charging(pipeline.buffer_lease());

            let mut src = BytesMut::from(&vec![b'x'; len][..]);
            assert!(decoder.decode(&mut src).unwrap().is_none());
            assert_eq!(reserved(), charged);
            src.extend_from_slice(b"\0");
            src.extend_from_slice(&vec![b'y'; behind]);
            let frame = decoder.decode(&mut src).unwrap().unwrap();

            assert_eq!(frame.len(), len);
            assert_eq!(reserved(), 0, "{len} bytes with {behind} behind them");
            assert_eq!(src.len(), behind);
            assert!(
                behind > KEPT || src.capacity() <= KEPT,
                "{} kept",
                src.capacity()
            );
        }
    }

    /// A peer that stops reading gets the write deadline, not the task, whether
    /// the write waits for it or the flush does, as over TLS.
    #[tokio::test(start_paused = true)]
    async fn a_write_the_peer_does_not_take_times_out() {
        for buffer in [0, 1024] {
            let (server, _client) = tokio::io::duplex(8);
            let server = tokio::io::BufWriter::with_capacity(buffer, server);
            let mut socket = Clocked::new(server, LIMIT, Arc::new(Metrics::default()), "test");

            let sent = async {
                socket.write_all(&[0; 64]).await?;
                assert!(buffer > 0, "nothing holds the bytes back");
                socket.flush().await
            };
            let error = tokio::time::timeout(LIMIT * 4, sent)
                .await
                .expect("the write gave up")
                .expect_err("nothing took the bytes");
            assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{buffer}");
        }
    }
}
