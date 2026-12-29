// Project:   dfe-receiver
// File:      src/server/syslog/udp.rs
// Purpose:   Syslog UDP listener: sized receive buffer, batched reads
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The syslog UDP listener.
//!
//! The socket's receive buffer is set from `syslog.udp_recv_buffer_size`, and
//! datagrams the kernel drops when it is full are counted from
//! `/proc/net/udp`. Each wake reads every datagram ready, up to
//! `syslog.udp_batch_size`, through `quinn-udp` (`recvmmsg` on Linux).
//!
//! The reads run on their own task, so a slow pipeline does not leave
//! datagrams to overflow the kernel buffer. They pass over in a queue bounded
//! by `syslog.udp_queue_size`, and a read that doesn't fit counts as dropped.

use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use quinn_udp::{RecvMeta, UdpSocketState};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info, warn};

use super::convert::Converter;
use super::{TRANSPORT, decode_lossy, listener_ingest};
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::PipelineState;
use crate::server::drain::CONNECTION_DRAIN;
use crate::server::ip_filter::IpFilter;
use crate::server::kernel_drops::poll_kernel_drops;
use crate::server::traits::BoundAddr;

/// Debounced timestamp for syslog UDP recv error warnings (1 per 5s).
static SYSLOG_UDP_WARN: AtomicU64 = AtomicU64::new(0);

/// One read buffer: a whole datagram, or the kernel's 64 KiB cap on a run of
/// datagrams coalesced by receive offload.
const BUFFER_SIZE: usize = 64 * 1024;

/// One UDP listener's settings.
pub(super) struct UdpListener {
    pub(super) bind_addr: SocketAddr,
    pub(super) pipeline: Arc<PipelineState>,
    pub(super) metrics: Arc<Metrics>,
    pub(super) converter: Converter,
    pub(super) ip_filter: IpFilter,
    pub(super) bound: BoundAddr,
    pub(super) recv_buffer_size: usize,
    pub(super) batch_size: usize,
    pub(super) queue_size: usize,
}

/// Bind `addr` with a receive buffer of `recv_buffer_size` bytes, saying when
/// the kernel granted less.
pub(super) fn bind(addr: SocketAddr, recv_buffer_size: usize) -> Result<UdpSocket> {
    let fail = |what: &str, e: io::Error| Error::Server(format!("syslog UDP {what}: {e}"));
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))
        .map_err(|e| fail("socket", e))?;
    socket
        .set_recv_buffer_size(recv_buffer_size)
        .map_err(|e| fail("SO_RCVBUF", e))?;
    // Linux reports double the payload room it grants, so a grant below the
    // ask means net.core.rmem_max capped it.
    match socket.recv_buffer_size() {
        Ok(granted) if granted < recv_buffer_size => warn!(
            asked = recv_buffer_size,
            granted,
            "Syslog UDP receive buffer is smaller than syslog.udp_recv_buffer_size; raise net.core.rmem_max"
        ),
        Ok(_) => {}
        Err(e) => debug!(error = %e, "Syslog UDP receive buffer size unreadable"),
    }
    socket
        .set_nonblocking(true)
        .map_err(|e| fail("set_nonblocking", e))?;
    socket.bind(&addr.into()).map_err(|e| fail("bind", e))?;
    UdpSocket::from_std(socket.into()).map_err(|e| fail("register", e))
}

impl UdpListener {
    /// Read datagrams until `shutdown`.
    pub(super) async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let socket = bind(self.bind_addr, self.recv_buffer_size)?;
        let batch = Batch::new(&socket, self.batch_size)?;
        let local = socket.local_addr();
        let _serving = self.bound.publish(&local);
        info!(addr = %self.bind_addr, protocol = "udp", "Syslog UDP listener started");

        let drops = shutdown.child_token();
        let drop_metrics = Arc::clone(&self.metrics);
        let ports = local.map(|a| vec![a.port()]).unwrap_or_default();
        // Both tasks end with this one, so an aborted listener frees its port.
        let poller = AbortOnDropHandle::new(tokio::spawn(poll_kernel_drops(
            ports,
            move |n| drop_metrics.add_records_dropped(TRANSPORT, DropReason::Kernel, n),
            drops.clone(),
        )));

        let this = Arc::new(self);
        let (handover, queued) = handover(this.queue_size);
        let reader = Arc::clone(&this).read(socket, batch, handover, shutdown.clone());
        let reader = AbortOnDropHandle::new(tokio::spawn(reader));
        this.send(queued, &shutdown).await;
        if let Err(e) = reader.await {
            return Err(Error::Server(format!("syslog UDP reader: {e}")));
        }

        info!("Syslog UDP listener stopping");
        drops.cancel();
        if let Err(e) = poller.await {
            warn!(error = %e, "Syslog UDP drop poller ended abnormally");
        }
        Ok(())
    }

    /// Read the socket into the hand-over until `shutdown`.
    async fn read(
        self: Arc<Self>,
        socket: UdpSocket,
        mut batch: Batch,
        mut handover: Handover,
        shutdown: CancellationToken,
    ) {
        let mut read = Read::default();
        let mut stopping = pin!(shutdown.cancelled());
        loop {
            tokio::select! {
                biased;
                () = &mut stopping => return,
                ready = socket.readable() => {
                    if let Err(e) = ready {
                        self.warn_recv(&e);
                        continue;
                    }
                }
            }
            if let Err(e) = batch.receive(&socket) {
                self.warn_recv(&e);
            }
            self.admit(&batch, &mut read);
            if let Err(lost) = handover.give(&mut read) {
                self.lose(DropReason::QueueFull, lost);
            }
        }
    }

    /// Copy the last read's datagrams the IP filter admits into `read`.
    fn admit(&self, batch: &Batch, read: &mut Read) {
        read.clear();
        for (data, peer) in batch.datagrams() {
            // UDP has no connection to reject, so the filter runs per
            // datagram, before the payload is read.
            if !self.ip_filter.admits(peer, TRANSPORT, &self.metrics) {
                continue;
            }
            self.metrics.inc_requests_total(TRANSPORT);
            self.metrics
                .add_bytes_received(TRANSPORT, data.len() as u64);
            read.push(data, peer);
        }
    }

    /// Count `lost` datagrams that were read and will not be sent.
    fn lose(&self, reason: DropReason, lost: usize) {
        self.metrics.add_requests_error(TRANSPORT, lost as u64);
        self.metrics
            .add_records_dropped(TRANSPORT, reason, lost as u64);
    }

    /// Convert what the reader queued and hand it to the pipeline, in batches
    /// of up to `batch_size`, until the reader stops and the queue is empty. The
    /// queue gets as long after `shutdown` as a connection does, and what is
    /// left in it is counted as dropped.
    async fn send(&self, mut queued: Queued, shutdown: &CancellationToken) {
        let mut payloads: Vec<Bytes> = Vec::with_capacity(self.batch_size);
        let mut held: Vec<Chunk> = Vec::new();
        let mut next: Option<Chunk> = None;
        let mut overdue = pin!(async {
            shutdown.cancelled().await;
            tokio::time::sleep(CONNECTION_DRAIN).await;
        });
        let mut left = 0;
        loop {
            let first = match next.take() {
                Some(chunk) => Some(chunk),
                None => queued.chunks.recv().await,
            };
            let Some(first) = first else {
                break;
            };
            let mut count = first.read.len();
            held.push(first);
            while let Ok(chunk) = queued.chunks.try_recv() {
                if count + chunk.read.len() > self.batch_size {
                    next = Some(chunk);
                    break;
                }
                count += chunk.read.len();
                held.push(chunk);
            }
            for (data, peer) in held.iter().flat_map(|chunk| chunk.read.iter()) {
                if let Some(payload) = self.convert(data, peer) {
                    payloads.push(payload);
                }
            }
            let sent = tokio::select! {
                biased;
                sent = self.offer(&payloads) => sent,
                () = &mut overdue => {
                    left += payloads.len();
                    Sent::Untaken
                }
            };
            payloads.clear();
            for chunk in held.drain(..) {
                queued.give_back(chunk);
            }
            // A sink that stopped taking records must not hold up the exit.
            if sent == Sent::Untaken && shutdown.is_cancelled() {
                break;
            }
        }
        left += next.map_or(0, |chunk| chunk.read.len());
        while let Some(chunk) = queued.chunks.recv().await {
            left += chunk.read.len();
        }
        self.lose(DropReason::Shutdown, left);
    }

    fn warn_recv(&self, e: &io::Error) {
        if scalo::logger::log_debounced(&SYSLOG_UDP_WARN, 5000) {
            warn!(addr = %self.bind_addr, error = %e, "Syslog UDP recv error (throttled to 1/5s)");
        }
    }

    /// One datagram as a pipeline payload, or `None` when it does not convert.
    fn convert(&self, data: &[u8], peer: SocketAddr) -> Option<Bytes> {
        let raw = decode_lossy(data, &self.metrics);
        match self.converter.convert(&raw) {
            Ok(payload) => Some(payload),
            Err(e) => {
                debug!(peer = %peer, error = %e, "Syslog UDP parse error");
                self.metrics.inc_parse_failure(TRANSPORT);
                self.metrics.inc_requests_error(TRANSPORT);
                self.metrics
                    .add_records_dropped(TRANSPORT, DropReason::Rejected, 1);
                None
            }
        }
    }

    /// Hand one batch to the pipeline. A datagram has no answer to carry a
    /// retry, so every record not taken is gone, and counted.
    async fn offer(&self, payloads: &[Bytes]) -> Sent {
        if payloads.is_empty() {
            return Sent::Settled;
        }
        let outcome = self
            .pipeline
            .process_batch(payloads, &listener_ingest())
            .await;
        let lost = payloads.len() - outcome.accepted;
        self.metrics
            .add_requests_success(TRANSPORT, outcome.accepted as u64);
        self.metrics.add_requests_error(TRANSPORT, lost as u64);
        let sent = match outcome.unavailable {
            Some(_) => Sent::Untaken,
            None => Sent::Settled,
        };
        let rejected = outcome.rejected as u64;
        self.metrics
            .add_records_dropped(TRANSPORT, DropReason::Rejected, rejected);
        self.metrics.add_records_dropped(
            TRANSPORT,
            DropReason::Unavailable,
            lost as u64 - rejected,
        );
        if let Some(e) = outcome.into_error() {
            debug!(error = %e, lost, "Syslog UDP batch not wholly taken");
        }
        sent
    }
}

/// What the pipeline made of one batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// Every record was taken, or refused for good.
    Settled,
    /// The pipeline stopped part way, or did not answer in time.
    Untaken,
}

/// One read's datagrams, end to end in one buffer.
#[derive(Default)]
struct Read {
    bytes: Vec<u8>,
    /// Where each datagram ends in `bytes`, and its sender.
    ends: Vec<(usize, SocketAddr)>,
}

impl Read {
    fn push(&mut self, data: &[u8], peer: SocketAddr) {
        self.bytes.extend_from_slice(data);
        self.ends.push((self.bytes.len(), peer));
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
    }

    /// The datagrams held.
    fn len(&self) -> usize {
        self.ends.len()
    }

    fn iter(&self) -> impl Iterator<Item = (&[u8], SocketAddr)> {
        let mut start = 0;
        self.ends.iter().map(move |&(end, peer)| {
            let data = &self.bytes[start..end];
            start = end;
            (data, peer)
        })
    }

    /// The memory this takes.
    fn size(&self) -> usize {
        size_of::<Chunk>()
            + self.bytes.capacity()
            + self.ends.capacity() * size_of::<(usize, SocketAddr)>()
    }
}

/// One read on its way to the pipeline, with its share of the queue until dropped.
struct Chunk {
    read: Read,
    share: usize,
    held: Arc<AtomicUsize>,
}

impl Drop for Chunk {
    fn drop(&mut self) {
        self.held.fetch_sub(self.share, Ordering::Relaxed);
    }
}

/// Emptied reads kept for the reader to fill again.
const SPARE_READS: usize = 4;

/// The largest read kept to fill again.
const SPARE_SIZE: usize = 64 * 1024;

/// The reader's end of the queue to the pipeline. The queue is bounded by the
/// memory in it, not by its length.
struct Handover {
    chunks: mpsc::UnboundedSender<Chunk>,
    spare: mpsc::Receiver<Read>,
    held: Arc<AtomicUsize>,
    limit: usize,
}

/// The pipeline's end of the queue.
struct Queued {
    chunks: mpsc::UnboundedReceiver<Chunk>,
    spare: mpsc::Sender<Read>,
}

/// A queue holding up to `limit` bytes of reads.
fn handover(limit: usize) -> (Handover, Queued) {
    let (queue, chunks) = mpsc::unbounded_channel();
    let (give, spare) = mpsc::channel(SPARE_READS);
    let handover = Handover {
        chunks: queue,
        spare,
        held: Arc::default(),
        limit,
    };
    let queued = Queued {
        chunks,
        spare: give,
    };
    (handover, queued)
}

impl Handover {
    /// Queue `read` without waiting, leaving an empty one in its place, or
    /// `Err` with the datagrams lost when there is no room for them.
    fn give(&mut self, read: &mut Read) -> std::result::Result<(), usize> {
        let count = read.len();
        if count == 0 {
            return Ok(());
        }
        let share = read.size();
        // Only the reader adds, so the room seen here cannot shrink before the
        // add. A read larger than the whole queue goes in when it is empty.
        let held = self.held.load(Ordering::Relaxed);
        if held > 0 && held + share > self.limit {
            return Err(count);
        }
        self.held.fetch_add(share, Ordering::Relaxed);
        let empty = self.spare.try_recv().unwrap_or_default();
        let chunk = Chunk {
            read: std::mem::replace(read, empty),
            share,
            held: Arc::clone(&self.held),
        };
        self.chunks.send(chunk).map_err(|_| count)
    }
}

impl Queued {
    /// Release a sent chunk's share, and its buffers to the reader.
    fn give_back(&self, mut chunk: Chunk) {
        if chunk.share <= SPARE_SIZE {
            let mut read = std::mem::take(&mut chunk.read);
            read.clear();
            // Enough are waiting already.
            let _ = self.spare.try_send(read);
        }
    }
}

/// Buffers for one batch of datagrams, reused across reads.
struct Batch {
    state: UdpSocketState,
    buffers: Vec<Vec<u8>>,
    meta: Vec<RecvMeta>,
    /// Each datagram the last read filled: its buffer, its span there, its sender.
    received: Vec<(usize, usize, usize, SocketAddr)>,
}

impl Batch {
    fn new(socket: &UdpSocket, capacity: usize) -> Result<Self> {
        let capacity = capacity.max(1);
        let state = UdpSocketState::new(socket.into())
            .map_err(|e| Error::Server(format!("syslog UDP socket state: {e}")))?;
        Ok(Self {
            state,
            buffers: (0..capacity).map(|_| vec![0; BUFFER_SIZE]).collect(),
            meta: vec![RecvMeta::default(); capacity],
            received: Vec::with_capacity(capacity),
        })
    }

    /// The datagrams the last [`receive`](Self::receive) read.
    fn datagrams(&self) -> impl Iterator<Item = (&[u8], SocketAddr)> {
        self.received
            .iter()
            .map(|&(buf, start, end, peer)| (&self.buffers[buf][start..end], peer))
    }

    /// Read every datagram ready, until the buffers are full or none is left.
    ///
    /// An error after some datagrams were read keeps them.
    fn receive(&mut self, socket: &UdpSocket) -> io::Result<()> {
        let Self {
            state,
            buffers,
            meta,
            received,
        } = self;
        received.clear();
        let mut used = 0;
        while used < buffers.len() {
            let mut slices: Vec<IoSliceMut<'_>> = buffers[used..]
                .iter_mut()
                .take(quinn_udp::BATCH_SIZE)
                .map(|buf| IoSliceMut::new(buf))
                .collect();
            let metas = &mut meta[used..used + slices.len()];
            let read = socket.try_io(Interest::READABLE, || {
                state.recv(socket.into(), &mut slices, metas)
            });
            let filled = match read {
                Ok(filled) => filled,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) => return Err(e),
            };
            for (i, m) in metas.iter().take(filled).enumerate() {
                // Receive offload joins equal-sized datagrams from one sender,
                // each `stride` bytes but the last.
                let stride = m.stride.max(1);
                let mut start = 0;
                while start < m.len {
                    let end = (start + stride).min(m.len);
                    received.push((used + i, start, end, m.addr));
                    start = end;
                }
            }
            used += filled;
            if filled == 0 {
                return Ok(());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::config::{RawCapture, SharedConfig};

    /// A full queue turns a read away with its datagram count, and takes one
    /// once the queue has room.
    #[test]
    fn a_full_handover_turns_a_read_away_until_there_is_room() {
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let read = |n: u8| {
            let mut read = Read::default();
            for i in 0..n {
                read.push(&[i; 100], peer);
            }
            read
        };
        let limit = read(3).size() + read(1).size();
        let (mut handover, mut queued) = handover(limit);

        assert_eq!(handover.give(&mut Read::default()), Ok(()), "nothing read");
        assert_eq!(handover.give(&mut read(3)), Ok(()));
        assert_eq!(handover.give(&mut read(2)), Err(2));
        assert_eq!(handover.give(&mut read(1)), Ok(()));
        assert_eq!(handover.give(&mut read(1)), Err(1));

        let first = queued.chunks.try_recv().unwrap();
        let sent: Vec<_> = first
            .read
            .iter()
            .map(|(data, peer)| (data.to_vec(), peer))
            .collect();
        assert_eq!(sent, [0, 1, 2].map(|i| (vec![i; 100], peer)));
        queued.give_back(first);
        drop(queued.chunks.try_recv().unwrap());
        let mut large = read(9);
        assert_eq!(handover.give(&mut large), Ok(()), "larger than the queue");
        assert!(large.len() == 0 && large.bytes.capacity() > 0, "no spare");
        assert_eq!(handover.give(&mut read(1)), Err(1));
    }

    /// A record refused for good while the queue drains at shutdown costs
    /// itself and none behind it.
    #[tokio::test]
    async fn a_refusal_at_shutdown_leaves_the_queue_draining() {
        let mut config = crate::config::test_config();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".to_string();
        config.validation.dlq_on_invalid = false;
        config.validation.required_fields = vec!["hostname".to_string()];
        let pipeline = PipelineState::new(SharedConfig::new(config), CancellationToken::new())
            .await
            .unwrap();
        let udp = UdpListener {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ip_filter: IpFilter::from_config(&pipeline.config().server.ip_filter),
            pipeline: Arc::new(pipeline),
            metrics: Arc::default(),
            converter: Converter::new(jiff::tz::Offset::UTC, RawCapture::OFF),
            bound: BoundAddr::default(),
            recv_buffer_size: 0,
            batch_size: 1,
            queue_size: 4096,
        };
        let (mut handover, queued) = handover(udp.queue_size);
        for line in ["<14>no host", "<14>Oct 11 22:14:15 web01 app: a"] {
            let mut read = Read::default();
            read.push(line.as_bytes(), udp.bind_addr);
            handover.give(&mut read).unwrap();
        }
        drop(handover);
        let shutdown = CancellationToken::new();
        shutdown.cancel();

        udp.send(queued, &shutdown).await;

        assert_eq!(udp.metrics.get_requests_success(), 1);
        assert_eq!(udp.metrics.get_records_dropped(), 1);
    }

    /// The receive buffer is asked for, and every datagram sent in a burst
    /// larger than one batch is read, in batches no larger than asked.
    #[tokio::test]
    async fn a_burst_is_read_in_batches_with_nothing_lost() {
        let socket = bind("127.0.0.1:0".parse().unwrap(), 256 * 1024).unwrap();
        let granted = socket2::SockRef::from(&socket).recv_buffer_size().unwrap();
        assert!(granted >= 200 * 1024, "asked 256 KiB, granted {granted}");

        let addr = socket.local_addr().unwrap();
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let sent: Vec<String> = (0..150).map(|i| format!("<14>datagram {i}")).collect();
        for line in &sent {
            sender.send_to(line.as_bytes(), addr).unwrap();
        }

        let mut batch = Batch::new(&socket, 64).unwrap();
        let mut got = Vec::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while got.len() < sent.len() && tokio::time::Instant::now() < deadline {
            socket.readable().await.unwrap();
            batch.receive(&socket).unwrap();
            let read: Vec<String> = batch
                .datagrams()
                .map(|(data, peer)| {
                    assert_eq!(peer, sender.local_addr().unwrap());
                    String::from_utf8(data.to_vec()).unwrap()
                })
                .collect();
            assert!(
                read.len() <= 64,
                "a batch of {} over the 64 asked",
                read.len()
            );
            got.extend(read);
        }
        assert_eq!(got, sent);
    }
}
