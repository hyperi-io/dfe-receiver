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
//! by [`HANDOVER_BYTES`], and a read that finds it full is counted as dropped.

use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::{Bytes, BytesMut};
use quinn_udp::{RecvMeta, UdpSocketState};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::convert::Converter;
use super::{TRANSPORT, decode_lossy, listener_ingest};
use crate::error::{Error, Result};
use crate::metrics::{DropReason, Metrics};
use crate::pipeline::PipelineState;
use crate::server::ip_filter::IpFilter;
use crate::server::kernel_drops::poll_kernel_drops;
use crate::server::traits::BoundAddr;

/// Debounced timestamp for syslog UDP recv error warnings (1 per 5s).
static SYSLOG_UDP_WARN: AtomicU64 = AtomicU64::new(0);

/// One read buffer: a whole datagram, or the kernel's 64 KiB cap on a run of
/// datagrams coalesced by receive offload.
const BUFFER_SIZE: usize = 64 * 1024;

/// Most bytes of datagrams read and not yet through the pipeline.
const HANDOVER_BYTES: usize = 16 * 1024 * 1024;

/// One datagram off the socket and its sender.
type Datagram = (Bytes, SocketAddr);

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
        let poller = tokio::spawn(poll_kernel_drops(
            ports,
            move |n| drop_metrics.add_records_dropped(TRANSPORT, DropReason::Kernel, n),
            drops.clone(),
        ));

        let this = Arc::new(self);
        let (handover, queued) = handover(HANDOVER_BYTES);
        let reader = Arc::clone(&this).read(socket, batch, handover, shutdown.clone());
        let reader = tokio::spawn(reader);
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
        handover: Handover,
        shutdown: CancellationToken,
    ) {
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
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
            let admitted = self.admit(&batch);
            if admitted.is_empty() {
                continue;
            }
            if let Err(lost) = handover.give(admitted) {
                self.lose(DropReason::QueueFull, lost);
            }
        }
    }

    /// The last read's datagrams the IP filter admits, copied out of the read
    /// buffers.
    fn admit(&self, batch: &Batch) -> Vec<Datagram> {
        let mut bytes = BytesMut::with_capacity(batch.datagrams().map(|(d, _)| d.len()).sum());
        let mut admitted = Vec::with_capacity(batch.datagrams().count());
        for (data, peer) in batch.datagrams() {
            // UDP has no connection to reject, so the filter runs per
            // datagram, before the payload is read.
            if !self.ip_filter.admits(peer, TRANSPORT, &self.metrics) {
                continue;
            }
            self.metrics.inc_requests_total(TRANSPORT);
            self.metrics
                .add_bytes_received(TRANSPORT, data.len() as u64);
            bytes.extend_from_slice(data);
            admitted.push((bytes.split().freeze(), peer));
        }
        admitted
    }

    /// Count `lost` datagrams that were read and will not be sent.
    fn lose(&self, reason: DropReason, lost: usize) {
        for _ in 0..lost {
            self.metrics.inc_requests_error(TRANSPORT);
        }
        self.metrics
            .add_records_dropped(TRANSPORT, reason, lost as u64);
    }

    /// Convert what the reader queued and hand it to the pipeline, in batches
    /// of up to `batch_size`, until the reader stops and the queue is empty.
    async fn send(&self, mut queued: mpsc::UnboundedReceiver<Chunk>, shutdown: &CancellationToken) {
        let mut payloads: Vec<Bytes> = Vec::with_capacity(self.batch_size);
        let mut next: Option<Chunk> = None;
        loop {
            let first = match next.take() {
                Some(chunk) => Some(chunk),
                None => queued.recv().await,
            };
            let Some(first) = first else {
                return;
            };
            let mut count = first.datagrams.len();
            let mut held = vec![first];
            while let Ok(chunk) = queued.try_recv() {
                if count + chunk.datagrams.len() > self.batch_size {
                    next = Some(chunk);
                    break;
                }
                count += chunk.datagrams.len();
                held.push(chunk);
            }
            for (data, peer) in held.iter().flat_map(|chunk| &chunk.datagrams) {
                if let Some(payload) = self.convert(data, *peer) {
                    payloads.push(payload);
                }
            }
            let lost = self.offer(&payloads).await;
            payloads.clear();
            // A sink that stopped taking records must not hold up the exit.
            if lost > 0 && shutdown.is_cancelled() {
                break;
            }
        }
        let mut left = next.map_or(0, |chunk| chunk.datagrams.len());
        while let Some(chunk) = queued.recv().await {
            left += chunk.datagrams.len();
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
                None
            }
        }
    }

    /// Hand one batch to the pipeline. A datagram has no answer to carry a
    /// retry, so every record not taken is gone, counted, and returned.
    async fn offer(&self, payloads: &[Bytes]) -> usize {
        if payloads.is_empty() {
            return 0;
        }
        let outcome = self
            .pipeline
            .process_batch(payloads, &listener_ingest())
            .await;
        let lost = payloads.len() - outcome.accepted;
        for _ in 0..outcome.accepted {
            self.metrics.inc_requests_success(TRANSPORT);
        }
        for _ in 0..lost {
            self.metrics.inc_requests_error(TRANSPORT);
        }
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
        lost
    }
}

/// One read's datagrams, holding their share of the queue until dropped.
struct Chunk {
    datagrams: Vec<Datagram>,
    _share: OwnedSemaphorePermit,
}

/// The reader's end of the queue to the pipeline.
struct Handover {
    queue: mpsc::UnboundedSender<Chunk>,
    free: Arc<Semaphore>,
    limit: usize,
}

/// A queue holding up to `limit` bytes of datagrams.
fn handover(limit: usize) -> (Handover, mpsc::UnboundedReceiver<Chunk>) {
    let (queue, queued) = mpsc::unbounded_channel();
    let free = Arc::new(Semaphore::new(limit));
    (Handover { queue, free, limit }, queued)
}

impl Handover {
    /// Queue one read without waiting, or `Err` with the datagrams lost when
    /// there is no room for them.
    fn give(&self, datagrams: Vec<Datagram>) -> std::result::Result<(), usize> {
        let count = datagrams.len();
        let size: usize = datagrams
            .iter()
            .map(|(data, _)| data.len() + size_of::<Datagram>())
            .sum();
        // A read larger than the whole queue goes in when the queue is empty.
        let share = u32::try_from(size.min(self.limit)).unwrap_or(u32::MAX);
        let Ok(share) = Arc::clone(&self.free).try_acquire_many_owned(share) else {
            return Err(count);
        };
        let chunk = Chunk {
            datagrams,
            _share: share,
        };
        self.queue.send(chunk).map_err(|_| count)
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

    /// A full queue turns a read away with its datagram count, and takes one
    /// once the queue has room.
    #[test]
    fn a_full_handover_turns_a_read_away_until_there_is_room() {
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let read = |n| vec![(Bytes::from(vec![0_u8; 100]), peer); n];
        let (handover, mut queued) = handover(4 * (100 + size_of::<Datagram>()));

        assert_eq!(handover.give(read(3)), Ok(()));
        assert_eq!(handover.give(read(2)), Err(2));
        assert_eq!(handover.give(read(1)), Ok(()));
        assert_eq!(handover.give(read(1)), Err(1));
        drop(queued.try_recv().unwrap());
        drop(queued.try_recv().unwrap());
        assert_eq!(handover.give(read(9)), Ok(()), "larger than the queue");
        assert_eq!(handover.give(read(1)), Err(1));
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
