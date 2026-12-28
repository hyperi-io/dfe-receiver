// Project:   dfe-receiver
// File:      src/server/listen.rs
// Purpose:   Bind a TCP listener, and sample what its connections log
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Bind a TCP listener whose connections have a fixed receive buffer, and
//! sample the failures those connections log.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};

use scalo::logger::log_sampled;
use tokio::net::{TcpListener, TcpSocket};

/// `SO_RCVBUF` for each connection, fixed because the kernel charges what it
/// buffers to the pod and the memory guard can't refuse it.
const RECEIVE_BUFFER: u32 = 128 * 1024;

/// The backlog [`TcpListener::bind`] uses.
const BACKLOG: u32 = 128;

/// Listen on `addr` as [`TcpListener::bind`] does, with [`RECEIVE_BUFFER`] set
/// before the listen so that every accepted connection inherits it.
pub(crate) fn listen(addr: SocketAddr) -> io::Result<TcpListener> {
    listen_with(addr, RECEIVE_BUFFER)
}

/// [`listen`], with `receive_buffer` bytes for each connection.
pub(crate) fn listen_with(addr: SocketAddr, receive_buffer: u32) -> io::Result<TcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    // On Windows the option lets another process take the port.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.set_recv_buffer_size(receive_buffer)?;
    socket.bind(addr)?;
    socket.listen(BACKLOG)
}

/// One kind of failure a peer can cause at the rate it connects, logged the
/// first time and then 1 in 100.
pub(crate) struct Sampled(AtomicU64);

impl Sampled {
    pub(crate) const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// Count a failure, returning how many there have been where this one is to
    /// be logged. The caller logs it, so the line has the listener's own target.
    pub(crate) fn due(&self) -> Option<u64> {
        log_sampled(&self.0, 100).then(|| self.0.load(Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_is_logged_once_and_then_one_in_a_hundred() {
        let failures = Sampled::new();
        let logged: Vec<u64> = (0..250).filter_map(|_| failures.due()).collect();
        assert_eq!(logged, [1, 100, 200]);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_accepted_connection_inherits_the_receive_buffer() {
        use socket2::SockRef;
        use tokio::net::TcpStream;

        // The IPv6 wildcard takes IPv4 clients too, as `TcpListener::bind` leaves it.
        for any in ["127.0.0.1:0", "[::]:0"] {
            let listener = listen(any.parse().unwrap()).unwrap();
            let port = listener.local_addr().unwrap().port();
            let client = TcpStream::connect(("127.0.0.1", port));
            let (client, accepted) = tokio::join!(client, listener.accept());
            let _client = client.unwrap();
            let (accepted, _) = accepted.unwrap();
            // Linux reports double what was asked for.
            let granted = SockRef::from(&accepted).recv_buffer_size().unwrap() / 2;
            assert_eq!(granted, RECEIVE_BUFFER as usize, "{any}");
        }
    }
}
