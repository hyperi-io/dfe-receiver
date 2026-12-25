// Project:   dfe-receiver
// File:      src/server/listen.rs
// Purpose:   Bind a TCP listener whose connections have a fixed receive buffer
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Bind a TCP listener whose connections have a fixed receive buffer.

use std::io;
use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpSocket};

/// `SO_RCVBUF` for each connection, fixed because the kernel charges what it
/// buffers to the pod and the memory guard can't refuse it.
const RECEIVE_BUFFER: u32 = 128 * 1024;

/// The backlog [`TcpListener::bind`] uses.
const BACKLOG: u32 = 128;

/// Listen on `addr` as [`TcpListener::bind`] does, with [`RECEIVE_BUFFER`] set
/// before the listen so that every accepted connection inherits it.
pub(crate) fn listen(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = match addr {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    // On Windows the option lets another process take the port.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.set_recv_buffer_size(RECEIVE_BUFFER)?;
    socket.bind(addr)?;
    socket.listen(BACKLOG)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use socket2::SockRef;
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn an_accepted_connection_inherits_the_receive_buffer() {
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
