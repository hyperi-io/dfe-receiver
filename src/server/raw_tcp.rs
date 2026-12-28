// Project:   dfe-receiver
// File:      src/server/raw_tcp.rs
// Purpose:   The accept loop of the listeners that read a protocol off the socket
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The accept loop the raw TCP listeners share, plain or TLS.

use std::net::SocketAddr;
use std::time::Duration;

use scalo::tls::ServerTls;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::server::drain::Connections;
use crate::server::frame_clock::keep_alive;
use crate::server::http::Accept;
use crate::server::tls::handshake;

/// How a protocol reads one connection.
pub(crate) trait Serve: Clone + Send + 'static {
    /// Read `stream` from `peer` until it ends or `shutdown`, with `accept`'s
    /// clock on its frames.
    fn serve<S>(
        self,
        stream: S,
        peer: SocketAddr,
        accept: Accept,
        shutdown: CancellationToken,
    ) -> impl Future<Output = ()> + Send
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static;
}

/// One raw TCP listener.
pub(crate) struct RawTcp {
    /// The listener, as its log lines name it.
    pub(crate) name: String,
    pub(crate) accept: Accept,
    pub(crate) tls: Option<ServerTls>,
    pub(crate) keepalive: Option<Duration>,
}

impl RawTcp {
    /// Hand each connection `listener` takes to `protocol` until `shutdown`,
    /// then drain them.
    pub(crate) async fn run(
        self,
        listener: TcpListener,
        protocol: impl Serve,
        shutdown: CancellationToken,
    ) {
        let connections = Connections::default();
        loop {
            let (stream, peer) = tokio::select! {
                () = shutdown.cancelled() => break,
                result = listener.accept() => match result {
                    Ok(connection) => connection,
                    Err(e) => {
                        self.accept.failed(&e).await;
                        continue;
                    }
                },
            };

            // Rejected before the TLS handshake and before any frame is read.
            let Some(open) = self.accept.admit(peer) else {
                continue;
            };
            if let Some(idle) = self.keepalive
                && let Err(e) = keep_alive(&stream, idle)
            {
                debug!(peer = %peer, error = %e, "{}: keepalive not set", self.name);
            }

            let (accept, tls) = (self.accept.clone(), self.tls.clone());
            let (protocol, shutdown) = (protocol.clone(), shutdown.clone());
            connections.spawn(async move {
                let _open = open;
                if !accept.first_byte(&stream, &shutdown).await {
                    return;
                }
                let Some(tls) = tls else {
                    protocol.serve(stream, peer, accept, shutdown).await;
                    return;
                };
                let secured = handshake(&tls, stream, peer, &accept.metrics);
                if let Some(Some(stream)) = shutdown.run_until_cancelled(secured).await {
                    protocol.serve(stream, peer, accept, shutdown).await;
                }
            });
        }

        info!("{} stopping", self.name);
        drop(listener);
        connections.drain(self.accept.transport).await;
    }
}
