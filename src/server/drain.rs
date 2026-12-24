// Project:   dfe-receiver
// File:      src/server/drain.rs
// Purpose:   End a listener's connections before the sinks are flushed
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The connections of one listener, ended at shutdown.
//!
//! A connection task that outlived its listener could reach the pipeline, or
//! acknowledge its sender, after the sinks were flushed. Each listener spawns
//! its connections here and drains them before it returns.

use std::future::Future;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;

use crate::pipeline::acks;

/// How long the connections still open at shutdown get to finish: past the
/// hold a held answer keeps, with time to write it.
const CONNECTION_DRAIN: Duration = acks::SHUTDOWN_HOLD.saturating_add(Duration::from_secs(1));

/// The connection tasks of one listener.
#[derive(Default)]
pub(crate) struct Connections {
    open: TaskTracker,
    cut: CancellationToken,
}

impl Connections {
    /// Run `connection` until it ends, or until a drain cuts it.
    pub(crate) fn spawn<F>(&self, connection: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let cut = self.cut.clone();
        self.open.spawn(async move {
            cut.run_until_cancelled(connection).await;
        });
    }

    /// Wait no longer than [`CONNECTION_DRAIN`] for every connection to end,
    /// then cut the rest, counted under `transport` in the log.
    pub(crate) async fn drain(self, transport: &str) {
        self.open.close();
        if tokio::time::timeout(CONNECTION_DRAIN, self.open.wait())
            .await
            .is_err()
        {
            warn!(
                transport,
                open = self.open.len(),
                "Connections still open at shutdown are dropped"
            );
            self.cut.cancel();
            self.open.wait().await;
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;
    use crate::config::{Config, FluentConfig, GelfConfig, LumberjackConfig, SharedConfig};
    use crate::config::{RawCapture, SyslogConfig};
    use crate::metrics::Metrics;
    use crate::pipeline::PipelineState;
    use crate::server::fluent::FluentHandler;
    use crate::server::gelf::GelfHandler;
    use crate::server::lumberjack::LumberjackHandler;
    use crate::server::syslog::SyslogHandler;
    use crate::server::traits::{BoundAddr, ProtocolHandler};

    /// A Lumberjack window of one event.
    fn lumberjack_window() -> Vec<u8> {
        let event = br#"{"a":1}"#;
        let mut frame = b"2W\0\0\0\x012J\0\0\0\x01".to_vec();
        frame.extend_from_slice(&u32::try_from(event.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(event);
        frame
    }

    /// A Forward message asking for an ack.
    fn fluent_chunk() -> Vec<u8> {
        use rmpv::Value;
        let message = Value::Array(vec![
            Value::from("tag"),
            Value::from(1_700_000_000),
            Value::Map(vec![(Value::from("a"), Value::from(1))]),
            Value::Map(vec![(Value::from("chunk"), Value::from("c1"))]),
        ]);
        let mut frame = Vec::new();
        rmpv::encode::write_value(&mut frame, &message).unwrap();
        frame
    }

    fn listener(name: &str, pipeline: Arc<PipelineState>) -> (Box<dyn ProtocolHandler>, BoundAddr) {
        let metrics = Arc::new(Metrics::default());
        let any = "127.0.0.1:0".to_string();
        match name {
            "syslog" => {
                let config = SyslogConfig {
                    udp_bind_address: any.clone(),
                    tcp_bind_address: any,
                    ..SyslogConfig::default()
                };
                let handler = SyslogHandler::new(config, RawCapture::OFF, pipeline, metrics);
                let bound = handler.tcp_bound_addr();
                (Box::new(handler), bound)
            }
            "gelf" => {
                let config = GelfConfig {
                    bind_address: any,
                    ..GelfConfig::default()
                };
                let handler = GelfHandler::new(config, pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
            "fluent" => {
                let config = FluentConfig {
                    bind_address: any,
                    ..FluentConfig::default()
                };
                let handler = FluentHandler::new(config, pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
            _ => {
                let config = LumberjackConfig {
                    bind_address: any,
                    ..LumberjackConfig::default()
                };
                let handler = LumberjackHandler::new(config, pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
        }
    }

    /// Once a listener has returned from a shutdown, none of its connections is
    /// still being served: not a silent one, nor one held on a destination that
    /// never answers.
    #[tokio::test]
    async fn no_connection_outlives_its_listener() {
        let cases: [(&str, &str, Vec<u8>); 6] = [
            ("syslog", "silent", Vec::new()),
            ("gelf", "silent", Vec::new()),
            ("fluent", "silent", Vec::new()),
            ("lumberjack", "silent", Vec::new()),
            ("fluent", "held", fluent_chunk()),
            ("lumberjack", "held", lumberjack_window()),
        ];
        let mut left = Vec::new();
        for (name, state, sent) in cases {
            let mut config = Config::default();
            config.kafka.brokers = vec!["192.0.2.1:9092".to_string()];
            let shutdown = CancellationToken::new();
            let pipeline = Arc::new(
                PipelineState::new(SharedConfig::new(config), shutdown.clone())
                    .await
                    .unwrap(),
            );
            let (handler, bound) = listener(name, pipeline);
            let server = tokio::spawn({
                let shutdown = shutdown.clone();
                async move { handler.start(shutdown).await }
            });
            let mut client = TcpStream::connect(bound.wait().await).await.unwrap();
            client.write_all(&sent).await.unwrap();
            // Long enough for the connection to be accepted and to reach its wait.
            tokio::time::sleep(Duration::from_millis(500)).await;
            shutdown.cancel();
            server.await.unwrap().unwrap();

            let mut answer = Vec::new();
            let read = client.read_to_end(&mut answer);
            if tokio::time::timeout(Duration::from_millis(500), read)
                .await
                .is_err()
            {
                left.push((name, state));
            }
        }
        assert_eq!(left, [], "connections still open");
    }
}
