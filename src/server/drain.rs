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

    use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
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

    /// The listener `name` asks for: `-idle` closes after 200 ms, `-small`
    /// takes messages under 40 bytes.
    fn listener(
        name: &str,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
    ) -> (Box<dyn ProtocolHandler>, BoundAddr) {
        let any = "127.0.0.1:0".to_string();
        let (name, variant) = name.split_once('-').unwrap_or((name, ""));
        let idle_timeout_ms = if variant == "idle" { 200 } else { 0 };
        let small = variant == "small";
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
                    idle_timeout_ms,
                    ..GelfConfig::default()
                };
                let handler = GelfHandler::new(config, pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
            "fluent" => {
                let config = FluentConfig {
                    bind_address: any,
                    idle_timeout_ms,
                    max_message_size: if small { 40 } else { 32 * 1024 * 1024 },
                    ..FluentConfig::default()
                };
                let handler = FluentHandler::new(config, pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
            _ => {
                let config = LumberjackConfig {
                    bind_address: any,
                    idle_timeout_ms,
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
            let (handler, bound) = listener(name, pipeline, Arc::default());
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

    /// A listener on a pipeline whose memory guard counts reservations alone,
    /// up to `limit_bytes` of them.
    async fn serving(name: &str, limit_bytes: u64) -> (TcpStream, Arc<Metrics>, CancellationToken) {
        let mut config = Config::default();
        config.destinations.default = "loader".into();
        config.loader.transport = "memory".to_string();
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes,
                pressure_threshold: 0.8,
                ..Default::default()
            },
            UsageSource::Reservations,
        );
        let shutdown = CancellationToken::new();
        let pipeline = Arc::new(
            PipelineState::with_governor(
                SharedConfig::new(config),
                shutdown.clone(),
                None,
                Some(Arc::new(guard)),
            )
            .await
            .unwrap(),
        );
        let metrics = Arc::new(Metrics::default());
        let (handler, bound) = listener(name, pipeline, Arc::clone(&metrics));
        tokio::spawn({
            let shutdown = shutdown.clone();
            async move { handler.start(shutdown).await }
        });
        let client = TcpStream::connect(bound.wait().await).await.unwrap();
        (client, metrics, shutdown)
    }

    /// What the listener sends until it closes, or `None` if it keeps the
    /// connection.
    async fn closed(client: &mut TcpStream) -> Option<Vec<u8>> {
        let mut answer = Vec::new();
        let read = client.read_to_end(&mut answer);
        tokio::time::timeout(Duration::from_secs(2), read)
            .await
            .ok()?
            .ok()?;
        Some(answer)
    }

    /// A frame its connection ends part way through is counted as dropped.
    #[tokio::test]
    async fn a_cut_frame_is_counted_as_dropped() {
        let cases: [(&str, &[u8]); 4] = [
            ("syslog", b"40 <14>cut short"),
            ("syslog", b"<14>no newline yet"),
            ("gelf", br#"{"short_message":"no delimiter"}"#),
            ("fluent", b"\x93\xa3tag"),
        ];
        let mut got = Vec::new();
        for (name, sent) in cases {
            let (mut client, metrics, _shutdown) = serving(name, 1_000_000).await;
            client.write_all(sent).await.unwrap();
            client.shutdown().await.unwrap();
            closed(&mut client).await;
            got.push(metrics.get_records_dropped());
        }
        // The line with no newline is still a record.
        assert_eq!(got, [1, 0, 1, 1]);
    }

    /// Whole messages read along with another are not held against the limit.
    #[tokio::test]
    async fn pipelined_fluent_messages_each_fit_the_limit() {
        let (mut client, _metrics, _shutdown) = serving("fluent-small", 1_000_000).await;
        let two = [fluent_chunk(), fluent_chunk()].concat();
        assert!(two.len() > 40 && fluent_chunk().len() < 40);
        client.write_all(&two).await.unwrap();

        let mut acks = [0_u8; 16];
        tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut acks))
            .await
            .expect("both chunks acknowledged")
            .unwrap();
    }

    /// A window of five events with three sent whole and part of the fourth,
    /// where the guard has room for the three.
    fn lumberjack_part_window() -> Vec<u8> {
        let event = format!(r#"{{"a":"{}"}}"#, "x".repeat(792));
        let mut sent = b"2W\0\0\0\x05".to_vec();
        for sequence in 1..=4_u32 {
            sent.extend_from_slice(b"2J");
            sent.extend_from_slice(&sequence.to_be_bytes());
            sent.extend_from_slice(&u32::try_from(event.len()).unwrap().to_be_bytes());
            sent.extend_from_slice(event.as_bytes());
        }
        sent.truncate(sent.len() - 100);
        sent
    }

    /// Bytes a connection buffers are held against the memory guard, and one
    /// that does not fit is closed: a frame still arriving as much as a whole
    /// one. What was read whole before it is taken and acknowledged first.
    #[tokio::test]
    async fn a_buffer_past_the_memory_limit_closes_its_connection() {
        let past = |head: &[u8]| [head, &[b'a'; 4096]].concat();
        let cases: [(&str, &str, Vec<u8>, &[u8]); 8] = [
            ("fluent", "part", past(&[0x93, 0xdb, 0, 0, 0x20, 0]), b""),
            (
                "fluent",
                "part after a chunk",
                [fluent_chunk(), past(&[0x93, 0xdb, 0, 0, 0x20, 0])].concat(),
                b"\x81\xa3ack\xa2c1",
            ),
            (
                "lumberjack",
                "event",
                past(b"2W\0\0\0\x022J\0\0\0\x01\0\0\x10\0"),
                b"",
            ),
            (
                "lumberjack",
                "event part",
                past(b"2J\0\0\0\x01\0\0\x20\0"),
                b"",
            ),
            (
                "lumberjack",
                "part after three events",
                lumberjack_part_window(),
                b"2A\0\0\0\x03",
            ),
            ("lumberjack", "compressed part", past(b"2C\0\0\x20\0"), b""),
            ("gelf", "part", past(b""), b""),
            ("syslog", "part", past(b"<14>"), b""),
        ];
        let mut wrong = Vec::new();
        for (name, state, sent, answer) in cases {
            let (mut client, _metrics, _shutdown) = serving(name, 3_000).await;
            client.write_all(&sent).await.unwrap();
            let got = closed(&mut client).await;
            if got.as_deref() != Some(answer) {
                wrong.push((name, state, got));
            }
        }
        assert_eq!(wrong, [], "kept, or answered wrongly");
    }

    /// A connection with nothing more to say is closed after its idle limit.
    /// The first byte timeout covers one that never spoke.
    #[tokio::test]
    async fn a_quiet_connection_is_closed() {
        let cases = [
            ("gelf-idle", b"{\"short_message\":\"a\"}\0".to_vec()),
            ("fluent-idle", fluent_chunk()),
            ("lumberjack-idle", lumberjack_window()),
        ];
        for (name, frame) in cases {
            let (mut client, _metrics, _shutdown) = serving(name, 1_000_000).await;
            client.write_all(&frame).await.unwrap();
            assert!(closed(&mut client).await.is_some(), "{name} kept it");
        }
    }
}
