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
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tokio_util::task::TaskTracker;
use tracing::warn;

use crate::pipeline::acks;

/// How long the connections still open at shutdown get to finish: past the
/// hold a held answer keeps, with time to write it.
pub(crate) const CONNECTION_DRAIN: Duration =
    acks::SHUTDOWN_HOLD.saturating_add(Duration::from_secs(1));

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
        self.drain_within(CONNECTION_DRAIN, transport).await;
    }

    /// [`drain`](Self::drain), waiting no longer than `limit`.
    pub(crate) async fn drain_within(self, limit: Duration, transport: &str) {
        self.open.close();
        if tokio::time::timeout(limit, self.open.wait()).await.is_err() {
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

/// Ends the connections of a server that spawns its own connection tasks, such
/// as tonic's.
#[derive(Clone, Default)]
pub(crate) struct Cutter {
    done: Arc<AtomicBool>,
    token: CancellationToken,
}

impl Cutter {
    /// The cut one connection's stream holds, on a token of its own so that no
    /// two connections lock the same one.
    pub(crate) fn connection(&self) -> Cut {
        Cut {
            done: Arc::clone(&self.done),
            cancelled: Box::pin(self.token.child_token().cancelled_owned()),
        }
    }

    fn cut(&self) {
        self.done.store(true, Ordering::Release);
        self.token.cancel();
    }
}

/// One connection's side of a [`Cutter`].
pub(crate) struct Cut {
    done: Arc<AtomicBool>,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl Cut {
    /// `poll`, or an error once cut: a stream that is always ready pays one
    /// atomic load, and one that is waiting is woken by the cut.
    pub(crate) fn guard<T>(
        &mut self,
        cx: &mut Context<'_>,
        poll: impl FnOnce(&mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        let aborted = || Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        if self.done.load(Ordering::Acquire) {
            return aborted();
        }
        match poll(cx) {
            Poll::Pending if self.cancelled.as_mut().poll(cx).is_ready() => aborted(),
            polled => polled,
        }
    }
}

/// Run `serving` to its end, cutting through `cut` whatever is still open
/// [`CONNECTION_DRAIN`] after `shutdown`.
pub(crate) async fn drain_or_cut<F: Future>(
    serving: F,
    shutdown: &CancellationToken,
    cut: &Cutter,
    transport: &str,
) -> F::Output {
    let mut serving = std::pin::pin!(serving);
    tokio::select! {
        served = &mut serving => return served,
        () = shutdown.cancelled() => {}
    }
    if let Ok(served) = tokio::time::timeout(CONNECTION_DRAIN, &mut serving).await {
        return served;
    }
    warn!(transport, "Connections still open at shutdown are dropped");
    cut.cut();
    serving.await
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;
    #[cfg(feature = "otlp")]
    use crate::config::OtlpConfig;
    use crate::config::{Config, FluentConfig, GelfConfig, LumberjackConfig, SharedConfig};
    use crate::config::{GrpcConfig, RawCapture, SyslogConfig, TlsConfig};
    use crate::metrics::Metrics;
    use crate::pipeline::PipelineState;
    use crate::server::fluent::FluentHandler;
    use crate::server::gelf::GelfHandler;
    use crate::server::grpc::GrpcVectorHandler;
    use crate::server::lumberjack::LumberjackHandler;
    #[cfg(feature = "otlp")]
    use crate::server::otlp::OtlpHandler;
    use crate::server::syslog::SyslogHandler;
    use crate::server::tls::tests::Localhost;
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
        fluent_message(1.into())
    }

    /// A Forward message whose record holds `value`, asking for an ack.
    fn fluent_message(value: rmpv::Value) -> Vec<u8> {
        use rmpv::Value;
        let message = Value::Array(vec![
            Value::from("tag"),
            Value::from(1_700_000_000),
            Value::Map(vec![(Value::from("a"), value)]),
            Value::Map(vec![(Value::from("chunk"), Value::from("c1"))]),
        ]);
        let mut frame = Vec::new();
        rmpv::encode::write_value(&mut frame, &message).unwrap();
        frame
    }

    /// Either end of a plain or a TLS connection.
    trait Client: AsyncRead + AsyncWrite + Unpin + Send {}
    impl<T: AsyncRead + AsyncWrite + Unpin + Send> Client for T {}

    /// The listener `name` asks for: `-idle` closes after 200 ms, `-small`
    /// takes messages under 40 bytes, and `lumberjack-tls` serves `tls`.
    fn listener(
        name: &str,
        tls: TlsConfig,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
    ) -> (Box<dyn ProtocolHandler>, BoundAddr) {
        let any = "127.0.0.1:0".to_string();
        let (name, variant) = name.split_once('-').unwrap_or((name, ""));
        let idle_timeout_ms = if variant == "idle" { 200 } else { 0 };
        let small = variant == "small";
        match name {
            "grpc" => {
                let config = Config {
                    grpc: GrpcConfig {
                        bind_address: any,
                        ..GrpcConfig::default()
                    },
                    ..crate::config::test_config()
                };
                let handler = GrpcVectorHandler::new(config, pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
            #[cfg(feature = "otlp")]
            "otlp" => {
                let config = OtlpConfig {
                    grpc_bind_address: any.clone(),
                    http_bind_address: any,
                    ..OtlpConfig::default()
                };
                let handler = OtlpHandler::new(config, pipeline, metrics);
                let bound = handler.grpc_bound_addr();
                (Box::new(handler), bound)
            }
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
                    tls: if variant == "tls" {
                        tls
                    } else {
                        TlsConfig::default()
                    },
                    ..LumberjackConfig::default()
                };
                let handler = LumberjackHandler::new(config, pipeline, metrics);
                let bound = handler.bound_addr();
                (Box::new(handler), bound)
            }
        }
    }

    /// The HTTP/2 preface and an empty SETTINGS frame, and after them, when
    /// `open`, the headers of a gRPC call whose body never comes. The client
    /// reads nothing and answers no ping.
    fn h2_client(open: bool) -> Vec<u8> {
        let mut sent = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0".to_vec();
        if open {
            // POST, http, then the path, authority and content type as literals.
            let mut block = vec![0x83, 0x86, 0x04, 25];
            block.extend_from_slice(b"/vector.Vector/PushEvents");
            block.extend_from_slice(b"\x01\x01x\x0f\x10\x10application/grpc");
            let length = u8::try_from(block.len()).unwrap();
            // END_HEADERS on stream 1, the body still to come.
            sent.extend_from_slice(&[0, 0, length, 1, 4, 0, 0, 0, 1]);
            sent.extend_from_slice(&block);
        }
        sent
    }

    /// Send frames of a type HTTP/2 ignores until the socket fails, so the
    /// listener always has something to read.
    async fn stream_without_pause(mut client: impl AsyncWrite + Unpin) {
        let mut frame = vec![0, 0x40, 0, 0xfa, 0, 0, 0, 0, 0];
        frame.resize(9 + 0x4000, 0);
        while client.write_all(&frame).await.is_ok() {}
    }

    /// A stream that never waits on its socket is still ended by the cut.
    #[test]
    fn a_stream_that_is_always_ready_is_cut() {
        let cutter = Cutter::default();
        let mut cut = cutter.connection();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let ready = |_: &mut Context<'_>| Poll::Ready(Ok(()));
        assert!(matches!(cut.guard(&mut cx, ready), Poll::Ready(Ok(()))));
        cutter.cut();
        assert!(matches!(cut.guard(&mut cx, ready), Poll::Ready(Err(_))));
    }

    /// Once a listener has returned from a shutdown, none of its connections is
    /// still being served: not a silent one, nor one held on a destination that
    /// never answers.
    #[tokio::test]
    async fn no_connection_outlives_its_listener() {
        let mut cases: Vec<(&str, &str, Vec<u8>)> = vec![
            ("syslog", "silent", Vec::new()),
            ("gelf", "silent", Vec::new()),
            ("fluent", "silent", Vec::new()),
            ("lumberjack", "silent", Vec::new()),
            ("fluent", "held", fluent_chunk()),
            ("lumberjack", "held", lumberjack_window()),
            ("lumberjack-tls", "silent", Vec::new()),
            ("lumberjack-tls", "part handshake", vec![0x16, 3, 1]),
            ("lumberjack-tls", "held", lumberjack_window()),
        ];
        let localhost = Localhost::new();
        let tonic: &[&str] = if cfg!(feature = "otlp") {
            &["grpc", "otlp"]
        } else {
            &["grpc"]
        };
        for &name in tonic {
            cases.push((name, "streaming", h2_client(false)));
            cases.push((name, "silent", Vec::new()));
            cases.push((name, "idle h2", h2_client(false)));
            cases.push((name, "open call", h2_client(true)));
        }
        let mut left = Vec::new();
        for (name, state, sent) in cases {
            let mut config = crate::config::test_config();
            config.kafka.brokers = vec!["192.0.2.1:9092".to_string()];
            let shutdown = CancellationToken::new();
            let pipeline = Arc::new(
                PipelineState::new(SharedConfig::new(config), shutdown.clone())
                    .await
                    .unwrap(),
            );
            let (handler, bound) = listener(name, localhost.block(), pipeline, Arc::default());
            let server = tokio::spawn({
                let shutdown = shutdown.clone();
                async move { handler.start(shutdown).await }
            });
            let client = TcpStream::connect(bound.wait().await).await.unwrap();
            let mut client: Box<dyn Client> = if (name, state) == ("lumberjack-tls", "held") {
                let secured = localhost.connect(client, &rustls::version::TLS13);
                Box::new(secured.await.unwrap())
            } else {
                Box::new(client)
            };
            client.write_all(&sent).await.unwrap();
            let (mut client, writer) = tokio::io::split(client);
            // Kept while it is not streaming: a dropped half ends the client's side.
            let (_writer, streaming) = if state == "streaming" {
                (None, Some(tokio::spawn(stream_without_pause(writer))))
            } else {
                (Some(writer), None)
            };
            // Long enough for the connection to be accepted and to reach its wait.
            tokio::time::sleep(Duration::from_millis(500)).await;
            shutdown.cancel();
            // A silent connection has nothing to finish, so it takes none of the drain.
            let within = if ["silent", "part handshake"].contains(&state) {
                CONNECTION_DRAIN
            } else {
                Duration::from_secs(10)
            };
            let Ok(stopped) = tokio::time::timeout(within, server).await else {
                left.push((name, state));
                continue;
            };
            stopped.unwrap().unwrap();
            if let Some(streaming) = streaming {
                if tokio::time::timeout(Duration::from_secs(2), streaming)
                    .await
                    .is_err()
                {
                    left.push((name, state));
                }
                continue;
            }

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
        let mut config = crate::config::test_config();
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
        let tls = TlsConfig::default();
        let (handler, bound) = listener(name, tls, pipeline, Arc::clone(&metrics));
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

    /// A frame its connection ends part way through is counted as dropped,
    /// whether the client or a shutdown ends it.
    #[tokio::test]
    async fn a_cut_frame_is_counted_as_dropped() {
        let fluent_cut = [fluent_chunk(), b"\x93\xa3tag".to_vec()].concat();
        let cases: [(&str, bool, &[u8], u64); 7] = [
            ("syslog", false, b"40 <14>cut short", 1),
            // A line with no newline is still a record.
            ("syslog", false, b"<14>no newline yet", 0),
            ("gelf", false, br#"{"short_message":"no delimiter"}"#, 1),
            ("fluent", false, b"\x93\xa3tag", 1),
            ("syslog", true, b"<14>whole\n40 <14>cut short", 1),
            (
                "gelf",
                true,
                b"{\"version\":\"1.1\",\"host\":\"h\",\"short_message\":\"a\"}\0{\"cut",
                1,
            ),
            ("fluent", true, &fluent_cut, 1),
        ];
        let mut wrong = Vec::new();
        for (name, by_shutdown, sent, dropped) in cases {
            let (mut client, metrics, shutdown) = serving(name, 1_000_000).await;
            client.write_all(sent).await.unwrap();
            if by_shutdown {
                // The whole frame ahead of the cut one shows both were read.
                let read = async {
                    while metrics.get_requests_success() == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                };
                tokio::time::timeout(Duration::from_secs(5), read)
                    .await
                    .unwrap();
                shutdown.cancel();
            } else {
                client.shutdown().await.unwrap();
            }
            closed(&mut client).await;
            let got = metrics.get_records_dropped();
            if got != dropped {
                wrong.push((name, by_shutdown, got, dropped));
            }
        }
        assert_eq!(wrong, [], "listener, ended by shutdown, got, want");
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

    /// A whole message past the limit closes its connection with no ack, as a
    /// part of one does, and what is lost with it is counted.
    #[tokio::test]
    async fn a_whole_fluent_message_is_held_to_the_limit() {
        let (mut client, metrics, _shutdown) = serving("fluent-small", 1_000_000).await;
        let long = fluent_message("x".repeat(40).into());
        // The rest of a message with no chunk id is nobody's to send again.
        let bare = b"\x93\xa3tag\x01\x81\xa1a\x01";
        let sent = [fluent_chunk().as_slice(), &long, bare].concat();
        client.write_all(&sent).await.unwrap();
        let answer = closed(&mut client).await;
        assert_eq!(answer.as_deref(), Some(b"\x81\xa3ack\xa2c1".as_slice()));
        assert_eq!(metrics.get_body_size_rejected_total(), 1);
        assert_eq!(metrics.get_records_dropped(), 1);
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

    /// A Lumberjack window of `events` events of `len` bytes each.
    fn lumberjack_events(events: u32, len: usize) -> Vec<u8> {
        let event = format!(r#"{{"a":"{}"}}"#, "x".repeat(len));
        let mut sent = [b"2W".as_slice(), &events.to_be_bytes()].concat();
        for sequence in 1..=events {
            sent.extend_from_slice(b"2J");
            sent.extend_from_slice(&sequence.to_be_bytes());
            sent.extend_from_slice(&u32::try_from(event.len()).unwrap().to_be_bytes());
            sent.extend_from_slice(event.as_bytes());
        }
        sent
    }

    /// A connection waiting for its next message holds little, whatever the
    /// messages before it took.
    #[test]
    fn a_quiet_connection_holds_little() {
        /// Two buffers at the size they are kept at, and what the runtime takes.
        const MOST: i64 = 40 * 1024;
        let gelf = |len| {
            let text = "x".repeat(len);
            format!("{{\"version\":\"1.1\",\"host\":\"h\",\"short_message\":\"{text}\"}}\0")
                .into_bytes()
        };
        let syslog = |len| format!("<14>{}\n", "x".repeat(len)).into_bytes();
        let cases = [
            (
                "fluent",
                "long",
                fluent_message("x".repeat(8 << 20).into()),
                1,
            ),
            ("gelf", "long", gelf(900 << 10), 1),
            ("syslog", "long", syslog(60 << 10), 1),
            (
                "syslog",
                "long, then many",
                [syslog(60 << 10), syslog(1).repeat(50_000)].concat(),
                50_001,
            ),
            ("lumberjack", "long", lumberjack_events(1, 8 << 20), 1),
            ("lumberjack", "many", lumberjack_events(50_000, 1), 50_000),
        ];
        let mut held = Vec::new();
        for (name, state, next, records) in cases {
            let first = match name {
                "fluent" => fluent_chunk(),
                "gelf" => gelf(1),
                "syslog" => syslog(1),
                _ => lumberjack_window(),
            };
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let (mut client, metrics, _shutdown) = runtime.block_on(serving(name, 1 << 30));
            let mut send = |sent: &[u8], taken: u64| {
                runtime.block_on(async {
                    client.write_all(sent).await.unwrap();
                    let all = async {
                        while metrics.get_requests_success() < taken {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    };
                    tokio::time::timeout(Duration::from_secs(30), all)
                        .await
                        .unwrap_or_else(|_| panic!("{name}, {state}: not taken"));
                    // For the connection to get back to its wait.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                });
            };
            send(&first, 1);
            let took = allocation_counter::measure(|| send(&next, 1 + records));
            held.push((name, state, took.bytes_current));
        }
        held.retain(|(_, _, bytes)| *bytes > MOST);
        assert_eq!(held, [], "bytes kept by a connection with nothing to do");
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
