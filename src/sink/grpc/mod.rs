// Project:   dfe-receiver
// File:      src/sink/grpc/mod.rs
// Purpose:   gRPC destination sink
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! gRPC destination sink.
//!
//! Pushes records to a destination's scalo Push listener, dfe-loader's among
//! them, over the DFE native gRPC protocol (scalo `GrpcTransport`, client-only
//! mode), with no broker between.

use std::sync::atomic::AtomicU64;

use async_trait::async_trait;
use bytes::Bytes;
use scalo::tls_config::ClientTlsConfig;
use scalo::transport::{GrpcConfig, GrpcTransport, Record, SendResult};
use scalo::transport::{TransportBase, TransportSender};
use tracing::{debug, error, info, warn};

use crate::error::{Error, Result};
use crate::sink::{FailureLatch, SINK_RETRY_AFTER, Sink};

#[cfg(test)]
pub(crate) mod test_destination;

/// Counts records a gRPC destination did not take, by `reason`.
pub const SEND_FAILURES_TOTAL: &str = "receiver_destination_send_failures_total";

/// Least time between two logs of the same failure class on one destination.
const FAILURE_LOG_INTERVAL_MS: u64 = 10_000;

/// The client config a sink dials with; `None` keeps scalo's own deadline.
fn client_config(
    endpoint: &str,
    send_timeout_ms: Option<u64>,
    tls: Option<ClientTlsConfig>,
) -> GrpcConfig {
    let mut config = GrpcConfig::client(endpoint);
    if let Some(timeout) = send_timeout_ms {
        config.send_timeout_ms = timeout;
    }
    config.tls = tls;
    config
}

/// A record as the gRPC transport carries it: no wire key, the source travels
/// inside the payload.
fn unkeyed(payload: Bytes) -> Record {
    Record {
        payload,
        key: None,
        headers: Vec::new(),
        metadata: scalo::transport::RecordMeta {
            timestamp_ms: None,
            format: scalo::transport::PayloadFormat::Auto,
        },
    }
}

/// dfe-loader sink using DFE native gRPC transport.
pub struct GrpcSink {
    transport: GrpcTransport,
    /// The endpoint this sink dials, for its logs.
    endpoint: String,
    /// The largest payload the transport will encode.
    max_message_size: usize,
    /// Tripped by a send the destination refused, cleared by one it took.
    failures: FailureLatch,
    /// Tripped by any send the destination did not take, cleared by one it took.
    outage: FailureLatch,
    /// Epoch ms of the last `unavailable` log, the debounce clock.
    unavailable_logged: AtomicU64,
    /// Epoch ms of the last `failed` log, the debounce clock.
    failed_logged: AtomicU64,
}

/// Why a gRPC destination did not take a send, the `reason` label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SendFailure {
    /// Down, refusing connections, busy or past its deadline: scalo cannot tell these apart.
    Unavailable,
    /// The destination answered the send with an error.
    Failed,
}

impl SendFailure {
    fn label(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::Failed => "failed",
        }
    }
}

impl GrpcSink {
    /// Create a new gRPC loader sink connecting to the given endpoint.
    ///
    /// `send_timeout_ms` bounds a single RPC, so a loader that accepts the
    /// connection and then stops answering cannot hold a sender task forever;
    /// `None` keeps scalo's 30s default.
    ///
    /// `tls` is scalo's client `tls` section for an `https://` endpoint, which
    /// takes scalo's defaults without one. A section beside an `http://`
    /// endpoint fails here.
    ///
    /// Uses lazy connection -- does not fail until the first RPC.
    pub async fn new(
        endpoint: &str,
        send_timeout_ms: Option<u64>,
        tls: Option<ClientTlsConfig>,
    ) -> Result<Self> {
        let config = client_config(endpoint, send_timeout_ms, tls);
        let transport = GrpcTransport::new(&config)
            .await
            .map_err(|e| Error::Transport(format!("gRPC sink init failed: {e}")))?;

        info!(
            endpoint = %endpoint,
            send_timeout_ms = config.send_timeout_ms,
            tls_profile = config.tls.as_ref().map(|tls| tls.profile.as_str()),
            "gRPC loader sink initialised"
        );

        Ok(Self {
            transport,
            endpoint: endpoint.to_string(),
            max_message_size: config.max_message_size,
            failures: FailureLatch::default(),
            outage: FailureLatch::default(),
            unavailable_logged: AtomicU64::new(0),
            failed_logged: AtomicU64::new(0),
        })
    }

    /// Whether to send a held record: refused for [`SINK_RETRY_AFTER`] after
    /// the destination refused one, then let through to try it again.
    pub(crate) fn admits(&self) -> bool {
        self.failures.admits(SINK_RETRY_AFTER) && self.transport.is_healthy()
    }

    /// Record what the destination made of a send.
    fn note(&self, result: &SendResult, records: usize) {
        match result {
            SendResult::Ok => {
                debug!(records, "Sent to gRPC destination");
                self.failures.clear();
                self.outage.clear();
            }
            SendResult::Backpressured | SendResult::RetryAfter(_) => {
                count_failure(SendFailure::Unavailable, records);
                if scalo::logger::log_debounced(&self.unavailable_logged, FAILURE_LOG_INTERVAL_MS) {
                    warn!(
                        endpoint = %self.endpoint,
                        records,
                        reason = SendFailure::Unavailable.label(),
                        "gRPC destination did not take the send; it is retried \
                         (logged at most once per 10 s, counted in \
                         receiver_destination_send_failures_total)"
                    );
                }
                self.outage.trip();
            }
            SendResult::Fatal(e) | SendResult::Reject(e) => {
                count_failure(SendFailure::Failed, records);
                if scalo::logger::log_debounced(&self.failed_logged, FAILURE_LOG_INTERVAL_MS) {
                    error!(
                        endpoint = %self.endpoint,
                        error = %e,
                        records,
                        reason = SendFailure::Failed.label(),
                        "gRPC destination send failed (logged at most once per 10 s, \
                         counted in receiver_destination_send_failures_total)"
                    );
                }
                self.failures.trip();
                self.outage.trip();
            }
            SendResult::FilteredDlq => {}
        }
    }
}

/// Count `records` a gRPC destination did not take.
fn count_failure(failure: SendFailure, records: usize) {
    metrics::counter!(SEND_FAILURES_TOTAL, "reason" => failure.label()).increment(records as u64);
}

/// The receiver's verdict on one send result.
///
/// scalo's `Fatal` carries no gRPC status, so a refusal of this one record
/// cannot be told from a destination refusing every record: it stays
/// transient, queued and retried in order. `FilteredDlq` says a record was
/// dead-lettered: the record itself on a single send, which is rejected, and
/// some record of a batch, whose rejection queues the batch to be resent one
/// record at a time. `Reject` is scalo's permanent refusal, so it is rejected
/// and dead-lettered, and `RetryAfter` is retried as backpressure is.
pub(crate) fn push_outcome(result: SendResult) -> Result<()> {
    match result {
        SendResult::Ok => Ok(()),
        SendResult::Backpressured => Err(Error::Transport("gRPC loader backpressured".into())),
        SendResult::RetryAfter(wait) => Err(Error::Transport(format!(
            "gRPC loader asked for a {} ms wait before the next try",
            wait.as_millis()
        ))),
        SendResult::Reject(e) => Err(Error::Rejected(format!(
            "gRPC destination refused the records for good: {e}"
        ))),
        SendResult::Fatal(e) => Err(Error::Transport(format!("gRPC loader send failed: {e}"))),
        SendResult::FilteredDlq => Err(Error::Rejected(
            "gRPC transport routed the record to a dead-letter queue".into(),
        )),
    }
}

#[async_trait]
impl Sink for GrpcSink {
    /// Push one record, `topic` as its key on the Push RPC.
    async fn send(&self, topic: &str, payload: Bytes) -> Result<()> {
        // scalo's single-record send reports an over-limit payload as backpressure.
        if let Some(reason) = self.refuses(&payload) {
            return Err(Error::Rejected(reason));
        }
        let result = self.transport.send(topic, payload).await;
        self.note(&result, 1);
        push_outcome(result)
    }

    /// Send the records in one `RouteBatch` call, split only where the
    /// message size limit requires it.
    ///
    /// A failure after the first split leaves the earlier parts delivered, and
    /// the caller's retry sends them again: duplicates, never loss.
    async fn send_batch(&self, _topic: &str, payloads: &[Bytes]) -> Result<()> {
        if payloads.is_empty() {
            return Ok(());
        }
        let records: Vec<Record> = payloads.iter().cloned().map(unkeyed).collect();
        let result = self.transport.send_batch(&records).await;
        self.note(&result, records.len());
        push_outcome(result)
    }

    /// Send the block in one `RouteBatch` call. A block the destination
    /// refuses, or one holding a record that can't be sent, goes one record at
    /// a time, so each gets its own answer.
    async fn send_each(&self, topic: &str, payloads: &[Bytes]) -> Vec<Result<()>> {
        if payloads.len() > 1 && payloads.iter().all(|p| self.refuses(p).is_none()) {
            match self.send_batch(topic, payloads).await {
                Ok(()) => return payloads.iter().map(|_| Ok(())).collect(),
                Err(Error::Rejected(_)) => {}
                Err(e) => return vec![Err(e)],
            }
        }
        let mut answers = Vec::with_capacity(payloads.len());
        for payload in payloads {
            let answer = self.send(topic, payload.clone()).await;
            let stops = answer.is_err();
            answers.push(answer);
            if stops {
                break;
            }
        }
        answers
    }

    /// A record over the transport's message size limit, measured as the
    /// batch call frames it.
    fn refuses(&self, payload: &Bytes) -> Option<String> {
        if payload.len() > self.max_message_size {
            return Some(format!(
                "{}-byte record exceeds the gRPC max_message_size of {}",
                payload.len(),
                self.max_message_size
            ));
        }
        self.transport
            .dead_letter_reason(&unkeyed(payload.clone()))
            .map(|reason| reason.to_string())
    }

    /// Flush pending messages.
    ///
    /// No-op for gRPC -- acknowledgement is implicit in the RPC response.
    async fn flush(&self) -> Result<()> {
        Ok(())
    }

    /// Down from the first send the destination did not take until it takes one.
    fn is_healthy(&self) -> bool {
        !self.outage.is_tripped() && self.transport.is_healthy()
    }
}

#[cfg(test)]
mod tests {
    use scalo::transport::TransportError;

    use super::*;

    #[tokio::test]
    async fn test_grpc_sink_lazy_connect() {
        // Lazy connection -- init succeeds even with no server at the endpoint
        let sink = GrpcSink::new("http://localhost:19999", None, None)
            .await
            .unwrap();
        assert!(sink.is_healthy());
    }

    /// Through an outage the sink reports one state, while admission still lets
    /// traffic through every [`SINK_RETRY_AFTER`] to try it.
    #[tokio::test(start_paused = true)]
    async fn an_outage_reports_down_until_a_send_is_taken() {
        // Each failure, and whether it holds traffic back until the retry.
        let failures: [(fn() -> SendResult, bool); 2] = [
            (
                || SendResult::Fatal(TransportError::Send("down".into())),
                true,
            ),
            (|| SendResult::Backpressured, false),
        ];
        for (failure, holds_traffic) in failures {
            let sink = GrpcSink::new("http://localhost:19999", None, None)
                .await
                .unwrap();
            for retry in 0..3 {
                sink.note(&failure(), 1);
                assert_eq!(sink.admits(), !holds_traffic, "retry {retry}");
                assert!(!sink.is_healthy(), "retry {retry}: up after a failure");
                tokio::time::advance(SINK_RETRY_AFTER).await;
                assert!(sink.admits(), "retry {retry}: nothing would try the sink");
                assert!(!sink.is_healthy(), "retry {retry}: up with nothing taken");
            }
            sink.note(&SendResult::Ok, 1);
            assert!(sink.is_healthy() && sink.admits());
        }
    }

    #[test]
    fn a_configured_deadline_bounds_the_push_rpc() {
        let config = client_config("http://loader:6000", Some(1_500), None);
        assert_eq!(config.send_timeout_ms, 1_500);
    }

    #[test]
    fn no_configured_deadline_keeps_scalos_own() {
        let default = GrpcConfig::client("http://loader:6000").send_timeout_ms;
        let config = client_config("http://loader:6000", None, None);
        assert_eq!(config.send_timeout_ms, default);
        assert_eq!(config.tls, None);
    }

    /// The `tls` section reaches the client config, and an `https://` sink
    /// builds with it.
    #[tokio::test]
    async fn a_tls_section_reaches_the_client_config() {
        let tls = ClientTlsConfig {
            profile: scalo::tls::CryptoProfile::Cnsa2,
            ..ClientTlsConfig::default()
        };
        let config = client_config("https://loader:6000", None, Some(tls.clone()));
        assert_eq!(config.tls.as_ref(), Some(&tls));

        GrpcSink::new("https://localhost:19997", None, Some(tls))
            .await
            .expect("an https:// sink with a tls section builds");
    }

    /// Only the record itself can prove a refusal permanent: a destination's
    /// refusal stays transient, and scalo's per-record `FilteredDlq` is rejected.
    #[test]
    fn a_destination_refusal_stays_transient() {
        use scalo::transport::TransportError;

        assert!(push_outcome(SendResult::Ok).is_ok());
        assert!(matches!(
            push_outcome(SendResult::Backpressured),
            Err(Error::Transport(_))
        ));
        assert!(matches!(
            push_outcome(SendResult::Fatal(TransportError::Send("invalid".into()))),
            Err(Error::Transport(_))
        ));
        assert!(matches!(
            push_outcome(SendResult::FilteredDlq),
            Err(Error::Rejected(_))
        ));
        assert!(matches!(
            push_outcome(SendResult::RetryAfter(std::time::Duration::from_secs(1))),
            Err(Error::Transport(_))
        ));
        assert!(matches!(
            push_outcome(SendResult::Reject(TransportError::Send("refused".into()))),
            Err(Error::Rejected(_))
        ));
    }

    /// scalo reports an over-limit single send as backpressure, which would
    /// requeue a record that can never be sent.
    #[tokio::test]
    async fn a_record_over_the_message_size_limit_is_rejected() {
        let limit = GrpcConfig::client("http://127.0.0.1:1").max_message_size;
        let sink = GrpcSink::new("http://127.0.0.1:1", None, None)
            .await
            .unwrap();

        let result = sink.send("t", Bytes::from(vec![b'x'; limit + 1])).await;

        assert!(matches!(result, Err(Error::Rejected(_))), "got {result:?}");
    }

    /// A block goes in one call, unless it holds a record no call can carry.
    /// The answers stop at the first failure, and one the destination does not
    /// take is retryable.
    #[tokio::test]
    async fn a_block_is_answered_one_record_at_a_time() {
        let limit = GrpcConfig::client("http://127.0.0.1:1").max_message_size;
        let small = Bytes::from_static(br#"{"n":1}"#);
        let oversized = Bytes::from(vec![b'x'; limit + 1]);
        let whole = [small.clone(), small.clone(), small.clone()];
        let split = [small.clone(), small.clone(), oversized, small];

        let destination = test_destination::TestDestination::start();
        let sink = GrpcSink::new(destination.endpoint(), None, None)
            .await
            .unwrap();
        let answers = sink.send_each("t", &whole).await;
        assert!(
            matches!(answers[..], [Ok(()), Ok(()), Ok(())]),
            "{answers:?}"
        );
        assert_eq!((destination.batches(), destination.records()), (1, 3));

        let answers = sink.send_each("t", &split).await;
        assert!(
            matches!(answers[..], [Ok(()), Ok(()), Err(Error::Rejected(_))]),
            "{answers:?}"
        );
        assert_eq!((destination.batches(), destination.records()), (1, 5));

        destination.refuse_every_send();
        let answers = sink.send_each("t", &whole).await;
        assert!(
            matches!(&answers[..], [Err(e)] if e.is_retryable()),
            "{answers:?}"
        );
        assert_eq!((destination.batches(), destination.records()), (2, 5));
    }

    /// The batch path screens with the same limit, framing included, so a
    /// record a batch would leave out is refused before it is sent.
    #[tokio::test]
    async fn a_record_the_batch_cannot_frame_is_refused_up_front() {
        let limit = GrpcConfig::client("http://127.0.0.1:1").max_message_size;
        let sink = GrpcSink::new("http://127.0.0.1:1", None, None)
            .await
            .unwrap();

        assert!(sink.refuses(&Bytes::from(vec![b'x'; limit])).is_some());
        assert!(sink.refuses(&Bytes::from_static(b"{}")).is_none());
    }

    /// A destination refusing connections is counted per record as
    /// `unavailable`, and the send stays retryable.
    #[test]
    fn a_refused_connection_is_counted_unavailable() {
        let recorder = crate::buffer::rejects::CountedKeys::default();
        let result = metrics::with_local_recorder(&recorder, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    // Port 1 on loopback refuses every connection.
                    let sink = GrpcSink::new("http://127.0.0.1:1", None, None)
                        .await
                        .unwrap();
                    let records = [Bytes::from_static(b"{}"), Bytes::from_static(b"{}")];
                    sink.send_batch("t", &records).await
                })
        });

        assert!(
            matches!(result, Err(ref e) if e.is_retryable()),
            "got {result:?}"
        );
        assert_eq!(
            recorder.get("receiver_destination_send_failures_total{reason=unavailable}"),
            2
        );
        assert_eq!(
            recorder.get("receiver_destination_send_failures_total{reason=failed}"),
            0
        );
    }

    #[tokio::test]
    async fn test_grpc_sink_send_fails_no_server() {
        let sink = GrpcSink::new("http://localhost:19998", None, None)
            .await
            .unwrap();
        let payload = Bytes::from(r#"{"test": "data"}"#);

        // Send will fail (no server) -- error is expected
        let result = sink.send("test-topic", payload).await;
        assert!(result.is_err());
    }
}
