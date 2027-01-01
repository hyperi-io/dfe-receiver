// Project:   dfe-receiver
// File:      src/pipeline/acks.rs
// Purpose:   Hold a listener's answer until every destination confirmed delivery
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Held answers.
//!
//! A listener with `acknowledgements.enabled` (the default) answers its sender
//! only once every destination confirmed the request's records: a Kafka
//! delivery report, a gRPC destination's answer, or a dead-letter write the DLQ
//! confirmed. A failure, or a hold that runs out, answers the protocol's
//! retryable refusal, and the sender keeps its copy. That refusal means "not
//! confirmed", not "not written": a record can land after its hold ran out, so a
//! retry can deliver it twice.
//!
//! Admission, the held-byte ceiling and the `transport_ack_*` metrics are
//! scalo's [`Tickets`]. The pipeline's own pressure brake and memory lease stay
//! in front of them.

use std::collections::BTreeMap;
use std::time::Duration;

use scalo::transport::AcknowledgementsConfig;
use scalo::transport::ack::{
    AckControl, AckKind, EffectiveGuarantee, HeldAcks, Refused, SinkConfirmation, Ticket, Tickets,
};
use scalo::transport::grpc::hold_budget;
use scalo::transport::hold::{HoldLadder, Rung};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// The receiver's rung on scalo's hold ladder: it is the first hop.
#[allow(clippy::expect_used)]
fn rung() -> Rung {
    HoldLadder::DEFAULT
        .rung(0)
        .expect("the default hold ladder has a depth-0 rung")
}

/// The longest a listener holds an answer.
#[must_use]
pub fn max_hold() -> Duration {
    rung().hold
}

/// The deadline one send to the next hop gets: a gRPC send timeout, or
/// librdkafka's `message.timeout.ms` while answers are held. It sits inside
/// [`max_hold`], so the next hop answers before the hold ends.
#[must_use]
pub fn next_hop_deadline() -> Duration {
    rung().next_hop_deadline
}

/// [`next_hop_deadline`] in milliseconds, as the loader config takes it.
#[must_use]
pub fn next_hop_deadline_ms() -> u64 {
    u64::try_from(next_hop_deadline().as_millis()).unwrap_or(u64::MAX)
}

/// How long after shutdown starts a held answer may still wait for its
/// destinations before the sender hears retryable.
pub(crate) const SHUTDOWN_HOLD: Duration = Duration::from_secs(2);

/// Bytes one listener may hold when the memory guard reports no limit.
const DEFAULT_MAX_HELD_BYTES: u64 = 256 * 1024 * 1024;

/// Bytes one listener may hold unanswered: a quarter of the memory limit.
#[must_use]
pub fn max_held_bytes(memory_limit: u64) -> u64 {
    if memory_limit == 0 {
        DEFAULT_MAX_HELD_BYTES
    } else {
        memory_limit / 4
    }
}

/// A listener's acknowledgement setting, and the admission for the requests it
/// holds.
///
/// Clones share the held-byte ceiling.
#[derive(Clone, Debug)]
pub struct Acks {
    tickets: Option<Tickets>,
    max_hold: Duration,
    /// Ends its holds in place of the pipeline's own token, once the receiver stops.
    over: Option<CancellationToken>,
}

impl Acks {
    /// Answer every request once its records are queued.
    #[must_use]
    pub fn at_enqueue() -> Self {
        Self {
            tickets: None,
            max_hold: max_hold(),
            over: None,
        }
    }

    /// The setting of listener `transport` (the metric label), whose own
    /// request timeout, where it has one, bounds the hold. `sink` is what the
    /// weakest destination its records can reach confirms.
    #[must_use]
    pub fn new(
        transport: &'static str,
        config: AcknowledgementsConfig,
        request_timeout: Option<Duration>,
        max_held_bytes: u64,
        sink: SinkConfirmation,
    ) -> Self {
        let acks = Self {
            tickets: config
                .enabled
                .then(|| Tickets::new(transport, max_held_bytes)),
            max_hold: hold_budget(max_hold(), request_timeout),
            over: None,
        };
        publish(transport, config, sink);
        acks
    }

    /// The same setting and held-byte ceiling, holding an answer no longer
    /// than `max_hold`.
    #[must_use]
    pub fn holding_at_most(&self, max_hold: Duration) -> Self {
        Self {
            tickets: self.tickets.clone(),
            max_hold: self.max_hold.min(max_hold),
            over: self.over.clone(),
        }
    }

    /// The same setting, for a listener whose answers may outlast
    /// [`SHUTDOWN_HOLD`] when the receiver stops, until `over`.
    #[must_use]
    pub(crate) fn held_until(self, over: CancellationToken) -> Self {
        Self {
            over: Some(over),
            ..self
        }
    }

    /// What ends its holds, where that isn't the pipeline's own token.
    pub(crate) fn over(&self) -> Option<&CancellationToken> {
        self.over.as_ref()
    }

    /// Whether this listener holds its answers.
    #[must_use]
    pub fn holds(&self) -> bool {
        self.tickets.is_some()
    }

    /// The longest this listener holds an answer, counted from when the
    /// request is admitted.
    #[must_use]
    pub fn max_hold(&self) -> Duration {
        self.max_hold
    }

    /// Admit a request of `bytes` whose sender allows `sender_deadline`, or
    /// `None` when this listener answers at enqueue.
    pub(crate) fn admit(
        &self,
        bytes: u64,
        sender_deadline: Option<Duration>,
    ) -> Option<Result<Ticket, Refused>> {
        let tickets = self.tickets.as_ref()?;
        let deadline = Instant::now() + hold_budget(self.max_hold, sender_deadline);
        Some(tickets.admit(bytes, deadline))
    }
}

/// Publish the guarantee of `listener` in place of its last one.
fn publish(listener: &'static str, config: AcknowledgementsConfig, sink: SinkConfirmation) {
    let guarantee = EffectiveGuarantee::of(Some(&ListenerAcks(config.enabled)), sink);
    EffectiveGuarantee::publish_by_source(listener, Some(guarantee), std::iter::empty());
}

/// What the weakest destination a record can reach confirms, and the listeners
/// that report it.
#[derive(Debug)]
pub(crate) struct Reach {
    sink: SinkConfirmation,
    listeners: BTreeMap<&'static str, AcknowledgementsConfig>,
}

impl Reach {
    pub(crate) fn new(sink: SinkConfirmation) -> Self {
        Self {
            sink,
            listeners: BTreeMap::new(),
        }
    }

    /// What the weakest destination confirms.
    pub(crate) fn sink(&self) -> SinkConfirmation {
        self.sink
    }

    /// Have `listener` report each later change.
    pub(crate) fn add(&mut self, listener: &'static str, config: AcknowledgementsConfig) {
        self.listeners.insert(listener, config);
    }

    /// The weakest destination now confirms `sink`.
    pub(crate) fn set(&mut self, sink: SinkConfirmation) {
        if self.sink == sink {
            return;
        }
        self.sink = sink;
        for (listener, config) in &self.listeners {
            publish(listener, *config, sink);
        }
    }
}

/// Publish the guarantee of `listener`, whose protocol carries no
/// acknowledgement: syslog, GELF, flow.
pub fn publish_unacknowledged_listener(listener: &'static str) {
    EffectiveGuarantee::of(None, SinkConfirmation::Remote).publish_for(listener);
}

/// The weaker of two destinations' confirmations: a record that can reach
/// either is confirmed only as far as the weaker one confirms.
#[must_use]
pub fn weakest(a: SinkConfirmation, b: SinkConfirmation) -> SinkConfirmation {
    fn strength(confirmation: SinkConfirmation) -> u8 {
        match confirmation {
            SinkConfirmation::Remote => 2,
            SinkConfirmation::Local => 1,
            _ => 0,
        }
    }
    if strength(b) < strength(a) { b } else { a }
}

/// A listener's setting in the shape scalo's guarantee metric reads: a
/// listener's own hold is armed from its first request.
struct ListenerAcks(bool);

impl AckControl for ListenerAcks {
    fn enabled(&self) -> bool {
        self.0
    }

    fn arm(&self) {}

    fn is_armed(&self) -> bool {
        true
    }

    fn kind(&self) -> AckKind {
        AckKind::Push
    }

    fn held(&self) -> HeldAcks {
        HeldAcks::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Listener `transport` holding its answers, every destination confirming.
    fn held_acks(transport: &'static str) -> Acks {
        Acks::new(
            transport,
            AcknowledgementsConfig::default(),
            None,
            1_000,
            SinkConfirmation::Remote,
        )
    }

    /// How long `acks` holds an answer for a sender that sets no deadline.
    fn held_for(acks: &Acks) -> Duration {
        let ticket = acks.admit(10, None).expect("holding").expect("admitted");
        ticket.deadline().saturating_duration_since(Instant::now())
    }

    /// The hold and the next hop's deadline are the ladder's first rung, and
    /// the next hop settles inside the hold.
    #[test]
    fn downstream_deadlines_sit_inside_the_hold() {
        assert_eq!(max_hold(), HoldLadder::DEFAULT.top());
        assert_eq!(next_hop_deadline(), Duration::from_secs(20));
        assert_eq!(next_hop_deadline_ms(), 20_000);
        assert!(next_hop_deadline() < max_hold());
    }

    /// A listener bounded by its own request timeout holds past the Kafka
    /// message timeout and the next gRPC hop at its default, so a slow
    /// delivery is confirmed rather than answered retry.
    #[test]
    fn every_default_request_timeout_holds_past_the_downstream_deadlines() {
        let config = crate::config::test_config();
        for (listener, timeout_ms) in [
            ("server", config.server.request_timeout_ms),
            ("splunk_hec", config.splunk_hec.request_timeout_ms),
            ("prometheus_rw", config.prometheus_rw.request_timeout_ms),
            ("webhook", config.webhook.request_timeout_ms),
        ] {
            let acks = Acks::new(
                "test",
                AcknowledgementsConfig::default(),
                Some(Duration::from_millis(timeout_ms)),
                1_000,
                SinkConfirmation::Remote,
            );
            let hold = held_for(&acks);
            assert!(hold > next_hop_deadline(), "{listener} holds {hold:?}");
        }
    }

    /// A cap shortens the hold and keeps the listener's held-byte ceiling.
    #[test]
    fn a_capped_hold_answers_by_its_cap() {
        let acks = held_acks("test");
        let capped = acks.holding_at_most(Duration::from_secs(9));
        let hold = held_for(&capped);
        assert!(
            hold <= Duration::from_secs(9) && hold > Duration::from_secs(8),
            "held {hold:?}"
        );
        assert!(
            held_for(&acks.holding_at_most(Duration::from_secs(60))) > Duration::from_secs(24),
            "a cap above the hold leaves it at {:?}",
            max_hold()
        );

        let _held = capped.admit(990, None).expect("holding").expect("admitted");
        assert!(
            matches!(acks.admit(100, None), Some(Err(_))),
            "the capped copy's held bytes count against the listener's ceiling"
        );
    }

    /// Records every gauge registered, as `name{label=value,...}`.
    #[derive(Default)]
    struct GaugeKeys(std::sync::Mutex<Vec<String>>);

    impl metrics::Recorder for GaugeKeys {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            metrics::Counter::noop()
        }

        fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            let mut labels: Vec<String> = key
                .labels()
                .map(|l| format!("{}={}", l.key(), l.value()))
                .collect();
            labels.sort();
            self.0
                .lock()
                .unwrap()
                .push(format!("{}{{{}}}", key.name(), labels.join(",")));
            metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    /// Each listener reports the guarantee it gives under its own label.
    #[test]
    fn each_listener_reports_its_own_guarantee() {
        let recorder = GaugeKeys::default();
        metrics::with_local_recorder(&recorder, || {
            let _held = held_acks("http");
            let _queued = Acks::new(
                "webhook",
                AcknowledgementsConfig::new(false),
                None,
                1_000,
                SinkConfirmation::Remote,
            );
            publish_unacknowledged_listener("syslog");
        });

        let gauges = recorder.0.into_inner().unwrap();
        for expected in [
            "pipeline_delivery_guarantee{guarantee=at_least_once,listener=http,reason=confirmed}",
            "pipeline_delivery_guarantee{guarantee=best_effort,listener=webhook,reason=acks_disabled}",
            "pipeline_delivery_guarantee{guarantee=best_effort,listener=syslog,reason=source_cannot_ack}",
        ] {
            assert!(
                gauges.iter().any(|g| g == expected),
                "{expected} not in {gauges:?}"
            );
        }
    }

    /// A held listener whose records can reach a destination that answers on
    /// receipt reports that weakest leg, not its own hold.
    #[test]
    fn a_held_listener_reports_its_weakest_leg() {
        let recorder = GaugeKeys::default();
        metrics::with_local_recorder(&recorder, || {
            let _archived = Acks::new(
                "http",
                AcknowledgementsConfig::default(),
                None,
                1_000,
                SinkConfirmation::None,
            );
        });

        let gauges = recorder.0.into_inner().unwrap();
        let expected = "pipeline_delivery_guarantee{guarantee=best_effort,listener=http,reason=sink_cannot_confirm}";
        assert!(
            gauges.iter().any(|g| g == expected),
            "{expected} not in {gauges:?}"
        );
    }

    #[test]
    fn the_weakest_confirmation_wins() {
        use SinkConfirmation::{Local, None, Remote};
        assert_eq!(weakest(Remote, Remote), Remote);
        assert_eq!(weakest(Remote, Local), Local);
        assert_eq!(weakest(Local, Remote), Local);
        assert_eq!(weakest(Remote, None), None);
        assert_eq!(weakest(None, Local), None);
    }

    #[test]
    fn a_listener_holds_a_quarter_of_the_memory_limit() {
        assert_eq!(max_held_bytes(4_000), 1_000);
        assert_eq!(max_held_bytes(0), DEFAULT_MAX_HELD_BYTES);
    }

    #[test]
    fn only_an_enabled_listener_admits() {
        assert!(Acks::at_enqueue().admit(10, None).is_none());
        let off = Acks::new(
            "test",
            AcknowledgementsConfig::new(false),
            None,
            1_000,
            SinkConfirmation::Remote,
        );
        assert!(!off.holds());
        assert!(off.admit(10, None).is_none());

        let on = held_acks("test");
        assert!(on.holds());
        let ticket = on.admit(10, None).expect("holding").expect("admitted");
        let remaining = ticket.deadline().saturating_duration_since(Instant::now());
        assert!(
            remaining <= max_hold()
                && remaining > max_hold().saturating_sub(Duration::from_secs(1))
        );
    }
}
