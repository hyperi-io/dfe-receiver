// Project:   dfe-receiver
// File:      src/sink/kafka/brokers.rs
// Purpose:   Log what every Kafka client of the process says of its brokers
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What librdkafka reports, as lines an operator can act on.

use std::sync::atomic::{AtomicU64, Ordering};

use rdkafka::ClientContext;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::ConsumerContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use scalo::logger::log_sampled;
use tracing::{debug, error, info, warn};

use crate::outage::Outage;

/// Shared by every client, so an outage is one line however many of them see it.
pub(crate) static BROKERS: Brokers = Brokers::new();

pub(crate) struct Brokers {
    outage: Outage,
    /// Faults that are no outage, such as a password the broker refuses.
    others: AtomicU64,
}

impl Brokers {
    const fn new() -> Self {
        Self {
            outage: Outage::new(),
            others: AtomicU64::new(0),
        }
    }

    /// What a client's [`ClientContext::error`] was given.
    pub(crate) fn error(&self, error: &KafkaError, reason: &str) {
        match error.rdkafka_error_code() {
            // A reader is at the end of its partition.
            Some(RDKafkaErrorCode::PartitionEOF) => {}
            Some(
                RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::RequestTimedOut,
            ) => {
                if self.outage.failed() {
                    error!(%error, reason, "a Kafka broker can't be reached");
                }
            }
            _ => {
                if log_sampled(&self.others, 100) {
                    let total = self.others.load(Ordering::Relaxed);
                    error!(%error, reason, total, "a Kafka client failed (logged 1 in 100)");
                }
            }
        }
    }

    /// A broker answered.
    pub(crate) fn answered(&self) {
        if let Some(left_out) = self.outage.worked() {
            info!(left_out, "the Kafka brokers are reached again");
        }
    }
}

/// What a client's [`ClientContext::log`] was given.
pub(crate) fn log(level: RDKafkaLogLevel, facility: &str, message: &str) {
    // `error` is given the same failure.
    if facility == "FAIL" {
        debug!(target: "librdkafka", facility, message, "librdkafka");
        return;
    }
    match level {
        RDKafkaLogLevel::Emerg
        | RDKafkaLogLevel::Alert
        | RDKafkaLogLevel::Critical
        | RDKafkaLogLevel::Error => {
            error!(target: "librdkafka", facility, message, "librdkafka");
        }
        RDKafkaLogLevel::Warning => {
            warn!(target: "librdkafka", facility, message, "librdkafka");
        }
        RDKafkaLogLevel::Notice | RDKafkaLogLevel::Info => {
            info!(target: "librdkafka", facility, message, "librdkafka");
        }
        RDKafkaLogLevel::Debug => debug!(target: "librdkafka", facility, message, "librdkafka"),
    }
}

/// The context of a client that needs nothing else of one.
pub(crate) struct Watched;

impl ClientContext for Watched {
    fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
        log(level, facility, message);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        BROKERS.error(&error, reason);
    }
}

impl ConsumerContext for Watched {}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::metrics::testing::capture_logs;

    #[tokio::test(start_paused = true)]
    async fn an_outage_is_one_line_when_it_begins_and_one_when_it_ends() {
        let logs = capture_logs();
        let brokers = Brokers::new();
        let error = |code| brokers.error(&KafkaError::Global(code), "why");
        error(RDKafkaErrorCode::PartitionEOF);
        brokers.answered();
        assert_eq!(logs.text(), "", "the end of a partition is no fault");

        for _ in 0..2 {
            let before = logs.text().len();
            for code in [
                RDKafkaErrorCode::BrokerTransportFailure,
                RDKafkaErrorCode::AllBrokersDown,
                RDKafkaErrorCode::Resolve,
                RDKafkaErrorCode::OperationTimedOut,
            ] {
                log(RDKafkaLogLevel::Error, "FAIL", "why");
                error(code);
                brokers.answered();
            }
            tokio::time::advance(Duration::from_mins(1)).await;
            brokers.answered();
            brokers.answered();
            let said = logs.text().split_off(before);
            assert_eq!(said.lines().count(), 2, "{said}");
            assert!(said.contains("can't be reached"), "{said}");
            assert!(said.contains("left_out=3"), "{said}");
        }
    }

    /// A changed password isn't hidden behind a broker that is down.
    #[test]
    fn another_fault_has_its_own_line_in_an_outage() {
        let logs = capture_logs();
        let brokers = Brokers::new();
        let error = |code| brokers.error(&KafkaError::Global(code), "why");
        error(RDKafkaErrorCode::AllBrokersDown);
        for _ in 0..99 {
            error(RDKafkaErrorCode::Authentication);
        }
        let lines = || logs.text().matches("a Kafka client failed").count();
        assert_eq!(lines(), 1, "{}", logs.text());
        error(RDKafkaErrorCode::Authentication);
        assert_eq!(lines(), 2, "{}", logs.text());
        log(RDKafkaLogLevel::Warning, "CONFWARN", "odd");
        assert!(logs.text().contains("odd"), "{}", logs.text());
    }
}
