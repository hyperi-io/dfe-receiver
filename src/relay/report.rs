// Project:   dfe-receiver
// File:      src/relay/report.rs
// Purpose:   What a site tells central about its queue
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A site's own gauges, sent on the OTLP link beside its blocks and not through
//! the queue, so a backlog doesn't hold up the news of itself.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use scalo::spool::StoreForward;
use scalo::transport::otlp::OtlpTransport;
use tokio::time::MissedTickBehavior;

use crate::relay::block::now_ms;
use crate::relay::metrics::{
    SITE_DISK_FREE, SITE_LAST_STORED, SITE_OLDEST, SITE_QUEUE, SITE_SET_ASIDE,
};
use crate::server::otlp::pb::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::server::otlp::pb::metrics::v1::metric::Data;
use crate::server::otlp::pb::metrics::v1::number_data_point::Value;
use crate::server::otlp::pb::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};

/// Between reports.
const EVERY: Duration = Duration::from_secs(15);

/// How long central gets to take one, well under what a block gets.
const ANSWER_WITHIN: Duration = Duration::from_secs(10);

/// A site's queue, as its reports read it.
pub(super) struct Reported {
    pub(super) queue: Arc<StoreForward>,
    /// The folder the queue is in.
    pub(super) path: PathBuf,
    /// The most the queue may hold. `None` is all the disk has.
    pub(super) max_bytes: Option<u64>,
}

impl Reported {
    /// Report to `central` at once, and then every [`EVERY`]. `central` logs a
    /// report that isn't taken, and the next one says all it did.
    pub(super) async fn run(self, central: Arc<OtlpTransport>) {
        let mut ticks = tokio::time::interval(EVERY);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let free = self.disk_free().await;
            let report = central.export_metrics(request(&self.gauges(free)));
            let _ = tokio::time::timeout(ANSWER_WITHIN, report).await;
        }
    }

    /// Bytes free on the queue's disk. `None` when it can't say.
    async fn disk_free(&self) -> Option<u64> {
        let path = self.path.clone();
        let read = tokio::task::spawn_blocking(move || rustix::fs::statvfs(&path)).await;
        let disk = read.ok()?.ok()?;
        Some(disk.f_bavail.saturating_mul(disk.f_frsize))
    }

    /// Each gauge there is a value for.
    #[expect(clippy::cast_precision_loss, reason = "a gauge is a double")]
    fn gauges(&self, free: Option<u64>) -> Vec<(&'static str, f64)> {
        let status = self.queue.status();
        let oldest = match status.waiting_blocks {
            0 => Some(Duration::ZERO),
            _ => status.oldest_waiting,
        };
        let last_stored = status
            .last_stored
            .and_then(|at| at.duration_since(UNIX_EPOCH).ok());
        let left = |most: u64| most.saturating_sub(status.waiting_bytes);
        let room = free.map(|free| self.max_bytes.map_or(free, |most| free.min(left(most))));
        [
            (SITE_OLDEST, oldest.map(|age| age.as_secs_f64())),
            (SITE_LAST_STORED, last_stored.map(|at| at.as_secs_f64())),
            (SITE_QUEUE, Some(status.waiting_bytes as f64)),
            (SITE_DISK_FREE, room.map(|bytes| bytes as f64)),
            (SITE_SET_ASIDE, Some(status.set_aside as f64)),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name, value?)))
        .collect()
    }
}

/// `gauges` as one export, each a point of now.
fn request(gauges: &[(&str, f64)]) -> ExportMetricsServiceRequest {
    let time_unix_nano = now_ms().saturating_mul(1_000_000);
    let metrics = gauges.iter().map(|(name, value)| Metric {
        name: (*name).into(),
        data: Some(Data::Gauge(Gauge {
            data_points: vec![NumberDataPoint {
                time_unix_nano,
                value: Some(Value::AsDouble(*value)),
                ..NumberDataPoint::default()
            }],
        })),
        ..Metric::default()
    });
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: metrics.collect(),
                ..ScopeMetrics::default()
            }],
            ..ResourceMetrics::default()
        }],
    }
}
