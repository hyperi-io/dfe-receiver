// Project:   dfe-receiver
// File:      src/relay/metrics.rs
// Purpose:   Per-site relay metrics
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What each site's blocks came to. `site` is a credential id from the config,
//! so its values are bounded.

use rustc_hash::FxHashSet;

use crate::config::IngestBindingsConfig;
use crate::relay::site::Tally;

/// Records of a site delivered.
pub const STORED: &str = "receiver_relay_records_stored_total";
/// Records of a site dead-lettered.
pub const DEAD_LETTERED: &str = "receiver_relay_records_dead_lettered_total";
/// A site's own dead letters, written to central's.
pub const LETTERS: &str = "receiver_relay_site_dead_letters_total";
/// Blocks of a site refused whole.
pub const REFUSED: &str = "receiver_relay_blocks_refused_total";
/// When a site's last stored block arrived.
pub const LAST_STORED: &str = "receiver_relay_last_stored_timestamp_seconds";
/// When a site's credential last signed in, 0 until it has.
pub const LAST_CONTACT: &str = "receiver_relay_last_contact_timestamp_seconds";

/// Age of the oldest record a site has waiting.
pub const SITE_OLDEST: &str = "receiver_relay_site_oldest_record_seconds";
/// When a site last had a block confirmed, by its own clock.
pub const SITE_LAST_STORED: &str = "receiver_relay_site_last_stored_timestamp_seconds";
/// Bytes waiting in a site's queue.
pub const SITE_QUEUE: &str = "receiver_relay_site_queue_bytes";
/// Bytes a site's queue can still take, for its disk and its own limit.
pub const SITE_DISK_FREE: &str = "receiver_relay_site_disk_free_bytes";
/// Records a site has set aside.
pub const SITE_SET_ASIDE: &str = "receiver_relay_site_set_aside_records";

/// The gauges a site sends, each under the name central serves it by.
pub const SITE_GAUGES: [&str; 5] = [
    SITE_OLDEST,
    SITE_LAST_STORED,
    SITE_QUEUE,
    SITE_DISK_FREE,
    SITE_SET_ASIDE,
];

/// The relay credentials in `bindings` that no other forwards, as a site behind
/// another never signs in here.
pub(crate) fn direct_sites(bindings: &IngestBindingsConfig) -> FxHashSet<&str> {
    let relays = bindings
        .credentials
        .values()
        .filter_map(|binding| binding.relay.as_ref());
    let forwarded: FxHashSet<&str> = relays
        .flat_map(|relay| &relay.forwards)
        .map(String::as_str)
        .collect();
    let named = bindings.credentials.iter();
    named
        .filter(|(_, binding)| binding.relay.is_some())
        .map(|(site, _)| site.as_str())
        .filter(|site| !forwarded.contains(site))
        .collect()
}

/// Serve [`LAST_CONTACT`] as 0 for each site that signs in here under `next`
/// and didn't under `current`.
pub(crate) fn expect_contact(current: Option<&IngestBindingsConfig>, next: &IngestBindingsConfig) {
    let known = current.map(direct_sites).unwrap_or_default();
    for site in direct_sites(next).difference(&known) {
        metrics::gauge!(LAST_CONTACT, "site" => (*site).to_owned()).set(0.0);
    }
}

/// Serve every gauge as NaN for each site that signed in here under `current`
/// and doesn't under `next`, as no alert on a time or a size fires on NaN.
pub(crate) fn forget(current: &IngestBindingsConfig, next: &IngestBindingsConfig) {
    let kept = direct_sites(next);
    for site in direct_sites(current).difference(&kept) {
        for gauge in [LAST_CONTACT, LAST_STORED].into_iter().chain(SITE_GAUGES) {
            metrics::gauge!(gauge, "site" => (*site).to_owned()).set(f64::NAN);
        }
    }
}

/// Record that `site` signed in at `now_ms`.
pub(crate) fn contact(site: &str, now_ms: u64) {
    metrics::gauge!(LAST_CONTACT, "site" => site.to_owned()).set(seconds(now_ms));
}

/// Record `value` of `gauge`, one of [`SITE_GAUGES`], as `site` sent it.
#[cfg(feature = "otlp")]
pub(crate) fn reported(site: &str, gauge: &'static str, value: f64) {
    metrics::gauge!(gauge, "site" => site.to_owned()).set(value);
}

/// Count one site's records of a stored block that reached the receiver at
/// `reached_ms`.
pub(crate) fn stored(tally: &Tally, reached_ms: u64) {
    let (site, faults, letters) = (&*tally.site, &tally.faults, tally.letters);
    let delivered = tally.records.saturating_sub(faults.total() + letters);
    metrics::counter!(STORED, "site" => site.to_owned()).increment(delivered);
    for (fault, count) in faults.iter().filter(|(_, count)| *count > 0) {
        metrics::counter!(DEAD_LETTERED, "site" => site.to_owned(), "reason" => fault.label())
            .increment(count);
    }
    if letters > 0 {
        metrics::counter!(LETTERS, "site" => site.to_owned()).increment(letters);
    }
    metrics::gauge!(LAST_STORED, "site" => site.to_owned()).set(seconds(reached_ms));
}

#[expect(
    clippy::cast_precision_loss,
    reason = "epoch milliseconds are under 2^53"
)]
fn seconds(epoch_ms: u64) -> f64 {
    epoch_ms as f64 / 1_000.0
}

/// Count a block refused whole.
pub(crate) fn refused(site: &str, reason: &'static str) {
    metrics::counter!(REFUSED, "site" => site.to_owned(), "reason" => reason).increment(1);
}
