//! Prometheus surface for notifications (#280).
//!
//! - `faucet_notifications_sent_total{channel,event,outcome}` — deliveries
//!   attempted; `outcome` ∈ `ok` | `error`.
//! - `faucet_notifications_dropped_total{channel,reason}` — events (always
//!   counted in events, never batches) not delivered; `reason` ∈ `coalesced` | `channel_error` | `queue_full` |
//!   `deadline` (the last two with `channel="*"`: the background queue was
//!   full, or a batch ran past its delivery deadline).
//! - `faucet_notifications_pending` — notification batches queued or being
//!   delivered in the background.
//! - `faucet_notification_dispatch_duration_seconds{channel}` — per-delivery
//!   latency.
//!
//! Follows the CLI-side convention (`faucet_schedule_*`, `faucet_serve_*`,
//! `faucet_pipeline_sla_*`): plain `metrics` macros, low-cardinality labels
//! only (never pipeline/row/record values as labels — those stay in logs).

use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use std::sync::Once;

static DESCRIBE: Once = Once::new();

fn describe() {
    DESCRIBE.call_once(|| {
        describe_counter!(
            "faucet_notifications_sent_total",
            "Notification deliveries attempted, by channel/event/outcome"
        );
        describe_counter!(
            "faucet_notifications_dropped_total",
            "Notification events dropped before/at delivery (counted in events), by channel/reason"
        );
        describe_histogram!(
            "faucet_notification_dispatch_duration_seconds",
            "Per-delivery notification dispatch latency in seconds"
        );
        describe_gauge!(
            "faucet_notifications_pending",
            "Notification batches queued or being delivered in the background"
        );
    });
}

/// Record a delivery attempt outcome.
pub fn record_sent(channel: &'static str, event: &'static str, ok: bool) {
    describe();
    counter!(
        "faucet_notifications_sent_total",
        "channel" => channel,
        "event" => event,
        "outcome" => if ok { "ok" } else { "error" },
    )
    .increment(1);
}

/// Record a dropped notification.
pub fn record_dropped(channel: &'static str, reason: &'static str) {
    record_dropped_n(channel, reason, 1);
}

/// Record `n` dropped notification events.
pub fn record_dropped_n(channel: &'static str, reason: &'static str, n: usize) {
    describe();
    counter!(
        "faucet_notifications_dropped_total",
        "channel" => channel,
        "reason" => reason,
    )
    .increment(n as u64);
}

/// Set the number of notification batches pending in the background queue.
pub fn set_pending(batches: usize) {
    describe();
    gauge!("faucet_notifications_pending").set(batches as f64);
}

/// Record per-delivery dispatch latency.
pub fn record_duration(channel: &'static str, secs: f64) {
    describe();
    histogram!("faucet_notification_dispatch_duration_seconds", "channel" => channel).record(secs);
}

#[cfg(test)]
mod tests {
    // Emit helpers must be callable without an installed recorder (the `metrics`
    // macros no-op) — a panic here would take down every run in a build without
    // observability installed.
    #[test]
    fn emitting_without_recorder_is_a_noop() {
        super::record_sent("slack", "run_failure", true);
        super::record_dropped("slack", "coalesced");
        super::record_duration("slack", 0.01);
        super::set_pending(0);
    }
}
