//! The feed and trigger metric helpers record under their documented names
//! (#1168): a deferred status reset, a failed edge confirmation and capped or
//! timed-out listings.
#![cfg(all(feature = "feeds", feature = "triggers"))]

use faucet_cli::serve::feeds::metrics as feed_metrics;
use faucet_cli::serve::triggers::metrics as trigger_metrics;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};

#[test]
fn helpers_emit_their_counters() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        feed_metrics::status_reset_deferred("orders");
        trigger_metrics::edge_confirm_failed("drain");
        trigger_metrics::listing_timeout("drain");
        trigger_metrics::listing_capped("drain");
    });
    let seen: Vec<(String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, _, _, value)| match value {
            DebugValue::Counter(n) => Some((key.key().name().to_string(), n)),
            _ => None,
        })
        .collect();
    for name in [
        "faucet_feed_status_reset_deferred_total",
        "faucet_serve_trigger_edge_confirm_failures_total",
        "faucet_serve_trigger_listing_timeouts_total",
        "faucet_serve_trigger_listing_capped_total",
    ] {
        assert!(seen.contains(&(name.to_string(), 1)), "{name} in {seen:?}");
    }
}
