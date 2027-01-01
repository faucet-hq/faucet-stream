//! `faucet_serve_trigger_*` metrics. Low-cardinality labels only (`trigger`
//! name, `type`). Mirrors `crate::schedule::metrics`.

use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};

pub fn describe() {
    describe_counter!(
        "faucet_serve_triggers_fired_total",
        "Events that warranted a fire, by trigger/type"
    );
    describe_counter!(
        "faucet_serve_trigger_runs_enqueued_total",
        "Fires that enqueued a run"
    );
    describe_counter!(
        "faucet_serve_trigger_runs_coalesced_total",
        "Fires deduped/coalesced (idempotency/debounce)"
    );
    describe_counter!(
        "faucet_serve_trigger_runs_dropped_total",
        "Fires dropped (e.g. queue_full)"
    );
    describe_counter!(
        "faucet_serve_trigger_errors_total",
        "Watcher poll/serve/fire errors"
    );
    describe_counter!(
        "faucet_serve_trigger_tenant_failures_total",
        "Tenant fan-out fires refused for one tenant while the others ran"
    );
    describe_counter!(
        "faucet_serve_trigger_polls_held_total",
        "Polls a dataset_updated trigger skipped because the run history was unreachable"
    );
    describe_histogram!(
        "faucet_serve_trigger_upstream_lag_seconds",
        "Seconds from a dataset update being recorded to the run it triggered being submitted"
    );
    describe_gauge!(
        "faucet_serve_trigger_event_backlog",
        "Qualifying dataset updates a dataset_updated trigger has not fired for"
    );
    describe_gauge!(
        "faucet_serve_triggers_active",
        "Number of active triggers (including webhook routes, which spawn no watcher task)"
    );
    describe_gauge!(
        "faucet_serve_trigger_healthy",
        "1 if the watcher is healthy, else 0"
    );
    describe_gauge!(
        "faucet_serve_trigger_last_fire_unix_seconds",
        "Unix time of the watcher's last fire"
    );
}

pub fn active(n: usize) {
    gauge!("faucet_serve_triggers_active").set(n as f64);
}

/// Pre-emit every per-trigger series at zero so they exist in `/metrics` from
/// startup — the `metrics` exporter only renders a series after its first
/// emission, so otherwise a pre-first-fire scrape shows "no data" for the
/// trigger. Mirrors `schedule::metrics`' pre-emit step. Called once per enabled
/// trigger from `spawn_watchers` (including webhooks, which spawn no task).
/// `last_fire` is intentionally NOT pre-emitted — there has been no fire yet.
pub fn preinit(trigger: &str, kind: &'static str) {
    counter!("faucet_serve_triggers_fired_total", "trigger" => trigger.to_string(), "type" => kind)
        .increment(0);
    counter!("faucet_serve_trigger_runs_enqueued_total", "trigger" => trigger.to_string())
        .increment(0);
    counter!("faucet_serve_trigger_runs_coalesced_total", "trigger" => trigger.to_string())
        .increment(0);
    counter!("faucet_serve_trigger_runs_dropped_total", "trigger" => trigger.to_string(), "reason" => "queue_full")
        .increment(0);
    counter!("faucet_serve_trigger_errors_total", "trigger" => trigger.to_string(), "type" => kind)
        .increment(0);
    counter!("faucet_serve_trigger_edge_confirm_failures_total", "trigger" => trigger.to_string())
        .increment(0);
    counter!("faucet_serve_trigger_listing_timeouts_total", "trigger" => trigger.to_string())
        .increment(0);
    if kind == "dataset_updated" {
        for reason in ["chain_depth", "rolled_back", "error", "failed"] {
            counter!("faucet_serve_trigger_runs_dropped_total", "trigger" => trigger.to_string(), "reason" => reason)
                .increment(0);
        }
        counter!("faucet_serve_trigger_polls_held_total", "trigger" => trigger.to_string())
            .increment(0);
        gauge!("faucet_serve_trigger_event_backlog", "trigger" => trigger.to_string()).set(0.0);
    }
    healthy(trigger, true);
}
pub fn fired(trigger: &str, kind: &'static str) {
    counter!("faucet_serve_triggers_fired_total", "trigger" => trigger.to_string(), "type" => kind)
        .increment(1);
}
pub fn enqueued(trigger: &str) {
    counter!("faucet_serve_trigger_runs_enqueued_total", "trigger" => trigger.to_string())
        .increment(1);
}
pub fn coalesced(trigger: &str) {
    counter!("faucet_serve_trigger_runs_coalesced_total", "trigger" => trigger.to_string())
        .increment(1);
}
pub fn dropped(trigger: &str, reason: &'static str) {
    counter!("faucet_serve_trigger_runs_dropped_total", "trigger" => trigger.to_string(), "reason" => reason).increment(1);
}
pub fn tenant_failed(trigger: &str, tenant: &str) {
    counter!(
        "faucet_serve_trigger_tenant_failures_total",
        "trigger" => trigger.to_string(),
        "tenant" => tenant.to_string()
    )
    .increment(1);
}
/// A trigger sits on a loop the catalog's edges suggest (#1190, DSTRIG-M1).
pub fn loop_suspected(trigger: &str, suspected: bool) {
    gauge!("faucet_serve_dataset_trigger_loop_suspected", "trigger" => trigger.to_string())
        .set(if suspected { 1.0 } else { 0.0 });
}

/// A `dataset_updated` fire waited for the fire-rate guard (counted once per
/// throttled episode; the fire is kept, not dropped).
pub fn rate_limited(trigger: &str) {
    counter!("faucet_serve_dataset_trigger_rate_limited_total", "trigger" => trigger.to_string())
        .increment(1);
}

/// Another live server holds this trigger's state under a different
/// definition; this server skips it (#1190, DSTRIG-L10).
pub fn definition_mismatch(trigger: &str, held: bool) {
    gauge!("faucet_serve_dataset_trigger_definition_mismatch", "trigger" => trigger.to_string())
        .set(if held { 1.0 } else { 0.0 });
}

/// A poll panicked and was turned into a failed poll (#1190, SERVE-AUTO-L21).
pub fn watcher_panic(trigger: &str) {
    counter!("faucet_serve_trigger_watcher_panics_total", "trigger" => trigger.to_string())
        .increment(1);
}
pub fn error(trigger: &str, kind: &'static str) {
    counter!("faucet_serve_trigger_errors_total", "trigger" => trigger.to_string(), "type" => kind)
        .increment(1);
}
/// A queue crossing was submitted but its confirmation could not be stored
/// (#1168, CORE-R19).
pub fn edge_confirm_failed(trigger: &str) {
    counter!("faucet_serve_trigger_edge_confirm_failures_total", "trigger" => trigger.to_string())
        .increment(1);
}
/// A listing was cut off by its whole-poll deadline (#1168, CORE-R22).
pub fn listing_timeout(trigger: &str) {
    counter!("faucet_serve_trigger_listing_timeouts_total", "trigger" => trigger.to_string())
        .increment(1);
}
/// A listing hit the object cap (#1168, CORE-R22): `per_object` drains the
/// rest over later polls, `batch` fails the poll.
pub fn listing_capped(trigger: &str) {
    counter!("faucet_serve_trigger_listing_capped_total", "trigger" => trigger.to_string())
        .increment(1);
}
/// A `dataset_updated` poll skipped while the run history was unreachable.
pub fn held(trigger: &str) {
    counter!("faucet_serve_trigger_polls_held_total", "trigger" => trigger.to_string())
        .increment(1);
}
/// Seconds from an upstream update being recorded to the run it triggered
/// being submitted (#1184).
pub fn upstream_lag(trigger: &str, seconds: f64) {
    histogram!("faucet_serve_trigger_upstream_lag_seconds", "trigger" => trigger.to_string())
        .record(seconds);
}
/// Qualifying dataset updates waiting to fire (#1184).
pub fn event_backlog(trigger: &str, n: u64) {
    gauge!("faucet_serve_trigger_event_backlog", "trigger" => trigger.to_string()).set(n as f64);
}
pub fn healthy(trigger: &str, ok: bool) {
    gauge!("faucet_serve_trigger_healthy", "trigger" => trigger.to_string()).set(if ok {
        1.0
    } else {
        0.0
    });
}
pub fn last_fire(trigger: &str, unix_secs: i64) {
    gauge!("faucet_serve_trigger_last_fire_unix_seconds", "trigger" => trigger.to_string())
        .set(unix_secs as f64);
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebuggingRecorder, Snapshotter};

    #[test]
    fn emits_fired_counter() {
        let recorder = DebuggingRecorder::new();
        let snap: Snapshotter = recorder.snapshotter();
        with_local_recorder(&recorder, || {
            fired("t", "webhook");
        });
        let metrics = snap.snapshot().into_vec();
        assert!(
            metrics
                .iter()
                .any(|(k, _, _, _)| k.key().name() == "faucet_serve_triggers_fired_total"),
            "fired counter not emitted"
        );
    }

    #[test]
    fn preinit_emits_every_per_trigger_series_at_zero() {
        let recorder = DebuggingRecorder::new();
        let snap: Snapshotter = recorder.snapshotter();
        with_local_recorder(&recorder, || {
            preinit("t", "webhook");
        });
        let metrics = snap.snapshot().into_vec();
        let names: std::collections::BTreeSet<_> =
            metrics.iter().map(|(k, _, _, _)| k.key().name()).collect();
        for expected in [
            "faucet_serve_triggers_fired_total",
            "faucet_serve_trigger_runs_enqueued_total",
            "faucet_serve_trigger_runs_coalesced_total",
            "faucet_serve_trigger_runs_dropped_total",
            "faucet_serve_trigger_errors_total",
            "faucet_serve_trigger_healthy",
        ] {
            assert!(
                names.contains(expected),
                "preinit missing series {expected}"
            );
        }
        // last_fire must NOT be pre-emitted (no fire yet).
        assert!(
            !names.contains("faucet_serve_trigger_last_fire_unix_seconds"),
            "last_fire must not be pre-emitted"
        );
    }

    #[test]
    fn a_rate_limited_fire_is_counted_per_trigger() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            rate_limited("t1");
            rate_limited("t1");
        });
        let count = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find_map(|(k, _, _, v)| {
                let labelled = k.key().labels().any(|l| l.value() == "t1");
                match v {
                    DebugValue::Counter(c)
                        if labelled
                            && k.key().name()
                                == "faucet_serve_dataset_trigger_rate_limited_total" =>
                    {
                        Some(c)
                    }
                    _ => None,
                }
            });
        assert_eq!(count, Some(2));
    }
}
