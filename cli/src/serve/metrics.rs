//! `faucet_serve_*` request metrics. The `path` label is the *matched route
//! template* (`/v1/runs/{id}`), never the raw path — cardinality safety.

use crate::serve::history::RunStatus;
use crate::serve::state::ServerState;
use axum::extract::{MatchedPath, Request};
use axum::middleware::Next;
use axum::response::Response;
use std::time::Instant;

/// The matched route template for a request, or `<unmatched>` for a 404.
pub fn matched_path_label(req: &Request) -> String {
    req.extensions()
        .get::<MatchedPath>()
        .map(|m| m.as_str().to_owned())
        .unwrap_or_else(|| "<unmatched>".to_string())
}

/// Bounded `method` label: the seven standard methods, everything else
/// (`CONNECT`, `TRACE`, extension methods) as `other`. The method is chosen by
/// the client and the middleware runs before authentication, so the raw value
/// would make one series per invented method (#1190, SERVE-CORE-M1).
pub fn method_label(method: &axum::http::Method) -> &'static str {
    use axum::http::Method;
    if method == Method::GET {
        "GET"
    } else if method == Method::POST {
        "POST"
    } else if method == Method::PUT {
        "PUT"
    } else if method == Method::PATCH {
        "PATCH"
    } else if method == Method::DELETE {
        "DELETE"
    } else if method == Method::HEAD {
        "HEAD"
    } else if method == Method::OPTIONS {
        "OPTIONS"
    } else {
        "other"
    }
}

/// Middleware: count every request + record its duration, labelled by method,
/// matched-path template, and response status.
pub async fn track_metrics(req: Request, next: Next) -> Response {
    let method = method_label(req.method());
    let path = matched_path_label(&req);
    let start = Instant::now();
    let resp = next.run(req).await;
    let status = resp.status().as_u16().to_string();

    metrics::counter!(
        "faucet_serve_requests_total",
        "method" => method, "path" => path.clone(), "status" => status
    )
    .increment(1);
    // `status` is intentionally omitted from the histogram to cap series count
    // (a duration histogram per status code multiplies time-series); join with
    // the counter when a status breakdown is needed.
    metrics::histogram!(
        "faucet_serve_request_duration_seconds",
        "method" => method, "path" => path
    )
    .record(start.elapsed().as_secs_f64());

    resp
}

/// Refresh the queue-depth + in-flight gauges from the registry. Called on every
/// queue transition (submit, queued→running, finish).
pub fn set_run_gauges(state: &ServerState) {
    metrics::gauge!("faucet_serve_runs_queued").set(state.registry().queued() as f64);
    metrics::gauge!("faucet_serve_runs_in_flight").set(state.registry().in_flight() as f64);
}

/// Count a run reaching a terminal state, labelled by status + a finer reason.
pub fn record_run_finished(status: RunStatus, reason: &'static str) {
    metrics::counter!(
        "faucet_serve_runs_total",
        "status" => status.as_str(), "reason" => reason
    )
    .increment(1);
}

/// A stored run-history timestamp that did not parse was read (#1112). Counts
/// reads, not rows: a damaged row counts each time it is read.
pub fn record_unparseable_timestamp(table: &'static str) {
    metrics::counter!("faucet_serve_history_unparseable_timestamps_total", "table" => table)
        .increment(1);
}

/// Stored run-history numbers that did not parse were read (#1126). Counts
/// reads, not rows.
pub fn record_unparseable_values(table: &'static str, column: &'static str, n: u64) {
    metrics::counter!(
        "faucet_serve_history_unparseable_values_total",
        "table" => table,
        "column" => column
    )
    .increment(n);
}

/// Writers dropped from a catalog lineage edge to keep its body bounded
/// (`reason`: `budget` | `oversize`, R231).
pub fn record_edge_writers_evicted(reason: &'static str, n: u64) {
    metrics::counter!("faucet_catalog_edge_writers_evicted_total", "reason" => reason).increment(n);
}

/// A catalog schema version was recorded (`kind`: `no_diff` when the new
/// version's recomputed diff is empty, R553).
pub fn record_catalog_schema_version(kind: &'static str) {
    metrics::counter!("faucet_catalog_schema_versions_total", "kind" => kind).increment(1);
}

/// A finished run stored more invocations than
/// `LARGE_INVOCATION_LIST` (#1190).
pub fn record_large_invocation_list() {
    metrics::counter!("faucet_serve_run_invocations_large_total").increment(1);
}

/// Run notifiers the log exporter holds (#1190).
pub fn set_log_export_notifiers(n: usize) {
    metrics::gauge!("faucet_serve_log_export_notifiers").set(n as f64);
}

/// Non-durable completion callbacks being delivered now (#1190).
pub fn set_callbacks_in_flight(n: usize) {
    metrics::gauge!("faucet_serve_callbacks_in_flight").set(n as f64);
}

/// A same-key submit whose payload (config, clock, labels, pool, completion
/// callback) differs from the claim's was refused with 409.
pub fn record_idempotency_conflict() {
    metrics::counter!("faucet_serve_idempotency_conflicts_total").increment(1);
}

/// Count an idempotency-key replay hit.
pub fn record_idempotency_hit() {
    metrics::counter!("faucet_serve_idempotency_hits_total").increment(1);
}

/// Set the run-history degraded gauge (`1` once the persistent backend has
/// fallen back to in-memory; drives alerting alongside `/readyz`).
pub fn set_history_degraded(degraded: bool) {
    metrics::gauge!("faucet_serve_history_degraded").set(if degraded { 1.0 } else { 0.0 });
}

/// `1` while the run-history backend did not answer the last lease renewal
/// (#905): the signal for a strict backend that never falls back to memory.
pub fn set_history_unreachable(unreachable: bool) {
    metrics::gauge!("faucet_serve_history_unreachable").set(if unreachable { 1.0 } else { 0.0 });
}

/// 1 while the `--policy` file waits to seed the policy store (#1050).
pub fn set_policy_seed_pending(pending: bool) {
    metrics::gauge!("faucet_serve_policy_seed_pending").set(if pending { 1.0 } else { 0.0 });
}

/// Terminal run records waiting to be written (#1050).
pub fn set_pending_finalize(n: usize) {
    metrics::gauge!("faucet_serve_pending_finalize").set(n as f64);
}

/// A terminal record dropped after the backend kept refusing it (#1050).
pub fn record_pending_finalize_dropped() {
    metrics::counter!("faucet_serve_pending_finalize_dropped_total").increment(1);
}

/// A clustered run's terminal status the backend refused; kept and retried (#1050).
pub fn record_pending_finalize_refused() {
    metrics::counter!("faucet_serve_pending_finalize_refused_total").increment(1);
}

/// A lease renewal or lost-lease check the history did not answer in time.
pub fn record_lease_renewal_timeout() {
    metrics::counter!("faucet_serve_lease_renewal_timeouts_total").increment(1);
}

/// A lease tick that found the previous tick's upkeep still running.
pub fn record_lease_upkeep_skipped() {
    metrics::counter!("faucet_serve_lease_upkeep_skipped_total").increment(1);
}

/// A bounded history call (lease upkeep) that did not answer in time.
pub fn record_history_call_timeout() {
    metrics::counter!("faucet_serve_history_call_timeouts_total").increment(1);
}

/// A claimed run whose config could not be re-loaded yet (#1051).
pub fn record_run_reload_retry() {
    metrics::counter!("faucet_serve_run_reload_retries_total").increment(1);
}

/// Count runs claimed by this instance's claim loop.
pub fn record_runs_claimed(n: usize) {
    metrics::counter!("faucet_serve_runs_claimed_total").increment(n as u64);
}

/// Count source shards claimed for execution by this instance (Mode B, #230).
pub fn record_shards_claimed(n: usize) {
    metrics::counter!("faucet_serve_shards_claimed_total").increment(n as u64);
}

/// Count shard reclaims (rebalance), split by outcome (Mode B, #230).
pub fn record_shards_reclaimed(requeued: usize, failed: usize) {
    metrics::counter!("faucet_serve_shards_reclaimed_total", "outcome" => "requeued")
        .increment(requeued as u64);
    metrics::counter!("faucet_serve_shards_reclaimed_total", "outcome" => "failed")
        .increment(failed as u64);
}

/// `1` when clustered execution is enabled for this instance, else `0`.
pub fn set_cluster_enabled(on: bool) {
    metrics::gauge!("faucet_serve_cluster_enabled").set(if on { 1.0 } else { 0.0 });
}

/// Live cluster member count (refreshed each lease-loop tick).
pub fn set_cluster_instances(n: usize) {
    metrics::gauge!("faucet_serve_cluster_instances").set(n as f64);
}

/// This instance's clock minus the history database's (seconds), measured at
/// each membership heartbeat. Leases use the database's clock; timestamps and
/// timeouts still use this one.
pub fn set_clock_offset(offset_ms: i64) {
    metrics::gauge!("faucet_serve_clock_offset_seconds").set(offset_ms as f64 / 1000.0);
}

/// Pending (unclaimed) cluster runs in one execution pool (#957).
pub fn set_runs_pending(pool: &str, n: usize) {
    metrics::gauge!("faucet_serve_runs_pending", "pool" => pool.to_string()).set(n as f64);
}

/// A claimed run this instance found held by a peer when it went to start it.
pub fn record_run_lost_ownership() {
    metrics::counter!("faucet_serve_runs_lost_ownership_total").increment(1);
}

/// An earlier attempt of a re-claimed run or shard was stopped by its claim
/// token (#1168, R25): `stage` is `superseded` (cancelled when the new claim
/// registered), `start`, `finalize` or `release` (its fenced write matched no
/// row).
pub fn record_stale_attempt(stage: &'static str) {
    metrics::counter!("faucet_serve_stale_attempts_total", "stage" => stage).increment(1);
}

/// Shutdown left rollback / verify / replay operations running because the
/// inline grace expired (#1168, R407).
pub fn record_inline_abandoned() {
    metrics::counter!("faucet_serve_inline_abandoned_total").increment(1);
}

/// The history key that records the last shutdown that abandoned an inline
/// operation: a process that is exiting cannot be scraped, so the next server
/// to start reports it (#1168).
pub const INLINE_ABANDONED_KEY: &str = "inline_abandoned_at";

/// Publish when a server last exited with an abandoned inline operation
/// (unix seconds; absent until one did), so the alert sees it after the
/// restart.
pub fn set_inline_abandoned_last(unix_seconds: i64) {
    metrics::gauge!("faucet_serve_inline_abandoned_last_unix_seconds").set(unix_seconds as f64);
}

/// A claim this instance held no execution for was released (#1168, R24):
/// `kind` is `run` or `shard`, `outcome` `released` or `lost` (a peer or a
/// finish got there first).
pub fn record_claim_recovered(kind: &'static str, outcome: &'static str) {
    metrics::counter!("faucet_serve_claims_recovered_total", "kind" => kind, "outcome" => outcome)
        .increment(1);
}

/// A claimed run or shard was not executed because its start could not be
/// recorded (#1168, R26): `reason` is `history` (the write failed) or `lost`.
pub fn record_run_start_refused(kind: &'static str, reason: &'static str) {
    metrics::counter!("faucet_serve_run_start_refused_total", "kind" => kind, "reason" => reason)
        .increment(1);
}

/// A claim's reload outlived `CLAIM_RELOAD_BOUND` and was handed back (#1168, R28).
pub fn record_claim_reload_timeout(kind: &'static str) {
    metrics::counter!("faucet_serve_claim_reload_timeouts_total", "kind" => kind).increment(1);
}

/// The shutdown drain of held terminal writes (#1168, R29): `outcome` is
/// `drained` or `abandoned`.
pub fn record_finalize_drain(outcome: &'static str, n: u64) {
    metrics::counter!("faucet_serve_finalize_drain_total", "outcome" => outcome).increment(n);
}

/// Dataset-update events recorded with a terminal run write (#1184).
pub fn record_dataset_events(n: u64) {
    metrics::counter!("faucet_serve_dataset_events_total").increment(n);
}

/// Dataset-update events a terminal write could not record (#1184): `reason`
/// is `unknown` (a sharded parent with a shard finalized by a release that
/// records none) or `no_uri` (a succeeded invocation with no dataset URI).
pub fn record_dataset_events_skipped(reason: &'static str, n: u64) {
    metrics::counter!("faucet_serve_dataset_events_skipped_total", "reason" => reason).increment(n);
}

/// Runs the upgrade sweep settled (#1184): their events were recorded by it,
/// because a release without them finalized the run.
pub fn record_dataset_events_reconciled(n: u64) {
    metrics::counter!("faucet_serve_dataset_events_reconciled_total").increment(n);
}

/// Terminal writes abandoned at shutdown (#1168, R29).
pub fn record_pending_finalize_abandoned(n: u64) {
    metrics::counter!("faucet_serve_pending_finalize_abandoned_total").increment(n);
}

/// Sharded parents the sweep cannot decode (#1168, R30).
pub fn set_sweep_blocked(n: usize) {
    metrics::gauge!("faucet_serve_sweep_blocked").set(n as f64);
}

/// An idempotency claim whose run was never recorded (#1168, R56): `outcome`
/// is `retry_later`, `taken_over` or `claim_lost`.
pub fn record_idempotency_in_doubt(outcome: &'static str) {
    metrics::counter!("faucet_serve_idempotency_in_doubt_total", "outcome" => outcome).increment(1);
}

/// One split of a sharded run, by outcome (`sharded`, `not_owner`, `cancelled`).
pub fn record_shard_coordination(outcome: &'static str) {
    metrics::counter!("faucet_serve_shard_coordinations_total", "outcome" => outcome).increment(1);
}

/// Count failover reclaims, split by outcome.
pub fn record_runs_reclaimed(requeued: usize, failed: usize) {
    // Emit both label series unconditionally (increment(0) is a no-op that still
    // registers the series), so `outcome="requeued"`/`"failed"` exist from the
    // first call — consistent with the other counters here and friendlier to
    // `absent()`/`rate()` alerting.
    metrics::counter!("faucet_serve_runs_reclaimed_total", "outcome" => "requeued")
        .increment(requeued as u64);
    metrics::counter!("faucet_serve_runs_reclaimed_total", "outcome" => "failed")
        .increment(failed as u64);
}

/// Count persisted run-log lines purged by the retention loop (#529).
pub fn inc_run_logs_purged(n: usize) {
    metrics::counter!("faucet_serve_run_logs_purged_total").increment(n as u64);
}

/// Stored rows of `kind` (`schedule`, `feed`) the last list could not decode:
/// the gauge is the current number, the counter adds each sighting (#1190,
/// SERVE-HIST-M2).
pub fn history_unreadable(kind: &'static str, n: usize) {
    metrics::gauge!("faucet_serve_history_unreadable", "kind" => kind).set(n as f64);
    if n > 0 {
        metrics::counter!("faucet_serve_history_unreadable_rows_total", "kind" => kind)
            .increment(n as u64);
    }
}

/// A connection over `--max-connections` was answered 503 and closed
/// (#1190, SERVE-CORE-L6).
pub fn connection_refused() {
    metrics::counter!("faucet_serve_connection_refused_total").increment(1);
}

/// A connection was closed by a deadline (`kind`: `header`).
pub fn connection_timeout(kind: &'static str) {
    metrics::counter!("faucet_serve_connection_timeouts_total", "kind" => kind).increment(1);
}

/// Holds `faucet_serve_http_connections{state="open"}` up while a connection lives.
pub struct OpenConnection;

impl Default for OpenConnection {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenConnection {
    pub fn new() -> Self {
        metrics::gauge!("faucet_serve_http_connections", "state" => "open").increment(1.0);
        Self
    }
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        metrics::gauge!("faucet_serve_http_connections", "state" => "open").decrement(1.0);
    }
}

/// A non-idempotent history statement ended with a connectivity error that may
/// have arrived after it committed; it was returned, not replayed (#1190,
/// SERVE-HIST-L8).
pub fn history_ambiguous(op: &'static str) {
    metrics::counter!("faucet_serve_history_ambiguous_total", "op" => op).increment(1);
}

/// One glob screened against the server's protected paths took this long
/// (#1190, SERVE-CORE-L28).
pub fn path_screen_seconds(took: std::time::Duration) {
    metrics::histogram!("faucet_serve_path_screen_seconds").record(took.as_secs_f64());
}

/// A glob too wide to screen within its entry or time budget; `origin` is
/// `caller` (refused) or `trusted` (left to the per-file guard).
pub fn path_screen_exhausted(origin: &'static str) {
    metrics::counter!("faucet_serve_path_screen_budget_exceeded_total", "origin" => origin)
        .increment(1);
}

/// A run-log line the store rejected as invalid text (for example a NUL byte
/// past the capture-time replacement) and dropped on its own, so the rest of
/// its batch persisted (#1190, SERVE-AUTO-L20).
pub fn run_log_line_rejected(reason: &'static str) {
    metrics::counter!("faucet_serve_run_log_lines_rejected_total", "reason" => reason).increment(1);
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::Request;

    #[test]
    fn method_labels_are_a_closed_set() {
        use axum::http::Method;
        for m in ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"] {
            let method = Method::from_bytes(m.as_bytes()).unwrap();
            assert_eq!(method_label(&method), m);
        }
        for m in ["BREW", "GET1", "CONNECT", "TRACE"] {
            let method = Method::from_bytes(m.as_bytes()).unwrap();
            assert_eq!(method_label(&method), "other", "{m}");
        }
    }

    #[test]
    fn unmatched_path_falls_back_to_sentinel() {
        let req = Request::builder()
            .uri("/whatever")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(matched_path_label(&req), "<unmatched>");
    }

    #[test]
    fn run_finished_label_strings_are_stable() {
        // Guards against accidental relabeling (which would split Prometheus series).
        use crate::serve::history::RunStatus;
        assert_eq!(RunStatus::Completed.as_str(), "completed");
        assert_eq!(RunStatus::Cancelled.as_str(), "cancelled");
    }

    /// Regression guard: axum 0.8 populates `MatchedPath` *before* middleware
    /// fires even for outer `.layer()` middleware (axum 0.8 changed this from
    /// 0.7 where outer layers ran before routing). Verifies the cardinality-safe
    /// matched-path design works correctly in `build_router`'s outer-layer
    /// position and that the `path` label is never stuck at `"<unmatched>"` for
    /// routed requests.
    #[tokio::test]
    async fn matched_path_captured_in_outer_layer_position() {
        use axum::routing::get;
        use std::sync::{Arc, Mutex};
        use tower::util::ServiceExt;

        // Capture the path label that track_metrics sees from an outer .layer()
        // — the same position used by build_router.
        let captured: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let captured2 = captured.clone();

        let capture_middleware = axum::middleware::from_fn(move |req: Request, next: Next| {
            let captured = captured2.clone();
            async move {
                let label = matched_path_label(&req);
                *captured.lock().unwrap() = Some(label);
                next.run(req).await
            }
        });

        // Mirrors build_router: outer .layer() on the merged router.
        let router = axum::Router::new()
            .route("/v1/runs/{id}", get(|| async { "ok" }))
            .layer(capture_middleware);

        let req = Request::builder()
            .uri("/v1/runs/abc-123")
            .body(axum::body::Body::empty())
            .unwrap();
        let _resp: axum::response::Response = router.oneshot(req).await.unwrap();

        let label = captured.lock().unwrap().clone().unwrap();
        // axum 0.8: MatchedPath is populated before the outer layer runs.
        assert_eq!(
            label, "/v1/runs/{id}",
            "MatchedPath must be the route template, not '<unmatched>' — \
             axum 0.8 outer .layer() correctly sees MatchedPath"
        );
    }

    #[test]
    fn shard_metrics_emit_without_a_recorder() {
        // With no global recorder installed these are no-ops; assert they don't
        // panic and exercise the emit helpers (Mode B, #230).
        super::record_shards_claimed(3);
        super::record_shards_reclaimed(2, 1);
    }

    #[test]
    fn robustness_metric_helpers_do_not_panic() {
        super::record_run_lost_ownership();
        super::record_stale_attempt("start");
        super::record_inline_abandoned();
        super::set_inline_abandoned_last(1_700_000_000);
        super::record_claim_recovered("run", "released");
        super::record_run_start_refused("shard", "lost");
        super::record_claim_reload_timeout("run");
        super::record_finalize_drain("drained", 2);
        super::record_pending_finalize_abandoned(1);
        super::record_dataset_events(1);
        super::record_dataset_events_skipped("unknown", 1);
        super::record_dataset_events_reconciled(1);
        super::set_sweep_blocked(3);
        super::record_idempotency_in_doubt("retry_later");
        super::record_shard_coordination("sharded");
        assert_eq!(super::INLINE_ABANDONED_KEY, "inline_abandoned_at");
    }

    /// The connection gauge rises while a connection is open and falls back;
    /// the ambiguity, path-screen and rejected-line counters record one event.
    #[test]
    fn connection_and_history_helpers_emit_their_series() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            let open = OpenConnection::new();
            let mid: f64 = snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .find_map(|(k, _, _, v)| match v {
                    DebugValue::Gauge(g) if k.key().name() == "faucet_serve_http_connections" => {
                        Some(g.into_inner())
                    }
                    _ => None,
                })
                .expect("the gauge exists while open");
            assert_eq!(mid, 1.0);
            drop(open);
            history_ambiguous("put");
            path_screen_seconds(std::time::Duration::from_millis(5));
            path_screen_exhausted("caller");
            run_log_line_rejected("nul");
        });
        let seen: Vec<String> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(k, ..)| k.key().name().to_string())
            .collect();
        for name in [
            "faucet_serve_history_ambiguous_total",
            "faucet_serve_path_screen_seconds",
            "faucet_serve_path_screen_budget_exceeded_total",
            "faucet_serve_run_log_lines_rejected_total",
        ] {
            assert!(seen.iter().any(|n| n == name), "{name} missing in {seen:?}");
        }
    }
}
