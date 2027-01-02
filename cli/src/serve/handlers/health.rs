//! Liveness (`/healthz`), readiness (`/readyz`), and Prometheus (`/metrics`)
//! endpoints. All three are unauthenticated (probes / scrapers).

use crate::serve::state::ServerState;
use axum::Json;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::json;

/// Liveness: a responding handler means the process is alive.
pub async fn healthz() -> impl IntoResponse {
    StatusCode::OK
}

/// Readiness: 503 if the history backend is degraded or did not answer the
/// last lease renewal, the queue is full, the policy seed is pending, or the
/// server is draining; else 200.
/// The JSON body surfaces history/queue health and cluster membership.
pub async fn readyz(State(state): State<ServerState>) -> impl IntoResponse {
    let history_ok = !state.history().degraded() && state.cluster().history_reachable();
    let queue_ok = !state.registry().is_full();
    let draining = state.is_draining();
    // A pending policy seed refuses every writing request with 503, so a
    // status-only load balancer must not route work here (#1168, R410).
    #[cfg(feature = "policy")]
    let policy_ok = !state.policy_seed_pending();
    #[cfg(not(feature = "policy"))]
    let policy_ok = true;
    let code = if history_ok && queue_ok && !draining && policy_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    // Anonymous endpoint: a trigger's name is replaced by an opaque id (the
    // named list is behind the token on `GET /v1/triggers`).
    #[cfg(feature = "triggers")]
    let triggers = {
        let mut v =
            serde_json::to_value(state.triggers().snapshot()).unwrap_or(serde_json::Value::Null);
        if let Some(items) = v.as_array_mut() {
            for t in items {
                if let Some(name) = t["name"].as_str().map(crate::serve::feeds::opaque_id) {
                    t["name"] = serde_json::Value::String(name);
                }
            }
        }
        v
    };
    #[cfg(not(feature = "triggers"))]
    let triggers = serde_json::Value::Array(vec![]);
    let degraded = if state.history().degraded() {
        json!({ "since": state.history().degraded_since() })
    } else {
        serde_json::Value::Null
    };
    #[cfg(feature = "policy")]
    let policy_seed = state.policy_seed_pending().then_some("pending");
    #[cfg(not(feature = "policy"))]
    let policy_seed: Option<&str> = None;
    // Feeds never make the server unready.
    #[cfg(feature = "feeds")]
    let feeds = serde_json::to_value(state.feeds().readiness()).unwrap_or(serde_json::Value::Null);
    #[cfg(not(feature = "feeds"))]
    let feeds = serde_json::Value::Null;
    // Sharded runs whose shards all finished but whose record only a newer
    // binary can read (#1168, R30): informational, never flips the probe.
    let blocked = state.history().sweep_blocked();
    let sweep_blocked = json!({
        "count": blocked.len(),
        "oldest_secs": blocked
            .iter()
            .map(|b| (chrono::Utc::now() - b.first_seen).num_seconds().max(0))
            .max(),
    });
    // Interrupted rollbacks the server knows of (#1168 O3): informational, the
    // scope they fence is not the server's.
    let rollbacks_pending = crate::serve::rollback_intents::cached_count();
    let body = json!({
        "status": if code == StatusCode::OK { "ready" } else { "not_ready" },
        "rollbacks_pending": rollbacks_pending,
        "history_ok": history_ok,
        "history": {
            "kind": state.history_kind(),
            "persistent": state.persistent_history(),
        },
        "queue_ok": queue_ok,
        "tzdata": faucet_core::time::TZDATA_VERSION,
        "degraded": degraded,
        "pending_finalize": state.pending_finalize_len(),
        "sweep_blocked": sweep_blocked,
        "policy_seed": policy_seed,
        "draining": draining,
        "cluster": {
            "enabled": state.cluster().enabled(),
            "instances": state.cluster().members(),
            "pools": state.cluster().pools(),
            // Only aggregates: each member's instance id, address and
            // capabilities are read through `GET /v1/cluster`, behind the
            // token (#1190, SERVE-CORE-L3).
            "in_flight": state.cluster().live_members().iter().map(|m| m.in_flight).sum::<u32>(),
            "max_concurrent": state.cluster().live_members().iter().map(|m| m.max_concurrent).sum::<u32>(),
        },
        "triggers": triggers,
        "feeds": feeds,
    });
    (code, Json(body))
}

/// Prometheus exposition rendered from serve's own recorder handle.
pub async fn metrics(State(state): State<ServerState>) -> Response {
    match state.render_metrics() {
        Some(body) => ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response(),
        // 503 (not 200) so a Prometheus scraper marks the target down rather
        // than silently recording a successful scrape with zero metrics. This
        // only fires if the recorder failed to install (e.g. a second server in
        // one process); in normal operation `render_metrics()` is `Some`.
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
            "# metrics recorder not installed in this process\n",
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::cluster::ClusterConfig;
    use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
    use crate::serve::history::RunHistory;
    use crate::serve::history::memory::MemoryHistory;
    use crate::serve::state::ServerState;
    use axum::response::IntoResponse;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn state(cluster_enabled: bool) -> ServerState {
        let mut cluster = ClusterConfig::disabled();
        cluster.enabled = cluster_enabled;
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            log_format: crate::cli::LogFormat::Text,
            auth: AuthMode::None,
            max_concurrent_runs: 4,
            max_queued_runs: 4,
            max_run_concurrency: 1024,
            run_log_level: None,
            http: Default::default(),
            callback_limits: Default::default(),
            refuse_trigger_loops: false,
            default_config_path: None,
            history: HistoryBackendSpec::Memory,
            cors_origins: vec![],
            body_limit_bytes: 1_048_576,
            shutdown_grace: Duration::from_secs(60),
            shutdown_inline_grace: Duration::from_secs(30),
            retain_terminal_runs: Duration::from_secs(60),
            idempotency_retention: Duration::from_secs(60),
            log_retention: std::time::Duration::from_secs(0),
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace: Duration::from_secs(60),
            preview: crate::serve::preview::PreviewConfig::default(),
            lease_ttl: Duration::from_secs(30),
            metrics_idle_timeout: None,
            probe_timeout: Duration::from_secs(10),
            env_file: None,
            no_env_file: false,
            log_level: "info".into(),
            ui_enabled: true,
            cluster,
            triggers_path: None,
            schedules: Default::default(),
            feeds: Default::default(),
            templates_sync_path: None,
            policy_path: None,
            policy_store: Default::default(),
            otel: None,
            callback_allow_hosts: Vec::new(),
            request_guard: Default::default(),
            require_approval: Vec::new(),
            approval_expiry: std::time::Duration::from_secs(86_400),
            vault: None,
            connect_providers_path: None,
            allow_subprocess_connectors: false,
            grafana_url: None,
            references: Default::default(),
        };
        let history = Arc::new(MemoryHistory::new(Duration::from_secs(60))) as Arc<dyn RunHistory>;
        ServerState::new(
            &cfg,
            None,
            CancellationToken::new(),
            history,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        )
    }

    #[tokio::test]
    async fn readyz_reports_cluster_membership() {
        let st = state(true);
        st.cluster().set_members(3);
        st.cluster()
            .set_live_members(vec![crate::serve::history::InstanceRecord {
                instance_id: "peer".into(),
                started_at: chrono::Utc::now(),
                last_heartbeat: chrono::Utc::now(),
                listen: Some("10.0.0.2:8080".into()),
                max_concurrent: 4,
                in_flight: 1,
                state_format: 1,
                pools: Some(vec!["private".into()]),
                capabilities: Some(vec!["policy_pin".into()]),
                clock_offset_ms: Some(12),
            }]);
        let resp = readyz(axum::extract::State(st.clone()))
            .await
            .into_response();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["cluster"]["enabled"], true);
        assert_eq!(v["cluster"]["instances"], 3);
        assert_eq!(v["cluster"]["pools"], serde_json::json!(["default"]));
        // #1190 SERVE-CORE-L3: the anonymous probe lists no member (instance
        // id, address, capabilities), only aggregates.
        assert!(v["cluster"].get("members").is_none(), "{v}");
        assert_eq!(v["cluster"]["in_flight"], 1);
        assert_eq!(v["cluster"]["max_concurrent"], 4);
        let listed =
            crate::serve::handlers::cluster_members::cluster_members(axum::extract::State(st))
                .await;
        let m = &listed.0["members"][0];
        assert_eq!(m["pools"], serde_json::json!(["private"]));
        assert_eq!(m["listen"], "10.0.0.2:8080");
        assert_eq!(m["capabilities"][0], "policy_pin");
        assert_eq!(m["clock_offset_ms"], 12);
        assert_eq!(listed.0["instances"], 3);
        assert_eq!(v["pending_finalize"], 0);
        assert_eq!(v["rollbacks_pending"], 0);
        assert!(v["policy_seed"].is_null());
        assert_eq!(v["status"], "ready");
        assert_eq!(v["history_ok"], true);
        assert_eq!(v["queue_ok"], true);
    }

    #[tokio::test]
    async fn readyz_is_not_ready_while_draining() {
        let st = state(false);
        st.set_draining();
        let resp = readyz(axum::extract::State(st)).await.into_response();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["draining"], true);
    }

    #[cfg(feature = "policy")]
    #[tokio::test]
    async fn readyz_is_not_ready_while_the_policy_seed_is_pending() {
        let st = state(false);
        st.set_policy_seed_pending(true);
        let resp = readyz(axum::extract::State(st.clone()))
            .await
            .into_response();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["policy_seed"], "pending");
        assert_eq!(v["status"], "not_ready");
        st.set_policy_seed_pending(false);
        let resp = readyz(axum::extract::State(st)).await.into_response();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn readyz_is_not_ready_while_the_history_is_unreachable() {
        let st = state(true);
        st.cluster().set_history_reachable(false);
        let resp = readyz(axum::extract::State(st.clone()))
            .await
            .into_response();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["history_ok"], false);
        assert_eq!(v["status"], "not_ready");

        st.cluster().set_history_reachable(true);
        let resp = readyz(axum::extract::State(st)).await.into_response();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn readyz_ok_single_instance() {
        let resp = readyz(axum::extract::State(state(false)))
            .await
            .into_response();
        assert_eq!(resp.status(), StatusCode::OK);
    }
}
