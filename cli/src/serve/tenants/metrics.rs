//! `faucet_serve_tenant_*`, `faucet_serve_connections` and
//! `faucet_serve_connect_flows_total` (#709). The `tenant` label is bounded by
//! the tenants an operator creates.

use crate::serve::state::ServerState;
use metrics::{counter, describe_counter, describe_gauge, gauge};

pub fn describe() {
    describe_counter!(
        "faucet_serve_tenant_runs_total",
        "Runs started for a tenant that finished, by tenant and outcome"
    );
    describe_counter!(
        "faucet_serve_tenant_limit_rejections_total",
        "Runs refused by a tenant limit, by tenant and limit"
    );
    describe_gauge!(
        "faucet_serve_connections",
        "Tenant connections by status (active / needs_reauth)"
    );
    describe_counter!(
        "faucet_serve_connect_flows_total",
        "Hosted OAuth connect flows, by provider and outcome"
    );
}

pub fn record_run(tenant: &str, outcome: &str) {
    counter!(
        "faucet_serve_tenant_runs_total",
        "tenant" => tenant.to_string(),
        "outcome" => outcome.to_string()
    )
    .increment(1);
}

pub fn record_limit_rejection(tenant: &str, limit: &'static str) {
    counter!(
        "faucet_serve_tenant_limit_rejections_total",
        "tenant" => tenant.to_string(),
        "limit" => limit
    )
    .increment(1);
}

pub fn record_connect_flow(provider: &str, outcome: &'static str) {
    counter!(
        "faucet_serve_connect_flows_total",
        "provider" => provider.to_string(),
        "outcome" => outcome
    )
    .increment(1);
}

/// Count connections by status across every tenant. Best-effort.
pub async fn refresh_connection_gauges(state: &ServerState) {
    let Ok((active, reauth)) = state.history().connection_status_counts().await else {
        return;
    };
    gauge!("faucet_serve_connections", "status" => "active").set(active as f64);
    gauge!("faucet_serve_connections", "status" => "needs_reauth").set(reauth as f64);
}

static GAUGE_REFRESHING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static GAUGE_DIRTY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Ask for the connection gauges to be recounted (#1190, SERVE-API-L16). The
/// caller is a connection write or a running pipeline's credential path, so it
/// never waits: at most one background recount runs, and a request made while
/// one runs makes it go round once more.
pub fn request_connection_gauge_refresh(state: &ServerState) {
    use std::sync::atomic::Ordering::SeqCst;
    GAUGE_DIRTY.store(true, SeqCst);
    if GAUGE_REFRESHING.swap(true, SeqCst) {
        return;
    }
    let state = state.clone();
    tokio::spawn(async move {
        loop {
            GAUGE_DIRTY.store(false, SeqCst);
            refresh_connection_gauges(&state).await;
            GAUGE_REFRESHING.store(false, SeqCst);
            if !GAUGE_DIRTY.load(SeqCst) || GAUGE_REFRESHING.swap(true, SeqCst) {
                break;
            }
        }
    });
}
