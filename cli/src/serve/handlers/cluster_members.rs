//! `GET /v1/cluster` — the cluster's live members, for the console's Settings
//! page (#1190). `/readyz` is unauthenticated, so it reports only aggregates;
//! each member's instance id, listen address, pools, capabilities and clock
//! offset are read here, behind the bearer token.

use crate::serve::state::ServerState;
use axum::Json;
use axum::extract::State;
use serde_json::{Value, json};

/// `GET /v1/cluster` → 200. Requires `RunRead` (viewer); not offered to a
/// tenant-scoped principal (the members are the server's own infrastructure).
pub async fn cluster_members(State(state): State<ServerState>) -> Json<Value> {
    let cluster = state.cluster();
    Json(json!({
        "enabled": cluster.enabled(),
        "instances": cluster.members(),
        "pools": cluster.pools(),
        "members": cluster.live_members().iter().map(|m| json!({
            "instance_id": m.instance_id,
            "listen": m.listen,
            "pools": m.pools,
            "capabilities": m.capabilities,
            "clock_offset_ms": m.clock_offset_ms,
            "in_flight": m.in_flight,
            "max_concurrent": m.max_concurrent,
        })).collect::<Vec<_>>(),
    }))
}
