//! The `faucet serve` route inventory for the current feature set, shared by
//! `serve_openapi` (spec ↔ router) and `serve_rbac` (every route classified),
//! so the two can never disagree about which routes exist.
#![allow(dead_code)]

use std::collections::BTreeSet;

/// Base (METHOD, path-template) set — always-present routes in `serve::server::build_router`.
const ROUTES_BASE: &[(&str, &str)] = &[
    ("POST", "/v1/runs"),
    ("GET", "/v1/runs"),
    ("GET", "/v1/runs/{id}"),
    ("DELETE", "/v1/runs/{id}"),
    ("POST", "/v1/runs/{id}/cancel"),
    ("POST", "/v1/runs/{id}/rollback"),
    ("GET", "/v1/runs/{id}/logs"),
    ("GET", "/v1/runs/{id}/config"),
    ("GET", "/v1/overview"),
    ("GET", "/v1/nav/counts"),
    ("GET", "/v1/cluster"),
    ("GET", "/v1/schemas"),
    ("GET", "/v1/schemas/{kind}/{name}"),
    ("POST", "/v1/doctor"),
    ("POST", "/v1/backfill"),
    ("POST", "/v1/verify"),
    ("POST", "/v1/plan"),
    ("POST", "/v1/dlq/inspect"),
    ("POST", "/v1/dlq/replay"),
    ("POST", "/v1/dlq/discard"),
    ("GET", "/v1/audit"),
    ("GET", "/v1/audit/{id}"),
    ("POST", "/v1/reload"),
    ("GET", "/v1/whoami"),
    // Pipeline health + durable state (#732, #735).
    ("GET", "/v1/status"),
    ("POST", "/v1/status"),
    // Multi-table mirror status (#731).
    ("GET", "/v1/mirror/{name}"),
    ("POST", "/v1/mirror/{name}"),
    ("GET", "/v1/state/{pipeline}/{row}"),
    ("PUT", "/v1/state/{pipeline}/{row}"),
    ("DELETE", "/v1/state/{pipeline}/{row}"),
    // Change requests (#703).
    ("POST", "/v1/changes"),
    ("GET", "/v1/changes"),
    ("GET", "/v1/changes/counts"),
    ("GET", "/v1/changes/{id}"),
    ("POST", "/v1/changes/{id}/approve"),
    ("POST", "/v1/changes/{id}/reject"),
    ("GET", "/healthz"),
    ("GET", "/readyz"),
    ("GET", "/metrics"),
];

/// Routes that are only registered when the `triggers` feature is compiled in.
#[cfg(feature = "triggers")]
const ROUTES_TRIGGERS: &[(&str, &str)] = &[
    ("GET", "/v1/triggers"),
    ("POST", "/v1/triggers/{name}"),
    ("PUT", "/v1/triggers/{name}"),
];

/// Routes that are only registered when the `catalog` feature is compiled in.
#[cfg(feature = "catalog")]
const ROUTES_CATALOG: &[(&str, &str)] = &[
    ("GET", "/v1/catalog/datasets"),
    ("GET", "/v1/catalog/datasets/{id}"),
    ("POST", "/v1/catalog/datasets/{id}/consumers"),
    ("GET", "/v1/catalog/lineage"),
    // Cost & usage accounting (#704).
    ("GET", "/v1/usage"),
    // Local sink output retention (#587).
    ("GET", "/v1/local-outputs"),
    ("DELETE", "/v1/local-outputs/{id}"),
    ("POST", "/v1/local-outputs/cleanup"),
    // Dataset preview of a tracked local output (#586). Always routed; the
    // `--preview-local-outputs` opt-in is enforced inside the handler (a
    // disabled server answers 403, never a bare 404), which is also what keeps
    // this probe meaningful.
    ("GET", "/v1/local-outputs/{id}/preview"),
];

/// Routes that are only registered when the `templates` feature is compiled in.
#[cfg(feature = "templates")]
const ROUTES_TEMPLATES: &[(&str, &str)] = &[
    ("POST", "/v1/templates"),
    ("GET", "/v1/templates"),
    ("GET", "/v1/templates/matrix"),
    ("GET", "/v1/templates/{id}"),
    ("DELETE", "/v1/templates/{id}"),
    ("POST", "/v1/templates/{id}/runs"),
    ("GET", "/v1/templates/{id}/runs"),
    ("GET", "/v1/templates/{id}/rows"),
    ("POST", "/v1/templates/{id}/tags"),
    ("POST", "/v1/templates/{id}/launch"),
    ("POST", "/v1/templates/{id}/rollback"),
    ("POST", "/v1/templates/{id}/deprecate"),
    ("POST", "/v1/templates/{id}/versions/{version}/deprecate"),
    ("POST", "/v1/templates/{id}/versions/{version}/test"),
    ("GET", "/v1/templates/{id}/versions/{version}/tests"),
];

#[cfg(feature = "templates-sync")]
const ROUTES_TEMPLATES_SYNC: &[(&str, &str)] = &[
    ("POST", "/v1/templates/sync"),
    ("POST", "/v1/templates/{id}/publish"),
];

#[cfg(feature = "tenants")]
const ROUTES_TENANTS: &[(&str, &str)] = &[
    ("GET", "/v1/tenants"),
    ("POST", "/v1/tenants"),
    ("GET", "/v1/tenants/{tenant}"),
    ("PATCH", "/v1/tenants/{tenant}"),
    ("DELETE", "/v1/tenants/{tenant}"),
    ("GET", "/v1/tenants/{tenant}/connections"),
    ("POST", "/v1/tenants/{tenant}/connections"),
    ("GET", "/v1/tenants/{tenant}/connections/{name}"),
    ("PUT", "/v1/tenants/{tenant}/connections/{name}"),
    ("DELETE", "/v1/tenants/{tenant}/connections/{name}"),
    ("POST", "/v1/tenants/{tenant}/connect/{provider}"),
    ("POST", "/v1/tenants/{tenant}/runs"),
    ("POST", "/v1/tenants/{tenant}/templates/{id}/runs"),
    ("POST", "/v1/templates/{id}/fanout"),
    ("GET", "/v1/connect/providers"),
    ("GET", "/v1/connect/callback"),
];

/// Feeds (#1034). The two `events` POSTs are the ingest routes, which
/// authenticate themselves.
#[cfg(feature = "feeds")]
const ROUTES_FEEDS: &[(&str, &str)] = &[
    ("GET", "/v1/feeds"),
    ("POST", "/v1/feeds"),
    ("GET", "/v1/feeds/{name}"),
    ("PUT", "/v1/feeds/{name}"),
    ("DELETE", "/v1/feeds/{name}"),
    ("POST", "/v1/feeds/{name}/deliveries"),
    ("PUT", "/v1/feeds/{name}/deliveries/{delivery}"),
    ("DELETE", "/v1/feeds/{name}/deliveries/{delivery}"),
    ("POST", "/v1/feeds/{name}/deliveries/{delivery}/pause"),
    ("POST", "/v1/feeds/{name}/deliveries/{delivery}/resume"),
    ("POST", "/v1/feeds/{name}/deliveries/{delivery}/deliver-now"),
    ("POST", "/v1/feeds/{name}/deliveries/{delivery}/replay"),
    ("POST", "/v1/feeds/{name}/deliveries/{delivery}/skip"),
    ("POST", "/v1/feeds/{name}/deliveries/{delivery}/recover"),
    ("POST", "/v1/feeds/{name}/adopt-store"),
    ("GET", "/v1/feeds/{name}/tokens"),
    ("POST", "/v1/feeds/{name}/tokens"),
    ("DELETE", "/v1/feeds/{name}/tokens/{id}"),
    ("GET", "/v1/feeds/{name}/events"),
    ("POST", "/v1/feeds/{name}/events"),
    ("GET", "/v1/feeds/{name}/events/{seq}"),
    ("GET", "/v1/feeds/{name}/refusals"),
    ("POST", "/v1/tenants/{tenant}/feeds/{name}/events"),
];

/// Schedules (#1044). Without the features only `GET /v1/schedules` is
/// wired, answering `available: false`.
#[cfg(all(feature = "schedule", feature = "templates"))]
const ROUTES_SCHEDULES: &[(&str, &str)] = &[
    ("GET", "/v1/schedules"),
    ("POST", "/v1/schedules"),
    ("POST", "/v1/schedules/preview"),
    ("GET", "/v1/schedules/{name}"),
    ("PUT", "/v1/schedules/{name}"),
    ("DELETE", "/v1/schedules/{name}"),
    ("POST", "/v1/schedules/{name}/pause"),
    ("POST", "/v1/schedules/{name}/resume"),
    ("POST", "/v1/schedules/{name}/run"),
];

/// The data-flow policy in the console (#1043).
#[cfg(feature = "policy")]
const ROUTES_POLICY: &[(&str, &str)] = &[
    ("GET", "/v1/policy"),
    ("POST", "/v1/policy"),
    ("GET", "/v1/policy/versions"),
    ("GET", "/v1/policy/refusals"),
    ("POST", "/v1/policy/check"),
    ("POST", "/v1/policy/preview"),
    ("POST", "/v1/policy/rollback"),
];

/// Tenant policies (#1043): `policy` and `tenants` both compiled.
#[cfg(all(feature = "policy", feature = "tenants"))]
const ROUTES_TENANT_POLICY: &[(&str, &str)] = &[
    ("GET", "/v1/tenants/{tenant}/policy"),
    ("POST", "/v1/tenants/{tenant}/policy"),
    ("POST", "/v1/tenants/{tenant}/policy/preview"),
    ("POST", "/v1/tenants/{tenant}/policy/rollback"),
];

#[cfg(feature = "mcp")]
const ROUTES_MCP: &[(&str, &str)] = &[("POST", "/mcp")];

/// Returns the full canonical route set for the current feature configuration.
pub fn canonical_routes() -> BTreeSet<(String, String)> {
    #[allow(unused_mut)]
    let mut set: BTreeSet<(String, String)> = ROUTES_BASE
        .iter()
        .map(|(m, p)| (m.to_string(), p.to_string()))
        .collect();
    #[cfg(feature = "triggers")]
    for (m, p) in ROUTES_TRIGGERS {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(feature = "catalog")]
    for (m, p) in ROUTES_CATALOG {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(feature = "templates")]
    for (m, p) in ROUTES_TEMPLATES {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(feature = "templates-sync")]
    for (m, p) in ROUTES_TEMPLATES_SYNC {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(feature = "tenants")]
    for (m, p) in ROUTES_TENANTS {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(all(feature = "schedule", feature = "templates"))]
    for (m, p) in ROUTES_SCHEDULES {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(feature = "feeds")]
    for (m, p) in ROUTES_FEEDS {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(feature = "policy")]
    for (m, p) in ROUTES_POLICY {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(all(feature = "policy", feature = "tenants"))]
    for (m, p) in ROUTES_TENANT_POLICY {
        set.insert((m.to_string(), p.to_string()));
    }
    #[cfg(feature = "mcp")]
    for (m, p) in ROUTES_MCP {
        set.insert((m.to_string(), p.to_string()));
    }
    set
}

/// The authenticated routes: everything under `/v1` plus `/mcp`, without the
/// public OAuth callback (it sits outside the auth layer).
pub fn authenticated_routes() -> Vec<(&'static str, &'static str)> {
    let mut all: Vec<(&'static str, &'static str)> = ROUTES_BASE.to_vec();
    #[cfg(feature = "triggers")]
    all.extend_from_slice(ROUTES_TRIGGERS);
    #[cfg(feature = "catalog")]
    all.extend_from_slice(ROUTES_CATALOG);
    #[cfg(feature = "templates")]
    all.extend_from_slice(ROUTES_TEMPLATES);
    #[cfg(feature = "templates-sync")]
    all.extend_from_slice(ROUTES_TEMPLATES_SYNC);
    #[cfg(feature = "tenants")]
    all.extend_from_slice(ROUTES_TENANTS);
    #[cfg(all(feature = "schedule", feature = "templates"))]
    all.extend_from_slice(ROUTES_SCHEDULES);
    #[cfg(feature = "feeds")]
    all.extend_from_slice(ROUTES_FEEDS);
    #[cfg(feature = "policy")]
    all.extend_from_slice(ROUTES_POLICY);
    #[cfg(all(feature = "policy", feature = "tenants"))]
    all.extend_from_slice(ROUTES_TENANT_POLICY);
    #[cfg(feature = "mcp")]
    all.extend_from_slice(ROUTES_MCP);
    all.into_iter()
        .filter(|(m, p)| {
            let ingest = *m == "POST" && p.ends_with("/feeds/{name}/events");
            (p.starts_with("/v1/") || *p == "/mcp") && *p != "/v1/connect/callback" && !ingest
        })
        .collect()
}
