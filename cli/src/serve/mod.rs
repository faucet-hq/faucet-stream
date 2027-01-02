//! `faucet serve` — HTTP control plane (#127). Runs pipeline configs submitted
//! over HTTP, reusing `executor::run_expanded`. Feature-gated on `serve`;
//! structured like `cli/src/schedule/`. See
//! `docs/superpowers/specs/2026-05-30-faucet-serve-design.md`.

pub mod audit;
pub mod auth;
pub mod budget_ledger;
pub mod callback;
pub mod caller_limits;
pub mod changes;
pub mod cluster;
pub mod config;
pub mod error;
#[cfg(feature = "feeds")]
pub mod feeds;
pub mod guard;
pub mod handlers;
pub mod history;
pub mod host_identity;
pub mod idempotency;
pub mod listen;
pub mod listen_loop;
pub mod load;
pub mod log_export;
pub mod logs;
#[cfg(feature = "mcp")]
pub mod mcp_route;
pub mod metrics;
pub mod observability;
#[cfg(feature = "policy")]
pub mod policies;
pub mod pools;
pub mod preview;
pub mod rbac;
pub mod read_cache;
pub mod references;
pub mod registry;
pub mod rollback_intents;
pub mod runner;
#[cfg(all(feature = "schedule", feature = "templates"))]
pub mod schedules;
pub mod sealed;
pub mod server;
pub mod state;
#[cfg(feature = "tenants")]
pub mod tenants;
#[cfg(test)]
pub mod test_support;
#[cfg(feature = "triggers")]
pub mod triggers;
#[cfg(feature = "serve-ui")]
pub mod ui_assets;
#[cfg(feature = "encryption")]
pub mod vault;

pub use config::ServeConfig;

use crate::error::CliResult;

/// MCP endpoint settings for `faucet serve --mcp` (#420). Threaded to
/// [`server::build_router`] so the `/mcp` route mounts only on opt-in. Kept
/// separate from [`ServeConfig`] so the many `ServeConfig` test builders are
/// untouched. `Default` = disabled.
#[derive(Debug, Clone, Default)]
pub struct McpServeSettings {
    /// Mount the `/mcp` route.
    pub enabled: bool,
    /// Expose the mutating MCP tools (still gated by the caller's RBAC scope).
    pub allow_mutations: bool,
}

/// Boot the HTTP control plane and serve until SIGTERM/SIGINT. PostgreSQL
/// connections take their settings from their configuration alone from here
/// on (no `PG*` environment variables or password file).
pub async fn run_server(config: ServeConfig, mcp: McpServeSettings) -> CliResult<()> {
    faucet_core::libpq::set_config_only(true);
    server::serve(config, mcp).await
}

/// An opaque, stable stand-in for a name on the anonymous `/readyz`: the
/// first 12 hex digits of its SHA-256. It lets an operator tell two entries
/// apart across polls without the endpoint disclosing tenant, feed, delivery
/// or trigger names (the named lists are behind the token).
pub fn opaque_id(name: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(name.as_bytes())
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod opaque_id_tests {
    use super::opaque_id;

    #[test]
    fn an_opaque_id_is_stable_short_and_not_the_name() {
        let a = opaque_id("acme/orders/lake");
        assert_eq!(a, opaque_id("acme/orders/lake"));
        assert_eq!(a.len(), 12);
        assert!(!a.contains("acme"));
        assert_ne!(a, opaque_id("acme/orders/other"));
    }
}
