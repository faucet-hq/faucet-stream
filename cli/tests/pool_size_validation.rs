//! Every connector whose config declares a pool size (`max_connections`)
//! refuses `0` at config load. A behavioural check over the compiled registry:
//! the config is synthesized from the connector's own schema, `max_connections`
//! is set to `0`, and the registry's validation must refuse it naming the field.
//! (Replaces a scan of the crate sources for the text `validate_pool_size`,
//! which passed for a call that was never reached.)

use faucet_cli::auth_catalog::AuthCatalog;
use faucet_cli::registry;
use serde_json::{Value, json};

#[path = "support/synth.rs"]
mod synth;

/// Connection fields a connector needs before its pool size is even reached.
fn overlay(kind: &str) -> Option<Value> {
    match kind {
        "mssql" | "mssql-cdc" => Some(json!({ "connection_url": "mssql://u:p@localhost:1/db" })),
        "oracle" | "oracle-cdc" => {
            Some(json!({ "host": "localhost", "service_name": "x", "username": "u" }))
        }
        _ => None,
    }
}

fn probe(kind: &str, schema: &Value) -> Option<Value> {
    schema.pointer("/properties/max_connections")?;
    let mut cfg = synth::minimal_config_with(schema, overlay(kind));
    cfg["max_connections"] = json!(0);
    Some(cfg)
}

/// A refusal of the pool size, at config load or at construction (most pool
/// connectors check it first thing in `new()`, before any connection).
fn refused(result: Result<(), String>) -> bool {
    result.is_err_and(|e| e.contains("max_connections"))
}

#[tokio::test(flavor = "multi_thread")]
async fn every_compiled_connector_with_a_pool_refuses_a_pool_of_zero() {
    let auth = AuthCatalog::default();
    let mut checked = 0;
    let mut failures = Vec::new();
    for kind in registry::source_kinds() {
        let Ok(schema) = registry::source_schema(kind) else {
            continue;
        };
        let Some(cfg) = probe(kind, &schema) else {
            continue;
        };
        checked += 1;
        let at_load =
            registry::validate_source_config(kind, "probe", cfg.clone()).map_err(|e| e.to_string());
        let at_build = registry::build_source(kind, cfg, &auth, None)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string());
        if !refused(at_load.clone()) && !refused(at_build.clone()) {
            failures.push(format!(
                "source {kind}: load {at_load:?}, build {at_build:?}"
            ));
        }
    }
    for kind in registry::sink_kinds() {
        let Ok(schema) = registry::sink_schema(kind) else {
            continue;
        };
        let Some(cfg) = probe(kind, &schema) else {
            continue;
        };
        checked += 1;
        let at_load =
            registry::validate_sink_config(kind, "probe", cfg.clone()).map_err(|e| e.to_string());
        let at_build = registry::build_sink(kind, cfg, &auth)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string());
        if !refused(at_load.clone()) && !refused(at_build.clone()) {
            failures.push(format!("sink {kind}: load {at_load:?}, build {at_build:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    assert!(checked >= 1, "no compiled connector declares a pool size");
}
