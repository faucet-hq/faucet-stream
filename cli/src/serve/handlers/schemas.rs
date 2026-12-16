//! `GET /v1/schemas` (catalog) and `GET /v1/schemas/{kind}/{name}` (one JSON
//! Schema). Read-only; reuses the CLI's schema introspection so the catalog
//! always reflects the compiled connectors/transforms.

use crate::serve::error::ServeError;
use crate::serve::state::ServerState;
use axum::Json;
use axum::extract::{Path, State};
use serde::Serialize;
use serde_json::Value;

#[derive(Debug, Serialize)]
pub struct SchemaItem {
    pub name: String,
    pub description: String,
}

#[derive(Debug, Serialize)]
pub struct SchemasResponse {
    pub sources: Vec<SchemaItem>,
    pub sinks: Vec<SchemaItem>,
    pub transforms: Vec<SchemaItem>,
    pub state: Vec<String>,
    /// Config blocks a submitted pipeline can add beside its source, sink, and
    /// transforms; fetch each one's schema from `/v1/schemas/block/{name}`.
    pub blocks: Vec<crate::commands::schema::PipelineBlock>,
}

fn items(pairs: Vec<(&'static str, &'static str)>) -> Vec<SchemaItem> {
    pairs
        .into_iter()
        .map(|(name, description)| SchemaItem {
            name: name.to_string(),
            description: description.to_string(),
        })
        .collect()
}

/// `GET /v1/schemas` → catalog of compiled connectors/transforms + state kinds.
pub async fn list_schemas(State(_state): State<ServerState>) -> Json<SchemasResponse> {
    Json(SchemasResponse {
        sources: items(crate::registry::source_descriptions()),
        sinks: items(crate::registry::sink_descriptions()),
        transforms: items(crate::transforms::transform_descriptions()),
        state: crate::state::available_state_kinds()
            .into_iter()
            .map(String::from)
            .collect(),
        blocks: crate::commands::schema::pipeline_blocks(),
    })
}

/// `GET /v1/schemas/{kind}/{name}` → the JSON Schema for one connector,
/// transform, pipeline block, or state store's `config`
/// (`kind` = `source` | `sink` | `transform` | `block` | `state`).
/// Unknown kind or name → 404.
pub async fn get_schema(
    State(_state): State<ServerState>,
    Path((kind, name)): Path<(String, String)>,
) -> Result<Json<Value>, ServeError> {
    use crate::commands::schema::{SchemaTargetId, TargetClass, block_schema, target_schema};
    let class = match kind.as_str() {
        "source" => TargetClass::Source,
        "sink" => TargetClass::Sink,
        "transform" => TargetClass::Transform,
        "state" => TargetClass::State,
        "block" => return block_schema(&name).map(Json).ok_or(ServeError::NotFound),
        _ => return Err(ServeError::NotFound),
    };
    target_schema(&SchemaTargetId::new(class, name))
        .map(Json)
        .map_err(|_| ServeError::NotFound)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fetch(kind: &str, name: &str) -> Result<Value, ServeError> {
        let state = crate::serve::test_support::test_state();
        get_schema(State(state), Path((kind.to_string(), name.to_string())))
            .await
            .map(|Json(schema)| schema)
    }

    #[tokio::test]
    async fn one_schema_per_kind_and_name() {
        for (kind, name) in [
            #[cfg(feature = "source-postgres")]
            ("source", "postgres"),
            #[cfg(feature = "sink-stdout")]
            ("sink", "stdout"),
            #[cfg(feature = "transforms")]
            ("transform", "flatten"),
            ("state", "file"),
            ("state", "memory"),
            ("block", "state"),
            ("block", "dlq"),
            ("block", "schema"),
        ] {
            let schema = fetch(kind, name)
                .await
                .unwrap_or_else(|_| panic!("{kind}/{name}"));
            assert!(schema.is_object(), "{kind}/{name}");
        }
        let file = fetch("state", "file").await.unwrap();
        assert_eq!(file["required"], serde_json::json!(["path"]));
    }

    #[tokio::test]
    async fn an_unknown_kind_or_name_is_not_found() {
        for (kind, name) in [
            ("source", "definitely-not-a-source"),
            ("sink", "definitely-not-a-sink"),
            ("transform", "definitely-not-a-transform"),
            ("state", "definitely-not-a-store"),
            ("block", "triggers"),
            ("block", "definitely-not-a-block"),
            ("grammar", "secrets"),
            ("config", "config"),
        ] {
            assert!(
                matches!(fetch(kind, name).await, Err(ServeError::NotFound)),
                "{kind}/{name}"
            );
        }
    }
}
