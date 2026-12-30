#![cfg(all(
    feature = "catalog",
    feature = "serve-history-sqlite",
    feature = "source-csv",
    feature = "sink-jsonl"
))]
//! #1168 (R231 review, M1): impact analysis never reports "no impact" over a
//! lineage slice it could not fully read. An undecodable edge is counted by the
//! store and left out of the walk; the analysis must say so and raise the
//! severity to at least unknown instead of dropping the downstream silently.

use chrono::Utc;
use faucet_cli::impact::{ImpactInputs, Severity, analyze};
use faucet_cli::serve::history::RunHistory;
use faucet_cli::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};
use faucet_cli::serve::history::sqlite::SqliteHistory;
use serde_json::{Value, json};
use sqlx::Connection as _;
use std::time::Duration;

fn schema(cols: &[&str]) -> Value {
    let props: serde_json::Map<String, Value> = cols
        .iter()
        .map(|c| (c.to_string(), json!({ "type": "string" })))
        .collect();
    json!({ "type": "object", "properties": props })
}

fn update(pipeline: &str, src: &str, dst: &str) -> CatalogUpdate {
    let obs = |uri: &str, role| DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema: Some(schema(&["id", "email"])),
        records: 2,
    };
    CatalogUpdate {
        run_id: format!("run-{pipeline}"),
        pipeline: pipeline.into(),
        row: "row-0".into(),
        recorded_at: Utc::now(),
        sources: vec![obs(src, DatasetRole::Source)],
        sink: obs(dst, DatasetRole::Sink),
        column_lineage: Some(json!({ "fields": { "id": ["id"], "email": ["email"] } })),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_downstream_edge_raises_the_severity_and_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("impact.db");
    let store = SqliteHistory::connect(
        &format!("sqlite:{}", db.display()),
        Duration::from_secs(3600),
        Duration::from_secs(30),
        "impact-test".into(),
    )
    .await
    .unwrap();
    store
        .catalog_record(&update("a", "file:///in.csv", "file:///a.jsonl"))
        .await
        .unwrap();
    store
        .catalog_record(&update("b", "file:///a.jsonl", "file:///b.jsonl"))
        .await
        .unwrap();
    let cfg = faucet_cli::config::PipelineConfig::from_text(
        "version: 1\nname: a\npipeline:\n  source: { type: csv, config: { path: ./in.csv } }\n  sink: { type: jsonl, config: { path: ./a.jsonl } }\n",
        std::path::Path::new("a.yaml"),
    )
    .unwrap();
    let node = faucet_cli::expand::expand(&cfg).unwrap().remove(0);
    // Planned: the additive change only (a new column), so nothing downstream
    // is affected when every edge is readable.
    let planned = schema(&["id", "email", "country"]);
    let run = || {
        analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &node,
                planned_schema: Some(&planned),
                depth: 5,
            },
        )
    };
    let clean = run().await.unwrap();
    assert_eq!(clean.severity, Severity::Additive, "{clean:?}");
    assert!(clean.notes.iter().all(|n| !n.contains("could not be read")));

    // Damage the downstream edge (a -> b): its body no longer decodes.
    let mut conn = sqlx::SqliteConnection::connect(&format!("sqlite:{}", db.display()))
        .await
        .unwrap();
    let hit = sqlx::query(
        "UPDATE faucet_catalog_edges SET body = '{not json' WHERE body LIKE '%b.jsonl%'",
    )
    .execute(&mut conn)
    .await
    .unwrap()
    .rows_affected();
    assert!(hit >= 1);
    let damaged = run().await.unwrap();
    assert!(
        damaged.severity >= Severity::Unknown,
        "an unreadable slice is never 'no impact': {damaged:?}"
    );
    assert!(
        damaged
            .notes
            .iter()
            .any(|n| n.contains("could not be read")),
        "{:?}",
        damaged.notes
    );
}
