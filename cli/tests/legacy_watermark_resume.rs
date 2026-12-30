//! R321 wiring: `sink_destination_static` flows from `expand` through
//! `Pipeline::with_destination_static`, and a resume from a watermark an earlier
//! release stored under the bare scope behaves as designed on a real sqlite sink
//! (adopted at state + 1 for a static destination, refused for a destination
//! with run-time tokens or when further ahead, nothing to do without one).
#![cfg(all(feature = "source-csv", feature = "sink-sqlite"))]
#![allow(deprecated)] // drives the 1.x watermark hooks directly (RFC 0014)

use async_trait::async_trait;
use faucet_cli::config::PipelineConfig;
use faucet_cli::expand::expand;
use faucet_cli::registry;
use faucet_core::idempotency::{
    COMMIT_TOKEN_SCOPE_COL, COMMIT_TOKEN_TABLE, COMMIT_TOKEN_TOKEN_COL, format_token, wrap_state,
};
use faucet_core::state::{MemoryStateStore, StateStore};
use faucet_core::{DeliveryMode, FaucetError, Pipeline, Sink, Source};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

/// A source that replays deterministically from a bookmark, so the run takes the
/// atomic-watermark mechanism.
struct Replayable;

#[async_trait]
impl Source for Replayable {
    async fn fetch_with_context(
        &self,
        _c: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(vec![json!({"id": 1})])
    }
    async fn fetch_with_context_incremental(
        &self,
        _c: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        Ok((vec![json!({"id": 1})], Some(json!("after"))))
    }
    fn state_key(&self) -> Option<String> {
        Some("resume::key".to_string())
    }
    fn supports_exactly_once(&self) -> bool {
        true
    }
}

fn config(db: &Path, table: &str) -> PipelineConfig {
    let text = format!(
        "version: 1\nname: resume\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink:\n    type: sqlite\n    config:\n      database_url: sqlite://{db}?mode=rwc\n      table_name: {table}\n      column_mapping: {{ json: {{ column: data }} }}\n",
        db = db.display()
    );
    PipelineConfig::from_text(&text, Path::new("resume.yaml")).unwrap()
}

async fn seed_legacy(db: &Path, token: &str) {
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}?mode=rwc", db.display()))
        .await
        .unwrap();
    sqlx::query(&format!(
        "INSERT OR REPLACE INTO {COMMIT_TOKEN_TABLE} ({COMMIT_TOKEN_SCOPE_COL}, {COMMIT_TOKEN_TOKEN_COL}) VALUES ('resume::key', '{token}')"
    ))
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
}

async fn run(
    cfg: &PipelineConfig,
    db: &Path,
    legacy_seq: Option<u64>,
    state_seq: u64,
) -> (bool, Result<(), FaucetError>, Option<String>) {
    let node = expand(cfg).unwrap().remove(0);
    let flag = node.sink_destination_static;
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}?mode=rwc", db.display()))
        .await
        .unwrap();
    sqlx::query("CREATE TABLE IF NOT EXISTS events (data TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let sink: Box<dyn Sink> =
        registry::build_sink(&node.sink.kind, node.sink.config.clone(), &HashMap::new())
            .await
            .unwrap();
    // Creates the watermark table before it is seeded.
    sink.last_committed_token("warm").await.unwrap();
    if let Some(seq) = legacy_seq {
        seed_legacy(db, &format_token(seq)).await;
    }
    let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
    store
        .put(
            "resume::key",
            &wrap_state(Some(&json!("state-pos")), state_seq),
        )
        .await
        .unwrap();
    let result = Pipeline::new(&Replayable, sink.as_ref())
        .with_state_store(store)
        .with_delivery(DeliveryMode::ExactlyOnce)
        .with_destination_static(flag)
        .run()
        .await
        .map(|_| ());
    let qualified = sink.last_committed_token("resume::key").await.unwrap();
    (flag, result, qualified)
}

#[tokio::test]
async fn expand_marks_a_constant_destination_static_and_a_token_one_not() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a.db");
    assert!(expand(&config(&db, "events")).unwrap()[0].sink_destination_static);
    assert!(!expand(&config(&db, "events_${now.date}")).unwrap()[0].sink_destination_static);
}

#[tokio::test]
async fn a_legacy_watermark_one_page_ahead_is_adopted_for_a_static_destination() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    let (flag, result, qualified) = run(&config(&db, "events"), &db, Some(5), 4).await;
    assert!(flag);
    result.expect("the crash-window watermark is adopted, not refused");
    // Adopted at 5: that page was already committed in the crash window, so the
    // run skips its own page 5 instead of writing it twice and the watermark
    // stays at 5 (the old expectation of 6 asserted a duplicate write).
    let q = qualified.expect("qualified watermark");
    assert_eq!(faucet_core::idempotency::parse_token(&q), Some(5));
}

#[tokio::test]
async fn a_legacy_watermark_further_ahead_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("f.db");
    let (_, result, qualified) = run(&config(&db, "events"), &db, Some(9), 4).await;
    assert!(matches!(result, Err(FaucetError::State(_))), "{result:?}");
    assert_eq!(qualified, None, "nothing was adopted");
}

#[tokio::test]
async fn a_legacy_watermark_is_refused_when_the_destination_has_run_time_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("d.db");
    // `${now.date}` stays a token in the resolved sink config: not static.
    let cfg = config(&db, "events");
    let mut node = expand(&cfg).unwrap().remove(0);
    node.sink_destination_static = false;
    let sink = registry::build_sink(&node.sink.kind, node.sink.config.clone(), &HashMap::new())
        .await
        .unwrap();
    sink.last_committed_token("warm").await.unwrap();
    seed_legacy(&db, &format_token(5)).await;
    let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
    store
        .put("resume::key", &wrap_state(Some(&json!("state-pos")), 4))
        .await
        .unwrap();
    let err = Pipeline::new(&Replayable, sink.as_ref())
        .with_state_store(store)
        .with_delivery(DeliveryMode::ExactlyOnce)
        .with_destination_static(node.sink_destination_static)
        .run()
        .await
        .map(|_| ())
        .unwrap_err();
    assert!(
        matches!(err, FaucetError::State(ref m) if m.contains("not static")),
        "{err}"
    );
}

#[tokio::test]
async fn without_a_legacy_row_only_the_qualified_key_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("n.db");
    let (_, result, qualified) = run(&config(&db, "events"), &db, None, 0).await;
    result.expect("a fresh run");
    let q = qualified.expect("qualified watermark");
    assert_eq!(faucet_core::idempotency::parse_token(&q), Some(1));
}
