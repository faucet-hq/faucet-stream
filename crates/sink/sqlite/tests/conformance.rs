//! Runs the reusable `faucet-conformance` battery against the real SQLite sink,
//! configured for keyed upsert — the load-bearing proof that the battery's
//! effectively-once check (check 4) exercises a genuine idempotent sink, not
//! just a double.
//!
//! - check 1 `assert_config_schema_valid`
//! - check 4 `assert_idempotent_replay` — the atomic-watermark path
//!   (`write_batch_idempotent` + `last_committed_token`) leaves no duplicates.
//! - check 5 `assert_capabilities_truthful` — the advertised idempotent /
//!   upsert / schema-evolution capabilities all hold.
//!
//! Runs against a tempfile SQLite database — no Docker required.

use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_sqlite::{SqliteColumnMapping, SqliteSink, SqliteSinkConfig};
use sqlx::Row;
use sqlx::sqlite::SqlitePoolOptions;
use tempfile::TempDir;

/// A fresh temp database with a keyed table `t(id PK, v)` and an upsert-mode
/// SQLite sink pointed at it.
async fn fresh_sink() -> (TempDir, String, SqliteSink) {
    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect");
    sqlx::query("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .execute(&pool)
        .await
        .expect("create table");
    pool.close().await;

    let cfg = SqliteSinkConfig {
        allow_suppressed_inserts: false,
        database_url: url.clone(),
        table_name: "t".to_string(),
        column_mapping: SqliteColumnMapping::AutoMap,
        batch_size: 1000,
        max_connections: 1,
        create_table: true,
        busy_timeout_secs: 60,
        write: WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".to_string()],
            delete_marker: Some(DeleteMarker {
                field: "__op".to_string(),
                values: vec!["d".to_string()],
            }),
            rollback: None,
        },
    };
    let sink = SqliteSink::new(cfg).await.expect("sink");
    faucet_conformance::assert_batch_atomicity_declared(&sink);
    (dir, url, sink)
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_call_deadline() {
    // A file another connection holds an exclusive lock on stands in for a
    // hung backend (#880): the write waits on the lock (busy_timeout 60 s).
    let (_dir, url, first) = fresh_sink().await;
    let second = SqliteSink::new(SqliteSinkConfig {
        allow_suppressed_inserts: false,
        database_url: url.clone(),
        table_name: "t".to_string(),
        column_mapping: SqliteColumnMapping::AutoMap,
        batch_size: 1000,
        max_connections: 1,
        create_table: true,
        busy_timeout_secs: 60,
        write: WriteSpec::default(),
    })
    .await
    .expect("sink");
    let mut lock = <sqlx::SqliteConnection as sqlx::Connection>::connect(&url)
        .await
        .expect("lock connection");
    sqlx::Executor::execute(&mut lock, "BEGIN EXCLUSIVE")
        .await
        .expect("lock");
    let built = std::sync::Mutex::new(vec![first, second]);
    faucet_conformance::calls::assert_sink_call_deadline(
        || built.lock().unwrap().pop().unwrap(),
        &[serde_json::json!({"id": 1, "v": "a"})],
    )
    .await;
}

async fn count_rows(url: &str) -> usize {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let row = sqlx::query("SELECT COUNT(*) AS n FROM t")
        .fetch_one(&pool)
        .await
        .expect("count");
    let n: i64 = row.get("n");
    pool.close().await;
    n as usize
}

/// Empty the data table so a following check starts from a known-clean state.
async fn reset_rows(url: &str) {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    sqlx::query("DELETE FROM t")
        .execute(&pool)
        .await
        .expect("reset rows");
    pool.close().await;
}

#[tokio::test]
async fn conformance_config_schema_valid() {
    let (_dir, _url, sink) = fresh_sink().await;
    faucet_conformance::assert_config_schema_valid_value(
        &sink.config_schema(),
        sink.connector_name(),
    );
}

#[tokio::test]
async fn conformance_idempotent_replay() {
    let (_dir, url, sink) = fresh_sink().await;
    // Check 10: connector_name is non-empty.
    faucet_conformance::assert_connector_name_nonempty_value(
        sink.connector_name(),
        sink.connector_name(),
    );
    assert_eq!(sink.connector_name(), "sqlite");
    faucet_conformance::assert_idempotent_replay(&sink, || {
        let url = url.clone();
        async move { count_rows(&url).await }
    })
    .await;
    // Check 8: schema evolution is effective (add-column surfaces in a fresh
    // current_schema()). Independent of row state, so it can follow the replay.
    faucet_conformance::assert_schema_evolution_effective(&sink).await;
}

#[tokio::test]
async fn conformance_capabilities_truthful() {
    let (_dir, url, sink) = fresh_sink().await;
    // Check 11: the sink's preflight check() returns Ok(report) with well-formed
    // probes (non-mutating).
    faucet_conformance::assert_sink_preflight_check_wellformed(
        &sink,
        &faucet_core::check::CheckContext::default(),
    )
    .await;
    faucet_conformance::assert_capabilities_truthful(&sink, || {
        let url = url.clone();
        async move { count_rows(&url).await }
    })
    .await;
    // Check 7: write modes are truthful (upsert converges, delete removes,
    // missing/null keys are reported failed). Needs a clean table because the
    // capabilities check above wrote rows.
    reset_rows(&url).await;
    let url = url.as_str();
    faucet_conformance::assert_write_modes_with_readback(
        &sink,
        || async { count_rows(url).await },
        |id| async move {
            let pool = sqlx::SqlitePool::connect(url).await.expect("readback pool");
            sqlx::query_scalar::<_, String>("SELECT v FROM t WHERE id = ?")
                .bind(id)
                .fetch_optional(&pool)
                .await
                .expect("readback")
        },
    )
    .await;
}

/// The capabilities the sink declares beyond its descriptor (#878): truthful
/// per-row outcomes, a replay-safe keyed write, atomic batches and the
/// overwrite lifecycle.
#[tokio::test]
async fn conformance_declared_capabilities() {
    let (_dir, url, sink) = fresh_sink().await;
    let count = || {
        let url = url.clone();
        async move { count_rows(&url).await }
    };
    faucet_conformance::assert_partial_outcomes_truthful(&sink, count).await;
    faucet_conformance::assert_reported_rows_truthful(&sink, count).await;
    faucet_conformance::assert_replay_safe(&sink, count).await;
    faucet_conformance::assert_batch_atomicity_truthful(
        &sink,
        count,
        &[
            serde_json::json!({"id": 951, "v": "kept only if the batch is torn"}),
            serde_json::json!({"v": "no key"}),
        ],
    )
    .await;

    let overwrite = SqliteSink::new(SqliteSinkConfig {
        allow_suppressed_inserts: false,
        database_url: url.clone(),
        table_name: "t".to_string(),
        column_mapping: SqliteColumnMapping::AutoMap,
        batch_size: 1000,
        max_connections: 1,
        create_table: true,
        busy_timeout_secs: 60,
        write: WriteSpec {
            write_mode: WriteMode::Overwrite,
            ..WriteSpec::default()
        },
    })
    .await
    .expect("overwrite sink");
    faucet_conformance::assert_overwrite_lifecycle(&overwrite, count).await;
}

#[tokio::test]
async fn descriptor_matches_the_built_sink() {
    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("d.db").display());
    for v in [
        serde_json::json!({"database_url": url, "table_name": "t", "column_mapping": {"json": {"column": "d"}}}),
        serde_json::json!({"database_url": url, "table_name": "t", "column_mapping": "auto_map"}),
        serde_json::json!({
            "database_url": url, "table_name": "t", "column_mapping": "auto_map",
            "write_mode": "upsert", "key": ["id"]
        }),
        serde_json::json!({"database_url": url, "table_name": "t", "column_mapping": "auto_map", "write_mode": "overwrite"}),
    ] {
        let cfg: SqliteSinkConfig = serde_json::from_value(v.clone()).unwrap();
        let built = SqliteSink::new(cfg).await.expect("sink");
        faucet_conformance::assert_descriptor_matches_sink(
            &faucet_sink_sqlite::DESCRIPTOR,
            "sqlite",
            &v,
            &built,
        );
    }
}

/// RFC 0014: the sink runs on the SQL family driver, so its capabilities follow
/// the driver's primitives and its four write paths agree — for the keyed
/// mode and for a JSON-column append, where cleanup and rollback are off.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_driver_declarations_and_row_paths() {
    let (_dir, _url, sink) = fresh_sink().await;
    faucet_conformance::assert_driver_declarations_truthful(&sink).await;
    faucet_conformance::assert_driver_row_paths_agree(&sink).await;

    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("j.db").display());
    let json = SqliteSink::new(SqliteSinkConfig::new(url, "j"))
        .await
        .expect("sink");
    assert!(!json.supports_cleanup() && !json.supports_rollback());
    faucet_conformance::assert_driver_declarations_truthful(&json).await;
    faucet_conformance::assert_driver_row_paths_agree(&json).await;
}

/// A temp database holding `create`, and the ids its table `name` holds.
async fn table_with(create: &str) -> (TempDir, String) {
    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("c.db").display());
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect");
    sqlx::query(create).execute(&pool).await.expect("create");
    pool.close().await;
    (dir, url)
}

async fn ids_in(url: String, table: &'static str) -> Vec<i64> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect");
    let rows = sqlx::query(&format!("SELECT id FROM {table} ORDER BY id"))
        .fetch_all(&pool)
        .await
        .expect("select");
    pool.close().await;
    rows.iter().map(|r| r.get::<i64, _>("id")).collect()
}

/// Check 23: scoped cleanup deletes only the unwritten rows of its scope.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_cleanup_scoped() {
    let (_dir, url) =
        table_with("CREATE TABLE c (id INTEGER PRIMARY KEY, tenant TEXT, v TEXT)").await;
    let mut cfg = SqliteSinkConfig::new(&url, "c").column_mapping(SqliteColumnMapping::AutoMap);
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    };
    let sink = SqliteSink::new(cfg).await.expect("sink");
    faucet_conformance::assert_cleanup_scoped(&sink, "tenant", || ids_in(url.clone(), "c")).await;
}

/// Check 28: a case variant of an existing column survives `on_drift: ignore`
/// and lands in the column (SQLite matches names ignoring case).
#[tokio::test(flavor = "multi_thread")]
async fn conformance_drift_resolves_like_writes() {
    let (_dir, url) = table_with("CREATE TABLE d (id INTEGER PRIMARY KEY, Email TEXT)").await;
    let cfg = SqliteSinkConfig::new(&url, "d").column_mapping(SqliteColumnMapping::AutoMap);
    let sink = SqliteSink::new(cfg).await.expect("sink");
    assert_eq!(
        sink.column_matching(),
        faucet_core::ColumnMatching::CaseInsensitive
    );
    faucet_conformance::assert_drift_resolves_like_writes(&sink, "Email", "email", |id| {
        let url = url.clone();
        async move {
            let pool = SqlitePoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await
                .expect("connect");
            let v: Option<String> = sqlx::query_scalar("SELECT Email FROM d WHERE id = ?")
                .bind(id)
                .fetch_optional(&pool)
                .await
                .expect("select")
                .flatten();
            pool.close().await;
            v.map(serde_json::Value::from)
        }
    })
    .await;
}

/// Check 24: rollback deletes exactly the run's rows.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_rollback_truthful() {
    let (_dir, url) =
        table_with("CREATE TABLE r (id INTEGER PRIMARY KEY, v TEXT, _faucet_run_id TEXT)").await;
    let cfg = SqliteSinkConfig::new(&url, "r").column_mapping(SqliteColumnMapping::AutoMap);
    let sink = SqliteSink::new(cfg).await.expect("sink");
    faucet_conformance::assert_rollback_truthful(&sink, "_faucet_run_id", || {
        ids_in(url.clone(), "r")
    })
    .await;
}

/// Check 26: a declaration creates the table for an empty run (SQLite keeps
/// temporal and decimal values as text, so only the integer is typed).
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_types_create() {
    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("d.db").display());
    let cfg = SqliteSinkConfig::new(&url, "d").column_mapping(SqliteColumnMapping::AutoMap);
    let sink = SqliteSink::new(cfg).await.expect("sink");
    let types = || {
        let url = url.clone();
        async move {
            let pool = SqlitePoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await
                .expect("connect");
            let rows = sqlx::query("SELECT name, type FROM pragma_table_info('d')")
                .fetch_all(&pool)
                .await
                .expect("pragma");
            pool.close().await;
            rows.iter()
                .map(|r| (r.get::<String, _>("name"), r.get::<String, _>("type")))
                .collect::<Vec<_>>()
        }
    };
    let read_at = || async {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .expect("connect");
        let rows = sqlx::query("SELECT at FROM d ORDER BY id")
            .fetch_all(&pool)
            .await
            .expect("select");
        pool.close().await;
        rows.iter().map(|r| r.get::<String, _>("at")).collect()
    };
    faucet_conformance::assert_declared_instants_exact(
        &sink,
        &[("id", "integer"), ("amount", "text"), ("day", "text")],
        types,
        read_at,
    )
    .await;
}

async fn table_types(url: String, table: String) -> Vec<(String, String)> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect");
    let rows = sqlx::query(&format!(
        "SELECT name, type FROM pragma_table_info('{table}')"
    ))
    .fetch_all(&pool)
    .await
    .expect("pragma");
    pool.close().await;
    rows.iter()
        .map(|r| (r.get::<String, _>("name"), r.get::<String, _>("type")))
        .collect()
}

/// Check 27 (#975): a zero-row first overwrite leaves the empty typed table.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_overwrite_empty_run() {
    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("o.db").display());
    let make = |n: usize| {
        let url = url.clone();
        async move {
            let mut cfg = SqliteSinkConfig::new(&url, format!("o{n}"))
                .column_mapping(SqliteColumnMapping::AutoMap);
            cfg.write.write_mode = WriteMode::Overwrite;
            Box::new(SqliteSink::new(cfg).await.expect("sink")) as Box<dyn Sink>
        }
    };
    faucet_conformance::assert_declared_overwrite_empty_run(
        make,
        &[("id", "integer"), ("amount", "text")],
        |n| table_types(url.clone(), format!("o{n}")),
    )
    .await;
}

/// A source that declares its columns and counts the describes it is asked for.
struct Describing(std::sync::atomic::AtomicUsize);

#[faucet_core::async_trait]
impl faucet_core::Source for Describing {
    async fn fetch_with_context(
        &self,
        _ctx: &std::collections::HashMap<String, faucet_core::Value>,
    ) -> Result<Vec<faucet_core::Value>, faucet_core::FaucetError> {
        Ok(vec![faucet_core::json!({"id": 1, "day": "2024-01-02"})])
    }
    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .declared_columns(true)
            .build()
    }
    async fn declared_columns(
        &self,
        _ctx: &std::collections::HashMap<String, faucet_core::Value>,
    ) -> Result<Option<faucet_core::DeclaredColumns>, faucet_core::FaucetError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Some(faucet_conformance::declared_corpus()))
    }
}

/// #975 item 8: a sink that will not create its table asks for no describe.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_table_false_run_makes_no_describe_call() {
    let (_dir, url) = table_with("CREATE TABLE e (id INTEGER, day TEXT)").await;
    for (create, describes) in [(false, 0), (true, 1)] {
        let cfg = SqliteSinkConfig::new(&url, "e")
            .column_mapping(SqliteColumnMapping::AutoMap)
            .with_create_table(create);
        let sink = SqliteSink::new(cfg).await.expect("sink");
        assert_eq!(sink.capabilities().declared_types(), create);
        let source = Describing(Default::default());
        faucet_core::Pipeline::new(&source, &sink)
            .run()
            .await
            .expect("run");
        assert_eq!(
            source.0.load(std::sync::atomic::Ordering::Relaxed),
            describes,
            "create_table: {create}"
        );
    }
}
