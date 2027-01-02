//! Regressions for the #789 SQLite sink findings. Tempfile databases only.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_core::rollback::{RollbackMode, RollbackOptions, RollbackWriteSpec};
use faucet_core::{SeenKeys, Sink, WriteMode, WriteSpec};
use faucet_sink_sqlite::{SqliteColumnMapping, SqliteSink, SqliteSinkConfig};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::sqlite::SqlitePoolOptions;
use std::collections::BTreeMap;
use tempfile::TempDir;

async fn fresh_db(setup: &[&str]) -> (TempDir, String) {
    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    for sql in setup {
        exec(&url, sql).await;
    }
    (dir, url)
}

async fn exec(url: &str, sql: &str) {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    sqlx::query(sql).execute(&pool).await.expect("exec");
    pool.close().await;
}

async fn query(url: &str, sql: &str) -> Vec<sqlx::sqlite::SqliteRow> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let rows = sqlx::query(sql).fetch_all(&pool).await.expect("query");
    pool.close().await;
    rows
}

fn config(url: &str, table: &str, mode: WriteMode, key: &[&str]) -> SqliteSinkConfig {
    let mut c = SqliteSinkConfig::new(url, table).column_mapping(SqliteColumnMapping::AutoMap);
    c.write = WriteSpec {
        write_mode: mode,
        key: key.iter().map(|s| s.to_string()).collect(),
        delete_marker: None,
        rollback: None,
    };
    c
}

fn with_rollback(mut c: SqliteSinkConfig, run_id: &str, keep_previous: bool) -> SqliteSinkConfig {
    c.write.rollback = Some(RollbackWriteSpec {
        run_id: run_id.into(),
        run_id_column: "_faucet_run_id".into(),
        journal: true,
        keep_previous,
    });
    c
}

fn opts(mode: RollbackMode) -> RollbackOptions {
    RollbackOptions {
        run_id_column: "_faucet_run_id".into(),
        mode,
        force: true,
        dry_run: false,
        later_runs: false,
    }
}

#[tokio::test]
async fn upsert_keeps_columns_a_record_omits() {
    let (_dir, url) = fresh_db(&[
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT)",
        "INSERT INTO users VALUES (1, 'a', 'a@x'), (2, 'b', 'b@x')",
    ])
    .await;
    let sink = SqliteSink::new(config(&url, "users", WriteMode::Upsert, &["id"]))
        .await
        .unwrap();
    let n = sink
        .write_batch(&[
            json!({"id": 1, "name": "a2"}),
            json!({"id": 2, "name": "b2", "email": "b2@x"}),
            json!({"id": 3, "email": "c@x"}),
        ])
        .await
        .unwrap();
    assert_eq!(n, 3);
    let rows = query(&url, "SELECT id, name, email FROM users ORDER BY id").await;
    let got: Vec<(i64, Option<String>, Option<String>)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        got,
        vec![
            (1, Some("a2".into()), Some("a@x".into())),
            (2, Some("b2".into()), Some("b2@x".into())),
            (3, None, Some("c@x".into())),
        ]
    );
}

#[tokio::test]
async fn append_refuses_a_record_matching_no_column() {
    let (_dir, url) = fresh_db(&["CREATE TABLE ev (user_id INTEGER, kind TEXT)"]).await;
    let sink = SqliteSink::new(config(&url, "ev", WriteMode::Append, &[]))
        .await
        .unwrap();
    let err = sink
        .write_batch(&[json!({"user_id": 1, "kind": "a"}), json!({"userId": 2})])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("record 1 has no field matching"),
        "{err}"
    );
    let count = query(&url, "SELECT count(*) FROM ev").await;
    assert_eq!(count[0].get::<i64, _>(0), 0, "the chunk is one transaction");

    let outcomes = sink
        .write_batch_partial(&[
            json!({"USER_ID": 1, "Kind": "a"}),
            json!({"userId": 2}),
            json!({"user_id": 3}),
        ])
        .await
        .unwrap();
    assert!(outcomes[0].is_ok());
    assert!(
        outcomes[1].is_err(),
        "unmatched record is a per-row failure"
    );
    assert!(outcomes[2].is_ok());
    let rows = query(&url, "SELECT user_id, kind FROM ev ORDER BY user_id").await;
    let got: Vec<(i64, Option<String>)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(got, vec![(1, Some("a".into())), (3, None)]);
}

#[tokio::test]
async fn delete_with_a_key_that_is_not_a_column_fails() {
    let (_dir, url) = fresh_db(&[
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
        "INSERT INTO users VALUES (1, 'a')",
    ])
    .await;
    let sink = SqliteSink::new(config(&url, "users", WriteMode::Delete, &["idd"]))
        .await
        .unwrap();
    let err = sink.write_batch(&[json!({"idd": 1})]).await.unwrap_err();
    assert!(err.to_string().contains("no such column"), "{err}");
}

#[tokio::test]
async fn cleanup_keeps_rows_matched_through_a_nocase_key() {
    let (_dir, url) = fresh_db(&[
        "CREATE TABLE tags (scope INTEGER, code TEXT COLLATE NOCASE, PRIMARY KEY (scope, code))",
        "INSERT INTO tags VALUES (1, 'ABC'), (1, 'old')",
    ])
    .await;
    let sink = SqliteSink::new(config(&url, "tags", WriteMode::Upsert, &["scope", "code"]))
        .await
        .unwrap();
    let page = [json!({"scope": 1, "code": "abc"})];
    sink.write_batch(&page).await.unwrap();
    let key = vec!["scope".to_string(), "code".to_string()];
    let mut seen = SeenKeys::new();
    seen.record_page(&page, &key, 100);
    let deleted = sink
        .cleanup_scope(&BTreeMap::from([("scope".into(), json!(1))]), &seen)
        .await
        .unwrap();
    assert_eq!(deleted, 1, "only the stale row");
    let rows = query(&url, "SELECT code FROM tags").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<String, _>(0), "ABC");
}

#[tokio::test]
async fn rollback_restores_full_precision_reals_and_blobs() {
    let (_dir, url) = fresh_db(&[
        "CREATE TABLE m (id INTEGER PRIMARY KEY, r REAL, b BLOB, t TEXT, _faucet_run_id TEXT)",
        "INSERT INTO m VALUES (1, 0.30000000000000004, x'00ff10', '{\"a\":1}', 'r0')",
    ])
    .await;
    let sink = SqliteSink::new(with_rollback(
        config(&url, "m", WriteMode::Upsert, &["id"]),
        "r1",
        false,
    ))
    .await
    .unwrap();
    sink.write_batch(&[json!({"id": 1, "r": 1.5, "t": "x", "_faucet_run_id": "r1"})])
        .await
        .unwrap();
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.applied);
    assert_eq!(out.restored, 1);
    let rows = query(&url, "SELECT r, b, t, _faucet_run_id FROM m WHERE id = 1").await;
    assert_eq!(rows[0].get::<f64, _>(0), 0.30000000000000004);
    assert_eq!(rows[0].get::<Vec<u8>, _>(1), vec![0x00, 0xff, 0x10]);
    assert_eq!(rows[0].get::<String, _>(2), "{\"a\":1}");
    assert_eq!(rows[0].get::<String, _>(3), "r0");
}

#[tokio::test]
async fn rollback_restores_a_nullable_column_with_special_characters() {
    let column = r#"a".\b"#;
    let (_dir, url) = fresh_db(&[
        r#"CREATE TABLE m (id INTEGER PRIMARY KEY, "a"".\b" TEXT, _faucet_run_id TEXT)"#,
        "INSERT INTO m VALUES (1, 'before', 'r0')",
    ])
    .await;
    let sink = SqliteSink::new(with_rollback(
        config(&url, "m", WriteMode::Upsert, &["id"]),
        "r1",
        false,
    ))
    .await
    .unwrap();
    sink.write_batch(&[json!({"id": 1, (column): "after", "_faucet_run_id": "r1"})])
        .await
        .unwrap();
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.applied);
    assert_eq!(out.restored, 1);
    let rows = query(&url, r#"SELECT "a"".\b", _faucet_run_id FROM m"#).await;
    assert_eq!(rows[0].get::<String, _>(0), "before");
    assert_eq!(rows[0].get::<String, _>(1), "r0");
}

#[tokio::test]
async fn rollback_with_a_different_key_preserves_the_rows_and_journal() {
    let (_dir, url) = fresh_db(&[
        "CREATE TABLE m (id INTEGER PRIMARY KEY, other TEXT UNIQUE, _faucet_run_id TEXT)",
    ])
    .await;
    let original = SqliteSink::new(with_rollback(
        config(&url, "m", WriteMode::Upsert, &["id"]),
        "r1",
        false,
    ))
    .await
    .unwrap();
    original
        .write_batch(&[json!({"id": 1, "other": "new", "_faucet_run_id": "r1"})])
        .await
        .unwrap();
    let changed = SqliteSink::new(config(&url, "m", WriteMode::Upsert, &["other"]))
        .await
        .unwrap();
    let error = changed
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("configured key columns differ"));
    let rows = query(&url, "SELECT id FROM m").await;
    assert_eq!(rows[0].get::<i64, _>(0), 1);

    let result = original
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(result.applied);
    assert_eq!(result.deleted, 1);
    assert!(query(&url, "SELECT id FROM m").await.is_empty());
}

#[tokio::test]
async fn first_overwrite_run_is_undoable() {
    let (_dir, url) = fresh_db(&[]).await;
    let sink_cfg = || with_rollback(config(&url, "fresh", WriteMode::Overwrite, &[]), "r1", true);
    let sink = SqliteSink::new(sink_cfg()).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"id": 1, "_faucet_run_id": "r1"})])
        .await
        .unwrap();
    sink.commit_overwrite().await.unwrap();
    let n = query(&url, "SELECT count(*) FROM fresh").await;
    assert_eq!(n[0].get::<i64, _>(0), 1);

    let out = SqliteSink::new(sink_cfg())
        .await
        .unwrap()
        .rollback_run("r1", &opts(RollbackMode::Overwrite))
        .await
        .unwrap();
    assert!(out.applied);
    let n = query(&url, "SELECT count(*) FROM fresh").await;
    assert_eq!(n[0].get::<i64, _>(0), 0, "the first run's rows are gone");
}

#[tokio::test]
async fn auto_created_boolean_and_nested_columns_do_not_drift() {
    let (_dir, url) = fresh_db(&[]).await;
    let sink = SqliteSink::new(config(&url, "auto", WriteMode::Append, &[]))
        .await
        .unwrap();
    let page: Vec<Value> = vec![json!({"id": 1, "ok": true, "doc": {"a": 1}, "tags": ["x"]})];
    sink.write_batch(&page).await.unwrap();
    let dest = sink.current_schema().await.unwrap().expect("schema");
    let inferred = faucet_core::schema::infer_schema(&page);
    let diff = faucet_core::drift::diff_schema(&dest, &inferred, true);
    assert!(diff.is_empty(), "{diff:?}");
}

#[tokio::test]
async fn an_auto_created_column_keeps_integers_above_i64_exact() {
    let (_dir, url) = fresh_db(&[]).await;
    let sink = SqliteSink::new(config(&url, "wide", WriteMode::Append, &[]))
        .await
        .unwrap();
    sink.write_batch(&[json!({"id": 18446744073709551615u64})])
        .await
        .unwrap();
    let rows = query(&url, "SELECT typeof(id), CAST(id AS TEXT) FROM wide").await;
    assert_eq!(rows[0].get::<String, _>(0), "text");
    assert_eq!(rows[0].get::<String, _>(1), "18446744073709551615");
}

#[tokio::test]
async fn enabling_metadata_columns_on_an_existing_table_adds_them() {
    use faucet_core::Governance;
    use faucet_core::metadata::{CompiledMetadata, MetadataColumnsSpec, MetadataContext};
    let (_dir, url) = fresh_db(&["CREATE TABLE existing (id INTEGER)"]).await;
    let inner = SqliteSink::new(config(&url, "existing", WriteMode::Append, &[]))
        .await
        .unwrap();
    let spec: MetadataColumnsSpec =
        serde_json::from_value(json!({"enabled": true, "columns": ["run_id"]})).unwrap();
    let sink = Governance::new()
        .with_metadata(
            CompiledMetadata::compile(&spec).unwrap().unwrap(),
            MetadataContext {
                run_id: "run-7".into(),
                source: "test".into(),
            },
        )
        .sink_builder()
        .build(Box::new(inner));
    sink.write_batch(&[json!({"id": 1})]).await.unwrap();
    let rows = query(&url, "SELECT id, _faucet_run_id FROM existing").await;
    assert_eq!(rows[0].get::<String, _>(1), "run-7");
}

#[test]
fn busy_timeout_defaults_to_a_minute_and_is_configurable() {
    let c = SqliteSinkConfig::new("sqlite::memory:", "t");
    assert_eq!(c.busy_timeout_secs, 60);
    assert_eq!(c.with_busy_timeout_secs(5).busy_timeout_secs, 5);
    let parsed: SqliteSinkConfig = serde_json::from_value(json!({
        "database_url": "sqlite::memory:",
        "table_name": "t",
        "column_mapping": "auto_map",
        "busy_timeout_secs": 120
    }))
    .unwrap();
    assert_eq!(parsed.busy_timeout_secs, 120);
}

#[tokio::test]
async fn json_column_partial_writes_and_large_unsigned_values() {
    let (_d, url) = fresh_db(&[
        "CREATE TABLE docs (data TEXT)",
        "CREATE TABLE nums (n TEXT)",
    ])
    .await;
    let json_sink = SqliteSink::new(SqliteSinkConfig::new(&url, "docs").column_mapping(
        SqliteColumnMapping::Json {
            column: "data".into(),
        },
    ))
    .await
    .unwrap();
    let out = json_sink
        .write_batch_partial(&[json!({"a": 1}), json!({"b": 2})])
        .await
        .unwrap();
    assert_eq!(out.len(), 2);
    assert!(out.iter().all(Result::is_ok));
    assert_eq!(query(&url, "SELECT data FROM docs").await.len(), 2);

    let nums = SqliteSink::new(config(&url, "nums", WriteMode::Append, &[]))
        .await
        .unwrap();
    nums.write_batch(&[json!({"n": u64::MAX})]).await.unwrap();
    let rows = query(&url, "SELECT n FROM nums").await;
    assert_eq!(rows[0].get::<String, _>(0), u64::MAX.to_string());
}

/// #822: a database path under directories that do not exist yet works — the
/// sink creates them, as every other file-writing sink does.
#[tokio::test]
async fn database_under_a_missing_nested_directory_is_created() {
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("out").join("nested").join("db.sqlite");
    assert!(!db.parent().unwrap().exists());
    let url = format!("sqlite://{}", db.display());
    let sink = SqliteSink::new(config(&url, "t", WriteMode::Append, &[]))
        .await
        .expect("the sink creates the missing directories");
    sink.write_batch(&[json!({"id": 1})]).await.unwrap();
    sink.flush().await.unwrap();
    assert!(db.is_file(), "database file created at {}", db.display());
    let rows = query(&url, "SELECT COUNT(*) AS n FROM t").await;
    assert_eq!(rows[0].get::<i64, _>("n"), 1);
}

/// #822: a directory that cannot be created is a typed sink error naming it.
#[tokio::test]
async fn an_uncreatable_database_directory_is_a_sink_error() {
    let dir = TempDir::new().expect("tempdir");
    let blocker = dir.path().join("file");
    std::fs::write(&blocker, b"not a dir").unwrap();
    let url = format!(
        "sqlite://{}",
        blocker.join("sub").join("db.sqlite").display()
    );
    let err = SqliteSink::new(config(&url, "t", WriteMode::Append, &[]))
        .await
        .err()
        .expect("a file in the way of the directory fails");
    match err {
        faucet_core::FaucetError::Sink(msg) => {
            assert!(
                msg.contains("cannot create the database directory"),
                "{msg}"
            );
            assert!(msg.contains("sub"), "{msg}");
        }
        other => panic!("expected FaucetError::Sink, got {other:?}"),
    }
}

#[tokio::test]
async fn a_float_key_in_a_text_key_column_matches_on_upsert_and_delete() {
    let (_d, url) = fresh_db(&["CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT, n TEXT)"]).await;
    let key = 1.0f64 / 7.0;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    sqlx::query("INSERT INTO t (k, v) VALUES (?, 'old release')")
        .bind(key)
        .execute(&pool)
        .await
        .unwrap();

    let sink = SqliteSink::new(config(&url, "t", WriteMode::Upsert, &["k"]))
        .await
        .unwrap();
    sink.write_batch(&[json!({"k": key, "v": "new", "n": 632.0 / 7.0})])
        .await
        .unwrap();
    sink.flush().await.unwrap();
    let rows = sqlx::query("SELECT v, n FROM t")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "the upsert must replace the row an earlier release wrote"
    );
    assert_eq!(rows[0].get::<String, _>(0), "new");
    assert_eq!(rows[0].get::<String, _>(1), "90.28571428571429");

    let sink = SqliteSink::new(config(&url, "t", WriteMode::Delete, &["k"]))
        .await
        .unwrap();
    sink.write_batch(&[json!({"k": key})]).await.unwrap();
    sink.flush().await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM t")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 0, "the delete must match the key the upsert wrote");
}

#[tokio::test]
async fn an_insert_a_trigger_suppressed_fails_the_page_and_its_token() {
    // R63: RAISE(IGNORE) drops a row with a successful statement; the page
    // must not commit, and an exactly-once token must not advance.
    let (_dir, url) = fresh_db(&[
        "CREATE TABLE ev (id INTEGER, v TEXT)",
        "CREATE TRIGGER skip BEFORE INSERT ON ev WHEN NEW.id = 2 BEGIN SELECT RAISE(IGNORE); END",
    ])
    .await;
    let sink = SqliteSink::new(config(&url, "ev", WriteMode::Append, &[]))
        .await
        .unwrap();
    let err = sink
        .write_batch(&[json!({"id": 1, "v": "a"}), json!({"id": 2, "v": "b"})])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("suppressed"), "{err}");
    let rows = query(&url, "SELECT count(*) FROM ev").await;
    assert_eq!(rows[0].get::<i64, _>(0), 0, "the page rolled back");
    let err = sink
        .write_batch_idempotent(&[json!({"id": 2, "v": "b"})], "scope", "token-1")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("suppressed"), "{err}");
    assert_eq!(sink.last_committed_token("scope").await.unwrap(), None);
    // an unaffected page still writes
    assert_eq!(
        sink.write_batch(&[json!({"id": 3, "v": "c"})])
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn allow_suppressed_inserts_accepts_a_suppressed_row_and_reports_it_skipped() {
    let (_dir, url) = fresh_db(&[
        "CREATE TABLE ev (id INTEGER, v TEXT)",
        "CREATE TRIGGER skip BEFORE INSERT ON ev WHEN NEW.id = 2 BEGIN SELECT RAISE(IGNORE); END",
    ])
    .await;
    let mut cfg = config(&url, "ev", WriteMode::Append, &[]);
    cfg.allow_suppressed_inserts = true;
    let sink = SqliteSink::new(cfg).await.unwrap();
    let report = sink
        .write_batch_reported(&[json!({"id": 1, "v": "a"}), json!({"id": 2, "v": "b"})])
        .await
        .unwrap();
    assert_eq!((report.accepted, report.skipped), (1, 1));
    let rows = query(&url, "SELECT count(*) FROM ev").await;
    assert_eq!(rows[0].get::<i64, _>(0), 1);
}

/// P12: the journal's indexes are built once, by a page whose transaction
/// committed; later pages do not re-issue the `CREATE INDEX` statements.
#[tokio::test]
async fn journal_indexes_are_built_once_after_a_commit() {
    let (_dir, url) =
        fresh_db(&["CREATE TABLE m (id INTEGER PRIMARY KEY, v TEXT, _faucet_run_id TEXT)"]).await;
    let sink = SqliteSink::new(with_rollback(
        config(&url, "m", WriteMode::Upsert, &["id"]),
        "r1",
        false,
    ))
    .await
    .unwrap();
    sink.write_batch(&[json!({"id": 1, "v": "a", "_faucet_run_id": "r1"})])
        .await
        .unwrap();
    let indexes = |sql: &'static str| query(&url, sql);
    let built = indexes(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'faucet_run_journal_last_touch'",
    )
    .await;
    assert_eq!(built.len(), 1, "the first committed page built the index");
    query(&url, "DROP INDEX faucet_run_journal_last_touch").await;
    sink.write_batch(&[json!({"id": 2, "v": "b", "_faucet_run_id": "r1"})])
        .await
        .unwrap();
    let again = indexes(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'faucet_run_journal_last_touch'",
    )
    .await;
    assert!(again.is_empty(), "a later page did not re-issue the DDL");
}
