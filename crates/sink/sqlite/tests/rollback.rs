//! Integration tests for run rollback on the SQLite sink (#706): the
//! before-image journal, the kept previous table, and the per-mode undo.
//!
//! All tests use a tempfile-backed SQLite database — no Docker required.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_core::rollback::{RollbackMode, RollbackOptions, RollbackWriteSpec};
use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_sqlite::{SqliteColumnMapping, SqliteSink, SqliteSinkConfig};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::sqlite::SqlitePoolOptions;
use tempfile::TempDir;

const RUN_COL: &str = "_faucet_run_id";

async fn fresh_db(create_sql: &str) -> (TempDir, String) {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("test.db");
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect");
    sqlx::query(create_sql)
        .execute(&pool)
        .await
        .expect("create table");
    pool.close().await;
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

/// `(id, name, run)` rows of `users`, ordered by id.
async fn rows(url: &str) -> Vec<(i64, String, Option<String>)> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let out = sqlx::query(&format!(
        "SELECT id, name, \"{RUN_COL}\" AS run FROM users ORDER BY id"
    ))
    .fetch_all(&pool)
    .await
    .expect("rows")
    .iter()
    .map(|r| (r.get("id"), r.get("name"), r.get("run")))
    .collect();
    pool.close().await;
    out
}

async fn table_exists(url: &str, table: &str) -> bool {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let n: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(table)
            .fetch_one(&pool)
            .await
            .expect("probe");
    pool.close().await;
    n == 1
}

async fn journal_rows(url: &str) -> i64 {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM _faucet_run_journal")
        .fetch_one(&pool)
        .await
        .expect("journal count");
    pool.close().await;
    n
}

fn rollback_spec(run_id: &str, journal: bool, keep_previous: bool) -> RollbackWriteSpec {
    RollbackWriteSpec {
        run_id: run_id.into(),
        run_id_column: RUN_COL.into(),
        journal,
        keep_previous,
    }
}

fn config(url: &str, write: WriteSpec) -> SqliteSinkConfig {
    SqliteSinkConfig {
        allow_suppressed_inserts: false,
        database_url: url.to_string(),
        table_name: "users".to_string(),
        column_mapping: SqliteColumnMapping::AutoMap,
        batch_size: 1000,
        max_connections: 1,
        create_table: true,
        busy_timeout_secs: 60,
        write,
    }
}

fn upsert_config(url: &str, run_id: &str) -> SqliteSinkConfig {
    config(
        url,
        WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".to_string()],
            delete_marker: Some(DeleteMarker {
                field: "__op".into(),
                values: vec!["d".into()],
            }),
            rollback: Some(rollback_spec(run_id, true, false)),
        },
    )
}

fn opts(mode: RollbackMode) -> RollbackOptions {
    RollbackOptions {
        run_id_column: RUN_COL.into(),
        mode,
        force: false,
        dry_run: false,
        later_runs: false,
    }
}

const CREATE_USERS: &str =
    "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)";

fn user(id: i64, name: &str, run: &str) -> Value {
    json!({"id": id, "name": name, RUN_COL: run})
}

// ---------------------------------------------------------------------------
// Append: delete by run id
// ---------------------------------------------------------------------------

#[tokio::test]
async fn append_rollback_deletes_only_the_runs_rows() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    sink.write_batch(&[user(1, "a", "r1"), user(2, "b", "r1"), user(3, "c", "r0")])
        .await
        .unwrap();

    let mut dry = opts(RollbackMode::Append);
    dry.dry_run = true;
    let out = sink.rollback_run("r1", &dry).await.unwrap();
    assert_eq!((out.deleted, out.applied), (2, false), "{out:?}");
    assert_eq!(rows(&url).await.len(), 3, "dry run changed nothing");

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap();
    assert_eq!((out.deleted, out.applied), (2, true), "{out:?}");
    assert_eq!(
        rows(&url).await,
        vec![(3, "c".to_string(), Some("r0".to_string()))]
    );

    let again = sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap();
    // A repeat of a committed undo is answered from its tombstone.
    assert!(again.applied, "{again:?}");
    assert!(again.note.unwrap().contains("already undone"));
}

#[tokio::test]
async fn append_rollback_needs_the_run_id_column() {
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await;
    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    sink.write_batch(&[json!({"id": 1, "name": "a"})])
        .await
        .unwrap();
    let err = sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap_err();
    assert!(err.to_string().contains(RUN_COL), "{err}");
}

#[tokio::test]
async fn missing_table_is_nothing_to_undo() {
    let (_dir, url) = fresh_db("CREATE TABLE other (id INTEGER)").await;
    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap();
    assert!(out.applied && out.deleted == 0);
    assert!(out.note.unwrap().contains("does not exist"));
}

// ---------------------------------------------------------------------------
// Upsert: journal + restore
// ---------------------------------------------------------------------------

#[tokio::test]
async fn upsert_rollback_restores_before_images() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(
        &url,
        "INSERT INTO users VALUES (1, 'old-1', 'r0'), (2, 'old-2', 'r0')",
    )
    .await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    // Changes 1, deletes 2, creates 3 — across two pages, and touches 1 twice
    // so the journal must keep the *first* image.
    sink.write_batch(&[
        user(1, "new-1", "r1"),
        json!({"id": 2, "__op": "d"}),
        user(3, "new-3", "r1"),
    ])
    .await
    .unwrap();
    sink.write_batch(&[user(1, "newer-1", "r1")]).await.unwrap();
    assert_eq!(journal_rows(&url).await, 3, "one journal row per key");
    assert_eq!(
        rows(&url).await,
        vec![
            (1, "newer-1".into(), Some("r1".into())),
            (3, "new-3".into(), Some("r1".into())),
        ]
    );

    let mut dry = opts(RollbackMode::Upsert);
    dry.dry_run = true;
    let out = sink.rollback_run("r1", &dry).await.unwrap();
    assert_eq!(
        (out.deleted, out.restored, out.applied),
        (1, 2, false),
        "{out:?}"
    );
    assert_eq!(rows(&url).await.len(), 2, "dry run changed nothing");
    assert_eq!(journal_rows(&url).await, 3, "dry run keeps the journal");

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!(
        (out.deleted, out.restored, out.conflicts, out.applied),
        (1, 2, 0, true),
        "{out:?}"
    );
    assert_eq!(
        rows(&url).await,
        vec![
            (1, "old-1".into(), Some("r0".into())),
            (2, "old-2".into(), Some("r0".into())),
        ]
    );
    assert_eq!(
        journal_rows(&url).await,
        1,
        "the before-images are cleared; the undo's tombstone remains"
    );

    let again = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    // A repeat of a committed undo is answered from its tombstone.
    assert!(again.applied);
    assert!(again.note.unwrap().contains("already undone"));
}

#[tokio::test]
async fn upsert_rollback_is_blocked_by_a_later_run_unless_forced() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "new-1", "r1"), user(2, "new-2", "r1")])
        .await
        .unwrap();
    // A later run changed key 1.
    exec(
        &url,
        "UPDATE users SET name = 'later-1', _faucet_run_id = 'r2' WHERE id = 1",
    )
    .await;

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false), "{out:?}");
    assert!(out.note.unwrap().contains("--force"));
    assert_eq!(rows(&url).await.len(), 2, "blocked: nothing changed");
    assert_eq!(journal_rows(&url).await, 2);

    let mut force = opts(RollbackMode::Upsert);
    force.force = true;
    let out = sink.rollback_run("r1", &force).await.unwrap();
    assert_eq!(
        (out.deleted, out.restored, out.conflicts, out.applied),
        (1, 1, 1, true),
        "{out:?}"
    );
    assert_eq!(
        rows(&url).await,
        vec![(1, "old-1".into(), Some("r0".into()))]
    );
}

#[tokio::test]
async fn a_key_a_later_run_deleted_is_a_conflict_not_a_resurrection() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "new-1", "r1")]).await.unwrap();
    // A later run deleted key 1 (its journal holds the key).
    let r2 = SqliteSink::new(upsert_config(&url, "r2")).await.unwrap();
    r2.write_batch(&[json!({"id": 1, "__op": "d"})])
        .await
        .unwrap();

    let mut later = opts(RollbackMode::Upsert);
    later.later_runs = true;
    let out = sink.rollback_run("r1", &later).await.unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false), "{out:?}");
    assert!(rows(&url).await.is_empty(), "blocked: nothing resurrected");

    let mut dry = later.clone();
    dry.force = true;
    dry.dry_run = true;
    let out = sink.rollback_run("r1", &dry).await.unwrap();
    assert_eq!((out.restored, out.conflicts), (1, 1), "{out:?}");

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!(
        (out.conflicts, out.applied),
        (1, false),
        "the delete is found from the journal even when this row has no later runs: {out:?}"
    );
    assert!(rows(&url).await.is_empty());

    let mut forced = opts(RollbackMode::Upsert);
    forced.force = true;
    let out = sink.rollback_run("r1", &forced).await.unwrap();
    assert_eq!(
        (out.restored, out.conflicts, out.applied),
        (1, 1, true),
        "{out:?}"
    );
    assert_eq!(
        rows(&url).await,
        vec![(1, "old-1".into(), Some("r0".into()))]
    );
}

#[tokio::test]
async fn another_rows_journaled_delete_blocks_a_rollback_without_later_runs() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    exec(&url, "INSERT INTO users VALUES (2, 'old-2', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "new-1", "r1"), user(2, "new-2", "r1")])
        .await
        .unwrap();
    let other = SqliteSink::new(upsert_config(&url, "other-row-run"))
        .await
        .unwrap();
    other
        .write_batch(&[json!({"id": 1, "__op": "d"})])
        .await
        .unwrap();

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false), "{out:?}");
    assert_eq!(
        rows(&url).await,
        vec![(2, "new-2".into(), Some("r1".into()))],
        "blocked: nothing changed"
    );
}

#[tokio::test]
async fn a_journaled_delete_on_another_table_is_no_conflict() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({"id": 1, "__op": "d"})])
        .await
        .unwrap();
    exec(
        &url,
        r#"INSERT INTO _faucet_run_journal (run_id, table_name, key_json, before_json) VALUES ('r2', 'accounts', '{"id":"1"}', NULL)"#,
    )
    .await;

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!(
        (out.restored, out.conflicts, out.applied),
        (1, 0, true),
        "{out:?}"
    );
    assert_eq!(
        rows(&url).await,
        vec![(1, "old-1".into(), Some("r0".into()))]
    );
}

/// A key the undone run deleted itself is restored even after a later run
/// that did not touch it (#862 L-117).
#[tokio::test]
async fn a_key_the_run_deleted_itself_is_no_conflict_after_an_unrelated_later_run() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    exec(&url, "INSERT INTO users VALUES (2, 'old-2', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({"id": 1, "__op": "d"})])
        .await
        .unwrap();
    let r2 = SqliteSink::new(upsert_config(&url, "r2")).await.unwrap();
    r2.write_batch(&[user(2, "new-2", "r2")]).await.unwrap();

    let mut later = opts(RollbackMode::Upsert);
    later.later_runs = true;
    let out = sink.rollback_run("r1", &later).await.unwrap();
    assert_eq!(
        (out.restored, out.conflicts, out.applied),
        (1, 0, true),
        "{out:?}"
    );
    assert_eq!(
        rows(&url).await,
        vec![
            (1, "old-1".into(), Some("r0".into())),
            (2, "new-2".into(), Some("r2".into()))
        ]
    );
}

#[tokio::test]
async fn idempotent_writes_journal_too() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch_idempotent(&[user(1, "new-1", "r1")], "scope", "t1")
        .await
        .unwrap();
    assert_eq!(journal_rows(&url).await, 1);
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!((out.restored, out.applied), (1, true));
    assert_eq!(rows(&url).await[0].1, "old-1");
}

#[tokio::test]
async fn partial_writes_journal_and_forget_run_clears_it() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    let outcomes = sink
        .write_batch_partial(&[user(1, "a", "r1"), json!({"name": "no key"})])
        .await
        .unwrap();
    assert!(outcomes[0].is_ok() && outcomes[1].is_err());
    assert_eq!(journal_rows(&url).await, 1);

    sink.forget_run("r1").await.unwrap();
    assert_eq!(journal_rows(&url).await, 0);
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.note.unwrap().contains("no journal rows"));
    assert_eq!(rows(&url).await.len(), 1, "forgotten: the row stays");
}

#[tokio::test]
async fn unjournaled_upserts_leave_no_journal() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let mut cfg = upsert_config(&url, "r1");
    cfg.write.rollback = Some(rollback_spec("r1", false, false));
    let sink = SqliteSink::new(cfg).await.unwrap();
    sink.write_batch(&[user(1, "a", "r1")]).await.unwrap();
    assert!(!table_exists(&url, "_faucet_run_journal").await);
}

#[tokio::test]
async fn upsert_rollback_without_a_key_is_an_error() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    let err = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no `key`"), "{err}");
}

// ---------------------------------------------------------------------------
// Overwrite: kept previous table
// ---------------------------------------------------------------------------

async fn overwrite_run(url: &str, run_id: &str, keep_previous: bool, page: &[Value]) {
    let cfg = config(
        url,
        WriteSpec {
            write_mode: WriteMode::Overwrite,
            key: vec![],
            delete_marker: None,
            rollback: Some(rollback_spec(run_id, false, keep_previous)),
        },
    );
    let sink = SqliteSink::new(cfg).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(page).await.unwrap();
    sink.commit_overwrite().await.unwrap();
}

#[tokio::test]
async fn overwrite_rollback_swaps_the_previous_table_back() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(
        &url,
        "INSERT INTO users VALUES (1, 'old-1', 'r0'), (2, 'old-2', 'r0')",
    )
    .await;
    overwrite_run(&url, "r1", true, &[user(9, "new-9", "r1")]).await;
    assert!(table_exists(&url, "users__faucet_prev").await);
    assert_eq!(rows(&url).await.len(), 1);

    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    let mut dry = opts(RollbackMode::Overwrite);
    dry.dry_run = true;
    let out = sink.rollback_run("r1", &dry).await.unwrap();
    assert_eq!((out.restored, out.applied), (2, false), "{out:?}");
    assert!(table_exists(&url, "users__faucet_prev").await);

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Overwrite))
        .await
        .unwrap();
    assert_eq!((out.restored, out.applied), (2, true), "{out:?}");
    assert_eq!(
        rows(&url).await,
        vec![
            (1, "old-1".into(), Some("r0".into())),
            (2, "old-2".into(), Some("r0".into())),
        ]
    );
    assert!(!table_exists(&url, "users__faucet_prev").await);

    // The undo committed, so a repeat is answered from its tombstone (it used
    // to fail: "no previous copy").
    let again = sink
        .rollback_run("r1", &opts(RollbackMode::Overwrite))
        .await
        .unwrap();
    assert!(
        again.applied
            && again
                .note
                .as_deref()
                .is_some_and(|n| n.contains("already undone")),
        "{again:?}"
    );
}

#[tokio::test]
async fn overwrite_rollback_is_blocked_when_a_later_run_overwrote_again() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    overwrite_run(&url, "r1", true, &[user(2, "r1-row", "r1")]).await;
    overwrite_run(&url, "r2", true, &[user(3, "r2-row", "r2")]).await;
    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Overwrite))
        .await
        .unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false), "{out:?}");
    assert_eq!(rows(&url).await[0].1, "r2-row", "blocked: untouched");

    // Forcing restores the kept copy — which is r1's output, the image before
    // the latest overwrite.
    let mut force = opts(RollbackMode::Overwrite);
    force.force = true;
    let out = sink.rollback_run("r1", &force).await.unwrap();
    assert!(out.applied);
    assert_eq!(rows(&url).await[0].1, "r1-row");
}

#[tokio::test]
async fn overwrite_without_keep_previous_keeps_nothing() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    overwrite_run(&url, "r1", false, &[user(2, "new", "r1")]).await;
    assert!(!table_exists(&url, "users__faucet_prev").await);
}

// ---------------------------------------------------------------------------
// Capability surface
// ---------------------------------------------------------------------------

#[tokio::test]
async fn capability_and_readback_follow_the_column_mapping() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    assert!(sink.supports_rollback());
    let (kind, cfg) = sink.readback_source().expect("readback");
    assert_eq!(kind, "sqlite");
    assert_eq!(cfg["query"], "SELECT * FROM `users`");
    assert_eq!(cfg["database_url"], url);

    let mut json_cfg = config(&url, WriteSpec::default());
    json_cfg.column_mapping = SqliteColumnMapping::Json {
        column: "data".into(),
    };
    json_cfg.table_name = "blobs".into();
    let json_sink = SqliteSink::new(json_cfg).await.unwrap();
    assert!(!json_sink.supports_rollback());
    assert!(json_sink.readback_source().is_none());
    let err = json_sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("auto_map"), "{err}");
}

#[tokio::test]
async fn rewind_commit_token_sets_and_clears_the_watermark() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    sink.rewind_commit_token("s", Some("000000000000000000005"))
        .await
        .unwrap();
    assert_eq!(
        sink.last_committed_token("s").await.unwrap().as_deref(),
        Some("000000000000000000005")
    );
    sink.rewind_commit_token("s", Some("000000000000000000002"))
        .await
        .unwrap();
    assert_eq!(
        sink.last_committed_token("s").await.unwrap().as_deref(),
        Some("000000000000000000002")
    );
    sink.rewind_commit_token("s", None).await.unwrap();
    assert_eq!(sink.last_committed_token("s").await.unwrap(), None);
}

/// #789 SQL-32: pre-existing rows whose stored key differs from the record's
/// text form — `1` for the key `true`, `2.0` for the key `2` — are restored by
/// rollback, not deleted as if the run had created them.
#[tokio::test]
async fn rollback_restores_rows_whose_stored_key_differs_from_the_record() {
    for (create, seed, record, expect) in [
        (
            "CREATE TABLE users (id BOOLEAN PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            "INSERT INTO users VALUES (1, 'old', 'r0')",
            json!({"id": true, "name": "new", RUN_COL: "r1"}),
            "bool",
        ),
        (
            "CREATE TABLE users (id REAL PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            "INSERT INTO users VALUES (2.0, 'old', 'r0')",
            json!({"id": 2, "name": "new", RUN_COL: "r1"}),
            "real",
        ),
    ] {
        let (_dir, url) = fresh_db(create).await;
        exec(&url, seed).await;
        let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
        sink.write_batch(&[record]).await.unwrap();
        let out = sink
            .rollback_run("r1", &opts(RollbackMode::Upsert))
            .await
            .unwrap();
        assert_eq!((out.deleted, out.restored), (0, 1), "{expect}: {out:?}");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let name: String = sqlx::query_scalar("SELECT name FROM users")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(name, "old", "{expect}");
        pool.close().await;
    }
}

/// The journal keeps keys as text, while the upsert stored them typed: an
/// integer in a column with no declared type, `true` as `1` in a BOOLEAN
/// column. Undoing the run still finds those rows — both to delete what the
/// run created and to see a later run's change as a conflict.
#[tokio::test]
async fn rollback_finds_keys_stored_untyped_or_as_booleans() {
    for (create, key_value, later_key) in [
        (
            "CREATE TABLE users (id PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            json!(7),
            "7",
        ),
        (
            "CREATE TABLE users (id BOOLEAN PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            json!(true),
            "1",
        ),
        // Review of #949: a TEXT column stores `true` as '1' and `7.5` as
        // '7.5'; an INTEGER column stores the text "007" as 7.
        (
            "CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            json!(true),
            "'1'",
        ),
        (
            "CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            json!(7.5),
            "'7.5'",
        ),
        (
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            json!("007"),
            "7",
        ),
    ] {
        let (_dir, url) = fresh_db(create).await;
        let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
        sink.write_batch(&[json!({"id": key_value, "name": "new", RUN_COL: "r1"})])
            .await
            .unwrap();

        let out = sink
            .rollback_run("r1", &opts(RollbackMode::Upsert))
            .await
            .unwrap();
        assert_eq!((out.deleted, out.applied), (1, true), "{create}: {out:?}");
        let pool = SqlitePoolOptions::new().connect(&url).await.unwrap();
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM users")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(left, 0, "{create}: the row the run created is gone");
        pool.close().await;

        // A later run's change to that key blocks the rollback. It is another
        // run (r3): a repeat of r1's committed undo is answered from its
        // tombstone and never re-evaluated.
        let sink = SqliteSink::new(upsert_config(&url, "r3")).await.unwrap();
        sink.write_batch(&[json!({"id": key_value, "name": "again", RUN_COL: "r3"})])
            .await
            .unwrap();
        exec(
            &url,
            &format!("UPDATE users SET _faucet_run_id = 'r2' WHERE id = {later_key}"),
        )
        .await;
        let out = sink
            .rollback_run("r3", &opts(RollbackMode::Upsert))
            .await
            .unwrap();
        assert_eq!(
            (out.conflicts, out.applied),
            (1, false),
            "{create}: {out:?}"
        );
    }
}

/// Undoing a run that created the TEXT key `"007"` deletes only that row: a
/// row keyed `'7'` an earlier run wrote spells the same number but is not
/// the run's, so it is neither a conflict nor deleted (#934). Likewise a
/// journaled `"true"` does not reach a row keyed `'1'`.
#[tokio::test]
async fn undoing_a_text_key_leaves_rows_spelling_the_same_number() {
    let (_dir, url) =
        fresh_db("CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT, _faucet_run_id TEXT)").await;
    exec(
        &url,
        "INSERT INTO users VALUES ('7', 'seven', 'r0'), ('1', 'one', 'r0')",
    )
    .await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[
        json!({"id": "007", "name": "padded", RUN_COL: "r1"}),
        json!({"id": "true", "name": "flag", RUN_COL: "r1"}),
    ])
    .await
    .unwrap();
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.applied, "{out:?}");
    assert_eq!(out.conflicts, 0, "{out:?}");
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let left: Vec<String> = sqlx::query_scalar("SELECT id FROM users ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert_eq!(left, ["1", "7"]);
}

/// Review of #949: a boolean key in a TEXT column is stored as `'1'`; the
/// journal holds `"true"`, which the text `'true'` also spells. Undoing the
/// run deletes the `'1'` it created and leaves the `'true'` another run
/// wrote, without counting it as a conflict.
#[tokio::test]
async fn undoing_a_boolean_text_key_leaves_the_row_spelling_its_text() {
    let (_dir, url) =
        fresh_db("CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT, _faucet_run_id TEXT)").await;
    exec(&url, "INSERT INTO users VALUES ('true', 'text', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({"id": true, "name": "flag", RUN_COL: "r1"})])
        .await
        .unwrap();
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!(
        (out.deleted, out.conflicts, out.applied),
        (1, 0, true),
        "{out:?}"
    );
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let left: Vec<String> = sqlx::query_scalar("SELECT id FROM users ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert_eq!(left, ["true"]);
}

async fn typed_rows(url: &str) -> Vec<(String, String, String)> {
    let pool = SqlitePoolOptions::new().connect(url).await.unwrap();
    sqlx::query_as("SELECT typeof(id), quote(id), name FROM users ORDER BY typeof(id), quote(id)")
        .fetch_all(&pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn typed_journal_keeps_numeric_and_text_keys_in_the_same_page() {
    for declaration in [
        "CREATE TABLE users (id PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
        "CREATE TABLE users (id ANY PRIMARY KEY, name TEXT, _faucet_run_id TEXT) STRICT",
    ] {
        let (_dir, url) = fresh_db(declaration).await;
        exec(
            &url,
            "INSERT INTO users VALUES (7, 'number', 'r0'), ('7', 'text', 'r0')",
        )
        .await;
        let prior = typed_rows(&url).await;
        let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
        assert_eq!(
            sink.write_batch(&[
                json!({"id": 7, "name": "updated number", RUN_COL: "r1"}),
                json!({"id": "7", "name": "updated text", RUN_COL: "r1"}),
            ])
            .await
            .unwrap(),
            2
        );
        sink.write_batch(&[
            json!({"id": 7, "__op": "d"}),
            json!({"id": "8", "name": "inserted text", RUN_COL: "r1"}),
            json!({"id": 8, "name": "inserted number", RUN_COL: "r1"}),
        ])
        .await
        .unwrap();
        assert_eq!(journal_rows(&url).await, 4);
        let report = sink
            .rollback_run("r1", &opts(RollbackMode::Upsert))
            .await
            .unwrap();
        assert_eq!((report.deleted, report.restored), (2, 2));
        assert_eq!(typed_rows(&url).await, prior);
    }
}

#[tokio::test]
async fn sqlite_equivalent_keys_keep_the_first_image_across_pages() {
    for (declaration, initial, first, second) in [
        (CREATE_USERS, "7", json!("007"), json!(7.0)),
        (
            "CREATE TABLE users (id TEXT COLLATE NOCASE PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            "'Alpha'",
            json!("alpha"),
            json!("ALPHA"),
        ),
        (
            "CREATE TABLE users (id TEXT COLLATE RTRIM PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            "'value '",
            json!("value"),
            json!("value  "),
        ),
    ] {
        let (_dir, url) = fresh_db(declaration).await;
        exec(
            &url,
            &format!("INSERT INTO users VALUES ({initial}, 'original', 'r0')"),
        )
        .await;
        let prior = typed_rows(&url).await;
        for (id, name) in [(first, "first"), (second, "second")] {
            let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
            sink.write_batch(&[json!({"id": id, "name": name, RUN_COL: "r1"})])
                .await
                .unwrap();
        }
        assert_eq!(journal_rows(&url).await, 1);
        let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
        let out = sink
            .rollback_run("r1", &opts(RollbackMode::Upsert))
            .await
            .unwrap();
        assert_eq!((out.deleted, out.restored), (0, 1));
        assert_eq!(typed_rows(&url).await, prior);
    }
}

#[tokio::test]
async fn later_touch_of_an_already_journaled_key_blocks_a_resurrection() {
    let (_dir, url) = fresh_db(
        "CREATE TABLE users (id TEXT COLLATE NOCASE PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    exec(&url, "INSERT INTO users VALUES ('Alpha', 'original', 'r0')").await;
    let earlier = SqliteSink::new(upsert_config(&url, "earlier"))
        .await
        .unwrap();
    earlier
        .write_batch(&[json!({"id":"alpha", "name":"earlier", RUN_COL:"earlier"})])
        .await
        .unwrap();
    let current = SqliteSink::new(upsert_config(&url, "current"))
        .await
        .unwrap();
    current
        .write_batch(&[json!({"id":"ALPHA", "name":"current", RUN_COL:"current"})])
        .await
        .unwrap();
    earlier
        .write_batch(&[json!({"id":"aLpHa", "__op":"d"})])
        .await
        .unwrap();
    assert_eq!(journal_rows(&url).await, 2);
    let out = current
        .rollback_run("current", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false));
    assert!(typed_rows(&url).await.is_empty());
    assert_eq!(journal_rows(&url).await, 2);
}

#[tokio::test]
async fn legacy_journal_resolves_numeric_affinity_but_refuses_ambiguous_types() {
    for (create, applies) in [
        (CREATE_USERS, true),
        (
            "CREATE TABLE users (id PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
            false,
        ),
    ] {
        let (_dir, url) = fresh_db(create).await;
        exec(&url, "INSERT INTO users VALUES (7, 'written', 'old')").await;
        if !applies {
            exec(&url, "INSERT INTO users VALUES ('7', 'untouched', 'other')").await;
        }
        exec(&url, "CREATE TABLE _faucet_run_journal (run_id TEXT, table_name TEXT, key_json TEXT, before_json TEXT, recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (run_id, table_name, key_json))").await;
        exec(&url, r#"INSERT INTO _faucet_run_journal (run_id, table_name, key_json, before_json) VALUES ('old', 'users', '{"id":"7"}', NULL)"#).await;
        let sink = SqliteSink::new(upsert_config(&url, "new")).await.unwrap();
        let before = typed_rows(&url).await;
        let mut force = opts(RollbackMode::Upsert);
        force.force = true;
        let result = sink.rollback_run("old", &force).await;
        if applies {
            assert_eq!(result.unwrap().deleted, 1);
            assert!(typed_rows(&url).await.is_empty());
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("ambiguous legacy key")
            );
            assert_eq!(typed_rows(&url).await, before);
            assert_eq!(journal_rows(&url).await, 1);
        }
    }
}

#[tokio::test]
async fn journal_refuses_delete_when_the_unique_index_uses_different_equality() {
    let (_dir, url) =
        fresh_db("CREATE TABLE users (id TEXT, name TEXT, _faucet_run_id TEXT)").await;
    exec(
        &url,
        "CREATE UNIQUE INDEX key_nocase ON users (id COLLATE NOCASE)",
    )
    .await;
    exec(&url, "INSERT INTO users VALUES ('Alpha', 'original', 'r0')").await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    let error = sink
        .write_batch(&[json!({"id":"alpha", "__op":"d"})])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("comparison"), "{error}");
    assert_eq!(
        typed_rows(&url).await,
        [("text".into(), "'Alpha'".into(), "original".into())]
    );
    assert!(!table_exists(&url, "_faucet_run_journal").await);
}

#[tokio::test]
async fn forced_rollback_deletes_only_the_typed_key_it_created() {
    let (_dir, url) =
        fresh_db("CREATE TABLE users (id PRIMARY KEY, name TEXT, _faucet_run_id TEXT)").await;
    let first = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    first
        .write_batch(&[json!({"id": 7, "name": "number", RUN_COL: "r1"})])
        .await
        .unwrap();
    let mut config = upsert_config(&url, "r2");
    config.table_name = "USERS".into();
    let later = SqliteSink::new(config).await.unwrap();
    later
        .write_batch(&[
            json!({"id": "7", "name": "separate text", RUN_COL: "r2"}),
            json!({"id": 7, "name": "later number", RUN_COL: "r2"}),
        ])
        .await
        .unwrap();
    let report = first
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!((report.conflicts, report.applied), (1, false));
    let mut force = opts(RollbackMode::Upsert);
    force.force = true;
    let report = first.rollback_run("r1", &force).await.unwrap();
    assert_eq!((report.deleted, report.restored), (1, 0));
    assert_eq!(
        typed_rows(&url).await,
        [("text".into(), "'7'".into(), "separate text".into())]
    );
}

#[tokio::test]
async fn rollback_preserves_adjacent_real_keys() {
    let (_dir, url) =
        fresh_db("CREATE TABLE users (id REAL PRIMARY KEY, name TEXT, _faucet_run_id TEXT)").await;
    let pool = SqlitePoolOptions::new().connect(&url).await.unwrap();
    let lower_bits = 8.971_135_692_166_839e-150_f64.to_bits();
    let lower = f64::from_bits(lower_bits);
    let upper = f64::from_bits(lower_bits + 1);
    let created = f64::from_bits(lower_bits + 2);
    for (id, name) in [(lower, "old lower"), (upper, "old upper")] {
        sqlx::query("INSERT INTO users VALUES (?, ?, 'seed')")
            .bind(id)
            .bind(name)
            .execute(&pool)
            .await
            .unwrap();
    }
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[
        json!({"id": lower, "name": "new lower", RUN_COL: "r1"}),
        json!({"id": upper, "name": "new upper", RUN_COL: "r1"}),
        json!({"id": created, "name": "created", RUN_COL: "r1"}),
    ])
    .await
    .unwrap();
    sink.write_batch(&[json!({"id": lower, "name": "again", RUN_COL: "r1"})])
        .await
        .unwrap();

    assert_eq!(journal_rows(&url).await, 3);
    let outcome = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(outcome.applied);
    assert_eq!((outcome.deleted, outcome.restored), (1, 2));
    let rows: Vec<(f64, String, String)> =
        sqlx::query_as("SELECT id, name, _faucet_run_id FROM users ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    let restored: Vec<_> = rows
        .iter()
        .map(|(id, name, run)| (id.to_bits(), name.as_str(), run.as_str()))
        .collect();
    assert_eq!(
        restored,
        [
            (lower.to_bits(), "old lower", "seed"),
            (upper.to_bits(), "old upper", "seed")
        ]
    );
}

/// The two statements every journaled page runs over the whole journal are
/// index-backed (they scanned the table before, so a page got slower as the
/// journal grew).
#[tokio::test]
async fn the_per_page_journal_statements_use_an_index() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "a", "r1")]).await.unwrap();
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect");
    for sql in [
        "SELECT coalesce(max(last_touch), 0) FROM _faucet_run_journal",
        "SELECT EXISTS (SELECT 1 FROM _faucet_run_journal WHERE run_id = 'r1' \
         AND table_name = 'users' COLLATE NOCASE AND first_touch IS NULL)",
    ] {
        let plan: Vec<String> = sqlx::query(&format!("EXPLAIN QUERY PLAN {sql}"))
            .fetch_all(&pool)
            .await
            .expect("plan")
            .iter()
            .map(|r| r.get::<String, _>("detail"))
            .collect();
        let plan = plan.join(" | ");
        assert!(plan.contains("INDEX"), "{sql}: {plan}");
        assert!(!plan.contains("SCAN _faucet_run_journal"), "{sql}: {plan}");
    }
    pool.close().await;
}

/// Counts the statements sqlx runs (its `sqlx::query` events) while alive.
struct StatementCount(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for StatementCount {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// G-SQL-L4: undoing a run that touched thousands of keys issues a handful of
/// statements (a few per 500 keys), not several per key, and lands the same
/// rows: changed keys get their before-image back, created keys are deleted,
/// deleted keys come back.
#[tokio::test(flavor = "current_thread")]
async fn a_large_upsert_rollback_runs_statements_per_chunk_not_per_key() {
    use tracing_subscriber::layer::SubscriberExt;
    const N: i64 = 3_000;
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    // Keys 1..=N exist; the run changes the first third, deletes the second
    // third and creates N/3 new keys.
    let old: Vec<String> = (1..=N).map(|i| format!("({i}, 'old-{i}', 'r0')")).collect();
    for chunk in old.chunks(500) {
        exec(
            &url,
            &format!("INSERT INTO users VALUES {}", chunk.join(", ")),
        )
        .await;
    }
    let sink = SqliteSink::new(upsert_config(&url, "r1")).await.unwrap();
    let third = N / 3;
    let mut page = Vec::new();
    for i in 1..=third {
        page.push(user(i, &format!("new-{i}"), "r1"));
    }
    for i in third + 1..=2 * third {
        page.push(json!({"id": i, "__op": "d"}));
    }
    for i in N + 1..=N + third {
        page.push(user(i, &format!("created-{i}"), "r1"));
    }
    for chunk in page.chunks(500) {
        sink.write_batch(chunk).await.unwrap();
    }

    let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry().with(StatementCount(count.clone()));
    let out = {
        let _guard = tracing::subscriber::set_default(subscriber);
        sink.rollback_run("r1", &opts(RollbackMode::Upsert))
            .await
            .unwrap()
    };
    assert_eq!(
        (out.deleted, out.restored, out.conflicts, out.applied),
        (third as u64, (2 * third) as u64, 0, true),
        "{out:?}"
    );
    let statements = count.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        statements < 150,
        "{statements} statements for {} journal keys",
        N
    );
    let restored = rows(&url).await;
    assert_eq!(restored.len(), N as usize);
    assert!(
        restored.iter().all(|(id, name, run)| {
            name == &format!("old-{id}") && run.as_deref() == Some("r0")
        })
    );
}
