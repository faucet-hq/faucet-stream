//! Run rollback on the SQLite sink refuses a journal it cannot apply exactly
//! (#706, #1168 batch 2): a legacy journal a run would extend, two journal
//! rows for one key, a before-image that does not name its key, and later
//! runs that touched a key since. Tempfile-backed SQLite — no Docker.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_core::rollback::{RollbackMode, RollbackOptions, RollbackWriteSpec};
use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_sqlite::{SqliteColumnMapping, SqliteSink, SqliteSinkConfig};
use serde_json::json;
use sqlx::sqlite::SqlitePoolOptions;
use tempfile::TempDir;

const RUN_COL: &str = "_faucet_run_id";
const CREATE_USERS: &str =
    "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)";

async fn fresh_db(create_sql: &str) -> (TempDir, String) {
    let dir = TempDir::new().expect("tempdir");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    exec(&url, create_sql).await;
    (dir, url)
}

async fn exec(url: &str, sql: &str) {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    sqlx::query(sql).execute(&pool).await.expect(sql);
    pool.close().await;
}

async fn scalar(url: &str, sql: &str) -> i64 {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let n = sqlx::query_scalar(sql).fetch_one(&pool).await.expect(sql);
    pool.close().await;
    n
}

fn upsert(url: &str, run_id: &str) -> SqliteSinkConfig {
    SqliteSinkConfig {
        allow_suppressed_inserts: false,
        database_url: url.to_string(),
        table_name: "users".to_string(),
        column_mapping: SqliteColumnMapping::AutoMap,
        batch_size: 1000,
        max_connections: 1,
        create_table: true,
        busy_timeout_secs: 60,
        write: WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".to_string()],
            delete_marker: Some(DeleteMarker {
                field: "__op".into(),
                values: vec!["d".into()],
            }),
            rollback: Some(RollbackWriteSpec {
                run_id: run_id.into(),
                run_id_column: RUN_COL.into(),
                journal: true,
                keep_previous: false,
            }),
        },
    }
}

fn undo(force: bool) -> RollbackOptions {
    RollbackOptions {
        run_id_column: RUN_COL.into(),
        mode: RollbackMode::Upsert,
        force,
        dry_run: false,
        later_runs: false,
    }
}

#[tokio::test]
async fn a_run_cannot_extend_a_legacy_journal() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(upsert(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({"id": 1, "name": "a", RUN_COL: "r1"})])
        .await
        .unwrap();
    exec(&url, "UPDATE _faucet_run_journal SET first_touch = NULL").await;
    let err = sink
        .write_batch(&[json!({"id": 2, "name": "b", RUN_COL: "r1"})])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("legacy journal"), "{err}");
    assert_eq!(scalar(&url, "SELECT count(*) FROM users").await, 1);
}

#[tokio::test]
async fn deleting_absent_keys_journals_nothing() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(upsert(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({"id": 99, "__op": "d"})])
        .await
        .unwrap();
    assert_eq!(
        scalar(&url, "SELECT count(*) FROM _faucet_run_journal").await,
        0
    );
}

#[tokio::test]
async fn two_journal_rows_for_one_key_are_refused() {
    let (_dir, url) = fresh_db(CREATE_USERS).await;
    let sink = SqliteSink::new(upsert(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({"id": 7, "name": "a", RUN_COL: "r1"})])
        .await
        .unwrap();
    exec(
        &url,
        r#"INSERT INTO _faucet_run_journal (run_id, table_name, key_json, before_json) VALUES ('r1', 'users', '{"id":"7"}', NULL)"#,
    )
    .await;
    let err = sink.rollback_run("r1", &undo(true)).await.unwrap_err();
    assert!(err.to_string().contains("multiple journal rows"), "{err}");
    assert_eq!(scalar(&url, "SELECT count(*) FROM users").await, 1);
}

#[tokio::test]
async fn a_before_image_must_name_its_own_key() {
    for (before, expected) in [
        (r#"{"name":"x"}"#, "no supported value for a key column"),
        (r#"{"id":9,"name":"x"}"#, "addresses a different key"),
    ] {
        let (_dir, url) = fresh_db(CREATE_USERS).await;
        let sink = SqliteSink::new(upsert(&url, "r1")).await.unwrap();
        sink.write_batch(&[json!({"id": 1, "name": "a", RUN_COL: "r1"})])
            .await
            .unwrap();
        exec(
            &url,
            &format!(
                r#"INSERT INTO _faucet_run_journal (run_id, table_name, key_json, before_json) VALUES ('r2', 'users', '{{"id":"8"}}', '{before}')"#
            ),
        )
        .await;
        let err = sink.rollback_run("r2", &undo(true)).await.unwrap_err();
        assert!(err.to_string().contains(expected), "{before}: {err}");
        assert_eq!(scalar(&url, "SELECT count(*) FROM users").await, 1);
    }
}

#[tokio::test]
async fn a_table_without_the_run_column_still_rolls_back() {
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await;
    let sink = SqliteSink::new(upsert(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({"id": 1, "name": "a"})])
        .await
        .unwrap();
    let out = sink.rollback_run("r1", &undo(false)).await.unwrap();
    assert_eq!((out.deleted, out.applied, out.conflicts), (1, true, 0));
    assert_eq!(scalar(&url, "SELECT count(*) FROM users").await, 0);
}

/// A later run journaled without a touch order is compared by time: a later
/// journal row (or one whose time is unknown) blocks the rollback.
#[tokio::test]
async fn a_later_untimed_journal_row_blocks_the_rollback() {
    for clear_recorded in [false, true] {
        let (_dir, url) = fresh_db(CREATE_USERS).await;
        let sink = SqliteSink::new(upsert(&url, "r1")).await.unwrap();
        sink.write_batch(&[json!({"id": 1, "name": "a", RUN_COL: "r1"})])
            .await
            .unwrap();
        if clear_recorded {
            exec(&url, "UPDATE _faucet_run_journal SET recorded_at = NULL").await;
        }
        exec(
            &url,
            r#"INSERT INTO _faucet_run_journal (run_id, table_name, key_json, before_json, recorded_at) VALUES ('r9', 'users', '{"id":"1"}', NULL, '9999-01-01 00:00:00')"#,
        )
        .await;
        let out = sink.rollback_run("r1", &undo(false)).await.unwrap();
        assert_eq!(
            (out.conflicts, out.applied),
            (1, false),
            "clear_recorded={clear_recorded}: {out:?}"
        );
        assert_eq!(scalar(&url, "SELECT count(*) FROM users").await, 1);
    }
}
