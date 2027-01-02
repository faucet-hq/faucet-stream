//! Integration tests for the SQLite sink's `write_mode: overwrite` (#492).
//!
//! Exercised end-to-end against a tempfile-backed SQLite database (no Docker).
//! The lifecycle the pipeline drives is `begin_overwrite` → N × `write_batch`
//! → `commit_overwrite` (success) or `abort_overwrite` (failure/cancel). The
//! central guarantees under test:
//!   * writes during the run land in staging, so the destination keeps its old
//!     rows until the swap;
//!   * a successful commit replaces the destination with exactly this run's rows;
//!   * an aborted run leaves the previous destination completely intact.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_core::{Sink, WriteMode, WriteSpec};
use faucet_sink_sqlite::{SqliteColumnMapping, SqliteSink, SqliteSinkConfig};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::sqlite::SqlitePoolOptions;
use tempfile::TempDir;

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

async fn seed(url: &str, sql: &str) {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    sqlx::query(sql).execute(&pool).await.expect("seed");
    pool.close().await;
}

async fn names(url: &str, table: &str) -> Vec<String> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let rows = sqlx::query(&format!("SELECT name FROM {table} ORDER BY id"))
        .fetch_all(&pool)
        .await
        .expect("select");
    pool.close().await;
    rows.iter().map(|r| r.get::<String, _>("name")).collect()
}

async fn table_exists(url: &str, table: &str) -> bool {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .expect("connect");
    let row =
        sqlx::query("SELECT COUNT(*) AS n FROM sqlite_master WHERE type='table' AND name = ?")
            .bind(table)
            .fetch_one(&pool)
            .await
            .expect("query");
    let n: i64 = row.get("n");
    pool.close().await;
    n > 0
}

fn overwrite_config(url: &str, mapping: SqliteColumnMapping) -> SqliteSinkConfig {
    SqliteSinkConfig {
        allow_suppressed_inserts: false,
        database_url: url.to_string(),
        table_name: "users".to_string(),
        column_mapping: mapping,
        batch_size: 1000,
        max_connections: 1,
        create_table: true,
        busy_timeout_secs: 60,
        write: WriteSpec {
            write_mode: WriteMode::Overwrite,
            key: vec![],
            delete_marker: None,
            rollback: None,
        },
    }
}

#[tokio::test]
async fn overwrite_replaces_all_rows_on_commit() {
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await;
    seed(
        &url,
        "INSERT INTO users (id, name) VALUES (1, 'old_a'), (2, 'old_b')",
    )
    .await;

    let sink = SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
        .await
        .unwrap();

    sink.begin_overwrite().await.unwrap();
    // Two pages worth of new data go into staging.
    sink.write_batch(&[json!({"id": 10, "name": "new_x"})])
        .await
        .unwrap();
    sink.write_batch(&[json!({"id": 11, "name": "new_y"})])
        .await
        .unwrap();

    // Before commit, the destination still holds the OLD rows — writes were staged.
    assert_eq!(names(&url, "users").await, vec!["old_a", "old_b"]);

    sink.commit_overwrite().await.unwrap();

    // After commit, the destination is exactly this run's rows.
    assert_eq!(names(&url, "users").await, vec!["new_x", "new_y"]);
    assert!(
        !table_exists(&url, "users__faucet_ovw").await,
        "staging table must be dropped after commit"
    );
}

#[tokio::test]
async fn overwrite_abort_leaves_previous_data_intact() {
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await;
    seed(
        &url,
        "INSERT INTO users (id, name) VALUES (1, 'old_a'), (2, 'old_b')",
    )
    .await;

    let sink = SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
        .await
        .unwrap();

    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"id": 99, "name": "doomed"})])
        .await
        .unwrap();
    // Simulate a mid-run failure/cancel: abort instead of commit.
    assert_eq!(
        sink.overwrite_staging_exists().await.unwrap(),
        Some(true),
        "the staging probe sees the in-flight staging"
    );
    sink.abort_overwrite().await.unwrap();
    assert_eq!(
        sink.overwrite_staging_exists().await.unwrap(),
        Some(false),
        "the staging probe sees it gone after abort"
    );

    // The prior destination is completely untouched.
    assert_eq!(names(&url, "users").await, vec!["old_a", "old_b"]);
    assert!(
        !table_exists(&url, "users__faucet_ovw").await,
        "staging table must be dropped after abort"
    );
}

#[tokio::test]
async fn overwrite_works_in_json_column_mode() {
    let (_dir, url) =
        fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, data TEXT NOT NULL)").await;
    seed(
        &url,
        r#"INSERT INTO users (id, data) VALUES (1, '{"v":"old"}')"#,
    )
    .await;

    let mapping = SqliteColumnMapping::Json {
        column: "data".into(),
    };
    let sink = SqliteSink::new(overwrite_config(&url, mapping))
        .await
        .unwrap();

    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"v": "fresh1"}), json!({"v": "fresh2"})])
        .await
        .unwrap();
    sink.commit_overwrite().await.unwrap();

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let rows = sqlx::query("SELECT data FROM users ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    let payloads: Vec<Value> = rows
        .iter()
        .map(|r| serde_json::from_str(&r.get::<String, _>("data")).unwrap())
        .collect();
    pool.close().await;
    assert_eq!(
        payloads,
        vec![json!({"v": "fresh1"}), json!({"v": "fresh2"})]
    );
}

#[tokio::test]
async fn overwrite_begin_errors_when_target_missing() {
    // With `create_table: false` overwrite never creates the target — begin
    // must fail clearly rather than silently creating an empty staging clone.
    let (_dir, url) = fresh_db("CREATE TABLE unrelated (id INTEGER)").await;
    let mut cfg = overwrite_config(&url, SqliteColumnMapping::AutoMap);
    cfg.create_table = false;
    let sink = SqliteSink::new(cfg).await.unwrap();
    let err = sink.begin_overwrite().await.unwrap_err();
    assert!(
        err.to_string().contains("staging"),
        "expected a staging-creation error, got: {err}"
    );
}

#[tokio::test]
async fn overwrite_reported_in_supported_write_modes() {
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await;
    let sink = SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
        .await
        .unwrap();
    assert!(sink.supported_write_modes().contains(&WriteMode::Overwrite));
    assert!(sink.is_overwrite());
}

#[tokio::test]
async fn overwrite_on_a_fresh_database_creates_then_swaps() {
    // #676. The CLI runs begin, the writes and the commit on *different* sink
    // instances, so each step here gets its own sink: nothing may ride on
    // instance memory.
    let (_dir, url) = fresh_db("CREATE TABLE unrelated (id INTEGER)").await;
    let sink = || SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap));

    sink().await.unwrap().begin_overwrite().await.unwrap();
    sink()
        .await
        .unwrap()
        .write_batch(&[json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})])
        .await
        .unwrap();
    assert!(
        !table_exists(&url, "users").await,
        "a first run stages too: the target appears only at commit"
    );
    sink().await.unwrap().commit_overwrite().await.unwrap();
    assert_eq!(names(&url, "users").await, vec!["a", "b"]);
    assert!(!table_exists(&url, "users__faucet_ovw").await);

    sink().await.unwrap().begin_overwrite().await.unwrap();
    sink()
        .await
        .unwrap()
        .write_batch(&[json!({"id": 3, "name": "c"})])
        .await
        .unwrap();
    assert_eq!(
        names(&url, "users").await,
        vec!["a", "b"],
        "second run is staged"
    );
    sink().await.unwrap().commit_overwrite().await.unwrap();
    assert_eq!(names(&url, "users").await, vec!["c"]);
}

#[tokio::test]
async fn aborted_first_overwrite_leaves_no_table_behind() {
    let (_dir, url) = fresh_db("CREATE TABLE unrelated (id INTEGER)").await;
    let sink = || SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap));
    sink().await.unwrap().begin_overwrite().await.unwrap();
    sink()
        .await
        .unwrap()
        .write_batch(&[json!({"id": 1, "name": "a"})])
        .await
        .unwrap();
    sink().await.unwrap().abort_overwrite().await.unwrap();
    assert!(!table_exists(&url, "users").await);
    assert!(!table_exists(&url, "users__faucet_ovw").await);
}

#[tokio::test]
async fn first_overwrite_that_writes_nothing_creates_no_table() {
    let (_dir, url) = fresh_db("CREATE TABLE unrelated (id INTEGER)").await;
    let sink = SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
        .await
        .unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.commit_overwrite().await.unwrap();
    assert!(!table_exists(&url, "users").await);
}

/// #789 SQL-43: staging is built from the target's own definition, so a
/// `NOT NULL DEFAULT` column the records do not carry keeps its default and a
/// generated column is computed — a `CREATE TABLE … AS SELECT` clone dropped
/// both, and the swap then failed or nulled the column.
#[tokio::test]
async fn overwrite_keeps_defaults_and_generated_columns() {
    let (_dir, url) = fresh_db(
        "CREATE TABLE \"users\" (id INTEGER PRIMARY KEY, name TEXT, \
         status TEXT NOT NULL DEFAULT 'new', note TEXT DEFAULT 'n/a', \
         name_len INT GENERATED ALWAYS AS (length(name)) VIRTUAL)",
    )
    .await;
    seed(
        &url,
        "INSERT INTO users (id, name, status) VALUES (1, 'old', 'done')",
    )
    .await;
    let sink = SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
        .await
        .unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"id": 2, "name": "abcd"})])
        .await
        .unwrap();
    sink.commit_overwrite().await.unwrap();

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let row = sqlx::query("SELECT id, status, note, name_len FROM users")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(row.get::<i64, _>("id"), 2);
    assert_eq!(row.get::<String, _>("status"), "new");
    assert_eq!(row.get::<String, _>("note"), "n/a");
    assert_eq!(row.get::<i64, _>("name_len"), 4);
    pool.close().await;
}

/// #789 SQL-43: a target another table references by foreign key is refused —
/// the swap's delete-and-refill would cascade into (or break) that table.
#[tokio::test]
async fn overwrite_refuses_a_target_referenced_by_a_foreign_key() {
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await;
    seed(
        &url,
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, \
         user_id INTEGER REFERENCES users(id) ON DELETE CASCADE)",
    )
    .await;
    seed(&url, "INSERT INTO users VALUES (1, 'a')").await;
    seed(&url, "INSERT INTO orders VALUES (10, 1)").await;

    let sink = SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
        .await
        .unwrap();
    let err = sink.begin_overwrite().await.unwrap_err().to_string();
    assert!(err.contains("orders"), "{err}");
    assert_eq!(names(&url, "users").await, vec!["a"]);
}

/// #789 SQL-20: in JSON-column mode the physical columns are not the record's
/// fields, so the sink reports no drift baseline instead of one that strips
/// every field.
#[tokio::test]
async fn json_column_mode_reports_no_drift_baseline() {
    let (_dir, url) =
        fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, data TEXT NOT NULL)").await;
    let mut cfg = overwrite_config(&url, SqliteColumnMapping::default());
    cfg.write = WriteSpec::default();
    let sink = SqliteSink::new(cfg).await.unwrap();
    assert!(sink.current_schema().await.unwrap().is_none());
    let auto = SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
        .await
        .unwrap();
    assert!(auto.current_schema().await.unwrap().is_some());
}

/// Two overwrite runs of one table at once (#930): each run's begin, writer
/// and commit instances share its run token, so neither begin drops the
/// other's staging and neither commit swaps in the other's rows — the table
/// ends holding exactly the last committed run's rows. A begin also sweeps
/// staging a crashed run abandoned long ago, but never a live run's.
#[tokio::test]
async fn concurrent_overwrite_runs_keep_their_own_rows() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER, name TEXT)").await;
    seed(&url, "INSERT INTO users VALUES (0, 'old')").await;
    let abandoned = "users__faucet_ovw_10000000aaaaaa";
    seed(
        &url,
        &format!("CREATE TABLE {abandoned} (id INTEGER, name TEXT)"),
    )
    .await;
    let cfg = || overwrite_config(&url, SqliteColumnMapping::AutoMap);
    let (a, b) = (new_overwrite_run_token(), new_overwrite_run_token());
    let sink = |token: String| {
        let cfg = cfg();
        async move {
            SqliteSink::new(cfg)
                .await
                .unwrap()
                .with_overwrite_run(&token)
                .unwrap()
        }
    };

    sink(a.clone()).await.begin_overwrite().await.unwrap();
    sink(b.clone()).await.begin_overwrite().await.unwrap();
    assert!(
        !table_exists(&url, abandoned).await,
        "an abandoned staging is swept"
    );
    let writer_a = sink(a.clone()).await;
    let writer_b = sink(b.clone()).await;
    writer_a
        .write_batch(&[
            json!({"id": 1, "name": "a1"}),
            json!({"id": 2, "name": "a2"}),
        ])
        .await
        .unwrap();
    writer_b
        .write_batch(&[json!({"id": 3, "name": "b1"})])
        .await
        .unwrap();
    writer_a
        .write_batch(&[json!({"id": 4, "name": "a3"})])
        .await
        .unwrap();
    writer_a.flush().await.unwrap();
    writer_b.flush().await.unwrap();

    sink(a.clone()).await.commit_overwrite().await.unwrap();
    assert_eq!(names(&url, "users").await, ["a1", "a2", "a3"]);
    assert!(table_exists(&url, &format!("users__faucet_ovw_{b}")).await);
    sink(b.clone()).await.commit_overwrite().await.unwrap();
    assert_eq!(names(&url, "users").await, ["b1"]);
    for t in [&a, &b] {
        assert!(!table_exists(&url, &format!("users__faucet_ovw_{t}")).await);
    }
}

/// A run whose staging another run dropped (it judged the run abandoned)
/// must not re-create it from its next page: the commit would then swap in
/// only the pages written since. The write fails and the target keeps its rows.
#[tokio::test]
async fn a_dropped_staging_is_not_recreated_from_a_page() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER, name TEXT)").await;
    seed(&url, "INSERT INTO users VALUES (0, 'old')").await;
    let token = new_overwrite_run_token();
    let sink = || async {
        SqliteSink::new(overwrite_config(&url, SqliteColumnMapping::AutoMap))
            .await
            .unwrap()
            .with_overwrite_run(&token)
            .unwrap()
    };
    sink().await.begin_overwrite().await.unwrap();
    seed(&url, &format!("DROP TABLE users__faucet_ovw_{token}")).await;
    let err = sink()
        .await
        .write_batch(&[json!({"id": 1, "name": "late"})])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(&format!(
            "overwrite staging 'users__faucet_ovw_{token}' is missing"
        )),
        "{err}"
    );
    assert!(!table_exists(&url, &format!("users__faucet_ovw_{token}")).await);
    assert_eq!(names(&url, "users").await, ["old"]);
}

#[tokio::test]
async fn a_foreign_key_added_after_staging_refuses_the_swap() {
    // R57: staging checks referencing tables once; the swap must recheck under
    // its write lock or the DELETE cascades into a child created in between.
    use faucet_core::Sink;
    let dir = tempfile::TempDir::new().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, v TEXT)",
        "INSERT INTO parent VALUES (1, 'old')",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
    }
    let mut c = faucet_sink_sqlite::SqliteSinkConfig::new(&url, "parent")
        .column_mapping(faucet_sink_sqlite::SqliteColumnMapping::AutoMap);
    c.write.write_mode = faucet_core::WriteMode::Overwrite;
    let sink = faucet_sink_sqlite::SqliteSink::new(c).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[serde_json::json!({"id": 2, "v": "new"})])
        .await
        .unwrap();
    for sql in [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE child (pid INTEGER REFERENCES parent(id) ON DELETE CASCADE)",
        "INSERT INTO child VALUES (1)",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
    }
    let err = sink.commit_overwrite().await.unwrap_err().to_string();
    assert!(err.contains("child"), "{err}");
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM child")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 1, "the child survived");
    let (v,): (String,) = sqlx::query_as("SELECT v FROM parent WHERE id = 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(v, "old", "the destination is unchanged");
}

/// SQLite table names are case-insensitive: a config spelling `Users` over an
/// existing `users` finds it (no "missing table" refusal with `create_table:
/// false`, and an overwrite stages and swaps the existing table).
#[tokio::test]
async fn a_table_name_in_another_case_finds_the_existing_table() {
    let (_dir, url) = fresh_db("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await;
    seed(&url, "INSERT INTO users (id, name) VALUES (1, 'old_a')").await;

    let mut cfg = overwrite_config(&url, SqliteColumnMapping::AutoMap);
    cfg.table_name = "Users".to_string();
    cfg.write = WriteSpec::default();
    cfg.create_table = false;
    let sink = SqliteSink::new(cfg).await.unwrap();
    sink.write_batch(&[json!({"id": 2, "name": "new_b"})])
        .await
        .expect("the existing table is found despite the case");
    sink.flush().await.unwrap();
    assert_eq!(names(&url, "users").await, vec!["old_a", "new_b"]);

    let mut cfg = overwrite_config(&url, SqliteColumnMapping::AutoMap);
    cfg.table_name = "USERS".to_string();
    let sink = SqliteSink::new(cfg).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"id": 9, "name": "only"})])
        .await
        .unwrap();
    sink.commit_overwrite().await.unwrap();
    assert_eq!(names(&url, "users").await, vec!["only"]);
}
