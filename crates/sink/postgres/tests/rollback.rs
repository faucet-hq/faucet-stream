//! Integration tests for run rollback on the PostgreSQL sink (#706): the
//! before-image journal written in the upsert transaction, the kept previous
//! table of an overwrite, the per-mode undo, the later-run conflict guard,
//! and the exactly-once watermark rewind.
//!
//! Requires Docker; each test boots its own container.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_core::rollback::{RollbackMode, RollbackOptions, RollbackWriteSpec};
use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_postgres::{PostgresColumnMapping, PostgresSink, PostgresSinkConfig};
use serde_json::{Value, json};
use sqlx::Row;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;

const RUN_COL: &str = "_faucet_run_id";

async fn start_postgres() -> (ContainerAsync<Postgres>, String) {
    let container: ContainerAsync<Postgres> =
        faucet_conformance::containers::start(|| Postgres::default().with_tag("16-alpine")).await;
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("postgres port");
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    (container, url)
}

async fn exec(url: &str, sql: &str) {
    let pool = sqlx::PgPool::connect(url).await.expect("pool");
    sqlx::query(sql).execute(&pool).await.expect("exec");
    pool.close().await;
}

/// `(id, name, run)` rows of `users`, ordered by id.
async fn rows(url: &str) -> Vec<(i32, String, Option<String>)> {
    let pool = sqlx::PgPool::connect(url).await.expect("pool");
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

async fn scalar(url: &str, sql: &str) -> i64 {
    let pool = sqlx::PgPool::connect(url).await.expect("pool");
    let n: i64 = sqlx::query_scalar(sql)
        .fetch_one(&pool)
        .await
        .expect("scalar");
    pool.close().await;
    n
}

async fn table_exists(url: &str, table: &str) -> bool {
    scalar(
        url,
        &format!("SELECT count(*) FROM pg_tables WHERE tablename = '{table}'"),
    )
    .await
        == 1
}

fn rollback_spec(run_id: &str, journal: bool, keep_previous: bool) -> RollbackWriteSpec {
    RollbackWriteSpec {
        run_id: run_id.into(),
        run_id_column: RUN_COL.into(),
        journal,
        keep_previous,
    }
}

fn config(url: &str, write: WriteSpec) -> PostgresSinkConfig {
    let mut c =
        PostgresSinkConfig::new(url, "users").column_mapping(PostgresColumnMapping::AutoMap);
    c.write = write;
    c
}

fn upsert_config(url: &str, run_id: &str) -> PostgresSinkConfig {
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
    "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, _faucet_run_id TEXT)";

fn user(id: i32, name: &str, run: &str) -> Value {
    json!({"id": id, "name": name, RUN_COL: run})
}

#[tokio::test]
async fn append_rollback_deletes_only_the_runs_rows() {
    let (_c, url) = start_postgres().await;
    exec(
        &url,
        "CREATE TABLE users (id INT, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let sink = PostgresSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    sink.write_batch(&[user(1, "a", "r1"), user(2, "b", "r1"), user(3, "c", "r0")])
        .await
        .unwrap();
    let mut dry = opts(RollbackMode::Append);
    dry.dry_run = true;
    let out = sink.rollback_run("r1", &dry).await.unwrap();
    assert_eq!((out.deleted, out.applied), (2, false), "{out:?}");
    assert_eq!(rows(&url).await.len(), 3);
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap();
    assert_eq!((out.deleted, out.applied), (2, true), "{out:?}");
    assert_eq!(rows(&url).await, vec![(3, "c".into(), Some("r0".into()))]);
    let again = sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap();
    // A repeat of a committed undo is answered from its tombstone.
    assert!(again.applied, "{again:?}");
    assert!(again.note.unwrap().contains("already undone"));
}

#[tokio::test]
async fn upsert_rollback_restores_before_images_with_typed_columns() {
    let (_c, url) = start_postgres().await;
    exec(
        &url,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, _faucet_run_id TEXT, \
         score NUMERIC(6,2), joined TIMESTAMPTZ, tags JSONB)",
    )
    .await;
    exec(
        &url,
        "INSERT INTO users VALUES (1, 'old-1', 'r0', 1.50, '2026-01-01T00:00:00Z', '{\"a\":1}'), \
         (2, 'old-2', 'r0', 2.25, '2026-01-02T00:00:00Z', '[1,2]')",
    )
    .await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    // Change 1, delete 2, create 3; touch 1 again on a second page so the
    // journal must keep the *first* image.
    sink.write_batch(&[
        json!({"id": 1, "name": "new-1", RUN_COL: "r1", "score": 9.99}),
        json!({"id": 2, "__op": "d"}),
        json!({"id": 3, "name": "new-3", RUN_COL: "r1"}),
    ])
    .await
    .unwrap();
    sink.write_batch(&[json!({"id": 1, "name": "newer-1", RUN_COL: "r1"})])
        .await
        .unwrap();
    assert_eq!(
        scalar(&url, "SELECT count(*) FROM _faucet_run_journal").await,
        3
    );
    assert_eq!(
        scalar(
            &url,
            "SELECT count(*) FROM _faucet_run_journal WHERE before_json IS NULL"
        )
        .await,
        1,
        "the created key journals a null image"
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
    // Typed columns round-trip through the JSON before-image.
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let r = sqlx::query(
        "SELECT score::text AS s, joined::text AS j, tags::text AS t FROM users WHERE id = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(r.get::<String, _>("s"), "1.50");
    assert!(r.get::<String, _>("j").starts_with("2026-01-01"));
    assert_eq!(r.get::<String, _>("t"), "{\"a\": 1}");
    pool.close().await;
    // The run's before-images are gone; what remains is its undo tombstone.
    assert_eq!(
        scalar(&url, "SELECT count(*) FROM _faucet_run_journal").await,
        1
    );
}

#[tokio::test]
async fn upsert_rollback_is_blocked_by_a_later_run_unless_forced() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "new-1", "r1"), user(2, "new-2", "r1")])
        .await
        .unwrap();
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
    assert_eq!(rows(&url).await.len(), 2, "blocked: untouched");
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
async fn another_rows_journaled_delete_blocks_a_rollback_without_later_runs() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "new-1", "r1")]).await.unwrap();
    let other = PostgresSink::new(upsert_config(&url, "other-row-run"))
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
        scalar(&url, "SELECT count(*) FROM users").await,
        0,
        "blocked: nothing resurrected"
    );
    let mut forced = opts(RollbackMode::Upsert);
    forced.force = true;
    let out = sink.rollback_run("r1", &forced).await.unwrap();
    assert_eq!((out.restored, out.applied), (1, true), "{out:?}");
    assert_eq!(scalar(&url, "SELECT count(*) FROM users").await, 1);
}

#[tokio::test]
async fn a_key_a_later_run_deleted_is_a_conflict_not_a_resurrection() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "new-1", "r1")]).await.unwrap();
    // A later run deleted key 1 (its journal holds the key).
    let r2 = PostgresSink::new(upsert_config(&url, "r2")).await.unwrap();
    r2.write_batch(&[json!({"id": 1, "__op": "d"})])
        .await
        .unwrap();
    let mut later = opts(RollbackMode::Upsert);
    later.later_runs = true;
    let out = sink.rollback_run("r1", &later).await.unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false), "{out:?}");
    assert!(rows(&url).await.is_empty(), "blocked: nothing resurrected");
}

#[tokio::test]
async fn idempotent_and_partial_writes_journal_and_forget_clears() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch_idempotent(&[user(1, "new-1", "r1")], "scope", "t1")
        .await
        .unwrap();
    let outcomes = sink
        .write_batch_partial(&[user(2, "b", "r1"), json!({"name": "no key"})])
        .await
        .unwrap();
    assert!(outcomes[0].is_ok() && outcomes[1].is_err());
    assert_eq!(
        scalar(&url, "SELECT count(*) FROM _faucet_run_journal").await,
        2
    );
    sink.forget_run("r1").await.unwrap();
    assert_eq!(
        scalar(&url, "SELECT count(*) FROM _faucet_run_journal").await,
        0
    );
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.note.unwrap().contains("no journal rows"));
    assert_eq!(rows(&url).await.len(), 2, "forgotten: the rows stay");
}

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
    let sink = PostgresSink::new(cfg).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(page).await.unwrap();
    sink.commit_overwrite().await.unwrap();
}

#[tokio::test]
async fn overwrite_rollback_swaps_the_previous_table_back() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    exec(
        &url,
        "INSERT INTO users VALUES (1, 'old-1', 'r0'), (2, 'old-2', 'r0')",
    )
    .await;
    overwrite_run(&url, "r1", true, &[user(9, "new-9", "r1")]).await;
    assert!(table_exists(&url, "users__faucet_prev").await);
    assert_eq!(rows(&url).await.len(), 1);
    let sink = PostgresSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    let mut dry = opts(RollbackMode::Overwrite);
    dry.dry_run = true;
    let out = sink.rollback_run("r1", &dry).await.unwrap();
    assert_eq!((out.restored, out.applied), (2, false), "{out:?}");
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

    // A new run id: r1 was undone above, and its tombstone answers repeats.
    // A second overwrite by another run blocks r4's rollback (the kept copy is
    // now r4's output, not its input) unless forced.
    overwrite_run(&url, "r4", true, &[user(5, "r4-row", "r4")]).await;
    overwrite_run(&url, "r2", true, &[user(6, "r2-row", "r2")]).await;
    let out = sink
        .rollback_run("r4", &opts(RollbackMode::Overwrite))
        .await
        .unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false), "{out:?}");
    let mut force = opts(RollbackMode::Overwrite);
    force.force = true;
    let out = sink.rollback_run("r4", &force).await.unwrap();
    assert!(out.applied);
    assert_eq!(rows(&url).await[0].1, "r4-row");
    // Without keep_previous nothing is kept.
    overwrite_run(&url, "r3", false, &[user(7, "x", "r3")]).await;
    assert!(!table_exists(&url, "users__faucet_prev").await);
}

#[tokio::test]
async fn capability_readback_and_token_rewind() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    let sink = PostgresSink::new(config(&url, WriteSpec::default()))
        .await
        .unwrap();
    assert!(sink.supports_rollback());
    let (kind, cfg) = sink.readback_source().expect("readback");
    assert_eq!(kind, "postgres");
    assert_eq!(cfg["query"], "SELECT * FROM \"users\"");
    assert_eq!(cfg["connection_url"], url);

    let mut jsonb = config(&url, WriteSpec::default());
    jsonb.column_mapping = PostgresColumnMapping::Jsonb {
        column: "data".into(),
    };
    jsonb.table_name = "blobs".into();
    let jsonb_sink = PostgresSink::new(jsonb).await.unwrap();
    assert!(!jsonb_sink.supports_rollback());
    assert!(jsonb_sink.readback_source().is_none());
    let err = jsonb_sink
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("auto_map"), "{err}");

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

    // A missing table is nothing to undo; an append rollback needs the column.
    let missing = PostgresSink::new(
        PostgresSinkConfig::new(&url, "nope").column_mapping(PostgresColumnMapping::AutoMap),
    )
    .await
    .unwrap();
    let out = missing
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap();
    assert!(out.note.unwrap().contains("does not exist"));
    exec(&url, "CREATE TABLE plain (id INT, name TEXT)").await;
    let plain = PostgresSink::new(
        PostgresSinkConfig::new(&url, "plain").column_mapping(PostgresColumnMapping::AutoMap),
    )
    .await
    .unwrap();
    let err = plain
        .rollback_run("r1", &opts(RollbackMode::Append))
        .await
        .unwrap_err();
    assert!(err.to_string().contains(RUN_COL), "{err}");
}

/// #789 SQL-32: a pre-existing row whose stored key text differs from the
/// record's (an uppercase UUID into a `uuid` column) is restored, not deleted
/// as if the run had created it.
#[tokio::test]
async fn rollback_restores_a_row_whose_key_text_differs_from_the_record() {
    let (_c, url) = start_postgres().await;
    exec(
        &url,
        "CREATE TABLE users (id UUID PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    exec(
        &url,
        "INSERT INTO users VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'old', 'r0')",
    )
    .await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[json!({
        "id": "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
        "name": "new",
        RUN_COL: "r1"
    })])
    .await
    .unwrap();
    assert_eq!(
        scalar(
            &url,
            "SELECT count(*) FROM _faucet_run_journal WHERE before_json IS NULL"
        )
        .await,
        0,
        "the existing row's image is journaled"
    );
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert_eq!((out.deleted, out.restored), (0, 1), "{out:?}");
    assert_eq!(
        scalar(&url, "SELECT count(*) FROM users WHERE name = 'old'").await,
        1
    );
}

/// A rollback-enabled scoped cleanup journals the rows it deletes in its
/// transaction, so rolling the run back restores them (#706).
#[tokio::test]
async fn scoped_cleanup_deletes_are_journaled_and_restored_by_rollback() {
    let (_c, url) = start_postgres().await;
    exec(
        &url,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, _faucet_run_id TEXT, team INT)",
    )
    .await;
    exec(
        &url,
        "INSERT INTO users VALUES (1, 'keep', 'r0', 7), (2, 'stale', 'r0', 7), (3, 'other', 'r0', 8)",
    )
    .await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    let page = [json!({"id": 1, "name": "keep-new", RUN_COL: "r1", "team": 7})];
    sink.write_batch(&page).await.unwrap();
    let policy = faucet_core::CleanupPolicy::new(
        std::collections::BTreeMap::from([("team".to_string(), json!(7))]),
        vec!["id".to_string()],
        1000,
    )
    .unwrap();
    let mut seen = faucet_core::SeenKeys::new();
    seen.record_page(&page, &policy.key, policy.max_keys);
    let deleted = sink.cleanup_scope(&policy.scope, &seen).await.unwrap();
    assert_eq!(deleted, 1, "only the unwritten row inside the scope");
    assert_eq!(
        scalar(
            &url,
            "SELECT count(*) FROM _faucet_run_journal WHERE before_json IS NOT NULL"
        )
        .await,
        2,
        "the upserted row and the cleaned-up row both journal a before-image"
    );

    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.applied, "{out:?}");
    assert_eq!(
        rows(&url).await,
        vec![
            (1, "keep".into(), Some("r0".into())),
            (2, "stale".into(), Some("r0".into())),
            (3, "other".into(), Some("r0".into())),
        ],
        "the cleaned-up row is back and the upsert is undone"
    );
}

/// A scoped (windowed) overwrite replaced only its window, so rolling it back
/// is guarded and restored over the window alone: rows outside it carry
/// earlier runs' ids without blocking the rollback, and stay as they are.
#[tokio::test]
async fn scoped_overwrite_rollback_covers_only_the_window() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    exec(
        &url,
        "INSERT INTO users VALUES (1, 'old-1', 'r0'), (2, 'old-2', 'r0'), (10, 'outside', 'r0')",
    )
    .await;
    let mut cfg = config(
        &url,
        WriteSpec {
            write_mode: WriteMode::Overwrite,
            key: vec![],
            delete_marker: None,
            rollback: Some(rollback_spec("r1", false, true)),
        },
    );
    cfg.scope = Some(
        serde_json::from_value(json!({"window": {"column": "id", "from": 1, "to": 5}})).unwrap(),
    );
    let sink = PostgresSink::new(cfg.clone()).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[user(3, "new-3", "r1")]).await.unwrap();
    sink.commit_overwrite().await.unwrap();
    // Outside the window a later write happens; it is not the rollback's concern.
    exec(&url, "UPDATE users SET name = 'edited' WHERE id = 10").await;

    cfg.write = WriteSpec::default();
    let sink = PostgresSink::new(cfg).await.unwrap();
    let out = sink
        .rollback_run("r1", &opts(RollbackMode::Overwrite))
        .await
        .unwrap();
    assert_eq!(
        (out.conflicts, out.restored, out.applied),
        (0, 2, true),
        "{out:?}"
    );
    assert_eq!(
        rows(&url).await,
        vec![
            (1, "old-1".into(), Some("r0".into())),
            (2, "old-2".into(), Some("r0".into())),
            (10, "edited".into(), Some("r0".into())),
        ]
    );
}

/// CORE-DATA-L14: a journal an earlier release created stamps `recorded_at`
/// with `now()` in the session's zone; the next journaled write switches the
/// default to UTC once, and rows already journaled keep their stamps.
#[tokio::test]
async fn an_old_journal_switches_its_clock_default_to_utc_and_keeps_old_stamps() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    // A zone far from UTC, so a session-zone default would be visibly wrong.
    exec(
        &url,
        "ALTER DATABASE postgres SET TIMEZONE TO 'Pacific/Kiritimati'",
    )
    .await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "a", "r1")]).await.unwrap();
    // Become the old release's journal: the session-zone default, and a row
    // journaled under it.
    exec(
        &url,
        "ALTER TABLE _faucet_run_journal ALTER COLUMN recorded_at SET DEFAULT now()",
    )
    .await;
    exec(
        &url,
        "UPDATE _faucet_run_journal SET recorded_at = TIMESTAMP '2020-01-01 10:00:00'",
    )
    .await;
    let default_of = |url: String| async move {
        let pool = sqlx::PgPool::connect(&url).await.expect("pool");
        let d: String = sqlx::query_scalar(
            "SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d \
             JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum \
             WHERE d.adrelid = '_faucet_run_journal'::regclass AND a.attname = 'recorded_at'",
        )
        .fetch_one(&pool)
        .await
        .expect("default");
        pool.close().await;
        d
    };
    assert!(!default_of(url.clone()).await.to_uppercase().contains("UTC"));

    let sink = PostgresSink::new(upsert_config(&url, "r2")).await.unwrap();
    sink.write_batch(&[user(2, "b", "r2")]).await.unwrap();
    assert!(default_of(url.clone()).await.to_uppercase().contains("UTC"));
    assert_eq!(
        scalar(
            &url,
            "SELECT count(*) FROM _faucet_run_journal \
             WHERE recorded_at = TIMESTAMP '2020-01-01 10:00:00'"
        )
        .await,
        1,
        "the row journaled before the switch keeps its stamp"
    );
    assert_eq!(
        scalar(
            &url,
            "SELECT count(*) FROM _faucet_run_journal WHERE run_id = 'r2' \
             AND abs(extract(epoch FROM (recorded_at - (now() AT TIME ZONE 'UTC')))) < 120"
        )
        .await,
        1,
        "the new entry is stamped in UTC, not the session's zone"
    );
    // A second write finds the default already switched and leaves it alone.
    sink.write_batch(&[user(3, "c", "r2")]).await.unwrap();
    assert!(default_of(url).await.to_uppercase().contains("UTC"));
}

/// A journal row written before the clock switched to UTC carries a session-
/// zone stamp that can be hours ahead of a newer UTC one. The conflict check
/// must not order them by time: a later run's delete of a key the older run
/// journaled still blocks the rollback (a false block is acceptable, a missed
/// conflict is not).
#[tokio::test]
async fn a_pre_switch_journal_row_never_hides_a_later_runs_conflict() {
    let (_c, url) = start_postgres().await;
    exec(&url, CREATE_USERS).await;
    exec(
        &url,
        "ALTER DATABASE postgres SET TIMEZONE TO 'Pacific/Kiritimati'",
    )
    .await;
    exec(&url, "INSERT INTO users VALUES (1, 'old-1', 'r0')").await;
    let sink = PostgresSink::new(upsert_config(&url, "r1")).await.unwrap();
    sink.write_batch(&[user(1, "new-1", "r1")]).await.unwrap();
    // Become the earlier release's journal: no marker column, the session-zone
    // default, and r1's row stamped in the session zone (14 hours ahead).
    exec(
        &url,
        "ALTER TABLE _faucet_run_journal DROP COLUMN utc_basis",
    )
    .await;
    exec(
        &url,
        "ALTER TABLE _faucet_run_journal ALTER COLUMN recorded_at SET DEFAULT now()",
    )
    .await;
    exec(
        &url,
        "UPDATE _faucet_run_journal SET recorded_at = now() AT TIME ZONE 'Pacific/Kiritimati'",
    )
    .await;
    // This release's run r2 deletes key 1: its row is stamped in UTC, which is
    // numerically earlier than r1's.
    let r2 = PostgresSink::new(upsert_config(&url, "r2")).await.unwrap();
    r2.write_batch(&[json!({"id": 1, "__op": "d"})])
        .await
        .unwrap();
    assert_eq!(
        scalar(
            &url,
            "SELECT count(*) FROM _faucet_run_journal WHERE utc_basis IS NULL"
        )
        .await,
        1,
        "the older run's row is marked as of unknown clock"
    );
    let mut later = opts(RollbackMode::Upsert);
    later.later_runs = true;
    let out = sink.rollback_run("r1", &later).await.unwrap();
    assert_eq!((out.conflicts, out.applied), (1, false), "{out:?}");
}
