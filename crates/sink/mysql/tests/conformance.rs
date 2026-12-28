//! Runs the reusable `faucet-conformance` battery against the real MySQL sink.
//!
//! - check 1 `assert_config_schema_valid_value` — static, no Docker; passing it
//!   is the Tier-1 (supported) criterion.
//! - check 4 `assert_idempotent_replay` — the atomic-watermark path
//!   (`write_batch_idempotent` + `last_committed_token`) leaves no duplicates.
//! - check 5 `assert_capabilities_truthful` — the advertised idempotent /
//!   upsert / schema-evolution capabilities all hold.
//!
//! Checks 4 and 5 boot a keyed upsert sink against a real MySQL container, so
//! they require Docker.

use faucet_conformance::assert_config_schema_valid_value;
use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_mysql::{MysqlColumnMapping, MysqlSink, MysqlSinkConfig};
use std::sync::OnceLock;
use testcontainers::ContainerAsync;
use testcontainers_modules::mysql::Mysql;
use tokio::sync::Semaphore;

#[test]
fn conformance_config_schema_valid() {
    let schema =
        serde_json::to_value(schemars::schema_for!(faucet_sink_mysql::MysqlSinkConfig)).unwrap();
    assert_config_schema_valid_value(&schema, "mysql");
}

/// Bounds concurrent MySQL container startups (see `exactly_once_upsert.rs`).
fn startup_limit() -> &'static Semaphore {
    static SEM: OnceLock<Semaphore> = OnceLock::new();
    SEM.get_or_init(|| Semaphore::new(2))
}

/// A fresh container with a keyed table `t(id PK, v)` and an upsert-mode MySQL
/// sink pointed at it. Holds the startup permit for the container's lifetime by
/// returning it alongside the container.
async fn fresh_sink() -> (
    ContainerAsync<Mysql>,
    tokio::sync::SemaphorePermit<'static>,
    String,
    MysqlSink,
) {
    let permit = startup_limit()
        .acquire()
        .await
        .expect("startup semaphore closed");
    let container: ContainerAsync<Mysql> =
        faucet_conformance::containers::start(Mysql::default).await;
    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mysql port");
    let url = format!("mysql://root@127.0.0.1:{port}/test");

    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool connect");
    sqlx::query("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)")
        .execute(&pool)
        .await
        .expect("create table");
    pool.close().await;

    let mut cfg = MysqlSinkConfig::new(&url, "t").column_mapping(MysqlColumnMapping::AutoMap);
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: Some(DeleteMarker {
            field: "__op".to_string(),
            values: vec!["d".to_string()],
        }),
        rollback: None,
    };
    let sink = MysqlSink::new(cfg).await.expect("sink");
    faucet_conformance::assert_batch_atomicity_declared(&sink);
    (container, permit, url, sink)
}

async fn count_rows(url: &str) -> usize {
    use sqlx::Row;
    let pool = sqlx::MySqlPool::connect(url).await.expect("pool connect");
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
    let pool = sqlx::MySqlPool::connect(url).await.expect("pool connect");
    sqlx::query("DELETE FROM t")
        .execute(&pool)
        .await
        .expect("reset rows");
    pool.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_idempotent_replay() {
    let (_container, _permit, url, sink) = fresh_sink().await;
    // Check 10: connector_name is non-empty.
    faucet_conformance::assert_connector_name_nonempty_value(
        sink.connector_name(),
        sink.connector_name(),
    );
    assert_eq!(sink.connector_name(), "mysql");
    faucet_conformance::assert_idempotent_replay(&sink, || {
        let url = url.clone();
        async move { count_rows(&url).await }
    })
    .await;
    // Check 8: schema evolution is effective (add-column surfaces in a fresh
    // current_schema()). Independent of row state, so it can follow the replay.
    faucet_conformance::assert_schema_evolution_effective(&sink).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_capabilities_truthful() {
    let (_container, _permit, url, sink) = fresh_sink().await;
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
            let pool = sqlx::MySqlPool::connect(url).await.expect("readback pool");
            sqlx::query_scalar::<_, String>("SELECT v FROM t WHERE id = ?")
                .bind(id)
                .fetch_optional(&pool)
                .await
                .expect("readback")
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_call_deadline() {
    // A table another session holds locked stands in for a hung backend (#880).
    let (_container, _permit, url, first) = fresh_sink().await;
    let mut cfg = MysqlSinkConfig::new(&url, "t").column_mapping(MysqlColumnMapping::AutoMap);
    cfg.write_timeout_secs = 0;
    let second = MysqlSink::new(cfg).await.expect("sink");
    let mut lock = <sqlx::MySqlConnection as sqlx::Connection>::connect(&url)
        .await
        .expect("lock connection");
    sqlx::Executor::execute(&mut lock, "LOCK TABLES t WRITE")
        .await
        .expect("lock");
    let built = std::sync::Mutex::new(vec![first, second]);
    faucet_conformance::calls::assert_sink_call_deadline(
        || built.lock().unwrap().pop().unwrap(),
        &[serde_json::json!({"id": 1, "v": "a"})],
    )
    .await;
}

/// The capabilities the sink declares beyond its descriptor (#878): truthful
/// per-row outcomes, a replay-safe keyed write, an atomic keyed batch (strict
/// mode rejects a non-numeric `BIGINT`, failing the transaction) and the
/// overwrite lifecycle.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_capabilities() {
    let (_container, _permit, url, sink) = fresh_sink().await;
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
            serde_json::json!({"id": 961, "v": "kept only if the batch is torn"}),
            serde_json::json!({"id": "not a number", "v": "x"}),
        ],
    )
    .await;

    let mut cfg = MysqlSinkConfig::new(&url, "t").column_mapping(MysqlColumnMapping::AutoMap);
    cfg.write.write_mode = WriteMode::Overwrite;
    let overwrite = MysqlSink::new(cfg).await.expect("overwrite sink");
    faucet_conformance::assert_overwrite_lifecycle(&overwrite, count).await;
}

/// RFC 0014: the sink runs on the SQL family driver, so its capabilities follow
/// the driver's primitives and its four write paths agree — for the keyed
/// mode and for a JSON-column append, where cleanup and rollback are off.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_driver_declarations_and_row_paths() {
    let (_container, _permit, url, sink) = fresh_sink().await;
    faucet_conformance::assert_driver_declarations_truthful(&sink).await;
    faucet_conformance::assert_driver_row_paths_agree(&sink).await;

    let json = MysqlSink::new(MysqlSinkConfig::new(&url, "jd").column_mapping(
        MysqlColumnMapping::Json {
            column: "data".into(),
        },
    ))
    .await
    .expect("json sink");
    assert!(!json.supports_cleanup() && !json.supports_rollback());
    // No key columns and nothing to evolve: append and overwrite only.
    assert_eq!(
        json.supported_write_modes(),
        &[WriteMode::Append, WriteMode::Overwrite]
    );
    assert!(!json.supports_schema_evolution());
    assert_eq!(
        json.capabilities().schema_report(),
        faucet_core::SchemaReport::Schemaless
    );
    faucet_conformance::assert_descriptor_matches_sink(
        &faucet_sink_mysql::DESCRIPTOR,
        "mysql",
        &serde_json::json!({
            "connection_url": url, "table_name": "jd",
            "column_mapping": {"json": {"column": "data"}}
        }),
        &json,
    );
    faucet_conformance::assert_driver_declarations_truthful(&json).await;
    faucet_conformance::assert_driver_row_paths_agree(&json).await;
}

/// The ids `table` holds.
async fn ids_in(url: String, table: &'static str) -> Vec<i64> {
    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool connect");
    let ids: Vec<i64> = sqlx::query_scalar(&format!("SELECT id FROM {table} ORDER BY id"))
        .fetch_all(&pool)
        .await
        .expect("select ids");
    pool.close().await;
    ids
}

/// Checks 23 and 24: scoped cleanup deletes only the unwritten rows of its
/// scope, and rollback deletes exactly the run's rows.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_cleanup_scoped_and_rollback_truthful() {
    let (_container, _permit, url, _sink) = fresh_sink().await;
    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool connect");
    for ddl in [
        "CREATE TABLE c (id BIGINT PRIMARY KEY, tenant VARCHAR(64), v TEXT)",
        "CREATE TABLE r (id BIGINT PRIMARY KEY, v TEXT, _faucet_run_id VARCHAR(255))",
    ] {
        sqlx::query(ddl).execute(&pool).await.expect("create table");
    }
    pool.close().await;

    let mut cfg = MysqlSinkConfig::new(&url, "c").column_mapping(MysqlColumnMapping::AutoMap);
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    };
    let sink = MysqlSink::new(cfg).await.expect("cleanup sink");
    faucet_conformance::assert_cleanup_scoped(&sink, "tenant", || ids_in(url.clone(), "c")).await;

    let cfg = MysqlSinkConfig::new(&url, "r").column_mapping(MysqlColumnMapping::AutoMap);
    let sink = MysqlSink::new(cfg).await.expect("rollback sink");
    faucet_conformance::assert_rollback_truthful(&sink, "_faucet_run_id", || {
        ids_in(url.clone(), "r")
    })
    .await;
}

async fn mysql_types(url: String, table: &'static str) -> Vec<(String, String)> {
    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool connect");
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT CAST(COLUMN_NAME AS CHAR), CAST(COLUMN_TYPE AS CHAR) \
         FROM INFORMATION_SCHEMA.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
    )
    .bind(table)
    .fetch_all(&pool)
    .await
    .expect("columns");
    pool.close().await;
    rows
}

const MYSQL_DECLARED: &[(&str, &str)] = &[
    ("id", "bigint"),
    ("amount", "decimal(12,2)"),
    ("day", "date"),
    ("at", "datetime(6)"),
];

/// Check 26: a declaration creates the table, typed, for an empty run; the
/// sink's session runs at `+05:30` and every rendering of the instant (`Z`,
/// `+00:00`, `+05:30`) lands as the same UTC wall-clock time (#975).
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_types_create() {
    let (_container, _permit, url, _sink) = fresh_sink().await;
    let session = format!("{url}?timezone=%2B05:30");
    let cfg = MysqlSinkConfig::new(&session, "typed").column_mapping(MysqlColumnMapping::AutoMap);
    let sink = MysqlSink::new(cfg).await.expect("sink");
    let read_at = || async {
        let pool = sqlx::MySqlPool::connect(&url).await.expect("pool connect");
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT CAST(DATE_FORMAT(at, '%Y-%m-%dT%H:%i:%s.%fZ') AS CHAR) FROM typed ORDER BY id",
        )
        .fetch_all(&pool)
        .await
        .expect("select");
        pool.close().await;
        rows.into_iter().map(|(at,)| at).collect()
    };
    faucet_conformance::assert_declared_instants_exact(
        &sink,
        MYSQL_DECLARED,
        || mysql_types(url.clone(), "typed"),
        read_at,
    )
    .await;
}

/// Check 27 (#975): a zero-row first overwrite leaves the empty typed table.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_overwrite_empty_run() {
    let (_container, _permit, url, _sink) = fresh_sink().await;
    let make = |n: usize| {
        let url = url.clone();
        async move {
            let mut cfg = MysqlSinkConfig::new(&url, format!("o{n}"))
                .column_mapping(MysqlColumnMapping::AutoMap);
            cfg.write.write_mode = WriteMode::Overwrite;
            Box::new(MysqlSink::new(cfg).await.expect("sink")) as Box<dyn Sink>
        }
    };
    faucet_conformance::assert_declared_overwrite_empty_run(make, MYSQL_DECLARED, |n| {
        mysql_types(url.clone(), if n == 0 { "o0" } else { "o1" })
    })
    .await;
}
