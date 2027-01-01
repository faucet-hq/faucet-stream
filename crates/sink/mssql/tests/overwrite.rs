//! Integration tests for `MssqlSink` `write_mode: overwrite` (#492) against a
//! real Microsoft SQL Server in Docker.
//!
//! Run with `cargo test -p faucet-sink-mssql --test overwrite`. Each test boots
//! a container (serialized via `SERIAL`). The lifecycle the pipeline drives is
//! `begin_overwrite` → N × `write_batch` → `commit_overwrite` (success) or
//! `abort_overwrite` (failure). The guarantees under test: writes stage until
//! the swap, a successful commit replaces the whole destination, and an abort
//! leaves the previous rows completely intact.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_common_mssql::{MssqlConnectionConfig, MssqlPool, MssqlTls, MssqlTlsMode, build_pool};
use faucet_core::{Sink, WriteMode, WriteSpec};
use faucet_sink_mssql::{MssqlColumnMapping, MssqlSink, MssqlSinkConfig, OnUnknownField};
use serde_json::json;
use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::testcontainers::ContainerAsync;

const ENCODED_PW: &str = "yourStrong%28%21%29Password";

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn start_mssql() -> (ContainerAsync<MssqlServer>, u16) {
    let container =
        faucet_conformance::containers::start(|| MssqlServer::default().with_accept_eula()).await;
    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    (container, port)
}

fn conn_cfg(port: u16) -> MssqlConnectionConfig {
    MssqlConnectionConfig {
        connection_url: Some(format!("mssql://sa:{ENCODED_PW}@127.0.0.1:{port}/master")),
        connection_string: None,
        tls: MssqlTls {
            mode: MssqlTlsMode::TrustServerCertificate,
            ca_cert_path: None,
        },
    }
}

async fn exec(pool: &MssqlPool, sql: &str) {
    let mut conn = pool.get().await.expect("checkout");
    conn.execute(sql, &[]).await.expect("execute setup sql");
}

async fn names(pool: &MssqlPool, table: &str) -> Vec<String> {
    let mut conn = pool.get().await.expect("checkout");
    let rows = conn
        .query(format!("SELECT name FROM {table} ORDER BY id"), &[])
        .await
        .expect("query")
        .into_first_result()
        .await
        .expect("result");
    rows.iter()
        .map(|r| r.get::<&str, _>("name").unwrap_or_default().to_string())
        .collect()
}

fn overwrite_cfg(cfg: &MssqlConnectionConfig) -> MssqlSinkConfig {
    let mut s = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), "dbo.t");
    s.connection.tls = cfg.tls.clone();
    s.column_mapping = MssqlColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Warn,
    };
    s.write = WriteSpec {
        write_mode: WriteMode::Overwrite,
        key: vec![],
        delete_marker: None,
        rollback: None,
    };
    s
}

#[tokio::test(flavor = "multi_thread")]
async fn overwrite_replaces_all_rows_on_commit() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.t (id INT PRIMARY KEY, name NVARCHAR(255))",
    )
    .await;
    exec(
        &pool,
        "INSERT INTO dbo.t (id, name) VALUES (1, 'old_a'), (2, 'old_b')",
    )
    .await;

    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    sink.begin_overwrite().await.expect("begin");
    sink.write_batch(&[json!({"id": 10, "name": "new_x"})])
        .await
        .expect("w1");
    sink.write_batch(&[json!({"id": 11, "name": "new_y"})])
        .await
        .expect("w2");

    // Staged: the destination still holds the OLD rows until the swap.
    assert_eq!(names(&pool, "dbo.t").await, vec!["old_a", "old_b"]);

    sink.commit_overwrite().await.expect("commit");
    assert_eq!(names(&pool, "dbo.t").await, vec!["new_x", "new_y"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn overwrite_abort_leaves_previous_data_intact() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.t (id INT PRIMARY KEY, name NVARCHAR(255))",
    )
    .await;
    exec(
        &pool,
        "INSERT INTO dbo.t (id, name) VALUES (1, 'old_a'), (2, 'old_b')",
    )
    .await;

    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    sink.begin_overwrite().await.expect("begin");
    sink.write_batch(&[json!({"id": 99, "name": "doomed"})])
        .await
        .expect("w");
    assert_eq!(
        sink.overwrite_staging_exists().await.unwrap(),
        Some(true),
        "the staging probe sees the in-flight staging"
    );
    sink.abort_overwrite().await.expect("abort");
    assert_eq!(
        sink.overwrite_staging_exists().await.unwrap(),
        Some(false),
        "the staging probe sees it gone after abort"
    );

    assert_eq!(names(&pool, "dbo.t").await, vec!["old_a", "old_b"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn overwrite_advertised_in_capabilities() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.t (id INT PRIMARY KEY, name NVARCHAR(255))",
    )
    .await;

    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    assert!(sink.supported_write_modes().contains(&WriteMode::Overwrite));
    assert!(sink.is_overwrite());
}

async fn target_present(pool: &MssqlPool) -> bool {
    let mut conn = pool.get().await.expect("checkout");
    let rows = conn
        .query("SELECT OBJECT_ID(N'dbo.t', N'U')", &[])
        .await
        .expect("query")
        .into_first_result()
        .await
        .expect("result");
    rows.first()
        .and_then(|r| r.try_get::<i32, _>(0).ok().flatten())
        .is_some()
}

#[tokio::test(flavor = "multi_thread")]
async fn overwrite_on_a_fresh_database_creates_then_swaps() {
    // #676. The CLI runs begin, the writes and the commit on *different* sink
    // instances, so each step gets its own sink.
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    let sink = || MssqlSink::new(overwrite_cfg(&cfg));

    sink()
        .await
        .unwrap()
        .begin_overwrite()
        .await
        .expect("begin");
    sink()
        .await
        .unwrap()
        .write_batch(&[json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})])
        .await
        .expect("w1");
    assert!(
        !target_present(&pool).await,
        "a first run stages; the target appears at commit"
    );
    sink()
        .await
        .unwrap()
        .commit_overwrite()
        .await
        .expect("commit");
    assert_eq!(names(&pool, "dbo.t").await, vec!["a", "b"]);

    sink()
        .await
        .unwrap()
        .begin_overwrite()
        .await
        .expect("begin");
    sink()
        .await
        .unwrap()
        .write_batch(&[json!({"id": 3, "name": "c"})])
        .await
        .expect("w2");
    assert_eq!(
        names(&pool, "dbo.t").await,
        vec!["a", "b"],
        "second run is staged"
    );
    sink()
        .await
        .unwrap()
        .commit_overwrite()
        .await
        .expect("commit");
    assert_eq!(names(&pool, "dbo.t").await, vec!["c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn aborted_first_overwrite_leaves_no_table_behind() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    let sink = || MssqlSink::new(overwrite_cfg(&cfg));
    sink()
        .await
        .unwrap()
        .begin_overwrite()
        .await
        .expect("begin");
    sink()
        .await
        .unwrap()
        .write_batch(&[json!({"id": 1, "name": "a"})])
        .await
        .expect("w1");
    sink()
        .await
        .unwrap()
        .abort_overwrite()
        .await
        .expect("abort");
    assert!(!target_present(&pool).await);
}

/// SQL-113: overwrite of a table with an IDENTITY, a computed and a
/// rowversion column commits, keeps supplied identities and generates the rest.
#[tokio::test(flavor = "multi_thread")]
async fn overwrite_handles_identity_computed_and_rowversion_columns() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.t (id INT IDENTITY(1,1) PRIMARY KEY, name NVARCHAR(255), \
         shout AS UPPER(name), rv ROWVERSION)",
    )
    .await;
    exec(&pool, "INSERT INTO dbo.t (name) VALUES (N'old')").await;

    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    sink.begin_overwrite().await.expect("begin");
    sink.write_batch(&[
        json!({"id": 40, "name": "kept"}),
        json!({"name": "generated"}),
    ])
    .await
    .expect("write");
    sink.commit_overwrite().await.expect("commit");

    let mut conn = pool.get().await.expect("checkout");
    let rows = conn
        .query("SELECT id, name, shout FROM dbo.t ORDER BY name", &[])
        .await
        .expect("query")
        .into_first_result()
        .await
        .expect("result");
    let got: Vec<(i32, String, String)> = rows
        .iter()
        .map(|r| {
            (
                r.get::<i32, _>("id").unwrap(),
                r.get::<&str, _>("name").unwrap().to_string(),
                r.get::<&str, _>("shout").unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(got.len(), 2);
    assert_eq!(
        (got[1].0, got[1].1.as_str(), got[1].2.as_str()),
        (40, "kept", "KEPT")
    );
    assert_eq!(got[0].1, "generated");
}

/// A target another table references is refused at begin (before anything is
/// staged) and again at the commit (a key added mid-run): the swap's
/// `DELETE FROM target` would cascade into the child table.
#[tokio::test(flavor = "multi_thread")]
async fn overwrite_refuses_a_target_other_tables_reference() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.t (id INT PRIMARY KEY, name NVARCHAR(255))",
    )
    .await;
    exec(&pool, "INSERT INTO dbo.t (id, name) VALUES (1, 'old_a')").await;
    exec(
        &pool,
        "CREATE TABLE dbo.child (cid INT PRIMARY KEY, parent INT NULL)",
    )
    .await;
    exec(&pool, "INSERT INTO dbo.child (cid, parent) VALUES (7, 1)").await;

    // Mid-run: begin succeeds, a cascading key appears, the commit refuses.
    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    sink.begin_overwrite().await.expect("begin");
    sink.write_batch(&[json!({"id": 1, "name": "new_a"})])
        .await
        .expect("write");
    exec(
        &pool,
        "ALTER TABLE dbo.child ADD CONSTRAINT fk_child_t FOREIGN KEY (parent) \
         REFERENCES dbo.t (id) ON DELETE CASCADE",
    )
    .await;
    let err = sink.commit_overwrite().await.unwrap_err().to_string();
    assert!(
        err.contains("is referenced by a foreign key from dbo.child"),
        "{err}"
    );
    sink.abort_overwrite().await.expect("abort");
    assert_eq!(names(&pool, "dbo.t").await, vec!["old_a"]);
    let mut conn = pool.get().await.expect("checkout");
    let rows = conn
        .query("SELECT COUNT(*) FROM dbo.child", &[])
        .await
        .expect("query")
        .into_first_result()
        .await
        .expect("result");
    assert_eq!(rows[0].get::<i32, _>(0), Some(1), "the child row survives");
    drop(conn);

    // At begin, before anything is staged.
    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    let err = sink.begin_overwrite().await.unwrap_err().to_string();
    assert!(
        err.contains("is referenced by a foreign key from dbo.child"),
        "{err}"
    );

    // Without the key the overwrite runs.
    exec(&pool, "ALTER TABLE dbo.child DROP CONSTRAINT fk_child_t").await;
    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    sink.begin_overwrite().await.expect("begin without the key");
    sink.write_batch(&[json!({"id": 2, "name": "new_b"})])
        .await
        .expect("write");
    sink.commit_overwrite().await.expect("commit");
    assert_eq!(names(&pool, "dbo.t").await, vec!["new_b"]);
}

/// A `NO ACTION` key blocks the swap's `DELETE` only while a child row
/// references the target, so it is refused only then; a key whose `ON
/// DELETE` rewrites the child is refused whatever the child holds, also for
/// a three-part target in another database (whose catalog holds the key).
#[tokio::test(flavor = "multi_thread")]
async fn overwrite_refuses_no_action_keys_only_while_referenced_and_reads_other_databases() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.t (id INT PRIMARY KEY, name NVARCHAR(255))",
    )
    .await;
    exec(&pool, "INSERT INTO dbo.t (id, name) VALUES (1, 'old_a')").await;
    exec(
        &pool,
        "CREATE TABLE dbo.kid (cid INT PRIMARY KEY, a INT NULL, b INT NULL, \
         CONSTRAINT fk_kid_t FOREIGN KEY (a) REFERENCES dbo.t (id))",
    )
    .await;
    exec(&pool, "INSERT INTO dbo.kid (cid, a) VALUES (1, NULL)").await;

    // The NO ACTION key references nothing: the overwrite runs.
    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    sink.begin_overwrite()
        .await
        .expect("begin, key unreferenced");
    sink.write_batch(&[json!({"id": 2, "name": "new_b"})])
        .await
        .expect("write");
    sink.commit_overwrite().await.expect("commit");
    assert_eq!(names(&pool, "dbo.t").await, vec!["new_b"]);

    // A child row now references the target: refused at begin.
    exec(&pool, "INSERT INTO dbo.kid (cid, a) VALUES (2, 2)").await;
    let sink = MssqlSink::new(overwrite_cfg(&cfg)).await.expect("sink");
    let err = sink.begin_overwrite().await.unwrap_err().to_string();
    assert!(
        err.contains("is referenced by a foreign key from dbo.kid"),
        "{err}"
    );
    assert_eq!(names(&pool, "dbo.t").await, vec!["new_b"]);

    // A cascading key in another database.
    exec(&pool, "CREATE DATABASE otherdb").await;
    exec(
        &pool,
        "EXEC otherdb.sys.sp_executesql N'CREATE TABLE dbo.customers \
         (id INT PRIMARY KEY, name NVARCHAR(255))'",
    )
    .await;
    exec(
        &pool,
        "EXEC otherdb.sys.sp_executesql N'CREATE TABLE dbo.orders (oid INT PRIMARY KEY, \
         cid INT NULL REFERENCES dbo.customers (id) ON DELETE CASCADE)'",
    )
    .await;
    let mut other = overwrite_cfg(&cfg);
    other.table = "otherdb.dbo.customers".into();
    let sink = MssqlSink::new(other).await.expect("sink");
    let err = sink.begin_overwrite().await.unwrap_err().to_string();
    assert!(
        err.contains("is referenced by a foreign key from otherdb.dbo.orders"),
        "{err}"
    );
}

/// p3-L14: an overwrite run of a long-named table stages under a bounded name
/// (`<table>__faucet_ovw_<token>` would exceed SQL Server's 128-byte limit);
/// the swap completes and the staging is gone.
#[tokio::test(flavor = "multi_thread")]
async fn overwrite_of_a_long_table_name_uses_a_bounded_staging_name() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_mssql().await;
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    let table = format!("dbo.{}", "t".repeat(110));
    exec(
        &pool,
        &format!("CREATE TABLE {table} (id INT PRIMARY KEY, name NVARCHAR(255))"),
    )
    .await;
    exec(
        &pool,
        &format!("INSERT INTO {table} (id, name) VALUES (1, 'old_a')"),
    )
    .await;
    let mut scfg = overwrite_cfg(&cfg);
    scfg.table = table.clone();
    let token = faucet_core::idempotency::new_overwrite_run_token();
    let sink = MssqlSink::new(scfg)
        .await
        .expect("sink")
        .with_overwrite_run(&token)
        .expect("join run");
    sink.begin_overwrite().await.expect("begin");
    sink.write_batch(&[json!({"id": 10, "name": "new_x"})])
        .await
        .expect("write");
    assert_eq!(names(&pool, &table).await, vec!["old_a"]);
    sink.commit_overwrite().await.expect("commit");
    assert_eq!(names(&pool, &table).await, vec!["new_x"]);
    let mut conn = pool.get().await.expect("checkout");
    let left = conn
        .query(
            "SELECT COUNT(*) AS n FROM sys.tables WHERE name LIKE N'%faucet[_]ovw%'",
            &[],
        )
        .await
        .expect("query")
        .into_first_result()
        .await
        .expect("result");
    assert_eq!(
        left[0].get::<i32, _>("n"),
        Some(0),
        "no staging is left behind"
    );
}
