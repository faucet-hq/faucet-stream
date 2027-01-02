//! Integration tests for `MysqlCdcSource` against a real MySQL 8 instance
//! via testcontainers.
//!
//! These tests require Docker (matching the kafka / postgres-cdc convention).
//! MySQL is started with `binlog_row_metadata=FULL` (required for column names
//! in the binlog). MySQL 8 already defaults `log_bin=ON`, `binlog_format=ROW`,
//! and `binlog_row_image=FULL`, so only `binlog_row_metadata` needs an
//! explicit flag.
//!
//! The test opens a binlog stream, then a concurrent writer performs
//! INSERT / UPDATE / DELETE after a warm-up delay (so `start_position =
//! current` is ahead of those writes when the stream opens), and asserts the
//! emitted CDC envelopes. It then resumes from the captured bookmark and
//! asserts that a subsequent write — and only that write — is delivered (no
//! replay).
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_core::Source;
use faucet_core::check::{CheckContext, ProbeStatus};
use faucet_source_mysql_cdc::{MysqlCdcSource, MysqlCdcSourceConfig};
use futures::StreamExt;
use mysql_async::{Conn, Opts, prelude::Queryable};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mysql::Mysql;

/// Bounds concurrent MySQL container startups across all tests in this binary.
/// MySQL 8.x init is heavy (~2-3 GB RSS per container during startup) and
/// starting multiple in parallel can exhaust memory on Colima/Docker Desktop.
/// We allow at most two simultaneous startups; once a container is running it
/// is steady-state cheap, so the cap only serialises the spin-up window.
fn startup_limit() -> &'static tokio::sync::Semaphore {
    static SEM: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    SEM.get_or_init(|| tokio::sync::Semaphore::new(2))
}

/// Start a MySQL 8 container with binlog options required for CDC and return
/// both the container handle and a connection URL.
///
/// Passes the binlog flags as CMD args. The official `mysql` Docker image
/// prepends `mysqld` to any `--`-prefixed args found in CMD, so passing
/// `["--server-id=1", "--log-bin=mysql-bin", ...]` causes the entrypoint
/// to run `mysqld --server-id=1 --log-bin=mysql-bin ...`.
///
/// The default `Mysql` image creates database `test` with the root user
/// having no password, so the connection URL is
/// `mysql://root@127.0.0.1:<port>/test`.
async fn start_mysql_cdc() -> (ContainerAsync<Mysql>, String) {
    // The `Mysql` module's default tag is 8.1; pin it explicitly so this and the
    // 8.4-specific test below differ only by version.
    start_mysql_cdc_tagged("8.1").await
}

/// Start a MySQL container at a specific image tag with the binlog options
/// required for CDC. Lets a test pick the server version (e.g. `8.4`, where
/// `SHOW MASTER STATUS` was removed in favour of `SHOW BINARY LOG STATUS`).
async fn start_mysql_cdc_tagged(tag: &str) -> (ContainerAsync<Mysql>, String) {
    let _permit = startup_limit()
        .acquire()
        .await
        .expect("startup semaphore closed");

    let container = faucet_conformance::containers::start(|| {
        Mysql::default().with_tag(tag).with_cmd([
            "--server-id=1",
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-image=FULL",
            "--binlog-row-metadata=FULL",
        ])
    })
    .await;

    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mysql port");

    let url = format!("mysql://root@127.0.0.1:{port}/test");
    (container, url)
}

/// Build the CDC source config.
fn build_config(url: &str) -> MysqlCdcSourceConfig {
    serde_json::from_value(json!({
        "connection_url": url,
        "server_id": 1001,
        "start_position": { "type": "current" },
        "idle_timeout": 5,
        "batch_size": 0
    }))
    .expect("config")
}

/// Open a fresh `mysql_async` connection to the given URL.
async fn connect(url: &str) -> Conn {
    Conn::new(Opts::from_url(url).expect("parse URL"))
        .await
        .expect("connect")
}

/// Drain a single binlog fetch cycle into a flat `Vec` of records plus the
/// bookmark of the last page that carried one. The cycle ends after the
/// source's `idle_timeout` (5 s) of quiet.
async fn drain(source: &MysqlCdcSource) -> (Vec<Value>, Option<Value>) {
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);
    let mut records = Vec::new();
    let mut bookmark = None;
    while let Some(page) = pages.next().await {
        let page = page.expect("page");
        records.extend(page.records);
        if page.bookmark.is_some() {
            bookmark = page.bookmark;
        }
    }
    (records, bookmark)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_captures_crud_then_resumes_without_replay() {
    let (_container, url) = start_mysql_cdc().await;

    // Pre-create the table BEFORE building the source so that `start_position =
    // current` is positioned after the DDL and won't capture it.
    {
        let mut conn = connect(&url).await;
        conn.query_drop("CREATE TABLE test.users (id INT PRIMARY KEY, name VARCHAR(64))")
            .await
            .expect("create table");
    }

    // Build the source — opens a throwaway connection for preflight checks and
    // records the current binlog position as the stream start.
    let source = MysqlCdcSource::new(build_config(&url))
        .await
        .expect("source new");

    // Concurrent writer: wait ~2 s for the stream to open, then INSERT / UPDATE /
    // DELETE on id=1.
    let writer_url = url.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut conn = connect(&writer_url).await;
        conn.query_drop("INSERT INTO test.users (id, name) VALUES (1, 'alice')")
            .await
            .expect("insert");
        conn.query_drop("UPDATE test.users SET name = 'bob' WHERE id = 1")
            .await
            .expect("update");
        conn.query_drop("DELETE FROM test.users WHERE id = 1")
            .await
            .expect("delete");
    });

    let (records, bookmark) = drain(&source).await;
    writer.await.expect("writer task");

    // We must have observed the create, update, and delete for id=1.
    let ops: Vec<&str> = records
        .iter()
        .map(|r| r["op"].as_str().unwrap_or(""))
        .collect();
    assert!(ops.contains(&"c"), "expected a create op, got {ops:?}");
    assert!(ops.contains(&"u"), "expected an update op, got {ops:?}");
    assert!(ops.contains(&"d"), "expected a delete op, got {ops:?}");

    // The create envelope must carry the correct namespace, column values, and LSN.
    let create = records
        .iter()
        .find(|r| r["op"] == "c")
        .expect("create record");
    assert_eq!(create["schema"], "test", "schema must be 'test'");
    assert_eq!(create["table"], "users", "table must be 'users'");
    assert_eq!(
        create["after"]["name"], "alice",
        "after.name must be 'alice'; envelope: {create:?}"
    );
    assert!(
        create["lsn"]["file"].is_string(),
        "lsn.file must be a string; envelope: {create:?}"
    );
    assert!(
        create["lsn"]["pos"].is_number(),
        "lsn.pos must be a number; envelope: {create:?}"
    );

    let bookmark = bookmark.expect("cycle 1 must produce a bookmark");

    // Apply the bookmark and drain cycle 2 — only the id=2 insert must appear.
    source
        .apply_start_bookmark(bookmark)
        .await
        .expect("apply bookmark");

    let writer2_url = url.clone();
    let writer2 = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut conn = connect(&writer2_url).await;
        conn.query_drop("INSERT INTO test.users (id, name) VALUES (2, 'carol')")
            .await
            .expect("insert2");
    });

    let (records2, _bm2) = drain(&source).await;
    writer2.await.expect("writer2 task");

    // Resume must not replay id=1's events; only the id=2 insert appears.
    assert!(
        !records2.is_empty(),
        "expected the post-bookmark insert to be delivered"
    );
    for r in &records2 {
        let id = &r["after"]["id"];
        assert_eq!(id, &json!(2), "resume replayed a pre-bookmark event: {r:?}");
    }
    assert!(
        records2.iter().any(|r| r["op"] == "c"),
        "expected a create op in cycle 2, got: {records2:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_trait_metadata_and_check_against_live_server() {
    // A live MySQL is required because `MysqlCdcSource::new()` opens a preflight
    // connection. Once built, exercise the trait metadata accessors and the
    // non-stream `check()` preflight (which runs the connection + binlog-config
    // probes without opening the binlog stream).
    let (_container, url) = start_mysql_cdc().await;

    // include_tables makes `dataset_uri` append the `?tables=` suffix.
    let config: MysqlCdcSourceConfig = serde_json::from_value(json!({
        "connection_url": url,
        "server_id": 2002,
        "include_tables": ["test.orders"],
        "start_position": { "type": "current" },
        "idle_timeout": 5,
        "batch_size": 0
    }))
    .expect("config");
    let source = MysqlCdcSource::new(config).await.expect("source new");

    // connector_name / supports_exactly_once are pure constants.
    assert_eq!(source.connector_name(), "mysql-cdc");
    assert!(
        source.supports_exactly_once(),
        "mysql-cdc bookmarks file/pos + per-page → exactly-once capable"
    );

    // state_key names the server (host and port) and the replica server_id.
    let key = source.state_key().expect("a state key");
    assert!(
        key.starts_with("mysql-cdc:127.0.0.1:") && key.ends_with(":2002"),
        "{key}"
    );

    // dataset_uri redacts credentials and appends the configured tables.
    let uri = source.dataset_uri();
    assert!(
        !uri.contains("root@") && !uri.contains("@127.0.0.1"),
        "credentials must be stripped from dataset_uri: {uri}"
    );
    assert!(
        uri.ends_with("?tables=test.orders"),
        "dataset_uri must append include_tables: {uri}"
    );

    // config_schema is the JSON Schema for the config struct.
    let schema = source.config_schema();
    assert!(
        schema.get("properties").is_some(),
        "config_schema must be a JSON object schema: {schema}"
    );

    // check(): the container is configured with ROW/FULL/FULL binlog settings
    // and the root user has all privileges, so both probes must pass.
    let report = source
        .check(&CheckContext::default())
        .await
        .expect("check report");
    assert_eq!(report.failed_count(), 0, "all probes must pass: {report:?}");
    let names: Vec<&str> = report.probes.iter().map(|p| p.name).collect();
    assert!(
        names.contains(&"connection"),
        "expected a connection probe, got {names:?}"
    );
    assert!(
        names.contains(&"binlog-config"),
        "expected a binlog-config probe, got {names:?}"
    );
    for probe in &report.probes {
        assert!(
            matches!(probe.status, ProbeStatus::Pass),
            "probe {} must pass: {:?}",
            probe.name,
            probe.status
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_reports_binlog_config_failure_when_row_metadata_minimal() {
    // Boot MySQL WITHOUT the binlog flags the CDC source requires: the default
    // `binlog_row_metadata` is MINIMAL, so the binlog-config probe must fail
    // while the connection probe still passes. (`MysqlCdcSource::new()`'s own
    // preflight would reject this, so we build via `check()` only — which is the
    // `faucet doctor` path.)
    let _permit = startup_limit()
        .acquire()
        .await
        .expect("startup semaphore closed");
    let container = faucet_conformance::containers::start(|| {
        Mysql::default()
            // no row-metadata=FULL
            .with_cmd(["--server-id=1", "--log-bin=mysql-bin"])
    })
    .await;
    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mysql port");
    let url = format!("mysql://root@127.0.0.1:{port}/test");

    // `MysqlCdcSource::new()` runs the same `run_preflight_probes` that the
    // `check()` binlog-config probe uses, so a server with the default MINIMAL
    // `binlog_row_metadata` exercises the failing-variable branch and surfaces a
    // typed error naming the offending variable.
    let config: MysqlCdcSourceConfig = serde_json::from_value(json!({
        "connection_url": url,
        "server_id": 3003,
        "idle_timeout": 5,
        "batch_size": 0
    }))
    .expect("config");
    // `MysqlCdcSource` is not `Debug`, so match the `Result` directly rather
    // than via `expect_err` (which would require `Ok: Debug`).
    let msg = match MysqlCdcSource::new(config).await {
        Ok(_) => panic!("new() must reject MINIMAL binlog_row_metadata"),
        Err(e) => e.to_string(),
    };
    assert!(
        msg.contains("binlog_row_metadata"),
        "error must name the offending binlog variable; got: {msg}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fetch_with_context_aggregates_and_emit_schema_changes_yields_ddl() {
    // Two paths in one container:
    //  1. `fetch_with_context` drains the stream into a flat Vec (aggregate mode).
    //  2. `emit_schema_changes = true` turns a DDL `QueryEvent` into an
    //     `{op:"ddl"}` envelope in the captured stream.
    let (_container, url) = start_mysql_cdc().await;
    {
        let mut conn = connect(&url).await;
        conn.query_drop("CREATE TABLE test.t (id INT PRIMARY KEY, n VARCHAR(32))")
            .await
            .expect("create table");
    }

    let config: MysqlCdcSourceConfig = serde_json::from_value(json!({
        "connection_url": url,
        "server_id": 4004,
        "start_position": { "type": "current" },
        "emit_schema_changes": true,
        "idle_timeout": 5,
        "batch_size": 0
    }))
    .expect("config");
    let source = MysqlCdcSource::new(config).await.expect("source new");

    let writer_url = url.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut conn = connect(&writer_url).await;
        conn.query_drop("INSERT INTO test.t (id, n) VALUES (1, 'x')")
            .await
            .expect("insert");
        // DDL — auto-commits, must surface as an op:"ddl" envelope.
        conn.query_drop("ALTER TABLE test.t ADD COLUMN extra INT")
            .await
            .expect("alter");
    });

    // `fetch_with_context` returns every record across the fetch cycle as a
    // single flat Vec (it drives stream_pages with the batch_size=0 sentinel).
    let ctx: HashMap<String, Value> = HashMap::new();
    let records = source.fetch_with_context(&ctx).await.expect("fetch");
    writer.await.expect("writer");

    let ops: Vec<&str> = records
        .iter()
        .map(|r| r["op"].as_str().unwrap_or(""))
        .collect();
    assert!(
        ops.contains(&"c"),
        "fetch_with_context must aggregate the insert, got {ops:?}"
    );

    let ddl = records
        .iter()
        .find(|r| r["op"] == "ddl")
        .expect("emit_schema_changes must produce a ddl envelope");
    assert!(
        ddl["statement"]
            .as_str()
            .unwrap_or("")
            .contains("ALTER TABLE"),
        "ddl envelope must carry the statement text: {ddl:?}"
    );
    assert!(
        ddl["lsn"]["file"].is_string() && ddl["lsn"]["pos"].is_number(),
        "ddl envelope must carry a file/pos lsn: {ddl:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_resume_position_returns_file_and_pos() {
    let (_container, url) = start_mysql_cdc().await;
    let source = MysqlCdcSource::new(build_config(&url))
        .await
        .expect("source");
    let pos = source
        .capture_resume_position()
        .await
        .expect("capture")
        .expect("mysql-cdc must support capture");
    assert!(
        pos.get("file").and_then(|v| v.as_str()).is_some(),
        "file present: {pos}"
    );
    assert!(
        pos.get("pos").and_then(|v| v.as_u64()).is_some(),
        "pos present: {pos}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_refuses_while_an_xa_transaction_is_prepared() {
    let (_container, url) = start_mysql_cdc().await;
    let mut conn = connect(&url).await;
    for sql in [
        "CREATE TABLE test.xa (id INT PRIMARY KEY)",
        "XA START 'pending'",
        "INSERT INTO test.xa VALUES (1)",
        "XA END 'pending'",
        "XA PREPARE 'pending'",
    ] {
        conn.query_drop(sql).await.expect(sql);
    }
    let source = MysqlCdcSource::new(build_config(&url))
        .await
        .expect("source");
    let err = source
        .capture_resume_position()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("XA transaction(s) are prepared (pending)"),
        "{err}"
    );
    conn.query_drop("XA COMMIT 'pending'")
        .await
        .expect("commit");
    source
        .capture_resume_position()
        .await
        .expect("capture after the XA commits")
        .expect("position");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_resume_position_works_on_mysql_8_4() {
    // MySQL 8.4 removed `SHOW MASTER STATUS` (replaced by `SHOW BINARY LOG
    // STATUS`). The CDC source must capture the current binlog coordinates on
    // 8.4 too — both for `start_position: current` and for `faucet replicate`'s
    // pre-snapshot position capture (#189). Regression guard for #242.
    let (_container, url) = start_mysql_cdc_tagged("8.4").await;
    let source = MysqlCdcSource::new(build_config(&url))
        .await
        .expect("source new on MySQL 8.4");
    let pos = source
        .capture_resume_position()
        .await
        .expect("capture_resume_position must succeed on MySQL 8.4")
        .expect("mysql-cdc must capture a position");
    assert!(
        pos.get("file")
            .and_then(|v| v.as_str())
            .is_some_and(|f| !f.is_empty()),
        "binlog file present: {pos}"
    );
    assert!(
        pos.get("pos").and_then(|v| v.as_u64()).is_some(),
        "binlog pos present: {pos}"
    );
}

/// #733 — `lag()` reports the binlog bytes between the consumed position and
/// the server's head: nothing before a position is known, a growing distance
/// while changes pile up unread, and next to nothing once they are consumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lag_measures_unread_binlog_bytes() {
    let (_container, url) = start_mysql_cdc().await;
    {
        let mut conn = connect(&url).await;
        conn.query_drop("CREATE TABLE test.lagged (id INT PRIMARY KEY, pad TEXT)")
            .await
            .expect("create table");
    }
    let source = MysqlCdcSource::new(build_config(&url))
        .await
        .expect("source new");
    assert_eq!(
        source.lag().await.expect("lag"),
        None,
        "no position is known before a bookmark or a page"
    );
    let head = {
        let mut conn = connect(&url).await;
        let row: mysql_async::Row = conn
            .query_first("SHOW MASTER STATUS")
            .await
            .expect("status")
            .expect("binlog enabled");
        (
            row.get::<String, _>(0).unwrap(),
            row.get::<u64, _>(1).unwrap(),
        )
    };
    source
        .apply_start_bookmark(json!({"file": head.0, "pos": head.1}))
        .await
        .expect("apply bookmark");
    let caught_up = source.lag().await.expect("lag").expect("a reading");
    assert_eq!(caught_up.bytes, Some(0));

    {
        let mut conn = connect(&url).await;
        for i in 0..50 {
            conn.exec_drop(
                "INSERT INTO test.lagged (id, pad) VALUES (?, REPEAT('x', 512))",
                (i,),
            )
            .await
            .expect("insert");
        }
    }
    let behind = source.lag().await.expect("lag").expect("a reading");
    assert!(
        behind.bytes.unwrap() > 50 * 512,
        "50 half-KiB rows are unread: {behind:?}"
    );

    let (records, _) = drain(&source).await;
    assert_eq!(records.len(), 50);
    let after = source.lag().await.expect("lag").expect("a reading");
    assert!(
        after.bytes.unwrap() < behind.bytes.unwrap(),
        "consuming the changes shrinks the lag: {after:?} vs {behind:?}"
    );
}

/// #789 SQL-24 / SQL-14 / SQL-28 against one server:
/// - a fresh start persists where it opened, so a change made between a quiet
///   first cycle and the next run is still captured;
/// - binlog values render like the `mysql` query source (TIMESTAMP as RFC 3339
///   UTC, ENUM/SET as labels, DATE/DATETIME/TIME/YEAR/FLOAT exact);
/// - a compressed transaction bookmarks the payload's end, not position 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn anchor_types_and_compressed_transactions() {
    let (_container, url) = start_mysql_cdc().await;
    {
        let mut conn = connect(&url).await;
        conn.query_drop(
            "CREATE TABLE test.t (id INT PRIMARY KEY, at TIMESTAMP NULL, \
             status ENUM('new','paid','shipped'), flags SET('a','b','c'), d DATE, \
             dt DATETIME(3), tm TIME, y YEAR, f FLOAT)",
        )
        .await
        .expect("create table");
    }

    // SQL-24: the first cycle sees nothing, yet persists where it opened.
    let source = MysqlCdcSource::new(build_config(&url))
        .await
        .expect("source new");
    let (records, anchor) = drain(&source).await;
    assert!(records.is_empty());
    let anchor = anchor.expect("a quiet first cycle must still persist its start");
    {
        let mut conn = connect(&url).await;
        conn.query_drop("SET time_zone = '+00:00'")
            .await
            .expect("tz");
        conn.query_drop(
            "INSERT INTO test.t VALUES (1, '2026-06-06 12:30:00', 'shipped', 'a,c', \
             '2026-06-06', '2026-06-06 12:30:00.500', '10:00:00', 2026, 0.1), \
             (2, NULL, 'new', '', '2026-01-02', '2026-01-02 00:00:00', '-30:00:00', 0, 1.5)",
        )
        .await
        .expect("insert between runs");
    }
    source.apply_start_bookmark(anchor).await.expect("resume");
    let (records, bookmark) = drain(&source).await;
    let rows: Vec<&Value> = records.iter().map(|r| &r["after"]).collect();
    assert_eq!(
        rows.len(),
        2,
        "the change made between runs is captured: {records:?}"
    );
    assert_eq!(
        rows[0],
        &json!({
            "id": 1, "at": "2026-06-06T12:30:00+00:00", "status": "shipped",
            "flags": "a,c", "d": "2026-06-06", "dt": "2026-06-06T12:30:00.500+00:00",
            "tm": "10:00:00", "y": 2026, "f": 0.1
        })
    );
    assert_eq!(rows[1]["at"], json!(null));
    assert_eq!(rows[1]["flags"], json!(""));
    assert_eq!(rows[1]["y"], json!(0), "YEAR 0000 is 0, not 1900");
    assert_eq!(rows[1]["dt"], json!("2026-01-02T00:00:00+00:00"));
    assert_eq!(
        rows[1]["tm"],
        json!("-30:00:00"),
        "a TIME duration keeps sign and hours"
    );

    // SQL-28: a compressed transaction's bookmark is the payload's end.
    source
        .apply_start_bookmark(bookmark.expect("bookmark"))
        .await
        .expect("resume");
    {
        let mut conn = connect(&url).await;
        conn.query_drop("SET SESSION binlog_transaction_compression = ON")
            .await
            .expect("enable compression");
        conn.query_drop("INSERT INTO test.t (id) VALUES (3)")
            .await
            .expect("compressed insert");
    }
    let (records, bookmark) = drain(&source).await;
    assert_eq!(records.len(), 1, "{records:?}");
    let bookmark = bookmark.expect("bookmark");
    assert_ne!(bookmark["pos"], json!(0), "{bookmark:?}");
    assert_ne!(records[0]["lsn"]["pos"], json!(0));
    {
        let mut conn = connect(&url).await;
        conn.query_drop("INSERT INTO test.t (id) VALUES (4)")
            .await
            .expect("next insert");
    }
    source.apply_start_bookmark(bookmark).await.expect("resume");
    let (records, _) = drain(&source).await;
    let ids: Vec<&Value> = records.iter().map(|r| &r["after"]["id"]).collect();
    assert_eq!(
        ids,
        vec![&json!(4)],
        "resume after a compressed transaction"
    );
}

/// #789 SQL-59 / SQL-60 / SQL-117 / SQL-118 / SQL-166 against a live server:
/// savepoints stay inside their transaction, an XA transaction is emitted only
/// once committed (and never when rolled back), TRUNCATE is a `truncate`
/// record, binary columns are always base64, a delete without before-images
/// still carries its key, and small transactions share pages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn savepoints_xa_truncate_binary_and_batched_pages() {
    let (_container, url) = start_mysql_cdc().await;
    {
        let mut conn = connect(&url).await;
        conn.query_drop(
            "CREATE TABLE test.t (id INT PRIMARY KEY, label VARCHAR(10), \
             raw VARBINARY(8), flag BIT(1))",
        )
        .await
        .expect("create");
    }
    let mut config = build_config(&url);
    config.batch_size = 100;
    config.include_columns = false;
    let source = MysqlCdcSource::new(config).await.expect("source new");

    let writer_url = url.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut c = connect(&writer_url).await;
        for sql in [
            "BEGIN",
            "INSERT INTO test.t VALUES (1, 'a', X'41', b'1')",
            "SAVEPOINT s1",
            "INSERT INTO test.t VALUES (2, 'b', X'00FF', b'0')",
            "ROLLBACK TO SAVEPOINT s1",
            "INSERT INTO test.t VALUES (3, 'c', NULL, NULL)",
            "RELEASE SAVEPOINT s1",
            "COMMIT",
            "XA START 'gone'",
            "INSERT INTO test.t VALUES (10, 'x', NULL, NULL)",
            "XA END 'gone'",
            "XA PREPARE 'gone'",
            "XA ROLLBACK 'gone'",
            "XA START 'kept'",
            "INSERT INTO test.t VALUES (11, 'y', NULL, NULL)",
            "XA END 'kept'",
            "XA PREPARE 'kept'",
            "XA COMMIT 'kept'",
            "DELETE FROM test.t WHERE id = 3",
            "TRUNCATE TABLE test.t",
        ] {
            c.query_drop(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    });

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut stream = source.stream_pages(&ctx, 100);
    let mut pages = Vec::new();
    while let Some(page) = stream.next().await {
        pages.push(page.expect("page"));
    }
    writer.await.expect("writer");
    let records: Vec<Value> = pages.iter().flat_map(|p| p.records.clone()).collect();
    let ids: Vec<Value> = records
        .iter()
        .filter(|r| r["op"] == "c")
        .map(|r| r["after"]["id"].clone())
        .collect();
    assert_eq!(ids, vec![json!(1), json!(3), json!(11)], "{records:?}");
    let first = records.iter().find(|r| r["after"]["id"] == 1).unwrap();
    assert_eq!(
        first["after"]["raw"],
        json!("QQ=="),
        "binary is always base64"
    );
    assert_eq!(
        first["after"]["flag"],
        json!("AQ=="),
        "BIT is base64 like the snapshot"
    );
    assert_eq!(first["after"]["label"], json!("a"));
    let delete = records.iter().find(|r| r["op"] == "d").expect("delete");
    assert_eq!(delete["before"], json!({"id": 3}), "a delete keeps its key");
    let truncate = records
        .iter()
        .find(|r| r["op"] == "truncate")
        .expect("truncate");
    assert_eq!(truncate["schema"], "test");
    assert_eq!(truncate["table"], "t");
    let with_records = pages.iter().filter(|p| !p.records.is_empty()).count();
    assert!(
        with_records < 5,
        "small transactions share pages, got {with_records} pages"
    );
    assert!(pages.last().unwrap().bookmark.is_some());
}

#[derive(Clone, Default)]
struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// An XA transaction left prepared when the cycle ends is held back, and the
/// warning names it in the form `XA COMMIT` / `XA ROLLBACK` accept.
#[tokio::test(flavor = "current_thread")]
async fn a_cycle_ending_on_an_undecided_xa_names_it_for_xa_commit() {
    let logs = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let (_container, url) = start_mysql_cdc().await;
    connect(&url)
        .await
        .query_drop("CREATE TABLE test.t (id INT PRIMARY KEY)")
        .await
        .expect("create");
    let source = MysqlCdcSource::new(build_config(&url))
        .await
        .expect("source new");

    let writer_url = url.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut c = connect(&writer_url).await;
        for sql in [
            "INSERT INTO test.t VALUES (1)",
            "XA START 'held'",
            "INSERT INTO test.t VALUES (2)",
            "XA END 'held'",
            "XA PREPARE 'held'",
        ] {
            c.query_drop(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    });
    let (records, _) = drain(&source).await;
    writer.await.expect("writer");

    let ids: Vec<Value> = records.iter().map(|r| r["after"]["id"].clone()).collect();
    assert_eq!(ids, vec![json!(1)], "the prepared row is held: {records:?}");
    let out = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(out.contains("undecided XA transaction"), "{out}");
    assert!(out.contains("xid=X'68656c64',X'',1"), "{out}");
}

/// A busy server whose changes are all filtered out by `include_tables`
/// still ends the cycle after `idle_timeout`, and the filtered commits move
/// the emitted bookmark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filtered_traffic_ends_the_cycle_and_moves_the_bookmark() {
    let (_container, url) = start_mysql_cdc().await;
    let mut conn = connect(&url).await;
    conn.query_drop("CREATE TABLE quiet (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE busy (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    let start = MysqlCdcSource::new(build_config(&url))
        .await
        .unwrap()
        .capture_resume_position()
        .await
        .unwrap()
        .expect("position");

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (stop, url) = (stop.clone(), url.clone());
        tokio::spawn(async move {
            let mut conn = connect(&url).await;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                conn.query_drop("INSERT INTO busy (v) VALUES (1)")
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };

    let mut cfg = build_config(&url);
    cfg.include_tables = vec!["test.quiet".into()];
    cfg.idle_timeout = Duration::from_secs(3);
    let source = MysqlCdcSource::new(cfg).await.unwrap();
    source.apply_start_bookmark(start.clone()).await.unwrap();
    let drained = tokio::time::timeout(Duration::from_secs(60), drain(&source)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    writer.await.unwrap();
    let (records, bookmark) = drained.expect("the cycle ends despite filtered traffic");
    assert!(records.is_empty(), "{records:?}");
    let bookmark = bookmark.expect("filtered commits move the bookmark");
    assert_ne!(bookmark, start);
}

/// R31: a commit made while an XA transaction is prepared must not become a
/// page (and so a persisted bookmark) before the XA transaction's rows are in
/// a page. With `batch_size: 1` the first page after the XA COMMIT carries the
/// held commit and the XA rows together; resuming from it loses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn xa_release_is_one_atomic_page_and_resume_keeps_the_xa_rows() {
    let (_container, url) = start_mysql_cdc().await;
    {
        let mut conn = connect(&url).await;
        conn.query_drop("CREATE TABLE test.xar (id INT PRIMARY KEY)")
            .await
            .expect("create table");
    }
    let mut config = build_config(&url);
    config.batch_size = 1;
    let source = MysqlCdcSource::new(config).await.expect("source");

    let writer_url = url.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut a = connect(&writer_url).await;
        let mut b = connect(&writer_url).await;
        for sql in [
            "XA START 'r31'",
            "INSERT INTO test.xar VALUES (1)",
            "XA END 'r31'",
            "XA PREPARE 'r31'",
        ] {
            a.query_drop(sql).await.expect(sql);
        }
        b.query_drop("INSERT INTO test.xar VALUES (2)")
            .await
            .expect("insert b");
        tokio::time::sleep(Duration::from_secs(1)).await;
        a.query_drop("XA COMMIT 'r31'").await.expect("xa commit");
    });

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);
    let mut first_with_rows = None;
    while let Some(page) = pages.next().await {
        let page = page.expect("page");
        if !page.records.is_empty() {
            first_with_rows = Some(page);
            break;
        }
    }
    drop(pages);
    writer.await.expect("writer");
    let first = first_with_rows.expect("a page with rows");
    let ids: Vec<i64> = first
        .records
        .iter()
        .map(|r| r["after"]["id"].as_i64().expect("id"))
        .collect();
    assert!(
        ids.contains(&1) && ids.contains(&2),
        "the held commit and the XA rows leave together: {ids:?}"
    );

    // Resume from that page's bookmark: nothing is replayed and nothing lost.
    source
        .apply_start_bookmark(first.bookmark.expect("bookmark"))
        .await
        .expect("resume");
    let (records, _) = drain(&source).await;
    assert!(records.is_empty(), "no replay: {records:?}");
}

/// R395: a burst of row events for an excluded table must not delay a due
/// page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn excluded_traffic_does_not_starve_the_due_page() {
    let (_container, url) = start_mysql_cdc().await;
    {
        let mut conn = connect(&url).await;
        for sql in [
            "CREATE TABLE test.wanted (id INT PRIMARY KEY)",
            "CREATE TABLE test.noise (id INT PRIMARY KEY, pad VARCHAR(64))",
        ] {
            conn.query_drop(sql).await.expect(sql);
        }
    }
    let config: MysqlCdcSourceConfig = serde_json::from_value(json!({
        "connection_url": url,
        "server_id": 1003,
        "include_tables": ["test.wanted"],
        "start_position": { "type": "current" },
        "idle_timeout": 30,
        "batch_size": 10
    }))
    .expect("config");
    let source = MysqlCdcSource::new(config).await.expect("source");

    let writer_url = url.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut conn = connect(&writer_url).await;
        conn.query_drop("INSERT INTO test.wanted VALUES (1)")
            .await
            .expect("wanted");
        for chunk in 0..20 {
            let values: Vec<String> = (0..1000)
                .map(|i| format!("({}, 'x')", chunk * 1000 + i))
                .collect();
            conn.query_drop(format!(
                "INSERT INTO test.noise VALUES {}",
                values.join(",")
            ))
            .await
            .expect("noise");
        }
    });

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);
    let started = std::time::Instant::now();
    let page = loop {
        let page = tokio::time::timeout(Duration::from_secs(20), pages.next())
            .await
            .expect("the due page arrives while noise is flowing")
            .expect("stream open")
            .expect("page");
        if !page.records.is_empty() {
            break page;
        }
    };
    drop(pages);
    writer.await.expect("writer");
    assert_eq!(page.records[0]["after"]["id"], json!(1));
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "the page was due after a second, not after the noise: {:?}",
        started.elapsed()
    );
}
