//! Runs the reusable `faucet-conformance` battery against the real Microsoft SQL
//! Server sink.
//!
//! - check 1 `assert_config_schema_valid_value` — static, no Docker; passing it
//!   is the Tier-1 (supported) criterion.
//! - check 4 `assert_idempotent_replay` — the atomic-watermark path
//!   (`write_batch_idempotent` + `last_committed_token`) leaves no duplicates.
//! - check 5 `assert_capabilities_truthful` — the advertised idempotent /
//!   upsert / schema-evolution capabilities all hold.
//!
//! Checks 4 and 5 boot a keyed upsert sink against a real SQL Server container.
//! The SQL Server image does not boot on Apple-Silicon hosts (QEMU); CI runs
//! these tests. Locally, `--no-run` confirms they compile. Startups are
//! serialized (each container needs ~2 GB RAM).

use faucet_common_mssql::{MssqlConnectionConfig, MssqlPool, MssqlTls, MssqlTlsMode, build_pool};
use faucet_conformance::assert_config_schema_valid_value;
use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_mssql::{MssqlColumnMapping, MssqlSink, MssqlSinkConfig, OnUnknownField};
use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::testcontainers::ContainerAsync;

const ENCODED_PW: &str = "yourStrong%28%21%29Password";

// SQL Server containers need ~2 GB RAM each — serialize startups.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[test]
fn conformance_config_schema_valid() {
    let schema =
        serde_json::to_value(schemars::schema_for!(faucet_sink_mssql::MssqlSinkConfig)).unwrap();
    assert_config_schema_valid_value(&schema, "mssql");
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

/// A fresh container with a keyed table `dbo.t(id PK, v)`, plus an upsert-mode
/// MSSQL sink and the connection pool used to count rows.
async fn fresh_sink() -> (ContainerAsync<MssqlServer>, MssqlPool, MssqlSink) {
    let container =
        faucet_conformance::containers::start(|| MssqlServer::default().with_accept_eula()).await;
    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.t (id INT PRIMARY KEY, v NVARCHAR(200))",
    )
    .await;

    let mut scfg = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), "dbo.t");
    scfg.connection.tls = cfg.tls.clone();
    scfg.column_mapping = MssqlColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Warn,
    };
    scfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: Some(DeleteMarker {
            field: "__op".to_string(),
            values: vec!["d".to_string()],
        }),
        rollback: None,
    };
    let sink = MssqlSink::new(scfg).await.expect("sink");
    faucet_conformance::assert_batch_atomicity_declared(&sink);
    (container, pool, sink)
}

async fn count_rows(pool: &MssqlPool) -> usize {
    let mut conn = pool.get().await.expect("checkout");
    let rows = conn
        .query("SELECT COUNT(*) AS c FROM dbo.t", &[])
        .await
        .expect("count query")
        .into_first_result()
        .await
        .expect("count result");
    rows[0].get::<i32, _>("c").expect("count value") as usize
}

/// Empty the data table so a following check starts from a known-clean state.
async fn reset_rows(pool: &MssqlPool) {
    exec(pool, "DELETE FROM dbo.t").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_idempotent_replay() {
    let _serial = SERIAL.lock().await;
    let (_container, pool, sink) = fresh_sink().await;
    // Check 10: connector_name is non-empty.
    faucet_conformance::assert_connector_name_nonempty_value(
        sink.connector_name(),
        sink.connector_name(),
    );
    faucet_conformance::assert_idempotent_replay(&sink, || {
        let pool = pool.clone();
        async move { count_rows(&pool).await }
    })
    .await;
    // Check 8: schema evolution is effective (add-column surfaces in a fresh
    // current_schema()). Independent of row state, so it can follow the replay.
    faucet_conformance::assert_schema_evolution_effective(&sink).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_capabilities_truthful() {
    let _serial = SERIAL.lock().await;
    let (_container, pool, sink) = fresh_sink().await;
    // Check 11: the sink's preflight check() returns Ok(report) with well-formed
    // probes (non-mutating).
    faucet_conformance::assert_sink_preflight_check_wellformed(
        &sink,
        &faucet_core::check::CheckContext::default(),
    )
    .await;
    faucet_conformance::assert_capabilities_truthful(&sink, || {
        let pool = pool.clone();
        async move { count_rows(&pool).await }
    })
    .await;
    // Check 7: write modes are truthful (upsert converges, delete removes,
    // missing/null keys are reported failed). Needs a clean table because the
    // capabilities check above wrote rows.
    reset_rows(&pool).await;
    faucet_conformance::assert_write_modes_with_readback(
        &sink,
        || {
            let pool = pool.clone();
            async move { count_rows(&pool).await }
        },
        |id| {
            let pool = pool.clone();
            async move {
                let mut conn = pool.get().await.expect("readback checkout");
                let id = i32::try_from(id).expect("fixture id");
                let rows = conn
                    .query("SELECT v FROM dbo.t WHERE id = @P1", &[&id])
                    .await
                    .expect("readback query")
                    .into_first_result()
                    .await
                    .expect("readback result");
                rows.first()
                    .and_then(|row| row.get::<&str, _>("v"))
                    .map(str::to_owned)
            }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_call_deadline() {
    // A table another session holds an exclusive lock on stands in for a hung
    // backend (#880): the write waits on the lock.
    let _serial = SERIAL.lock().await;
    let (container, pool, first) = fresh_sink().await;
    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    let cfg = conn_cfg(port);
    let mut scfg = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), "dbo.t");
    scfg.connection.tls = cfg.tls.clone();
    scfg.column_mapping = MssqlColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Warn,
    };
    let second = MssqlSink::new(scfg).await.expect("sink");
    let mut blocker = pool.get().await.expect("blocker");
    blocker
        .simple_query("BEGIN TRAN; SELECT * FROM dbo.t WITH (TABLOCKX, HOLDLOCK)")
        .await
        .expect("lock")
        .into_results()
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
/// per-row outcomes, a replay-safe keyed write, an atomic keyed batch (a
/// non-numeric `INT` fails the `MERGE`'s transaction) and the overwrite
/// lifecycle.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_capabilities() {
    let (container, pool, sink) = fresh_sink().await;
    let pool = &pool;
    let count = move || async move { count_rows(pool).await };
    faucet_conformance::assert_partial_outcomes_truthful(&sink, count).await;
    faucet_conformance::assert_replay_safe(&sink, count).await;
    faucet_conformance::assert_batch_atomicity_truthful(
        &sink,
        count,
        &[
            serde_json::json!({"id": 963, "v": "kept only if the batch is torn"}),
            serde_json::json!({"id": "not a number", "v": "x"}),
        ],
    )
    .await;

    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    let cfg = conn_cfg(port);
    let mut scfg = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), "dbo.t");
    scfg.connection.tls = cfg.tls.clone();
    scfg.column_mapping = MssqlColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Warn,
    };
    scfg.write.write_mode = WriteMode::Overwrite;
    let overwrite = MssqlSink::new(scfg).await.expect("overwrite sink");
    faucet_conformance::assert_overwrite_lifecycle(&overwrite, count).await;

    // RFC 0014: declarations match the driver and the write paths agree.
    faucet_conformance::assert_driver_declarations_truthful(&sink).await;
    faucet_conformance::assert_driver_row_paths_agree(&sink).await;
    faucet_conformance::assert_driver_declarations_truthful(&overwrite).await;

    // JSON-column mode has no key columns and nothing to evolve.
    let mut jcfg = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), "dbo.jd");
    jcfg.connection.tls = cfg.tls.clone();
    let json = MssqlSink::new(jcfg).await.expect("json sink");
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
        &faucet_sink_mssql::DESCRIPTOR,
        "mssql",
        &serde_json::json!({"table": "dbo.jd"}),
        &json,
    );
    faucet_conformance::assert_driver_declarations_truthful(&json).await;
}

/// Check 23: scoped cleanup deletes only the unwritten rows of its scope.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_cleanup_scoped() {
    let container =
        faucet_conformance::containers::start(|| MssqlServer::default().with_accept_eula()).await;
    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.c (id BIGINT PRIMARY KEY, tenant NVARCHAR(64), v NVARCHAR(200))",
    )
    .await;
    let mut scfg = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), "dbo.c");
    scfg.connection.tls = cfg.tls.clone();
    scfg.column_mapping = MssqlColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Warn,
    };
    scfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    };
    let sink = MssqlSink::new(scfg).await.expect("sink");
    faucet_conformance::assert_cleanup_scoped(&sink, "tenant", || async {
        let mut conn = pool.get().await.expect("checkout");
        let rows = conn
            .query("SELECT id FROM dbo.c ORDER BY id", &[])
            .await
            .expect("select ids")
            .into_first_result()
            .await
            .expect("ids");
        rows.iter().filter_map(|r| r.get::<i64, _>("id")).collect()
    })
    .await;
}

/// Check 28: a field folding onto an existing column survives
/// `on_drift: ignore` and lands in it (SQL Server's default collation).
#[tokio::test(flavor = "multi_thread")]
async fn conformance_drift_resolves_like_writes() {
    let container =
        faucet_conformance::containers::start(|| MssqlServer::default().with_accept_eula()).await;
    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE dbo.d (id BIGINT PRIMARY KEY, Email NVARCHAR(200))",
    )
    .await;
    let mut scfg = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), "dbo.d");
    scfg.connection.tls = cfg.tls.clone();
    scfg.column_mapping = MssqlColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Error,
    };
    let sink = MssqlSink::new(scfg).await.expect("sink");
    faucet_conformance::assert_drift_resolves_like_writes(&sink, "Email", "email", |id| {
        let pool = pool.clone();
        async move {
            let mut conn = pool.get().await.expect("checkout");
            let rows = conn
                .query("SELECT Email FROM dbo.d WHERE id = @P1", &[&id])
                .await
                .expect("select")
                .into_first_result()
                .await
                .expect("rows");
            rows.first()
                .and_then(|r| r.get::<&str, _>(0))
                .map(|v| serde_json::Value::from(v.to_string()))
        }
    })
    .await;
}

async fn mssql_text(pool: &MssqlPool, sql: String) -> Vec<(String, String)> {
    let mut conn = pool.get().await.expect("checkout");
    let rows = conn
        .query(sql.as_str(), &[])
        .await
        .expect("query")
        .into_first_result()
        .await
        .expect("result");
    rows.iter()
        .map(|r| {
            (
                r.get::<&str, _>(0).unwrap_or_default().to_string(),
                r.get::<&str, _>(1).unwrap_or_default().to_string(),
            )
        })
        .collect()
}

fn mssql_types_sql(table: &str) -> String {
    format!(
        "SELECT COLUMN_NAME AS n, DATA_TYPE AS t FROM INFORMATION_SCHEMA.COLUMNS \
         WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = '{table}'"
    )
}

const MSSQL_DECLARED: &[(&str, &str)] = &[
    ("id", "bigint"),
    ("amount", "decimal"),
    ("day", "date"),
    ("at", "datetimeoffset"),
];

fn mssql_sink_config(cfg: &MssqlConnectionConfig, table: &str) -> MssqlSinkConfig {
    let mut scfg = MssqlSinkConfig::new(cfg.connection_url.clone().unwrap(), table);
    scfg.connection.tls = cfg.tls.clone();
    scfg.column_mapping = MssqlColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Warn,
    };
    scfg
}

/// Check 26: a declaration creates the table, typed, for an empty run, and
/// every rendering of the instant keeps it.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_types_create() {
    let container =
        faucet_conformance::containers::start(|| MssqlServer::default().with_accept_eula()).await;
    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    let sink = MssqlSink::new(mssql_sink_config(&cfg, "dbo.typed"))
        .await
        .expect("sink");
    let read_at = || async {
        mssql_text(
            &pool,
            "SELECT CONVERT(nvarchar(40), id), CONVERT(nvarchar(40), at, 127) \
             FROM dbo.typed ORDER BY id"
                .to_string(),
        )
        .await
        .into_iter()
        .map(|(_, at)| at)
        .collect()
    };
    faucet_conformance::assert_declared_instants_exact(
        &sink,
        MSSQL_DECLARED,
        || mssql_text(&pool, mssql_types_sql("typed")),
        read_at,
    )
    .await;
}

/// Check 27 (#975): a zero-row first overwrite leaves the empty typed table.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_overwrite_empty_run() {
    let container =
        faucet_conformance::containers::start(|| MssqlServer::default().with_accept_eula()).await;
    let port = container
        .get_host_port_ipv4(1433)
        .await
        .expect("mssql host port");
    let cfg = conn_cfg(port);
    let pool = build_pool(&cfg, 4).await.expect("pool");
    let make = |n: usize| {
        let mut scfg = mssql_sink_config(&cfg, &format!("dbo.o{n}"));
        scfg.write.write_mode = WriteMode::Overwrite;
        async move { Box::new(MssqlSink::new(scfg).await.expect("sink")) as Box<dyn Sink> }
    };
    faucet_conformance::assert_declared_overwrite_empty_run(make, MSSQL_DECLARED, |n| {
        mssql_text(&pool, mssql_types_sql(&format!("o{n}")))
    })
    .await;
}
