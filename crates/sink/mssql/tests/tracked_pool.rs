//! The dirty-aware pool (R66) against a real SQL Server: a connection released
//! mid-transaction is discarded, never handed to the next caller.

use faucet_common_mssql::{MssqlConnectionConfig, MssqlTls, MssqlTlsMode, build_tracked_pool};
use testcontainers_modules::mssql_server::MssqlServer;

const ENCODED_PW: &str = "yourStrong%28%21%29Password";

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_released_inside_a_transaction_is_discarded() {
    let container =
        faucet_conformance::containers::start(|| MssqlServer::default().with_accept_eula()).await;
    let port = container.get_host_port_ipv4(1433).await.expect("port");
    let cfg = MssqlConnectionConfig {
        connection_url: Some(format!("mssql://sa:{ENCODED_PW}@127.0.0.1:{port}/master")),
        connection_string: None,
        tls: MssqlTls {
            mode: MssqlTlsMode::TrustServerCertificate,
            ca_cert_path: None,
        },
    };
    let pool = build_tracked_pool(&cfg, 1).await.expect("pool");
    let spid = |row: tiberius::Row| row.get::<&str, _>(0).unwrap().to_string();
    const CONNECTION: &str = "SELECT CAST(connection_id AS NVARCHAR(50)) FROM sys.dm_exec_connections WHERE session_id = @@SPID";

    let first_spid = {
        let mut conn = pool.get().await.expect("checkout");
        conn.simple_query("CREATE TABLE dbo.pending (id INT)")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        conn.begin_txn();
        conn.simple_query("BEGIN TRAN; INSERT INTO dbo.pending VALUES (1)")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        let row = conn
            .simple_query(CONNECTION)
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap();
        spid(row)
        // dropped here, transaction still open
    };

    let mut conn = pool.get().await.expect("second checkout");
    let row = conn
        .simple_query(CONNECTION)
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_ne!(spid(row), first_spid, "a fresh connection");
    let trancount = conn
        .simple_query("SELECT @@TRANCOUNT")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0)
        .unwrap();
    assert_eq!(trancount, 0, "no transaction carried over");
    let count = conn
        .simple_query("SELECT count(*) FROM dbo.pending")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0)
        .unwrap();
    assert_eq!(count, 0, "the pending row was rolled back with its session");
}
