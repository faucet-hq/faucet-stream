//! Differential tests for the opt-in scalar columnar read (#1191): over a
//! typed corpus the scalar read must equal the row read value for value, key
//! for key, page for page, with the same non-finite count, and a column the
//! batch cannot hold exactly must make the whole statement a row read.
#![cfg(feature = "arrow")]

use faucet_core::Source;
use faucet_core::columnar::ScalarReadPage;
use faucet_source_postgres::{PostgresSource, PostgresSourceConfig};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;

async fn start_postgres() -> (ContainerAsync<Postgres>, String) {
    let container: ContainerAsync<Postgres> =
        faucet_conformance::containers::start(|| Postgres::default().with_tag("16-alpine")).await;
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("postgres port");
    (
        container,
        format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"),
    )
}

async fn corpus(url: &str) {
    let pool = sqlx::PgPool::connect(url).await.expect("pool");
    sqlx::query(
        "CREATE TABLE corpus (id BIGINT PRIMARY KEY, small SMALLINT, f8 DOUBLE PRECISION, \
         f4 REAL, ok BOOLEAN, t TEXT, n NUMERIC(20,4), ts TIMESTAMPTZ, u UUID)",
    )
    .execute(&pool)
    .await
    .expect("create");
    sqlx::query(
        "INSERT INTO corpus VALUES \
         (1, 1, 1.0, 1.5, true, 'a', 1.2500, '2026-01-01T00:00:00Z', '00000000-0000-0000-0000-000000000001'), \
         (2, NULL, -0.0, NULL, false, NULL, NULL, NULL, NULL), \
         (3, 3, 'NaN', 'Infinity', NULL, 'c', 9999999999999999.9999, '2026-01-01T00:00:00.123456Z', NULL), \
         (4, 4, 1.7976931348623157e308, -3.4e38, true, '', 0.0001, 'infinity', NULL), \
         (5, 5, 5e-324, 1e-45, false, 'e', -1, '-infinity', NULL), \
         (6, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .execute(&pool)
    .await
    .expect("insert");
    pool.close().await;
}

async fn source(url: &str, query: &str, batch_size: usize, columnar: bool) -> PostgresSource {
    let mut config = PostgresSourceConfig::new(url, query).with_batch_size(batch_size);
    config.columnar = columnar;
    PostgresSource::new(config).await.expect("source")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    // Page boundaries: inside the table (2), at its end (6) and past it (4).
    for batch_size in [2, 4, 6, 100] {
        let src = source(&url, "SELECT * FROM corpus ORDER BY id", batch_size, true).await;
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_column_reads_the_whole_statement_on_rows() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    let src = source(
        &url,
        "SELECT id, '{\"a\":1}'::jsonb AS j FROM corpus ORDER BY id",
        2,
        true,
    )
    .await;
    let ctx = std::collections::HashMap::new();
    let pages = faucet_core::columnar::collect_scalar_read(
        src.stream_scalar_pages(&ctx, 0).expect("scalar read"),
    )
    .await
    .expect("read");
    assert!(!pages.is_empty());
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
        "a jsonb column must keep the whole statement on rows"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    // Page 1 (ids 1-2) types `small`, page 2 (ids 3-4) types it, page 3 (5-6)
    // has a value; `f4` of page 2 is not all null, so use a column that is
    // null for ids 2 and 6 only through a CASE: pages of one row each make
    // every page all-null or typed on its own.
    let src = source(
        &url,
        "SELECT id, CASE WHEN id % 2 = 0 THEN NULL ELSE id END AS v FROM corpus ORDER BY id",
        1,
        true,
    )
    .await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test]
async fn columnar_is_off_by_default() {
    let config: PostgresSourceConfig = serde_json::from_value(serde_json::json!({
        "connection_url": "postgres://u:p@localhost/db",
        "query": "SELECT 1"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}
