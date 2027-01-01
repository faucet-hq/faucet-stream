//! Differential tests for the opt-in scalar columnar read (#1191): over a
//! typed corpus the scalar read must equal the row read value for value, key
//! for key, page for page, with the same non-finite count, and a column the
//! batch cannot hold exactly must make the whole statement a row read.
#![cfg(feature = "arrow")]

use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_source_mysql::{MysqlSource, MysqlSourceConfig};
use serde_json::json;
use std::collections::HashMap;
use testcontainers::ContainerAsync;
use testcontainers_modules::mysql::Mysql;

async fn start_mysql() -> (ContainerAsync<Mysql>, String) {
    let container: ContainerAsync<Mysql> =
        faucet_conformance::containers::start(Mysql::default).await;
    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mysql port");
    (container, format!("mysql://root@127.0.0.1:{port}/test"))
}

async fn exec(url: &str, statements: &[&str]) {
    use sqlx::Connection;
    let mut conn = sqlx::MySqlConnection::connect(url).await.expect("connect");
    for sql in statements {
        sqlx::raw_sql(sql).execute(&mut conn).await.expect(sql);
    }
}

/// One column per decoder the scalar read maps, with NULLs, extremes, `-0.0`,
/// a `BIGINT UNSIGNED` past `i64::MAX`, zero dates and a binary column.
async fn corpus(url: &str) {
    exec(
        url,
        &[
            "SET SESSION sql_mode = ''",
            "CREATE TABLE corpus (id BIGINT PRIMARY KEY, tiny TINYINT, small SMALLINT UNSIGNED, \
             mid INT, big BIGINT UNSIGNED, f8 DOUBLE, f4 FLOAT, ok BOOLEAN, t VARCHAR(40), \
             n DECIMAL(20,4), ts TIMESTAMP(6) NULL, dt DATETIME(6), d DATE, tm TIME(3), \
             b BLOB, yr YEAR)",
            "INSERT INTO corpus VALUES \
             (1, 1, 1, 1, 1, 1.0, 1.5, true, 'a', 1.2500, '2026-01-01 00:00:00', \
              '2026-01-01 00:00:00.123456', '2026-01-01', '12:30:00.123', 'abc', 2026), \
             (2, NULL, NULL, NULL, NULL, -0.0, NULL, false, NULL, NULL, NULL, NULL, NULL, NULL, \
              NULL, NULL), \
             (3, -128, 65535, -2147483648, 18446744073709551615, 1.7976931348623157e308, \
              -3.4e38, NULL, 'c', 9999999999999999.9999, '2038-01-19 03:14:07', \
              '9999-12-31 23:59:59.999999', '9999-12-31', '838:59:59.000', X'00FF', 1901), \
             (4, 127, 0, 2147483647, 9223372036854775807, 5e-324, 1e-45, true, '', 0.0001, NULL, \
              '0000-00-00 00:00:00', '0000-00-00', '-838:59:59.000', X'', 2155), \
             (5, 5, 5, 5, 9223372036854775808, 2.5, 3.5, false, 'e', -1, NULL, NULL, NULL, NULL, \
              NULL, NULL), \
             (6, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
              NULL, NULL)",
        ],
    )
    .await;
}

async fn source(url: &str, query: &str, batch_size: usize, columnar: bool) -> MysqlSource {
    let mut config = MysqlSourceConfig::new(url, query).with_batch_size(batch_size);
    config.columnar = columnar;
    MysqlSource::new(config).await.expect("source")
}

async fn scalar_pages(src: &MysqlSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    // Page boundaries: inside the table (2), at its end (6) and past it (4).
    for batch_size in [2, 4, 6, 100] {
        let src = source(&url, "SELECT * FROM corpus ORDER BY id", batch_size, true).await;
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    let src = source(
        &url,
        "SELECT id, tiny, small, mid, big, f8, f4, t, n, dt, tm, b FROM corpus ORDER BY id",
        4,
        true,
    )
    .await;
    let pages = scalar_pages(&src).await;
    assert_eq!(pages.len(), 2);
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))),
        "every decoder in the corpus has a scalar kind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_column_reads_the_whole_statement_on_rows() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    let src = source(
        &url,
        "SELECT id, CAST('{\"a\":1}' AS JSON) AS j FROM corpus ORDER BY id",
        2,
        true,
    )
    .await;
    let pages = scalar_pages(&src).await;
    assert!(!pages.is_empty());
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
        "a JSON column must keep the whole statement on rows"
    );
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    // One-row pages: every page is either all null or typed on its own.
    let src = source(
        &url,
        "SELECT id, CASE WHEN id % 2 = 0 THEN NULL ELSE id END AS v, \
         CASE WHEN id % 2 = 0 THEN NULL ELSE 'x' END AS s, \
         CASE WHEN id % 2 = 0 THEN NULL ELSE 1.5 END AS f FROM corpus ORDER BY id",
        1,
        true,
    )
    .await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsigned_bigint_is_typed_per_page() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    // Pages of two: ids 1-2 fit i64, ids 3-4 and 5-6 hold values past it.
    let src = source(&url, "SELECT id, big FROM corpus ORDER BY id", 2, true).await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_reads_rows_and_matches_the_row_read() {
    let (_c, url) = start_mysql().await;
    exec(
        &url,
        &[
            "CREATE TABLE inc (id BIGINT PRIMARY KEY, updated_at DATETIME NOT NULL)",
            "INSERT INTO inc VALUES (1, '2024-01-02 00:00:00'), (2, '2024-01-03 00:00:00'), \
             (3, '2024-01-04 00:00:00')",
        ],
    )
    .await;
    let mut config = MysqlSourceConfig::new(&url, "SELECT id, updated_at FROM inc")
        .with_batch_size(2)
        .incremental("updated_at", json!("2024-01-01 00:00:00"));
    config.columnar = true;
    let columnar = MysqlSource::new(config.clone()).await.expect("source");
    let ctx = HashMap::new();
    assert!(
        columnar.stream_scalar_pages(&ctx, 0).is_none(),
        "an incremental read keeps a bookmark and reads rows"
    );
    config.columnar = false;
    let rows = MysqlSource::new(config).await.expect("source");
    assert_eq!(
        columnar.fetch_all().await.expect("columnar config, rows"),
        rows.fetch_all().await.expect("rows")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_size_zero_and_the_default_read_rows() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    let ctx = HashMap::new();
    let zero = source(&url, "SELECT id FROM corpus", 0, true).await;
    assert!(zero.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!zero.capabilities().scalar_columnar());
    let off = source(&url, "SELECT id FROM corpus", 10, false).await;
    assert!(off.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!off.capabilities().scalar_columnar());
    let on = source(&url, "SELECT id FROM corpus", 10, true).await;
    assert!(on.capabilities().scalar_columnar());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    let src = source(&url, "SELECT id FROM corpus WHERE id < 0", 2, true).await;
    assert!(scalar_pages(&src).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_placeholder_with_an_empty_context_reads_like_the_row_path() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    // `${...}` placeholders with no context value are left as the row path
    // leaves them; both reads see the same statement and fail or succeed alike.
    let rows = source(&url, "SELECT id FROM corpus WHERE id > ${min}", 2, false).await;
    let columnar = source(&url, "SELECT id FROM corpus WHERE id > ${min}", 2, true).await;
    let ctx = HashMap::new();
    let row_result = rows.fetch_with_context(&ctx).await.map(|r| r.len());
    let col_result = match columnar.stream_scalar_pages(&ctx, 0) {
        Some(read) => collect_scalar_read(read).await.map(|p| p.len()),
        None => unreachable!("columnar is on"),
    };
    assert_eq!(row_result.is_ok(), col_result.is_ok());
}

#[tokio::test]
async fn columnar_is_off_by_default() {
    let config: MysqlSourceConfig = serde_json::from_value(json!({
        "connection_url": "mysql://u:p@localhost/db",
        "query": "SELECT 1"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}

/// A statement demoted to rows mid-read (as a cell the batch cannot hold
/// exactly demotes it) continues on the row decoder, and the whole read still
/// equals the row read value for value and in the non-finite count: batch
/// pages first, then rows pages, never the other way round, and no cell is
/// decoded twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_demoted_mid_statement_equals_the_row_read() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    // Demote at a page boundary (2), inside page two (3) and inside the last
    // page (5); page size 2 over six rows.
    for after in [2, 3, 5] {
        let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, true)
            .await
            .demote_scalar_read_after_rows(after);
        let pages = scalar_pages(&src).await;
        let kinds: Vec<bool> = pages
            .iter()
            .map(|p| matches!(p, ScalarReadPage::Batch(_)))
            .collect();
        assert!(kinds[0], "demoted after {after}: the first page is a batch");
        let first_rows = kinds
            .iter()
            .position(|batch| !batch)
            .unwrap_or_else(|| panic!("demoted after {after}: a rows page follows: {kinds:?}"));
        assert!(
            kinds[first_rows..].iter().all(|batch| !batch),
            "demoted after {after}: a batch page follows a rows page: {kinds:?}"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

/// A statement whose column shape changes mid-read (the plan no longer
/// matches the row) is read on rows from there on, and the whole read equals
/// the row read value for value.
#[tokio::test(flavor = "multi_thread")]
async fn a_shape_change_mid_statement_demotes_to_rows_and_equals_the_row_read() {
    let (_c, url) = start_mysql().await;
    corpus(&url).await;
    for after in [2, 3, 5] {
        let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, true)
            .await
            .change_scalar_shape_after_rows(after);
        let pages = scalar_pages(&src).await;
        assert!(
            pages.iter().any(|p| matches!(p, ScalarReadPage::Rows(_))),
            "shape change after {after}: the rest is read on rows"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}
