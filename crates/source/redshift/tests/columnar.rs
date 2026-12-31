//! Differential tests for the opt-in scalar columnar read (#1191): over a
//! typed corpus the scalar read must equal the row read value for value, key
//! for key, page for page, with the same non-finite count, and a column the
//! batch cannot hold exactly must make the whole statement a row read.
//!
//! Redshift has no local image; a stock Postgres container serves the same
//! wire protocol the source reads. Redshift-only types are not covered here.
#![cfg(feature = "arrow")]

use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_source_redshift::{RedshiftSource, RedshiftSourceConfig};
use serde_json::{Value, json};
use std::collections::HashMap;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;

async fn start_postgres() -> (ContainerAsync<Postgres>, u16) {
    let container: ContainerAsync<Postgres> =
        faucet_conformance::containers::start(|| Postgres::default().with_tag("16-alpine")).await;
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("postgres port");
    (container, port)
}

async fn exec(port: u16, statements: &[&str]) {
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let pool = sqlx::PgPool::connect(&url).await.expect("connect");
    for sql in statements {
        sqlx::raw_sql(sql).execute(&pool).await.expect(sql);
    }
}

/// One column per decoder the scalar read maps, with NULLs, extremes, `-0.0`,
/// `NaN` / infinities, a decimal, temporal values, a uuid and a bytea.
async fn corpus(port: u16) {
    exec(
        port,
        &[
            "CREATE TABLE corpus (id BIGINT PRIMARY KEY, c2 SMALLINT, c4 INTEGER, c8 BIGINT, \
             f4 REAL, f8 DOUBLE PRECISION, ok BOOLEAN, t VARCHAR(40), n NUMERIC(20,4), \
             ts TIMESTAMP, tz TIMESTAMPTZ, d DATE, tm TIME, u UUID, b BYTEA)",
            "INSERT INTO corpus VALUES \
             (1, 1, 1, 1, 1.5, 1.0, true, 'a', 1.2500, '2026-01-01 00:00:00.123456', \
              '2026-01-01 00:00:00+02', '2026-01-01', '12:30:00.123456', \
              '0a0b0c0d-0e0f-1011-1213-141516171819', '\\x00017f80ff'), \
             (2, NULL, NULL, NULL, NULL, '-0'::float8, false, NULL, NULL, NULL, NULL, NULL, NULL, \
              NULL, NULL), \
             (3, -32768, -2147483648, -9223372036854775808, 'NaN', 'Infinity', NULL, '', \
              9999999999999999.9999, '1999-12-31 23:59:59', '1970-01-01 00:00:00+00', \
              '0001-01-01', '23:59:59.999999', '00000000-0000-0000-0000-000000000000', '\\x'), \
             (4, 32767, 2147483647, 9223372036854775807, '-Infinity', '-Infinity', true, \
              'tab\there', -0.0001, NULL, NULL, '9999-12-31', '00:00:00', NULL, NULL), \
             (5, 5, 5, 5, 3.5, 'NaN', false, 'e', -1, NULL, NULL, NULL, NULL, NULL, NULL), \
             (6, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
        ],
    )
    .await;
}

fn source(port: u16, query: &str, batch_size: usize, columnar: bool) -> RedshiftSource {
    let config: RedshiftSourceConfig = serde_json::from_value(json!({
        "host": "127.0.0.1",
        "port": port,
        "database": "postgres",
        "user": "postgres",
        "credentials": {"type": "password", "config": {"password": "postgres"}},
        "tls": false,
        "query": query,
        "batch_size": batch_size,
        "columnar": columnar,
    }))
    .expect("config");
    RedshiftSource::new(config).expect("source")
}

async fn scalar_pages(src: &RedshiftSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    // Page boundaries: inside the table (2), at its end (6) and past it (4).
    for batch_size in [2, 4, 6, 100] {
        let src = source(port, "SELECT * FROM corpus ORDER BY id", batch_size, true);
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    let src = source(port, "SELECT * FROM corpus ORDER BY id", 4, true);
    let pages = scalar_pages(&src).await;
    assert_eq!(pages.len(), 2);
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))),
        "every decoder in the corpus has a scalar kind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_columns_read_the_whole_statement_on_rows() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    for extra in [
        "'{\"a\":1}'::json",
        "'{\"a\":1}'::jsonb",
        "'10:00:00+02'::timetz",
        "'1 year 2 days'::interval",
    ] {
        let query = format!("SELECT id, {extra} AS x FROM corpus ORDER BY id");
        let src = source(port, &query, 2, true);
        let pages = scalar_pages(&src).await;
        assert!(!pages.is_empty());
        assert!(
            pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
            "{extra} must keep the whole statement on rows"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    // One-row pages: every page is either all null or typed on its own.
    let src = source(
        port,
        "SELECT id, CASE WHEN id % 2 = 0 THEN NULL ELSE id END AS v, \
         CASE WHEN id % 2 = 0 THEN NULL ELSE 'x' END AS s, \
         CASE WHEN id % 2 = 0 THEN NULL ELSE 1.5::float8 END AS f, \
         CASE WHEN id % 2 = 0 THEN NULL ELSE true END AS b FROM corpus ORDER BY id",
        1,
        true,
    );
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn float_cells_match_the_row_path() {
    let (_c, port) = start_postgres().await;
    // `1`, `1.0`, `-0`, a huge value and the non-finite values.
    let src = source(
        port,
        "SELECT n AS id, v::float8 AS f8, v::float4 AS f4 FROM (VALUES (1, '1'), (2, '1.0'), \
         (3, '-0'), (4, '1e30'), (5, 'NaN'), (6, 'Infinity'), (7, '-Infinity')) AS t(n, v) \
         ORDER BY n",
        3,
        true,
    );
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_reads_rows_and_matches_the_row_read() {
    let (_c, port) = start_postgres().await;
    exec(
        port,
        &[
            "CREATE TABLE inc (id BIGINT PRIMARY KEY, updated_at TIMESTAMP NOT NULL)",
            "INSERT INTO inc VALUES (1, '2024-01-02 00:00:00'), (2, '2024-01-03 00:00:00'), \
             (3, '2024-01-04 00:00:00')",
        ],
    )
    .await;
    let make = |columnar: bool| -> RedshiftSource {
        let config: RedshiftSourceConfig = serde_json::from_value(json!({
            "host": "127.0.0.1",
            "port": port,
            "database": "postgres",
            "user": "postgres",
            "credentials": {"type": "password", "config": {"password": "postgres"}},
            "tls": false,
            "query": "SELECT id, updated_at FROM inc",
            "batch_size": 2,
            "columnar": columnar,
            "replication": {
                "type": "incremental",
                "column": "updated_at",
                "initial_value": "2024-01-01 00:00:00"
            },
        }))
        .expect("config");
        RedshiftSource::new(config).expect("source")
    };
    let columnar = make(true);
    let ctx = HashMap::new();
    assert!(
        columnar.stream_scalar_pages(&ctx, 0).is_none(),
        "an incremental read keeps a bookmark and reads rows"
    );
    assert!(!columnar.capabilities().scalar_columnar());
    assert_eq!(
        columnar
            .fetch_with_context_incremental(&ctx)
            .await
            .expect("columnar config, rows"),
        make(false)
            .fetch_with_context_incremental(&ctx)
            .await
            .expect("rows")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_size_zero_and_the_default_read_rows() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    let ctx = HashMap::new();
    let zero = source(port, "SELECT id FROM corpus", 0, true);
    assert!(zero.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!zero.capabilities().scalar_columnar());
    let off = source(port, "SELECT id FROM corpus", 10, false);
    assert!(off.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!off.capabilities().scalar_columnar());
    let on = source(port, "SELECT id FROM corpus", 10, true);
    assert!(on.capabilities().scalar_columnar());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    let src = source(port, "SELECT id FROM corpus WHERE id < 0", 2, true);
    assert!(scalar_pages(&src).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_placeholder_with_an_empty_context_reads_like_the_row_path() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    // `${...}` placeholders with no context value are left as the row path
    // leaves them; both reads see the same statement and fail or succeed alike.
    let query = "SELECT id FROM corpus WHERE id > ${min}";
    let rows = source(port, query, 2, false);
    let columnar = source(port, query, 2, true);
    let ctx = HashMap::new();
    let row_result = rows.fetch_with_context(&ctx).await.map(|r| r.len());
    let col_result = collect_scalar_read(columnar.stream_scalar_pages(&ctx, 0).expect("scalar"))
        .await
        .map(|p| p.len());
    assert_eq!(row_result.is_ok(), col_result.is_ok());
}

#[tokio::test]
async fn the_data_api_reads_rows_and_declares_no_scalar_read() {
    let config: RedshiftSourceConfig = serde_json::from_value(json!({
        "database": "dev",
        "credentials": {
            "type": "redshift_data_api",
            "config": {"workgroup_name": "wg", "region": "us-east-1"}
        },
        "query": "SELECT 1 AS id",
        "columnar": true,
    }))
    .expect("config");
    let source = RedshiftSource::new(config).expect("source");
    let ctx = HashMap::new();
    assert!(source.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!source.capabilities().scalar_columnar());
}

#[tokio::test]
async fn columnar_is_off_by_default() {
    let config: RedshiftSourceConfig = serde_json::from_value(json!({
        "host": "localhost",
        "database": "db",
        "user": "u",
        "credentials": {"type": "password", "config": {"password": "p"}},
        "query": "SELECT 1"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
    let _: Value = serde_json::to_value(&config).expect("serialises");
}

fn page_kinds(pages: &[ScalarReadPage]) -> Vec<bool> {
    pages
        .iter()
        .map(|p| matches!(p, ScalarReadPage::Batch(_)))
        .collect()
}

/// A statement demoted to rows (as a cell outside its column's scalar kind
/// demotes it) continues on the row decoder and the whole read still equals
/// the row read value for value, with the same non-finite count: at the first
/// row, mid-page and at a page boundary. Corpus row 3 holds a `NaN` in an
/// earlier column (`f4`), so a demotion after it must not lose or double count
/// it. Batch pages come first, rows pages after, never the other way round.
#[tokio::test(flavor = "multi_thread")]
async fn a_demoted_read_equals_the_row_read() {
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    // Page size 2 over six rows: 0 = first row, 1 and 3 = mid page,
    // 2 and 4 = page boundary, 5 = last row.
    for after in [0, 1, 2, 3, 4, 5] {
        let src = source(port, "SELECT * FROM corpus ORDER BY id", 2, true)
            .demote_scalar_read_after_rows(after);
        let pages = scalar_pages(&src).await;
        let kinds = page_kinds(&pages);
        assert!(!kinds.is_empty());
        if let Some(at) = kinds.iter().position(|batch| !batch) {
            assert!(
                kinds[at..].iter().all(|batch| !batch),
                "demoted after {after}: a batch page follows a rows page: {kinds:?}"
            );
        }
        if after >= 2 {
            assert!(kinds[0], "demoted after {after}: the first page is a batch");
        }
        // Pages hold at least the rows read so far; a rows page follows.
        assert!(
            kinds.iter().any(|batch| !batch),
            "demoted after {after}: a rows page follows"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

/// Dropping the read after its first batch page (a cancel) leaves nothing
/// behind: a fresh read of the same source is complete and equals the row read.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_dropped_after_a_batch_page_leaves_a_complete_fresh_read() {
    use futures::StreamExt;
    let (_c, port) = start_postgres().await;
    corpus(port).await;
    let src = source(port, "SELECT * FROM corpus ORDER BY id", 2, true);
    let ctx = HashMap::new();
    {
        let mut stream = src.stream_scalar_pages(&ctx, 0).expect("scalar read");
        let first = stream.next().await.expect("a page").expect("ok");
        assert!(matches!(first, ScalarReadPage::Batch(_)));
    }
    assert_eq!(scalar_pages(&src).await.len(), 3);
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}
