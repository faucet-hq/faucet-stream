//! Differential tests for the opt-in scalar columnar read (#1191): over a typed
//! corpus the scalar read must equal the row read value for value, key for key,
//! page for page, with the same non-finite count, and a statement the batches
//! cannot hold exactly must be a row read as a whole. In-process: no Docker.
#![cfg(feature = "arrow")]

use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_source_duckdb::{DuckdbSource, DuckdbSourceConfig};
use serde_json::json;
use std::collections::HashMap;

/// More rows than two DuckDB chunks (2048 rows each), so pages cross chunk
/// boundaries. One column per kind the scalar read maps, with NULLs, NaN / Inf,
/// `-0.0`, a `UBIGINT` past `i64::MAX`, and every text-rendered type.
const CORPUS: &str = "SELECT i::BIGINT AS id,
    CASE WHEN i % 7 = 0 THEN NULL ELSE i % 2 = 0 END AS b,
    CASE WHEN i % 11 = 0 THEN NULL ELSE ((i % 256) - 128)::TINYINT END AS i8,
    ((i % 65536) - 32768)::SMALLINT AS i16,
    CASE WHEN i % 5 = 0 THEN NULL ELSE (i * 100000)::UINTEGER END AS u32,
    CASE WHEN i % 3 = 0 THEN 18446744073709551615::UBIGINT - i::UBIGINT
         ELSE i::UBIGINT END AS u64,
    CASE i % 9 WHEN 0 THEN 'NaN'::DOUBLE WHEN 1 THEN 'Infinity'::DOUBLE
               WHEN 2 THEN '-0.0'::DOUBLE WHEN 3 THEN NULL
               ELSE i::DOUBLE / 7 END AS d,
    CASE i % 13 WHEN 0 THEN 'NaN'::FLOAT WHEN 1 THEN NULL
                ELSE (i / 10.0)::FLOAT END AS f,
    CASE WHEN i % 17 = 0 THEN NULL ELSE 'v' || i END AS t,
    (i / 8.0)::DECIMAL(18,3) AS dec3,
    i::DECIMAL(18,0) AS dec0,
    DATE '2026-01-01' + (i % 400)::INTEGER AS dt,
    TIMESTAMP '2026-01-01 00:00:00' + INTERVAL (i) SECOND AS ts,
    (TIMESTAMP '2026-01-01 00:00:00' + INTERVAL (i) SECOND)::TIMESTAMPTZ AS tstz,
    TIME '12:30:00' + INTERVAL (i % 3600) SECOND AS tm,
    printf('00000000-0000-0000-0000-%012d', i)::UUID AS uu,
    encode('b' || i) AS bl,
    (CASE WHEN i % 2 = 0 THEN 'a' ELSE 'b' END)::ENUM('a', 'b') AS en
  FROM range(5000) AS r(i)
  ORDER BY id";

async fn source(query: &str, batch_size: usize, columnar: bool) -> DuckdbSource {
    let config = DuckdbSourceConfig::new(":memory:", query)
        .with_batch_size(batch_size)
        .with_columnar(columnar);
    DuckdbSource::new(config).await.expect("source")
}

async fn scalar_pages(src: &DuckdbSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    // Pages inside a chunk (1000), at a chunk (2048), across chunks (3000)
    // and past the table (6000).
    for batch_size in [1000, 2048, 3000, 6000] {
        let src = source(CORPUS, batch_size, true).await;
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
    faucet_conformance::assert_column_order_lane();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let src = source(CORPUS, 3000, true).await;
    let pages = scalar_pages(&src).await;
    assert_eq!(pages.len(), 2);
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))),
        "every column in the corpus has a scalar kind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hugeint_reads_the_whole_statement_on_rows() {
    // DECIMAL(18,0) and HUGEINT both reach the converter as `Decimal128(_, 0)`;
    // only HUGEINT renders as a number, so it keeps the statement on rows.
    let query = "SELECT i::BIGINT AS id, i::HUGEINT AS h FROM range(5000) AS r(i) ORDER BY id";
    let src = source(query, 1000, true).await;
    let pages = scalar_pages(&src).await;
    assert!(!pages.is_empty());
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
        "a HUGEINT column must keep the whole statement on rows"
    );
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn decimal_zero_scale_is_read_as_text_batches() {
    let query =
        "SELECT i::BIGINT AS id, i::DECIMAL(18,0) AS d FROM range(3000) AS r(i) ORDER BY id";
    let src = source(query, 1000, true).await;
    let pages = scalar_pages(&src).await;
    assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))));
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_and_interval_columns_read_rows() {
    for expr in [
        "[i, i + 1] AS v",
        "{'a': i} AS v",
        "INTERVAL (i) DAY AS v",
        "MAP {'k': i} AS v",
    ] {
        let query = format!("SELECT i::BIGINT AS id, {expr} FROM range(2500) AS r(i) ORDER BY id");
        let src = source(&query, 1000, true).await;
        let pages = scalar_pages(&src).await;
        assert!(
            pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
            "{expr}"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    // One-chunk-sized pages: some pages hold only nulls in a column, others
    // are typed on their own.
    let query = "SELECT i::BIGINT AS id,
        CASE WHEN (i // 500) % 2 = 0 THEN NULL ELSE i END AS v,
        CASE WHEN (i // 500) % 2 = 0 THEN NULL ELSE 'x' END AS s,
        CASE WHEN (i // 500) % 2 = 0 THEN NULL ELSE i::DOUBLE END AS f,
        CASE WHEN (i // 500) % 2 = 0 THEN NULL ELSE true END AS b,
        CASE WHEN (i // 500) % 2 = 0 THEN NULL ELSE i::UBIGINT END AS u
      FROM range(5000) AS r(i) ORDER BY id";
    for batch_size in [500, 700] {
        let src = source(query, batch_size, true).await;
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsigned_bigint_is_typed_per_page() {
    // Pages of 1000 rows: the first holds only small values, later ones hold
    // values past i64::MAX (and a page after them is small again).
    let query = "SELECT i::BIGINT AS id,
        CASE WHEN (i // 1000) % 2 = 1 THEN 18446744073709551615::UBIGINT - i::UBIGINT
             ELSE i::UBIGINT END AS u
      FROM range(5000) AS r(i) ORDER BY id";
    let src = source(query, 1000, true).await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn non_finite_values_count_like_the_row_read() {
    let query = "SELECT i::BIGINT AS id, CASE WHEN i % 3 = 0 THEN 'NaN'::DOUBLE
        WHEN i % 3 = 1 THEN '-Infinity'::DOUBLE ELSE 1.5 END AS d,
        CASE WHEN i % 4 = 0 THEN 'Infinity'::FLOAT ELSE 2.5::FLOAT END AS f
      FROM range(4500) AS r(i) ORDER BY id";
    let src = source(query, 1500, true).await;
    // The helper compares the scoped non-finite count of both reads.
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn columns_differing_only_in_case_are_read_as_two_columns() {
    let query =
        "SELECT i::BIGINT AS id, i AS \"A\", i + 1 AS \"a\" FROM range(2500) AS r(i) ORDER BY id";
    let src = source(query, 1000, true).await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_size_zero_and_the_default_read_rows() {
    let ctx = HashMap::new();
    let zero = source("SELECT 1 AS id", 0, true).await;
    assert!(zero.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!zero.capabilities().scalar_columnar());
    let off = source("SELECT 1 AS id", 10, false).await;
    assert!(off.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!off.capabilities().scalar_columnar());
    let on = source("SELECT 1 AS id", 10, true).await;
    assert!(on.capabilities().scalar_columnar());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let src = source("SELECT i AS id FROM range(10) AS r(i) WHERE i < 0", 2, true).await;
    assert!(scalar_pages(&src).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn bound_context_values_read_like_the_row_path() {
    let query = "SELECT i::BIGINT AS id FROM range(3000) AS r(i) WHERE i >= {min} ORDER BY id";
    let src = source(query, 1000, true).await;
    let ctx = HashMap::from([("min".to_owned(), json!(500))]);
    let rows = src.fetch_with_context(&ctx).await.expect("rows");
    let pages = collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read");
    let mut scalar = Vec::new();
    for page in pages {
        match page {
            ScalarReadPage::Batch(p) => {
                scalar.extend(faucet_core::columnar::record_batch_to_values(&p.batch).unwrap())
            }
            ScalarReadPage::Rows(p) => scalar.extend(p.records),
        }
    }
    assert_eq!(scalar, rows);
    assert_eq!(rows.len(), 2500);
}

#[tokio::test]
async fn columnar_is_off_by_default() {
    let config: DuckdbSourceConfig = serde_json::from_value(json!({
        "database": ":memory:",
        "query": "SELECT 1"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_cannot_be_described_matches_the_row_read() {
    // A PRAGMA cannot be wrapped for the schema probe, so no DuckDB types are
    // known and the kinds come from the Arrow schema; the scalar read must
    // still equal the row read (whether it reads batches or falls back to rows).
    let setup = tempfile::tempdir().expect("dir");
    let path = setup.path().join("t.duckdb");
    let db = path.to_str().unwrap().to_owned();
    {
        let c = duckdb::Connection::open(&db).expect("open");
        c.execute_batch(
            "CREATE TABLE t (id BIGINT, f FLOAT, d DECIMAL(18,0), s VARCHAR);
             INSERT INTO t SELECT i, i / 3.0, i, 'v' || i FROM range(30) r(i);",
        )
        .expect("setup");
    }
    for query in ["PRAGMA table_info('t')", "SHOW TABLES"] {
        let config = DuckdbSourceConfig::new(&db, query)
            .with_batch_size(2)
            .with_columnar(true);
        let src = DuckdbSource::new(config).await.expect("source");
        faucet_conformance::assert_scalar_matches_rows(&src, &["name"]).await;
    }
}
