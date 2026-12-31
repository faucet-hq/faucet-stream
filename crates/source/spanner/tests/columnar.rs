//! Differential tests for the opt-in scalar columnar read (#1191), against the
//! Spanner emulator: over a typed corpus the scalar read must equal the row
//! read value for value, key for key, page for page, with the same non-finite
//! count, and a result the batches cannot hold exactly must make the whole
//! statement a row read. Each test provisions its own database and skips
//! cleanly when Docker is unavailable.
#![cfg(feature = "arrow")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

mod support;

use std::collections::HashMap;

use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_source_spanner::{SpannerReplication, SpannerSource, SpannerSourceConfig};
use serde_json::{Value, json};

const CORPUS_DDL: &str = "CREATE TABLE corpus (
    id INT64 NOT NULL,
    i INT64,
    f FLOAT64,
    f32 FLOAT32,
    b BOOL,
    s STRING(MAX),
    bin BYTES(MAX),
    n NUMERIC,
    ts TIMESTAMP,
    d DATE
) PRIMARY KEY (id)";

async fn corpus(host: &str, database: &str) {
    support::create_database(host, database, &[CORPUS_DDL]).await;
    let client = support::raw_client(host, database).await;
    // 2^53 + 1 breaks under f64; the extremes, -0.0, NaN and infinities exercise
    // the float renderings; row 6 is all NULL, row 2 mostly.
    support::execute_dml(
        &client,
        "INSERT INTO corpus (id, i, f, f32, b, s, bin, n, ts, d) VALUES
         (1, 9007199254740993, 1.0, CAST(0.1 AS FLOAT32), TRUE, 'a', b'\\x01\\x02',
          NUMERIC '123.456789', TIMESTAMP '2026-01-02 03:04:05.123456+00:00', DATE '2026-01-02'),
         (2, NULL, CAST('-0.0' AS FLOAT64), NULL, FALSE, NULL, NULL, NULL, NULL, NULL),
         (3, -9223372036854775808, 1.7976931348623157e308, CAST(-3.4e38 AS FLOAT32), NULL, '',
          b'', NUMERIC '99999999999999999999999999999.999999999', TIMESTAMP '9999-12-31 23:59:59.999999+00:00',
          DATE '9999-12-31'),
         (4, 9223372036854775807, 5e-324, CAST(1e-45 AS FLOAT32), TRUE, 'é\"\\n', b'\\xff',
          NUMERIC '-0.000000001', TIMESTAMP '0001-01-01 00:00:00+00:00', DATE '0001-01-01'),
         (5, 5, CAST('NaN' AS FLOAT64), CAST('NaN' AS FLOAT32), FALSE, 'e', NULL, NULL, NULL, NULL),
         (6, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
         (7, 7, CAST('inf' AS FLOAT64), CAST('-inf' AS FLOAT32), TRUE, 'g', NULL, NULL, NULL, NULL)",
    )
    .await;
}

fn config(
    host: &str,
    database: &str,
    query: &str,
    batch_size: usize,
    columnar: bool,
) -> SpannerSourceConfig {
    let mut cfg = SpannerSourceConfig::new(support::PROJECT, support::INSTANCE, database, query);
    cfg.connection = support::connection(host, database);
    cfg.batch_size = batch_size;
    cfg.columnar = columnar;
    cfg
}

async fn source(
    host: &str,
    database: &str,
    query: &str,
    batch_size: usize,
    columnar: bool,
) -> SpannerSource {
    SpannerSource::new(config(host, database, query, batch_size, columnar))
        .await
        .expect("source")
}

async fn scalar_pages(src: &SpannerSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "corpus").await;
    // Page boundaries: inside the table (2), at its end (7) and past it (4, 100).
    for batch_size in [2, 4, 7, 100] {
        let src = source(
            &emu.host,
            "corpus",
            "SELECT * FROM corpus ORDER BY id",
            batch_size,
            true,
        )
        .await;
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "batches").await;
    let src = source(
        &emu.host,
        "batches",
        "SELECT * FROM corpus ORDER BY id",
        4,
        true,
    )
    .await;
    let pages = scalar_pages(&src).await;
    assert_eq!(pages.len(), 2);
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))),
        "every type in the corpus has a scalar kind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_types_read_the_whole_statement_on_rows() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "nested").await;
    for expr in [
        "JSON '{\"a\": [1, 2]}'",
        "[1, 2, 3]",
        // A bare STRUCT cannot be a result column in Spanner; ARRAY<STRUCT> can.
        "[STRUCT<a INT64, b STRING>(1, 'x')]",
    ] {
        let query = format!("SELECT id, {expr} AS nested FROM corpus ORDER BY id");
        let src = source(&emu.host, "nested", &query, 2, true).await;
        let pages = scalar_pages(&src).await;
        assert!(!pages.is_empty(), "{expr}");
        assert!(
            pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
            "{expr}: a nested column must keep the whole statement on rows"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "nulls").await;
    // One-row pages: every page is either all null or typed on its own.
    let src = source(
        &emu.host,
        "nulls",
        "SELECT id, IF(MOD(id, 2) = 0, NULL, id) AS v, IF(MOD(id, 2) = 0, NULL, 'x') AS s, \
         IF(MOD(id, 2) = 0, NULL, 1.5) AS f, IF(MOD(id, 2) = 0, NULL, TRUE) AS b \
         FROM corpus ORDER BY id",
        1,
        true,
    )
    .await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn float_cells_render_like_the_row_path() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "floats").await;
    // A FLOAT64 holding 1, 1.0, -0, a 1e300 and NaN: the row path's renderings.
    let src = source(
        &emu.host,
        "floats",
        "SELECT id, CASE id WHEN 1 THEN 1 WHEN 2 THEN 1.0 WHEN 3 THEN -0.0 WHEN 4 THEN 1e300 \
         WHEN 5 THEN CAST('NaN' AS FLOAT64) ELSE NULL END AS x FROM corpus ORDER BY id",
        3,
        true,
    )
    .await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tableless_query_matches_the_row_read() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "tableless").await;
    let src = source(
        &emu.host,
        "tableless",
        "SELECT id, CONCAT('x', CAST(id AS STRING)) AS label, id * 1.5 AS f \
         FROM UNNEST(GENERATE_ARRAY(1, 5)) AS id ORDER BY id",
        2,
        true,
    )
    .await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unnamed_and_duplicate_columns_fail_like_the_row_path() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "names").await;
    for query in [
        "SELECT id, id + 1 FROM corpus ORDER BY id",
        "SELECT id, id AS id FROM corpus ORDER BY id",
    ] {
        let rows = source(&emu.host, "names", query, 2, false).await;
        let columnar = source(&emu.host, "names", query, 2, true).await;
        let row_err = rows
            .fetch_all()
            .await
            .expect_err("row path refuses")
            .to_string();
        let ctx = HashMap::new();
        let col_err =
            match collect_scalar_read(columnar.stream_scalar_pages(&ctx, 0).expect("read")).await {
                Ok(_) => panic!("scalar read must refuse {query}"),
                Err(e) => e.to_string(),
            };
        assert_eq!(row_err, col_err, "{query}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_batch_size_zero_and_the_default_read_rows() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "gates").await;
    let ctx = HashMap::new();

    let mut incremental = config(&emu.host, "gates", "SELECT id, i FROM corpus", 2, true);
    incremental.replication = SpannerReplication::Incremental {
        column: "id".into(),
        initial_value: json!(0),
    };
    let columnar = SpannerSource::new(incremental.clone())
        .await
        .expect("source");
    assert!(
        columnar.stream_scalar_pages(&ctx, 0).is_none(),
        "an incremental read keeps a bookmark and reads rows"
    );
    assert!(!columnar.capabilities().scalar_columnar());
    incremental.columnar = false;
    let rows = SpannerSource::new(incremental).await.expect("source");
    let (a, bookmark_a) = columnar
        .fetch_with_context_incremental(&ctx)
        .await
        .expect("columnar config, rows");
    let (b, bookmark_b) = rows
        .fetch_with_context_incremental(&ctx)
        .await
        .expect("rows");
    assert_eq!(a, b);
    assert_eq!(bookmark_a, bookmark_b);
    assert!(bookmark_a.is_some(), "the bookmark advances");

    let zero = source(&emu.host, "gates", "SELECT id FROM corpus", 0, true).await;
    assert!(zero.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!zero.capabilities().scalar_columnar());
    let off = source(&emu.host, "gates", "SELECT id FROM corpus", 10, false).await;
    assert!(off.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!off.capabilities().scalar_columnar());
    let on = source(&emu.host, "gates", "SELECT id FROM corpus", 10, true).await;
    assert!(on.capabilities().scalar_columnar());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "empty").await;
    let src = source(
        &emu.host,
        "empty",
        "SELECT id FROM corpus WHERE id < 0",
        2,
        true,
    )
    .await;
    assert!(scalar_pages(&src).await.is_empty());
    let rows = source(
        &emu.host,
        "empty",
        "SELECT id FROM corpus WHERE id < 0",
        2,
        false,
    )
    .await;
    assert!(rows.fetch_all().await.expect("rows").is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_context_binds_like_the_row_path() {
    let Some(emu) = support::start_emulator().await else {
        return;
    };
    corpus(&emu.host, "context").await;
    let query = "SELECT id, s FROM corpus WHERE id >= {parent.id} ORDER BY id";
    let columnar = source(&emu.host, "context", query, 2, true).await;
    let rows = source(&emu.host, "context", query, 2, false).await;
    let ctx: HashMap<String, Value> = HashMap::from([("parent.id".to_string(), json!(4))]);
    let expected = rows.fetch_with_context(&ctx).await.expect("rows");
    let pages = collect_scalar_read(columnar.stream_scalar_pages(&ctx, 0).expect("read"))
        .await
        .expect("scalar");
    let mut got = Vec::new();
    for page in pages {
        match page {
            ScalarReadPage::Rows(p) => got.extend(p.records),
            ScalarReadPage::Batch(p) => {
                got.extend(faucet_core::record_batch_to_values(&p.batch).expect("batch"));
            }
        }
    }
    assert_eq!(got, expected);
    assert_eq!(got.len(), 4);
}

#[tokio::test]
async fn columnar_is_off_by_default() {
    let config: SpannerSourceConfig = serde_json::from_value(json!({
        "project_id": "p", "instance": "i", "database": "d", "query": "SELECT 1 AS a"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}
