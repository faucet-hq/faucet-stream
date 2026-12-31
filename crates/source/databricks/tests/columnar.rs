//! Differential tests for the opt-in scalar columnar read (#1191): the scalar
//! read must equal the row read value for value, key for key, page for page,
//! with the same non-finite count. The responses are canned Statement
//! Execution API results (every cell a string, the column types in the
//! manifest) served by a mock: Databricks has no local emulator, so these prove
//! that the two decoders agree, not the real service's typing.
#![cfg(feature = "columnar")]

use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_core::{AuthSpec, Source};
use faucet_source_databricks::{
    DatabricksAuth, DatabricksReplication, DatabricksSource, DatabricksSourceConfig,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn config(uri: &str, batch_size: usize, columnar: bool) -> DatabricksSourceConfig {
    DatabricksSourceConfig {
        workspace_url: uri.into(),
        warehouse_id: "wh1".into(),
        sql: "SELECT * FROM t".into(),
        auth: AuthSpec::Inline(DatabricksAuth::Pat {
            token: "tok".into(),
        }),
        catalog: None,
        schema: None,
        parameters: Vec::new(),
        wait_timeout_secs: 50,
        poll_interval_secs: 1,
        statement_timeout_secs: 3600,
        batch_size,
        arrow_native: false,
        columnar,
        result_disposition: Default::default(),
        replication: DatabricksReplication::Full,
        state_key: None,
    }
}

fn source_of(config: DatabricksSourceConfig) -> DatabricksSource {
    let uri = config.workspace_url.clone();
    DatabricksSource::new(config)
        .expect("source")
        .with_endpoint_base(uri)
}

fn source(uri: &str, batch_size: usize, columnar: bool) -> DatabricksSource {
    source_of(config(uri, batch_size, columnar))
}

fn manifest(cols: &[(&str, &str)]) -> Value {
    let columns: Vec<Value> = cols
        .iter()
        .enumerate()
        .map(|(i, (n, t))| json!({ "name": n, "position": i, "type_name": t }))
        .collect();
    json!({ "format": "JSON_ARRAY", "schema": { "column_count": columns.len(), "columns": columns } })
}

/// A statement that finished with `rows` in one inline chunk.
async fn serve(cols: &[(&str, &str)], rows: Value) -> MockServer {
    let server = MockServer::start().await;
    let count = rows.as_array().map_or(0, Vec::len);
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s1",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(cols),
            "result": { "chunk_index": 0, "row_offset": 0, "row_count": count, "data_array": rows }
        })))
        .mount(&server)
        .await;
    server
}

async fn scalar_pages(src: &DatabricksSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

fn all_batches(pages: &[ScalarReadPage]) -> bool {
    pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_)))
}

fn all_rows(pages: &[ScalarReadPage]) -> bool {
    pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_)))
}

/// One column per scalar kind the read maps, with the edges of each.
const TYPED: [(&str, &str); 14] = [
    ("id", "LONG"),
    ("b", "BOOLEAN"),
    ("t", "BYTE"),
    ("sh", "SHORT"),
    ("i", "INT"),
    ("l", "LONG"),
    ("f", "FLOAT"),
    ("d", "DOUBLE"),
    ("dec", "DECIMAL"),
    ("s", "STRING"),
    ("day", "DATE"),
    ("ts", "TIMESTAMP"),
    ("bin", "BINARY"),
    ("iv", "INTERVAL"),
];

fn typed_rows() -> Value {
    json!([
        [
            "1",
            "true",
            "-128",
            "-32768",
            "-2147483648",
            "-9223372036854775808",
            "1",
            "1.0",
            "0.1000000000000000055511151231257827",
            "",
            "1970-01-01",
            "1970-01-01T00:00:00.000Z",
            "AAEC",
            "INTERVAL '1' DAY"
        ],
        [
            "2",
            "false",
            "127",
            "32767",
            "2147483647",
            "9223372036854775807",
            "-0",
            "-0",
            "-12345678901234567890.123456789",
            "x",
            "9999-12-31",
            "2026-12-31T23:59:59.999Z",
            "/w==",
            "INTERVAL '2' DAY"
        ],
        [
            "3",
            "true",
            "0",
            "0",
            "0",
            "0",
            "NaN",
            "NaN",
            "0",
            "quote \" \\ \n é",
            "2026-01-01",
            "2026-01-01T00:00:00.000Z",
            "",
            "INTERVAL '3' DAY"
        ],
        [
            "4", null, null, null, null, null, null, null, null, null, null, null, null, null
        ],
        [
            "5",
            "false",
            "1",
            "1",
            "1",
            "1",
            "1e400",
            "1e400",
            "1",
            "e",
            "2026-06-06",
            "2026-06-06T06:06:06.000Z",
            "AA==",
            "INTERVAL '5' DAY"
        ],
        [
            "6",
            "true",
            "2",
            "2",
            "2",
            "2",
            "0.5",
            "1.5",
            "2.5",
            "f",
            "2026-07-07",
            "2026-07-07T07:07:07.000Z",
            "AQ==",
            "INTERVAL '6' DAY"
        ]
    ])
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let server = serve(&TYPED, typed_rows()).await;
    // Page boundaries: inside the result (2), at its end (6) and past it (100).
    for batch_size in [1, 2, 6, 100] {
        let src = source(&server.uri(), batch_size, true);
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let server = serve(&TYPED, typed_rows()).await;
    let pages = scalar_pages(&source(&server.uri(), 2, true)).await;
    assert_eq!(pages.len(), 3);
    assert!(
        all_batches(&pages),
        "every type in the corpus has a scalar kind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn float_cells_one_integral_negative_zero_overflow_and_nan_match() {
    // `1`, `1.0`, `-0`, `1e400` and `NaN` in FLOAT and DOUBLE columns: the row
    // path renders each through `fidelity::float64`, and so must the batch.
    let rows = json!([
        ["1", "1", "1"],
        ["2", "1.0", "1.0"],
        ["3", "-0", "-0"],
        ["4", "1e400", "1e400"],
        ["5", "NaN", "NaN"],
        ["6", "Infinity", "-Infinity"],
        ["7", "0.1", "1.7976931348623157e308"]
    ]);
    let server = serve(&[("id", "LONG"), ("f", "FLOAT"), ("d", "DOUBLE")], rows).await;
    for batch_size in [1, 3, 100] {
        let src = source(&server.uri(), batch_size, true);
        assert!(all_batches(&scalar_pages(&src).await));
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsupported_type_reads_the_whole_statement_on_rows() {
    // Nested types and a type the connector does not know each keep the
    // statement on rows, and the rows are the row path's.
    for (name, ty, cell) in [
        ("array", "ARRAY", "[1,2]"),
        ("map", "MAP", r#"{"a":1}"#),
        ("struct", "STRUCT", r#"{"a":1}"#),
        ("variant-like", "GEOGRAPHY", "POINT(0 0)"),
        ("null-type", "NULL", "x"),
    ] {
        let rows = json!([["1", cell], ["2", cell], ["3", cell]]);
        let server = serve(&[("id", "LONG"), ("v", ty)], rows).await;
        let src = source(&server.uri(), 2, true);
        let pages = scalar_pages(&src).await;
        assert_eq!(pages.len(), 2, "{name}");
        assert!(all_rows(&pages), "{name}: must stay on rows");
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cell_of_the_wrong_shape_demotes_and_keeps_every_value() {
    // A cell the row path keeps as a string in an integer or boolean column
    // (an integer past `i64`, `maybe`) cannot be held by the column: the page in
    // flight and the rest are rows, equal to the row path. Covered at the first
    // row, mid-page and at a page boundary, with a NaN in an earlier column of
    // the failing row so a double count would show.
    for (ty, bad) in [("LONG", "123456789012345678901234"), ("BOOLEAN", "maybe")] {
        for bad_row in [1, 2, 3, 4] {
            let rows: Vec<Value> = (1..=4)
                .map(|id| {
                    let cell = if id == bad_row {
                        bad.to_string()
                    } else if ty == "LONG" {
                        id.to_string()
                    } else {
                        "true".to_string()
                    };
                    json!([id.to_string(), "NaN", cell, format!("s{id}")])
                })
                .collect();
            let server = serve(
                &[("id", "LONG"), ("f", "DOUBLE"), ("v", ty), ("s", "STRING")],
                Value::Array(rows),
            )
            .await;
            let src = source(&server.uri(), 2, true);
            let pages = scalar_pages(&src).await;
            assert!(
                pages.iter().any(|p| matches!(p, ScalarReadPage::Rows(_))),
                "{ty}: bad row {bad_row} must demote"
            );
            faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_demotion_after_a_yielded_batch_keeps_the_earlier_pages_as_batches() {
    let rows = json!([["1", "a"], ["2", "b"], ["x", "c"], ["4", "d"], ["5", "e"]]);
    let server = serve(&[("id", "LONG"), ("s", "STRING")], rows).await;
    let src = source(&server.uri(), 2, true);
    let pages = scalar_pages(&src).await;
    assert!(matches!(pages[0], ScalarReadPage::Batch(_)));
    assert!(matches!(pages[1], ScalarReadPage::Rows(_)));
    assert!(matches!(pages[2], ScalarReadPage::Rows(_)));
    faucet_conformance::assert_scalar_matches_rows(&src, &["s"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    // One-row pages: pages 1 and 3 are typed, page 2 holds only nulls.
    let rows = json!([
        ["1", "7", "x", "true", "1.5"],
        ["2", null, null, null, null],
        ["3", "8", "y", "false", "2.5"]
    ]);
    let server = serve(
        &[
            ("id", "LONG"),
            ("i", "INT"),
            ("s", "STRING"),
            ("b", "BOOLEAN"),
            ("f", "DOUBLE"),
        ],
        rows,
    )
    .await;
    faucet_conformance::assert_scalar_matches_rows(&source(&server.uri(), 1, true), &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pages_cross_result_chunk_boundaries_like_the_row_path() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s3",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "LONG"), ("s", "STRING")]),
            "result": { "chunk_index": 0, "row_count": 3,
                        "data_array": [["1", "a"], ["2", "b"], ["3", "c"]],
                        "next_chunk_index": 1,
                        "next_chunk_internal_link": "/api/2.0/sql/statements/s3/result/chunks/1" }
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/s3/result/chunks/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "chunk_index": 1, "row_count": 2, "data_array": [["4", "d"], ["5", "e"]]
        })))
        .mount(&server)
        .await;
    for batch_size in [2, 5, 100] {
        let src = source(&server.uri(), batch_size, true);
        assert!(all_batches(&scalar_pages(&src).await));
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let server = serve(&[("id", "LONG")], json!([])).await;
    assert!(
        scalar_pages(&source(&server.uri(), 2, true))
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_of_the_wrong_width_is_the_same_error_on_both_paths() {
    let rows = json!([["1", "a"], ["2"]]);
    let server = serve(&[("id", "LONG"), ("s", "STRING")], rows).await;
    let ctx = HashMap::new();
    let scalar = source(&server.uri(), 5, true);
    let Err(err) =
        collect_scalar_read(scalar.stream_scalar_pages(&ctx, 0).expect("scalar read")).await
    else {
        panic!("a short row is refused");
    };
    let row_err = source(&server.uri(), 5, false)
        .fetch_all()
        .await
        .expect_err("a short row is refused");
    assert_eq!(err.to_string(), row_err.to_string());
    assert!(err.to_string().contains("row 1"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn duplicate_column_names_are_the_same_error_on_both_paths() {
    let server = serve(&[("id", "LONG"), ("id", "LONG")], json!([["1", "2"]])).await;
    let ctx = HashMap::new();
    let scalar = source(&server.uri(), 5, true);
    let Err(err) =
        collect_scalar_read(scalar.stream_scalar_pages(&ctx, 0).expect("scalar read")).await
    else {
        panic!("duplicate columns are refused");
    };
    let row_err = source(&server.uri(), 5, false)
        .fetch_all()
        .await
        .expect_err("duplicate columns are refused");
    assert_eq!(err.to_string(), row_err.to_string());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_incomplete_result_is_still_an_error() {
    // The manifest promises three rows; the read path keeps its completeness
    // check on the scalar read.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s9",
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "format": "JSON_ARRAY",
                "total_row_count": 3,
                "schema": { "column_count": 1, "columns": [
                    { "name": "id", "position": 0, "type_name": "LONG" }
                ]}
            },
            "result": { "chunk_index": 0, "row_count": 2, "data_array": [["1"], ["2"]] }
        })))
        .mount(&server)
        .await;
    let src = source(&server.uri(), 5, true);
    let ctx = HashMap::new();
    let Err(err) =
        collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read")).await
    else {
        panic!("an incomplete result is an error");
    };
    assert!(err.to_string().contains("incomplete"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_reads_rows_and_matches_the_row_read() {
    let rows = json!([["1", "2024-01-02"], ["2", "2024-01-03"]]);
    let server = serve(&[("id", "LONG"), ("updated_at", "DATE")], rows).await;
    let mut cfg = config(&server.uri(), 2, true);
    cfg.sql = "SELECT * FROM t WHERE updated_at >= ${bookmark}".into();
    cfg.replication = DatabricksReplication::Incremental {
        column: "updated_at".into(),
        initial_value: json!("2024-01-01"),
    };
    let columnar = source_of(cfg.clone());
    let ctx = HashMap::new();
    assert!(
        columnar.stream_scalar_pages(&ctx, 0).is_none(),
        "an incremental read keeps a bookmark and reads rows"
    );
    assert!(!columnar.capabilities().scalar_columnar());
    cfg.columnar = false;
    let rows = source_of(cfg);
    assert_eq!(
        columnar.fetch_all().await.expect("columnar config, rows"),
        rows.fetch_all().await.expect("rows")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_size_zero_and_the_default_read_rows() {
    let server = serve(&[("id", "LONG")], json!([["1"]])).await;
    let ctx = HashMap::new();
    let zero = source(&server.uri(), 0, true);
    assert!(zero.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!zero.capabilities().scalar_columnar());
    let off = source(&server.uri(), 10, false);
    assert!(off.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!off.capabilities().scalar_columnar());
    let on = source(&server.uri(), 10, true);
    assert!(on.capabilities().scalar_columnar());
}

#[test]
fn columnar_is_off_by_default() {
    let config: DatabricksSourceConfig = serde_json::from_value(json!({
        "workspace_url": "https://x.cloud.databricks.com",
        "warehouse_id": "wh",
        "sql": "SELECT 1",
        "auth": { "type": "pat", "config": { "token": "t" } }
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}

#[test]
fn columnar_with_arrow_native_is_refused() {
    let mut cfg = config("https://x.cloud.databricks.com", 10, true);
    cfg.arrow_native = true;
    let Err(err) = DatabricksSource::new(cfg) else {
        panic!("both flags are refused");
    };
    assert!(err.to_string().contains("cannot be combined"), "{err}");
}

/// Dropping the scalar read before its first page, and after a yielded batch
/// while a demoted rows page is still pending, must neither panic nor deliver a
/// partial page: every page seen is whole and equals the row read's page.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_scalar_read_before_and_after_a_batch_loses_no_page() {
    use futures::StreamExt as _;
    let rows = json!([["1", "a"], ["2", "b"], ["x", "c"], ["4", "d"], ["5", "e"]]);
    let server = serve(&[("id", "LONG"), ("s", "STRING")], rows).await;
    let src = source(&server.uri(), 2, true);
    let ctx = HashMap::new();

    // Cancel before the first page: the stream is built, never polled, dropped.
    drop(src.stream_scalar_pages(&ctx, 0).expect("scalar read"));

    // Cancel after the first (Batch) page; the demoted Rows pages are pending.
    let mut read = src.stream_scalar_pages(&ctx, 0).expect("scalar read");
    let first = read.next().await.expect("a page").expect("ok");
    match first {
        ScalarReadPage::Batch(b) => assert_eq!(b.batch.num_rows(), 2),
        ScalarReadPage::Rows(_) => panic!("the first page must be a batch"),
    }
    drop(read);

    // A fresh read after the drops still returns every row exactly once.
    let pages = scalar_pages(&src).await;
    let total: usize = pages
        .iter()
        .map(|p| match p {
            ScalarReadPage::Batch(b) => b.batch.num_rows(),
            ScalarReadPage::Rows(r) => r.records.len(),
        })
        .sum();
    assert_eq!(total, 5);
}
