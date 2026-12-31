//! Differential tests for the opt-in scalar columnar read (#1191): the scalar
//! read must equal the row read value for value, key for key, page for page,
//! with the same non-finite count. The canned responses are what ClickHouse's
//! HTTP interface sends for `JSONCompactEachRowWithNamesAndTypes` (64-bit
//! integers quoted, denormals quoted), served by a mock; a container-backed
//! test and the conformance check run the same assertion against a real server.
#![cfg(feature = "arrow")]
#![allow(clippy::disallowed_methods)] // raw clients seed rows out of band

mod common;

use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_source_clickhouse::{ClickHouseSource, ClickHouseSourceConfig};
use serde_json::json;
use std::collections::HashMap;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn serve(lines: &[&str]) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string(lines.join("\n") + "\n"))
        .mount(&server)
        .await;
    server
}

fn source(url: &str, batch_size: usize, columnar: bool) -> ClickHouseSource {
    let mut config =
        ClickHouseSourceConfig::new(url, "SELECT * FROM t").with_batch_size(batch_size);
    config.columnar = columnar;
    ClickHouseSource::new(config).expect("source")
}

async fn scalar_pages(src: &ClickHouseSource) -> Vec<ScalarReadPage> {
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

/// One column per scalar kind the read maps: integers of every width (small
/// ones unquoted, 64-bit quoted), a `UInt64` past `i64::MAX`, booleans, text,
/// dates, UUIDs, enums, wrappers, and NULLs.
const TYPED_HEADER: [&str; 2] = [
    r#"["id","u8","i32","i64","u64","ok","s","d","dt","dt64","uid","e","ns","lc"]"#,
    r#"["Int32","UInt8","Int32","Int64","UInt64","Bool","String","Date","DateTime('UTC')","DateTime64(3, 'UTC')","UUID","Enum8('a' = 1, 'b' = 2)","Nullable(String)","LowCardinality(Nullable(String))"]"#,
];

fn typed_rows() -> Vec<&'static str> {
    vec![
        r#"[1,0,-2147483648,"-9223372036854775808","0",true,"","1970-01-01","2026-01-01T00:00:00Z","2026-01-01T00:00:00.123Z","00000000-0000-0000-0000-000000000000","a",null,null]"#,
        r#"[2,255,2147483647,"9223372036854775807","9223372036854775807",false,"x","2149-06-06","2106-02-07T06:28:15Z","2026-01-01T00:00:00.999Z","61f0c404-5cb3-11e7-907b-a6006ad3dba0","b","y","z"]"#,
        r#"[3,1,0,"0","9223372036854775808",true,"quote \" \\ \n é","1970-01-01","2026-01-01T00:00:00Z","2026-01-01T00:00:00.000Z","00000000-0000-0000-0000-000000000001","a","",""]"#,
        r#"[4,2,1,"1","18446744073709551615",null,null,null,null,null,null,null,null,null]"#,
        r#"[5,3,2,"2","1",false,"e","2026-12-31","2026-12-31T23:59:59Z","2026-12-31T23:59:59.001Z","00000000-0000-0000-0000-000000000002","b","n","m"]"#,
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let mut lines = TYPED_HEADER.to_vec();
    lines.extend(typed_rows());
    let server = serve(&lines).await;
    // Page boundaries: inside the result (2), at its end (5) and past it (100).
    for batch_size in [1, 2, 5, 100] {
        let src = source(&server.uri(), batch_size, true);
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let mut lines = TYPED_HEADER.to_vec();
    lines.extend(typed_rows());
    let server = serve(&lines).await;
    let pages = scalar_pages(&source(&server.uri(), 2, true)).await;
    assert_eq!(pages.len(), 3);
    assert!(
        all_batches(&pages),
        "every type in the corpus has a scalar kind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsupported_type_reads_the_whole_statement_on_rows() {
    // Floats, wide integers, decimals, arrays and JSON each keep the statement
    // on rows, and the rows are the row path's.
    for (name, ty, cell) in [
        ("Float64", "Float64", "1"),
        ("Float32", "Nullable(Float32)", "0.5"),
        (
            "Int128",
            "Int128",
            r#""170141183460469231731687303715884105727""#,
        ),
        ("Decimal", "Decimal(38, 10)", r#""1.5000000000""#),
        ("Array", "Array(Int32)", "[1,2]"),
        ("Tuple", "Tuple(a Int32)", "[1]"),
        ("Map", "Map(String, Int32)", r#"{"a":1}"#),
    ] {
        let lines = [
            r#"["id","v"]"#,
            &format!(r#"["Int32","{ty}"]"#),
            &format!("[1,{cell}]"),
            &format!("[2,{cell}]"),
        ];
        let server = serve(&lines).await;
        let src = source(&server.uri(), 1, true);
        let pages = scalar_pages(&src).await;
        assert_eq!(pages.len(), 2, "{name}");
        assert!(all_rows(&pages), "{name}: must stay on rows");
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_denormal_in_a_float_column_is_the_row_paths_counted_null() {
    // The Float column keeps the statement on rows, so the non-finite cell is
    // counted exactly once, by the one decoder (the helper compares counts).
    let lines = [
        r#"["id","f"]"#,
        r#"["Int32","Float64"]"#,
        r#"[1,"nan"]"#,
        r#"[2,"-inf"]"#,
        r#"[3,"1e400"]"#,
        r#"[4,-0]"#,
        r#"[5,1]"#,
    ];
    let server = serve(&lines).await;
    let src = source(&server.uri(), 2, true);
    assert!(all_rows(&scalar_pages(&src).await));
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cell_of_the_wrong_shape_demotes_and_keeps_every_value() {
    // The integer cell of row 3 is unparseable and arrives as text, which an
    // Int column cannot hold: the page in flight and the rest are rows, equal
    // to the row path. Covered at the first row, mid-page and at a boundary.
    for bad_row in [1, 2, 3, 4] {
        let rows: Vec<String> = (1..=4)
            .map(|id| {
                if id == bad_row {
                    format!(r#"[{id},"not-a-number","s{id}"]"#)
                } else {
                    format!(r#"[{id},"{id}","s{id}"]"#)
                }
            })
            .collect();
        let mut lines = vec![
            r#"["id","n","s"]"#.to_string(),
            r#"["Int32","Int64","String"]"#.to_string(),
        ];
        lines.extend(rows);
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        let server = serve(&refs).await;
        let src = source(&server.uri(), 2, true);
        let pages = scalar_pages(&src).await;
        assert!(
            pages.iter().any(|p| matches!(p, ScalarReadPage::Rows(_))),
            "bad row {bad_row} must demote"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_demotion_after_a_yielded_batch_keeps_the_earlier_pages_as_batches() {
    let mut lines = vec![r#"["id","s"]"#, r#"["Int32","String"]"#];
    let rows = [r#"[1,"a"]"#, r#"[2,"b"]"#, r#"[3,7]"#, r#"[4,"d"]"#];
    lines.extend(rows);
    let server = serve(&lines).await;
    let pages = scalar_pages(&source(&server.uri(), 2, true)).await;
    assert!(matches!(pages[0], ScalarReadPage::Batch(_)));
    assert!(matches!(pages[1], ScalarReadPage::Rows(_)));
    faucet_conformance::assert_scalar_matches_rows(&source(&server.uri(), 2, true), &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    // One-row pages: pages 1 and 3 are typed, page 2 holds only nulls.
    let lines = [
        r#"["id","i","s","b","u"]"#,
        r#"["Int32","Nullable(Int32)","Nullable(String)","Nullable(Bool)","Nullable(UInt64)"]"#,
        r#"[1,7,"x",true,"9223372036854775808"]"#,
        r#"[2,null,null,null,null]"#,
        r#"[3,8,"y",false,"1"]"#,
    ];
    let server = serve(&lines).await;
    faucet_conformance::assert_scalar_matches_rows(&source(&server.uri(), 1, true), &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_uint64_column_is_typed_per_page() {
    // Pages of two: ids 1-2 fit i64, ids 3-4 hold a value past it.
    let lines = [
        r#"["id","u"]"#,
        r#"["Int32","UInt64"]"#,
        r#"[1,"1"]"#,
        r#"[2,"9223372036854775807"]"#,
        r#"[3,"9223372036854775808"]"#,
        r#"[4,"18446744073709551615"]"#,
    ];
    let server = serve(&lines).await;
    faucet_conformance::assert_scalar_matches_rows(&source(&server.uri(), 2, true), &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_final_row_without_a_newline_is_not_dropped() {
    // Several rows, and a body whose only data row is unterminated.
    for rows in [
        vec!["[1,\"a\"]", "[2,\"b\"]", "[3,\"c\"]"],
        vec!["[1,\"a\"]"],
    ] {
        let mut lines = vec![r#"["id","s"]"#, r#"["Int32","String"]"#];
        lines.extend(rows.iter().copied());
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lines.join("\n")))
            .mount(&server)
            .await;
        let src = source(&server.uri(), 2, true);
        let total: usize = scalar_pages(&src)
            .await
            .iter()
            .map(|p| match p {
                ScalarReadPage::Batch(b) => b.num_rows(),
                ScalarReadPage::Rows(r) => r.records.len(),
            })
            .sum();
        assert_eq!(total, rows.len(), "the unterminated last row must be read");
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let server = serve(&[r#"["id"]"#, r#"["Int32"]"#]).await;
    assert!(
        scalar_pages(&source(&server.uri(), 2, true))
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncated_body_is_still_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("[\"id\"]\n"))
        .mount(&server)
        .await;
    let src = source(&server.uri(), 2, true);
    let ctx = HashMap::new();
    let err = collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .err()
        .expect("a body that ends before the types is an error");
    assert!(err.to_string().contains("ended"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_reads_rows_and_matches_the_row_read() {
    let lines = [
        r#"["id","updated_at"]"#,
        r#"["Int32","DateTime"]"#,
        r#"[1,"2024-01-02T00:00:00Z"]"#,
        r#"[2,"2024-01-03T00:00:00Z"]"#,
    ];
    let server = serve(&lines).await;
    let mut config = ClickHouseSourceConfig::new(server.uri(), "SELECT id, updated_at FROM t")
        .with_batch_size(2)
        .incremental("updated_at", json!("2024-01-01T00:00:00Z"));
    config.columnar = true;
    let columnar = ClickHouseSource::new(config.clone()).expect("source");
    let ctx = HashMap::new();
    assert!(
        columnar.stream_scalar_pages(&ctx, 0).is_none(),
        "an incremental read keeps a bookmark and reads rows"
    );
    assert!(!columnar.capabilities().scalar_columnar());
    config.columnar = false;
    let rows = ClickHouseSource::new(config).expect("source");
    assert_eq!(
        columnar.fetch_all().await.expect("columnar config, rows"),
        rows.fetch_all().await.expect("rows")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_size_zero_and_the_default_read_rows() {
    let server = serve(&[r#"["id"]"#, r#"["Int32"]"#, "[1]"]).await;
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
    let config: ClickHouseSourceConfig = serde_json::from_value(json!({
        "url": "http://localhost:8123",
        "query": "SELECT 1"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}

async fn http_exec(base: &str, sql: &str) {
    let resp = reqwest::Client::new()
        .post(base)
        .body(sql.to_string())
        .send()
        .await
        .expect("send");
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    assert!(status.is_success(), "{sql}: {status} {body}");
}

/// The same assertion against a real server: its own header, quoting and
/// rendering of every mapped type.
#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_on_a_real_server() {
    let Some((_c, base)) = common::start_clickhouse()
        .await
        .map_err(|e| faucet_conformance::containers::backend_missing(&e.to_string()))
        .ok()
    else {
        return;
    };
    http_exec(
        &base,
        "CREATE TABLE corpus (id UInt32, i8 Int8, u16 UInt16, i64 Int64, u64 UInt64, ok Bool, \
         s String, fs FixedString(3), d Date, d32 Date32, dt DateTime('UTC'), \
         dt64 DateTime64(3, 'UTC'), uid UUID, e Enum8('a' = 1, 'b' = 2), \
         ns Nullable(String), lc LowCardinality(String), ip IPv4) \
         ENGINE = MergeTree ORDER BY id",
    )
    .await;
    http_exec(
        &base,
        "INSERT INTO corpus VALUES \
         (1, -128, 0, -9223372036854775808, 0, true, '', 'abc', '1970-01-01', '1900-01-01', \
          '2026-01-01 00:00:00', '2026-01-01 00:00:00.123', \
          '00000000-0000-0000-0000-000000000000', 'a', NULL, 'x', '0.0.0.0'), \
         (2, 127, 65535, 9223372036854775807, 9223372036854775807, false, 'q\"\\\\é', 'a', \
          '2149-06-06', '2299-12-31', '2106-02-07 06:28:15', '2026-12-31 23:59:59.999', \
          '61f0c404-5cb3-11e7-907b-a6006ad3dba0', 'b', 'y', 'y', '255.255.255.255'), \
         (3, 0, 1, 0, 9223372036854775808, true, 'c', 'b', '2026-01-01', '2026-01-01', \
          '2026-01-01 00:00:00', '2026-01-01 00:00:00.000', \
          '00000000-0000-0000-0000-000000000001', 'a', '', 'z', '10.0.0.1'), \
         (4, 1, 2, 1, 18446744073709551615, false, 'd', 'c', '2026-01-02', '2026-01-02', \
          '2026-01-02 00:00:00', '2026-01-02 00:00:00.000', \
          '00000000-0000-0000-0000-000000000002', 'b', 'n', 'w', '10.0.0.2')",
    )
    .await;
    for batch_size in [1, 3, 100] {
        let mut config = ClickHouseSourceConfig::new(&base, "SELECT * FROM corpus ORDER BY id")
            .with_batch_size(batch_size);
        config.columnar = true;
        let src = ClickHouseSource::new(config).expect("source");
        assert!(
            all_batches(&scalar_pages(&src).await),
            "batch_size {batch_size}"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}
