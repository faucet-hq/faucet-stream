//! Differential tests for the opt-in scalar columnar read (#1191), against a
//! scripted TDS endpoint: over a typed corpus the scalar read must equal the
//! row read value for value, key for key, page for page, with the same
//! non-finite count, and a column the batch cannot hold exactly must make the
//! whole statement (or the rest of it) a row read.
#![cfg(feature = "arrow")]

use std::collections::HashMap;

use faucet_common_mssql::{MssqlTls, MssqlTlsMode};
use faucet_conformance::tds::{Reply, TdsServer, TdsType, TdsValue};
use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_source_mssql::{MssqlReplication, MssqlSource, MssqlSourceConfig};
use serde_json::json;

const QUERY: &str = "SELECT * FROM dbo.corpus";

/// (name, wire type, `system_type_name` the describe reports).
const COLUMNS: &[(&str, TdsType, &str)] = &[
    ("id", TdsType::BigInt, "bigint"),
    ("mid", TdsType::Int, "int"),
    ("small", TdsType::SmallInt, "smallint"),
    ("tiny", TdsType::TinyInt, "tinyint"),
    ("ok", TdsType::Bit, "bit"),
    ("f8", TdsType::Float, "float"),
    ("f4", TdsType::Real, "real"),
    ("n", TdsType::Decimal { scale: 2 }, "decimal(38,2)"),
    ("t", TdsType::NVarChar, "nvarchar(4000)"),
    ("d", TdsType::Date, "date"),
    ("m", TdsType::Money, "money"),
];

fn corpus_rows() -> Vec<Vec<TdsValue>> {
    use TdsValue::*;
    vec![
        vec![
            Int(1),
            Int(1),
            Int(1),
            Int(1),
            Bool(true),
            Float(1.0),
            Float(0.1),
            Decimal(125),
            Str("a".into()),
            Date(739_000),
            Decimal(12_345),
        ],
        vec![
            Int(2),
            Null,
            Null,
            Null,
            Bool(false),
            Float(-0.0),
            Null,
            Null,
            Null,
            Null,
            Null,
        ],
        vec![
            Int(3),
            Int(-2_147_483_648),
            Int(-32_768),
            Int(255),
            Null,
            Float(1.797_693_134_862_315_7e308),
            Float(-3.4e38),
            Decimal(-99_999_999),
            Str("".into()),
            Date(1),
            Decimal(-5),
        ],
        // A NaN and an infinity count as non-finite in both reads.
        vec![
            Int(i64::MAX),
            Int(2_147_483_647),
            Int(32_767),
            Int(0),
            Bool(true),
            Float(f64::NAN),
            Float(f64::INFINITY),
            Decimal(0),
            Str("e".into()),
            Date(739_001),
            Decimal(0),
        ],
        vec![
            Int(5),
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
        ],
    ]
}

fn data(columns: &[(&str, TdsType, &str)], rows: Vec<Vec<TdsValue>>) -> Reply {
    let cols: Vec<(&str, TdsType)> = columns.iter().map(|(n, t, _)| (*n, *t)).collect();
    Reply::rows(&cols, rows)
}

fn describe(columns: &[(&str, TdsType, &str)]) -> Reply {
    Reply::rows(
        &[
            ("name", TdsType::NVarChar),
            ("system_type_name", TdsType::NVarChar),
            ("is_hidden", TdsType::Bit),
        ],
        columns
            .iter()
            .map(|(n, _, ty)| {
                vec![
                    TdsValue::Str((*n).into()),
                    TdsValue::Str((*ty).into()),
                    TdsValue::Bool(false),
                ]
            })
            .collect(),
    )
}

fn config(server: &TdsServer, batch_size: usize, columnar: bool) -> MssqlSourceConfig {
    let mut c = MssqlSourceConfig::new(server.url(), QUERY);
    c.connection.tls = MssqlTls {
        mode: MssqlTlsMode::Disable,
        ca_cert_path: None,
    };
    c.max_connections = 1;
    c.batch_size = batch_size;
    c.columnar = columnar;
    c
}

async fn source(server: &TdsServer, batch_size: usize, columnar: bool) -> MssqlSource {
    MssqlSource::new(config(server, batch_size, columnar))
        .await
        .expect("source")
}

/// A server answering the corpus and describing it as `COLUMNS` says.
async fn corpus_server() -> TdsServer {
    let server = TdsServer::start().await.unwrap();
    server.on(QUERY, data(COLUMNS, corpus_rows()));
    server.on("sp_describe_first_result_set", describe(COLUMNS));
    server
}

async fn scalar_pages(src: &MssqlSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let server = corpus_server().await;
    // Page boundaries: inside the result (2), at its end (5) and past it (100).
    for batch_size in [1, 2, 5, 100] {
        let src = source(&server, batch_size, true).await;
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let server = corpus_server().await;
    let src = source(&server, 2, true).await;
    let pages = scalar_pages(&src).await;
    assert_eq!(pages.len(), 3);
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))),
        "every column in the corpus has a scalar kind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_cannot_be_described_reads_rows() {
    let server = TdsServer::start().await.unwrap();
    server.on(QUERY, data(COLUMNS, corpus_rows()));
    server.on("sp_describe_first_result_set", Reply::error("no probe"));
    let src = source(&server, 2, true).await;
    let pages = scalar_pages(&src).await;
    assert!(!pages.is_empty());
    assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))));
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_with_no_scalar_kind_reads_the_whole_statement_on_rows() {
    let server = TdsServer::start().await.unwrap();
    server.on(QUERY, data(COLUMNS, corpus_rows()));
    let mut described: Vec<_> = COLUMNS.to_vec();
    described[8].2 = "sql_variant";
    server.on("sp_describe_first_result_set", describe(&described));
    let src = source(&server, 2, true).await;
    let pages = scalar_pages(&src).await;
    assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))));
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

/// The describe says `int` but the cell is text: the first row demotes the
/// statement, and the read still equals the row read.
#[tokio::test(flavor = "multi_thread")]
async fn a_cell_of_another_shape_demotes_the_rest_of_the_statement() {
    let server = TdsServer::start().await.unwrap();
    server.on(QUERY, data(COLUMNS, corpus_rows()));
    let mut described: Vec<_> = COLUMNS.to_vec();
    described[8].2 = "int"; // `t` carries text
    server.on("sp_describe_first_result_set", describe(&described));
    let src = source(&server, 2, true).await;
    let pages = scalar_pages(&src).await;
    assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))));
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

/// A described name that differs from the result's own column name never
/// types the read.
#[tokio::test(flavor = "multi_thread")]
async fn described_names_that_differ_from_the_result_read_rows() {
    let server = TdsServer::start().await.unwrap();
    server.on(QUERY, data(COLUMNS, corpus_rows()));
    let mut described: Vec<_> = COLUMNS.to_vec();
    described[0].0 = "other";
    server.on("sp_describe_first_result_set", describe(&described));
    let src = source(&server, 2, true).await;
    let pages = scalar_pages(&src).await;
    assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    let server = corpus_server().await;
    // One-row pages: rows 2 and 5 are null in most columns.
    let src = source(&server, 1, true).await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_reads_rows_and_matches_the_row_read() {
    let server = corpus_server().await;
    let mut c = config(&server, 2, true);
    c.replication = MssqlReplication::Incremental {
        column: "id".into(),
        initial_value: json!(0),
    };
    let columnar = MssqlSource::new(c.clone()).await.expect("source");
    let ctx = HashMap::new();
    assert!(
        columnar.stream_scalar_pages(&ctx, 0).is_none(),
        "an incremental read keeps a bookmark and reads rows"
    );
    assert!(!columnar.capabilities().scalar_columnar());
    c.columnar = false;
    let rows = MssqlSource::new(c).await.expect("source");
    assert_eq!(
        columnar.fetch_all().await.expect("columnar config, rows"),
        rows.fetch_all().await.expect("rows")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_size_zero_and_the_default_read_rows() {
    let server = corpus_server().await;
    let ctx = HashMap::new();
    let zero = source(&server, 0, true).await;
    assert!(zero.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!zero.capabilities().scalar_columnar());
    let off = source(&server, 10, false).await;
    assert!(off.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!off.capabilities().scalar_columnar());
    let on = source(&server, 10, true).await;
    assert!(on.capabilities().scalar_columnar());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let server = TdsServer::start().await.unwrap();
    server.on(QUERY, data(COLUMNS, Vec::new()));
    server.on("sp_describe_first_result_set", describe(COLUMNS));
    let src = source(&server, 2, true).await;
    assert!(scalar_pages(&src).await.is_empty());
}

#[tokio::test]
async fn columnar_is_off_by_default() {
    let config: MssqlSourceConfig = serde_json::from_value(json!({
        "connection_url": "mssql://sa:pw@localhost/db",
        "query": "SELECT 1"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}
