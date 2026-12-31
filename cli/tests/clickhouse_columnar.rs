#![cfg(all(
    feature = "source-clickhouse",
    feature = "sink-file",
    feature = "source-file",
    feature = "file-format-parquet",
    feature = "arrow"
))]

//! ClickHouse row and Parquet parity through the CLI (#1191). The server is a
//! mock that answers with the `JSONCompactEachRowWithNamesAndTypes` body the
//! HTTP interface sends, so the test needs no container.

use assert_cmd::cargo::cargo_bin_cmd;
use faucet_core::Source;
use faucet_core::columnar::record_batch_to_values;
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Integers (one past `i64::MAX`), text, a date, a boolean, nulls, and an
/// all-null column, over pages of two. `wide` holds a value past `i64::MAX` in
/// every page: a page infers `UInt64` for it, and one Parquet file cannot hold
/// `Int64` in one page and `UInt64` in another (row path and scalar path alike).
const SCALAR_BODY: &[&str] = &[
    r#"["id","label","day","ok","wide","later","all_null"]"#,
    r#"["Int32","String","Date","Bool","UInt64","Nullable(Int64)","Nullable(String)"]"#,
    r#"[1,"x1","2026-01-01",true,"1",null,null]"#,
    r#"[2,"x2","2026-01-02",false,"9223372036854775808",null,null]"#,
    r#"[3,"x3","2026-01-03",true,"18446744073709551615","3",null]"#,
    r#"[4,"x4","2026-01-04",null,"2","4",null]"#,
    r#"[5,"x5","2026-01-05",false,"18446744073709551614","5",null]"#,
];

/// A float column keeps the whole statement on rows.
const FLOAT_BODY: &[&str] = &[
    r#"["id","f"]"#,
    r#"["Int32","Float64"]"#,
    "[1,1]",
    "[2,0.5]",
    "[3,1.5]",
];

async fn serve(lines: &[&str]) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string(lines.join("\n") + "\n"))
        .mount(&server)
        .await;
    server
}

fn cli_run(dir: &Path, url: &str, name: &str, columnar: bool, expect_batch: bool) {
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "clickhouse",
                "config": {
                    "url": url,
                    "query": "SELECT * FROM t",
                    "batch_size": 2,
                    "columnar": columnar
                }
            },
            "sink": {
                "type": "file",
                "config": {"path": dir.join(format!("{name}.parquet"))}
            }
        }
    });
    let path = dir.join(format!("{name}.json"));
    std::fs::write(&path, config.to_string()).unwrap();
    let assert = cargo_bin_cmd!("faucet")
        .args(["--log-level", "debug", "run", "--no-env-file"])
        .arg(&path)
        .assert()
        .success();
    let log = String::from_utf8_lossy(&assert.get_output().stderr);
    assert_eq!(
        log.contains("using scalar columnar read"),
        expect_batch,
        "{log}"
    );
}

type ParquetFields = BTreeMap<String, (arrow::datatypes::DataType, bool)>;

async fn read(path: &Path) -> (ParquetFields, Vec<Value>) {
    let mut config = FileSourceConfig::new(path.to_str().unwrap());
    config.format = FileSourceFormat::Parquet;
    let source = FileSource::new(config).unwrap();
    let ctx = HashMap::new();
    let mut batches = source.stream_batches(&ctx, 32);
    let first = batches.next().await.unwrap().unwrap();
    let fields = first
        .batch
        .schema()
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                (field.data_type().clone(), field.is_nullable()),
            )
        })
        .collect();
    let mut rows = record_batch_to_values(&first.batch).unwrap();
    while let Some(page) = batches.next().await {
        rows.extend(record_batch_to_values(&page.unwrap().batch).unwrap());
    }
    (fields, rows)
}

#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_scalar_pages_match_the_row_read_in_parquet() {
    let server = serve(SCALAR_BODY).await;
    let dir = tempfile::tempdir().unwrap();
    cli_run(dir.path(), &server.uri(), "row", false, false);
    cli_run(dir.path(), &server.uri(), "batch", true, true);
    let (batch_fields, batch_rows) = read(&dir.path().join("batch.parquet")).await;
    let (row_fields, row_rows) = read(&dir.path().join("row.parquet")).await;
    assert_eq!(batch_fields, row_fields);
    assert_eq!(batch_rows, row_rows);
    assert_eq!(batch_rows.len(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_float_columns_read_rows_and_write_the_same_file() {
    let server = serve(FLOAT_BODY).await;
    let dir = tempfile::tempdir().unwrap();
    cli_run(dir.path(), &server.uri(), "row", false, false);
    // `columnar: true` with a float column: the statement is read on rows.
    cli_run(dir.path(), &server.uri(), "opt-in", true, false);
    assert_eq!(
        read(&dir.path().join("opt-in.parquet")).await,
        read(&dir.path().join("row.parquet")).await
    );
}
