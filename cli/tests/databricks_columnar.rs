#![cfg(all(
    feature = "source-databricks",
    feature = "sink-file",
    feature = "source-file",
    feature = "file-format-parquet",
    feature = "arrow"
))]

//! Databricks row and Parquet parity through the CLI (#1191). The server is a
//! mock that answers with the Statement Execution API result the service sends
//! (every cell a string), so the test needs no workspace.

use assert_cmd::cargo::cargo_bin_cmd;
use faucet_core::Source;
use faucet_core::columnar::record_batch_to_values;
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Integers, floats, text, a date, a boolean, nulls and an all-null column,
/// over pages of two. Every cell is a string, as the API sends it.
fn scalar_body() -> Value {
    result(
        &[
            ("id", "LONG"),
            ("label", "STRING"),
            ("day", "DATE"),
            ("ok", "BOOLEAN"),
            ("score", "DOUBLE"),
            ("later", "INT"),
            ("all_null", "STRING"),
        ],
        json!([
            ["1", "x1", "2026-01-01", "true", "1", null, null],
            ["2", "x2", "2026-01-02", "false", "0.5", null, null],
            ["3", "x3", "2026-01-03", "true", "NaN", "3", null],
            ["4", "x4", "2026-01-04", null, "-0", "4", null],
            ["5", "x5", "2026-01-05", "false", "1e400", "5", null]
        ]),
    )
}

/// A nested column keeps the whole statement on rows.
fn nested_body() -> Value {
    result(
        &[("id", "LONG"), ("tags", "ARRAY")],
        json!([["1", "[1,2]"], ["2", "[3]"], ["3", "[]"]]),
    )
}

fn result(cols: &[(&str, &str)], rows: Value) -> Value {
    let columns: Vec<Value> = cols
        .iter()
        .enumerate()
        .map(|(i, (n, t))| json!({ "name": n, "position": i, "type_name": t }))
        .collect();
    let count = rows.as_array().map_or(0, Vec::len);
    json!({
        "statement_id": "s1",
        "status": { "state": "SUCCEEDED" },
        "manifest": { "format": "JSON_ARRAY", "schema": { "column_count": columns.len(), "columns": columns } },
        "result": { "chunk_index": 0, "row_offset": 0, "row_count": count, "data_array": rows }
    })
}

async fn serve(body: Value) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(&server)
        .await;
    server
}

fn cli_run(dir: &Path, url: &str, name: &str, columnar: bool, expect_batch: bool) {
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "databricks",
                "config": {
                    "workspace_url": url,
                    "warehouse_id": "wh1",
                    "sql": "SELECT * FROM t",
                    "auth": {"type": "pat", "config": {"token": "tok"}},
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
async fn databricks_scalar_pages_match_the_row_read_in_parquet() {
    let server = serve(scalar_body()).await;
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
async fn databricks_nested_columns_read_rows_and_write_the_same_file() {
    let server = serve(nested_body()).await;
    let dir = tempfile::tempdir().unwrap();
    cli_run(dir.path(), &server.uri(), "row", false, false);
    // `columnar: true` with a nested column: the statement is read on rows.
    cli_run(dir.path(), &server.uri(), "opt-in", true, false);
    assert_eq!(
        read(&dir.path().join("opt-in.parquet")).await,
        read(&dir.path().join("row.parquet")).await
    );
}
