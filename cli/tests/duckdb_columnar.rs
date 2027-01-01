#![cfg(all(
    feature = "source-duckdb",
    feature = "sink-file",
    feature = "source-file",
    feature = "file-format-parquet",
    feature = "arrow"
))]

use assert_cmd::cargo::cargo_bin_cmd;
use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, record_batch_to_values};
use faucet_source_duckdb::{DuckdbSource, DuckdbSourceConfig};
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

/// Five rows (pages of 2, 2, 1) over every kind family: ints, a `UBIGINT`
/// typed per page, a double with NaN, a float, exact decimals, temporal text,
/// an all-null column, and a column that is null on the first page only.
const QUERY: &str = "
SELECT i::BIGINT AS id,
       'x' || i AS label,
       (i * 1234567890.1234567890)::DECIMAL(30,10) AS amount,
       TIMESTAMP '2026-11-01 12:30:00.123456' + INTERVAL (i) SECOND AS instant,
       CASE WHEN i > 2 THEN i END AS later,
       CASE WHEN i = 3 THEN 'NaN'::DOUBLE ELSE 1.2 END AS fraction,
       CASE WHEN i = 2 THEN 5::UBIGINT ELSE 18446744073709551615::UBIGINT - i::UBIGINT END AS wide,
       NULL::INTEGER AS all_null
FROM range(1, 6) AS r(i)
ORDER BY id
";

fn cli_run(dir: &Path, query: &str, name: &str, columnar: bool, options: Value) {
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "duckdb",
                "config": {
                    "database": ":memory:",
                    "query": query,
                    "batch_size": 2,
                    "columnar": columnar
                }
            },
            "sink": {
                "type": "file",
                "config": {"path": dir.join(format!("{name}.parquet")), "parquet": options}
            }
        }
    });
    let expect_batch = columnar && options.get("schema").is_none();
    run_config(dir, name, config, expect_batch);
}

fn run_config(dir: &Path, name: &str, config: Value, expect_batch: bool) {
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

#[tokio::test]
async fn duckdb_scalar_pages_match_rows_and_inferred_parquet() {
    let config = DuckdbSourceConfig::new(":memory:", QUERY).with_batch_size(2);
    let ordinary = DuckdbSource::new(config.clone()).await.unwrap();
    let source = DuckdbSource::new(config.with_columnar(true)).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_scalar_pages(&ctx, 50).unwrap();
    let mut lengths = Vec::new();
    let mut rows = Vec::new();
    while let Some(page) = pages.next().await {
        let ScalarReadPage::Batch(page) = page.unwrap() else {
            panic!("expected scalar batch")
        };
        lengths.push(page.num_rows());
        rows.extend(record_batch_to_values(&page.batch).unwrap());
    }
    assert_eq!(lengths, [2, 2, 1]);
    assert_eq!(rows, ordinary.fetch_all().await.unwrap());

    let dir = tempfile::tempdir().unwrap();
    cli_run(dir.path(), QUERY, "row", false, json!({}));
    cli_run(dir.path(), QUERY, "batch", true, json!({}));
    assert_eq!(
        read(&dir.path().join("batch.parquet")).await,
        read(&dir.path().join("row.parquet")).await
    );
}

#[tokio::test]
async fn duckdb_uses_row_semantics_for_explicit_schema_and_unsupported_types() {
    let dir = tempfile::tempdir().unwrap();
    let explicit = json!({"schema": [
        {"name": "amount", "type": {"decimal": {"precision": 20, "scale": 9}}}
    ]});
    let query = "SELECT 1234567890.123456789::DECIMAL(30,9) AS amount";
    cli_run(dir.path(), query, "explicit", false, explicit.clone());
    cli_run(dir.path(), query, "explicit-opt-in", true, explicit);
    assert_eq!(
        read(&dir.path().join("explicit-opt-in.parquet")).await,
        read(&dir.path().join("explicit.parquet")).await
    );

    // A nested column keeps the whole statement on rows.
    let query =
        "SELECT i::BIGINT AS id, {'id': i} AS document FROM range(1, 6) AS r(i) ORDER BY id";
    let config = DuckdbSourceConfig::new(":memory:", query)
        .with_batch_size(2)
        .with_columnar(true);
    let source = DuckdbSource::new(config).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_scalar_pages(&ctx, 4).unwrap();
    let mut ids = Vec::new();
    while let Some(page) = pages.next().await {
        let ScalarReadPage::Rows(page) = page.unwrap() else {
            panic!("expected nested-column fallback")
        };
        ids.extend(
            page.records
                .into_iter()
                .map(|record| record["document"]["id"].clone()),
        );
    }
    assert_eq!(ids, [json!(1), json!(2), json!(3), json!(4), json!(5)]);
}

#[tokio::test]
async fn duckdb_scalar_fan_out_uses_each_parent_bind() {
    let dir = tempfile::tempdir().unwrap();
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "duckdb",
                "config": {
                    "database": ":memory:",
                    "query": "SELECT 1::BIGINT AS id UNION ALL SELECT 2::BIGINT ORDER BY id"
                }
            },
            "sink": {
                "type": "file",
                "config": {"path": dir.path().join("parent.jsonl")}
            }
        },
        "matrix": [
            {"id": "parent"},
            {
                "id": "child",
                "parent": "parent",
                "parent_key": "id",
                "source": {"config": {"query": "SELECT ${parent.id}::BIGINT AS id", "columnar": true}},
                "sink": {"config": {"path": dir.path().join("child-${parent.id}.parquet")}}
            }
        ]
    });
    run_config(dir.path(), "fan-out", config, true);
    for id in [1, 2] {
        assert_eq!(
            read(&dir.path().join(format!("child-{id}.parquet")))
                .await
                .1,
            [json!({"id": id})]
        );
    }
}
