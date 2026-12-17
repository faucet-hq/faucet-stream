#![cfg(all(
    feature = "source-postgres",
    feature = "sink-file",
    feature = "source-file",
    feature = "file-format-parquet",
    feature = "arrow"
))]

use assert_cmd::cargo::cargo_bin_cmd;
use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, record_batch_to_values};
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat};
use faucet_source_postgres::{PostgresSource, PostgresSourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;

const QUERY: &str = "
SELECT id::bigint AS id, (id = 2) AS flag, 'x' || id AS label,
       1234567890.1234567890123456789::numeric AS amount,
       '2026-11-01 12:30:00.123456+00'::timestamptz AS instant,
       CASE WHEN id > 2 THEN id::bigint END AS later,
       CASE WHEN id = 2 THEN 'NaN'::real ELSE 1.2::real END AS fraction,
       NULL::text AS all_null
FROM generate_series(1, 5) id
ORDER BY id
";

async fn postgres() -> Option<(Option<ContainerAsync<Postgres>>, String)> {
    if let Ok(url) = std::env::var("FAUCET_TEST_POSTGRES_URL") {
        return Some((None, url));
    }
    let pg = faucet_conformance::containers::start_or_skip(
        || Postgres::default().with_tag("16-alpine"),
        &Default::default(),
    )
    .await?;
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    Some((
        Some(pg),
        format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"),
    ))
}

fn cli_run(dir: &Path, url: &str, query: &str, name: &str, columnar: bool, options: Value) {
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "postgres",
                "config": {
                    "connection_url": "${env:FAUCET_TEST_COLUMNAR_PG}",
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
    run_config(dir, url, name, config, expect_batch);
}

fn run_config(dir: &Path, url: &str, name: &str, config: Value, expect_batch: bool) {
    let path = dir.join(format!("{name}.json"));
    std::fs::write(&path, config.to_string()).unwrap();
    let assert = cargo_bin_cmd!("faucet")
        .env("FAUCET_TEST_COLUMNAR_PG", url)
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
async fn postgres_scalar_pages_match_rows_and_inferred_parquet() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let config = PostgresSourceConfig::new(&url, QUERY).with_batch_size(2);
    let ordinary = PostgresSource::new(config.clone()).await.unwrap();
    let mut config = config;
    config.columnar = true;
    let source = PostgresSource::new(config).await.unwrap();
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
    cli_run(dir.path(), &url, QUERY, "row", false, json!({}));
    cli_run(dir.path(), &url, QUERY, "batch", true, json!({}));
    assert_eq!(
        read(&dir.path().join("batch.parquet")).await,
        read(&dir.path().join("row.parquet")).await
    );
}

#[tokio::test]
async fn postgres_uses_row_semantics_for_explicit_schema_and_json_queries() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let explicit = json!({"schema": [
        {"name": "amount", "type": {"decimal": {"precision": 20, "scale": 9}}}
    ]});
    let query = "SELECT 1234567890.123456789::numeric AS amount";
    cli_run(dir.path(), &url, query, "explicit", false, explicit.clone());
    cli_run(dir.path(), &url, query, "explicit-opt-in", true, explicit);
    assert_eq!(
        read(&dir.path().join("explicit-opt-in.parquet")).await,
        read(&dir.path().join("explicit.parquet")).await
    );

    let query = "SELECT id, jsonb_build_object('id', id) AS document FROM generate_series(1, 5) id ORDER BY id";
    let mut config = PostgresSourceConfig::new(&url, query).with_batch_size(2);
    config.columnar = true;
    let source = PostgresSource::new(config).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_scalar_pages(&ctx, 4).unwrap();
    let mut ids = Vec::new();
    while let Some(page) = pages.next().await {
        let ScalarReadPage::Rows(page) = page.unwrap() else {
            panic!("expected JSON fallback")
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
async fn postgres_scalar_fan_out_uses_each_parent_bind() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "postgres",
                "config": {
                    "connection_url": "${env:FAUCET_TEST_COLUMNAR_PG}",
                    "query": "SELECT id::bigint FROM generate_series(1, 2) id ORDER BY id"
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
                "source": {"config": {"query": "SELECT ${parent.id}::bigint AS id", "columnar": true}},
                "sink": {"config": {"path": dir.path().join("child-${parent.id}.parquet")}}
            }
        ]
    });
    run_config(dir.path(), &url, "fan-out", config, true);
    for id in [1, 2] {
        assert_eq!(
            read(&dir.path().join(format!("child-{id}.parquet")))
                .await
                .1,
            [json!({"id": id})]
        );
    }
}

#[tokio::test]
async fn inferred_parquet_preserves_scalar_schema_across_null_only_pages() {
    use arrow::array::{Int64Array, NullArray, RecordBatch};
    use faucet_core::Sink;
    use faucet_sink_file::{FileSink, FileSinkConfig};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let row_path = dir.path().join("row.parquet");
    let arrow_path = dir.path().join("arrow.parquet");
    let sink = |path: &Path| FileSink::new(FileSinkConfig::new(path.to_str().unwrap())).unwrap();
    let rows = sink(&row_path);
    let batches = sink(&arrow_path);
    assert!(batches.accepts_scalar_batches());

    rows.write_batch(&[json!({"id": null})]).await.unwrap();
    rows.write_batch(&[json!({"id": i64::MAX})]).await.unwrap();
    rows.write_batch(&[json!({"id": null})]).await.unwrap();
    rows.flush().await.unwrap();
    for batch in [
        RecordBatch::try_from_iter([("id", Arc::new(NullArray::new(1)) as arrow::array::ArrayRef)])
            .unwrap(),
        RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![Some(i64::MAX)])) as arrow::array::ArrayRef,
        )])
        .unwrap(),
        RecordBatch::try_from_iter([("id", Arc::new(NullArray::new(1)) as arrow::array::ArrayRef)])
            .unwrap(),
    ] {
        batches.write_batch_columnar(&batch).await.unwrap();
    }
    batches.flush().await.unwrap();
    assert_eq!(read(&row_path).await, read(&arrow_path).await);
}
