#![cfg(all(
    feature = "source-mysql",
    feature = "sink-file",
    feature = "source-file",
    feature = "file-format-parquet",
    feature = "arrow"
))]

use assert_cmd::cargo::cargo_bin_cmd;
use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, record_batch_to_values};
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat};
use faucet_source_mysql::{MysqlSource, MysqlSourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use testcontainers::ContainerAsync;
use testcontainers_modules::mysql::Mysql;

const QUERY: &str = "
WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 5)
SELECT CAST(id AS SIGNED) AS id,
       CONCAT('x', id) AS label,
       CAST(1234567890.1234567890 AS DECIMAL(30,10)) AS amount,
       CAST('2026-11-01 12:30:00.123456' AS DATETIME(6)) AS instant,
       CASE WHEN id > 2 THEN CAST(id AS SIGNED) END AS later,
       CAST(1.2 AS DOUBLE) AS fraction,
       CAST(18446744073709551615 AS UNSIGNED) - (id = 2) AS wide,
       NULL AS all_null
FROM n
ORDER BY id
";

async fn mysql() -> Option<(Option<ContainerAsync<Mysql>>, String)> {
    if let Ok(url) = std::env::var("FAUCET_TEST_MYSQL_URL") {
        return Some((None, url));
    }
    let container =
        faucet_conformance::containers::start_or_skip(Mysql::default, &Default::default()).await?;
    let port = container.get_host_port_ipv4(3306).await.unwrap();
    Some((
        Some(container),
        format!("mysql://root@127.0.0.1:{port}/test"),
    ))
}

fn cli_run(dir: &Path, url: &str, query: &str, name: &str, columnar: bool, options: Value) {
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "mysql",
                "config": {
                    "connection_url": "${env:FAUCET_TEST_COLUMNAR_MYSQL}",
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
        .env("FAUCET_TEST_COLUMNAR_MYSQL", url)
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
async fn mysql_scalar_pages_match_rows_and_inferred_parquet() {
    let Some((_c, url)) = mysql().await else {
        return;
    };
    let config = MysqlSourceConfig::new(&url, QUERY).with_batch_size(2);
    let ordinary = MysqlSource::new(config.clone()).await.unwrap();
    let mut config = config;
    config.columnar = true;
    let source = MysqlSource::new(config).await.unwrap();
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
async fn mysql_uses_row_semantics_for_explicit_schema_and_json_queries() {
    let Some((_c, url)) = mysql().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let explicit = json!({"schema": [
        {"name": "amount", "type": {"decimal": {"precision": 20, "scale": 9}}}
    ]});
    let query = "SELECT CAST(1234567890.123456789 AS DECIMAL(30,9)) AS amount";
    cli_run(dir.path(), &url, query, "explicit", false, explicit.clone());
    cli_run(dir.path(), &url, query, "explicit-opt-in", true, explicit);
    assert_eq!(
        read(&dir.path().join("explicit-opt-in.parquet")).await,
        read(&dir.path().join("explicit.parquet")).await
    );

    let query = "WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 5) \
                 SELECT CAST(id AS SIGNED) AS id, JSON_OBJECT('id', id) AS document FROM n ORDER BY id";
    let mut config = MysqlSourceConfig::new(&url, query).with_batch_size(2);
    config.columnar = true;
    let source = MysqlSource::new(config).await.unwrap();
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
async fn mysql_scalar_fan_out_uses_each_parent_bind() {
    let Some((_c, url)) = mysql().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "mysql",
                "config": {
                    "connection_url": "${env:FAUCET_TEST_COLUMNAR_MYSQL}",
                    "query": "SELECT 1 AS id UNION ALL SELECT 2 ORDER BY id"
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
                "source": {"config": {"query": "SELECT CAST(${parent.id} AS SIGNED) AS id", "columnar": true}},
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
