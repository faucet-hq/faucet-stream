#![cfg(all(
    feature = "source-redshift",
    feature = "sink-file",
    feature = "source-file",
    feature = "file-format-parquet",
    feature = "arrow"
))]

//! Redshift row and Parquet parity through the CLI (#1191). Redshift has no
//! local image; a Postgres container serves the same wire protocol.

use assert_cmd::cargo::cargo_bin_cmd;
use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, record_batch_to_values};
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat};
use faucet_source_redshift::{RedshiftSource, RedshiftSourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;

const QUERY: &str = "
SELECT g::bigint AS id,
       'x' || g AS label,
       1234567890.1234567890::numeric(30,10) AS amount,
       '2026-11-01 12:30:00.123456'::timestamp AS instant,
       CASE WHEN g > 2 THEN g::bigint END AS later,
       1.2::float8 AS fraction,
       NULL::text AS all_null
FROM generate_series(1, 5) g
ORDER BY g
";

async fn postgres() -> Option<(ContainerAsync<Postgres>, u16)> {
    let container = faucet_conformance::containers::start_or_skip(
        || Postgres::default().with_tag("16-alpine"),
        &Default::default(),
    )
    .await?;
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    Some((container, port))
}

fn connection(port: u16, query: &str, batch_size: usize, columnar: bool) -> Value {
    json!({
        "host": "127.0.0.1",
        "port": port,
        "database": "postgres",
        "user": "postgres",
        "credentials": {"type": "password", "config": {"password": "postgres"}},
        "tls": false,
        "query": query,
        "batch_size": batch_size,
        "columnar": columnar,
    })
}

fn cli_run(dir: &Path, port: u16, name: &str, columnar: bool, options: Value) {
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {"type": "redshift", "config": connection(port, QUERY, 2, columnar)},
            "sink": {
                "type": "file",
                "config": {"path": dir.join(format!("{name}.parquet")), "parquet": options}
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
    let expect_batch = columnar && options.get("schema").is_none();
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

fn source(port: u16, query: &str, columnar: bool) -> RedshiftSource {
    let config: RedshiftSourceConfig =
        serde_json::from_value(connection(port, query, 2, columnar)).unwrap();
    RedshiftSource::new(config).unwrap()
}

#[tokio::test]
async fn redshift_scalar_pages_match_rows_and_inferred_parquet() {
    let Some((_c, port)) = postgres().await else {
        return;
    };
    let ordinary = source(port, QUERY, false);
    let columnar = source(port, QUERY, true);
    let ctx = HashMap::new();
    let mut pages = columnar.stream_scalar_pages(&ctx, 50).unwrap();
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
    cli_run(dir.path(), port, "row", false, json!({}));
    cli_run(dir.path(), port, "batch", true, json!({}));
    assert_eq!(
        read(&dir.path().join("batch.parquet")).await,
        read(&dir.path().join("row.parquet")).await
    );
}

#[tokio::test]
async fn redshift_uses_row_semantics_for_an_explicit_schema() {
    let Some((_c, port)) = postgres().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let explicit = json!({"schema": [
        {"name": "amount", "type": {"decimal": {"precision": 20, "scale": 9}}}
    ]});
    let query = "SELECT 1234567890.123456789::numeric(30,9) AS amount";
    for (name, columnar) in [("explicit", false), ("explicit-opt-in", true)] {
        let config = json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "redshift", "config": connection(port, query, 2, columnar)},
                "sink": {
                    "type": "file",
                    "config": {"path": dir.path().join(format!("{name}.parquet")), "parquet": explicit}
                }
            }
        });
        let path = dir.path().join(format!("{name}.json"));
        std::fs::write(&path, config.to_string()).unwrap();
        cargo_bin_cmd!("faucet")
            .args(["run", "--no-env-file"])
            .arg(&path)
            .assert()
            .success();
    }
    assert_eq!(
        read(&dir.path().join("explicit-opt-in.parquet")).await,
        read(&dir.path().join("explicit.parquet")).await
    );
}
