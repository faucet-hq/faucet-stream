#![cfg(all(
    feature = "source-mssql",
    feature = "sink-file",
    feature = "source-file",
    feature = "file-format-parquet",
    feature = "arrow"
))]

//! The opt-in MSSQL scalar columnar read through the CLI, against a scripted
//! TDS endpoint: the Parquet file written from batches equals the one written
//! from rows, and a statement the batches cannot hold is read on rows.

use assert_cmd::cargo::cargo_bin_cmd;
use faucet_conformance::tds::{Reply, TdsServer, TdsType, TdsValue};
use faucet_core::Source;
use faucet_core::columnar::record_batch_to_values;
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

const QUERY: &str = "SELECT * FROM dbo.cli_corpus";

fn describe(types: &[(&str, &str)]) -> Reply {
    Reply::rows(
        &[
            ("name", TdsType::NVarChar),
            ("system_type_name", TdsType::NVarChar),
            ("is_hidden", TdsType::Bit),
        ],
        types
            .iter()
            .map(|(n, t)| {
                vec![
                    TdsValue::Str((*n).into()),
                    TdsValue::Str((*t).into()),
                    TdsValue::Bool(false),
                ]
            })
            .collect(),
    )
}

async fn server(types: &[(&str, &str)]) -> TdsServer {
    let server = TdsServer::start().await.unwrap();
    server.on(
        QUERY,
        Reply::rows(
            &[
                ("id", TdsType::BigInt),
                ("label", TdsType::NVarChar),
                ("amount", TdsType::Decimal { scale: 4 }),
                ("fraction", TdsType::Float),
                ("later", TdsType::Int),
            ],
            (1..=5)
                .map(|i| {
                    vec![
                        TdsValue::Int(i),
                        TdsValue::Str(format!("x{i}")),
                        TdsValue::Decimal(i128::from(i) * 12_345),
                        TdsValue::Float(1.25),
                        if i > 2 {
                            TdsValue::Int(i)
                        } else {
                            TdsValue::Null
                        },
                    ]
                })
                .collect(),
        ),
    );
    server.on("sp_describe_first_result_set", describe(types));
    server
}

const TYPES: &[(&str, &str)] = &[
    ("id", "bigint"),
    ("label", "nvarchar(4000)"),
    ("amount", "decimal(38,4)"),
    ("fraction", "float"),
    ("later", "int"),
];

fn cli_run(dir: &Path, server: &TdsServer, name: &str, columnar: bool) -> String {
    let config = json!({
        "version": 1,
        "pipeline": {
            "source": {
                "type": "mssql",
                "config": {
                    "connection_url": server.url(),
                    "tls": {"type": "disable"},
                    "max_connections": 1,
                    "query": QUERY,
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
    String::from_utf8_lossy(&assert.get_output().stderr).into_owned()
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

// Multi-thread: `cli_run` blocks the test thread on the child process, and the
// scripted TDS endpoint must keep answering it from another worker.
#[tokio::test(flavor = "multi_thread")]
async fn mssql_scalar_parquet_equals_the_row_parquet() {
    let server = server(TYPES).await;
    let dir = tempfile::tempdir().unwrap();
    let row_log = cli_run(dir.path(), &server, "row", false);
    assert!(!row_log.contains("using scalar columnar read"), "{row_log}");
    let batch_log = cli_run(dir.path(), &server, "batch", true);
    assert!(
        batch_log.contains("using scalar columnar read"),
        "{batch_log}"
    );
    assert_eq!(
        read(&dir.path().join("batch.parquet")).await,
        read(&dir.path().join("row.parquet")).await
    );
}

// Multi-thread: `cli_run` blocks the test thread on the child process, and the
// scripted TDS endpoint must keep answering it from another worker.
#[tokio::test(flavor = "multi_thread")]
async fn mssql_reads_rows_when_the_shape_has_no_scalar_kind() {
    let mut types = TYPES.to_vec();
    types[4].1 = "sql_variant";
    let server = server(&types).await;
    let dir = tempfile::tempdir().unwrap();
    cli_run(dir.path(), &server, "row", false);
    cli_run(dir.path(), &server, "opt-in", true);
    assert_eq!(
        read(&dir.path().join("opt-in.parquet")).await,
        read(&dir.path().join("row.parquet")).await
    );
}
