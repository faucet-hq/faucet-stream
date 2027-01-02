//! `file_concurrency` overlaps only the opening of data files: the rows, their
//! order and the page boundaries equal the sequential read.

use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use faucet_core::Source as _;
use faucet_source_delta::{DeltaSource, DeltaSourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};

fn table_of_files(dir: &std::path::Path, files: i64, rows_per_file: i64) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let mut adds = Vec::new();
    for f in 0..files {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(
                (f * rows_per_file..(f + 1) * rows_per_file).collect::<Vec<_>>(),
            ))],
        )
        .unwrap();
        let name = format!("part-{f:03}.parquet");
        let file = std::fs::File::create(dir.join(&name)).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(file, schema.clone(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let size = std::fs::metadata(dir.join(&name)).unwrap().len();
        adds.push(json!({"add": {
            "path": name, "partitionValues": {}, "size": size,
            "modificationTime": 0, "dataChange": true
        }}));
    }
    let log = dir.join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    let schema_string = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}}
    ]})
    .to_string();
    let mut lines = vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {
            "id": "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string,
            "partitionColumns": [],
            "configuration": {},
            "createdTime": 0
        }}),
    ];
    lines.extend(adds);
    let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
    std::fs::write(log.join("00000000000000000000.json"), body).unwrap();
}

async fn read_pages(uri: &str, concurrency: usize) -> Vec<Vec<Value>> {
    let mut cfg = DeltaSourceConfig::new(uri);
    cfg.batch_size = 7;
    cfg.file_concurrency = concurrency;
    let source = DeltaSource::new(cfg).await.expect("source");
    let ctx = std::collections::HashMap::new();
    let mut pages = Vec::new();
    let mut stream = source.stream_pages(&ctx, 7);
    while let Some(p) = stream.next().await {
        pages.push(p.expect("page").records);
    }
    pages
}

#[tokio::test]
async fn overlapped_opens_read_the_same_rows_in_the_same_order_and_pages() {
    let dir = tempfile::tempdir().unwrap();
    table_of_files(dir.path(), 12, 10);
    let uri = dir.path().to_string_lossy().into_owned();
    let sequential = read_pages(&uri, 1).await;
    let total: usize = sequential.iter().map(Vec::len).sum();
    assert_eq!(total, 120);
    for n in [2, 4, 16] {
        assert_eq!(
            read_pages(&uri, n).await,
            sequential,
            "file_concurrency {n}"
        );
    }
}

#[test]
fn file_concurrency_is_bounded() {
    let mut cfg = DeltaSourceConfig::new("/tmp/t");
    assert_eq!(cfg.file_concurrency, 1);
    assert!(cfg.validate().is_ok());
    for bad in [0usize, 17] {
        cfg.file_concurrency = bad;
        assert!(
            cfg.validate().unwrap_err().contains("file_concurrency"),
            "{bad}"
        );
    }
    cfg.file_concurrency = 16;
    assert!(cfg.validate().is_ok());
}
