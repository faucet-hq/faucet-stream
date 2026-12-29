//! #789 FILE-17 / FILE-18 / FILE-39 / FILE-49: partition values come from the
//! log, column-mapped tables are refused, nested columns project, and
//! `batch_size: 0` reads one page per file.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatch;
use faucet_core::Source as _;
use faucet_source_delta::{DeltaSource, DeltaSourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};

fn write_parquet(path: &std::path::Path, batch: &RecordBatch, row_group: usize) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(row_group))
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

fn write_log(
    dir: &std::path::Path,
    fields: Value,
    partitions: &[&str],
    config: Value,
    adds: &[(String, Value)],
    protocol: Value,
) {
    let log = dir.join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    let schema_string = json!({"type": "struct", "fields": fields}).to_string();
    let mut lines = vec![
        json!({"protocol": protocol}),
        json!({"metaData": {
            "id": "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string,
            "partitionColumns": partitions,
            "configuration": config,
            "createdTime": 0
        }}),
    ];
    for (path, pv) in adds {
        let size = std::fs::metadata(dir.join(path)).unwrap().len();
        lines.push(json!({"add": {
            "path": path, "partitionValues": pv, "size": size,
            "modificationTime": 0, "dataChange": true
        }}));
    }
    let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
    std::fs::write(log.join("00000000000000000000.json"), body).unwrap();
}

fn ids(n: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from((0..n).collect::<Vec<_>>()))],
    )
    .unwrap()
}

fn plain_protocol() -> Value {
    json!({"minReaderVersion": 1, "minWriterVersion": 2})
}

fn source(dir: &std::path::Path) -> DeltaSourceConfig {
    DeltaSourceConfig::new(dir.to_string_lossy())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_reads_refuse_before_history_and_take_the_last_tied_version() {
    use std::fs::{File, FileTimes};
    use std::time::{Duration, UNIX_EPOCH};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let fields = json!([{"name": "id", "type": "long", "nullable": true, "metadata": {}}]);
    write_parquet(&root.join("v0.parquet"), &ids(1), 100);
    write_log(
        root,
        fields,
        &[],
        json!({}),
        &[("v0.parquet".into(), json!({}))],
        plain_protocol(),
    );
    for version in 0..=4 {
        let log = root.join(format!("_delta_log/{version:020}.json"));
        if version > 0 {
            let path = format!("v{version}.parquet");
            write_parquet(&root.join(&path), &ids(1), 100);
            let size = std::fs::metadata(root.join(&path)).unwrap().len();
            std::fs::write(
                &log,
                format!(
                    "{}\n",
                    json!({"add": {
                        "path": path, "partitionValues": {}, "size": size,
                        "modificationTime": 0, "dataChange": true
                    }})
                ),
            )
            .unwrap();
        }
        let seconds = [1, 2, 2, 2, 3][version];
        File::options()
            .write(true)
            .open(&log)
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(seconds)))
            .unwrap();
    }

    for (timestamp, expected_rows) in [
        ("1970-01-01T00:00:01Z", 1),
        ("1970-01-01T00:00:02Z", 4),
        ("1970-01-01T00:00:02.500Z", 4),
        ("1970-01-01T00:00:03Z", 5),
        ("1970-01-01T00:00:04Z", 5),
    ] {
        let mut cfg = source(root);
        cfg.timestamp = Some(timestamp.into());
        let src = DeltaSource::new(cfg).await.unwrap();
        assert_eq!(
            src.fetch_all().await.unwrap().len(),
            expected_rows,
            "{timestamp}"
        );
    }
    let mut cfg = source(root);
    cfg.timestamp = Some("1970-01-01T00:00:00Z".into());
    let src = DeltaSource::new(cfg).await.unwrap();
    let error = src.fetch_all().await.unwrap_err();
    assert!(
        error.to_string().contains("retained Delta history"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_values_come_from_the_add_action_not_the_path() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("ab/random-prefix.parquet"), &ids(2), 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "region", "type": "string", "nullable": true, "metadata": {}},
            {"name": "n", "type": "long", "nullable": true, "metadata": {}}
        ]),
        &["region", "n"],
        json!({}),
        &[(
            "ab/random-prefix.parquet".into(),
            json!({"region": "eu/west", "n": "7"}),
        )],
        plain_protocol(),
    );
    let rows = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"id": 0, "region": "eu/west", "n": 7}),
            json!({"id": 1, "region": "eu/west", "n": 7})
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_literal_hive_marker_is_distinct_from_a_null_partition() {
    let dir = tempfile::tempdir().unwrap();
    let marker = "__HIVE_DEFAULT_PARTITION__";
    let adds = [
        (
            "region=elsewhere/literal.parquet".to_string(),
            json!({"region": marker, "n": "7"}),
        ),
        (
            format!("region={marker}/null.parquet"),
            json!({"region": null, "n": null}),
        ),
        (
            "region=empty/empty.parquet".to_string(),
            json!({"region": "", "n": ""}),
        ),
        ("missing.parquet".to_string(), json!({})),
    ];
    for (path, _) in &adds {
        write_parquet(&dir.path().join(path), &ids(1), 1);
    }
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "region", "type": "string", "nullable": true, "metadata": {}},
            {"name": "n", "type": "long", "nullable": true, "metadata": {}}
        ]),
        &["region", "n"],
        json!({}),
        &adds,
        plain_protocol(),
    );

    let src = DeltaSource::new(source(dir.path())).await.unwrap();
    let rows = src.fetch_all().await.unwrap();
    let literal = json!({"id": 0, "region": marker, "n": 7});
    let nulls = json!({"id": 0, "region": null, "n": null});
    assert_eq!(rows.len(), 4);
    assert_eq!(rows.iter().filter(|row| *row == &literal).count(), 1);
    assert_eq!(rows.iter().filter(|row| *row == &nulls).count(), 3);
    #[cfg(feature = "arrow")]
    {
        let context = std::collections::HashMap::new();
        let batches = src.stream_batches(&context, 0).collect::<Vec<_>>().await;
        let columnar: Vec<_> = batches
            .into_iter()
            .flat_map(|page| faucet_core::record_batch_to_values(&page.unwrap().batch).unwrap())
            .collect();
        assert_eq!(columnar, rows);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_literal_hive_marker_fails_for_incompatible_partition_types() {
    let assert_conversion_error = |kind: &str, err: &faucet_core::FaucetError| {
        let text = err.to_string();
        assert!(
            text.contains("partition_key")
                || (text.contains("Failed to parse value '__HIVE_DEFAULT_PARTITION__'")
                    && text.contains(kind)),
            "{kind}: {err}"
        );
    };
    for kind in ["integer", "boolean", "date", "binary"] {
        let dir = tempfile::tempdir().unwrap();
        let path = "partition_key=ordinary/a.parquet";
        write_parquet(&dir.path().join(path), &ids(1), 1);
        write_log(
            dir.path(),
            json!([
                {"name": "id", "type": "long", "nullable": true, "metadata": {}},
                {"name": "partition_key", "type": kind, "nullable": true, "metadata": {}}
            ]),
            &["partition_key"],
            json!({}),
            &[(
                path.into(),
                json!({"partition_key": "__HIVE_DEFAULT_PARTITION__"}),
            )],
            plain_protocol(),
        );
        let src = DeltaSource::new(source(dir.path())).await.unwrap();
        let err = src.fetch_all().await.unwrap_err();
        assert_conversion_error(kind, &err);
        #[cfg(feature = "arrow")]
        {
            let context = std::collections::HashMap::new();
            let batches = src.stream_batches(&context, 0).collect::<Vec<_>>().await;
            assert_eq!(batches.len(), 1, "{kind}");
            let Err(err) = &batches[0] else {
                panic!("expected typed conversion to fail");
            };
            assert_conversion_error(kind, err);
        }
    }
}

/// Float partition values decode as the numbers the log spells, and a
/// non-finite one is null.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn float_partition_values_decode_as_numbers() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("a.parquet"), &ids(1), 1_000);
    write_parquet(&dir.path().join("b.parquet"), &ids(1), 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "ratio", "type": "double", "nullable": true, "metadata": {}},
            {"name": "weight", "type": "float", "nullable": true, "metadata": {}}
        ]),
        &["ratio", "weight"],
        json!({}),
        &[
            ("a.parquet".into(), json!({"ratio": "0.1", "weight": "0.5"})),
            (
                "b.parquet".into(),
                json!({"ratio": "-2.25", "weight": "NaN"}),
            ),
        ],
        plain_protocol(),
    );
    let mut rows = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    rows.sort_by_key(|r| r["weight"].is_null());
    assert_eq!(
        rows,
        vec![
            json!({"id": 0, "ratio": 0.1, "weight": 0.5}),
            json!({"id": 0, "ratio": -2.25, "weight": null})
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_mapped_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("part-0.parquet"), &ids(1), 1_000);
    write_log(
        dir.path(),
        json!([{"name": "id", "type": "long", "nullable": true, "metadata": {
            "delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "id"
        }}]),
        &[],
        json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "1"}),
        &[("part-0.parquet".into(), json!({}))],
        json!({"minReaderVersion": 2, "minWriterVersion": 5}),
    );
    let err = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("column mapping"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_columns_project_and_unknown_names_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let inner = Fields::from(vec![Field::new("city", DataType::Utf8, true)]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("addr", DataType::Struct(inner.clone()), true),
    ]));
    let addr = StructArray::new(inner, vec![Arc::new(StringArray::from(vec!["Oslo"]))], None);
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(addr)],
    )
    .unwrap();
    write_parquet(&dir.path().join("part-0.parquet"), &batch, 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "addr", "type": {"type": "struct", "fields": [
                {"name": "city", "type": "string", "nullable": true, "metadata": {}}
            ]}, "nullable": true, "metadata": {}}
        ]),
        &[],
        json!({}),
        &[("part-0.parquet".into(), json!({}))],
        plain_protocol(),
    );
    let mut cfg = source(dir.path());
    cfg.columns = vec!["addr".into()];
    let rows = DeltaSource::new(cfg)
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(rows, vec![json!({"addr": {"city": "Oslo"}})]);

    let mut cfg = source(dir.path());
    cfg.columns = vec!["adress".into()];
    let err = DeltaSource::new(cfg)
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("adress"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_size_zero_reads_one_page_per_file() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("part-0.parquet"), &ids(3_000), 1_000);
    write_log(
        dir.path(),
        json!([{"name": "id", "type": "long", "nullable": true, "metadata": {}}]),
        &[],
        json!({}),
        &[("part-0.parquet".into(), json!({}))],
        plain_protocol(),
    );
    let mut cfg = source(dir.path());
    cfg.batch_size = 0;
    let src = DeltaSource::new(cfg).await.unwrap();
    let ctx = std::collections::HashMap::new();
    let pages: Vec<usize> = src
        .stream_pages(&ctx, 0)
        .map(|p| p.unwrap().records.len())
        .collect()
        .await;
    assert_eq!(pages, vec![3_000]);
    #[cfg(feature = "arrow")]
    {
        let batches: Vec<usize> = src
            .stream_batches(&ctx, 0)
            .map(|p| p.unwrap().batch.num_rows())
            .collect()
            .await;
        assert_eq!(batches, vec![3_000]);
    }
}

/// A data file that is not Parquet fails the read naming the file, on both
/// the row and the columnar path; opening the table is metered on the
/// installed recorder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_data_file_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("part-0.parquet"), b"not parquet at all").unwrap();
    write_log(
        dir.path(),
        json!([{"name": "id", "type": "long", "nullable": true, "metadata": {}}]),
        &[],
        json!({}),
        &[("part-0.parquet".into(), json!({}))],
        plain_protocol(),
    );
    let src = DeltaSource::new(source(dir.path())).await.unwrap();
    let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
    src.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "delta",
        )
        .with_meter(meter.clone()),
    ));
    let ctx = std::collections::HashMap::new();
    let err = std::pin::pin!(
        src.stream_pages(&ctx, 0)
            .filter_map(|p| async move { p.err() })
    )
    .next()
    .await
    .expect("the row path fails");
    assert!(
        err.to_string().contains("could not open data file"),
        "{err}"
    );
    assert!(meter.snapshot().source_roundtrips.values().sum::<u64>() >= 1);
    #[cfg(feature = "arrow")]
    {
        let err = std::pin::pin!(
            src.stream_batches(&ctx, 0)
                .filter_map(|p| async move { p.err() })
        )
        .next()
        .await
        .expect("the columnar path fails");
        assert!(
            err.to_string().contains("could not open data file"),
            "{err}"
        );
    }
}

/// A table evolved by `ADD COLUMNS`: the columnar path gives every batch the
/// table's schema — the old file's batch carries the new column as nulls, and a
/// column stored at a narrower physical type is cast to the table's.
#[cfg(feature = "arrow")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn columnar_batches_carry_the_table_schema_for_an_evolved_table() {
    use arrow::array::{Array, Int32Array};
    let dir = tempfile::tempdir().unwrap();
    // Old file: id stored as int32, no email.
    let old = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)])),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .unwrap();
    let new = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("email", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(StringArray::from(vec!["c@x"])),
        ],
    )
    .unwrap();
    write_parquet(&dir.path().join("old.parquet"), &old, 1_000);
    write_parquet(&dir.path().join("new.parquet"), &new, 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "email", "type": "string", "nullable": true, "metadata": {}}
        ]),
        &[],
        json!({}),
        &[
            ("old.parquet".into(), json!({})),
            ("new.parquet".into(), json!({})),
        ],
        plain_protocol(),
    );
    for columns in [vec![], vec!["id".to_string(), "email".to_string()]] {
        let mut cfg = source(dir.path());
        cfg.columns = columns;
        let src = DeltaSource::new(cfg).await.unwrap();
        let ctx = std::collections::HashMap::new();
        let batches: Vec<RecordBatch> = src
            .stream_batches(&ctx, 0)
            .map(|p| p.unwrap().batch)
            .collect()
            .await;
        assert_eq!(batches.len(), 2);
        for b in &batches {
            let names: Vec<_> = b
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            assert_eq!(names, vec!["id", "email"]);
            assert_eq!(b.schema().field(0).data_type(), &DataType::Int64);
            assert_eq!(b.schema().field(1).data_type(), &DataType::Utf8);
        }
        let old_batch = batches.iter().find(|b| b.num_rows() == 2).unwrap();
        assert_eq!(old_batch.column(1).null_count(), 2);
        let ids = old_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn historical_struct_children_match_by_name() {
    use arrow::array::Array;
    use arrow::buffer::NullBuffer;

    let dir = tempfile::tempdir().unwrap();
    let children: Fields = [
        Arc::new(Field::new("a", DataType::Int64, true)),
        Arc::new(Field::new("b", DataType::Int64, true)),
    ]
    .into();
    let payload = StructArray::try_new(
        children,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
        Some(NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        payload.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(payload)]).unwrap();
    write_parquet(&dir.path().join("old.parquet"), &batch, 1);
    write_log(
        dir.path(),
        json!([{"name": "payload", "nullable": true, "metadata": {}, "type": {
            "type": "struct",
            "fields": [
                {"name": "b", "type": "long", "nullable": true, "metadata": {}},
                {"name": "c", "type": "long", "nullable": true, "metadata": {}}
            ]
        }}]),
        &[],
        json!({}),
        &[("old.parquet".into(), json!({}))],
        plain_protocol(),
    );

    let mut config = source(dir.path());
    config.columns = vec!["payload".into()];
    let src = DeltaSource::new(config).await.unwrap();
    let expected = [
        json!({"payload": {"b": 10, "c": null}}),
        json!({"payload": null}),
    ];
    assert_eq!(src.fetch_all().await.unwrap(), expected);
    #[cfg(feature = "arrow")]
    {
        let context = std::collections::HashMap::new();
        let batches = src.stream_batches(&context, 0).collect::<Vec<_>>().await;
        let columnar: Vec<_> = batches
            .into_iter()
            .flat_map(|page| faucet_core::record_batch_to_values(&page.unwrap().batch).unwrap())
            .collect();
        assert_eq!(columnar, expected);
    }
}

/// Timestamp, decimal and binary partition values render like data columns
/// of the same type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_partition_values_follow_the_value_renderings() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("a.parquet"), &ids(1), 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "ts", "type": "timestamp", "nullable": true, "metadata": {}},
            {"name": "amount", "type": "decimal(10,2)", "nullable": true, "metadata": {}},
            {"name": "tag", "type": "binary", "nullable": true, "metadata": {}}
        ]),
        &["ts", "amount", "tag"],
        json!({}),
        &[(
            "a.parquet".into(),
            json!({"ts": "2026-01-01 00:00:00", "amount": "1.50", "tag": "\u{1}\u{2}\u{3}"}),
        )],
        plain_protocol(),
    );
    let rows = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![json!({
            "id": 0,
            "ts": "2026-01-01T00:00:00.000000Z",
            "amount": "1.50",
            "tag": "AQID"
        })]
    );
}

/// A data file whose add action records no usable size is still read (its
/// footer located from the end of the object) rather than refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_add_action_without_a_size_still_reads() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("part-0.parquet"), &ids(3), 1_000);
    write_log(
        dir.path(),
        json!([{"name": "id", "type": "long", "nullable": true, "metadata": {}}]),
        &[],
        json!({}),
        &[("part-0.parquet".into(), json!({}))],
        plain_protocol(),
    );
    let log = dir.path().join("_delta_log/00000000000000000000.json");
    let body: String = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| {
            let mut action: Value = serde_json::from_str(line).unwrap();
            if let Some(add) = action.get_mut("add") {
                add["size"] = json!(0);
            }
            format!("{action}\n")
        })
        .collect();
    std::fs::write(&log, body).unwrap();
    let rows = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![json!({"id": 0}), json!({"id": 1}), json!({"id": 2})]
    );
}

/// The row path gives an older file the table's shape: a column added after
/// it was written is `null`, and a narrower physical type reads as the
/// table's type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_carry_the_table_schema_for_an_evolved_table() {
    use arrow::array::Int32Array;
    let dir = tempfile::tempdir().unwrap();
    let old = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)])),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .unwrap();
    let new = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("email", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(StringArray::from(vec!["c@x"])),
        ],
    )
    .unwrap();
    write_parquet(&dir.path().join("old.parquet"), &old, 1_000);
    write_parquet(&dir.path().join("new.parquet"), &new, 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "email", "type": "string", "nullable": true, "metadata": {}}
        ]),
        &[],
        json!({}),
        &[
            ("old.parquet".into(), json!({})),
            ("new.parquet".into(), json!({})),
        ],
        plain_protocol(),
    );
    let mut rows = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    rows.sort_by_key(|r| r["id"].as_i64());
    assert_eq!(
        rows,
        vec![
            json!({"id": 1, "email": null}),
            json!({"id": 2, "email": null}),
            json!({"id": 3, "email": "c@x"}),
        ]
    );
}

/// A file that stores a timestamp without a zone reads as the table's UTC
/// `timestamp` on the row path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_naive_timestamp_file_reads_as_the_table_timestamp() {
    use arrow::array::TimestampMicrosecondArray;
    use arrow::datatypes::TimeUnit;
    let dir = tempfile::tempdir().unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )])),
        vec![Arc::new(TimestampMicrosecondArray::from(vec![
            1_767_225_600_000_000i64,
        ]))],
    )
    .unwrap();
    write_parquet(&dir.path().join("a.parquet"), &batch, 1_000);
    write_log(
        dir.path(),
        json!([{"name": "ts", "type": "timestamp", "nullable": true, "metadata": {}}]),
        &[],
        json!({}),
        &[("a.parquet".into(), json!({}))],
        plain_protocol(),
    );
    let rows = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(rows, vec![json!({"ts": "2026-01-01T00:00:00.000000Z"})]);
}

/// A partition value its column type cannot hold fails the read instead of
/// passing through as text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_value_its_type_cannot_hold_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("a.parquet"), &ids(1), 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "n", "type": "integer", "nullable": true, "metadata": {}}
        ]),
        &["n"],
        json!({}),
        &[("a.parquet".into(), json!({"n": "not-a-number"}))],
        plain_protocol(),
    );
    let err = DeltaSource::new(source(dir.path()))
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("n"), "{err}");
}

/// The row path and the columnar path render the same rows for a table
/// partitioned by every type a partition value is decoded as.
#[cfg(feature = "arrow")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn row_and_columnar_paths_render_every_partition_type_alike() {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("a.parquet"), &ids(2), 1_000);
    write_parquet(&dir.path().join("b.parquet"), &ids(1), 1_000);
    write_log(
        dir.path(),
        json!([
            {"name": "id", "type": "long", "nullable": true, "metadata": {}},
            {"name": "s", "type": "string", "nullable": true, "metadata": {}},
            {"name": "i", "type": "integer", "nullable": true, "metadata": {}},
            {"name": "l", "type": "long", "nullable": true, "metadata": {}},
            {"name": "f", "type": "double", "nullable": true, "metadata": {}},
            {"name": "b", "type": "boolean", "nullable": true, "metadata": {}},
            {"name": "d", "type": "date", "nullable": true, "metadata": {}},
            {"name": "ts", "type": "timestamp", "nullable": true, "metadata": {}},
            {"name": "amount", "type": "decimal(10,2)", "nullable": true, "metadata": {}},
            {"name": "tag", "type": "binary", "nullable": true, "metadata": {}}
        ]),
        &["s", "i", "l", "f", "b", "d", "ts", "amount", "tag"],
        json!({}),
        &[
            (
                "a.parquet".into(),
                json!({"s": "eu", "i": "7", "l": "9000000000", "f": "1.5", "b": "true",
                       "d": "2026-01-02", "ts": "2026-01-01 10:00:00", "amount": "1.50",
                       "tag": r"\u0000\u0001\u0041\u00ff"}),
            ),
            (
                "b.parquet".into(),
                json!({"s": null, "i": null, "l": null, "f": null, "b": null,
                       "d": null, "ts": null, "amount": null, "tag": null}),
            ),
        ],
        plain_protocol(),
    );
    let src = DeltaSource::new(source(dir.path())).await.unwrap();
    let rows = src.fetch_all().await.unwrap();
    let ctx = std::collections::HashMap::new();
    let mut columnar = Vec::new();
    let pages: Vec<_> = src.stream_batches(&ctx, 0).collect().await;
    for page in pages {
        columnar.extend(faucet_core::record_batch_to_values(&page.unwrap().batch).unwrap());
    }
    assert_eq!(rows.len(), 3);
    assert_eq!(rows, columnar);
    assert_eq!(rows[0]["i"], json!(7));
    assert_eq!(rows[0]["b"], json!(true));
    assert_eq!(rows[0]["tag"], json!("AAFB/w=="));
    assert_eq!(rows[2]["s"], Value::Null);
}
