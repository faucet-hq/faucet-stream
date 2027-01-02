//! Delta sink tests against a real table on the local filesystem. The
//! round trips that read the table back with the Delta source live in
//! `crates/interop-tests/tests/delta_roundtrip.rs`.

use faucet_core::Sink;
use faucet_sink_delta::{DeltaSink, DeltaSinkConfig};
use serde_json::json;

fn table_uri(dir: &tempfile::TempDir, name: &str) -> String {
    // Bare absolute path — `ensure_table_uri` promotes it to file://.
    dir.path().join(name).to_string_lossy().into_owned()
}

#[tokio::test]
async fn missing_table_without_create_errors() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "nope");

    let mut cfg = DeltaSinkConfig::new(&uri);
    cfg.create_if_not_missing = false;
    let sink = DeltaSink::new(cfg).await.unwrap();
    let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
    assert!(
        err.to_string().contains("does not exist"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn empty_batch_is_noop() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "empty");
    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    assert_eq!(sink.write_batch(&[]).await.unwrap(), 0);
    // Nothing buffered → flush is a clean no-op.
    sink.flush().await.unwrap();
}

#[tokio::test]
async fn sink_check_passes_on_reachable_store() {
    use faucet_core::check::{CheckContext, ProbeStatus};
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "chk");
    // Table need not exist — create_if_not_missing handles that at write time,
    // so a reachable (local) store passes.
    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    let report = sink.check(&CheckContext::default()).await.unwrap();
    assert!(
        report
            .probes
            .iter()
            .all(|p| matches!(p.status, ProbeStatus::Pass)),
        "sink check should pass: {report:?}"
    );
}

/// #789 FILE-13: a run against an existing table decodes with the table's
/// schema, so whole numbers into a `double` column are accepted.
#[tokio::test]
async fn an_existing_table_keeps_its_own_column_types() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "typed");
    let first = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    first.write_batch(&[json!({"x": 1.5})]).await.unwrap();
    first.flush().await.unwrap();

    let second = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    assert_eq!(second.write_batch(&[json!({"x": 2})]).await.unwrap(), 1);
    second.flush().await.unwrap();
}

/// #789 FILE-12: a fractional value bound for an integer column fails the
/// write instead of being truncated.
#[tokio::test]
async fn a_fractional_value_in_an_integer_column_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "ints");
    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    sink.write_batch(&[json!({"n": 1})]).await.unwrap();
    let err = sink.write_batch(&[json!({"n": 10.5})]).await.unwrap_err();
    assert!(err.to_string().contains("'n'"), "{err}");
}

fn committed_rows(dir: &std::path::Path) -> i64 {
    use deltalake::parquet::file::reader::{FileReader, SerializedFileReader};
    let mut rows = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "parquet") {
            let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
            rows += reader.metadata().file_metadata().num_rows();
        }
    }
    rows
}

/// #789 FILE-40: a page that fails in a later chunk leaves nothing of itself
/// buffered, so the next flush cannot commit its earlier chunks.
#[tokio::test]
async fn a_page_failing_in_a_later_chunk_buffers_none_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "chunks");
    let mut cfg = DeltaSinkConfig::new(&uri);
    cfg.batch_size = 2;
    let sink = DeltaSink::new(cfg).await.unwrap();
    sink.write_batch(&[json!({"id": 1})]).await.unwrap();
    let page = [
        json!({"id": 2}),
        json!({"id": 3}),
        json!({"id": 4}),
        json!({"id": "not-a-number"}),
    ];
    assert!(sink.write_batch(&page).await.is_err());
    sink.flush().await.unwrap();
    assert_eq!(committed_rows(&dir.path().join("chunks")), 1);
}

/// #789 FILE-41: a column null in every sampled record creates the table as
/// a nullable string column instead of failing the create.
#[tokio::test]
async fn a_column_null_in_the_sample_creates_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "sparse");
    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    sink.write_batch(&[json!({"id": 1, "deleted_at": null})])
        .await
        .unwrap();
    sink.write_batch(&[json!({"id": 2, "deleted_at": "2026-10-01"})])
        .await
        .unwrap();
    sink.flush().await.unwrap();
    assert_eq!(committed_rows(&dir.path().join("sparse")), 2);
}

/// Make `path` read-only (or writable again) for its owner.
#[cfg(unix)]
fn set_read_only(path: &std::path::Path, read_only: bool) {
    use std::os::unix::fs::PermissionsExt;
    let mode = if read_only { 0o555 } else { 0o755 };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// A data file that cannot be written fails the commit, poisons the sink, and
/// the metered calls reach the installed recorder.
#[cfg(unix)]
#[tokio::test]
async fn a_commit_that_cannot_write_its_files_fails_the_flush() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "ro_commit");
    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
    sink.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Sink,
            "p",
            "r",
            "delta",
        )
        .with_meter(meter.clone()),
    ));
    sink.write_batch(&[json!({"id": 1})]).await.unwrap();
    sink.flush().await.unwrap();
    assert!(meter.snapshot().sink_roundtrips.values().sum::<u64>() >= 1);

    let root = dir.path().join("ro_commit");
    set_read_only(&root, true);
    sink.write_batch(&[json!({"id": 2})]).await.unwrap();
    let err = sink.flush().await.unwrap_err();
    set_read_only(&root, false);
    assert!(err.to_string().contains("commit failed"), "{err}");
    assert_eq!(committed_rows(&root), 1);
}

/// A page written after the run's deadline has passed fails with that
/// timeout and poisons the sink, so nothing half-buffered is committed.
#[tokio::test]
async fn a_write_after_the_deadline_fails_the_page() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "late_write");
    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    sink.write_batch(&[json!({"id": 1})]).await.unwrap();
    sink.set_call_context(
        faucet_core::CallContext::new().with_deadline(tokio::time::Instant::now()),
    );
    let err = sink.write_batch(&[json!({"id": 2})]).await.unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Timeout { .. }),
        "{err:?}"
    );
    assert!(sink.flush().await.is_err(), "the sink is poisoned");
}

/// A commit started after the run's deadline has passed fails with that
/// timeout.
#[tokio::test]
async fn a_commit_after_the_deadline_fails_the_flush() {
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "late_commit");
    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    sink.write_batch(&[json!({"id": 1})]).await.unwrap();
    sink.set_call_context(
        faucet_core::CallContext::new().with_deadline(tokio::time::Instant::now()),
    );
    let err = sink.flush().await.unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Timeout { .. }),
        "{err:?}"
    );
}

/// Base64 binary values land as their bytes in a table with a `binary`
/// column, including base64 text made only of hex digits.
#[tokio::test]
async fn base64_binary_lands_in_a_binary_column() {
    use deltalake::arrow::array::{Array, BinaryArray};
    use deltalake::kernel::DataType;
    use deltalake::operations::create::CreateBuilder;
    use deltalake::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "bins");
    std::fs::create_dir_all(&uri).unwrap();
    CreateBuilder::new()
        .with_location(format!("file://{uri}"))
        .with_column("id", DataType::LONG, false, None)
        .with_column("b", DataType::BINARY, true, None)
        .await
        .expect("create table");

    let sink = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    sink.write_batch(&[json!({"id": 1, "b": "ABEi"}), json!({"id": 2, "b": "AAAA"})])
        .await
        .expect("write binary values");
    sink.flush().await.unwrap();

    let mut values = Vec::new();
    for entry in std::fs::read_dir(&uri).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "parquet") {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
                    .unwrap()
                    .build()
                    .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                let col = batch.column_by_name("b").unwrap();
                let bin = col.as_any().downcast_ref::<BinaryArray>().unwrap();
                for i in 0..bin.len() {
                    values.push(bin.value(i).to_vec());
                }
            }
        }
    }
    values.sort();
    assert_eq!(values, vec![vec![0, 0, 0], vec![0, 0x11, 0x22]]);
}

/// The columnar path adopts an existing table's schema like the row path:
/// a batch with an extra column and a missing nullable one lands in the
/// table's own column order instead of failing on the batch's shape.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn a_columnar_batch_is_projected_onto_an_existing_table() {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    let dir = tempfile::tempdir().unwrap();
    let uri = table_uri(&dir, "columnar");
    // The table exists with columns (id, name, note).
    let first = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    first
        .write_batch(&[json!({"id": 1, "name": "a", "note": "n"})])
        .await
        .unwrap();
    first.flush().await.unwrap();

    // The batch has a different shape: `extra` is new, `note` is missing.
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, true),
        Field::new("extra", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["b", "c"])),
            Arc::new(Int64Array::from(vec![2, 3])),
            Arc::new(StringArray::from(vec!["x", "y"])),
        ],
    )
    .unwrap();
    let second = DeltaSink::new(DeltaSinkConfig::new(&uri)).await.unwrap();
    assert_eq!(second.write_batch_columnar(&batch).await.unwrap(), 2);
    second.flush().await.unwrap();
    assert_eq!(committed_rows(&dir.path().join("columnar")), 3);
}
