#![allow(deprecated)]
//! #789 FILE-08: `append: true` continues the existing file's header and
//! writes a header into a file that does not exist yet.

use faucet_core::{Sink, json};
use faucet_sink_csv::config::OnUnknownField;
use faucet_sink_csv::{CsvSink, CsvSinkConfig};

async fn write(cfg: CsvSinkConfig, rows: &[faucet_core::Value]) -> Result<(), String> {
    let sink = CsvSink::new(cfg);
    sink.write_batch(rows).await.map_err(|e| e.to_string())?;
    sink.flush().await.map_err(|e| e.to_string())
}

#[tokio::test]
async fn appending_keeps_the_existing_header_and_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.csv");
    let cfg = || CsvSinkConfig::new(path.to_string_lossy()).append(true);

    write(cfg(), &[json!({"id": 1, "name": "a"})])
        .await
        .unwrap();
    write(cfg(), &[json!({"name": "b", "id": 2})])
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "id,name\n1,a\n2,b\n",
        "a new file gets its header; a later run keeps its column order"
    );

    let err = write(
        cfg().on_unknown_field(OnUnknownField::Error),
        &[json!({"id": 3, "extra": "x"})],
    )
    .await
    .unwrap_err();
    assert!(err.contains("extra"), "{err}");
}

#[tokio::test]
async fn appending_to_an_empty_file_writes_the_header() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.csv");
    std::fs::write(&path, "").unwrap();
    write(
        CsvSinkConfig::new(path.to_string_lossy()).append(true),
        &[json!({"id": 1})],
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "id\n1\n");
}

#[cfg(feature = "compression")]
#[tokio::test]
async fn appending_to_a_gzip_file_reads_its_header() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.csv.gz");
    let cfg = || CsvSinkConfig::new(path.to_string_lossy()).append(true);
    write(cfg(), &[json!({"a": 1, "b": 2})]).await.unwrap();
    write(cfg(), &[json!({"b": 4, "a": 3})]).await.unwrap();
    let mut text = String::new();
    std::io::Read::read_to_string(
        &mut flate2::read::MultiGzDecoder::new(std::fs::File::open(&path).unwrap()),
        &mut text,
    )
    .unwrap();
    assert_eq!(text, "a,b\n1,2\n3,4\n");
}

#[tokio::test]
async fn an_unreadable_append_target_fails_naming_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let blocker = dir.path().join("plain");
    std::fs::write(&blocker, "x").unwrap();
    let under_a_file = blocker.join("out.csv");
    let e = write(
        CsvSinkConfig::new(under_a_file.to_string_lossy()).append(true),
        &[json!({"id": 1})],
    )
    .await
    .unwrap_err();
    assert!(e.contains("failed to inspect"), "{e}");

    let bad = dir.path().join("bad.csv");
    std::fs::write(&bad, b"\xff\xfe,\xff\n").unwrap();
    let e = write(
        CsvSinkConfig::new(bad.to_string_lossy()).append(true),
        &[json!({"id": 1})],
    )
    .await
    .unwrap_err();
    assert!(e.contains("failed to read the header"), "{e}");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let locked = dir.path().join("locked.csv");
        std::fs::write(&locked, "id\n1\n").unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o200)).unwrap();
        let e = write(
            CsvSinkConfig::new(locked.to_string_lossy()).append(true),
            &[json!({"id": 2})],
        )
        .await
        .unwrap_err();
        assert!(e.contains("failed to open"), "{e}");
    }
}

#[tokio::test]
async fn headerless_append_refuses_existing_rows_before_tail_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.csv");
    let original = b"1,a\n2,b";
    std::fs::write(&path, original).unwrap();
    let sink = CsvSink::new(
        CsvSinkConfig::new(path.to_string_lossy())
            .append(true)
            .write_headers(false),
    );

    let error = sink
        .write_batch(&[json!({"email": "sample", "rank": 3})])
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        faucet_core::FaucetError::Sink(message)
            if message.contains("cannot append without headers")
                && message.contains(path.to_string_lossy().as_ref())
    ));
    assert_eq!(std::fs::read(&path).unwrap().as_slice(), original);
}

#[tokio::test]
async fn headerless_append_accepts_missing_or_empty_files_and_reopens_with_frozen_columns() {
    let dir = tempfile::tempdir().unwrap();
    let empty = dir.path().join("empty.csv");
    std::fs::File::create(&empty).unwrap();

    for path in [dir.path().join("missing.csv"), empty] {
        let sink = CsvSink::new(
            CsvSinkConfig::new(path.to_string_lossy())
                .append(true)
                .write_headers(false),
        );
        assert_eq!(
            sink.write_batch(&[json!({"a": 1, "b": 2})]).await.unwrap(),
            1
        );
        sink.flush().await.unwrap();
        assert_eq!(sink.write_batch(&[json!({"b": 3})]).await.unwrap(), 1);
        sink.flush().await.unwrap();

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "1,2\n,3\n");
    }
}

#[tokio::test]
async fn headerless_append_reports_metadata_errors() {
    let dir = tempfile::tempdir().unwrap();
    let parent = dir.path().join("plain");
    std::fs::write(&parent, b"sample").unwrap();
    let path = parent.join("out.csv");

    let error = write(
        CsvSinkConfig::new(path.to_string_lossy())
            .append(true)
            .write_headers(false),
        &[json!({"id": 1})],
    )
    .await
    .unwrap_err();
    assert!(error.contains("failed to inspect"), "{error}");
    assert!(error.contains(path.to_string_lossy().as_ref()), "{error}");
}

#[cfg(feature = "compression")]
#[tokio::test]
async fn headerless_append_refuses_an_encoded_empty_stream() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.csv.gz");
    let original = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default())
        .finish()
        .unwrap();
    std::fs::write(&path, &original).unwrap();

    let error = write(
        CsvSinkConfig::new(path.to_string_lossy())
            .append(true)
            .write_headers(false),
        &[json!({"id": 1})],
    )
    .await
    .unwrap_err();
    assert!(error.contains("cannot append without headers"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), original);
}
