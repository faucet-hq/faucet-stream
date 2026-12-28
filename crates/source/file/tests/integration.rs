#![allow(deprecated)]

//! End-to-end reads through `FileSource` against real files on disk and a
//! wiremock HTTP server (#720, #719).
#![cfg(feature = "file-formats")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_core::check::CheckContext;
use faucet_core::file_format::{FileFormat, FormatOptions, encode};
use faucet_core::{MemoryStateStore, Pipeline, Sink, Source, StateStore};
use faucet_source_file::{FileSource, FileSourceConfig, FileSourceFormat, IncrementalBy};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};

fn write(dir: &Path, name: &str, bytes: &[u8]) -> String {
    let p = dir.join(name);
    if let Some(parent) = p.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&p, bytes).unwrap();
    p.to_string_lossy().into_owned()
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(bytes).unwrap();
    e.finish().unwrap()
}

fn dir_str(dir: &Path) -> String {
    dir.to_string_lossy().into_owned()
}

async fn read_all(src: &FileSource) -> Result<Vec<Value>, String> {
    let ctx = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 0);
    let mut out = Vec::new();
    while let Some(p) = pages.next().await {
        out.extend(p.map_err(|e| e.to_string())?.records);
    }
    Ok(out)
}

/// A sink that keeps what it is handed.
#[derive(Default, Clone)]
struct Capture(Arc<Mutex<Vec<Value>>>);

#[async_trait::async_trait]
impl Sink for Capture {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, faucet_core::FaucetError> {
        self.0.lock().unwrap().extend_from_slice(records);
        Ok(records.len())
    }
}

#[tokio::test]
async fn a_directory_of_mixed_formats_reads_in_one_run() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(
        d,
        "a.jsonl",
        b"{\"src\":\"jsonl\",\"n\":1}\n\n{\"src\":\"jsonl\",\"n\":2}\n",
    );
    write(d, "b.json", br#"[{"src":"json","n":3}]"#);
    write(d, "c.csv.gz", &gzip(b"src,n\ncsv,4\n"));
    let xlsx = encode(
        &[json!({"src": "xlsx", "n": 5})],
        FileFormat::Xlsx,
        &FormatOptions::default(),
    )
    .unwrap();
    write(d, "d.xlsx", &xlsx);
    write(d, "notes.md", b"# not data");
    write(d, "e.txt", b"hello");

    let src = FileSource::new(FileSourceConfig::new(dir_str(d)).with_batch_size(2)).unwrap();
    let rows = read_all(&src).await.unwrap();
    let srcs: Vec<&str> = rows.iter().filter_map(|r| r["src"].as_str()).collect();
    assert_eq!(srcs, ["jsonl", "jsonl", "json", "csv", "xlsx"]);
    assert_eq!(rows[3]["n"], json!("4"), "CSV cells are text");
    assert_eq!(rows[5]["content"], json!("hello"));
    assert!(rows[5]["path"].as_str().unwrap().ends_with("e.txt"));
    assert_eq!(src.fetch_with_context(&HashMap::new()).await.unwrap(), rows);

    let mut strict = FileSourceConfig::new(dir_str(d));
    strict.strict = true;
    let err = read_all(&FileSource::new(strict).unwrap())
        .await
        .unwrap_err();
    assert!(err.contains("notes.md") && err.contains("strict"), "{err}");
}

#[cfg(unix)]
#[tokio::test]
async fn a_recursive_walk_lists_each_directory_once_through_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "top.jsonl", b"{\"a\":1}\n");
    write(d, "sub/x.jsonl", b"{\"a\":2}\n");
    std::os::unix::fs::symlink(d, d.join("sub/loop")).unwrap();
    std::os::unix::fs::symlink(d.join("sub"), d.join("alias")).unwrap();
    let deep = FileSource::new(FileSourceConfig::new(dir_str(d)).recursive(true)).unwrap();
    let mut rows = read_all(&deep).await.unwrap();
    rows.sort_by_key(|r| r["a"].as_i64());
    assert_eq!(rows, vec![json!({"a": 1}), json!({"a": 2})]);
}

/// A directory reachable directly and through a symlink that sorts first is
/// listed under its real path, whatever the directory order on disk.
#[cfg(unix)]
#[tokio::test]
async fn a_recursive_listing_prefers_the_real_path_over_a_symlinked_alias() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "sub/x.jsonl", b"{\"a\":2}\n");
    std::os::unix::fs::symlink(d.join("sub"), d.join("alias")).unwrap();
    let deep = FileSource::new(FileSourceConfig::new(dir_str(d)).recursive(true)).unwrap();
    let names: Vec<String> = deep
        .discover()
        .await
        .unwrap()
        .into_iter()
        .map(|ds| ds.name)
        .collect();
    assert_eq!(
        names,
        vec![format!("sub{}x.jsonl", std::path::MAIN_SEPARATOR)]
    );
}

#[tokio::test]
async fn globs_recursion_explicit_formats_and_limits() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "top.jsonl", b"{\"a\":1}\n");
    write(d, "nested/deep/x.jsonl", b"{\"a\":2}\n");
    write(d, "nested/y.data", b"{\"a\":3}\n");

    let flat = FileSource::new(FileSourceConfig::new(dir_str(d))).unwrap();
    assert_eq!(read_all(&flat).await.unwrap().len(), 1);
    let deep = FileSource::new(FileSourceConfig::new(dir_str(d)).recursive(true)).unwrap();
    assert_eq!(
        read_all(&deep).await.unwrap().len(),
        2,
        "the .data file is skipped under auto"
    );
    let explicit = FileSource::new(
        FileSourceConfig::new(format!("{}/**/*", dir_str(d))).format(FileSourceFormat::JsonLines),
    )
    .unwrap();
    assert_eq!(read_all(&explicit).await.unwrap().len(), 3);
    let mut capped = FileSourceConfig::new(dir_str(d)).recursive(true);
    capped.max_files = Some(1);
    assert_eq!(
        read_all(&FileSource::new(capped).unwrap())
            .await
            .unwrap()
            .len(),
        1
    );

    let two = write(d, "two.jsonl", b"{\"a\":1}\n{\"a\":2}\n");
    let bad = FileSourceConfig::new(two).format(FileSourceFormat::JsonArray);
    let err = read_all(&FileSource::new(bad).unwrap()).await.unwrap_err();
    assert!(err.contains("two.jsonl"), "{err}");
    let broken = write(d, "broken.jsonl", b"{nope\n");
    let err = read_all(&FileSource::new(FileSourceConfig::new(broken)).unwrap())
        .await
        .unwrap_err();
    assert!(err.contains("line 1"), "{err}");
    let missing =
        FileSource::new(FileSourceConfig::new(format!("{}/missing", dir_str(d)))).unwrap();
    assert!(read_all(&missing).await.unwrap_err().contains("missing"));
    let raw = write(d, "bin.txt", &[0xff, 0xfe]);
    assert!(
        read_all(&FileSource::new(FileSourceConfig::new(raw)).unwrap())
            .await
            .unwrap_err()
            .contains("UTF-8")
    );
}

#[tokio::test]
async fn incremental_by_mtime_picks_up_only_a_new_file_through_the_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "one.jsonl", b"{\"n\":1}\n");
    write(d, "two.jsonl", b"{\"n\":2}\n");
    let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
    let config = FileSourceConfig::new(dir_str(d)).incremental(IncrementalBy::Mtime);

    let run = |store: Arc<dyn StateStore>, config: FileSourceConfig| async move {
        let src = FileSource::new(config).unwrap();
        let sink = Capture::default();
        Pipeline::new(&src, &sink)
            .with_state_store(store)
            .run()
            .await
            .unwrap();
        sink.0.lock().unwrap().clone()
    };
    assert_eq!(
        run(store.clone(), config.clone()).await,
        vec![json!({"n": 1}), json!({"n": 2})]
    );
    assert!(
        run(store.clone(), config.clone()).await.is_empty(),
        "nothing new"
    );
    std::thread::sleep(std::time::Duration::from_millis(20));
    write(d, "three.jsonl", b"{\"n\":3}\n");
    assert_eq!(
        run(store.clone(), config.clone()).await,
        vec![json!({"n": 3})]
    );

    let key = FileSource::new(config.clone())
        .unwrap()
        .state_key()
        .unwrap();
    let stored =
        faucet_core::state_version::peel_versioned(&store.get(&key).await.unwrap().unwrap());
    assert_eq!(stored["by"], json!("mtime"));
    let wrong_mode = FileSource::new(config.incremental(IncrementalBy::Name)).unwrap();
    assert!(wrong_mode.apply_start_bookmark(stored).await.is_err());
}

#[tokio::test]
async fn incremental_by_name_resumes_after_the_last_file() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "2026-01.jsonl", b"{\"m\":1}\n");
    write(d, "2026-02.jsonl", b"{\"m\":2}\n");
    let src = FileSource::new(FileSourceConfig::new(dir_str(d)).incremental(IncrementalBy::Name))
        .unwrap();
    let ctx = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 0);
    let mut marks = Vec::new();
    while let Some(p) = pages.next().await {
        if let Some(b) = p.unwrap().bookmark {
            marks.push(b);
        }
    }
    drop(pages);
    assert_eq!(marks.len(), 2, "one bookmark per file");
    write(d, "2026-03.jsonl", b"{\"m\":3}\n");
    let next = FileSource::new(FileSourceConfig::new(dir_str(d)).incremental(IncrementalBy::Name))
        .unwrap();
    next.apply_start_bookmark(marks[1].clone()).await.unwrap();
    next.apply_start_bookmark(Value::Null).await.unwrap();
    assert_eq!(read_all(&next).await.unwrap(), vec![json!({"m": 3})]);
    let plain = FileSource::new(FileSourceConfig::new(dir_str(d))).unwrap();
    assert!(plain.state_key().is_none());
    plain
        .apply_start_bookmark(json!({"ignored": true}))
        .await
        .unwrap();
}

#[tokio::test]
async fn files_still_being_written_are_left_for_a_later_run() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "fresh.jsonl", b"{\"n\":1}\n");
    let mut cfg = FileSourceConfig::new(dir_str(dir.path()));
    cfg.stable_for_secs = Some(3600);
    assert!(
        read_all(&FileSource::new(cfg.clone()).unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    cfg.stable_for_secs = Some(0);
    assert_eq!(
        read_all(&FileSource::new(cfg).unwrap())
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn name_mode_never_skips_a_file_that_settles_after_a_later_name() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let early = write(d, "export-2026-09-27.jsonl", b"{\"d\":27}\n");
    write(d, "export-2026-09-28.jsonl", b"{\"d\":28}\n");
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);
    std::fs::File::options()
        .write(true)
        .open(d.join("export-2026-09-28.jsonl"))
        .unwrap()
        .set_modified(old)
        .unwrap();
    let mut cfg = FileSourceConfig::new(dir_str(d)).incremental(IncrementalBy::Name);
    cfg.stable_for_secs = Some(3600);
    let first = FileSource::new(cfg.clone()).unwrap();
    let ctx = HashMap::new();
    let mut pages = first.stream_pages(&ctx, 0);
    let mut records = Vec::new();
    let mut mark = None;
    while let Some(p) = pages.next().await {
        let p = p.unwrap();
        records.extend(p.records);
        mark = p.bookmark.or(mark);
    }
    drop(pages);
    assert!(
        records.is_empty(),
        "the later name waits for the unsettled file"
    );
    assert!(mark.is_none());
    // The upload finishes; both files are read in name order.
    std::fs::File::options()
        .write(true)
        .open(&early)
        .unwrap()
        .set_modified(old)
        .unwrap();
    let second = FileSource::new(cfg).unwrap();
    assert_eq!(
        read_all(&second).await.unwrap(),
        vec![json!({"d": 27}), json!({"d": 28})]
    );
}

#[tokio::test]
async fn avro_round_trip_preserves_logical_types() {
    let dir = tempfile::tempdir().unwrap();
    let schema = json!({"type": "record", "name": "r", "fields": [
        {"name": "id", "type": "long"},
        {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2}},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
        {"name": "at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "uid", "type": {"type": "string", "logicalType": "uuid"}},
        {"name": "note", "type": ["null", "string"], "default": null}
    ]});
    let rows = vec![
        json!({"id": 1, "amount": "10.50", "day": "2024-01-31", "at": "2024-01-31T10:00:00.000001Z", "uid": "00000000-0000-4000-8000-000000000001", "note": null}),
        json!({"id": 2, "amount": "-0.01", "day": "1999-12-31", "at": "1999-12-31T23:59:59.999999Z", "uid": "00000000-0000-4000-8000-000000000002", "note": "x"}),
    ];
    let mut opts = FormatOptions::default();
    opts.avro.schema = Some(schema);
    opts.avro.codec = faucet_core::AvroCodec::Snappy;
    let path = write(
        dir.path(),
        "pay.avro",
        &encode(&rows, FileFormat::Avro, &opts).unwrap(),
    );
    write(
        dir.path(),
        "pay2.avro.gz",
        &gzip(&encode(&rows[..1], FileFormat::Avro, &opts).unwrap()),
    );

    let src = FileSource::new(FileSourceConfig::new(path).with_batch_size(1)).unwrap();
    assert_eq!(read_all(&src).await.unwrap(), rows);
    let both = FileSource::new(FileSourceConfig::new(dir_str(dir.path()))).unwrap();
    assert_eq!(
        read_all(&both).await.unwrap().len(),
        3,
        "a gzipped OCF decodes too"
    );
}

#[tokio::test]
async fn avro_block_count_must_finish_before_bookmark_advances() {
    let dir = tempfile::tempdir().unwrap();
    let schema = br#"{"type":"record","name":"R","fields":[{"name":"i","type":"long"}]}"#;
    let sync = [0x5a; 16];
    let clean = [
        &b"Obj\x01\x02\x16avro.schema\x84\x01"[..],
        schema,
        &[0],
        &sync,
        &[2, 2, 14],
        &sync,
    ]
    .concat();

    for truncated in [false, true] {
        let mut fixture = clean.clone();
        if truncated {
            fixture.push(0x80);
        }
        let path = write(dir.path(), "rows.avro", &fixture);
        let source = FileSource::new(
            FileSourceConfig::new(path.clone())
                .format(FileSourceFormat::Avro)
                .incremental(IncrementalBy::Name)
                .with_batch_size(1),
        )
        .unwrap();
        let ctx = HashMap::new();
        for columnar in [false, true] {
            let mut pages = if columnar {
                source
                    .stream_batches(&ctx, 1)
                    .map(|result| {
                        let page = result?;
                        let records = faucet_core::record_batch_to_values(&page.batch)?;
                        Ok((records, page.bookmark))
                    })
                    .boxed()
            } else {
                source
                    .stream_pages(&ctx, 1)
                    .map(|result| result.map(|page| (page.records, page.bookmark)))
                    .boxed()
            };
            let mut records = Vec::new();
            let mut bookmarks = Vec::new();
            let mut error = None;
            while let Some(page) = pages.next().await {
                match page {
                    Ok((rows, bookmark)) => {
                        records.extend(rows);
                        bookmarks.extend(bookmark);
                    }
                    Err(err) => {
                        error = Some(err);
                        break;
                    }
                }
            }

            if truncated {
                assert!(bookmarks.is_empty(), "{bookmarks:?}");
                let error = error.expect("a partial block count must fail the read");
                assert!(
                    matches!(&error, faucet_core::FaucetError::Source(message)
                        if message.contains("incomplete record count")),
                    "{error}"
                );
                assert!(pages.next().await.is_none());
            } else {
                assert!(error.is_none(), "{error:?}");
                assert_eq!(records, vec![json!({"i": 7})]);
                assert_eq!(bookmarks, vec![json!({"by": "name", "last": path})]);
            }
        }
    }
}

const ORC: &[u8] = include_bytes!("../../../core/tests/fixtures/orc/people.orc");

#[tokio::test]
async fn orc_from_a_reference_writer_is_read_with_projection() {
    let dir = tempfile::tempdir().unwrap();
    let path = write(dir.path(), "people.orc", ORC);
    let mut cfg = FileSourceConfig::new(path.clone()).with_batch_size(2);
    cfg.orc.columns = Some(vec!["name".into(), "amount".into()]);
    let rows = read_all(&FileSource::new(cfg).unwrap()).await.unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["name"], json!("ada"));
    assert!(rows[0].get("id").is_none(), "projected away");

    let mut cfg = FileSourceConfig::new(path).format(FileSourceFormat::Orc);
    cfg.orc.columns = Some(vec!["id".into()]);
    let src = FileSource::new(cfg).unwrap();
    let ctx = HashMap::new();
    let mut batches = src.stream_batches(&ctx, 0);
    let mut n = 0;
    while let Some(b) = batches.next().await {
        let b = b.unwrap();
        assert_eq!(b.batch.num_columns(), 1);
        n += b.num_rows();
    }
    assert_eq!(n, 3);
}

#[tokio::test]
async fn orc_decoded_budget_checks_each_arrow_batch() {
    let dir = tempfile::tempdir().unwrap();
    let path = write(dir.path(), "people.orc", ORC);
    let ctx = HashMap::new();
    for limit in [7, 8] {
        let mut cfg = FileSourceConfig::new(path.clone())
            .format(FileSourceFormat::Orc)
            .with_batch_size(1);
        cfg.orc.columns = Some(vec!["id".into()]);
        cfg.max_decoded_bytes = Some(limit);
        let source = FileSource::new(cfg).unwrap();
        let mut pages = source.stream_batches(&ctx, 1);
        if limit == 7 {
            let err = pages.next().await.unwrap().unwrap_err().to_string();
            assert!(
                err.contains("people.orc") && err.contains("max_decoded_bytes"),
                "{err}"
            );
            assert!(pages.next().await.is_none());
        } else {
            for _ in 0..3 {
                assert_eq!(pages.next().await.unwrap().unwrap().num_rows(), 1);
            }
            assert!(pages.next().await.is_none());
        }
    }
}

fn write_parquet(path: &Path, batch: &arrow::array::RecordBatch) {
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn parquet_preflight_opens_one_footer_at_a_time() {
    use arrow::array::{Int64Array, RecordBatch};

    const CHILD: &str = "FAUCET_TEST_PARQUET_PREFLIGHT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new("sh")
            .args(["-c", r#"ulimit -n 64 && exec "$@""#, "parquet-preflight"])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", "parquet_preflight_opens_one_footer_at_a_time"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let mut expected = Vec::new();
    for id in 0_i64..80 {
        let batch = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![id])) as _)])
            .unwrap();
        write_parquet(&dir.path().join(format!("{id:03}.parquet")), &batch);
        expected.push(json!({"id": id}));
    }
    let source = FileSource::new(
        FileSourceConfig::new(dir_str(dir.path())).format(FileSourceFormat::Parquet),
    )
    .unwrap();
    assert_eq!(read_all(&source).await.unwrap(), expected);
    let ctx = HashMap::new();
    let mut batches = source.stream_batches(&ctx, 0);
    let mut records = Vec::new();
    while let Some(batch) = batches.next().await {
        records.extend(faucet_core::record_batch_to_values(&batch.unwrap().batch).unwrap());
    }
    assert_eq!(records, expected);
}

#[tokio::test]
async fn parquet_preflight_keeps_the_scoped_reference_policy() {
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use faucet_core::resolve::ReferencePolicy;

    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let allowed = root.join("allowed");
    std::fs::create_dir(&allowed).unwrap();
    let integer =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as _)]).unwrap();
    let string =
        RecordBatch::try_from_iter([("id", Arc::new(StringArray::from(vec!["one"])) as _)])
            .unwrap();
    write_parquet(&allowed.join("a.parquet"), &integer);
    write_parquet(&root.join("z.parquet"), &string);
    let source = FileSource::new(
        FileSourceConfig::new(dir_str(&root))
            .recursive(true)
            .format(FileSourceFormat::Parquet),
    )
    .unwrap();
    let policy = Arc::new(ReferencePolicy::deny_all().with_path_roots([allowed]));
    let error = faucet_core::http::with_reference_policy(policy, async {
        let ctx = HashMap::new();
        let mut rows = source.stream_pages(&ctx, 0);
        rows.next().await.unwrap().err().unwrap().to_string()
    })
    .await;
    assert!(
        error.contains("z.parquet") && error.contains("outside the allowed path roots"),
        "{error}"
    );
}

#[tokio::test]
async fn parquet_projection_compares_only_selected_columns() {
    use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};

    for compressed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let first = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (
                "unused",
                Arc::new(StringArray::from(vec!["first"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let second = RecordBatch::try_from_iter([
            ("unused", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
            ("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        ])
        .unwrap();
        write_parquet(&dir.path().join("a.parquet"), &first);
        let second_path = dir.path().join("b.parquet");
        write_parquet(&second_path, &second);
        if compressed {
            let bytes = std::fs::read(&second_path).unwrap();
            write(dir.path(), "b.parquet.gz", &gzip(&bytes));
            std::fs::remove_file(second_path).unwrap();
        }
        write_parquet(
            &dir.path().join("c.parquet"),
            &RecordBatch::new_empty(first.schema()),
        );

        let source = FileSource::new(
            FileSourceConfig::new(dir_str(dir.path()))
                .format(FileSourceFormat::Parquet)
                .parquet_columns(["id"]),
        )
        .unwrap();
        let expected = vec![json!({"id": 1}), json!({"id": 2})];
        assert_eq!(read_all(&source).await.unwrap(), expected);
        let ctx = HashMap::new();
        let mut batches = source.stream_batches(&ctx, 0);
        let mut records = Vec::new();
        while let Some(page) = batches.next().await {
            let batch = page.unwrap().batch;
            assert_eq!(batch.num_columns(), 1);
            records.extend(faucet_core::record_batch_to_values(&batch).unwrap());
        }
        assert_eq!(records, expected);
    }
}

#[tokio::test]
async fn parquet_projection_checks_empty_footers_before_output() {
    use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};

    let dir = tempfile::tempdir().unwrap();
    let first =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    write_parquet(&dir.path().join("a.parquet"), &first);
    let source = FileSource::new(
        FileSourceConfig::new(dir_str(dir.path()))
            .format(FileSourceFormat::Parquet)
            .parquet_columns(["id"]),
    )
    .unwrap();
    let ctx = HashMap::new();

    for column in ["id", "other"] {
        let late = RecordBatch::try_from_iter([(
            column,
            Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
        )])
        .unwrap();
        write_parquet(&dir.path().join("z.parquet"), &late);
        let mut rows = source.stream_pages(&ctx, 0);
        let mut batches = source.stream_batches(&ctx, 0);
        let row_error = rows.next().await.unwrap().err().unwrap().to_string();
        let batch_error = batches.next().await.unwrap().err().unwrap().to_string();
        for error in [row_error, batch_error] {
            assert!(error.contains("z.parquet"), "{error}");
            if column == "id" {
                assert!(error.contains("a.parquet"), "{error}");
            } else {
                assert!(error.contains("column `id` is not in"), "{error}");
            }
        }
    }
}

#[tokio::test]
async fn parquet_files_stream_and_conflicting_schemas_name_both_files() {
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    let put = |name: &str, field: Field, col: arrow::array::ArrayRef| {
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = arrow::array::RecordBatch::try_new(schema.clone(), vec![col]).unwrap();
        let path = dir.path().join(name);
        let mut w = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema,
            None,
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    };
    put(
        "a.parquet",
        Field::new("id", DataType::Int64, false),
        Arc::new(Int64Array::from(vec![1, 2])),
    );
    put(
        "b.parquet",
        Field::new("id", DataType::Int64, false),
        Arc::new(Int64Array::from(vec![3])),
    );
    let src = FileSource::new(FileSourceConfig::new(dir_str(dir.path()))).unwrap();
    assert_eq!(
        read_all(&src).await.unwrap(),
        vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]
    );

    put(
        "c.parquet",
        Field::new("id", DataType::Utf8, false),
        Arc::new(StringArray::from(vec!["x"])),
    );
    let err = read_all(&src).await.unwrap_err();
    assert!(
        err.contains("c.parquet") && err.contains("a.parquet"),
        "{err}"
    );
    let columnar = FileSource::new(
        FileSourceConfig::new(dir_str(dir.path())).format(FileSourceFormat::Parquet),
    )
    .unwrap();
    let ctx = HashMap::new();
    let mut batches = columnar.stream_batches(&ctx, 0);
    let mut failed = false;
    while let Some(b) = batches.next().await {
        failed |= b.is_err();
    }
    assert!(failed);
    let row_only = FileSource::new(FileSourceConfig::new(dir_str(dir.path()))).unwrap();
    assert!(!row_only.supports_columnar());
    let mut batches = row_only.stream_batches(&ctx, 0);
    assert!(batches.next().await.unwrap().is_err());
}

#[tokio::test]
async fn columnar_incremental_pages_carry_bookmarks() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = FormatOptions::default();
    opts.avro.codec = faucet_core::AvroCodec::Null;
    write(
        dir.path(),
        "a.avro",
        &encode(&[json!({"i": 1})], FileFormat::Avro, &opts).unwrap(),
    );
    write(
        dir.path(),
        "b.avro",
        &encode(&[], FileFormat::Avro, &opts).unwrap(),
    );
    let src = FileSource::new(
        FileSourceConfig::new(dir_str(dir.path()))
            .format(FileSourceFormat::Avro)
            .incremental(IncrementalBy::Name),
    )
    .unwrap();
    let ctx = HashMap::new();
    let mut batches = src.stream_batches(&ctx, 0);
    let mut marks = 0;
    while let Some(b) = batches.next().await {
        if b.unwrap().bookmark.is_some() {
            marks += 1;
        }
    }
    assert_eq!(marks, 2, "an empty file still advances the bookmark");
}

/// The columnar path also keeps the bookmark before a file that changed
/// while it was read.
#[tokio::test]
async fn columnar_name_mode_does_not_bookmark_a_file_that_changed() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = FormatOptions::default();
    opts.avro.codec = faucet_core::AvroCodec::Null;
    let rows: Vec<Value> = (0..3).map(|i| json!({"i": i})).collect();
    let a = write(
        dir.path(),
        "a.avro",
        &encode(&rows, FileFormat::Avro, &opts).unwrap(),
    );
    let b = write(
        dir.path(),
        "b.avro",
        &encode(&[json!({"i": 9})], FileFormat::Avro, &opts).unwrap(),
    );
    let mut cfg = FileSourceConfig::new(dir_str(dir.path()))
        .format(FileSourceFormat::Avro)
        .incremental(IncrementalBy::Name);
    for path in [&a, &b] {
        set_file_modified(path, std::time::UNIX_EPOCH);
    }
    cfg.stable_for_secs = Some(3600);
    cfg.batch_size = 1;
    let src = FileSource::new(cfg).unwrap();
    let ctx = HashMap::new();
    let mut batches = src.stream_batches(&ctx, 1);
    let first = batches.next().await.unwrap().unwrap();
    assert!(first.bookmark.is_none());
    set_file_modified(
        &a,
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(7),
    );
    let mut rows = first.batch.num_rows();
    let mut marks = 0;
    while let Some(b) = batches.next().await {
        let b = b.unwrap();
        rows += b.batch.num_rows();
        marks += usize::from(b.bookmark.is_some());
    }
    assert_eq!(marks, 0, "no bookmark past a file that changed");
    assert_eq!(rows, 3, "b.avro waits for the next run");
}

#[tokio::test]
async fn shards_partition_files_and_discover_lists_them() {
    let dir = tempfile::tempdir().unwrap();
    for i in 0..8 {
        write(
            dir.path(),
            &format!("f{i}.jsonl"),
            format!("{{\"i\":{i}}}\n").as_bytes(),
        );
    }
    write(dir.path(), "skip.bin", b"");
    let cfg = FileSourceConfig::new(dir_str(dir.path()));
    let src = FileSource::new(cfg.clone()).unwrap();
    assert!(src.is_shardable());
    let shards = src.enumerate_shards(3).await.unwrap();
    let mut total = 0;
    for s in &shards {
        let part = FileSource::new(cfg.clone()).unwrap();
        part.apply_shard(s).await.unwrap();
        total += read_all(&part).await.unwrap().len();
    }
    assert_eq!(total, 8);
    let bad = faucet_core::shard::ShardSpec::new("x", json!({"nope": 1}));
    assert!(src.apply_shard(&bad).await.is_err());

    assert!(src.supports_discover());
    let found = src.discover().await.unwrap();
    assert_eq!(found.len(), 8, "the unrecognised file is not a dataset");
    assert_eq!(found[0].kind, "file");
    assert_eq!(found[0].config_patch["format"], json!("json_lines"));
    assert_eq!(found[0].name, "f0.jsonl");
    assert_eq!(src.connector_name(), "file");
    assert!(src.dataset_uri().starts_with("file://"));
    assert!(
        FileSource::new(FileSourceConfig::new("rel/x.csv"))
            .unwrap()
            .dataset_uri()
            .starts_with("file:///")
    );
    assert!(src.config_schema()["properties"].get("path").is_some());

    let ok = src.check(&CheckContext::default()).await.unwrap();
    assert_eq!(ok.failed_count(), 0);
    let empty = tempfile::tempdir().unwrap();
    let none = FileSource::new(FileSourceConfig::new(dir_str(empty.path()))).unwrap();
    assert_eq!(
        none.check(&CheckContext::default())
            .await
            .unwrap()
            .failed_count(),
        1
    );
    let gone = FileSource::new(FileSourceConfig::new("/definitely/not/here")).unwrap();
    assert_eq!(
        gone.check(&CheckContext::default())
            .await
            .unwrap()
            .failed_count(),
        1
    );
}

#[tokio::test]
async fn a_zero_batch_size_emits_one_page_per_file() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.jsonl", b"{\"a\":1}\n{\"a\":2}\n");
    write(dir.path(), "b.json", br#"[{"a":3}]"#);
    write(dir.path(), "c.orc", ORC);
    let src =
        FileSource::new(FileSourceConfig::new(dir_str(dir.path())).with_batch_size(0)).unwrap();
    let ctx = HashMap::new();
    let sizes: Vec<usize> = src
        .stream_pages(&ctx, 0)
        .map(|p| p.unwrap().records.len())
        .collect()
        .await;
    assert_eq!(sizes, vec![2, 1, 3]);
}

#[tokio::test]
async fn a_whole_file_past_max_object_bytes_fails_instead_of_exhausting_memory() {
    let dir = tempfile::tempdir().unwrap();
    let rows: Vec<Value> = (0..2_000)
        .map(|i| json!({"padding": "x".repeat(50), "i": i}))
        .collect();
    let body = serde_json::to_vec(&rows).unwrap();
    let path = write(dir.path(), "bomb.json.gz", &gzip(&body));
    let mut cfg = FileSourceConfig::new(path.clone());
    cfg.max_object_bytes = 10_000;
    let err = read_all(&FileSource::new(cfg.clone()).unwrap())
        .await
        .unwrap_err();
    assert!(err.contains("max_object_bytes"), "{err}");
    assert!(err.contains("bomb.json.gz"), "{err}");
    cfg.max_object_bytes = body.len() as u64;
    assert_eq!(
        read_all(&FileSource::new(cfg.clone()).unwrap())
            .await
            .unwrap()
            .len(),
        2_000
    );
    cfg.max_object_bytes = 0;
    assert!(FileSource::new(cfg).is_err());
}

/// Avro (streamed, per batch) and Excel (whole file) stop at
/// `max_decoded_bytes`, and read with room to spare.
#[tokio::test]
async fn files_that_decode_past_max_decoded_bytes_fail() {
    let dir = tempfile::tempdir().unwrap();
    let rows = vec![
        json!({"id": 1, "name": "ada"}),
        json!({"id": 2, "name": "bo"}),
    ];
    for (name, format) in [("a.avro", FileFormat::Avro), ("a.xlsx", FileFormat::Xlsx)] {
        let body = encode(&rows, format, &FormatOptions::default()).unwrap();
        let path = write(dir.path(), name, &body);
        let mut cfg = FileSourceConfig::new(path);
        cfg.max_decoded_bytes = Some(64);
        let err = read_all(&FileSource::new(cfg.clone()).unwrap())
            .await
            .unwrap_err();
        assert!(err.contains("max_decoded_bytes"), "{name}: {err}");
        cfg.max_decoded_bytes = None;
        assert_eq!(
            read_all(&FileSource::new(cfg).unwrap())
                .await
                .unwrap()
                .len(),
            2,
            "{name}"
        );
    }
}

/// A streamed JSON Lines or CSV file is read without a whole-file cap, but one
/// record is bounded by `max_object_bytes`: a file with no record delimiter
/// fails instead of being buffered whole, and a large file of short records
/// still reads.
#[tokio::test]
async fn one_record_past_max_object_bytes_fails_a_streamed_file() {
    let dir = tempfile::tempdir().unwrap();
    let many: String = (0..2_000).map(|i| format!("{{\"i\":{i}}}\n")).collect();
    let ok = write(dir.path(), "many.jsonl", many.as_bytes());
    let mut cfg = FileSourceConfig::new(ok);
    cfg.max_object_bytes = 1_024;
    assert_eq!(
        read_all(&FileSource::new(cfg).unwrap())
            .await
            .unwrap()
            .len(),
        2_000
    );

    let one_line = format!(
        "[{}]",
        (0..2_000)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    for name in ["dump.jsonl", "dump.csv"] {
        let path = write(dir.path(), name, one_line.as_bytes());
        let mut cfg = FileSourceConfig::new(path);
        cfg.max_object_bytes = 1_024;
        let err = read_all(&FileSource::new(cfg).unwrap()).await.unwrap_err();
        assert!(
            err.contains("max_object_bytes") && err.contains(name),
            "{err}"
        );
    }
}

/// A file rewritten with the same modification time as the watermark is
/// read again: its size, inode or change time differs.
#[tokio::test]
async fn a_rewrite_within_one_timestamp_tick_is_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let put = |body: &[u8]| {
        let p = write(d, "a.jsonl", body);
        std::fs::File::options()
            .write(true)
            .open(&p)
            .unwrap()
            .set_modified(at)
            .unwrap();
    };
    put(b"{\"n\":1}\n");
    let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
    let config = FileSourceConfig::new(dir_str(d)).incremental(IncrementalBy::Mtime);
    let run = |store: Arc<dyn StateStore>| {
        let config = config.clone();
        async move {
            let src = FileSource::new(config).unwrap();
            let sink = Capture::default();
            Pipeline::new(&src, &sink)
                .with_state_store(store)
                .run()
                .await
                .unwrap();
            sink.0.lock().unwrap().clone()
        }
    };
    assert_eq!(run(store.clone()).await, vec![json!({"n": 1})]);
    assert!(run(store.clone()).await.is_empty(), "unchanged");
    put(b"{\"n\":1}\n{\"n\":2}\n");
    assert_eq!(
        run(store.clone()).await,
        vec![json!({"n": 1}), json!({"n": 2})],
        "same mtime, different content"
    );
    assert!(run(store).await.is_empty());
}

#[tokio::test]
async fn name_mode_does_not_bookmark_a_file_that_grew_while_read() {
    assert_name_mode_defers_changed_file(None).await;
}

#[tokio::test]
async fn name_mode_rechecks_a_file_that_passed_the_settling_window() {
    assert_name_mode_defers_changed_file(Some(3600)).await;
}

fn set_file_modified(path: &str, modified: std::time::SystemTime) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(modified)
        .unwrap();
}

async fn assert_name_mode_defers_changed_file(stable_for_secs: Option<u64>) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let a = write(d, "a.jsonl", b"{\"n\":1}\n{\"n\":2}\n");
    let b = write(d, "b.jsonl", b"{\"n\":9}\n");
    for path in [&a, &b] {
        set_file_modified(path, std::time::UNIX_EPOCH);
    }
    let mut cfg = FileSourceConfig::new(dir_str(d)).incremental(IncrementalBy::Name);
    cfg.stable_for_secs = stable_for_secs;
    cfg.batch_size = 1;
    let src = FileSource::new(cfg.clone()).unwrap();
    let ctx = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1);
    let first = pages.next().await.unwrap().unwrap();
    assert_eq!(first.records, vec![json!({"n": 1})]);
    assert!(first.bookmark.is_none());
    std::fs::OpenOptions::new()
        .append(true)
        .open(&a)
        .unwrap()
        .write_all(b"{\"n\":3}\n")
        .unwrap();
    let mut rest = Vec::new();
    let mut marks = Vec::new();
    while let Some(p) = pages.next().await {
        let p = p.unwrap();
        rest.extend(p.records);
        marks.extend(p.bookmark);
    }
    drop(pages);
    assert!(
        marks.is_empty(),
        "no bookmark past a file that changed: {marks:?}"
    );
    assert!(!rest.contains(&json!({"n": 9})), "b.jsonl waits: {rest:?}");

    set_file_modified(&a, std::time::UNIX_EPOCH);
    let resumed = FileSource::new(cfg).unwrap();
    let mut pages = resumed.stream_pages(&ctx, 1);
    let mut again = Vec::new();
    let mut marks = 0;
    while let Some(page) = pages.next().await {
        let page = page.unwrap();
        again.extend(page.records);
        marks += usize::from(page.bookmark.is_some());
    }
    assert_eq!(marks, 2);
    assert_eq!(
        again,
        vec![
            json!({"n": 1}),
            json!({"n": 2}),
            json!({"n": 3}),
            json!({"n": 9})
        ]
    );
}

mod http {
    use super::*;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn partial_gets_never_deliver_rows_or_advance_the_file_bookmark() {
        let server = MockServer::start().await;
        let file = "/f.jsonl";
        Mock::given(method("HEAD"))
            .and(path(file))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT")
                    .insert_header("ETag", "\"v1\""),
            )
            .mount(&server)
            .await;
        for (status, range, body) in [
            (206, Some("bytes 0-7/16"), "{\"n\":1}\n"),
            (206, Some("bytes 8-15/16"), "{\"n\":2}\n"),
            (206, None, "{\"n\":1}\n"),
            (200, Some("bytes 0-7/16"), "{\"n\":1}\n"),
        ] {
            let mut response = ResponseTemplate::new(status).set_body_string(body);
            if let Some(range) = range {
                response = response.insert_header("Content-Range", range);
            }
            Mock::given(method("GET"))
                .and(path(file))
                .respond_with(response)
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("GET"))
            .and(path(file))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"n\":1}\n{\"n\":2}\n"))
            .expect(1)
            .mount(&server)
            .await;

        let cfg = FileSourceConfig::new(format!("{}{file}", server.uri()))
            .incremental(IncrementalBy::Mtime);
        let src = FileSource::new(cfg.clone()).unwrap();
        let state_key = src.state_key().unwrap();
        let store = Arc::new(MemoryStateStore::new());
        for _ in 0..4 {
            let src = FileSource::new(cfg.clone()).unwrap();
            let sink = Capture::default();
            let err = Pipeline::new(&src, &sink)
                .with_state_store(store.clone())
                .run()
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("GET returned partial content"),
                "{err}"
            );
            assert!(sink.0.lock().unwrap().is_empty());
            assert!(store.get(&state_key).await.unwrap().is_none());
        }

        let sink = Capture::default();
        Pipeline::new(&src, &sink)
            .with_state_store(store.clone())
            .run()
            .await
            .unwrap();
        assert_eq!(
            *sink.0.lock().unwrap(),
            vec![json!({"n": 1}), json!({"n": 2})]
        );
        assert!(store.get(&state_key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_partial_head_refuses_the_file_before_get() {
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/f.jsonl"))
            .respond_with(
                ResponseTemplate::new(206)
                    .insert_header("Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT")
                    .insert_header("Content-Range", "bytes 0-7/16"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let src = FileSource::new(
            FileSourceConfig::new(format!("{}/f.jsonl", server.uri()))
                .incremental(IncrementalBy::Mtime),
        )
        .unwrap();
        let err = read_all(&src).await.unwrap_err();
        assert!(err.contains("HEAD returned partial content"), "{err}");
    }

    /// A remote file whose `Last-Modified` is unchanged but whose strong
    /// `ETag` moved is read again.
    #[tokio::test]
    async fn a_new_etag_at_the_same_last_modified_is_read_again() {
        let server = MockServer::start().await;
        let lm = "Wed, 21 Oct 2026 07:28:00 GMT";
        for (etag, n) in [("\"v1\"", 2u64), ("\"v2\"", 2)] {
            Mock::given(method("HEAD"))
                .and(path("/f.jsonl"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("Last-Modified", lm)
                        .insert_header("ETag", etag),
                )
                .up_to_n_times(n)
                .mount(&server)
                .await;
        }
        Mock::given(method("GET"))
            .and(path("/f.jsonl"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"{\"r\":1}\n".to_vec()))
            .mount(&server)
            .await;
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let config = FileSourceConfig::new(format!("{}/f.jsonl", server.uri()))
            .incremental(IncrementalBy::Mtime);
        let run = |store: Arc<dyn StateStore>| {
            let config = config.clone();
            async move {
                let src = FileSource::new(config).unwrap();
                let sink = Capture::default();
                Pipeline::new(&src, &sink)
                    .with_state_store(store)
                    .run()
                    .await
                    .unwrap();
                sink.0.lock().unwrap().len()
            }
        };
        assert_eq!(run(store.clone()).await, 1, "first read");
        assert_eq!(run(store.clone()).await, 0, "same ETag");
        assert_eq!(run(store.clone()).await, 1, "new ETag, same Last-Modified");
        assert_eq!(run(store).await, 0);
    }

    #[tokio::test]
    async fn a_remote_gzipped_jsonl_file_streams_with_retries_and_headers() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/data/rows.jsonl.gz"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/data/rows.jsonl.gz"))
            .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "0"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/data/rows.jsonl.gz"))
            .and(header("authorization", "Bearer t"))
            .respond_with(
                ResponseTemplate::new(200).set_body_bytes(gzip(b"{\"r\":1}\n{\"r\":2}\n")),
            )
            .mount(&server)
            .await;
        let mut cfg = FileSourceConfig::new(format!("{}/data/rows.jsonl.gz?sig=abc", server.uri()));
        cfg.headers
            .insert("Authorization".into(), "Bearer t".into());
        let src = FileSource::new(cfg).unwrap();
        assert_eq!(
            read_all(&src).await.unwrap(),
            vec![json!({"r": 1}), json!({"r": 2})]
        );
        assert!(!src.is_shardable());
        assert_eq!(src.enumerate_shards(4).await.unwrap().len(), 1);
        assert!(src.dataset_uri().starts_with("http://"));
        let found = src.discover().await.unwrap();
        assert_eq!(found[0].name, "rows.jsonl.gz");
    }

    #[tokio::test]
    async fn remote_failures_are_typed_errors() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/gone.csv"))
            .respond_with(ResponseTemplate::new(404).set_body_string("missing"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/down.csv"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let gone =
            FileSource::new(FileSourceConfig::new(format!("{}/gone.csv", server.uri()))).unwrap();
        assert!(read_all(&gone).await.unwrap_err().contains("404"));
        let mut cfg = FileSourceConfig::new(format!("{}/down.csv", server.uri()));
        cfg.http_retries = 1;
        let down = FileSource::new(cfg).unwrap();
        let err = read_all(&down).await.unwrap_err();
        assert!(err.contains("2 attempt"), "{err}");
        let mut cfg = FileSourceConfig::new("http://127.0.0.1:1/x.csv");
        cfg.http_retries = 0;
        assert!(read_all(&FileSource::new(cfg).unwrap()).await.is_err());
    }

    #[tokio::test]
    async fn remote_error_text_omits_credentials_and_bounds_the_body() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/gone.csv"))
            .respond_with(ResponseTemplate::new(404).set_body_string("x".repeat(1 << 20)))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/down.csv"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let base = server.uri().replace("http://", "http://svc:hunter2@");
        let gone = FileSource::new(FileSourceConfig::new(format!(
            "{base}/gone.csv?token=s3cr3t"
        )))
        .unwrap();
        let err = read_all(&gone).await.unwrap_err();
        assert!(err.contains("404"), "{err}");
        assert!(!err.contains("hunter2") && !err.contains("s3cr3t"), "{err}");
        assert!(err.len() < 16 * 1024, "{}", err.len());
        let mut cfg = FileSourceConfig::new(format!("{base}/down.csv?token=s3cr3t"));
        cfg.http_retries = 0;
        let err = read_all(&FileSource::new(cfg).unwrap()).await.unwrap_err();
        assert!(err.contains("attempt"), "{err}");
        assert!(!err.contains("hunter2") && !err.contains("s3cr3t"), "{err}");
    }

    #[tokio::test]
    async fn a_stalled_server_times_out_and_is_retried() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/slow.jsonl"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("{\"s\":1}\n")
                    .set_delay(std::time::Duration::from_secs(30)),
            )
            .expect(2)
            .mount(&server)
            .await;
        let mut cfg = FileSourceConfig::new(format!("{}/slow.jsonl", server.uri()));
        cfg.http_retries = 1;
        cfg.http_read_timeout_secs = 1;
        let started = std::time::Instant::now();
        let err = read_all(&FileSource::new(cfg.clone()).unwrap())
            .await
            .unwrap_err();
        assert!(err.contains("2 attempt"), "{err}");
        assert!(started.elapsed() < std::time::Duration::from_secs(20));
        cfg.http_read_timeout_secs = 0;
        assert!(FileSource::new(cfg).is_err());
    }

    #[tokio::test]
    async fn last_modified_drives_incremental_and_check_uses_head() {
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/feed.json"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("Last-Modified", "Tue, 01 Sep 2026 10:00:00 GMT"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/feed.json"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"[{"f":1}]"#))
            .mount(&server)
            .await;
        Mock::given(method("HEAD"))
            .and(path("/undated.json"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let url = format!("{}/feed.json", server.uri());
        let cfg = FileSourceConfig::new(url).incremental(IncrementalBy::Mtime);
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        for expected in [1usize, 0] {
            let src = FileSource::new(cfg.clone()).unwrap();
            let sink = Capture::default();
            Pipeline::new(&src, &sink)
                .with_state_store(store.clone())
                .run()
                .await
                .unwrap();
            assert_eq!(sink.0.lock().unwrap().len(), expected);
        }
        let src = FileSource::new(cfg).unwrap();
        assert_eq!(
            src.check(&CheckContext::default())
                .await
                .unwrap()
                .failed_count(),
            0
        );

        let undated = FileSource::new(
            FileSourceConfig::new(format!("{}/undated.json", server.uri()))
                .incremental(IncrementalBy::Mtime),
        )
        .unwrap();
        assert!(
            read_all(&undated)
                .await
                .unwrap_err()
                .contains("Last-Modified")
        );
        let missing = FileSource::new(FileSourceConfig::new(format!(
            "{}/nothing.json",
            server.uri()
        )))
        .unwrap();
        assert_eq!(
            missing
                .check(&CheckContext::default())
                .await
                .unwrap()
                .failed_count(),
            1
        );
    }

    #[tokio::test]
    async fn round_trips_are_counted_on_the_recorder() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/a.jsonl"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"a\":1}\n"))
            .mount(&server)
            .await;
        let src =
            FileSource::new(FileSourceConfig::new(format!("{}/a.jsonl", server.uri()))).unwrap();
        let sink = Capture::default();
        Pipeline::new(&src, &sink).run().await.unwrap();
        assert_eq!(sink.0.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn read_records_reads_a_path_back_with_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let p = write(dir.path(), "x.csv", b"a\n1\n");
    assert_eq!(
        faucet_source_file::read_records(p).await.unwrap(),
        vec![json!({"a": "1"})]
    );
    assert!(faucet_source_file::read_records(" ").await.is_err());
}

#[tokio::test]
async fn compressed_and_corrupt_parquet_and_unreadable_files() {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = arrow::array::RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    let mut buf = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let gz = write(dir.path(), "a.parquet.gz", &gzip(&buf));
    assert_eq!(
        read_all(&FileSource::new(FileSourceConfig::new(gz)).unwrap())
            .await
            .unwrap(),
        vec![json!({"id": 7})]
    );
    let bad = write(dir.path(), "bad.parquet", b"not parquet at all");
    let err = read_all(&FileSource::new(FileSourceConfig::new(bad)).unwrap())
        .await
        .unwrap_err();
    assert!(err.contains("bad.parquet"), "{err}");

    let locked = write(dir.path(), "locked.jsonl", b"{}\n");
    std::fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o000)).unwrap();
    let res = read_all(&FileSource::new(FileSourceConfig::new(locked.clone())).unwrap()).await;
    std::fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    assert!(res.unwrap_err().contains("locked.jsonl"));

    let single = FileSource::new(FileSourceConfig::new(gz_path(&dir))).unwrap();
    let found = single.discover().await.unwrap();
    assert_eq!(found.len(), 1);
    assert!(
        found[0].name.ends_with("a.parquet.gz"),
        "a single-file path names the dataset by its path"
    );
}

fn gz_path(dir: &tempfile::TempDir) -> String {
    dir.path()
        .join("a.parquet.gz")
        .to_string_lossy()
        .into_owned()
}

/// The fetcher's context-free `get` / `head` count each request as a round
/// trip and read the remote file's modification time.
#[tokio::test]
async fn http_fetcher_get_and_head_without_a_call_context() {
    use faucet_core::observability::{RecorderSlot, RoundtripRecorder, RoundtripSide};
    use faucet_source_file::http::HttpFetcher;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/f.jsonl"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{\"a\":1}\n"))
        .mount(&server)
        .await;
    Mock::given(method("HEAD"))
        .and(path("/f.jsonl"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Last-Modified", "Thu, 01 Jan 1970 00:00:01 GMT")
                .insert_header("ETag", "W/\"weak\""),
        )
        .mount(&server)
        .await;
    let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
    let slot = RecorderSlot::default();
    slot.install(std::sync::Arc::new(
        RoundtripRecorder::new(RoundtripSide::Source, "p", "", "file")
            .with_meter(std::sync::Arc::clone(&meter)),
    ));
    let fetcher = HttpFetcher::new(&Default::default(), 0).unwrap();
    let url = format!("{}/f.jsonl", server.uri());
    let body = fetcher
        .get(&url, &slot)
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(body, "{\"a\":1}\n");
    let meta = fetcher.head(&url, &slot).await.unwrap();
    assert_eq!(meta.last_modified_ns, Some(1_000_000_000));
    assert_eq!(meta.etag, None, "a weak ETag is not a fingerprint");
    assert_eq!(
        meter.snapshot().roundtrips(faucet_core::UsageSide::Source),
        2
    );
}

/// `format: xml` reads an XML file whose extension `auto` would skip (#967).
#[tokio::test]
async fn an_explicit_xml_format_reads_a_file_auto_would_skip() {
    let dir = tempfile::tempdir().unwrap();
    let rows = vec![
        json!({"id": "1", "name": "ada"}),
        json!({"id": "2", "name": "grace"}),
    ];
    let body = encode(&rows, FileFormat::Xml, &FormatOptions::default()).unwrap();
    let path = write(dir.path(), "export.data", &body);
    let auto = FileSource::new(FileSourceConfig::new(dir_str(dir.path()))).unwrap();
    assert!(read_all(&auto).await.unwrap().is_empty());
    let cfg: FileSourceConfig =
        serde_json::from_value(json!({"path": path, "format": "xml"})).unwrap();
    assert_eq!(
        read_all(&FileSource::new(cfg).unwrap()).await.unwrap(),
        rows
    );
}

#[tokio::test]
async fn single_precision_parquet_values_render_their_shortest_form() {
    use arrow::array::{Array, Float32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float32, false)]));
    let values = Float32Array::from(faucet_conformance::fidelity::single_precision_corpus());
    assert_eq!(values.null_count(), 0);
    let batch = arrow::array::RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let src = FileSource::new(FileSourceConfig::new(path.to_string_lossy().into_owned())).unwrap();
    let read: Vec<Value> = read_all(&src)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r["v"].clone())
        .collect();
    faucet_conformance::fidelity::assert_single_precision_read(&read);
}
