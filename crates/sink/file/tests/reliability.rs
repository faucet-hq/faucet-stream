//! Failure paths of the shared file writer, through the file sink (#783):
//! records reported as written are never lost silently, an interrupted
//! overwrite is finished by the next run, and storage I/O never blocks a
//! caller's timeout.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_core::Sink;
use faucet_sink_file::FileSink;
use serde_json::{Value, json};
use std::path::Path;

fn sink(v: Value) -> FileSink {
    FileSink::new(serde_json::from_value(v).unwrap()).unwrap()
}

fn p(dir: &Path, name: &str) -> String {
    dir.join(name).to_string_lossy().into_owned()
}

fn rows(from: usize, n: usize) -> Vec<Value> {
    (from..from + n).map(|i| json!({ "n": i })).collect()
}

fn lines(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn parquet_checkpoint_continuation_preserves_rows_and_bookmark() {
    use faucet_conformance::scripted::PagedSource;
    use faucet_core::{MemoryStateStore, Pipeline, StateStore, state_version::peel_versioned};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::sync::Arc;

    for (name, compression) in [("out.parquet", "none"), ("out.parquet.gz", "gzip")] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        let sink = sink(json!({
            "path": path,
            "compression": compression,
            "parquet": {"row_group_size": 2}
        }));
        let source = PagedSource::new(8, 3);
        let store = Arc::new(MemoryStateStore::new());
        let result = Pipeline::new(&source, &sink)
            .with_state_store(store.clone())
            .run()
            .await
            .unwrap();
        assert_eq!(result.records_written, 24);
        assert_eq!(result.bookmark, Some(json!({"page": 7})));
        let stored = store.get("scripted:paged").await.unwrap().unwrap();
        assert_eq!(peel_versioned(&stored), json!({"page": 7}));

        let plain = if compression == "gzip" {
            let plain = dir.path().join("decoded.parquet");
            let file = std::fs::File::open(&path).unwrap();
            std::io::copy(
                &mut flate2::read::MultiGzDecoder::new(file),
                &mut std::fs::File::create(&plain).unwrap(),
            )
            .unwrap();
            plain
        } else {
            path
        };
        let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(plain).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let records: Vec<_> = reader
            .flat_map(|batch| {
                faucet_core::columnar::record_batch_to_values(&batch.unwrap()).unwrap()
            })
            .collect();
        let expected: Vec<_> = (0..24).map(|n| json!({"n": n, "page": n / 3})).collect();
        assert_eq!(records, expected);
    }
}

/// C1: a rollover that fails to publish its file loses the records earlier
/// pages put in it. The run must not go on to succeed without them.
#[tokio::test]
async fn a_failed_rollover_fails_the_rest_of_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("sub");
    let s = sink(json!({"path": p(&out, "r.jsonl"), "max_records_per_file": 3}));
    s.write_batch(&rows(0, 2)).await.unwrap();
    std::fs::remove_dir_all(&out).unwrap();
    assert!(s.write_batch(&rows(2, 2)).await.is_err());
    std::fs::create_dir_all(&out).unwrap();
    let later = s.write_batch(&rows(4, 1)).await;
    let flushed = s.flush().await;
    assert!(
        later.is_err() && flushed.is_err(),
        "the records of the first page were lost, so the run cannot succeed: {later:?} {flushed:?}"
    );
}

#[cfg(feature = "file-format-excel")]
#[tokio::test]
async fn an_xlsx_part_with_a_trailing_blank_row_is_never_published() {
    for rollover in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = json!({"path": p(dir.path(), "r.xlsx")});
        if rollover {
            config["path"] = json!(p(dir.path(), "r-{part}.xlsx"));
            config["max_records_per_file"] = json!(2);
        }
        let sink = sink(config);
        assert_eq!(sink.write_batch(&[json!({"id": 1})]).await.unwrap(), 1);
        let result = sink.write_batch(&[json!({"id": null})]).await;
        let err = if rollover {
            result.unwrap_err()
        } else {
            assert_eq!(result.unwrap(), 1);
            sink.flush().await.unwrap_err()
        };
        assert!(err.to_string().contains("row 3"), "{err}");
        assert!(!dir.path().join("r.xlsx").exists());
        assert!(!dir.path().join("r-00001.xlsx").exists());
        assert!(sink.flush().await.is_err());
    }
}

/// C5: when moving the overwritten files into place stops half-way, the
/// next run finishes the move instead of discarding the rest.
#[tokio::test]
async fn an_interrupted_overwrite_is_finished_by_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    for n in 1..=3 {
        std::fs::write(dir.path().join(format!("o-0000{n}.jsonl")), "{\"old\":1}\n").unwrap();
    }
    let cfg = json!({
        "path": p(dir.path(), "o-{part}.jsonl"),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    sink(cfg.clone()).begin_overwrite().await.unwrap();
    let w = sink(cfg.clone());
    w.write_batch(&rows(0, 2)).await.unwrap();
    w.flush().await.unwrap();

    let blocker = dir.path().join("o-00002.jsonl");
    std::fs::remove_file(&blocker).unwrap();
    std::fs::create_dir(&blocker).unwrap();
    std::fs::write(blocker.join("x"), b"").unwrap();
    assert!(sink(cfg.clone()).commit_overwrite().await.is_err());
    std::fs::remove_dir_all(&blocker).unwrap();

    sink(cfg.clone()).begin_overwrite().await.unwrap();
    assert_eq!(lines(&dir.path().join("o-00001.jsonl")), rows(0, 1));
    assert_eq!(lines(&dir.path().join("o-00002.jsonl")), rows(1, 1));
    assert!(!dir.path().join("o-00003.jsonl").exists());
}

/// Under the CLI every overwrite run stages in an area of its own, so the
/// next run's begin must finish a crashed commit of *another* run (and of the
/// untokened area an earlier release used), not only its own (#934).
#[tokio::test]
async fn another_runs_interrupted_overwrite_is_finished_by_the_next_run() {
    use faucet_core::idempotency::new_overwrite_run_token;
    for crashed in [Some(new_overwrite_run_token()), None] {
        let dir = tempfile::tempdir().unwrap();
        for n in 1..=3 {
            std::fs::write(dir.path().join(format!("o-0000{n}.jsonl")), "{\"old\":1}\n").unwrap();
        }
        let cfg = json!({
            "path": p(dir.path(), "o-{part}.jsonl"),
            "write_mode": "overwrite",
            "max_records_per_file": 1,
        });
        let open = |token: &Option<String>| match token {
            Some(t) => sink(cfg.clone()).with_overwrite_run(t).unwrap(),
            None => sink(cfg.clone()),
        };
        open(&crashed).begin_overwrite().await.unwrap();
        let w = open(&crashed);
        w.write_batch(&rows(0, 2)).await.unwrap();
        w.flush().await.unwrap();
        let area_name = ".faucet-overwrite-o-_part_.jsonl";
        let area = match &crashed {
            Some(token) => dir.path().join(format!("{area_name}.run-{token}")),
            None => dir.path().join(area_name),
        };
        std::fs::write(
            area.join(".faucet-commit"),
            "#faucet-commit 7 0\no-00001.jsonl\no-00002.jsonl",
        )
        .unwrap();

        // The next run, with a token of its own.
        let next = Some(new_overwrite_run_token());
        open(&next).begin_overwrite().await.unwrap();
        assert_eq!(lines(&dir.path().join("o-00001.jsonl")), rows(0, 1));
        assert_eq!(lines(&dir.path().join("o-00002.jsonl")), rows(1, 1));
        assert!(!dir.path().join("o-00003.jsonl").exists(), "{crashed:?}");
        open(&next).abort_overwrite().await.unwrap();
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with('.') && !n.ends_with(".commits") && !n.contains(".scratch-"))
            .collect();
        assert!(left.is_empty(), "{left:?}");
        let ledger = dir.path().join(".faucet-overwrite-o-_part_.jsonl.commits");
        let kept: Vec<_> = std::fs::read_dir(&ledger)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        let mut kept = kept;
        kept.sort();
        // The lease lock's epoch file (`lock-<epoch>`, kept as the counter the
        // next holder reads) sits beside the fence, ledger and receipt: a
        // fenced writer shares that lock with lease-only clients of the output.
        let locks = kept.iter().filter(|n| n.starts_with("lock-")).count();
        assert_eq!(locks, 1, "{kept:?}");
        kept.retain(|n| !n.starts_with("lock-"));
        assert_eq!(kept, [".execution-fence", "last", "overwrite-receipt"]);
        assert_eq!(std::fs::read_to_string(ledger.join("last")).unwrap(), "7");
        let receipt: faucet_core::Value = faucet_core::serde_json::from_slice(
            &std::fs::read(ledger.join("overwrite-receipt")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            receipt,
            json!({
                "version": 1,
                "seq": 7,
                "run": crashed.as_deref().unwrap_or(""),
                "template": "o-{part}.jsonl",
                "names": ["o-00001.jsonl", "o-00002.jsonl"],
            })
        );
    }
}

/// C5: an abort after the move started finishes it rather than leaving the
/// destination half old, half new.
#[tokio::test]
async fn an_abort_after_the_move_started_finishes_it() {
    let dir = tempfile::tempdir().unwrap();
    for n in 1..=3 {
        std::fs::write(dir.path().join(format!("o-0000{n}.jsonl")), "{\"old\":1}\n").unwrap();
    }
    let cfg = json!({
        "path": p(dir.path(), "o-{part}.jsonl"),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    sink(cfg.clone()).begin_overwrite().await.unwrap();
    let w = sink(cfg.clone());
    w.write_batch(&rows(0, 2)).await.unwrap();
    w.flush().await.unwrap();
    let blocker = dir.path().join("o-00002.jsonl");
    std::fs::remove_file(&blocker).unwrap();
    std::fs::create_dir(&blocker).unwrap();
    std::fs::write(blocker.join("x"), b"").unwrap();
    assert!(sink(cfg.clone()).commit_overwrite().await.is_err());
    std::fs::remove_dir_all(&blocker).unwrap();

    sink(cfg.clone()).abort_overwrite().await.unwrap();
    assert_eq!(lines(&dir.path().join("o-00002.jsonl")), rows(1, 1));
    assert!(!dir.path().join("o-00003.jsonl").exists());
}

/// H2: a write stuck in storage I/O (here: reading a FIFO nobody writes)
/// does not stop the caller's timeout from firing.
#[cfg(all(unix, feature = "encryption"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_storage_io_does_not_block_a_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("f.jsonl");
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(made.success());
    let s = sink(json!({"path": fifo.to_string_lossy(), "mode": "append"}));
    let unblock = {
        let fifo = fifo.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(3));
            drop(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&fifo),
            );
        })
    };
    let started = std::time::Instant::now();
    let r = tokio::time::timeout(
        std::time::Duration::from_millis(300),
        s.write_batch(&rows(0, 1)),
    )
    .await;
    let waited = started.elapsed();
    unblock.join().unwrap();
    assert!(r.is_err(), "the write is still waiting on the FIFO: {r:?}");
    assert!(
        waited < std::time::Duration::from_secs(2),
        "the timeout fired on time, not after the I/O: {waited:?}"
    );
}

/// Two overwrite runs of one output committing at once: the output ends as
/// exactly one run's files, never a mix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_overwrite_commits_never_blend() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({
        "path": p(dir.path(), "o-{part}.jsonl"),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    let mut staged = Vec::new();
    for (n, from) in [(3, 0), (2, 100)] {
        let token = new_overwrite_run_token();
        let open = || sink(cfg.clone()).with_overwrite_run(&token).unwrap();
        open().begin_overwrite().await.unwrap();
        let w = open();
        w.write_batch(&rows(from, n)).await.unwrap();
        w.flush().await.unwrap();
        staged.push(open());
    }
    let tasks: Vec<_> = staged
        .into_iter()
        .map(|s| tokio::spawn(async move { s.commit_overwrite().await }))
        .collect();
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    let mut names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| !n.starts_with('.'))
        .collect();
    names.sort();
    let all: Vec<Value> = names
        .iter()
        .flat_map(|n| lines(&dir.path().join(n)))
        .collect();
    assert!(
        all == rows(0, 3) || all == rows(100, 2),
        "one run's output, not a blend: {names:?} {all:?}"
    );
}

/// Several runs appending to one JSON Lines file at once lose no line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_to_one_file_keep_every_line() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({"path": p(dir.path(), "log.jsonl"), "mode": "append"});
    let tasks: Vec<_> = (0..3)
        .map(|i| {
            let s = sink(cfg.clone());
            tokio::spawn(async move {
                for j in 0..5 {
                    s.write_batch(&rows(i * 10 + j, 1)).await.unwrap();
                    s.flush().await.unwrap();
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(lines(&dir.path().join("log.jsonl")).len(), 15);
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn csv_append_refuses_ambiguous_existing_columns() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("append.csv");
    let config = json!({"path": output, "if_exists": "append"});
    let next = [json!({"id": "2", "new": "v"})];

    for (stored, reason) in [
        ("id,,\n1,a,b\n", "duplicate CSV header at column 3"),
        ("id,id\n1,a\n", "duplicate CSV header at column 2"),
        (
            "id,\n1,a\n2,b,orphan\n",
            "CSV record has 3 fields but the stored header has 2",
        ),
    ] {
        std::fs::write(&output, stored).unwrap();
        let writer = sink(config.clone());
        let error = writer.write_batch(&next).await.unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
        assert_eq!(std::fs::read_to_string(&output).unwrap(), stored);
        let scratch = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .contains(".scratch-")
            })
            .unwrap();
        assert!(!scratch.join("append.csv.faucet-tmp-body").exists());
    }

    std::fs::write(&output, "id,\n1,a\n").unwrap();
    let writer = sink(config);
    assert_eq!(writer.write_batch(&next).await.unwrap(), 1);
    writer.flush().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(&output).unwrap(),
        "id,,new\n1,a,\n2,,v\n",
    );
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn csv_flush_keeps_accepted_rows_after_a_clean_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("out.csv");
    let writer = sink(json!({"path": output, "if_exists": "error"}));

    assert!(writer.write_batch(&[json!(42)]).await.is_err());
    writer.flush().await.unwrap();
    assert!(!output.exists());

    assert_eq!(writer.write_batch(&rows(1, 1)).await.unwrap(), 1);
    assert!(writer.write_batch(&[json!(42)]).await.is_err());
    writer.flush().await.unwrap();
    assert_eq!(std::fs::read_to_string(output).unwrap(), "n\n1\n");
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn csv_numbered_append_reuses_the_claimed_part_after_a_clean_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let writer = sink(json!({
        "path": dir.path().join("out-{part}.csv"),
        "if_exists": "append",
        "max_records_per_file": 1
    }));
    let first = dir.path().join("out-00001.csv");
    let second = dir.path().join("out-00002.csv");
    let third = dir.path().join("out-00003.csv");

    assert_eq!(writer.write_batch(&rows(1, 1)).await.unwrap(), 1);
    assert!(writer.write_batch(&[json!(42)]).await.is_err());
    writer.flush().await.unwrap();
    assert_eq!(std::fs::read_to_string(first).unwrap(), "n\n1\n");
    assert!(!second.exists());

    assert_eq!(writer.write_batch(&rows(2, 1)).await.unwrap(), 1);
    writer.flush().await.unwrap();
    assert_eq!(std::fs::read_to_string(second).unwrap(), "n\n2\n");
    assert!(!third.exists());
}

/// An output whose file name has unsafe characters keeps a swap area under a
/// new (digest) name; this release also takes the lock under the name an
/// earlier release used, and finishes a half-done commit that release left
/// there when its files are this output's. Another output's marker under the
/// same old name is left alone.
#[tokio::test]
async fn an_output_with_an_unsafe_name_finishes_an_earlier_releases_commit() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({
        "path": p(dir.path(), "odd name-{part}.jsonl"),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    let legacy = dir.path().join(".faucet-overwrite-odd_name-_part_.jsonl");
    std::fs::create_dir(&legacy).unwrap();
    std::fs::write(legacy.join("odd name-00001.jsonl"), "{\"n\":7}\n").unwrap();
    let written = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - 600;
    std::fs::write(
        legacy.join(".faucet-commit"),
        format!("#faucet-commit 5 {written}\nodd name-00001.jsonl"),
    )
    .unwrap();

    sink(cfg.clone()).begin_overwrite().await.unwrap();
    assert_eq!(
        lines(&dir.path().join("odd name-00001.jsonl")),
        vec![json!({"n": 7})]
    );

    // A marker of another output (files that are not this template's) under
    // the old name is never adopted.
    std::fs::create_dir_all(&legacy).unwrap();
    std::fs::write(legacy.join("other.jsonl"), "x\n").unwrap();
    let other = format!("#faucet-commit 6 {written}\nother.jsonl");
    std::fs::write(legacy.join(".faucet-commit"), &other).unwrap();
    sink(cfg.clone()).begin_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(legacy.join(".faucet-commit")).unwrap(),
        other
    );
    assert!(!dir.path().join("other.jsonl").exists());
}
