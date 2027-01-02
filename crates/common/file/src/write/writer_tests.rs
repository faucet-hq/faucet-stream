#![allow(clippy::disallowed_methods)] // tests drive time directly

use super::*;
use crate::write::LocalBackend;
use crate::write::remote::tests::{Mem, MemParts};
use crate::write::{RemoteBackend, object_layout};
use serde_json::json;
use std::future::Future;
use std::sync::atomic::Ordering::SeqCst;
use std::task::{Context, Waker};

/// Lock timings that keep holders alive for 30s and let contended waiters wait
/// cleanly across instrumentation pauses.
fn hold_timings() -> crate::write::lock::LockTimings {
    crate::write::lock::LockTimings {
        lease: std::time::Duration::from_secs(30),
        renew: std::time::Duration::from_millis(100),
        poll: std::time::Duration::from_millis(15),
        wait_max: std::time::Duration::from_secs(10),
        abort_wait: std::time::Duration::from_millis(300),
    }
}

/// Lock timings that time out a waiter quickly while keeping the holder's
/// lease alive for 30s so instrumentation pauses cannot expire it.
fn timeout_timings() -> crate::write::lock::LockTimings {
    crate::write::lock::LockTimings {
        wait_max: std::time::Duration::from_millis(150),
        ..hold_timings()
    }
}

fn local(dir: &Path, path: &str, s: WriteSettings) -> FileWriter {
    let full = dir.join(path);
    let (d, t) =
        NameTemplate::from_path(full.to_str().unwrap(), s.format, s.codec, s.rolls_over()).unwrap();
    let b = LocalBackend::new(&d, &t, true);
    FileWriter::new(s, t, Arc::new(b))
        .unwrap()
        .with_lock_timings(hold_timings())
}

fn remote(mem: &Arc<Mem>, path: Option<&str>, s: WriteSettings, uploads: usize) -> FileWriter {
    let (base, t) =
        object_layout("pre/", path, ".jsonl", s.format, s.codec, s.rolls_over()).unwrap();
    let b = RemoteBackend::new(mem.clone(), base, &t, None)
        .unwrap()
        .with_upload_concurrency(uploads);
    FileWriter::new(s, t, Arc::new(b))
        .unwrap()
        .with_lock_timings(hold_timings())
}

struct PreviewBackend(LocalBackend);

#[faucet_core::async_trait]
impl StorageBackend for PreviewBackend {
    fn describe(&self, area: Area, name: &str) -> String {
        self.0.describe(area, name)
    }

    fn local_path(&self, area: Area, name: &str) -> Option<PathBuf> {
        self.0.local_path(area, name)
    }

    fn scratch_path(&self, area: Area, name: &str) -> PathBuf {
        self.0.scratch_path(area, name)
    }

    async fn prepare(&self, area: Area) -> Result<(), FaucetError> {
        self.0.prepare(area).await
    }

    async fn list(&self, area: Area) -> Result<Vec<String>, FaucetError> {
        self.0.list(area).await
    }

    async fn exists(&self, area: Area, name: &str) -> Result<bool, FaucetError> {
        self.0.exists(area, name).await
    }

    async fn fetch(&self, area: Area, name: &str, to: &Path) -> Result<(), FaucetError> {
        self.0.fetch(area, name, to).await
    }

    async fn publish(&self, scratch: &Path, area: Area, name: &str) -> Result<(), FaucetError> {
        self.0.publish(scratch, area, name).await
    }

    async fn delete(&self, area: Area, name: &str) -> Result<(), FaucetError> {
        self.0.delete(area, name).await
    }

    async fn promote(&self, name: &str) -> Result<(), FaucetError> {
        self.0.promote(name).await
    }
}

#[tokio::test]
async fn preview_paths_do_not_require_native_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("preview.jsonl");
    let settings = jsonl();
    let (parent, template) = NameTemplate::from_path(
        path.to_str().unwrap(),
        settings.format,
        settings.codec,
        false,
    )
    .unwrap();
    let backend = LocalBackend::new(&parent, &template, true);
    assert!(backend.requires_execution_fence());
    let preview = PreviewBackend(backend);
    assert_eq!(
        preview.local_path(Area::Destination, &template.name),
        Some(path.clone())
    );
    let writer = FileWriter::new(settings, template, Arc::new(preview)).unwrap();
    assert_eq!(writer.write_rows(&rows(1)).await.unwrap(), 1);
    writer.flush().await.unwrap();
    writer.complete().await.unwrap();
    assert_eq!(std::fs::read_to_string(path).unwrap(), "{\"i\":0}\n");
}

#[tokio::test]
async fn flush_after_completion_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let writer = local(dir.path(), "output.jsonl", jsonl());
    writer.write_rows(&rows(1)).await.unwrap();
    writer.flush().await.unwrap();
    writer.complete().await.unwrap();
    writer.flush().await.unwrap();
    assert!(writer.write_rows(&rows(1)).await.is_err());
    assert_eq!(
        std::fs::read_to_string(dir.path().join("output.jsonl")).unwrap(),
        "{\"i\":0}\n"
    );
}

/// The output's keys, without its side files (lock, claims, ledger).
fn output_keys(mem: &Mem) -> Vec<String> {
    mem.keys()
        .into_iter()
        .filter(|k| !k.contains(".commits/"))
        .collect()
}

/// The entries of `dir`, without the side-file directory and the live
/// writers' scratch directories.
fn visible(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| !n.ends_with(".commits") && !n.contains(".scratch-"))
        .collect();
    names.sort();
    names
}

fn jsonl() -> WriteSettings {
    WriteSettings::new(FileFormat::JsonLines, Compression::None)
}

fn per_flush() -> WriteSettings {
    let mut s = jsonl();
    s.object_per_flush = true;
    s
}

fn rows(n: usize) -> Vec<Value> {
    (0..n).map(|i| json!({ "i": i })).collect()
}

#[test]
fn json_len_equals_the_serialized_length_for_every_shape() {
    let mut corpus = vec![
        json!(null),
        json!(true),
        json!(false),
        json!(0),
        json!(-7),
        json!(i64::MIN),
        json!(i64::MAX),
        json!(u64::MAX),
        json!(-0.0),
        json!(1e300),
        json!(0.1),
        json!(1.5e-7),
        json!(""),
        json!("plain"),
        json!("quote\" back\\ nl\n cr\r tab\t bs\u{8} ff\u{c} nul\u{0} us\u{1f} del\u{7f}"),
        json!("caf\u{e9} \u{4e2d}\u{6587} \u{1f600}"),
        json!([]),
        json!({}),
        json!([[], {}, [[]], {"": ""}]),
        json!({"a\"b": [1, 2.5, "x"], "\u{e9}": {"k": null}}),
    ];
    // Deterministic pseudo-random values.
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..1000 {
        let mut items = Vec::new();
        for _ in 0..(next() % 5) {
            let leaf = match next() % 6 {
                0 => json!(next() as i64),
                1 => json!(next()),
                2 => json!((next() % 100_000) as f64 / 7.0),
                3 => json!(
                    char::from_u32((next() % 0x800) as u32 + 1)
                        .map_or(String::new(), |c| c.to_string())
                ),
                4 => json!(null),
                _ => json!(next() % 2 == 0),
            };
            items.push(leaf);
        }
        corpus.push(json!({"k": items, "n": {"x": next() % 10}}));
    }
    for v in &corpus {
        assert_eq!(json_len(v), serde_json::to_vec(v).unwrap().len(), "{v}");
    }
}

#[test]
fn estimate_is_the_json_length_plus_a_newline() {
    let old = |v: &Value| serde_json::to_vec(v).map_or(0, |b| b.len()) + 1;
    for v in [
        json!(null),
        json!("é\"\n\u{1}"),
        json!(-1.5e300),
        json!(18446744073709551615u64),
        json!([1, [2, {"k": [true, false, null]}], "x"]),
        json!({"a": {"b": {"c": "d".repeat(5000)}}, "n": 0.1, "s": ""}),
    ] {
        assert_eq!(estimate(&v), old(&v), "{v}");
    }
    assert_eq!(estimate(&json!({"a": 1})), 8);
    let mut count = ByteCount(3);
    std::io::Write::flush(&mut count).unwrap();
    assert_eq!(count.0, 3);
}

#[test]
fn settings_report_encryption_line_formats_and_the_parquet_codec() {
    let s = jsonl();
    assert!(!s.encrypted());
    assert!(s.line_based());
    assert!(s.prune_stale);
    assert_eq!(s.parquet_codec(), ParquetCodec::Snappy);
    assert!(WriteSettings::new(FileFormat::RawText, Compression::None).line_based());
    assert!(!WriteSettings::new(FileFormat::Csv, Compression::None).line_based());
    #[cfg(feature = "encryption")]
    {
        let mut e = s.clone();
        e.encryption = Some(serde_json::from_value(json!({"key": "k"})).unwrap());
        assert!(e.encrypted());
    }
}

#[test]
fn orc_output_and_bad_combinations_are_refused() {
    let e = WriteSettings::new(FileFormat::Orc, Compression::None)
        .validate()
        .unwrap_err()
        .to_string();
    assert!(e.contains("`orc` is read-only"), "{e}");
    let mut s = jsonl();
    s.write_mode = FileWriteMode::Overwrite;
    s.if_exists = IfExists::Append;
    let e = s.validate().unwrap_err().to_string();
    assert!(e.contains("`if_exists` must be `replace`"), "{e}");
    let mut s = jsonl();
    s.max_bytes_per_file = Some(0);
    assert!(s.validate().is_err());
}

#[test]
fn config_text_keeps_a_config_message_and_renders_anything_else() {
    assert_eq!(config_text(FaucetError::Config("bad".into())), "bad");
    assert!(config_text(FaucetError::Sink("io".into())).contains("io"));
}

#[test]
fn a_missing_feature_is_named() {
    let e = missing_feature(FileFormat::Parquet, "file-format-parquet").to_string();
    assert!(
        e.contains("`parquet` needs the `file-format-parquet` build feature"),
        "{e}"
    );
    assert!(require_feature(FileFormat::JsonLines).is_ok());
}

#[tokio::test]
async fn a_failed_flush_poisons_the_writer() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("sub");
    let w = local(
        &out,
        "doc.json",
        WriteSettings::new(FileFormat::JsonArray, Compression::None),
    );
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    std::fs::remove_dir_all(&out).unwrap();
    assert!(w.flush().await.is_err());
    let e = w
        .write_rows(&[json!({"a": 2})])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("cannot continue"), "{e}");
    let e = w.flush().await.unwrap_err().to_string();
    assert!(e.contains("cannot continue"), "{e}");
}

fn interrupt_pending(operation: impl Future) {
    let mut operation = std::pin::pin!(operation);
    assert!(
        operation
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

async fn assert_interrupted(w: &FileWriter) {
    for result in [
        w.flush().await,
        w.write_rows(&rows(1)).await.map(|_| ()),
        w.complete().await,
    ] {
        assert!(matches!(result, Err(FaucetError::Sink(e)) if e.contains("was interrupted")));
    }
}

#[tokio::test]
async fn interrupted_fixed_flush_refuses_to_republish() {
    let mem = Arc::new(Mem::default());
    let w = remote(&mem, Some("out.jsonl"), jsonl(), 1);
    w.write_rows(&rows(1)).await.unwrap();
    mem.delay_ms.store(60_000, SeqCst);
    interrupt_pending(w.flush());
    assert_eq!(mem.now.load(SeqCst), 1);
    assert!(w.state.lock().await.current.is_some());
    mem.delay_ms.store(0, SeqCst);
    assert_interrupted(&w).await;
    assert!(mem.keys().is_empty());
}

#[tokio::test]
async fn interrupted_numbered_roll_retains_the_current_file() {
    let mem = Arc::new(Mem::default());
    let mut settings = jsonl();
    settings.max_records_per_file = Some(2);
    let w = remote(&mem, Some("o/"), settings, 1);
    w.write_rows(&rows(1)).await.unwrap();
    mem.delay_ms.store(60_000, SeqCst);
    interrupt_pending(w.write_rows(&rows(1)));
    assert_eq!(mem.now.load(SeqCst), 1);
    assert!(w.state.lock().await.current.is_some());
    mem.delay_ms.store(0, SeqCst);
    assert_interrupted(&w).await;
    assert!(mem.keys().is_empty());
}

#[tokio::test]
async fn interrupted_settlement_keeps_risk_for_an_admitted_rollover() {
    let mem = Arc::new(Mem::default());
    let mut settings = jsonl();
    settings.max_records_per_file = Some(2);
    let w = remote(&mem, Some("o/"), settings, 2);
    w.write_rows(&rows(1)).await.unwrap();
    interrupt_pending(w.write_rows(&rows(1)));
    {
        let state = w.state.lock().await;
        assert!(state.current.is_none());
        assert!(state.pending_at_risk);
    }
    assert_interrupted(&w).await;
    w.backend.settle().await.unwrap();
    assert_eq!(mem.keys(), ["pre/o/part-00001.jsonl"]);
    assert_eq!(mem.text("pre/o/part-00001.jsonl"), "{\"i\":0}\n{\"i\":0}\n");
    assert_interrupted(&w).await;
}

#[tokio::test]
async fn interrupted_multipart_flush_refuses_to_restart_the_upload() {
    let mem = Arc::new(Mem::default());
    let settings = jsonl();
    let (base, template) = object_layout(
        "pre/",
        Some("out.jsonl"),
        ".jsonl",
        settings.format,
        settings.codec,
        false,
    )
    .unwrap();
    let backend = RemoteBackend::new(mem.clone(), base, &template, None)
        .unwrap()
        .with_upload_concurrency(4)
        .with_multipart(Arc::new(MemParts {
            mem: mem.clone(),
            size: 8,
        }));
    let w = FileWriter::new(settings, template, Arc::new(backend)).unwrap();
    w.write_rows(&rows(2)).await.unwrap();
    interrupt_pending(w.flush());
    assert!(
        w.state
            .lock()
            .await
            .current
            .as_ref()
            .unwrap()
            .stream
            .is_none()
    );
    assert_interrupted(&w).await;
    assert!(mem.keys().is_empty());
}

#[tokio::test]
async fn interrupted_mutex_wait_leaves_the_writer_usable() {
    let mem = Arc::new(Mem::default());
    let w = remote(&mem, Some("out.jsonl"), jsonl(), 1);
    let state = w.state.lock().await;
    interrupt_pending(w.flush());
    drop(state);
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(mem.text("pre/out.jsonl"), "{\"i\":0}\n");
}

/// #783 C1: a rollover whose publish fails loses the records of earlier
/// calls held in that file, so the writer refuses everything after it.
#[tokio::test]
async fn a_failed_rollover_that_loses_earlier_records_poisons_the_writer() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("sub");
    let mut s = jsonl();
    s.max_records_per_file = Some(3);
    let w = local(&out, "r.jsonl", s);
    w.write_rows(&rows(2)).await.unwrap();
    std::fs::remove_dir_all(&out).unwrap();
    assert!(w.write_rows(&rows(2)).await.is_err());
    std::fs::create_dir_all(&out).unwrap();
    let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(
        e.contains("records already reported as written were lost"),
        "{e}"
    );
    assert!(w.flush().await.is_err());
    assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0);
}

#[tokio::test]
async fn a_failed_rollover_of_only_this_calls_records_leaves_the_writer_usable() {
    let mem = Arc::new(Mem::default());
    let mut s = per_flush();
    s.max_records_per_file = Some(1);
    let w = remote(&mem, Some("o/"), s, 2);
    *mem.fail_key.lock().unwrap() = Some("pre/o/part-00001.jsonl".into());
    let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(e.contains("refused"), "{e}");
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(mem.keys(), ["pre/o/part-00002.jsonl"]);
}

#[tokio::test]
async fn a_failed_background_upload_of_earlier_records_poisons_the_writer() {
    let mem = Arc::new(Mem::default());
    let mut s = per_flush();
    s.max_records_per_file = Some(3);
    let w = remote(&mem, Some("o/"), s, 4);
    w.write_rows(&rows(2)).await.unwrap();
    *mem.fail_key.lock().unwrap() = Some("pre/o/part-00001.jsonl".into());
    assert!(w.write_rows(&rows(2)).await.is_err());
    *mem.fail_key.lock().unwrap() = None;
    let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(e.contains("lost"), "{e}");
}

/// #862 M-095: an earlier file's failed upload reaped by a later roll in the
/// same call still poisons the writer.
#[tokio::test]
async fn an_earlier_upload_failure_reaped_by_a_later_roll_poisons_the_writer() {
    let mem = Arc::new(Mem::default());
    let mut s = jsonl();
    s.max_records_per_file = Some(3);
    let w = remote(&mem, Some("o/"), s, 4);
    w.write_rows(&rows(1)).await.unwrap();
    *mem.fail_key.lock().unwrap() = Some("pre/o/part-00001.jsonl".into());
    assert!(w.write_rows(&rows(7)).await.is_err());
    *mem.fail_key.lock().unwrap() = None;
    let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(e.contains("lost"), "{e}");
}

/// #783 H1: without `path` every name is unique to the run, so the end of
/// the run lists nothing.
#[tokio::test]
async fn a_run_without_a_path_never_lists_the_destination() {
    let mem = Arc::new(Mem::default());
    let mut s = per_flush();
    s.prune_stale = false;
    let w = remote(&mem, None, s, 1);
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    w.complete().await.unwrap();
    assert_eq!(mem.lists.load(SeqCst), 0);
    let keys = mem.keys();
    assert_eq!(keys.len(), 1);
    assert!(
        keys[0].starts_with("pre/") && keys[0].ends_with("-00001.jsonl"),
        "{keys:?}"
    );
}

#[tokio::test]
async fn replace_removes_parts_of_a_longer_earlier_run() {
    let mem = Arc::new(Mem::default());
    for n in 1..=3 {
        mem.objects
            .lock()
            .unwrap()
            .insert(format!("pre/o/part-0000{n}.jsonl"), b"{}\n".to_vec());
    }
    let mut s = per_flush();
    s.max_records_per_file = Some(1);
    let w = remote(&mem, Some("o/"), s, 1);
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    w.complete().await.unwrap();
    assert_eq!(mem.keys(), ["pre/o/part-00001.jsonl"]);
}

#[cfg(unix)]
#[tokio::test]
async fn r152_numbered_replace_excludes_other_writers_until_pruning_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut settings = jsonl();
    settings.max_records_per_file = Some(1);
    let name = "part-{part}.jsonl";
    let first = local(root, name, settings.clone());
    first.write_rows(&rows(3)).await.unwrap();
    first.flush().await.unwrap();

    let contender = local(root, name, settings.clone()).with_lock_timings(timeout_timings());
    let batch = [json!({ "owner": "contender" })];
    let result = match contender.write_rows(&batch).await {
        Ok(_) => contender.flush().await,
        Err(e) => Err(e),
    };
    assert!(
        result.is_err(),
        "a peer published before success or release"
    );
    drop(contender);
    for n in 1..=3 {
        assert_eq!(
            std::fs::read_to_string(root.join(format!("part-{n:05}.jsonl"))).unwrap(),
            format!("{{\"i\":{}}}\n", n - 1),
        );
    }
    first.complete().await.unwrap();

    let next = local(root, name, settings);
    next.write_rows(&batch).await.unwrap();
    next.flush().await.unwrap();
    next.complete().await.unwrap();
    assert_eq!(visible(root), ["part-00001.jsonl"]);
    assert_eq!(
        std::fs::read_to_string(root.join("part-00001.jsonl")).unwrap(),
        "{\"owner\":\"contender\"}\n",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn r152_empty_replace_cannot_prune_an_active_writer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let name = "part-{part}.jsonl";
    let owner = local(root, name, jsonl());
    owner.write_rows(&rows(1)).await.unwrap();
    owner.flush().await.unwrap();
    let contender = local(root, name, jsonl()).with_lock_timings(timeout_timings());

    assert!(contender.complete().await.is_err());
    drop(contender);
    assert_eq!(
        std::fs::read_to_string(root.join("part-00001.jsonl")).unwrap(),
        "{\"i\":0}\n",
    );
    owner.complete().await.unwrap();

    let empty = local(root, name, jsonl());
    empty.complete().await.unwrap();
    assert!(visible(root).is_empty());

    let successor = local(root, name, jsonl());
    successor.write_rows(&rows(1)).await.unwrap();
    successor.flush().await.unwrap();
    successor.complete().await.unwrap();

    let _ = empty.complete().await;
    assert_eq!(
        std::fs::read_to_string(root.join("part-00001.jsonl")).unwrap(),
        "{\"i\":0}\n",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn r374_fixed_replace_excludes_a_second_writer_between_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let owner = local(root, "out.jsonl", jsonl());
    owner.write_rows(&rows(1)).await.unwrap();
    owner.flush().await.unwrap();
    let contender = local(root, "out.jsonl", jsonl()).with_lock_timings(timeout_timings());
    let replacement = [json!({ "owner": "contender" })];

    let result = match contender.write_rows(&replacement).await {
        Ok(_) => contender.flush().await,
        Err(e) => Err(e),
    };
    assert!(
        result.is_err(),
        "a peer published before success or release"
    );
    drop(contender);
    owner.write_rows(&[json!({ "i": 1 })]).await.unwrap();
    owner.flush().await.unwrap();
    owner.complete().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("out.jsonl")).unwrap(),
        "{\"i\":0}\n{\"i\":1}\n",
    );
    let next = local(root, "out.jsonl", jsonl());
    next.write_rows(&replacement).await.unwrap();
    next.flush().await.unwrap();
    next.complete().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("out.jsonl")).unwrap(),
        "{\"owner\":\"contender\"}\n",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn r374_fixed_replace_refuses_to_continue_after_path_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let live = root.join("out.jsonl");
    let earlier = root.join("earlier.jsonl");
    let owner = local(root, "out.jsonl", jsonl());
    owner.write_rows(&rows(1)).await.unwrap();
    owner.flush().await.unwrap();
    std::fs::rename(&live, &earlier).unwrap();
    std::fs::write(&live, "{\"new\":true}\n").unwrap();

    let result = match owner.write_rows(&[json!({ "i": 1 })]).await {
        Ok(_) => owner.flush().await,
        Err(e) => Err(e),
    };
    assert!(matches!(result, Err(FaucetError::Sink(_))), "{result:?}");
    assert_eq!(std::fs::read_to_string(&live).unwrap(), "{\"new\":true}\n");
    assert_eq!(std::fs::read_to_string(&earlier).unwrap(), "{\"i\":0}\n");
}

#[cfg(unix)]
#[tokio::test]
async fn r372_local_overwrite_lifecycle_contends_with_ordinary_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let name = "out.jsonl";
    let mut settings = jsonl();
    settings.write_mode = FileWriteMode::Overwrite;
    let overwrite = local(root, name, settings.clone()).with_lock_timings(timeout_timings());
    overwrite.begin_overwrite().await.unwrap();
    overwrite
        .write_rows(&[json!({"source": "overwrite"})])
        .await
        .unwrap();
    overwrite.flush().await.unwrap();

    let ordinary = local(root, name, jsonl());
    ordinary
        .write_rows(&[json!({"source": "ordinary"})])
        .await
        .unwrap();
    ordinary.flush().await.unwrap();
    let other = local(root, name, settings).with_lock_timings(timeout_timings());
    for result in [
        other.begin_overwrite().await,
        overwrite.commit_overwrite().await,
        overwrite.abort_overwrite().await,
    ] {
        assert!(
            matches!(result, Err(FaucetError::Timeout { .. })),
            "{result:?}"
        );
    }
    assert!(overwrite.swap_area_exists().await.unwrap());
    let output = root.join(name);
    assert_eq!(
        std::fs::read_to_string(&output).unwrap(),
        "{\"source\":\"ordinary\"}\n",
    );

    ordinary.complete().await.unwrap();
    overwrite.commit_overwrite().await.unwrap();
    assert!(!overwrite.swap_area_exists().await.unwrap());
    assert_eq!(
        std::fs::read_to_string(&output).unwrap(),
        "{\"source\":\"overwrite\"}\n",
    );
}

#[tokio::test]
async fn a_numbered_template_publishes_one_object_per_flush() {
    let mem = Arc::new(Mem::default());
    let w = remote(&mem, Some("out/part-{part}.jsonl"), per_flush(), 1);
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    assert!(mem.keys().is_empty(), "nothing before a flush");
    w.flush().await.unwrap();
    w.flush().await.unwrap();
    w.write_rows(&[json!({"a": 2})]).await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(
        mem.keys(),
        ["pre/out/part-00001.jsonl", "pre/out/part-00002.jsonl"]
    );
    assert_eq!(mem.text("pre/out/part-00002.jsonl"), "{\"a\":2}\n");
}

#[tokio::test]
async fn a_single_object_is_extended_from_a_kept_copy() {
    let mem = Arc::new(Mem::default());
    let w = remote(&mem, Some("one.jsonl"), per_flush(), 1);
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    w.flush().await.unwrap();
    mem.objects
        .lock()
        .unwrap()
        .insert("pre/one.jsonl".into(), b"tampered\n".to_vec());
    w.write_rows(&[json!({"a": 2})]).await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(
        mem.text("pre/one.jsonl"),
        "{\"a\":1}\n{\"a\":2}\n",
        "continued from the local copy, not a download"
    );
}

#[tokio::test]
async fn a_published_object_that_vanished_is_not_silently_restarted() {
    let mem = Arc::new(Mem::default());
    let mut s = per_flush();
    s.format = FileFormat::JsonLines;
    let (base, t) = object_layout("pre/", Some("one.jsonl"), "", s.format, s.codec, false).unwrap();
    let b = RemoteBackend::new(mem.clone(), base, &t, None)
        .unwrap()
        .with_multipart(Arc::new(MemParts {
            mem: mem.clone(),
            size: 4,
        }));
    let w = FileWriter::new(s, t, Arc::new(b)).unwrap();
    w.write_rows(&rows(3)).await.unwrap();
    w.flush().await.unwrap();
    mem.objects.lock().unwrap().clear();
    let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(e.contains("is gone"), "{e}");
}

/// #783 H3: a line format goes up in parts while it is written, so neither
/// memory nor scratch disk grows with the object.
#[tokio::test(flavor = "multi_thread")]
async fn json_lines_stream_to_a_store_that_takes_parts() {
    let mem = Arc::new(Mem::default());
    let s = per_flush();
    let (base, t) = object_layout("pre/", None, ".jsonl", s.format, s.codec, false).unwrap();
    let b = RemoteBackend::new(mem.clone(), base, &t, None)
        .unwrap()
        .with_upload_concurrency(4)
        .with_multipart(Arc::new(MemParts {
            mem: mem.clone(),
            size: 64,
        }));
    let scratch = b.scratch_dir().to_path_buf();
    let w = FileWriter::new(s, t, Arc::new(b)).unwrap();
    for _ in 0..10 {
        w.write_rows(&rows(1000)).await.unwrap();
        let on_disk: u64 = std::fs::read_dir(&scratch)
            .unwrap()
            .flatten()
            .map(|e| e.metadata().unwrap().len())
            .sum();
        assert_eq!(on_disk, 0, "no scratch file for a streamed object");
    }
    assert!(
        mem.parts_put.load(SeqCst) > 10,
        "parts went up during the writes"
    );
    assert!(mem.keys().is_empty(), "nothing is visible before the flush");
    w.flush().await.unwrap();
    let keys = mem.keys();
    assert_eq!(keys.len(), 1);
    let text = mem.text(&keys[0]);
    assert_eq!(text.lines().count(), 10_000);
    assert_eq!(text.lines().next().unwrap(), "{\"i\":0}");
}

#[tokio::test]
async fn a_small_streamed_object_is_one_upload() {
    let mem = Arc::new(Mem::default());
    let s = per_flush();
    let (base, t) = object_layout(
        "pre/",
        Some("s.jsonl.gz"),
        "",
        s.format,
        Compression::Gzip,
        false,
    )
    .unwrap();
    let mut s = s;
    s.codec = Compression::Gzip;
    let b = RemoteBackend::new(mem.clone(), base, &t, None)
        .unwrap()
        .with_multipart(Arc::new(MemParts {
            mem: mem.clone(),
            size: 1 << 20,
        }));
    let w = FileWriter::new(s, t, Arc::new(b)).unwrap();
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(mem.parts_put.load(SeqCst), 0);
    let gz = mem.objects.lock().unwrap()["pre/s.jsonl.gz"].clone();
    let mut plain = String::new();
    std::io::Read::read_to_string(&mut flate2_reader(gz), &mut plain).unwrap();
    assert_eq!(plain, "{\"i\":0}\n{\"i\":1}\n");
}

fn flate2_reader(gz: Vec<u8>) -> impl std::io::Read {
    faucet_core::compression::wrap_sync_reader(std::io::Cursor::new(gz), Compression::Gzip)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_part_loses_the_object_and_nothing_is_published() {
    let mem = Arc::new(Mem::default());
    let s = per_flush();
    let (base, t) = object_layout("pre/", Some("p.jsonl"), "", s.format, s.codec, false).unwrap();
    let b = RemoteBackend::new(mem.clone(), base, &t, None)
        .unwrap()
        .with_multipart(Arc::new(MemParts {
            mem: mem.clone(),
            size: 8,
        }));
    let w = FileWriter::new(s, t, Arc::new(b)).unwrap();
    *mem.fail_key.lock().unwrap() = Some("pre/p.jsonl#1".into());
    w.write_rows(&rows(1)).await.unwrap();
    let second = w.write_rows(&rows(2000)).await;
    let flushed = w.flush().await.unwrap_err().to_string();
    match second {
        Err(e) => assert!(e.to_string().contains("refused pre/p.jsonl#1"), "{e}"),
        Ok(_) => assert!(flushed.contains("refused pre/p.jsonl#1"), "{flushed}"),
    }
    let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(e.contains("lost"), "the first call's record was lost: {e}");
    assert!(mem.keys().is_empty());
}

/// #783 H2: storage I/O is awaited, so a hung upload does not stop a
/// caller's timeout (or cancel) from taking effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hung_upload_can_be_abandoned() {
    let mem = Arc::new(Mem::default());
    mem.delay_ms.store(10_000, SeqCst);
    let w = remote(&mem, Some("h.jsonl"), per_flush(), 1);
    w.write_rows(&rows(1)).await.unwrap();
    let started = std::time::Instant::now();
    let r = tokio::time::timeout(std::time::Duration::from_millis(200), w.flush()).await;
    assert!(r.is_err(), "the flush is still waiting on the upload");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
}

#[tokio::test]
async fn object_per_write_closes_an_object_at_the_end_of_each_batch_write() {
    let mem = Arc::new(Mem::default());
    let mut s = per_flush();
    s.object_per_write = true;
    let w = remote(&mem, None, s, 1);
    w.write_rows(&rows(3)).await.unwrap();
    assert_eq!(mem.keys().len(), 1, "published at write end");
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    let o = mem.objects.lock().unwrap();
    let bodies: Vec<usize> = o
        .values()
        .map(|b| b.iter().filter(|c| **c == b'\n').count())
        .collect();
    assert_eq!(bodies, [3, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_that_rolls_into_many_objects_uploads_them_concurrently() {
    let mem = Arc::new(Mem::default());
    mem.delay_ms.store(100, SeqCst);
    let mut s = per_flush();
    s.max_records_per_file = Some(1);
    let w = remote(&mem, Some("o/"), s, 5);
    let started = std::time::Instant::now();
    w.write_rows(&rows(20)).await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(mem.keys().len(), 20);
    assert_eq!(mem.peak.load(SeqCst), 5);
    assert!(started.elapsed() < std::time::Duration::from_millis(1000));
}

fn overwrite_settings() -> WriteSettings {
    let mut s = per_flush();
    s.write_mode = FileWriteMode::Overwrite;
    s.max_records_per_file = Some(1);
    s
}

fn overwrite_remote(mem: &Arc<Mem>) -> FileWriter {
    remote(mem, Some("d/"), overwrite_settings(), 3)
}

#[tokio::test]
async fn overwrite_moves_the_swap_area_into_place_and_removes_stale_parts() {
    let mem = Arc::new(Mem::default());
    mem.objects
        .lock()
        .unwrap()
        .insert("pre/d/part-00009.jsonl".into(), b"old\n".to_vec());
    let w = overwrite_remote(&mem);
    assert!(!w.swap_area_exists().await.unwrap());
    w.begin_overwrite().await.unwrap();
    assert!(w.swap_area_exists().await.unwrap());
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    assert!(mem.keys().contains(&"pre/d/part-00009.jsonl".to_string()));
    w.commit_overwrite().await.unwrap();
    assert_eq!(
        output_keys(&mem),
        ["pre/d/part-00001.jsonl", "pre/d/part-00002.jsonl"]
    );
    assert!(!w.swap_area_exists().await.unwrap());
    let e = overwrite_remote(&mem).commit_overwrite().await.unwrap_err();
    assert!(e.to_string().contains("missing"), "{e}");
}

/// A store that cannot create only when absent commits without the lock.
#[tokio::test]
async fn an_overwrite_on_a_store_without_conditional_creates_commits_unlocked() {
    let mem = Arc::new(Mem::default());
    mem.no_create_new.store(true, SeqCst);
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    w.commit_overwrite().await.unwrap();
    assert_eq!(output_keys(&mem), ["pre/d/part-00001.jsonl"]);
}

/// A commit that cannot get the lock in time moves nothing.
#[tokio::test]
async fn a_commit_that_cannot_get_the_lock_moves_nothing() {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem).with_lock_timings(timeout_timings());
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    let holder = overwrite_remote(&mem).with_lock_timings(timeout_timings());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let held = tokio::spawn(async move {
        if let crate::write::lock::Acquired::Held(_guard) = holder
            .lock(Purpose::Commit, std::time::Duration::from_secs(1))
            .await
            .unwrap()
        {
            let _ = tx.send(());
            std::future::pending::<()>().await;
        }
    });
    rx.await.unwrap();
    let e = w.commit_overwrite().await.unwrap_err().to_string();
    assert!(e.contains("still committing"), "{e}");
    held.abort();
}

/// Discarding a CSV appender releases the output it held.
#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn discarding_an_appender_releases_its_hold() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.if_exists = IfExists::Append;
    let first = local(dir.path(), "d.csv", s.clone());
    first.write_rows(&[json!({"a": 1})]).await.unwrap();
    first.discard().await;
    let path = dir.path().to_path_buf();
    tokio::spawn(async move {
        let second = local(&path, "d.csv", s);
        second.write_rows(&[json!({"a": 2})]).await.unwrap();
        second.flush().await.unwrap();
        second.complete().await.unwrap();
    })
    .await
    .unwrap();
}

fn recovery_evidence(mem: &Mem) -> std::collections::BTreeMap<String, Vec<u8>> {
    mem.objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(name, _)| !name.contains(".commits/lock-"))
        .map(|(name, bytes)| (name.clone(), bytes.clone()))
        .collect()
}

#[tokio::test]
async fn an_interrupted_move_into_place_is_finished_by_the_next_run() {
    let mem = Arc::new(Mem::default());
    for n in [1, 2, 3] {
        mem.objects.lock().unwrap().insert(
            format!("pre/d/part-0000{n}.jsonl"),
            b"{\"old\":1}\n".to_vec(),
        );
    }
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    let swap = format!("pre/d/{}/part-00002.jsonl", w.template().swap_dir_name());
    *mem.fail_rename_key.lock().unwrap() = Some(swap);
    assert!(w.commit_overwrite().await.is_err());
    *mem.fail_rename_key.lock().unwrap() = None;

    overwrite_remote(&mem).begin_overwrite().await.unwrap();
    let keys: Vec<String> = mem
        .keys()
        .into_iter()
        .filter(|k| !k.contains(".faucet-"))
        .collect();
    assert_eq!(keys, ["pre/d/part-00001.jsonl", "pre/d/part-00002.jsonl"]);
    assert_eq!(mem.text("pre/d/part-00002.jsonl"), "{\"i\":1}\n");
}

#[tokio::test]
async fn an_abort_after_the_move_started_finishes_it() {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    let swap = format!("pre/d/{}/part-00002.jsonl", w.template().swap_dir_name());
    *mem.fail_rename_key.lock().unwrap() = Some(swap);
    assert!(w.commit_overwrite().await.is_err());
    *mem.fail_rename_key.lock().unwrap() = None;
    overwrite_remote(&mem).abort_overwrite().await.unwrap();
    assert_eq!(
        output_keys(&mem),
        ["pre/d/part-00001.jsonl", "pre/d/part-00002.jsonl"]
    );
    overwrite_remote(&mem).commit_overwrite().await.unwrap_err();
}

/// The recovery table's remaining rows: a file lost from both places is an
/// error; a marker a newer commit superseded is only dropped; a ledger at the
/// marker's sequence with no receipt (the previous release's order) is a
/// finished commit.
async fn partial_commit(mem: &Arc<Mem>) {
    let w = overwrite_remote(mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    let swap = format!("pre/d/{}/part-00002.jsonl", w.template().swap_dir_name());
    *mem.fail_rename_key.lock().unwrap() = Some(swap);
    assert!(w.commit_overwrite().await.is_err());
    *mem.fail_rename_key.lock().unwrap() = None;
}

fn marker_manifest(mem: &Mem) -> CommitManifest {
    let objects = mem.objects.lock().unwrap();
    let (_, bytes) = objects
        .iter()
        .find(|(k, _)| k.ends_with(&format!("/{COMMIT_MARKER}")))
        .expect("a commit marker");
    let text = String::from_utf8(bytes.clone()).unwrap();
    serde_json::from_str(text.lines().nth(1).unwrap()).unwrap()
}

#[tokio::test]
async fn a_staged_file_lost_from_both_places_is_an_error() {
    let mem = Arc::new(Mem::default());
    partial_commit(&mem).await;
    let swapped: Vec<String> = mem
        .keys()
        .into_iter()
        .filter(|k| k.ends_with("/part-00002.jsonl") && k.contains(".faucet-overwrite-"))
        .collect();
    assert_eq!(swapped.len(), 1);
    mem.objects.lock().unwrap().remove(&swapped[0]);
    let err = overwrite_remote(&mem).begin_overwrite().await.unwrap_err();
    assert!(
        matches!(&err, FaucetError::Sink(e) if e.contains("neither")),
        "{err}"
    );
}

#[tokio::test]
async fn an_older_file_of_the_same_name_is_not_taken_for_a_moved_one() {
    let mem = Arc::new(Mem::default());
    for n in [1, 2] {
        mem.objects.lock().unwrap().insert(
            format!("pre/d/part-0000{n}.jsonl"),
            b"{\"old\":1}\n".to_vec(),
        );
    }
    partial_commit(&mem).await;
    // The staged copy vanished (an operator cleaned it) and nothing records
    // that this commit started moving it.
    let staged = mem
        .keys()
        .into_iter()
        .find(|k| k.ends_with("/part-00002.jsonl") && k.contains(".faucet-overwrite-"))
        .unwrap();
    mem.objects.lock().unwrap().remove(&staged);
    mem.objects
        .lock()
        .unwrap()
        .retain(|k, _| !k.contains("/moving-"));
    let err = overwrite_remote(&mem).begin_overwrite().await.unwrap_err();
    assert!(
        matches!(&err, FaucetError::Sink(e) if e.contains("cannot be shown")),
        "{err}"
    );
    assert_eq!(mem.text("pre/d/part-00002.jsonl"), "{\"old\":1}\n");
}

#[tokio::test]
async fn a_marker_a_newer_commit_superseded_is_dropped_not_validated() {
    let mem = Arc::new(Mem::default());
    partial_commit(&mem).await;
    // No commit finished yet, so no ledger exists: name where it goes.
    let ledger = format!(
        "pre/d/{}/last",
        overwrite_remote(&mem).template().commit_ledger_dir_name()
    );
    let newer = marker_manifest(&mem).seq + 1;
    mem.objects
        .lock()
        .unwrap()
        .insert(ledger, newer.to_string().into_bytes());
    // The staging no longer matches the manifest, as after a partial move.
    overwrite_remote(&mem).begin_overwrite().await.unwrap();
    assert!(
        !mem.keys()
            .iter()
            .any(|k| k.ends_with(&format!("/{COMMIT_MARKER}"))),
        "{:?}",
        mem.keys()
    );
}

#[tokio::test]
async fn a_ledger_at_the_marker_sequence_without_a_receipt_is_a_finished_commit() {
    let mem = Arc::new(Mem::default());
    partial_commit(&mem).await;
    // No commit finished yet, so no ledger exists: name where it goes.
    let ledger = format!(
        "pre/d/{}/last",
        overwrite_remote(&mem).template().commit_ledger_dir_name()
    );
    let seq = marker_manifest(&mem).seq;
    mem.objects
        .lock()
        .unwrap()
        .insert(ledger, seq.to_string().into_bytes());
    mem.objects
        .lock()
        .unwrap()
        .retain(|k, _| !k.ends_with("/overwrite-receipt"));
    overwrite_remote(&mem).begin_overwrite().await.unwrap();
    let receipt = mem
        .keys()
        .into_iter()
        .find(|k| k.ends_with("/overwrite-receipt"))
        .expect("the receipt is written");
    assert!(mem.text(&receipt).contains(&format!("\"seq\":{seq}")));
}

/// A writer that holds the output's fence and one that has no advisory locks
/// (another client of the same export) share the lease lock, so they can never
/// run an overwrite's begin, commit or abort at the same time.
#[tokio::test]
async fn a_fence_mode_writer_and_a_lease_only_writer_exclude_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = jsonl();
    s.write_mode = FileWriteMode::Overwrite;
    let fenced = local(dir.path(), "o.jsonl", s.clone()).with_lock_timings(timeout_timings());
    assert!(fenced.backend.requires_execution_fence());
    let full = dir.path().join("o.jsonl");
    let (d, t) =
        NameTemplate::from_path(full.to_str().unwrap(), s.format, s.codec, s.rolls_over()).unwrap();
    let backend = LocalBackend::new(&d, &t, true).without_fence();
    let lease_only = FileWriter::new(s.clone(), t, Arc::new(backend))
        .unwrap()
        .with_lock_timings(hold_timings());
    assert!(!lease_only.backend.requires_execution_fence());

    // The lease-only writer (a task of its own, as another client would be)
    // holds the commit lock: the fenced one's begin, commit and abort are all
    // refused, not run beside it.
    let (held_tx, held_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let holder = tokio::spawn(async move {
        let Acquired::Held(held) = lease_only
            .lock(Purpose::Commit, std::time::Duration::from_secs(5))
            .await
            .unwrap()
        else {
            panic!("the lease lock is available");
        };
        held_tx.send(()).unwrap();
        release_rx.await.unwrap();
        held.release().await;
    });
    held_rx.await.unwrap();
    for result in [
        fenced.begin_overwrite().await,
        fenced.commit_overwrite().await,
        fenced.abort_overwrite().await,
    ] {
        let e = result.unwrap_err().to_string();
        assert!(e.contains("another run"), "{e}");
    }
    release_tx.send(()).unwrap();
    holder.await.unwrap();
    // Released, the fenced writer proceeds.
    fenced.begin_overwrite().await.unwrap();
    fenced.abort_overwrite().await.unwrap();
}

/// The moving records are JSON, so any name round-trips, one file per batch;
/// and they are removed when the marker they belong to is dropped.
#[tokio::test]
async fn moving_records_round_trip_any_name_and_go_with_their_marker() {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    let names: Vec<String> = vec!["line\nbreak".into(), "tab\tname".into(), "cr\rname".into()];
    w.backend
        .write_side_file("moving-5-0", &serde_json::to_string(&names[..2]).unwrap())
        .await
        .unwrap();
    w.backend
        .write_side_file("moving-5-1", &serde_json::to_string(&names[2..]).unwrap())
        .await
        .unwrap();
    w.backend
        .write_side_file("moving-5-2", "not json")
        .await
        .unwrap();
    let read = w.read_moving(5).await.unwrap();
    assert_eq!(read, names.iter().cloned().collect());
    assert!(w.read_moving(6).await.unwrap().is_empty());
    w.drop_moving(5, None).await;
    assert!(w.read_moving(5).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_promotion_is_taken_as_moved_only_when_the_staged_file_is_gone_and_the_new_one_is_in_place()
 {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    let name = "part-00001.jsonl";
    // Still staged: not moved.
    assert!(!w.moved_despite_error(None, true, name).await);
    w.backend.promote(name).await.unwrap();
    assert!(w.moved_despite_error(None, true, name).await);
    // Neither staged nor placed: not moved.
    assert!(!w.moved_despite_error(None, true, "part-00009.jsonl").await);
}

#[tokio::test]
async fn a_nested_object_in_the_swap_area_does_not_block_the_run() {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    let tag = w.template().swap_dir_name();
    mem.objects
        .lock()
        .unwrap()
        .insert(format!("pre/d/{tag}/folder/child"), b"x".to_vec());
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    w.commit_overwrite().await.unwrap();
    assert_eq!(output_keys(&mem).len(), 2 + 1);
}

#[tokio::test]
async fn a_scratch_file_beside_a_marker_does_not_block_recovery() {
    let mem = Arc::new(Mem::default());
    partial_commit(&mem).await;
    let marker = mem
        .keys()
        .into_iter()
        .find(|k| k.ends_with(&format!("/{COMMIT_MARKER}")))
        .unwrap();
    mem.objects
        .lock()
        .unwrap()
        .insert(format!("{marker}.faucet-tmp"), b"half".to_vec());
    overwrite_remote(&mem).begin_overwrite().await.unwrap();
    assert_eq!(
        output_keys(&mem)
            .into_iter()
            .filter(|k| !k.contains(".faucet-"))
            .collect::<Vec<_>>(),
        ["pre/d/part-00001.jsonl", "pre/d/part-00002.jsonl"]
    );
}

/// A completion receipt another run damaged makes the commit census
/// unreadable. An abort of a run with no commit marker of its own holds
/// nothing to recover, so it still clears its own staging and leaves the
/// destination alone; a commit refuses.
#[tokio::test]
async fn an_unreadable_census_does_not_keep_this_runs_staging() {
    let mem = Arc::new(Mem::default());
    mem.objects
        .lock()
        .unwrap()
        .insert("pre/d/part-00001.jsonl".into(), b"keep\n".to_vec());
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(2)).await.unwrap();
    w.flush().await.unwrap();
    w.backend
        .write_side_file(COMPLETION_RECEIPT, "not a receipt")
        .await
        .unwrap();
    let err = w.commit_overwrite().await.unwrap_err();
    assert!(err.to_string().contains("overwrite recovery:"), "{err}");
    w.abort_overwrite().await.unwrap();
    assert_eq!(output_keys(&mem), ["pre/d/part-00001.jsonl"]);
    assert_eq!(mem.text("pre/d/part-00001.jsonl"), "keep\n");
}

#[tokio::test]
async fn an_abort_discards_the_swap_area_and_what_was_in_flight() {
    let mem = Arc::new(Mem::default());
    mem.objects
        .lock()
        .unwrap()
        .insert("pre/d/part-00001.jsonl".into(), b"keep\n".to_vec());
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(4)).await.unwrap();
    w.abort_overwrite().await.unwrap();
    assert_eq!(output_keys(&mem), ["pre/d/part-00001.jsonl"]);
    assert_eq!(mem.text("pre/d/part-00001.jsonl"), "keep\n");
}

#[tokio::test]
async fn the_move_into_place_runs_concurrently() {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(20)).await.unwrap();
    w.flush().await.unwrap();
    w.commit_overwrite().await.unwrap();
    assert_eq!(mem.renames.load(SeqCst), 20);
    assert_eq!(output_keys(&mem).len(), 20);
}

#[tokio::test]
async fn overwrite_on_a_local_directory_leaves_no_swap_area() {
    let dir = tempfile::tempdir().unwrap();
    for n in 1..=3 {
        std::fs::write(dir.path().join(format!("o-0000{n}.jsonl")), "{\"old\":1}\n").unwrap();
    }
    let mut s = jsonl();
    s.write_mode = FileWriteMode::Overwrite;
    s.max_records_per_file = Some(1);
    let w = local(dir.path(), "o-{part}.jsonl", s);
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    w.commit_overwrite().await.unwrap();
    assert_eq!(visible(dir.path()), ["o-00001.jsonl"]);
}

#[cfg(feature = "file-format-parquet")]
fn parquet_shape(bytes: Vec<u8>) -> (i64, usize) {
    use parquet::file::reader::FileReader;
    let r = parquet::file::reader::SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
    let m = r.metadata().file_metadata();
    (m.num_rows(), m.schema_descr().num_columns())
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_compressed_parquet_file_is_continued_after_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let w = local(
        dir.path(),
        "out.parquet.gz",
        WriteSettings::new(FileFormat::Parquet, Compression::Gzip),
    );
    w.write_rows(&[json!({"a": 1}), json!({"a": 2})])
        .await
        .unwrap();
    w.flush().await.unwrap();
    w.write_rows(&[json!({"a": 3})]).await.unwrap();
    w.flush().await.unwrap();
    let gz = std::fs::read(dir.path().join("out.parquet.gz")).unwrap();
    let mut plain = Vec::new();
    std::io::Read::read_to_end(&mut flate2_reader(gz), &mut plain).unwrap();
    assert_eq!(parquet_shape(plain), (3, 1));
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_widened_parquet_schema_carries_the_open_file_and_leaves_no_scratch() {
    let dir = tempfile::tempdir().unwrap();
    let w = local(
        dir.path(),
        "w.parquet",
        WriteSettings::new(FileFormat::Parquet, Compression::None),
    );
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    w.write_rows(&[json!({"a": 2, "b": "x"})]).await.unwrap();
    w.flush().await.unwrap();
    let bytes = std::fs::read(dir.path().join("w.parquet")).unwrap();
    assert_eq!(parquet_shape(bytes), (2, 2));
    assert!(
        std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .all(|e| !crate::write::is_scratch_name(&e.file_name().to_string_lossy()))
    );
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_big_integer_and_a_fraction_on_one_page_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let w = local(
        dir.path(),
        "one.parquet",
        WriteSettings::new(FileFormat::Parquet, Compression::None),
    );
    let e = w
        .write_rows(&[json!({"v": 9_007_199_254_740_993_i64}), json!({"v": 1.5})])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("'v'") && e.contains("2^53"), "{e}");
    // Whole numbers a float holds exactly still mix with fractions.
    w.write_rows(&[json!({"v": 7}), json!({"v": 1.5})])
        .await
        .unwrap();
    w.flush().await.unwrap();
    let bytes = std::fs::read(dir.path().join("one.parquet")).unwrap();
    assert_eq!(parquet_shape(bytes), (2, 1));
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_float_widening_that_would_round_integers_is_refused() {
    let big = 9_007_199_254_740_993_i64;
    let dir = tempfile::tempdir().unwrap();
    let w = local(
        dir.path(),
        "big.parquet",
        WriteSettings::new(FileFormat::Parquet, Compression::None),
    );
    w.write_rows(&[json!({"id": big})]).await.unwrap();
    let e = w
        .write_rows(&[json!({"id": 1.5})])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("'id'") && e.contains("2^53"), "{e}");
    w.write_rows(&[json!({"id": 2})]).await.unwrap();
    w.flush().await.unwrap();
    let bytes = std::fs::read(dir.path().join("big.parquet")).unwrap();
    assert_eq!(parquet_shape(bytes), (2, 1));

    drop(w);
    let w = local(
        dir.path(),
        "late.parquet",
        WriteSettings::new(FileFormat::Parquet, Compression::None),
    );
    w.write_rows(&[json!({"id": 1.5})]).await.unwrap();
    let e = w
        .write_rows(&[json!({"id": big})])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("2^53"),
        "an incoming big integer is not rounded either: {e}"
    );

    drop(w);
    let w = local(
        dir.path(),
        "small.parquet",
        WriteSettings::new(FileFormat::Parquet, Compression::None),
    );
    w.write_rows(&[json!({"id": 7})]).await.unwrap();
    w.write_rows(&[json!({"id": 1.5})]).await.unwrap();
    w.flush().await.unwrap();
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_parquet_type_change_is_refused_without_losing_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let w = local(
        dir.path(),
        "t.parquet",
        WriteSettings::new(FileFormat::Parquet, Compression::None),
    );
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    let e = w
        .write_rows(&[json!({"a": "x"})])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("changed type"), "{e}");
    w.write_rows(&[json!({"a": 2})]).await.unwrap();
    w.flush().await.unwrap();
    let bytes = std::fs::read(dir.path().join("t.parquet")).unwrap();
    assert_eq!(parquet_shape(bytes), (2, 1));
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_rejected_parquet_page_leaves_nothing_to_publish() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Parquet, Compression::None);
    s.parquet.schema = Some(vec![super::super::options::ParquetField {
        name: "a".into(),
        data_type: super::super::options::ParquetType::Int64,
        nullable: true,
    }]);
    let w = local(dir.path(), "r.parquet", s);
    let e = w
        .write_rows(&[json!({"b": 1})])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("not in `parquet.schema`"), "{e}");
    w.flush().await.unwrap();
    assert!(!dir.path().join("r.parquet").exists());
}

#[cfg(feature = "file-format-parquet")]
fn batch() -> arrow::array::RecordBatch {
    faucet_core::columnar::values_to_record_batch(
        &[json!({"a": 1}), json!({"a": 2})],
        faucet_core::columnar::infer_arrow_schema(&[json!({"a": 1})]).unwrap(),
    )
    .unwrap()
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_batch_for_a_row_format_is_written_as_rows() {
    let dir = tempfile::tempdir().unwrap();
    let w = local(dir.path(), "b.jsonl", jsonl());
    assert_eq!(w.write_batch(&batch()).await.unwrap(), 2);
    w.flush().await.unwrap();
    let text = std::fs::read_to_string(dir.path().join("b.jsonl")).unwrap();
    assert_eq!(text, "{\"a\":1}\n{\"a\":2}\n");
}

/// #783 L8: a slice of a large batch counts its share of the batch's
/// memory, not the whole buffer it points into.
#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn the_columnar_byte_cap_counts_each_rows_share() {
    let dir = tempfile::tempdir().unwrap();
    let many: Vec<Value> = (0..1000).map(|i| json!({ "a": i })).collect();
    let big = faucet_core::columnar::values_to_record_batch_inferred(&many).unwrap();
    let per_row = big.get_array_memory_size().div_ceil(1000);
    let mut s = WriteSettings::new(FileFormat::Parquet, Compression::None);
    s.max_bytes_per_file = Some(per_row * 400);
    let w = local(dir.path(), "c.parquet", s);
    w.write_batch(&big).await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(visible(dir.path()).len(), 3, "400 + 400 + 200 rows");
}

#[cfg(feature = "file-format-parquet")]
#[tokio::test]
async fn a_poisoned_writer_refuses_batches() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("sub");
    let w = local(
        &out,
        "p.parquet",
        WriteSettings::new(FileFormat::Parquet, Compression::None),
    );
    w.write_batch(&batch()).await.unwrap();
    std::fs::remove_dir_all(&out).unwrap();
    assert!(w.flush().await.is_err());
    let e = w.write_batch(&batch()).await.unwrap_err().to_string();
    assert!(e.contains("cannot continue"), "{e}");
}

#[cfg(all(feature = "file-format-csv", feature = "encryption"))]
#[tokio::test]
async fn an_encrypted_csv_file_is_reopened_after_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    let spec: faucet_core::EncryptionSpec = serde_json::from_value(json!({"key": "k"})).unwrap();
    s.encryption = Some(spec.clone());
    let w = local(dir.path(), "e.csv", s);
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    w.flush().await.unwrap();
    w.write_rows(&[json!({"a": 2, "b": 3})]).await.unwrap();
    w.flush().await.unwrap();
    let sealed = std::fs::read(dir.path().join("e.csv")).unwrap();
    let plain = faucet_core::CompiledEncryption::compile(&spec)
        .unwrap()
        .decrypt(&sealed)
        .unwrap();
    let text = String::from_utf8(plain).unwrap();
    assert_eq!(text.lines().collect::<Vec<_>>(), ["a,b", "1,", "2,3"]);
}

#[cfg(all(feature = "file-format-csv", feature = "encryption"))]
#[tokio::test]
async fn an_encrypted_remote_csv_is_continued_from_its_kept_copy() {
    let mem = Arc::new(Mem::default());
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    let spec: faucet_core::EncryptionSpec = serde_json::from_value(json!({"key": "k"})).unwrap();
    s.encryption = Some(spec.clone());
    s.object_per_flush = true;
    let w = remote(&mem, Some("e.csv"), s, 1);
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    w.flush().await.unwrap();
    w.write_rows(&[json!({"a": 2})]).await.unwrap();
    w.flush().await.unwrap();
    let sealed = mem.objects.lock().unwrap()["pre/e.csv"].clone();
    let plain = faucet_core::CompiledEncryption::compile(&spec)
        .unwrap()
        .decrypt(&sealed)
        .unwrap();
    assert_eq!(String::from_utf8(plain).unwrap(), "a\n1\n2\n");
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn appending_to_an_unreadable_csv_file_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("x.csv"), b"a\n\xff\xfe\n").unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.if_exists = IfExists::Append;
    let w = local(dir.path(), "x.csv", s);
    let e = w
        .write_rows(&[json!({"a": 1})])
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("reading existing"), "{e}");
}

#[cfg(feature = "file-format-csv")]
async fn append_csv_over(name: &str, codec: Compression, stored: &[u8]) -> String {
    let dir = tempfile::tempdir().unwrap();
    let body = faucet_core::compress_buf(stored, codec).unwrap();
    assert!(body.len() < 64 * 1024 || codec == Compression::None);
    std::fs::write(dir.path().join(name), &body).unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, codec);
    s.if_exists = IfExists::Append;
    let w = local(dir.path(), name, s);
    w.write_rows(&[json!({"a": 1})])
        .await
        .unwrap_err()
        .to_string()
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn appending_reads_back_a_bounded_csv_file() {
    let mut rows = b"a\n".to_vec();
    rows.extend(b"1\n".repeat(600 * 1024));
    let e = append_csv_over("big.csv.gz", Compression::Gzip, &rows).await;
    assert!(e.contains("once decompressed"), "{e}");

    let mut long = b"a\n\"".to_vec();
    long.extend(std::iter::repeat_n(b'x', 200 * 1024));
    let e = append_csv_over("long.csv.gz", Compression::Gzip, &long).await;
    assert!(e.contains("a record is longer"), "{e}");

    let e = append_csv_over("raw.csv", Compression::None, &rows).await;
    assert!(e.contains("too large to append to"), "{e}");
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn a_csv_record_that_is_not_an_object_is_refused_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let w = local(
        dir.path(),
        "c.csv",
        WriteSettings::new(FileFormat::Csv, Compression::None),
    );
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    assert!(w.write_rows(&[json!(3)]).await.is_err());
    w.write_rows(&[json!({"a": 2})]).await.unwrap();
    w.flush().await.unwrap();
    let text = std::fs::read_to_string(dir.path().join("c.csv")).unwrap();
    assert_eq!(text, "a\n1\n2\n");
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn a_corrupt_csv_body_fails_the_flush() {
    let dir = tempfile::tempdir().unwrap();
    let w = local(
        dir.path(),
        "c.csv",
        WriteSettings::new(FileFormat::Csv, Compression::None),
    );
    w.write_rows(&[json!({"a": 1})]).await.unwrap();
    w.write_rows(&[json!({"a": 2, "b": 3})]).await.unwrap();
    let body = PathBuf::from(format!(
        "{}-body",
        w.backend()
            .scratch_path(Area::Destination, "c.csv")
            .display()
    ));
    std::fs::write(&body, [0xff; 64]).unwrap();
    let e = w.flush().await.unwrap_err().to_string();
    assert!(e.contains("file sink: writing"), "{e}");
}

#[cfg(feature = "encryption")]
mod sealing {
    use super::*;

    fn sealed(path: &str, codec: Compression) -> WriteSettings {
        let format = if path.contains(".csv") {
            FileFormat::Csv
        } else {
            FileFormat::JsonLines
        };
        let mut s = WriteSettings::new(format, codec);
        s.if_exists = IfExists::Append;
        s.encryption = Some(serde_json::from_value(json!({"key": "k"})).unwrap());
        s
    }

    fn plain(s: &WriteSettings) -> WriteSettings {
        let mut p = s.clone();
        p.encryption = None;
        p
    }

    /// #783 M14: appending under `encryption` to a file that is not sealed
    /// the same way (or plaintext to a sealed one) is refused.
    #[tokio::test]
    async fn appending_across_a_sealing_mismatch_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for (name, codec) in [
            ("l.jsonl", Compression::None),
            ("g.jsonl.gz", Compression::Gzip),
        ] {
            let s = sealed(name, codec);
            let w = local(dir.path(), name, plain(&s));
            w.write_rows(&rows(1)).await.unwrap();
            w.flush().await.unwrap();
            w.complete().await.unwrap();
            let w = local(dir.path(), name, s.clone());
            let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
            assert!(
                e.contains("is not encrypted but `encryption` is set"),
                "{name}: {e}"
            );

            let other = format!("s-{name}");
            let w = local(dir.path(), &other, s.clone());
            w.write_rows(&rows(1)).await.unwrap();
            w.flush().await.unwrap();
            w.complete().await.unwrap();
            let w = local(dir.path(), &other, plain(&s));
            let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
            assert!(
                e.contains("is encrypted but `encryption` is not set"),
                "{name}: {e}"
            );
            let w = local(dir.path(), &other, s.clone());
            w.write_rows(&rows(1)).await.unwrap();
            w.flush().await.unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn plaintext_scratch_of_an_encrypted_output_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let mut s = sealed("x.jsonl.gz", Compression::Gzip);
        s.if_exists = IfExists::Replace;
        let w = local(dir.path(), "x.jsonl.gz", s);
        w.write_rows(&rows(1)).await.unwrap();
        let tmp = w.backend().scratch_path(Area::Destination, "x.jsonl.gz");
        let mode = std::fs::metadata(&tmp).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        w.flush().await.unwrap();
        let mode = std::fs::metadata(dir.path().join("x.jsonl.gz"))
            .unwrap()
            .permissions()
            .mode();
        assert_ne!(
            mode & 0o044,
            0,
            "the sealed output keeps default permissions"
        );
    }
}

#[tokio::test]
async fn error_if_exists_and_append_numbering() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("e.jsonl"), "").unwrap();
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let w = local(dir.path(), "e.jsonl", s);
    let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(e.contains("`if_exists` is `error`"), "{e}");
    drop(w);
    std::fs::write(dir.path().join("p-00004.jsonl"), "{}\n").unwrap();
    let mut s = jsonl();
    s.if_exists = IfExists::Append;
    s.max_records_per_file = Some(10);
    let w = local(dir.path(), "p-{part}.jsonl", s);
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    assert!(dir.path().join("p-00005.jsonl").exists());
    assert_eq!(w.local_outputs().len(), 1);
    w.discard().await;
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn numbered_csv_flush_leaves_the_claimed_part_available_after_a_clean_rejection() {
    let mem = Arc::new(Mem::default());
    let mut settings = WriteSettings::new(FileFormat::Csv, Compression::None);
    settings.if_exists = IfExists::Append;
    settings.object_per_flush = true;
    let writer = remote(&mem, Some("p-{part}.csv"), settings, 1);

    assert!(writer.write_rows(&[json!(42)]).await.is_err());
    writer.flush().await.unwrap();
    assert!(output_keys(&mem).is_empty());

    assert_eq!(writer.write_rows(&rows(1)).await.unwrap(), 1);
    writer.flush().await.unwrap();
    assert_eq!(output_keys(&mem), ["pre/p-00001.csv"]);
    assert_eq!(mem.text("pre/p-00001.csv"), "i\n0\n");
}

/// #789 FILE-06: a store whose uploads go through a temporary name has the
/// stale ones of this output removed when a run starts; others are kept.
#[tokio::test]
async fn a_run_removes_its_own_stale_upload_scratch() {
    let mem = Arc::new(Mem::default());
    mem.upload_scratch.store(true, SeqCst);
    for k in [
        "pre/o/part-00001.jsonl.faucet-tmp-upload-dead",
        "pre/o/other.csv.faucet-tmp-upload-live",
    ] {
        mem.objects.lock().unwrap().insert(k.into(), b"x".to_vec());
    }
    let mut s = per_flush();
    s.max_records_per_file = Some(1);
    let w = remote(&mem, Some("o/"), s, 1);
    w.write_rows(&rows(1)).await.unwrap();
    w.flush().await.unwrap();
    w.complete().await.unwrap();
    assert_eq!(
        mem.keys(),
        [
            "pre/o/other.csv.faucet-tmp-upload-live",
            "pre/o/part-00001.jsonl"
        ]
    );
}

#[cfg(feature = "encryption")]
mod sealed_line_integrity {
    use super::*;
    use crate::sealed_lines::{Opened, open, plaintext};

    fn enc() -> faucet_core::CompiledEncryption {
        faucet_core::CompiledEncryption::compile(
            &serde_json::from_value(json!({"key": "k"})).unwrap(),
        )
        .unwrap()
    }

    fn sealed_jsonl() -> WriteSettings {
        let mut s = jsonl();
        s.if_exists = IfExists::Append;
        s.encryption = Some(serde_json::from_value(json!({"key": "k"})).unwrap());
        s
    }

    #[tokio::test]
    async fn a_file_continued_across_flushes_and_runs_verifies_whole() {
        let dir = tempfile::tempdir().unwrap();
        let w = local(dir.path(), "e.jsonl", sealed_jsonl());
        w.write_rows(&rows(2)).await.unwrap();
        w.flush().await.unwrap();
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        w.complete().await.unwrap();
        let again = local(dir.path(), "e.jsonl", sealed_jsonl());
        again.write_rows(&rows(1)).await.unwrap();
        again.flush().await.unwrap();
        let raw = std::fs::read(dir.path().join("e.jsonl")).unwrap();
        assert!(matches!(open(&raw, &enc()).unwrap(), Opened::Sealed { .. }));
        let text = String::from_utf8(plaintext(&raw, &enc()).unwrap()).unwrap();
        assert_eq!(
            text.lines().collect::<Vec<_>>(),
            ["{\"i\":0}", "{\"i\":1}", "{\"i\":0}", "{\"i\":0}"]
        );
        let cut: Vec<&[u8]> = raw.split_inclusive(|b| *b == b'\n').collect();
        assert!(open(&cut[..cut.len() - 1].concat(), &enc()).is_err());
    }

    #[tokio::test]
    async fn a_streamed_remote_file_carries_header_and_trailer() {
        let mem = Arc::new(Mem::default());
        let mut s = sealed_jsonl();
        s.if_exists = IfExists::Replace;
        let w = remote(&mem, Some("e.jsonl"), s, 1);
        w.write_rows(&rows(3)).await.unwrap();
        w.flush().await.unwrap();
        let raw = mem.objects.lock().unwrap()["pre/e.jsonl"].clone();
        assert_eq!(
            String::from_utf8(plaintext(&raw, &enc()).unwrap())
                .unwrap()
                .lines()
                .count(),
            3
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_streamed_in_parts_carries_header_and_trailer() {
        let mem = Arc::new(Mem::default());
        let mut s = per_flush();
        s.encryption = Some(serde_json::from_value(json!({"key": "k"})).unwrap());
        let (base, t) = object_layout("pre/", None, ".jsonl", s.format, s.codec, false).unwrap();
        let b = RemoteBackend::new(mem.clone(), base, &t, None)
            .unwrap()
            .with_multipart(Arc::new(MemParts {
                mem: mem.clone(),
                size: 64,
            }));
        let w = FileWriter::new(s, t, Arc::new(b)).unwrap();
        w.write_rows(&rows(50)).await.unwrap();
        w.flush().await.unwrap();
        let keys = mem.keys();
        let raw = mem.objects.lock().unwrap()[&keys[0]].clone();
        assert!(matches!(open(&raw, &enc()).unwrap(), Opened::Sealed { .. }));
        assert_eq!(
            String::from_utf8(plaintext(&raw, &enc()).unwrap())
                .unwrap()
                .lines()
                .count(),
            50
        );
    }

    #[tokio::test]
    async fn a_file_from_before_whole_file_integrity_continues_line_by_line() {
        use base64::Engine as _;
        let dir = tempfile::tempdir().unwrap();
        let line = |r: &str| {
            format!(
                "{}\n",
                base64::engine::general_purpose::STANDARD.encode(enc().encrypt(r.as_bytes()))
            )
        };
        std::fs::write(dir.path().join("old.jsonl"), line("{\"i\":9}")).unwrap();
        let w = local(dir.path(), "old.jsonl", sealed_jsonl());
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        let raw = std::fs::read(dir.path().join("old.jsonl")).unwrap();
        assert!(matches!(open(&raw, &enc()).unwrap(), Opened::Legacy { .. }));
        assert_eq!(plaintext(&raw, &enc()).unwrap(), b"{\"i\":9}\n{\"i\":0}\n");

        std::fs::write(dir.path().join("empty.jsonl"), "\n").unwrap();
        let w = local(dir.path(), "empty.jsonl", sealed_jsonl());
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        let raw = std::fs::read(dir.path().join("empty.jsonl")).unwrap();
        assert!(matches!(open(&raw, &enc()).unwrap(), Opened::Sealed { .. }));

        let w = local(dir.path(), "t.jsonl", sealed_jsonl());
        w.write_rows(&rows(2)).await.unwrap();
        w.flush().await.unwrap();
        let mut lines: Vec<Vec<u8>> = std::fs::read(dir.path().join("t.jsonl"))
            .unwrap()
            .split_inclusive(|b| *b == b'\n')
            .map(<[u8]>::to_vec)
            .collect();
        lines.swap(1, 2);
        std::fs::write(dir.path().join("t.jsonl"), lines.concat()).unwrap();
        w.complete().await.unwrap();
        let w = local(dir.path(), "t.jsonl", sealed_jsonl());
        let e = w.write_rows(&rows(1)).await.unwrap_err().to_string();
        assert!(e.contains("integrity"), "{e}");
    }
}

/// #789 FILE-19: a local line file is extended in place after its first
/// publish, so each flush writes only its own lines.
mod in_place {
    use super::*;

    #[cfg(unix)]
    fn inode(p: &Path) -> u64 {
        std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(p).unwrap())
    }

    #[tokio::test]
    async fn flushes_append_to_the_published_file() {
        let dir = tempfile::tempdir().unwrap();
        let w = local(dir.path(), "o.jsonl", jsonl());
        let out = dir.path().join("o.jsonl");
        w.write_rows(&rows(2)).await.unwrap();
        w.flush().await.unwrap();
        #[cfg(unix)]
        let first = inode(&out);
        for _ in 0..3 {
            w.write_rows(&rows(1)).await.unwrap();
            w.flush().await.unwrap();
        }
        #[cfg(unix)]
        assert_eq!(
            inode(&out),
            first,
            "extended in place, not replaced by a copy"
        );
        let text = std::fs::read_to_string(&out).unwrap();
        assert_eq!(text.lines().count(), 5);
        let leftovers: Vec<_> = visible(dir.path())
            .into_iter()
            .filter(|n| n != "o.jsonl")
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        w.write_rows(&rows(1)).await.unwrap();
        std::fs::remove_file(&out).unwrap();
        let e = w.flush().await.unwrap_err().to_string();
        assert!(
            e.contains("no longer names the file published by this run"),
            "{e}"
        );
    }

    #[tokio::test]
    async fn a_compressed_file_gains_a_member_per_flush() {
        let dir = tempfile::tempdir().unwrap();
        let w = local(
            dir.path(),
            "o.jsonl.gz",
            WriteSettings::new(FileFormat::JsonLines, Compression::Gzip),
        );
        for _ in 0..3 {
            w.write_rows(&rows(2)).await.unwrap();
            w.flush().await.unwrap();
        }
        let mut text = String::new();
        std::io::Read::read_to_string(
            &mut faucet_core::compression::wrap_sync_reader(
                std::fs::File::open(dir.path().join("o.jsonl.gz")).unwrap(),
                Compression::Gzip,
            ),
            &mut text,
        )
        .unwrap();
        assert_eq!(text.lines().count(), 6);
    }

    #[tokio::test]
    async fn compressed_append_preserves_existing_members() {
        use faucet_core::compression::{compress_buf, wrap_sync_reader};
        use std::io::Read as _;

        for (codec, name) in [
            (Compression::Gzip, "out.jsonl.gz"),
            (Compression::Zstd, "out.jsonl.zst"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let output = dir.path().join(name);
            let stored = [
                compress_buf(b"{\"i\":7}\n", codec).unwrap(),
                compress_buf(b"", codec).unwrap(),
                compress_buf(b"{\"i\":8}\n", codec).unwrap(),
            ]
            .concat();
            std::fs::write(&output, &stored).unwrap();

            let mut settings = WriteSettings::new(FileFormat::JsonLines, codec);
            settings.if_exists = IfExists::Append;
            let writer = local(dir.path(), name, settings);
            for value in [9, 10] {
                writer.write_rows(&[json!({"i": value})]).await.unwrap();
                writer.flush().await.unwrap();
            }

            let published = std::fs::read(output).unwrap();
            assert!(published.starts_with(&stored));
            let mut decoded = String::new();
            wrap_sync_reader(published.as_slice(), codec)
                .read_to_string(&mut decoded)
                .unwrap();
            assert_eq!(decoded, "{\"i\":7}\n{\"i\":8}\n{\"i\":9}\n{\"i\":10}\n");
        }
    }

    #[tokio::test]
    async fn compressed_append_rejects_unreadable_or_unterminated_output() {
        use faucet_core::compression::compress_buf;

        for (codec, other, name) in [
            (Compression::Gzip, Compression::Zstd, "out.jsonl.gz"),
            (Compression::Zstd, Compression::Gzip, "out.jsonl.zst"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let output = dir.path().join(name);
            let good = compress_buf(b"{\"i\":7}\n", codec).unwrap();
            let mut damaged = good.clone();
            damaged.extend_from_slice(&good[..good.len() - 1]);
            let mut cases = vec![
                (Vec::new(), "no compressed member or frame"),
                (b"x".to_vec(), "invalid"),
                (compress_buf(b"{}\n", other).unwrap(), "invalid"),
                (damaged, "invalid"),
                (compress_buf(b"{}", codec).unwrap(), "no final newline"),
            ];
            if codec == Compression::Gzip {
                let mut bad_checksum = good.clone();
                let crc = bad_checksum.len() - 8;
                bad_checksum[crc] ^= 1;
                cases.push((bad_checksum, "invalid"));
            }
            let mut settings = WriteSettings::new(FileFormat::JsonLines, codec);
            settings.if_exists = IfExists::Append;
            for (stored, reason) in cases {
                std::fs::write(&output, &stored).unwrap();
                let writer = local(dir.path(), name, settings.clone());
                writer.write_rows(&rows(1)).await.unwrap();
                let error = writer.flush().await.unwrap_err();
                assert!(matches!(&error, FaucetError::Sink(_)), "{error}");
                assert!(error.to_string().contains(reason), "{error}");
                assert_eq!(std::fs::read(&output).unwrap(), stored);
            }
        }
    }

    #[tokio::test]
    async fn compressed_append_remote_fetch_and_validation_precede_publication() {
        use faucet_core::compression::{compress_buf, wrap_sync_reader};
        use std::io::Read as _;

        let mem = Arc::new(Mem::default());
        let name = "out.jsonl.gz";
        let key = "pre/out.jsonl.gz";
        let codec = Compression::Gzip;
        let mut settings = WriteSettings::new(FileFormat::JsonLines, codec);
        settings.if_exists = IfExists::Append;
        let existing = compress_buf(b"{\"i\":7}\n", codec).unwrap();
        let short = existing[..existing.len() - 1].to_vec();
        for (stored, deny_fetch, reason) in [
            (&existing, true, "download refused"),
            (&short, false, "invalid Gzip stream"),
        ] {
            mem.objects
                .lock()
                .unwrap()
                .insert(key.into(), stored.to_vec());
            *mem.fail_download_key.lock().unwrap() = deny_fetch.then(|| key.to_string());
            let writer = remote(&mem, Some(name), settings.clone(), 1);
            writer.write_rows(&rows(1)).await.unwrap();
            let error = writer.flush().await.unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
            assert_eq!(&mem.objects.lock().unwrap()[key], stored);
        }

        mem.objects
            .lock()
            .unwrap()
            .insert(key.into(), existing.clone());
        let writer = remote(&mem, Some(name), settings, 1);
        writer.write_rows(&rows(1)).await.unwrap();
        writer.flush().await.unwrap();
        let published = mem.objects.lock().unwrap()[key].clone();
        assert!(published.starts_with(&existing));
        let mut decoded = String::new();
        wrap_sync_reader(published.as_slice(), codec)
            .read_to_string(&mut decoded)
            .unwrap();
        assert_eq!(decoded, "{\"i\":7}\n{\"i\":0}\n");
    }

    /// #862 M-088: a compressed file is renamed into place on every flush,
    /// never appended to, so a crash cannot leave a torn member in it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_compressed_file_is_replaced_not_appended_to() {
        let dir = tempfile::tempdir().unwrap();
        let w = local(
            dir.path(),
            "o.jsonl.zst",
            WriteSettings::new(FileFormat::JsonLines, Compression::Zstd),
        );
        let out = dir.path().join("o.jsonl.zst");
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        let first = inode(&out);
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        assert_ne!(inode(&out), first, "renamed into place, not extended");
    }

    #[tokio::test]
    async fn appending_to_a_file_with_a_torn_last_line_cuts_it() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.jsonl"), "{\"i\":7}\n{\"i\":8,\"na").unwrap();
        let mut s = jsonl();
        s.if_exists = IfExists::Append;
        let w = local(dir.path(), "t.jsonl", s);
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("t.jsonl")).unwrap(),
            "{\"i\":7}\n{\"i\":0}\n"
        );
    }

    /// #862 L-156: pretty records span lines, so a torn one is cut back to
    /// the end of the last whole record.
    #[tokio::test]
    async fn appending_to_pretty_output_cuts_a_torn_multi_line_record() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("p.jsonl"),
            "{\n  \"i\": 7\n}\n{\n  \"i\": 8,\n  \"o\": [\n",
        )
        .unwrap();
        let mut s = jsonl();
        s.if_exists = IfExists::Append;
        s.json_lines.pretty = true;
        let w = local(dir.path(), "p.jsonl", s);
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("p.jsonl")).unwrap(),
            "{\n  \"i\": 7\n}\n{\n  \"i\": 0\n}\n"
        );
    }

    #[tokio::test]
    async fn plain_append_tail_is_classified_before_publication() {
        let compact = (FileFormat::JsonLines, false);
        let pretty = (FileFormat::JsonLines, true);
        let raw = (FileFormat::RawText, false);
        type AppendCase = (
            (FileFormat, bool),
            &'static [u8],
            Option<&'static [u8]>,
            &'static [u8],
        );
        let cases: &[AppendCase] = &[
            (compact, b"", Some(b""), b"42\n"),
            (compact, b"7\n42", Some(b"7\n42\n"), b"42\n"),
            (
                compact,
                b"{\"n\":1}\r\n{\"n\":2}\t ",
                Some(b"{\"n\":1}\r\n{\"n\":2}\t \n"),
                b"42\n",
            ),
            (compact, b"7\n{\"n\":", Some(b"7\n"), b"42\n"),
            (compact, b"7\n{\"n\":x", None, b"42\n"),
            (compact, b"7\n\"\\uG", None, b"42\n"),
            (compact, b"7\n\"\xff", None, b"42\n"),
            (compact, b"7\n{} []", None, b"42\n"),
            (
                pretty,
                b"7\r\n [\n  1,\n  2\n ]",
                Some(b"7\r\n [\n  1,\n  2\n ]\n"),
                b"42\n",
            ),
            (
                pretty,
                b"{\n  \"ok\": 1\n}\n  [\n",
                Some(b"{\n  \"ok\": 1\n}\n"),
                b"42\n",
            ),
            (pretty, b"{\n  \"ok\": 1\n}\n[\n  x\n", None, b"42\n"),
            (pretty, b"{} [", None, b"42\n"),
            (raw, b"first\r\nlast", Some(b"first\r\nlast\n"), b"42\n"),
            (raw, b"", Some(b""), b"42\n"),
        ];

        for &((format, pretty), stored, prefix, new) in cases {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("tail.jsonl");
            std::fs::write(&file, stored).unwrap();
            let mem = Arc::new(Mem::default());
            let key = "pre/tail.jsonl";
            mem.objects
                .lock()
                .unwrap()
                .insert(key.into(), stored.to_vec());
            let mut settings = WriteSettings::new(format, Compression::None);
            settings.if_exists = IfExists::Append;
            settings.json_lines.pretty = pretty;
            for writer in [
                local(dir.path(), "tail.jsonl", settings.clone()),
                remote(&mem, Some("tail.jsonl"), settings, 1),
            ] {
                writer.write_rows(&[json!(42)]).await.unwrap();
                let result = writer.flush().await;
                assert_eq!(result.is_ok(), prefix.is_some(), "{stored:?}: {result:?}");
                if let Err(error) = result {
                    assert!(error.to_string().contains("cannot append"), "{error}");
                    assert!(writer.flush().await.is_err());
                }
            }
            let expected = prefix.map_or_else(|| stored.to_vec(), |prefix| [prefix, new].concat());
            assert_eq!(std::fs::read(&file).unwrap(), expected, "{stored:?}");
            assert_eq!(mem.objects.lock().unwrap()[key], expected, "{stored:?}");
        }
    }

    #[test]
    fn oversized_pretty_record_is_refused_without_cutting_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("long.jsonl");
        let stored = format!("7\n\"{}", "a".repeat(8 * 1024 * 1024));
        std::fs::write(&file, &stored).unwrap();
        let error = crate::write::encode::prepare_plain_append(
            &file,
            "long.jsonl",
            FileFormat::JsonLines,
            true,
        )
        .unwrap_err();
        assert!(error.to_string().contains("8 MiB"), "{error}");
        assert_eq!(std::fs::read(&file).unwrap(), stored.as_bytes());
    }

    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn a_sealed_file_extended_in_place_verifies_and_recovers_a_crash_tail() {
        use crate::sealed_lines::{open, plaintext};
        let spec: faucet_core::EncryptionSpec =
            serde_json::from_value(json!({"key": "k"})).unwrap();
        let enc = faucet_core::CompiledEncryption::compile(&spec).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut s = jsonl();
        s.if_exists = IfExists::Append;
        s.encryption = Some(spec);
        let w = local(dir.path(), "s.jsonl", s.clone());
        for _ in 0..3 {
            w.write_rows(&rows(1)).await.unwrap();
            w.flush().await.unwrap();
        }
        drop(w);
        let out = dir.path().join("s.jsonl");
        assert!(open(&std::fs::read(&out).unwrap(), &enc).is_ok());
        let mut crashed = std::fs::read(&out).unwrap();
        crashed.extend_from_slice(b"RkNUAQIDtorn");
        std::fs::write(&out, &crashed).unwrap();
        let w = local(dir.path(), "s.jsonl", s);
        w.write_rows(&rows(1)).await.unwrap();
        w.flush().await.unwrap();
        let plain = plaintext(&std::fs::read(&out).unwrap(), &enc).unwrap();
        assert_eq!(String::from_utf8(plain).unwrap().lines().count(), 4);
    }

    #[cfg(feature = "file-format-csv")]
    #[tokio::test]
    async fn a_format_that_is_rewritten_still_continues() {
        let dir = tempfile::tempdir().unwrap();
        let w = local(
            dir.path(),
            "c.csv",
            WriteSettings::new(FileFormat::Csv, Compression::None),
        );
        for _ in 0..2 {
            w.write_rows(&rows(1)).await.unwrap();
            w.flush().await.unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(dir.path().join("c.csv")).unwrap(),
            "i\n0\n0\n"
        );
    }
}

#[cfg(feature = "file-format-csv")]
struct NoIdentity;

#[cfg(feature = "file-format-csv")]
#[faucet_core::async_trait]
impl crate::write::SinkIdentity for NoIdentity {
    fn connector_name(&self) -> &'static str {
        "test"
    }
    fn config_schema(&self) -> Value {
        json!({})
    }
    fn dataset_uri(&self) -> String {
        String::new()
    }
}

#[cfg(feature = "file-format-csv")]
#[test]
fn writer_sink_capabilities_agree_with_the_config_helper() {
    use crate::capabilities::{SinkShape, writer_sink_capabilities};
    use crate::write::WriterSink;
    use faucet_core::{CsvUnknownField, Sink};
    let dir = tempfile::tempdir().unwrap();
    let shape = SinkShape {
        path_field: "path",
        default_format: crate::FileFormatChoice::Auto,
        default_extension: None,
        arrow: true,
    };
    for (path, policy, wire) in [
        ("a.csv", CsvUnknownField::Warn, "warn"),
        ("b.csv", CsvUnknownField::Widen, "widen"),
        ("c.jsonl", CsvUnknownField::Warn, "warn"),
    ] {
        let format = FileFormat::from_path(path).unwrap();
        let mut s = WriteSettings::new(format, Compression::None);
        s.opts.csv.on_unknown_field = policy;
        let sink = WriterSink::new(local(dir.path(), path, s), NoIdentity);
        let config = json!({"path": path, "csv": {"on_unknown_field": wire}});
        assert_eq!(
            sink.capabilities(),
            writer_sink_capabilities(&config, shape),
            "{config}"
        );
    }
}

#[cfg(feature = "file-format-csv")]
#[test]
fn appending_to_a_headerless_csv_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.opts.csv.has_headers = false;
    s.if_exists = IfExists::Append;
    let full = dir.path().join("x.csv");
    let (_, t) =
        NameTemplate::from_path(full.to_str().unwrap(), s.format, s.codec, s.rolls_over()).unwrap();
    let e = s.validate_for(&t).unwrap_err().to_string();
    assert!(e.contains("without a header row"), "{e}");
    s.opts.csv.has_headers = true;
    assert!(s.validate_for(&t).is_ok());
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn neutralize_formulas_prefixes_headers_and_text_cells_of_the_streamed_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.opts.csv.neutralize_formulas = true;
    let w = local(dir.path(), "f.csv", s);
    w.write_rows(&[json!({"=name": "=1+1", "n": -5, "d": "-12.5", "t": "@x"})])
        .await
        .unwrap();
    w.flush().await.unwrap();
    let text = std::fs::read_to_string(dir.path().join("f.csv")).unwrap();
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    let row: Vec<&str> = lines.next().unwrap().split(',').collect();
    let cell = |name: &str| row[header.iter().position(|h| *h == name).unwrap()];
    assert!(header.contains(&"'=name"), "{header:?}");
    assert_eq!(cell("'=name"), "'=1+1");
    assert_eq!(cell("n"), "-5");
    assert_eq!(cell("d"), "-12.5");
    assert_eq!(cell("t"), "'@x");
}

#[cfg(all(feature = "file-format-csv", feature = "encryption"))]
#[tokio::test]
async fn an_encrypted_headerless_csv_keeps_its_column_order_after_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.opts.csv.has_headers = false;
    let spec: faucet_core::EncryptionSpec = serde_json::from_value(json!({"key": "k"})).unwrap();
    s.encryption = Some(spec.clone());
    let w = local(dir.path(), "e.csv", s);
    w.write_rows(&[json!({"b": 1})]).await.unwrap();
    w.flush().await.unwrap();
    w.write_rows(&[json!({"a": 2, "b": 3})]).await.unwrap();
    w.flush().await.unwrap();
    let sealed = std::fs::read(dir.path().join("e.csv")).unwrap();
    let plain = faucet_core::CompiledEncryption::compile(&spec)
        .unwrap()
        .decrypt(&sealed)
        .unwrap();
    // Row 1 is padded to the grown header; `b` stays the first column.
    assert_eq!(String::from_utf8(plain).unwrap(), "1,\n3,2\n");
}

/// Two overwrite runs of one remote output at once: each run's begin, writer
/// and commit instances share its run token and swap area, so neither begin
/// drops the other's files and each commit moves in only its own.
#[tokio::test]
async fn concurrent_remote_overwrite_runs_keep_their_own_files() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let mem = Arc::new(Mem::default());
    let tag = overwrite_remote(&mem).template().swap_dir_name();
    let run = |token: &str| {
        let w = overwrite_remote(&mem);
        w.join_overwrite_run(token).unwrap();
        w
    };
    let (a, b) = (new_overwrite_run_token(), new_overwrite_run_token());
    run(&a).begin_overwrite().await.unwrap();
    run(&b).begin_overwrite().await.unwrap();
    let wa = run(&a);
    wa.write_rows(&rows(2)).await.unwrap();
    wa.flush().await.unwrap();
    let wb = run(&b);
    wb.write_rows(&[json!({"b": 1})]).await.unwrap();
    wb.flush().await.unwrap();
    // The untokened status probe sees the live runs' areas.
    assert!(overwrite_remote(&mem).swap_area_exists().await.unwrap());
    run(&a).commit_overwrite().await.unwrap();
    let dest: Vec<String> = output_keys(&mem)
        .into_iter()
        .filter(|k| !k.contains(&tag))
        .collect();
    assert_eq!(dest, ["pre/d/part-00001.jsonl", "pre/d/part-00002.jsonl"]);
    run(&b).commit_overwrite().await.unwrap();
    assert_eq!(output_keys(&mem), ["pre/d/part-00001.jsonl"]);
    assert_eq!(
        mem.objects.lock().unwrap()["pre/d/part-00001.jsonl"],
        b"{\"b\":1}\n".to_vec()
    );
    assert!(!overwrite_remote(&mem).swap_area_exists().await.unwrap());
    let w = overwrite_remote(&mem);
    w.join_overwrite_run(&a).unwrap();
    assert!(w.join_overwrite_run(&b).is_err());
    assert!(w.join_overwrite_run("../x").is_err());
}

#[tokio::test]
async fn tokened_begin_and_abort_preserve_other_runs_uncommitted_staging() {
    let mem = Arc::new(Mem::default());
    let untokened = overwrite_remote(&mem);
    untokened.begin_overwrite().await.unwrap();
    untokened
        .write_rows(&[json!({"run": "untokened"})])
        .await
        .unwrap();
    untokened.flush().await.unwrap();

    let old = overwrite_remote(&mem);
    old.join_overwrite_run("10000000aaaaaa").unwrap();
    old.begin_overwrite().await.unwrap();
    old.write_rows(&[json!({"run": "older-token"})])
        .await
        .unwrap();
    old.flush().await.unwrap();

    let fresh = overwrite_remote(&mem);
    fresh
        .join_overwrite_run(&faucet_core::idempotency::new_overwrite_run_token())
        .unwrap();
    fresh.begin_overwrite().await.unwrap();
    fresh
        .write_rows(&[json!({"run": "cancelled"})])
        .await
        .unwrap();
    fresh.flush().await.unwrap();
    fresh.abort_overwrite().await.unwrap();
    assert!(untokened.swap_area_exists().await.unwrap());
    assert!(old.swap_area_exists().await.unwrap());
    assert!(!fresh.swap_area_exists().await.unwrap());

    untokened.commit_overwrite().await.unwrap();
    assert_eq!(
        mem.text("pre/d/part-00001.jsonl"),
        "{\"run\":\"untokened\"}\n"
    );
    old.commit_overwrite().await.unwrap();
    assert_eq!(
        mem.text("pre/d/part-00001.jsonl"),
        "{\"run\":\"older-token\"}\n"
    );
    assert_eq!(output_keys(&mem), ["pre/d/part-00001.jsonl"]);
}

/// A tokened begin can recover a legacy manifest whose staging is intact.
#[tokio::test]
async fn a_tokened_begin_finishes_other_runs_interrupted_moves() {
    use faucet_core::idempotency::new_overwrite_run_token;
    for crashed in [Some(new_overwrite_run_token()), None] {
        let mem = Arc::new(Mem::default());
        let tag = overwrite_remote(&mem).template().swap_dir_name();
        let area = match &crashed {
            Some(t) => format!("pre/d/{tag}.run-{t}"),
            None => format!("pre/d/{tag}"),
        };
        {
            let mut o = mem.objects.lock().unwrap();
            o.insert(format!("{area}/part-00001.jsonl"), b"new1\n".to_vec());
            o.insert(format!("{area}/part-00002.jsonl"), b"new2\n".to_vec());
            let marker = if crashed.is_some() {
                "#faucet-commit 25 0\npart-00001.jsonl\npart-00002.jsonl"
            } else {
                "part-00001.jsonl\npart-00002.jsonl"
            };
            o.insert(
                format!("{area}/{COMMIT_MARKER}"),
                marker.as_bytes().to_vec(),
            );
            o.insert("pre/d/part-00001.jsonl".into(), b"old1\n".to_vec());
            o.insert("pre/d/part-00002.jsonl".into(), b"old2\n".to_vec());
            o.insert("pre/d/part-00003.jsonl".into(), b"old3\n".to_vec());
        }
        let w = overwrite_remote(&mem);
        w.join_overwrite_run(&new_overwrite_run_token()).unwrap();
        w.begin_overwrite().await.unwrap();
        let keys = mem.keys();
        assert!(
            !keys.iter().any(|k| k.starts_with(&format!("{area}/"))),
            "{keys:?}"
        );
        let o = mem.objects.lock().unwrap();
        assert_eq!(o["pre/d/part-00001.jsonl"], b"new1\n".to_vec());
        assert_eq!(o["pre/d/part-00002.jsonl"], b"new2\n".to_vec());
        assert!(!o.contains_key("pre/d/part-00003.jsonl"), "{crashed:?}");
    }
}

/// The same race against a local directory.
#[tokio::test]
async fn concurrent_local_overwrite_runs_keep_their_own_files() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let dir = tempfile::tempdir().unwrap();
    let mut s = jsonl();
    s.write_mode = FileWriteMode::Overwrite;
    let open = || local(dir.path(), "out/data.jsonl", s.clone());
    let tag = open().template().swap_dir_name();
    let out = dir.path().join("out");
    for area in [tag.clone(), format!("{tag}.run-10000000aaaaaa")] {
        std::fs::create_dir_all(out.join(&area)).unwrap();
        std::fs::write(out.join(&area).join("data.jsonl"), "stale\n").unwrap();
    }
    let run = |token: &str| {
        let w = open();
        w.join_overwrite_run(token).unwrap();
        w
    };
    let (a, b) = (new_overwrite_run_token(), new_overwrite_run_token());
    run(&a).begin_overwrite().await.unwrap();
    run(&b).begin_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join(&tag).join("data.jsonl")).unwrap(),
        "stale\n"
    );
    assert_eq!(
        std::fs::read_to_string(
            out.join(format!("{tag}.run-10000000aaaaaa"))
                .join("data.jsonl")
        )
        .unwrap(),
        "stale\n"
    );
    let wa = run(&a);
    wa.write_rows(&[json!({"a": 1})]).await.unwrap();
    wa.flush().await.unwrap();
    let wb = run(&b);
    wb.write_rows(&[json!({"b": 1})]).await.unwrap();
    wb.flush().await.unwrap();
    assert!(open().swap_area_exists().await.unwrap());
    run(&a).commit_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("data.jsonl")).unwrap(),
        "{\"a\":1}\n"
    );
    assert!(out.join(format!("{tag}.run-{b}")).exists());
    run(&b).commit_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("data.jsonl")).unwrap(),
        "{\"b\":1}\n"
    );
    assert_eq!(
        visible(&out),
        [
            tag.clone(),
            format!("{tag}.run-10000000aaaaaa"),
            "data.jsonl".into()
        ]
    );
    assert!(!run(&a).swap_area_exists().await.unwrap());
    assert!(!run(&b).swap_area_exists().await.unwrap());
    assert!(open().swap_area_exists().await.unwrap());
}

fn marker_text(seq: u128, age_secs: u64, names: &[&str]) -> String {
    let written = unix_secs() - age_secs;
    format!("{COMMIT_HEADER}{seq} {written}\n{}", names.join("\n"))
}

fn overwrite_local(dir: &Path) -> impl Fn(Option<&str>) -> FileWriter + '_ {
    move |token| {
        let mut s = per_flush();
        s.write_mode = FileWriteMode::Overwrite;
        let w = local(dir, "out/data-{part}.jsonl", s);
        if let Some(t) = token {
            w.join_overwrite_run(t).unwrap();
        }
        w
    }
}

/// Run A crashed half-way through its commit; run C committed after it. A
/// later begin must not move A's older files over C's output once A's owner
/// is gone: the commit ledger orders the two, and A's area is dropped.
#[tokio::test]
async fn a_begin_never_replays_an_older_crashed_commit_over_a_newer_one() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let dir = tempfile::tempdir().unwrap();
    let open = overwrite_local(dir.path());
    let out = dir.path().join("out");
    let (a, c, d) = (
        new_overwrite_run_token(),
        new_overwrite_run_token(),
        new_overwrite_run_token(),
    );
    open(Some(&a)).begin_overwrite().await.unwrap();
    open(Some(&c)).begin_overwrite().await.unwrap();
    let wa = open(Some(&a));
    wa.write_rows(&[json!({"run": "a"})]).await.unwrap();
    wa.flush().await.unwrap();
    let wc = open(Some(&c));
    wc.write_rows(&[json!({"run": "c"})]).await.unwrap();
    wc.flush().await.unwrap();
    // A wrote its marker and stopped before moving anything.
    let tag = open(None).template().swap_dir_name();
    let a_area = out.join(format!("{tag}.run-{a}"));
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::fs::write(
        a_area.join(COMMIT_MARKER),
        marker_text(now_ns, 0, &["data-00001.jsonl"]),
    )
    .unwrap();
    open(Some(&c)).commit_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("data-00001.jsonl")).unwrap(),
        "{\"run\":\"c\"}\n"
    );
    // A's owner is gone now.
    std::fs::write(
        a_area.join(COMMIT_MARKER),
        marker_text(now_ns, 2 * COMMIT_LEASE.as_secs(), &["data-00001.jsonl"]),
    )
    .unwrap();
    open(Some(&d)).begin_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("data-00001.jsonl")).unwrap(),
        "{\"run\":\"c\"}\n",
        "the older crashed commit replaced the newer one"
    );
    assert!(!a_area.exists(), "the superseded area is dropped");

    // A's own retry of its commit is refused, not replayed.
    let a2 = new_overwrite_run_token();
    open(Some(&a2)).begin_overwrite().await.unwrap();
    let w = open(Some(&a2));
    w.write_rows(&[json!({"run": "a2"})]).await.unwrap();
    w.flush().await.unwrap();
    let a2_area = out.join(format!("{tag}.run-{a2}"));
    std::fs::write(
        a2_area.join(COMMIT_MARKER),
        marker_text(1, 0, &["data-00001.jsonl"]),
    )
    .unwrap();
    let err = open(Some(&a2)).commit_overwrite().await.unwrap_err();
    assert!(err.to_string().contains("later overwrite"), "{err}");
    assert!(!a2_area.join(COMMIT_MARKER).exists());
    assert_eq!(
        std::fs::read_to_string(out.join("data-00001.jsonl")).unwrap(),
        "{\"run\":\"c\"}\n"
    );
}

/// Of two crashed commits whose owners are gone, only the newer is finished;
/// a commit whose owner is still inside its lease is left to its owner.
#[tokio::test]
async fn a_begin_finishes_only_the_newest_gone_commit_and_never_a_live_one() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let dir = tempfile::tempdir().unwrap();
    let open = overwrite_local(dir.path());
    let out = dir.path().join("out");
    let tag = open(None).template().swap_dir_name();
    let stage = |token: &str, body: &str, seq: u128, age: u64| {
        let area = out.join(format!("{tag}.run-{token}"));
        std::fs::create_dir_all(&area).unwrap();
        std::fs::write(area.join("data-00001.jsonl"), body).unwrap();
        std::fs::write(
            area.join(COMMIT_MARKER),
            marker_text(seq, age, &["data-00001.jsonl"]),
        )
        .unwrap();
        area
    };
    let old = 2 * COMMIT_LEASE.as_secs();
    let (x, y) = (new_overwrite_run_token(), new_overwrite_run_token());
    let ax = stage(&x, "x\n", 10, old);
    let ay = stage(&y, "y\n", 20, old);
    open(Some(&new_overwrite_run_token()))
        .begin_overwrite()
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("data-00001.jsonl")).unwrap(),
        "y\n"
    );
    assert!(!ax.exists() && !ay.exists());

    // A live commit (inside its lease) is not taken over.
    let z = new_overwrite_run_token();
    let az = stage(&z, "z\n", u128::MAX / 2, 0);
    open(Some(&new_overwrite_run_token()))
        .begin_overwrite()
        .await
        .unwrap();
    assert!(az.join(COMMIT_MARKER).exists() && az.join("data-00001.jsonl").exists());
    assert_eq!(
        std::fs::read_to_string(out.join("data-00001.jsonl")).unwrap(),
        "y\n"
    );
    // Its owner then finishes it without error.
    open(Some(&z)).commit_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("data-00001.jsonl")).unwrap(),
        "z\n"
    );
    assert!(!az.exists());
}

#[test]
fn overwrite_metadata_decodes_only_supported_complete_records() {
    let m = CommitMarker {
        seq: 42,
        written: Some(7),
        names: vec!["line\nbreak".into(), "tab\tname".into()],
        replaced: Some(vec!["tab\tname".into()]),
    };
    let text = m.render(Some("67000000abcdef"), "part-{part}").unwrap();
    assert_eq!(
        CommitMarker::parse(&text, Some("67000000abcdef"), "part-{part}").unwrap(),
        m
    );
    assert!(CommitMarker::parse(&text, None, "part-{part}").is_err());
    assert!(CommitMarker::parse(&text, Some("67000000abcdef"), "other").is_err());
    assert!(CommitMarker::parse(text.trim_end(), Some("67000000abcdef"), "part-{part}").is_err());
    assert!(
        CommitMarker::parse(
            &text.replace("\"count\":2", "\"count\":3"),
            Some("67000000abcdef"),
            "part-{part}"
        )
        .is_err()
    );
    for malformed in [
        "",
        "a\n\nb",
        "#faucet-commit",
        "#faucet-commit x y\nc",
        "#faucet-commit 1 2 3\nc",
        "#faucet-commit-v2\na",
        "#faucet-commit-v1\n{}\n",
    ] {
        assert!(
            CommitMarker::parse(malformed, None, "part-{part}").is_err(),
            "{malformed:?}"
        );
    }
    let legacy = CommitMarker::parse("a\nb", None, "part-{part}").unwrap();
    assert_eq!((legacy.seq, legacy.written), (0, None));
    assert_eq!(legacy.names, ["a", "b"]);
    // The previous release rendered a zero-file overwrite as a bare header.
    let empty = CommitMarker::parse("#faucet-commit 1 2\n", None, "part-{part}").unwrap();
    assert_eq!((empty.seq, empty.written), (1, Some(2)));
    assert!(empty.names.is_empty());
    assert!(!legacy.owner_alive(100));
    assert!(
        !CommitMarker::parse("#faucet-commit 1 0\na", None, "part-{part}")
            .unwrap()
            .owner_alive(1)
    );
    assert!(m.owner_alive(7 + COMMIT_LEASE.as_secs() - 1));
    assert!(!m.owner_alive(7 + COMMIT_LEASE.as_secs()));
    assert!(m.owner_alive(1));
    for malformed in ["", "+31", "-31", "031", " 31", "31\n", "31 32"] {
        assert!(parse_ledger(malformed).is_err(), "{malformed:?}");
    }
    assert_eq!(parse_ledger("0").unwrap(), 0);
    assert_eq!(parse_ledger(&u128::MAX.to_string()).unwrap(), u128::MAX);
}

#[tokio::test]
async fn invalid_recovery_census_blocks_all_file_mutations() {
    let own = "67000000abcdef";
    let peer = "67000000fedcba";
    let pending = "#faucet-commit 10 0\npart-00001.jsonl";
    let exhausted = u128::MAX.to_string();
    for (own_marker, peer_marker, ledger, extra, diagnostic) in [
        (
            Some(pending),
            Some("#faucet-commit junk\npart-00001.jsonl"),
            None,
            None,
            "invalid commit marker",
        ),
        (
            Some(pending),
            Some(pending),
            None,
            None,
            "conflicting commit sequence",
        ),
        // A ledger at the marker's sequence with no receipt is the previous
        // release's finished commit, adopted rather than refused
        // (`a_ledger_at_the_marker_sequence_without_a_receipt_is_a_finished_commit`).
        (None, None, Some("junk"), None, "invalid commit ledger"),
        (
            None,
            None,
            Some(exhausted.as_str()),
            None,
            "commit sequence exhausted",
        ),
        (
            Some(pending),
            Some("#faucet-commit 5 0\npart-00001.jsonl"),
            None,
            Some("part-00002.jsonl"),
            "does not match",
        ),
        (
            Some(pending),
            Some("#faucet-commit 5 0\npart-00001.jsonl\npart-00001.jsonl"),
            None,
            None,
            "invalid or duplicate",
        ),
        (
            Some(pending),
            Some("#faucet-commit 5 0\nother.jsonl"),
            None,
            None,
            "invalid or duplicate",
        ),
        // A nested object in a swap area is an operator's stray object, not
        // staged output: it is ignored, never a block
        // (`remote::tests::a_nested_object_in_the_swap_area_is_not_staged_output`).
    ] {
        let mem = Arc::new(Mem::default());
        let w = overwrite_remote(&mem);
        w.join_overwrite_run(own).unwrap();
        let t = w.template();
        let base = "pre/d";
        {
            let mut objects = mem.objects.lock().unwrap();
            objects.insert(format!("{base}/part-00002.jsonl"), b"old2".to_vec());
            for (run, marker) in [(own, own_marker), (peer, peer_marker)] {
                let area = t.swap_run_dir_name(Some(run));
                objects.insert(
                    format!("{base}/{area}/part-00001.jsonl"),
                    b"staged".to_vec(),
                );
                objects.insert(format!("{base}/{area}/{SWAP_MARKER}"), Vec::new());
                if let Some(marker) = marker {
                    objects.insert(
                        format!("{base}/{area}/{COMMIT_MARKER}"),
                        marker.as_bytes().to_vec(),
                    );
                }
                if run == peer
                    && let Some(extra) = extra
                {
                    objects.insert(format!("{base}/{area}/{extra}"), b"extra".to_vec());
                }
            }
            if let Some(ledger) = ledger {
                objects.insert(
                    format!("{base}/{}/last", t.commit_ledger_dir_name()),
                    ledger.as_bytes().to_vec(),
                );
            }
        }
        let before = recovery_evidence(&mem);
        let err = w.commit_overwrite().await.unwrap_err();
        assert!(
            matches!(err, FaucetError::Sink(e) if e.contains(diagnostic)),
            "{diagnostic}"
        );
        assert_eq!(recovery_evidence(&mem), before, "{diagnostic}");
    }
}

#[tokio::test]
async fn overwrite_receipt_recovers_interrupted_cleanup() {
    for recover_by_peer in [false, true] {
        let mem = Arc::new(Mem::default());
        let run = |token: &str| {
            let writer = overwrite_remote(&mem);
            writer.join_overwrite_run(token).unwrap();
            writer
        };
        let token = "67000000abcdef";
        let next_token = "67000000fedcba";
        let writer = run(token);
        let template = writer.template();
        let area = format!("pre/d/{}", template.swap_run_dir_name(Some(token)));
        let marker = format!("{area}/{COMMIT_MARKER}");
        let ledger_dir = template.commit_ledger_dir_name();
        let ledger = format!("pre/d/{ledger_dir}/last");
        let receipt_key = format!("pre/d/{ledger_dir}/{COMPLETION_RECEIPT}");
        writer.begin_overwrite().await.unwrap();
        writer.write_rows(&rows(1)).await.unwrap();
        writer.flush().await.unwrap();

        *mem.fail_delete_key.lock().unwrap() = Some(marker.clone());
        let err = run(token).commit_overwrite().await.unwrap_err();
        assert!(matches!(err, FaucetError::Sink(e) if e.contains("delete")));
        let receipt = CommitReceipt::parse(&mem.text(&receipt_key), template).unwrap();
        assert_eq!(parse_ledger(&mem.text(&ledger)).unwrap(), receipt.seq);
        assert_eq!(receipt.run, token);
        assert_eq!(receipt.names, ["part-00001.jsonl"]);
        assert!(mem.keys().contains(&marker));
        assert!(!mem.keys().contains(&format!("{area}/{SWAP_MARKER}")));

        let before = recovery_evidence(&mem);
        assert_eq!(before["pre/d/part-00001.jsonl"], b"{\"i\":0}\n");
        let next = run(next_token);
        let err = next.begin_overwrite().await.unwrap_err();
        assert!(matches!(err, FaucetError::Sink(e) if e.contains("delete")));
        assert_eq!(recovery_evidence(&mem), before);
        *mem.fail_delete_key.lock().unwrap() = None;

        if recover_by_peer {
            next.begin_overwrite().await.unwrap();
        }
        run(token).commit_overwrite().await.unwrap();
        run(token).commit_overwrite().await.unwrap();
        let err = run(token).begin_overwrite().await.unwrap_err();
        assert!(matches!(err, FaucetError::Sink(e) if e.contains("already completed")));
        assert!(!mem.keys().contains(&marker));
        assert_eq!(mem.renames.load(SeqCst), 1);
        assert_eq!(mem.text("pre/d/part-00001.jsonl"), "{\"i\":0}\n");
        assert_eq!(mem.text(&ledger).as_bytes(), before[&ledger]);

        if !recover_by_peer {
            next.begin_overwrite().await.unwrap();
        }
        next.write_rows(&[json!({"next": true})]).await.unwrap();
        next.flush().await.unwrap();
        next.commit_overwrite().await.unwrap();
        assert_eq!(mem.text("pre/d/part-00001.jsonl"), "{\"next\":true}\n");
        assert!(parse_ledger(&mem.text(&ledger)).unwrap() > receipt.seq);
        assert!(run(token).commit_overwrite().await.is_err());
    }
}

#[tokio::test]
async fn overwrite_receipt_is_confirmed_before_peer_cleanup() {
    let mem = Arc::new(Mem::default());
    let first = overwrite_remote(&mem);
    let peer = overwrite_remote(&mem);
    peer.join_overwrite_run("67000000fedcba").unwrap();
    let template = first.template();
    let area = format!("pre/d/{}", template.swap_dir_name());
    let swap = format!("{area}/{SWAP_MARKER}");
    let marker = format!("{area}/{COMMIT_MARKER}");
    let ledger_dir = template.commit_ledger_dir_name();
    let ledger = format!("pre/d/{ledger_dir}/last");
    let receipt = format!("pre/d/{ledger_dir}/{COMPLETION_RECEIPT}");

    first.begin_overwrite().await.unwrap();
    first.write_rows(&rows(1)).await.unwrap();
    first.flush().await.unwrap();
    *mem.fail_after_upload_key.lock().unwrap() = Some(receipt.clone());
    let err = first.commit_overwrite().await.unwrap_err();
    assert!(matches!(err, FaucetError::Sink(e) if e.contains("not acknowledged")));
    let before = recovery_evidence(&mem);
    assert!(before.contains_key(&receipt));
    assert!(before.contains_key(&marker));
    assert!(before.contains_key(&swap));
    assert!(!before.contains_key(&ledger));
    assert!(peer.begin_overwrite().await.is_err());
    assert_eq!(recovery_evidence(&mem), before);

    *mem.fail_after_upload_key.lock().unwrap() = None;
    *mem.fail_delete_key.lock().unwrap() = Some(marker.clone());
    assert!(peer.begin_overwrite().await.is_err());
    let after = recovery_evidence(&mem);
    assert!(after.contains_key(&ledger));
    assert!(after.contains_key(&marker));
    assert!(!after.contains_key(&swap));
    assert_eq!(after[&receipt], before[&receipt]);

    *mem.fail_delete_key.lock().unwrap() = None;
    peer.begin_overwrite().await.unwrap();
    assert!(!mem.keys().contains(&marker));
    assert!(first.commit_overwrite().await.is_err());
    assert_eq!(mem.renames.load(SeqCst), 1);
    assert_eq!(mem.text("pre/d/part-00001.jsonl"), "{\"i\":0}\n");
}

#[tokio::test]
async fn overwrite_receipt_ahead_of_numeric_ledger_is_reconciled_before_next_commit() {
    let mem = Arc::new(Mem::default());
    let open = |token: &str| {
        let writer = overwrite_remote(&mem);
        writer.join_overwrite_run(token).unwrap();
        writer
    };
    let first = open("67000000abcdef");
    let next = open("67000000fedcba");
    let ledger_dir = first.template().commit_ledger_dir_name();
    let ledger = format!("pre/d/{ledger_dir}/last");
    let receipt_key = format!("pre/d/{ledger_dir}/{COMPLETION_RECEIPT}");
    let marker = format!(
        "pre/d/{}/{COMMIT_MARKER}",
        first.template().swap_run_dir_name(Some("67000000abcdef"))
    );
    first.begin_overwrite().await.unwrap();
    next.begin_overwrite().await.unwrap();
    first.write_rows(&rows(1)).await.unwrap();
    first.flush().await.unwrap();
    next.write_rows(&[json!({"next": true})]).await.unwrap();
    next.flush().await.unwrap();
    mem.objects
        .lock()
        .unwrap()
        .insert(ledger.clone(), b"10".to_vec());
    *mem.fail_key.lock().unwrap() = Some(ledger.clone());
    assert!(first.commit_overwrite().await.is_err());
    assert_eq!(mem.text(&ledger), "10");
    let receipt = CommitReceipt::parse(&mem.text(&receipt_key), first.template()).unwrap();
    assert!(receipt.seq > 10);
    assert!(mem.keys().contains(&marker));
    assert_eq!(mem.text("pre/d/part-00001.jsonl"), "{\"i\":0}\n");

    *mem.fail_key.lock().unwrap() = None;
    next.commit_overwrite().await.unwrap();
    assert!(!mem.keys().contains(&marker));
    assert_eq!(mem.renames.load(SeqCst), 2);
    assert_eq!(mem.text("pre/d/part-00001.jsonl"), "{\"next\":true}\n");
    assert!(parse_ledger(&mem.text(&ledger)).unwrap() > receipt.seq);

    mem.objects
        .lock()
        .unwrap()
        .insert(receipt_key, serde_json::to_vec(&receipt).unwrap());
    assert!(first.commit_overwrite().await.is_err());
    first.begin_overwrite().await.unwrap();
    assert_eq!(mem.text("pre/d/part-00001.jsonl"), "{\"next\":true}\n");
}

#[tokio::test]
async fn overwrite_recovery_accepts_explicit_empty_and_escaped_names() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = jsonl();
    settings.write_mode = FileWriteMode::Overwrite;
    let name = "data\nline.jsonl";
    let open = || local(dir.path(), name, settings.clone());
    let area = dir.path().join(open().template().swap_dir_name());
    std::fs::create_dir(&area).unwrap();
    std::fs::write(dir.path().join(name), "old").unwrap();
    let mut marker = CommitMarker {
        seq: 12,
        written: Some(0),
        names: vec![name.into()],
        // An older file of that name was in place when the commit began, and
        // nothing records that the commit moved it.
        replaced: Some(vec![name.into()]),
    };
    let manifest = marker.render(None, name).unwrap();
    std::fs::write(area.join(COMMIT_MARKER), &manifest).unwrap();
    let err = open().begin_overwrite().await.unwrap_err();
    assert!(
        matches!(&err, FaucetError::Sink(e) if e.contains("cannot be shown")),
        "{err}"
    );
    assert_eq!(
        std::fs::read_to_string(area.join(COMMIT_MARKER)).unwrap(),
        manifest
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join(name)).unwrap(),
        "old"
    );

    std::fs::write(area.join(name), "new").unwrap();
    open().begin_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join(name)).unwrap(),
        "new"
    );
    assert!(!area.join(COMMIT_MARKER).exists());
    marker.seq += 1;
    marker.names.clear();
    std::fs::write(area.join(COMMIT_MARKER), marker.render(None, name).unwrap()).unwrap();
    open().commit_overwrite().await.unwrap();
    assert!(!dir.path().join(name).exists());
    assert!(!area.exists());
}

#[tokio::test]
async fn unreadable_peer_marker_blocks_own_recovery() {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem);
    let own = w.template().swap_dir_name();
    let peer = w.template().swap_run_dir_name(Some("67000000abcdef"));
    let peer_marker = format!("pre/d/{peer}/{COMMIT_MARKER}");
    {
        let mut objects = mem.objects.lock().unwrap();
        objects.insert(
            format!("pre/d/{own}/{COMMIT_MARKER}"),
            b"part-00001.jsonl".to_vec(),
        );
        objects.insert(format!("pre/d/{own}/part-00001.jsonl"), b"new".to_vec());
        objects.insert(peer_marker.clone(), b"part-00001.jsonl".to_vec());
    }
    *mem.fail_download_key.lock().unwrap() = Some(peer_marker);
    let before = recovery_evidence(&mem);
    let err = w.begin_overwrite().await.unwrap_err();
    assert!(matches!(err, FaucetError::Sink(e) if e.contains("download refused")));
    assert_eq!(recovery_evidence(&mem), before);
}

#[tokio::test]
async fn damaged_local_discovery_preserves_own_recovery_files() {
    let dir = tempfile::tempdir().unwrap();
    let open = overwrite_local(dir.path());
    let w = open(None);
    let out = dir.path().join("out");
    let own = out.join(w.template().swap_run_dir_name(None));
    let peer = out.join(w.template().swap_run_dir_name(Some("67000000abcdef")));
    let side = out.join(w.template().commit_ledger_dir_name());
    std::fs::create_dir_all(&own).unwrap();
    std::fs::create_dir(&side).unwrap();
    std::fs::write(own.join(COMMIT_MARKER), "data-00001.jsonl").unwrap();
    std::fs::write(own.join("data-00001.jsonl"), "staged").unwrap();
    std::fs::write(out.join("data-00001.jsonl"), "live").unwrap();
    std::fs::write(&peer, "not a directory").unwrap();
    let err = w.begin_overwrite().await.unwrap_err();
    assert!(matches!(err, FaucetError::Sink(e) if e.contains("invalid overwrite swap area")));
    std::fs::remove_file(peer).unwrap();
    std::fs::create_dir(side.join("last")).unwrap();
    let err = w.begin_overwrite().await.unwrap_err();
    assert!(matches!(err, FaucetError::Sink(e) if e.contains("overwrite commit ledger")));
    assert_eq!(
        std::fs::read_to_string(own.join(COMMIT_MARKER)).unwrap(),
        "data-00001.jsonl"
    );
    assert_eq!(
        std::fs::read_to_string(own.join("data-00001.jsonl")).unwrap(),
        "staged"
    );
    assert_eq!(
        std::fs::read_to_string(out.join("data-00001.jsonl")).unwrap(),
        "live"
    );
}

/// The same ordering on a remote store: the ledger lives beside the swap
/// areas and a later begin drops the older crashed commit.
#[tokio::test]
async fn a_remote_begin_never_replays_an_older_crashed_commit() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let mem = Arc::new(Mem::default());
    let tag = overwrite_remote(&mem).template().swap_dir_name();
    let run = |token: &str| {
        let w = overwrite_remote(&mem);
        w.join_overwrite_run(token).unwrap();
        w
    };
    let (a, c) = (new_overwrite_run_token(), new_overwrite_run_token());
    run(&c).begin_overwrite().await.unwrap();
    let wc = run(&c);
    wc.write_rows(&[json!({"run": "c"})]).await.unwrap();
    wc.flush().await.unwrap();
    let a_area = format!("pre/d/{tag}.run-{a}");
    mem.objects.lock().unwrap().insert(
        format!("{a_area}/part-00001.jsonl"),
        b"{\"run\":\"a\"}\n".to_vec(),
    );
    let marker = |age| marker_text(5, age, &["part-00001.jsonl"]).into_bytes();
    mem.objects
        .lock()
        .unwrap()
        .insert(format!("{a_area}/{COMMIT_MARKER}"), marker(0));
    run(&c).commit_overwrite().await.unwrap();
    let ledger = format!("pre/d/{tag}.commits/last");
    assert!(mem.keys().contains(&ledger), "{:?}", mem.keys());
    mem.objects.lock().unwrap().insert(
        format!("{a_area}/{COMMIT_MARKER}"),
        marker(2 * COMMIT_LEASE.as_secs()),
    );
    run(&new_overwrite_run_token())
        .begin_overwrite()
        .await
        .unwrap();
    let o = mem.objects.lock().unwrap();
    assert_eq!(o["pre/d/part-00001.jsonl"], b"{\"run\":\"c\"}\n".to_vec());
    assert!(!o.keys().any(|k| k.starts_with(&format!("{a_area}/"))));
}

/// Two overwrite runs committing one output at once end with exactly one
/// run's files, and the commit ledger never goes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_remote_overwrite_commits_never_blend() {
    use faucet_core::idempotency::new_overwrite_run_token;
    for _ in 0..5 {
        let mem = Arc::new(Mem::default());
        mem.delay_ms.store(5, SeqCst);
        let staged = |token: String, n: usize, tag: &'static str| {
            let mem = mem.clone();
            async move {
                let w = overwrite_remote(&mem);
                w.join_overwrite_run(&token).unwrap();
                w.begin_overwrite().await.unwrap();
                let rows: Vec<Value> = (0..n).map(|i| json!({ tag: i })).collect();
                w.write_rows(&rows).await.unwrap();
                w.flush().await.unwrap();
                w
            }
        };
        let a = staged(new_overwrite_run_token(), 3, "a").await;
        let b = staged(new_overwrite_run_token(), 2, "b").await;
        let ta = tokio::spawn(async move { a.commit_overwrite().await });
        let tb = tokio::spawn(async move { b.commit_overwrite().await });
        ta.await.unwrap().unwrap();
        tb.await.unwrap().unwrap();
        let dest: Vec<String> = output_keys(&mem)
            .into_iter()
            .filter(|k| !k.contains(".faucet-overwrite-"))
            .collect();
        let bodies: Vec<String> = dest.iter().map(|k| mem.text(k)).collect();
        let from_a = bodies.iter().filter(|b| b.contains("\"a\"")).count();
        let from_b = bodies.iter().filter(|b| b.contains("\"b\"")).count();
        assert!(
            (from_a, from_b) == (3, 0) || (from_a, from_b) == (0, 2),
            "never a blend: {dest:?} {bodies:?}"
        );
        let locks: Vec<String> = mem
            .keys()
            .into_iter()
            .filter(|k| k.contains(".commits/lock-"))
            .collect();
        assert_eq!(locks.len(), 1, "older lock epochs are deleted: {locks:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_local_overwrite_commits_never_blend() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let dir = tempfile::tempdir().unwrap();
    let mut s = jsonl();
    s.write_mode = FileWriteMode::Overwrite;
    s.max_records_per_file = Some(1);
    let path = dir.path().to_path_buf();
    let staged = |n: usize, tag: &'static str| {
        let (path, s) = (path.clone(), s.clone());
        async move {
            let w = local(&path, "o-{part}.jsonl", s);
            w.join_overwrite_run(&new_overwrite_run_token()).unwrap();
            w.begin_overwrite().await.unwrap();
            let rows: Vec<Value> = (0..n).map(|i| json!({ tag: i })).collect();
            w.write_rows(&rows).await.unwrap();
            w.flush().await.unwrap();
            w
        }
    };
    let a = staged(3, "a").await;
    let b = staged(2, "b").await;
    let ta = tokio::spawn(async move { a.commit_overwrite().await });
    let tb = tokio::spawn(async move { b.commit_overwrite().await });
    ta.await.unwrap().unwrap();
    tb.await.unwrap().unwrap();
    let names = visible(dir.path());
    let bodies: Vec<String> = names
        .iter()
        .map(|n| std::fs::read_to_string(dir.path().join(n)).unwrap())
        .collect();
    let a_set = names.len() == 3 && bodies.iter().all(|b| b.contains("\"a\""));
    let b_set = names.len() == 2 && bodies.iter().all(|b| b.contains("\"b\""));
    assert!(a_set || b_set, "never a blend: {names:?} {bodies:?}");
}

#[tokio::test]
async fn a_commit_that_loses_its_lock_stops_and_keeps_its_marker() {
    let mem = Arc::new(Mem::default());
    let w = overwrite_remote(&mem).with_lock_timings(crate::write::lock::timings());
    w.begin_overwrite().await.unwrap();
    w.write_rows(&rows(20)).await.unwrap();
    w.flush().await.unwrap();
    mem.delay_ms.store(60, SeqCst);
    mem.fail_side_writes.store(true, SeqCst);
    let e = w.commit_overwrite().await.unwrap_err().to_string();
    assert!(e.contains("lost its hold"), "{e}");
    mem.delay_ms.store(0, SeqCst);
    mem.fail_side_writes.store(false, SeqCst);
    let w = w.with_lock_timings(crate::write::LockTimings {
        lease: std::time::Duration::from_secs(1),
        ..crate::write::lock::timings()
    });
    let tag = w.template().swap_dir_name();
    assert!(
        mem.keys()
            .iter()
            .any(|k| k.ends_with(&format!("{tag}/{COMMIT_MARKER}"))),
        "the marker is kept for recovery"
    );
    w.commit_overwrite().await.unwrap();
    assert_eq!(
        output_keys(&mem).len(),
        20,
        "a later commit finishes the move"
    );
}

/// Two runs appending numbered parts to one output at once get distinct
/// part numbers, so neither replaces the other's file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_numbered_appends_claim_distinct_parts() {
    let mem = Arc::new(Mem::default());
    let mut s = per_flush();
    s.if_exists = IfExists::Append;
    s.max_records_per_file = Some(1);
    let writers: Vec<_> = (0..2)
        .map(|_| remote(&mem, Some("n/"), s.clone(), 1))
        .collect();
    let tasks: Vec<_> = writers
        .into_iter()
        .enumerate()
        .map(|(i, w)| {
            tokio::spawn(async move {
                let rows: Vec<Value> = (0..4).map(|j| json!({"w": i, "j": j})).collect();
                w.write_rows(&rows).await.unwrap();
                w.flush().await.unwrap();
                w
            })
        })
        .collect();
    let mut done = Vec::new();
    for t in tasks {
        done.push(t.await.unwrap());
    }
    let parts = output_keys(&mem);
    assert_eq!(parts.len(), 8, "every row its own part: {parts:?}");
    let claims: Vec<String> = mem
        .keys()
        .into_iter()
        .filter(|k| k.contains(".commits/append-claim-"))
        .collect();
    assert_eq!(claims.len(), 8);
    let orphan = "pre/n/.faucet-overwrite-part-_part_.jsonl.commits/append-claim-part-00099.jsonl";
    mem.objects.lock().unwrap().insert(
        orphan.into(),
        format!("owner=x wall={}", unix_secs()).into_bytes(),
    );
    let old = "pre/n/.faucet-overwrite-part-_part_.jsonl.commits/append-claim-part-00098.jsonl";
    mem.objects
        .lock()
        .unwrap()
        .insert(old.into(), b"owner=x wall=1".to_vec());
    let legacy = "pre/n/.faucet-overwrite-part-_part_.jsonl.commits/claim-part-00001.jsonl";
    let reservation =
        "pre/n/.faucet-overwrite-part-_part_.jsonl.commits/name-claim-part-00001.jsonl";
    for key in [legacy, reservation] {
        mem.objects
            .lock()
            .unwrap()
            .insert(key.into(), b"retained".to_vec());
    }
    done[0].complete().await.unwrap();
    assert_eq!(mem.text(legacy), "retained");
    assert_eq!(mem.text(reservation), "retained");
    let left: Vec<String> = mem
        .keys()
        .into_iter()
        .filter(|k| k.contains(".commits/append-claim-"))
        .collect();
    assert_eq!(
        left,
        [orphan.to_string()],
        "claims of landed parts and stale claims are pruned; a recent one is kept"
    );
    let next = remote(&mem, Some("n/"), s, 1);
    next.write_rows(&rows(1)).await.unwrap();
    next.flush().await.unwrap();
    assert!(
        !output_keys(&mem).contains(&"pre/n/part-00099.jsonl".to_string()),
        "a claimed number is skipped"
    );
}

/// Two runs appending to one shared line file at once: each flush adds to
/// what is stored, so no run's lines are lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_to_one_remote_line_file_keep_every_line() {
    let mem = Arc::new(Mem::default());
    mem.delay_ms.store(2, SeqCst);
    mem.objects
        .lock()
        .unwrap()
        .insert("pre/log.jsonl".into(), b"{\"old\":1}\n".to_vec());
    let mut s = jsonl();
    s.if_exists = IfExists::Append;
    let tasks: Vec<_> = (0..3)
        .map(|i| {
            let w = remote(&mem, Some("log.jsonl"), s.clone(), 1);
            tokio::spawn(async move {
                for j in 0..5 {
                    w.write_rows(&[json!({"w": i, "j": j})]).await.unwrap();
                    w.flush().await.unwrap();
                }
                w.complete().await.unwrap();
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    let text = mem.text("pre/log.jsonl");
    assert_eq!(text.lines().count(), 16, "{text}");
    assert!(text.starts_with("{\"old\":1}\n"));
    let lines: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    for i in 0..3 {
        for j in 0..5 {
            assert!(lines.contains(&json!({"w": i, "j": j})), "{text}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_to_one_local_line_file_keep_every_line() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = jsonl();
    s.if_exists = IfExists::Append;
    for codec in [Compression::None, Compression::Gzip] {
        let mut s = s.clone();
        s.codec = codec;
        let name = if codec == Compression::None {
            "log.jsonl"
        } else {
            "log.jsonl.gz"
        };
        let path = dir.path().to_path_buf();
        let tasks: Vec<_> = (0..3)
            .map(|i| {
                let w = local(&path, name, s.clone());
                tokio::spawn(async move {
                    for j in 0..5 {
                        w.write_rows(&[json!({"w": i, "j": j})]).await.unwrap();
                        w.flush().await.unwrap();
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        let raw = std::fs::read(dir.path().join(name)).unwrap();
        use std::io::Read as _;
        let text = if codec == Compression::None {
            String::from_utf8(raw).unwrap()
        } else {
            let mut out = String::new();
            faucet_core::compression::wrap_sync_reader(&raw[..], codec)
                .read_to_string(&mut out)
                .unwrap();
            out
        };
        assert_eq!(text.lines().count(), 15, "{name}: {text}");
    }
}

/// A CSV append cannot add to the stored file per flush, so it holds the
/// output for the writer's life: a second appender waits, then continues
/// the first one's file.
#[cfg(feature = "file-format-csv")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_csv_appender_holds_the_output_until_it_is_done() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.if_exists = IfExists::Append;
    let first = local(dir.path(), "t.csv", s.clone());
    first.write_rows(&[json!({"a": 1})]).await.unwrap();
    first.flush().await.unwrap();
    let path = dir.path().to_path_buf();
    let s2 = s.clone();
    let second = tokio::spawn(async move {
        let w = local(&path, "t.csv", s2);
        w.write_rows(&[json!({"a": 2})]).await.unwrap();
        w.flush().await.unwrap();
        w.complete().await.unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert!(
        !second.is_finished(),
        "waits while the first appender is open"
    );
    first.write_rows(&[json!({"a": 3})]).await.unwrap();
    first.flush().await.unwrap();
    first.complete().await.unwrap();
    second.await.unwrap();
    let text = std::fs::read_to_string(dir.path().join("t.csv")).unwrap();
    assert_eq!(text, "a\n1\n3\n2\n");
}

/// A CSV appender that waits longer than the lock wait gives up and writes
/// nothing.
#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn an_appender_that_waits_too_long_gives_up() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.if_exists = IfExists::Append;
    let first = local(dir.path(), "busy.csv", s.clone()).with_lock_timings(timeout_timings());
    first.write_rows(&[json!({"a": 1})]).await.unwrap();
    let path = dir.path().to_path_buf();
    let error = tokio::spawn(async move {
        let second = local(&path, "busy.csv", s).with_lock_timings(timeout_timings());
        second.write_rows(&[json!({"a": 2})]).await.unwrap_err()
    })
    .await
    .unwrap();
    assert!(matches!(
        error,
        FaucetError::Timeout { operation, .. } if operation.contains("execution fence")
    ));
    assert!(!dir.path().join("busy.csv").exists());
    first.complete().await.unwrap();
}

const ERROR_CLAIM: &str = "pre/.faucet-overwrite-e.jsonl.commits/name-claim-e.jsonl";
const LEGACY_ERROR_CLAIM: &str = "pre/.faucet-overwrite-e.jsonl.commits/claim-e.jsonl";

#[tokio::test]
async fn r150_error_mode_holds_one_reservation_through_flush_and_completion() {
    let mem = Arc::new(Mem::default());
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let a = remote(&mem, Some("e.jsonl"), s.clone(), 1);
    let b = remote(&mem, Some("e.jsonl"), s.clone(), 1);
    let first = [json!({"id": 1})];
    let second = [json!({"id": 2})];
    let (a_result, b_result) = tokio::join!(a.write_rows(&first), b.write_rows(&second));
    let (winner, loser, id, conflict) = if a_result.is_ok() {
        (a, b, 1, b_result.unwrap_err())
    } else {
        (b, a, 2, a_result.unwrap_err())
    };
    assert!(conflict.to_string().contains("reserved by another run"));
    let owner = mem.text(ERROR_CLAIM);
    winner.flush().await.unwrap();
    assert_eq!(mem.text(ERROR_CLAIM), owner);
    assert_eq!(mem.text("pre/e.jsonl"), format!("{{\"id\":{id}}}\n"));
    loser.complete().await.unwrap();
    assert_eq!(mem.text(ERROR_CLAIM), owner);

    winner.write_rows(&[json!({"id": 3})]).await.unwrap();
    assert!(
        winner
            .complete()
            .await
            .unwrap_err()
            .to_string()
            .contains("flush")
    );
    assert_eq!(mem.text(ERROR_CLAIM), owner);
    winner.flush().await.unwrap();
    winner.complete().await.unwrap();
    assert_eq!(
        mem.text("pre/e.jsonl"),
        format!("{{\"id\":{id}}}\n{{\"id\":3}}\n")
    );
    assert_eq!(mem.text(ERROR_CLAIM), owner);
    assert!(winner.write_rows(&first).await.is_err());

    mem.objects.lock().unwrap().remove("pre/e.jsonl");
    let successor = remote(&mem, Some("e.jsonl"), s, 1);
    let err = successor.write_rows(&first).await.unwrap_err().to_string();
    assert!(err.contains("reserved by another run"), "{err}");
    assert_eq!(mem.text(ERROR_CLAIM), owner);
    assert!(output_keys(&mem).is_empty());
}

#[tokio::test]
async fn r150_concurrent_writers_preserve_old_malformed_and_unreadable_legacy_claims() {
    for claim in [b"owner=x wall=1".as_slice(), b"unparseable", b"\xff"] {
        let mem = Arc::new(Mem::default());
        mem.objects
            .lock()
            .unwrap()
            .insert(LEGACY_ERROR_CLAIM.into(), claim.to_vec());
        if claim == b"unparseable" {
            mem.objects
                .lock()
                .unwrap()
                .insert("pre/e.jsonl".into(), b"{\"existing\":true}\n".to_vec());
        }
        let before = mem.objects.lock().unwrap().clone();
        let mut s = jsonl();
        s.if_exists = IfExists::Error;
        let a = remote(&mem, Some("e.jsonl"), s.clone(), 1);
        let b = remote(&mem, Some("e.jsonl"), s, 1);
        let first = rows(1);
        let (a_result, b_result) = tokio::join!(a.write_rows(&first), b.write_rows(&first));
        for result in [a_result, b_result] {
            assert!(matches!(result, Err(FaucetError::Sink(_))));
        }
        assert_eq!(*mem.objects.lock().unwrap(), before);
    }
}

#[tokio::test]
async fn r150_error_mode_refuses_unsupported_atomic_reservations() {
    let mem = Arc::new(Mem::default());
    mem.no_create_new.store(true, SeqCst);
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let writer = remote(&mem, Some("e.jsonl"), s, 1);
    let err = writer.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(err.contains("requires atomic name reservation"), "{err}");
    assert!(mem.keys().is_empty());
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn r150_remote_encoding_refusal_keeps_its_reservation() {
    let mem = Arc::new(Mem::default());
    let mut s = WriteSettings::new(FileFormat::Csv, Compression::None);
    s.if_exists = IfExists::Error;
    let writer = remote(&mem, Some("e.csv"), s.clone(), 1);
    assert!(writer.write_rows(&[json!(42)]).await.is_err());
    let claim = "pre/.faucet-overwrite-e.csv.commits/name-claim-e.csv";
    let owner = mem.text(claim);
    writer.complete().await.unwrap();
    let next = remote(&mem, Some("e.csv"), s, 1);
    let err = next.write_rows(&[json!({"id": 1})]).await.unwrap_err();
    assert!(err.to_string().contains("reserved by another run"));
    assert_eq!(mem.text(claim), owner);
    assert!(output_keys(&mem).is_empty());
}

#[tokio::test]
async fn r150_failed_publication_retains_the_reservation() {
    let mem = Arc::new(Mem::default());
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let writer = remote(&mem, Some("e.jsonl"), s.clone(), 1);
    writer.write_rows(&rows(1)).await.unwrap();
    let owner = mem.text(ERROR_CLAIM);
    mem.fail_upload.store(true, SeqCst);
    assert!(writer.flush().await.is_err());
    assert!(writer.complete().await.is_err());
    mem.fail_upload.store(false, SeqCst);
    let next = remote(&mem, Some("e.jsonl"), s, 1);
    assert!(next.write_rows(&rows(1)).await.is_err());
    assert!(output_keys(&mem).is_empty());
    assert_eq!(mem.text(ERROR_CLAIM), owner);
}

#[tokio::test]
async fn r150_interrupted_flush_keeps_the_reservation() {
    let mem = Arc::new(Mem::default());
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let writer = remote(&mem, Some("e.jsonl"), s.clone(), 1);
    writer.write_rows(&rows(1)).await.unwrap();
    let owner = mem.text(ERROR_CLAIM);
    mem.delay_ms.store(60_000, SeqCst);
    {
        let mut flush = std::pin::pin!(writer.flush());
        assert!(futures::poll!(&mut flush).is_pending());
    }
    assert!(
        writer
            .complete()
            .await
            .unwrap_err()
            .to_string()
            .contains("interrupted")
    );
    mem.delay_ms.store(0, SeqCst);
    let next = remote(&mem, Some("e.jsonl"), s, 1);
    assert!(next.write_rows(&rows(1)).await.is_err());
    assert_eq!(mem.text(ERROR_CLAIM), owner);
}

#[tokio::test]
async fn r150_remote_existing_output_refusal_keeps_its_reservation() {
    let mem = Arc::new(Mem::default());
    mem.objects
        .lock()
        .unwrap()
        .insert("pre/e.jsonl".into(), b"{}\n".to_vec());
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let writer = remote(&mem, Some("e.jsonl"), s, 1);
    let err = writer.write_rows(&rows(1)).await.unwrap_err().to_string();
    assert!(err.contains("already exists"), "{err}");
    let owner = mem.text(ERROR_CLAIM);
    *mem.fail_download_key.lock().unwrap() = Some(ERROR_CLAIM.into());
    writer.complete().await.unwrap();
    assert_eq!(mem.text(ERROR_CLAIM), owner);
    assert_eq!(mem.text("pre/e.jsonl"), "{}\n");
}

#[cfg(unix)]
#[tokio::test]
async fn r150_local_completed_output_releases_its_reservation_for_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let writer = local(dir.path(), "e.jsonl", s.clone());
    writer.write_rows(&rows(1)).await.unwrap();
    writer.flush().await.unwrap();
    let claim = dir
        .path()
        .join(".faucet-overwrite-e.jsonl.commits/name-claim-e.jsonl");
    assert!(claim.exists());
    writer.complete().await.unwrap();
    assert!(!claim.exists());

    std::fs::remove_file(dir.path().join("e.jsonl")).unwrap();
    let next = local(dir.path(), "e.jsonl", s);
    next.write_rows(&[json!({"id": 2})]).await.unwrap();
    next.flush().await.unwrap();
    next.complete().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("e.jsonl")).unwrap(),
        "{\"id\":2}\n"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn r150_local_completion_preserves_a_foreign_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = jsonl();
    s.if_exists = IfExists::Error;
    let writer = local(dir.path(), "e.jsonl", s);
    writer.write_rows(&rows(1)).await.unwrap();
    writer.flush().await.unwrap();
    let claim = dir
        .path()
        .join(".faucet-overwrite-e.jsonl.commits/name-claim-e.jsonl");
    std::fs::write(&claim, "foreign").unwrap();
    let err = writer.complete().await.unwrap_err().to_string();
    assert!(err.contains("no longer belongs"), "{err}");
    assert_eq!(std::fs::read_to_string(claim).unwrap(), "foreign");
}

/// Each local writer builds its files in a scratch directory of its own,
/// so two writers of one name never share or remove each other's scratch;
/// a writer that is gone has its directory removed.
#[tokio::test]
async fn local_writers_keep_their_scratch_apart() {
    let dir = tempfile::tempdir().unwrap();
    let template = NameTemplate {
        name: "x.jsonl".into(),
    };
    let backend = || LocalBackend::new(dir.path().to_str().unwrap(), &template, true);
    let a = backend();
    let b = backend();
    a.prepare(Area::Destination).await.unwrap();
    let sa = a.scratch_path(Area::Destination, "x.jsonl");
    std::fs::write(&sa, b"first").unwrap();
    b.prepare(Area::Destination).await.unwrap();
    let sb = b.scratch_path(Area::Destination, "x.jsonl");
    std::fs::write(&sb, b"second").unwrap();
    assert_ne!(sa.parent(), sb.parent());
    assert!(sa.exists() && sb.exists());
    let dead = dir.path().join(".faucet-overwrite-x.jsonl.scratch-dead");
    std::fs::create_dir(&dead).unwrap();
    std::fs::write(dead.join(super::super::scratch::OWNER_FILE), b"").unwrap();
    let c = backend();
    c.prepare(Area::Destination).await.unwrap();
    assert!(!dead.exists(), "a gone writer's scratch is removed");
    assert!(sa.exists() && sb.exists(), "live writers' scratch is kept");
    a.publish(&sa, Area::Destination, "x.jsonl").await.unwrap();
    let a_dir = sa.parent().unwrap().to_path_buf();
    drop(a);
    assert!(!a_dir.exists(), "a writer's scratch goes with it");
    let backend = LocalBackend::new(
        dir.path().to_str().unwrap(),
        &NameTemplate {
            name: "x.jsonl".into(),
        },
        true,
    );
    assert!(
        backend.swap_runs().await.unwrap().is_empty(),
        "scratch directories are not swap areas"
    );
}

fn odd_overwrite(dir: &Path) -> FileWriter {
    let mut s = per_flush();
    s.write_mode = FileWriteMode::Overwrite;
    local(dir, "out/odd name-{part}.jsonl", s)
}

/// An earlier release named this output's swap area by a lossy tag. A commit
/// it left half done there, whose files are this template's own, is finished
/// by the next begin.
#[tokio::test]
async fn a_begin_finishes_a_commit_an_earlier_release_left_under_its_old_name() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let w = odd_overwrite(dir.path());
    let legacy = out.join(w.template().legacy_swap_dir_name());
    assert_ne!(legacy, out.join(w.template().swap_dir_name()));
    std::fs::create_dir_all(&legacy).unwrap();
    std::fs::write(legacy.join("odd name-00001.jsonl"), "{\"old\":1}\n").unwrap();
    std::fs::write(
        legacy.join(COMMIT_MARKER),
        marker_text(5, 2 * COMMIT_LEASE.as_secs(), &["odd name-00001.jsonl"]),
    )
    .unwrap();
    w.begin_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(out.join("odd name-00001.jsonl")).unwrap(),
        "{\"old\":1}\n",
        "the half-done commit was finished"
    );
    assert!(!legacy.join(COMMIT_MARKER).exists());
}

/// The lossy old name can be shared with another output of the directory. A
/// marker there whose files are not this template's is never adopted: it is
/// left alone, and this run goes on.
#[tokio::test]
async fn a_commit_under_the_old_name_that_is_not_this_outputs_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let w = odd_overwrite(dir.path());
    let legacy = out.join(w.template().legacy_swap_dir_name());
    std::fs::create_dir_all(&legacy).unwrap();
    std::fs::write(legacy.join("unrelated.jsonl"), "other\n").unwrap();
    let marker = marker_text(5, 2 * COMMIT_LEASE.as_secs(), &["unrelated.jsonl"]);
    std::fs::write(legacy.join(COMMIT_MARKER), &marker).unwrap();
    w.begin_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(legacy.join(COMMIT_MARKER)).unwrap(),
        marker,
        "another output's commit is not touched"
    );
    assert!(legacy.join("unrelated.jsonl").exists());
    assert!(!out.join("unrelated.jsonl").exists());
    assert!(!out.join("odd name-00001.jsonl").exists());
}
