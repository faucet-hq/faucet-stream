//! #753 (file sink): with `mode: overwrite` (and the default
//! `write_mode: append`) the destination reflects the latest successful run —
//! an empty run removes the previous file, a shorter rollover run removes the
//! stale higher parts, and failed or cancelled runs change nothing.

use faucet_core::{CancellationToken, FaucetError, Pipeline, Source, Value, async_trait, json};
use faucet_sink_file::FileSink;
use std::collections::HashMap;
use std::path::Path;

struct Rows(Result<Vec<Value>, String>);

#[async_trait]
impl Source for Rows {
    async fn fetch_with_context(
        &self,
        _ctx: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        self.0.clone().map_err(FaucetError::Source)
    }
}

fn rows(n: usize) -> Rows {
    Rows(Ok((0..n).map(|i| json!({ "id": i })).collect()))
}

async fn run(cfg: Value, source: Rows, cancel: Option<CancellationToken>) -> bool {
    let sink = FileSink::new(serde_json::from_value(cfg).unwrap()).unwrap();
    let mut p = Pipeline::new(&source, &sink);
    if let Some(c) = cancel {
        p = p.with_cancel(c);
    }
    p.run().await.is_ok()
}

fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| !name.starts_with(".faucet-overwrite-"))
        .collect();
    v.sort();
    v
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_run_removes_the_previous_file() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({ "path": format!("{}/out.jsonl", dir.path().display()) });
    assert!(run(cfg.clone(), rows(3), None).await);
    assert_eq!(names(dir.path()), ["out.jsonl"]);
    assert!(run(cfg.clone(), rows(0), None).await);
    assert!(names(dir.path()).is_empty());
    assert!(run(cfg, rows(0), None).await);
    #[cfg(unix)]
    assert!(
        dir.path()
            .join(".faucet-overwrite-out.jsonl.commits/.execution-fence")
            .is_file()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shorter_rollover_run_removes_stale_parts() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({
        "path": format!("{}/out-{{part}}.jsonl", dir.path().display()),
        "max_records_per_file": 2,
    });
    assert!(run(cfg.clone(), rows(5), None).await);
    assert_eq!(names(dir.path()).len(), 3);
    assert!(run(cfg.clone(), rows(3), None).await);
    assert_eq!(names(dir.path()), ["out-00001.jsonl", "out-00002.jsonl"]);
    assert!(run(cfg.clone(), rows(4), None).await);
    assert_eq!(names(dir.path()), ["out-00001.jsonl", "out-00002.jsonl"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_and_cancelled_runs_and_append_mode_keep_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = format!("{}/out.jsonl", dir.path().display());
    let cfg = json!({ "path": path });
    assert!(run(cfg.clone(), rows(3), None).await);
    assert!(!run(cfg.clone(), Rows(Err("boom".into())), None).await);
    assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 3);
    let token = CancellationToken::new();
    token.cancel();
    assert!(run(cfg, rows(0), Some(token)).await);
    assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 3);

    let append = json!({ "path": path, "mode": "append" });
    assert!(run(append, rows(0), None).await);
    assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 3);
}

#[cfg(feature = "file-format-csv")]
#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_first_csv_page_preserves_existing_output_on_unwind() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.csv");
    let cfg = json!({ "path": path });
    std::fs::write(&path, b"id\nold\n").unwrap();

    let sink = FileSink::new(serde_json::from_value(cfg.clone()).unwrap()).unwrap();
    let source = Rows(Ok(vec![json!(42)]));
    let error = Pipeline::new(&source, &sink).run().await.unwrap_err();
    assert!(error.to_string().contains("is not an object"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), b"id\nold\n");
    drop(sink);

    assert!(run(cfg, rows(0), None).await);
    assert!(!path.exists());
}

struct AppendPage;

#[async_trait]
impl Source for AppendPage {
    async fn fetch_with_context(
        &self,
        _: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(vec![json!({"id": 2})])
    }

    async fn fetch_with_context_incremental(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        Ok((self.fetch_with_context(context).await?, Some(json!(2))))
    }

    fn state_key(&self) -> Option<String> {
        Some("append-page".into())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_append_tail_keeps_the_bookmark_until_output_is_repaired() {
    use faucet_core::{MemoryStateStore, StateStore};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.jsonl");
    let cfg = json!({ "path": path, "if_exists": "append" });
    let store = Arc::new(MemoryStateStore::new());
    store.put("append-page", &json!(1)).await.unwrap();
    let malformed = b"{\"id\":1}\n{\"id\":x";
    std::fs::write(&path, malformed).unwrap();

    let sink = FileSink::new(serde_json::from_value(cfg.clone()).unwrap()).unwrap();
    let result = Pipeline::new(&AppendPage, &sink)
        .with_state_store(store.clone())
        .run()
        .await;
    let error = result.unwrap_err();
    assert!(error.to_string().contains("malformed JSON"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), malformed);
    assert_eq!(store.get("append-page").await.unwrap(), Some(json!(1)));

    std::fs::write(&path, b"{\"id\":1}").unwrap();
    let sink = FileSink::new(serde_json::from_value(cfg).unwrap()).unwrap();
    Pipeline::new(&AppendPage, &sink)
        .with_state_store(store.clone())
        .run()
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"{\"id\":1}\n{\"id\":2}\n");
    let checkpoint = store.get("append-page").await.unwrap().unwrap();
    assert_eq!(
        faucet_core::state_version::StoredState::parse(&checkpoint).data,
        json!(2)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn compressed_append_only_checkpoints_after_validation() {
    use faucet_core::compression::{Compression, compress_buf, wrap_sync_reader};
    use faucet_core::{MemoryStateStore, StateStore};
    use std::io::Read as _;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.jsonl.gz");
    let cfg = json!({ "path": path, "if_exists": "append" });
    let store = Arc::new(MemoryStateStore::new());
    store.put("append-page", &json!(1)).await.unwrap();

    let valid = compress_buf(b"{\"id\":1}\n", Compression::Gzip).unwrap();
    let incomplete = &valid[..valid.len() - 1];
    std::fs::write(&path, incomplete).unwrap();
    let sink = FileSink::new(serde_json::from_value(cfg.clone()).unwrap()).unwrap();
    let error = Pipeline::new(&AppendPage, &sink)
        .with_state_store(store.clone())
        .run()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("invalid Gzip stream"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), incomplete);
    assert_eq!(store.get("append-page").await.unwrap(), Some(json!(1)));

    std::fs::write(&path, valid).unwrap();
    let sink = FileSink::new(serde_json::from_value(cfg).unwrap()).unwrap();
    Pipeline::new(&AppendPage, &sink)
        .with_state_store(store.clone())
        .run()
        .await
        .unwrap();
    let mut decoded = String::new();
    wrap_sync_reader(std::fs::File::open(&path).unwrap(), Compression::Gzip)
        .read_to_string(&mut decoded)
        .unwrap();
    assert_eq!(decoded, "{\"id\":1}\n{\"id\":2}\n");
    let checkpoint = store.get("append-page").await.unwrap().unwrap();
    assert_eq!(
        faucet_core::state_version::StoredState::parse(&checkpoint).data,
        json!(2)
    );
}
