//! Integration test: the overwrite swap area of a remote backend ignores a
//! stray nested object (a console-made "folder") instead of failing recovery.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use faucet_common_file::write::{Area, NameTemplate, ObjectClient, RemoteBackend, StorageBackend};
use faucet_core::FaucetError;

#[derive(Default)]
struct Mem {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
}

#[faucet_core::async_trait]
impl ObjectClient for Mem {
    fn describe(&self, key: &str) -> String {
        format!("mem://{key}")
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        Ok(self
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
    async fn exists(&self, key: &str) -> Result<bool, FaucetError> {
        Ok(self.objects.lock().unwrap().contains_key(key))
    }
    async fn download(&self, key: &str, to: &Path) -> Result<(), FaucetError> {
        let body = self.objects.lock().unwrap().get(key).cloned();
        let body = body.ok_or_else(|| FaucetError::Sink(format!("missing {key}")))?;
        std::fs::write(to, body).map_err(|e| FaucetError::Sink(e.to_string()))
    }
    async fn upload(&self, from: &Path, key: &str) -> Result<(), FaucetError> {
        let body = std::fs::read(from).map_err(|e| FaucetError::Sink(e.to_string()))?;
        self.objects.lock().unwrap().insert(key.to_string(), body);
        Ok(())
    }
    async fn delete(&self, key: &str) -> Result<(), FaucetError> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
}

#[tokio::test]
async fn a_nested_object_in_the_swap_area_is_not_listed_as_staged_output() {
    let mem = Arc::new(Mem::default());
    let template = NameTemplate {
        name: "out.jsonl".into(),
    };
    let backend = RemoteBackend::new(mem.clone(), "data/", &template, None).unwrap();

    let scratch = backend.scratch_path(Area::Swap, "out.jsonl");
    std::fs::write(&scratch, b"{\"a\":1}\n").unwrap();
    backend
        .publish(&scratch, Area::Swap, "out.jsonl")
        .await
        .unwrap();

    // The key the staged file landed under names the swap prefix.
    let staged_key = mem
        .objects
        .lock()
        .unwrap()
        .keys()
        .find(|k| k.ends_with("/out.jsonl"))
        .cloned()
        .expect("the staged file is stored");
    let prefix = staged_key.strip_suffix("out.jsonl").unwrap();
    mem.objects
        .lock()
        .unwrap()
        .insert(format!("{prefix}folder/child.txt"), b"stray".to_vec());

    let names = backend.list(Area::Swap).await.unwrap();
    assert_eq!(names, vec!["out.jsonl".to_string()]);
}

/// A template whose swap-area name changed has a view of the same store under
/// the earlier release's names; its side files (the output lock) and commit
/// ledger live under that name.
#[tokio::test]
async fn a_changed_swap_area_name_has_a_legacy_view_over_the_same_store() {
    let mem = Arc::new(Mem::default());
    let safe = NameTemplate {
        name: "out.jsonl".into(),
    };
    let plain = RemoteBackend::new(mem.clone(), "data/", &safe, None).unwrap();
    assert!(plain.legacy_view().is_none(), "a safe name never changed");

    let odd = NameTemplate {
        name: "x y-{part}.jsonl".into(),
    };
    let backend = RemoteBackend::new(mem.clone(), "data/", &odd, None).unwrap();
    let view = backend.legacy_view().expect("the name changed");
    assert!(view.legacy_view().is_none());
    assert!(
        backend.legacy_swap_areas().await.unwrap().is_empty()
            && view.legacy_swap_areas().await.unwrap().is_empty()
    );
    let legacy = odd.legacy_swap_dir_name();
    // Through the view, the lock files and the commit ledger land under the
    // old name; the current backend's own are elsewhere.
    view.write_commit_record("7").await.unwrap();
    assert_eq!(
        view.read_commit_record().await.unwrap().as_deref(),
        Some("7")
    );
    assert_eq!(backend.read_commit_record().await.unwrap(), None);
    assert!(
        mem.objects
            .lock()
            .unwrap()
            .keys()
            .any(|k| k.starts_with(&format!("data/{legacy}.commits/"))),
    );
}
