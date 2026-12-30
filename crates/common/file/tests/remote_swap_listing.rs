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
