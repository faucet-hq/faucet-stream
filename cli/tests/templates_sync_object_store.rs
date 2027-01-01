//! The object-store reader of `faucet template sync` lists a prefix holding
//! characters a URL would percent-encode (`%`, `#`) by the name it was
//! configured with, not its encoding (PR #1194 review B1-1; #1190 FILES-M1).
#![cfg(feature = "templates-sync-object-store")]

use faucet_cli::templates::sync::fetch::{Fetcher, ObjectStoreFetcher, Publisher};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use std::sync::Arc;

const BODY: &str = "version: 1\nname: nightly\npipeline:\n  source: {type: rest, config: {base_url: \"https://x\", path: /e}}\n  sink: {type: stdout, config: {}}\n";

#[tokio::test]
async fn a_prefix_with_special_characters_is_listed_under_its_own_name() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Stored under the raw name, as an S3 / GCS / Azure client writes it.
    store
        .put(
            &faucet_core::object_path("plat%1#/nightly.yaml"),
            BODY.to_string().into(),
        )
        .await
        .unwrap();
    // What an encoding listing would have found instead (must not be read).
    store
        .put(
            &object_store::path::Path::from("plat%1#/decoy.yaml"),
            "x".to_string().into(),
        )
        .await
        .unwrap();
    let fetcher = ObjectStoreFetcher::new(store.clone(), "plat%1#/", "mem://bucket");
    let files = fetcher.list().await.unwrap();
    let names: Vec<&str> = files.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["nightly.yaml"], "{files:?}");
    assert_eq!(files[0].body, BODY);
    assert!(files[0].error.is_none());

    // Publishing writes under the same raw name the listing reads.
    let written = fetcher.put("second.yaml", BODY).await.unwrap();
    assert!(written.contains("plat%1#/second.yaml"), "{written}");
    let mut names: Vec<String> = fetcher
        .list()
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.name)
        .collect();
    names.sort();
    assert_eq!(names, ["nightly.yaml", "second.yaml"]);
}
