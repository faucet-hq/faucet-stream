#![cfg(unix)]
#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)

use faucet_common_file::write::{
    ExecutionFenceAttempt, LocalBackend, LockTimings, NameTemplate, StorageBackend,
    set_lock_timings,
};
use faucet_core::{FaucetError, Sink};
use faucet_sink_file::FileSink;
use serde_json::json;
use std::time::Duration;

static TIMINGS_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct ResetTimings;

impl Drop for ResetTimings {
    fn drop(&mut self) {
        set_lock_timings(None);
    }
}

#[tokio::test]
async fn a_local_commit_under_the_fence_takes_over_a_long_dead_side_lease() {
    let _serial = TIMINGS_GUARD.lock().await;
    let _reset = ResetTimings;
    set_lock_timings(Some(LockTimings {
        lease: Duration::from_secs(60),
        wait_max: Duration::from_secs(5),
        ..LockTimings::default()
    }));
    let dir = tempfile::tempdir().unwrap();
    let side = dir.path().join(".faucet-overwrite-o-_part_.jsonl.commits");
    std::fs::create_dir_all(&side).unwrap();
    let old = side.join(format!("lock-{:020}", 7));
    std::fs::write(&old, "owner=crashed beat=9 wall=1 purpose=commit").unwrap();
    let cfg = json!({
        "path": dir.path().join("o-{part}.jsonl"),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    let sink = || FileSink::new(serde_json::from_value(cfg.clone()).unwrap()).unwrap();
    sink().begin_overwrite().await.unwrap();
    let w = sink();
    w.write_batch(&[json!({"n": 1})]).await.unwrap();
    w.flush().await.unwrap();
    sink().commit_overwrite().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("o-00001.jsonl")).unwrap(),
        "{\"n\":1}\n"
    );
    // Holding the execution fence, the writer took over the crashed writer's
    // lease (its heartbeat is decades old) instead of waiting it out, and
    // pruned it like any lease older than the one it took. Every lease left
    // is newer and released.
    assert!(!old.exists(), "the long-dead lease was taken over");
    let left: Vec<_> = std::fs::read_dir(&side)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("lock-"))
        .collect();
    assert!(!left.is_empty());
    for name in left {
        let epoch: u64 = name["lock-".len()..].parse().unwrap();
        assert!(epoch > 7, "{name}");
        assert_eq!(
            std::fs::read_to_string(side.join(&name)).unwrap().trim(),
            "released",
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_contended_local_commit_preserves_staging_until_the_owner_releases() {
    let _serial = TIMINGS_GUARD.lock().await;
    let _reset = ResetTimings;
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({
        "path": dir.path().join("f-{part}.jsonl"),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    let sink = || FileSink::new(serde_json::from_value(cfg.clone()).unwrap()).unwrap();
    sink().begin_overwrite().await.unwrap();
    let w = sink();
    w.write_batch(&[json!({"n": 1}), json!({"n": 2})])
        .await
        .unwrap();
    w.flush().await.unwrap();

    let backend = LocalBackend::new(
        dir.path().to_str().unwrap(),
        &NameTemplate {
            name: "f-{part}.jsonl".into(),
        },
        false,
    );
    let ExecutionFenceAttempt::Held(holder) = backend.try_execution_fence().await.unwrap() else {
        panic!("the output family fence should be available");
    };
    set_lock_timings(Some(LockTimings {
        poll: Duration::from_millis(5),
        wait_max: Duration::from_millis(50),
        ..LockTimings::default()
    }));
    let result = sink().commit_overwrite().await;
    assert!(
        matches!(result, Err(FaucetError::Timeout { .. })),
        "{result:?}"
    );
    assert!(!dir.path().join("f-00001.jsonl").exists());

    drop(holder);
    set_lock_timings(None);
    sink().commit_overwrite().await.unwrap();
    for n in 1..=2 {
        assert_eq!(
            std::fs::read_to_string(dir.path().join(format!("f-{n:05}.jsonl"))).unwrap(),
            format!("{{\"n\":{n}}}\n")
        );
    }
}
