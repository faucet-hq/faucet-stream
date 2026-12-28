//! A writer that crashed while holding the output lock delays the next
//! commit only until its lease runs out (#949 follow-up).
#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_common_file::write::{LockTimings, set_lock_timings};
use faucet_core::Sink;
use faucet_sink_file::FileSink;
use serde_json::json;
use std::time::{Duration, Instant};

static TIMINGS_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct ResetTimings;

impl Drop for ResetTimings {
    fn drop(&mut self) {
        set_lock_timings(None);
    }
}

#[tokio::test]
async fn a_crashed_holders_lock_is_taken_over_after_its_lease() {
    let _serial = TIMINGS_GUARD.lock().await;
    let _reset = ResetTimings;
    set_lock_timings(Some(LockTimings {
        lease: Duration::from_millis(600),
        renew: Duration::from_millis(100),
        poll: Duration::from_millis(20),
        wait_max: Duration::from_secs(30),
        abort_wait: Duration::from_millis(300),
    }));
    let dir = tempfile::tempdir().unwrap();
    let side = dir.path().join(".faucet-overwrite-o-_part_.jsonl.commits");
    std::fs::create_dir_all(&side).unwrap();
    let cfg = json!({
        "path": dir.path().join("o-{part}.jsonl").to_string_lossy(),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    let sink = || FileSink::new(serde_json::from_value(cfg.clone()).unwrap()).unwrap();
    sink().begin_overwrite().await.unwrap();
    let w = sink();
    w.write_batch(&[json!({"n": 1})]).await.unwrap();
    w.flush().await.unwrap();
    std::fs::write(
        side.join(format!("lock-{:020}", 7)),
        "owner=crashed beat=9 wall=1 purpose=commit",
    )
    .unwrap();
    let started = Instant::now();
    sink().commit_overwrite().await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(600),
        "waited out the lease"
    );
    assert!(dir.path().join("o-00001.jsonl").exists());
    let locks: Vec<String> = std::fs::read_dir(&side)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("lock-"))
        .collect();
    assert_eq!(locks, [format!("lock-{:020}", 8)]);
    assert_eq!(
        std::fs::read_to_string(side.join(&locks[0])).unwrap(),
        "released"
    );
}

#[tokio::test]
async fn a_commit_past_its_fence_stops_and_requires_intact_staging_to_resume() {
    let _serial = TIMINGS_GUARD.lock().await;
    let _reset = ResetTimings;
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({
        "path": dir.path().join("f-{part}.jsonl").to_string_lossy(),
        "write_mode": "overwrite",
        "max_records_per_file": 1,
    });
    let sink = || FileSink::new(serde_json::from_value(cfg.clone()).unwrap()).unwrap();
    sink().begin_overwrite().await.unwrap();
    let w = sink();
    let rows: Vec<_> = (0..30).map(|n| json!({"n": n})).collect();
    w.write_batch(&rows).await.unwrap();
    w.flush().await.unwrap();

    set_lock_timings(Some(LockTimings {
        lease: Duration::from_millis(2),
        renew: Duration::from_secs(60),
        poll: Duration::from_millis(1),
        wait_max: Duration::from_secs(5),
        abort_wait: Duration::from_millis(300),
    }));
    let err = sink().commit_overwrite().await.unwrap_err().to_string();
    assert!(err.contains("lost its hold"), "{err}");

    set_lock_timings(None);
    match sink().commit_overwrite().await {
        Ok(()) => {
            for i in 1..=30 {
                assert!(dir.path().join(format!("f-{i:05}.jsonl")).exists());
            }
        }
        Err(error) => {
            assert!(error.to_string().contains("does not match"), "{error}");
            let area = dir.path().join(".faucet-overwrite-f-_part_.jsonl");
            assert!(area.join(".faucet-commit").is_file());
        }
    }
}
