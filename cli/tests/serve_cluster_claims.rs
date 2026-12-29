//! Cluster claim fencing, held claims, the bounded sweep and the idempotency
//! in-doubt protocol (#1168 R24-R26, R30, R56), over a real SQLite history.
#![cfg(feature = "serve-history-sqlite")]
#![allow(clippy::disallowed_methods)] // tests wait out short leases on the real clock

use chrono::Utc;
use faucet_cli::serve::history::sqlite::SqliteHistory;
use faucet_cli::serve::history::{
    AdmitOutcome, Claim, ClaimToken, Fence, InDoubtPolicy, LeaseKey, RunHistory, RunRecord,
    RunStatus, ShardInsert, ShardOutcome,
};
use std::collections::BTreeMap;
use std::time::Duration;

async fn store(dir: &tempfile::TempDir, file: &str, ttl: Duration, id: &str) -> SqliteHistory {
    SqliteHistory::connect(
        &format!("sqlite:{}", dir.path().join(file).display()),
        Duration::from_secs(3600),
        ttl,
        id.to_string(),
    )
    .await
    .expect("connect")
}

fn run(id: &str, status: RunStatus) -> RunRecord {
    let mut r = RunRecord::queued(id.into(), None, BTreeMap::new(), None, Utc::now());
    r.status = status;
    r.config_body = Some("version: 1".into());
    r
}

fn pools() -> Vec<String> {
    faucet_cli::serve::pools::default_only()
}

async fn claim_one(h: &SqliteHistory) -> RunRecord {
    h.claim_pending(1, &pools()).await.unwrap().pop().unwrap()
}

/// R25: an earlier attempt of a re-claimed run, on the same instance, can
/// neither start, finalize nor release the later claim.
#[tokio::test]
async fn a_stale_attempt_of_a_reclaimed_run_is_fenced_out() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "c.db", Duration::from_millis(40), "a").await;
    a.upsert(&run("r", RunStatus::Pending)).await.unwrap();
    let first = claim_one(&a).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let report = a.reclaim_orphans(5).await.unwrap();
    assert_eq!(report.requeued, 1);
    let second = claim_one(&a).await;
    assert_ne!(first.claim, second.claim);

    assert!(!a.start_owned(&first).await.unwrap(), "stale start");
    let mut done = first.clone();
    done.status = RunStatus::Completed;
    assert!(!a.finalize_owned(&done).await.unwrap(), "stale finalize");
    assert!(!a.release_owned(&first).await.unwrap(), "stale release");

    assert!(a.start_owned(&second).await.unwrap());
    let mut done = second.clone();
    done.status = RunStatus::Completed;
    assert!(a.finalize_owned(&done).await.unwrap());
    assert_eq!(
        a.get("r").await.unwrap().unwrap().status,
        RunStatus::Completed
    );
}

/// R25 for shards.
#[tokio::test]
async fn a_stale_attempt_of_a_reclaimed_shard_is_fenced_out() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "c.db", Duration::from_millis(40), "a").await;
    a.upsert(&run("r", RunStatus::Sharded)).await.unwrap();
    let shard = ShardInsert {
        shard_id: "0".into(),
        descriptor: serde_json::Value::Null,
        size_estimate: None,
    };
    a.insert_shards("r", &[shard]).await.unwrap();
    let first = a.claim_shards(1, &pools()).await.unwrap().pop().unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(a.reclaim_shards(5).await.unwrap().requeued, 1);
    let second = a.claim_shards(1, &pools()).await.unwrap().pop().unwrap();

    let stale = Fence::Claimed(&first.claim);
    assert!(!a.start_shard("r", "0", stale).await.unwrap());
    assert!(
        !a.finalize_shard("r", "0", ShardOutcome::Completed, stale)
            .await
            .unwrap()
    );
    assert!(!a.release_shard("r", "0", stale).await.unwrap());
    // An unclaimed write fails closed against a claimed row.
    assert!(!a.start_shard("r", "0", Fence::Unclaimed).await.unwrap());

    let live = Fence::Claimed(&second.claim);
    assert!(a.start_shard("r", "0", live).await.unwrap());
    assert!(
        a.finalize_shard("r", "0", ShardOutcome::Completed, live)
            .await
            .unwrap()
    );
}

/// The lease fence judges each local execution on its own claim.
#[tokio::test]
async fn the_lease_fence_sees_a_reclaim_by_this_instance() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "c.db", Duration::from_millis(40), "a").await;
    a.upsert(&run("r", RunStatus::Pending)).await.unwrap();
    let first = claim_one(&a).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    a.reclaim_orphans(5).await.unwrap();
    let second = claim_one(&a).await;
    let keys = [
        LeaseKey {
            key: "r".into(),
            claim: first.claim.clone(),
        },
        LeaseKey {
            key: "r".into(),
            claim: second.claim.clone(),
        },
    ];
    let lost = a.leases_lost(&keys).await.unwrap();
    assert_eq!(
        lost,
        vec![keys[0].clone()],
        "only the stale attempt is lost"
    );
}

/// G3: a claim that never started is requeued without an attempt; one that
/// started is bumped and eventually poisoned.
#[tokio::test]
async fn only_a_started_claim_counts_toward_the_attempt_cap() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "c.db", Duration::from_millis(30), "a").await;
    a.upsert(&run("r", RunStatus::Pending)).await.unwrap();
    for _ in 0..4 {
        claim_one(&a).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        let r = a.reclaim_orphans(2).await.unwrap();
        assert_eq!((r.requeued, r.failed), (1, 0));
    }
    assert_eq!(a.get("r").await.unwrap().unwrap().attempt, 0);
    for _ in 0..2 {
        let c = claim_one(&a).await;
        assert!(a.start_owned(&c).await.unwrap());
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(a.reclaim_orphans(2).await.unwrap().requeued, 1);
    }
    let c = claim_one(&a).await;
    assert!(a.start_owned(&c).await.unwrap());
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(a.reclaim_orphans(2).await.unwrap().failed, 1);
}

/// R24: the claims this instance holds are listed; a row it did not claim
/// under a token (an upsert, or an older binary's claim) is not.
#[tokio::test]
async fn held_claims_list_only_token_claims() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "c.db", Duration::from_secs(60), "a").await;
    a.upsert(&run("plain", RunStatus::Running)).await.unwrap();
    a.upsert(&run("claimed", RunStatus::Pending)).await.unwrap();
    let rec = claim_one(&a).await;
    assert_eq!(rec.run_id, "claimed");
    let held = a.claims_held().await.unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].key, "claimed");
    assert_eq!(Some(&held[0].claim), rec.claim.as_ref());
    // A release under the token returns it to pending.
    assert!(a.release_owned(&rec).await.unwrap());
    assert!(a.claims_held().await.unwrap().is_empty());
    assert_eq!(
        a.get("claimed").await.unwrap().unwrap().status,
        RunStatus::Pending
    );
}

async fn raw(dir: &tempfile::TempDir, file: &str) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect(&format!("sqlite:{}", dir.path().join(file).display()))
        .await
        .unwrap()
}

/// R30: one parent this binary cannot read neither blocks the sweep nor
/// goes unreported; the readable one behind it is finalized.
#[tokio::test]
async fn an_unreadable_sharded_parent_does_not_block_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "c.db", Duration::from_secs(60), "a").await;
    for id in ["a-bad", "b-good"] {
        a.upsert(&run(id, RunStatus::Sharded)).await.unwrap();
        let shard = ShardInsert {
            shard_id: "0".into(),
            descriptor: serde_json::Value::Null,
            size_estimate: None,
        };
        a.insert_shards(id, &[shard]).await.unwrap();
        let c = a.claim_shards(1, &pools()).await.unwrap().pop().unwrap();
        assert!(
            a.finalize_shard(id, "0", ShardOutcome::Completed, Fence::Claimed(&c.claim))
                .await
                .unwrap()
        );
    }
    sqlx::query("UPDATE faucet_serve_runs SET body = '{\"future\":true}' WHERE run_id = 'a-bad'")
        .execute(&raw(&dir, "c.db").await)
        .await
        .unwrap();
    let done = a
        .finalize_completed_sharded_parents_records()
        .await
        .unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].run_id, "b-good");
    assert_eq!(done[0].status, RunStatus::Completed);
    let blocked = a.sweep_blocked();
    assert_eq!(blocked.len(), 1);
    assert_eq!(blocked[0].run_id, "a-bad");
}

/// R30: the candidate query is bounded and walks the parents in id order,
/// so a ready parent behind many active ones is found within a few passes.
#[tokio::test]
async fn the_sweep_pages_through_many_active_parents() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "c.db", Duration::from_secs(60), "a").await;
    for i in 0..250 {
        let id = format!("p{i:04}");
        a.upsert(&run(&id, RunStatus::Sharded)).await.unwrap();
        let shard = ShardInsert {
            shard_id: "0".into(),
            descriptor: serde_json::Value::Null,
            size_estimate: None,
        };
        a.insert_shards(&id, &[shard]).await.unwrap();
    }
    // Only the last parent's shard finishes.
    let claimed = a.claim_shards(1000, &pools()).await.unwrap();
    let last = claimed.iter().find(|c| c.run_id == "p0249").unwrap();
    assert!(
        a.finalize_shard(
            "p0249",
            "0",
            ShardOutcome::Completed,
            Fence::Claimed(&last.claim)
        )
        .await
        .unwrap()
    );
    let mut found = None;
    for _ in 0..3 {
        let done = a
            .finalize_completed_sharded_parents_records()
            .await
            .unwrap();
        if let Some(r) = done.into_iter().next() {
            found = Some(r.run_id);
            break;
        }
    }
    assert_eq!(found.as_deref(), Some("p0249"));
}

fn policy(after_ms: u64, takeover: bool) -> InDoubtPolicy {
    InDoubtPolicy {
        after: Duration::from_millis(after_ms),
        takeover,
    }
}

const WINDOW: Duration = Duration::from_secs(3600);

/// R56: a claim whose run was never recorded is in doubt, then taken over; a
/// submitter whose confirm comes after the takeover loses cleanly.
#[tokio::test]
async fn an_abandoned_idempotency_claim_is_taken_over_and_the_slow_submitter_loses() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "c.db", Duration::from_secs(60), "a").await;
    let first = h
        .claim_idempotency_confirmed("k", "fp", "run1", WINDOW, policy(60_000, true))
        .await
        .unwrap();
    assert_eq!(first, Claim::Fresh);
    // Inside the window: in doubt, not a 404 and not a takeover.
    let again = h
        .claim_idempotency_confirmed("k", "fp", "run2", WINDOW, policy(60_000, true))
        .await
        .unwrap();
    assert_eq!(again, Claim::InDoubt("run1".into()));
    // Past the window but a member lacks the capability: still in doubt.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let gated = h
        .claim_idempotency_confirmed("k", "fp", "run2", WINDOW, policy(5, false))
        .await
        .unwrap();
    assert_eq!(gated, Claim::InDoubt("run1".into()));
    // Taken over.
    let took = h
        .claim_idempotency_confirmed("k", "fp", "run2", WINDOW, policy(5, true))
        .await
        .unwrap();
    assert_eq!(took, Claim::Fresh);
    // The slow first submitter now loses: nothing is written for run1.
    let slow = h
        .insert_new_confirming(&run("run1", RunStatus::Pending), Some("k"))
        .await
        .unwrap();
    assert_eq!(slow, AdmitOutcome::ClaimLost);
    assert!(h.get("run1").await.unwrap().is_none());
    let winner = h
        .insert_new_confirming(&run("run2", RunStatus::Pending), Some("k"))
        .await
        .unwrap();
    assert_eq!(winner, AdmitOutcome::Inserted);
    // A replay finds the one run.
    let replay = h
        .claim_idempotency_confirmed("k", "fp", "run3", WINDOW, policy(5, true))
        .await
        .unwrap();
    assert_eq!(replay, Claim::Replay("run2".into()));
}

/// R56: if the submitter confirms first, a takeover attempt changes nothing.
#[tokio::test]
async fn a_confirmed_claim_cannot_be_taken_over() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "c.db", Duration::from_secs(60), "a").await;
    h.claim_idempotency_confirmed("k", "fp", "run1", WINDOW, policy(5, true))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        h.insert_new_confirming(&run("run1", RunStatus::Pending), Some("k"))
            .await
            .unwrap(),
        AdmitOutcome::Inserted
    );
    let other = h
        .claim_idempotency_confirmed("k", "fp", "run2", WINDOW, policy(0, true))
        .await
        .unwrap();
    assert_eq!(other, Claim::Replay("run1".into()));
}

/// R56 (G2): a confirmed claim whose run retention removed, and a claim
/// written before confirmation existed, are never taken over.
#[tokio::test]
async fn a_claim_whose_run_was_removed_is_never_taken_over() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "c.db", Duration::from_secs(60), "a").await;
    h.claim_idempotency_confirmed("k", "fp", "run1", WINDOW, policy(5, true))
        .await
        .unwrap();
    h.insert_new_confirming(&run("run1", RunStatus::Pending), Some("k"))
        .await
        .unwrap();
    sqlx::query("DELETE FROM faucet_serve_runs WHERE run_id = 'run1'")
        .execute(&raw(&dir, "c.db").await)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let r = h
        .claim_idempotency_confirmed("k", "fp", "run2", WINDOW, policy(5, true))
        .await
        .unwrap();
    assert_eq!(r, Claim::RunRemoved("run1".into()));

    // A claim with no phase (an older binary's) behaves the same.
    h.claim_idempotency_confirmed("legacy", "fp", "run8", WINDOW, policy(5, true))
        .await
        .unwrap();
    sqlx::query("UPDATE faucet_serve_idem SET phase = NULL WHERE key = 'legacy'")
        .execute(&raw(&dir, "c.db").await)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let r = h
        .claim_idempotency_confirmed("legacy", "fp", "run9", WINDOW, policy(5, true))
        .await
        .unwrap();
    assert_eq!(r, Claim::RunRemoved("run8".into()));
}

#[test]
fn claim_tokens_are_unique() {
    assert_ne!(ClaimToken::mint(), ClaimToken::mint());
}
