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

// ── Mixed versions (G10): the previous release's (v10) claim, reclaim-requeue
// and finalize SQL, verbatim, against v11 rows. ───────────────────────────────

const V10_CLAIM_ONE: &str = "UPDATE faucet_serve_runs \
    SET owner = ?, status = 'running', lease_expires_at = ?, body = ? \
    WHERE run_id = ? AND status = 'pending'";
const V10_RECLAIM_REQUEUE: &str = "UPDATE faucet_serve_runs \
    SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
        body = ? \
    WHERE run_id = ? AND status = 'running' \
    AND (lease_expires_at IS NULL OR lease_expires_at < ?)";
const V10_FINALIZE_OWNED: &str = "UPDATE faucet_serve_runs \
    SET status = ?, finished_at = ?, lease_expires_at = ?, body = ? \
    WHERE run_id = ? AND owner = ? \
    AND status NOT IN ('completed','failed','cancelled')";

const LIVE: &str = "9999-01-01T00:00:00.000000Z";
const EXPIRED: &str = "2000-01-01T00:00:00.000000Z";

async fn body_of(pool: &sqlx::SqlitePool, id: &str) -> String {
    use sqlx::Row as _;
    sqlx::query("SELECT body FROM faucet_serve_runs WHERE run_id = ?")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
        .get("body")
}

async fn v10_claim(pool: &sqlx::SqlitePool, owner: &str, id: &str) -> u64 {
    let body = body_of(pool, id).await;
    sqlx::query(V10_CLAIM_ONE)
        .bind(owner)
        .bind(LIVE)
        .bind(body)
        .bind(id)
        .execute(pool)
        .await
        .unwrap()
        .rows_affected()
}

async fn v10_requeue(pool: &sqlx::SqlitePool, id: &str) -> u64 {
    let body = body_of(pool, id).await;
    sqlx::query(V10_RECLAIM_REQUEUE)
        .bind(body)
        .bind(id)
        .bind("9999-06-01T00:00:00.000000Z")
        .execute(pool)
        .await
        .unwrap()
        .rows_affected()
}

async fn v10_finalize(pool: &sqlx::SqlitePool, owner: &str, id: &str) -> u64 {
    let body = body_of(pool, id).await;
    sqlx::query(V10_FINALIZE_OWNED)
        .bind("completed")
        .bind(EXPIRED)
        .bind(LIVE)
        .bind(body)
        .bind(id)
        .bind(owner)
        .execute(pool)
        .await
        .unwrap()
        .rows_affected()
}

async fn expire(pool: &sqlx::SqlitePool, id: &str) {
    sqlx::query("UPDATE faucet_serve_runs SET lease_expires_at = ? WHERE run_id = ?")
        .bind(EXPIRED)
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}

/// An older member's claim, requeue and finalize against rows this binary
/// claims: no two executions can both finalize, no row wedges, and the new
/// reconciler never touches an older member's claim.
#[tokio::test]
async fn the_previous_releases_sql_and_this_one_never_both_finalize() {
    let dir = tempfile::tempdir().unwrap();
    let new = store(&dir, "m.db", Duration::from_secs(3600), "new").await;
    let pool = raw(&dir, "m.db").await;

    // (a) An old member claims (no token); the new reconciler lists nothing,
    // even though the owner id is its own.
    new.upsert(&run("old-claimed", RunStatus::Pending))
        .await
        .unwrap();
    assert_eq!(v10_claim(&pool, "new", "old-claimed").await, 1);
    assert!(new.claims_held().await.unwrap().is_empty());
    // A new-binary fenced write presenting a token never matches it.
    let mut as_new = run("old-claimed", RunStatus::Running);
    as_new.claim = Some(ClaimToken::mint());
    assert!(!new.finalize_owned(&as_new).await.unwrap());
    assert!(!new.release_owned(&as_new).await.unwrap());
    // Its lapsed lease is reclaimed under the old rule (bumped), not wedged.
    expire(&pool, "old-claimed").await;
    let r = new.reclaim_orphans(5).await.unwrap();
    assert_eq!(r.requeued, 1);
    assert_eq!(new.get("old-claimed").await.unwrap().unwrap().attempt, 1);
    // ... and claimable again by the new binary, then done.
    let again = claim_one(&new).await;
    assert_eq!(again.run_id, "old-claimed");
    let mut fin = again.clone();
    fin.status = RunStatus::Completed;
    assert!(new.finalize_owned(&fin).await.unwrap());

    // (b) New claims (T1); its lease lapses; an old member requeues the row
    // (the token stays) and claims it as "old". The new zombie cannot finalize,
    // the old owner can: exactly one finalizer.
    new.upsert(&run("r", RunStatus::Pending)).await.unwrap();
    let t1 = claim_one(&new).await;
    assert_eq!(t1.run_id, "r");
    expire(&pool, "r").await;
    assert_eq!(v10_requeue(&pool, "r").await, 1);
    assert_eq!(v10_claim(&pool, "old", "r").await, 1);
    let mut zombie = t1.clone();
    zombie.status = RunStatus::Completed;
    assert!(!new.finalize_owned(&zombie).await.unwrap(), "zombie loses");
    assert!(!new.start_owned(&t1).await.unwrap());
    assert_eq!(v10_finalize(&pool, "old", "r").await, 1);
    // (the v10 statement keeps the body it was given; the column is the status)
    let status: String =
        sqlx::query_scalar("SELECT status FROM faucet_serve_runs WHERE run_id = 'r'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status, "completed");

    // (c) Requeued again by an old member, re-claimed by the new binary: the
    // fresh token wins, the earlier token and the old owner both lose.
    new.upsert(&run("q", RunStatus::Pending)).await.unwrap();
    let first = claim_one(&new).await;
    expire(&pool, "q").await;
    assert_eq!(v10_requeue(&pool, "q").await, 1);
    let second = claim_one(&new).await;
    assert_ne!(first.claim, second.claim);
    assert_eq!(v10_finalize(&pool, "old", "q").await, 0, "old owner loses");
    let mut stale = first.clone();
    stale.status = RunStatus::Completed;
    assert!(!new.finalize_owned(&stale).await.unwrap());
    let mut live = second.clone();
    live.status = RunStatus::Completed;
    assert!(new.finalize_owned(&live).await.unwrap());
    // Nothing is left running or wedged.
    assert!(new.claims_held().await.unwrap().is_empty());
}

/// R56: every branch of the in-doubt protocol answers `Conflict` when the
/// request's fingerprint is not the claim's.
#[tokio::test]
async fn a_different_fingerprint_conflicts_in_every_claim_state() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "fp.db", Duration::from_secs(60), "a").await;

    // In doubt (run never recorded).
    h.claim_idempotency_confirmed("doubt", "fp", "run1", WINDOW, policy(60_000, true))
        .await
        .unwrap();
    assert_eq!(
        h.claim_idempotency_confirmed("doubt", "other", "run2", WINDOW, policy(60_000, true))
            .await
            .unwrap(),
        Claim::Conflict
    );

    // Recorded run.
    h.claim_idempotency_confirmed("rec", "fp", "run3", WINDOW, policy(5, true))
        .await
        .unwrap();
    h.insert_new_confirming(&run("run3", RunStatus::Pending), Some("rec"))
        .await
        .unwrap();
    assert_eq!(
        h.claim_idempotency_confirmed("rec", "other", "run4", WINDOW, policy(5, true))
            .await
            .unwrap(),
        Claim::Conflict
    );

    // Removed run, and a claim with no phase.
    sqlx::query("DELETE FROM faucet_serve_runs WHERE run_id = 'run3'")
        .execute(&raw(&dir, "fp.db").await)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        h.claim_idempotency_confirmed("rec", "other", "run5", WINDOW, policy(5, true))
            .await
            .unwrap(),
        Claim::Conflict
    );

    // Without a policy a live claim is a replay for its fingerprint and a
    // conflict for another.
    h.claim_idempotency("plain", "fp", "run6", WINDOW)
        .await
        .unwrap();
    assert_eq!(
        h.claim_idempotency("plain", "fp", "run7", WINDOW)
            .await
            .unwrap(),
        Claim::Replay("run6".into())
    );
    assert_eq!(
        h.claim_idempotency("plain", "other", "run7", WINDOW)
            .await
            .unwrap(),
        Claim::Conflict
    );

    // Past the window an expired claim is taken over without a policy.
    assert_eq!(
        h.claim_idempotency("plain", "other", "run8", Duration::ZERO)
            .await
            .unwrap(),
        Claim::Fresh
    );
}

/// R30: the sweep leaves a parent whose shards are not all terminal, and one
/// whose body no longer says `sharded`, untouched.
#[tokio::test]
async fn the_sweep_skips_unfinished_and_already_settled_parents() {
    let dir = tempfile::tempdir().unwrap();
    let a = store(&dir, "sw.db", Duration::from_secs(60), "a").await;
    let shard = || ShardInsert {
        shard_id: "0".into(),
        descriptor: serde_json::Value::Null,
        size_estimate: None,
    };
    // Unfinished: its shard is still pending.
    a.upsert(&run("open", RunStatus::Sharded)).await.unwrap();
    a.insert_shards("open", &[shard()]).await.unwrap();
    // Settled body, stale column.
    a.upsert(&run("stale", RunStatus::Sharded)).await.unwrap();
    a.insert_shards("stale", &[shard()]).await.unwrap();
    let c = a.claim_shards(5, &pools()).await.unwrap();
    let mine = c.iter().find(|c| c.run_id == "stale").unwrap();
    assert!(
        a.finalize_shard(
            "stale",
            "0",
            ShardOutcome::Completed,
            Fence::Claimed(&mine.claim)
        )
        .await
        .unwrap()
    );
    let mut body = a.get("stale").await.unwrap().unwrap();
    body.status = RunStatus::Completed;
    sqlx::query("UPDATE faucet_serve_runs SET body = ? WHERE run_id = 'stale'")
        .bind(serde_json::to_string(&body).unwrap())
        .execute(&raw(&dir, "sw.db").await)
        .await
        .unwrap();
    let done = a
        .finalize_completed_sharded_parents_records()
        .await
        .unwrap();
    assert!(done.is_empty());
}
