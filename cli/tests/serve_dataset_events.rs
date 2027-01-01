//! Dataset-update events (#1184) on the SQL history (SQLite stands in for
//! both dialects, which share one macro) and on the in-memory history: events
//! are written inside the terminal transaction in commit order, every terminal
//! writer decides them, shards sum per dataset, retention and tenant deletion
//! take them with their runs, and the upgrade sweep recovers what a release
//! without them finalized.
#![cfg(feature = "serve-history-sqlite")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use chrono::{Duration as ChronoDuration, Utc};
use faucet_cli::serve::history::memory::MemoryHistory;
use faucet_cli::serve::history::sqlite::SqliteHistory;
use faucet_cli::serve::history::{
    DatasetWrite, EventScope, Fence, InvocationRecord, InvocationStatus, NewestEvents, RunHistory,
    RunRecord, RunStatus, ShardInsert, ShardOutcome,
};
use std::collections::BTreeMap;
use std::time::Duration;

async fn store_with(
    dir: &tempfile::TempDir,
    file: &str,
    lease: Duration,
    id: &str,
) -> SqliteHistory {
    let path = dir.path().join(file);
    SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(3600),
        lease,
        id.to_string(),
    )
    .await
    .expect("connect sqlite history")
}

async fn store(dir: &tempfile::TempDir, file: &str) -> SqliteHistory {
    store_with(dir, file, Duration::from_secs(3600), "i1").await
}

fn rec(id: &str, status: RunStatus) -> RunRecord {
    let mut r = RunRecord::queued(id.into(), None, BTreeMap::new(), None, Utc::now());
    r.status = status;
    if status.is_terminal() {
        r.finished_at = Some(Utc::now());
    }
    r
}

fn write(id: &str, records: u64) -> DatasetWrite {
    DatasetWrite {
        dataset_id: id.into(),
        dataset_uri: format!("file://{id}"),
        records,
        quarantined: 0,
    }
}

/// A succeeded invocation that names its dataset itself (a topology node).
fn inv(row: &str, w: DatasetWrite) -> InvocationRecord {
    InvocationRecord {
        row_id: row.into(),
        parent_record_key: None,
        run_id: None,
        records_written: w.records as usize,
        duration_ms: 1,
        error: None,
        usage: None,
        batches: None,
        source_lag: None,
        rows: None,
        skipped: false,
        status: Some(InvocationStatus::Succeeded),
        feed_error: None,
        dataset: Some(w),
    }
}

/// A succeeded invocation whose dataset only its usage record names, as a
/// run an earlier release finalized stores it.
fn usage_inv(row: &str, id: &str, records: usize, dlq: u64) -> InvocationRecord {
    use faucet_cli::usage::{PricingSpec, RecordIdentity, build_record};
    use faucet_core::usage::UsageSnapshot;
    let usage = build_record(
        RecordIdentity {
            run_id: "x",
            pipeline: "p",
            row,
            source_kind: "csv",
            sink_kind: "jsonl",
            dataset_id: Some(id.into()),
            dataset_uri: Some(format!("file://{id}")),
        },
        UsageSnapshot {
            records_written: records as u64,
            dlq_records_written: dlq,
            ..Default::default()
        },
        5,
        false,
        &PricingSpec::default(),
        Utc::now(),
    );
    InvocationRecord {
        usage: Some(usage),
        dataset: None,
        records_written: records,
        ..inv(row, write(id, 0))
    }
}

const SERVER: EventScope = EventScope {
    server: true,
    tenants: Vec::new(),
};

fn ids(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_string()).collect()
}

async fn raw(dir: &tempfile::TempDir, file: &str) -> sqlx::SqliteConnection {
    use sqlx::Connection as _;
    sqlx::SqliteConnection::connect(&format!("sqlite:{}", dir.path().join(file).display()))
        .await
        .unwrap()
}

async fn marker(conn: &mut sqlx::SqliteConnection, run: &str) -> Option<String> {
    sqlx::query_scalar("SELECT dataset_events_at FROM faucet_serve_runs WHERE run_id = ?")
        .bind(run)
        .fetch_one(conn)
        .await
        .unwrap()
}

/// Run the same scenario on any history: events come back in commit order,
/// filtered by dataset and scope, and a run that wrote nothing leaves none.
async fn order_and_scope(h: &dyn RunHistory) {
    let mut a = rec("a", RunStatus::Completed);
    a.invocations = vec![inv("r1", write("d1", 5)), inv("r2", write("d2", 1))];
    let mut b = rec("b", RunStatus::Completed);
    b.tenant = Some("acme".into());
    b.invocations = vec![inv("r1", write("d1", 7))];
    let c = rec("c", RunStatus::Completed);
    for r in [&a, &b, &c] {
        h.upsert(&rec(&r.run_id, RunStatus::Running)).await.unwrap();
        assert!(h.finalize_owned(r).await.unwrap());
    }
    let server = h
        .dataset_events_after(&ids(&["d1", "d2"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        server
            .iter()
            .map(|e| (e.seq, e.run_id.as_str(), e.dataset_id.as_str()))
            .collect::<Vec<_>>(),
        vec![(1, "a", "d1"), (2, "a", "d2")],
        "the tenant's event is not a server event, and run c wrote nothing"
    );
    assert_eq!(server[0].records, 5);
    assert_eq!(server[0].run_status, RunStatus::Completed);
    let both = EventScope {
        server: true,
        tenants: vec!["acme".into()],
    };
    let all = h
        .dataset_events_after(&ids(&["d1"]), &both, 0, 10)
        .await
        .unwrap();
    assert_eq!(all.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 3]);
    assert_eq!(all[1].tenant.as_deref(), Some("acme"));
    let past = h
        .dataset_events_after(&ids(&["d1"]), &both, 1, 10)
        .await
        .unwrap();
    assert_eq!(past.len(), 1);
    assert_eq!(
        h.dataset_events_after(&ids(&["d1"]), &both, 0, 1)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        h.dataset_events_after(&[], &both, 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        h.dataset_events_after(&ids(&["d1"]), &EventScope::default(), 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(h.dataset_events_newest_seq().await.unwrap(), 3);
    assert_eq!(h.dataset_events_oldest_seq().await.unwrap(), Some(1));
}

#[tokio::test]
async fn sql_events_come_back_in_commit_order_filtered_by_dataset_and_scope() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "order.db").await;
    order_and_scope(&h).await;
}

#[tokio::test]
async fn memory_events_come_back_in_commit_order_filtered_by_dataset_and_scope() {
    order_and_scope(&MemoryHistory::new(Duration::from_secs(60))).await;
}

/// The newest qualifying event per dataset past its used seq, and the filters
/// a trigger applies: size, quarantine, completed-only, rolled back.
async fn newest_qualifying(h: &dyn RunHistory) {
    let mut ok = rec("ok", RunStatus::Completed);
    let mut dlq = rec("dlq", RunStatus::Completed);
    let mut failed = rec("failed", RunStatus::Failed);
    let mut tiny = rec("tiny", RunStatus::Completed);
    ok.invocations = vec![inv("r", write("d", 10))];
    let mut w = write("d", 10);
    w.quarantined = 4;
    dlq.invocations = vec![inv("r", w)];
    failed.invocations = vec![inv("r", write("d", 10))];
    tiny.invocations = vec![inv("r", write("d", 0))];
    for r in [&ok, &dlq, &failed, &tiny] {
        h.upsert(&rec(&r.run_id, RunStatus::Running)).await.unwrap();
        h.finalize_owned(r).await.unwrap();
    }
    let q = |used: i64, min: u64, quar: u64, completed_only: bool| NewestEvents {
        datasets: vec![("d".into(), used)],
        scope: SERVER,
        min_records: min,
        max_quarantined: quar,
        completed_only,
        not_before: None,
        oldest_floor: None,
    };
    let run = |events: Vec<faucet_cli::serve::history::DatasetEvent>| {
        events.into_iter().map(|e| e.run_id).collect::<Vec<_>>()
    };
    // Newest of any kind, then without empty runs, then without quarantine.
    assert_eq!(
        run(h
            .dataset_events_newest(&q(0, 0, u64::MAX, false))
            .await
            .unwrap()),
        vec!["tiny"]
    );
    assert_eq!(
        run(h
            .dataset_events_newest(&q(0, 1, u64::MAX, false))
            .await
            .unwrap()),
        vec!["failed"]
    );
    assert_eq!(
        run(h
            .dataset_events_newest(&q(0, 1, u64::MAX, true))
            .await
            .unwrap()),
        vec!["dlq"]
    );
    assert_eq!(
        run(h.dataset_events_newest(&q(0, 1, 0, true)).await.unwrap()),
        vec!["ok"]
    );
    // Past the used seq nothing is left; a rolled-back run no longer counts.
    assert!(
        h.dataset_events_newest(&q(4, 0, u64::MAX, false))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(h.mark_run_rolled_back("ok").await.unwrap(), 1);
    assert!(
        h.dataset_events_newest(&q(0, 1, 0, true))
            .await
            .unwrap()
            .is_empty()
    );
}

/// A join's wait counts from its oldest unused update inside the window: an
/// older leftover is not that update (#1190, DSTRIG-L8).
async fn oldest_unused_inside_the_window(h: &dyn RunHistory) {
    // An event is stamped when it is recorded (the store's clock, not the
    // run's own finish time), so two events are given a real gap between them
    // and the window floor is put in it.
    let mut old = rec("old", RunStatus::Completed);
    let mut new = rec("new", RunStatus::Completed);
    old.invocations = vec![inv("r", write("d", 10))];
    new.invocations = vec![inv("r", write("d", 10))];
    h.upsert(&rec("old", RunStatus::Running)).await.unwrap();
    h.finalize_owned(&old).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let between = Utc::now();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    h.upsert(&rec("new", RunStatus::Running)).await.unwrap();
    h.finalize_owned(&new).await.unwrap();
    let q = |floor| NewestEvents {
        datasets: vec![("d".into(), 0)],
        scope: SERVER,
        min_records: 0,
        max_quarantined: u64::MAX,
        completed_only: true,
        not_before: None,
        oldest_floor: floor,
    };
    let unfloored = h.dataset_events_unused(&q(None)).await.unwrap();
    assert_eq!(unfloored[0].newest.run_id, "new");
    assert!(
        unfloored[0].oldest_at < between,
        "the oldest update is the old one"
    );
    let floored = h.dataset_events_unused(&q(Some(between))).await.unwrap();
    assert!(
        floored[0].oldest_at > between,
        "the update before the floor is not the oldest update of the window"
    );
    assert_eq!(floored[0].waiting, 2, "the backlog still counts both");
    // Nothing inside the window: the newest stands in, as without a floor
    // when only one update waits.
    let none = h
        .dataset_events_unused(&q(Some(Utc::now() + ChronoDuration::hours(1))))
        .await
        .unwrap();
    assert_eq!(none[0].oldest_at, none[0].newest.finished_at);
}

/// The run list's dataset filter finds a topology run (its invocations name
/// the dataset they wrote, with no usage record) and one whose dataset id is
/// derived from a URI, as the event store does (#1190, DSTRIG-L3).
async fn dataset_filter_finds_every_run_the_events_name(h: &dyn RunHistory) {
    use faucet_cli::serve::history::ListFilter;
    let mut topo = rec("topo", RunStatus::Completed);
    topo.invocations = vec![inv("node", write("d-topo", 3))];
    let mut matrix = rec("matrix", RunStatus::Completed);
    matrix.invocations = vec![usage_inv("row", "d-matrix", 4, 0)];
    let mut other = rec("other", RunStatus::Completed);
    other.invocations = vec![inv("node", write("d-other", 1))];
    for r in [&topo, &matrix, &other] {
        h.upsert(&rec(&r.run_id, RunStatus::Running)).await.unwrap();
        h.finalize_owned(r).await.unwrap();
    }
    let found = |id: &str| {
        let id = id.to_string();
        async move {
            h.list(&ListFilter {
                limit: 10,
                dataset_id: Some(id),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .map(|r| r.run_id)
            .collect::<Vec<_>>()
        }
    };
    assert_eq!(found("d-topo").await, vec!["topo"]);
    assert_eq!(found("d-matrix").await, vec!["matrix"]);
    assert!(found("d-nothing").await.is_empty());
}

#[tokio::test]
async fn sql_dataset_filter_finds_topology_and_matrix_runs() {
    let dir = tempfile::tempdir().unwrap();
    dataset_filter_finds_every_run_the_events_name(&store(&dir, "filter.db").await).await;
}

#[tokio::test]
async fn memory_dataset_filter_finds_topology_and_matrix_runs() {
    dataset_filter_finds_every_run_the_events_name(&MemoryHistory::new(Duration::from_secs(60)))
        .await;
}

#[tokio::test]
async fn sql_oldest_unused_update_is_found_inside_the_window() {
    let dir = tempfile::tempdir().unwrap();
    oldest_unused_inside_the_window(&store(&dir, "floor.db").await).await;
}

#[tokio::test]
async fn memory_oldest_unused_update_is_found_inside_the_window() {
    oldest_unused_inside_the_window(&MemoryHistory::new(Duration::from_secs(60))).await;
}

#[tokio::test]
async fn sql_newest_qualifying_event_honours_the_trigger_filters() {
    let dir = tempfile::tempdir().unwrap();
    newest_qualifying(&store(&dir, "newest.db").await).await;
}

#[tokio::test]
async fn memory_newest_qualifying_event_honours_the_trigger_filters() {
    newest_qualifying(&MemoryHistory::new(Duration::from_secs(60))).await;
}

/// A run that failed still leaves the datasets its succeeded invocations
/// wrote, with its own status; a failed invocation leaves nothing.
#[tokio::test]
async fn a_failed_run_records_what_its_succeeded_invocations_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "failed.db").await;
    let mut r = rec("f", RunStatus::Failed);
    let mut bad = inv("bad", write("lost", 3));
    bad.status = Some(InvocationStatus::Failed);
    bad.error = Some("boom".into());
    r.invocations = vec![inv("good", write("kept", 3)), bad];
    h.upsert(&rec("f", RunStatus::Running)).await.unwrap();
    assert!(h.finalize_owned(&r).await.unwrap());
    let ev = h
        .dataset_events_after(&ids(&["kept", "lost"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 1);
    assert_eq!(
        (ev[0].dataset_id.as_str(), ev[0].run_status),
        ("kept", RunStatus::Failed)
    );
}

/// Several rows writing one dataset are one event, summed; the dataset a
/// usage record names counts like a recorded one, with its quarantine count.
#[tokio::test]
async fn rows_of_one_dataset_sum_into_one_event_and_usage_names_a_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "sum.db").await;
    let mut r = rec("s", RunStatus::Completed);
    r.invocations = vec![usage_inv("a", "d", 3, 1), usage_inv("b", "d", 4, 2)];
    h.upsert(&rec("s", RunStatus::Running)).await.unwrap();
    h.finalize_owned(&r).await.unwrap();
    let ev = h
        .dataset_events_after(&ids(&["d"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 1);
    assert_eq!((ev[0].records, ev[0].quarantined), (7, 3));
}

/// The sequence is numbered by the counter and a repeated (run, dataset) is
/// ignored: a write listing one dataset twice leaves one event.
#[tokio::test]
async fn a_repeated_run_and_dataset_leaves_one_event() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "dup.db").await;
    let r = rec("d", RunStatus::Completed);
    h.upsert(&rec("d", RunStatus::Running)).await.unwrap();
    assert!(
        h.finalize_owned_with(&r, &[write("x", 1), write("x", 2)])
            .await
            .unwrap()
    );
    let ev = h
        .dataset_events_after(&ids(&["x"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].records, 1, "the first insert wins");
}

/// The status-only write carries the datasets a held record could not.
#[tokio::test]
async fn a_status_only_finalize_records_the_datasets_it_is_given() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "status.db").await;
    h.upsert(&rec("st", RunStatus::Running)).await.unwrap();
    let done = h
        .finalize_status_owned(
            "st",
            RunStatus::Completed,
            Utc::now(),
            None,
            Fence::Unclaimed,
            &[write("x", 9)],
        )
        .await
        .unwrap();
    assert!(done.is_some());
    let ev = h
        .dataset_events_after(&ids(&["x"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!((ev.len(), ev[0].records), (1, 9));
    let mem = MemoryHistory::new(Duration::from_secs(60));
    mem.upsert(&rec("st", RunStatus::Running)).await.unwrap();
    mem.finalize_status_owned(
        "st",
        RunStatus::Completed,
        Utc::now(),
        None,
        Fence::Unclaimed,
        &[write("x", 9)],
    )
    .await
    .unwrap();
    assert_eq!(
        mem.dataset_events_after(&ids(&["x"]), &SERVER, 0, 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// Every terminal writer decides a run's events: the ones with datasets leave
/// them, the ones without (cancel, orphan recovery, poison, a pending run
/// failed) still stamp the run so the upgrade sweep does not revisit it.
#[tokio::test]
async fn every_terminal_writer_decides_the_runs_events() {
    let dir = tempfile::tempdir().unwrap();
    let h = store_with(&dir, "writers.db", Duration::from_millis(50), "w").await;
    let mut conn = raw(&dir, "writers.db").await;

    // finalize_owned
    let mut done = rec("done", RunStatus::Completed);
    done.invocations = vec![inv("r", write("d", 1))];
    h.upsert(&rec("done", RunStatus::Running)).await.unwrap();
    h.finalize_owned(&done).await.unwrap();
    assert!(marker(&mut conn, "done").await.is_some());

    // cancel_pending
    let mut p = rec("cancel", RunStatus::Pending);
    p.config_body = Some("x".into());
    h.upsert(&p).await.unwrap();
    assert!(h.cancel_pending("cancel").await.unwrap());
    assert!(marker(&mut conn, "cancel").await.is_some());

    // fail_pending
    let mut p = rec("failpending", RunStatus::Pending);
    p.config_body = Some("x".into());
    h.upsert(&p).await.unwrap();
    let mut failed = p.clone();
    failed.status = RunStatus::Failed;
    failed.finished_at = Some(Utc::now());
    assert!(h.fail_pending(&failed).await.unwrap());
    assert!(marker(&mut conn, "failpending").await.is_some());

    // recover_orphans: a running run whose lease expired
    h.upsert(&rec("orphan", RunStatus::Running)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(h.recover_orphans().await.unwrap() >= 1);
    assert!(marker(&mut conn, "orphan").await.is_some());

    // The only events are the finalized run's.
    assert_eq!(h.dataset_events_newest_seq().await.unwrap(), 1);

    // A run still running is undecided.
    h.upsert(&rec("live", RunStatus::Running)).await.unwrap();
    assert!(marker(&mut conn, "live").await.is_none());
}

/// A sharded parent emits the union of its shards, summed per dataset, whichever
/// way it is finalized; a shard cancelled before it ran counts as writing none.
#[tokio::test]
async fn a_sharded_parent_emits_the_union_of_its_shards() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "shards.db").await;
    let mut parent = rec("p", RunStatus::Sharded);
    parent.config_body = Some("version: 1".into());
    h.upsert(&parent).await.unwrap();
    let shard = |id: &str| ShardInsert {
        shard_id: id.into(),
        descriptor: serde_json::Value::Null,
        size_estimate: None,
    };
    h.insert_shards("p", &[shard("0"), shard("1"), shard("2")])
        .await
        .unwrap();
    let pools = faucet_cli::serve::pools::default_only();
    let held = h.claim_shards(2, &pools).await.unwrap();
    assert_eq!(held.len(), 2);
    for (i, c) in held.iter().enumerate() {
        let datasets = if i == 0 {
            vec![write("a", 3)]
        } else {
            vec![write("a", 4), write("b", 1)]
        };
        assert!(
            h.finalize_shard_with(
                "p",
                &c.shard_id,
                ShardOutcome::Completed,
                Fence::Claimed(&c.claim),
                &datasets
            )
            .await
            .unwrap()
        );
    }
    // The third shard never ran: the run is cancelled and it is cancelled.
    h.request_cancel("p").await.unwrap();
    assert_eq!(h.shard_progress("p").await.unwrap().cancelled, 1);
    assert!(
        h.finalize_sharded_parent("p", RunStatus::Cancelled, Utc::now(), None)
            .await
            .unwrap()
    );
    let ev = h
        .dataset_events_after(&ids(&["a", "b"]), &SERVER, 0, 10)
        .await
        .unwrap();
    let got: Vec<(&str, u64, RunStatus)> = ev
        .iter()
        .map(|e| (e.dataset_id.as_str(), e.records, e.run_status))
        .collect();
    assert_eq!(
        got,
        vec![
            ("a", 7, RunStatus::Cancelled),
            ("b", 1, RunStatus::Cancelled)
        ]
    );
    let mut conn = raw(&dir, "shards.db").await;
    assert!(marker(&mut conn, "p").await.is_some());
}

/// A shard finalized by a release that records no datasets leaves its column
/// NULL: the parent then emits nothing (and says so), but is still decided.
#[tokio::test]
async fn a_parent_with_a_shard_from_an_older_release_emits_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "unknown.db").await;
    let mut parent = rec("p", RunStatus::Sharded);
    parent.config_body = Some("version: 1".into());
    h.upsert(&parent).await.unwrap();
    let shard = |id: &str| ShardInsert {
        shard_id: id.into(),
        descriptor: serde_json::Value::Null,
        size_estimate: None,
    };
    h.insert_shards("p", &[shard("0"), shard("1")])
        .await
        .unwrap();
    let pools = faucet_cli::serve::pools::default_only();
    for c in h.claim_shards(2, &pools).await.unwrap() {
        h.finalize_shard_with(
            "p",
            &c.shard_id,
            ShardOutcome::Completed,
            Fence::Claimed(&c.claim),
            &[write("a", 3)],
        )
        .await
        .unwrap();
    }
    let mut conn = raw(&dir, "unknown.db").await;
    sqlx::query("UPDATE faucet_serve_shards SET datasets = NULL WHERE shard_id = '1'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        h.finalize_sharded_parent("p", RunStatus::Completed, Utc::now(), None)
            .await
            .unwrap()
    );
    assert!(
        h.dataset_events_after(&ids(&["a"]), &SERVER, 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        marker(&mut conn, "p").await.is_some(),
        "still decided, so never swept"
    );
}

/// Retention takes a purged run's events with it and remembers the highest
/// sequence it removed; deleting a tenant takes the tenant's events.
#[tokio::test]
async fn purge_and_tenant_deletion_take_the_events() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "purge.db").await;
    let mut old = rec("old", RunStatus::Completed);
    old.finished_at = Some(Utc::now() - ChronoDuration::days(3));
    old.invocations = vec![inv("r", write("d", 1))];
    let mut fresh = rec("fresh", RunStatus::Completed);
    fresh.invocations = vec![inv("r", write("d", 2))];
    let mut acme = rec("acme", RunStatus::Completed);
    acme.tenant = Some("acme".into());
    acme.invocations = vec![inv("r", write("d", 3))];
    for r in [&old, &fresh, &acme] {
        h.upsert(&rec(&r.run_id, RunStatus::Running)).await.unwrap();
        h.finalize_owned(r).await.unwrap();
    }
    let both = EventScope {
        server: true,
        tenants: vec!["acme".into()],
    };
    assert_eq!(
        h.dataset_events_after(&ids(&["d"]), &both, 0, 10)
            .await
            .unwrap()
            .len(),
        3
    );
    h.purge_expired(Duration::from_secs(24 * 3600))
        .await
        .unwrap();
    let left = h
        .dataset_events_after(&ids(&["d"]), &both, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        left.iter().map(|e| e.run_id.as_str()).collect::<Vec<_>>(),
        vec!["fresh", "acme"]
    );
    assert_eq!(h.dataset_events_oldest_seq().await.unwrap(), Some(2));
    assert_eq!(
        h.meta_get("dataset_events_purged_through")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
    h.tenant_delete("acme").await.unwrap();
    let left = h
        .dataset_events_after(&ids(&["d"]), &both, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        left.iter().map(|e| e.run_id.as_str()).collect::<Vec<_>>(),
        vec!["fresh"]
    );

    let mem = MemoryHistory::new(Duration::from_secs(60));
    for r in [&old, &fresh, &acme] {
        mem.finalize_owned(r).await.unwrap();
    }
    mem.purge_expired(Duration::from_secs(24 * 3600))
        .await
        .unwrap();
    assert_eq!(mem.dataset_events_oldest_seq().await.unwrap(), Some(2));
    mem.tenant_delete("acme").await.unwrap();
    assert_eq!(
        mem.dataset_events_after(&ids(&["d"]), &both, 0, 10)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// The migration records when events began, once; an old release's completions
/// since then are recovered by the sweep, and nothing before it is.
#[tokio::test]
async fn the_sweep_records_the_events_a_release_without_them_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "sweep.db").await;
    let since = h
        .meta_get("dataset_events_since")
        .await
        .unwrap()
        .expect("written by the migration");
    // Reconnecting never moves it.
    drop(h);
    let h = store(&dir, "sweep.db").await;
    assert_eq!(
        h.meta_get("dataset_events_since").await.unwrap(),
        Some(since)
    );

    // An older release finalizes a completed run: a terminal record written
    // without events or marker, as its `upsert` does.
    let mut old_release = rec("old-release", RunStatus::Completed);
    old_release.invocations = vec![usage_inv("r", "d", 8, 2)];
    h.upsert(&old_release).await.unwrap();
    // One that finished before the upgrade is never replayed.
    let mut before = rec("before", RunStatus::Completed);
    before.finished_at = Some(Utc::now() - ChronoDuration::days(1));
    before.invocations = vec![usage_inv("r", "d", 1, 0)];
    h.upsert(&before).await.unwrap();
    // A DLQ replay is marked and leaves no event.
    let mut replay = rec("replay", RunStatus::Completed);
    replay.labels.insert("dlq_replay".into(), "true".into());
    replay.invocations = vec![usage_inv("r", "d", 5, 0)];
    h.upsert(&replay).await.unwrap();
    // A sharded parent an older release finalized: its shards' datasets are
    // the union.
    let mut sharded = rec("sharded", RunStatus::Sharded);
    sharded.config_body = Some("version: 1".into());
    h.upsert(&sharded).await.unwrap();
    h.insert_shards(
        "sharded",
        &[ShardInsert {
            shard_id: "0".into(),
            descriptor: serde_json::Value::Null,
            size_estimate: None,
        }],
    )
    .await
    .unwrap();
    let pools = faucet_cli::serve::pools::default_only();
    let c = h.claim_shards(1, &pools).await.unwrap().remove(0);
    h.finalize_shard_with(
        "sharded",
        "0",
        ShardOutcome::Completed,
        Fence::Claimed(&c.claim),
        &[write("s", 6)],
    )
    .await
    .unwrap();
    let mut done = h.get("sharded").await.unwrap().unwrap();
    done.status = RunStatus::Completed;
    done.finished_at = Some(Utc::now());
    h.upsert(&done).await.unwrap();

    let mut conn = raw(&dir, "sweep.db").await;
    assert!(marker(&mut conn, "old-release").await.is_none());
    assert_eq!(h.reconcile_dataset_events(10).await.unwrap(), 3);
    for settled in ["old-release", "replay", "sharded"] {
        assert!(marker(&mut conn, settled).await.is_some(), "{settled}");
    }
    assert!(
        marker(&mut conn, "before").await.is_none(),
        "history before the upgrade stays as it is"
    );
    let ev = h
        .dataset_events_after(&ids(&["d", "s"]), &SERVER, 0, 10)
        .await
        .unwrap();
    let got: Vec<(&str, &str, u64, u64)> = ev
        .iter()
        .map(|e| {
            (
                e.run_id.as_str(),
                e.dataset_id.as_str(),
                e.records,
                e.quarantined,
            )
        })
        .collect();
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got.contains(&("old-release", "d", 8, 2)));
    assert!(got.contains(&("sharded", "s", 6, 0)));
    assert_eq!(
        h.reconcile_dataset_events(10).await.unwrap(),
        0,
        "settled runs are not revisited"
    );
}

/// Two instances sweeping at once settle a run once: the marker decides.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_sweeping_instances_record_a_run_once() {
    let dir = tempfile::tempdir().unwrap();
    let a = std::sync::Arc::new(store(&dir, "race.db").await);
    let b = std::sync::Arc::new(store_with(&dir, "race.db", Duration::from_secs(3600), "i2").await);
    for i in 0..5 {
        let mut r = rec(&format!("r{i}"), RunStatus::Completed);
        r.invocations = vec![usage_inv("r", "d", 1, 0)];
        a.upsert(&r).await.unwrap();
    }
    let (x, y) = {
        let (a, b) = (a.clone(), b.clone());
        let t1 = tokio::spawn(async move { a.reconcile_dataset_events(10).await.unwrap() });
        let t2 = tokio::spawn(async move { b.reconcile_dataset_events(10).await.unwrap() });
        (t1.await.unwrap(), t2.await.unwrap())
    };
    assert_eq!(x + y, 5);
    let ev = a
        .dataset_events_after(&ids(&["d"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 5);
    let mut seqs: Vec<i64> = ev.iter().map(|e| e.seq).collect();
    seqs.sort();
    seqs.dedup();
    assert_eq!(seqs.len(), 5, "every event has its own sequence number");
}

/// A completed run whose body cannot be decoded is decided with no events,
/// so it never holds a place in the window of runs a tick looks at.
#[tokio::test]
async fn an_undecodable_completed_run_is_decided_not_retried() {
    use sqlx::Executor as _;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "undecodable.db").await;
    let mut bad = rec("bad", RunStatus::Completed);
    bad.invocations = vec![usage_inv("r", "d", 1, 0)];
    h.upsert(&bad).await.unwrap();
    let mut good = rec("good", RunStatus::Completed);
    good.invocations = vec![usage_inv("r", "d", 2, 0)];
    h.upsert(&good).await.unwrap();
    let mut conn = raw(&dir, "undecodable.db").await;
    conn.execute("UPDATE faucet_serve_runs SET body = 'not json' WHERE run_id = 'bad'")
        .await
        .unwrap();
    // A window of one: the bad run must not starve the good one behind it.
    let mut settled = 0;
    for _ in 0..3 {
        settled += h.reconcile_dataset_events(1).await.unwrap();
    }
    assert_eq!(settled, 1, "only the decodable run settles with events");
    assert!(marker(&mut conn, "bad").await.is_some(), "decided");
    assert!(marker(&mut conn, "good").await.is_some());
    let ev = h
        .dataset_events_after(&ids(&["d"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        ev.iter().map(|e| e.run_id.as_str()).collect::<Vec<_>>(),
        ["good"]
    );
    assert_eq!(h.reconcile_dataset_events(10).await.unwrap(), 0);
}

/// The upstream-run list filter matches the exact element, with LIKE
/// wildcards in an id inert, on the SQL history.
#[tokio::test]
async fn the_upstream_run_filter_matches_the_exact_element() {
    use faucet_cli::serve::history::ListFilter;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "upstream.db").await;
    for (id, ups) in [
        ("a", vec!["up_1", "up%x"]),
        ("b", vec!["upx1"]),
        ("c", vec![]),
    ] {
        let mut r = rec(id, RunStatus::Completed);
        r.upstream_runs = ups.into_iter().map(String::from).collect();
        // A run a dataset trigger starts always carries its chain depth; the
        // lookup reads the label index instead of every body (#1190,
        // DSTRIG-L20), so the runs here are labelled as triggered ones are.
        if !r.upstream_runs.is_empty() {
            r.labels.insert("trigger_depth".into(), "1".into());
        }
        h.upsert(&r).await.unwrap();
    }
    let find = |u: &str| {
        let h = &h;
        let u = u.to_string();
        async move {
            h.list(&ListFilter {
                limit: 10,
                upstream_run: Some(u),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .map(|r| r.run_id)
            .collect::<Vec<_>>()
        }
    };
    assert_eq!(find("up_1").await, ["a"], "`_` is not a wildcard");
    assert_eq!(find("up%x").await, ["a"], "`%` is not a wildcard");
    assert_eq!(find("upx1").await, ["b"]);
    assert!(find("up").await.is_empty());

    // A run whose label rows are not complete yet is still looked at, so the
    // index never hides one; and unlabelled runs do not cost a body scan.
    let mut late = rec("late", RunStatus::Completed);
    late.upstream_runs = vec!["late_up".into()];
    h.upsert(&late).await.unwrap();
    assert!(
        find("late_up").await.is_empty(),
        "complete label rows without the depth label: not a triggered run"
    );
    use sqlx::Executor as _;
    let mut conn = raw(&dir, "upstream.db").await;
    conn.execute("UPDATE faucet_serve_runs SET labels_v = NULL WHERE run_id = 'late'")
        .await
        .unwrap();
    assert_eq!(find("late_up").await, ["late"]);
}

/// The in-memory history, like the SQL table, keeps the first write of a
/// (run, dataset) pair and ignores a repeat of it.
#[tokio::test]
async fn memory_ignores_a_repeated_run_and_dataset() {
    let h = MemoryHistory::new(Duration::from_secs(60));
    let r = rec("d", RunStatus::Completed);
    assert!(
        h.finalize_owned_with(&r, &[write("x", 1), write("x", 2)])
            .await
            .unwrap()
    );
    let ev = h
        .dataset_events_after(&ids(&["x"]), &SERVER, 0, 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].records, 1, "the first insert wins");
    assert_eq!(h.dataset_events_newest_seq().await.unwrap(), 1);
}

/// A scope naming neither the server nor a tenant selects nothing, on either
/// history, whatever events exist.
#[tokio::test]
async fn an_empty_scope_selects_no_events() {
    let none = EventScope {
        server: false,
        tenants: Vec::new(),
    };
    let dir = tempfile::tempdir().unwrap();
    let sql = store(&dir, "empty-scope.db").await;
    let mem = MemoryHistory::new(Duration::from_secs(60));
    for h in [&sql as &dyn RunHistory, &mem as &dyn RunHistory] {
        h.upsert(&rec("s", RunStatus::Running)).await.unwrap();
        let r = rec("s", RunStatus::Completed);
        assert!(h.finalize_owned_with(&r, &[write("x", 1)]).await.unwrap());
        assert_eq!(
            h.dataset_events_after(&ids(&["x"]), &SERVER, 0, 10)
                .await
                .unwrap()
                .len(),
            1,
            "the event exists for the server scope"
        );
        assert!(
            h.dataset_events_after(&ids(&["x"]), &none, 0, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

/// A shard's stored datasets that do not decode are as unknown as a missing
/// column; a well-formed list is known.
#[test]
fn undecodable_shard_datasets_read_as_unknown() {
    use faucet_cli::serve::history::sql::{ShardDatasets, decode_shard_datasets};
    assert!(matches!(
        decode_shard_datasets(None),
        ShardDatasets::Unknown
    ));
    assert!(matches!(
        decode_shard_datasets(Some("not json")),
        ShardDatasets::Unknown
    ));
    match decode_shard_datasets(Some(
        r#"[{"dataset_id":"x","dataset_uri":"file://x","records":3,"quarantined":0}]"#,
    )) {
        ShardDatasets::Known(list) => {
            assert_eq!(list.len(), 1);
            assert_eq!(list[0].records, 3);
        }
        ShardDatasets::Unknown => panic!("a well-formed list is known"),
    }
}

/// A second purge keeps the highest sequence any purge removed: the stored
/// mark only moves forward.
#[tokio::test]
async fn a_second_purge_moves_the_purged_mark_forward() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "purge-twice.db").await;
    let finalize_old = |id: &'static str, ds: &'static str| {
        let h = &h;
        async move {
            let mut r = rec(id, RunStatus::Completed);
            r.finished_at = Some(Utc::now() - ChronoDuration::days(3));
            r.invocations = vec![inv("r", write(ds, 1))];
            h.upsert(&rec(id, RunStatus::Running)).await.unwrap();
            h.finalize_owned(&r).await.unwrap();
        }
    };
    finalize_old("old1", "d").await;
    h.purge_expired(Duration::from_secs(24 * 3600))
        .await
        .unwrap();
    assert_eq!(
        h.meta_get("dataset_events_purged_through")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
    finalize_old("old2", "d").await;
    h.purge_expired(Duration::from_secs(24 * 3600))
        .await
        .unwrap();
    assert_eq!(
        h.meta_get("dataset_events_purged_through")
            .await
            .unwrap()
            .as_deref(),
        Some("2"),
        "the second purge advanced the mark past the first"
    );
}
