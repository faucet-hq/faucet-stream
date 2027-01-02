//! SQLite run-history backend integration tests (Phase 5, #127). SQLite is
//! embedded, so these exercise the *shared* SQL machinery (`history::sql`) used
//! by the Postgres backend too — against a real database file, no server needed.
//! Requires the `serve-history-sqlite` feature.
#![cfg(feature = "serve-history-sqlite")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use chrono::{Duration as ChronoDuration, Utc};
use faucet_cli::serve::history::InstanceHeartbeat;
use faucet_cli::serve::history::sqlite::SqliteHistory;
use faucet_cli::serve::history::{
    Claim, DeleteOutcome, ListFilter, RunHistory, RunRecord, RunStatus,
};
use std::collections::BTreeMap;
use std::time::Duration;

async fn store(dir: &tempfile::TempDir, file: &str) -> SqliteHistory {
    store_with(dir, file, Duration::from_secs(3600), "test-instance").await
}

/// Build a backend with an explicit lease TTL + instance id, for the
/// instance-fencing tests (#146 H7).
async fn store_with(
    dir: &tempfile::TempDir,
    file: &str,
    lease_ttl: Duration,
    instance: &str,
) -> SqliteHistory {
    let path = dir.path().join(file);
    SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(3600),
        lease_ttl,
        instance.to_string(),
    )
    .await
    .expect("connect sqlite history")
}

fn rec(id: &str, status: RunStatus, submitted: chrono::DateTime<Utc>) -> RunRecord {
    let mut r = RunRecord::queued(id.into(), None, BTreeMap::new(), None, submitted);
    r.status = status;
    if status.is_terminal() {
        r.finished_at = Some(submitted);
    }
    r
}

/// `insert_new` claims an id once: a second insert of the same id is refused
/// and leaves the first record in place.
/// The run budget ledger of a sharded run: concurrent grants from two
/// connections never pass the ceiling, given-back allowance is granted
/// again, and the row goes with its run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_budget_grants_never_pass_the_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let a = std::sync::Arc::new(store(&dir, "budget.db").await);
    let b =
        std::sync::Arc::new(store_with(&dir, "budget.db", Duration::from_secs(3600), "b").await);
    let mut tasks = Vec::new();
    for i in 0..8 {
        let h = if i % 2 == 0 { a.clone() } else { b.clone() };
        tasks.push(tokio::spawn(async move {
            let mut got = 0;
            for _ in 0..10 {
                got += h
                    .budget_grant("run", (7, 100), (Some(100), None))
                    .await
                    .unwrap()
                    .records;
            }
            got
        }));
    }
    let mut total = 0;
    for t in tasks {
        total += t.await.unwrap();
    }
    assert_eq!(total, 100);
    assert_eq!(a.budget_spent("run").await.unwrap(), Some((100, 8_000)));
    let g = a
        .budget_grant("run", (5, 0), (Some(100), None))
        .await
        .unwrap();
    assert_eq!((g.records, g.total_records), (0, 100));
    a.budget_give_back("run", 30, 8_000).await.unwrap();
    let g = a
        .budget_grant("run", (50, 10), (Some(100), Some(5)))
        .await
        .unwrap();
    assert_eq!((g.records, g.bytes, g.total_records), (30, 5, 100));
    assert_eq!(a.budget_spent("other").await.unwrap(), None);

    a.upsert(&rec("run", RunStatus::Completed, Utc::now()))
        .await
        .unwrap();
    assert_eq!(a.delete("run").await.unwrap(), DeleteOutcome::Deleted);
    assert_eq!(a.budget_spent("run").await.unwrap(), None);
    a.budget_grant("orphan", (1, 0), (Some(5), None))
        .await
        .unwrap();
    // The orphan sweep runs when a purge removed runs (or on its cadence, not
    // on every call any more: SERVE-HIST-L4), so give this purge one to remove.
    a.upsert(&rec(
        "expired",
        RunStatus::Completed,
        Utc::now() - chrono::Duration::hours(3),
    ))
    .await
    .unwrap();
    a.purge_expired(Duration::from_secs(3600)).await.unwrap();
    assert_eq!(a.budget_spent("orphan").await.unwrap(), None);
}

/// A tenant create inserts only a free id, and a replace of a tenant
/// deleted after its read does not recreate it (#1168 R263).
#[cfg(feature = "tenants")]
#[tokio::test]
async fn tenant_insert_is_exclusive_and_replace_never_recreates() {
    use faucet_cli::serve::history::tenants::TenantRecord;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "tenants.db").await;
    let now = Utc::now();
    let t = TenantRecord {
        id: "acme".into(),
        name: None,
        labels: BTreeMap::new(),
        limits: Default::default(),
        notifications: Vec::new(),
        notifications_sealed: None,
        suspended: false,
        created_at: now,
        updated_at: now,
        created_by: "t".into(),
    };
    assert!(h.tenant_insert(&t).await.unwrap());
    let mut other = t.clone();
    other.name = Some("other".into());
    assert!(!h.tenant_insert(&other).await.unwrap(), "id taken");
    assert_eq!(h.tenant_get("acme").await.unwrap().unwrap(), t);
    assert!(h.tenant_replace(&t, &other).await.unwrap());
    assert!(!h.tenant_replace(&t, &other).await.unwrap(), "stale read");
    h.tenant_delete("acme").await.unwrap();
    assert!(!h.tenant_replace(&other, &t).await.unwrap());
    assert!(h.tenant_get("acme").await.unwrap().is_none());
}

#[tokio::test]
async fn insert_new_claims_an_id_once() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "n.db").await;
    let first = rec("run-n", RunStatus::Running, Utc::now());
    assert!(h.insert_new(&first).await.unwrap());
    let mut second = rec("run-n", RunStatus::Completed, Utc::now());
    second.records_written = 9;
    assert!(!h.insert_new(&second).await.unwrap());
    let got = h.get("run-n").await.unwrap().expect("present");
    assert_eq!(got.status, RunStatus::Running);
    assert_eq!(got.records_written, 0);
}

/// Policy versions append once per (scope, version), list newest first, and
/// delete per scope.
#[tokio::test]
async fn policy_versions_append_once_list_and_delete() {
    use faucet_cli::serve::history::policies::PolicyVersionRecord;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "p.db").await;
    let version = |scope: &str, version: u32| PolicyVersionRecord {
        scope: scope.into(),
        version,
        spec: serde_json::json!({ "rules": [] }),
        created_at: Utc::now(),
        created_by: "alice".into(),
        approved_by: Some("bob".into()),
        reason: Some(format!("v{version}")),
        change_id: None,
        restores: None,
    };
    assert!(
        h.policy_version_insert(&version("server", 1))
            .await
            .unwrap()
    );
    assert!(
        h.policy_version_insert(&version("server", 2))
            .await
            .unwrap()
    );
    assert!(
        !h.policy_version_insert(&version("server", 2))
            .await
            .unwrap(),
        "a version is written once"
    );
    assert!(
        h.policy_version_insert(&version("tenant:acme", 1))
            .await
            .unwrap()
    );
    let all: Vec<u32> = h
        .policy_versions("server", 0)
        .await
        .unwrap()
        .iter()
        .map(|r| r.version)
        .collect();
    assert_eq!(all, vec![2, 1]);
    assert_eq!(h.policy_versions("server", 1).await.unwrap().len(), 1);
    let one = h.policy_version_get("server", 1).await.unwrap().unwrap();
    assert_eq!(one.reason.as_deref(), Some("v1"));
    assert!(h.policy_version_get("server", 9).await.unwrap().is_none());
    assert_eq!(h.policy_versions_delete("server").await.unwrap(), 2);
    assert!(h.policy_versions("server", 0).await.unwrap().is_empty());
    assert_eq!(h.policy_versions("tenant:acme", 0).await.unwrap().len(), 1);
}

#[tokio::test]
async fn upsert_get_and_missing() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "a.db").await;
    let mut r = rec("run-1", RunStatus::Running, Utc::now());
    r.name = Some("nightly".into());
    r.records_written = 7;
    h.upsert(&r).await.unwrap();

    let got = h.get("run-1").await.unwrap().expect("present");
    assert_eq!(got.run_id, "run-1");
    assert_eq!(got.status, RunStatus::Running);
    assert_eq!(got.name.as_deref(), Some("nightly"));
    assert_eq!(got.records_written, 7);
    assert!(h.get("missing").await.unwrap().is_none());
}

#[tokio::test]
async fn idempotency_fresh_replay_conflict_at_sql_layer() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "idem.db").await;
    let w = Duration::from_secs(3600);
    assert_eq!(
        h.claim_idempotency("k", "fp1", "run1", w).await.unwrap(),
        Claim::Fresh
    );
    assert_eq!(
        h.claim_idempotency("k", "fp1", "run2", w).await.unwrap(),
        Claim::Replay("run1".into())
    );
    assert_eq!(
        h.claim_idempotency("k", "fp2", "run3", w).await.unwrap(),
        Claim::Conflict
    );
    // Expired prior claim (zero window) is re-claimable.
    assert_eq!(
        h.claim_idempotency("k2", "fpa", "r1", Duration::ZERO)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(
        h.claim_idempotency("k2", "fpb", "r2", Duration::ZERO)
            .await
            .unwrap(),
        Claim::Fresh
    );
}

#[tokio::test]
async fn list_orders_desc_filters_and_paginates() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "list.db").await;
    let t0 = Utc::now();
    for (i, id) in ["a", "b", "c"].iter().enumerate() {
        h.upsert(&rec(
            id,
            RunStatus::Completed,
            t0 + ChronoDuration::seconds(i as i64),
        ))
        .await
        .unwrap();
    }
    // Newest first, page size 2 → [c, b], cursor = b.
    let page = h
        .list(&ListFilter {
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        page.runs
            .iter()
            .map(|r| r.run_id.clone())
            .collect::<Vec<_>>(),
        vec!["c", "b"]
    );
    let cursor = page.next_cursor.clone().unwrap();
    assert!(cursor.ends_with("~b"), "{cursor}");
    // Next page from the cursor → [a].
    let page2 = h
        .list(&ListFilter {
            limit: 2,
            cursor: Some("b".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        page2
            .runs
            .iter()
            .map(|r| r.run_id.clone())
            .collect::<Vec<_>>(),
        vec!["a"]
    );
    assert!(page2.next_cursor.is_none());
    // The cursor carries its position, so it survives the run's deletion.
    h.delete("b").await.unwrap();
    let after = h
        .list(&ListFilter {
            limit: 2,
            cursor: Some(cursor),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        after
            .runs
            .iter()
            .map(|r| r.run_id.as_str())
            .collect::<Vec<_>>(),
        vec!["a"]
    );
    h.upsert(&rec(
        "b",
        RunStatus::Completed,
        t0 + ChronoDuration::seconds(1),
    ))
    .await
    .unwrap();

    // Status filter.
    h.upsert(&rec(
        "x",
        RunStatus::Failed,
        t0 + ChronoDuration::seconds(10),
    ))
    .await
    .unwrap();
    let failed = h
        .list(&ListFilter {
            status: vec![RunStatus::Failed],
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(failed.runs.len(), 1);
    assert_eq!(failed.runs[0].run_id, "x");

    // Multi-status membership: the comma-wrapped SQL clause must match each
    // listed status exactly (a/b/c are Completed from `rec`, x is Failed).
    let multi = h
        .list(&ListFilter {
            status: vec![RunStatus::Failed, RunStatus::Completed],
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(multi.runs.len(), 4, "failed + completed");
    // A status with no matches contributes nothing (exact-token match — no
    // substring false-positives between names).
    let none = h
        .list(&ListFilter {
            status: vec![RunStatus::Sharded],
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(none.runs.is_empty());
    // Empty vec = every status.
    let all = h
        .list(&ListFilter {
            status: Vec::new(),
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(all.runs.len(), 4);
    // The multi-status filter composes with keyset pagination: filtered pages
    // stay dense and the cursor stays valid.
    let p1 = h
        .list(&ListFilter {
            status: vec![RunStatus::Failed, RunStatus::Completed],
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(p1.runs.len(), 2);
    let p2 = h
        .list(&ListFilter {
            status: vec![RunStatus::Failed, RunStatus::Completed],
            limit: 50,
            cursor: p1.next_cursor.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(p1.runs.len() + p2.runs.len(), 4, "no gaps across pages");
}

#[tokio::test]
async fn delete_respects_terminal_state() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "del.db").await;
    h.upsert(&rec("run", RunStatus::Running, Utc::now()))
        .await
        .unwrap();
    assert_eq!(h.delete("run").await.unwrap(), DeleteOutcome::StillRunning);
    assert_eq!(h.delete("nope").await.unwrap(), DeleteOutcome::NotFound);
    h.upsert(&rec("run", RunStatus::Completed, Utc::now()))
        .await
        .unwrap();
    assert_eq!(h.delete("run").await.unwrap(), DeleteOutcome::Deleted);
    assert!(h.get("run").await.unwrap().is_none());
}

#[tokio::test]
async fn recover_orphans_marks_expired_lease_non_terminal_failed() {
    let dir = tempfile::tempdir().unwrap();
    {
        // A zero TTL makes the owner's lease expire immediately, so the orphan
        // is recoverable as soon as the owning "process" goes away.
        let h = store_with(&dir, "recover.db", Duration::ZERO, "inst-a").await;
        h.upsert(&rec("orphan", RunStatus::Running, Utc::now()))
            .await
            .unwrap();
        h.upsert(&rec("done", RunStatus::Completed, Utc::now()))
            .await
            .unwrap();
    } // drop the first "process"

    // A new instance reconnects (simulating a restart) and recovers.
    let h2 = store_with(&dir, "recover.db", Duration::from_secs(30), "inst-b").await;
    let recovered = h2.recover_orphans().await.unwrap();
    assert_eq!(
        recovered, 1,
        "only the non-terminal expired-lease run is recovered"
    );
    let orphan = h2.get("orphan").await.unwrap().unwrap();
    assert_eq!(orphan.status, RunStatus::Failed);
    assert!(orphan.error.as_deref().unwrap().contains("lease expired"));
    // The already-terminal run is untouched.
    assert_eq!(
        h2.get("done").await.unwrap().unwrap().status,
        RunStatus::Completed
    );
    // Idempotent: a second pass finds nothing (the orphan is now terminal).
    assert_eq!(h2.recover_orphans().await.unwrap(), 0);
}

/// The H7 fix: a healthy peer's in-flight run carries a live (future) lease, so
/// a *different* instance's `recover_orphans` must NOT mark it failed.
#[tokio::test]
async fn recover_orphans_skips_live_lease_of_another_instance() {
    let dir = tempfile::tempdir().unwrap();
    // Instance A upserts a Running run with a long lease (it's alive).
    let a = store_with(&dir, "fence.db", Duration::from_secs(3600), "inst-a").await;
    a.upsert(&rec("a-run", RunStatus::Running, Utc::now()))
        .await
        .unwrap();

    // Instance B starts against the same DB and runs recovery. A's run has a
    // live lease, so it must be left alone.
    let b = store_with(&dir, "fence.db", Duration::from_secs(3600), "inst-b").await;
    assert_eq!(
        b.recover_orphans().await.unwrap(),
        0,
        "a live peer's run must not be recovered"
    );
    assert_eq!(
        b.get("a-run").await.unwrap().unwrap().status,
        RunStatus::Running,
        "the peer's run must still be Running"
    );
}

/// `renew_leases` is scoped to the calling instance's own non-terminal runs.
#[tokio::test]
async fn renew_leases_is_owner_and_status_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(&dir, "renew.db", Duration::from_secs(3600), "inst-a").await;
    a.upsert(&rec("a-running", RunStatus::Running, Utc::now()))
        .await
        .unwrap();
    a.upsert(&rec("a-done", RunStatus::Completed, Utc::now()))
        .await
        .unwrap();

    // A renews only its own non-terminal run (the completed one is excluded).
    assert_eq!(a.renew_leases().await.unwrap(), 1);

    // A different instance owns nothing here, so it renews nothing.
    let b = store_with(&dir, "renew.db", Duration::from_secs(3600), "inst-b").await;
    assert_eq!(b.renew_leases().await.unwrap(), 0);
}

/// A heartbeat renews the lease, so a previously-recoverable run becomes
/// protected from a peer's recovery scan.
#[tokio::test]
async fn renew_leases_protects_a_run_from_recovery() {
    let dir = tempfile::tempdir().unwrap();
    // TTL 0 → the run's lease is born expired (recoverable).
    let a = store_with(&dir, "protect.db", Duration::ZERO, "inst-a").await;
    a.upsert(&rec("a-run", RunStatus::Running, Utc::now()))
        .await
        .unwrap();

    // A peer would recover it right now (expired lease)...
    let b = store_with(&dir, "protect.db", Duration::from_secs(3600), "inst-b").await;
    // ...but first A heartbeats with a fresh, long lease.
    let a_live = store_with(&dir, "protect.db", Duration::from_secs(3600), "inst-a").await;
    assert_eq!(a_live.renew_leases().await.unwrap(), 1);

    assert_eq!(
        b.recover_orphans().await.unwrap(),
        0,
        "the heartbeat extended the lease, so the run must no longer be an orphan"
    );
    assert_eq!(
        b.get("a-run").await.unwrap().unwrap().status,
        RunStatus::Running
    );
}

/// End-to-end: boot `faucet serve --history sqlite:…`, submit a run over HTTP,
/// and confirm it is persisted through the SQLite-backed history (GET + list).
/// Proves the `history::connect` → `FallbackHistory` → handler path is wired.
#[tokio::test(flavor = "multi_thread")]
async fn server_with_sqlite_history_persists_runs() {
    use faucet_cli::cli::ServeArgs;
    use faucet_cli::serve::ServeConfig;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("serve.db");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let args = ServeArgs {
        listen: format!("127.0.0.1:{port}"),
        auth_token: None,
        auth_config: None,
        read_token: None,
        write_token: None,
        admin_token: None,
        no_auth: true,
        allow_unauthenticated_network: false,
        max_concurrent_runs: Some(2),
        max_queued_runs: Some(8),
        default_config: None,
        history: Some(format!("sqlite:{}", db.display())),
        cors_origin: vec![],
        body_limit_bytes: 1_048_576,
        shutdown_grace_secs: 5,
        shutdown_inline_grace_secs: 30,
        retain_terminal_runs_secs: 604_800,
        idempotency_retention_secs: 86_400,
        log_retention_secs: 604_800,
        log_max_lines_per_run: 100_000,
        log_buffer: Default::default(),
        local_output_retention_days: 7,
        local_output_in_flight_grace_secs: 60,
        preview_local_outputs: false,
        preview_default_rows: 500,
        preview_max_rows: 5_000,
        lease_ttl_secs: 30,
        metrics_idle_timeout_secs: 86_400,
        probe_timeout_secs: 5,
        env_file: None,
        no_env_file: true,
        no_ui: false,
        cluster: false,
        cluster_poll_secs: 2,
        cluster_max_attempts: 3,
        triggers: None,
        schedules: Default::default(),
        feeds: Default::default(),
        templates_sync: None,
        policy: None,
        policy_store: Default::default(),
        otel_config: None,
        callback_allow_host: Vec::new(),
        origins: Default::default(),
        mcp: false,
        mcp_allow_mutations: false,
        require_approval: Vec::new(),
        approval_expiry_secs: 86_400,
        vault_key: None,
        vault_previous_key: Vec::new(),
        connect_providers: None,
        allow_subprocess_connectors: false,
        grafana_url: None,
        references: Default::default(),
        pools: Default::default(),
        limits: Default::default(),
    };
    let mut config = ServeConfig::from_args(args).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });

    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    // Wait for liveness.
    let mut up = false;
    for _ in 0..200 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(up, "server did not come up");
    // /readyz must be 200 — the SQLite backend connected (not degraded).
    assert_eq!(
        client
            .get(format!("{base}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        200,
        "readyz must be 200 with a healthy sqlite backend"
    );

    // Submit a trivial run (connectors may be absent in this build → it ends
    // 'failed', but the record is still persisted by the history backend).
    let body = serde_json::json!({
        "config": "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n"
    });
    let submit: serde_json::Value = client
        .post(format!("{base}/v1/runs"))
        .json(&body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = submit["run_id"].as_str().unwrap().to_string();

    // Poll until terminal.
    let mut terminal = false;
    for _ in 0..400 {
        let rec: serde_json::Value = client
            .get(format!("{base}/v1/runs/{run_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if matches!(
            rec["status"].as_str().unwrap_or(""),
            "completed" | "failed" | "cancelled"
        ) {
            terminal = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(terminal, "run never reached a terminal state");

    // The run is retrievable and appears in the list — i.e. it was persisted via
    // the SQLite backend, then read back through it.
    let listed: serde_json::Value = client
        .get(format!("{base}/v1/runs"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        listed["runs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["run_id"] == run_id),
        "submitted run must be listed from the sqlite-backed history"
    );

    // The row really is in the database file.
    let h = store(&dir, "serve.db").await;
    assert!(
        h.get(&run_id).await.unwrap().is_some(),
        "run must be physically present in the sqlite file"
    );
}

/// Column profiles (#708) append per (dataset, recorded_at), read back newest
/// first, and are pruned to `PROFILE_RETAIN`.
#[tokio::test]
async fn catalog_profiles_append_read_back_and_prune() {
    use faucet_cli::serve::history::catalog::{CatalogProfileRecord, PROFILE_RETAIN};
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "profiles.db").await;
    let base = Utc::now() - ChronoDuration::hours(48);
    let record = |i: i64| {
        let mut p = faucet_core::Profiler::new(faucet_core::ProfilingSpec::default());
        p.observe_page(&[serde_json::json!({"a": i, "b": "x"})]);
        CatalogProfileRecord {
            run_id: format!("run-{i}"),
            pipeline: "p".into(),
            row: "r".into(),
            recorded_at: base + ChronoDuration::seconds(i),
            profile: p.finish(),
            drift: Vec::new(),
            baseline_runs: i.max(0) as usize,
        }
    };
    assert!(
        s.catalog_profile_history("ds", 10)
            .await
            .unwrap()
            .is_empty()
    );
    for i in 0..(PROFILE_RETAIN as i64 + 5) {
        s.catalog_record_profile("ds", &record(i)).await.unwrap();
    }
    // A replay of the same (dataset, recorded_at) is a no-op.
    s.catalog_record_profile("ds", &record(PROFILE_RETAIN as i64 + 4))
        .await
        .unwrap();
    let all = s.catalog_profile_history("ds", 1000).await.unwrap();
    assert_eq!(
        all.len(),
        PROFILE_RETAIN,
        "pruned to the newest {PROFILE_RETAIN}"
    );
    assert_eq!(all[0].run_id, format!("run-{}", PROFILE_RETAIN + 4));
    assert_eq!(all.last().unwrap().run_id, "run-5");
    assert_eq!(all[0].profile.columns["a"].distinct, 1);
    let two = s.catalog_profile_history("ds", 2).await.unwrap();
    assert_eq!(two.len(), 2);
    assert!(
        s.catalog_profile_history("other", 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn purge_drops_expired_terminal_runs() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "purge.db").await;
    h.upsert(&rec(
        "old",
        RunStatus::Completed,
        Utc::now() - ChronoDuration::seconds(120),
    ))
    .await
    .unwrap();
    h.upsert(&rec("live", RunStatus::Running, Utc::now()))
        .await
        .unwrap();
    // retain_for = 0 → every terminal record is expired; running is kept.
    let removed = h.purge_expired(Duration::ZERO).await.unwrap();
    assert_eq!(removed, 1);
    assert!(h.get("old").await.unwrap().is_none());
    assert!(h.get("live").await.unwrap().is_some());
}

#[tokio::test]
async fn delete_also_removes_matching_idem_claim_at_sql_layer() {
    // M8 (#146): deleting a run drops its idempotency claim, so a replay of the
    // key starts a fresh run instead of 404-ing on the missing record until the
    // claim self-expires. Exercises the shared SQL `delete_idem_by_run`.
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "delete_idem.db").await;
    let w = Duration::from_secs(3600);
    assert_eq!(
        h.claim_idempotency("k", "fp", "r1", w).await.unwrap(),
        Claim::Fresh
    );
    let mut r = RunRecord::queued(
        "r1".into(),
        None,
        BTreeMap::new(),
        Some("k".into()),
        Utc::now(),
    );
    r.status = RunStatus::Completed;
    r.finished_at = Some(Utc::now());
    h.upsert(&r).await.unwrap();

    assert_eq!(h.delete("r1").await.unwrap(), DeleteOutcome::Deleted);
    // The claim is gone → a fresh run, not a replay of the deleted one.
    assert_eq!(
        h.claim_idempotency("k", "fp", "r2", w).await.unwrap(),
        Claim::Fresh
    );
}

/// Two instances against one DB never both claim the same pending run.
#[tokio::test]
async fn claim_pending_is_exclusive_across_instances() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(
        &dir,
        "claim.db",
        std::time::Duration::from_secs(30),
        "inst-a",
    )
    .await;
    let b = store_with(
        &dir,
        "claim.db",
        std::time::Duration::from_secs(30),
        "inst-b",
    )
    .await;

    // One pending run. `upsert` writes status='pending' from RunStatus::Pending,
    // so claim_pending will find it.
    let mut p = rec("p1", RunStatus::Pending, Utc::now());
    p.config_body = Some("version: 1".into());
    a.upsert(&p).await.unwrap();

    // Drive both instances concurrently so the conditional-claim race is actually
    // exercised (both select the same pending candidate, then race the guarded
    // UPDATE; SQLite's single writer + the `WHERE status='pending'` guard mean only
    // one's UPDATE affects the row).
    let pools = faucet_cli::serve::pools::default_only();
    let (ra, rb) = tokio::join!(a.claim_pending(8, &pools), b.claim_pending(8, &pools));
    let got_a = ra.unwrap();
    let got_b = rb.unwrap();
    assert_eq!(
        got_a.len() + got_b.len(),
        1,
        "exactly one instance claims it"
    );
    let stored = a.get("p1").await.unwrap().unwrap();
    assert_eq!(stored.status, RunStatus::Running);
    // The returned record carries the config body for re-execution.
    let claimed = got_a.into_iter().chain(got_b).next().unwrap();
    assert_eq!(claimed.config_body.as_deref(), Some("version: 1"));
}

/// A pending record this binary cannot read (a newer instance's, mid-upgrade)
/// does not stop the runs behind it from being claimed, and is left pending
/// for an instance that can read it; orphan recovery and reclaim skip it too.
#[tokio::test]
async fn an_unreadable_record_does_not_block_claims() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let h = store_with(&dir, "hol.db", std::time::Duration::ZERO, "inst-a").await;
    let old = Utc::now() - chrono::Duration::seconds(60);
    let mut good = rec("good", RunStatus::Pending, Utc::now());
    good.config_body = Some("version: 1".into());
    h.upsert(&good).await.unwrap();
    let mut bad = rec("bad", RunStatus::Pending, old);
    bad.config_body = Some("version: 1".into());
    h.upsert(&bad).await.unwrap();
    let mut orphan = rec("orphan-bad", RunStatus::Running, old);
    orphan.started_at = Some(old);
    h.upsert(&orphan).await.unwrap();
    {
        let url = format!("sqlite:{}", dir.path().join("hol.db").display());
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        sqlx::query("UPDATE faucet_serve_runs SET body = '{\"from\":\"the future\"}' WHERE run_id IN ('bad', 'orphan-bad')")
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let claimed = h
        .claim_pending(1, &faucet_cli::serve::pools::default_only())
        .await
        .unwrap();
    assert_eq!(
        claimed
            .iter()
            .map(|r| r.run_id.as_str())
            .collect::<Vec<_>>(),
        ["good"]
    );
    // The unreadable rows are skipped, not fatal.
    h.recover_orphans().await.unwrap();
    h.reclaim_orphans(3).await.unwrap();
}

/// reclaim re-queues an expired-lease run, bumping attempt; at the cap it fails.
#[tokio::test]
async fn reclaim_requeues_then_poisons_at_cap() {
    let dir = tempfile::tempdir().unwrap();
    // Zero TTL → the running run's lease is already expired.
    let h = store_with(&dir, "reclaim.db", std::time::Duration::ZERO, "inst-a").await;
    let mut r = rec("o1", RunStatus::Running, Utc::now());
    r.config_body = Some("version: 1".into());
    h.upsert(&r).await.unwrap();

    // attempt 0 → requeued (attempt becomes 1), status Pending.
    let rep = h.reclaim_orphans(2).await.unwrap();
    assert_eq!((rep.requeued, rep.failed), (1, 0));
    let after = h.get("o1").await.unwrap().unwrap();
    assert_eq!(after.status, RunStatus::Pending);
    assert_eq!(after.attempt, 1);

    // Put it back to Running (simulate a re-claim that died again) and reclaim:
    // attempt 1 → requeued (attempt 2).
    let mut again = after;
    again.status = RunStatus::Running;
    h.upsert(&again).await.unwrap();
    let rep2 = h.reclaim_orphans(2).await.unwrap();
    assert_eq!((rep2.requeued, rep2.failed), (1, 0));
    let after2 = h.get("o1").await.unwrap().unwrap();
    assert_eq!(after2.attempt, 2);

    // attempt 2 >= cap 2 → poison Failed.
    let mut again2 = after2;
    again2.status = RunStatus::Running;
    h.upsert(&again2).await.unwrap();
    let rep3 = h.reclaim_orphans(2).await.unwrap();
    assert_eq!((rep3.requeued, rep3.failed), (0, 1));
    let dead = h.get("o1").await.unwrap().unwrap();
    assert_eq!(dead.status, RunStatus::Failed);
    assert!(dead.error.unwrap().contains("reclaimed"));
}

#[tokio::test]
async fn membership_heartbeat_and_liveness() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(
        &dir,
        "members.db",
        std::time::Duration::from_secs(30),
        "inst-a",
    )
    .await;
    let b = store_with(
        &dir,
        "members.db",
        std::time::Duration::from_secs(30),
        "inst-b",
    )
    .await;
    let beat = |n: u32| InstanceHeartbeat {
        started_at: Utc::now(),
        listen: Some("127.0.0.1:8080".into()),
        max_concurrent: 4,
        in_flight: n,
        state_format: faucet_core::state_version::STATE_FORMAT,
        pools: faucet_cli::serve::pools::default_only(),
        capabilities: vec!["policy_pin".into()],
        clock_offset_ms: Some(-42),
    };
    a.heartbeat_instance(&beat(1)).await.unwrap();
    b.heartbeat_instance(&beat(0)).await.unwrap();
    let live = a
        .live_instances(std::time::Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(live.len(), 2);
    assert!(
        live.iter().all(|m| m.has("policy_pin")),
        "capabilities round-trip"
    );
    assert!(
        live.iter().all(|m| m.clock_offset_ms == Some(-42)),
        "clock offset round-trips"
    );
    // A zero-window liveness query sees nobody (all heartbeats are "old").
    let none = a.live_instances(std::time::Duration::ZERO).await.unwrap();
    assert_eq!(none.len(), 0);
}

#[tokio::test]
async fn finalize_owned_is_owner_fenced() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(
        &dir,
        "fence.db",
        std::time::Duration::from_secs(30),
        "inst-a",
    )
    .await;
    let b = store_with(
        &dir,
        "fence.db",
        std::time::Duration::from_secs(30),
        "inst-b",
    )
    .await;
    // a owns the run (upsert stamps owner=inst-a).
    let r = rec("f1", RunStatus::Running, Utc::now());
    a.upsert(&r).await.unwrap();
    // b tries to finalize → fenced out (owner mismatch).
    let mut term = a.get("f1").await.unwrap().unwrap();
    term.status = RunStatus::Completed;
    assert!(
        !b.finalize_owned(&term).await.unwrap(),
        "non-owner is fenced"
    );
    assert_eq!(
        a.get("f1").await.unwrap().unwrap().status,
        RunStatus::Running
    );
    // a (the owner) finalizes → lands.
    assert!(a.finalize_owned(&term).await.unwrap());
    assert_eq!(
        a.get("f1").await.unwrap().unwrap().status,
        RunStatus::Completed
    );
}

#[tokio::test]
async fn cross_instance_cancel_flag_and_pickup() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(
        &dir,
        "cancel.db",
        std::time::Duration::from_secs(30),
        "inst-a",
    )
    .await;
    let b = store_with(
        &dir,
        "cancel.db",
        std::time::Duration::from_secs(30),
        "inst-b",
    )
    .await;
    // a is running r1.
    a.upsert(&rec("r1", RunStatus::Running, Utc::now()))
        .await
        .unwrap();
    // b requests cancel; a sees it via pending_cancellations.
    b.request_cancel("r1").await.unwrap();
    assert_eq!(
        a.pending_cancellations().await.unwrap(),
        vec!["r1".to_string()]
    );
    assert!(
        b.pending_cancellations().await.unwrap().is_empty(),
        "b owns nothing"
    );

    // cancel_pending only cancels a still-pending run.
    a.upsert(&rec("p2", RunStatus::Pending, Utc::now()))
        .await
        .unwrap();
    assert!(a.cancel_pending("p2").await.unwrap());
    assert_eq!(
        a.get("p2").await.unwrap().unwrap().status,
        RunStatus::Cancelled
    );
    // A running run is not pending → false.
    assert!(!a.cancel_pending("r1").await.unwrap());
}

// ── pipeline template registry (#444) ────────────────────────────────────────
//
// The template lifecycle has two independent implementations — the in-memory
// backend and the shared SQL machinery in `history::sql` — so the memory-backed
// unit tests say nothing about the SQL launch log, its read-max-seq-then-insert
// retry, or the delete cascade. These exercise the SQL side against a real
// database file.

#[cfg(feature = "templates")]
mod templates {
    use super::*;
    use faucet_cli::serve::history::templates::{
        DeprecationRecord, TemplateDraft, TemplateId, TemplateStatus,
    };
    use faucet_cli::serve::load::ConfigFormat;

    pub(super) fn draft(id: &str, description: Option<&str>) -> TemplateDraft {
        TemplateDraft {
            id: TemplateId::parse(id).unwrap(),
            name: Some(id.to_string()),
            description: description.map(str::to_string),
            body: format!("version: 1\nname: {id}\n"),
            format: ConfigFormat::Yaml,
            params: Default::default(),
            created_by: Some("tester".into()),
            kind: faucet_cli::hub::TemplateKind::Pipeline,
        }
    }

    /// A version number is never handed out twice: deleting the newest
    /// version (or the whole template) does not let a new body take it.
    #[tokio::test]
    async fn a_deleted_version_number_is_never_reused() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-hwm.db").await;
        for _ in 0..2 {
            s.template_register(&draft("orders", None)).await.unwrap();
        }
        s.template_delete("orders", Some(2)).await.unwrap();
        let next = s.template_register(&draft("orders", None)).await.unwrap();
        assert_eq!(next.version, 3);
        s.template_delete("orders", None).await.unwrap();
        let again = s.template_register(&draft("orders", None)).await.unwrap();
        assert_eq!(again.version, 4);
    }

    /// An id keeps one kind: a version of another kind is refused where the
    /// version is assigned, and nothing is stored.
    #[tokio::test]
    async fn a_version_of_another_kind_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-kind.db").await;
        s.template_register(&draft("orders", None)).await.unwrap();
        let mut other = draft("orders", None);
        other.kind = faucet_cli::hub::TemplateKind::SourceTemplate;
        let err = s.template_register(&other).await.unwrap_err();
        assert!(err.to_string().contains("is a pipeline"), "{err}");
        assert_eq!(s.template_versions("orders").await.unwrap(), vec![1]);
        s.template_delete("orders", None).await.unwrap();
        s.template_register(&other).await.unwrap();
    }

    #[tokio::test]
    async fn launch_log_drives_stable_previous_and_status() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-launch.db").await;

        for _ in 0..3 {
            s.template_register(&draft("orders", Some("about orders")))
                .await
                .unwrap();
        }
        assert_eq!(s.template_versions("orders").await.unwrap(), vec![3, 2, 1]);

        // Registering is inert: three versions exist, the template is a draft.
        let st = s.template_state("orders").await.unwrap();
        assert_eq!(st.status, TemplateStatus::Draft);
        assert_eq!((st.stable, st.previous, st.newest), (None, None, Some(3)));

        // First launch: stable moves, previous stays unset (nothing to go back
        // to). The return is the assigned launch-log sequence number.
        assert_eq!(
            s.template_launch("orders", 1, Some("ci"), None)
                .await
                .unwrap(),
            Some(1)
        );
        let st = s.template_state("orders").await.unwrap();
        assert_eq!(st.status, TemplateStatus::Launched);
        assert_eq!((st.stable, st.previous), (Some(1), None));

        // Re-launching what is already live is a no-op (`None`) — appending would
        // make `previous` a duplicate of `stable` and destroy the rollback target.
        assert_eq!(
            s.template_launch("orders", 1, None, None).await.unwrap(),
            None
        );
        assert_eq!(s.template_launches("orders").await.unwrap().len(), 1);

        // Launching a different version advances stable; the old one becomes
        // `previous`.
        assert_eq!(
            s.template_launch("orders", 3, Some("ci"), None)
                .await
                .unwrap(),
            Some(2)
        );
        let st = s.template_state("orders").await.unwrap();
        assert_eq!(
            (st.stable, st.previous, st.newest),
            (Some(3), Some(1), Some(3))
        );

        // A conditional launch moves the live version only from the one it
        // expects; a mismatch writes nothing.
        let raced = s
            .template_launch_expecting("orders", 2, None, None, Some(Some(1)))
            .await
            .unwrap_err();
        assert!(
            matches!(
                raced,
                faucet_cli::serve::history::HistoryError::LaunchRaced {
                    expected: Some(1),
                    found: Some(3),
                    ..
                }
            ),
            "{raced:?}"
        );
        assert_eq!(s.template_launches("orders").await.unwrap().len(), 2);
        assert_eq!(
            s.template_launch_expecting("orders", 3, None, None, Some(Some(1)))
                .await
                .unwrap(),
            None,
            "the expected-but-already-live version is a no-op, not a race"
        );

        // The log is append-only and newest-first, with provenance.
        let log = s.template_launches("orders").await.unwrap();
        assert_eq!(
            log.iter().map(|l| (l.seq, l.version)).collect::<Vec<_>>(),
            vec![(2, 3), (1, 1)]
        );
        assert_eq!(log[0].launched_by.as_deref(), Some("ci"));

        // Rolling back is an ordinary launch, so the log keeps growing and
        // `previous` becomes the version just rolled off.
        assert_eq!(
            s.template_launch("orders", 1, None, None).await.unwrap(),
            Some(3)
        );
        let st = s.template_state("orders").await.unwrap();
        assert_eq!((st.stable, st.previous), (Some(1), Some(3)));
        assert_eq!(s.template_launches("orders").await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn deprecation_marker_round_trips_and_clears() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-deprecate.db").await;
        s.template_register(&draft("legacy", None)).await.unwrap();
        s.template_launch("legacy", 1, None, None).await.unwrap();

        assert!(s.template_deprecation("legacy").await.unwrap().is_none());

        let marker = DeprecationRecord {
            deprecated_at: Utc::now(),
            deprecated_by: Some("admin".into()),
            reason: Some("superseded".into()),
        };
        s.template_set_deprecation("legacy", Some(&marker))
            .await
            .unwrap();
        let st = s.template_state("legacy").await.unwrap();
        assert_eq!(st.status, TemplateStatus::Deprecated);
        let stored = st.deprecation.expect("marker present in state");
        assert_eq!(stored.reason.as_deref(), Some("superseded"));
        assert_eq!(stored.deprecated_by.as_deref(), Some("admin"));
        // A deprecated template still serves `stable` — retiring must not break
        // existing callers.
        assert_eq!(st.stable, Some(1));

        s.template_set_deprecation("legacy", None).await.unwrap();
        let st = s.template_state("legacy").await.unwrap();
        assert_eq!(st.status, TemplateStatus::Launched);
        assert!(st.deprecation.is_none());
    }

    /// Pruning re-checks, inside its delete transaction, whether a channel,
    /// the launched version or the rollback target names the version: a
    /// promotion that committed after pruning read its protected set keeps
    /// the version instead of being cascaded away (#1168 R234).
    #[tokio::test]
    async fn pruning_keeps_a_version_labelled_after_the_protected_read() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-prune-race.db").await;
        for _ in 0..4 {
            s.template_register(&draft("orders", None)).await.unwrap();
        }
        // v1 promoted after the (simulated) protected-set read.
        s.template_set_tag("orders", "prod", 1, None).await.unwrap();
        assert!(!s.template_prune_version("orders", 1).await.unwrap());
        assert_eq!(s.template_tags("orders").await.unwrap()["prod"], 1);
        // v2 launched, then v3: v3 stable, v2 the rollback target.
        s.template_launch("orders", 2, None, None).await.unwrap();
        s.template_launch("orders", 3, None, None).await.unwrap();
        assert!(!s.template_prune_version("orders", 2).await.unwrap());
        assert!(!s.template_prune_version("orders", 3).await.unwrap());
        // v4 is named by nothing: pruned.
        assert!(s.template_prune_version("orders", 4).await.unwrap());
        assert_eq!(s.template_versions("orders").await.unwrap(), vec![3, 2, 1]);
    }

    /// A whole-template delete is one transaction: when the version delete
    /// fails, the channels and launch log deleted before it are restored, so
    /// no version body is left without its release metadata (#1168 R235).
    #[tokio::test]
    async fn an_interrupted_whole_template_delete_keeps_its_release_metadata() {
        use sqlx::Connection as _;
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-delete-all.db").await;
        s.template_register(&draft("orders", None)).await.unwrap();
        s.template_set_tag("orders", "prod", 1, None).await.unwrap();
        s.template_launch("orders", 1, None, None).await.unwrap();
        {
            let url = format!("sqlite:{}", dir.path().join("tpl-delete-all.db").display());
            let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
            sqlx::query(
                "CREATE TRIGGER refuse_template_delete BEFORE DELETE ON faucet_templates \
                 BEGIN SELECT RAISE(ABORT, 'interrupted'); END",
            )
            .execute(&mut conn)
            .await
            .unwrap();
        }
        assert!(s.template_delete("orders", None).await.is_err());
        assert_eq!(s.template_versions("orders").await.unwrap(), vec![1]);
        assert_eq!(s.template_tags("orders").await.unwrap()["prod"], 1);
        assert_eq!(s.template_launches("orders").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn deleting_the_last_version_clears_the_deprecation_marker() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-last-version.db").await;
        s.template_register(&draft("gone", None)).await.unwrap();
        let marker = DeprecationRecord {
            deprecated_at: Utc::now(),
            deprecated_by: None,
            reason: None,
        };
        s.template_set_deprecation("gone", Some(&marker))
            .await
            .unwrap();
        s.template_delete("gone", Some(1)).await.unwrap();
        assert!(s.template_deprecation("gone").await.unwrap().is_none());
        s.template_register(&draft("gone", None)).await.unwrap();
        assert_ne!(
            s.template_state("gone").await.unwrap().status,
            TemplateStatus::Deprecated
        );
    }

    #[tokio::test]
    async fn a_version_deprecation_round_trips_skips_newest_and_cascades_on_delete() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-version-deprecate.db").await;
        for _ in 0..3 {
            s.template_register(&draft("orders", None)).await.unwrap();
        }
        s.template_launch("orders", 2, None, None).await.unwrap();
        let marker = DeprecationRecord {
            deprecated_at: Utc::now(),
            deprecated_by: Some("admin".into()),
            reason: Some("bad build".into()),
        };
        s.template_set_version_deprecation("orders", 3, Some(&marker))
            .await
            .unwrap();
        s.template_set_version_deprecation("orders", 2, Some(&marker))
            .await
            .unwrap();

        let st = s.template_state("orders").await.unwrap();
        assert_eq!(
            st.deprecated_versions
                .iter()
                .map(|d| d.version)
                .collect::<Vec<_>>(),
            vec![3, 2],
            "newest first"
        );
        assert_eq!(
            st.deprecated_versions[0].record.reason.as_deref(),
            Some("bad build")
        );
        assert_eq!(st.newest, Some(1), "`newest` skips retired versions");
        assert_eq!(st.stable, Some(2), "a retired live version keeps serving");
        assert_eq!(
            st.status,
            TemplateStatus::Launched,
            "the template itself is not retired"
        );

        s.template_set_version_deprecation("orders", 2, None)
            .await
            .unwrap();
        assert_eq!(
            s.template_version_deprecations("orders")
                .await
                .unwrap()
                .len(),
            1
        );

        s.template_delete("orders", Some(3)).await.unwrap();
        assert!(
            s.template_version_deprecations("orders")
                .await
                .unwrap()
                .is_empty()
        );
        s.template_set_version_deprecation("orders", 1, Some(&marker))
            .await
            .unwrap();
        s.template_delete("orders", None).await.unwrap();
        assert!(
            s.template_version_deprecations("orders")
                .await
                .unwrap()
                .is_empty()
        );
    }

    async fn assert_prune_keeps_live_versions(s: &dyn RunHistory) {
        for _ in 0..3 {
            s.template_register(&draft("orders", None)).await.unwrap();
        }
        s.template_launch("orders", 1, None, None).await.unwrap();
        s.template_launch("orders", 2, None, None).await.unwrap();
        s.template_set_tag("orders", "prod", 3, None).await.unwrap();
        for _ in 0..22 {
            s.template_register(&draft("orders", None)).await.unwrap();
        }
        let versions = s.template_versions("orders").await.unwrap();
        assert_eq!(versions.len(), 23, "20 newest + the three live ones");
        for live in [1, 2, 3] {
            assert!(versions.contains(&live), "version {live} must survive");
        }
        assert!(!versions.contains(&4) && !versions.contains(&5));
        let st = s.template_state("orders").await.unwrap();
        assert_eq!((st.stable, st.previous), (Some(2), Some(1)));
        assert_eq!(st.tags.get("prod"), Some(&3));
        assert!(
            s.template_get("orders", Some(2)).await.unwrap().is_some(),
            "the launched version still resolves"
        );
    }

    #[tokio::test]
    async fn pruning_never_removes_the_launched_previous_or_channel_versions() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-prune.db").await;
        assert_prune_keeps_live_versions(&s).await;
        let memory =
            faucet_cli::serve::history::memory::MemoryHistory::new(Duration::from_secs(60));
        assert_prune_keeps_live_versions(&memory).await;
    }

    #[tokio::test]
    async fn deleting_a_version_cascades_to_channels_and_launch_entries() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-cascade.db").await;
        for _ in 0..2 {
            s.template_register(&draft("orders", None)).await.unwrap();
        }
        s.template_set_tag("orders", "prod", 1, None).await.unwrap();
        s.template_set_tag("orders", "dev", 2, None).await.unwrap();
        s.template_launch("orders", 1, None, None).await.unwrap();
        s.template_launch("orders", 2, None, None).await.unwrap();

        // Dropping v1 must take its channel *and* its launch-log entries with it,
        // so no pointer outlives its target.
        assert_eq!(s.template_delete("orders", Some(1)).await.unwrap(), 1);
        assert_eq!(
            s.template_tags("orders")
                .await
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>(),
            vec![("dev".to_string(), 2)]
        );
        let log = s.template_launches("orders").await.unwrap();
        assert_eq!(log.iter().map(|l| l.version).collect::<Vec<_>>(), vec![2]);
        let st = s.template_state("orders").await.unwrap();
        assert_eq!((st.stable, st.previous), (Some(2), None));

        // Deleting the whole template clears everything.
        assert_eq!(s.template_delete("orders", None).await.unwrap(), 1);
        assert!(s.template_versions("orders").await.unwrap().is_empty());
        assert!(s.template_tags("orders").await.unwrap().is_empty());
        assert!(s.template_launches("orders").await.unwrap().is_empty());
    }

    /// #666 — heavy contention on the register path.
    ///
    /// The six-way test below was flaky rather than broken: every step of the
    /// version-assignment retry loop was retried *except* `tx.commit()`, and in
    /// WAL mode a transaction that read and then wrote can be refused at COMMIT
    /// with `database is locked` when another writer committed in between —
    /// SQLite answers that immediately rather than honouring `busy_timeout`,
    /// because waiting could deadlock. Whether a given run tripped it was luck.
    ///
    /// Sixteen writers make the overlap near-certain, so this fails reliably
    /// without the fix and passes with it — and it asserts the *guarantee*
    /// (sixteen distinct versions, none lost) rather than merely "no error".
    #[tokio::test]
    async fn heavy_concurrent_registers_assign_distinct_versions() {
        let dir = tempfile::tempdir().unwrap();
        let s = std::sync::Arc::new(store(&dir, "tpl-contention.db").await);

        const WRITERS: u32 = 64;
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..WRITERS {
            let s = s.clone();
            set.spawn(async move { s.template_register(&draft("orders", None)).await });
        }

        let mut versions: Vec<u32> = Vec::new();
        let mut errors: Vec<String> = Vec::new();
        while let Some(joined) = set.join_next().await {
            match joined.expect("task panicked") {
                Ok(rec) => versions.push(rec.version),
                Err(e) => errors.push(e.to_string()),
            }
        }
        assert!(
            errors.is_empty(),
            "every register must survive contention — a transient lock is the \
             backend's problem, not the caller's: {errors:?}"
        );

        versions.sort_unstable();
        assert_eq!(
            versions,
            (1..=WRITERS).collect::<Vec<u32>>(),
            "each writer must get its own version, with none lost or reused"
        );
    }

    #[tokio::test]
    async fn concurrent_registers_and_launches_never_lose_a_write() {
        let dir = tempfile::tempdir().unwrap();
        let s = std::sync::Arc::new(store(&dir, "tpl-concurrent.db").await);

        // Version assignment and launch-seq assignment both read-max-then-insert,
        // so they need the PK-conflict retry to be correct under contention.
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..6 {
            let s = s.clone();
            set.spawn(async move { s.template_register(&draft("orders", None)).await.unwrap() });
        }
        let mut versions: Vec<u32> = Vec::new();
        while let Some(r) = set.join_next().await {
            versions.push(r.unwrap().version);
        }
        versions.sort_unstable();
        assert_eq!(versions, vec![1, 2, 3, 4, 5, 6], "no lost registers");

        let mut set = tokio::task::JoinSet::new();
        for v in 1..=6u32 {
            let s = s.clone();
            set.spawn(async move { s.template_launch("orders", v, None, None).await.unwrap() });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        let log = s.template_launches("orders").await.unwrap();
        let mut seqs: Vec<u32> = log.iter().map(|l| l.seq).collect();
        seqs.sort_unstable();
        assert_eq!(
            seqs,
            vec![1, 2, 3, 4, 5, 6],
            "no lost launches, no duplicate seq"
        );
    }

    #[tokio::test]
    async fn list_folds_to_the_newest_version_per_id() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "tpl-list.db").await;
        s.template_register(&draft("a", Some("about a")))
            .await
            .unwrap();
        s.template_register(&draft("a", Some("about a")))
            .await
            .unwrap();
        s.template_register(&draft("b", None)).await.unwrap();

        let listed = s.template_list().await.unwrap();
        let mut rows: Vec<(String, u32)> = listed.into_iter().map(|t| (t.id, t.version)).collect();
        rows.sort();
        assert_eq!(
            rows,
            vec![("a".to_string(), 2), ("b".to_string(), 1)],
            "one row per id, at its newest version"
        );
    }
}

/// The local-output ledger's two backends must answer a given filter
/// identically — same rows, same order, same truncation (#587).
///
/// This is the test `Stmts::local_output_query` points at. The SQL backend pushes
/// the filter and `LIMIT` down (so a never-purged table cannot become an
/// unbounded scan) while the memory backend applies the shared pure predicate in
/// Rust; that divergence in *mechanism* is exactly what needs pinning. It also
/// covers the tie-break: several rows sharing a `last_written_at` used to order
/// arbitrarily under SQL, so a limited page could differ between backends.
#[tokio::test]
async fn local_output_backends_agree() {
    use faucet_cli::local_outputs::{LocalOutputFilter, LocalOutputObservation};
    use faucet_cli::serve::history::memory::MemoryHistory;
    use std::path::PathBuf;

    let dir = tempfile::tempdir().unwrap();
    let sql = store(&dir, "ledger.db").await;
    let mem = MemoryHistory::new(Duration::from_secs(3600));

    let at = |s: &str| {
        chrono::DateTime::parse_from_rfc3339(s)
            .unwrap()
            .with_timezone(&Utc)
    };
    let obs = |path: &str, dataset: &str, pipeline: &str, when: &str| LocalOutputObservation {
        path: PathBuf::from(path),
        dataset_uri: format!("file://{path}"),
        dataset_id: dataset.to_string(),
        kind: "jsonl".into(),
        pipeline: pipeline.to_string(),
        row: "default".into(),
        run_id: "run-1".into(),
        pre_existing: false,
        replaced: false,
        retention_days: None,
        observed_at: at(when),
        file_id: None,
        parent_id: None,
    };

    // Deliberately includes three rows sharing one `last_written_at` — the tie
    // case — plus two pipelines, two datasets, and one collected row.
    let rows = [
        obs("/tmp/c.jsonl", "ds1", "alpha", "2026-08-03T00:00:00Z"),
        obs("/tmp/a.jsonl", "ds1", "alpha", "2026-08-02T00:00:00Z"),
        obs("/tmp/b.jsonl", "ds2", "beta", "2026-08-02T00:00:00Z"),
        obs("/tmp/d.jsonl", "ds2", "beta", "2026-08-02T00:00:00Z"),
        obs("/tmp/e.jsonl", "ds1", "beta", "2026-08-01T00:00:00Z"),
    ];
    for o in &rows {
        sql.local_output_record(o).await.unwrap();
        mem.local_output_record(o).await.unwrap();
    }
    // Collect one so `include_deleted` has something to hide/show.
    let gone = faucet_cli::local_outputs::ledger::output_id(&PathBuf::from("/tmp/e.jsonl"));
    for store in [&sql as &dyn RunHistory, &mem as &dyn RunHistory] {
        assert!(
            store
                .local_output_mark_deleted(&gone, at("2026-08-09T00:00:00Z"), 11)
                .await
                .unwrap()
        );
    }

    let filters = [
        LocalOutputFilter::default(),
        LocalOutputFilter {
            include_deleted: true,
            ..Default::default()
        },
        LocalOutputFilter {
            dataset_id: Some("ds1".into()),
            ..Default::default()
        },
        LocalOutputFilter {
            pipeline: Some("beta".into()),
            ..Default::default()
        },
        LocalOutputFilter {
            dataset_id: Some("ds2".into()),
            pipeline: Some("beta".into()),
            ..Default::default()
        },
        // Limits that cut *through* the tie group, where an unstable order shows.
        LocalOutputFilter {
            limit: 1,
            ..Default::default()
        },
        LocalOutputFilter {
            limit: 2,
            ..Default::default()
        },
        LocalOutputFilter {
            limit: 3,
            ..Default::default()
        },
        LocalOutputFilter {
            include_deleted: true,
            limit: 4,
            ..Default::default()
        },
        LocalOutputFilter {
            dataset_id: Some("nope".into()),
            ..Default::default()
        },
    ];

    for (i, filter) in filters.iter().enumerate() {
        let from_sql: Vec<String> = sql
            .local_output_list(filter)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.path)
            .collect();
        let from_mem: Vec<String> = mem
            .local_output_list(filter)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.path)
            .collect();
        assert_eq!(
            from_sql, from_mem,
            "backends disagree on filter #{i}: {filter:?}"
        );
        if filter.limit > 0 {
            assert!(
                from_sql.len() <= filter.limit,
                "filter #{i} returned more than its limit"
            );
        }
    }

    // A limit must not under-fill: pushing LIMIT into SQL is only safe because
    // the WHERE mirrors the pure predicate exactly.
    let page = sql
        .local_output_list(&LocalOutputFilter {
            limit: 3,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.len(), 3, "a full page must come back full");

    // And `get` agrees with `list` about a collected row.
    let expired = sql.local_output_get(&gone).await.unwrap().unwrap();
    assert!(expired.deleted_at.is_some());
    assert_eq!(expired.deleted_bytes, Some(11));
}

// ── Cost & usage accounting (#704) ──────────────────────────────────────────

#[tokio::test]
async fn usage_records_round_trip_filter_and_dedupe() {
    use faucet_cli::usage::{PricingSpec, RecordIdentity, UsageFilter, build_record};
    use faucet_core::usage::UsageSnapshot;
    let dir = tempfile::tempdir().unwrap();
    let store = store(&dir, "usage.db").await;
    let now = Utc::now();
    let mk = |run: &str, pipeline: &str, at: chrono::DateTime<Utc>| {
        build_record(
            RecordIdentity {
                run_id: run,
                pipeline,
                row: "default",
                source_kind: "csv",
                sink_kind: "jsonl",
                dataset_id: Some("ds".into()),
                dataset_uri: Some("file:///out.jsonl".into()),
            },
            UsageSnapshot {
                records_read: 10,
                records_written: 10,
                bytes_read: 100,
                bytes_written: 100,
                ..Default::default()
            },
            250,
            false,
            &PricingSpec::default(),
            at,
        )
    };
    let a = mk("run-a", "p", now - ChronoDuration::hours(2));
    let b = mk("run-b", "p", now - ChronoDuration::hours(1));
    let c = mk("run-c", "other", now);
    for r in [&a, &b, &c] {
        store.usage_record(r).await.unwrap();
    }
    // A retried write of the same (run, row) is a no-op, never a double count.
    store.usage_record(&a).await.unwrap();

    let all = store.usage_list(&UsageFilter::default()).await.unwrap();
    assert_eq!(
        all.iter().map(|r| r.run_id.as_str()).collect::<Vec<_>>(),
        vec!["run-c", "run-b", "run-a"],
        "newest first"
    );
    let p_only = store
        .usage_list(&UsageFilter {
            pipeline: Some("p".into()),
            since: Some(now - ChronoDuration::minutes(90)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(p_only.len(), 1);
    assert_eq!(p_only[0].run_id, "run-b");
    assert_eq!(p_only[0].usage.records_written, 10);
    assert_eq!(p_only[0].dataset_id.as_deref(), Some("ds"));
    let capped = store
        .usage_list(&UsageFilter {
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(capped.len(), 2);
    let until = store
        .usage_list(&UsageFilter {
            until: Some(now - ChronoDuration::minutes(90)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(until.len(), 1);
    assert_eq!(until[0].run_id, "run-a");
}

// ── Change requests (#703) ──────────────────────────────────────────────────

#[tokio::test]
async fn change_requests_round_trip_and_filter() {
    use faucet_cli::serve::changes::{ChangeKind, ChangeListFilter, ChangeRequest, ChangeStatus};
    let dir = tempfile::tempdir().unwrap();
    let store = store(&dir, "changes.db").await;
    let now = Utc::now();
    let mk = |id: &str, kind: ChangeKind, status: ChangeStatus, who: &str, age: i64| {
        let at = now - chrono::Duration::seconds(age);
        ChangeRequest {
            id: id.into(),
            kind,
            status,
            requester: who.into(),
            requester_role: faucet_cli::serve::rbac::Role::Operator,
            reason: None,
            payload: serde_json::json!({"config": "x"}),
            plan: None,
            budget: None,
            required_approvals: 1,
            approvals: Vec::new(),
            rejection: None,
            created_at: at,
            updated_at: at,
            expires_at: at,
            run_id: None,
            template: None,
            error: None,
            tenant: None,
            trusted_config: false,
            caller_params: Default::default(),
            deferred: false,
        }
    };
    store
        .change_upsert(&mk("a", ChangeKind::Run, ChangeStatus::Pending, "bob", 30))
        .await
        .unwrap();
    // Compare-and-set on the status (#789 SERVE-17): a writer that read
    // `executed` loses; one that read `pending` wins exactly once.
    let mut moved = mk("a", ChangeKind::Run, ChangeStatus::Approved, "bob", 30);
    moved.reason = Some("cas".into());
    assert!(
        !store
            .change_transition(&moved, ChangeStatus::Executed)
            .await
            .unwrap()
    );
    assert!(
        store
            .change_transition(&moved, ChangeStatus::Pending)
            .await
            .unwrap()
    );
    assert!(
        !store
            .change_transition(&moved, ChangeStatus::Pending)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .change_get("a")
            .await
            .unwrap()
            .unwrap()
            .reason
            .as_deref(),
        Some("cas")
    );
    // A whole-row compare-and-set: a partial approval written from a stale
    // read loses rather than dropping the one that landed first.
    let read = mk("p", ChangeKind::Run, ChangeStatus::Pending, "bob", 10);
    store.change_upsert(&read).await.unwrap();
    let mut first = read.clone();
    first.reason = Some("alice approved".into());
    first.updated_at = now;
    assert!(store.change_transition_from(&first, &read).await.unwrap());
    let mut second = read.clone();
    second.reason = Some("carol approved".into());
    assert!(!store.change_transition_from(&second, &read).await.unwrap());
    assert!(store.change_transition_from(&second, &first).await.unwrap());
    // A body another binary version rendered differently (an extra field this
    // one does not know) still matches the version the caller read.
    {
        use sqlx::Connection as _;
        let url = format!("sqlite:{}", dir.path().join("changes.db").display());
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        let body: String = sqlx::query_scalar("SELECT body FROM faucet_serve_changes WHERE id='p'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        let mut doc: serde_json::Value = serde_json::from_str(&body).unwrap();
        doc["from_a_newer_binary"] = serde_json::json!(true);
        sqlx::query("UPDATE faucet_serve_changes SET body=? WHERE id='p'")
            .bind(doc.to_string())
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let mut third = second.clone();
    third.reason = Some("dave approved".into());
    assert!(store.change_transition_from(&third, &second).await.unwrap());
    assert!(store.change_delete("p").await.unwrap());
    store
        .change_upsert(&mk("a", ChangeKind::Run, ChangeStatus::Pending, "bob", 30))
        .await
        .unwrap();
    store
        .change_upsert(&mk(
            "b",
            ChangeKind::TemplateLaunch,
            ChangeStatus::Executed,
            "amy",
            20,
        ))
        .await
        .unwrap();
    let mut c = mk("c", ChangeKind::Run, ChangeStatus::Pending, "amy", 10);
    store.change_upsert(&c).await.unwrap();
    c.status = ChangeStatus::Rejected;
    store.change_upsert(&c).await.unwrap();

    assert_eq!(
        store.change_get("c").await.unwrap().unwrap().status,
        ChangeStatus::Rejected
    );
    assert!(store.change_get("zz").await.unwrap().is_none());
    let all = store
        .change_list(&ChangeListFilter::default())
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
        ["c", "b", "a"]
    );
    let f = |status, kind, requester: Option<&str>, limit| ChangeListFilter {
        status,
        kind,
        requester: requester.map(str::to_string),
        tenant: None,
        limit,
    };
    let got = store
        .change_list(&f(
            Some(ChangeStatus::Pending),
            Some(ChangeKind::Run),
            Some("bob"),
            5,
        ))
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].id, "a");
    assert_eq!(
        store
            .change_list(&f(None, None, Some("amy"), 1))
            .await
            .unwrap()
            .len(),
        1
    );
}

/// SERVE-11: the shared queue_depth edge on SQLite — seeded past any
/// per-process ordinal, disarmed by a rise, re-armed by a drain, and a failed
/// fire's rise retracted so the same ordinal is retried.
#[tokio::test]
async fn trigger_edges_rise_once_rearm_and_retract() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(&dir, "edges.db", Duration::from_secs(30), "a").await;
    let b = store_with(&dir, "edges.db", Duration::from_secs(30), "b").await;
    let first = a.trigger_edge_rise("drain").await.unwrap().unwrap();
    assert!(first > 1_000_000, "seeded from the clock: {first}");
    assert_eq!(b.trigger_edge_rise("drain").await.unwrap(), None);
    b.trigger_edge_rearm("drain").await.unwrap();
    let second = b.trigger_edge_rise("drain").await.unwrap().unwrap();
    assert_eq!(second, first + 1);
    a.trigger_edge_retract("drain", first).await.unwrap();
    assert_eq!(
        a.trigger_edge_rise("drain").await.unwrap(),
        None,
        "stale retract"
    );
    a.trigger_edge_retract("drain", second).await.unwrap();
    assert_eq!(a.trigger_edge_rise("drain").await.unwrap(), Some(second));
}

/// #789 SERVE-33 / SUPPLY-19: a database created by an older binary — without
/// `cancel_requested`, the tenant columns or a schema version — is migrated
/// at connect (tenants backfilled from each body), stamped, and a database
/// stamped by a newer binary is refused at startup.
#[tokio::test]
async fn an_old_database_is_migrated_and_a_newer_one_refused() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.db");
    let url = format!("sqlite:{}?mode=rwc", path.display());
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        for stmt in [
            "CREATE TABLE faucet_serve_runs (run_id TEXT PRIMARY KEY, name TEXT, status TEXT NOT NULL, \
             submitted_at TEXT NOT NULL, finished_at TEXT, idempotency_key TEXT, owner TEXT, \
             lease_expires_at TEXT, body TEXT NOT NULL)",
            "CREATE TABLE faucet_usage (run_id TEXT NOT NULL, row_id TEXT NOT NULL, \
             pipeline TEXT NOT NULL, recorded_at TEXT NOT NULL, body TEXT NOT NULL, \
             PRIMARY KEY (run_id, row_id))",
            "CREATE TABLE faucet_serve_changes (id TEXT PRIMARY KEY, kind TEXT NOT NULL, \
             status TEXT NOT NULL, requester TEXT NOT NULL, created_at TEXT NOT NULL, \
             expires_at TEXT NOT NULL, body TEXT NOT NULL)",
        ] {
            sqlx::query(stmt).execute(&mut conn).await.unwrap();
        }
        let usage = serde_json::to_value(faucet_cli::usage::UsageRecord {
            run_id: "inv-1".into(),
            pipeline: "p".into(),
            row: "r".into(),
            source_kind: "csv".into(),
            sink_kind: "jsonl".into(),
            dataset_id: None,
            dataset_uri: None,
            recorded_at: Utc::now(),
            duration_ms: 1,
            failed: false,
            usage: Default::default(),
            cost: Default::default(),
            tenant: Some("acme".into()),
        })
        .unwrap();
        sqlx::query(
            "INSERT INTO faucet_usage VALUES ('inv-1','r','p','2026-10-01T00:00:00.000000000Z',?)",
        )
        .bind(usage.to_string())
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query("INSERT INTO faucet_usage VALUES ('inv-2','r','p','2026-10-01T00:00:00.000000000Z','{}')")
            .execute(&mut conn)
            .await
            .unwrap();
        for (id, body) in [("chg-a", r#"{"tenant":"acme"}"#), ("chg-b", "{}")] {
            sqlx::query(
                "INSERT INTO faucet_serve_changes VALUES (?,'run','pending','u','2026-10-01T00:00:00Z','2099-01-01T00:00:00Z',?)",
            )
            .bind(id)
            .bind(body)
            .execute(&mut conn)
            .await
            .unwrap();
        }
        conn.close().await.unwrap();
    }
    let store = SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i1".into(),
    )
    .await
    .expect("an old database migrates");
    let rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, Utc::now());
    store.upsert(&rec).await.unwrap();
    store
        .request_cancel("r1")
        .await
        .expect("cancel_requested exists");
    let filter = faucet_cli::usage::UsageFilter {
        tenant: Some("acme".into()),
        limit: 10,
        ..Default::default()
    };
    let rows = store.usage_list(&filter).await.unwrap();
    assert_eq!(rows.len(), 1, "the tenant column was backfilled");
    assert_eq!(store.usage_delete_tenant("acme").await.unwrap(), 1);
    drop(store);
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        let tenants: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT id, tenant FROM faucet_serve_changes ORDER BY id")
                .fetch_all(&mut conn)
                .await
                .unwrap();
        assert_eq!(
            tenants,
            vec![
                ("chg-a".into(), Some("acme".into())),
                ("chg-b".into(), None)
            ],
            "change tenants were backfilled from each body"
        );
        conn.close().await.unwrap();
    }
    // Connecting again is a no-op.
    let again = SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i2".into(),
    )
    .await
    .expect("idempotent");
    drop(again);

    // A newer binary whose migrations were all additive leaves
    // `min_readable` alone: this binary still opens it (a rollback), and
    // never lowers the stamp.
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        sqlx::query("UPDATE faucet_serve_schema SET version='99' WHERE id='schema'")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }
    let rolled_back = SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i-rollback".into(),
    )
    .await
    .expect("an additively-newer schema is readable");
    drop(rolled_back);
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        let stamped: (String,) =
            sqlx::query_as("SELECT version FROM faucet_serve_schema WHERE id='schema'")
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(stamped.0, "99", "the stamp never goes down");
        // A newer binary that made the database unreadable to this one says so.
        sqlx::query("UPDATE faucet_serve_schema SET version='99' WHERE id='min_readable'")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }
    let err = SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i3".into(),
    )
    .await
    .err()
    .expect("a newer schema is refused");
    assert!(
        faucet_cli::serve::history::sql::schema_too_new(&err),
        "{err}"
    );
    let fatal = faucet_cli::serve::history::connect(
        &faucet_cli::serve::config::HistoryBackendSpec::Sqlite(format!(
            "sqlite:{}",
            path.display()
        )),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i4",
    )
    .await;
    assert!(fatal.is_err(), "a newer schema is fatal, not a degrade");
}

/// #789 SERVE-45: failing an orphan is conditional on its lease still being
/// expired, so an owner that renewed after the scan keeps its run.
#[tokio::test]
async fn failing_an_orphan_spares_a_run_whose_lease_was_renewed() {
    use faucet_cli::serve::history::sql::{Dialect, Stmts};
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let owner = store_with(&dir, "orphan.db", Duration::from_secs(3600), "owner").await;
    let mut rec = RunRecord::queued("live".into(), None, BTreeMap::new(), None, Utc::now());
    rec.status = RunStatus::Running;
    owner.upsert(&rec).await.unwrap();
    let stmts = Stmts::new(Dialect::Sqlite);
    let mut conn = sqlx::SqliteConnection::connect(&format!(
        "sqlite:{}",
        dir.path().join("orphan.db").display()
    ))
    .await
    .unwrap();
    let now = faucet_cli::serve::history::sql::fmt_ts(Utc::now());
    let done = sqlx::query(&stmts.fail_orphan)
        .bind("failed")
        .bind(&now)
        .bind("scanner")
        .bind(&now)
        .bind("{}")
        .bind("live")
        .bind(&now)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(done.rows_affected(), 0, "a live lease is not failed");
    assert_eq!(
        owner.get("live").await.unwrap().unwrap().status,
        RunStatus::Running
    );
}

/// #789 SERVE-25: a run its owner gives up on at shutdown goes back to
/// `pending` with no owner, so a peer can claim it.
#[tokio::test]
async fn release_owned_requeues_only_the_owners_running_run() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(&dir, "release.db", Duration::from_secs(3600), "a").await;
    let b = store_with(&dir, "release.db", Duration::from_secs(3600), "b").await;
    let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
    rec.status = RunStatus::Running;
    rec.started_at = Some(Utc::now());
    a.upsert(&rec).await.unwrap();
    assert!(!b.release_owned(&rec).await.unwrap(), "not b's run");
    assert!(a.release_owned(&rec).await.unwrap());
    let back = a.get("r").await.unwrap().unwrap();
    assert_eq!(back.status, RunStatus::Pending);
    assert!(back.started_at.is_none());
    assert!(!a.release_owned(&rec).await.unwrap(), "already released");
    let claimed = b
        .claim_pending(5, &faucet_cli::serve::pools::default_only())
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1, "a peer claims it");
}

/// #789 SERVE-40 / SERVE-50: the catalog's SQL listing pages by its sort key
/// (rows that run again between pages are neither repeated nor skipped) and
/// an opaque run clears an edge's stale column lineage.
#[tokio::test]
async fn catalog_pages_by_sort_key_and_opaque_runs_clear_column_lineage() {
    use faucet_cli::serve::history::catalog::{
        CatalogListFilter, CatalogUpdate, DatasetObservation, DatasetRole,
    };
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "catalog-page.db").await;
    let obs = |uri: &str, role| DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema: None,
        records: 1,
    };
    let t0 = Utc::now();
    let run = |src: &str, dst: &str, at, lineage| CatalogUpdate {
        run_id: "r".into(),
        pipeline: "p".into(),
        row: "default".into(),
        recorded_at: at,
        sources: vec![obs(src, DatasetRole::Source)],
        sink: obs(dst, DatasetRole::Sink),
        column_lineage: lineage,
    };
    s.catalog_record(&run(
        "csv://a",
        "csv://b",
        t0,
        Some(serde_json::json!({"fields": {}})),
    ))
    .await
    .unwrap();
    s.catalog_record(&run(
        "csv://c",
        "csv://d",
        t0 + ChronoDuration::seconds(1),
        None,
    ))
    .await
    .unwrap();
    let first = s
        .catalog_list_datasets(&CatalogListFilter {
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(first.datasets.len(), 2);
    // a → b runs again (opaque now) and jumps to the top.
    s.catalog_record(&run(
        "csv://a",
        "csv://b",
        t0 + ChronoDuration::seconds(9),
        None,
    ))
    .await
    .unwrap();
    let rest = s
        .catalog_list_datasets(&CatalogListFilter {
            limit: 2,
            cursor: first.next_cursor.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let seen: std::collections::HashSet<_> = first
        .datasets
        .iter()
        .chain(&rest.datasets)
        .map(|d| d.uri.clone())
        .collect();
    assert_eq!(
        seen.len(),
        first.datasets.len() + rest.datasets.len(),
        "no repeats"
    );
    assert!(rest.datasets.len() <= 2);
    let edges = s.catalog_lineage(None, 5).await.unwrap();
    let ab = edges.iter().find(|e| e.src_uri == "csv://a").unwrap();
    assert!(ab.column_lineage.is_none(), "{ab:?}");
}

/// #789 SERVE-51: purging a tenant namespace removes its edges, snapshots,
/// volume points and profiles and every dataset only it touched; a dataset
/// another pipeline shares is kept and re-attributed. Run against SQLite and
/// the in-memory backend, which must agree.
async fn catalog_purge_scenario(s: &dyn RunHistory) {
    use faucet_cli::serve::history::catalog::{
        CatalogProfileRecord, CatalogUpdate, ConfigSnapshot, DatasetObservation, DatasetRole,
        dataset_id,
    };
    let obs = |uri: &str, role| DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema: None,
        records: 3,
    };
    let t0 = Utc::now();
    let update = |run: &str, pipeline: &str, src: &str, at| CatalogUpdate {
        run_id: run.into(),
        pipeline: pipeline.into(),
        row: "default".into(),
        recorded_at: at,
        sources: vec![obs(src, DatasetRole::Source)],
        sink: obs("csv://shared", DatasetRole::Sink),
        column_lineage: None,
    };
    s.catalog_record(&update("r-other", "other", "csv://b", t0))
        .await
        .unwrap();
    s.catalog_record(&update(
        "r-acme",
        "acme::p",
        "csv://a",
        t0 + ChronoDuration::seconds(5),
    ))
    .await
    .unwrap();
    let profile = |run: &str, pipeline: &str, secs| {
        let mut p = faucet_core::Profiler::new(faucet_core::ProfilingSpec::default());
        p.observe_page(&[serde_json::json!({"a": 1})]);
        CatalogProfileRecord {
            run_id: run.into(),
            pipeline: pipeline.into(),
            row: "default".into(),
            recorded_at: t0 + ChronoDuration::seconds(secs),
            profile: p.finish(),
            drift: Vec::new(),
            baseline_runs: 0,
        }
    };
    let shared = dataset_id("csv://shared");
    s.catalog_record_profile(&shared, &profile("r-other", "other", 1))
        .await
        .unwrap();
    s.catalog_record_profile(&shared, &profile("r-acme", "acme::p", 6))
        .await
        .unwrap();
    for pipeline in ["acme::p", "other"] {
        s.catalog_record_config_snapshot(&ConfigSnapshot {
            pipeline: pipeline.into(),
            recorded_at: t0,
            faucet_version: "test".into(),
            rows: Default::default(),
        })
        .await
        .unwrap();
    }

    let report = s
        .catalog_purge("acme::", &["r-acme".to_string()])
        .await
        .unwrap();
    assert_eq!(
        (report.edges, report.datasets, report.config_snapshots),
        (1, 1, 1),
        "{report:?}"
    );
    assert!(
        s.catalog_get_dataset(&dataset_id("csv://a"))
            .await
            .unwrap()
            .is_none()
    );
    let detail = s.catalog_get_dataset(&shared).await.unwrap().unwrap();
    assert_eq!(detail.dataset.pipeline, "other");
    assert_eq!(detail.dataset.last_run_id, "r-other");
    assert!(detail.stats.iter().all(|p| p.run_id != "r-acme"));
    assert_eq!(detail.upstream.len(), 1);
    assert_eq!(detail.upstream[0].src_uri, "csv://b");
    let profiles = s.catalog_profile_history(&shared, 10).await.unwrap();
    assert_eq!(profiles.len(), 1);
    assert_eq!(profiles[0].run_id, "r-other");
    assert!(
        s.catalog_last_config_snapshot("acme::p")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        s.catalog_last_config_snapshot("other")
            .await
            .unwrap()
            .is_some()
    );
    let again = s.catalog_purge("acme::", &[]).await.unwrap();
    assert_eq!(again, Default::default(), "idempotent");
}

#[tokio::test]
async fn catalog_purge_removes_a_tenant_namespace() {
    let dir = tempfile::tempdir().unwrap();
    catalog_purge_scenario(&store(&dir, "purge.db").await).await;
    catalog_purge_scenario(&faucet_cli::serve::history::memory::MemoryHistory::new(
        Duration::from_secs(3600),
    ))
    .await;
}

/// #789 SERVE-16: a connection write is a compare-and-set on `updated_at`.
async fn connection_replace_scenario(s: &dyn RunHistory) {
    use faucet_cli::serve::history::tenants::{ConnectionRecord, ConnectionStatus};
    let t0 = Utc::now();
    let rec = |sealed: &str, at| ConnectionRecord {
        tenant: "acme".into(),
        name: "crm".into(),
        provider_type: "oauth2_refresh".into(),
        connect_provider: None,
        sealed: sealed.into(),
        status: ConnectionStatus::Active,
        reauth_reason: None,
        created_at: t0,
        updated_at: at,
        updated_by: "t".into(),
        generation: String::new(),
    };
    assert!(
        !s.connection_replace(&rec("a", t0), t0).await.unwrap(),
        "absent"
    );
    s.connection_upsert(&rec("a", t0)).await.unwrap();
    let t1 = t0 + ChronoDuration::seconds(1);
    assert!(s.connection_replace(&rec("b", t1), t0).await.unwrap());
    let t2 = t0 + ChronoDuration::seconds(2);
    assert!(
        !s.connection_replace(&rec("c", t2), t0).await.unwrap(),
        "stale updated_at"
    );
    let got = s.connection_get("acme", "crm").await.unwrap().unwrap();
    assert_eq!(got.sealed, "b");
    assert_eq!(got.updated_at, t1);
}

#[tokio::test]
async fn connection_replace_is_a_compare_and_set() {
    let dir = tempfile::tempdir().unwrap();
    connection_replace_scenario(&store(&dir, "conn.db").await).await;
    connection_replace_scenario(&faucet_cli::serve::history::memory::MemoryHistory::new(
        Duration::from_secs(3600),
    ))
    .await;
}

async fn connection_insert_new_scenario(s: &dyn RunHistory) {
    use faucet_cli::serve::history::tenants::{
        ConnectionRecord, ConnectionStatus, TenantRecord, new_generation,
    };
    let t0 = Utc::now();
    let rec = |sealed: &str| ConnectionRecord {
        tenant: "acme".into(),
        name: "crm".into(),
        provider_type: "static".into(),
        connect_provider: None,
        sealed: sealed.into(),
        status: ConnectionStatus::Active,
        reauth_reason: None,
        created_at: t0,
        updated_at: t0,
        updated_by: "t".into(),
        generation: new_generation(),
    };
    assert!(
        !s.connection_insert_new(&rec("a")).await.unwrap(),
        "no tenant"
    );
    assert!(
        !s.connection_upsert_in_tenant(&rec("a")).await.unwrap(),
        "no tenant"
    );
    assert!(s.connection_get("acme", "crm").await.unwrap().is_none());
    s.tenant_upsert(&TenantRecord {
        id: "acme".into(),
        name: None,
        labels: BTreeMap::new(),
        limits: Default::default(),
        notifications: Vec::new(),
        notifications_sealed: None,
        suspended: false,
        created_at: t0,
        updated_at: t0,
        created_by: "t".into(),
    })
    .await
    .unwrap();
    assert!(s.connection_insert_new(&rec("a")).await.unwrap());
    assert!(
        !s.connection_insert_new(&rec("b")).await.unwrap(),
        "an existing row"
    );
    assert_eq!(
        s.connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap()
            .sealed,
        "a"
    );
    assert!(s.connection_upsert_in_tenant(&rec("c")).await.unwrap());
    let got = s.connection_get("acme", "crm").await.unwrap().unwrap();
    assert_eq!(got.sealed, "c");
    assert!(s.tenant_delete("acme").await.unwrap());
    assert!(s.connection_get("acme", "crm").await.unwrap().is_none());
    assert!(!s.connection_upsert_in_tenant(&rec("d")).await.unwrap());
    assert!(s.connection_list("acme").await.unwrap().is_empty());
}

#[tokio::test]
async fn connection_insert_new_refuses_an_existing_row_or_missing_tenant() {
    let dir = tempfile::tempdir().unwrap();
    connection_insert_new_scenario(&store(&dir, "conn-new.db").await).await;
    connection_insert_new_scenario(&faucet_cli::serve::history::memory::MemoryHistory::new(
        Duration::from_secs(3600),
    ))
    .await;
}

/// #862 M-003: a running shard is handed back to `pending` only by its owner,
/// with its attempt count unchanged, and is claimable again.
#[tokio::test]
async fn release_shard_is_owner_fenced_and_requeues() {
    use faucet_cli::serve::history::ShardInsert;
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(&dir, "h.db", Duration::from_secs(3600), "a").await;
    let b = store_with(&dir, "h.db", Duration::from_secs(3600), "b").await;
    let mut parent = rec("r", RunStatus::Sharded, Utc::now());
    parent.config_body = Some("version: 1".into());
    a.upsert(&parent).await.unwrap();
    let shard = ShardInsert {
        shard_id: "0".into(),
        descriptor: serde_json::Value::Null,
        size_estimate: None,
    };
    a.insert_shards("r", &[shard]).await.unwrap();
    let held = a
        .claim_shards(1, &faucet_cli::serve::pools::default_only())
        .await
        .unwrap();
    assert_eq!(held.len(), 1);
    let fence = faucet_cli::serve::history::Fence::Claimed(&held[0].claim);
    assert!(
        !b.release_shard("r", "0", fence).await.unwrap(),
        "not b's shard"
    );
    assert!(a.release_shard("r", "0", fence).await.unwrap());
    assert!(
        !a.release_shard("r", "0", fence).await.unwrap(),
        "no longer running"
    );
    let progress = a.shard_progress("r").await.unwrap();
    assert_eq!((progress.pending, progress.running), (1, 0));
    assert_eq!(
        b.claim_shards(1, &faucet_cli::serve::pools::default_only())
            .await
            .unwrap()
            .len(),
        1,
        "a peer resumes it"
    );
}

/// #862 M-004: a history that cannot be opened at startup is reconnected
/// once it can be, and shared state waits for it instead of using memory.
#[tokio::test]
async fn a_history_unreachable_at_startup_is_reconnected() {
    use faucet_cli::serve::config::HistoryBackendSpec;
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("later");
    let url = format!("sqlite:{}/h.db", missing.display());
    let h = faucet_cli::serve::history::connect(
        &HistoryBackendSpec::Sqlite(url),
        Duration::from_secs(3600),
        Duration::from_secs(30),
        "i",
    )
    .await
    .unwrap();
    assert!(h.degraded());
    assert!(h.trigger_edge_rise("q").await.is_err(), "no memory answer");
    assert!(!h.recover_degraded().await);
    std::fs::create_dir(&missing).unwrap();
    assert!(h.recover_degraded().await);
    assert!(!h.degraded());
    assert!(h.trigger_edge_rise("q").await.unwrap().is_some());
    assert!(missing.join("h.db").exists());
}

/// Run recording and annotation interleave without one overwriting the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_catalog_records_keep_every_annotation() {
    use faucet_cli::serve::history::catalog::{
        CatalogAnnotation, CatalogConsumer, CatalogUpdate, DatasetObservation, DatasetRole,
        dataset_id,
    };
    let dir = tempfile::tempdir().unwrap();
    let s = std::sync::Arc::new(store(&dir, "annotate.db").await);
    fn obs(uri: &str, role: DatasetRole) -> DatasetObservation {
        DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema: None,
            records: 1,
        }
    }
    fn update(run: String) -> CatalogUpdate {
        CatalogUpdate {
            run_id: run,
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs("csv://src", DatasetRole::Source)],
            sink: obs("csv://dst", DatasetRole::Sink),
            column_lineage: None,
        }
    }
    s.catalog_record(&update("r0".into())).await.unwrap();
    let id = dataset_id("csv://dst");
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..20 {
        let s = s.clone();
        let id = id.clone();
        tasks.spawn(async move {
            s.catalog_record(&update(format!("r{i}"))).await.unwrap();
            let ann = CatalogAnnotation {
                owners: None,
                consumers: vec![CatalogConsumer {
                    name: format!("c{i}"),
                    kind: None,
                    contact: None,
                    columns: Vec::new(),
                    registered_by: "t".into(),
                    registered_at: Utc::now(),
                }],
                replace_consumers: false,
            };
            assert!(s.catalog_annotate(&id, &ann).await.unwrap());
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    let detail = s.catalog_get_dataset(&id).await.unwrap().unwrap();
    assert_eq!(
        detail.dataset.consumers.len(),
        20,
        "{:?}",
        detail.dataset.consumers
    );
}

/// Sixteen concurrent observations of one edge each count: the edge is read,
/// merged and written under the sink dataset's lock (R232). Two pipelines
/// writing it both keep a writer entry, the facet-less external view never
/// leaks a writer's column lineage, and the full read keeps it (R231).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_catalog_records_do_not_lose_edge_counts_or_writers() {
    use faucet_cli::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};
    let dir = tempfile::tempdir().unwrap();
    let s = std::sync::Arc::new(store(&dir, "edge-race.db").await);
    fn obs(uri: &str, role: DatasetRole) -> DatasetObservation {
        DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema: None,
            records: 1,
        }
    }
    fn update(pipeline: &str, run: String) -> CatalogUpdate {
        CatalogUpdate {
            run_id: run,
            pipeline: pipeline.into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs("csv://src", DatasetRole::Source)],
            sink: obs("csv://dst", DatasetRole::Sink),
            column_lineage: Some(serde_json::json!({"fields": {"x": ["x"]}})),
        }
    }
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..16 {
        let s = s.clone();
        let pipeline = if i % 2 == 0 { "pa" } else { "pb" };
        tasks.spawn(async move {
            s.catalog_record(&update(pipeline, format!("r{i}")))
                .await
                .unwrap();
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    let edges = s.catalog_lineage(None, 5).await.unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].runs, 16, "no concurrent increment is lost");
    let runs_of = |p: &str| {
        edges[0]
            .writers
            .iter()
            .find(|w| w.pipeline == p)
            .unwrap()
            .runs
    };
    assert_eq!((runs_of("pa"), runs_of("pb")), (8, 8));
    let public = serde_json::to_value(&edges[0]).unwrap();
    assert!(
        public["writers"][0].get("column_lineage").is_none(),
        "{public}"
    );
    let full = s.catalog_lineage_full(None, 5).await.unwrap();
    assert!(
        full.edges[0]
            .writers
            .iter()
            .all(|w| w.column_lineage.is_some())
    );
}

/// R231: a rooted `catalog_lineage_full` loads only the edges that touch the
/// walked slice (memory bounded by the slice, not the store): with many
/// unrelated edges recorded, a one-hop read around `b` returns the two edges
/// touching it and nothing else, and two hops reach one edge further.
#[tokio::test]
async fn a_rooted_full_lineage_read_loads_only_the_walked_slice() {
    use faucet_cli::serve::history::catalog::{
        CatalogUpdate, DatasetObservation, DatasetRole, dataset_id,
    };
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "frontier.db").await;
    let obs = |uri: String, role| DatasetObservation {
        uri,
        kind: "csv".into(),
        role,
        schema: None,
        records: 1,
    };
    let edge = |from: &str, to: &str, run: &str| CatalogUpdate {
        run_id: run.into(),
        pipeline: format!("p-{to}"),
        row: "default".into(),
        recorded_at: Utc::now(),
        sources: vec![obs(format!("csv://{from}"), DatasetRole::Source)],
        sink: obs(format!("csv://{to}"), DatasetRole::Sink),
        column_lineage: None,
    };
    // a -> b -> c -> d, plus 40 unrelated pairs.
    for (i, (f, t)) in [("a", "b"), ("b", "c"), ("c", "d")].iter().enumerate() {
        s.catalog_record(&edge(f, t, &format!("chain-{i}")))
            .await
            .unwrap();
    }
    for i in 0..40 {
        s.catalog_record(&edge(&format!("x{i}"), &format!("y{i}"), &format!("u{i}")))
            .await
            .unwrap();
    }
    let all = s.catalog_lineage_full(None, 5).await.unwrap();
    assert_eq!(all.edges.len(), 43, "the unrooted read is the whole graph");
    let one = s
        .catalog_lineage_full(Some(&dataset_id("csv://b")), 1)
        .await
        .unwrap();
    let mut pairs: Vec<(String, String)> = one
        .edges
        .iter()
        .map(|e| (e.src_uri.clone(), e.dst_uri.clone()))
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            ("csv://a".to_string(), "csv://b".to_string()),
            ("csv://b".to_string(), "csv://c".to_string()),
        ],
        "one hop around b"
    );
    assert_eq!(one.skipped, 0);
    let two = s
        .catalog_lineage_full(Some(&dataset_id("csv://b")), 2)
        .await
        .unwrap();
    assert_eq!(
        two.edges.len(),
        3,
        "two hops add c -> d, still no unrelated edge"
    );
}

#[cfg(feature = "templates")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn launches_and_channels_never_point_at_a_missing_version() {
    use faucet_cli::serve::history::HistoryError;
    use faucet_cli::serve::history::templates::{TemplateDraft, TemplateId};
    let dir = tempfile::tempdir().unwrap();
    let s = std::sync::Arc::new(store(&dir, "tpl-race.db").await);
    let draft = TemplateDraft {
        id: TemplateId::parse("race").unwrap(),
        name: None,
        description: None,
        body: "version: 1\nname: race\n".into(),
        format: faucet_cli::serve::load::ConfigFormat::Yaml,
        params: Default::default(),
        created_by: None,
        kind: faucet_cli::hub::TemplateKind::Pipeline,
    };
    for _ in 0..2 {
        s.template_register(&draft).await.unwrap();
    }
    assert!(matches!(
        s.template_launch("race", 9, None, None).await,
        Err(HistoryError::VersionNotFound { version: 9, .. })
    ));
    assert!(matches!(
        s.template_set_tag("race", "dev", 9, None).await,
        Err(HistoryError::VersionNotFound { version: 9, .. })
    ));
    s.template_launch("race", 1, None, None).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let s = s.clone();
        tasks.spawn(async move { s.template_launch("race", 2, None, None).await.unwrap() });
    }
    let mut appended = 0;
    while let Some(r) = tasks.join_next().await {
        appended += r.unwrap().is_some() as usize;
    }
    assert_eq!(
        appended, 1,
        "concurrent launches of one version append once"
    );
    let st = s.template_state("race").await.unwrap();
    assert_eq!((st.stable, st.previous), (Some(2), Some(1)));
}

/// `tenant_replace` writes only while the stored tenant still equals the
/// expected record: the SQLite backend (one statement), the fallback wrapper
/// the server always uses, the in-memory backend and the trait default.
#[tokio::test]
async fn tenant_replace_is_a_compare_and_set() {
    use faucet_cli::serve::history::fallback::FallbackHistory;
    use faucet_cli::serve::history::memory::MemoryHistory;
    let dir = tempfile::tempdir().unwrap();
    assert_tenant_cas(&store(&dir, "tenant-cas.db").await).await;
    let wrapped = FallbackHistory::healthy(
        Box::new(store(&dir, "tenant-cas-fallback.db").await),
        Duration::from_secs(60),
        "sqlite",
    );
    assert_tenant_cas(&wrapped).await;
    assert_tenant_cas(&MemoryHistory::new(Duration::from_secs(60))).await;
    assert_tenant_cas(&DefaultTenantReplace(MemoryHistory::new(
        Duration::from_secs(60),
    )))
    .await;
}

async fn assert_tenant_cas(h: &dyn RunHistory) {
    use faucet_cli::serve::history::tenants::TenantRecord;
    let now = Utc::now();
    let t = TenantRecord {
        id: "acme".into(),
        name: None,
        labels: BTreeMap::new(),
        limits: Default::default(),
        notifications: Vec::new(),
        notifications_sealed: None,
        suspended: true,
        created_at: now,
        updated_at: now,
        created_by: "t".into(),
    };
    let mut reopened = t.clone();
    reopened.suspended = false;
    assert!(!h.tenant_replace(&t, &reopened).await.unwrap(), "missing");
    h.tenant_upsert(&t).await.unwrap();
    let mut edited = t.clone();
    edited.limits.max_concurrent_runs = Some(3);
    h.tenant_upsert(&edited).await.unwrap();
    assert!(!h.tenant_replace(&t, &reopened).await.unwrap(), "changed");
    assert_eq!(h.tenant_get("acme").await.unwrap().unwrap(), edited);
    assert!(h.tenant_replace(&edited, &reopened).await.unwrap());
    assert_eq!(h.tenant_get("acme").await.unwrap().unwrap(), reopened);
}

/// A backend that keeps the trait's default `tenant_replace`.
struct DefaultTenantReplace(faucet_cli::serve::history::memory::MemoryHistory);

#[async_trait::async_trait]
impl RunHistory for DefaultTenantReplace {
    async fn claim_idempotency(
        &self,
        k: &str,
        f: &str,
        r: &str,
        w: Duration,
    ) -> Result<Claim, faucet_cli::serve::history::HistoryError> {
        self.0.claim_idempotency(k, f, r, w).await
    }
    async fn upsert(
        &self,
        rec: &RunRecord,
    ) -> Result<(), faucet_cli::serve::history::HistoryError> {
        self.0.upsert(rec).await
    }
    async fn get(
        &self,
        id: &str,
    ) -> Result<Option<RunRecord>, faucet_cli::serve::history::HistoryError> {
        self.0.get(id).await
    }
    async fn list(
        &self,
        f: &ListFilter,
    ) -> Result<faucet_cli::serve::history::ListPage, faucet_cli::serve::history::HistoryError>
    {
        self.0.list(f).await
    }
    async fn delete(
        &self,
        id: &str,
    ) -> Result<DeleteOutcome, faucet_cli::serve::history::HistoryError> {
        self.0.delete(id).await
    }
    async fn purge_expired(
        &self,
        d: Duration,
    ) -> Result<usize, faucet_cli::serve::history::HistoryError> {
        self.0.purge_expired(d).await
    }
    async fn recover_orphans(&self) -> Result<usize, faucet_cli::serve::history::HistoryError> {
        Ok(0)
    }
    fn degraded(&self) -> bool {
        false
    }
    async fn tenant_upsert(
        &self,
        t: &faucet_cli::serve::history::tenants::TenantRecord,
    ) -> Result<(), faucet_cli::serve::history::HistoryError> {
        self.0.tenant_upsert(t).await
    }
    async fn tenant_get(
        &self,
        id: &str,
    ) -> Result<
        Option<faucet_cli::serve::history::tenants::TenantRecord>,
        faucet_cli::serve::history::HistoryError,
    > {
        self.0.tenant_get(id).await
    }
}

/// #1044: schedules are stored, replaced only while unchanged, listed,
/// deleted, and deleted with their tenant.
#[tokio::test]
async fn schedules_round_trip_through_sqlite() {
    use faucet_cli::serve::history::schedules::{ScheduleRecord, ScheduleSpec};
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "schedules.db").await;
    let spec = |name: &str| -> ScheduleSpec {
        serde_json::from_value(serde_json::json!({
            "name": name, "cron": "0 2 * * *", "template": {"id": "t"}
        }))
        .unwrap()
    };
    let rec = ScheduleRecord::new(spec("nightly"), None, "alice", Utc::now());
    assert!(h.schedule_insert(&rec).await.unwrap());
    assert!(!h.schedule_insert(&rec).await.unwrap(), "the name is taken");

    let mut next = rec.clone();
    next.spec.cron = "0 3 * * *".into();
    assert!(h.schedule_replace(&rec, &next).await.unwrap());
    assert!(
        !h.schedule_replace(&rec, &next).await.unwrap(),
        "a stale expected record replaces nothing"
    );
    assert_eq!(
        h.schedule_get("nightly").await.unwrap().unwrap().spec.cron,
        "0 3 * * *"
    );
    assert_eq!(h.schedule_list().await.unwrap().len(), 1);
    assert!(h.schedule_delete("nightly").await.unwrap());
    assert!(!h.schedule_delete("nightly").await.unwrap());

    let owned = ScheduleRecord::new(
        spec("acme-nightly"),
        Some("acme".into()),
        "acme",
        Utc::now(),
    );
    assert!(h.schedule_insert(&owned).await.unwrap());
    let tenant: faucet_cli::serve::history::tenants::TenantRecord =
        serde_json::from_value(serde_json::json!({
            "id": "acme", "created_by": "ops",
            "created_at": "2026-11-05T00:00:00Z", "updated_at": "2026-11-05T00:00:00Z"
        }))
        .unwrap();
    h.tenant_upsert(&tenant).await.unwrap();
    assert!(h.tenant_delete("acme").await.unwrap());
    assert!(h.schedule_get("acme-nightly").await.unwrap().is_none());
}

/// PR #1194 review (AUTO-L11): a stored schedule's change stamp moves with
/// every replace, including one that leaves `updated_at` alone (giving a
/// legacy row its id), and a deleted schedule leaves the list.
#[tokio::test]
async fn schedule_stamps_move_with_every_replace() {
    use faucet_cli::serve::history::schedules::{ScheduleRecord, ScheduleSpec};
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "stamps.db").await;
    let spec: ScheduleSpec = serde_json::from_value(serde_json::json!({
        "name": "nightly", "cron": "0 2 * * *", "template": {"id": "t"}
    }))
    .unwrap();
    let rec = ScheduleRecord::new(spec, None, "alice", Utc::now());
    assert_eq!(h.schedule_stamps().await.unwrap(), Some(vec![]));
    assert!(h.schedule_insert(&rec).await.unwrap());
    let first = h.schedule_stamps().await.unwrap().unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0, "nightly");
    assert_eq!(h.schedule_stamps().await.unwrap().unwrap(), first);

    // Same `updated_at`, a longer body: still a different stamp.
    let mut with_id = rec.clone();
    with_id.id = uuid::Uuid::new_v4().to_string();
    with_id.revision += 1;
    assert!(h.schedule_replace(&rec, &with_id).await.unwrap());
    let second = h.schedule_stamps().await.unwrap().unwrap();
    assert_ne!(second, first);

    assert!(h.schedule_delete("nightly").await.unwrap());
    assert_eq!(h.schedule_stamps().await.unwrap(), Some(vec![]));
}

/// Leases and expiry use the database's clock: a lease the database still
/// sees as live is never reclaimed, whatever this process's clock says, and a
/// lease its owner wrote on its own clock (a member that does not advertise
/// database-clock leases) gets one extra lease TTL before it counts as expired.
#[tokio::test]
async fn leases_and_expiry_follow_the_database_clock() {
    use faucet_cli::serve::history::sql::fmt_ts;
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let ttl = Duration::from_secs(30);
    let h = store_with(&dir, "dbclock.db", ttl, "inst-a").await;
    let db = h.db_now().await.unwrap();
    assert!((db - Utc::now()).num_seconds().abs() < 5, "{db}");
    h.heartbeat_instance(&InstanceHeartbeat {
        started_at: Utc::now(),
        listen: None,
        max_concurrent: 1,
        in_flight: 0,
        state_format: faucet_core::state_version::STATE_FORMAT,
        pools: faucet_cli::serve::pools::default_only(),
        capabilities: faucet_cli::serve::history::INSTANCE_CAPABILITIES
            .iter()
            .map(|c| (*c).to_string())
            .collect(),
        clock_offset_ms: Some(0),
    })
    .await
    .unwrap();
    for id in ["new-owner", "old-owner"] {
        let mut r = rec(id, RunStatus::Running, Utc::now());
        r.config_body = Some("version: 1".into());
        h.upsert(&r).await.unwrap();
    }
    let url = format!("sqlite:{}", dir.path().join("dbclock.db").display());
    let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
    let set = |id: &'static str, owner: &'static str, lease: chrono::DateTime<Utc>| {
        (
            "UPDATE faucet_serve_runs SET owner = ?, lease_expires_at = ? WHERE run_id = ?",
            owner,
            fmt_ts(lease),
            id,
        )
    };
    let secs = ChronoDuration::seconds;
    for (sql, owner, lease, id) in [
        set("new-owner", "inst-a", db + secs(3600)),
        set("old-owner", "inst-old", db - secs(1)),
    ] {
        sqlx::query(sql)
            .bind(owner)
            .bind(lease)
            .bind(id)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let rep = h.reclaim_orphans(3).await.unwrap();
    assert_eq!(
        (rep.requeued, rep.failed),
        (0, 0),
        "a database-clock lease still live, and an old owner inside its grace"
    );
    for (sql, owner, lease, id) in [
        set("new-owner", "inst-a", db - secs(1)),
        set("old-owner", "inst-old", db - secs(31)),
    ] {
        sqlx::query(sql)
            .bind(owner)
            .bind(lease)
            .bind(id)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let rep = h.reclaim_orphans(3).await.unwrap();
    assert_eq!((rep.requeued, rep.failed), (2, 0));

    // Idempotency claims expire on the database's clock too.
    let window = Duration::from_secs(60);
    assert!(matches!(
        h.claim_idempotency("k", "fp", "run-1", window)
            .await
            .unwrap(),
        Claim::Fresh
    ));
    let age = |s: i64| fmt_ts(db - secs(s));
    sqlx::query("UPDATE faucet_serve_idem SET claimed_at = ? WHERE key = 'k'")
        .bind(age(30))
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        h.claim_idempotency("k", "fp", "run-2", window).await.unwrap(),
        Claim::Replay(r) if r == "run-1"
    ));
    sqlx::query("UPDATE faucet_serve_idem SET claimed_at = ? WHERE key = 'k'")
        .bind(age(120))
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        h.claim_idempotency("k", "fp", "run-3", window)
            .await
            .unwrap(),
        Claim::Fresh
    ));
}

/// A v9 database (no run-budget ledger, no clock-offset column) migrates to
/// v10: both are added, a member's clock offset round-trips, and the database
/// stays readable by v9 binaries.
#[tokio::test]
async fn a_v9_database_gains_the_v10_table_and_column() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v9.db");
    let url = format!("sqlite:{}?mode=rwc", path.display());
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        for stmt in [
            "CREATE TABLE faucet_serve_schema (id TEXT PRIMARY KEY, version TEXT NOT NULL)",
            "INSERT INTO faucet_serve_schema VALUES ('schema', '9'), ('min_readable', '6')",
            "CREATE TABLE faucet_serve_instance_caps (instance_id TEXT PRIMARY KEY, \
             state_format TEXT NOT NULL, pools TEXT, capabilities TEXT)",
            "INSERT INTO faucet_serve_instance_caps VALUES ('old', '1', NULL, 'policy_pin')",
        ] {
            sqlx::query(stmt).execute(&mut conn).await.unwrap();
        }
        conn.close().await.unwrap();
    }
    let store = SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i1".into(),
    )
    .await
    .expect("a v9 database migrates");
    store
        .heartbeat_instance(&InstanceHeartbeat {
            started_at: Utc::now(),
            listen: None,
            max_concurrent: 1,
            in_flight: 0,
            state_format: faucet_core::state_version::STATE_FORMAT,
            pools: faucet_cli::serve::pools::default_only(),
            capabilities: vec!["db_clock_leases".into()],
            clock_offset_ms: Some(250),
        })
        .await
        .unwrap();
    let live = store.live_instances(Duration::from_secs(60)).await.unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].clock_offset_ms, Some(250));
    let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
    let (version,): (String,) =
        sqlx::query_as("SELECT version FROM faucet_serve_schema WHERE id='schema'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        version,
        faucet_cli::serve::history::sql::SCHEMA_VERSION.to_string()
    );
    let (readable,): (String,) =
        sqlx::query_as("SELECT version FROM faucet_serve_schema WHERE id='min_readable'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(readable, "6", "v9 binaries keep reading it");
    let old: Option<String> = sqlx::query_scalar(
        "SELECT clock_offset_ms FROM faucet_serve_instance_caps WHERE instance_id='old'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(old, None, "an old member's row reads as not reported");
    let budgets: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM faucet_serve_run_budgets")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(budgets, 0);
}

/// A claimed run starts only while this instance owns it and it is running.
#[tokio::test]
async fn start_owned_is_fenced_on_owner_and_status() {
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(&dir, "start.db", Duration::from_secs(30), "inst-a").await;
    let b = store_with(&dir, "start.db", Duration::from_secs(30), "inst-b").await;
    let mut r = rec("r", RunStatus::Running, Utc::now());
    a.upsert(&r).await.unwrap();
    r.started_at = Some(Utc::now());
    assert!(a.start_owned(&r).await.unwrap());
    assert!(!b.start_owned(&r).await.unwrap(), "a peer's run");
    b.upsert(&r).await.unwrap();
    assert!(!a.start_owned(&r).await.unwrap(), "reclaimed by a peer");
    let mut pending = rec("p", RunStatus::Pending, Utc::now());
    a.upsert(&pending).await.unwrap();
    pending.status = RunStatus::Running;
    assert!(
        !a.start_owned(&pending).await.unwrap(),
        "requeued, not claimed"
    );
    assert_eq!(
        a.get("p").await.unwrap().unwrap().status,
        RunStatus::Pending
    );
}

/// A split is one transaction: the flip and every shard row, or nothing.
#[tokio::test]
async fn coordinate_shards_is_one_fenced_transaction() {
    use faucet_cli::serve::history::{CoordinateOutcome, ShardInsert};
    let dir = tempfile::tempdir().unwrap();
    let a = store_with(&dir, "split.db", Duration::from_secs(30), "inst-a").await;
    let b = store_with(&dir, "split.db", Duration::from_secs(30), "inst-b").await;
    let shard = |id: &str| ShardInsert {
        shard_id: id.into(),
        descriptor: serde_json::json!({ "id": id }),
        size_estimate: Some(1),
    };
    let many: Vec<ShardInsert> = (0..1201).map(|i| shard(&i.to_string())).collect();
    let mut r = rec("r", RunStatus::Running, Utc::now());
    a.upsert(&r).await.unwrap();
    r.status = RunStatus::Sharded;

    // A repeated shard id rolls the whole split back.
    let dup = [shard("0"), shard("0")];
    assert!(a.coordinate_shards(&r, &dup).await.is_err());
    assert_eq!(
        a.get("r").await.unwrap().unwrap().status,
        RunStatus::Running
    );
    assert_eq!(a.shard_progress("r").await.unwrap().total, 0);

    assert_eq!(
        b.coordinate_shards(&r, &many).await.unwrap(),
        CoordinateOutcome::NotOwner
    );
    assert_eq!(
        a.coordinate_shards(&r, &many).await.unwrap(),
        CoordinateOutcome::Sharded { inserted: 1201 },
        "more rows than one insert statement takes"
    );
    assert_eq!(
        a.get("r").await.unwrap().unwrap().status,
        RunStatus::Sharded
    );
    assert_eq!(a.shard_progress("r").await.unwrap().total, 1201);
    assert_eq!(
        a.coordinate_shards(&r, &[shard("x")]).await.unwrap(),
        CoordinateOutcome::Sharded { inserted: 0 },
        "a lost answer to this instance's own split"
    );
    assert_eq!(
        b.coordinate_shards(&r, &[shard("x")]).await.unwrap(),
        CoordinateOutcome::NotOwner
    );
    assert_eq!(a.shard_progress("r").await.unwrap().total, 1201);

    let mut c = rec("c", RunStatus::Running, Utc::now());
    a.upsert(&c).await.unwrap();
    a.request_cancel("c").await.unwrap();
    c.status = RunStatus::Sharded;
    assert_eq!(
        a.coordinate_shards(&c, &[shard("0")]).await.unwrap(),
        CoordinateOutcome::CancelRequested
    );
    assert_eq!(a.shard_progress("c").await.unwrap().total, 0);

    // A cancel flagged after the split: the sweep cancels the pending shards.
    a.request_cancel("r").await.unwrap();
    let mut s2 = rec("s2", RunStatus::Running, Utc::now());
    a.upsert(&s2).await.unwrap();
    s2.status = RunStatus::Sharded;
    a.coordinate_shards(&s2, &[shard("0"), shard("1")])
        .await
        .unwrap();
    assert_eq!(a.cancel_flagged_shards().await.unwrap(), 0);
    let mut conn = {
        use sqlx::Connection as _;
        sqlx::SqliteConnection::connect(&format!(
            "sqlite:{}",
            dir.path().join("split.db").display()
        ))
        .await
        .unwrap()
    };
    sqlx::query("UPDATE faucet_serve_runs SET cancel_requested = 'x' WHERE run_id = 's2'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(a.cancel_flagged_shards().await.unwrap(), 2);
    assert_eq!(a.shard_progress("s2").await.unwrap().cancelled, 2);
}

/// Pruning keeps a version a stored schedule pins, on a SQL history.
#[tokio::test]
async fn pruning_keeps_a_schedule_pinned_version() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "pins.db").await;
    let schedule: faucet_cli::serve::history::schedules::ScheduleRecord =
        serde_json::from_value(serde_json::json!({
            "id": "s1",
            "spec": {
                "name": "nightly",
                "cron": "0 3 * * *",
                "template": {"id": "orders", "version": "2"}
            },
            "created_at": "2026-01-01T00:00:00Z",
            "created_by": "u",
            "updated_at": "2026-01-01T00:00:00Z",
            "updated_by": "u",
            "revision": 1
        }))
        .unwrap();
    assert!(s.schedule_insert(&schedule).await.unwrap());
    let retain = faucet_cli::serve::history::templates::VERSION_RETAIN as u32;
    for _ in 0..retain + 3 {
        s.template_register(&templates::draft("orders", None))
            .await
            .unwrap();
    }
    let kept = s.template_versions("orders").await.unwrap();
    assert!(kept.contains(&2), "{kept:?}");
    assert!(!kept.contains(&1) && !kept.contains(&3), "{kept:?}");
}

#[tokio::test]
async fn claim_scans_progress_past_unreadable_run_and_shard_windows() {
    use faucet_cli::serve::history::{ShardInsert, sql::claim_window};
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "claim-scan.db").await;
    let now = Utc::now();
    let pools = ["default".to_owned(), "spare".to_owned()];
    let mut shards = Vec::new();
    for i in 0..claim_window(1) {
        let id = format!("unreadable-{i:02}");
        h.upsert(&rec(&id, RunStatus::Pending, now)).await.unwrap();
        shards.push(ShardInsert {
            shard_id: id,
            descriptor: serde_json::json!({"range": i}),
            size_estimate: Some(100),
        });
    }
    sqlx::query("UPDATE faucet_serve_runs SET body = 'unreadable'")
        .execute(h.pool())
        .await
        .unwrap();
    let ready = rec(
        "ready",
        RunStatus::Pending,
        now + ChronoDuration::seconds(1),
    );
    h.upsert(&ready).await.unwrap();
    assert!(h.claim_pending(1, &pools).await.unwrap().is_empty());
    assert!(
        h.claim_pending(1, &["other".into()])
            .await
            .unwrap()
            .is_empty()
    );
    let reordered = [pools[1].clone(), pools[0].clone()];
    assert_eq!(
        h.claim_pending(1, &reordered).await.unwrap()[0].run_id,
        "ready"
    );
    h.upsert(&rec("unreadable-00", RunStatus::Pending, now))
        .await
        .unwrap();
    assert_eq!(
        h.claim_pending(1, &pools).await.unwrap()[0].run_id,
        "unreadable-00"
    );

    let parent = rec("parent", RunStatus::Sharded, now);
    h.upsert(&parent).await.unwrap();
    shards.push(ShardInsert {
        shard_id: "ready".into(),
        descriptor: serde_json::json!({"range": "ready"}),
        size_estimate: Some(1),
    });
    h.insert_shards("parent", &shards).await.unwrap();
    sqlx::query(
        "UPDATE faucet_serve_shards SET descriptor = 'unreadable' WHERE shard_id <> 'ready'",
    )
    .execute(h.pool())
    .await
    .unwrap();
    assert!(h.claim_shards(1, &pools).await.unwrap().is_empty());
    assert_eq!(
        h.claim_shards(1, &reordered).await.unwrap()[0].shard_id,
        "ready"
    );
    sqlx::query(
        "UPDATE faucet_serve_shards SET descriptor = '{}' WHERE shard_id = 'unreadable-00'",
    )
    .execute(h.pool())
    .await
    .unwrap();
    assert_eq!(
        h.claim_shards(1, &pools).await.unwrap()[0].shard_id,
        "unreadable-00"
    );
}

#[tokio::test]
async fn completion_delivery_survives_restart_and_fences_stale_workers() {
    use faucet_cli::serve::callback::CompletionOutcome;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "outbox.db").await;
    let mut run = rec("callback", RunStatus::Running, Utc::now());
    run.callback = Some(
        serde_json::from_value(serde_json::json!({
            "url": "https://receiver.example/completion"
        }))
        .unwrap(),
    );
    h.upsert(&run).await.unwrap();
    run.status = RunStatus::Completed;
    run.records_written = 12;
    assert!(h.finalize_owned(&run).await.unwrap());
    assert!(!h.finalize_owned(&run).await.unwrap());
    drop(h);

    let h = store_with(&dir, "outbox.db", Duration::from_secs(3600), "successor").await;
    let peer = store_with(&dir, "outbox.db", Duration::from_secs(3600), "peer").await;
    let (a, b) = tokio::join!(
        h.claim_completion_callback(),
        peer.claim_completion_callback()
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let claim = match (a, b) {
        (Some(claim), None) | (None, Some(claim)) => claim,
        _ => panic!("exactly one replica must acquire the delivery"),
    };
    assert_eq!(claim.run_id, run.run_id);
    assert_eq!(claim.attempts, 1);
    assert!(claim.delivery.is_ok());
    sqlx::query("UPDATE faucet_serve_completion_callbacks SET lease_until = 0")
        .execute(h.pool())
        .await
        .unwrap();
    let replacement = peer.claim_completion_callback().await.unwrap().unwrap();
    assert_eq!(replacement.attempts, 2);
    assert!(
        !h.settle_completion_callback("callback", &claim.claim, &CompletionOutcome::Delivered)
            .await
            .unwrap()
    );
    assert!(
        peer.settle_completion_callback(
            "callback",
            &replacement.claim,
            &CompletionOutcome::Retry {
                delay: Duration::from_secs(60),
                reason: "receiver unavailable"
            }
        )
        .await
        .unwrap()
    );
    let status = h
        .completion_callback_status("callback")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            status.state.as_str(),
            status.attempts,
            status.error.as_deref()
        ),
        ("pending", 2, Some("receiver unavailable"))
    );
    assert!(h.claim_completion_callback().await.unwrap().is_none());
    sqlx::query("UPDATE faucet_serve_completion_callbacks SET due_at = 0")
        .execute(h.pool())
        .await
        .unwrap();
    let retry = h.claim_completion_callback().await.unwrap().unwrap();
    assert!(
        h.settle_completion_callback("callback", &retry.claim, &CompletionOutcome::Delivered)
            .await
            .unwrap()
    );
    let status = h
        .completion_callback_status("callback")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (status.state.as_str(), status.attempts, status.error),
        ("delivered", 3, None)
    );
    assert!(h.claim_completion_callback().await.unwrap().is_none());
}

#[tokio::test]
async fn completion_delivery_and_terminal_status_commit_together() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "outbox.db").await;
    let cb =
        serde_json::from_value(serde_json::json!({"url": "https://receiver.example"})).unwrap();
    let mut run = rec("pending", RunStatus::Pending, Utc::now());
    run.callback = Some(cb);
    h.upsert(&run).await.unwrap();
    assert!(!h.cancel_pending("missing").await.unwrap());
    let mut withdrawn = run.clone();
    withdrawn.run_id = "withdrawn".into();
    h.upsert(&withdrawn).await.unwrap();
    assert!(h.withdraw_pending("withdrawn").await.unwrap());
    assert!(
        h.completion_callback_status("withdrawn")
            .await
            .unwrap()
            .is_none()
    );

    sqlx::query(
        "CREATE TRIGGER refuse_callback BEFORE INSERT ON faucet_serve_completion_callbacks
        BEGIN SELECT RAISE(FAIL, 'outbox write refused'); END",
    )
    .execute(h.pool())
    .await
    .unwrap();
    assert!(h.cancel_pending("pending").await.is_err());
    assert_eq!(
        h.get("pending").await.unwrap().unwrap().status,
        RunStatus::Pending
    );
    sqlx::query("DROP TRIGGER refuse_callback")
        .execute(h.pool())
        .await
        .unwrap();
    assert!(h.cancel_pending("pending").await.unwrap());
    assert!(!h.cancel_pending("pending").await.unwrap());
    assert_eq!(
        h.get("pending").await.unwrap().unwrap().status,
        RunStatus::Cancelled
    );
    assert_eq!(
        h.completion_callback_status("pending")
            .await
            .unwrap()
            .unwrap()
            .state,
        "pending"
    );
}

#[tokio::test]
async fn deleting_a_tenant_removes_queued_completion_deliveries() {
    use faucet_cli::serve::history::tenants::TenantRecord;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "tenant-outbox.db").await;
    let now = Utc::now();
    let tenant = TenantRecord {
        id: "acme".into(),
        name: None,
        labels: BTreeMap::new(),
        limits: Default::default(),
        notifications: Vec::new(),
        notifications_sealed: None,
        suspended: false,
        created_at: now,
        updated_at: now,
        created_by: "admin".into(),
    };
    h.tenant_upsert(&tenant).await.unwrap();
    let mut run = rec("tenant-run", RunStatus::Pending, now);
    run.tenant = Some(tenant.id.clone());
    run.callback = Some(
        serde_json::from_value(serde_json::json!({
            "url": "https://receiver.example/completion"
        }))
        .unwrap(),
    );
    h.tenant_run_link(&run.run_id, &tenant.id).await.unwrap();
    h.upsert(&run).await.unwrap();
    assert!(h.cancel_pending(&run.run_id).await.unwrap());
    assert!(
        h.completion_callback_status(&run.run_id)
            .await
            .unwrap()
            .is_some()
    );

    let mut unlinked = run.clone();
    unlinked.run_id = "unlinked".into();
    h.upsert(&unlinked).await.unwrap();
    assert!(h.tenant_delete(&tenant.id).await.unwrap());
    h.tenant_upsert(&tenant).await.unwrap();
    assert!(h.cancel_pending(&unlinked.run_id).await.unwrap());
    assert!(
        h.completion_callback_status(&unlinked.run_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        h.completion_callback_status(&run.run_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(h.claim_completion_callback().await.unwrap().is_none());
}

/// #1168 R443: a database this binary refuses is not modified before the
/// refusal: no table or index is created in it.
#[tokio::test]
async fn a_refused_database_receives_no_writes() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("future.db");
    let url = format!("sqlite:{}?mode=rwc", path.display());
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        for stmt in [
            "CREATE TABLE faucet_serve_schema (id TEXT PRIMARY KEY, version TEXT NOT NULL)",
            "INSERT INTO faucet_serve_schema VALUES ('schema','99')",
        ] {
            sqlx::query(stmt).execute(&mut conn).await.unwrap();
        }
        conn.close().await.unwrap();
    }
    let err = SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i1".into(),
    )
    .await
    .err()
    .expect("a newer schema without min_readable is refused");
    assert!(
        faucet_cli::serve::history::sql::schema_too_new(&err),
        "{err}"
    );
    let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
    let objects: Vec<(String,)> = sqlx::query_as(
        "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        objects,
        vec![("faucet_serve_schema".to_string(),)],
        "nothing was created in a refused database"
    );
}

/// #1168 R438 / R439: a run whose label rows are incomplete or absent (a v11
/// peer wrote it, or a migration was interrupted) is indexed by the startup
/// pass and by the periodic repair, and a label filter then finds it.
#[tokio::test]
async fn label_rows_are_completed_at_startup_and_by_the_repair() {
    use faucet_cli::serve::history::labels::LabelFilter;
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("labels.db");
    let url = format!("sqlite:{}?mode=rwc", path.display());
    let labelled = |id: &str| {
        let mut labels = BTreeMap::new();
        labels.insert("env".to_string(), "prod".to_string());
        labels.insert("team".to_string(), "data".to_string());
        RunRecord::queued(id.into(), None, labels, None, Utc::now())
    };
    let filter = |raw: &str| ListFilter {
        labels: vec![LabelFilter::parse(raw).unwrap()],
        limit: 50,
        ..Default::default()
    };
    {
        let s = SqliteHistory::connect(
            &format!("sqlite:{}", path.display()),
            Duration::from_secs(60),
            Duration::from_secs(30),
            "i1".into(),
        )
        .await
        .unwrap();
        for id in ["a", "b", "c"] {
            s.upsert(&labelled(id)).await.unwrap();
        }
        assert_eq!(s.list(&filter("team:data")).await.unwrap().runs.len(), 3);
    }
    // Interrupted migration: run "a" kept one of its two labels and was never
    // marked complete; a v11 peer wrote "b" with no label rows at all.
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        for stmt in [
            "UPDATE faucet_serve_runs SET labels_v = NULL WHERE run_id IN ('a','b')",
            "DELETE FROM faucet_serve_run_labels WHERE run_id = 'a' AND key = 'team'",
            "DELETE FROM faucet_serve_run_labels WHERE run_id = 'b'",
        ] {
            sqlx::query(stmt).execute(&mut conn).await.unwrap();
        }
        conn.close().await.unwrap();
    }
    // Startup completes both before the server serves.
    let s = SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "i2".into(),
    )
    .await
    .unwrap();
    assert_eq!(
        s.list(&filter("team:data")).await.unwrap().runs.len(),
        3,
        "the startup pass restored the missing label rows"
    );
    // A peer that predates the marker writes a run after startup: the repair
    // finds it.
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        for stmt in [
            "UPDATE faucet_serve_runs SET labels_v = NULL WHERE run_id = 'c'",
            "DELETE FROM faucet_serve_run_labels WHERE run_id = 'c'",
        ] {
            sqlx::query(stmt).execute(&mut conn).await.unwrap();
        }
        conn.close().await.unwrap();
    }
    assert_eq!(s.list(&filter("env:prod")).await.unwrap().runs.len(), 2);
    assert_eq!(s.repair_labels(10).await.unwrap(), 1);
    assert_eq!(s.list(&filter("env:prod")).await.unwrap().runs.len(), 3);
    assert_eq!(s.repair_labels(10).await.unwrap(), 0, "nothing is left");
}

/// #1168 CORE-R19: a confirmed crossing is settled in the stored edge: it is
/// no longer pending, a retract cannot undo it, and the next rise opens a new
/// pending crossing.
#[tokio::test]
async fn a_confirmed_crossing_is_settled_and_cannot_be_retracted() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "edges.db").await;
    let first = s.trigger_edge_rise("q").await.unwrap().expect("rises");
    assert_eq!(s.trigger_edge_pending("q").await.unwrap(), Some(first));
    s.trigger_edge_confirm("q", first).await.unwrap();
    assert_eq!(s.trigger_edge_pending("q").await.unwrap(), None, "settled");
    s.trigger_edge_retract("q", first).await.unwrap();
    assert_eq!(
        s.trigger_edge_current("q").await.unwrap(),
        Some(first),
        "a confirmed crossing stays disarmed"
    );
    // Confirming an ordinal that is not the latest does nothing.
    s.trigger_edge_confirm("q", first + 5).await.unwrap();
    s.trigger_edge_rearm("q").await.unwrap();
    let second = s
        .trigger_edge_rise("q")
        .await
        .unwrap()
        .expect("rises again");
    assert_eq!(second, first + 1);
    assert_eq!(s.trigger_edge_pending("q").await.unwrap(), Some(second));
    // An unconfirmed rise can still be retracted.
    s.trigger_edge_retract("q", second).await.unwrap();
    assert_eq!(s.trigger_edge_pending("q").await.unwrap(), None);
}

/// #1168 R412: a rooted lineage read touches only the edges around its root;
/// an unreadable edge there is skipped and counted (`partial`), an unreadable
/// edge elsewhere is never read.
#[tokio::test]
async fn a_rooted_lineage_read_reports_unreadable_neighbours_and_ignores_the_rest() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "lineage.db").await;
    let mut conn = sqlx::SqliteConnection::connect(&format!(
        "sqlite:{}",
        dir.path().join("lineage.db").display()
    ))
    .await
    .unwrap();
    for (src, dst) in [("a", "b"), ("x", "y")] {
        sqlx::query("INSERT INTO faucet_catalog_edges (src_id, dst_id, last_seen, body) VALUES (?, ?, '2026-01-01T00:00:00.000000000Z', 'not json')")
            .bind(src)
            .bind(dst)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let report = s.catalog_lineage_report(Some("a"), 3).await.unwrap();
    assert!(report.edges.is_empty());
    assert_eq!(report.skipped, 1, "only the edge next to the root was read");
    let elsewhere = s.catalog_lineage_report(Some("z"), 3).await.unwrap();
    assert_eq!(
        elsewhere.skipped, 0,
        "an unrelated unreadable edge is not read"
    );
}

/// #1168 CORE-R21: an original-key marker of a version-2 trigger fire is not
/// taken over as an abandoned claim; another version-2 marker is a replay, a
/// real version-1 fire (another fingerprint) conflicts.
#[tokio::test]
async fn a_trigger_marker_is_never_taken_over_as_abandoned() {
    use faucet_cli::serve::history::{Claim, InDoubtPolicy};
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "markers.db").await;
    let window = Duration::from_secs(3600);
    let eager = || InDoubtPolicy {
        after: Duration::ZERO,
        takeover: true,
    };
    assert!(matches!(
        s.claim_idempotency_confirmed("trig:t:k", "v2-marker", "trigmarker:a", window, eager())
            .await
            .unwrap(),
        Claim::Fresh
    ));
    // Another version-2 event sharing the original key: a replay, not a conflict.
    assert!(matches!(
        s.claim_idempotency_confirmed("trig:t:k", "v2-marker", "trigmarker:b", window, eager())
            .await
            .unwrap(),
        Claim::Replay(id) if id == "trigmarker:a"
    ));
    // A version-1 fire (its own fingerprint) conflicts, however old the marker.
    assert!(matches!(
        s.claim_idempotency_confirmed("trig:t:k", "request-fp", "run-1", window, eager())
            .await
            .unwrap(),
        Claim::Conflict
    ));
    // Released, the key is free again.
    s.release_idempotency("trigmarker:a").await.unwrap();
    assert!(matches!(
        s.claim_idempotency_confirmed("trig:t:k", "request-fp", "run-1", window, eager())
            .await
            .unwrap(),
        Claim::Fresh
    ));
}

/// #1168 R412: the unrooted lineage read also skips an unreadable edge and
/// reports it, and an edge two hops reach is counted once.
#[tokio::test]
async fn the_whole_graph_read_skips_and_counts_unreadable_edges() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "whole.db").await;
    let mut conn = sqlx::SqliteConnection::connect(&format!(
        "sqlite:{}",
        dir.path().join("whole.db").display()
    ))
    .await
    .unwrap();
    for (src, dst) in [("a", "b"), ("b", "c")] {
        sqlx::query("INSERT INTO faucet_catalog_edges (src_id, dst_id, last_seen, body) VALUES (?, ?, '2026-01-01T00:00:00.000000000Z', 'not json')")
            .bind(src)
            .bind(dst)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let all = s.catalog_lineage_report(None, 3).await.unwrap();
    assert!(all.edges.is_empty());
    assert_eq!(all.skipped, 2);
    // Rooted at b, both edges touch the frontier at hop 1 and again at hop 2
    // (a and c are reached): each is still counted once.
    let rooted = s.catalog_lineage_report(Some("b"), 3).await.unwrap();
    assert_eq!(rooted.skipped, 2);
}

/// PR #1194 review (HIST-L7): the slim external read falls back to the plain
/// one when a body is not valid JSON, so a damaged edge costs only itself.
#[tokio::test]
async fn a_damaged_edge_does_not_fail_the_slim_external_lineage_read() {
    use faucet_cli::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "slim.db").await;
    let obs = |uri: &str, role| DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema: None,
        records: 1,
    };
    s.catalog_record(&CatalogUpdate {
        run_id: "r1".into(),
        pipeline: "p".into(),
        row: "default".into(),
        recorded_at: Utc::now(),
        sources: vec![obs("csv://src", DatasetRole::Source)],
        sink: obs("csv://dst", DatasetRole::Sink),
        column_lineage: Some(serde_json::json!({"fields": {"x": ["x"]}})),
    })
    .await
    .unwrap();
    let mut conn = sqlx::SqliteConnection::connect(&format!(
        "sqlite:{}",
        dir.path().join("slim.db").display()
    ))
    .await
    .unwrap();
    sqlx::query("INSERT INTO faucet_catalog_edges (src_id, dst_id, last_seen, body) VALUES ('x', 'y', '2026-01-01T00:00:00.000000000Z', 'not json')")
        .execute(&mut conn)
        .await
        .unwrap();
    let report = s.catalog_lineage_report(None, 3).await.unwrap();
    assert_eq!(report.edges.len(), 1, "the readable edge is returned");
    assert_eq!(report.skipped, 1, "the damaged one is counted");
    let public = serde_json::to_value(&report.edges[0]).unwrap();
    assert!(
        public["writers"][0].get("column_lineage").is_none(),
        "{public}"
    );
}

/// A migration step that hit a lock timeout (SQLSTATE 55P03) is retried, and
/// one that failed any other way is not (#1168, R441).
#[tokio::test]
async fn a_migration_step_retries_only_a_lock_timeout_by_code() {
    use faucet_cli::serve::history::HistoryError;
    use faucet_cli::serve::history::sql::{LOCK_TIMEOUT_TAG, retrying_locks};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = AtomicUsize::new(0);
    let out = retrying_locks("test step", || async {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(HistoryError::BackendClassified {
                message: format!("step: busy ({LOCK_TIMEOUT_TAG})"),
                transience: faucet_cli::serve::history::Transience::Transient,
            })
        } else {
            Ok(7)
        }
    })
    .await
    .unwrap();
    assert_eq!(out, 7);
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let calls = AtomicUsize::new(0);
    let err = retrying_locks("test step", || async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err::<(), _>(HistoryError::BackendClassified {
            message: "step: syntax error".into(),
            transience: faucet_cli::serve::history::Transience::Unknown,
        })
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("syntax error"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// ── #1168 R169: the schema-version row commits with its dataset ──────────────

mod catalog_timeline {
    use super::*;
    use faucet_cli::serve::history::catalog::{
        CatalogUpdate, DatasetObservation, DatasetRole, dataset_id,
    };
    use sqlx::Connection as _;

    fn update(run: &str, schema: serde_json::Value) -> CatalogUpdate {
        let obs = |uri: &str, role, schema| DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema,
            records: 3,
        };
        CatalogUpdate {
            run_id: run.into(),
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs("csv://src", DatasetRole::Source, None)],
            sink: obs("csv://sink", DatasetRole::Sink, Some(schema)),
            column_lineage: None,
        }
    }

    fn schema_a() -> serde_json::Value {
        serde_json::json!({"type": "object", "properties": {"id": {"type": "integer"}}})
    }

    async fn sql(path: &std::path::Path, statement: &str) -> u64 {
        let mut conn = sqlx::SqliteConnection::connect(&format!("sqlite:{}", path.display()))
            .await
            .unwrap();
        sqlx::query(statement)
            .execute(&mut conn)
            .await
            .unwrap()
            .rows_affected()
    }

    async fn timeline(s: &SqliteHistory) -> Vec<(u32, String)> {
        s.catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .map(|d| {
                d.schema_timeline
                    .iter()
                    .map(|v| (v.version, v.schema_hash.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// #1190 SERVE-HIST-L12: the schema timeline keeps the newest 200 versions;
    /// the dataset's version counter keeps counting.
    #[tokio::test]
    async fn the_schema_timeline_is_bounded_and_keeps_the_newest() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "bounded.db").await;
        for i in 0..250 {
            let schema = serde_json::json!({
                "type": "object",
                "properties": { format!("c{i}"): {"type": "integer"} }
            });
            s.catalog_record(&update(&format!("r{i}"), schema))
                .await
                .unwrap();
        }
        let detail = s
            .catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail.dataset.schema_versions, 250);
        let versions: Vec<u32> = detail.schema_timeline.iter().map(|v| v.version).collect();
        assert_eq!(versions.len(), 200);
        assert_eq!(versions.first(), Some(&51));
        assert_eq!(versions.last(), Some(&250));
    }

    /// A failing timeline insert rolls the whole observation back (no dataset
    /// pointing at a missing version); once it works, the next run records
    /// version 1.
    #[tokio::test]
    async fn a_failed_timeline_insert_rolls_the_dataset_back() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "timeline.db").await;
        let db = dir.path().join("timeline.db");
        sql(
            &db,
            "CREATE TRIGGER fail_sv BEFORE INSERT ON faucet_catalog_schema_versions \
             BEGIN SELECT RAISE(ABORT, 'boom'); END",
        )
        .await;
        assert!(s.catalog_record(&update("r1", schema_a())).await.is_err());
        assert!(
            s.catalog_get_dataset(&dataset_id("csv://sink"))
                .await
                .unwrap()
                .is_none(),
            "the dataset (and its skeleton) rolled back with the failed insert"
        );
        sql(&db, "DROP TRIGGER fail_sv").await;
        s.catalog_record(&update("r2", schema_a())).await.unwrap();
        let detail = s
            .catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail.dataset.schema_versions, 1);
        assert_eq!(detail.dataset.runs, 1, "a first observation counts once");
        assert_eq!(timeline(&s).await.len(), 1);
    }

    /// A dataset left pointing at a version the old two-step write never
    /// stored gets its latest timeline row back on the next observation.
    #[tokio::test]
    async fn the_latest_missing_version_is_healed() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "heal.db").await;
        let db = dir.path().join("heal.db");
        s.catalog_record(&update("r1", schema_a())).await.unwrap();
        let before = timeline(&s).await;
        assert_eq!(before.len(), 1);
        assert_eq!(
            sql(&db, "DELETE FROM faucet_catalog_schema_versions").await,
            1
        );
        assert!(timeline(&s).await.is_empty(), "the damage is in place");
        s.catalog_record(&update("r2", schema_a())).await.unwrap();
        assert_eq!(timeline(&s).await, before, "version 1 is restored");
        // A second observation changes nothing.
        s.catalog_record(&update("r3", schema_a())).await.unwrap();
        assert_eq!(timeline(&s).await, before);
    }

    /// A timeline row that disagrees with its dataset's own schema hash is
    /// replaced by the dataset's.
    #[tokio::test]
    async fn a_timeline_row_with_another_hash_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "mismatch.db").await;
        let db = dir.path().join("mismatch.db");
        s.catalog_record(&update("r1", schema_a())).await.unwrap();
        let good = timeline(&s).await;
        let hash = good[0].1.clone();
        sql(
            &db,
            &format!(
                "UPDATE faucet_catalog_schema_versions \
                 SET body = REPLACE(body, '{hash}', 'not-the-datasets-hash')"
            ),
        )
        .await;
        assert_eq!(timeline(&s).await[0].1, "not-the-datasets-hash");
        s.catalog_record(&update("r2", schema_a())).await.unwrap();
        assert_eq!(timeline(&s).await, good);
    }

    /// R553: a schema stored with the previous release's `items: {}` for an
    /// empty array and the same schema without it hash equal, so upgrading mints
    /// no spurious version.
    #[tokio::test]
    async fn an_old_shape_empty_array_does_not_mint_a_version_after_upgrade() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "r553.db").await;
        let old = serde_json::json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "tags": {"type": "array", "items": {}}}
        });
        let new = serde_json::json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "tags": {"type": "array"}}
        });
        s.catalog_record(&update("r1", old)).await.unwrap();
        s.catalog_record(&update("r2", new)).await.unwrap();
        assert_eq!(
            timeline(&s).await.len(),
            1,
            "same canonical schema, one version"
        );
        // A column genuinely named `items` of unknown type is a real column: gaining
        // it is a change.
        let with_items = serde_json::json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "tags": {"type": "array"}, "items": {}}
        });
        s.catalog_record(&update("r3", with_items)).await.unwrap();
        assert_eq!(timeline(&s).await.len(), 2);
    }

    /// R554: a run that sampled only empty objects records the empty schema as a
    /// real version (every column went away); the next normal run records the
    /// columns coming back.
    #[tokio::test]
    async fn an_all_empty_object_sample_records_the_dropped_columns() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "r554.db").await;
        s.catalog_record(&update("r1", schema_a())).await.unwrap();
        let empty =
            faucet_core::schema::infer_schema(&[serde_json::json!({}), serde_json::json!({})]);
        s.catalog_record(&update("r2", empty)).await.unwrap();
        s.catalog_record(&update("r3", schema_a())).await.unwrap();
        let detail = s
            .catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .unwrap();
        let versions: Vec<u32> = detail.schema_timeline.iter().map(|v| v.version).collect();
        assert_eq!(versions, [1, 2, 3]);
        assert!(
            detail.schema_timeline[1].diff.is_some(),
            "the dropped columns are listed"
        );
    }

    /// An undecodable stored timeline row is damage to replace, never a reason
    /// to fail every later observation of the dataset.
    #[tokio::test]
    async fn an_unreadable_timeline_row_is_replaced_not_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "unreadable.db").await;
        let db = dir.path().join("unreadable.db");
        s.catalog_record(&update("r1", schema_a())).await.unwrap();
        let good = timeline(&s).await;
        sql(
            &db,
            "UPDATE faucet_catalog_schema_versions SET body = '{not json'",
        )
        .await;
        s.catalog_record(&update("r2", schema_a())).await.unwrap();
        assert_eq!(timeline(&s).await, good, "the row was rewritten");
        let d = s
            .catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.dataset.runs, 2, "the observation itself was recorded");
    }

    /// The steady state reads the timeline row and writes nothing: with every
    /// insert and update on the table forbidden, observing an unchanged schema
    /// still succeeds.
    #[tokio::test]
    async fn an_intact_timeline_is_not_written_again() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "steady.db").await;
        let db = dir.path().join("steady.db");
        s.catalog_record(&update("r1", schema_a())).await.unwrap();
        for event in ["INSERT", "UPDATE"] {
            sql(
                &db,
                &format!(
                    "CREATE TRIGGER no_{event} BEFORE {event} ON faucet_catalog_schema_versions \
                     BEGIN SELECT RAISE(ABORT, 'no writes'); END"
                ),
            )
            .await;
        }
        s.catalog_record(&update("r2", schema_a())).await.unwrap();
        s.catalog_record(&update("r3", schema_a())).await.unwrap();
        assert_eq!(timeline(&s).await.len(), 1);
    }

    /// Run retention never prunes the timeline, so a heal never recreates a
    /// pruned row on every observation: the only statements that delete from
    /// it are the dataset-delete cascades and the observation's own bound on
    /// the timeline's length (SERVE-HIST-L12).
    #[tokio::test]
    async fn nothing_prunes_the_schema_timeline() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "noprune.db").await;
        s.catalog_record(&update("r1", schema_a())).await.unwrap();
        let before = timeline(&s).await;
        s.purge_expired(Duration::ZERO).await.unwrap();
        s.purge_run_logs(Duration::ZERO).await.unwrap();
        assert_eq!(timeline(&s).await, before);
        let sql_src = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/serve/history/sql.rs"),
        )
        .unwrap();
        let deletes: Vec<&str> = sql_src
            .lines()
            .filter(|l| l.contains("DELETE FROM faucet_catalog_schema_versions"))
            .collect();
        assert_eq!(
            deletes.len(),
            4,
            "per dialect, one dataset-delete cascade and the bounded-timeline prune \
             (SERVE-HIST-L12, run in the observation's own transaction): {deletes:?}"
        );
        // The cascades are one-line statements; the prune is built over
        // several lines.
        assert_eq!(
            deletes
                .iter()
                .filter(|l| l.contains("WHERE dataset_id="))
                .count(),
            2,
            "{deletes:?}"
        );
    }

    /// The heal runs through the fallback wrapper the server always uses.
    #[tokio::test]
    async fn the_heal_works_through_the_fallback_wrapper() {
        use faucet_cli::serve::history::fallback::FallbackHistory;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("wrapped.db");
        let wrapped = FallbackHistory::healthy(
            Box::new(store(&dir, "wrapped.db").await),
            Duration::from_secs(60),
            "sqlite",
        );
        wrapped
            .catalog_record(&update("r1", schema_a()))
            .await
            .unwrap();
        sql(&db, "DELETE FROM faucet_catalog_schema_versions").await;
        wrapped
            .catalog_record(&update("r2", schema_a()))
            .await
            .unwrap();
        let d = wrapped
            .catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.schema_timeline.len(), 1, "version 1 is back");
    }

    /// A history degraded to memory keeps the dataset and its timeline in step
    /// too (no heal is needed there: one lock covers both).
    #[tokio::test]
    async fn a_degraded_history_keeps_the_timeline_in_step() {
        use faucet_cli::serve::history::fallback::FallbackHistory;
        let h = FallbackHistory::degraded_at_startup(Duration::from_secs(60), "sqlite");
        h.catalog_record(&update("r1", schema_a())).await.unwrap();
        let b = serde_json::json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
        });
        h.catalog_record(&update("r2", b)).await.unwrap();
        h.catalog_record(&update(
            "r3",
            serde_json::json!({
                "type": "object",
                "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
            }),
        ))
        .await
        .unwrap();
        let d = h
            .catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.dataset.schema_versions as usize, d.schema_timeline.len());
        assert_eq!(d.schema_timeline.len(), 2);
    }

    /// A changed schema adds version 2 beside version 1, in one write.
    #[tokio::test]
    async fn a_changed_schema_appends_the_next_version() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(&dir, "next.db").await;
        s.catalog_record(&update("r1", schema_a())).await.unwrap();
        let b = serde_json::json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
        });
        s.catalog_record(&update("r2", b)).await.unwrap();
        let versions: Vec<u32> = timeline(&s).await.iter().map(|v| v.0).collect();
        assert_eq!(versions, [1, 2]);
    }
}

fn catalog_obs(
    uri: &str,
    role: faucet_cli::serve::history::catalog::DatasetRole,
    schema: Option<serde_json::Value>,
) -> faucet_cli::serve::history::catalog::DatasetObservation {
    faucet_cli::serve::history::catalog::DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema,
        records: 1,
    }
}

fn catalog_update(
    pipeline: &str,
    run: &str,
    sink_schema: Option<serde_json::Value>,
    facet: Option<serde_json::Value>,
) -> faucet_cli::serve::history::catalog::CatalogUpdate {
    use faucet_cli::serve::history::catalog::{CatalogUpdate, DatasetRole};
    CatalogUpdate {
        run_id: run.into(),
        pipeline: pipeline.into(),
        row: "default".into(),
        recorded_at: Utc::now(),
        sources: vec![catalog_obs("csv://src", DatasetRole::Source, None)],
        sink: catalog_obs("csv://dst", DatasetRole::Sink, sink_schema),
        column_lineage: facet,
    }
}

fn big_facet(bytes: usize) -> serde_json::Value {
    serde_json::json!({"fields": {"x": ["x"]}, "pad": "p".repeat(bytes)})
}

/// R231: two writers whose facets together pass the edge budget evict the
/// older writer (named, counted); a facet over the budget on its own is stored
/// opaque and flagged.
#[tokio::test]
async fn an_edge_over_its_writer_budget_evicts_or_stores_the_facet_opaque() {
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "edge-budget.db").await;
    s.catalog_record(&catalog_update(
        "pa",
        "r1",
        None,
        Some(big_facet(150 * 1024)),
    ))
    .await
    .unwrap();
    s.catalog_record(&catalog_update(
        "pb",
        "r2",
        None,
        Some(big_facet(150 * 1024)),
    ))
    .await
    .unwrap();
    let full = s.catalog_lineage_full(None, 5).await.unwrap();
    assert_eq!(full.edges.len(), 1);
    let edge = &full.edges[0];
    assert_eq!(edge.writers_evicted, 1, "{edge:?}");
    assert_eq!(edge.writers.len(), 1);
    assert_eq!(
        edge.writers[0].pipeline, "pb",
        "the writer just updated stays"
    );
    assert_eq!(edge.evicted_writers.len(), 1);
    assert_eq!(edge.evicted_writers[0].pipeline, "pa");

    s.catalog_record(&catalog_update(
        "pc",
        "r3",
        None,
        Some(big_facet(300 * 1024)),
    ))
    .await
    .unwrap();
    let full = s.catalog_lineage_full(None, 5).await.unwrap();
    let w = full.edges[0]
        .writers
        .iter()
        .find(|w| w.pipeline == "pc")
        .expect("the writer just updated is kept");
    assert!(w.facet_oversize, "{w:?}");
    assert!(w.column_lineage.is_none());
}

/// R553: a re-recorded schema that hashes differently but diffs to nothing
/// mints a version (the stored hash moves) without a visible diff.
#[tokio::test]
async fn a_schema_that_changes_only_its_hash_mints_a_version_with_no_diff() {
    use faucet_cli::serve::history::catalog::dataset_id;
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "no-diff.db").await;
    let first = serde_json::json!({"type": "object", "properties": {"a": {"type": "integer"}}});
    let second = serde_json::json!({
        "type": "object", "title": "same columns", "properties": {"a": {"type": "integer"}}
    });
    s.catalog_record(&catalog_update("p", "r1", Some(first), None))
        .await
        .unwrap();
    s.catalog_record(&catalog_update("p", "r2", Some(second), None))
        .await
        .unwrap();
    let ds = s
        .catalog_get_dataset(&dataset_id("csv://dst"))
        .await
        .unwrap()
        .expect("dataset recorded");
    assert_eq!(ds.dataset.schema_versions, 2);
    assert!(
        ds.schema_timeline.iter().all(|v| v.diff.is_none()),
        "no version carries a diff: {:?}",
        ds.schema_timeline
    );
}

/// A backend that implements none of the catalog reads answers the full
/// lineage read through the trait defaults: an empty report.
#[tokio::test]
async fn the_default_full_lineage_read_is_the_default_report() {
    use faucet_cli::serve::history::{
        Claim, DeleteOutcome, HistoryError, ListFilter, ListPage, RunHistory,
    };
    struct Bare;
    #[async_trait::async_trait]
    impl RunHistory for Bare {
        async fn claim_idempotency(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: Duration,
        ) -> Result<Claim, HistoryError> {
            unreachable!()
        }
        async fn upsert(&self, _: &RunRecord) -> Result<(), HistoryError> {
            unreachable!()
        }
        async fn get(&self, _: &str) -> Result<Option<RunRecord>, HistoryError> {
            unreachable!()
        }
        async fn list(&self, _: &ListFilter) -> Result<ListPage, HistoryError> {
            unreachable!()
        }
        async fn delete(&self, _: &str) -> Result<DeleteOutcome, HistoryError> {
            unreachable!()
        }
        async fn purge_expired(&self, _: Duration) -> Result<usize, HistoryError> {
            unreachable!()
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            unreachable!()
        }
        fn degraded(&self) -> bool {
            false
        }
    }
    let report = Bare.catalog_lineage_full(None, 3).await.unwrap();
    assert!(report.edges.is_empty());
    assert_eq!(report.skipped, 0);
}

/// #1190 SERVE-HIST-M1: a swap is guarded by the text stored in the row, so a
/// row written before a later `serde(default)` field existed can still be
/// replaced. A row holding a key this release does not know is a conflict.
#[tokio::test]
async fn swaps_match_the_stored_text_of_legacy_rows() {
    use faucet_cli::serve::history::schedules::{ScheduleRecord, ScheduleSpec};
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "legacy.db").await;
    let url = format!("sqlite:{}", dir.path().join("legacy.db").display());
    let spec: ScheduleSpec = serde_json::from_value(serde_json::json!({
        "name": "old", "cron": "0 2 * * *", "template": {"id": "t"}
    }))
    .unwrap();
    let rec = ScheduleRecord::new(spec, None, "alice", Utc::now());
    assert!(h.schedule_insert(&rec).await.unwrap());

    // Rewrite the stored body the way a release before `id` existed stored it.
    let mut body: serde_json::Value =
        serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
    body.as_object_mut().unwrap().remove("id");
    let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("UPDATE faucet_serve_schedules SET body = ? WHERE name = 'old'")
        .bind(body.to_string())
        .execute(&mut conn)
        .await
        .unwrap();

    let legacy = h.schedule_get("old").await.unwrap().unwrap();
    let mut next = legacy.clone();
    next.id = "fresh-id".into();
    assert!(
        h.schedule_replace(&legacy, &next).await.unwrap(),
        "a legacy row is replaced although its text differs from the re-encoding"
    );
    assert_eq!(h.schedule_get("old").await.unwrap().unwrap().id, "fresh-id");

    // A newer release's key the running decode does not know: a conflict.
    let mut body: serde_json::Value =
        serde_json::from_str(&serde_json::to_string(&next).unwrap()).unwrap();
    body.as_object_mut()
        .unwrap()
        .insert("from_the_future".into(), serde_json::json!(1));
    sqlx::query("UPDATE faucet_serve_schedules SET body = ? WHERE name = 'old'")
        .bind(body.to_string())
        .execute(&mut conn)
        .await
        .unwrap();
    let mut again = next.clone();
    again.id = "other".into();
    assert!(
        !h.schedule_replace(&next, &again).await.unwrap(),
        "a body with an unknown key is never swapped"
    );
}

// ── #1190 SERVE-HIST-M2: one unreadable row does not stall the rest ─────────

#[tokio::test]
async fn a_lenient_list_reports_an_undecodable_row_and_keeps_the_rest() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "lenient.db").await;
    let path = dir.path().join("lenient.db");
    let mut conn = sqlx::SqliteConnection::connect(&format!("sqlite:{}", path.display()))
        .await
        .unwrap();
    // A schedule body that is not a schedule (a newer release's shape, or
    // damage), and a feed row the same.
    sqlx::query(
        "INSERT INTO faucet_serve_schedules (name, tenant, updated_at, body) \
         VALUES ('broken', NULL, '2026-01-01T00:00:00.000000Z', '{\"not\": \"a schedule\"}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let strict = s.schedule_list().await;
    assert!(strict.is_err(), "the strict list fails on the bad row");
    let lenient = s.schedule_list_lenient().await.unwrap();
    assert!(lenient.rows.is_empty());
    assert_eq!(lenient.unreadable.len(), 1);
    assert_eq!(lenient.unreadable[0].key, "broken");
    assert!(
        !lenient.unreadable[0].error.contains("a schedule"),
        "the row's text is never in the report"
    );
    let feeds = s.feed_list_lenient().await.unwrap();
    assert!(feeds.rows.is_empty() && feeds.unreadable.is_empty());
}

#[tokio::test]
async fn lenient_token_and_tenant_lists_report_the_bad_row_and_keep_the_rest() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let s = store(&dir, "lenient-more.db").await;
    let path = dir.path().join("lenient-more.db");
    let mut conn = sqlx::SqliteConnection::connect(&format!("sqlite:{}", path.display()))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO faucet_feed_tokens (id, feed, updated_at, body) \
         VALUES ('tok-bad', 'f', '2026-01-01T00:00:00.000000Z', '{\"nope\": 1}')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO faucet_tenants (id, updated_at, body) \
         VALUES ('t-bad', '2026-01-01T00:00:00.000000Z', '[1]')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(s.feed_token_list(None).await.is_err());
    assert!(s.tenant_list().await.is_err());
    let tokens = s.feed_token_list_lenient(None).await.unwrap();
    assert!(tokens.rows.is_empty());
    // Keyed by the row's feed (A-4): an unreadable token blinds only its own
    // feed, so the reader needs the feed, not the token id.
    assert_eq!(tokens.unreadable[0].key, "f");
    let tenants = s.tenant_list_lenient().await.unwrap();
    assert!(tenants.rows.is_empty());
    assert_eq!(tenants.unreadable[0].key, "t-bad");
}

// ── #1190 SERVE-AUTO-L18: the tenant's feed limit holds under concurrency ────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_limited_feed_inserts_settle_to_the_limit() {
    use faucet_cli::serve::history::feeds::{FeedInsert, FeedRecord, FeedSpec};
    let dir = tempfile::tempdir().unwrap();
    let s = std::sync::Arc::new(store(&dir, "feeds-limit.db").await);
    let mut tasks = Vec::new();
    for i in 0..10 {
        let s = s.clone();
        tasks.push(tokio::spawn(async move {
            let spec: FeedSpec = serde_json::from_value(serde_json::json!({
                "name": format!("f{i}"), "tenant": "acme",
                "ingest": {"auth": {"tokens": "managed"}}
            }))
            .unwrap();
            let rec = FeedRecord::new(spec, "x", chrono::Utc::now());
            s.feed_insert_limited(&rec, 3, 0).await.unwrap()
        }));
    }
    let mut inserted = 0;
    let mut refused = 0;
    for t in tasks {
        match t.await.unwrap() {
            FeedInsert::Inserted => inserted += 1,
            FeedInsert::Limit(_) => refused += 1,
            FeedInsert::Exists => panic!("names are distinct"),
        }
    }
    assert_eq!((inserted, refused), (3, 7));
    assert_eq!(s.feed_count().await.unwrap(), 3);
}

/// #1190 SERVE-CORE-L13: the request digest of a confirmed claim answers a
/// replay before the config is loaded, only for the run that made the claim.
#[tokio::test]
async fn an_idempotency_claim_keeps_its_request_digest_at_the_sql_layer() {
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "digest.db").await;
    let w = Duration::from_secs(3600);
    assert_eq!(
        h.claim_idempotency("k", "fp", "run1", w).await.unwrap(),
        Claim::Fresh
    );
    // A claim with no digest (a release that predates them) replays nothing
    // by digest.
    assert_eq!(h.idempotency_by_digest("k", "d1", w).await.unwrap(), None);
    h.idempotency_set_digest("k", "run1", "d1").await.unwrap();
    assert_eq!(
        h.idempotency_by_digest("k", "d1", w)
            .await
            .unwrap()
            .as_deref(),
        Some("run1")
    );
    assert_eq!(h.idempotency_by_digest("k", "d2", w).await.unwrap(), None);
    assert_eq!(
        h.idempotency_by_digest("other", "d1", w).await.unwrap(),
        None
    );
    // A digest written for another run than the claim's is refused.
    h.idempotency_set_digest("k", "run9", "d9").await.unwrap();
    assert_eq!(h.idempotency_by_digest("k", "d9", w).await.unwrap(), None);
    assert_eq!(
        h.idempotency_by_digest("k", "d1", w)
            .await
            .unwrap()
            .as_deref(),
        Some("run1")
    );
    // An expired claim replays nothing, and a takeover of it (another run, its
    // own request) never matches the digest of the run it replaced.
    assert_eq!(
        h.idempotency_by_digest("k", "d1", Duration::ZERO)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        h.claim_idempotency("k", "fp2", "run2", Duration::ZERO)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(h.idempotency_by_digest("k", "d1", w).await.unwrap(), None);
    h.idempotency_set_digest("k", "run2", "d2").await.unwrap();
    assert_eq!(
        h.idempotency_by_digest("k", "d2", w)
            .await
            .unwrap()
            .as_deref(),
        Some("run2")
    );
}

/// A database written before request digests: its claims still read (replay,
/// conflict), have no digest, and take one once the column is added.
#[tokio::test]
async fn a_claim_stored_before_request_digests_still_reads() {
    use sqlx::Connection as _;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("idem-old.db");
    let url = format!("sqlite:{}?mode=rwc", path.display());
    {
        let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
        for stmt in [
            "CREATE TABLE faucet_serve_idem (key TEXT PRIMARY KEY, run_id TEXT NOT NULL, \
             fingerprint TEXT NOT NULL, claimed_at TEXT NOT NULL, phase TEXT)",
        ] {
            sqlx::query(stmt).execute(&mut conn).await.unwrap();
        }
        sqlx::query("INSERT INTO faucet_serve_idem VALUES ('old','run-old','fp',?, 'confirmed')")
            .bind(Utc::now().format("%Y-%m-%dT%H:%M:%S%.9fZ").to_string())
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let h = SqliteHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        "t".to_string(),
    )
    .await
    .unwrap();
    let w = Duration::from_secs(3600);
    assert_eq!(
        h.claim_idempotency("old", "fp", "run-new", w)
            .await
            .unwrap(),
        Claim::Replay("run-old".into())
    );
    assert_eq!(h.idempotency_by_digest("old", "d", w).await.unwrap(), None);
    h.idempotency_set_digest("old", "run-old", "d")
        .await
        .unwrap();
    assert_eq!(
        h.idempotency_by_digest("old", "d", w)
            .await
            .unwrap()
            .as_deref(),
        Some("run-old")
    );
}

/// The refusal counts a policy page shows are counted in SQL and equal what
/// listing the rows would give (#1190, SERVE-API-L15): template-parameter
/// refusals are left out, a row with no phase is a submit unless its
/// principal is `runtime`, and a malformed detail never aborts the count.
/// A damaged `detail` has no readable phase: the count reads it as the
/// in-memory listing does (the principal decides) and never aborts (E-C-9).
#[tokio::test]
async fn a_truncated_refusal_detail_is_read_by_its_principal() {
    use faucet_cli::serve::history::AuditEntry;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "refusals-damaged.db").await;
    let now = Utc::now();
    let entry = |n: u32, principal: &str, detail: &str| AuditEntry {
        id: format!("00000000-0000-7000-8000-{n:012}"),
        timestamp: now - ChronoDuration::minutes(n as i64),
        principal: principal.into(),
        role: "admin".into(),
        action: "policy.denied".into(),
        run_id: None,
        config_fingerprint: None,
        source_ip: None,
        tenant: None,
        target: None,
        detail: Some(detail.to_string()),
        result: "denied".into(),
    };
    // Cut off before its closing brace: the text says "submit", but it is no
    // JSON, and the writer was the runtime.
    h.record_audit(&entry(1, "runtime", r#"{"phase":"submit""#))
        .await
        .unwrap();
    h.record_audit(&entry(2, "alice", r#"{"phase":"submit""#))
        .await
        .unwrap();
    h.record_audit(&entry(3, "alice", r#"{"phase":"submit"}"#))
        .await
        .unwrap();
    let since = now - ChronoDuration::days(1);
    assert_eq!(h.policy_refusal_counts(None, since).await.unwrap(), (3, 2));
}

#[tokio::test]
async fn policy_refusal_counts_match_the_listing_arithmetic() {
    use faucet_cli::serve::history::AuditEntry;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "refusals.db").await;
    let now = Utc::now();
    let entry = |n: u32,
                 principal: &str,
                 tenant: Option<&str>,
                 target: Option<&str>,
                 detail: Option<&str>| AuditEntry {
        id: format!("00000000-0000-7000-8000-{n:012}"),
        timestamp: now - ChronoDuration::minutes(n as i64),
        principal: principal.into(),
        role: "admin".into(),
        action: "policy.denied".into(),
        run_id: None,
        config_fingerprint: None,
        source_ip: None,
        tenant: tenant.map(str::to_string),
        target: target.map(str::to_string),
        detail: detail.map(str::to_string),
        result: "denied".into(),
    };
    let rows = [
        entry(
            1,
            "alice",
            None,
            None,
            Some(r#"{"phase":"submit","rule":"r"}"#),
        ),
        entry(
            2,
            "runtime",
            None,
            None,
            Some(r#"{"phase":"runtime","rule":"r"}"#),
        ),
        entry(3, "alice", Some("acme"), None, Some(r#"{"rule":"r"}"#)),
        entry(4, "runtime", Some("acme"), None, None),
        entry(
            5,
            "alice",
            None,
            Some("template params"),
            Some(r#"{"phase":"submit"}"#),
        ),
        entry(6, "alice", None, None, Some("not json {")),
    ];
    for r in &rows {
        h.record_audit(r).await.unwrap();
    }
    let since = now - ChronoDuration::days(1);
    // Everything but the template-parameter row: 5 refusals; submit = rows 1, 3 and 6.
    assert_eq!(h.policy_refusal_counts(None, since).await.unwrap(), (5, 3));
    // The tenant's own: rows 3 (no phase, submit) and 4 (runtime).
    assert_eq!(
        h.policy_refusal_counts(Some("acme"), since).await.unwrap(),
        (2, 1)
    );
    assert_eq!(
        h.policy_refusal_counts(Some("none"), since).await.unwrap(),
        (0, 0)
    );
}

/// One grouped statement counts connections by status (#1190, SERVE-API-L16).
#[tokio::test]
async fn connection_status_counts_group_in_one_statement() {
    use faucet_cli::serve::history::tenants::ConnectionRecord;
    let dir = tempfile::tempdir().unwrap();
    let h = store(&dir, "conns.db").await;
    assert_eq!(h.connection_status_counts().await.unwrap(), (0, 0));
    let now = Utc::now();
    for (tenant, name, status) in [
        ("a", "x", "active"),
        ("a", "y", "needs_reauth"),
        ("b", "x", "active"),
    ] {
        let rec: ConnectionRecord = serde_json::from_value(serde_json::json!({
            "tenant": tenant, "name": name, "provider_type": "static", "sealed": "s",
            "status": status, "created_at": now, "updated_at": now, "updated_by": "t",
        }))
        .unwrap();
        h.connection_upsert(&rec).await.unwrap();
    }
    assert_eq!(h.connection_status_counts().await.unwrap(), (2, 1));
}
