//! Postgres run-history backend integration test (Phase 5, #127).
//!
//! Runs against `FAUCET_TEST_POSTGRES_URL` when set, otherwise against a
//! Postgres test container. Without Docker it skips locally and fails where
//! `FAUCET_REQUIRE_BACKENDS` is set (CI). It exercises the Postgres dialect of
//! the shared `history::sql` machinery (`$n` placeholders + `::text` casts)
//! that the SQLite tests cannot cover.
#![cfg(feature = "serve-history-postgres")]

use chrono::Utc;
use faucet_cli::serve::history::postgres::PostgresHistory;
use faucet_cli::serve::history::{
    AdmitOutcome, Claim, DeleteOutcome, Fence, InDoubtPolicy, ListFilter, RunHistory, RunRecord,
    RunStatus, ShardInsert, ShardOutcome,
};
use std::collections::BTreeMap;
use std::time::Duration;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;

/// `FAUCET_TEST_POSTGRES_URL` when set, else a fresh test container.
async fn postgres() -> Option<(Option<ContainerAsync<Postgres>>, String)> {
    if let Ok(url) = std::env::var("FAUCET_TEST_POSTGRES_URL") {
        return Some((None, url));
    }
    let pg = faucet_conformance::containers::start_or_skip(
        || Postgres::default().with_tag("16-alpine"),
        &Default::default(),
    )
    .await?;
    let port = pg.get_host_port_ipv4(5432).await.expect("postgres port");
    Some((
        Some(pg),
        format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"),
    ))
}

fn rec(id: &str, status: RunStatus) -> RunRecord {
    let now = Utc::now();
    let mut r = RunRecord::queued(
        id.into(),
        Some("pg-test".into()),
        BTreeMap::new(),
        None,
        now,
    );
    r.status = status;
    if status.is_terminal() {
        r.finished_at = Some(now);
    }
    r
}

#[tokio::test]
async fn postgres_backend_full_lifecycle() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };

    // Zero lease TTL → every run's lease is born expired, so the orphan written
    // below is recoverable by recover_orphans without waiting for a real TTL.
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::ZERO,
        "pg-test".into(),
    )
    .await
    .expect("connect postgres history (is FAUCET_TEST_POSTGRES_URL reachable?)");

    // Unique id prefix so repeated runs against a shared DB don't collide.
    let p = format!("pg-{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
    let id = |s: &str| format!("{p}-{s}");

    // upsert → get
    h.upsert(&rec(&id("1"), RunStatus::Running)).await.unwrap();
    let got = h.get(&id("1")).await.unwrap().expect("present");
    assert_eq!(got.status, RunStatus::Running);
    assert!(h.get(&id("missing")).await.unwrap().is_none());

    // idempotency: Fresh → Replay → Conflict (atomic INSERT ON CONFLICT path)
    let key = id("k");
    let w = Duration::from_secs(3600);
    assert_eq!(
        h.claim_idempotency(&key, "fp1", &id("r1"), w)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(
        h.claim_idempotency(&key, "fp1", &id("r2"), w)
            .await
            .unwrap(),
        Claim::Replay(id("r1"))
    );
    assert_eq!(
        h.claim_idempotency(&key, "fp2", &id("r3"), w)
            .await
            .unwrap(),
        Claim::Conflict
    );

    // list with a name filter + the keyset/cast SQL path
    let page = h
        .list(&ListFilter {
            name: Some("pg-test".into()),
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(page.runs.iter().any(|r| r.run_id == id("1")));

    // Multi-status membership on the Postgres dialect (the comma-wrapped
    // `position(… in $n)` clause): exact-token matching, no substring
    // false-positives, single-status and empty-vec (= all) both correct.
    h.upsert(&rec(&id("f1"), RunStatus::Failed)).await.unwrap();
    let both = h
        .list(&ListFilter {
            name: Some("pg-test".into()),
            status: vec![RunStatus::Running, RunStatus::Failed],
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(both.runs.iter().any(|r| r.run_id == id("1")));
    assert!(both.runs.iter().any(|r| r.run_id == id("f1")));
    let only_failed = h
        .list(&ListFilter {
            name: Some("pg-test".into()),
            status: vec![RunStatus::Failed],
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(only_failed.runs.iter().all(|r| r.run_id != id("1")));
    assert!(only_failed.runs.iter().any(|r| r.run_id == id("f1")));
    let unfiltered = h
        .list(&ListFilter {
            name: Some("pg-test".into()),
            status: Vec::new(),
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(unfiltered.runs.len() >= both.runs.len());

    // delete: running → 409-equivalent; terminal → deleted
    assert_eq!(
        h.delete(&id("1")).await.unwrap(),
        DeleteOutcome::StillRunning
    );
    h.upsert(&rec(&id("1"), RunStatus::Completed))
        .await
        .unwrap();
    assert_eq!(h.delete(&id("1")).await.unwrap(), DeleteOutcome::Deleted);

    // recover_orphans marks the leftover Running run failed
    h.upsert(&rec(&id("orphan"), RunStatus::Running))
        .await
        .unwrap();
    assert!(h.recover_orphans().await.unwrap() >= 1);
    assert_eq!(
        h.get(&id("orphan")).await.unwrap().unwrap().status,
        RunStatus::Failed
    );
}

/// #697 on the Postgres dialect: a version deprecation round-trips, `newest`
/// skips it, and deleting the version clears it.
#[tokio::test]
async fn postgres_version_deprecation_round_trips() {
    use faucet_cli::serve::history::templates::{DeprecationRecord, TemplateDraft, TemplateId};
    use faucet_cli::serve::load::ConfigFormat;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(30),
        "pg-test".into(),
    )
    .await
    .expect("connect postgres history");
    let id = format!("pgv{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
    for _ in 0..2 {
        h.template_register(&TemplateDraft {
            id: TemplateId::parse(&id).unwrap(),
            name: Some(id.clone()),
            description: None,
            body: format!("version: 1\nname: {id}\n"),
            format: ConfigFormat::Yaml,
            params: Default::default(),
            created_by: None,
            kind: faucet_cli::hub::TemplateKind::Pipeline,
        })
        .await
        .unwrap();
    }
    let marker = DeprecationRecord {
        deprecated_at: Utc::now(),
        deprecated_by: Some("admin".into()),
        reason: Some("bad build".into()),
    };
    h.template_set_version_deprecation(&id, 2, Some(&marker))
        .await
        .unwrap();
    let st = h.template_state(&id).await.unwrap();
    assert_eq!(st.newest, Some(1));
    assert_eq!(st.deprecated_versions.len(), 1);
    let stored = &st.deprecated_versions[0].record;
    assert_eq!(stored.reason.as_deref(), Some("bad build"));
    assert_eq!(stored.deprecated_by.as_deref(), Some("admin"));
    h.template_delete(&id, None).await.unwrap();
    assert!(
        h.template_version_deprecations(&id)
            .await
            .unwrap()
            .is_empty()
    );
}

/// #856 on the Postgres dialect: test results record, read back newest
/// first, prune per version and cascade on delete; a launch keeps its
/// skipped-tests note.
#[tokio::test]
async fn postgres_template_test_results_and_launch_notes() {
    use faucet_cli::serve::history::templates::{
        RESULTS_RETAIN, TemplateDraft, TemplateId, TemplateTestResult,
    };
    use faucet_cli::serve::load::ConfigFormat;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(30),
        "pg-test".into(),
    )
    .await
    .expect("connect postgres history");
    let id = format!("pgt{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
    h.template_register(&TemplateDraft {
        id: TemplateId::parse(&id).unwrap(),
        name: Some(id.clone()),
        description: None,
        body: format!("version: 1\nname: {id}\n"),
        format: ConfigFormat::Yaml,
        params: Default::default(),
        created_by: None,
        kind: faucet_cli::hub::TemplateKind::Pipeline,
    })
    .await
    .unwrap();
    let base = TemplateTestResult::new(&id, 1, "sha".into(), Default::default(), None);
    for i in 0..(RESULTS_RETAIN + 2) {
        let mut r = base.clone();
        r.result_id = format!("{}-{i}", base.result_id);
        r.recorded_at = base.recorded_at + chrono::Duration::seconds(i as i64);
        h.template_record_test(&r).await.unwrap();
    }
    let got = h.template_test_results(&id, Some(1), 100).await.unwrap();
    assert_eq!(got.len(), RESULTS_RETAIN);
    assert!(got[0].recorded_at > got[1].recorded_at);
    assert_eq!(
        h.template_test_results(&id, None, 3).await.unwrap().len(),
        3
    );
    // A label move re-checks its evidence in the same transaction (#856).
    let pass = TemplateTestResult::new(
        &id,
        1,
        "sha".into(),
        faucet_cli::template_tests::result::BundleOutcome {
            cases: vec![faucet_cli::template_tests::result::CaseResult {
                name: "c".into(),
                source: "bundle".into(),
                origin: "explicit".into(),
                passed: true,
                attempts: 1,
                duration_ms: 0,
                failure: None,
            }],
            ..Default::default()
        },
        None,
    );
    let mut pass = pass;
    pass.recorded_at = base.recorded_at + chrono::Duration::seconds(100);
    h.template_record_test(&pass).await.unwrap();
    let stale = faucet_cli::serve::history::templates::EvidenceClaim {
        result_id: base.result_id.clone(),
        body_sha256: "sha".into(),
    };
    assert!(matches!(
        h.template_launch(&id, 1, Some("root"), Some(&stale)).await,
        Err(faucet_cli::serve::history::HistoryError::StaleEvidence(_))
    ));
    let claim = faucet_cli::serve::history::templates::EvidenceClaim {
        result_id: pass.result_id.clone(),
        body_sha256: "sha".into(),
    };
    h.template_launch(&id, 1, Some("root"), Some(&claim))
        .await
        .unwrap();
    h.template_set_tag(&id, "prod", 1, Some(&claim))
        .await
        .unwrap();
    assert_eq!(
        h.template_launches(&id).await.unwrap()[0]
            .evidence
            .as_deref(),
        Some(pass.result_id.as_str())
    );
    assert_eq!(
        h.template_tag_records(&id).await.unwrap()[0]
            .evidence
            .as_deref(),
        Some(pass.result_id.as_str())
    );
    h.meta_put(&id, "1.13").await.unwrap();
    assert_eq!(h.meta_get(&id).await.unwrap().as_deref(), Some("1.13"));
    h.template_delete(&id, None).await.unwrap();
    assert!(
        h.template_test_results(&id, None, 5)
            .await
            .unwrap()
            .is_empty()
    );
}

/// #914: instances that start together all migrate a fresh database; none
/// loses the `CREATE TABLE IF NOT EXISTS` race and starts degraded.
#[tokio::test]
async fn concurrent_connects_on_a_fresh_database_all_succeed() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let db = format!(
        "faucet_race_{}",
        Utc::now().timestamp_nanos_opt().unwrap_or(0)
    );
    let admin = sqlx::PgPool::connect(&url).await.expect("admin connection");
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(&admin)
        .await
        .expect("create the scratch database");
    let fresh = match url.rsplit_once('/') {
        Some((base, _)) => format!("{base}/{db}"),
        None => panic!("no database in {url}"),
    };
    let connects = (0..8).map(|i| {
        let fresh = fresh.clone();
        tokio::spawn(async move {
            PostgresHistory::connect(
                &fresh,
                Duration::from_secs(3600),
                Duration::from_secs(30),
                format!("race-{i}"),
            )
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
        })
    });
    let results = futures::future::join_all(connects).await;
    let failures: Vec<String> = results
        .into_iter()
        .map(|r| r.expect("connect task"))
        .filter_map(Result::err)
        .collect();
    assert!(
        failures.is_empty(),
        "every instance migrates the fresh database: {failures:?}"
    );
}

/// The name-substring, pool and dataset filters (#998) on the Postgres
/// dialect: case-sensitive, wildcards as text, the dataset only in usage.
#[tokio::test]
async fn postgres_list_filters_match_name_pool_and_usage_dataset() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        "pg-filters".into(),
    )
    .await
    .expect("connect postgres history");
    let p = format!("pf{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
    let put = async |id: &str, name: &str, pool: &str, dataset: Option<&str>, label: bool| {
        let mut r = rec(&format!("{p}-{id}"), RunStatus::Completed);
        r.name = Some(format!("{p}-{name}"));
        r.pool = pool.into();
        if label {
            r.labels.insert("dataset_id".into(), format!("{p}-ds"));
        }
        r.invocations
            .push(faucet_cli::serve::history::InvocationRecord {
                row_id: "r".into(),
                parent_record_key: None,
                run_id: None,
                records_written: 1,
                duration_ms: 0,
                error: None,
                usage: dataset.map(|d| faucet_cli::usage::UsageRecord {
                    run_id: id.into(),
                    pipeline: "x".into(),
                    row: "r".into(),
                    source_kind: "file".into(),
                    sink_kind: "file".into(),
                    dataset_id: Some(format!("{p}-{d}")),
                    dataset_uri: None,
                    recorded_at: Utc::now(),
                    duration_ms: 0,
                    failed: false,
                    usage: Default::default(),
                    cost: Default::default(),
                    tenant: None,
                }),
                batches: None,
                source_lag: None,
                rows: None,
                skipped: false,
                status: None,
                feed_error: None,
                dataset: None,
            });
        h.upsert(&r).await.unwrap();
    };
    put("a", "orders", "default", Some("ds"), false).await;
    put("b", "Orders-50%_off", "gpu", Some("DS"), false).await;
    put("c", "customers", "gpu", None, true).await;
    let ids = async |f: ListFilter| {
        let mut ids: Vec<String> = h
            .list(&ListFilter {
                limit: 50,
                ..f.clone()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .map(|r| r.run_id.trim_start_matches(&format!("{p}-")).to_string())
            .collect();
        ids.sort();
        let counted: u64 = h.count_by_status(&f).await.unwrap().values().sum();
        assert_eq!(counted as usize, ids.len(), "{f:?}");
        ids
    };
    let named = |n: &str| ListFilter {
        name_contains: Some(format!("{p}-{n}")),
        ..Default::default()
    };
    assert_eq!(ids(named("Orders")).await, ["b"]);
    assert_eq!(ids(named("Orders-50%_")).await, ["b"]);
    assert!(ids(named("O_ders")).await.is_empty());
    let mut f = named("");
    f.pool = Some("gpu".into());
    assert_eq!(ids(f).await, ["b", "c"]);
    let ds = ListFilter {
        dataset_id: Some(format!("{p}-ds")),
        ..Default::default()
    };
    assert_eq!(ids(ds).await, ["a"]);
}

/// Policy versions append once per (scope, version), list newest first, and
/// delete per scope — on Postgres's own statements.
#[tokio::test]
async fn postgres_policy_versions_append_once_list_and_delete() {
    use faucet_cli::serve::history::policies::PolicyVersionRecord;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        "pg-policy".into(),
    )
    .await
    .expect("connect postgres history");
    // A scope of its own, so a shared database does not collide.
    let scope = format!("tenant:p{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
    let version = |version: u32| PolicyVersionRecord {
        scope: scope.clone(),
        version,
        spec: serde_json::json!({ "rules": [] }),
        created_at: Utc::now(),
        created_by: "alice".into(),
        approved_by: None,
        reason: Some(format!("v{version}")),
        change_id: None,
        restores: None,
    };
    assert!(h.policy_version_insert(&version(1)).await.unwrap());
    assert!(h.policy_version_insert(&version(2)).await.unwrap());
    assert!(!h.policy_version_insert(&version(2)).await.unwrap());
    let all: Vec<u32> = h
        .policy_versions(&scope, 0)
        .await
        .unwrap()
        .iter()
        .map(|r| r.version)
        .collect();
    assert_eq!(all, vec![2, 1]);
    assert_eq!(h.policy_versions(&scope, 1).await.unwrap().len(), 1);
    assert_eq!(
        h.policy_version_get(&scope, 1)
            .await
            .unwrap()
            .unwrap()
            .reason
            .as_deref(),
        Some("v1")
    );
    assert!(h.policy_version_get(&scope, 9).await.unwrap().is_none());
    assert_eq!(h.policy_versions_delete(&scope).await.unwrap(), 2);
    assert!(h.policy_versions(&scope, 0).await.unwrap().is_empty());
}

fn tenant_rec(id: &str) -> faucet_cli::serve::history::tenants::TenantRecord {
    let now = Utc::now();
    faucet_cli::serve::history::tenants::TenantRecord {
        id: id.into(),
        name: None,
        labels: BTreeMap::new(),
        limits: Default::default(),
        notifications: Vec::new(),
        notifications_sealed: None,
        suspended: false,
        created_at: now,
        updated_at: now,
        created_by: "t".into(),
    }
}

fn connection_rec(
    tenant: &str,
    sealed: &str,
) -> faucet_cli::serve::history::tenants::ConnectionRecord {
    use faucet_cli::serve::history::tenants::{ConnectionRecord, ConnectionStatus, new_generation};
    let now = Utc::now();
    ConnectionRecord {
        tenant: tenant.into(),
        name: "crm".into(),
        provider_type: "static".into(),
        connect_provider: None,
        sealed: sealed.into(),
        status: ConnectionStatus::Active,
        reauth_reason: None,
        created_at: now,
        updated_at: now,
        updated_by: "t".into(),
        generation: new_generation(),
    }
}

/// A connection written while its tenant is being deleted never outlives
/// the tenant, whichever of the two takes the tenant row first.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // waits a fixed window to show a write is blocked
async fn a_connection_write_racing_a_tenant_delete_leaves_nothing() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = std::sync::Arc::new(
        PostgresHistory::connect(
            &url,
            Duration::from_secs(3600),
            Duration::from_secs(30),
            "pg-race".into(),
        )
        .await
        .expect("connect postgres history"),
    );
    let admin = sqlx::PgPool::connect(&url).await.expect("admin connection");
    let p = format!("race{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));

    assert!(
        !h.connection_insert_new(&connection_rec(&format!("{p}-none"), "x"))
            .await
            .unwrap()
    );
    let plain = format!("{p}-plain");
    h.tenant_upsert(&tenant_rec(&plain)).await.unwrap();
    assert!(
        h.connection_insert_new(&connection_rec(&plain, "a"))
            .await
            .unwrap()
    );
    assert!(
        !h.connection_insert_new(&connection_rec(&plain, "b"))
            .await
            .unwrap()
    );
    assert!(
        h.connection_upsert_in_tenant(&connection_rec(&plain, "c"))
            .await
            .unwrap()
    );
    assert_eq!(
        h.connection_get(&plain, "crm")
            .await
            .unwrap()
            .unwrap()
            .sealed,
        "c"
    );

    // The delete holds the tenant row first: the write waits, then writes nothing.
    let first = format!("{p}-delete-first");
    h.tenant_upsert(&tenant_rec(&first)).await.unwrap();
    let mut tx = admin.begin().await.unwrap();
    sqlx::query("DELETE FROM faucet_tenants WHERE id=$1")
        .bind(&first)
        .execute(&mut *tx)
        .await
        .unwrap();
    let writer = {
        let h = h.clone();
        let rec = connection_rec(&first, "late");
        tokio::spawn(async move { h.connection_insert_new(&rec).await })
    };
    let upserter = {
        let h = h.clone();
        let rec = connection_rec(&first, "late");
        tokio::spawn(async move { h.connection_upsert_in_tenant(&rec).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!writer.is_finished(), "the write waits on the tenant row");
    sqlx::query("DELETE FROM faucet_tenant_connections WHERE tenant=$1")
        .bind(&first)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(!writer.await.unwrap().unwrap());
    assert!(!upserter.await.unwrap().unwrap());
    assert!(h.connection_list(&first).await.unwrap().is_empty());

    // The write holds the tenant row first: the delete waits, then removes it.
    let second = format!("{p}-write-first");
    h.tenant_upsert(&tenant_rec(&second)).await.unwrap();
    let mut tx = admin.begin().await.unwrap();
    sqlx::query("SELECT id FROM faucet_tenants WHERE id=$1 FOR KEY SHARE")
        .bind(&second)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO faucet_tenant_connections (tenant, name, status, updated_at, body) \
         VALUES ($1, 'crm', 'active', '2026-01-01T00:00:00Z', '{}')",
    )
    .bind(&second)
    .execute(&mut *tx)
    .await
    .unwrap();
    let deleter = {
        let h = h.clone();
        let id = second.clone();
        tokio::spawn(async move { h.tenant_delete(&id).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!deleter.is_finished(), "the delete waits on the tenant row");
    tx.commit().await.unwrap();
    assert!(deleter.await.unwrap().unwrap());
    let left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM faucet_tenant_connections WHERE tenant=$1")
            .bind(&second)
            .fetch_one(&admin)
            .await
            .unwrap();
    assert_eq!(left, 0, "no connection outlives its tenant");

    // Real calls racing each other leave either the tenant or nothing.
    for i in 0..40 {
        let id = format!("{p}-loop{i}");
        h.tenant_upsert(&tenant_rec(&id)).await.unwrap();
        let rec = connection_rec(&id, "x");
        let (_, deleted) = tokio::join!(
            async {
                if i % 2 == 0 {
                    h.connection_insert_new(&rec).await.unwrap()
                } else {
                    h.connection_upsert_in_tenant(&rec).await.unwrap()
                }
            },
            h.tenant_delete(&id)
        );
        assert!(deleted.unwrap());
        assert!(
            h.connection_list(&id).await.unwrap().is_empty(),
            "iteration {i} left a connection without a tenant"
        );
    }
}

/// The database clock, conditional launches, a fenced run start and an atomic
/// split on Postgres.
#[tokio::test]
async fn postgres_db_clock_fenced_start_and_atomic_split() {
    use faucet_cli::serve::history::{CoordinateOutcome, HistoryError, ShardInsert};
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let connect = |me: &str| {
        let url = url.clone();
        let me = me.to_string();
        async move {
            PostgresHistory::connect(&url, Duration::from_secs(60), Duration::from_secs(30), me)
                .await
                .unwrap()
        }
    };
    let a = connect("pg-a").await;
    let b = connect("pg-b").await;
    let db = a.db_now().await.unwrap();
    assert!((db - Utc::now()).num_seconds().abs() < 10, "{db}");

    let mut r = rec("pg-split", RunStatus::Running);
    a.upsert(&r).await.unwrap();
    assert!(a.start_owned(&r).await.unwrap());
    assert!(!b.start_owned(&r).await.unwrap());
    r.status = RunStatus::Sharded;
    let shard = |id: &str| ShardInsert {
        shard_id: id.into(),
        descriptor: serde_json::json!({ "id": id }),
        size_estimate: None,
    };
    assert!(
        a.coordinate_shards(&r, &[shard("0"), shard("0")])
            .await
            .is_err()
    );
    assert_eq!(
        a.get("pg-split").await.unwrap().unwrap().status,
        RunStatus::Running
    );
    assert_eq!(
        b.coordinate_shards(&r, &[shard("0")]).await.unwrap(),
        CoordinateOutcome::NotOwner
    );
    let many: Vec<ShardInsert> = (0..700).map(|i| shard(&i.to_string())).collect();
    assert_eq!(
        a.coordinate_shards(&r, &many).await.unwrap(),
        CoordinateOutcome::Sharded { inserted: 700 }
    );
    assert_eq!(
        a.coordinate_shards(&r, &many).await.unwrap(),
        CoordinateOutcome::Sharded { inserted: 0 }
    );
    a.request_cancel("pg-split").await.unwrap();
    assert_eq!(a.shard_progress("pg-split").await.unwrap().cancelled, 700);
    assert_eq!(
        a.cancel_flagged_shards().await.unwrap(),
        0,
        "nothing left pending"
    );

    let rep = a.reclaim_orphans(3).await.unwrap();
    assert_eq!(
        (rep.requeued, rep.failed),
        (0, 0),
        "a live lease on the database clock"
    );

    let draft = faucet_cli::serve::history::templates::TemplateDraft {
        id: faucet_cli::serve::history::templates::TemplateId::parse("pg-launch").unwrap(),
        kind: faucet_cli::hub::TemplateKind::Pipeline,
        name: None,
        description: None,
        body: "version: 1\n".into(),
        format: faucet_cli::serve::load::ConfigFormat::Yaml,
        params: Default::default(),
        created_by: None,
    };
    for _ in 0..2 {
        a.template_register(&draft).await.unwrap();
    }
    a.template_launch("pg-launch", 1, None, None).await.unwrap();
    assert!(matches!(
        a.template_launch_expecting("pg-launch", 2, None, None, Some(None))
            .await,
        Err(HistoryError::LaunchRaced { found: Some(1), .. })
    ));
    assert_eq!(
        a.template_launch_expecting("pg-launch", 2, None, None, Some(Some(1)))
            .await
            .unwrap(),
        Some(2)
    );
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", Utc::now().timestamp_nanos_opt().unwrap_or(0))
}

/// Issue #1100 C4: the lease statements run in a transaction with its own
/// statement timeout, the lost-lease check is one statement, and a renewal
/// blocked behind another session's row lock fails instead of waiting.
#[tokio::test]
async fn postgres_lease_statements_are_bounded_and_batched() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let ttl = Duration::from_millis(1500);
    let (a_id, b_id) = (unique("lease-a"), unique("lease-b"));
    let a = PostgresHistory::connect(&url, Duration::from_secs(3600), ttl, a_id.clone())
        .await
        .expect("connect a");
    let b = PostgresHistory::connect(&url, Duration::from_secs(3600), ttl, b_id)
        .await
        .expect("connect b");
    let (mine, other) = (unique("run-mine"), unique("run-other"));
    a.upsert(&rec(&mine, RunStatus::Running)).await.unwrap();
    a.upsert(&rec(&other, RunStatus::Running)).await.unwrap();

    assert_eq!(a.renew_leases().await.unwrap(), 2);
    assert_eq!(
        a.renew_leases_except(std::slice::from_ref(&other))
            .await
            .unwrap(),
        1
    );
    assert_eq!(a.renew_shard_leases().await.unwrap(), 0);

    let keys: Vec<_> = [
        mine.clone(),
        other.clone(),
        unique("run-missing"),
        format!("{mine}::0"),
    ]
    .into_iter()
    .map(faucet_cli::serve::history::LeaseKey::unclaimed)
    .collect();
    assert!(a.leases_lost(&keys).await.unwrap().is_empty());
    let mut lost: Vec<String> = b
        .leases_lost(&keys)
        .await
        .unwrap()
        .into_iter()
        .map(|l| l.key)
        .collect();
    lost.sort();
    let mut expected = vec![mine.clone(), other.clone()];
    expected.sort();
    assert_eq!(lost, expected);
    for key in [&mine, &other] {
        assert!(b.lease_lost(key).await.unwrap());
        assert!(!a.lease_lost(key).await.unwrap());
    }

    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("UPDATE faucet_serve_runs SET name = name WHERE run_id = $1")
        .bind(&mine)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let blocked = a.renew_leases().await;
    let waited = started.elapsed();
    assert!(blocked.is_err(), "a renewal behind a row lock is cut off");
    assert!(
        waited >= Duration::from_millis(900) && waited < Duration::from_secs(10),
        "cut at the statement timeout (1s for a 1.5s lease), waited {waited:?}"
    );
    blocker.rollback().await.unwrap();
    assert_eq!(a.renew_leases().await.unwrap(), 2, "and works again after");
    let timeout: String = sqlx::query_scalar("SHOW statement_timeout")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(timeout, "0", "no session keeps the lease timeout");
}

/// Issue #1100 C3: a batch of log lines stores what line-by-line inserts
/// store, on Postgres too, including when keys are already taken.
#[tokio::test]
async fn postgres_run_log_batches_match_line_by_line_inserts() {
    use faucet_cli::serve::history::{RUN_LOG_TRUNCATED_SEQ, RunLogLine};
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(30),
        unique("logs"),
    )
    .await
    .expect("connect");
    let line = |seq: u64, text: &str| RunLogLine {
        seq,
        ts: "2026-01-01T00:00:00.000Z".into(),
        level: "INFO".into(),
        line: text.into(),
        attrs: if seq.is_multiple_of(5) {
            [("row".to_string(), format!("r{seq}"))].into()
        } else {
            Default::default()
        },
    };
    let mut many: Vec<RunLogLine> = (1..=1203u64).map(|i| line(i, &format!("l{i}"))).collect();
    many.push(line(RUN_LOG_TRUNCATED_SEQ, "truncated"));
    let clash = vec![
        line(10, "mine 10"),
        line(12, "mine 12"),
        line(12, "mine 12 again"),
        line(40, "mine 40"),
    ];
    for (name, before, lines) in [
        ("plain", Vec::new(), many),
        (
            "clash",
            vec![line(10, "theirs 10"), line(11, "theirs 11")],
            clash,
        ),
    ] {
        let (batched, single) = (unique(&format!("{name}-b")), unique(&format!("{name}-s")));
        for run in [&batched, &single] {
            for l in &before {
                h.record_run_logs(run, std::slice::from_ref(l))
                    .await
                    .unwrap();
            }
        }
        h.record_run_logs(&batched, &lines).await.unwrap();
        for l in &lines {
            h.record_run_logs(&single, std::slice::from_ref(l))
                .await
                .unwrap();
        }
        let stored = |run: String| {
            let h = &h;
            async move {
                let page = h.list_run_logs(&run, None, 5000).await.unwrap();
                let rows: Vec<(u64, String, std::collections::BTreeMap<String, String>)> = page
                    .lines
                    .iter()
                    .map(|l| (l.seq, l.line.clone(), l.attrs.clone()))
                    .collect();
                (rows, page.truncated)
            }
        };
        let (b_rows, b_trunc) = stored(batched).await;
        let (s_rows, s_trunc) = stored(single).await;
        assert_eq!(b_rows, s_rows, "{name}");
        assert_eq!(b_trunc, s_trunc, "{name}");
        if name == "clash" {
            let texts: Vec<&str> = b_rows.iter().map(|r| r.1.as_str()).collect();
            assert_eq!(
                texts,
                vec![
                    "theirs 10",
                    "theirs 11",
                    "mine 10",
                    "mine 12",
                    "mine 12 again",
                    "mine 40"
                ]
            );
        } else {
            assert_eq!(b_rows.len(), 1203);
            assert!(b_trunc);
        }
    }
}

/// Issue #1100 C5: each rewritten delete parses on Postgres and removes
/// exactly the rows its `NOT IN` form removed.
#[tokio::test]
async fn postgres_exists_deletes_match_the_not_in_deletes() {
    use faucet_cli::serve::history::sql::{Dialect, Stmts};
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(30),
        unique("purge"),
    )
    .await
    .expect("connect");
    let tag = unique("c5");
    let (live, done, gone) = (
        format!("{tag}-live"),
        format!("{tag}-done"),
        format!("{tag}-gone"),
    );
    h.upsert(&rec(&live, RunStatus::Running)).await.unwrap();
    h.upsert(&rec(&done, RunStatus::Completed)).await.unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let s = Stmts::new(Dialect::Postgres);
    let cases: [(&str, &str, &String); 7] = [
        (
            "faucet_serve_instance_caps",
            "DELETE FROM faucet_serve_instance_caps WHERE instance_id NOT IN \
             (SELECT instance_id FROM faucet_serve_instances)",
            &s.prune_instance_caps,
        ),
        (
            "faucet_serve_shards",
            "DELETE FROM faucet_serve_shards WHERE run_id NOT IN (SELECT run_id FROM faucet_serve_runs)",
            &s.purge_orphan_shards,
        ),
        (
            "faucet_serve_audit_tenants",
            "DELETE FROM faucet_serve_audit_tenants WHERE id NOT IN (SELECT id FROM faucet_serve_audit)",
            &s.purge_audit_tenants,
        ),
        (
            "faucet_serve_run_budgets",
            "DELETE FROM faucet_serve_run_budgets WHERE run_id NOT IN (SELECT run_id FROM faucet_serve_runs)",
            &s.purge_orphan_budgets,
        ),
        (
            "faucet_serve_run_secrets",
            "DELETE FROM faucet_serve_run_secrets WHERE run_id IN \
             (SELECT run_id FROM faucet_serve_runs WHERE status IN ('completed','failed','cancelled')) \
             OR (stored_at < $1 AND run_id NOT IN (SELECT run_id FROM faucet_serve_runs))",
            &s.sealed_params_purge,
        ),
        (
            "faucet_tenant_runs",
            "DELETE FROM faucet_tenant_runs WHERE run_id NOT IN (SELECT run_id FROM faucet_serve_runs)",
            &s.purge_orphan_tenant_runs,
        ),
        (
            "faucet_serve_run_labels",
            "DELETE FROM faucet_serve_run_labels WHERE run_id NOT IN (SELECT run_id FROM faucet_serve_runs)",
            &s.purge_orphan_run_labels,
        ),
    ];
    let seed = [
        format!(
            "INSERT INTO faucet_serve_instance_caps (instance_id, state_format) VALUES ('{gone}','1')"
        ),
        format!(
            "INSERT INTO faucet_serve_shards (run_id, shard_id, descriptor, status, attempt) VALUES \
             ('{live}','0','{{}}','pending','0'),('{gone}','0','{{}}','pending','0')"
        ),
        format!("INSERT INTO faucet_serve_audit_tenants (id, tenant) VALUES ('{gone}','t1')"),
        format!(
            "INSERT INTO faucet_serve_run_budgets (run_id, records, bytes, last_records, last_bytes, updated_at) \
             VALUES ('{live}',0,0,0,0,'t'),('{gone}',0,0,0,0,'t')"
        ),
        format!(
            "INSERT INTO faucet_serve_run_secrets (run_id, stored_at, sealed) VALUES \
             ('{live}','2020','s'),('{done}','2999','s'),('{gone}','2020','s'),('{gone}-new','2999','s')"
        ),
        format!(
            "INSERT INTO faucet_tenant_runs (run_id, tenant) VALUES ('{live}','t1'),('{gone}','t1')"
        ),
        format!(
            "INSERT INTO faucet_serve_run_labels (run_id, key, value) VALUES ('{live}','k','v'),('{gone}','k','v')"
        ),
    ];
    for (table, old, new) in cases {
        let mut left = Vec::new();
        for stmt in [old, new.as_str()] {
            let mut tx = pool.begin().await.unwrap();
            for insert in &seed {
                if insert.contains(&format!("INTO {table} ")) {
                    sqlx::query(insert).execute(&mut *tx).await.unwrap();
                }
            }
            let mut q = sqlx::query(stmt);
            if stmt.contains("$1") {
                q = q.bind("2500");
            }
            let deleted = q
                .execute(&mut *tx)
                .await
                .unwrap_or_else(|e| panic!("{stmt}: {e}"))
                .rows_affected();
            let key = match table {
                "faucet_serve_instance_caps" => "instance_id",
                "faucet_serve_audit_tenants" => "id",
                _ => "run_id",
            };
            let survivors: Vec<String> = sqlx::query_scalar(&format!(
                "SELECT {key} FROM {table} WHERE {key} LIKE $1 ORDER BY 1"
            ))
            .bind(format!("{tag}%"))
            .fetch_all(&mut *tx)
            .await
            .unwrap();
            tx.rollback().await.unwrap();
            left.push((deleted >= 1, survivors));
        }
        assert_eq!(left[0], left[1], "{table}");
        assert!(left[0].0, "{table}: the seed has an orphan to delete");
        assert!(
            !left[0].1.iter().any(|k| k.starts_with(&gone)) || table == "faucet_serve_run_secrets",
            "{table}: {:?}",
            left[0].1
        );
    }
}

/// A database of its own on the test server, so damage done to it (the schema
/// version included) never reaches the other tests.
async fn isolated_database(url: &str) -> String {
    use sqlx::Connection as _;
    let name = unique("dmg").replace('-', "_");
    let mut admin = sqlx::PgConnection::connect(url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    format!("{base}/{name}")
}

async fn exec(url: &str, sql: &str) {
    use sqlx::Connection as _;
    let mut conn = sqlx::PgConnection::connect(url).await.unwrap();
    let done = sqlx::query(sql).execute(&mut conn).await.unwrap();
    assert!(done.rows_affected() >= 1, "{sql}");
}

async fn text(url: &str, sql: &str) -> Option<String> {
    use sqlx::{Connection as _, Row as _};
    let mut conn = sqlx::PgConnection::connect(url).await.unwrap();
    let row = sqlx::query(sql).fetch_one(&mut conn).await.unwrap();
    row.try_get::<Option<String>, _>(0).unwrap()
}

/// #1126: the PostgreSQL statements that cast stored text no longer fail on a
/// value that is no number. Each of these aborted its statement before.
#[tokio::test]
async fn postgres_statements_survive_damaged_stored_numbers() {
    use faucet_cli::serve::history::{RunLogLine, ShardInsert, sql};
    let Some((_pg, server)) = postgres().await else {
        return;
    };
    let url = isolated_database(&server).await;
    let connect = |instance: &'static str, lease: Duration| {
        PostgresHistory::connect(&url, Duration::from_secs(3600), lease, instance.into())
    };
    let h = connect("pg-dmg", Duration::ZERO).await.unwrap();
    let line = |seq: u64| RunLogLine {
        seq,
        ts: Utc::now().to_rfc3339(),
        level: "INFO".into(),
        line: format!("line {seq}"),
        attrs: Default::default(),
    };

    h.record_run_logs("dr", &[line(1), line(2)]).await.unwrap();
    h.log_ship_add_dropped("dr", 2).await.unwrap();
    h.log_ship_add_dropped("dr", 3).await.unwrap();
    assert_eq!(h.log_ship_row("dr").await.unwrap().unwrap().dropped, 5);
    exec(
        &url,
        "UPDATE faucet_serve_log_ship SET dropped = 'many' WHERE run_id = 'dr'",
    )
    .await;
    assert_eq!(h.log_ship_row("dr").await.unwrap().unwrap().dropped, 0);
    assert!(
        h.log_ship_claim("dr", Duration::from_secs(60))
            .await
            .unwrap()
    );
    h.log_ship_add_dropped("dr", 4).await.unwrap();
    assert!(h.log_ship_ack("dr", 2).await.unwrap());
    assert_eq!(h.log_ship_row("dr").await.unwrap().unwrap().dropped, 4);

    h.record_run_logs("dp", &[line(1), line(2), line(3)])
        .await
        .unwrap();
    exec(
        &url,
        "UPDATE faucet_serve_log_ship SET delivered_seq = 'zzz', total_seq = '3', \
         dropped = 'x' WHERE run_id = 'dp'",
    )
    .await;
    let row = h.log_ship_row("dp").await.unwrap().unwrap();
    assert!(row.damaged && row.delivered_seq.is_none());
    assert!(
        h.log_ship_claim("dp", Duration::from_secs(60))
            .await
            .unwrap()
    );
    let while_writing = h.log_ship_repair("dp").await.unwrap();
    assert!(!while_writing.position_reset && while_writing.total_reset);
    h.log_ship_writer_done("dp").await.unwrap();
    let done = h.log_ship_repair("dp").await.unwrap();
    assert!(done.position_reset && !done.total_reset);
    assert_eq!(done.lost_lines, 3);
    let row = h.log_ship_row("dp").await.unwrap().unwrap();
    assert_eq!(
        (row.damaged, row.delivered_seq, row.total_seq, row.dropped),
        (false, Some(3), 3, 3)
    );

    exec(
        &url,
        "UPDATE faucet_serve_log_ship SET owner = 'gone', lease_expires_at = '~never' \
         WHERE run_id = 'dp'",
    )
    .await;
    assert!(
        !h.log_ship_claim("dp", Duration::from_secs(60))
            .await
            .unwrap()
    );
    h.log_ship_rows(false).await.unwrap();
    assert!(
        h.log_ship_claim("dp", Duration::from_secs(60))
            .await
            .unwrap()
    );

    h.record_run_logs("lg", &(1..=4).map(line).collect::<Vec<_>>())
        .await
        .unwrap();
    exec(
        &url,
        &format!(
            "UPDATE faucet_serve_run_logs SET seq = '!bad' WHERE run_id = 'lg' AND seq = '{}'",
            sql::pad_seq(1)
        ),
    )
    .await;
    let page = h.list_run_logs("lg", None, 2).await.unwrap();
    assert_eq!(
        page.lines.iter().map(|l| l.seq).collect::<Vec<_>>(),
        vec![2, 3]
    );
    let stats = h.run_log_stats("lg", None, None).await.unwrap();
    assert_eq!(
        (stats.lines, stats.min_seq, stats.max_seq),
        (3, Some(2), Some(4))
    );
    assert!(
        h.log_ship_claim("lg", Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert_eq!(h.delete_damaged_run_logs("lg").await.unwrap(), 1);
    assert_eq!(h.log_ship_row("lg").await.unwrap().unwrap().dropped, 1);

    exec(
        &url,
        "UPDATE faucet_serve_log_writers SET persisted_seq = 'zz' WHERE run_id = 'lg'",
    )
    .await;
    assert_eq!(
        h.log_ship_writer_floor("lg", Duration::from_secs(120))
            .await
            .unwrap(),
        Some(0)
    );
    h.log_ship_writer_mark("lg", 9).await.unwrap();
    assert_eq!(
        h.log_ship_writer_floor("lg", Duration::from_secs(120))
            .await
            .unwrap(),
        Some(9)
    );

    let mut parent = rec("sh", RunStatus::Sharded);
    parent.config_body = Some("version: 1".into());
    h.upsert(&parent).await.unwrap();
    let shards: Vec<ShardInsert> = [5u64, 9, 7]
        .iter()
        .enumerate()
        .map(|(i, size)| ShardInsert {
            shard_id: i.to_string(),
            descriptor: serde_json::json!({}),
            size_estimate: Some(*size),
        })
        .collect();
    h.insert_shards("sh", &shards).await.unwrap();
    exec(
        &url,
        "UPDATE faucet_serve_shards SET size_estimate = 'big' WHERE shard_id = '1'",
    )
    .await;
    let claimed = h
        .claim_shards(10, &faucet_cli::serve::pools::default_only())
        .await
        .unwrap();
    assert_eq!(
        claimed
            .iter()
            .map(|c| c.shard_id.as_str())
            .collect::<Vec<_>>(),
        vec!["2", "0", "1"]
    );
    exec(
        &url,
        "UPDATE faucet_serve_shards SET attempt = 'two' WHERE shard_id = '0'",
    )
    .await;
    let report = h.reclaim_shards(5).await.unwrap();
    assert_eq!((report.failed, report.requeued), (1, 2));

    assert!(h.trigger_edge_rise("depth").await.unwrap().is_some());
    h.trigger_edge_rearm("depth").await.unwrap();
    exec(
        &url,
        "UPDATE faucet_serve_trigger_edges SET ordinal = 'next'",
    )
    .await;
    let err = h.trigger_edge_rise("depth").await.unwrap_err().to_string();
    assert!(err.contains("'next'"), "{err}");
    assert_eq!(
        text(&url, "SELECT ordinal FROM faucet_serve_trigger_edges")
            .await
            .as_deref(),
        Some("next")
    );

    let draft = |id: &str| faucet_cli::serve::history::templates::TemplateDraft {
        id: faucet_cli::serve::history::templates::TemplateId::parse(id).unwrap(),
        name: Some(id.to_string()),
        description: None,
        body: format!("version: 1\nname: {id}\n"),
        format: faucet_cli::serve::load::ConfigFormat::Yaml,
        params: Default::default(),
        created_by: None,
        kind: faucet_cli::hub::TemplateKind::Pipeline,
    };
    for _ in 0..2 {
        h.template_register(&draft("orders")).await.unwrap();
    }
    h.template_launch("orders", 1, None, None).await.unwrap();
    exec(
        &url,
        "UPDATE faucet_template_launches SET seq = '#1' WHERE id = 'orders'",
    )
    .await;
    let err = h.template_launches("orders").await.unwrap_err();
    assert!(sql::stored_number_damaged(&err), "{err}");
    assert!(h.template_launch("orders", 2, None, None).await.is_err());
    exec(
        &url,
        "UPDATE faucet_serve_meta SET value = 'high' WHERE key = 'template_hwm:orders'",
    )
    .await;
    let err = h.template_register(&draft("orders")).await.unwrap_err();
    assert!(sql::stored_number_damaged(&err), "{err}");
    assert_eq!(h.template_versions("orders").await.unwrap(), vec![2, 1]);
    exec(
        &url,
        "UPDATE faucet_templates SET version = 'two' WHERE id = 'orders' AND version = '2'",
    )
    .await;
    assert!(h.template_get("orders", None).await.unwrap().is_some());
    assert!(h.template_versions("orders").await.is_err());

    exec(
        &url,
        "UPDATE faucet_serve_schema SET version = 'six' WHERE id = 'min_readable'",
    )
    .await;
    connect("pg-dmg-2", Duration::ZERO).await.unwrap();
    assert_eq!(
        text(
            &url,
            "SELECT version FROM faucet_serve_schema WHERE id = 'min_readable'"
        )
        .await,
        Some(sql::MIN_READABLE_SCHEMA.to_string())
    );
    exec(
        &url,
        "UPDATE faucet_serve_schema SET version = 'ten' WHERE id = 'schema'",
    )
    .await;
    let err = connect("pg-dmg-3", Duration::ZERO).await.err().unwrap();
    assert!(
        sql::schema_version_damaged(&err) && !err.is_retriable(),
        "{err}"
    );
    let started = faucet_cli::serve::history::connect(
        &faucet_cli::serve::config::HistoryBackendSpec::Postgres(url.clone()),
        Duration::from_secs(3600),
        Duration::ZERO,
        "pg-dmg-4",
    )
    .await;
    assert!(
        started.is_err(),
        "startup is refused instead of running on in-memory history"
    );
}

#[tokio::test]
async fn postgres_claim_scans_and_completion_delivery() {
    use faucet_cli::serve::callback::CompletionOutcome;
    use faucet_cli::serve::history::{ShardInsert, sql::claim_window};

    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let url = isolated_database(&url).await;
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        "scan".into(),
    )
    .await
    .unwrap();
    let pools = faucet_cli::serve::pools::default_only();
    let mut shards = Vec::new();
    for i in 0..claim_window(1) {
        let id = format!("damaged-{i:02}");
        h.upsert(&rec(&id, RunStatus::Pending)).await.unwrap();
        shards.push(ShardInsert {
            shard_id: id,
            descriptor: serde_json::json!({}),
            size_estimate: Some(2),
        });
    }
    exec(
        &url,
        "UPDATE faucet_serve_runs SET body = '{\"status\":\"future\"}'",
    )
    .await;
    let mut run = rec("ready", RunStatus::Pending);
    run.callback = Some(
        serde_json::from_value(serde_json::json!({
            "url": "https://receiver.example/completion"
        }))
        .unwrap(),
    );
    h.upsert(&run).await.unwrap();
    assert!(h.claim_pending(1, &pools).await.unwrap().is_empty());
    let mut claimed = h.claim_pending(1, &pools).await.unwrap().remove(0);
    assert_eq!(claimed.run_id, "ready");

    let parent = rec("parent", RunStatus::Sharded);
    h.upsert(&parent).await.unwrap();
    shards.push(ShardInsert {
        shard_id: "ready".into(),
        descriptor: serde_json::json!({}),
        size_estimate: Some(1),
    });
    h.insert_shards("parent", &shards).await.unwrap();
    exec(
        &url,
        "UPDATE faucet_serve_shards SET descriptor = 'unreadable' WHERE shard_id <> 'ready'",
    )
    .await;
    assert!(h.claim_shards(1, &pools).await.unwrap().is_empty());
    assert_eq!(
        h.claim_shards(1, &pools).await.unwrap()[0].shard_id,
        "ready"
    );

    claimed.status = RunStatus::Failed;
    assert!(h.finalize_owned(&claimed).await.unwrap());
    let delivery = h.claim_completion_callback().await.unwrap().unwrap();
    assert!(delivery.delivery.is_ok());
    assert_eq!(delivery.run_id, "ready");
    assert!(
        h.settle_completion_callback(
            "ready",
            &delivery.claim,
            &CompletionOutcome::Failed("receiver rejected the event")
        )
        .await
        .unwrap()
    );
    let status = h
        .completion_callback_status("ready")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            status.state.as_str(),
            status.attempts,
            status.error.as_deref()
        ),
        ("failed", 1, Some("receiver rejected the event"))
    );
}

/// #1168: the claim token and its started marker are written at claim and
/// start, and every fenced write compares them NULL-safely (`IS NOT DISTINCT
/// FROM`): a token never matches another claim, and an unclaimed write fails
/// closed against a claimed row. Runs and shards.
/// PR #1194 round 4 (R4-4): the Postgres claim leaves a busy host's rows out
/// of the statement itself and still reaches a row stored without a host.
#[tokio::test]
async fn postgres_callback_claim_excludes_busy_hosts() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let url = isolated_database(&url).await;
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        "busy-hosts".into(),
    )
    .await
    .unwrap();
    for i in 0..50 {
        exec(
            &url,
            &format!("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts, host) VALUES ('a{i}', 'pending', 0, 'x', 0, 'hung.test')"),
        )
        .await;
    }
    exec(&url, "INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts, host) VALUES ('b', 'pending', 1, 'x', 0, 'other.test')").await;
    exec(&url, "INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts, host) VALUES ('legacy', 'pending', 2, 'x', 0, NULL)").await;
    let busy = ["hung.test".to_string()];
    let first = h
        .claim_completion_callback_excluding(&busy)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.run_id, "b");
    let second = h
        .claim_completion_callback_excluding(&busy)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.run_id, "legacy");
    assert!(
        h.claim_completion_callback_excluding(&busy)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        text(
            &url,
            "SELECT COUNT(*)::text FROM faucet_serve_completion_callbacks WHERE run_id LIKE 'a%' AND (attempts <> 0 OR claim IS NOT NULL)"
        )
        .await
        .as_deref(),
        Some("0")
    );
    assert!(h.claim_completion_callback().await.unwrap().is_some());
}

#[tokio::test]
async fn postgres_claim_fence_is_null_safe_for_runs_and_shards() {
    use sqlx::Row as _;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        unique("fence"),
    )
    .await
    .unwrap();
    let raw = sqlx::PgPool::connect(&url).await.unwrap();
    let pool = unique("pool");
    let pools = vec![pool.clone()];
    let run_id = unique("run");

    // A run: claim writes the token, start the marker.
    let mut pending = rec(&run_id, RunStatus::Pending);
    pending.pool = pool.clone();
    pending.config_body = Some("version: 1".into());
    h.upsert(&pending).await.unwrap();
    let claimed = h.claim_pending(1, &pools).await.unwrap().pop().unwrap();
    let token = claimed.claim.clone().expect("a claim carries its token");
    let cols = |id: String| {
        let raw = raw.clone();
        async move {
            let r =
                sqlx::query("SELECT claim, claim_started FROM faucet_serve_runs WHERE run_id = $1")
                    .bind(id)
                    .fetch_one(&raw)
                    .await
                    .unwrap();
            (
                r.get::<Option<String>, _>("claim"),
                r.get::<Option<String>, _>("claim_started"),
            )
        }
    };
    assert_eq!(
        cols(run_id.clone()).await,
        (Some(token.as_str().to_string()), None)
    );

    let mut other = claimed.clone();
    other.claim = Some(faucet_cli::serve::history::ClaimToken::mint());
    let mut unclaimed = claimed.clone();
    unclaimed.claim = None;
    for stale in [&other, &unclaimed] {
        assert!(!h.start_owned(stale).await.unwrap(), "{:?}", stale.claim);
        let mut done = stale.clone();
        done.status = RunStatus::Completed;
        assert!(!h.finalize_owned(&done).await.unwrap());
        assert!(!h.release_owned(stale).await.unwrap());
    }
    assert!(h.start_owned(&claimed).await.unwrap());
    assert_eq!(
        cols(run_id.clone()).await,
        (Some(token.as_str().to_string()), Some("1".into()))
    );
    let mut done = claimed.clone();
    done.status = RunStatus::Completed;
    assert!(h.finalize_owned(&done).await.unwrap());

    // A row with no claim (a plain upsert, or an older binary's) is matched
    // by an unclaimed write and by nothing else.
    let plain_id = unique("plain");
    h.upsert(&rec(&plain_id, RunStatus::Running)).await.unwrap();
    let plain = h.get(&plain_id).await.unwrap().unwrap();
    assert!(h.start_owned(&plain).await.unwrap(), "NULL matches NULL");
    let mut tokened = plain.clone();
    tokened.claim = Some(faucet_cli::serve::history::ClaimToken::mint());
    assert!(
        !h.start_owned(&tokened).await.unwrap(),
        "a token never matches NULL"
    );

    // A shard.
    let sharded_id = unique("sharded");
    let mut parent = rec(&sharded_id, RunStatus::Sharded);
    parent.pool = pool.clone();
    parent.config_body = Some("version: 1".into());
    h.upsert(&parent).await.unwrap();
    h.insert_shards(
        &sharded_id,
        &[ShardInsert {
            shard_id: "0".into(),
            descriptor: serde_json::Value::Null,
            size_estimate: None,
        }],
    )
    .await
    .unwrap();
    let shard = h.claim_shards(1, &pools).await.unwrap().pop().unwrap();
    let scols = sqlx::query(
        "SELECT claim, claim_started FROM faucet_serve_shards WHERE run_id = $1 AND shard_id = '0'",
    )
    .bind(&sharded_id)
    .fetch_one(&raw)
    .await
    .unwrap();
    assert_eq!(
        scols.get::<Option<String>, _>("claim").as_deref(),
        Some(shard.claim.as_str())
    );
    assert_eq!(scols.get::<Option<String>, _>("claim_started"), None);
    let wrong = faucet_cli::serve::history::ClaimToken::mint();
    for bad in [Fence::Claimed(&wrong), Fence::Unclaimed] {
        assert!(!h.start_shard(&sharded_id, "0", bad).await.unwrap());
        assert!(
            !h.finalize_shard(&sharded_id, "0", ShardOutcome::Completed, bad)
                .await
                .unwrap()
        );
        assert!(!h.release_shard(&sharded_id, "0", bad).await.unwrap());
    }
    let ok = Fence::Claimed(&shard.claim);
    assert!(h.start_shard(&sharded_id, "0", ok).await.unwrap());
    assert!(
        h.finalize_shard(&sharded_id, "0", ShardOutcome::Completed, ok)
            .await
            .unwrap()
    );
}

/// #1168 (R56): the confirmation of an idempotency claim (with the run's
/// insert) and a takeover of it lock the same row: exactly one wins, whichever
/// order they run in, and `phase` records the confirmation.
#[tokio::test]
async fn postgres_idempotency_confirm_vs_takeover_lock_order() {
    use sqlx::Row as _;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = std::sync::Arc::new(
        PostgresHistory::connect(
            &url,
            Duration::from_secs(3600),
            Duration::from_secs(60),
            unique("idem"),
        )
        .await
        .unwrap(),
    );
    let raw = sqlx::PgPool::connect(&url).await.unwrap();
    let window = Duration::from_secs(3600);
    let policy = InDoubtPolicy {
        after: Duration::from_millis(5),
        takeover: true,
    };
    let mut confirm_wins = 0;
    let mut takeover_wins = 0;
    for i in 0..20 {
        let key = unique(&format!("k{i}"));
        let (run1, run2) = (unique("a"), unique("b"));
        assert_eq!(
            h.claim_idempotency_confirmed(&key, "fp", &run1, window, policy)
                .await
                .unwrap(),
            Claim::Fresh
        );
        #[allow(clippy::disallowed_methods)] // lets the claim age past the in-doubt window
        tokio::time::sleep(Duration::from_millis(20)).await;
        let (h1, h2) = (h.clone(), h.clone());
        let (k1, k2, r1, r2) = (key.clone(), key.clone(), run1.clone(), run2.clone());
        let confirm = tokio::spawn(async move {
            h1.insert_new_confirming(&rec(&r1, RunStatus::Pending), Some(&k1))
                .await
                .unwrap()
        });
        let takeover = tokio::spawn(async move {
            h2.claim_idempotency_confirmed(&k2, "fp", &r2, window, policy)
                .await
                .unwrap()
        });
        let (confirmed, took) = (confirm.await.unwrap(), takeover.await.unwrap());
        let row = sqlx::query("SELECT run_id, phase FROM faucet_serve_idem WHERE key = $1")
            .bind(&key)
            .fetch_one(&raw)
            .await
            .unwrap();
        let (owner, phase): (String, Option<String>) = (row.get("run_id"), row.get("phase"));
        match (confirmed, &took) {
            (AdmitOutcome::Inserted, Claim::Replay(r)) if *r == run1 => {
                confirm_wins += 1;
                assert_eq!((owner, phase.as_deref()), (run1.clone(), Some("confirmed")));
                assert!(h.get(&run1).await.unwrap().is_some());
            }
            (AdmitOutcome::ClaimLost, Claim::Fresh) => {
                takeover_wins += 1;
                assert_eq!((owner, phase.as_deref()), (run2.clone(), Some("claimed")));
                assert!(
                    h.get(&run1).await.unwrap().is_none(),
                    "no run for the loser"
                );
            }
            // The takeover ran before the confirm and saw the run missing but
            // the claim still young, or after it and saw the run: both leave
            // the confirmed owner in place.
            (AdmitOutcome::Inserted, Claim::InDoubt(r)) if *r == run1 => {
                confirm_wins += 1;
                assert_eq!(owner, run1);
            }
            other => panic!("two winners or none: {other:?}"),
        }
    }
    assert_eq!(confirm_wins + takeover_wins, 20);
}

/// #1190 SERVE-CORE-L13: the request digest of a confirmed claim answers a
/// replay before the config is loaded, only for the run that made the claim,
/// and a takeover clears it.
#[tokio::test]
async fn postgres_idempotency_claim_keeps_its_request_digest() {
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        unique("digest"),
    )
    .await
    .unwrap();
    let w = Duration::from_secs(3600);
    assert_eq!(
        h.claim_idempotency("k-digest", "fp", "run1", w)
            .await
            .unwrap(),
        Claim::Fresh
    );
    // A claim with no digest (a release that predates them) replays nothing
    // by digest.
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d1", w).await.unwrap(),
        None
    );
    h.idempotency_set_digest("k-digest", "run1", "d1")
        .await
        .unwrap();
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d1", w)
            .await
            .unwrap()
            .as_deref(),
        Some("run1")
    );
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d2", w).await.unwrap(),
        None
    );
    assert_eq!(
        h.idempotency_by_digest("other", "d1", w).await.unwrap(),
        None
    );
    // A digest written for another run than the claim's is refused.
    h.idempotency_set_digest("k-digest", "run9", "d9")
        .await
        .unwrap();
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d9", w).await.unwrap(),
        None
    );
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d1", w)
            .await
            .unwrap()
            .as_deref(),
        Some("run1")
    );
    // An expired claim replays nothing, and a takeover of it (another run, its
    // own request) never matches the digest of the run it replaced.
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d1", Duration::ZERO)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        h.claim_idempotency("k-digest", "fp2", "run2", Duration::ZERO)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d1", w).await.unwrap(),
        None
    );
    h.idempotency_set_digest("k-digest", "run2", "d2")
        .await
        .unwrap();
    assert_eq!(
        h.idempotency_by_digest("k-digest", "d2", w)
            .await
            .unwrap()
            .as_deref(),
        Some("run2")
    );
}

/// #1168 R441: while another session holds a conflicting table lock, the
/// migration waits in short bounded steps: a writer on the table is never
/// stuck behind its queued lock request for more than about the migration's
/// own `lock_timeout`, and the migration fails with a clear message once its
/// attempts are spent, instead of blocking startup (and peers) indefinitely.
#[tokio::test]
#[allow(unsafe_code)] // the test sets the migration's debug-build knobs
#[allow(clippy::disallowed_methods)] // the test paces its own polling
async fn the_migration_never_queues_a_table_lock_for_long() {
    use sqlx::Connection as _;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let db = format!(
        "faucet_lock_{}",
        Utc::now().timestamp_nanos_opt().unwrap_or(0)
    );
    let admin = sqlx::PgPool::connect(&url).await.expect("admin connection");
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(&admin)
        .await
        .expect("create the scratch database");
    let scratch = match url.rsplit_once('/') {
        Some((base, _)) => format!("{base}/{db}"),
        None => panic!("no database in {url}"),
    };
    // A first start creates the schema.
    drop(
        PostgresHistory::connect(
            &scratch,
            Duration::from_secs(3600),
            Duration::from_secs(30),
            "first".into(),
        )
        .await
        .expect("first migration"),
    );
    // Session A holds a lock that conflicts with the migration's index
    // statements (SHARE), without blocking plain readers or writers.
    let mut holder = sqlx::PgConnection::connect(&scratch).await.unwrap();
    sqlx::query("BEGIN").execute(&mut holder).await.unwrap();
    sqlx::query("LOCK TABLE faucet_serve_runs IN ROW EXCLUSIVE MODE")
        .execute(&mut holder)
        .await
        .unwrap();
    // SAFETY: this test binary runs it alone on these variables.
    unsafe {
        std::env::set_var("FAUCET_TEST_MIGRATION_LOCK_TIMEOUT_MS", "300");
        std::env::set_var("FAUCET_TEST_MIGRATION_LOCK_ATTEMPTS", "3");
    }
    let migrating = {
        let scratch = scratch.clone();
        tokio::spawn(async move {
            PostgresHistory::connect(
                &scratch,
                Duration::from_secs(3600),
                Duration::from_secs(30),
                "second".into(),
            )
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
        })
    };
    // Session C writes to the table while the migration's lock request queues
    // and times out, over and over.
    let mut writer = sqlx::PgConnection::connect(&scratch).await.unwrap();
    let mut worst = Duration::ZERO;
    while !migrating.is_finished() {
        let t = std::time::Instant::now();
        sqlx::query("UPDATE faucet_serve_runs SET name = name WHERE false")
            .execute(&mut writer)
            .await
            .unwrap();
        worst = worst.max(t.elapsed());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let outcome = migrating.await.unwrap();
    unsafe {
        std::env::remove_var("FAUCET_TEST_MIGRATION_LOCK_TIMEOUT_MS");
        std::env::remove_var("FAUCET_TEST_MIGRATION_LOCK_ATTEMPTS");
    }
    let err = outcome.expect_err("the migration gives up while the lock is held");
    assert!(
        err.contains("migration blocked waiting for a lock"),
        "{err}"
    );
    assert!(
        worst < Duration::from_secs(2),
        "a writer waited {worst:?} behind the migration's queued lock request"
    );
    sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
}

/// #1168 R169: the timeline row commits with its dataset (a failing insert
/// rolls the whole observation back), and two instances observing a new
/// dataset together end with one version row that matches the dataset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_catalog_timeline_is_atomic_and_first_observations_serialise() {
    use faucet_cli::serve::history::catalog::{
        CatalogUpdate, DatasetObservation, DatasetRole, dataset_id,
    };
    use sqlx::Connection as _;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let connect = |instance: &str| {
        let url = url.clone();
        let instance = instance.to_string();
        async move {
            PostgresHistory::connect(
                &url,
                Duration::from_secs(3600),
                Duration::from_secs(60),
                instance,
            )
            .await
            .expect("connect postgres history")
        }
    };
    let a = std::sync::Arc::new(connect("a").await);
    let b = std::sync::Arc::new(connect("b").await);
    let p = format!("cat-{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
    let sink_uri = format!("csv://{p}/sink");
    let update = |run: &str, schema: serde_json::Value| CatalogUpdate {
        run_id: run.into(),
        pipeline: "p".into(),
        row: "default".into(),
        recorded_at: Utc::now(),
        sources: vec![DatasetObservation {
            uri: format!("csv://{p}/src"),
            kind: "csv".into(),
            role: DatasetRole::Source,
            schema: None,
            records: 1,
        }],
        sink: DatasetObservation {
            uri: sink_uri.clone(),
            kind: "csv".into(),
            role: DatasetRole::Sink,
            schema: Some(schema),
            records: 1,
        },
        column_lineage: None,
    };
    let schema = serde_json::json!({"type": "object", "properties": {"id": {"type": "integer"}}});

    // Two first observations at once.
    let (ra, rb) = tokio::join!(
        {
            let a = a.clone();
            let u = update("r-a", schema.clone());
            async move { a.catalog_record(&u).await }
        },
        {
            let b = b.clone();
            let u = update("r-b", schema.clone());
            async move { b.catalog_record(&u).await }
        },
    );
    ra.unwrap();
    rb.unwrap();
    let detail = a
        .catalog_get_dataset(&dataset_id(&sink_uri))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(detail.dataset.schema_versions, 1);
    assert_eq!(detail.schema_timeline.len(), 1);
    assert_eq!(
        Some(detail.schema_timeline[0].schema_hash.as_str()),
        detail.dataset.current_schema_hash.as_deref()
    );

    // A failing timeline insert (a CHECK that rejects every new row) rolls the
    // observation back: the dataset keeps its version count.
    let changed = serde_json::json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "n": {"type": "string"}}
    });
    let mut conn = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(
        "ALTER TABLE faucet_catalog_schema_versions \
         ADD CONSTRAINT no_new_versions CHECK (false) NOT VALID",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let failed = a.catalog_record(&update("r-c", changed.clone())).await;
    sqlx::query("ALTER TABLE faucet_catalog_schema_versions DROP CONSTRAINT no_new_versions")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(failed.is_err());
    let detail = a
        .catalog_get_dataset(&dataset_id(&sink_uri))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        detail.dataset.schema_versions, 1,
        "rolled back with the failed insert"
    );
    a.catalog_record(&update("r-d", changed)).await.unwrap();
    let detail = a
        .catalog_get_dataset(&dataset_id(&sink_uri))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(detail.dataset.schema_versions, 2);
    assert_eq!(detail.schema_timeline.len(), 2);
}

/// #1168 R232 / R231: sixteen writers on four instances observe one edge at
/// once. The edge is read, merged and written under the sink dataset's row
/// lock, so every observation counts, two pipelines each keep a writer entry,
/// and the public view never carries a writer's column lineage while the full
/// read does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_concurrent_catalog_records_do_not_lose_edge_counts_or_writers() {
    use faucet_cli::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let mut instances = Vec::new();
    for i in 0..4 {
        instances.push(std::sync::Arc::new(
            PostgresHistory::connect(
                &url,
                Duration::from_secs(3600),
                Duration::from_secs(60),
                format!("edge-{i}"),
            )
            .await
            .expect("connect postgres history"),
        ));
    }
    let p = format!("edge-{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
    let obs = |uri: String, role| DatasetObservation {
        uri,
        kind: "csv".into(),
        role,
        schema: None,
        records: 1,
    };
    let src = format!("csv://{p}/src");
    let dst = format!("csv://{p}/dst");
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..16usize {
        let h = instances[i % 4].clone();
        let pipeline = if i % 2 == 0 {
            format!("{p}-pa")
        } else {
            format!("{p}-pb")
        };
        let update = CatalogUpdate {
            run_id: format!("{p}-r{i}"),
            pipeline,
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs(src.clone(), DatasetRole::Source)],
            sink: obs(dst.clone(), DatasetRole::Sink),
            column_lineage: Some(serde_json::json!({"fields": {"x": ["x"]}})),
        };
        tasks.spawn(async move { h.catalog_record(&update).await.unwrap() });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    let h = &instances[0];
    let edges: Vec<_> = h
        .catalog_lineage(None, 5)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.src_uri == src)
        .collect();
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].runs, 16, "no concurrent increment is lost");
    let runs_of = |name: String| {
        edges[0]
            .writers
            .iter()
            .find(|w| w.pipeline == name)
            .unwrap()
            .runs
    };
    assert_eq!(
        (runs_of(format!("{p}-pa")), runs_of(format!("{p}-pb"))),
        (8, 8)
    );
    let public = serde_json::to_value(&edges[0]).unwrap();
    assert!(
        public["writers"][0].get("column_lineage").is_none(),
        "{public}"
    );
    let full = h.catalog_lineage_full(None, 5).await.unwrap();
    let full_edge = full.edges.iter().find(|e| e.src_uri == src).unwrap();
    assert!(full_edge.writers.iter().all(|w| w.column_lineage.is_some()));
}

/// #1184: dataset-update events on PostgreSQL. The counter is a locked row, so
/// concurrent terminal writes number their events without gaps or repeats;
/// the shard union, the upgrade sweep and the retention purge behave as on
/// SQLite. A database of its own keeps the counter independent of other tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_dataset_events_are_numbered_in_commit_order_and_swept() {
    use faucet_cli::serve::history::{
        DatasetWrite, EventScope, InvocationRecord, InvocationStatus,
    };
    let Some((_pg, server)) = postgres().await else {
        return;
    };
    let url = isolated_database(&server).await;
    let connect = |instance: &'static str| {
        let url = url.clone();
        async move {
            PostgresHistory::connect(
                &url,
                Duration::from_secs(3600),
                Duration::from_secs(3600),
                instance.into(),
            )
            .await
            .unwrap()
        }
    };
    let a = std::sync::Arc::new(connect("a").await);
    let b = std::sync::Arc::new(connect("b").await);
    let scope = EventScope {
        server: true,
        tenants: Vec::new(),
    };
    let write = |id: &str, records: u64| DatasetWrite {
        dataset_id: id.into(),
        dataset_uri: format!("file://{id}"),
        records,
        quarantined: 0,
    };
    let inv = |w: DatasetWrite| InvocationRecord {
        row_id: "r".into(),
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
    };

    // Two instances finalize eight runs at once, two datasets each.
    let mut tasks = Vec::new();
    for i in 0..8 {
        let h = if i % 2 == 0 { a.clone() } else { b.clone() };
        let id = format!("ev-{i}");
        let mut run = rec(&id, RunStatus::Running);
        h.upsert(&run).await.unwrap();
        run.status = RunStatus::Completed;
        run.invocations = vec![inv(write("d1", 1)), inv(write("d2", 2))];
        tasks.push(tokio::spawn(async move {
            h.finalize_owned(&run).await.unwrap()
        }));
    }
    for t in tasks {
        assert!(t.await.unwrap());
    }
    let ids = vec!["d1".to_string(), "d2".to_string()];
    let events = a.dataset_events_after(&ids, &scope, 0, 100).await.unwrap();
    let seqs: Vec<i64> = events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=16).collect::<Vec<_>>(), "no gap, no repeat");
    assert_eq!(a.dataset_events_newest_seq().await.unwrap(), 16);
    for pair in events.chunks(2) {
        assert_eq!(
            pair[0].run_id, pair[1].run_id,
            "a run's events are adjacent"
        );
    }

    // A completion an older release left without events is recovered once.
    let mut old = rec("ev-old", RunStatus::Completed);
    old.invocations = vec![inv(write("d1", 5))];
    a.upsert(&old).await.unwrap();
    assert_eq!(a.reconcile_dataset_events(10).await.unwrap(), 1);
    assert_eq!(b.reconcile_dataset_events(10).await.unwrap(), 0);
    assert_eq!(
        a.dataset_events_newest(&faucet_cli::serve::history::NewestEvents {
            datasets: vec![("d1".into(), 16)],
            scope: scope.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .len(),
        1
    );

    // A sharded parent emits the union of its shards.
    let mut parent = rec("ev-shards", RunStatus::Sharded);
    parent.config_body = Some("version: 1".into());
    a.upsert(&parent).await.unwrap();
    a.insert_shards(
        "ev-shards",
        &[ShardInsert {
            shard_id: "0".into(),
            descriptor: serde_json::Value::Null,
            size_estimate: None,
        }],
    )
    .await
    .unwrap();
    let claimed = a
        .claim_shards(1, &faucet_cli::serve::pools::default_only())
        .await
        .unwrap()
        .remove(0);
    assert!(
        a.finalize_shard_with(
            "ev-shards",
            "0",
            ShardOutcome::Completed,
            Fence::Claimed(&claimed.claim),
            &[write("d3", 4)],
        )
        .await
        .unwrap()
    );
    assert!(
        a.finalize_sharded_parent("ev-shards", RunStatus::Completed, Utc::now(), None)
            .await
            .unwrap()
    );
    let union = a
        .dataset_events_after(&["d3".to_string()], &scope, 0, 10)
        .await
        .unwrap();
    assert_eq!((union.len(), union[0].records), (1, 4));

    // Retention removes the events of a purged run and remembers how far.
    let mut stale = rec("ev-stale", RunStatus::Running);
    a.upsert(&stale).await.unwrap();
    stale.status = RunStatus::Completed;
    stale.finished_at = Some(Utc::now() - chrono::Duration::days(3));
    stale.invocations = vec![inv(write("d4", 1))];
    assert!(a.finalize_owned(&stale).await.unwrap());
    let before = a.dataset_events_newest_seq().await.unwrap();
    a.purge_expired(Duration::from_secs(24 * 3600))
        .await
        .unwrap();
    assert!(
        a.dataset_events_after(&["d4".to_string()], &scope, 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        a.meta_get("dataset_events_purged_through").await.unwrap(),
        Some(before.to_string())
    );
}

/// PR #1194 review: an index left invalid (an interrupted or timed-out
/// `CREATE INDEX CONCURRENTLY`) is dropped and rebuilt by the next migration,
/// never accepted by `IF NOT EXISTS`.
#[tokio::test]
async fn migration_rebuilds_an_invalid_post_migration_index() {
    let Some((_pg, server)) = postgres().await else {
        return;
    };
    let url = isolated_database(&server).await;
    let connect = || {
        PostgresHistory::connect(
            &url,
            Duration::from_secs(3600),
            Duration::from_secs(30),
            "pg-invalid-index".into(),
        )
    };
    drop(connect().await.unwrap());
    exec(
        &url,
        "UPDATE pg_index SET indisvalid = false WHERE indexrelid = \
         'faucet_serve_runs_pool_idx'::regclass",
    )
    .await;
    drop(connect().await.unwrap());
    assert_eq!(
        text(
            &url,
            "SELECT indisvalid::text FROM pg_index \
             WHERE indexrelid = 'faucet_serve_runs_pool_idx'::regclass"
        )
        .await
        .as_deref(),
        Some("true")
    );
}

/// PR #1194 review (A-10): the PostgreSQL forms of the statements added for
/// feeds, settings listing, lenient reads and catalog retention, which the
/// SQLite tests cannot check (`FOR UPDATE`, `LIKE ... ESCAPE`, `$n` binds).
#[tokio::test]
async fn postgres_feed_settings_lenient_and_retention_statements() {
    use faucet_cli::serve::history::catalog::{
        CatalogUpdate, DatasetObservation, DatasetRole, SCHEMA_VERSION_RETAIN, dataset_id,
    };
    use faucet_cli::serve::history::feeds::{FeedInsert, FeedRecord, FeedSpec, FeedTokenRecord};
    use faucet_cli::serve::history::tenants::TenantRecord;
    let Some((_pg, server)) = postgres().await else {
        return;
    };
    let url = isolated_database(&server).await;
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        "pg-a10".into(),
    )
    .await
    .expect("connect postgres history");

    // feed_insert_limited: one conditional insert under the tenant's row lock.
    let tenant: TenantRecord = serde_json::from_value(serde_json::json!({
        "id": "acme", "created_by": "ops",
        "created_at": "2026-11-05T00:00:00Z", "updated_at": "2026-11-05T00:00:00Z"
    }))
    .unwrap();
    h.tenant_upsert(&tenant).await.unwrap();
    let feed = |name: &str| {
        let spec: FeedSpec = serde_json::from_value(serde_json::json!({
            "name": name, "tenant": "acme", "ingest": {"auth": {"tokens": "managed"}}
        }))
        .unwrap();
        FeedRecord::new(spec, "x", Utc::now())
    };
    assert_eq!(
        h.feed_insert_limited(&feed("a"), 2, 0).await.unwrap(),
        FeedInsert::Inserted
    );
    assert_eq!(
        h.feed_insert_limited(&feed("a"), 2, 0).await.unwrap(),
        FeedInsert::Exists
    );
    assert_eq!(
        h.feed_insert_limited(&feed("b"), 2, 1).await.unwrap(),
        FeedInsert::Limit(2),
        "a --feeds file feed counts against the same limit"
    );
    assert_eq!(
        h.feed_insert_limited(&feed("b"), 2, 0).await.unwrap(),
        FeedInsert::Inserted
    );
    assert_eq!(
        h.feed_insert_limited(&feed("c"), 2, 0).await.unwrap(),
        FeedInsert::Limit(2)
    );

    // meta_list: the prefix is a literal, not a LIKE pattern.
    for key in ["trigger_dataset:a_b", "trigger_dataset:aXb", "other:a_b"] {
        h.meta_put(key, "v").await.unwrap();
    }
    let listed: Vec<String> = h
        .meta_list("trigger_dataset:a_")
        .await
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(listed, vec!["trigger_dataset:a_b".to_string()]);
    h.meta_put("pct:100%x", "v").await.unwrap();
    h.meta_put("pct:100yx", "v").await.unwrap();
    assert_eq!(h.meta_list("pct:100%").await.unwrap().len(), 1);

    // Lenient reads return the rows that decode and name the ones that do not.
    exec(
        &url,
        "UPDATE faucet_feeds SET body = 'not json' WHERE feed_key LIKE '%/b'",
    )
    .await;
    let lenient = h.feed_list_lenient().await.unwrap();
    assert_eq!(lenient.rows.len(), 1);
    assert_eq!(lenient.unreadable.len(), 1);
    assert!(lenient.unreadable[0].key.ends_with("/b"));

    let uid = lenient.rows[0].uid.clone();
    // One instant for every token built below: the compare-and-delete matches
    // the stored body exactly.
    let created = Utc::now();
    let token = |id: &str| FeedTokenRecord {
        id: id.into(),
        feed: uid.clone(),
        name: id.into(),
        hash: format!("{id:0>64}"),
        prefix: "fdt_".into(),
        created_at: created,
        created_by: "alice".into(),
        expires_at: None,
        revoked_at: None,
        revoked_by: None,
        last_used_at: None,
    };
    assert!(h.feed_token_insert(&token("t1")).await.unwrap());
    assert!(h.feed_token_insert(&token("t2")).await.unwrap());
    exec(
        &url,
        "UPDATE faucet_feed_tokens SET body = 'not json' WHERE id = 't2'",
    )
    .await;
    let tokens = h.feed_token_list_lenient(None).await.unwrap();
    assert_eq!(tokens.rows.len(), 1);
    assert_eq!(tokens.unreadable.len(), 1);

    // feed_token_delete is a compare-and-delete: a changed token stays.
    let t1 = token("t1");
    let mut changed = t1.clone();
    changed.last_used_at = Some(Utc::now());
    assert!(
        !h.feed_token_delete(&changed).await.unwrap(),
        "changed since"
    );
    assert!(h.feed_token_delete(&t1).await.unwrap());
    assert!(!h.feed_token_delete(&t1).await.unwrap(), "already gone");

    // The schema timeline is bounded, and the newest version is kept.
    let sink_uri = "csv://a10/sink".to_string();
    for i in 0..(SCHEMA_VERSION_RETAIN + 3) {
        let mut props = serde_json::Map::new();
        for c in 0..=i {
            props.insert(format!("c{c}"), serde_json::json!({"type": "integer"}));
        }
        h.catalog_record(&CatalogUpdate {
            run_id: format!("r{i}"),
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: Vec::new(),
            sink: DatasetObservation {
                uri: sink_uri.clone(),
                kind: "csv".into(),
                role: DatasetRole::Sink,
                schema: Some(serde_json::json!({"type": "object", "properties": props})),
                records: 1,
            },
            column_lineage: None,
        })
        .await
        .unwrap();
    }
    let detail = h
        .catalog_get_dataset(&dataset_id(&sink_uri))
        .await
        .unwrap()
        .unwrap();
    assert!(detail.schema_timeline.len() <= SCHEMA_VERSION_RETAIN);
    assert_eq!(
        detail.schema_timeline.last().map(|v| v.version),
        Some((SCHEMA_VERSION_RETAIN + 3) as u32),
        "the newest version survives pruning"
    );
}

/// PR #1194 round 2 (R2F2): a stored schedule's change stamp moves with every
/// replace on PostgreSQL too (`updated_at || '~' || length(body)`), and a
/// deleted schedule leaves the list.
#[tokio::test]
async fn postgres_schedule_stamps_move_with_every_replace() {
    use faucet_cli::serve::history::schedules::{ScheduleRecord, ScheduleSpec};
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let url = isolated_database(&url).await;
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        "stamps".into(),
    )
    .await
    .expect("connect postgres history");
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

    // Same record time, a longer body: still a different stamp.
    let mut with_id = rec.clone();
    with_id.id = uuid::Uuid::new_v4().to_string();
    with_id.revision += 1;
    assert!(h.schedule_replace(&rec, &with_id).await.unwrap());
    let second = h.schedule_stamps().await.unwrap().unwrap();
    assert_ne!(second, first);

    assert!(h.schedule_delete("nightly").await.unwrap());
    assert_eq!(h.schedule_stamps().await.unwrap(), Some(vec![]));
}

/// PR #1194 round 2 (R2F2): the slim edge statement itself runs on
/// PostgreSQL. The readers fall back to the plain statement on any error, so
/// reading through them would pass even with broken slim SQL; this executes the
/// statement directly and checks what it returns.
#[tokio::test]
async fn postgres_slim_edge_statement_runs_and_strips_writer_facets() {
    use faucet_cli::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};
    use sqlx::Row as _;
    let Some((_pg, url)) = postgres().await else {
        return;
    };
    let url = isolated_database(&url).await;
    let h = PostgresHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(60),
        "slim".into(),
    )
    .await
    .expect("connect postgres history");
    let obs = |uri: &str, role| DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema: None,
        records: 1,
    };
    for (i, pipeline) in ["pa", "pb"].into_iter().enumerate() {
        h.catalog_record(&CatalogUpdate {
            run_id: format!("r{i}"),
            pipeline: pipeline.into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs("csv://slim/src", DatasetRole::Source)],
            sink: obs("csv://slim/dst", DatasetRole::Sink),
            column_lineage: Some(serde_json::json!({"fields": {"x": ["x"]}})),
        })
        .await
        .unwrap();
    }
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let slim = faucet_cli::serve::history::sql::slim_edge_body(&pool);
    let rows = sqlx::query(&format!("SELECT {slim} AS body FROM faucet_catalog_edges"))
        .fetch_all(&pool)
        .await
        .expect("the slim statement is valid PostgreSQL");
    assert_eq!(rows.len(), 1);
    let body: serde_json::Value =
        serde_json::from_str(&rows[0].try_get::<String, _>("body").unwrap()).unwrap();
    let writers = body["writers"].as_array().expect("writers stay an array");
    assert_eq!(writers.len(), 2, "{body}");
    assert!(
        writers.iter().all(|w| w.get("column_lineage").is_none()),
        "{body}"
    );
    assert!(
        writers.iter().all(|w| w.get("pipeline").is_some()),
        "the rest of each writer is kept: {body}"
    );
}
