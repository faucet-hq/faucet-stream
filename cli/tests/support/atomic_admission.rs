use chrono::Utc;
use faucet_cli::serve::history::tenants::{TenantLimits, TenantRecord};
use faucet_cli::serve::history::{
    AdmissionOutcome, AdmissionTenant, ListFilter, RunAdmission, RunAdmissionKey, RunHistory,
    RunRecord, RunStatus, TenantRemoval,
};
use std::time::Duration;

const WINDOW: Duration = Duration::from_secs(3600);

pub fn tenant() -> TenantRecord {
    let now = Utc::now();
    TenantRecord {
        id: format!("test-{}", uuid::Uuid::new_v4().simple()),
        name: None,
        labels: Default::default(),
        limits: TenantLimits {
            max_concurrent_runs: Some(1),
            ..Default::default()
        },
        notifications: Vec::new(),
        notifications_sealed: None,
        suspended: false,
        deleting: false,
        created_at: now,
        updated_at: now,
        created_by: "test".into(),
    }
}

pub fn pending(tenant: &TenantRecord, name: &str) -> RunRecord {
    let mut run = RunRecord::queued(
        format!("{}-{name}", tenant.id),
        None,
        [("pipeline".into(), name.into())].into(),
        Some(name.into()),
        Utc::now(),
    );
    run.tenant = Some(tenant.id.clone());
    run.status = RunStatus::Pending;
    run
}

pub fn request<'a>(tenant: &TenantRecord, run: &'a RunRecord, key: &'a str) -> RunAdmission<'a> {
    RunAdmission {
        run,
        tenant: Some(AdmissionTenant {
            created_at: tenant.created_at,
            updated_at: tenant.updated_at,
        }),
        key: Some(RunAdmissionKey {
            key,
            fingerprint: "current",
            legacy_fingerprint: Some("legacy"),
            window: WINDOW,
        }),
        sealed_params: Some("opaque-ciphertext"),
        replay_only: false,
    }
}

pub async fn exercise(first: &dyn RunHistory, second: &dyn RunHistory) {
    let lock = first.lock_tenant_deletion().await.unwrap().unwrap();
    assert!(second.lock_tenant_deletion().await.unwrap().is_none());
    drop(lock);
    let tenant = tenant();
    assert!(first.tenant_insert_new(&tenant).await.unwrap());
    assert!(!second.tenant_insert_new(&tenant).await.unwrap());

    let left = pending(&tenant, "left");
    let right = pending(&tenant, "right");
    let left_key = format!("tenant:{}:left", tenant.id);
    let right_key = format!("tenant:{}:right", tenant.id);
    let a = request(&tenant, &left, &left_key);
    let b = request(&tenant, &right, &right_key);
    let (aa, bb) = tokio::join!(first.admit_run(a), second.admit_run(b));
    let (accepted, refused) = match (aa.unwrap(), bb.unwrap()) {
        (
            AdmissionOutcome::Inserted,
            AdmissionOutcome::TenantFull {
                active: 1,
                limit: 1,
            },
        ) => (a, b),
        (
            AdmissionOutcome::TenantFull {
                active: 1,
                limit: 1,
            },
            AdmissionOutcome::Inserted,
        ) => (b, a),
        outcomes => panic!("expected one accepted run and one quota refusal, got {outcomes:?}"),
    };

    assert!(matches!(
        second.begin_tenant_removal(&tenant.id).await.unwrap(),
        TenantRemoval::Active
    ));
    assert_eq!(
        first.tenant_get(&tenant.id).await.unwrap(),
        Some(tenant.clone())
    );
    assert!(second.get(&refused.run.run_id).await.unwrap().is_none());
    assert!(
        second
            .run_secrets_get(&refused.run.run_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        second
            .run_secrets_get(&accepted.run.run_id)
            .await
            .unwrap()
            .as_deref(),
        Some("opaque-ciphertext")
    );
    let list = second
        .list(&ListFilter {
            tenant: Some(tenant.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(list.runs.len(), 1);
    assert_eq!(list.runs[0].run_id, accepted.run.run_id);

    let mut replay = request(&tenant, refused.run, accepted.key.unwrap().key);
    replay.replay_only = true;
    assert!(matches!(second.admit_run(replay).await.unwrap(),
        AdmissionOutcome::Replay(existing) if existing.run_id == accepted.run.run_id));
    replay.replay_only = false;
    assert!(matches!(second.admit_run(replay).await.unwrap(),
        AdmissionOutcome::Replay(existing) if existing.run_id == accepted.run.run_id));
    replay.key.as_mut().unwrap().fingerprint = "changed";
    replay.key.as_mut().unwrap().legacy_fingerprint = None;
    assert!(matches!(
        second.admit_run(replay).await.unwrap(),
        AdmissionOutcome::KeyConflict
    ));
    assert!(matches!(
        second
            .admit_run(RunAdmission {
                replay_only: true,
                ..refused
            })
            .await
            .unwrap(),
        AdmissionOutcome::NoReplay
    ));
    assert!(second.insert_new(refused.run).await.is_err());

    let claimed = second.claim_pending(2, &["default".into()]).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].run_id, accepted.run.run_id);
    let mut finished = claimed[0].clone();
    finished.status = RunStatus::Completed;
    finished.finished_at = Some(Utc::now());
    assert!(second.finalize_owned(&finished).await.unwrap());

    let orphan = pending(&tenant, "orphan");
    let orphan_key = format!("tenant:{}:orphan", tenant.id);
    first
        .claim_idempotency(&orphan_key, "legacy", "missing", WINDOW)
        .await
        .unwrap();
    let mut orphan_request = request(&tenant, &orphan, &orphan_key);
    assert!(matches!(
        second.admit_run(orphan_request).await.unwrap(),
        AdmissionOutcome::MissingReplay
    ));
    orphan_request.key.as_mut().unwrap().window = Duration::ZERO;
    assert!(matches!(
        second.admit_run(orphan_request).await.unwrap(),
        AdmissionOutcome::Inserted
    ));
    assert!(second.cancel_pending(&orphan.run_id).await.unwrap());

    let mut updated = tenant.clone();
    updated.updated_at = Utc::now();
    assert!(first.tenant_replace(&tenant, &updated).await.unwrap());
    assert!(matches!(
        second.admit_run(refused).await.unwrap(),
        AdmissionOutcome::TenantChanged
    ));
    updated.suspended = true;
    first.tenant_upsert(&updated).await.unwrap();
    assert!(matches!(
        second.admit_run(refused).await.unwrap(),
        AdmissionOutcome::TenantSuspended
    ));
    let TenantRemoval::Ready(removed) = second.begin_tenant_removal(&tenant.id).await.unwrap()
    else {
        panic!("expected a tenant with no active runs to enter deletion");
    };
    assert!(removed.deleting);
    assert!(!first.tenant_insert_new(&tenant).await.unwrap());
    assert!(first.tenant_delete_expecting(&removed).await.unwrap());
    assert!(matches!(
        second.admit_run(refused).await.unwrap(),
        AdmissionOutcome::TenantMissing
    ));

    let mut replacement = tenant;
    replacement.created_at += chrono::Duration::seconds(1);
    assert!(first.tenant_insert_new(&replacement).await.unwrap());
    assert!(!second.tenant_delete_expecting(&removed).await.unwrap());

    let final_run = pending(&replacement, "deletion-race");
    let final_key = format!("tenant:{}:deletion-race", replacement.id);
    let (accepted, removed) = tokio::join!(
        first.admit_run(request(&replacement, &final_run, &final_key)),
        second.begin_tenant_removal(&replacement.id),
    );
    match (accepted.unwrap(), removed.unwrap()) {
        (AdmissionOutcome::Inserted, TenantRemoval::Active) => {
            assert_eq!(
                second.tenant_get(&replacement.id).await.unwrap(),
                Some(replacement)
            );
            assert!(first.cancel_pending(&final_run.run_id).await.unwrap());
        }
        (AdmissionOutcome::TenantSuspended, TenantRemoval::Ready(closed)) => {
            assert!(second.get(&final_run.run_id).await.unwrap().is_none());
            assert!(second.tenant_delete_expecting(&closed).await.unwrap());
        }
        outcomes => panic!("expected deletion or admission to win, got {outcomes:?}"),
    }
}
