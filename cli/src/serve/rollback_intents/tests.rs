use super::*;
use crate::serve::history::{RunRecord, RunStatus};

fn intent(run: &str) -> RollbackIntent {
    RollbackIntent {
        run_id: run.into(),
        invocation_id: format!("inv-{run}"),
        row: None,
        tenant: None,
        requested_by: "alice".into(),
        requested_at: Utc::now(),
        force: false,
    }
}

#[tokio::test]
async fn intents_are_recorded_listed_oldest_first_and_cleared() {
    let state = crate::serve::test_support::test_state();
    assert!(open(&state).await.is_empty());
    let mut a = intent("a");
    a.requested_at = Utc::now() - chrono::Duration::minutes(5);
    record(&state, &intent("b")).await.unwrap();
    record(&state, &a).await.unwrap();
    // Recording one again does not duplicate it.
    record(&state, &intent("b")).await.unwrap();
    assert_eq!(open_ids(&state).await.len(), 2);
    let listed = open(&state).await;
    assert_eq!(
        listed.iter().map(|i| i.run_id.as_str()).collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert_eq!(report(&state).await, 2);
    clear(&state, "a", "inv-a").await;
    assert_eq!(open_ids(&state).await, vec!["b:inv-b".to_string()]);
    assert!(
        state
            .history()
            .meta_get(&intent_key("a:inv-a"))
            .await
            .unwrap()
            .is_none()
    );
    // Clearing what is not there is a no-op.
    clear(&state, "nope", "x").await;
    assert_eq!(open(&state).await.len(), 1);
}

#[tokio::test]
async fn a_full_list_refuses_a_new_rollback_and_never_evicts_one() {
    let state = crate::serve::test_support::test_state();
    let ids: Vec<String> = (0..MAX_OPEN_INTENTS)
        .map(|i| format!("r{i}:inv-r{i}"))
        .collect();
    state
        .history()
        .meta_put(INDEX_KEY, &serde_json::to_string(&ids).unwrap())
        .await
        .unwrap();
    let err = record(&state, &intent("one-more")).await.unwrap_err();
    let ServeError::Unavailable(message) = &err else {
        panic!("{err:?}");
    };
    assert!(
        message.contains("rollback_intents_full") && message.contains("rollback --resume"),
        "{message}"
    );
    assert_eq!(
        open_ids(&state).await.len(),
        MAX_OPEN_INTENTS,
        "nothing evicted"
    );
    assert!(
        state
            .history()
            .meta_get(&intent_key("one-more:inv-one-more"))
            .await
            .unwrap()
            .is_none(),
        "the refused intent leaves nothing behind"
    );
    // An intent already open is accepted again at the cap.
    record(&state, &intent("r7")).await.unwrap();
}

fn completed(run: &str, config: Option<&str>) -> RunRecord {
    let mut rec = RunRecord::queued(run.into(), None, Default::default(), None, Utc::now());
    rec.status = RunStatus::Completed;
    rec.config_body = config.map(String::from);
    rec
}

/// Two invocations of one run have two intents: clearing one leaves the other.
#[tokio::test]
async fn two_invocations_of_one_run_keep_separate_intents() {
    let state = crate::serve::test_support::test_state();
    let mut first = intent("run");
    first.invocation_id = "inv-1".into();
    let mut second = intent("run");
    second.invocation_id = "inv-2".into();
    record(&state, &first).await.unwrap();
    record(&state, &second).await.unwrap();
    assert_eq!(open_ids(&state).await.len(), 2);
    clear(&state, "run", "inv-2").await;
    let left = open(&state).await;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].invocation_id, "inv-1");
}

/// An intent older than the automatic-completion limit is left to a person,
/// even on a clustered server that holds the run's config.
#[tokio::test]
async fn an_old_intent_is_not_finished_automatically() {
    let state = crate::serve::test_support::test_state_clustered();
    state
        .history()
        .upsert(&completed("old-run", Some("{}")))
        .await
        .unwrap();
    let mut old = intent("old-run");
    old.requested_at = Utc::now() - crate::rollback::MAX_AUTO_AGE - chrono::Duration::hours(1);
    record(&state, &old).await.unwrap();
    resume_open(&state).await;
    assert_eq!(
        open_ids(&state).await,
        vec!["old-run:inv-old-run".to_string()]
    );
}

/// A single server stores no config body, so it only reports: the intent
/// stays open for `resume` with a config, or `faucet rollback --resume`.
#[tokio::test]
async fn a_single_server_reports_and_does_not_resume() {
    let state = crate::serve::test_support::test_state();
    state
        .history()
        .upsert(&completed("run-1", Some("{}")))
        .await
        .unwrap();
    record(&state, &intent("run-1")).await.unwrap();
    resume_open(&state).await;
    assert_eq!(open_ids(&state).await, vec!["run-1:inv-run-1".to_string()]);
}

#[tokio::test]
async fn a_clustered_server_reaps_an_intent_whose_run_is_gone_and_keeps_one_it_cannot_finish() {
    let state = crate::serve::test_support::test_state_clustered();
    // The run was removed by retention: nothing to finish.
    record(&state, &intent("gone")).await.unwrap();
    // The run exists but its config was never stored: left for a person.
    state
        .history()
        .upsert(&completed("no-body", None))
        .await
        .unwrap();
    record(&state, &intent("no-body")).await.unwrap();
    // The run's stored config holds sealed values: the completion fails and
    // is retried later.
    state
        .history()
        .upsert(&completed(
            "sealed",
            Some(r#"{"version":1,"pipeline":{"source":{"config":{"p":"${sealed:0}"}}}}"#),
        ))
        .await
        .unwrap();
    record(&state, &intent("sealed")).await.unwrap();
    resume_open(&state).await;
    let mut left = open_ids(&state).await;
    left.sort();
    assert_eq!(
        left,
        vec![
            "no-body:inv-no-body".to_string(),
            "sealed:inv-sealed".to_string()
        ]
    );
}

/// The whole path on a clustered server: a rollback committed its undo in the
/// destination and died before the state rewind; at the next lease tick the
/// server finishes it from the run's stored config, as the system, and the
/// intent is gone.
#[tokio::test]
async fn a_clustered_server_finishes_an_interrupted_rollback_from_the_stored_config() {
    use faucet_core::StateStore;
    use sqlx::Row;
    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    let exec = |db: String, sql: &'static str| async move {
        let pool = sqlx::SqlitePool::connect(&db).await.unwrap();
        sqlx::query(sql).execute(&pool).await.unwrap();
        pool.close().await;
    };
    exec(
        src.clone(),
        "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)",
    )
    .await;
    exec(src.clone(), "INSERT INTO src VALUES (1, 'one'), (2, 'two')").await;
    exec(
        dst.clone(),
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let state_dir = dir.path().join("state");
    let yaml = format!(
        "version: 1\nname: mirror\npipeline:\n  source:\n    type: sqlite\n    config:\n      database_url: \"{src}\"\n      query: \"SELECT id, name FROM src ORDER BY id\"\n  sink:\n    type: sqlite\n    config:\n      database_url: \"{dst}\"\n      table_name: dst\n      column_mapping: auto_map\n      write_mode: upsert\n      key: [id]\n  state:\n    type: file\n    config:\n      path: \"{}\"\nrollback: {{}}\n",
        state_dir.display()
    );
    let cfg =
        crate::config::PipelineConfig::from_text(&yaml, std::path::Path::new("m.yaml")).unwrap();
    let nodes = crate::expand::expand(&cfg).unwrap();
    let opts = crate::executor::ExecuteOptions {
        legacy_state_writes: false,
        force_lease: false,
        pipeline_name: "mirror".into(),
        run_id: None,
        execution: None,
        concurrency: None,
        dry_run: false,
        limit: None,
        state_path_override: None,
        state_scope: Default::default(),
        shard: None,
        auth: Default::default(),
        clock: Utc::now().fixed_offset(),
        cancel: None,
        resilience: None,
        sla: None,
        reconcile: None,
        verify: None,
        rollback: cfg.rollback.clone(),
        #[cfg(feature = "lineage")]
        lineage: None,
        #[cfg(feature = "lineage")]
        lineage_cfg: None,
        #[cfg(feature = "notify")]
        notifier: None,
        #[cfg(feature = "catalog")]
        catalog: None,
        usage: Default::default(),
        budget: None,
        budget_state: None,
        feed: Default::default(),
    };
    let summary = crate::executor::run_expanded(nodes.clone(), opts)
        .await
        .unwrap();
    assert!(!summary.had_failures(), "{summary:?}");
    let invocation = summary.invocations[0].run_id.clone().unwrap();

    // The undo commits in the destination, then the process dies.
    let marker = crate::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let mut sink_cfg = nodes[0].sink.config.clone();
    sink_cfg.as_object_mut().unwrap().remove("rollback");
    let sink = crate::registry::build_sink(&nodes[0].sink.kind, sink_cfg, &Default::default())
        .await
        .unwrap();
    sink.rollback_run(
        &invocation,
        &faucet_core::rollback::RollbackOptions {
            run_id_column: marker.run_id_column.clone(),
            mode: marker.mode,
            force: false,
            dry_run: false,
            later_runs: false,
        },
    )
    .await
    .unwrap();
    let store = faucet_core::FileStateStore::new(&state_dir);
    let key = crate::rollback::state::marker_key(&marker.state_key, &invocation);
    let mut stored = store.get(&key).await.unwrap().unwrap();
    stored["undo"] = serde_json::json!({"rewind": true, "applied": false});
    store.put(&key, &stored).await.unwrap();

    // The server knows the run, holds its config, and remembers the intent.
    let state = crate::serve::test_support::test_state_clustered();
    let mut rec = completed("serve-run", Some(&yaml));
    rec.config_format = Some(crate::serve::load::ConfigFormat::Yaml);
    state.history().upsert(&rec).await.unwrap();
    let mut remembered = intent("serve-run");
    remembered.invocation_id = invocation.clone();
    record(&state, &remembered).await.unwrap();
    assert_eq!(report(&state).await, 1);

    resume_open(&state).await;

    assert!(open(&state).await.is_empty(), "the intent is cleared");
    assert!(
        store.get(&key).await.unwrap().is_none(),
        "the marker went with the finished rollback"
    );
    let pool = sqlx::SqlitePool::connect(&dst).await.unwrap();
    let left: i64 = sqlx::query("SELECT count(*) FROM dst")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
    pool.close().await;
    assert_eq!(left, 0, "the undone rows stay undone");
}

#[tokio::test]
async fn an_unreachable_history_refuses_a_new_rollback_with_a_503() {
    let history = std::sync::Arc::new(crate::serve::test_support::Flaky {
        inner: std::sync::Arc::new(crate::serve::history::memory::MemoryHistory::new(
            std::time::Duration::from_secs(60),
        )),
        down: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
        writes_down: Default::default(),
    });
    let state = crate::serve::state::ServerState::new(
        &crate::serve::test_support::test_config(),
        None,
        tokio_util::sync::CancellationToken::new(),
        history,
        crate::serve::logs::LogHub::new(),
        None,
        #[cfg(feature = "triggers")]
        crate::serve::triggers::health::TriggersHandle::empty(),
    );
    let err = record(&state, &intent("a")).await.unwrap_err();
    let ServeError::Unavailable(message) = &err else {
        panic!("{err:?}");
    };
    assert!(message.starts_with("rollback intents: "), "{message}");
    assert!(open_ids(&state).await.is_empty());
}

#[tokio::test]
async fn an_unreadable_index_is_an_error_and_keeps_the_last_count() {
    let state = crate::serve::test_support::test_state();
    record(&state, &intent("a")).await.unwrap();
    assert_eq!(report(&state).await, 1);
    state
        .history()
        .meta_put(INDEX_KEY, "{not json")
        .await
        .unwrap();
    assert!(read_ids(&state).await.is_err());
    // The report does not claim "nothing is open" during the outage.
    assert_eq!(report(&state).await, 1);
    assert!(
        open_ids(&state).await.is_empty(),
        "the lenient view is empty"
    );
}

#[test]
fn an_orphaned_id_is_reaped_only_after_the_grace() {
    let me = 0xA2A2;
    assert!(
        !orphan_expired(me, "o:inv-o"),
        "the first sighting starts the clock"
    );
    assert!(!orphan_expired(me, "o:inv-o"));
    orphans().lock().unwrap().insert(
        (me, "o:inv-o".into()),
        std::time::Instant::now() - std::time::Duration::from_secs(3600),
    );
    assert!(orphan_expired(me, "o:inv-o"));
    // Reaped: the clock starts over if it appears again.
    assert!(!orphan_expired(me, "o:inv-o"));
    orphans().lock().unwrap().remove(&(me, "o:inv-o".into()));
}

/// Backdate the first sighting of a missing record so its grace has passed.
fn age_orphan(state: &ServerState, id: &str) {
    let me = history_key(state);
    let past = std::time::Instant::now() - std::time::Duration::from_secs(600);
    orphans().lock().unwrap().insert((me, id.to_string()), past);
}

async fn put_index(state: &ServerState, ids: &[&str]) {
    state
        .history()
        .meta_put(INDEX_KEY, &serde_json::to_string(ids).unwrap())
        .await
        .unwrap();
}

/// A single server's scan drops an entry whose record is gone once its grace
/// passed, and keeps one whose record exists or whose grace is running.
#[tokio::test]
async fn a_single_server_reaps_only_expired_orphans() {
    let state = crate::serve::test_support::test_state();
    record(&state, &intent("live")).await.unwrap();
    put_index(&state, &["live:inv-live", "gone:inv-gone"]).await;
    let me = history_key(&state);
    let ids = read_ids(&state).await.unwrap();
    // First sighting starts the clock: nothing is reaped yet.
    reap_single(&state, me, &ids).await;
    assert_eq!(read_ids(&state).await.unwrap().len(), 2);
    age_orphan(&state, "gone:inv-gone");
    reap_single(&state, me, &ids).await;
    assert_eq!(
        read_ids(&state).await.unwrap(),
        vec!["live:inv-live".to_string()]
    );
}

/// A clustered server leaves an unparseable record alone and reaps a missing
/// one after its grace.
#[tokio::test]
async fn a_cluster_member_leaves_unreadable_records_and_reaps_missing_ones() {
    let state = crate::serve::test_support::test_state_clustered();
    state
        .history()
        .meta_put(&intent_key("bad:inv-bad"), "{not json")
        .await
        .unwrap();
    put_index(&state, &["bad:inv-bad", "gone:inv-gone"]).await;
    age_orphan(&state, "gone:inv-gone");
    resume_open(&state).await;
    assert_eq!(
        read_ids(&state).await.unwrap(),
        vec!["bad:inv-bad".to_string()],
        "the unreadable record stays, the missing one is reaped"
    );
}
