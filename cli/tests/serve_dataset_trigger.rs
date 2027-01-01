//! `dataset_updated` triggers (#1184), driven by hand: the tests record dataset
//! events through the history's terminal writes, build the watcher and call
//! `poll` themselves, so each decision (join, quiet period, filters, the
//! compare-and-set state machine, holds and recoveries) is observed without
//! waiting on timers. A fired run is a real run of an inline CSV to JSON
//! Lines pipeline.
#![cfg(all(
    feature = "triggers",
    feature = "source-csv",
    feature = "sink-jsonl",
    feature = "serve-history-sqlite"
))]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use chrono::{Duration as ChronoDuration, Utc};
use faucet_cli::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
use faucet_cli::serve::history::fallback::FallbackHistory;
use faucet_cli::serve::history::memory::MemoryHistory;
use faucet_cli::serve::history::sqlite::SqliteHistory;
use faucet_cli::serve::history::{
    DatasetWrite, InvocationRecord, InvocationStatus, ListFilter, RunHistory, RunRecord, RunStatus,
};
use faucet_cli::serve::logs::LogHub;
use faucet_cli::serve::state::ServerState;
use faucet_cli::serve::triggers::compiled::CompiledTriggers;
use faucet_cli::serve::triggers::dataset_state::{
    Params, Pending, PendingEvent, State, fire_depth, state_key,
};
use faucet_cli::serve::triggers::dataset_updated::DatasetUpdatedWatcher;
use faucet_cli::serve::triggers::health::TriggersHandle;
use faucet_cli::serve::triggers::watcher::Watcher;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const A: &str = "aaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbb";

fn test_config() -> ServeConfig {
    ServeConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        log_format: Default::default(),
        auth: AuthMode::None,
        max_concurrent_runs: 4,
        max_queued_runs: 16,
        max_run_concurrency: 1024,
        run_log_level: None,
        http: Default::default(),
        callback_limits: Default::default(),
        refuse_trigger_loops: false,
        default_config_path: None,
        history: HistoryBackendSpec::Memory,
        cors_origins: vec![],
        body_limit_bytes: 1_048_576,
        shutdown_grace: Duration::from_secs(5),
        shutdown_inline_grace: Duration::from_secs(30),
        retain_terminal_runs: Duration::from_secs(60),
        idempotency_retention: Duration::from_secs(3600),
        log_retention: Duration::from_secs(0),
        log_max_lines_per_run: 100_000,
        log_buffer: Default::default(),
        local_output_retention_days: 7,
        local_output_in_flight_grace: Duration::from_secs(60),
        preview: faucet_cli::serve::preview::PreviewConfig::default(),
        lease_ttl: Duration::from_secs(30),
        metrics_idle_timeout: None,
        probe_timeout: Duration::from_secs(10),
        env_file: None,
        no_env_file: false,
        log_level: "warn".into(),
        ui_enabled: false,
        cluster: faucet_cli::serve::cluster::ClusterConfig::disabled(),
        triggers_path: None,
        schedules: Default::default(),
        feeds: Default::default(),
        templates_sync_path: None,
        policy_path: None,
        policy_store: Default::default(),
        otel: None,
        callback_allow_hosts: Vec::new(),
        request_guard: Default::default(),
        require_approval: Vec::new(),
        approval_expiry: Duration::from_secs(86_400),
        vault: None,
        connect_providers_path: None,
        allow_subprocess_connectors: false,
        grafana_url: None,
        references: Default::default(),
    }
}

/// The downstream pipeline a trigger runs: a tiny CSV to JSON Lines copy.
struct Downstream {
    dir: tempfile::TempDir,
}

impl Downstream {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("in.csv"), "a,b\n1,2\n").unwrap();
        Self { dir }
    }

    fn inline(&self, name: &str) -> String {
        serde_json::to_string(&serde_json::json!({
            "version": 1,
            "name": name,
            "pipeline": {
                "source": { "type": "csv",
                    "config": { "path": self.dir.path().join("in.csv") } },
                "sink": { "type": "jsonl",
                    "config": { "path": self.dir.path().join(format!("{name}.jsonl")),
                                "append": true } }
            }
        }))
        .unwrap()
    }
}

/// One `dataset_updated` trigger named `roll`, with `extra` lines of
/// settings (each indented under the trigger). The test defaults
/// (`quiet_secs: 0`, `start_at: beginning`) apply only where `extra` does not
/// set the key itself: a key written twice is refused by the YAML loader.
fn compile(down: &Downstream, datasets: &[&str], extra: &str) -> CompiledTriggers {
    let sets = |key: &str| {
        extra
            .lines()
            .any(|l| l.trim_start().starts_with(&format!("{key}:")))
    };
    let mut yaml = format!(
        "version: 1\ntriggers:\n  - name: roll\n    type: dataset_updated\n    datasets: [{}]\n    config: {}\n",
        datasets.join(", "),
        down.inline("down")
    );
    if !sets("quiet_secs") {
        yaml.push_str("    quiet_secs: 0\n");
    }
    if !sets("start_at") {
        yaml.push_str("    start_at: beginning\n");
    }
    for line in extra.lines() {
        yaml.push_str(&format!("    {line}\n"));
    }
    let file: faucet_cli::serve::triggers::spec::TriggersFile =
        faucet_cli::yaml::from_str(&yaml).unwrap();
    CompiledTriggers::compile(file).unwrap()
}

fn state_over(history: Arc<dyn RunHistory>, compiled: &CompiledTriggers) -> ServerState {
    ServerState::new(
        &test_config(),
        None,
        CancellationToken::new(),
        history,
        LogHub::new(),
        None,
        TriggersHandle::from_compiled(&compiled.triggers),
    )
}

fn memory() -> Arc<dyn RunHistory> {
    Arc::new(MemoryHistory::new(Duration::from_secs(3600)))
}

async fn sqlite(dir: &tempfile::TempDir, id: &str) -> Arc<SqliteHistory> {
    Arc::new(
        SqliteHistory::connect(
            &format!("sqlite:{}", dir.path().join("history.db").display()),
            Duration::from_secs(3600),
            Duration::from_secs(3600),
            id.to_string(),
        )
        .await
        .expect("connect sqlite history"),
    )
}

fn watcher(compiled: &CompiledTriggers) -> DatasetUpdatedWatcher {
    DatasetUpdatedWatcher::new(Arc::new(compiled.triggers[0].clone())).expect("a dataset trigger")
}

/// A dataset update: a run that wrote `records` rows of `dataset`.
struct Update<'a> {
    run: &'a str,
    dataset: &'a str,
    records: u64,
    quarantined: u64,
    status: RunStatus,
    tenant: Option<&'a str>,
    depth: Option<u32>,
}

fn update<'a>(run: &'a str, dataset: &'a str) -> Update<'a> {
    Update {
        run,
        dataset,
        records: 10,
        quarantined: 0,
        status: RunStatus::Completed,
        tenant: None,
        depth: None,
    }
}

async fn emit(h: &dyn RunHistory, u: Update<'_>) {
    let mut running = RunRecord::queued(u.run.into(), None, BTreeMap::new(), None, Utc::now());
    running.status = RunStatus::Running;
    running.tenant = u.tenant.map(str::to_string);
    h.upsert(&running).await.unwrap();
    let mut done = running.clone();
    done.status = u.status;
    done.finished_at = Some(Utc::now());
    if let Some(d) = u.depth {
        done.labels.insert("trigger_depth".into(), d.to_string());
    }
    let write = DatasetWrite {
        dataset_id: u.dataset.into(),
        dataset_uri: format!("file:///{}", u.dataset),
        records: u.records,
        quarantined: u.quarantined,
    };
    assert!(h.finalize_owned_with(&done, &[write]).await.unwrap());
}

/// Runs a trigger started, newest first.
async fn fired_runs(state: &ServerState) -> Vec<RunRecord> {
    let page = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    page.runs
        .into_iter()
        .filter(|r| {
            r.labels.get("faucet.trigger.name").map(String::as_str) == Some("roll")
                || r.labels.contains_key("trigger_upstream_run")
        })
        .collect()
}

async fn wait_terminal(state: &ServerState, want: usize) {
    for _ in 0..200 {
        let runs = fired_runs(state).await;
        if runs.len() >= want && runs.iter().all(|r| r.status.is_terminal()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {want} fired run(s)");
}

async fn stored(state: &ServerState, scope: Option<&str>) -> State {
    let text = state
        .history()
        .meta_get(&state_key("roll", scope))
        .await
        .unwrap()
        .expect("the trigger stored its state");
    serde_json::from_str(&text).unwrap()
}

/// Whether a poll fired.
async fn poll(w: &mut DatasetUpdatedWatcher, state: &ServerState) -> bool {
    w.poll(state).await.expect("poll")
}

#[tokio::test]
async fn an_all_join_fires_once_when_every_dataset_has_an_update() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: all");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);

    emit(&*state.history(), update("up-a", A)).await;
    assert!(!poll(&mut w, &state).await, "b has not been updated");
    assert!(!poll(&mut w, &state).await);
    emit(&*state.history(), update("up-b", B)).await;
    assert!(poll(&mut w, &state).await, "both datasets have an update");

    wait_terminal(&state, 1).await;
    let runs = fired_runs(&state).await;
    assert_eq!(runs.len(), 1);
    let r = &runs[0];
    assert_eq!(r.status, RunStatus::Completed);
    assert_eq!(r.labels["trigger_depth"], "1");
    let mut upstream = r.upstream_runs.clone();
    upstream.sort();
    assert_eq!(upstream, ["up-a", "up-b"]);
    assert!(["up-a", "up-b"].contains(&r.labels["trigger_upstream_run"].as_str()));
    let mut datasets: Vec<&str> = r.labels["trigger_upstream_dataset"].split(',').collect();
    datasets.sort();
    assert_eq!(datasets, [A, B]);

    // The consumed updates are used: nothing fires again.
    assert!(!poll(&mut w, &state).await);
    let st = stored(&state, None).await;
    assert_eq!(st.generation, 1);
    assert!(st.pending.is_none());
    assert_eq!(fired_runs(&state).await.len(), 1);

    // A new update of one dataset alone is not a new join.
    emit(&*state.history(), update("up-a2", A)).await;
    assert!(!poll(&mut w, &state).await);
}

/// An early update of one dataset is still found when the other arrives
/// much later: the decision is a query over unused updates, never a cursor.
#[tokio::test]
async fn a_late_dataset_joins_an_early_update() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: all");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);

    emit(&*state.history(), update("early", A)).await;
    for _ in 0..4 {
        assert!(!poll(&mut w, &state).await);
    }
    emit(&*state.history(), update("late", B)).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    let mut upstream = fired_runs(&state).await[0].upstream_runs.clone();
    upstream.sort();
    assert_eq!(upstream, ["early", "late"]);
}

#[tokio::test]
async fn an_any_trigger_fires_for_each_dataset_update() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: any");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);

    emit(&*state.history(), update("up-a", A)).await;
    assert!(poll(&mut w, &state).await);
    emit(&*state.history(), update("up-b", B)).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 2).await;
    let runs = fired_runs(&state).await;
    assert_eq!(runs.len(), 2);
    let mut by: Vec<String> = runs
        .iter()
        .map(|r| r.labels["trigger_upstream_run"].clone())
        .collect();
    by.sort();
    assert_eq!(by, ["up-a", "up-b"]);
    assert!(!poll(&mut w, &state).await);
}

/// `start_at: now` (the default) skips what was recorded before the trigger
/// first ran.
#[tokio::test]
async fn start_at_now_skips_earlier_updates() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "start_at: now");
    let state = state_over(memory(), &compiled);
    emit(&*state.history(), update("before", A)).await;
    let mut w = watcher(&compiled);
    assert!(
        !poll(&mut w, &state).await,
        "an update from before the start"
    );
    assert!(fired_runs(&state).await.is_empty());
    emit(&*state.history(), update("after", A)).await;
    assert!(poll(&mut w, &state).await);
}

/// Backdate every event to `age` ago (SQLite only).
async fn age_events(dir: &tempfile::TempDir, age: ChronoDuration) {
    use sqlx::Connection as _;
    let mut conn = sqlx::SqliteConnection::connect(&format!(
        "sqlite:{}",
        dir.path().join("history.db").display()
    ))
    .await
    .unwrap();
    sqlx::query("UPDATE faucet_serve_dataset_events SET finished_at = ?")
        .bind((Utc::now() - age).to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
        .execute(&mut conn)
        .await
        .unwrap();
}

#[tokio::test]
async fn updates_fire_after_the_quiet_period_or_the_max_wait() {
    let down = Downstream::new();
    let compiled = compile(
        &down,
        &[A],
        "quiet_secs: 3600\nmax_wait_secs: 7200\nwait_for: any",
    );
    let dir = tempfile::tempdir().unwrap();
    let h = sqlite(&dir, "i1").await;
    let state = state_over(h.clone(), &compiled);
    let mut w = watcher(&compiled);

    emit(&*h, update("u1", A)).await;
    assert!(!poll(&mut w, &state).await, "inside the quiet period");

    // Quiet for an hour and a bit: it fires.
    age_events(&dir, ChronoDuration::seconds(3700)).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;

    // A stream of updates that never goes quiet still fires once the first
    // unused one is older than max_wait_secs.
    emit(&*h, update("u2", A)).await;
    age_events(&dir, ChronoDuration::seconds(7300)).await;
    emit(&*h, update("u3", A)).await;
    assert!(
        poll(&mut w, &state).await,
        "u2 is past max_wait_secs although u3 is fresh"
    );
    wait_terminal(&state, 2).await;
}

#[tokio::test]
async fn updates_that_do_not_qualify_never_fire() {
    let down = Downstream::new();
    let compiled = compile(
        &down,
        &[A],
        "wait_for: any\nmin_records: 5\nmax_quarantined: 1",
    );
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);

    let mut few = update("few", A);
    few.records = 4;
    emit(&*state.history(), few).await;
    let mut dlq = update("dlq", A);
    dlq.quarantined = 2;
    emit(&*state.history(), dlq).await;
    let mut failed = update("failed", A);
    failed.status = RunStatus::Failed;
    emit(&*state.history(), failed).await;
    assert!(!poll(&mut w, &state).await);

    // At the limits they do count.
    let mut edge = update("edge", A);
    edge.records = 5;
    edge.quarantined = 1;
    emit(&*state.history(), edge).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    assert_eq!(
        fired_runs(&state).await[0].labels["trigger_upstream_run"],
        "edge"
    );
}

/// `require_completed_run: false` counts an invocation that committed even
/// when its run failed.
#[tokio::test]
async fn a_committed_write_in_a_failed_run_fires_when_asked() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\nrequire_completed_run: false");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    let mut failed = update("failed", A);
    failed.status = RunStatus::Failed;
    emit(&*state.history(), failed).await;
    assert!(poll(&mut w, &state).await);
}

/// A refusal a retry cannot fix (here: a template that does not exist) is
/// skipped past, so one bad fire never blocks the ones after it, and the
/// trigger reads unhealthy with the reason.
#[cfg(feature = "templates")]
#[tokio::test]
async fn a_refused_fire_is_skipped_and_reported() {
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(
        "version: 1\ntriggers:\n  - name: roll\n    type: dataset_updated\n    datasets: [aaaaaaaaaaaaaaaa]\n    quiet_secs: 0\n    start_at: beginning\n    wait_for: any\n    template: { id: no-such-template }\n",
    )
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);

    emit(&*state.history(), update("u1", A)).await;
    assert!(!poll(&mut w, &state).await, "nothing started");
    let st = stored(&state, None).await;
    assert!(st.pending.is_none(), "the refused fire was cleared");
    assert_eq!(st.generation, 1);
    assert_eq!(st.used["aaaaaaaaaaaaaaaa"], 1);
    let problem = w.standing_problem().expect("a standing problem");
    assert!(problem.contains("refused"), "{problem}");
    assert!(fired_runs(&state).await.is_empty());
}

/// A fire recorded in the state but not settled (the replica crashed after
/// recording it) is submitted again from the stored key.
#[tokio::test]
async fn a_pending_fire_is_resubmitted_with_its_stored_key() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let state = state_over(memory(), &compiled);
    emit(&*state.history(), update("u1", A)).await;

    let params = Params::from_kind(&compiled.triggers[0].spec.kind).unwrap();
    let events = vec![PendingEvent {
        seq: 1,
        run_id: "u1".into(),
        dataset_id: A.into(),
        dataset_uri: "file:///aaaa".into(),
        records: 10,
        depth: 0,
        finished_at: Utc::now(),
    }];
    let base = State::fresh(&params, "epoch-1".into(), 0, Utc::now());
    let crashed = base.with_pending(Pending {
        key: base.next_key("roll"),
        depth: fire_depth(&events),
        events,
        attempts: 2,
        last_attempt_at: None,
        kept: false,
    });
    state
        .history()
        .meta_put(
            &state_key("roll", None),
            &serde_json::to_string(&crashed).unwrap(),
        )
        .await
        .unwrap();

    let mut w = watcher(&compiled);
    assert!(poll(&mut w, &state).await, "the pending fire went out");
    wait_terminal(&state, 1).await;
    assert_eq!(
        fired_runs(&state).await[0].labels["trigger_upstream_run"],
        "u1"
    );
    let st = stored(&state, None).await;
    assert!(st.pending.is_none());
    assert_eq!(st.generation, 1);
    assert_eq!(st.epoch, "epoch-1");
    assert_eq!(st.used[A], 1);

    // The same key again is the same run: a second replica finishing the
    // same pending fire starts nothing new.
    state
        .history()
        .meta_put(
            &state_key("roll", None),
            &serde_json::to_string(&crashed).unwrap(),
        )
        .await
        .unwrap();
    let mut second = watcher(&compiled);
    assert!(
        poll(&mut second, &state).await,
        "an earlier fire of the key counts as done"
    );
    assert_eq!(fired_runs(&state).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replicas_on_one_history_fire_once() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: all");
    let dir = tempfile::tempdir().unwrap();
    let h1 = sqlite(&dir, "i1").await;
    let h2 = sqlite(&dir, "i2").await;
    let s1 = state_over(h1.clone(), &compiled);
    let s2 = state_over(h2.clone(), &compiled);
    let (mut w1, mut w2) = (watcher(&compiled), watcher(&compiled));

    emit(&*h1, update("up-a", A)).await;
    emit(&*h1, update("up-b", B)).await;
    let (r1, r2) = tokio::join!(w1.poll(&s1), w2.poll(&s2));
    r1.expect("replica 1");
    r2.expect("replica 2");
    // Whoever lost a compare-and-set finishes on its next poll.
    let _ = w1.poll(&s1).await;
    let _ = w2.poll(&s2).await;

    wait_terminal(&s1, 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fired_runs(&s1).await.len(), 1, "one run for one join");
    let st = stored(&s1, None).await;
    assert_eq!(st.generation, 1);
    assert!(st.pending.is_none());
}

/// While the history is unreachable nothing is read or fired and no error is
/// counted; the trigger carries on from its stored state when it is back.
#[tokio::test]
async fn a_degraded_history_holds_the_trigger_and_it_recovers() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let fb = Arc::new(FallbackHistory::healthy(
        Box::new(MemoryHistory::new(Duration::from_secs(3600))),
        Duration::from_secs(3600),
        "test",
    ));
    let state = state_over(fb.clone(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*fb, update("u1", A)).await;

    fb.mark_unreachable();
    assert!(!poll(&mut w, &state).await, "held, not an error");
    let held = state.triggers().dataset_status("roll").expect("a status");
    assert!(held.held);
    assert!(fired_runs(&state).await.is_empty());

    assert!(fb.try_recover().await);
    assert!(poll(&mut w, &state).await, "resumed from the stored state");
    assert!(!state.triggers().dataset_status("roll").unwrap().held);
}

#[tokio::test]
async fn a_rolled_back_update_never_fires() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("bad", A)).await;
    assert_eq!(
        state.history().mark_run_rolled_back("bad").await.unwrap(),
        1
    );
    assert!(!poll(&mut w, &state).await);
    assert!(fired_runs(&state).await.is_empty());
}

/// An upstream rolled back after the fire was recorded but before it went
/// out drops the pending fire.
#[tokio::test]
async fn a_pending_fire_whose_upstream_was_rolled_back_is_dropped() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let state = state_over(memory(), &compiled);
    emit(&*state.history(), update("u1", A)).await;
    let params = Params::from_kind(&compiled.triggers[0].spec.kind).unwrap();
    let events = vec![PendingEvent {
        seq: 1,
        run_id: "u1".into(),
        dataset_id: A.into(),
        dataset_uri: "file:///aaaa".into(),
        records: 10,
        depth: 0,
        finished_at: Utc::now(),
    }];
    let base = State::fresh(&params, "e".into(), 0, Utc::now());
    let pending = base.with_pending(Pending {
        key: base.next_key("roll"),
        depth: 1,
        events,
        attempts: 0,
        last_attempt_at: None,
        kept: false,
    });
    state
        .history()
        .meta_put(
            &state_key("roll", None),
            &serde_json::to_string(&pending).unwrap(),
        )
        .await
        .unwrap();
    state.history().mark_run_rolled_back("u1").await.unwrap();

    let mut w = watcher(&compiled);
    assert!(!poll(&mut w, &state).await);
    assert!(fired_runs(&state).await.is_empty());
    let st = stored(&state, None).await;
    assert!(st.pending.is_none());
    assert_eq!(st.generation, 1);
}

/// A chain past `max_chain_depth` is refused, its updates used so it is not
/// evaluated forever.
#[tokio::test]
async fn a_chain_past_its_depth_limit_is_refused() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\nmax_chain_depth: 3");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);

    let mut deep = update("deep", A);
    deep.depth = Some(3); // the fire would be depth 4
    emit(&*state.history(), deep).await;
    assert!(!poll(&mut w, &state).await);
    assert!(fired_runs(&state).await.is_empty());
    let st = stored(&state, None).await;
    assert_eq!(st.generation, 1);
    assert_eq!(st.used[A], 1);
    assert!(!poll(&mut w, &state).await, "not re-evaluated");

    let mut ok = update("ok", A);
    ok.depth = Some(2); // depth 3: allowed
    emit(&*state.history(), ok).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    assert_eq!(fired_runs(&state).await[0].labels["trigger_depth"], "3");
}

/// A changed spec starts the state over under a new epoch, so its keys can
/// never collide with a claimed one.
#[tokio::test]
async fn a_changed_spec_resets_the_state_with_a_new_epoch() {
    let down = Downstream::new();
    let first = compile(&down, &[A], "wait_for: any");
    let state = state_over(memory(), &first);
    let mut w = watcher(&first);
    emit(&*state.history(), update("u1", A)).await;
    assert!(poll(&mut w, &state).await);
    let before = stored(&state, None).await;

    // The same trigger name over other datasets. `start_at: now`, so the
    // reset state starts past the existing update and the check is the reset
    // itself (with `beginning` it would rightly fire again under the new epoch).
    let second = compile(&down, &[A, B], "wait_for: any\nstart_at: now");
    let mut w2 = watcher(&second);
    w2.poll(&state).await.unwrap();
    let after = stored(&state, None).await;
    assert_ne!(before.epoch, after.epoch);
    assert_ne!(before.spec, after.spec);
    assert_eq!(after.generation, 0);
    assert_ne!(before.next_key("roll"), after.next_key("roll"));
}

/// A reference nothing has ever named is reported, naming it.
#[tokio::test]
async fn a_dataset_never_seen_makes_the_trigger_unhealthy() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: any");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("u1", A)).await;
    poll(&mut w, &state).await;
    let status = state.triggers().dataset_status("roll").unwrap();
    assert_eq!(status.never_seen, [B.to_string()]);
    let problem = w.standing_problem().expect("a problem");
    assert!(problem.contains(B), "{problem}");
}

/// A trigger with `tenants:` runs for the tenant whose run updated the
/// dataset, and only for it.
#[cfg(feature = "tenants")]
#[tokio::test]
async fn a_tenants_update_fires_only_for_that_tenant() {
    use faucet_cli::serve::history::tenants::TenantRecord;
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\ntenants: [acme, globex]");
    let state = state_over(memory(), &compiled);
    for id in ["acme", "globex"] {
        state
            .history()
            .tenant_upsert(&TenantRecord {
                id: id.into(),
                name: None,
                labels: Default::default(),
                limits: Default::default(),
                notifications: Vec::new(),
                notifications_sealed: None,
                suspended: false,
                created_at: Utc::now(),
                updated_at: Utc::now(),
                created_by: "test".into(),
            })
            .await
            .unwrap();
    }
    let mut w = watcher(&compiled);
    let mut acme = update("acme-run", A);
    acme.tenant = Some("acme");
    emit(&*state.history(), acme).await;
    // A server run of the same dataset is nobody's update.
    emit(&*state.history(), update("server-run", A)).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    let runs = fired_runs(&state).await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].tenant.as_deref(), Some("acme"));
    assert_eq!(runs[0].labels["trigger_upstream_run"], "acme-run");
    assert!(stored(&state, Some("acme")).await.generation == 1);
    assert!(
        state
            .history()
            .meta_get(&state_key("roll", Some("globex")))
            .await
            .unwrap()
            .map(|t| serde_json::from_str::<State>(&t).unwrap().generation == 0)
            .unwrap_or(true),
        "globex's state did not move"
    );
}

/// A template target keeps the provenance labels (the template path strips
/// reserved labels unless the server set them).
#[cfg(feature = "templates")]
#[tokio::test]
async fn a_template_target_keeps_the_trigger_labels() {
    use faucet_cli::templates::store::{RegisterRequest, register};
    let down = Downstream::new();
    let state_hist = memory();
    let body = format!(
        "version: 1\nkind: pipeline\nname: down-tpl\npipeline:\n  source:\n    type: csv\n    config:\n      path: \"{}\"\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\n      append: true\ntests:\n  suite:\n    auto: {{defaults_baseline: true}}\n",
        down.dir.path().join("in.csv").display(),
        down.dir.path().join("tpl.jsonl").display()
    );
    register(
        &state_hist,
        RegisterRequest {
            id: None,
            body,
            format: faucet_cli::serve::load::ConfigFormat::Yaml,
            description: None,
            tags: Vec::new(),
            launch: true,
            created_by: Some("test".into()),
        },
    )
    .await
    .expect("register the template");
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(
        "version: 1\ntriggers:\n  - name: roll\n    type: dataset_updated\n    datasets: [aaaaaaaaaaaaaaaa]\n    quiet_secs: 0\n    start_at: beginning\n    wait_for: any\n    template: { id: down-tpl }\n",
    )
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = state_over(state_hist, &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("up", A)).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    let runs = fired_runs(&state).await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].labels["trigger_upstream_run"], "up");
    assert_eq!(runs[0].labels["trigger_depth"], "1");
    assert_eq!(runs[0].labels["template"], "down-tpl");
}

/// The end to end shape: a real upstream run finishes, its dataset event is
/// recorded by the terminal write, and a trigger watching the dataset the
/// run wrote starts the downstream run, which carries the upstream's id.
#[tokio::test]
async fn a_real_upstream_run_starts_the_downstream_run() {
    use faucet_cli::serve::runner::SubmitRequest;
    let down = Downstream::new();
    let up_config = serde_json::to_string(&serde_json::json!({
        "version": 1,
        "name": "upstream",
        "pipeline": {
            "source": { "type": "csv",
                "config": { "path": down.dir.path().join("in.csv") } },
            "sink": { "type": "jsonl",
                "config": { "path": down.dir.path().join("upstream.jsonl"), "append": true } }
        }
    }))
    .unwrap();

    // The dataset the upstream writes is known once it has run once.
    let seed = compile(&down, &[A], "wait_for: any");
    let state = state_over(memory(), &seed);
    let submit = |state: ServerState, key: &str| {
        let req: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": up_config,
            "config_format": "json",
            "idempotency_key": key,
        }))
        .unwrap();
        async move {
            faucet_cli::serve::runner::submit(
                state,
                req,
                faucet_cli::serve::rbac::AuthContext::system("test"),
            )
            .await
            .expect("submit the upstream run")
            .run_id
        }
    };
    let first = submit(state.clone(), "up-1").await;
    let mut dataset = None;
    for _ in 0..200 {
        if let Some(rec) = state.history().get(&first).await.unwrap()
            && rec.status.is_terminal()
        {
            dataset = rec
                .invocations
                .iter()
                .find_map(|i| i.dataset_write())
                .map(|d| d.dataset_id);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let dataset = dataset.expect("the upstream run recorded the dataset it wrote");

    let compiled = compile(&down, &[&dataset], "wait_for: any\nstart_at: now");
    let mut w = watcher(&compiled);
    assert!(
        !poll(&mut w, &state).await,
        "the first run predates the trigger"
    );
    let second = submit(state.clone(), "up-2").await;
    let mut fired = false;
    for _ in 0..200 {
        if poll(&mut w, &state).await {
            fired = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(fired, "the second upstream run started the downstream run");
    wait_terminal(&state, 1).await;
    let runs = fired_runs(&state).await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].labels["trigger_upstream_run"], second);
    assert_eq!(runs[0].labels["trigger_upstream_dataset"], dataset);
}

/// A matrix downstream config runs every row.
#[tokio::test]
async fn a_matrix_downstream_config_runs_every_row() {
    let down = Downstream::new();
    let inline = serde_json::json!({
        "version": 1,
        "name": "matrix-down",
        "pipeline": {
            "source": { "type": "csv", "config": { "path": down.dir.path().join("in.csv") } },
            "sink": { "type": "jsonl", "config": { "append": true } }
        },
        "matrix": [
            { "id": "one", "sink": { "config": { "path": down.dir.path().join("m1.jsonl") } } },
            { "id": "two", "sink": { "config": { "path": down.dir.path().join("m2.jsonl") } } }
        ]
    });
    let yaml = format!(
        "version: 1\ntriggers:\n  - name: roll\n    type: dataset_updated\n    datasets: [{A}]\n    quiet_secs: 0\n    start_at: beginning\n    wait_for: any\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    );
    let file: faucet_cli::serve::triggers::spec::TriggersFile =
        faucet_cli::yaml::from_str(&yaml).unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("up", A)).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    let run = &fired_runs(&state).await[0];
    assert_eq!(run.status, RunStatus::Completed);
    assert_eq!(run.invocations.len(), 2);
    assert!(down.dir.path().join("m1.jsonl").exists());
    assert!(down.dir.path().join("m2.jsonl").exists());
}

/// A fire that consumes many upstream runs lists every one of them in the
/// record (the label holds only the newest), and each is found by the
/// `upstream_run` list filter on the memory and the SQL history.
async fn many_upstream_runs(h: Arc<dyn RunHistory>) {
    let ids: Vec<String> = (0..10).map(|i| format!("{i:016x}")).collect();
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let down = Downstream::new();
    let compiled = compile(&down, &refs, "wait_for: all");
    let state = state_over(h, &compiled);
    let mut w = watcher(&compiled);
    let runs: Vec<String> = (0..10).map(|i| format!("upstream-run-{i}")).collect();
    for (run, ds) in runs.iter().zip(&refs) {
        emit(&*state.history(), update(run, ds)).await;
    }
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    let rec = fired_runs(&state).await.remove(0);
    let mut listed = rec.upstream_runs.clone();
    listed.sort();
    let mut want = runs.clone();
    want.sort();
    assert_eq!(listed, want, "every upstream run is recorded");
    assert_eq!(rec.labels["trigger_upstream_run"], rec.upstream_runs[0]);
    assert!(!rec.labels["trigger_upstream_run"].contains(','));
    for run in &runs {
        let found = state
            .history()
            .list(&ListFilter {
                limit: 10,
                upstream_run: Some(run.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            found
                .runs
                .iter()
                .map(|r| r.run_id.as_str())
                .collect::<Vec<_>>(),
            [rec.run_id.as_str()],
            "the rollback of {run} lists the downstream run"
        );
    }
    let none = state
        .history()
        .list(&ListFilter {
            limit: 10,
            upstream_run: Some("upstream-run".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(none.runs.is_empty(), "a prefix is not a match");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fire_over_many_runs_lists_every_upstream_run_in_memory() {
    many_upstream_runs(memory()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fire_over_many_runs_lists_every_upstream_run_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    many_upstream_runs(sqlite(&dir, "i1").await).await;
}

/// An old-release completion: a succeeded invocation whose dataset only its
/// usage record names, finished at `finished`.
fn old_release_run(run: &str, dataset: &str, finished: chrono::DateTime<Utc>) -> RunRecord {
    use faucet_cli::usage::{PricingSpec, RecordIdentity, build_record};
    use faucet_core::usage::UsageSnapshot;
    let usage = build_record(
        RecordIdentity {
            run_id: "x",
            pipeline: "p",
            row: "r",
            source_kind: "csv",
            sink_kind: "jsonl",
            dataset_id: Some(dataset.into()),
            dataset_uri: Some(format!("file:///{dataset}")),
        },
        UsageSnapshot {
            records_written: 5,
            ..Default::default()
        },
        5,
        false,
        &PricingSpec::default(),
        Utc::now(),
    );
    let mut r = RunRecord::queued(run.into(), None, BTreeMap::new(), None, finished);
    r.status = RunStatus::Completed;
    r.finished_at = Some(finished);
    r.invocations = vec![InvocationRecord {
        row_id: "r".into(),
        parent_record_key: None,
        run_id: None,
        records_written: 5,
        duration_ms: 1,
        error: None,
        usage: Some(usage),
        batches: None,
        source_lag: None,
        rows: None,
        skipped: false,
        status: Some(InvocationStatus::Succeeded),
        feed_error: None,
        dataset: None,
    }];
    r
}

/// A trigger does not fire for an update older than itself: an upgrade sweep
/// recovers an old release's completion after the trigger's state exists,
/// stamping it with the run's own finish time, so `start_at: now` skips it.
#[tokio::test]
async fn a_recovered_update_older_than_the_trigger_does_not_fire() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\nstart_at: now");
    let dir = tempfile::tempdir().unwrap();
    let h = sqlite(&dir, "i1").await;
    let state = state_over(h.clone(), &compiled);
    let mut w = watcher(&compiled);

    // The completion an older release finalized, before the trigger exists.
    h.upsert(&old_release_run("old", A, Utc::now()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!poll(&mut w, &state).await, "the state is created now");
    assert_eq!(h.reconcile_dataset_events(10).await.unwrap(), 1);
    let ev = h
        .dataset_events_after(
            &[A.to_string()],
            &faucet_cli::serve::history::EventScope {
                server: true,
                tenants: vec![],
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(ev.len(), 1);
    assert!(
        ev[0].finished_at < Utc::now() - ChronoDuration::milliseconds(20),
        "the event carries the run's own finish time"
    );
    assert!(!poll(&mut w, &state).await, "an older update is not new");
    assert!(fired_runs(&state).await.is_empty());

    // One that finishes after the trigger exists does fire.
    h.upsert(&old_release_run("newer", A, Utc::now()))
        .await
        .unwrap();
    assert_eq!(h.reconcile_dataset_events(10).await.unwrap(), 1);
    assert!(poll(&mut w, &state).await);
}

/// `max_wait_secs` is measured from the oldest event that qualifies, however
/// many that do not qualify precede it.
async fn oldest_behind_many_non_qualifying(h: Arc<dyn RunHistory>, age: impl AsyncFn()) {
    let down = Downstream::new();
    let compiled = compile(
        &down,
        &[A],
        "quiet_secs: 3600\nmax_wait_secs: 7200\nwait_for: any",
    );
    let state = state_over(h.clone(), &compiled);
    let mut w = watcher(&compiled);
    for i in 0..1100 {
        let name = format!("empty-{i}");
        let mut none = update(&name, A);
        none.records = 0;
        emit(&*h, none).await;
    }
    emit(&*h, update("first", A)).await;
    age().await;
    emit(&*h, update("fresh", A)).await;
    assert!(
        poll(&mut w, &state).await,
        "the first qualifying update is past max_wait_secs"
    );
    wait_terminal(&state, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_wait_counts_from_the_oldest_qualifying_event_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let h = sqlite(&dir, "i1").await;
    oldest_behind_many_non_qualifying(h, async || {
        age_events(&dir, ChronoDuration::seconds(7300)).await
    })
    .await;
}

/// The refused fire of two replicas on one history is counted, and the
/// tenant-visible failure raised, once.
#[cfg(feature = "templates")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_fire_is_counted_once_across_replicas() {
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(
        "version: 1\ntriggers:\n  - name: roll\n    type: dataset_updated\n    datasets: [aaaaaaaaaaaaaaaa]\n    quiet_secs: 0\n    start_at: beginning\n    wait_for: any\n    template: { id: no-such-template }\n",
    )
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let h1 = sqlite(&dir, "i1").await;
    let h2 = sqlite(&dir, "i2").await;
    let s1 = state_over(h1.clone(), &compiled);
    let s2 = state_over(h2.clone(), &compiled);
    let (mut w1, mut w2) = (watcher(&compiled), watcher(&compiled));
    emit(&*h1, update("u1", A)).await;
    let (r1, r2) = tokio::join!(w1.poll(&s1), w2.poll(&s2));
    r1.expect("replica 1");
    r2.expect("replica 2");
    let _ = w1.poll(&s1).await;
    let _ = w2.poll(&s2).await;

    let tally = |s: &ServerState| {
        let t = s.triggers().list().remove(0);
        (t.fired_total, t.errors_total)
    };
    let (a, b) = (tally(&s1), tally(&s2));
    assert_eq!(a.0 + b.0, 1, "one replica counted the fire: {a:?} {b:?}");
    assert_eq!(a.1 + b.1, 1, "one replica counted the refusal: {a:?} {b:?}");
    let st = stored(&s1, None).await;
    assert_eq!(st.generation, 1);
    assert!(st.pending.is_none());
}

// ── the paths the tests above leave: logged drops, held fires, scope
// selection, the supervised watcher and the load-time cycle check ──

/// A subscriber that records at every level, so the structured fields of a
/// drop's log line are evaluated (a macro skips them when nothing listens).
fn logs() -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(std::io::sink)
            .finish(),
    )
}

/// The pending fire recorded for `u1`'s update of `A`, as a crashed replica
/// leaves it.
async fn store_pending(state: &ServerState, compiled: &CompiledTriggers, attempts: u32) {
    let params = Params::from_kind(&compiled.triggers[0].spec.kind).unwrap();
    let events = vec![PendingEvent {
        seq: 1,
        run_id: "u1".into(),
        dataset_id: A.into(),
        dataset_uri: "file:///aaaa".into(),
        records: 10,
        depth: 0,
        finished_at: Utc::now(),
    }];
    let base = State::fresh(&params, "epoch-p".into(), 0, Utc::now());
    let pending = base.with_pending(Pending {
        key: base.next_key("roll"),
        depth: fire_depth(&events),
        events,
        attempts,
        last_attempt_at: None,
        kept: false,
    });
    state
        .history()
        .meta_put(
            &state_key("roll", None),
            &serde_json::to_string(&pending).unwrap(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_dropped_chain_is_logged_and_its_updates_are_used() {
    let _log = logs();
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\nmax_chain_depth: 2");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    let mut deep = update("deep", A);
    deep.depth = Some(2); // the fire would be depth 3
    emit(&*state.history(), deep).await;
    assert!(!poll(&mut w, &state).await);
    let st = stored(&state, None).await;
    assert!(st.pending.is_none());
    assert_eq!((st.generation, st.used[A]), (1, 1));
    assert!(fired_runs(&state).await.is_empty());
}

#[tokio::test]
async fn a_rolled_back_pending_fire_is_logged_and_dropped() {
    let _log = logs();
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let state = state_over(memory(), &compiled);
    emit(&*state.history(), update("u1", A)).await;
    store_pending(&state, &compiled, 0).await;
    assert_eq!(state.history().mark_run_rolled_back("u1").await.unwrap(), 1);
    let mut w = watcher(&compiled);
    assert!(!poll(&mut w, &state).await);
    let st = stored(&state, None).await;
    assert!(st.pending.is_none());
    assert_eq!((st.generation, st.used[A]), (1, 1));
    assert!(fired_runs(&state).await.is_empty());
}

#[tokio::test]
async fn a_refused_fire_is_logged_and_clears_when_a_fire_goes_through() {
    let _log = logs();
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(
        "version: 1\ntriggers:\n  - name: roll\n    type: dataset_updated\n    datasets: [aaaaaaaaaaaaaaaa]\n    quiet_secs: 0\n    start_at: beginning\n    wait_for: any\n    template: { id: no-such-template }\n",
    )
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("u1", A)).await;
    assert!(!poll(&mut w, &state).await);
    let problem = w.standing_problem().expect("the refusal is standing");
    assert!(
        problem.starts_with("the last fire was refused"),
        "{problem}"
    );
    assert_eq!(stored(&state, None).await.generation, 1);
    // Nothing new: the problem stands until a fire goes through.
    assert!(!poll(&mut w, &state).await);
    assert!(w.standing_problem().is_some());
}

#[tokio::test]
async fn an_unreadable_stored_state_starts_over() {
    let _log = logs();
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let state = state_over(memory(), &compiled);
    state
        .history()
        .meta_put(&state_key("roll", None), "this is not a state")
        .await
        .unwrap();
    let mut w = watcher(&compiled);
    assert!(!poll(&mut w, &state).await, "nothing has been updated");
    let st = stored(&state, None).await;
    let params = Params::from_kind(&compiled.triggers[0].spec.kind).unwrap();
    assert_eq!(st.spec, params.fingerprint());
    assert_eq!(st.generation, 0);
    assert!(!st.epoch.is_empty());
}

/// A full queue refuses nothing for good: the fire stays recorded and is
/// retried, so the trigger holds it rather than dropping the update.
#[tokio::test]
async fn a_full_queue_keeps_the_pending_fire() {
    let _log = logs();
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let mut cfg = test_config();
    // The registry holds at least one queue slot (`max_queued.max(1)`), so
    // allow one and take it: the fire then meets a full queue.
    cfg.max_queued_runs = 1;
    let state = ServerState::new(
        &cfg,
        None,
        CancellationToken::new(),
        memory(),
        LogHub::new(),
        None,
        TriggersHandle::from_compiled(&compiled.triggers),
    );
    assert!(
        state.registry().try_reserve(),
        "the only queue slot is taken"
    );
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("u1", A)).await;
    assert!(!poll(&mut w, &state).await, "nothing started");
    let st = stored(&state, None).await;
    let pending = st.pending.expect("the fire is still recorded");
    assert_eq!(pending.attempts, 0, "a full queue is not an attempt");
    assert_eq!(st.generation, 0);
    assert!(w.standing_problem().is_none(), "not a refusal");
    assert!(fired_runs(&state).await.is_empty());
}

/// A trigger whose config file cannot be read when it fires: the submission
/// errors without being a refusal (a retry may read it), which is what counts
/// as an attempt. A draining server is not an error any more (DSTRIG-M2), so
/// these tests no longer use it to make one.
fn with_unreadable_config(mut compiled: CompiledTriggers) -> CompiledTriggers {
    compiled.triggers[0].spec.config = Some(faucet_cli::serve::triggers::spec::PipelineRef::Path(
        "/nonexistent-dir/faucet-trigger.yaml".into(),
    ));
    compiled
}

/// An erroring submission is attempted again, and dropped on the last
/// attempt, naming the error each time.
#[tokio::test]
async fn a_fire_that_keeps_erroring_is_retried_then_dropped() {
    let _log = logs();
    let down = Downstream::new();
    let compiled = with_unreadable_config(compile(&down, &[A], "wait_for: any"));
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("u1", A)).await;
    for attempt in 1..=4u32 {
        let err = w.poll(&state).await.expect_err("the submission errors");
        assert!(err.counted, "the fire path counted it: {err}");
        let st = stored(&state, None).await;
        assert_eq!(st.pending.expect("still pending").attempts, attempt);
        assert_eq!(st.generation, 0);
    }
    let err = w.poll(&state).await.expect_err("the last attempt errors");
    assert!(err.counted);
    let st = stored(&state, None).await;
    assert!(st.pending.is_none(), "dropped after the last attempt");
    assert_eq!((st.generation, st.used[A]), (1, 1));
    assert!(fired_runs(&state).await.is_empty());
}

#[cfg(feature = "tenants")]
async fn register_tenants(state: &ServerState, ids: &[&str]) {
    use faucet_cli::serve::history::tenants::TenantRecord;
    for id in ids {
        state
            .history()
            .tenant_upsert(&TenantRecord {
                id: (*id).into(),
                name: None,
                labels: Default::default(),
                limits: Default::default(),
                notifications: Vec::new(),
                notifications_sealed: None,
                suspended: false,
                created_at: Utc::now(),
                updated_at: Utc::now(),
                created_by: "test".into(),
            })
            .await
            .unwrap();
    }
}

/// With several tenants, a poll after the first complete pass evaluates the
/// tenants something new arrived for, not all of them.
#[cfg(feature = "tenants")]
#[tokio::test]
async fn a_poll_evaluates_the_tenants_with_new_updates() {
    let _log = logs();
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\ntenants: [acme, globex]");
    let state = state_over(memory(), &compiled);
    register_tenants(&state, &["acme", "globex"]).await;
    let mut w = watcher(&compiled);
    assert!(!poll(&mut w, &state).await, "the first pass has nothing");

    let mut acme = update("acme-run", A);
    acme.tenant = Some("acme");
    emit(&*state.history(), acme).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;

    let mut globex = update("globex-run", A);
    globex.tenant = Some("globex");
    emit(&*state.history(), globex).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 2).await;

    let mut tenants: Vec<_> = fired_runs(&state)
        .await
        .into_iter()
        .map(|r| {
            (
                r.tenant.unwrap_or_default(),
                r.labels["trigger_upstream_run"].clone(),
            )
        })
        .collect();
    tenants.sort();
    assert_eq!(
        tenants,
        [
            ("acme".to_string(), "acme-run".to_string()),
            ("globex".to_string(), "globex-run".to_string())
        ]
    );
    assert_eq!(stored(&state, Some("acme")).await.generation, 1);
    assert_eq!(stored(&state, Some("globex")).await.generation, 1);
}

/// A fire refused for good inside a tenant's scope is that tenant's own
/// failure: the trigger moves past it and reports it.
#[cfg(feature = "tenants")]
#[tokio::test]
async fn a_refused_tenant_fire_is_reported_for_the_tenant_and_skipped() {
    let _log = logs();
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(
        "version: 1\ntriggers:\n  - name: roll\n    type: dataset_updated\n    datasets: [aaaaaaaaaaaaaaaa]\n    quiet_secs: 0\n    start_at: beginning\n    wait_for: any\n    tenants: [acme]\n    template: { id: no-such-template }\n",
    )
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = state_over(memory(), &compiled);
    register_tenants(&state, &["acme"]).await;
    let mut w = watcher(&compiled);
    let mut acme = update("acme-run", A);
    acme.tenant = Some("acme");
    emit(&*state.history(), acme).await;
    assert!(!poll(&mut w, &state).await, "nothing started");
    let st = stored(&state, Some("acme")).await;
    assert!(st.pending.is_none());
    assert_eq!((st.generation, st.used[A]), (1, 1));
    let problem = w.standing_problem().expect("the refusal is standing");
    assert!(problem.contains("refused"), "{problem}");
}

/// The server's own watcher fires an update it finds, reports a watched
/// dataset nothing has named as the trigger's standing problem, and stops on
/// shutdown.
#[tokio::test]
async fn the_supervised_watcher_fires_and_reports_an_unseen_dataset() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: any\npoll_interval_secs: 1");
    // Retention longer than the trigger's default join window, or the window
    // itself is the first standing problem (DSTRIG-L7).
    let mut cfg = test_config();
    cfg.retain_terminal_runs = Duration::from_secs(30 * 86_400);
    let state = state_over_config(&cfg, memory(), &compiled);
    emit(&*state.history(), update("u1", A)).await;
    let shutdown = CancellationToken::new();
    let handles =
        faucet_cli::serve::triggers::spawn_watchers(state.clone(), &compiled, shutdown.clone());
    // The watcher, and with the catalog the loop re-check that runs beside it.
    assert_eq!(
        handles.len(),
        1 + usize::from(cfg!(feature = "catalog")),
        "one supervised dataset_updated watcher (+ the loop re-check)"
    );
    wait_terminal(&state, 1).await;
    assert_eq!(
        fired_runs(&state).await[0].labels["trigger_upstream_run"],
        "u1"
    );

    let mut problem = None;
    for _ in 0..200 {
        let health = state.triggers().snapshot();
        if let Some(e) = health[0].last_error.clone()
            && !health[0].healthy
        {
            problem = Some(e);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let problem = problem.expect("the trigger reads unhealthy with its problem");
    assert!(problem.contains("dataset never seen"), "{problem}");
    assert!(problem.contains(B), "{problem}");
    let health = state.triggers().snapshot();
    assert_eq!(health[0].kind, "dataset_updated");
    assert_eq!(
        health[0].dataset.as_ref().unwrap().never_seen,
        [B.to_string()]
    );

    shutdown.cancel();
    for h in handles {
        tokio::time::timeout(Duration::from_secs(30), h)
            .await
            .expect("the watcher stops on shutdown")
            .unwrap();
    }
}

/// A history that implements none of the dataset-event reads answers each
/// through the trait defaults: nothing recorded.
#[tokio::test]
async fn the_default_dataset_event_reads_report_nothing() {
    use faucet_cli::serve::history::{
        Claim, DeleteOutcome, EventScope, HistoryError, ListFilter, ListPage, NewestEvents,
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
    let scope = EventScope {
        server: true,
        tenants: Vec::new(),
    };
    let query = NewestEvents {
        datasets: vec![(A.to_string(), 0)],
        scope: scope.clone(),
        min_records: 1,
        max_quarantined: 0,
        completed_only: true,
        not_before: None,
        oldest_floor: None,
    };
    let h = Bare;
    assert!(
        h.dataset_events_after(&[A.to_string()], &scope, 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(h.dataset_events_newest(&query).await.unwrap().is_empty());
    assert!(h.dataset_events_unused(&query).await.unwrap().is_empty());
    assert_eq!(h.dataset_events_newest_seq().await.unwrap(), 0);
    assert_eq!(h.dataset_events_oldest_seq().await.unwrap(), None);
    assert_eq!(h.mark_run_rolled_back("any").await.unwrap(), 0);
}

// The load-time loop check, over what the catalog recorded the pipelines to
// write.

fn observe(
    pipeline: &str,
    src: &str,
    dst: &str,
) -> faucet_cli::serve::history::catalog::CatalogUpdate {
    use faucet_cli::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};
    CatalogUpdate {
        run_id: format!("{pipeline}-run"),
        pipeline: pipeline.into(),
        row: "default".into(),
        recorded_at: Utc::now(),
        sources: vec![DatasetObservation {
            uri: src.into(),
            kind: "csv".into(),
            role: DatasetRole::Source,
            schema: None,
            records: 1,
        }],
        sink: DatasetObservation {
            uri: dst.into(),
            kind: "jsonl".into(),
            role: DatasetRole::Sink,
            schema: None,
            records: 1,
        },
        column_lineage: None,
    }
}

fn compile_file(yaml: &str) -> CompiledTriggers {
    let file: faucet_cli::serve::triggers::spec::TriggersFile =
        faucet_cli::yaml::from_str(yaml).unwrap();
    CompiledTriggers::compile(file).unwrap()
}

#[tokio::test]
async fn a_trigger_whose_pipeline_writes_what_it_watches_is_refused_at_load() {
    use faucet_cli::serve::triggers::cycles;
    let h = MemoryHistory::new(Duration::from_secs(60));
    h.catalog_record(&observe("looper", "file:///loop/in", "file:///loop/out"))
        .await
        .unwrap();
    let looping = compile_file(
        "version: 1\ntriggers:\n  - name: again\n    type: dataset_updated\n    datasets: ['file:///loop/out']\n    config: { version: 1, name: looper }\n",
    );
    let cycle = cycles::check(&h, &looping)
        .await
        .unwrap()
        .expect("the catalog's evidence names a loop");
    assert!(
        cycles::loop_message(&cycle).contains("form a loop: again -> again"),
        "{cycle:?}"
    );

    // The same trigger over a dataset its pipeline does not write is fine.
    let fine = compile_file(
        "version: 1\ntriggers:\n  - name: again\n    type: dataset_updated\n    datasets: ['file:///elsewhere']\n    config: { version: 1, name: looper }\n",
    );
    assert_eq!(cycles::check(&h, &fine).await.unwrap(), None);
}

#[tokio::test]
async fn a_loop_through_two_triggers_names_both() {
    use faucet_cli::serve::triggers::cycles;
    let h = MemoryHistory::new(Duration::from_secs(60));
    h.catalog_record(&observe("pa", "file:///c/in", "file:///c/y"))
        .await
        .unwrap();
    h.catalog_record(&observe("pb", "file:///c/y", "file:///c/x"))
        .await
        .unwrap();
    let compiled = compile_file(
        "version: 1\ntriggers:\n  - name: a\n    type: dataset_updated\n    datasets: ['file:///c/x']\n    config: { version: 1, name: pa }\n  - name: b\n    type: dataset_updated\n    datasets: ['file:///c/y']\n    config: { version: 1, name: pb }\n",
    );
    let cycle = cycles::check(&h, &compiled)
        .await
        .unwrap()
        .expect("the catalog's evidence names a loop");
    assert!(
        cycles::loop_message(&cycle).contains("a -> b -> a"),
        "{cycle:?}"
    );
}

/// The pipeline's name is read from a config file as well as an inline
/// document; a template target, a disabled trigger and other trigger kinds
/// are not part of the graph.
#[tokio::test]
async fn the_loop_check_reads_a_config_files_pipeline_name() {
    use faucet_cli::serve::triggers::cycles;
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("p.yaml");
    std::fs::write(&cfg, "version: 1\nname: fromfile\n").unwrap();
    let broken = dir.path().join("broken.yaml");
    std::fs::write(&broken, "version: [unclosed\n").unwrap();
    let compiled = compile_file(&format!(
        "version: 1\ntriggers:\n  - name: filed\n    type: dataset_updated\n    datasets: ['file:///f/out']\n    config: {cfg}\n  - name: unreadable\n    type: dataset_updated\n    datasets: ['file:///f/out']\n    config: {broken}\n  - name: absent\n    type: dataset_updated\n    datasets: ['file:///f/out']\n    config: {gone}\n  - name: off\n    type: dataset_updated\n    enabled: false\n    datasets: ['file:///f/out']\n    config: {{ version: 1, name: off }}\n  - name: hook\n    type: webhook\n    config: {{ version: 1, name: hook }}\n",
        cfg = cfg.display(),
        broken = broken.display(),
        gone = dir.path().join("gone.yaml").display(),
    ));
    let nodes = cycles::nodes_of(&compiled);
    let by_name: std::collections::BTreeMap<_, _> =
        nodes.iter().map(|n| (n.name.as_str(), n)).collect();
    assert_eq!(
        by_name.keys().copied().collect::<Vec<_>>(),
        ["absent", "filed", "unreadable"],
        "only enabled dataset triggers are nodes"
    );
    assert_eq!(by_name["filed"].target.as_deref(), Some("fromfile"));
    assert_eq!(by_name["unreadable"].target, None);
    assert_eq!(by_name["absent"].target, None);

    let h = MemoryHistory::new(Duration::from_secs(60));
    h.catalog_record(&observe("fromfile", "file:///f/in", "file:///f/out"))
        .await
        .unwrap();
    let cycle = cycles::check(&h, &compiled)
        .await
        .unwrap()
        .expect("the catalog's evidence names a loop");
    assert!(
        cycles::loop_message(&cycle).contains("filed -> filed"),
        "{cycle:?}"
    );
}

/// Nothing is read from the catalog when no trigger names its pipeline.
#[tokio::test]
async fn the_loop_check_passes_when_no_target_is_known() {
    use faucet_cli::serve::triggers::cycles;
    let h = MemoryHistory::new(Duration::from_secs(60));
    let templated = compile_file(
        "version: 1\ntriggers:\n  - name: t\n    type: dataset_updated\n    datasets: ['file:///t/out']\n    template: { id: some-template }\n",
    );
    cycles::check(&h, &templated).await.unwrap();
    cycles::check(&h, &compile_file("version: 1\ntriggers: []\n"))
        .await
        .unwrap();
}

/// #1190 DSTRIG-M3 / M4: after a fire settles the scope is evaluated again,
/// so the backlog it reports is the remainder, and nothing is left waiting for
/// an unrelated event.
#[tokio::test]
async fn the_backlog_is_recounted_after_a_fire() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: any");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("up-a", A)).await;
    emit(&*state.history(), update("up-b", B)).await;
    assert!(poll(&mut w, &state).await);
    let status = state.triggers().dataset_status("roll").unwrap();
    assert_eq!(status.backlog, 0, "the fired updates are not a backlog");
    // An `any` fire consumes every ready dataset's update: one run, and
    // nothing is left for the next poll to fire without a new event.
    let st = stored(&state, None).await;
    assert_eq!((st.used[A], st.used[B]), (1, 2));
    wait_terminal(&state, 1).await;
    assert!(!poll(&mut w, &state).await);
    assert_eq!(fired_runs(&state).await.len(), 1);
}

/// #1190 DSTRIG-L14 / L15: a reference is looked for on every poll until it
/// is seen, so the problem clears on the poll after the first event.
#[tokio::test]
async fn a_dataset_seen_later_clears_the_problem_on_the_next_poll() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A, B], "wait_for: any");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("u1", A)).await;
    poll(&mut w, &state).await;
    assert_eq!(
        state.triggers().dataset_status("roll").unwrap().never_seen,
        [B.to_string()]
    );
    emit(&*state.history(), update("u2", B)).await;
    poll(&mut w, &state).await;
    assert!(
        state
            .triggers()
            .dataset_status("roll")
            .unwrap()
            .never_seen
            .is_empty(),
        "seen, so not looked for again"
    );
    assert!(w.standing_problem().is_none());
}

/// #1190 DSTRIG-M2: a fire that meets a draining server is kept, never
/// counted toward being dropped.
#[tokio::test]
async fn a_fire_submitted_while_draining_is_kept() {
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "");
    let state = state_over(memory(), &compiled);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("up-a", A)).await;
    state.set_draining();
    for _ in 0..8 {
        assert!(!poll(&mut w, &state).await);
    }
    let st = stored(&state, None).await;
    let pending = st.pending.expect("the fire is still pending");
    assert_eq!(pending.attempts, 0, "a draining server is not an attempt");
    assert!(fired_runs(&state).await.is_empty());
}

fn every_scope() -> faucet_cli::serve::history::EventScope {
    faucet_cli::serve::history::EventScope {
        server: true,
        tenants: Vec::new(),
    }
}

/// #1190 DSTRIG-L5: the events of a run deleted by hand are purged (after the
/// retention window) instead of staying forever.
#[tokio::test]
async fn the_events_of_a_deleted_run_are_purged() {
    let dir = tempfile::tempdir().unwrap();
    let h = sqlite(&dir, "a").await;
    emit(&*h, update("gone", A)).await;
    emit(&*h, update("kept", B)).await;
    h.delete("gone").await.unwrap();
    // Not consumed yet and inside retention: still there for a trigger.
    h.purge_expired(Duration::from_secs(3600)).await.unwrap();
    assert_eq!(
        h.dataset_events_after(&[A.to_string()], &every_scope(), 0, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    // Past retention: the orphan goes, the live run's events stay with it.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    h.purge_expired(Duration::ZERO).await.unwrap();
    assert!(
        h.dataset_events_after(&[A.to_string()], &every_scope(), 0, 10)
            .await
            .unwrap()
            .is_empty(),
        "the deleted run's event is purged"
    );
    assert!(
        h.meta_get("dataset_events_purged_through")
            .await
            .unwrap()
            .is_some(),
        "the purge mark advanced"
    );
}

/// #1190 DSTRIG-L2: rolling back one dataset marks only its events.
#[tokio::test]
async fn a_rollback_marks_only_the_datasets_it_undid() {
    let dir = tempfile::tempdir().unwrap();
    let histories: Vec<Arc<dyn RunHistory>> = vec![memory(), sqlite(&dir, "b").await];
    for h in histories {
        let mut running = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
        running.status = RunStatus::Running;
        h.upsert(&running).await.unwrap();
        let mut done = running.clone();
        done.status = RunStatus::Completed;
        done.finished_at = Some(Utc::now());
        let writes: Vec<DatasetWrite> = [A, B]
            .iter()
            .map(|d| DatasetWrite {
                dataset_id: d.to_string(),
                dataset_uri: format!("file:///{d}"),
                records: 5,
                quarantined: 0,
            })
            .collect();
        assert!(h.finalize_owned_with(&done, &writes).await.unwrap());
        let n = h
            .mark_run_datasets_rolled_back("r", &[A.to_string()])
            .await
            .unwrap();
        assert_eq!(n, 1);
        let rolled = |d: &str| {
            let h = h.clone();
            let d = d.to_string();
            async move {
                h.dataset_events_after(&[d], &every_scope(), 0, 10)
                    .await
                    .unwrap()
                    .iter()
                    .all(|e| e.rolled_back)
            }
        };
        assert!(rolled(A).await && !rolled(B).await);
    }
}

/// #1190 DSTRIG-L19: a run that wrote thousands of distinct datasets finalizes
/// (multi-row inserts) and every event is recorded in order.
#[tokio::test]
async fn a_run_with_thousands_of_datasets_finalizes() {
    let dir = tempfile::tempdir().unwrap();
    let h = sqlite(&dir, "c").await;
    let mut running = RunRecord::queued("big".into(), None, BTreeMap::new(), None, Utc::now());
    running.status = RunStatus::Running;
    h.upsert(&running).await.unwrap();
    let mut done = running.clone();
    done.status = RunStatus::Completed;
    done.finished_at = Some(Utc::now());
    let writes: Vec<DatasetWrite> = (0..1_200)
        .map(|i| DatasetWrite {
            dataset_id: format!("d{i:05}"),
            dataset_uri: format!("file:///d{i}"),
            records: 1,
            quarantined: 0,
        })
        .collect();
    assert!(h.finalize_owned_with(&done, &writes).await.unwrap());
    assert_eq!(h.dataset_events_newest_seq().await.unwrap(), 1_200);
    let ids: Vec<String> = writes.iter().map(|w| w.dataset_id.clone()).collect();
    let events = h
        .dataset_events_after(&ids[..1000], &every_scope(), 0, 2_000)
        .await
        .unwrap();
    assert_eq!(events.len(), 1_000);
}

/// #1190 DSTRIG-L6: deleting a tenant deletes its dataset-trigger state, so a
/// tenant re-created under the same id starts fresh, and never touches the
/// server-scope state of a trigger named like the tenant.
#[cfg(feature = "tenants")]
#[tokio::test]
async fn deleting_a_tenant_deletes_its_dataset_trigger_state() {
    use faucet_cli::serve::history::tenants::TenantRecord;
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\ntenants: [acme]");
    let state = state_over(memory(), &compiled);
    state
        .history()
        .tenant_upsert(&TenantRecord {
            id: "acme".into(),
            name: None,
            labels: Default::default(),
            limits: Default::default(),
            notifications: Vec::new(),
            notifications_sealed: None,
            suspended: false,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            created_by: "test".into(),
        })
        .await
        .unwrap();
    let mut w = watcher(&compiled);
    let mut acme = update("acme-run", A);
    acme.tenant = Some("acme");
    emit(&*state.history(), acme).await;
    assert!(poll(&mut w, &state).await);
    wait_terminal(&state, 1).await;
    let key = state_key("roll", Some("acme"));
    assert!(state.history().meta_get(&key).await.unwrap().is_some());
    // A key of the same family that is another trigger's server-scope state.
    let lookalike = "trigger_dataset:acme";
    state.history().meta_put(lookalike, "{}").await.unwrap();
    let report = faucet_cli::serve::tenants::delete_tenant(&state, "acme")
        .await
        .unwrap();
    assert_eq!(report.trigger_state, 1);
    assert!(state.history().meta_get(&key).await.unwrap().is_none());
    assert!(
        state.history().meta_get(lookalike).await.unwrap().is_some(),
        "a trigger named like the tenant keeps its own state"
    );
}

// ── #1190: attempts and kept drops across replicas, a definition held by a
// live peer, and the first update of a tenant that appeared after a sweep ──

fn clustered_config() -> ServeConfig {
    let mut cfg = test_config();
    cfg.cluster.enabled = true;
    // Retention longer than the default join window: the window is not the
    // standing problem these tests look at (DSTRIG-L7).
    cfg.retain_terminal_runs = Duration::from_secs(30 * 86_400);
    cfg
}

fn state_over_config(
    cfg: &ServeConfig,
    history: Arc<dyn RunHistory>,
    compiled: &CompiledTriggers,
) -> ServerState {
    ServerState::new(
        cfg,
        None,
        CancellationToken::new(),
        history,
        LogHub::new(),
        None,
        TriggersHandle::from_compiled(&compiled.triggers),
    )
}

fn member(id: &str, caps: Option<&[&str]>) -> faucet_cli::serve::history::InstanceRecord {
    faucet_cli::serve::history::InstanceRecord {
        instance_id: id.into(),
        started_at: Utc::now(),
        last_heartbeat: Utc::now(),
        listen: None,
        max_concurrent: 1,
        in_flight: 0,
        state_format: faucet_core::state_version::STATE_FORMAT,
        pools: None,
        capabilities: caps.map(|c| c.iter().map(|s| (*s).to_string()).collect()),
        clock_offset_ms: None,
    }
}

/// DSTRIG-M2: with every member keeping the timestamp, errors count once per
/// poll interval however many polls happen inside it; while a member that
/// does not keep it is live, each poll counts, as before.
#[tokio::test]
async fn errors_count_once_per_interval_while_every_member_keeps_the_timestamp() {
    use faucet_cli::serve::history::{CAP_DATASET_EVENTS, CAP_TRIGGER_STATE_V2, InstanceHeartbeat};
    let _log = logs();
    let down = Downstream::new();
    let compiled = with_unreadable_config(compile(&down, &[A], "wait_for: any"));
    // A shared SQL history: the membership a poll re-reads is the database's,
    // so an older member is one that really heartbeated without the field.
    let dir = tempfile::tempdir().unwrap();
    let mine = sqlite(&dir, "me").await;
    let old = sqlite(&dir, "old").await;
    let beat = |caps: &[&str]| InstanceHeartbeat {
        started_at: Utc::now(),
        listen: None,
        max_concurrent: 1,
        in_flight: 0,
        state_format: faucet_core::state_version::STATE_FORMAT,
        pools: faucet_cli::serve::pools::default_only(),
        capabilities: caps.iter().map(|c| (*c).to_string()).collect(),
        clock_offset_ms: None,
    };
    mine.heartbeat_instance(&beat(&[CAP_TRIGGER_STATE_V2, CAP_DATASET_EVENTS]))
        .await
        .unwrap();
    let state = state_over_config(&clustered_config(), mine.clone(), &compiled);
    let live = |h: &Arc<SqliteHistory>| {
        let h = h.clone();
        async move { h.live_instances(Duration::from_secs(60)).await.unwrap() }
    };
    state.cluster().set_live_members(live(&mine).await);
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("u1", A)).await;
    for _ in 0..4 {
        let _ = w.poll(&state).await;
    }
    let st = stored(&state, None).await;
    let pending = st.pending.expect("still pending");
    assert_eq!(pending.attempts, 1, "four polls inside one interval");
    assert!(pending.last_attempt_at.is_some());

    // A member that predates the field is live: back to one attempt a poll.
    old.heartbeat_instance(&beat(&[])).await.unwrap();
    state.cluster().set_live_members(live(&mine).await);
    let _ = w.poll(&state).await;
    let st = stored(&state, None).await;
    assert_eq!(st.pending.expect("pending").attempts, 2);
}

/// DSTRIG-L13: a fire that is kept (queue full) is counted once cluster-wide,
/// through the stored mark.
#[tokio::test]
async fn a_kept_fire_is_marked_once_in_the_stored_state() {
    use faucet_cli::serve::history::CAP_TRIGGER_STATE_V2;
    let _log = logs();
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any");
    let mut cfg = clustered_config();
    cfg.max_queued_runs = 1;
    let state = state_over_config(&cfg, memory(), &compiled);
    state
        .cluster()
        .set_live_members(vec![member("me", Some(&[CAP_TRIGGER_STATE_V2]))]);
    assert!(state.registry().try_reserve());
    let mut w = watcher(&compiled);
    emit(&*state.history(), update("u1", A)).await;
    for _ in 0..3 {
        assert!(!poll(&mut w, &state).await);
    }
    let st = stored(&state, None).await;
    assert!(st.pending.expect("kept").kept, "marked for the cluster");
    let info = state.triggers().list().remove(0);
    assert_eq!(info.fired_total, 0, "a kept fire has not fired");
}

/// DSTRIG-L10: a state made under another definition by a server that is a
/// live member stays with it; this server skips the trigger and says so, and
/// takes the state over (one reset) once that server is gone.
#[tokio::test]
async fn a_live_peer_with_another_definition_keeps_the_state() {
    use faucet_cli::serve::history::CAP_TRIGGER_STATE_V2;
    let _log = logs();
    let down = Downstream::new();
    let history = memory();
    let theirs = compile(&down, &[A], "wait_for: any");
    let peer = state_over(history.clone(), &theirs);
    peer.set_instance_id("peer");
    let mut w_peer = watcher(&theirs);
    emit(&*history, update("u1", A)).await;
    assert!(poll(&mut w_peer, &peer).await);
    let before = stored(&peer, None).await;
    assert_eq!(before.writer.as_deref(), Some("peer"));

    // This server runs the trigger over other datasets.
    let ours = compile(&down, &[A, B], "wait_for: any");
    let me = state_over_config(&clustered_config(), history.clone(), &ours);
    me.set_instance_id("me");
    me.cluster().set_live_members(vec![member(
        "peer",
        Some(&[
            CAP_TRIGGER_STATE_V2,
            faucet_cli::serve::history::CAP_DATASET_EVENTS,
        ]),
    )]);
    let mut w_me = watcher(&ours);
    w_me.poll(&me).await.unwrap();
    let held = stored(&me, None).await;
    assert_eq!(held.epoch, before.epoch, "not reset while the peer lives");
    assert_eq!(held.spec, before.spec);
    let problem = w_me.standing_problem().expect("a standing problem");
    assert!(problem.contains("another server"), "{problem}");

    // The peer's lease lapses: this server takes the state over, once.
    me.cluster().set_live_members(Vec::new());
    w_me.poll(&me).await.unwrap();
    let taken = stored(&me, None).await;
    assert_ne!(taken.epoch, before.epoch);
    assert_ne!(taken.spec, before.spec);
    assert_eq!(taken.writer.as_deref(), Some("me"));
    // Only the held-by-a-peer problem is gone: B was never seen, which is its
    // own standing problem (DSTRIG-L14).
    assert!(
        w_me.standing_problem()
            .is_none_or(|p| !p.contains("another server")),
        "{:?}",
        w_me.standing_problem()
    );
    w_me.poll(&me).await.unwrap();
    assert_eq!(stored(&me, None).await.epoch, taken.epoch, "one reset only");
}

/// DSTRIG-L11: a tenant that joins the selector after the first complete poll
/// starts where that poll left off, so an update it recorded in between is new.
#[cfg(feature = "tenants")]
#[tokio::test]
async fn a_tenant_added_after_the_first_poll_fires_for_its_first_update() {
    let _log = logs();
    let down = Downstream::new();
    let compiled = compile(&down, &[A], "wait_for: any\nstart_at: now\ntenants: all");
    let state = state_over(memory(), &compiled);
    register_tenants(&state, &["acme"]).await;
    let mut w = watcher(&compiled);
    assert!(!poll(&mut w, &state).await, "the first pass has nothing");

    // globex appears and records its first update before the next poll.
    register_tenants(&state, &["globex"]).await;
    let mut first = update("globex-first", A);
    first.tenant = Some("globex");
    emit(&*state.history(), first).await;
    assert!(poll(&mut w, &state).await, "its first update is new");
    wait_terminal(&state, 1).await;
    let runs = fired_runs(&state).await;
    assert_eq!(runs[0].labels["trigger_upstream_run"], "globex-first");
}

/// PR #1194 review (A-2, DSTRIG-M1): a loop the catalog suggests starts the
/// server with a warning by default and is refused with
/// `--refuse-trigger-loops`.
#[tokio::test]
async fn a_suspected_trigger_loop_is_refused_only_with_the_flag() {
    use faucet_cli::serve::history::catalog::{
        CatalogUpdate, DatasetObservation, DatasetRole, dataset_id,
    };
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("loop.db").display());
    let history = SqliteHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        "loop".into(),
    )
    .await
    .unwrap();
    let observe = |uri: &str, role| DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema: None,
        records: 1,
    };
    // p_a reads x and writes y; p_b reads y and writes x.
    for (pipeline, from, to) in [("p_a", "csv://x", "csv://y"), ("p_b", "csv://y", "csv://x")] {
        history
            .catalog_record(&CatalogUpdate {
                run_id: format!("run-{pipeline}"),
                pipeline: pipeline.into(),
                row: "default".into(),
                recorded_at: chrono::Utc::now(),
                sources: vec![observe(from, DatasetRole::Source)],
                sink: observe(to, DatasetRole::Sink),
                column_lineage: None,
            })
            .await
            .unwrap();
    }
    drop(history);

    let down = Downstream::new();
    let trigger = |name: &str, watches: &str, pipeline: &str| {
        format!(
            "  - name: {name}\n    type: dataset_updated\n    datasets: [{watches}]\n    config: {}\n",
            down.inline(pipeline)
        )
    };
    let triggers = format!(
        "version: 1\ntriggers:\n{}{}",
        trigger("a", &dataset_id("csv://x"), "p_a"),
        trigger("b", &dataset_id("csv://y"), "p_b"),
    );
    let triggers_path = dir.path().join("triggers.yaml");
    std::fs::write(&triggers_path, triggers).unwrap();

    let mut config = test_config();
    config.history = HistoryBackendSpec::Sqlite(url);
    config.triggers_path = Some(triggers_path);
    config.refuse_trigger_loops = true;
    let err = faucet_cli::serve::run_server(config, Default::default())
        .await
        .expect_err("the suspected loop refuses the start");
    assert!(
        err.to_string()
            .contains("dataset_updated triggers form a loop"),
        "{err}"
    );
}
