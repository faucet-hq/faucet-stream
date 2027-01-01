//! Shared `ServerState` builders for the serve unit tests.
//!
//! `ServeConfig` has ~20 fields, so every handler test that needs a `ServerState`
//! used to hand-roll the same struct literal — three copies already, and each new
//! field meant editing all of them. One builder here keeps that cost at one edit.

use crate::serve::cluster::ClusterConfig;
use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
use crate::serve::history::RunHistory;
use crate::serve::history::memory::MemoryHistory;
use crate::serve::state::ServerState;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// A no-auth, in-memory, single-instance `ServeConfig`.
pub fn test_config() -> ServeConfig {
    ServeConfig {
        listen: "127.0.0.1:0".parse().expect("loopback addr"),
        log_format: crate::cli::LogFormat::Text,
        auth: AuthMode::None,
        max_concurrent_runs: 4,
        max_queued_runs: 8,
        max_run_concurrency: 1024,
        run_log_level: None,
        http: Default::default(),
        callback_limits: Default::default(),
        refuse_trigger_loops: false,
        default_config_path: None,
        history: HistoryBackendSpec::Memory,
        cors_origins: vec![],
        body_limit_bytes: 1_048_576,
        shutdown_grace: Duration::from_secs(60),
        shutdown_inline_grace: Duration::from_secs(30),
        retain_terminal_runs: Duration::from_secs(60),
        idempotency_retention: Duration::from_secs(60),
        log_retention: std::time::Duration::from_secs(0),
        log_max_lines_per_run: 100_000,
        log_buffer: Default::default(),
        local_output_retention_days: 7,
        local_output_in_flight_grace: Duration::from_secs(60),
        preview: crate::serve::preview::PreviewConfig::default(),
        lease_ttl: Duration::from_secs(30),
        metrics_idle_timeout: None,
        probe_timeout: Duration::from_secs(10),
        env_file: None,
        no_env_file: true,
        log_level: "warn".into(),
        ui_enabled: true,
        cluster: ClusterConfig::disabled(),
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
        approval_expiry: std::time::Duration::from_secs(86_400),
        vault: None,
        connect_providers_path: None,
        allow_subprocess_connectors: false,
        grafana_url: None,
        references: Default::default(),
    }
}

/// Build a `ServerState` over `config` with a fresh in-memory history backend.
pub fn state_from(config: &ServeConfig) -> ServerState {
    let history = Arc::new(MemoryHistory::new(config.idempotency_retention)) as Arc<dyn RunHistory>;
    ServerState::new(
        config,
        None,
        CancellationToken::new(),
        history,
        crate::serve::logs::LogHub::new(),
        None,
        #[cfg(feature = "triggers")]
        crate::serve::triggers::health::TriggersHandle::empty(),
    )
}

/// A clustered server whose trigger handle is `triggers` (the webhook route
/// looks its trigger up there).
#[cfg(feature = "triggers")]
pub fn clustered_state_with_triggers(
    triggers: crate::serve::triggers::health::TriggersHandle,
) -> ServerState {
    let mut config = test_config();
    config.cluster.enabled = true;
    let history = Arc::new(MemoryHistory::new(config.idempotency_retention)) as Arc<dyn RunHistory>;
    ServerState::new(
        &config,
        None,
        CancellationToken::new(),
        history,
        crate::serve::logs::LogHub::new(),
        None,
        triggers,
    )
}

/// The common case: a single-instance server on an in-memory store.
pub fn test_state() -> ServerState {
    state_from(&test_config())
}

/// A server that believes it is part of a cluster — used to exercise the
/// cluster-only branches (pending runs, cross-instance cancel, the
/// secret-param persistence refusal).
pub fn test_state_clustered() -> ServerState {
    let mut config = test_config();
    config.cluster.enabled = true;
    state_from(&config)
}

type HErr = crate::serve::history::HistoryError;
type PolicyRecord = crate::serve::history::policies::PolicyVersionRecord;

/// An in-memory history that answers "unreachable" while `down` is set:
/// wrapped in a `FallbackHistory` it drives the degraded paths without a
/// database. It implements the run and policy calls the degraded tests make.
pub struct Flaky {
    pub inner: Arc<MemoryHistory>,
    pub down: Arc<std::sync::atomic::AtomicBool>,
    /// While set, only settings writes (`meta_put`) fail; reads still work.
    pub writes_down: Arc<std::sync::atomic::AtomicBool>,
}

impl Flaky {
    fn check(&self) -> Result<(), HErr> {
        if self.down.load(std::sync::atomic::Ordering::Acquire) {
            return Err(HErr::Unreachable("connection refused".into()));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl RunHistory for Flaky {
    async fn claim_idempotency(
        &self,
        key: &str,
        fingerprint: &str,
        run_id: &str,
        window: Duration,
    ) -> Result<crate::serve::history::Claim, HErr> {
        self.check()?;
        self.inner
            .claim_idempotency(key, fingerprint, run_id, window)
            .await
    }
    async fn upsert(&self, rec: &crate::serve::history::RunRecord) -> Result<(), HErr> {
        self.check()?;
        self.inner.upsert(rec).await
    }
    async fn insert_new(&self, rec: &crate::serve::history::RunRecord) -> Result<bool, HErr> {
        self.check()?;
        self.inner.insert_new(rec).await
    }
    async fn get(&self, id: &str) -> Result<Option<crate::serve::history::RunRecord>, HErr> {
        self.check()?;
        self.inner.get(id).await
    }
    async fn list(
        &self,
        filter: &crate::serve::history::ListFilter,
    ) -> Result<crate::serve::history::ListPage, HErr> {
        self.check()?;
        self.inner.list(filter).await
    }
    async fn delete(&self, id: &str) -> Result<crate::serve::history::DeleteOutcome, HErr> {
        self.check()?;
        self.inner.delete(id).await
    }
    async fn purge_expired(&self, retain_for: Duration) -> Result<usize, HErr> {
        self.check()?;
        self.inner.purge_expired(retain_for).await
    }
    async fn recover_orphans(&self) -> Result<usize, HErr> {
        self.check()?;
        self.inner.recover_orphans().await
    }
    fn degraded(&self) -> bool {
        false
    }
    async fn finalize_owned(&self, rec: &crate::serve::history::RunRecord) -> Result<bool, HErr> {
        self.check()?;
        self.inner.finalize_owned(rec).await
    }
    async fn record_audit(&self, e: &crate::serve::history::AuditEntry) -> Result<(), HErr> {
        self.check()?;
        self.inner.record_audit(e).await
    }
    async fn get_audit(&self, id: &str) -> Result<Option<crate::serve::history::AuditEntry>, HErr> {
        self.check()?;
        self.inner.get_audit(id).await
    }
    async fn record_run_logs(
        &self,
        run_id: &str,
        lines: &[crate::serve::history::RunLogLine],
    ) -> Result<(), HErr> {
        self.check()?;
        self.inner.record_run_logs(run_id, lines).await
    }
    async fn list_run_logs(
        &self,
        run_id: &str,
        after_seq: Option<u64>,
        limit: usize,
    ) -> Result<crate::serve::history::RunLogPage, HErr> {
        self.check()?;
        self.inner.list_run_logs(run_id, after_seq, limit).await
    }
    async fn usage_record(&self, r: &crate::usage::UsageRecord) -> Result<(), HErr> {
        self.check()?;
        self.inner.usage_record(r).await
    }
    async fn meta_get(&self, key: &str) -> Result<Option<String>, HErr> {
        self.check()?;
        self.inner.meta_get(key).await
    }
    async fn meta_put(&self, key: &str, value: &str) -> Result<(), HErr> {
        self.check()?;
        if self.writes_down.load(std::sync::atomic::Ordering::Acquire) {
            return Err(HErr::Unreachable("connection refused".into()));
        }
        self.inner.meta_put(key, value).await
    }
    async fn meta_delete(&self, key: &str) -> Result<(), HErr> {
        self.check()?;
        self.inner.meta_delete(key).await
    }
    async fn meta_compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
    ) -> Result<bool, HErr> {
        self.check()?;
        if self.writes_down.load(std::sync::atomic::Ordering::Acquire) {
            return Err(HErr::Unreachable("connection refused".into()));
        }
        self.inner.meta_compare_and_set(key, expected, value).await
    }
    async fn policy_version_insert(&self, record: &PolicyRecord) -> Result<bool, HErr> {
        self.check()?;
        self.inner.policy_version_insert(record).await
    }
    async fn policy_versions(&self, scope: &str, limit: usize) -> Result<Vec<PolicyRecord>, HErr> {
        self.check()?;
        self.inner.policy_versions(scope, limit).await
    }
    async fn policy_version_get(
        &self,
        scope: &str,
        version: u32,
    ) -> Result<Option<PolicyRecord>, HErr> {
        self.check()?;
        self.inner.policy_version_get(scope, version).await
    }
}

/// A server over a [`Flaky`] history behind the degraded fallback; set the
/// returned flag to take the "database" down.
pub fn flaky_state() -> (ServerState, Arc<std::sync::atomic::AtomicBool>) {
    let (state, down, _) = flaky_state_with_flags(false);
    (state, down)
}

/// [`flaky_state`] with the settings-write flag returned too: while it is set
/// `meta_put` and `meta_compare_and_set` fail.
pub fn flaky_state_with_writes() -> (ServerState, Arc<std::sync::atomic::AtomicBool>) {
    let (state, _, writes_down) = flaky_state_with_flags(true);
    (state, writes_down)
}

type Flag = Arc<std::sync::atomic::AtomicBool>;

fn flaky_state_with_flags(clustered: bool) -> (ServerState, Flag, Flag) {
    let mut config = test_config();
    config.cluster.enabled = clustered;
    let down = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writes_down = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flaky = Flaky {
        inner: Arc::new(MemoryHistory::new(config.idempotency_retention)),
        down: down.clone(),
        writes_down: writes_down.clone(),
    };
    // The settings-write variant goes straight to the double: behind the
    // fallback one refused write would trip the whole store to degraded.
    let history = if clustered {
        Arc::new(flaky) as Arc<dyn RunHistory>
    } else {
        Arc::new(crate::serve::history::fallback::FallbackHistory::healthy(
            Box::new(flaky),
            config.idempotency_retention,
            "postgres",
        )) as Arc<dyn RunHistory>
    };
    let state = ServerState::new(
        &config,
        None,
        CancellationToken::new(),
        history,
        crate::serve::logs::LogHub::new(),
        None,
        #[cfg(feature = "triggers")]
        crate::serve::triggers::health::TriggersHandle::empty(),
    );
    (state, down, writes_down)
}

/// The flaky double passes settings writes through while up and refuses
/// them while down.
#[tokio::test]
async fn the_flaky_history_writes_settings_only_while_up() {
    let down = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let h = Flaky {
        inner: Arc::new(MemoryHistory::new(Duration::from_secs(60))),
        down: down.clone(),
        writes_down: Default::default(),
    };
    h.meta_put("k", "1").await.unwrap();
    assert!(h.meta_compare_and_set("k", Some("1"), "2").await.unwrap());
    assert_eq!(h.meta_get("k").await.unwrap().as_deref(), Some("2"));
    down.store(true, std::sync::atomic::Ordering::Release);
    assert!(h.meta_put("k", "3").await.is_err());
    assert!(h.meta_compare_and_set("k", Some("2"), "3").await.is_err());
}
