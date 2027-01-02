//! Shared, cheaply-cloneable server state handed to every handler via
//! `axum::extract::State`. Holds auth, the Prometheus render handle, the
//! server-wide shutdown token, the run registry, the execution semaphore, the
//! run-history backend, and the `--default-config` merge base.

use crate::serve::config::{AuthMode, ServeConfig};
use crate::serve::history::RunHistory;
use crate::serve::logs::LogHub;
use crate::serve::registry::Registry;
use metrics_exporter_prometheus::PrometheusHandle;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct ServerState {
    inner: Arc<Inner>,
}

/// The `--default-config` merge base, its digest and when it was loaded:
/// one value, so a reader and a reload can never disagree about which base a
/// digest belongs to (#1190, SERVE-CORE-L22).
struct DefaultBase {
    value: Option<Arc<Value>>,
    digest: Option<String>,
    loaded_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl DefaultBase {
    fn new(value: Option<Value>, digest: Option<String>) -> Self {
        let loaded_at = value.as_ref().map(|_| chrono::Utc::now());
        Self {
            value: value.map(Arc::new),
            digest,
            loaded_at,
        }
    }
}

struct Inner {
    auth: AuthMode,
    prometheus: Option<PrometheusHandle>,
    shutdown: CancellationToken,
    registry: Registry,
    semaphore: Arc<Semaphore>,
    history: Arc<dyn RunHistory>,
    log_hub: LogHub,
    log_export: Arc<crate::serve::log_export::LogExport>,
    /// The `--default-config` merge base, hot-reloadable via `POST /v1/reload`
    /// (#198). An `RwLock` so a reload can swap it while runs read it.
    ///
    /// The merge base, its digest and its load time are one value, swapped
    /// together (#1190, SERVE-CORE-L22): a reader never sees a digest that
    /// describes another base than the one it merged with.
    default_base: RwLock<DefaultBase>,
    /// Path the default-config was loaded from, so a reload can re-read it.
    default_config_path: Option<PathBuf>,
    /// Serializes hot reloads so the last one to start is the last one to land.
    reload_lock: tokio::sync::Mutex<()>,
    idempotency_retention: Duration,
    /// `--max-run-concurrency`: the ceiling on a run's `concurrency`.
    max_run_concurrency: usize,
    /// `--retain-terminal-runs`: how long finished runs (and their dataset
    /// events) are kept.
    retain_terminal_runs: Duration,
    probe_timeout: Duration,
    /// Default retention window (days) for local sink outputs (#587), so the
    /// cleanup handlers and the console can honour and display it.
    local_output_retention_days: u32,
    /// Mid-write guard window for local-output deletion (#587).
    local_output_in_flight_grace: Duration,
    /// Dataset-preview policy for local sink outputs (#586).
    preview: crate::serve::preview::PreviewConfig,
    /// Allowlist of hosts a per-run completion callback may target (#481).
    callback_allow_hosts: Vec<String>,
    /// Whether `--history` names a SQL backend (run records outlive the process).
    persistent_history: bool,
    /// The run-history backend: `memory`, `sqlite` or `postgres` (#1049).
    history_kind: &'static str,
    cluster: crate::serve::cluster::ClusterHandle,
    /// This process's instance id (the one its heartbeat and leases carry),
    /// set once at startup; empty before that and in tests that do not set it.
    instance_id: std::sync::OnceLock<String>,
    #[cfg(feature = "triggers")]
    triggers: crate::serve::triggers::health::TriggersHandle,
    /// The loaded `--templates-sync` file (RFC 0006), when the server was
    /// started with one. Set once after construction; read by the sync/publish
    /// handlers and the console.
    #[cfg(feature = "templates-sync")]
    templates_sync: RwLock<Option<Arc<crate::templates::sync::SyncFile>>>,
    #[cfg(feature = "templates")]
    test_policy: RwLock<Option<crate::template_tests::trust::ServerTestPolicy>>,
    /// The schedules runtime (#1044): the `--schedules` file, the tenant
    /// guardrail and the loop's wake-up signal. Replaced once at startup.
    #[cfg(all(feature = "schedule", feature = "templates"))]
    schedules: RwLock<Arc<crate::serve::schedules::SchedulesRuntime>>,
    /// The feeds runtime (#1034): the `--feeds` file, the stores and the
    /// definitions snapshot. Replaced once at startup.
    #[cfg(feature = "feeds")]
    feeds: RwLock<Arc<crate::serve::feeds::FeedsRuntime>>,
    /// The server-wide data-flow policy (`--policy`, #702), when one was
    /// given, and the content address of its canonical YAML.
    #[cfg(feature = "policy")]
    policy: RwLock<Option<(Arc<faucet_core::PolicySpec>, String)>>,
    /// Where that `--policy` policy was read from (#1043), for the console.
    #[cfg(feature = "policy")]
    policy_file: RwLock<Option<crate::serve::policies::PolicyFile>>,
    /// Where the policy lives (`--policy-store`, #1043).
    #[cfg(feature = "policy")]
    policy_store: crate::serve::config::PolicyStore,
    /// The `--policy` file a server-store server was started with: it only
    /// seeded the store, and is kept to report when it drifts (#1043).
    #[cfg(feature = "policy")]
    policy_seed: RwLock<Option<crate::serve::policies::PolicySeed>>,
    /// The `--policy` file has not seeded the store yet (#1050).
    #[cfg(feature = "policy")]
    policy_seed_pending: std::sync::atomic::AtomicBool,
    /// The tenant runtime (#709): vault key, hosted-OAuth providers,
    /// admission locks. Replaced once at startup.
    #[cfg(feature = "tenants")]
    tenants: RwLock<Arc<crate::serve::tenants::TenantsRuntime>>,
    /// The vault key (`--vault-key`): seals a clustered run's `secret: true`
    /// param values (#956). Set once at startup.
    #[cfg(feature = "encryption")]
    vault: RwLock<Option<Arc<crate::serve::vault::Vault>>>,
    /// Change kinds that need an approved request (`--require-approval`, #703).
    require_approval: Vec<crate::serve::changes::ChangeKind>,
    /// Fallback expiry of a pending change request when the approval policy
    /// sets none (`--approval-expiry-secs`).
    approval_expiry: Duration,
    /// Whether a caller-supplied config may use subprocess connectors
    /// (`--allow-subprocess-connectors`).
    allow_subprocess_connectors: bool,
    /// What a caller-supplied config may reach (#881).
    references: Arc<crate::serve::references::ServeReferencePolicy>,
    /// Grafana base URL the Overview page links to (`--grafana-url`).
    grafana_url: Option<String>,
    /// Set when shutdown begins: new work is refused and `/readyz` is 503.
    draining: std::sync::atomic::AtomicBool,
    /// Failed bearer-token attempts per source address.
    failed_auth: crate::serve::auth::FailedAuth,
    /// Clustered terminal records whose owner-fenced write failed (the
    /// history backend was unreachable), retried by the lease loop so a run
    /// this instance finished never stays `running` in the shared store.
    pending_finalize: std::sync::Mutex<Vec<crate::serve::runner::PendingFinalize>>,
    /// Held for a whole pass over the pending terminal writes: while it is
    /// held a taken write is in neither the registry nor the queue, so the
    /// held-claim reconciler skips its tick (#1168, R24/R29).
    finalize_pass: tokio::sync::Mutex<()>,
    /// Runs whose terminal record was dropped (#1050): their lease is no
    /// longer renewed, so orphan recovery clears them.
    forgotten_runs: std::sync::Mutex<std::collections::BTreeSet<String>>,
    lease_ttl: std::time::Duration,
    /// Short-lived display-read caches (#1190, SERVE-API-M5).
    caches: crate::serve::read_cache::Caches,
}

impl ServerState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: &ServeConfig,
        prometheus: Option<PrometheusHandle>,
        shutdown: CancellationToken,
        history: Arc<dyn RunHistory>,
        log_hub: LogHub,
        default_base: Option<Value>,
        #[cfg(feature = "triggers")] triggers: crate::serve::triggers::health::TriggersHandle,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                auth: config.auth.clone(),
                prometheus,
                shutdown,
                registry: Registry::new(config.max_queued_runs),
                semaphore: Arc::new(Semaphore::new(config.max_concurrent_runs)),
                history,
                log_hub,
                log_export: Arc::new(crate::serve::log_export::LogExport::from_config(config)),
                default_base: RwLock::new(DefaultBase::new(default_base, None)),
                reload_lock: tokio::sync::Mutex::new(()),
                default_config_path: config.default_config_path.clone(),
                idempotency_retention: config.idempotency_retention,
                max_run_concurrency: config.max_run_concurrency,
                retain_terminal_runs: config.retain_terminal_runs,
                probe_timeout: config.probe_timeout,
                local_output_retention_days: config.local_output_retention_days,
                local_output_in_flight_grace: config.local_output_in_flight_grace,
                preview: config.preview,
                callback_allow_hosts: config.callback_allow_hosts.clone(),
                persistent_history: !config.history.is_volatile(),
                history_kind: config.history.kind(),
                cluster: crate::serve::cluster::ClusterHandle::from_config(config),
                instance_id: std::sync::OnceLock::new(),
                #[cfg(feature = "triggers")]
                triggers,
                #[cfg(feature = "templates-sync")]
                templates_sync: RwLock::new(None),
                #[cfg(feature = "templates")]
                test_policy: RwLock::new(None),
                #[cfg(all(feature = "schedule", feature = "templates"))]
                schedules: RwLock::new(Arc::new(crate::serve::schedules::SchedulesRuntime::new(
                    Vec::new(),
                    config.schedules.tenant_min_interval,
                ))),
                #[cfg(feature = "feeds")]
                feeds: RwLock::new(Arc::new(crate::serve::feeds::FeedsRuntime::from_config(
                    config,
                ))),
                #[cfg(feature = "policy")]
                policy: RwLock::new(None),
                #[cfg(feature = "policy")]
                policy_file: RwLock::new(None),
                #[cfg(feature = "policy")]
                policy_store: config.policy_store,
                #[cfg(feature = "policy")]
                policy_seed: RwLock::new(None),
                #[cfg(feature = "policy")]
                policy_seed_pending: std::sync::atomic::AtomicBool::new(false),
                #[cfg(feature = "tenants")]
                tenants: RwLock::new(Arc::new(Default::default())),
                #[cfg(feature = "encryption")]
                vault: RwLock::new(None),
                require_approval: config.require_approval.clone(),
                approval_expiry: config.approval_expiry,
                allow_subprocess_connectors: config.allow_subprocess_connectors,
                references: Arc::new(config.references.clone()),
                grafana_url: config.grafana_url.clone(),
                draining: std::sync::atomic::AtomicBool::new(false),
                failed_auth: Default::default(),
                pending_finalize: std::sync::Mutex::new(Vec::new()),
                finalize_pass: tokio::sync::Mutex::new(()),
                forgotten_runs: Default::default(),
                lease_ttl: config.lease_ttl,
                caches: Default::default(),
            }),
        }
    }

    /// The display-read caches (#1190, SERVE-API-M5). Never back a decision.
    pub fn caches(&self) -> &crate::serve::read_cache::Caches {
        &self.inner.caches
    }

    /// Whether `kind` actions must go through an approved change request
    /// (`--require-approval`, #703).
    pub fn requires_approval(&self, kind: crate::serve::changes::ChangeKind) -> bool {
        self.inner.require_approval.contains(&kind)
    }

    /// The Grafana base URL the Overview page links to (`--grafana-url`).
    pub fn grafana_url(&self) -> Option<&str> {
        self.inner.grafana_url.as_deref()
    }

    /// How a config the request carried is loaded: subprocess connectors only
    /// with `--allow-subprocess-connectors`.
    pub fn caller_origin(&self) -> crate::serve::load::BodyOrigin {
        crate::serve::load::BodyOrigin::Caller {
            allow_subprocess: self.inner.allow_subprocess_connectors,
        }
    }

    /// The server's reference policy (#881).
    pub fn references(&self) -> Arc<crate::serve::references::ServeReferencePolicy> {
        self.inner.references.clone()
    }

    /// The origin of a body: [`Self::caller_origin`] unless the server's
    /// operator wrote it.
    pub fn origin(&self, trusted: bool) -> crate::serve::load::BodyOrigin {
        if trusted {
            crate::serve::load::BodyOrigin::Trusted
        } else {
            self.caller_origin()
        }
    }

    /// The change kinds `--require-approval` names.
    pub fn require_approval(&self) -> &[crate::serve::changes::ChangeKind] {
        &self.inner.require_approval
    }

    /// The approval policy (#703): the `approvals:` block of `--auth-config`,
    /// or the single-principal permissive default for the other auth modes.
    pub fn approvals(&self) -> crate::serve::changes::ApprovalPolicy {
        match &self.inner.auth {
            AuthMode::Rbac(cfg) => cfg.approvals().clone(),
            _ => crate::serve::changes::ApprovalPolicy::permissive(),
        }
    }

    /// How long a pending change request stays approvable.
    pub fn approval_expiry(&self) -> Duration {
        match self.approvals().expire_secs {
            Some(secs) => Duration::from_secs(secs),
            None => self.inner.approval_expiry,
        }
    }

    /// Install the tenant runtime (server startup, #709).
    #[cfg(feature = "tenants")]
    pub fn set_tenants(&self, rt: crate::serve::tenants::TenantsRuntime) {
        *self
            .inner
            .tenants
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Arc::new(rt);
    }

    /// Attach the vault key (server startup, #956).
    #[cfg(feature = "encryption")]
    pub fn set_vault(&self, vault: Option<Arc<crate::serve::vault::Vault>>) {
        self.inner.log_export.set_vault(vault.clone());
        *self.inner.vault.write().unwrap_or_else(|e| e.into_inner()) = vault;
    }

    /// The vault key, when the server was started with one.
    #[cfg(feature = "encryption")]
    pub fn vault(&self) -> Option<Arc<crate::serve::vault::Vault>> {
        self.inner
            .vault
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// An identity of the vault key in force (its address; `0` with no vault
    /// or in a build without `encryption`): it changes when the key is
    /// replaced, so a cache keyed by it is not reused across a rotation.
    pub fn vault_generation(&self) -> usize {
        #[cfg(feature = "encryption")]
        {
            self.vault().map_or(0, |v| Arc::as_ptr(&v) as usize)
        }
        #[cfg(not(feature = "encryption"))]
        {
            0
        }
    }

    /// The tenant runtime.
    #[cfg(feature = "tenants")]
    pub fn tenants(&self) -> Arc<crate::serve::tenants::TenantsRuntime> {
        self.inner
            .tenants
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Attach the server-wide data-flow policy (server startup, #702).
    #[cfg(feature = "policy")]
    pub fn set_policy(&self, policy: Arc<faucet_core::PolicySpec>) {
        let sha = crate::serve::policies::file_sha256(&policy);
        *self.inner.policy.write().unwrap_or_else(|e| e.into_inner()) = Some((policy, sha));
    }

    /// The content address of the server-wide policy (computed once, when
    /// it is set), which a run admitted under the `--policy` file is pinned to.
    #[cfg(feature = "policy")]
    pub fn policy_sha256(&self) -> Option<String> {
        self.inner
            .policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(_, sha)| sha.clone())
    }

    /// The server-wide data-flow policy, if the server was started with one.
    #[cfg(feature = "policy")]
    pub fn policy(&self) -> Option<Arc<faucet_core::PolicySpec>> {
        self.inner
            .policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(p, _)| p.clone())
    }

    /// Record where the `--policy` policy came from (server startup, #1043).
    /// A server with a policy file manages its policy by that file: the
    /// console and API show it read-only.
    #[cfg(feature = "policy")]
    pub fn set_policy_file(&self, file: crate::serve::policies::PolicyFile) {
        *self
            .inner
            .policy_file
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(file);
    }

    /// The `--policy` file, when the server was started with one.
    #[cfg(feature = "policy")]
    pub fn policy_file(&self) -> Option<crate::serve::policies::PolicyFile> {
        self.inner
            .policy_file
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Where the policy lives (`--policy-store`, #1043).
    #[cfg(feature = "policy")]
    pub fn policy_store(&self) -> crate::serve::config::PolicyStore {
        self.inner.policy_store
    }

    /// Keep the `--policy` file a server-store server was started with.
    #[cfg(feature = "policy")]
    pub fn set_policy_seed(&self, seed: crate::serve::policies::PolicySeed) {
        *self
            .inner
            .policy_seed
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(seed);
    }

    /// Whether the `--policy` file still waits to seed the store (#1050).
    #[cfg(feature = "policy")]
    pub fn policy_seed_pending(&self) -> bool {
        self.inner
            .policy_seed_pending
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Mark the seed pending (the history was unreachable) or done.
    #[cfg(feature = "policy")]
    pub fn set_policy_seed_pending(&self, pending: bool) {
        self.inner
            .policy_seed_pending
            .store(pending, std::sync::atomic::Ordering::Release);
        crate::serve::metrics::set_policy_seed_pending(pending);
    }

    /// The `--policy` file that seeded a server-store server, if any.
    #[cfg(feature = "policy")]
    pub fn policy_seed(&self) -> Option<crate::serve::policies::PolicySeed> {
        self.inner
            .policy_seed
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Set the policy template tests run under on this server (#856).
    #[cfg(feature = "templates")]
    pub fn set_test_policy(&self, policy: crate::template_tests::trust::ServerTestPolicy) {
        *self
            .inner
            .test_policy
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(policy);
    }

    /// The policy template tests run under on this server (#856).
    #[cfg(feature = "templates")]
    pub fn test_policy(&self) -> Option<crate::template_tests::trust::ServerTestPolicy> {
        self.inner
            .test_policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Record this process's instance id (server startup; the first call wins).
    pub fn set_instance_id(&self, id: &str) {
        let _ = self.inner.instance_id.set(id.to_string());
    }

    /// This process's instance id; empty when none was set.
    pub fn instance_id(&self) -> &str {
        self.inner.instance_id.get().map_or("", String::as_str)
    }

    /// Attach the loaded template-sync file (server startup).
    #[cfg(feature = "templates-sync")]
    pub fn set_templates_sync(&self, file: Arc<crate::templates::sync::SyncFile>) {
        *self
            .inner
            .templates_sync
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(file);
    }

    /// The template-sync file, if the server was started with one.
    #[cfg(feature = "templates-sync")]
    pub fn templates_sync(&self) -> Option<Arc<crate::templates::sync::SyncFile>> {
        self.inner
            .templates_sync
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn auth_token(&self) -> Option<&str> {
        match &self.inner.auth {
            AuthMode::Token(t) => Some(t),
            AuthMode::Rbac(_) | AuthMode::None => None,
        }
    }

    /// The configured authentication mode (bearer resolution + RBAC).
    pub fn auth_mode(&self) -> &AuthMode {
        &self.inner.auth
    }

    /// Failed bearer-token attempts per source address.
    pub fn failed_auth(&self) -> &crate::serve::auth::FailedAuth {
        &self.inner.failed_auth
    }

    pub fn render_metrics(&self) -> Option<String> {
        self.inner.prometheus.as_ref().map(|h| h.render())
    }

    /// Begin draining: from now on submissions are refused (503 +
    /// `Retry-After`) and `/readyz` reports not ready.
    pub fn set_draining(&self) {
        self.inner
            .draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether the server is shutting down.
    pub fn is_draining(&self) -> bool {
        self.inner
            .draining
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.inner.shutdown.clone()
    }

    pub fn registry(&self) -> &Registry {
        &self.inner.registry
    }

    pub fn semaphore(&self) -> Arc<Semaphore> {
        Arc::clone(&self.inner.semaphore)
    }

    /// Default retention window (days) for local sink outputs (#587). `0` means
    /// the background sweep is disabled.
    pub fn local_output_retention_days(&self) -> u32 {
        self.inner.local_output_retention_days
    }

    /// Window within which a recently-written local output is left alone (#587).
    pub fn local_output_in_flight_grace(&self) -> Duration {
        self.inner.local_output_in_flight_grace
    }

    /// The server's dataset-preview policy (#586): the opt-in gate + row caps.
    pub fn preview(&self) -> &crate::serve::preview::PreviewConfig {
        &self.inner.preview
    }

    pub fn history(&self) -> Arc<dyn RunHistory> {
        Arc::clone(&self.inner.history)
    }

    /// The per-run log buffer registry shared with the tracing [`LogHub`] layer.
    pub fn log_hub(&self) -> &LogHub {
        &self.inner.log_hub
    }

    /// Log shipping (#806): settings, status views, the shipper.
    pub fn log_export(&self) -> &Arc<crate::serve::log_export::LogExport> {
        &self.inner.log_export
    }

    /// A snapshot of the `--default-config` merge base (cloned under the read
    /// lock, so a concurrent hot reload can't tear it).
    pub fn default_base(&self) -> Option<Value> {
        self.inner
            .default_base
            .read()
            .unwrap()
            .value
            .as_deref()
            .cloned()
    }

    /// The merge base and its digest read under one lock: what an admission
    /// records, so the digest always describes the base the run merged with.
    pub fn default_base_snapshot(&self) -> (Option<Arc<Value>>, Option<String>) {
        let g = self.inner.default_base.read().unwrap();
        (g.value.clone(), g.digest.clone())
    }

    /// The digest of the `--default-config` document as composed, before any
    /// `${env:}` / `${secret:}` directive is resolved: what a clustered run
    /// records at admission so a claim on a replica with other defaults fails
    /// (#1168, R300). `None` without a default config.
    pub fn default_base_digest(&self) -> Option<String> {
        self.inner.default_base.read().unwrap().digest.clone()
    }

    /// Set the digest of the default config's unresolved document.
    pub fn set_default_base_digest(&self, digest: Option<String>) {
        self.inner.default_base.write().unwrap().digest = digest;
    }

    /// Hold this guard across a reload (compose, parse, swap) so two reloads
    /// never interleave.
    pub async fn lock_reload(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.inner.reload_lock.lock().await
    }

    /// The run-history backend: `memory`, `sqlite` or `postgres` (#1049).
    pub fn history_kind(&self) -> &'static str {
        self.inner.history_kind
    }

    /// Path the default-config was loaded from (`None` when `--default-config`
    /// was not passed).
    pub fn default_config_path(&self) -> Option<&PathBuf> {
        self.inner.default_config_path.as_ref()
    }

    /// Atomically swap the `--default-config` merge base (hot reload, #198).
    /// The digest is cleared: use [`Self::set_default_base_with_digest`] when
    /// the digest of the same composed text is known.
    pub fn set_default_base(&self, base: Option<Value>) {
        *self.inner.default_base.write().unwrap() = DefaultBase::new(base, None);
    }

    /// Swap the merge base, its digest and its load time as one value.
    pub fn set_default_base_with_digest(&self, base: Option<Value>, digest: Option<String>) {
        *self.inner.default_base.write().unwrap() = DefaultBase::new(base, digest);
    }

    /// When the current `--default-config` merge base was loaded (#998):
    /// at startup or by the last reload; `None` without one.
    pub fn default_loaded_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.inner.default_base.read().unwrap().loaded_at
    }

    /// The most concurrent connections or fetches one run may use.
    pub fn retain_terminal_runs(&self) -> Duration {
        self.inner.retain_terminal_runs
    }

    pub fn max_run_concurrency(&self) -> usize {
        self.inner.max_run_concurrency
    }

    pub fn idempotency_retention(&self) -> Duration {
        self.inner.idempotency_retention
    }

    pub fn probe_timeout(&self) -> Duration {
        self.inner.probe_timeout
    }

    /// Hosts a per-run completion callback may target. Empty = any host except
    /// link-local / cloud-metadata addresses (#481).
    pub fn callback_allow_hosts(&self) -> &[String] {
        &self.inner.callback_allow_hosts
    }

    /// Whether run records are stored in a SQL history backend.
    pub fn persistent_history(&self) -> bool {
        self.inner.persistent_history
    }

    /// Keep a terminal record whose owner-fenced write failed for a retry.
    pub(crate) fn queue_finalize(&self, pending: crate::serve::runner::PendingFinalize) {
        let mut queue = self
            .inner
            .pending_finalize
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.push(pending);
        crate::serve::metrics::set_pending_finalize(queue.len());
    }

    /// The lock a pass over the pending terminal writes holds (#1168).
    pub(crate) fn finalize_pass(&self) -> &tokio::sync::Mutex<()> {
        &self.inner.finalize_pass
    }

    /// The claims the queued terminal writes still hold: a run or shard whose
    /// result waits for the backend is live, not orphaned.
    pub(crate) fn pending_finalize_claims(&self) -> Vec<crate::serve::history::LeaseKey> {
        self.inner
            .pending_finalize
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter_map(|p| p.lease_key())
            .collect()
    }

    /// The run ids of the queued terminal writes.
    pub(crate) fn pending_finalize_ids(&self) -> Vec<String> {
        self.inner
            .pending_finalize
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|p| p.run_id().to_string())
            .collect()
    }

    /// How many terminal writes wait for the backend.
    pub fn pending_finalize_len(&self) -> usize {
        self.inner
            .pending_finalize
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// The configured run-lease TTL.
    pub(crate) fn lease_ttl(&self) -> std::time::Duration {
        self.inner.lease_ttl
    }

    /// Stop renewing a run's lease: its terminal record was dropped (#1050).
    pub(crate) fn forget_run_lease(&self, run_id: &str) {
        self.inner
            .forgotten_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(run_id.to_string());
    }

    /// Runs whose terminal record was dropped.
    pub(crate) fn forgotten_runs(&self) -> Vec<String> {
        self.inner
            .forgotten_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }

    /// A forgotten run that orphan recovery has now cleared.
    pub(crate) fn clear_forgotten_run(&self, run_id: &str) {
        self.inner
            .forgotten_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(run_id);
    }

    /// Take every queued terminal record (the caller re-queues what fails).
    pub(crate) fn take_pending_finalize(&self) -> Vec<crate::serve::runner::PendingFinalize> {
        let taken = std::mem::take(
            &mut *self
                .inner
                .pending_finalize
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        crate::serve::metrics::set_pending_finalize(0);
        taken
    }

    pub fn cluster(&self) -> &crate::serve::cluster::ClusterHandle {
        &self.inner.cluster
    }

    #[cfg(feature = "triggers")]
    pub fn triggers(&self) -> &crate::serve::triggers::health::TriggersHandle {
        &self.inner.triggers
    }

    /// The schedules runtime (#1044).
    #[cfg(all(feature = "schedule", feature = "templates"))]
    pub fn schedules(&self) -> Arc<crate::serve::schedules::SchedulesRuntime> {
        self.inner
            .schedules
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The feeds runtime (#1034).
    #[cfg(feature = "feeds")]
    pub fn feeds(&self) -> Arc<crate::serve::feeds::FeedsRuntime> {
        self.inner
            .feeds
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Install the feeds runtime (the loaded `--feeds` file).
    #[cfg(feature = "feeds")]
    pub fn set_feeds(&self, runtime: crate::serve::feeds::FeedsRuntime) {
        *self
            .inner
            .feeds
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(runtime);
    }

    /// Install the schedules runtime (the loaded `--schedules` file).
    #[cfg(all(feature = "schedule", feature = "templates"))]
    pub fn set_schedules(&self, runtime: crate::serve::schedules::SchedulesRuntime) {
        *self
            .inner
            .schedules
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(runtime);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::config::HistoryBackendSpec;
    use crate::serve::history::memory::MemoryHistory;

    fn cfg(auth: AuthMode) -> ServeConfig {
        ServeConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            log_format: crate::cli::LogFormat::Text,
            auth,
            max_concurrent_runs: 4,
            max_queued_runs: 32,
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
            log_retention: Duration::from_secs(0),
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace: Duration::from_secs(60),
            preview: crate::serve::preview::PreviewConfig::default(),
            lease_ttl: Duration::from_secs(30),
            metrics_idle_timeout: None,
            probe_timeout: Duration::from_secs(10),
            env_file: None,
            no_env_file: false,
            log_level: "info".into(),
            ui_enabled: true,
            cluster: crate::serve::cluster::ClusterConfig::disabled(),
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

    fn state(auth: AuthMode) -> ServerState {
        use crate::serve::logs::LogHub;
        let history = Arc::new(MemoryHistory::new(Duration::from_secs(60))) as Arc<dyn RunHistory>;
        ServerState::new(
            &cfg(auth),
            None,
            CancellationToken::new(),
            history,
            LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        )
    }

    #[test]
    fn auth_token_reflects_mode() {
        assert_eq!(state(AuthMode::Token("x".into())).auth_token(), Some("x"));
        assert_eq!(state(AuthMode::None).auth_token(), None);
    }

    #[test]
    fn render_metrics_none_without_handle() {
        assert!(state(AuthMode::None).render_metrics().is_none());
    }

    #[test]
    fn default_base_swaps_atomically() {
        let s = state(AuthMode::None);
        assert!(s.default_base().is_none());
        assert!(s.default_config_path().is_none());
        s.set_default_base(Some(serde_json::json!({"version": 1})));
        assert_eq!(s.default_base(), Some(serde_json::json!({"version": 1})));
        s.set_default_base(None);
        assert!(s.default_base().is_none());
    }

    /// #1190 SERVE-CORE-L22: the base and its digest are one value; a reader
    /// never sees the digest of another base.
    #[test]
    fn the_default_base_and_its_digest_are_swapped_as_a_pair() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let s = state(AuthMode::None);
        s.set_default_base_with_digest(Some(serde_json::json!({"n": 0})), Some("0".into()));
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (s, stop) = (s.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut i = 1u32;
                while !stop.load(Ordering::Relaxed) {
                    s.set_default_base_with_digest(
                        Some(serde_json::json!({"n": i})),
                        Some(i.to_string()),
                    );
                    i += 1;
                }
            })
        };
        for _ in 0..20_000 {
            let (value, digest) = s.default_base_snapshot();
            let n = value.unwrap()["n"].as_u64().unwrap();
            assert_eq!(digest.unwrap(), n.to_string());
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
        assert!(s.default_loaded_at().is_some());
        s.set_default_base(None);
        assert_eq!(s.default_base_snapshot().1, None);
    }

    // The reload handler is a no-op (200 `reloaded:false`) when the server was
    // started without `--default-config`.
    #[tokio::test]
    async fn reload_handler_noop_without_default_config() {
        let s = state(AuthMode::None);
        let actor = crate::serve::rbac::AuthContext {
            principal: "admin".into(),
            role: crate::serve::rbac::Role::Admin,
            source_ip: None,
            tenant: None,
        };
        let axum::Json(body) = crate::serve::handlers::reload::reload(
            axum::extract::State(s),
            axum::extract::Extension(actor),
        )
        .await
        .expect("reload ok");
        assert_eq!(body["reloaded"], serde_json::json!(false));
    }

    #[test]
    fn registry_starts_empty() {
        let s = state(AuthMode::None);
        assert_eq!(s.registry().queued(), 0);
        assert_eq!(s.registry().in_flight(), 0);
    }

    #[test]
    fn approval_settings_come_from_the_config() {
        let mut cfg = crate::serve::test_support::test_config();
        cfg.require_approval = vec![crate::serve::changes::ChangeKind::Run];
        cfg.approval_expiry = Duration::from_secs(90);
        let st = crate::serve::test_support::state_from(&cfg);
        assert_eq!(
            st.require_approval(),
            &[crate::serve::changes::ChangeKind::Run]
        );
        assert!(st.requires_approval(crate::serve::changes::ChangeKind::Run));
        assert_eq!(st.approval_expiry(), Duration::from_secs(90));
    }
}
