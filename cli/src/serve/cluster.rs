//! Clustered execution (#197, Mode A): when `--cluster` is set, every instance
//! runs a claim loop that pulls `Pending` runs from the shared SQL history DB,
//! so submissions pull-balance across instances and a crashed instance's runs
//! are re-run by a survivor. Inert unless enabled.

use crate::serve::config::ServeConfig;
use crate::serve::state::ServerState;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Validated cluster settings, derived from `--cluster*` args.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub enabled: bool,
    /// Claim-loop poll interval (also the cross-instance cancel-propagation lag).
    pub poll: Duration,
    /// Max failover re-runs before an orphan is marked Failed (poison).
    pub max_attempts: u32,
    /// The execution pools this replica serves (#957), sorted; `[default]`
    /// without `--pool`. Applies to a non-clustered server too.
    pub pools: Vec<String>,
    /// Fail a pending run whose pool no live member has served this long.
    pub pool_wait_timeout: Option<Duration>,
}

/// Whether a claimed run should be left to a peer: it was admitted under a
/// default config this member does not have, and a live member advertises it
/// (#1168, R300). With no such member the run is not declined, so it can wait
/// out a rollout or fail with its reason.
pub fn defers_to_peer(
    own_digest: Option<&str>,
    run_digest: Option<&str>,
    members: &[crate::serve::history::InstanceRecord],
) -> bool {
    let Some(want) = run_digest else {
        return false;
    };
    own_digest != Some(want) && members.iter().any(|m| m.default_base() == Some(want))
}

impl ClusterConfig {
    /// A disabled cluster (single-instance default).
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            poll: Duration::from_secs(2),
            max_attempts: 3,
            pools: crate::serve::pools::default_only(),
            pool_wait_timeout: None,
        }
    }
}

/// Cheaply-cloneable runtime handle for cluster coordination, held in
/// `ServerState`. Carries the kick signal (so `submit` can wake the local claim
/// loop immediately) and the cached live-member count (so `/readyz` need not hit
/// the DB per probe).
#[derive(Clone)]
pub struct ClusterHandle {
    inner: Arc<ClusterInner>,
}

struct ClusterInner {
    cfg: ClusterConfig,
    listen: String,
    max_concurrent: u32,
    /// How long a member stays live without a heartbeat.
    member_ttl: Duration,
    started_at: chrono::DateTime<chrono::Utc>,
    kick: Notify,
    members: AtomicUsize,
    /// The state format every live member reads (#736).
    state_format: std::sync::atomic::AtomicU32,
    /// The live members last seen by the lease loop, with their pools (#957).
    live: std::sync::RwLock<Vec<crate::serve::history::InstanceRecord>>,
    /// Pools the `faucet_serve_runs_pending` gauge has reported, so a pool
    /// whose last pending run went is reset to 0.
    gauged_pools: std::sync::Mutex<std::collections::BTreeSet<String>>,
    /// When this replica first saw each pool with pending runs and no live
    /// member serving it (`--pool-wait-timeout-secs`).
    unserved_since:
        std::sync::Mutex<std::collections::BTreeMap<String, chrono::DateTime<chrono::Utc>>>,
    /// Whether the last lease renewal reached the run-history backend (#905).
    history_reachable: AtomicBool,
    /// While fenced (leases not renewed), how long a cancelled run may take
    /// to flush, in milliseconds; `0` = not fenced.
    fence_grace_ms: AtomicU64,
}

impl ClusterHandle {
    /// Build from the validated server config (reads `cluster`, `listen`,
    /// `max_concurrent_runs`). Captures the instance start time for membership.
    pub fn from_config(config: &ServeConfig) -> Self {
        Self {
            inner: Arc::new(ClusterInner {
                cfg: config.cluster.clone(),
                listen: config.listen.to_string(),
                max_concurrent: config.max_concurrent_runs as u32,
                member_ttl: crate::serve::server::lease_interval(config.lease_ttl)
                    .saturating_mul(3),
                started_at: chrono::Utc::now(),
                kick: Notify::new(),
                members: AtomicUsize::new(0),
                state_format: std::sync::atomic::AtomicU32::new(
                    faucet_core::state_version::STATE_FORMAT,
                ),
                live: std::sync::RwLock::new(Vec::new()),
                gauged_pools: std::sync::Mutex::new(Default::default()),
                unserved_since: std::sync::Mutex::new(Default::default()),
                history_reachable: AtomicBool::new(true),
                fence_grace_ms: AtomicU64::new(0),
            }),
        }
    }

    pub fn enabled(&self) -> bool {
        self.inner.cfg.enabled
    }
    pub fn poll(&self) -> Duration {
        self.inner.cfg.poll
    }
    pub fn max_attempts(&self) -> u32 {
        self.inner.cfg.max_attempts
    }
    pub fn listen(&self) -> &str {
        &self.inner.listen
    }
    pub fn max_concurrent(&self) -> u32 {
        self.inner.max_concurrent
    }
    pub fn started_at(&self) -> chrono::DateTime<chrono::Utc> {
        self.inner.started_at
    }
    /// How long a member stays live without a heartbeat (three lease beats).
    pub fn member_ttl(&self) -> Duration {
        self.inner.member_ttl
    }
    /// The execution pools this replica serves (#957).
    pub fn pools(&self) -> &[String] {
        &self.inner.cfg.pools
    }
    pub fn pool_wait_timeout(&self) -> Option<Duration> {
        self.inner.cfg.pool_wait_timeout
    }

    /// The live members the lease loop saw last (#957).
    pub fn live_members(&self) -> Vec<crate::serve::history::InstanceRecord> {
        self.inner
            .live
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub fn set_live_members(&self, members: Vec<crate::serve::history::InstanceRecord>) {
        *self.inner.live.write().unwrap_or_else(|e| e.into_inner()) = members;
    }

    /// Record which pools have pending runs and no live member now: a pool
    /// keeps the time it was first seen, and one served again is forgotten. Returns each unserved pool's first-seen time.
    pub fn note_unserved(
        &self,
        unserved: &[String],
        now: chrono::DateTime<chrono::Utc>,
    ) -> std::collections::BTreeMap<String, chrono::DateTime<chrono::Utc>> {
        let mut since = self
            .inner
            .unserved_since
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        since.retain(|p, _| unserved.contains(p));
        for p in unserved {
            since.entry(p.clone()).or_insert(now);
        }
        since.clone()
    }

    /// Set `faucet_serve_runs_pending{pool}` from per-pool counts; a pool
    /// reported before and absent now drops to 0.
    pub fn report_pending(&self, counts: &[(String, usize)]) {
        let mut seen = self
            .inner
            .gauged_pools
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for pool in seen.iter() {
            if !counts.iter().any(|(p, _)| p == pool) {
                crate::serve::metrics::set_runs_pending(pool, 0);
            }
        }
        seen.clear();
        for (pool, n) in counts {
            crate::serve::metrics::set_runs_pending(pool, *n);
            seen.insert(pool.clone());
        }
    }

    /// Wake the local claim loop now (called by `submit` after writing Pending).
    pub fn kick(&self) {
        self.inner.kick.notify_one();
    }
    /// Await the next kick (used by the claim loop).
    pub async fn kicked(&self) {
        self.inner.kick.notified().await;
    }

    /// Cached count of live cluster members (updated by the lease loop).
    pub fn members(&self) -> usize {
        self.inner.members.load(Ordering::Acquire)
    }
    pub fn set_members(&self, n: usize) {
        self.inner.members.store(n, Ordering::Release);
    }

    /// Whether the run-history backend answered the last lease renewal. A
    /// strict backend (cluster mode) never degrades to memory, so this is how
    /// `/readyz` sees it go away (#905).
    pub fn history_reachable(&self) -> bool {
        self.inner.history_reachable.load(Ordering::Acquire)
    }
    /// Enter (`Some(grace)`) or leave (`None`) the fenced state: while
    /// fenced, a cancelled run gets only `grace` to flush, so it stops writing
    /// before its lease expires and a peer may reclaim it.
    pub fn set_fenced(&self, grace: Option<Duration>) {
        let ms = grace.map_or(0, |g| (g.as_millis() as u64).max(1));
        self.inner.fence_grace_ms.store(ms, Ordering::Release);
    }

    /// Whether this instance has fenced itself because it cannot renew its leases.
    pub fn is_fenced(&self) -> bool {
        self.inner.fence_grace_ms.load(Ordering::Acquire) != 0
    }

    /// How long a cancelled run may take to flush: `normal`, or the shorter
    /// fence grace while this instance cannot renew its leases.
    pub fn flush_grace(&self, normal: Duration) -> Duration {
        match self.inner.fence_grace_ms.load(Ordering::Acquire) {
            0 => normal,
            ms => normal.min(Duration::from_millis(ms)),
        }
    }

    pub fn set_history_reachable(&self, reachable: bool) {
        self.inner
            .history_reachable
            .store(reachable, Ordering::Release);
        crate::serve::metrics::set_history_unreachable(!reachable);
    }

    /// The state format every live member reads (#736), refreshed by the
    /// lease loop.
    pub fn state_format(&self) -> u32 {
        self.inner.state_format.load(Ordering::Acquire)
    }
    pub fn set_state_format(&self, format: u32) {
        self.inner.state_format.store(format, Ordering::Release);
    }

    /// Whether runs must store bookmarks bare, because a live member predates
    /// versioned state (#736).
    pub fn legacy_state_writes(&self) -> bool {
        self.enabled() && self.state_format() < faucet_core::state_version::STATE_FORMAT
    }
}

/// Background claim + cancel-propagation loop (cluster mode only). Each wake:
/// 1. fire local cancels for any of this instance's runs flagged remotely;
/// 2. claim up to `available_permits()` Pending runs and dispatch each to the
///    existing execution path.
///
/// Wakes every `poll` interval or immediately on a `kick()` from `submit`.
///
/// Safe to claim exactly `available_permits()`: in cluster mode this loop is the
/// SOLE consumer of the execution semaphore (submit writes Pending + kicks but
/// never spawns locally), so claimed runs queue on the semaphore and drain at
/// `max_concurrent` — never over-running local capacity. Claimed runs flip to
/// `Running` in the shared DB immediately (the lease keeps them owned) even while
/// locally queued on the semaphore.
pub async fn claim_loop(state: ServerState, shutdown: CancellationToken) {
    let handle = state.cluster().clone();
    let mut tick = tokio::time::interval(handle.poll());
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut declined_until: Option<std::time::Instant> = None;
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {}
            _ = handle.kicked() => {}
        }

        // 0. Release claims this instance holds but has no execution for
        //    (a committed claim whose response was lost), before claiming more.
        reconcile_held(&state, false).await;

        // 1. Cross-instance cancel: fire local tokens for flagged runs.
        match state.history().pending_cancellations().await {
            Ok(ids) => {
                for id in ids {
                    state.registry().cancel(&id);
                }
            }
            Err(e) => tracing::warn!(error = %e, "cluster: pending_cancellations failed"),
        }
        // 1b. Mode B (#230 / F10): a Sharded parent flagged for cancel — fire the
        //     local coop tokens of any of this instance's running shards under it
        //     so they stop + flush, instead of running to completion.
        match state.history().pending_shard_cancellations().await {
            Ok(ids) => {
                for id in ids {
                    let fired = state.registry().cancel_run_shards(&id);
                    if fired > 0 {
                        tracing::info!(
                            run_id = %id,
                            shards = fired,
                            "cluster: cancelling local shards of a flagged sharded run"
                        );
                    }
                }
            }
            Err(e) => tracing::warn!(error = %e, "cluster: pending_shard_cancellations failed"),
        }

        // 2. Claim up to our free capacity and dispatch. Whole runs and
        //    shards draw on the same slots, taken before anything is claimed:
        //    a kick that arrives while just-claimed work is still loading
        //    cannot claim past capacity (#789 SERVE-46, #1168 R28).
        let free = state.semaphore().available_permits();
        if free == 0 {
            continue;
        }
        // Just declined a run for a peer: leave it a moment to claim it.
        if declined_until.is_some_and(|t| std::time::Instant::now() < t) {
            continue;
        }
        let Ok(mut slots) = state.semaphore().try_acquire_many_owned(free as u32) else {
            continue;
        };
        match state.history().claim_pending(free, handle.pools()).await {
            Ok(claimed) => {
                if !claimed.is_empty() {
                    crate::serve::metrics::record_runs_claimed(claimed.len());
                    let own = state.default_base_digest();
                    let members = handle.live_members();
                    for rec in claimed {
                        // A run admitted under another default config goes
                        // straight back to pending while a live member that
                        // has it exists, so it does not bounce here.
                        if defers_to_peer(
                            own.as_deref(),
                            rec.default_base_digest.as_deref(),
                            &members,
                        ) && crate::serve::runner::release_for_peer(&state, &rec).await
                        {
                            declined_until =
                                Some(std::time::Instant::now() + Duration::from_secs(2));
                            continue;
                        }
                        match slots.split(1) {
                            Some(slot) => crate::serve::runner::resume_claimed_run_with_permit(
                                state.clone(),
                                rec,
                                slot,
                            ),
                            None => crate::serve::runner::resume_claimed_run(state.clone(), rec),
                        }
                    }
                }
            }
            // A claim the history committed but never answered is found by
            // the next tick's reconcile and released.
            Err(e) => tracing::warn!(error = %e, "cluster: claim_pending failed"),
        }

        // 3. Mode B (#230): claim source shards with the slots left. A
        //    claimed shard holds its slot from the claim until it ends, like
        //    a claimed run, so reloading shards are bounded by capacity.
        let shard_budget = slots.num_permits();
        if shard_budget > 0 {
            match state
                .history()
                .claim_shards(shard_budget, handle.pools())
                .await
            {
                Ok(shards) => {
                    if !shards.is_empty() {
                        crate::serve::metrics::record_shards_claimed(shards.len());
                        for shard in shards {
                            crate::serve::runner::resume_claimed_shard(
                                state.clone(),
                                shard,
                                slots.split(1),
                            );
                        }
                    }
                }
                Err(e) => tracing::warn!(error = %e, "cluster: claim_shards failed"),
            }
        }
        drop(slots);
    }
}

/// Release the claims this instance holds as `running` but runs nothing for
/// (#1168, R24): a claim the history committed but whose answer never reached
/// this process. It cannot have executed (execution starts only from a claim
/// the loop registered), so it goes back to `pending` without an attempt bump.
///
/// A claim is live while its execution is registered or its terminal write is
/// queued. The pass holds [`ServerState::finalize_pass`], so a write taken out
/// of the queue by a retry pass is never mistaken for an orphan: `wait` takes
/// the lock (the shutdown drain), otherwise a held lock skips this tick.
/// Returns how many claims it released.
pub(crate) async fn reconcile_held(state: &ServerState, wait: bool) -> usize {
    use crate::serve::history::Fence;
    let _pass = if wait {
        state.finalize_pass().lock().await
    } else {
        match state.finalize_pass().try_lock() {
            Ok(guard) => guard,
            Err(_) => return 0,
        }
    };
    let history = state.history();
    let held = match history.claims_held().await {
        Ok(held) => held,
        Err(e) => {
            tracing::warn!(error = %e, "cluster: could not list the claims this instance holds");
            return 0;
        }
    };
    if held.is_empty() {
        return 0;
    }
    let mut live: std::collections::HashSet<(String, String)> = state
        .registry()
        .live_claims()
        .into_iter()
        .chain(state.pending_finalize_claims())
        .filter_map(|k| k.claim.map(|c| (k.key, c.as_str().to_string())))
        .collect();
    let mut released = 0usize;
    for claim in held {
        if !live.insert((claim.key.clone(), claim.claim.as_str().to_string())) {
            continue;
        }
        let kind = if claim.key.contains("::") {
            "shard"
        } else {
            "run"
        };
        let outcome = match claim.key.split_once("::") {
            Some((run_id, shard_id)) => {
                history
                    .release_shard(run_id, shard_id, Fence::Claimed(&claim.claim))
                    .await
            }
            None => match history.get_authoritative(&claim.key).await {
                Ok(Some(mut rec)) => {
                    rec.claim = Some(claim.claim.clone());
                    history.release_owned(&rec).await
                }
                Ok(None) => Ok(false),
                Err(e) => Err(e),
            },
        };
        match outcome {
            Ok(true) => {
                released += 1;
                crate::serve::metrics::record_claim_recovered(kind, "released");
                tracing::warn!(
                    key = %claim.key,
                    "cluster: released a claim this instance held but ran nothing for \
                     (its claim response was lost); it is pending again"
                );
            }
            Ok(false) => crate::serve::metrics::record_claim_recovered(kind, "lost"),
            Err(e) => {
                tracing::warn!(key = %claim.key, error = %e, "cluster: could not release a held claim; retrying next tick")
            }
        }
    }
    if released > 0 {
        state.cluster().kick();
    }
    released
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_run_goes_to_the_member_that_has_its_default_config() {
        use crate::serve::history::{InstanceRecord, instance_capabilities_with};
        let now = chrono::Utc::now();
        let member = |id: &str, digest: &str| InstanceRecord {
            instance_id: id.into(),
            started_at: now,
            last_heartbeat: now,
            listen: None,
            max_concurrent: 1,
            in_flight: 0,
            state_format: 1,
            pools: None,
            capabilities: Some(instance_capabilities_with(Some(digest))),
            clock_offset_ms: None,
        };
        let members = [member("a", "old"), member("b", "new")];
        // Member "a" (default config `old`) leaves a `new` run to "b"...
        assert!(super::defers_to_peer(Some("old"), Some("new"), &members));
        // ...and "b" takes it.
        assert!(!super::defers_to_peer(Some("new"), Some("new"), &members));
        // No member has the run's digest: nobody declines, so it waits out the
        // rollout or fails with its reason.
        assert!(!super::defers_to_peer(Some("old"), Some("gone"), &members));
        // A run with no recorded digest runs anywhere.
        assert!(!super::defers_to_peer(Some("old"), None, &members));
    }

    use super::*;

    #[test]
    fn an_older_live_member_turns_on_legacy_state_writes() {
        let state = crate::serve::test_support::test_state_clustered();
        let cluster = state.cluster();
        assert_eq!(
            cluster.state_format(),
            faucet_core::state_version::STATE_FORMAT
        );
        assert!(!cluster.legacy_state_writes());
        cluster.set_state_format(0);
        assert!(cluster.legacy_state_writes());
        let single = crate::serve::test_support::test_state();
        single.cluster().set_state_format(0);
        assert!(
            !single.cluster().legacy_state_writes(),
            "only a cluster mixes versions"
        );
    }

    #[test]
    fn disabled_handle_reports_disabled() {
        let cfg = ClusterConfig::disabled();
        assert!(!cfg.enabled);
        assert_eq!(cfg.max_attempts, 3);
    }

    #[tokio::test]
    async fn kick_wakes_a_waiter() {
        // A kick issued before `kicked()` is awaited is still delivered
        // (Notify::notify_one stores one permit).
        use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            log_format: crate::cli::LogFormat::Text,
            auth: AuthMode::None,
            max_concurrent_runs: 4,
            max_queued_runs: 4,
            max_run_concurrency: 1024,
            run_log_level: None,
            http: Default::default(),
            callback_limits: Default::default(),
            refuse_trigger_loops: false,
            default_config_path: None,
            history: HistoryBackendSpec::Memory,
            cors_origins: vec![],
            body_limit_bytes: 1_048_576,
            shutdown_grace: std::time::Duration::from_secs(60),
            shutdown_inline_grace: std::time::Duration::from_secs(30),
            retain_terminal_runs: std::time::Duration::from_secs(60),
            idempotency_retention: std::time::Duration::from_secs(60),
            log_retention: std::time::Duration::from_secs(0),
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace: Duration::from_secs(60),
            preview: crate::serve::preview::PreviewConfig::default(),
            lease_ttl: std::time::Duration::from_secs(30),
            metrics_idle_timeout: None,
            probe_timeout: std::time::Duration::from_secs(10),
            env_file: None,
            no_env_file: false,
            log_level: "info".into(),
            ui_enabled: true,
            cluster: ClusterConfig {
                pools: vec!["a".into(), "b".into()],
                ..ClusterConfig::disabled()
            },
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
        };
        let h = ClusterHandle::from_config(&cfg);
        h.kick();
        tokio::time::timeout(std::time::Duration::from_secs(1), h.kicked())
            .await
            .expect("kick must wake the waiter");
        h.set_members(2);
        assert_eq!(h.members(), 2);
        assert_eq!(h.pools(), ["a", "b"]);
        assert_eq!(h.member_ttl(), Duration::from_secs(30));
        assert!(h.pool_wait_timeout().is_none());
        assert!(h.live_members().is_empty());
        let m = crate::serve::history::InstanceRecord {
            instance_id: "i".into(),
            started_at: chrono::Utc::now(),
            last_heartbeat: chrono::Utc::now(),
            listen: None,
            max_concurrent: 1,
            in_flight: 0,
            state_format: 0,
            pools: Some(vec!["a".into()]),
            capabilities: None,
            clock_offset_ms: None,
        };
        h.set_live_members(vec![m]);
        assert_eq!(
            h.live_members()[0].pools.as_deref(),
            Some(&["a".to_string()][..])
        );
        let t0 = chrono::Utc::now();
        let first = h.note_unserved(&["x".into()], t0);
        let later = h.note_unserved(&["x".into(), "y".into()], t0 + chrono::Duration::seconds(5));
        assert_eq!(first["x"], t0);
        assert_eq!(later["x"], t0, "a pool keeps its first-seen time");
        assert!(
            h.note_unserved(&[], t0).is_empty(),
            "a served pool is forgotten"
        );
        h.report_pending(&[("a".into(), 2)]);
        h.report_pending(&[]);
        assert!(h.inner.gauged_pools.lock().unwrap().is_empty());
    }
}
