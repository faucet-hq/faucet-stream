//! `DashMap`-backed run history (default backend). Lost on restart; that is the
//! documented memory-backend trade-off. Idempotency claims live in a second map
//! and are pruned both lazily (on re-claim) and by `purge_expired`.

use super::catalog::{
    self, CatalogDataset, CatalogDatasetDetail, CatalogDatasetPage, CatalogLineageEdge,
    CatalogListFilter, CatalogSchemaVersion, CatalogStatsPoint, CatalogUpdate,
};
use super::templates;
use super::tenants;
use super::{
    AuditEntry, AuditFilter, Claim, DeleteOutcome, HistoryError, ListFilter, ListPage,
    RUN_LOG_TRUNCATED_SEQ, RunHistory, RunLogLine, RunLogPage, RunRecord,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

/// Cap on in-memory audit records (oldest dropped past this). The memory backend
/// is ephemeral anyway; this just bounds growth for a long-lived process.
const AUDIT_RING_CAP: usize = 10_000;

struct IdemEntry {
    run_id: String,
    fingerprint: String,
    claimed_at: DateTime<Utc>,
    /// The digest of the request that made the claim (set once its run is
    /// recorded); a takeover builds a new entry, so it never outlives its run.
    digest: Option<String>,
}

/// In-memory Data Movement Catalog state (#279). One `Mutex` guards the whole
/// catalog so a `catalog_record` (a read-modify-write across three maps) is
/// atomic without per-map lock ordering.
#[derive(Default)]
struct CatalogState {
    datasets: std::collections::HashMap<String, CatalogDataset>,
    /// dataset id → timeline, oldest first.
    schema_versions: std::collections::HashMap<String, Vec<CatalogSchemaVersion>>,
    /// dataset id → volume points, oldest first, capped at `STATS_RETAIN`.
    stats: std::collections::HashMap<String, Vec<CatalogStatsPoint>>,
    /// (src id, dst id) → edge.
    edges: std::collections::HashMap<(String, String), CatalogLineageEdge>,
    /// pipeline name → latest config snapshot (#374). Latest-wins.
    config_snapshots: std::collections::HashMap<String, super::catalog::ConfigSnapshot>,
    /// dataset id → column profiles, oldest first, capped at `PROFILE_RETAIN`
    /// (#708).
    profiles: std::collections::HashMap<String, Vec<super::catalog::CatalogProfileRecord>>,
}

/// The in-memory tenant tables (#709).
#[derive(Default)]
struct TenantState {
    tenants: BTreeMap<String, tenants::TenantRecord>,
    connections: BTreeMap<(String, String), tenants::ConnectionRecord>,
    sessions: std::collections::HashMap<String, tenants::ConnectSession>,
    state_refs: BTreeMap<(String, String), tenants::TenantStateRef>,
}

/// Schedules made through the API (#1044), by name.
type ScheduleMap = BTreeMap<String, super::schedules::ScheduleRecord>;
type FeedMap = BTreeMap<String, super::feeds::FeedRecord>;
type FeedTokenMap = BTreeMap<String, super::feeds::FeedTokenRecord>;

/// Run id → (records, bytes) granted against a sharded run's budget.
type RunBudgets = std::collections::HashMap<String, (u64, u64)>;

/// Dataset-update events of the in-memory backend (#1184): one `Mutex` makes
/// numbering and insertion one step, like the SQL counter row.
#[derive(Default)]
struct DatasetEvents {
    seq: i64,
    events: Vec<super::DatasetEvent>,
    /// The highest `seq` a purge removed.
    purged_through: i64,
    /// Per dataset, the positions in `events` of its events, ascending: a
    /// reader walks only the watched datasets' events, not every event
    /// (#1190, DSTRIG-L18). Rebuilt by [`DatasetEvents::reindex`] after any
    /// removal, which moves positions.
    by_dataset: std::collections::HashMap<String, Vec<usize>>,
    /// The (run, dataset) pairs present, for the once-only insert.
    pairs: std::collections::HashSet<(String, String)>,
}

impl DatasetEvents {
    /// The events of `dataset`, oldest first.
    fn of<'a>(&'a self, dataset: &str) -> impl DoubleEndedIterator<Item = &'a super::DatasetEvent> {
        self.by_dataset
            .get(dataset)
            .into_iter()
            .flatten()
            .map(|&i| &self.events[i])
    }

    /// Rebuild the indexes after events were removed.
    fn reindex(&mut self) {
        self.by_dataset.clear();
        self.pairs.clear();
        for (i, e) in self.events.iter().enumerate() {
            self.by_dataset
                .entry(e.dataset_id.clone())
                .or_default()
                .push(i);
            self.pairs.insert((e.run_id.clone(), e.dataset_id.clone()));
        }
    }
}

pub struct MemoryHistory {
    runs: DashMap<String, RunRecord>,
    /// Dataset-update events (#1184).
    dataset_events: Mutex<DatasetEvents>,
    idem: DashMap<String, IdemEntry>,
    /// Bounded, newest-at-back ring of audit records (RBAC, #205).
    audit: Mutex<VecDeque<AuditEntry>>,
    /// Data Movement Catalog (#279). Ephemeral like everything else here.
    catalog: Mutex<CatalogState>,
    /// Pipeline-template registry (#444): id → version → record. One `Mutex`
    /// keeps version assignment atomic (read-max-then-insert).
    templates: Mutex<std::collections::HashMap<String, BTreeMap<u32, templates::TemplateRecord>>>,
    /// The highest version ever assigned per template id, kept past deletes
    /// so a number is never handed out twice.
    template_hwm: Mutex<std::collections::HashMap<String, u32>>,
    /// Named channel pointers (#444): template id → tag → version. Guarded by
    /// the same lock as `templates` would be if it mattered; a separate `Mutex` is
    /// fine because a tag is only ever written after its version exists.
    template_tags: Mutex<std::collections::HashMap<String, BTreeMap<String, u32>>>,
    /// Append-only launch log per template, newest first. Source of truth for
    /// `stable` / `previous` and for the derived template status.
    template_launches: Mutex<std::collections::HashMap<String, Vec<templates::LaunchRecord>>>,
    /// Deprecation markers — the only *stored* part of the lifecycle status.
    template_deprecations: Mutex<std::collections::HashMap<String, templates::DeprecationRecord>>,
    /// Per-version deprecation markers (#697): `{id: {version: record}}`.
    template_version_deprecations:
        Mutex<std::collections::HashMap<String, BTreeMap<u32, templates::DeprecationRecord>>>,
    /// Test-bundle runs per template (#856), newest first.
    template_tests: Mutex<std::collections::HashMap<String, Vec<templates::TemplateTestResult>>>,
    /// The evidence each channel pointer moved on: id → tag → (version, result id).
    template_tag_evidence: Mutex<std::collections::HashMap<String, TagEvidence>>,
    /// Server-wide settings (#856).
    meta: Mutex<std::collections::HashMap<String, String>>,
    /// Persistent run logs (#529): run_id → lines (append order == seq order).
    run_logs: Mutex<std::collections::HashMap<String, Vec<RunLogLine>>>,
    /// Log delivery rows (#806): run_id → watermark + export status.
    log_ship: Mutex<std::collections::HashMap<String, super::LogShipRow>>,
    /// This process's persisted-line watermark per run (#862 M-099).
    log_writers: Mutex<LogWriters>,
    /// Local sink output ledger (#587): output id → row. The provenance the
    /// retention GC deletes from; ephemeral like everything else here, so a
    /// restart simply forgets (and therefore never collects) earlier files.
    local_outputs: Mutex<BTreeMap<String, crate::local_outputs::LocalOutputRecord>>,
    /// Usage records (#704), append order. Capped at [`USAGE_MEMORY_CAP`] so an
    /// in-memory server cannot grow without bound; the SQL backends keep
    /// everything.
    usage: Mutex<VecDeque<crate::usage::UsageRecord>>,
    /// Change requests (#703) by id.
    changes: Mutex<BTreeMap<String, crate::serve::changes::ChangeRequest>>,
    /// Tenants, connections, connect sessions and the state ledger (#709).
    tenants: Mutex<TenantState>,
    /// Schedules made through the API (#1044), by name.
    schedules: Mutex<ScheduleMap>,
    feeds: Mutex<FeedMap>,
    feed_tokens: Mutex<FeedTokenMap>,
    /// queue_depth trigger edges: trigger → (last ordinal, armed).
    trigger_edges: Mutex<std::collections::HashMap<String, (u64, bool)>>,
    /// The latest confirmed crossing of each queue-depth trigger (#1168).
    trigger_confirmed: Mutex<std::collections::HashMap<String, u64>>,
    /// Sealed secret params of clustered runs (#956): run id → sealed text.
    run_secrets: Mutex<RunSecrets>,
    /// Data-flow policy versions (#1043): scope → version → record.
    policy_versions: Mutex<PolicyVersions>,
    /// Run budget ledgers of sharded runs: run id → granted (records, bytes).
    run_budgets: Mutex<RunBudgets>,
    /// Template versions the server's own files pin.
    file_pins: std::sync::RwLock<Vec<templates::Pin>>,
    /// Retention window for idempotency claims (separate from run retention).
    idem_retention: Duration,
}

/// Scope → version → stored policy version (#1043).
type PolicyVersions =
    std::collections::HashMap<String, BTreeMap<u32, super::policies::PolicyVersionRecord>>;

/// Run id → (sealed secret params, when they were stored).
type RunSecrets = std::collections::HashMap<String, (String, DateTime<Utc>)>;

/// Run id → (persisted watermark, when it was last advanced).
type LogWriters = std::collections::HashMap<String, (u64, DateTime<Utc>)>;

/// The delivery-lease owner of the single-process memory backend.
const MEMORY_OWNER: &str = "memory";

impl MemoryHistory {
    /// Delete one version (`Some`) or every version (`None`) of a template.
    /// With `keep_labelled`, a version a channel, the launched version or the
    /// rollback target names is kept (`None` returned), decided under the same
    /// locks as the delete so a promotion cannot land in between (#1168 R234).
    fn delete_template(
        &self,
        id: &str,
        version: Option<u32>,
        keep_labelled: bool,
    ) -> Result<Option<usize>, HistoryError> {
        let mut store = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        let mut tags = self
            .template_tags
            .lock()
            .map_err(|_| HistoryError::Backend("template tag lock poisoned".into()))?;
        let mut launches = self
            .template_launches
            .lock()
            .map_err(|_| HistoryError::Backend("template launch lock poisoned".into()))?;
        if keep_labelled && let Some(v) = version {
            let labelled = tags
                .get(id)
                .is_some_and(|t| t.values().any(|pointed| *pointed == v));
            let released = launches.get(id).is_some_and(|log| {
                templates::stable_version(log) == Some(v)
                    || templates::previous_version(log) == Some(v)
            });
            if labelled || released {
                return Ok(None);
            }
        }
        let mut retired = self.template_version_deprecations.lock().map_err(|_| {
            HistoryError::Backend("template version deprecation lock poisoned".into())
        })?;
        let mut tests = self
            .template_tests
            .lock()
            .map_err(|_| HistoryError::Backend("template test lock poisoned".into()))?;
        match version {
            Some(v) => {
                if let Some(r) = tests.get_mut(id) {
                    r.retain(|t| t.version != v);
                }
            }
            None => {
                tests.remove(id);
            }
        }
        let mut proofs = self
            .template_tag_evidence
            .lock()
            .map_err(|_| HistoryError::Backend("template evidence lock poisoned".into()))?;
        match version {
            None => {
                tags.remove(id);
                launches.remove(id);
                retired.remove(id);
                proofs.remove(id);
                self.template_deprecations
                    .lock()
                    .map_err(|_| {
                        HistoryError::Backend("template deprecation lock poisoned".into())
                    })?
                    .remove(id);
                Ok(Some(store.remove(id).map(|v| v.len()).unwrap_or(0)))
            }
            Some(v) => {
                let Some(versions) = store.get_mut(id) else {
                    return Ok(Some(0));
                };
                let removed = versions.remove(&v).is_some() as usize;
                if let Some(r) = retired.get_mut(id) {
                    r.remove(&v);
                    if r.is_empty() {
                        retired.remove(id);
                    }
                }
                if versions.is_empty() {
                    // The last version: cascade exactly as a whole-template delete.
                    store.remove(id);
                    tags.remove(id);
                    launches.remove(id);
                    proofs.remove(id);
                    tests.remove(id);
                    self.template_deprecations
                        .lock()
                        .map_err(|_| {
                            HistoryError::Backend("template deprecation lock poisoned".into())
                        })?
                        .remove(id);
                } else {
                    if let Some(p) = proofs.get_mut(id) {
                        p.retain(|_, (pointed, _)| *pointed != v);
                        if p.is_empty() {
                            proofs.remove(id);
                        }
                    }
                    if let Some(t) = tags.get_mut(id) {
                        // A channel must never dangle at a deleted version.
                        t.retain(|_, pointed| *pointed != v);
                        if t.is_empty() {
                            tags.remove(id);
                        }
                    }
                    // Likewise the launch log: a `stable` / `previous` pointer must
                    // never resolve to a version that no longer exists.
                    if let Some(log) = launches.get_mut(id) {
                        log.retain(|l| l.version != v);
                        if log.is_empty() {
                            launches.remove(id);
                        }
                    }
                }
                Ok(Some(removed))
            }
        }
    }

    fn log_ship_guard(
        &self,
    ) -> Result<
        std::sync::MutexGuard<'_, std::collections::HashMap<String, super::LogShipRow>>,
        HistoryError,
    > {
        self.log_ship
            .lock()
            .map_err(|_| HistoryError::Backend("log_ship lock poisoned".into()))
    }

    fn writers(&self) -> Result<std::sync::MutexGuard<'_, LogWriters>, HistoryError> {
        self.log_writers
            .lock()
            .map_err(|_| HistoryError::Backend("log_writers lock poisoned".into()))
    }

    fn mark_writer(&self, run_id: &str, through: u64) -> Result<(), HistoryError> {
        let mut w = self.writers()?;
        let now = Utc::now();
        let e = w.entry(run_id.to_string()).or_insert((through, now));
        *e = (e.0.max(through), now);
        Ok(())
    }

    fn budgets(&self) -> Result<std::sync::MutexGuard<'_, RunBudgets>, HistoryError> {
        self.run_budgets
            .lock()
            .map_err(|_| HistoryError::Backend("run budgets lock poisoned".into()))
    }

    fn secrets(&self) -> Result<std::sync::MutexGuard<'_, RunSecrets>, HistoryError> {
        self.run_secrets
            .lock()
            .map_err(|_| HistoryError::Backend("run secrets lock poisoned".into()))
    }

    fn policies(&self) -> Result<std::sync::MutexGuard<'_, PolicyVersions>, HistoryError> {
        self.policy_versions
            .lock()
            .map_err(|_| HistoryError::Backend("policy versions lock poisoned".into()))
    }

    fn tenant_state(&self) -> Result<std::sync::MutexGuard<'_, TenantState>, HistoryError> {
        self.tenants
            .lock()
            .map_err(|_| HistoryError::Backend("tenants lock poisoned".into()))
    }

    fn feed_map(&self) -> Result<std::sync::MutexGuard<'_, FeedMap>, HistoryError> {
        self.feeds
            .lock()
            .map_err(|_| HistoryError::Backend("feeds lock poisoned".into()))
    }

    fn feed_token_map(&self) -> Result<std::sync::MutexGuard<'_, FeedTokenMap>, HistoryError> {
        self.feed_tokens
            .lock()
            .map_err(|_| HistoryError::Backend("feed tokens lock poisoned".into()))
    }

    fn schedule_map(&self) -> Result<std::sync::MutexGuard<'_, ScheduleMap>, HistoryError> {
        self.schedules
            .lock()
            .map_err(|_| HistoryError::Backend("schedules lock poisoned".into()))
    }

    /// The event store, locked.
    fn events(&self) -> Result<std::sync::MutexGuard<'_, DatasetEvents>, HistoryError> {
        self.dataset_events
            .lock()
            .map_err(|_| HistoryError::Backend("dataset event lock poisoned".into()))
    }

    /// Record `writes` as `rec`'s events: numbered and inserted under one
    /// lock; a repeated (run, dataset) is ignored, as in the SQL table.
    fn record_events(
        &self,
        rec: &RunRecord,
        writes: &[super::DatasetWrite],
    ) -> Result<(), HistoryError> {
        let mut st = self.events()?;
        let depth = super::chain_depth(&rec.labels, &rec.upstream_runs);
        for w in writes {
            if !st.pairs.insert((rec.run_id.clone(), w.dataset_id.clone())) {
                continue;
            }
            st.seq += 1;
            let seq = st.seq;
            let at = st.events.len();
            st.by_dataset
                .entry(w.dataset_id.clone())
                .or_default()
                .push(at);
            st.events.push(super::DatasetEvent {
                seq,
                run_id: rec.run_id.clone(),
                tenant: rec.tenant.clone(),
                dataset_id: w.dataset_id.clone(),
                dataset_uri: w.dataset_uri.clone(),
                records: w.records,
                quarantined: w.quarantined,
                run_status: rec.status,
                finished_at: Utc::now(),
                depth,
                rolled_back: false,
            });
        }
        if !writes.is_empty() {
            crate::serve::metrics::record_dataset_events(writes.len() as u64);
        }
        Ok(())
    }

    pub fn new(idem_retention: Duration) -> Self {
        Self {
            runs: DashMap::new(),
            dataset_events: Mutex::new(DatasetEvents::default()),
            idem: DashMap::new(),
            audit: Mutex::new(VecDeque::new()),
            catalog: Mutex::new(CatalogState::default()),
            templates: Mutex::new(std::collections::HashMap::new()),
            template_hwm: Mutex::new(std::collections::HashMap::new()),
            template_tags: Mutex::new(std::collections::HashMap::new()),
            template_launches: Mutex::new(std::collections::HashMap::new()),
            template_deprecations: Mutex::new(std::collections::HashMap::new()),
            template_version_deprecations: Mutex::new(std::collections::HashMap::new()),
            template_tests: Mutex::new(std::collections::HashMap::new()),
            template_tag_evidence: Mutex::new(std::collections::HashMap::new()),
            meta: Mutex::new(std::collections::HashMap::new()),
            run_logs: Mutex::new(std::collections::HashMap::new()),
            log_ship: Mutex::new(std::collections::HashMap::new()),
            log_writers: Mutex::new(std::collections::HashMap::new()),
            local_outputs: Mutex::new(BTreeMap::new()),
            usage: Mutex::new(VecDeque::new()),
            changes: Mutex::new(BTreeMap::new()),
            tenants: Mutex::new(TenantState::default()),
            schedules: Mutex::new(BTreeMap::new()),
            feeds: Mutex::new(BTreeMap::new()),
            feed_tokens: Mutex::new(BTreeMap::new()),
            trigger_edges: Mutex::new(std::collections::HashMap::new()),
            trigger_confirmed: Mutex::new(std::collections::HashMap::new()),
            run_secrets: Mutex::new(std::collections::HashMap::new()),
            policy_versions: Mutex::new(std::collections::HashMap::new()),
            run_budgets: Mutex::new(std::collections::HashMap::new()),
            file_pins: std::sync::RwLock::new(Vec::new()),
            idem_retention,
        }
    }
}

/// Most usage records the in-memory backend keeps (newest win).
pub const USAGE_MEMORY_CAP: usize = 10_000;

/// Whether an event belongs to the runs `scope` names.
fn in_scope(scope: &super::EventScope, e: &super::DatasetEvent) -> bool {
    match &e.tenant {
        None => scope.server,
        Some(t) => scope.tenants.iter().any(|s| s == t),
    }
}

/// True when `claimed_at` is older than `window` relative to `now`. A claim
/// timestamped in the future (clock skew) is treated as *not* expired.
fn is_expired(claimed_at: DateTime<Utc>, now: DateTime<Utc>, window: Duration) -> bool {
    now.signed_duration_since(claimed_at)
        .to_std()
        .map(|age| age >= window)
        .unwrap_or(false)
}

#[async_trait]
impl RunHistory for MemoryHistory {
    async fn claim_idempotency(
        &self,
        key: &str,
        fingerprint: &str,
        run_id: &str,
        window: Duration,
    ) -> Result<Claim, HistoryError> {
        use dashmap::mapref::entry::Entry;
        let now = Utc::now();
        // Holding the entry locks the shard, so claim is atomic under contention.
        match self.idem.entry(key.to_string()) {
            Entry::Occupied(mut e) => {
                let expired = is_expired(e.get().claimed_at, now, window);
                if expired {
                    e.insert(IdemEntry {
                        run_id: run_id.to_string(),
                        fingerprint: fingerprint.to_string(),
                        claimed_at: now,
                        digest: None,
                    });
                    Ok(Claim::Fresh)
                } else if e.get().fingerprint == fingerprint {
                    Ok(Claim::Replay(e.get().run_id.clone()))
                } else {
                    Ok(Claim::Conflict)
                }
            }
            Entry::Vacant(v) => {
                v.insert(IdemEntry {
                    run_id: run_id.to_string(),
                    fingerprint: fingerprint.to_string(),
                    claimed_at: now,
                    digest: None,
                });
                Ok(Claim::Fresh)
            }
        }
    }

    async fn idempotency_set_digest(
        &self,
        key: &str,
        run_id: &str,
        digest: &str,
    ) -> Result<(), HistoryError> {
        if let Some(mut e) = self.idem.get_mut(key)
            && e.run_id == run_id
        {
            e.digest = Some(digest.to_string());
        }
        Ok(())
    }

    async fn idempotency_by_digest(
        &self,
        key: &str,
        digest: &str,
        window: Duration,
    ) -> Result<Option<String>, HistoryError> {
        Ok(self.idem.get(key).and_then(|e| {
            (!is_expired(e.claimed_at, Utc::now(), window) && e.digest.as_deref() == Some(digest))
                .then(|| e.run_id.clone())
        }))
    }

    fn set_file_pins(&self, pins: Vec<templates::Pin>) {
        if let Ok(mut p) = self.file_pins.write() {
            *p = pins;
        }
    }

    fn file_pins(&self) -> Vec<templates::Pin> {
        self.file_pins.read().map(|p| p.clone()).unwrap_or_default()
    }

    async fn upsert(&self, rec: &RunRecord) -> Result<(), HistoryError> {
        self.runs.insert(rec.run_id.clone(), rec.clone());
        Ok(())
    }

    async fn finalize_owned(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        let datasets = super::dataset_writes_of(&rec.invocations);
        self.finalize_owned_with(rec, &datasets).await
    }

    async fn finalize_owned_with(
        &self,
        rec: &RunRecord,
        datasets: &[super::DatasetWrite],
    ) -> Result<bool, HistoryError> {
        self.runs.insert(rec.run_id.clone(), rec.clone());
        self.record_events(rec, datasets)?;
        Ok(true)
    }

    async fn dataset_events_after(
        &self,
        datasets: &[String],
        scope: &super::EventScope,
        after: i64,
        limit: usize,
    ) -> Result<Vec<super::DatasetEvent>, HistoryError> {
        let st = self.events()?;
        let mut seen: Vec<&str> = Vec::new();
        let mut out: Vec<super::DatasetEvent> = Vec::new();
        for d in datasets {
            if seen.contains(&d.as_str()) {
                continue;
            }
            seen.push(d);
            // Each dataset's events are ascending: at most `limit` of each
            // can be among the `limit` oldest of all.
            out.extend(
                st.of(d)
                    .filter(|e| e.seq > after && in_scope(scope, e))
                    .take(limit)
                    .cloned(),
            );
        }
        out.sort_by_key(|e| e.seq);
        out.truncate(limit);
        Ok(out)
    }

    async fn dataset_events_newest(
        &self,
        query: &super::NewestEvents,
    ) -> Result<Vec<super::DatasetEvent>, HistoryError> {
        let st = self.events()?;
        let mut out = Vec::new();
        for (dataset, used) in &query.datasets {
            if let Some(e) = st.of(dataset).rev().find(|e| {
                e.seq > *used
                    && !e.rolled_back
                    && e.records >= query.min_records
                    && e.quarantined <= query.max_quarantined
                    && (!query.completed_only || e.run_status == super::RunStatus::Completed)
                    && query.not_before.is_none_or(|nb| e.finished_at >= nb)
                    && in_scope(&query.scope, e)
            }) {
                out.push(e.clone());
            }
        }
        Ok(out)
    }

    async fn dataset_events_unused(
        &self,
        query: &super::NewestEvents,
    ) -> Result<Vec<super::UnusedEvents>, HistoryError> {
        let st = self.events()?;
        let mut out = Vec::new();
        for (dataset, used) in &query.datasets {
            let waiting: Vec<&super::DatasetEvent> = st
                .of(dataset)
                .filter(|e| {
                    e.seq > *used
                        && !e.rolled_back
                        && e.records >= query.min_records
                        && e.quarantined <= query.max_quarantined
                        && (!query.completed_only || e.run_status == super::RunStatus::Completed)
                        && query.not_before.is_none_or(|nb| e.finished_at >= nb)
                        && in_scope(&query.scope, e)
                })
                .collect();
            let oldest = waiting
                .iter()
                .find(|e| query.oldest_floor.is_none_or(|f| e.finished_at >= f))
                .or(waiting.last());
            if let (Some(newest), Some(oldest)) = (waiting.last(), oldest) {
                out.push(super::UnusedEvents {
                    newest: (*newest).clone(),
                    oldest_at: oldest.finished_at,
                    waiting: waiting.len().min(1000) as u64,
                });
            }
        }
        Ok(out)
    }

    async fn dataset_events_newest_seq(&self) -> Result<i64, HistoryError> {
        Ok(self.events()?.seq)
    }

    async fn dataset_events_oldest_seq(&self) -> Result<Option<i64>, HistoryError> {
        Ok(self.events()?.events.first().map(|e| e.seq))
    }

    async fn mark_run_rolled_back(&self, run_id: &str) -> Result<usize, HistoryError> {
        let mut st = self.events()?;
        let mut n = 0;
        for e in st.events.iter_mut().filter(|e| e.run_id == run_id) {
            e.rolled_back = true;
            n += 1;
        }
        Ok(n)
    }

    async fn mark_run_datasets_rolled_back(
        &self,
        run_id: &str,
        dataset_ids: &[String],
    ) -> Result<usize, HistoryError> {
        let mut st = self.events()?;
        let mut n = 0;
        for e in st
            .events
            .iter_mut()
            .filter(|e| e.run_id == run_id && dataset_ids.contains(&e.dataset_id))
        {
            e.rolled_back = true;
            n += 1;
        }
        Ok(n)
    }

    async fn insert_new(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        match self.runs.entry(rec.run_id.clone()) {
            dashmap::mapref::entry::Entry::Occupied(_) => Ok(false),
            dashmap::mapref::entry::Entry::Vacant(v) => {
                v.insert(rec.clone());
                Ok(true)
            }
        }
    }

    async fn get(&self, id: &str) -> Result<Option<RunRecord>, HistoryError> {
        Ok(self.runs.get(id).map(|r| r.clone()))
    }

    async fn list(&self, filter: &ListFilter) -> Result<ListPage, HistoryError> {
        // A bare-id cursor names a boundary run whatever the filter says (the
        // SQL backend resolves it the same way), so a boundary run that no
        // longer matches the filter cannot restart the page (#1168, R417).
        let bare_boundary = filter.cursor.as_deref().and_then(|c| {
            if crate::serve::history::decode_run_cursor(c).is_some() {
                None
            } else {
                self.runs.get(c).map(|r| (r.submitted_at, r.run_id.clone()))
            }
        });
        // Order and page over the keys of the matching runs and clone only the
        // page (#1190, SERVE-HIST-L1): a large retained set is not copied per
        // request.
        let mut keys: Vec<(DateTime<Utc>, String)> = self
            .runs
            .iter()
            .filter(|r| filter.matches(r))
            .map(|r| (r.submitted_at, r.run_id.clone()))
            .collect();
        // (submitted_at DESC, run_id DESC)
        keys.sort_by(|a, b| b.cmp(a));
        if let Some(cursor) = &filter.cursor {
            if let Some((ts, id)) = crate::serve::history::decode_run_cursor(cursor) {
                keys.retain(|(t, r)| (*t, r.as_str()) < (ts, id.as_str()));
            } else if let Some((ts, id)) = bare_boundary {
                keys.retain(|(t, r)| (*t, r.as_str()) < (ts, id.as_str()));
            }
        }
        let limit = filter.limit.max(1);
        let has_more = keys.len() > limit;
        keys.truncate(limit);
        let rows: Vec<RunRecord> = keys
            .iter()
            .filter_map(|(_, id)| self.runs.get(id).map(|r| r.clone()))
            .collect();
        let next_cursor = if has_more {
            rows.last().map(crate::serve::history::encode_run_cursor)
        } else {
            None
        };
        Ok(ListPage {
            runs: rows,
            next_cursor,
        })
    }

    async fn count_by_status(
        &self,
        filter: &ListFilter,
    ) -> Result<crate::serve::history::StatusCounts, HistoryError> {
        let mut counts = crate::serve::history::StatusCounts::new();
        for r in self.runs.iter().filter(|r| filter.matches(r)) {
            *counts.entry(r.status.as_str().to_string()).or_default() += 1;
        }
        Ok(counts)
    }

    async fn delete(&self, id: &str) -> Result<DeleteOutcome, HistoryError> {
        let Some(rec) = self.runs.get(id).map(|r| r.clone()) else {
            return Ok(DeleteOutcome::NotFound);
        };
        if !rec.status.is_terminal() {
            return Ok(DeleteOutcome::StillRunning);
        }
        self.runs.remove(id);
        self.budgets()?.remove(id);
        // Also drop this run's idempotency claim so a replay of the key starts a
        // fresh run instead of 404-ing on the now-deleted record until the claim
        // self-expires (#146 M8). Only remove it if the claim still points at
        // THIS run — a newer run may have re-claimed the key after expiry.
        if let Some(key) = rec.idempotency_key.as_deref() {
            self.idem.remove_if(key, |_, e| e.run_id == id);
        }
        Ok(DeleteOutcome::Deleted)
    }

    /// A claim with no run record behind it (a trigger's original-key marker)
    /// is given back the same way a stored one is.
    async fn release_idempotency(&self, run_id: &str) -> Result<(), HistoryError> {
        self.idem.retain(|_, e| e.run_id != run_id);
        Ok(())
    }

    async fn purge_expired(&self, retain_for: Duration) -> Result<usize, HistoryError> {
        let now = Utc::now();
        let before = self.runs.len();
        self.runs.retain(|_, r| {
            !r.status.is_terminal()
                || r.finished_at
                    .map(|f| !is_expired(f, now, retain_for))
                    .unwrap_or(true)
        });
        if let Ok(mut budgets) = self.run_budgets.lock() {
            budgets.retain(|id, _| self.runs.contains_key(id));
        } // The events of purged runs go with them; the highest `seq` removed
        // is kept so a reader can tell a purged event from one never written.
        if let Ok(mut st) = self.dataset_events.lock() {
            let mut gone = st.purged_through;
            st.events.retain(|e| {
                let keep = self.runs.contains_key(&e.run_id);
                if !keep {
                    gone = gone.max(e.seq);
                }
                keep
            });
            st.purged_through = gone;
            st.reindex();
        }
        // Also drop stale idempotency claims so the map stays bounded.
        self.idem
            .retain(|_, e| !is_expired(e.claimed_at, now, self.idem_retention));
        // Trim audit records older than the run-retention window.
        if let Ok(mut ring) = self.audit.lock() {
            ring.retain(|e| !is_expired(e.timestamp, now, retain_for));
        }
        Ok(before.saturating_sub(self.runs.len()))
    }

    async fn record_audit(&self, entry: &AuditEntry) -> Result<(), HistoryError> {
        let mut ring = self
            .audit
            .lock()
            .map_err(|_| HistoryError::Backend("audit ring lock poisoned".into()))?;
        ring.push_back(entry.clone());
        while ring.len() > AUDIT_RING_CAP {
            ring.pop_front();
        }
        Ok(())
    }

    async fn list_audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, HistoryError> {
        let ring = self
            .audit
            .lock()
            .map_err(|_| HistoryError::Backend("audit ring lock poisoned".into()))?;
        // The cursor is the position of the entry `before` names; one no longer
        // in the ring yields nothing older, as on the SQL backends.
        let cursor = match filter.before.as_deref() {
            Some(id) => match ring.iter().find(|e| e.id == id) {
                Some(e) => Some((e.timestamp, e.id.clone())),
                None => return Ok(Vec::new()),
            },
            None => None,
        };
        let mut rows: Vec<AuditEntry> = ring
            .iter()
            .filter(|e| filter.matches(e))
            .filter(|e| {
                cursor
                    .as_ref()
                    .is_none_or(|(ts, id)| (e.timestamp, &e.id) < (*ts, id))
            })
            .cloned()
            .collect();
        // Newest first (timestamp DESC, id DESC).
        rows.sort_by(|a, b| b.timestamp.cmp(&a.timestamp).then_with(|| b.id.cmp(&a.id)));
        rows.truncate(filter.limit.max(1));
        Ok(rows)
    }

    async fn get_audit(&self, id: &str) -> Result<Option<AuditEntry>, HistoryError> {
        let ring = self
            .audit
            .lock()
            .map_err(|_| HistoryError::Backend("audit ring lock poisoned".into()))?;
        Ok(ring.iter().find(|e| e.id == id).cloned())
    }

    // ── Persistent run logs (#529) ────────────────────────────────────────────

    async fn record_run_logs(
        &self,
        run_id: &str,
        lines: &[RunLogLine],
    ) -> Result<(), HistoryError> {
        if lines.is_empty() {
            return Ok(());
        }
        let mut map = self
            .run_logs
            .lock()
            .map_err(|_| HistoryError::Backend("run_logs lock poisoned".into()))?;
        let entry = map.entry(run_id.to_string()).or_default();
        let mut max_seq = None;
        for l in lines {
            if l.seq != RUN_LOG_TRUNCATED_SEQ {
                max_seq = Some(max_seq.map_or(l.seq, |m: u64| m.max(l.seq)));
            }
            entry.push(l.clone());
        }
        drop(map);
        if let Some(max) = max_seq {
            let mut ship = self.log_ship_guard()?;
            let row = ship
                .entry(run_id.to_string())
                .or_insert_with(|| super::LogShipRow {
                    run_id: run_id.to_string(),
                    ..Default::default()
                });
            row.total_seq = row.total_seq.max(max);
            drop(ship);
            self.mark_writer(run_id, max)?;
        }
        Ok(())
    }

    async fn log_ship_rows(
        &self,
        pending_only: bool,
    ) -> Result<Vec<super::LogShipRow>, HistoryError> {
        let ship = self.log_ship_guard()?;
        let mut rows: Vec<super::LogShipRow> = ship
            .values()
            .filter(|r| !pending_only || r.has_pending())
            .cloned()
            .collect();
        rows.sort_by(|a, b| a.run_id.cmp(&b.run_id));
        Ok(rows)
    }

    async fn log_ship_row(&self, run_id: &str) -> Result<Option<super::LogShipRow>, HistoryError> {
        Ok(self.log_ship_guard()?.get(run_id).cloned())
    }

    async fn log_ship_claim(&self, run_id: &str, ttl: Duration) -> Result<bool, HistoryError> {
        let now = Utc::now();
        let mut ship = self.log_ship_guard()?;
        let Some(row) = ship.get_mut(run_id) else {
            return Ok(false);
        };
        let free = row.owner.as_deref().is_none_or(|o| o == MEMORY_OWNER)
            || row.lease_expires_at.is_none_or(|t| t < now);
        if free {
            row.owner = Some(MEMORY_OWNER.to_string());
            row.lease_expires_at = Some(now + chrono::Duration::from_std(ttl).unwrap_or_default());
        }
        Ok(free)
    }

    async fn log_ship_ack(&self, run_id: &str, delivered_seq: u64) -> Result<bool, HistoryError> {
        let now = Utc::now();
        let mut ship = self.log_ship_guard()?;
        match ship.get_mut(run_id) {
            Some(row)
                if row.owner.as_deref() == Some(MEMORY_OWNER)
                    && row.delivered_seq.is_none_or(|d| d < delivered_seq) =>
            {
                row.delivered_seq = Some(delivered_seq);
                row.delivered_at = Some(now);
                row.last_attempt_at = Some(now);
                row.last_error = None;
                row.failing_since = None;
                row.notified_failure = false;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn log_ship_fail(&self, run_id: &str, error: &str) -> Result<bool, HistoryError> {
        let now = Utc::now();
        let mut ship = self.log_ship_guard()?;
        match ship.get_mut(run_id) {
            Some(row) if row.owner.as_deref() == Some(MEMORY_OWNER) => {
                row.last_error = Some(error.to_string());
                row.last_attempt_at = Some(now);
                row.failing_since.get_or_insert(now);
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn log_ship_release(&self, run_id: &str) -> Result<(), HistoryError> {
        if let Some(row) = self.log_ship_guard()?.get_mut(run_id)
            && row.owner.as_deref() == Some(MEMORY_OWNER)
        {
            row.owner = None;
            row.lease_expires_at = None;
        }
        Ok(())
    }

    async fn log_ship_add_dropped(&self, run_id: &str, n: u64) -> Result<(), HistoryError> {
        if let Some(row) = self.log_ship_guard()?.get_mut(run_id) {
            row.dropped = row.dropped.saturating_add(n);
        }
        Ok(())
    }

    async fn log_ship_mark_notified(
        &self,
        run_id: &str,
        failure: bool,
        drop: bool,
    ) -> Result<(), HistoryError> {
        if let Some(row) = self.log_ship_guard()?.get_mut(run_id) {
            row.notified_failure = failure;
            row.notified_drop = drop;
        }
        Ok(())
    }

    async fn log_ship_forget(&self, run_id: &str) -> Result<(), HistoryError> {
        self.log_ship_guard()?.remove(run_id);
        self.log_ship_writer_done(run_id).await
    }

    async fn log_ship_writer_mark(&self, run_id: &str, through: u64) -> Result<(), HistoryError> {
        self.mark_writer(run_id, through)
    }

    async fn log_ship_writer_done(&self, run_id: &str) -> Result<(), HistoryError> {
        self.writers()?.remove(run_id);
        Ok(())
    }

    async fn log_ship_writer_floor(
        &self,
        run_id: &str,
        stale_after: Duration,
    ) -> Result<Option<u64>, HistoryError> {
        let live = Utc::now() - chrono::Duration::from_std(stale_after).unwrap_or_default();
        Ok(self
            .writers()?
            .get(run_id)
            .filter(|(_, at)| *at >= live)
            .map(|(seq, _)| *seq))
    }

    async fn run_log_stats(
        &self,
        run_id: &str,
        after: Option<u64>,
        through: Option<u64>,
    ) -> Result<super::RunLogStats, HistoryError> {
        let map = self
            .run_logs
            .lock()
            .map_err(|_| HistoryError::Backend("run_logs lock poisoned".into()))?;
        let mut st = super::RunLogStats::default();
        for l in map.get(run_id).into_iter().flatten().filter(|l| {
            l.seq != RUN_LOG_TRUNCATED_SEQ
                && after.is_none_or(|a| l.seq > a)
                && through.is_none_or(|t| l.seq <= t)
        }) {
            st.lines += 1;
            st.bytes += l.line.len() as u64;
            st.min_seq = Some(st.min_seq.map_or(l.seq, |m| m.min(l.seq)));
            st.max_seq = Some(st.max_seq.map_or(l.seq, |m| m.max(l.seq)));
        }
        Ok(st)
    }

    async fn delete_run_logs_through(
        &self,
        run_id: &str,
        through: u64,
    ) -> Result<usize, HistoryError> {
        let mut map = self
            .run_logs
            .lock()
            .map_err(|_| HistoryError::Backend("run_logs lock poisoned".into()))?;
        let Some(lines) = map.get_mut(run_id) else {
            return Ok(0);
        };
        let before = lines.len();
        lines.retain(|l| l.seq == RUN_LOG_TRUNCATED_SEQ || l.seq > through);
        let removed = before - lines.len();
        if lines.is_empty() {
            map.remove(run_id);
        }
        Ok(removed)
    }

    async fn list_run_logs(
        &self,
        run_id: &str,
        after_seq: Option<u64>,
        limit: usize,
    ) -> Result<RunLogPage, HistoryError> {
        let map = self
            .run_logs
            .lock()
            .map_err(|_| HistoryError::Backend("run_logs lock poisoned".into()))?;
        let Some(all) = map.get(run_id) else {
            return Ok(RunLogPage::default());
        };
        let truncated = all.iter().any(|l| l.seq == RUN_LOG_TRUNCATED_SEQ);
        let mut lines: Vec<RunLogLine> = all
            .iter()
            .filter(|l| l.seq != RUN_LOG_TRUNCATED_SEQ)
            .filter(|l| after_seq.is_none_or(|a| l.seq > a))
            .cloned()
            .collect();
        lines.sort_by_key(|l| l.seq);
        lines.truncate(limit.max(1));
        Ok(RunLogPage { lines, truncated })
    }

    async fn purge_run_logs(&self, older_than: Duration) -> Result<usize, HistoryError> {
        let cutoff = Utc::now() - chrono::Duration::from_std(older_than).unwrap_or_default();
        let mut map = self
            .run_logs
            .lock()
            .map_err(|_| HistoryError::Backend("run_logs lock poisoned".into()))?;
        let mut removed = 0usize;
        for lines in map.values_mut() {
            let before = lines.len();
            // ts is RFC3339; parse to an instant (offsets aren't lexically
            // comparable). An unparseable ts is kept rather than silently dropped.
            lines.retain(|l| {
                DateTime::parse_from_rfc3339(&l.ts)
                    .map(|t| t.with_timezone(&Utc) >= cutoff)
                    .unwrap_or(true)
            });
            removed += before - lines.len();
        }
        map.retain(|_, lines| !lines.is_empty());
        Ok(removed)
    }

    async fn recover_orphans(&self) -> Result<usize, HistoryError> {
        Ok(0)
    }

    async fn cancel_pending(&self, run_id: &str) -> Result<bool, HistoryError> {
        use crate::serve::history::RunStatus;
        if let Some(mut r) = self.runs.get_mut(run_id)
            && r.status == RunStatus::Pending
        {
            r.status = RunStatus::Cancelled;
            r.finished_at = Some(Utc::now());
            return Ok(true);
        }
        Ok(false)
    }

    // ── Data Movement Catalog (#279) ─────────────────────────────────────────

    async fn catalog_record(&self, update: &CatalogUpdate) -> Result<(), HistoryError> {
        let lock_err = |_| HistoryError::Backend("catalog lock poisoned".into());
        let mut cat = self.catalog.lock().map_err(lock_err)?;
        // A dataset id may appear twice in one update — e.g. a source whose URI
        // canonicalizes to the sink's. The SQL backends dedup a stats point on
        // its `(dataset_id, recorded_at)` PK, so record each id at most once per
        // update here too, or the two backends' volume timelines diverge (#466 L2).
        let mut stat_ids_seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        for obs in update.sources.iter().chain(std::iter::once(&update.sink)) {
            let id = catalog::dataset_id(&obs.uri);
            let (ds, new_version) = catalog::apply_observation(
                cat.datasets.get(&id),
                obs,
                &update.run_id,
                &update.pipeline,
                &update.row,
                update.recorded_at,
            );
            if let Some(v) = new_version {
                let timeline = cat.schema_versions.entry(id.clone()).or_default();
                timeline.push(v);
                if timeline.len() > catalog::SCHEMA_VERSION_RETAIN {
                    let excess = timeline.len() - catalog::SCHEMA_VERSION_RETAIN;
                    timeline.drain(..excess);
                }
            }
            if stat_ids_seen.insert(id.clone()) {
                let points = cat.stats.entry(id.clone()).or_default();
                points.push(CatalogStatsPoint {
                    recorded_at: update.recorded_at,
                    run_id: update.run_id.clone(),
                    records: obs.records,
                });
                if points.len() > catalog::STATS_RETAIN {
                    let drop_n = points.len() - catalog::STATS_RETAIN;
                    points.drain(..drop_n);
                }
            }
            cat.datasets.insert(id, ds);
        }
        // One edge per input dataset — a merge/join sink has several (#459). Read
        // every edge's prior state from a pre-loop snapshot, matching the SQL
        // backends' single `catalog_all_edges()` read: two source nodes sharing a
        // URI collapse to one edge that must be advanced *once*, not once per node
        // (#466 L2).
        let edges_before = cat.edges.clone();
        for source in &update.sources {
            let key = (
                catalog::dataset_id(&source.uri),
                catalog::dataset_id(&update.sink.uri),
            );
            let edge = catalog::apply_edge(edges_before.get(&key), update, source);
            cat.edges.insert(key, edge);
        }
        Ok(())
    }

    async fn catalog_annotate(
        &self,
        dataset_id: &str,
        annotation: &catalog::CatalogAnnotation,
    ) -> Result<bool, HistoryError> {
        let mut cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        match cat.datasets.get_mut(dataset_id) {
            Some(ds) => {
                catalog::apply_annotation_checked(ds, annotation)
                    .map_err(HistoryError::Rejected)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    async fn catalog_list_datasets(
        &self,
        filter: &CatalogListFilter,
    ) -> Result<CatalogDatasetPage, HistoryError> {
        let cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        Ok(catalog::filter_datasets(
            cat.datasets.values().cloned().collect(),
            filter,
        ))
    }

    async fn catalog_get_dataset(
        &self,
        id: &str,
    ) -> Result<Option<CatalogDatasetDetail>, HistoryError> {
        let cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        let Some(dataset) = cat.datasets.get(id).cloned() else {
            return Ok(None);
        };
        let schema_timeline = cat.schema_versions.get(id).cloned().unwrap_or_default();
        let mut stats: Vec<CatalogStatsPoint> = cat.stats.get(id).cloned().unwrap_or_default();
        stats.reverse(); // newest first
        stats.truncate(catalog::STATS_DETAIL_LIMIT);
        // Match the SQL backends exactly: order all edges deterministically
        // (`last_seen DESC, src_id, dst_id`), then partition by `src_id == id` so
        // downstream owns any self-loop and upstream is the rest touching `id`.
        // A `HashMap`-order scan with two independent filters instead put a
        // self-loop in *both* lists and returned edges in nondeterministic order
        // (#466 L2).
        let mut all: Vec<CatalogLineageEdge> = cat.edges.values().cloned().collect();
        all.sort_by(|a, b| {
            b.last_seen
                .cmp(&a.last_seen)
                .then_with(|| a.src_id.cmp(&b.src_id))
                .then_with(|| a.dst_id.cmp(&b.dst_id))
        });
        let all: Vec<CatalogLineageEdge> = all
            .into_iter()
            .map(CatalogLineageEdge::externally_visible)
            .collect();
        let (downstream, rest): (Vec<_>, Vec<_>) = all.into_iter().partition(|e| e.src_id == id);
        let upstream = rest.into_iter().filter(|e| e.dst_id == id).collect();
        let profile = catalog::profile_view(
            cat.profiles
                .get(id)
                .map(|v| v.iter().rev().cloned().collect())
                .unwrap_or_default(),
        );
        Ok(Some(CatalogDatasetDetail {
            dataset,
            schema_timeline,
            stats,
            upstream,
            downstream,
            profile,
            partial: false,
            skipped_edges: 0,
        }))
    }

    async fn catalog_record_profile(
        &self,
        dataset_id: &str,
        record: &catalog::CatalogProfileRecord,
    ) -> Result<(), HistoryError> {
        let mut cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        let list = cat.profiles.entry(dataset_id.to_string()).or_default();
        // The SQL backends key on (dataset, recorded_at); mirror that dedup.
        if list.iter().any(|r| r.recorded_at == record.recorded_at) {
            return Ok(());
        }
        list.push(record.clone());
        if list.len() > catalog::PROFILE_RETAIN {
            let drop_n = list.len() - catalog::PROFILE_RETAIN;
            list.drain(..drop_n);
        }
        Ok(())
    }

    async fn catalog_profile_history(
        &self,
        dataset_id: &str,
        limit: usize,
    ) -> Result<Vec<catalog::CatalogProfileRecord>, HistoryError> {
        let cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        Ok(cat
            .profiles
            .get(dataset_id)
            .map(|v| v.iter().rev().take(limit).cloned().collect())
            .unwrap_or_default())
    }

    async fn catalog_lineage(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<Vec<CatalogLineageEdge>, HistoryError> {
        Ok(self.catalog_lineage_report(root, depth).await?.edges)
    }

    async fn catalog_lineage_report(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<catalog::LineageReport, HistoryError> {
        let mut report = self.catalog_lineage_full(root, depth).await?;
        report.edges = report
            .edges
            .into_iter()
            .map(CatalogLineageEdge::externally_visible)
            .collect();
        Ok(report)
    }

    async fn catalog_lineage_full(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<catalog::LineageReport, HistoryError> {
        let cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        let mut edges: Vec<CatalogLineageEdge> = cat.edges.values().cloned().collect();
        // Stable order for pagination-free consumers (newest activity first).
        edges.sort_by(|a, b| {
            b.last_seen
                .cmp(&a.last_seen)
                .then_with(|| (&a.src_id, &a.dst_id).cmp(&(&b.src_id, &b.dst_id)))
        });
        Ok(catalog::LineageReport {
            edges: catalog::lineage_slice(edges, root, depth),
            skipped: 0,
        })
    }

    async fn catalog_purge(
        &self,
        prefix: &str,
        runs: &[String],
    ) -> Result<catalog::CatalogPurgeReport, HistoryError> {
        let mut cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        let runs: std::collections::HashSet<String> = runs.iter().cloned().collect();
        let edges: Vec<CatalogLineageEdge> = cat.edges.values().cloned().collect();
        let attribution = cat
            .datasets
            .iter()
            .map(|(id, d)| (id.clone(), (d.pipeline.clone(), d.last_run_id.clone())))
            .collect();
        let plan = catalog::plan_purge(&edges, &attribution, prefix, &runs);
        for key in &plan.edges {
            cat.edges.remove(key);
        }
        for id in &plan.datasets {
            cat.datasets.remove(id);
            cat.schema_versions.remove(id);
            cat.stats.remove(id);
            cat.profiles.remove(id);
        }
        for (id, (pipeline, run)) in &plan.reattribute {
            if let Some(d) = cat.datasets.get_mut(id) {
                d.pipeline = pipeline.clone();
                d.last_run_id = run.clone();
            }
        }
        for points in cat.stats.values_mut() {
            points.retain(|p| !runs.contains(&p.run_id));
        }
        for list in cat.profiles.values_mut() {
            list.retain(|r| !r.pipeline.starts_with(prefix) && !runs.contains(&r.run_id));
        }
        let before = cat.config_snapshots.len();
        cat.config_snapshots.retain(|p, _| !p.starts_with(prefix));
        Ok(catalog::CatalogPurgeReport {
            datasets: plan.datasets.len(),
            edges: plan.edges.len(),
            config_snapshots: before - cat.config_snapshots.len(),
        })
    }

    async fn catalog_record_config_snapshot(
        &self,
        snapshot: &catalog::ConfigSnapshot,
    ) -> Result<(), HistoryError> {
        let mut cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        cat.config_snapshots
            .insert(snapshot.pipeline.clone(), snapshot.clone());
        Ok(())
    }

    async fn catalog_last_config_snapshot(
        &self,
        pipeline: &str,
    ) -> Result<Option<catalog::ConfigSnapshot>, HistoryError> {
        let cat = self
            .catalog
            .lock()
            .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
        Ok(cat.config_snapshots.get(pipeline).cloned())
    }

    // ── Change requests (#703) ───────────────────────────────────────────────

    async fn tenant_upsert(&self, tenant: &tenants::TenantRecord) -> Result<(), HistoryError> {
        self.tenant_state()?
            .tenants
            .insert(tenant.id.clone(), tenant.clone());
        Ok(())
    }

    async fn tenant_insert(&self, tenant: &tenants::TenantRecord) -> Result<bool, HistoryError> {
        let mut st = self.tenant_state()?;
        if st.tenants.contains_key(&tenant.id) {
            return Ok(false);
        }
        st.tenants.insert(tenant.id.clone(), tenant.clone());
        Ok(true)
    }

    async fn tenant_replace(
        &self,
        expected: &tenants::TenantRecord,
        new: &tenants::TenantRecord,
    ) -> Result<bool, HistoryError> {
        let mut st = self.tenant_state()?;
        if st.tenants.get(&expected.id) != Some(expected) {
            return Ok(false);
        }
        st.tenants.insert(new.id.clone(), new.clone());
        Ok(true)
    }

    async fn tenant_get(&self, id: &str) -> Result<Option<tenants::TenantRecord>, HistoryError> {
        Ok(self.tenant_state()?.tenants.get(id).cloned())
    }

    async fn tenant_list(&self) -> Result<Vec<tenants::TenantRecord>, HistoryError> {
        Ok(self.tenant_state()?.tenants.values().cloned().collect())
    }

    async fn tenant_delete(&self, id: &str) -> Result<bool, HistoryError> {
        let mut st = self.tenant_state()?;
        let existed = st.tenants.remove(id).is_some();
        st.connections.retain(|(t, _), _| t != id);
        st.sessions.retain(|_, s| s.tenant != id);
        st.state_refs.retain(|(t, _), _| t != id);
        drop(st);
        {
            let mut events = self.events()?;
            events.events.retain(|e| e.tenant.as_deref() != Some(id));
            events.reindex();
        }
        self.schedule_map()?
            .retain(|_, r| r.tenant.as_deref() != Some(id));
        let mut gone = Vec::new();
        self.feed_map()?.retain(|_, r| {
            let keep = r.tenant() != Some(id);
            if !keep {
                gone.push(r.uid.clone());
            }
            keep
        });
        self.feed_token_map()?
            .retain(|_, t| !gone.contains(&t.feed));
        Ok(existed)
    }

    async fn connection_upsert(
        &self,
        connection: &tenants::ConnectionRecord,
    ) -> Result<(), HistoryError> {
        self.tenant_state()?.connections.insert(
            (connection.tenant.clone(), connection.name.clone()),
            connection.clone(),
        );
        Ok(())
    }

    async fn connection_replace(
        &self,
        connection: &tenants::ConnectionRecord,
        expected_updated_at: chrono::DateTime<Utc>,
    ) -> Result<bool, HistoryError> {
        let mut state = self.tenant_state()?;
        let key = (connection.tenant.clone(), connection.name.clone());
        match state.connections.get(&key) {
            Some(cur) if cur.updated_at == expected_updated_at => {
                state.connections.insert(key, connection.clone());
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn connection_insert_new(
        &self,
        connection: &tenants::ConnectionRecord,
    ) -> Result<bool, HistoryError> {
        let mut st = self.tenant_state()?;
        let key = (connection.tenant.clone(), connection.name.clone());
        if !st.tenants.contains_key(&connection.tenant) || st.connections.contains_key(&key) {
            return Ok(false);
        }
        st.connections.insert(key, connection.clone());
        Ok(true)
    }

    async fn connection_upsert_in_tenant(
        &self,
        connection: &tenants::ConnectionRecord,
    ) -> Result<bool, HistoryError> {
        let mut st = self.tenant_state()?;
        if !st.tenants.contains_key(&connection.tenant) {
            return Ok(false);
        }
        st.connections.insert(
            (connection.tenant.clone(), connection.name.clone()),
            connection.clone(),
        );
        Ok(true)
    }

    async fn connection_get(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<Option<tenants::ConnectionRecord>, HistoryError> {
        Ok(self
            .tenant_state()?
            .connections
            .get(&(tenant.to_string(), name.to_string()))
            .cloned())
    }

    async fn connection_list(
        &self,
        tenant: &str,
    ) -> Result<Vec<tenants::ConnectionRecord>, HistoryError> {
        Ok(self
            .tenant_state()?
            .connections
            .iter()
            .filter(|((t, _), _)| t == tenant)
            .map(|(_, c)| c.clone())
            .collect())
    }

    async fn connection_delete(&self, tenant: &str, name: &str) -> Result<bool, HistoryError> {
        Ok(self
            .tenant_state()?
            .connections
            .remove(&(tenant.to_string(), name.to_string()))
            .is_some())
    }

    async fn connect_session_put(
        &self,
        session: &tenants::ConnectSession,
    ) -> Result<(), HistoryError> {
        let now = Utc::now();
        let mut st = self.tenant_state()?;
        st.sessions.retain(|_, s| s.expires_at > now);
        st.sessions.insert(session.state.clone(), session.clone());
        Ok(())
    }

    async fn connect_session_take(
        &self,
        state: &str,
    ) -> Result<Option<tenants::ConnectSession>, HistoryError> {
        Ok(self.tenant_state()?.sessions.remove(state))
    }

    async fn tenant_state_ref_add(
        &self,
        state_ref: &tenants::TenantStateRef,
    ) -> Result<(), HistoryError> {
        self.tenant_state()?
            .state_refs
            .entry((state_ref.tenant.clone(), state_ref.ledger_key()))
            .or_insert_with(|| state_ref.clone());
        Ok(())
    }

    async fn tenant_state_refs(
        &self,
        tenant: &str,
    ) -> Result<Vec<tenants::TenantStateRef>, HistoryError> {
        Ok(self
            .tenant_state()?
            .state_refs
            .iter()
            .filter(|((t, _), _)| t == tenant)
            .map(|(_, r)| r.clone())
            .collect())
    }

    async fn change_delete(&self, id: &str) -> Result<bool, HistoryError> {
        Ok(self
            .changes
            .lock()
            .map_err(|_| HistoryError::Backend("changes lock poisoned".into()))?
            .remove(id)
            .is_some())
    }

    async fn usage_delete_runs(&self, run_ids: &[String]) -> Result<usize, HistoryError> {
        let mut rows = self
            .usage
            .lock()
            .map_err(|_| HistoryError::Backend("usage lock poisoned".into()))?;
        let before = rows.len();
        rows.retain(|r| !run_ids.contains(&r.run_id));
        Ok(before - rows.len())
    }

    async fn usage_delete_tenant(&self, tenant: &str) -> Result<usize, HistoryError> {
        let mut rows = self
            .usage
            .lock()
            .map_err(|_| HistoryError::Backend("usage lock poisoned".into()))?;
        let before = rows.len();
        rows.retain(|r| r.tenant.as_deref() != Some(tenant));
        Ok(before - rows.len())
    }

    async fn change_upsert(
        &self,
        change: &crate::serve::changes::ChangeRequest,
    ) -> Result<(), HistoryError> {
        self.changes
            .lock()
            .map_err(|_| HistoryError::Backend("changes lock poisoned".into()))?
            .insert(change.id.clone(), change.clone());
        Ok(())
    }

    async fn change_transition(
        &self,
        change: &crate::serve::changes::ChangeRequest,
        from: crate::serve::changes::ChangeStatus,
    ) -> Result<bool, HistoryError> {
        let mut map = self
            .changes
            .lock()
            .map_err(|_| HistoryError::Backend("changes lock poisoned".into()))?;
        if map.get(&change.id).map(|c| c.status) != Some(from) {
            return Ok(false);
        }
        map.insert(change.id.clone(), change.clone());
        Ok(true)
    }

    async fn change_transition_from(
        &self,
        change: &crate::serve::changes::ChangeRequest,
        before: &crate::serve::changes::ChangeRequest,
    ) -> Result<bool, HistoryError> {
        let mut map = self
            .changes
            .lock()
            .map_err(|_| HistoryError::Backend("changes lock poisoned".into()))?;
        let unchanged = map
            .get(&change.id)
            .is_some_and(|c| c.status == before.status && c.updated_at == before.updated_at);
        if !unchanged {
            return Ok(false);
        }
        map.insert(change.id.clone(), change.clone());
        Ok(true)
    }

    async fn change_get(
        &self,
        id: &str,
    ) -> Result<Option<crate::serve::changes::ChangeRequest>, HistoryError> {
        Ok(self
            .changes
            .lock()
            .map_err(|_| HistoryError::Backend("changes lock poisoned".into()))?
            .get(id)
            .cloned())
    }

    async fn change_list(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> Result<Vec<crate::serve::changes::ChangeRequest>, HistoryError> {
        let rows = self
            .changes
            .lock()
            .map_err(|_| HistoryError::Backend("changes lock poisoned".into()))?;
        let mut out: Vec<_> = rows
            .values()
            .filter(|c| filter.matches(c))
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        let limit = if filter.limit > 0 {
            filter.limit
        } else {
            crate::serve::changes::DEFAULT_LIST_LIMIT
        };
        out.truncate(limit);
        Ok(out)
    }

    async fn change_counts(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> Result<crate::serve::history::StatusCounts, HistoryError> {
        let rows = self
            .changes
            .lock()
            .map_err(|_| HistoryError::Backend("changes lock poisoned".into()))?;
        let mut counts = crate::serve::history::StatusCounts::new();
        for c in rows.values().filter(|c| filter.matches(c)) {
            *counts.entry(c.status.as_str().to_string()).or_default() += 1;
        }
        Ok(counts)
    }

    // ── Cost & usage accounting (#704) ───────────────────────────────────────

    async fn usage_record(&self, record: &crate::usage::UsageRecord) -> Result<(), HistoryError> {
        let mut rows = self
            .usage
            .lock()
            .map_err(|_| HistoryError::Backend("usage lock poisoned".into()))?;
        rows.push_back(record.clone());
        while rows.len() > USAGE_MEMORY_CAP {
            rows.pop_front();
        }
        Ok(())
    }

    async fn overview_aggregates(
        &self,
        q: &super::overview::OverviewQuery,
    ) -> Result<super::overview::OverviewAggregates, HistoryError> {
        let runs: Vec<RunRecord> = self
            .runs
            .iter()
            .filter(|r| q.in_scope(r) && super::overview::may_contribute(q, r))
            .map(|r| r.value().clone())
            .collect();
        let freshness = match q.stale_before {
            None => None,
            Some(_) => {
                let c = self
                    .catalog
                    .lock()
                    .map_err(|_| HistoryError::Backend("catalog lock poisoned".into()))?;
                super::overview::freshness_from(
                    q,
                    c.datasets.values(),
                    c.schema_versions.values().flatten(),
                )
            }
        };
        let usage = self
            .usage
            .lock()
            .map_err(|_| HistoryError::Backend("usage lock poisoned".into()))?;
        Ok(super::overview::aggregate_in_memory(
            q,
            runs.iter(),
            usage.iter(),
            freshness,
        ))
    }

    async fn usage_list(
        &self,
        filter: &crate::usage::UsageFilter,
    ) -> Result<Vec<crate::usage::UsageRecord>, HistoryError> {
        let rows = self
            .usage
            .lock()
            .map_err(|_| HistoryError::Backend("usage lock poisoned".into()))?;
        let mut out: Vec<_> = rows.iter().filter(|r| filter.matches(r)).cloned().collect();
        // Newest first; `run_id`/`row` break ties so a limited page is the
        // same on every backend.
        out.sort_by(|a, b| {
            b.recorded_at
                .cmp(&a.recorded_at)
                .then_with(|| a.run_id.cmp(&b.run_id))
                .then_with(|| a.row.cmp(&b.row))
        });
        let limit = if filter.limit > 0 {
            filter.limit
        } else {
            crate::usage::DEFAULT_LIST_LIMIT
        };
        out.truncate(limit);
        Ok(out)
    }

    // ── Local sink output ledger (#587) ──────────────────────────────────────

    async fn local_output_record(
        &self,
        obs: &crate::local_outputs::LocalOutputObservation,
    ) -> Result<(), HistoryError> {
        use crate::local_outputs::LocalOutputRecord;
        let mut rows = self
            .local_outputs
            .lock()
            .map_err(|_| HistoryError::Backend("local-output lock poisoned".into()))?;
        let id = crate::local_outputs::ledger::output_id(&obs.path);
        match rows.get_mut(&id) {
            // Upsert by path so a re-run refreshes its row instead of adding a
            // second one — and `observe` protects the sticky first-open fields.
            Some(existing) => existing.observe(obs),
            None => {
                rows.insert(id, LocalOutputRecord::new(obs));
            }
        }
        Ok(())
    }

    async fn local_output_list(
        &self,
        filter: &crate::local_outputs::LocalOutputFilter,
    ) -> Result<Vec<crate::local_outputs::LocalOutputRecord>, HistoryError> {
        let rows = self
            .local_outputs
            .lock()
            .map_err(|_| HistoryError::Backend("local-output lock poisoned".into()))?;
        let mut out: Vec<_> = rows
            .values()
            .filter(|r| crate::local_outputs::ledger::matches(r, filter))
            .cloned()
            .collect();
        // Newest write first — the order the console lists them in.
        out.sort_by(|a, b| {
            b.last_written_at
                .cmp(&a.last_written_at)
                .then_with(|| a.path.cmp(&b.path))
        });
        if filter.limit > 0 {
            out.truncate(filter.limit);
        }
        Ok(out)
    }

    async fn local_output_get(
        &self,
        id: &str,
    ) -> Result<Option<crate::local_outputs::LocalOutputRecord>, HistoryError> {
        let rows = self
            .local_outputs
            .lock()
            .map_err(|_| HistoryError::Backend("local-output lock poisoned".into()))?;
        Ok(rows.get(id).cloned())
    }

    async fn local_output_mark_deleted(
        &self,
        id: &str,
        at: DateTime<Utc>,
        bytes: u64,
    ) -> Result<bool, HistoryError> {
        let mut rows = self
            .local_outputs
            .lock()
            .map_err(|_| HistoryError::Backend("local-output lock poisoned".into()))?;
        match rows.get_mut(id) {
            Some(rec) => {
                rec.deleted_at = Some(at);
                rec.deleted_bytes = Some(bytes);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    async fn trigger_edge_rise(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        let mut edges = self
            .trigger_edges
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?;
        let (ordinal, armed) = edges.entry(trigger.to_string()).or_insert((0, true));
        if !*armed {
            return Ok(None);
        }
        *armed = false;
        *ordinal += 1;
        Ok(Some(*ordinal))
    }

    async fn trigger_edge_rearm(&self, trigger: &str) -> Result<(), HistoryError> {
        let mut edges = self
            .trigger_edges
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?;
        if let Some((_, armed)) = edges.get_mut(trigger) {
            *armed = true;
        }
        Ok(())
    }

    async fn trigger_edge_current(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        let edges = self
            .trigger_edges
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?;
        Ok(edges
            .get(trigger)
            .and_then(|(ordinal, armed)| (!*armed).then_some(*ordinal)))
    }

    async fn run_secrets_put(&self, run_id: &str, sealed: &str) -> Result<(), HistoryError> {
        self.secrets()?
            .insert(run_id.to_string(), (sealed.to_string(), Utc::now()));
        Ok(())
    }

    async fn run_secrets_get(&self, run_id: &str) -> Result<Option<String>, HistoryError> {
        Ok(self.secrets()?.get(run_id).map(|(s, _)| s.clone()))
    }

    async fn policy_version_insert(
        &self,
        record: &super::policies::PolicyVersionRecord,
    ) -> Result<bool, HistoryError> {
        let mut all = self.policies()?;
        let versions = all.entry(record.scope.clone()).or_default();
        if versions.contains_key(&record.version) {
            return Ok(false);
        }
        versions.insert(record.version, record.clone());
        Ok(true)
    }

    async fn policy_versions(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<super::policies::PolicyVersionRecord>, HistoryError> {
        let all = self.policies()?;
        let take = if limit == 0 { usize::MAX } else { limit };
        Ok(all
            .get(scope)
            .map(|v| v.values().rev().take(take).cloned().collect())
            .unwrap_or_default())
    }

    async fn policy_version_get(
        &self,
        scope: &str,
        version: u32,
    ) -> Result<Option<super::policies::PolicyVersionRecord>, HistoryError> {
        Ok(self
            .policies()?
            .get(scope)
            .and_then(|v| v.get(&version))
            .cloned())
    }

    async fn policy_versions_delete(&self, scope: &str) -> Result<u64, HistoryError> {
        Ok(self
            .policies()?
            .remove(scope)
            .map(|v| v.len() as u64)
            .unwrap_or(0))
    }

    async fn run_secrets_delete(&self, run_id: &str) -> Result<(), HistoryError> {
        self.secrets()?.remove(run_id);
        Ok(())
    }

    async fn budget_grant(
        &self,
        run_id: &str,
        want: (u64, u64),
        max: (Option<u64>, Option<u64>),
    ) -> Result<faucet_core::BudgetGrant, HistoryError> {
        let mut budgets = self.budgets()?;
        let spent = budgets.entry(run_id.to_string()).or_insert((0, 0));
        let grant = |have: u64, want: u64, max: Option<u64>| {
            want.min(max.map_or(u64::MAX, |m| m.saturating_sub(have)))
        };
        let r = grant(spent.0, want.0, max.0);
        let b = grant(spent.1, want.1, max.1);
        spent.0 += r;
        spent.1 += b;
        Ok(faucet_core::BudgetGrant::new(r, b, spent.0, spent.1))
    }

    async fn budget_give_back(
        &self,
        run_id: &str,
        records: u64,
        bytes: u64,
    ) -> Result<(), HistoryError> {
        if let Some(spent) = self.budgets()?.get_mut(run_id) {
            spent.0 = spent.0.saturating_sub(records);
            spent.1 = spent.1.saturating_sub(bytes);
        }
        Ok(())
    }

    async fn budget_spent(&self, run_id: &str) -> Result<Option<(u64, u64)>, HistoryError> {
        Ok(self.budgets()?.get(run_id).copied())
    }

    async fn run_secrets_purge_terminal(&self) -> Result<usize, HistoryError> {
        let mut secrets = self.secrets()?;
        let before = secrets.len();
        let orphaned_before = Utc::now() - super::RUN_SECRETS_ORPHAN_GRACE;
        secrets.retain(|id, (_, stored_at)| match self.runs.get(id) {
            Some(r) => !r.status.is_terminal(),
            None => *stored_at >= orphaned_before,
        });
        Ok(before - secrets.len())
    }

    async fn trigger_edge_retract(&self, trigger: &str, ordinal: u64) -> Result<(), HistoryError> {
        let mut edges = self
            .trigger_edges
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?;
        let confirmed = self
            .trigger_confirmed
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?
            .get(trigger)
            .copied();
        if let Some((current, armed)) = edges.get_mut(trigger)
            && *current == ordinal
            && !*armed
            && confirmed != Some(ordinal)
        {
            *current -= 1;
            *armed = true;
        }
        Ok(())
    }

    async fn trigger_edge_confirm(&self, trigger: &str, ordinal: u64) -> Result<(), HistoryError> {
        let edges = self
            .trigger_edges
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?;
        if edges
            .get(trigger)
            .is_some_and(|(current, armed)| *current == ordinal && !*armed)
        {
            self.trigger_confirmed
                .lock()
                .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?
                .insert(trigger.to_string(), ordinal);
        }
        Ok(())
    }

    async fn trigger_edge_pending(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        let edges = self
            .trigger_edges
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?;
        let confirmed = self
            .trigger_confirmed
            .lock()
            .map_err(|_| HistoryError::Backend("trigger edge lock poisoned".into()))?
            .get(trigger)
            .copied();
        Ok(edges.get(trigger).and_then(|(ordinal, armed)| {
            (!*armed && confirmed != Some(*ordinal)).then_some(*ordinal)
        }))
    }

    // ── Pipeline-template registry (#444) ────────────────────────────────────

    async fn template_register(
        &self,
        draft: &templates::TemplateDraft,
    ) -> Result<templates::TemplateRecord, HistoryError> {
        let (record, all) = {
            let mut store = self
                .templates
                .lock()
                .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
            let id = draft.id.to_string();
            let mut hwm = self
                .template_hwm
                .lock()
                .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
            let versions = store.entry(id.clone()).or_default();
            if let Some((_, latest)) = versions.iter().next_back()
                && latest.kind != draft.kind
            {
                return Err(HistoryError::TemplateKindConflict {
                    id,
                    existing: latest.kind,
                    requested: draft.kind,
                });
            }
            let high = hwm.entry(id.clone()).or_default();
            let next = versions.keys().copied().max().unwrap_or(0).max(*high) + 1;
            *high = next;
            let record = templates::TemplateRecord {
                id,
                version: next,
                kind: draft.kind,
                name: draft.name.clone(),
                description: draft.description.clone(),
                body: draft.body.clone(),
                format: draft.format,
                params: draft.params.clone(),
                created_at: Utc::now(),
                created_by: draft.created_by.clone(),
            };
            versions.insert(next, record.clone());
            let all: Vec<u32> = versions.keys().copied().collect();
            (record, all)
        };
        self.prune_after_register(&record.id, all).await;
        Ok(record)
    }

    async fn template_get(
        &self,
        id: &str,
        version: Option<u32>,
    ) -> Result<Option<templates::TemplateRecord>, HistoryError> {
        let store = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        let Some(versions) = store.get(id) else {
            return Ok(None);
        };
        let picked = match version {
            Some(v) => versions.get(&v),
            None => versions
                .keys()
                .copied()
                .max()
                .and_then(|v| versions.get(&v)),
        };
        Ok(picked.cloned())
    }

    async fn template_list(&self) -> Result<Vec<templates::TemplateSummary>, HistoryError> {
        let store = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        let all: Vec<templates::TemplateRecord> =
            store.values().flat_map(|v| v.values().cloned()).collect();
        Ok(templates::latest_per_id(all))
    }

    async fn template_versions(&self, id: &str) -> Result<Vec<u32>, HistoryError> {
        let store = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        let mut versions: Vec<u32> = store
            .get(id)
            .map(|v| v.keys().copied().collect())
            .unwrap_or_default();
        versions.sort_unstable_by(|a, b| b.cmp(a));
        Ok(versions)
    }

    async fn template_delete(&self, id: &str, version: Option<u32>) -> Result<usize, HistoryError> {
        Ok(self.delete_template(id, version, false)?.unwrap_or(0))
    }

    async fn template_prune_version(&self, id: &str, version: u32) -> Result<bool, HistoryError> {
        Ok(self
            .delete_template(id, Some(version), true)?
            .is_some_and(|removed| removed > 0))
    }

    async fn template_set_tag(
        &self,
        id: &str,
        tag: &str,
        version: u32,
        evidence: Option<&templates::EvidenceClaim>,
    ) -> Result<(), HistoryError> {
        let store = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        version_exists(&store, id, version)?;
        let mut tags = self
            .template_tags
            .lock()
            .map_err(|_| HistoryError::Backend("template tag lock poisoned".into()))?;
        let tests = self
            .template_tests
            .lock()
            .map_err(|_| HistoryError::Backend("template test lock poisoned".into()))?;
        if let Some(claim) = evidence {
            claim.check(&version_results(&tests, id, version))?;
        }
        tags.entry(id.to_string())
            .or_default()
            .insert(tag.to_string(), version);
        let mut proofs = self
            .template_tag_evidence
            .lock()
            .map_err(|_| HistoryError::Backend("template evidence lock poisoned".into()))?;
        let by_tag = proofs.entry(id.to_string()).or_default();
        match evidence {
            Some(c) => {
                by_tag.insert(tag.to_string(), (version, c.result_id.clone()));
            }
            None => {
                by_tag.remove(tag);
            }
        }
        Ok(())
    }

    async fn template_tag_records(
        &self,
        id: &str,
    ) -> Result<Vec<templates::TagRecord>, HistoryError> {
        let tags = self
            .template_tags
            .lock()
            .map_err(|_| HistoryError::Backend("template tag lock poisoned".into()))?;
        let proofs = self
            .template_tag_evidence
            .lock()
            .map_err(|_| HistoryError::Backend("template evidence lock poisoned".into()))?;
        let by_tag = proofs.get(id);
        Ok(tags
            .get(id)
            .map(|t| {
                t.iter()
                    .map(|(tag, version)| templates::TagRecord {
                        tag: tag.clone(),
                        version: *version,
                        evidence: by_tag
                            .and_then(|m| m.get(tag))
                            .filter(|(v, _)| v == version)
                            .map(|(_, e)| e.clone()),
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn meta_get(&self, key: &str) -> Result<Option<String>, HistoryError> {
        let meta = self
            .meta
            .lock()
            .map_err(|_| HistoryError::Backend("meta lock poisoned".into()))?;
        Ok(meta.get(key).cloned())
    }

    async fn meta_compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
    ) -> Result<bool, HistoryError> {
        let mut meta = self
            .meta
            .lock()
            .map_err(|_| HistoryError::Backend("meta lock poisoned".into()))?;
        if meta.get(key).map(String::as_str) != expected {
            return Ok(false);
        }
        meta.insert(key.to_string(), value.to_string());
        Ok(true)
    }

    async fn meta_list(&self, prefix: &str) -> Result<Vec<(String, DateTime<Utc>)>, HistoryError> {
        // Not timestamped here; a process-local store never outlives a
        // deployment, so everything reads as just written.
        let now = Utc::now();
        Ok(self
            .meta
            .lock()
            .map_err(|_| HistoryError::Backend("meta lock poisoned".into()))?
            .keys()
            .filter(|k| k.starts_with(prefix))
            .map(|k| (k.clone(), now))
            .collect())
    }

    async fn meta_delete(&self, key: &str) -> Result<(), HistoryError> {
        self.meta
            .lock()
            .map_err(|_| HistoryError::Backend("meta lock poisoned".into()))?
            .remove(key);
        Ok(())
    }

    async fn meta_put(&self, key: &str, value: &str) -> Result<(), HistoryError> {
        let mut meta = self
            .meta
            .lock()
            .map_err(|_| HistoryError::Backend("meta lock poisoned".into()))?;
        meta.insert(key.to_string(), value.to_string());
        Ok(())
    }

    async fn schedule_insert(
        &self,
        schedule: &super::schedules::ScheduleRecord,
    ) -> Result<bool, HistoryError> {
        let mut map = self.schedule_map()?;
        if map.contains_key(schedule.name()) {
            return Ok(false);
        }
        map.insert(schedule.name().to_string(), schedule.clone());
        Ok(true)
    }

    async fn schedule_replace(
        &self,
        expected: &super::schedules::ScheduleRecord,
        new: &super::schedules::ScheduleRecord,
    ) -> Result<bool, HistoryError> {
        let mut map = self.schedule_map()?;
        match map.get(expected.name()) {
            Some(current) if current == expected => {
                map.insert(new.name().to_string(), new.clone());
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn schedule_get(
        &self,
        name: &str,
    ) -> Result<Option<super::schedules::ScheduleRecord>, HistoryError> {
        Ok(self.schedule_map()?.get(name).cloned())
    }

    async fn schedule_list(&self) -> Result<Vec<super::schedules::ScheduleRecord>, HistoryError> {
        Ok(self.schedule_map()?.values().cloned().collect())
    }

    async fn schedule_delete(&self, name: &str) -> Result<bool, HistoryError> {
        Ok(self.schedule_map()?.remove(name).is_some())
    }

    async fn schedule_delete_expecting(
        &self,
        name: &str,
        id: &str,
        revision: u64,
    ) -> Result<bool, HistoryError> {
        let mut map = self.schedule_map()?;
        if map
            .get(name)
            .is_some_and(|r| r.id == id && r.revision == revision)
        {
            map.remove(name);
            return Ok(true);
        }
        Ok(false)
    }

    async fn feed_insert(&self, feed: &super::feeds::FeedRecord) -> Result<bool, HistoryError> {
        let mut map = self.feed_map()?;
        let key = feed.key();
        if map.contains_key(&key) {
            return Ok(false);
        }
        map.insert(key, feed.clone());
        Ok(true)
    }

    async fn feed_insert_limited(
        &self,
        feed: &super::feeds::FeedRecord,
        tenant_max: u64,
        other_feeds: u64,
    ) -> Result<super::feeds::FeedInsert, HistoryError> {
        use super::feeds::FeedInsert;
        let mut map = self.feed_map()?;
        let key = feed.key();
        if map.contains_key(&key) {
            return Ok(FeedInsert::Exists);
        }
        if let Some(tenant) = feed.tenant() {
            let owned = other_feeds
                + map
                    .values()
                    .filter(|r| r.live() && r.tenant() == Some(tenant))
                    .count() as u64;
            if owned >= tenant_max {
                return Ok(FeedInsert::Limit(owned));
            }
        }
        map.insert(key, feed.clone());
        Ok(FeedInsert::Inserted)
    }

    async fn feed_replace(
        &self,
        expected: &super::feeds::FeedRecord,
        new: &super::feeds::FeedRecord,
    ) -> Result<bool, HistoryError> {
        let mut map = self.feed_map()?;
        match map.get(&expected.key()) {
            Some(current) if current == expected && new.key() == expected.key() => {
                map.insert(new.key(), new.clone());
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn feed_get(&self, key: &str) -> Result<Option<super::feeds::FeedRecord>, HistoryError> {
        Ok(self.feed_map()?.get(key).cloned())
    }

    async fn feed_list(&self) -> Result<Vec<super::feeds::FeedRecord>, HistoryError> {
        Ok(self.feed_map()?.values().cloned().collect())
    }

    async fn feed_count(&self) -> Result<u64, HistoryError> {
        Ok(self.feed_map()?.len() as u64)
    }

    async fn feed_delete(&self, key: &str) -> Result<bool, HistoryError> {
        let Some(gone) = self.feed_map()?.remove(key) else {
            return Ok(false);
        };
        self.feed_token_map()?.retain(|_, t| t.feed != gone.uid);
        Ok(true)
    }

    async fn feed_remove(&self, expected: &super::feeds::FeedRecord) -> Result<bool, HistoryError> {
        let key = expected.key();
        {
            let mut map = self.feed_map()?;
            if map.get(&key) != Some(expected) {
                return Ok(false);
            }
            map.remove(&key);
        }
        self.feed_token_map()?.retain(|_, t| t.feed != expected.uid);
        Ok(true)
    }

    async fn feed_token_insert(
        &self,
        token: &super::feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        let mut map = self.feed_token_map()?;
        if map.contains_key(&token.id) {
            return Ok(false);
        }
        map.insert(token.id.clone(), token.clone());
        Ok(true)
    }

    async fn feed_token_replace(
        &self,
        expected: &super::feeds::FeedTokenRecord,
        new: &super::feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        let mut map = self.feed_token_map()?;
        match map.get(&expected.id) {
            Some(current) if current == expected && new.id == expected.id => {
                map.insert(new.id.clone(), new.clone());
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn feed_token_delete(
        &self,
        expected: &super::feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        let mut map = self.feed_token_map()?;
        match map.get(&expected.id) {
            Some(current) if current == expected => {
                map.remove(&expected.id);
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn feed_token_list(
        &self,
        feed: Option<&str>,
    ) -> Result<Vec<super::feeds::FeedTokenRecord>, HistoryError> {
        Ok(self
            .feed_token_map()?
            .values()
            .filter(|t| feed.is_none_or(|f| t.feed == f))
            .cloned()
            .collect())
    }

    async fn template_tags(&self, id: &str) -> Result<BTreeMap<String, u32>, HistoryError> {
        let tags = self
            .template_tags
            .lock()
            .map_err(|_| HistoryError::Backend("template tag lock poisoned".into()))?;
        Ok(tags.get(id).cloned().unwrap_or_default())
    }

    async fn template_delete_tag(&self, id: &str, tag: &str) -> Result<bool, HistoryError> {
        let mut tags = self
            .template_tags
            .lock()
            .map_err(|_| HistoryError::Backend("template tag lock poisoned".into()))?;
        let Some(t) = tags.get_mut(id) else {
            return Ok(false);
        };
        let existed = t.remove(tag).is_some();
        if t.is_empty() {
            tags.remove(id);
        }
        Ok(existed)
    }

    async fn template_launch_expecting(
        &self,
        id: &str,
        version: u32,
        launched_by: Option<&str>,
        evidence: Option<&templates::EvidenceClaim>,
        expect_stable: Option<Option<u32>>,
    ) -> Result<Option<u32>, HistoryError> {
        let store = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        version_exists(&store, id, version)?;
        let mut launches = self
            .template_launches
            .lock()
            .map_err(|_| HistoryError::Backend("template launch lock poisoned".into()))?;
        let tests = self
            .template_tests
            .lock()
            .map_err(|_| HistoryError::Backend("template test lock poisoned".into()))?;
        let log = launches.entry(id.to_string()).or_default();
        // Re-launching what is already stable is a no-op: appending would make
        // `previous` a duplicate of `stable` and destroy the rollback target.
        let stable = templates::stable_version(log);
        if stable == Some(version) {
            return Ok(None);
        }
        if let Some(expected) = expect_stable
            && expected != stable
        {
            return Err(HistoryError::LaunchRaced {
                id: id.to_string(),
                expected,
                found: stable,
            });
        }
        if let Some(claim) = evidence {
            claim.check(&version_results(&tests, id, version))?;
        }
        let seq = log.first().map(|l| l.seq).unwrap_or(0) + 1;
        log.insert(
            0,
            templates::LaunchRecord {
                seq,
                version,
                launched_at: Utc::now(),
                launched_by: launched_by.map(str::to_string),
                evidence: evidence.map(|c| c.result_id.clone()),
            },
        );
        Ok(Some(seq))
    }

    async fn template_records(
        &self,
        id: &str,
    ) -> Result<Vec<templates::TemplateRecord>, HistoryError> {
        let map = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        Ok(map
            .get(id)
            .map(|v| v.values().rev().cloned().collect())
            .unwrap_or_default())
    }

    async fn template_record_test(
        &self,
        result: &templates::TemplateTestResult,
    ) -> Result<(), HistoryError> {
        let map = self
            .templates
            .lock()
            .map_err(|_| HistoryError::Backend("template lock poisoned".into()))?;
        if !map
            .get(&result.id)
            .is_some_and(|v| v.contains_key(&result.version))
        {
            return Err(missing_version(&result.id, result.version));
        }
        let mut tests = self
            .template_tests
            .lock()
            .map_err(|_| HistoryError::Backend("template test lock poisoned".into()))?;
        let runs = tests.entry(result.id.clone()).or_default();
        runs.insert(0, result.clone());
        let mut kept = 0usize;
        runs.retain(|r| {
            if r.version != result.version {
                return true;
            }
            kept += 1;
            kept <= templates::RESULTS_RETAIN
        });
        Ok(())
    }

    async fn template_test_results(
        &self,
        id: &str,
        version: Option<u32>,
        limit: usize,
    ) -> Result<Vec<templates::TemplateTestResult>, HistoryError> {
        let tests = self
            .template_tests
            .lock()
            .map_err(|_| HistoryError::Backend("template test lock poisoned".into()))?;
        Ok(tests
            .get(id)
            .map(|runs| {
                runs.iter()
                    .filter(|r| version.is_none_or(|v| r.version == v))
                    .take(limit)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn template_launches(
        &self,
        id: &str,
    ) -> Result<Vec<templates::LaunchRecord>, HistoryError> {
        let launches = self
            .template_launches
            .lock()
            .map_err(|_| HistoryError::Backend("template launch lock poisoned".into()))?;
        Ok(launches.get(id).cloned().unwrap_or_default())
    }

    async fn template_set_deprecation(
        &self,
        id: &str,
        record: Option<&templates::DeprecationRecord>,
    ) -> Result<(), HistoryError> {
        let mut deprecations = self
            .template_deprecations
            .lock()
            .map_err(|_| HistoryError::Backend("template deprecation lock poisoned".into()))?;
        match record {
            Some(r) => {
                deprecations.insert(id.to_string(), r.clone());
            }
            None => {
                deprecations.remove(id);
            }
        }
        Ok(())
    }

    async fn template_set_version_deprecation(
        &self,
        id: &str,
        version: u32,
        record: Option<&templates::DeprecationRecord>,
    ) -> Result<(), HistoryError> {
        let mut retired = self.template_version_deprecations.lock().map_err(|_| {
            HistoryError::Backend("template version deprecation lock poisoned".into())
        })?;
        match record {
            Some(r) => {
                retired
                    .entry(id.to_string())
                    .or_default()
                    .insert(version, r.clone());
            }
            None => {
                if let Some(m) = retired.get_mut(id) {
                    m.remove(&version);
                    if m.is_empty() {
                        retired.remove(id);
                    }
                }
            }
        }
        Ok(())
    }

    async fn template_version_deprecations(
        &self,
        id: &str,
    ) -> Result<Vec<templates::VersionDeprecation>, HistoryError> {
        let retired = self.template_version_deprecations.lock().map_err(|_| {
            HistoryError::Backend("template version deprecation lock poisoned".into())
        })?;
        Ok(retired
            .get(id)
            .map(|m| {
                m.iter()
                    .rev()
                    .map(|(v, r)| templates::VersionDeprecation {
                        version: *v,
                        record: r.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn template_deprecation(
        &self,
        id: &str,
    ) -> Result<Option<templates::DeprecationRecord>, HistoryError> {
        let deprecations = self
            .template_deprecations
            .lock()
            .map_err(|_| HistoryError::Backend("template deprecation lock poisoned".into()))?;
        Ok(deprecations.get(id).cloned())
    }

    fn degraded(&self) -> bool {
        false
    }
}

/// A test result for a version that is not (or no longer) stored.
fn missing_version(id: &str, version: u32) -> HistoryError {
    HistoryError::Backend(format!(
        "template '{id}' v{version} no longer exists; its test result was not recorded"
    ))
}

/// The evidence of one template's channels: tag → (version, result id).
type TagEvidence = BTreeMap<String, (u32, String)>;

/// A launch or channel move may only name a stored version.
fn version_exists<V>(
    store: &std::collections::HashMap<String, BTreeMap<u32, V>>,
    id: &str,
    version: u32,
) -> Result<(), HistoryError> {
    if store.get(id).is_some_and(|v| v.contains_key(&version)) {
        Ok(())
    } else {
        Err(HistoryError::VersionNotFound {
            id: id.to_string(),
            version,
        })
    }
}

/// One version's recorded results, newest first.
fn version_results(
    tests: &std::collections::HashMap<String, Vec<templates::TemplateTestResult>>,
    id: &str,
    version: u32,
) -> Vec<templates::TemplateTestResult> {
    tests
        .get(id)
        .map(|runs| {
            runs.iter()
                .filter(|r| r.version == version)
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    /// #1168 R169: the memory backend updates the dataset and its schema
    /// timeline under one lock, so they can never disagree.
    #[tokio::test]
    async fn a_catalog_record_updates_the_dataset_and_its_timeline_together() {
        use super::MemoryHistory;
        use crate::serve::history::RunHistory;
        use crate::serve::history::catalog::{
            CatalogUpdate, DatasetObservation, DatasetRole, dataset_id,
        };
        use std::time::Duration;
        let h = MemoryHistory::new(Duration::from_secs(60));
        let obs = |uri: &str, role, schema| DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema,
            records: 1,
        };
        let schema =
            serde_json::json!({"type": "object", "properties": {"id": {"type": "integer"}}});
        h.catalog_record(&CatalogUpdate {
            run_id: "r".into(),
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: chrono::Utc::now(),
            sources: vec![obs("csv://src", DatasetRole::Source, None)],
            sink: obs("csv://sink", DatasetRole::Sink, Some(schema)),
            column_lineage: None,
        })
        .await
        .unwrap();
        let d = h
            .catalog_get_dataset(&dataset_id("csv://sink"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.dataset.schema_versions as usize, d.schema_timeline.len());
        assert_eq!(d.schema_timeline[0].version, 1);
    }

    #[tokio::test]
    async fn settings_are_deleted_and_budgets_of_purged_runs_dropped() {
        use super::MemoryHistory;
        use crate::serve::history::RunHistory;
        use std::time::Duration;
        let h = MemoryHistory::new(Duration::from_secs(60));
        h.meta_put("k", "v").await.unwrap();
        h.meta_delete("k").await.unwrap();
        assert_eq!(h.meta_get("k").await.unwrap(), None);
        h.budget_grant("gone", (1, 0), (Some(5), None))
            .await
            .unwrap();
        h.purge_expired(Duration::from_secs(60)).await.unwrap();
        assert_eq!(h.budget_spent("gone").await.unwrap(), None);
    }

    /// Pruning keeps every version something names by number: a stored
    /// schedule (its own template and the sink it pairs with), a pending or
    /// approved (deferred) launch, schedule and feed change, and the server's
    /// own files; a channel pin and a run change pin nothing.
    #[tokio::test]
    async fn pruning_keeps_pinned_versions() {
        use crate::serve::history::templates::{Pin, TemplateDraft, TemplateId, VERSION_RETAIN};
        use serde_json::json;
        let h = MemoryHistory::new(Duration::from_secs(60));
        let draft = |id: &str| TemplateDraft {
            id: TemplateId::parse(id).unwrap(),
            name: None,
            description: None,
            body: "version: 1\n".into(),
            format: crate::serve::load::ConfigFormat::Yaml,
            params: Default::default(),
            created_by: None,
            kind: crate::hub::TemplateKind::Pipeline,
        };
        let schedule: crate::serve::history::schedules::ScheduleRecord =
            serde_json::from_value(json!({
                "id": "s1",
                "spec": {
                    "name": "nightly",
                    "cron": "0 3 * * *",
                    "template": {"id": "orders", "version": "3", "sink": "sink", "sink_version": "2"}
                },
                "created_at": "2026-01-01T00:00:00Z",
                "created_by": "u",
                "updated_at": "2026-01-01T00:00:00Z",
                "updated_by": "u",
                "revision": 1
            }))
            .unwrap();
        assert!(h.schedule_insert(&schedule).await.unwrap());
        let change = |kind: &str,
                      status: &str,
                      payload: serde_json::Value|
         -> crate::serve::changes::ChangeRequest {
            serde_json::from_value(json!({
                "id": uuid::Uuid::now_v7().to_string(),
                "kind": kind,
                "status": status,
                "requester": "bob",
                "requester_role": "operator",
                "payload": payload,
                "required_approvals": 1,
                "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-01T00:00:00Z",
                "expires_at": "2099-01-01T00:00:00Z"
            }))
            .unwrap()
        };
        for c in [
            change(
                "template_launch",
                "approved",
                json!({"id": "orders", "version": 5}),
            ),
            change(
                "schedule",
                "pending",
                json!({"action": "create", "name": "x",
                "spec": {"template": {"id": "orders", "version": "7"}}}),
            ),
            change(
                "feed",
                "approved",
                json!({"action": "create", "name": "f",
                "spec": {"deliveries": [{"template": {"id": "orders", "version": 9}}]}}),
            ),
            change(
                "schedule",
                "pending",
                json!({"action": "create", "name": "y",
                "spec": {"template": {"id": "orders", "version": "stable"}}}),
            ),
            change(
                "template_launch",
                "executed",
                json!({"id": "orders", "version": 4}),
            ),
        ] {
            h.change_upsert(&c).await.unwrap();
        }
        h.set_file_pins(vec![Pin {
            id: "orders".into(),
            version: 1,
        }]);
        let total = VERSION_RETAIN as u32 + 12;
        for _ in 0..total {
            h.template_register(&draft("orders")).await.unwrap();
        }
        for _ in 0..(VERSION_RETAIN as u32 + 3) {
            h.template_register(&draft("sink")).await.unwrap();
        }
        let kept = h.template_versions("orders").await.unwrap();
        for v in [1, 3, 5, 7, 9] {
            assert!(kept.contains(&v), "v{v} is pinned: {kept:?}");
        }
        for v in [2, 4, 6, 8] {
            assert!(!kept.contains(&v), "v{v} pins nothing: {kept:?}");
        }
        assert!(
            h.template_versions("sink").await.unwrap().contains(&2),
            "a pin across ids"
        );
        assert_eq!(h.template_pins("other").await.unwrap().len(), 0);
    }

    /// Pruning re-checks labels under the delete's locks: a channel or launch
    /// added after the protected-set read keeps the version (#1168 R234).
    #[tokio::test]
    async fn pruning_keeps_a_version_labelled_after_the_protected_read() {
        use crate::serve::history::templates::{TemplateDraft, TemplateId};
        let h = MemoryHistory::new(Duration::from_secs(60));
        let draft = TemplateDraft {
            id: TemplateId::parse("orders").unwrap(),
            name: None,
            description: None,
            body: "version: 1\n".into(),
            format: crate::serve::load::ConfigFormat::Yaml,
            params: Default::default(),
            created_by: None,
            kind: crate::hub::TemplateKind::Pipeline,
        };
        for _ in 0..4 {
            h.template_register(&draft).await.unwrap();
        }
        h.template_set_tag("orders", "prod", 1, None).await.unwrap();
        h.template_launch("orders", 2, None, None).await.unwrap();
        h.template_launch("orders", 3, None, None).await.unwrap();
        for v in [1, 2, 3] {
            assert!(
                !h.template_prune_version("orders", v).await.unwrap(),
                "v{v}"
            );
        }
        assert!(h.template_prune_version("orders", 4).await.unwrap());
        assert_eq!(h.template_versions("orders").await.unwrap(), vec![3, 2, 1]);
        assert_eq!(h.template_tags("orders").await.unwrap()["prod"], 1);
    }

    #[test]
    fn template_references_pin_numbers_not_channels() {
        use crate::serve::history::templates::{
            Pin, change_references, pinned_versions, reference_pins,
        };
        use serde_json::json;
        let pins = reference_pins(&json!({
            "id": "a", "version": "3", "sink": "b", "sink_version": 4,
            "overlay": "c", "overlay_version": "prod"
        }));
        assert_eq!(
            pins,
            vec![
                Pin {
                    id: "a".into(),
                    version: 3
                },
                Pin {
                    id: "b".into(),
                    version: 4
                }
            ]
        );
        assert!(reference_pins(&json!({"id": "a"})).is_empty());
        assert_eq!(
            pinned_versions(&pins, "b").into_iter().collect::<Vec<_>>(),
            vec![4]
        );
        assert_eq!(
            change_references(&json!({"spec": {"template": {"id": "a"},
                "deliveries": [{"template": {"id": "b"}}, {"name": "x"}]}}))
            .len(),
            2
        );
        assert!(change_references(&json!({"config": "x"})).is_empty());
    }

    #[tokio::test]
    async fn a_degraded_history_prunes_nothing() {
        use crate::serve::history::fallback::FallbackHistory;
        use crate::serve::history::templates::{TemplateDraft, TemplateId, VERSION_RETAIN};
        let h = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        let draft = TemplateDraft {
            id: TemplateId::parse("orders").unwrap(),
            name: None,
            description: None,
            body: "version: 1\n".into(),
            format: crate::serve::load::ConfigFormat::Yaml,
            params: Default::default(),
            created_by: None,
            kind: crate::hub::TemplateKind::Pipeline,
        };
        for _ in 0..VERSION_RETAIN + 2 {
            h.template_register(&draft).await.unwrap();
        }
        let before = h.template_versions("orders").await.unwrap();
        h.mark_unreachable();
        let all: Vec<u32> = (1..=VERSION_RETAIN as u32 + 2).collect();
        assert!(h.prune_template_versions("orders", all).await.is_err());
        assert!(h.try_recover().await);
        assert_eq!(h.template_versions("orders").await.unwrap(), before);
    }

    #[tokio::test]
    async fn a_deleted_version_number_is_never_reused() {
        use crate::serve::history::templates::{TemplateDraft, TemplateId};
        let h = MemoryHistory::new(Duration::from_secs(60));
        let draft = TemplateDraft {
            id: TemplateId::parse("orders").unwrap(),
            name: None,
            description: None,
            body: "version: 1\n".into(),
            format: crate::serve::load::ConfigFormat::Yaml,
            params: Default::default(),
            created_by: None,
            kind: crate::hub::TemplateKind::Pipeline,
        };
        for _ in 0..2 {
            h.template_register(&draft).await.unwrap();
        }
        h.template_delete("orders", Some(2)).await.unwrap();
        assert_eq!(h.template_register(&draft).await.unwrap().version, 3);
        h.template_delete("orders", None).await.unwrap();
        assert_eq!(h.template_register(&draft).await.unwrap().version, 4);
    }

    #[tokio::test]
    async fn launches_and_channels_refuse_a_missing_version() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        assert!(matches!(
            h.template_launch("none", 1, None, None).await,
            Err(HistoryError::VersionNotFound { version: 1, .. })
        ));
        assert!(matches!(
            h.template_set_tag("none", "dev", 1, None).await,
            Err(HistoryError::VersionNotFound { version: 1, .. })
        ));
    }

    #[tokio::test]
    async fn deleting_the_last_version_cascades_like_a_whole_delete() {
        use crate::serve::history::templates::{
            DeprecationRecord, TemplateDraft, TemplateId, TemplateStatus,
        };
        let h = MemoryHistory::new(Duration::from_secs(60));
        let draft = TemplateDraft {
            id: TemplateId::parse("gone").unwrap(),
            name: None,
            description: None,
            body: "version: 1\n".into(),
            format: crate::serve::load::ConfigFormat::Yaml,
            params: Default::default(),
            created_by: None,
            kind: crate::hub::TemplateKind::Pipeline,
        };
        h.template_register(&draft).await.unwrap();
        h.template_set_tag("gone", "dev", 1, None).await.unwrap();
        h.template_tag_evidence
            .lock()
            .unwrap()
            .entry("gone".into())
            .or_default()
            .insert("dev".into(), (1, "r1".into()));
        let marker = DeprecationRecord {
            deprecated_at: Utc::now(),
            deprecated_by: None,
            reason: None,
        };
        h.template_set_deprecation("gone", Some(&marker))
            .await
            .unwrap();
        h.template_delete("gone", Some(1)).await.unwrap();
        assert!(h.template_deprecation("gone").await.unwrap().is_none());
        assert!(!h.template_tag_evidence.lock().unwrap().contains_key("gone"));
        h.template_register(&draft).await.unwrap();
        assert_ne!(
            h.template_state("gone").await.unwrap().status,
            TemplateStatus::Deprecated
        );
    }

    use super::*;
    use crate::serve::history::RunStatus;
    use std::collections::BTreeMap;

    fn rec(id: &str, status: RunStatus, submitted: DateTime<Utc>) -> RunRecord {
        let mut r = RunRecord::queued(id.into(), None, BTreeMap::new(), None, submitted);
        r.status = status;
        if status.is_terminal() {
            r.finished_at = Some(submitted);
        }
        r
    }

    #[tokio::test]
    async fn a_bare_id_cursor_resolves_its_boundary_run_whatever_the_filter_says() {
        // #1168 R417: the boundary run no longer matches the status filter; the
        // page must still continue after it, not start over.
        let h = MemoryHistory::new(Duration::from_secs(60));
        let t0 = Utc::now();
        for i in 0..4 {
            let r = rec(
                &format!("r{i}"),
                RunStatus::Failed,
                t0 + chrono::Duration::seconds(i),
            );
            h.upsert(&r).await.unwrap();
        }
        // r2 was the last row of the previous page, but is Completed now.
        let mut r2 = rec(
            "r2",
            RunStatus::Completed,
            t0 + chrono::Duration::seconds(2),
        );
        r2.finished_at = Some(t0);
        h.upsert(&r2).await.unwrap();
        let page = h
            .list(&ListFilter {
                status: vec![RunStatus::Failed],
                limit: 10,
                cursor: Some("r2".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let ids: Vec<&str> = page.runs.iter().map(|r| r.run_id.as_str()).collect();
        assert_eq!(ids, vec!["r1", "r0"], "continues after the boundary run");
        let unknown = h
            .list(&ListFilter {
                status: vec![RunStatus::Failed],
                limit: 10,
                cursor: Some("no-such-run".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(unknown.runs.len(), 3, "an unknown id is ignored, as in SQL");
    }

    #[tokio::test]
    async fn counts_follow_the_filter_and_ignore_the_page() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        let t0 = Utc::now();
        for (i, (status, by)) in [
            (RunStatus::Completed, Some("alice")),
            (RunStatus::Failed, Some("alice")),
            (RunStatus::Completed, Some("bob")),
            (RunStatus::Running, None),
        ]
        .into_iter()
        .enumerate()
        {
            let mut r = rec(
                &format!("r{i}"),
                status,
                t0 + chrono::Duration::seconds(i as i64),
            );
            r.submitted_by = by.map(str::to_string);
            h.upsert(&r).await.unwrap();
        }
        let all = h
            .count_by_status(&ListFilter {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            all,
            [("completed", 2), ("failed", 1), ("running", 1)]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect::<crate::serve::history::StatusCounts>()
        );
        let alice = ListFilter {
            submitted_by: Some("alice".into()),
            limit: 10,
            ..Default::default()
        };
        let page = h.list(&alice).await.unwrap();
        assert_eq!(page.runs.len(), 2);
        assert!(
            page.runs
                .iter()
                .all(|r| r.submitted_by.as_deref() == Some("alice"))
        );
        let counts = h.count_by_status(&alice).await.unwrap();
        assert_eq!(counts.get("completed"), Some(&1));
        assert_eq!(counts.get("failed"), Some(&1));
        assert_eq!(counts.len(), 2);
    }

    #[tokio::test]
    async fn change_counts_cover_every_matching_request() {
        use crate::serve::changes::{ChangeKind, ChangeListFilter, ChangeRequest, ChangeStatus};
        let h = MemoryHistory::new(Duration::from_secs(60));
        let now = Utc::now();
        for (i, (status, requester)) in [
            (ChangeStatus::Pending, "bob"),
            (ChangeStatus::Executed, "bob"),
            (ChangeStatus::Executed, "dave"),
        ]
        .into_iter()
        .enumerate()
        {
            h.change_upsert(&ChangeRequest {
                id: format!("c{i}"),
                kind: ChangeKind::Run,
                status,
                requester: requester.into(),
                requester_role: crate::serve::rbac::Role::Operator,
                reason: None,
                payload: serde_json::json!({}),
                plan: None,
                budget: None,
                required_approvals: 1,
                approvals: Vec::new(),
                rejection: None,
                created_at: now,
                updated_at: now,
                expires_at: now,
                run_id: None,
                template: None,
                error: None,
                tenant: None,
                trusted_config: false,
                caller_params: Default::default(),
                deferred: false,
            })
            .await
            .unwrap();
        }
        let all = h
            .change_counts(&ChangeListFilter {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(all.get("executed"), Some(&2));
        assert_eq!(all.get("pending"), Some(&1));
        let bob = h
            .change_counts(&ChangeListFilter {
                requester: Some("bob".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(bob.values().sum::<u64>(), 2);
    }

    #[tokio::test]
    async fn run_secrets_outlive_no_terminal_run() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        h.upsert(&rec("live", RunStatus::Pending, Utc::now()))
            .await
            .unwrap();
        h.upsert(&rec("done", RunStatus::Completed, Utc::now()))
            .await
            .unwrap();
        for id in ["live", "done", "fresh-orphan", "old-orphan"] {
            h.run_secrets_put(id, &format!("sealed-{id}"))
                .await
                .unwrap();
        }
        h.secrets().unwrap().get_mut("old-orphan").unwrap().1 =
            Utc::now() - crate::serve::history::RUN_SECRETS_ORPHAN_GRACE * 2;
        assert_eq!(h.run_secrets_purge_terminal().await.unwrap(), 2);
        assert_eq!(
            h.run_secrets_get("live").await.unwrap().as_deref(),
            Some("sealed-live")
        );
        assert!(h.run_secrets_get("fresh-orphan").await.unwrap().is_some());
        for gone in ["done", "old-orphan"] {
            assert!(h.run_secrets_get(gone).await.unwrap().is_none(), "{gone}");
        }
        h.run_secrets_delete("live").await.unwrap();
        assert!(h.run_secrets_get("live").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn upsert_then_get_roundtrips() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        let r = rec("a", RunStatus::Queued, Utc::now());
        h.upsert(&r).await.unwrap();
        assert_eq!(h.get("a").await.unwrap().unwrap().run_id, "a");
        assert!(h.get("missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn idempotency_fresh_replay_conflict() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        let w = Duration::from_secs(60);
        assert_eq!(
            h.claim_idempotency("k", "fp1", "run1", w).await.unwrap(),
            Claim::Fresh
        );
        // Same key + same fingerprint → replay the first run id.
        assert_eq!(
            h.claim_idempotency("k", "fp1", "run2", w).await.unwrap(),
            Claim::Replay("run1".into())
        );
        // Same key + different fingerprint → conflict.
        assert_eq!(
            h.claim_idempotency("k", "fp2", "run3", w).await.unwrap(),
            Claim::Conflict
        );
    }

    #[tokio::test]
    async fn an_idempotency_claim_keeps_its_request_digest() {
        let h = MemoryHistory::new(Duration::from_secs(60));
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

    #[tokio::test]
    async fn releasing_a_claim_frees_only_that_runs_key() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        let w = Duration::from_secs(60);
        h.claim_idempotency("k1", "fp", "run1", w).await.unwrap();
        h.claim_idempotency("k2", "fp", "run2", w).await.unwrap();
        h.release_idempotency("run1").await.unwrap();
        assert_eq!(
            h.claim_idempotency("k1", "fp", "run3", w).await.unwrap(),
            Claim::Fresh
        );
        assert_eq!(
            h.claim_idempotency("k2", "fp", "run4", w).await.unwrap(),
            Claim::Replay("run2".into())
        );
    }

    #[tokio::test]
    async fn expired_claim_is_reclaimable() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        // Zero window → any prior claim is immediately expired.
        let w = Duration::ZERO;
        assert_eq!(
            h.claim_idempotency("k", "fp1", "run1", w).await.unwrap(),
            Claim::Fresh
        );
        assert_eq!(
            h.claim_idempotency("k", "fp2", "run2", w).await.unwrap(),
            Claim::Fresh
        );
    }

    #[tokio::test]
    async fn delete_respects_terminal_state() {
        let h = MemoryHistory::new(Duration::from_secs(60));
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
    async fn delete_also_removes_matching_idem_claim() {
        // M8 (#146): deleting a run must drop its idempotency claim, so a later
        // replay of the key starts a fresh run instead of 404-ing on the
        // now-missing record until the claim self-expires.
        let h = MemoryHistory::new(Duration::from_secs(3600));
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
        // The key is free again → fresh run, not a replay of the deleted one.
        assert_eq!(
            h.claim_idempotency("k", "fp", "r2", w).await.unwrap(),
            Claim::Fresh
        );
    }

    #[tokio::test]
    async fn delete_keeps_claim_owned_by_a_newer_run() {
        // Guard: deleting an OLD run must not remove a claim a NEWER run owns.
        let h = MemoryHistory::new(Duration::from_secs(3600));
        h.claim_idempotency("k", "fp", "r1", Duration::from_secs(3600))
            .await
            .unwrap();
        // r2 re-claims the key (force the prior claim stale with a zero window).
        assert_eq!(
            h.claim_idempotency("k", "fp", "r2", Duration::ZERO)
                .await
                .unwrap(),
            Claim::Fresh
        );
        let mut r1 = RunRecord::queued(
            "r1".into(),
            None,
            BTreeMap::new(),
            Some("k".into()),
            Utc::now(),
        );
        r1.status = RunStatus::Completed;
        r1.finished_at = Some(Utc::now());
        h.upsert(&r1).await.unwrap();
        assert_eq!(h.delete("r1").await.unwrap(), DeleteOutcome::Deleted);
        // The claim still belongs to r2.
        assert_eq!(
            h.claim_idempotency("k", "fp", "r3", Duration::from_secs(3600))
                .await
                .unwrap(),
            Claim::Replay("r2".into())
        );
    }

    #[tokio::test]
    async fn list_orders_desc_and_paginates() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        let t0 = Utc::now();
        for (i, id) in ["a", "b", "c"].iter().enumerate() {
            h.upsert(&rec(
                id,
                RunStatus::Completed,
                t0 + chrono::Duration::seconds(i as i64),
            ))
            .await
            .unwrap();
        }
        // Newest first → c, b, a. Page size 2.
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
        // Next page from the cursor → a.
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
    }

    #[tokio::test]
    async fn list_filters_by_status_and_name() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        let mut r = rec("x", RunStatus::Failed, Utc::now());
        r.name = Some("nightly".into());
        h.upsert(&r).await.unwrap();
        h.upsert(&rec("y", RunStatus::Completed, Utc::now()))
            .await
            .unwrap();
        let only_failed = h
            .list(&ListFilter {
                status: vec![RunStatus::Failed],
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(only_failed.runs.len(), 1);
        assert_eq!(only_failed.runs[0].run_id, "x");
        // Name filter also works.
        let by_name = h
            .list(&ListFilter {
                name: Some("nightly".into()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(by_name.runs.len(), 1);
        assert_eq!(by_name.runs[0].run_id, "x");
    }

    #[tokio::test]
    async fn audit_record_list_filter_and_purge() {
        use crate::serve::history::{AuditEntry, AuditFilter};
        let h = MemoryHistory::new(Duration::from_secs(60));
        let now = Utc::now();
        let entry =
            |id: &str, principal: &str, action: &str, result: &str, ts: DateTime<Utc>| AuditEntry {
                id: id.into(),
                timestamp: ts,
                principal: principal.into(),
                role: "admin".into(),
                action: action.into(),
                run_id: None,
                config_fingerprint: None,
                source_ip: None,
                tenant: None,
                target: None,
                detail: None,
                result: result.into(),
            };
        h.record_audit(&entry(
            "1",
            "alice",
            "run.submit",
            "ok",
            now - chrono::Duration::seconds(2),
        ))
        .await
        .unwrap();
        h.record_audit(&entry(
            "2",
            "bob",
            "run.submit",
            "denied",
            now - chrono::Duration::seconds(1),
        ))
        .await
        .unwrap();
        h.record_audit(&entry("3", "alice", "run.cancel", "ok", now))
            .await
            .unwrap();

        // Newest first, no filter.
        let all = h
            .list_audit(&AuditFilter {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].id, "3", "newest first");

        // Filter by principal + action.
        let alice = h
            .list_audit(&AuditFilter {
                principal: Some("alice".into()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(alice.len(), 2);
        assert!(alice.iter().all(|e| e.principal == "alice"));

        let denied = h
            .list_audit(&AuditFilter {
                action: Some("run.submit".into()),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(denied.len(), 2);

        // Limit is honoured.
        let one = h
            .list_audit(&AuditFilter {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(one.len(), 1);

        // purge_expired(0) drops all audit records (every ts is "expired").
        h.purge_expired(Duration::ZERO).await.unwrap();
        let after = h
            .list_audit(&AuditFilter {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(after.is_empty(), "audit purge should clear expired entries");
    }

    fn catalog_update(src: &str, dst: &str, schema: Option<serde_json::Value>) -> CatalogUpdate {
        use crate::serve::history::catalog::{DatasetObservation, DatasetRole};
        CatalogUpdate {
            run_id: "r1".into(),
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![DatasetObservation {
                uri: src.into(),
                kind: "csv".into(),
                role: DatasetRole::Source,
                schema: schema.clone(),
                records: 10,
            }],
            sink: DatasetObservation {
                uri: dst.into(),
                kind: "jsonl".into(),
                role: DatasetRole::Sink,
                schema,
                records: 10,
            },
            column_lineage: None,
        }
    }

    #[tokio::test]
    async fn catalog_source_equal_sink_dedups_stats_and_self_loop() {
        // #466 L2: when a source URI canonicalizes to the sink's, the memory
        // backend must behave like the SQL backends — one stats point per
        // (id, recorded_at), and the resulting self-loop edge in `downstream`
        // only, not both lists.
        let h = MemoryHistory::new(Duration::from_secs(3600));
        let uri = "file:///same/path.jsonl";
        h.catalog_record(&catalog_update(uri, uri, None))
            .await
            .unwrap();

        let id = crate::serve::history::catalog::dataset_id(uri);
        let detail = h.catalog_get_dataset(&id).await.unwrap().expect("dataset");
        assert_eq!(
            detail.stats.len(),
            1,
            "source==sink id must record one stats point, not two"
        );
        assert_eq!(detail.downstream.len(), 1, "self-loop edge is downstream");
        assert!(
            detail.upstream.is_empty(),
            "a self-loop must not also appear as upstream"
        );
    }

    #[tokio::test]
    async fn config_snapshot_roundtrips_latest_wins() {
        use crate::serve::history::catalog::ConfigSnapshot;
        use std::collections::BTreeMap;
        let h = MemoryHistory::new(Duration::from_secs(60));
        assert!(
            h.catalog_last_config_snapshot("p").await.unwrap().is_none(),
            "no snapshot before any record"
        );
        let mk = |ver: &str| ConfigSnapshot {
            pipeline: "p".into(),
            recorded_at: Utc::now(),
            faucet_version: ver.into(),
            rows: BTreeMap::new(),
        };
        h.catalog_record_config_snapshot(&mk("1")).await.unwrap();
        h.catalog_record_config_snapshot(&mk("2")).await.unwrap();
        let got = h.catalog_last_config_snapshot("p").await.unwrap().unwrap();
        assert_eq!(got.faucet_version, "2", "latest-wins upsert");
        assert!(
            h.catalog_last_config_snapshot("other")
                .await
                .unwrap()
                .is_none(),
            "snapshots are keyed per pipeline"
        );
    }

    #[tokio::test]
    async fn catalog_record_accumulates_datasets_edges_and_timeline() {
        use serde_json::json;
        let h = MemoryHistory::new(Duration::from_secs(60));
        let schema_v1 = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
        let schema_v2 = json!({"type": "object", "properties": {"id": {"type": "integer"}, "email": {"type": "string"}}});

        h.catalog_record(&catalog_update(
            "csv://./in.csv",
            "jsonl://./out.jsonl",
            Some(schema_v1.clone()),
        ))
        .await
        .unwrap();
        // Same schema again → no new version.
        h.catalog_record(&catalog_update(
            "csv://./in.csv",
            "jsonl://./out.jsonl",
            Some(schema_v1),
        ))
        .await
        .unwrap();
        // Changed schema → second version with a diff.
        h.catalog_record(&catalog_update(
            "csv://./in.csv",
            "jsonl://./out.jsonl",
            Some(schema_v2),
        ))
        .await
        .unwrap();

        let page = h
            .catalog_list_datasets(&CatalogListFilter {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.datasets.len(), 2, "source + sink datasets");

        let src_id = catalog::dataset_id("csv://./in.csv");
        let detail = h.catalog_get_dataset(&src_id).await.unwrap().unwrap();
        assert_eq!(detail.dataset.runs, 3);
        assert_eq!(detail.dataset.total_records, 30);
        assert_eq!(
            detail.schema_timeline.len(),
            2,
            "identical schema deduped; change appended"
        );
        assert!(detail.schema_timeline[0].diff.is_none());
        assert!(detail.schema_timeline[1].diff.is_some());
        assert_eq!(detail.stats.len(), 3);
        assert_eq!(detail.downstream.len(), 1);
        assert!(detail.upstream.is_empty());
        assert_eq!(detail.downstream[0].runs, 3);

        // Lineage: one edge, whole graph == rooted graph.
        let all = h.catalog_lineage(None, 5).await.unwrap();
        assert_eq!(all.len(), 1);
        let rooted = h.catalog_lineage(Some(&src_id), 3).await.unwrap();
        assert_eq!(rooted.len(), 1);
        assert!(
            h.catalog_lineage(Some("missing"), 3)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(h.catalog_get_dataset("missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn purge_drops_expired_terminal_runs() {
        let h = MemoryHistory::new(Duration::from_secs(60));
        h.upsert(&rec(
            "old",
            RunStatus::Completed,
            Utc::now() - chrono::Duration::seconds(10),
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

    /// Poison `m` by panicking on another thread while holding it.
    fn poison<T: Send>(m: &std::sync::Mutex<T>) {
        std::thread::scope(|s| {
            let _ = s
                .spawn(|| {
                    let _guard = m.lock().unwrap();
                    panic!("poison the lock");
                })
                .join();
        });
        assert!(m.is_poisoned());
    }

    #[tokio::test]
    async fn a_poisoned_confirmation_lock_is_a_backend_error_and_confirm_settles() {
        let h = MemoryHistory::new(std::time::Duration::from_secs(3600));
        let n = h.trigger_edge_rise("q").await.unwrap().unwrap();
        h.trigger_edge_confirm("q", n).await.unwrap();
        assert_eq!(h.trigger_edge_pending("q").await.unwrap(), None);
        poison(&h.trigger_confirmed);
        for err in [
            h.trigger_edge_retract("q", n).await.unwrap_err(),
            h.trigger_edge_confirm("q", n).await.unwrap_err(),
            h.trigger_edge_pending("q").await.unwrap_err(),
        ] {
            assert!(err.to_string().contains("poisoned"), "{err}");
        }
        let g = MemoryHistory::new(std::time::Duration::from_secs(3600));
        poison(&g.trigger_edges);
        assert!(g.trigger_edge_confirm("q", 1).await.is_err());
        assert!(g.trigger_edge_pending("q").await.is_err());
    }

    #[tokio::test]
    async fn a_poisoned_lock_is_a_backend_error_not_a_panic() {
        use crate::serve::history::templates::{TemplateDraft, TemplateId};
        let h = MemoryHistory::new(std::time::Duration::from_secs(3600));
        poison(&h.trigger_edges);
        for err in [
            h.trigger_edge_rise("q").await.unwrap_err(),
            h.trigger_edge_rearm("q").await.unwrap_err(),
            h.trigger_edge_retract("q", 1).await.unwrap_err(),
        ] {
            assert!(err.to_string().contains("poisoned"), "{err}");
        }
        poison(&h.templates);
        let err = h
            .template_register(&TemplateDraft {
                id: TemplateId::parse("orders").unwrap(),
                name: None,
                description: None,
                body: "version: 1\n".into(),
                format: crate::serve::load::ConfigFormat::Yaml,
                params: Default::default(),
                created_by: None,
                kind: crate::hub::TemplateKind::Pipeline,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("poisoned"), "{err}");
    }

    #[tokio::test]
    async fn a_version_deprecation_round_trips_skips_newest_and_cascades() {
        use crate::serve::history::templates::{DeprecationRecord, TemplateDraft, TemplateId};
        let h = MemoryHistory::new(std::time::Duration::from_secs(3600));
        for _ in 0..3 {
            h.template_register(&TemplateDraft {
                id: TemplateId::parse("orders").unwrap(),
                name: Some("orders".into()),
                description: None,
                body: "version: 1\nname: orders\n".into(),
                format: crate::serve::load::ConfigFormat::Yaml,
                params: Default::default(),
                created_by: None,
                kind: crate::hub::TemplateKind::Pipeline,
            })
            .await
            .unwrap();
        }
        let marker = DeprecationRecord {
            deprecated_at: Utc::now(),
            deprecated_by: None,
            reason: Some("bad build".into()),
        };
        h.template_set_version_deprecation("orders", 3, Some(&marker))
            .await
            .unwrap();
        h.template_set_version_deprecation("orders", 1, Some(&marker))
            .await
            .unwrap();
        let st = h.template_state("orders").await.unwrap();
        assert_eq!(st.newest, Some(2));
        assert_eq!(
            st.deprecated_versions
                .iter()
                .map(|d| d.version)
                .collect::<Vec<_>>(),
            vec![3, 1]
        );
        assert!(st.version_deprecation(3).is_some() && st.version_deprecation(2).is_none());

        h.template_set_version_deprecation("orders", 1, None)
            .await
            .unwrap();
        h.template_delete("orders", Some(3)).await.unwrap();
        assert!(
            h.template_version_deprecations("orders")
                .await
                .unwrap()
                .is_empty()
        );
        h.template_set_version_deprecation("orders", 2, Some(&marker))
            .await
            .unwrap();
        h.template_set_version_deprecation("nope", 1, None)
            .await
            .unwrap();
        h.template_delete("orders", None).await.unwrap();
        assert!(
            h.template_version_deprecations("orders")
                .await
                .unwrap()
                .is_empty()
        );
    }
}
