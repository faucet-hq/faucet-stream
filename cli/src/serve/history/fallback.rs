//! Degradation wrapper around a persistent run-history backend (Phase 5 of
//! #127). While the primary (Postgres/SQLite) backend is healthy, every call
//! goes to it. A call that fails because the backend is **unreachable** (a
//! refused/dropped connection, a pool timeout, an I/O error) is retried a few
//! times; if it still fails — or the backend could not be reached at startup —
//! the wrapper flips to **degraded**: it logs once, sets the
//! `faucet_serve_history_degraded` gauge and surfaces `503` on `/readyz` via
//! [`RunHistory::degraded`]. Any other failure (a constraint, a decode error,
//! lock contention that outlived the busy timeout) is returned to the caller
//! and never trips the wrapper (#789 SERVE-04).
//!
//! While degraded, run records, logs, audit, catalog and usage are served from
//! an in-memory store so runs keep going; templates, tenants, connections,
//! change requests, trigger edges and lease heartbeats fail with
//! [`HistoryError::Degraded`] (`503`) instead, because an empty store would
//! answer them wrongly. [`FallbackHistory::try_recover`] probes the primary on
//! every lease tick — connecting it first when it was unreachable at startup —
//! and leaves degraded mode when it answers. Data written to memory while
//! degraded is not migrated back.

use super::memory::MemoryHistory;
use super::{
    AuditEntry, AuditFilter, Claim, DeleteOutcome, HistoryError, InstanceHeartbeat, InstanceRecord,
    ListFilter, ListPage, ReclaimReport, RunHistory, RunRecord, RunStatus,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Calls made against the primary for one request when it is unreachable.
const PRIMARY_ATTEMPTS: u32 = 3;
/// First retry delay; later ones grow ×4.
const RETRY_BASE: Duration = Duration::from_millis(50);
/// How long a saturated pool's acquire timeouts are taken for load rather
/// than an outage, counted from the primary's last successful call. A
/// database that stops answering keeps every connection checked out, so
/// saturation alone cannot tell the two apart; silence this long can.
pub const SATURATION_GRACE: Duration = Duration::from_secs(30);

tokio::task_local! {
    static CALL_BOUND: Duration;
}

/// Run `work` with every call it makes to a persistent backend bounded by
/// `bound`: a call that has not answered by then fails with a transient
/// error instead of waiting. The caller sees an error, never a dropped
/// future, so work that queues and retries stays whole. A call cut this way
/// does not put the wrapper into degraded mode.
pub async fn with_call_bound<F: std::future::Future>(bound: Duration, work: F) -> F::Output {
    CALL_BOUND.scope(bound, work).await
}

fn call_bound() -> Option<Duration> {
    CALL_BOUND.try_with(|bound| *bound).ok()
}

fn timed_out(bound: Duration) -> HistoryError {
    crate::serve::metrics::record_history_call_timeout();
    HistoryError::BackendClassified {
        message: format!(
            "the run-history backend did not answer within {}ms",
            bound.as_millis()
        ),
        transience: super::Transience::Transient,
    }
}

/// Opens the persistent backend; retried from the lease tick when it was
/// unreachable at startup.
pub type PrimaryConnector = Box<
    dyn Fn() -> futures::future::BoxFuture<'static, Result<Box<dyn RunHistory>, HistoryError>>
        + Send
        + Sync,
>;

pub struct FallbackHistory {
    /// Persistent backend; unset while it has never been reached.
    primary: std::sync::OnceLock<Box<dyn RunHistory>>,
    /// Reconnects a primary that was unreachable at startup. Without one the
    /// in-memory store is authoritative.
    connector: Option<PrimaryConnector>,
    fallback: MemoryHistory,
    degraded: AtomicBool,
    /// Moves on every switch between the primary and the fallback.
    transitions: AtomicU64,
    /// `"postgres"` / `"sqlite"` — for log + metric context.
    label: &'static str,
    /// Base of [`last_ok_ms`](Self::last_ok_ms).
    epoch: std::time::Instant,
    /// Milliseconds after `epoch` of the primary's last successful call.
    last_ok_ms: std::sync::atomic::AtomicU64,
    /// See [`SATURATION_GRACE`].
    saturation_grace: Duration,
    /// When this process found the backend unreachable.
    since: std::sync::Mutex<Option<DateTime<Utc>>>,
}

impl FallbackHistory {
    /// Wrap a healthy primary backend.
    pub fn healthy(
        primary: Box<dyn RunHistory>,
        idem_retention: Duration,
        label: &'static str,
    ) -> Self {
        let cell = std::sync::OnceLock::new();
        let _ = cell.set(primary);
        Self {
            primary: cell,
            connector: None,
            fallback: MemoryHistory::new(idem_retention),
            degraded: AtomicBool::new(false),
            transitions: AtomicU64::new(0),
            label,
            epoch: std::time::Instant::now(),
            last_ok_ms: std::sync::atomic::AtomicU64::new(0),
            saturation_grace: SATURATION_GRACE,
            since: std::sync::Mutex::new(None),
        }
    }

    /// Override [`SATURATION_GRACE`] (tests, and operators who know their
    /// database's slowest legitimate call).
    #[must_use]
    pub fn with_saturation_grace(mut self, grace: Duration) -> Self {
        self.saturation_grace = grace;
        self
    }

    /// Record that the primary just answered.
    fn note_ok(&self) {
        let ms = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last_ok_ms.fetch_max(ms, Ordering::AcqRel);
    }

    /// Whether the primary answered a call within the saturation grace.
    fn answered_recently(&self) -> bool {
        let last = Duration::from_millis(self.last_ok_ms.load(Ordering::Acquire));
        self.epoch.elapsed().saturating_sub(last) <= self.saturation_grace
    }

    /// Start already degraded with no way back: the in-memory store is the
    /// only, and authoritative, store.
    pub fn degraded_at_startup(idem_retention: Duration, label: &'static str) -> Self {
        crate::serve::metrics::set_history_degraded(true);
        Self {
            primary: std::sync::OnceLock::new(),
            connector: None,
            fallback: MemoryHistory::new(idem_retention),
            degraded: AtomicBool::new(true),
            transitions: AtomicU64::new(0),
            label,
            epoch: std::time::Instant::now(),
            last_ok_ms: std::sync::atomic::AtomicU64::new(0),
            saturation_grace: SATURATION_GRACE,
            since: std::sync::Mutex::new(Some(Utc::now())),
        }
    }

    /// Start degraded because the primary was unreachable at startup, and
    /// keep trying `connector` from [`try_recover`](Self::try_recover). Until
    /// it connects, shared state (templates, tenants, …) and idempotency fail
    /// with `503` rather than being served from the empty memory store.
    pub fn connecting(
        connector: PrimaryConnector,
        idem_retention: Duration,
        label: &'static str,
    ) -> Self {
        crate::serve::metrics::set_history_degraded(true);
        Self {
            primary: std::sync::OnceLock::new(),
            connector: Some(connector),
            fallback: MemoryHistory::new(idem_retention),
            degraded: AtomicBool::new(true),
            transitions: AtomicU64::new(0),
            label,
            epoch: std::time::Instant::now(),
            last_ok_ms: std::sync::atomic::AtomicU64::new(0),
            saturation_grace: SATURATION_GRACE,
            since: std::sync::Mutex::new(Some(Utc::now())),
        }
    }

    fn is_degraded(&self) -> bool {
        self.primary.get().is_none() || self.degraded.load(Ordering::Acquire)
    }

    /// Whether the in-memory store is the only store there will ever be.
    fn memory_only(&self) -> bool {
        self.primary.get().is_none() && self.connector.is_none()
    }

    fn unavailable(&self) -> HistoryError {
        HistoryError::Degraded(format!(
            "the {} run-history backend is unreachable; retry once it recovers",
            self.label
        ))
    }

    /// While degraded, ask the primary for a no-op write; when it takes it,
    /// leave degraded mode. Returns whether the wrapper recovered.
    pub async fn try_recover(&self) -> bool {
        if !self.degraded.load(Ordering::Acquire) {
            return false;
        }
        let p = match (self.primary.get(), &self.connector) {
            (Some(p), _) => p,
            (None, Some(connect)) => match connect().await {
                Ok(p) => {
                    p.set_file_pins(self.fallback.file_pins());
                    self.primary.get_or_init(|| p)
                }
                Err(e) => {
                    tracing::debug!(backend = self.label, error = %e, "run-history backend still unreachable");
                    return false;
                }
            },
            (None, None) => return false,
        };
        let probe = p.probe_write();
        let answered = match call_bound() {
            Some(bound) => matches!(tokio::time::timeout(bound, probe).await, Ok(Ok(()))),
            None => probe.await.is_ok(),
        };
        if !answered {
            return false;
        }
        self.note_ok();
        self.leave_degraded();
        true
    }

    fn leave_degraded(&self) {
        if self.degraded.swap(false, Ordering::AcqRel) {
            self.transitions.fetch_add(1, Ordering::SeqCst);
            tracing::warn!(
                backend = self.label,
                "run-history backend reachable again; leaving degraded mode"
            );
            crate::serve::metrics::set_history_degraded(false);
        }
        *self.since.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn mark_since(&self) {
        let mut since = self.since.lock().unwrap_or_else(|e| e.into_inner());
        since.get_or_insert_with(Utc::now);
    }

    /// Whether `err` means the primary is down. An acquire timeout while every
    /// pooled connection is checked out, with the primary still answering
    /// other calls within [`SATURATION_GRACE`], is saturation: the caller sees
    /// an ordinary error and the server stays out of degraded mode. Any other
    /// connectivity failure — and an acquire timeout once the primary has gone
    /// quiet for longer than the grace, as it does when every connection hangs
    /// on a database that stopped answering — trips.
    fn should_trip(&self, err: &HistoryError) -> bool {
        if !err.is_unreachable() {
            return false;
        }
        let saturated = err.is_pool_timeout()
            && self.primary.get().is_some_and(|p| p.pool_saturated())
            && self.answered_recently();
        !saturated
    }

    /// Enter degraded mode as a refused call to the primary would. For tests
    /// that need an unreachable history over a real backend.
    #[doc(hidden)]
    pub fn mark_unreachable(&self) {
        self.trip(&HistoryError::Unreachable("marked unreachable".into()));
    }

    /// Record a primary-backend failure and flip to degraded (log + metric once).
    fn trip(&self, err: &HistoryError) {
        self.mark_since();
        if !self.degraded.swap(true, Ordering::AcqRel) {
            // Before the failed call falls through to the fallback, so a reader
            // that sees its answer also sees the new generation (#1168, R409).
            self.transitions.fetch_add(1, Ordering::SeqCst);
            tracing::error!(
                backend = self.label,
                error = %err,
                "run-history backend failed; falling back to in-memory store (DEGRADED — \
                 persisted run records are no longer served; /readyz now reports 503)"
            );
            crate::serve::metrics::set_history_degraded(true);
        }
    }
}

/// Run `$call` against the primary, retrying a connectivity failure a few
/// times with a short backoff. Any other failure is returned at once.
macro_rules! primary {
    ($self:ident, $primary:ident => $pcall:expr) => {{
        let $primary = $self.primary.get().expect("primary checked by the caller");
        let attempts = async {
            let mut attempt = 1u32;
            loop {
                match $pcall.await {
                    Err(e) if e.is_unreachable() && attempt < PRIMARY_ATTEMPTS => {
                        #[allow(clippy::disallowed_methods)] // history-store reconnect backoff
                        tokio::time::sleep(RETRY_BASE * 4u32.pow(attempt - 1)).await;
                        attempt += 1;
                    }
                    other => {
                        if !matches!(&other, Err(e) if e.is_unreachable()) {
                            $self.note_ok();
                        }
                        break other;
                    }
                }
            }
        };
        match call_bound() {
            Some(bound) => match tokio::time::timeout(bound, attempts).await {
                Ok(answer) => answer,
                Err(_) => Err(timed_out(bound)),
            },
            None => attempts.await,
        }
    }};
}

/// [`primary!`] for a statement that is not idempotent (`n = n + 1`, a grant,
/// a give-back): only an acquire timeout is retried, because no connection was
/// taken and nothing was sent. Any other connectivity error may have arrived
/// after the statement committed, so it is returned as it is, never replayed
/// (#1190, SERVE-HIST-L8).
macro_rules! primary_once {
    ($self:ident, $primary:ident => $pcall:expr) => {{
        let $primary = $self.primary.get().expect("primary checked by the caller");
        let attempts = async {
            let mut attempt = 1u32;
            loop {
                match $pcall.await {
                    Err(e) if e.is_pool_timeout() && attempt < PRIMARY_ATTEMPTS => {
                        #[allow(clippy::disallowed_methods)] // history-store reconnect backoff
                        tokio::time::sleep(RETRY_BASE * 4u32.pow(attempt - 1)).await;
                        attempt += 1;
                    }
                    other => {
                        if !matches!(&other, Err(e) if e.is_unreachable()) {
                            $self.note_ok();
                        }
                        break other;
                    }
                }
            }
        };
        match call_bound() {
            Some(bound) => match tokio::time::timeout(bound, attempts).await {
                Ok(answer) => answer,
                Err(_) => Err(timed_out(bound)),
            },
            None => attempts.await,
        }
    }};
}

/// [`strict!`] over [`primary_once!`]. An ambiguous connectivity error is
/// returned to the caller without tripping the history: one dropped
/// connection after a commit must not flip the whole server to degraded (the
/// retries that used to absorb it are exactly what cannot be used here). The
/// next ordinary call, or the recovery probe, trips it if the primary is
/// really down. Counted in `faucet_serve_history_ambiguous_total{op}`.
macro_rules! strict_once {
    ($self:ident, $op:literal, $primary:ident => $pcall:expr, $fb:ident => $fcall:expr) => {{
        if $self.memory_only() {
            let $fb = &$self.fallback;
            return $fcall.await;
        }
        if $self.is_degraded() {
            return Err($self.unavailable());
        }
        match primary_once!($self, $primary => $pcall) {
            Ok(v) => Ok(v),
            Err(e) if e.is_pool_timeout() && $self.should_trip(&e) => {
                $self.trip(&e);
                Err($self.unavailable())
            }
            Err(e) => {
                if e.is_unreachable() {
                    crate::serve::metrics::history_ambiguous($op);
                }
                Err(e)
            }
        }
    }};
}

/// Run-record, log, audit, catalog and usage traffic: served by the primary
/// while it is healthy. Only a connectivity failure that survives the retries
/// trips the wrapper, after which the in-memory fallback serves the call (and
/// later ones until the primary answers a recovery probe). Any other error is
/// the caller's.
macro_rules! via {
    ($self:ident, $primary:ident => $pcall:expr, $fb:ident => $fcall:expr) => {{
        if !$self.is_degraded() && $self.primary.get().is_some() {
            match primary!($self, $primary => $pcall) {
                Ok(v) => return Ok(v),
                Err(e) if $self.should_trip(&e) => $self.trip(&e),
                Err(e) => return Err(e),
            }
        }
        let $fb = &$self.fallback;
        $fcall.await
    }};
}

/// Shared state that must never be served from the empty in-memory store —
/// templates, tenants, connections, change requests, trigger edges — and the
/// lease heartbeats whose memory no-op would hide that this instance can no
/// longer renew: these fail with [`HistoryError::Degraded`] while the primary
/// is unreachable — including a primary that was unreachable at startup and
/// is still being reconnected. Only a wrapper built without any primary uses
/// the in-memory store as its (authoritative) store.
macro_rules! strict {
    ($self:ident, $primary:ident => $pcall:expr, $fb:ident => $fcall:expr) => {{
        if $self.memory_only() {
            let $fb = &$self.fallback;
            return $fcall.await;
        }
        if $self.is_degraded() {
            return Err($self.unavailable());
        }
        match primary!($self, $primary => $pcall) {
            Ok(v) => Ok(v),
            Err(e) if $self.should_trip(&e) => {
                $self.trip(&e);
                Err($self.unavailable())
            }
            Err(e) => Err(e),
        }
    }};
}

#[async_trait]
impl RunHistory for FallbackHistory {
    async fn db_now(&self) -> Result<chrono::DateTime<chrono::Utc>, HistoryError> {
        via!(self, p => p.db_now(), f => f.db_now())
    }
    fn set_file_pins(&self, pins: Vec<super::templates::Pin>) {
        if let Some(p) = self.primary.get() {
            p.set_file_pins(pins.clone());
        }
        self.fallback.set_file_pins(pins);
    }
    fn file_pins(&self) -> Vec<super::templates::Pin> {
        self.fallback.file_pins()
    }
    async fn claim_idempotency(
        &self,
        key: &str,
        fingerprint: &str,
        run_id: &str,
        window: Duration,
    ) -> Result<Claim, HistoryError> {
        // Idempotency is correctness-critical, so it does NOT use the generic
        // `via!` fall-through. While the primary is healthy it is the
        // authoritative claim store; its first error trips degraded.
        if !self.is_degraded() && self.primary.get().is_some() {
            match primary!(self, p => p.claim_idempotency(key, fingerprint, run_id, window)) {
                Ok(v) => return Ok(v),
                Err(e) if self.should_trip(&e) => self.trip(&e),
                Err(e) => return Err(e),
            }
        }
        // Tripped from a healthy primary: the in-memory fallback cannot see
        // claims persisted to the primary before the trip, so serving a `Fresh`
        // from memory could duplicate a run the primary already claimed.
        // Fail closed — reject idempotent submissions while degraded rather than
        // risk a silent duplicate (#146 M5). A submission with no idempotency
        // key never reaches here. A primary still being reconnected may hold
        // claims from before this process started, so it fails closed too;
        // only a wrapper with no primary at all serves claims from memory.
        if !self.memory_only() {
            return Err(HistoryError::Degraded(
                "idempotency unavailable: the run-history backend is degraded; retry once it \
                 recovers, or resubmit without an idempotency key"
                    .into(),
            ));
        }
        self.fallback
            .claim_idempotency(key, fingerprint, run_id, window)
            .await
    }

    async fn upsert(&self, rec: &RunRecord) -> Result<(), HistoryError> {
        via!(self, p => p.upsert(rec), f => f.upsert(rec))
    }

    async fn lease_lost(&self, run_id: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.lease_lost(run_id), f => f.lease_lost(run_id))
    }

    async fn leases_lost(
        &self,
        keys: &[super::LeaseKey],
    ) -> Result<Vec<super::LeaseKey>, HistoryError> {
        strict!(self, p => p.leases_lost(keys), f => f.leases_lost(keys))
    }
    async fn lease_lost_claimed(
        &self,
        run_id: &str,
        claim: Option<&super::ClaimToken>,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.lease_lost_claimed(run_id, claim), f => f.lease_lost_claimed(run_id, claim))
    }
    async fn shard_lease_lost_claimed(
        &self,
        run_id: &str,
        shard_id: &str,
        claim: Option<&super::ClaimToken>,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.shard_lease_lost_claimed(run_id, shard_id, claim), f => f.shard_lease_lost_claimed(run_id, shard_id, claim))
    }
    async fn claims_held(&self) -> Result<Vec<super::HeldClaim>, HistoryError> {
        strict!(self, p => p.claims_held(), f => f.claims_held())
    }
    async fn get_authoritative(&self, id: &str) -> Result<Option<RunRecord>, HistoryError> {
        strict!(self, p => p.get(id), f => f.get(id))
    }
    async fn insert_new_confirming(
        &self,
        rec: &RunRecord,
        idem_key: Option<&str>,
    ) -> Result<super::AdmitOutcome, HistoryError> {
        strict!(self, p => p.insert_new_confirming(rec, idem_key), f => f.insert_new_confirming(rec, idem_key))
    }
    async fn idempotency_set_digest(
        &self,
        key: &str,
        run_id: &str,
        digest: &str,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.idempotency_set_digest(key, run_id, digest), f => f.idempotency_set_digest(key, run_id, digest))
    }
    async fn idempotency_by_digest(
        &self,
        key: &str,
        digest: &str,
        window: Duration,
    ) -> Result<Option<String>, HistoryError> {
        strict!(self, p => p.idempotency_by_digest(key, digest, window), f => f.idempotency_by_digest(key, digest, window))
    }
    async fn claim_idempotency_confirmed(
        &self,
        key: &str,
        fingerprint: &str,
        run_id: &str,
        window: Duration,
        policy: super::InDoubtPolicy,
    ) -> Result<Claim, HistoryError> {
        // As `claim_idempotency`: never served from the empty memory store
        // while the primary is unreachable.
        if !self.is_degraded() && self.primary.get().is_some() {
            match primary!(self, p => p.claim_idempotency_confirmed(key, fingerprint, run_id, window, policy))
            {
                Ok(v) => return Ok(v),
                Err(e) if self.should_trip(&e) => self.trip(&e),
                Err(e) => return Err(e),
            }
        }
        if !self.memory_only() {
            return Err(HistoryError::Degraded(
                "idempotency unavailable: the run-history backend is degraded; retry once it \
                 recovers, or resubmit without an idempotency key"
                    .into(),
            ));
        }
        self.fallback
            .claim_idempotency_confirmed(key, fingerprint, run_id, window, policy)
            .await
    }
    fn sweep_blocked(&self) -> Vec<super::BlockedParent> {
        self.primary
            .get()
            .map(|p| p.sweep_blocked())
            .unwrap_or_default()
    }

    async fn shard_lease_lost(&self, run_id: &str, shard_id: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.shard_lease_lost(run_id, shard_id), f => f.shard_lease_lost(run_id, shard_id))
    }

    async fn upsert_coordinated(&self, rec: &RunRecord) -> Result<(), HistoryError> {
        strict!(self, p => p.upsert_coordinated(rec), f => f.upsert_coordinated(rec))
    }

    async fn insert_new(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        // The admission write of a run: never kept in memory only (#1050).
        strict!(self, p => p.insert_new(rec), f => f.insert_new(rec))
    }

    async fn get(&self, id: &str) -> Result<Option<RunRecord>, HistoryError> {
        via!(self, p => p.get(id), f => f.get(id))
    }

    async fn list(&self, filter: &ListFilter) -> Result<ListPage, HistoryError> {
        via!(self, p => p.list(filter), f => f.list(filter))
    }

    async fn count_by_status(
        &self,
        filter: &ListFilter,
    ) -> Result<crate::serve::history::StatusCounts, HistoryError> {
        via!(self, p => p.count_by_status(filter), f => f.count_by_status(filter))
    }

    async fn delete(&self, id: &str) -> Result<DeleteOutcome, HistoryError> {
        via!(self, p => p.delete(id), f => f.delete(id))
    }

    async fn purge_expired(&self, retain_for: Duration) -> Result<usize, HistoryError> {
        via!(self, p => p.purge_expired(retain_for), f => f.purge_expired(retain_for))
    }

    async fn release_idempotency(&self, run_id: &str) -> Result<(), HistoryError> {
        via!(self, p => p.release_idempotency(run_id), f => f.release_idempotency(run_id))
    }

    async fn recover_orphans(&self) -> Result<usize, HistoryError> {
        via!(self, p => p.recover_orphans(), f => f.recover_orphans())
    }

    async fn repair_labels(&self, limit: usize) -> Result<usize, HistoryError> {
        via!(self, p => p.repair_labels(limit), f => f.repair_labels(limit))
    }

    async fn renew_leases(&self) -> Result<usize, HistoryError> {
        strict!(self, p => p.renew_leases(), f => f.renew_leases())
    }

    async fn renew_leases_except(&self, skip: &[String]) -> Result<usize, HistoryError> {
        strict!(self, p => p.renew_leases_except(skip), f => f.renew_leases_except(skip))
    }

    async fn recover_orphans_of_peers(&self, forgotten: &[String]) -> Result<usize, HistoryError> {
        strict!(self, p => p.recover_orphans_of_peers(forgotten), f => f.recover_orphans_of_peers(forgotten))
    }

    async fn finalize_status_owned(
        &self,
        run_id: &str,
        status: RunStatus,
        finished_at: DateTime<Utc>,
        error: Option<String>,
        fence: super::Fence<'_>,
        datasets: &[super::DatasetWrite],
    ) -> Result<Option<RunRecord>, HistoryError> {
        strict!(
            self,
            p => p.finalize_status_owned(run_id, status, finished_at, error.clone(), fence, datasets),
            f => f.finalize_status_owned(run_id, status, finished_at, error.clone(), fence, datasets)
        )
    }

    async fn claim_pending(
        &self,
        limit: usize,
        pools: &[String],
    ) -> Result<Vec<RunRecord>, HistoryError> {
        strict!(self, p => p.claim_pending(limit, pools), f => f.claim_pending(limit, pools))
    }
    async fn pending_by_pool(&self) -> Result<Vec<(String, usize)>, HistoryError> {
        strict!(self, p => p.pending_by_pool(), f => f.pending_by_pool())
    }
    async fn stranded_pending(
        &self,
        served: &[String],
        before: DateTime<Utc>,
    ) -> Result<Vec<RunRecord>, HistoryError> {
        strict!(self, p => p.stranded_pending(served, before), f => f.stranded_pending(served, before))
    }
    async fn fail_pending(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        strict!(self, p => p.fail_pending(rec), f => f.fail_pending(rec))
    }
    async fn reclaim_orphans(&self, max_attempts: u32) -> Result<ReclaimReport, HistoryError> {
        strict!(self, p => p.reclaim_orphans(max_attempts), f => f.reclaim_orphans(max_attempts))
    }
    async fn release_owned(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        strict!(self, p => p.release_owned(rec), f => f.release_owned(rec))
    }
    async fn finalize_owned(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        strict!(self, p => p.finalize_owned(rec), f => f.finalize_owned(rec))
    }
    async fn finalize_owned_with(
        &self,
        rec: &RunRecord,
        datasets: &[super::DatasetWrite],
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.finalize_owned_with(rec, datasets), f => f.finalize_owned_with(rec, datasets))
    }
    async fn finalize_sharded_parent(
        &self,
        run_id: &str,
        status: RunStatus,
        finished_at: DateTime<Utc>,
        error: Option<String>,
    ) -> Result<bool, HistoryError> {
        strict!(
            self,
            p => p.finalize_sharded_parent(run_id, status, finished_at, error.clone()),
            f => f.finalize_sharded_parent(run_id, status, finished_at, error.clone())
        )
    }
    fn durable_completion_callbacks(&self) -> bool {
        self.primary
            .get()
            .is_none_or(|history| history.durable_completion_callbacks())
    }

    async fn claim_completion_callback(
        &self,
    ) -> Result<Option<crate::serve::callback::ClaimedCompletion>, HistoryError> {
        strict!(self, p => p.claim_completion_callback(), f => f.claim_completion_callback())
    }

    async fn claim_completion_callback_excluding(
        &self,
        busy_hosts: &[String],
    ) -> Result<Option<crate::serve::callback::ClaimedCompletion>, HistoryError> {
        strict!(self, p => p.claim_completion_callback_excluding(busy_hosts), f => f.claim_completion_callback_excluding(busy_hosts))
    }

    async fn settle_completion_callback(
        &self,
        id: &str,
        claim: &str,
        outcome: &crate::serve::callback::CompletionOutcome,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.settle_completion_callback(id, claim, outcome), f => f.settle_completion_callback(id, claim, outcome))
    }

    async fn completion_callback_status(
        &self,
        id: &str,
    ) -> Result<Option<crate::serve::callback::CompletionStatus>, HistoryError> {
        strict!(self, p => p.completion_callback_status(id), f => f.completion_callback_status(id))
    }

    async fn withdraw_pending(&self, run_id: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.withdraw_pending(run_id), f => f.withdraw_pending(run_id))
    }

    async fn cancel_pending(&self, run_id: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.cancel_pending(run_id), f => f.cancel_pending(run_id))
    }
    async fn request_cancel(&self, run_id: &str) -> Result<(), HistoryError> {
        strict!(self, p => p.request_cancel(run_id), f => f.request_cancel(run_id))
    }
    async fn pending_cancellations(&self) -> Result<Vec<String>, HistoryError> {
        strict!(self, p => p.pending_cancellations(), f => f.pending_cancellations())
    }
    async fn heartbeat_instance(&self, beat: &InstanceHeartbeat) -> Result<(), HistoryError> {
        strict!(self, p => p.heartbeat_instance(beat), f => f.heartbeat_instance(beat))
    }
    async fn live_instances(&self, ttl: Duration) -> Result<Vec<InstanceRecord>, HistoryError> {
        via!(self, p => p.live_instances(ttl), f => f.live_instances(ttl))
    }

    // ── Source shards (Mode B, #230) ─────────────────────────────────────────

    async fn start_owned(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        strict!(self, p => p.start_owned(rec), f => f.start_owned(rec))
    }
    async fn coordinate_shards(
        &self,
        sharded: &RunRecord,
        shards: &[super::ShardInsert],
    ) -> Result<super::CoordinateOutcome, HistoryError> {
        strict!(
            self,
            p => p.coordinate_shards(sharded, shards),
            f => f.coordinate_shards(sharded, shards)
        )
    }
    async fn cancel_flagged_shards(&self) -> Result<usize, HistoryError> {
        strict!(self, p => p.cancel_flagged_shards(), f => f.cancel_flagged_shards())
    }
    async fn insert_shards(
        &self,
        run_id: &str,
        shards: &[crate::serve::history::ShardInsert],
    ) -> Result<usize, HistoryError> {
        strict!(self, p => p.insert_shards(run_id, shards), f => f.insert_shards(run_id, shards))
    }
    async fn claim_shards(
        &self,
        limit: usize,
        pools: &[String],
    ) -> Result<Vec<crate::serve::history::ClaimedShard>, HistoryError> {
        strict!(self, p => p.claim_shards(limit, pools), f => f.claim_shards(limit, pools))
    }
    async fn renew_shard_leases(&self) -> Result<usize, HistoryError> {
        strict!(self, p => p.renew_shard_leases(), f => f.renew_shard_leases())
    }
    async fn reclaim_shards(&self, max_attempts: u32) -> Result<ReclaimReport, HistoryError> {
        strict!(self, p => p.reclaim_shards(max_attempts), f => f.reclaim_shards(max_attempts))
    }
    async fn finalize_shard(
        &self,
        run_id: &str,
        shard_id: &str,
        outcome: super::ShardOutcome,
        fence: super::Fence<'_>,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.finalize_shard(run_id, shard_id, outcome, fence), f => f.finalize_shard(run_id, shard_id, outcome, fence))
    }
    async fn finalize_shard_with(
        &self,
        run_id: &str,
        shard_id: &str,
        outcome: super::ShardOutcome,
        fence: super::Fence<'_>,
        datasets: &[super::DatasetWrite],
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.finalize_shard_with(run_id, shard_id, outcome, fence, datasets), f => f.finalize_shard_with(run_id, shard_id, outcome, fence, datasets))
    }

    // ── Dataset-update events (#1184) ────────────────────────────────────────

    async fn dataset_events_after(
        &self,
        datasets: &[String],
        scope: &super::EventScope,
        after: i64,
        limit: usize,
    ) -> Result<Vec<super::DatasetEvent>, HistoryError> {
        strict!(self, p => p.dataset_events_after(datasets, scope, after, limit), f => f.dataset_events_after(datasets, scope, after, limit))
    }
    async fn dataset_events_newest(
        &self,
        query: &super::NewestEvents,
    ) -> Result<Vec<super::DatasetEvent>, HistoryError> {
        strict!(self, p => p.dataset_events_newest(query), f => f.dataset_events_newest(query))
    }
    async fn dataset_events_unused(
        &self,
        query: &super::NewestEvents,
    ) -> Result<Vec<super::UnusedEvents>, HistoryError> {
        strict!(self, p => p.dataset_events_unused(query), f => f.dataset_events_unused(query))
    }
    async fn dataset_events_fence(
        &self,
    ) -> Result<(i64, chrono::DateTime<chrono::Utc>), HistoryError> {
        strict!(self, p => p.dataset_events_fence(), f => f.dataset_events_fence())
    }
    async fn dataset_events_newest_seq(&self) -> Result<i64, HistoryError> {
        strict!(self, p => p.dataset_events_newest_seq(), f => f.dataset_events_newest_seq())
    }
    async fn dataset_events_oldest_seq(&self) -> Result<Option<i64>, HistoryError> {
        strict!(self, p => p.dataset_events_oldest_seq(), f => f.dataset_events_oldest_seq())
    }
    async fn mark_run_datasets_rolled_back(
        &self,
        run_id: &str,
        dataset_ids: &[String],
    ) -> Result<usize, HistoryError> {
        strict!(self, p => p.mark_run_datasets_rolled_back(run_id, dataset_ids), f => f.mark_run_datasets_rolled_back(run_id, dataset_ids))
    }
    async fn mark_run_rolled_back(&self, run_id: &str) -> Result<usize, HistoryError> {
        strict!(self, p => p.mark_run_rolled_back(run_id), f => f.mark_run_rolled_back(run_id))
    }
    async fn reconcile_dataset_events(&self, limit: usize) -> Result<usize, HistoryError> {
        strict!(self, p => p.reconcile_dataset_events(limit), f => f.reconcile_dataset_events(limit))
    }

    async fn start_shard(
        &self,
        run_id: &str,
        shard_id: &str,
        fence: super::Fence<'_>,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.start_shard(run_id, shard_id, fence), f => f.start_shard(run_id, shard_id, fence))
    }

    async fn release_shard(
        &self,
        run_id: &str,
        shard_id: &str,
        fence: super::Fence<'_>,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.release_shard(run_id, shard_id, fence), f => f.release_shard(run_id, shard_id, fence))
    }
    async fn shard_progress(
        &self,
        run_id: &str,
    ) -> Result<crate::serve::history::ShardProgress, HistoryError> {
        via!(self, p => p.shard_progress(run_id), f => f.shard_progress(run_id))
    }
    async fn pending_shard_cancellations(&self) -> Result<Vec<String>, HistoryError> {
        strict!(self, p => p.pending_shard_cancellations(), f => f.pending_shard_cancellations())
    }
    async fn finalize_completed_sharded_parents_records(
        &self,
    ) -> Result<Vec<RunRecord>, HistoryError> {
        strict!(self, p => p.finalize_completed_sharded_parents_records(), f => f.finalize_completed_sharded_parents_records())
    }
    async fn finalize_completed_sharded_parents(&self) -> Result<usize, HistoryError> {
        strict!(self, p => p.finalize_completed_sharded_parents(), f => f.finalize_completed_sharded_parents())
    }
    async fn trigger_edge_rise(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        strict_once!(self, "trigger_edge_rise", p => p.trigger_edge_rise(trigger), f => f.trigger_edge_rise(trigger))
    }
    async fn trigger_edge_rearm(&self, trigger: &str) -> Result<(), HistoryError> {
        strict!(self, p => p.trigger_edge_rearm(trigger), f => f.trigger_edge_rearm(trigger))
    }
    async fn trigger_edge_current(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        strict!(self, p => p.trigger_edge_current(trigger), f => f.trigger_edge_current(trigger))
    }
    async fn trigger_edge_retract(&self, trigger: &str, ordinal: u64) -> Result<(), HistoryError> {
        strict_once!(self, "trigger_edge_retract", p => p.trigger_edge_retract(trigger, ordinal), f => f.trigger_edge_retract(trigger, ordinal))
    }
    async fn trigger_edge_confirm(&self, trigger: &str, ordinal: u64) -> Result<(), HistoryError> {
        strict!(self, p => p.trigger_edge_confirm(trigger, ordinal), f => f.trigger_edge_confirm(trigger, ordinal))
    }
    async fn trigger_edge_pending(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        strict!(self, p => p.trigger_edge_pending(trigger), f => f.trigger_edge_pending(trigger))
    }

    async fn record_audit(&self, entry: &AuditEntry) -> Result<(), HistoryError> {
        via!(self, p => p.record_audit(entry), f => f.record_audit(entry))
    }
    async fn list_audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, HistoryError> {
        via!(self, p => p.list_audit(filter), f => f.list_audit(filter))
    }
    async fn policy_refusal_counts(
        &self,
        tenant: Option<&str>,
        since: chrono::DateTime<chrono::Utc>,
    ) -> Result<(usize, usize), HistoryError> {
        via!(self, p => p.policy_refusal_counts(tenant, since), f => f.policy_refusal_counts(tenant, since))
    }
    async fn get_audit(&self, id: &str) -> Result<Option<AuditEntry>, HistoryError> {
        via!(self, p => p.get_audit(id), f => f.get_audit(id))
    }

    // ── Persistent run logs (#529) ────────────────────────────────────────────

    async fn record_run_logs(
        &self,
        run_id: &str,
        lines: &[crate::serve::history::RunLogLine],
    ) -> Result<(), HistoryError> {
        via!(self, p => p.record_run_logs(run_id, lines), f => f.record_run_logs(run_id, lines))
    }
    async fn list_run_logs(
        &self,
        run_id: &str,
        after_seq: Option<u64>,
        limit: usize,
    ) -> Result<crate::serve::history::RunLogPage, HistoryError> {
        via!(self, p => p.list_run_logs(run_id, after_seq, limit), f => f.list_run_logs(run_id, after_seq, limit))
    }
    async fn purge_run_logs(&self, older_than: std::time::Duration) -> Result<usize, HistoryError> {
        via!(self, p => p.purge_run_logs(older_than), f => f.purge_run_logs(older_than))
    }

    // ── Log delivery (#806) ───────────────────────────────────────────────────

    async fn log_ship_rows(
        &self,
        pending_only: bool,
    ) -> Result<Vec<crate::serve::history::LogShipRow>, HistoryError> {
        via!(self, p => p.log_ship_rows(pending_only), f => f.log_ship_rows(pending_only))
    }
    async fn log_ship_row(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::serve::history::LogShipRow>, HistoryError> {
        via!(self, p => p.log_ship_row(run_id), f => f.log_ship_row(run_id))
    }
    async fn log_ship_claim(
        &self,
        run_id: &str,
        ttl: std::time::Duration,
    ) -> Result<bool, HistoryError> {
        via!(self, p => p.log_ship_claim(run_id, ttl), f => f.log_ship_claim(run_id, ttl))
    }
    async fn log_ship_ack(&self, run_id: &str, delivered_seq: u64) -> Result<bool, HistoryError> {
        via!(self, p => p.log_ship_ack(run_id, delivered_seq), f => f.log_ship_ack(run_id, delivered_seq))
    }
    async fn log_ship_fail(&self, run_id: &str, error: &str) -> Result<bool, HistoryError> {
        via!(self, p => p.log_ship_fail(run_id, error), f => f.log_ship_fail(run_id, error))
    }
    async fn log_ship_release(&self, run_id: &str) -> Result<(), HistoryError> {
        via!(self, p => p.log_ship_release(run_id), f => f.log_ship_release(run_id))
    }
    async fn log_ship_repair(
        &self,
        run_id: &str,
    ) -> Result<crate::serve::history::LogShipRepair, HistoryError> {
        via!(self, p => p.log_ship_repair(run_id), f => f.log_ship_repair(run_id))
    }
    async fn delete_damaged_run_logs(&self, run_id: &str) -> Result<u64, HistoryError> {
        via!(self, p => p.delete_damaged_run_logs(run_id), f => f.delete_damaged_run_logs(run_id))
    }
    async fn log_ship_add_dropped(&self, run_id: &str, n: u64) -> Result<(), HistoryError> {
        // An arithmetic `+ n`: never replayed after an unknown outcome (a lost
        // count only under-reports, #1190 SERVE-HIST-L8).
        strict_once!(self, "log_ship_add_dropped", p => p.log_ship_add_dropped(run_id, n), f => f.log_ship_add_dropped(run_id, n))
    }
    async fn log_ship_mark_notified(
        &self,
        run_id: &str,
        failure: bool,
        drop: bool,
    ) -> Result<(), HistoryError> {
        via!(self, p => p.log_ship_mark_notified(run_id, failure, drop), f => f.log_ship_mark_notified(run_id, failure, drop))
    }
    async fn log_ship_forget(&self, run_id: &str) -> Result<(), HistoryError> {
        via!(self, p => p.log_ship_forget(run_id), f => f.log_ship_forget(run_id))
    }
    async fn log_ship_writer_mark(&self, run_id: &str, through: u64) -> Result<(), HistoryError> {
        via!(self, p => p.log_ship_writer_mark(run_id, through), f => f.log_ship_writer_mark(run_id, through))
    }
    async fn log_ship_writer_done(&self, run_id: &str) -> Result<(), HistoryError> {
        via!(self, p => p.log_ship_writer_done(run_id), f => f.log_ship_writer_done(run_id))
    }
    async fn log_ship_writer_floor(
        &self,
        run_id: &str,
        stale_after: Duration,
    ) -> Result<Option<u64>, HistoryError> {
        via!(self, p => p.log_ship_writer_floor(run_id, stale_after), f => f.log_ship_writer_floor(run_id, stale_after))
    }
    async fn run_log_stats(
        &self,
        run_id: &str,
        after: Option<u64>,
        through: Option<u64>,
    ) -> Result<crate::serve::history::RunLogStats, HistoryError> {
        via!(self, p => p.run_log_stats(run_id, after, through), f => f.run_log_stats(run_id, after, through))
    }
    async fn delete_run_logs_through(
        &self,
        run_id: &str,
        through: u64,
    ) -> Result<usize, HistoryError> {
        via!(self, p => p.delete_run_logs_through(run_id, through), f => f.delete_run_logs_through(run_id, through))
    }

    // ── Data Movement Catalog (#279) ─────────────────────────────────────────

    async fn catalog_record(
        &self,
        update: &crate::serve::history::catalog::CatalogUpdate,
    ) -> Result<(), HistoryError> {
        via!(self, p => p.catalog_record(update), f => f.catalog_record(update))
    }
    async fn catalog_list_datasets(
        &self,
        filter: &crate::serve::history::catalog::CatalogListFilter,
    ) -> Result<crate::serve::history::catalog::CatalogDatasetPage, HistoryError> {
        via!(self, p => p.catalog_list_datasets(filter), f => f.catalog_list_datasets(filter))
    }
    async fn catalog_get_dataset(
        &self,
        id: &str,
    ) -> Result<Option<crate::serve::history::catalog::CatalogDatasetDetail>, HistoryError> {
        via!(self, p => p.catalog_get_dataset(id), f => f.catalog_get_dataset(id))
    }
    async fn catalog_lineage(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<Vec<crate::serve::history::catalog::CatalogLineageEdge>, HistoryError> {
        via!(self, p => p.catalog_lineage(root, depth), f => f.catalog_lineage(root, depth))
    }
    async fn catalog_lineage_report(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<crate::serve::history::catalog::LineageReport, HistoryError> {
        via!(self, p => p.catalog_lineage_report(root, depth), f => f.catalog_lineage_report(root, depth))
    }
    async fn catalog_lineage_full(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<crate::serve::history::catalog::LineageReport, HistoryError> {
        strict!(self, p => p.catalog_lineage_full(root, depth), f => f.catalog_lineage_full(root, depth))
    }
    async fn tenant_upsert(
        &self,
        tenant: &super::tenants::TenantRecord,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.tenant_upsert(tenant), f => f.tenant_upsert(tenant))
    }
    async fn tenant_insert(
        &self,
        tenant: &super::tenants::TenantRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.tenant_insert(tenant), f => f.tenant_insert(tenant))
    }
    async fn tenant_replace(
        &self,
        expected: &super::tenants::TenantRecord,
        new: &super::tenants::TenantRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.tenant_replace(expected, new), f => f.tenant_replace(expected, new))
    }
    async fn tenant_get(
        &self,
        id: &str,
    ) -> Result<Option<super::tenants::TenantRecord>, HistoryError> {
        strict!(self, p => p.tenant_get(id), f => f.tenant_get(id))
    }
    async fn tenant_list(&self) -> Result<Vec<super::tenants::TenantRecord>, HistoryError> {
        strict!(self, p => p.tenant_list(), f => f.tenant_list())
    }
    async fn tenant_delete(&self, id: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.tenant_delete(id), f => f.tenant_delete(id))
    }
    async fn connection_upsert(
        &self,
        connection: &super::tenants::ConnectionRecord,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.connection_upsert(connection), f => f.connection_upsert(connection))
    }
    async fn connection_replace(
        &self,
        connection: &super::tenants::ConnectionRecord,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.connection_replace(connection, expected_updated_at), f => f.connection_replace(connection, expected_updated_at))
    }
    async fn connection_insert_new(
        &self,
        connection: &super::tenants::ConnectionRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.connection_insert_new(connection), f => f.connection_insert_new(connection))
    }
    async fn connection_upsert_in_tenant(
        &self,
        connection: &super::tenants::ConnectionRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.connection_upsert_in_tenant(connection), f => f.connection_upsert_in_tenant(connection))
    }
    async fn connection_get(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<Option<super::tenants::ConnectionRecord>, HistoryError> {
        strict!(self, p => p.connection_get(tenant, name), f => f.connection_get(tenant, name))
    }
    async fn connection_status_counts(&self) -> Result<(u64, u64), HistoryError> {
        via!(self, p => p.connection_status_counts(), f => f.connection_status_counts())
    }
    async fn connection_list(
        &self,
        tenant: &str,
    ) -> Result<Vec<super::tenants::ConnectionRecord>, HistoryError> {
        strict!(self, p => p.connection_list(tenant), f => f.connection_list(tenant))
    }
    async fn connection_delete(&self, tenant: &str, name: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.connection_delete(tenant, name), f => f.connection_delete(tenant, name))
    }
    async fn connect_session_put(
        &self,
        session: &super::tenants::ConnectSession,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.connect_session_put(session), f => f.connect_session_put(session))
    }
    async fn connect_session_take(
        &self,
        state: &str,
    ) -> Result<Option<super::tenants::ConnectSession>, HistoryError> {
        strict!(self, p => p.connect_session_take(state), f => f.connect_session_take(state))
    }
    async fn run_secrets_put(&self, run_id: &str, sealed: &str) -> Result<(), HistoryError> {
        strict!(self, p => p.run_secrets_put(run_id, sealed), f => f.run_secrets_put(run_id, sealed))
    }
    async fn run_secrets_get(&self, run_id: &str) -> Result<Option<String>, HistoryError> {
        strict!(self, p => p.run_secrets_get(run_id), f => f.run_secrets_get(run_id))
    }
    async fn run_secrets_delete(&self, run_id: &str) -> Result<(), HistoryError> {
        strict!(self, p => p.run_secrets_delete(run_id), f => f.run_secrets_delete(run_id))
    }
    // A sharded run's budget is shared across replicas: never grant it from
    // the empty in-memory fallback.
    async fn budget_grant(
        &self,
        run_id: &str,
        want: (u64, u64),
        max: (Option<u64>, Option<u64>),
    ) -> Result<faucet_core::BudgetGrant, HistoryError> {
        strict_once!(self, "budget_grant", p => p.budget_grant(run_id, want, max), f => f.budget_grant(run_id, want, max))
    }
    async fn budget_give_back(
        &self,
        run_id: &str,
        records: u64,
        bytes: u64,
    ) -> Result<(), HistoryError> {
        strict_once!(self, "budget_give_back", p => p.budget_give_back(run_id, records, bytes), f => f.budget_give_back(run_id, records, bytes))
    }
    async fn budget_spent(&self, run_id: &str) -> Result<Option<(u64, u64)>, HistoryError> {
        strict!(self, p => p.budget_spent(run_id), f => f.budget_spent(run_id))
    }
    // The policy in force is shared state: never read it from, or write it
    // to, the empty in-memory fallback.
    async fn policy_version_insert(
        &self,
        record: &super::policies::PolicyVersionRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.policy_version_insert(record), f => f.policy_version_insert(record))
    }
    async fn policy_versions(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<super::policies::PolicyVersionRecord>, HistoryError> {
        strict!(self, p => p.policy_versions(scope, limit), f => f.policy_versions(scope, limit))
    }
    async fn policy_version_get(
        &self,
        scope: &str,
        version: u32,
    ) -> Result<Option<super::policies::PolicyVersionRecord>, HistoryError> {
        strict!(self, p => p.policy_version_get(scope, version), f => f.policy_version_get(scope, version))
    }
    async fn policy_versions_delete(&self, scope: &str) -> Result<u64, HistoryError> {
        strict!(self, p => p.policy_versions_delete(scope), f => f.policy_versions_delete(scope))
    }
    async fn run_secrets_purge_terminal(&self) -> Result<usize, HistoryError> {
        strict!(self, p => p.run_secrets_purge_terminal(), f => f.run_secrets_purge_terminal())
    }
    async fn tenant_run_link(&self, run_id: &str, tenant: &str) -> Result<(), HistoryError> {
        strict!(self, p => p.tenant_run_link(run_id, tenant), f => f.tenant_run_link(run_id, tenant))
    }
    async fn tenant_state_ref_add(
        &self,
        state_ref: &super::tenants::TenantStateRef,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.tenant_state_ref_add(state_ref), f => f.tenant_state_ref_add(state_ref))
    }
    async fn tenant_state_refs(
        &self,
        tenant: &str,
    ) -> Result<Vec<super::tenants::TenantStateRef>, HistoryError> {
        strict!(self, p => p.tenant_state_refs(tenant), f => f.tenant_state_refs(tenant))
    }
    async fn change_delete(&self, id: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.change_delete(id), f => f.change_delete(id))
    }
    async fn usage_delete_runs(&self, run_ids: &[String]) -> Result<usize, HistoryError> {
        strict!(self, p => p.usage_delete_runs(run_ids), f => f.usage_delete_runs(run_ids))
    }
    async fn catalog_purge(
        &self,
        prefix: &str,
        runs: &[String],
    ) -> Result<crate::serve::history::catalog::CatalogPurgeReport, HistoryError> {
        strict!(self, p => p.catalog_purge(prefix, runs), f => f.catalog_purge(prefix, runs))
    }
    async fn usage_delete_tenant(&self, tenant: &str) -> Result<usize, HistoryError> {
        strict!(self, p => p.usage_delete_tenant(tenant), f => f.usage_delete_tenant(tenant))
    }
    async fn change_upsert(
        &self,
        change: &crate::serve::changes::ChangeRequest,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.change_upsert(change), f => f.change_upsert(change))
    }
    async fn change_transition(
        &self,
        change: &crate::serve::changes::ChangeRequest,
        from: crate::serve::changes::ChangeStatus,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.change_transition(change, from), f => f.change_transition(change, from))
    }
    async fn change_transition_from(
        &self,
        change: &crate::serve::changes::ChangeRequest,
        before: &crate::serve::changes::ChangeRequest,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.change_transition_from(change, before), f => f.change_transition_from(change, before))
    }
    async fn change_get(
        &self,
        id: &str,
    ) -> Result<Option<crate::serve::changes::ChangeRequest>, HistoryError> {
        strict!(self, p => p.change_get(id), f => f.change_get(id))
    }
    async fn change_list(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> Result<Vec<crate::serve::changes::ChangeRequest>, HistoryError> {
        strict!(self, p => p.change_list(filter), f => f.change_list(filter))
    }
    async fn change_counts(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> Result<crate::serve::history::StatusCounts, HistoryError> {
        strict!(self, p => p.change_counts(filter), f => f.change_counts(filter))
    }
    async fn usage_record(&self, record: &crate::usage::UsageRecord) -> Result<(), HistoryError> {
        via!(self, p => p.usage_record(record), f => f.usage_record(record))
    }
    async fn usage_list(
        &self,
        filter: &crate::usage::UsageFilter,
    ) -> Result<Vec<crate::usage::UsageRecord>, HistoryError> {
        via!(self, p => p.usage_list(filter), f => f.usage_list(filter))
    }
    async fn overview_aggregates(
        &self,
        q: &super::overview::OverviewQuery,
    ) -> Result<super::overview::OverviewAggregates, HistoryError> {
        via!(self, p => p.overview_aggregates(q), f => f.overview_aggregates(q))
    }
    async fn local_output_record(
        &self,
        obs: &crate::local_outputs::LocalOutputObservation,
    ) -> Result<(), HistoryError> {
        via!(self, p => p.local_output_record(obs), f => f.local_output_record(obs))
    }
    async fn local_output_list(
        &self,
        filter: &crate::local_outputs::LocalOutputFilter,
    ) -> Result<Vec<crate::local_outputs::LocalOutputRecord>, HistoryError> {
        via!(self, p => p.local_output_list(filter), f => f.local_output_list(filter))
    }
    async fn local_output_get(
        &self,
        id: &str,
    ) -> Result<Option<crate::local_outputs::LocalOutputRecord>, HistoryError> {
        via!(self, p => p.local_output_get(id), f => f.local_output_get(id))
    }
    async fn local_output_mark_deleted(
        &self,
        id: &str,
        at: DateTime<Utc>,
        bytes: u64,
    ) -> Result<bool, HistoryError> {
        via!(
            self,
            p => p.local_output_mark_deleted(id, at, bytes),
            f => f.local_output_mark_deleted(id, at, bytes)
        )
    }
    async fn catalog_annotate(
        &self,
        dataset_id: &str,
        annotation: &crate::serve::history::catalog::CatalogAnnotation,
    ) -> Result<bool, HistoryError> {
        via!(self, p => p.catalog_annotate(dataset_id, annotation), f => f.catalog_annotate(dataset_id, annotation))
    }
    async fn catalog_record_config_snapshot(
        &self,
        snapshot: &crate::serve::history::catalog::ConfigSnapshot,
    ) -> Result<(), HistoryError> {
        via!(self, p => p.catalog_record_config_snapshot(snapshot), f => f.catalog_record_config_snapshot(snapshot))
    }
    async fn catalog_record_profile(
        &self,
        dataset_id: &str,
        record: &crate::serve::history::catalog::CatalogProfileRecord,
    ) -> Result<(), HistoryError> {
        via!(self, p => p.catalog_record_profile(dataset_id, record), f => f.catalog_record_profile(dataset_id, record))
    }
    async fn catalog_profile_history(
        &self,
        dataset_id: &str,
        limit: usize,
    ) -> Result<Vec<crate::serve::history::catalog::CatalogProfileRecord>, HistoryError> {
        via!(self, p => p.catalog_profile_history(dataset_id, limit), f => f.catalog_profile_history(dataset_id, limit))
    }
    async fn catalog_last_config_snapshot(
        &self,
        pipeline: &str,
    ) -> Result<Option<crate::serve::history::catalog::ConfigSnapshot>, HistoryError> {
        via!(self, p => p.catalog_last_config_snapshot(pipeline), f => f.catalog_last_config_snapshot(pipeline))
    }

    // ── Pipeline-template registry (#444) ────────────────────────────────────
    //
    // Strict (`strict!`): while the SQL backend is reachable templates persist;
    // once degraded every template call fails with `Degraded` (a 503) rather
    // than reading or writing the in-memory fallback, so a registration is
    // never silently process-lifetime only.
    async fn template_register(
        &self,
        draft: &crate::serve::history::templates::TemplateDraft,
    ) -> Result<crate::serve::history::templates::TemplateRecord, HistoryError> {
        strict!(self, p => p.template_register(draft), f => f.template_register(draft))
    }
    async fn template_get(
        &self,
        id: &str,
        version: Option<u32>,
    ) -> Result<Option<crate::serve::history::templates::TemplateRecord>, HistoryError> {
        strict!(self, p => p.template_get(id, version), f => f.template_get(id, version))
    }
    async fn template_list(
        &self,
    ) -> Result<Vec<crate::serve::history::templates::TemplateSummary>, HistoryError> {
        strict!(self, p => p.template_list(), f => f.template_list())
    }
    async fn template_versions(&self, id: &str) -> Result<Vec<u32>, HistoryError> {
        strict!(self, p => p.template_versions(id), f => f.template_versions(id))
    }
    async fn template_delete(&self, id: &str, version: Option<u32>) -> Result<usize, HistoryError> {
        strict!(self, p => p.template_delete(id, version), f => f.template_delete(id, version))
    }
    async fn template_prune_version(&self, id: &str, version: u32) -> Result<bool, HistoryError> {
        strict!(self, p => p.template_prune_version(id, version), f => f.template_prune_version(id, version))
    }
    async fn template_set_tag(
        &self,
        id: &str,
        tag: &str,
        version: u32,
        evidence: Option<&super::templates::EvidenceClaim>,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.template_set_tag(id, tag, version, evidence), f => f.template_set_tag(id, tag, version, evidence))
    }
    async fn template_tag_records(
        &self,
        id: &str,
    ) -> Result<Vec<super::templates::TagRecord>, HistoryError> {
        strict!(self, p => p.template_tag_records(id), f => f.template_tag_records(id))
    }
    async fn template_records(
        &self,
        id: &str,
    ) -> Result<Vec<super::templates::TemplateRecord>, HistoryError> {
        strict!(self, p => p.template_records(id), f => f.template_records(id))
    }
    async fn template_test_results_lenient(
        &self,
        id: &str,
    ) -> Result<
        (
            Vec<super::templates::TemplateTestResult>,
            std::collections::BTreeSet<u32>,
        ),
        HistoryError,
    > {
        strict!(self, p => p.template_test_results_lenient(id), f => f.template_test_results_lenient(id))
    }
    async fn meta_get(&self, key: &str) -> Result<Option<String>, HistoryError> {
        strict!(self, p => p.meta_get(key), f => f.meta_get(key))
    }
    async fn meta_compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.meta_compare_and_set(key, expected, value), f => f.meta_compare_and_set(key, expected, value))
    }
    async fn meta_put(&self, key: &str, value: &str) -> Result<(), HistoryError> {
        strict!(self, p => p.meta_put(key, value), f => f.meta_put(key, value))
    }
    async fn meta_list(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>, HistoryError> {
        strict!(self, p => p.meta_list(prefix), f => f.meta_list(prefix))
    }
    async fn meta_delete(&self, key: &str) -> Result<(), HistoryError> {
        strict!(self, p => p.meta_delete(key), f => f.meta_delete(key))
    }
    async fn schedule_insert(
        &self,
        schedule: &super::schedules::ScheduleRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.schedule_insert(schedule), f => f.schedule_insert(schedule))
    }
    async fn schedule_replace(
        &self,
        expected: &super::schedules::ScheduleRecord,
        new: &super::schedules::ScheduleRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.schedule_replace(expected, new), f => f.schedule_replace(expected, new))
    }
    async fn schedule_get(
        &self,
        name: &str,
    ) -> Result<Option<super::schedules::ScheduleRecord>, HistoryError> {
        strict!(self, p => p.schedule_get(name), f => f.schedule_get(name))
    }
    async fn schedule_list(&self) -> Result<Vec<super::schedules::ScheduleRecord>, HistoryError> {
        strict!(self, p => p.schedule_list(), f => f.schedule_list())
    }
    async fn schedule_stamps(&self) -> Result<Option<Vec<(String, String)>>, HistoryError> {
        strict!(self, p => p.schedule_stamps(), f => f.schedule_stamps())
    }
    async fn schedule_delete(&self, name: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.schedule_delete(name), f => f.schedule_delete(name))
    }

    async fn schedule_delete_expecting(
        &self,
        name: &str,
        id: &str,
        revision: u64,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.schedule_delete_expecting(name, id, revision), f => f.schedule_delete_expecting(name, id, revision))
    }
    async fn feed_insert(&self, feed: &super::feeds::FeedRecord) -> Result<bool, HistoryError> {
        strict!(self, p => p.feed_insert(feed), f => f.feed_insert(feed))
    }
    async fn feed_insert_limited(
        &self,
        feed: &super::feeds::FeedRecord,
        tenant_max: u64,
        other_feeds: u64,
    ) -> Result<super::feeds::FeedInsert, HistoryError> {
        strict!(self, p => p.feed_insert_limited(feed, tenant_max, other_feeds), f => f.feed_insert_limited(feed, tenant_max, other_feeds))
    }
    async fn feed_replace(
        &self,
        expected: &super::feeds::FeedRecord,
        new: &super::feeds::FeedRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.feed_replace(expected, new), f => f.feed_replace(expected, new))
    }
    async fn feed_get(&self, key: &str) -> Result<Option<super::feeds::FeedRecord>, HistoryError> {
        strict!(self, p => p.feed_get(key), f => f.feed_get(key))
    }
    async fn schedule_list_lenient(
        &self,
    ) -> Result<super::Lenient<super::schedules::ScheduleRecord>, HistoryError> {
        strict!(self, p => p.schedule_list_lenient(), f => f.schedule_list_lenient())
    }
    async fn feed_list_lenient(
        &self,
    ) -> Result<super::Lenient<super::feeds::FeedRecord>, HistoryError> {
        strict!(self, p => p.feed_list_lenient(), f => f.feed_list_lenient())
    }
    async fn feed_token_list_lenient(
        &self,
        feed: Option<&str>,
    ) -> Result<super::Lenient<super::feeds::FeedTokenRecord>, HistoryError> {
        strict!(self, p => p.feed_token_list_lenient(feed), f => f.feed_token_list_lenient(feed))
    }
    async fn tenant_list_lenient(
        &self,
    ) -> Result<super::Lenient<super::tenants::TenantRecord>, HistoryError> {
        strict!(self, p => p.tenant_list_lenient(), f => f.tenant_list_lenient())
    }
    async fn feed_list(&self) -> Result<Vec<super::feeds::FeedRecord>, HistoryError> {
        strict!(self, p => p.feed_list(), f => f.feed_list())
    }
    async fn feed_count(&self) -> Result<u64, HistoryError> {
        strict!(self, p => p.feed_count(), f => f.feed_count())
    }
    async fn feed_delete(&self, key: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.feed_delete(key), f => f.feed_delete(key))
    }
    async fn feed_remove(&self, expected: &super::feeds::FeedRecord) -> Result<bool, HistoryError> {
        strict!(self, p => p.feed_remove(expected), f => f.feed_remove(expected))
    }
    async fn feed_token_insert(
        &self,
        token: &super::feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.feed_token_insert(token), f => f.feed_token_insert(token))
    }
    async fn feed_token_delete(
        &self,
        expected: &super::feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.feed_token_delete(expected), f => f.feed_token_delete(expected))
    }
    async fn feed_token_replace(
        &self,
        expected: &super::feeds::FeedTokenRecord,
        new: &super::feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        strict!(self, p => p.feed_token_replace(expected, new), f => f.feed_token_replace(expected, new))
    }
    async fn feed_token_list(
        &self,
        feed: Option<&str>,
    ) -> Result<Vec<super::feeds::FeedTokenRecord>, HistoryError> {
        strict!(self, p => p.feed_token_list(feed), f => f.feed_token_list(feed))
    }
    async fn template_tags(
        &self,
        id: &str,
    ) -> Result<std::collections::BTreeMap<String, u32>, HistoryError> {
        strict!(self, p => p.template_tags(id), f => f.template_tags(id))
    }
    async fn template_delete_tag(&self, id: &str, tag: &str) -> Result<bool, HistoryError> {
        strict!(self, p => p.template_delete_tag(id, tag), f => f.template_delete_tag(id, tag))
    }
    async fn template_launch_expecting(
        &self,
        id: &str,
        version: u32,
        launched_by: Option<&str>,
        evidence: Option<&super::templates::EvidenceClaim>,
        expect_stable: Option<Option<u32>>,
    ) -> Result<Option<u32>, HistoryError> {
        strict!(
            self,
            p => p.template_launch_expecting(id, version, launched_by, evidence, expect_stable),
            f => f.template_launch_expecting(id, version, launched_by, evidence, expect_stable)
        )
    }
    async fn template_record_test(
        &self,
        result: &crate::serve::history::templates::TemplateTestResult,
    ) -> Result<(), HistoryError> {
        strict!(self, p => p.template_record_test(result), f => f.template_record_test(result))
    }
    async fn template_test_results(
        &self,
        id: &str,
        version: Option<u32>,
        limit: usize,
    ) -> Result<Vec<crate::serve::history::templates::TemplateTestResult>, HistoryError> {
        strict!(
            self,
            p => p.template_test_results(id, version, limit),
            f => f.template_test_results(id, version, limit)
        )
    }
    async fn template_launches(
        &self,
        id: &str,
    ) -> Result<Vec<crate::serve::history::templates::LaunchRecord>, HistoryError> {
        strict!(self, p => p.template_launches(id), f => f.template_launches(id))
    }
    async fn template_set_deprecation(
        &self,
        id: &str,
        record: Option<&crate::serve::history::templates::DeprecationRecord>,
    ) -> Result<(), HistoryError> {
        strict!(
            self,
            p => p.template_set_deprecation(id, record),
            f => f.template_set_deprecation(id, record)
        )
    }
    async fn template_set_version_deprecation(
        &self,
        id: &str,
        version: u32,
        record: Option<&crate::serve::history::templates::DeprecationRecord>,
    ) -> Result<(), HistoryError> {
        strict!(
            self,
            p => p.template_set_version_deprecation(id, version, record),
            f => f.template_set_version_deprecation(id, version, record)
        )
    }

    async fn template_version_deprecations(
        &self,
        id: &str,
    ) -> Result<Vec<crate::serve::history::templates::VersionDeprecation>, HistoryError> {
        strict!(
            self,
            p => p.template_version_deprecations(id),
            f => f.template_version_deprecations(id)
        )
    }

    async fn template_deprecation(
        &self,
        id: &str,
    ) -> Result<Option<crate::serve::history::templates::DeprecationRecord>, HistoryError> {
        strict!(self, p => p.template_deprecation(id), f => f.template_deprecation(id))
    }

    fn degraded(&self) -> bool {
        self.is_degraded()
    }

    fn store_generation(&self) -> u64 {
        self.transitions.load(Ordering::SeqCst)
    }

    async fn recover_degraded(&self) -> bool {
        self.try_recover().await
    }

    fn degraded_since(&self) -> Option<DateTime<Utc>> {
        *self.since.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::history::RunStatus;

    /// A primary backend that cannot be reached — drives the degrade path.
    struct AlwaysFail;

    #[async_trait]
    impl RunHistory for AlwaysFail {
        async fn claim_idempotency(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: Duration,
        ) -> Result<Claim, HistoryError> {
            Err(HistoryError::Unreachable("down".into()))
        }
        async fn upsert(&self, _: &RunRecord) -> Result<(), HistoryError> {
            Err(HistoryError::Unreachable("down".into()))
        }
        async fn get(&self, _: &str) -> Result<Option<RunRecord>, HistoryError> {
            Err(HistoryError::Unreachable("down".into()))
        }
        async fn list(&self, _: &ListFilter) -> Result<ListPage, HistoryError> {
            Err(HistoryError::Unreachable("down".into()))
        }
        async fn delete(&self, _: &str) -> Result<DeleteOutcome, HistoryError> {
            Err(HistoryError::Unreachable("down".into()))
        }
        async fn purge_expired(&self, _: Duration) -> Result<usize, HistoryError> {
            Err(HistoryError::Unreachable("down".into()))
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            Err(HistoryError::Unreachable("down".into()))
        }
        fn degraded(&self) -> bool {
            false
        }
    }

    /// A primary whose pool is saturated and whose calls fail with `err`.
    struct Saturated(fn() -> HistoryError);

    impl Saturated {
        fn fail<T>(&self) -> Result<T, HistoryError> {
            Err((self.0)())
        }
    }

    fn pool_timeout() -> HistoryError {
        HistoryError::PoolTimedOut("pool timed out while waiting for an open connection".into())
    }

    fn io_error() -> HistoryError {
        HistoryError::Unreachable("connection reset by peer".into())
    }

    #[async_trait]
    impl RunHistory for Saturated {
        async fn claim_idempotency(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: Duration,
        ) -> Result<Claim, HistoryError> {
            self.fail()
        }
        async fn upsert(&self, _: &RunRecord) -> Result<(), HistoryError> {
            self.fail()
        }
        async fn get(&self, _: &str) -> Result<Option<RunRecord>, HistoryError> {
            self.fail()
        }
        async fn list(&self, _: &ListFilter) -> Result<ListPage, HistoryError> {
            self.fail()
        }
        async fn delete(&self, _: &str) -> Result<DeleteOutcome, HistoryError> {
            self.fail()
        }
        async fn purge_expired(&self, _: Duration) -> Result<usize, HistoryError> {
            self.fail()
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            self.fail()
        }
        fn degraded(&self) -> bool {
            false
        }
        fn pool_saturated(&self) -> bool {
            true
        }
    }

    /// A primary whose `budget_grant` fails after it may have committed.
    struct AmbiguousGrant(&'static std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl RunHistory for AmbiguousGrant {
        async fn claim_idempotency(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: Duration,
        ) -> Result<Claim, HistoryError> {
            Err(io_error())
        }
        async fn upsert(&self, _: &RunRecord) -> Result<(), HistoryError> {
            Err(io_error())
        }
        async fn get(&self, _: &str) -> Result<Option<RunRecord>, HistoryError> {
            Err(io_error())
        }
        async fn list(&self, _: &ListFilter) -> Result<ListPage, HistoryError> {
            Err(io_error())
        }
        async fn delete(&self, _: &str) -> Result<DeleteOutcome, HistoryError> {
            Err(io_error())
        }
        async fn purge_expired(&self, _: Duration) -> Result<usize, HistoryError> {
            Err(io_error())
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            Err(io_error())
        }
        async fn budget_grant(
            &self,
            _: &str,
            _: (u64, u64),
            _: (Option<u64>, Option<u64>),
        ) -> Result<faucet_core::BudgetGrant, HistoryError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(io_error())
        }
        fn degraded(&self) -> bool {
            false
        }
    }

    /// #1190 SERVE-HIST-L8: a counter statement that fails with a connectivity
    /// error that may have landed is neither replayed nor allowed to flip the
    /// whole history to degraded.
    #[tokio::test]
    async fn an_ambiguous_error_on_a_counter_is_not_replayed_and_does_not_trip() {
        static GRANTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        GRANTS.store(0, std::sync::atomic::Ordering::SeqCst);
        let h = FallbackHistory::healthy(
            Box::new(AmbiguousGrant(&GRANTS)),
            Duration::from_secs(60),
            "test",
        );
        let err = h.budget_grant("r", (1, 0), (None, None)).await.unwrap_err();
        assert!(err.is_unreachable(), "{err}");
        assert_eq!(
            GRANTS.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a counter statement is sent once"
        );
        assert!(
            !h.is_degraded(),
            "one ambiguous error does not degrade the server"
        );
    }

    fn queued() -> RunRecord {
        RunRecord::queued(
            "r".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        )
    }

    #[tokio::test]
    async fn run_budgets_and_file_pins_reach_the_primary() {
        let h = FallbackHistory::healthy(
            Box::new(super::super::memory::MemoryHistory::new(
                Duration::from_secs(60),
            )),
            Duration::from_secs(60),
            "test",
        );
        let g = h.budget_grant("r", (3, 0), (Some(5), None)).await.unwrap();
        assert_eq!(g.records, 3);
        h.budget_give_back("r", 1, 0).await.unwrap();
        assert_eq!(h.budget_spent("r").await.unwrap(), Some((2, 0)));
        h.set_file_pins(Vec::new());
        assert!(h.file_pins().is_empty());
    }

    #[tokio::test]
    async fn a_saturated_pool_is_an_error_not_a_degraded_server() {
        let h = FallbackHistory::healthy(
            Box::new(Saturated(pool_timeout)),
            Duration::from_secs(60),
            "test",
        );
        assert!(h.upsert(&queued()).await.is_err());
        assert!(
            h.claim_idempotency("k", "f", "r", Duration::from_secs(1))
                .await
                .is_err()
        );
        assert!(
            !h.degraded(),
            "saturation must not move the server to degraded mode"
        );
    }

    #[tokio::test]
    async fn a_saturated_pool_that_stopped_answering_trips() {
        let h = FallbackHistory::healthy(
            Box::new(Saturated(pool_timeout)),
            Duration::from_secs(60),
            "test",
        )
        .with_saturation_grace(Duration::ZERO);
        #[allow(clippy::disallowed_methods)] // let the grace elapse
        tokio::time::sleep(Duration::from_millis(5)).await;
        h.upsert(&queued())
            .await
            .expect("the fallback takes the record");
        assert!(
            h.degraded(),
            "no answer within the grace means the database is gone, not busy"
        );
    }

    #[tokio::test]
    async fn a_connection_error_trips_even_when_the_pool_reads_saturated() {
        let h = FallbackHistory::healthy(
            Box::new(Saturated(io_error)),
            Duration::from_secs(60),
            "test",
        );
        h.upsert(&queued())
            .await
            .expect("the fallback takes the record");
        assert!(h.degraded());
    }

    fn change(id: &str) -> crate::serve::changes::ChangeRequest {
        use crate::serve::changes::*;
        let now = chrono::Utc::now();
        ChangeRequest {
            id: id.into(),
            kind: ChangeKind::Run,
            status: ChangeStatus::Pending,
            requester: "bob".into(),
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
        }
    }

    #[tokio::test]
    async fn recovery_is_a_no_op_unless_degraded_with_a_reachable_primary() {
        let healthy = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        assert!(!healthy.try_recover().await, "not degraded");
        let first = healthy.trigger_edge_rise("q").await.unwrap().unwrap();
        assert_eq!(
            healthy.trigger_edge_current("q").await.unwrap(),
            Some(first)
        );
        healthy.trigger_edge_retract("q", first).await.unwrap();
        assert_eq!(healthy.trigger_edge_current("q").await.unwrap(), None);
        assert_eq!(healthy.trigger_edge_current("never").await.unwrap(), None);
        healthy.trigger_edge_rearm("q").await.unwrap();

        healthy.degraded.store(true, Ordering::Release);
        assert!(healthy.try_recover().await, "the primary answers again");
        assert!(!healthy.is_degraded());

        let startup = FallbackHistory::degraded_at_startup(Duration::from_secs(60), "test");
        assert!(!startup.try_recover().await, "no primary to recover to");
        assert!(startup.trigger_edge_rise("q").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn policy_versions_reach_the_primary_and_never_the_fallback() {
        let rec = crate::serve::history::policies::PolicyVersionRecord {
            scope: "server".into(),
            version: 1,
            spec: serde_json::json!({ "rules": [] }),
            created_at: chrono::Utc::now(),
            created_by: "alice".into(),
            approved_by: None,
            reason: None,
            change_id: None,
            restores: None,
        };
        let healthy = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        assert!(healthy.policy_version_insert(&rec).await.unwrap());
        assert_eq!(healthy.policy_versions("server", 0).await.unwrap().len(), 1);
        assert!(
            healthy
                .policy_version_get("server", 1)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(healthy.policy_versions_delete("server").await.unwrap(), 1);

        healthy.degraded.store(true, Ordering::Release);
        assert!(healthy.policy_version_insert(&rec).await.is_err());
        assert!(healthy.policy_version_get("server", 1).await.is_err());
    }

    #[tokio::test]
    async fn tenant_scoped_connection_writes_reach_the_primary_and_never_the_fallback() {
        use crate::serve::history::tenants::{ConnectionRecord, TenantRecord};
        let now = chrono::Utc::now();
        let conn = ConnectionRecord {
            tenant: "acme".into(),
            name: "crm".into(),
            provider_type: "static".into(),
            connect_provider: None,
            sealed: "s".into(),
            status: Default::default(),
            reauth_reason: None,
            created_at: now,
            updated_at: now,
            updated_by: "t".into(),
            generation: "g".into(),
        };
        let healthy = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        healthy
            .tenant_upsert(&TenantRecord {
                id: "acme".into(),
                name: None,
                labels: Default::default(),
                limits: Default::default(),
                notifications: Vec::new(),
                notifications_sealed: None,
                suspended: false,
                created_at: now,
                updated_at: now,
                created_by: "t".into(),
            })
            .await
            .unwrap();
        assert!(healthy.connection_insert_new(&conn).await.unwrap());
        assert!(healthy.connection_upsert_in_tenant(&conn).await.unwrap());

        healthy.degraded.store(true, Ordering::Release);
        assert!(healthy.connection_insert_new(&conn).await.is_err());
        assert!(healthy.connection_upsert_in_tenant(&conn).await.is_err());
    }

    /// Every dataset-event method (#1184) goes to the primary while it is
    /// healthy and fails while the history is degraded: none falls through to
    /// the in-memory store's inert default, which would drop an event or make a
    /// trigger read an empty log. The list is the parity check: a method added
    /// to the trait without a `strict!` forward is missing here.
    #[tokio::test]
    async fn dataset_event_methods_reach_the_primary_and_wait_for_a_degraded_one() {
        use crate::serve::history::{DatasetWrite, EventScope, Fence, NewestEvents, ShardOutcome};
        let healthy = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        let mut rec = RunRecord::queued("r".into(), None, Default::default(), None, Utc::now());
        rec.status = RunStatus::Completed;
        rec.finished_at = Some(Utc::now());
        let w = DatasetWrite {
            dataset_id: "0123456789abcdef".into(),
            dataset_uri: "file://x".into(),
            records: 3,
            quarantined: 0,
        };
        let scope = EventScope {
            server: true,
            tenants: Vec::new(),
        };
        let ids = vec![w.dataset_id.clone()];
        let newest = NewestEvents {
            datasets: vec![(w.dataset_id.clone(), 0)],
            scope: scope.clone(),
            ..Default::default()
        };

        assert!(
            healthy
                .finalize_owned_with(&rec, std::slice::from_ref(&w))
                .await
                .unwrap()
        );
        let events = healthy
            .dataset_events_after(&ids, &scope, 0, 10)
            .await
            .unwrap();
        assert_eq!(events.len(), 1, "the event reached the primary");
        assert_eq!(
            healthy.dataset_events_newest(&newest).await.unwrap().len(),
            1
        );
        assert_eq!(
            healthy.dataset_events_unused(&newest).await.unwrap().len(),
            1
        );
        assert_eq!(healthy.dataset_events_newest_seq().await.unwrap(), 1);
        assert_eq!(healthy.dataset_events_oldest_seq().await.unwrap(), Some(1));
        assert_eq!(healthy.mark_run_rolled_back("r").await.unwrap(), 1);
        assert_eq!(healthy.reconcile_dataset_events(10).await.unwrap(), 0);

        healthy.degraded.store(true, Ordering::Release);
        assert!(
            healthy
                .finalize_owned_with(&rec, std::slice::from_ref(&w))
                .await
                .is_err()
        );
        assert!(
            healthy
                .finalize_status_owned(
                    "r",
                    RunStatus::Failed,
                    Utc::now(),
                    None,
                    Fence::Unclaimed,
                    std::slice::from_ref(&w)
                )
                .await
                .is_err()
        );
        assert!(
            healthy
                .finalize_shard_with(
                    "r",
                    "0",
                    ShardOutcome::Completed,
                    Fence::Unclaimed,
                    std::slice::from_ref(&w)
                )
                .await
                .is_err()
        );
        assert!(
            healthy
                .dataset_events_after(&ids, &scope, 0, 10)
                .await
                .is_err()
        );
        assert!(healthy.dataset_events_newest(&newest).await.is_err());
        assert!(healthy.dataset_events_unused(&newest).await.is_err());
        assert!(healthy.dataset_events_newest_seq().await.is_err());
        assert!(healthy.dataset_events_oldest_seq().await.is_err());
        assert!(healthy.mark_run_rolled_back("r").await.is_err());
        assert!(healthy.reconcile_dataset_events(10).await.is_err());
    }

    #[tokio::test]
    async fn feeds_reach_the_primary_and_wait_for_a_degraded_one() {
        use crate::serve::history::feeds::{FeedRecord, FeedSpec, FeedTokenRecord};
        let spec: FeedSpec = serde_json::from_value(serde_json::json!({
            "name": "orders", "tenant": "acme", "ingest": {"auth": {"tokens": "managed"}}
        }))
        .unwrap();
        let now = chrono::Utc::now();
        let rec = FeedRecord::new(spec, "alice", now);
        let token = FeedTokenRecord {
            id: "t1".into(),
            feed: rec.uid.clone(),
            name: "ci".into(),
            hash: "00".into(),
            prefix: "fdt_".into(),
            created_at: now,
            created_by: "alice".into(),
            expires_at: None,
            revoked_at: None,
            revoked_by: None,
            last_used_at: None,
        };
        let healthy = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        assert!(healthy.feed_insert(&rec).await.unwrap());
        assert!(!healthy.feed_insert(&rec).await.unwrap());
        let mut spec = rec.spec.clone();
        spec.description = Some("d".into());
        let (next, _) = rec.revised(spec, "bob", now, "updated", vec![]);
        assert!(healthy.feed_replace(&rec, &next).await.unwrap());
        assert!(!healthy.feed_replace(&rec, &next).await.unwrap());
        assert_eq!(
            healthy
                .feed_get("acme/orders")
                .await
                .unwrap()
                .unwrap()
                .revision,
            2
        );
        assert_eq!(healthy.feed_list().await.unwrap().len(), 1);
        assert_eq!(healthy.feed_count().await.unwrap(), 1);
        assert!(healthy.feed_token_insert(&token).await.unwrap());
        assert!(!healthy.feed_token_insert(&token).await.unwrap());
        let mut used = token.clone();
        used.last_used_at = Some(now);
        assert!(healthy.feed_token_replace(&token, &used).await.unwrap());
        assert!(!healthy.feed_token_replace(&token, &used).await.unwrap());
        assert_eq!(healthy.feed_token_list(None).await.unwrap().len(), 1);
        assert_eq!(
            healthy.feed_token_list(Some("other")).await.unwrap().len(),
            0
        );
        // A tenant's feeds and their tokens go with the tenant.
        healthy.tenant_delete("acme").await.unwrap();
        assert_eq!(healthy.feed_count().await.unwrap(), 0);
        assert!(healthy.feed_token_list(None).await.unwrap().is_empty());
        assert!(healthy.feed_insert(&rec).await.unwrap());
        assert!(healthy.feed_token_insert(&token).await.unwrap());
        assert!(healthy.feed_delete("acme/orders").await.unwrap());
        assert!(!healthy.feed_delete("acme/orders").await.unwrap());
        assert!(healthy.feed_token_list(None).await.unwrap().is_empty());
        assert!(healthy.feed_insert(&next).await.unwrap());
        assert!(healthy.feed_token_insert(&token).await.unwrap());
        assert!(!healthy.feed_remove(&rec).await.unwrap());
        assert!(healthy.feed_remove(&next).await.unwrap());
        assert!(healthy.feed_token_list(None).await.unwrap().is_empty());

        healthy.degraded.store(true, Ordering::Release);
        assert!(healthy.feed_insert(&rec).await.is_err());
        assert!(healthy.feed_replace(&rec, &next).await.is_err());
        assert!(healthy.feed_get("acme/orders").await.is_err());
        assert!(healthy.feed_list().await.is_err());
        assert!(healthy.feed_count().await.is_err());
        assert!(healthy.feed_delete("acme/orders").await.is_err());
        assert!(healthy.feed_remove(&rec).await.is_err());
        assert!(healthy.feed_token_insert(&token).await.is_err());
        assert!(healthy.feed_token_replace(&token, &used).await.is_err());
        assert!(healthy.feed_token_list(None).await.is_err());
    }

    #[tokio::test]
    async fn schedules_reach_the_primary_and_wait_for_a_degraded_one() {
        let spec: crate::serve::history::schedules::ScheduleSpec =
            serde_json::from_value(serde_json::json!({
                "name": "n", "cron": "0 2 * * *", "template": {"id": "t"}
            }))
            .unwrap();
        let rec = crate::serve::history::schedules::ScheduleRecord::new(
            spec,
            None,
            "alice",
            chrono::Utc::now(),
        );
        let healthy = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        assert!(healthy.schedule_insert(&rec).await.unwrap());
        let mut next = rec.clone();
        next.spec.cron = "0 3 * * *".into();
        assert!(healthy.schedule_replace(&rec, &next).await.unwrap());
        assert_eq!(
            healthy.schedule_get("n").await.unwrap().unwrap().spec.cron,
            "0 3 * * *"
        );
        assert_eq!(healthy.schedule_list().await.unwrap().len(), 1);
        assert!(healthy.schedule_delete("n").await.unwrap());

        healthy.degraded.store(true, Ordering::Release);
        assert!(healthy.schedule_insert(&rec).await.is_err());
        assert!(healthy.schedule_list().await.is_err());
    }

    #[tokio::test]
    async fn run_secrets_reach_the_primary_and_wait_for_a_degraded_one() {
        let healthy = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        healthy.run_secrets_put("r", "sealed").await.unwrap();
        assert_eq!(
            healthy.run_secrets_get("r").await.unwrap().as_deref(),
            Some("sealed")
        );
        healthy.run_secrets_delete("r").await.unwrap();
        assert!(healthy.run_secrets_get("r").await.unwrap().is_none());
        assert_eq!(healthy.run_secrets_purge_terminal().await.unwrap(), 0);
        healthy.degraded.store(true, Ordering::Release);
        assert!(matches!(
            healthy.run_secrets_put("r", "sealed").await,
            Err(HistoryError::Degraded(_))
        ));
    }

    /// #862 M-004: a primary unreachable at startup is reconnected from the
    /// lease tick, and until then shared state and idempotency fail with 503
    /// instead of being served from the empty memory store.
    #[tokio::test]
    async fn a_primary_unreachable_at_startup_is_reconnected_and_shared_state_waits_for_it() {
        use std::sync::atomic::AtomicUsize;
        let up = std::sync::Arc::new(AtomicBool::new(false));
        let attempts = std::sync::Arc::new(AtomicUsize::new(0));
        let (u, a) = (up.clone(), attempts.clone());
        let connector: PrimaryConnector = Box::new(move || {
            let (u, a) = (u.clone(), a.clone());
            Box::pin(async move {
                a.fetch_add(1, Ordering::SeqCst);
                if u.load(Ordering::SeqCst) {
                    Ok(Box::new(MemoryHistory::new(Duration::from_secs(60)))
                        as Box<dyn RunHistory>)
                } else {
                    Err(HistoryError::Backend("connection refused".into()))
                }
            })
        });
        let fb = FallbackHistory::connecting(connector, Duration::from_secs(60), "test");
        assert!(fb.degraded());
        assert!(matches!(
            fb.trigger_edge_rise("q").await,
            Err(HistoryError::Degraded(_))
        ));
        assert!(matches!(
            fb.claim_idempotency("k", "fp", "r", Duration::from_secs(60))
                .await,
            Err(HistoryError::Degraded(_))
        ));
        let run = RunRecord::queued(
            "r1".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        fb.upsert(&run).await.unwrap();
        assert!(
            fb.get("r1").await.unwrap().is_some(),
            "runs keep going in memory"
        );
        assert!(
            matches!(fb.insert_new(&run).await, Err(HistoryError::Degraded(_))),
            "an admission write is never kept in memory only"
        );

        assert!(!fb.try_recover().await, "still down");
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        up.store(true, Ordering::SeqCst);
        assert!(fb.try_recover().await, "reconnected");
        assert!(!fb.degraded());
        assert!(fb.trigger_edge_rise("q").await.unwrap().is_some());
        assert_eq!(
            fb.claim_idempotency("k", "fp", "r", Duration::from_secs(60))
                .await
                .unwrap(),
            Claim::Fresh
        );
        assert!(!fb.try_recover().await, "nothing to recover");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn defaults_are_inert_and_changes_and_usage_forward() {
        let bare = AlwaysFail;
        assert!(bare.change_upsert(&change("c0")).await.is_err());
        assert!(bare.change_get("c0").await.unwrap().is_none());
        assert!(
            bare.change_list(&Default::default())
                .await
                .unwrap()
                .is_empty()
        );
        let usage = crate::usage::UsageFilter::default();
        assert!(bare.usage_list(&usage).await.unwrap().is_empty());

        let pending = crate::serve::changes::ChangeStatus::Pending;
        assert!(
            !bare
                .change_transition(&change("c0"), pending)
                .await
                .unwrap()
        );
        let fb = FallbackHistory::healthy(Box::new(AlwaysFail), Duration::from_secs(60), "test");
        assert!(!fb.change_transition(&change("c1"), pending).await.unwrap());
        let run = RunRecord::queued(
            "r0".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        assert!(!fb.release_owned(&run).await.unwrap());
        assert!(fb.change_get("c1").await.unwrap().is_none());
        assert!(
            fb.change_list(&Default::default())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(fb.usage_list(&usage).await.unwrap().is_empty());
        // Usage records ride the run-record path: an unreachable primary trips
        // the store and memory serves them.
        let tripped =
            FallbackHistory::healthy(Box::new(AlwaysFail), Duration::from_secs(60), "test");
        tripped
            .upsert(&RunRecord::queued(
                "r".into(),
                None,
                Default::default(),
                None,
                chrono::Utc::now(),
            ))
            .await
            .unwrap();
        assert!(tripped.degraded());
        assert!(tripped.usage_list(&usage).await.unwrap().is_empty());
        // Change requests are never served from the empty memory store: once
        // degraded they fail with a retryable `Degraded` error.
        assert!(matches!(
            tripped.change_upsert(&change("c1")).await,
            Err(HistoryError::Degraded(_))
        ));
        assert!(matches!(
            tripped.change_get("c1").await,
            Err(HistoryError::Degraded(_))
        ));
    }

    #[tokio::test]
    async fn trips_to_fallback_on_primary_error_and_serves_from_memory() {
        let fb = FallbackHistory::healthy(Box::new(AlwaysFail), Duration::from_secs(60), "test");
        assert!(!fb.degraded(), "starts healthy");

        // First write fails on the primary, trips degraded, lands in memory.
        let rec = RunRecord::queued(
            "r1".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        fb.upsert(&rec).await.unwrap();
        assert!(fb.degraded(), "primary error must flip degraded");

        // Subsequent reads are served from the in-memory fallback.
        let got = fb.get("r1").await.unwrap();
        assert_eq!(got.unwrap().run_id, "r1");
    }

    #[tokio::test]
    async fn the_store_generation_moves_on_every_switch() {
        // #1168 R409: a read of several calls compares it to know one store
        // served them all.
        let fb = FallbackHistory::healthy(Box::new(AlwaysFail), Duration::from_secs(60), "test");
        let g0 = fb.store_generation();
        fb.mark_unreachable();
        let g1 = fb.store_generation();
        assert_ne!(g0, g1, "tripping moves the generation");
        fb.mark_unreachable();
        assert_eq!(fb.store_generation(), g1, "already degraded: no switch");
        fb.leave_degraded();
        assert_ne!(fb.store_generation(), g1, "leaving degraded moves it again");
    }

    #[tokio::test]
    async fn claim_fails_closed_once_degraded_from_a_healthy_primary() {
        // M5 (#146): the primary may hold claims the in-memory fallback can't
        // see, so once it trips, an idempotency claim must fail CLOSED rather
        // than return a `Fresh` from the empty memory store and duplicate a run.
        let fb = FallbackHistory::healthy(Box::new(AlwaysFail), Duration::from_secs(60), "test");
        let err = fb
            .claim_idempotency("k", "fp", "r1", Duration::from_secs(60))
            .await
            .unwrap_err();
        assert!(matches!(err, HistoryError::Degraded(_)), "got {err:?}");
        assert!(fb.degraded(), "the failed primary claim trips degraded");
        // A second attempt (already degraded) also fails closed — never Fresh.
        assert!(matches!(
            fb.claim_idempotency("k", "fp", "r2", Duration::from_secs(60))
                .await,
            Err(HistoryError::Degraded(_))
        ));
    }

    /// Cluster coordination never falls through to memory: an owner-fenced
    /// finalize that "won" in memory would report a success the primary never
    /// saw, and a pending run kept in memory is never claimed.
    #[tokio::test]
    async fn cluster_coordination_fails_closed_when_the_primary_is_unreachable() {
        let fb = FallbackHistory::healthy(Box::new(AlwaysFail), Duration::from_secs(60), "test");
        let mut rec = RunRecord::queued(
            "r1".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.status = RunStatus::Pending;
        assert!(matches!(
            fb.upsert_coordinated(&rec).await,
            Err(HistoryError::Degraded(_))
        ));
        assert!(fb.degraded());
        assert!(
            fb.get("r1").await.unwrap().is_none(),
            "nothing kept in memory"
        );
        assert!(matches!(
            fb.finalize_owned(&rec).await,
            Err(HistoryError::Degraded(_))
        ));
        assert!(
            fb.claim_pending(4, &crate::serve::pools::default_only())
                .await
                .is_err()
        );
        assert!(fb.reclaim_orphans(3).await.is_err());
        assert!(fb.cancel_pending("r1").await.is_err());
        assert!(fb.request_cancel("r1").await.is_err());
        assert!(
            fb.claim_shards(4, &crate::serve::pools::default_only())
                .await
                .is_err()
        );
        assert!(fb.pending_by_pool().await.is_err());
        assert!(fb.stranded_pending(&[], chrono::Utc::now()).await.is_err());
        assert!(fb.fail_pending(&rec).await.is_err());
        assert!(
            fb.finalize_sharded_parent("r1", RunStatus::Completed, chrono::Utc::now(), None)
                .await
                .is_err()
        );
        // A plain record write still degrades to memory, as before.
        fb.upsert(&rec).await.unwrap();
        assert!(fb.get("r1").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn log_delivery_is_forwarded() {
        let fb = FallbackHistory::degraded_at_startup(Duration::from_secs(60), "test");
        let line = crate::serve::history::RunLogLine {
            seq: 10,
            ts: Utc::now().to_rfc3339(),
            level: "INFO".into(),
            line: "x".into(),
            attrs: Default::default(),
        };
        fb.record_run_logs("r", &[line]).await.unwrap();
        assert_eq!(fb.log_ship_rows(true).await.unwrap().len(), 1);
        assert!(
            fb.log_ship_claim("r", Duration::from_secs(5))
                .await
                .unwrap()
        );
        assert!(fb.log_ship_fail("r", "down").await.unwrap());
        assert!(fb.log_ship_ack("r", 10).await.unwrap());
        fb.log_ship_add_dropped("r", 2).await.unwrap();
        fb.log_ship_mark_notified("r", false, true).await.unwrap();
        fb.log_ship_release("r").await.unwrap();
        let row = fb.log_ship_row("r").await.unwrap().unwrap();
        assert_eq!((row.dropped, row.notified_drop), (2, true));
        assert_eq!(fb.run_log_stats("r", None, None).await.unwrap().lines, 1);
        assert_eq!(fb.delete_run_logs_through("r", 10).await.unwrap(), 1);
        let live = Duration::from_secs(60);
        assert_eq!(fb.log_ship_writer_floor("r", live).await.unwrap(), Some(10));
        fb.log_ship_writer_mark("r", 20).await.unwrap();
        assert_eq!(fb.log_ship_writer_floor("r", live).await.unwrap(), Some(20));
        fb.log_ship_writer_done("r").await.unwrap();
        assert_eq!(fb.log_ship_writer_floor("r", live).await.unwrap(), None);
        fb.log_ship_forget("r").await.unwrap();
        assert!(fb.log_ship_row("r").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn claim_uses_memory_when_started_degraded() {
        // No primary ever existed → the in-memory store is authoritative, so
        // idempotency works normally (no split is possible).
        let fb = FallbackHistory::degraded_at_startup(Duration::from_secs(60), "test");
        assert_eq!(
            fb.claim_idempotency("k", "fp", "r1", Duration::from_secs(60))
                .await
                .unwrap(),
            Claim::Fresh
        );
        assert_eq!(
            fb.claim_idempotency("k", "fp", "r2", Duration::from_secs(60))
                .await
                .unwrap(),
            Claim::Replay("r1".into())
        );
    }

    #[tokio::test]
    async fn degraded_at_startup_uses_memory_only() {
        let fb = FallbackHistory::degraded_at_startup(Duration::from_secs(60), "test");
        assert!(fb.degraded());
        let mut rec = RunRecord::queued(
            "r2".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.status = RunStatus::Completed;
        rec.finished_at = Some(chrono::Utc::now());
        fb.upsert(&rec).await.unwrap();
        assert_eq!(
            fb.get("r2").await.unwrap().unwrap().status,
            RunStatus::Completed
        );
        assert_eq!(fb.delete("r2").await.unwrap(), DeleteOutcome::Deleted);
    }

    #[tokio::test]
    async fn shard_methods_delegate_to_a_healthy_primary() {
        use crate::serve::history::memory::MemoryHistory;
        use crate::serve::history::{ReclaimReport, ShardProgress};
        // A healthy (memory) primary → the shard methods delegate via `via!`;
        // memory's shard methods are inert, so we get the inert results back
        // (exercising the forwarding path).
        let fb = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "test",
        );
        assert_eq!(fb.insert_shards("r", &[]).await.unwrap(), 0);
        assert!(
            fb.claim_shards(4, &crate::serve::pools::default_only())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(fb.pending_by_pool().await.unwrap().is_empty());
        assert!(
            fb.stranded_pending(&[], Utc::now())
                .await
                .unwrap()
                .is_empty()
        );
        let rec = RunRecord::queued("r".into(), None, Default::default(), None, Utc::now());
        assert!(!fb.fail_pending(&rec).await.unwrap());
        assert_eq!(fb.renew_shard_leases().await.unwrap(), 0);
        assert_eq!(
            fb.reclaim_shards(3).await.unwrap(),
            ReclaimReport::default()
        );
        assert!(
            !fb.finalize_shard(
                "r",
                "0",
                super::super::ShardOutcome::Completed,
                super::super::Fence::Unclaimed
            )
            .await
            .unwrap()
        );
        assert_eq!(
            fb.shard_progress("r").await.unwrap(),
            ShardProgress::default()
        );
        assert!(!fb.degraded());
    }

    /// The peer sweep and the status-only finalize go to the primary while
    /// it is healthy; the status-only finalize fills in the elapsed time.
    #[tokio::test]
    async fn the_peer_sweep_and_status_finalize_reach_the_primary() {
        let fb = FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "sqlite",
        );
        assert_eq!(fb.recover_orphans_of_peers(&[]).await.unwrap(), 0);
        let started = Utc::now() - chrono::Duration::seconds(3);
        let mut rec = RunRecord::queued("r".into(), None, Default::default(), None, started);
        rec.status = RunStatus::Running;
        rec.started_at = Some(started);
        fb.upsert(&rec).await.unwrap();
        let written = fb
            .finalize_status_owned(
                "r",
                RunStatus::Failed,
                Utc::now(),
                Some("lost".into()),
                super::super::Fence::Unclaimed,
                &[],
            )
            .await
            .unwrap()
            .expect("written");
        assert_eq!(written.status, RunStatus::Failed);
        assert!(written.elapsed_secs.unwrap() >= 3.0);
        assert!(
            fb.finalize_status_owned(
                "r",
                RunStatus::Completed,
                Utc::now(),
                None,
                super::super::Fence::Unclaimed,
                &[],
            )
            .await
            .unwrap()
            .is_none(),
            "already terminal"
        );
        assert!(
            fb.finalize_status_owned(
                "nope",
                RunStatus::Failed,
                Utc::now(),
                None,
                super::super::Fence::Unclaimed,
                &[],
            )
            .await
            .unwrap()
            .is_none()
        );
    }
}
