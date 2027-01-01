//! `faucet serve` log shipping (#806): the run-history log store (#529) is
//! the durable buffer; this module ships it over OTLP, keeps each run's
//! delivery watermark, and applies delivery-aware retention and the buffer
//! bounds.
//!
//! In a cluster every instance runs the shipper; a run is shipped by the
//! instance holding its delivery lease (`log_ship_claim`), so one run is never
//! shipped by two instances at once, and a peer picks up a run whose shipper
//! died once its lease lapses.

use crate::logship::metrics::{self, BufferGauges, DropReason};
use crate::logship::{
    DeliveryState, LinkVars, LogExportView, ShipLine, derive_view, record::failing_past,
    render_link,
};
use crate::serve::config::ServeConfig;
use crate::serve::history::{HistoryError, LogShipRow, RunHistory, RunRecord};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

/// Lines per export request from the serve store.
pub const SHIP_BATCH: usize = 512;
/// Batches one run may send per pass before the shipper moves on.
const MAX_BATCHES_PER_RUN: usize = 16;
/// Lines younger than this are left for the next pass, so a line another
/// instance captured a moment earlier (and is still flushing) is not skipped.
pub const SETTLE: Duration = Duration::from_secs(2);
/// An instance that has not advanced its persisted watermark for this long is
/// treated as gone: its lines no longer hold back delivery (#862 M-099).
pub const WRITER_STALE: Duration = Duration::from_secs(120);
/// Shipping cadence while exports succeed.
const SHIP_EVERY: Duration = Duration::from_secs(2);
/// How long the exit path spends releasing leases a cut pass left held.
pub const RELEASE_GRACE: Duration = Duration::from_secs(3);
/// How long shutdown waits for the shipper to finish its pass before aborting it.
pub const SHIPPER_STOP_GRACE: Duration = Duration::from_secs(5);
/// How often retention + bounds run.
const MAINTAIN_EVERY: Duration = Duration::from_secs(60);

/// The durable-store ordering key of an instant: the high bits of
/// [`crate::serve::logs::persist_seq`].
pub fn seq_at(t: DateTime<Utc>) -> u64 {
    ((t.timestamp_micros().max(0) as u64) << 12) | 0xFFF
}

fn seq_time(seq: u64) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp_micros((seq >> 12) as i64)
}

/// The server's log-export settings and runtime.
pub struct LogExport {
    configured: bool,
    #[cfg(feature = "otel")]
    otel: Option<faucet_core::OtelConfig>,
    #[cfg(feature = "otel")]
    exporter: tokio::sync::OnceCell<Option<crate::logship::otlp::OtlpLogExporter>>,
    retention: Duration,
    max_age: Duration,
    max_bytes: u64,
    link_template: Option<String>,
    notify_after: Duration,
    lease_ttl: Duration,
    /// Run id -> passes that may hold its delivery lease. Counted before the
    /// claim, so a pass cut between claim and release (an abort, a dropped
    /// future at shutdown) still has its lease released at exit (#1168 R303).
    held: std::sync::Mutex<HashMap<String, usize>>,
    /// Run id -> the attributes its lines ship with (pipeline, tenant): set at
    /// submit and never changed, so one run-record read serves every pass
    /// (#1190, SERVE-AUTO-L8). Bounded by [`ATTRS_CACHE_CAP`].
    attrs: std::sync::Mutex<HashMap<String, BTreeMap<String, String>>>,
    /// Runs whose stored lines the retention pass has looked at once since
    /// they went idle: an idle row is skipped only after that, because the
    /// delivery row's sequences cannot show a line whose own sequence is
    /// unreadable (#1190, AUTO-L9).
    damage_checked: std::sync::Mutex<std::collections::HashSet<String>>,
    #[cfg(feature = "notify")]
    notifiers: dashmap::DashMap<String, NotifierEntry>,
    #[cfg(all(feature = "encryption", feature = "notify"))]
    vault: std::sync::RwLock<Option<Arc<crate::serve::vault::Vault>>>,
}

/// A run's notifier and when it was last used, so an entry whose run ended
/// without a final delivery pass (an early return before the run started, a
/// run that ended after its last pass) is swept instead of kept for the life
/// of the process (#1190, SERVE-CORE-L15 / SERVE-AUTO-L2).
#[cfg(feature = "notify")]
struct NotifierEntry {
    notifier: Arc<crate::notify::Notifier>,
    used: std::sync::Mutex<std::time::Instant>,
}

#[cfg(feature = "notify")]
impl NotifierEntry {
    fn new(notifier: Arc<crate::notify::Notifier>) -> Self {
        Self {
            notifier,
            used: std::sync::Mutex::new(std::time::Instant::now()),
        }
    }

    fn touch(&self) -> Arc<crate::notify::Notifier> {
        if let Ok(mut used) = self.used.lock() {
            *used = std::time::Instant::now();
        }
        self.notifier.clone()
    }

    fn idle(&self) -> Duration {
        self.used.lock().map(|u| u.elapsed()).unwrap_or_default()
    }
}

/// How long a notifier may sit unused before the sweep drops it. A dropped
/// entry is rebuilt from the run's stored config when it is needed again.
#[cfg(feature = "notify")]
pub const NOTIFIER_LINGER: Duration = Duration::from_secs(3600);

/// Whether a delivery row needs nothing from the retention pass: its stored
/// positions read, every captured line is delivered, and the delivery is still
/// inside the retention window (so no delivered line is due to be purged).
/// Every other condition the pass acts on (a damaged row, lines past the age
/// or size bound, a run record that is gone) needs undelivered lines or an
/// expired window.
pub(crate) fn is_idle(row: &LogShipRow, now: DateTime<Utc>, retention: Duration) -> bool {
    !row.damaged
        && row.delivered_seq.is_some_and(|d| d >= row.total_seq)
        && row
            .delivered_at
            .is_some_and(|at| now - at < chrono::Duration::from_std(retention).unwrap_or_default())
}

/// Runs whose shipping attributes are cached.
const ATTRS_CACHE_CAP: usize = 1_024;
/// Idle runs remembered as already looked at.
const DAMAGE_CHECKED_CAP: usize = ATTRS_CACHE_CAP * 8;

/// Runs shipped concurrently in one pass (each under its own lease).
const SHIP_CONCURRENCY: usize = 4;

/// What one shipping pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShipSummary {
    pub shipped: u64,
    pub failed: bool,
    /// Runs another instance is shipping.
    pub skipped: usize,
}

/// What one retention pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintainSummary {
    pub purged: usize,
    pub dropped_max_age: u64,
    pub dropped_max_bytes: u64,
    /// Lines passed over or deleted because a stored sequence was unreadable.
    pub dropped_position_lost: u64,
    pub gauges: BufferGauges,
}

impl LogExport {
    /// From the server config: shipping is on when `--otel-config` exports
    /// `logs` (and the binary has the `otel` feature).
    pub fn from_config(cfg: &ServeConfig) -> Self {
        let wants = cfg
            .otel
            .as_ref()
            .is_some_and(|o| o.exports(faucet_core::OtelSignal::Logs));
        Self {
            configured: wants && cfg!(feature = "otel"),
            #[cfg(feature = "otel")]
            otel: cfg.otel.clone(),
            #[cfg(feature = "otel")]
            exporter: tokio::sync::OnceCell::new(),
            retention: cfg.log_retention,
            max_age: cfg.log_buffer.max_age,
            max_bytes: cfg.log_buffer.max_bytes,
            link_template: cfg.log_buffer.link_template.clone(),
            notify_after: cfg.log_buffer.notify_after,
            lease_ttl: cfg.lease_ttl,
            held: std::sync::Mutex::new(HashMap::new()),
            attrs: std::sync::Mutex::new(HashMap::new()),
            damage_checked: std::sync::Mutex::new(std::collections::HashSet::new()),
            #[cfg(feature = "notify")]
            notifiers: dashmap::DashMap::new(),
            #[cfg(all(feature = "encryption", feature = "notify"))]
            vault: std::sync::RwLock::new(None),
        }
    }

    /// The vault key that opens a sealed run's params, for the
    /// notifications of a run another instance executed (#956).
    #[cfg(feature = "encryption")]
    pub fn set_vault(&self, vault: Option<Arc<crate::serve::vault::Vault>>) {
        #[cfg(feature = "notify")]
        {
            *self.vault.write().unwrap_or_else(|e| e.into_inner()) = vault;
        }
        #[cfg(not(feature = "notify"))]
        let _ = vault;
    }

    #[cfg(feature = "notify")]
    fn open_sealed(&self, run_id: &str, stored: &str) -> Result<serde_json::Value, String> {
        #[cfg(feature = "encryption")]
        {
            let vault = self.vault.read().unwrap_or_else(|e| e.into_inner()).clone();
            crate::serve::sealed::open_with(vault.as_deref(), run_id, stored)
        }
        #[cfg(not(feature = "encryption"))]
        {
            let _ = (run_id, stored);
            Err("this instance was built without the `encryption` feature".into())
        }
    }

    /// Whether log shipping is on.
    pub fn configured(&self) -> bool {
        self.configured
    }

    /// The `--otel-config` asked for logs but this binary cannot ship them.
    pub fn unsupported(cfg: &ServeConfig) -> bool {
        !cfg!(feature = "otel")
            && cfg
                .otel
                .as_ref()
                .is_some_and(|o| o.exports(faucet_core::OtelSignal::Logs))
    }

    /// Remember a run's notifier so a later export failure reaches the
    /// channels of the run's own `notifications:` block.
    #[cfg(feature = "notify")]
    pub fn register_notifier(&self, run_id: &str, notifier: Arc<crate::notify::Notifier>) {
        if self.configured {
            self.notifiers
                .insert(run_id.to_string(), NotifierEntry::new(notifier));
            crate::serve::metrics::set_log_export_notifiers(self.notifiers.len());
        }
    }

    /// Drop the notifiers unused for `linger`; how many were dropped.
    #[cfg(feature = "notify")]
    pub fn sweep_notifiers(&self, linger: Duration) -> usize {
        let before = self.notifiers.len();
        self.notifiers.retain(|_, e| e.idle() < linger);
        crate::serve::metrics::set_log_export_notifiers(self.notifiers.len());
        before.saturating_sub(self.notifiers.len())
    }

    /// Notifiers held now (tests, the gauge).
    #[cfg(feature = "notify")]
    pub fn notifier_count(&self) -> usize {
        self.notifiers.len()
    }

    #[cfg(feature = "notify")]
    async fn notifier_for(
        &self,
        history: &dyn RunHistory,
        rec: Option<&RunRecord>,
        run_id: &str,
    ) -> Option<Arc<crate::notify::Notifier>> {
        if let Some(entry) = self.notifiers.get(run_id) {
            return Some(entry.touch());
        }
        let body = rec?.config_body.as_deref()?;
        #[cfg(feature = "encryption")]
        let opened = {
            let vault = self.vault.read().unwrap_or_else(|e| e.into_inner()).clone();
            crate::serve::sealed::open_body_with(vault.as_deref(), run_id, body)
        };
        #[cfg(not(feature = "encryption"))]
        let opened = crate::serve::sealed::open_body_with(run_id, body);
        let opened = match opened {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    run_id,
                    reason = %e,
                    "not notifying log_export_failed from a sealed stored config"
                );
                return None;
            }
        };
        let body = &*opened;
        let body = match crate::serve::sealed::unseal_with(
            history,
            |stored| self.open_sealed(run_id, stored),
            run_id,
            body,
        )
        .await
        {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    run_id,
                    reason = %e,
                    "not notifying log_export_failed from the stored config of a sealed run"
                );
                return None;
            }
        };
        let n = notifier_from_body(&body, rec.and_then(crate::runtime::record_reference_policy))?;
        self.notifiers
            .insert(run_id.to_string(), NotifierEntry::new(n.clone()));
        crate::serve::metrics::set_log_export_notifiers(self.notifiers.len());
        Some(n)
    }

    /// The link to a run's logs in the log service.
    pub fn link(&self, rec: &RunRecord) -> Option<String> {
        let t = self.link_template.as_deref()?;
        Some(render_link(
            t,
            &LinkVars {
                run_id: rec.run_id.clone(),
                pipeline: rec.name.clone().unwrap_or_default(),
                row: String::new(),
                tenant: rec.tenant.clone().unwrap_or_default(),
                started_at: rec.started_at.or(Some(rec.submitted_at)),
                ended_at: rec.finished_at,
            },
        ))
    }

    /// A run's delivery state.
    pub async fn delivery(
        history: &dyn RunHistory,
        run_id: &str,
    ) -> Result<(Option<LogShipRow>, DeliveryState), HistoryError> {
        let row = history.log_ship_row(run_id).await?;
        let after = row.as_ref().and_then(|r| r.delivered_seq);
        let pending = history.run_log_stats(run_id, after, None).await?;
        let st = DeliveryState {
            delivered_seq: after,
            total_seq: row.as_ref().map(|r| r.total_seq).filter(|t| *t > 0),
            pending_lines: pending.lines,
            dropped_lines: row.as_ref().map(|r| r.dropped).unwrap_or(0),
            last_error: row.as_ref().and_then(|r| r.last_error.clone()),
            last_attempt_at: row.as_ref().and_then(|r| r.last_attempt_at),
            failing_since: row.as_ref().and_then(|r| r.failing_since),
            delivered_at: row.as_ref().and_then(|r| r.delivered_at),
        };
        Ok((row, st))
    }

    /// The `log_export` object for `GET /v1/runs/{id}`.
    pub async fn view(&self, history: &dyn RunHistory, rec: &RunRecord) -> LogExportView {
        let st = match Self::delivery(history, &rec.run_id).await {
            Ok((_, st)) => st,
            Err(e) => {
                tracing::warn!(run_id = %rec.run_id, error = %e, "reading the log-delivery state failed");
                DeliveryState::default()
            }
        };
        let mut v = derive_view(self.configured, &st);
        v.link = self.link(rec);
        v
    }

    #[cfg(feature = "otel")]
    async fn exporter(&self) -> Option<&crate::logship::otlp::OtlpLogExporter> {
        self.exporter
            .get_or_init(|| async {
                let cfg = self.otel.as_ref()?;
                match crate::logship::otlp::OtlpLogExporter::new(cfg) {
                    Ok(e) => Some(e),
                    Err(e) => {
                        tracing::error!("log shipping disabled: {e}");
                        None
                    }
                }
            })
            .await
            .as_ref()
    }

    /// One shipping pass over every run with undelivered lines.
    pub async fn ship_once(&self, history: &dyn RunHistory) -> Result<ShipSummary, HistoryError> {
        self.ship_with(history, SETTLE).await
    }

    /// [`ship_once`](Self::ship_once), leaving lines younger than `settle`.
    pub async fn ship_with(
        &self,
        history: &dyn RunHistory,
        settle: Duration,
    ) -> Result<ShipSummary, HistoryError> {
        let mut summary = ShipSummary::default();
        if !self.configured || !self.exporter_ready().await {
            return Ok(summary);
        }
        use futures::StreamExt as _;
        let rows = history.log_ship_rows(true).await?;
        let mut first_error = None;
        let mut results = futures::stream::iter(rows)
            .map(|row| self.ship_row(history, row, settle))
            .buffer_unordered(SHIP_CONCURRENCY);
        while let Some(result) = results.next().await {
            match result {
                Ok(one) => {
                    summary.shipped += one.shipped;
                    summary.failed |= one.failed;
                    summary.skipped += one.skipped;
                }
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }
        Ok(summary)
    }

    /// One run of a pass: claim its lease, ship what is pending, release.
    async fn ship_row(
        &self,
        history: &dyn RunHistory,
        row: LogShipRow,
        settle: Duration,
    ) -> Result<ShipSummary, HistoryError> {
        let mut summary = ShipSummary::default();
        // Counted before the claim: a cancel between a successful claim
        // and the insert would leak the lease.
        self.hold(&row.run_id);
        let claimed = match history.log_ship_claim(&row.run_id, self.lease_ttl).await {
            Ok(c) => c,
            Err(e) => {
                self.unhold(&row.run_id);
                return Err(e);
            }
        };
        if !claimed {
            self.unhold(&row.run_id);
            summary.skipped += 1;
            return Ok(summary);
        }
        // The listing may predate another instance's ack: ship from the
        // row as it is now that the lease is ours.
        // A failed read is an exit like any other: it must still release.
        let run_id = row.run_id.clone();
        let res = match history.log_ship_row(&run_id).await {
            Ok(fresh) => match self.repaired(history, fresh.unwrap_or(row)).await {
                Ok((Some(row), _)) if !row.damaged => {
                    self.ship_run(history, &row, settle, &mut summary).await
                }
                Ok(_) => Ok(()),
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        };
        // A claim is re-entrant for its owner, so another pass (the
        // shutdown flush beside the shipper) may hold the same lease:
        // release only when this was the last.
        if self.unhold(&run_id)
            && let Err(e) = history.log_ship_release(&run_id).await
        {
            tracing::warn!(run_id = %run_id, error = %e, "releasing the log-delivery lease failed");
        }
        res.map(|()| summary)
    }

    fn was_damage_checked(&self, run_id: &str) -> bool {
        self.damage_checked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(run_id)
    }

    fn note_damage_checked(&self, run_id: &str) {
        let mut set = self
            .damage_checked
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if set.len() >= DAMAGE_CHECKED_CAP
            && !set.contains(run_id)
            && let Some(victim) = set.iter().next().cloned()
        {
            // One entry goes, never the whole set: a wholesale clear would
            // send every idle row back through a claim and a read.
            set.remove(&victim);
        }
        set.insert(run_id.to_string());
    }

    /// A row that is not idle again may have gained lines since it was
    /// looked at: the next time it is idle it is looked at once more.
    fn forget_damage_checked(&self, run_id: &str) {
        self.damage_checked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(run_id);
    }

    fn hold(&self, run_id: &str) {
        *self
            .held
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(run_id.to_string())
            .or_default() += 1;
    }

    /// Drop one hold; `true` when it was the last.
    fn unhold(&self, run_id: &str) -> bool {
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        match held.get_mut(run_id) {
            Some(n) if *n > 1 => {
                *n -= 1;
                false
            }
            Some(_) => {
                held.remove(run_id);
                true
            }
            None => true,
        }
    }

    /// Runs whose lease this instance may still hold.
    pub fn held_runs(&self) -> Vec<String> {
        self.held
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    /// Release every lease a cut pass may have left (shutdown). Best effort
    /// and bounded: each release is instance-fenced, so it cannot release a
    /// peer's lease; a hard kill is still covered by the lease TTL.
    pub async fn release_held(&self, history: &dyn RunHistory, grace: Duration) {
        let runs: Vec<String> = {
            let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
            held.drain().map(|(run, _)| run).collect()
        };
        if runs.is_empty() {
            return;
        }
        tracing::warn!(
            runs = runs.len(),
            "releasing log-delivery leases a cut shipping pass left held"
        );
        let release = async {
            for run in &runs {
                match history.log_ship_release(run).await {
                    Ok(()) => tracing::debug!(run_id = %run, "released a held log-delivery lease"),
                    Err(e) => {
                        tracing::warn!(run_id = %run, error = %e, "releasing the log-delivery lease failed")
                    }
                }
            }
        };
        let _ = tokio::time::timeout(grace, release).await;
    }

    /// Refresh the row after attempting repair under the held lease.
    async fn repaired(
        &self,
        history: &dyn RunHistory,
        row: LogShipRow,
    ) -> Result<(Option<LogShipRow>, u64), HistoryError> {
        if !row.damaged {
            return Ok((Some(row), 0));
        }
        let done = history.log_ship_repair(&row.run_id).await?;
        if done.position_reset {
            metrics::dropped(DropReason::PositionLost, done.lost_lines);
            tracing::warn!(
                run_id = %row.run_id,
                lost_lines = done.lost_lines,
                "the stored log-delivery position of this run was unreadable; delivery resumes \
                 after the newest buffered line and the lines before it are counted as dropped"
            );
            if done.lost_lines > 0 {
                self.notify_dropped(history, &row.run_id).await?;
            }
        }
        let row = history.log_ship_row(&row.run_id).await?;
        Ok((row, done.lost_lines))
    }

    /// Notify a run's dropped lines once.
    async fn notify_dropped(
        &self,
        history: &dyn RunHistory,
        run_id: &str,
    ) -> Result<(), HistoryError> {
        let (row, st) = Self::delivery(history, run_id).await?;
        if row.is_some_and(|r| !r.notified_drop) {
            let rec = history.get(run_id).await?;
            self.notify(
                history,
                rec.as_ref(),
                run_id,
                &st,
                "buffered log lines were dropped before delivery",
            )
            .await;
            history
                .log_ship_mark_notified(run_id, st.failing_since.is_some(), true)
                .await?;
        }
        Ok(())
    }

    async fn exporter_ready(&self) -> bool {
        #[cfg(feature = "otel")]
        {
            self.exporter().await.is_some()
        }
        #[cfg(not(feature = "otel"))]
        {
            false
        }
    }

    async fn export(
        &self,
        run_attrs: &BTreeMap<String, String>,
        lines: &[ShipLine],
    ) -> crate::logship::ExportOutcome {
        let unavailable = |m: &str| crate::logship::ExportOutcome {
            error: Some(crate::logship::ExportError {
                payload_rejected: false,
                message: m.to_string(),
                detail: m.to_string(),
            }),
            ..Default::default()
        };
        #[cfg(feature = "otel")]
        {
            match self.exporter().await {
                Some(e) => e.export_isolating(run_attrs, lines).await,
                None => unavailable("the OTLP log exporter could not be built"),
            }
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = (run_attrs, lines);
            unavailable("this binary was built without the `otel` feature")
        }
    }

    async fn ship_run(
        &self,
        history: &dyn RunHistory,
        row: &LogShipRow,
        settle: Duration,
        summary: &mut ShipSummary,
    ) -> Result<(), HistoryError> {
        let (rec, run_attrs) = self.attrs_of(history, &row.run_id).await?;
        let mut cap = seq_at(Utc::now() - chrono::Duration::from_std(settle).unwrap_or_default());
        if let Some(floor) = history
            .log_ship_writer_floor(&row.run_id, WRITER_STALE)
            .await?
        {
            cap = cap.min(floor);
        }
        let mut after = row.delivered_seq;
        for batch in 0..MAX_BATCHES_PER_RUN {
            if batch > 0 && !history.log_ship_claim(&row.run_id, self.lease_ttl).await? {
                tracing::warn!(run_id = %row.run_id, "lost the log-delivery lease mid-pass");
                return Ok(());
            }
            let page = history
                .list_run_logs(&row.run_id, after, SHIP_BATCH)
                .await?;
            let full = page.lines.len() == SHIP_BATCH;
            let lines: Vec<ShipLine> = page
                .lines
                .into_iter()
                .filter(|l| l.seq <= cap)
                .map(|l| ShipLine::from_rendered(l.seq, &l.ts, &l.level, &l.line, l.attrs))
                .collect();
            if lines.is_empty() {
                break;
            }
            let out = self.export(&run_attrs, &lines).await;
            if let Some(last) = out
                .handled
                .checked_sub(1)
                .and_then(|i| lines.get(i))
                .map(|l| l.seq)
            {
                let delivered = out.handled as u64 - out.dropped;
                metrics::shipped(delivered);
                summary.shipped += delivered;
                if out.dropped > 0 {
                    metrics::dropped(DropReason::Rejected, out.dropped);
                    history
                        .log_ship_add_dropped(&row.run_id, out.dropped)
                        .await?;
                }
                if !history.log_ship_ack(&row.run_id, last).await? {
                    tracing::warn!(run_id = %row.run_id, "lost the log-delivery lease mid-pass");
                    return Ok(());
                }
                after = Some(last);
            }
            if let Some(e) = out.error {
                metrics::export_error();
                summary.failed = true;
                tracing::warn!(run_id = %row.run_id, error = %e.detail, "shipping run logs failed");
                let stored = crate::secrets::registry::redact_message(&e.message);
                history.log_ship_fail(&row.run_id, &stored).await?;
                break;
            }
            if !full {
                break;
            }
        }
        self.after_pass(history, rec.as_ref(), &row.run_id).await
    }

    /// The attributes a run's lines ship with, from the cache after the first
    /// pass; the run record is returned only when it was read to build them.
    async fn attrs_of(
        &self,
        history: &dyn RunHistory,
        run_id: &str,
    ) -> Result<(Option<RunRecord>, BTreeMap<String, String>), HistoryError> {
        if let Some(cached) = self
            .attrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(run_id)
            .cloned()
        {
            return Ok((None, cached));
        }
        let rec = history.get(run_id).await?;
        let attrs = run_attrs(run_id, rec.as_ref());
        // A run with no record yet is not cached: its attributes are still
        // unknown.
        if rec.is_some() {
            let mut cache = self.attrs.lock().unwrap_or_else(|e| e.into_inner());
            if cache.len() >= ATTRS_CACHE_CAP
                && !cache.contains_key(run_id)
                && let Some(victim) = cache.keys().next().cloned()
            {
                cache.remove(&victim);
            }
            cache.insert(run_id.to_string(), attrs.clone());
        }
        Ok((rec, attrs))
    }

    /// Notify a run whose export has been failing past `notify_after`, and
    /// forget its notifier once everything is delivered.
    async fn after_pass(
        &self,
        history: &dyn RunHistory,
        rec: Option<&RunRecord>,
        run_id: &str,
    ) -> Result<(), HistoryError> {
        let (row, st) = Self::delivery(history, run_id).await?;
        let Some(row) = row else {
            return Ok(());
        };
        let failing = !row.notified_failure && failing_past(&st, self.notify_after, Utc::now());
        // The record is read only when this needs it (a notification, or the
        // terminal check once nothing is pending).
        let fetched = if rec.is_none() && (failing || st.pending_lines == 0) {
            history.get(run_id).await?
        } else {
            None
        };
        let rec = rec.or(fetched.as_ref());
        if failing {
            self.notify(history, rec, run_id, &st, "OTLP log export keeps failing")
                .await;
            history
                .log_ship_mark_notified(run_id, true, row.notified_drop)
                .await?;
        }
        #[cfg(feature = "notify")]
        if st.pending_lines == 0 && rec.is_some_and(|r| r.status.is_terminal()) {
            self.notifiers.remove(run_id);
            crate::serve::metrics::set_log_export_notifiers(self.notifiers.len());
        }
        if st.pending_lines == 0 && rec.is_some_and(|r| r.status.is_terminal()) {
            self.attrs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(run_id);
        }
        Ok(())
    }

    async fn notify(
        &self,
        history: &dyn RunHistory,
        rec: Option<&RunRecord>,
        run_id: &str,
        st: &DeliveryState,
        reason: &str,
    ) {
        #[cfg(feature = "notify")]
        if let Some(n) = self.notifier_for(history, rec, run_id).await {
            let pipeline = rec.and_then(|r| r.name.clone()).unwrap_or_default();
            n.emit(crate::notify::NotifyEvent::log_export_failed(
                &pipeline,
                "",
                run_id,
                st.pending_lines,
                st.dropped_lines,
                st.last_error.as_deref().unwrap_or(reason),
            ))
            .await;
        }
        let _ = (history, rec, run_id, st, reason);
    }

    /// Retention and bounds. With shipping on, delivered lines are kept for
    /// `retention` after delivery and undelivered ones until delivered,
    /// bounded by `max_age` / `max_bytes` (oldest dropped first, counted on
    /// the run). Without it, plain time-based retention.
    pub async fn maintain(
        &self,
        history: &dyn RunHistory,
    ) -> Result<MaintainSummary, HistoryError> {
        let mut s = MaintainSummary::default();
        let now = Utc::now();
        #[cfg(feature = "notify")]
        self.sweep_notifiers(NOTIFIER_LINGER);
        if !self.configured {
            if !self.retention.is_zero() {
                s.purged += history.purge_run_logs(self.retention).await?;
            }
            for row in history.log_ship_rows(false).await? {
                if history.run_log_stats(&row.run_id, None, None).await?.lines == 0 {
                    history.log_ship_forget(&row.run_id).await?;
                }
            }
            return Ok(s);
        }
        // Each run is maintained under its delivery lease, so cluster members
        // never drop or count the same lines twice, nor act on a stale row.
        let mut held: Vec<String> = Vec::new();
        let res = self.maintain_held(history, now, &mut held, &mut s).await;
        for run_id in held {
            if let Err(e) = history.log_ship_release(&run_id).await {
                tracing::warn!(run_id = %run_id, error = %e, "releasing the log-delivery lease failed");
            }
        }
        res.map(|()| s)
    }

    async fn maintain_held(
        &self,
        history: &dyn RunHistory,
        now: DateTime<Utc>,
        held: &mut Vec<String>,
        s: &mut MaintainSummary,
    ) -> Result<(), HistoryError> {
        let age_cut = seq_at(now - chrono::Duration::from_std(self.max_age).unwrap_or_default());
        let mut pending: Vec<(LogShipRow, u64, u64)> = Vec::new();
        let mut dropped_runs: Vec<String> = Vec::new();
        for listed in history.log_ship_rows(false).await? {
            // A fully delivered row inside its retention window has nothing to
            // purge, bound, repair or count: skip it without a lease write
            // (#1190, SERVE-AUTO-L9).
            let idle = is_idle(&listed, now, self.retention);
            if idle && self.was_damage_checked(&listed.run_id) {
                continue;
            }
            if !idle {
                self.forget_damage_checked(&listed.run_id);
            }
            if !history
                .log_ship_claim(&listed.run_id, self.lease_ttl)
                .await?
            {
                continue;
            }
            held.push(listed.run_id.clone());
            if idle {
                self.note_damage_checked(&listed.run_id);
            }
            let row = history
                .log_ship_row(&listed.run_id)
                .await?
                .unwrap_or(listed);
            let (row, lost) = self.repaired(history, row).await?;
            s.dropped_position_lost += lost;
            let Some(row) = row else {
                continue;
            };
            let unreadable = history.delete_damaged_run_logs(&row.run_id).await?;
            if unreadable > 0 {
                s.purged += unreadable as usize;
                metrics::dropped(DropReason::PositionLost, unreadable);
                s.dropped_position_lost += unreadable;
                tracing::warn!(
                    run_id = %row.run_id,
                    lines = unreadable,
                    "deleted buffered log lines whose stored sequence was unreadable; they are \
                     counted as dropped"
                );
                dropped_runs.push(row.run_id.clone());
            }
            if let (Some(d), Some(at)) = (row.delivered_seq, row.delivered_at)
                && now - at >= chrono::Duration::from_std(self.retention).unwrap_or_default()
            {
                s.purged += history.delete_run_logs_through(&row.run_id, d).await?;
            }
            let old = history
                .run_log_stats(&row.run_id, row.delivered_seq, Some(age_cut))
                .await?;
            if old.lines > 0 {
                s.purged += history
                    .delete_run_logs_through(&row.run_id, age_cut)
                    .await?;
                history.log_ship_add_dropped(&row.run_id, old.lines).await?;
                metrics::dropped(DropReason::MaxAge, old.lines);
                s.dropped_max_age += old.lines;
                dropped_runs.push(row.run_id.clone());
            }
            let left = history
                .run_log_stats(&row.run_id, row.delivered_seq, None)
                .await?;
            if left.lines > 0 {
                pending.push((row, left.bytes, left.min_seq.unwrap_or(u64::MAX)));
            } else if history.get(&row.run_id).await?.is_none()
                && history.run_log_stats(&row.run_id, None, None).await?.lines == 0
            {
                history.log_ship_forget(&row.run_id).await?;
            }
        }
        let total: u64 = pending.iter().map(|p| p.1).sum();
        if total > self.max_bytes {
            let mut excess = total - self.max_bytes;
            pending.sort_by_key(|p| p.2);
            for (row, bytes, _) in pending.iter_mut() {
                if excess == 0 {
                    break;
                }
                let (n, freed, through) = self.oldest_lines(history, row, excess).await?;
                if n == 0 {
                    continue;
                }
                s.purged += history
                    .delete_run_logs_through(&row.run_id, through)
                    .await?;
                history.log_ship_add_dropped(&row.run_id, n).await?;
                metrics::dropped(DropReason::MaxBytes, n);
                s.dropped_max_bytes += n;
                excess = excess.saturating_sub(freed);
                *bytes = bytes.saturating_sub(freed);
                dropped_runs.push(row.run_id.clone());
            }
        }
        for (row, bytes, min_seq) in &pending {
            let left = history
                .run_log_stats(&row.run_id, row.delivered_seq, None)
                .await?;
            s.gauges.lines += left.lines;
            s.gauges.bytes += (*bytes).min(left.bytes);
            if let Some(t) = left.min_seq.or(Some(*min_seq)).and_then(seq_time) {
                s.gauges.oldest_secs = s
                    .gauges
                    .oldest_secs
                    .max((now - t).num_seconds().max(0) as u64);
            }
        }
        metrics::set_buffer(s.gauges);
        dropped_runs.sort();
        dropped_runs.dedup();
        for run_id in dropped_runs {
            self.notify_dropped(history, &run_id).await?;
        }
        Ok(())
    }

    /// The oldest undelivered lines of a run covering `excess` bytes: their
    /// count, bytes and last sequence.
    async fn oldest_lines(
        &self,
        history: &dyn RunHistory,
        row: &LogShipRow,
        excess: u64,
    ) -> Result<(u64, u64, u64), HistoryError> {
        let (mut n, mut freed, mut through) = (0u64, 0u64, 0u64);
        let mut after = row.delivered_seq;
        while freed < excess {
            let page = history.list_run_logs(&row.run_id, after, 1000).await?;
            if page.lines.is_empty() {
                break;
            }
            for l in &page.lines {
                n += 1;
                freed += l.line.len() as u64;
                through = l.seq;
                if freed >= excess {
                    break;
                }
            }
            after = Some(through);
        }
        Ok((n, freed, through))
    }
}

/// The attributes put on every record of a run: its serve id, pipeline and
/// tenant.
pub fn run_attrs(run_id: &str, rec: Option<&RunRecord>) -> BTreeMap<String, String> {
    let mut a = BTreeMap::new();
    a.insert("serve_run_id".to_string(), run_id.to_string());
    if let Some(r) = rec {
        if let Some(n) = &r.name {
            a.insert("pipeline".to_string(), n.clone());
        }
        if let Some(t) = &r.tenant {
            a.insert("tenant".to_string(), t.clone());
        }
    }
    a
}

/// A notifier from a stored cluster run's config body (`notifications:`),
/// for a run shipped by an instance that did not execute it.
#[cfg(feature = "notify")]
pub fn notifier_from_body(
    body: &str,
    policy: Option<Arc<faucet_core::resolve::ReferencePolicy>>,
) -> Option<Arc<crate::notify::Notifier>> {
    let mut v: serde_json::Value = crate::yaml::from_str(body).ok()?;
    let mut n = v.get_mut("notifications")?.take();
    crate::interpolate::interpolate_value(&mut n).ok()?;
    let specs: Vec<crate::notify::NotificationSpec> = serde_json::from_value(n).ok()?;
    crate::notify::Notifier::from_specs_under(&specs, policy)
        .ok()
        .flatten()
}

/// The shipper task: a pass every couple of seconds (backing off while the
/// collector fails) and retention + bounds every minute.
#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
pub async fn run_loop(
    export: Arc<LogExport>,
    history: Arc<dyn RunHistory>,
    shutdown: tokio_util::sync::CancellationToken,
) {
    metrics::describe();
    let mut wait = SHIP_EVERY;
    let mut last_maintain: Option<std::time::Instant> = None;
    loop {
        if last_maintain.is_none_or(|t| t.elapsed() >= MAINTAIN_EVERY) {
            match export.maintain(history.as_ref()).await {
                Ok(s) if s.purged > 0 => {
                    crate::serve::metrics::inc_run_logs_purged(s.purged);
                    tracing::info!(purged = s.purged, "purged run logs past retention");
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "run-log retention pass failed"),
            }
            last_maintain = Some(std::time::Instant::now());
        }
        wait = match export.ship_once(history.as_ref()).await {
            Ok(s) if !s.failed => SHIP_EVERY,
            Ok(_) => backoff(wait),
            Err(e) => {
                tracing::warn!(error = %e, "run-log shipping pass failed");
                backoff(wait)
            }
        };
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

fn backoff(prev: Duration) -> Duration {
    let next = (prev * 2).min(Duration::from_secs(60));
    let jitter =
        u64::from(Utc::now().timestamp_subsec_millis()) % (next.as_millis() as u64 / 5 + 1);
    next + Duration::from_millis(jitter)
}

/// One last bounded pass at shutdown so the tail of the last runs ships.
pub async fn final_flush(export: &LogExport, history: &dyn RunHistory, grace: Duration) {
    if export.configured() {
        let _ = tokio::time::timeout(grace, export.ship_with(history, Duration::ZERO)).await;
    }
    // The timeout may have dropped the pass between claim and release.
    export.release_held(history, RELEASE_GRACE).await;
}

#[cfg(all(test, feature = "notify"))]
mod notifier_sweep_tests {
    use super::*;

    fn notifier() -> Arc<crate::notify::Notifier> {
        let spec: crate::notify::NotificationSpec = serde_json::from_value(serde_json::json!({
            "name": "hook",
            "on": ["run_failure"],
            "channel": {"type": "webhook", "config": {"url": "https://hooks.example/x"}}
        }))
        .unwrap();
        crate::notify::Notifier::from_specs(&[spec])
            .unwrap()
            .unwrap()
    }

    /// #1190 SERVE-CORE-L15 / SERVE-AUTO-L2: a notifier nobody used for the
    /// linger is dropped; a recently used one stays.
    #[test]
    #[allow(clippy::disallowed_methods)] // real elapsed time is what the sweep measures
    fn unused_notifiers_are_swept() {
        let mut export = LogExport::from_config(&crate::serve::test_support::test_config());
        export.configured = true;
        export.register_notifier("old", notifier());
        export.register_notifier("fresh", notifier());
        assert_eq!(export.notifier_count(), 2);
        std::thread::sleep(Duration::from_millis(30));
        // Using one refreshes it.
        let _ = export.notifiers.get("fresh").map(|e| e.touch());
        assert_eq!(export.sweep_notifiers(Duration::from_secs(3600)), 0);
        std::thread::sleep(Duration::from_millis(30));
        let _ = export.notifiers.get("fresh").map(|e| e.touch());
        assert_eq!(export.sweep_notifiers(Duration::from_millis(40)), 1);
        assert!(export.notifiers.contains_key("fresh"));
        assert!(!export.notifiers.contains_key("old"));
        assert_eq!(export.sweep_notifiers(Duration::ZERO), 1);
        assert_eq!(export.notifier_count(), 0);
    }
}

#[cfg(test)]
mod idle_tests {
    use super::*;

    fn row(total: u64, delivered: Option<u64>, ago_secs: i64, damaged: bool) -> LogShipRow {
        LogShipRow {
            run_id: "r".into(),
            total_seq: total,
            delivered_seq: delivered,
            delivered_at: delivered.map(|_| Utc::now() - chrono::Duration::seconds(ago_secs)),
            dropped: 0,
            last_error: None,
            last_attempt_at: None,
            failing_since: None,
            owner: None,
            lease_expires_at: None,
            notified_failure: false,
            notified_drop: false,
            damaged,
        }
    }

    /// #1190 SERVE-AUTO-L9: only a fully delivered, undamaged row inside the
    /// retention window is skipped.
    #[test]
    fn only_a_delivered_row_inside_retention_is_idle() {
        let now = Utc::now();
        let keep = Duration::from_secs(3600);
        assert!(is_idle(&row(10, Some(10), 5, false), now, keep));
        assert!(
            !is_idle(&row(10, Some(9), 5, false), now, keep),
            "undelivered lines"
        );
        assert!(
            !is_idle(&row(10, None, 0, false), now, keep),
            "never delivered"
        );
        assert!(!is_idle(&row(10, Some(10), 5, true), now, keep), "damaged");
        assert!(
            !is_idle(&row(10, Some(10), 7200, false), now, keep),
            "past retention"
        );
        assert!(
            !is_idle(&row(10, Some(10), 5, false), now, Duration::ZERO),
            "no retention"
        );
    }

    /// PR #1194 round 2 (R2C6, R2P5): the "looked at" set evicts one entry at
    /// its cap, never everything, and a run that is active again is forgotten
    /// so its next idle pass looks once more.
    #[test]
    fn the_damage_checked_set_evicts_singly_and_rearms() {
        let export = LogExport::from_config(&crate::serve::test_support::test_config());
        for i in 0..DAMAGE_CHECKED_CAP + 10 {
            export.note_damage_checked(&format!("run-{i}"));
        }
        let kept = (0..DAMAGE_CHECKED_CAP + 10)
            .filter(|i| export.was_damage_checked(&format!("run-{i}")))
            .count();
        assert_eq!(
            kept, DAMAGE_CHECKED_CAP,
            "one in, one out, never a wholesale clear"
        );
        export.note_damage_checked("again");
        assert!(export.was_damage_checked("again"));
        export.forget_damage_checked("again");
        assert!(!export.was_damage_checked("again"));
    }

    /// PR #1194 review (AUTO-L8): the run record is read once for a run's
    /// shipping attributes; later passes take them from the cache.
    #[tokio::test]
    async fn a_runs_shipping_attributes_are_read_once() {
        use crate::serve::history::memory::MemoryHistory;
        let export = LogExport::from_config(&crate::serve::test_support::test_config());
        let history = MemoryHistory::new(Duration::from_secs(60));
        let mut rec = RunRecord::queued(
            "run-1".into(),
            Some("orders".into()),
            BTreeMap::new(),
            None,
            Utc::now(),
        );
        rec.tenant = Some("acme".into());
        history.upsert(&rec).await.unwrap();

        let (read, attrs) = export.attrs_of(&history, "run-1").await.unwrap();
        assert!(read.is_some(), "the first pass reads the record");
        assert_eq!(attrs.get("pipeline").map(String::as_str), Some("orders"));
        assert_eq!(attrs.get("tenant").map(String::as_str), Some("acme"));

        history.delete("run-1").await.unwrap();
        let (again, cached) = export.attrs_of(&history, "run-1").await.unwrap();
        assert!(again.is_none(), "the second pass reads nothing");
        assert_eq!(cached, attrs);

        // A run with no record is not cached.
        let (none, bare) = export.attrs_of(&history, "ghost").await.unwrap();
        assert!(none.is_none());
        assert_eq!(bare.len(), 1);
        assert!(export.attrs.lock().unwrap().get("ghost").is_none());
    }
}
