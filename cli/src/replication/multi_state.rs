//! The durable marker of a multi-table mirror (#731) and the pure phase
//! transitions over it. It lives at `{name}::__replication__` (the single-table
//! marker's key, told apart by `version: 2`); each table's stream position
//! lives in its own state key `{name}::{table}`.

use crate::error::{CliError, CliResult};
use crate::replication::feed::TableLive;
#[cfg(test)]
use crate::replication::tables::DestinationId;
use crate::replication::tables::{Resolution, TablePlan};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Marker shape version for a multi-table mirror.
pub const MULTI_VERSION: u32 = 2;

/// Where one table is in its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TablePhase {
    /// Discovered, waiting for its snapshot.
    Pending,
    /// Snapshot running (or interrupted — redone on restart).
    Snapshotting,
    /// Snapshot done; its changes are routed from the shared stream.
    Active,
    /// Its pipeline kept failing; not routed until re-snapshotted.
    Paused,
    /// Gone from the source; not routed. The destination is left untouched.
    Dropped,
    /// Never mirrored (no primary key, destination collision, invalid config).
    Refused,
}

impl TablePhase {
    /// Lower-case name, as printed.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Snapshotting => "snapshotting",
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Dropped => "dropped",
            Self::Refused => "refused",
        }
    }
}

/// Snapshot bookkeeping for one table.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SnapshotProgress {
    /// When the current (or last) snapshot started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// When the last snapshot completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<DateTime<Utc>>,
    /// Rows written by completed snapshot ranges.
    #[serde(default)]
    pub rows: u64,
    /// Primary-key ranges in the snapshot (1 when read whole).
    #[serde(default)]
    pub shards_total: u64,
    /// Ranges completed.
    #[serde(default)]
    pub shards_done: u64,
    /// Snapshot attempts so far (a redo after a crash or a re-sync counts).
    #[serde(default)]
    pub attempts: u32,
}

/// Durable state of one mirrored table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableState {
    pub phase: TablePhase,
    /// When the table entered its current phase.
    pub since: DateTime<Utc>,
    /// The stream position its latest snapshot started from (it joins the
    /// stream there).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<Value>,
    #[serde(default)]
    pub snapshot: SnapshotProgress,
    /// Change records routed to the table since the mirror started.
    #[serde(default)]
    pub changes: u64,
    /// Last time the table confirmed a stream position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_applied_at: Option<DateTime<Utc>>,
    /// Consecutive stream cycles the table's pipeline failed.
    #[serde(default)]
    pub consecutive_failures: u32,
    /// Latest error (or refusal reason).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Upsert key in use.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key: Vec<String>,
    /// Destination write mode in use.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub write_mode: String,
    /// Node id (state-key segment).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    /// Catalog row estimate at discovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<u64>,
    /// Set when the table was snapshotted again into a destination the sink
    /// cannot replace: rows deleted at the source in between may remain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resync_required: Option<String>,
    /// The destination identity the table's rows go to (R170). Absent in a
    /// marker written before it existed, which adopts the current one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination: Option<DestinationState>,
    /// The destination keys the table's latest snapshot started with: a
    /// snapshot that finishes after the destination changed is not activated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_destination: Option<String>,
    /// The redacted destination uri differs from the one recorded: warned
    /// about, never a phase change (a DNS cutover or a restore onto a new host
    /// moves it without changing where the data belongs).
    #[serde(default, skip_serializing_if = "is_false")]
    pub destination_uri_changed: bool,
    /// Which snapshot the table's per-attempt snapshot state belongs to (R219):
    /// a new snapshot from a new captured position starts a new epoch.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub snapshot_epoch: u64,
    /// Consecutive cycles the table was dropped for making no progress (R173).
    /// Never counted toward `max_table_failures`.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub stalls: u32,
}

fn is_false(b: &bool) -> bool {
    !*b
}

fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}

/// The destination a table's rows go to (see
/// [`DestinationId`](crate::replication::tables::DestinationId)), with the
/// redacted `dataset_uri()` seen at the first discovery of a process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DestinationState {
    pub kind: String,
    pub keys: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

impl TableState {
    fn new(phase: TablePhase, now: DateTime<Utc>) -> Self {
        Self {
            phase,
            since: now,
            position: None,
            snapshot: SnapshotProgress::default(),
            changes: 0,
            last_applied_at: None,
            consecutive_failures: 0,
            last_error: None,
            key: Vec::new(),
            write_mode: String::new(),
            id: String::new(),
            estimated_rows: None,
            resync_required: None,
            destination: None,
            snapshot_destination: None,
            destination_uri_changed: false,
            snapshot_epoch: 0,
            stalls: 0,
        }
    }

    /// A table in `phase`, for tests in other modules.
    #[cfg(test)]
    pub(crate) fn new_for_tests(phase: TablePhase) -> Self {
        Self::new(phase, Utc::now())
    }

    fn set_phase(&mut self, phase: TablePhase, now: DateTime<Utc>) {
        if self.phase != phase {
            self.phase = phase;
            self.since = now;
        }
    }

    fn apply_plan(&mut self, plan: &TablePlan) {
        self.key = plan.key.clone();
        self.write_mode = plan.write_mode.clone();
        self.id = plan.id.clone();
        self.estimated_rows = plan.estimated_rows;
    }

    /// Fold the plan's destination identity in (R170). A marker with no stored
    /// destination adopts the current one. A change of the sink kind or the
    /// destination keys sends a table that was streaming, paused or
    /// snapshotting back to `Pending` so it is snapshotted again into its new
    /// destination (the old one is left untouched); returns whether it did.
    fn reconcile_destination(&mut self, plan: &TablePlan, now: DateTime<Utc>) -> bool {
        let want = &plan.destination;
        let current = DestinationState {
            kind: want.kind.clone(),
            keys: want.keys.clone(),
            uri: None,
        };
        let Some(stored) = self.destination.as_ref() else {
            self.destination = Some(current);
            return false;
        };
        if stored.kind == want.kind && stored.keys == want.keys {
            return false;
        }
        self.destination = Some(current);
        if !matches!(
            self.phase,
            TablePhase::Active | TablePhase::Paused | TablePhase::Snapshotting
        ) {
            return false;
        }
        self.set_phase(TablePhase::Pending, now);
        self.last_error = Some(
            "destination changed; the table is snapshotted again into its new destination".into(),
        );
        // `snapshot_destination` stays: a snapshot still running against the
        // old destination must not activate the table when it finishes.
        self.snapshot.finished_at = None;
        self.last_applied_at = None;
        self.consecutive_failures = 0;
        self.stalls = 0;
        true
    }
}

/// The multi-table marker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MirrorState {
    /// Always [`MULTI_VERSION`].
    pub version: u32,
    /// Per-table state, keyed by discovered name.
    #[serde(default)]
    pub tables: BTreeMap<String, TableState>,
    /// Last completed discovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovered_at: Option<DateTime<Utc>>,
    /// Last time the marker was written.
    pub updated_at: DateTime<Utc>,
}

impl MirrorState {
    /// Tables that own their destination: once a table has been accepted, a
    /// newly discovered table mapping to the same destination is the one refused.
    pub fn incumbents(&self) -> BTreeSet<String> {
        self.tables
            .iter()
            .filter(|(_, t)| {
                matches!(
                    t.phase,
                    TablePhase::Pending
                        | TablePhase::Snapshotting
                        | TablePhase::Active
                        | TablePhase::Paused
                )
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// A fresh marker with no tables.
    pub fn new(now: DateTime<Utc>) -> Self {
        Self {
            version: MULTI_VERSION,
            tables: BTreeMap::new(),
            discovered_at: None,
            updated_at: now,
        }
    }

    pub fn to_value(&self) -> CliResult<Value> {
        serde_json::to_value(self)
            .map_err(|e| CliError::Internal(format!("mirror state serialize: {e}")))
    }

    /// Parse a stored marker. A single-table marker (no `version`) is refused
    /// with a pointer at the cause rather than silently re-bootstrapped.
    pub fn from_value(v: Value) -> CliResult<Self> {
        if v.get("version").and_then(Value::as_u64) != Some(u64::from(MULTI_VERSION)) {
            return Err(CliError::Config(
                "the mirror's state holds a single-table marker; a multi-table mirror \
                 (`mirror.tables`) needs its own `name:` (or a fresh state store)"
                    .into(),
            ));
        }
        serde_json::from_value(v).map_err(|e| CliError::Config(format!("mirror state parse: {e}")))
    }

    /// Tables in `phase`, by name.
    pub fn in_phase(&self, phase: TablePhase) -> Vec<String> {
        self.tables
            .iter()
            .filter(|(_, t)| t.phase == phase)
            .map(|(n, _)| n.clone())
            .collect()
    }
}

/// What a discovery pass changed.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DiscoveryDiff {
    pub added: Vec<String>,
    pub dropped: Vec<String>,
    pub refused: Vec<String>,
    /// Live tables a discovery definitively refused: paused with the reason.
    pub paused: Vec<String>,
    /// Tables sent back to snapshot because their destination changed.
    pub resnapshotted: Vec<String>,
}

/// Fold a discovery result into the marker. `first` is the mirror's first
/// discovery (every match is added regardless of `follow`). A table missing
/// from `resolved` is marked dropped — its destination is never touched; a
/// dropped or refused table that comes back resolvable is re-snapshotted
/// (under `follow`).
pub fn reconcile_discovery(
    state: &mut MirrorState,
    resolved: &BTreeMap<String, Resolution>,
    follow: bool,
    now: DateTime<Utc>,
) -> DiscoveryDiff {
    let first = state.discovered_at.is_none();
    let mut diff = DiscoveryDiff::default();
    for (name, res) in resolved {
        match (state.tables.get_mut(name), res) {
            (None, _) if !first && !follow => {}
            (None, Resolution::Mirror(plan)) => {
                let mut t = TableState::new(TablePhase::Pending, now);
                t.apply_plan(plan);
                // Record where the table's rows go from the start, so a later
                // change of the destination is seen as a change (R170).
                t.reconcile_destination(plan, now);
                state.tables.insert(name.clone(), t);
                diff.added.push(name.clone());
            }
            (None, Resolution::Refused(reason)) => {
                let mut t = TableState::new(TablePhase::Refused, now);
                t.last_error = Some(reason.clone());
                state.tables.insert(name.clone(), t);
                diff.refused.push(name.clone());
            }
            (Some(t), Resolution::Mirror(plan)) => {
                if matches!(t.phase, TablePhase::Dropped | TablePhase::Refused) {
                    if !follow {
                        continue;
                    }
                    t.set_phase(TablePhase::Pending, now);
                    t.last_error = None;
                    t.consecutive_failures = 0;
                    t.stalls = 0;
                    diff.added.push(name.clone());
                }
                t.apply_plan(plan);
                if t.reconcile_destination(plan, now) {
                    diff.resnapshotted.push(name.clone());
                }
            }
            (Some(t), Resolution::Refused(reason)) => match t.phase {
                // A live table that a successful discovery definitively
                // refuses (it no longer resolves) stops with the reason; it is
                // snapshotted again if it resolves later (R220). A discovery
                // that fails never reaches here: it is an error, not a refusal.
                TablePhase::Active | TablePhase::Snapshotting => {
                    t.set_phase(TablePhase::Paused, now);
                    t.last_error = Some(reason.clone());
                    diff.paused.push(name.clone());
                }
                TablePhase::Paused => {
                    t.last_error = Some(reason.clone());
                }
                TablePhase::Pending | TablePhase::Refused => {
                    let changed = t.phase == TablePhase::Pending
                        || t.last_error.as_deref() != Some(reason.as_str());
                    if changed {
                        t.set_phase(TablePhase::Refused, now);
                        t.last_error = Some(reason.clone());
                        diff.refused.push(name.clone());
                    }
                }
                TablePhase::Dropped => {}
            },
        }
    }
    let present: BTreeSet<&String> = resolved.keys().collect();
    for (name, t) in state.tables.iter_mut() {
        if !present.contains(name) && t.phase != TablePhase::Dropped {
            t.set_phase(TablePhase::Dropped, now);
            t.last_error = None;
            diff.dropped.push(name.clone());
        }
    }
    state.discovered_at = Some(now);
    state.updated_at = now;
    diff
}

/// A mirror (re)starting gives its paused tables another chance, as
/// `retry_paused_secs: 0` promises ("paused until the mirror restarts"): each
/// goes back to `Pending` with a fresh failure count, so it is snapshotted
/// again. Returns the tables resumed.
pub fn resume_paused(state: &mut MirrorState, now: DateTime<Utc>) -> Vec<String> {
    let mut resumed = Vec::new();
    for (name, t) in state.tables.iter_mut() {
        if t.phase == TablePhase::Paused {
            t.set_phase(TablePhase::Pending, now);
            t.consecutive_failures = 0;
            t.stalls = 0;
            resumed.push(name.clone());
        }
    }
    if !resumed.is_empty() {
        state.updated_at = now;
    }
    resumed
}

/// Tables due for a snapshot: pending, interrupted mid-snapshot, and paused
/// ones whose retry delay (`retry_paused_secs`, `0` = never) has elapsed.
pub fn due_for_snapshot(
    state: &MirrorState,
    retry_paused_secs: u64,
    now: DateTime<Utc>,
) -> Vec<String> {
    state
        .tables
        .iter()
        .filter(|(_, t)| match t.phase {
            TablePhase::Pending | TablePhase::Snapshotting => true,
            TablePhase::Paused => {
                retry_paused_secs > 0 && (now - t.since).num_seconds() >= retry_paused_secs as i64
            }
            _ => false,
        })
        .map(|(n, _)| n.clone())
        .collect()
}

/// A snapshot is starting for `name` at stream position `position`.
pub fn mark_snapshot_started(
    state: &mut MirrorState,
    name: &str,
    position: Value,
    shards_total: u64,
    now: DateTime<Utc>,
) {
    if let Some(t) = state.tables.get_mut(name) {
        t.set_phase(TablePhase::Snapshotting, now);
        t.position = Some(position);
        t.snapshot.started_at = Some(now);
        t.snapshot.finished_at = None;
        t.snapshot.rows = 0;
        t.snapshot.shards_total = shards_total.max(1);
        t.snapshot.shards_done = 0;
        t.snapshot.attempts += 1;
        // The failure count is not reset here: a snapshot that fails after a
        // successful start must count toward `max_table_failures` (R172). It
        // resets when the snapshot completes.
        t.snapshot_destination = t.destination.as_ref().map(|d| d.keys.clone());
        state.updated_at = now;
    }
}

/// Flag `name` when this snapshot is a redo into a destination the sink
/// cannot replace atomically (`replaces` false): its earlier content stays,
/// so rows deleted at the source since are never removed. A replacing
/// snapshot clears the flag. Returns whether the table is flagged.
pub fn flag_stale_resnapshot(
    state: &mut MirrorState,
    name: &str,
    replaces: bool,
    sink_kind: &str,
) -> bool {
    let Some(t) = state.tables.get_mut(name) else {
        return false;
    };
    if replaces {
        t.resync_required = None;
    } else if t.snapshot.attempts > 1 {
        t.resync_required = Some(format!(
            "re-snapshotted into a {sink_kind} destination that is not replaced: rows deleted at \
             the source since its earlier snapshot may remain — empty the destination and \
             re-snapshot the table to resync"
        ));
    }
    t.resync_required.is_some()
}

/// One snapshot range of `name` finished with `rows` rows.
pub fn mark_shard_done(state: &mut MirrorState, name: &str, rows: u64, now: DateTime<Utc>) {
    if let Some(t) = state.tables.get_mut(name) {
        t.snapshot.rows += rows;
        t.snapshot.shards_done += 1;
        state.updated_at = now;
    }
}

/// `name`'s snapshot completed: it joins the stream.
pub fn mark_snapshot_done(state: &mut MirrorState, name: &str, now: DateTime<Utc>) {
    if let Some(t) = state.tables.get_mut(name) {
        // A table dropped, refused or paused by a discovery while it
        // snapshotted stays that way.
        if !matches!(
            t.phase,
            TablePhase::Dropped | TablePhase::Refused | TablePhase::Paused
        ) {
            // A snapshot that started against another destination does not
            // activate the table: it is snapshotted again into the new one.
            let stale = match (&t.snapshot_destination, &t.destination) {
                (Some(started), Some(current)) => started != &current.keys,
                _ => false,
            };
            if stale {
                t.set_phase(TablePhase::Pending, now);
                t.last_error = Some(
                    "destination changed while the table snapshotted; it is snapshotted again \
                     into its new destination"
                        .into(),
                );
                t.snapshot_destination = None;
                state.updated_at = now;
                return;
            } else {
                t.set_phase(TablePhase::Active, now);
                t.consecutive_failures = 0;
                t.last_error = None;
            }
        }
        t.snapshot.finished_at = Some(now);
        t.last_applied_at = Some(now);
        state.updated_at = now;
    }
}

/// What to do after a table failed (a snapshot or a stream cycle).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureAction {
    /// Retry on the next cycle.
    Retry,
    /// The table is now paused.
    Paused,
}

/// Whether a failure is still meaningful in `phase`: not once discovery has
/// paused, dropped or refused the table.
fn counts_cycle_outcome_failure(phase: TablePhase) -> bool {
    !matches!(
        phase,
        TablePhase::Paused | TablePhase::Dropped | TablePhase::Refused
    )
}

/// Record a failure of `name`; pause it once it has failed `max_failures`
/// consecutive times.
pub fn record_failure(
    state: &mut MirrorState,
    name: &str,
    error: &str,
    max_failures: u32,
    now: DateTime<Utc>,
) -> FailureAction {
    let Some(t) = state.tables.get_mut(name) else {
        return FailureAction::Retry;
    };
    // A table a discovery already paused, dropped or refused keeps its reason.
    if !counts_cycle_outcome_failure(t.phase) {
        return FailureAction::Retry;
    }
    t.consecutive_failures += 1;
    t.last_error = Some(crate::pipeline_state::outcome::scrub_error(
        &crate::secrets::registry::redact_message(error),
    ));
    state.updated_at = now;
    if t.consecutive_failures >= max_failures.max(1) {
        t.set_phase(TablePhase::Paused, now);
        FailureAction::Paused
    } else {
        FailureAction::Retry
    }
}

/// Send `name` back to snapshot (its stream position is lost): it becomes
/// `pending` with `reason` as its last error.
pub fn mark_resnapshot(state: &mut MirrorState, name: &str, reason: &str, now: DateTime<Utc>) {
    if let Some(t) = state.tables.get_mut(name) {
        t.set_phase(TablePhase::Pending, now);
        t.last_error = Some(reason.to_string());
        state.updated_at = now;
    }
}

/// Record a clean stream cycle for `name`: its failure count resets. It does
/// not mark the table as having applied a position: only a page the table's
/// pipeline confirmed does ([`confirm_tables`]), so a quiet or stalled table is
/// never shown as current (R176).
///
/// Only an `Active` table is touched: a table that discovery paused (R220) or
/// sent back to snapshot for a destination change (R170) while its cycle was
/// open keeps the reason discovery recorded.
pub fn record_success(state: &mut MirrorState, name: &str, now: DateTime<Utc>) {
    if let Some(t) = state.tables.get_mut(name)
        && t.phase == TablePhase::Active
    {
        t.consecutive_failures = 0;
        t.last_error = None;
        state.updated_at = now;
    }
}

/// The tables whose pipelines finished a cycle having received the stream's
/// final position: they have applied it, so `last_applied_at` moves and a run
/// of stalls ends. A source that reported no bookmark confirms nothing.
pub fn confirm_tables(state: &mut MirrorState, names: &BTreeSet<String>, now: DateTime<Utc>) {
    for name in names {
        if let Some(t) = state.tables.get_mut(name)
            && t.phase == TablePhase::Active
        {
            t.last_applied_at = Some(now);
            t.stalls = 0;
            state.updated_at = now;
        }
    }
}

/// How a table dropped from a cycle for making no progress is recorded: the
/// stall count rises and the reason shows in status. It never counts toward
/// `max_table_failures` — a slow destination must not pause into a
/// re-snapshot. Returns the new count.
pub fn record_stall(state: &mut MirrorState, name: &str, message: &str, now: DateTime<Utc>) -> u32 {
    let Some(t) = state.tables.get_mut(name) else {
        return 0;
    };
    t.stalls = t.stalls.saturating_add(1);
    t.last_error = Some(crate::pipeline_state::outcome::scrub_error(
        &crate::secrets::registry::redact_message(message),
    ));
    state.updated_at = now;
    t.stalls
}

/// The wait before a table that stalled `stalls` times in a row streams again:
/// 30 s, doubling, at most 10 minutes.
pub fn stall_backoff(stalls: u32) -> std::time::Duration {
    let secs = 30u64.saturating_mul(1u64 << stalls.saturating_sub(1).min(10));
    std::time::Duration::from_secs(secs.min(600))
}

/// How a destination uri read at discovery compares with the recorded one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UriChange {
    /// Nothing recorded before, or the same uri.
    Unchanged,
    /// A different uri: warned about and shown in status, no phase change.
    Changed { was: String },
}

/// Record the redacted `dataset_uri()` of `name`'s destination. A difference
/// from the recorded one sets `destination_uri_changed` (cleared again once
/// they match) but never changes the phase: a DNS cutover or a restore onto a
/// new host moves the uri without changing where the data belongs. To re-sync
/// into the new location, change the destination keys or re-snapshot the table.
pub fn note_destination_uri(state: &mut MirrorState, name: &str, uri: &str) -> UriChange {
    let Some(t) = state.tables.get_mut(name) else {
        return UriChange::Unchanged;
    };
    let Some(dest) = t.destination.as_mut() else {
        return UriChange::Unchanged;
    };
    let change = match dest.uri.as_deref() {
        Some(was) if was != uri => UriChange::Changed {
            was: was.to_string(),
        },
        _ => UriChange::Unchanged,
    };
    match &change {
        UriChange::Changed { .. } => {
            t.destination_uri_changed = true;
            // The new uri is recorded so the warning is not repeated every
            // process; the flag stays until the operator acts on it.
        }
        UriChange::Unchanged => {}
    }
    dest.uri = Some(uri.to_string());
    change
}

/// Begin the snapshot epoch `name`'s next snapshot runs under (R219). A table
/// that was snapshotting with a stored position, whose snapshot source can
/// resume an interrupted read (`resumable`), keeps its epoch — the redo picks
/// up where the crash left it and still joins the stream at the original
/// position. Anything else is a new snapshot from a new captured position and
/// starts a new epoch. Returns `(epoch, resumed, previous_epoch)`.
pub fn begin_snapshot_epoch(
    state: &mut MirrorState,
    name: &str,
    resumable: bool,
) -> Option<(u64, bool, u64)> {
    let t = state.tables.get_mut(name)?;
    let previous = t.snapshot_epoch;
    let resumed =
        resumable && previous > 0 && t.phase == TablePhase::Snapshotting && t.position.is_some();
    if !resumed {
        t.snapshot_epoch = previous + 1;
    }
    Some((t.snapshot_epoch, resumed, previous))
}

/// Active tables the source offered a position that they have not confirmed
/// for `threshold_secs`. Lag is judged only against positions the stream
/// reported (`last_offered_at`), so a source that is quiet never produces lag;
/// after a restart it is measured from the later of the last confirmation and
/// the table's feed opening in this process (R176).
pub fn lagging(
    state: &MirrorState,
    live: &BTreeMap<String, TableLive>,
    threshold_secs: u64,
) -> Vec<(String, i64)> {
    state
        .tables
        .iter()
        .filter(|(_, t)| t.phase == TablePhase::Active)
        .filter_map(|(n, t)| {
            let live = live.get(n)?;
            let offered = live.last_offered_at?;
            let applied = [t.last_applied_at, live.last_applied_at, live.started_at]
                .into_iter()
                .flatten()
                .max()?;
            let lag = (offered - applied).num_seconds();
            (threshold_secs > 0 && lag >= threshold_secs as i64).then(|| (n.clone(), lag))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    /// C-M2: a table discovery paused or re-snapshotted while its cycle was
    /// open keeps its reason; a late success/confirm/failure changes nothing.
    #[test]
    fn late_cycle_outcomes_do_not_touch_a_paused_or_reset_table() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        s.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        reconcile_discovery(
            &mut s,
            &resolved(&[("a", Resolution::Refused("lost its key".into()))]),
            true,
            t0(),
        );
        let later = t0() + chrono::Duration::seconds(60);
        record_success(&mut s, "a", later);
        confirm_tables(&mut s, &BTreeSet::from(["a".to_string()]), later);
        assert_eq!(
            record_failure(&mut s, "a", "boom", 1, later),
            FailureAction::Retry
        );
        let t = &s.tables["a"];
        assert_eq!(t.phase, TablePhase::Paused);
        assert_eq!(t.last_error.as_deref(), Some("lost its key"));
        assert_eq!(t.last_applied_at, None);
        assert_eq!(t.consecutive_failures, 0);

        // A destination-change reset (Pending) is protected the same way.
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("b", plan("b"))]), true, t0());
        mark_resnapshot(&mut s, "b", "destination changed; snapshotted again", t0());
        record_success(&mut s, "b", later);
        confirm_tables(&mut s, &BTreeSet::from(["b".to_string()]), later);
        let t = &s.tables["b"];
        assert_eq!(t.phase, TablePhase::Pending);
        assert_eq!(
            t.last_error.as_deref(),
            Some("destination changed; snapshotted again")
        );
        assert_eq!(t.last_applied_at, None);
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn incumbents_are_the_tables_that_own_a_destination() {
        let now = Utc::now();
        let mut state = MirrorState::new(now);
        for (name, phase) in [
            ("a", TablePhase::Pending),
            ("b", TablePhase::Snapshotting),
            ("c", TablePhase::Active),
            ("d", TablePhase::Paused),
            ("e", TablePhase::Dropped),
            ("f", TablePhase::Refused),
        ] {
            state
                .tables
                .insert(name.to_string(), TableState::new(phase, now));
        }
        assert_eq!(
            state.incumbents().into_iter().collect::<Vec<_>>(),
            ["a", "b", "c", "d"]
        );
    }

    /// A table a discovery dropped mid-snapshot is not reactivated when the
    /// snapshot finishes (#789 CLI-88).
    #[test]
    fn a_table_dropped_during_its_snapshot_stays_dropped() {
        let now = Utc::now();
        let mut state = MirrorState::new(now);
        state
            .tables
            .insert("t".into(), TableState::new(TablePhase::Pending, now));
        mark_snapshot_started(&mut state, "t", json!(1), 1, now);
        state.tables.get_mut("t").unwrap().phase = TablePhase::Dropped;
        mark_snapshot_done(&mut state, "t", now);
        assert_eq!(state.tables["t"].phase, TablePhase::Dropped);
        mark_snapshot_started(&mut state, "t", json!(2), 1, now);
        mark_snapshot_done(&mut state, "t", now);
        assert_eq!(state.tables["t"].phase, TablePhase::Active);
    }

    #[test]
    fn a_table_sent_back_to_snapshot_is_pending_and_due() {
        let now = Utc::now();
        let mut state = MirrorState::new(now);
        state
            .tables
            .insert("t".into(), TableState::new(TablePhase::Active, now));
        mark_resnapshot(&mut state, "t", "no committed position", now);
        assert_eq!(state.tables["t"].phase, TablePhase::Pending);
        assert_eq!(
            state.tables["t"].last_error.as_deref(),
            Some("no committed position")
        );
        assert_eq!(due_for_snapshot(&state, 0, now), vec!["t".to_string()]);
        mark_resnapshot(&mut state, "missing", "x", now);
        assert!(!state.tables.contains_key("missing"));
    }

    #[test]
    fn phase_names() {
        let names: Vec<&str> = [
            TablePhase::Pending,
            TablePhase::Snapshotting,
            TablePhase::Active,
            TablePhase::Paused,
            TablePhase::Dropped,
            TablePhase::Refused,
        ]
        .into_iter()
        .map(TablePhase::as_str)
        .collect();
        assert_eq!(
            names,
            [
                "pending",
                "snapshotting",
                "active",
                "paused",
                "dropped",
                "refused"
            ]
        );
    }

    fn t0() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-09-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn plan(name: &str) -> Resolution {
        plan_to(name, name)
    }

    fn plan_to(name: &str, dest_keys: &str) -> Resolution {
        Resolution::Mirror(Box::new(TablePlan {
            name: name.into(),
            id: name.into(),
            key: vec!["id".into()],
            write_mode: "upsert".into(),
            sink_config: json!({}),
            snapshot_config: json!({}),
            schema_drift: None,
            estimated_rows: Some(3),
            destination: DestinationId {
                kind: "postgres".into(),
                keys: dest_keys.into(),
            },
        }))
    }

    fn resolved(items: &[(&str, Resolution)]) -> BTreeMap<String, Resolution> {
        items
            .iter()
            .map(|(n, r)| (n.to_string(), r.clone()))
            .collect()
    }

    #[test]
    fn marker_round_trips_and_refuses_single_table_markers() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        let back = MirrorState::from_value(s.to_value().unwrap()).unwrap();
        assert_eq!(back, s);
        let err =
            MirrorState::from_value(json!({"phase": "cdc", "snapshot_done": true})).unwrap_err();
        assert!(err.to_string().contains("single-table"), "{err}");
        let err = MirrorState::from_value(json!({"version": 2, "tables": 5})).unwrap_err();
        assert!(err.to_string().contains("parse"), "{err}");
        assert_eq!(TablePhase::Snapshotting.as_str(), "snapshotting");
    }

    #[test]
    fn first_discovery_adds_everything_later_ones_follow_or_ignore() {
        let mut s = MirrorState::new(t0());
        let d = reconcile_discovery(
            &mut s,
            &resolved(&[("a", plan("a")), ("b", Resolution::Refused("no pk".into()))]),
            false,
            t0(),
        );
        assert_eq!(d.added, vec!["a"]);
        assert_eq!(d.refused, vec!["b"]);
        assert_eq!(s.tables["a"].phase, TablePhase::Pending);
        assert_eq!(s.tables["a"].key, vec!["id"]);
        assert_eq!(s.tables["b"].last_error.as_deref(), Some("no pk"));

        let two = resolved(&[
            ("a", plan("a")),
            ("b", Resolution::Refused("x".into())),
            ("c", plan("c")),
        ]);
        let d = reconcile_discovery(&mut s, &two, false, t0());
        assert!(
            d.added.is_empty(),
            "ignore: no new tables after the first run"
        );
        assert_eq!(d.refused, vec!["b"], "refused again with the new reason");
        assert_eq!(s.tables["b"].last_error.as_deref(), Some("x"));
        let d = reconcile_discovery(&mut s, &two, true, t0());
        assert_eq!(d.added, vec!["c"]);
        assert!(
            d.refused.is_empty(),
            "an unchanged refusal is not reported again"
        );
    }

    #[test]
    fn dropped_tables_stop_and_come_back_under_follow() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(
            &mut s,
            &resolved(&[("a", plan("a")), ("b", plan("b"))]),
            true,
            t0(),
        );
        s.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        let d = reconcile_discovery(&mut s, &resolved(&[("b", plan("b"))]), true, t0());
        assert_eq!(d.dropped, vec!["a"]);
        assert_eq!(s.tables["a"].phase, TablePhase::Dropped);
        let d = reconcile_discovery(&mut s, &resolved(&[("b", plan("b"))]), true, t0());
        assert!(d.dropped.is_empty(), "dropped once");
        let d = reconcile_discovery(
            &mut s,
            &resolved(&[("a", plan("a")), ("b", plan("b"))]),
            false,
            t0(),
        );
        assert!(d.added.is_empty(), "ignore leaves it dropped");
        let d = reconcile_discovery(
            &mut s,
            &resolved(&[("a", plan("a")), ("b", plan("b"))]),
            true,
            t0(),
        );
        assert_eq!(d.added, vec!["a"]);
        assert_eq!(s.tables["a"].phase, TablePhase::Pending);
    }

    /// R220 (replaces `an_active_table_is_not_refused_by_a_later_discovery`,
    /// which asserted the defect: a live table a successful discovery
    /// definitively refused kept running on a stale plan).
    #[test]
    fn an_active_table_newly_refused_is_paused_with_the_reason() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        s.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        let d = reconcile_discovery(
            &mut s,
            &resolved(&[("a", Resolution::Refused("lost its key".into()))]),
            true,
            t0(),
        );
        assert!(d.refused.is_empty());
        assert_eq!(d.paused, vec!["a"], "R175 cancels the open cycle for it");
        assert_eq!(s.tables["a"].phase, TablePhase::Paused);
        assert_eq!(s.tables["a"].last_error.as_deref(), Some("lost its key"));
        // Reported once: a refusal that persists changes nothing further.
        let d = reconcile_discovery(
            &mut s,
            &resolved(&[("a", Resolution::Refused("still lost".into()))]),
            true,
            t0(),
        );
        assert!(d.paused.is_empty());
        assert_eq!(s.tables["a"].last_error.as_deref(), Some("still lost"));
        // A snapshotting table is paused too, and finishing its snapshot does
        // not reactivate it.
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("b", plan("b"))]), true, t0());
        mark_snapshot_started(&mut s, "b", json!(1), 1, t0());
        reconcile_discovery(
            &mut s,
            &resolved(&[("b", Resolution::Refused("x".into()))]),
            true,
            t0(),
        );
        assert_eq!(s.tables["b"].phase, TablePhase::Paused);
        mark_snapshot_done(&mut s, "b", t0());
        assert_eq!(s.tables["b"].phase, TablePhase::Paused);
    }

    /// R170: a change of the destination keys (or sink kind) sends a live
    /// table back to snapshot; credentials and tuning never do.
    #[test]
    fn a_changed_destination_resnapshots_a_live_table() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "k1"))]), true, t0());
        assert_eq!(s.tables["a"].destination.as_ref().unwrap().keys, "k1");
        s.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        s.tables.get_mut("a").unwrap().last_applied_at = Some(t0());
        // Unchanged keys: nothing happens.
        let d = reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "k1"))]), true, t0());
        assert!(d.resnapshotted.is_empty());
        assert_eq!(s.tables["a"].phase, TablePhase::Active);
        // Changed keys: back to Pending, served markers cleared.
        let d = reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "k2"))]), true, t0());
        assert_eq!(d.resnapshotted, vec!["a"]);
        assert_eq!(s.tables["a"].phase, TablePhase::Pending);
        assert!(s.tables["a"].last_applied_at.is_none());
        assert!(
            s.tables["a"]
                .last_error
                .as_deref()
                .unwrap()
                .contains("destination changed")
        );
        assert_eq!(s.tables["a"].destination.as_ref().unwrap().keys, "k2");
        // A Pending table just adopts a change.
        let d = reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "k3"))]), true, t0());
        assert!(d.resnapshotted.is_empty());
        assert_eq!(s.tables["a"].destination.as_ref().unwrap().keys, "k3");
        // A paused table is sent back too.
        s.tables.get_mut("a").unwrap().phase = TablePhase::Paused;
        let d = reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "k4"))]), true, t0());
        assert_eq!(d.resnapshotted, vec!["a"]);
    }

    #[test]
    fn a_marker_without_a_destination_adopts_the_current_one() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        let t = s.tables.get_mut("a").unwrap();
        t.phase = TablePhase::Active;
        t.destination = None; // written by the previous release
        let d = reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "new"))]), true, t0());
        assert!(d.resnapshotted.is_empty());
        assert_eq!(s.tables["a"].phase, TablePhase::Active);
        assert_eq!(s.tables["a"].destination.as_ref().unwrap().keys, "new");
        // The optional fields round-trip and an old marker still loads.
        let back = MirrorState::from_value(s.to_value().unwrap()).unwrap();
        assert_eq!(back, s);
        let mut value = s.to_value().unwrap();
        value["tables"]["a"]
            .as_object_mut()
            .unwrap()
            .remove("destination");
        assert!(
            MirrorState::from_value(value).unwrap().tables["a"]
                .destination
                .is_none()
        );
    }

    #[test]
    fn a_snapshot_that_finishes_after_the_destination_moved_does_not_activate() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "k1"))]), true, t0());
        mark_snapshot_started(&mut s, "a", json!(1), 1, t0());
        assert_eq!(s.tables["a"].snapshot_destination.as_deref(), Some("k1"));
        // The destination changes while the snapshot runs: the table goes back
        // to Pending (it was Snapshotting) and finishing does not activate it.
        reconcile_discovery(&mut s, &resolved(&[("a", plan_to("a", "k2"))]), true, t0());
        assert_eq!(s.tables["a"].phase, TablePhase::Pending);
        mark_snapshot_done(&mut s, "a", t0());
        assert_eq!(s.tables["a"].phase, TablePhase::Pending);
        assert!(s.tables["a"].snapshot.finished_at.is_none());
        // Started and finished against the same destination: active.
        mark_snapshot_started(&mut s, "a", json!(2), 1, t0());
        mark_snapshot_done(&mut s, "a", t0());
        assert_eq!(s.tables["a"].phase, TablePhase::Active);
    }

    /// R170: a uri change is a warning and a status flag only.
    #[test]
    fn a_changed_destination_uri_only_warns() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        s.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        assert_eq!(
            note_destination_uri(&mut s, "a", "pg://h1/db"),
            UriChange::Unchanged
        );
        assert_eq!(
            note_destination_uri(&mut s, "a", "pg://h1/db"),
            UriChange::Unchanged
        );
        assert!(!s.tables["a"].destination_uri_changed);
        assert_eq!(
            note_destination_uri(&mut s, "a", "pg://h2/db"),
            UriChange::Changed {
                was: "pg://h1/db".into()
            }
        );
        assert!(s.tables["a"].destination_uri_changed);
        assert_eq!(
            s.tables["a"].phase,
            TablePhase::Active,
            "the phase never moves"
        );
        assert_eq!(
            note_destination_uri(&mut s, "missing", "x"),
            UriChange::Unchanged
        );
    }

    #[test]
    fn snapshot_lifecycle_and_due_tables() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(
            &mut s,
            &resolved(&[("a", plan("a")), ("b", plan("b"))]),
            true,
            t0(),
        );
        assert_eq!(due_for_snapshot(&s, 300, t0()), vec!["a", "b"]);
        mark_snapshot_started(&mut s, "a", json!({"lsn": 1}), 2, t0());
        assert_eq!(s.tables["a"].phase, TablePhase::Snapshotting);
        assert_eq!(s.tables["a"].snapshot.attempts, 1);
        assert_eq!(
            due_for_snapshot(&s, 300, t0()),
            vec!["a", "b"],
            "a crash redoes a"
        );
        mark_shard_done(&mut s, "a", 5, t0());
        mark_shard_done(&mut s, "a", 6, t0());
        assert_eq!(s.tables["a"].snapshot.rows, 11);
        assert_eq!(s.tables["a"].snapshot.shards_done, 2);
        mark_snapshot_done(&mut s, "a", t0());
        assert_eq!(s.tables["a"].phase, TablePhase::Active);
        assert_eq!(s.in_phase(TablePhase::Active), vec!["a"]);
        assert_eq!(due_for_snapshot(&s, 300, t0()), vec!["b"]);
        mark_snapshot_started(&mut s, "zzz", json!(1), 1, t0());
        mark_shard_done(&mut s, "zzz", 1, t0());
        mark_snapshot_done(&mut s, "zzz", t0());
        record_success(&mut s, "zzz", t0());
        assert!(!s.tables.contains_key("zzz"));
    }

    #[test]
    fn failures_pause_after_the_limit_and_paused_tables_retry_later() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        s.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        assert_eq!(
            record_failure(&mut s, "a", "boom", 2, t0()),
            FailureAction::Retry
        );
        record_success(&mut s, "a", t0());
        assert_eq!(s.tables["a"].consecutive_failures, 0);
        assert_eq!(
            record_failure(&mut s, "a", "boom", 2, t0()),
            FailureAction::Retry
        );
        assert_eq!(
            record_failure(&mut s, "a", "boom", 2, t0()),
            FailureAction::Paused
        );
        assert_eq!(s.tables["a"].phase, TablePhase::Paused);
        assert_eq!(s.tables["a"].last_error.as_deref(), Some("boom"));
        crate::secrets::registry::register("mirror-s3cr3t-value");
        let long = format!(
            "connect postgres://u:pw@h/d failed: mirror-s3cr3t-value {}",
            "x".repeat(2000)
        );
        record_failure(&mut s, "a", &long, 9, t0());
        let stored = s.tables["a"].last_error.clone().unwrap();
        assert!(
            !stored.contains("mirror-s3cr3t-value") && !stored.contains(":pw@"),
            "{stored}"
        );
        assert!(stored.chars().count() <= crate::pipeline_state::outcome::MAX_ERROR_CHARS + 1);
        s.tables.get_mut("a").unwrap().last_error = Some("boom".into());
        assert!(due_for_snapshot(&s, 300, t0()).is_empty());
        let later = t0() + chrono::Duration::seconds(300);
        assert_eq!(due_for_snapshot(&s, 300, later), vec!["a"]);
        assert!(due_for_snapshot(&s, 0, later).is_empty(), "0 never retries");
        assert_eq!(
            record_failure(&mut s, "missing", "x", 1, t0()),
            FailureAction::Retry
        );
        // A restart resumes the paused table with a fresh failure count.
        assert_eq!(resume_paused(&mut s, later), vec!["a".to_string()]);
        assert_eq!(s.tables["a"].phase, TablePhase::Pending);
        assert_eq!(s.tables["a"].consecutive_failures, 0);
        assert_eq!(due_for_snapshot(&s, 0, later), vec!["a"]);
        assert!(resume_paused(&mut s, later).is_empty());
    }

    #[test]
    fn lagging_reports_active_tables_behind_the_threshold() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(
            &mut s,
            &resolved(&[("a", plan("a")), ("b", plan("b"))]),
            true,
            t0(),
        );
        mark_snapshot_done(&mut s, "a", t0());
        mark_snapshot_done(&mut s, "b", t0() + chrono::Duration::seconds(250));
        let now = t0() + chrono::Duration::seconds(310);
        let offered = |at| TableLive {
            last_offered_at: Some(at),
            ..Default::default()
        };
        let live: BTreeMap<String, TableLive> = [
            ("a".to_string(), offered(now)),
            ("b".to_string(), offered(now)),
        ]
        .into();
        assert_eq!(lagging(&s, &live, 300), vec![("a".to_string(), 310)]);
        assert!(lagging(&s, &live, 0).is_empty());
    }

    /// R176: lag is judged only against positions the source offered, from the
    /// later of the last confirmation and this process's feed opening.
    #[test]
    fn a_quiet_source_never_produces_lag_and_a_restart_does_not_either() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        mark_snapshot_done(&mut s, "a", t0());
        let now = t0() + chrono::Duration::seconds(10_000);
        // Nothing offered: no lag however old the confirmation is.
        assert!(lagging(&s, &BTreeMap::new(), 300).is_empty());
        let quiet: BTreeMap<String, TableLive> = [("a".to_string(), TableLive::default())].into();
        assert!(lagging(&s, &quiet, 300).is_empty());
        // Offered after a restart: measured from the feed's opening, not from
        // the old marker value.
        let restarted: BTreeMap<String, TableLive> = [(
            "a".to_string(),
            TableLive {
                last_offered_at: Some(now),
                started_at: Some(now - chrono::Duration::seconds(5)),
                ..Default::default()
            },
        )]
        .into();
        assert!(lagging(&s, &restarted, 300).is_empty());
        // Offered long after the table last confirmed anything in this process:
        // flagged (this is also how a stalled table shows up).
        let stuck: BTreeMap<String, TableLive> = [(
            "a".to_string(),
            TableLive {
                last_offered_at: Some(now),
                started_at: Some(t0()),
                ..Default::default()
            },
        )]
        .into();
        assert_eq!(lagging(&s, &stuck, 300), vec![("a".to_string(), 10_000)]);
    }

    /// R176: a clean cycle alone does not mark a table as having applied; a
    /// confirmation does.
    #[test]
    fn last_applied_moves_only_when_a_table_confirms() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        mark_snapshot_done(&mut s, "a", t0());
        let later = t0() + chrono::Duration::seconds(60);
        record_success(&mut s, "a", later);
        assert_eq!(s.tables["a"].last_applied_at, Some(t0()));
        s.tables.get_mut("a").unwrap().stalls = 2;
        confirm_tables(
            &mut s,
            &BTreeSet::from(["a".to_string(), "x".to_string()]),
            later,
        );
        assert_eq!(s.tables["a"].last_applied_at, Some(later));
        assert_eq!(s.tables["a"].stalls, 0);
    }

    /// R3-4: stalls back off from 30 s to 10 min and never pause the table.
    #[test]
    fn stalls_back_off_and_never_count_toward_the_failure_threshold() {
        let secs = |n| stall_backoff(n).as_secs();
        assert_eq!(
            [secs(1), secs(2), secs(3), secs(4), secs(5)],
            [30, 60, 120, 240, 480]
        );
        assert_eq!(secs(6), 600);
        assert_eq!(secs(40), 600);
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        s.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        for n in 1..=5 {
            assert_eq!(
                record_stall(&mut s, "a", "its pipeline did not accept a page", t0()),
                n
            );
        }
        assert_eq!(
            s.tables["a"].phase,
            TablePhase::Active,
            "a slow sink never pauses"
        );
        assert_eq!(s.tables["a"].consecutive_failures, 0);
        assert_eq!(record_stall(&mut s, "missing", "x", t0()), 0);
    }

    /// R172: a snapshot failing after a successful start counts toward the
    /// failure threshold; completing resets it.
    #[test]
    fn repeated_snapshot_failures_pause_the_table() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        for attempt in 1..=3 {
            mark_snapshot_started(&mut s, "a", json!(attempt), 1, t0());
            let action = record_failure(&mut s, "a", "write failed", 3, t0());
            assert_eq!(
                action,
                if attempt == 3 {
                    FailureAction::Paused
                } else {
                    FailureAction::Retry
                }
            );
        }
        assert_eq!(s.tables["a"].phase, TablePhase::Paused);
        let _ = resume_paused(&mut s, t0());
        mark_snapshot_started(&mut s, "a", json!(9), 1, t0());
        record_failure(&mut s, "a", "again", 3, t0());
        assert_eq!(s.tables["a"].consecutive_failures, 1);
        mark_snapshot_done(&mut s, "a", t0());
        assert_eq!(s.tables["a"].consecutive_failures, 0);
        assert!(s.tables["a"].last_error.is_none());
    }

    /// R219: a new snapshot from a new position starts a new epoch; a crash
    /// redo of a resumable snapshot keeps it.
    #[test]
    fn snapshot_epochs_start_anew_unless_a_resumable_snapshot_is_redone() {
        let mut s = MirrorState::new(t0());
        reconcile_discovery(&mut s, &resolved(&[("a", plan("a"))]), true, t0());
        assert_eq!(begin_snapshot_epoch(&mut s, "a", true), Some((1, false, 0)));
        mark_snapshot_started(&mut s, "a", json!(1), 1, t0());
        // Interrupted while snapshotting: a resumable source keeps the epoch.
        assert_eq!(begin_snapshot_epoch(&mut s, "a", true), Some((1, true, 1)));
        // A source that cannot resume starts a new one.
        assert_eq!(
            begin_snapshot_epoch(&mut s, "a", false),
            Some((2, false, 1))
        );
        // A finished table re-snapshotted later (Pending) starts a new one.
        mark_snapshot_started(&mut s, "a", json!(2), 1, t0());
        mark_snapshot_done(&mut s, "a", t0());
        mark_resnapshot(&mut s, "a", "again", t0());
        assert_eq!(begin_snapshot_epoch(&mut s, "a", true), Some((3, false, 2)));
        assert_eq!(begin_snapshot_epoch(&mut s, "zz", true), None);
    }
}
