//! Run-history storage. The trait is defined in full now; the in-memory backend
//! lives in `memory.rs`, and the feature-gated SQL backends (`postgres.rs` /
//! `sqlite.rs`, sharing `sql.rs`) wrap themselves in `fallback.rs` so an
//! unreachable backend degrades to in-memory rather than refusing to start.
//! See spec §11 + §20.

pub mod catalog;
#[cfg(feature = "serve")]
pub mod fallback;
pub mod feeds;
pub mod labels;
pub mod memory;
pub mod overview;
pub mod policies;
#[cfg(feature = "serve-history-postgres")]
pub mod postgres;
pub mod schedules;
#[cfg(feature = "serve")]
pub mod sql;
#[cfg(feature = "serve")]
pub mod sqlite;
pub mod templates;
pub mod tenants;

use crate::error::CliResult;
use crate::executor::InvocationOutcome;
use crate::serve::config::HistoryBackendSpec;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// Lifecycle state of a submitted run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Queued,
    Pending,
    Running,
    /// Mode B (#230): the run has been expanded into shards (rows in
    /// `faucet_serve_shards`). It does not execute as a whole — its shards do,
    /// each claimed/leased independently — and it is finalized to a terminal
    /// state once every shard is terminal. Non-terminal, owner-less, and not
    /// reclaimed by run-level orphan recovery (only its shards are).
    Sharded,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Sharded => "sharded",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
    /// The `reason` label `faucet_serve_runs_total` records for a terminal status.
    pub fn finished_reason(self) -> &'static str {
        match self {
            Self::Completed => "ok",
            Self::Cancelled => "cancelled",
            _ => "error",
        }
    }
    /// Parse a lowercase status name (inverse of [`as_str`](Self::as_str)).
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.trim() {
            "queued" => Self::Queued,
            "pending" => Self::Pending,
            "running" => Self::Running,
            "sharded" => Self::Sharded,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }
}

/// Serializable mirror of one pipeline invocation's outcome.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvocationRecord {
    pub row_id: String,
    pub parent_record_key: Option<String>,
    /// The invocation's own run id — what `POST /v1/runs/{id}/rollback` undoes
    /// (#706). Defaulted so records written before it existed still load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub records_written: usize,
    /// Wall-clock duration of this invocation, in milliseconds (#645). Lives in
    /// the JSON `body`, so a defaulted field is backward-compatible with records
    /// written before it existed.
    #[serde(default)]
    pub duration_ms: u64,
    pub error: Option<String>,
    /// Cost & usage of this invocation (#704). Defaulted so records written
    /// before it existed still load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<crate::usage::UsageRecord>,
    /// How the invocation's sink writes ended (#737).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batches: Option<faucet_core::BatchOutcomes>,
    /// The source's lag when the invocation ended (#733).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_lag: Option<faucet_core::SourceLag>,
    /// Where every row went (#879): offered, accepted, coalesced, failed to
    /// the DLQ, quarantined, dropped — the same view `faucet run --output
    /// json` prints. Absent when nothing was offered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<faucet_core::RowAccountsSnapshot>,
    /// The invocation never ran: its parent or a `depends_on` row failed or
    /// was skipped. `error` says which; it is not a failure of its own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub skipped: bool,
    /// What this row's invocation came to (#952): `succeeded`, `failed` or
    /// `skipped` — so a caller maps each row of a run (one per `for_each`
    /// item, say) to its own outcome. Absent on records written before it
    /// existed; derive it from `error` / `skipped` there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<InvocationStatus>,
    /// Why a feed delivery's read ended without delivering, when the `feed`
    /// source said so: the scheduler acts on this, never on the error text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feed_error: Option<FeedFailure>,
    /// The dataset this invocation wrote, when it has no usage record that
    /// names it (a topology sink node, #1184). Other invocations derive it
    /// from `usage`; see [`InvocationRecord::dataset_write`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<DatasetWrite>,
}

impl InvocationRecord {
    /// Drop what no reader of a stored run list uses (#1190, SERVE-CORE-L14):
    /// the batch outcomes, the source lag and the priced cost breakdown
    /// (the priced estimate lives in the usage table). Dataset events, the
    /// overview, feed checks and rollback read none of them, so a huge
    /// fan-out's record stays whole and only its per-invocation detail goes.
    pub fn compact(&mut self) {
        self.batches = None;
        self.source_lag = None;
        if let Some(usage) = self.usage.as_mut() {
            usage.cost.lines = Vec::new();
            usage.cost.not_reported = Vec::new();
        }
    }
}

/// A `feed` source failure the feed scheduler acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FeedFailure {
    /// The delivery is held until an admin recovers it.
    Held,
    /// The run's range claim was lost; it stopped before committing.
    ClaimLost,
}

/// One invocation's outcome in a run record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvocationStatus {
    Succeeded,
    Failed,
    Skipped,
}

impl InvocationStatus {
    /// The status `error` / `skipped` describe.
    pub fn of(error: Option<&str>, skipped: bool) -> Self {
        match (skipped, error) {
            (true, _) => Self::Skipped,
            (false, Some(_)) => Self::Failed,
            (false, None) => Self::Succeeded,
        }
    }
}

impl From<&InvocationOutcome> for InvocationRecord {
    fn from(o: &InvocationOutcome) -> Self {
        Self {
            row_id: o.row_id.clone(),
            parent_record_key: o.parent_record_key.clone(),
            run_id: o.run_id.clone(),
            records_written: o.records_written,
            duration_ms: o.metrics.as_ref().map(|m| m.duration_ms).unwrap_or(0),
            error: o
                .error
                .as_deref()
                .map(crate::secrets::registry::redact_message),
            usage: o.usage.clone(),
            batches: o.metrics.as_ref().and_then(|m| m.batches),
            source_lag: o.metrics.as_ref().and_then(|m| m.source_lag),
            rows: o.metrics.as_ref().and_then(|m| m.rows),
            skipped: o.error_kind == Some(crate::executor::InvocationErrorKind::Skipped),
            status: Some(InvocationStatus::of(
                o.error.as_deref(),
                o.error_kind == Some(crate::executor::InvocationErrorKind::Skipped),
            )),
            feed_error: match o.error_kind {
                Some(crate::executor::InvocationErrorKind::FeedHeld) => Some(FeedFailure::Held),
                Some(crate::executor::InvocationErrorKind::FeedClaimLost) => {
                    Some(FeedFailure::ClaimLost)
                }
                _ => None,
            },
            dataset: o.dataset.clone(),
        }
    }
}

pub use crate::dataset_uri::DatasetWrite;

impl InvocationRecord {
    /// Whether the invocation ran to a success (an older record without a
    /// `status` is judged by `error` / `skipped`).
    fn succeeded(&self) -> bool {
        match self.status {
            Some(status) => status == InvocationStatus::Succeeded,
            None => self.error.is_none() && !self.skipped,
        }
    }

    /// The dataset a succeeded invocation wrote: the recorded one, else the
    /// sink dataset its usage record names. `None` for a failed or skipped
    /// invocation and for one with no dataset URI (#1184).
    pub fn dataset_write(&self) -> Option<DatasetWrite> {
        if !self.succeeded() {
            return None;
        }
        if let Some(d) = &self.dataset {
            return (!d.dataset_uri.is_empty() && !d.dataset_id.is_empty()).then(|| d.clone());
        }
        let usage = self.usage.as_ref()?;
        let uri = usage.dataset_uri.as_deref().filter(|u| !u.is_empty())?;
        let id = usage
            .dataset_id
            .clone()
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| catalog::dataset_id(uri));
        Some(DatasetWrite {
            dataset_id: id,
            dataset_uri: uri.to_string(),
            records: self.records_written as u64,
            quarantined: usage.usage.dlq_records_written,
        })
    }
}

/// The datasets a run's invocations wrote, summed per dataset in first-seen
/// order (#1184). A matrix run that writes one dataset from several rows is
/// one write of it.
pub fn dataset_writes_of(invocations: &[InvocationRecord]) -> Vec<DatasetWrite> {
    merge_dataset_writes(
        invocations
            .iter()
            .filter_map(InvocationRecord::dataset_write),
    )
}

/// A stored row a lenient list could not decode: which one (its key), and a
/// fixed description: never the row's text, which may hold secrets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unreadable {
    pub key: String,
    pub error: String,
}

/// The rows of a lenient list and the ones that did not decode.
#[derive(Debug, Clone)]
pub struct Lenient<T> {
    pub rows: Vec<T>,
    pub unreadable: Vec<Unreadable>,
}

impl<T> Lenient<T> {
    /// Every row read, none unreadable.
    pub fn all(rows: Vec<T>) -> Self {
        Self {
            rows,
            unreadable: Vec::new(),
        }
    }
}

/// Sum writes per dataset id, keeping first-seen order and the first URI.
pub fn merge_dataset_writes(writes: impl IntoIterator<Item = DatasetWrite>) -> Vec<DatasetWrite> {
    // One pass with an index: a run with thousands of datasets must not cost
    // a quadratic scan while the event counter's row lock is held (#1190,
    // DSTRIG-L19).
    let mut out: Vec<DatasetWrite> = Vec::new();
    let mut at: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for w in writes {
        match at.get(&w.dataset_id) {
            Some(&i) => {
                let o = &mut out[i];
                o.records = o.records.saturating_add(w.records);
                o.quarantined = o.quarantined.saturating_add(w.quarantined);
            }
            None => {
                at.insert(w.dataset_id.clone(), out.len());
                out.push(w);
            }
        }
    }
    out
}

/// Succeeded invocations that carry a usage record but no dataset URI (a
/// journal recovery, #1184): they leave no event, and are counted.
pub fn invocations_without_dataset(invocations: &[InvocationRecord]) -> usize {
    invocations
        .iter()
        .filter(|i| i.succeeded() && i.dataset.is_none() && i.dataset_write().is_none())
        .filter(|i| i.usage.is_some())
        .count()
}

/// Which runs' dataset events a reader wants (#1184): server runs
/// (`tenant IS NULL`) and/or these tenants'.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventScope {
    /// Include runs that belong to no tenant.
    pub server: bool,
    /// Include these tenants' runs.
    pub tenants: Vec<String>,
}

/// One dataset-update event: a run wrote a dataset (#1184).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetEvent {
    /// Commit-ordered sequence number.
    pub seq: i64,
    pub run_id: String,
    pub tenant: Option<String>,
    pub dataset_id: String,
    pub dataset_uri: String,
    pub records: u64,
    pub quarantined: u64,
    /// The writing run's terminal status.
    pub run_status: RunStatus,
    /// When the history recorded the event, by the database's clock.
    pub finished_at: DateTime<Utc>,
    /// The writing run's `trigger_depth` label (0 when absent).
    pub depth: u32,
    /// The writing run was rolled back after the event was recorded.
    pub rolled_back: bool,
}

/// The newest-qualifying-event query a dataset trigger asks (#1184).
#[derive(Debug, Clone, Default)]
pub struct NewestEvents {
    /// `(dataset id, last used seq)`: only events past it count.
    pub datasets: Vec<(String, i64)>,
    pub scope: EventScope,
    /// Events that wrote fewer records than this do not qualify.
    pub min_records: u64,
    /// Events that quarantined more rows than this do not qualify.
    pub max_quarantined: u64,
    /// Only events of a run that ended `Completed`.
    pub completed_only: bool,
    /// Only events recorded at or after this instant (the database's clock):
    /// a trigger started with `start_at: now` ignores what predates it.
    pub not_before: Option<DateTime<Utc>>,
    /// Applied to the oldest-unused-update answer only: an update older than
    /// this is not the one a join's `max_wait_secs` counts from, so a leftover
    /// outside the window cannot satisfy it (#1190, DSTRIG-L8). The newest
    /// update and the backlog count ignore it.
    pub oldest_floor: Option<DateTime<Utc>>,
}

/// One dataset's unused qualifying updates, as a trigger needs them (#1184).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnusedEvents {
    /// The newest qualifying event past the dataset's `used` seq.
    pub newest: DatasetEvent,
    /// When the oldest qualifying event past `used` was recorded.
    pub oldest_at: DateTime<Utc>,
    /// How many qualifying events wait, counted up to 1,000.
    pub waiting: u64,
}

/// The `trigger_depth` label of a run, `0` when absent or unreadable.
pub fn trigger_depth(labels: &BTreeMap<String, String>) -> u32 {
    labels
        .get("trigger_depth")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// The chain depth a run's dataset events carry: its `trigger_depth` label,
/// and at least 1 for a run a `dataset_updated` trigger started (it names
/// `upstream_runs`) even when the label is missing or unreadable, so a chain
/// through such a run still grows and `max_chain_depth` still stops it
/// (#1190, DSTRIG-M1).
pub fn chain_depth(labels: &BTreeMap<String, String>, upstream_runs: &[String]) -> u32 {
    let labelled = trigger_depth(labels);
    if labelled == 0 && !upstream_runs.is_empty() {
        1
    } else {
        labelled
    }
}

/// How long sealed secret params may outlive a missing run record before the
/// purge treats them as orphaned (#956): longer than any submit takes between
/// storing them and writing the record.
pub const RUN_SECRETS_ORPHAN_GRACE: chrono::TimeDelta = chrono::TimeDelta::hours(1);

/// One run's full record — the GET / list element (spec §6).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: String,
    pub name: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub status: RunStatus,
    pub submitted_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub elapsed_secs: Option<f64>,
    pub records_written: u64,
    pub invocations: Vec<InvocationRecord>,
    pub error: Option<String>,
    pub idempotency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doctor_report: Option<serde_json::Value>,
    /// Raw submitted config text — present only for cluster runs so any instance
    /// can re-resolve + re-run it. `None` for single-instance runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_format: Option<crate::serve::load::ConfigFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clock: Option<String>,
    /// Run-level connector-concurrency override (#610). Persisted alongside
    /// `clock` because a cluster peer re-runs from this record and must apply
    /// the same override — otherwise a failover would silently run at the
    /// config's default pool size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<usize>,
    /// Failover re-run count (cluster mode). 0 on first submit.
    #[serde(default)]
    pub attempt: u32,
    /// Provenance: the DLQ location this run was replayed from
    /// (`faucet dlq replay` / `POST /v1/dlq/replay`, #281). `None` for an
    /// ordinary run. Lives in the SQL `body` column, so a defaulted `Option`
    /// is backward-compatible with records written before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_of: Option<String>,
    /// Caller-supplied completion callback (#481). Carried on the record rather
    /// than on the in-flight request because every terminal transition that
    /// fires it — `finalize`, the sharded-parent finalize, the pending-cancel
    /// path — only ever has the record, never the original `SubmitRequest`.
    /// Lives in the SQL `body` column, so a defaulted `Option` is
    /// backward-compatible with records written before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback: Option<crate::serve::callback::CallbackSpec>,
    /// The tenant this run was started for (#709). `None` for an ordinary
    /// run. In the SQL `body` column, and mirrored into `faucet_tenant_runs`
    /// so a listing can filter by it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// The row selection the run applies (#741) — stored so a claimed,
    /// resumed or sharded run executes the same subset. In the SQL `body`
    /// column; defaulted for records written before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<crate::select::SelectionRequest>,
    /// Digest of the generated row identities admitted for a clustered run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamic_rows_digest: Option<String>,
    /// Digest of the `--default-config` document (composed, directives
    /// unresolved) the run was admitted under, set for a clustered run: a
    /// replica whose default config differs fails the claim instead of running
    /// the run against other defaults (#1168, R300).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_base_digest: Option<String>,
    /// The completion dependencies the run request added between its rows /
    /// streams (#960), as the caller sent them. Already folded into the
    /// stored config, so a claim or shard applies them; kept here to show
    /// which edges were request-supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<crate::run_deps::RunDependencies>,
    /// The run's config came from a file on the server (the triggers file),
    /// so a claim or resume keeps its SQL connectors' host access (#862 H-04).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub host_access: bool,
    /// The run's config was carried by the request (not a template or a
    /// server file), so its HTTP requests and redirect hops stay under the
    /// caller reference policy wherever it runs (#881).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub caller_config: bool,
    /// Where a template run's trusted config holds values its caller supplied
    /// for the template's params (#989): a claim, a shard or a rollback
    /// re-checks them against the caller reference policy of the instance
    /// that loads the body.
    #[serde(default, skip_serializing_if = "crate::params::CallerFields::is_empty")]
    pub caller_params: crate::params::CallerFields,
    /// For a tenant's run of an operator's template: the hosts the operator
    /// wrote literally into the stored body, which the run may reach although
    /// they are private ([`crate::serve::load::operator_written_hosts`]).
    /// A claim, a shard or a re-load on a peer applies the same list. `None`
    /// is a record stored before the field existed, or one that is not a
    /// tenant's run of an operator's template: it runs unconfined, as such
    /// runs did before the list. `Some(vec![])` is a confined run with no
    /// private host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_hosts: Option<Vec<String>>,
    /// The execution pool the run belongs to (#957): only a replica serving
    /// it claims the run, its shards and its re-claims. Records written before
    /// pools existed read as `default`.
    #[serde(default = "crate::serve::pools::default_pool")]
    pub pool: String,
    /// Who submitted the run (#998): the authenticated principal the
    /// `run.submit` audit entry names — `trigger:<name>` for a trigger, the
    /// requester for an approved change request. Set only by the server;
    /// `None` for runs recorded before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_by: Option<String>,
    /// Where the run's dead-letter queue writes (#998): the `path` of the
    /// config's `dlq:` sink as configured at submit, when that sink writes
    /// local files — the location `POST /v1/dlq/inspect` takes. Set only by
    /// the server; `None` without a file DLQ or for runs recorded before the
    /// field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dlq_location: Option<String>,
    /// The stored data-flow policy versions the run was admitted under
    /// (#1043): a claim, shard or resume enforces these, not a newer one.
    /// `None` = not recorded (a record from 1.17, or a build without the
    /// `policy` feature): the newest versions apply (#1051).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_pin: Option<policies::PolicyPin>,
    /// The feed range a delivery run reads (#1034), set by the feed
    /// scheduler: a claim, reload or rollback binds the same range.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feed: Option<feeds::RunFeedBinding>,
    /// Appended to the config's pipeline name when it is loaded
    /// (`<name>.<suffix>`), so two deliveries of one template never share a
    /// state key (#1034). Set by the server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline_name_suffix: Option<String>,
    /// The upstream runs a `dataset_updated` trigger consumed to start this
    /// run, newest update first, complete (the `trigger_upstream_run` label
    /// holds only the newest). Set by the server; a rollback of any of them
    /// finds this run through it (#1184).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstream_runs: Vec<String>,
    /// What a policy change's impact needs of the run's config, and nothing
    /// else (#1051): no connector settings, no masking keys, no values from
    /// secret references. Stored only while the server keeps its policy in
    /// the store; never shown, never re-run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_projection: Option<PolicyProjection>,
    /// The tzdata release of the instance that recorded the run (#1116).
    /// `None`: a release that predates it (tzdata 2025b), so a schedule
    /// tick it started may sit at another UTC instant in a changed zone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tzdata: Option<String>,
    /// The token of the claim this copy of the record was produced under
    /// (#1168, R25). Held in memory only, never written to the stored body:
    /// every fenced write of a claimed run presents it, so an earlier attempt
    /// of the same run (even on this same instance) cannot start, finalize or
    /// release a later claim of the row.
    #[serde(skip)]
    pub claim: Option<ClaimToken>,
}

/// The identity of one claim of a run or a shard (#1168, R25): a random token
/// minted by the claimer for each claim, stored in the row's `claim` column and
/// presented by every write that must still be the claimant's. Unlike the
/// failover `attempt` counter (bumped by reclaim only, not by a release and a
/// re-claim on the same instance) a token is unique per claim by construction.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClaimToken(String);

impl ClaimToken {
    /// A fresh token for a new claim.
    pub fn mint() -> Self {
        Self(uuid::Uuid::new_v4().simple().to_string())
    }

    /// A token read back from a row.
    pub fn from_stored(raw: String) -> Self {
        Self(raw)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What a fenced write presents. The SQL compares NULL-safely against the
/// row's `claim` column in one bind, so a write holding no token
/// (`Unclaimed`, the single-server paths whose rows are never claimed) fails
/// closed against a cluster-claimed row, and a token never matches a row it
/// did not claim (#1168).
#[derive(Debug, Clone, Copy)]
pub enum Fence<'a> {
    Claimed(&'a ClaimToken),
    Unclaimed,
}

impl<'a> Fence<'a> {
    /// The fence for an optional claim: `None` (a single-server run, whose
    /// row is never claimed) is [`Fence::Unclaimed`].
    pub fn of(claim: Option<&'a ClaimToken>) -> Self {
        match claim {
            Some(t) => Fence::Claimed(t),
            None => Fence::Unclaimed,
        }
    }

    /// The value bound against the row's `claim` column (`None` = NULL).
    pub fn bind(&self) -> Option<&'a str> {
        match self {
            Fence::Claimed(t) => Some(t.as_str()),
            Fence::Unclaimed => None,
        }
    }
}

/// A run or shard row this instance holds as `running` under a claim token
/// (`key` is a run id, or `<run id>::<shard id>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldClaim {
    pub key: String,
    pub claim: ClaimToken,
}

/// One local execution the lease fence asks about (`key` as [`HeldClaim`]),
/// with the claim it runs under (`None`: a single-server run).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseKey {
    pub key: String,
    pub claim: Option<ClaimToken>,
}

impl LeaseKey {
    pub fn unclaimed(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            claim: None,
        }
    }
}

impl RunRecord {
    /// The fence this copy of the record writes under.
    pub fn fence(&self) -> Fence<'_> {
        match &self.claim {
            Some(t) => Fence::Claimed(t),
            None => Fence::Unclaimed,
        }
    }
}

/// A run's config reduced to what a data-flow policy reasons about (#1051):
/// connector kinds and `attributes`, transforms, contracts, masking rules
/// (without keys), the DLQ's kind and attributes, and the config's own
/// `policy:` block. `opaque` when it cannot be checked statically (a
/// topology, or more rows than a projection keeps).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PolicyProjection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub opaque: bool,
}

impl RunRecord {
    /// A freshly-submitted run, before it acquires an execution slot.
    pub fn queued(
        run_id: String,
        name: Option<String>,
        labels: BTreeMap<String, String>,
        idempotency_key: Option<String>,
        submitted_at: DateTime<Utc>,
    ) -> Self {
        Self {
            run_id,
            name,
            labels,
            status: RunStatus::Queued,
            submitted_at,
            started_at: None,
            finished_at: None,
            elapsed_secs: None,
            records_written: 0,
            invocations: Vec::new(),
            error: None,
            idempotency_key,
            doctor_report: None,
            config_body: None,
            config_format: None,
            timeout_secs: None,
            clock: None,
            concurrency: None,
            attempt: 0,
            replay_of: None,
            callback: None,
            tenant: None,
            selection: None,
            dynamic_rows_digest: None,
            default_base_digest: None,
            depends_on: None,
            host_access: false,
            caller_config: false,
            operator_hosts: None,
            caller_params: Default::default(),
            pool: crate::serve::pools::default_pool(),
            submitted_by: None,
            dlq_location: None,
            policy_pin: None,
            feed: None,
            pipeline_name_suffix: None,
            upstream_runs: Vec::new(),
            policy_projection: None,
            tzdata: Some(faucet_core::time::TZDATA_VERSION.to_string()),
            claim: None,
        }
    }

    /// What a listing calls the run: its name, else its `pipeline` label.
    pub fn title(&self) -> Option<&str> {
        self.name
            .as_deref()
            .or_else(|| self.labels.get("pipeline").map(String::as_str))
    }

    /// The run's pipeline for the Overview: its `pipeline` label, else its name, else empty.
    pub fn pipeline_key(&self) -> &str {
        self.labels
            .get("pipeline")
            .map(String::as_str)
            .or(self.name.as_deref())
            .unwrap_or("")
    }

    /// Whether a `dataset_updated` trigger started this run from `run_id`.
    pub fn has_upstream_run(&self, run_id: &str) -> bool {
        self.upstream_runs.iter().any(|u| u == run_id)
    }

    /// Whether any invocation of this run read or wrote the catalog dataset
    /// `dataset_id` (#998): the id its usage record names, the one it names as
    /// written (a topology node), or the one its write derives from a URI
    /// (#1190, DSTRIG-L3).
    pub fn touches_dataset(&self, dataset_id: &str) -> bool {
        self.invocations.iter().any(|inv| {
            inv.usage.as_ref().and_then(|u| u.dataset_id.as_deref()) == Some(dataset_id)
                || inv
                    .dataset
                    .as_ref()
                    .is_some_and(|d| d.dataset_id == dataset_id)
                || inv
                    .dataset_write()
                    .is_some_and(|w| w.dataset_id == dataset_id)
        })
    }
}

/// Result of an atomic idempotency-key claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// Key is new (or its prior claim expired) — caller owns it for `run_id`.
    Fresh,
    /// Key was already claimed with a matching payload — replay this run id.
    Replay(String),
    /// Key was claimed with a *different* payload — 409.
    Conflict,
    /// The key's claim was committed but its run was never recorded and the
    /// claim is not yet old enough to be taken over (#1168, R56): the
    /// submitter may still be about to record it. Retry later.
    InDoubt(String),
    /// The key's claim is confirmed (or predates confirmation) but its run was
    /// removed by retention: it is never taken over.
    RunRemoved(String),
}

/// How [`RunHistory::claim_idempotency_confirmed`] treats a claim whose run
/// was never recorded (#1168, R56).
#[derive(Debug, Clone, Copy)]
pub struct InDoubtPolicy {
    /// A claim younger than this is in doubt (its submitter may be alive).
    pub after: Duration,
    /// Whether an abandoned claim may be taken over: only once every live
    /// member confirms its claims ([`CAP_IDEM_CONFIRM`]).
    pub takeover: bool,
}

/// The result of recording a run together with its idempotency claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitOutcome {
    Inserted,
    /// A record with that id exists already; nothing was written.
    Exists,
    /// The idempotency claim no longer belongs to this run (it was taken
    /// over); nothing was written.
    ClaimLost,
}

/// Result of a delete attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteOutcome {
    Deleted,
    NotFound,
    StillRunning,
}

/// Result of a failover reclaim pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReclaimReport {
    /// Orphans re-queued to `Pending` for another instance to re-run.
    pub requeued: usize,
    /// Orphans that hit the attempt cap and were marked `Failed` (poison).
    pub failed: usize,
}

/// Fields a serve instance heartbeats into the membership table. The
/// `instance_id` is the backend's own id (stamped server-side), so it is not
/// carried here.
#[derive(Debug, Clone)]
pub struct InstanceHeartbeat {
    pub started_at: DateTime<Utc>,
    pub listen: Option<String>,
    pub max_concurrent: u32,
    pub in_flight: u32,
    /// The newest state format this instance reads (#736).
    pub state_format: u32,
    /// The execution pools this instance serves (#957).
    pub pools: Vec<String>,
    /// What this instance enforces that older releases do not
    /// ([`INSTANCE_CAPABILITIES`]).
    pub capabilities: Vec<String>,
    /// This instance's clock minus the history database's, in milliseconds
    /// (`None`: not measured).
    pub clock_offset_ms: Option<i64>,
}

/// A member records a dataset-update event with every terminal run write
/// (#1184); a member without it finalizes runs without one, and the upgrade
/// sweep recovers them.
pub const CAP_DATASET_EVENTS: &str = "dataset_events";
/// A member keeps a dataset trigger's `Pending.last_attempt_at` and
/// `Pending.kept` when it rewrites the state: used (attempts counted once per
/// interval, a kept fire counted once cluster-wide) only while every live
/// member has it, because an older member drops both fields (#1190, DSTRIG-M2
/// / L13).
pub const CAP_TRIGGER_STATE_V2: &str = "trigger_state_v2";
/// A member enforces the policy versions a run was admitted under (#1051).
pub const CAP_POLICY_PIN: &str = "policy_pin";
/// A member keeps a tenant connection's generation when it rewrites the
/// connection, so a generation may be assigned with a new `updated_at`.
pub const CAP_CONNECTION_GENERATION: &str = "connection_generation";
/// A member checks, when it builds a connector for a caller's run, whether
/// the connector would use the server's own identity.
pub const CAP_HOST_CREDENTIALS: &str = "host_credentials";
/// A member confines a tenant's run of an operator's template to the
/// private hosts the operator wrote into it (`RunRecord.operator_hosts`). A
/// member without it would run such a run unconfined, or read a stored one's
/// missing list as "no host allowed".
pub const CAP_TENANT_RUNTIME_POLICY: &str = "tenant_runtime_policy";
/// A member holds a caller's config to the reference kinds added after
/// `x-faucet-resource: path | url | command` (a listener's address).
pub const CAP_REFERENCE_KINDS_V2: &str = "reference_kinds_v2";

/// A member keys an object_arrival fire on the object's ETag, and a batch fire
/// on a digest of its members (#1168, CORE-R21): events are built with the
/// new key only while every live member understands it, so two replicas never
/// derive different keys for one event.
pub const CAP_TRIGGER_KEYS_V2: &str = "trigger_keys_v2";

/// This member enforces the admitted dynamic row set on claim and resume.
pub const CAP_DYNAMIC_ROWS_PIN: &str = "dynamic_rows_pin";
/// A member runs feeds (#1034): it knows the `feed` source and binds a
/// delivery run to its claimed range.
pub const CAP_FEEDS: &str = "feeds";
/// A member counts a sharded run's budget against the run's ledger in the
/// history (`faucet_serve_run_budgets`), not per shard.
pub const CAP_RUN_BUDGET: &str = "run_budget";
/// A member writes its run and shard leases on the history database's clock,
/// so a reclaimer compares them without its own clock's skew.
pub const CAP_DB_CLOCK: &str = "db_clock_leases";

/// The member confirms its idempotency claims when it records the run
/// (#1168, R56): an abandoned claim may be taken over only while every live
/// member does.
pub const CAP_IDEM_CONFIRM: &str = "idem_confirm";

/// A replica folds the completion callback into the idempotency fingerprint
/// (#1190): a same-key retry with another callback is a conflict. The fold is
/// used only once every member advertises this.
pub const CAP_IDEM_CALLBACK: &str = "idem_callback";
/// A replica records the digest of a confirmed idempotency claim's request
/// (`faucet_serve_idem.request_digest`) and may answer a replay from it before
/// loading the config. The read is used only once every member advertises
/// this, so a member that predates it (and whose takeover never clears the
/// digest) is never trusted with one; the digest is also bound to the run id it
/// was written for, so a takeover by such a member cannot leave a digest that
/// matches another run.
pub const CAP_IDEM_REQUEST_DIGEST: &str = "idem_request_digest";
/// A sharded parent run carries the `started_at` its shards measure their
/// timeout and duration budget from (#1190, SERVE-CORE-M3).
pub const CAP_SHARD_START: &str = "shard_start";
/// A member keeps a feed store's undelivered-bytes counter when it appends
/// (#1190, MSG-L5). A store may answer the undelivered-bytes limit from the
/// counter only while every live member advertises this; an older member
/// appends without it (which the counter detects, the gate only avoids the
/// churn).
pub const CAP_FEED_BYTES_COUNTER: &str = "feed_bytes_counter";
/// The prefix of the capability naming a member's tzdata release
/// (`tzdata:2026f`, #1116). Not in [`INSTANCE_CAPABILITIES`]: its value is
/// the build's, added by [`instance_capabilities`].
pub const CAP_TZDATA_PREFIX: &str = "tzdata:";

/// The prefix of the capability naming the digest of a member's
/// `--default-config` (`default_base:<digest>`, #1168 R300): a run admitted
/// under one default config is claimed by a member that has the same one.
pub const CAP_DEFAULT_BASE_PREFIX: &str = "default_base:";

/// Every capability this build advertises, its tzdata release included.
pub fn instance_capabilities() -> Vec<String> {
    instance_capabilities_with(None)
}

/// [`instance_capabilities`] plus the digest of this server's default config.
pub fn instance_capabilities_with(default_base: Option<&str>) -> Vec<String> {
    INSTANCE_CAPABILITIES
        .iter()
        .map(|c| (*c).to_string())
        .chain(std::iter::once(format!(
            "{CAP_TZDATA_PREFIX}{}",
            faucet_core::time::TZDATA_VERSION
        )))
        .chain(default_base.map(|d| format!("{CAP_DEFAULT_BASE_PREFIX}{d}")))
        .collect()
}

/// What this build advertises in its heartbeat.
pub const INSTANCE_CAPABILITIES: &[&str] = &[
    CAP_POLICY_PIN,
    CAP_RUN_BUDGET,
    CAP_DB_CLOCK,
    CAP_IDEM_CONFIRM,
    CAP_IDEM_CALLBACK,
    CAP_IDEM_REQUEST_DIGEST,
    CAP_CONNECTION_GENERATION,
    CAP_HOST_CREDENTIALS,
    CAP_TENANT_RUNTIME_POLICY,
    CAP_REFERENCE_KINDS_V2,
    CAP_DYNAMIC_ROWS_PIN,
    CAP_SHARD_START,
    CAP_TRIGGER_KEYS_V2,
    CAP_DATASET_EVENTS,
    CAP_TRIGGER_STATE_V2,
    CAP_FEED_BYTES_COUNTER,
    #[cfg(feature = "feeds")]
    CAP_FEEDS,
];

/// One live cluster member (for `/readyz` + metrics).
#[derive(Debug, Clone, Serialize)]
pub struct InstanceRecord {
    pub instance_id: String,
    pub started_at: DateTime<Utc>,
    pub last_heartbeat: DateTime<Utc>,
    pub listen: Option<String>,
    pub max_concurrent: u32,
    pub in_flight: u32,
    /// The newest state format the member reads (#736); `0` for a member that
    /// predates versioned state (it never advertised one).
    pub state_format: u32,
    /// The execution pools the member serves (#957); `None` for a member that
    /// predates pools — it claims every pending run.
    pub pools: Option<Vec<String>>,
    /// What the member advertises; `None` for a member that predates
    /// capabilities, which counts as having none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Vec<String>>,
    /// The member's clock minus the history database's, in milliseconds;
    /// `None` for a member that does not report it.
    pub clock_offset_ms: Option<i64>,
}

impl InstanceRecord {
    /// Whether the member advertises `cap`.
    pub fn has(&self, cap: &str) -> bool {
        self.capabilities
            .as_ref()
            .is_some_and(|c| c.iter().any(|x| x == cap))
    }

    /// The digest of the default config the member advertises; `None` when it
    /// has none or predates the capability.
    pub fn default_base(&self) -> Option<&str> {
        self.capabilities
            .as_ref()?
            .iter()
            .find_map(|c| c.strip_prefix(CAP_DEFAULT_BASE_PREFIX))
    }

    /// The tzdata release the member advertises; `None` for a release that
    /// predates the capability or a value that does not parse.
    pub fn tzdata(&self) -> Option<faucet_core::time::TzdataVersion> {
        self.capabilities.as_ref()?.iter().find_map(|c| {
            c.strip_prefix(CAP_TZDATA_PREFIX)
                .and_then(|v| faucet_core::time::TzdataVersion::parse(v).ok())
        })
    }
}

/// The state format every live member reads (#736): the lowest any of them
/// advertises, or this release's when there are none.
pub fn cluster_state_format(members: &[InstanceRecord]) -> u32 {
    members
        .iter()
        .map(|m| m.state_format)
        .min()
        .unwrap_or(faucet_core::state_version::STATE_FORMAT)
}

/// Filter + pagination for `list`. `limit`/`cursor` are resolved by the handler.
#[derive(Debug, Default, Clone)]
pub struct ListFilter {
    /// Statuses to include (OR-ed). Empty = every status.
    pub status: Vec<RunStatus>,
    pub name: Option<String>,
    pub since: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
    pub limit: usize,
    pub cursor: Option<String>,
    /// Only runs started for this tenant (#709).
    pub tenant: Option<String>,
    /// Only runs carrying every one of these labels (#958).
    pub labels: Vec<labels::LabelFilter>,
    /// Only runs this principal submitted (#998).
    pub submitted_by: Option<String>,
    /// Only runs one of whose invocations names this catalog dataset in its
    /// usage record (#998). Must pass [`is_dataset_id`].
    pub dataset_id: Option<String>,
    /// Only runs a `dataset_updated` trigger started from this upstream run
    /// (#1184): the id appears in the run's `upstream_runs`.
    pub upstream_run: Option<String>,
    /// Only runs whose title contains this text, case-sensitively (#998):
    /// the run's name, or its `pipeline` label when it has no name.
    pub name_contains: Option<String>,
    /// Only runs in this execution pool; a run stored before pools existed is
    /// in `default` (#957, #998).
    pub pool: Option<String>,
}

/// Whether `s` has the shape of a catalog dataset id (#998): 1–64 ASCII
/// letters, digits or `-`. The SQL backends match the id inside the stored
/// record text, so anything else is refused before it reaches a query.
pub fn is_dataset_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl ListFilter {
    /// Whether `rec` passes every filter except the cursor and limit.
    pub fn matches(&self, rec: &RunRecord) -> bool {
        (self.status.is_empty() || self.status.contains(&rec.status))
            && self
                .name
                .as_deref()
                .is_none_or(|n| rec.name.as_deref() == Some(n))
            && self
                .name_contains
                .as_deref()
                .is_none_or(|n| rec.title().is_some_and(|t| t.contains(n)))
            && self.pool.as_deref().is_none_or(|p| rec.pool == p)
            && self.since.is_none_or(|t| rec.submitted_at >= t)
            && self.until.is_none_or(|t| rec.submitted_at <= t)
            && self
                .tenant
                .as_deref()
                .is_none_or(|t| rec.tenant.as_deref() == Some(t))
            && self
                .submitted_by
                .as_deref()
                .is_none_or(|p| rec.submitted_by.as_deref() == Some(p))
            && self
                .dataset_id
                .as_deref()
                .is_none_or(|d| rec.touches_dataset(d))
            && self
                .upstream_run
                .as_deref()
                .is_none_or(|u| rec.has_upstream_run(u))
            && labels::matches_all(&self.labels, &rec.labels)
    }
}

/// Runs per status (`completed` → 12, …): only statuses with at least one run.
pub type StatusCounts = BTreeMap<String, u64>;

/// The keyset cursor after `rec`: `<submitted_at>~<run_id>`, so the next page
/// starts after that position even if the run is deleted or purged meanwhile.
pub fn encode_run_cursor(rec: &RunRecord) -> String {
    format!(
        "{}~{}",
        rec.submitted_at
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        rec.run_id
    )
}

/// Parse a run-list cursor; `None` for a bare run id (the older form).
pub fn decode_run_cursor(cursor: &str) -> Option<(DateTime<Utc>, String)> {
    let (ts, id) = cursor.split_once('~')?;
    let ts = DateTime::parse_from_rfc3339(ts).ok()?.with_timezone(&Utc);
    Some((ts, id.to_string()))
}

/// One page of `list` results, ordered `(submitted_at DESC, run_id DESC)`.
#[derive(Debug)]
pub struct ListPage {
    pub runs: Vec<RunRecord>,
    pub next_cursor: Option<String>,
}

/// Whether a backend failure is worth retrying, decided from the driver's
/// **typed** error at the I/O boundary — never from its rendered message, which
/// is not API and gets reworded by a dependency bump (PRINCIPLES §6, #654 M1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transience {
    /// Self-resolving: a pool timeout, a lost/refused connection, SQLite
    /// `BUSY`/`LOCKED`, Postgres `57P03` / `53300` / class-`08` / `40001`.
    /// Retrying the same call can succeed.
    Transient,
    /// Permanent for this call: the database answered with a deterministic
    /// SQLSTATE (syntax, constraint, missing relation), or the driver rejected
    /// the request outright. Retrying cannot change the outcome.
    Permanent,
    /// No typed driver error was available to classify — a poisoned in-memory
    /// lock, a serde failure, or a connect shim that already flattened the
    /// `sqlx::Error` into a string. Callers treat this as retriable: the cost
    /// of retrying a permanent failure is a few bounded seconds, while
    /// permanently degrading on an unclassified blip strands a cluster
    /// instance on the in-memory store (#235).
    Unknown,
}

/// Backend failure. The memory backend never returns one; the variant exists so
/// the async trait stays fallible for the Phase 5 SQL backends.
///
/// `#[non_exhaustive]`: the failure classes grow (matching is not part of the
/// stability surface — see PRINCIPLES §3), so match with a `_` arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HistoryError {
    /// A backend failure with no typed driver error behind it (a poisoned lock,
    /// a serde failure, an unsupported operation, or a connect shim that
    /// already rendered its `sqlx::Error`). Classifies as
    /// [`Transience::Unknown`].
    #[error("run-history backend error: {0}")]
    Backend(String),
    /// A backend failure carrying the transience verdict computed from the
    /// driver's typed error (see `sql::classify_backend_error`). Renders
    /// identically to [`Backend`](Self::Backend) — the classification is for
    /// retry gates, not for users.
    #[error("run-history backend error: {message}")]
    BackendClassified {
        message: String,
        transience: Transience,
    },
    /// The backend is degraded and the operation can't be honored safely
    /// (e.g. an idempotency claim that would risk a duplicate run). Maps to a
    /// `503` so the caller can retry once the backend recovers (#146 M5).
    #[error("{0}")]
    Degraded(String),
    /// The backend could not be reached: a refused, dropped or timed-out
    /// connection, a pool timeout, an I/O error, or a server that is shutting
    /// down or out of connections. The only failure that may trip the
    /// degraded fallback.
    #[error("run-history backend error: {0}")]
    Unreachable(String),
    /// No pooled connection became free within the acquire timeout. Counts
    /// as [unreachable](Self::is_unreachable), but while the pool is
    /// saturated and the backend is still answering other calls it is local
    /// load, not an outage (see `FallbackHistory`).
    #[error("run-history backend error: {0}")]
    PoolTimedOut(String),
    /// A label move's evidence stopped deciding the version between the check
    /// and the write (#856); the move was not made.
    #[error("{0}")]
    StaleEvidence(String),
    /// A template version was refused because the id already holds versions
    /// of another kind (checked where the version is assigned).
    #[error(
        "template '{id}' is a {existing} — a {requested} cannot be registered under the same id \
         (use another id, or delete it first)"
    )]
    TemplateKindConflict {
        id: String,
        existing: crate::hub::TemplateKind,
        requested: crate::hub::TemplateKind,
    },
    /// A launch or channel move named a template version that does not exist
    /// (deleted or pruned meanwhile); nothing was written.
    #[error("template '{id}' has no version {version}")]
    VersionNotFound { id: String, version: u32 },
    /// A conditional launch found another version live than the one it was
    /// told to expect; nothing was written.
    #[error(
        "template '{id}''s live version changed (expected {}, found {})",
        crate::error::live_label(*expected),
        crate::error::live_label(*found)
    )]
    LaunchRaced {
        id: String,
        expected: Option<u32>,
        found: Option<u32>,
    },
    /// The write was refused because its content breaks a stored-size rule
    /// (a catalog annotation past its caps); nothing was written. The caller
    /// sent something it must change, so retrying the same call cannot help.
    #[error("{0}")]
    Rejected(String),
}

impl HistoryError {
    /// This failure's typed transience. Unclassified variants report
    /// [`Transience::Unknown`] rather than guessing from their text.
    pub fn transience(&self) -> Transience {
        match self {
            Self::BackendClassified { transience, .. } => *transience,
            // A degraded backend recovers on its own, so a caller retrying is
            // exactly the right response.
            Self::Degraded(_) | Self::Unreachable(_) | Self::PoolTimedOut(_) => {
                Transience::Transient
            }
            _ => Transience::Unknown,
        }
    }

    /// Whether the backend could not be reached at all (see
    /// [`Unreachable`](Self::Unreachable)).
    pub fn is_unreachable(&self) -> bool {
        matches!(self, Self::Unreachable(_) | Self::PoolTimedOut(_))
    }

    /// Whether the call timed out waiting for a pooled connection (see
    /// [`PoolTimedOut`](Self::PoolTimedOut)).
    pub fn is_pool_timeout(&self) -> bool {
        matches!(self, Self::PoolTimedOut(_))
    }

    /// Whether the failure is known to resolve itself ([`Transience::Transient`]):
    /// an unreachable or degraded backend, a pool timeout. Unclassified
    /// failures are not.
    pub fn is_transient(&self) -> bool {
        self.transience() == Transience::Transient
    }

    /// Whether retrying the failed call could plausibly succeed. Everything but
    /// a *typed-permanent* failure qualifies — see [`Transience::Unknown`] for
    /// why the unclassified case errs toward retrying.
    pub fn is_retriable(&self) -> bool {
        self.transience() != Transience::Permanent
    }
}

/// What [`RunHistory::coordinate_shards`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinateOutcome {
    /// The run is split (by this call, or by an earlier one of this instance
    /// whose answer was lost: `inserted` is then 0).
    Sharded { inserted: usize },
    /// Another instance holds the run now; nothing was written.
    NotOwner,
    /// A cancel was requested before the split; nothing was written.
    CancelRequested,
}

/// One shard row to persist when a run is expanded into shards (Mode B, #230).
#[derive(Debug, Clone)]
pub struct ShardInsert {
    /// Stable shard id, unique within the run (the [`ShardSpec`](faucet_core::ShardSpec) id).
    pub shard_id: String,
    /// Opaque connector descriptor, persisted verbatim and handed to
    /// [`Source::apply_shard`](faucet_core::Source::apply_shard) on the worker.
    pub descriptor: serde_json::Value,
    /// Relative size estimate for skew-aware assignment, if the source provided one.
    pub size_estimate: Option<u64>,
}

/// A shard claimed for execution, carrying its parent run's record (whose
/// `config_body` the worker re-loads to build + shard the source).
#[derive(Debug, Clone)]
pub struct ClaimedShard {
    pub run_id: String,
    pub shard_id: String,
    pub descriptor: serde_json::Value,
    /// The parent run record (config body, name, etc.).
    pub run: RunRecord,
    /// The token of this claim (#1168): every fenced write of the shard
    /// presents it.
    pub claim: ClaimToken,
}

/// A `sharded` parent whose shards are all terminal but whose record this
/// binary cannot decode: surfaced (gauge, `/readyz`, alert), never mutated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedParent {
    pub run_id: String,
    pub first_seen: DateTime<Utc>,
    pub skips: u64,
}

/// Aggregate shard status for a run, used by the coordinator to decide when the
/// parent run is finished.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShardProgress {
    pub total: usize,
    pub completed: usize,
    pub failed: usize,
    pub running: usize,
    pub pending: usize,
    pub cancelled: usize,
}

impl ShardProgress {
    /// True when every shard has reached a terminal state (and at least one
    /// exists) — i.e. the parent run can be finalized.
    pub fn all_terminal(&self) -> bool {
        self.total > 0 && self.completed + self.failed + self.cancelled == self.total
    }

    /// The parent run's terminal status and error once every shard is terminal:
    /// any cancelled shard means the run was cancelled, else any failure fails it.
    pub fn parent_outcome(&self) -> (RunStatus, Option<String>) {
        if self.cancelled > 0 {
            (RunStatus::Cancelled, None)
        } else if self.failed > 0 {
            (
                RunStatus::Failed,
                Some(format!("{}/{} shard(s) failed", self.failed, self.total)),
            )
        } else {
            (RunStatus::Completed, None)
        }
    }
}

/// How one shard ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardOutcome {
    Completed,
    Failed,
    Cancelled,
}

/// How one shard ended and what it wrote (#1184).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardResult {
    pub outcome: ShardOutcome,
    /// The datasets the shard wrote, summed per dataset.
    pub datasets: Vec<DatasetWrite>,
}

impl From<ShardOutcome> for ShardResult {
    fn from(outcome: ShardOutcome) -> Self {
        Self {
            outcome,
            datasets: Vec::new(),
        }
    }
}

impl ShardOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            ShardOutcome::Completed => "completed",
            ShardOutcome::Failed => "failed",
            ShardOutcome::Cancelled => "cancelled",
        }
    }
}

/// One audit-log record: a mutating (or denied) control-plane action attributed
/// to a principal (#205). Persisted in `faucet_serve_audit` (SQL backends) or an
/// in-memory ring (memory backend), and surfaced by `GET /v1/audit`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    /// Time-ordered id (UUIDv7) — also the ordering key.
    pub id: String,
    pub timestamp: DateTime<Utc>,
    /// Principal name (`"anonymous"` under `--no-auth`, `"token"` under a single
    /// `--auth-token`, `trigger:<name>` for trigger-originated runs).
    pub principal: String,
    /// Role at the time of the action.
    pub role: String,
    /// Stable action label (`run.submit` / `run.cancel` / `run.delete` /
    /// `trigger.fire` / `auth.denied` / …).
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// sha256 config fingerprint (submit actions only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_ip: Option<String>,
    /// The tenant the action was taken for (#709).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// What the action was taken on (#789 SERVE-32): `template:<id>@<version>`,
    /// `connection:<tenant>/<name>`, `mcp:<tool>`, …
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Free-text detail beside the outcome — e.g. the test status of a
    /// template version run with `allow_untested` (#856).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Outcome: `"ok"` (action performed) or `"denied"` (403 — insufficient role).
    pub result: String,
}

/// Filter + limit for `list_audit` (newest-first, by timestamp then id).
#[derive(Debug, Default, Clone)]
pub struct AuditFilter {
    pub principal: Option<String>,
    /// Only actions taken for this tenant (#709).
    pub tenant: Option<String>,
    pub action: Option<String>,
    pub since: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
    /// Only entries with this outcome (`ok`, `denied`, …) (#998).
    pub result: Option<String>,
    /// Keyset cursor (#998): only entries listed after the entry with this
    /// id in newest-first order. An id no longer stored yields nothing older.
    pub before: Option<String>,
    pub limit: usize,
}

impl AuditFilter {
    /// Whether `e` passes every filter except `before` and the limit.
    pub fn matches(&self, e: &AuditEntry) -> bool {
        self.principal.as_deref().is_none_or(|p| e.principal == p)
            && self.action.as_deref().is_none_or(|a| e.action == a)
            && self.result.as_deref().is_none_or(|r| e.result == r)
            && self
                .tenant
                .as_deref()
                .is_none_or(|t| e.tenant.as_deref() == Some(t))
            && self.since.is_none_or(|t| e.timestamp >= t)
            && self.until.is_none_or(|t| e.timestamp <= t)
    }
}

/// One persisted log line for a completed run (#529). Stored in
/// `faucet_serve_run_logs` (SQL backends) or an in-memory map (memory backend),
/// and surfaced by `GET /v1/runs/{id}/logs?format=jsonl|text` after the run's
/// ephemeral SSE buffer has drained. `seq` is the run-scoped monotonic sequence
/// (from the capture ring), and is the ordering + pagination key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLogLine {
    pub seq: u64,
    /// RFC 3339 capture timestamp.
    pub ts: String,
    /// Log level (`INFO` / `WARN` / …).
    pub level: String,
    /// The redacted, formatted log line.
    pub line: String,
    /// Line attributes shipped with it (#806): `target`, `row`,
    /// `connector`, `shard`, `trace_id`, … Values are redacted.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub attrs: std::collections::BTreeMap<String, String>,
}

/// A run's log-delivery bookkeeping (#806): the highest captured sequence,
/// the acknowledged watermark, the export status, and the delivery lease that
/// keeps two cluster instances from shipping one run at once.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogShipRow {
    pub run_id: String,
    /// Highest captured sequence.
    pub total_seq: u64,
    /// Highest acknowledged sequence.
    pub delivered_seq: Option<u64>,
    pub delivered_at: Option<DateTime<Utc>>,
    /// Lines dropped by a buffer bound or the per-run cap.
    pub dropped: u64,
    pub last_error: Option<String>,
    pub last_attempt_at: Option<DateTime<Utc>>,
    pub failing_since: Option<DateTime<Utc>>,
    /// The instance shipping the run, while its lease lasts.
    pub owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub notified_failure: bool,
    pub notified_drop: bool,
    /// The stored `total_seq` or `delivered_seq` is unreadable (#1126): the
    /// row is repaired under its lease before anything acts on it.
    pub damaged: bool,
}

/// What [`RunHistory::log_ship_repair`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogShipRepair {
    /// The unreadable delivery position was reset to the newest buffered line.
    pub position_reset: bool,
    /// Buffered lines the reset position passed over.
    pub lost_lines: u64,
    /// The unreadable highest captured sequence was recomputed.
    pub total_reset: bool,
}

impl LogShipRow {
    /// Whether lines past the watermark exist.
    pub fn has_pending(&self) -> bool {
        self.delivered_seq.is_none_or(|d| self.total_seq > d)
    }
}

/// Count, size and sequence range of a slice of a run's persisted lines.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunLogStats {
    pub lines: u64,
    pub bytes: u64,
    pub min_seq: Option<u64>,
    pub max_seq: Option<u64>,
}

/// A page of persisted run logs (#529), oldest-first. `truncated` is `true` when
/// earlier lines for the run were dropped by the per-run cap
/// (`--log-max-lines-per-run`), so the caller can flag the gap.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLogPage {
    pub lines: Vec<RunLogLine>,
    pub truncated: bool,
}

/// Sentinel `seq` marking a per-run truncation record (the per-run cap was hit).
/// Stored like a normal line but excluded from `lines`, setting `truncated`.
pub const RUN_LOG_TRUNCATED_SEQ: u64 = u64::MAX;

#[async_trait]
pub trait RunHistory: Send + Sync {
    /// Atomically claim `key` for `run_id` (or report a replay/conflict). A prior
    /// claim older than `window` is treated as expired and re-claimable.
    /// The history database's clock. Every lease write and expiry decision
    /// reads it, so replicas compare one clock rather than each their own.
    /// Default: this process's clock (a single-process backend).
    async fn db_now(&self) -> Result<DateTime<Utc>, HistoryError> {
        Ok(Utc::now())
    }

    async fn claim_idempotency(
        &self,
        key: &str,
        fingerprint: &str,
        run_id: &str,
        window: Duration,
    ) -> Result<Claim, HistoryError>;

    /// [`claim_idempotency`](Self::claim_idempotency) with the in-doubt
    /// protocol (#1168, R56): a claim whose run was never recorded is
    /// reported [`Claim::InDoubt`] until it is `policy.after` old, then taken
    /// over when `policy.takeover`; a confirmed claim whose run retention
    /// removed is [`Claim::RunRemoved`]. Default: the plain claim (a store
    /// whose claim and record cannot be torn apart).
    async fn claim_idempotency_confirmed(
        &self,
        key: &str,
        fingerprint: &str,
        run_id: &str,
        window: Duration,
        policy: InDoubtPolicy,
    ) -> Result<Claim, HistoryError> {
        let _ = policy;
        self.claim_idempotency(key, fingerprint, run_id, window)
            .await
    }

    /// Record `digest`, the digest of the request that made `run_id`'s
    /// idempotency claim on `key` (already confirmed: its run is recorded), so
    /// a replay of the same request is answered before its config is loaded
    /// ([`idempotency_by_digest`](Self::idempotency_by_digest)). Only while
    /// the claim still names `run_id`; best-effort, a missing digest only means
    /// the replay takes the full path. Default: nothing kept.
    async fn idempotency_set_digest(
        &self,
        key: &str,
        run_id: &str,
        digest: &str,
    ) -> Result<(), HistoryError> {
        let _ = (key, run_id, digest);
        Ok(())
    }

    /// The run a request with this `digest` replays: the run of `key`'s
    /// unexpired (`window`) claim when the digest stored for exactly that run
    /// equals `digest`. `None` for anything else — no claim, another request,
    /// a claim without a digest — and the caller takes the full path.
    /// Default: never.
    async fn idempotency_by_digest(
        &self,
        key: &str,
        digest: &str,
        window: Duration,
    ) -> Result<Option<String>, HistoryError> {
        let _ = (key, digest, window);
        Ok(None)
    }

    /// Record a new run together with the confirmation of its idempotency
    /// claim, in one transaction (#1168, R56): the claim must still name this
    /// run (`ClaimLost` otherwise, nothing written). `None` key: a plain
    /// [`insert_new`](Self::insert_new). Default: no claim to lose.
    async fn insert_new_confirming(
        &self,
        rec: &RunRecord,
        idem_key: Option<&str>,
    ) -> Result<AdmitOutcome, HistoryError> {
        let _ = idem_key;
        Ok(if self.insert_new(rec).await? {
            AdmitOutcome::Inserted
        } else {
            AdmitOutcome::Exists
        })
    }

    /// Insert or replace a run record.
    async fn upsert(&self, rec: &RunRecord) -> Result<(), HistoryError>;

    /// Whether a peer now holds `run_id`'s lease: the run is still live in
    /// the cluster (pending, queued or running) but no longer owned by this
    /// instance. A missing or terminal run is not lost. Default: never (a
    /// store with no owners).
    async fn lease_lost(&self, run_id: &str) -> Result<bool, HistoryError> {
        let _ = run_id;
        Ok(false)
    }

    /// [`lease_lost`](Self::lease_lost) for the execution that runs under
    /// `claim` (#1168, R25): a re-claim of the same row by this instance is a
    /// lost lease for the earlier attempt. Default: [`lease_lost`](Self::lease_lost).
    async fn lease_lost_claimed(
        &self,
        run_id: &str,
        claim: Option<&ClaimToken>,
    ) -> Result<bool, HistoryError> {
        let _ = claim;
        self.lease_lost(run_id).await
    }

    /// [`lease_lost_claimed`](Self::lease_lost_claimed) for one shard.
    async fn shard_lease_lost_claimed(
        &self,
        run_id: &str,
        shard_id: &str,
        claim: Option<&ClaimToken>,
    ) -> Result<bool, HistoryError> {
        let _ = claim;
        self.shard_lease_lost(run_id, shard_id).await
    }

    /// [`lease_lost`](Self::lease_lost) for one shard of a sharded run.
    async fn shard_lease_lost(&self, run_id: &str, shard_id: &str) -> Result<bool, HistoryError> {
        let _ = (run_id, shard_id);
        Ok(false)
    }

    /// Which of `keys` (a run id, or `<run id>::<shard id>`, each with the
    /// claim it runs under) a peer now holds, as [`lease_lost`](Self::lease_lost) /
    /// [`shard_lease_lost`](Self::shard_lease_lost) would answer one by one.
    /// A SQL store answers in one statement.
    async fn leases_lost(&self, keys: &[LeaseKey]) -> Result<Vec<LeaseKey>, HistoryError> {
        let mut lost = Vec::new();
        for lease in keys {
            let key = &lease.key;
            let held = match key.split_once("::") {
                Some((run_id, shard_id)) => self.shard_lease_lost(run_id, shard_id).await?,
                None => self.lease_lost(key).await?,
            };
            if held {
                lost.push(lease.clone());
            }
        }
        Ok(lost)
    }

    /// The run and shard rows this instance owns as `running` under a claim
    /// token (#1168, R24): the cluster claim loop releases the ones it holds
    /// no execution for (a claim whose response never arrived). Default: none.
    async fn claims_held(&self) -> Result<Vec<HeldClaim>, HistoryError> {
        Ok(Vec::new())
    }

    /// [`upsert`](Self::upsert) for a record other instances must see (a
    /// cluster's `pending` run): a degraded store refuses it rather than
    /// keeping it in memory, where no instance would ever claim it.
    async fn upsert_coordinated(&self, rec: &RunRecord) -> Result<(), HistoryError> {
        self.upsert(rec).await
    }

    /// Insert a run record only when no record has its id; `false` when one
    /// does. Backends override it with an atomic insert so two writers racing
    /// for one id cannot both win.
    async fn insert_new(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        if self.get(&rec.run_id).await?.is_some() {
            return Ok(false);
        }
        self.upsert(rec).await?;
        Ok(true)
    }

    async fn get(&self, id: &str) -> Result<Option<RunRecord>, HistoryError>;

    /// [`get`](Self::get) for a path that acts on what it reads about a
    /// claimed run (#1168, R27): a degraded wrapper answers an error, never
    /// the empty in-memory store's "no such run". Default: `get`.
    async fn get_authoritative(&self, id: &str) -> Result<Option<RunRecord>, HistoryError> {
        self.get(id).await
    }

    async fn list(&self, filter: &ListFilter) -> Result<ListPage, HistoryError>;

    /// How many runs match `filter` per status, ignoring its cursor and limit
    /// (#998). The default pages through [`list`](Self::list); the built-in
    /// backends count in one query.
    async fn count_by_status(&self, filter: &ListFilter) -> Result<StatusCounts, HistoryError> {
        let mut page_filter = filter.clone();
        page_filter.limit = 500;
        page_filter.cursor = None;
        let mut counts = StatusCounts::new();
        loop {
            let page = self.list(&page_filter).await?;
            for rec in &page.runs {
                *counts.entry(rec.status.as_str().to_string()).or_default() += 1;
            }
            match page.next_cursor {
                Some(c) => page_filter.cursor = Some(c),
                None => return Ok(counts),
            }
        }
    }

    /// Delete a terminal run. Non-terminal → `StillRunning` (caller maps to 409).
    async fn delete(&self, id: &str) -> Result<DeleteOutcome, HistoryError>;

    /// Drop terminal records finished longer than `retain_for` ago. Returns the
    /// number removed.
    async fn purge_expired(&self, retain_for: Duration) -> Result<usize, HistoryError>;

    /// Release the idempotency claim(s) pointing at `run_id`. Called on the
    /// submit path when the run-record write that should immediately follow a
    /// `Fresh` claim fails — without it, a fallible (SQL) backend would orphan
    /// the claim, so every replay of the key 404s until the claim self-expires
    /// within the retention window (F21). Scoped by `run_id`, so a newer run
    /// that re-claimed the same key keeps its claim. Best-effort. Default:
    /// no-op — the in-memory backend's `upsert` is infallible, so a `Fresh`
    /// claim is always paired with a record.
    async fn release_idempotency(&self, run_id: &str) -> Result<(), HistoryError> {
        let _ = run_id;
        Ok(())
    }

    /// Mark non-terminal records whose owning instance's lease has expired as
    /// failed (instance-fenced orphan recovery — never touches a live peer's
    /// heartbeated runs, #146 H7). Returns the number recovered. The memory
    /// backend has nothing to recover (returns 0).
    async fn recover_orphans(&self) -> Result<usize, HistoryError>;

    /// Index the label rows of up to `limit` runs whose label set is not
    /// marked complete (written by a peer that predates the marker). Returns
    /// how many it indexed. Backends without a label index return 0 (#1168,
    /// R439).
    async fn repair_labels(&self, limit: usize) -> Result<usize, HistoryError> {
        let _ = limit;
        Ok(0)
    }

    /// Heartbeat: extend the lease of *this* instance's own non-terminal runs so
    /// a peer's [`recover_orphans`](Self::recover_orphans) won't reclaim them.
    /// Returns the number of leases renewed. The memory backend (single-process,
    /// unshared) is a no-op returning 0.
    async fn renew_leases(&self) -> Result<usize, HistoryError> {
        Ok(0)
    }

    /// [`renew_leases`](Self::renew_leases), leaving out `skip`: runs whose
    /// terminal record was dropped, so orphan recovery can clear them (#1050).
    async fn renew_leases_except(&self, skip: &[String]) -> Result<usize, HistoryError> {
        let _ = skip;
        self.renew_leases().await
    }

    /// The single-server orphan sweep (#1050): [`recover_orphans`](Self::recover_orphans)
    /// without this instance's own runs, which are live or held for a retry,
    /// except those in `forgotten` (their terminal record was dropped).
    async fn recover_orphans_of_peers(&self, forgotten: &[String]) -> Result<usize, HistoryError> {
        let _ = forgotten;
        self.recover_orphans().await
    }

    /// Write only a run's terminal status, finish time and error over its
    /// stored record, fenced like [`finalize_owned`](Self::finalize_owned).
    /// Returns the record as written; `None` when the run is not stored, is
    /// already terminal, or is another instance's (#1050).
    ///
    /// `datasets` are the datasets the run wrote: it carries them so a record
    /// held without its invocations still leaves its dataset events (#1184).
    async fn finalize_status_owned(
        &self,
        run_id: &str,
        status: RunStatus,
        finished_at: DateTime<Utc>,
        error: Option<String>,
        fence: Fence<'_>,
        datasets: &[DatasetWrite],
    ) -> Result<Option<RunRecord>, HistoryError> {
        let Some(mut rec) = self.get(run_id).await? else {
            return Ok(None);
        };
        if rec.status.is_terminal() {
            return Ok(None);
        }
        rec.claim = match fence {
            Fence::Claimed(t) => Some(t.clone()),
            Fence::Unclaimed => None,
        };
        rec.status = status;
        rec.finished_at = Some(finished_at);
        rec.error = error;
        if rec.elapsed_secs.is_none()
            && let Some(started) = rec.started_at
        {
            rec.elapsed_secs = (finished_at - started)
                .to_std()
                .ok()
                .map(|d| d.as_secs_f64());
        }
        Ok(self
            .finalize_owned_with(&rec, datasets)
            .await?
            .then_some(rec))
    }

    /// Atomically claim up to `limit` oldest `Pending` runs for *this* instance,
    /// moving them `Pending` → `Running` with a fresh lease, and return the
    /// claimed records (with `config_body`) for the caller to execute. Exclusive:
    /// a run claimed by one caller is never returned to another. Default: none
    /// (memory is single-process and never writes `Pending`).
    /// Only runs whose pool is in `pools` are claimed (#957).
    async fn claim_pending(
        &self,
        limit: usize,
        pools: &[String],
    ) -> Result<Vec<RunRecord>, HistoryError> {
        let _ = (limit, pools);
        Ok(Vec::new())
    }

    /// Pending runs per pool (#957), for the `faucet_serve_runs_pending`
    /// gauge. Default: none.
    async fn pending_by_pool(&self) -> Result<Vec<(String, usize)>, HistoryError> {
        Ok(Vec::new())
    }

    /// Pending runs submitted before `before` whose pool is not in `served`
    /// (#957): the candidates `--pool-wait-timeout-secs` fails. Default: none.
    async fn stranded_pending(
        &self,
        served: &[String],
        before: DateTime<Utc>,
    ) -> Result<Vec<RunRecord>, HistoryError> {
        let _ = (served, before);
        Ok(Vec::new())
    }

    /// Write `rec` (already terminal) over a run that is still `Pending`.
    /// `true` = this call made the transition. Default: `false`.
    async fn fail_pending(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        let _ = rec;
        Ok(false)
    }

    /// Cluster failover: expired-lease `Running` runs whose `attempt < max_attempts`
    /// go back to `Pending` (owner/lease cleared, `attempt++`); the rest are
    /// `Failed` (poison). Returns the counts. Default: nothing to reclaim.
    async fn reclaim_orphans(&self, max_attempts: u32) -> Result<ReclaimReport, HistoryError> {
        let _ = max_attempts;
        Ok(ReclaimReport::default())
    }

    /// Owner-fenced terminal write: persist `rec` only if this instance still owns
    /// the run. Returns `true` if the write landed, `false` if another instance
    /// reclaimed it (the caller should discard its result). Default: delegate to
    /// `upsert` (memory/single-process always owns its runs).
    /// Hand a run this instance owns back to the cluster (#789 SERVE-25): a
    /// still-running record becomes `pending` with no owner, for a peer to
    /// claim, instead of failing because this instance is shutting down.
    /// `false` = not released (not owned here, already terminal, or a backend
    /// without cluster support — the default).
    async fn release_owned(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        let _ = rec;
        Ok(false)
    }

    async fn finalize_owned(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        self.upsert(rec).await.map(|_| true)
    }

    /// [`finalize_owned`](Self::finalize_owned) that records `datasets` as the
    /// run's dataset-update events in the same write (#1184). A backend that
    /// records no events (the default) ignores them.
    async fn finalize_owned_with(
        &self,
        rec: &RunRecord,
        datasets: &[DatasetWrite],
    ) -> Result<bool, HistoryError> {
        let _ = datasets;
        self.finalize_owned(rec).await
    }

    /// Start a claimed run: write its record and renew its lease only while
    /// this instance still owns it and it is `running`. `false`: a peer holds
    /// it now (or it was requeued or finished), and nothing was written.
    /// Default (one process, no peers): an upsert.
    async fn start_owned(&self, rec: &RunRecord) -> Result<bool, HistoryError> {
        self.upsert(rec).await.map(|_| true)
    }

    /// Split a claimed run into shards in one transaction: flip it to
    /// `sharded` (writing `sharded`, its record) only while this instance owns
    /// it, it is `running`, no cancel is requested and it has no shard rows,
    /// and insert every shard row with the flip. Default (one process): an
    /// upsert and [`insert_shards`](Self::insert_shards).
    async fn coordinate_shards(
        &self,
        sharded: &RunRecord,
        shards: &[ShardInsert],
    ) -> Result<CoordinateOutcome, HistoryError> {
        self.upsert(sharded).await?;
        let inserted = self.insert_shards(&sharded.run_id, shards).await?;
        Ok(CoordinateOutcome::Sharded { inserted })
    }

    /// Cancel the pending shards of every `sharded` run whose cancel was
    /// requested, returning how many. Default: none.
    async fn cancel_flagged_shards(&self) -> Result<usize, HistoryError> {
        Ok(0)
    }

    /// Status-fenced finalize of a `Sharded` parent run: set the terminal
    /// `status` / `finished_at` / `error` only while the run is still `Sharded`,
    /// and — crucially — WITHOUT re-stamping `owner` / `lease_expires_at`. A
    /// terminal record must not re-arm a lease, and two shards finishing on two
    /// instances at once must not last-writer-wins overwrite each other via the
    /// owner-stamping `upsert` (F45). Returns `true` if *this* call performed the
    /// transition (the first finalizer wins; a concurrent second call is a
    /// no-op). Default: read-guard-write via `upsert` — correct for the
    /// single-process in-memory backend, which has no cross-instance race and no
    /// lease columns. The SQL backends override this with one conditional UPDATE.
    async fn finalize_sharded_parent(
        &self,
        run_id: &str,
        status: RunStatus,
        finished_at: DateTime<Utc>,
        error: Option<String>,
    ) -> Result<bool, HistoryError> {
        match self.get(run_id).await? {
            Some(mut r) if r.status == RunStatus::Sharded => {
                r.status = status;
                r.finished_at = Some(finished_at);
                r.error = error;
                self.upsert(&r).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn durable_completion_callbacks(&self) -> bool {
        false
    }

    async fn claim_completion_callback(
        &self,
    ) -> Result<Option<super::callback::ClaimedCompletion>, HistoryError> {
        Ok(None)
    }

    /// [`claim_completion_callback`](Self::claim_completion_callback) skipping
    /// every row whose receiver host is in `busy_hosts` (a host this replica
    /// already delivers to at its limit), so a backlog of one hung receiver
    /// is never claimed and handed back row by row (#1194 round 4, R4-4).
    /// A row stored without a host (an older release) is never skipped.
    /// Default: the unfiltered claim.
    async fn claim_completion_callback_excluding(
        &self,
        busy_hosts: &[String],
    ) -> Result<Option<super::callback::ClaimedCompletion>, HistoryError> {
        let _ = busy_hosts;
        self.claim_completion_callback().await
    }

    async fn settle_completion_callback(
        &self,
        _run_id: &str,
        _claim: &str,
        _outcome: &super::callback::CompletionOutcome,
    ) -> Result<bool, HistoryError> {
        Ok(false)
    }

    async fn completion_callback_status(
        &self,
        _run_id: &str,
    ) -> Result<Option<super::callback::CompletionStatus>, HistoryError> {
        Ok(None)
    }

    async fn withdraw_pending(&self, run_id: &str) -> Result<bool, HistoryError> {
        self.cancel_pending(run_id).await
    }

    /// Cancel a still-`Pending` (unclaimed) run directly. Returns `true` if it was
    /// pending and is now `Cancelled`; `false` if it had already been claimed (the
    /// caller should fall back to [`request_cancel`](Self::request_cancel)).
    /// Default: `false`.
    async fn cancel_pending(&self, run_id: &str) -> Result<bool, HistoryError> {
        let _ = run_id;
        Ok(false)
    }

    /// Flag a `Running` run for cross-instance cancellation; its owning instance
    /// fires the local cancel on its next claim-loop tick. Default: no-op.
    async fn request_cancel(&self, run_id: &str) -> Result<(), HistoryError> {
        let _ = run_id;
        Ok(())
    }

    /// This instance's own `Running` runs that have a pending cancel request.
    /// Default: none.
    async fn pending_cancellations(&self) -> Result<Vec<String>, HistoryError> {
        Ok(Vec::new())
    }

    /// Membership heartbeat: upsert this instance's liveness row. Default: no-op.
    async fn heartbeat_instance(&self, beat: &InstanceHeartbeat) -> Result<(), HistoryError> {
        let _ = beat;
        Ok(())
    }

    /// Live cluster members (last heartbeat within `ttl`). Default: none.
    async fn live_instances(&self, ttl: Duration) -> Result<Vec<InstanceRecord>, HistoryError> {
        let _ = ttl;
        Ok(Vec::new())
    }

    // ── Source-shard coordination (Mode B, #230) ────────────────────────────
    //
    // All default to inert so the in-memory (single-process, unsharded) backend
    // and any non-cluster deployment are unaffected. Implemented by the SQL
    // backends, which share one `faucet_serve_shards` table.

    /// Insert shard rows for `run_id` (`INSERT … ON CONFLICT (run_id,
    /// shard_id) DO NOTHING`), returning how many were new. Seeds shards for
    /// tests and tooling only: a coordinator splits a run with
    /// [`coordinate_shards`](Self::coordinate_shards). Default: no-op.
    async fn insert_shards(
        &self,
        run_id: &str,
        shards: &[ShardInsert],
    ) -> Result<usize, HistoryError> {
        let _ = (run_id, shards);
        Ok(0)
    }

    /// Atomically claim up to `limit` `pending` shards for *this* instance
    /// (`pending` → `running` with a fresh lease), largest-estimated-size first
    /// for skew-aware balancing, returning each with its parent run record.
    /// Exclusive, like [`claim_pending`](Self::claim_pending). Default: none.
    /// Only shards of runs whose pool is in `pools` are claimed (#957).
    async fn claim_shards(
        &self,
        limit: usize,
        pools: &[String],
    ) -> Result<Vec<ClaimedShard>, HistoryError> {
        let _ = (limit, pools);
        Ok(Vec::new())
    }

    /// Heartbeat: extend the lease of this instance's own `running` shards so a
    /// peer's [`reclaim_shards`](Self::reclaim_shards) won't reassign them.
    /// Returns the number renewed. Default: no-op.
    async fn renew_shard_leases(&self) -> Result<usize, HistoryError> {
        Ok(0)
    }

    /// Rebalance: expired-lease `running` shards whose `attempt < max_attempts`
    /// go back to `pending` (owner cleared, `attempt++`) for another worker to
    /// claim; the rest are `failed` (poison). Returns the counts. Default: none.
    async fn reclaim_shards(&self, max_attempts: u32) -> Result<ReclaimReport, HistoryError> {
        let _ = max_attempts;
        Ok(ReclaimReport::default())
    }

    /// Owner-fenced terminal write for one shard (`running` → `completed`/`failed`/`cancelled`),
    /// only if this instance still owns it. Returns `true` if the write landed.
    /// Default: `false`.
    async fn finalize_shard(
        &self,
        run_id: &str,
        shard_id: &str,
        outcome: ShardOutcome,
        fence: Fence<'_>,
    ) -> Result<bool, HistoryError> {
        let _ = (run_id, shard_id, outcome, fence);
        Ok(false)
    }

    /// [`finalize_shard`](Self::finalize_shard) that also stores the datasets
    /// the shard wrote (possibly none), so the parent's finalize can emit the
    /// union (#1184). Default: [`finalize_shard`](Self::finalize_shard).
    async fn finalize_shard_with(
        &self,
        run_id: &str,
        shard_id: &str,
        outcome: ShardOutcome,
        fence: Fence<'_>,
        datasets: &[DatasetWrite],
    ) -> Result<bool, HistoryError> {
        let _ = datasets;
        self.finalize_shard(run_id, shard_id, outcome, fence).await
    }

    // ── Dataset-update events (#1184) ───────────────────────────────────────

    /// Dataset events with `seq > after` for `datasets` and `scope`, oldest
    /// first, at most `limit`. Default: none.
    async fn dataset_events_after(
        &self,
        datasets: &[String],
        scope: &EventScope,
        after: i64,
        limit: usize,
    ) -> Result<Vec<DatasetEvent>, HistoryError> {
        let _ = (datasets, scope, after, limit);
        Ok(Vec::new())
    }

    /// For each dataset of `query`, its newest qualifying event past the
    /// dataset's `used` seq (at most one per dataset). Default: none.
    async fn dataset_events_newest(
        &self,
        query: &NewestEvents,
    ) -> Result<Vec<DatasetEvent>, HistoryError> {
        let _ = query;
        Ok(Vec::new())
    }

    /// For each dataset of `query`, its newest and oldest qualifying event
    /// past the dataset's `used` seq and how many wait, found by the
    /// qualifying filters in the query itself, so the oldest is the oldest
    /// that qualifies however many events that do not precede it. A dataset
    /// with none is left out. Default: none.
    async fn dataset_events_unused(
        &self,
        query: &NewestEvents,
    ) -> Result<Vec<UnusedEvents>, HistoryError> {
        let _ = query;
        Ok(Vec::new())
    }

    /// The newest event `seq` and the database's clock, read so that an event
    /// recorded after this call has a higher `seq` **and** a `finished_at`
    /// after the returned instant, and one recorded before it is in the
    /// returned `seq`: a state created from it neither swallows a new event
    /// nor re-reads an old one (#1190, DSTRIG-L4). SQL backends take the event
    /// counter's lock for it. Default: the two unfenced reads.
    async fn dataset_events_fence(&self) -> Result<(i64, DateTime<Utc>), HistoryError> {
        Ok((
            self.dataset_events_newest_seq().await?,
            self.db_now().await?,
        ))
    }

    /// The highest event `seq` assigned so far (`0`: none). Default: `0`.
    async fn dataset_events_newest_seq(&self) -> Result<i64, HistoryError> {
        Ok(0)
    }

    /// The lowest `seq` still retained, `None` when no event is. Default: none.
    async fn dataset_events_oldest_seq(&self) -> Result<Option<i64>, HistoryError> {
        Ok(None)
    }

    /// Mark every event of `run_id` rolled back; returns how many. Default: 0.
    async fn mark_run_rolled_back(&self, run_id: &str) -> Result<usize, HistoryError> {
        let _ = run_id;
        Ok(0)
    }

    /// Mark the events of `run_id` for these datasets rolled back: what a
    /// rollback of one matrix row undid, leaving the run's other datasets'
    /// events to fire downstream triggers. Default: the whole run
    /// ([`mark_run_rolled_back`](Self::mark_run_rolled_back)).
    async fn mark_run_datasets_rolled_back(
        &self,
        run_id: &str,
        dataset_ids: &[String],
    ) -> Result<usize, HistoryError> {
        let _ = dataset_ids;
        self.mark_run_rolled_back(run_id).await
    }

    /// Record the events of up to `limit` completed runs a release without
    /// [`CAP_DATASET_EVENTS`] finalized, so no completion since the upgrade is
    /// missed. Returns the runs settled. Default: none.
    async fn reconcile_dataset_events(&self, limit: usize) -> Result<usize, HistoryError> {
        let _ = limit;
        Ok(0)
    }

    /// A claimed shard begins executing: owner, claim and status fenced, and
    /// it renews the lease (#1168, R26). `false`: a peer or a later claim of
    /// this instance holds the shard now, and nothing may run. Default (no
    /// shards): `true`.
    async fn start_shard(
        &self,
        run_id: &str,
        shard_id: &str,
        fence: Fence<'_>,
    ) -> Result<bool, HistoryError> {
        let _ = (run_id, shard_id, fence);
        Ok(true)
    }

    /// Hand a running shard this instance owns back to `pending`, owner and
    /// lease cleared and its attempt count unchanged, so a peer resumes it
    /// from its bookmark (a clustered shutdown). `false` = not released (not
    /// owned here, not running, or a backend without shards — the default).
    async fn release_shard(
        &self,
        run_id: &str,
        shard_id: &str,
        fence: Fence<'_>,
    ) -> Result<bool, HistoryError> {
        let _ = (run_id, shard_id, fence);
        Ok(false)
    }

    /// Sharded parents the cluster sweep cannot finalize because this binary
    /// cannot read their record (#1168, R30): a newer binary's. Default: none.
    fn sweep_blocked(&self) -> Vec<BlockedParent> {
        Vec::new()
    }

    /// Aggregate shard status counts for a run (drives parent-run finalization).
    /// Default: empty.
    async fn shard_progress(&self, run_id: &str) -> Result<ShardProgress, HistoryError> {
        let _ = run_id;
        Ok(ShardProgress::default())
    }

    /// Distinct run_ids for which THIS instance owns a `running` shard whose
    /// parent run has a pending cancellation request (F10). The claim loop fires
    /// each returned run's local shard tokens via
    /// [`Registry::cancel_run_shards`](crate::serve::registry::Registry::cancel_run_shards).
    /// Default: none (single-process / memory owns no cross-instance shards).
    async fn pending_shard_cancellations(&self) -> Result<Vec<String>, HistoryError> {
        Ok(Vec::new())
    }

    /// Sweep `sharded` parent runs whose shards are ALL terminal and finalize
    /// each to `Completed` (no failures) or `Failed`, stamping `finished_at`
    /// (F11). Recovers a parent that no shard task finalized inline (e.g. the
    /// coordinator crashed after the last shard completed elsewhere). Returns the
    /// number finalized. Status-fenced, so a concurrent inline finalize is a
    /// benign no-op and the run-finished metric is never double-counted. Default:
    /// nothing to finalize.
    async fn finalize_completed_sharded_parents(&self) -> Result<usize, HistoryError> {
        Ok(self
            .finalize_completed_sharded_parents_records()
            .await?
            .len())
    }

    /// [`finalize_completed_sharded_parents`](Self::finalize_completed_sharded_parents),
    /// returning the records this call finalized — the caller owns the
    /// completion side effects (callback, tenant accounting) a finalize that
    /// won the status fence must fire. Default: nothing to finalize.
    async fn finalize_completed_sharded_parents_records(
        &self,
    ) -> Result<Vec<RunRecord>, HistoryError> {
        Ok(Vec::new())
    }

    // ── queue_depth trigger edges (#789 SERVE-11) ────────────────────────────

    /// Record a rising crossing for `trigger`: when its edge is armed (or has
    /// never been seen), disarm it and return the next edge ordinal; when it is
    /// already disarmed (this or another instance fired the crossing), `None`.
    /// The ordinal is durable and shared, so a restart or a peer never reuses
    /// one. Default: unsupported.
    async fn trigger_edge_rise(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        let _ = trigger;
        Err(HistoryError::Backend(
            "this run-history backend does not support queue_depth trigger edges".into(),
        ))
    }

    /// The depth fell below the threshold: arm the edge again. Default:
    /// unsupported.
    async fn trigger_edge_rearm(&self, trigger: &str) -> Result<(), HistoryError> {
        let _ = trigger;
        Err(HistoryError::Backend(
            "this run-history backend does not support queue_depth trigger edges".into(),
        ))
    }

    /// Undo a rise whose fire did not commit, so the next poll retries the same
    /// ordinal. Only applies while `ordinal` is still the latest. Default:
    /// unsupported.
    async fn trigger_edge_retract(&self, trigger: &str, ordinal: u64) -> Result<(), HistoryError> {
        let _ = (trigger, ordinal);
        Err(HistoryError::Backend(
            "this run-history backend does not support queue_depth trigger edges".into(),
        ))
    }

    /// The ordinal of `trigger`'s latest crossing while its edge is disarmed
    /// (`None` when armed or never seen), so a watcher can re-fire a crossing
    /// whose fire was never confirmed. Default: unsupported.
    async fn trigger_edge_current(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        let _ = trigger;
        Err(HistoryError::Backend(
            "this run-history backend does not support queue_depth trigger edges".into(),
        ))
    }

    /// Record that the crossing `ordinal` of `trigger` was submitted: it is
    /// settled, and no watcher re-fires it after a restart (#1168, CORE-R19).
    /// Applies only while `ordinal` is still the latest crossing. Default:
    /// unsupported.
    async fn trigger_edge_confirm(&self, trigger: &str, ordinal: u64) -> Result<(), HistoryError> {
        let _ = (trigger, ordinal);
        Err(HistoryError::Backend(
            "this run-history backend does not support queue_depth trigger edges".into(),
        ))
    }

    /// The ordinal of `trigger`'s latest crossing when its edge is disarmed and
    /// that crossing was not confirmed: the one a watcher must (re-)fire under
    /// its stable key. `None` when armed, settled or never seen (#1168,
    /// CORE-R19). Default: unsupported.
    async fn trigger_edge_pending(&self, trigger: &str) -> Result<Option<u64>, HistoryError> {
        let _ = trigger;
        Err(HistoryError::Backend(
            "this run-history backend does not support queue_depth trigger edges".into(),
        ))
    }

    // ── Sealed secret params of a clustered run (#956) ───────────────────────

    /// Store the vault-sealed `secret: true` param values of `run_id`, outside
    /// its record body. Default: unsupported, so a backend that cannot keep
    /// them refuses the run instead of dropping them.
    async fn run_secrets_put(&self, run_id: &str, sealed: &str) -> Result<(), HistoryError> {
        let _ = (run_id, sealed);
        Err(HistoryError::Backend(
            "this run-history backend does not store sealed secret params".into(),
        ))
    }

    /// Append policy `record` (#1043) as version `record.version` of
    /// `record.scope`. Returns `false` — and stores nothing — when that
    /// version already exists: another change landed first, so a caller
    /// built on an older base must re-plan. Default: unsupported.
    async fn policy_version_insert(
        &self,
        record: &policies::PolicyVersionRecord,
    ) -> Result<bool, HistoryError> {
        let _ = record;
        Err(HistoryError::Backend(
            "this run-history backend does not store policy versions".into(),
        ))
    }

    /// The newest `limit` versions of `scope`, newest first (`0` = every
    /// version). Default: none.
    async fn policy_versions(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<policies::PolicyVersionRecord>, HistoryError> {
        let _ = (scope, limit);
        Ok(Vec::new())
    }

    /// One version of `scope`. Default: none.
    async fn policy_version_get(
        &self,
        scope: &str,
        version: u32,
    ) -> Result<Option<policies::PolicyVersionRecord>, HistoryError> {
        let _ = (scope, version);
        Ok(None)
    }

    /// Delete every version of `scope` (a deleted tenant). Returns how many.
    /// Default: none stored, none deleted.
    async fn policy_versions_delete(&self, scope: &str) -> Result<u64, HistoryError> {
        let _ = scope;
        Ok(0)
    }

    /// Grant up to `want` (records, bytes) of `run_id`'s run budget, capped
    /// at `max` (`None` = no ceiling), atomically across every process that
    /// shares this history: the ledger of a sharded run's budget. Returns
    /// this grant and the run's granted totals. Default: unsupported, so a
    /// sharded budgeted run refuses its pages rather than over-spend.
    async fn budget_grant(
        &self,
        run_id: &str,
        want: (u64, u64),
        max: (Option<u64>, Option<u64>),
    ) -> Result<faucet_core::BudgetGrant, HistoryError> {
        let _ = (run_id, want, max);
        Err(HistoryError::Backend(
            "this run-history backend does not keep run budgets".into(),
        ))
    }

    /// Return allowance `run_id`'s budget granted but nobody spent.
    /// Default: inert.
    async fn budget_give_back(
        &self,
        run_id: &str,
        records: u64,
        bytes: u64,
    ) -> Result<(), HistoryError> {
        let _ = (run_id, records, bytes);
        Ok(())
    }

    /// The (records, bytes) granted against `run_id`'s budget, if it has a
    /// ledger. Granted, not landed: a shard's unspent allowance counts until
    /// it is given back. Default: none.
    async fn budget_spent(&self, run_id: &str) -> Result<Option<(u64, u64)>, HistoryError> {
        let _ = run_id;
        Ok(None)
    }

    /// The sealed secret params of `run_id`, if still stored. Default: none.
    async fn run_secrets_get(&self, run_id: &str) -> Result<Option<String>, HistoryError> {
        let _ = run_id;
        Ok(None)
    }

    /// Delete the sealed secret params of `run_id`. Default: inert.
    async fn run_secrets_delete(&self, run_id: &str) -> Result<(), HistoryError> {
        let _ = run_id;
        Ok(())
    }

    /// Delete the sealed secret params of every terminal run, and of any run
    /// with no record [`RUN_SECRETS_ORPHAN_GRACE`] after they were stored (a
    /// submit that failed between the two writes). Returns how many were
    /// deleted. Default: inert.
    async fn run_secrets_purge_terminal(&self) -> Result<usize, HistoryError> {
        Ok(0)
    }

    // ── Audit log (RBAC, #205) ───────────────────────────────────────────────

    /// Append one audit record. Best-effort but visible: the caller logs a
    /// warning on failure (audit writes must never silently vanish, and must
    /// never fail the underlying action). Default: no-op — overridden by the
    /// memory + SQL backends.
    async fn record_audit(&self, entry: &AuditEntry) -> Result<(), HistoryError> {
        let _ = entry;
        Ok(())
    }

    /// Most-recent audit records matching `filter`, newest first. Default: empty.
    async fn list_audit(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>, HistoryError> {
        let _ = filter;
        Ok(Vec::new())
    }

    /// How many `policy.denied` audit rows exist since `since` (for `tenant`
    /// when given), as `(total, submit_phase)` (#1190, SERVE-API-L15). Template
    /// parameter refusals are not data-flow decisions and are left out. The
    /// default lists the rows; the SQL backends count in the database.
    async fn policy_refusal_counts(
        &self,
        tenant: Option<&str>,
        since: DateTime<Utc>,
    ) -> Result<(usize, usize), HistoryError> {
        let entries = self
            .list_audit(&AuditFilter {
                action: Some("policy.denied".into()),
                tenant: tenant.map(str::to_string),
                since: Some(since),
                limit: usize::MAX / 2,
                ..Default::default()
            })
            .await?;
        let mut total = 0;
        let mut submit = 0;
        for e in entries
            .iter()
            .filter(|e| e.target.as_deref() != Some("template params"))
        {
            total += 1;
            let phase = e
                .detail
                .as_deref()
                .and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
                .and_then(|d| d.get("phase").and_then(|p| p.as_str().map(str::to_string)))
                .unwrap_or_else(|| {
                    if e.principal == "runtime" {
                        "runtime"
                    } else {
                        "submit"
                    }
                    .to_string()
                });
            if phase == "submit" {
                submit += 1;
            }
        }
        Ok((total, submit))
    }

    /// One audit record by id (#998); `None` once purged. Default: none.
    async fn get_audit(&self, id: &str) -> Result<Option<AuditEntry>, HistoryError> {
        let _ = id;
        Ok(None)
    }

    // ── Persistent run logs (#529) ────────────────────────────────────────────
    //
    // Durable, fetch-anytime logs for a completed run, so `GET
    // /v1/runs/{id}/logs?format=jsonl|text` works past the ephemeral SSE drain
    // window. Defaulted to inert so third-party impls are unaffected; implemented
    // by the memory + SQL backends and forwarded by the fallback wrapper. Purged
    // on their own retention window (`--log-retention-secs`), independent of run
    // records.

    /// Append a batch of captured log lines for a run (already redacted). A line
    /// with `seq == RUN_LOG_TRUNCATED_SEQ` marks a per-run cap truncation.
    /// Best-effort: failures are logged, never fatal. Default: no-op.
    async fn record_run_logs(
        &self,
        run_id: &str,
        lines: &[RunLogLine],
    ) -> Result<(), HistoryError> {
        let _ = (run_id, lines);
        Ok(())
    }

    /// A page of a run's persisted logs, oldest-first, `seq > after_seq`, capped
    /// at `limit`. Default: empty.
    async fn list_run_logs(
        &self,
        run_id: &str,
        after_seq: Option<u64>,
        limit: usize,
    ) -> Result<RunLogPage, HistoryError> {
        let _ = (run_id, after_seq, limit);
        Ok(RunLogPage::default())
    }

    /// Drop persisted log lines older than `older_than`. Returns the number
    /// removed. Independent of run-record retention. Default: nothing purged.
    async fn purge_run_logs(&self, older_than: Duration) -> Result<usize, HistoryError> {
        let _ = older_than;
        Ok(0)
    }

    // ── Log delivery (#806) ──────────────────────────────────────────────────
    //
    // The per-run delivery watermark the log shipper keeps. `record_run_logs`
    // creates/extends a run's row; the shipper claims a run (a lease, so one
    // cluster instance ships it), acknowledges batches and records failures.
    // Defaulted to inert; implemented by the memory + SQL backends and
    // forwarded by the fallback wrapper.

    /// Every run's delivery row; with `pending_only`, only runs with lines
    /// past their watermark.
    async fn log_ship_rows(&self, pending_only: bool) -> Result<Vec<LogShipRow>, HistoryError> {
        let _ = pending_only;
        Ok(Vec::new())
    }

    /// One run's delivery row.
    async fn log_ship_row(&self, run_id: &str) -> Result<Option<LogShipRow>, HistoryError> {
        let _ = run_id;
        Ok(None)
    }

    /// Take (or renew) the delivery lease on a run for this instance, unless
    /// another instance holds a live one.
    async fn log_ship_claim(&self, run_id: &str, ttl: Duration) -> Result<bool, HistoryError> {
        let _ = (run_id, ttl);
        Ok(false)
    }

    /// Advance the watermark after an acknowledged batch (lease-fenced, and
    /// only forward: a lower `delivered_seq` than the stored one is refused).
    async fn log_ship_ack(&self, run_id: &str, delivered_seq: u64) -> Result<bool, HistoryError> {
        let _ = (run_id, delivered_seq);
        Ok(false)
    }

    /// Record a failed export attempt (lease-fenced).
    async fn log_ship_fail(&self, run_id: &str, error: &str) -> Result<bool, HistoryError> {
        let _ = (run_id, error);
        Ok(false)
    }

    /// Give up this instance's lease on a run.
    async fn log_ship_release(&self, run_id: &str) -> Result<(), HistoryError> {
        let _ = run_id;
        Ok(())
    }

    /// Repair a delivery row whose stored sequences are unreadable, under this
    /// instance's lease: the delivery position moves to the newest buffered
    /// line (those lines are counted as dropped) and the highest captured
    /// sequence is recomputed. Default: nothing to repair.
    async fn log_ship_repair(&self, run_id: &str) -> Result<LogShipRepair, HistoryError> {
        let _ = run_id;
        Ok(LogShipRepair::default())
    }

    /// Delete and count unreadable persisted log lines under this instance's lease.
    /// Returns how many. Default: none.
    async fn delete_damaged_run_logs(&self, run_id: &str) -> Result<u64, HistoryError> {
        let _ = run_id;
        Ok(0)
    }

    /// Count `n` lines of a run as dropped before delivery.
    async fn log_ship_add_dropped(&self, run_id: &str, n: u64) -> Result<(), HistoryError> {
        let _ = (run_id, n);
        Ok(())
    }

    /// Remember that a run's failure / drop was notified.
    async fn log_ship_mark_notified(
        &self,
        run_id: &str,
        failure: bool,
        drop: bool,
    ) -> Result<(), HistoryError> {
        let _ = (run_id, failure, drop);
        Ok(())
    }

    /// Delete a run's delivery row.
    async fn log_ship_forget(&self, run_id: &str) -> Result<(), HistoryError> {
        let _ = run_id;
        Ok(())
    }

    /// Record that this instance has persisted every line it captured for
    /// `run_id` with a key up to `through` (#862 M-099). `record_run_logs`
    /// advances it with each batch; the log writer also advances it while the
    /// run is quiet, so a run another instance logs to keeps shipping.
    async fn log_ship_writer_mark(&self, run_id: &str, through: u64) -> Result<(), HistoryError> {
        let _ = (run_id, through);
        Ok(())
    }

    /// This instance has nothing more to persist for `run_id`.
    async fn log_ship_writer_done(&self, run_id: &str) -> Result<(), HistoryError> {
        let _ = run_id;
        Ok(())
    }

    /// The lowest persisted watermark among the instances still writing
    /// `run_id` (marked within `stale_after`). Delivery is acknowledged only up
    /// to it, so a line another instance persists late is never below the
    /// delivered watermark. `None`: no instance is writing.
    async fn log_ship_writer_floor(
        &self,
        run_id: &str,
        stale_after: Duration,
    ) -> Result<Option<u64>, HistoryError> {
        let _ = (run_id, stale_after);
        Ok(None)
    }

    /// Count and size of a run's persisted lines with `after < seq <= through`.
    async fn run_log_stats(
        &self,
        run_id: &str,
        after: Option<u64>,
        through: Option<u64>,
    ) -> Result<RunLogStats, HistoryError> {
        let _ = (run_id, after, through);
        Ok(RunLogStats::default())
    }

    /// Delete a run's persisted lines with `seq <= through`.
    async fn delete_run_logs_through(
        &self,
        run_id: &str,
        through: u64,
    ) -> Result<usize, HistoryError> {
        let _ = (run_id, through);
        Ok(0)
    }

    // ── Data Movement Catalog (#279) ─────────────────────────────────────────
    //
    // Accumulating, cross-run picture of every dataset a pipeline touches:
    // identity, schema timeline, volume/freshness stats, lineage edges. All
    // defaulted to inert so third-party `RunHistory` impls are unaffected;
    // implemented by the memory + SQL backends and forwarded by the fallback
    // wrapper. Catalog rows are deliberately NOT purged by `purge_expired` —
    // the accumulated history is the point (only per-dataset stats are capped,
    // at [`catalog::STATS_RETAIN`]).

    /// Fold one run's catalog update (two dataset observations + the lineage
    /// edge between them) into the store. Idempotent-ish last-write-wins per
    /// dataset/edge, so concurrent cluster instances converge. Default: no-op.
    async fn catalog_record(&self, update: &catalog::CatalogUpdate) -> Result<(), HistoryError> {
        let _ = update;
        Ok(())
    }

    /// [`catalog_lineage`](Self::catalog_lineage) that also says how many
    /// unreadable edges the slice left out. Default: none were.
    async fn catalog_lineage_report(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<catalog::LineageReport, HistoryError> {
        Ok(catalog::LineageReport {
            edges: self.catalog_lineage(root, depth).await?,
            skipped: 0,
        })
    }

    /// [`catalog_lineage_report`](Self::catalog_lineage_report) with every
    /// writer's column-lineage facet, which the external views strip: the read
    /// impact analysis needs. The default is the report itself (a backend with
    /// no per-writer facets has nothing to strip), so implementors outside the
    /// memory and SQL backends keep compiling.
    async fn catalog_lineage_full(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<catalog::LineageReport, HistoryError> {
        self.catalog_lineage_report(root, depth).await
    }

    /// List catalogued datasets, filtered + keyset-paginated
    /// (`last_seen DESC, id DESC`). Default: empty.
    async fn catalog_list_datasets(
        &self,
        filter: &catalog::CatalogListFilter,
    ) -> Result<catalog::CatalogDatasetPage, HistoryError> {
        let _ = filter;
        Ok(catalog::CatalogDatasetPage {
            datasets: Vec::new(),
            next_cursor: None,
            total: None,
        })
    }

    /// One dataset's full detail: current schema, schema timeline, recent
    /// volume points, and upstream/downstream edges. Default: `None`.
    async fn catalog_get_dataset(
        &self,
        id: &str,
    ) -> Result<Option<catalog::CatalogDatasetDetail>, HistoryError> {
        let _ = id;
        Ok(None)
    }

    /// The lineage edge graph — everything, or a depth-bounded slice around
    /// `root` (a dataset id). Default: empty.
    async fn catalog_lineage(
        &self,
        root: Option<&str>,
        depth: u32,
    ) -> Result<Vec<catalog::CatalogLineageEdge>, HistoryError> {
        let _ = (root, depth);
        Ok(Vec::new())
    }

    /// Append one run's column profile for `dataset_id` (#708), keeping the
    /// newest [`catalog::PROFILE_RETAIN`]. Default: no-op.
    async fn catalog_record_profile(
        &self,
        dataset_id: &str,
        record: &catalog::CatalogProfileRecord,
    ) -> Result<(), HistoryError> {
        let _ = (dataset_id, record);
        Ok(())
    }

    /// The most recent column profiles of a dataset, newest first, at most
    /// `limit`. Default: empty.
    async fn catalog_profile_history(
        &self,
        dataset_id: &str,
        limit: usize,
    ) -> Result<Vec<catalog::CatalogProfileRecord>, HistoryError> {
        let _ = (dataset_id, limit);
        Ok(Vec::new())
    }

    /// Merge an owners / consumers annotation into a catalogued dataset (#707).
    /// Returns `Ok(false)` when no dataset has that id (nothing is created —
    /// a dataset exists once a run has observed it). Default: `Ok(false)`.
    async fn catalog_annotate(
        &self,
        dataset_id: &str,
        annotation: &catalog::CatalogAnnotation,
    ) -> Result<bool, HistoryError> {
        let _ = (dataset_id, annotation);
        Ok(false)
    }

    /// Remove everything the catalog recorded for pipelines whose name starts
    /// with `prefix` (a tenant's `{tenant}::` namespace) and for the runs in
    /// `runs`: their lineage edges, config snapshots, profiles and volume
    /// points, plus every dataset no other pipeline touches (#789 SERVE-51).
    /// Default: nothing recorded, nothing removed.
    async fn catalog_purge(
        &self,
        prefix: &str,
        runs: &[String],
    ) -> Result<catalog::CatalogPurgeReport, HistoryError> {
        let _ = (prefix, runs);
        Ok(catalog::CatalogPurgeReport::default())
    }

    /// Record the latest resolved+expanded config snapshot for a pipeline
    /// (#374). Latest-wins per pipeline (upsert). Best-effort at the call site —
    /// recording never fails a run. Default: no-op.
    async fn catalog_record_config_snapshot(
        &self,
        snapshot: &catalog::ConfigSnapshot,
    ) -> Result<(), HistoryError> {
        let _ = snapshot;
        Ok(())
    }

    /// The most recently recorded config snapshot for `pipeline`, or `None` if
    /// nothing has been recorded yet (a first `faucet plan --diff`). Default:
    /// `None`.
    async fn catalog_last_config_snapshot(
        &self,
        pipeline: &str,
    ) -> Result<Option<catalog::ConfigSnapshot>, HistoryError> {
        let _ = pipeline;
        Ok(None)
    }

    // ── Local sink output ledger (#587) ──────────────────────────────────────
    //
    // One row per concrete local file a sink opened, so the retention GC can
    // delete **only** files faucet recorded as its own — never a glob, never a
    // directory. Defaulted inert (like the catalog methods) so a third-party
    // `RunHistory` impl is unaffected; implemented by the memory + SQL backends
    // and forwarded by the fallback wrapper.
    //
    // These rows are NOT purged by run retention. They are the provenance the
    // GC works from, and a row deliberately outlives its file: after the file is
    // deleted the row stays, marked `deleted_at`, which is what renders the
    // output as *expired* instead of as a dangling path.

    /// Record (or refresh) the ledger row for one local output. Upsert by path:
    /// a re-run that rewrites the same file updates its row rather than
    /// duplicating it, and must keep the sticky first-open fields
    /// (`first_written_at`, `pre_existing`) — see
    /// [`LocalOutputRecord::observe`](crate::local_outputs::LocalOutputRecord::observe).
    /// Default: inert.
    async fn local_output_record(
        &self,
        obs: &crate::local_outputs::LocalOutputObservation,
    ) -> Result<(), HistoryError> {
        let _ = obs;
        Ok(())
    }

    /// Ledger rows matching `filter`, newest write first. Default: empty.
    async fn local_output_list(
        &self,
        filter: &crate::local_outputs::LocalOutputFilter,
    ) -> Result<Vec<crate::local_outputs::LocalOutputRecord>, HistoryError> {
        let _ = filter;
        Ok(Vec::new())
    }

    /// One ledger row by id, deleted rows included (the console needs to render
    /// an expired output, and a single-output cleanup needs to explain that the
    /// file is already gone). Default: `None`.
    async fn local_output_get(
        &self,
        id: &str,
    ) -> Result<Option<crate::local_outputs::LocalOutputRecord>, HistoryError> {
        let _ = id;
        Ok(None)
    }

    /// Mark a row's file deleted, recording when and how many bytes were
    /// reclaimed. Returns whether a row was updated. Default: `false`.
    async fn local_output_mark_deleted(
        &self,
        id: &str,
        at: DateTime<Utc>,
        bytes: u64,
    ) -> Result<bool, HistoryError> {
        let _ = (id, at, bytes);
        Ok(false)
    }

    // ── Change requests (#703) ───────────────────────────────────────────────
    //
    // Plan → approve → run. A request lives in shared history so any cluster
    // instance may approve or execute it; never purged by run retention (the
    // audit trail of who approved what outlives the run). Defaulted so a
    // third-party `RunHistory` impl is unaffected — but a server on such a
    // backend refuses to create requests rather than silently dropping them.

    /// Insert or replace a change request (by id). Default: unsupported.
    async fn change_upsert(
        &self,
        change: &crate::serve::changes::ChangeRequest,
    ) -> Result<(), HistoryError> {
        let _ = change;
        Err(HistoryError::Backend(
            "this run-history backend does not support change requests".into(),
        ))
    }

    /// Write `change` only if the stored request is still in status `from`
    /// (compare-and-set on the status). `Ok(false)` = someone else moved it
    /// first. The default reads then writes, which is not atomic; the built-in
    /// backends override it.
    async fn change_transition(
        &self,
        change: &crate::serve::changes::ChangeRequest,
        from: crate::serve::changes::ChangeStatus,
    ) -> Result<bool, HistoryError> {
        match self.change_get(&change.id).await? {
            Some(cur) if cur.status == from => {
                self.change_upsert(change).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Write `change` only if the stored request is still exactly `before`,
    /// the version the caller read — so two approvals recorded on different
    /// instances cannot both land, one dropping the other. `Ok(false)` =
    /// someone else wrote it first. The default compares status and
    /// `updated_at` after a read, which is not atomic; the built-in backends
    /// override it.
    async fn change_transition_from(
        &self,
        change: &crate::serve::changes::ChangeRequest,
        before: &crate::serve::changes::ChangeRequest,
    ) -> Result<bool, HistoryError> {
        match self.change_get(&change.id).await? {
            Some(cur) if cur.status == before.status && cur.updated_at == before.updated_at => {
                self.change_upsert(change).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// One change request by id. Default: `None`.
    async fn change_get(
        &self,
        id: &str,
    ) -> Result<Option<crate::serve::changes::ChangeRequest>, HistoryError> {
        let _ = id;
        Ok(None)
    }

    /// Change requests matching `filter`, newest first, at most `filter.limit`
    /// (backend default when `0`). Default: empty.
    async fn change_list(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> Result<Vec<crate::serve::changes::ChangeRequest>, HistoryError> {
        let _ = filter;
        Ok(Vec::new())
    }

    /// How many change requests match `filter` per status, ignoring its
    /// limit (#998). The default counts an unbounded [`change_list`](Self::change_list);
    /// the built-in backends count in one query.
    async fn change_counts(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> Result<StatusCounts, HistoryError> {
        let mut all = filter.clone();
        all.limit = usize::MAX;
        let mut counts = StatusCounts::new();
        for c in self.change_list(&all).await? {
            *counts.entry(c.status.as_str().to_string()).or_default() += 1;
        }
        Ok(counts)
    }

    // ── Tenants (#709) ───────────────────────────────────────────────────────
    //
    // Multi-tenant embedded integrations: tenants, their sealed connections,
    // single-use hosted-OAuth sessions, the run → tenant mapping and the
    // ledger of state keys a tenant's runs used. Never purged by run
    // retention. Defaulted so a third-party `RunHistory` impl is unaffected —
    // a server on such a backend refuses to create tenants rather than
    // silently dropping them.

    /// Insert or replace a tenant (by id). Default: unsupported.
    async fn tenant_upsert(&self, tenant: &tenants::TenantRecord) -> Result<(), HistoryError> {
        let _ = tenant;
        Err(HistoryError::Backend(
            "this run-history backend does not support tenants".into(),
        ))
    }

    /// Insert a tenant only when no tenant with its id exists; returns
    /// whether it was inserted. A create must never overwrite a tenant a
    /// concurrent create made (#1168 R263). The default reads then writes
    /// (not atomic); the built-in backends insert in one step.
    async fn tenant_insert(&self, tenant: &tenants::TenantRecord) -> Result<bool, HistoryError> {
        if self.tenant_get(&tenant.id).await?.is_some() {
            return Ok(false);
        }
        self.tenant_upsert(tenant).await?;
        Ok(true)
    }

    /// Replace tenant `expected.id` with `new` only while the stored record
    /// is still exactly `expected`; returns whether it was replaced. The
    /// default reads then writes (not atomic); the built-in backends compare
    /// and write in one step.
    async fn tenant_replace(
        &self,
        expected: &tenants::TenantRecord,
        new: &tenants::TenantRecord,
    ) -> Result<bool, HistoryError> {
        match self.tenant_get(&expected.id).await? {
            Some(current) if current == *expected => {
                self.tenant_upsert(new).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// One tenant by id. Default: `None`.
    async fn tenant_get(&self, id: &str) -> Result<Option<tenants::TenantRecord>, HistoryError> {
        let _ = id;
        Ok(None)
    }

    /// Every tenant, ordered by id. Default: empty.
    async fn tenant_list(&self) -> Result<Vec<tenants::TenantRecord>, HistoryError> {
        Ok(Vec::new())
    }

    /// Delete a tenant with its connections, connect sessions, run mappings
    /// and state ledger. Run records themselves are deleted by the caller
    /// (a running run must not be removed). Returns whether it existed.
    /// Default: `false`.
    async fn tenant_delete(&self, id: &str) -> Result<bool, HistoryError> {
        let _ = id;
        Ok(false)
    }

    /// Insert or replace a connection (by tenant + name). Default: unsupported.
    async fn connection_upsert(
        &self,
        connection: &tenants::ConnectionRecord,
    ) -> Result<(), HistoryError> {
        let _ = connection;
        Err(HistoryError::Backend(
            "this run-history backend does not support tenant connections".into(),
        ))
    }

    /// Replace a connection only if its stored `updated_at` still equals
    /// `expected_updated_at` — the compare-and-set two holders of one rotated
    /// refresh token write through (#789 SERVE-16). `false` when the record
    /// changed or is gone. Default: read, compare, upsert (not atomic).
    async fn connection_replace(
        &self,
        connection: &tenants::ConnectionRecord,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, HistoryError> {
        match self
            .connection_get(&connection.tenant, &connection.name)
            .await?
        {
            Some(cur) if cur.updated_at == expected_updated_at => {
                self.connection_upsert(connection).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Insert a connection only when its tenant exists and no connection has
    /// its name; returns whether it was inserted. The built-in backends
    /// decide in one statement that waits on a concurrent tenant delete.
    /// Default: read, check, upsert (not atomic).
    async fn connection_insert_new(
        &self,
        connection: &tenants::ConnectionRecord,
    ) -> Result<bool, HistoryError> {
        if self.tenant_get(&connection.tenant).await?.is_none()
            || self
                .connection_get(&connection.tenant, &connection.name)
                .await?
                .is_some()
        {
            return Ok(false);
        }
        self.connection_upsert(connection).await?;
        Ok(true)
    }

    /// Insert or replace a connection only while its tenant exists; returns
    /// whether it was written. The built-in backends decide in one statement
    /// that waits on a concurrent tenant delete. Default: read, check,
    /// upsert (not atomic).
    async fn connection_upsert_in_tenant(
        &self,
        connection: &tenants::ConnectionRecord,
    ) -> Result<bool, HistoryError> {
        if self.tenant_get(&connection.tenant).await?.is_none() {
            return Ok(false);
        }
        self.connection_upsert(connection).await?;
        Ok(true)
    }

    /// One connection. Default: `None`.
    async fn connection_get(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<Option<tenants::ConnectionRecord>, HistoryError> {
        let _ = (tenant, name);
        Ok(None)
    }

    /// A tenant's connections, ordered by name. Default: empty.
    async fn connection_list(
        &self,
        tenant: &str,
    ) -> Result<Vec<tenants::ConnectionRecord>, HistoryError> {
        let _ = tenant;
        Ok(Vec::new())
    }

    /// Connections across every tenant as `(active, needs_reauth)` (#1190,
    /// SERVE-API-L16). The default walks every tenant; the SQL backends count
    /// in one grouped statement.
    async fn connection_status_counts(&self) -> Result<(u64, u64), HistoryError> {
        let (mut active, mut reauth) = (0u64, 0u64);
        for t in self.tenant_list().await? {
            for c in self.connection_list(&t.id).await? {
                match c.status {
                    tenants::ConnectionStatus::Active => active += 1,
                    tenants::ConnectionStatus::NeedsReauth => reauth += 1,
                }
            }
        }
        Ok((active, reauth))
    }

    /// Delete one connection. Returns whether it existed. Default: `false`.
    async fn connection_delete(&self, tenant: &str, name: &str) -> Result<bool, HistoryError> {
        let _ = (tenant, name);
        Ok(false)
    }

    /// Store a pending connect session, dropping sessions that have already
    /// expired. Default: unsupported.
    async fn connect_session_put(
        &self,
        session: &tenants::ConnectSession,
    ) -> Result<(), HistoryError> {
        let _ = session;
        Err(HistoryError::Backend(
            "this run-history backend does not support connect sessions".into(),
        ))
    }

    /// Take (read and delete, atomically) the session for an OAuth `state`.
    /// A second take of the same state returns `None`, so a callback URL can
    /// be used once. Expiry is the caller's check. Default: `None`.
    async fn connect_session_take(
        &self,
        state: &str,
    ) -> Result<Option<tenants::ConnectSession>, HistoryError> {
        let _ = state;
        Ok(None)
    }

    /// Record that `run_id` belongs to `tenant`, so a run listing can filter
    /// by it. Default: inert.
    async fn tenant_run_link(&self, run_id: &str, tenant: &str) -> Result<(), HistoryError> {
        let _ = (run_id, tenant);
        Ok(())
    }

    /// Record a state key a tenant run used (idempotent). Default: inert.
    async fn tenant_state_ref_add(
        &self,
        state_ref: &tenants::TenantStateRef,
    ) -> Result<(), HistoryError> {
        let _ = state_ref;
        Ok(())
    }

    /// Every state key recorded for a tenant, ordered by key. Default: empty.
    async fn tenant_state_refs(
        &self,
        tenant: &str,
    ) -> Result<Vec<tenants::TenantStateRef>, HistoryError> {
        let _ = tenant;
        Ok(Vec::new())
    }

    /// Delete a change request by id (tenant deletion, #709). Returns
    /// whether it existed. Default: `false`.
    async fn change_delete(&self, id: &str) -> Result<bool, HistoryError> {
        let _ = id;
        Ok(false)
    }

    /// Delete the usage records of these runs (tenant deletion, #709).
    /// Returns how many were deleted. Default: `0`.
    async fn usage_delete_runs(&self, run_ids: &[String]) -> Result<usize, HistoryError> {
        let _ = run_ids;
        Ok(0)
    }

    /// Delete every usage record carrying `tenant` (tenant deletion, #709).
    /// Usage rows are keyed by invocation id, not the serve run id, so this —
    /// not [`usage_delete_runs`](Self::usage_delete_runs) — is what erases a
    /// tenant's usage. Default: `0`.
    async fn usage_delete_tenant(&self, tenant: &str) -> Result<usize, HistoryError> {
        let _ = tenant;
        Ok(0)
    }

    // ── Cost & usage accounting (#704) ───────────────────────────────────────
    //
    // One row per finished invocation: records, estimated bytes, round trips,
    // connector cost signals and the priced estimate. Append-only and, like
    // the catalog, never purged by run retention — a usage report over the
    // last quarter must not depend on the run-record window. Defaulted inert
    // so a third-party `RunHistory` impl is unaffected.

    /// Append one invocation's usage record. Default: inert.
    async fn usage_record(&self, record: &crate::usage::UsageRecord) -> Result<(), HistoryError> {
        let _ = record;
        Ok(())
    }

    /// Usage records matching `filter`, newest first, at most `filter.limit`
    /// (backend default when `0`). Default: empty.
    async fn usage_list(
        &self,
        filter: &crate::usage::UsageFilter,
    ) -> Result<Vec<crate::usage::UsageRecord>, HistoryError> {
        let _ = filter;
        Ok(Vec::new())
    }

    /// Fleet aggregates for `GET /v1/overview` (#1006). The default reads
    /// runs through [`list`](Self::list) and usage through
    /// [`usage_list`](Self::usage_list), at most
    /// [`overview::DEFAULT_SCAN_CAP`] each; the built-in backends aggregate in
    /// place.
    async fn overview_aggregates(
        &self,
        q: &overview::OverviewQuery,
    ) -> Result<overview::OverviewAggregates, HistoryError> {
        overview::aggregate_by_listing(self, q).await
    }

    // ── Pipeline-template registry (#444) ────────────────────────────────────
    //
    // Register-once / trigger-by-id storage for parameterized configs. Defaulted
    // inert (like the catalog methods) so a third-party `RunHistory` impl is
    // unaffected; implemented by the memory + SQL backends and forwarded by the
    // fallback wrapper. Template rows are NOT purged by run retention — a
    // template outlives the runs it produced, by design.

    /// Append a new version of a template, returning the stored record with the
    /// assigned `version`. Versioning is atomic per id: two concurrent registers
    /// produce two distinct versions, never a lost write. Default: unsupported.
    async fn template_register(
        &self,
        draft: &templates::TemplateDraft,
    ) -> Result<templates::TemplateRecord, HistoryError> {
        let _ = draft;
        Err(HistoryError::Backend(
            "this run-history backend does not support the pipeline-template registry".into(),
        ))
    }

    /// One template version — the latest when `version` is `None`. Default: none.
    async fn template_get(
        &self,
        id: &str,
        version: Option<u32>,
    ) -> Result<Option<templates::TemplateRecord>, HistoryError> {
        let _ = (id, version);
        Ok(None)
    }

    /// The latest version of every registered template, newest-registered first.
    /// Default: empty.
    async fn template_list(&self) -> Result<Vec<templates::TemplateSummary>, HistoryError> {
        Ok(Vec::new())
    }

    /// Every stored version number for one id, newest first. Default: empty.
    async fn template_versions(&self, id: &str) -> Result<Vec<u32>, HistoryError> {
        let _ = id;
        Ok(Vec::new())
    }

    /// Delete one version (`Some`) or every version (`None`) of a template.
    /// Returns how many rows were removed. Implementations must also drop any
    /// named-channel pointer aimed at a deleted version, so a channel never
    /// dangles. Default: 0.
    async fn template_delete(&self, id: &str, version: Option<u32>) -> Result<usize, HistoryError> {
        let _ = (id, version);
        Ok(0)
    }

    /// Delete one version for retention pruning, unless a channel, the
    /// launched version or the rollback target names it. The check runs
    /// atomically with the delete, so a promotion or launch that commits after
    /// pruning read its protected set keeps the version instead of being
    /// cascaded away (#1168 R234). Returns whether the version was deleted.
    /// Default: an unconditional [`template_delete`](Self::template_delete).
    async fn template_prune_version(&self, id: &str, version: u32) -> Result<bool, HistoryError> {
        Ok(self.template_delete(id, Some(version)).await? > 0)
    }

    /// Point a named channel (`dev`, `prod`, …) at an existing version, moving it
    /// if it was already set. `latest` is derived from the version list and never
    /// stored, so callers reject it before reaching here. Default: unsupported.
    ///
    /// With `evidence`, the version's results are re-read in the same
    /// transaction and the move is refused with
    /// [`HistoryError::StaleEvidence`] unless that result still decides it.
    async fn template_set_tag(
        &self,
        id: &str,
        tag: &str,
        version: u32,
        evidence: Option<&templates::EvidenceClaim>,
    ) -> Result<(), HistoryError> {
        let _ = (id, tag, version, evidence);
        Err(HistoryError::Backend(
            "this run-history backend does not support pipeline-template channels".into(),
        ))
    }

    /// Every stored channel pointer for a template (`{tag: version}`), excluding
    /// the derived `latest`. Default: empty.
    async fn template_tags(&self, id: &str) -> Result<BTreeMap<String, u32>, HistoryError> {
        let _ = id;
        Ok(BTreeMap::new())
    }

    /// Every stored channel pointer with the evidence it moved on. Default:
    /// [`template_tags`](Self::template_tags) without evidence.
    async fn template_tag_records(
        &self,
        id: &str,
    ) -> Result<Vec<templates::TagRecord>, HistoryError> {
        Ok(self
            .template_tags(id)
            .await?
            .into_iter()
            .map(|(tag, version)| templates::TagRecord {
                tag,
                version,
                evidence: None,
            })
            .collect())
    }

    /// Remove one channel pointer. Returns whether it existed. Default: `false`.
    async fn template_delete_tag(&self, id: &str, tag: &str) -> Result<bool, HistoryError> {
        let _ = (id, tag);
        Ok(false)
    }

    /// Append a launch to the template's log, making `version` the new `stable`.
    /// Returns the assigned sequence number, or `None` when `version` is already
    /// stable (a re-launch is a no-op, which keeps `previous` meaningful rather
    /// than letting it degrade into a duplicate of `stable`). Default:
    /// unsupported.
    ///
    /// With `evidence`, checked against the version's results in the same
    /// transaction as [`template_set_tag`](Self::template_set_tag) does.
    async fn template_launch(
        &self,
        id: &str,
        version: u32,
        launched_by: Option<&str>,
        evidence: Option<&templates::EvidenceClaim>,
    ) -> Result<Option<u32>, HistoryError> {
        self.template_launch_expecting(id, version, launched_by, evidence, None)
            .await
    }

    /// [`template_launch`](Self::template_launch), made only while the live
    /// version is `expect_stable` (`Some(None)`: nothing launched yet), checked
    /// in the same transaction as the append; a mismatch is
    /// [`HistoryError::LaunchRaced`]. `None` checks nothing. A version that is
    /// already stable is still a no-op. Default: unsupported.
    async fn template_launch_expecting(
        &self,
        id: &str,
        version: u32,
        launched_by: Option<&str>,
        evidence: Option<&templates::EvidenceClaim>,
        expect_stable: Option<Option<u32>>,
    ) -> Result<Option<u32>, HistoryError> {
        let _ = (id, version, launched_by, evidence, expect_stable);
        Err(HistoryError::Backend(
            "this run-history backend does not support pipeline-template launches".into(),
        ))
    }

    /// The template's launch log, **newest first**. Drives `stable` / `previous`,
    /// the derived template status, and the launch audit trail. Default: empty.
    async fn template_launches(
        &self,
        id: &str,
    ) -> Result<Vec<templates::LaunchRecord>, HistoryError> {
        let _ = id;
        Ok(Vec::new())
    }

    /// Set (`Some`) or clear (`None`) the template's deprecation marker — the only
    /// stored part of the lifecycle status. Default: unsupported.
    async fn template_set_deprecation(
        &self,
        id: &str,
        record: Option<&templates::DeprecationRecord>,
    ) -> Result<(), HistoryError> {
        let _ = (id, record);
        Err(HistoryError::Backend(
            "this run-history backend does not support pipeline-template deprecation".into(),
        ))
    }

    /// The template's deprecation marker, if it is deprecated. Default: `None`.
    async fn template_deprecation(
        &self,
        id: &str,
    ) -> Result<Option<templates::DeprecationRecord>, HistoryError> {
        let _ = id;
        Ok(None)
    }

    /// Set (`Some`) or clear (`None`) one version's deprecation marker (#697).
    /// Default: unsupported.
    async fn template_set_version_deprecation(
        &self,
        id: &str,
        version: u32,
        record: Option<&templates::DeprecationRecord>,
    ) -> Result<(), HistoryError> {
        let _ = (id, version, record);
        Err(HistoryError::Backend(
            "this run-history backend does not support deprecating a template version".into(),
        ))
    }

    /// Every individually deprecated version of the template. Default: none.
    async fn template_version_deprecations(
        &self,
        id: &str,
    ) -> Result<Vec<templates::VersionDeprecation>, HistoryError> {
        let _ = id;
        Ok(Vec::new())
    }

    /// Record one test-bundle run on a template version (#856), keeping the
    /// newest [`templates::RESULTS_RETAIN`] per version. Deleting the version
    /// or the template removes its results. Default: unsupported.
    async fn template_record_test(
        &self,
        result: &templates::TemplateTestResult,
    ) -> Result<(), HistoryError> {
        let _ = result;
        Err(HistoryError::Backend(
            "this run-history backend does not record template test results".into(),
        ))
    }

    /// Recorded test-bundle runs of a template, newest first — of one version
    /// when `version` is set — at most `limit`. Default: none.
    async fn template_test_results(
        &self,
        id: &str,
        version: Option<u32>,
        limit: usize,
    ) -> Result<Vec<templates::TemplateTestResult>, HistoryError> {
        let _ = (id, version, limit);
        Ok(Vec::new())
    }

    /// A small server-wide setting (#856: the faucet release line templates
    /// were last revalidated under). Default: none.
    async fn meta_get(&self, key: &str) -> Result<Option<String>, HistoryError> {
        let _ = key;
        Ok(None)
    }

    /// Set `key` to `value` only while it still holds `expected` (`None` =
    /// unset); returns whether this call set it. Default: unsupported.
    async fn meta_compare_and_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
    ) -> Result<bool, HistoryError> {
        let _ = (key, expected, value);
        Err(HistoryError::Backend(
            "this run-history backend does not store server settings".into(),
        ))
    }

    /// The settings whose key starts with `prefix`, with when each was last
    /// written. Default: none (a backend without settings has none).
    async fn meta_list(&self, prefix: &str) -> Result<Vec<(String, DateTime<Utc>)>, HistoryError> {
        let _ = prefix;
        Ok(Vec::new())
    }

    /// Remove a server-wide setting; a missing one is not an error.
    /// Default: unsupported.
    async fn meta_delete(&self, key: &str) -> Result<(), HistoryError> {
        let _ = key;
        Err(HistoryError::Backend(
            "this run-history backend does not store server settings".into(),
        ))
    }

    /// Store a server-wide setting. Default: unsupported.
    async fn meta_put(&self, key: &str, value: &str) -> Result<(), HistoryError> {
        let _ = (key, value);
        Err(HistoryError::Backend(
            "this run-history backend does not store server settings".into(),
        ))
    }

    /// Store a new schedule (#1044); `false` when one with its name already
    /// exists (nothing is written). Default: unsupported.
    async fn schedule_insert(
        &self,
        schedule: &schedules::ScheduleRecord,
    ) -> Result<bool, HistoryError> {
        let _ = schedule;
        Err(HistoryError::Backend(
            "this run-history backend does not store schedules".into(),
        ))
    }

    /// Replace schedule `expected` with `new` only while the stored record is
    /// still exactly `expected`; returns whether it was replaced. The default
    /// is unsupported; the built-in backends compare and write in one step.
    async fn schedule_replace(
        &self,
        expected: &schedules::ScheduleRecord,
        new: &schedules::ScheduleRecord,
    ) -> Result<bool, HistoryError> {
        let _ = (expected, new);
        Err(HistoryError::Backend(
            "this run-history backend does not store schedules".into(),
        ))
    }

    /// One schedule by name. Default: `None`.
    async fn schedule_get(
        &self,
        name: &str,
    ) -> Result<Option<schedules::ScheduleRecord>, HistoryError> {
        let _ = name;
        Ok(None)
    }

    /// Every stored schedule, ordered by name. Default: empty.
    async fn schedule_list(&self) -> Result<Vec<schedules::ScheduleRecord>, HistoryError> {
        Ok(Vec::new())
    }

    /// One change stamp per stored schedule, `(name, stamp)` sorted by name,
    /// without reading any body: the stamp moves whenever the row is replaced
    /// (#1190, SERVE-AUTO-L11). `None` when the backend keeps none, and the
    /// caller reads the list.
    async fn schedule_stamps(&self) -> Result<Option<Vec<(String, String)>>, HistoryError> {
        Ok(None)
    }

    /// [`schedule_list`](Self::schedule_list) where a row that does not decode
    /// (a newer release's field, damage) is reported beside the rows that do,
    /// instead of failing the whole read (#1190, SERVE-HIST-M2). Default: the
    /// strict list with none unreadable.
    async fn schedule_list_lenient(
        &self,
    ) -> Result<Lenient<schedules::ScheduleRecord>, HistoryError> {
        Ok(Lenient::all(self.schedule_list().await?))
    }

    /// [`feed_list`](Self::feed_list) with the same leniency.
    async fn feed_list_lenient(&self) -> Result<Lenient<feeds::FeedRecord>, HistoryError> {
        Ok(Lenient::all(self.feed_list().await?))
    }

    /// [`feed_token_list`](Self::feed_token_list) with the same leniency. The
    /// per-feed form is always strict (its caller needs that feed's tokens).
    async fn feed_token_list_lenient(
        &self,
        feed: Option<&str>,
    ) -> Result<Lenient<feeds::FeedTokenRecord>, HistoryError> {
        Ok(Lenient::all(self.feed_token_list(feed).await?))
    }

    /// [`tenant_list`](Self::tenant_list) with the same leniency.
    async fn tenant_list_lenient(&self) -> Result<Lenient<tenants::TenantRecord>, HistoryError> {
        Ok(Lenient::all(self.tenant_list().await?))
    }

    /// Delete a schedule; returns whether it existed. Default: `false`.
    async fn schedule_delete(&self, name: &str) -> Result<bool, HistoryError> {
        let _ = name;
        Ok(false)
    }

    /// Delete schedule `name` only while its stored record is still the one
    /// with this `id` and `revision`: a schedule edited, or deleted and made
    /// again, since a reviewer approved the delete is not deleted. Returns
    /// whether it was. The built-in backends read, compare and delete in one
    /// step; the default reads and compares first (#1168, CORE-R17).
    async fn schedule_delete_expecting(
        &self,
        name: &str,
        id: &str,
        revision: u64,
    ) -> Result<bool, HistoryError> {
        match self.schedule_get(name).await? {
            Some(r) if r.id == id && r.revision == revision => self.schedule_delete(name).await,
            _ => Ok(false),
        }
    }

    /// Store a new feed (#1034); `false` when one with its key (tenant and
    /// name) already exists. Default: unsupported.
    async fn feed_insert(&self, feed: &feeds::FeedRecord) -> Result<bool, HistoryError> {
        let _ = feed;
        Err(HistoryError::Backend(
            "this run-history backend does not store feeds".into(),
        ))
    }

    /// [`feed_insert`](Self::feed_insert) for a tenant's feed under its
    /// `max_feeds`: one conditional insert, serialized per tenant, that stores
    /// the record only while the tenant's live feeds (plus `other_feeds`, the
    /// ones of its `--feeds` file) number fewer than `tenant_max`. Concurrent
    /// creators therefore never leave more than the limit, and no over-limit
    /// feed is ever visible (#1190, SERVE-AUTO-L18). A feed without a tenant is
    /// a plain insert. Default: unsupported.
    async fn feed_insert_limited(
        &self,
        feed: &feeds::FeedRecord,
        tenant_max: u64,
        other_feeds: u64,
    ) -> Result<feeds::FeedInsert, HistoryError> {
        let _ = (feed, tenant_max, other_feeds);
        Err(HistoryError::Backend(
            "this run-history backend does not store feeds".into(),
        ))
    }

    /// Replace feed `expected` with `new` only while the stored record is
    /// still exactly `expected` (so its revision too); returns whether it was
    /// replaced. Default: unsupported.
    async fn feed_replace(
        &self,
        expected: &feeds::FeedRecord,
        new: &feeds::FeedRecord,
    ) -> Result<bool, HistoryError> {
        let _ = (expected, new);
        Err(HistoryError::Backend(
            "this run-history backend does not store feeds".into(),
        ))
    }

    /// One feed by its key ([`feeds::feed_key`]). Default: `None`.
    async fn feed_get(&self, key: &str) -> Result<Option<feeds::FeedRecord>, HistoryError> {
        let _ = key;
        Ok(None)
    }

    /// Every stored feed, ordered by key. Default: empty.
    async fn feed_list(&self) -> Result<Vec<feeds::FeedRecord>, HistoryError> {
        Ok(Vec::new())
    }

    /// How many feeds are stored. Default: 0.
    async fn feed_count(&self) -> Result<u64, HistoryError> {
        Ok(0)
    }

    /// Delete a feed and its tokens; returns whether it existed. Default:
    /// `false`.
    async fn feed_delete(&self, key: &str) -> Result<bool, HistoryError> {
        let _ = key;
        Ok(false)
    }

    /// Delete feed `expected` and its tokens only while the stored record is
    /// still exactly `expected`; returns whether it was deleted. Default:
    /// `false`.
    async fn feed_remove(&self, expected: &feeds::FeedRecord) -> Result<bool, HistoryError> {
        let _ = expected;
        Ok(false)
    }

    /// Store a new feed token; `false` when its id is taken. Default:
    /// unsupported.
    async fn feed_token_insert(
        &self,
        token: &feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        let _ = token;
        Err(HistoryError::Backend(
            "this run-history backend does not store feed tokens".into(),
        ))
    }

    /// Replace token `expected` with `new` only while it is unchanged.
    /// Default: unsupported.
    async fn feed_token_replace(
        &self,
        expected: &feeds::FeedTokenRecord,
        new: &feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        let _ = (expected, new);
        Err(HistoryError::Backend(
            "this run-history backend does not store feed tokens".into(),
        ))
    }

    /// Delete token `expected` only while it is unchanged (a compare-and-delete:
    /// a token used or revoked since is left). Default: unsupported.
    async fn feed_token_delete(
        &self,
        expected: &feeds::FeedTokenRecord,
    ) -> Result<bool, HistoryError> {
        let _ = expected;
        Err(HistoryError::Backend(
            "this run-history backend does not store feed tokens".into(),
        ))
    }

    /// The tokens of the feed with uid `feed`, or every token. Default: empty.
    async fn feed_token_list(
        &self,
        feed: Option<&str>,
    ) -> Result<Vec<feeds::FeedTokenRecord>, HistoryError> {
        let _ = feed;
        Ok(Vec::new())
    }

    /// Every stored version of a template, newest first — one read for the
    /// whole template. Default: one [`template_get`](Self::template_get) per
    /// version.
    async fn template_records(
        &self,
        id: &str,
    ) -> Result<Vec<templates::TemplateRecord>, HistoryError> {
        let mut out = Vec::new();
        for v in self.template_versions(id).await? {
            if let Some(r) = self.template_get(id, Some(v)).await? {
                out.push(r);
            }
        }
        Ok(out)
    }

    /// Every recorded test result of a template, newest first, in one read,
    /// with the versions whose stored results could not be decoded (#856:
    /// those versions read as `unknown` rather than failing the whole
    /// template). Default: [`template_test_results`](Self::template_test_results)
    /// with nothing undecodable.
    async fn template_test_results_lenient(
        &self,
        id: &str,
    ) -> Result<
        (
            Vec<templates::TemplateTestResult>,
            std::collections::BTreeSet<u32>,
        ),
        HistoryError,
    > {
        Ok((
            self.template_test_results(id, None, usize::MAX).await?,
            Default::default(),
        ))
    }

    /// The template's full release state: versions, launch-derived `stable` /
    /// `previous` / `newest`, channel pointers, and the derived status.
    ///
    /// Provided (not overridden) so every backend assembles it from the same four
    /// primitives via the pure [`templates::TemplateState::assemble`] — the
    /// memory and SQL stores cannot drift on what a set of rows means.
    async fn template_state(&self, id: &str) -> Result<templates::TemplateState, HistoryError> {
        Ok(templates::TemplateState::assemble(
            self.template_versions(id).await?,
            &self.template_launches(id).await?,
            self.template_tags(id).await?,
            self.template_deprecation(id).await?,
            self.template_version_deprecations(id).await?,
        ))
    }

    /// Delete the versions of `id` past [`templates::VERSION_RETAIN`], keeping the
    /// launched version, the rollback target and every channel target, through
    /// the same cascade as [`template_delete`](Self::template_delete).
    /// Prune after a registration that already committed: a failure skips
    /// pruning this time (logged) rather than failing the registration.
    async fn prune_after_register(&self, id: &str, versions: Vec<u32>) {
        if let Err(e) = self.prune_template_versions(id, versions).await {
            tracing::warn!(
                template = %id, error = %e,
                "pruning old template versions failed; they are kept until the next registration"
            );
        }
    }

    async fn prune_template_versions(
        &self,
        id: &str,
        versions: Vec<u32>,
    ) -> Result<(), HistoryError> {
        if versions.len() <= templates::VERSION_RETAIN {
            return Ok(());
        }
        let launches = self.template_launches(id).await?;
        let mut protected =
            templates::protected_versions(&launches, &self.template_tags(id).await?);
        if !launches.is_empty() {
            // The sticky `newest` holder is a label too (#856).
            let (results, _) = self.template_test_results_lenient(id).await?;
            let retired: std::collections::BTreeSet<u32> = self
                .template_version_deprecations(id)
                .await?
                .iter()
                .map(|d| d.version)
                .collect();
            if let Some(v) =
                templates::sticky_newest(&self.template_records(id).await?, &results, &retired)
            {
                protected.insert(v);
            }
        }
        protected.extend(self.template_pins(id).await?);
        let stale = templates::versions_to_prune(versions, &protected);
        if !stale.is_empty() {
            tracing::debug!(
                template = %id,
                kept = ?protected,
                "pruning old template versions; launched, labelled and pinned versions are kept"
            );
        }
        for stale in stale {
            if !self.template_prune_version(id, stale).await? {
                tracing::debug!(
                    template = %id, version = stale,
                    "a version labelled or launched since the prune began is kept"
                );
            }
        }
        Ok(())
    }

    /// The versions of `id` something names by number, so pruning keeps them:
    /// stored schedules and feed deliveries, pending and approved (incl.
    /// deferred) launch, schedule and feed change requests, and the pins of
    /// the server's own files ([`file_pins`](Self::file_pins)). Pins name
    /// versions across ids: a schedule of template A pinning sink template B
    /// at v7 keeps B v7. A run change carries a materialized config, not a
    /// template reference, so it pins nothing.
    async fn template_pins(
        &self,
        id: &str,
    ) -> Result<std::collections::BTreeSet<u32>, HistoryError> {
        use crate::serve::changes::{ChangeKind, ChangeListFilter, ChangeStatus};
        let mut pins = self.file_pins();
        for s in self.schedule_list().await? {
            if let Ok(v) = serde_json::to_value(&s.spec.template) {
                pins.extend(templates::reference_pins(&v));
            }
        }
        for f in self.feed_list().await? {
            for d in &f.spec.deliveries {
                if let Some(t) = &d.template
                    && let Ok(v) = serde_json::to_value(t)
                {
                    pins.extend(templates::reference_pins(&v));
                }
            }
        }
        let mut protected = templates::pinned_versions(&pins, id);
        for status in [ChangeStatus::Pending, ChangeStatus::Approved] {
            let changes = self
                .change_list(&ChangeListFilter {
                    status: Some(status),
                    limit: u32::MAX as usize,
                    ..Default::default()
                })
                .await?;
            protected.extend(templates::launch_request_pins(
                changes
                    .iter()
                    .filter(|c| c.kind == ChangeKind::TemplateLaunch)
                    .map(|c| &c.payload),
                id,
            ));
            let referenced: Vec<templates::Pin> = changes
                .iter()
                .filter(|c| matches!(c.kind, ChangeKind::Schedule | ChangeKind::Feed))
                .flat_map(|c| templates::change_references(&c.payload))
                .flat_map(templates::reference_pins)
                .collect();
            protected.extend(templates::pinned_versions(&referenced, id));
        }
        Ok(protected)
    }

    /// Record the template versions the server's own files pin
    /// (`--schedules`, `--triggers`, `--feeds`), so pruning keeps them. They
    /// live as long as this history handle; the default keeps none.
    fn set_file_pins(&self, pins: Vec<templates::Pin>) {
        let _ = pins;
    }

    /// The pins [`set_file_pins`](Self::set_file_pins) recorded.
    fn file_pins(&self) -> Vec<templates::Pin> {
        Vec::new()
    }

    /// The recovery probe: a write the backend must accept to count as
    /// healthy again, so a primary that answers reads but refuses writes (a
    /// read-only standby after failover) stays degraded (#1050). Default: a
    /// read, for backends with nothing to write to.
    async fn probe_write(&self) -> Result<(), HistoryError> {
        self.get("__faucet_history_recovery_probe__")
            .await
            .map(|_| ())
    }

    /// While degraded, probe the persistent backend and leave degraded mode
    /// if it answers. Returns whether it recovered. Default: nothing to recover.
    async fn recover_degraded(&self) -> bool {
        false
    }

    /// When the persistent backend was found unreachable, while it still is.
    fn degraded_since(&self) -> Option<DateTime<Utc>> {
        None
    }

    /// A counter that moves each time the backend switches between the
    /// persistent store and its in-memory fallback. A read made of several
    /// calls compares it before and after to know they were all served by one
    /// store (#1168, R409). Always 0 for a backend with no fallback.
    fn store_generation(&self) -> u64 {
        0
    }

    /// True when the backend is in fallback mode (drives `/readyz`). Always false
    /// for memory.
    fn degraded(&self) -> bool;

    /// True when every pooled connection is open and checked out: an acquire
    /// timeout then means local saturation, not an unreachable database.
    fn pool_saturated(&self) -> bool {
        false
    }
}

/// Build the configured run-history backend. `Memory` is always available; the
/// SQL backends require their respective `serve-history-*` build features (a
/// clear error otherwise). A SQL backend that fails to connect at startup
/// degrades to in-memory (via `FallbackHistory`) rather than aborting boot.
pub async fn connect(
    spec: &HistoryBackendSpec,
    idem_retention: Duration,
    lease_ttl: Duration,
    instance_id: &str,
) -> CliResult<Arc<dyn RunHistory>> {
    match spec {
        HistoryBackendSpec::Memory => {
            Ok(Arc::new(memory::MemoryHistory::new(idem_retention)) as Arc<dyn RunHistory>)
        }
        HistoryBackendSpec::Postgres(url) => {
            connect_postgres(url, idem_retention, lease_ttl, instance_id).await
        }
        HistoryBackendSpec::Sqlite(url) => {
            connect_sqlite(url, idem_retention, lease_ttl, instance_id).await
        }
    }
}

#[cfg(feature = "serve-history-postgres")]
async fn connect_postgres(
    url: &str,
    idem: Duration,
    lease_ttl: Duration,
    instance_id: &str,
) -> CliResult<Arc<dyn RunHistory>> {
    let result = connect_with_retry("postgres", || {
        postgres::PostgresHistory::connect(url, idem, lease_ttl, instance_id.to_string())
    })
    .await;
    if let Err(e) = &result
        && (sql::schema_too_new(e) || sql::schema_version_damaged(e))
    {
        return Err(crate::error::CliError::Serve(e.to_string()));
    }
    let (url, instance_id) = (url.to_string(), instance_id.to_string());
    let connector: fallback::PrimaryConnector = Box::new(move || {
        let (url, instance_id) = (url.clone(), instance_id.clone());
        Box::pin(async move {
            postgres::PostgresHistory::connect(&url, idem, lease_ttl, instance_id)
                .await
                .map(|h| Box::new(h) as Box<dyn RunHistory>)
        })
    });
    Ok(into_history(result, idem, "postgres", connector))
}

#[cfg(not(feature = "serve-history-postgres"))]
async fn connect_postgres(
    _url: &str,
    _idem: Duration,
    _lease_ttl: Duration,
    _instance_id: &str,
) -> CliResult<Arc<dyn RunHistory>> {
    Err(crate::error::CliError::Serve(
        "persistent Postgres run history requires building faucet with the \
         `serve-history-postgres` feature"
            .into(),
    ))
}

#[cfg(feature = "serve")]
async fn connect_sqlite(
    url: &str,
    idem: Duration,
    lease_ttl: Duration,
    instance_id: &str,
) -> CliResult<Arc<dyn RunHistory>> {
    let result = connect_with_retry("sqlite", || {
        sqlite::SqliteHistory::connect(url, idem, lease_ttl, instance_id.to_string())
    })
    .await;
    if let Err(e) = &result
        && (sql::schema_too_new(e) || sql::schema_version_damaged(e))
    {
        return Err(crate::error::CliError::Serve(e.to_string()));
    }
    let (url, instance_id) = (url.to_string(), instance_id.to_string());
    let connector: fallback::PrimaryConnector = Box::new(move || {
        let (url, instance_id) = (url.clone(), instance_id.clone());
        Box::pin(async move {
            sqlite::SqliteHistory::connect(&url, idem, lease_ttl, instance_id)
                .await
                .map(|h| Box::new(h) as Box<dyn RunHistory>)
        })
    });
    Ok(into_history(result, idem, "sqlite", connector))
}

/// How many times `connect_with_retry` attempts a transient backend connect
/// before giving up and degrading. Eight attempts with capped exponential
/// backoff span a few seconds — long enough for two clustered instances to get
/// past the WAL/DDL startup race on a shared SQLite file, short enough not to
/// stall startup against a genuinely-down backend.
#[cfg(feature = "serve")]
const CONNECT_ATTEMPTS: usize = 8;

/// Retry a *retriable* backend-connect failure before falling back to degraded
/// mode. Two clustered instances opening the same SQLite file at startup briefly
/// race the WAL/DDL setup and surface `SQLITE_BUSY`; a freshly-booting Postgres
/// can refuse connections for a moment. Both are self-resolving — but degrading
/// permanently on the *first* blip strands a cluster instance on the in-memory
/// store, which cannot serve cluster submits and returns `503` for every
/// request (#235). A genuinely unreachable backend still degrades once the
/// attempt budget is spent, preserving the stay-alive fallback.
///
/// The gate is [`HistoryError::is_retriable`] — a typed verdict, so a driver
/// reword can no longer flip a recoverable startup race into a permanent
/// degrade (#654 M1). Only a *typed-permanent* failure short-circuits; an
/// unclassified one costs at most the (bounded) attempt budget before
/// degrading with the same message it would have degraded with immediately.
#[cfg(feature = "serve")]
#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
async fn connect_with_retry<H, F, Fut>(label: &str, mut make: F) -> Result<H, HistoryError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<H, HistoryError>>,
{
    let mut delay = Duration::from_millis(100);
    for attempt in 1..=CONNECT_ATTEMPTS {
        match make().await {
            Ok(backend) => return Ok(backend),
            Err(e) if attempt < CONNECT_ATTEMPTS && e.is_retriable() => {
                tracing::warn!(
                    backend = label,
                    attempt,
                    error = %e,
                    "run-history backend connect failed transiently; retrying before degrading"
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(1));
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!("the final attempt returns Ok or Err rather than looping")
}

/// Wrap a SQL backend in `FallbackHistory`: healthy on success; degraded-on-
/// in-memory (server stays up, `/readyz` reports 503) on a connect failure.
#[cfg(feature = "serve")]
fn into_history<H: RunHistory + 'static>(
    result: Result<H, HistoryError>,
    idem: Duration,
    label: &'static str,
    connector: fallback::PrimaryConnector,
) -> Arc<dyn RunHistory> {
    match result {
        Ok(backend) => Arc::new(fallback::FallbackHistory::healthy(
            Box::new(backend),
            idem,
            label,
        )),
        Err(e) => {
            tracing::error!(
                backend = label, error = %e,
                "run-history backend unavailable at startup; starting DEGRADED on in-memory \
                 store and reconnecting (templates, tenants, change requests and idempotency \
                 answer 503 until it is reached)"
            );
            Arc::new(fallback::FallbackHistory::connecting(
                connector, idem, label,
            ))
        }
    }
}

/// The run-list filters every backend must apply alike (#998), checked
/// against one backend: the name substring, the pool and the dataset filter
/// (which names the usage record's dataset, never the same text elsewhere).
#[cfg(test)]
pub(crate) async fn assert_list_filters_agree(h: &dyn RunHistory) {
    let t0 = Utc::now();
    let put =
        async |id: &str, name: &str, pool: &str, dataset: Option<&str>, label: Option<&str>| {
            let mut rec =
                RunRecord::queued(id.into(), Some(name.into()), Default::default(), None, t0);
            rec.pool = pool.into();
            if let Some(l) = label {
                rec.labels.insert("dataset_id".into(), l.into());
            }
            rec.invocations.push(InvocationRecord {
                row_id: "r".into(),
                parent_record_key: None,
                run_id: None,
                records_written: 1,
                duration_ms: 0,
                error: None,
                usage: dataset.map(|d| crate::usage::UsageRecord {
                    run_id: id.into(),
                    pipeline: name.into(),
                    row: "r".into(),
                    source_kind: "file".into(),
                    sink_kind: "file".into(),
                    dataset_id: Some(d.into()),
                    dataset_uri: None,
                    recorded_at: t0,
                    duration_ms: 0,
                    failed: false,
                    usage: Default::default(),
                    cost: Default::default(),
                    tenant: None,
                }),
                batches: None,
                source_lag: None,
                rows: None,
                skipped: false,
                status: None,
                feed_error: None,
                dataset: None,
            });
            h.upsert(&rec).await.unwrap();
        };
    put("a", "orders-daily", "default", Some("ds-a"), None).await;
    put("b", "Orders-50%_off", "gpu", Some("DS-A"), None).await;
    put("c", "customers", "gpu", None, Some("ds-a")).await;
    // An unnamed run is listed under its `pipeline` label.
    let mut d = RunRecord::queued("d".into(), None, Default::default(), None, t0);
    d.labels.insert("pipeline".into(), "orders-weekly".into());
    h.upsert(&d).await.unwrap();
    let mut e = RunRecord::queued(
        "e".into(),
        Some("named".into()),
        Default::default(),
        None,
        t0,
    );
    e.labels.insert("pipeline".into(), "orders-hidden".into());
    h.upsert(&e).await.unwrap();
    let ids = async |f: ListFilter| {
        let mut ids: Vec<String> = h
            .list(&ListFilter {
                limit: 50,
                ..f.clone()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .map(|r| r.run_id)
            .collect();
        ids.sort();
        let counted: u64 = h.count_by_status(&f).await.unwrap().values().sum();
        assert_eq!(counted as usize, ids.len(), "{f:?}");
        ids
    };

    assert_eq!(
        ids(ListFilter {
            name_contains: Some("rders".into()),
            ..Default::default()
        })
        .await,
        ["a", "b", "d"]
    );
    // Case-sensitive, and LIKE wildcards are plain text.
    assert_eq!(
        ids(ListFilter {
            name_contains: Some("Orders".into()),
            ..Default::default()
        })
        .await,
        ["b"]
    );
    assert_eq!(
        ids(ListFilter {
            name_contains: Some("%_".into()),
            ..Default::default()
        })
        .await,
        ["b"]
    );
    assert!(
        ids(ListFilter {
            name_contains: Some("o_d".into()),
            ..Default::default()
        })
        .await
        .is_empty()
    );
    assert_eq!(
        ids(ListFilter {
            pool: Some("gpu".into()),
            ..Default::default()
        })
        .await,
        ["b", "c"]
    );
    assert_eq!(
        ids(ListFilter {
            pool: Some("default".into()),
            ..Default::default()
        })
        .await,
        ["a", "d", "e"]
    );
    // Only the usage record names a dataset: not a label, not another case.
    assert_eq!(
        ids(ListFilter {
            dataset_id: Some("ds-a".into()),
            ..Default::default()
        })
        .await,
        ["a"]
    );
    assert_eq!(
        ids(ListFilter {
            dataset_id: Some("ds-a".into()),
            pool: Some("gpu".into()),
            ..Default::default()
        })
        .await,
        Vec::<String>::new()
    );
}

#[cfg(test)]
mod tests {
    /// A run a `dataset_updated` trigger started counts at least one hop even
    /// when its depth label is missing or unreadable.
    #[test]
    fn a_triggered_run_has_a_chain_depth_of_at_least_one() {
        let mut labels = BTreeMap::new();
        let upstream = vec!["run-1".to_string()];
        assert_eq!(chain_depth(&labels, &[]), 0);
        assert_eq!(chain_depth(&labels, &upstream), 1);
        labels.insert("trigger_depth".into(), "not-a-number".into());
        assert_eq!(chain_depth(&labels, &upstream), 1);
        labels.insert("trigger_depth".into(), "4".into());
        assert_eq!(chain_depth(&labels, &upstream), 4);
    }

    use super::*;

    /// A backend implementing only the required methods, so the tenant
    /// defaults (#709) can be observed.
    struct Bare;

    #[async_trait]
    impl RunHistory for Bare {
        async fn claim_idempotency(
            &self,
            _key: &str,
            _fingerprint: &str,
            _run_id: &str,
            _window: Duration,
        ) -> Result<Claim, HistoryError> {
            Ok(Claim::Fresh)
        }
        async fn upsert(&self, _rec: &RunRecord) -> Result<(), HistoryError> {
            Ok(())
        }
        async fn get(&self, _id: &str) -> Result<Option<RunRecord>, HistoryError> {
            Ok(None)
        }
        async fn list(&self, _filter: &ListFilter) -> Result<ListPage, HistoryError> {
            Ok(ListPage {
                runs: Vec::new(),
                next_cursor: None,
            })
        }
        async fn delete(&self, _id: &str) -> Result<DeleteOutcome, HistoryError> {
            Ok(DeleteOutcome::NotFound)
        }
        async fn purge_expired(&self, _retain_for: Duration) -> Result<usize, HistoryError> {
            Ok(0)
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            Ok(0)
        }
        fn degraded(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn a_bare_backend_keeps_no_budgets_pins_or_settings() {
        let b = Bare;
        assert_eq!(b.cancel_flagged_shards().await.unwrap(), 0);
        assert!(b.budget_grant("r", (1, 1), (Some(5), None)).await.is_err());
        b.budget_give_back("r", 1, 1).await.unwrap();
        assert_eq!(b.budget_spent("r").await.unwrap(), None);
        assert!(b.meta_delete("k").await.is_err());
        b.set_file_pins(Vec::new());
        assert!(b.file_pins().is_empty());
        assert!(
            b.template_launch_expecting("t", 1, None, None, None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_bare_backend_answers_the_cluster_and_trigger_defaults() {
        let b = Bare;
        assert!(b.claims_held().await.unwrap().is_empty());
        let t = ClaimToken::mint();
        assert!(matches!(Fence::of(Some(&t)), Fence::Claimed(_)));
        assert!(matches!(Fence::of(None), Fence::Unclaimed));
        assert!(b.start_shard("r", "0", Fence::Unclaimed).await.unwrap());
        assert!(!b.release_shard("r", "0", Fence::Unclaimed).await.unwrap());
        assert!(b.trigger_edge_confirm("t", 1).await.is_err());
        assert!(b.trigger_edge_pending("t").await.is_err());
        assert!(!b.schedule_delete_expecting("s", "id", 1).await.unwrap());
        assert_eq!(instance_capabilities(), instance_capabilities_with(None));
    }

    /// `Bare`, but its change list fails and template deletes are counted.
    struct UnreadableChanges(std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl RunHistory for UnreadableChanges {
        async fn claim_idempotency(
            &self,
            k: &str,
            f: &str,
            r: &str,
            w: Duration,
        ) -> Result<Claim, HistoryError> {
            Bare.claim_idempotency(k, f, r, w).await
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), HistoryError> {
            Bare.upsert(rec).await
        }
        async fn get(&self, id: &str) -> Result<Option<RunRecord>, HistoryError> {
            Bare.get(id).await
        }
        async fn list(&self, filter: &ListFilter) -> Result<ListPage, HistoryError> {
            Bare.list(filter).await
        }
        async fn delete(&self, id: &str) -> Result<DeleteOutcome, HistoryError> {
            Bare.delete(id).await
        }
        async fn purge_expired(&self, r: Duration) -> Result<usize, HistoryError> {
            Bare.purge_expired(r).await
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            Ok(0)
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn change_list(
            &self,
            _filter: &crate::serve::changes::ChangeListFilter,
        ) -> Result<Vec<crate::serve::changes::ChangeRequest>, HistoryError> {
            Err(HistoryError::Backend("busy".into()))
        }
        async fn template_delete(&self, _id: &str, _v: Option<u32>) -> Result<usize, HistoryError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(1)
        }
    }

    #[tokio::test]
    async fn pruning_never_runs_on_an_unreadable_change_list() {
        let h = UnreadableChanges(std::sync::atomic::AtomicUsize::new(0));
        let versions: Vec<u32> = (1..=(templates::VERSION_RETAIN as u32 + 5)).collect();
        assert!(
            h.prune_template_versions("t", versions.clone())
                .await
                .is_err()
        );
        h.prune_after_register("t", versions).await;
        assert_eq!(h.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// Only the required methods, over a memory store, so the default
    /// `insert_new` (read, then write) is the one that runs.
    struct ReadThenWrite(memory::MemoryHistory);

    #[async_trait]
    impl RunHistory for ReadThenWrite {
        async fn claim_idempotency(
            &self,
            key: &str,
            fingerprint: &str,
            run_id: &str,
            window: Duration,
        ) -> Result<Claim, HistoryError> {
            self.0
                .claim_idempotency(key, fingerprint, run_id, window)
                .await
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), HistoryError> {
            self.0.upsert(rec).await
        }
        async fn get(&self, id: &str) -> Result<Option<RunRecord>, HistoryError> {
            self.0.get(id).await
        }
        async fn list(&self, filter: &ListFilter) -> Result<ListPage, HistoryError> {
            self.0.list(filter).await
        }
        async fn delete(&self, id: &str) -> Result<DeleteOutcome, HistoryError> {
            self.0.delete(id).await
        }
        async fn purge_expired(&self, retain_for: Duration) -> Result<usize, HistoryError> {
            self.0.purge_expired(retain_for).await
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            self.0.recover_orphans().await
        }
        fn degraded(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn the_default_insert_new_writes_only_an_unknown_id() {
        let h = ReadThenWrite(memory::MemoryHistory::new(Duration::from_secs(60)));
        let rec = RunRecord::queued("r1".into(), None, Default::default(), None, Utc::now());
        assert!(h.insert_new(&rec).await.unwrap());
        assert!(!h.insert_new(&rec).await.unwrap(), "the id is taken");
        assert!(h.get("r1").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn the_default_count_pages_through_every_matching_run() {
        let h = ReadThenWrite(memory::MemoryHistory::new(Duration::from_secs(60)));
        let t0 = Utc::now();
        for i in 0..1203u32 {
            let mut rec = RunRecord::queued(
                format!("r{i:05}"),
                None,
                Default::default(),
                None,
                t0 + chrono::Duration::milliseconds(i64::from(i)),
            );
            rec.status = if i % 3 == 0 {
                RunStatus::Failed
            } else {
                RunStatus::Completed
            };
            rec.submitted_by = Some(if i % 2 == 0 { "alice" } else { "bob" }.into());
            h.upsert(&rec).await.unwrap();
        }
        let all = h
            .count_by_status(&ListFilter {
                limit: 1,
                cursor: Some("ignored".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(all.get("failed"), Some(&401));
        assert_eq!(all.get("completed"), Some(&802));
        let alice = h
            .count_by_status(&ListFilter {
                submitted_by: Some("alice".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(alice.values().sum::<u64>(), 602);
    }

    #[tokio::test]
    async fn the_default_change_counts_count_the_listing() {
        let counts = Bare
            .change_counts(&crate::serve::changes::ChangeListFilter::default())
            .await
            .unwrap();
        assert!(counts.is_empty());
    }

    #[test]
    fn a_run_recorded_before_submitters_reads_without_one() {
        let mut v = serde_json::to_value(RunRecord::queued(
            "old".into(),
            None,
            Default::default(),
            None,
            Utc::now(),
        ))
        .unwrap();
        assert!(v.get("submitted_by").is_none(), "None is not serialized");
        v.as_object_mut().unwrap().remove("pool");
        let rec: RunRecord = serde_json::from_value(v).unwrap();
        assert_eq!(rec.submitted_by, None);
        let mut with = rec.clone();
        with.submitted_by = Some("alice".into());
        let back: RunRecord = serde_json::from_value(serde_json::to_value(&with).unwrap()).unwrap();
        assert_eq!(back.submitted_by.as_deref(), Some("alice"));
    }

    #[tokio::test]
    async fn memory_list_filters_match_name_pool_and_usage_dataset() {
        assert_list_filters_agree(&memory::MemoryHistory::new(Duration::from_secs(60))).await;
    }

    #[test]
    fn list_filter_matches_on_the_submitter() {
        let mut rec = RunRecord::queued("r".into(), None, Default::default(), None, Utc::now());
        let by = |p: &str| ListFilter {
            submitted_by: Some(p.into()),
            ..Default::default()
        };
        assert!(ListFilter::default().matches(&rec));
        assert!(
            !by("alice").matches(&rec),
            "an unattributed run matches no submitter"
        );
        rec.submitted_by = Some("alice".into());
        assert!(by("alice").matches(&rec));
        assert!(!by("bob").matches(&rec));
    }

    #[tokio::test]
    async fn log_delivery_defaults_are_inert() {
        let h = Bare;
        let ttl = Duration::from_secs(1);
        assert!(h.log_ship_rows(true).await.unwrap().is_empty());
        assert!(h.log_ship_row("r").await.unwrap().is_none());
        assert!(!h.log_ship_claim("r", ttl).await.unwrap());
        assert!(!h.log_ship_ack("r", 1).await.unwrap());
        assert!(!h.log_ship_fail("r", "e").await.unwrap());
        h.log_ship_release("r").await.unwrap();
        h.log_ship_add_dropped("r", 1).await.unwrap();
        h.log_ship_mark_notified("r", true, true).await.unwrap();
        h.log_ship_forget("r").await.unwrap();
        assert_eq!(
            h.run_log_stats("r", None, None).await.unwrap(),
            RunLogStats::default()
        );
        assert_eq!(h.delete_run_logs_through("r", 1).await.unwrap(), 0);
        let row = LogShipRow {
            total_seq: 5,
            delivered_seq: Some(5),
            ..Default::default()
        };
        assert!(!row.has_pending());
    }

    #[tokio::test]
    async fn run_secret_defaults_refuse_to_store_and_read_empty() {
        let h = Bare;
        let err = h.run_secrets_put("r", "s").await.unwrap_err();
        assert!(err.to_string().contains("sealed secret params"), "{err}");
        assert!(h.run_secrets_get("r").await.unwrap().is_none());
        h.run_secrets_delete("r").await.unwrap();
        assert_eq!(h.run_secrets_purge_terminal().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn trigger_edges_and_recovery_default_to_unsupported() {
        let h = Bare;
        for err in [
            h.trigger_edge_rise("q").await.unwrap_err(),
            h.trigger_edge_rearm("q").await.unwrap_err(),
            h.trigger_edge_retract("q", 1).await.unwrap_err(),
            h.trigger_edge_current("q").await.unwrap_err(),
        ] {
            assert!(err.to_string().contains("queue_depth"), "{err}");
        }
        assert!(!h.recover_degraded().await);
    }

    #[tokio::test]
    async fn the_limited_feed_insert_stops_at_the_tenants_limit() {
        use super::feeds::FeedInsert;
        let h = super::memory::MemoryHistory::new(std::time::Duration::from_secs(60));
        let rec = |name: &str| {
            let spec: feeds::FeedSpec = serde_json::from_value(serde_json::json!({
                "name": name, "tenant": "acme", "ingest": {"auth": {"tokens": "managed"}}
            }))
            .unwrap();
            feeds::FeedRecord::new(spec, "x", Utc::now())
        };
        assert_eq!(
            h.feed_insert_limited(&rec("a"), 2, 0).await.unwrap(),
            FeedInsert::Inserted
        );
        assert_eq!(
            h.feed_insert_limited(&rec("a"), 2, 0).await.unwrap(),
            FeedInsert::Exists
        );
        // One feed of the --feeds file counts against the same limit.
        assert_eq!(
            h.feed_insert_limited(&rec("b"), 2, 1).await.unwrap(),
            FeedInsert::Limit(2)
        );
        assert_eq!(
            h.feed_insert_limited(&rec("b"), 2, 0).await.unwrap(),
            FeedInsert::Inserted
        );
        assert_eq!(
            h.feed_insert_limited(&rec("c"), 2, 0).await.unwrap(),
            FeedInsert::Limit(2)
        );
        assert_eq!(h.feed_count().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn feed_defaults_refuse_writes_and_read_empty() {
        let h = Bare;
        let spec: feeds::FeedSpec = serde_json::from_value(serde_json::json!({
            "name": "orders", "ingest": {"auth": {"tokens": "managed"}}
        }))
        .unwrap();
        let f = feeds::FeedRecord::new(spec, "x", Utc::now());
        assert!(h.feed_insert(&f).await.is_err());
        assert!(h.feed_insert_limited(&f, 1, 0).await.is_err());
        assert!(h.feed_replace(&f, &f).await.is_err());
        assert!(h.feed_get(&f.key()).await.unwrap().is_none());
        assert!(h.feed_list().await.unwrap().is_empty());
        assert_eq!(h.feed_count().await.unwrap(), 0);
        assert!(!h.feed_delete(&f.key()).await.unwrap());
        assert!(!h.feed_remove(&f).await.unwrap());
        let t = feeds::FeedTokenRecord {
            id: "t".into(),
            feed: f.uid.clone(),
            name: "ci".into(),
            hash: "00".into(),
            prefix: "fdt_".into(),
            created_at: Utc::now(),
            created_by: "x".into(),
            expires_at: None,
            revoked_at: None,
            revoked_by: None,
            last_used_at: None,
        };
        assert!(h.feed_token_insert(&t).await.is_err());
        assert!(h.feed_token_replace(&t, &t).await.is_err());
        assert!(h.feed_token_list(None).await.unwrap().is_empty());
        #[cfg(feature = "feeds")]
        assert!(INSTANCE_CAPABILITIES.contains(&CAP_FEEDS));
    }

    #[tokio::test]
    async fn schedule_and_policy_defaults_refuse_writes_and_read_empty() {
        let h = Bare;
        let spec: schedules::ScheduleSpec = serde_json::from_value(serde_json::json!({
            "name": "n", "cron": "0 2 * * *", "template": {"id": "t"}
        }))
        .unwrap();
        let s = schedules::ScheduleRecord::new(spec, None, "x", Utc::now());
        assert!(h.schedule_insert(&s).await.is_err());
        assert!(h.schedule_replace(&s, &s).await.is_err());
        assert!(h.schedule_get("n").await.unwrap().is_none());
        assert!(h.schedule_list().await.unwrap().is_empty());
        assert!(!h.schedule_delete("n").await.unwrap());

        let v: policies::PolicyVersionRecord = serde_json::from_value(serde_json::json!({
            "scope": "server", "version": 1, "spec": {"version": 1},
            "created_at": "2026-11-05T00:00:00Z", "created_by": "x"
        }))
        .unwrap();
        assert!(h.policy_version_insert(&v).await.is_err());
        assert!(h.policy_versions("server", 0).await.unwrap().is_empty());
        assert!(h.policy_version_get("server", 1).await.unwrap().is_none());
        assert_eq!(h.policy_versions_delete("server").await.unwrap(), 0);
    }

    #[tokio::test]
    async fn tenant_defaults_refuse_writes_and_read_empty() {
        let h = Bare;
        let now = Utc::now();
        let t = tenants::TenantRecord {
            id: "acme".into(),
            name: None,
            labels: BTreeMap::new(),
            limits: Default::default(),
            notifications: Vec::new(),
            notifications_sealed: None,
            suspended: false,
            created_at: now,
            updated_at: now,
            created_by: "x".into(),
        };
        assert!(h.tenant_upsert(&t).await.is_err());
        assert!(h.tenant_get("acme").await.unwrap().is_none());
        assert!(h.tenant_list().await.unwrap().is_empty());
        assert!(!h.tenant_delete("acme").await.unwrap());
        let c = tenants::ConnectionRecord {
            tenant: "acme".into(),
            name: "c".into(),
            provider_type: "static".into(),
            connect_provider: None,
            sealed: "s".into(),
            status: Default::default(),
            reauth_reason: None,
            created_at: now,
            updated_at: now,
            updated_by: "x".into(),
            generation: String::new(),
        };
        assert!(h.connection_upsert(&c).await.is_err());
        assert!(!h.connection_insert_new(&c).await.unwrap(), "no tenant");
        assert!(
            !h.connection_upsert_in_tenant(&c).await.unwrap(),
            "no tenant"
        );
        assert!(h.connection_get("acme", "c").await.unwrap().is_none());
        assert!(h.connection_list("acme").await.unwrap().is_empty());
        assert!(!h.connection_delete("acme", "c").await.unwrap());
        let sess = tenants::ConnectSession {
            state: "st".into(),
            tenant: "acme".into(),
            provider: "p".into(),
            connection: "c".into(),
            redirect: "https://x".into(),
            sealed_verifier: "v".into(),
            created_by: "x".into(),
            created_at: now,
            expires_at: now,
            base: None,
            tenant_created_at: None,
        };
        assert!(h.connect_session_put(&sess).await.is_err());
        assert!(h.connect_session_take("st").await.unwrap().is_none());
        h.tenant_run_link("r", "acme").await.unwrap();
        let r = tenants::TenantStateRef {
            tenant: "acme".into(),
            key: "k".into(),
            spec: None,
            store: None,
        };
        h.tenant_state_ref_add(&r).await.unwrap();
        assert!(h.tenant_state_refs("acme").await.unwrap().is_empty());
        assert!(!h.change_delete("c1").await.unwrap());
        assert_eq!(h.usage_delete_runs(&["r".to_string()]).await.unwrap(), 0);
        assert_eq!(h.usage_delete_tenant("acme").await.unwrap(), 0);
        let rec = RunRecord::queued(
            "r".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        assert!(!h.release_owned(&rec).await.unwrap());
    }

    /// `Bare` with tenants and connections read and written through a
    /// memory history, so the defaulted connection writes run.
    struct DefaultConnectionWrites(memory::MemoryHistory);

    #[async_trait]
    impl RunHistory for DefaultConnectionWrites {
        async fn claim_idempotency(
            &self,
            _key: &str,
            _fingerprint: &str,
            _run_id: &str,
            _window: Duration,
        ) -> Result<Claim, HistoryError> {
            Ok(Claim::Fresh)
        }
        async fn upsert(&self, _rec: &RunRecord) -> Result<(), HistoryError> {
            Ok(())
        }
        async fn get(&self, _id: &str) -> Result<Option<RunRecord>, HistoryError> {
            Ok(None)
        }
        async fn list(&self, _filter: &ListFilter) -> Result<ListPage, HistoryError> {
            Ok(ListPage {
                runs: Vec::new(),
                next_cursor: None,
            })
        }
        async fn delete(&self, _id: &str) -> Result<DeleteOutcome, HistoryError> {
            Ok(DeleteOutcome::NotFound)
        }
        async fn purge_expired(&self, _retain_for: Duration) -> Result<usize, HistoryError> {
            Ok(0)
        }
        async fn recover_orphans(&self) -> Result<usize, HistoryError> {
            Ok(0)
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn tenant_get(
            &self,
            id: &str,
        ) -> Result<Option<tenants::TenantRecord>, HistoryError> {
            self.0.tenant_get(id).await
        }
        async fn tenant_upsert(&self, tenant: &tenants::TenantRecord) -> Result<(), HistoryError> {
            self.0.tenant_upsert(tenant).await
        }
        async fn connection_get(
            &self,
            tenant: &str,
            name: &str,
        ) -> Result<Option<tenants::ConnectionRecord>, HistoryError> {
            self.0.connection_get(tenant, name).await
        }
        async fn connection_upsert(
            &self,
            connection: &tenants::ConnectionRecord,
        ) -> Result<(), HistoryError> {
            self.0.connection_upsert(connection).await
        }
    }

    /// The defaulted `tenant_insert` writes only a free id (#1168 R263), and
    /// the defaulted `template_prune_version` is a plain version delete
    /// (#1168 R234): what a backend without its own statements gets.
    #[tokio::test]
    async fn default_tenant_insert_keeps_an_existing_tenant_and_prune_deletes() {
        let h = DefaultConnectionWrites(memory::MemoryHistory::new(Duration::from_secs(60)));
        let now = Utc::now();
        let t = |name: &str| tenants::TenantRecord {
            id: "acme".into(),
            name: Some(name.into()),
            labels: BTreeMap::new(),
            limits: Default::default(),
            notifications: Vec::new(),
            notifications_sealed: None,
            suspended: false,
            created_at: now,
            updated_at: now,
            created_by: "x".into(),
        };
        assert!(h.tenant_insert(&t("first")).await.unwrap());
        assert!(
            !h.tenant_insert(&t("second")).await.unwrap(),
            "already there"
        );
        let stored = h.0.tenant_get("acme").await.unwrap().unwrap();
        assert_eq!(stored.name.as_deref(), Some("first"));
        assert!(
            !h.template_prune_version("t", 1).await.unwrap(),
            "nothing to delete"
        );
    }

    #[tokio::test]
    async fn default_connection_writes_need_the_tenant_and_refuse_an_existing_name() {
        let mem = memory::MemoryHistory::new(Duration::from_secs(60));
        let now = Utc::now();
        let c = |sealed: &str| tenants::ConnectionRecord {
            tenant: "acme".into(),
            name: "c".into(),
            provider_type: "static".into(),
            connect_provider: None,
            sealed: sealed.into(),
            status: Default::default(),
            reauth_reason: None,
            created_at: now,
            updated_at: now,
            updated_by: "x".into(),
            generation: tenants::new_generation(),
        };
        let h = DefaultConnectionWrites(mem);
        assert!(!h.connection_insert_new(&c("a")).await.unwrap());
        assert!(!h.connection_upsert_in_tenant(&c("a")).await.unwrap());
        h.0.tenant_upsert(&tenants::TenantRecord {
            id: "acme".into(),
            name: None,
            labels: BTreeMap::new(),
            limits: Default::default(),
            notifications: Vec::new(),
            notifications_sealed: None,
            suspended: false,
            created_at: now,
            updated_at: now,
            created_by: "x".into(),
        })
        .await
        .unwrap();
        assert!(h.connection_insert_new(&c("a")).await.unwrap());
        assert!(!h.connection_insert_new(&c("b")).await.unwrap(), "exists");
        assert!(h.connection_upsert_in_tenant(&c("b")).await.unwrap());
        assert_eq!(
            h.connection_get("acme", "c").await.unwrap().unwrap().sealed,
            "b"
        );
    }

    #[test]
    fn run_status_parse_round_trips_every_variant() {
        // The match forces this list to grow with the enum at compile time —
        // `parse`'s `_ => None` catch-all would otherwise let a future variant
        // compile cleanly while silently becoming unfilterable over the API.
        fn all_variants() -> Vec<RunStatus> {
            [
                RunStatus::Queued,
                RunStatus::Pending,
                RunStatus::Running,
                RunStatus::Sharded,
                RunStatus::Completed,
                RunStatus::Failed,
                RunStatus::Cancelled,
            ]
            .into_iter()
            .inspect(|s| match s {
                RunStatus::Queued
                | RunStatus::Pending
                | RunStatus::Running
                | RunStatus::Sharded
                | RunStatus::Completed
                | RunStatus::Failed
                | RunStatus::Cancelled => {}
            })
            .collect()
        }
        for s in all_variants() {
            assert_eq!(RunStatus::parse(s.as_str()), Some(s), "{}", s.as_str());
        }
        assert_eq!(RunStatus::parse("faild"), None);
        assert_eq!(RunStatus::parse(" failed "), Some(RunStatus::Failed));
    }

    #[test]
    fn terminal_classification() {
        assert!(!RunStatus::Queued.is_terminal());
        assert!(!RunStatus::Pending.is_terminal());
        assert!(!RunStatus::Running.is_terminal());
        assert!(RunStatus::Completed.is_terminal());
        assert!(RunStatus::Failed.is_terminal());
        assert!(RunStatus::Cancelled.is_terminal());
    }

    #[test]
    fn invocation_record_carries_duration_and_is_backward_compatible() {
        use crate::executor::{InvocationMetrics, InvocationOutcome};
        let o = InvocationOutcome {
            row_id: "contact".into(),
            parent_record_key: None,
            run_id: None,
            records_written: 483,
            error: None,
            error_kind: None,
            metrics: Some(InvocationMetrics {
                source_kind: "rest".into(),
                sink_kind: "bigquery".into(),
                duration_ms: 1_910_000,
                ..Default::default()
            }),
            usage: None,
            policy_denial: None,
            dataset: None,
        };
        assert_eq!(InvocationRecord::from(&o).duration_ms, 1_910_000);
        // A record serialized before `duration_ms` existed must still deserialize
        // (the field lives in the JSON body; `#[serde(default)]` → 0).
        let old: InvocationRecord = serde_json::from_str(
            r#"{"row_id":"r","parent_record_key":null,"records_written":1,"error":null}"#,
        )
        .unwrap();
        assert_eq!(old.duration_ms, 0);
    }

    #[test]
    fn run_record_serializes_status_snake_case() {
        let rec = RunRecord::queued(
            "r1".into(),
            Some("n".into()),
            Default::default(),
            None,
            Utc::now(),
        );
        let v = serde_json::to_value(&rec).unwrap();
        assert_eq!(v["status"], "queued");
        assert_eq!(v["run_id"], "r1");
        // doctor_report is skipped when None.
        assert!(v.get("doctor_report").is_none());
    }

    #[test]
    fn pending_is_non_terminal_and_serializes_snake_case() {
        assert!(!RunStatus::Pending.is_terminal());
        assert_eq!(RunStatus::Pending.as_str(), "pending");
        let mut rec = RunRecord::queued("r".into(), None, Default::default(), None, Utc::now());
        rec.status = RunStatus::Pending;
        rec.attempt = 2;
        let v = serde_json::to_value(&rec).unwrap();
        assert_eq!(v["status"], "pending");
        assert_eq!(v["attempt"], 2);
        // Cluster config fields are skipped when absent.
        assert!(v.get("config_body").is_none());
    }

    #[test]
    fn shard_progress_all_terminal() {
        // No shards yet → not terminal (don't finalize an unexpanded run).
        assert!(!ShardProgress::default().all_terminal());
        // Some still running.
        let mut p = ShardProgress {
            total: 3,
            completed: 1,
            failed: 0,
            running: 1,
            pending: 1,
            cancelled: 0,
        };
        assert!(!p.all_terminal());
        // All terminal (mix of completed + failed sums to total).
        p = ShardProgress {
            total: 3,
            completed: 2,
            failed: 1,
            running: 0,
            pending: 0,
            cancelled: 0,
        };
        assert!(p.all_terminal());
        assert_eq!(
            p.parent_outcome(),
            (RunStatus::Failed, Some("1/3 shard(s) failed".into()))
        );
        p.cancelled = 1;
        p.failed = 0;
        assert!(p.all_terminal());
        assert_eq!(p.parent_outcome(), (RunStatus::Cancelled, None));
        p.cancelled = 0;
        p.completed = 3;
        assert_eq!(p.parent_outcome(), (RunStatus::Completed, None));
    }

    #[test]
    fn shard_outcomes_and_finished_reasons_are_stable_labels() {
        assert_eq!(ShardOutcome::Completed.as_str(), "completed");
        assert_eq!(ShardOutcome::Failed.as_str(), "failed");
        assert_eq!(ShardOutcome::Cancelled.as_str(), "cancelled");
        assert_eq!(RunStatus::Completed.finished_reason(), "ok");
        assert_eq!(RunStatus::Cancelled.finished_reason(), "cancelled");
        assert_eq!(RunStatus::Failed.finished_reason(), "error");
    }

    #[tokio::test]
    async fn memory_backend_shard_methods_are_inert() {
        use crate::serve::history::memory::MemoryHistory;
        let h = MemoryHistory::new(Duration::from_secs(60));
        assert_eq!(h.insert_shards("r", &[]).await.unwrap(), 0);
        assert!(
            h.claim_shards(8, &crate::serve::pools::default_only())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(h.renew_shard_leases().await.unwrap(), 0);
        assert!(
            !h.finalize_shard("r", "0", ShardOutcome::Completed, Fence::Unclaimed)
                .await
                .unwrap()
        );
        assert_eq!(
            h.shard_progress("r").await.unwrap(),
            ShardProgress::default()
        );
    }

    #[tokio::test]
    async fn memory_backend_cluster_methods_are_inert() {
        use crate::serve::history::memory::MemoryHistory;
        let h = MemoryHistory::new(Duration::from_secs(60));
        assert!(
            h.claim_pending(8, &crate::serve::pools::default_only())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            h.reclaim_orphans(3).await.unwrap(),
            ReclaimReport::default()
        );
        assert!(!h.cancel_pending("x").await.unwrap());
        h.request_cancel("x").await.unwrap();
        assert!(h.pending_cancellations().await.unwrap().is_empty());
        assert!(
            h.live_instances(Duration::from_secs(60))
                .await
                .unwrap()
                .is_empty()
        );

        // finalize_owned's default delegates to upsert (single-process always owns).
        let rec = RunRecord::queued("fo".into(), None, Default::default(), None, Utc::now());
        assert!(h.finalize_owned(&rec).await.unwrap());
        assert_eq!(h.get("fo").await.unwrap().unwrap().run_id, "fo");
    }
}

#[cfg(all(test, feature = "serve"))]
mod connect_retry_tests {
    use super::*;
    use std::cell::Cell;

    /// A classified backend failure, as the connect shims now build one from
    /// the driver's typed error.
    fn classified(message: &str, transience: Transience) -> HistoryError {
        HistoryError::BackendClassified {
            message: message.into(),
            transience,
        }
    }

    #[test]
    fn the_retry_gate_reads_the_typed_verdict_not_the_message() {
        // SQLite concurrent-startup contention (#235) — retryable.
        assert!(
            classified(
                "creating run-history schema: (code: 5)",
                Transience::Transient
            )
            .is_retriable()
        );
        // Permanent misconfiguration — not worth retrying, whatever it says.
        assert!(
            !classified(
                "invalid sqlite url 'sqlite::nonsense': database is locked, timed out, busy",
                Transience::Permanent
            )
            .is_retriable(),
            "a permanent verdict must win over transient-sounding prose"
        );
        // Unclassified (no driver error behind it): retried, because degrading
        // permanently on an unclassified blip is the costlier mistake.
        assert!(HistoryError::Backend("lock poisoned".into()).is_retriable());
        assert_eq!(
            HistoryError::Backend("lock poisoned".into()).transience(),
            Transience::Unknown
        );
        // A degraded backend recovers on its own.
        assert!(HistoryError::Degraded("degraded".into()).is_retriable());
    }

    #[tokio::test]
    async fn retries_a_transient_failure_then_succeeds() {
        let calls = Cell::new(0usize);
        let result: Result<u32, HistoryError> = connect_with_retry("test", || {
            let n = calls.get() + 1;
            calls.set(n);
            async move {
                if n < 3 {
                    Err(classified("database is locked", Transience::Transient))
                } else {
                    Ok(42u32)
                }
            }
        })
        .await;
        assert_eq!(result.unwrap(), 42);
        assert_eq!(
            calls.get(),
            3,
            "two transient failures retried, third succeeds"
        );
    }

    #[tokio::test]
    async fn does_not_retry_a_permanent_error() {
        let calls = Cell::new(0usize);
        let result: Result<u32, HistoryError> = connect_with_retry("test", || {
            calls.set(calls.get() + 1);
            async move {
                Err::<u32, _>(classified(
                    "invalid sqlite url 'x'",
                    Transience::Permanent,
                ))
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(
            calls.get(),
            1,
            "a permanent error degrades immediately, no retry"
        );
    }

    // `start_paused` auto-advances the backoff sleeps, so the full attempt
    // budget costs no wall-clock time.
    #[tokio::test(start_paused = true)]
    async fn gives_up_after_the_attempt_budget() {
        // A backend that is transiently-but-persistently unreachable still
        // degrades rather than retrying forever.
        let calls = Cell::new(0usize);
        let result: Result<u32, HistoryError> = connect_with_retry("test", || {
            calls.set(calls.get() + 1);
            async move { Err::<u32, _>(classified("connection refused", Transience::Transient)) }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls.get(), CONNECT_ATTEMPTS);
    }

    /// A bare succeeded invocation, for the dataset derivation tests.
    fn invocation(row: &str) -> InvocationRecord {
        InvocationRecord {
            row_id: row.into(),
            parent_record_key: None,
            run_id: None,
            records_written: 5,
            duration_ms: 0,
            error: None,
            usage: None,
            batches: None,
            source_lag: None,
            rows: None,
            skipped: false,
            status: Some(InvocationStatus::Succeeded),
            feed_error: None,
            dataset: None,
        }
    }

    fn named(id: &str, uri: &str, records: u64, quarantined: u64) -> DatasetWrite {
        DatasetWrite {
            dataset_id: id.into(),
            dataset_uri: uri.into(),
            records,
            quarantined,
        }
    }

    /// A recorded dataset is the invocation's dataset; one with no URI or id,
    /// and a failed or skipped invocation, name none (#1184).
    #[test]
    fn an_invocation_names_the_dataset_it_recorded_when_it_succeeded() {
        let mut inv = invocation("a");
        inv.dataset = Some(named("d", "file://d", 5, 1));
        assert_eq!(inv.dataset_write(), Some(named("d", "file://d", 5, 1)));

        inv.dataset = Some(named("d", "", 5, 0));
        assert_eq!(inv.dataset_write(), None, "no URI, no event");
        inv.dataset = Some(named("", "file://d", 5, 0));
        assert_eq!(inv.dataset_write(), None, "no id, no event");

        inv.dataset = Some(named("d", "file://d", 5, 0));
        inv.status = Some(InvocationStatus::Failed);
        assert_eq!(inv.dataset_write(), None);
        inv.status = Some(InvocationStatus::Skipped);
        assert_eq!(inv.dataset_write(), None);
        // A record written before `status` existed is judged by its error.
        inv.status = None;
        assert!(inv.dataset_write().is_some());
        inv.error = Some("boom".into());
        assert_eq!(inv.dataset_write(), None);
        inv.error = None;
        inv.skipped = true;
        assert_eq!(inv.dataset_write(), None);
    }

    /// An invocation with no recorded dataset derives it from its usage
    /// record (what every release before dataset events stored).
    #[test]
    fn an_invocation_without_a_recorded_dataset_derives_it_from_usage() {
        use crate::usage::{PricingSpec, RecordIdentity, build_record};
        let usage = |id: Option<&str>, uri: Option<&str>| {
            build_record(
                RecordIdentity {
                    run_id: "r",
                    pipeline: "p",
                    row: "a",
                    source_kind: "csv",
                    sink_kind: "jsonl",
                    dataset_id: id.map(str::to_string),
                    dataset_uri: uri.map(str::to_string),
                },
                faucet_core::usage::UsageSnapshot {
                    dlq_records_written: 2,
                    ..Default::default()
                },
                1,
                false,
                &PricingSpec::default(),
                Utc::now(),
            )
        };
        let mut inv = invocation("a");
        inv.usage = Some(usage(Some("abc"), Some("file://x")));
        assert_eq!(inv.dataset_write(), Some(named("abc", "file://x", 5, 2)));
        // An id missing from the record is derived from the URI.
        inv.usage = Some(usage(None, Some("file://x")));
        assert_eq!(
            inv.dataset_write().map(|d| d.dataset_id),
            Some(catalog::dataset_id("file://x"))
        );
        inv.usage = Some(usage(Some("abc"), None));
        assert_eq!(inv.dataset_write(), None);
        inv.usage = Some(usage(Some("abc"), Some("")));
        assert_eq!(inv.dataset_write(), None);
        // The URI-less succeeded invocation with usage is the one counted.
        assert_eq!(invocations_without_dataset(&[inv.clone()]), 1);
        inv.usage = None;
        assert_eq!(
            invocations_without_dataset(&[inv]),
            0,
            "no usage record: a discovery row, not a lost write"
        );
    }

    /// PR #1194 review (CORE-L14): compacting an invocation drops only the
    /// detail no reader of a stored run list uses.
    #[test]
    fn compacting_an_invocation_keeps_what_its_readers_use() {
        use crate::usage::{PricingSpec, RecordIdentity, build_record};
        let mut inv = invocation("a");
        let mut usage = build_record(
            RecordIdentity {
                run_id: "r",
                pipeline: "p",
                row: "a",
                source_kind: "csv",
                sink_kind: "jsonl",
                dataset_id: Some("abc".into()),
                dataset_uri: Some("file://x".into()),
            },
            faucet_core::usage::UsageSnapshot {
                dlq_records_written: 2,
                ..Default::default()
            },
            1,
            false,
            &PricingSpec::default(),
            Utc::now(),
        );
        usage.cost.lines.push(crate::usage::CostLine {
            item: "egress".into(),
            quantity: 1.0,
            unit: "GB".into(),
            rate: 0.0,
            amount: 0.0,
        });
        usage.cost.not_reported.push("csv".into());
        inv.usage = Some(usage);
        inv.batches = Some(faucet_core::BatchOutcomes::default());
        let write = inv.dataset_write();
        assert!(write.is_some());
        inv.compact();
        assert!(inv.batches.is_none() && inv.source_lag.is_none());
        let cost = &inv.usage.as_ref().unwrap().cost;
        assert!(cost.lines.is_empty() && cost.not_reported.is_empty());
        assert_eq!(inv.dataset_write(), write);
        assert_eq!(
            inv.usage.as_ref().and_then(|u| u.dataset_id.as_deref()),
            Some("abc")
        );
    }

    #[test]
    fn writes_sum_per_dataset_in_first_seen_order() {
        let mut a = invocation("a");
        a.dataset = Some(named("x", "file://x", 3, 1));
        let mut b = invocation("b");
        b.dataset = Some(named("y", "file://y", 1, 0));
        let mut c = invocation("c");
        c.dataset = Some(named("x", "file://x-again", 4, 2));
        let got = dataset_writes_of(&[a, b, c]);
        assert_eq!(
            got,
            vec![named("x", "file://x", 7, 3), named("y", "file://y", 1, 0)]
        );
        assert!(dataset_writes_of(&[]).is_empty());
        let big =
            merge_dataset_writes([named("z", "u", u64::MAX, 0), named("z", "u", 1, u64::MAX)]);
        assert_eq!((big[0].records, big[0].quarantined), (u64::MAX, u64::MAX));
    }

    #[test]
    fn the_trigger_depth_label_reads_zero_unless_it_is_a_number() {
        let mut labels = BTreeMap::new();
        assert_eq!(trigger_depth(&labels), 0);
        labels.insert("trigger_depth".to_string(), "3".to_string());
        assert_eq!(trigger_depth(&labels), 3);
        labels.insert("trigger_depth".to_string(), "many".to_string());
        assert_eq!(trigger_depth(&labels), 0);
    }

    #[test]
    fn this_build_advertises_dataset_events() {
        assert!(INSTANCE_CAPABILITIES.contains(&CAP_DATASET_EVENTS));
        assert!(
            instance_capabilities()
                .iter()
                .any(|c| c == CAP_DATASET_EVENTS)
        );
    }

    /// A shard result built from an outcome carries no datasets.
    #[test]
    fn a_shard_outcome_alone_wrote_nothing() {
        let r = ShardResult::from(ShardOutcome::Failed);
        assert_eq!(r.outcome, ShardOutcome::Failed);
        assert!(r.datasets.is_empty());
    }
}
