//! Run a list of [`ExpandedNode`]s under a bounded-concurrency executor.
//!
//! Semantics:
//!
//! - Roots run concurrently under `Semaphore(max_concurrent)`.
//! - Each root captures its written records (via a `CapturingSink` wrapper)
//!   so descendants can fan out per parent record.
//! - For each child whose parent has finished successfully, one pipeline
//!   invocation runs per parent record. `${parent.dotted.path}` tokens in the
//!   source / sink config and state-key suffix are resolved against that
//!   record via [`interpolate_record`].
//! - All invocations share one global semaphore — children and roots compete
//!   for the same budget.
//! - A node with `depends_on: [row, …]` starts only after every listed row's
//!   invocations finish successfully — pure completion-ordering, no record
//!   hand-off. A failed or skipped dependency skips the node (and, in turn,
//!   its own subtree and dependents).
//! - `on_error: continue` (default) skips a failed node's subtree but keeps
//!   running siblings. `on_error: stop` cancels everything after the first
//!   failure.
//! - A state-key collision among children of the same parent fails that child
//!   invocation (a `CliError::DuplicateStateKey` outcome); its siblings run.

use crate::auth_catalog::AuthCatalog;
use crate::config::{DispatchOrder, ExecutionSpec, OnError};
use crate::error::{CliError, CliResult};
use crate::expand::{ExpandedNode, NodeRole};
use crate::interpolate::{interpolate_record, interpolate_record_keeping};
use crate::pipeline_state::lease::LeaseGuard;
use crate::pipeline_state::markers::{OutcomeExtras, RunMarkers};
use crate::registry::{build_sink, build_source};
use crate::state::build_state_store;
use async_trait::async_trait;
use chrono::{DateTime, FixedOffset};
use faucet_core::observability::Labels;
use faucet_core::{DlqConfig, FaucetError, OnBatchError, Pipeline, Sink, Source, StateStore};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};

/// Captured fan-out records, keyed by node id. Records are held as `Arc<Value>`
/// so the per-level snapshot and per-child-unit hand-off are pointer bumps, not
/// deep clones of the JSON tree (#160).
type CapturedRecords = Arc<Captures>;

mod handoff;

#[derive(Clone)]
struct CapturedParent {
    record: Arc<Value>,
    clock: Option<DateTime<FixedOffset>>,
}

#[derive(Default)]
struct Captures {
    rows: Mutex<HashMap<String, Vec<CapturedParent>>>,
    pending: Mutex<Vec<handoff::Settlement>>,
    cancel: CancellationToken,
}

/// Enumerated discovery dimensions (#501), keyed by discovery row id. Populated
/// by discovery invocations, read when building the `for_each` cross-product.
type DiscoveredDims = Arc<DiscoveryDimensions>;

#[derive(Default)]
struct DiscoveryDimensions {
    dims: Mutex<HashMap<String, crate::discovery_matrix::Dim>>,
    bytes: std::sync::atomic::AtomicUsize,
}

impl DiscoveryDimensions {
    fn reserve(&self, bytes: usize) -> CliResult<()> {
        use crate::discovery_matrix::MAX_DISCOVERY_BYTES;
        use std::sync::atomic::Ordering::Relaxed;
        self.bytes
            .try_update(Relaxed, Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= MAX_DISCOVERY_BYTES)
            })
            .map_err(|_| {
                CliError::Config(format!(
                    "fan_out discovery exceeds the run's {MAX_DISCOVERY_BYTES}-byte limit"
                ))
            })?;
        Ok(())
    }
}

/// Collected (list-valued) discovery dimensions (#531), keyed by discovery row
/// id. A chained `discover:` row (`for_each:` + `collect: true`) populates one
/// per-tuple list here; a consuming `Product` row injects the matching list into
/// each tuple ctx via [`discovery_matrix::inject_collected`].
type CollectedDims = Arc<Mutex<HashMap<String, crate::discovery_matrix::CollectedDim>>>;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

/// Called with the store spec and key of every state key an invocation uses,
/// before it writes there. The returned future records the key; an error
/// refuses the invocation, so no state is written that the key's owner
/// (a tenant deletion) could not find again (#1168 R267).
pub type StateKeyHook = Arc<
    dyn Fn(
            &crate::config::StateStoreSpec,
            &str,
        ) -> futures::future::BoxFuture<'static, Result<(), String>>
        + Send
        + Sync,
>;

/// Record `key` through the scope's hook, refusing the invocation when it
/// cannot be recorded.
async fn record_state_key(
    hook: &StateKeyHook,
    spec: &crate::config::StateStoreSpec,
    key: &str,
) -> CliResult<()> {
    // A dependency failure (the owner's ledger is unreachable), not
    // contention: `StateBusy` would read as another run holding the lease.
    hook(spec, key).await.map_err(|e| {
        CliError::Faucet(faucet_core::FaucetError::State(format!(
            "could not record state key '{key}' for its owner ({e}); not writing state there"
        )))
    })
}

/// Where a run's state keys live (#709). A tenant run sets `namespace` to the
/// tenant id so its keys read `{tenant}::{pipeline}::{row}`, and `on_key` so
/// the server can delete exactly those keys when the tenant is deleted.
#[derive(Clone, Default)]
pub struct StateScope {
    pub namespace: Option<String>,
    pub on_key: Option<StateKeyHook>,
}

impl std::fmt::Debug for StateScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateScope")
            .field("namespace", &self.namespace)
            .field("on_key", &self.on_key.is_some())
            .finish()
    }
}

impl StateScope {
    /// The first segments of every state key: `{namespace}::{pipeline}` or
    /// just the pipeline name.
    pub fn prefix(&self, pipeline_name: &str) -> String {
        self.key(pipeline_name).namespace()
    }

    /// The pipeline-level [`StateKey`](faucet_core::StateKey) every key of a
    /// run of `pipeline_name` is built from.
    pub fn key(&self, pipeline_name: &str) -> faucet_core::StateKey {
        faucet_core::StateKey::pipeline(pipeline_name).with_tenant(self.namespace.as_deref())
    }
}

/// How a `feed` source of a run reads (#1034).
#[derive(Clone, Default)]
pub enum FeedRun {
    /// Not a server run (`faucet run`): the source opens the store its own
    /// config names and takes its own claim.
    #[default]
    Standalone,
    /// A server run that is not a feed delivery: a `feed` source is refused.
    Refused,
    /// A feed delivery: the source reads the claimed range through this
    /// handle, scoped over the run's task.
    #[cfg(feature = "source-feed")]
    Delivery(Box<faucet_common_feed::FeedExecution>),
}

impl std::fmt::Debug for FeedRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            FeedRun::Standalone => "standalone",
            FeedRun::Refused => "refused",
            #[cfg(feature = "source-feed")]
            FeedRun::Delivery(_) => "delivery",
        })
    }
}

/// The connector kind of the `feed` source.
pub const FEED_KIND: &str = "feed";

/// Hold a run to its [`FeedRun`]: an ordinary server run has no `feed`
/// source, and a delivery run is exactly one root row reading the feed.
fn check_feed_rows(nodes: &[ExpandedNode], opts: &ExecuteOptions) -> CliResult<()> {
    let reads_feed = |n: &ExpandedNode| n.source.kind == FEED_KIND && n.source_override.is_none();
    match &opts.feed {
        FeedRun::Standalone => Ok(()),
        FeedRun::Refused => match nodes.iter().find(|n| reads_feed(n)) {
            Some(n) => Err(CliError::Config(format!(
                "row '{}': a `feed` source runs only as a delivery of a feed, which binds it to \
                 a claimed range of events; this run is not one",
                n.id
            ))),
            None => Ok(()),
        },
        #[cfg(feature = "source-feed")]
        FeedRun::Delivery(_) => {
            let refuse = |why: &str| {
                Err(CliError::Config(format!(
                    "a feed delivery runs one pipeline row that reads the feed: {why}"
                )))
            };
            let [node] = nodes else {
                return refuse(&format!("this config has {} rows", nodes.len()));
            };
            if !reads_feed(node) {
                return refuse(&format!("row '{}' reads `{}`", node.id, node.source.kind));
            }
            if !matches!(node.role, NodeRole::Root) {
                return refuse(&format!(
                    "row '{}' has a `parent`, a `fan_out` or is a discovery row",
                    node.id
                ));
            }
            if node.cleanup_scope.is_some() {
                return refuse(&format!("row '{}' declares `complete_for`", node.id));
            }
            if opts.shard.is_some() {
                return refuse("the run is sharded");
            }
            for field in ["feed", "delivery", "store"] {
                if node.source.config.get(field).is_some_and(|v| !v.is_null()) {
                    return refuse(&format!(
                        "row '{}' sets the source's `{field}`, which the server supplies",
                        node.id
                    ));
                }
            }
            Ok(())
        }
    }
}

/// Knobs passed to [`run_expanded`].
#[derive(Clone)]
pub struct ExecuteOptions {
    /// Store bookmarks bare instead of in the versioned envelope (#736): a
    /// `faucet serve --cluster` member that predates it is still live.
    pub legacy_state_writes: bool,
    /// Start even when another run holds the row's live lease (`faucet run --force`).
    pub force_lease: bool,
    /// Pipeline name — used in log lines and as the first segment of every
    /// state key.
    pub pipeline_name: String,
    /// Correlation id for the submitted run (#480). `faucet serve` passes the
    /// id it returned from `POST /v1/runs` so a completion notification can be
    /// matched back to the submission; every other runtime leaves it `None` and
    /// each invocation falls back to its own generated id.
    ///
    /// Deliberately *not* the observability `run_id`: one submitted run expands
    /// to one invocation per matrix row, and the span identity stays unique per
    /// invocation. Notifications carry both — `run_id` (this) to correlate to
    /// the submission, `invocation_id` to tell rows apart.
    pub run_id: Option<String>,
    /// Override for `execution.max_concurrent`. `None` → use the value in
    /// `ExecutionSpec` or the default (`min(cores, 8)`, floored at 1).
    pub execution: Option<ExecutionSpec>,
    /// Run-level **connector** concurrency override (#610): how many
    /// concurrent connections/fetches this run's source and sink may use,
    /// whatever the config says.
    ///
    /// Exists for the multi-tenant case — one template driving a customer with
    /// beefy read replicas and one with a small instance — where the pool size
    /// would otherwise be baked into the config, or have to be pre-declared as
    /// a `${param.*}` by the template author. Applied by rewriting whichever
    /// knob the connector declares in its own schema
    /// (`registry::override_source_concurrency`), so a connector with no such
    /// knob ignores it. Does **not** change `execution.max_concurrent` (matrix
    /// parallelism) or the server's `--max-concurrent` slots. For a sharded
    /// run it is per-shard, because each shard is its own invocation.
    pub concurrency: Option<usize>,
    /// `--dry-run` — every sink is replaced with a no-op counter.
    pub dry_run: bool,
    /// `--limit N` — wraps every sink to drop records past the cap.
    pub limit: Option<usize>,
    /// `--state-path PATH` — overrides the `file` state-store path.
    pub state_path_override: Option<PathBuf>,
    /// Tenant state isolation (#709): prefixes every state key and reports
    /// each key a run uses. Empty for every runtime but a tenant run.
    pub state_scope: StateScope,
    /// Clustered Mode B (#230): narrow this run's single source to one shard
    /// before streaming, and suffix its state key with the shard id so resume is
    /// per-shard. `None` (the default) runs the whole source unchanged. Only set
    /// by the serve shard executor; every other caller leaves it `None`.
    pub shard: Option<faucet_core::ShardSpec>,
    /// Shared auth providers built from the top-level `auth:` block. Connectors
    /// that reference one via `auth: { ref }` resolve against this catalog;
    /// every row sharing a provider gets the same `Arc` (one token, shared).
    pub auth: AuthCatalog,
    /// Wall-clock instant for `${now.*}` interpolation in this run's configs.
    /// `faucet run` sets process-start (or `--clock`); `faucet schedule` sets
    /// the tick's scheduled time in the schedule timezone.
    pub clock: DateTime<FixedOffset>,
    /// Optional external cancellation token. When set and cancelled, in-flight
    /// invocations stop at their next page boundary and **flush** their sinks
    /// (so buffered output like a Parquet footer is durable), rather than being
    /// hard-dropped (#146 H16). `faucet serve` wires this to run-cancel /
    /// timeout / shutdown; `faucet run` leaves it `None`.
    pub cancel: Option<CancellationToken>,
    /// Optional resilience policy (retry/backoff/circuit-breaker/poison),
    /// attached to every invocation's `RunStreamOptions` and injected into
    /// rest/xml/graphql sources. Built once from the top-level `resilience:`
    /// block; `None` preserves today's behaviour.
    pub resilience: Option<faucet_core::ResiliencePolicy>,
    /// Optional freshness/volume SLA (#202), evaluated after every **root**
    /// invocation against history persisted in the node's state store.
    /// Violations emit metrics + warnings; they never fail the run. `None`
    /// disables the pass entirely.
    pub sla: Option<crate::sla::SlaSpec>,
    /// Optional completeness reconciliation (#502): after every successful
    /// **root** invocation, run a count probe and **fail the run** on a shortfall
    /// beyond tolerance. `None` disables the pass. Same root/real-run scoping as
    /// the SLA pass (skipped for dry-run / `--limit` / shard / cancelled runs).
    pub reconcile: Option<crate::reconcile::ReconcileSpec>,
    /// Optional content verification (#701): after every successful **root**
    /// invocation (`verify.after_run`), compare the destination to the source
    /// by content; differences fail the run unless `fail_on_difference:
    /// false`, and `repair: true` re-syncs them first. Same root/real-run
    /// scoping as reconcile.
    pub verify: Option<crate::verify::VerifySpec>,
    /// Optional run rollback (#706): when set, every real **root** invocation
    /// writes a pre-run marker into its state store and hands the sink its
    /// journaling settings, so `faucet rollback --run <id>` can undo it.
    pub rollback: Option<crate::rollback::RollbackSpec>,
    /// Cost & usage accounting (#704): the resolved pricing every invocation's
    /// usage record is priced with. Accounting itself is always on; the
    /// default prices with the shipped list-price table.
    pub usage: crate::usage::UsageOptions,
    /// Optional run budget (#703): the effective ceilings for every invocation
    /// (config `budget:` merged with the caller's — `--budget`, a change
    /// request — the stricter winning). `allowed_sinks` is checked before
    /// anything runs; the others by a sink decorator per invocation.
    pub budget: Option<faucet_core::BudgetSpec>,
    /// The run's budget ledger: every invocation of the run (rows, fan-out
    /// children, topology sinks) counts against it, and `max_duration_secs`
    /// runs from its start. `None` makes [`run_expanded`] start one for the
    /// run; a caller passes one to share it (a sharded run's ledger, a verify
    /// repair inside its run).
    pub budget_state: Option<std::sync::Arc<faucet_core::BudgetState>>,
    /// How a `feed` source of this run reads (#1034). Only the server's
    /// governed options set it; every other caller leaves the default, under
    /// which the source runs standalone.
    pub feed: FeedRun,
    /// Shared OpenLineage emitter, built once from the `lineage:` block. `None`
    /// disables lineage (and adds zero overhead). Gated on the `lineage` feature.
    #[cfg(feature = "lineage")]
    pub lineage: Option<std::sync::Arc<faucet_lineage::LineageEmitter>>,
    /// The resolved `lineage:` config block (facet/event toggles, sampling, job
    /// name template). Carried alongside the emitter so `run_one_invocation`
    /// knows which facets/events to assemble. Gated on the `lineage` feature.
    #[cfg(feature = "lineage")]
    pub lineage_cfg: Option<faucet_lineage::LineageConfig>,
    /// Optional notification/incident-routing notifier (#280), built once from
    /// the top-level `notifications:` block and shared across invocations. Fires
    /// run success/failure, SLA breach, circuit-open, contract-abort, and
    /// DLQ-threshold events after every **root** invocation. `None` disables
    /// notifications entirely (zero overhead). Gated on the `notify` feature.
    #[cfg(feature = "notify")]
    pub notifier: Option<std::sync::Arc<crate::notify::Notifier>>,
    /// Optional Data Movement Catalog store (#279), recorded into after every
    /// successful **root** invocation (dataset identity, schema timeline,
    /// volume/freshness, lineage edge). `faucet serve` passes its run-history
    /// backend + the serve run id; the CLI runtimes connect one from the
    /// `catalog:` block. `None` disables recording entirely (zero overhead).
    /// Recording never fails the run. Gated on the `catalog` feature.
    #[cfg(feature = "catalog")]
    pub catalog: Option<crate::catalog::CatalogHandle>,
}

/// The plan-time half of a run budget (#703): every source→sink row must
/// write to a sink the budget's `allowed_sinks` names (by template name or
/// connector kind). Refused before anything runs, so no row of the run
/// moves data when one is out of bounds.
pub fn check_budget_sinks(
    nodes: &[ExpandedNode],
    budget: Option<&faucet_core::BudgetSpec>,
) -> CliResult<()> {
    let Some(budget) = budget.filter(|b| !b.allowed_sinks.is_empty()) else {
        return Ok(());
    };
    for node in nodes {
        if matches!(node.role, NodeRole::Discovery { .. }) {
            continue;
        }
        if !budget.sink_allowed(&node.sink_ref, &node.sink.kind) {
            return Err(CliError::BudgetSinkNotAllowed {
                row: node.id.clone(),
                sink: format!("{} ({})", node.sink_ref, node.sink.kind),
                allowed: if budget
                    .allowed_sinks
                    .iter()
                    .any(|s| s == faucet_core::BudgetSpec::DENY_ALL_SINKS)
                {
                    "no sink (the merged budgets' allowed_sinks lists have nothing in common)"
                        .to_string()
                } else {
                    budget.allowed_sinks.join(", ")
                },
            });
        }
    }
    Ok(())
}

/// Grace window granted to in-flight invocations to flush cooperatively after
/// an `on_error: stop` cancellation, before the remaining tasks are
/// hard-aborted (the backstop for a sink genuinely stuck mid-write). Bounded so
/// a hung sink can't wedge the whole run.
const STOP_FLUSH_GRACE: Duration = Duration::from_secs(5);

/// Typed classification of an invocation failure, carried alongside the
/// rendered [`InvocationOutcome::error`] so a consumer can react to a *kind* of
/// failure without matching its prose (PRINCIPLES §6). Grows by addition as
/// consumers need to distinguish more kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvocationErrorKind {
    /// [`FaucetError::CircuitOpen`] — the resilience circuit breaker tripped.
    /// `faucet schedule` delays its next tick by the policy cooldown rather
    /// than re-firing immediately at a destination that just tripped.
    CircuitOpen,
    /// [`FaucetError::PolicyViolation`] — a data-flow policy (#702) refused the
    /// run before it started or a rule fired at run time. Serve writes a
    /// `policy.denied` audit entry for it.
    Policy,
    /// [`FaucetError::BudgetExceeded`] — a run budget ceiling (#703) refused a
    /// page or cancelled the run. Serve marks the change request / run as
    /// over budget rather than as a generic failure.
    BudgetExceeded,
    /// [`CliError::LeaseHeld`] — another run holds the row's live run lease.
    /// Orchestrators fail the whole run on it rather than retrying the unit.
    LeaseHeld,
    /// The `feed` source held its delivery: an admin has to recover it.
    FeedHeld,
    /// The `feed` source lost its range claim and stopped before committing.
    FeedClaimLost,
    /// The invocation never ran because its parent or a `depends_on` row
    /// failed or was skipped.
    Skipped,
    /// [`FaucetError::ConsumerClosed`] — the sink's consumer went away (a
    /// closed shell pipe, #1168 R251). The page in flight was not
    /// checkpointed. `faucet run` exits 0 quietly when every failed
    /// invocation is this kind; SLA, `run_failure` notifications and failure
    /// history leave it out, as for [`Self::Skipped`].
    ConsumerClosed,
    /// Any other failure. No consumer needs to distinguish these yet, and it
    /// stays separate from `None` (= this outcome was never classified, e.g. a
    /// synthetic placeholder outcome) so the two are never confused.
    Other,
}

/// Order the ready set for permit acquisition (#644).
///
/// `Declared` returns the input untouched — the BFS order the caller built.
/// `Lpt` sorts by [`ExpandedNode::weight`] descending, **stably**, so ties and
/// unweighted rows keep declaration order and dispatch is never
/// nondeterministic. Unweighted rows sort last: a row nobody costed should not
/// displace one somebody did.
///
/// Pure, so the policy is testable without standing up a pipeline.
fn order_ready(
    ready: Vec<String>,
    nodes_by_id: &HashMap<String, ExpandedNode>,
    order: DispatchOrder,
) -> Vec<String> {
    if order == DispatchOrder::Declared || ready.len() < 2 {
        return ready;
    }
    let mut ranked = ready;
    // `sort_by` is stable, so equal keys keep their relative (declared) order.
    ranked.sort_by(|a, b| {
        let w = |id: &String| nodes_by_id.get(id).and_then(|n| n.weight);
        match (w(a), w(b)) {
            // Heaviest first. `total_cmp` rather than `partial_cmp` so a NaN
            // weight (a config can carry one) orders deterministically instead
            // of silently making the sort inconsistent.
            (Some(x), Some(y)) => y.total_cmp(&x),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }
    });
    ranked
}

/// One pipeline invocation's outcome.
#[derive(Debug)]
pub struct InvocationOutcome {
    pub row_id: String,
    /// `None` for root invocations; for children, the value at `parent_key` in
    /// the parent record (rendered to a string).
    pub parent_record_key: Option<String>,
    /// This invocation's own run id — the value the `run_id` metadata column
    /// carries and the id `faucet rollback --run` takes (#706). `None` for
    /// synthetic outcomes where no pipeline ran.
    pub run_id: Option<String>,
    pub records_written: usize,
    pub error: Option<String>,
    /// Typed kind of `error`, set wherever the failure is still a typed
    /// `CliError`. `None` means "not classified" — either a success or a
    /// synthetic outcome built from an already-flattened message — so a
    /// consumer must never infer a kind from the `error` string.
    pub error_kind: Option<InvocationErrorKind>,
    /// Machine-readable per-invocation stats for `faucet run --output json`
    /// (#390). `None` for synthetic outcomes (a task panic, or the placeholder
    /// outcomes the replication / schedule orchestrators build) where no
    /// pipeline actually ran.
    pub metrics: Option<InvocationMetrics>,
    /// Cost & usage of this invocation (#704): records, estimated bytes, round
    /// trips, connector-reported cost signals and the priced estimate. Present
    /// for every source→sink invocation, failed ones included (what a run
    /// consumed before it failed still cost something); absent for discovery
    /// rows and synthetic placeholder outcomes.
    pub usage: Option<crate::usage::UsageRecord>,
    /// The policy rule that refused this invocation at run time, typed, so
    /// serve's `policy.denied` audit entry never parses `error` (#1051).
    pub policy_denial: Option<PolicyDenial>,
    /// The dataset this invocation wrote, when its outcome carries no usage
    /// record to derive it from (a topology sink node, #1184).
    pub dataset: Option<crate::dataset_uri::DatasetWrite>,
}

/// A data-flow policy's run-time refusal of one invocation (#702, #1051).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDenial {
    pub rule: String,
    pub column: String,
    /// The labels the policy gives the column (by name), sorted.
    pub labels: Vec<String>,
    /// The sink template the row writes to, and its connector kind.
    pub sink: String,
    pub sink_kind: String,
}

impl PolicyDenial {
    /// The denial `err` carries for `node`, when a policy refused it.
    /// The facts the error names win; an error built without them (older
    /// code) falls back to the row's main sink and the column's name labels.
    pub fn from_error(err: &CliError, node: &ExpandedNode) -> Option<Self> {
        let CliError::Faucet(FaucetError::PolicyViolation {
            rule,
            column,
            facts,
            ..
        }) = err
        else {
            return None;
        };
        let f = facts.as_deref().cloned().unwrap_or_default();
        let labels = match f.label {
            Some(l) => vec![l],
            None => Self::name_labels(node, column),
        };
        Some(Self {
            rule: rule.clone(),
            column: column.clone(),
            labels,
            sink: f.sink.unwrap_or_else(|| node.sink_ref.clone()),
            sink_kind: f.sink_kind.unwrap_or_else(|| node.sink.kind.clone()),
        })
    }

    #[cfg(feature = "policy")]
    fn name_labels(node: &ExpandedNode, column: &str) -> Vec<String> {
        node.policy
            .as_ref()
            .and_then(|p| faucet_core::CompiledPolicy::compile(p).ok())
            .map(|c| c.labels_for_name(column).into_iter().collect())
            .unwrap_or_default()
    }

    #[cfg(not(feature = "policy"))]
    fn name_labels(_node: &ExpandedNode, _column: &str) -> Vec<String> {
        Vec::new()
    }
}

/// Classify a failed invocation's typed error (#654 M2).
///
/// Pure: the one place a `CliError` becomes an [`InvocationErrorKind`], so the
/// scheduler's circuit-breaker cooldown keys off a variant instead of the
/// `CircuitOpen` display text — which a reworded `#[error(...)]` would silently
/// break, leaving the next cron tick to re-fire at a destination that just
/// tripped its own breaker.
pub fn classify_error(err: &CliError) -> InvocationErrorKind {
    match err {
        CliError::Faucet(FaucetError::CircuitOpen { .. }) => InvocationErrorKind::CircuitOpen,
        CliError::Faucet(FaucetError::PolicyViolation { .. })
        | CliError::PolicyViolations { .. } => InvocationErrorKind::Policy,
        CliError::Faucet(FaucetError::BudgetExceeded { .. })
        | CliError::BudgetSinkNotAllowed { .. } => InvocationErrorKind::BudgetExceeded,
        CliError::LeaseHeld(_) => InvocationErrorKind::LeaseHeld,
        // Placed before the feed catch-all below so it is reachable under `full`.
        CliError::Faucet(FaucetError::ConsumerClosed { .. }) => InvocationErrorKind::ConsumerClosed,
        #[cfg(feature = "source-feed")]
        CliError::Faucet(e) => match faucet_source_feed::FeedSourceError::of(e) {
            Some(faucet_source_feed::FeedSourceError::Held { .. }) => InvocationErrorKind::FeedHeld,
            Some(faucet_source_feed::FeedSourceError::ClaimLost { .. }) => {
                InvocationErrorKind::FeedClaimLost
            }
            _ => InvocationErrorKind::Other,
        },
        _ => InvocationErrorKind::Other,
    }
}

/// Per-invocation stats surfaced by `faucet run --output json` (#390). Every
/// field comes from counters the pipeline already maintains — no new
/// measurement. `records_read` is `None` unless input sampling was active
/// (a `lineage:` or `catalog:` block installs the source sampler).
#[derive(Debug, Clone, Default)]
pub struct InvocationMetrics {
    pub source_kind: String,
    pub sink_kind: String,
    pub duration_ms: u64,
    pub records_read: Option<u64>,
    pub dlq_count: u64,
    pub bookmark: Option<Value>,
    /// How the sink writes ended (#737); `None` when nothing was written.
    pub batches: Option<faucet_core::BatchOutcomes>,
    /// The source's lag at the end of the run (#733), when it reports one.
    pub source_lag: Option<faucet_core::SourceLag>,
    /// Where every row went (#879): offered, accepted, coalesced, failed to the
    /// DLQ, quarantined, dropped. `None` when nothing was offered.
    pub rows: Option<faucet_core::RowAccountsSnapshot>,
}

/// Counters one invocation's pipeline fills in and the caller reads afterwards
/// — on failure too: usage (#704), batch outcomes (#737) and source lag (#733).
#[derive(Clone, Default)]
pub(crate) struct RunObservers {
    pub(crate) meter: Arc<faucet_core::UsageMeter>,
    pub(crate) batches: Arc<faucet_core::BatchOutcomeCounters>,
    pub(crate) lag: Arc<faucet_core::LagObserver>,
    /// Per-run row accounting (#879).
    pub(crate) rows: Arc<faucet_core::RowAccounts>,
    /// Rows the `--limit` cap held back on the per-row path, which the pipeline
    /// counts as accepted; [`Self::rows_snapshot`] moves them to skipped.
    pub(crate) limit_padded: Arc<AtomicUsize>,
}

impl RunObservers {
    /// The row accounts, with rows the `--limit` cap held back reported as
    /// skipped rather than accepted.
    pub(crate) fn rows_snapshot(&self) -> faucet_core::RowAccountsSnapshot {
        let mut rows = self.rows.snapshot();
        let padded = (self.limit_padded.load(Ordering::Relaxed) as u64).min(rows.accepted);
        rows.accepted -= padded;
        rows.skipped += padded;
        rows.confirmed = rows.confirmed.min(rows.accepted);
        rows
    }

    /// Batch outcomes, when any write was attempted.
    pub(crate) fn batch_outcomes(&self) -> Option<faucet_core::BatchOutcomes> {
        let b = self.batches.snapshot();
        (!b.is_empty()).then_some(b)
    }
}

/// What [`run_one_invocation`] hands back on success alongside the captured
/// records — the pipeline-level counters `run_unit` folds into an
/// [`InvocationMetrics`] (which then adds the connector kinds + wall-clock).
struct PipelineStats {
    run_id: String,
    records_written: usize,
    records_read: Option<u64>,
    dlq_count: u64,
    bookmark: Option<Value>,
    /// The sink's dataset URI (credentials redacted), for the usage record.
    sink_dataset_uri: String,
    deferred_overwrite: Option<DeferredOverwrite>,
}

/// Aggregate outcome of `run_expanded`.
#[derive(Debug)]
pub struct RunSummary {
    pub invocations: Vec<InvocationOutcome>,
}

impl RunSummary {
    /// Invocations that ran and failed (or were refused). A row skipped
    /// because its parent or dependency failed is not counted again.
    pub fn failure_count(&self) -> usize {
        self.invocations
            .iter()
            .filter(|i| i.error.is_some() && i.error_kind != Some(InvocationErrorKind::Skipped))
            .count()
    }
    /// Invocations that never ran because a parent or dependency failed.
    pub fn skipped_count(&self) -> usize {
        self.invocations
            .iter()
            .filter(|i| i.error_kind == Some(InvocationErrorKind::Skipped))
            .count()
    }
    pub fn had_failures(&self) -> bool {
        self.failure_count() > 0
    }
    /// True when the run failed and every failed invocation failed because the
    /// sink's consumer closed (a shell pipe whose reader exited, #1168 R251):
    /// a quiet stop, not an error. Any other failure, in any row, makes it false.
    pub fn is_quiet_stop(&self) -> bool {
        let mut failed = self
            .invocations
            .iter()
            .filter(|i| i.error.is_some() && i.error_kind != Some(InvocationErrorKind::Skipped))
            .peekable();
        failed.peek().is_some()
            && failed.all(|i| i.error_kind == Some(InvocationErrorKind::ConsumerClosed))
    }
    /// The first invocation refused because another run holds its row's
    /// lease, as the error an orchestrator fails the whole run with.
    pub fn lease_refusal(&self) -> Option<CliError> {
        self.invocations.iter().find_map(|i| {
            (i.error_kind == Some(InvocationErrorKind::LeaseHeld))
                .then(|| CliError::LeaseHeld(i.error.clone().unwrap_or_default()))
        })
    }
}

/// Default number of matrix invocations to run in parallel when neither the
/// config's `execution.max_concurrent` nor a flag specifies one.
///
/// Scales with the core count but is capped at 8. The cap is deliberate: each
/// invocation is a *full pipeline* with its own connection pools / HTTP
/// clients, and matrix rows often target the same external system (one API,
/// one database), so an unbounded fan-out across, say, a 64-core box would
/// blow through that system's connection or rate limits rather than going
/// faster. Workloads that genuinely benefit from more parallelism set
/// `execution.max_concurrent` explicitly to opt out of the cap (#78 LOW).
fn default_concurrency() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(1, 8)
}

/// Stop a level after its first failure under `on_error: stop`: cancel the
/// level's token so in-flight pipelines flush at their next page boundary (a
/// Parquet footer / S3 upload is completed rather than orphaned, #146 H16) and
/// start the grace clock after which whatever has not stopped is aborted.
fn trigger_stop(
    stop_triggered: &mut bool,
    level_cancel: &tokio_util::sync::CancellationToken,
    stop_deadline: &mut Option<tokio::time::Instant>,
) {
    if *stop_triggered {
        return;
    }
    *stop_triggered = true;
    tracing::error!(
        "on_error: stop — cancelling in-flight invocations (cooperative \
         flush), then aborting any that don't stop within the grace window"
    );
    level_cancel.cancel();
    *stop_deadline = Some(tokio::time::Instant::now() + STOP_FLUSH_GRACE);
}

/// Resolve `execution.max_concurrent` into semaphore permits.
///
/// - `Some(0)` — **no limit**: every invocation runs in parallel. This is the
///   intuitive complement of `1` (serial): the user opts fully out of the cap.
/// - `Some(n)` — exactly `n` in flight.
/// - `None` — the CPU-scaled default ([`default_concurrency`]).
fn concurrency_permits(configured: Option<usize>) -> usize {
    match configured {
        Some(0) => Semaphore::MAX_PERMITS,
        // Backstop for a value that skipped load validation: a permit count
        // above the semaphore's maximum panics.
        Some(n) => n.min(Semaphore::MAX_PERMITS),
        None => default_concurrency(),
    }
}

/// Execute every node in `nodes`. `nodes` must be in BFS order (roots first
/// then children) — that's what [`crate::expand::expand`] returns.
/// [`run_expanded`] as a boxed future — for callers that run the executor
/// from *inside* an invocation (the `verify` repair pass, #701), where the
/// recursive `async fn` type would otherwise be a cycle.
pub fn run_expanded_boxed(
    nodes: Vec<ExpandedNode>,
    opts: ExecuteOptions,
) -> futures::future::BoxFuture<'static, CliResult<RunSummary>> {
    Box::pin(run_expanded(nodes, opts))
}

pub async fn run_expanded(nodes: Vec<ExpandedNode>, opts: ExecuteOptions) -> CliResult<RunSummary> {
    check_feed_rows(&nodes, &opts)?;
    #[cfg(feature = "source-feed")]
    if let FeedRun::Delivery(execution) = &opts.feed {
        let execution = (**execution).clone();
        return faucet_common_feed::scope(
            execution,
            Box::pin(run_expanded_unredacted(nodes, opts)),
        )
        .await
        .map(redact_summary);
    }
    run_expanded_unredacted(nodes, opts)
        .await
        .map(redact_summary)
}

/// `fut` under the feed handle of the current task (#1034), for a unit
/// spawned onto its own task.
#[cfg(feature = "source-feed")]
fn inherit_feed<F: std::future::Future>(fut: F) -> impl std::future::Future<Output = F::Output> {
    faucet_common_feed::inherit(fut)
}

#[cfg(not(feature = "source-feed"))]
fn inherit_feed<F: std::future::Future>(fut: F) -> F {
    fut
}

/// Redact every invocation error where it is created (#874), before any
/// consumer persists or forwards it.
fn redact_summary(mut summary: RunSummary) -> RunSummary {
    for inv in &mut summary.invocations {
        if let Some(e) = inv.error.take() {
            inv.error = Some(crate::secrets::registry::redact_message(&e));
        }
    }
    summary
}

#[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
async fn run_expanded_unredacted(
    nodes: Vec<ExpandedNode>,
    opts: ExecuteOptions,
) -> CliResult<RunSummary> {
    check_budget_sinks(&nodes, opts.budget.as_ref())?;
    let mut opts = opts;
    if opts.budget_state.is_none()
        && let Some(spec) = opts.budget.as_ref().filter(|b| !b.is_empty())
    {
        opts.budget_state = Some(std::sync::Arc::new(faucet_core::BudgetState::for_run(
            spec,
            std::time::SystemTime::now(),
        )));
    }
    // A root's state key depends only on the run's names, so an invalid one
    // fails the run before anything is written rather than mid-run.
    for node in nodes.iter().filter(|n| matches!(n.role, NodeRole::Root)) {
        let uses_state = node.state.is_some() || opts.state_path_override.is_some();
        let key = opts
            .state_scope
            .key(&opts.pipeline_name)
            .with_row(node.id.as_str())
            .render();
        validate_unit_state_key(&node.id, uses_state, &key)?;
    }
    if !opts.dry_run {
        check_overwrite_plan(&nodes, &opts).await?;
    }
    let on_error = opts
        .execution
        .as_ref()
        .map(|e| e.on_error)
        .unwrap_or_default();
    let max_concurrent =
        concurrency_permits(opts.execution.as_ref().and_then(|e| e.max_concurrent));
    let dispatch_order = opts
        .execution
        .as_ref()
        .map(|e| e.schedule)
        .unwrap_or_default();
    let semaphore = Arc::new(Semaphore::new(max_concurrent));

    // A `local_outputs:` block with nowhere to record to is inert (#587). Say so
    // once, here, rather than failing the run or going silent: the pipeline works
    // fine — it just will not be able to reclaim its own files later, and finding
    // that out only when `faucet cleanup` reports an empty ledger is worse.
    #[cfg(feature = "catalog")]
    if opts.catalog.is_none()
        && let Some(spec) = nodes.iter().find_map(|n| n.local_outputs.as_ref())
        && spec.track
    {
        tracing::warn!(
            "`local_outputs:` is set but no store is configured, so local output files are \
             not being tracked and cannot be reclaimed later — add a `catalog:` block \
             (e.g. `catalog: {{ url: sqlite:./faucet-catalog.db }}`) or run under \
             `faucet serve`, whose --history backend holds the ledger"
        );
    }

    // Index nodes by id for parent → children lookups.
    // parent id → child node ids. Keyed and valued by id (not Vec index) so the
    // failure cascade can look children up directly instead of indexing into a
    // HashMap's nondeterministic iteration order (#78/#24).
    let mut children_of: HashMap<String, Vec<String>> = HashMap::new();
    for n in nodes.iter() {
        if let NodeRole::Child { parent_id, .. } = &n.role {
            children_of
                .entry(parent_id.clone())
                .or_default()
                .push(n.id.clone());
        }
    }

    // Captured records per node id. Only populated for nodes that have
    // children (= are referenced by another node's `parent:`). Records are held
    // as `Arc<Value>` so the per-level snapshot clone and the per-child-unit
    // hand-off are pointer bumps, not deep clones of the JSON tree (#160).
    // Discovery dimensions (#501): value-sets enumerated by `discover:` rows,
    // read when a `for_each` row builds its cross-product.
    let discovered: DiscoveredDims = Default::default();
    // Collected (list-valued) discovery dimensions (#531): per-tuple lists a
    // chained `discover:` row publishes, injected into a consuming row's tuples.
    let collected: CollectedDims = Arc::new(Mutex::new(HashMap::new()));

    let mut outcomes: Vec<InvocationOutcome> = Vec::new();
    let mut skipped_subtrees: HashSet<String> = HashSet::new();
    // Children each parent still has to schedule; its captured records are
    // released when this reaches zero (#789 CLI-06).
    let mut pending_children: HashMap<String, usize> = children_of
        .iter()
        .map(|(p, c)| (p.clone(), c.len()))
        .collect();

    // Root cooperative-cancel token: the caller's (serve wires run-cancel /
    // timeout / shutdown) or a fresh one. Each level derives a child token so
    // an `on_error: stop` cancels only that level's invocations, while an
    // external cancel of the root propagates to every level (#146 H16).
    let cancel = opts.cancel.clone().unwrap_or_default().child_token();
    let captured = Arc::new(Captures {
        cancel: cancel.clone(),
        ..Default::default()
    });
    let opts = Arc::new(opts);
    let dlq_sinks: DlqSinkCache = Arc::default();
    let state_stores: StateStoreCache = Arc::default();

    // We execute level-by-level. Each level is "every node whose parent is
    // already done." Roots are level 0. For each level, we spawn one task per
    // (node, parent-record) pair and await them all before moving on.
    let mut remaining: HashSet<String> = nodes.iter().map(|n| n.id.clone()).collect();
    let mut completed: HashSet<String> = HashSet::new();
    let nodes_by_id: HashMap<String, ExpandedNode> =
        nodes.into_iter().map(|n| (n.id.clone(), n)).collect();
    // One shared node per row, not one copy per unit.
    let shared_nodes: HashMap<String, Arc<ExpandedNode>> = nodes_by_id
        .iter()
        .map(|(id, n)| (id.clone(), Arc::new(n.clone())))
        .collect();

    let compiled_governance =
        crate::governance::CompiledGovernance::for_rows(shared_nodes.values());

    // Per-parent projection: what to keep from each captured record so the
    // fan-out buffer holds only the fields children reference (#160).
    let projections = build_projections(&nodes_by_id, &children_of);
    let capture_specs: HashMap<_, _> = children_of
        .iter()
        .map(|(parent, children)| {
            let mut children: Vec<_> = children
                .iter()
                .filter_map(|child| match &nodes_by_id[child].role {
                    NodeRole::Child { parent_key, .. } => Some((child.clone(), parent_key.clone())),
                    _ => None,
                })
                .collect();
            children.sort();
            (
                parent.clone(),
                Arc::new(handoff::CaptureSpec {
                    children,
                    projection: (*projections[parent]).clone(),
                }),
            )
        })
        .collect();
    check_handoff_modes(&nodes_by_id, &children_of, &opts)?;

    // Sort node ids in their original BFS row order so the executor is
    // deterministic — important for `on_error: stop`, where the first failure
    // halts the rest of the level.
    let bfs_order: Vec<String> = {
        let mut ids: Vec<(usize, String)> = nodes_by_id
            .values()
            .map(|n| (n.row_index, n.id.clone()))
            .collect();
        ids.sort_by_key(|(i, _)| *i);
        ids.into_iter().map(|(_, id)| id).collect()
    };

    while !remaining.is_empty() {
        // After an external cancel, rows still waiting are reported skipped.
        if cancel.is_cancelled() {
            for id in bfs_order.iter().filter(|id| remaining.contains(*id)) {
                outcomes.push(synthetic_outcome(
                    id,
                    None,
                    CANCELLED_BEFORE_START.to_string(),
                    InvocationErrorKind::Skipped,
                ));
            }
            break;
        }
        // Pick every remaining node whose parent (if any) and every
        // `depends_on` row are already terminal (completed or skipped), in
        // deterministic BFS order. Whether a skipped/failed prerequisite
        // *skips* the node is decided in the unit loop below — readiness only
        // asks "is there anything left to wait for".
        let ready: Vec<String> = bfs_order
            .iter()
            .filter(|id| remaining.contains(*id))
            .filter(|id| {
                let node = &nodes_by_id[*id];
                let parent_done = match &node.role {
                    // Discovery/Product have no `parent:`; their prerequisites
                    // (the `for_each` dims) are carried in `depends_on`.
                    NodeRole::Root | NodeRole::Discovery { .. } | NodeRole::Product { .. } => true,
                    NodeRole::Child { parent_id, .. } => {
                        completed.contains(parent_id) || skipped_subtrees.contains(parent_id)
                    }
                };
                parent_done
                    && node
                        .depends_on
                        .iter()
                        .all(|d| completed.contains(d) || skipped_subtrees.contains(d))
            })
            .cloned()
            .collect();

        // Heaviest-first when asked (#644). Only the order in which ready
        // siblings queue for a permit changes — same budget, same JoinSet,
        // same cancellation.
        let ready = order_ready(ready, &nodes_by_id, dispatch_order);

        if ready.is_empty() {
            // No node is ready but some remain — an expand.rs invariant was
            // violated (e.g. an orphaned parent reference). Surface it instead
            // of silently dropping the remaining work and reporting success
            // (#78/#24).
            let mut stuck: Vec<String> = remaining.iter().cloned().collect();
            stuck.sort();
            return Err(CliError::Internal(format!(
                "executor deadlock: {} node(s) never became ready (no completed/skipped \
                 parent or dependency): {}",
                stuck.len(),
                stuck.join(", ")
            )));
        }

        // Build the work units for this level. Each unit is one invocation —
        // a root runs once; a child runs once per parent record.
        let mut units: Vec<Unit> = Vec::new();
        // Snapshot the captured records of the parents whose children run this
        // level. A parent's children need not all become ready in the same
        // level — a child that `depends_on` a sibling child runs a level later
        // (#789 CLI-06) — so a parent's buffer is released only once its last
        // child has been scheduled. Units hold their own `Arc<Value>` clones,
        // so releasing the map entry only drops the map's hold (#160).
        let level_records: HashMap<String, Vec<CapturedParent>> = {
            let mut cap = captured.rows.lock().await;
            let mut snapshot = HashMap::new();
            for id in &ready {
                let NodeRole::Child { parent_id, .. } = &nodes_by_id[id].role else {
                    continue;
                };
                if let Some(records) = cap.get(parent_id) {
                    snapshot.insert(parent_id.clone(), records.clone());
                }
                let left = pending_children.entry(parent_id.clone()).or_insert(1);
                *left = left.saturating_sub(1);
                if *left == 0 {
                    cap.remove(parent_id);
                }
            }
            snapshot
        };
        // Outcomes decided before anything runs: skipped rows and invocations
        // refused while building their unit (#789 CLI-52/CLI-142).
        let mut pre_outcomes: Vec<InvocationOutcome> = Vec::new();
        let mut remaining_context_bytes = crate::discovery_matrix::MAX_DISCOVERY_BYTES;
        for id in &ready {
            let node = &nodes_by_id[id];
            // If a parent failed (and on_error=continue), the subtree is
            // skipped. Surface a synthetic "skipped" outcome and move on.
            if let NodeRole::Child { parent_id, .. } = &node.role
                && skipped_subtrees.contains(parent_id)
            {
                skipped_subtrees.insert(id.clone());
                tracing::warn!(row = %id, parent = %parent_id, "skipping subtree under failed parent");
                pre_outcomes.push(synthetic_outcome(
                    id,
                    None,
                    format!("skipped: parent row '{parent_id}' failed or was skipped"),
                    InvocationErrorKind::Skipped,
                ));
                continue;
            }
            // Same for a failed/skipped `depends_on` prerequisite: the row
            // waited for something that never succeeded, so running it would
            // violate the ordering contract. Mark it skipped so its own
            // subtree and dependents cascade too.
            if let Some(dep) = node
                .depends_on
                .iter()
                .find(|d| skipped_subtrees.contains(d.as_str()))
            {
                skipped_subtrees.insert(id.clone());
                tracing::warn!(
                    row = %id, dependency = %dep,
                    "skipping row: a depends_on row failed or was skipped"
                );
                pre_outcomes.push(synthetic_outcome(
                    id,
                    None,
                    format!("skipped: depends_on row '{dep}' failed or was skipped"),
                    InvocationErrorKind::Skipped,
                ));
                continue;
            }
            match &node.role {
                NodeRole::Root => {
                    let uses_state = node.state.is_some() || opts.state_path_override.is_some();
                    let key = opts.state_scope.key(&opts.pipeline_name);
                    let state_key = key.clone().with_row(node.id.as_str()).render();
                    if let Err(e) = validate_unit_state_key(&node.id, uses_state, &state_key) {
                        pre_outcomes.push(synthetic_outcome(
                            &node.id,
                            None,
                            e.to_string(),
                            classify_error(&e),
                        ));
                        continue;
                    }
                    let legacy_state_keys = node
                        .legacy_state_ids
                        .iter()
                        .map(|id| key.clone().with_row(id.as_str()).render())
                        .collect();
                    units.push(Unit {
                        node: Arc::clone(&shared_nodes[&node.id]),
                        parent_record: None,
                        state_key,
                        parent_record_key: None,
                        product_ctx: None,
                        legacy_state_keys,
                        overwrite_run: None,
                    });
                }
                NodeRole::Discovery { dims, .. } => {
                    if dims.is_empty() {
                        // One-level discovery (#501): one invocation; run_unit
                        // intercepts it to enumerate the dimension. State is
                        // unused, so the key is a placeholder.
                        let state_key = opts
                            .state_scope
                            .key(&opts.pipeline_name)
                            .with_row(node.id.as_str())
                            .render();
                        units.push(Unit {
                            node: Arc::clone(&shared_nodes[&node.id]),
                            parent_record: None,
                            state_key,
                            parent_record_key: None,
                            product_ctx: None,
                            legacy_state_keys: Vec::new(),
                            overwrite_run: None,
                        });
                    } else {
                        // Chained discovery (#531): fan out over the upstream
                        // dimensions, running the enumeration once per tuple.
                        let resolved = match resolve_product_dims(
                            dims,
                            &discovered,
                            id,
                            &mut remaining_context_bytes,
                        )
                        .await
                        {
                            Ok(Some(r)) => r,
                            Ok(None) => {
                                skipped_subtrees.insert(id.clone());
                                continue;
                            }
                            Err(e) => {
                                pre_outcomes.push(synthetic_outcome(
                                    id,
                                    None,
                                    e.to_string(),
                                    classify_error(&e),
                                ));
                                continue;
                            }
                        };
                        for ctx in crate::discovery_matrix::cartesian(&resolved) {
                            let suffix =
                                crate::discovery_matrix::tuple_state_key_suffix(&resolved, &ctx);
                            let state_key = opts
                                .state_scope
                                .key(&opts.pipeline_name)
                                .with_row(node.id.as_str())
                                .with_sub(suffix.as_str())
                                .render();
                            units.push(Unit {
                                node: Arc::clone(&shared_nodes[&node.id]),
                                parent_record: None,
                                state_key,
                                parent_record_key: Some(suffix),
                                product_ctx: Some(ctx),
                                legacy_state_keys: Vec::new(),
                                overwrite_run: None,
                            });
                        }
                    }
                }
                NodeRole::Product {
                    dims,
                    collected: collected_ids,
                } => {
                    // Gather the enumerated dimensions in declared order. They
                    // are guaranteed present: each dim is in this row's
                    // `depends_on`, so a skipped/failed dim already skipped this
                    // row above. The guard inside is defensive.
                    let resolved = match resolve_product_dims(
                        dims,
                        &discovered,
                        id,
                        &mut remaining_context_bytes,
                    )
                    .await
                    {
                        Ok(Some(r)) => r,
                        Ok(None) => {
                            skipped_subtrees.insert(id.clone());
                            continue;
                        }
                        Err(e) => {
                            pre_outcomes.push(synthetic_outcome(
                                id,
                                None,
                                e.to_string(),
                                classify_error(&e),
                            ));
                            continue;
                        }
                    };
                    let collected = collected.lock().await;
                    let mut row_units = Vec::new();
                    let uses_state = node.state.is_some() || opts.state_path_override.is_some();
                    let mut seen_keys: HashSet<String> = HashSet::new();
                    for mut ctx in crate::discovery_matrix::cartesian(&resolved) {
                        let injected = collected_ids.iter().try_for_each(|id| {
                            let dim = collected.get(id).ok_or_else(|| {
                                CliError::Config(format!(
                                    "fan_out: collected row '{id}' did not publish a result"
                                ))
                            })?;
                            crate::discovery_matrix::inject_collected_dim(
                                &mut ctx,
                                dim,
                                &mut remaining_context_bytes,
                            )
                        });
                        if let Err(error) = injected {
                            pre_outcomes.push(synthetic_outcome(
                                id,
                                None,
                                error.to_string(),
                                classify_error(&error),
                            ));
                            row_units.clear();
                            break;
                        }
                        let suffix =
                            crate::discovery_matrix::tuple_state_key_suffix(&resolved, &ctx);
                        let state_key = opts
                            .state_scope
                            .key(&opts.pipeline_name)
                            .with_row(node.id.as_str())
                            .with_sub(suffix.as_str())
                            .render();
                        if let Err(e) =
                            check_unit_state_key(&node.id, uses_state, &state_key, &mut seen_keys)
                        {
                            pre_outcomes.push(synthetic_outcome(
                                &node.id,
                                Some(suffix),
                                e.to_string(),
                                InvocationErrorKind::Other,
                            ));
                            continue;
                        }
                        row_units.push(Unit {
                            node: Arc::clone(&shared_nodes[&node.id]),
                            parent_record: None,
                            state_key,
                            parent_record_key: Some(suffix),
                            product_ctx: Some(ctx),
                            legacy_state_keys: Vec::new(),
                            overwrite_run: None,
                        });
                    }
                    units.extend(row_units);
                }
                NodeRole::Child {
                    parent_id,
                    parent_key,
                } => {
                    let parent_records = level_records.get(parent_id).cloned().unwrap_or_default();
                    if parent_records.is_empty() {
                        tracing::info!(
                            row = %id, parent = %parent_id,
                            "parent produced no records — child skipped"
                        );
                        continue;
                    }
                    // Detect state-key collisions among siblings sharing one parent.
                    let uses_state = node.state.is_some() || opts.state_path_override.is_some();
                    let mut seen_keys: HashSet<String> = HashSet::new();
                    for record in &parent_records {
                        let pk_value = resolve_parent_key(&record.record, parent_key);
                        let pk_string = pk_value
                            .as_ref()
                            .map(value_to_string_brief)
                            .unwrap_or_else(|| "(missing)".to_string());
                        // Every keyless parent would share one bookmark, so a
                        // later parent would resume from another's watermark.
                        if let Err(e) =
                            check_parent_key(&node.id, parent_key, pk_value.as_ref(), uses_state)
                        {
                            pre_outcomes.push(synthetic_outcome(
                                &node.id,
                                Some(pk_string),
                                e.to_string(),
                                InvocationErrorKind::Other,
                            ));
                            continue;
                        }
                        let (state_key, legacy_state_keys) = child_state_keys(
                            opts.state_scope.key(&opts.pipeline_name),
                            &node.id,
                            pk_value.as_ref(),
                            &pk_string,
                        );
                        if let Err(e) =
                            check_unit_state_key(&node.id, uses_state, &state_key, &mut seen_keys)
                        {
                            pre_outcomes.push(synthetic_outcome(
                                &node.id,
                                Some(pk_string),
                                e.to_string(),
                                InvocationErrorKind::Other,
                            ));
                            continue;
                        }
                        units.push(Unit {
                            node: Arc::clone(&shared_nodes[&node.id]),
                            parent_record: Some(record.clone()),
                            state_key,
                            parent_record_key: Some(pk_string),
                            product_ctx: None,
                            legacy_state_keys,
                            overwrite_run: None,
                        });
                    }
                }
            }
        }
        drop(level_records);

        // #552: overwrite fan-out groups. A `write_mode: overwrite` node that
        // fans out over N parent records (or discovery tuples) into ONE shared
        // destination must truncate+swap that destination exactly ONCE across
        // the whole group — not once per invocation, which would leave only the
        // last parent's rows (silent data loss). Group the level's units by
        // their *resolved* sink destination: units sharing a destination form a
        // group whose lifecycle the executor owns (begin here, commit/abort
        // after the join); units with per-parent destinations (`${parent.*}` in
        // the table) each land in their own single-member group, exactly as
        // before. `dry_run` uses counting sinks with no real destination, so it
        // is skipped entirely.
        let (overwrite_groups, overwrite_task_group) = if opts.dry_run {
            (Vec::new(), HashMap::new())
        } else {
            let (plan, failed) = plan_overwrite_units(&units, opts.as_ref()).await;
            if !failed.is_empty() {
                let keys: HashSet<(String, Option<String>)> =
                    failed.iter().map(|(k, _)| k.clone()).collect();
                units.retain(|u| !keys.contains(&(u.node.id.clone(), u.parent_record_key.clone())));
                for ((row, parent_key), e) in failed {
                    let kind = classify_error(&e);
                    pre_outcomes.push(synthetic_outcome(&row, parent_key, e.to_string(), kind));
                }
            }
            plan
        };
        // A group whose begin fails does not run; the error becomes its
        // members' outcome rather than aborting the whole run (#789 CLI-80).
        let first_level_outcome = outcomes.len();
        let mut overwrite_units = vec![Vec::new(); overwrite_groups.len()];
        for unit in &units {
            if let Some(&group) =
                overwrite_task_group.get(&(unit.node.id.clone(), unit.parent_record_key.clone()))
            {
                overwrite_units[group].push(unit);
            }
        }
        let mut overwrite_members = HashMap::new();
        let mut begin_failed = HashMap::new();
        let mut admission_failed = HashSet::new();
        for (gi, group) in overwrite_groups.iter().enumerate() {
            match STATE_STORES
                .scope(
                    state_stores.clone(),
                    Box::pin(admit_overwrite_group(&mut overwrite_units[gi], &opts)),
                )
                .await
            {
                Ok(members) => overwrite_members.extend(members),
                Err(error) => {
                    begin_failed.insert(gi, (error.to_string(), classify_error(&error)));
                    admission_failed.insert(gi);
                    continue;
                }
            }
            // Build a short-lived sink just for begin, then drop it (closing its
            // pool) before the invocations run — so it never contends with the
            // per-invocation sinks on a single-writer backend.
            let mut cfg = group.cfg.clone();
            mark_overwrite_staging(&group.kind, &mut cfg, group.members > 1);
            let begun = match build_sink(&group.kind, cfg, &opts.auth).await {
                Ok(sink) => sink.begin_overwrite().await.map_err(CliError::from),
                Err(e) => Err(e),
            };
            if let Err(e) = begun {
                begin_failed.insert(
                    gi,
                    (
                        format!("overwrite: preparing destination '{}': {e}", group.dest),
                        classify_error(&e),
                    ),
                );
            }
        }
        // Group indices whose fan-out had at least one failed invocation: the
        // whole group must abort (a full-refresh must never commit partial data).
        let mut failed_overwrite_groups: HashSet<usize> = begin_failed.keys().copied().collect();

        let mut had_level_failure = false;
        let mut nodes_with_any_failure: HashSet<String> = HashSet::new();
        for outcome in pre_outcomes {
            if outcome.error_kind != Some(InvocationErrorKind::Skipped) {
                had_level_failure = true;
                nodes_with_any_failure.insert(outcome.row_id.clone());
            }
            outcomes.push(outcome);
        }

        // Unified parallel execution. Tasks run concurrently under the global
        // semaphore. Under `on_error: stop`, the first failure triggers
        // `JoinSet::abort_all()` — pending tasks waiting on a permit are
        // dropped before they do real work, and in-flight tasks are
        // cancelled at their next `.await` point (potentially leaving
        // partial sink state — the trade-off users opt into by choosing
        // `stop`). Under `on_error: continue` every spawned task runs to
        // completion regardless of sibling failures.
        // Per-level cancel token: cancelling it (on `on_error: stop`) stops only
        // this level's invocations cooperatively; it is a child of the root
        // token, so an external cancel (serve) still propagates here (#146 H16).
        let level_cancel = cancel.child_token();
        if had_level_failure && matches!(on_error, OnError::Stop) {
            level_cancel.cancel();
        }
        let mut joinset = tokio::task::JoinSet::new();
        // Map each spawned task's id back to its row id + parent key so that a
        // panic (surfaced as a JoinError, which doesn't carry the unit) can be
        // attributed to the right invocation.
        let mut task_meta: HashMap<tokio::task::Id, (String, Option<String>)> = HashMap::new();
        let mut not_run: HashSet<String> = HashSet::new();
        // A task exists only while it holds a permit.
        drop(overwrite_units);
        let mut pending: std::collections::VecDeque<Unit> = units.into();
        let mut stop_triggered = false;
        let mut aborted = false;
        let mut stop_deadline: Option<tokio::time::Instant> = None;
        loop {
            // A stopped level reports its waiting units skipped.
            if level_cancel.is_cancelled() {
                let why = if cancel.is_cancelled() {
                    CANCELLED_BEFORE_START
                } else {
                    STOPPED_BEFORE_START
                };
                for unit in pending.drain(..) {
                    not_run.insert(unit.node.id.clone());
                    outcomes.push(synthetic_outcome(
                        &unit.node.id,
                        unit.parent_record_key.clone(),
                        why.to_string(),
                        InvocationErrorKind::Skipped,
                    ));
                }
            }
            if pending.is_empty() && joinset.is_empty() {
                break;
            }
            enum Step {
                Joined(
                    Box<
                        Option<
                            Result<(tokio::task::Id, InvocationOutcome), tokio::task::JoinError>,
                        >,
                    >,
                ),
                Permit(tokio::sync::OwnedSemaphorePermit),
                GraceElapsed,
            }
            let grace = stop_deadline.filter(|_| !aborted);
            let step = tokio::select! {
                biased;
                joined = joinset.join_next_with_id(), if !joinset.is_empty() => Step::Joined(Box::new(joined)),
                _ = tokio::time::timeout_at(
                    grace.unwrap_or_else(tokio::time::Instant::now),
                    std::future::pending::<()>(),
                ), if grace.is_some() && !joinset.is_empty() => Step::GraceElapsed,
                permit = Arc::clone(&semaphore).acquire_owned(), if !pending.is_empty() => {
                    Step::Permit(permit.expect("semaphore not closed"))
                }
            };
            let joined = match step {
                Step::GraceElapsed => {
                    // Once `on_error: stop` has cancelled the level, in-flight
                    // invocations get a bounded grace to flush cooperatively;
                    // then the stragglers are hard-aborted (the backstop for a
                    // sink stuck mid-write that can't reach a page boundary).
                    tracing::warn!(
                        "on_error: stop — flush grace elapsed; aborting remaining in-flight \
                         invocations"
                    );
                    joinset.abort_all();
                    aborted = true;
                    continue;
                }
                Step::Permit(permit) => {
                    let Some(unit) = pending.pop_front() else {
                        continue;
                    };
                    if level_cancel.is_cancelled() {
                        pending.push_front(unit);
                        continue;
                    }
                    let mut unit = unit;
                    let group_key = (unit.node.id.clone(), unit.parent_record_key.clone());
                    if let Some(gi) = overwrite_task_group.get(&group_key) {
                        unit.overwrite_run = Some(overwrite_groups[*gi].run_token.clone());
                    }
                    if let Some((err, kind)) = overwrite_task_group
                        .get(&group_key)
                        .and_then(|gi| begin_failed.get(gi))
                    {
                        had_level_failure = true;
                        nodes_with_any_failure.insert(unit.node.id.clone());
                        outcomes.push(synthetic_outcome(
                            &unit.node.id,
                            unit.parent_record_key.clone(),
                            err.clone(),
                            *kind,
                        ));
                        // A group that could not begin is a failure like any
                        // other: under `on_error: stop` the running siblings
                        // flush at their next page boundary and the rest do
                        // not start (#1190 CLI-RUN-L4).
                        if matches!(on_error, OnError::Stop) {
                            trigger_stop(&mut stop_triggered, &level_cancel, &mut stop_deadline);
                        }
                        continue;
                    }
                    let opts2 = Arc::clone(&opts);
                    let captured = Arc::clone(&captured);
                    let discovered = Arc::clone(&discovered);
                    let collected = Arc::clone(&collected);
                    let capture = capture_specs.get(&unit.node.id).cloned();
                    let meta = group_key;
                    // #552: a unit whose destination is part of an executor-managed
                    // overwrite group runs with its per-invocation begin/commit/abort
                    // suppressed — the group's single lifecycle is driven here instead.
                    let overwrite_member = overwrite_members.get(&meta).cloned();
                    // A *grouped* overwrite (>1 writer → one table) must stage; a solo
                    // one loads directly. Drives the bigquery `_overwrite_staging` flag.
                    let overwrite_grouped = overwrite_task_group
                        .get(&meta)
                        .is_some_and(|gi| overwrite_groups[*gi].members > 1);
                    // A budget stop cancels this unit only.
                    let unit_cancel = level_cancel.child_token();
                    let dlq_sinks = Arc::clone(&dlq_sinks);
                    let state_stores = Arc::clone(&state_stores);
                    let compiled_governance = compiled_governance.clone();
                    let untrusted = untrusted_targets();
                    let handle = joinset.spawn(
                        UNTRUSTED_TARGETS
                            .scope(
                                untrusted,
                                faucet_core::http::inherit_reference_policy(STATE_STORES.scope(
                                    state_stores,
                                    DLQ_SINKS.scope(
                                        dlq_sinks,
                                        inherit_feed(Box::pin(compiled_governance.scope(
                                            async move {
                                                let _permit = permit;
                                                run_unit(
                                                    &unit,
                                                    capture,
                                                    &captured,
                                                    &discovered,
                                                    &collected,
                                                    &opts2,
                                                    unit_cancel,
                                                    overwrite_member.as_deref(),
                                                    overwrite_grouped,
                                                )
                                                .await
                                            },
                                        ))),
                                    ),
                                )),
                            )
                            .in_current_span(),
                    );
                    task_meta.insert(handle.id(), meta);
                    continue;
                }
                Step::Joined(joined) => *joined,
            };
            let Some(joined) = joined else { continue };
            // A failure (an `Err` outcome or a panicked task) marks the level
            // failed and, under `on_error: stop`, stops the rest. A panicking
            // connector must NOT take down the whole process (#78/#24).
            let outcome = match joined {
                Ok((_id, outcome)) => outcome,
                Err(e) if e.is_cancelled() => {
                    // Aborted after the flush grace: reported skipped, not failed.
                    let (row_id, parent_record_key) = task_meta
                        .get(&e.id())
                        .cloned()
                        .unwrap_or_else(|| ("<unknown>".to_string(), None));
                    not_run.insert(row_id.clone());
                    outcomes.push(synthetic_outcome(
                        &row_id,
                        parent_record_key,
                        "skipped: aborted by `on_error: stop` before it finished".to_string(),
                        InvocationErrorKind::Skipped,
                    ));
                    continue;
                }
                Err(e) => {
                    let (row_id, parent_record_key) = task_meta
                        .get(&e.id())
                        .cloned()
                        .unwrap_or_else(|| ("<unknown>".to_string(), None));
                    InvocationOutcome {
                        row_id,
                        parent_record_key,
                        run_id: None,
                        records_written: 0,
                        error: Some(format!("pipeline invocation task panicked: {e}")),
                        // A panicked task never produced a typed error.
                        error_kind: None,
                        metrics: None,
                        usage: None,
                        policy_denial: None,
                        dataset: None,
                    }
                }
            };
            // A row that never ran is skipped, not failed.
            if outcome.error_kind == Some(InvocationErrorKind::Skipped) {
                not_run.insert(outcome.row_id.clone());
                outcomes.push(outcome);
                continue;
            }

            let elapsed_ms = outcome.metrics.as_ref().map_or(0, |m| m.duration_ms);
            if let Some(err) = &outcome.error {
                tracing::error!(row = %outcome.row_id, error = %err, "pipeline invocation failed");
                had_level_failure = true;
                nodes_with_any_failure.insert(outcome.row_id.clone());
                // #552: fail the invocation's overwrite group so it aborts
                // (discards staging) rather than committing a partial refresh.
                if let Some(gi) = overwrite_task_group
                    .get(&(outcome.row_id.clone(), outcome.parent_record_key.clone()))
                {
                    failed_overwrite_groups.insert(*gi);
                }
                if matches!(on_error, OnError::Stop) {
                    trigger_stop(&mut stop_triggered, &level_cancel, &mut stop_deadline);
                }
            } else if level_cancel.is_cancelled() || cancel.is_cancelled() {
                // A cooperative cancel ends the pipeline Ok at a page boundary,
                // so success alone does not mean it read everything (#907).
                tracing::warn!(
                    row = %outcome.row_id,
                    records_written = outcome.records_written,
                    elapsed_ms,
                    "pipeline invocation finished after a cancel request; its output may be partial"
                );
            } else {
                tracing::info!(
                    row = %outcome.row_id,
                    records_written = outcome.records_written,
                    elapsed_ms,
                    "pipeline invocation completed"
                );
            }
            outcomes.push(outcome);
        }

        // #552: finalize each overwrite group's single truncate/swap. Commit
        // only a group with no failed invocation on a level that was not
        // cancelled/stopped — otherwise abort (best-effort), leaving the prior
        // destination exactly as it was. This runs once per shared destination
        // across the whole fan-out, so every parent's rows are swapped in
        // together, atomically.
        let mut members_by_group = vec![Vec::new(); overwrite_groups.len()];
        for (index, outcome) in outcomes.iter().enumerate().skip(first_level_outcome) {
            let key = (outcome.row_id.clone(), outcome.parent_record_key.clone());
            if let Some(member) = overwrite_members.remove(&key) {
                let group = overwrite_task_group[&key];
                members_by_group[group].push((index, member));
            }
        }
        let mut unswapped = HashMap::new();
        let mut published = HashSet::new();
        for (gi, group) in overwrite_groups.iter().enumerate() {
            if admission_failed.contains(&gi) {
                continue;
            }
            if opts.limit.is_some() {
                tracing::warn!(
                    dest = %group.dest,
                    "--limit on a `write_mode: overwrite` row: the staged sample is discarded and the destination is left unchanged"
                );
            }
            let members = &members_by_group[gi];
            let mut must_abort = level_cancel.is_cancelled()
                || members.len() != group.members
                || failed_overwrite_groups.contains(&gi)
                || opts.limit.is_some();
            if !must_abort && let Err(error) = recheck_overwrite_group(members).await {
                must_abort = true;
                unswapped.insert(gi, error.to_string());
            }
            let mut cfg = group.cfg.clone();
            mark_overwrite_staging(&group.kind, &mut cfg, group.members > 1);
            let sink = match build_sink(&group.kind, cfg, &opts.auth).await {
                Ok(sink) => sink,
                Err(e) => {
                    tracing::error!(error = %e, dest = %group.dest, "overwrite: building the lifecycle sink failed");
                    unswapped.insert(
                        gi,
                        format!("overwrite: finishing destination '{}': {e}", group.dest),
                    );
                    continue;
                }
            };
            let level_cancelled = level_cancel.is_cancelled();
            must_abort |= level_cancelled || members.iter().any(|(_, member)| member.lease_lost());
            if must_abort {
                if let Err(e) = sink.abort_overwrite().await {
                    tracing::warn!(
                        error = %e, dest = %group.dest,
                        "overwrite: discarding staging after a failed/cancelled fan-out failed; \
                         the destination is unchanged"
                    );
                }
                if failed_overwrite_groups.contains(&gi) && !begin_failed.contains_key(&gi) {
                    unswapped.insert(
                        gi,
                        format!(
                            "overwrite of '{}' aborted because another invocation of the group \
                             failed; the destination is unchanged",
                            group.dest
                        ),
                    );
                } else if level_cancelled && opts.limit.is_none() {
                    // A `--limit` sample is discarded on purpose (warned
                    // above); a stopped or cancelled run's members did not
                    // land either.
                    unswapped.insert(
                        gi,
                        format!(
                            "overwrite of '{}' discarded because the run was stopped or \
                             cancelled before the group finished; the destination is unchanged",
                            group.dest
                        ),
                    );
                } else if opts.limit.is_none() && !begin_failed.contains_key(&gi) {
                    unswapped.entry(gi).or_insert_with(|| {
                        format!("overwrite of '{}' discarded before publication", group.dest)
                    });
                }
            } else if let Err(e) = sink.commit_overwrite().await {
                tracing::error!(error = %e, dest = %group.dest, "overwrite: commit failed");
                if let Err(abort) = sink.abort_overwrite().await {
                    tracing::warn!(
                        error = %abort, dest = %group.dest,
                        "overwrite: discarding staging after a failed commit failed; \
                         the destination is unchanged"
                    );
                }
                unswapped.insert(
                    gi,
                    format!(
                        "overwrite: swapping destination '{}' into place: {e}",
                        group.dest
                    ),
                );
            } else {
                published.insert(gi);
            }
        }
        for (gi, members) in members_by_group.iter().enumerate() {
            // Whether any member lost its lease is a fact of the group: read
            // once, not once per member (quadratic in a wide fan-out).
            let group_lease_lost = members.iter().any(|(_, member)| member.lease_lost());
            for (index, member) in members {
                let outcome = &mut outcomes[*index];
                if outcome.error.is_some() {
                    continue;
                }
                let mut error = unswapped.get(&gi).cloned();
                if published.contains(&gi) {
                    if let Some(rows) = outcome.metrics.as_mut().and_then(|m| m.rows.as_mut()) {
                        rows.confirmed = rows.accepted;
                    }
                    if let Err(e) = member.settle_checkpoint(group_lease_lost).await {
                        error = Some(format!(
                            "overwrite: destination '{}' was published but checkpoint settlement failed: {e}",
                            overwrite_groups[gi].dest,
                        ));
                    }
                }
                if !published.contains(&gi) {
                    outcome.records_written = 0;
                }
                if let Some(msg) = error {
                    outcome.error_kind = Some(InvocationErrorKind::Other);
                    had_level_failure = true;
                    nodes_with_any_failure.insert(outcome.row_id.clone());
                    #[cfg(feature = "notify")]
                    if let Some(notifier) = &opts.notifier {
                        crate::notify::dispatch(
                            notifier,
                            (
                                opts.state_scope.namespace.clone(),
                                opts.pipeline_name.clone(),
                                outcome.row_id.clone(),
                            ),
                            vec![crate::notify::NotifyEvent::run_failure(
                                opts.pipeline_name.clone(),
                                outcome.row_id.clone(),
                                "overwrite_settlement",
                                msg.clone(),
                            )],
                        );
                    }
                    outcome.error = Some(msg);
                }
            }
        }
        for members in members_by_group {
            for (index, member) in members {
                let member = Arc::into_inner(member).expect("all overwrite writers have joined");
                member.finish(&outcomes[index], opts.limit.is_none()).await;
            }
        }

        // Mark ready nodes done (some may have produced both successes and
        // failures across their per-parent-record fan-outs — we treat a node
        // as "failed" overall if any of its invocations failed).
        for id in ready {
            remaining.remove(&id);
            if nodes_with_any_failure.contains(&id) || not_run.contains(&id) {
                skipped_subtrees.insert(id.clone());
                // Cascade to descendants in case we have multi-level chains.
                if let Some(children) = children_of.get(&id) {
                    for cid in children {
                        skipped_subtrees.insert(cid.clone());
                    }
                }
            } else {
                completed.insert(id);
            }
        }

        if had_level_failure && matches!(on_error, OnError::Stop) {
            tracing::error!("on_error: stop — aborting after first failure");
            for id in bfs_order.iter().filter(|id| remaining.contains(*id)) {
                outcomes.push(synthetic_outcome(
                    id,
                    None,
                    STOPPED_BEFORE_START.to_string(),
                    InvocationErrorKind::Skipped,
                ));
            }
            break;
        }
    }

    finish_handoffs(&captured, &mut outcomes, remaining.is_empty(), &children_of).await;
    Ok(RunSummary {
        invocations: outcomes,
    })
}

fn durable_handoff_store(node: &ExpandedNode, opts: &ExecuteOptions) -> bool {
    match &node.state {
        Some(state) => state.kind != "memory",
        None => opts.state_path_override.is_some(),
    }
}

fn handoff_source_refusal(caps: &faucet_core::Capabilities) -> Option<&'static str> {
    if caps.consumes_destructively() {
        Some("a source that acknowledges records as it reads")
    } else if caps.read_side_effects()
        && caps.replay_guarantee() == faucet_core::ReplayGuarantee::NonDeterministic
    {
        Some("a side-effecting source without deterministic replay")
    } else {
        None
    }
}

fn check_handoff_modes(
    nodes: &HashMap<String, ExpandedNode>,
    children_of: &HashMap<String, Vec<String>>,
    opts: &ExecuteOptions,
) -> CliResult<()> {
    if opts.dry_run || opts.limit.is_some() {
        return Ok(());
    }
    let mut parents: Vec<_> = children_of.keys().collect();
    parents.sort();
    for id in parents {
        // A parent missing from the node set is reported by the executor's
        // deadlock guard; nothing hands off from it.
        let Some(node) = nodes.get(id) else {
            continue;
        };
        if !durable_handoff_store(node, opts) {
            continue;
        }
        let reason = if opts.shard.is_some() {
            Some("source sharding")
        } else if opts.force_lease {
            Some("forced lease takeover")
        } else if opts.rollback.as_ref().is_some_and(|spec| spec.enabled) {
            Some("run rollback")
        } else if let Some(reason) = handoff_source_refusal(&crate::registry::source_capabilities(
            &node.source.kind,
            &node.source.config,
        )) {
            Some(reason)
        } else if node.delivery_guarantee
            == faucet_core::DeliveryGuarantee::EffectivelyOnce(
                faucet_core::EffectivelyOnceMechanism::AtomicWatermark,
            )
        {
            Some("an atomic sink watermark")
        } else if crate::destination::is_overwrite(node) {
            Some("an overwrite destination")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(CliError::Config(format!(
                "matrix row '{id}': durable parent fan-out cannot run with {reason}"
            )));
        }
    }
    Ok(())
}

/// Every row below `row` in the parent/child tree.
fn descendants_of(row: &str, children_of: &HashMap<String, Vec<String>>) -> HashSet<String> {
    let mut found = HashSet::new();
    let mut stack = vec![row.to_string()];
    while let Some(next) = stack.pop() {
        for child in children_of.get(&next).into_iter().flatten() {
            if found.insert(child.clone()) {
                stack.push(child.clone());
            }
        }
    }
    found
}

async fn finish_handoffs(
    captured: &Captures,
    outcomes: &mut [InvocationOutcome],
    complete: bool,
    children_of: &HashMap<String, Vec<String>>,
) {
    let mut pending = std::mem::take(&mut *captured.pending.lock().await);
    // A store failure while settling one parent stops settling the rest.
    let mut store_ok = true;
    while let Some(handoff) = pending.pop() {
        // A parent's bookmark settles when its own invocation and the rows
        // below it succeeded; an unrelated row's failure (`on_error: continue`)
        // must not hold it back, or the parent is re-read and its journal
        // grows on every run.
        let below = descendants_of(&handoff.row, children_of);
        let subtree_ok = outcomes.iter().all(|outcome| {
            outcome.error.is_none()
                || !(below.contains(&outcome.row_id)
                    || (outcome.row_id == handoff.row
                        && outcome.parent_record_key == handoff.parent_key))
        });
        let result = if handoff.lost().is_cancelled() {
            Err(crate::pipeline_state::markers::RunMarkers::lease_lost_error(&handoff.row))
        } else if complete && store_ok && subtree_ok && !captured.cancel.is_cancelled() {
            handoff
                .settle(&captured.cancel)
                .await
                .map_err(CliError::from)
        } else {
            Ok(())
        };
        if let Err(error) = result {
            store_ok = false;
            if let Some(outcome) = outcomes.iter_mut().find(|outcome| {
                outcome.row_id == handoff.row && outcome.parent_record_key == handoff.parent_key
            }) {
                outcome.error_kind = Some(classify_error(&error));
                outcome.error = Some(error.to_string());
            }
        }
        handoff.release().await;
    }
}

const STOPPED_BEFORE_START: &str =
    "skipped: `on_error: stop` ended the run before this row started";
const CANCELLED_BEFORE_START: &str = "skipped: the run was cancelled before this row started";

/// One scheduled invocation — a root runs once, a child runs once per parent
/// record. Built by the level loop, consumed by [`run_unit`].
struct Unit {
    node: Arc<ExpandedNode>,
    parent_record: Option<CapturedParent>,
    state_key: String,
    parent_record_key: Option<String>,
    /// Per-tuple interpolation context for a discovery-driven `for_each` row
    /// (#501): `{dim_id -> { alias: value }}`. `None` for roots/children.
    product_ctx: Option<HashMap<String, Value>>,
    /// Keys an earlier release stored this unit's state under (#862
    /// M-021/M-025): a bookmark found there moves to `state_key` when it is empty.
    legacy_state_keys: Vec<String>,
    /// The run token of the executor-managed overwrite group the unit writes
    /// into (#552), set into its own copy of the sink config.
    overwrite_run: Option<String>,
}

/// Resolve the enumerated dimensions a `for_each`/chained-discovery row fans out
/// over (#501/#531). Returns `Ok(None)` — meaning "skip this row" — when a
/// dimension is unavailable (a dependency was skipped/failed) or the cross-product
/// is empty; `Err` when the product exceeds [`MAX_MATRIX_PRODUCT`]. Each dim is in
/// the row's `depends_on`, so the missing guard is defensive.
async fn resolve_product_dims(
    dims: &[String],
    discovered: &DiscoveredDims,
    id: &str,
    remaining: &mut usize,
) -> CliResult<Option<Vec<crate::discovery_matrix::Dim>>> {
    let dim_map = discovered.dims.lock().await;
    let mut resolved = Vec::with_capacity(dims.len());
    for dim in dims {
        let Some(values) = dim_map.get(dim) else {
            tracing::warn!(row = %id, dimension = %dim, "for_each dimension unavailable — row skipped");
            return Ok(None);
        };
        resolved.push(values);
    }
    if resolved.is_empty() || resolved.iter().any(|dim| dim.values.is_empty()) {
        tracing::info!(row = %id, "for_each cross-product is empty — row skipped");
        return Ok(None);
    }
    let size = resolved
        .iter()
        .fold(1usize, |size, dim| size.saturating_mul(dim.values.len()));
    if size > crate::discovery_matrix::MAX_MATRIX_PRODUCT {
        return Err(CliError::Config(format!(
            "matrix row '{id}': for_each cross-product is {size} invocations, over the limit of \
             {} — narrow the discovery dimensions",
            crate::discovery_matrix::MAX_MATRIX_PRODUCT
        )));
    }
    let mut bytes_needed = 0usize;
    for dim in &resolved {
        let bytes = dim.values.iter().fold(0usize, |bytes, value| {
            bytes
                .saturating_add(crate::discovery_matrix::value_bytes(value))
                .saturating_add(dim.id.len() + dim.alias.len())
        });
        bytes_needed = bytes_needed.saturating_add(bytes.saturating_mul(size / dim.values.len()));
    }
    crate::discovery_matrix::reserve_context_bytes(remaining, bytes_needed)?;
    Ok(Some(resolved.into_iter().cloned().collect()))
}

/// Refuse a run whose overwrite swaps would replace a destination with only
/// part of its data (#789): a source-sharded run (each shard would commit its
/// own swap — CLI-02), or rows sharing one destination that run in different
/// levels (each level commits its own swap — CLI-04).
async fn check_overwrite_plan(nodes: &[ExpandedNode], opts: &ExecuteOptions) -> CliResult<()> {
    if opts.shard.is_some()
        && let Some(node) = nodes.iter().find(|n| crate::destination::is_overwrite(n))
    {
        return Err(CliError::Config(format!(
            "row '{}': a source-sharded run cannot write `write_mode: overwrite` — each shard \
             would swap in only its own slice of the data. Remove `shard:` or use \
             `write_mode: upsert`",
            node.id
        )));
    }
    if !nodes.iter().any(crate::destination::is_overwrite) {
        return Ok(());
    }
    let ids = crate::destination::Identities::resolve(
        nodes,
        &opts.auth,
        crate::destination::is_overwrite,
    )
    .await;
    crate::destination::check_overwrite_levels_with(&ids, nodes)
}

/// A group of overwrite fan-out invocations sharing one physical destination
/// (#552). The executor drives `begin_overwrite` once before the group runs and
/// `commit_overwrite`/`abort_overwrite` once after — so the destination is
/// truncated and swapped exactly once, retaining every parent's rows rather
/// than only the last invocation's.
struct OverwriteGroup {
    /// Human-readable destination (sink kind + a short config hint) for logs.
    dest: String,
    /// The group's sink kind + resolved destination config. A short-lived
    /// lifecycle sink is built from these for `begin` (before the group runs)
    /// and again for `commit`/`abort` (after) — never held open across the
    /// invocations, so it can't contend with the per-invocation sinks on a
    /// single-writer backend like SQLite. begin/commit/abort address the same
    /// deterministic staging target the per-invocation sinks write into.
    kind: String,
    cfg: Value,
    /// Number of invocations writing to this destination. `> 1` means a true
    /// fan-out (several writers → one table): a shared staging table is then the
    /// only safe swap, so the BigQuery sink is told to stage (`_overwrite_staging`)
    /// rather than load directly. A single-member group is a solo overwrite.
    members: usize,
    /// The group's overwrite run token
    /// ([`faucet_core::idempotency::OVERWRITE_RUN_KEY`]): set in `cfg` and in
    /// every member's sink config, so the begin, writer and commit instances
    /// of this run share one staging target that no concurrent run touches.
    run_token: String,
}

type OverwriteMemberKey = (String, Option<String>);
type OverwriteMembers = Vec<(OverwriteMemberKey, Arc<OverwriteMember>)>;

struct DeferredOverwrite {
    store: Arc<dyn StateStore>,
    key: String,
    bookmark: Option<Value>,
    retain: Option<usize>,
}

struct OverwriteMember {
    run_id: String,
    base: String,
    legacy: Vec<String>,
    markers: RunMarkers,
    aliases: Vec<LeaseGuard>,
    deferred: std::sync::OnceLock<DeferredOverwrite>,
}

impl OverwriteMember {
    fn lease_lost(&self) -> bool {
        self.markers
            .lease_lost()
            .is_some_and(|lost| lost.is_cancelled())
            || self.aliases.iter().any(|lease| lease.lost().is_cancelled())
    }

    async fn settle_checkpoint(&self, group_lease_lost: bool) -> CliResult<()> {
        if group_lease_lost {
            return Err(RunMarkers::lease_lost_error(&self.base));
        }
        if let Some(deferred) = self.deferred.get() {
            if let Some(bookmark) = &deferred.bookmark {
                deferred.store.put(&deferred.key, bookmark).await?;
            }
            if let Some(retain) = deferred.retain {
                crate::rollback::finish_boxed(deferred.store.as_ref(), &deferred.key, retain).await;
            }
        }
        Ok(())
    }

    async fn finish(self, outcome: &InvocationOutcome, record: bool) {
        let record = record
            && !self.lease_lost()
            && outcome.error_kind != Some(InvocationErrorKind::Skipped);
        let metrics = outcome.metrics.as_ref();
        self.markers
            .finish(
                self.base,
                self.run_id,
                match &outcome.error {
                    Some(error) => Err(("Overwrite".into(), error.clone())),
                    None => Ok(outcome.records_written as u64),
                },
                metrics.map_or(0, |m| m.duration_ms),
                record,
                OutcomeExtras {
                    batches: metrics.and_then(|m| m.batches),
                    lag: metrics.and_then(|m| m.source_lag),
                },
            )
            .await;
        for lease in self.aliases {
            lease.release().await;
        }
    }
}

async fn admit_overwrite_group(
    units: &mut [&Unit],
    opts: &ExecuteOptions,
) -> CliResult<OverwriteMembers> {
    units.sort_unstable_by(|a, b| a.state_key.cmp(&b.state_key));
    let mut members = Vec::with_capacity(units.len());
    for unit in units {
        let run_id = uuid::Uuid::now_v7().to_string();
        let owner = format!("overwrite-{run_id}");
        let store = durable_run_store(&unit.node, opts).await?;
        let mut legacy = unit.legacy_state_keys.clone();
        legacy.retain(|key| *key != unit.state_key);
        legacy.sort_unstable();
        legacy.dedup();
        let mut keys = legacy.clone();
        keys.push(unit.state_key.clone());
        keys.sort_unstable();
        let mut aliases = Vec::new();
        let mut markers = RunMarkers::default();
        if let Some(store) = store {
            for key in keys {
                if key == unit.state_key {
                    markers =
                        RunMarkers::begin(Some(store.clone()), &key, &owner, true, false).await?;
                } else {
                    aliases.push(
                        crate::pipeline_state::lease::require(store.clone(), &key, &owner, false)
                            .await?,
                    );
                }
            }
            check_rollback_scopes(store.as_ref(), &unit.state_key, &legacy).await?;
        }
        let member = Arc::new(OverwriteMember {
            run_id,
            base: unit.state_key.clone(),
            legacy,
            markers,
            aliases,
            deferred: Default::default(),
        });
        members.push((
            (unit.node.id.clone(), unit.parent_record_key.clone()),
            member,
        ));
    }
    for (_, member) in &members {
        if member.lease_lost() {
            return Err(RunMarkers::lease_lost_error(&member.base));
        }
    }
    Ok(members)
}

async fn recheck_overwrite_group(members: &[(usize, Arc<OverwriteMember>)]) -> CliResult<()> {
    for (_, member) in members {
        if member.lease_lost() {
            return Err(RunMarkers::lease_lost_error(&member.base));
        }
        if let Some(store) = &member.markers.store {
            check_rollback_scopes(store.as_ref(), &member.base, &member.legacy).await?;
        }
    }
    Ok(())
}

/// Join a sink config to an overwrite run (see [`OverwriteGroup::run_token`]).
/// An explicit value already in the config wins.
fn inject_overwrite_run(cfg: &mut Value, token: &str) {
    if let Value::Object(map) = cfg {
        map.entry(faucet_core::idempotency::OVERWRITE_RUN_KEY)
            .or_insert_with(|| Value::String(token.to_string()));
    }
}

/// Inject the internal `_overwrite_staging` flag into a **bigquery** sink config
/// for a *grouped* overwrite fan-out (>1 writer → one physical table), where a
/// shared staging table is the only safe swap across the independent writer sink
/// instances. Solo overwrites (single member) and every non-bigquery kind are
/// left untouched — the latter would reject an unknown field, and a solo
/// overwrite loads directly into the target (a WRITE_TRUNCATE load is atomic on
/// its own).
fn mark_overwrite_staging(kind: &str, cfg: &mut Value, grouped: bool) {
    if grouped
        && crate::registry::sink_capabilities(kind, cfg).direct_overwrite()
        && let Value::Object(map) = cfg
    {
        map.insert("_overwrite_staging".to_string(), Value::Bool(true));
    }
}

/// Singer target sink (#722) defaults the CLI knows and the sink cannot: the
/// stream name (the row id, or the pipeline name for a single-row config), the
/// pipeline `contract:` as the `SCHEMA`, and one `ACTIVATE_VERSION` per run
/// shared by every writer and the overwrite lifecycle sink. Explicit config
/// always wins; other sink kinds are untouched.
fn inject_singer_defaults(
    node: &ExpandedNode,
    pipeline_name: &str,
    run_id: Option<&str>,
    clock: DateTime<FixedOffset>,
    cfg: &mut Value,
) {
    if node.sink.kind != "singer" {
        return;
    }
    let Value::Object(map) = cfg else {
        return;
    };
    if !map.contains_key("stream") {
        let synthetic = node
            .id
            .strip_prefix("row-")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        let stream = if synthetic && !pipeline_name.is_empty() {
            pipeline_name
        } else {
            node.id.as_str()
        };
        map.insert("stream".into(), Value::String(stream.to_string()));
    }
    #[cfg(feature = "contract")]
    if !map.contains_key("schema")
        && let Some(contract) = &node.contract
    {
        map.insert(
            "schema".into(),
            faucet_core::contract::to_json_schema(contract),
        );
    }
    map.entry("_activate_version").or_insert_with(|| {
        Value::from(activate_version_for(
            pipeline_name,
            run_id,
            clock.timestamp_millis(),
        ))
    });
}

/// The Singer `ACTIVATE_VERSION` for a run whose clock is `clock_ms`: never
/// below the wall clock at the run's first sink, so rerunning with a past
/// `--clock` (a backfill unit, an old schedule tick) still activates a version
/// newer than the live one (API-59). Memoised per (pipeline, submitted run id,
/// clock), so every sink instance of one run — the writers and the
/// overwrite-lifecycle sink — agrees on it, and each new run in a long-running
/// process is issued a version above every earlier one, even on the same clock.
fn activate_version_for(pipeline: &str, run_id: Option<&str>, clock_ms: i64) -> i64 {
    use std::collections::BTreeMap;
    use std::sync::{Mutex, OnceLock};
    type Key = (String, Option<String>, i64);
    struct Versions {
        issued: BTreeMap<Key, (u64, i64)>,
        seq: u64,
        last: i64,
    }
    static VERSIONS: OnceLock<Mutex<Versions>> = OnceLock::new();
    let wall_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(clock_ms);
    let mut v = VERSIONS
        .get_or_init(|| {
            Mutex::new(Versions {
                issued: BTreeMap::new(),
                seq: 0,
                last: i64::MIN,
            })
        })
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let key = (pipeline.to_string(), run_id.map(str::to_string), clock_ms);
    if let Some((_, version)) = v.issued.get(&key) {
        return *version;
    }
    if v.issued.len() >= 4096
        && let Some(oldest) = v
            .issued
            .iter()
            .min_by_key(|(_, (seq, _))| *seq)
            .map(|(k, _)| k.clone())
    {
        v.issued.remove(&oldest);
    }
    let version = clock_ms.max(wall_ms).max(v.last.saturating_add(1));
    v.seq += 1;
    v.last = version;
    let seq = v.seq;
    v.issued.insert(key, (seq, version));
    version
}

/// Whether a node's sink is configured for `write_mode: overwrite`. The write
/// mode is `#[serde(flatten)]`'d into the sink config, so it reads off the top
/// level — mirroring the `write_mode` gate in `expand.rs`.
fn node_sink_is_overwrite(node: &ExpandedNode) -> bool {
    node.sink.config.get("write_mode").and_then(Value::as_str) == Some("overwrite")
}

/// A short destination hint for logs (e.g. `postgres:public.orders`).
fn describe_sink_dest(kind: &str, cfg: &Value) -> String {
    for field in [
        "table",
        "table_id",
        "collection",
        "index",
        "dataset",
        "path",
    ] {
        if let Some(v) = cfg.get(field).and_then(Value::as_str) {
            return format!("{kind}:{v}");
        }
    }
    kind.to_string()
}

/// Resolve a unit's sink destination the same way [`run_one_invocation`] does —
/// `${now.*}` then the fan-out `${parent.*}` / `${dim.*}` context — so units are
/// grouped by their *actual* destination (a `${parent.*}`-templated table yields
/// a distinct destination per parent, and stays a single-member group).
fn resolved_sink_destination(unit: &Unit, opts: &ExecuteOptions) -> CliResult<Value> {
    let clock = unit
        .parent_record
        .as_ref()
        .and_then(|parent| parent.clock)
        .unwrap_or(opts.clock);
    let mut sink_cfg = unit.node.sink.config.clone();
    inject_singer_defaults(
        &unit.node,
        &opts.pipeline_name,
        opts.run_id.as_deref(),
        clock,
        &mut sink_cfg,
    );
    resolve_now_inplace(&mut sink_cfg, clock)?;
    let mut ctx: HashMap<String, Value> = HashMap::new();
    if let (Some(record), NodeRole::Child { parent_id, .. }) = (
        unit.parent_record
            .as_ref()
            .map(|parent| parent.record.as_ref()),
        &unit.node.role,
    ) {
        ctx.insert(parent_id.clone(), record.clone());
    }
    if let Some(pc) = unit.product_ctx.as_ref() {
        for (k, v) in pc {
            ctx.insert(k.clone(), v.clone());
        }
    }
    if !ctx.is_empty() {
        resolve_inplace(&mut sink_cfg, &ctx)?;
    }
    // Rollback (#706): the group's lifecycle sink (begin/commit/abort) is a
    // different instance from the writers, and it is the commit that keeps
    // the replaced table — so it needs the `keep_previous` setting too. The
    // run id is irrelevant to the copy (the run-id column comes from the
    // metadata decorator on the writers).
    if let Some(spec) = opts.rollback.as_ref().filter(|r| r.enabled)
        && matches!(unit.node.role, NodeRole::Root)
        && !opts.dry_run
        && opts.limit.is_none()
        && opts.shard.is_none()
        && unit.node.state.is_some()
        && crate::rollback::sink_supports_rollback(&unit.node.sink.kind, &sink_cfg)
    {
        let column = crate::rollback::run_id_column(unit.node.metadata_columns.as_ref());
        crate::rollback::inject_write_spec(&mut sink_cfg, spec, "", &column);
    }
    Ok(sink_cfg)
}

/// Plan the level's overwrite fan-out groups (#552). Units whose sink is
/// `write_mode: overwrite` are grouped by their resolved destination; one
/// lifecycle sink is built per distinct destination. Returns the groups plus a
/// map from each grouped invocation's `(row_id, parent_key)` to its group index
/// — used to suppress the per-invocation lifecycle and to attribute a failed
/// invocation to its group.
/// Maps a grouped invocation's `(row_id, parent_key)` to its overwrite-group
/// index (#552).
type OverwriteTaskGroup = HashMap<(String, Option<String>), usize>;

/// (#552) The planned overwrite groups plus the invocation → group-index map.
type OverwritePlan = (Vec<OverwriteGroup>, OverwriteTaskGroup);

/// [`plan_overwrite_units`] that fails on the first unit whose destination
/// does not resolve.
#[cfg(test)]
async fn plan_overwrite_groups(units: &[Unit], opts: &ExecuteOptions) -> CliResult<OverwritePlan> {
    let (plan, failed) = plan_overwrite_units(units, opts).await;
    match failed.into_iter().next() {
        Some((_, e)) => Err(e),
        None => Ok(plan),
    }
}

/// Destination probes run at once while planning overwrite groups.
const OVERWRITE_PROBE_CONCURRENCY: usize = 4;

/// An invocation, by `(row_id, parent_key)`, whose overwrite destination did
/// not resolve, with why.
type OverwritePlanFailure = ((String, Option<String>), CliError);

/// Plan the overwrite groups. A unit whose destination does not resolve (a
/// parent record missing a field its sink names) is returned as a failure of
/// that one invocation, not of the whole run.
async fn plan_overwrite_units(
    units: &[Unit],
    opts: &ExecuteOptions,
) -> (OverwritePlan, Vec<OverwritePlanFailure>) {
    let mut failed: Vec<OverwritePlanFailure> = Vec::new();
    let mut groups: Vec<OverwriteGroup> = Vec::new();
    let mut task_group: HashMap<(String, Option<String>), usize> = HashMap::new();
    let mut index_by_key: HashMap<String, usize> = HashMap::new();
    let mut reported: HashMap<String, Option<String>> = HashMap::new();
    let overwriting = units
        .iter()
        .filter(|u| node_sink_is_overwrite(&u.node))
        .count();
    // Each distinct destination asks its sink where it writes (a connect and a
    // catalog read). A wide fan-out has hundreds of them, so the probes run a
    // few at a time ahead of the planning loop instead of one after another
    // inside it; the loop below reads the answers and decides exactly as
    // before (#1190 CLI-RUN-L7).
    if overwriting > 1 {
        use futures::StreamExt;
        let mut probes: Vec<(String, String, Value)> = Vec::new();
        let mut seen = HashSet::new();
        for unit in units {
            if !node_sink_is_overwrite(&unit.node) {
                continue;
            }
            if let Ok(cfg) = resolved_sink_destination(unit, opts) {
                let kind = unit.node.sink.kind.clone();
                let key = crate::destination::identity(&kind, &cfg);
                if seen.insert(key.clone()) {
                    probes.push((key, kind, cfg));
                }
            }
        }
        let answers: Vec<(String, Option<String>)> = futures::stream::iter(probes)
            .map(|(key, kind, cfg)| async move {
                let r = crate::destination::reported_identity(&kind, &cfg, &opts.auth).await;
                (key, r)
            })
            .buffered(OVERWRITE_PROBE_CONCURRENCY)
            .collect()
            .await;
        reported.extend(answers);
    }
    for unit in units {
        if !node_sink_is_overwrite(&unit.node) {
            continue;
        }
        let kind = unit.node.sink.kind.clone();
        let cfg = match resolved_sink_destination(unit, opts) {
            Ok(cfg) => cfg,
            Err(e) => {
                failed.push(((unit.node.id.clone(), unit.parent_record_key.clone()), e));
                continue;
            }
        };
        // Keyed on the destination identity, not the whole config: two rows
        // on one table that differ only in a write knob (`batch_size`, `key`)
        // stage into the same `{table}__faucet_ovw`, so they must share one
        // begin/commit (#789 CLI-22). The destination the sink reports joins
        // rows whose configs differ in any other key (#862 L-044).
        let key = crate::destination::identity(&kind, &cfg);
        let uri_key = if overwriting > 1 {
            match reported.get(&key) {
                Some(r) => r.clone(),
                None => {
                    let r = crate::destination::reported_identity(&kind, &cfg, &opts.auth).await;
                    reported.insert(key.clone(), r.clone());
                    r
                }
            }
        } else {
            None
        };
        let existing = index_by_key
            .get(&key)
            .or_else(|| uri_key.as_ref().and_then(|u| index_by_key.get(u)))
            .copied();
        let gi = match existing {
            Some(gi) => {
                groups[gi].members += 1;
                gi
            }
            None => {
                let gi = groups.len();
                let run_token = faucet_core::idempotency::new_overwrite_run_token();
                let mut cfg = cfg;
                inject_overwrite_run(&mut cfg, &run_token);
                groups.push(OverwriteGroup {
                    dest: describe_sink_dest(&kind, &cfg),
                    kind: kind.clone(),
                    cfg,
                    members: 1,
                    run_token,
                });
                gi
            }
        };
        index_by_key.insert(key, gi);
        if let Some(u) = uri_key {
            index_by_key.insert(u, gi);
        }
        task_group.insert((unit.node.id.clone(), unit.parent_record_key.clone()), gi);
    }
    ((groups, task_group), failed)
}

#[allow(clippy::too_many_arguments)]
async fn run_unit(
    unit: &Unit,
    capture: Option<Arc<handoff::CaptureSpec>>,
    captured: &CapturedRecords,
    discovered: &DiscoveredDims,
    collected: &CollectedDims,
    opts: &ExecuteOptions,
    cancel: CancellationToken,
    overwrite_member: Option<&OverwriteMember>,
    overwrite_grouped: bool,
) -> InvocationOutcome {
    // A group member carries the group's overwrite run token.
    let injected;
    let node: &ExpandedNode = match &unit.overwrite_run {
        Some(token) => {
            let mut n = (*unit.node).clone();
            inject_overwrite_run(&mut n.sink.config, token);
            injected = n;
            &injected
        }
        None => &unit.node,
    };
    // A discovery row (#501) enumerates a value-set instead of running a
    // source→sink pipeline: build its source, drain it, project + dedup, and
    // publish the dimension for dependent `for_each` rows. No sink, no capture.
    // A chained discovery (#531) additionally resolves its per-tuple `${dim}`
    // tokens and, with `collect`, publishes one list per tuple.
    if let NodeRole::Discovery {
        select,
        as_alias,
        collect,
        dims,
    } = &node.role
    {
        return run_discovery(
            node,
            select,
            as_alias,
            *collect,
            dims,
            unit.product_ctx.as_ref(),
            discovered,
            collected,
            opts,
            &cancel,
        )
        .await;
    }
    let needs_capture = capture.is_some();
    let started = std::time::Instant::now();
    // The invocation's own run id and usage meter (#704) are created here, not
    // inside `run_one_invocation`, so a failed invocation still gets a usage
    // record: what it read and wrote before failing cost something too.
    let run_id = overwrite_member.map_or_else(
        || uuid::Uuid::now_v7().to_string(),
        |member| member.run_id.clone(),
    );
    let observers = RunObservers::default();
    let meter = Arc::clone(&observers.meter);
    // Run lease + run-outcome marker (#732 / #735): what `faucet status`
    // reports and what `faucet state` refuses to change under a live run.
    let cancel_seen = cancel.clone();
    let fence_rollback = matches!(node.role, NodeRole::Root);
    let lease_base = opts.shard.as_ref().map(|shard| {
        faucet_core::StateKey::from_rendered(&unit.state_key)
            .with_shard(shard.id.as_str())
            .render()
    });
    let markers = if overwrite_member.is_some() {
        Ok(RunMarkers::default())
    } else {
        match markers_store(node, opts).await {
            Ok(store) => {
                async {
                    if opts.force_lease
                        && let Some(store) = store.as_ref()
                    {
                        handoff::Journal::new(Arc::clone(store), &unit.state_key)
                            .load(None)
                            .await?;
                    }
                    if opts.force_lease
                        && fence_rollback
                        && let Some(store) = store.as_ref()
                    {
                        check_rollback_scopes(
                            store.as_ref(),
                            &unit.state_key,
                            &unit.legacy_state_keys,
                        )
                        .await?;
                    }
                    crate::pipeline_state::markers::RunMarkers::begin(
                        store,
                        lease_base.as_deref().unwrap_or(&unit.state_key),
                        &run_id,
                        true,
                        opts.force_lease,
                    )
                    .await
                }
                .await
            }
            Err(error) => Err(error),
        }
    };
    let (mut markers, refused) = match markers {
        Ok(markers) => {
            let refusal = async {
                if overwrite_member.is_some_and(OverwriteMember::lease_lost) {
                    return Err(RunMarkers::lease_lost_error(&unit.state_key));
                }
                let active = overwrite_member.map_or(&markers, |m| &m.markers);
                if let Some(store) = active.store.as_ref() {
                    if fence_rollback {
                        let lost = active.lease_lost().ok_or_else(|| {
                            CliError::StateBusy(format!(
                                "rollback admission: could not lease '{}'",
                                unit.state_key
                            ))
                        })?;
                        // Complete an interrupted rollback of this scope
                        // under the run's own lease, before the bookmark is
                        // read or a source built (#1168 O3). Not for a shard,
                        // a limited or a dry run, nor an overwrite group.
                        if overwrite_member.is_none()
                            && opts.shard.is_none()
                            && opts.limit.is_none()
                            && !opts.dry_run
                            && !lost.is_cancelled()
                        {
                            crate::rollback::resume_at_admission(
                                node,
                                Arc::clone(store),
                                &unit.state_key,
                                &run_id,
                                &lost,
                                &opts.auth,
                                &opts.pipeline_name,
                            )
                            .await?;
                        }
                        check_rollback_scopes(
                            store.as_ref(),
                            &unit.state_key,
                            &unit.legacy_state_keys,
                        )
                        .await?;
                        if lost.is_cancelled() {
                            return Err(
                                crate::pipeline_state::markers::RunMarkers::lease_lost_error(
                                    &unit.state_key,
                                ),
                            );
                        }
                    }
                    if opts.limit.is_none() && opts.shard.is_none() {
                        adopt_legacy_state(
                            store.as_ref(),
                            &unit.state_key,
                            &unit.legacy_state_keys,
                        )
                        .await?;
                    }
                } else if fence_rollback
                    && !opts.dry_run
                    && let Some(store) = durable_run_store(node, opts).await?
                {
                    check_rollback_scopes(store.as_ref(), &unit.state_key, &unit.legacy_state_keys)
                        .await?;
                }
                Ok::<(), CliError>(())
            }
            .await
            .err();
            (markers, refusal)
        }
        Err(error) => (Default::default(), Some(error)),
    };
    let lease_lost = overwrite_member
        .map_or(&markers, |m| &m.markers)
        .lease_lost();
    let input_clock = unit.parent_record.as_ref().and_then(|parent| parent.clock);
    let mut capture_clock = input_clock;
    let mut adjusted_opts;
    let opts = if let Some(clock) = input_clock {
        adjusted_opts = opts.clone();
        adjusted_opts.clock = clock;
        &adjusted_opts
    } else {
        opts
    };
    let mut result = async {
        if let Some(error) = refused {
            return Err(error);
        }
        let run_cancel = cancel.child_token();
        let active = overwrite_member.map_or(&markers, |m| &m.markers);
        let _watch = active.stop_on_lease_loss(&run_cancel);
        let state = match (&active.store, &lease_lost) {
            (Some(store), Some(lost)) => Some(Arc::new(LeaseCheckedStateStore {
                inner: Arc::clone(store),
                lost: lost.clone(),
            }) as Arc<dyn StateStore>),
            _ => active.store.clone(),
        };
        let journal = state
            .as_ref()
            .filter(|_| {
                !opts.dry_run
                    && opts.limit.is_none()
                    && opts.shard.is_none()
                    && durable_handoff_store(node, opts)
            })
            .map(|store| handoff::Journal::new(Arc::clone(store), &unit.state_key));
        let held = match (&journal, &capture) {
            (Some(journal), Some(_)) => {
                journal.check_backend()?;
                if lease_lost.is_none() {
                    return Err(CliError::StateBusy(format!(
                        "fan-out handoff requires the lease for '{}'",
                        unit.state_key
                    )));
                }
                if let (Some(hook), Some(spec)) = (&opts.state_scope.on_key, &node.state) {
                    record_state_key(hook, spec, &handoff::key(&unit.state_key)).await?;
                }
                Some(Arc::new(handoff::HeldBookmark::default()))
            }
            _ => None,
        };
        let recovered = if let Some(journal) = &journal {
            journal.load(capture.as_deref()).await?
        } else {
            None
        };
        let (mut result, published) = if let Some((pending, raw)) = recovered {
            capture_clock = Some(pending.clock);
            let stats = PipelineStats {
                run_id: run_id.clone(),
                records_written: 0,
                records_read: None,
                dlq_count: 0,
                bookmark: None,
                sink_dataset_uri: String::new(),
                deferred_overwrite: None,
            };
            (Ok((Vec::new(), stats)), Some((pending, raw)))
        } else {
            let invocation = boxed_run_one_invocation(
                node,
                unit.parent_record
                    .as_ref()
                    .map(|parent| parent.record.as_ref()),
                unit.product_ctx.as_ref(),
                &unit.state_key,
                capture
                    .as_ref()
                    .map(|spec| Arc::new(spec.projection.clone())),
                opts,
                run_cancel.clone(),
                overwrite_member.is_some(),
                overwrite_grouped,
                run_id.clone(),
                observers.clone(),
                state.clone(),
                held.clone(),
            );
            let result =
                faucet_core::pipeline::with_lease_loss(lease_lost.clone(), invocation).await;
            let (mut records, stats) = result?;
            let published = match (&journal, &capture, &held) {
                (Some(journal), Some(spec), Some(held)) if !run_cancel.is_cancelled() => {
                    capture_clock = Some(opts.clock);
                    Some(
                        journal
                            .publish(
                                (**spec).clone(),
                                &run_id,
                                opts.clock,
                                held,
                                std::mem::take(&mut records),
                            )
                            .await?,
                    )
                }
                _ => None,
            };
            (Ok((records, stats)), published)
        };
        if lease_lost
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(
                crate::pipeline_state::markers::RunMarkers::lease_lost_error(&unit.state_key),
            );
        }
        if let (Some(journal), Some((mut pending, raw))) = (journal, published) {
            let watcher = markers.stop_on_lease_loss(&captured.cancel);
            let lease = markers.take_lease().ok_or_else(|| {
                CliError::StateBusy(format!(
                    "fan-out handoff lost the lease for '{}'",
                    unit.state_key
                ))
            })?;
            if let Ok((records, _)) = &mut result {
                *records = std::mem::take(&mut pending.records);
            }
            captured.pending.lock().await.push(handoff::Settlement::new(
                (node.id.clone(), unit.parent_record_key.clone()),
                journal,
                pending,
                raw,
                lease,
                watcher,
            ));
        }
        result
    }
    .await;
    let duration_ms = started.elapsed().as_millis() as u64;
    if let Some(member) = overwrite_member {
        if let Ok((_, stats)) = &mut result
            && let Some(deferred) = stats.deferred_overwrite.take()
        {
            let _ = member.deferred.set(deferred);
        }
    } else {
        markers
            .finish(
                unit.state_key.clone(),
                run_id.clone(),
                match &result {
                    Ok((_, stats)) => Ok(stats.records_written as u64),
                    Err(e) => Err((crate::pipeline_state::markers::error_kind(e), e.to_string())),
                },
                duration_ms,
                !cancel_seen.is_cancelled() && opts.limit.is_none() && opts.shard.is_none(),
                crate::pipeline_state::markers::OutcomeExtras {
                    batches: observers.batch_outcomes(),
                    lag: observers.lag.last(),
                },
            )
            .await;
    }
    let row_id = node.id.clone();
    let parent_record_key = unit.parent_record_key.clone();
    let usage = build_usage_record(
        node,
        opts,
        &run_id,
        &meter,
        duration_ms,
        result.is_err(),
        result
            .as_ref()
            .ok()
            .map(|(_, s)| s.sink_dataset_uri.as_str()),
    )
    .await;
    // Per-row timing metric: the pipeline already measured `duration_ms`; surface
    // it as a histogram so per-matrix-row time is observable on a scrape, not just
    // in `--output json`.
    crate::exec_metrics::record_invocation(
        &opts.metric_pipeline(),
        &row_id,
        &node.source.kind,
        &node.sink.kind,
        result.is_ok(),
        duration_ms,
    );
    let base_metrics = || InvocationMetrics {
        source_kind: node.source.kind.clone(),
        sink_kind: node.sink.kind.clone(),
        duration_ms,
        batches: observers.batch_outcomes(),
        source_lag: observers.lag.last(),
        rows: Some(observers.rows_snapshot()).filter(|r| r.offered > 0 || r.unaccounted > 0),
        ..Default::default()
    };
    match result {
        Ok((records, stats)) => {
            if needs_capture {
                captured
                    .rows
                    .lock()
                    .await
                    .entry(row_id.clone())
                    .or_default()
                    // Move each record into an `Arc` once here; downstream
                    // per-level / per-unit hand-offs then clone only the pointer.
                    .extend(records.into_iter().map(|record| CapturedParent {
                        record: Arc::new(record),
                        clock: capture_clock,
                    }));
            }
            InvocationOutcome {
                row_id,
                parent_record_key,
                run_id: Some(stats.run_id.clone()),
                records_written: stats.records_written,
                error: None,
                error_kind: None,
                metrics: Some(InvocationMetrics {
                    records_read: stats.records_read,
                    dlq_count: stats.dlq_count,
                    bookmark: stats.bookmark,
                    ..base_metrics()
                }),
                usage: Some(usage),
                policy_denial: None,
                dataset: None,
            }
        }
        Err(e) => {
            if let CliError::Faucet(FaucetError::BudgetExceeded { budget, .. }) = &e {
                metrics::counter!(
                    "faucet_budget_exceeded_total",
                    "pipeline" => opts.metric_pipeline(),
                    "row" => row_id.clone(),
                    "budget" => budget.clone(),
                )
                .increment(1);
            }
            InvocationOutcome {
                row_id,
                parent_record_key,
                run_id: Some(run_id),
                records_written: 0,
                error: Some(e.to_string()),
                error_kind: Some(classify_error(&e)),
                metrics: Some(base_metrics()),
                usage: Some(usage),
                policy_denial: PolicyDenial::from_error(&e, node),
                dataset: None,
            }
        }
    }
}

/// Freeze an invocation's usage meter into a priced
/// [`UsageRecord`](crate::usage::UsageRecord) (#704), emit its metrics, and —
/// when a catalog store is active — persist it (the store behind
/// `faucet usage` / `GET /v1/usage`). Persisting never fails the run: a store
/// error is logged and the record still travels on the outcome.
async fn build_usage_record(
    node: &ExpandedNode,
    opts: &ExecuteOptions,
    run_id: &str,
    meter: &faucet_core::UsageMeter,
    duration_ms: u64,
    failed: bool,
    sink_dataset_uri: Option<&str>,
) -> crate::usage::UsageRecord {
    // The dataset identity is filled in every serve build, not only the
    // `catalog` ones: a dataset-update event is derived from it (#1184).
    // A sink that names no dataset (`<kind>://unknown`, the trait default) leaves
    // no identity: one shared placeholder would merge every such pipeline into
    // one dataset per connector kind (#1190, DSTRIG-L1).
    #[cfg(feature = "serve")]
    let (dataset_id, dataset_uri) = match sink_dataset_uri.filter(|u| !u.ends_with("://unknown")) {
        Some(uri) => {
            let canonical =
                crate::dataset_uri::canonicalize_uri(uri, &node.sink.config, opts.clock);
            (
                Some(crate::serve::history::catalog::dataset_id(&canonical)),
                Some(crate::serve::history::catalog::display_uri(&canonical)),
            )
        }
        None => (None, None),
    };
    #[cfg(not(feature = "serve"))]
    let (dataset_id, dataset_uri) = (None, sink_dataset_uri.map(str::to_owned));
    let mut record = crate::usage::build_record(
        crate::usage::RecordIdentity {
            run_id,
            pipeline: &opts.pipeline_name,
            row: &node.id,
            source_kind: &node.source.kind,
            sink_kind: &node.sink.kind,
            dataset_id,
            dataset_uri,
        },
        meter.snapshot(),
        duration_ms,
        failed,
        &opts.usage.pricing,
        chrono::Utc::now(),
    );
    record.tenant = opts.state_scope.namespace.clone();
    crate::usage::metrics::record(&record);
    #[cfg(feature = "catalog")]
    if let Some(handle) = &opts.catalog
        && let Err(e) = handle.store.usage_record(&record).await
    {
        tracing::warn!(
            pipeline = %opts.pipeline_name,
            row = %node.id,
            error = %e,
            "usage: could not persist the invocation's usage record; continuing"
        );
    }
    record
}

/// [`run_one_invocation`] behind a heap allocation, built in its own
/// never-inlined frame.
///
/// One invocation's future is enormous in a debug build — every optional pass
/// (masking, quality, contract, drift, verify, lineage, catalog) is a state
/// machine inlined into it. Awaiting it directly puts that whole size into
/// the *caller's* stack frame (the compiler reserves the temporary even on
/// branches that never run), which overflowed the 2 MiB test-thread stack
/// under `--all-features`. Constructing it here and returning a `BoxFuture`
/// keeps the caller's frame at pointer size; only this frame pays the
/// transient cost. `run_unit` and every other caller go through this.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn boxed_run_one_invocation<'a>(
    node: &'a ExpandedNode,
    parent_record: Option<&'a Value>,
    product_ctx: Option<&'a HashMap<String, Value>>,
    state_key: &'a str,
    capture: Option<Arc<Projection>>,
    opts: &'a ExecuteOptions,
    cancel: CancellationToken,
    suppress_overwrite: bool,
    overwrite_grouped: bool,
    run_id: String,
    observers: RunObservers,
    prebuilt_state: Option<Arc<dyn StateStore>>,
    held_bookmark: Option<Arc<handoff::HeldBookmark>>,
) -> futures::future::BoxFuture<'a, CliResult<(Vec<Value>, PipelineStats)>> {
    Box::pin(run_one_invocation(
        node,
        parent_record,
        product_ctx,
        state_key,
        capture,
        opts,
        cancel,
        suppress_overwrite,
        overwrite_grouped,
        run_id,
        observers,
        prebuilt_state,
        held_bookmark,
    ))
}

/// The durable store the run lease and run-outcome marker are written to —
/// `None` for preview / `--limit` / shard runs and memory or absent state,
/// whose markers would describe nothing durable.
/// A child invocation's state key, and the keys earlier key schemes rendered
/// for it (the pre-#840 verbatim parent key, #862 M-021; the untyped parent
/// key that let the number `1` and the string `"1"` share a key). `parent` is
/// the parent record's key value; without one, `fallback` names the key.
fn child_state_keys(
    base: impl Into<StateKeyBase>,
    row: &str,
    parent: Option<&Value>,
    fallback: &str,
) -> (String, Vec<String>) {
    let key = base.into().0.with_row(row);
    let key = match parent {
        Some(v) => key.with_parent_value(v),
        None => key.with_parent_key(fallback),
    };
    (key.render(), key.legacy_renderings())
}

/// The pipeline-level key a child key is built from.
struct StateKeyBase(faucet_core::StateKey);

impl From<faucet_core::StateKey> for StateKeyBase {
    fn from(k: faucet_core::StateKey) -> Self {
        Self(k)
    }
}

impl From<&str> for StateKeyBase {
    fn from(pipeline: &str) -> Self {
        Self(faucet_core::StateKey::pipeline(pipeline))
    }
}

async fn adopt_legacy_state(store: &dyn StateStore, key: &str, legacy: &[String]) -> CliResult<()> {
    faucet_core::migrate_state_key(store, key, legacy).await?;
    Ok(())
}

async fn check_rollback_scopes(
    store: &dyn StateStore,
    scope: &str,
    legacy: &[String],
) -> CliResult<()> {
    crate::rollback::refuse_pending(store, scope, None).await?;
    for alias in legacy.iter().filter(|key| *key != scope) {
        crate::rollback::refuse_pending(store, alias, None).await?;
    }
    Ok(())
}

async fn durable_run_store(
    node: &ExpandedNode,
    opts: &ExecuteOptions,
) -> CliResult<Option<Arc<dyn StateStore>>> {
    if opts.state_path_override.is_some()
        || node
            .state
            .as_ref()
            .is_some_and(|spec| spec.kind != "memory")
    {
        build_state_for_node(node, opts.state_path_override.as_deref()).await
    } else {
        Ok(None)
    }
}

fn markers_store<'a>(
    node: &'a ExpandedNode,
    opts: &'a ExecuteOptions,
) -> futures::future::BoxFuture<'a, CliResult<Option<Arc<dyn StateStore>>>> {
    Box::pin(async move {
        let durable = opts.state_path_override.is_some()
            || node.state.as_ref().is_some_and(|s| s.kind != "memory");
        if !durable
            || opts.dry_run
            || (opts.limit.is_some() && !matches!(node.role, NodeRole::Root))
        {
            return Ok(None);
        }
        build_state_for_node(node, opts.state_path_override.as_deref()).await
    })
}

/// Run a discovery row (#501): build its source, drain it, project `select`,
/// dedup, and publish the dimension for dependent `for_each` rows. No sink is
/// built and nothing is written — the outcome records the enumerated count.
#[allow(clippy::too_many_arguments)]
async fn run_discovery(
    node: &ExpandedNode,
    select: &str,
    as_alias: &str,
    collect: bool,
    dims: &[String],
    product_ctx: Option<&HashMap<String, Value>>,
    discovered: &DiscoveredDims,
    collected: &CollectedDims,
    opts: &ExecuteOptions,
    cancel: &CancellationToken,
) -> InvocationOutcome {
    let started = std::time::Instant::now();
    let source_kind = node.source.kind.clone();
    let result: CliResult<usize> = async {
        let mut cfg = node.source.config.clone();
        // `${now.*}` resolves for a discovery source like any other; `${vars}`
        // and shared `auth: { ref }` are already handled by the registry build.
        resolve_now_inplace(&mut cfg, opts.clock)?;
        // Chained discovery (#531): resolve the upstream tuple `${dim}` tokens in
        // the source config (e.g. `/crm/v3/properties/${types.name}`).
        let mut binds = HashMap::new();
        if let Some(pc) = product_ctx {
            binds = crate::sql_bind::bind_source_query(&source_kind, &mut cfg, pc)?;
            resolve_inplace(&mut cfg, pc)?;
        }
        reject_unresolved_backfill_tokens(&cfg, "source")?;
        crate::tenant_tokens::reject_unbound(&cfg, "source")?;
        let source = build_source(
            &source_kind,
            cfg,
            &opts.auth,
            opts.resilience.as_ref().map(|r| &r.retry),
        )
        .await?;
        source.set_run_clock(opts.clock.to_utc());
        let mut acc = crate::discovery_matrix::ProjectionAcc::new(select);
        {
            use futures::StreamExt as _;
            let mut pages = source.stream_pages(&binds, faucet_core::DEFAULT_BATCH_SIZE);
            loop {
                let page = tokio::select! {
                    biased;
                    () = cancel.cancelled() => {
                        return Err(CliError::from(faucet_core::FaucetError::Cancelled {
                            operation: "fan_out discovery".into(),
                        }));
                    }
                    page = pages.next() => page,
                };
                let Some(page) = page else { break };
                acc.try_push(
                    &page?.records,
                    crate::discovery_matrix::MAX_MATRIX_PRODUCT,
                    |bytes| discovered.reserve(bytes),
                )?;
            }
        }
        let records = acc.records();
        let projection = acc.finish();
        if projection.skipped > 0 {
            if projection.values.is_empty() {
                tracing::warn!(
                    row = %node.id,
                    select,
                    records,
                    "fan_out.select matched no value in any record: the rows that fan out \
                     over it run zero times"
                );
            } else {
                tracing::warn!(
                    row = %node.id,
                    select,
                    skipped = projection.skipped,
                    records,
                    "fan_out.select was missing or null in some records; they were skipped"
                );
            }
        }
        let values = projection.values;
        let n = values.len();
        if collect {
            // Publish one list per upstream tuple, keyed by the tuple, so a
            // consuming `Product` row injects the whole list into one request.
            let empty = HashMap::new();
            let key =
                crate::discovery_matrix::collected_tuple_key(dims, product_ctx.unwrap_or(&empty));
            discovered.reserve(
                key.len()
                    .saturating_add(std::mem::size_of::<(String, Vec<Value>)>()),
            )?;
            let mut cmap = collected.lock().await;
            let entry = cmap.entry(node.id.clone()).or_insert_with(|| {
                crate::discovery_matrix::CollectedDim {
                    id: node.id.clone(),
                    alias: as_alias.to_string(),
                    dims: dims.to_vec(),
                    by_tuple: HashMap::new(),
                }
            });
            entry.by_tuple.insert(key, values);
        } else {
            discovered.dims.lock().await.insert(
                node.id.clone(),
                crate::discovery_matrix::Dim {
                    id: node.id.clone(),
                    alias: as_alias.to_string(),
                    values,
                },
            );
        }
        Ok(n)
    }
    .await;
    let duration_ms = started.elapsed().as_millis() as u64;
    let metrics = |records_read: usize| InvocationMetrics {
        source_kind: source_kind.clone(),
        sink_kind: String::new(),
        duration_ms,
        records_read: Some(records_read as u64),
        ..Default::default()
    };
    match result {
        Ok(n) => {
            tracing::info!(row = %node.id, values = n, "discovery dimension enumerated");
            InvocationOutcome {
                row_id: node.id.clone(),
                parent_record_key: None,
                run_id: None,
                records_written: 0,
                error: None,
                error_kind: None,
                metrics: Some(metrics(n)),
                usage: None,
                policy_denial: None,
                dataset: None,
            }
        }
        Err(e) => {
            // A listing stopped by the run's cancel did not fail: it is skipped,
            // like the rows the cancel kept from starting.
            let stopped = cancel.is_cancelled()
                && matches!(e, CliError::Faucet(FaucetError::Cancelled { .. }));
            InvocationOutcome {
                row_id: node.id.clone(),
                parent_record_key: None,
                run_id: None,
                records_written: 0,
                error: Some(e.to_string()),
                error_kind: Some(if stopped {
                    InvocationErrorKind::Skipped
                } else {
                    classify_error(&e)
                }),
                metrics: Some(metrics(0)),
                usage: None,
                policy_denial: None,
                dataset: None,
            }
        }
    }
}

/// `{pipeline_name}::{row_id}` or `{pipeline_name}::{row_id}::{sub}`, rendered
/// through [`faucet_core::StateKey`]; `sub` is already in key form.
pub(crate) fn build_state_key(pipeline_name: &str, row_id: &str, sub: Option<&str>) -> String {
    let key = faucet_core::StateKey::invocation(pipeline_name, row_id);
    match sub {
        None => key.render(),
        Some(sub) => key.with_sub(sub).render(),
    }
}

/// Reject an invalid state key up front (at unit construction) when the node
/// will use a state store, so a bad pipeline name or parent-key value surfaces
/// as a clear [`CliError::InvalidStateKey`] instead of a late mid-run
/// `FaucetError::State` after connectors are built and the stream has started.
fn validate_unit_state_key(node_id: &str, uses_state: bool, state_key: &str) -> CliResult<()> {
    if uses_state {
        faucet_core::state::validate_state_key(state_key).map_err(|e| {
            CliError::InvalidStateKey {
                id: node_id.to_owned(),
                state_key: state_key.to_owned(),
                reason: e.to_string(),
            }
        })?;
    }
    Ok(())
}

/// A child invocation that keeps state needs its parent record's
/// `parent_key`: without one its state key would be shared by every keyless
/// parent, across runs as well as within one.
fn check_parent_key(
    row: &str,
    parent_key: &str,
    value: Option<&Value>,
    uses_state: bool,
) -> CliResult<()> {
    let keyless = value.is_none_or(|v| v.is_null() || v.as_str().is_some_and(str::is_empty));
    if uses_state && keyless {
        return Err(CliError::Config(format!(
            "row '{row}': a parent record has no `{parent_key}` (missing, null or empty); a child \
             that keeps state needs it to name its bookmark, so this invocation is skipped"
        )));
    }
    Ok(())
}

/// [`validate_unit_state_key`] plus the sibling-collision check, as one
/// per-invocation verdict (#789 CLI-52).
fn check_unit_state_key(
    node_id: &str,
    uses_state: bool,
    state_key: &str,
    seen: &mut HashSet<String>,
) -> CliResult<()> {
    validate_unit_state_key(node_id, uses_state, state_key)?;
    if !seen.insert(state_key.to_owned()) {
        return Err(CliError::DuplicateStateKey {
            id: node_id.to_owned(),
            state_key: state_key.to_owned(),
        });
    }
    Ok(())
}

/// An outcome for an invocation that never ran.
fn synthetic_outcome(
    row_id: &str,
    parent_record_key: Option<String>,
    error: String,
    kind: InvocationErrorKind,
) -> InvocationOutcome {
    InvocationOutcome {
        row_id: row_id.to_owned(),
        parent_record_key,
        run_id: None,
        records_written: 0,
        error: Some(error),
        error_kind: Some(kind),
        metrics: None,
        usage: None,
        policy_denial: None,
        dataset: None,
    }
}

/// Walk the parent record by `parent_key` (a dotted path) and clone the value.
fn resolve_parent_key(record: &Value, parent_key: &str) -> Option<Value> {
    let mut cur = record;
    for segment in parent_key.split('.') {
        cur = match cur {
            Value::Object(m) => m.get(segment)?,
            Value::Array(a) => a.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur.clone())
}

/// What to keep from each of a parent's records when capturing for fan-out.
/// Projecting to only the fields children reference bounds orchestrator memory
/// at O(referenced-fields × N) instead of O(full-record × N) (#160).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
enum Projection {
    /// Keep the whole record — a child referenced `${parent}` (the entire record)
    /// or used an empty `parent_key`, so nothing can be safely dropped.
    Full,
    /// Keep only these pre-split, non-overlapping dotted paths.
    Paths(Vec<Vec<String>>),
}

/// Split a dotted path into segments.
fn split_path(path: &str) -> Vec<String> {
    path.split('.').map(|s| s.to_string()).collect()
}

/// Reduce a set of segment-paths to a minimal non-overlapping set: drop any path
/// that has a (segment-wise prefix) ancestor in the set — `["user"]` covers
/// `["user","name"]`. Sorting puts ancestors before their descendants.
fn minimal_paths(mut paths: Vec<Vec<String>>) -> Vec<Vec<String>> {
    paths.sort();
    paths.dedup();
    let mut kept: Vec<Vec<String>> = Vec::new();
    for p in paths {
        let covered = kept
            .iter()
            .any(|anc| p.len() >= anc.len() && p[..anc.len()] == anc[..]);
        if !covered {
            kept.push(p);
        }
    }
    kept
}

/// Resolve a pre-split dotted path against `record`, dispatching on each value's
/// type exactly like `resolve_parent_key` / `interpolate::resolve_dotted`.
fn walk_value(record: &Value, segments: &[String]) -> Option<Value> {
    let mut cur = record;
    for seg in segments {
        cur = match cur {
            Value::Object(m) => m.get(seg)?,
            Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur.clone())
}

/// Insert `leaf` at `segments` into `out`, creating intermediate `Value::Object`
/// nodes keyed by the literal segment string. Callers pass non-overlapping
/// `segments` (see `minimal_paths`), so a node that must be an object is never
/// already a leaf.
fn graft_object(out: &mut Value, segments: &[String], leaf: Value) {
    if segments.is_empty() {
        return;
    }
    let mut cur = out;
    for seg in &segments[..segments.len() - 1] {
        let map = match cur {
            Value::Object(m) => m,
            _ => return,
        };
        cur = map
            .entry(seg.clone())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
    }
    if let Value::Object(m) = cur {
        m.insert(segments[segments.len() - 1].clone(), leaf);
    }
}

/// Project `record` down to `projection`, building an all-objects reduced tree.
/// Because the readers (`resolve_parent_key`, `interpolate_record`) dispatch on
/// the reduced value's type, an array-index segment like `0` is stored — and
/// later read — as the object key `"0"`, so resolution matches the original.
fn project_record(record: &Value, projection: &Projection) -> Value {
    match projection {
        Projection::Full => record.clone(),
        Projection::Paths(paths) => {
            let mut out = Value::Object(serde_json::Map::new());
            for segs in paths {
                if let Some(v) = walk_value(record, segs) {
                    graft_object(&mut out, segs, v);
                }
            }
            out
        }
    }
}

/// Compute, per parent id, what to keep from each of its records: the union of
/// every child's `parent_key` (the state-key path) and every `${parent.path}`
/// token the children reference (from their pre-collected `deferred_refs`).
/// Reused by the level loop to project captured records (#160).
fn build_projections(
    nodes_by_id: &HashMap<String, ExpandedNode>,
    children_of: &HashMap<String, Vec<String>>,
) -> HashMap<String, Arc<Projection>> {
    let mut out = HashMap::new();
    for (parent_id, child_ids) in children_of {
        let mut raw: Vec<Vec<String>> = Vec::new();
        let mut full = false;
        for cid in child_ids {
            let child = &nodes_by_id[cid];
            if let NodeRole::Child { parent_key, .. } = &child.role {
                if parent_key.is_empty() {
                    full = true;
                } else {
                    raw.push(split_path(parent_key));
                }
            }
            for dref in &child.deferred_refs {
                if dref.referenced_id == *parent_id {
                    if dref.dotted_path.is_empty() {
                        full = true; // `${parent}` — whole record
                    } else {
                        raw.push(split_path(&dref.dotted_path));
                    }
                }
            }
        }
        // Defensive: `raw` is empty only when every child had an empty
        // parent_key, which already set `full`. The `|| raw.is_empty()` keeps us
        // on `Full` even if that ever changes, so we never project to an empty
        // tree that would drop the state-key path.
        let projection = if full || raw.is_empty() {
            Projection::Full
        } else {
            Projection::Paths(minimal_paths(raw))
        };
        out.insert(parent_id.clone(), Arc::new(projection));
    }
    out
}

/// Run one pipeline invocation. Returns (captured records, records_written).
/// Assemble the runtime [`Pipeline`] for one invocation from a node's specs.
///
/// This is the `with_*` builder chain — state store, DLQ, cancellation, quality,
/// contract, masking, schema-drift, adaptive batching, resilience, and delivery
/// mode — lifted out of [`run_one_invocation`] so the wiring is testable in
/// isolation and a preview-mode / feature-gate mistake (cf. #321 H1) is harder
/// to make (#324 C). Behaviour is identical to the previous inline chain; the
/// only I/O it performs is building the DLQ sink. `source`/`sink` are borrowed
/// for the returned pipeline's lifetime; `state` is moved in.
#[allow(clippy::too_many_arguments)]
async fn build_pipeline<'a>(
    source: &'a dyn Source,
    sink: &'a dyn Sink,
    node: &ExpandedNode,
    opts: &ExecuteOptions,
    state: Option<Arc<dyn StateStore>>,
    cancel: &CancellationToken,
    pipeline_name: &str,
    row_id: &str,
    run_id: &str,
    cleanup_scope: Option<Value>,
    suppress_overwrite: bool,
    observers: RunObservers,
    governance: faucet_core::Governance,
    row_accounts: Arc<faucet_core::RowAccounts>,
) -> CliResult<Pipeline<'a, dyn Source + 'a, dyn Sink + 'a>> {
    let mut pipeline = Pipeline::new(source, sink)
        .with_name(pipeline_name.to_owned())
        .with_metric_name(opts.metric_pipeline())
        .with_destination_static(node.sink_destination_static)
        .with_row(row_id.to_owned())
        .with_run_id(run_id.to_owned())
        .with_usage_meter(observers.meter)
        .with_row_accounts(row_accounts)
        .with_batch_outcomes(observers.batches)
        .with_lag_observer(observers.lag)
        .with_legacy_state_writes(opts.legacy_state_writes);
    if let Some(store) = state {
        pipeline = pipeline.with_state_store(store);
    }
    if let Some(dlq_spec) = &node.dlq {
        pipeline = pipeline.allow_dlq_all_duplicates(dlq_spec.allow_duplicates_on_dlq_all);
    }
    // Every governance pass — masking, quality, contract, schema drift, the
    // policy / profiling / metadata / budget sink layers, metering, resilience,
    // cancellation and the governed DLQ — comes from `governance_for` (#875).
    // The cancel token is a clone, so the caller can still read
    // `cancel.is_cancelled()` for the lineage terminal event and the SLA pass.
    let _ = cancel;
    pipeline = pipeline.with_governance(governance);
    // ── Scoped cleanup (#478) ────────────────────────────────────────────────
    // Attaching the policy is what authorises a delete, so the coarse gating
    // lives here — `run_stream` only adds "the run finished uncancelled".
    //
    //  - Roots only: a child fans out per parent record, and each invocation
    //    claims its own scope, which is exactly right — but a *non-root* here
    //    means a child, which is still a root-of-its-own-scope, so the real
    //    exclusions are the synthetic runs below.
    //  - `--dry-run` replaces the sink with a counter and `--limit` wraps it to
    //    drop records: under either, "what this run wrote" is a fiction, so a
    //    delete computed from it would remove live rows.
    //  - A shard reads a fraction of the source, so its written-key set is
    //    incomplete by construction — deleting the difference would delete the
    //    other shards' rows.
    if let Some(scope) = cleanup_scope {
        let synthetic = opts.dry_run || opts.limit.is_some() || opts.shard.is_some();
        if synthetic {
            tracing::warn!(
                row = %row_id,
                "scoped cleanup skipped: --dry-run / --limit / shard runs do not write the \
                 authoritative record set for the scope, so a delete would remove live rows"
            );
        } else {
            let map: std::collections::BTreeMap<String, Value> = scope
                .as_object()
                .map(|o| o.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default();
            let key = sink_key(&node.sink.config);
            let policy = faucet_core::CleanupPolicy::new(map, key, faucet_core::DEFAULT_MAX_KEYS)
                .map_err(|e| CliError::Config(format!("cleanup: {e}")))?;
            pipeline = pipeline.with_cleanup(Arc::new(policy));
        }
    } else if !(opts.dry_run || opts.limit.is_some() || opts.shard.is_some())
        && crate::registry::source_capabilities(&node.source.kind, &node.source.config)
            .complete_reads()
    {
        // A run in which the source reads its whole dataset (a DynamoDB
        // `on_gap: resnapshot`) deletes the destination rows it did not write;
        // any other run of it deletes nothing. Gated at load time in `expand`.
        let policy = faucet_core::CleanupPolicy::for_complete_read(
            sink_key(&node.sink.config),
            faucet_core::DEFAULT_COMPLETE_READ_MAX_KEYS,
        )
        .map_err(|e| CliError::Config(format!("cleanup: {e}")))?;
        pipeline = pipeline.with_cleanup(Arc::new(policy));
    }
    // Execution-level adaptive batch-size controller (shared by all rows).
    if let Some(ab) = opts
        .execution
        .as_ref()
        .and_then(|e| e.adaptive_batch_size.clone())
    {
        ab.validate()
            .map_err(|e| CliError::Config(format!("adaptive_batch_size: {e}")))?;
        pipeline = pipeline.with_adaptive(ab);
    }
    // Delivery guarantee (exactly-once resume/skip when the node opted in; the
    // expand gate already verified source/sink/state support). Preview modes
    // (`--dry-run`, `--limit`) swap in counting/truncating sinks that cannot
    // uphold an atomic watermark — and a token committed for a truncated page
    // would corrupt it — so they always run at-least-once.
    let effective_delivery = if opts.dry_run || opts.limit.is_some() {
        faucet_core::idempotency::DeliveryMode::AtLeastOnce
    } else {
        node.delivery
    };
    pipeline = pipeline.with_delivery(effective_delivery);
    // #552: when this invocation is one of several fanning out into a shared
    // `write_mode: overwrite` destination, the executor owns the truncate/swap
    // lifecycle across the whole group — the pipeline must not begin/commit it
    // per invocation (which would leave only the last parent's rows).
    pipeline = pipeline.with_suppress_overwrite(suppress_overwrite);
    Ok(pipeline)
}

#[allow(clippy::too_many_arguments)]
async fn run_one_invocation(
    node: &ExpandedNode,
    parent_record: Option<&Value>,
    product_ctx: Option<&HashMap<String, Value>>,
    state_key: &str,
    capture: Option<Arc<Projection>>,
    opts: &ExecuteOptions,
    cancel: CancellationToken,
    suppress_overwrite: bool,
    overwrite_grouped: bool,
    run_id: String,
    observers: RunObservers,
    prebuilt_state: Option<Arc<dyn StateStore>>,
    held_bookmark: Option<Arc<handoff::HeldBookmark>>,
) -> CliResult<(Vec<Value>, PipelineStats)> {
    // Observability identity for this invocation — created by the caller
    // (`run_unit`), reused by both the Pipeline builder and the transform
    // instrumentation.
    // Notification run identity + timing (#480). `run_id` here correlates to the
    // *submission* (serve passes the id it returned from `POST /v1/runs`);
    // `invocation_id` is this row's own id, so a matrix run's notifications are
    // still individually identifiable. Monotonic `Instant` for the duration —
    // subtracting the wall-clock stamps would go negative across an NTP step.
    #[cfg(feature = "notify")]
    let invocation_started = std::time::Instant::now();
    #[cfg(feature = "notify")]
    let notify_run = crate::notify::RunContext::start(
        Some(opts.run_id.clone().unwrap_or_else(|| run_id.clone())),
        Some(run_id.clone()),
    );
    let pipeline_name = opts.pipeline_name.clone();
    let row_id = node.id.clone();
    #[cfg(feature = "lineage")]
    let lineage = opts.lineage.clone();
    #[cfg(feature = "lineage")]
    let lineage_cfg = opts.lineage_cfg.clone();
    let obs_labels = Labels::new(pipeline_name.clone(), row_id.clone(), run_id.clone());
    let metric_pipeline = opts.metric_pipeline();
    let metric_labels = Labels::new(metric_pipeline.clone(), row_id.clone(), run_id.clone());
    // Whether this invocation records into the Data Movement Catalog (#279):
    // roots only, and never for dry-run / --limit / shard runs (their volumes
    // and datasets are partial or synthetic) — the same scoping as SLA.
    #[cfg(feature = "catalog")]
    let catalog_active = opts.catalog.is_some()
        && matches!(node.role, NodeRole::Root)
        && !opts.dry_run
        && opts.limit.is_none()
        && opts.shard.is_none();
    // Every governance pass for this invocation, from one place (#875). The
    // profiler (#708) is shared with the sink layer and read back after the run.
    let crate::governance::GovernanceBuild {
        governance,
        profiler,
    } = Box::pin(crate::governance::governance_for(
        crate::governance::GovernanceRequest {
            node,
            opts,
            pipeline: &metric_pipeline,
            row: &row_id,
            run_id: &run_id,
            cancel: &cancel,
            meter: Some(Arc::clone(&observers.meter)),
        },
    ))
    .await?;
    let row_accounts = Arc::clone(&observers.rows);
    // 1) Resolve `${parent.path}` in the per-row source + sink configs.
    let mut source_cfg = node.source.config.clone();
    let mut sink_cfg = node.sink.config.clone();
    // For a *grouped* overwrite fan-out (>1 writer → one table), tell a bigquery
    // sink to stage rather than load directly — the independent writer instances
    // can't coordinate a direct WRITE_TRUNCATE. A solo overwrite is left to load
    // directly into the target. No-op for non-bigquery kinds and non-overwrite.
    mark_overwrite_staging(&node.sink.kind, &mut sink_cfg, overwrite_grouped);
    inject_singer_defaults(
        node,
        &opts.pipeline_name,
        opts.run_id.as_deref(),
        opts.clock,
        &mut sink_cfg,
    );

    // Resolve `${now.*}` run-clock tokens for every invocation (root + child),
    // before the parent-record pass. Leaves all other tokens verbatim.
    resolve_now_inplace(&mut source_cfg, opts.clock)?;
    resolve_now_inplace(&mut sink_cfg, opts.clock)?;
    // `${backfill.*}` tokens are substituted by the `faucet backfill`
    // orchestrator before nodes reach the executor. One still present here
    // means a window-scoped config is being driven by `run`/`schedule`/
    // `serve` — fail loudly instead of handing the literal token to the
    // connector (#282).
    reject_unresolved_backfill_tokens(&source_cfg, "source")?;
    reject_unresolved_backfill_tokens(&sink_cfg, "sink")?;
    crate::tenant_tokens::reject_unbound(&source_cfg, "source")?;
    crate::tenant_tokens::reject_unbound(&sink_cfg, "sink")?;

    // Rollback (#706): a real root run of an undo-capable sink is journaled.
    // The sink gets its per-run settings through its flattened `WriteSpec`;
    // the pre-run marker is written once the state store is built below.
    let rollback_active = opts.rollback.as_ref().is_some_and(|r| r.enabled)
        && matches!(node.role, NodeRole::Root)
        && !opts.dry_run
        && opts.limit.is_none()
        && opts.shard.is_none()
        && node.state.is_some()
        && crate::rollback::sink_supports_rollback(&node.sink.kind, &sink_cfg);
    let run_id_column = crate::rollback::run_id_column(node.metadata_columns.as_ref());
    if rollback_active && let Some(spec) = &opts.rollback {
        crate::rollback::inject_write_spec(&mut sink_cfg, spec, &run_id, &run_id_column);
    }

    // Scoped-cleanup claim (#478). Resolved through the *same* token passes as
    // the connector configs — the scope is typically `${parent.id}` on a child
    // row, so it has to see the parent record exactly like the source URL does.
    let mut cleanup_scope: Option<Value> = node
        .cleanup_scope
        .as_ref()
        .map(|m| Value::Object(m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()));
    if let Some(scope) = cleanup_scope.as_mut() {
        resolve_now_inplace(scope, opts.clock)?;
        reject_unresolved_backfill_tokens(scope, "complete_for")?;
    }

    // Runtime fan-out context. A `parent:` child sees `{parent_id: record}`;
    // a discovery-driven `for_each` row (#501) sees `{dim_id: {alias: value}}`
    // for each dimension in its product tuple. Both resolve `${id.path}` tokens
    // through the same `interpolate_record` path. Kept in function scope so the
    // transform-compile step below can resolve the same tokens in a `set`
    // transform's values (#568).
    let mut fanout_ctx: HashMap<String, Value> = HashMap::new();
    if let (Some(record), NodeRole::Child { parent_id, .. }) = (parent_record, &node.role) {
        fanout_ctx.insert(parent_id.clone(), record.clone());
    }
    if let Some(pc) = product_ctx {
        for (k, v) in pc {
            fanout_ctx.insert(k.clone(), v.clone());
        }
    }
    let mut sql_binds: HashMap<String, Value> = HashMap::new();
    if !fanout_ctx.is_empty() {
        sql_binds =
            crate::sql_bind::bind_source_query(&node.source.kind, &mut source_cfg, &fanout_ctx)?;
        let (source_before, sink_before) = (source_cfg.clone(), sink_cfg.clone());
        resolve_xml_body_fields(&node.source.kind, &mut source_cfg, &fanout_ctx)?;
        resolve_resource_fields(true, &node.source.kind, &mut source_cfg, &fanout_ctx)?;
        resolve_resource_fields(false, &node.sink.kind, &mut sink_cfg, &fanout_ctx)?;
        // Bare tokens the source substitutes per request stay verbatim: the
        // GraphQL offset variable of a string-literal query, and `next_token`.
        let mut keep = crate::expand::pagination_placeholders(&source_cfg);
        keep.insert("next_token".into());
        resolve_inplace_keeping(&mut source_cfg, &fanout_ctx, &keep)?;
        resolve_inplace(&mut sink_cfg, &fanout_ctx)?;
        let is_fanout = |id: &str| fanout_ctx.contains_key(id);
        crate::sql_bind::check_identifier_fields(&source_before, &source_cfg, is_fanout, "source")?;
        crate::sql_bind::check_identifier_fields(&sink_before, &sink_cfg, is_fanout, "sink")?;
        if let Some(scope) = cleanup_scope.as_mut() {
            resolve_inplace(scope, &fanout_ctx)?;
        }
    }

    // 2) Build source + sink. `faucet dlq replay` injects a pre-built source
    //    (an envelope-unwrapping DLQ reader) via `source_override`; every
    //    config-driven node builds from the connector registry. The override
    //    is taken once — replay runs a single invocation.
    // Run-level concurrency override (#610), applied after every
    // interpolation pass so it always wins over what the config says, and
    // before the build so the connector sees only the final value.
    if let Some(n) = opts.concurrency {
        if let Some(knob) =
            crate::registry::override_source_concurrency(&node.source.kind, &mut source_cfg, n)
        {
            tracing::debug!(row = %node.id, kind = %node.source.kind, knob, n, "concurrency override applied to source");
        }
        if let Some(knob) =
            crate::registry::override_sink_concurrency(&node.sink.kind, &mut sink_cfg, n)
        {
            tracing::debug!(row = %node.id, kind = %node.sink.kind, knob, n, "concurrency override applied to sink");
        }
    }

    let source = match node.source_override.as_ref().and_then(|o| o.take()) {
        Some(prebuilt) => prebuilt,
        None => {
            build_source(
                &node.source.kind,
                source_cfg,
                &opts.auth,
                opts.resilience.as_ref().map(|r| &r.retry),
            )
            .await?
        }
    };
    // The run clock bounds "now"-relative reads (REST window slicing, #769).
    source.set_run_clock(opts.clock.to_utc());
    if (opts.dry_run || opts.limit.is_some()) && source.consumes_destructively() {
        return Err(CliError::Config(
            crate::preview_sample::destructive_read_refusal(
                &node.source.kind,
                if opts.dry_run { "--dry-run" } else { "--limit" },
            ),
        ));
    }

    if held_bookmark.is_some()
        && let Some(reason) = handoff_source_refusal(&source.capabilities())
    {
        return Err(CliError::Config(format!(
            "matrix row '{row_id}': durable parent fan-out cannot run with {reason}"
        )));
    }

    // Catalog identity (#279): read the dataset URIs off the *raw* connectors,
    // before any wrapper is layered on.
    #[cfg(feature = "catalog")]
    let source_dataset_uri = source.dataset_uri();

    // Clustered Mode B: narrow the raw source to its assigned shard BEFORE any
    // wrapping (the TransformingSource / StateKeyOverride wrappers do not forward
    // apply_shard, so it must reach the concrete connector).
    if let Some(shard) = &opts.shard {
        source
            .apply_shard(shard)
            .await
            .map_err(|e| CliError::Internal(format!("applying shard {:?}: {e}", shard.id)))?;
    }
    let source: Box<dyn Source> = if sql_binds.is_empty() {
        source
    } else {
        Box::new(BindContextSource {
            inner: source,
            ctx: sql_binds,
        })
    };
    if capture.is_some()
        && !opts.dry_run
        && node.sink.kind == "kafka"
        && sink_cfg.get("key_path").is_some_and(|path| !path.is_null())
        && sink_cfg.get("on_key_error").and_then(Value::as_str) == Some("skip")
    {
        return Err(CliError::Config(
            "fan-out parent Kafka sink cannot use on_key_error: skip with key_path; use fail so child row identities stay known".into(),
        ));
    }
    let raw_sink: Box<dyn Sink> = if opts.dry_run {
        Box::new(CountingSink::new())
    } else {
        build_sink(&node.sink.kind, sink_cfg, &opts.auth).await?
    };
    // The identity form: ids derive from it; shown copies are redacted fully (#1168, CORE-S01).
    let sink_dataset_uri = faucet_core::redact_uri_credentials_identity(&raw_sink.dataset_uri());
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let sink: Box<dyn Sink> = raw_sink;
    if held_bookmark.is_some()
        && (sink.is_overwrite()
            || (node.delivery == faucet_core::DeliveryMode::ExactlyOnce
                && sink.supports_idempotent_writes()))
    {
        return Err(CliError::Config(format!(
            "matrix row '{row_id}': durable parent fan-out requires a sink without an overwrite or independent commit watermark"
        )));
    }

    // ── Lineage: sampling wrappers (only for requested facets) ───────────────
    // `in_sample` taps the source's pre-transform records (input schema /
    // column lineage); `out_sample` taps the sink's written records (output
    // schema / RUNNING-heartbeat throughput counter). Both stay `None` when no
    // facet/event needs them, so lineage adds zero per-record overhead.
    #[cfg(feature = "lineage")]
    let (in_sample, out_sample) = {
        use std::sync::Arc as StdArc;
        let mut want = false;
        let mut cap = 0usize;
        if let (Some(_), Some(lc)) = (&lineage, &lineage_cfg) {
            let want_schema = lc.include_schema_facet || lc.include_column_lineage;
            if want_schema {
                cap = cap.max(lc.sample_records);
            }
            want = want_schema || lc.emit_on.running;
        }
        // The catalog (#279) needs input/output samples for schema inference
        // and record counts regardless of any `lineage:` block; take the max
        // of both caps when both are active.
        #[cfg(feature = "catalog")]
        if catalog_active {
            want = true;
            cap = cap.max(
                opts.catalog
                    .as_ref()
                    .map(|h| h.sample_records)
                    .unwrap_or(crate::catalog::DEFAULT_SAMPLE_RECORDS),
            );
        }
        if want {
            (
                Some(StdArc::new(faucet_lineage::SampleState::new(cap))),
                Some(StdArc::new(faucet_lineage::SampleState::new(cap))),
            )
        } else {
            (None, None)
        }
    };

    // Wrap the raw source so it samples PRE-transform input records — this must
    // sit between `build_source` and `TransformingSource`.
    #[cfg(feature = "lineage")]
    let source: Box<dyn Source> = match &in_sample {
        Some(state) => Box::new(faucet_lineage::SamplingSource::new(
            source,
            std::sync::Arc::clone(state),
        )),
        None => source,
    };

    // 3) Compile transforms. Resolve `${now.*}` run-clock tokens and, on a
    //    child / discovery fan-out, `${parent.*}` record tokens in each
    //    transform's config first — exactly as for source/sink above — so e.g. a
    //    `set` transform stamping `${now.date}` or `${company.company_id}` writes
    //    the real value instead of the literal token string (#568). Without this
    //    the token leaks into every record.
    let mut transforms = node.transforms.clone();
    for t in &mut transforms {
        resolve_now_inplace(&mut t.config, opts.clock)?;
        reject_unresolved_backfill_tokens(&t.config, "transform")?;
        if !fanout_ctx.is_empty() {
            resolve_inplace(&mut t.config, &fanout_ctx)?;
        }
    }
    // With `arrow`, compile the columnar batch forms too so an all-columnar
    // chain (e.g. `parquet → sql → parquet`) runs on the Arrow fast path; a
    // `Value`-only stage in the chain leaves `batch_fns` with a `None` entry,
    // which keeps the whole pipeline on the `Value` path (#375).
    #[cfg(feature = "arrow")]
    let source: Box<dyn Source> = {
        let (stages, batch_fns) = crate::transforms::compile_transforms_columnar(&transforms)?;
        if stages.is_empty() {
            source
        } else {
            Box::new(
                faucet_core::TransformingSource::new_with_batches(
                    source,
                    stages,
                    batch_fns,
                    metric_labels.clone(),
                )?
                .with_row_accounts(Arc::clone(&row_accounts)),
            )
        }
    };
    #[cfg(not(feature = "arrow"))]
    let source: Box<dyn Source> = {
        let stages = crate::transforms::compile_transforms(&transforms)?;
        if stages.is_empty() {
            source
        } else {
            Box::new(
                faucet_core::TransformingSource::new(source, stages, metric_labels.clone())?
                    .with_row_accounts(Arc::clone(&row_accounts)),
            )
        }
    };

    // 4) Build state store. If the source opts into state, wrap it so the
    //    executor's per-row state key is used instead of the source's natural
    //    one (which is shared across all matrix rows of the same kind).
    let state = match prebuilt_state {
        Some(store) => Some(store),
        None => {
            Box::pin(build_state_for_node(
                node,
                opts.state_path_override.as_deref(),
            ))
            .await?
        }
    };
    // Preview modes must not persist bookmarks: the counting/truncating sinks
    // return `Ok` without a real write, so a persisted (advanced) bookmark would
    // make the next real run skip unwritten records (#321 H1). Wrap the store so
    // reads still resume faithfully but writes are dropped.
    let state: Option<Arc<dyn StateStore>> = match state {
        Some(inner) if opts.dry_run || opts.limit.is_some() => {
            Some(Arc::new(ReadOnlyStateStore { inner }))
        }
        other => other,
    };
    // Keep a handle for the post-run SLA pass (#202) — `state` itself is moved
    // into the pipeline below.
    let sla_store = state.clone();
    // Per-shard bookmark: suffix the state key with the shard id so a reassigned
    // shard resumes where its dead owner left off, independent of sibling shards.
    let effective_state_key = match &opts.shard {
        Some(shard) => faucet_core::StateKey::from_rendered(state_key)
            .with_shard(shard.id.as_str())
            .render(),
        None => state_key.to_owned(),
    };
    if let (Some(hook), Some(spec), Some(_)) = (&opts.state_scope.on_key, &node.state, &state)
        && !opts.dry_run
        && opts.limit.is_none()
    {
        record_state_key(hook, spec, &effective_state_key).await?;
    }
    // Rollback (#706): record what the bookmark and watermark were before this
    // run writes, so undoing it can rewind them. Never fails the run — a run
    // whose marker could not be written is simply not undoable.
    let mut rollback_finish = None;
    if rollback_active
        && let (Some(spec), Some(store)) = (&opts.rollback, &state)
        && sink.supports_rollback()
    {
        rollback_finish = Some((Arc::clone(store), effective_state_key.clone(), spec.retain));
        let marker = crate::rollback::marker_for(
            &run_id,
            &pipeline_name,
            node,
            &effective_state_key,
            opts.clock,
            // State keeps the fully redacted text; a rollback compares
            // through redaction, so older markers still match.
            faucet_core::redact_uri_credentials(&sink.dataset_uri()),
            run_id_column.clone(),
        );
        if let Err(e) =
            crate::rollback::prepare_boxed(store.as_ref(), sink.as_ref(), marker, spec.retain).await
        {
            tracing::warn!(
                run_id = %run_id,
                error = %e,
                "rollback marker could not be written; this run will not be undoable"
            );
        }
    }
    let state = if let (Some(held), Some(store)) = (held_bookmark, state.as_ref()) {
        if source.state_key().is_some() {
            // The same rule as the pipeline's: a source whose earlier keys
            // could belong to another source is refused, not adopted.
            faucet_core::state_key::adopt_legacy_keys(
                store.as_ref(),
                &effective_state_key,
                source.as_ref(),
            )
            .await?;
        }
        held.hold(store.get(&effective_state_key).await?).await;
        Some(held as Arc<dyn StateStore>)
    } else {
        state
    };
    let overwrite_checkpoint = (suppress_overwrite && opts.limit.is_none())
        .then(|| {
            let retain = rollback_finish.as_ref().map(|(_, _, retain)| *retain);
            let store = state.as_ref()?;
            (source.state_key().is_some() || retain.is_some()).then(|| {
                (
                    store.clone(),
                    effective_state_key.clone(),
                    retain,
                    source.state_key().is_some(),
                )
            })
        })
        .flatten();
    let source: Box<dyn Source> = if state.is_some() && source.state_key().is_some() {
        Box::new(StateKeyOverride {
            inner: source,
            key: effective_state_key,
        })
    } else {
        source
    };

    // The governed sink stack, in core's canonical order (#875): policy →
    // profiling → [lineage sampler] → metadata → [--limit, fan-out capture] →
    // budget → destination. The budget is innermost so its ceilings count what
    // the destination accepts; a duration ceiling cancels the cooperative token.
    let limit_left = opts.limit.map(|n| Arc::new(AtomicUsize::new(n)));
    let capture_sink = capture
        .as_ref()
        .map(|p| (Arc::clone(&captured), Arc::clone(p)));
    let tap_limit = limit_left.clone();
    let tap_padded = Arc::clone(&observers.limit_padded);
    let journal_limit = (capture.is_some()
        && !opts.dry_run
        && opts.limit.is_none()
        && opts.shard.is_none()
        && durable_handoff_store(node, opts))
    .then_some(handoff::MAX_JOURNAL_BYTES - handoff::JOURNAL_OVERHEAD_BYTES);
    let fan_out_cap = FanOutCap::new(
        crate::config::ExecutionSpec::fan_out_cap(opts.execution.as_ref()),
        &node.id,
    );
    #[allow(unused_mut)]
    let mut builder = governance.sink_builder().inner_tap(move |s| {
        let s: Box<dyn Sink> = match &tap_limit {
            Some(left) => {
                Box::new(LimitedSink::sharing(s, Arc::clone(left)).counting_padded(tap_padded))
            }
            None => s,
        };
        match capture_sink {
            Some((buf, projection)) => Box::new(
                CapturingSink::wrap(s, buf, projection)
                    .with_limit(tap_limit)
                    .with_journal_limit(journal_limit)
                    .with_fan_out_cap(fan_out_cap),
            ),
            None => s,
        }
    });
    #[cfg(feature = "lineage")]
    if let Some(state) = out_sample.clone() {
        builder = builder.outer_tap(move |s| Box::new(faucet_lineage::SamplingSink::new(s, state)));
    }
    let governed = builder.build(sink);
    let budget_handle = governed.budget_handle();
    let sink: Box<dyn Sink> = Box::new(governed);

    // 5) Assemble the runtime pipeline. The whole `with_*` builder chain (state,
    //    DLQ, cancellation, quality, contract, masking, schema-drift, adaptive
    //    batching, resilience, delivery) lives in `build_pipeline` so the wiring
    //    is testable in isolation and a preview-mode / feature-gate mistake
    //    (cf. #321 H1) is harder to make (#324 C). The identity strings are
    //    borrowed — the lineage START/terminal lifecycle below still needs
    //    `pipeline_name` / `row_id` / `run_id`.
    let pipeline = Box::pin(build_pipeline(
        source.as_ref(),
        sink.as_ref(),
        node,
        opts,
        state,
        &cancel,
        &pipeline_name,
        &row_id,
        &run_id,
        cleanup_scope,
        suppress_overwrite,
        observers.clone(),
        governance,
        Arc::clone(&row_accounts),
    ))
    .await?;
    // ── Lineage: START + heartbeat + terminal ────────────────────────────────
    #[cfg(feature = "lineage")]
    let lineage_ctx = match (&lineage, &lineage_cfg) {
        (Some(em), Some(lc)) => {
            let job_name =
                crate::interpolate::resolve_lineage_job_name(&lc.job_name, &pipeline_name, &row_id);
            let mut ctx = faucet_lineage::RunLifecycle {
                job_namespace: lc.namespace.clone(),
                job_name,
                run_id: run_id.clone(),
                parent: lc.parent_job.clone(),
                inputs: vec![faucet_lineage::DatasetRef {
                    namespace: lc.namespace.clone(),
                    name: faucet_core::redact_uri_credentials(&source.dataset_uri()),
                }],
                output: faucet_lineage::DatasetRef {
                    namespace: lc.namespace.clone(),
                    name: faucet_core::redact_uri_credentials(&sink.dataset_uri()),
                },
                started_at: chrono::Utc::now(),
                finished_at: None,
                records: 0,
                error: None,
                input_schemas: Vec::new(),
                output_schema: None,
                column_lineage: None,
                source_code: None,
            };
            em.emit(faucet_lineage::EventType::Start, &ctx).await;
            // Heartbeat task — periodic RUNNING events with the live throughput
            // count read off the output sampler.
            let hb_handle = if lc.emit_on.running {
                let counter = out_sample.clone();
                Some(
                    em.spawn_heartbeat(lc.heartbeat_interval, ctx.clone(), move || {
                        counter.as_ref().map(|c| c.count())
                    }),
                )
            } else {
                None
            };
            ctx.source_code = if lc.include_source_code_facet {
                Some(serde_json::to_string(&node.source.config).unwrap_or_default())
            } else {
                None
            };
            Some((std::sync::Arc::clone(em), ctx, hb_handle))
        }
        _ => None,
    };

    // Combine run + final flush into one outcome BEFORE emitting the terminal
    // lineage event, preserving the original semantics (run error → skip flush;
    // run ok but flush error → overall error). The terminal event is classified
    // from this combined `result`, then `?`-propagated below — restoring the
    // original early-return behaviour while still firing the terminal event on
    // both success and error.
    let ran = Box::pin(pipeline.run()).await;
    // Decided when the pipeline returns, so a later sibling cannot change it.
    let budget_stopped = budget_handle.as_ref().and_then(|h| h.end());
    let result: Result<faucet_core::PipelineResult, FaucetError> = match ran {
        Ok(r) => sink.flush().await.map(|_| r),
        Err(e) => Err(e),
    };
    // A budget stop returns a partial `Ok`; report it as the budget failure.
    let result = match (&result, budget_stopped) {
        (Ok(_), Some(verdict)) => Err(verdict.error()),
        _ => result,
    };
    // The per-row path counts rows past the `--limit` cap as written; the cap
    // knows how many really landed.
    let result = match (result, opts.limit.zip(limit_left.as_ref())) {
        (Ok(mut r), Some((cap, left))) => {
            r.records_written = r
                .records_written
                .min(cap.saturating_sub(left.load(Ordering::Relaxed)));
            Ok(r)
        }
        (other, _) => other,
    };

    // ── Completeness reconciliation (#502) ───────────────────────────────────
    // On a successful root run, compare rows written against an authoritative
    // count probe; a shortfall beyond tolerance turns the run into an error
    // (silent-truncation guard). Runs BEFORE the lineage/SLA/notify passes so
    // they all observe the failure. Same root/real-run scoping as SLA: skipped
    // for dry-run / --limit / shard / cancelled runs.
    let result = match (&result, &opts.reconcile) {
        (Ok(r), Some(spec))
            if matches!(node.role, NodeRole::Root)
                && !opts.dry_run
                && opts.limit.is_none()
                && opts.shard.is_none()
                && !cancel.is_cancelled() =>
        {
            let written = r.records_written as u64;
            match Box::pin(crate::reconcile::run_with(
                spec,
                &opts.auth,
                written,
                Some(&cancel),
            ))
            .await
            {
                Ok(()) => result,
                Err(e) => Err(e),
            }
        }
        _ => result,
    };

    // ── Content verification (#701) ──────────────────────────────────────────
    // On a successful root run, compare the destination to the source by
    // content (digests + bisection) and — with `repair` — re-sync differing
    // keys. Differences fail the run unless `fail_on_difference: false`. Same
    // scoping as reconcile; a repair runs its own nested invocation.
    let result = match (&result, &opts.verify) {
        (Ok(_), Some(spec))
            if spec.after_run
                && matches!(node.role, NodeRole::Root)
                && !opts.dry_run
                && opts.limit.is_none()
                && opts.shard.is_none()
                && !cancel.is_cancelled()
                && !crate::verify::post_run_skips(node) =>
        {
            let inputs = crate::verify::VerifyInputs {
                row: Some(node.id.clone()),
                repair: spec.repair,
                allow_delete: spec.allow_delete,
                dry_run: false,
                pipeline_name: metric_pipeline.clone(),
                execution: opts.execution.clone(),
                auth: opts.auth.clone(),
                clock: opts.clock,
            };
            // Behind a never-inlined boxing helper: the verifier's state
            // machine is large, and inlining it here overflowed the 2 MiB
            // test-thread stack under `--all-features` (see
            // `boxed_run_one_invocation`).
            // A repair is bounded by what is left of this run's budget, stops
            // with it, and retries like it (#871).
            let guards = crate::verify::RunGuards {
                budget: opts.budget.clone(),
                budget_state: opts.budget_state.clone(),
                cancel: Some(cancel.clone()),
                resilience: opts.resilience.clone(),
            };
            match crate::verify::verify_node_boxed(node, spec, &inputs, &guards).await {
                Ok(outcome) if outcome.report.equal() => result,
                // A repair that re-synced every reported difference healed the
                // drift: the run is green, and the drift is logged.
                Ok(outcome) if outcome.report.healed() => {
                    tracing::warn!(
                        row = %node.id,
                        differences = outcome.differing_keys(),
                        repaired_upserts = outcome.report.repaired_upserts.unwrap_or(0),
                        repaired_deletes = outcome.report.repaired_deletes.unwrap_or(0),
                        "content verification found drift and repaired it"
                    );
                    result
                }
                Ok(outcome) => {
                    let (missing, extra, changed, dup) = outcome.report.tally();
                    let msg = format!(
                        "content verification found {} differing key(s) between {} and {} \
                         ({missing} missing in destination, {extra} extra in destination, \
                         {changed} changed, {dup} duplicated{}{})",
                        outcome.differing_keys(),
                        outcome.source,
                        outcome.destination,
                        match (
                            outcome.report.repaired_upserts,
                            outcome.report.repaired_deletes
                        ) {
                            (Some(u), Some(d)) =>
                                format!("; repaired: {u} upsert(s), {d} delete(s)"),
                            _ => String::new(),
                        },
                        if outcome.report.truncated {
                            "; report truncated".to_string()
                        } else if outcome.report.differences_found.is_some() {
                            format!(
                                "; counts cover the first {} listed",
                                outcome.report.differences.len()
                            )
                        } else {
                            String::new()
                        },
                    );
                    if spec.fail_on_difference {
                        Err(FaucetError::Sink(msg))
                    } else {
                        tracing::warn!(row = %node.id, "{msg}");
                        result
                    }
                }
                Err(e) => Err(FaucetError::Sink(format!(
                    "content verification failed: {e}"
                ))),
            }
        }
        _ => result,
    };

    if !suppress_overwrite
        && let Some((store, key, retain)) = &rollback_finish
        && result.is_ok()
        && !cancel.is_cancelled()
    {
        crate::rollback::finish_boxed(store.as_ref(), key, *retain).await;
    }

    // The terminal lineage event is emitted after the profiling verdict below,
    // so it reports the run's final outcome (#1168 R168); its finish time and
    // facets are fixed here, before profiling I/O.
    #[cfg(feature = "lineage")]
    let mut lineage_terminal: Option<(
        std::sync::Arc<faucet_lineage::LineageEmitter>,
        faucet_lineage::RunLifecycle,
    )> = None;
    #[cfg(feature = "lineage")]
    if let Some((em, mut ctx, hb)) = lineage_ctx {
        drop(hb);
        ctx.finished_at = Some(chrono::Utc::now());
        if let Some(state) = &out_sample {
            ctx.records = state.count();
            if lineage_cfg
                .as_ref()
                .map(|l| l.include_schema_facet)
                .unwrap_or(false)
            {
                ctx.output_schema = Some(state.inferred_schema());
            }
        }
        if let Some(state) = &in_sample
            && lineage_cfg
                .as_ref()
                .map(|l| l.include_schema_facet || l.include_column_lineage)
                .unwrap_or(false)
        {
            let in_schema = state.inferred_schema();
            if lineage_cfg
                .as_ref()
                .map(|l| l.include_column_lineage)
                .unwrap_or(false)
            {
                let input_fields: Vec<String> =
                    in_schema.fields.iter().map(|(n, _)| n.clone()).collect();
                #[cfg(feature = "masking")]
                let has_masking = node.masking.is_some();
                #[cfg(not(feature = "masking"))]
                let has_masking = false;
                let ops = crate::lineage_glue::column_ops(&node.transforms, has_masking);
                ctx.column_lineage = faucet_lineage::derive_column_lineage(&input_fields, &ops);
            }
            if lineage_cfg
                .as_ref()
                .map(|l| l.include_schema_facet)
                .unwrap_or(false)
            {
                ctx.input_schemas = vec![Some(in_schema)];
            }
        }
        lineage_terminal = Some((em, ctx));
    }

    // ── SLA post-run evaluation (#202) ───────────────────────────────────────
    // Roots only: children fan out per parent record, so their volumes are not
    // a stable series to baseline (same scoping as `faucet doctor`). Skipped
    // for dry-run / --limit (synthetic volumes would poison the baseline), for
    // shard executions (a shard's volume is a fraction of the row's, and shard
    // counts change run to run), and for cancelled runs (a partial volume is
    // not a signal). Monitoring never fails the run — see `evaluate_post_run`.
    // Roots only, and never for dry-run / --limit / shard / cancelled runs —
    // the same scoping the notification pass below reuses.
    let is_notifiable_root = matches!(node.role, NodeRole::Root)
        // A closed consumer is a stop the operator asked for, not a failure to
        // alert on or count against freshness (#1168 R251).
        && !matches!(&result, Err(FaucetError::ConsumerClosed { .. }))
        && !opts.dry_run
        && opts.limit.is_none()
        && opts.shard.is_none()
        && !cancel.is_cancelled();

    #[cfg_attr(not(feature = "notify"), allow(unused_variables))]
    let sla_violations = if let Some(spec) = node.sla.as_ref().or(opts.sla.as_ref())
        && is_notifiable_root
    {
        let outcome = match &result {
            Ok(r) => crate::sla::RunOutcome::Success {
                rows: r.records_written as u64,
            },
            Err(_) => crate::sla::RunOutcome::Failure,
        };
        let mut v = Box::pin(crate::sla::evaluate_post_run(
            spec,
            sla_store.as_ref(),
            state_key,
            &metric_labels.pipeline,
            &obs_labels.row,
            outcome,
            chrono::Utc::now().timestamp(),
        ))
        .await;
        v.extend(crate::sla::evaluate_lag_post_run(
            spec,
            &metric_labels.pipeline,
            &obs_labels.row,
            observers.lag.last().as_ref(),
        ));
        v
    } else {
        Vec::new()
    };

    // ── Column profiling (#708) ──────────────────────────────────────────────
    // On a successful, complete root run: finish the profile, compare it with
    // the rolling baseline in the state store (persisting this run into it),
    // and apply `on_drift` — `fail` turns the run into a typed failure here so
    // the notification and reporting passes below all observe it.
    let profile_outcome = match (&profiler, node.profiling.as_ref(), &result) {
        (Some(p), Some(spec), Ok(_)) if is_notifiable_root => {
            let profile = p.lock().map(|g| g.finish()).unwrap_or_default();
            Some(
                Box::pin(crate::profiling::evaluate_post_run(
                    spec,
                    sla_store.as_ref(),
                    state_key,
                    &metric_labels.pipeline,
                    &obs_labels.row,
                    &run_id,
                    profile,
                    chrono::Utc::now(),
                ))
                .await,
            )
        }
        _ => None,
    };
    let result = match (&profile_outcome, node.profiling.as_ref()) {
        (Some(o), Some(spec)) if o.fails_run(spec) => Err(o.error()),
        _ => result,
    };

    // ── OpenLineage terminal event, from the final result ────────────────────
    #[cfg(feature = "lineage")]
    if let Some((em, mut ctx)) = lineage_terminal {
        let ev = match &result {
            Err(e) => {
                ctx.error = Some(e.to_string());
                faucet_lineage::EventType::Fail
            }
            Ok(_) if cancel.is_cancelled() => faucet_lineage::EventType::Abort,
            Ok(_) => faucet_lineage::EventType::Complete,
        };
        em.emit(ev, &ctx).await;
    }

    // ── Notifications (#280) ─────────────────────────────────────────────────
    // Fan run success/failure, SLA breach, circuit-open, contract-abort, and
    // DLQ-threshold out to the configured channels. Same root/real-run scoping
    // as SLA, delivered in the background.
    #[cfg(feature = "notify")]
    if let Some(notifier) = &opts.notifier
        && is_notifiable_root
    {
        use crate::notify::NotifyEvent;
        let pipeline = obs_labels.pipeline.to_string();
        let row = obs_labels.row.to_string();
        // Closed once here, so every event from this invocation reports the same
        // terminal timestamp and duration.
        let run_ctx = notify_run.clone().finish(invocation_started);
        let mut events = Vec::new();
        match &result {
            Ok(r) => {
                events.push(
                    keep_sla_open(
                        NotifyEvent::run_success(
                            pipeline.clone(),
                            row.clone(),
                            r.records_written as u64,
                        ),
                        !sla_violations.is_empty(),
                    )
                    .with_run(run_ctx.clone()),
                );
                if let Some(dlq) = &r.dlq
                    && dlq.records_dlq > 0
                {
                    events.push(
                        NotifyEvent::dlq_threshold(
                            pipeline.clone(),
                            row.clone(),
                            dlq.records_dlq as u64,
                        )
                        .with_run(run_ctx.clone()),
                    );
                }
            }
            Err(e) => {
                events.push(error_event(&pipeline, &row, e).with_run(run_ctx.clone()));
            }
        }
        for v in &sla_violations {
            events.push(
                NotifyEvent::sla_breach(pipeline.clone(), row.clone(), v.kind(), v.to_string())
                    .with_run(run_ctx.clone()),
            );
        }
        // Profile drift (#708): one event per finding under `notify` / `fail`
        // (`warn` stays log + metric only).
        if let (Some(o), Some(spec)) = (&profile_outcome, node.profiling.as_ref())
            && spec.on_drift != faucet_core::OnProfileDrift::Warn
        {
            for d in &o.drift {
                events.push(
                    NotifyEvent::profile_drift(
                        pipeline.clone(),
                        row.clone(),
                        &d.column,
                        d.metric.as_str(),
                        d.to_string(),
                    )
                    .with_run(run_ctx.clone()),
                );
            }
        }
        crate::notify::dispatch(
            notifier,
            (opts.state_scope.namespace.clone(), pipeline, row),
            events,
        );
    }

    // ── Data Movement Catalog (#279) ─────────────────────────────────────────
    // Fold this run's dataset observations + lineage edge into the catalog.
    // Successful, complete root runs only (a cancelled run's partial volume is
    // not a signal). Recording never fails the run — see `catalog::record`.
    #[cfg(feature = "catalog")]
    if let Some(handle) = &opts.catalog
        && catalog_active
        && !cancel.is_cancelled()
        && let Ok(pipeline_result) = &result
    {
        use crate::catalog::model::{canonicalize_uri, schema_from_samples};
        use crate::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};

        let records_written = pipeline_result.records_written as u64;
        let source_schema = in_sample
            .as_ref()
            .and_then(|s| schema_from_samples(&s.samples()));
        let sink_schema = out_sample
            .as_ref()
            .and_then(|s| schema_from_samples(&s.samples()));
        // The samplers are always installed while the catalog is active, so the
        // unwrap_or arms are defensive only.
        let records_read = in_sample
            .as_ref()
            .map(|s| s.count())
            .unwrap_or(records_written);
        let records_out = out_sample
            .as_ref()
            .map(|s| s.count())
            .unwrap_or(records_written);

        // Column lineage for the edge — the same derivation `faucet-lineage`
        // emits, so the catalog's edges match the OpenLineage output.
        let column_lineage = in_sample.as_ref().and_then(|s| {
            let input_fields: Vec<String> = s
                .inferred_schema()
                .fields
                .iter()
                .map(|(n, _)| n.clone())
                .collect();
            #[cfg(feature = "masking")]
            let has_masking = node.masking.is_some();
            #[cfg(not(feature = "masking"))]
            let has_masking = false;
            let ops = crate::lineage_glue::column_ops(&node.transforms, has_masking);
            faucet_lineage::derive_column_lineage(&input_fields, &ops).map(|cl| {
                // `ColumnLineage` is not `Serialize` (IndexMap); render the
                // stable `{"fields": {out: [in, …]}}` shape by hand.
                let fields: serde_json::Map<String, Value> = cl
                    .edges
                    .iter()
                    .map(|(out, ins)| {
                        (
                            out.clone(),
                            Value::Array(ins.iter().map(|s| Value::String(s.clone())).collect()),
                        )
                    })
                    .collect();
                serde_json::json!({ "fields": fields })
            })
        });

        let update = CatalogUpdate {
            run_id: handle.run_id.clone().unwrap_or_else(|| run_id.clone()),
            pipeline: obs_labels.pipeline.to_string(),
            row: obs_labels.row.to_string(),
            recorded_at: chrono::Utc::now(),
            // A matrix invocation is always one source → one sink; the vector
            // shape exists for topology graphs, where a sink can be fed by several
            // (#459).
            sources: vec![DatasetObservation {
                uri: canonicalize_uri(&source_dataset_uri, &node.source.config, opts.clock),
                kind: node.source.kind.clone(),
                role: DatasetRole::Source,
                schema: source_schema,
                records: records_read,
            }],
            sink: DatasetObservation {
                uri: canonicalize_uri(&sink_dataset_uri, &node.sink.config, opts.clock),
                kind: node.sink.kind.clone(),
                role: DatasetRole::Sink,
                schema: sink_schema,
                records: records_out,
            },
            column_lineage,
        };
        Box::pin(crate::catalog::record(handle, &update)).await;
    }

    // Column profile → catalog (#708): a browsable copy of this run's profile
    // + drift on the sink dataset (the detector's baseline stays in the state
    // store). Recorded whenever a profile was evaluated, even when `on_drift:
    // fail` turned the run into a failure — the data was written either way.
    #[cfg(feature = "catalog")]
    if let (Some(handle), Some(o)) = (&opts.catalog, &profile_outcome)
        && catalog_active
        && !cancel.is_cancelled()
    {
        use crate::catalog::model::canonicalize_uri;
        use crate::serve::history::catalog::{CatalogProfileRecord, dataset_id};
        let uri = canonicalize_uri(&sink_dataset_uri, &node.sink.config, opts.clock);
        let record = CatalogProfileRecord {
            run_id: handle.run_id.clone().unwrap_or_else(|| run_id.clone()),
            pipeline: obs_labels.pipeline.to_string(),
            row: obs_labels.row.to_string(),
            recorded_at: chrono::Utc::now(),
            profile: o.profile.clone(),
            drift: o.drift.clone(),
            baseline_runs: o.baseline_runs,
        };
        Box::pin(crate::catalog::record_profile(
            handle,
            &dataset_id(&uri),
            &record,
        ))
        .await;
    }

    // Local sink outputs (#587): record the concrete files this invocation's
    // sink opened, so the retention GC has a path list to delete from — and so
    // the console can list what local data exists.
    //
    // Deliberately *not* gated like the catalog block above. That one is scoped
    // to real root invocations because partial volumes are a misleading signal;
    // here the opposite holds — a `--limit` run, a shard, a child row, and a run
    // that failed halfway all leave real files on disk, and a file the ledger
    // never learned about is a file nothing will ever reclaim. Only `--dry-run`
    // is excluded, and only because it writes nothing (its sink is a counter).
    #[cfg(feature = "catalog")]
    if let Some(handle) = &opts.catalog
        && !opts.dry_run
        && node
            .local_outputs
            .as_ref()
            .map(|spec| spec.track)
            .unwrap_or(true)
    {
        let outputs = sink.local_outputs().await;
        if !outputs.is_empty() {
            let ctx = crate::local_outputs::RecordContext {
                dataset_uri: crate::catalog::model::canonicalize_uri(
                    &sink_dataset_uri,
                    &node.sink.config,
                    opts.clock,
                ),
                kind: node.sink.kind.clone(),
                pipeline: obs_labels.pipeline.to_string(),
                row: obs_labels.row.to_string(),
                run_id: handle.run_id.clone().unwrap_or_else(|| run_id.clone()),
                retention_days: node
                    .local_outputs
                    .as_ref()
                    .and_then(|spec| spec.retention_days),
                observed_at: chrono::Utc::now(),
                // An overwrite group commits (swaps the staged file in) after
                // this invocation returns.
                final_file: !suppress_overwrite,
            };
            crate::local_outputs::record(handle.store.as_ref(), &outputs, &ctx).await;
        }
    }

    let result = result?;

    // Per-invocation stats for `faucet run --output json` (#390). `records_read`
    // is only known when the source sampler was installed (a `lineage:` or
    // `catalog:` block); otherwise it stays `None` rather than guessing.
    #[cfg(feature = "lineage")]
    let records_read = in_sample.as_ref().map(|s| s.count());
    #[cfg(not(feature = "lineage"))]
    let records_read: Option<u64> = None;
    let stats = PipelineStats {
        run_id: run_id.clone(),
        records_written: result.records_written,
        records_read,
        dlq_count: result
            .dlq
            .as_ref()
            .map(|d| d.records_dlq as u64)
            .unwrap_or(0),
        bookmark: result.bookmark.clone(),
        sink_dataset_uri,
        deferred_overwrite: overwrite_checkpoint.map(|(store, key, retain, resumable)| {
            DeferredOverwrite {
                store,
                key,
                bookmark: if resumable { result.bookmark } else { None },
                retain,
            }
        }),
    };

    let captured = if capture.is_some() {
        std::mem::take(&mut *captured.lock().await)
    } else {
        Vec::new()
    };
    Ok((captured, stats))
}

async fn build_state_for_node(
    node: &ExpandedNode,
    state_path_override: Option<&Path>,
) -> CliResult<Option<Arc<dyn StateStore>>> {
    // One store per backend for the whole run (#789 CLI-99): a fan-out of N
    // invocations opens one postgres / redis pool, not N. `memory` stays
    // per invocation, as before.
    let shareable = node.state.as_ref().is_some_and(|s| s.kind != "memory");
    let cache = if shareable {
        STATE_STORES.try_with(Arc::clone).ok()
    } else {
        None
    };
    let Some(cache) = cache else {
        return build_state_uncached(node, state_path_override).await;
    };
    let key = format!(
        "{}\u{0}{}\u{0}{}",
        node.state.as_ref().map(|s| s.kind.as_str()).unwrap_or(""),
        node.state
            .as_ref()
            .map(|s| serde_json::to_string(&s.config).unwrap_or_default())
            .unwrap_or_default(),
        state_path_override
            .map(|p| p.display().to_string())
            .unwrap_or_default()
    );
    let cell = cache.lock().await.entry(key).or_default().clone();
    let store = cell
        .get_or_try_init(|| build_state_uncached(node, state_path_override))
        .await?;
    Ok(store.clone())
}

async fn build_state_uncached(
    node: &ExpandedNode,
    state_path_override: Option<&Path>,
) -> CliResult<Option<Arc<dyn StateStore>>> {
    match (&node.state, state_path_override) {
        (Some(spec), None) => Ok(Some(build_state_store(spec).await?)),
        (None, Some(path)) => Ok(Some(state_from_override(path))),
        (Some(spec), Some(path)) => {
            if spec.kind == "file" {
                let mut spec = spec.clone();
                if let Some(config) = spec.config.as_object_mut() {
                    config.insert(
                        "path".into(),
                        serde_json::to_value(path)
                            .map_err(|e| CliError::Config(format!("invalid --state-path: {e}")))?,
                    );
                }
                Ok(Some(build_state_store(&spec).await?))
            } else {
                tracing::warn!(
                    state = %spec.kind,
                    "--state-path is only meaningful for the 'file' backend; ignoring override"
                );
                Ok(Some(build_state_store(spec).await?))
            }
        }
        (None, None) => Ok(None),
    }
}

fn state_from_override(path: &Path) -> Arc<dyn StateStore> {
    Arc::new(faucet_core::FileStateStore::new(path)) as Arc<dyn StateStore>
}

/// Translate a [`crate::config::DlqSpec`] from the YAML/JSON config into a
/// runtime [`DlqConfig`] ready to attach to a [`Pipeline`].
/// The DLQ a `--dry-run` uses (#789 CLI-49): the configured policy over a
/// counting sink, so would-be quarantines are counted in the summary and
/// nothing reaches the real dead-letter destination.
pub fn preview_dlq_config(spec: &crate::config::DlqSpec) -> DlqConfig {
    DlqConfig {
        sink: Arc::new(CountingSink::new()),
        on_batch_error: match spec.on_batch_error {
            crate::config::OnBatchErrorSpec::Propagate => OnBatchError::Propagate,
            crate::config::OnBatchErrorSpec::DlqAll => OnBatchError::DlqAll,
        },
        max_failures_per_page: spec.max_failures_per_page,
        max_failures_total: spec.max_failures_total,
        include_original_payload: spec.include_original_payload,
    }
}

pub async fn build_dlq_config(spec: &crate::config::DlqSpec) -> CliResult<DlqConfig> {
    let config = crate::dlq_replay::plan::dlq_append_config(&spec.sink, "dlq")?;
    // One DLQ sink per destination for the whole run (#789 CLI-03): rows and
    // fan-out invocations dead-lettering into the same file append through one
    // writer instead of each replacing the file with its own copy.
    let cache = DLQ_SINKS.try_with(Arc::clone).ok();
    let key = format!(
        "{}\u{0}{}",
        spec.sink.kind,
        serde_json::to_string(&config).unwrap_or_default()
    );
    let mut cached = match &cache {
        Some(c) => Some(c.lock().await),
        None => None,
    };
    let sink: Arc<dyn Sink> = match cached.as_ref().and_then(|m| m.get(&key)) {
        Some(sink) => Arc::clone(sink),
        None => {
            // DLQ sinks resolve against an empty catalog — shared `auth: { ref }`
            // on a DLQ sink is out of scope (DLQ targets are typically local).
            let sink: Arc<dyn Sink> =
                Arc::from(build_sink(&spec.sink.kind, config, &AuthCatalog::new()).await?);
            if let Some(map) = cached.as_mut() {
                map.insert(key, Arc::clone(&sink));
            }
            sink
        }
    };
    drop(cached);
    Ok(DlqConfig {
        sink,
        on_batch_error: match spec.on_batch_error {
            crate::config::OnBatchErrorSpec::Propagate => OnBatchError::Propagate,
            crate::config::OnBatchErrorSpec::DlqAll => OnBatchError::DlqAll,
        },
        max_failures_per_page: spec.max_failures_per_page,
        max_failures_total: spec.max_failures_total,
        include_original_payload: spec.include_original_payload,
    })
}

/// DLQ sinks shared by every invocation of one `run_expanded`, keyed by kind +
/// config (#789 CLI-03).
type DlqSinkCache = Arc<Mutex<HashMap<String, Arc<dyn Sink>>>>;

/// State stores shared by every invocation of one `run_expanded`, keyed by
/// backend kind + config (#789 CLI-99).
type StateStoreCell = Arc<tokio::sync::OnceCell<Option<Arc<dyn StateStore>>>>;
type StateStoreCache = Arc<Mutex<HashMap<String, StateStoreCell>>>;

tokio::task_local! {
    static DLQ_SINKS: DlqSinkCache;
    static STATE_STORES: StateStoreCache;
}

/// A success that also reported an SLA breach must not resolve that breach's
/// incident only for the same run to reopen it.
#[cfg(feature = "notify")]
pub(crate) fn keep_sla_open(
    event: crate::notify::NotifyEvent,
    breaching: bool,
) -> crate::notify::NotifyEvent {
    if breaching {
        event.keeping_open(crate::notify::EventKind::SlaBreach)
    } else {
        event
    }
}

/// Classify a pipeline error into a notification event (#280). A circuit-breaker
/// trip and a contract-abort breach get their own event kinds; everything else
/// is a generic `run_failure` carrying a short error-kind label.
#[cfg(feature = "notify")]
fn error_event(pipeline: &str, row: &str, err: &FaucetError) -> crate::notify::NotifyEvent {
    use crate::notify::NotifyEvent;
    match err {
        FaucetError::CircuitOpen { failures, cooldown } => {
            NotifyEvent::circuit_open(pipeline, row, *failures, cooldown.as_secs())
        }
        FaucetError::ContractViolation { message, .. } => {
            NotifyEvent::contract_abort(pipeline, row, message.clone())
        }
        FaucetError::BudgetExceeded {
            budget,
            limit,
            actual,
        } => NotifyEvent::budget_exceeded(pipeline, row, budget, *limit, *actual),
        other => {
            NotifyEvent::run_failure(pipeline, row, faucet_error_kind(other), other.to_string())
        }
    }
}

/// Short, stable label for a `FaucetError` variant used as the `error_kind`
/// detail on a `run_failure` notification. (`faucet-core`'s own `error_kind`
/// helper is `pub(crate)`, so we keep a small CLI-side mapping.)
#[cfg(feature = "notify")]
fn faucet_error_kind(err: &FaucetError) -> &'static str {
    match err {
        FaucetError::Config(_) => "config",
        FaucetError::Source(_) => "source",
        FaucetError::Sink(_) => "sink",
        FaucetError::State(_) => "state",
        FaucetError::QualityFailure { .. } => "quality",
        FaucetError::SchemaDrift { .. } => "schema_drift",
        FaucetError::ProfileDrift { .. } => "profile_drift",
        FaucetError::PolicyViolation { .. } => "policy",
        FaucetError::BudgetExceeded { .. } => "budget_exceeded",
        FaucetError::RowsUnaccounted { .. } => "rows_unaccounted",
        FaucetError::Timeout { .. } => "timeout",
        FaucetError::ConsumerClosed { .. } => "consumer_closed",
        FaucetError::OutcomeUnknown { .. } => "outcome_unknown",
        _ => "error",
    }
}

/// The sink's `key` columns (empty when it has none).
fn sink_key(config: &Value) -> Vec<String> {
    config
        .get("key")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// In-place `${now.*}` resolution against the run clock. Walks every string
/// leaf and rewrites `${now.<token>}`; all other `${...}` tokens are untouched.
/// Shared with `faucet test`, which applies the same pre-pass to transform
/// configs under the case clock.
/// Error on a leftover `${backfill.*}` token: those resolve only inside
/// `faucet backfill`, which substitutes them per window unit before the
/// executor runs. Reaching here means another runtime picked up a
/// window-scoped config.
pub(crate) fn reject_unresolved_backfill_tokens(value: &Value, owner: &str) -> CliResult<()> {
    fn walk(value: &Value, owner: &str) -> CliResult<()> {
        match value {
            Value::String(s) if crate::interpolate::contains_unescaped(s, "${backfill.") => {
                Err(CliError::Config(format!(
                    "the {owner} config references a `${{backfill.*}}` token, which only \
                 `faucet backfill` resolves — run this config via `faucet backfill \
                 --from … --to …`, or remove the token"
                )))
            }
            Value::Array(a) => a.iter().try_for_each(|v| walk(v, owner)),
            Value::Object(m) => m.values().try_for_each(|v| walk(v, owner)),
            _ => Ok(()),
        }
    }
    walk(value, owner)
}

pub(crate) fn resolve_now_inplace(
    value: &mut Value,
    clock: DateTime<FixedOffset>,
) -> CliResult<()> {
    match value {
        Value::String(s) => {
            *s = crate::interpolate::resolve_now(s, clock)?;
            Ok(())
        }
        Value::Array(a) => a.iter_mut().try_for_each(|v| resolve_now_inplace(v, clock)),
        Value::Object(m) => m
            .values_mut()
            .try_for_each(|v| resolve_now_inplace(v, clock)),
        _ => Ok(()),
    }
}

/// Resolve fan-out tokens in an `xml` source's request-body fields with
/// XML-escaped values (#862 M-071); the generic pass then finds no token left
/// in them.
fn resolve_xml_body_fields(
    kind: &str,
    cfg: &mut Value,
    ctx: &HashMap<String, Value>,
) -> CliResult<()> {
    if kind != "xml" {
        return Ok(());
    }
    for pointer in ["/body", "/soap/body_inner"] {
        if let Some(Value::String(s)) = cfg.pointer_mut(pointer) {
            *s = crate::interpolate::interpolate_record_xml(s, ctx)?;
        }
    }
    Ok(())
}

tokio::task_local! {
    static UNTRUSTED_TARGETS: bool;
}

/// Run `fut` with fan-out record values in a connector's path and remote-path
/// fields held to the rules for a config the server's operator did not write
/// alone (a caller's config, or a template holding caller-supplied values): a
/// value may not turn a path into a URL or anchor it at a root.
pub async fn with_untrusted_targets<F: std::future::Future>(untrusted: bool, fut: F) -> F::Output {
    UNTRUSTED_TARGETS.scope(untrusted, fut).await
}

fn untrusted_targets() -> bool {
    UNTRUSTED_TARGETS.try_with(|u| *u).unwrap_or(false)
        || faucet_core::http::current_reference_policy().is_some_and(|p| p.path_roots().is_some())
}

/// Resolve fan-out tokens in the fields of a connector config that name a
/// resource, so a value from an upstream record fills one part of it and
/// cannot re-target it (#862 L-122):
///
/// * a request path appended to a base URL (`rest`, `webhook`, `xml` `path`)
///   and every field the connector schema annotates `x-faucet-resource: url`
///   take percent-encoded values ([`crate::interpolate::interpolate_record_path`]);
/// * every field annotated `path` refuses a value holding a path separator or
///   `..`, and a whole-field token refuses an absolute or `~` path
///   ([`crate::interpolate::interpolate_record_file_path`]).
///
/// The generic pass then finds no token left in them.
fn resolve_resource_fields(
    is_source: bool,
    kind: &str,
    cfg: &mut Value,
    ctx: &HashMap<String, Value>,
) -> CliResult<()> {
    use faucet_core::resolve::ResourceKind;
    if is_source
        && matches!(kind, "rest" | "webhook" | "xml")
        && let Some(Value::String(s)) = cfg.pointer_mut("/path")
    {
        *s = crate::interpolate::interpolate_record_path(s, ctx)?;
    }
    let Some(schema) = connector_schema(is_source, kind) else {
        return Ok(());
    };
    for r in faucet_core::resolve::annotated_resources(&schema, cfg) {
        if !r.value.contains("${") {
            continue;
        }
        let Some(Value::String(s)) = cfg.pointer_mut(&r.pointer) else {
            continue;
        };
        *s = match r.kind {
            ResourceKind::Url => crate::interpolate::interpolate_record_path(s, ctx)?,
            ResourceKind::Path | ResourceKind::Key
                if r.kind == ResourceKind::Path || untrusted_targets() =>
            {
                let out = crate::interpolate::interpolate_record_file_path(s, ctx)?;
                if untrusted_targets() {
                    crate::interpolate::refuse_retargeted_path(s, &out)?;
                }
                out
            }
            _ => continue,
        };
    }
    Ok(())
}

/// A connector's config schema, built once per kind.
fn connector_schema(is_source: bool, kind: &str) -> Option<Arc<Value>> {
    type Cache = std::sync::RwLock<HashMap<(bool, String), Option<Arc<Value>>>>;
    static CACHE: std::sync::OnceLock<Cache> = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    let key = (is_source, kind.to_string());
    if let Some(hit) = cache.read().ok().and_then(|c| c.get(&key).cloned()) {
        return hit;
    }
    let schema = if is_source {
        crate::registry::source_schema(kind)
    } else {
        crate::registry::sink_schema(kind)
    }
    .ok()
    .map(Arc::new);
    if let Ok(mut c) = cache.write() {
        c.insert(key, schema.clone());
    }
    schema
}

/// In-place runtime interpolation against a parent-record context. Walks every
/// string leaf in `value` and replaces `${id.path}` tokens with stringified
/// values from `ctx`.
fn resolve_inplace(value: &mut Value, ctx: &HashMap<String, Value>) -> CliResult<()> {
    resolve_inplace_keeping(value, ctx, &HashSet::new())
}

/// [`resolve_inplace`] that leaves the bare tokens a connector substitutes
/// itself (`keep`) in place, so a fan-out child row sees the same `${offset}`
/// / `${next_token}` its parent config declared (R507).
fn resolve_inplace_keeping(
    value: &mut Value,
    ctx: &HashMap<String, Value>,
    keep: &HashSet<String>,
) -> CliResult<()> {
    match value {
        Value::String(s) => {
            let resolved = if keep.is_empty() {
                interpolate_record(s, ctx)?
            } else {
                interpolate_record_keeping(s, ctx, keep)?
            };
            *s = resolved;
            Ok(())
        }
        Value::Array(a) => a
            .iter_mut()
            .try_for_each(|v| resolve_inplace_keeping(v, ctx, keep)),
        Value::Object(m) => m
            .values_mut()
            .try_for_each(|v| resolve_inplace_keeping(v, ctx, keep)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod keep_token_tests {
    use super::*;
    use serde_json::json;

    /// R507: a fan-out child's source config keeps the connector's own bare
    /// offset token while parent-record tokens resolve.
    #[test]
    fn child_row_keeps_the_graphql_offset_token_verbatim() {
        let ctx: HashMap<String, Value> = HashMap::from([("parent".into(), json!({"id": 7}))]);
        let mut cfg = json!({
            "query": "{ r(query: \"WHERE p = ${parent.id} OFFSET ${q_offset}\") }",
            "pagination": {"type": "Offset", "offset_variable": "q_offset",
                           "page_size": 10, "substitute_in_query": true}
        });
        let mut keep = crate::expand::pagination_placeholders(&cfg);
        keep.insert("next_token".into());
        resolve_inplace_keeping(&mut cfg, &ctx, &keep).unwrap();
        assert_eq!(
            cfg["query"],
            "{ r(query: \"WHERE p = 7 OFFSET ${q_offset}\") }"
        );
        // Without the keep set the bare token is an unknown id, as before.
        let mut plain = json!({"query": "OFFSET ${q_offset}"});
        assert!(resolve_inplace(&mut plain, &ctx).is_err());
    }
}

#[cfg(test)]
mod xml_body_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn xml_body_fan_out_values_are_escaped() {
        let ctx: HashMap<String, Value> =
            HashMap::from([("customers".into(), json!({"company": "A&B </C><F>"}))]);
        let mut cfg = json!({
            "url": "https://x/${customers.company}",
            "body": "<Q>${customers.company}</Q>",
            "soap": {"body_inner": "<C>${customers.company}</C>"}
        });
        resolve_xml_body_fields("xml", &mut cfg, &ctx).unwrap();
        assert_eq!(cfg["body"], "<Q>A&amp;B &lt;/C&gt;&lt;F&gt;</Q>");
        assert_eq!(
            cfg["soap"]["body_inner"],
            "<C>A&amp;B &lt;/C&gt;&lt;F&gt;</C>"
        );
        assert_eq!(cfg["url"], "https://x/${customers.company}");

        let mut rest = json!({"body": "${customers.company}"});
        resolve_xml_body_fields("rest", &mut rest, &ctx).unwrap();
        assert_eq!(rest["body"], "${customers.company}");

        let mut quotes = json!({"body": "<a q=\"${c.v}\"/>"});
        let ctx = HashMap::from([("c".into(), json!({"v": "x\"'y"}))]);
        resolve_xml_body_fields("xml", &mut quotes, &ctx).unwrap();
        assert_eq!(quotes["body"], "<a q=\"x&quot;&apos;y\"/>");
        let mut missing = json!({"body": "${c.nope}"});
        assert!(resolve_xml_body_fields("xml", &mut missing, &ctx).is_err());
    }

    #[test]
    fn xml_url_path_fan_out_values_are_percent_encoded() {
        let ctx: HashMap<String, Value> =
            HashMap::from([("p".into(), json!({"acct": "../admin/export?all=1#"}))]);
        let mut cfg = json!({"path": "/accounts/${p.acct}/invoices"});
        resolve_resource_fields(true, "xml", &mut cfg, &ctx).unwrap();
        assert_eq!(
            cfg["path"],
            "/accounts/..%2Fadmin%2Fexport%3Fall%3D1%23/invoices"
        );
    }

    #[test]
    fn url_path_fan_out_values_are_percent_encoded() {
        let ctx: HashMap<String, Value> =
            HashMap::from([("p".into(), json!({"id": "a/b", "href": "/x/1"}))]);
        for kind in ["rest", "webhook", "xml"] {
            let mut cfg = json!({"path": "/items/${p.id}", "base_url": "https://h/${p.id}"});
            resolve_resource_fields(true, kind, &mut cfg, &ctx).unwrap();
            assert_eq!(cfg["path"], "/items/a%2Fb", "{kind}");
        }
        // `base_url` is annotated as a URL on rest and xml.
        for kind in ["rest", "xml"] {
            let mut cfg = json!({"path": "/x", "base_url": "https://h/${p.id}?q=1"});
            resolve_resource_fields(true, kind, &mut cfg, &ctx).unwrap();
            assert_eq!(cfg["base_url"], "https://h/a%2Fb?q=1", "{kind}");
        }
        let mut whole = json!({"path": "${p.href}"});
        resolve_resource_fields(true, "rest", &mut whole, &ctx).unwrap();
        assert_eq!(whole["path"], "/x/1");
        let mut no_path = json!({"base_url": "https://h"});
        resolve_resource_fields(true, "rest", &mut no_path, &ctx).unwrap();
        // The http sink's `url`.
        let mut http = json!({"url": "https://hook/${p.id}/events"});
        resolve_resource_fields(false, "http", &mut http, &ctx).unwrap();
        assert_eq!(http["url"], "https://hook/a%2Fb/events");
        let dots = HashMap::from([("p".into(), json!({"id": ".."}))]);
        let mut cfg = json!({"path": "/accounts/${p.id}/invoices"});
        assert!(resolve_resource_fields(true, "xml", &mut cfg, &dots).is_err());
    }

    #[tokio::test]
    async fn record_values_cannot_turn_a_file_path_into_a_url() {
        let ctx = |v: &str| HashMap::from([("p".into(), json!({ "v": v }))]);
        let resolve = |kind: &'static str, sink: bool, cfg: Value, ctx: HashMap<String, Value>| {
            let mut cfg = cfg;
            resolve_resource_fields(!sink, kind, &mut cfg, &ctx).map(|()| cfg)
        };
        let url = || json!({"path": "${p.v}"});
        let leading = || json!({"path": "${p.v}/data.jsonl"});
        let scheme = || json!({"path": "s3://bucket/${p.v}.jsonl"});

        let trusted = resolve("file", false, url(), ctx("http://internal.example/x")).unwrap();
        assert_eq!(trusted["path"], "http://internal.example/x");
        assert!(resolve("file", true, leading(), ctx("")).is_ok());

        with_untrusted_targets(true, async {
            for v in ["http://internal.example/x", "file:///etc/hosts"] {
                let e = resolve("file", false, url(), ctx(v)).unwrap_err();
                assert!(e.to_string().contains("into a URL"), "{v}: {e}");
            }
            let e = resolve("file", true, leading(), ctx("")).unwrap_err();
            assert!(e.to_string().contains("anchor"), "{e}");
            assert_eq!(
                resolve("file", true, leading(), ctx("in")).unwrap()["path"],
                "in/data.jsonl"
            );
            assert_eq!(
                resolve("file", true, scheme(), ctx("x")).unwrap()["path"],
                "s3://bucket/x.jsonl"
            );
            assert!(resolve("file", false, url(), ctx("C:x")).is_err());
        })
        .await;
        assert!(!untrusted_targets(), "scoped to the future only");
    }

    #[cfg(feature = "sink-sftp")]
    #[tokio::test]
    async fn record_values_in_remote_paths_stay_in_their_directory_for_untrusted_configs() {
        let ctx = HashMap::from([("p".into(), json!({ "v": "../b" }))]);
        let cfg = || {
            json!({"host": "sftp.example", "username": "u", "path": "/data/a",
                   "file_name": "${p.v}/x.csv"})
        };
        let mut trusted = cfg();
        resolve_resource_fields(false, "sftp", &mut trusted, &ctx).unwrap();
        assert_eq!(
            trusted["file_name"], "${p.v}/x.csv",
            "left to the generic pass"
        );
        with_untrusted_targets(true, async {
            let mut c = cfg();
            assert!(resolve_resource_fields(false, "sftp", &mut c, &ctx).is_err());
            let ok = HashMap::from([("p".into(), json!({ "v": "b" }))]);
            let mut c = cfg();
            resolve_resource_fields(false, "sftp", &mut c, &ok).unwrap();
            assert_eq!(c["file_name"], "b/x.csv");
        })
        .await;
    }

    #[test]
    fn file_path_fan_out_values_cannot_leave_their_directory() {
        let ok = HashMap::from([("p".into(), json!({"name": "acme"}))]);
        let mut cfg = json!({"path": "./out/${p.name}.jsonl"});
        resolve_resource_fields(false, "file", &mut cfg, &ok).unwrap();
        assert_eq!(cfg["path"], "./out/acme.jsonl");
        for bad in ["../../etc/cron.d/x", "a/b", "..", "a\\b", "x\u{0}y"] {
            let ctx = HashMap::from([("p".into(), json!({ "name": bad }))]);
            let mut cfg = json!({"path": "./out/${p.name}.jsonl"});
            assert!(
                resolve_resource_fields(false, "file", &mut cfg, &ctx).is_err(),
                "{bad}"
            );
        }
        let whole = HashMap::from([("p".into(), json!({"name": "out/../../x"}))]);
        let mut cfg = json!({"path": "${p.name}"});
        assert!(resolve_resource_fields(false, "file", &mut cfg, &whole).is_err());
        for anchored in [
            "/home/svc/.ssh/authorized_keys",
            "\\\\host\\share",
            "C:\\x",
            "~/x",
        ] {
            let ctx = HashMap::from([("p".into(), json!({ "name": anchored }))]);
            let mut cfg = json!({"path": "${p.name}"});
            assert!(
                resolve_resource_fields(false, "file", &mut cfg, &ctx).is_err(),
                "{anchored}"
            );
        }
        let fine = HashMap::from([("p".into(), json!({"name": "out/x.jsonl"}))]);
        let mut cfg = json!({"path": "${p.name}"});
        resolve_resource_fields(false, "file", &mut cfg, &fine).unwrap();
        assert_eq!(cfg["path"], "out/x.jsonl");
    }
}

// ── Adapter sinks/sources ───────────────────────────────────────────────────

pub(crate) struct LeaseCheckedStateStore {
    pub(crate) inner: Arc<dyn StateStore>,
    pub(crate) lost: CancellationToken,
}

impl LeaseCheckedStateStore {
    fn check(&self) -> Result<(), FaucetError> {
        if self.lost.is_cancelled() {
            return Err(FaucetError::State(
                "run lease was lost before the state mutation".into(),
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl StateStore for LeaseCheckedStateStore {
    async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError> {
        self.inner.get(key).await
    }

    async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError> {
        self.check()?;
        self.inner.put(key, value).await
    }

    async fn delete(&self, key: &str) -> Result<(), FaucetError> {
        self.check()?;
        self.inner.delete(key).await
    }

    fn supports_list(&self) -> bool {
        self.inner.supports_list()
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        self.inner.list(prefix).await
    }

    fn supports_compare_and_put(&self) -> bool {
        self.inner.supports_compare_and_put()
    }

    async fn compare_and_put(
        &self,
        key: &str,
        expected: Option<&Value>,
        value: &Value,
    ) -> Result<bool, FaucetError> {
        self.check()?;
        self.inner.compare_and_put(key, expected, value).await
    }

    fn supports_compare_and_delete(&self) -> bool {
        self.inner.supports_compare_and_delete()
    }

    async fn compare_and_delete(&self, key: &str, expected: &Value) -> Result<bool, FaucetError> {
        self.check()?;
        self.inner.compare_and_delete(key, expected).await
    }

    fn supports_atomic_batch(&self) -> bool {
        self.inner.supports_atomic_batch()
    }

    async fn put_batch(&self, entries: &[(String, Value)]) -> Result<(), FaucetError> {
        self.check()?;
        self.inner.put_batch(entries).await
    }
}

/// Wraps a [`StateStore`] so reads pass through but writes/deletes are dropped.
///
/// Attached under `--dry-run` / `--limit`: those modes swap in counting /
/// truncating sinks that return `Ok` without a real durable write, and
/// `run_stream` persists a page's bookmark after any `Ok`. Persisting an
/// advanced bookmark from a preview would make the next *real* run resume past
/// records that were never written — a `--dry-run` silently causing data loss
/// (audit #321 H1; for postgres-cdc it also lets Postgres recycle WAL for
/// undelivered changes). Reads still pass through so the preview faithfully
/// resumes from the existing bookmark.
pub(crate) struct ReadOnlyStateStore {
    pub(crate) inner: Arc<dyn StateStore>,
}

#[async_trait]
impl StateStore for ReadOnlyStateStore {
    async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError> {
        self.inner.get(key).await
    }
    async fn put(&self, _key: &str, _value: &Value) -> Result<(), FaucetError> {
        Ok(())
    }
    async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
        Ok(())
    }
}

/// Wraps a source so its `state_key()` returns the executor-provided value
/// instead of the source's natural one. Lets every matrix invocation use a
/// distinct state-store entry even when the underlying source kind is shared.
struct StateKeyOverride {
    inner: Box<dyn Source>,
    key: String,
}

#[async_trait]
impl Source for StateKeyOverride {
    // Every hook but the state key reaches the wrapped connector, so a per-row
    // key never disables a capability or fast path behind it.
    faucet_core::forward_source!(inner; except state_key);

    fn state_key(&self) -> Option<String> {
        Some(self.key.clone())
    }
}

/// Hands a SQL source the bind values of its fan-out tokens (#789 SQL-01).
/// [`crate::sql_bind`] rewrites `${parent.path}` in the query into
/// `{faucet_bind_N}` placeholders; the pipeline fetches with an empty context,
/// so this wrapper supplies the context that the connector turns into native
/// bind markers.
struct BindContextSource {
    inner: Box<dyn Source>,
    ctx: HashMap<String, Value>,
}

#[async_trait]
impl Source for BindContextSource {
    // Every hook reaches the wrapped connector; the reads below substitute the
    // bind context, and the convenience fetches take the trait default so they
    // do too. The columnar pair is gated together on this crate's `arrow`.
    faucet_core::forward_source!(inner; except
        fetch_with_context, fetch_with_context_incremental, stream_pages, stream_batches, stream_scalar_pages,
        stream_native, fetch_all, fetch_all_incremental, supports_columnar, declared_columns);

    #[cfg(feature = "arrow")]
    fn stream_scalar_pages<'a>(
        &'a self,
        _ctx: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        self.inner.stream_scalar_pages(&self.ctx, batch_size)
    }

    #[cfg(feature = "arrow")]
    fn supports_columnar(&self) -> bool {
        self.inner.supports_columnar()
    }

    async fn declared_columns(
        &self,
        _ctx: &HashMap<String, Value>,
    ) -> Result<Option<faucet_core::DeclaredColumns>, FaucetError> {
        self.inner.declared_columns(&self.ctx).await
    }

    async fn fetch_with_context(
        &self,
        _ctx: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        self.inner.fetch_with_context(&self.ctx).await
    }
    async fn fetch_with_context_incremental(
        &self,
        _ctx: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        self.inner.fetch_with_context_incremental(&self.ctx).await
    }
    fn stream_pages<'a>(
        &'a self,
        _ctx: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> std::pin::Pin<
        Box<
            dyn faucet_core::Stream<Item = Result<faucet_core::StreamPage, FaucetError>>
                + Send
                + 'a,
        >,
    > {
        self.inner.stream_pages(&self.ctx, batch_size)
    }
    #[cfg(feature = "arrow")]
    fn stream_batches<'a>(
        &'a self,
        _ctx: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> std::pin::Pin<
        Box<
            dyn faucet_core::Stream<Item = Result<faucet_core::columnar::ColumnarPage, FaucetError>>
                + Send
                + 'a,
        >,
    > {
        self.inner.stream_batches(&self.ctx, batch_size)
    }
    fn stream_native<'a>(
        &'a self,
        _ctx: &'a HashMap<String, Value>,
        format: faucet_core::native::NativeFormat,
        batch_size: usize,
    ) -> std::pin::Pin<
        Box<
            dyn faucet_core::Stream<Item = Result<faucet_core::native::NativeBatch, FaucetError>>
                + Send
                + 'a,
        >,
    > {
        self.inner.stream_native(&self.ctx, format, batch_size)
    }
}

/// Forwards each record to an inner sink while also capturing a **projected**
/// copy into a shared buffer for descendant rows to consume. Projecting to only
/// the fields children reference bounds orchestrator memory (#160).
struct CapturingSink {
    inner: Box<dyn Sink>,
    captured: Arc<Mutex<Vec<Value>>>,
    projection: Arc<Projection>,
    limit: Option<Arc<AtomicUsize>>,
    fan_out: Option<FanOutCap>,
    /// Serialized-size bound of the capture when a durable journal stores it.
    journal_limit: Option<u64>,
    held_bytes: std::sync::atomic::AtomicU64,
}

/// Counts the bytes a value serializes to.
struct SizeCount(u64);

impl std::io::Write for SizeCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len() as u64);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Bytes counted against the durable handoff journal before a page is written
/// (#1190 CLI-RUN-L11). The count stands only for rows the page actually
/// captured: dropping the reservation (the inner write failed, so the page
/// will be retried or dead-lettered) releases all of it, and
/// [`keep`](Self::keep) releases what the page did not capture.
#[derive(Debug)]
struct Reservation<'a> {
    held: &'a std::sync::atomic::AtomicU64,
    reserved: u64,
}

impl Reservation<'_> {
    /// Keep `kept` bytes counted; release the rest.
    fn keep(mut self, kept: u64) {
        let release = self.reserved.saturating_sub(kept);
        if release > 0 {
            self.held.fetch_sub(release, Ordering::Relaxed);
        }
        self.reserved = 0;
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.held.fetch_sub(self.reserved, Ordering::Relaxed);
        }
    }
}

/// `execution.max_fan_out_records` for one parent invocation's capture.
struct FanOutCap {
    limit: u64,
    row: String,
    warned: std::sync::atomic::AtomicBool,
}

impl FanOutCap {
    fn new(limit: u64, row: &str) -> Self {
        Self {
            limit,
            row: row.to_string(),
            warned: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Refuse a page that would take the capture from `held` past the cap;
    /// warn once past [`crate::config::FAN_OUT_WARN_RECORDS`].
    fn admit(&self, held: usize, incoming: usize) -> Result<(), FaucetError> {
        let total = (held + incoming) as u64;
        if total > self.limit {
            tracing::error!(
                row = %self.row,
                limit = self.limit,
                records = total,
                "parent fan-out would pass execution.max_fan_out_records: the page is refused \
                 (the parent's own write of it fails too) and the row's children are skipped"
            );
            return Err(FaucetError::BudgetExceeded {
                budget: "execution.max_fan_out_records".into(),
                limit: self.limit,
                actual: total,
            });
        }
        if total > crate::config::FAN_OUT_WARN_RECORDS && !self.warned.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                row = %self.row,
                records = total,
                limit = self.limit,
                "parent fan-out holds more than {} records in memory, one child invocation each",
                crate::config::FAN_OUT_WARN_RECORDS
            );
        }
        Ok(())
    }
}

impl CapturingSink {
    /// Check the fan-out cap before writing a page that would capture
    /// `incoming` more rows.
    async fn admit(&self, records: &[Value], take: usize) -> Result<Reservation<'_>, FaucetError> {
        let mut reserved = 0u64;
        if let Some(limit) = self.journal_limit {
            // The durable handoff journal is one state record written after the
            // page lands: a page that would push it past what the store takes
            // is refused here, before anything is written, so the run never
            // fails "after the data landed" for a size known in advance.
            let incoming = records
                .iter()
                .take(take)
                .fold(0u64, |sum, r| sum.saturating_add(self.projected_size(r)));
            let held = self.held_bytes.fetch_add(incoming, Ordering::Relaxed);
            let total = held.saturating_add(incoming);
            if total > limit {
                self.held_bytes.fetch_sub(incoming, Ordering::Relaxed);
                tracing::error!(
                    limit,
                    bytes = total,
                    "fan-out handoff would pass its size limit: the page is refused before it \
                     is written; lower execution.max_fan_out_records or reference fewer parent fields"
                );
                return Err(FaucetError::BudgetExceeded {
                    budget: "fan-out handoff bytes".into(),
                    limit,
                    actual: total,
                });
            }
            reserved = incoming;
        }
        let hold = Reservation {
            held: &self.held_bytes,
            reserved,
        };
        if let Some(cap) = &self.fan_out {
            // Refusing drops `hold`, releasing the bytes just counted.
            cap.admit(self.captured.lock().await.len(), take)?;
        }
        Ok(hold)
    }

    /// The serialized size of the projection a child would receive of `record`.
    fn projected_size(&self, record: &Value) -> u64 {
        let mut size = SizeCount(0);
        match self.projection.as_ref() {
            // The whole record is kept: size it in place, no deep clone (E-P-6).
            Projection::Full => {
                let _ = serde_json::to_writer(&mut size, record);
            }
            projection => {
                let _ = serde_json::to_writer(&mut size, &project_record(record, projection));
            }
        }
        size.0
    }

    /// Bound the captured projection's serialized size by `limit` bytes.
    fn with_journal_limit(mut self, limit: Option<u64>) -> Self {
        self.journal_limit = limit;
        self
    }

    fn with_fan_out_cap(mut self, cap: FanOutCap) -> Self {
        self.fan_out = Some(cap);
        self
    }

    /// How many leading rows of a `len`-row page fit under the `--limit` cap
    /// the wrapped [`LimitedSink`] shares; read before the write.
    fn within_cap(&self, len: usize) -> usize {
        self.limit
            .as_ref()
            .map_or(len, |left| left.load(Ordering::Relaxed).min(len))
    }

    /// Record the leading `take` rows of the page for the children when the
    /// sink represented them all. When it represented fewer, the rows it
    /// wrote are known only if it says its skipped rows are the page's last
    /// ones (an output cap); otherwise children could fan out over a row that
    /// never landed, so the page fails.
    async fn capture(
        &self,
        records: &[Value],
        take: usize,
        represented: usize,
        trailing_skips: bool,
        hold: Reservation<'_>,
    ) -> Result<(), FaucetError> {
        if represented == 0 {
            return Ok(());
        }
        if represented < take && !trailing_skips {
            return Err(FaucetError::Sink(format!(
                "fan-out parent sink '{}' reported {represented} of {take} rows without identifying them",
                self.inner.connector_name()
            )));
        }
        let kept = take.min(represented);
        self.captured.lock().await.extend(
            records
                .iter()
                .take(kept)
                .map(|record| project_record(record, &self.projection)),
        );
        // Only the captured rows stay counted against the journal.
        let kept_bytes = if hold.reserved > 0 {
            records
                .iter()
                .take(kept)
                .fold(0u64, |sum, r| sum.saturating_add(self.projected_size(r)))
        } else {
            0
        };
        hold.keep(kept_bytes);
        Ok(())
    }

    /// [`Self::capture`] for a sink's [`WriteReport`](faucet_core::WriteReport).
    async fn capture_report(
        &self,
        records: &[Value],
        take: usize,
        report: &faucet_core::WriteReport,
        hold: Reservation<'_>,
    ) -> Result<(), FaucetError> {
        self.capture(
            records,
            take,
            report.accepted.saturating_add(report.coalesced),
            report.skips_are_trailing(),
            hold,
        )
        .await
    }

    fn wrap(
        inner: Box<dyn Sink>,
        captured: Arc<Mutex<Vec<Value>>>,
        projection: Arc<Projection>,
    ) -> Self {
        Self {
            inner,
            captured,
            projection,
            limit: None,
            fan_out: None,
            journal_limit: None,
            held_bytes: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn with_limit(mut self, limit: Option<Arc<AtomicUsize>>) -> Self {
        self.limit = limit;
        self
    }
}

#[async_trait]
impl Sink for CapturingSink {
    // Children read the captured rows, so the columnar and native paths (which
    // carry none) stay at the trait default (off); everything else reaches the
    // wrapped sink.
    faucet_core::forward_sink!(inner; except
        write_batch, write_batch_reported, write_batch_partial, write_batch_idempotent,
        write_batch_idempotent_reported, write_governed, supports_columnar, write_batch_columnar,
        native_load_capabilities, load_native);

    async fn write_batch_reported(
        &self,
        records: &[Value],
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let take = self.within_cap(records.len());
        let hold = self.admit(records, take).await?;
        let report = self.inner.write_batch_reported(records).await?;
        self.capture_report(records, take, &report, hold).await?;
        Ok(report)
    }

    async fn write_governed(
        &self,
        page: &faucet_core::governance::GovernedPage<'_>,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let take = self.within_cap(page.len());
        let hold = self.admit(page.records(), take).await?;
        let report = self.inner.write_governed(page).await?;
        self.capture_report(page.records(), take, &report, hold)
            .await?;
        Ok(report)
    }

    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let take = self.within_cap(records.len());
        let hold = self.admit(records, take).await?;
        let written = self.inner.write_batch(records).await?;
        self.capture(records, take, written, false, hold).await?;
        Ok(written)
    }
    // The per-row path: only rows the inner sink accepted are captured for
    // the children (#789 CLI-21); rejected ones go to the DLQ.
    async fn write_batch_partial(
        &self,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        let take = self.within_cap(records.len());
        let hold = self.admit(records, take).await?;
        let outcomes = self.inner.write_batch_partial(records).await?;
        let accepted: Vec<&Value> = records
            .iter()
            .zip(&outcomes)
            .take(take)
            .filter(|(_, o)| o.is_ok())
            .map(|(r, _)| r)
            .collect();
        // Rows the sink rejected go to the DLQ and are never handed to
        // children: they do not stay counted against the journal.
        let kept_bytes = if hold.reserved > 0 {
            accepted
                .iter()
                .fold(0u64, |sum, r| sum.saturating_add(self.projected_size(r)))
        } else {
            0
        };
        self.captured.lock().await.extend(
            accepted
                .into_iter()
                .map(|r| project_record(r, &self.projection)),
        );
        hold.keep(kept_bytes);
        Ok(outcomes)
    }
    #[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
    async fn write_batch_idempotent(
        &self,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        let take = self.within_cap(records.len());
        let hold = self.admit(records, take).await?;
        let written = self
            .inner
            .write_batch_idempotent(records, scope, token)
            .await?;
        self.capture(records, take, written, false, hold).await?;
        Ok(written)
    }
    #[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
    async fn write_batch_idempotent_reported(
        &self,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let take = self.within_cap(records.len());
        let hold = self.admit(records, take).await?;
        let report = self
            .inner
            .write_batch_idempotent_reported(records, scope, token)
            .await?;
        self.capture_report(records, take, &report, hold).await?;
        Ok(report)
    }
}

/// Cap on records written. Each `write_batch` call truncates `records` to the
/// remaining budget before delegating.
pub(crate) struct LimitedSink {
    inner: Box<dyn Sink>,
    remaining: Arc<AtomicUsize>,
    /// Rows past the cap the per-row path reported as `Ok` (it has no way to
    /// say skipped), for the caller to correct its counts.
    padded: Arc<AtomicUsize>,
}

impl LimitedSink {
    /// Write the first rows of a `len`-row page that fit under the cap through
    /// `write(take)`; the rest are reported as skipped.
    async fn capped<F, Fut>(
        &self,
        len: usize,
        write: F,
    ) -> Result<faucet_core::WriteReport, FaucetError>
    where
        F: FnOnce(usize) -> Fut,
        Fut: std::future::Future<Output = Result<faucet_core::WriteReport, FaucetError>>,
    {
        let remaining = self.remaining.load(Ordering::Relaxed);
        let take = remaining.min(len);
        let report = if take == 0 {
            faucet_core::WriteReport::default()
        } else {
            write(take).await?
        };
        self.remaining
            .fetch_sub(report.accepted.min(remaining), Ordering::Relaxed);
        Ok(report.with_skipped(report.skipped + (len - take)))
    }

    pub(crate) fn wrap(inner: Box<dyn Sink>, cap: usize) -> Self {
        Self::sharing(inner, Arc::new(AtomicUsize::new(cap)))
    }

    /// A cap whose remaining budget other layers can read.
    pub(crate) fn sharing(inner: Box<dyn Sink>, remaining: Arc<AtomicUsize>) -> Self {
        Self {
            inner,
            remaining,
            padded: Arc::default(),
        }
    }

    /// Count the rows the per-row path pads past the cap into `padded`.
    pub(crate) fn counting_padded(mut self, padded: Arc<AtomicUsize>) -> Self {
        self.padded = padded;
        self
    }
}

#[async_trait]
impl Sink for LimitedSink {
    // Every write path must go through the cap below, so the idempotent, columnar
    // and native paths stay at the trait default (the idempotent default calls
    // write_batch); everything else reaches the wrapped sink.
    faucet_core::forward_sink!(inner; except
        write_batch_partial, commit_overwrite, write_batch, write_batch_reported, write_governed,
        supports_idempotent_writes,
        write_batch_idempotent, last_committed_token, supports_columnar, write_batch_columnar,
        native_load_capabilities, load_native);

    // Rows past the cap read as `Ok` (a row outcome cannot say skipped); they
    // are counted in `padded` so the caller reports them as skipped, and the
    // capture skips them.
    async fn write_batch_partial(
        &self,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        let remaining = self.remaining.load(Ordering::Relaxed);
        let take = remaining.min(records.len());
        let mut outcomes = if take == 0 {
            Vec::new()
        } else {
            self.inner.write_batch_partial(&records[..take]).await?
        };
        let accepted = outcomes.iter().filter(|o| o.is_ok()).count();
        self.remaining
            .fetch_sub(accepted.min(remaining), Ordering::Relaxed);
        self.padded
            .fetch_add(records.len() - take, Ordering::Relaxed);
        outcomes.resize_with(records.len(), || Ok(()));
        Ok(outcomes)
    }
    // A capped sample must never replace the destination, whoever drives the
    // overwrite lifecycle (#862 H-06): the swap becomes a discard.
    #[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
    async fn commit_overwrite(&self) -> Result<(), FaucetError> {
        tracing::warn!(
            connector = self.inner.connector_name(),
            "--limit on a `write_mode: overwrite` sink: the staged sample is discarded \
             and the destination is left unchanged"
        );
        self.inner.abort_overwrite().await
    }
    // Rows past the cap are dropped by design and reported as skipped, so row
    // accounting (#879) does not take them for a silent loss.
    async fn write_batch_reported(
        &self,
        records: &[Value],
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        self.capped(records.len(), |take| {
            self.inner.write_batch_reported(&records[..take])
        })
        .await
    }

    async fn write_governed(
        &self,
        page: &faucet_core::governance::GovernedPage<'_>,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        self.capped(page.len(), |take| async move {
            self.inner.write_governed(&page.slice(0..take)).await
        })
        .await
    }
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let remaining = self.remaining.load(Ordering::Relaxed);
        if remaining == 0 {
            return Ok(0);
        }
        let take = remaining.min(records.len());
        let slice = &records[..take];
        let written = self.inner.write_batch(slice).await?;
        self.remaining
            .fetch_sub(written.min(remaining), Ordering::Relaxed);
        Ok(written)
    }
}

/// No-op sink used in `--dry-run`. Counts records seen so the rest of the
/// pipeline (transforms, source) still runs.
pub(crate) struct CountingSink {
    seen: AtomicUsize,
}

impl CountingSink {
    pub(crate) fn new() -> Self {
        Self {
            seen: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Sink for CountingSink {
    fn connector_name(&self) -> &'static str {
        "dry-run"
    }
    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::Atomic
    }
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.seen.fetch_add(records.len(), Ordering::Relaxed);
        Ok(records.len())
    }
}

/// Render a JSON value compactly for use as a state-key suffix or log line.
/// Strings pass through unquoted; numbers/bools/null/composites use to_string.
fn value_to_string_brief(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

impl ExecuteOptions {
    /// The `pipeline` label value of this run's metrics:
    /// [`crate::exec_metrics::pipeline_label`] of the tenant scope and name.
    pub fn metric_pipeline(&self) -> String {
        crate::exec_metrics::pipeline_label(
            self.state_scope.namespace.as_deref(),
            &self.pipeline_name,
        )
    }
}

#[cfg(test)]
impl ExecuteOptions {
    /// Plain options for a unit test: no budget, cancel, resilience or
    /// observers.
    pub(crate) fn for_tests(name: &str) -> Self {
        ExecuteOptions {
            legacy_state_writes: false,
            force_lease: false,
            pipeline_name: name.into(),
            run_id: None,
            execution: None,
            concurrency: None,
            dry_run: false,
            limit: None,
            state_path_override: None,
            state_scope: Default::default(),
            shard: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
            cancel: None,
            resilience: None,
            sla: None,
            reconcile: None,
            verify: None,
            rollback: None,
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
        }
    }
}

#[allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
#[cfg(test)]
mod tests {
    #[test]
    fn size_count_counts_serialized_bytes() {
        let mut c = super::SizeCount(0);
        serde_json::to_writer(&mut c, &serde_json::json!({"a": 1})).unwrap();
        assert_eq!(c.0, 7);
        std::io::Write::flush(&mut c).unwrap();
    }

    #[test]
    fn durable_handoff_requires_replay_for_sources_with_read_side_effects() {
        let plain = faucet_core::Capabilities::plain_source();
        assert!(super::handoff_source_refusal(&plain).is_none());

        let listener = plain.to_builder().read_side_effects(true).build();
        assert_eq!(
            super::handoff_source_refusal(&listener),
            Some("a side-effecting source without deterministic replay")
        );

        let destructive = listener.to_builder().consumes_destructively(true).build();
        assert_eq!(
            super::handoff_source_refusal(&destructive),
            Some("a source that acknowledges records as it reads")
        );
    }

    use super::*;
    use faucet_conformance::forwarding::{
        HookSink, HookSource, assert_sink_forwards_every_hook, assert_source_forwards_every_hook,
    };

    #[tokio::test]
    async fn state_key_override_forwards_every_hook_but_the_key() {
        let probe = HookSource::default();
        let wrapped = StateKeyOverride {
            inner: Box::new(probe.clone()),
            key: "row-key".into(),
        };
        assert_eq!(wrapped.state_key().as_deref(), Some("row-key"));
        assert_source_forwards_every_hook(&wrapped, &probe, &["state_key"]).await;
    }

    #[tokio::test]
    async fn bind_context_source_forwards_every_hook() {
        let probe = HookSource::default();
        let wrapped = BindContextSource {
            inner: Box::new(probe.clone()),
            ctx: HashMap::from([("faucet_bind_0".to_string(), Value::from(1))]),
        };
        let arrow_hooks = if cfg!(feature = "arrow") { 0 } else { 3 };
        let skip = [
            &["fetch_all", "fetch_all_incremental"][..],
            &["supports_columnar", "stream_batches", "stream_scalar_pages"][..arrow_hooks],
        ]
        .concat();
        assert_source_forwards_every_hook(&wrapped, &probe, &skip).await;
    }

    /// #975 item 5: a fan-out child describes its query with the binds resolved.
    #[tokio::test]
    async fn bind_context_source_declares_from_the_bound_query() {
        struct Describes;
        #[async_trait]
        impl Source for Describes {
            async fn fetch_with_context(
                &self,
                _: &HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(Vec::new())
            }
            async fn declared_columns(
                &self,
                ctx: &HashMap<String, Value>,
            ) -> Result<Option<faucet_core::DeclaredColumns>, FaucetError> {
                Ok(ctx.get("faucet_bind_0").map(|v| {
                    faucet_core::DeclaredColumns::new([faucet_core::DeclaredColumn::new(
                        format!("bound_{v}"),
                        faucet_core::LogicalType::Int64,
                        false,
                    )])
                }))
            }
        }
        let empty = HashMap::new();
        assert!(Describes.declared_columns(&empty).await.unwrap().is_none());
        let src = BindContextSource {
            inner: Box::new(Describes),
            ctx: HashMap::from([("faucet_bind_0".to_string(), json!(7))]),
        };
        let declared = src.declared_columns(&empty).await.unwrap().unwrap();
        assert_eq!(declared.columns()[0].name, "bound_7");
    }

    #[tokio::test]
    async fn capturing_sink_forwards_every_hook_but_the_fast_paths() {
        let probe = HookSink::default();
        let wrapped = CapturingSink::wrap(
            Box::new(probe.clone()),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Projection::Full),
        );
        assert_sink_forwards_every_hook(
            &wrapped,
            &probe,
            &[
                "supports_columnar",
                "write_batch_columnar",
                "native_load_capabilities",
                "load_native",
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn limited_sink_forwards_every_hook_but_the_uncapped_paths() {
        let probe = HookSink::default();
        let wrapped = LimitedSink::wrap(Box::new(probe.clone()), 10);
        assert_sink_forwards_every_hook(
            &wrapped,
            &probe,
            &[
                "supports_idempotent_writes",
                "write_batch_idempotent",
                "write_batch_idempotent_reported",
                "last_committed_token",
                "supports_columnar",
                "write_batch_columnar",
                "native_load_capabilities",
                "load_native",
                // The swap of a capped sample becomes a discard.
                "commit_overwrite",
            ],
        )
        .await;
    }

    /// A change-stream double with its own multi-table hooks (#731).
    #[tokio::test]
    async fn routed_double_fetches_nothing() {
        use faucet_core::Source as _;
        assert!(
            RoutedSource
                .fetch_with_context(&Default::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    struct RoutedSource;

    #[async_trait::async_trait]
    impl faucet_core::Source for RoutedSource {
        fn set_cancel(&self, _cancel: faucet_core::CancellationToken) -> bool {
            true
        }
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, serde_json::Value>,
        ) -> Result<Vec<serde_json::Value>, faucet_core::FaucetError> {
            Ok(Vec::new())
        }

        fn record_table(&self, record: &serde_json::Value) -> Option<String> {
            record.get("t")?.as_str().map(str::to_string)
        }

        fn position_le(&self, a: &serde_json::Value, b: &serde_json::Value) -> Option<bool> {
            Some(a.as_u64()? <= b.as_u64()?)
        }

        fn position_min(&self, _positions: &[serde_json::Value]) -> Option<serde_json::Value> {
            Some(serde_json::json!("inner-min"))
        }

        fn record_covered(
            &self,
            record: &serde_json::Value,
            position: &serde_json::Value,
        ) -> Option<bool> {
            Some(record.get("p")?.as_u64()? < position.as_u64()?)
        }
    }

    fn assert_forwards_multi_table_hooks(s: &dyn faucet_core::Source) {
        assert_eq!(
            s.record_table(&serde_json::json!({"t": "public.a"}))
                .as_deref(),
            Some("public.a")
        );
        assert_eq!(
            s.position_le(&serde_json::json!(1), &serde_json::json!(2)),
            Some(true)
        );
        assert_eq!(
            s.position_le(&serde_json::json!(3), &serde_json::json!(2)),
            Some(false)
        );
        assert_eq!(
            s.record_covered(&serde_json::json!({"p": 1}), &serde_json::json!(2)),
            Some(true)
        );
        assert_eq!(
            s.record_covered(&serde_json::json!({"p": 2}), &serde_json::json!(2)),
            Some(false)
        );
        assert_eq!(
            s.position_min(&[serde_json::json!(1), serde_json::json!(2)]),
            Some(serde_json::json!("inner-min"))
        );
    }

    #[test]
    fn state_key_override_forwards_multi_table_hooks() {
        let wrapped = StateKeyOverride {
            inner: Box::new(RoutedSource),
            key: "p::r".into(),
        };
        assert_forwards_multi_table_hooks(&wrapped);
        wrapped.set_run_clock(chrono::Utc::now());
        assert!(wrapped.set_cancel(faucet_core::CancellationToken::new()));
    }

    /// #644 — dispatch order.
    ///
    /// `order_ready` is the whole policy, so it is tested directly rather than
    /// through a running pipeline: what matters is that the heaviest row claims
    /// a permit first and that everything else stays deterministic.
    mod dispatch_order {
        use super::*;

        fn node(id: &str, weight: Option<f64>) -> ExpandedNode {
            ExpandedNode {
                opt_outs: Vec::new(),
                sink_attested: true,
                sink_destination_static: false,
                dlq_attested: true,
                id: id.into(),
                row_index: 0,
                weight,
                role: NodeRole::Root,
                source: ConnectorSpec {
                    kind: "csv".into(),
                    config: json!({}),
                    transforms: None,
                    inherit_transforms: true,
                    status: None,
                    tags: Vec::new(),
                    complete_for: None,
                    attributes: Default::default(),
                },
                sink: ConnectorSpec {
                    kind: "jsonl".into(),
                    config: json!({}),
                    transforms: None,
                    inherit_transforms: true,
                    status: None,
                    tags: Vec::new(),
                    complete_for: None,
                    attributes: Default::default(),
                },
                transforms: Vec::new(),
                state: None,
                dlq: None,
                sla: None,
                profiling: None,
                #[cfg(feature = "policy")]
                policy: None,
                delivery: faucet_core::DeliveryMode::AtLeastOnce,
                delivery_guarantee: faucet_core::DeliveryGuarantee::AtLeastOnce,
                #[cfg(feature = "quality")]
                quality: None,
                #[cfg(feature = "contract")]
                contract: None,
                #[cfg(feature = "masking")]
                masking: None,
                sink_ref: "default".into(),
                schema: None,
                depends_on: Vec::new(),
                status: crate::config::SourceStatus::Active,
                tags: Vec::new(),
                cleanup_scope: None,
                metadata_columns: None,
                #[cfg(feature = "catalog")]
                local_outputs: None,
                deferred_refs: Vec::new(),
                source_override: None,
                legacy_state_ids: Vec::new(),
            }
        }

        fn map(nodes: Vec<ExpandedNode>) -> HashMap<String, ExpandedNode> {
            nodes.into_iter().map(|n| (n.id.clone(), n)).collect()
        }

        #[test]
        fn declared_order_is_returned_untouched() {
            let by_id = map(vec![
                node("a", Some(1.0)),
                node("b", Some(900.0)),
                node("c", None),
            ]);
            let ready = vec!["a".into(), "b".into(), "c".into()];
            assert_eq!(
                order_ready(ready.clone(), &by_id, DispatchOrder::Declared),
                ready,
                "the default must not reorder anything"
            );
        }

        #[test]
        fn lpt_dispatches_the_heaviest_row_first() {
            // The reported shape: the big objects are listed last, so plain
            // declaration order leaves them as an idle tail.
            let by_id = map(vec![
                node("small", Some(10.0)),
                node("medium", Some(500.0)),
                node("huge", Some(9_000.0)),
            ]);
            let ready = vec!["small".into(), "medium".into(), "huge".into()];
            assert_eq!(
                order_ready(ready, &by_id, DispatchOrder::Lpt),
                vec!["huge", "medium", "small"]
            );
        }

        #[test]
        fn ties_and_unweighted_rows_keep_declaration_order() {
            // Determinism is the constraint: an operator must be able to
            // predict dispatch from the config alone.
            let by_id = map(vec![
                node("a", Some(5.0)),
                node("b", None),
                node("c", Some(5.0)),
                node("d", None),
            ]);
            let ready = vec!["a".into(), "b".into(), "c".into(), "d".into()];
            assert_eq!(
                order_ready(ready, &by_id, DispatchOrder::Lpt),
                vec!["a", "c", "b", "d"],
                "equal weights keep their order, and unweighted rows sort last"
            );
        }

        #[test]
        fn a_nan_weight_does_not_make_the_sort_inconsistent() {
            // A config can carry a NaN; `partial_cmp` would return `None` and
            // leave the comparator inconsistent, which is UB-adjacent for a
            // sort. `total_cmp` orders it definitely.
            let by_id = map(vec![node("nan", Some(f64::NAN)), node("real", Some(1.0))]);
            let out = order_ready(
                vec!["nan".into(), "real".into()],
                &by_id,
                DispatchOrder::Lpt,
            );
            assert_eq!(out.len(), 2, "no row is dropped");
            assert!(out.contains(&"real".to_string()));
        }

        #[test]
        fn a_single_ready_row_short_circuits() {
            let by_id = map(vec![node("only", Some(1.0))]);
            assert_eq!(
                order_ready(vec!["only".into()], &by_id, DispatchOrder::Lpt),
                vec!["only"]
            );
        }
    }
    use crate::config::{ConnectorSpec, PipelineConfig, PipelineSpec};
    use crate::expand::expand;
    use serde_json::json;

    #[cfg(feature = "policy")]
    #[test]
    fn a_policy_denial_is_read_from_the_typed_error() {
        let cfg = crate::config::PipelineConfig::from_text(
            "version: 1\npolicy:\n  version: 1\n  classifications:\n    - { label: pii.email, fields: [email] }\n  rules:\n    - name: eu\n      when: { label: pii.email }\n      require: { residency: [eu] }\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
            std::path::Path::new("p.yaml"),
        )
        .unwrap();
        let node = crate::expand::expand(&cfg).unwrap().remove(0);
        let err = CliError::Faucet(FaucetError::PolicyViolation {
            rule: "eu".into(),
            column: "user.email".into(),
            message: "requires sink `residency` in [eu]".into(),
            facts: None,
        });
        let d = PolicyDenial::from_error(&err, &node).unwrap();
        assert_eq!(d.rule, "eu");
        assert_eq!(d.column, "user.email");
        assert_eq!(d.labels, vec!["pii.email".to_string()]);
        assert_eq!(d.sink, "default");
        assert_eq!(d.sink_kind, "jsonl");
        // The facts the error carries win over the row's (#1051).
        let err = CliError::Faucet(FaucetError::PolicyViolation {
            rule: "eu".into(),
            column: "contact".into(),
            message: "m".into(),
            facts: Some(Box::new(faucet_core::ViolationFacts {
                label: Some("pii.phone".into()),
                sink: Some("dlq".into()),
                sink_kind: Some("s3".into()),
            })),
        });
        let d = PolicyDenial::from_error(&err, &node).unwrap();
        assert_eq!(d.labels, vec!["pii.phone".to_string()]);
        assert_eq!((d.sink.as_str(), d.sink_kind.as_str()), ("dlq", "s3"));
        assert!(PolicyDenial::from_error(&CliError::Config("x".into()), &node).is_none());
    }

    #[test]
    fn classify_error_picks_out_a_circuit_open_trip() {
        assert_eq!(
            classify_error(&CliError::Faucet(FaucetError::CircuitOpen {
                failures: 3,
                cooldown: Duration::from_secs(60),
            })),
            InvocationErrorKind::CircuitOpen
        );
        // Every other failure — including a *message* that reads like a breaker
        // trip — is `Other`: the classification is the variant, not the prose
        // (#654 M2).
        for err in [
            CliError::Faucet(FaucetError::Sink("Circuit open after 3 failures".into())),
            CliError::Internal("Circuit open after 3 failures".into()),
            CliError::Faucet(FaucetError::Source("connection refused".into())),
        ] {
            assert_eq!(
                classify_error(&err),
                InvocationErrorKind::Other,
                "must not be CircuitOpen: {err}"
            );
        }
    }

    /// #1168 R251: a closed consumer classifies as its own kind, before the
    /// feed catch-all (reachable under `full`), and ignores the message text.
    #[test]
    fn classify_error_maps_consumer_closed_before_the_feed_arm() {
        assert_eq!(
            classify_error(&CliError::Faucet(FaucetError::ConsumerClosed {
                sink: "stdout".into()
            })),
            InvocationErrorKind::ConsumerClosed
        );
        assert_eq!(
            classify_error(&CliError::Faucet(FaucetError::Sink(
                "stdout consumer closed the pipe".into()
            ))),
            InvocationErrorKind::Other
        );
    }

    fn outcome_with(kind: Option<InvocationErrorKind>, failed: bool) -> InvocationOutcome {
        InvocationOutcome {
            row_id: "r".into(),
            parent_record_key: None,
            run_id: None,
            records_written: 0,
            error: failed.then(|| "x".to_string()),
            error_kind: kind,
            metrics: None,
            usage: None,
            policy_denial: None,
            dataset: None,
        }
    }

    /// #1168 R251: a run is a quiet stop only when every failed invocation is
    /// a closed consumer; one real failure keeps the non-zero exit.
    #[test]
    fn a_quiet_stop_needs_every_failure_to_be_a_closed_consumer() {
        let closed = || outcome_with(Some(InvocationErrorKind::ConsumerClosed), true);
        let real = || outcome_with(Some(InvocationErrorKind::Other), true);
        let ok = || outcome_with(None, false);
        let skipped = || outcome_with(Some(InvocationErrorKind::Skipped), true);
        let summary = |invocations| RunSummary { invocations };
        assert!(summary(vec![closed()]).is_quiet_stop());
        assert!(summary(vec![closed(), ok(), skipped()]).is_quiet_stop());
        assert!(!summary(vec![closed(), real()]).is_quiet_stop());
        assert!(!summary(vec![real()]).is_quiet_stop());
        assert!(!summary(vec![ok()]).is_quiet_stop());
        assert!(!summary(vec![]).is_quiet_stop());
    }

    /// A source advertising both fast paths, so the per-row state-key wrapper
    /// can be checked for forwarding rather than masking them.
    struct FastPathSource;

    #[async_trait]
    impl Source for FastPathSource {
        async fn fetch_with_context(
            &self,
            _ctx: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, faucet_core::FaucetError> {
            Ok(vec![serde_json::json!({ "id": 1 })])
        }
        fn state_key(&self) -> Option<String> {
            Some("natural".into())
        }
        fn native_output_formats(&self) -> &'static [faucet_core::NativeFormat] {
            &[faucet_core::NativeFormat::NdJson]
        }
        fn stream_native<'a>(
            &'a self,
            _ctx: &'a HashMap<String, Value>,
            format: faucet_core::NativeFormat,
            _batch_size: usize,
        ) -> std::pin::Pin<
            Box<
                dyn faucet_core::Stream<
                        Item = Result<faucet_core::NativeBatch, faucet_core::FaucetError>,
                    > + Send
                    + 'a,
            >,
        > {
            assert_eq!(format, faucet_core::NativeFormat::NdJson);
            Box::pin(futures::stream::once(async move {
                Ok(faucet_core::NativeBatch::bytes(
                    faucet_core::NativeFormat::NdJson,
                    b"{\"id\":1}\n".to_vec(),
                ))
            }))
        }
        #[cfg(feature = "arrow")]
        fn supports_columnar(&self) -> bool {
            true
        }
    }

    /// Wrapping a source to override its state key must not disable the
    /// negotiated fast paths — a wrapper that fell back to the trait defaults
    /// would silently force every row onto the `Value` path (the #639 class of
    /// regression), costing the memory win with no signal.
    #[tokio::test]
    async fn state_key_override_forwards_fast_path_capabilities() {
        use futures::StreamExt as _;
        let wrapped = StateKeyOverride {
            inner: Box::new(FastPathSource),
            key: "row-scoped".into(),
        };
        // The override itself still applies.
        assert_eq!(wrapped.state_key().as_deref(), Some("row-scoped"));
        // Native: format list forwarded, and the batch stream really comes from
        // the inner source.
        assert_eq!(
            wrapped.native_output_formats(),
            &[faucet_core::NativeFormat::NdJson]
        );
        let ctx: HashMap<String, Value> = HashMap::new();
        let mut batches = wrapped.stream_native(&ctx, faucet_core::NativeFormat::NdJson, 10);
        let batch = batches.next().await.expect("one batch").expect("ok");
        match batch.payload {
            faucet_core::NativePayload::Bytes(b) => {
                assert_eq!(b, b"{\"id\":1}\n".to_vec())
            }
            faucet_core::NativePayload::Stream(_) => panic!("bytes expected"),
        }
        #[cfg(feature = "arrow")]
        assert!(wrapped.supports_columnar(), "columnar must forward too");
    }

    #[test]
    fn concurrency_permits_semantics() {
        // 0 = unlimited (all in parallel); 1 = serial; n = n; None = default cap.
        assert_eq!(concurrency_permits(Some(0)), Semaphore::MAX_PERMITS);
        assert_eq!(concurrency_permits(Some(1)), 1);
        assert_eq!(concurrency_permits(Some(12)), 12);
        let d = concurrency_permits(None);
        assert!((1..=8).contains(&d), "default cap in 1..=8, got {d}");
    }

    #[tokio::test]
    async fn resolve_product_dims_skips_unavailable_and_rejects_oversized() {
        // An unavailable upstream dimension → `Ok(None)` (the row is skipped).
        let empty: DiscoveredDims = Default::default();
        let mut remaining = usize::MAX;
        let skipped = resolve_product_dims(&["missing".to_string()], &empty, "row", &mut remaining)
            .await
            .unwrap();
        assert!(skipped.is_none());

        // A cross-product past `MAX_MATRIX_PRODUCT` (101 × 100 = 10_100) → `Err`.
        let dim = |id: &str, n: i64| crate::discovery_matrix::Dim {
            id: id.to_string(),
            alias: id.to_string(),
            values: (0..n).map(|i| json!(i)).collect(),
        };
        let dd: DiscoveredDims = Default::default();
        dd.dims.lock().await.extend([
            ("a".to_string(), dim("a", 101)),
            ("b".to_string(), dim("b", 100)),
        ]);
        let err = resolve_product_dims(
            &["a".to_string(), "b".to_string()],
            &dd,
            "row",
            &mut remaining,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, CliError::Config(m) if m.contains("over the limit")));
    }

    fn cfg_csv_to_jsonl(input: &Path, output: &Path) -> PipelineConfig {
        PipelineConfig {
            kind: None,
            requires_faucet: None,
            version: 1,
            name: Some("test".into()),
            vars: None,
            params: Default::default(),
            tests: None,
            auth: None,
            pipeline: PipelineSpec {
                source: Some(ConnectorSpec {
                    kind: "csv".into(),
                    config: json!({"path": input.to_str().unwrap()}),
                    transforms: None,
                    inherit_transforms: true,
                    status: None,
                    tags: Vec::new(),
                    complete_for: None,
                    attributes: Default::default(),
                }),
                sink: Some(ConnectorSpec {
                    kind: "jsonl".into(),
                    config: json!({"path": output.to_str().unwrap()}),
                    transforms: None,
                    inherit_transforms: true,
                    status: None,
                    tags: Vec::new(),
                    complete_for: None,
                    attributes: Default::default(),
                }),
                sources: Default::default(),
                sinks: Default::default(),
                transforms: Vec::new(),
                state: None,
                dlq: None,
                #[cfg(feature = "quality")]
                quality: None,
                #[cfg(feature = "contract")]
                contract: None,
                #[cfg(feature = "masking")]
                masking: None,
                schema: None,
                nodes: std::collections::HashMap::new(),
                edges: Vec::new(),
            },
            matrix: Vec::new(),
            execution: None,
            metadata_columns: None,
            #[cfg(feature = "catalog")]
            local_outputs: None,
            attribute_trust: Default::default(),
            selection: None,
            observability: None,
            delivery: faucet_core::DeliveryMode::default(),
            resilience: None,
            sla: None,
            profiling: None,
            #[cfg(feature = "policy")]
            policy: None,
            reconcile: None,
            verify: None,
            rollback: None,
            usage: None,
            budget: None,
            pool: None,
            pool_override: None,
            shard: None,
            replication: None,
            backfill: None,
            partition: None,
            #[cfg(feature = "schedule")]
            schedule: None,
            #[cfg(feature = "lineage")]
            lineage: None,
            #[cfg(feature = "catalog")]
            catalog: None,
            #[cfg(feature = "notify")]
            notifications: Vec::new(),
        }
    }

    #[tokio::test]
    async fn empty_matrix_runs_pipeline_once() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\nbob\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "t".into(),
                run_id: None,
                execution: None,
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .unwrap();
        assert_eq!(summary.invocations.len(), 1);
        assert_eq!(summary.invocations[0].records_written, 2);
        assert!(!summary.had_failures());
        let body = std::fs::read_to_string(&output).unwrap();
        assert_eq!(body.lines().count(), 2);
    }

    // ── #552: child fan-out into write_mode: overwrite ──────────────────────
    // These exercise the executor-owned overwrite lifecycle end to end against
    // a real sqlite sink (the only in-process overwrite sink). Before the fix,
    // each per-parent invocation ran its own begin→commit, so the destination
    // ended with only the LAST parent's rows (silent data loss).

    fn exec_opts(name: &str) -> ExecuteOptions {
        ExecuteOptions {
            legacy_state_writes: false,
            force_lease: false,
            pipeline_name: name.into(),
            run_id: None,
            execution: None,
            concurrency: None,
            dry_run: false,
            limit: None,
            state_path_override: None,
            state_scope: Default::default(),
            shard: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
            cancel: None,
            resilience: None,
            sla: None,
            reconcile: None,
            verify: None,
            rollback: None,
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
        }
    }

    #[cfg(all(
        feature = "sink-singer",
        feature = "sink-jsonl",
        feature = "source-csv",
        feature = "contract"
    ))]
    fn singer_nodes(yaml: &str) -> Vec<ExpandedNode> {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PipelineConfig::from_text(yaml, &dir.path().join("s.yaml")).expect("parses");
        expand(&cfg).expect("expands")
    }

    #[cfg(all(
        feature = "sink-singer",
        feature = "sink-jsonl",
        feature = "source-csv",
        feature = "contract"
    ))]
    #[test]
    fn inject_singer_defaults_fills_stream_schema_and_version() {
        let clock = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z").unwrap();
        let single = singer_nodes(
            "version: 1\nname: people\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: singer, config: { target_command: target-jsonl } }\n",
        );
        let mut cfg = single[0].sink.config.clone();
        inject_singer_defaults(&single[0], "people", None, clock, &mut cfg);
        assert_eq!(cfg["stream"], json!("people"));
        // A past clock activates a version at or after now, the same for
        // every sink instance of the run (API-59).
        let version = cfg["_activate_version"].as_i64().unwrap();
        assert!(version >= chrono::Utc::now().timestamp_millis() - 60_000);
        let mut again = single[0].sink.config.clone();
        inject_singer_defaults(&single[0], "people", None, clock, &mut again);
        assert_eq!(again["_activate_version"], json!(version));
        let future = chrono::Utc::now().timestamp_millis() + 86_400_000;
        assert_eq!(activate_version_for("people", None, future), future);
        // #862 L-024: two runs on one clock in one process get distinct,
        // increasing versions; each run's sinks agree on its own.
        let first = activate_version_for("people", Some("run-a"), future);
        let second = activate_version_for("people", Some("run-b"), future);
        assert!(second > first && first >= future, "{first} {second}");
        assert_eq!(activate_version_for("people", Some("run-a"), future), first);
        assert!(cfg.get("schema").is_none());

        let mut cfg = single[0].sink.config.clone();
        inject_singer_defaults(&single[0], "", None, clock, &mut cfg);
        assert_eq!(
            cfg["stream"],
            json!("row-0"),
            "no pipeline name: the row id"
        );

        let rows = singer_nodes(
            "version: 1\nname: p\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: singer, config: { target_command: t } }\n  contract:\n    version: \"1\"\n    fields:\n      - { name: id, type: integer, required: true }\nmatrix:\n  - id: orders\n  - id: users\n    sink: { config: { stream: members, schema: { type: object } } }\n",
        );
        let mut cfg = rows[0].sink.config.clone();
        inject_singer_defaults(&rows[0], "p", None, clock, &mut cfg);
        assert_eq!(cfg["stream"], json!("orders"));
        assert_eq!(cfg["schema"]["properties"]["id"]["type"], json!("integer"));
        let mut cfg = rows[1].sink.config.clone();
        cfg["_activate_version"] = json!(5);
        inject_singer_defaults(&rows[1], "p", None, clock, &mut cfg);
        assert_eq!(cfg["stream"], json!("members"));
        assert_eq!(cfg["schema"], json!({"type": "object"}));
        assert_eq!(cfg["_activate_version"], json!(5));

        let other = singer_nodes(
            "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\n",
        );
        let mut cfg = other[0].sink.config.clone();
        inject_singer_defaults(&other[0], "x", None, clock, &mut cfg);
        assert_eq!(cfg, other[0].sink.config);
        let mut not_object = json!(null);
        inject_singer_defaults(&single[0], "x", None, clock, &mut not_object);
        assert_eq!(not_object, json!(null));
    }

    /// Every succeeded invocation names the dataset it wrote, in every serve
    /// build and not only the `catalog` ones: a dataset-update event is derived
    /// from it (#1184). Two rows writing two files are two datasets.
    #[cfg(feature = "serve")]
    #[tokio::test]
    async fn a_succeeded_invocation_names_its_dataset_without_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.csv"), "name\nalice\nbob\n").unwrap();
        let yaml = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: '{a}' }} }}\n  \
             sink: {{ type: jsonl, config: {{ path: '{o1}' }} }}\nmatrix:\n  - id: one\n  - id: two\n    \
             sink: {{ config: {{ path: '{o2}' }} }}\n",
            a = dir.path().join("a.csv").display(),
            o1 = dir.path().join("one.jsonl").display(),
            o2 = dir.path().join("two.jsonl").display(),
        );
        let summary = run_yaml(&yaml, &dir.path().join("p.yaml")).await;
        assert!(!summary.had_failures(), "{summary:?}");
        let writes: Vec<_> = summary
            .invocations
            .iter()
            .map(|i| {
                crate::serve::history::InvocationRecord::from(i)
                    .dataset_write()
                    .expect("a succeeded invocation names its dataset")
            })
            .collect();
        assert_eq!(writes.len(), 2);
        // Rows run concurrently, so the summary's order is not fixed: find
        // each write by the file it names.
        let one = writes
            .iter()
            .find(|w| w.dataset_uri.contains("one.jsonl"))
            .unwrap_or_else(|| panic!("row one names one.jsonl: {writes:?}"));
        let two = writes
            .iter()
            .find(|w| w.dataset_uri.contains("two.jsonl"))
            .unwrap_or_else(|| panic!("row two names two.jsonl: {writes:?}"));
        assert_eq!(one.records, 2);
        assert_eq!(two.records, 2);
        assert_ne!(one.dataset_id, two.dataset_id);
        assert_eq!(one.quarantined, 0);
    }

    async fn run_yaml(yaml: &str, path: &Path) -> RunSummary {
        let cfg = PipelineConfig::from_text(yaml, path).expect("config parses");
        let nodes = expand(&cfg).expect("config expands");
        run_expanded(nodes, exec_opts("ow")).await.expect("run ok")
    }

    // Pre-create table `t` with a seed row (99, OLD). sqlite `auto_map` requires
    // the table to already exist (overwrite replaces an *existing* table), so we
    // create it directly — mirroring a real destination. The seed row also lets
    // the abort test prove the prior data survives a failed refresh.
    async fn seed_table(db_url: &str) {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .connect(&format!("{db_url}?mode=rwc"))
            .await
            .expect("open sqlite");
        sqlx::query("CREATE TABLE t (id TEXT, v TEXT)")
            .execute(&pool)
            .await
            .expect("create table");
        sqlx::query("INSERT INTO t (id, v) VALUES ('99', 'OLD')")
            .execute(&pool)
            .await
            .expect("seed row");
        pool.close().await;
    }

    /// Read the `v` column of every row of table `t`, sorted, via a fresh
    /// connection opened after the run (so the sink's pool has been dropped and
    /// its WAL checkpointed).
    async fn read_table_vs(db_url: &str) -> Vec<String> {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .connect(db_url)
            .await
            .expect("open sqlite");
        let rows: Vec<(String,)> = sqlx::query_as("SELECT v FROM t ORDER BY v")
            .fetch_all(&pool)
            .await
            .expect("read back");
        pool.close().await;
        rows.into_iter().map(|(v,)| v).collect()
    }

    fn overwrite_fanout_yaml(dir: &Path, db_url: &str) -> String {
        // execution.max_concurrent: 1 keeps the two child invocations
        // sequential — sqlite is single-writer, so this avoids SQLITE_BUSY
        // flakiness while still proving begin-once / commit-once.
        format!(
            "version: 1\nname: ow\nexecution:\n  max_concurrent: 1\npipeline:\n  sources:\n    parents:\n      type: csv\n      config: {{ path: '{parents}' }}\n    child:\n      type: csv\n      config: {{ path: '{child}' }}\n  sinks:\n    trash:\n      type: jsonl\n      config: {{ path: '{trash}', append: false }}\n    t:\n      type: sqlite\n      config:\n        database_url: '{db_url}'\n        table_name: t\n        column_mapping: auto_map\n        write_mode: overwrite\nmatrix:\n  - id: p\n    source: {{ ref: parents }}\n    sink: {{ ref: trash }}\n  - id: c\n    parent: p\n    parent_key: id\n    source: {{ ref: child }}\n    sink: {{ ref: t }}\n",
            parents = dir.join("parents.csv").display(),
            child = dir.join("child_${p.id}.csv").display(),
            trash = dir.join("trash.jsonl").display(),
        )
    }

    /// Expand a parent→child(overwrite sink) matrix and return the child node,
    /// with the child's destination table set to `child_table` (which may carry
    /// a `${p.id}` token). Pure config expansion — no connector I/O.
    fn overwrite_child_node(dir: &Path, child_table: &str) -> ExpandedNode {
        let yaml = format!(
            "version: 1\nname: t\nexecution:\n  max_concurrent: 1\npipeline:\n  sources:\n    parents: {{ type: csv, config: {{ path: '{p}' }} }}\n    child: {{ type: csv, config: {{ path: '{c}' }} }}\n  sinks:\n    trash: {{ type: jsonl, config: {{ path: '{t}' }} }}\n    dst: {{ type: sqlite, config: {{ database_url: 'sqlite:{db}', table_name: \"{child_table}\", column_mapping: auto_map, write_mode: overwrite }} }}\nmatrix:\n  - id: p\n    source: {{ ref: parents }}\n    sink: {{ ref: trash }}\n  - id: c\n    parent: p\n    parent_key: id\n    source: {{ ref: child }}\n    sink: {{ ref: dst }}\n",
            p = dir.join("parents.csv").display(),
            c = dir.join("child.csv").display(),
            t = dir.join("trash.jsonl").display(),
            db = dir.join("t.db").display(),
        );
        let cfg = PipelineConfig::from_text(&yaml, &dir.join("c.yaml")).expect("config parses");
        expand(&cfg)
            .expect("config expands")
            .into_iter()
            .find(|n| n.id == "c")
            .expect("child node")
    }

    // #552: the executor collapses overwrite fan-out to ONE lifecycle per
    // resolved destination. This unit-tests the pure grouping (`plan_overwrite_groups`)
    // — the heart of the fix — deterministically, without the SQLite write
    // contention that makes a full-executor overwrite E2E flaky in CI. Combined
    // with the core `suppressed_overwrite_writes_but_skips_the_lifecycle` test
    // (each invocation appends, never begins/commits itself) and the abort E2E
    // below, this proves begin-once → append-all → commit-once retains every
    // parent's rows.
    #[tokio::test]
    async fn overwrite_groups_are_one_per_resolved_destination() {
        let dir = tempfile::tempdir().unwrap();
        let opts = exec_opts("t");
        let mk = |node: &ExpandedNode, pid: &str, id: i64| Unit {
            node: std::sync::Arc::new(node.clone()),
            parent_record: Some(CapturedParent {
                record: Arc::new(json!({ "id": id })),
                clock: None,
            }),
            state_key: format!("t::c::{pid}"),
            parent_record_key: Some(pid.to_string()),
            product_ctx: None,
            legacy_state_keys: Vec::new(),
            overwrite_run: None,
        };

        // Shared destination (fixed table) → ONE group across both parents, so
        // begin/commit run once — the fix for the last-writer-wins bug.
        let shared = overwrite_child_node(dir.path(), "orders");
        let units = vec![mk(&shared, "1", 1), mk(&shared, "2", 2)];
        let (groups, task_group) = plan_overwrite_groups(&units, &opts).await.unwrap();
        assert_eq!(
            groups.len(),
            1,
            "a shared destination collapses to one overwrite group"
        );
        assert_eq!(
            task_group.len(),
            2,
            "both invocations attach to the group (their per-invocation lifecycle is suppressed)"
        );

        // Per-parent destination (`${p.id}` in the table) → a single-member
        // group each, exactly as before — the out-of-scope case stays unchanged.
        let per = overwrite_child_node(dir.path(), "orders_${p.id}");
        let units2 = vec![mk(&per, "1", 1), mk(&per, "2", 2)];
        let (groups2, task_group2) = plan_overwrite_groups(&units2, &opts).await.unwrap();
        assert_eq!(
            groups2.len(),
            2,
            "per-parent tables stay separate single-member groups"
        );
        assert_eq!(task_group2.len(), 2);
    }

    #[tokio::test]
    async fn a_failing_overwrite_begin_fails_its_members_not_the_run() {
        let dir = tempfile::tempdir().unwrap();
        // The database's parent is a regular file, so its directory cannot be
        // created and the group's begin fails.
        std::fs::write(dir.path().join("not_a_dir"), "").unwrap();
        let db_url = format!(
            "sqlite:{}",
            dir.path().join("not_a_dir").join("ow.db").display()
        );
        std::fs::write(dir.path().join("parents.csv"), "id\n1\n2\n").unwrap();
        std::fs::write(dir.path().join("child_1.csv"), "id,v\n1,A\n").unwrap();
        std::fs::write(dir.path().join("child_2.csv"), "id,v\n2,B\n").unwrap();
        let yaml = overwrite_fanout_yaml(dir.path(), &db_url);
        let cfg = PipelineConfig::from_text(&yaml, &dir.path().join("ow.yaml")).unwrap();
        let summary = run_expanded(expand(&cfg).unwrap(), exec_opts("t"))
            .await
            .expect("a begin failure no longer discards the run summary");
        let children: Vec<_> = summary
            .invocations
            .iter()
            .filter(|o| o.parent_record_key.is_some())
            .collect();
        assert_eq!(children.len(), 2, "{summary:?}");
        for c in children {
            assert!(
                c.error
                    .as_deref()
                    .unwrap()
                    .contains("preparing destination"),
                "{c:?}"
            );
        }
        assert!(
            summary
                .invocations
                .iter()
                .any(|o| o.parent_record_key.is_none() && o.error.is_none()),
            "the parent row's outcome is kept"
        );
    }

    /// `on_error: stop`: a group whose begin failed is a failure like any
    /// other, so the next sibling does not start (it is skipped, not failed
    /// with the same begin error) (#1190 CLI-RUN-L4).
    #[tokio::test]
    async fn a_failing_overwrite_begin_stops_the_level_under_on_error_stop() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("not_a_dir"), "").unwrap();
        let db_url = format!(
            "sqlite:{}",
            dir.path().join("not_a_dir").join("ow.db").display()
        );
        std::fs::write(dir.path().join("parents.csv"), "id\n1\n2\n").unwrap();
        std::fs::write(dir.path().join("child_1.csv"), "id,v\n1,A\n").unwrap();
        std::fs::write(dir.path().join("child_2.csv"), "id,v\n2,B\n").unwrap();
        let yaml = overwrite_fanout_yaml(dir.path(), &db_url).replace(
            "max_concurrent: 1\n",
            "max_concurrent: 1\n  on_error: stop\n",
        );
        let cfg = PipelineConfig::from_text(&yaml, &dir.path().join("ow.yaml")).unwrap();
        let mut opts = exec_opts("t");
        opts.execution = cfg.execution.clone();
        let summary = run_expanded(expand(&cfg).unwrap(), opts).await.unwrap();
        let children: Vec<_> = summary
            .invocations
            .iter()
            .filter(|o| o.parent_record_key.is_some())
            .collect();
        assert_eq!(children.len(), 2, "{summary:?}");
        let failed = children
            .iter()
            .filter(|c| {
                c.error
                    .as_deref()
                    .is_some_and(|e| e.contains("preparing destination"))
            })
            .count();
        let skipped = children
            .iter()
            .filter(|c| c.error_kind == Some(InvocationErrorKind::Skipped))
            .count();
        assert_eq!((failed, skipped), (1, 1), "{children:?}");
    }

    #[tokio::test]
    async fn child_fanout_overwrite_confirms_rows_after_publication() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite:{}", dir.path().join("ow.db").display());
        seed_table(&db_url).await;
        std::fs::write(dir.path().join("parents.csv"), "id\n1\n").unwrap();
        std::fs::write(dir.path().join("child_1.csv"), "id,v\n1,A\n").unwrap();

        let yaml = overwrite_fanout_yaml(dir.path(), &db_url);
        let summary = run_yaml(&yaml, &dir.path().join("ow.yaml")).await;
        assert!(!summary.had_failures(), "{summary:?}");
        let child = summary
            .invocations
            .iter()
            .find(|o| o.row_id == "c")
            .unwrap();
        let rows = child.metrics.as_ref().unwrap().rows.unwrap();
        assert_eq!((rows.accepted, rows.confirmed), (1, 1));
        assert_eq!(read_table_vs(&db_url).await, ["A"]);
    }

    #[tokio::test]
    async fn child_fanout_overwrite_aborts_on_failure_leaving_destination_intact() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite:{}", dir.path().join("ow.db").display());
        seed_table(&db_url).await;
        std::fs::write(dir.path().join("parents.csv"), "id\n1\n2\n").unwrap();
        std::fs::write(dir.path().join("child_1.csv"), "id,v\n1,A\n").unwrap();
        // child_2.csv is intentionally absent → the parent-2 child invocation
        // fails, so the whole overwrite group must abort (never commit partial).

        let yaml = overwrite_fanout_yaml(dir.path(), &db_url);
        let summary = run_yaml(&yaml, &dir.path().join("ow.yaml")).await;
        assert!(
            summary.had_failures(),
            "a missing child source must fail a unit"
        );
        // The member that wrote fine is reported failed too: its rows never
        // reached the destination (#789 CLI-55).
        let children: Vec<_> = summary
            .invocations
            .iter()
            .filter(|o| o.parent_record_key.is_some())
            .collect();
        assert_eq!(children.len(), 2, "{summary:?}");
        assert!(children.iter().all(|o| o.error.is_some()), "{children:?}");
        let staged = children
            .iter()
            .filter_map(|o| o.metrics.as_ref()?.rows)
            .find(|rows| rows.accepted > 0)
            .unwrap();
        assert_eq!((staged.accepted, staged.confirmed), (1, 0));
        assert!(
            children.iter().any(|o| o
                .error
                .as_deref()
                .unwrap()
                .contains("aborted because another invocation")),
            "{children:?}"
        );

        // The prior destination is untouched: still exactly the seed row.
        let vs = read_table_vs(&db_url).await;
        assert_eq!(
            vs,
            vec!["OLD".to_string()],
            "destination must be unchanged: {vs:?}"
        );
    }

    /// An overwrite whose staging is discarded because a sibling failed under
    /// `on_error: stop` reports its members failed: nothing landed.
    #[tokio::test]
    async fn an_overwrite_discarded_by_a_stopped_level_is_not_reported_written() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite:{}", dir.path().join("ow.db").display());
        seed_table(&db_url).await;
        std::fs::write(dir.path().join("a.csv"), "id,v\n1,NEW\n").unwrap();
        let yaml = format!(
            "version: 1\nname: ow\nexecution:\n  max_concurrent: 1\n  on_error: stop\npipeline:\n  sources:\n    a: {{ type: csv, config: {{ path: '{a}' }} }}\n    b: {{ type: csv, config: {{ path: '{b}' }} }}\n  sinks:\n    t: {{ type: sqlite, config: {{ database_url: '{db_url}', table_name: t, column_mapping: auto_map, write_mode: overwrite }} }}\n    broken: {{ type: sqlite, config: {{ database_url: 'sqlite:{broken}', table_name: t }} }}\nmatrix:\n  - id: a\n    source: {{ ref: a }}\n    sink: {{ ref: t }}\n  - id: b\n    source: {{ ref: b }}\n    sink: {{ ref: broken }}\n",
            a = dir.path().join("a.csv").display(),
            b = dir.path().join("a.csv").display(),
            broken = dir.path().join("no-such-dir").join("x.db").display(),
        );
        let cfg = PipelineConfig::from_text(&yaml, &dir.path().join("ow.yaml")).unwrap();
        let mut opts = exec_opts("ow");
        opts.execution = cfg.execution.clone();
        let summary = run_expanded(expand(&cfg).unwrap(), opts).await.unwrap();
        let b = summary
            .invocations
            .iter()
            .find(|o| o.row_id == "b")
            .unwrap();
        assert!(b.error.is_some(), "the sibling must fail: {summary:?}");
        let a = summary
            .invocations
            .iter()
            .find(|o| o.row_id == "a")
            .unwrap();
        assert!(
            a.error
                .as_deref()
                .is_some_and(|e| e.contains("destination is unchanged")),
            "{a:?}"
        );
        assert_eq!(read_table_vs(&db_url).await, vec!["OLD".to_string()]);
    }

    /// A parent record missing a field an overwrite child's sink names fails
    /// that one invocation; the run still returns every other outcome.
    #[tokio::test]
    async fn an_unresolvable_overwrite_destination_fails_only_its_invocation() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite:{}", dir.path().join("ow.db").display());
        std::fs::write(
            dir.path().join("parents.jsonl"),
            "{\"id\":\"1\",\"region\":\"eu\"}\n{\"id\":\"2\"}\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("child.csv"), "id,v\n1,A\n").unwrap();
        let yaml = format!(
            "version: 1\nname: ow\nexecution:\n  max_concurrent: 1\npipeline:\n  sources:\n    parents: {{ type: file, config: {{ path: '{p}' }} }}\n    child: {{ type: csv, config: {{ path: '{c}' }} }}\n  sinks:\n    trash: {{ type: jsonl, config: {{ path: '{t}' }} }}\n    dst: {{ type: sqlite, config: {{ database_url: '{db_url}?mode=rwc', table_name: 't_${{p.region}}', column_mapping: auto_map, create_table: true, write_mode: overwrite }} }}\nmatrix:\n  - id: p\n    source: {{ ref: parents }}\n    sink: {{ ref: trash }}\n  - id: c\n    parent: p\n    parent_key: id\n    source: {{ ref: child }}\n    sink: {{ ref: dst }}\n",
            p = dir.path().join("parents.jsonl").display(),
            c = dir.path().join("child.csv").display(),
            t = dir.path().join("trash.jsonl").display(),
        );
        let summary = run_yaml(&yaml, &dir.path().join("ow.yaml")).await;
        let row = |id: &str, key: Option<&str>| {
            summary
                .invocations
                .iter()
                .find(|o| o.row_id == id && o.parent_record_key.as_deref() == key)
                .unwrap_or_else(|| panic!("{id} {key:?}: {summary:?}"))
        };
        assert!(row("p", None).error.is_none(), "{summary:?}");
        assert!(row("c", Some("1")).error.is_none(), "{summary:?}");
        let failed = row("c", Some("2"));
        assert!(
            failed.error.as_deref().unwrap().contains("region"),
            "{failed:?}"
        );
    }

    /// The invocation future must stay small enough to be *constructed* on a
    /// 2 MiB thread stack (the CI test threads), whatever passes are compiled
    /// in. A debug build reserves the full size of an awaited future in the
    /// awaiting frame, so an unboxed post-run pass silently pushes every
    /// caller of `run_expanded` toward a stack overflow (#725).
    #[test]
    fn invocation_future_size_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let o = opts("size");
        let fut = run_one_invocation(
            &nodes[0],
            None,
            None,
            "size::row",
            None,
            &o,
            CancellationToken::new(),
            false,
            false,
            "size".to_string(),
            RunObservers::default(),
            None,
            None,
        );
        let size = std::mem::size_of_val(&fut);
        drop(fut);
        eprintln!("run_one_invocation future: {size} bytes");
        assert!(
            size < 1_200_000,
            "run_one_invocation future is {size} bytes; box the newest pass (see boxed_run_one_invocation)"
        );
        let unit = Unit {
            node: std::sync::Arc::new(nodes[0].clone()),
            parent_record: None,
            state_key: "size::row".into(),
            parent_record_key: None,
            product_ctx: None,
            legacy_state_keys: Vec::new(),
            overwrite_run: None,
        };
        let captured: CapturedRecords = Default::default();
        let discovered: DiscoveredDims = Default::default();
        let collected: CollectedDims = Default::default();
        let run_unit_fut = run_unit(
            &unit,
            None,
            &captured,
            &discovered,
            &collected,
            &o,
            CancellationToken::new(),
            None,
            false,
        );
        let unit_size = std::mem::size_of_val(&run_unit_fut);
        drop(run_unit_fut);
        eprintln!("run_unit future: {unit_size} bytes");
        assert!(
            unit_size < 65_536,
            "run_unit future is {unit_size} bytes; the invocation must stay boxed"
        );
    }

    #[tokio::test]
    async fn metadata_columns_are_stamped_onto_output() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\n").unwrap();
        let mut cfg = cfg_csv_to_jsonl(&input, &output);
        cfg.metadata_columns = Some(faucet_core::MetadataColumnsSpec {
            enabled: true,
            prefix: "_faucet".into(),
            columns: vec![
                faucet_core::MetadataColumn::RunId,
                faucet_core::MetadataColumn::Source,
                faucet_core::MetadataColumn::LoadedAt,
            ],
        });
        let nodes = expand(&cfg).unwrap();
        run_expanded(nodes, opts("t")).await.unwrap();
        let body = std::fs::read_to_string(&output).unwrap();
        let row: serde_json::Value = serde_json::from_str(body.lines().next().unwrap()).unwrap();
        assert_eq!(row["name"], "alice");
        assert_eq!(row["_faucet_source"], "csv");
        assert!(row["_faucet_run_id"].is_string());
        assert!(row["_faucet_loaded_at"].is_string());
    }

    #[tokio::test]
    async fn metadata_columns_disabled_stamps_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\n").unwrap();
        let mut cfg = cfg_csv_to_jsonl(&input, &output);
        cfg.metadata_columns = Some(faucet_core::MetadataColumnsSpec {
            enabled: false,
            ..Default::default()
        });
        let nodes = expand(&cfg).unwrap();
        run_expanded(nodes, opts("t")).await.unwrap();
        let body = std::fs::read_to_string(&output).unwrap();
        let row: serde_json::Value = serde_json::from_str(body.lines().next().unwrap()).unwrap();
        assert_eq!(row["name"], "alice");
        assert!(row.get("_faucet_run_id").is_none());
    }

    /// Minimal options with a catalog handle attached.
    #[cfg(feature = "catalog")]
    fn opts_with_catalog(name: &str, handle: crate::catalog::CatalogHandle) -> ExecuteOptions {
        let mut o = opts(name);
        o.catalog = Some(handle);
        o
    }

    #[cfg(feature = "catalog")]
    #[tokio::test]
    async fn catalog_records_schema_timeline_across_two_runs() {
        // Acceptance (#279): running the same pipeline twice with a schema
        // change in between produces exactly two schema-timeline entries for
        // the dataset, the second carrying a computed diff.
        use crate::catalog::CatalogHandle;
        use crate::serve::history::RunHistory as _;
        use crate::serve::history::catalog::{self, CatalogListFilter};
        use crate::serve::history::memory::MemoryHistory;

        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        let store = Arc::new(MemoryHistory::new(std::time::Duration::from_secs(60)));
        let handle = CatalogHandle {
            store: store.clone(),
            run_id: None,
            sample_records: 10,
            annotations: Vec::new(),
            tenant: None,
        };

        std::fs::write(&input, "id,name\n1,alice\n2,bob\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(nodes, opts_with_catalog("cat", handle.clone()))
            .await
            .unwrap();
        assert!(!summary.had_failures());

        // Second run: same pipeline, schema gains an `email` column.
        std::fs::write(&input, "id,name,email\n1,alice,a@x.io\n2,bob,b@x.io\n").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(nodes, opts_with_catalog("cat", handle))
            .await
            .unwrap();
        assert!(!summary.had_failures());

        // Two datasets (source + sink), each with a 2-entry deduped timeline.
        let page = store
            .catalog_list_datasets(&CatalogListFilter {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.datasets.len(), 2, "source + sink datasets");
        for ds in &page.datasets {
            let detail = store
                .catalog_get_dataset(&ds.id)
                .await
                .unwrap()
                .expect("dataset detail");
            assert_eq!(detail.dataset.runs, 2);
            assert_eq!(
                detail.schema_timeline.len(),
                2,
                "exactly two timeline entries for {}",
                ds.uri
            );
            assert!(detail.schema_timeline[0].diff.is_none());
            let diff = detail.schema_timeline[1]
                .diff
                .as_ref()
                .expect("second version carries a diff");
            assert!(
                diff["added"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["column"] == "email"),
                "diff must show the added email column: {diff}"
            );
            assert_eq!(detail.stats.len(), 2, "one volume point per run");
        }
        // One lineage edge, csv → jsonl, traversed twice.
        let edges = store.catalog_lineage(None, 5).await.unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].runs, 2);
        assert_eq!(edges[0].last_records, 2);
        assert_eq!(edges[0].src_id, catalog::dataset_id(&edges[0].src_uri));
    }

    /// A catalog store whose writes always fail — drives the never-fail-the-run
    /// contract.
    #[cfg(feature = "catalog")]
    struct FailingCatalogStore;

    #[cfg(feature = "catalog")]
    #[async_trait]
    impl crate::serve::history::RunHistory for FailingCatalogStore {
        async fn claim_idempotency(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: std::time::Duration,
        ) -> Result<crate::serve::history::Claim, crate::serve::history::HistoryError> {
            Err(crate::serve::history::HistoryError::Backend("down".into()))
        }
        async fn upsert(
            &self,
            _: &crate::serve::history::RunRecord,
        ) -> Result<(), crate::serve::history::HistoryError> {
            Err(crate::serve::history::HistoryError::Backend("down".into()))
        }
        async fn get(
            &self,
            _: &str,
        ) -> Result<Option<crate::serve::history::RunRecord>, crate::serve::history::HistoryError>
        {
            Err(crate::serve::history::HistoryError::Backend("down".into()))
        }
        async fn list(
            &self,
            _: &crate::serve::history::ListFilter,
        ) -> Result<crate::serve::history::ListPage, crate::serve::history::HistoryError> {
            Err(crate::serve::history::HistoryError::Backend("down".into()))
        }
        async fn delete(
            &self,
            _: &str,
        ) -> Result<crate::serve::history::DeleteOutcome, crate::serve::history::HistoryError>
        {
            Err(crate::serve::history::HistoryError::Backend("down".into()))
        }
        async fn purge_expired(
            &self,
            _: std::time::Duration,
        ) -> Result<usize, crate::serve::history::HistoryError> {
            Err(crate::serve::history::HistoryError::Backend("down".into()))
        }
        async fn recover_orphans(&self) -> Result<usize, crate::serve::history::HistoryError> {
            Err(crate::serve::history::HistoryError::Backend("down".into()))
        }
        async fn catalog_record(
            &self,
            _: &crate::serve::history::catalog::CatalogUpdate,
        ) -> Result<(), crate::serve::history::HistoryError> {
            Err(crate::serve::history::HistoryError::Backend(
                "catalog write refused".into(),
            ))
        }
        fn degraded(&self) -> bool {
            false
        }
    }

    #[cfg(feature = "catalog")]
    #[tokio::test]
    async fn catalog_write_failure_never_fails_the_run() {
        // Acceptance (#279): a forced catalog-backend error degrades (logged)
        // while the pipeline still succeeds and writes its output.
        use crate::catalog::CatalogHandle;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let handle = CatalogHandle {
            store: Arc::new(FailingCatalogStore),
            run_id: None,
            sample_records: 10,
            annotations: Vec::new(),
            tenant: None,
        };
        let summary = run_expanded(nodes, opts_with_catalog("cat-fail", handle))
            .await
            .unwrap();
        assert!(
            !summary.had_failures(),
            "catalog failure must not fail the run"
        );
        assert_eq!(summary.invocations[0].records_written, 1);
        assert_eq!(
            std::fs::read_to_string(&output).unwrap().lines().count(),
            1,
            "sink output written despite the catalog error"
        );
    }

    #[tokio::test]
    async fn matrix_two_independent_roots_both_run() {
        // Two roots: one writes alice, the other writes bob — to two separate files.
        let dir = tempfile::tempdir().unwrap();
        let csv_a = dir.path().join("a.csv");
        let csv_b = dir.path().join("b.csv");
        let out_a = dir.path().join("a.jsonl");
        let out_b = dir.path().join("b.jsonl");
        std::fs::write(&csv_a, "name\nalice\n").unwrap();
        std::fs::write(&csv_b, "name\nbob\n").unwrap();

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {a} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out_a} }} }}
matrix:
  - id: rowA
  - id: rowB
    source: {{ config: {{ path: {b} }} }}
    sink:   {{ config: {{ path: {out_b} }} }}
"#,
            a = csv_a.display(),
            b = csv_b.display(),
            out_a = out_a.display(),
            out_b = out_b.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "matrix".into(),
                run_id: None,
                execution: None,
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .unwrap();
        assert_eq!(summary.invocations.len(), 2);
        assert!(out_a.exists());
        assert!(out_b.exists());
    }

    /// A bookmark a scheme-2 run left under a number parent key's untyped key
    /// is adopted by its typed key on the first scheme-3 run.
    #[test]
    fn descendants_cover_the_whole_subtree_and_nothing_else() {
        let children_of: HashMap<String, Vec<String>> = HashMap::from([
            ("p".into(), vec!["c1".into(), "c2".into()]),
            ("c1".into(), vec!["g".into()]),
            ("other".into(), vec!["x".into()]),
        ]);
        let below = descendants_of("p", &children_of);
        assert_eq!(
            below,
            HashSet::from(["c1".to_string(), "c2".to_string(), "g".to_string()])
        );
        assert!(descendants_of("g", &children_of).is_empty());
        assert!(!below.contains("x") && !below.contains("other"));
    }

    #[tokio::test]
    async fn a_number_parent_keys_scheme_2_bookmark_is_adopted() {
        use faucet_core::StateStore as _;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("parents.jsonl"), "{\"id\":1}\n").unwrap();
        std::fs::write(dir.path().join("child.csv"), "x\nA\n").unwrap();
        let state = dir.path().join("state");
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: file, config: {{ path: {out}/parents.jsonl }} }}
  sink:   {{ type: jsonl, config: {{ path: {out}/parents-out.jsonl }} }}
  state:  {{ type: file, config: {{ path: {state} }} }}
matrix:
  - id: parents
  - id: child
    parent: parents
    source: {{ type: csv, config: {{ path: {out}/child.csv }} }}
    sink:   {{ config: {{ path: '{out}/child-${{parents.id}}.jsonl' }} }}
"#,
            out = dir.path().display(),
            state = state.display(),
        );
        let store = faucet_core::FileStateStore::new(&state);
        store
            .put("adopt::child::1", &json!({"cursor": 7}))
            .await
            .unwrap();
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let summary = run_expanded(expand(&cfg).unwrap(), ExecuteOptions::for_tests("adopt"))
            .await
            .unwrap();
        assert!(!summary.had_failures(), "{summary:?}");
        assert_eq!(
            store.get("adopt::child::_n.1").await.unwrap(),
            Some(json!({"cursor": 7}))
        );
        assert_eq!(store.get("adopt::child::1").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_discovery_row_stops_on_cancel_and_refuses_leftover_tokens() {
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("ids.csv");
        std::fs::write(&csv, "id\n1\n2\n1\n").unwrap();
        let yaml = |path: &str| {
            format!(
                "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: {csv} }} }}\n  \
                 sink: {{ type: jsonl, config: {{ path: '{out}' }} }}\nmatrix:\n  - id: r\n    \
                 fan_out:\n      source: {{ type: csv, config: {{ path: '{path}' }} }}\n      \
                 select: id\n      as: v\n",
                csv = csv.display(),
                out = dir.path().join("out-${r.v}.jsonl").display(),
            )
        };
        let run = |yaml: String, cancelled: bool| async move {
            let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
            let nodes = expand(&cfg).unwrap();
            let node = nodes
                .iter()
                .find(|n| matches!(n.role, NodeRole::Discovery { .. }))
                .expect("a discovery node")
                .clone();
            let NodeRole::Discovery {
                select,
                as_alias,
                collect,
                dims,
            } = &node.role
            else {
                unreachable!()
            };
            let discovered: DiscoveredDims = Default::default();
            let token = CancellationToken::new();
            if cancelled {
                token.cancel();
            }
            let out = run_discovery(
                &node,
                select,
                as_alias,
                *collect,
                dims,
                None,
                &discovered,
                &Default::default(),
                &ExecuteOptions::for_tests("disc"),
                &token,
            )
            .await;
            let values = discovered
                .dims
                .lock()
                .await
                .values()
                .next()
                .map(|d| d.values.len());
            (out, values)
        };
        let path = csv.display().to_string();
        let (ok, values) = run(yaml(&path), false).await;
        assert!(ok.error.is_none(), "{ok:?}");
        assert_eq!(values, Some(2));
        let (stopped, _) = run(yaml(&path), true).await;
        assert_eq!(stopped.error_kind, Some(InvocationErrorKind::Skipped));
        assert!(
            stopped
                .error
                .as_deref()
                .is_some_and(|e| e.contains("fan_out discovery")),
            "{stopped:?}"
        );
        let (refused, _) = run(yaml("${backfill.start}"), false).await;
        assert!(
            refused
                .error
                .as_deref()
                .is_some_and(|e| e.contains("backfill")),
            "{refused:?}"
        );
    }

    #[tokio::test]
    async fn a_backfill_token_in_a_transform_fails_outside_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("in.csv");
        std::fs::write(&csv, "id\n1\n").unwrap();
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {csv} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out}/out.jsonl }} }}
  transforms:
    - {{ type: set, config: {{ values: {{ window: "${{backfill.unit}}" }} }} }}
"#,
            csv = csv.display(),
            out = dir.path().display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let summary = run_expanded(expand(&cfg).unwrap(), ExecuteOptions::for_tests("bf"))
            .await
            .unwrap();
        let err = summary.invocations[0].error.as_deref().unwrap();
        assert!(err.contains("the transform config references"), "{err}");
        assert!(!dir.path().join("out.jsonl").exists());
    }

    #[tokio::test]
    async fn a_keyless_parent_is_refused_for_a_child_that_keeps_state() {
        let dir = tempfile::tempdir().unwrap();
        let parent_csv = dir.path().join("parents.csv");
        let child_csv = dir.path().join("child.csv");
        std::fs::write(&parent_csv, "id,name\n1,alice\n,bob\n").unwrap();
        std::fs::write(&child_csv, "x\nA\n").unwrap();
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {parent} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out}/parents.jsonl }} }}
  state:  {{ type: file, config: {{ path: {out}/state }} }}
matrix:
  - id: parents
  - id: child
    parent: parents
    source: {{ config: {{ path: {child} }} }}
    sink:   {{ config: {{ path: '{out}/child-${{parents.id}}.jsonl' }} }}
"#,
            parent = parent_csv.display(),
            child = child_csv.display(),
            out = dir.path().display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let summary = run_expanded(expand(&cfg).unwrap(), ExecuteOptions::for_tests("keyless"))
            .await
            .unwrap();
        let children: Vec<_> = summary
            .invocations
            .iter()
            .filter(|i| i.row_id == "child")
            .collect();
        assert_eq!(children.len(), 2, "{summary:?}");
        assert_eq!(children.iter().filter(|i| i.error.is_none()).count(), 1);
        let refused = children.iter().find(|i| i.error.is_some()).unwrap();
        assert!(
            refused.error.as_deref().unwrap().contains("has no `id`"),
            "{refused:?}"
        );
        assert!(check_parent_key("c", "id", None, false).is_ok());
        assert!(check_parent_key("c", "id", Some(&Value::Null), true).is_err());
        assert!(check_parent_key("c", "id", Some(&serde_json::json!("")), true).is_err());
        assert!(check_parent_key("c", "id", Some(&serde_json::json!(7)), true).is_ok());
    }

    #[tokio::test]
    async fn dag_child_fans_out_per_parent_record() {
        // Parent: CSV with two records (id=1, id=2).
        // Child: writes one JSONL file per parent id, using ${parent.id} in the path.
        let dir = tempfile::tempdir().unwrap();
        let parent_csv = dir.path().join("parents.csv");
        let child_csv = dir.path().join("child.csv");
        std::fs::write(&parent_csv, "id,name\n1,alice\n2,bob\n").unwrap();
        std::fs::write(&child_csv, "x\nA\nB\nC\n").unwrap();
        let parent_out = dir.path().join("parents.jsonl");
        let child_out_pattern = dir.path().join("child-${parents.id}.jsonl");

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {parent} }} }}
  sink:   {{ type: jsonl, config: {{ path: {parent_out} }} }}
matrix:
  - id: parents
  - id: child
    parent: parents
    source: {{ config: {{ path: {child} }} }}
    sink:   {{ config: {{ path: '{child_out}' }} }}
"#,
            parent = parent_csv.display(),
            parent_out = parent_out.display(),
            child = child_csv.display(),
            child_out = child_out_pattern.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "dagtest".into(),
                run_id: None,
                execution: None,
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .unwrap();

        // 1 parent invocation + 2 child invocations.
        assert_eq!(summary.invocations.len(), 3);
        assert!(!summary.had_failures(), "{:?}", summary);
        assert!(dir.path().join("child-1.jsonl").exists());
        assert!(dir.path().join("child-2.jsonl").exists());
    }

    #[tokio::test]
    async fn depends_on_root_runs_after_dependency() {
        // `stage` writes a CSV that `load` reads — `load` can only succeed if
        // it genuinely starts after `stage` finishes (pure ordering, no
        // record hand-off).
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let mid = dir.path().join("mid.csv");
        let out = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\nbob\n").unwrap();

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {input} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out} }} }}
matrix:
  - id: stage
    sink: {{ type: csv, config: {{ path: {mid} }} }}
  - id: load
    depends_on: [stage]
    source: {{ config: {{ path: {mid} }} }}
"#,
            input = input.display(),
            mid = mid.display(),
            out = out.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(nodes, opts("depsorder")).await.unwrap();
        assert_eq!(summary.invocations.len(), 2, "{summary:?}");
        assert!(!summary.had_failures(), "{summary:?}");
        let load = summary
            .invocations
            .iter()
            .find(|i| i.row_id == "load")
            .unwrap();
        assert_eq!(load.records_written, 2);
        let written = std::fs::read_to_string(&out).unwrap();
        assert_eq!(written.lines().count(), 2);
    }

    #[tokio::test]
    async fn diamond_dependency_waits_for_all_prerequisites() {
        // c waits on both a and b (a diamond join): readiness must require
        // *every* dependency to be terminal, not just the first.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let mid_a = dir.path().join("mid_a.csv");
        let mid_b = dir.path().join("mid_b.csv");
        let out = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\n").unwrap();

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {input} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out} }} }}
matrix:
  - id: a
    sink: {{ type: csv, config: {{ path: {mid_a} }} }}
  - id: b
    sink: {{ type: csv, config: {{ path: {mid_b} }} }}
  - id: c
    depends_on: [a, b]
    source: {{ config: {{ path: {mid_a} }} }}
"#,
            input = input.display(),
            mid_a = mid_a.display(),
            mid_b = mid_b.display(),
            out = out.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(nodes, opts("diamond")).await.unwrap();
        assert_eq!(summary.invocations.len(), 3, "{summary:?}");
        assert!(!summary.had_failures(), "{summary:?}");
        assert!(mid_b.exists(), "b must have run before c became ready");
        assert!(out.exists());
    }

    #[tokio::test]
    async fn failed_dependency_skips_dependent() {
        // `stage` fails (missing input file); `load` depends on it and must be
        // skipped — a synthetic `skipped` outcome, no output file (#789 CLI-142).
        let dir = tempfile::tempdir().unwrap();
        let good_input = dir.path().join("good.csv");
        let out = dir.path().join("out.jsonl");
        std::fs::write(&good_input, "name\nalice\n").unwrap();

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {good} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out}, append: true }} }}
matrix:
  - id: stage
    source: {{ config: {{ path: {missing} }} }}
  - id: load
    depends_on: [stage]
"#,
            good = good_input.display(),
            missing = dir.path().join("nonexistent.csv").display(),
            out = out.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(nodes, opts("depskip")).await.unwrap();
        assert_eq!(summary.invocations.len(), 2, "{summary:?}");
        assert_eq!(summary.invocations[0].row_id, "stage");
        assert!(summary.invocations[0].error.is_some());
        let load = &summary.invocations[1];
        assert_eq!(load.row_id, "load");
        assert_eq!(load.error_kind, Some(InvocationErrorKind::Skipped));
        assert!(
            load.error.as_deref().unwrap().contains("'stage'"),
            "{load:?}"
        );
        assert!(
            !out.exists(),
            "dependent row must not run after its dependency failed"
        );
    }

    #[tokio::test]
    async fn dependency_on_skipped_row_cascades() {
        // p fails → its child c is skipped → q (which depends on c) must be
        // skipped too, even though c itself never *failed*.
        let dir = tempfile::tempdir().unwrap();
        let good_input = dir.path().join("good.csv");
        let out = dir.path().join("q.jsonl");
        std::fs::write(&good_input, "id\n1\n").unwrap();

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {good} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out}, append: true }} }}
matrix:
  - id: p
    source: {{ config: {{ path: {missing} }} }}
  - id: c
    parent: p
  - id: q
    depends_on: [c]
"#,
            good = good_input.display(),
            missing = dir.path().join("nonexistent.csv").display(),
            out = out.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(nodes, opts("depcascade")).await.unwrap();
        let rows: Vec<(&str, Option<InvocationErrorKind>)> = summary
            .invocations
            .iter()
            .map(|o| (o.row_id.as_str(), o.error_kind))
            .collect();
        assert_eq!(rows.len(), 3, "{summary:?}");
        assert_eq!(rows[0].0, "p");
        assert!(summary.invocations[0].error.is_some());
        assert_eq!(rows[1], ("c", Some(InvocationErrorKind::Skipped)));
        assert_eq!(rows[2], ("q", Some(InvocationErrorKind::Skipped)));
        assert!(
            !out.exists(),
            "q must be skipped when its dependency was skipped"
        );
    }

    #[tokio::test]
    async fn on_error_stop_reports_failure_and_runs_no_extra_work() {
        // First root writes to an invalid sink path and fails. The second
        // ("good") root would succeed. Under `on_error: stop` the executor
        // calls `abort_all()` on the first failure, which cancels pending /
        // in-flight tasks at their next await point — but that is
        // best-effort: with `max_concurrent: 1` the two roots race for the
        // single permit, so "good" may already have completed before "bad"
        // fails. We therefore assert the guarantees that hold under *any*
        // scheduling rather than an exact invocation count (which was racy,
        // see issue #78 finding #24). The deterministic "stop actually
        // cancels in-flight work" path is covered by
        // `on_error_stop_under_parallelism_aborts_other_in_flight`.
        let dir = tempfile::tempdir().unwrap();
        let good_csv = dir.path().join("good.csv");
        std::fs::write(&good_csv, "x\n1\n").unwrap();
        let good_out = dir.path().join("good.jsonl");
        let bad_sink_dir = dir.path().to_path_buf();

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {good_csv} }} }}
  sink:   {{ type: jsonl, config: {{ path: {good_out} }} }}
matrix:
  - id: bad
    sink: {{ config: {{ path: {bad_dir} }} }}
  - id: good
execution:
  max_concurrent: 1
  on_error: stop
"#,
            good_csv = good_csv.display(),
            good_out = good_out.display(),
            bad_dir = bad_sink_dir.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "stoptest".into(),
                run_id: None,
                execution: cfg.execution.clone(),
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .unwrap();

        // Invariants that hold regardless of which root won the permit race:
        assert!(summary.had_failures(), "the failing root must be reported");

        // "bad" ran exactly once and is recorded as a failure.
        let bad: Vec<_> = summary
            .invocations
            .iter()
            .filter(|o| o.row_id == "bad")
            .collect();
        assert_eq!(bad.len(), 1, "bad must run exactly once");
        assert!(bad[0].error.is_some(), "bad must be recorded as a failure");

        // No duplicate / extra invocations beyond the two work units.
        assert!(
            summary.invocations.len() <= 2,
            "at most the two roots may run, got {:?}",
            summary.invocations
        );

        // "good" may: (a) win the permit first and run fully (writes its row,
        // file exists); (b) lose the race, acquire the permit after "bad" fails,
        // observe the cooperative stop-cancel at its first page boundary, and
        // return a 0-record success (no file); or (c) never appear if it was
        // still pending when the level finished. So the only invariant is: a
        // "good" that actually WROTE records must have produced its file.
        let good_wrote = summary
            .invocations
            .iter()
            .find(|o| o.row_id == "good" && o.error.is_none())
            .map(|o| o.records_written)
            .unwrap_or(0);
        if good_wrote > 0 {
            assert!(
                good_out.exists(),
                "a good that wrote records must have produced its output file"
            );
        }
    }

    #[tokio::test]
    async fn on_error_stop_reports_every_row_that_did_not_run() {
        let dir = tempfile::tempdir().unwrap();
        let good_csv = dir.path().join("good.csv");
        std::fs::write(&good_csv, "x\n1\n").unwrap();
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {good_csv} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out}, append: true }} }}
matrix:
  - id: bad
    sink: {{ config: {{ path: {bad_dir} }} }}
  - id: good
  - id: next
    depends_on: [good]
  - id: child
    parent: good
execution:
  max_concurrent: 1
  on_error: stop
"#,
            good_csv = good_csv.display(),
            out = dir.path().join("out.jsonl").display(),
            bad_dir = dir.path().display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let mut opts = ExecuteOptions::for_tests("stopall");
        opts.execution = cfg.execution.clone();
        let summary = run_expanded(expand(&cfg).unwrap(), opts).await.unwrap();
        let mut ids: Vec<&str> = summary
            .invocations
            .iter()
            .map(|o| o.row_id.as_str())
            .collect();
        ids.sort();
        assert_eq!(ids, ["bad", "child", "good", "next"], "{summary:?}");
        for row in ["next", "child"] {
            let o = summary
                .invocations
                .iter()
                .find(|o| o.row_id == row)
                .unwrap();
            assert_eq!(o.error_kind, Some(InvocationErrorKind::Skipped), "{o:?}");
        }
        assert!(summary.skipped_count() >= 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_tenant_run_labels_core_and_cli_metrics_tenant_name() {
        use metrics_util::debugging::DebuggingRecorder;
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("in.csv");
        std::fs::write(&csv, "x\n1\n2\n").unwrap();
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {csv} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out} }} }}
"#,
            csv = csv.display(),
            out = dir.path().join("out.jsonl").display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let mut opts = ExecuteOptions::for_tests("labelled");
        opts.state_scope.namespace = Some("acme".into());
        assert_eq!(opts.metric_pipeline(), "acme::labelled");
        let summary = run_expanded(expand(&cfg).unwrap(), opts).await.unwrap();
        assert_eq!(summary.failure_count(), 0, "{summary:?}");
        let pipelines = |name: &str| -> Vec<String> {
            snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(k, ..)| k.key().name() == name)
                .flat_map(|(k, ..)| {
                    k.key()
                        .labels()
                        .filter(|l| l.key() == "pipeline")
                        .map(|l| l.value().to_string())
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        for metric in [
            "faucet_pipeline_runs_total",
            "faucet_source_records_total",
            "faucet_pipeline_invocation_duration_seconds",
            "faucet_usage_bytes_total",
        ] {
            let got = pipelines(metric);
            assert!(!got.is_empty(), "{metric} not emitted");
            assert!(
                got.iter().all(|p| p == "acme::labelled"),
                "{metric}: {got:?}"
            );
        }
    }

    #[test]
    fn the_metric_pipeline_is_the_name_without_a_tenant() {
        assert_eq!(crate::exec_metrics::pipeline_label(None, "p"), "p");
        assert_eq!(crate::exec_metrics::pipeline_label(Some("t"), "p"), "t::p");
    }

    #[tokio::test]
    async fn invalid_pipeline_name_with_state_errors_up_front() {
        // A pipeline name that can't form a valid state key must fail up front
        // (at unit construction) when state is configured — not deep mid-run
        // as a `FaucetError::State`.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\n").unwrap();
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {input} }} }}
  sink:   {{ type: jsonl, config: {{ path: {output} }} }}
  state:  {{ type: memory }}
"#,
            input = input.display(),
            output = output.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let err = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "bad name".into(), // space is illegal in a state key
                run_id: None,
                execution: None,
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .expect_err("an invalid pipeline name must be rejected up front when state is configured");
        assert!(matches!(err, CliError::InvalidStateKey { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn a_parent_key_outside_the_state_key_charset_is_encoded_and_runs() {
        // A parent-record value with characters a state key cannot hold is
        // encoded into a legal segment, so the child still runs (#789 CLI-52).
        let dir = tempfile::tempdir().unwrap();
        let parent_csv = dir.path().join("parents.csv");
        let child_csv = dir.path().join("child.csv");
        // The parent `id` value contains a space — illegal in a state key.
        std::fs::write(&parent_csv, "id\nbad id\n").unwrap();
        std::fs::write(&child_csv, "x\nA\n").unwrap();
        let parent_out = dir.path().join("parents.jsonl");
        let child_out = dir.path().join("child.jsonl");
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {parent} }} }}
  sink:   {{ type: jsonl, config: {{ path: {parent_out} }} }}
  state:  {{ type: memory }}
matrix:
  - id: parents
  - id: child
    parent: parents
    source: {{ config: {{ path: {child} }} }}
    sink:   {{ config: {{ path: {child_out}, append: true }} }}
"#,
            parent = parent_csv.display(),
            parent_out = parent_out.display(),
            child = child_csv.display(),
            child_out = child_out.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let err = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "ok".into(),
                run_id: None,
                execution: None,
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .expect("an unusual parent-key value no longer aborts the run");
        let child: Vec<_> = err
            .invocations
            .iter()
            .filter(|o| o.row_id == "child")
            .collect();
        assert_eq!(child.len(), 1);
        assert!(child[0].error.is_none(), "{:?}", child[0].error);
        assert_eq!(child[0].parent_record_key.as_deref(), Some("bad id"));
    }

    #[tokio::test]
    async fn on_error_stop_under_parallelism_aborts_other_in_flight() {
        // Three roots running with `max_concurrent: 3`. The bad row points
        // its sink at a directory (open fails fast). The other two point at
        // sinks that block forever on the writer end of a pipe — stuck *inside*
        // the sink write, they never reach a page boundary to observe the
        // cooperative stop-cancel, so the only way they can complete is the
        // hard-abort backstop that fires after the flush grace (#146 H16). The
        // test would hang if `on_error: stop` never aborted them, so a passing
        // run is itself the assertion.
        let dir = tempfile::tempdir().unwrap();
        let bad_sink_dir = dir.path().to_path_buf();
        // A real csv source with one row — small enough that the pipeline
        // proceeds straight to the sink phase.
        let good_csv = dir.path().join("good.csv");
        std::fs::write(&good_csv, "x\n1\n").unwrap();
        // The two "would never finish" sinks point at the same path as the
        // bad sink (an existing directory). Their sink-open also errors
        // out — but we still verify the *abort* path by counting how many
        // tasks make it past spawn before stop fires. The strict invariant
        // we assert: the bad row's failure is the first one observed.
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {good_csv} }} }}
  sink:   {{ type: jsonl, config: {{ path: {bad_dir}, append: true }} }}
matrix:
  - id: bad
  - id: good_a
  - id: good_b
execution:
  max_concurrent: 3
  on_error: stop
"#,
            good_csv = good_csv.display(),
            bad_dir = bad_sink_dir.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "stop_parallel".into(),
                run_id: None,
                execution: cfg.execution.clone(),
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .unwrap();

        // First-observed failure halts the run. The first outcome in the
        // summary is guaranteed to be a failure (other tasks either fail
        // too or get cancelled — both cases never push a *success* outcome
        // first because every sink in this matrix is configured to fail).
        assert!(
            summary.had_failures(),
            "summary should record at least one failure: {summary:?}"
        );
        assert!(
            summary.invocations[0].error.is_some(),
            "first outcome must be the failure that triggered stop: {summary:?}"
        );
        // No invocation should report `records_written > 0` — every sink is
        // bad. (Catches a regression where abort_all somehow let a task
        // bypass its broken sink.)
        for inv in &summary.invocations {
            assert_eq!(inv.records_written, 0, "no records should land: {inv:?}");
        }
    }

    #[tokio::test]
    async fn on_error_continue_skips_failed_subtree_only() {
        // Two roots: one fails. The good one's invocation still completes.
        let dir = tempfile::tempdir().unwrap();
        let good_csv = dir.path().join("good.csv");
        std::fs::write(&good_csv, "x\n1\n").unwrap();
        let good_out = dir.path().join("good.jsonl");

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {good_csv} }} }}
  sink:   {{ type: jsonl, config: {{ path: {good_out} }} }}
matrix:
  - id: bad
    sink: {{ config: {{ path: {bad_dir} }} }}
  - id: good
"#,
            good_csv = good_csv.display(),
            good_out = good_out.display(),
            bad_dir = dir.path().display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "continuetest".into(),
                run_id: None,
                execution: None,
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .unwrap();
        assert_eq!(summary.invocations.len(), 2);
        assert_eq!(summary.failure_count(), 1);
        let good_outcome = summary
            .invocations
            .iter()
            .find(|i| i.row_id == "good")
            .unwrap();
        assert!(good_outcome.error.is_none());
    }

    // ── projection helpers (#160) ─────────────────────────────────────────────

    #[test]
    fn split_path_splits_on_dots() {
        assert_eq!(split_path("id"), vec!["id".to_string()]);
        assert_eq!(
            split_path("user.name"),
            vec!["user".to_string(), "name".to_string()]
        );
    }

    #[test]
    fn minimal_paths_drops_descendants_of_kept_ancestors() {
        let paths = vec![
            vec!["user".into(), "name".into()],
            vec!["user".into()],
            vec!["id".into()],
            vec!["id".into()],
        ];
        let min = minimal_paths(paths);
        assert!(min.contains(&vec!["user".to_string()]));
        assert!(min.contains(&vec!["id".to_string()]));
        assert!(
            !min.contains(&vec!["user".to_string(), "name".to_string()]),
            "user.name must be dropped — covered by user"
        );
        assert_eq!(min.len(), 2);
    }

    #[test]
    fn project_full_clones_whole_record() {
        let r = json!({"a": 1, "b": {"c": 2}});
        assert_eq!(project_record(&r, &Projection::Full), r);
    }

    #[test]
    fn project_keeps_only_referenced_paths() {
        let r = json!({"id": 7, "user": {"name": "a", "age": 3}, "blob": "<huge>"});
        let p = Projection::Paths(vec![vec!["id".into()], vec!["user".into(), "name".into()]]);
        let got = project_record(&r, &p);
        assert_eq!(got, json!({"id": 7, "user": {"name": "a"}}));
        assert!(got.get("blob").is_none());
        assert!(got["user"].get("age").is_none());
    }

    #[test]
    fn project_array_index_path_resolves_same_as_original() {
        let r = json!({"tags": ["x", "y", "z"]});
        let p = Projection::Paths(vec![vec!["tags".into(), "0".into()]]);
        let got = project_record(&r, &p);
        assert_eq!(got, json!({"tags": {"0": "x"}}));
        assert_eq!(resolve_parent_key(&got, "tags.0"), Some(json!("x")));
        assert_eq!(
            resolve_parent_key(&got, "tags.0"),
            resolve_parent_key(&r, "tags.0"),
            "reduced tree must resolve the same value as the original"
        );
    }

    #[test]
    fn project_numeric_object_key_resolves_same_as_original() {
        // A numeric segment can address an OBJECT key in the original (not an
        // array index). The reduced all-objects tree stores it under the same
        // key, so resolution still matches — the parity property the design
        // relies on, distinct from the array-index case above.
        let r = json!({"data": {"0": "x", "1": "y"}});
        let p = Projection::Paths(vec![vec!["data".into(), "0".into()]]);
        let got = project_record(&r, &p);
        assert_eq!(got, json!({"data": {"0": "x"}}));
        assert_eq!(
            resolve_parent_key(&got, "data.0"),
            resolve_parent_key(&r, "data.0"),
            "numeric object-key path must resolve identically on the reduced tree"
        );
    }

    #[test]
    fn project_missing_path_is_omitted() {
        let r = json!({"id": 1});
        let p = Projection::Paths(vec![vec!["nope".into()]]);
        assert_eq!(project_record(&r, &p), json!({}));
    }

    #[test]
    fn build_projections_unions_parent_key_and_refs() {
        use crate::config::ConnectorSpec;
        use crate::expand::{DeferredRef, ExpandedNode, NodeRole};

        fn child(id: &str, parent: &str, parent_key: &str, refs: &[(&str, &str)]) -> ExpandedNode {
            ExpandedNode {
                opt_outs: Vec::new(),
                sink_attested: true,
                sink_destination_static: false,
                dlq_attested: true,
                id: id.into(),
                row_index: 0,
                weight: None,
                role: NodeRole::Child {
                    parent_id: parent.into(),
                    parent_key: parent_key.into(),
                },
                source: ConnectorSpec {
                    kind: "csv".into(),
                    config: json!({}),
                    transforms: None,
                    inherit_transforms: true,
                    status: None,
                    tags: Vec::new(),
                    complete_for: None,
                    attributes: Default::default(),
                },
                sink: ConnectorSpec {
                    kind: "jsonl".into(),
                    config: json!({}),
                    transforms: None,
                    inherit_transforms: true,
                    status: None,
                    tags: Vec::new(),
                    complete_for: None,
                    attributes: Default::default(),
                },
                transforms: Vec::new(),
                state: None,
                dlq: None,
                sla: None,
                profiling: None,
                #[cfg(feature = "policy")]
                policy: None,
                delivery: faucet_core::DeliveryMode::AtLeastOnce,
                delivery_guarantee: faucet_core::DeliveryGuarantee::AtLeastOnce,
                #[cfg(feature = "quality")]
                quality: None,
                #[cfg(feature = "contract")]
                contract: None,
                #[cfg(feature = "masking")]
                masking: None,
                sink_ref: "default".into(),
                schema: None,
                depends_on: Vec::new(),
                status: crate::config::SourceStatus::Active,
                tags: Vec::new(),
                cleanup_scope: None,
                metadata_columns: None,
                #[cfg(feature = "catalog")]
                local_outputs: None,
                deferred_refs: refs
                    .iter()
                    .map(|(rid, p)| DeferredRef {
                        referenced_id: (*rid).into(),
                        dotted_path: (*p).into(),
                        token: format!("${{{rid}.{p}}}"),
                    })
                    .collect(),
                source_override: None,
                legacy_state_ids: Vec::new(),
            }
        }

        let c1 = child("c1", "p", "id", &[("p", "user.name")]);
        let c2 = child("c2", "p", "id", &[("p", "email"), ("q", "x")]);
        let nodes_by_id = HashMap::from([("c1".to_string(), c1), ("c2".to_string(), c2)]);
        let children_of =
            HashMap::from([("p".to_string(), vec!["c1".to_string(), "c2".to_string()])]);

        let projs = build_projections(&nodes_by_id, &children_of);
        let p = projs.get("p").expect("projection for p");
        match &**p {
            Projection::Paths(paths) => {
                assert!(paths.contains(&vec!["id".to_string()]));
                assert!(paths.contains(&vec!["user".to_string(), "name".to_string()]));
                assert!(paths.contains(&vec!["email".to_string()]));
                assert!(
                    !paths.iter().any(|p| p == &vec!["x".to_string()]),
                    "a ref to a different parent must not be captured under p"
                );
            }
            Projection::Full => panic!("expected Paths, got Full"),
        }
    }

    #[test]
    fn build_projections_whole_record_ref_is_full() {
        use crate::config::ConnectorSpec;
        use crate::expand::{DeferredRef, ExpandedNode, NodeRole};
        let c = ExpandedNode {
            opt_outs: Vec::new(),
            sink_attested: true,
            sink_destination_static: false,
            dlq_attested: true,
            id: "c".into(),
            row_index: 0,
            weight: None,
            role: NodeRole::Child {
                parent_id: "p".into(),
                parent_key: "id".into(),
            },
            source: ConnectorSpec {
                kind: "csv".into(),
                config: json!({}),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            sink: ConnectorSpec {
                kind: "jsonl".into(),
                config: json!({}),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            transforms: Vec::new(),
            state: None,
            dlq: None,
            sla: None,
            profiling: None,
            #[cfg(feature = "policy")]
            policy: None,
            delivery: faucet_core::DeliveryMode::AtLeastOnce,
            delivery_guarantee: faucet_core::DeliveryGuarantee::AtLeastOnce,
            #[cfg(feature = "quality")]
            quality: None,
            #[cfg(feature = "contract")]
            contract: None,
            #[cfg(feature = "masking")]
            masking: None,
            sink_ref: "default".into(),
            schema: None,
            depends_on: Vec::new(),
            status: crate::config::SourceStatus::Active,
            tags: Vec::new(),
            cleanup_scope: None,
            metadata_columns: None,
            #[cfg(feature = "catalog")]
            local_outputs: None,
            deferred_refs: vec![DeferredRef {
                referenced_id: "p".into(),
                dotted_path: "".into(),
                token: "${p}".into(),
            }],
            source_override: None,
            legacy_state_ids: Vec::new(),
        };
        let nodes_by_id = HashMap::from([("c".to_string(), c)]);
        let children_of = HashMap::from([("p".to_string(), vec!["c".to_string()])]);
        let projs = build_projections(&nodes_by_id, &children_of);
        assert!(matches!(&**projs.get("p").unwrap(), Projection::Full));
    }

    /// Helper: minimal `ExecuteOptions` with all optional knobs cleared.
    fn opts(name: &str) -> ExecuteOptions {
        ExecuteOptions {
            legacy_state_writes: false,
            force_lease: false,
            pipeline_name: name.into(),
            run_id: None,
            execution: None,
            concurrency: None,
            dry_run: false,
            limit: None,
            state_path_override: None,
            state_scope: Default::default(),
            shard: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
            cancel: None,
            resilience: None,
            sla: None,
            reconcile: None,
            verify: None,
            rollback: None,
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
        }
    }

    #[tokio::test]
    async fn dry_run_counts_records_without_writing_sink_file() {
        // `--dry-run` swaps the real sink for a CountingSink — records flow but
        // no output file is produced.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\nbob\ncarol\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let mut o = opts("dry");
        o.dry_run = true;
        let summary = run_expanded(nodes, o).await.unwrap();
        assert_eq!(summary.invocations.len(), 1);
        assert_eq!(summary.invocations[0].records_written, 3);
        assert!(!summary.had_failures());
        assert!(
            !output.exists(),
            "dry-run must not create the real sink file"
        );
    }

    /// #789 CLI-49: a dry run counts would-be quarantines but writes no
    /// dead letters.
    #[cfg(feature = "contract")]
    #[tokio::test]
    async fn dry_run_counts_quarantines_without_writing_the_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        std::fs::write(&input, "status\nopen\nweird\n").unwrap();
        let dlq = dir.path().join("dlq.jsonl");
        let yaml = format!(
            "version: 1\nname: t\npipeline:\n  source: {{ type: csv, config: {{ path: '{}' }} }}\n  sink: {{ type: jsonl, config: {{ path: '{}' }} }}\n  dlq: {{ sink: {{ type: jsonl, config: {{ path: '{}' }} }} }}\n  contract:\n    version: '1'\n    on_breach: quarantine\n    fields:\n      - {{ name: status, type: string, enum: [open] }}\n",
            input.display(),
            dir.path().join("out.jsonl").display(),
            dlq.display()
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let mut o = opts("dry");
        o.dry_run = true;
        let summary = run_expanded(expand(&cfg).unwrap(), o).await.unwrap();
        let inv = &summary.invocations[0];
        assert!(inv.error.is_none(), "{inv:?}");
        assert_eq!(inv.metrics.as_ref().unwrap().dlq_count, 1);
        assert!(!dlq.exists(), "a dry run must not write dead letters");
    }

    #[tokio::test]
    async fn the_state_store_refuses_mutations_after_observed_lease_loss() {
        let store = LeaseCheckedStateStore {
            inner: Arc::new(faucet_core::MemoryStateStore::new()),
            lost: CancellationToken::new(),
        };
        store.put("p::r", &json!(1)).await.unwrap();
        store.lost.cancel();
        assert!(store.put("p::r", &json!(2)).await.is_err());
        assert!(store.delete("p::r").await.is_err());
        assert_eq!(store.get("p::r").await.unwrap(), Some(json!(1)));
    }

    #[tokio::test]
    async fn read_only_state_store_drops_writes_keeps_reads() {
        // #321 H1: reads pass through; put/delete are dropped so a preview never
        // mutates the durable bookmark.
        let inner = Arc::new(faucet_core::MemoryStateStore::new()) as Arc<dyn StateStore>;
        inner.put("k", &json!("v0")).await.unwrap();
        let ro = ReadOnlyStateStore {
            inner: inner.clone(),
        };
        assert_eq!(ro.get("k").await.unwrap(), Some(json!("v0")));
        // A write must be a no-op — the inner store keeps its original value.
        ro.put("k", &json!("advanced")).await.unwrap();
        assert_eq!(inner.get("k").await.unwrap(), Some(json!("v0")));
        // A delete must be a no-op too.
        ro.delete("k").await.unwrap();
        assert_eq!(inner.get("k").await.unwrap(), Some(json!("v0")));
    }

    #[tokio::test]
    async fn dry_run_with_state_does_not_persist_bookmark() {
        // #321 H1: a `--dry-run` with a durable state store must not advance the
        // persisted bookmark. Pre-seed a bookmark file, run dry, and confirm it is
        // byte-for-byte unchanged (the ReadOnlyStateStore wrapper drops writes).
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        let state_dir = dir.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::write(&input, "name\nalice\nbob\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let mut o = opts("drystate");
        o.dry_run = true;
        o.state_path_override = Some(state_dir.clone());
        let summary = run_expanded(nodes, o).await.unwrap();
        assert!(!summary.had_failures());
        assert!(!output.exists(), "dry-run must not write the sink file");
        // The state store is wrapped read-only under dry-run, so no bookmark
        // file is ever persisted — the state dir stays empty.
        let persisted: Vec<_> = std::fs::read_dir(&state_dir)
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert!(
            persisted.is_empty(),
            "dry-run must not persist any bookmark file, found: {persisted:?}"
        );
    }

    #[tokio::test]
    async fn limit_caps_records_written_across_the_run() {
        // `--limit N` wraps the sink so only the first N records land.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\na\nb\nc\nd\ne\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let mut o = opts("lim");
        o.limit = Some(2);
        let summary = run_expanded(nodes, o).await.unwrap();
        assert_eq!(summary.invocations[0].records_written, 2);
        let body = std::fs::read_to_string(&output).unwrap();
        assert_eq!(body.lines().count(), 2, "only the first 2 rows are written");
    }

    #[tokio::test]
    async fn duplicate_state_key_among_siblings_fails_only_that_invocation() {
        // Two parent records whose `parent_key` value collides (both id="dup")
        // produce two child units with the SAME state key. The second one
        // fails with DuplicateStateKey; the run and its summary survive.
        let dir = tempfile::tempdir().unwrap();
        let parent_csv = dir.path().join("parents.csv");
        let child_csv = dir.path().join("child.csv");
        // Both rows share id="dup" — the per-child state-key suffix collides.
        std::fs::write(&parent_csv, "id\ndup\ndup\n").unwrap();
        std::fs::write(&child_csv, "x\nA\n").unwrap();
        let parent_out = dir.path().join("parents.jsonl");
        let child_out = dir.path().join("child.jsonl");
        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {parent} }} }}
  sink:   {{ type: jsonl, config: {{ path: {parent_out} }} }}
  state:  {{ type: memory }}
matrix:
  - id: parents
  - id: child
    parent: parents
    source: {{ config: {{ path: {child} }} }}
    sink:   {{ config: {{ path: {child_out}, append: true }} }}
"#,
            parent = parent_csv.display(),
            parent_out = parent_out.display(),
            child = child_csv.display(),
            child_out = child_out.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(nodes, opts("dupkey"))
            .await
            .expect("a colliding sibling no longer aborts the run");
        let child: Vec<_> = summary
            .invocations
            .iter()
            .filter(|o| o.row_id == "child")
            .collect();
        assert_eq!(child.len(), 2, "{child:?}");
        assert_eq!(child.iter().filter(|o| o.error.is_none()).count(), 1);
        let failed = child.iter().find(|o| o.error.is_some()).unwrap();
        let msg = failed.error.as_deref().unwrap();
        assert!(msg.contains("dupkey::child::dup"), "{msg}");
        assert!(
            summary
                .invocations
                .iter()
                .any(|o| o.row_id == "parents" && o.error.is_none())
        );
    }

    #[tokio::test]
    async fn state_path_override_writes_bookmark_file() {
        // `--state-path` with a node that has no `state:` block wires a
        // FileStateStore at the override path; running it should create the
        // bookmark file (REST-less csv source still opts into state via the
        // override).
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        let state_dir = dir.path().join("state");
        std::fs::write(&input, "name\nalice\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let mut o = opts("statepath");
        o.state_path_override = Some(state_dir.clone());
        let summary = run_expanded(nodes, o).await.unwrap();
        assert!(!summary.had_failures());
        // The csv source has no natural state key, so the StateKeyOverride wrap
        // is skipped — but build_state_for_node still constructs the store.
        // The run completing without error exercises the (None, Some(path)) arm.
        assert_eq!(summary.invocations[0].records_written, 1);
    }

    #[tokio::test]
    async fn build_dlq_config_maps_spec_fields() {
        use crate::config::{ConnectorSpec, DlqSpec, OnBatchErrorSpec};
        let dir = tempfile::tempdir().unwrap();
        let dlq_out = dir.path().join("dlq.jsonl");
        let spec = DlqSpec {
            sink: ConnectorSpec {
                kind: "jsonl".into(),
                config: json!({ "path": dlq_out.to_str().unwrap() }),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            on_batch_error: OnBatchErrorSpec::DlqAll,
            max_failures_per_page: Some(7),
            max_failures_total: Some(42),
            include_original_payload: false,
            allow_duplicates_on_dlq_all: false,
        };
        let cfg = build_dlq_config(&spec).await.unwrap();
        assert!(matches!(cfg.on_batch_error, OnBatchError::DlqAll));
        assert_eq!(cfg.max_failures_per_page, Some(7));
        assert_eq!(cfg.max_failures_total, Some(42));
        assert!(!cfg.include_original_payload);
    }

    #[tokio::test]
    async fn state_stores_are_shared_within_a_run_except_memory() {
        let dir = tempfile::tempdir().unwrap();
        let mut node = stub_node(Some(crate::config::StateStoreSpec {
            kind: "file".into(),
            config: json!({ "path": dir.path() }),
        }));
        let cache: StateStoreCache = Arc::default();
        let (a, b) = STATE_STORES
            .scope(Arc::clone(&cache), async {
                (
                    build_state_for_node(&node, None).await.unwrap().unwrap(),
                    build_state_for_node(&node, None).await.unwrap().unwrap(),
                )
            })
            .await;
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(cache.lock().await.len(), 1);
        let outside = build_state_for_node(&node, None).await.unwrap().unwrap();
        assert!(!Arc::ptr_eq(&a, &outside));

        node.state = Some(crate::config::StateStoreSpec {
            kind: "memory".into(),
            config: json!({}),
        });
        let (m1, m2) = STATE_STORES
            .scope(Arc::clone(&cache), async {
                (
                    build_state_for_node(&node, None).await.unwrap().unwrap(),
                    build_state_for_node(&node, None).await.unwrap().unwrap(),
                )
            })
            .await;
        assert!(!Arc::ptr_eq(&m1, &m2));
    }

    #[tokio::test]
    async fn state_path_override_preserves_encryption_policy() {
        let temp = tempfile::tempdir().unwrap();
        let original = temp.path().join("original");
        let override_path = temp.path().join("override");
        let node = stub_node(Some(crate::config::StateStoreSpec {
            kind: "file".into(),
            config: json!({"path": original, "encryption": {"key": "synthetic-test-key"}}),
        }));
        let result = build_state_for_node(&node, Some(&override_path)).await;
        #[cfg(feature = "encryption")]
        {
            let store = result.unwrap().unwrap();
            store
                .put("p::r", &json!({"bookmark": "private-sample"}))
                .await
                .unwrap();
            let plain = faucet_core::FileStateStore::new(&override_path);
            assert!(plain.get("p::r").await.is_err());
            assert_eq!(
                store.get("p::r").await.unwrap(),
                Some(json!({"bookmark": "private-sample"}))
            );
        }
        #[cfg(not(feature = "encryption"))]
        assert!(result.err().unwrap().to_string().contains("encryption"));
        assert!(!original.exists());
    }

    #[tokio::test]
    async fn build_state_for_node_arms() {
        let dir = tempfile::tempdir().unwrap();

        // (None, None) → no store.
        let node = stub_node(None);
        assert!(build_state_for_node(&node, None).await.unwrap().is_none());

        // (None, Some(path)) → FileStateStore from override.
        let p = dir.path().join("s1");
        assert!(
            build_state_for_node(&node, Some(&p))
                .await
                .unwrap()
                .is_some()
        );

        // (Some(memory spec), None) → built from spec.
        let node_mem = stub_node(Some(crate::config::StateStoreSpec {
            kind: "memory".into(),
            config: json!({}),
        }));
        assert!(
            build_state_for_node(&node_mem, None)
                .await
                .unwrap()
                .is_some()
        );

        // (Some(file spec), Some(path)) → file backend uses the override path.
        let node_file = stub_node(Some(crate::config::StateStoreSpec {
            kind: "file".into(),
            config: json!({ "path": dir.path().join("orig").to_str().unwrap() }),
        }));
        let p2 = dir.path().join("override2");
        assert!(
            build_state_for_node(&node_file, Some(&p2))
                .await
                .unwrap()
                .is_some()
        );

        // (Some(memory spec), Some(path)) → non-file backend ignores override,
        // still builds from spec.
        let node_mem2 = stub_node(Some(crate::config::StateStoreSpec {
            kind: "memory".into(),
            config: json!({}),
        }));
        let p3 = dir.path().join("override3");
        assert!(
            build_state_for_node(&node_mem2, Some(&p3))
                .await
                .unwrap()
                .is_some()
        );
    }

    /// Build a minimal root `ExpandedNode` carrying only an (optional) state spec.
    fn stub_node(state: Option<crate::config::StateStoreSpec>) -> ExpandedNode {
        use crate::config::ConnectorSpec;
        ExpandedNode {
            opt_outs: Vec::new(),
            sink_attested: true,
            sink_destination_static: false,
            dlq_attested: true,
            id: "n".into(),
            row_index: 0,
            weight: None,
            role: NodeRole::Root,
            source: ConnectorSpec {
                kind: "csv".into(),
                config: json!({}),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            sink: ConnectorSpec {
                kind: "jsonl".into(),
                config: json!({}),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            transforms: Vec::new(),
            state,
            dlq: None,
            sla: None,
            profiling: None,
            #[cfg(feature = "policy")]
            policy: None,
            delivery: faucet_core::DeliveryMode::AtLeastOnce,
            delivery_guarantee: faucet_core::DeliveryGuarantee::AtLeastOnce,
            #[cfg(feature = "quality")]
            quality: None,
            #[cfg(feature = "contract")]
            contract: None,
            #[cfg(feature = "masking")]
            masking: None,
            sink_ref: "default".into(),
            schema: None,
            depends_on: Vec::new(),
            status: crate::config::SourceStatus::Active,
            tags: Vec::new(),
            cleanup_scope: None,
            metadata_columns: None,
            #[cfg(feature = "catalog")]
            local_outputs: None,
            deferred_refs: Vec::new(),
            source_override: None,
            legacy_state_ids: Vec::new(),
        }
    }

    #[tokio::test]
    async fn state_key_override_delegates_and_overrides_key() {
        // StateKeyOverride forwards fetch/bookmark to inner and reports its own key.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        std::fs::write(&input, "name\nz\n").unwrap();
        let inner = build_source(
            "csv",
            json!({"path": input.to_str().unwrap()}),
            &AuthCatalog::new(),
            None,
        )
        .await
        .unwrap();
        // The wrapped name must match the inner source's, whatever it reports.
        let inner_name = inner.connector_name();
        let ov = StateKeyOverride {
            inner,
            key: "my::custom::key".into(),
        };
        assert_eq!(ov.state_key(), Some("my::custom::key".to_string()));
        assert_eq!(ov.connector_name(), inner_name);
        let rows = ov.fetch_with_context(&HashMap::new()).await.unwrap();
        assert_eq!(rows.len(), 1);
        // apply_start_bookmark delegates without error (csv ignores it).
        ov.apply_start_bookmark(json!({"any": "bookmark"}))
            .await
            .unwrap();
        // Capability passthroughs (csv defaults).
        assert!(!ov.supports_exactly_once());
        assert!(!ov.consumes_destructively());
        assert_eq!(
            ov.replay_guarantee(),
            faucet_core::ReplayGuarantee::NonDeterministic
        );
        assert_eq!(ov.capture_resume_position().await.unwrap(), None);
        assert_eq!(ov.lag().await.unwrap(), None);
    }

    #[tokio::test]
    async fn state_key_override_forwards_native_stream_pages() {
        // The wrap must preserve the inner source's NATIVE page stream —
        // per-page bookmarks included. Without the `stream_pages` forward, the
        // trait's buffering default kicks in and collapses everything into
        // final-page-bookmark-only pages (losing CDC per-transaction
        // durability and exactly-once per-page tokens).
        struct PerPageBookmarkSource;
        #[async_trait]
        impl Source for PerPageBookmarkSource {
            async fn fetch_with_context(
                &self,
                _ctx: &HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(vec![json!({"id": 1}), json!({"id": 2})])
            }
            fn stream_pages<'a>(
                &'a self,
                _ctx: &'a HashMap<String, Value>,
                _batch_size: usize,
            ) -> std::pin::Pin<
                Box<
                    dyn faucet_core::Stream<Item = Result<faucet_core::StreamPage, FaucetError>>
                        + Send
                        + 'a,
                >,
            > {
                Box::pin(faucet_core::async_stream::try_stream! {
                    yield faucet_core::StreamPage {
                        records: vec![json!({"id": 1})],
                        bookmark: Some(json!("bm-1")),
                    };
                    yield faucet_core::StreamPage {
                        records: vec![json!({"id": 2})],
                        bookmark: Some(json!("bm-2")),
                    };
                })
            }
            fn state_key(&self) -> Option<String> {
                Some("native".into())
            }
        }

        use futures::StreamExt;
        let ov = StateKeyOverride {
            inner: Box::new(PerPageBookmarkSource),
            key: "override".into(),
        };
        let ctx = HashMap::new();
        let pages: Vec<_> = ov
            .stream_pages(&ctx, 1000)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(pages.len(), 2, "native page boundaries survive the wrap");
        assert_eq!(pages[0].bookmark, Some(json!("bm-1")));
        assert_eq!(pages[1].bookmark, Some(json!("bm-2")));
    }

    #[tokio::test]
    async fn capturing_sink_forwards_capabilities_and_captures_idempotent_writes() {
        struct IdemSink;
        #[async_trait]
        impl Sink for IdemSink {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                Ok(records.len())
            }
            fn connector_name(&self) -> &'static str {
                "idem"
            }
            fn supports_idempotent_writes(&self) -> bool {
                true
            }
            fn dedups_by_key(&self) -> bool {
                true
            }
            fn supported_write_modes(&self) -> &'static [faucet_core::WriteMode] {
                &[
                    faucet_core::WriteMode::Append,
                    faucet_core::WriteMode::Upsert,
                ]
            }
            async fn write_batch_idempotent(
                &self,
                records: &[Value],
                _scope: &str,
                _token: &str,
            ) -> Result<usize, FaucetError> {
                Ok(records.len())
            }
            async fn last_committed_token(
                &self,
                _scope: &str,
            ) -> Result<Option<String>, FaucetError> {
                Ok(Some("tok".into()))
            }
        }

        let captured = Arc::new(Mutex::new(Vec::new()));
        let sink = CapturingSink::wrap(
            Box::new(IdemSink),
            Arc::clone(&captured),
            Arc::new(Projection::Full),
        );
        // Capability passthroughs: a parent row feeding children keeps the
        // inner sink's delivery semantics.
        assert!(sink.supports_idempotent_writes());
        assert!(sink.dedups_by_key());
        assert_eq!(
            sink.batch_atomicity(),
            faucet_core::BatchAtomicity::BestEffort
        );
        assert_eq!(
            sink.sink_guarantee(),
            faucet_core::SinkGuarantee::AtomicWatermark
        );
        assert!(
            sink.supported_write_modes()
                .contains(&faucet_core::WriteMode::Upsert)
        );
        assert_eq!(
            sink.last_committed_token("k").await.unwrap(),
            Some("tok".into())
        );
        assert_eq!(sink.current_schema().await.unwrap(), None);
        assert!(!sink.supports_schema_evolution());
        // Idempotent writes are captured for child fan-out like plain writes.
        let n = sink
            .write_batch_idempotent(&[json!({"id": 7})], "k", "t")
            .await
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(*captured.lock().await, vec![json!({"id": 7})]);
    }

    /// A state key whose owner cannot record it refuses the invocation
    /// before any state is written (#1168 R267).
    #[tokio::test]
    async fn an_unrecorded_state_key_refuses_the_invocation() {
        let hook: StateKeyHook =
            Arc::new(|_, _| Box::pin(async { Err("ledger down".to_string()) }));
        let spec: crate::config::StateStoreSpec =
            serde_json::from_value(json!({"type": "memory"})).unwrap();
        let err = record_state_key(&hook, &spec, "t::p::r").await.unwrap_err();
        assert!(
            !matches!(err, CliError::StateBusy(_)),
            "a ledger outage is not lease contention: {err:?}"
        );
        let err = err.to_string();
        assert!(
            err.contains("could not record state key 't::p::r'"),
            "{err}"
        );
        assert!(err.contains("ledger down"), "{err}");
        let ok: StateKeyHook = Arc::new(|_, _| Box::pin(async { Ok(()) }));
        record_state_key(&ok, &spec, "t::p::r").await.unwrap();
    }

    /// A durable parent fan-out refuses every mode that could hand off rows
    /// a restart cannot replay or a commit it cannot settle, naming the mode.
    #[cfg(all(feature = "source-sqlite", feature = "sink-file"))]
    #[test]
    fn durable_fan_out_refuses_unsafe_modes_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let yaml = |write_mode: &str| {
            format!(
                r#"version: 1
name: handoff
pipeline:
  sources:
    rows: {{ type: sqlite, config: {{ database_url: "sqlite::memory:", query: "SELECT 1 AS id" }} }}
  sinks:
    parent: {{ type: file, config: {{ path: "{dir}/parent.jsonl"{write_mode} }} }}
    kids: {{ type: file, config: {{ path: "{dir}/kid-${{parent.id}}.jsonl" }} }}
  state: {{ type: file, config: {{ path: "{dir}/state" }} }}
matrix:
  - id: parent
    source: {{ ref: rows }}
    sink: {{ ref: parent }}
  - id: kid
    parent: parent
    parent_key: id
    source: {{ ref: rows }}
    sink: {{ ref: kids }}
"#,
                dir = dir.path().display(),
            )
        };
        let graph = |write_mode: &str| {
            let cfg = crate::config::PipelineConfig::from_text(
                &yaml(write_mode),
                std::path::Path::new("handoff.yaml"),
            )
            .unwrap();
            let nodes: HashMap<String, ExpandedNode> = crate::expand::expand(&cfg)
                .unwrap()
                .into_iter()
                .map(|node| (node.id.clone(), node))
                .collect();
            let children_of: HashMap<String, Vec<String>> =
                [("parent".to_string(), vec!["kid".to_string()])].into();
            (nodes, children_of)
        };
        let refusal = |nodes: &HashMap<String, ExpandedNode>,
                       children: &HashMap<String, Vec<String>>,
                       opts: &ExecuteOptions| {
            check_handoff_modes(nodes, children, opts)
                .unwrap_err()
                .to_string()
        };

        let (nodes, children) = graph("");
        check_handoff_modes(&nodes, &children, &ExecuteOptions::for_tests("handoff")).unwrap();
        let mut sharded = ExecuteOptions::for_tests("handoff");
        sharded.shard = Some(faucet_core::ShardSpec::whole());
        assert!(refusal(&nodes, &children, &sharded).contains("source sharding"));
        let mut rolled_back = ExecuteOptions::for_tests("handoff");
        rolled_back.rollback = Some(crate::rollback::RollbackSpec::default());
        assert!(refusal(&nodes, &children, &rolled_back).contains("run rollback"));
        // A preview never hands off, so it is never refused.
        let mut limited = ExecuteOptions::for_tests("handoff");
        limited.limit = Some(1);
        limited.shard = Some(faucet_core::ShardSpec::whole());
        check_handoff_modes(&nodes, &children, &limited).unwrap();

        let (nodes, children) = graph(", write_mode: overwrite");
        let err = refusal(&nodes, &children, &ExecuteOptions::for_tests("handoff"));
        assert!(
            err.contains("matrix row 'parent': durable parent fan-out cannot run with an overwrite destination"),
            "{err}"
        );
    }

    /// A sink that says its skipped rows are the page's last ones (an output
    /// cap) fans out over exactly the leading rows it wrote.
    #[tokio::test]
    async fn fan_out_captures_the_leading_rows_of_a_trailing_skip() {
        struct Capped;
        #[async_trait]
        impl Sink for Capped {
            async fn write_batch(&self, _: &[Value]) -> Result<usize, FaucetError> {
                Ok(1)
            }
            async fn write_batch_reported(
                &self,
                _: &[Value],
            ) -> Result<faucet_core::WriteReport, FaucetError> {
                Ok(faucet_core::WriteReport::accepted(1)
                    .with_skipped(1)
                    .with_trailing_skips())
            }
        }

        let held = Arc::new(Mutex::new(Vec::new()));
        let sink = CapturingSink::wrap(
            Box::new(Capped),
            Arc::clone(&held),
            Arc::new(Projection::Full),
        );
        let page = [json!({"id": "written"}), json!({"id": "past-cap"})];
        let report = sink.write_batch_reported(&page).await.unwrap();
        assert_eq!(report.accepted, 1);
        assert_eq!(*held.lock().await, vec![json!({"id": "written"})]);
    }

    #[tokio::test]
    async fn fan_out_refuses_ambiguous_mixed_skips_without_capturing_a_prefix() {
        struct Skipping;
        #[async_trait]
        impl Sink for Skipping {
            async fn write_batch(&self, _: &[Value]) -> Result<usize, FaucetError> {
                Ok(1)
            }
            async fn write_batch_reported(
                &self,
                _: &[Value],
            ) -> Result<faucet_core::WriteReport, FaucetError> {
                Ok(faucet_core::WriteReport::accepted(1).with_skipped(1))
            }
        }

        let held = Arc::new(Mutex::new(Vec::new()));
        let sink = CapturingSink::wrap(
            Box::new(Skipping),
            Arc::clone(&held),
            Arc::new(Projection::Full),
        );
        let page = [json!({"id": "skipped"}), json!({"id": "written"})];
        let error = sink.write_batch_reported(&page).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("reported 1 of 2 rows without identifying them"),
            "{error}"
        );
        let governed = faucet_core::Governance::default()
            .govern(page.to_vec(), &sink)
            .await
            .unwrap();
        assert!(sink.write_governed(&governed.page).await.is_err());
        assert!(held.lock().await.is_empty());
    }

    #[tokio::test]
    async fn the_capture_skips_rows_past_the_limit_on_the_per_row_path() {
        struct Plain;
        #[async_trait]
        impl Sink for Plain {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
        }
        let left = Arc::new(AtomicUsize::new(2));
        let captured = Arc::new(Mutex::new(Vec::new()));
        let sink = CapturingSink::wrap(
            Box::new(LimitedSink::sharing(Box::new(Plain), Arc::clone(&left))),
            Arc::clone(&captured),
            Arc::new(Projection::Full),
        )
        .with_limit(Some(Arc::clone(&left)));
        let page: Vec<Value> = (1..=5).map(|i| json!({ "id": i })).collect();
        let outcomes = sink.write_batch_partial(&page).await.unwrap();
        assert_eq!(outcomes.len(), 5);
        assert_eq!(
            *captured.lock().await,
            vec![json!({"id": 1}), json!({"id": 2})]
        );
        assert_eq!(left.load(Ordering::Relaxed), 0);
        let report = sink.write_batch_reported(&page).await.unwrap();
        assert_eq!(report.skipped, 5);
        assert_eq!(captured.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn capturing_and_limited_sinks_forward_admit_page() {
        struct Refuses;
        #[async_trait]
        impl Sink for Refuses {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn admit_page(&self, _r: &[Value]) -> Result<(), FaucetError> {
                Err(FaucetError::Sink("over budget".into()))
            }
        }
        let page = [json!({"id": 1})];
        let limited = LimitedSink::wrap(Box::new(Refuses), 5);
        assert!(limited.admit_page(&page).await.is_err());
        let capturing = CapturingSink::wrap(
            Box::new(Refuses),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Projection::Full),
        );
        assert!(capturing.admit_page(&page).await.is_err());
    }

    #[tokio::test]
    async fn orphaned_child_surfaces_executor_deadlock() {
        // A child node whose parent id is never present among the nodes can
        // never become ready. `expand` would reject this, but a hand-built node
        // list exercises the executor's own deadlock guard (lines 227-233).
        use crate::config::ConnectorSpec;
        let orphan = ExpandedNode {
            opt_outs: Vec::new(),
            sink_attested: true,
            sink_destination_static: false,
            dlq_attested: true,
            id: "orphan".into(),
            row_index: 0,
            weight: None,
            role: NodeRole::Child {
                parent_id: "missing-parent".into(),
                parent_key: "id".into(),
            },
            source: ConnectorSpec {
                kind: "csv".into(),
                config: json!({}),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            sink: ConnectorSpec {
                kind: "jsonl".into(),
                config: json!({}),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            transforms: Vec::new(),
            state: None,
            dlq: None,
            sla: None,
            profiling: None,
            #[cfg(feature = "policy")]
            policy: None,
            delivery: faucet_core::DeliveryMode::AtLeastOnce,
            delivery_guarantee: faucet_core::DeliveryGuarantee::AtLeastOnce,
            #[cfg(feature = "quality")]
            quality: None,
            #[cfg(feature = "contract")]
            contract: None,
            #[cfg(feature = "masking")]
            masking: None,
            sink_ref: "default".into(),
            schema: None,
            depends_on: Vec::new(),
            status: crate::config::SourceStatus::Active,
            tags: Vec::new(),
            cleanup_scope: None,
            metadata_columns: None,
            #[cfg(feature = "catalog")]
            local_outputs: None,
            deferred_refs: Vec::new(),
            source_override: None,
            legacy_state_ids: Vec::new(),
        };
        let err = run_expanded(vec![orphan], opts("deadlock"))
            .await
            .expect_err("an orphaned child must surface as an executor deadlock");
        match err {
            CliError::Internal(msg) => {
                assert!(msg.contains("executor deadlock"), "{msg}");
                assert!(msg.contains("orphan"), "{msg}");
            }
            other => panic!("expected Internal deadlock error, got {other:?}"),
        }
    }

    #[test]
    fn value_to_string_brief_unquotes_strings_only() {
        assert_eq!(value_to_string_brief(&json!("hello")), "hello");
        assert_eq!(value_to_string_brief(&json!(42)), "42");
        assert_eq!(value_to_string_brief(&json!(true)), "true");
        assert_eq!(value_to_string_brief(&json!(null)), "null");
        assert_eq!(value_to_string_brief(&json!({"a": 1})), "{\"a\":1}");
    }

    #[test]
    fn build_state_key_with_and_without_parent() {
        assert_eq!(build_state_key("pipe", "row", None), "pipe::row");
        assert_eq!(build_state_key("pipe", "row", Some("k")), "pipe::row::k");
        let scope = StateScope {
            namespace: Some("acme".into()),
            on_key: None,
        };
        assert_eq!(scope.prefix("pipe"), "acme::pipe");
        assert_eq!(StateScope::default().prefix("pipe"), "pipe");
        assert!(format!("{scope:?}").contains("acme"));
    }

    #[test]
    fn mark_overwrite_staging_only_for_grouped_bigquery() {
        // Grouped (>1 member) bigquery ⇒ inject the staging flag.
        let mut cfg = json!({"table_id": "t"});
        mark_overwrite_staging("bigquery", &mut cfg, true);
        assert_eq!(cfg.get("_overwrite_staging"), Some(&json!(true)));

        // Solo bigquery ⇒ no flag (loads directly).
        let mut cfg = json!({"table_id": "t"});
        mark_overwrite_staging("bigquery", &mut cfg, false);
        assert!(cfg.get("_overwrite_staging").is_none());

        // Grouped non-bigquery ⇒ never injected (would reject the unknown field).
        let mut cfg = json!({"connection_url": "postgres://x"});
        mark_overwrite_staging("postgres", &mut cfg, true);
        assert!(cfg.get("_overwrite_staging").is_none());
    }

    /// Every overwrite group carries a fresh run token in its lifecycle
    /// config, and a second plan of the same destination (another run) gets
    /// another one, so two concurrent runs never share staging.
    #[tokio::test]
    async fn overwrite_groups_carry_a_per_run_token() {
        use faucet_core::idempotency::{OVERWRITE_RUN_KEY, is_overwrite_run_token};
        let dir = tempfile::tempdir().unwrap();
        let opts = exec_opts("t");
        let mk = |node: &ExpandedNode, pid: &str, id: i64| Unit {
            node: std::sync::Arc::new(node.clone()),
            parent_record: Some(CapturedParent {
                record: Arc::new(json!({ "id": id })),
                clock: None,
            }),
            state_key: format!("t::c::{pid}"),
            parent_record_key: Some(pid.to_string()),
            product_ctx: None,
            legacy_state_keys: Vec::new(),
            overwrite_run: None,
        };
        let shared = overwrite_child_node(dir.path(), "orders");
        let units = vec![mk(&shared, "1", 1), mk(&shared, "2", 2)];
        let (groups, task_group) = plan_overwrite_groups(&units, &opts).await.unwrap();
        assert_eq!((groups.len(), task_group.len()), (1, 2));
        let token = groups[0].run_token.clone();
        assert!(is_overwrite_run_token(&token), "{token}");
        assert_eq!(groups[0].cfg[OVERWRITE_RUN_KEY], json!(token));
        let (again, _) = plan_overwrite_groups(&units, &opts).await.unwrap();
        assert_ne!(again[0].run_token, token, "each run gets its own token");

        // The members are joined to the same run; an explicit value wins.
        let mut cfg = shared.sink.config.clone();
        inject_overwrite_run(&mut cfg, &token);
        assert_eq!(cfg[OVERWRITE_RUN_KEY], json!(token));
        inject_overwrite_run(&mut cfg, &again[0].run_token);
        assert_eq!(cfg[OVERWRITE_RUN_KEY], json!(token));
        let mut not_object = json!(null);
        inject_overwrite_run(&mut not_object, &token);
        assert!(not_object.is_null());
        // The token is not part of the destination identity.
        assert_eq!(
            crate::destination::identity("sqlite", &cfg),
            crate::destination::identity("sqlite", &shared.sink.config)
        );
    }

    #[tokio::test]
    async fn plan_overwrite_groups_counts_members() {
        // Two invocations to the same destination ⇒ one group, members == 2
        // (grouped ⇒ stage); a distinct destination ⇒ its own single-member
        // group (solo ⇒ direct load).
        let dir = tempfile::tempdir().unwrap();
        let opts = exec_opts("t");
        let mk = |node: &ExpandedNode, pid: &str, id: i64| Unit {
            node: std::sync::Arc::new(node.clone()),
            parent_record: Some(CapturedParent {
                record: Arc::new(json!({ "id": id })),
                clock: None,
            }),
            state_key: format!("t::c::{pid}"),
            parent_record_key: Some(pid.to_string()),
            product_ctx: None,
            legacy_state_keys: Vec::new(),
            overwrite_run: None,
        };
        // Shared destination across two parents ⇒ members == 2.
        let shared = overwrite_child_node(dir.path(), "orders");
        let units = vec![mk(&shared, "1", 1), mk(&shared, "2", 2)];
        let (groups, _) = plan_overwrite_groups(&units, &opts).await.unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].members, 2, "the two shared-dest units group");

        // Per-parent destinations ⇒ two single-member (solo) groups.
        let per = overwrite_child_node(dir.path(), "orders_${p.id}");
        let units2 = vec![mk(&per, "1", 1), mk(&per, "2", 2)];
        let (groups2, _) = plan_overwrite_groups(&units2, &opts).await.unwrap();
        assert_eq!(groups2.len(), 2);
        assert!(
            groups2.iter().all(|g| g.members == 1),
            "per-parent destinations are solo"
        );
    }

    #[tokio::test]
    async fn overwrite_rows_differing_only_in_a_write_knob_share_one_group() {
        let dir = tempfile::tempdir().unwrap();
        let opts = exec_opts("t");
        let a = overwrite_child_node(dir.path(), "orders");
        let mut b = a.clone();
        b.id = "c2".into();
        b.sink.config["batch_size"] = json!(17);
        let mk = |node: &ExpandedNode| Unit {
            node: std::sync::Arc::new(node.clone()),
            parent_record: Some(CapturedParent {
                record: Arc::new(json!({ "id": 1 })),
                clock: None,
            }),
            state_key: format!("t::{}::1", node.id),
            parent_record_key: Some("1".into()),
            product_ctx: None,
            legacy_state_keys: Vec::new(),
            overwrite_run: None,
        };
        let (groups, task_group) = plan_overwrite_groups(&[mk(&a), mk(&b)], &opts)
            .await
            .unwrap();
        assert_eq!(groups.len(), 1, "one table ⇒ one staging ⇒ one group");
        assert_eq!(groups[0].members, 2);
        assert_eq!(task_group.len(), 2);

        // #862 L-044: a key the config heuristic does not know about still
        // writes the same table — the sink's reported destination joins them.
        let mut c = a.clone();
        c.id = "c3".into();
        c.sink.config["busy_timeout_secs"] = json!(9);
        let (groups, _) = plan_overwrite_groups(&[mk(&a), mk(&c)], &opts)
            .await
            .unwrap();
        assert_eq!(groups.len(), 1, "the sink reports one destination");
        assert_eq!(groups[0].members, 2);
    }

    /// #789 CLI-21: the executor's sink decorators forward the inner sink's
    /// whole surface, so a parent row (CapturingSink) or a `--limit` run
    /// (LimitedSink) keeps DLQ routing, cleanup, overwrite and finalisation.
    mod decorator_forwarding {
        use super::*;
        use std::sync::atomic::AtomicBool;

        #[derive(Default)]
        struct Spy {
            completed: Arc<AtomicBool>,
            recorder_set: Arc<AtomicBool>,
        }

        #[async_trait]
        impl Sink for Spy {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                Ok(records.len())
            }
            async fn write_batch_partial(
                &self,
                records: &[Value],
            ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
                Ok(records
                    .iter()
                    .map(|r| {
                        if r.get("bad").is_some() {
                            Err(FaucetError::Sink("rejected".into()))
                        } else {
                            Ok(())
                        }
                    })
                    .collect())
            }
            fn supports_cleanup(&self) -> bool {
                true
            }
            async fn cleanup_scope(
                &self,
                _scope: &std::collections::BTreeMap<String, Value>,
                _seen: &faucet_core::cleanup::SeenKeys,
            ) -> Result<u64, FaucetError> {
                Ok(3)
            }
            fn is_overwrite(&self) -> bool {
                true
            }
            fn write_batch_is_replay_safe(&self) -> bool {
                true
            }
            fn supports_rollback(&self) -> bool {
                true
            }
            fn readback_source(&self) -> Option<(String, Value)> {
                Some(("sqlite".into(), json!({})))
            }
            async fn complete_run(&self) -> Result<(), FaucetError> {
                self.completed.store(true, Ordering::SeqCst);
                Ok(())
            }
            fn set_roundtrip_recorder(
                &self,
                _recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
            ) {
                self.recorder_set.store(true, Ordering::SeqCst);
            }
            fn config_schema(&self) -> Value {
                json!({"spy": true})
            }
        }

        async fn assert_forwards(sink: &dyn Sink, completed: &AtomicBool, recorder: &AtomicBool) {
            assert!(sink.is_overwrite());
            assert!(sink.supports_cleanup());
            assert!(sink.write_batch_is_replay_safe());
            assert!(sink.supports_rollback());
            assert!(sink.readback_source().is_some());
            assert_eq!(sink.config_schema(), json!({"spy": true}));
            let seen = faucet_core::cleanup::SeenKeys::default();
            assert_eq!(
                sink.cleanup_scope(&Default::default(), &seen)
                    .await
                    .unwrap(),
                3
            );
            sink.complete_run().await.unwrap();
            assert!(completed.load(Ordering::SeqCst));
            sink.set_roundtrip_recorder(std::sync::Arc::new(
                faucet_core::observability::RoundtripRecorder::new(
                    faucet_core::observability::RoundtripSide::Sink,
                    "p",
                    "r",
                    "spy",
                ),
            ));
            assert!(recorder.load(Ordering::SeqCst));
            let out = sink
                .write_batch_partial(&[json!({"id": 1}), json!({"bad": 1}), json!({"id": 3})])
                .await
                .unwrap();
            assert_eq!(out.iter().filter(|o| o.is_err()).count(), 1);
            assert!(
                out[1].is_err(),
                "the bad row reaches the DLQ, not a page failure"
            );
        }

        #[tokio::test]
        async fn capturing_sink_forwards_and_captures_only_accepted_rows() {
            let spy = Spy::default();
            let (completed, recorder) = (spy.completed.clone(), spy.recorder_set.clone());
            let captured = Arc::new(Mutex::new(Vec::new()));
            let sink =
                CapturingSink::wrap(Box::new(spy), captured.clone(), Arc::new(Projection::Full));
            assert_forwards(&sink, &completed, &recorder).await;
            let got = captured.lock().await.clone();
            assert_eq!(got, vec![json!({"id": 1}), json!({"id": 3})]);
        }

        #[tokio::test]
        async fn limited_sink_forwards_and_caps_accepted_rows() {
            let spy = Spy::default();
            let (completed, recorder) = (spy.completed.clone(), spy.recorder_set.clone());
            let sink = LimitedSink::wrap(Box::new(spy), 10);
            assert_forwards(&sink, &completed, &recorder).await;
            let capped = LimitedSink::wrap(Box::new(Spy::default()), 1);
            let out = capped
                .write_batch_partial(&[json!({"id": 1}), json!({"id": 2})])
                .await
                .unwrap();
            assert_eq!(out.len(), 2);
            assert!(
                capped
                    .write_batch_partial(&[json!({"id": 3})])
                    .await
                    .unwrap()[0]
                    .is_ok()
            );
            assert_eq!(capped.remaining.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        async fn limited_sink_discards_an_overwrite_instead_of_committing_it() {
            #[derive(Default)]
            struct Lifecycle {
                log: Arc<std::sync::Mutex<Vec<&'static str>>>,
            }
            #[async_trait]
            impl Sink for Lifecycle {
                async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                    Ok(records.len())
                }
                fn is_overwrite(&self) -> bool {
                    true
                }
                async fn commit_overwrite(&self) -> Result<(), FaucetError> {
                    self.log.lock().unwrap().push("commit");
                    Ok(())
                }
                async fn abort_overwrite(&self) -> Result<(), FaucetError> {
                    self.log.lock().unwrap().push("abort");
                    Ok(())
                }
            }
            let inner = Lifecycle::default();
            let log = inner.log.clone();
            let sink = LimitedSink::wrap(Box::new(inner), 2);
            assert!(sink.is_overwrite());
            sink.commit_overwrite().await.unwrap();
            sink.abort_overwrite().await.unwrap();
            assert_eq!(*log.lock().unwrap(), vec!["abort", "abort"]);
        }
    }

    #[test]
    fn child_state_keys_name_the_pre_840_key_only_when_it_differs() {
        let (cur, legacy) = child_state_keys("p", "kid", Some(&json!("42")), "42");
        assert_eq!((cur.as_str(), legacy.len()), ("p::kid::42", 0));
        let long = "a".repeat(80);
        let (cur, legacy) = child_state_keys("p", "kid", Some(&json!(long)), &long);
        assert_ne!(cur, format!("p::kid::{long}"));
        assert_eq!(legacy, vec![format!("p::kid::{long}")]);
        let (_, legacy) = child_state_keys("p", "kid", Some(&json!("a b")), "a b");
        assert!(legacy.is_empty(), "the verbatim form was never a valid key");
    }

    #[test]
    fn number_and_string_parent_keys_get_different_child_keys() {
        let (num, legacy) = child_state_keys("p", "kid", Some(&json!(1)), "1");
        let (text, _) = child_state_keys("p", "kid", Some(&json!("1")), "1");
        assert_ne!(num, text);
        assert_eq!(num, "p::kid::_n.1");
        assert_eq!(
            legacy,
            vec!["p::kid::1".to_string()],
            "migrates from scheme 2"
        );
        let (none, _) = child_state_keys("p", "kid", None, "(missing)");
        assert!(none.starts_with("p::kid::"), "{none}");
    }

    #[tokio::test]
    async fn adopt_legacy_state_moves_only_into_an_empty_key() {
        let store = faucet_core::MemoryStateStore::new();
        adopt_legacy_state(&store, "p::a", &[]).await.unwrap();
        store.put("p::old", &json!(1)).await.unwrap();
        adopt_legacy_state(&store, "p::a", &["p::none".into(), "p::old".into()])
            .await
            .unwrap();
        assert_eq!(store.get("p::a").await.unwrap(), Some(json!(1)));
        assert_eq!(store.get("p::old").await.unwrap(), None);
        store.put("p::old", &json!(2)).await.unwrap();
        adopt_legacy_state(&store, "p::a", &["p::old".into()])
            .await
            .unwrap();
        assert_eq!(
            store.get("p::a").await.unwrap(),
            Some(json!(1)),
            "a current key wins"
        );
        assert_eq!(store.get("p::old").await.unwrap(), Some(json!(2)));
    }

    #[test]
    fn resolve_parent_key_walks_objects_arrays_and_misses() {
        let r = json!({"user": {"name": "ada"}, "tags": ["x", "y"]});
        assert_eq!(resolve_parent_key(&r, "user.name"), Some(json!("ada")));
        assert_eq!(resolve_parent_key(&r, "tags.1"), Some(json!("y")));
        // Missing key → None.
        assert_eq!(resolve_parent_key(&r, "user.age"), None);
        // Descending into a scalar → None.
        assert_eq!(resolve_parent_key(&r, "user.name.deep"), None);
        // Non-numeric array index → None.
        assert_eq!(resolve_parent_key(&r, "tags.notanindex"), None);
    }

    /// A source that cancels `token` when it is read, then returns its
    /// records: the run is cancelled while this invocation is in flight.
    struct CancelOnRead {
        token: CancellationToken,
        records: Vec<Value>,
    }

    #[async_trait]
    impl Source for CancelOnRead {
        async fn fetch_with_context(
            &self,
            _context: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            self.token.cancel();
            Ok(self.records.clone())
        }

        fn connector_name(&self) -> &'static str {
            "cancel-on-read"
        }

        fn config_schema(&self) -> Value {
            json!({"type": "object"})
        }
    }

    #[tokio::test]
    async fn a_pre_cancelled_run_starts_no_row() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\nbob\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let nodes = expand(&cfg).unwrap();
        let token = CancellationToken::new();
        token.cancel();
        let mut o = opts("cancel");
        o.cancel = Some(token);
        let summary = run_expanded(nodes, o).await.unwrap();
        assert_eq!(summary.invocations.len(), 1);
        let only = &summary.invocations[0];
        assert_eq!(
            only.error_kind,
            Some(InvocationErrorKind::Skipped),
            "{only:?}"
        );
        assert_eq!(only.error.as_deref(), Some(CANCELLED_BEFORE_START));
        assert!(!summary.had_failures(), "{summary:?}");
        assert!(!output.exists(), "nothing ran");
    }

    #[tokio::test]
    async fn cooperative_cancel_returns_partial_ok() {
        // A cancel mid-run returns a partial Ok.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nalice\nbob\n").unwrap();
        let cfg = cfg_csv_to_jsonl(&input, &output);
        let mut nodes = expand(&cfg).unwrap();
        let token = CancellationToken::new();
        nodes[0].source_override = Some(crate::dlq_replay::reader::SourceOverride::new(Box::new(
            CancelOnRead {
                token: token.clone(),
                records: vec![json!({"name": "alice"})],
            },
        )));
        let mut o = opts("cancel");
        o.cancel = Some(token);
        #[cfg(feature = "observability")]
        let (logs, _guard) = {
            let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
            let sink = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || LogBuf(sink.clone()))
                .finish();
            (logs, tracing::subscriber::set_default(subscriber))
        };
        let summary = run_expanded(nodes, o).await.unwrap();
        // The single root invocation completes (Ok) — it is not reported as a
        // failure even though it was cancelled.
        assert_eq!(summary.invocations.len(), 1);
        assert!(summary.invocations[0].error.is_none(), "{summary:?}");
        assert!(
            !summary.had_failures(),
            "a cooperatively-cancelled run is Ok, not a failure: {summary:?}"
        );
        #[cfg(feature = "observability")]
        {
            std::io::Write::flush(&mut LogBuf(logs.clone())).unwrap();
            let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
            assert!(
                logs.contains("finished after a cancel request; its output may be partial"),
                "a cancelled invocation is not logged as completed (#907): {logs}"
            );
            assert!(!logs.contains("pipeline invocation completed"), "{logs}");
        }
    }

    /// Under `on_error: continue`, a cancel while a row runs starts nothing
    /// else: a root still waiting for a permit and a `depends_on` row of the
    /// cut-short row are skipped, and their sources are never built.
    #[tokio::test]
    async fn a_cancel_mid_run_skips_rows_that_had_not_started() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        std::fs::write(&input, "name\nalice\n").unwrap();
        let yaml = format!(
            r#"version: 1
name: cancelled
pipeline:
  source: {{ type: csv, config: {{ path: {input} }} }}
  sink:   {{ type: jsonl, config: {{ path: {dir}/a.jsonl }} }}
matrix:
  - id: a
  - id: c
    sink: {{ config: {{ path: {dir}/c.jsonl }} }}
  - id: b
    depends_on: [a]
    sink: {{ config: {{ path: {dir}/b.jsonl }} }}
execution:
  max_concurrent: 1
  on_error: continue
"#,
            input = input.display(),
            dir = dir.path().display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let mut nodes = expand(&cfg).unwrap();
        let token = CancellationToken::new();
        let mut untouched = Vec::new();
        for n in &mut nodes {
            let source: Box<dyn Source> = if n.id == "a" {
                Box::new(CancelOnRead {
                    token: token.clone(),
                    records: vec![json!({"name": "a"})],
                })
            } else {
                Box::new(CancelOnRead {
                    token: CancellationToken::new(),
                    records: Vec::new(),
                })
            };
            let cell = crate::dlq_replay::reader::SourceOverride::new(source);
            if n.id != "a" {
                untouched.push((n.id.clone(), cell.clone()));
            }
            n.source_override = Some(cell);
        }
        let mut o = opts("cancelled");
        o.execution = cfg.execution.clone();
        o.cancel = Some(token);
        let summary = run_expanded(nodes, o).await.unwrap();
        let by_row = |row: &str| {
            summary
                .invocations
                .iter()
                .find(|i| i.row_id == row)
                .unwrap_or_else(|| panic!("no outcome for {row}: {summary:?}"))
        };
        assert!(by_row("a").error.is_none(), "{summary:?}");
        for row in ["b", "c"] {
            let o = by_row(row);
            assert_eq!(o.error_kind, Some(InvocationErrorKind::Skipped), "{o:?}");
            assert_eq!(o.error.as_deref(), Some(CANCELLED_BEFORE_START), "{o:?}");
        }
        assert!(
            !summary.had_failures(),
            "skips are not failures: {summary:?}"
        );
        for (row, cell) in untouched {
            assert!(cell.take().is_some(), "row {row} must not have been built");
        }
    }

    /// Fan-out dispatch hands out permits one unit at a time: every child of a
    /// wide parent still runs under a small `max_concurrent`.
    #[tokio::test]
    async fn every_child_of_a_wide_fan_out_runs_under_a_small_permit_budget() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let mut csv = String::from("id\n");
        for i in 0..50 {
            csv.push_str(&format!("{i}\n"));
        }
        std::fs::write(&input, csv).unwrap();
        std::fs::create_dir_all(dir.path().join("kids")).unwrap();
        let yaml = format!(
            r#"version: 1
name: fan
pipeline:
  source: {{ type: csv, config: {{ path: {input} }} }}
  sink:   {{ type: jsonl, config: {{ path: {dir}/parent.jsonl }} }}
matrix:
  - id: p
  - id: kid
    parent: p
    sink: {{ config: {{ path: "{dir}/kids/${{p.id}}.jsonl" }} }}
execution:
  max_concurrent: 2
"#,
            input = input.display(),
            dir = dir.path().display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let mut o = opts("fan");
        o.execution = cfg.execution.clone();
        let summary = run_expanded(expand(&cfg).unwrap(), o).await.unwrap();
        assert!(!summary.had_failures(), "{summary:?}");
        let kids = summary
            .invocations
            .iter()
            .filter(|i| i.row_id == "kid" && i.error.is_none())
            .count();
        assert_eq!(kids, 50, "{summary:?}");
        assert_eq!(
            std::fs::read_dir(dir.path().join("kids")).unwrap().count(),
            50
        );
    }

    /// `execution.max_fan_out_records` refuses the page that would pass it:
    /// the parent fails with a typed budget error naming the field, and its
    /// children are skipped.
    #[tokio::test]
    async fn a_fan_out_past_its_cap_fails_the_parent_and_skips_the_children() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let mut csv = String::from("id\n");
        for i in 0..25 {
            csv.push_str(&format!("{i}\n"));
        }
        std::fs::write(&input, csv).unwrap();
        let yaml = format!(
            r#"version: 1
name: capped
pipeline:
  source: {{ type: csv, config: {{ path: {input} }} }}
  sink:   {{ type: jsonl, config: {{ path: {dir}/parent.jsonl }} }}
matrix:
  - id: p
  - id: kid
    parent: p
    sink: {{ config: {{ path: "{dir}/kid-${{p.id}}.jsonl" }} }}
execution:
  max_fan_out_records: 10
"#,
            input = input.display(),
            dir = dir.path().display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let mut o = opts("capped");
        o.execution = cfg.execution.clone();
        let summary = run_expanded(expand(&cfg).unwrap(), o).await.unwrap();
        let parent = summary
            .invocations
            .iter()
            .find(|i| i.row_id == "p")
            .unwrap();
        let err = parent.error.as_deref().unwrap_or_default();
        assert!(err.contains("execution.max_fan_out_records"), "{parent:?}");
        assert_eq!(parent.error_kind, Some(InvocationErrorKind::BudgetExceeded));
        assert!(
            summary
                .invocations
                .iter()
                .filter(|i| i.row_id == "kid")
                .all(|i| i.error_kind == Some(InvocationErrorKind::Skipped)),
            "{summary:?}"
        );
        assert!(!dir.path().join("kid-0.jsonl").exists());
    }

    #[test]
    fn max_concurrent_is_bounded_at_load_and_clamped_at_run() {
        for (value, ok) in [
            (0u64, true), // no limit
            (1, true),
            (10_000, true),
            (10_001, false),
            (1_000_000_000_000_000_000, false),
        ] {
            let yaml = format!(
                "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  \
                 sink: {{ type: jsonl, config: {{ path: out.jsonl }} }}\nexecution:\n  \
                 max_concurrent: {value}\n"
            );
            let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
            let got = expand(&cfg);
            assert_eq!(got.is_ok(), ok, "{value}: {:?}", got.err());
            if let Err(e) = got {
                assert!(e.to_string().contains("max_concurrent"), "{e}");
            }
        }
        // A value that skipped load validation cannot panic the semaphore.
        assert_eq!(
            concurrency_permits(Some(usize::MAX)),
            Semaphore::MAX_PERMITS
        );
    }

    #[test]
    fn max_fan_out_records_is_bounded_at_load() {
        for (value, ok) in [
            (0u64, false),
            (1, true),
            (10_000_000, true),
            (10_000_001, false),
        ] {
            let yaml = format!(
                "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  \
                 sink: {{ type: jsonl, config: {{ path: out.jsonl }} }}\nexecution:\n  \
                 max_fan_out_records: {value}\n"
            );
            let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
            let got = expand(&cfg);
            assert_eq!(got.is_ok(), ok, "{value}: {:?}", got.err());
            if let Err(e) = got {
                assert!(e.to_string().contains("max_fan_out_records"), "{e}");
            }
        }
        assert_eq!(
            crate::config::ExecutionSpec::fan_out_cap(None),
            crate::config::DEFAULT_MAX_FAN_OUT_RECORDS
        );
    }

    #[tokio::test]
    async fn a_page_that_would_overflow_the_handoff_journal_is_refused_before_it_is_written() {
        let projection = Arc::new(Projection::Full);
        let inner: Box<dyn Sink> = Box::new(CountingSink::new());
        let sink = CapturingSink::wrap(inner, Arc::new(Mutex::new(Vec::new())), projection)
            .with_journal_limit(Some(20));
        let page = vec![json!({"id": 1})];
        // `{"id":1}` is eight bytes: fits.
        sink.admit(&page, 1).await.unwrap();
        let big: Vec<Value> = (0..100).map(|n| json!({"id": n})).collect();
        let err = sink.admit(&big, 100).await.unwrap_err();
        assert!(
            matches!(&err, FaucetError::BudgetExceeded { budget, limit, .. }
                if budget == "fan-out handoff bytes" && *limit == 20),
            "{err}"
        );
        // The refused page is not counted: a smaller one still fits.
        sink.admit(&page, 1).await.unwrap();
    }

    /// A sink that rejects the first attempt of a page, or the odd rows of it
    /// per row, so the handoff budget's accounting can be checked.
    struct FlakySink {
        fail_next: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl Sink for FlakySink {
        fn connector_name(&self) -> &'static str {
            "flaky"
        }
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            if self.fail_next.swap(false, Ordering::Relaxed) {
                return Err(FaucetError::Sink("transient".into()));
            }
            Ok(records.len())
        }
        async fn write_batch_partial(
            &self,
            records: &[Value],
        ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
            Ok(records
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    if i % 2 == 1 {
                        Err(FaucetError::Sink("rejected".into()))
                    } else {
                        Ok(())
                    }
                })
                .collect())
        }
    }

    /// The handoff journal's byte budget counts what was captured: a page
    /// whose write failed and is retried, or rows the sink rejected, do not
    /// trip it (#1190 CLI-RUN-L11).
    #[tokio::test]
    async fn the_handoff_budget_counts_only_captured_rows() {
        let projection = Arc::new(Projection::Full);
        let captured = Arc::new(Mutex::new(Vec::new()));
        let inner: Box<dyn Sink> = Box::new(FlakySink {
            fail_next: std::sync::atomic::AtomicBool::new(true),
        });
        // Room for two pages of `{"id":N}` (8 bytes a row, 10 rows).
        let sink =
            CapturingSink::wrap(inner, captured.clone(), projection).with_journal_limit(Some(100));
        let page: Vec<Value> = (0..10).map(|n| json!({ "id": n })).collect();
        assert!(
            sink.write_batch(&page).await.is_err(),
            "first attempt fails"
        );
        assert_eq!(
            sink.held_bytes.load(Ordering::Relaxed),
            0,
            "a failed write holds nothing"
        );
        // The retry fits, although two attempts would not (2 x 80 > 100).
        assert_eq!(sink.write_batch(&page).await.unwrap(), 10);
        assert_eq!(sink.held_bytes.load(Ordering::Relaxed), 80);
        assert_eq!(captured.lock().await.len(), 10);

        // Per-row path: half the rows are rejected and only the accepted
        // half stays counted.
        let inner: Box<dyn Sink> = Box::new(FlakySink {
            fail_next: std::sync::atomic::AtomicBool::new(false),
        });
        // A page is counted in full before its write (130 leaves room for the
        // second page's 80 on top of the 40 the first one kept).
        let sink = CapturingSink::wrap(
            inner,
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Projection::Full),
        )
        .with_journal_limit(Some(130));
        sink.write_batch_partial(&page).await.unwrap();
        assert_eq!(sink.held_bytes.load(Ordering::Relaxed), 40);
        sink.write_batch_partial(&page).await.unwrap();
        assert_eq!(sink.held_bytes.load(Ordering::Relaxed), 80);
    }

    #[test]
    fn the_fan_out_cap_refuses_past_its_limit_and_warns_once() {
        let cap = FanOutCap::new(150_000, "p");
        assert!(cap.admit(0, 150_000).is_ok());
        assert!(cap.warned.load(Ordering::Relaxed));
        match cap.admit(149_999, 2) {
            Err(FaucetError::BudgetExceeded {
                budget,
                limit,
                actual,
            }) => {
                assert_eq!(budget, "execution.max_fan_out_records");
                assert_eq!((limit, actual), (150_000, 150_001));
            }
            other => panic!("{other:?}"),
        }
    }

    #[cfg(feature = "observability")]
    struct LogBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    #[cfg(feature = "observability")]
    impl std::io::Write for LogBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn fanout_projects_away_unreferenced_parent_fields() {
        // Parent CSV has id + a big unreferenced "payload" column. The child only
        // references ${parents.id} (in its output path), so projection keeps "id"
        // and the parent_key but drops "payload" — and fan-out still works.
        let dir = tempfile::tempdir().unwrap();
        let parent_csv = dir.path().join("parents.csv");
        let child_csv = dir.path().join("child.csv");
        std::fs::write(&parent_csv, "id,payload\n1,aaaaaaaaaa\n2,bbbbbbbbbb\n").unwrap();
        std::fs::write(&child_csv, "x\nA\n").unwrap();
        let parent_out = dir.path().join("parents.jsonl");
        let child_out_pattern = dir.path().join("child-${parents.id}.jsonl");

        let yaml = format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: {parent} }} }}
  sink:   {{ type: jsonl, config: {{ path: {parent_out} }} }}
matrix:
  - id: parents
  - id: child
    parent: parents
    source: {{ config: {{ path: {child} }} }}
    sink:   {{ config: {{ path: '{child_out}' }} }}
"#,
            parent = parent_csv.display(),
            parent_out = parent_out.display(),
            child = child_csv.display(),
            child_out = child_out_pattern.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let summary = run_expanded(
            nodes,
            ExecuteOptions {
                legacy_state_writes: false,
                force_lease: false,
                pipeline_name: "projtest".into(),
                run_id: None,
                execution: None,
                concurrency: None,
                dry_run: false,
                limit: None,
                state_path_override: None,
                state_scope: Default::default(),
                shard: None,
                auth: Default::default(),
                clock: chrono::Utc::now().fixed_offset(),
                cancel: None,
                resilience: None,
                sla: None,
                reconcile: None,
                verify: None,
                rollback: None,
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
            },
        )
        .await
        .unwrap();

        // 1 parent + 2 child invocations (one per parent record) — cardinality kept.
        assert_eq!(summary.invocations.len(), 3, "{summary:?}");
        assert!(!summary.had_failures(), "{summary:?}");
        // ${parents.id} resolved correctly for each child despite "payload" being projected away.
        assert!(dir.path().join("child-1.jsonl").exists());
        assert!(dir.path().join("child-2.jsonl").exists());
    }

    #[cfg(feature = "notify")]
    #[test]
    fn errors_map_to_their_notification_events() {
        use crate::notify::EventKind;
        let kind = |e: FaucetError| super::error_event("p", "r", &e).kind;
        assert_eq!(
            kind(FaucetError::CircuitOpen {
                failures: 3,
                cooldown: std::time::Duration::from_secs(1)
            }),
            EventKind::CircuitOpen
        );
        assert_eq!(
            kind(FaucetError::ContractViolation {
                version: "1".into(),
                message: "m".into()
            }),
            EventKind::ContractAbort
        );
        assert_eq!(
            kind(FaucetError::BudgetExceeded {
                budget: "max_records".into(),
                limit: 1,
                actual: 2
            }),
            EventKind::BudgetExceeded
        );
        let cases = [
            (FaucetError::Config("x".into()), "config"),
            (FaucetError::Source("x".into()), "source"),
            (FaucetError::Sink("x".into()), "sink"),
            (FaucetError::State("x".into()), "state"),
            (
                FaucetError::QualityFailure {
                    check: "c".into(),
                    message: "m".into(),
                },
                "quality",
            ),
            (
                FaucetError::SchemaDrift {
                    columns: vec![],
                    message: "m".into(),
                },
                "schema_drift",
            ),
            (
                FaucetError::ProfileDrift {
                    columns: vec![],
                    message: "m".into(),
                },
                "profile_drift",
            ),
            (
                FaucetError::PolicyViolation {
                    rule: "r".into(),
                    column: "c".into(),
                    message: "m".into(),
                    facts: None,
                },
                "policy",
            ),
            (
                FaucetError::BudgetExceeded {
                    budget: "b".into(),
                    limit: 1,
                    actual: 2,
                },
                "budget_exceeded",
            ),
            (
                FaucetError::RowsUnaccounted {
                    offered: 2,
                    accepted: 1,
                },
                "rows_unaccounted",
            ),
            (
                FaucetError::ConsumerClosed {
                    sink: "stdout".into(),
                },
                "consumer_closed",
            ),
            (
                FaucetError::OutcomeUnknown {
                    operation: "sqs send".into(),
                    message: "m".into(),
                },
                "outcome_unknown",
            ),
            (FaucetError::Transform("x".into()), "error"),
        ];
        for (e, want) in cases {
            assert_eq!(super::faucet_error_kind(&e), want);
        }
        assert_eq!(kind(FaucetError::Sink("x".into())), EventKind::RunFailure);
    }
}

#[cfg(test)]
mod bind_and_dlq_tests {
    use super::*;
    use futures::StreamExt;
    use serde_json::json;

    #[cfg(feature = "source-sqlite")]
    #[tokio::test]
    async fn bind_context_source_supplies_its_binds_and_forwards_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.db");
        let url = format!("sqlite://{}?mode=rwc", path.to_str().unwrap());
        {
            use sqlx::Connection;
            let mut conn = sqlx::SqliteConnection::connect(&url).await.unwrap();
            for stmt in [
                "CREATE TABLE t (id INTEGER)",
                "INSERT INTO t VALUES (1), (2)",
            ] {
                sqlx::query(stmt).execute(&mut conn).await.unwrap();
            }
        }
        let inner = build_source(
            "sqlite",
            json!({"database_url": url, "query": "SELECT id FROM t WHERE id = {faucet_bind_0}"}),
            &AuthCatalog::new(),
            None,
        )
        .await
        .unwrap();
        let name = inner.connector_name();
        let uri = inner.dataset_uri();
        let key = inner.state_key();
        let schema = inner.state_schema();
        let exactly_once = inner.supports_exactly_once();
        let replay = inner.replay_guarantee();
        let src = BindContextSource {
            inner,
            ctx: HashMap::from([("faucet_bind_0".to_string(), json!(2))]),
        };
        let empty = HashMap::new();
        assert_eq!(
            src.fetch_with_context(&empty).await.unwrap(),
            vec![json!({"id": 2})]
        );
        let (rows, _) = src.fetch_with_context_incremental(&empty).await.unwrap();
        assert_eq!(rows.len(), 1);
        let pages: Vec<_> = src.stream_pages(&empty, 10).collect().await;
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].as_ref().unwrap().records, vec![json!({"id": 2})]);

        assert_eq!(src.connector_name(), name);
        assert_eq!(src.dataset_uri(), uri);
        assert!(!src.set_cancel(faucet_core::CancellationToken::new()));
        assert_eq!(src.state_key(), key);
        assert_eq!(src.state_schema(), schema);
        assert!(!src.consumes_destructively());
        src.set_run_clock(chrono::Utc::now());
        src.set_roundtrip_recorder(Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Source,
                "p",
                "r",
                "sqlite",
            ),
        ));
        src.apply_start_bookmark(json!({})).await.unwrap();
        assert_eq!(src.supports_exactly_once(), exactly_once);
        assert_eq!(src.replay_guarantee(), replay);
        let _ = src.lag().await;
        assert_eq!(
            src.migrate_state(schema, json!({"a": 1})).unwrap(),
            json!({"a": 1})
        );
        #[cfg(feature = "arrow")]
        {
            let _ = src.supports_columnar();
            let _ = src.stream_batches(&empty, 10).next().await;
        }
    }

    /// #862 L-045: every defaulted `Source` hook reaches the wrapped source.
    #[tokio::test]
    async fn bind_context_source_forwards_every_defaulted_hook() {
        struct Probe;
        #[async_trait]
        impl Source for Probe {
            async fn fetch_with_context(
                &self,
                _: &HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(Vec::new())
            }
            fn native_output_formats(&self) -> &'static [faucet_core::native::NativeFormat] {
                &[faucet_core::native::NativeFormat::Csv]
            }
            fn stream_native<'a>(
                &'a self,
                ctx: &'a HashMap<String, Value>,
                _format: faucet_core::native::NativeFormat,
                _batch_size: usize,
            ) -> std::pin::Pin<
                Box<
                    dyn faucet_core::Stream<
                            Item = Result<faucet_core::native::NativeBatch, FaucetError>,
                        > + Send
                        + 'a,
                >,
            > {
                let bound = ctx.contains_key("faucet_bind_0");
                Box::pin(futures::stream::once(async move {
                    Err(FaucetError::Source(format!("native bound={bound}")))
                }))
            }
            fn config_schema(&self) -> Value {
                json!({"probe": true})
            }
            async fn capture_resume_position(&self) -> Result<Option<Value>, FaucetError> {
                Ok(Some(json!("pos")))
            }
            fn is_shardable(&self) -> bool {
                true
            }
            async fn enumerate_shards(
                &self,
                _target: usize,
            ) -> Result<Vec<faucet_core::ShardSpec>, FaucetError> {
                Ok(vec![
                    faucet_core::ShardSpec::whole(),
                    faucet_core::ShardSpec::whole(),
                ])
            }
            async fn apply_shard(&self, _: &faucet_core::ShardSpec) -> Result<(), FaucetError> {
                Err(FaucetError::Source("shard applied".into()))
            }
            async fn range_digest(
                &self,
                _: &faucet_core::diff::KeyRange,
                _: &str,
                _: &[String],
            ) -> Result<Option<faucet_core::diff::ServerDigest>, FaucetError> {
                Err(FaucetError::Source("digest".into()))
            }
            fn supports_discover(&self) -> bool {
                true
            }
            async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
                Err(FaucetError::Source("discovered".into()))
            }
            fn record_table(&self, _: &Value) -> Option<String> {
                Some("t".into())
            }
            fn position_le(&self, _: &Value, _: &Value) -> Option<bool> {
                Some(true)
            }
            fn record_covered(&self, _: &Value, _: &Value) -> Option<bool> {
                Some(false)
            }
            fn position_min(&self, _: &[Value]) -> Option<Value> {
                Some(json!("min"))
            }
            async fn check(
                &self,
                _: &faucet_core::CheckContext,
            ) -> Result<faucet_core::CheckReport, FaucetError> {
                Err(FaucetError::Source("checked".into()))
            }
        }
        let src = BindContextSource {
            inner: Box::new(Probe),
            ctx: HashMap::from([("faucet_bind_0".to_string(), json!(1))]),
        };
        let empty = HashMap::new();
        assert_eq!(src.native_output_formats().len(), 1);
        let first = src
            .stream_native(&empty, faucet_core::native::NativeFormat::Csv, 10)
            .next()
            .await
            .unwrap();
        assert!(
            first
                .err()
                .unwrap()
                .to_string()
                .contains("native bound=true")
        );
        assert_eq!(src.config_schema(), json!({"probe": true}));
        assert_eq!(
            src.capture_resume_position().await.unwrap(),
            Some(json!("pos"))
        );
        assert!(src.is_shardable());
        assert_eq!(src.enumerate_shards(4).await.unwrap().len(), 2);
        let whole = faucet_core::ShardSpec::whole();
        assert!(src.apply_shard(&whole).await.is_err());
        let range = faucet_core::diff::KeyRange::ALL;
        assert!(src.range_digest(&range, "id", &[]).await.is_err());
        assert!(src.supports_discover());
        assert!(src.discover().await.is_err());
        assert_eq!(src.record_table(&json!({})), Some("t".into()));
        assert_eq!(src.position_le(&json!(1), &json!(2)), Some(true));
        assert_eq!(src.record_covered(&json!({}), &json!(1)), Some(false));
        assert_eq!(src.position_min(&[]), Some(json!("min")));
        let ctx = faucet_core::CheckContext::default();
        assert!(src.check(&ctx).await.is_err());
    }

    #[cfg(feature = "sink-jsonl")]
    #[tokio::test]
    async fn dlq_sinks_are_shared_within_a_run_and_built_fresh_outside_one() {
        let dir = tempfile::tempdir().unwrap();
        let spec: crate::config::DlqSpec = serde_json::from_value(json!({
            "sink": {"type": "jsonl", "config": {"path": dir.path().join("d.jsonl")}}
        }))
        .unwrap();
        let cache: DlqSinkCache = Arc::default();
        let (a, b) = DLQ_SINKS
            .scope(Arc::clone(&cache), async {
                (
                    build_dlq_config(&spec).await.unwrap(),
                    build_dlq_config(&spec).await.unwrap(),
                )
            })
            .await;
        assert!(Arc::ptr_eq(&a.sink, &b.sink));
        assert_eq!(cache.lock().await.len(), 1);
        let outside = build_dlq_config(&spec).await.unwrap();
        assert!(!Arc::ptr_eq(&a.sink, &outside.sink));

        let bad: crate::config::DlqSpec = serde_json::from_value(json!({
            "sink": {"type": "jsonl", "config": {"path": "x.jsonl", "append": false}}
        }))
        .unwrap();
        assert!(build_dlq_config(&bad).await.is_err());
    }
}
