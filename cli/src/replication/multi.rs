//! Multi-table mirror orchestration (#731): discover the table set, snapshot
//! each table from a position captured just before it, and stream every
//! snapshotted table from one shared change stream — picking up created
//! tables, retiring dropped ones, and pausing a table whose pipeline keeps
//! failing instead of stalling the rest.

use crate::auth_catalog::AuthCatalog;
use crate::config::{ConnectorSpec, PipelineConfig};
use crate::error::{CliError, CliResult};
use crate::executor::{RunSummary, build_state_key};
use crate::expand::{ExpandedNode, expand};
use crate::registry::build_source;
use crate::replication::compiled::{CompiledReplication, CompiledTables};
use crate::replication::feed::{self, DemuxOptions, LiveStats};
use crate::replication::multi_state::{
    self, DiscoveryDiff, FailureAction, MirrorState, TablePhase, UriChange, due_for_snapshot,
    reconcile_discovery, resume_paused,
};
use crate::replication::orchestrator::{
    ReplicationOptions, build_snapshot_node, make_opts, spawn_cancel_on_signal,
};
use crate::replication::spec::{NewTables, OnTableError};
use crate::replication::state::marker_key;
use crate::replication::tables::{self, Resolution, Router, TablePlan};
use chrono::Utc;
use faucet_core::{DeliveryMode, Source, StateStore};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

/// How often live progress is written to the marker during a stream cycle.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);
/// Delay before a failed snapshot is retried.
const SNAPSHOT_RETRY: Duration = Duration::from_secs(30);
/// How often a running stream cycle checks for due snapshots and discovery.
const HOUSEKEEPING: Duration = Duration::from_secs(5);

struct Shared {
    cfg: PipelineConfig,
    tables: CompiledTables,
    snapshot: ConnectorSpec,
    cdc: ConnectorSpec,
    sink_kind: String,
    continuous: bool,
    opts: ReplicationOptions,
    store: Arc<dyn StateStore>,
    marker_key: String,
    state: tokio::sync::Mutex<MirrorState>,
    /// Marker writes go through this gate, so two writers (the progress
    /// ticker, a phase change) cannot finish out of order and let an older
    /// marker overwrite a newer one (R174).
    persist_gate: tokio::sync::Mutex<()>,
    plans: std::sync::Mutex<BTreeMap<String, TablePlan>>,
    live: LiveStats,
}

impl Shared {
    fn plan_opt(&self, table: &str) -> Option<TablePlan> {
        self.plans.lock().ok().and_then(|p| p.get(table).cloned())
    }

    fn plan(&self, table: &str) -> CliResult<TablePlan> {
        self.plan_opt(table)
            .ok_or_else(|| CliError::Internal(format!("mirror: no plan for table '{table}'")))
    }

    fn table_state_key(&self, plan: &TablePlan) -> String {
        build_state_key(&self.opts.pipeline_name, &plan.id, None)
    }

    /// Fold live counters into the marker and write it. The write order is the
    /// serialisation order: the gate is taken first and held until the value
    /// is stored (R174).
    async fn persist(&self) -> CliResult<()> {
        let _gate = self.persist_gate.lock().await;
        let value = {
            let mut state = self.state.lock().await;
            if let Ok(mut live) = self.live.lock() {
                for (table, l) in live.iter_mut() {
                    let changes = std::mem::take(&mut l.changes);
                    if let Some(t) = state.tables.get_mut(table) {
                        t.changes += changes;
                        if l.last_applied_at > t.last_applied_at {
                            t.last_applied_at = l.last_applied_at;
                        }
                    }
                }
            }
            state.updated_at = Utc::now();
            state.to_value()?
        };
        self.store.put(&self.marker_key, &value).await?;
        Ok(())
    }

    /// The per-table node: the CDC pipeline expanded against this table's sink
    /// config, so every generic gate (write mode, exactly-once, drift) runs per
    /// table.
    fn table_node(&self, plan: &TablePlan) -> CliResult<ExpandedNode> {
        let mut cfg = self.cfg.clone();
        cfg.replication = None;
        if let Some(sink) = cfg.pipeline.sink.as_mut() {
            sink.config = plan.sink_config.clone();
        }
        if plan.schema_drift.is_some() {
            cfg.pipeline.schema = plan.schema_drift.clone();
        }
        let mut node = expand(&cfg)?
            .into_iter()
            .next()
            .ok_or_else(|| CliError::Internal("mirror: expand produced no node".into()))?;
        node.id = plan.id.clone();
        Ok(node)
    }

    /// The snapshot node of one snapshot attempt. Its id carries the epoch, so
    /// its state key (a resumable source's bookmark) belongs to this snapshot
    /// alone: a new snapshot never reads the previous one's (R219).
    fn snapshot_node(&self, plan: &TablePlan, cdc_node: &ExpandedNode, epoch: u64) -> ExpandedNode {
        let mut spec = self.snapshot.clone();
        spec.config = plan.snapshot_config.clone();
        let mut node = build_snapshot_node(cdc_node, spec);
        node.id = snapshot_node_id(&plan.id, epoch);
        node
    }

    /// Remove the per-attempt state of one snapshot epoch (and the unversioned
    /// key earlier releases used). Best effort: leftovers are inert, since a
    /// new epoch is never given a key an old one wrote.
    async fn clear_snapshot_state(&self, plan: &TablePlan, epoch: u64) {
        crate::replication::state::clear_snapshot_keys(
            self.store.as_ref(),
            &self.opts.pipeline_name,
            &format!("{}::snapshot", plan.id),
            epoch,
        )
        .await;
    }

    /// Whether a snapshot replaces the destination atomically (so a redo or a
    /// re-sync after a pause leaves no row the source no longer has).
    fn snapshot_replaces(&self) -> bool {
        crate::registry::sink_kind_capabilities(&self.sink_kind).overwrite()
    }

    /// Whether the table's destination already exists (asked of the sinks
    /// whose keyed writes need the destination's own key constraint).
    async fn destination_exists(&self, plan: &TablePlan) -> CliResult<bool> {
        let sink =
            crate::registry::build_sink(&self.sink_kind, plan.sink_config.clone(), &self.opts.auth)
                .await?;
        if sink.current_schema().await?.is_some() {
            return Ok(true);
        }
        // A sink that reports its schema answers "missing" with `None`; a
        // read-back would only query a destination that is not there and
        // fail. A schemaless destination (a file, an object store) reports no
        // schema; where the sink offers a read-back, a first page that holds
        // rows shows it is populated. A read-back that fails is read as
        // "populated" (the safe reading: never replace on a guess).
        if crate::registry::sink_capabilities(&self.sink_kind, &plan.sink_config).schema_report()
            == faucet_core::SchemaReport::Reported
        {
            return Ok(false);
        }
        if let Some((kind, config)) = sink.readback_source() {
            return Ok(readback_populated(&kind, config, &self.opts.auth).await);
        }
        Ok(false)
    }

    /// Tables currently sharing the change stream with `table` (for scoping
    /// the capture connection).
    async fn stream_mates(&self, table: &str) -> Vec<String> {
        if self.tables.cdc_kind == "dynamodb" {
            return vec![table.to_string()];
        }
        let state = self.state.lock().await;
        let mut out: BTreeSet<String> = state
            .tables
            .iter()
            .filter(|(_, t)| {
                matches!(
                    t.phase,
                    TablePhase::Active | TablePhase::Snapshotting | TablePhase::Pending
                )
            })
            .map(|(n, _)| n.clone())
            .collect();
        out.insert(table.to_string());
        out.into_iter().collect()
    }

    async fn build_cdc(&self, group: &[String]) -> CliResult<Box<dyn Source>> {
        build_source(
            &self.cdc.kind,
            tables::cdc_config_for(&self.cdc.kind, &self.cdc.config, group),
            &self.opts.auth,
            None,
        )
        .await
    }

    fn router(&self, active: &[String], known: BTreeSet<String>) -> Router {
        Router {
            active: active.iter().cloned().collect(),
            known,
            qualifier: tables::db_qualifier(&self.snapshot.kind, &self.snapshot.config),
            follow: (self.tables.spec.new_tables == NewTables::Follow)
                .then(|| self.tables.spec.clone()),
        }
    }
}

/// Resolve the table set: discover, filter, plan, and validate each table's
/// pipeline. Refusals carry the reason shown in status.
async fn discover(shared: &Shared) -> CliResult<BTreeMap<String, Resolution>> {
    let source = build_source(
        &shared.snapshot.kind,
        shared.snapshot.config.clone(),
        &shared.opts.auth,
        None,
    )
    .await?;
    let descriptors = source.discover().await?;
    let upsert_capable = crate::registry::sink_kind_capabilities(&shared.sink_kind)
        .supports_write_mode(faucet_core::WriteMode::Upsert);
    let sink_template = shared
        .cfg
        .pipeline
        .sink
        .as_ref()
        .map(|s| s.config.clone())
        .unwrap_or(Value::Null);
    let mut out: BTreeMap<String, Resolution> = BTreeMap::new();
    let mut plans = Vec::new();
    for d in descriptors
        .iter()
        .filter(|d| tables::selected(&shared.tables.spec, &d.name))
    {
        match tables::resolve(
            &shared.tables.spec,
            &shared.sink_kind,
            &sink_template,
            &shared.snapshot.config,
            upsert_capable,
            shared.tables.per_table.get(&d.name),
            d,
        ) {
            Resolution::Mirror(plan) => plans.push(*plan),
            refused @ Resolution::Refused(_) => {
                out.insert(d.name.clone(), refused);
            }
        }
    }
    for name in shared.tables.per_table.keys() {
        if !descriptors.iter().any(|d| &d.name == name) {
            tracing::warn!(table = %name, "mirror.per_table names a table discovery did not report");
        }
    }
    let incumbents = shared.state.lock().await.incumbents();
    let (kept, collisions) = tables::refuse_collisions(plans, &incumbents);
    for (name, reason) in collisions {
        out.insert(name, Resolution::Refused(reason));
    }
    let mut accepted = BTreeMap::new();
    for plan in kept {
        let verdict = if shared.tables.cdc_kind == "dynamodb" && plan.key.is_empty() {
            Err("DynamoDB Streams replays a retained window; only a keyed upsert converges".into())
        } else {
            shared
                .table_node(&plan)
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        match verdict {
            Ok(()) => {
                accepted.insert(plan.name.clone(), plan.clone());
                out.insert(plan.name.clone(), Resolution::Mirror(Box::new(plan)));
            }
            Err(reason) => {
                out.insert(plan.name.clone(), Resolution::Refused(reason));
            }
        }
    }
    // The cache is replaced, not extended: a table that is refused or gone
    // keeps no stale plan (a running snapshot holds its own clone) (R220).
    if let Ok(mut p) = shared.plans.lock() {
        p.retain(|name, _| accepted.contains_key(name));
        p.extend(accepted);
    }
    Ok(out)
}

/// Seed `plan`'s state key at `position`, keeping the exactly-once sequence so
/// the sink's watermark stays monotonic across a re-snapshot.
async fn seed_position(
    shared: &Shared,
    plan: &TablePlan,
    source: &dyn Source,
    position: &Value,
) -> CliResult<()> {
    let key = shared.table_state_key(plan);
    let data = if shared.cfg.delivery == DeliveryMode::ExactlyOnce {
        let seq = match shared.store.get(&key).await? {
            Some(stored) => faucet_core::unwrap_state(&stored).1,
            None => 0,
        };
        faucet_core::wrap_state(Some(position), seq)
    } else {
        position.clone()
    };
    let stored = faucet_core::state_version::wrap_versioned(
        source.connector_name(),
        source.state_schema(),
        &data,
    );
    shared.store.put(&key, &stored).await?;
    Ok(())
}

fn summary_rows(summary: &RunSummary) -> u64 {
    summary
        .invocations
        .iter()
        .map(|i| i.records_written as u64)
        .sum()
}

fn summary_error(summary: &RunSummary) -> Option<String> {
    summary.had_failures().then(|| {
        summary
            .invocations
            .iter()
            .find_map(|i| i.error.clone())
            .unwrap_or_else(|| "unknown error".to_string())
    })
}

/// What one prepared snapshot runs with.
struct Prepared {
    shards: Vec<ShardRun>,
    /// The snapshot epoch its state key belongs to.
    epoch: u64,
}

/// Whether a snapshot source can pick an interrupted read up where it stopped
/// (an incremental bookmark, or a DynamoDB scan's per-segment bookmarks). Only
/// such a source keeps its epoch across a crash redo.
fn snapshot_resumes_midway(kind: &str, config: &Value) -> bool {
    crate::registry::source_resumes_from_bookmark(kind, config)
        || (kind == "dynamodb"
            && matches!(
                config.get("mode").and_then(Value::as_str),
                None | Some("scan")
            ))
}

/// Whether a destination's read-back source returns a row. A failing
/// read-back counts as populated.
async fn readback_populated(kind: &str, config: Value, auth: &AuthCatalog) -> bool {
    let source = match build_source(kind, config, auth, None).await {
        Ok(s) => s,
        Err(_) => return true,
    };
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1);
    match futures::StreamExt::next(&mut pages).await {
        Some(Ok(page)) => !page.records.is_empty(),
        Some(Err(_)) => true,
        None => false,
    }
}

/// How many ranges a table's snapshot is read in. A replacing sink replaces
/// the destination atomically only through one overwrite; clearing it first
/// and writing ranges afterwards leaves it empty or partial on a failure. So a
/// replacing destination that already holds (or held) data is read whole, and
/// `snapshot.shards` applies only where there is nothing to lose (R171).
fn effective_shards(replaces: bool, served: bool, exists: bool, requested: usize) -> usize {
    if replaces && (served || exists) {
        1
    } else {
        requested
    }
}

/// Whether a table's destination was served by an earlier snapshot or stream.
fn served_before(t: &multi_state::TableState) -> bool {
    t.snapshot.finished_at.is_some()
        || t.last_applied_at.is_some()
        || matches!(t.phase, TablePhase::Active | TablePhase::Paused)
}

/// Capture the stream position `table` will join from and record it. Runs in
/// the driver while no stream cycle is open, so the position is part of the
/// next cycle's resume floor before any cycle can move the stream past it.
///
/// A snapshot that was interrupted mid-way and whose source can resume keeps
/// its epoch and its original join position (a later re-captured position
/// would miss changes to the segments already read); every other snapshot is
/// a new one, with a new epoch and a freshly captured position (R219).
async fn prepare_snapshot(shared: &Shared, table: &str) -> CliResult<Prepared> {
    let plan = shared.plan(table)?;
    let resumable = snapshot_resumes_midway(&shared.snapshot.kind, &plan.snapshot_config);
    let (epoch, resumed, previous, stored_position, served) = {
        let mut state = shared.state.lock().await;
        let (epoch, resumed, previous) =
            multi_state::begin_snapshot_epoch(&mut state, table, resumable).ok_or_else(|| {
                CliError::Internal(format!("mirror: no state for table '{table}'"))
            })?;
        let t = &state.tables[table];
        (
            epoch,
            resumed,
            previous,
            t.position.clone(),
            served_before(t),
        )
    };
    let position = match (resumed, stored_position) {
        (true, Some(position)) => {
            tracing::info!(
                pipeline = %shared.opts.pipeline_name,
                table = %table,
                epoch,
                "mirror: resuming the interrupted snapshot at its original join position"
            );
            position
        }
        _ => {
            // A new snapshot: the previous epoch's state is dropped, and so is
            // anything left under the new epoch's id.
            if previous > 0 {
                shared.clear_snapshot_state(&plan, previous).await;
            }
            shared.clear_snapshot_state(&plan, epoch).await;
            let mates = shared.stream_mates(table).await;
            let cdc = shared.build_cdc(&mates).await?;
            let position = cdc.capture_resume_position().await?.ok_or_else(|| {
                CliError::Config(format!(
                    "mirror: source '{}' does not support position capture",
                    shared.cdc.kind
                ))
            })?;
            seed_position(shared, &plan, cdc.as_ref(), &position).await?;
            drop(cdc);
            position
        }
    };
    let cdc_node = shared.table_node(&plan)?;
    let snap = shared.snapshot_node(&plan, &cdc_node, epoch);
    let replaces = shared.snapshot_replaces();
    let mut requested = shared.tables.shards;
    if replaces && requested > 1 {
        let exists = if served {
            true
        } else {
            // When the check itself fails, the safe reading is "populated".
            shared.destination_exists(&plan).await.unwrap_or(true)
        };
        let effective = effective_shards(replaces, served, exists, requested);
        if effective != requested {
            tracing::info!(
                pipeline = %shared.opts.pipeline_name,
                table = %table,
                "mirror: snapshot.shards ignored: replacing an existing destination runs as one \
                 atomic overwrite"
            );
        }
        requested = effective;
    }
    let shards = plan_shards(shared, &plan, &snap, requested).await?;
    {
        let mut state = shared.state.lock().await;
        multi_state::mark_snapshot_started(
            &mut state,
            table,
            position,
            shards.len() as u64,
            Utc::now(),
        );
        if multi_state::flag_stale_resnapshot(
            &mut state,
            table,
            shared.snapshot_replaces(),
            &shared.sink_kind,
        ) {
            tracing::warn!(
                pipeline = %shared.opts.pipeline_name,
                table = %table,
                sink = %shared.sink_kind,
                "mirror: re-snapshotting into a destination this sink cannot replace — rows \
                 deleted at the source meanwhile may remain, and an append destination receives \
                 rows it already holds again unless the source resumes the snapshot; see \
                 `faucet mirror status`"
            );
        }
    }
    shared.persist().await?;
    Ok(Prepared { shards, epoch })
}

/// Snapshot one prepared table. `Ok(true)` = done and active, `Ok(false)` =
/// interrupted by shutdown (redone on the next run).
async fn snapshot_table(
    shared: Arc<Shared>,
    table: String,
    prepared: Prepared,
    cancel: CancellationToken,
) -> CliResult<bool> {
    let Prepared { shards, epoch } = prepared;
    // A discovery that ran after the snapshot was prepared may have refused
    // the table and pruned its plan: it already decided the table's fate
    // (paused, with the reason), so the snapshot is skipped, not failed.
    let Some(plan) = shared.plan_opt(&table) else {
        tracing::info!(pipeline = %shared.opts.pipeline_name, table = %table, "mirror: table left the plan while its snapshot was prepared; skipping it");
        return Ok(false);
    };
    let cdc_node = shared.table_node(&plan)?;
    let snap = shared.snapshot_node(&plan, &cdc_node, epoch);
    tracing::info!(pipeline = %shared.opts.pipeline_name, table = %table, shards = shards.len(), "mirror: snapshotting table");

    let missing = !plan.key.is_empty()
        && KEY_CONSTRAINT_SINKS.contains(&shared.sink_kind.as_str())
        && !shared.destination_exists(&plan).await?;
    let strategy = snapshot_strategy(shared.snapshot_replaces(), missing, shards.len());
    if strategy.clear_first {
        let summary = crate::runtime::run_local(
            vec![snapshot_as_overwrite(&snap, true)],
            make_opts(&shared.opts, Some(cancel.clone())),
        )
        .await?;
        if let Some(held) = summary.lease_refusal() {
            return Err(held);
        }
        if let Some(e) = summary_error(&summary) {
            return Err(CliError::Internal(format!(
                "clearing '{table}' before its sharded snapshot failed: {e}"
            )));
        }
    }
    let mut runs = JoinSet::new();
    let mut first_alone = strategy.first_shard_alone;
    for shard in shards {
        let mut node = if strategy.overwrite {
            snapshot_as_overwrite(&snap, false)
        } else {
            snap.clone()
        };
        let mut opts = make_opts(&shared.opts, Some(cancel.clone()));
        if let Some(spec) = shard {
            node.source.config = spec.0;
            opts.shard = Some(spec.1);
        }
        runs.spawn(async move { crate::runtime::run_local(vec![node], opts).await });
        if first_alone {
            first_alone = false;
            if let Some(joined) = runs.join_next().await {
                let summary =
                    joined.map_err(|e| CliError::Internal(format!("snapshot task: {e}")))??;
                if let Some(held) = summary.lease_refusal() {
                    return Err(held);
                }
                if let Some(e) = summary_error(&summary) {
                    return Err(CliError::Internal(format!(
                        "snapshot of '{table}' failed: {e}"
                    )));
                }
                let mut state = shared.state.lock().await;
                multi_state::mark_shard_done(
                    &mut state,
                    &table,
                    summary_rows(&summary),
                    Utc::now(),
                );
            }
        }
    }
    let mut failure: Option<String> = None;
    while let Some(joined) = runs.join_next().await {
        let outcome = joined.map_err(|e| CliError::Internal(format!("snapshot task: {e}")))?;
        if let Some(held) = outcome.as_ref().ok().and_then(RunSummary::lease_refusal) {
            return Err(held);
        }
        match outcome {
            Ok(summary) => match summary_error(&summary) {
                Some(e) => failure = failure.or(Some(e)),
                None => {
                    let mut state = shared.state.lock().await;
                    multi_state::mark_shard_done(
                        &mut state,
                        &table,
                        summary_rows(&summary),
                        Utc::now(),
                    );
                }
            },
            Err(e) => failure = failure.or(Some(e.to_string())),
        }
    }
    if let Some(e) = failure {
        return Err(CliError::Internal(format!(
            "snapshot of '{table}' failed: {e}"
        )));
    }
    if cancel.is_cancelled() {
        return Ok(false);
    }
    {
        let mut state = shared.state.lock().await;
        multi_state::mark_snapshot_done(&mut state, &table, Utc::now());
    }
    shared.persist().await?;
    // The snapshot is complete: its per-attempt state has served its purpose.
    shared.clear_snapshot_state(&plan, epoch).await;
    tracing::info!(pipeline = %shared.opts.pipeline_name, table = %table, "mirror: snapshot complete; table joins the stream");
    Ok(true)
}

/// The node id of one snapshot attempt of a table: its state key is
/// `{mirror}::{id}::snapshot::{epoch}`.
pub(crate) fn snapshot_node_id(plan_id: &str, epoch: u64) -> String {
    format!("{plan_id}::snapshot::{epoch}")
}

/// The snapshot node rewritten to replace the destination (`write_mode:
/// overwrite`). With `empty`, it reads nothing — an atomic truncate ahead of a
/// sharded snapshot whose ranges then write in the table's own mode.
fn snapshot_as_overwrite(snap: &ExpandedNode, empty: bool) -> ExpandedNode {
    let mut node = snap.clone();
    if let Some(obj) = node.sink.config.as_object_mut() {
        obj.insert("write_mode".into(), json!("overwrite"));
        obj.remove("delete_marker");
        obj.remove("key");
    }
    node.schema = None;
    if empty {
        node.id = format!("{}::clear", node.id);
        let (feed, source) =
            feed::channel(&node.id, Arc::new(feed::EmptySource), Default::default());
        drop(feed);
        node.source_override = Some(crate::dlq_replay::reader::SourceOverride::new(Box::new(
            source,
        )));
    }
    node
}

/// Sinks whose keyed upsert relies on a key constraint in the destination
/// table — a snapshot must create their table keyed, never by an overwrite's
/// keyless first-run swap.
const KEY_CONSTRAINT_SINKS: &[&str] = &["postgres", "mysql", "sqlite", "mssql"];

/// How a table's snapshot writes its destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct SnapshotStrategy {
    /// Atomically empty the destination first (sharded re-snapshot).
    clear_first: bool,
    /// Write the snapshot as an atomic overwrite.
    overwrite: bool,
    /// Run the first range alone (it creates the destination) before the rest.
    first_shard_alone: bool,
}

/// Pick the snapshot's write strategy. A destination that can be replaced
/// atomically is — so a redo or a re-sync leaves no row the source no longer
/// has — except a keyed destination that does not exist yet, which the
/// table's own keyed mode must create (with its key constraint).
fn snapshot_strategy(replaces: bool, missing_keyed: bool, shards: usize) -> SnapshotStrategy {
    if !replaces || missing_keyed {
        return SnapshotStrategy {
            first_shard_alone: missing_keyed && shards > 1,
            ..Default::default()
        };
    }
    if shards <= 1 {
        SnapshotStrategy {
            overwrite: true,
            ..Default::default()
        }
    } else {
        SnapshotStrategy {
            clear_first: true,
            ..Default::default()
        }
    }
}

type ShardRun = Option<(Value, faucet_core::ShardSpec)>;

/// Split a table's snapshot into primary-key ranges when `snapshot.shards`
/// asks for it and the key is a single column the source can shard on.
async fn plan_shards(
    shared: &Shared,
    plan: &TablePlan,
    snap: &ExpandedNode,
    requested: usize,
) -> CliResult<Vec<ShardRun>> {
    if requested <= 1 || plan.key.len() != 1 {
        return Ok(vec![None]);
    }
    let mut config = snap.source.config.clone();
    if let Some(obj) = config.as_object_mut() {
        obj.insert("shard".into(), json!({ "key": plan.key[0] }));
    }
    let source = build_source(&snap.source.kind, config.clone(), &shared.opts.auth, None).await?;
    if !source.is_shardable() {
        return Ok(vec![None]);
    }
    let specs = source.enumerate_shards(requested).await?;
    Ok(specs
        .into_iter()
        .map(|s| Some((config.clone(), s)))
        .collect())
}

/// What one stream cycle did.
#[derive(Default)]
struct CycleResult {
    tables: BTreeMap<String, Result<(), String>>,
    new_tables: BTreeSet<String>,
    source_error: Option<String>,
    /// A table's run was refused by another run's live lease: the mirror
    /// fails as a whole rather than recording a table failure.
    lease_held: Option<String>,
    /// Tables the stream could not resume (no committed position it can
    /// start from): they go back to snapshot, with the reason.
    resnapshot: BTreeMap<String, String>,
    /// Tables dropped from the cycle because their pipeline made no progress
    /// with a full queue, with the reason. They back off, and never count
    /// toward `max_table_failures`.
    stalled: BTreeMap<String, String>,
    /// Tables that finished the cycle having received the stream's final
    /// position: only these have applied it.
    confirmed: BTreeSet<String>,
}

/// Stream every active table for one cycle (one shared stream per group).
async fn run_cycle(
    shared: &Arc<Shared>,
    active: Vec<String>,
    hold: BTreeSet<String>,
    cancel: CancellationToken,
) -> CycleResult {
    let (known, floors) = {
        let state = shared.state.lock().await;
        let floors: Vec<Value> = if shared.tables.cdc_kind == "dynamodb" {
            Vec::new()
        } else {
            state
                .tables
                .values()
                .filter(|t| t.phase == TablePhase::Snapshotting)
                .filter_map(|t| t.position.clone())
                .collect()
        };
        let known: BTreeSet<String> = state.tables.keys().cloned().collect();
        (known, floors)
    };
    let groups = tables::stream_groups(&shared.tables.cdc_kind, &active);
    let mut runs = JoinSet::new();
    for group in groups {
        let shared = shared.clone();
        let known = known.clone();
        let cancel = cancel.clone();
        let floors = floors.clone();
        let hold = hold.clone();
        runs.spawn(async move { run_group(shared, group, known, floors, hold, cancel).await });
    }
    let mut out = CycleResult::default();
    while let Some(joined) = runs.join_next().await {
        match joined {
            Ok(group) => {
                out.tables.extend(group.tables);
                out.new_tables.extend(group.new_tables);
                out.resnapshot.extend(group.resnapshot);
                out.stalled.extend(group.stalled);
                out.confirmed.extend(group.confirmed);
                out.lease_held = out.lease_held.or(group.lease_held);
                if group.source_error.is_some() {
                    out.source_error = group.source_error;
                }
            }
            Err(e) => out.source_error = Some(format!("stream task: {e}")),
        }
    }
    out
}

async fn run_group(
    shared: Arc<Shared>,
    group: Vec<String>,
    known: BTreeSet<String>,
    floors: Vec<Value>,
    hold: BTreeSet<String>,
    cancel: CancellationToken,
) -> CycleResult {
    let mut out = CycleResult::default();
    let source: Arc<dyn Source> = match shared.build_cdc(&group).await {
        Ok(s) => Arc::from(s),
        Err(e) => {
            out.source_error = Some(e.to_string());
            return out;
        }
    };
    // Every table's committed position: one whose pipeline does not open
    // this cycle must still hold the shared stream back, or the stream starts
    // (and confirms) past changes it has not applied.
    let committed = match committed_positions(&shared, &group).await {
        Ok(c) => c,
        Err(e) => {
            out.source_error = Some(e.to_string());
            return out;
        }
    };
    let mut floors = floors;
    let mut feeds = Vec::new();
    let mut runs: JoinSet<(String, Result<(), String>, Option<String>)> = JoinSet::new();
    // Each table pipeline has its own token and handle, so a table that
    // stalls can be stopped (then aborted when it will not) without touching
    // the others.
    let mut tokens: BTreeMap<String, CancellationToken> = BTreeMap::new();
    let mut handles: BTreeMap<String, tokio::task::AbortHandle> = BTreeMap::new();
    let mut streamed = Vec::new();
    for table in &group {
        if hold.contains(table) {
            // In stall backoff: not streamed this cycle, but the stream is
            // held at its committed position so what it still has to apply is
            // not recycled at the source.
            if let Some(position) = committed.get(table) {
                floors.push(position.clone());
            }
            continue;
        }
        let node = shared.plan(table).and_then(|plan| shared.table_node(&plan));
        let mut node = match node {
            Ok(n) => n,
            Err(e) => {
                if let Some(position) = committed.get(table) {
                    floors.push(position.clone());
                }
                out.tables.insert(table.clone(), Err(e.to_string()));
                continue;
            }
        };
        let (feed, channel) = feed::channel(table, source.clone(), shared.live.clone());
        node.source_override = Some(crate::dlq_replay::reader::SourceOverride::new(Box::new(
            channel,
        )));
        feeds.push(feed);
        streamed.push(table.clone());
        let table_cancel = CancellationToken::new();
        tokens.insert(table.clone(), table_cancel.clone());
        let opts = make_opts(&shared.opts, Some(table_cancel));
        let name = table.clone();
        let handle = runs.spawn(async move {
            let (result, held) = match crate::runtime::run_local(vec![node], opts).await {
                Ok(summary) => (
                    summary_error(&summary).map_or(Ok(()), Err),
                    summary.lease_refusal().map(|e| e.to_string()),
                ),
                Err(e @ CliError::LeaseHeld(_)) => (Err(e.to_string()), Some(e.to_string())),
                Err(e) => (Err(e.to_string()), None),
            };
            (name, result, held)
        });
        handles.insert(table.clone(), handle);
    }
    let router = shared.router(&streamed, known);
    let options = DemuxOptions {
        stalled_send: Duration::from_secs(shared.tables.spec.stalled_send_secs),
        pipeline: shared.opts.pipeline_name.clone(),
    };
    let demux = feed::run_demux(
        source,
        feeds,
        router,
        floors,
        committed,
        cancel,
        shared.live.clone(),
        &options,
    )
    .await;
    let stalled: BTreeSet<String> = demux
        .as_ref()
        .map(|d| d.stalled.keys().cloned().collect())
        .unwrap_or_default();
    // A stalled table is stopped at its next page boundary; a sink that is
    // stuck inside a write ignores that, so its task is aborted once the grace
    // passes rather than holding the join forever.
    for table in &stalled {
        if let Some(token) = tokens.get(table) {
            token.cancel();
        }
    }
    let mut grace = (!stalled.is_empty()).then(|| tokio::time::Instant::now() + CYCLE_STOP_GRACE);
    loop {
        let joined = match grace {
            Some(at) => match tokio::time::timeout_at(at, runs.join_next()).await {
                Ok(joined) => joined,
                Err(_) => {
                    for table in &stalled {
                        if let Some(handle) = handles.get(table) {
                            handle.abort();
                        }
                    }
                    grace = None;
                    continue;
                }
            },
            None => runs.join_next().await,
        };
        let Some(joined) = joined else { break };
        match joined {
            Ok((table, result, held)) => {
                out.tables.insert(table, result);
                out.lease_held = out.lease_held.or(held);
            }
            // Only a stalled table's task is ever aborted.
            Err(e) if e.is_cancelled() => {}
            Err(e) => out.source_error = Some(format!("table task: {e}")),
        }
    }
    match demux {
        Ok(d) => {
            out.new_tables = d.new_tables;
            for table in d.resnapshot.keys() {
                out.tables.remove(table);
            }
            out.resnapshot = d.resnapshot;
            for table in d.dead {
                if out.resnapshot.contains_key(&table) {
                    continue;
                }
                out.tables
                    .entry(table)
                    .or_insert_with(|| Err("the table's pipeline stopped".into()));
            }
            // A stalled table's pipeline ended only because its feed was
            // closed: that is not a clean cycle, it is recorded as a stall.
            for table in d.stalled.keys() {
                out.tables.remove(table);
            }
            out.stalled = d.stalled;
            out.confirmed = d
                .reached_final
                .into_iter()
                .filter(|t| matches!(out.tables.get(t), Some(Ok(()))))
                .collect();
        }
        Err(e) => out.source_error = Some(e.to_string()),
    }
    out
}

/// Each of `tables`' last committed stream position: the bookmark in its
/// state key, else its join point (the position its snapshot was taken at).
async fn committed_positions(
    shared: &Shared,
    tables: &[String],
) -> CliResult<BTreeMap<String, Value>> {
    let joins: BTreeMap<String, Value> = {
        let state = shared.state.lock().await;
        tables
            .iter()
            .filter_map(|t| {
                let pos = state.tables.get(t)?.position.clone()?;
                Some((t.clone(), pos))
            })
            .collect()
    };
    let mut out = BTreeMap::new();
    for table in tables {
        let stored = match shared.plan(table) {
            Ok(plan) => shared.store.get(&shared.table_state_key(&plan)).await?,
            Err(_) => None,
        };
        let position = stored
            .and_then(|v| faucet_core::unwrap_state(&v).0)
            .or_else(|| joins.get(table).cloned());
        if let Some(p) = position {
            out.insert(table.clone(), p);
        }
    }
    Ok(out)
}

/// Run a multi-table mirror until SIGTERM (continuous) or until every table is
/// snapshotted and the stream has drained once (one-shot).
pub async fn run_multi(
    cfg: &PipelineConfig,
    compiled: &CompiledReplication,
    opts: ReplicationOptions,
) -> CliResult<()> {
    let tables_cfg = compiled
        .tables
        .clone()
        .ok_or_else(|| CliError::Internal("mirror: not a multi-table mirror".into()))?;
    let state_spec = cfg
        .pipeline
        .state
        .as_ref()
        .ok_or_else(|| CliError::Config("mirror requires a state store".into()))?;
    let store = crate::state::build_state_store(state_spec).await?;
    let marker_key = marker_key(&opts.pipeline_name);
    let marker_lease = crate::pipeline_state::lease::require(
        Arc::clone(&store),
        &marker_key,
        &uuid::Uuid::now_v7().to_string(),
        false,
    )
    .await?;
    let store = Arc::new(crate::executor::LeaseCheckedStateStore {
        inner: store,
        lost: marker_lease.lost(),
    });
    let state = match store.get(&marker_key).await? {
        Some(v) => MirrorState::from_value(v)?,
        None => MirrorState::new(Utc::now()),
    };
    let cdc = cfg
        .pipeline
        .source
        .clone()
        .ok_or_else(|| CliError::Config("mirror requires pipeline.source".into()))?;
    let sink_kind = cfg
        .pipeline
        .sink
        .as_ref()
        .map(|s| s.kind.clone())
        .ok_or_else(|| CliError::Config("mirror requires pipeline.sink".into()))?;
    let shared = Arc::new(Shared {
        cfg: cfg.clone(),
        tables: tables_cfg,
        snapshot: compiled.snapshot_source.clone(),
        cdc,
        sink_kind,
        continuous: compiled.continuous,
        opts,
        store,
        marker_key,
        state: tokio::sync::Mutex::new(state),
        persist_gate: tokio::sync::Mutex::new(()),
        plans: Default::default(),
        live: Default::default(),
    });
    feed::describe();
    let cancel = marker_lease.lost().child_token();
    spawn_cancel_on_signal(cancel.clone());
    drive(shared, cancel).await
}

struct Driver {
    shared: Arc<Shared>,
    cancel: CancellationToken,
    joined: Arc<Notify>,
    snapshots: JoinSet<(String, CliResult<bool>)>,
    running: BTreeSet<String>,
    retry_at: HashMap<String, Instant>,
    warned_lag: BTreeSet<String>,
    /// Tables whose latest snapshot or stream cycle this run failed.
    failed: BTreeMap<String, String>,
    /// Whether a discovery has succeeded in this process. Until it has, a
    /// failing discovery is fatal: there is no table set to keep (R177).
    discovered_this_process: bool,
    /// Tables in stall backoff until the given instant (R173).
    stall_hold: BTreeMap<String, Instant>,
}

impl Driver {
    /// Tables due for a snapshot that can start now (capacity, retry delay).
    fn startable(&self, due: &[String]) -> Vec<String> {
        let now = Instant::now();
        let room = self
            .shared
            .tables
            .concurrency
            .saturating_sub(self.running.len());
        let planned: BTreeSet<String> = self
            .shared
            .plans
            .lock()
            .map(|p| p.keys().cloned().collect())
            .unwrap_or_default();
        due.iter()
            .filter(|t| {
                // A table with no plan (a discovery refused it) waits quietly.
                planned.contains(*t)
                    && !self.running.contains(*t)
                    && self.retry_at.get(*t).is_none_or(|at| *at <= now)
            })
            .take(room)
            .cloned()
            .collect()
    }

    /// Capture positions for, then start, every startable due table. Must run
    /// while no stream cycle is open (see [`prepare_snapshot`]).
    async fn spawn_due(&mut self, due: Vec<String>) -> CliResult<()> {
        for table in self.startable(&due) {
            let prepared = match prepare_snapshot(&self.shared, &table).await {
                Ok(prepared) => prepared,
                Err(e) => {
                    self.on_snapshot(table, Err(e)).await?;
                    continue;
                }
            };
            self.running.insert(table.clone());
            let shared = self.shared.clone();
            let cancel = self.cancel.clone();
            self.snapshots.spawn(async move {
                let r = snapshot_table(shared, table.clone(), prepared, cancel).await;
                (table, r)
            });
        }
        Ok(())
    }

    async fn on_snapshot(&mut self, table: String, result: CliResult<bool>) -> CliResult<()> {
        self.running.remove(&table);
        match result {
            Ok(true) => {
                self.retry_at.remove(&table);
                self.failed.remove(&table);
                self.joined.notify_one();
            }
            Ok(false) => {}
            Err(e @ CliError::LeaseHeld(_)) => return Err(e),
            Err(e) => {
                let msg = e.to_string();
                self.failed.insert(table.clone(), msg.clone());
                tracing::error!(pipeline = %self.shared.opts.pipeline_name, table = %table, error = %msg, "mirror: table snapshot failed");
                let action = {
                    let mut state = self.shared.state.lock().await;
                    multi_state::record_failure(
                        &mut state,
                        &table,
                        &msg,
                        self.shared.tables.spec.max_table_failures,
                        Utc::now(),
                    )
                };
                self.retry_at
                    .insert(table.clone(), Instant::now() + SNAPSHOT_RETRY);
                self.shared.persist().await?;
                self.check_fail(&table, action, &msg)?;
            }
        }
        Ok(())
    }

    fn check_fail(&self, table: &str, action: FailureAction, msg: &str) -> CliResult<()> {
        if action == FailureAction::Paused {
            if self.shared.tables.spec.on_table_error == OnTableError::Fail {
                return Err(CliError::Internal(format!(
                    "mirror: table '{table}' failed {} times: {msg}",
                    self.shared.tables.spec.max_table_failures
                )));
            }
            tracing::warn!(pipeline = %self.shared.opts.pipeline_name, table = %table, error = %msg, "mirror: table paused; the rest of the stream continues");
        }
        Ok(())
    }

    async fn reap_finished(&mut self) -> CliResult<()> {
        while let Some(joined) = self.snapshots.try_join_next() {
            let (table, result) =
                joined.map_err(|e| CliError::Internal(format!("snapshot task: {e}")))?;
            self.on_snapshot(table, result).await?;
        }
        Ok(())
    }

    async fn wait_snapshots(&mut self) -> CliResult<()> {
        while let Some(joined) = self.snapshots.join_next().await {
            let (table, result) =
                joined.map_err(|e| CliError::Internal(format!("snapshot task: {e}")))?;
            self.on_snapshot(table, result).await?;
        }
        Ok(())
    }

    async fn rediscover(&mut self) -> CliResult<DiscoveryDiff> {
        let result = discover(&self.shared).await;
        self.apply_discovery(result).await
    }

    /// Fold a discovery result in. A failing discovery keeps the current table
    /// set only once one discovery has succeeded in this process: at start
    /// there is nothing to keep (the plan cache is empty), so the mirror stops
    /// with the error instead of running on with no plans (R177).
    async fn apply_discovery(
        &mut self,
        result: CliResult<BTreeMap<String, Resolution>>,
    ) -> CliResult<DiscoveryDiff> {
        let resolved = match result {
            Ok(resolved) => resolved,
            Err(e) if !self.discovered_this_process => return Err(e),
            Err(e) => {
                tracing::warn!(pipeline = %self.shared.opts.pipeline_name, error = %e, "mirror: discovery failed; keeping the current table set");
                return Ok(DiscoveryDiff::default());
            }
        };
        let first = !self.discovered_this_process;
        self.discovered_this_process = true;
        let follow = self.shared.tables.spec.new_tables == NewTables::Follow;
        let diff = {
            let mut state = self.shared.state.lock().await;
            reconcile_discovery(&mut state, &resolved, follow, Utc::now())
        };
        for t in &diff.added {
            tracing::info!(pipeline = %self.shared.opts.pipeline_name, table = %t, "mirror: table added");
        }
        for t in diff
            .dropped
            .iter()
            .chain(&diff.refused)
            .chain(&diff.paused)
            .chain(&diff.resnapshotted)
        {
            self.failed.remove(t);
            self.retry_at.remove(t);
        }
        for t in &diff.dropped {
            tracing::warn!(pipeline = %self.shared.opts.pipeline_name, table = %t, "mirror: table dropped at the source; no longer routed (destination left untouched)");
        }
        for t in diff.refused.iter().chain(&diff.paused) {
            let reason = match resolved.get(t) {
                Some(Resolution::Refused(r)) => r.clone(),
                _ => String::new(),
            };
            tracing::error!(pipeline = %self.shared.opts.pipeline_name, table = %t, reason = %reason, "mirror: table refused");
        }
        for t in &diff.resnapshotted {
            tracing::warn!(pipeline = %self.shared.opts.pipeline_name, table = %t, "mirror: destination changed; the table is snapshotted again into its new destination (the old one is left untouched)");
        }
        self.shared.persist().await?;
        if first {
            self.note_destination_uris().await;
        }
        Ok(diff)
    }

    /// Record each live table's redacted destination uri (its sink's
    /// `dataset_uri()`) and warn when it differs from the one recorded: a
    /// moved destination host or a restore onto a new one. Built once per
    /// process, one sink per active table with the snapshot concurrency and a
    /// timeout each; a failure only logs, since sink configuration is static
    /// within a process and later discoveries compare only the keys.
    async fn note_destination_uris(&self) {
        let targets: Vec<(String, TablePlan)> = {
            let state = self.shared.state.lock().await;
            let active = state.in_phase(TablePhase::Active);
            active
                .into_iter()
                .filter_map(|t| self.shared.plan(&t).ok().map(|p| (t, p)))
                .collect()
        };
        if targets.is_empty() {
            return;
        }
        let shared = self.shared.clone();
        let uris: Vec<(String, Option<String>)> = futures::stream::iter(targets)
            .map(|(table, plan)| {
                let shared = shared.clone();
                async move {
                    let built = tokio::time::timeout(
                        DESTINATION_URI_TIMEOUT,
                        crate::registry::build_sink(
                            &shared.sink_kind,
                            plan.sink_config.clone(),
                            &shared.opts.auth,
                        ),
                    )
                    .await;
                    let uri = match built {
                        Ok(Ok(sink)) => {
                            Some(faucet_core::redact_uri_credentials(&sink.dataset_uri()))
                        }
                        Ok(Err(e)) => {
                            tracing::warn!(table = %table, error = %e, "mirror: could not read the destination uri");
                            None
                        }
                        Err(_) => {
                            tracing::warn!(table = %table, "mirror: reading the destination uri timed out");
                            None
                        }
                    };
                    (table, uri)
                }
            })
            .buffer_unordered(self.shared.tables.concurrency.max(1))
            .collect()
            .await;
        let mut changed = false;
        {
            let mut state = self.shared.state.lock().await;
            for (table, uri) in uris {
                let Some(uri) = uri else { continue };
                if let UriChange::Changed { was } =
                    multi_state::note_destination_uri(&mut state, &table, &uri)
                {
                    changed = true;
                    tracing::warn!(
                        pipeline = %self.shared.opts.pipeline_name,
                        table = %table,
                        was = %was,
                        now = %uri,
                        "mirror: the destination's uri changed; the table is not re-snapshotted (a \
                         DNS cutover or a restore moves a uri without changing where the data \
                         belongs). To sync the new location, change the destination keys or \
                         re-snapshot the table"
                    );
                }
            }
        }
        if changed && let Err(e) = self.shared.persist().await {
            tracing::warn!(error = %e, "mirror: recording the destination uri failed");
        }
    }

    async fn apply_cycle(&mut self, result: &CycleResult) -> CliResult<usize> {
        if let Some(held) = &result.lease_held {
            return Err(CliError::LeaseHeld(held.clone()));
        }
        let now = Utc::now();
        let mut ok = 0;
        let mut failures = Vec::new();
        {
            let mut state = self.shared.state.lock().await;
            for (table, reason) in &result.resnapshot {
                tracing::warn!(pipeline = %self.shared.opts.pipeline_name, table = %table, "mirror: {reason}");
                multi_state::mark_resnapshot(&mut state, table, reason, now);
            }
            for (table, r) in &result.tables {
                match r {
                    Ok(()) => {
                        ok += 1;
                        self.failed.remove(table);
                        multi_state::record_success(&mut state, table, now);
                    }
                    Err(msg) => {
                        self.failed.insert(table.clone(), msg.clone());
                        let action = multi_state::record_failure(
                            &mut state,
                            table,
                            msg,
                            self.shared.tables.spec.max_table_failures,
                            now,
                        );
                        failures.push((table.clone(), action, msg.clone()));
                    }
                }
            }
            // A stall is not a failure: it backs the table off and never
            // counts toward `max_table_failures`, so a slow destination does
            // not pause into a re-snapshot.
            for (table, msg) in &result.stalled {
                let stalls = multi_state::record_stall(&mut state, table, msg, now);
                if self.shared.continuous {
                    let wait = multi_state::stall_backoff(stalls);
                    self.stall_hold.insert(table.clone(), Instant::now() + wait);
                    tracing::warn!(pipeline = %self.shared.opts.pipeline_name, table = %table, stalls, backoff_secs = wait.as_secs(), "mirror: table stalled; it is retried from its committed position after the backoff");
                } else {
                    self.failed.insert(table.clone(), msg.clone());
                }
            }
            // Only a table whose pipeline received the stream's final position
            // and finished cleanly has applied it.
            multi_state::confirm_tables(&mut state, &result.confirmed, now);
            for table in &result.confirmed {
                self.stall_hold.remove(table);
            }
        }
        self.shared.persist().await?;
        for (table, action, msg) in failures {
            tracing::warn!(pipeline = %self.shared.opts.pipeline_name, table = %table, error = %msg, "mirror: table cycle failed");
            self.check_fail(&table, action, &msg)?;
        }
        let live: BTreeMap<String, feed::TableLive> = self
            .shared
            .live
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let lagging = {
            let state = self.shared.state.lock().await;
            multi_state::lagging(&state, &live, self.shared.tables.spec.lag_warning_secs)
        };
        let lagging_names: BTreeSet<String> = lagging.iter().map(|(n, _)| n.clone()).collect();
        for (table, secs) in lagging {
            if self.warned_lag.insert(table.clone()) {
                tracing::warn!(pipeline = %self.shared.opts.pipeline_name, table = %table, lag_secs = secs, "mirror: table is lagging and holds the shared stream's resume position back");
            }
        }
        self.warned_lag.retain(|t| lagging_names.contains(t));
        Ok(ok)
    }

    /// Tables currently in stall backoff (expired holds are dropped).
    fn held(&mut self) -> BTreeSet<String> {
        let now = Instant::now();
        self.stall_hold.retain(|_, until| *until > now);
        self.stall_hold.keys().cloned().collect()
    }
}

/// Whether a stream cycle counts as failed for backoff: its source failed, any
/// table failed or stalled, or no table succeeded. The surviving tables then
/// reconnect from their committed positions after the backoff instead of the
/// stream restarting at once into the same failure.
fn cycle_failed(cycle: &CycleResult, ok: usize) -> bool {
    cycle.source_error.is_some()
        || (ok == 0 && !cycle.tables.is_empty())
        || cycle.tables.values().any(Result::is_err)
        || !cycle.stalled.is_empty()
}

/// Whether a discovery changed a table the open stream cycle is routing: its
/// pipeline would keep running for a table that is dropped, refused, paused or
/// sent back to snapshot, so the cycle is cancelled once and the next one
/// recomputes its tables from the marker (R175).
fn cycle_must_restart(diff: &DiscoveryDiff, active: &BTreeSet<String>) -> bool {
    diff.dropped
        .iter()
        .chain(&diff.refused)
        .chain(&diff.paused)
        .chain(&diff.resnapshotted)
        .any(|t| active.contains(t))
}

/// Aborts a helper task when the cycle (or the whole mirror future) ends.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How long a stream cycle gets to stop at a page boundary and flush before
/// the driver gives up on it.
const CYCLE_STOP_GRACE: Duration = Duration::from_secs(30);

/// How long building one destination sink to read its uri may take.
const DESTINATION_URI_TIMEOUT: Duration = Duration::from_secs(30);

/// Stop a running stream cycle cooperatively before the driver propagates an
/// error: cancel its token and wait (bounded) for the table pipelines to
/// flush, instead of dropping them mid-write.
async fn stop_cycle<T>(cancel: &CancellationToken, task: &mut AbortOnDrop<T>) {
    cancel.cancel();
    let _ = tokio::time::timeout(CYCLE_STOP_GRACE, &mut task.0).await;
}

#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
async fn drive(shared: Arc<Shared>, cancel: CancellationToken) -> CliResult<()> {
    let mut d = Driver {
        shared,
        cancel,
        joined: Arc::new(Notify::new()),
        snapshots: JoinSet::new(),
        running: BTreeSet::new(),
        retry_at: HashMap::new(),
        warned_lag: BTreeSet::new(),
        failed: BTreeMap::new(),
        discovered_this_process: false,
        stall_hold: BTreeMap::new(),
    };
    {
        let resumed = resume_paused(&mut *d.shared.state.lock().await, Utc::now());
        if !resumed.is_empty() {
            tracing::info!(tables = ?resumed, "mirror: retrying paused tables on start");
            d.shared.persist().await?;
        }
    }
    let interval = d.shared.tables.spec.discover_interval_secs;
    let continuous = d.shared.continuous;
    let retry_paused = if continuous {
        d.shared.tables.spec.retry_paused_secs
    } else {
        0
    };
    let mut rediscover = true;
    let mut next_discovery = Instant::now();
    let mut backoff = Duration::from_secs(1);
    const MAX_BACKOFF: Duration = Duration::from_secs(60);

    let result: CliResult<()> = async {
        loop {
            if d.cancel.is_cancelled() {
                break;
            }
            if rediscover || (interval > 0 && Instant::now() >= next_discovery) {
                let _ = d.rediscover().await?;
                rediscover = false;
                next_discovery = Instant::now() + Duration::from_secs(interval.max(1));
            }
            d.reap_finished().await?;
            let due = {
                let state = d.shared.state.lock().await;
                due_for_snapshot(&state, retry_paused, Utc::now())
            };
            d.spawn_due(due.clone()).await?;

            if !continuous && (!d.snapshots.is_empty() || !due.is_empty()) {
                if d.snapshots.is_empty() {
                    let wait = d
                        .retry_at
                        .values()
                        .min()
                        .map(|at| at.saturating_duration_since(Instant::now()))
                        .unwrap_or(Duration::from_secs(1));
                    tokio::select! {
                        biased;
                        _ = d.cancel.cancelled() => break,
                        _ = tokio::time::sleep(wait) => {}
                    }
                } else {
                    d.wait_snapshots().await?;
                }
                continue;
            }

            let active = d.shared.state.lock().await.in_phase(TablePhase::Active);
            let hold = d.held();
            let streamable = active.iter().filter(|t| !hold.contains(*t)).count();
            if streamable > 0 {
                let active_names: BTreeSet<String> = active.iter().cloned().collect();
                let cycle_cancel = d.cancel.child_token();
                let ticker = {
                    let shared = d.shared.clone();
                    tokio::spawn(async move {
                        loop {
                            tokio::time::sleep(PROGRESS_INTERVAL).await;
                            if let Err(e) = shared.persist().await {
                                tracing::warn!(error = %e, "mirror: progress write failed");
                            }
                        }
                    })
                };
                let _ticker = AbortOnDrop(ticker);
                let mut cycle_task = AbortOnDrop({
                    let shared = d.shared.clone();
                    let token = cycle_cancel.clone();
                    tokio::spawn(async move { run_cycle(&shared, active, hold, token).await })
                });
                // While the stream runs the driver keeps discovering and
                // snapshotting; a table whose snapshot completes ends the cycle
                // so the next one streams it too.
                let cycle = loop {
                    let tick = if continuous {
                        let at = if interval > 0 {
                            next_discovery.min(Instant::now() + HOUSEKEEPING)
                        } else {
                            Instant::now() + HOUSEKEEPING
                        };
                        Some(tokio::time::Instant::from_std(at))
                    } else {
                        None
                    };
                    tokio::select! {
                        joined = &mut cycle_task.0 => {
                            break joined.map_err(|e| CliError::Internal(format!("stream cycle: {e}")))?;
                        }
                        _ = d.joined.notified() => cycle_cancel.cancel(),
                        Some(joined) = d.snapshots.join_next(), if !d.snapshots.is_empty() => {
                            let handled = match joined {
                                Ok((table, result)) => d.on_snapshot(table, result).await,
                                Err(e) => Err(CliError::Internal(format!("snapshot task: {e}"))),
                            };
                            if let Err(e) = handled {
                                stop_cycle(&cycle_cancel, &mut cycle_task).await;
                                return Err(e);
                            }
                        }
                        _ = async { tokio::time::sleep_until(tick.unwrap_or_else(tokio::time::Instant::now)).await }, if tick.is_some() => {
                            if interval > 0 && Instant::now() >= next_discovery {
                                match d.rediscover().await {
                                    Ok(diff) => {
                                        if cycle_must_restart(&diff, &active_names) {
                                            tracing::info!(pipeline = %d.shared.opts.pipeline_name, "mirror: a table the open stream cycle routes was dropped, refused, paused or sent back to snapshot; restarting the stream without it");
                                            cycle_cancel.cancel();
                                        }
                                    }
                                    Err(e) => {
                                        stop_cycle(&cycle_cancel, &mut cycle_task).await;
                                        return Err(e);
                                    }
                                }
                                next_discovery = Instant::now() + Duration::from_secs(interval.max(1));
                            }
                            let due = {
                                let state = d.shared.state.lock().await;
                                due_for_snapshot(&state, retry_paused, Utc::now())
                            };
                            if !d.startable(&due).is_empty() {
                                cycle_cancel.cancel();
                            }
                        }
                    }
                };
                let interrupted = cycle_cancel.is_cancelled();
                drop(_ticker);
                let ok = d.apply_cycle(&cycle).await?;
                if !cycle.new_tables.is_empty() {
                    tracing::info!(pipeline = %d.shared.opts.pipeline_name, tables = ?cycle.new_tables, "mirror: new tables seen on the stream; re-discovering");
                    rediscover = true;
                }
                // Any table that failed or stalled makes the cycle a failure
                // for backoff: the survivors reconnect from their committed
                // positions after it (no loss), instead of the stream
                // restarting at once into the same failure.
                let failed = cycle_failed(&cycle, ok);
                if let Some(e) = &cycle.source_error {
                    if !continuous {
                        return Err(CliError::Internal(format!("mirror CDC phase failed: {e}")));
                    }
                    tracing::warn!(pipeline = %d.shared.opts.pipeline_name, error = %e, backoff_secs = backoff.as_secs(), "mirror: stream cycle failed; resuming from the tables' positions after backoff");
                }
                if failed && continuous {
                    tokio::select! {
                        biased;
                        _ = d.cancel.cancelled() => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                } else {
                    backoff = Duration::from_secs(1);
                }
                if !continuous && !interrupted && !rediscover && d.snapshots.is_empty() {
                    let due = {
                        let state = d.shared.state.lock().await;
                        due_for_snapshot(&state, retry_paused, Utc::now())
                    };
                    if due.is_empty() {
                        break;
                    }
                }
            } else if !active.is_empty() {
                // Every active table is in stall backoff: wait for the first to
                // come out of it (or for anything else that needs the driver).
                let wait = d
                    .stall_hold
                    .values()
                    .min()
                    .map(|at| at.saturating_duration_since(Instant::now()))
                    .unwrap_or(Duration::from_secs(1));
                tokio::select! {
                    biased;
                    _ = d.cancel.cancelled() => break,
                    _ = d.joined.notified() => {}
                    _ = tokio::time::sleep(wait.max(Duration::from_millis(100))) => {}
                }
            } else if !d.snapshots.is_empty() {
                tokio::select! {
                    biased;
                    _ = d.cancel.cancelled() => break,
                    _ = d.joined.notified() => {}
                    Some(joined) = d.snapshots.join_next() => {
                        let (table, result) = joined
                            .map_err(|e| CliError::Internal(format!("snapshot task: {e}")))?;
                        d.on_snapshot(table, result).await?;
                    }
                }
            } else {
                if !continuous {
                    break;
                }
                let wait = if interval > 0 {
                    next_discovery.saturating_duration_since(Instant::now())
                } else {
                    Duration::from_secs(60)
                };
                tokio::select! {
                    biased;
                    _ = d.cancel.cancelled() => break,
                    _ = tokio::time::sleep(wait.max(Duration::from_millis(100))) => {}
                }
            }
        }
        Ok(())
    }
    .await;
    d.cancel.cancel();
    let drained = d.wait_snapshots().await;
    d.shared.persist().await?;
    result.and(drained)?;
    if continuous {
        return Ok(());
    }
    one_shot_outcome(&d.failed)
}

/// A one-shot mirror that ends with a table whose latest snapshot or stream
/// cycle failed has not mirrored it, so it fails rather than exiting clean.
fn one_shot_outcome(failed: &BTreeMap<String, String>) -> CliResult<()> {
    if failed.is_empty() {
        return Ok(());
    }
    let detail: Vec<String> = failed.iter().map(|(t, e)| format!("{t}: {e}")).collect();
    Err(CliError::Internal(format!(
        "mirror: {} table(s) did not complete this run — {}",
        failed.len(),
        detail.join("; ")
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::compiled::CompiledReplication;
    use faucet_core::MemoryStateStore;

    const MIRROR: &str = r#"
version: 1
name: m
pipeline:
  source: { type: postgres-cdc, config: { connection_url: "postgres://x", slot_name: s, publication_name: p } }
  sink:   { type: postgres, config: { connection_url: "postgres://y", table_name: t, column_mapping: auto_map, write_mode: upsert, key: [id] } }
  state:  { type: file, config: { path: ./st } }
replication:
  mode: snapshot_then_cdc
  snapshot:
    source: { type: postgres, config: { connection_url: "postgres://x", query: "SELECT 1" } }
  tables:
    include: ["*"]
"#;

    fn shared_over(store: Arc<dyn StateStore>) -> Arc<Shared> {
        let cfg = crate::config::parse_with_extension(MIRROR, "yaml").unwrap();
        let compiled =
            CompiledReplication::compile(cfg.replication.as_ref().unwrap(), &cfg).unwrap();
        let opts = ReplicationOptions {
            pipeline_name: "m".into(),
            execution: None,
            auth: Default::default(),
            clock: Utc::now().fixed_offset(),
            resilience: None,
            sla: None,
            reconcile: None,
            verify: None,
            rollback: None,
            usage: crate::usage::UsageOptions::from_spec(None, None).unwrap(),
            budget: None,
            #[cfg(feature = "notify")]
            notifier: None,
            #[cfg(feature = "catalog")]
            catalog: None,
        };
        Arc::new(Shared {
            cdc: cfg.pipeline.source.clone().unwrap(),
            snapshot: compiled.snapshot_source.clone(),
            tables: compiled.tables.clone().unwrap(),
            sink_kind: "postgres".into(),
            continuous: true,
            cfg,
            opts,
            store,
            marker_key: marker_key("m"),
            state: tokio::sync::Mutex::new(MirrorState::new(Utc::now())),
            persist_gate: tokio::sync::Mutex::new(()),
            plans: Default::default(),
            live: Default::default(),
        })
    }

    fn driver_over(shared: Arc<Shared>) -> Driver {
        Driver {
            shared,
            cancel: CancellationToken::new(),
            joined: Arc::new(Notify::new()),
            snapshots: JoinSet::new(),
            running: BTreeSet::new(),
            retry_at: HashMap::new(),
            warned_lag: BTreeSet::new(),
            failed: BTreeMap::new(),
            discovered_this_process: false,
            stall_hold: BTreeMap::new(),
        }
    }

    fn plan_of(name: &str) -> Resolution {
        Resolution::Mirror(Box::new(TablePlan {
            name: name.into(),
            id: name.into(),
            key: vec!["id".into()],
            write_mode: "upsert".into(),
            sink_config: json!({"table_name": name}),
            snapshot_config: json!({}),
            schema_drift: None,
            estimated_rows: None,
            destination: tables::DestinationId::of("postgres", &json!({"table_name": name})),
        }))
    }

    /// R177: the first discovery of a process that fails is fatal (there is no
    /// table set to keep); after one success a failure keeps the set.
    #[tokio::test]
    async fn a_failed_first_discovery_is_fatal_and_a_later_one_keeps_the_set() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let shared = shared_over(store);
        // A marker that already recorded a discovery (an earlier process).
        shared.state.lock().await.discovered_at = Some(Utc::now());
        let mut d = driver_over(shared.clone());
        let err = d
            .apply_discovery(Err(CliError::Internal("catalog down".into())))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("catalog down"), "{err}");
        assert!(!d.discovered_this_process);

        let resolved: BTreeMap<String, Resolution> = [("a".to_string(), plan_of("a"))].into();
        let diff = d.apply_discovery(Ok(resolved)).await.unwrap();
        assert_eq!(diff.added, vec!["a".to_string()], "followed as a new table");
        assert!(d.discovered_this_process);

        // R220: a discovery that fails afterwards changes no table's phase.
        if let Some(t) = shared.state.lock().await.tables.get_mut("a") {
            t.phase = TablePhase::Active;
        }
        let before = shared.state.lock().await.tables.clone();
        let diff = d
            .apply_discovery(Err(CliError::Internal("blip".into())))
            .await
            .unwrap();
        assert_eq!(diff, DiscoveryDiff::default());
        assert_eq!(shared.state.lock().await.tables, before);
    }

    /// C-L6: a snapshot whose table a discovery removed from the plan cache is
    /// skipped quietly instead of failing.
    #[tokio::test]
    async fn a_snapshot_for_a_pruned_plan_is_skipped_not_failed() {
        let shared = shared_over(Arc::new(MemoryStateStore::new()));
        let prepared = Prepared {
            shards: Vec::new(),
            epoch: 1,
        };
        let out = snapshot_table(shared, "gone".into(), prepared, CancellationToken::new())
            .await
            .unwrap();
        assert!(!out);
    }

    /// C-M2: a cycle that ends Ok for a table discovery paused meanwhile does
    /// not clear the pause reason.
    #[tokio::test]
    async fn apply_cycle_keeps_the_reason_of_a_table_paused_during_the_cycle() {
        let shared = shared_over(Arc::new(MemoryStateStore::new()));
        {
            let mut state = shared.state.lock().await;
            multi_state::reconcile_discovery(
                &mut state,
                &[("a".to_string(), plan_of("a"))].into(),
                true,
                Utc::now(),
            );
            state.tables.get_mut("a").unwrap().phase = TablePhase::Active;
            multi_state::reconcile_discovery(
                &mut state,
                &[("a".to_string(), Resolution::Refused("lost its key".into()))].into(),
                true,
                Utc::now(),
            );
        }
        let mut d = driver_over(shared.clone());
        let result = CycleResult {
            tables: [("a".to_string(), Ok(()))].into(),
            confirmed: ["a".to_string()].into(),
            ..CycleResult::default()
        };
        let _ = d.apply_cycle(&result).await;
        let state = shared.state.lock().await;
        assert_eq!(state.tables["a"].phase, TablePhase::Paused);
        assert_eq!(
            state.tables["a"].last_error.as_deref(),
            Some("lost its key")
        );
        assert_eq!(state.tables["a"].last_applied_at, None);
    }

    /// R220: the plan cache holds only what the latest discovery accepted, and
    /// a table with no plan is never started.
    #[tokio::test]
    async fn a_table_with_no_plan_is_not_started() {
        let shared = shared_over(Arc::new(MemoryStateStore::new()));
        {
            let mut plans = shared.plans.lock().unwrap();
            if let Resolution::Mirror(p) = plan_of("a") {
                plans.insert("a".into(), *p);
            }
        }
        let d = driver_over(shared.clone());
        let due = vec!["a".to_string(), "refused".to_string()];
        assert_eq!(d.startable(&due), vec!["a".to_string()]);
    }

    /// R219: only a source that can resume an interrupted read keeps its epoch.
    #[test]
    fn snapshot_sources_that_resume_midway_are_recognised() {
        assert!(!snapshot_resumes_midway(
            "postgres",
            &json!({"query": "SELECT 1"})
        ));
        assert!(snapshot_resumes_midway(
            "postgres",
            &json!({"query": "SELECT 1", "replication": {"type": "incremental", "column": "id"}})
        ));
        assert!(snapshot_resumes_midway(
            "dynamodb",
            &json!({"table_name": "t"})
        ));
        assert!(snapshot_resumes_midway(
            "dynamodb",
            &json!({"mode": "scan"})
        ));
        assert!(!snapshot_resumes_midway(
            "dynamodb",
            &json!({"mode": "query"})
        ));
        assert_eq!(snapshot_node_id("orders", 3), "orders::snapshot::3");
    }

    /// R171: a replacing destination that holds (or held) data is read whole.
    #[test]
    fn a_served_replacing_destination_is_snapshotted_as_one_overwrite() {
        // requested 4 ranges:
        assert_eq!(effective_shards(true, true, false, 4), 1, "served before");
        assert_eq!(
            effective_shards(true, false, true, 4),
            1,
            "already populated"
        );
        assert_eq!(
            effective_shards(true, false, false, 4),
            4,
            "nothing to lose"
        );
        assert_eq!(
            effective_shards(false, true, true, 4),
            4,
            "append / upsert sinks shard"
        );
    }

    /// R175: only a change to a table the open cycle routes restarts it.
    #[test]
    fn a_cycle_restarts_only_for_a_change_to_a_table_it_routes() {
        let active: BTreeSet<String> = ["a".to_string(), "b".to_string()].into();
        let mut diff = DiscoveryDiff::default();
        assert!(!cycle_must_restart(&diff, &active));
        diff.dropped = vec!["zz".into()];
        assert!(!cycle_must_restart(&diff, &active));
        for field in 0..4 {
            let mut diff = DiscoveryDiff::default();
            let names = vec!["b".to_string()];
            match field {
                0 => diff.dropped = names,
                1 => diff.refused = names,
                2 => diff.paused = names,
                _ => diff.resnapshotted = names,
            }
            assert!(cycle_must_restart(&diff, &active), "field {field}");
        }
        // A table that was only added never restarts the cycle.
        let added = DiscoveryDiff {
            added: vec!["a".into()],
            ..Default::default()
        };
        assert!(!cycle_must_restart(&added, &active));
    }

    /// R173: a failed or stalled table makes the cycle a failure for backoff.
    #[test]
    fn a_cycle_with_any_failed_or_stalled_table_backs_off() {
        let mut cycle = CycleResult::default();
        assert!(!cycle_failed(&cycle, 0));
        cycle.tables.insert("a".into(), Ok(()));
        assert!(!cycle_failed(&cycle, 1));
        cycle.tables.insert("b".into(), Err("boom".into()));
        assert!(cycle_failed(&cycle, 1), "one table failed, one succeeded");
        cycle.tables.remove("b");
        cycle.stalled.insert("c".into(), "no progress".into());
        assert!(cycle_failed(&cycle, 1), "a stall backs off too");
        cycle.stalled.clear();
        cycle.source_error = Some("stream broke".into());
        assert!(cycle_failed(&cycle, 1));
    }

    /// R174: two marker writes cannot finish out of order: the second waits for
    /// the first, so the stored marker is always the newest one.
    #[tokio::test]
    #[allow(clippy::disallowed_methods)] // a real short delay stands in for a slow store
    async fn marker_writes_are_stored_in_the_order_they_were_serialised() {
        struct SlowFirst {
            inner: MemoryStateStore,
            puts: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl StateStore for SlowFirst {
            async fn get(&self, key: &str) -> Result<Option<Value>, faucet_core::FaucetError> {
                self.inner.get(key).await
            }
            async fn put(&self, key: &str, value: &Value) -> Result<(), faucet_core::FaucetError> {
                if self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                self.inner.put(key, value).await
            }
            async fn delete(&self, key: &str) -> Result<(), faucet_core::FaucetError> {
                self.inner.delete(key).await
            }
        }
        let store = Arc::new(SlowFirst {
            inner: MemoryStateStore::new(),
            puts: Default::default(),
        });
        let shared = shared_over(store.clone());
        shared.state.lock().await.tables.insert(
            "a".into(),
            crate::replication::multi_state::TableState::new_for_tests(TablePhase::Pending),
        );
        let first = {
            let shared = shared.clone();
            tokio::spawn(async move { shared.persist().await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        shared.state.lock().await.tables.get_mut("a").unwrap().phase = TablePhase::Active;
        shared.persist().await.unwrap();
        first.await.unwrap().unwrap();
        let stored =
            MirrorState::from_value(store.get(&shared.marker_key).await.unwrap().unwrap()).unwrap();
        assert_eq!(
            stored.tables["a"].phase,
            TablePhase::Active,
            "the newest marker wins"
        );
    }

    /// R174: a marker write after the lease was lost is refused.
    #[tokio::test]
    async fn a_lost_lease_refuses_the_marker_write() {
        let lost = CancellationToken::new();
        let store: Arc<dyn StateStore> = Arc::new(crate::executor::LeaseCheckedStateStore {
            inner: Arc::new(MemoryStateStore::new()),
            lost: lost.clone(),
        });
        let shared = shared_over(store);
        shared.persist().await.unwrap();
        lost.cancel();
        let err = shared.persist().await.unwrap_err();
        assert!(err.to_string().contains("lease"), "{err}");
    }

    #[test]
    fn snapshots_replace_the_destination_and_clearing_reads_nothing() {
        let cfg = crate::config::parse_with_extension(
            r#"
version: 1
name: m
pipeline:
  source: { type: postgres, config: { connection_url: "postgres://x", query: "SELECT 1" } }
  sink:   { type: postgres, config: { connection_url: "postgres://y", table_name: t, column_mapping: auto_map, write_mode: upsert, key: [id], delete_marker: { field: __op, values: [d] } } }
  schema: { on_drift: evolve }
"#,
            "yaml",
        )
        .unwrap();
        let snap = expand(&cfg).unwrap().remove(0);
        let whole = snapshot_as_overwrite(&snap, false);
        assert_eq!(whole.sink.config["write_mode"], "overwrite");
        assert!(whole.sink.config.get("delete_marker").is_none());
        assert!(whole.sink.config.get("key").is_none());
        assert!(whole.schema.is_none());
        assert!(whole.source_override.is_none());
        let clear = snapshot_as_overwrite(&snap, true);
        assert!(clear.id.ends_with("::clear"));
        assert!(clear.source_override.is_some());
    }

    #[test]
    fn a_one_shot_run_fails_while_a_table_did_not_complete() {
        assert!(one_shot_outcome(&BTreeMap::new()).is_ok());
        let failed = BTreeMap::from([
            ("shop.a".to_string(), "boom".to_string()),
            ("shop.b".to_string(), "bang".to_string()),
        ]);
        let err = one_shot_outcome(&failed).unwrap_err().to_string();
        assert!(
            err.contains("2 table(s)")
                && err.contains("shop.a: boom")
                && err.contains("shop.b: bang"),
            "{err}"
        );
    }

    /// A driver error stops the running cycle through its token, giving it
    /// time to flush, before the task is dropped (#789 CLI-87).
    #[tokio::test]
    async fn a_driver_error_cancels_the_cycle_before_dropping_it() {
        let cancel = CancellationToken::new();
        let seen = cancel.clone();
        let flushed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let f = flushed.clone();
        let mut task = AbortOnDrop(tokio::spawn(async move {
            seen.cancelled().await;
            f.store(true, std::sync::atomic::Ordering::SeqCst);
        }));
        stop_cycle(&cancel, &mut task).await;
        assert!(flushed.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn snapshot_strategies() {
        let s = |r, m, n| snapshot_strategy(r, m, n);
        assert_eq!(
            s(true, false, 1),
            SnapshotStrategy {
                overwrite: true,
                ..Default::default()
            }
        );
        assert_eq!(
            s(true, false, 4),
            SnapshotStrategy {
                clear_first: true,
                ..Default::default()
            }
        );
        assert_eq!(s(true, true, 1), SnapshotStrategy::default());
        assert_eq!(
            s(true, true, 4),
            SnapshotStrategy {
                first_shard_alone: true,
                ..Default::default()
            }
        );
        assert_eq!(s(false, false, 4), SnapshotStrategy::default());
        assert_eq!(s(false, true, 1), SnapshotStrategy::default());
    }

    #[test]
    fn summaries_fold_rows_and_errors() {
        let ok = RunSummary {
            invocations: vec![crate::executor::InvocationOutcome {
                row_id: "t".into(),
                parent_record_key: None,
                run_id: None,
                records_written: 4,
                error: None,
                error_kind: None,
                metrics: None,
                usage: None,
                policy_denial: None,
                dataset: None,
            }],
        };
        assert_eq!(summary_rows(&ok), 4);
        assert_eq!(summary_error(&ok), None);
        let mut bad = ok;
        bad.invocations[0].error = Some("boom".into());
        assert_eq!(summary_error(&bad), Some("boom".into()));
    }

    #[tokio::test]
    async fn a_readback_with_a_row_is_populated_and_an_empty_one_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let full = dir.path().join("full.jsonl");
        std::fs::write(&full, "{\"id\":1}\n").unwrap();
        let empty = dir.path().join("empty.jsonl");
        std::fs::write(&empty, "").unwrap();
        let auth = AuthCatalog::new();
        let cfg = |p: &std::path::Path| serde_json::json!({ "path": p.to_str().unwrap() });
        assert!(readback_populated("file", cfg(&full), &auth).await);
        assert!(!readback_populated("file", cfg(&empty), &auth).await);
    }

    #[tokio::test]
    async fn a_readback_that_cannot_be_built_or_read_counts_as_populated() {
        let auth = AuthCatalog::new();
        // An unknown connector kind cannot be built.
        assert!(readback_populated("no-such-kind", serde_json::json!({}), &auth).await);
        // A path that does not exist fails to build or to read.
        let missing = serde_json::json!({ "path": "/nonexistent-faucet-dir/none.jsonl" });
        assert!(readback_populated("file", missing, &auth).await);
    }
}
