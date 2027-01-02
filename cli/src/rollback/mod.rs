//! `faucet rollback` — undo a run (#706).
//!
//! A run is undoable when the config carries a `rollback:` block: the
//! executor stamps a run-id column (`metadata_columns`), hands the sink a
//! [`RollbackWriteSpec`] so it
//! journals before-images / keeps the replaced table, and writes a
//! [`RunMarker`] (the bookmark and exactly-once token *before* the run) into
//! the row's state store. `faucet rollback --run <id>` then asks the sink to
//! undo the run per its write mode and rewinds the bookmark and watermark, so
//! the next run re-reads exactly what was undone.
//!
//! Undo is per dataset and all-or-nothing per dataset. A key a later run
//! changed since is a **conflict**: the whole dataset is left untouched unless
//! `--force`.

pub mod spec;
pub mod state;

pub use spec::RollbackSpec;
pub use state::{RunIndex, RunMarker, UndoProgress, UndoRequest};

use crate::auth_catalog::AuthCatalog;
use crate::config::PipelineConfig;
use crate::error::{CliError, CliResult};
use crate::expand::{ExpandedNode, NodeRole, expand};
use crate::registry::build_sink;
use crate::state::build_state_store;
use chrono::{DateTime, FixedOffset, Utc};
use faucet_core::rollback::{RollbackMode, RollbackOptions, RollbackOutcome, RollbackWriteSpec};
use faucet_core::{DeliveryMode, MetadataColumn, MetadataColumnsSpec, Sink, StateStore, WriteMode};
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

/// Whether a sink configured this way can undo a run — its declared
/// `rollback` capability (the SQL sinks need column mapping).
pub fn sink_supports_rollback(kind: &str, config: &Value) -> bool {
    crate::registry::sink_capabilities(kind, config).rollback()
}

/// The run-id column the metadata decorator stamps for `spec`
/// (`{prefix}_run_id`, default `_faucet_run_id`).
pub fn run_id_column(meta: Option<&MetadataColumnsSpec>) -> String {
    let prefix = meta
        .map(|m| m.prefix.as_str())
        .filter(|p| !p.trim().is_empty())
        .unwrap_or("_faucet");
    format!("{prefix}_{}", MetadataColumn::RunId.suffix())
}

/// The metadata-columns policy a rollback-enabled run needs: the config's own,
/// with `run_id` added when it is missing (or a `[run_id]`-only block when the
/// config has none). An explicitly disabled block is left alone — the
/// expand-time gate reports that.
pub fn ensure_run_id_column(meta: Option<&MetadataColumnsSpec>) -> MetadataColumnsSpec {
    match meta {
        None => MetadataColumnsSpec {
            columns: vec![MetadataColumn::RunId],
            ..MetadataColumnsSpec::default()
        },
        Some(m) => {
            let mut m = m.clone();
            // An empty list means the default set, which includes run_id.
            if !m.columns.is_empty() && !m.columns.contains(&MetadataColumn::RunId) {
                m.columns.push(MetadataColumn::RunId);
            }
            m
        }
    }
}

/// The write mode a sink config declares (`append` when absent).
pub fn write_mode_of(sink_cfg: &Value) -> WriteMode {
    match sink_cfg.get("write_mode").and_then(Value::as_str) {
        Some("upsert") => WriteMode::Upsert,
        Some("delete") => WriteMode::Delete,
        Some("overwrite") => WriteMode::Overwrite,
        _ => WriteMode::Append,
    }
}

/// Put the per-run rollback settings into a sink config's flattened
/// `WriteSpec` (the `rollback` key).
pub fn inject_write_spec(sink_cfg: &mut Value, spec: &RollbackSpec, run_id: &str, column: &str) {
    if let Value::Object(m) = sink_cfg {
        let ws = RollbackWriteSpec {
            run_id: run_id.to_string(),
            run_id_column: column.to_string(),
            journal: spec.journal,
            keep_previous: spec.keep_previous,
        };
        m.insert(
            "rollback".into(),
            serde_json::to_value(ws).unwrap_or(Value::Null),
        );
    }
}

/// [`prepare`] behind a heap allocation, built in its own never-inlined
/// frame (see the executor's `boxed_run_one_invocation`).
#[inline(never)]
pub fn prepare_boxed<'a>(
    store: &'a dyn StateStore,
    sink: &'a dyn Sink,
    marker: RunMarker,
    retain: usize,
) -> futures::future::BoxFuture<'a, CliResult<()>> {
    Box::pin(prepare(store, sink, marker, retain))
}

/// Write the pre-run marker for `marker.run_id` and add it to the retained
/// set. Reads the bookmark before the run (and the exactly-once token, when
/// the row is exactly-once) off the live store / sink, and drops the journals
/// of runs [`finish`] pruned. The retained set is trimmed to `retain` only
/// after a successful run ([`finish`]), so a failing run never evicts an
/// undoable one; until then it is capped at `2 * retain + 1`. Never fails the
/// run: a marker that could not be written is logged and the run proceeds —
/// it is then simply not undoable.
#[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
pub async fn prepare(
    store: &dyn StateStore,
    sink: &dyn Sink,
    mut marker: RunMarker,
    retain: usize,
) -> CliResult<()> {
    marker.bookmark_before = store.get(&marker.state_key).await?;
    if marker.delivery == DeliveryMode::ExactlyOnce {
        marker.token_before = sink.last_committed_token(&marker.state_key).await?;
    }
    let mk = state::marker_key(&marker.state_key, &marker.run_id);
    store
        .put(
            &mk,
            &serde_json::to_value(&marker)
                .map_err(|e| CliError::Internal(format!("rollback marker: {e}")))?,
        )
        .await?;
    let ik = state::index_key(&marker.state_key);
    let mut index = RunIndex::decode(store.get(&ik).await?.as_ref());
    let mut forget = std::mem::take(&mut index.forget);
    let evicted = index.push(&marker.run_id, retain.max(1) * 2 + 1);
    for old in &evicted {
        drop_marker(store, &marker.state_key, old).await;
    }
    forget.extend(evicted);
    for old in forget {
        if let Err(e) = sink.forget_run(&old).await {
            tracing::warn!(run_id = %old, error = %e, "could not drop the pruned run's journal");
            index.forget.push(old);
        }
    }
    put_index(store, &ik, &index).await
}

/// After a successful run: trim the retained set to `retain`, oldest first.
/// The pruned runs' markers go now; their journals are dropped by the next
/// run's [`prepare`] (which holds a sink). Logged, never fails the run.
pub async fn finish(store: &dyn StateStore, state_key: &str, retain: usize) {
    let ik = state::index_key(state_key);
    let result = async {
        let mut index = RunIndex::decode(store.get(&ik).await?.as_ref());
        let pruned = index.prune(retain);
        if pruned.is_empty() {
            return Ok(());
        }
        for old in &pruned {
            drop_marker(store, state_key, old).await;
        }
        index.forget.extend(pruned);
        put_index(store, &ik, &index).await
    }
    .await;
    if let Err(e) = result {
        tracing::warn!(state_key, error = %e, "could not prune the retained undoable runs");
    }
}

/// [`finish`] behind a heap allocation (see [`prepare_boxed`]).
#[inline(never)]
pub fn finish_boxed<'a>(
    store: &'a dyn StateStore,
    state_key: &'a str,
    retain: usize,
) -> futures::future::BoxFuture<'a, ()> {
    Box::pin(finish(store, state_key, retain))
}

async fn drop_marker(store: &dyn StateStore, state_key: &str, run_id: &str) {
    if let Err(e) = store.delete(&state::marker_key(state_key, run_id)).await {
        tracing::warn!(run_id = %run_id, error = %e, "could not drop the pruned run's marker");
    }
}

async fn put_index(store: &dyn StateStore, ik: &str, index: &RunIndex) -> CliResult<()> {
    store
        .put(
            ik,
            &serde_json::to_value(index)
                .map_err(|e| CliError::Internal(format!("rollback index: {e}")))?,
        )
        .await?;
    Ok(())
}

tokio::task_local! {
    /// The principal behind the rollback running in this task (set by the
    /// serve runtime), recorded in the undo request. A rollback without one is
    /// the CLI's.
    pub static REQUESTER: String;
}

fn current_requester() -> Option<String> {
    Some(
        REQUESTER
            .try_with(Clone::clone)
            .unwrap_or_else(|_| "cli".to_string()),
    )
}

/// The most attempts an interrupted undo is completed automatically; past it
/// the scope stays fenced until a person retries (`faucet rollback --resume`).
pub const MAX_AUTO_ATTEMPTS: u32 = 5;

/// How long an interrupted rollback stays eligible for automatic completion.
pub(crate) const MAX_AUTO_AGE: chrono::TimeDelta = chrono::TimeDelta::days(7);

/// Inputs to [`rollback`].
pub struct RollbackInputs {
    pub run_id: String,
    /// The row the run wrote (`None` = search every root's state for the
    /// run's marker).
    pub row: Option<String>,
    pub dry_run: bool,
    pub force: bool,
    pub pipeline_name: String,
    pub auth: AuthCatalog,
}

/// What a rollback did (or would do).
#[derive(Debug, Clone, Serialize)]
pub struct RollbackReport {
    pub run_id: String,
    pub row: String,
    pub sink_kind: String,
    pub dataset: String,
    pub mode: RollbackMode,
    pub dry_run: bool,
    #[serde(flatten)]
    pub outcome: RollbackOutcome,
    /// The bookmark was reset to its pre-run value (or cleared).
    pub bookmark_rewound: bool,
    /// The exactly-once watermark was reset to its pre-run token.
    pub token_rewound: bool,
    /// The rollback was refused because a later run changed the keys and
    /// `force` was not set (a dry run reports whether it *would* be).
    pub blocked: bool,
    /// Retained runs newer than this one. Undoing a run that is not the newest
    /// is refused without `force`; with `force` only its destination changes
    /// are undone and the bookmark and watermark are left where the later runs
    /// put them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub later_runs: Vec<String>,
    /// Runs a `dataset_updated` trigger started from this run's dataset
    /// updates (labelled `trigger_upstream_run`). They are not undone by the
    /// rollback; `faucet serve` lists them here so they can be (#1184).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub downstream_runs: Vec<String>,
}

impl RollbackReport {
    /// Whether the rollback was refused because a later run changed the keys.
    pub fn blocked(&self) -> bool {
        self.blocked
    }
}

/// Undo `inputs.run_id` on the row that wrote it.
pub async fn rollback(cfg: &PipelineConfig, inputs: RollbackInputs) -> CliResult<RollbackReport> {
    let resolved = crate::partition::resolve_runtime(cfg).await?;
    // A config stored by an earlier release may name a `state.config` key the
    // backend ignores; a rollback must still run (E-C-2).
    let nodes = crate::expand::lenient_keys(|| expand(&resolved))?;
    let (node, store, marker) = locate(
        &nodes,
        &inputs.pipeline_name,
        &inputs.run_id,
        inputs.row.as_deref(),
    )
    .await?;
    rollback_node(&node, store, marker, &inputs).await
}

pub(crate) async fn refuse_pending(
    store: &dyn StateStore,
    scope: &str,
    retry: Option<&str>,
) -> CliResult<()> {
    let index_key = state::index_key(scope);
    let prefix = faucet_core::StateKey::from_rendered(&index_key).children_prefix();
    // A store that cannot enumerate its keys (a plugin's) is checked through
    // the run index alone rather than failing every run of the scope.
    let mut keys: std::collections::BTreeSet<_> = if store.supports_list() {
        store.list(&prefix).await?.into_iter().collect()
    } else {
        std::collections::BTreeSet::new()
    };
    let index = read_index(store, &index_key).await?;
    keys.extend(
        index
            .runs
            .iter()
            .chain(&index.forget)
            .map(|id| state::marker_key(scope, id)),
    );
    for key in keys {
        let Some(value) = store.get(&key).await? else {
            continue;
        };
        let marker = read_marker(scope, &key, value)?;
        if marker.undo.is_some() && retry != Some(marker.run_id.as_str()) {
            return Err(CliError::Config(format!(
                "rollback: scope '{scope}' has an interrupted undo of run '{}'; retry that rollback before writing",
                marker.run_id
            )));
        }
    }
    Ok(())
}

/// The markers under `scope` with an undo in flight, oldest first.
pub(crate) async fn pending_markers(
    store: &dyn StateStore,
    scope: &str,
) -> CliResult<Vec<RunMarker>> {
    let index_key = state::index_key(scope);
    let prefix = faucet_core::StateKey::from_rendered(&index_key).children_prefix();
    let mut keys: std::collections::BTreeSet<_> = if store.supports_list() {
        store.list(&prefix).await?.into_iter().collect()
    } else {
        std::collections::BTreeSet::new()
    };
    let index = read_index(store, &index_key).await?;
    keys.extend(
        index
            .runs
            .iter()
            .chain(&index.forget)
            .map(|id| state::marker_key(scope, id)),
    );
    let mut out = Vec::new();
    for key in keys {
        let Some(value) = store.get(&key).await? else {
            continue;
        };
        let marker = read_marker(scope, &key, value)?;
        if marker.undo.is_some() {
            out.push(marker);
        }
    }
    out.sort_by_key(|m| m.started_at);
    Ok(out)
}

/// Why an interrupted rollback of `marker` may not be completed without a
/// person (`None` = it may): it must belong to this root row's scope, carry
/// the digest of sink settings that are still the node's, have been asked for
/// (a recorded request), and not have failed [`MAX_AUTO_ATTEMPTS`] times.
fn manual_only(node: &ExpandedNode, scope: &str, marker: &RunMarker) -> Option<String> {
    if !matches!(node.role, NodeRole::Root) {
        return Some("only a root row completes an interrupted rollback".into());
    }
    if marker.row != node.id || marker.state_key != scope {
        return Some("the marker belongs to another row".into());
    }
    if marker.sink_kind != node.sink.kind {
        return Some("the sink kind changed since the run".into());
    }
    let Some(digest) = &marker.sink_digest else {
        return Some(
            "the marker was written by an older release; finish it with \
             `faucet rollback --resume`"
                .into(),
        );
    };
    if *digest
        != sink_digest(
            &node.sink.kind,
            &marker.sink_uri,
            &node.sink.config,
            marker.clock,
        )
    {
        return Some("the sink settings changed since the run".into());
    }
    let Some(request) = &marker.undo_request else {
        return Some("no recorded request to complete".into());
    };
    let Some(requested_at) = request.requested_at else {
        return Some("no recorded request to complete".into());
    };
    // An undo somebody abandoned long ago is not finished (rows deleted) by
    // whatever run happens to start next.
    if Utc::now() - requested_at > MAX_AUTO_AGE {
        return Some(format!(
            "the rollback was requested more than {} days ago; check it and finish it with \
             `faucet rollback --resume`",
            MAX_AUTO_AGE.num_days()
        ));
    }
    if request.attempt >= MAX_AUTO_ATTEMPTS {
        return Some(format!(
            "{} attempts failed; retry it with `faucet rollback --resume`",
            request.attempt
        ));
    }
    None
}

/// Finish the interrupted rollbacks of `scope`, as the run that holds the
/// scope's lease (#1168 O3): exactly what was requested (`force` only as
/// recorded, never added), against the same sink settings, before the run reads
/// its bookmark. The caller passes the **run's own** lease owner and lost
/// token, so the checks a rollback makes against its lease hold for the run's.
/// Stops at the first marker it may not complete, leaving the usual refusal to
/// name it; an error from a completion is returned.
pub(crate) async fn resume_under_lease(
    node: &ExpandedNode,
    store: Arc<dyn StateStore>,
    scope: &str,
    owner: &str,
    lost: &faucet_core::CancellationToken,
    auth: &AuthCatalog,
    pipeline_name: &str,
) -> CliResult<Vec<RollbackReport>> {
    let mut reports = Vec::new();
    for marker in pending_markers(store.as_ref(), scope).await? {
        if let Some(why) = manual_only(node, scope, &marker) {
            tracing::warn!(run_id = %marker.run_id, why, "an interrupted rollback is not completed automatically");
            break;
        }
        let inputs = RollbackInputs {
            run_id: marker.run_id.clone(),
            row: Some(node.id.clone()),
            dry_run: false,
            force: marker.undo_request.as_ref().is_some_and(|r| r.force),
            pipeline_name: pipeline_name.to_string(),
            auth: auth.clone(),
        };
        tracing::warn!(run_id = %marker.run_id, "completing an interrupted rollback before this run starts");
        let report = rollback_node_leased(
            node,
            Arc::clone(&store),
            marker,
            &inputs,
            Some((owner, lost)),
        )
        .await?;
        if report.blocked() {
            return Err(CliError::Config(format!(
                "rollback: completing the interrupted undo of '{}' is blocked ({})",
                report.run_id,
                report
                    .outcome
                    .note
                    .as_deref()
                    .unwrap_or("a later run changed its keys")
            )));
        }
        reports.push(report);
    }
    Ok(reports)
}

/// The admission step of a run: complete an interrupted rollback of the
/// scope, then fence what is left. The refusal a run gets when completion is
/// not allowed or fails carries the reason.
pub(crate) async fn resume_at_admission(
    node: &ExpandedNode,
    store: Arc<dyn StateStore>,
    scope: &str,
    owner: &str,
    lost: &faucet_core::CancellationToken,
    auth: &AuthCatalog,
    pipeline_name: &str,
) -> CliResult<()> {
    match resume_under_lease(
        node,
        Arc::clone(&store),
        scope,
        owner,
        lost,
        auth,
        pipeline_name,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(e) => match refuse_pending(store.as_ref(), scope, None).await {
            Err(CliError::Config(refusal)) => Err(CliError::Config(format!(
                "{refusal}; completing it automatically failed: {e}"
            ))),
            _ => Err(e),
        },
    }
}

/// `faucet rollback --resume`: finish every interrupted rollback of every root
/// row (or one `row`). Takes each row's lease like any rollback and finishes it
/// exactly as recorded.
pub async fn resume_all(
    cfg: &PipelineConfig,
    pipeline_name: &str,
    row: Option<&str>,
    auth: &AuthCatalog,
) -> CliResult<Vec<RollbackReport>> {
    let resolved = crate::partition::resolve_runtime(cfg).await?;
    // A config stored by an earlier release may name a `state.config` key the
    // backend ignores; a rollback must still run (E-C-2).
    let nodes = crate::expand::lenient_keys(|| expand(&resolved))?;
    let mut reports = Vec::new();
    for node in nodes
        .iter()
        .filter(|n| matches!(n.role, NodeRole::Root) && row.is_none_or(|r| n.id == r))
    {
        let Some(spec) = &node.state else { continue };
        let store = build_state_store(spec).await?;
        let scope = crate::executor::build_state_key(pipeline_name, &node.id, None);
        for marker in pending_markers(store.as_ref(), &scope).await? {
            let inputs = RollbackInputs {
                run_id: marker.run_id.clone(),
                row: Some(node.id.clone()),
                dry_run: false,
                force: marker.undo_request.as_ref().is_some_and(|r| r.force),
                pipeline_name: pipeline_name.to_string(),
                auth: auth.clone(),
            };
            reports.push(rollback_node(node, Arc::clone(&store), marker, &inputs).await?);
        }
    }
    Ok(reports)
}

async fn read_index(store: &dyn StateStore, key: &str) -> CliResult<RunIndex> {
    store
        .get(key)
        .await?
        .map_or(Ok(RunIndex::default()), |value| {
            serde_json::from_value(value)
                .map_err(|_| CliError::Config(format!("rollback: malformed index at '{key}'")))
        })
}

fn read_marker(scope: &str, key: &str, value: Value) -> CliResult<RunMarker> {
    let marker: RunMarker = serde_json::from_value(value)
        .map_err(|_| CliError::Config(format!("rollback: malformed marker at '{key}'")))?;
    if marker.state_key != scope || state::marker_key(scope, &marker.run_id) != key {
        return Err(CliError::Config(format!(
            "rollback: marker identity does not match '{key}'"
        )));
    }
    Ok(marker)
}

/// Undo a run against an already-expanded node, given its marker.
///
/// A real rollback holds the row's run lease while it runs, as a run does:
/// a run of the row starting meanwhile would read the bookmark the rollback
/// is about to rewind and persist its own over it, so the undone rows would
/// never be read again. A live run refuses the rollback.
pub async fn rollback_node(
    node: &ExpandedNode,
    store: Arc<dyn StateStore>,
    marker: RunMarker,
    inputs: &RollbackInputs,
) -> CliResult<RollbackReport> {
    if inputs.dry_run {
        return rollback_node_leased(node, store, marker, inputs, None).await;
    }
    let lease_id = format!("rollback-{}", uuid::Uuid::now_v7());
    let lease = crate::pipeline_state::lease::try_acquire(
        Arc::clone(&store),
        &marker.state_key,
        &lease_id,
        false,
    )
    .await
    .map_err(|held| CliError::LeaseHeld(held.message(&marker.state_key)))?
    .ok_or_else(|| {
        CliError::StateBusy(format!("rollback: could not lease '{}'", marker.state_key))
    })?;
    let lost = lease.lost();
    let result = async {
        let key = state::marker_key(&marker.state_key, &marker.run_id);
        let value = store.get(&key).await?.ok_or_else(|| {
            CliError::Config(format!(
                "rollback: run '{}' is no longer undoable",
                marker.run_id
            ))
        })?;
        let current = read_marker(&marker.state_key, &key, value)?;
        refuse_pending(store.as_ref(), &marker.state_key, Some(&marker.run_id)).await?;
        rollback_node_leased(node, store, current, inputs, Some((&lease_id, &lost))).await
    }
    .await;
    lease.release().await;
    result
}

async fn check_lease(
    store: &dyn StateStore,
    scope: &str,
    lease: Option<(&str, &faucet_core::CancellationToken)>,
) -> CliResult<()> {
    if let Some((owner, lost)) = lease
        && (lost.is_cancelled()
            || !crate::pipeline_state::lease::read(store, scope)
                .await?
                .is_some_and(|current| current.run_id == owner && current.is_live(Utc::now())))
    {
        return Err(crate::pipeline_state::markers::RunMarkers::lease_lost_error(scope));
    }
    Ok(())
}

async fn rollback_node_leased(
    node: &ExpandedNode,
    store: Arc<dyn StateStore>,
    marker: RunMarker,
    inputs: &RollbackInputs,
    lease: Option<(&str, &faucet_core::CancellationToken)>,
) -> CliResult<RollbackReport> {
    let mut sink_cfg = node.sink.config.clone();
    crate::executor::resolve_now_inplace(&mut sink_cfg, marker.clock)?;
    if let Value::Object(m) = &mut sink_cfg {
        m.remove("rollback");
    }
    let sink = build_sink(&node.sink.kind, sink_cfg, &inputs.auth).await?;
    rollback_with_sink(node, store, marker, inputs, lease, sink.as_ref()).await
}

/// [`rollback_node_leased`] once the sink is built.
async fn rollback_with_sink(
    node: &ExpandedNode,
    store: Arc<dyn StateStore>,
    marker: RunMarker,
    inputs: &RollbackInputs,
    lease: Option<(&str, &faucet_core::CancellationToken)>,
    sink: &dyn Sink,
) -> CliResult<RollbackReport> {
    if !sink.supports_rollback() {
        return Err(CliError::Config(format!(
            "rollback: sink '{}' cannot undo a run (supported: {}; SQL sinks need column mapping)",
            node.sink.kind,
            crate::registry::sink_kinds_where(|c| c.rollback()).join(", ")
        )));
    }
    let addressed = sink.dataset_uri();
    // Equal, or equal once redacted: a marker written before the matcher
    // learned more spellings holds a URL the sink now describes in full.
    let same = addressed == marker.sink_uri
        || faucet_core::redact_uri_credentials(&addressed)
            == faucet_core::redact_uri_credentials(&marker.sink_uri);
    if !same {
        return Err(CliError::Config(format!(
            "rollback: run {} wrote to {}, but the sink config now addresses {addressed}; load \
             the config with the parameters and profile the run used",
            marker.run_id, marker.sink_uri
        )));
    }
    let ik = state::index_key(&marker.state_key);
    let index = read_index(store.as_ref(), &ik).await?;
    let orphan = !index.runs.contains(&marker.run_id) && !index.runs.is_empty();
    if orphan && marker.undo.is_some_and(|p| p.rewind.is_none()) {
        return Err(CliError::Config(format!(
            "rollback: interrupted undo '{}' is outside the retained index for '{}'; reconcile its bookmark and watermark before clearing the marker",
            marker.run_id, marker.state_key
        )));
    }
    let later_runs = index.later(&marker.run_id);
    let base = |outcome: RollbackOutcome, blocked: bool| RollbackReport {
        run_id: marker.run_id.clone(),
        row: node.id.clone(),
        sink_kind: node.sink.kind.clone(),
        dataset: marker.sink_uri.clone(),
        mode: marker.mode,
        dry_run: inputs.dry_run,
        blocked,
        outcome,
        bookmark_rewound: false,
        token_rewound: false,
        later_runs: later_runs.clone(),
        downstream_runs: Vec::new(),
    };
    let rewind = marker
        .undo
        .and_then(|progress| progress.rewind)
        .unwrap_or(!orphan && later_runs.is_empty());
    if !later_runs.is_empty()
        && marker
            .undo
            .is_some_and(|progress| progress.rewind != Some(false))
    {
        return Err(CliError::Config(format!(
            "rollback: newer runs followed the interrupted undo of '{}'; reconcile progress before retrying",
            marker.run_id
        )));
    }
    let force = inputs.force;
    let settled_destination = marker.undo.is_some_and(|progress| progress.applied);
    let refuse = (orphan || !later_runs.is_empty()) && !force && (!settled_destination || rewind);
    let opts = RollbackOptions {
        run_id_column: marker.run_id_column.clone(),
        mode: marker.mode,
        force,
        dry_run: inputs.dry_run || refuse,
        later_runs: orphan || !later_runs.is_empty(),
    };
    if refuse {
        let mut outcome = sink.rollback_run(&marker.run_id, &opts).await?;
        outcome.applied = false;
        outcome.note = Some(if orphan {
            "the run is outside the retained index; --force can undo it without rewinding progress"
                .into()
        } else {
            later_runs_note(&later_runs)
        });
        return Ok(base(outcome, true));
    }
    let marker_k = state::marker_key(&marker.state_key, &marker.run_id);
    let earlier = marker.undo;
    let mut outcome = match earlier {
        // An earlier rollback committed the undo and failed before the state
        // rewind finished: finish it, the destination is already undone.
        Some(p) if p.applied => {
            if inputs.dry_run {
                let mut o = RollbackOutcome::nothing(
                    "an earlier rollback already undid the destination; the bookmark rewind \
                     is what remains",
                );
                o.applied = false;
                return Ok(base(o, false));
            }
            let mut o = RollbackOutcome::nothing(
                "an earlier rollback undid the destination and was interrupted before the \
                 bookmark rewind; finished it",
            );
            o.deleted = p.deleted;
            o.restored = p.restored;
            o
        }
        _ => {
            // What the dry run before this attempt counted (rows to delete,
            // rows to restore, conflicts): the evidence a failed attempt is
            // compared with.
            let mut before: Option<(u64, u64, u64)> = None;
            if !inputs.dry_run {
                check_lease(store.as_ref(), &marker.state_key, lease).await?;
                if earlier.is_none() {
                    let probe = RollbackOptions {
                        dry_run: true,
                        ..opts.clone()
                    };
                    let mut preview = sink.rollback_run(&marker.run_id, &probe).await?;
                    if (preview.applied && nothing_undone(&preview))
                        || (preview.conflicts > 0 && !force)
                    {
                        preview.applied = false;
                        let blocked = preview.conflicts > 0 && !force;
                        if !blocked {
                            preview.note = Some(format!(
                                "nothing of this run was found in {}; progress was left unchanged ({})",
                                marker.sink_uri,
                                preview
                                    .note
                                    .as_deref()
                                    .unwrap_or("no rows, journal or previous table")
                            ));
                        }
                        return Ok(base(preview, blocked));
                    }
                    before = Some((preview.deleted, preview.restored, preview.conflicts));
                    check_lease(store.as_ref(), &marker.state_key, lease).await?;
                }
                // Recorded before the undo, so a failure after the sink
                // commits is recognisable on retry.
                let mut pending = marker.clone();
                pending.undo = Some(UndoProgress {
                    rewind: Some(rewind),
                    ..earlier.unwrap_or_default()
                });
                // And who asked and with what, so a restart can finish it
                // exactly as requested (#1168 O3).
                let prior = marker.undo_request.clone().unwrap_or_default();
                pending.undo_request = Some(UndoRequest {
                    requested_by: prior.requested_by.or_else(current_requester),
                    requested_at: prior.requested_at.or_else(|| Some(Utc::now())),
                    force: prior.force || force,
                    attempt: prior.attempt + 1,
                });
                store.put(&marker_k, &marker_value(&pending)?).await?;
            }
            check_lease(store.as_ref(), &marker.state_key, lease).await?;
            match sink.rollback_run(&marker.run_id, &opts).await {
                Ok(outcome) => outcome,
                Err(e) => {
                    // A failed undo may still have changed the destination
                    // (auto-committing DDL, a chunked delete, a commit whose
                    // acknowledgement was lost), so the pending record stays,
                    // fencing the scope, unless a re-read counts exactly what
                    // the dry run counted before the attempt: only then is the
                    // destination provably as it was. Anything less (some rows
                    // gone, a different restore count) is a partial undo and
                    // must keep the fence until a retry settles it.
                    if !inputs.dry_run && earlier.is_none() {
                        let probe = RollbackOptions {
                            dry_run: true,
                            ..opts.clone()
                        };
                        let untouched = matches!(
                            sink.rollback_run(&marker.run_id, &probe).await,
                            // An answer from a tombstone, or from an undo that
                            // already swapped its table, means the undo
                            // committed and only its acknowledgement was lost:
                            // never untouched. The fence stays and the retry
                            // (or the next run's auto-resume) finishes the
                            // rewind.
                            Ok(o) if !faucet_core::rollback::shows_committed_undo(&o)
                                && !nothing_undone(&o)
                                && before == Some((o.deleted, o.restored, o.conflicts))
                        );
                        if untouched {
                            store.put(&marker_k, &marker_value(&marker)?).await?;
                        }
                    }
                    return Err(e.into());
                }
            }
        }
    };
    check_lease(store.as_ref(), &marker.state_key, lease).await?;
    let blocked = outcome.conflicts > 0 && !force;
    let resumed = earlier.is_some_and(|p| p.applied);
    if outcome.applied && !inputs.dry_run && !resumed && nothing_undone(&outcome) {
        if earlier.is_some() {
            // An earlier attempt got as far as the undo and stopped before
            // recording whether it committed; finding nothing now means it did.
            outcome.note = Some(
                "an earlier rollback of this run was interrupted after the undo; nothing of the \
                 run is left in the destination, so the bookmark rewind was finished"
                    .to_string(),
            );
        } else {
            outcome.applied = false;
            outcome.note = Some(format!(
                "nothing of this run was found in {} ({}); the bookmark, watermark and undo \
                 marker are left as they are. Check that the sink config still names the table \
                 and database the run wrote to",
                marker.sink_uri,
                outcome
                    .note
                    .as_deref()
                    .unwrap_or("no rows, journal or previous table"),
            ));
        }
    }
    if !outcome.applied && !inputs.dry_run && earlier.is_none() {
        // Blocked: the undo changed nothing, so drop the pending record.
        store.put(&marker_k, &marker_value(&marker)?).await?;
    }
    if outcome.applied && !inputs.dry_run && !resumed {
        let mut done = marker.clone();
        done.undo = Some(UndoProgress {
            rewind: Some(rewind),
            applied: true,
            deleted: outcome.deleted,
            restored: outcome.restored,
        });
        store.put(&marker_k, &marker_value(&done)?).await?;
    }
    let mut report = base(outcome, blocked);
    if !report.outcome.applied || inputs.dry_run {
        return Ok(report);
    }
    // The destination is undone; now make the next run re-read what was
    // undone: bookmark, then watermark, then drop what made the run undoable.
    // A forced undo of a run that later runs followed leaves both alone:
    // rewinding them would make the next run re-read and re-append the later
    // runs' data.
    if rewind {
        match &marker.bookmark_before {
            Some(b) => store.put(&marker.state_key, b).await?,
            None => store.delete(&marker.state_key).await?,
        }
        report.bookmark_rewound = true;
        if marker.delivery == DeliveryMode::ExactlyOnce {
            check_lease(store.as_ref(), &marker.state_key, lease).await?;
            sink.rewind_commit_token(&marker.state_key, marker.token_before.as_deref())
                .await?;
            report.token_rewound = true;
        }
    }
    check_lease(store.as_ref(), &marker.state_key, lease).await?;
    if let Err(e) = sink.forget_run(&marker.run_id).await {
        tracing::warn!(run_id = %marker.run_id, error = %e, "could not drop the run's journal");
    }
    check_lease(store.as_ref(), &marker.state_key, lease).await?;
    store.delete(&marker_k).await?;
    let mut index = read_index(store.as_ref(), &ik).await?;
    index.remove(&marker.run_id);
    store
        .put(
            &ik,
            &serde_json::to_value(&index)
                .map_err(|e| CliError::Internal(format!("rollback index: {e}")))?,
        )
        .await?;
    tracing::info!(
        run_id = %marker.run_id,
        row = %node.id,
        deleted = report.outcome.deleted,
        restored = report.outcome.restored,
        "run rolled back"
    );
    Ok(report)
}

fn marker_value(marker: &RunMarker) -> CliResult<Value> {
    serde_json::to_value(marker).map_err(|e| CliError::Internal(format!("rollback marker: {e}")))
}

/// The sink found nothing of the run (`RollbackOutcome::nothing`: no rows,
/// journal or previous table): rewinding state then would re-load rows that
/// may still be there.
fn nothing_undone(outcome: &RollbackOutcome) -> bool {
    // An answer from the undo's tombstone is a finished undo, even with no rows.
    outcome.deleted == 0
        && outcome.restored == 0
        && outcome
            .note
            .as_deref()
            .is_some_and(|n| n != faucet_core::rollback::ALREADY_UNDONE_NOTE)
}

/// Why a rollback of a run that later runs followed was refused.
fn later_runs_note(later: &[String]) -> String {
    format!(
        "{n} later run(s) wrote this destination since ({ids}); roll those back first (newest \
         first), or pass --force to undo only this run's rows and leave the bookmark where \
         the later runs put it",
        n = later.len(),
        ids = later.join(", ")
    )
}

/// Find the root node whose state holds `run_id`'s marker (or the given row),
/// its state store, and the marker.
pub async fn locate(
    nodes: &[ExpandedNode],
    pipeline_name: &str,
    run_id: &str,
    row: Option<&str>,
) -> CliResult<(ExpandedNode, Arc<dyn StateStore>, RunMarker)> {
    let roots: Vec<&ExpandedNode> = nodes
        .iter()
        .filter(|n| matches!(n.role, NodeRole::Root) && row.is_none_or(|r| n.id == r))
        .collect();
    if roots.is_empty() {
        return Err(CliError::Config(match row {
            Some(r) => format!("rollback: row '{r}' is not a root row of this config"),
            None => "rollback: config has no root pipeline".to_string(),
        }));
    }
    let mut searched = Vec::new();
    for node in roots {
        let Some(spec) = &node.state else {
            searched.push(node.id.clone());
            continue;
        };
        let store = build_state_store(spec).await?;
        let state_key = crate::executor::build_state_key(pipeline_name, &node.id, None);
        let key = state::marker_key(&state_key, run_id);
        if let Some(value) = store.get(&key).await? {
            let marker = read_marker(&state_key, &key, value)?;
            return Ok((node.clone(), store, marker));
        }
        searched.push(node.id.clone());
    }
    Err(CliError::Config(format!(
        "rollback: no undoable run '{run_id}' in the state of row(s) {} — was the run made with a \
         `rollback:` block (and a durable `state:`), and is it within `rollback.retain`? \
         `faucet rollback --list` shows the undoable runs.",
        searched.join(", ")
    )))
}

/// Whether a failed rollback of `inputs.run_id` may have left an undo partly
/// applied: its marker records an undo in progress, or the marker could not be
/// read for a reason other than there being none. A missing or foreign marker
/// (a config error) is definitively untouched.
pub async fn undo_may_be_partial(nodes: &[ExpandedNode], inputs: &RollbackInputs) -> bool {
    match locate(
        nodes,
        &inputs.pipeline_name,
        &inputs.run_id,
        inputs.row.as_deref(),
    )
    .await
    {
        Ok((_, _, marker)) => marker.undo.is_some(),
        Err(CliError::Config(_)) => false,
        Err(_) => true,
    }
}

/// The undoable runs of every root row (newest first per row).
pub async fn list(
    cfg: &PipelineConfig,
    pipeline_name: &str,
    row: Option<&str>,
) -> CliResult<Vec<RunMarker>> {
    let resolved = crate::partition::resolve_runtime(cfg).await?;
    // A config stored by an earlier release may name a `state.config` key the
    // backend ignores; a rollback must still run (E-C-2).
    let nodes = crate::expand::lenient_keys(|| expand(&resolved))?;
    let mut out = Vec::new();
    for node in nodes
        .iter()
        .filter(|n| matches!(n.role, NodeRole::Root) && row.is_none_or(|r| n.id == r))
    {
        let Some(spec) = &node.state else { continue };
        let store = build_state_store(spec).await?;
        let state_key = crate::executor::build_state_key(pipeline_name, &node.id, None);
        let index = RunIndex::decode(store.get(&state::index_key(&state_key)).await?.as_ref());
        for id in index.runs.iter().rev() {
            if let Some(v) = store.get(&state::marker_key(&state_key, id)).await?
                && let Ok(m) = serde_json::from_value::<RunMarker>(v)
            {
                out.push(m);
            }
        }
    }
    Ok(out)
}

/// Build the marker the executor writes before a run.
#[allow(clippy::too_many_arguments)]
pub fn marker_for(
    run_id: &str,
    pipeline: &str,
    node: &ExpandedNode,
    state_key: &str,
    clock: DateTime<FixedOffset>,
    sink_uri: String,
    run_id_column: String,
) -> RunMarker {
    let sink_uri_for_digest = sink_uri.clone();
    RunMarker {
        run_id: run_id.to_string(),
        pipeline: pipeline.to_string(),
        row: node.id.clone(),
        state_key: state_key.to_string(),
        started_at: Utc::now(),
        clock,
        sink_kind: node.sink.kind.clone(),
        sink_uri,
        mode: RollbackMode::for_write_mode(write_mode_of(&node.sink.config)),
        delivery: node.delivery,
        run_id_column,
        bookmark_before: None,
        token_before: None,
        undo: None,
        undo_request: None,
        sink_digest: Some(sink_digest(
            &node.sink.kind,
            &sink_uri_for_digest,
            &node.sink.config,
            clock,
        )),
    }
}

/// Digest of the sink settings a rollback depends on: kind, destination, write
/// mode, key, column mapping, scope. An automatic completion of an interrupted
/// rollback runs only while the node's settings still hash to the marker's.
pub fn sink_digest(
    kind: &str,
    sink_uri: &str,
    config: &Value,
    clock: DateTime<FixedOffset>,
) -> String {
    let mut cfg = config.clone();
    let _ = crate::executor::resolve_now_inplace(&mut cfg, clock);
    let field = |k: &str| {
        cfg.get(k)
            .filter(|v| !v.is_null())
            .map_or_else(String::new, Value::to_string)
    };
    let text = [
        kind.to_string(),
        sink_uri.to_string(),
        field("write_mode"),
        field("key"),
        field("column_mapping"),
        field("scope"),
    ]
    .join("\u{0}");
    faucet_core::idempotency::scope_key(&text, 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn marker_json(state_key: &str, run_id: &str) -> Value {
        json!({
            "run_id": run_id,
            "pipeline": "p",
            "row": "r",
            "state_key": state_key,
            "started_at": "2026-01-01T00:00:00Z",
            "clock": "2026-01-01T00:00:00+00:00",
            "sink_kind": "sqlite",
            "sink_uri": "sqlite://dst",
            "mode": "append",
            "delivery": "at_least_once",
            "run_id_column": "_faucet_run_id",
        })
    }

    /// A marker is trusted only at the key its own scope and run id name: a
    /// copy under another run's key or scope is refused, not acted on.
    #[test]
    fn a_marker_is_read_only_at_its_own_key() {
        let key = state::marker_key("p::r", "run-1");
        let marker = read_marker("p::r", &key, marker_json("p::r", "run-1")).unwrap();
        assert_eq!(marker.run_id, "run-1");
        for (scope, value) in [
            ("p::r", marker_json("p::r", "run-2")),
            ("p::r", marker_json("p::other", "run-1")),
        ] {
            let err = read_marker(scope, &key, value).unwrap_err().to_string();
            assert!(err.contains("marker identity does not match"), "{err}");
        }
        let err = read_marker("p::r", &key, json!("garbage"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("malformed marker"), "{err}");
    }

    #[test]
    fn run_id_column_follows_the_prefix() {
        assert_eq!(run_id_column(None), "_faucet_run_id");
        let m = MetadataColumnsSpec {
            prefix: "_meta".into(),
            ..MetadataColumnsSpec::default()
        };
        assert_eq!(run_id_column(Some(&m)), "_meta_run_id");
        let blank = MetadataColumnsSpec {
            prefix: "  ".into(),
            ..MetadataColumnsSpec::default()
        };
        assert_eq!(run_id_column(Some(&blank)), "_faucet_run_id");
    }

    #[test]
    fn ensure_run_id_adds_the_column_only_when_missing() {
        let none = ensure_run_id_column(None);
        assert_eq!(none.columns, vec![MetadataColumn::RunId]);
        let default_set = ensure_run_id_column(Some(&MetadataColumnsSpec::default()));
        assert!(
            default_set.columns.is_empty(),
            "empty = default set, which has run_id"
        );
        let partial = MetadataColumnsSpec {
            columns: vec![MetadataColumn::Source],
            ..MetadataColumnsSpec::default()
        };
        let fixed = ensure_run_id_column(Some(&partial));
        assert_eq!(
            fixed.columns,
            vec![MetadataColumn::Source, MetadataColumn::RunId]
        );
        let has = ensure_run_id_column(Some(&fixed));
        assert_eq!(has.columns.len(), 2, "not added twice");
    }

    #[test]
    fn write_spec_injection_and_mode() {
        let mut cfg = json!({"table_name": "t", "write_mode": "upsert", "key": ["id"]});
        assert_eq!(write_mode_of(&cfg), WriteMode::Upsert);
        assert_eq!(write_mode_of(&json!({})), WriteMode::Append);
        assert_eq!(
            write_mode_of(&json!({"write_mode": "delete"})),
            WriteMode::Delete
        );
        assert_eq!(
            write_mode_of(&json!({"write_mode": "overwrite"})),
            WriteMode::Overwrite
        );
        let spec = RollbackSpec {
            keep_previous: false,
            ..RollbackSpec::default()
        };
        inject_write_spec(&mut cfg, &spec, "r1", "_faucet_run_id");
        assert_eq!(
            cfg["rollback"],
            json!({"run_id": "r1", "run_id_column": "_faucet_run_id", "journal": true, "keep_previous": false})
        );
        let mut scalar = json!(1);
        inject_write_spec(&mut scalar, &spec, "r1", "c");
        assert_eq!(scalar, json!(1));
    }

    #[test]
    fn only_a_nothing_outcome_counts_as_nothing_undone() {
        assert!(nothing_undone(&RollbackOutcome::nothing("no rows")));
        assert!(!nothing_undone(&RollbackOutcome {
            applied: true,
            ..Default::default()
        }));
        assert!(!nothing_undone(&RollbackOutcome {
            deleted: 2,
            applied: true,
            ..Default::default()
        }));
    }

    #[test]
    fn report_blocked_means_conflicts_without_apply() {
        let base = RollbackReport {
            run_id: "r".into(),
            row: "row".into(),
            sink_kind: "sqlite".into(),
            dataset: "d".into(),
            mode: RollbackMode::Upsert,
            dry_run: false,
            outcome: RollbackOutcome::blocked(2),
            bookmark_rewound: false,
            token_rewound: false,
            blocked: true,
            later_runs: vec![],
            downstream_runs: vec![],
        };
        assert!(base.blocked());
        let ok = RollbackReport {
            outcome: RollbackOutcome {
                applied: true,
                ..Default::default()
            },
            blocked: false,
            ..base
        };
        assert!(!ok.blocked());
    }

    /// A sink whose undo of run "r" commits and then, `fail` times, reports
    /// an error (`commits: false`: fails before committing).
    struct FlakyUndo {
        commits: bool,
        undone: std::sync::atomic::AtomicBool,
        fail: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Sink for FlakyUndo {
        async fn write_batch(&self, _r: &[Value]) -> Result<usize, faucet_core::FaucetError> {
            Ok(0)
        }
        fn config_schema(&self) -> Value {
            json!({})
        }
        fn dataset_uri(&self) -> String {
            "fake://t".into()
        }
        fn supports_rollback(&self) -> bool {
            true
        }
        async fn rollback_run(
            &self,
            _run_id: &str,
            opts: &RollbackOptions,
        ) -> Result<RollbackOutcome, faucet_core::FaucetError> {
            use std::sync::atomic::Ordering::SeqCst;
            let found = |applied| {
                if self.undone.load(SeqCst) {
                    if self.commits {
                        // A real sink answers a repeat of a committed undo
                        // from its tombstone, dry run or not.
                        faucet_core::rollback::already_undone(4, 0)
                    } else {
                        RollbackOutcome::nothing("no rows carry this run id")
                    }
                } else {
                    RollbackOutcome {
                        deleted: 4,
                        applied,
                        ..Default::default()
                    }
                }
            };
            if opts.dry_run {
                return Ok(found(false));
            }
            let out = found(true);
            if self.commits {
                self.undone.store(true, SeqCst);
            }
            if self.fail.load(SeqCst) > 0 {
                self.fail.fetch_sub(1, SeqCst);
                return Err(faucet_core::FaucetError::Sink(
                    "connection lost waiting for the commit".into(),
                ));
            }
            self.undone.store(true, SeqCst);
            Ok(out)
        }
    }

    fn flaky_case() -> (ExpandedNode, RunMarker, RollbackInputs) {
        let node = crate::expand::expand(
            &crate::config::PipelineConfig::from_text(
                "version: 1\nname: p\npipeline:\n  source: {type: csv, config: {path: x.csv}}\n  sink: {type: sqlite, config: {database_url: 'sqlite::memory:', table_name: t, column_mapping: auto_map}}\n  state: {type: memory}\n",
                std::path::Path::new("p.yaml"),
            )
            .unwrap(),
        )
        .unwrap()
        .remove(0);
        let mut marker = marker_for(
            "r",
            "p",
            &node,
            "p::row",
            Utc::now().fixed_offset(),
            "fake://t".into(),
            "_faucet_run_id".into(),
        );
        marker.bookmark_before = Some(json!({"seen": 1}));
        let inputs = RollbackInputs {
            run_id: "r".into(),
            row: None,
            dry_run: false,
            force: false,
            pipeline_name: "p".into(),
            auth: Default::default(),
        };
        (node, marker, inputs)
    }

    async fn stored_marker(store: &dyn StateStore) -> RunMarker {
        let v = store
            .get(&state::marker_key("p::row", "r"))
            .await
            .unwrap()
            .expect("the marker");
        serde_json::from_value(v).unwrap()
    }

    /// The undo committed but the sink reported an error: the pending record
    /// stays, so a retry that finds nothing finishes the bookmark rewind.
    #[tokio::test]
    async fn an_undo_that_committed_before_its_error_finishes_on_retry() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        store.put("p::row", &json!({"seen": 9})).await.unwrap();
        let sink = FlakyUndo {
            commits: true,
            undone: Default::default(),
            fail: 1.into(),
        };
        let (node, marker, inputs) = flaky_case();
        rollback_with_sink(&node, store.clone(), marker, &inputs, None, &sink)
            .await
            .expect_err("the commit acknowledgement was lost");
        let pending = stored_marker(store.as_ref()).await;
        assert!(pending.undo.is_some(), "{pending:?}");
        let report = rollback_with_sink(&node, store.clone(), pending, &inputs, None, &sink)
            .await
            .unwrap();
        assert!(report.outcome.applied, "{report:?}");
        assert!(report.bookmark_rewound);
        assert_eq!(store.get("p::row").await.unwrap(), Some(json!({"seen": 1})));
    }

    /// An undo that failed with the run still all in the destination drops
    /// the pending record: a later retry that finds nothing is not taken for
    /// A sink whose undo deletes some rows and then fails: a non-atomic undo.
    struct HalfUndo(std::sync::atomic::AtomicU64);

    #[async_trait::async_trait]
    impl Sink for HalfUndo {
        async fn write_batch(&self, _r: &[Value]) -> Result<usize, faucet_core::FaucetError> {
            Ok(0)
        }
        fn config_schema(&self) -> Value {
            json!({})
        }
        fn dataset_uri(&self) -> String {
            "fake://t".into()
        }
        fn supports_rollback(&self) -> bool {
            true
        }
        async fn rollback_run(
            &self,
            _run_id: &str,
            opts: &RollbackOptions,
        ) -> Result<RollbackOutcome, faucet_core::FaucetError> {
            use std::sync::atomic::Ordering::SeqCst;
            let left = self.0.load(SeqCst);
            if opts.dry_run {
                return Ok(RollbackOutcome {
                    deleted: left,
                    ..Default::default()
                });
            }
            self.0.store(2, SeqCst);
            Err(faucet_core::FaucetError::Sink("failed half way".into()))
        }
    }

    /// A sink whose undo swapped its table and then lost the connection: a dry
    /// run answers "swap done, clean-up left" with the same restore count the
    /// preview had.
    struct SwappedUndo(std::sync::atomic::AtomicBool);

    #[async_trait::async_trait]
    impl Sink for SwappedUndo {
        async fn write_batch(&self, _r: &[Value]) -> Result<usize, faucet_core::FaucetError> {
            Ok(0)
        }
        fn config_schema(&self) -> Value {
            json!({})
        }
        fn dataset_uri(&self) -> String {
            "fake://t".into()
        }
        fn supports_rollback(&self) -> bool {
            true
        }
        async fn rollback_run(
            &self,
            _run_id: &str,
            opts: &RollbackOptions,
        ) -> Result<RollbackOutcome, faucet_core::FaucetError> {
            use std::sync::atomic::Ordering::SeqCst;
            if opts.dry_run {
                return Ok(RollbackOutcome {
                    restored: 3,
                    note: self
                        .0
                        .load(SeqCst)
                        .then(|| faucet_core::rollback::UNDO_IN_PROGRESS_NOTE.to_string()),
                    ..Default::default()
                });
            }
            self.0.store(true, SeqCst);
            Err(faucet_core::FaucetError::Sink("lost after the swap".into()))
        }
    }

    /// An undo that swapped and then failed keeps its pending record: the dry
    /// run counts what the preview counted but says the swap is done.
    #[tokio::test]
    async fn a_swapped_undo_whose_answer_was_lost_keeps_its_pending_record() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let sink = SwappedUndo(false.into());
        let (node, marker, inputs) = flaky_case();
        store
            .put(
                &state::marker_key("p::row", "r"),
                &marker_value(&marker).unwrap(),
            )
            .await
            .unwrap();
        rollback_with_sink(&node, store.clone(), marker, &inputs, None, &sink)
            .await
            .expect_err("the connection dropped after the swap");
        assert!(stored_marker(store.as_ref()).await.undo.is_some());
    }

    #[tokio::test]
    async fn a_failed_rollback_with_no_marker_is_definitively_untouched() {
        let (node, _, inputs) = flaky_case();
        assert!(!undo_may_be_partial(std::slice::from_ref(&node), &inputs).await);
        let mut no_root = inputs;
        no_root.row = Some("missing".into());
        assert!(!undo_may_be_partial(&[node], &no_root).await);
    }

    /// A partly applied undo keeps its pending record: the probe counts fewer
    /// rows than the dry run before the attempt, so the scope stays fenced.
    #[tokio::test]
    async fn a_partly_applied_undo_keeps_its_pending_record() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let sink = HalfUndo(4.into());
        let (node, marker, inputs) = flaky_case();
        store
            .put(
                &state::marker_key("p::row", "r"),
                &marker_value(&marker).unwrap(),
            )
            .await
            .unwrap();
        rollback_with_sink(&node, store.clone(), marker, &inputs, None, &sink)
            .await
            .expect_err("the undo failed half way");
        assert!(stored_marker(store.as_ref()).await.undo.is_some());
    }

    /// this attempt's commit, and the scope's runs are not fenced off.
    #[tokio::test]
    async fn an_undo_that_left_the_run_in_place_drops_the_pending_record() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let sink = FlakyUndo {
            commits: false,
            undone: Default::default(),
            fail: 1.into(),
        };
        let (node, marker, inputs) = flaky_case();
        store
            .put(
                &state::marker_key("p::row", "r"),
                &marker_value(&marker).unwrap(),
            )
            .await
            .unwrap();
        rollback_with_sink(&node, store.clone(), marker, &inputs, None, &sink)
            .await
            .expect_err("the undo failed");
        assert!(stored_marker(store.as_ref()).await.undo.is_none());
    }

    #[tokio::test]
    async fn prepare_writes_marker_and_prunes_via_the_sink() {
        use faucet_core::MemoryStateStore;
        struct S(std::sync::Mutex<Vec<String>>);
        #[async_trait::async_trait]
        impl Sink for S {
            async fn write_batch(&self, _r: &[Value]) -> Result<usize, faucet_core::FaucetError> {
                Ok(0)
            }
            fn config_schema(&self) -> Value {
                json!({})
            }
            async fn forget_run(&self, run_id: &str) -> Result<(), faucet_core::FaucetError> {
                self.0.lock().unwrap().push(run_id.to_string());
                Ok(())
            }
            async fn last_committed_token(
                &self,
                _scope: &str,
            ) -> Result<Option<String>, faucet_core::FaucetError> {
                Ok(Some("tok".into()))
            }
        }
        let store = MemoryStateStore::new();
        store
            .put("p::row", &json!({"updated_at": "2026-01-01"}))
            .await
            .unwrap();
        let sink = S(Default::default());
        let node = crate::expand::expand(
            &crate::config::PipelineConfig::from_text(
                "version: 1\nname: p\npipeline:\n  source: {type: csv, config: {path: x.csv}}\n  sink: {type: sqlite, config: {database_url: 'sqlite::memory:', table_name: t, column_mapping: auto_map, write_mode: upsert, key: [id]}}\n  state: {type: memory}\n",
                std::path::Path::new("p.yaml"),
            )
            .unwrap(),
        )
        .unwrap()
        .remove(0);
        let mk = |id: &str| {
            let mut m = marker_for(
                "x",
                "p",
                &node,
                "p::row",
                Utc::now().fixed_offset(),
                "u".into(),
                "_faucet_run_id".into(),
            );
            m.run_id = id.into();
            m.delivery = DeliveryMode::ExactlyOnce;
            m
        };
        for id in ["a", "b", "c"] {
            prepare(&store, &sink, mk(id), 2).await.unwrap();
        }
        // Nothing is evicted before a run succeeds: a failing run keeps every
        // undoable one.
        assert!(sink.0.lock().unwrap().is_empty());
        let idx = RunIndex::decode(store.get("p::row::__rollback__").await.unwrap().as_ref());
        assert_eq!(idx.runs, vec!["a", "b", "c"]);
        // `c` succeeded: `a` is pruned, its marker goes now and its journal
        // with the next run's prepare.
        finish(&store, "p::row", 2).await;
        assert!(
            store
                .get("p::row::__rollback__::a")
                .await
                .unwrap()
                .is_none()
        );
        let idx = RunIndex::decode(store.get("p::row::__rollback__").await.unwrap().as_ref());
        assert_eq!(idx.forget, vec!["a"]);
        prepare(&store, &sink, mk("d"), 2).await.unwrap();
        assert_eq!(*sink.0.lock().unwrap(), vec!["a".to_string()]);
        let c: RunMarker =
            serde_json::from_value(store.get("p::row::__rollback__::c").await.unwrap().unwrap())
                .unwrap();
        assert_eq!(c.bookmark_before, Some(json!({"updated_at": "2026-01-01"})));
        assert_eq!(c.token_before.as_deref(), Some("tok"));
        assert_eq!(c.mode, RollbackMode::Upsert);
        finish(&store, "p::row", 2).await;
        // The hard cap bounds a run of failures: 2 * retain + 1.
        for id in ["e", "f", "g", "h", "i", "j"] {
            prepare(&store, &sink, mk(id), 2).await.unwrap();
        }
        let idx = RunIndex::decode(store.get("p::row::__rollback__").await.unwrap().as_ref());
        assert_eq!(idx.runs.len(), 5);
        assert!(idx.forget.is_empty());
        finish(&store, "p::row", 2).await;
        let idx = RunIndex::decode(store.get("p::row::__rollback__").await.unwrap().as_ref());
        assert_eq!(idx.runs, vec!["i", "j"]);
    }

    /// A sink that answers every undo from its tombstone.
    struct Tombstoned;

    #[async_trait::async_trait]
    impl Sink for Tombstoned {
        async fn write_batch(&self, _r: &[Value]) -> Result<usize, faucet_core::FaucetError> {
            Ok(0)
        }
        fn config_schema(&self) -> Value {
            json!({})
        }
        fn dataset_uri(&self) -> String {
            "fake://t".into()
        }
        fn supports_rollback(&self) -> bool {
            true
        }
        async fn rollback_run(
            &self,
            _run_id: &str,
            _opts: &RollbackOptions,
        ) -> Result<RollbackOutcome, faucet_core::FaucetError> {
            Ok(faucet_core::rollback::already_undone(0, 0))
        }
    }

    /// A retry the sink answers from its tombstone is a finished undo, even
    /// with no rows: the bookmark is rewound and the marker goes (the old
    /// inference would have called it "nothing was found" and left both).
    #[tokio::test]
    async fn a_tombstone_answer_finishes_the_rewind_even_with_no_rows() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        store.put("p::row", &json!({"seen": 9})).await.unwrap();
        let (node, mut marker, inputs) = flaky_case();
        marker.undo = Some(UndoProgress {
            rewind: Some(true),
            ..Default::default()
        });
        store
            .put(
                &state::marker_key("p::row", "r"),
                &serde_json::to_value(&marker).unwrap(),
            )
            .await
            .unwrap();
        let report = rollback_with_sink(&node, store.clone(), marker, &inputs, None, &Tombstoned)
            .await
            .unwrap();
        assert!(report.outcome.applied, "{report:?}");
        assert!(report.bookmark_rewound);
        assert_eq!(store.get("p::row").await.unwrap(), Some(json!({"seen": 1})));
        assert!(
            store
                .get(&state::marker_key("p::row", "r"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(!nothing_undone(&faucet_core::rollback::already_undone(
            0, 0
        )));
    }

    /// The request behind an undo is kept beside it: who asked, with what, and
    /// how many tries, so a restart can finish it exactly as requested.
    #[tokio::test]
    async fn the_request_behind_an_undo_is_recorded_on_the_marker() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let sink = FlakyUndo {
            commits: true,
            undone: Default::default(),
            fail: 2.into(),
        };
        let (node, marker, mut inputs) = flaky_case();
        inputs.force = true;
        REQUESTER
            .scope("alice".to_string(), async {
                rollback_with_sink(&node, store.clone(), marker, &inputs, None, &sink)
                    .await
                    .expect_err("the first attempt fails");
            })
            .await;
        let first = stored_marker(store.as_ref()).await;
        let req = first.undo_request.clone().expect("a recorded request");
        assert_eq!(req.requested_by.as_deref(), Some("alice"));
        assert!(req.requested_at.is_some() && req.force);
        assert_eq!(req.attempt, 1);
        // A retry keeps who asked and the original time, and counts.
        inputs.force = false;
        let _ = rollback_with_sink(&node, store.clone(), first.clone(), &inputs, None, &sink).await;
        let second = stored_marker(store.as_ref()).await;
        let again = second.undo_request.unwrap();
        assert_eq!(again.requested_by.as_deref(), Some("alice"));
        assert_eq!(again.requested_at, req.requested_at);
        assert!(again.force, "a retry never drops a recorded force");
        assert_eq!(again.attempt, 2);
        // Without a task-local requester the rollback is the CLI's.
        assert_eq!(current_requester().as_deref(), Some("cli"));
    }

    /// Every reason a marker is left to a person.
    #[test]
    fn manual_only_names_why_a_marker_is_not_completed_automatically() {
        let (node, mut marker, _) = flaky_case();
        marker.state_key = "p::default".into();
        marker.row = node.id.clone();
        let scope = "p::default";
        let request = UndoRequest {
            requested_by: Some("alice".into()),
            requested_at: Some(Utc::now()),
            force: false,
            attempt: 1,
        };
        marker.undo_request = Some(request.clone());
        assert_eq!(
            manual_only(&node, scope, &marker),
            None,
            "the digest comes from marker_for"
        );

        let mut m = marker.clone();
        m.sink_digest = None;
        assert!(
            manual_only(&node, scope, &m)
                .unwrap()
                .contains("older release")
        );
        let mut m = marker.clone();
        m.sink_digest = Some("0".repeat(64));
        assert!(
            manual_only(&node, scope, &m)
                .unwrap()
                .contains("sink settings changed")
        );
        let mut m = marker.clone();
        m.undo_request = None;
        assert!(
            manual_only(&node, scope, &m)
                .unwrap()
                .contains("no recorded request")
        );
        let mut m = marker.clone();
        m.undo_request = Some(UndoRequest {
            requested_at: None,
            ..request.clone()
        });
        assert!(
            manual_only(&node, scope, &m)
                .unwrap()
                .contains("no recorded request")
        );
        let mut m = marker.clone();
        m.undo_request = Some(UndoRequest {
            requested_at: Some(Utc::now() - chrono::TimeDelta::days(8)),
            ..request.clone()
        });
        assert!(manual_only(&node, scope, &m).unwrap().contains("days ago"));
        let mut m = marker.clone();
        m.undo_request = Some(UndoRequest {
            attempt: MAX_AUTO_ATTEMPTS,
            ..request
        });
        assert!(
            manual_only(&node, scope, &m)
                .unwrap()
                .contains("attempts failed")
        );
        let mut m = marker.clone();
        m.row = "other".into();
        assert!(
            manual_only(&node, scope, &m)
                .unwrap()
                .contains("another row")
        );
        let mut m = marker.clone();
        m.sink_kind = "postgres".into();
        assert!(manual_only(&node, scope, &m).unwrap().contains("sink kind"));
        assert!(
            manual_only(&node, "p::elsewhere", &marker)
                .unwrap()
                .contains("another row")
        );
        let mut child = node.clone();
        child.role = NodeRole::Child {
            parent_id: "x".into(),
            parent_key: Default::default(),
        };
        assert!(
            manual_only(&child, scope, &marker)
                .unwrap()
                .contains("root row")
        );
    }

    /// The digest follows what a rollback depends on and nothing else.
    #[test]
    fn the_sink_digest_follows_the_rollback_relevant_settings_only() {
        let clock = Utc::now().fixed_offset();
        let cfg = json!({"write_mode": "upsert", "key": ["id"], "batch_size": 10});
        let d = |c: &Value, uri: &str| sink_digest("sqlite", uri, c, clock);
        let base = d(&cfg, "u");
        let mut tuned = cfg.clone();
        tuned["batch_size"] = json!(99);
        assert_eq!(d(&tuned, "u"), base);
        let mut other_key = cfg.clone();
        other_key["key"] = json!(["id", "k"]);
        assert_ne!(d(&other_key, "u"), base);
        let mut other_mode = cfg.clone();
        other_mode["write_mode"] = json!("append");
        assert_ne!(d(&other_mode, "u"), base);
        assert_ne!(d(&cfg, "other"), base);
        assert_ne!(sink_digest("mysql", "u", &cfg, clock), base);
        // `scope_key`'s form: the `__h:` marker and a SHA-256 in hex.
        assert!(base.starts_with("__h:") && base.len() == 68, "{base}");
    }

    /// A store with only `get` / `put` / `delete`: it cannot enumerate keys.
    struct Bare;

    #[async_trait::async_trait]
    impl StateStore for Bare {
        async fn get(&self, _k: &str) -> Result<Option<Value>, faucet_core::FaucetError> {
            Ok(None)
        }
        async fn put(&self, _k: &str, _v: &Value) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
        async fn delete(&self, _k: &str) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_store_that_cannot_list_has_no_pending_rollbacks_without_an_index() {
        assert!(!Bare.supports_list());
        assert!(pending_markers(&Bare, "p::row").await.unwrap().is_empty());
        refuse_pending(&Bare, "p::row", None).await.unwrap();
    }

    /// A store whose every read fails.
    struct Down;

    #[async_trait::async_trait]
    impl StateStore for Down {
        async fn get(&self, _k: &str) -> Result<Option<Value>, faucet_core::FaucetError> {
            Err(faucet_core::FaucetError::State("store down".into()))
        }
        async fn put(&self, _k: &str, _v: &Value) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
        async fn delete(&self, _k: &str) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn an_index_entry_whose_marker_is_gone_is_skipped() {
        let store = faucet_core::MemoryStateStore::new();
        store
            .put(&state::index_key("p::row"), &json!({"runs": ["gone"]}))
            .await
            .unwrap();
        assert!(pending_markers(&store, "p::row").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn admission_returns_the_store_error_when_completion_cannot_read_it() {
        let (node, _, _) = flaky_case();
        let lost = faucet_core::CancellationToken::new();
        let err = resume_at_admission(
            &node,
            Arc::new(Down),
            "p::row",
            "owner",
            &lost,
            &Default::default(),
            "p",
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("store down"), "{err}");
    }

    #[tokio::test]
    async fn a_rollback_that_cannot_read_its_marker_may_be_partial() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("file");
        std::fs::write(&blocker, b"x").unwrap();
        let (mut node, _, inputs) = flaky_case();
        node.state = Some(crate::config::StateStoreSpec {
            kind: "file".into(),
            config: json!({"path": blocker.join("under")}),
        });
        assert!(
            undo_may_be_partial(&[node], &inputs).await,
            "an unreadable marker is not known to be untouched"
        );
    }

    #[tokio::test]
    async fn a_repeat_undo_that_finds_the_run_gone_is_not_applied_and_changes_no_progress() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let sink = FlakyUndo {
            commits: false,
            undone: Default::default(),
            fail: 0.into(),
        };
        let (node, marker, inputs) = flaky_case();
        store
            .put(
                &state::marker_key("p::row", "r"),
                &marker_value(&marker).unwrap(),
            )
            .await
            .unwrap();
        let first = rollback_with_sink(&node, store.clone(), marker.clone(), &inputs, None, &sink)
            .await
            .unwrap();
        assert!(first.outcome.applied);
        let again = rollback_with_sink(&node, store, marker, &inputs, None, &sink)
            .await
            .unwrap();
        // The destination holds nothing of the run any more: the repeat is a
        // no-op that says so, and rewinds neither the bookmark nor the token.
        assert!(!again.outcome.applied, "{again:?}");
        assert!(
            again
                .outcome
                .note
                .as_deref()
                .unwrap()
                .contains("nothing of this run was found"),
            "{again:?}"
        );
        assert!(!again.bookmark_rewound && !again.token_rewound);
    }
}
