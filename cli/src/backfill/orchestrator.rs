//! Backfill orchestration: plan units → gate → run each unit through
//! `executor::run_expanded` under bounded concurrency → record every unit's
//! terminal outcome in the durable progress marker.
//!
//! Reuses `expand` (so every config gate applies) and the executor (so
//! transforms / quality / contract / masking / DLQ / flush-completing cancel
//! all behave exactly like `faucet run`). Each unit runs the selected root
//! node with:
//! - `${backfill.*}` tokens substituted in its source + sink configs,
//! - the `${now.*}` clock set to the unit's window start,
//! - a namespaced row id (`backfill::{range_hash}::{unit}`) so its state key never touches
//!   the forward-sync bookmark,
//! - delivery forced to at-least-once (pair with `write_mode: upsert` for
//!   idempotent replays).

use crate::auth_catalog::AuthCatalog;
use crate::backfill::plan::{
    BackfillUnit, WARN_UNITS, plan_windows, range_hash, substitute_unit_tokens,
};
use crate::backfill::spec::has_scoping_tokens;
use crate::backfill::state::{
    BackfillState, marker_key, split_remaining, unit_row_id, unit_state_key,
};
use crate::config::{ExecutionSpec, PipelineConfig};
use crate::error::{CliError, CliResult};
use crate::executor::ExecuteOptions;
use crate::expand::{ExpandedNode, expand};
use chrono::{DateTime, FixedOffset};
use faucet_core::{FaucetError, StateStore, Stream, StreamPage, json_gt};
use serde::Serialize;
use serde_json::Value;
use std::pin::Pin;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// The requested replay range.
#[derive(Debug, Clone)]
pub enum BackfillRange {
    /// Wall-clock window (`--from` / `--to`), chunked by `window`.
    Time {
        from: DateTime<FixedOffset>,
        to: DateTime<FixedOffset>,
        window: Option<crate::backfill::plan::WindowStep>,
        tz: faucet_core::time::ChronoZone,
    },
    /// Explicit bookmark range (`--from-bookmark` / `--to-bookmark`): seed
    /// the unit's scoped state with `from`, optionally drop records whose
    /// `field` exceeds `to`. Always a single unit.
    Bookmark {
        from: Value,
        to: Option<Value>,
        field: Option<String>,
    },
}

impl BackfillRange {
    fn legacy_descriptor(&self, row: &str) -> String {
        match self {
            Self::Time {
                from, to, window, ..
            } => format!(
                "time|{}|{}|{}|{row}",
                from.to_rfc3339(),
                to.to_rfc3339(),
                window
                    .map(|w| w.to_string())
                    .unwrap_or_else(|| "whole".into()),
            ),
            Self::Bookmark { from, to, .. } => format!(
                "bookmark|{from}|{}|{row}",
                to.as_ref().map(Value::to_string).unwrap_or_default()
            ),
        }
    }

    fn identity(&self) -> Value {
        match self {
            Self::Time {
                from,
                to,
                window,
                tz,
            } => serde_json::json!({
                "mode": "time",
                "from": from.to_rfc3339(),
                "to": to.to_rfc3339(),
                "window": window.map(|w| w.to_string()),
                "timezone": tz.zone().name(),
            }),
            Self::Bookmark { from, to, field } => serde_json::json!({
                "mode": "bookmark",
                "from": from,
                "upper_bound": to.as_ref().zip(field.as_ref()),
            }),
        }
    }
}

fn progress_descriptor(range: &BackfillRange, root: &ExpandedNode) -> CliResult<String> {
    let working_directory = serde_json::to_value(std::env::current_dir()?).map_err(|_| {
        CliError::Config("the backfill working directory is not valid UTF-8".into())
    })?;
    let identity = serde_json::json!({
        "working_directory": working_directory,
        "row": root.id,
        "range": range.identity(),
        "source_kind": root.source.kind,
        "source_config": root.source.config,
        "sink_ref": root.sink_ref,
        "sink_kind": root.sink.kind,
        "sink_config": root.sink.config,
    });
    let canonical = faucet_core::util::canonical_json(&identity);
    let digest = faucet_core::idempotency::scope_key(&canonical, 0);
    Ok(format!("v2|{digest}"))
}

/// Inputs for one `faucet backfill` invocation.
pub struct BackfillOptions {
    pub pipeline_name: String,
    pub execution: Option<ExecutionSpec>,
    pub auth: AuthCatalog,
    pub resilience: Option<faucet_core::ResiliencePolicy>,
    /// Cost & usage pricing (#704), applied to every unit's record.
    pub usage: crate::usage::UsageOptions,
    pub range: BackfillRange,
    /// Max concurrently-running units (≥ 1).
    pub concurrency: usize,
    /// Root row to backfill; `None` = the config's only root.
    pub row: Option<String>,
    /// Redirect writes to this named sink template (`--into`).
    pub into_sink: Option<String>,
    /// Plan and report without running anything.
    pub dry_run: bool,
    /// Continue a previous backfill of the same range (skip done units).
    pub resume: bool,
    /// Discard a previous marker for this range and start over.
    pub restart: bool,
    /// External cancel (serve); `None` installs a SIGTERM/Ctrl-C handler.
    pub cancel: Option<CancellationToken>,
}

/// Per-unit report line.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct UnitReport {
    pub unit: String,
    pub start: String,
    pub end: String,
    /// `pending` (dry-run) | `done` | `failed` | `skipped` (resume).
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Overall backfill result.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct BackfillOutcome {
    pub descriptor: String,
    pub planned: usize,
    pub skipped: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub dry_run: bool,
    pub units: Vec<UnitReport>,
}

/// Select the root node to backfill: `--row`, or the config's only root.
fn select_root(nodes: Vec<ExpandedNode>, row: Option<&str>) -> CliResult<ExpandedNode> {
    let roots: Vec<ExpandedNode> = nodes
        .into_iter()
        .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
        .collect();
    match row {
        Some(id) => {
            let available: Vec<String> = roots.iter().map(|n| n.id.clone()).collect();
            roots.into_iter().find(|n| n.id == id).ok_or_else(|| {
                CliError::Config(format!(
                    "no root row named '{id}' — available: {}",
                    available.join(", ")
                ))
            })
        }
        None => {
            if roots.len() > 1 {
                return Err(CliError::Config(format!(
                    "the config has {} root rows — pick one with --row ({})",
                    roots.len(),
                    roots
                        .iter()
                        .map(|n| n.id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
            roots
                .into_iter()
                .next()
                .ok_or_else(|| CliError::Config("the config has no root rows".into()))
        }
    }
}

/// Build one unit's node from the selected root: namespaced id (scoped state
/// key), `${backfill.*}` tokens substituted, delivery forced to
/// at-least-once (mirroring the `replicate` snapshot phase).
fn build_unit_node(
    root: &ExpandedNode,
    unit: &BackfillUnit,
    range_hash: &str,
    time_mode: bool,
) -> CliResult<ExpandedNode> {
    let mut n = crate::sub_run::derive(
        root,
        crate::sub_run::SubRun::Backfill,
        unit_row_id(range_hash, &unit.id),
    );
    if time_mode {
        substitute_unit_tokens(&mut n.source.config, unit)?;
        substitute_unit_tokens(&mut n.sink.config, unit)?;
        for t in &mut n.transforms {
            substitute_unit_tokens(&mut t.config, unit)?;
        }
    }
    Ok(n)
}

/// Whether the sink dedups replayed rows (`write_mode: upsert` / `delete`).
fn sink_dedups(node: &ExpandedNode) -> bool {
    matches!(
        node.sink.config.get("write_mode").and_then(Value::as_str),
        Some("upsert") | Some("delete")
    )
}

/// A source wrapper that drops records whose `field` orders **after** the
/// `--to-bookmark` upper bound (missing field = kept). Everything else —
/// bookmarks, state identity, schema — delegates to the wrapped source.
struct BoundedSource {
    inner: Box<dyn faucet_core::Source>,
    field: String,
    to: Value,
}

impl BoundedSource {
    fn within_bound(&self, record: &Value) -> bool {
        match record.get(&self.field) {
            Some(v) => !json_gt(v, &self.to),
            None => true,
        }
    }
}

#[faucet_core::async_trait]
impl faucet_core::Source for BoundedSource {
    // Every hook that does not read rows reaches the wrapped source. The fast
    // paths and server-side range digests would bypass the bound, so they stay
    // at the trait default (off); the convenience fetches go through it.
    faucet_core::forward_source!(inner; except
        fetch_with_context, fetch_with_context_incremental, stream_pages, fetch_all,
        fetch_all_incremental, supports_columnar, stream_batches, native_output_formats,
        stream_native, range_digest);

    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let records = self.inner.fetch_with_context(context).await?;
        Ok(records
            .into_iter()
            .filter(|r| self.within_bound(r))
            .collect())
    }

    async fn fetch_with_context_incremental(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        let (records, bookmark) = self.inner.fetch_with_context_incremental(context).await?;
        Ok((
            records
                .into_iter()
                .filter(|r| self.within_bound(r))
                .collect(),
            bookmark,
        ))
    }

    fn stream_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        use futures::StreamExt;
        let inner = self.inner.stream_pages(context, batch_size);
        Box::pin(inner.map(move |page| {
            page.map(|p| StreamPage {
                records: p
                    .records
                    .into_iter()
                    .filter(|r| self.within_bound(r))
                    .collect(),
                bookmark: p.bookmark,
            })
        }))
    }
}

/// Build a fresh `ExecuteOptions` for one unit run.
fn make_opts(
    opts: &BackfillOptions,
    clock: DateTime<FixedOffset>,
    cancel: CancellationToken,
) -> ExecuteOptions {
    ExecuteOptions {
        legacy_state_writes: false,
        force_lease: false,
        pipeline_name: opts.pipeline_name.clone(),
        run_id: None,
        execution: opts.execution.clone(),
        concurrency: None,
        dry_run: false,
        limit: None,
        state_path_override: None,
        state_scope: Default::default(),
        shard: None,
        auth: opts.auth.clone(),
        clock,
        cancel: Some(cancel),
        resilience: opts.resilience.clone(),
        // SLA history and catalog volumes describe the forward sync, not a
        // historical replay — a backfill must not pollute either.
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
        usage: opts.usage.clone(),
        // A backfill is bounded by its window, not a budget; the ceilings a
        // `budget:` block sets describe the forward sync.
        budget: None,
        budget_state: None,
        feed: Default::default(),
    }
}

/// Run a backfill. Returns the per-unit outcome table; `Err` only for
/// planning/gating/config failures (unit failures are reported in the
/// outcome and via a non-`Ok` summary the caller maps to an exit code).
pub async fn run_backfill(
    cfg: &PipelineConfig,
    opts: BackfillOptions,
) -> CliResult<BackfillOutcome> {
    let nodes = expand(&crate::partition::resolve_runtime(cfg).await?)?;
    let root = select_root(nodes, opts.row.as_deref())?;
    let mut root = root;

    // `--into`: redirect writes at a named sink template (staging-first).
    if let Some(name) = &opts.into_sink {
        let spec = cfg.pipeline.sinks.get(name).ok_or_else(|| {
            let mut available: Vec<&str> = cfg.pipeline.sinks.keys().map(String::as_str).collect();
            available.sort_unstable();
            CliError::Config(format!(
                "--into '{name}' does not name a sink template under pipeline.sinks — \
                 available: {}",
                if available.is_empty() {
                    "none".to_string()
                } else {
                    available.join(", ")
                }
            ))
        })?;
        root.sink = spec.clone();
        root.sink_ref = name.clone();
    }

    let time_mode = matches!(opts.range, BackfillRange::Time { .. });

    // ── Gates ────────────────────────────────────────────────────────────────
    if time_mode {
        let serialized = root.source.config.to_string();
        let source_window = match &opts.range {
            BackfillRange::Time { window, .. } => *window,
            BackfillRange::Bookmark { .. } => None,
        };
        if let Some(note) = super::spec::coarse_scope_note(&serialized, source_window) {
            return Err(CliError::Config(format!(
                "source '{}' is scoped to the backfill window only by a `${{now.*}}` token{note}: \
                 every window it shares would replay identical data. Use \
                 `${{backfill.start}}` / `${{backfill.end}}`, or a --window at least as long \
                 as the token changes",
                root.source.kind
            )));
        }
        if !has_scoping_tokens(&serialized) {
            return Err(CliError::Config(format!(
                "source '{}' is not scoped to the backfill window — its config references \
                 no `${{backfill.start}}` / `${{backfill.end}}` / `${{now.*}}` token, so every \
                 window would replay identical data. Add a window predicate (e.g. \
                 `query: … WHERE updated_at >= '${{backfill.start}}' AND updated_at < \
                 '${{backfill.end}}'`), or use --from-bookmark for bookmark-positioned \
                 sources",
                root.source.kind
            )));
        }
    } else if root.state.as_ref().is_none_or(|s| s.kind == "memory") {
        return Err(CliError::Config(
            "--from-bookmark requires a durable `state:` block (not `memory`) on the row — the \
             bookmark is seeded into the backfill's scoped state key, which the unit reads back \
             from that store"
                .into(),
        ));
    }
    if let BackfillRange::Bookmark {
        to: Some(_), field, ..
    } = &opts.range
        && field.is_none()
    {
        return Err(CliError::Config(
            "--to-bookmark requires --bookmark-field naming the record field the bound \
             applies to"
                .into(),
        ));
    }
    if !sink_dedups(&root) {
        tracing::warn!(
            sink = %root.sink.kind,
            "backfill sink is append-only — replaying an overlapping window will duplicate \
             rows. Recommended: `write_mode: upsert` with a `key` (or --into a staging sink)"
        );
    }

    // ── Plan ─────────────────────────────────────────────────────────────────
    let units = match &opts.range {
        BackfillRange::Time {
            from,
            to,
            window,
            tz,
        } => plan_windows(*from, *to, *window, *tz)?,
        BackfillRange::Bookmark { .. } => {
            let clock = chrono::Utc::now().fixed_offset();
            vec![BackfillUnit {
                id: "bookmark".into(),
                start: clock,
                end: clock,
            }]
        }
    };
    if units.len() > WARN_UNITS {
        tracing::warn!(
            units = units.len(),
            "large backfill plan — consider a bigger --window"
        );
    }
    let window = match &opts.range {
        BackfillRange::Time { window, .. } => *window,
        BackfillRange::Bookmark { .. } => None,
    };
    if units.len() > 1
        && let Some(how) = super::spec::replacing_unit_destination(&root, window)
    {
        let mut message =
            super::spec::replacing_destination_error(&root.id, &root.sink.kind, &how, units.len());
        message.push_str(
            &super::spec::coarse_scope_note(&root.sink.config.to_string(), window)
                .unwrap_or_default(),
        );
        return Err(CliError::Config(message));
    }
    let descriptor = progress_descriptor(&opts.range, &root)?;
    let rhash = range_hash(&descriptor);
    let marker_k = marker_key(&opts.pipeline_name, &rhash);

    // ── Marker (durable when a state store is configured) ────────────────────
    // The row's own store (`row.state` over `pipeline.state`): the one the
    // unit runs read their scoped bookmarks from.
    let store: Arc<dyn StateStore> = match root.state.as_ref() {
        Some(spec) => crate::state::build_state_store(spec).await?,
        None => {
            tracing::warn!(
                "no `state:` block — backfill progress is not durable and --resume will \
                 not survive a restart"
            );
            Arc::new(faucet_core::MemoryStateStore::new())
        }
    };
    let lease = if opts.dry_run {
        None
    } else {
        let run_id = uuid::Uuid::now_v7().to_string();
        let guard =
            crate::pipeline_state::lease::try_acquire(store.clone(), &marker_k, &run_id, false)
                .await
                .map_err(|held| CliError::LeaseHeld(held.message(&marker_k)))?
                .ok_or_else(|| {
                    CliError::Config("could not acquire the backfill progress lease".into())
                })?;
        Some(guard)
    };
    let outcome = async {
        let admission = if !opts.dry_run && root.state.as_ref().is_some_and(|s| s.kind != "memory")
        {
            Some(
                crate::sub_run::WriteAdmission::acquire(&root, &opts.pipeline_name, store.clone())
                    .await?,
            )
        } else {
            None
        };
        let lease_lost = lease
            .as_ref()
            .map_or_else(CancellationToken::new, |guard| guard.lost().child_token());
        let _watch = admission
            .as_ref()
            .map(|admission| admission.stop_on_loss(&lease_lost));
        let outcome = run_plan(
            root, opts, units, store, descriptor, rhash, marker_k, lease_lost,
        )
        .await;
        match admission {
            Some(admission) => admission.finish(outcome).await,
            None => outcome,
        }
    }
    .await;
    if let Some(guard) = lease {
        guard.release().await;
    }
    outcome
}

#[allow(clippy::too_many_arguments)]
async fn run_plan(
    root: ExpandedNode,
    opts: BackfillOptions,
    mut units: Vec<BackfillUnit>,
    store: Arc<dyn StateStore>,
    descriptor: String,
    rhash: String,
    marker_k: String,
    lease_lost: CancellationToken,
) -> CliResult<BackfillOutcome> {
    let time_mode = matches!(opts.range, BackfillRange::Time { .. });
    let window = match &opts.range {
        BackfillRange::Time { window, .. } => *window,
        BackfillRange::Bookmark { .. } => None,
    };
    let stored_marker = store
        .get(&marker_k)
        .await?
        .map(BackfillState::from_value)
        .transpose()?;
    if let Some(prior) = &stored_marker
        && prior.descriptor != descriptor
    {
        return Err(CliError::Config(
            "backfill progress contains a different identity for this state key".into(),
        ));
    }
    if !time_mode && let Some(prior) = &stored_marker {
        let clock = prior.bookmark_clock.ok_or_else(|| {
            CliError::Config("backfill progress is missing its bookmark clock".into())
        })?;
        if !opts.restart {
            units[0].start = clock;
            units[0].end = clock;
        }
    }
    if stored_marker.is_none() && !opts.restart && (!opts.dry_run || opts.resume) {
        let legacy = opts.range.legacy_descriptor(&root.id);
        let key = marker_key(&opts.pipeline_name, &range_hash(&legacy));
        if store.get(&key).await?.is_some() {
            return Err(CliError::Config(
                "previous backfill progress has no destination or bookmark-field identity; \
                 pass --restart to replay the range into the selected destination"
                    .into(),
            ));
        }
        if opts.resume {
            return Err(CliError::Config(
                "no saved backfill progress matches this range, destination, and bookmark field; \
                 omit --resume to start a new backfill"
                    .into(),
            ));
        }
    }
    let fresh = stored_marker.is_none() || opts.restart;
    let mut marker = match stored_marker {
        Some(prior) if opts.restart => {
            tracing::warn!(
                done = prior.done_count(),
                failed = prior.failed_count(),
                "--restart: discarding the previous progress marker for this range"
            );
            BackfillState::new(descriptor.clone())
        }
        Some(prior) => {
            if !opts.resume && !opts.dry_run {
                return Err(CliError::Config(format!(
                    "a previous backfill of this range exists ({} done, {} failed of {} \
                     planned) — pass --resume to continue it or --restart to start over",
                    prior.done_count(),
                    prior.failed_count(),
                    units.len()
                )));
            }
            prior
        }
        None => BackfillState::new(descriptor.clone()),
    };
    if !time_mode && fresh {
        marker.bookmark_clock = Some(units[0].start);
    }

    if !marker.record_plan(&units) && !fresh {
        tracing::warn!(
            "the unit boundaries planned for this backfill differ from the ones its progress \
             marker was written against (the window, the range or the time-zone data changed); \
             finished intervals still count only where they contain a whole window, so no data \
             is skipped, but some units may run again"
        );
    }
    let planned = units.len();
    let zone = match &opts.range {
        BackfillRange::Time { tz, .. } => tz.zone(),
        BackfillRange::Bookmark { .. } => faucet_core::time::Zone::UTC,
    };
    let (todo, skipped) = split_remaining(units.clone(), &marker, zone);
    for _ in 0..skipped {
        super::metrics::record_unit(&opts.pipeline_name, "skipped");
    }

    // ── Dry run: report the plan without executing ───────────────────────────
    if opts.dry_run {
        let reports = units
            .iter()
            .map(|u| UnitReport {
                unit: u.id.clone(),
                start: u.start.to_rfc3339(),
                end: u.end.to_rfc3339(),
                outcome: if marker.covers(u, zone) {
                    "skipped".into()
                } else {
                    "pending".into()
                },
                error: None,
            })
            .collect();
        return Ok(BackfillOutcome {
            descriptor,
            planned,
            skipped,
            succeeded: 0,
            failed: 0,
            dry_run: true,
            units: reports,
        });
    }

    // ── Execute ──────────────────────────────────────────────────────────────
    if opts.concurrency > 1
        && todo.len() > 1
        && let Some(dest) = super::spec::shared_unit_destination(&root, window)
    {
        let mut message = super::spec::shared_destination_error(&root.id, &root.sink.kind, &dest);
        message.push_str(&super::spec::coarse_scope_note(&dest, window).unwrap_or_default());
        return Err(CliError::Config(message));
    }
    let lease_error = || crate::pipeline_state::markers::RunMarkers::lease_lost_error(&marker_k);
    if lease_lost.is_cancelled() {
        return Err(lease_error());
    }
    if todo.is_empty() {
        return Ok(BackfillOutcome {
            descriptor,
            planned,
            skipped,
            succeeded: 0,
            failed: 0,
            dry_run: false,
            units: Vec::new(),
        });
    }
    if opts.restart {
        tokio::select! {
            biased;
            _ = lease_lost.cancelled() => return Err(lease_error()),
            result = clear_scoped_unit_state(&store, &opts.pipeline_name, &rhash, &units) => result?,
        }
    }
    let marker_value = marker.to_value()?;
    tokio::select! {
        biased;
        _ = lease_lost.cancelled() => return Err(lease_error()),
        result = store.put(&marker_k, &marker_value) => result?,
    }

    let cancel = match &opts.cancel {
        Some(token) => token.child_token(),
        None => {
            let token = CancellationToken::new();
            crate::replication::orchestrator::spawn_cancel_on_signal(token.clone());
            token
        }
    };
    let limit = opts.concurrency.max(1);
    let mut join = tokio::task::JoinSet::new();
    let opts = Arc::new(opts);
    let root = Arc::new(root);
    let total_todo = todo.len();
    let mut progress = Progress {
        marker,
        marker_k: marker_k.clone(),
        planned,
        reports: Vec::with_capacity(total_todo),
        succeeded: 0,
        failed: 0,
        lease_held: None,
    };

    // Spawn up to `limit` units at once and record each unit's outcome in the
    // durable marker as soon as it finishes — never only after the last unit
    // has been spawned — so a crash mid-backfill loses no completed unit.
    let mut todo = todo.into_iter();
    loop {
        while join.len() < limit && !cancel.is_cancelled() && !lease_lost.is_cancelled() {
            let Some(unit) = todo.next() else { break };
            let opts = opts.clone();
            let root = root.clone();
            let cfg_range = opts.range.clone();
            let store = store.clone();
            let cancel = cancel.clone();
            let rhash = rhash.clone();
            join.spawn(async move {
                let result = run_one_unit(
                    &root, &unit, &cfg_range, &rhash, fresh, &opts, &store, cancel,
                )
                .await;
                (unit, result)
            });
        }
        let joined = tokio::select! {
            biased;
            _ = lease_lost.cancelled() => {
                cancel.cancel();
                while join.join_next().await.is_some() {}
                return Err(lease_error());
            }
            joined = join.join_next() => joined,
        };
        let Some(joined) = joined else { break };
        let (unit, result) =
            joined.map_err(|e| CliError::Internal(format!("backfill unit task panicked: {e}")))?;
        let settled = tokio::select! {
            biased;
            _ = lease_lost.cancelled() => Err(lease_error()),
            result = progress.settle(unit, result, &store, &opts.pipeline_name, &cancel) => result,
        };
        if let Err(error) = settled {
            cancel.cancel();
            while join.join_next().await.is_some() {}
            return Err(error);
        }
    }
    let Progress {
        mut reports,
        succeeded,
        failed,
        lease_held,
        ..
    } = progress;
    if let Some(held) = lease_held {
        return Err(held);
    }
    reports.sort_by(|a, b| a.unit.cmp(&b.unit));
    Ok(BackfillOutcome {
        descriptor,
        planned,
        skipped,
        succeeded,
        failed,
        dry_run: false,
        units: reports,
    })
}

/// A running backfill's progress: the durable marker and the outcome table.
struct Progress {
    marker: BackfillState,
    marker_k: String,
    planned: usize,
    reports: Vec<UnitReport>,
    succeeded: usize,
    failed: usize,
    lease_held: Option<CliError>,
}

impl Progress {
    /// Record one finished unit: persist the marker, then the report.
    async fn settle(
        &mut self,
        unit: BackfillUnit,
        result: CliResult<()>,
        store: &Arc<dyn StateStore>,
        pipeline: &str,
        cancel: &CancellationToken,
    ) -> CliResult<()> {
        let (outcome, error) = match result {
            Ok(()) => {
                self.succeeded += 1;
                super::metrics::record_unit(pipeline, "ok");
                ("done".to_string(), None)
            }
            Err(e) => {
                self.failed += 1;
                super::metrics::record_unit(pipeline, "err");
                let msg = e.to_string();
                if matches!(e, CliError::LeaseHeld(_)) && self.lease_held.is_none() {
                    cancel.cancel();
                    self.lease_held = Some(e);
                }
                ("failed".to_string(), Some(msg))
            }
        };
        match &error {
            None => self.marker.mark_done_range(&unit),
            Some(e) => self.marker.mark_failed(&unit.id, e.clone()),
        }
        store.put(&self.marker_k, &self.marker.to_value()?).await?;
        super::metrics::set_progress(pipeline, self.marker.done_count(), self.planned);
        tracing::info!(
            unit = %unit.id,
            outcome = %outcome,
            done = self.marker.done_count(),
            failed = self.marker.failed_count(),
            planned = self.planned,
            "backfill unit finished"
        );
        self.reports.push(UnitReport {
            unit: unit.id.clone(),
            start: unit.start.to_rfc3339(),
            end: unit.end.to_rfc3339(),
            outcome,
            error,
        });
        Ok(())
    }
}

/// Delete every planned unit's scoped state key
/// (`{name}::backfill::{range_hash}::{unit}`). Called on `--restart` so a
/// re-backfill starts from scratch rather than silently resuming a surviving
/// bookmark (audit #321 H3).
async fn clear_scoped_unit_state(
    store: &Arc<dyn StateStore>,
    pipeline_name: &str,
    range_hash: &str,
    units: &[BackfillUnit],
) -> CliResult<()> {
    for unit in units {
        store
            .delete(&unit_state_key(pipeline_name, range_hash, &unit.id))
            .await?;
    }
    Ok(())
}

/// Run one unit end-to-end through the executor.
/// Seed a bookmark-mode unit's start: a fresh marker always starts at `from`,
/// a resumed one keeps a further-along position it already holds.
async fn seed_unit_bookmark(
    store: &Arc<dyn StateStore>,
    key: &str,
    from: &Value,
    fresh: bool,
) -> CliResult<()> {
    if fresh || store.get(key).await?.is_none() {
        store.put(key, from).await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_one_unit(
    root: &ExpandedNode,
    unit: &BackfillUnit,
    range: &BackfillRange,
    range_hash: &str,
    fresh: bool,
    opts: &BackfillOptions,
    store: &Arc<dyn StateStore>,
    cancel: CancellationToken,
) -> CliResult<()> {
    let time_mode = matches!(range, BackfillRange::Time { .. });
    let mut node = build_unit_node(root, unit, range_hash, time_mode)?;

    if let BackfillRange::Bookmark { from, to, field } = range {
        // A fresh marker always starts at `from`; a resumed unit keeps its own
        // further-along position.
        let key = unit_state_key(&opts.pipeline_name, range_hash, &unit.id);
        seed_unit_bookmark(store, &key, from, fresh).await?;
        // Upper bound: wrap the pre-built source so records past the bound
        // are dropped before transforms/sink.
        if let (Some(to), Some(field)) = (to, field) {
            let mut source_cfg = node.source.config.clone();
            crate::executor::resolve_now_inplace(&mut source_cfg, unit.start)?;
            let inner = crate::registry::build_source(
                &node.source.kind,
                source_cfg,
                &opts.auth,
                opts.resilience.as_ref().map(|r| &r.retry),
            )
            .await?;
            node.source_override = Some(crate::dlq_replay::reader::SourceOverride::new(Box::new(
                BoundedSource {
                    inner,
                    field: field.clone(),
                    to: to.clone(),
                },
            )));
        }
    }

    let summary =
        crate::runtime::run_local(vec![node], make_opts(opts, unit.start, cancel.clone())).await?;
    if let Some(held) = summary.lease_refusal() {
        return Err(held);
    }
    if summary.had_failures() {
        let detail = summary
            .invocations
            .iter()
            .find_map(|i| i.error.clone())
            .unwrap_or_else(|| "unknown error".to_string());
        return Err(CliError::Internal(format!(
            "unit {} failed: {detail}",
            unit.id
        )));
    }
    if cancel.is_cancelled() {
        // A flush-completing cancel mid-unit wrote a partial window — the
        // unit is NOT complete and must re-run on --resume.
        return Err(CliError::Internal(format!(
            "unit {} interrupted by shutdown before completion",
            unit.id
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {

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
    fn bounded_source_forwards_multi_table_hooks() {
        let wrapped = BoundedSource {
            inner: Box::new(RoutedSource),
            field: "id".into(),
            to: serde_json::json!(9),
        };
        assert_forwards_multi_table_hooks(&wrapped);
    }

    #[tokio::test]
    async fn bounded_source_forwards_every_hook_that_does_not_read_rows() {
        use faucet_conformance::forwarding::{HookSource, assert_source_forwards_every_hook};
        let probe = HookSource::default();
        let wrapped = BoundedSource {
            inner: Box::new(probe.clone()),
            field: "id".into(),
            to: serde_json::json!(9),
        };
        assert_source_forwards_every_hook(
            &wrapped,
            &probe,
            &[
                "fetch_all",
                "fetch_all_incremental",
                "supports_columnar",
                "stream_batches",
                "native_output_formats",
                "stream_native",
                "range_digest",
                "stream_scalar_pages",
            ],
        )
        .await;
        #[cfg(feature = "arrow")]
        assert!(
            faucet_core::Source::stream_scalar_pages(&wrapped, &Default::default(), 1).is_none()
        );
    }
    use super::*;
    use serde_json::json;

    fn parse_cfg(yaml: &str) -> PipelineConfig {
        crate::config::parse_with_extension(yaml, "yaml").unwrap()
    }

    const SCOPED: &str = r#"
version: 1
name: orders
pipeline:
  source:
    type: rest
    config: { url: "https://api.example.com/orders?since=${backfill.start}&until=${backfill.end}" }
  sink:
    type: file
    config: { path: ./out.jsonl, if_exists: append }
"#;

    fn time_range(
        from: &str,
        to: &str,
        window: Option<crate::backfill::plan::WindowStep>,
    ) -> BackfillRange {
        let tz: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        BackfillRange::Time {
            from: crate::backfill::plan::parse_boundary(from, tz).unwrap(),
            to: crate::backfill::plan::parse_boundary(to, tz).unwrap(),
            window,
            tz,
        }
    }

    fn base_opts(range: BackfillRange) -> BackfillOptions {
        BackfillOptions {
            pipeline_name: "orders".into(),
            execution: None,
            auth: crate::auth_catalog::AuthCatalog::default(),
            resilience: None,
            usage: Default::default(),
            range,
            concurrency: 2,
            row: None,
            into_sink: None,
            dry_run: true,
            resume: false,
            restart: false,
            cancel: None,
        }
    }

    #[tokio::test]
    async fn dry_run_plans_31_units_without_running() {
        let cfg = parse_cfg(SCOPED);
        let opts = base_opts(time_range(
            "2026-06-01",
            "2026-07-02",
            Some(crate::backfill::plan::WindowStep::Days(1)),
        ));
        let out = run_backfill(&cfg, opts).await.unwrap();
        assert!(out.dry_run);
        assert_eq!(out.planned, 31);
        assert_eq!(out.units.len(), 31);
        assert!(out.units.iter().all(|u| u.outcome == "pending"));
        assert_eq!(out.succeeded + out.failed, 0);
    }

    #[tokio::test]
    async fn unscoped_source_rejected_with_actionable_error() {
        let cfg = parse_cfg(
            r#"
version: 1
name: orders
pipeline:
  source: { type: rest, config: { url: "https://api.example.com/orders" } }
  sink:   { type: jsonl, config: { path: ./out.jsonl, append: true } }
"#,
        );
        let opts = base_opts(time_range("2026-06-01", "2026-06-02", None));
        let err = run_backfill(&cfg, opts).await.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("${backfill.start}"), "actionable: {msg}");
        assert!(
            msg.contains("--from-bookmark"),
            "suggests alternative: {msg}"
        );
    }

    /// A file rewritten on every run would keep only the last window.
    #[tokio::test]
    async fn units_may_not_rewrite_one_file() {
        let cfg = parse_cfg(&SCOPED.replace(
            "type: file\n    config: { path: ./out.jsonl, if_exists: append }",
            "type: jsonl\n    config: { path: ./out.jsonl }",
        ));
        let opts = base_opts(time_range(
            "2026-06-01",
            "2026-06-03",
            Some(crate::backfill::plan::WindowStep::Days(1)),
        ));
        let err = run_backfill(&cfg, opts).await.unwrap_err().to_string();
        assert!(
            err.contains("'./out.jsonl'") && err.contains("only the last"),
            "{err}"
        );
        // One window is one run.
        let one = base_opts(time_range("2026-06-01", "2026-06-03", None));
        assert_eq!(run_backfill(&cfg, one).await.unwrap().planned, 1);
    }

    /// A remote object republished on every run keeps only the last window,
    /// even one unit at a time.
    #[cfg(feature = "sink-s3")]
    #[tokio::test]
    async fn units_may_not_republish_one_object() {
        let cfg = parse_cfg(&SCOPED.replace(
            "type: file\n    config: { path: ./out.jsonl, if_exists: append }",
            "type: s3\n    config: { bucket: b, path: exports/orders.jsonl }",
        ));
        let opts = base_opts(time_range(
            "2026-06-01",
            "2026-06-03",
            Some(crate::backfill::plan::WindowStep::Days(1)),
        ));
        let err = run_backfill(&cfg, opts).await.unwrap_err().to_string();
        assert!(
            err.contains("s3://b/exports/orders.jsonl") && err.contains("only the last"),
            "{err}"
        );
        let appending = parse_cfg(&SCOPED.replace(
            "type: file\n    config: { path: ./out.jsonl, if_exists: append }",
            "type: s3\n    config: { bucket: b, prefix: exports/ }",
        ));
        let nodes = crate::expand::expand(&appending).unwrap();
        assert_eq!(
            super::super::spec::replacing_unit_destination(&nodes[0], None),
            None
        );
    }

    /// Hourly windows into a path scoped only by `${now.date}`: the units
    /// would share one file per day, so it is refused as an unscoped one is,
    /// with the token's granularity named (#1190 G-CLI-OTHER-A-M1).
    #[tokio::test]
    async fn an_hourly_backfill_into_a_day_scoped_destination_is_refused() {
        let day_scoped = SCOPED.replace("./out.jsonl", "\"./out-${now.date}.jsonl\"");
        let cfg = parse_cfg(&day_scoped);
        let mut opts = base_opts(time_range(
            "2026-06-01",
            "2026-06-02",
            Some(crate::backfill::plan::WindowStep::Absolute(
                chrono::Duration::hours(1),
            )),
        ));
        opts.dry_run = false;
        let err = run_backfill(&cfg, opts).await.unwrap_err().to_string();
        assert!(
            err.contains("every 1 day(s), the window is 1 hour(s)"),
            "{err}"
        );
        // Daily windows into the same destination are one file per window.
        let mut daily = base_opts(time_range(
            "2026-06-01",
            "2026-06-03",
            Some(crate::backfill::plan::WindowStep::Days(1)),
        ));
        daily.dry_run = true;
        assert!(run_backfill(&cfg, daily).await.is_ok());
    }

    #[tokio::test]
    async fn concurrent_units_may_not_share_a_file_destination() {
        let cfg = parse_cfg(SCOPED);
        let mut opts = base_opts(time_range(
            "2026-06-01",
            "2026-06-03",
            Some(crate::backfill::plan::WindowStep::Days(1)),
        ));
        opts.dry_run = false;
        let err = run_backfill(&cfg, opts).await.unwrap_err().to_string();
        assert!(
            err.contains("out.jsonl") && err.contains("--concurrency 1"),
            "{err}"
        );
        let scoped_sink = SCOPED.replace("./out.jsonl", "\"./out-${backfill.unit}.jsonl\"");
        let row = parse_cfg(&scoped_sink);
        let nodes = crate::expand::expand(&row).unwrap();
        assert_eq!(
            super::super::spec::shared_unit_destination(&nodes[0], None),
            None
        );
    }

    #[tokio::test]
    async fn bookmark_mode_requires_state_block() {
        let cfg = parse_cfg(SCOPED);
        let opts = base_opts(BackfillRange::Bookmark {
            from: json!("2026-01-01"),
            to: None,
            field: None,
        });
        let err = run_backfill(&cfg, opts).await.unwrap_err();
        assert!(err.to_string().contains("state"), "{err}");
    }

    #[tokio::test]
    async fn bookmark_mode_refuses_memory_state() {
        let cfg = parse_cfg(&format!(
            "{SCOPED}  state: {{ type: memory, config: {{}} }}\n"
        ));
        let opts = base_opts(BackfillRange::Bookmark {
            from: json!(1),
            to: None,
            field: None,
        });
        let err = run_backfill(&cfg, opts).await.unwrap_err().to_string();
        assert!(err.contains("not `memory`"), "{err}");
    }

    #[tokio::test]
    async fn to_bookmark_requires_field() {
        let cfg = parse_cfg(&format!(
            "{SCOPED}  state: {{ type: file, config: {{ path: ./st }} }}\n"
        ));
        let opts = base_opts(BackfillRange::Bookmark {
            from: json!(1),
            to: Some(json!(9)),
            field: None,
        });
        let err = run_backfill(&cfg, opts).await.unwrap_err();
        assert!(err.to_string().contains("--bookmark-field"), "{err}");
    }

    #[tokio::test]
    async fn into_unknown_sink_lists_available() {
        let cfg = parse_cfg(
            r#"
version: 1
name: orders
pipeline:
  sources:
    default:
      type: rest
      config: { url: "https://api.example.com/x?s=${backfill.start}" }
  sinks:
    default: { type: jsonl, config: { path: ./out.jsonl, append: true } }
    staging: { type: jsonl, config: { path: ./staging.jsonl } }
"#,
        );
        let mut opts = base_opts(time_range("2026-06-01", "2026-06-02", None));
        opts.into_sink = Some("nope".into());
        let err = run_backfill(&cfg, opts).await.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("staging"), "lists templates: {msg}");
    }

    #[tokio::test]
    async fn multiple_roots_require_row_selection() {
        let cfg = parse_cfg(
            r#"
version: 1
name: orders
pipeline:
  source:
    type: rest
    config: { url: "https://api.example.com/x?s=${backfill.start}" }
  sink: { type: jsonl, config: { path: ./out.jsonl, append: true } }
matrix:
  - id: a
  - id: b
"#,
        );
        let opts = base_opts(time_range("2026-06-01", "2026-06-02", None));
        let err = run_backfill(&cfg, opts).await.unwrap_err();
        assert!(err.to_string().contains("--row"), "{err}");

        let mut opts = base_opts(time_range("2026-06-01", "2026-06-02", None));
        opts.row = Some("b".into());
        let out = run_backfill(&cfg, opts).await.unwrap();
        assert_eq!(out.planned, 1);

        let mut opts = base_opts(time_range("2026-06-01", "2026-06-02", None));
        opts.row = Some("zzz".into());
        let err = run_backfill(&cfg, opts).await.unwrap_err();
        assert!(err.to_string().contains("available: a, b"), "{err}");
    }

    #[test]
    fn unit_node_is_namespaced_and_at_least_once() {
        let cfg = parse_cfg(SCOPED);
        let root = select_root(expand(&cfg).unwrap(), None).unwrap();
        let tz: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let unit = BackfillUnit {
            id: "20260601T000000Z".into(),
            start: crate::backfill::plan::parse_boundary("2026-06-01", tz).unwrap(),
            end: crate::backfill::plan::parse_boundary("2026-06-02", tz).unwrap(),
        };
        let mut scoped = root.clone();
        scoped.transforms = vec![crate::config::TransformSpec {
            kind: "set".into(),
            config: json!({"values": {"window": "${backfill.unit}", "from": "${backfill.start_date}"}}),
        }];
        scoped.cleanup_scope = Some(std::collections::BTreeMap::from([(
            "tenant".to_string(),
            json!("t1"),
        )]));
        scoped.legacy_state_ids = vec!["old".into()];
        scoped.depends_on = vec!["other".into()];
        scoped.sla = Some(serde_json::from_value(json!({"min_rows_per_run": 10})).unwrap());
        let node = build_unit_node(&scoped, &unit, "0123456789abcdef", true).unwrap();
        assert!(node.legacy_state_ids.is_empty() && node.depends_on.is_empty());
        assert!(node.sla.is_none() && node.profiling.is_none());
        assert!(
            node.cleanup_scope.is_none(),
            "a window must never sweep the scope (#789 CLI-24)"
        );
        assert_eq!(node.id, "backfill::0123456789abcdef::20260601T000000Z");
        assert_eq!(node.delivery, faucet_core::DeliveryMode::AtLeastOnce);
        let url = node.source.config["url"].as_str().unwrap();
        assert!(url.contains("since=2026-06-01T00:00:00+00:00"), "{url}");
        assert!(url.contains("until=2026-06-02T00:00:00+00:00"), "{url}");
        assert_eq!(
            node.transforms[0].config["values"],
            json!({"window": "20260601T000000Z", "from": "2026-06-01"})
        );
    }

    #[tokio::test]
    async fn restart_clears_scoped_unit_state() {
        // #321 H3: --restart must delete each planned unit's scoped bookmark so
        // the run genuinely starts over. A surviving bookmark would otherwise
        // make run_one_unit skip its re-seed and resume mid-range.
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let key = unit_state_key("orders", "h", "bookmark");
        store.put(&key, &json!(500)).await.unwrap();

        let tz: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let unit = BackfillUnit {
            id: "bookmark".into(),
            start: crate::backfill::plan::parse_boundary("2026-06-01", tz).unwrap(),
            end: crate::backfill::plan::parse_boundary("2026-06-02", tz).unwrap(),
        };
        clear_scoped_unit_state(&store, "orders", "h", std::slice::from_ref(&unit))
            .await
            .unwrap();
        assert_eq!(
            store.get(&key).await.unwrap(),
            None,
            "restart must delete the surviving scoped bookmark"
        );
    }

    #[test]
    fn units_of_different_ranges_never_share_a_bookmark() {
        let a = BackfillRange::Bookmark {
            from: json!(1),
            to: None,
            field: None,
        };
        let b = BackfillRange::Bookmark {
            from: json!(900),
            to: None,
            field: None,
        };
        let root = crate::expand::expand(&parse_cfg(SCOPED)).unwrap().remove(0);
        let key = |r: &BackfillRange, row: &str| {
            let mut root = root.clone();
            root.id = row.into();
            let descriptor = progress_descriptor(r, &root).unwrap();
            unit_state_key("orders", &range_hash(&descriptor), "bookmark")
        };
        assert_ne!(key(&a, "orders"), key(&b, "orders"));
        assert_ne!(key(&a, "orders"), key(&a, "refunds"));
        assert_eq!(key(&a, "orders"), key(&a, "orders"));
    }

    #[tokio::test]
    async fn a_fresh_marker_reseeds_the_start_and_a_resume_keeps_progress() {
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let key = unit_state_key("orders", "h", "bookmark");
        store.put(&key, &json!(500)).await.unwrap();
        seed_unit_bookmark(&store, &key, &json!(1), false)
            .await
            .unwrap();
        assert_eq!(store.get(&key).await.unwrap(), Some(json!(500)));
        seed_unit_bookmark(&store, &key, &json!(1), true)
            .await
            .unwrap();
        assert_eq!(store.get(&key).await.unwrap(), Some(json!(1)));
        store.delete(&key).await.unwrap();
        seed_unit_bookmark(&store, &key, &json!(7), false)
            .await
            .unwrap();
        assert_eq!(store.get(&key).await.unwrap(), Some(json!(7)));
    }

    #[test]
    fn legacy_descriptor_distinguishes_ranges_and_rows() {
        let r1 = time_range("2026-06-01", "2026-07-01", None).legacy_descriptor("a");
        let r2 = time_range("2026-06-01", "2026-07-01", None).legacy_descriptor("b");
        let r3 = time_range("2026-06-01", "2026-07-02", None).legacy_descriptor("a");
        assert_ne!(r1, r2);
        assert_ne!(r1, r3);
        let b = BackfillRange::Bookmark {
            from: json!(5),
            to: Some(json!(9)),
            field: Some("id".into()),
        }
        .legacy_descriptor("a");
        assert!(b.starts_with("bookmark|"), "{b}");
    }

    // ── BoundedSource ────────────────────────────────────────────────────────

    struct FixtureSource(Vec<Value>);

    #[faucet_core::async_trait]
    impl faucet_core::Source for FixtureSource {
        async fn fetch_with_context(
            &self,
            _c: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn bounded_source_drops_records_past_the_bound() {
        use faucet_core::Source as _;
        use futures::StreamExt;
        let inner = FixtureSource(vec![
            json!({"id": 1, "ts": "2026-06-01"}),
            json!({"id": 2, "ts": "2026-06-15"}),
            json!({"id": 3, "ts": "2026-07-05"}),
            json!({"id": 4}), // missing field → kept
        ]);
        let bounded = BoundedSource {
            inner: Box::new(inner),
            field: "ts".into(),
            to: json!("2026-06-30"),
        };
        let ctx = std::collections::HashMap::new();
        let records = bounded.fetch_with_context(&ctx).await.unwrap();
        let ids: Vec<i64> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, vec![1, 2, 4], "record past the bound dropped");

        let mut pages = bounded.stream_pages(&ctx, 10);
        let page = pages.next().await.unwrap().unwrap();
        assert_eq!(page.records.len(), 3);
        drop(pages);
        bounded.set_roundtrip_recorder(std::sync::Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Source,
                "p",
                "r",
                "fixture",
            ),
        ));
        bounded.set_run_clock(chrono::Utc::now());
        assert!(!bounded.set_cancel(faucet_core::CancellationToken::new()));
    }
}
