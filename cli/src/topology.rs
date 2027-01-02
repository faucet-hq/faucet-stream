//! Topology mode (issues #71 / #72): build and run a
//! [`faucet_core::Topology`] from a config's `pipeline.nodes` / `edges` block.
//!
//! When `pipeline.nodes` is non-empty the pipeline runs as an explicit node
//! graph rather than a matrix. This module resolves each node's connector
//! templates, compiles its transforms, wires the edges, and drives the core
//! topology executor — reusing [`crate::registry`] for connector construction
//! and [`crate::state`] / [`crate::executor::build_dlq_config`] for the
//! sink-side plumbing.

use crate::auth_catalog::AuthCatalog;
use crate::config::{ConnectorSpec, NodeSpec, PipelineConfig, TransformSpec};
use crate::error::{CliError, CliResult};
use crate::executor::{InvocationErrorKind, InvocationOutcome, RunSummary};
use crate::merge::merge_value;
use crate::registry::{build_sink, build_source};
use crate::transforms::compile_transforms;
use chrono::{DateTime, FixedOffset};
use faucet_core::stage::compile_stage;
use faucet_core::topology::{
    JoinConfig, JoinNode, NodeKind, Topology, TopologyGovernance, TopologyOnError, TopologyOptions,
};
use serde_json::Value;
use std::collections::HashMap;
use tokio_util::sync::CancellationToken;

/// Whether the config selects topology mode (a non-empty `pipeline.nodes`).
pub fn is_topology(cfg: &PipelineConfig) -> bool {
    !cfg.pipeline.nodes.is_empty()
}

/// Per-run knobs for topology mode, mirroring the matrix path's
/// [`crate::executor::ExecuteOptions`] subset that applies to a node graph.
#[derive(Default, Clone)]
pub struct TopologyRunOptions {
    /// External cancellation (serve run-cancel / timeout / shutdown, TUI quit).
    pub cancel: Option<CancellationToken>,
    /// Preview: build no real sinks, count records instead, and never persist a
    /// bookmark (#456 C2).
    pub dry_run: bool,
    /// Preview: stop after this many records per sink, and never persist a
    /// bookmark (#456 C2).
    pub limit: Option<usize>,
    /// Clock backing `${now.*}` in node configs. `None` = process start.
    pub clock: Option<DateTime<FixedOffset>>,
    /// Run budget (#703): applied to every real sink node, and its
    /// `allowed_sinks` to every sink node's template and kind (#789 CLI-16).
    pub budget: Option<faucet_core::BudgetSpec>,
    /// Run id, so a caller (serve) can attribute the run to its own id. A
    /// fresh UUIDv7 when `None`.
    pub run_id: Option<String>,
    /// Start even when another run holds a sink node's live lease (`--force`).
    pub force_lease: bool,
}

impl TopologyRunOptions {
    /// The effective `${now.*}` clock.
    fn clock(&self) -> DateTime<FixedOffset> {
        self.clock
            .unwrap_or_else(|| chrono::Utc::now().fixed_offset())
    }

    /// Whether the graph must leave bookmarks and run outcomes untouched.
    fn is_preview(&self) -> bool {
        self.dry_run || self.limit.is_some()
    }
}

/// Top-level blocks that topology mode parses but does **not** act on.
///
/// Only `usage:` — a pricing table for reports a node graph does not produce.
/// Every block that carries a guarantee is either applied to the graph (the
/// governance passes and `resilience:` per sink node, #456 C3; `sla:` /
/// `notifications:` / `lineage:` / `catalog:` per sink node, #459; `budget:`,
/// `metadata_columns:` and `reconcile:` per sink node, #789 CLI-16) or refused by
/// [`validate_topology_spec`] (`verify:`, `rollback:`).
///
/// The mechanism is kept deliberately. A declared-but-inert block is the worst
/// kind of silence — the operator believes a guarantee is in force when nothing
/// is enforcing it — so if a future block lands in matrix mode before topology
/// mode, list it here and `faucet validate` will say so out loud rather than
/// printing a clean bill of health.
pub fn inert_blocks(cfg: &PipelineConfig) -> Vec<(&'static str, &'static str)> {
    let mut inert = Vec::new();
    if cfg.usage.is_some() {
        inert.push((
            "usage",
            "a node graph records no usage or cost estimate for its runs",
        ));
    }
    inert
}

/// Config-level graph validation: the checks that need only the `nodes:` /
/// `edges:` spec, no connectors. Run as a fail-fast prelude to
/// [`build_topology`] (so a wiring typo is reported before any client is
/// constructed) and standalone by the template registry, which validates a
/// config it must not build connectors for (#444).
///
/// Node **arity** (a tee's fan-out, a join's labelled inputs, …) is validated by
/// [`faucet_core::topology::Topology::validate`] once the graph is built —
/// deliberately not re-implemented here, so the two can never disagree.
pub fn validate_topology_spec(cfg: &PipelineConfig) -> CliResult<()> {
    if !cfg.matrix.is_empty() {
        return Err(CliError::MatrixAndNodesBothPresent);
    }
    // Exactly-once in a node graph (#458). Each sink node commits under its own
    // scope, so the requirements are the matrix ones applied per node — plus a
    // single-source restriction, because nothing records which source a given
    // sink's bookmark came from. Checked here, at config-load time, so an
    // unsupported combination never runs *as if* it were exactly-once (#456 H2).
    if cfg.delivery == faucet_core::DeliveryMode::ExactlyOnce {
        validate_exactly_once(cfg)?;
    }
    refuse_graph_blocks(cfg)?;
    refuse_destructive_sources(cfg)?;
    refuse_stateless_cdc_sources(cfg)?;
    refuse_unresolved_node_refs(cfg)?;
    crate::expand::check_sla_and_profiling(
        "topology",
        cfg.sla.as_ref(),
        cfg.profiling.as_ref(),
        cfg.pipeline.state.as_ref(),
    )?;
    validate_governance(cfg)?;
    let spec = &cfg.pipeline;
    let mut known: Vec<String> = spec.nodes.keys().cloned().collect();
    known.sort_unstable();
    for edge in &spec.edges {
        for endpoint in [&edge.from, &edge.to] {
            if !spec.nodes.contains_key(endpoint) {
                return Err(CliError::EdgeEndpointMissing {
                    name: endpoint.clone(),
                    known: known.clone(),
                });
            }
        }
    }
    Ok(())
}

/// A `${vars.*}` / `${sources.*}` / `${sinks.*}` reference still present in a
/// node config was never resolved (the config was built without
/// `resolve_config_refs`), and the connector would receive it literally
/// (#789 CLI-62).
fn refuse_unresolved_node_refs(cfg: &PipelineConfig) -> CliResult<()> {
    fn find(v: &Value) -> Option<String> {
        match v {
            Value::String(s) => crate::interpolate::iter_directives(s).find_map(|(t, d)| {
                matches!(
                    d,
                    crate::interpolate::Directive::Deferred { id, .. }
                        if matches!(id, "vars" | "sources" | "sinks")
                )
                .then(|| t.to_string())
            }),
            Value::Array(a) => a.iter().find_map(find),
            Value::Object(m) => m.values().find_map(find),
            _ => None,
        }
    }
    let mut ids: Vec<&String> = cfg.pipeline.nodes.keys().collect();
    ids.sort();
    for id in ids {
        let token = match &cfg.pipeline.nodes[id] {
            NodeSpec::Source { config, .. } | NodeSpec::Sink { config, .. } => {
                config.as_ref().and_then(find)
            }
            NodeSpec::Transform { transforms } => transforms.iter().find_map(|t| find(&t.config)),
            _ => None,
        };
        if let Some(token) = token {
            return Err(CliError::Config(format!(
                "topology node '{id}': `{token}` was never resolved — load the config through \
                 `PipelineConfig::from_path*` / `from_text`, which resolve `vars:` and template \
                 references"
            )));
        }
    }
    Ok(())
}

/// Compile the governance blocks and apply the gates a matrix row gets at
/// expand time, so a topology that cannot run fails `validate` (and fails
/// before any lineage START is emitted) rather than mid-run: a quarantining
/// quality / contract / drift policy needs a `dlq:`, and `on_drift: evolve`
/// needs every sink node to support schema evolution (#789 CLI-83).
fn validate_governance(cfg: &PipelineConfig) -> CliResult<()> {
    build_governance(cfg)?;
    let mut quarantines: Vec<&str> = Vec::new();
    #[cfg(feature = "quality")]
    if let Some(q) = cfg.pipeline.quality.as_ref()
        && faucet_core::CompiledQuality::compile(q)
            .map(|c| c.requires_dlq())
            .unwrap_or(false)
    {
        quarantines.push("quality");
    }
    #[cfg(feature = "contract")]
    if let Some(c) = cfg.pipeline.contract.as_ref()
        && faucet_core::CompiledContract::compile(c)
            .map(|c| c.requires_dlq())
            .unwrap_or(false)
    {
        quarantines.push("contract");
    }
    let drift = cfg
        .pipeline
        .schema
        .as_ref()
        .map(faucet_core::SchemaDriftPolicy::compile);
    if drift.as_ref().is_some_and(|d| d.requires_dlq()) {
        quarantines.push("schema");
    }
    if !quarantines.is_empty() && cfg.pipeline.dlq.is_none() {
        return Err(CliError::Config(format!(
            "topology: the {} block quarantines records, which needs a `dlq:` block to route \
             them to",
            quarantines.join(" / ")
        )));
    }
    if drift
        .as_ref()
        .is_some_and(|d| d.on_drift == faucet_core::OnDrift::Evolve)
    {
        for (id, kind, config) in sink_nodes(cfg)? {
            if !crate::registry::sink_capabilities(&kind, &config).schema_evolution() {
                return Err(CliError::Config(format!(
                    "sink node '{id}': schema.on_drift: evolve is not supported by sink \
                     '{kind}' — use warn, ignore, quarantine or fail"
                )));
            }
        }
    }
    if drift
        .as_ref()
        .is_some_and(|d| d.on_drift == faucet_core::OnDrift::Fail)
    {
        use faucet_core::compat::Feature;
        for (id, kind, config) in sink_nodes(cfg)? {
            let caps = crate::registry::sink_capabilities(&kind, &config);
            if let Some((_, _, reason)) = faucet_core::compat::refusals(
                &[Feature::SchemaDrift, Feature::SchemaDriftFail],
                Some(&caps),
            )
            .first()
            {
                return Err(CliError::Config(format!(
                    "sink node '{id}': {reason} (sink '{kind}')"
                )));
            }
        }
    }
    Ok(())
}

/// Refuse queue sources that ack messages as they are read: a graph polls its
/// sources ahead of its sinks, so a failed or cancelled sink would lose
/// messages that were already acked (#789 MSG-14). `Topology::validate`
/// refuses the built source too; this catches it at config-load time.
fn refuse_destructive_sources(cfg: &PipelineConfig) -> CliResult<()> {
    let mut ids: Vec<&String> = cfg.pipeline.nodes.keys().collect();
    ids.sort();
    for id in ids {
        let NodeSpec::Source {
            template,
            kind,
            config,
        } = &cfg.pipeline.nodes[id]
        else {
            continue;
        };
        let Ok((kind, config)) = resolve_connector(
            &cfg.pipeline.sources,
            &cfg.pipeline.source,
            template.as_deref(),
            kind.as_deref(),
            config.as_ref(),
            id,
            "source",
        ) else {
            continue;
        };
        if crate::registry::source_kind_consumes_destructively(&kind, &config) {
            let escape = if kind == "webhook" {
                ", or set `ack: on_receive` on the source"
            } else {
                ""
            };
            return Err(CliError::Config(format!(
                "topology source node '{id}' (`{kind}`) consumes what it reads (a queue \
                 acknowledges messages, a webhook answers its senders), and a graph polls its \
                 sources ahead of its sinks, so a failed or cancelled sink would lose what was \
                 already acknowledged; run this source in a linear pipeline instead{escape}"
            )));
        }
    }
    Ok(())
}

/// The matrix-row postgres-cdc `state:` gate, applied to every source node.
fn refuse_stateless_cdc_sources(cfg: &PipelineConfig) -> CliResult<()> {
    let mut ids: Vec<&String> = cfg.pipeline.nodes.keys().collect();
    ids.sort();
    for id in ids {
        let NodeSpec::Source {
            template,
            kind,
            config,
        } = &cfg.pipeline.nodes[id]
        else {
            continue;
        };
        let Ok((kind, resolved)) = resolve_connector(
            &cfg.pipeline.sources,
            &cfg.pipeline.source,
            template.as_deref(),
            kind.as_deref(),
            config.as_ref(),
            id,
            "source",
        ) else {
            continue;
        };
        // A graph runs no cleanup, so the destination rows of records a
        // complete read did not see would silently survive.
        if crate::registry::source_capabilities(&kind, &resolved).complete_reads() {
            return Err(CliError::Config(format!(
                "topology source node '{id}': source '{kind}' can read its whole dataset in one \
                 run (for dynamodb: `on_gap: resnapshot`) and then delete the destination rows it \
                 did not see, which a node graph cannot do — use a matrix pipeline, or \
                 `on_gap: fail`"
            )));
        }
        crate::expand::check_postgres_cdc_state(
            &format!("topology source node '{id}'"),
            &kind,
            cfg.pipeline.state.as_ref(),
        )?;
    }
    Ok(())
}

/// Refuse the blocks a node graph cannot honour, and check the ones it applies
/// (#789 CLI-16). A block that parses but does nothing is worse than an error:
/// the operator believes a guarantee is in force when nothing enforces it.
///
/// - `verify:` compares a destination with *its* source through one transform
///   chain. A graph sink is fed through tees, merges and joins, so it has no
///   single source to compare against.
/// - `rollback:` journals per matrix row and undoes a run through that row's
///   run marker; a node graph has no rows to journal or locate a run under.
fn refuse_graph_blocks(cfg: &PipelineConfig) -> CliResult<()> {
    if cfg.verify.is_some() {
        return Err(CliError::Config(
            "`verify:` is not supported in topology mode (`pipeline.nodes`): a node graph's \
             sink is fed through tees, merges and joins rather than one source and one \
             transform chain, so there is no source to compare its rows against. Verify a \
             matrix config instead"
                .into(),
        ));
    }
    if cfg.rollback.as_ref().is_some_and(|r| r.enabled) {
        return Err(CliError::Config(
            "`rollback:` is not supported in topology mode (`pipeline.nodes`): runs are \
             journaled and undone per matrix row, and a node graph has none. Remove the \
             block or set `rollback.enabled: false`"
                .into(),
        ));
    }
    if let Some(spec) = &cfg.reconcile {
        spec.validate()?;
    }
    if let Some(budget) = &cfg.budget {
        budget.validate().map_err(CliError::Config)?;
    }
    if cfg.delivery == faucet_core::DeliveryMode::ExactlyOnce
        && let Some((id, _, _)) = sink_nodes(cfg)?
            .into_iter()
            .find(|(_, _, c)| c.get("write_mode").and_then(Value::as_str) == Some("overwrite"))
    {
        return Err(CliError::Config(format!(
            "sink node '{id}': `write_mode: overwrite` is incompatible with `delivery: \
             exactly_once` — an overwrite swaps the whole destination at the end of the run, \
             so there is no per-page watermark to commit"
        )));
    }
    Ok(())
}

/// `allowed_sinks` of a run budget, checked against every sink node's template
/// name and connector kind before anything runs — the graph analogue of the
/// matrix executor's `check_budget_sinks`.
fn check_budget_sinks(
    cfg: &PipelineConfig,
    budget: Option<&faucet_core::BudgetSpec>,
) -> CliResult<()> {
    let Some(budget) = budget.filter(|b| !b.allowed_sinks.is_empty()) else {
        return Ok(());
    };
    for (id, node) in &cfg.pipeline.nodes {
        let NodeSpec::Sink { template, .. } = node else {
            continue;
        };
        let template = template.as_deref().unwrap_or("default");
        let kind = resolved_node_kind(cfg, node).unwrap_or_default();
        if !budget.sink_allowed(template, &kind) {
            return Err(CliError::BudgetSinkNotAllowed {
                row: id.clone(),
                sink: format!("{template} ({kind})"),
                allowed: budget.allowed_sinks.join(", "),
            });
        }
    }
    Ok(())
}

/// Per-sink-node run-budget state, so the run can turn a duration verdict into
/// that node's failure. The timers stop when this is dropped.
#[derive(Default)]
pub struct TopologyBudgets {
    states: HashMap<String, faucet_core::BudgetHandle>,
    /// Each sink node's governance and the ids its masking rules are scoped
    /// by, so the run can attach that node's governed DLQ (#870).
    governance: HashMap<String, (faucet_core::Governance, Vec<String>)>,
    /// Rows each sink node's `--limit` cap held back on the per-row path,
    /// which the node report counts as written.
    limit_padded: HashMap<String, std::sync::Arc<std::sync::atomic::AtomicUsize>>,
}

impl TopologyBudgets {
    /// Take the rows the `--limit` cap held back out of each sink node's
    /// written count.
    fn unpad(&self, reported: &mut faucet_core::topology::TopologyRun) {
        use std::sync::atomic::Ordering;
        for node in reported.nodes.iter_mut() {
            if let Some(p) = self.limit_padded.get(&node.node_id) {
                node.records = node.records.saturating_sub(p.load(Ordering::Relaxed));
            }
        }
        for (id, records) in reported.result.per_sink.iter_mut() {
            if let Some(p) = self.limit_padded.get(id) {
                *records = records.saturating_sub(p.load(Ordering::Relaxed));
            }
        }
    }

    /// `(sink node id, error)` for every node whose budget ran out.
    fn verdicts(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = self
            .states
            .iter()
            .filter_map(|(id, h)| h.stopped().map(|v| (id.clone(), v.error().to_string())))
            .collect();
        out.sort();
        out
    }
}

/// The connector kind a source/sink node resolves to, without building anything.
///
/// Mirrors [`resolve_connector`]'s kind precedence (inline `type` override, else
/// the referenced template, else the legacy singular block) so the gate below and
/// the builder can never disagree about what a node *is*.
fn resolved_node_kind(cfg: &PipelineConfig, node: &NodeSpec) -> Option<String> {
    let (template, kind, templates, legacy) = match node {
        NodeSpec::Source { template, kind, .. } => {
            (template, kind, &cfg.pipeline.sources, &cfg.pipeline.source)
        }
        NodeSpec::Sink { template, kind, .. } => {
            (template, kind, &cfg.pipeline.sinks, &cfg.pipeline.sink)
        }
        _ => return None,
    };
    if let Some(k) = kind {
        return Some(k.clone());
    }
    let name = template.as_deref().unwrap_or("default");
    templates
        .get(name)
        .or(if name == "default" {
            legacy.as_ref()
        } else {
            None
        })
        .map(|t| t.kind.clone())
}

/// The four atomic-watermark requirements, per node, plus the single-source rule.
///
/// Ordered so the message names the *limiting* side. A node graph supports only
/// the atomic-watermark mechanism; the keyed-upsert alternative matrix mode
/// accepts is not offered here, so the messages point at what a graph can do
/// instead (#789 CLI-84).
fn validate_exactly_once(cfg: &PipelineConfig) -> CliResult<()> {
    let nodes = &cfg.pipeline.nodes;
    let sources: Vec<(&String, String)> = nodes
        .iter()
        .filter(|(_, n)| matches!(n, NodeSpec::Source { .. }))
        .map(|(id, n)| (id, resolved_node_kind(cfg, n).unwrap_or_default()))
        .collect();
    let sinks: Vec<(&String, String)> = nodes
        .iter()
        .filter(|(_, n)| matches!(n, NodeSpec::Sink { .. }))
        .map(|(id, n)| (id, resolved_node_kind(cfg, n).unwrap_or_default()))
        .collect();

    // 1. One source. A sink's bookmark records the position of whichever source
    //    fed its pages, and the graph does not record which one — so with several
    //    sources there is no sound resume point to anchor the watermark against.
    if sources.len() != 1 {
        return Err(CliError::Config(format!(
            "`delivery: exactly_once` needs exactly one source node; this graph has {}. A \
             sink's commit watermark is only meaningful against a known source position, and \
             nothing records which source fed a given page. Split the graph into one pipeline \
             per source, or keep `delivery: at_least_once` and write with `write_mode: upsert` \
             + `key`, whose replays overwrite the same rows (a node graph does not report \
             that as exactly-once)",
            sources.len()
        )));
    }
    // 2. The source must replay deterministically.
    let (src_id, src_kind) = &sources[0];
    if !crate::registry::source_kind_capabilities(src_kind).exactly_once() {
        return Err(CliError::Config(format!(
            "node '{src_id}': `delivery: exactly_once` is not supported by source '{src_kind}' \
             (deterministic-replay sources only: {})",
            crate::registry::source_kinds_where(|c| c.exactly_once()).join(", ")
        )));
    }
    // 3. Every sink must commit data + token atomically.
    for (id, kind) in &sinks {
        if !crate::registry::sink_kind_capabilities(kind).idempotent_writes() {
            return Err(CliError::Config(format!(
                "node '{id}': `delivery: exactly_once` is not supported by sink '{kind}' \
                 (sinks that commit a watermark atomically: {}). Every sink node must qualify — \
                 each one keeps its own watermark. A keyed upsert sink is not accepted in a node \
                 graph: keep `delivery: at_least_once` with `write_mode: upsert` + `key`, or run \
                 it as a matrix pipeline, which reports that as effectively-once",
                crate::registry::sink_kinds_where(|c| c.idempotent_writes()).join(", ")
            )));
        }
    }
    // 4. A replay that straddles a sink's committed position is trimmed per
    //    record by the source's position fields, so a transform node must not
    //    remove them unless every sink deduplicates by key.
    let fields = crate::registry::source_position_fields(src_kind);
    if !fields.is_empty() && !sink_nodes(cfg)?.iter().all(|(_, _, c)| keyed_sink(c)) {
        for (id, node) in nodes {
            let NodeSpec::Transform { transforms } = node else {
                continue;
            };
            if let Some(t) = transforms.iter().find(|t| may_remove_fields(t, fields)) {
                return Err(CliError::Config(format!(
                    "node '{id}': `delivery: exactly_once` with source '{src_kind}' needs the \
                     records to keep {} until the sink — a replay after a crash tells by them \
                     which records a sink already committed — and the `{}` transform can \
                     remove or change them. Keep those fields (list them in a `select`), or \
                     write with `write_mode: upsert` + `key` on every sink",
                    fields
                        .iter()
                        .map(|f| format!("`{f}`"))
                        .collect::<Vec<_>>()
                        .join(", "),
                    t.kind
                )));
            }
        }
    }
    // 5. Durable state — the per-node sequence has to survive a restart.
    match cfg.pipeline.state.as_ref() {
        None => {
            return Err(CliError::Config(
                "`delivery: exactly_once` requires a durable `state:` block: each sink node \
                 persists its commit sequence there, and without it every restart would \
                 re-commit from zero"
                    .into(),
            ));
        }
        Some(state) if state.kind == "memory" => {
            return Err(CliError::Config(
                "`delivery: exactly_once` requires a durable `state:` block, and `memory` does \
                 not survive the process. Use `file`, `redis`, or `postgres`"
                    .into(),
            ));
        }
        Some(_) => {}
    }
    // 6. No DLQ — routing a row aside breaks the all-or-nothing page commit.
    if cfg.pipeline.dlq.is_some() {
        return Err(CliError::Config(
            "`delivery: exactly_once` is incompatible with a `dlq:` block in this version: a \
             page's rows and its commit token are written as one unit, so a partial page \
             cannot be split off to a dead-letter queue"
                .into(),
        ));
    }
    Ok(())
}

/// A sink config writing with `write_mode: upsert|delete` and a `key`, whose
/// replays overwrite the same rows.
fn keyed_sink(config: &Value) -> bool {
    matches!(
        config.get("write_mode").and_then(Value::as_str),
        Some("upsert" | "delete")
    ) && config
        .get("key")
        .and_then(Value::as_array)
        .is_some_and(|k| !k.is_empty())
}

/// Whether transform `t` can remove or rewrite any of the top-level `fields`.
/// Unknown and opaque transforms (`sql`, `wasm`, `cdc_unwrap`, key renames)
/// are assumed to.
fn may_remove_fields(t: &TransformSpec, fields: &[&str]) -> bool {
    fn mentions(v: &Value, field: &str) -> bool {
        match v {
            Value::String(s) => s == field || s.starts_with(&format!("{field}.")),
            Value::Array(items) => items.iter().any(|i| mentions(i, field)),
            Value::Object(map) => map.iter().any(|(k, v)| k == field || mentions(v, field)),
            _ => false,
        }
    }
    let named = |f: &&str| mentions(&t.config, f);
    match t.kind.as_str() {
        "filter" => false,
        "flatten" => fields.contains(&"resume_token"),
        "select" => !fields.iter().all(|f| {
            t.config
                .get("fields")
                .and_then(Value::as_array)
                .is_some_and(|keep| keep.iter().any(|k| k.as_str() == Some(f)))
        }),
        "drop" | "rename_field" | "set" | "cast" | "redact" | "value_case" | "spell_symbols"
        | "hash" | "json_encode" | "json_parse" | "coalesce" | "split_join" | "lookup"
        | "explode" => fields.iter().any(named),
        _ => true,
    }
}

/// Resolve one source/sink node's template `ref` + inline overrides into a
/// concrete `(kind, config)` pair.
fn resolve_connector(
    templates: &HashMap<String, ConnectorSpec>,
    legacy: &Option<ConnectorSpec>,
    template_ref: Option<&str>,
    kind_override: Option<&str>,
    config_override: Option<&Value>,
    node_id: &str,
    kind_label: &'static str,
) -> CliResult<(String, Value)> {
    let name = template_ref.unwrap_or("default");
    let base: ConnectorSpec = if name == "default" {
        templates
            .get("default")
            .cloned()
            .or_else(|| legacy.clone())
            .ok_or(CliError::MissingTemplate {
                kind: kind_label,
                row_id: node_id.to_string(),
            })?
    } else {
        templates
            .get(name)
            .cloned()
            .ok_or_else(|| CliError::UnknownTemplate {
                kind: kind_label,
                name: name.to_string(),
                row_id: node_id.to_string(),
                known: {
                    let mut k: Vec<String> = templates.keys().cloned().collect();
                    if legacy.is_some() {
                        k.push("default".to_string());
                    }
                    k.sort();
                    k
                },
            })?
    };
    let mut kind = base.kind;
    let mut config = base.config;
    if let Some(k) = kind_override {
        kind = k.to_string();
    }
    if let Some(c) = config_override {
        merge_value(&mut config, c.clone());
    }
    Ok((kind, config))
}

/// Every sink node's id with its resolved `(kind, config)`, sorted by id — the
/// topology analogue of a matrix config's rows for `faucet state` / `status`.
pub fn sink_nodes(cfg: &PipelineConfig) -> CliResult<Vec<(String, String, Value)>> {
    let spec = &cfg.pipeline;
    let mut ids: Vec<&String> = spec.nodes.keys().collect();
    ids.sort();
    let mut out = Vec::new();
    for id in ids {
        if let NodeSpec::Sink {
            template,
            kind,
            config,
        } = &spec.nodes[id]
        {
            let (k, c) = resolve_connector(
                &spec.sinks,
                &spec.sink,
                template.as_deref(),
                kind.as_deref(),
                config.as_ref(),
                id,
                "sink",
            )?;
            out.push((id.clone(), k, c));
        }
    }
    Ok(out)
}

/// Every source node's id with its resolved `(kind, config)`, sorted by id.
pub fn source_nodes(cfg: &PipelineConfig) -> CliResult<Vec<(String, String, Value)>> {
    let spec = &cfg.pipeline;
    let mut ids: Vec<&String> = spec.nodes.keys().collect();
    ids.sort();
    let mut out = Vec::new();
    for id in ids {
        if let NodeSpec::Source {
            template,
            kind,
            config,
        } = &spec.nodes[id]
        {
            let (k, c) = resolve_connector(
                &spec.sources,
                &spec.source,
                template.as_deref(),
                kind.as_deref(),
                config.as_ref(),
                id,
                "source",
            )?;
            out.push((id.clone(), k, c));
        }
    }
    Ok(out)
}

/// Number of source nodes in the graph.
pub fn source_node_count(cfg: &PipelineConfig) -> usize {
    cfg.pipeline
        .nodes
        .values()
        .filter(|n| matches!(n, NodeSpec::Source { .. }))
        .count()
}

/// The graph's only source node as `(kind, config)`, or `None` when it has
/// zero or several (a sink's position cannot then be attributed to one source).
pub fn single_source_node(cfg: &PipelineConfig) -> CliResult<Option<(String, Value)>> {
    let spec = &cfg.pipeline;
    let sources: Vec<(&String, &NodeSpec)> = spec
        .nodes
        .iter()
        .filter(|(_, n)| matches!(n, NodeSpec::Source { .. }))
        .collect();
    let [
        (
            id,
            NodeSpec::Source {
                template,
                kind,
                config,
            },
        ),
    ] = sources.as_slice()
    else {
        return Ok(None);
    };
    let (k, c) = resolve_connector(
        &spec.sources,
        &spec.source,
        template.as_deref(),
        kind.as_deref(),
        config.as_ref(),
        id,
        "source",
    )?;
    Ok(Some((k, c)))
}

/// Build a [`faucet_core::Topology`] from the config's `pipeline.nodes` /
/// `edges` block, with default run options (no preview, process-start clock).
pub async fn build_topology(cfg: &PipelineConfig, auth: &AuthCatalog) -> CliResult<Topology> {
    build_topology_with(cfg, auth, &TopologyRunOptions::default()).await
}

/// Identity of one source/sink node, captured while the graph is built.
///
/// `dataset_uri` is a method on the *built* connector, and the graph is consumed
/// by the run — so lineage and catalog need this recorded up front (#459).
#[derive(Debug, Clone)]
pub struct NodeIdentity {
    /// Connector kind (`"csv"`, `"postgres"`, …).
    pub kind: String,
    /// Raw dataset URI, before canonicalization.
    pub dataset_uri: String,
    /// The node's resolved connector config, for `${now.*}` folding.
    pub config: Value,
}

/// Record one connector node's identity, when a caller asked for the map.
///
/// Skipped when the caller wants no map, or when the connector does not override
/// `dataset_uri()` — the `<kind>://unknown` default names nothing joinable, and
/// recording it would put a placeholder dataset in the catalog and in every
/// OpenLineage event.
fn record_identity(
    identities: &mut Option<&mut NodeIdentities>,
    node_id: &str,
    kind: &str,
    config: Value,
    dataset_uri: String,
) {
    let Some(map) = identities.as_mut() else {
        return;
    };
    if dataset_uri.ends_with("://unknown") {
        tracing::debug!(
            node = %node_id,
            kind = %kind,
            "topology: connector does not expose a dataset_uri; omitted from lineage/catalog"
        );
        return;
    }
    let uri = dataset_uri;
    map.insert(
        node_id.to_string(),
        NodeIdentity {
            kind: kind.to_string(),
            dataset_uri: uri,
            config,
        },
    );
}

/// Per-node identities, keyed by node id. Only source and sink nodes appear.
pub type NodeIdentities = std::collections::HashMap<String, NodeIdentity>;

/// Per-sink-node column profilers (#708), keyed by node id — present for every
/// real (non-preview) sink node when the config has a `profiling:` block.
pub type TopologyProfilers =
    std::collections::HashMap<String, std::sync::Arc<std::sync::Mutex<faucet_core::Profiler>>>;

/// [`build_topology_with`] that also reports each source/sink node's identity.
pub async fn build_topology_meta(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    opts: &TopologyRunOptions,
) -> CliResult<(Topology, NodeIdentities)> {
    let mut ids = NodeIdentities::new();
    let topo =
        build_topology_inner(cfg, auth, opts, Some(&mut ids), None, None, Build::Live).await?;
    Ok((topo, ids))
}

/// [`build_topology_meta`] that also hands back each sink node's column
/// profiler (#708), so the post-run pass can evaluate drift per sink node.
pub async fn build_topology_full(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    opts: &TopologyRunOptions,
) -> CliResult<(Topology, NodeIdentities, TopologyProfilers)> {
    let mut ids = NodeIdentities::new();
    let mut profilers = TopologyProfilers::new();
    let topo = build_topology_inner(
        cfg,
        auth,
        opts,
        Some(&mut ids),
        Some(&mut profilers),
        None,
        Build::Live,
    )
    .await?;
    Ok((topo, ids, profilers))
}

/// Everything a run needs from building the graph: the topology, each node's
/// identity, each sink node's profiler and run-budget state.
pub struct BuiltTopology {
    /// The graph, ready to run.
    pub topology: Topology,
    /// Source/sink node identities.
    pub identities: NodeIdentities,
    /// Per-sink-node column profilers.
    pub profilers: TopologyProfilers,
    /// Per-sink-node run-budget state.
    pub budgets: TopologyBudgets,
}

/// [`build_topology_full`] that also applies the run budget to every real sink
/// node (#789 CLI-16).
pub async fn build_topology_run(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    opts: &TopologyRunOptions,
) -> CliResult<BuiltTopology> {
    let mut identities = NodeIdentities::new();
    let mut profilers = TopologyProfilers::new();
    let mut budgets = TopologyBudgets::default();
    let topology = build_topology_inner(
        cfg,
        auth,
        opts,
        Some(&mut identities),
        Some(&mut profilers),
        Some(&mut budgets),
        Build::Live,
    )
    .await?;
    Ok(BuiltTopology {
        topology,
        identities,
        profilers,
        budgets,
    })
}

/// Build a [`faucet_core::Topology`], honouring the run options.
///
/// Two things happen here that the matrix path does per invocation in
/// [`crate::executor`], and that topology mode used to skip entirely:
///
/// - **`${now.*}` is resolved** in every node's source/sink config, and a
///   leftover `${backfill.*}` token is rejected. Without this the literal token
///   string reached the connector, so a dated path became a directory named
///   `${now.date}` (#456 H4).
/// - **Preview modes wrap the sinks**: `--dry-run` swaps in a counting sink and
///   `--limit` truncates, so neither performs a real write (#456 C2).
pub async fn build_topology_with(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    opts: &TopologyRunOptions,
) -> CliResult<Topology> {
    build_topology_inner(cfg, auth, opts, None, None, None, Build::Live).await
}

/// Validate a topology config **offline** (#844): the graph checks, governance,
/// and each source/sink node's connector config — deserialization plus the
/// connector's own `validate()`, exactly what matrix-mode `faucet validate`
/// runs — without constructing a single connector.
///
/// Building a connector is not side-effect free (a Postgres sink connects, a
/// SQLite sink creates its database file), so `validate` must never do it. The
/// returned graph wires inert placeholders in place of the connectors: it is
/// for reporting its shape, never for running.
pub async fn validate_topology(cfg: &PipelineConfig) -> CliResult<Topology> {
    let auth = AuthCatalog::default();
    build_topology_inner(
        cfg,
        &auth,
        &TopologyRunOptions::default(),
        None,
        None,
        None,
        Build::Offline,
    )
    .await
}

/// The offline twin of [`faucet_core::check_dlq_all_policy`]: refuse
/// `on_batch_error: dlq_all` on a sink that may commit part of a failed batch,
/// judged from its config rather than a built connector.
fn check_dlq_all_offline(
    id: &str,
    kind: &str,
    config: &Value,
    dlq: &crate::config::DlqSpec,
) -> CliResult<()> {
    if dlq.on_batch_error != crate::config::OnBatchErrorSpec::DlqAll
        || dlq.allow_duplicates_on_dlq_all
    {
        return Ok(());
    }
    let atomicity = crate::registry::sink_batch_atomicity(kind, config).unwrap_or_default();
    if faucet_core::dlq_all_is_safe(
        atomicity,
        crate::commands::validate::config_writes_by_key(kind, config),
    ) {
        return Ok(());
    }
    Err(CliError::Config(format!(
        "node '{id}': {}",
        faucet_core::dlq_all_refusal(kind, atomicity)
    )))
}

/// Whether [`build_topology_inner`] builds the real connectors or only checks
/// their configs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Build {
    Live,
    Offline,
}

/// The placeholder source an offline-validated graph wires in place of a real
/// connector. It is never run.
struct OfflineSource;

#[async_trait::async_trait]
impl faucet_core::Source for OfflineSource {
    async fn fetch_with_context(
        &self,
        _ctx: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, faucet_core::FaucetError> {
        Ok(Vec::new())
    }

    fn connector_name(&self) -> &'static str {
        "offline"
    }
}

async fn build_topology_inner(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    opts: &TopologyRunOptions,
    mut identities: Option<&mut NodeIdentities>,
    mut profilers: Option<&mut TopologyProfilers>,
    mut budgets: Option<&mut TopologyBudgets>,
    build: Build,
) -> CliResult<Topology> {
    // Cheap graph checks first, so a wiring typo never costs a connector build.
    validate_topology_spec(cfg)?;
    let budget = opts.budget.as_ref().filter(|b| !b.is_empty());
    check_budget_sinks(cfg, budget)?;
    // One budget for the graph: every sink node (both sides of a tee, the DLQ)
    // counts against the same ceilings and the run's clock.
    let run_budget = budget.map(|b| {
        std::sync::Arc::new(faucet_core::BudgetState::for_run(
            b,
            std::time::SystemTime::now(),
        ))
    });
    if let Some(spec) = &cfg.metadata_columns {
        faucet_core::CompiledMetadata::compile(spec)
            .map_err(|e| CliError::Config(format!("metadata_columns: {e}")))?;
    }
    let reaching = reaching_sources(cfg);
    let run_id = opts.run_id.clone().unwrap_or_default();

    let clock = opts.clock();
    let spec = &cfg.pipeline;
    let mut builder = Topology::builder();

    // Deterministic node order (sorted by id) so errors/logs are stable.
    let mut node_ids: Vec<&String> = spec.nodes.keys().collect();
    node_ids.sort();

    for id in &node_ids {
        let node = &spec.nodes[*id];
        let kind: NodeKind = match node {
            NodeSpec::Source {
                template,
                kind,
                config,
            } => {
                let (k, mut c) = resolve_connector(
                    &spec.sources,
                    &spec.source,
                    template.as_deref(),
                    kind.as_deref(),
                    config.as_ref(),
                    id,
                    "source",
                )?;
                crate::executor::resolve_now_inplace(&mut c, clock)?;
                crate::executor::reject_unresolved_backfill_tokens(&c, "source")?;
                if build == Build::Offline {
                    crate::registry::validate_source_config(&k, id, c)
                        .map_err(|e| CliError::Config(format!("node '{id}' source: {e}")))?;
                    builder =
                        builder.node((*id).clone(), NodeKind::Source(Box::new(OfflineSource)));
                    continue;
                }
                let source = build_source(&k, c.clone(), auth, None).await?;
                // The run's clock bounds clock-aligned reads, as in matrix mode.
                source.set_run_clock(clock.to_utc());
                record_identity(&mut identities, id, &k, c, source.dataset_uri());
                NodeKind::Source(source)
            }
            NodeSpec::Sink {
                template,
                kind,
                config,
            } => {
                let (k, mut c) = resolve_connector(
                    &spec.sinks,
                    &spec.sink,
                    template.as_deref(),
                    kind.as_deref(),
                    config.as_ref(),
                    id,
                    "sink",
                )?;
                crate::executor::resolve_now_inplace(&mut c, clock)?;
                crate::executor::reject_unresolved_backfill_tokens(&c, "sink")?;
                // Preview modes must never reach the real destination. The
                // identity is still recorded from the *real* config, so a
                // `--dry-run` report names the destination it would have
                // written rather than the counting stand-in.
                let sink: Box<dyn faucet_core::Sink> = if build == Build::Offline {
                    crate::registry::validate_sink_config(&k, id, c.clone())
                        .map_err(|e| CliError::Config(format!("node '{id}' sink: {e}")))?;
                    if let Some(dlq) = &spec.dlq {
                        check_dlq_all_offline(id, &k, &c, dlq)?;
                    }
                    Box::new(crate::executor::CountingSink::new())
                } else if opts.dry_run {
                    // Building the sink connects to the destination (or
                    // creates a database file), so the identity comes from
                    // the config alone, where it can.
                    if let Some(dest) = crate::registry::sink_shared_destination(&k, &c) {
                        record_identity(&mut identities, id, &k, c.clone(), dest);
                    }
                    Box::new(crate::executor::CountingSink::new())
                } else {
                    let sink = build_sink(&k, c.clone(), auth).await?;
                    record_identity(&mut identities, id, &k, c, sink.dataset_uri());
                    if let Some(dlq) = &spec.dlq {
                        faucet_core::check_dlq_all_policy(
                            sink.as_ref(),
                            match dlq.on_batch_error {
                                crate::config::OnBatchErrorSpec::Propagate => {
                                    faucet_core::OnBatchError::Propagate
                                }
                                crate::config::OnBatchErrorSpec::DlqAll => {
                                    faucet_core::OnBatchError::DlqAll
                                }
                            },
                            dlq.allow_duplicates_on_dlq_all,
                        )
                        .map_err(|e| CliError::Config(format!("node '{id}': {e}")))?;
                    }
                    sink
                };
                // The node's sink-side governance (#875), in core's canonical
                // order: policy → profiling → metadata → [--limit] → budget →
                // destination. A budget crossing refuses the page whole and
                // cancels the run's token, which stops every node; a duration
                // ceiling records a verdict the run turns into this node's
                // failure (#789 CLI-16).
                let template_name = template.as_deref().unwrap_or("default");
                let attributes = if template_name == "default" {
                    spec.sinks.get("default").or(spec.sink.as_ref())
                } else {
                    spec.sinks.get(template_name)
                }
                .map(|b| b.attributes.clone())
                .unwrap_or_default();
                let built = crate::governance::topology_sink_governance(
                    crate::governance::TopologySinkRequest {
                        cfg,
                        node_id: id.as_str(),
                        kind: k.as_str(),
                        template: template_name,
                        attributes,
                        run_id: &run_id,
                        source_label: source_label(cfg, reaching.get(*id)),
                        budget,
                        budget_state: run_budget.clone(),
                        cancel: opts.cancel.clone().unwrap_or_default(),
                        dry_run: opts.dry_run,
                        preview: opts.is_preview(),
                    },
                )?;
                if let (Some(p), Some(map)) = (built.profiler, profilers.as_mut()) {
                    map.insert((*id).clone(), p);
                }
                let limit = opts.limit;
                let padded = std::sync::Arc::<std::sync::atomic::AtomicUsize>::default();
                let tap_padded = std::sync::Arc::clone(&padded);
                let governed = built
                    .governance
                    .sink_builder()
                    .inner_tap(move |s| match limit {
                        Some(n) => Box::new(
                            crate::executor::LimitedSink::wrap(s, n).counting_padded(tap_padded),
                        ) as Box<_>,
                        None => s,
                    })
                    .build(sink);
                if let Some(states) = budgets.as_mut() {
                    if limit.is_some() {
                        states.limit_padded.insert((*id).clone(), padded);
                    }
                    if let Some(handle) = governed.budget_handle() {
                        states.states.insert((*id).clone(), handle);
                    }
                    states.governance.insert(
                        (*id).clone(),
                        (
                            built.governance,
                            vec![(*id).clone(), template_name.to_string(), k.clone()],
                        ),
                    );
                }
                let sink: Box<dyn faucet_core::Sink> = Box::new(governed);
                NodeKind::Sink(sink)
            }
            NodeSpec::Transform { transforms } => {
                let mut transforms = transforms.clone();
                for t in &mut transforms {
                    crate::executor::resolve_now_inplace(&mut t.config, clock)?;
                    crate::executor::reject_unresolved_backfill_tokens(&t.config, "transform")?;
                }
                let stages = compile_transforms(&transforms)?;
                let compiled = stages
                    .iter()
                    .map(compile_stage)
                    .collect::<Result<Vec<_>, _>>()?;
                NodeKind::Transform(compiled)
            }
            NodeSpec::Tee {
                channel_capacity,
                fanout,
            } => NodeKind::Tee {
                capacity: *channel_capacity,
                fanout: *fanout,
            },
            NodeSpec::Merge {} => NodeKind::Merge,
            NodeSpec::Join(js) => NodeKind::Join(JoinNode {
                config: JoinConfig {
                    mode: js.mode,
                    build_key: js.build.key.clone(),
                    probe_key: js.probe.key.clone(),
                    projections: js.project.clone(),
                    on_missing: js.on_missing.clone(),
                    on_duplicate: js.on_duplicate,
                    on_collision: js.on_collision,
                    key_normalize: js.key_normalize,
                    max_build_records: js.max_build_records,
                },
                build_edge: js.build.edge.clone(),
                probe_edge: js.probe.edge.clone(),
            }),
        };
        builder = builder.node((*id).clone(), kind);
    }

    // Edge endpoints were already validated by `validate_topology_spec` above —
    // before any connector was constructed — so just wire them.
    for e in &spec.edges {
        builder = match &e.label {
            Some(label) => builder.labelled_edge(e.from.clone(), e.to.clone(), label.clone()),
            None => builder.edge(e.from.clone(), e.to.clone()),
        };
    }

    // Static when nothing in the pipeline spec can move a destination between
    // runs: no `params:` block and no surviving `${...}` token anywhere in it
    // (conservative: a token in a source also counts).
    let destination_static = !crate::expand::params_move_destination(cfg)
        && !serde_json::to_string(spec).is_ok_and(|text| text.contains("${"));
    builder
        .build()
        .map(|t| t.with_destination_static(destination_static))
        .map_err(|e| CliError::InvalidTopology {
            message: e.to_string(),
        })
}

/// Compile the config's governance blocks for a node graph.
///
/// Mirrors the matrix path in [`crate::executor`] so a topology enforces the same
/// policies — before this existed, a config declaring `masking:` ran with no
/// masking at all and PII reached every destination in the clear (#456 C3).
///
/// Masking is destination-scoped, so it is compiled **per sink node** against
/// that node's identifiers (node id, template ref, connector kind) — any of which
/// an `applies_to` rule may name. A sink for which no rule applies gets no entry,
/// so the pass is skipped entirely for it.
/// The governance a run applies: a preview (`--dry-run` / `--limit`) writes
/// through counting or truncating sinks that keep no watermark, so it runs
/// at-least-once whatever the config's `delivery:` (#789 CLI-82), as matrix
/// mode does.
fn run_governance(cfg: &PipelineConfig, preview: bool) -> CliResult<TopologyGovernance> {
    let mut g = build_governance(cfg)?;
    if preview {
        g.delivery = faucet_core::DeliveryMode::AtLeastOnce;
    }
    Ok(g)
}

fn build_governance(cfg: &PipelineConfig) -> CliResult<TopologyGovernance> {
    #[allow(unused_mut)]
    let mut g = TopologyGovernance::new();

    #[cfg(feature = "quality")]
    if let Some(spec) = &cfg.pipeline.quality {
        g.quality = Some(std::sync::Arc::new(
            faucet_core::CompiledQuality::compile(spec)
                .map_err(|e| CliError::Config(format!("quality: {e}")))?,
        ));
    }
    #[cfg(feature = "contract")]
    if let Some(spec) = &cfg.pipeline.contract {
        g.contract = Some(std::sync::Arc::new(
            faucet_core::CompiledContract::compile(spec)
                .map_err(|e| CliError::Config(format!("contract: {e}")))?,
        ));
    }
    if let Some(spec) = &cfg.pipeline.schema {
        g.schema_drift = Some(faucet_core::SchemaDriftPolicy::compile(spec));
    }
    if let Some(spec) = &cfg.resilience {
        g.resilience = Some(spec.to_policy()?);
    }
    // Delivery guarantee (#458). `validate_topology_spec` has already checked the
    // per-node requirements, so by here `exactly_once` is known to be supportable.
    g.delivery = cfg.delivery;

    #[cfg(feature = "masking")]
    if let Some(spec) = &cfg.pipeline.masking {
        for (node_id, ids) in sink_node_masking_ids(cfg) {
            let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
            let compiled = faucet_core::CompiledMasking::compile_for_sink(spec, &ids)
                .map_err(|e| CliError::Config(format!("masking: {e}")))?;
            if !compiled.is_empty() {
                g.masking_by_sink
                    .insert(node_id, std::sync::Arc::new(compiled));
            }
        }
    }
    Ok(g)
}

/// Each sink node's id with the ids its masking rules are scoped by — the
/// node id, its template name, and its resolved connector kind (the node's
/// own `type:` override, else the template's). Shared by the runtime and
/// `faucet masking`, so the report names what a run applies.
#[cfg(feature = "masking")]
pub(crate) fn sink_node_masking_ids(cfg: &PipelineConfig) -> Vec<(String, Vec<String>)> {
    cfg.pipeline
        .nodes
        .iter()
        .filter_map(|(node_id, node)| {
            let NodeSpec::Sink { template, kind, .. } = node else {
                return None;
            };
            let template_ref = template.as_deref().unwrap_or("default");
            let resolved_kind = kind.clone().or_else(|| {
                cfg.pipeline
                    .sinks
                    .get(template_ref)
                    .or(cfg.pipeline.sink.as_ref())
                    .map(|t| t.kind.clone())
            });
            let mut ids = vec![node_id.clone(), template_ref.to_string()];
            ids.extend(resolved_kind);
            Some((node_id.clone(), ids))
        })
        .collect()
}

/// Collect a bounded preview of each `source` node's records (source side
/// only; downstream nodes are not run). Returns `(node_id, records)` per
/// source node, in sorted node-id order.
pub async fn preview_records(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    limit: usize,
    allow_side_effects: bool,
) -> CliResult<Vec<(String, Vec<Value>)>> {
    if !cfg.matrix.is_empty() {
        return Err(CliError::MatrixAndNodesBothPresent);
    }
    let mut out = Vec::new();
    for id in source_node_ids(cfg) {
        out.push((
            id.clone(),
            preview_source_node(cfg, &id, auth, limit, allow_side_effects).await?,
        ));
    }
    if out.is_empty() {
        return Err(CliError::InvalidTopology {
            message: "no source nodes to preview".to_string(),
        });
    }
    Ok(out)
}

/// The ids of a topology's `source` nodes, sorted.
fn source_node_ids(cfg: &PipelineConfig) -> Vec<String> {
    let mut ids: Vec<String> = cfg
        .pipeline
        .nodes
        .iter()
        .filter(|(_, n)| matches!(n, NodeSpec::Source { .. }))
        .map(|(id, _)| id.clone())
        .collect();
    ids.sort();
    ids
}

/// The connector kinds of a topology's `sink` nodes, resolved as the builder
/// resolves them (a node's own `type`, else its template, else the legacy
/// singular block).
pub fn sink_node_kinds(cfg: &PipelineConfig) -> Vec<String> {
    cfg.pipeline
        .nodes
        .values()
        .filter(|n| matches!(n, NodeSpec::Sink { .. }))
        .filter_map(|n| resolved_node_kind(cfg, n))
        .collect()
}

/// One source node's bounded, masked preview sample.
async fn preview_source_node(
    cfg: &PipelineConfig,
    id: &str,
    auth: &AuthCatalog,
    limit: usize,
    allow_side_effects: bool,
) -> CliResult<Vec<Value>> {
    let spec = &cfg.pipeline;
    let NodeSpec::Source {
        template,
        kind,
        config,
    } = &spec.nodes[id]
    else {
        return Err(CliError::InvalidTopology {
            message: format!("node '{id}' is not a source"),
        });
    };
    let (k, mut c) = resolve_connector(
        &spec.sources,
        &spec.source,
        template.as_deref(),
        kind.as_deref(),
        config.as_ref(),
        id,
        "source",
    )?;
    crate::preview_sample::bound_batch_size(&k, &mut c, limit);
    let source = build_source(&k, c, auth, None).await?;
    let sample = crate::preview_sample::sample_with(
        source.as_ref(),
        &[],
        limit,
        crate::preview_sample::PREVIEW_TIMEOUT,
        allow_side_effects,
    )
    .await?;
    #[cfg(feature = "masking")]
    let records = crate::preview_sample::mask(sample.records, spec.masking.as_ref())?;
    #[cfg(not(feature = "masking"))]
    let records = sample.records;
    Ok(records)
}

/// The most source nodes one MCP topology preview samples.
pub const MCP_PREVIEW_MAX_SOURCES: usize = 8;
/// Source nodes sampled at once by an MCP topology preview.
const MCP_PREVIEW_CONCURRENCY: usize = 4;
/// Overall deadline of an MCP topology preview (each node also has its own
/// `PREVIEW_TIMEOUT`).
pub const MCP_PREVIEW_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

/// A topology preview for the MCP `preview` tool, bounded in all three ways a
/// many-source graph could otherwise exhaust a server: at most
/// [`MCP_PREVIEW_MAX_SOURCES`] nodes (the rest are listed as `skipped`),
/// [`MCP_PREVIEW_CONCURRENCY`] sampled at once, and an overall deadline
/// (#1190 MCP-L19). Returns `(sampled, skipped)` in node-id order.
pub async fn preview_bounded(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    limit: usize,
    deadline: std::time::Duration,
) -> CliResult<(Vec<(String, Vec<Value>)>, Vec<String>)> {
    use futures::StreamExt;
    if !cfg.matrix.is_empty() {
        return Err(CliError::MatrixAndNodesBothPresent);
    }
    let mut ids = source_node_ids(cfg);
    if ids.is_empty() {
        return Err(CliError::InvalidTopology {
            message: "no source nodes to preview".to_string(),
        });
    }
    let skipped = ids.split_off(ids.len().min(MCP_PREVIEW_MAX_SOURCES));
    let sampled = async {
        futures::stream::iter(ids)
            .map(|id| async move {
                let records = preview_source_node(cfg, &id, auth, limit, false).await?;
                Ok::<_, CliError>((id, records))
            })
            .buffered(MCP_PREVIEW_CONCURRENCY)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<CliResult<Vec<_>>>()
    };
    let out = tokio::time::timeout(deadline, sampled)
        .await
        .map_err(|_| CliError::InvalidTopology {
            message: format!(
                "topology preview did not finish within {} s; preview fewer source nodes",
                deadline.as_secs()
            ),
        })??;
    Ok((out, skipped))
}

/// Preview topology mode: build each `source` node and print the first
/// `limit` records per source to stdout as JSON Lines.
pub async fn preview(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    limit: usize,
    allow_side_effects: bool,
) -> CliResult<()> {
    for (id, records) in preview_records(cfg, auth, limit, allow_side_effects).await? {
        tracing::info!(node = %id, "previewing source node");
        for rec in records {
            println!("{}", serde_json::to_string(&rec).unwrap_or_default());
        }
    }
    Ok(())
}

/// Preview topology sources into a JSON string (for the MCP `preview` tool),
/// bounded by [`preview_bounded`].
pub async fn preview_to_string(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    limit: usize,
) -> CliResult<String> {
    let (sources, skipped) = preview_bounded(cfg, auth, limit, MCP_PREVIEW_DEADLINE).await?;
    let mut budget = crate::preview_sample::MAX_PREVIEW_BYTES;
    let mut omitted_total = 0;
    let doc: Vec<Value> = sources
        .into_iter()
        .map(|(id, records)| {
            let (records, omitted) = crate::preview_sample::cap_records(records, &mut budget);
            omitted_total += omitted;
            serde_json::json!({ "node": id, "count": records.len(), "records": records })
        })
        .collect();
    let mut out = serde_json::json!({ "sources": doc });
    if omitted_total > 0 {
        out["truncated"] = Value::Bool(true);
        out["omitted_records"] = serde_json::json!(omitted_total);
    }
    if !skipped.is_empty() {
        out["skipped"] = serde_json::json!(skipped);
    }
    Ok(serde_json::to_string_pretty(&out).unwrap_or_else(|_| "[]".to_string()))
}

/// Build and run the topology, returning a [`RunSummary`] shaped like a matrix
/// run (one invocation per sink node, plus one per node failure under
/// `on_error: continue`).
///
/// A failed run still reports per sink node — notifications, SLA, lineage and
/// the run markers see the failure — before its error is returned. A sink that a
/// failed node feeds is reported failed, not successful (#789 CLI-18).
pub async fn run_topology(
    cfg: &PipelineConfig,
    auth: &AuthCatalog,
    run: TopologyRunOptions,
) -> CliResult<RunSummary> {
    for (block, consequence) in inert_blocks(cfg) {
        tracing::warn!(
            block,
            "`{block}:` is not applied in topology mode (`pipeline.nodes`) — {consequence}"
        );
    }

    let pipeline_name = cfg.name.clone().unwrap_or_else(|| "unnamed".to_string());
    let run_id = run
        .run_id
        .clone()
        .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
    // One token for the whole graph: the caller's cancel reaches it, and a run
    // budget cancels it when a ceiling is crossed so every node stops.
    let token = run.cancel.clone().unwrap_or_default().child_token();
    let build_opts = TopologyRunOptions {
        cancel: Some(token.clone()),
        run_id: Some(run_id.clone()),
        ..run.clone()
    };
    let BuiltTopology {
        topology: topo,
        identities,
        profilers,
        budgets,
    } = build_topology_run(cfg, auth, &build_opts).await?;

    let on_error = match cfg.execution.as_ref().map(|e| e.on_error) {
        Some(crate::config::OnError::Stop) => TopologyOnError::Propagate,
        _ => TopologyOnError::Continue,
    };

    let mut opts = TopologyOptions::new(pipeline_name.clone())
        .with_on_error(on_error)
        .with_cancel(token.clone());
    opts.run_id = run_id.clone();

    // Cancelled when any sink node loses its run lease. Unlike the graph's own
    // cancel token (which a user cancel also fires, and whose flush must still
    // persist its bookmark), it refuses every later state write and governed
    // write of the graph: nothing may be checkpointed against a position a
    // peer run now owns.
    let any_lease_lost = faucet_core::CancellationToken::new();
    let mut admission_store = None;
    if let Some(state) = &cfg.pipeline.state {
        let store = crate::state::build_state_store(state).await?;
        if !run.dry_run && state.kind != "memory" {
            admission_store = Some(store.clone());
        }
        // A preview must not advance a durable bookmark: the counting/truncating
        // sinks return `Ok` without a real write, so a persisted bookmark would
        // make the next real run resume past records nobody wrote (#456 C2,
        // mirroring #321 H1 on the matrix path). Reads still pass through.
        let store = if run.is_preview() {
            std::sync::Arc::new(crate::executor::ReadOnlyStateStore { inner: store })
                as std::sync::Arc<dyn faucet_core::StateStore>
        } else if admission_store.is_some() {
            std::sync::Arc::new(crate::executor::LeaseCheckedStateStore {
                inner: store,
                lost: any_lease_lost.clone(),
            }) as std::sync::Arc<dyn faucet_core::StateStore>
        } else {
            store
        };
        opts = opts.with_state_store(store);
    }
    if let Some(dlq) = &cfg.pipeline.dlq {
        // A `--dry-run` writes nothing, dead letters included (#789 CLI-81).
        opts = opts.with_dlq(if run.dry_run {
            crate::executor::preview_dlq_config(dlq)
        } else {
            crate::executor::build_dlq_config(dlq).await?
        });
    }

    #[allow(unused_mut)]
    let mut governance = run_governance(cfg, run.is_preview())?;
    // Each sink node's DLQ is a governed destination of its own (#870): the
    // shared DLQ sink wrapped with that node's budget, policy facts and
    // DLQ-only masking.
    if let (Some(dlq_spec), Some(dlq_cfg)) = (&cfg.pipeline.dlq, opts.dlq.clone()) {
        for (node_id, (g, ids)) in &budgets.governance {
            let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
            governance.dlq_by_sink.insert(
                node_id.clone(),
                crate::governance::topology_dlq(g, cfg, &ids, dlq_spec, dlq_cfg.clone())?,
            );
        }
    }
    // The lineage emitter is built before the run; the START events go out once
    // the run is admitted (below), so a refused run leaves no START.
    #[cfg(feature = "lineage")]
    let lineage = crate::lineage_glue::build_emitter(cfg.lineage.as_ref())
        .map_err(|e| CliError::Config(format!("lineage: {e}")))?;
    #[cfg(feature = "lineage")]
    let reaching_for_lineage = reaching_sources(cfg);

    let state_store = opts.state_store.clone();
    // Run lease + run-outcome marker per sink node (#732 / #735), like a
    // matrix invocation's.
    let mut markers: Vec<(String, String, crate::pipeline_state::markers::RunMarkers)> = Vec::new();
    if let Some(admission_store) = admission_store {
        for (id, _, _) in sink_nodes(cfg)? {
            let base =
                faucet_core::StateKey::invocation(pipeline_name.as_str(), id.as_str()).render();
            let m = match crate::pipeline_state::markers::RunMarkers::begin(
                Some(admission_store.clone()),
                &base,
                &run_id,
                true,
                run.force_lease,
            )
            .await
            {
                Ok(m) => m,
                Err(e) => {
                    for (_, base, m) in markers {
                        m.finish(base, run_id.clone(), Ok(0), 0, false, Default::default())
                            .await;
                    }
                    return Err(e);
                }
            };
            let fence = async {
                let store = m.store.as_ref().ok_or_else(|| {
                    CliError::StateBusy(format!(
                        "rollback admission: no durable store for '{base}'"
                    ))
                })?;
                let lost = m.lease_lost().ok_or_else(|| {
                    CliError::StateBusy(format!("rollback admission: could not lease '{base}'"))
                })?;
                crate::rollback::refuse_pending(store.as_ref(), &base, None).await?;
                if lost.is_cancelled() {
                    return Err(
                        crate::pipeline_state::markers::RunMarkers::lease_lost_error(&base),
                    );
                }
                Ok::<(), CliError>(())
            }
            .await;
            if let Err(error) = fence {
                m.finish(base, run_id.clone(), Ok(0), 0, false, Default::default())
                    .await;
                for (_, base, m) in markers {
                    m.finish(base, run_id.clone(), Ok(0), 0, false, Default::default())
                        .await;
                }
                return Err(error);
            }
            markers.push((id, base, m));
        }
    }
    // Lineage START, one per sink node — a topology's analogue of an invocation —
    // and a liveness heartbeat when `emit_on.running` is set. Emitted only once
    // the run holds its lease: a run a lease refused is not a run (#1168 R306).
    // START and the terminal event share one nominal start (R307).
    #[cfg(feature = "lineage")]
    let lineage_started_at = chrono::Utc::now();
    #[cfg(feature = "lineage")]
    let mut lineage_heartbeats: Vec<faucet_lineage::HeartbeatGuard> = Vec::new();
    #[cfg(feature = "lineage")]
    if !run.is_preview()
        && let (Some(em), Some(lc)) = (lineage.as_ref(), cfg.lineage.as_ref())
    {
        for (node_id, _) in cfg
            .pipeline
            .nodes
            .iter()
            .filter(|(_, n)| matches!(n, NodeSpec::Sink { .. }))
        {
            if let Some(ctx) = lineage_ctx(
                cfg,
                &pipeline_name,
                &run_id,
                node_id,
                &identities,
                &reaching_for_lineage,
                lc,
                0,
                None,
            ) {
                let ctx = lineage_stamped(ctx, lineage_started_at, None);
                em.emit(faucet_lineage::EventType::Start, &ctx).await;
                // A topology has no live per-node record counter, so the beat
                // proves liveness and carries no statistics.
                if lc.emit_on.running {
                    lineage_heartbeats
                        .push(em.spawn_heartbeat_liveness(lc.heartbeat_interval, ctx));
                }
            }
        }
    }
    let started = std::time::Instant::now();
    // A sink node that loses its lease stops the graph (#862 M-012).
    let lease_watches: Vec<_> = markers
        .iter()
        .flat_map(|(_, _, m)| {
            [
                m.stop_on_lease_loss(&token),
                m.stop_on_lease_loss(&any_lease_lost),
            ]
        })
        .flatten()
        .collect();
    // `run_attributed`: the post-run pass below reports per **sink node**, which
    // needs to know which node failed — and needs that on a failed run too, where
    // `run_reported` would hand back only the error (#459, #789 CLI-18).
    let (mut reported, run_error) = faucet_core::pipeline::with_lease_loss(
        Some(any_lease_lost.clone()),
        topo.run_attributed(opts, governance),
    )
    .await;
    budgets.unpad(&mut reported);
    drop(lease_watches);
    #[cfg(feature = "lineage")]
    drop(lineage_heartbeats);
    let cancelled = run.cancel.as_ref().is_some_and(|c| c.is_cancelled());

    // Post-run verdicts that fail a sink node after it wrote: a run budget's
    // duration ceiling, and a completeness reconciliation shortfall (#789
    // CLI-16). Folded into the node's report so every pass below sees them.
    let mut verdicts = budgets.verdicts();
    drop(budgets);
    for (id, base, m) in &markers {
        if m.lease_lost().is_some_and(|l| l.is_cancelled()) {
            verdicts.push((
                id.clone(),
                crate::pipeline_state::markers::RunMarkers::lease_lost_error(base).to_string(),
            ));
        }
    }
    if let Some(spec) = &cfg.reconcile
        && run_error.is_none()
        && !run.is_preview()
        && !cancelled
    {
        for node in reported.nodes.iter().filter(|n| n.kind == "sink") {
            if node.error.is_some() || verdicts.iter().any(|(id, _)| *id == node.node_id) {
                continue;
            }
            if let Err(e) =
                crate::reconcile::run_with(spec, auth, node.records as u64, run.cancel.as_ref())
                    .await
            {
                verdicts.push((node.node_id.clone(), e.to_string()));
            }
        }
    }
    for (id, message) in &verdicts {
        if let Some(node) = reported.nodes.iter_mut().find(|n| &n.node_id == id)
            && node.error.is_none()
        {
            node.error = Some(message.clone());
            node.error_kind = Some(faucet_core::topology::NodeErrorKind::Other);
        }
    }

    // A cancelled run ends each sink node's lineage run with ABORT.
    #[cfg(feature = "lineage")]
    if cancelled
        && !run.is_preview()
        && let (Some(em), Some(lc)) = (lineage.as_ref(), cfg.lineage.as_ref())
    {
        for (node_id, _) in cfg
            .pipeline
            .nodes
            .iter()
            .filter(|(_, n)| matches!(n, NodeSpec::Sink { .. }))
        {
            let records = reported
                .nodes
                .iter()
                .find(|n| &n.node_id == node_id)
                .map_or(0, |n| n.records as u64);
            if let Some(ctx) = lineage_ctx(
                cfg,
                &pipeline_name,
                &run_id,
                node_id,
                &identities,
                &reaching_for_lineage,
                lc,
                records,
                None,
            ) {
                let ctx = lineage_stamped(ctx, lineage_started_at, Some(chrono::Utc::now()));
                em.emit(faucet_lineage::EventType::Abort, &ctx).await;
            }
        }
    }

    // Per-sink-node observability. A sink node is a topology's analogue of a
    // matrix invocation — it owns a state key, a bookmark, and a record count —
    // so the SLA and notification passes key off it, reusing the same standalone
    // functions the executor calls rather than a parallel implementation.
    let profile_failures = if !run.is_preview() && !cancelled {
        post_run_observability(
            cfg,
            PostRun {
                pipeline_name: &pipeline_name,
                reported: &reported,
                state_store: state_store.as_ref(),
                identities: &identities,
                profilers: &profilers,
                reaching: &reaching_sources(cfg),
                clock: run.clock(),
                run_id: &run_id,
                #[cfg(feature = "lineage")]
                lineage: lineage.as_ref(),
                #[cfg(feature = "lineage")]
                lineage_started_at,
            },
        )
        .await
    } else {
        Vec::new()
    };

    let mut failures: Vec<(&str, &str, Option<faucet_core::topology::NodeErrorKind>)> = reported
        .nodes
        .iter()
        .filter_map(|n| {
            n.error
                .as_deref()
                .map(|e| (n.node_id.as_str(), e, n.error_kind))
        })
        .collect();
    // A `profiling.on_drift: fail` finding marks its sink node failed (#708),
    // like the matrix executor does for an invocation.
    for (node_id, message) in &profile_failures {
        failures.push((node_id.as_str(), message.as_str(), None));
    }
    let elapsed = started.elapsed().as_millis() as u64;
    for (id, base, m) in markers {
        let outcome = match &run_error {
            Some(e) if failures.is_empty() => Err((
                crate::pipeline_state::markers::kind_label(&format!("{e:?}")),
                e.to_string(),
            )),
            _ => node_outcome(&id, &reported, &failures),
        };
        m.finish(
            base,
            run_id.clone(),
            outcome,
            elapsed,
            !cancelled && !run.is_preview(),
            Default::default(),
        )
        .await;
    }
    if let Some(e) = run_error {
        return Err(e.into());
    }
    let quarantined: HashMap<String, u64> = reported
        .nodes
        .iter()
        .map(|n| (n.node_id.clone(), n.quarantined))
        .collect();
    Ok(build_summary(
        &reported.result.per_sink,
        &quarantined,
        &failures,
        &identities,
        run.clock(),
    ))
}

/// A sink node's run outcome for its marker: its own failure, else the
/// graph's first failure (an upstream node failing fails the run), else its
/// record count.
fn node_outcome(
    id: &str,
    reported: &faucet_core::topology::TopologyRun,
    failures: &[(&str, &str, Option<faucet_core::topology::NodeErrorKind>)],
) -> Result<u64, (String, String)> {
    let failure = failures
        .iter()
        .find(|(n, _, _)| *n == id)
        .or_else(|| failures.first());
    match failure {
        Some((n, msg, kind)) => Err((
            kind.map(|k| crate::pipeline_state::markers::kind_label(&format!("{k:?}")))
                .unwrap_or_else(|| "Node".into()),
            if *n == id {
                (*msg).to_string()
            } else {
                format!("node '{n}' failed: {msg}")
            },
        )),
        None => Ok(reported
            .nodes
            .iter()
            .find(|r| r.node_id == id)
            .map(|r| r.records as u64)
            .unwrap_or(0)),
    }
}

/// Flatten a topology run's per-node attribution into the same
/// [`RunSummary`] shape a matrix run produces, so every caller downstream of
/// `run`/`schedule`/`serve` sees one summary type.
///
/// Takes the two pieces it needs rather than the whole `TopologyRun`, which
/// keeps it pure *and* constructible from a test — `NodeReport` is
/// `#[non_exhaustive]`, so no other crate can build one.
///
/// One row per **sink** node carrying its record count, sorted by node id so
/// the output is deterministic, then one row per **failed** node — attributed
/// to the node that produced the failure rather than a single flat `topology`
/// row (#459). Pure, so the mapping is unit-testable without standing up a
/// graph.
///
/// Each failed node carries its typed [`NodeErrorKind`](faucet_core::topology::NodeErrorKind)
/// through as an [`InvocationErrorKind`], so a topology node that trips the
/// resilience circuit breaker gets the same scheduler cooldown a matrix row
/// does (#658). Before this, the kind was dropped at the reporting boundary and
/// a cron tick re-fired immediately at a destination that had just tripped —
/// the exact behaviour the breaker exists to prevent.
fn build_summary(
    per_sink: &HashMap<String, usize>,
    quarantined: &HashMap<String, u64>,
    failures: &[(&str, &str, Option<faucet_core::topology::NodeErrorKind>)],
    identities: &NodeIdentities,
    clock: DateTime<FixedOffset>,
) -> RunSummary {
    let mut invocations: Vec<InvocationOutcome> = per_sink
        .iter()
        .map(|(node_id, records)| InvocationOutcome {
            row_id: node_id.clone(),
            parent_record_key: None,
            run_id: None,
            records_written: *records,
            error: None,
            error_kind: None,
            metrics: None,
            usage: None,
            policy_denial: None,
            // A topology run records no usage, so the dataset a sink node
            // wrote travels beside its record (#1184).
            dataset: identities.get(node_id).and_then(|ident| {
                sink_dataset_write(
                    ident,
                    clock,
                    *records,
                    quarantined.get(node_id).copied().unwrap_or(0),
                )
            }),
        })
        .collect();
    invocations.sort_by(|a, b| a.row_id.cmp(&b.row_id));

    for (node_id, error, kind) in failures {
        // Classification comes from the typed kind only — never from the text.
        // `NodeErrorKind` is non-exhaustive: an unmapped future class is still
        // a failure, just not one with its own handling; a post-run verdict
        // (profile drift, #708) carries no node kind and stays unclassified.
        let error_kind = kind.map(|k| match k {
            faucet_core::topology::NodeErrorKind::CircuitOpen => InvocationErrorKind::CircuitOpen,
            _ => InvocationErrorKind::Other,
        });
        // A node that wrote its records and was then failed by a post-run pass
        // is one outcome, not a success row plus a failure row.
        if let Some(existing) = invocations.iter_mut().find(|i| i.row_id == *node_id) {
            existing.error = Some((*error).to_string());
            existing.error_kind = error_kind;
            continue;
        }
        invocations.push(InvocationOutcome {
            row_id: (*node_id).to_string(),
            parent_record_key: None,
            run_id: None,
            records_written: 0,
            error: Some((*error).to_string()),
            error_kind,
            metrics: None,
            usage: None,
            policy_denial: None,
            dataset: None,
        });
    }

    RunSummary { invocations }
}

/// The dataset a sink node wrote, named as the matrix executor names it: the
/// canonical URI (`${now.*}` folded, credentials redacted) and its catalog id
/// (#1184). `None` without a dataset URI, and in a build without `serve`.
#[cfg(feature = "serve")]
fn sink_dataset_write(
    ident: &NodeIdentity,
    clock: DateTime<FixedOffset>,
    records: usize,
    quarantined: u64,
) -> Option<crate::dataset_uri::DatasetWrite> {
    if ident.dataset_uri.is_empty() {
        return None;
    }
    let canonical = crate::dataset_uri::canonicalize_uri(&ident.dataset_uri, &ident.config, clock);
    Some(crate::dataset_uri::DatasetWrite {
        dataset_id: crate::serve::history::catalog::dataset_id(&canonical),
        dataset_uri: crate::serve::history::catalog::display_uri(&canonical),
        records: records as u64,
        // Rows the node's DLQ took: a `max_quarantined: 0` trigger must not
        // fire for them (#1190, DSTRIG-L17).
        quarantined,
    })
}

#[cfg(not(feature = "serve"))]
fn sink_dataset_write(
    _ident: &NodeIdentity,
    _clock: DateTime<FixedOffset>,
    _records: usize,
    _quarantined: u64,
) -> Option<crate::dataset_uri::DatasetWrite> {
    None
}

/// Build the lineage context for one sink node: every source that reaches it as
/// an input, the sink as the output.
///
/// `None` when the node has no identity or no reaching source — there is nothing
/// truthful to emit in that case, and OpenLineage would rather have no event than
/// one naming a dataset that does not exist.
#[cfg(feature = "lineage")]
#[allow(clippy::too_many_arguments)]
fn lineage_ctx(
    _cfg: &PipelineConfig,
    pipeline_name: &str,
    run_id: &str,
    node_id: &str,
    identities: &NodeIdentities,
    reaching: &std::collections::HashMap<String, Vec<String>>,
    lc: &faucet_lineage::LineageConfig,
    records: u64,
    error: Option<String>,
) -> Option<faucet_lineage::RunLifecycle> {
    let sink = identities.get(node_id)?;
    let inputs: Vec<faucet_lineage::DatasetRef> = reaching
        .get(node_id)?
        .iter()
        .filter_map(|src| {
            let ident = identities.get(src)?;
            Some(faucet_lineage::DatasetRef {
                namespace: lc.namespace.clone(),
                name: faucet_core::redact_uri_credentials(&ident.dataset_uri),
            })
        })
        .collect();
    if inputs.is_empty() {
        return None;
    }
    Some(faucet_lineage::RunLifecycle {
        job_namespace: lc.namespace.clone(),
        // One OpenLineage job per sink node, so a graph shows up as several
        // related jobs rather than one opaque run.
        job_name: format!("{pipeline_name}.{node_id}"),
        run_id: run_id.to_string(),
        parent: lc.parent_job.clone(),
        inputs,
        output: faucet_lineage::DatasetRef {
            namespace: lc.namespace.clone(),
            name: faucet_core::redact_uri_credentials(&sink.dataset_uri),
        },
        started_at: chrono::Utc::now(),
        finished_at: None,
        records,
        error,
        input_schemas: Vec::new(),
        output_schema: None,
        // Derived from a single transform chain, which a graph's per-node chains
        // are not — omitted rather than fabricated.
        column_lineage: None,
        source_code: None,
    })
}

/// `ctx` with the run's nominal start (the one its START carried) and, for an
/// ABORT or terminal event, its finish time (#1168 R307). `lineage_ctx` stamps
/// "now" on every call, which would move a terminal event's nominal start.
#[cfg(feature = "lineage")]
fn lineage_stamped(
    mut ctx: faucet_lineage::RunLifecycle,
    started_at: DateTime<chrono::Utc>,
    finished_at: Option<DateTime<chrono::Utc>>,
) -> faucet_lineage::RunLifecycle {
    ctx.started_at = started_at;
    ctx.finished_at = finished_at;
    ctx
}

/// The connector kind(s) feeding a sink node, for its `_faucet_source` metadata
/// column: the one kind, or every distinct kind joined with `+` when a merge or
/// join feeds it.
fn source_label(cfg: &PipelineConfig, reaching: Option<&Vec<String>>) -> String {
    let mut kinds: Vec<String> = reaching
        .map(|ids| {
            ids.iter()
                .filter_map(|id| cfg.pipeline.nodes.get(id))
                .filter_map(|n| resolved_node_kind(cfg, n))
                .collect()
        })
        .unwrap_or_default();
    kinds.sort();
    kinds.dedup();
    kinds.join("+")
}

/// For each **sink** node, the source nodes that reach it, in deterministic order.
///
/// A linear or tee graph gives one source per sink; a merge or join gives several,
/// which is why lineage and catalog model a list of inputs (#459). Pure reverse
/// reachability over the declared edges — no connectors involved.
pub fn reaching_sources(cfg: &PipelineConfig) -> std::collections::HashMap<String, Vec<String>> {
    use std::collections::{HashMap, HashSet};
    let mut rev: HashMap<&str, Vec<&str>> = HashMap::new();
    for e in &cfg.pipeline.edges {
        rev.entry(e.to.as_str()).or_default().push(e.from.as_str());
    }
    let is_source = |id: &str| matches!(cfg.pipeline.nodes.get(id), Some(NodeSpec::Source { .. }));

    let mut out = HashMap::new();
    for (id, node) in &cfg.pipeline.nodes {
        if !matches!(node, NodeSpec::Sink { .. }) {
            continue;
        }
        // Walk upstream; a DAG so a seen-set is enough to terminate.
        let mut found: Vec<String> = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();
        let mut stack: Vec<&str> = rev.get(id.as_str()).cloned().unwrap_or_default();
        while let Some(n) = stack.pop() {
            if !seen.insert(n) {
                continue;
            }
            if is_source(n) {
                found.push(n.to_string());
            }
            if let Some(ups) = rev.get(n) {
                stack.extend(ups.iter().copied());
            }
        }
        found.sort();
        out.insert(id.clone(), found);
    }
    out
}

/// Freshness/volume SLAs, notifications, lineage, and catalog — once per sink node.
///
/// Deliberately a thin adapter: `sla::evaluate_post_run` and the `NotifyEvent`
/// constructors are already standalone, so topology mode calls exactly what the
/// matrix executor calls. Neither can fail a run — an SLA violation is a signal
/// and a notification is best-effort — so this returns nothing.
struct PostRun<'a> {
    pipeline_name: &'a str,
    reported: &'a faucet_core::topology::TopologyRun,
    state_store: Option<&'a std::sync::Arc<dyn faucet_core::StateStore>>,
    identities: &'a NodeIdentities,
    profilers: &'a TopologyProfilers,
    reaching: &'a std::collections::HashMap<String, Vec<String>>,
    clock: DateTime<FixedOffset>,
    run_id: &'a str,
    #[cfg(feature = "lineage")]
    lineage: Option<&'a std::sync::Arc<faucet_lineage::LineageEmitter>>,
    /// The nominal start the run's START events carried.
    #[cfg(feature = "lineage")]
    lineage_started_at: DateTime<chrono::Utc>,
}

/// Returns the `(sink node id, message)` of every node a
/// `profiling.on_drift: fail` finding turned into a failure (#708).
async fn post_run_observability(cfg: &PipelineConfig, ctx: PostRun<'_>) -> Vec<(String, String)> {
    let PostRun {
        pipeline_name,
        reported,
        state_store,
        identities,
        profilers,
        reaching,
        clock,
        run_id,
        #[cfg(feature = "lineage")]
        lineage,
        #[cfg(feature = "lineage")]
        lineage_started_at,
    } = ctx;
    // Only the catalog / lineage passes below read these; a build without
    // them still receives the full context.
    let _ = (&identities, &reaching, clock);
    #[cfg(feature = "catalog")]
    let catalog = match cfg.catalog.as_ref() {
        Some(spec) => match crate::catalog::connect_from_spec(spec).await {
            Ok(h) => Some(h),
            Err(e) => {
                // Recording is best-effort; a bad catalog URL must not retro-fail
                // a run whose data is already written.
                tracing::error!(error = %e, "catalog connect failed; not recording");
                None
            }
        },
        None => None,
    };
    #[cfg(feature = "notify")]
    let notifier = match crate::notify::Notifier::from_specs(&cfg.notifications) {
        Ok(n) => n,
        Err(e) => {
            // A malformed block is a config error, but it must not fail a run that
            // has already written its data.
            tracing::error!(error = %e, "notifications config invalid; not notifying");
            None
        }
    };
    let now = chrono::Utc::now().timestamp();
    let mut profile_failures = Vec::new();

    for node in reported.nodes.iter().filter(|n| n.kind == "sink") {
        let row = node.node_id.as_str();

        // ── SLA (#202) ───────────────────────────────────────────────────────
        let violations = match cfg.sla.as_ref() {
            Some(spec) => {
                let base_key = faucet_core::StateKey::invocation(pipeline_name, row).render();
                let outcome = match &node.error {
                    None => crate::sla::RunOutcome::Success {
                        rows: node.records as u64,
                    },
                    Some(_) => crate::sla::RunOutcome::Failure,
                };
                let v = crate::sla::evaluate_post_run(
                    spec,
                    state_store,
                    &base_key,
                    pipeline_name,
                    row,
                    outcome,
                    now,
                )
                .await;
                for violation in &v {
                    tracing::warn!(node = %row, kind = violation.kind(), "SLA violation: {violation}");
                }
                v
            }
            None => Vec::new(),
        };

        // ── Column profiling (#708) ──────────────────────────────────────────
        // Same pass as the matrix executor's: finish the node's profile, compare
        // it with the baseline under `{pipeline}::{node}`, and apply `on_drift`.
        let profile_outcome = match (cfg.profiling.as_ref(), profilers.get(row), &node.error) {
            (Some(spec), Some(p), None) => {
                let profile = p.lock().map(|g| g.finish()).unwrap_or_default();
                let outcome = crate::profiling::evaluate_post_run(
                    spec,
                    state_store,
                    &faucet_core::StateKey::invocation(pipeline_name, row).render(),
                    pipeline_name,
                    row,
                    run_id,
                    profile,
                    chrono::Utc::now(),
                )
                .await;
                if outcome.fails_run(spec) {
                    profile_failures.push((row.to_string(), outcome.error().to_string()));
                }
                Some(outcome)
            }
            _ => None,
        };
        let node_failed_by_profile = profile_failures.iter().any(|(id, _)| id == row);

        // ── Notifications (#280) ─────────────────────────────────────────────
        // Delivered in the background, in order per sink node.
        #[cfg(feature = "notify")]
        if let Some(notifier) = &notifier {
            use crate::notify::NotifyEvent;
            let mut events = Vec::new();
            match (&node.error, node_failed_by_profile) {
                (None, false) => {
                    events.push(crate::executor::keep_sla_open(
                        NotifyEvent::run_success(pipeline_name, row, node.records as u64),
                        !violations.is_empty(),
                    ));
                }
                (None, true) => {
                    let msg = profile_failures
                        .iter()
                        .find(|(id, _)| id == row)
                        .map(|(_, m)| m.clone())
                        .unwrap_or_default();
                    events.push(NotifyEvent::run_failure(
                        pipeline_name,
                        row,
                        "profile_drift",
                        msg,
                    ));
                }
                (Some(msg), _) => {
                    events.push(NotifyEvent::run_failure(pipeline_name, row, "sink", msg));
                }
            }
            for v in &violations {
                events.push(NotifyEvent::sla_breach(
                    pipeline_name,
                    row,
                    v.kind(),
                    v.to_string(),
                ));
            }
            if let (Some(o), Some(spec)) = (&profile_outcome, cfg.profiling.as_ref())
                && spec.on_drift != faucet_core::OnProfileDrift::Warn
            {
                for d in &o.drift {
                    events.push(NotifyEvent::profile_drift(
                        pipeline_name,
                        row,
                        &d.column,
                        d.metric.as_str(),
                        d.to_string(),
                    ));
                }
            }
            crate::notify::dispatch(
                notifier,
                (None, pipeline_name.to_string(), row.to_string()),
                events,
            );
        }
        #[cfg(not(feature = "notify"))]
        let _ = (&violations, node_failed_by_profile);
        #[cfg(not(feature = "catalog"))]
        let _ = &profile_outcome;

        // ── OpenLineage terminal event (#459) ────────────────────────────────
        // A node failed by `profiling.on_drift: fail` is a failed run here too,
        // as it is for notifications and the catalog (#1168 R168).
        #[cfg(feature = "lineage")]
        if let (Some(em), Some(lc)) = (lineage, cfg.lineage.as_ref()) {
            let profile_failure = profile_failures
                .iter()
                .find(|(id, _)| id == row)
                .map(|(_, m)| m.clone());
            let error = node.error.clone().or(profile_failure);
            if let Some(ctx) = lineage_ctx(
                cfg,
                pipeline_name,
                run_id,
                row,
                identities,
                reaching,
                lc,
                node.records as u64,
                error.clone(),
            ) {
                let ctx = lineage_stamped(ctx, lineage_started_at, Some(chrono::Utc::now()));
                let ev = if error.is_none() {
                    faucet_lineage::EventType::Complete
                } else {
                    faucet_lineage::EventType::Fail
                };
                em.emit(ev, &ctx).await;
            }
        }

        // ── Data Movement Catalog (#279 / #459) ──────────────────────────────
        // One record per sink node: every source that reaches it as an input,
        // plus the sink itself. A successful node only — a failed one's partial
        // volume is not a signal, matching the matrix path.
        #[cfg(feature = "catalog")]
        if node.error.is_none()
            && let Some(handle) = catalog.as_ref()
            && let Some(sink_id) = identities.get(row)
        {
            use crate::catalog::model::canonicalize_uri;
            use crate::serve::history::catalog::{CatalogUpdate, DatasetObservation, DatasetRole};

            let sources: Vec<DatasetObservation> = reaching
                .get(row)
                .map(Vec::as_slice)
                .unwrap_or_default()
                .iter()
                .filter_map(|src| {
                    let ident = identities.get(src)?;
                    Some(DatasetObservation {
                        uri: canonicalize_uri(&ident.dataset_uri, &ident.config, clock),
                        kind: ident.kind.clone(),
                        role: DatasetRole::Source,
                        // Each input reports what *it* read, so a merge's edge
                        // volumes sum to the sink instead of repeating its total.
                        records: reported
                            .nodes
                            .iter()
                            .find(|n| &n.node_id == src)
                            .map(|n| n.records as u64)
                            .unwrap_or(0),
                        schema: None,
                    })
                })
                .collect();

            // A node failed by `profiling.on_drift: fail` is a failed run: its
            // profile is still recorded below, its run is not (#789 CLI-85).
            if node_failed_by_profile {
                tracing::debug!(node = %row, "failed by profile drift; run not catalogued");
            } else if sources.is_empty() {
                tracing::debug!(node = %row, "no source reaches this sink; nothing to catalog");
            } else {
                let update = CatalogUpdate {
                    run_id: run_id.to_string(),
                    pipeline: pipeline_name.to_string(),
                    row: row.to_string(),
                    recorded_at: chrono::Utc::now(),
                    sources,
                    sink: DatasetObservation {
                        uri: canonicalize_uri(&sink_id.dataset_uri, &sink_id.config, clock),
                        kind: sink_id.kind.clone(),
                        role: DatasetRole::Sink,
                        schema: None,
                        records: node.records as u64,
                    },
                    // Column lineage is derived from a single transform chain; a
                    // graph's per-node chains are not that, so it is left absent
                    // rather than fabricated.
                    column_lineage: None,
                };
                crate::catalog::record(handle, &update).await;
            }
            if let Some(o) = &profile_outcome {
                use crate::serve::history::catalog::{CatalogProfileRecord, dataset_id};
                let uri = canonicalize_uri(&sink_id.dataset_uri, &sink_id.config, clock);
                let record = CatalogProfileRecord {
                    run_id: run_id.to_string(),
                    pipeline: pipeline_name.to_string(),
                    row: row.to_string(),
                    recorded_at: chrono::Utc::now(),
                    profile: o.profile.clone(),
                    drift: o.drift.clone(),
                    baseline_runs: o.baseline_runs,
                };
                crate::catalog::record_profile(handle, &dataset_id(&uri), &record).await;
            }
        }
    }
    profile_failures
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::topology::NodeErrorKind;

    fn cfg(yaml: &str) -> PipelineConfig {
        crate::yaml::from_str(yaml).expect("valid config")
    }

    /// #789 CLI-61: a misspelt node key is an error, not a silent no-op.
    #[test]
    fn unknown_node_keys_are_refused() {
        for node in [
            "{ kind: sink, ref: out, confg: { table: eu } }",
            "{ kind: transform, transfroms: [] }",
            "{ kind: tee, channel_capacty: 4 }",
            "{ kind: merge, extra: 1 }",
        ] {
            let yaml = format!("version: 1\npipeline:\n  nodes:\n    n: {node}\n");
            let err = crate::yaml::from_str::<PipelineConfig>(&yaml).unwrap_err();
            assert!(err.to_string().contains("unknown field"), "{node}: {err}");
        }
        crate::yaml::from_str::<PipelineConfig>(
            "version: 1\npipeline:\n  nodes:\n    n: { kind: sink, ref: out, config: { table: eu } }\n",
        )
        .expect("known keys still parse");
    }

    /// #789 CLI-62: `${vars.*}` in a node override resolves at load time.
    #[test]
    fn vars_resolve_inside_node_configs() {
        let yaml = "version: 1\nvars: { table: orders_eu, mode: snake }\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n  nodes:\n    s: { kind: source }\n    t: { kind: transform, transforms: [ { type: keys_case, config: { mode: \"${vars.mode}\" } } ] }\n    w: { kind: sink, config: { path: \"${vars.table}.jsonl\" } }\n  edges:\n    - { from: s, to: t }\n    - { from: t, to: w }\n";
        let c = PipelineConfig::from_text(yaml, std::path::Path::new("t.yaml")).unwrap();
        let NodeSpec::Sink { config, .. } = &c.pipeline.nodes["w"] else {
            panic!()
        };
        assert_eq!(config.as_ref().unwrap()["path"], "orders_eu.jsonl");
        let NodeSpec::Transform { transforms } = &c.pipeline.nodes["t"] else {
            panic!()
        };
        assert_eq!(transforms[0].config["mode"], "snake");
        validate_topology_spec(&c).unwrap();

        let raw = cfg(yaml);
        let err = validate_topology_spec(&raw).unwrap_err().to_string();
        assert!(
            err.contains("`${vars.") && err.contains("never resolved"),
            "{err}"
        );
    }

    /// #789 CLI-82: a preview of an exactly-once graph runs at-least-once.
    #[test]
    fn previews_run_at_least_once() {
        let c = cfg(
            "version: 1\ndelivery: exactly_once\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n  nodes:\n    s: { kind: source }\n    w: { kind: sink }\n  edges:\n    - { from: s, to: w }\n",
        );
        assert_eq!(
            run_governance(&c, false).unwrap().delivery,
            faucet_core::DeliveryMode::ExactlyOnce
        );
        assert_eq!(
            run_governance(&c, true).unwrap().delivery,
            faucet_core::DeliveryMode::AtLeastOnce
        );
    }

    /// #789 CLI-63: SLA and profiling need history in topology mode too.
    #[test]
    fn sla_and_profiling_gates_apply_to_a_graph() {
        let graph = "pipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n  nodes:\n    s: { kind: source }\n    w: { kind: sink }\n  edges:\n    - { from: s, to: w }\n";
        let err = validate_topology_spec(&cfg(&format!(
            "version: 1\nsla: {{ max_staleness_secs: 60 }}\n{graph}"
        )))
        .unwrap_err()
        .to_string();
        assert!(err.contains("topology: sla.max_staleness_secs"), "{err}");
        let err = validate_topology_spec(&cfg(&format!("version: 1\nprofiling: {{}}\n{graph}")))
            .unwrap_err()
            .to_string();
        assert!(err.contains("profiling: needs a `state:` block"), "{err}");
        let with_state = graph.replace(
            "pipeline:\n",
            "pipeline:\n  state: { type: file, config: { path: ./st } }\n",
        );
        validate_topology_spec(&cfg(&format!(
            "version: 1\nsla: {{ max_staleness_secs: 60 }}\nprofiling: {{}}\n{with_state}"
        )))
        .unwrap();
    }

    /// #789 CLI-84: the sink refusal points at what a graph can do.
    #[test]
    fn exactly_once_sink_refusal_names_the_graph_alternatives() {
        let c = cfg(
            "version: 1\ndelivery: exactly_once\npipeline:\n  state: { type: file, config: { path: ./st } }\n  sources: { a: { type: postgres-cdc, config: {} } }\n  sinks: { out: { type: elasticsearch, config: { write_mode: upsert, key: [id] } } }\n  nodes:\n    s: { kind: source, ref: a }\n    w: { kind: sink, ref: out }\n  edges:\n    - { from: s, to: w }\n",
        );
        let err = validate_topology_spec(&c).unwrap_err().to_string();
        assert!(
            err.contains("delivery: at_least_once") && err.contains("matrix pipeline"),
            "{err}"
        );
    }

    // ─── build_summary ──────────────────────────────────────────────────────

    /// Per-sink counts as the executor sees them (a `HashMap`, hence unordered).
    fn sinks(pairs: &[(&str, usize)]) -> HashMap<String, usize> {
        pairs.iter().map(|(k, v)| ((*k).to_string(), *v)).collect()
    }

    /// `build_summary` with no node identities and a fixed clock.
    fn summarize(
        per_sink: &HashMap<String, usize>,
        failures: &[(&str, &str, Option<NodeErrorKind>)],
    ) -> RunSummary {
        build_summary(
            per_sink,
            &HashMap::new(),
            failures,
            &NodeIdentities::new(),
            DateTime::parse_from_rfc3339("2026-07-06T10:30:00Z").unwrap(),
        )
    }

    /// A succeeded sink node with an identity leaves the dataset it wrote on
    /// its invocation, named as the matrix executor names it (#1184); a node
    /// with no identity, or no URI, names none.
    #[cfg(feature = "serve")]
    #[test]
    fn a_sink_node_with_an_identity_carries_its_dataset() {
        let clock = DateTime::parse_from_rfc3339("2026-07-06T10:30:00Z").unwrap();
        let mut identities = NodeIdentities::new();
        identities.insert(
            "out".into(),
            NodeIdentity {
                kind: "file".into(),
                dataset_uri: "file://./out/dt=2026-07-06/x.jsonl".into(),
                config: serde_json::json!({"path": "./out/dt=${now.date}/x.jsonl"}),
            },
        );
        identities.insert(
            "blank".into(),
            NodeIdentity {
                kind: "x".into(),
                dataset_uri: String::new(),
                config: serde_json::json!({}),
            },
        );
        let summary = build_summary(
            &sinks(&[("out", 4), ("blank", 1), ("unknown", 2)]),
            &[("out".to_string(), 3u64)].into_iter().collect(),
            &[],
            &identities,
            clock,
        );
        let by: HashMap<&str, _> = summary
            .invocations
            .iter()
            .map(|i| (i.row_id.as_str(), i.dataset.clone()))
            .collect();
        let out = by["out"]
            .clone()
            .expect("the identified node wrote a dataset");
        assert_eq!(out.records, 4);
        assert_eq!(
            out.quarantined, 3,
            "the node's DLQ rows travel with the write"
        );
        assert_eq!(out.dataset_uri, "file://./out/dt=${now.date}/x.jsonl");
        assert_eq!(
            out.dataset_id,
            crate::serve::history::catalog::dataset_id("file://./out/dt=${now.date}/x.jsonl")
        );
        assert!(by["blank"].is_none() && by["unknown"].is_none());
    }

    #[test]
    fn summary_rows_are_one_per_sink_node_sorted_by_id() {
        // `per_sink` is a HashMap, so without the explicit sort the row order
        // would vary run to run — and `faucet run --output json` prints it.
        let summary = summarize(&sinks(&[("zulu", 3), ("alpha", 7), ("mike", 0)]), &[]);
        let rows: Vec<(&str, usize)> = summary
            .invocations
            .iter()
            .map(|i| (i.row_id.as_str(), i.records_written))
            .collect();
        assert_eq!(rows, vec![("alpha", 7), ("mike", 0), ("zulu", 3)]);
        assert!(
            summary.invocations.iter().all(|i| i.error.is_none()),
            "no node failed, so no row carries an error"
        );
    }

    #[test]
    fn summary_appends_one_row_per_failed_node_attributed_to_that_node() {
        // #459: a failure is attributed to the node that produced it, not to a
        // single flat `topology` row.
        let summary = summarize(
            &sinks(&[("sink_a", 5)]),
            &[
                ("source_x", "connection refused", Some(NodeErrorKind::Other)),
                ("sink_b", "disk full", Some(NodeErrorKind::Other)),
            ],
        );
        // The sink-count row comes first, then the failures in node order.
        assert_eq!(summary.invocations[0].row_id, "sink_a");
        assert_eq!(summary.invocations[0].records_written, 5);

        let failures: Vec<(&str, &str)> = summary
            .invocations
            .iter()
            .filter_map(|i| i.error.as_deref().map(|e| (i.row_id.as_str(), e)))
            .collect();
        assert_eq!(
            failures,
            vec![("source_x", "connection refused"), ("sink_b", "disk full")]
        );
        assert!(
            summary
                .invocations
                .iter()
                .filter(|i| i.error.is_some())
                .all(|i| i.records_written == 0),
            "a failure row reports no records written"
        );
    }

    #[test]
    fn summary_classifies_from_the_typed_kind_never_from_the_text() {
        // #658 landed, so the kind now travels from the node instead of being
        // dropped — but the original guarantee this test was written for still
        // holds and is the half that matters: classification comes from the
        // typed kind, never from what the message happens to say.
        let looks_like_a_trip = summarize(
            &sinks(&[("s", 1)]),
            &[("s", "Circuit open after 3 consecutive failures", None)],
        );
        assert!(
            looks_like_a_trip
                .invocations
                .iter()
                .all(|i| i.error_kind.is_none()),
            "a message that reads like a breaker trip, with no typed kind behind \
             it, must not be classified as one"
        );

        // And the converse: a node that really did trip carries the kind
        // through, which is what earns the scheduler cooldown.
        let real_trip = summarize(
            &sinks(&[("s", 1)]),
            &[("s", "anything at all", Some(NodeErrorKind::CircuitOpen))],
        );
        let classified: Vec<_> = real_trip
            .invocations
            .iter()
            .filter_map(|i| i.error_kind)
            .collect();
        assert_eq!(
            classified,
            vec![InvocationErrorKind::CircuitOpen],
            "the typed kind must survive the hop into the run summary"
        );
    }

    #[test]
    fn summary_of_an_empty_run_is_empty() {
        assert!(summarize(&HashMap::new(), &[]).invocations.is_empty());
    }

    #[cfg(feature = "lineage")]
    fn lineage_cfg() -> faucet_lineage::LineageConfig {
        serde_json::from_value(serde_json::json!({
            "namespace": "ns",
            "transport": { "type": "file", "config": { "path": "/tmp/ol.jsonl" } },
        }))
        .expect("valid lineage config")
    }

    /// `validate_topology_spec` compiles the governance blocks and applies
    /// the DLQ / evolve gates a matrix row gets (#789 CLI-83).
    #[test]
    fn topology_validation_applies_governance_gates() {
        let with = |extra: &str| cfg(&format!("{LINEAR}{extra}"));
        assert!(validate_topology_spec(&cfg(LINEAR)).is_ok());
        let err = validate_topology_spec(&with("  schema: { on_drift: evolve }\n"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("evolve is not supported by sink 'jsonl'"),
            "{err}"
        );
        let err = validate_topology_spec(&with("  schema: { on_drift: quarantine }\n"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("needs a `dlq:` block"), "{err}");
        #[cfg(feature = "masking")]
        assert!(
            validate_topology_spec(&with(
                "  masking: { rules: [ { match: { field_pattern: \"(\" }, action: { type: redact } } ] }\n"
            ))
            .is_err(),
            "a bad masking regex fails validation, not the run"
        );
    }

    const LINEAR: &str = r#"version: 1
name: p
pipeline:
  sources:
    a: { type: csv, config: { path: /tmp/a.csv } }
  sinks:
    o: { type: jsonl, config: { path: /tmp/o.jsonl } }
  nodes:
    s: { kind: source, ref: a }
    w: { kind: sink, ref: o }
  edges:
    - { from: s, to: w }
"#;

    /// `on_drift: fail` cannot see a column a sink node drops silently, so a
    /// node whose sink drops unknown fields is refused by name.
    #[cfg(feature = "sink-file")]
    #[test]
    fn drift_fail_is_refused_for_a_node_that_drops_unknown_fields() {
        let dropping = LINEAR.replace(
            "o: { type: jsonl, config: { path: /tmp/o.jsonl } }",
            "o: { type: file, config: { path: /tmp/o.csv, csv: { on_unknown_field: warn } } }",
        );
        let err =
            validate_topology_spec(&cfg(&format!("{dropping}  schema: {{ on_drift: fail }}\n")))
                .unwrap_err()
                .to_string();
        assert!(err.contains("sink node 'w'"), "{err}");
        assert!(err.contains("(sink 'file')"), "{err}");
        assert!(
            validate_topology_spec(&cfg(&format!("{LINEAR}  schema: {{ on_drift: fail }}\n")))
                .is_ok()
        );
    }

    /// The runtime policy backstop (#702) wraps every sink node; a quarantining
    /// rule needs a DLQ to route through, and that is refused before the graph
    /// is built.
    #[cfg(feature = "policy")]
    #[tokio::test]
    async fn policy_wraps_sink_nodes_and_quarantine_needs_a_dlq() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.csv"), "id,email\n1,a@b.io\n").unwrap();
        let yaml = |on_runtime: &str| {
            format!(
                r#"version: 1
name: p
pipeline:
  sources:
    a: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    o:
      type: jsonl
      config: {{ path: {out} }}
      attributes: {{ residency: eu }}
  nodes:
    s: {{ kind: source, ref: a }}
    w: {{ kind: sink, ref: o }}
  edges:
    - {{ from: s, to: w }}
policy:
  classifications:
    - {{ label: pii, value_detector: email }}
  rules:
    - {{ name: pii-eu, when: {{ label: pii }}, require: {{ residency: [eu] }}, on_runtime: {on_runtime} }}
"#,
                csv = dir.path().join("a.csv").display(),
                out = dir.path().join("o.jsonl").display(),
            )
        };
        let auth = crate::auth_catalog::AuthCatalog::default();
        let err = build_topology(&cfg(&yaml("quarantine")), &auth)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("needs a `dlq:` block"), "{err}");
        // `fail` needs no DLQ: the sink node is wrapped and the graph builds.
        let topo = build_topology(&cfg(&yaml("fail")), &auth).await.unwrap();
        drop(topo);
        // A dry run skips the wrap entirely.
        let opts = TopologyRunOptions {
            dry_run: true,
            ..Default::default()
        };
        assert!(
            build_topology_with(&cfg(&yaml("quarantine")), &auth, &opts)
                .await
                .is_ok()
        );
    }

    /// The invariant #459 exists to hold: nothing is parsed-but-ignored, so
    /// `validate` has nothing to warn about. If this fails because a block was
    /// added to the list, wire the block instead of updating the assertion.
    #[test]
    fn no_block_is_inert() {
        let mut c = cfg(LINEAR);
        c.sla =
            Some(serde_json::from_value(serde_json::json!({ "max_staleness_secs": 60 })).unwrap());
        assert!(inert_blocks(&c).is_empty());
    }

    /// `is_topology` is the load-bearing predicate that branches run/validate/
    /// preview between matrix mode and topology mode: a non-empty `pipeline.nodes`
    /// selects topology mode, its absence keeps matrix mode.
    #[test]
    fn is_topology_true_only_with_nodes() {
        assert!(
            is_topology(&cfg(LINEAR)),
            "a config with nodes is topology mode"
        );

        let matrix = cfg(r#"version: 1
name: p
pipeline:
  source: { type: csv, config: { path: /tmp/a.csv } }
  sink:   { type: jsonl, config: { path: /tmp/o.jsonl } }
"#);
        assert!(
            !is_topology(&matrix),
            "a plain source/sink config is matrix mode, not topology"
        );
    }

    /// Kind precedence: an inline `type` on the node wins over its template, so
    /// the exactly-once gate classifies the connector the run will actually build.
    #[test]
    fn resolved_kind_prefers_inline_type_over_template() {
        let c = cfg(r#"version: 1
name: p
pipeline:
  sinks:
    o: { type: jsonl, config: { path: /tmp/o.jsonl } }
  nodes:
    s: { kind: source, type: csv, config: { path: /tmp/a.csv } }
    w: { kind: sink, ref: o, type: stdout, config: {} }
  edges:
    - { from: s, to: w }
"#);
        assert_eq!(
            resolved_node_kind(&c, &c.pipeline.nodes["w"]).as_deref(),
            Some("stdout")
        );
        assert_eq!(
            resolved_node_kind(&c, &c.pipeline.nodes["s"]).as_deref(),
            Some("csv")
        );
    }

    /// A non-connector node has no kind — the gate must skip it rather than
    /// treating an empty string as an unsupported connector.
    #[test]
    fn resolved_kind_is_none_for_a_structural_node() {
        let c = cfg(r#"version: 1
name: p
pipeline:
  sources:
    a: { type: csv, config: { path: /tmp/a.csv } }
  sinks:
    o: { type: jsonl, config: { path: /tmp/o.jsonl } }
  nodes:
    s: { kind: source, ref: a }
    f: { kind: tee, fanout: 1 }
    w: { kind: sink, ref: o }
  edges:
    - { from: s, to: f }
    - { from: f, to: w }
"#);
        assert!(resolved_node_kind(&c, &c.pipeline.nodes["f"]).is_none());
    }

    /// A sink with no reaching source produces no lineage event. Emitting one
    /// would name an input dataset the run never read.
    #[cfg(feature = "lineage")]
    #[test]
    fn lineage_ctx_is_none_without_a_reaching_source() {
        let c = cfg(LINEAR);
        let mut identities = NodeIdentities::new();
        identities.insert(
            "w".to_string(),
            NodeIdentity {
                kind: "jsonl".into(),
                dataset_uri: "file:///tmp/o.jsonl".into(),
                config: Value::Null,
            },
        );
        let lc = lineage_cfg();
        // `reaching` deliberately empty: the sink is in the graph but no source
        // reaches it.
        let ctx = lineage_ctx(
            &c,
            "p",
            "run-1",
            "w",
            &identities,
            &std::collections::HashMap::new(),
            &lc,
            0,
            None,
        );
        assert!(ctx.is_none());
    }

    /// A merge sink's event carries every reaching source as an input, and
    /// deliberately no column lineage — the per-column derivation is not knowable
    /// from the graph, so it is omitted rather than guessed.
    #[cfg(feature = "lineage")]
    #[test]
    fn lineage_ctx_carries_all_inputs_and_no_column_lineage() {
        let c = cfg(LINEAR);
        let mut identities = NodeIdentities::new();
        for (id, uri) in [
            ("sa", "file:///tmp/a.csv"),
            ("sb", "file:///tmp/b.csv"),
            ("w", "file:///tmp/o.jsonl"),
        ] {
            identities.insert(
                id.to_string(),
                NodeIdentity {
                    kind: "csv".into(),
                    dataset_uri: uri.into(),
                    config: Value::Null,
                },
            );
        }
        let lc = lineage_cfg();
        let reaching = std::collections::HashMap::from([(
            "w".to_string(),
            vec!["sa".to_string(), "sb".to_string()],
        )]);
        let ctx = lineage_ctx(&c, "p", "run-1", "w", &identities, &reaching, &lc, 7, None)
            .expect("both sources known");
        assert_eq!(ctx.job_name, "p.w");
        assert_eq!(
            ctx.inputs
                .iter()
                .map(|d| d.name.as_str())
                .collect::<Vec<_>>(),
            vec!["file:///tmp/a.csv", "file:///tmp/b.csv"]
        );
        assert_eq!(ctx.output.name, "file:///tmp/o.jsonl");
        assert_eq!(ctx.records, 7);
        assert!(ctx.column_lineage.is_none());
    }

    /// R307: the stamped context carries the run's nominal start and finish.
    #[cfg(feature = "lineage")]
    #[test]
    fn lineage_stamped_carries_the_nominal_start_and_finish() {
        let (identities, reaching) = {
            let mut identities = NodeIdentities::new();
            identities.insert(
                "s".into(),
                NodeIdentity {
                    kind: "csv".into(),
                    dataset_uri: "file:///in.csv".into(),
                    config: Value::Null,
                },
            );
            identities.insert(
                "w".into(),
                NodeIdentity {
                    kind: "jsonl".into(),
                    dataset_uri: "file:///out.jsonl".into(),
                    config: Value::Null,
                },
            );
            let mut reaching = std::collections::HashMap::new();
            reaching.insert("w".to_string(), vec!["s".to_string()]);
            (identities, reaching)
        };
        let c = cfg(LINEAR);
        let lc = lineage_cfg();
        let ctx = lineage_ctx(&c, "p", "run-1", "w", &identities, &reaching, &lc, 3, None)
            .expect("context");
        let start = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .to_utc();
        let end = start + chrono::Duration::seconds(7);
        let stamped = lineage_stamped(ctx, start, Some(end));
        assert_eq!(stamped.started_at, start);
        assert_eq!(stamped.finished_at, Some(end));
        assert_eq!(stamped.records, 3, "everything else is untouched");
    }

    /// An input whose identity was never recorded is dropped, not rendered as an
    /// empty dataset name.
    #[cfg(feature = "lineage")]
    #[test]
    fn lineage_ctx_skips_an_unknown_input() {
        let c = cfg(LINEAR);
        let mut identities = NodeIdentities::new();
        for (id, uri) in [("sa", "file:///tmp/a.csv"), ("w", "file:///tmp/o.jsonl")] {
            identities.insert(
                id.to_string(),
                NodeIdentity {
                    kind: "csv".into(),
                    dataset_uri: uri.into(),
                    config: Value::Null,
                },
            );
        }
        let lc = lineage_cfg();
        let reaching = std::collections::HashMap::from([(
            "w".to_string(),
            vec!["sa".to_string(), "ghost".to_string()],
        )]);
        let ctx = lineage_ctx(&c, "p", "run-1", "w", &identities, &reaching, &lc, 1, None)
            .expect("one known source is enough");
        assert_eq!(ctx.inputs.len(), 1);
    }

    /// `reaching_sources` walks through structural nodes, so a join's two labelled
    /// inputs both surface on the downstream sink.
    #[test]
    fn reaching_sources_traverses_a_join() {
        let c = cfg(r#"version: 1
name: p
pipeline:
  sources:
    a: { type: csv, config: { path: /tmp/a.csv } }
    b: { type: csv, config: { path: /tmp/b.csv } }
  sinks:
    o: { type: jsonl, config: { path: /tmp/o.jsonl } }
  nodes:
    probe: { kind: source, ref: a }
    build: { kind: source, ref: b }
    j:
      kind: join
      mode: left
      build: { edge: build_in, key: id }
      probe: { edge: probe_in, key: id }
    w: { kind: sink, ref: o }
  edges:
    - { from: probe, to: j, as: probe_in }
    - { from: build, to: j, as: build_in }
    - { from: j, to: w }
"#);
        let reaching = reaching_sources(&c);
        assert_eq!(
            reaching["w"],
            vec!["build".to_string(), "probe".to_string()]
        );
    }

    /// A cyclic edge set must not hang the traversal. Cycles are rejected by
    /// graph validation, but this helper also runs from `validate`, so it has to
    /// terminate on a config that has not been validated yet.
    #[test]
    fn reaching_sources_terminates_on_a_cycle() {
        let c = cfg(r#"version: 1
name: p
pipeline:
  sources:
    a: { type: csv, config: { path: /tmp/a.csv } }
  sinks:
    o: { type: jsonl, config: { path: /tmp/o.jsonl } }
  nodes:
    s: { kind: source, ref: a }
    t1: { kind: transform, transforms: [ { type: flatten, config: {} } ] }
    t2: { kind: transform, transforms: [ { type: flatten, config: {} } ] }
    w: { kind: sink, ref: o }
  edges:
    - { from: s, to: t1 }
    - { from: t1, to: t2 }
    - { from: t2, to: t1 }
    - { from: t2, to: w }
"#);
        assert_eq!(reaching_sources(&c)["w"], vec!["s".to_string()]);
    }

    fn eo_kafka_graph(transform: &str, sink_config: &str) -> PipelineConfig {
        cfg(&format!(
            r#"version: 1
name: p
delivery: exactly_once
pipeline:
  state: {{ type: file, config: {{ path: /tmp/st }} }}
  sources:
    a: {{ type: kafka, config: {{}} }}
  sinks:
    o: {{ type: sqlite, config: {sink_config} }}
  nodes:
    s: {{ kind: source, ref: a }}
    x: {{ kind: transform, transforms: [ {transform} ] }}
    w: {{ kind: sink, ref: o }}
  edges:
    - {{ from: s, to: x }}
    - {{ from: x, to: w }}
"#
        ))
    }

    /// review 868 other 1: a replay that straddles a committed position is
    /// trimmed by the source's position fields, so a transform that removes
    /// them is refused unless every sink deduplicates by key.
    #[test]
    fn exactly_once_refuses_a_transform_that_removes_the_position_fields() {
        let append = "{ path: /tmp/o.db }";
        for t in [
            "{ type: select, config: { fields: [value.id] } }",
            "{ type: drop, config: { fields: [offset] } }",
            "{ type: cdc_unwrap, config: {} }",
        ] {
            let err = validate_topology_spec(&eo_kafka_graph(t, append))
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("node 'x'") && err.contains("`offset`"),
                "{t}: {err}"
            );
        }
        for t in [
            "{ type: select, config: { fields: [topic, partition, offset, value] } }",
            "{ type: filter, config: { expr: \"true\" } }",
            "{ type: flatten, config: {} }",
            "{ type: drop, config: { fields: [value.secret] } }",
        ] {
            let c = eo_kafka_graph(t, append);
            assert!(
                !validate_exactly_once(&c)
                    .err()
                    .is_some_and(|e| e.to_string().contains("node 'x'")),
                "{t}"
            );
        }
        let keyed = "{ path: /tmp/o.db, write_mode: upsert, key: [id] }";
        let c = eo_kafka_graph("{ type: cdc_unwrap, config: {} }", keyed);
        assert!(
            !validate_exactly_once(&c)
                .err()
                .is_some_and(|e| e.to_string().contains("node 'x'")),
            "a keyed sink overwrites a replayed record"
        );
    }

    #[test]
    fn flatten_only_rewrites_an_object_position_field() {
        let t = |kind: &str| TransformSpec {
            kind: kind.into(),
            config: serde_json::json!({}),
        };
        assert!(may_remove_fields(&t("flatten"), &["resume_token"]));
        assert!(!may_remove_fields(&t("flatten"), &["lsn"]));
        assert!(may_remove_fields(&t("sql"), &["lsn"]));
        let set = TransformSpec {
            kind: "set".into(),
            config: serde_json::json!({ "field": "lsn.x", "value": 1 }),
        };
        assert!(may_remove_fields(&set, &["lsn"]));
        assert!(!keyed_sink(
            &serde_json::json!({ "write_mode": "upsert", "key": [] })
        ));
    }

    #[test]
    fn exactly_once_refuses_an_overwrite_sink_node() {
        let c = cfg(r#"version: 1
name: p
delivery: exactly_once
pipeline:
  state: { type: file, config: { path: /tmp/st } }
  sources:
    a: { type: postgres-cdc, config: {} }
  sinks:
    o: { type: sqlite, config: { path: /tmp/o.db, write_mode: overwrite } }
  nodes:
    s: { kind: source, ref: a }
    w: { kind: sink, ref: o }
  edges:
    - { from: s, to: w }
"#);
        let err = validate_topology_spec(&c).unwrap_err().to_string();
        assert!(err.contains("sink node 'w'"), "{err}");
        assert!(err.contains("write_mode: overwrite"), "{err}");
    }

    #[test]
    fn a_complete_read_source_node_is_refused() {
        let graph = |on_gap: &str| {
            format!(
                "version: 1\nname: p\npipeline:\n  state: {{ type: file, config: {{ path: ./st }} }}\n  \
                 sources:\n    a: {{ type: dynamodb, config: {{ table_name: t, mode: streams, \
                 on_gap: {on_gap} }} }}\n  sinks:\n    o: {{ type: stdout, config: {{}} }}\n  \
                 nodes:\n    s: {{ kind: source, ref: a }}\n    w: {{ kind: sink, ref: o }}\n  \
                 edges:\n    - {{ from: s, to: w }}\n"
            )
        };
        let err = validate_topology_spec(&cfg(&graph("resnapshot")))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("topology source node 's'") && err.contains("whole dataset"),
            "{err}"
        );
        validate_topology_spec(&cfg(&graph("fail"))).unwrap();
    }

    #[test]
    fn a_postgres_cdc_source_node_needs_a_state_block() {
        let graph = r#"name: p
pipeline:
  sources:
    a: { type: postgres-cdc, config: {} }
  sinks:
    o: { type: stdout, config: {} }
  nodes:
    s: { kind: source, ref: a }
    w: { kind: sink, ref: o }
  edges:
    - { from: s, to: w }
"#;
        let err = validate_topology_spec(&cfg(&format!("version: 1\n{graph}")))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("topology source node 's': postgres-cdc needs a `state:` block"),
            "{err}"
        );
        let with = |kind: &str| {
            graph.replace(
                "pipeline:\n",
                &format!("pipeline:\n  state: {{ type: {kind}, config: {{ path: ./st }} }}\n"),
            )
        };
        validate_topology_spec(&cfg(&format!("version: 1\n{}", with("file")))).unwrap();
        validate_topology_spec(&cfg(&format!("version: 1\n{}", with("memory")))).unwrap();
    }

    #[test]
    fn a_queue_source_that_acks_on_read_is_refused_in_a_graph() {
        let yaml = |source: &str| {
            format!(
                r#"version: 1
name: p
pipeline:
  sources:
    a: {source}
  sinks:
    o: {{ type: stdout, config: {{}} }}
  nodes:
    s: {{ kind: source, ref: a }}
    w: {{ kind: sink, ref: o }}
  edges:
    - {{ from: s, to: w }}
"#
            )
        };
        for source in [
            r#"{ type: sqs, config: { queue_url: "https://q" } }"#,
            r#"{ type: rabbitmq, config: { queue: q } }"#,
            r#"{ type: nats, config: { subject: s, jetstream_stream: S, jetstream_consumer: c } }"#,
        ] {
            let err = validate_topology_spec(&cfg(&yaml(source)))
                .unwrap_err()
                .to_string();
            assert!(err.contains("source node 's'"), "{err}");
            assert!(err.contains("acknowledges messages"), "{err}");
        }
        validate_topology_spec(&cfg(&yaml(r#"{ type: nats, config: { subject: s } }"#)))
            .expect("core NATS acks nothing");
    }

    #[test]
    fn usage_is_the_only_inert_block() {
        let mut c = cfg(LINEAR);
        c.usage = Some(serde_json::from_value(serde_json::json!({})).unwrap());
        let inert = inert_blocks(&c);
        assert_eq!(inert.len(), 1);
        assert_eq!(inert[0].0, "usage");
    }

    #[test]
    fn source_label_names_every_reaching_kind() {
        let c = cfg(r#"version: 1
name: p
pipeline:
  sources:
    a: { type: csv, config: { path: /tmp/a.csv } }
    b: { type: jsonl, config: { path: /tmp/b.jsonl } }
  sinks:
    o: { type: jsonl, config: { path: /tmp/o.jsonl } }
  nodes:
    sa: { kind: source, ref: a }
    sb: { kind: source, ref: b }
    sc: { kind: source, ref: a }
    m: { kind: merge }
    w: { kind: sink, ref: o }
  edges:
    - { from: sa, to: m }
    - { from: sb, to: m }
    - { from: sc, to: m }
    - { from: m, to: w }
"#);
        let reaching = reaching_sources(&c);
        assert_eq!(source_label(&c, reaching.get("w")), "csv+jsonl");
        assert_eq!(source_label(&c, None), "");
    }

    #[test]
    fn a_budget_without_allowed_sinks_checks_nothing() {
        let c = cfg(LINEAR);
        let open = faucet_core::BudgetSpec {
            max_records: Some(1),
            ..Default::default()
        };
        check_budget_sinks(&c, Some(&open)).unwrap();
        check_budget_sinks(&c, None).unwrap();
        let by_kind = faucet_core::BudgetSpec {
            allowed_sinks: vec!["jsonl".into()],
            ..Default::default()
        };
        check_budget_sinks(&c, Some(&by_kind)).unwrap();
    }

    struct NullSink;
    #[async_trait::async_trait]
    impl faucet_core::Sink for NullSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, faucet_core::FaucetError> {
            Ok(records.len())
        }
    }

    #[tokio::test]
    async fn a_spent_duration_budget_is_a_verdict_on_its_node() {
        let cancel = CancellationToken::new();
        let governed = faucet_core::Governance::new()
            .with_cancel(cancel.clone())
            .with_budget(faucet_core::BudgetSpec {
                max_duration_secs: Some(1),
                ..Default::default()
            })
            .sink_builder()
            .build(Box::new(NullSink));
        let mut budgets = TopologyBudgets::default();
        budgets
            .states
            .insert("w".into(), governed.budget_handle().unwrap());
        assert!(budgets.verdicts().is_empty());
        tokio::time::timeout(std::time::Duration::from_secs(5), cancel.cancelled())
            .await
            .expect("the duration ceiling cancels the run");
        let verdicts = budgets.verdicts();
        assert_eq!(verdicts.len(), 1);
        assert_eq!(verdicts[0].0, "w");
        assert!(verdicts[0].1.contains("max_duration_secs"), "{verdicts:?}");
    }

    /// #844: offline validation checks every connector config without building
    /// a connector, so nothing is opened or created.
    #[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
    #[tokio::test]
    async fn offline_validation_builds_no_connector() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("never.jsonl");
        let yaml = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: {in_} }} }}\n  sink: {{ type: jsonl, config: {{ path: {out} }} }}\n  nodes:\n    s: {{ kind: source }}\n    t: {{ kind: transform, transforms: [] }}\n    w: {{ kind: sink }}\n  edges:\n    - {{ from: s, to: t }}\n    - {{ from: t, to: w }}\n",
            in_ = dir.path().join("missing.csv").display(),
            out = out.display(),
        );
        let topo = validate_topology(&cfg(&yaml)).await.expect("valid");
        assert_eq!(topo.nodes().len(), 3);
        assert_eq!(topo.edges().len(), 2);
        assert!(!out.exists(), "validation must not create the sink's file");
        let placeholder = topo
            .nodes()
            .iter()
            .find_map(|n| match &n.kind {
                NodeKind::Source(s) if n.id == "s" => Some(s),
                _ => None,
            })
            .expect("source node");
        assert_eq!(placeholder.connector_name(), "offline");
        assert!(
            placeholder
                .fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// #844: a bad connector config is still refused offline, naming the node.
    #[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
    #[tokio::test]
    async fn offline_validation_refuses_bad_connector_configs() {
        let graph = "  nodes:\n    s: { kind: source }\n    w: { kind: sink }\n  edges:\n    - { from: s, to: w }\n";
        let bad_source = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv, nope: 1 }} }}\n  sink: {{ type: jsonl, config: {{ path: out.jsonl }} }}\n{graph}"
        );
        let err = validate_topology(&cfg(&bad_source)).await.unwrap_err();
        assert!(err.to_string().contains("node 's' source"), "{err}");
        let bad_sink = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: out.jsonl, nope: 1 }} }}\n{graph}"
        );
        let err = validate_topology(&cfg(&bad_sink)).await.unwrap_err();
        assert!(err.to_string().contains("node 'w' sink"), "{err}");
    }

    /// #844: `on_batch_error: dlq_all` on a best-effort sink is refused offline,
    /// as the live build refuses it, unless the DLQ opts in to duplicates.
    #[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
    #[tokio::test]
    async fn offline_validation_refuses_unsafe_dlq_all() {
        let doc = |extra: &str| {
            format!(
                "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: out.jsonl }} }}\n  dlq:\n    sink: {{ type: jsonl, config: {{ path: dlq.jsonl }} }}\n{extra}  nodes:\n    s: {{ kind: source }}\n    w: {{ kind: sink }}\n  edges:\n    - {{ from: s, to: w }}\n"
            )
        };
        let err = validate_topology(&cfg(&doc("    on_batch_error: dlq_all\n")))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("node 'w'") && err.to_string().contains("dlq_all"),
            "{err}"
        );
        validate_topology(&cfg(&doc(
            "    on_batch_error: dlq_all\n    allow_duplicates_on_dlq_all: true\n",
        )))
        .await
        .expect("opted in");
        validate_topology(&cfg(&doc(""))).await.expect("propagate");
    }

    /// #844: a keyed upsert sink is safe under `dlq_all` (a replayed row
    /// overwrites itself), so offline validation accepts it.
    #[cfg(all(feature = "source-csv", feature = "sink-sqlite"))]
    #[tokio::test]
    async fn offline_validation_accepts_dlq_all_on_a_keyed_sink() {
        let yaml = "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: sqlite, config: { database_url: 'sqlite:out.db', table_name: t, column_mapping: auto_map, write_mode: upsert, key: [id] } }\n  dlq:\n    sink: { type: sqlite, config: { database_url: 'sqlite:dlq.db', table_name: d, column_mapping: auto_map } }\n    on_batch_error: dlq_all\n  nodes:\n    s: { kind: source }\n    w: { kind: sink }\n  edges:\n    - { from: s, to: w }\n";
        validate_topology(&cfg(yaml))
            .await
            .expect("keyed sink is safe");
    }

    /// The identity-reporting builders still build the real connectors.
    #[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
    #[tokio::test]
    async fn identity_builders_build_live_connectors() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        std::fs::write(&input, "id\n1\n").unwrap();
        let yaml = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: {} }} }}\n  sink: {{ type: jsonl, config: {{ path: {} }} }}\n  nodes:\n    s: {{ kind: source }}\n    w: {{ kind: sink }}\n  edges:\n    - {{ from: s, to: w }}\n",
            input.display(),
            dir.path().join("out.jsonl").display(),
        );
        let c = cfg(&yaml);
        let auth = AuthCatalog::default();
        let opts = TopologyRunOptions::default();
        let (topo, ids) = build_topology_meta(&c, &auth, &opts).await.unwrap();
        assert_eq!(topo.nodes().len(), 2);
        assert_eq!(ids["s"].kind, "csv");
        let (topo, ids, _) = build_topology_full(&c, &auth, &opts).await.unwrap();
        assert_eq!(topo.nodes().len(), 2);
        assert_eq!(ids["w"].kind, "jsonl");
    }
}
