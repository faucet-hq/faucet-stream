//! Change impact analysis (#707) — who breaks if this row's output changes.
//!
//! `faucet plan` knows what a change does to *its own* destination; the Data
//! Movement Catalog (#279) knows the lineage graph across pipelines. This
//! module connects the two: given the row about to run and the schema it
//! would now write, it
//!
//! 1. finds the row's sink dataset in the catalog (by the lineage edge the
//!    row recorded on its last run — a row that has never run has no edge,
//!    and the report says so),
//! 2. computes the **schema delta** against the dataset's last observed
//!    schema — added / removed / retyped columns, with a removed+added pair
//!    reported as a **rename** when the row's own transform chain renames it
//!    (`rename_field` / `rename_keys`),
//! 3. walks the lineage graph **downstream** (source → sink edges, depth
//!    bounded), following each edge's recorded column lineage to say which
//!    downstream columns read an affected column; an edge with no column
//!    lineage (opaque transform, or recorded before lineage existed) makes
//!    everything past it `unknown` — never a false "none",
//! 4. escalates to `breaking` when a downstream pipeline's **data contract**
//!    (its last config snapshot's `contract`) declares an affected column,
//!    naming the contract version, and
//! 5. names the affected datasets' **owners** and declared **consumers**
//!    (a consumer listing `columns` is affected only when one of them is).
//!
//! Severity per item: `breaking` (a removed / retyped / renamed column that
//! something downstream reads), `additive` (only new columns), `unknown`
//! (opaque path), `none`. Everything here is pure over catalog reads —
//! nothing is written and no connector is built.

use crate::error::{CliError, CliResult};
use crate::expand::ExpandedNode;
use crate::serve::history::RunHistory;
use crate::serve::history::catalog::{CatalogConsumer, CatalogDataset, CatalogLineageEdge};
use faucet_lineage::ColumnOp;
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Default downstream hop bound.
pub const DEFAULT_DEPTH: u32 = 5;
/// Hard ceiling on the hop bound.
pub const MAX_DEPTH: u32 = 32;

/// How a change affects an item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// Nothing it reads changes.
    None,
    /// Only new columns appear.
    Additive,
    /// The path is opaque — a change may or may not reach it.
    Unknown,
    /// A column it reads is removed, retyped, or renamed.
    Breaking,
}

impl Severity {
    pub fn as_str(self) -> &'static str {
        match self {
            Severity::None => "none",
            Severity::Additive => "additive",
            Severity::Unknown => "unknown",
            Severity::Breaking => "breaking",
        }
    }
}

/// What happened to one column of the changed row's output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ColumnChange {
    Added,
    Removed,
    Retyped {
        from: String,
        to: String,
    },
    /// `from` (the removed name) is now written as `to`.
    Renamed {
        to: String,
    },
}

impl ColumnChange {
    fn severity(&self) -> Severity {
        match self {
            ColumnChange::Added => Severity::Additive,
            _ => Severity::Breaking,
        }
    }
}

/// The schema delta of the changed row's output.
#[derive(Debug, Clone, Default, Serialize)]
pub struct SchemaDelta {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub retyped: Vec<RetypedColumn>,
    pub renamed: Vec<RenamedColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetypedColumn {
    pub column: String,
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RenamedColumn {
    pub from: String,
    pub to: String,
}

impl SchemaDelta {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty()
            && self.removed.is_empty()
            && self.retyped.is_empty()
            && self.renamed.is_empty()
    }

    /// The per-column change map the downstream walk starts from.
    fn changes(&self) -> BTreeMap<String, ColumnChange> {
        let mut m = BTreeMap::new();
        for c in &self.added {
            m.insert(c.clone(), ColumnChange::Added);
        }
        for c in &self.removed {
            m.insert(c.clone(), ColumnChange::Removed);
        }
        for r in &self.retyped {
            m.insert(
                r.column.clone(),
                ColumnChange::Retyped {
                    from: r.from.clone(),
                    to: r.to.clone(),
                },
            );
        }
        for r in &self.renamed {
            m.insert(r.from.clone(), ColumnChange::Renamed { to: r.to.clone() });
        }
        m
    }
}

/// One affected downstream column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AffectedColumn {
    /// The column *in the affected dataset*.
    pub column: String,
    /// The change to the upstream column it reads.
    pub change: ColumnChange,
    /// The upstream column(s) it reads that changed.
    pub reads: Vec<String>,
}

/// A downstream data contract that declares an affected column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ContractHit {
    pub pipeline: String,
    pub row: String,
    pub version: String,
    /// The declared fields the change touches.
    pub fields: Vec<String>,
}

/// A writer of an affected dataset whose edge carried an affected column (or
/// whose edge is opaque), with the columns it carries and its own contract
/// check (R319).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AffectedWriter {
    pub pipeline: String,
    pub row: String,
    /// The affected columns this writer's edge carries (empty when opaque).
    pub columns: Vec<AffectedColumn>,
    /// This writer's edge has no usable column lineage (opaque, or its facet
    /// was evicted from the edge).
    pub opaque: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract: Option<ContractHit>,
}

/// One declared consumer, with its own severity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AffectedConsumer {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contact: Option<String>,
    pub severity: Severity,
    /// The affected columns it reads (all affected columns when it declared
    /// none).
    pub columns: Vec<String>,
}

/// One affected dataset.
#[derive(Debug, Clone, Serialize)]
pub struct AffectedDataset {
    pub id: String,
    pub uri: String,
    /// The pipeline / row that writes it (the last recorded edge into it).
    pub pipeline: String,
    pub row: String,
    /// Hops downstream of the changed row's sink (0 = the sink itself).
    pub depth: u32,
    pub severity: Severity,
    /// The path is opaque: an edge on the way carries no column lineage.
    pub opaque: bool,
    pub columns: Vec<AffectedColumn>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract: Option<ContractHit>,
    pub owners: Vec<String>,
    pub consumers: Vec<AffectedConsumer>,
    /// Every writer whose edge into this dataset carried an affected column
    /// (R319). `pipeline` / `row` above are the first of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writers: Vec<AffectedWriter>,
}

/// Where the planned schema came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlannedFrom {
    /// The plan's sample, run through the row's transforms.
    Sample,
    /// The catalog's last source schema, pushed through the row's transform
    /// chain by column lineage.
    Lineage,
    /// Nothing — the chain is opaque and no sample was given.
    Unknown,
}

/// The dataset the changed row writes.
#[derive(Debug, Clone, Serialize)]
pub struct SinkDataset {
    pub id: String,
    pub uri: String,
    pub last_run_id: String,
}

/// The whole report.
#[derive(Debug, Clone, Serialize)]
pub struct ImpactReport {
    pub pipeline: String,
    pub row: String,
    /// `None` when the row has never recorded a run (no lineage edge).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataset: Option<SinkDataset>,
    pub planned_from: PlannedFrom,
    pub delta: SchemaDelta,
    /// Overall severity — the maximum over the affected items.
    pub severity: Severity,
    /// Downstream datasets (depth 0 = the row's own sink), nearest first.
    pub affected: Vec<AffectedDataset>,
    /// Every owner of an affected dataset, deduplicated.
    pub owners: Vec<String>,
    pub notes: Vec<String>,
}

impl ImpactReport {
    pub fn is_breaking(&self) -> bool {
        self.severity == Severity::Breaking
    }
}

/// The inputs for one analysis.
pub struct ImpactInputs<'a> {
    pub pipeline: &'a str,
    pub node: &'a ExpandedNode,
    /// The schema the row would now write (`infer_schema` shape) — from a
    /// plan sample, when there is one.
    pub planned_schema: Option<&'a Value>,
    pub depth: u32,
}

/// Run the analysis against `store`.
pub async fn analyze(store: &dyn RunHistory, inputs: ImpactInputs<'_>) -> CliResult<ImpactReport> {
    let read = |e: crate::serve::history::HistoryError| {
        CliError::Config(format!("catalog read failed: {e}"))
    };
    let depth = inputs.depth.clamp(1, MAX_DEPTH);
    let node = inputs.node;
    let mut notes = Vec::new();

    // 1. The row's sink dataset: the edge this (pipeline, row) last recorded,
    // found among the per-writer entries of the edges.
    let Located {
        edges,
        skipped,
        own,
    } = locate_own_edge(store, inputs.pipeline, &node.id, depth)
        .await
        .map_err(read)?;
    if skipped > 0 {
        notes.push(format!(
            "{skipped} lineage edge(s) around this dataset could not be read and are left out of \
             the walk, so datasets downstream of them may be missing; the severity is at least \
             unknown"
        ));
    }
    let Some(own) = own else {
        notes.push(format!(
            "row '{}' of pipeline '{}' has no recorded run in the catalog — no lineage to walk; \
             run it once (with a `catalog:` block) and plan again",
            node.id, inputs.pipeline
        ));
        return Ok(ImpactReport {
            pipeline: inputs.pipeline.to_string(),
            row: node.id.clone(),
            dataset: None,
            planned_from: match inputs.planned_schema {
                Some(_) => PlannedFrom::Sample,
                None => PlannedFrom::Unknown,
            },
            delta: SchemaDelta::default(),
            severity: if skipped > 0 {
                Severity::Unknown
            } else {
                Severity::None
            },
            affected: Vec::new(),
            owners: Vec::new(),
            notes,
        });
    };
    let own_evicted = own.evicted;
    if own_evicted {
        notes.push(
            "this edge keeps facets only for the most recent writers; this row's facet was \
             evicted, so its effect is reported as unknown"
                .to_string(),
        );
    }
    let own_edge = own.edge;
    let sink = store
        .catalog_get_dataset(&own_edge.dst_id)
        .await
        .map_err(read)?
        .map(|d| d.dataset);
    let source = store
        .catalog_get_dataset(&own_edge.src_id)
        .await
        .map_err(read)?
        .map(|d| d.dataset);

    // 2. Current vs planned schema.
    let current = sink.as_ref().and_then(|d| d.current_schema.clone());
    let ops = crate::lineage_glue::column_ops(&node.transforms, masking_present(node));
    let (planned, planned_from) = match inputs.planned_schema {
        Some(s) => (Some(s.clone()), PlannedFrom::Sample),
        None => match source.as_ref().and_then(|d| d.current_schema.as_ref()) {
            Some(src_schema) => match push_schema(src_schema, &ops) {
                Some(p) => (Some(p), PlannedFrom::Lineage),
                None => {
                    notes.push(
                        "the row's transform chain is opaque (flatten / explode / keys_case / \
                         sql / wasm / custom): pass `--sample` to plan the output schema"
                            .to_string(),
                    );
                    (None, PlannedFrom::Unknown)
                }
            },
            None => {
                notes.push(
                    "the catalog has no schema for the row's source dataset: pass `--sample` \
                     to plan the output schema"
                        .to_string(),
                );
                (None, PlannedFrom::Unknown)
            }
        },
    };
    if current.is_none() {
        notes.push(
            "the catalog has no observed schema for the row's sink dataset yet — the delta \
             cannot be computed"
                .to_string(),
        );
    }
    let delta = match (&current, &planned) {
        (Some(cur), Some(plan)) if planned_from == PlannedFrom::Sample => {
            let (delta, unobserved) = sample_delta(cur, plan, &ops);
            if !unobserved.is_empty() {
                notes.push(format!(
                    "the sample has no value for {} — not counted as removed (the transform \
                     chain does not drop them); use a larger sample to check",
                    unobserved.join(", ")
                ));
            }
            delta
        }
        (Some(cur), Some(plan)) => schema_delta(cur, plan, &ops),
        _ => SchemaDelta::default(),
    };
    let unknown_delta = planned.is_none() || current.is_none() || own_evicted;

    // 3. Downstream walk.
    let datasets = load_datasets(store, &edges, &own_edge.dst_id).await?;
    let (mut affected, truncated) = walk(
        &own_edge,
        &edges,
        &datasets,
        &delta,
        unknown_delta,
        depth,
        visit_cap(&edges, depth),
    );
    if truncated {
        notes.push(
            "the downstream walk was truncated at its visit cap; the datasets left unvisited \
             are reported as unknown"
                .to_string(),
        );
    }

    // 4. Contract escalation, per contributing writer of each affected
    // dataset: every writer's own last config snapshot is checked against the
    // columns that writer carries.
    let mut snapshots: HashMap<String, Option<crate::serve::history::catalog::ConfigSnapshot>> =
        HashMap::new();
    for a in affected.iter_mut() {
        if a.depth == 0 {
            // The changed row's own contract is what `plan` already checks.
            continue;
        }
        let mut first_hit: Option<ContractHit> = None;
        let mut escalate = false;
        for w in a.writers.iter_mut() {
            if w.pipeline.is_empty() {
                continue;
            }
            let snap = match snapshots.get(&w.pipeline) {
                Some(s) => s.clone(),
                None => {
                    let s = store
                        .catalog_last_config_snapshot(&w.pipeline)
                        .await
                        .map_err(read)?;
                    snapshots.insert(w.pipeline.clone(), s.clone());
                    s
                }
            };
            let Some(contract) = snap
                .as_ref()
                .and_then(|s| s.rows.get(&w.row))
                .and_then(|r| r.contract.as_ref())
            else {
                continue;
            };
            let declared: Vec<String> = contract
                .get("fields")
                .and_then(Value::as_array)
                .map(|f| {
                    f.iter()
                        .filter_map(|x| x.get("name").and_then(Value::as_str))
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default();
            let version = contract
                .get("version")
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_string();
            let hit: Vec<String> = if w.opaque || a.opaque {
                // Every declared field may be affected; the contract is named
                // so a reviewer knows a promise sits on this path.
                declared.clone()
            } else {
                w.columns
                    .iter()
                    .filter(|c| c.change.severity() == Severity::Breaking)
                    .map(|c| c.column.clone())
                    .filter(|c| declared.contains(c))
                    .collect()
            };
            if hit.is_empty() {
                continue;
            }
            if !w.opaque && !a.opaque {
                escalate = true;
            }
            let h = ContractHit {
                pipeline: w.pipeline.clone(),
                row: w.row.clone(),
                version,
                fields: hit,
            };
            if first_hit.is_none() {
                first_hit = Some(h.clone());
            }
            w.contract = Some(h);
        }
        if escalate {
            a.severity = Severity::Breaking;
        }
        a.contract = first_hit;
    }

    let mut severity = affected
        .iter()
        .map(|a| a.severity)
        .max()
        .unwrap_or(Severity::None);
    if skipped > 0 {
        severity = severity.max(Severity::Unknown);
    }
    let mut owners: Vec<String> = affected
        .iter()
        .flat_map(|a| a.owners.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    owners.sort();
    Ok(ImpactReport {
        pipeline: inputs.pipeline.to_string(),
        row: node.id.clone(),
        dataset: sink.as_ref().map(|d| SinkDataset {
            id: d.id.clone(),
            uri: d.uri.clone(),
            last_run_id: d.last_run_id.clone(),
        }),
        planned_from,
        delta,
        severity,
        affected,
        owners,
        notes,
    })
}

#[cfg(feature = "masking")]
fn masking_present(node: &ExpandedNode) -> bool {
    node.masking.is_some()
}
#[cfg(not(feature = "masking"))]
fn masking_present(_node: &ExpandedNode) -> bool {
    false
}

/// Load every dataset reachable downstream of `root` (plus `root`) in one map.
async fn load_datasets(
    store: &dyn RunHistory,
    edges: &[CatalogLineageEdge],
    root: &str,
) -> CliResult<HashMap<String, CatalogDataset>> {
    // One adjacency map instead of a scan of the whole edge list per visited
    // node (CLI-CMD-L3).
    let mut adjacency: HashMap<&str, Vec<&str>> = HashMap::new();
    for e in edges {
        adjacency
            .entry(e.src_id.as_str())
            .or_default()
            .push(e.dst_id.as_str());
    }
    let mut wanted: BTreeSet<String> = BTreeSet::from([root.to_string()]);
    let mut frontier = vec![root.to_string()];
    while let Some(id) = frontier.pop() {
        for dst in adjacency.get(id.as_str()).into_iter().flatten() {
            if wanted.insert((*dst).to_string()) {
                frontier.push((*dst).to_string());
            }
        }
    }
    // Bounded concurrency: a long chain no longer costs one sequential round
    // trip per dataset, and a large catalog cannot open an unbounded number.
    use futures::StreamExt;
    let fetched: Vec<CliResult<Option<(String, CatalogDataset)>>> =
        futures::stream::iter(wanted.into_iter().map(|id| async move {
            store
                .catalog_get_dataset(&id)
                .await
                .map(|d| d.map(|d| (id, d.dataset)))
                .map_err(|e| CliError::Config(format!("catalog read failed: {e}")))
        }))
        .buffer_unordered(LOAD_CONCURRENCY)
        .collect()
        .await;
    let mut out = HashMap::new();
    for r in fetched {
        if let Some((id, d)) = r? {
            out.insert(id, d);
        }
    }
    Ok(out)
}

/// How many dataset reads [`load_datasets`] keeps in flight.
const LOAD_CONCURRENCY: usize = 8;

/// Whether every type in `planned` is one `current` already allows (e.g.
/// `integer` against `integer|null`): a sample without nulls, not a change.
fn narrows(planned: &str, current: &str) -> bool {
    let cur: Vec<&str> = current.split('|').collect();
    planned.split('|').all(|t| cur.contains(&t))
}

/// [`schema_delta`] for a planned schema inferred from a sample: a current
/// column the sample has no value for is only `removed` when the row's ops
/// provably drop it; otherwise it is returned as unobserved.
pub fn sample_delta(
    current: &Value,
    planned: &Value,
    ops: &[ColumnOp],
) -> (SchemaDelta, Vec<String>) {
    let mut delta = schema_delta(current, planned, ops);
    let dropped = |col: &str| {
        ops.iter().any(|op| match op {
            ColumnOp::Drop(cols) => cols.iter().any(|c| c == col),
            ColumnOp::Select(cols) => !cols.iter().any(|c| c == col),
            ColumnOp::Rename(pairs) => pairs.iter().any(|(from, _)| from == col),
            _ => false,
        })
    };
    let (removed, unobserved): (Vec<String>, Vec<String>) =
        delta.removed.drain(..).partition(|c| dropped(c));
    delta.removed = removed;
    (delta, unobserved)
}

/// Column names + type strings of an `infer_schema`-shaped object.
fn columns_of(schema: &Value) -> BTreeMap<String, String> {
    schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|p| p.iter().map(|(k, v)| (k.clone(), type_string(v))).collect())
        .unwrap_or_default()
}

/// A stable rendering of a property's type (`"string"`, `"integer|null"`, …).
fn type_string(prop: &Value) -> String {
    match prop.get("type") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => {
            let mut parts: Vec<String> = items
                .iter()
                .filter_map(Value::as_str)
                .map(String::from)
                .collect();
            parts.sort();
            parts.join("|")
        }
        _ => "unknown".to_string(),
    }
}

/// Push a source schema through the row's column ops: the planned output
/// columns, each typed like its single origin (or `unknown` for a literal /
/// multi-origin column). `None` when the chain is opaque.
pub fn push_schema(source: &Value, ops: &[ColumnOp]) -> Option<Value> {
    let cols = columns_of(source);
    let inputs: Vec<String> = cols.keys().cloned().collect();
    let lineage = faucet_lineage::derive_column_lineage(&inputs, ops)?;
    let mut props = serde_json::Map::new();
    for (out, ins) in &lineage.edges {
        let ty = match ins.as_slice() {
            [one] => cols.get(one).cloned().unwrap_or_else(|| "unknown".into()),
            _ => "unknown".to_string(),
        };
        props.insert(out.clone(), serde_json::json!({ "type": ty }));
    }
    Some(serde_json::json!({ "type": "object", "properties": props }))
}

/// The delta between the current and planned schema, with renames recovered
/// from the row's own `Rename` ops (a rename would otherwise read as a drop
/// plus an add).
pub fn schema_delta(current: &Value, planned: &Value, ops: &[ColumnOp]) -> SchemaDelta {
    let cur = columns_of(current);
    let plan = columns_of(planned);
    let mut added: Vec<String> = plan
        .keys()
        .filter(|k| !cur.contains_key(*k))
        .cloned()
        .collect();
    let mut removed: Vec<String> = cur
        .keys()
        .filter(|k| !plan.contains_key(*k))
        .cloned()
        .collect();
    let mut retyped = Vec::new();
    for (name, cur_ty) in &cur {
        if let Some(plan_ty) = plan.get(name)
            && plan_ty != cur_ty
            && plan_ty != "unknown"
            && !narrows(plan_ty, cur_ty)
        {
            retyped.push(RetypedColumn {
                column: name.clone(),
                from: cur_ty.clone(),
                to: plan_ty.clone(),
            });
        }
    }
    let mut renamed = Vec::new();
    for op in ops {
        if let ColumnOp::Rename(pairs) = op {
            for (from, to) in pairs {
                if removed.contains(from) && added.contains(to) {
                    removed.retain(|c| c != from);
                    added.retain(|c| c != to);
                    renamed.push(RenamedColumn {
                        from: from.clone(),
                        to: to.clone(),
                    });
                }
            }
        }
    }
    added.sort();
    removed.sort();
    SchemaDelta {
        added,
        removed,
        retyped,
        renamed,
    }
}

/// A recorded column-lineage facet as `out → ins`.
fn facet_fields(facet: &Value) -> Option<BTreeMap<String, Vec<String>>> {
    let fields = facet.get("fields")?.as_object()?;
    Some(
        fields
            .iter()
            .map(|(out, ins)| {
                (
                    out.clone(),
                    ins.as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .map(String::from)
                                .collect()
                        })
                        .unwrap_or_default(),
                )
            })
            .collect(),
    )
}

/// The affected consumers of a dataset given its affected column set.
fn affected_consumers(
    consumers: &[CatalogConsumer],
    columns: &[AffectedColumn],
    opaque: bool,
) -> Vec<AffectedConsumer> {
    consumers
        .iter()
        .filter_map(|c| {
            let hits: Vec<&AffectedColumn> = if c.columns.is_empty() {
                columns.iter().collect()
            } else {
                columns
                    .iter()
                    .filter(|a| c.columns.contains(&a.column))
                    .collect()
            };
            let severity = if opaque {
                Severity::Unknown
            } else {
                hits.iter()
                    .map(|a| a.change.severity())
                    .max()
                    .unwrap_or(Severity::None)
            };
            if severity == Severity::None {
                return None;
            }
            Some(AffectedConsumer {
                name: c.name.clone(),
                kind: c.kind.clone(),
                contact: c.contact.clone(),
                severity,
                columns: hits.iter().map(|a| a.column.clone()).collect(),
            })
        })
        .collect()
}

/// One writer's view of an edge: what a single `(pipeline, row)` contributes
/// between two datasets.
struct WriterEdge<'a> {
    src: &'a str,
    dst: &'a str,
    dst_uri: &'a str,
    pipeline: String,
    row: String,
    /// The writer's column-lineage facet; `None` makes its effect opaque.
    facet: Option<&'a Value>,
}

/// Per-writer virtual edges (R231 / R319). A writer whose entry was evicted
/// from its edge appears opaque; an edge that overflowed its eviction list
/// adds an anonymous opaque writer, since any writer may be missing.
fn writer_edges(edges: &[CatalogLineageEdge]) -> Vec<WriterEdge<'_>> {
    let mut out = Vec::new();
    for e in edges {
        let present = e.per_writer();
        for w in &present {
            out.push(WriterEdge {
                src: &e.src_id,
                dst: &e.dst_id,
                dst_uri: &e.dst_uri,
                pipeline: w.pipeline.clone(),
                row: w.row.clone(),
                facet: facet_of(e, &w.pipeline, &w.row),
            });
        }
        for ev in &e.evicted_writers {
            if present
                .iter()
                .any(|w| w.pipeline == ev.pipeline && w.row == ev.row)
            {
                continue;
            }
            out.push(WriterEdge {
                src: &e.src_id,
                dst: &e.dst_id,
                dst_uri: &e.dst_uri,
                pipeline: ev.pipeline.clone(),
                row: ev.row.clone(),
                facet: None,
            });
        }
        if e.evicted_overflow {
            out.push(WriterEdge {
                src: &e.src_id,
                dst: &e.dst_id,
                dst_uri: &e.dst_uri,
                pipeline: String::new(),
                row: String::new(),
                facet: None,
            });
        }
    }
    out
}

/// The facet of `(pipeline, row)` on `e`, borrowed from the edge.
fn facet_of<'a>(e: &'a CatalogLineageEdge, pipeline: &str, row: &str) -> Option<&'a Value> {
    if e.writers.is_empty() {
        return e.column_lineage.as_ref();
    }
    e.writers
        .iter()
        .find(|w| w.pipeline == pipeline && w.row == row)
        .and_then(|w| w.column_lineage.as_ref())
}

/// What the located own edge says.
struct OwnEdge {
    /// A virtual edge carrying the row's own writer fields.
    edge: CatalogLineageEdge,
    /// The row's entry was evicted from the edge: its effect is unknown.
    evicted: bool,
}

/// Where the row's own edge was found and the slice to walk from its sink.
struct Located {
    /// The edges around the row's own sink, `depth` hops each way.
    edges: Vec<CatalogLineageEdge>,
    /// Edges of that slice that could not be read (counted, never silently
    /// dropped: a missing edge may hide a downstream dataset).
    skipped: usize,
    own: Option<OwnEdge>,
}

/// Find `(pipeline, row)`'s edge and the edges to walk from it. The sink
/// dataset is looked up through the datasets the pipeline last wrote and only
/// the edges around it are read (a frontier read, memory bounded by the walked
/// slice); a row whose sink cannot be found that way falls back to one bounded
/// scan of every edge. The slice that is walked is always re-read rooted at the
/// row's own sink: the candidate that located the edge may be another sink of
/// the pipeline, whose slice stops short of the row's downstream chain (R-ops
/// M2). An evicted writer is attributed only to an edge into a dataset this
/// pipeline wrote (M4).
async fn locate_own_edge(
    store: &dyn RunHistory,
    pipeline: &str,
    row: &str,
    depth: u32,
) -> Result<Located, crate::serve::history::HistoryError> {
    use crate::serve::history::catalog::CatalogListFilter;
    let sinks: Vec<String> = store
        .catalog_list_datasets(&CatalogListFilter {
            limit: 1000,
            ..Default::default()
        })
        .await?
        .datasets
        .into_iter()
        .filter(|d| d.pipeline == pipeline && d.roles.iter().any(|r| r == "sink"))
        .map(|d| d.id)
        .collect();
    let known: HashSet<String> = sinks.iter().cloned().collect();
    // A present writer entry anywhere wins over eviction evidence: a row that
    // was evicted from an old sink's edge and now writes another sink is that
    // other sink's writer. So every candidate is checked for a present entry
    // before any eviction evidence is taken.
    let mut evicted: Option<OwnEdge> = None;
    for id in sinks.iter().take(20) {
        let report = store.catalog_lineage_full(Some(id), depth).await?;
        if let Some(own) = present_edge(&report.edges, pipeline, row) {
            return rooted(store, id, report, own, depth).await;
        }
        if evicted.is_none() {
            evicted = evicted_edge(&report.edges, pipeline, row, Some(&known));
        }
    }
    let report = store.catalog_lineage_full(None, depth).await?;
    if let Some(own) = present_edge(&report.edges, pipeline, row) {
        let id = own.edge.dst_id.clone();
        return rooted(store, &id, report, own, depth).await;
    }
    if let Some(own) = evicted.or_else(|| evicted_edge(&report.edges, pipeline, row, Some(&known)))
    {
        let id = own.edge.dst_id.clone();
        return rooted(store, &id, report, own, depth).await;
    }
    Ok(Located {
        edges: report.edges,
        skipped: report.skipped,
        own: None,
    })
}

/// The walk for `own`, re-read rooted at its sink unless `report` already is.
async fn rooted(
    store: &dyn RunHistory,
    read_at: &str,
    report: crate::serve::history::catalog::LineageReport,
    own: OwnEdge,
    depth: u32,
) -> Result<Located, crate::serve::history::HistoryError> {
    let report = if own.edge.dst_id == read_at {
        report
    } else {
        store
            .catalog_lineage_full(Some(&own.edge.dst_id), depth)
            .await?
    };
    Ok(Located {
        edges: report.edges,
        skipped: report.skipped,
        own: Some(own),
    })
}

/// The row's own edge among `edges`: its writer entry, else (when its entry may
/// have been evicted) an opaque virtual edge.
#[cfg(test)]
fn own_edge_in(edges: &[CatalogLineageEdge], pipeline: &str, row: &str) -> Option<OwnEdge> {
    own_edge_in_known(edges, pipeline, row, None)
}

/// [`own_edge_in`] limited, for the eviction fallback, to edges into
/// `known_sinks` (the datasets the pipeline is recorded as having written);
/// `None` = no limit.
#[cfg(test)]
fn own_edge_in_known(
    edges: &[CatalogLineageEdge],
    pipeline: &str,
    row: &str,
    known_sinks: Option<&HashSet<String>>,
) -> Option<OwnEdge> {
    present_edge(edges, pipeline, row).or_else(|| evicted_edge(edges, pipeline, row, known_sinks))
}

/// The row's own writer entry among `edges`, as a virtual edge.
fn present_edge(edges: &[CatalogLineageEdge], pipeline: &str, row: &str) -> Option<OwnEdge> {
    let virtual_edge = |e: &CatalogLineageEdge, w: &crate::serve::history::catalog::EdgeWriter| {
        let mut edge = e.clone();
        edge.pipeline = w.pipeline.clone();
        edge.row = w.row.clone();
        edge.last_run_id = w.last_run_id.clone();
        edge.last_seen = w.last_seen;
        edge.last_records = w.last_records;
        edge.column_lineage = w.column_lineage.clone();
        edge
    };
    for e in edges {
        if let Some(w) = e
            .per_writer()
            .into_iter()
            .find(|w| w.pipeline == pipeline && w.row == row)
        {
            return Some(OwnEdge {
                edge: virtual_edge(e, &w),
                evicted: false,
            });
        }
    }
    None
}

/// An edge the row may have been evicted from: one naming it among its evicted
/// writers, or (when names overflowed) one into a sink in `known_sinks`.
fn evicted_edge(
    edges: &[CatalogLineageEdge],
    pipeline: &str,
    row: &str,
    known_sinks: Option<&HashSet<String>>,
) -> Option<OwnEdge> {
    edges
        .iter()
        .find(|e| {
            // An edge that names this row among its evicted writers is direct
            // evidence it wrote there. Only the overflow case, where the names
            // were not kept, is limited to datasets the pipeline is recorded
            // as having written (M4): the dataset's own `pipeline` is its last
            // writer, which an eviction makes another pipeline.
            let named = e
                .evicted_writers
                .iter()
                .any(|w| w.pipeline == pipeline && w.row == row);
            named
                || (e.may_have_evicted(pipeline, row)
                    && known_sinks.is_none_or(|k| k.contains(&e.dst_id)))
        })
        .map(|e| OwnEdge {
            edge: CatalogLineageEdge {
                pipeline: pipeline.to_string(),
                row: row.to_string(),
                column_lineage: None,
                ..e.clone()
            },
            evicted: true,
        })
}

/// One writer's contribution to a downstream dataset.
struct Contribution {
    pipeline: String,
    row: String,
    columns: Vec<AffectedColumn>,
    opaque: bool,
}

/// What a dataset has accumulated so far during the walk.
struct Reached {
    depth: u32,
    uri: String,
    columns: Vec<AffectedColumn>,
    opaque: bool,
    writers: Vec<Contribution>,
}

/// The most dataset visits a walk makes: every edge once per hop plus the
/// datasets, capped so a cyclic or enormous graph cannot run away.
fn visit_cap(edges: &[CatalogLineageEdge], depth: u32) -> usize {
    (edges.len().saturating_mul(depth as usize) + edges.len() + 1).min(100_000)
}

/// [`walk`] without the truncation flag.
#[cfg(test)]
fn walk_downstream(
    own_edge: &CatalogLineageEdge,
    edges: &[CatalogLineageEdge],
    datasets: &HashMap<String, CatalogDataset>,
    delta: &SchemaDelta,
    unknown_delta: bool,
    depth: u32,
) -> Vec<AffectedDataset> {
    walk(
        own_edge,
        edges,
        datasets,
        delta,
        unknown_delta,
        depth,
        visit_cap(edges, depth),
    )
    .0
}

/// Walk downstream from the changed row's sink, carrying the affected column
/// set across each writer's column lineage. A dataset keeps what every path
/// has delivered so far and is visited again whenever a later path adds a
/// column, a read, or opacity it did not have, so a longer path is never
/// ignored (R318); its depth is the shortest path. The root is never revisited
/// (a cycle cannot add columns to the changed row's own dataset). The result
/// says whether the visit cap cut the walk short.
fn walk(
    own_edge: &CatalogLineageEdge,
    edges: &[CatalogLineageEdge],
    datasets: &HashMap<String, CatalogDataset>,
    delta: &SchemaDelta,
    unknown_delta: bool,
    depth: u32,
    cap: usize,
) -> (Vec<AffectedDataset>, bool) {
    // Depth 0: the sink itself.
    let root_changes = delta.changes();
    let root_columns: Vec<AffectedColumn> = root_changes
        .iter()
        .map(|(col, change)| AffectedColumn {
            column: col.clone(),
            change: change.clone(),
            reads: vec![col.clone()],
        })
        .collect();
    let root_ds = datasets.get(&own_edge.dst_id);
    let root_severity = if unknown_delta {
        Severity::Unknown
    } else {
        root_columns
            .iter()
            .map(|c| c.change.severity())
            .max()
            .unwrap_or(Severity::None)
    };
    let mut out = vec![AffectedDataset {
        id: own_edge.dst_id.clone(),
        uri: own_edge.dst_uri.clone(),
        pipeline: own_edge.pipeline.clone(),
        row: own_edge.row.clone(),
        depth: 0,
        severity: root_severity,
        opaque: unknown_delta,
        columns: root_columns.clone(),
        contract: None,
        owners: root_ds.map(|d| d.owners.clone()).unwrap_or_default(),
        consumers: root_ds
            .map(|d| affected_consumers(&d.consumers, &root_columns, unknown_delta))
            .unwrap_or_default(),
        writers: Vec::new(),
    }];

    let root = own_edge.dst_id.as_str();
    let vedges = writer_edges(edges);
    let mut reached: BTreeMap<String, Reached> = BTreeMap::new();
    let mut queue: std::collections::VecDeque<String> = std::collections::VecDeque::new();
    let mut queued: HashSet<String> = HashSet::new();
    queue.push_back(root.to_string());
    queued.insert(root.to_string());
    let mut visits = 0usize;
    let mut truncated = false;
    while let Some(id) = queue.pop_front() {
        queued.remove(&id);
        visits += 1;
        if visits > cap {
            truncated = true;
            // This dataset was reached but never expanded: unknown from here on.
            if let Some(r) = reached.get_mut(&id) {
                r.opaque = true;
            }
            break;
        }
        let (cols, opaque_so_far, here) = if id == root {
            (root_columns.clone(), unknown_delta, 0)
        } else {
            match reached.get(&id) {
                Some(r) => (r.columns.clone(), r.opaque, r.depth),
                None => continue,
            }
        };
        if here >= depth {
            continue;
        }
        for e in vedges.iter().filter(|e| e.src == id) {
            // A cycle back to the changed row's own dataset adds nothing to it.
            if e.dst == root {
                continue;
            }
            let (acols, opaque) = edge_effect(e.facet, &cols, opaque_so_far);
            if acols.is_empty() && !opaque {
                // Nothing this writer reads changes.
                continue;
            }
            let entry = reached.entry(e.dst.to_string()).or_insert_with(|| Reached {
                depth: here + 1,
                uri: e.dst_uri.to_string(),
                columns: Vec::new(),
                opaque: false,
                writers: Vec::new(),
            });
            let mut changed = false;
            if here + 1 < entry.depth {
                entry.depth = here + 1;
                changed = true;
            }
            changed |= merge_columns(&mut entry.columns, acols.clone());
            if opaque && !entry.opaque {
                entry.opaque = true;
                changed = true;
            }
            match entry
                .writers
                .iter_mut()
                .find(|w| w.pipeline == e.pipeline && w.row == e.row)
            {
                Some(w) => {
                    changed |= merge_columns(&mut w.columns, acols);
                    if opaque && !w.opaque {
                        w.opaque = true;
                        changed = true;
                    }
                }
                None => {
                    entry.writers.push(Contribution {
                        pipeline: e.pipeline.clone(),
                        row: e.row.clone(),
                        columns: acols,
                        opaque,
                    });
                    changed = true;
                }
            }
            if changed && queued.insert(e.dst.to_string()) {
                queue.push_back(e.dst.to_string());
            }
        }
    }
    if truncated {
        // Whatever was still waiting is reported unknown, never silently
        // complete.
        for id in &queue {
            if let Some(r) = reached.get_mut(id) {
                r.opaque = true;
            }
        }
    }
    let mut downstream: Vec<AffectedDataset> = reached
        .into_iter()
        .map(|(dst, mut r)| {
            r.writers
                .sort_by(|a, b| (&a.pipeline, &a.row).cmp(&(&b.pipeline, &b.row)));
            let severity = if r.opaque {
                Severity::Unknown
            } else {
                r.columns
                    .iter()
                    .map(|c| c.change.severity())
                    .max()
                    .unwrap_or(Severity::None)
            };
            let ds = datasets.get(&dst);
            let (pipeline, row) = r
                .writers
                .first()
                .map(|w| (w.pipeline.clone(), w.row.clone()))
                .unwrap_or_default();
            AffectedDataset {
                id: dst,
                uri: r.uri,
                pipeline,
                row,
                depth: r.depth,
                severity,
                opaque: r.opaque,
                columns: r.columns.clone(),
                contract: None,
                owners: ds.map(|d| d.owners.clone()).unwrap_or_default(),
                consumers: ds
                    .map(|d| affected_consumers(&d.consumers, &r.columns, r.opaque))
                    .unwrap_or_default(),
                writers: r
                    .writers
                    .into_iter()
                    .map(|w| AffectedWriter {
                        pipeline: w.pipeline,
                        row: w.row,
                        columns: w.columns,
                        opaque: w.opaque,
                        contract: None,
                    })
                    .collect(),
            }
        })
        .filter(|a| a.severity != Severity::None)
        .collect();
    downstream.sort_by(|a, b| (a.depth, &a.id).cmp(&(b.depth, &b.id)));
    out.extend(downstream);
    (out, truncated)
}

/// What one writer's edge carries downstream: the destination columns that
/// read a changed (non-additive) upstream column, or opaque when the writer has
/// no column lineage.
fn edge_effect(
    facet: Option<&Value>,
    cols: &[AffectedColumn],
    opaque_so_far: bool,
) -> (Vec<AffectedColumn>, bool) {
    match facet.and_then(facet_fields) {
        Some(fields) if !opaque_so_far => {
            let mut acc: Vec<AffectedColumn> = Vec::new();
            for (out_col, ins) in &fields {
                // A column added upstream is not read by anything recorded
                // yet, so only non-additive changes flow.
                let breaking: Vec<&AffectedColumn> = cols
                    .iter()
                    .filter(|c| ins.contains(&c.column) && c.change != ColumnChange::Added)
                    .collect();
                if let Some(worst) = breaking.first() {
                    acc.push(AffectedColumn {
                        column: out_col.clone(),
                        change: worst.change.clone(),
                        reads: breaking.iter().map(|c| c.column.clone()).collect(),
                    });
                }
            }
            (acc, false)
        }
        _ => (Vec::new(), true),
    }
}

/// Fold `more` into `into`: one entry per column, the worse change, the
/// union of what it reads. Returns whether `into` changed.
fn merge_columns(into: &mut Vec<AffectedColumn>, more: Vec<AffectedColumn>) -> bool {
    let mut changed = false;
    for c in more {
        match into.iter_mut().find(|x| x.column == c.column) {
            Some(x) => {
                if c.change.severity() > x.change.severity() {
                    x.change = c.change.clone();
                    changed = true;
                }
                for r in c.reads {
                    if !x.reads.contains(&r) {
                        x.reads.push(r);
                        changed = true;
                    }
                }
            }
            None => {
                into.push(c);
                changed = true;
            }
        }
    }
    changed
}

/// Human rendering for `faucet plan --impact`.
pub fn render_human(r: &ImpactReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "  impact: {} ({} affected dataset(s), planned schema from {})\n",
        r.severity.as_str(),
        r.affected.len(),
        match r.planned_from {
            PlannedFrom::Sample => "the sample",
            PlannedFrom::Lineage => "the catalog's source schema",
            PlannedFrom::Unknown => "nothing — unknown",
        }
    ));
    if let Some(d) = &r.dataset {
        out.push_str(&format!(
            "    sink dataset: {} (last run {})\n",
            d.uri, d.last_run_id
        ));
    }
    let d = &r.delta;
    if d.is_empty() {
        out.push_str("    schema delta: none\n");
    } else {
        out.push_str("    schema delta:");
        if !d.added.is_empty() {
            out.push_str(&format!(" +{}", d.added.join(" +")));
        }
        if !d.removed.is_empty() {
            out.push_str(&format!(" -{}", d.removed.join(" -")));
        }
        for t in &d.retyped {
            out.push_str(&format!(" ~{}:{}→{}", t.column, t.from, t.to));
        }
        for n in &d.renamed {
            out.push_str(&format!(" {}→{}", n.from, n.to));
        }
        out.push('\n');
    }
    for a in &r.affected {
        out.push_str(&format!(
            "    [{}] depth {} {} (written by {} / {}){}\n",
            a.severity.as_str(),
            a.depth,
            a.uri,
            a.pipeline,
            a.row,
            if a.opaque {
                " — opaque path, column lineage unknown"
            } else {
                ""
            }
        ));
        for c in &a.columns {
            let what = match &c.change {
                ColumnChange::Added => "added".to_string(),
                ColumnChange::Removed => "removed".to_string(),
                ColumnChange::Retyped { from, to } => format!("retyped {from}→{to}"),
                ColumnChange::Renamed { to } => format!("renamed to {to}"),
            };
            if a.depth == 0 {
                out.push_str(&format!("      {}: {what}\n", c.column));
            } else {
                out.push_str(&format!(
                    "      {} reads {} ({what})\n",
                    c.column,
                    c.reads.join(", ")
                ));
            }
        }
        if a.writers.len() > 1 {
            for w in &a.writers {
                out.push_str(&format!(
                    "      via {} / {}{}\n",
                    w.pipeline,
                    w.row,
                    if w.opaque { " (opaque)" } else { "" }
                ));
            }
        }
        for c in a
            .writers
            .iter()
            .filter_map(|w| w.contract.as_ref())
            .chain(a.contract.as_ref().filter(|_| a.writers.is_empty()))
        {
            out.push_str(&format!(
                "      contract v{} of {} / {} declares: {}\n",
                c.version,
                c.pipeline,
                c.row,
                c.fields.join(", ")
            ));
        }
        if !a.owners.is_empty() {
            out.push_str(&format!("      owners: {}\n", a.owners.join(", ")));
        }
        for c in &a.consumers {
            out.push_str(&format!(
                "      consumer {} [{}]{}{}\n",
                c.name,
                c.severity.as_str(),
                c.kind
                    .as_deref()
                    .map(|k| format!(" ({k})"))
                    .unwrap_or_default(),
                c.contact
                    .as_deref()
                    .map(|k| format!(" → {k}"))
                    .unwrap_or_default(),
            ));
        }
    }
    if !r.owners.is_empty() {
        out.push_str(&format!("    owners to notify: {}\n", r.owners.join(", ")));
    }
    for n in &r.notes {
        out.push_str(&format!("    note: {n}\n"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::history::catalog::{
        CatalogAnnotation, CatalogUpdate, ConfigSnapshot, DatasetObservation, DatasetRole,
        RowSnapshot, dataset_id,
    };
    use crate::serve::history::memory::MemoryHistory;
    use chrono::Utc;
    use serde_json::json;

    fn schema(cols: &[(&str, &str)]) -> Value {
        let props: serde_json::Map<String, Value> = cols
            .iter()
            .map(|(n, t)| (n.to_string(), json!({ "type": t })))
            .collect();
        json!({ "type": "object", "properties": props })
    }

    fn update(
        pipeline: &str,
        row: &str,
        src: &str,
        src_schema: Value,
        dst: &str,
        dst_schema: Value,
        lineage: Option<Value>,
    ) -> CatalogUpdate {
        CatalogUpdate {
            run_id: format!("run-{pipeline}"),
            pipeline: pipeline.into(),
            row: row.into(),
            recorded_at: Utc::now(),
            sources: vec![DatasetObservation {
                uri: src.into(),
                kind: "csv".into(),
                role: DatasetRole::Source,
                schema: Some(src_schema),
                records: 10,
            }],
            sink: DatasetObservation {
                uri: dst.into(),
                kind: "jsonl".into(),
                role: DatasetRole::Sink,
                schema: Some(dst_schema),
                records: 10,
            },
            column_lineage: lineage,
        }
    }

    fn node(transforms_yaml: &str) -> ExpandedNode {
        let cfg = crate::config::PipelineConfig::from_text(
            &format!(
                "version: 1\nname: a\npipeline:\n  source: {{ type: csv, config: {{ path: ./in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: ./a.jsonl }} }}\n{transforms_yaml}"
            ),
            std::path::Path::new("a.yaml"),
        )
        .unwrap();
        crate::expand::expand(&cfg).unwrap().remove(0)
    }

    /// A → B → C chain: A writes a.jsonl; B reads a.jsonl (renames email →
    /// contact) into b.jsonl; C reads b.jsonl opaquely into c.jsonl.
    async fn seed() -> MemoryHistory {
        let store = MemoryHistory::new(std::time::Duration::from_secs(60));
        store
            .catalog_record(&update(
                "a",
                "row-0",
                "file:///in.csv",
                schema(&[
                    ("id", "integer"),
                    ("email", "string"),
                    ("amount", "integer"),
                ]),
                "file:///a.jsonl",
                schema(&[
                    ("id", "integer"),
                    ("email", "string"),
                    ("amount", "integer"),
                ]),
                Some(
                    json!({ "fields": { "id": ["id"], "email": ["email"], "amount": ["amount"] } }),
                ),
            ))
            .await
            .unwrap();
        store
            .catalog_record(&update(
                "b",
                "row-0",
                "file:///a.jsonl",
                schema(&[
                    ("id", "integer"),
                    ("email", "string"),
                    ("amount", "integer"),
                ]),
                "file:///b.jsonl",
                schema(&[("id", "integer"), ("contact", "string")]),
                Some(json!({ "fields": { "id": ["id"], "contact": ["email"] } })),
            ))
            .await
            .unwrap();
        store
            .catalog_record(&update(
                "c",
                "row-0",
                "file:///b.jsonl",
                schema(&[("id", "integer"), ("contact", "string")]),
                "file:///c.jsonl",
                schema(&[("blob", "string")]),
                None,
            ))
            .await
            .unwrap();
        store
            .catalog_annotate(
                &dataset_id("file:///b.jsonl"),
                &CatalogAnnotation {
                    owners: Some(vec!["team-b".into()]),
                    consumers: vec![
                        CatalogConsumer {
                            name: "contacts-dashboard".into(),
                            kind: Some("dashboard".into()),
                            contact: Some("#bi".into()),
                            columns: vec!["contact".into()],
                            registered_by: "test".into(),
                            registered_at: Utc::now(),
                        },
                        CatalogConsumer {
                            name: "id-export".into(),
                            kind: None,
                            contact: None,
                            columns: vec!["id".into()],
                            registered_by: "test".into(),
                            registered_at: Utc::now(),
                        },
                    ],
                    replace_consumers: false,
                },
            )
            .await
            .unwrap();
        store
    }

    /// A dataset first reached by an edge reading only unchanged columns is
    /// still reported when another path carries the changed column to it,
    /// and two edges of one hop merge their columns (#789 CLI-74).
    #[test]
    fn a_dataset_reached_first_by_an_unaffected_path_is_still_reported() {
        let edge = |src: &str, dst: &str, fields: Value| CatalogLineageEdge {
            src_id: src.into(),
            dst_id: dst.into(),
            src_uri: format!("file:///{src}"),
            dst_uri: format!("file:///{dst}"),
            pipeline: format!("{src}-{dst}"),
            row: "row-0".into(),
            first_seen: Utc::now(),
            last_seen: Utc::now(),
            last_run_id: "r".into(),
            runs: 1,
            last_records: 1,
            column_lineage: Some(json!({ "fields": fields })),
            ..Default::default()
        };
        let own = edge("s", "a", json!({ "id": ["id"], "email": ["email"] }));
        let edges = vec![
            own.clone(),
            edge("a", "t", json!({ "id": ["id"] })),
            edge("a", "m", json!({ "contact": ["email"] })),
            edge("m", "t", json!({ "contact2": ["contact"] })),
            edge("a", "u", json!({ "id": ["id"] })),
            edge("a", "u", json!({ "mail": ["email"], "id": ["id"] })),
        ];
        let delta = SchemaDelta {
            removed: vec!["email".into()],
            ..Default::default()
        };
        let out = walk_downstream(&own, &edges, &HashMap::new(), &delta, false, 5);
        let by = |id: &str| out.iter().find(|d| d.id == id);
        assert_eq!(by("m").unwrap().depth, 1);
        let t = by("t").expect("t breaks through m");
        assert_eq!((t.depth, t.severity), (2, Severity::Breaking));
        assert_eq!(t.columns[0].column, "contact2");
        let u = by("u").expect("u reads email on one of its edges");
        assert_eq!(u.columns.len(), 1);
        assert_eq!(out.iter().filter(|d| d.id == "u").count(), 1);
    }

    /// CLI-CMD-L3: a long lineage chain loads every reachable dataset (through
    /// the adjacency map and bounded concurrent reads), and no unreachable one.
    #[tokio::test]
    async fn load_datasets_reads_every_reachable_dataset_of_a_long_chain() {
        let store = MemoryHistory::new(std::time::Duration::from_secs(60));
        let cols = schema(&[("id", "integer")]);
        for i in 0..40 {
            store
                .catalog_record(&update(
                    &format!("p{i}"),
                    "row-0",
                    &format!("file:///d{i}.jsonl"),
                    cols.clone(),
                    &format!("file:///d{}.jsonl", i + 1),
                    cols.clone(),
                    None,
                ))
                .await
                .unwrap();
        }
        // An unrelated pipeline that must not be loaded.
        store
            .catalog_record(&update(
                "other",
                "row-0",
                "file:///x.jsonl",
                cols.clone(),
                "file:///y.jsonl",
                cols.clone(),
                None,
            ))
            .await
            .unwrap();
        let report = store.catalog_lineage_full(None, 100).await.unwrap();
        let edges = report.edges;
        let root = edges
            .iter()
            .find(|e| e.dst_uri == "file:///d10.jsonl")
            .unwrap()
            .dst_id
            .clone();
        let loaded = load_datasets(&store, &edges, &root).await.unwrap();
        let mut uris: Vec<String> = loaded.values().map(|d| d.uri.clone()).collect();
        uris.sort();
        // d10 .. d40 are reachable from d10.
        assert_eq!(loaded.len(), 31, "{uris:?}");
        assert!(loaded.values().all(|d| d.uri != "file:///y.jsonl"));
    }

    #[tokio::test]
    async fn dropping_a_read_column_is_breaking_downstream_and_names_owners() {
        let store = seed().await;
        let n = node("  transforms:\n    - type: drop\n      config: { fields: [email] }\n");
        let planned = schema(&[("id", "integer"), ("amount", "integer")]);
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: Some(&planned),
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert_eq!(r.severity, Severity::Breaking, "{r:?}");
        assert_eq!(r.delta.removed, vec!["email"]);
        assert_eq!(r.planned_from, PlannedFrom::Sample);
        // depth 0 = a.jsonl, depth 1 = b.jsonl (contact reads email), depth 2 = c (opaque).
        assert_eq!(r.affected.len(), 3);
        let b = &r.affected[1];
        assert_eq!(b.uri, "file:///b.jsonl");
        assert_eq!(b.severity, Severity::Breaking);
        assert_eq!(b.columns[0].column, "contact");
        assert_eq!(b.columns[0].reads, vec!["email"]);
        assert_eq!(b.owners, vec!["team-b"]);
        let names: Vec<&str> = b.consumers.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["contacts-dashboard"], "id-export reads only id");
        assert_eq!(b.consumers[0].severity, Severity::Breaking);
        let c = &r.affected[2];
        assert_eq!(c.severity, Severity::Unknown);
        assert!(c.opaque);
        assert_eq!(r.owners, vec!["team-b"]);
        let text = render_human(&r);
        assert!(
            text.contains("[breaking] depth 1 file:///b.jsonl"),
            "{text}"
        );
        assert!(text.contains("contact reads email (removed)"), "{text}");
        assert!(text.contains("owners to notify: team-b"), "{text}");
    }

    #[tokio::test]
    async fn adding_a_column_is_additive_and_does_not_reach_downstream() {
        let store = seed().await;
        let n = node("");
        let planned = schema(&[
            ("id", "integer"),
            ("email", "string"),
            ("amount", "integer"),
            ("country", "string"),
        ]);
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: Some(&planned),
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert_eq!(r.severity, Severity::Additive);
        assert_eq!(r.delta.added, vec!["country"]);
        assert_eq!(r.affected.len(), 1, "{r:?}");
        assert_eq!(r.affected[0].depth, 0);
    }

    #[tokio::test]
    async fn rename_in_the_chain_is_reported_as_a_rename_and_breaks_readers() {
        let store = seed().await;
        let n = node(
            "  transforms:\n    - type: rename_field\n      config: { fields: { email: mail } }\n",
        );
        // No sample: planned from the source schema through the chain.
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: None,
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert_eq!(r.planned_from, PlannedFrom::Lineage);
        assert_eq!(
            r.delta.renamed,
            vec![RenamedColumn {
                from: "email".into(),
                to: "mail".into()
            }]
        );
        assert!(r.delta.added.is_empty() && r.delta.removed.is_empty());
        assert_eq!(r.severity, Severity::Breaking);
        assert!(render_human(&r).contains("email→mail"));
    }

    #[tokio::test]
    async fn contract_downstream_escalates_and_names_the_version() {
        let store = seed().await;
        // B declares a contract over `contact`.
        let mut rows = std::collections::BTreeMap::new();
        rows.insert(
            "row-0".to_string(),
            RowSnapshot {
                source: crate::serve::history::catalog::ConnectorSnapshot {
                    kind: "jsonl".into(),
                    config: json!({}),
                },
                sink: crate::serve::history::catalog::ConnectorSnapshot {
                    kind: "jsonl".into(),
                    config: json!({}),
                },
                transforms: vec![],
                state_key: None,
                delivery_guarantee: "x".into(),
                on_error: "stop".into(),
                dlq: false,
                contract: Some(
                    json!({ "version": "2", "fields": [{ "name": "contact", "type": "string" }] }),
                ),
            },
        );
        store
            .catalog_record_config_snapshot(&ConfigSnapshot {
                pipeline: "b".into(),
                recorded_at: Utc::now(),
                faucet_version: "t".into(),
                rows,
            })
            .await
            .unwrap();
        let n = node("");
        let planned = schema(&[
            ("id", "integer"),
            ("email", "integer"),
            ("amount", "integer"),
        ]);
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: Some(&planned),
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            r.delta.retyped,
            vec![RetypedColumn {
                column: "email".into(),
                from: "string".into(),
                to: "integer".into()
            }]
        );
        let b = &r.affected[1];
        let hit = b.contract.as_ref().expect("contract hit");
        assert_eq!(hit.version, "2");
        assert_eq!(hit.fields, vec!["contact"]);
        assert!(render_human(&r).contains("contract v2 of b / row-0 declares: contact"));
    }

    #[tokio::test]
    async fn never_run_row_reports_no_lineage() {
        let store = seed().await;
        let n = node("");
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "never",
                node: &n,
                planned_schema: None,
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert!(r.dataset.is_none());
        assert!(r.affected.is_empty());
        assert_eq!(r.severity, Severity::None);
        assert!(r.notes[0].contains("no recorded run"));
        assert!(render_human(&r).contains("note: row"));
    }

    #[tokio::test]
    async fn opaque_own_chain_without_sample_is_unknown() {
        let store = seed().await;
        let n = node("  transforms:\n    - type: flatten\n      config: {}\n");
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: None,
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert_eq!(r.planned_from, PlannedFrom::Unknown);
        assert_eq!(r.severity, Severity::Unknown);
        assert!(r.affected.iter().all(|a| a.opaque));
        assert!(r.notes.iter().any(|n| n.contains("opaque")));
    }

    #[tokio::test]
    async fn planned_schema_comes_from_lineage_when_the_chain_is_analysable() {
        let store = seed().await;
        let n = node(
            "  transforms:\n    - type: rename_field\n      config: { fields: { email: contact } }\n",
        );
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: None,
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert_eq!(r.planned_from, PlannedFrom::Lineage);
        assert_eq!(
            r.delta.renamed,
            vec![RenamedColumn {
                from: "email".into(),
                to: "contact".into()
            }]
        );
        assert!(r.is_breaking());
        assert_eq!(Severity::Breaking.as_str(), "breaking");
        assert_eq!(Severity::Additive.as_str(), "additive");
        assert_eq!(Severity::Unknown.as_str(), "unknown");
        assert_eq!(Severity::None.as_str(), "none");
    }

    #[test]
    fn a_sample_without_nulls_or_optional_fields_is_not_a_breaking_change() {
        let cur = schema(&[
            ("phone", "integer|null"),
            ("nick", "string"),
            ("gone", "string"),
            ("id", "integer"),
        ]);
        let plan = schema(&[("phone", "integer"), ("id", "string")]);
        let (d, unobserved) = sample_delta(&cur, &plan, &[ColumnOp::Drop(vec!["gone".into()])]);
        assert!(
            !d.retyped.iter().any(|r| r.column == "phone"),
            "{:?}",
            d.retyped
        );
        assert_eq!(d.retyped[0].column, "id", "a real type change still counts");
        assert_eq!(d.removed, vec!["gone".to_string()]);
        assert_eq!(unobserved, vec!["nick".to_string()]);

        let (d, unobserved) = sample_delta(&cur, &plan, &[ColumnOp::Select(vec!["id".into()])]);
        assert!(unobserved.is_empty());
        assert_eq!(d.removed, vec!["gone".to_string(), "nick".to_string()]);
        assert!(narrows("integer", "integer|null"));
        assert!(!narrows("integer|null", "integer"));
    }

    #[test]
    fn schema_delta_folds_a_rename_op_and_render_lists_every_change_kind() {
        let cur = schema(&[("a", "integer"), ("b", "string"), ("c", "integer")]);
        let plan = schema(&[("x", "integer"), ("b", "string"), ("c", "string")]);
        let d = schema_delta(
            &cur,
            &plan,
            &[ColumnOp::Rename(vec![("a".into(), "x".into())])],
        );
        assert!(d.added.is_empty() && d.removed.is_empty());
        assert_eq!(d.renamed[0].from, "a");
        assert_eq!(d.retyped[0].column, "c");
        let r = ImpactReport {
            pipeline: "a".into(),
            row: "row-0".into(),
            dataset: Some(SinkDataset {
                id: "d".into(),
                uri: "file:///a.jsonl".into(),
                last_run_id: "run".into(),
            }),
            planned_from: PlannedFrom::Sample,
            delta: d,
            severity: Severity::Breaking,
            affected: vec![AffectedDataset {
                id: "b".into(),
                uri: "file:///b.jsonl".into(),
                pipeline: "b".into(),
                row: "row-0".into(),
                depth: 1,
                severity: Severity::Breaking,
                opaque: true,
                columns: vec![
                    AffectedColumn {
                        column: "x".into(),
                        change: ColumnChange::Renamed { to: "y".into() },
                        reads: vec!["x".into()],
                    },
                    AffectedColumn {
                        column: "c".into(),
                        change: ColumnChange::Retyped {
                            from: "integer".into(),
                            to: "string".into(),
                        },
                        reads: vec![],
                    },
                ],
                contract: None,
                owners: vec![],
                consumers: vec![],
                writers: vec![],
            }],
            owners: vec![],
            notes: vec![],
        };
        let text = render_human(&r);
        assert!(text.contains("~c:integer→string"), "{text}");
        assert!(text.contains("a→x"), "{text}");
        assert!(text.contains("opaque path"), "{text}");
        assert!(text.contains("renamed to y"), "{text}");
        assert!(text.contains("retyped integer→string"), "{text}");
    }

    #[test]
    fn push_schema_types_follow_single_origins() {
        let src = schema(&[("a", "integer"), ("b", "string")]);
        let ops = vec![
            ColumnOp::Rename(vec![("a".into(), "x".into())]),
            ColumnOp::Set(vec!["lit".into()]),
        ];
        let out = push_schema(&src, &ops).unwrap();
        let cols = columns_of(&out);
        assert_eq!(cols["x"], "integer");
        assert_eq!(cols["b"], "string");
        assert_eq!(cols["lit"], "unknown");
        assert!(push_schema(&src, &[ColumnOp::Opaque]).is_none());
        assert_eq!(
            type_string(&json!({ "type": ["null", "string"] })),
            "null|string"
        );
        assert_eq!(type_string(&json!({})), "unknown");
    }

    use crate::serve::history::catalog::{EdgeWriter, EvictedWriter};

    fn plain_edge(
        src: &str,
        dst: &str,
        pipeline: &str,
        fields: Option<Value>,
    ) -> CatalogLineageEdge {
        CatalogLineageEdge {
            src_id: src.into(),
            dst_id: dst.into(),
            src_uri: format!("file:///{src}"),
            dst_uri: format!("file:///{dst}"),
            pipeline: pipeline.into(),
            row: "row-0".into(),
            last_run_id: "r".into(),
            runs: 1,
            last_records: 1,
            column_lineage: fields.map(|f| json!({ "fields": f })),
            ..Default::default()
        }
    }

    fn removed(cols: &[&str]) -> SchemaDelta {
        SchemaDelta {
            removed: cols.iter().map(|c| c.to_string()).collect(),
            ..Default::default()
        }
    }

    /// A longer path that carries a different changed column still reaches a
    /// dataset a shorter one touched first; its depth stays the shortest (R318).
    #[test]
    fn a_longer_path_adds_columns_to_an_already_reached_dataset() {
        let own = plain_edge("s", "a", "w", Some(json!({"x": ["x"], "y": ["y"]})));
        let edges = vec![
            own.clone(),
            // Direct, depth 1: T.cx reads x.
            plain_edge("a", "t", "direct", Some(json!({"cx": ["x"]}))),
            // Longer, depth 2: A -> M (my reads y) -> T (cy reads my).
            plain_edge("a", "m", "mid", Some(json!({"my": ["y"]}))),
            plain_edge("m", "t", "long", Some(json!({"cy": ["my"]}))),
            // A dataset reading only the longer path's column.
            plain_edge("t", "z", "tail", Some(json!({"zy": ["cy"]}))),
        ];
        let out = walk_downstream(
            &own,
            &edges,
            &HashMap::new(),
            &removed(&["x", "y"]),
            false,
            5,
        );
        let t = out.iter().find(|d| d.id == "t").expect("t reached");
        assert_eq!(t.depth, 1, "the shortest path");
        let cols: Vec<&str> = t.columns.iter().map(|c| c.column.as_str()).collect();
        assert!(cols.contains(&"cx") && cols.contains(&"cy"), "{cols:?}");
        assert!(
            out.iter().any(|d| d.id == "z"),
            "z reads only the longer path's column: {out:?}"
        );
    }

    /// A cycle terminates and never adds columns to the changed row's own
    /// dataset (R318, N5).
    #[test]
    fn a_cycle_terminates_and_leaves_the_root_alone() {
        let own = plain_edge("s", "a", "w", Some(json!({"x": ["x"]})));
        let edges = vec![
            own.clone(),
            plain_edge("a", "b", "p", Some(json!({"x": ["x"]}))),
            plain_edge("b", "a", "q", Some(json!({"x": ["x"]}))),
        ];
        let out = walk_downstream(&own, &edges, &HashMap::new(), &removed(&["x"]), false, 8);
        let root = out.iter().find(|d| d.id == "a").unwrap();
        assert_eq!(root.depth, 0);
        assert_eq!(
            root.columns.len(),
            1,
            "the root's columns are the plan delta only"
        );
        assert_eq!(out.iter().filter(|d| d.id == "b").count(), 1);
    }

    #[test]
    fn the_visit_cap_stops_the_walk_and_marks_the_rest_unknown() {
        let own = plain_edge("s", "a", "w", Some(json!({"x": ["x"]})));
        let edges = vec![
            own.clone(),
            plain_edge("a", "b", "p", Some(json!({"x": ["x"]}))),
            plain_edge("b", "c", "p", Some(json!({"x": ["x"]}))),
            plain_edge("c", "d", "p", Some(json!({"x": ["x"]}))),
        ];
        let (out, truncated) = walk(&own, &edges, &HashMap::new(), &removed(&["x"]), false, 8, 2);
        assert!(truncated);
        assert!(
            out.iter().any(|d| d.opaque && d.depth > 0),
            "datasets left unvisited are unknown: {out:?}"
        );
        let (_, truncated) = walk(
            &own,
            &edges,
            &HashMap::new(),
            &removed(&["x"]),
            false,
            8,
            100,
        );
        assert!(!truncated);
    }

    fn writer(pipeline: &str, facet: Option<Value>) -> EdgeWriter {
        EdgeWriter {
            pipeline: pipeline.into(),
            row: "row-0".into(),
            last_run_id: format!("run-{pipeline}"),
            runs: 1,
            column_lineage: facet.map(|f| json!({ "fields": f })),
            ..Default::default()
        }
    }

    /// Two writers into one dataset in one hop: only the second reads the
    /// changed column, so only it is named (R319).
    #[test]
    fn attribution_follows_the_writer_that_carries_the_change() {
        let own = plain_edge("s", "a", "w", Some(json!({"email": ["email"]})));
        let mut shared = plain_edge("a", "t", "unaffected", Some(json!({"id": ["id"]})));
        shared.writers = vec![
            writer("unaffected", Some(json!({"id": ["id"]}))),
            writer("affected", Some(json!({"mail": ["email"]}))),
        ];
        let out = walk_downstream(
            &own,
            &[own.clone(), shared],
            &HashMap::new(),
            &removed(&["email"]),
            false,
            5,
        );
        let t = out.iter().find(|d| d.id == "t").unwrap();
        assert_eq!((t.pipeline.as_str(), t.row.as_str()), ("affected", "row-0"));
        assert_eq!(t.writers.len(), 1, "{:?}", t.writers);
        assert_eq!(t.writers[0].columns[0].column, "mail");
    }

    #[test]
    fn every_contributing_writer_is_listed() {
        let own = plain_edge("s", "a", "w", Some(json!({"email": ["email"]})));
        let mut shared = plain_edge("a", "t", "pa", Some(json!({"m1": ["email"]})));
        shared.writers = vec![
            writer("pa", Some(json!({"m1": ["email"]}))),
            writer("pb", Some(json!({"m2": ["email"]}))),
        ];
        let out = walk_downstream(
            &own,
            &[own.clone(), shared],
            &HashMap::new(),
            &removed(&["email"]),
            false,
            5,
        );
        let t = out.iter().find(|d| d.id == "t").unwrap();
        let names: Vec<&str> = t.writers.iter().map(|w| w.pipeline.as_str()).collect();
        assert_eq!(names, vec!["pa", "pb"]);
        assert_eq!(t.pipeline, "pa", "the first contributor, in sorted order");
    }

    /// An evicted writer is opaque, never "no recorded run" (R2-1, R319).
    #[test]
    fn an_evicted_writer_is_listed_opaque() {
        let own = plain_edge("s", "a", "w", Some(json!({"email": ["email"]})));
        let mut shared = plain_edge("a", "t", "pa", Some(json!({"m1": ["unrelated"]})));
        shared.writers = vec![writer("pa", Some(json!({"m1": ["unrelated"]})))];
        shared.evicted_writers = vec![EvictedWriter {
            pipeline: "gone".into(),
            row: "row-0".into(),
        }];
        let out = walk_downstream(
            &own,
            &[own.clone(), shared.clone()],
            &HashMap::new(),
            &removed(&["email"]),
            false,
            5,
        );
        let t = out.iter().find(|d| d.id == "t").unwrap();
        assert_eq!(t.severity, Severity::Unknown);
        let gone = t.writers.iter().find(|w| w.pipeline == "gone").unwrap();
        assert!(gone.opaque && gone.columns.is_empty());
        // The row itself, when evicted, is found with an opaque effect.
        let own_evicted = own_edge_in(&[shared], "gone", "row-0").unwrap();
        assert!(own_evicted.evicted);
        assert!(own_edge_in(std::slice::from_ref(&own), "nobody", "row-0").is_none());
    }

    #[test]
    fn an_edge_that_overflowed_its_eviction_list_makes_any_row_unknown() {
        let mut e = plain_edge("a", "t", "pa", Some(json!({"m": ["x"]})));
        e.writers = vec![writer("pa", Some(json!({"m": ["x"]})))];
        e.evicted_overflow = true;
        let own = own_edge_in(&[e.clone()], "stranger", "row-0").unwrap();
        assert!(own.evicted);
        let own_root = plain_edge("s", "a", "w", Some(json!({"x": ["x"]})));
        let out = walk_downstream(
            &own_root,
            &[own_root.clone(), e],
            &HashMap::new(),
            &removed(&["x"]),
            false,
            5,
        );
        let t = out.iter().find(|d| d.id == "t").unwrap();
        assert!(t.writers.iter().any(|w| w.pipeline.is_empty() && w.opaque));
    }

    /// M4: an overflowed edge into a dataset the pipeline never wrote does not
    /// claim a row that has no recorded run; an edge into one it did write does.
    #[test]
    fn an_overflowed_edge_is_attributed_only_to_a_pipeline_that_wrote_its_sink() {
        let mut other = plain_edge("a", "t", "pa", Some(json!({"m": ["x"]})));
        other.evicted_overflow = true;
        let mine: HashSet<String> = ["somewhere-else".to_string()].into();
        assert!(
            own_edge_in_known(std::slice::from_ref(&other), "ghost", "row-0", Some(&mine))
                .is_none(),
            "a row that never ran is 'no recorded run', not an unrelated edge's eviction"
        );
        let wrote: HashSet<String> = ["t".to_string()].into();
        let own = own_edge_in_known(std::slice::from_ref(&other), "ghost", "row-0", Some(&wrote))
            .expect("it wrote t, so its entry may have been evicted from it");
        assert!(own.evicted);
    }

    /// M2: the row's own sink is not the first candidate; the downstream walk
    /// still reaches the full depth from the row's own sink, not from the
    /// candidate that located it.
    #[tokio::test]
    async fn the_walk_is_rooted_at_the_rows_own_sink() {
        let store = MemoryHistory::new(std::time::Duration::from_secs(60));
        let cols = || schema(&[("id", "integer"), ("email", "string")]);
        let lineage = || Some(json!({ "fields": { "id": ["id"], "email": ["email"] } }));
        // x -> z -> w -> v, written by other pipelines first.
        for (pipeline, src, dst) in [
            ("b", "file:///x.jsonl", "file:///z.jsonl"),
            ("c", "file:///z.jsonl", "file:///w.jsonl"),
            ("d", "file:///w.jsonl", "file:///v.jsonl"),
        ] {
            store
                .catalog_record(&update(
                    pipeline,
                    "row-0",
                    src,
                    cols(),
                    dst,
                    cols(),
                    lineage(),
                ))
                .await
                .unwrap();
        }
        // Pipeline a: row-0 writes x, row-1 (recorded last, so tried first)
        // writes y from the same source.
        store
            .catalog_record(&update(
                "a",
                "row-0",
                "file:///s.csv",
                cols(),
                "file:///x.jsonl",
                cols(),
                lineage(),
            ))
            .await
            .unwrap();
        store
            .catalog_record(&update(
                "a",
                "row-1",
                "file:///s.csv",
                cols(),
                "file:///y.jsonl",
                cols(),
                lineage(),
            ))
            .await
            .unwrap();
        let n = node("");
        // A retyped column: a sample that merely lacks a column is not a
        // removal (see `sample_delta`), so the change that flows is a retype.
        let planned = schema(&[("id", "string"), ("email", "string")]);
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: Some(&planned),
                depth: 2,
            },
        )
        .await
        .unwrap();
        let uris: Vec<&str> = r.affected.iter().map(|d| d.uri.as_str()).collect();
        assert!(uris.contains(&"file:///x.jsonl"), "{uris:?}");
        assert!(uris.contains(&"file:///z.jsonl"), "{uris:?}");
        assert!(
            uris.contains(&"file:///w.jsonl"),
            "two hops downstream of the row's own sink: {uris:?}"
        );
        assert!(
            !uris.contains(&"file:///v.jsonl"),
            "depth 2 stops at w: {uris:?}"
        );
        assert_eq!(r.severity, Severity::Breaking, "{r:?}");
    }

    /// R554: after a run that sampled only empty objects the sink's recorded
    /// schema is empty, so a normal plan sees every column as new; once a later
    /// normal run is recorded, the latest schema is what the analysis compares
    /// against and the earlier empty run leaves no phantom change.
    #[tokio::test]
    async fn an_empty_object_run_is_followed_by_the_latest_schema() {
        let store = seed().await;
        let full = || {
            schema(&[
                ("id", "integer"),
                ("email", "string"),
                ("amount", "integer"),
            ])
        };
        let empty = crate::catalog::model::schema_from_samples(&[json!({}), json!({})]).unwrap();
        store
            .catalog_record(&update(
                "a",
                "row-0",
                "file:///in.csv",
                full(),
                "file:///a.jsonl",
                empty,
                Some(json!({ "fields": {} })),
            ))
            .await
            .unwrap();
        let n = node("");
        let planned = full();
        let inputs = || ImpactInputs {
            pipeline: "a",
            node: &n,
            planned_schema: Some(&planned),
            depth: 5,
        };
        let after_empty = analyze(&store, inputs()).await.unwrap();
        let mut added = after_empty.delta.added.clone();
        added.sort();
        assert_eq!(
            added,
            vec!["amount", "email", "id"],
            "every column is new against the empty recorded schema: {after_empty:?}"
        );
        store
            .catalog_record(&update(
                "a",
                "row-0",
                "file:///in.csv",
                full(),
                "file:///a.jsonl",
                full(),
                Some(
                    json!({ "fields": { "id": ["id"], "email": ["email"], "amount": ["amount"] } }),
                ),
            ))
            .await
            .unwrap();
        let after_normal = analyze(&store, inputs()).await.unwrap();
        assert!(after_normal.delta.added.is_empty(), "{after_normal:?}");
        assert!(after_normal.delta.removed.is_empty(), "{after_normal:?}");
        assert_eq!(after_normal.severity, Severity::None, "{after_normal:?}");
    }

    // ── #1168 coverage ────────────────────────────────────────────────────

    /// A revisited dataset merges the columns and opacity a later path adds
    /// into the writer it already lists, instead of listing the writer twice.
    #[test]
    fn a_revisited_dataset_merges_into_the_writer_it_already_lists() {
        let own = plain_edge("s", "a", "w", Some(json!({"x": ["x"], "y": ["y"]})));
        let edges = vec![
            own.clone(),
            plain_edge("a", "t", "direct", Some(json!({"cx": ["x"]}))),
            plain_edge("a", "m", "mid", Some(json!({"my": ["y"]}))),
            plain_edge("m", "t", "long", Some(json!({"cy": ["my"]}))),
            // One writer reading both of t's columns: contributes on t's
            // first visit and again when the longer path adds `cy`.
            plain_edge("t", "z", "tail", Some(json!({"zx": ["cx"], "zy": ["cy"]}))),
        ];
        let out = walk_downstream(
            &own,
            &edges,
            &HashMap::new(),
            &removed(&["x", "y"]),
            false,
            5,
        );
        let z = out.iter().find(|d| d.id == "z").expect("z reached");
        assert_eq!(z.writers.len(), 1, "{:?}", z.writers);
        let cols: Vec<&str> = z.writers[0]
            .columns
            .iter()
            .map(|c| c.column.as_str())
            .collect();
        assert_eq!(cols, vec!["zx", "zy"]);
    }

    /// A writer first seen with column lineage turns opaque when a later path
    /// reaches its source opaquely.
    #[test]
    fn a_later_opaque_path_makes_an_already_listed_writer_opaque() {
        let own = plain_edge("s", "a", "w", Some(json!({"x": ["x"]})));
        let edges = vec![
            own.clone(),
            plain_edge("a", "t", "direct", Some(json!({"cx": ["x"]}))),
            plain_edge("a", "m", "mid", Some(json!({"mx": ["x"]}))),
            // No facet: everything past `m -> t` is unknown.
            plain_edge("m", "t", "blind", None),
            plain_edge("t", "z", "tail", Some(json!({"zx": ["cx"]}))),
        ];
        let out = walk_downstream(&own, &edges, &HashMap::new(), &removed(&["x"]), false, 5);
        let z = out.iter().find(|d| d.id == "z").expect("z reached");
        assert!(z.opaque, "{z:?}");
        assert_eq!(z.writers.len(), 1);
        assert!(z.writers[0].opaque, "the listed writer is now opaque");
        assert_eq!(z.severity, Severity::Unknown);
    }

    #[test]
    fn the_depth_bound_stops_the_walk() {
        let own = plain_edge("s", "a", "w", Some(json!({"x": ["x"]})));
        let edges = vec![
            own.clone(),
            plain_edge("a", "b", "p", Some(json!({"x": ["x"]}))),
            plain_edge("b", "c", "p", Some(json!({"x": ["x"]}))),
        ];
        let out = walk_downstream(&own, &edges, &HashMap::new(), &removed(&["x"]), false, 1);
        assert!(out.iter().any(|d| d.id == "b"));
        assert!(out.iter().all(|d| d.id != "c"), "{out:?}");
    }

    /// An evicted-writer entry for a writer that is still listed adds no
    /// second, opaque virtual edge.
    #[test]
    fn an_evicted_entry_for_a_listed_writer_is_not_doubled() {
        let mut e = plain_edge("a", "t", "pa", Some(json!({"m": ["x"]})));
        e.writers = vec![writer("pa", Some(json!({"m": ["x"]})))];
        e.evicted_writers = vec![EvictedWriter {
            pipeline: "pa".into(),
            row: "row-0".into(),
        }];
        let virtual_edges = writer_edges(std::slice::from_ref(&e));
        assert_eq!(virtual_edges.len(), 1);
        assert!(virtual_edges[0].facet.is_some());
    }

    #[test]
    fn merging_columns_keeps_the_worse_change_and_unions_the_reads() {
        let col = |change: ColumnChange, reads: &[&str]| AffectedColumn {
            column: "c".into(),
            change,
            reads: reads.iter().map(|r| r.to_string()).collect(),
        };
        let mut into = vec![col(ColumnChange::Added, &["a"])];
        assert!(merge_columns(
            &mut into,
            vec![col(ColumnChange::Removed, &["a", "b"])]
        ));
        assert_eq!(into[0].change, ColumnChange::Removed);
        assert_eq!(into[0].reads, vec!["a", "b"]);
        // Nothing new: unchanged.
        assert!(!merge_columns(
            &mut into,
            vec![col(ColumnChange::Added, &["b"])]
        ));
    }

    #[test]
    fn render_lists_each_writer_of_a_shared_dataset_and_marks_opaque_ones() {
        let own = plain_edge("s", "a", "w", Some(json!({"email": ["email"]})));
        let mut shared = plain_edge("a", "t", "pa", Some(json!({"m1": ["email"]})));
        shared.writers = vec![
            writer("pa", Some(json!({"m1": ["email"]}))),
            writer("pb", Some(json!({"m2": ["email"]}))),
        ];
        shared.evicted_writers = vec![EvictedWriter {
            pipeline: "gone".into(),
            row: "row-0".into(),
        }];
        let affected = walk_downstream(
            &own,
            &[own.clone(), shared],
            &HashMap::new(),
            &removed(&["email"]),
            false,
            5,
        );
        let report = ImpactReport {
            pipeline: "w".into(),
            row: "row-0".into(),
            dataset: None,
            planned_from: PlannedFrom::Lineage,
            delta: removed(&["email"]),
            severity: Severity::Breaking,
            affected,
            owners: vec![],
            notes: vec![],
        };
        let text = render_human(&report);
        assert!(text.contains("via pa / row-0\n"), "{text}");
        assert!(text.contains("via pb / row-0\n"), "{text}");
        assert!(text.contains("via gone / row-0 (opaque)\n"), "{text}");
    }

    /// A row whose own writer entry was evicted from its edge is reported
    /// unknown, with a note saying why.
    #[tokio::test]
    async fn a_row_evicted_from_its_edge_is_reported_unknown_with_a_note() {
        let store = MemoryHistory::new(std::time::Duration::from_secs(60));
        let big = |pad: usize| Some(json!({ "fields": { "id": ["id"] }, "pad": "p".repeat(pad) }));
        let cols = || schema(&[("id", "integer")]);
        for pipeline in ["a", "other"] {
            store
                .catalog_record(&update(
                    pipeline,
                    "row-0",
                    "file:///in.csv",
                    cols(),
                    "file:///a.jsonl",
                    cols(),
                    big(150 * 1024),
                ))
                .await
                .unwrap();
        }
        let n = node("");
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: None,
                depth: 5,
            },
        )
        .await
        .unwrap();
        assert!(
            r.notes
                .iter()
                .any(|n| n.contains("keeps facets only for the most recent writers")),
            "{:?}",
            r.notes
        );
        assert_eq!(r.severity, Severity::Unknown, "{r:?}");
    }

    /// A row evicted from an old sink's edge that now writes another sink is
    /// that other sink's writer: a present entry wins over eviction evidence,
    /// whichever sink is looked at first.
    #[tokio::test]
    async fn a_present_writer_entry_wins_over_an_old_eviction() {
        let store = MemoryHistory::new(std::time::Duration::from_secs(60));
        let big = |pad: usize| Some(json!({ "fields": { "id": ["id"] }, "pad": "p".repeat(pad) }));
        let cols = || schema(&[("id", "integer")]);
        // row-0 of `a` wrote old.jsonl, then `other` evicted it there.
        for (pipeline, row) in [("a", "row-0"), ("other", "row-0")] {
            store
                .catalog_record(&update(
                    pipeline,
                    row,
                    "file:///in.csv",
                    cols(),
                    "file:///old.jsonl",
                    cols(),
                    big(150 * 1024),
                ))
                .await
                .unwrap();
        }
        // Another row of `a` keeps old.jsonl listed among `a`'s sinks.
        store
            .catalog_record(&update(
                "a",
                "row-1",
                "file:///in.csv",
                cols(),
                "file:///old.jsonl",
                cols(),
                None,
            ))
            .await
            .unwrap();
        // row-0 now writes new.jsonl.
        store
            .catalog_record(&update(
                "a",
                "row-0",
                "file:///in.csv",
                cols(),
                "file:///new.jsonl",
                cols(),
                None,
            ))
            .await
            .unwrap();
        let located = locate_own_edge(&store, "a", "row-0", 5).await.unwrap();
        let own = located.own.expect("row-0 has an edge");
        assert!(!own.evicted, "row-0 is a present writer of new.jsonl");
        assert_eq!(own.edge.dst_uri, "file:///new.jsonl");
    }

    fn contract_snapshot(pipeline: &str, row: &str, fields: &[&str]) -> ConfigSnapshot {
        let mut rows = std::collections::BTreeMap::new();
        let conn = || crate::serve::history::catalog::ConnectorSnapshot {
            kind: "jsonl".into(),
            config: json!({}),
        };
        rows.insert(
            row.to_string(),
            RowSnapshot {
                source: conn(),
                sink: conn(),
                transforms: vec![],
                state_key: None,
                delivery_guarantee: "x".into(),
                on_error: "stop".into(),
                dlq: false,
                contract: Some(json!({
                    "version": "3",
                    "fields": fields.iter().map(|f| json!({"name": f, "type": "string"})).collect::<Vec<_>>()
                })),
            },
        );
        ConfigSnapshot {
            pipeline: pipeline.into(),
            recorded_at: Utc::now(),
            faucet_version: "t".into(),
            rows,
        }
    }

    /// A contract whose declared fields the change does not touch is not
    /// named; one on an opaque path names every declared field without
    /// escalating the severity.
    #[tokio::test]
    async fn contracts_on_unaffected_or_opaque_paths_are_judged_separately() {
        let store = seed().await;
        // B declares only `id` (not touched by the email retype); C sits on
        // an opaque path and declares `blob`.
        store
            .catalog_record_config_snapshot(&contract_snapshot("b", "row-0", &["id"]))
            .await
            .unwrap();
        store
            .catalog_record_config_snapshot(&contract_snapshot("c", "row-0", &["blob"]))
            .await
            .unwrap();
        let n = node("");
        let planned = schema(&[
            ("id", "integer"),
            ("email", "integer"),
            ("amount", "integer"),
        ]);
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: Some(&planned),
                depth: 5,
            },
        )
        .await
        .unwrap();
        let b = r
            .affected
            .iter()
            .find(|a| a.uri.ends_with("b.jsonl"))
            .unwrap();
        assert!(b.contract.is_none(), "{b:?}");
        let c = r
            .affected
            .iter()
            .find(|a| a.uri.ends_with("c.jsonl"))
            .unwrap();
        let hit = c
            .contract
            .as_ref()
            .expect("the opaque path names the contract");
        assert_eq!(hit.fields, vec!["blob"]);
        assert_eq!(
            c.severity,
            Severity::Unknown,
            "an opaque path never escalates"
        );
    }

    /// Two datasets written by one pipeline read its config snapshot once.
    #[tokio::test]
    async fn one_pipelines_snapshot_serves_every_dataset_it_writes() {
        let store = seed().await;
        store
            .catalog_record(&update(
                "c",
                "row-1",
                "file:///b.jsonl",
                schema(&[("id", "integer"), ("contact", "string")]),
                "file:///d.jsonl",
                schema(&[("d1", "string")]),
                Some(json!({ "fields": { "d1": ["contact"] } })),
            ))
            .await
            .unwrap();
        store
            .catalog_record_config_snapshot(&contract_snapshot("c", "row-1", &["d1"]))
            .await
            .unwrap();
        let n = node("");
        let planned = schema(&[
            ("id", "integer"),
            ("email", "integer"),
            ("amount", "integer"),
        ]);
        let r = analyze(
            &store,
            ImpactInputs {
                pipeline: "a",
                node: &n,
                planned_schema: Some(&planned),
                depth: 5,
            },
        )
        .await
        .unwrap();
        let d = r
            .affected
            .iter()
            .find(|a| a.uri.ends_with("d.jsonl"))
            .unwrap();
        assert_eq!(d.contract.as_ref().unwrap().fields, vec!["d1"]);
    }
}
