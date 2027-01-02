//! Data Movement Catalog storage types + pure merge logic (#279).
//!
//! The catalog is the accumulating, cross-run picture of every dataset a
//! pipeline touches: identity (a canonical, credential-redacted dataset URI),
//! a deduplicated schema timeline, per-run volume/freshness stats, and the
//! lineage edges between datasets. It rides the run-history backends — the
//! in-memory store and the shared SQL machinery both implement the
//! `catalog_*` methods on [`RunHistory`](super::RunHistory) — so persistence
//! reuses the existing `--history` / `serve-history-*` plumbing and the
//! `FallbackHistory` degradation contract (a catalog write never fails a run).
//!
//! Everything in this module is **pure**: the merge of one run's observation
//! into a dataset record ([`apply_observation`]), schema hashing/dedup
//! ([`schema_hash`]), the list filter ([`filter_datasets`]), and the
//! depth-bounded lineage BFS ([`lineage_slice`]) are shared by both backends
//! so they can never drift apart. Backends only do I/O.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// How many volume points a dataset keeps (older ones are pruned on write).
pub const STATS_RETAIN: usize = 500;

/// How many of the newest schema versions a dataset's timeline keeps. Older
/// ones are deleted when a newer one is recorded; the dataset's `schema_versions`
/// count keeps counting, and a lookup of a pruned version finds nothing
/// (#1190, SERVE-HIST-L12).
pub const SCHEMA_VERSION_RETAIN: usize = 200;

/// How many of the most recent volume points a detail read returns.
pub const STATS_DETAIL_LIMIT: usize = 50;

/// Default depth bound for the lineage graph read.
pub const LINEAGE_DEFAULT_DEPTH: u32 = 5;

/// How many per-run column profiles a dataset keeps (#708); older ones are
/// pruned on write.
pub const PROFILE_RETAIN: usize = 100;

/// How many of the most recent profiles a detail read returns.
pub const PROFILE_DETAIL_LIMIT: usize = 30;

/// Which side of a pipeline a dataset was observed on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatasetRole {
    Source,
    Sink,
}

impl DatasetRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Sink => "sink",
        }
    }
}

/// One observation of a dataset from a finished, successful root invocation.
#[derive(Debug, Clone)]
pub struct DatasetObservation {
    /// Canonical dataset URI — credential-redacted and `${now.*}`-templated
    /// segments folded back to their tokens, so dated paths converge on one
    /// dataset instead of one per day.
    pub uri: String,
    /// Connector kind (`"csv"`, `"postgres"`, …).
    pub kind: String,
    pub role: DatasetRole,
    /// Observed record schema (`infer_schema`-shaped
    /// `{"type":"object","properties":{…}}`), `None` when nothing was sampled.
    pub schema: Option<Value>,
    /// Records read from / written to this dataset in the run.
    pub records: u64,
}

/// The composite catalog write for one run: both dataset observations plus the
/// source→sink lineage edge. One call so backends can keep the write paths
/// together (and a partial failure degrades the whole update, not half of it).
#[derive(Debug, Clone)]
pub struct CatalogUpdate {
    /// Provenance: the serve run id, or the invocation run id for CLI runs.
    pub run_id: String,
    pub pipeline: String,
    /// Matrix row id (`"default"` for non-matrix runs).
    pub row: String,
    pub recorded_at: DateTime<Utc>,
    /// Input datasets. A single-source pipeline has one; a topology sink fed by a
    /// merge or join has one per source that reaches it (#459). Each carries its
    /// own record count, so per-dataset volume stays accurate instead of the sink
    /// total being repeated across edges.
    pub sources: Vec<DatasetObservation>,
    pub sink: DatasetObservation,
    /// Column-lineage facet derived by `faucet-lineage` for the edge, when the
    /// transform chain is expressible (`None` when opaque).
    pub column_lineage: Option<Value>,
}

// ── Config snapshots (#374) ──────────────────────────────────────────────────
//
// A `faucet plan --diff`-able record of the *resolved + expanded* config as it
// last ran. One snapshot per pipeline (latest wins); each carries a per-row,
// secret-redacted view so the diff reflects real data-movement effects, never a
// misleading raw-YAML text diff. Stored types only — the build-from-`ExpandedNode`
// and diff/render logic lives in `cli/src/catalog/snapshot.rs` (a higher layer
// that may depend on the CLI's expand types; this module must not).

/// A redacted, resolved+expanded config snapshot recorded on a successful run.
/// Diffed by `faucet plan --diff` against the current config.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConfigSnapshot {
    pub pipeline: String,
    pub recorded_at: DateTime<Utc>,
    /// `faucet` version that recorded the snapshot (informational).
    pub faucet_version: String,
    /// Expanded row id → row snapshot. `BTreeMap` so serialization and diffs are
    /// deterministic regardless of expansion order.
    pub rows: std::collections::BTreeMap<String, RowSnapshot>,
}

/// One expanded row (a single source→sink movement) as it last ran.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowSnapshot {
    pub source: ConnectorSnapshot,
    pub sink: ConnectorSnapshot,
    pub transforms: Vec<TransformSnapshot>,
    /// Durable state key for this row, when a state store is configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_key: Option<String>,
    /// End-to-end delivery guarantee (`Debug` of `DeliveryGuarantee`).
    pub delivery_guarantee: String,
    /// Pipeline-level `execution.on_error` (`"stop"` / `"continue"`).
    pub on_error: String,
    /// Whether a DLQ sink is attached to this row.
    pub dlq: bool,
    /// The row's data contract (#204) as it last ran (the serialized
    /// `ContractSpec`), so impact analysis (#707) can name the downstream
    /// contract version a change would breach. Defaulted: snapshots written
    /// before it existed read back as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<Value>,
}

/// A connector (source or sink) with its **secret-redacted** resolved config.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectorSnapshot {
    pub kind: String,
    /// Resolved config with every secret-sourced value replaced by a stable
    /// `<secret:hmac:…>` token — no secret material is ever persisted.
    pub config: Value,
}

/// A transform stage with its resolved (redacted) config.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransformSnapshot {
    pub kind: String,
    pub config: Value,
}

/// One catalogued dataset — the list element and the head of the detail view.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CatalogDataset {
    /// Stable id: 16 hex chars of sha256(uri). Used in URLs and edge keys.
    pub id: String,
    pub uri: String,
    pub kind: String,
    /// Roles this dataset has been seen in (`"source"` / `"sink"`), sorted.
    pub roles: Vec<String>,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    /// Last successful run that touched this dataset (freshness).
    pub last_success: DateTime<Utc>,
    pub last_run_id: String,
    /// Pipeline name of the most recent run that touched this dataset.
    pub pipeline: String,
    /// Records moved in the most recent run.
    pub last_records: u64,
    /// Records moved across all recorded runs.
    pub total_records: u64,
    /// Number of recorded runs that touched this dataset.
    pub runs: u64,
    /// Number of schema-timeline entries (0 when never sampled).
    pub schema_versions: u32,
    /// Latest observed schema (`None` when never sampled).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_schema: Option<Value>,
    /// Content hash of `current_schema` — the dedupe key for the timeline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_schema_hash: Option<String>,
    /// Who owns this dataset (#707): free-form handles — a team, an email, a
    /// pager rotation. Declared in `catalog.datasets[].owners` or via
    /// `POST /v1/catalog/datasets/{id}/consumers`; impact analysis names them.
    /// Survives every run observation (annotations are merged, never reset).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owners: Vec<String>,
    /// Declared external consumers (#707) — dashboards, models, exports that
    /// read this dataset but are not faucet pipelines (those are consumers
    /// automatically, via lineage edges). Keyed by `name`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumers: Vec<CatalogConsumer>,
}

/// One declared external consumer of a dataset (#707).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogConsumer {
    /// Unique per dataset — a second registration with the same name replaces
    /// the first.
    pub name: String,
    /// What it is: `dashboard`, `model`, `export`, `report`, … (free-form).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Who to tell when the dataset changes — an email, a channel, a URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contact: Option<String>,
    /// The columns it reads. Empty = every column, so any change affects it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    /// `config` (declared in a `catalog.datasets[]` block), or the principal
    /// who registered it over HTTP / the CLI.
    #[serde(default)]
    pub registered_by: String,
    #[serde(default = "epoch")]
    pub registered_at: DateTime<Utc>,
}

fn epoch() -> DateTime<Utc> {
    DateTime::<Utc>::UNIX_EPOCH
}

/// An owners / consumers annotation to merge into a dataset (#707).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogAnnotation {
    /// `Some` replaces the owner list (an empty list clears it); `None` keeps it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owners: Option<Vec<String>>,
    /// Consumers to upsert by `name`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumers: Vec<CatalogConsumer>,
    /// Drop every consumer not named in `consumers` first.
    #[serde(default)]
    pub replace_consumers: bool,
}

impl CatalogAnnotation {
    /// Nothing to merge.
    pub fn is_empty(&self) -> bool {
        self.owners.is_none() && self.consumers.is_empty() && !self.replace_consumers
    }
}

/// Merge an annotation into a dataset record: owners replaced when given,
/// consumers upserted by name (declared order kept for existing entries, new
/// ones appended). Pure; shared by every backend.
pub fn apply_annotation(ds: &mut CatalogDataset, ann: &CatalogAnnotation) {
    if let Some(owners) = &ann.owners {
        let mut owners: Vec<String> = owners
            .iter()
            .map(|o| o.trim().to_string())
            .filter(|o| !o.is_empty())
            .collect();
        owners.dedup();
        ds.owners = owners;
    }
    if ann.replace_consumers {
        ds.consumers
            .retain(|c| ann.consumers.iter().any(|n| n.name == c.name));
    }
    for c in &ann.consumers {
        match ds.consumers.iter_mut().find(|e| e.name == c.name) {
            Some(existing) => *existing = c.clone(),
            None => ds.consumers.push(c.clone()),
        }
    }
}

/// Most owners a dataset can name.
pub const MAX_OWNERS: usize = 50;
/// Longest owner string.
pub const MAX_OWNER_LEN: usize = 256;
/// Most consumers one dataset can hold.
pub const MAX_CONSUMERS: usize = 200;
/// Longest consumer name.
pub const MAX_CONSUMER_NAME_LEN: usize = 128;
/// Longest consumer kind.
pub const MAX_CONSUMER_KIND_LEN: usize = 64;
/// Longest consumer contact.
pub const MAX_CONSUMER_CONTACT_LEN: usize = 256;
/// Most columns one consumer can list.
pub const MAX_CONSUMER_COLUMNS: usize = 500;
/// Longest column name a consumer lists.
pub const MAX_CONSUMER_COLUMN_LEN: usize = 128;

/// Check the merged dataset against the annotation caps. An already over-cap
/// record can only shrink: the check applies to the result of the merge.
pub fn validate_annotated(ds: &CatalogDataset) -> Result<(), String> {
    if ds.owners.len() > MAX_OWNERS {
        return Err(format!("a dataset can name at most {MAX_OWNERS} owners"));
    }
    if let Some(o) = ds.owners.iter().find(|o| o.chars().count() > MAX_OWNER_LEN) {
        return Err(format!(
            "an owner is longer than {MAX_OWNER_LEN} characters ({} …)",
            o.chars().take(16).collect::<String>()
        ));
    }
    if ds.consumers.len() > MAX_CONSUMERS {
        return Err(format!(
            "a dataset can hold at most {MAX_CONSUMERS} consumers"
        ));
    }
    for c in &ds.consumers {
        let label = c.name.chars().take(32).collect::<String>();
        if c.name.chars().count() > MAX_CONSUMER_NAME_LEN {
            return Err(format!(
                "a consumer name is longer than {MAX_CONSUMER_NAME_LEN} characters ({label} …)"
            ));
        }
        if c.kind
            .as_deref()
            .is_some_and(|k| k.chars().count() > MAX_CONSUMER_KIND_LEN)
        {
            return Err(format!(
                "consumer '{label}': kind is longer than {MAX_CONSUMER_KIND_LEN} characters"
            ));
        }
        if c.contact
            .as_deref()
            .is_some_and(|k| k.chars().count() > MAX_CONSUMER_CONTACT_LEN)
        {
            return Err(format!(
                "consumer '{label}': contact is longer than {MAX_CONSUMER_CONTACT_LEN} characters"
            ));
        }
        if c.columns.len() > MAX_CONSUMER_COLUMNS {
            return Err(format!(
                "consumer '{label}': at most {MAX_CONSUMER_COLUMNS} columns"
            ));
        }
        if c.columns
            .iter()
            .any(|x| x.chars().count() > MAX_CONSUMER_COLUMN_LEN)
        {
            return Err(format!(
                "consumer '{label}': a column name is longer than {MAX_CONSUMER_COLUMN_LEN} characters"
            ));
        }
    }
    Ok(())
}

/// [`apply_annotation`] then [`validate_annotated`]: the merge is applied to a
/// copy, and the dataset is replaced only when the result is within the caps
/// (a shrinking replace of an over-cap record passes once it is within them).
pub fn apply_annotation_checked(
    ds: &mut CatalogDataset,
    ann: &CatalogAnnotation,
) -> Result<(), String> {
    let mut merged = ds.clone();
    apply_annotation(&mut merged, ann);
    validate_annotated(&merged)?;
    *ds = merged;
    Ok(())
}

/// One schema-timeline entry. Appended only when the observed schema's content
/// hash differs from the previous entry, so the timeline stays compact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CatalogSchemaVersion {
    pub dataset_id: String,
    /// 1-based, monotonically increasing per dataset.
    pub version: u32,
    pub recorded_at: DateTime<Utc>,
    pub run_id: String,
    pub schema: Value,
    pub schema_hash: String,
    /// Diff against the previous version (computed via
    /// `faucet_core::drift::diff_schema`); `None` for the first version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff: Option<Value>,
}

/// One per-run volume point for a dataset.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogStatsPoint {
    pub recorded_at: DateTime<Utc>,
    pub run_id: String,
    pub records: u64,
}

/// One source→sink lineage edge, keyed by `(src_id, dst_id)`.
///
/// The top-level `pipeline` / `row` / `last_run_id` / `last_seen` /
/// `last_records` / `column_lineage` always describe the **most recent
/// writer** and `runs` the total, so every reader that predates `writers`
/// keeps working. `writers` additionally keeps one entry per `(pipeline, row)`
/// that traversed the edge, so a dataset shared by several pipelines does not
/// lose all but the last writer's impact history (R231).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CatalogLineageEdge {
    pub src_id: String,
    pub dst_id: String,
    pub src_uri: String,
    pub dst_uri: String,
    pub pipeline: String,
    pub row: String,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub last_run_id: String,
    /// Recorded runs that traversed this edge.
    pub runs: u64,
    /// Records moved along this edge in the most recent run.
    pub last_records: u64,
    /// Column-lineage facet from the most recent run (`None` when opaque).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_lineage: Option<Value>,
    /// Every writer of this edge, bounded by [`EDGE_WRITERS_BUDGET_BYTES`]
    /// (writers past the budget are evicted, see `evicted_writers`). Empty on
    /// an edge written by a release that predates the list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writers: Vec<EdgeWriter>,
    /// Names of writers dropped to stay inside the byte budget (newest last,
    /// at most [`EDGE_EVICTED_CAP`]). Impact analysis treats such a writer as
    /// "unknown", never as "no recorded run".
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evicted_writers: Vec<EvictedWriter>,
    /// Writers evicted over the edge's life.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub writers_evicted: u64,
    /// More than [`EDGE_EVICTED_CAP`] names were evicted: any writer may have
    /// been, so a writer not listed is `unknown` rather than absent.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub evicted_overflow: bool,
}

fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

/// One writer of a lineage edge.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EdgeWriter {
    pub pipeline: String,
    pub row: String,
    pub last_run_id: String,
    pub last_seen: DateTime<Utc>,
    /// Runs of this writer. Approximate (`approx`) when the entry was seeded
    /// from an edge written before the list existed.
    pub runs: u64,
    pub last_records: u64,
    /// `runs` is a lower bound: the entry was seeded from the edge's top-level
    /// fields, whose run count is the edge's total.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub approx: bool,
    /// This writer's column-lineage facet (`None` when opaque, or stripped from
    /// an external view).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_lineage: Option<Value>,
    /// The facet alone exceeded the budget and was replaced by "opaque".
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub facet_oversize: bool,
}

/// The name of a writer evicted from an edge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictedWriter {
    pub pipeline: String,
    pub row: String,
}

/// Byte budget for an edge's `writers` (plus the top-level facet copy).
pub const EDGE_WRITERS_BUDGET_BYTES: usize = 256 * 1024;
/// Most evicted writer names an edge remembers.
pub const EDGE_EVICTED_CAP: usize = 256;

impl CatalogLineageEdge {
    /// One virtual edge per writer: the entries of `writers`, or one built from
    /// the top-level fields when the list is empty (an edge from before it).
    pub fn per_writer(&self) -> Vec<EdgeWriter> {
        if !self.writers.is_empty() {
            return self.writers.clone();
        }
        vec![EdgeWriter {
            pipeline: self.pipeline.clone(),
            row: self.row.clone(),
            last_run_id: self.last_run_id.clone(),
            last_seen: self.last_seen,
            runs: self.runs,
            last_records: self.last_records,
            approx: false,
            column_lineage: self.column_lineage.clone(),
            facet_oversize: false,
        }]
    }

    /// Whether `(pipeline, row)` may have written this edge but lost its entry
    /// to eviction.
    pub fn may_have_evicted(&self, pipeline: &str, row: &str) -> bool {
        self.evicted_overflow
            || self
                .evicted_writers
                .iter()
                .any(|w| w.pipeline == pipeline && w.row == row)
    }

    /// The edge as external surfaces (HTTP, CLI, console) see it: the writers
    /// without their column-lineage facets, so a bounded body never grows an
    /// unbounded response. Only impact analysis reads the facets.
    pub fn externally_visible(mut self) -> Self {
        for w in &mut self.writers {
            w.column_lineage = None;
            w.facet_oversize = false;
        }
        self
    }
}

/// Filter + keyset pagination for the dataset list.
#[derive(Debug, Default, Clone)]
pub struct CatalogListFilter {
    /// Exact connector-kind match.
    pub kind: Option<String>,
    /// Case-insensitive substring match on the dataset URI.
    pub q: Option<String>,
    pub limit: usize,
    /// The previous page's `next_cursor` (its last row's `last_seen~id`).
    pub cursor: Option<String>,
}

/// One page of the dataset list, ordered `(last_seen DESC, id DESC)`.
#[derive(Debug, Serialize)]
pub struct CatalogDatasetPage {
    pub datasets: Vec<CatalogDataset>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// How many datasets match the filters, on the first page only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<usize>,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// Lineage edges plus how many unreadable ones were left out (#1168, R412).
#[derive(Debug, Default)]
pub struct LineageReport {
    pub edges: Vec<CatalogLineageEdge>,
    pub skipped: usize,
}

/// The full detail view for one dataset.
#[derive(Debug, Serialize)]
pub struct CatalogDatasetDetail {
    #[serde(flatten)]
    pub dataset: CatalogDataset,
    /// Schema timeline, oldest first.
    pub schema_timeline: Vec<CatalogSchemaVersion>,
    /// Most recent volume points, newest first (bounded by
    /// [`STATS_DETAIL_LIMIT`]).
    pub stats: Vec<CatalogStatsPoint>,
    /// Edges whose destination is this dataset.
    pub upstream: Vec<CatalogLineageEdge>,
    /// Edges whose source is this dataset.
    pub downstream: Vec<CatalogLineageEdge>,
    /// Learned column profiles (#708): the latest run's profile + drift and
    /// the recent history, present once a `profiling:` pipeline has written
    /// this dataset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<CatalogProfile>,
    /// `true` when an edge touching this dataset was unreadable and left out,
    /// so `upstream` / `downstream` may be incomplete (#1168, R412).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
    /// How many unreadable edges were left out (`0` when none).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub skipped_edges: usize,
}

/// One run's column profile as recorded in the catalog (#708), keyed by the
/// sink dataset it describes. The detector's baseline lives in the pipeline's
/// state store; this is the browsable copy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CatalogProfileRecord {
    pub run_id: String,
    pub pipeline: String,
    pub row: String,
    pub recorded_at: DateTime<Utc>,
    pub profile: faucet_core::RunProfile,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub drift: Vec<faucet_core::ProfileDrift>,
    /// Runs in the baseline this profile was compared against.
    #[serde(default)]
    pub baseline_runs: usize,
}

/// The profile section of a dataset detail.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CatalogProfile {
    /// The most recent run's profile.
    pub latest: CatalogProfileRecord,
    /// Recent profiles, newest first (bounded by [`PROFILE_DETAIL_LIMIT`];
    /// includes `latest`).
    pub history: Vec<CatalogProfileRecord>,
}

/// Build the profile section from records **newest first**; `None` when
/// nothing was recorded.
pub fn profile_view(mut history: Vec<CatalogProfileRecord>) -> Option<CatalogProfile> {
    history.truncate(PROFILE_DETAIL_LIMIT);
    let latest = history.first()?.clone();
    Some(CatalogProfile { latest, history })
}

/// What purging one namespace (a tenant's `{tenant}::` pipeline prefix) out
/// of the catalog removes (#789 SERVE-51).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogPurgePlan {
    /// `(src_id, dst_id)` of every edge a purged pipeline recorded.
    pub edges: Vec<(String, String)>,
    /// Datasets no remaining edge touches: removed with their schema
    /// timeline, volume points and profiles.
    pub datasets: Vec<String>,
    /// Datasets another pipeline still touches whose last-run attribution
    /// named a purged pipeline: re-attributed to the newest remaining edge as
    /// `(pipeline, run id)`.
    pub reattribute: BTreeMap<String, (String, String)>,
}

/// What a catalog purge removed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogPurgeReport {
    pub datasets: usize,
    pub edges: usize,
    pub config_snapshots: usize,
}

/// Plan the removal of every edge recorded under a pipeline starting with
/// `prefix`, and of the datasets left without any edge. A dataset another
/// pipeline still reads or writes is kept (it is shared), re-attributed when
/// its last writer was purged.
pub fn plan_purge(
    edges: &[CatalogLineageEdge],
    datasets: &BTreeMap<String, (String, String)>,
    prefix: &str,
    purged_runs: &std::collections::HashSet<String>,
) -> CatalogPurgePlan {
    let (gone, kept): (Vec<&CatalogLineageEdge>, Vec<&CatalogLineageEdge>) =
        edges.iter().partition(|e| e.pipeline.starts_with(prefix));
    let mut plan = CatalogPurgePlan {
        edges: gone
            .iter()
            .map(|e| (e.src_id.clone(), e.dst_id.clone()))
            .collect(),
        ..Default::default()
    };
    let touched: std::collections::BTreeSet<&str> = gone
        .iter()
        .flat_map(|e| [e.src_id.as_str(), e.dst_id.as_str()])
        .collect();
    for id in touched {
        let newest = kept
            .iter()
            .filter(|e| e.src_id == id || e.dst_id == id)
            .max_by(|a, b| a.last_seen.cmp(&b.last_seen));
        match newest {
            None => plan.datasets.push(id.to_string()),
            Some(edge) => {
                let stale = datasets.get(id).is_some_and(|(pipeline, run)| {
                    pipeline.starts_with(prefix) || purged_runs.contains(run)
                });
                if stale {
                    plan.reattribute.insert(
                        id.to_string(),
                        (edge.pipeline.clone(), edge.last_run_id.clone()),
                    );
                }
            }
        }
    }
    plan
}

/// The text of a dataset URI that is stored and shown: credentials redacted
/// with the full matcher (#1168, CORE-S01). The dataset **id** is derived from
/// the observation's own (frozen-identity) text, never from this, so ids that
/// existing catalog history is keyed by do not change; only the stored `uri`
/// stops showing a secret the older matcher missed.
pub fn display_uri(uri: &str) -> String {
    faucet_core::redact_uri_credentials(uri)
}

/// Stable dataset id: the first 16 hex chars of sha256(uri). Short enough for
/// URLs, long enough that collisions are out of reach at catalog scale.
pub fn dataset_id(uri: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(uri.as_bytes());
    hex_prefix(&digest, 16)
}

/// Content hash of a schema value over a canonical (recursively key-sorted)
/// rendering, so the hash is independent of `serde_json`'s map ordering
/// (`preserve_order` flips between builds).
pub fn schema_hash(schema: &Value) -> String {
    use sha2::{Digest, Sha256};
    let mut canonical = String::new();
    canonical_json(schema, &mut canonical);
    let digest = Sha256::digest(canonical.as_bytes());
    hex_prefix(&digest, 16)
}

/// A schema in its canonical shape for comparison: an array node whose element
/// type is unknown has no `items` (R553). Schema-aware: it recurses into the
/// *values* of `properties` and into `items`, never treating the `properties`
/// map itself as a schema node, so a column literally named `items` of unknown
/// type keeps its entry.
pub fn canonicalise(schema: &Value) -> Value {
    let Value::Object(node) = schema else {
        return schema.clone();
    };
    let is_array = match node.get("type") {
        Some(Value::String(t)) => t == "array",
        Some(Value::Array(ts)) => ts.iter().any(|t| t == "array"),
        _ => false,
    };
    let mut out = serde_json::Map::new();
    for (k, v) in node {
        match k.as_str() {
            "items" if is_array && v.as_object().is_some_and(|o| o.is_empty()) => {}
            "items" => {
                out.insert(k.clone(), canonicalise(v));
            }
            "properties" => {
                let props = match v {
                    Value::Object(m) => Value::Object(
                        m.iter()
                            .map(|(name, sub)| (name.clone(), canonicalise(sub)))
                            .collect(),
                    ),
                    other => other.clone(),
                };
                out.insert(k.clone(), props);
            }
            _ => {
                out.insert(k.clone(), v.clone());
            }
        }
    }
    Value::Object(out)
}

/// [`schema_hash`] of the canonical form: what a new version is compared by.
pub fn canonical_schema_hash(schema: &Value) -> String {
    schema_hash(&canonicalise(schema))
}

pub(crate) fn hex_prefix(bytes: &[u8], chars: usize) -> String {
    let mut out = String::with_capacity(chars);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
        if out.len() >= chars {
            break;
        }
    }
    out.truncate(chars);
    out
}

/// Render `v` with object keys sorted recursively (arrays keep order).
fn canonical_json(v: &Value, out: &mut String) {
    match v {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, k) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String((*k).clone()).to_string());
                out.push(':');
                canonical_json(&map[*k], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical_json(item, out);
            }
            out.push(']');
        }
        scalar => out.push_str(&scalar.to_string()),
    }
}

/// Serialize a `faucet_core::drift::SchemaDiff` (not `Serialize` itself) into
/// a stable JSON shape for the schema-timeline `diff` field.
fn diff_to_value(diff: &faucet_core::SchemaDiff) -> Value {
    let change = |c: &faucet_core::ColumnChange| -> Value {
        json!({ "column": c.name, "from": c.from, "to": c.to })
    };
    json!({
        "added": diff.additions.iter().map(change).collect::<Vec<_>>(),
        "widened": diff.widenings.iter().map(change).collect::<Vec<_>>(),
        "changed": diff.incompatible.iter().map(change).collect::<Vec<_>>(),
        "removed": diff.droppable_required.clone(),
    })
}

/// Whether a diff value carries any actual change (an all-empty diff is
/// omitted from the timeline entry).
fn diff_is_empty(diff: &Value) -> bool {
    ["added", "widened", "changed", "removed"].iter().all(|k| {
        diff.get(k)
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty)
    })
}

/// Fold one run's observation into the (possibly absent) existing dataset
/// record. Returns the updated record plus a new schema-timeline entry when —
/// and only when — the observed schema's content hash differs from the
/// current one.
pub fn apply_observation(
    existing: Option<&CatalogDataset>,
    obs: &DatasetObservation,
    run_id: &str,
    pipeline: &str,
    row: &str,
    now: DateTime<Utc>,
) -> (CatalogDataset, Option<CatalogSchemaVersion>) {
    let _ = row; // provenance detail carried on the edge, not the dataset
    let id = dataset_id(&obs.uri);
    let mut ds = match existing {
        Some(prev) => prev.clone(),
        None => skeleton(obs, run_id, pipeline, now),
    };
    let role = obs.role.as_str().to_string();
    if !ds.roles.contains(&role) {
        ds.roles.push(role);
        ds.roles.sort();
    }
    ds.kind = obs.kind.clone();
    // Every observation rewrites the stored text with the full redaction, so a
    // row stored by an older matcher heals (the id is unchanged).
    ds.uri = display_uri(&obs.uri);
    ds.last_seen = now;
    ds.last_success = now;
    ds.last_run_id = run_id.to_string();
    ds.pipeline = pipeline.to_string();
    ds.last_records = obs.records;
    ds.total_records = ds.total_records.saturating_add(obs.records);
    ds.runs = ds.runs.saturating_add(1);

    let new_version = match &obs.schema {
        Some(schema) => {
            // Both sides are compared in canonical form, the stored schema
            // re-hashed rather than its stored hash read, so a schema stored by
            // an earlier release (`items: {}`) does not mint a version just
            // because the inference shape changed (R553).
            let hash = canonical_schema_hash(schema);
            let stored = ds
                .current_schema
                .as_ref()
                .map(canonical_schema_hash)
                .or_else(|| ds.current_schema_hash.clone());
            if stored.as_deref() == Some(hash.as_str()) {
                None
            } else {
                let diff = ds.current_schema.as_ref().map(|prev| {
                    diff_to_value(&faucet_core::drift::diff_schema(prev, schema, true))
                });
                let diff = diff.filter(|d| !diff_is_empty(d));
                if ds.current_schema.is_some() && diff.is_none() {
                    // A new version that changes nothing a reader can see: a
                    // mixed-version upgrade window (an older release hashes the
                    // same schema differently), made visible (S4).
                    crate::serve::metrics::record_catalog_schema_version("no_diff");
                }
                ds.schema_versions += 1;
                ds.current_schema = Some(schema.clone());
                ds.current_schema_hash = Some(hash.clone());
                Some(CatalogSchemaVersion {
                    dataset_id: id,
                    version: ds.schema_versions,
                    recorded_at: now,
                    run_id: run_id.to_string(),
                    schema: schema.clone(),
                    schema_hash: hash,
                    diff,
                })
            }
        }
        None => None,
    };
    (ds, new_version)
}

/// A dataset with nothing recorded yet: what a first observation starts from.
/// The SQL backends insert it inside the observation's transaction (never
/// visible outside it) so concurrent first observers serialise on its row;
/// [`apply_observation`] on it equals [`apply_observation`] on `None`.
pub fn skeleton(
    obs: &DatasetObservation,
    run_id: &str,
    pipeline: &str,
    now: DateTime<Utc>,
) -> CatalogDataset {
    CatalogDataset {
        id: dataset_id(&obs.uri),
        uri: display_uri(&obs.uri),
        kind: obs.kind.clone(),
        roles: Vec::new(),
        first_seen: now,
        last_seen: now,
        last_success: now,
        last_run_id: run_id.to_string(),
        pipeline: pipeline.to_string(),
        last_records: 0,
        total_records: 0,
        runs: 0,
        schema_versions: 0,
        current_schema: None,
        current_schema_hash: None,
        owners: Vec::new(),
        consumers: Vec::new(),
    }
}

/// The latest schema-timeline entry of `ds`, rebuilt from the dataset's own
/// current schema: what repairs a gap the older two-step write could leave
/// (the dataset body committed, its timeline row not). `None` when the dataset
/// has no schema yet. The diff is not recoverable and stays absent; earlier
/// versions lost their schema when a newer one superseded them and cannot be
/// rebuilt.
pub fn heal_version(ds: &CatalogDataset) -> Option<CatalogSchemaVersion> {
    if ds.schema_versions == 0 {
        return None;
    }
    let schema = ds.current_schema.clone()?;
    let hash = ds.current_schema_hash.clone()?;
    Some(CatalogSchemaVersion {
        dataset_id: ds.id.clone(),
        version: ds.schema_versions,
        recorded_at: ds.last_seen,
        run_id: ds.last_run_id.clone(),
        schema,
        schema_hash: hash,
        diff: None,
    })
}

/// Fold one run's traversal into the (possibly absent) existing lineage edge.
pub fn apply_edge(
    existing: Option<&CatalogLineageEdge>,
    update: &CatalogUpdate,
    source: &DatasetObservation,
) -> CatalogLineageEdge {
    let mut edge = match existing {
        Some(prev) => prev.clone(),
        None => CatalogLineageEdge {
            src_id: dataset_id(&source.uri),
            dst_id: dataset_id(&update.sink.uri),
            src_uri: display_uri(&source.uri),
            dst_uri: display_uri(&update.sink.uri),
            pipeline: update.pipeline.clone(),
            row: update.row.clone(),
            first_seen: update.recorded_at,
            last_seen: update.recorded_at,
            last_run_id: update.run_id.clone(),
            runs: 0,
            last_records: 0,
            column_lineage: None,
            ..Default::default()
        },
    };
    if existing.is_some() {
        reconcile_writers(&mut edge);
    }
    edge.src_uri = display_uri(&source.uri);
    edge.dst_uri = display_uri(&update.sink.uri);
    edge.pipeline = update.pipeline.clone();
    edge.row = update.row.clone();
    edge.last_seen = update.recorded_at;
    edge.last_run_id = update.run_id.clone();
    edge.runs = edge.runs.saturating_add(1);
    // The records this edge carried. For a single-source pipeline the source read
    // count and the sink write count coincide; for a merge, attributing the sink
    // total to every edge would over-count, so each edge reports its own source's
    // contribution (#459).
    edge.last_records = if update.sources.len() == 1 {
        update.sink.records
    } else {
        source.records
    };
    // The latest run's facet, or none: an opaque run (flatten, explode, a SQL
    // or WASM transform) means the old field map no longer describes the
    // edge, and impact analysis must read "unknown", never the stale map
    // (#789 SERVE-40).
    edge.column_lineage = update.column_lineage.clone();

    // This writer's own entry.
    let idx = match edge
        .writers
        .iter()
        .position(|w| w.pipeline == update.pipeline && w.row == update.row)
    {
        Some(i) => i,
        None => {
            edge.writers.push(EdgeWriter {
                pipeline: update.pipeline.clone(),
                row: update.row.clone(),
                ..Default::default()
            });
            edge.writers.len() - 1
        }
    };
    {
        let w = &mut edge.writers[idx];
        w.runs = w.runs.saturating_add(1);
        w.last_run_id = update.run_id.clone();
        w.last_seen = update.recorded_at;
        w.last_records = edge.last_records;
        w.column_lineage = update.column_lineage.clone();
        w.facet_oversize = false;
    }
    edge.evicted_writers
        .retain(|e| !(e.pipeline == update.pipeline && e.row == update.row));
    enforce_writer_budget(&mut edge, &update.pipeline, &update.row);
    edge
}

/// Make `writers` agree with the top-level fields before a new run is folded
/// in (S2). An older release rewrites the top-level writer without touching
/// `writers`; without this the list would lose every other writer on the next
/// new-release observation. The top-level writer is seeded (or its entry
/// refreshed) when the list is empty, holds no entry for it, or the top-level
/// `last_run_id` is unknown to every entry.
fn reconcile_writers(edge: &mut CatalogLineageEdge) {
    let top_entry = edge
        .writers
        .iter()
        .position(|w| w.pipeline == edge.pipeline && w.row == edge.row);
    let run_known = edge
        .writers
        .iter()
        .any(|w| w.last_run_id == edge.last_run_id);
    if !edge.writers.is_empty() && top_entry.is_some() && run_known {
        return;
    }
    match top_entry {
        Some(i) => {
            let w = &mut edge.writers[i];
            w.last_run_id = edge.last_run_id.clone();
            w.last_seen = edge.last_seen;
            w.last_records = edge.last_records;
            w.column_lineage = edge.column_lineage.clone();
            w.approx = true;
        }
        None => edge.writers.push(EdgeWriter {
            pipeline: edge.pipeline.clone(),
            row: edge.row.clone(),
            last_run_id: edge.last_run_id.clone(),
            last_seen: edge.last_seen,
            // The top-level `runs` is the edge total, not this writer's count.
            runs: 1,
            last_records: edge.last_records,
            approx: true,
            column_lineage: edge.column_lineage.clone(),
            facet_oversize: false,
        }),
    }
}

fn json_len(v: &Value) -> usize {
    serde_json::to_vec(v).map(|b| b.len()).unwrap_or(0)
}

fn facet_len(w: &EdgeWriter) -> usize {
    w.column_lineage.as_ref().map_or(0, json_len)
}

fn writers_bytes(edge: &CatalogLineageEdge) -> usize {
    serde_json::to_vec(&edge.writers)
        .map(|b| b.len())
        .unwrap_or(0)
        + edge.column_lineage.as_ref().map_or(0, json_len)
}

/// Keep an edge's writers inside [`EDGE_WRITERS_BUDGET_BYTES`] (the top-level
/// facet copy counts too). A single writer whose facet alone is over budget is
/// stored opaque. Otherwise writers are evicted until the edge fits: writers
/// without a facet first, then the largest facet, then the least recently
/// seen; the writer just updated is never evicted. Evicted names are kept.
fn enforce_writer_budget(edge: &mut CatalogLineageEdge, pipeline: &str, row: &str) {
    if let Some(w) = edge
        .writers
        .iter_mut()
        .find(|w| w.pipeline == pipeline && w.row == row)
        && facet_len(w) > EDGE_WRITERS_BUDGET_BYTES
    {
        w.column_lineage = None;
        w.facet_oversize = true;
        edge.column_lineage = None;
        crate::serve::metrics::record_edge_writers_evicted("oversize", 1);
    }
    while writers_bytes(edge) > EDGE_WRITERS_BUDGET_BYTES && edge.writers.len() > 1 {
        let Some(victim) = edge
            .writers
            .iter()
            .enumerate()
            .filter(|(_, w)| !(w.pipeline == pipeline && w.row == row))
            .min_by(|(_, a), (_, b)| {
                (
                    a.column_lineage.is_some(),
                    std::cmp::Reverse(facet_len(a)),
                    a.last_seen,
                )
                    .cmp(&(
                        b.column_lineage.is_some(),
                        std::cmp::Reverse(facet_len(b)),
                        b.last_seen,
                    ))
            })
            .map(|(i, _)| i)
        else {
            break;
        };
        let gone = edge.writers.remove(victim);
        edge.writers_evicted = edge.writers_evicted.saturating_add(1);
        edge.evicted_writers.push(EvictedWriter {
            pipeline: gone.pipeline,
            row: gone.row,
        });
        if edge.evicted_writers.len() > EDGE_EVICTED_CAP {
            edge.evicted_writers.remove(0);
            edge.evicted_overflow = true;
        }
        crate::serve::metrics::record_edge_writers_evicted("budget", 1);
    }
    // One writer left can still be over budget: its facet is stored twice (the
    // entry and the edge's top-level latest-writer copy), so a facet between
    // half the budget and the budget passes the check above and not this one.
    if writers_bytes(edge) > EDGE_WRITERS_BUDGET_BYTES
        && let Some(w) = edge
            .writers
            .iter_mut()
            .find(|w| w.pipeline == pipeline && w.row == row)
        && w.column_lineage.is_some()
    {
        w.column_lineage = None;
        w.facet_oversize = true;
        edge.column_lineage = None;
        crate::serve::metrics::record_edge_writers_evicted("oversize", 1);
    }
}

/// Filter, order (`last_seen DESC, id DESC`), and keyset-paginate the dataset
/// list. Shared by the memory and SQL backends (which fetch all rows and
/// delegate here) so the two can never disagree on filter semantics.
pub fn filter_datasets(
    mut all: Vec<CatalogDataset>,
    filter: &CatalogListFilter,
) -> CatalogDatasetPage {
    all.retain(|d| filter.kind.as_deref().is_none_or(|k| d.kind == k));
    if let Some(q) = filter.q.as_deref() {
        let q = q.to_lowercase();
        all.retain(|d| d.uri.to_lowercase().contains(&q));
    }
    all.sort_by(|a, b| b.last_seen.cmp(&a.last_seen).then_with(|| b.id.cmp(&a.id)));
    let total = filter.cursor.is_none().then_some(all.len());
    // Keyset paging on the sort key itself (#789 SERVE-50): `last_seen` moves
    // with every run, so a position in the list is not stable between pages.
    match filter.cursor.as_deref().map(decode_cursor) {
        Some(Some((ts, id))) => all.retain(|d| (d.last_seen, d.id.as_str()) < (ts, id.as_str())),
        Some(None) => {
            // A pre-keyset cursor (a bare id): position once, and an unknown
            // one ends the listing instead of restarting it.
            let cursor = filter.cursor.as_deref().unwrap_or_default();
            match all.iter().position(|d| d.id == cursor) {
                Some(pos) => {
                    all.drain(..=pos);
                }
                None => all.clear(),
            }
        }
        None => {}
    }
    let limit = filter.limit.max(1);
    let next_cursor = if all.len() > limit {
        Some(encode_cursor(&all[limit - 1]))
    } else {
        None
    };
    all.truncate(limit);
    CatalogDatasetPage {
        datasets: all,
        next_cursor,
        total,
    }
}

/// The dataset-list cursor: the last row's sort key, `<last_seen>~<id>`.
pub fn encode_cursor(d: &CatalogDataset) -> String {
    format!(
        "{}~{}",
        d.last_seen
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        d.id
    )
}

/// Parse a dataset-list cursor; `None` for anything else (a legacy bare id).
pub fn decode_cursor(cursor: &str) -> Option<(DateTime<Utc>, String)> {
    let (ts, id) = cursor.rsplit_once('~')?;
    let ts = DateTime::parse_from_rfc3339(ts).ok()?.with_timezone(&Utc);
    Some((ts, id.to_string()))
}

/// Slice the edge graph for the lineage read: with no root, return everything;
/// with a root, BFS outward (both directions) up to `depth` hops. Shared by
/// both backends.
pub fn lineage_slice(
    edges: Vec<CatalogLineageEdge>,
    root: Option<&str>,
    depth: u32,
) -> Vec<CatalogLineageEdge> {
    let Some(root) = root else {
        return edges;
    };
    let mut frontier: std::collections::HashSet<String> =
        std::collections::HashSet::from([root.to_string()]);
    let mut reached = frontier.clone();
    let mut kept: Vec<usize> = Vec::new();
    let mut kept_set: std::collections::HashSet<usize> = std::collections::HashSet::new();
    for _ in 0..depth.max(1) {
        let mut next: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (i, e) in edges.iter().enumerate() {
            if kept_set.contains(&i) {
                continue;
            }
            if frontier.contains(&e.src_id) || frontier.contains(&e.dst_id) {
                kept.push(i);
                kept_set.insert(i);
                for id in [&e.src_id, &e.dst_id] {
                    if reached.insert(id.clone()) {
                        next.insert(id.clone());
                    }
                }
            }
        }
        if next.is_empty() {
            break;
        }
        frontier = next;
    }
    kept.sort_unstable();
    let mut kept_edges = Vec::with_capacity(kept.len());
    let mut edges = edges;
    // Drain in reverse so earlier indices stay valid.
    for i in kept.iter().rev() {
        kept_edges.push(edges.swap_remove(*i));
    }
    kept_edges.reverse();
    kept_edges
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn obs(
        uri: &str,
        role: DatasetRole,
        schema: Option<Value>,
        records: u64,
    ) -> DatasetObservation {
        DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema,
            records,
        }
    }

    fn schema_a() -> Value {
        json!({"type": "object", "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}})
    }

    fn schema_b() -> Value {
        json!({"type": "object", "properties": {"id": {"type": "integer"}, "name": {"type": "string"}, "email": {"type": "string"}}})
    }

    /// R169: observing a zero-version skeleton equals observing nothing, so
    /// the creating transaction's own skeleton changes no result.
    #[test]
    fn observing_a_skeleton_equals_observing_nothing() {
        let now = chrono::Utc::now();
        let o = obs("csv://a", DatasetRole::Sink, Some(schema_a()), 5);
        let sk = skeleton(&o, "r1", "p", now);
        assert_eq!(sk.schema_versions, 0);
        assert_eq!(sk.runs, 0);
        assert_eq!(
            apply_observation(Some(&sk), &o, "r1", "p", "row", now),
            apply_observation(None, &o, "r1", "p", "row", now)
        );
        // It is a valid dataset body.
        let round: CatalogDataset =
            serde_json::from_str(&serde_json::to_string(&sk).unwrap()).unwrap();
        assert_eq!(round, sk);
    }

    /// R169: the heal rebuilds only the latest version, from the dataset's own
    /// schema, and only when there is one.
    #[test]
    fn heal_version_rebuilds_the_latest_entry_from_the_dataset() {
        let now = chrono::Utc::now();
        let o = obs("csv://a", DatasetRole::Sink, Some(schema_a()), 5);
        let (ds, _) = apply_observation(None, &o, "r1", "p", "row", now);
        let v = heal_version(&ds).expect("a dataset with a schema heals");
        assert_eq!(v.version, 1);
        assert_eq!(v.dataset_id, ds.id);
        assert_eq!(v.schema, schema_a());
        assert_eq!(
            Some(v.schema_hash.as_str()),
            ds.current_schema_hash.as_deref()
        );
        assert_eq!(v.recorded_at, ds.last_seen);
        assert_eq!(v.run_id, "r1");
        assert!(v.diff.is_none());
        // Nothing to heal without a schema or a version.
        let none = obs("csv://b", DatasetRole::Sink, None, 1);
        let (bare, _) = apply_observation(None, &none, "r1", "p", "row", now);
        assert!(heal_version(&bare).is_none());
    }

    #[test]
    fn dataset_id_is_stable_and_short() {
        let a = dataset_id("csv://./in.csv");
        assert_eq!(a.len(), 16);
        assert_eq!(a, dataset_id("csv://./in.csv"));
        assert_ne!(a, dataset_id("csv://./other.csv"));
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn schema_hash_is_key_order_independent() {
        let a = json!({"properties": {"a": {"type": "string"}, "b": {"type": "integer"}}});
        let b = json!({"properties": {"b": {"type": "integer"}, "a": {"type": "string"}}});
        assert_eq!(schema_hash(&a), schema_hash(&b));
        assert_ne!(
            schema_hash(&a),
            schema_hash(&json!({"properties": {"a": {"type": "integer"}}}))
        );
    }

    #[test]
    fn schema_hash_covers_arrays_and_preserves_their_order() {
        // Nullable columns infer as `"type": ["string", "null"]` — the
        // canonical rendering must keep array ORDER significant while still
        // sorting object keys.
        let a = json!({"properties": {"a": {"type": ["string", "null"]}}});
        let b = json!({"properties": {"a": {"type": ["null", "string"]}}});
        assert_ne!(schema_hash(&a), schema_hash(&b), "array order is meaning");
        assert_eq!(schema_hash(&a), schema_hash(&a.clone()));
    }

    #[test]
    fn first_observation_creates_dataset_and_version_one() {
        let now = Utc::now();
        let (ds, v) = apply_observation(
            None,
            &obs("csv://./in.csv", DatasetRole::Source, Some(schema_a()), 10),
            "r1",
            "p",
            "default",
            now,
        );
        assert_eq!(ds.id, dataset_id("csv://./in.csv"));
        assert_eq!(ds.roles, vec!["source"]);
        assert_eq!(ds.runs, 1);
        assert_eq!(ds.total_records, 10);
        assert_eq!(ds.schema_versions, 1);
        let v = v.expect("first schema observation appends version 1");
        assert_eq!(v.version, 1);
        assert!(v.diff.is_none(), "no previous schema, no diff");
    }

    #[test]
    fn unchanged_schema_does_not_append_a_version() {
        let now = Utc::now();
        let (ds, _) = apply_observation(
            None,
            &obs("csv://./in.csv", DatasetRole::Source, Some(schema_a()), 10),
            "r1",
            "p",
            "default",
            now,
        );
        let (ds2, v2) = apply_observation(
            Some(&ds),
            &obs("csv://./in.csv", DatasetRole::Source, Some(schema_a()), 7),
            "r2",
            "p",
            "default",
            now,
        );
        assert!(v2.is_none(), "identical schema must dedupe");
        assert_eq!(ds2.schema_versions, 1);
        assert_eq!(ds2.runs, 2);
        assert_eq!(ds2.total_records, 17);
        assert_eq!(ds2.last_records, 7);
        assert_eq!(ds2.last_run_id, "r2");
    }

    #[test]
    fn changed_schema_appends_a_version_with_a_diff() {
        let now = Utc::now();
        let (ds, _) = apply_observation(
            None,
            &obs("csv://./in.csv", DatasetRole::Source, Some(schema_a()), 10),
            "r1",
            "p",
            "default",
            now,
        );
        let (ds2, v2) = apply_observation(
            Some(&ds),
            &obs("csv://./in.csv", DatasetRole::Source, Some(schema_b()), 10),
            "r2",
            "p",
            "default",
            now,
        );
        assert_eq!(ds2.schema_versions, 2);
        let v2 = v2.expect("schema change appends version 2");
        assert_eq!(v2.version, 2);
        let diff = v2.diff.expect("second version diffs against the first");
        let added = diff["added"].as_array().unwrap();
        assert_eq!(added.len(), 1);
        assert_eq!(added[0]["column"], "email");
    }

    #[test]
    fn roles_accumulate_and_sort() {
        let now = Utc::now();
        let (ds, _) = apply_observation(
            None,
            &obs("x://d", DatasetRole::Sink, None, 1),
            "r1",
            "p",
            "default",
            now,
        );
        let (ds2, _) = apply_observation(
            Some(&ds),
            &obs("x://d", DatasetRole::Source, None, 1),
            "r2",
            "p",
            "default",
            now,
        );
        assert_eq!(ds2.roles, vec!["sink", "source"]);
        assert!(ds2.current_schema.is_none());
        assert_eq!(ds2.schema_versions, 0);
    }

    fn update(src: &str, dst: &str, records: u64) -> CatalogUpdate {
        CatalogUpdate {
            run_id: "r1".into(),
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs(src, DatasetRole::Source, None, records)],
            sink: obs(dst, DatasetRole::Sink, None, records),
            column_lineage: None,
        }
    }

    #[test]
    fn edge_accumulates_and_takes_the_latest_column_lineage() {
        let mut u = update("a://1", "b://2", 5);
        u.column_lineage = Some(json!({"fields": {"x": {}}}));
        let e = apply_edge(None, &u, &u.sources[0]);
        assert_eq!(e.runs, 1);
        assert_eq!(e.last_records, 5);
        assert!(e.column_lineage.is_some());

        // A later opaque run clears it: the old field map no longer holds
        // (#789 SERVE-40).
        let mut u2 = update("a://1", "b://2", 9);
        u2.run_id = "r2".into();
        let e2 = apply_edge(Some(&e), &u2, &u2.sources[0]);
        assert_eq!(e2.runs, 2);
        assert_eq!(e2.last_records, 9);
        assert_eq!(e2.last_run_id, "r2");
        assert!(e2.column_lineage.is_none(), "an opaque run drops the facet");
    }

    fn update_by(pipeline: &str, row: &str, run: &str, facet: Option<Value>) -> CatalogUpdate {
        let mut u = update("a://1", "b://2", 5);
        u.pipeline = pipeline.into();
        u.row = row.into();
        u.run_id = run.into();
        u.column_lineage = facet;
        u
    }

    fn fold(existing: Option<&CatalogLineageEdge>, u: &CatalogUpdate) -> CatalogLineageEdge {
        apply_edge(existing, u, &u.sources[0])
    }

    /// Two pipelines writing one edge both stay in `writers`; the top-level
    /// fields are the latest writer and `runs` the total (R231).
    #[test]
    fn two_writers_of_one_edge_are_both_kept() {
        let a = update_by("pa", "r", "ra1", Some(json!({"fields": {"x": ["x"]}})));
        let b = update_by("pb", "r", "rb1", Some(json!({"fields": {"y": ["y"]}})));
        let e = fold(None, &a);
        let e = fold(Some(&e), &b);
        let e = fold(Some(&e), &update_by("pa", "r", "ra2", None));
        assert_eq!(e.runs, 3);
        assert_eq!((e.pipeline.as_str(), e.last_run_id.as_str()), ("pa", "ra2"));
        let by = |p: &str| e.writers.iter().find(|w| w.pipeline == p).unwrap();
        assert_eq!(by("pa").runs, 2);
        assert_eq!(by("pb").runs, 1);
        assert!(
            by("pb").column_lineage.is_some(),
            "B's facet survives A's runs"
        );
        assert!(
            by("pa").column_lineage.is_none(),
            "A's latest run was opaque"
        );
    }

    /// A body written by the previous release has no `writers`: it loads, and
    /// the next observation seeds the top-level writer approximately (R231,
    /// R2-5).
    #[test]
    fn a_legacy_edge_body_loads_and_is_seeded() {
        let legacy: CatalogLineageEdge =
            serde_json::from_str(include_str!("../../../tests/fixtures/catalog/edge-v1.json"))
                .unwrap();
        assert!(legacy.writers.is_empty());
        assert_eq!(
            legacy.per_writer().len(),
            1,
            "falls back to the top-level writer"
        );
        let e = fold(Some(&legacy), &update_by("other", "r", "run-8", None));
        assert_eq!(e.writers.len(), 2);
        let seeded = e.writers.iter().find(|w| w.pipeline == "orders").unwrap();
        assert_eq!(
            seeded.runs, 1,
            "the top-level run count is the edge's, not this writer's"
        );
        assert!(seeded.approx);
        assert_eq!(seeded.last_run_id, "run-7");
        assert!(
            seeded.column_lineage.is_some(),
            "the top-level facet seeds it"
        );
    }

    /// New -> old (writes the top-level fields, drops `writers`) -> new: the
    /// old release's writer is re-seeded from the top level (S2).
    #[test]
    fn a_write_by_an_older_release_in_between_is_reconciled() {
        let e1 = fold(None, &update_by("pa", "r", "ra1", None));
        let e1 = fold(Some(&e1), &update_by("pb", "r", "rb1", None));
        // An older release folds a run of pb: top-level moves, `writers` is dropped.
        let mut old = e1.clone();
        old.writers.clear();
        old.runs += 1;
        old.last_run_id = "rb2-old".into();
        let e3 = fold(Some(&old), &update_by("pb", "r", "rb3", None));
        let pb = e3.writers.iter().find(|w| w.pipeline == "pb").unwrap();
        assert_eq!(pb.last_run_id, "rb3");
        assert!(pb.approx, "its count was rebuilt from the top level");
        assert_eq!(e3.runs, 4);
    }

    #[test]
    fn a_writers_body_is_read_by_an_older_release_shape() {
        // The old struct had no `deny_unknown_fields`: the new body parses as
        // a plain object with the old keys present.
        let e = fold(None, &update_by("pa", "r", "ra1", None));
        let v = serde_json::to_value(&e).unwrap();
        for key in [
            "src_id",
            "dst_id",
            "pipeline",
            "row",
            "runs",
            "last_records",
        ] {
            assert!(v.get(key).is_some(), "{key}");
        }
    }

    fn big_facet(columns: usize) -> Value {
        let fields: serde_json::Map<String, Value> = (0..columns)
            .map(|i| (format!("column_{i}"), json!([format!("source_column_{i}")])))
            .collect();
        json!({ "fields": fields })
    }

    /// Many writers with large facets stay inside the byte budget; facet-less
    /// writers go first and evicted names are kept (R231, R2-1).
    #[test]
    fn writers_stay_inside_the_byte_budget_and_evicted_names_are_kept() {
        let mut e = fold(None, &update_by("plain", "r", "p1", None));
        for i in 0..40 {
            let u = update_by(
                &format!("big{i}"),
                "r",
                &format!("b{i}"),
                Some(big_facet(500)),
            );
            e = fold(Some(&e), &u);
        }
        let bytes = serde_json::to_vec(&e.writers).unwrap().len();
        assert!(bytes <= EDGE_WRITERS_BUDGET_BYTES, "{bytes}");
        assert!(e.writers_evicted > 0);
        assert!(
            e.evicted_writers.iter().any(|w| w.pipeline == "plain"),
            "the facet-less writer is evicted first: {:?}",
            e.evicted_writers
        );
        assert!(
            e.writers.iter().any(|w| w.pipeline == "big39"),
            "the writer just updated is never evicted"
        );
        assert!(e.may_have_evicted("plain", "r"));
        assert!(!e.may_have_evicted("big39", "r"));
    }

    /// A single facet over the budget is stored opaque (R3-3).
    #[test]
    fn an_oversize_facet_is_stored_opaque() {
        let u = update_by("huge", "r", "h1", Some(big_facet(20_000)));
        let e = fold(None, &u);
        let w = &e.writers[0];
        assert!(w.column_lineage.is_none());
        assert!(w.facet_oversize);
        assert!(
            e.column_lineage.is_none(),
            "the top-level copy goes opaque too"
        );
        assert!(serde_json::to_vec(&e).unwrap().len() < EDGE_WRITERS_BUDGET_BYTES);
    }

    /// A lone writer whose facet fits the budget once but not twice (the entry
    /// and the edge's latest-writer copy) is still brought inside it.
    #[test]
    fn a_lone_facet_counted_twice_is_kept_inside_the_budget() {
        let facet = big_facet(4_000);
        let once = serde_json::to_vec(&facet).unwrap().len();
        assert!(
            once < EDGE_WRITERS_BUDGET_BYTES && once * 2 > EDGE_WRITERS_BUDGET_BYTES,
            "fixture sits between half the budget and the budget: {once}"
        );
        let e = fold(None, &update_by("solo", "r", "s1", Some(facet)));
        assert!(e.writers[0].facet_oversize);
        assert!(e.writers[0].column_lineage.is_none());
        assert!(e.column_lineage.is_none());
        assert!(writers_bytes(&e) <= EDGE_WRITERS_BUDGET_BYTES);
    }

    /// More than the name cap evicted: any writer may have been (R3-4).
    #[test]
    fn evicted_name_overflow_is_flagged() {
        let mut e = fold(None, &update_by("w0", "r", "x0", Some(big_facet(600))));
        for i in 1..320 {
            e = fold(
                Some(&e),
                &update_by(
                    &format!("w{i}"),
                    "r",
                    &format!("x{i}"),
                    Some(big_facet(600)),
                ),
            );
        }
        assert!(e.evicted_writers.len() <= EDGE_EVICTED_CAP);
        assert!(e.evicted_overflow);
        assert!(
            e.may_have_evicted("never-seen", "r"),
            "overflow: any writer may be gone"
        );
    }

    /// External views never carry a writer's facet (R2-3); `approx` stays (R3-6).
    #[test]
    fn the_external_view_strips_writer_facets() {
        let a = update_by("pa", "r", "ra1", Some(json!({"fields": {"x": ["x"]}})));
        let mut e = fold(None, &a);
        e.writers[0].approx = true;
        let ext = e.clone().externally_visible();
        let v = serde_json::to_value(&ext).unwrap();
        assert!(v["writers"][0].get("column_lineage").is_none(), "{v}");
        assert_eq!(v["writers"][0]["approx"], json!(true));
        assert_eq!(v["writers"][0]["pipeline"], json!("pa"));
        assert!(
            e.writers[0].column_lineage.is_some(),
            "the full copy is untouched"
        );
    }

    #[test]
    fn canonical_schema_drops_unknown_array_items_but_not_a_column_named_items() {
        let old = json!({"type":"object","properties":{"tags":{"type":"array","items":{}}}});
        let new = json!({"type":"object","properties":{"tags":{"type":"array"}}});
        assert_eq!(canonical_schema_hash(&old), canonical_schema_hash(&new));
        // A column literally named `items` of unknown type is a column.
        let with_col = json!({"type":"object","properties":{"items":{}}});
        let without = json!({"type":"object","properties":{}});
        assert_ne!(
            canonical_schema_hash(&with_col),
            canonical_schema_hash(&without)
        );
        // An array with a known element type keeps it.
        let known = json!({"type":"array","items":{"type":"integer"}});
        assert_eq!(canonicalise(&known), known);
        // A nullable array is still an array node.
        let nullable = json!({"type":["array","null"],"items":{}});
        assert_eq!(canonicalise(&nullable), json!({"type":["array","null"]}));
    }

    /// A schema stored with `items: {}` by the previous release does not mint
    /// a version when the same shape is observed without it (R553).
    #[test]
    fn an_old_shaped_stored_schema_does_not_mint_a_version() {
        let stored: CatalogDataset = serde_json::from_str(include_str!(
            "../../../tests/fixtures/catalog/dataset-items-empty.json"
        ))
        .unwrap();
        let new_shape =
            json!({"type":"object","properties":{"id":{"type":"integer"},"tags":{"type":"array"}}});
        let o = obs(
            "file:///events.jsonl",
            DatasetRole::Sink,
            Some(new_shape),
            4,
        );
        let (ds, version) =
            apply_observation(Some(&stored), &o, "run-4", "events", "default", Utc::now());
        assert!(version.is_none(), "canonical-equal: no new version");
        assert_eq!(ds.schema_versions, 1);
        assert_eq!(
            ds.current_schema, stored.current_schema,
            "the first-seen text is kept"
        );
        // A real change still versions, with a diff.
        let changed = json!({"type":"object","properties":{"id":{"type":"integer"},"tags":{"type":"array"},"extra":{"type":"string"}}});
        let o = obs("file:///events.jsonl", DatasetRole::Sink, Some(changed), 4);
        let (ds, version) =
            apply_observation(Some(&stored), &o, "run-5", "events", "default", Utc::now());
        assert_eq!(ds.schema_versions, 2);
        assert!(version.unwrap().diff.is_some());
    }

    /// A run that sampled only empty objects versions the empty schema with
    /// every column removed (R554).
    #[test]
    fn an_empty_object_observation_records_everything_removed() {
        let before = obs("x://1", DatasetRole::Sink, Some(schema_a()), 3);
        let (ds, _) = apply_observation(None, &before, "r1", "p", "default", Utc::now());
        let empty = json!({"type": "object", "properties": {}});
        let o = obs("x://1", DatasetRole::Sink, Some(empty), 3);
        let (ds2, version) = apply_observation(Some(&ds), &o, "r2", "p", "default", Utc::now());
        assert_eq!(ds2.schema_versions, 2);
        let diff = version.unwrap().diff.unwrap();
        assert_eq!(diff["removed"].as_array().unwrap().len(), 2, "{diff}");
    }

    fn ds(id_uri: &str, kind: &str, last_seen: DateTime<Utc>) -> CatalogDataset {
        CatalogDataset {
            id: dataset_id(id_uri),
            uri: id_uri.into(),
            kind: kind.into(),
            roles: vec!["source".into()],
            first_seen: last_seen,
            last_seen,
            last_success: last_seen,
            last_run_id: "r".into(),
            pipeline: "p".into(),
            last_records: 0,
            total_records: 0,
            runs: 1,
            schema_versions: 0,
            current_schema: None,
            current_schema_hash: None,
            owners: Vec::new(),
            consumers: Vec::new(),
        }
    }

    #[test]
    fn filter_datasets_filters_orders_and_paginates() {
        let t0 = Utc::now();
        let all = vec![
            ds("csv://a", "csv", t0),
            ds("csv://b", "csv", t0 + chrono::Duration::seconds(1)),
            ds(
                "postgres://h/db",
                "postgres",
                t0 + chrono::Duration::seconds(2),
            ),
        ];
        // Kind filter.
        let page = filter_datasets(
            all.clone(),
            &CatalogListFilter {
                kind: Some("postgres".into()),
                limit: 10,
                ..Default::default()
            },
        );
        assert_eq!(page.datasets.len(), 1);
        assert_eq!(page.datasets[0].kind, "postgres");
        // Substring filter, case-insensitive.
        let page = filter_datasets(
            all.clone(),
            &CatalogListFilter {
                q: Some("CSV://".into()),
                limit: 10,
                ..Default::default()
            },
        );
        assert_eq!(page.datasets.len(), 2);
        assert_eq!(page.total, Some(2));
        // Newest-first + pagination.
        let page = filter_datasets(
            all.clone(),
            &CatalogListFilter {
                limit: 2,
                ..Default::default()
            },
        );
        assert_eq!(page.datasets[0].kind, "postgres");
        assert_eq!(page.total, Some(3));
        let cursor = page.next_cursor.expect("3 rows, page of 2");
        let page2 = filter_datasets(
            all,
            &CatalogListFilter {
                limit: 2,
                cursor: Some(cursor),
                ..Default::default()
            },
        );
        assert_eq!(page2.datasets.len(), 1);
        assert!(page2.next_cursor.is_none());
        assert_eq!(page2.total, None, "only the first page counts");
    }

    #[test]
    fn the_cursor_survives_rows_that_move_between_pages() {
        let t0 = Utc::now();
        let mut all = vec![
            ds("csv://a", "csv", t0),
            ds("csv://b", "csv", t0 + chrono::Duration::seconds(1)),
            ds("csv://c", "csv", t0 + chrono::Duration::seconds(2)),
        ];
        let page = filter_datasets(
            all.clone(),
            &CatalogListFilter {
                limit: 1,
                ..Default::default()
            },
        );
        let cursor = page.next_cursor.unwrap();
        assert!(cursor.contains('~'), "{cursor}");
        // `b` runs again and jumps to the top; the next page still continues
        // after `c` instead of repeating or skipping.
        all[1].last_seen = t0 + chrono::Duration::seconds(5);
        let next = filter_datasets(
            all.clone(),
            &CatalogListFilter {
                limit: 5,
                cursor: Some(cursor),
                ..Default::default()
            },
        );
        let ids: Vec<_> = next.datasets.iter().map(|d| d.id.clone()).collect();
        assert_eq!(ids, vec![dataset_id("csv://a")]);
        // A legacy bare-id cursor still positions; an unknown one ends the list.
        let legacy = filter_datasets(
            all.clone(),
            &CatalogListFilter {
                limit: 5,
                cursor: Some(all[2].id.clone()),
                ..Default::default()
            },
        );
        assert_eq!(legacy.datasets.len(), 1);
        let unknown = filter_datasets(
            all,
            &CatalogListFilter {
                limit: 5,
                cursor: Some("nope".into()),
                ..Default::default()
            },
        );
        assert!(unknown.datasets.is_empty());
        assert!(decode_cursor("2026-01-01T00:00:00Z").is_none());
    }

    fn edge(src: &str, dst: &str) -> CatalogLineageEdge {
        {
            let u = update(src, dst, 1);
            let src_obs = u.sources[0].clone();
            apply_edge(None, &u, &src_obs)
        }
    }

    #[test]
    fn lineage_slice_respects_root_and_depth() {
        // a → b → c → d, plus x → y off to the side.
        let edges = vec![
            edge("a", "b"),
            edge("b", "c"),
            edge("c", "d"),
            edge("x", "y"),
        ];
        let all = lineage_slice(edges.clone(), None, 5);
        assert_eq!(all.len(), 4, "no root returns everything");

        let b = dataset_id("b");
        // Depth 1 from b: edges touching b only.
        let d1 = lineage_slice(edges.clone(), Some(&b), 1);
        assert_eq!(d1.len(), 2);
        // Depth 2 from b: reaches c→d too, never x→y.
        let d2 = lineage_slice(edges.clone(), Some(&b), 2);
        assert_eq!(d2.len(), 3);
        assert!(d2.iter().all(|e| e.src_uri != "x"));
        // Unknown root: nothing.
        assert!(lineage_slice(edges, Some("nope"), 3).is_empty());
    }

    fn consumer(name: &str) -> CatalogConsumer {
        CatalogConsumer {
            name: name.into(),
            kind: None,
            contact: None,
            columns: Vec::new(),
            registered_by: "t".into(),
            registered_at: DateTime::<Utc>::UNIX_EPOCH,
        }
    }

    #[test]
    fn annotation_caps_refuse_each_oversize_part() {
        let mut d = ds("s3://b/x", "s3", Utc::now());
        let too_many_owners = CatalogAnnotation {
            owners: Some((0..=MAX_OWNERS).map(|i| format!("o{i}")).collect()),
            ..Default::default()
        };
        assert!(apply_annotation_checked(&mut d, &too_many_owners).is_err());
        assert!(
            d.owners.is_empty(),
            "a refused merge leaves the record alone"
        );

        let long_owner = CatalogAnnotation {
            owners: Some(vec!["x".repeat(MAX_OWNER_LEN + 1)]),
            ..Default::default()
        };
        assert!(apply_annotation_checked(&mut d, &long_owner).is_err());

        let mut c = consumer(&"n".repeat(MAX_CONSUMER_NAME_LEN + 1));
        let ann = |c: CatalogConsumer| CatalogAnnotation {
            consumers: vec![c],
            ..Default::default()
        };
        assert!(apply_annotation_checked(&mut d, &ann(c.clone())).is_err());
        c = consumer("ok");
        c.kind = Some("k".repeat(MAX_CONSUMER_KIND_LEN + 1));
        assert!(apply_annotation_checked(&mut d, &ann(c.clone())).is_err());
        c.kind = None;
        c.contact = Some("c".repeat(MAX_CONSUMER_CONTACT_LEN + 1));
        assert!(apply_annotation_checked(&mut d, &ann(c.clone())).is_err());
        c.contact = None;
        c.columns = (0..=MAX_CONSUMER_COLUMNS)
            .map(|i| format!("c{i}"))
            .collect();
        assert!(apply_annotation_checked(&mut d, &ann(c.clone())).is_err());
        c.columns = vec!["z".repeat(MAX_CONSUMER_COLUMN_LEN + 1)];
        assert!(apply_annotation_checked(&mut d, &ann(c)).is_err());
        assert!(d.consumers.is_empty());
    }

    #[test]
    fn the_201st_consumer_is_refused_and_a_replace_can_shrink() {
        let mut d = ds("s3://b/y", "s3", Utc::now());
        d.consumers = (0..MAX_CONSUMERS)
            .map(|i| consumer(&format!("c{i}")))
            .collect();
        let extra = CatalogAnnotation {
            consumers: vec![consumer("one-more")],
            ..Default::default()
        };
        assert!(apply_annotation_checked(&mut d, &extra).is_err());
        let shrink = CatalogAnnotation {
            consumers: vec![consumer("only")],
            replace_consumers: true,
            ..Default::default()
        };
        apply_annotation_checked(&mut d, &shrink).unwrap();
        assert_eq!(d.consumers.len(), 1);
    }
}

#[cfg(test)]
mod multi_source_tests {
    use super::*;

    fn obs2(uri: &str, role: DatasetRole, records: u64) -> DatasetObservation {
        DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema: None,
            records,
        }
    }

    /// #459: a topology sink fed by a merge has several inputs. Each gets its own
    /// edge, and each edge reports **its own** source's contribution — repeating
    /// the sink total across edges would over-count the volume.
    #[test]
    fn a_merge_sink_yields_one_edge_per_input_with_its_own_volume() {
        let update = CatalogUpdate {
            run_id: "r1".into(),
            pipeline: "p".into(),
            row: "w".into(),
            recorded_at: Utc::now(),
            sources: vec![
                obs2("csv://a.csv", DatasetRole::Source, 4),
                obs2("csv://b.csv", DatasetRole::Source, 3),
            ],
            sink: obs2("jsonl://out.jsonl", DatasetRole::Sink, 7),
            column_lineage: None,
        };

        let a = apply_edge(None, &update, &update.sources[0]);
        let b = apply_edge(None, &update, &update.sources[1]);
        assert_eq!(a.src_uri, "csv://a.csv");
        assert_eq!(b.src_uri, "csv://b.csv");
        assert_eq!(a.dst_uri, "jsonl://out.jsonl");
        assert_eq!(a.dst_id, b.dst_id, "both edges land on the same sink");
        // Per-source volume, so a.last + b.last == the sink's 7 rather than 7 each.
        assert_eq!((a.last_records, b.last_records), (4, 3));
        assert_eq!(a.last_records + b.last_records, update.sink.records);
    }

    /// The single-source case is unchanged: the edge reports the sink's count,
    /// which is what every matrix pipeline records.
    #[test]
    fn a_single_source_edge_still_reports_the_sink_count() {
        let update = CatalogUpdate {
            run_id: "r1".into(),
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs2("csv://a.csv", DatasetRole::Source, 9)],
            sink: obs2("jsonl://out.jsonl", DatasetRole::Sink, 9),
            column_lineage: None,
        };
        let e = apply_edge(None, &update, &update.sources[0]);
        assert_eq!(e.last_records, 9);
    }
}

#[cfg(test)]
mod display_uri_tests {
    use super::*;

    /// #1168 CORE-S01: the stored uri uses the full redaction, the id is still
    /// derived from the identity text, so existing datasets keep their id.
    #[test]
    fn the_stored_uri_is_redacted_fully_and_the_id_is_stable() {
        let identity = "https://h/x?api.key=hunter2&page=2";
        assert!(!display_uri(identity).contains("hunter2"));
        assert!(display_uri(identity).contains("page=2"));
        // The id is a pure function of the identity text, as before.
        assert_eq!(dataset_id(identity), dataset_id(identity));
        assert_ne!(dataset_id(&display_uri(identity)), dataset_id(identity));
    }

    /// A re-observation replaces a stored uri that an older matcher left
    /// showing a secret; the id does not move.
    #[test]
    fn a_re_observation_heals_the_stored_uri() {
        let uri = "https://h/x?api.key=hunter2";
        let o = DatasetObservation {
            uri: uri.into(),
            kind: "rest".into(),
            role: DatasetRole::Source,
            schema: None,
            records: 1,
        };
        let now = Utc::now();
        let (first, _) = apply_observation(None, &o, "r1", "p", "default", now);
        let mut stale = first.clone();
        stale.uri = uri.into();
        let (healed, _) = apply_observation(Some(&stale), &o, "r2", "p", "default", now);
        assert!(!healed.uri.contains("hunter2"), "{}", healed.uri);
        assert_eq!(healed.id, first.id);
    }
}
