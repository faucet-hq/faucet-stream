//! Resolve a config into the rows whose state `faucet state` / `faucet status`
//! operate on: matrix rows (roots, children, products) or, in topology mode,
//! sink nodes — each with its state store spec and the facts about its sink.

use super::keys::{ClassifiedKey, classify};
use crate::config::{DlqSpec, PipelineConfig, StateStoreSpec};
use crate::error::{CliError, CliResult};
use crate::expand::{NodeRole, expand};
use serde::Serialize;
use serde_json::Value;

/// How a row runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RowRole {
    /// Runs once per pipeline run.
    Root,
    /// Runs once per parent record; its bookmarks are `{name}::{row}::{key}`.
    Child,
    /// Runs once per discovery tuple.
    Product,
    /// A topology sink node.
    TopologySink,
}

/// One row with everything the state/status tools need.
#[derive(Debug, Clone)]
pub struct RowTarget {
    pub id: String,
    pub role: RowRole,
    pub parent: Option<String>,
    pub state: Option<StateStoreSpec>,
    pub sink_kind: String,
    pub sink_config: Value,
    /// The source this row reads, as `(kind, config)` — `None` when it cannot
    /// be attributed to one (a multi-source graph).
    pub source: Option<(String, Value)>,
    pub dlq: Option<DlqSpec>,
    pub sla: Option<crate::sla::SlaSpec>,
    pub profiling: bool,
    /// The row commits a per-page watermark with its data (the
    /// atomic-watermark exactly-once mechanism).
    pub atomic_watermark: bool,
    pub overwrite: bool,
    pub(crate) legacy_state_ids: Vec<String>,
}

impl RowTarget {
    /// Whether the row keeps durable state between runs.
    pub fn durable(&self) -> bool {
        self.state.as_ref().is_some_and(|s| s.kind != "memory")
    }
}

/// A config resolved for the state/status tools.
#[derive(Debug, Clone)]
pub struct PipelineTarget {
    pub pipeline: String,
    pub topology: bool,
    /// Source nodes in a topology (1 for a matrix config).
    pub source_count: usize,
    /// The pipeline-level store (`pipeline.state`), where the pipeline markers
    /// (replication, backfill) live.
    pub state: Option<StateStoreSpec>,
    pub rows: Vec<RowTarget>,
}

fn is_overwrite(sink_config: &Value) -> bool {
    sink_config.get("write_mode").and_then(Value::as_str) == Some("overwrite")
}

impl PipelineTarget {
    /// Resolve `cfg` (named `pipeline`) into its rows.
    pub fn resolve(cfg: &PipelineConfig, pipeline: &str) -> CliResult<Self> {
        faucet_core::state::validate_state_key(pipeline).map_err(|e| {
            CliError::Config(format!("pipeline name '{pipeline}' cannot key state: {e}"))
        })?;
        if crate::topology::is_topology(cfg) {
            let atomic = cfg.delivery == faucet_core::DeliveryMode::ExactlyOnce;
            let source = crate::topology::single_source_node(cfg)?;
            let rows = crate::topology::sink_nodes(cfg)?
                .into_iter()
                .map(|(id, kind, config)| RowTarget {
                    atomic_watermark: atomic
                        && crate::registry::sink_capabilities(&kind, &config).idempotent_writes(),
                    overwrite: is_overwrite(&config),
                    id,
                    role: RowRole::TopologySink,
                    legacy_state_ids: Vec::new(),
                    parent: None,
                    state: cfg.pipeline.state.clone(),
                    sink_kind: kind,
                    sink_config: config,
                    source: source.clone(),
                    dlq: cfg.pipeline.dlq.clone(),
                    sla: cfg.sla.clone(),
                    profiling: cfg.profiling.is_some(),
                })
                .collect();
            return Ok(Self {
                pipeline: pipeline.to_string(),
                topology: true,
                source_count: crate::topology::source_node_count(cfg),
                state: cfg.pipeline.state.clone(),
                rows,
            });
        }
        let mut rows = Vec::new();
        // `state show|reset|set` and `status` read configs an earlier release
        // may have stored with an ignored `state.config` typo: warn, never refuse.
        for node in crate::expand::lenient_keys(|| expand(cfg))? {
            let (role, parent) = match &node.role {
                NodeRole::Root => (RowRole::Root, None),
                NodeRole::Child { parent_id, .. } => (RowRole::Child, Some(parent_id.clone())),
                NodeRole::Product { .. } => (RowRole::Product, None),
                NodeRole::Discovery { .. } => continue,
            };
            rows.push(RowTarget {
                atomic_watermark: node.delivery_guarantee
                    == faucet_core::DeliveryGuarantee::EffectivelyOnce(
                        faucet_core::EffectivelyOnceMechanism::AtomicWatermark,
                    ),
                overwrite: is_overwrite(&node.sink.config),
                sla: node.sla.clone().or_else(|| cfg.sla.clone()),
                profiling: node.profiling.is_some(),
                id: node.id,
                legacy_state_ids: if role == RowRole::Root {
                    node.legacy_state_ids
                } else {
                    Vec::new()
                },
                role,
                parent,
                state: node.state,
                sink_kind: node.sink.kind,
                sink_config: node.sink.config,
                source: Some((node.source.kind, node.source.config)),
                dlq: node.dlq,
            });
        }
        // `faucet mirror` runs the root as `cdc` after a one-time `snapshot`.
        if cfg.replication.is_some()
            && let Some(root) = rows.iter_mut().find(|r| r.role == RowRole::Root)
        {
            root.id = "cdc".to_string();
            root.legacy_state_ids.clear();
            let mut snapshot = root.clone();
            snapshot.id = "snapshot".to_string();
            snapshot.atomic_watermark = false;
            snapshot.source = cfg.replication.as_ref().map(|r| {
                (
                    r.snapshot.source.kind.clone(),
                    r.snapshot.source.config.clone(),
                )
            });
            rows.push(snapshot);
        }
        Ok(Self {
            pipeline: pipeline.to_string(),
            topology: false,
            source_count: 1,
            state: cfg.pipeline.state.clone(),
            rows,
        })
    }

    /// [`Self::resolve`], with a multi-table mirror's rows read from its
    /// marker: one row per table, keyed `{name}::{table id}` as the mirror
    /// keys them, in place of `cdc` / `snapshot`.
    pub async fn resolve_live(cfg: &PipelineConfig, pipeline: &str) -> CliResult<Self> {
        let mut target = Self::resolve(cfg, pipeline)?;
        let (Some(rep), Some(state)) = (cfg.replication.as_ref(), target.state.as_ref()) else {
            return Ok(target);
        };
        let Some(spec) = rep.tables.as_ref() else {
            return Ok(target);
        };
        let Some(template) = target.rows.iter().find(|r| r.id == "cdc").cloned() else {
            return Ok(target);
        };
        let store = crate::state::build_state_store(state).await?;
        let marker = match store
            .get(&crate::replication::state::marker_key(pipeline))
            .await?
        {
            Some(v) => crate::replication::multi_state::MirrorState::from_value(v)?,
            None => crate::replication::multi_state::MirrorState::new(chrono::Utc::now()),
        };
        target.rows.retain(|r| r.id != "cdc" && r.id != "snapshot");
        let sink_template = cfg
            .pipeline
            .sink
            .as_ref()
            .map(|s| s.config.clone())
            .unwrap_or(Value::Null);
        let upsert_capable = crate::registry::sink_kind_capabilities(&template.sink_kind)
            .supports_write_mode(faucet_core::WriteMode::Upsert);
        for (name, table) in &marker.tables {
            use crate::replication::tables;
            let descriptor =
                faucet_core::DatasetDescriptor::new(name.as_str(), "table", serde_json::json!({}))
                    .with_primary_key(table.key.clone());
            let sink_config = match tables::resolve(
                spec,
                &template.sink_kind,
                &sink_template,
                &serde_json::json!({}),
                upsert_capable,
                rep.per_table.get(name),
                &descriptor,
            ) {
                tables::Resolution::Mirror(plan) => plan.sink_config,
                tables::Resolution::Refused(_) => template.sink_config.clone(),
            };
            let source = template.source.as_ref().map(|(kind, base)| {
                (
                    kind.clone(),
                    tables::cdc_config_for(kind, base, std::slice::from_ref(name)),
                )
            });
            target.rows.push(RowTarget {
                id: if table.id.is_empty() {
                    tables::node_id(name)
                } else {
                    table.id.clone()
                },
                overwrite: is_overwrite(&sink_config),
                sink_config,
                source,
                ..template.clone()
            });
        }
        Ok(target)
    }

    /// The row named `id`, or an error listing the rows there are.
    pub fn row(&self, id: &str) -> CliResult<&RowTarget> {
        self.rows.iter().find(|r| r.id == id).ok_or_else(|| {
            CliError::Config(format!(
                "no row '{id}' in pipeline '{}' (rows: {})",
                self.pipeline,
                self.rows
                    .iter()
                    .map(|r| r.id.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        })
    }

    /// Rows selected by an optional `--row`.
    pub fn select(&self, row: Option<&str>) -> CliResult<Vec<&RowTarget>> {
        match row {
            Some(id) => Ok(vec![self.row(id)?]),
            None => Ok(self.rows.iter().collect()),
        }
    }

    pub(crate) fn key_classifier(&self) -> impl Fn(&str) -> Option<ClassifiedKey> {
        let partitions: std::collections::HashSet<&str> = self
            .rows
            .iter()
            .map(|row| row.id.as_str())
            .filter(|id| id.contains("::partition::"))
            .collect();
        let namespace = faucet_core::state::namespace_prefix(&self.pipeline);
        move |key| {
            if let Some(tail) = key.strip_prefix(&namespace)
                && let Some((row, rest)) = tail.split_once("::partition::")
                && !row.contains("::")
            {
                let chunk = rest.split("::").next().unwrap_or_default();
                let id = &tail[..row.len() + "::partition::".len() + chunk.len()];
                if partitions.contains(id) {
                    // Parse from the chunk so pipeline markers cannot shadow configured rows.
                    let chunk_namespace = &key[..namespace.len() + row.len() + "::partition".len()];
                    let mut classified = classify(chunk_namespace, key)?;
                    classified.row = Some(id.to_owned());
                    return Some(classified);
                }
            }
            classify(&self.pipeline, key)
        }
    }

    /// The invocation key of a row (`{name}::{row}`).
    pub fn base_key(&self, row: &str) -> String {
        faucet_core::StateKey::invocation(self.pipeline.as_str(), row).render()
    }
}

/// The pipeline name a CLI invocation keys state under: the config's `name`,
/// else the config file's stem (what `faucet run` uses).
pub fn cli_pipeline_name(cfg: &PipelineConfig, path: &std::path::Path) -> String {
    cfg.name.clone().unwrap_or_else(|| {
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("pipeline")
            .to_owned()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn parse(text: &str) -> PipelineConfig {
        PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap()
    }

    #[test]
    fn a_state_config_typo_does_not_stop_state_show_or_reset() {
        let cfg = parse(
            "version: 1\nname: orders\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n  state: { type: file, config: { path: ./s, encripton: { key: k } } }\n",
        );
        // `validate`, `register` and submit refuse the typo; this path reads a
        // config an earlier release stored, so it resolves and warns.
        assert!(crate::expand::expand(&cfg).is_err());
        let t = PipelineTarget::resolve(&cfg, "orders").unwrap();
        assert_eq!(t.rows.len(), 1);
    }

    #[test]
    fn resolves_matrix_rows_with_roles_and_facts() {
        let cfg = parse(
            r#"version: 1
name: orders
pipeline:
  source: { type: csv, config: { path: in.csv } }
  sink: { type: jsonl, config: { path: out.jsonl, append: true } }
  state: { type: file, config: { path: ./state } }
matrix:
  - id: parent
  - id: kid
    parent: parent
    parent_key: id
    sink: { config: { path: "k-${parent.id}.jsonl" } }
  - id: mem
    state: { type: memory, config: {} }
"#,
        );
        let t = PipelineTarget::resolve(&cfg, "orders").unwrap();
        assert!(!t.topology);
        assert_eq!(t.rows.len(), 3);
        let kid = t.row("kid").unwrap();
        assert_eq!(kid.role, RowRole::Child);
        assert_eq!(kid.parent.as_deref(), Some("parent"));
        assert!(t.row("parent").unwrap().durable());
        assert!(!t.row("mem").unwrap().durable());
        assert!(!t.row("parent").unwrap().atomic_watermark);
        assert_eq!(t.base_key("parent"), "orders::parent");
        let err = t.row("nope").unwrap_err().to_string();
        assert!(err.contains("rows: parent, mem, kid"), "{err}");
        assert_eq!(t.select(None).unwrap().len(), 3);
        assert_eq!(t.select(Some("mem")).unwrap().len(), 1);
    }

    #[test]
    fn resolves_topology_sink_nodes() {
        let cfg = parse(
            r#"version: 1
name: topo
pipeline:
  sources: { src: { type: csv, config: { path: in.csv } } }
  sinks:
    a: { type: jsonl, config: { path: a.jsonl } }
    b: { type: sqlite, config: { database_url: "sqlite://x.db", table_name: t, write_mode: overwrite } }
  state: { type: file, config: { path: ./state } }
  nodes:
    read: { kind: source, ref: src }
    fan: { kind: tee, fanout: 2 }
    left: { kind: sink, ref: a }
    right: { kind: sink, ref: b }
  edges:
    - { from: read, to: fan }
    - { from: fan, to: left }
    - { from: fan, to: right }
"#,
        );
        let t = PipelineTarget::resolve(&cfg, "topo").unwrap();
        assert!(t.topology);
        assert_eq!(t.source_count, 1);
        let ids: Vec<_> = t.rows.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, vec!["left", "right"]);
        assert_eq!(t.rows[0].role, RowRole::TopologySink);
        assert!(t.rows[1].overwrite);
        assert_eq!(t.rows[1].sink_kind, "sqlite");
        assert!(t.rows.iter().all(|r| !r.atomic_watermark));

        // Exactly-once marks the nodes whose sink keeps a watermark.
        let mut eo = cfg.clone();
        eo.delivery = faucet_core::DeliveryMode::ExactlyOnce;
        let t = PipelineTarget::resolve(&eo, "topo").unwrap();
        assert!(!t.rows[0].atomic_watermark, "jsonl keeps no watermark");
        assert_eq!(
            t.rows[1].atomic_watermark,
            crate::registry::sink_kind_capabilities("sqlite").idempotent_writes()
        );
    }

    #[test]
    fn mirror_configs_name_their_rows_like_the_orchestrator() {
        let cfg = parse(
            r#"version: 1
name: m
pipeline:
  source: { type: postgres-cdc, config: { connection_url: "postgres://u@h/d", slot_name: s, publication: p } }
  sink: { type: jsonl, config: { path: out.jsonl, append: true } }
  state: { type: file, config: { path: ./state } }
mirror:
  mode: snapshot_then_cdc
  snapshot:
    source: { type: postgres, config: { connection_url: "postgres://u@h/d", query: "SELECT 1" } }
"#,
        );
        let t = PipelineTarget::resolve(&cfg, "m").unwrap();
        let ids: Vec<_> = t.rows.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, vec!["cdc", "snapshot"]);
    }

    #[tokio::test]
    async fn a_multi_table_mirror_has_one_row_per_table() {
        let dir = tempfile::tempdir().unwrap();
        let text = format!(
            r#"version: 1
name: m
pipeline:
  source: {{ type: postgres-cdc, config: {{ connection_url: "postgres://u@h/d", slot_name: s, publication: p }} }}
  sink: {{ type: sqlite, config: {{ database_url: "sqlite://x.db", table_name: unused }} }}
  state: {{ type: file, config: {{ path: "{}" }} }}
mirror:
  mode: snapshot_then_cdc
  tables: {{ include: ["public.*"] }}
  snapshot:
    source: {{ type: postgres, config: {{ connection_url: "postgres://u@h/d", query: "SELECT 1" }} }}
"#,
            dir.path().display()
        );
        let cfg = parse(&text);
        let fresh = PipelineTarget::resolve_live(&cfg, "m").await.unwrap();
        assert!(fresh.rows.is_empty(), "no table mirrored yet");

        let store = crate::state::build_state_store(cfg.pipeline.state.as_ref().unwrap())
            .await
            .unwrap();
        let mut marker = crate::replication::multi_state::MirrorState::new(chrono::Utc::now());
        marker.tables.insert(
            "public.orders".into(),
            serde_json::from_value(serde_json::json!({
                "id": "public.orders", "phase": "active", "since": chrono::Utc::now(),
                "key": ["id"], "write_mode": "upsert"
            }))
            .unwrap(),
        );
        marker.tables.insert(
            "public.users".into(),
            serde_json::from_value(serde_json::json!({
                "phase": "pending", "since": chrono::Utc::now()
            }))
            .unwrap(),
        );
        store
            .put(
                &crate::replication::state::marker_key("m"),
                &marker.to_value().unwrap(),
            )
            .await
            .unwrap();
        let t = PipelineTarget::resolve_live(&cfg, "m").await.unwrap();
        let ids: Vec<_> = t.rows.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, vec!["public.orders", "public.users"]);
        let orders = t.row("public.orders").unwrap();
        assert_eq!(orders.sink_config["table_name"], "orders");
        assert_eq!(orders.sink_config["key"], serde_json::json!(["id"]));
        assert_eq!(t.base_key(&orders.id), "m::public.orders");
        assert_eq!(orders.source.as_ref().unwrap().0, "postgres-cdc");

        let single = parse(&text.replace("  tables: { include: [\"public.*\"] }\n", ""));
        let ids: Vec<_> = PipelineTarget::resolve_live(&single, "m")
            .await
            .unwrap()
            .rows
            .into_iter()
            .map(|r| r.id)
            .collect();
        assert_eq!(ids, vec!["cdc", "snapshot"]);
    }

    #[test]
    fn rejects_an_unkeyable_pipeline_name_and_names_from_the_file() {
        let cfg = parse(
            r#"version: 1
pipeline:
  source: { type: csv, config: { path: in.csv } }
  sink: { type: jsonl, config: { path: out.jsonl, append: true } }
"#,
        );
        assert!(PipelineTarget::resolve(&cfg, "bad name").is_err());
        assert_eq!(
            cli_pipeline_name(&cfg, Path::new("/x/orders.yaml")),
            "orders"
        );
        let named = parse(
            "version: 1\nname: n\npipeline:\n  source: { type: csv, config: { path: a } }\n  sink: { type: jsonl, config: { path: b } }\n",
        );
        assert_eq!(cli_pipeline_name(&named, Path::new("/x/orders.yaml")), "n");
    }
}
