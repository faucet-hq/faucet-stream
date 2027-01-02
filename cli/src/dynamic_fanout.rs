//! Run-time discovery-driven matrix fan-out (#647).
//!
//! A generic template can declare a discovery block with `fan_out: true` on its
//! source (a `discovery:` recipe or an `odata:` block) and **no** `matrix:`. At
//! run time — in both `faucet run` and `faucet serve` — [`resolve_dynamic_fanout`]
//! builds that source, calls [`Source::discover`](faucet_core::Source::discover),
//! and generates one matrix row per discovered dataset (each with its config
//! patch + a per-dataset sink `table_id`), *before* [`expand`](crate::expand).
//! So the object list is a trigger-time parameter and every object's fields are
//! resolved live — no pre-generated matrix, new fields picked up automatically.
//!
//! It is a run-time analogue of `faucet discover`: same descriptors → the same
//! rows, materialized in-memory instead of written to a file. A config with no
//! `fan_out` source is left untouched (this is a cheap no-op).

use crate::auth_catalog::AuthCatalog;
use crate::config::{ConnectorSpec, MatrixRow, PipelineConfig};
use crate::error::{CliError, CliResult};
use serde_json::{Value, json};

/// If a source template declares a discovery block with `fan_out: true`, discover
/// its datasets and replace `cfg.matrix` with one row per dataset. No-op otherwise.
pub async fn resolve_dynamic_fanout(cfg: &mut PipelineConfig, auth: &AuthCatalog) -> CliResult<()> {
    let Some((src_ref, spec)) = find_fanout_source(cfg)? else {
        return Ok(());
    };
    refuse_matrix(cfg, &src_ref)?;
    let source = crate::registry::build_source(&spec.kind, spec.config.clone(), auth, None)
        .await
        .map_err(|e| {
            CliError::Config(format!("dynamic fan-out: building source '{src_ref}': {e}"))
        })?;
    if !source.supports_discover() {
        return Err(CliError::Config(format!(
            "dynamic fan-out: source '{src_ref}' (kind '{}') does not support discovery — \
             remove `fan_out` or point it at a discoverable source",
            spec.kind
        )));
    }
    let mut descriptors = source
        .discover()
        .await
        .map_err(|e| CliError::Config(format!("dynamic fan-out: discovery failed: {e}")))?;
    if descriptors.is_empty() {
        return Err(CliError::Config(
            "dynamic fan-out: discovery returned no datasets (check the `discovery`/`odata` block)"
                .into(),
        ));
    }
    // Every dataset becomes a matrix row held in memory and expanded: the same
    // ceiling as a static product (#1190 CLI-RUN-L16), and a warning well
    // before it.
    check_fanout_size(descriptors.len(), &src_ref)?;
    descriptors.sort_by(|a, b| a.name.cmp(&b.name));
    let sink_ref = fanout_block(&spec)
        .and_then(|b| b.get("emit"))
        .and_then(|e| e.get("sink_ref"))
        .and_then(Value::as_str)
        .map(str::to_string);
    cfg.matrix = descriptors_to_rows(&descriptors, &src_ref, sink_ref.as_deref())?;
    tracing::info!(
        source = %src_ref,
        objects = cfg.matrix.len(),
        "dynamic fan-out: generated matrix from live discovery"
    );
    Ok(())
}

/// A fan-out above this many datasets logs a warning.
pub const FANOUT_WARN_DATASETS: usize = 1_000;

/// Refuse a discovery that found more datasets than
/// [`crate::discovery_matrix::MAX_MATRIX_PRODUCT`] rows, and warn above
/// [`FANOUT_WARN_DATASETS`].
fn check_fanout_size(found: usize, src_ref: &str) -> CliResult<()> {
    let limit = crate::discovery_matrix::MAX_MATRIX_PRODUCT;
    if found > limit {
        return Err(CliError::Config(format!(
            "dynamic fan-out: source '{src_ref}' found {found} datasets, above the limit \
             {limit}; narrow it with include/exclude"
        )));
    }
    if found > FANOUT_WARN_DATASETS {
        tracing::warn!(
            source = %src_ref,
            datasets = found,
            "dynamic fan-out found a large number of datasets; each becomes a matrix row"
        );
    }
    Ok(())
}

/// Whether the config generates its matrix by run-time discovery (refusing
/// an ambiguous or matrix-carrying one).
pub fn has_fanout_source(cfg: &PipelineConfig) -> CliResult<bool> {
    let found = find_fanout_source(cfg)?;
    if let Some((src_ref, _)) = &found {
        refuse_matrix(cfg, src_ref)?;
    }
    Ok(found.is_some())
}

fn refuse_matrix(cfg: &PipelineConfig, src_ref: &str) -> CliResult<()> {
    if cfg.matrix.is_empty() {
        return Ok(());
    }
    Err(CliError::Config(format!(
        "dynamic fan-out: source '{src_ref}' sets `fan_out: true` but the config also has a \
         `matrix:` ({} rows) the discovered rows would replace — remove one of them",
        cfg.matrix.len()
    )))
}

/// The block driving fan-out: **any** top-level connector-config block carrying
/// `fan_out: true`. Returned so the caller can read `emit.sink_ref` from the
/// same block that opted in.
///
/// The opt-in is the key, not the block's name (#654 M22). This used to scan a
/// closed `["discovery", "odata"]` list, so a third discovery-capable source
/// needed an edit in generic CLI machinery to be usable at all — a vendor-shaped
/// dependency with no vendor named. Blocks are visited in sorted order so the
/// choice is deterministic when a config opts in twice.
fn fanout_block(spec: &ConnectorSpec) -> Option<&Value> {
    let obj = spec.config.as_object()?;
    let mut keys: Vec<&String> = obj.keys().collect();
    keys.sort_unstable();
    keys.into_iter()
        .map(|k| &obj[k])
        .find(|block| block.get("fan_out").and_then(Value::as_bool) == Some(true))
}

/// Find a source template (named `sources.*`, or the singular `source`
/// registered as `default`) whose config opts into fan-out — any block with
/// `fan_out: true`.
pub(crate) fn find_fanout_source(
    cfg: &PipelineConfig,
) -> CliResult<Option<(String, ConnectorSpec)>> {
    let mut found: Vec<(String, ConnectorSpec)> = cfg
        .pipeline
        .sources
        .iter()
        .filter(|(_, spec)| fanout_block(spec).is_some())
        .map(|(name, spec)| (name.clone(), spec.clone()))
        .collect();
    if let Some(spec) = &cfg.pipeline.source
        && fanout_block(spec).is_some()
    {
        found.push(("default".to_string(), spec.clone()));
    }
    match found.len() {
        0 | 1 => Ok(found.pop()),
        _ => {
            let mut names: Vec<String> = found.into_iter().map(|(n, _)| n).collect();
            names.sort();
            Err(CliError::Config(format!(
                "dynamic fan-out: several sources set `fan_out: true` ({}) — only one source can \
                 drive the generated matrix",
                names.join(", ")
            )))
        }
    }
}

/// Turn discovery descriptors into matrix rows — the structured, in-memory twin
/// of `render_discovered_config`. Each row deep-merges the descriptor's
/// `config_patch` over the source template and its `sink_patch` over `sink_ref`.
fn descriptors_to_rows(
    descriptors: &[faucet_core::DatasetDescriptor],
    src_ref: &str,
    sink_ref: Option<&str>,
) -> CliResult<Vec<MatrixRow>> {
    let ids = crate::commands::discover::unique_row_ids(descriptors)?;
    let legacy = crate::commands::discover::legacy_row_ids(descriptors)?;
    let mut rows = Vec::with_capacity(descriptors.len());
    for ((d, id), old) in descriptors.iter().zip(&ids).zip(&legacy) {
        let mut row = json!({ "id": id, "source": { "config": d.config_patch } });
        if !old.is_empty() {
            row["legacy_state_ids"] = json!(old);
        }
        if src_ref != "default" {
            row["source"]["ref"] = json!(src_ref);
        }
        if sink_ref.is_some() || d.sink_patch.is_some() {
            let mut sink = json!({});
            if let Some(sr) = sink_ref {
                sink["ref"] = json!(sr);
            }
            if let Some(patch) = &d.sink_patch {
                sink["config"] = patch.clone();
            }
            row["sink"] = sink;
        }
        rows.push(serde_json::from_value::<MatrixRow>(row).map_err(|e| {
            CliError::Config(format!(
                "dynamic fan-out: could not build matrix row '{id}': {e}"
            ))
        })?);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::DatasetDescriptor;

    #[test]
    fn a_discovery_past_the_matrix_ceiling_is_refused_and_a_large_one_only_warns() {
        let limit = crate::discovery_matrix::MAX_MATRIX_PRODUCT;
        assert!(check_fanout_size(limit, "s").is_ok());
        assert!(check_fanout_size(FANOUT_WARN_DATASETS + 1, "s").is_ok());
        let err = check_fanout_size(limit + 1, "s").unwrap_err().to_string();
        assert!(
            err.contains("10001") || err.contains(&(limit + 1).to_string()),
            "{err}"
        );
        assert!(err.contains("include/exclude"), "{err}");
    }

    #[test]
    fn rows_carry_source_ref_config_and_sink_patch() {
        let ds = vec![
            DatasetDescriptor::new(
                "Account",
                "object",
                json!({"async_job": {"submit": {"json": {"query": "SELECT Id FROM Account"}}}}),
            )
            .with_sink_patch(json!({ "table_id": "account" })),
            DatasetDescriptor::new("Churn__c", "object", json!({"async_job": {}}))
                .with_sink_patch(json!({ "table_id": "churn_c" })),
        ];
        let rows = descriptors_to_rows(&ds, "default", Some("bigquery")).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].id.as_deref(), Some("Account"));
        assert!(
            rows[0]
                .legacy_state_ids
                .iter()
                .any(|id| id.starts_with("Account-"))
        );
        // default source template → no explicit ref
        let src = rows[0].source.as_ref().unwrap();
        assert!(src.r#ref.is_none());
        assert_eq!(
            src.config.as_ref().unwrap()["async_job"]["submit"]["json"]["query"],
            "SELECT Id FROM Account"
        );
        let sink = rows[0].sink.as_ref().unwrap();
        assert_eq!(sink.r#ref.as_deref(), Some("bigquery"));
        assert_eq!(sink.config.as_ref().unwrap()["table_id"], "account");
    }

    #[test]
    fn fanout_block_detects_discovery_and_odata() {
        let rec: ConnectorSpec = serde_json::from_value(json!({
            "type": "rest",
            "config": { "discovery": { "fan_out": true, "sink_ref": "bq" } }
        }))
        .unwrap();
        assert_eq!(
            fanout_block(&rec)
                .and_then(|b| b.get("sink_ref"))
                .and_then(Value::as_str),
            Some("bq")
        );

        let od: ConnectorSpec = serde_json::from_value(json!({
            "type": "rest",
            "config": { "odata": { "fan_out": true, "objects": "A,B", "table_prefix": "fno_" } }
        }))
        .unwrap();
        assert!(fanout_block(&od).is_some());

        // fan_out absent / false → not a fan-out source.
        let plain: ConnectorSpec = serde_json::from_value(json!({
            "type": "rest",
            "config": { "odata": { "entity": "Orders" } }
        }))
        .unwrap();
        assert!(fanout_block(&plain).is_none());
    }

    #[test]
    fn named_source_ref_is_set() {
        let ds = vec![DatasetDescriptor::new("Lead", "dataset", json!({}))];
        let rows = descriptors_to_rows(&ds, "api", None).unwrap();
        assert_eq!(
            rows[0].source.as_ref().unwrap().r#ref.as_deref(),
            Some("api")
        );
        assert!(rows[0].sink.is_none()); // no sink_ref, no sink_patch
    }

    fn catalog() -> crate::auth_catalog::AuthCatalog {
        crate::auth_catalog::build_auth_catalog(None).unwrap()
    }

    #[cfg(feature = "source-rest")]
    mod rest {
        use super::*;
        use wiremock::matchers::{method as m, path as wpath};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        /// A config whose single source template carries `source_config`.
        fn cfg_with_source(source_config: Value, named: bool) -> PipelineConfig {
            let src = json!({ "type": "rest", "config": source_config });
            let pipeline = if named {
                json!({
                    "sources": { "api": src },
                    "sink": { "type": "stdout", "config": {} }
                })
            } else {
                json!({
                    "source": src,
                    "sink": { "type": "stdout", "config": {} }
                })
            };
            serde_json::from_value(json!({ "version": 1, "name": "fo", "pipeline": pipeline }))
                .unwrap()
        }

        /// A `discovery:` recipe listing `objects` from `/objects`, emitting a
        /// per-dataset path + sink table_id. Built by serializing a real
        /// `RestStreamConfig` so every required connector field is present.
        fn recipe(base: &str, list_path: &str) -> Value {
            let mut cfg =
                serde_json::to_value(faucet_source_rest::RestStreamConfig::new(base, "/"))
                    .expect("rest config serializes");
            cfg["discovery"] = json!({
                "list": { "get": list_path, "items": "$.items[*]", "name": "$.name" },
                "emit": {
                    "config": { "path": "/${name_lower}" },
                    "table_id": "t_${name_snake}",
                    "sink_ref": "bq"
                },
                "fan_out": true
            });
            cfg
        }

        #[tokio::test]
        async fn no_fanout_source_is_a_no_op() {
            let plain = serde_json::to_value(faucet_source_rest::RestStreamConfig::new(
                "https://api.example.com",
                "/x",
            ))
            .unwrap();
            let mut cfg = cfg_with_source(plain, false);
            cfg.matrix = Vec::new();
            resolve_dynamic_fanout(&mut cfg, &catalog()).await.unwrap();
            assert!(cfg.matrix.is_empty(), "matrix untouched");
        }

        #[tokio::test]
        async fn generates_one_row_per_discovered_dataset() {
            let server = MockServer::start().await;
            Mock::given(m("GET"))
                .and(wpath("/objects"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "items": [{ "name": "Account" }, { "name": "Lead" }]
                })))
                .mount(&server)
                .await;

            // Named template → the generated rows carry an explicit `source.ref`.
            let mut cfg = cfg_with_source(recipe(&server.uri(), "/objects"), true);
            resolve_dynamic_fanout(&mut cfg, &catalog()).await.unwrap();
            assert_eq!(cfg.matrix.len(), 2);
            let row = &cfg.matrix[0];
            assert_eq!(row.id.as_deref(), Some("Account"));
            let src = row.source.as_ref().unwrap();
            assert_eq!(src.r#ref.as_deref(), Some("api"));
            assert_eq!(src.config.as_ref().unwrap()["path"], "/account");
            let sink = row.sink.as_ref().unwrap();
            assert_eq!(sink.r#ref.as_deref(), Some("bq"));
            assert_eq!(sink.config.as_ref().unwrap()["table_id"], "t_account");

            // Singular `pipeline.source` → registered as `default`, so no ref.
            let mut cfg = cfg_with_source(recipe(&server.uri(), "/objects"), false);
            resolve_dynamic_fanout(&mut cfg, &catalog()).await.unwrap();
            assert_eq!(cfg.matrix.len(), 2);
            assert!(cfg.matrix[0].source.as_ref().unwrap().r#ref.is_none());
        }

        /// Rows come out in name order whatever the listing order, a fan-out
        /// config with a `matrix:` or two opting-in sources is refused (#789 CLI-30).
        #[tokio::test]
        async fn rows_are_name_ordered_and_ambiguous_configs_are_refused() {
            let server = MockServer::start().await;
            Mock::given(m("GET"))
                .and(wpath("/objects"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "items": [{ "name": "Lead" }, { "name": "Account" }]
                })))
                .mount(&server)
                .await;
            let mut cfg = cfg_with_source(recipe(&server.uri(), "/objects"), false);
            assert!(has_fanout_source(&cfg).unwrap());
            resolve_dynamic_fanout(&mut cfg, &catalog()).await.unwrap();
            let ids: Vec<_> = cfg.matrix.iter().map(|r| r.id.clone().unwrap()).collect();
            assert_eq!(ids, ["Account", "Lead"]);

            let err = resolve_dynamic_fanout(&mut cfg, &catalog())
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("also has a `matrix:`"), "{err}");
            assert!(has_fanout_source(&cfg).is_err());

            let mut two = cfg_with_source(recipe(&server.uri(), "/objects"), true);
            two.pipeline.source = two.pipeline.sources.get("api").cloned();
            let err = has_fanout_source(&two).unwrap_err().to_string();
            assert!(
                err.contains("several sources set `fan_out: true` (api, default)"),
                "{err}"
            );

            let plain = cfg_with_source(json!({}), false);
            assert!(!has_fanout_source(&plain).unwrap());
        }

        #[tokio::test]
        async fn discovery_returning_no_datasets_is_an_error() {
            let server = MockServer::start().await;
            Mock::given(m("GET"))
                .and(wpath("/objects"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "items": [] })))
                .mount(&server)
                .await;
            let mut cfg = cfg_with_source(recipe(&server.uri(), "/objects"), false);
            let err = resolve_dynamic_fanout(&mut cfg, &catalog())
                .await
                .expect_err("an empty fan-out would silently sync nothing");
            assert!(err.to_string().contains("returned no datasets"), "{err}");
        }

        #[tokio::test]
        async fn discovery_failure_is_surfaced_with_context() {
            let server = MockServer::start().await;
            Mock::given(m("GET"))
                .and(wpath("/objects"))
                .respond_with(ResponseTemplate::new(500))
                .mount(&server)
                .await;
            let mut cfg = cfg_with_source(recipe(&server.uri(), "/objects"), false);
            let err = resolve_dynamic_fanout(&mut cfg, &catalog())
                .await
                .expect_err("a 500 on the listing must fail the run");
            assert!(err.to_string().contains("discovery failed"), "{err}");
        }
    }

    #[tokio::test]
    async fn a_source_kind_that_cannot_discover_is_rejected() {
        // `csv` has no discovery support; the fan-out opt-in lives in a block
        // it ignores, so the error must name the kind rather than silently
        // running a single un-fanned-out invocation.
        let src = json!({
            "type": "csv",
            "config": { "path": "/tmp/x.csv", "odata": { "fan_out": true } }
        });
        let cfg_json = json!({
            "version": 1,
            "pipeline": { "source": src, "sink": { "type": "stdout", "config": {} } }
        });
        let mut cfg: PipelineConfig = serde_json::from_value(cfg_json).unwrap();
        let err = resolve_dynamic_fanout(&mut cfg, &catalog())
            .await
            .expect_err("csv cannot fan out");
        let msg = err.to_string();
        assert!(msg.contains("dynamic fan-out"), "{msg}");
    }
}
