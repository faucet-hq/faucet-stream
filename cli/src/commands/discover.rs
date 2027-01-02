//! `faucet discover` — connect to a config's source, enumerate the datasets
//! living behind it (tables / collections / indices / prefixes), and emit a
//! ready-to-run config with one matrix row per dataset (#211).
//!
//! The generated document is the **raw composed** input config (so `${env:…}`
//! and secrets-manager directives are echoed verbatim, never their resolved
//! values) with the `matrix:` block replaced by one row per discovered
//! dataset. Each row deep-merges the dataset's
//! [`config_patch`](faucet_core::DatasetDescriptor::config_patch) over the
//! connection config.

use crate::cli::DiscoverArgs;
use crate::config::{ConnectorSpec, PipelineConfig, PipelineSpec};
use crate::error::{CliError, CliResult};
use faucet_core::DatasetDescriptor;
use serde_json::{Value, json};

/// Execute the `discover` subcommand.
pub async fn run(args: DiscoverArgs) -> CliResult<()> {
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;
    let profile = crate::env_loader::effective_profile(args.profile.as_deref());
    let path = match args.config {
        Some(p) => p,
        None => crate::env_loader::discover_config_path(&cwd).ok_or(CliError::NoConfigOrFromEnv)?,
    };

    // Interpolated + secrets-resolved config: used to CONNECT.
    let cfg =
        PipelineConfig::from_path_async_with(&path, profile.as_deref(), &args.params.inputs()?)
            .await?;
    // Raw composed text (extends/!include/profile folded, `${…}` untouched):
    // used to ECHO the connection config without leaking resolved secrets.
    let raw_composed = crate::compose::compose(&path, profile.as_deref())?;

    let template = args.source.as_deref().unwrap_or("default");
    let spec = select_source_template(&cfg.pipeline, template)?;

    let auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())?;
    // `${now.*}` in the connection config resolves to the current instant, as
    // it does for a run (#1190 GAP1-L4); the echoed config stays raw.
    let mut connect_cfg = spec.config.clone();
    crate::executor::resolve_now_inplace(&mut connect_cfg, chrono::Utc::now().fixed_offset())?;
    let source = crate::registry::build_source(&spec.kind, connect_cfg, &auth, None).await?;
    if !source.supports_discover() {
        return Err(CliError::Config(format!(
            "source '{}' does not support dataset discovery — discovery is available for \
             catalog-backed sources (postgres, mysql, mssql, sqlite, mongodb, elasticsearch, \
             bigquery, snowflake, spanner, s3, gcs, iceberg, dynamodb), the `file` source, and \
             for `rest` sources \
             with a `discovery:` recipe (config-driven API calls) or an `odata:` block (via \
             OData `$metadata`)",
            spec.kind
        )));
    }

    let datasets = source.discover().await.map_err(|e| {
        CliError::Config(format!(
            "discovery against source '{}' failed: {e}",
            spec.kind
        ))
    })?;
    let total = datasets.len();
    let datasets = filter_datasets(datasets, &args.include, &args.exclude);
    if datasets.is_empty() {
        return Err(CliError::Config(format!(
            "discovery found no datasets{} (source '{}' reported {total} before filtering)",
            if args.include.is_empty() && args.exclude.is_empty() {
                ""
            } else {
                " matching the --include/--exclude filters"
            },
            spec.kind
        )));
    }

    if args.json {
        let out = json!({ "source": spec.kind, "datasets": datasets });
        println!(
            "{}",
            serde_json::to_string_pretty(&out)
                .map_err(|e| CliError::Internal(format!("json render: {e}")))?
        );
        return Ok(());
    }

    let doc = render_discovered_config(&raw_composed, template, args.sink.as_deref(), &datasets)?;

    // Guard: the emitted document must itself load + expand. Configs holding
    // secrets-manager directives can't be re-verified offline — warn, don't fail.
    if let Err(e) = PipelineConfig::from_text(&doc, &path).and_then(|c| {
        crate::dynamic_fanout::has_fanout_source(&c)?;
        crate::expand::expand(&c).map(|_| ())
    }) {
        tracing::warn!(error = %e, "generated config failed offline re-validation — review it before running");
    }

    match args.output {
        Some(out) => {
            if out.exists() && !args.force {
                return Err(CliError::Config(format!(
                    "output file {} already exists — pass --force to overwrite",
                    out.display()
                )));
            }
            std::fs::write(&out, &doc)?;
            eprintln!(
                "wrote {} ({} dataset{} from '{}' source)",
                out.display(),
                datasets.len(),
                if datasets.len() == 1 { "" } else { "s" },
                spec.kind
            );
        }
        None => print!("{doc}"),
    }
    Ok(())
}

/// Resolve the source template to introspect: the named entry in
/// `pipeline.sources`, or the legacy singular `pipeline.source` (which
/// registers as `default`).
fn select_source_template<'a>(
    pipeline: &'a PipelineSpec,
    name: &str,
) -> CliResult<&'a ConnectorSpec> {
    if let Some(spec) = pipeline.sources.get(name) {
        return Ok(spec);
    }
    if name == "default"
        && let Some(spec) = pipeline.source.as_ref()
    {
        return Ok(spec);
    }
    let mut available: Vec<&str> = pipeline.sources.keys().map(String::as_str).collect();
    if pipeline.source.is_some() {
        available.push("default");
    }
    available.sort_unstable();
    Err(CliError::Config(format!(
        "no source template named '{name}' — available: {}",
        if available.is_empty() {
            "none (the config has no `pipeline.source` or `pipeline.sources`)".to_string()
        } else {
            available.join(", ")
        }
    )))
}

/// Simple `*`-wildcard glob match (case-sensitive). `*` matches any run of
/// characters, including none; every other character matches literally.
fn glob_match(pattern: &str, name: &str) -> bool {
    // Dynamic-programming over the pattern segments split by '*': the name
    // must start with the first segment, end with the last, and contain the
    // middle segments in order.
    let segments: Vec<&str> = pattern.split('*').collect();
    if segments.len() == 1 {
        return pattern == name;
    }
    let mut rest = name;
    for (i, seg) in segments.iter().enumerate() {
        if seg.is_empty() {
            continue;
        }
        if i == 0 {
            match rest.strip_prefix(seg) {
                Some(r) => rest = r,
                None => return false,
            }
        } else if i == segments.len() - 1 {
            return rest.ends_with(seg) && rest.len() >= seg.len();
        } else {
            match rest.find(seg) {
                Some(pos) => rest = &rest[pos + seg.len()..],
                None => return false,
            }
        }
    }
    true
}

/// Apply `--include` / `--exclude` glob filters to the discovered datasets.
/// No `--include` patterns = include everything; any matching `--exclude`
/// pattern removes a dataset.
fn filter_datasets(
    datasets: Vec<DatasetDescriptor>,
    include: &[String],
    exclude: &[String],
) -> Vec<DatasetDescriptor> {
    datasets
        .into_iter()
        .filter(|d| {
            let included = include.is_empty() || include.iter().any(|p| glob_match(p, &d.name));
            let excluded = exclude.iter().any(|p| glob_match(p, &d.name));
            included && !excluded
        })
        .collect()
}

/// Sanitize a dataset name into a matrix row id: `[A-Za-z0-9_-]` only, other
/// runs collapsed to a single `_`. Never empty.
fn sanitize_row_id(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut last_was_sep = false;
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
            out.push(c);
            last_was_sep = false;
        } else if !last_was_sep && !out.is_empty() {
            out.push('_');
            last_was_sep = true;
        }
    }
    let trimmed = out.trim_matches('_').to_string();
    if trimmed.is_empty() {
        "dataset".to_string()
    } else {
        trimmed
    }
}

/// Assign each dataset a row id: its state key, and `${id}` in sink path
/// templates, so it depends only on the dataset's own name, never on listing
/// order, on which other datasets exist, or on a patch that may change between
/// runs (#862 L-040).
///
/// A dataset whose name is already a valid, unreserved row id keeps it (the
/// plain ids earlier releases assigned); any other gets its sanitized name plus
/// a `-<hash>` of its full name. Only datasets listed under one identical name
/// also hash their config patch. Two entries that still land on one id are
/// refused rather than silently renumbered, because a renumbered row would
/// move to another dataset's bookmark.
pub(crate) fn unique_row_ids(datasets: &[DatasetDescriptor]) -> CliResult<Vec<String>> {
    use std::collections::{HashMap, HashSet};
    let mut name_count: HashMap<&str, usize> = HashMap::new();
    for d in datasets {
        *name_count.entry(d.name.as_str()).or_default() += 1;
    }
    let mut seen: HashSet<String> = HashSet::new();
    datasets
        .iter()
        .map(|d| {
            let base = sanitize_row_id(&d.name);
            let duplicate = name_count[d.name.as_str()] > 1;
            let reserved = crate::expand::RESERVED_IDS.contains(&base.as_str());
            let id = if d.name == base && !reserved && !duplicate {
                base
            } else {
                let mut material = d.name.clone();
                if duplicate {
                    material.push('\0');
                    // Canonical, so the id never depends on key order.
                    material.push_str(&faucet_core::util::canonical_json(&d.config_patch));
                }
                format!("{base}-{:08x}", fnv1a(&material) as u32)
            };
            if !seen.insert(id.clone()) {
                return Err(CliError::Config(format!(
                    "discovery returned duplicate row identity '{id}'"
                )));
            }
            Ok(id)
        })
        .collect()
}

/// The ids earlier releases assigned each dataset, for the ones whose id
/// differs now, so their bookmarks are adopted (`legacy_state_ids`): the plain
/// sanitized name releases before #862 L-040 used (kept unless another dataset
/// shared it), and the `<name>-<16 hex>` digest of name, kind and both patches
/// the Batch 2 build briefly used. An id two datasets would claim is dropped:
/// adopting it could hand one dataset another's bookmark.
pub(crate) fn legacy_row_ids(datasets: &[DatasetDescriptor]) -> CliResult<Vec<Vec<String>>> {
    use std::collections::{HashMap, HashSet};
    let current = unique_row_ids(datasets)?;
    let current_set: HashSet<&str> = current.iter().map(String::as_str).collect();
    let mut base_count: HashMap<String, usize> = HashMap::new();
    let mut name_count: HashMap<&str, usize> = HashMap::new();
    for d in datasets {
        *base_count.entry(sanitize_row_id(&d.name)).or_default() += 1;
        *name_count.entry(d.name.as_str()).or_default() += 1;
    }
    let candidates: Vec<Vec<String>> = datasets
        .iter()
        .zip(&current)
        .map(|(d, now)| {
            let base = sanitize_row_id(&d.name);
            let reserved = crate::expand::RESERVED_IDS.contains(&base.as_str())
                || d.name.chars().all(|c| !c.is_ascii_alphanumeric());
            let exact = d.name == base && name_count[d.name.as_str()] == 1;
            let mut out = Vec::new();
            if !reserved && (base_count[&base] == 1 || exact) {
                out.push(base.clone());
            }
            let material = faucet_core::util::canonical_json(&json!([
                d.name,
                d.kind,
                d.config_patch,
                d.sink_patch,
            ]));
            out.push(format!("{base}-{:016x}", fnv1a(&material)));
            // The id this build gave datasets listed under one identical name
            // before the patch was hashed in canonical form.
            if name_count[d.name.as_str()] > 1 {
                let material = format!("{}\0{}", d.name, d.config_patch);
                out.push(format!("{base}-{:08x}", fnv1a(&material) as u32));
            }
            out.retain(|id| id != now && !current_set.contains(id.as_str()));
            out.dedup();
            out
        })
        .collect();
    let mut claims: HashMap<&str, usize> = HashMap::new();
    for id in candidates.iter().flatten() {
        *claims.entry(id.as_str()).or_default() += 1;
    }
    Ok(candidates
        .iter()
        .map(|ids| {
            ids.iter()
                .filter(|id| claims[id.as_str()] == 1)
                .cloned()
                .collect()
        })
        .collect())
}

fn fnv1a(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// One-line column summary for a dataset's schema comment, e.g.
/// `id integer, note string?, total number` (`?` = nullable), capped at
/// `max_cols` columns with a `…` marker.
fn schema_summary(schema: &Value, max_cols: usize) -> Option<String> {
    let props = schema.get("properties")?.as_object()?;
    if props.is_empty() {
        return None;
    }
    let mut parts: Vec<String> = Vec::new();
    for (name, fragment) in props.iter().take(max_cols) {
        let (ty, nullable) = match fragment.get("type") {
            Some(Value::String(t)) => (t.clone(), false),
            Some(Value::Array(a)) => {
                let base = a
                    .iter()
                    .filter_map(|v| v.as_str())
                    .find(|t| *t != "null")
                    .unwrap_or("any");
                (base.to_string(), a.iter().any(|v| v == "null"))
            }
            _ => ("any".to_string(), false),
        };
        parts.push(format!("{name} {ty}{}", if nullable { "?" } else { "" }));
    }
    if props.len() > max_cols {
        parts.push("…".to_string());
    }
    Some(parts.join(", "))
}

/// Render a serde value as a YAML sequence item indented under `matrix:`.
fn yaml_seq_item(value: &Value) -> CliResult<String> {
    let body = crate::yaml::to_string(value)
        .map_err(|e| CliError::Internal(format!("yaml render: {e}")))?;
    let mut out = String::new();
    for (i, line) in body.trim_end().lines().enumerate() {
        if i == 0 {
            out.push_str("  - ");
        } else {
            out.push_str("    ");
        }
        out.push_str(line);
        out.push('\n');
    }
    Ok(out)
}

/// Build the generated config document: the raw composed input with the
/// `matrix:` block replaced by one row per dataset (schema summaries as
/// comments). Pure — unit-testable without a live source.
/// Estimate a dataset's relative dispatch cost for `execution.schedule: lpt`
/// (#644): roughly the **bytes** it will move, not its row count.
///
/// Row count alone mis-orders real workloads — a 970k-row × 3-column history
/// table is lighter than a 122k-row × 100-column object — so rows are scaled by
/// a width derived from the inferred schema's column types. The absolute number
/// is meaningless; only the ordering between rows matters.
///
/// `None` when there is no row estimate: an unranked row sorts after every
/// ranked one rather than being guessed at.
fn estimate_weight(rows: Option<u64>, schema: Option<&Value>) -> Option<f64> {
    let rows = rows? as f64;
    Some(rows * row_width(schema))
}

/// Approximate bytes per row from an `infer_schema`-shaped object.
///
/// Per-type widths are deliberately coarse — this feeds a comparison, not a
/// capacity plan. With no schema, every row costs the same, which degrades to
/// ranking on row count.
fn row_width(schema: Option<&Value>) -> f64 {
    const DEFAULT_ROW_WIDTH: f64 = 32.0;
    let Some(props) = schema
        .and_then(|s| s.get("properties"))
        .and_then(Value::as_object)
    else {
        return DEFAULT_ROW_WIDTH;
    };
    if props.is_empty() {
        return DEFAULT_ROW_WIDTH;
    }
    props
        .values()
        .map(|col| match column_type(col) {
            Some("boolean") => 1.0,
            Some("integer") => 8.0,
            Some("number") => 8.0,
            // Strings dominate real tables and vary wildly; a single coarse
            // figure keeps wide text objects ranked above narrow numeric ones.
            Some("string") => 32.0,
            // A nested object/array is at least as heavy as a string.
            Some("object") | Some("array") => 64.0,
            _ => 16.0,
        })
        .sum()
}

/// A column's JSON-Schema type, tolerating the `["string", "null"]` nullable
/// form `infer_schema` emits.
fn column_type(col: &Value) -> Option<&str> {
    match col.get("type")? {
        Value::String(s) => Some(s.as_str()),
        Value::Array(types) => types
            .iter()
            .filter_map(Value::as_str)
            .find(|t| *t != "null"),
        _ => None,
    }
}

fn disable_live_fanout(root: &mut crate::yaml::Value) {
    fn disable(source: &mut crate::yaml::Value) {
        if let Some(config) = source
            .get_mut("config")
            .and_then(crate::yaml::Value::as_mapping_mut)
        {
            for (_, block) in config.iter_mut() {
                if let Some(block) = block.as_mapping_mut()
                    && let Some(flag) = block.get_mut("fan_out")
                {
                    *flag = crate::yaml::Value::Bool(false);
                }
            }
        }
    }
    if let Some(pipeline) = root.get_mut("pipeline") {
        if let Some(source) = pipeline.get_mut("source") {
            disable(source);
        }
        if let Some(sources) = pipeline
            .get_mut("sources")
            .and_then(crate::yaml::Value::as_mapping_mut)
        {
            for (_, source) in sources.iter_mut() {
                disable(source);
            }
        }
    }
}

fn render_discovered_config(
    raw_composed: &str,
    template: &str,
    sink_template: Option<&str>,
    datasets: &[DatasetDescriptor],
) -> CliResult<String> {
    let mut root: crate::yaml::Value = crate::yaml::from_str(raw_composed)
        .map_err(|e| CliError::Config(format!("could not re-parse composed config: {e}")))?;
    let map = root
        .as_mapping_mut()
        .ok_or_else(|| CliError::Config("composed config is not a mapping".into()))?;
    let replaced_matrix = map
        .remove(crate::yaml::Value::String("matrix".into()))
        .is_some();

    disable_live_fanout(&mut root);
    let head = crate::yaml::to_string(&root)
        .map_err(|e| CliError::Internal(format!("yaml render: {e}")))?;

    let row_ids = unique_row_ids(datasets)?;
    let legacy_ids = legacy_row_ids(datasets)?;
    let shared_sink = shared_sink_spec(&root, sink_template);
    let destinations: Vec<Option<String>> = datasets
        .iter()
        .map(|d| {
            let (kind, cfg) = shared_sink.as_ref()?;
            let cfg = row_sink_config(cfg, d.sink_patch.as_ref());
            crate::registry::sink_shared_destination(kind, &cfg)
        })
        .collect();
    let mut doc = String::new();
    doc.push_str(&head);
    if !head.ends_with('\n') {
        doc.push('\n');
    }
    doc.push('\n');
    doc.push_str(&format!(
        "# Generated by `faucet discover` — one row per discovered dataset ({}).\n",
        datasets.len()
    ));
    if replaced_matrix {
        doc.push_str("# NOTE: the input config's `matrix:` block was replaced.\n");
    }
    doc.push_str("matrix:\n");
    for (i, (d, id)) in datasets.iter().zip(&row_ids).enumerate() {
        let est = d
            .estimated_rows
            .map(|n| format!(", ~{n} rows"))
            .unwrap_or_default();
        doc.push_str(&format!(
            "  # {} ({}{})\n",
            comment_safe(&d.name),
            comment_safe(&d.kind),
            est
        ));
        if let Some(summary) = d.schema.as_ref().and_then(|s| schema_summary(s, 12)) {
            doc.push_str(&format!("  #   columns: {}\n", comment_safe(&summary)));
        }
        let mut row =
            json!({ "id": id, "source": { "config": inert_directives(d.config_patch.clone()) } });
        if !legacy_ids[i].is_empty() {
            row["legacy_state_ids"] = json!(legacy_ids[i]);
        }
        // Cost hint for `execution.schedule: lpt` (#644). Discovery is the one
        // place that knows both halves, so it is where the estimate belongs —
        // the executor just ranks by it.
        if let Some(w) = estimate_weight(d.estimated_rows, d.schema.as_ref()) {
            row["weight"] = json!(w);
        }
        if template != "default" {
            row["source"]["ref"] = json!(template);
        }
        // Per-dataset sink routing: a `--sink` template ref and/or the
        // descriptor's own `sink_patch` (e.g. `{table_id: account}` so a
        // fan-out lands one table per dataset).
        // A file-writing sink with one fixed destination would have every
        // row overwrite the others (and `faucet run` refuses that), so a row
        // sharing it gets its own destination, tagged with the row id.
        let shared = destinations[i].as_ref().is_some_and(|dest| {
            destinations
                .iter()
                .enumerate()
                .any(|(j, other)| j != i && other.as_ref() == Some(dest))
        });
        let own_destination = if shared {
            shared_sink.as_ref().and_then(|(kind, cfg)| {
                let cfg = row_sink_config(cfg, d.sink_patch.as_ref());
                crate::registry::sink_destination_patch(kind, &cfg, id)
            })
        } else {
            None
        };
        if sink_template.is_some() || d.sink_patch.is_some() || own_destination.is_some() {
            let mut sink = json!({});
            if let Some(s) = sink_template {
                sink["ref"] = json!(s);
            }
            let mut config = d
                .sink_patch
                .clone()
                .map(inert_directives)
                .unwrap_or_else(|| json!({}));
            if let Some(patch) = own_destination {
                crate::merge::merge_value(&mut config, patch);
            }
            if config.as_object().is_some_and(|m| !m.is_empty()) {
                sink["config"] = config;
            }
            row["sink"] = sink;
        }
        doc.push_str(&yaml_seq_item(&row)?);
    }
    Ok(doc)
}

/// Dataset metadata as YAML-comment text: a newline (or any control
/// character) would end the comment and let a dataset name inject config.
fn comment_safe(s: &str) -> String {
    crate::term::comment(s)
}

/// Escape every `${` in values (and keys) that came from the discovered
/// datasets to `$${`, so a dataset named `${file:…}` is written as text, never
/// as a live directive when the generated config is run.
fn inert_directives(v: Value) -> Value {
    let esc = |s: String| s.replace("${", "$${");
    match v {
        Value::String(s) => Value::String(esc(s)),
        Value::Array(items) => Value::Array(items.into_iter().map(inert_directives).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| (esc(k), inert_directives(v)))
                .collect(),
        ),
        other => other,
    }
}

/// The sink template a generated row writes through — the `--sink` template,
/// else `pipeline.sink` / `pipeline.sinks.default` — as `(kind, config)`.
fn shared_sink_spec(
    root: &crate::yaml::Value,
    sink_template: Option<&str>,
) -> Option<(String, Value)> {
    let root: Value = serde_json::to_value(root).ok()?;
    let pipeline = root.get("pipeline")?;
    let spec = match sink_template {
        Some(name) => pipeline
            .get("sinks")
            .and_then(|s| s.get(name))
            .or_else(|| (name == "default").then(|| pipeline.get("sink")).flatten())?,
        None => pipeline
            .get("sink")
            .or_else(|| pipeline.get("sinks").and_then(|s| s.get("default")))?,
    };
    let kind = spec.get("type")?.as_str()?.to_string();
    Some((
        kind,
        spec.get("config").cloned().unwrap_or_else(|| json!({})),
    ))
}

/// A template's sink config with a row's own sink patch laid over it.
fn row_sink_config(base: &Value, patch: Option<&Value>) -> Value {
    let mut cfg = base.clone();
    if let Some(p) = patch {
        crate::merge::merge_value(&mut cfg, p.clone());
    }
    cfg
}

#[cfg(test)]
mod tests {

    /// #644 — the cost estimate `faucet discover` writes into each row.
    mod weight {
        use super::*;

        fn schema(cols: &[(&str, &str)]) -> Value {
            let props: serde_json::Map<String, Value> = cols
                .iter()
                .map(|(n, t)| ((*n).to_string(), json!({ "type": t })))
                .collect();
            json!({ "type": "object", "properties": props })
        }

        #[test]
        fn a_wide_short_table_outranks_a_narrow_tall_one() {
            // The whole reason the estimate is bytes rather than rows: ranking
            // on row count alone dispatches these two in the wrong order.
            let wide_short = estimate_weight(
                Some(122_000),
                Some(&schema(
                    &(0..100)
                        .map(|i| {
                            (
                                Box::leak(format!("c{i}").into_boxed_str()) as &str,
                                "string",
                            )
                        })
                        .collect::<Vec<_>>(),
                )),
            )
            .expect("weighted");
            let narrow_tall = estimate_weight(
                Some(970_000),
                Some(&schema(&[
                    ("a", "integer"),
                    ("b", "integer"),
                    ("c", "integer"),
                ])),
            )
            .expect("weighted");
            assert!(
                wide_short > narrow_tall,
                "122k x 100 string columns ({wide_short}) must outrank 970k x 3 \
                 integer columns ({narrow_tall})"
            );
        }

        #[test]
        fn no_row_estimate_means_unranked_rather_than_guessed() {
            assert_eq!(
                estimate_weight(None, Some(&schema(&[("a", "string")]))),
                None
            );
        }

        #[test]
        fn without_a_schema_it_degrades_to_row_count() {
            let small = estimate_weight(Some(10), None).expect("weighted");
            let big = estimate_weight(Some(1_000), None).expect("weighted");
            assert!(big > small);
            assert_eq!(big / small, 100.0, "ordering is linear in rows");
        }

        #[test]
        fn a_nullable_column_is_typed_by_its_non_null_half() {
            // `infer_schema` emits `["string", "null"]` for a nullable column;
            // reading that as "unknown" would flatten every nullable table to
            // the same width.
            let nullable = json!({
                "type": "object",
                "properties": { "a": { "type": ["string", "null"] } }
            });
            assert_eq!(
                estimate_weight(Some(1), Some(&nullable)),
                estimate_weight(Some(1), Some(&schema(&[("a", "string")]))),
            );
        }

        #[test]
        fn a_nested_column_weighs_more_than_a_scalar_one() {
            // An object/array column carries a whole subtree, so a table of
            // them moves far more bytes per row than one of integers — if both
            // scored the same, a nested-heavy object would be dispatched last.
            let nested =
                estimate_weight(Some(100), Some(&schema(&[("a", "object")]))).expect("weighted");
            let scalar =
                estimate_weight(Some(100), Some(&schema(&[("a", "integer")]))).expect("weighted");
            assert!(
                nested > scalar,
                "a nested column ({nested}) must outweigh an integer one ({scalar})"
            );
            let array =
                estimate_weight(Some(100), Some(&schema(&[("a", "array")]))).expect("weighted");
            assert_eq!(array, nested, "array and object columns weigh the same");
        }

        #[test]
        fn a_column_of_unknown_type_still_contributes_weight() {
            // A schema faucet did not infer (or one using a type we do not
            // enumerate) must not make the column free — that would rank a
            // wide table of them as empty.
            let unknown = json!({
                "type": "object",
                "properties": { "a": { "type": "geography" } }
            });
            let w = estimate_weight(Some(10), Some(&unknown)).expect("weighted");
            assert!(w > 0.0, "an unknown column type must still cost something");

            // A `type` that is neither a string nor an array (malformed, or a
            // schema shape we do not model) takes the same fallback rather
            // than panicking.
            let odd = json!({
                "type": "object",
                "properties": { "a": { "type": 7 } }
            });
            assert_eq!(estimate_weight(Some(10), Some(&odd)), Some(w));
        }

        #[test]
        fn an_empty_property_set_falls_back_to_the_default_width() {
            let empty = json!({ "type": "object", "properties": {} });
            assert_eq!(
                estimate_weight(Some(5), Some(&empty)),
                estimate_weight(Some(5), None),
            );
        }
    }
    use super::*;

    #[test]
    fn hostile_dataset_metadata_cannot_inject_config_or_directives() {
        let datasets = vec![
            ds(
                "evil\nmatrix: []\n#",
                "table",
                json!({"prefix": "${file:/etc/passwd}", "${env:HOME}": "x"}),
            )
            .with_schema(json!({
                "type": "object",
                "properties": {"a\nb: 1": {"type": "integer"}}
            })),
        ];
        let doc = render_discovered_config(RAW, "default", None, &datasets).unwrap();
        assert!(doc.contains("# evil matrix: [] # (table)"), "{doc}");
        assert!(doc.contains("$${file:/etc/passwd}"), "{doc}");
        assert!(doc.contains("$${env:HOME}"), "{doc}");
        let cfg = crate::config::parse_with_extension(&doc, "yaml").unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        assert_eq!(nodes.len(), 1);
        // Still escaped in the expanded config; built as the literal text.
        let prefix = nodes[0].source.config["prefix"].as_str().unwrap();
        assert_eq!(prefix, "$${file:/etc/passwd}");
        assert_eq!(crate::interpolate::unescape(prefix), "${file:/etc/passwd}");
    }

    fn ds(name: &str, kind: &str, patch: Value) -> DatasetDescriptor {
        DatasetDescriptor::new(name, kind, patch)
    }

    // ── glob matching ─────────────────────────────────────────────────────────

    #[test]
    fn glob_exact_and_wildcards() {
        assert!(glob_match("orders", "orders"));
        assert!(!glob_match("orders", "orders2"));
        assert!(glob_match("public.*", "public.orders"));
        assert!(!glob_match("public.*", "sales.orders"));
        assert!(glob_match("*.orders", "public.orders"));
        assert!(glob_match("*order*", "public.orders"));
        assert!(glob_match("*", "anything"));
        assert!(glob_match("a*b*c", "aXXbYYc"));
        assert!(!glob_match("a*b*c", "aXXcYYb"));
        // The trailing segment must not re-consume the head segment.
        assert!(!glob_match("ab*ab", "ab"));
    }

    #[test]
    fn filter_include_exclude_composition() {
        let all = vec![
            ds("public.orders", "table", json!({})),
            ds("public.users", "table", json!({})),
            ds("audit.log", "table", json!({})),
        ];
        let got = filter_datasets(all.clone(), &["public.*".into()], &["*.users".into()]);
        let names: Vec<&str> = got.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(names, vec!["public.orders"]);

        // No include patterns = everything (minus excludes).
        let got = filter_datasets(all, &[], &["audit.*".into()]);
        assert_eq!(got.len(), 2);
    }

    // ── row ids ───────────────────────────────────────────────────────────────

    #[test]
    fn row_ids_sanitized_and_unique() {
        assert_eq!(sanitize_row_id("public.orders"), "public_orders");
        assert_eq!(sanitize_row_id("raw/orders/"), "raw_orders");
        assert_eq!(sanitize_row_id("...."), "dataset");
        let ids = unique_row_ids(&[ds("public.orders", "table", json!({}))]).unwrap();
        assert!(ids[0].starts_with("public_orders-"), "{ids:?}");
        assert_eq!(
            unique_row_ids(&[ds("orders", "table", json!({}))]).unwrap(),
            vec!["orders"]
        );
    }

    /// #862 L-040: a dataset's id depends on it alone, so a newly discovered
    /// dataset that sanitizes alike never renames an existing row; the ids an
    /// earlier build used are reported so their state can be moved.
    #[test]
    fn a_new_look_alike_dataset_leaves_existing_ids_alone() {
        let before = [ds("public.orders", "table", json!({"q": 1}))];
        let after = [
            ds("public.orders", "table", json!({"q": 1})),
            ds("public/orders", "table", json!({"q": 2})),
        ];
        assert_eq!(
            unique_row_ids(&before).unwrap()[0],
            unique_row_ids(&after).unwrap()[0]
        );
        let legacy = legacy_row_ids(&before).unwrap();
        assert_eq!(legacy[0][0], "public_orders");
        assert_eq!(
            legacy[0].len(),
            2,
            "the plain id and the digest id: {legacy:?}"
        );
        assert!(legacy[0][1].starts_with("public_orders-") && legacy[0][1].len() == 30);
        assert!(
            legacy_row_ids(&[ds("orders", "table", json!({}))]).unwrap()[0]
                .iter()
                .all(|id| id.starts_with("orders-")),
            "a plain id is not its own legacy id"
        );
        // Another dataset sanitizing alike makes the plain id ambiguous: nobody
        // claims it.
        assert!(
            legacy_row_ids(&after)
                .unwrap()
                .iter()
                .flatten()
                .all(|id| id != "public_orders")
        );
        let rendered = render_discovered_config(
            "version: 1\nname: d\npipeline:\n  source: { type: sqlite, config: { path: x.db } }\n  sink: { type: stdout, config: {} }\n",
            "default",
            None,
            &before,
        )
        .unwrap();
        assert!(
            rendered.contains("legacy_state_ids") && rendered.contains("public_orders"),
            "{rendered}"
        );
    }

    /// Ids are order-independent, never reserved, and a dataset whose name is
    /// literally its id keeps it when a punctuation twin appears (#789 CLI-30).
    #[test]
    fn row_ids_are_stable_across_order_and_never_reserved() {
        let set = [
            ds("a.b", "table", json!({"q": 1})),
            ds("a/b", "table", json!({"q": 2})),
            ds("a_b", "table", json!({"q": 3})),
            ds("window", "table", json!({})),
            ds("日本", "table", json!({})),
            ds("x-2", "table", json!({})),
        ];
        let ids = unique_row_ids(&set).unwrap();
        let mut reversed: Vec<_> = set.to_vec();
        reversed.reverse();
        let mut back = unique_row_ids(&reversed).unwrap();
        back.reverse();
        assert_eq!(ids, back, "order must not change any id");
        assert_eq!(ids[2], "a_b");
        assert!(
            ids[0].starts_with("a_b-") && ids[1].starts_with("a_b-"),
            "{ids:?}"
        );
        assert_ne!(ids[0], ids[1]);
        assert!(ids[3].starts_with("window-"), "{ids:?}");
        assert!(ids[4].starts_with("dataset-"), "{ids:?}");
        assert_eq!(ids[5], "x-2");
        let first = ds("t", "table", json!({"p": 1}));
        let second = ds("t", "table", json!({"p": 2}));
        let together = unique_row_ids(&[first.clone(), second]).unwrap();
        assert_ne!(together[0], together[1]);
        // Fully identical entries cannot be told apart: refused, not renumbered.
        assert!(unique_row_ids(&[first.clone(), first]).is_err());
        // The patch is hashed canonically: key order never changes an id.
        let other = ds("t", "table", json!({"z": 0}));
        let ab: Value = serde_json::from_str(r#"{"a":1,"b":2}"#).unwrap();
        let ba: Value = serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap();
        assert_eq!(
            unique_row_ids(&[ds("t", "table", ab), other.clone()]).unwrap(),
            unique_row_ids(&[ds("t", "table", ba), other]).unwrap()
        );
    }

    /// Datasets listed under one identical name were once told apart by an
    /// 8-hex digest of name and raw patch; that id is still adopted.
    #[test]
    fn identical_names_keep_the_older_eight_hex_digest_as_a_legacy_id() {
        let set = [
            // Keys out of sorted order: the older digest hashed the patch as
            // written, the current id hashes it canonically, so the two differ.
            ds("t", "table", json!({"z": 1, "a": 1})),
            ds("t", "table", json!({"z": 1, "a": 2})),
        ];
        let legacy = legacy_row_ids(&set).unwrap();
        for ids in &legacy {
            assert!(
                ids.iter().any(|id| id.len() == "t-".len() + 8),
                "an 8-hex legacy id is offered: {ids:?}"
            );
            assert!(
                !ids.iter().any(|id| id == "t"),
                "the shared plain name is ambiguous, nobody claims it: {ids:?}"
            );
        }
        assert_ne!(legacy[0], legacy[1]);
    }

    // ── schema summary ────────────────────────────────────────────────────────

    #[test]
    fn schema_summary_marks_nullable_and_caps() {
        let schema = json!({
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "note": {"type": ["string", "null"]},
            }
        });
        let s = schema_summary(&schema, 12).unwrap();
        assert!(s.contains("id integer"), "{s}");
        assert!(s.contains("note string?"), "{s}");

        let mut props = serde_json::Map::new();
        for i in 0..15 {
            props.insert(format!("c{i:02}"), json!({"type": "integer"}));
        }
        let big = json!({"type": "object", "properties": props});
        let s = schema_summary(&big, 12).unwrap();
        assert!(s.ends_with("…"), "capped: {s}");
    }

    #[test]
    fn schema_summary_empty_is_none() {
        assert!(schema_summary(&json!({"type": "object", "properties": {}}), 12).is_none());
        assert!(schema_summary(&json!({"type": "string"}), 12).is_none());
    }

    // ── rendering ─────────────────────────────────────────────────────────────

    const RAW: &str = r#"
version: 1
name: conn
pipeline:
  source:
    type: postgres
    config:
      connection_url: ${env:DATABASE_URL}
      query: SELECT 1
  sink:
    type: jsonl
    config:
      path: ./out.jsonl
"#;

    #[test]
    fn render_emits_matrix_rows_with_comments() {
        let datasets = vec![
            ds(
                "public.orders",
                "table",
                json!({"query": "SELECT * FROM \"public\".\"orders\""}),
            )
            .with_schema(json!({
                "type": "object",
                "properties": {"id": {"type": "integer"}}
            }))
            .with_estimated_rows(120),
            ds(
                "sales.leads",
                "table",
                json!({"query": "SELECT * FROM \"sales\".\"leads\""}),
            ),
        ];
        let doc = render_discovered_config(RAW, "default", None, &datasets).unwrap();

        // Raw `${env:…}` reference echoed, never a resolved value.
        assert!(doc.contains("${env:DATABASE_URL}"), "{doc}");
        assert!(doc.contains("# public.orders (table, ~120 rows)"), "{doc}");
        assert!(doc.contains("#   columns: id integer"), "{doc}");
        assert!(doc.contains("- id: public_orders"), "{doc}");
        assert!(doc.contains("SELECT * FROM \"public\".\"orders\""), "{doc}");

        // The generated document must parse and expand to one node per dataset.
        let cfg = crate::config::parse_with_extension(&doc, "yaml").unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[0].id, "public_orders-1f58f903");
        assert_eq!(
            nodes[0].legacy_state_ids,
            vec![
                "public_orders".to_string(),
                "public_orders-29f039f4f1893018".to_string()
            ]
        );
        assert_eq!(
            nodes[0].source.config["query"], "SELECT * FROM \"public\".\"orders\"",
            "row patch deep-merged over the connection config"
        );
        assert_eq!(
            nodes[0].source.config["connection_url"], "${env:DATABASE_URL}",
            "connection settings inherited"
        );
        // #789 FILE-05: one fixed jsonl path would have the rows overwrite each
        // other, so each row writes its own file.
        assert_eq!(
            nodes[0].sink.config["path"],
            "./out.public_orders-1f58f903.jsonl"
        );
        assert_eq!(
            nodes[1].sink.config["path"],
            "./out.sales_leads-befd6242.jsonl"
        );
    }

    #[test]
    fn render_gives_each_row_its_own_fixed_remote_path() {
        let raw = r#"
version: 1
pipeline:
  source:
    type: postgres
    config: { connection_url: "postgres://x", query: "SELECT 1" }
  sinks:
    lake:
      type: s3
      config: { bucket: b, prefix: exports/, path: "part-{part}.parquet" }
"#;
        let datasets = vec![
            ds("orders", "table", json!({"query": "SELECT * FROM orders"})),
            ds("leads", "table", json!({"query": "SELECT * FROM leads"})),
        ];
        let doc = render_discovered_config(raw, "default", Some("lake"), &datasets).unwrap();
        let cfg = crate::config::parse_with_extension(&doc, "yaml").unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        assert_eq!(nodes[0].sink.config["path"], "part-{part}.orders.parquet");
        assert_eq!(nodes[1].sink.config["path"], "part-{part}.leads.parquet");
        assert_eq!(nodes[1].sink.config["bucket"], "b");
    }

    #[test]
    fn render_leaves_a_single_dataset_or_a_unique_destination_alone() {
        let one = vec![ds("t", "table", json!({"query": "SELECT * FROM t"}))];
        let doc = render_discovered_config(RAW, "default", None, &one).unwrap();
        assert!(!doc.contains("sink:\n    config"), "{doc}");
        assert!(!doc.contains("out.t.jsonl"), "{doc}");

        let appended = RAW.replace("path: ./out.jsonl", "path: ./out.jsonl\n      append: true");
        let two = vec![
            ds("a", "table", json!({"query": "SELECT * FROM a"})),
            ds("b", "table", json!({"query": "SELECT * FROM b"})),
        ];
        let doc = render_discovered_config(&appended, "default", None, &two).unwrap();
        assert!(!doc.contains("out.a.jsonl"), "{doc}");
        crate::expand::expand(&crate::config::parse_with_extension(&doc, "yaml").unwrap()).unwrap();
    }

    #[test]
    fn render_replaces_existing_matrix_and_notes_it() {
        let raw = format!("{RAW}matrix:\n  - id: old\n");
        let datasets = vec![ds("t", "table", json!({"query": "SELECT * FROM t"}))];
        let doc = render_discovered_config(&raw, "default", None, &datasets).unwrap();
        assert!(doc.contains("was replaced"), "{doc}");
        assert!(!doc.contains("id: old"), "{doc}");
    }

    #[test]
    fn render_emits_sink_ref_and_sink_patch_per_row() {
        // A describe-style discovery: source config_patch + a per-object sink
        // patch, targeting a named sink template via --sink.
        let raw = r#"
version: 1
pipeline:
  sources:
    default:
      type: rest
      config: { base_url: "https://api.example.com" }
  sinks:
    bigquery:
      type: jsonl
      config: { path: ./out.jsonl }
"#;
        let datasets = vec![
            DatasetDescriptor::new(
                "Account",
                "object",
                json!({"async_job": {"submit": {"json": {"query": "SELECT Id FROM Account"}}}}),
            )
            .with_sink_patch(json!({ "table_id": "account" })),
        ];
        let doc = render_discovered_config(raw, "default", Some("bigquery"), &datasets).unwrap();
        assert!(doc.contains("ref: bigquery"), "{doc}");
        assert!(doc.contains("table_id: account"), "{doc}");
    }

    #[test]
    fn export_disables_live_fanout_on_every_source_template() {
        let raw = r#"
version: 1
pipeline:
  source:
    type: rest
    config:
      base_url: https://example.invalid
      discovery: { fan_out: true }
  sources:
    named:
      type: rest
      config:
        base_url: https://example.invalid
        odata: { fan_out: true }
  sink: { type: stdout, config: {} }
"#;
        let datasets = [ds("orders", "table", json!({"path": "/orders"}))];
        let yaml = render_discovered_config(raw, "default", None, &datasets).unwrap();
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        assert!(!crate::dynamic_fanout::has_fanout_source(&cfg).unwrap());
        assert_eq!(cfg.matrix.len(), 1);
        assert_eq!(
            cfg.pipeline.source.unwrap().config["discovery"]["fan_out"],
            false
        );
        assert_eq!(
            cfg.pipeline.sources["named"].config["odata"]["fan_out"],
            false
        );
    }

    #[test]
    fn render_named_template_sets_source_ref() {
        let raw = r#"
version: 1
pipeline:
  sources:
    warehouse:
      type: postgres
      config: { connection_url: "postgres://x", query: "SELECT 1" }
  sinks:
    default:
      type: jsonl
      config: { path: ./out.jsonl }
"#;
        let datasets = vec![ds("t", "table", json!({"query": "SELECT * FROM t"}))];
        let doc = render_discovered_config(raw, "warehouse", None, &datasets).unwrap();
        assert!(doc.contains("ref: warehouse"), "{doc}");
        let cfg = crate::config::parse_with_extension(&doc, "yaml").unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].source.kind, "postgres");
    }

    // ── template selection ────────────────────────────────────────────────────

    #[test]
    fn select_template_falls_back_to_singular_default() {
        let cfg = crate::config::parse_with_extension(RAW, "yaml").unwrap();
        let spec = select_source_template(&cfg.pipeline, "default").unwrap();
        assert_eq!(spec.kind, "postgres");
        let err = select_source_template(&cfg.pipeline, "nope").unwrap_err();
        assert!(err.to_string().contains("available: default"), "{err}");
    }
}

#[cfg(all(test, feature = "source-sqlite", feature = "sink-jsonl"))]
mod run_tests {
    //! Command-level tests driving `run()` end-to-end against a real (file)
    //! SQLite catalog — no Docker, no network.
    use super::run;
    use crate::cli::DiscoverArgs;

    fn args(config: std::path::PathBuf) -> DiscoverArgs {
        DiscoverArgs {
            params: Default::default(),
            config: Some(config),
            source: None,
            sink: None,
            include: vec![],
            exclude: vec![],
            output: None,
            force: false,
            json: false,
            env_file: None,
            no_env_file: true,
            profile: None,
        }
    }

    fn write_config(dir: &std::path::Path, db: &str) -> std::path::PathBuf {
        let cfg = dir.join("conn.yaml");
        std::fs::write(
            &cfg,
            format!(
                "version: 1\nname: conn\npipeline:\n  source:\n    type: sqlite\n    config:\n      database_url: 'sqlite://{db}'\n      query: SELECT 1\n  sink:\n    type: jsonl\n    config: {{ path: ./out.jsonl }}\n"
            ),
        )
        .unwrap();
        cfg
    }

    async fn seed_db(dir: &std::path::Path) -> String {
        let db = dir.join("cat.db").display().to_string();
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{db}?mode=rwc"))
            .await
            .expect("create db");
        sqlx::query("CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE users (id INTEGER NOT NULL, active BOOLEAN)")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        db
    }

    #[tokio::test]
    async fn run_errors_on_unsupported_source_kind() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("conn.yaml");
        std::fs::write(
            &cfg,
            "version: 1\npipeline:\n  source: { type: csv, config: { path: ./in.csv } }\n  sink: { type: jsonl, config: { path: ./o.jsonl, append: true } }\n",
        )
        .unwrap();
        let err = run(args(cfg)).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("does not support dataset discovery"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn run_writes_generated_config_that_expands() {
        let dir = tempfile::tempdir().unwrap();
        let db = seed_db(dir.path()).await;
        let cfg = write_config(dir.path(), &db);
        let out = dir.path().join("generated.yaml");

        let mut a = args(cfg.clone());
        a.output = Some(out.clone());
        run(a).await.expect("discover runs");

        let text = std::fs::read_to_string(&out).unwrap();
        let generated = crate::config::parse_with_extension(&text, "yaml").unwrap();
        let nodes = crate::expand::expand(&generated).unwrap();
        assert_eq!(nodes.len(), 2, "one row per table: {text}");
        assert!(text.contains("orders"), "{text}");
        assert!(text.contains("users"), "{text}");

        // Re-running without --force refuses to overwrite.
        let mut a = args(cfg.clone());
        a.output = Some(out.clone());
        let err = run(a).await.unwrap_err();
        assert!(err.to_string().contains("--force"), "{err}");

        // --include narrows to one row; --json emits the descriptor list.
        let mut a = args(cfg.clone());
        a.output = Some(dir.path().join("orders-only.yaml"));
        a.include = vec!["orders".into()];
        run(a).await.expect("filtered discover runs");
        let text = std::fs::read_to_string(dir.path().join("orders-only.yaml")).unwrap();
        assert!(
            text.contains("orders") && !text.contains("- id: users"),
            "{text}"
        );

        let mut a = args(cfg);
        a.json = true;
        run(a).await.expect("json mode runs");
    }

    #[tokio::test]
    async fn run_errors_when_filters_match_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let db = seed_db(dir.path()).await;
        let cfg = write_config(dir.path(), &db);
        let mut a = args(cfg);
        a.include = vec!["nothing_matches_*".into()];
        let err = run(a).await.unwrap_err();
        assert!(err.to_string().contains("no datasets"), "{err}");
    }
}
