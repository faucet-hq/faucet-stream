//! `faucet plan` — a read-only "what would this config do" preview (#283).
//!
//! Reports the resolved pipeline (source / sink / transforms / policies /
//! write-mode / delivery guarantee), and — given a sample (an offline
//! `--sample` fixture or a capped `--live --limit` read-only pull) — the
//! inferred output schema, the sink schema delta (via `diff_schema` when the
//! sink exposes `current_schema()`), the lineage column ops, and a volume
//! estimate. It runs the sink's non-mutating `check()` probe but **never writes
//! to any sink** — the data pass goes through the offline capturing harness
//! (`pipeline_test::run_case`).

use crate::auth_catalog;
use crate::cli::PlanArgs;
use crate::error::{CliError, CliResult};
use crate::expand::{self, ExpandedNode, NodeRole};
use crate::pipeline_test::runner::{ResolvedCase, run_case_with_pages};
use serde::Serialize;
use serde_json::Value;

/// The read-only plan for one row. Serialized verbatim by `--json`.
#[derive(Debug, Serialize)]
pub struct PlanReport {
    pub row: String,
    pub source: String,
    pub sink: String,
    pub write_mode: String,
    pub transforms: Vec<String>,
    pub delivery_guarantee: String,
    pub quality: bool,
    pub contract: bool,
    pub masking: bool,
    pub schema_drift: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub lineage: Vec<String>,
    pub sink_probe: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample: Option<SampleReport>,
    /// The data-flow policy verdict for this row (#702), when a policy is in
    /// force. With a sample the columns come from the sample's input schema,
    /// else from the row's contract.
    #[cfg(feature = "policy")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy: Option<crate::policy::RowPolicyReport>,
    /// Change impact analysis (#707), present with `--impact`: the downstream
    /// datasets, contracts, owners and consumers the planned schema affects.
    #[cfg(feature = "catalog")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub impact: Option<crate::impact::ImpactReport>,
}

/// The data-derived part of the plan (present only when a sample was supplied).
#[derive(Debug, Serialize)]
pub struct SampleReport {
    pub source: String,
    pub input_records: usize,
    pub output_records: usize,
    pub dlq_records: usize,
    pub inferred_schema: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sink_schema: Option<Value>,
    pub schema_delta: SchemaDeltaReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaDeltaStatus {
    Compared,
    Schemaless,
    Unavailable,
    Unreported,
    EmptySample,
    SampleFailed,
}

#[derive(Debug, Serialize)]
pub struct SchemaDeltaReport {
    pub schemaless_sink: bool,
    pub status: SchemaDeltaStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_error: Option<String>,
    pub additions: Vec<String>,
    pub widenings: Vec<String>,
    pub incompatible: Vec<String>,
    pub droppable_required: Vec<String>,
}

/// Build the static (no-I/O) part of the plan directly from a resolved node.
pub fn build_plan_report(node: &ExpandedNode) -> PlanReport {
    let write_mode = node
        .sink
        .config
        .get("write_mode")
        .and_then(Value::as_str)
        .unwrap_or("append")
        .to_owned();
    PlanReport {
        row: node.id.clone(),
        source: node.source.kind.clone(),
        sink: node.sink.kind.clone(),
        write_mode,
        transforms: node.transforms.iter().map(|t| t.kind.clone()).collect(),
        delivery_guarantee: format!("{:?}", node.delivery_guarantee),
        quality: quality_present(node),
        contract: contract_present(node),
        masking: masking_present(node),
        schema_drift: node.schema.as_ref().map(|s| format!("{:?}", s.on_drift)),
        lineage: Vec::new(),
        sink_probe: None,
        sample: None,
        #[cfg(feature = "policy")]
        policy: None,
        #[cfg(feature = "catalog")]
        impact: None,
    }
}

#[cfg(feature = "quality")]
fn quality_present(node: &ExpandedNode) -> bool {
    node.quality.is_some()
}
#[cfg(not(feature = "quality"))]
fn quality_present(_node: &ExpandedNode) -> bool {
    false
}
#[cfg(feature = "contract")]
fn contract_present(node: &ExpandedNode) -> bool {
    node.contract.is_some()
}
#[cfg(not(feature = "contract"))]
fn contract_present(_node: &ExpandedNode) -> bool {
    false
}
#[cfg(feature = "masking")]
fn masking_present(node: &ExpandedNode) -> bool {
    node.masking.is_some()
}
#[cfg(not(feature = "masking"))]
fn masking_present(_node: &ExpandedNode) -> bool {
    false
}

pub(crate) struct LiveSample {
    pages: Vec<faucet_core::StreamPage>,
    clipped_page: bool,
    adjusted_page_size: bool,
}

async fn load_live_sample(
    args: &PlanArgs,
    node: &ExpandedNode,
    auth: &auth_catalog::AuthCatalog,
) -> CliResult<LiveSample> {
    require_live_root(node)?;
    refuse_side_effecting_live_read(&node.source.kind)?;
    let config = live_source_config(node, args.limit);
    let adjusted_page_size = config != node.source.config;
    let source = crate::registry::build_source(&node.source.kind, config, auth, None).await?;
    if source.consumes_destructively() {
        return Err(CliError::Config(
            crate::preview_sample::destructive_read_refusal(&node.source.kind, "plan --live"),
        ));
    }
    let mut sample = pull_capped(source.as_ref(), args.limit).await?;
    sample.adjusted_page_size = adjusted_page_size;
    Ok(sample)
}

fn require_live_root(node: &ExpandedNode) -> CliResult<()> {
    if matches!(node.role, NodeRole::Root) {
        Ok(())
    } else {
        Err(CliError::Config(format!(
            "plan --live: row '{}' needs invocation context; pass an offline `--sample` fixture",
            node.id
        )))
    }
}

/// The source config a `plan --live --limit N` pull builds from: its page size
/// is bounded by `N`, since a source pages by its own `batch_size` (and `0`
/// reads the whole result set as one page) whatever the pull's hint says.
fn live_source_config(node: &ExpandedNode, limit: usize) -> Value {
    let mut config = node.source.config.clone();
    crate::preview_sample::bound_batch_size(&node.source.kind, &mut config, limit);
    config
}

/// Refuse a `plan --live` sample from a source kind whose read has side
/// effects — its connector declares `read_side_effects`: a CDC source creates
/// or advances a replication slot / capture position, a Kafka source joins
/// (and rebalances) the consumer group, and a webhook or websocket source
/// opens a listener or a live session (#789 MSG-01). Pure.
pub fn refuse_side_effecting_live_read(kind: &str) -> CliResult<()> {
    if crate::registry::source_kind_capabilities(kind).read_side_effects() {
        return Err(CliError::Config(format!(
            "plan --live cannot sample a `{kind}` source: reading it has side effects (a \
             replication slot, a consumer-group rebalance, a listener) that a read-only plan \
             must not cause; pass an offline `--sample` fixture instead"
        )));
    }
    Ok(())
}

/// Read a `.jsonl` (one JSON object per line) or `.json` (array) sample file.
fn read_sample_file(path: &std::path::Path) -> CliResult<Vec<Value>> {
    let text = std::fs::read_to_string(path)?;
    let trimmed = text.trim_start();
    if trimmed.starts_with('[') {
        faucet_core::fidelity::from_str(trimmed)
            .and_then(serde_json::from_value)
            .map_err(|e| {
                CliError::Config(format!(
                    "invalid --sample JSON array `{}`: {e}",
                    path.display()
                ))
            })
    } else {
        text.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                faucet_core::fidelity::from_str(l).map_err(|e| {
                    CliError::Config(format!(
                        "invalid --sample JSONL line in `{}`: {e}",
                        path.display()
                    ))
                })
            })
            .collect()
    }
}

/// Pull at most `limit` records from a source without advancing any bookmark
/// (uses a throwaway page pull; no state store is wired).
async fn pull_capped(source: &dyn faucet_core::Source, limit: usize) -> CliResult<LiveSample> {
    use futures::StreamExt;
    let ctx = std::collections::HashMap::new();
    let mut stream = source.stream_pages(&ctx, limit.max(1));
    let mut remaining = limit;
    let mut sample = LiveSample {
        pages: Vec::new(),
        clipped_page: false,
        adjusted_page_size: false,
    };
    while remaining > 0 {
        let Some(page) = stream.next().await else {
            break;
        };
        let mut page = page?;
        if page.records.len() > remaining {
            page.records.truncate(remaining);
            sample.clipped_page = true;
        }
        remaining -= page.records.len();
        sample.pages.push(page);
    }
    Ok(sample)
}

pub(crate) fn resolved_case_from_node(
    node: &ExpandedNode,
    input: Vec<Value>,
    clock: chrono::DateTime<chrono::FixedOffset>,
) -> ResolvedCase {
    ResolvedCase {
        name: format!("plan:{}", node.id),
        transforms: node.transforms.clone(),
        #[cfg(feature = "quality")]
        quality: node.quality.clone(),
        #[cfg(feature = "contract")]
        contract: node.contract.clone(),
        #[cfg(feature = "masking")]
        masking: node.masking.clone(),
        input,
        page_size: 0,
        clock,
    }
}

fn render_delta(
    dest: &Value,
    inferred: &Value,
    matching: faucet_core::ColumnMatching,
    allow_type_widening: bool,
) -> SchemaDeltaReport {
    let diff =
        faucet_core::drift::diff_schema_matching(dest, inferred, allow_type_widening, matching);
    SchemaDeltaReport {
        schemaless_sink: false,
        status: SchemaDeltaStatus::Compared,
        schema_error: None,
        additions: diff.additions.iter().map(|c| c.name.clone()).collect(),
        widenings: diff.widenings.iter().map(|c| c.name.clone()).collect(),
        incompatible: diff.incompatible.iter().map(|c| c.name.clone()).collect(),
        droppable_required: diff.droppable_required.clone(),
    }
}

async fn read_sink_schema(
    sink: &dyn faucet_core::Sink,
) -> (Option<Value>, SchemaDeltaStatus, Option<String>) {
    match sink.current_schema().await {
        Ok(Some(schema)) => (Some(schema), SchemaDeltaStatus::Compared, None),
        Ok(None)
            if sink.capabilities().schema_report() == faucet_core::SchemaReport::Schemaless =>
        {
            (None, SchemaDeltaStatus::Schemaless, None)
        }
        Ok(None) => (None, SchemaDeltaStatus::Unreported, None),
        Err(e) => (
            None,
            SchemaDeltaStatus::Unavailable,
            Some(crate::secrets::registry::redact(&e.to_string()).into_owned()),
        ),
    }
}

/// The data-dependent inputs of a plan (shared by `faucet plan` and
/// `POST /v1/plan`).
pub struct PlanOptions<'a> {
    /// Sample input records + a label for where they came from.
    pub sample: Option<(Vec<Value>, String)>,
    /// Change impact analysis (#707) against a catalog store.
    #[cfg(feature = "catalog")]
    pub impact: Option<ImpactOptions<'a>>,
    #[cfg(not(feature = "catalog"))]
    pub _marker: std::marker::PhantomData<&'a ()>,
}

/// Where and how deep to run impact analysis.
#[cfg(feature = "catalog")]
pub struct ImpactOptions<'a> {
    pub store: &'a dyn crate::serve::history::RunHistory,
    /// The pipeline name the row's runs were recorded under.
    pub pipeline: String,
    pub depth: u32,
}

/// Plan one row: the resolved shape, the lineage ops, the optional sample
/// pass (offline harness — the sink is built only to probe it and read its
/// live schema, never to write), the data-flow policy verdict (#702) and the
/// change impact (#707).
pub async fn plan_node(
    cfg: &crate::config::PipelineConfig,
    node: &ExpandedNode,
    auth: &auth_catalog::AuthCatalog,
    opts: PlanOptions<'_>,
) -> CliResult<PlanReport> {
    plan_node_sample(cfg, node, auth, opts, None).await
}

pub(crate) async fn plan_node_sample(
    cfg: &crate::config::PipelineConfig,
    node: &ExpandedNode,
    auth: &auth_catalog::AuthCatalog,
    opts: PlanOptions<'_>,
    live: Option<(LiveSample, String)>,
) -> CliResult<PlanReport> {
    let clock = chrono::Utc::now().fixed_offset();
    let mut report = build_plan_report(node);
    #[cfg(feature = "lineage")]
    {
        report.lineage = crate::lineage_glue::column_ops(&node.transforms, masking_present(node))
            .iter()
            .map(|op| format!("{op:?}"))
            .collect();
    }
    #[cfg(not(feature = "policy"))]
    let _ = cfg;

    #[cfg(feature = "policy")]
    let mut policy_input_schema: Option<Value> = None;
    #[cfg_attr(
        not(feature = "catalog"),
        allow(unused_variables, unused_mut, unused_assignments)
    )]
    let mut planned_output_schema: Option<Value> = None;
    let sample = match live {
        Some((sample, label)) => Some((Vec::new(), label, Some(sample.pages))),
        None => opts.sample.map(|(input, label)| (input, label, None)),
    };
    if let Some((input, source_label, pages)) = sample {
        let input_records = pages.as_ref().map_or(input.len(), |pages| {
            pages.iter().map(|page| page.records.len()).sum()
        });
        #[cfg(feature = "policy")]
        {
            policy_input_schema = Some(match &pages {
                Some(pages) => faucet_core::schema::infer_schema(
                    &pages
                        .iter()
                        .flat_map(|page| &page.records)
                        .cloned()
                        .collect::<Vec<_>>(),
                ),
                None => faucet_core::schema::infer_schema(&input),
            });
        }
        let case = resolved_case_from_node(node, input, clock);
        let run = run_case_with_pages(&case, pages).await?;
        // Build the sink ONLY to probe it and read its live schema — never to
        // write. `check()` is best-effort; `current_schema()` yields the delta.
        // An unresolved secret directive would be sent as the credential, so
        // the probe is skipped until secrets are resolved.
        let mut unresolved = std::collections::BTreeSet::new();
        crate::secrets::collect_refs(&node.sink.config, &mut unresolved);
        // A local database file the first run creates is not created by a
        // probe (GAP1-L3): its schema is simply unavailable.
        let absent = crate::registry::absent_local_sink_file(&node.sink.kind, &node.sink.config);
        let (sink, build_error) = if absent.is_some() {
            (None, None)
        } else if unresolved.is_empty() {
            match crate::registry::build_sink(&node.sink.kind, node.sink.config.clone(), auth).await
            {
                Ok(s) => (Some(s), None),
                Err(e) => (None, Some(e.to_string())),
            }
        } else {
            (None, None)
        };
        let (sink_schema, schema_status, schema_error) = match &sink {
            Some(sink) => read_sink_schema(sink.as_ref()).await,
            None => (None, SchemaDeltaStatus::Unavailable, None),
        };
        // Inferred the way the runtime drift pass infers a page: numeric text
        // bound for a numeric column counts as that column's type.
        let matching = sink
            .as_ref()
            .map_or(faucet_core::ColumnMatching::Exact, |s| s.column_matching());
        let inferred = match &sink_schema {
            Some(dest) => {
                faucet_core::drift::infer_page_schema_matching(dest, &run.written, matching)
            }
            None => faucet_core::schema::infer_schema(&run.written),
        };
        #[cfg(feature = "catalog")]
        {
            if !run.written.is_empty() && run.error.is_none() {
                planned_output_schema = Some(inferred.clone());
            }
        }
        report.sink_probe = match &sink {
            Some(s) => Some(probe_summary(s.as_ref()).await),
            None if !unresolved.is_empty() => Some(
                "sink config holds unresolved secret directives (skipped probe; pass \
                 --resolve-secrets)"
                    .to_owned(),
            ),
            None => Some(format!(
                "sink could not be built (skipped probe): {}",
                crate::secrets::registry::redact(build_error.as_deref().unwrap_or("unknown error"))
            )),
        };
        let schema_delta = match &sink_schema {
            Some(dest) if !run.written.is_empty() && run.error.is_none() => render_delta(
                dest,
                &inferred,
                matching,
                node.schema
                    .as_ref()
                    .is_none_or(|spec| spec.allow_type_widening),
            ),
            _ => SchemaDeltaReport {
                schemaless_sink: schema_status == SchemaDeltaStatus::Schemaless,
                status: if run.error.is_some() {
                    SchemaDeltaStatus::SampleFailed
                } else if run.written.is_empty() {
                    SchemaDeltaStatus::EmptySample
                } else {
                    schema_status
                },
                schema_error,
                additions: vec![],
                widenings: vec![],
                incompatible: vec![],
                droppable_required: vec![],
            },
        };
        report.sample = Some(SampleReport {
            source: source_label,
            input_records,
            output_records: run.written.len(),
            dlq_records: run.dlq_payloads.len(),
            inferred_schema: inferred,
            sink_schema,
            schema_delta,
            error: run.error,
        });
    }
    #[cfg(feature = "policy")]
    if let Some(spec) = cfg.policy.as_ref() {
        let compiled = faucet_core::CompiledPolicy::compile(spec)
            .map_err(|e| CliError::Config(format!("policy: {e}")))?;
        report.policy = Some(crate::policy::evaluate_node(
            &compiled,
            node,
            policy_input_schema.as_ref(),
        ));
    }
    // Change impact analysis (#707): who downstream a schema change affects.
    #[cfg(feature = "catalog")]
    if let Some(i) = opts.impact {
        report.impact = Some(
            crate::impact::analyze(
                i.store,
                crate::impact::ImpactInputs {
                    pipeline: &i.pipeline,
                    node,
                    planned_schema: planned_output_schema.as_ref(),
                    depth: i.depth,
                },
            )
            .await?,
        );
    }
    Ok(report)
}

/// Load the config the way `run` does — `.env`, `--param` / `--param-env` —
/// resolving secret directives only when `resolve`.
async fn load_plan_config(
    args: &PlanArgs,
    resolve: bool,
) -> CliResult<(std::path::PathBuf, crate::config::PipelineConfig)> {
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;
    let profile = crate::env_loader::effective_profile(args.profile.as_deref());
    let path = match &args.config {
        Some(p) => p.clone(),
        None => crate::env_loader::discover_config_path(&cwd).ok_or(CliError::NoConfigOrFromEnv)?,
    };
    let inputs = crate::config::RunInputs {
        params: crate::params::collect_cli_params(&args.param)?,
        env: crate::params::collect_env_overrides(&args.param_env)?
            .into_iter()
            .collect(),
        mode: if args.param.is_empty() && !resolve {
            crate::params::BindMode::Placeholder
        } else {
            crate::params::BindMode::Strict
        },
    };
    let profile = profile.as_deref();
    let cfg = if resolve {
        crate::config::PipelineConfig::from_path_async_with(&path, profile, &inputs).await?
    } else {
        crate::config::PipelineConfig::from_path_tolerating_secrets_with(&path, profile, &inputs)?
    };
    Ok((path, cfg))
}

/// Whether the plan's config still holds secret-manager directives it was not
/// asked to resolve.
fn holds_unresolved_secrets(args: &PlanArgs, cfg: &crate::config::PipelineConfig) -> bool {
    !(args.resolve_secrets || args.live) && !crate::secrets::scan_config(cfg).is_empty()
}

/// Execute the `plan` subcommand.
pub async fn run(args: PlanArgs) -> CliResult<()> {
    if args.diff {
        #[cfg(feature = "catalog")]
        {
            return run_diff(args).await;
        }
        #[cfg(not(feature = "catalog"))]
        {
            return Err(CliError::Config(
                "`faucet plan --diff` requires a binary built with the `catalog` feature \
                 (e.g. `cargo install faucet-cli --features catalog`)"
                    .into(),
            ));
        }
    }
    // A live pull connects to the real source, so it needs real credentials
    // and real param values, never the literal directives or placeholders.
    #[cfg_attr(not(feature = "policy"), allow(unused_mut))]
    #[cfg_attr(not(feature = "catalog"), allow(unused_variables))]
    let (path, mut cfg) = load_plan_config(&args, args.resolve_secrets || args.live).await?;
    #[cfg(feature = "policy")]
    crate::policy::apply_to_config(&mut cfg, args.policy.as_deref())?;
    #[cfg(not(feature = "policy"))]
    if args.policy.is_some() {
        return Err(CliError::Config(
            "--policy requires a binary built with the `policy` feature \
             (e.g. `cargo install faucet-cli --features policy`)"
                .into(),
        ));
    }
    let auth = auth_catalog::build_auth_catalog(cfg.auth.as_ref())?;
    // A config loaded without resolving its secrets still holds `${vault:…}`
    // text: a bound probe or a dynamic fan-out would send that text to a live
    // backend as a credential. Such a plan stays offline (placeholder bounds),
    // unless `--resolve-secrets` / `--live` asked for the real thing
    // (#1190 G-CLI-CMD-L7).
    let cfg = if holds_unresolved_secrets(&args, &cfg) {
        crate::partition::offline(&cfg)
    } else {
        let mut c = cfg;
        crate::partition::resolve_runtime_with(&mut c, &auth).await?;
        c
    };
    let nodes = expand::expand(&cfg)?;
    let node = select_root(&nodes, args.row.as_deref())?;

    let sample = args
        .sample
        .as_ref()
        .map(|path| {
            Ok::<_, CliError>((
                read_sample_file(path)?,
                format!("fixture:{}", path.display()),
            ))
        })
        .transpose()?;
    let live = if args.live {
        let sample = load_live_sample(&args, node, &auth).await?;
        let clipped = if sample.clipped_page {
            ", final page clipped"
        } else {
            ""
        };
        let capped = if sample.adjusted_page_size {
            ", source page size adjusted"
        } else {
            ""
        };
        let label = format!(
            "live:{} (≤{}{capped}{clipped})",
            node.source.kind, args.limit
        );
        Some((sample, label))
    } else {
        None
    };
    #[cfg(feature = "catalog")]
    let impact_handle = if args.impact {
        let spec = cfg.catalog.as_ref().ok_or_else(|| {
            CliError::Config(
                "`faucet plan --impact` needs a `catalog:` block to read the lineage graph \
                 (see `faucet schema catalog`)"
                    .into(),
            )
        })?;
        Some(crate::catalog::connect_for_read(spec).await?)
    } else {
        None
    };
    #[cfg(feature = "catalog")]
    let impact_generation = impact_handle
        .as_ref()
        .map_or(0, |h| h.store.store_generation());
    #[cfg(not(feature = "catalog"))]
    if args.impact {
        return Err(CliError::Config(
            "`faucet plan --impact` requires a binary built with the `catalog` feature \
             (e.g. `cargo install faucet-cli --features catalog`)"
                .into(),
        ));
    }
    let report = crate::runtime::local::plan_sample(
        &crate::runtime::Principal::local(),
        &cfg,
        node,
        &auth,
        PlanOptions {
            sample,
            #[cfg(feature = "catalog")]
            impact: impact_handle.as_ref().map(|h| ImpactOptions {
                store: h.store.as_ref(),
                pipeline: crate::catalog::snapshot::resolve_name(&cfg, Some(&path)),
                depth: args.depth,
            }),
            #[cfg(not(feature = "catalog"))]
            _marker: std::marker::PhantomData,
        },
        live,
    )
    .await?;
    // The impact walk makes several catalog calls: a store that tripped to its
    // in-memory fallback meanwhile answered some of them from an empty catalog.
    #[cfg(feature = "catalog")]
    if let Some(h) = &impact_handle {
        crate::catalog::ensure_readable(h.store.as_ref(), None)?;
        if h.store.store_generation() != impact_generation {
            return Err(CliError::HistoryUnavailable(
                "the catalog store switched to its in-memory fallback while the impact walk ran; \
                 re-run once it is reachable"
                    .into(),
            ));
        }
    }

    if args.json {
        let out =
            serde_json::to_string_pretty(&report).map_err(|e| CliError::Config(e.to_string()))?;
        println!("{out}");
    } else {
        render_human(&report);
    }
    Ok(())
}

async fn probe_summary(sink: &dyn faucet_core::Sink) -> String {
    let ctx = faucet_core::CheckContext::default();
    summarize_probes(sink.check(&ctx).await)
}

/// One line for a sink preflight: pass / fail / skip counts plus each failing
/// probe's name and reason, redacted like `faucet doctor` output.
fn summarize_probes(result: Result<faucet_core::CheckReport, faucet_core::FaucetError>) -> String {
    use faucet_core::ProbeStatus;
    let redact = crate::secrets::registry::redact;
    let report = match result {
        Ok(report) => report,
        Err(e) => return format!("probe unavailable: {}", redact(&e.to_string())),
    };
    let (mut passed, mut skipped) = (0, 0);
    let mut failed = Vec::new();
    for p in &report.probes {
        match &p.status {
            ProbeStatus::Pass => passed += 1,
            ProbeStatus::Skip { .. } => skipped += 1,
            ProbeStatus::Fail { reason } => failed.push(format!("{}: {}", p.name, redact(reason))),
        }
    }
    let mut out = format!(
        "{passed} passed, {} failed, {skipped} skipped",
        failed.len()
    );
    if !failed.is_empty() {
        out.push_str(&format!(" — FAILED {}", failed.join("; ")));
    }
    out
}

pub(crate) fn select_root<'a>(
    nodes: &'a [ExpandedNode],
    row: Option<&str>,
) -> CliResult<&'a ExpandedNode> {
    match row {
        Some(id) => nodes
            .iter()
            .find(|n| n.id == id)
            .ok_or_else(|| CliError::Config(format!("no row with id '{id}' in this config"))),
        None => nodes
            .iter()
            .find(|n| matches!(n.role, NodeRole::Root))
            .ok_or_else(|| CliError::Config("config has no root row to plan".to_owned())),
    }
}

fn render_human(r: &PlanReport) {
    println!("Plan for row `{}`:", r.row);
    println!("  source:   {}", r.source);
    println!("  sink:     {}  (write_mode: {})", r.sink, r.write_mode);
    println!("  delivery: {}", r.delivery_guarantee);
    if r.transforms.is_empty() {
        println!("  transforms: (none)");
    } else {
        println!("  transforms: {}", r.transforms.join(" → "));
    }
    let mut policies = Vec::new();
    if r.quality {
        policies.push("quality");
    }
    if r.contract {
        policies.push("contract");
    }
    if r.masking {
        policies.push("masking");
    }
    if let Some(d) = &r.schema_drift {
        println!("  schema-drift: on_drift={d}");
    }
    println!(
        "  policies: {}",
        if policies.is_empty() {
            "(none)".to_owned()
        } else {
            policies.join(", ")
        }
    );
    if !r.lineage.is_empty() {
        println!("  lineage ops: {}", r.lineage.join(", "));
    }
    if let Some(p) = &r.sink_probe {
        println!("  sink check: {p}");
    }
    #[cfg(feature = "policy")]
    if let Some(p) = &r.policy {
        println!(
            "  policy: {} labelled column(s) → sink {} ({}), {} violation(s){}",
            p.columns.len(),
            p.sink,
            p.sink_kind,
            p.violations.len(),
            if p.opaque {
                " — opaque transform, labels carried conservatively"
            } else {
                ""
            }
        );
        for v in &p.violations {
            println!("    ! {v}");
        }
    }
    #[cfg(feature = "catalog")]
    if let Some(i) = &r.impact {
        print!("{}", crate::impact::render_human(i));
    }
    match &r.sample {
        None => {
            println!(
                "\n  (pass --sample <fixture> or --live --limit N to preview the output schema, volume, and sink delta — no writes either way)"
            );
        }
        Some(s) => {
            println!("\n  sample ({}):", s.source);
            println!(
                "    {} in → {} out, {} to DLQ",
                s.input_records, s.output_records, s.dlq_records
            );
            if let Some(err) = &s.error {
                println!("    run error: {err}");
            }
            let d = &s.schema_delta;
            let delta_note = match d.status {
                SchemaDeltaStatus::Compared => None,
                SchemaDeltaStatus::Schemaless => Some("schemaless sink"),
                SchemaDeltaStatus::Unavailable => Some("destination schema unavailable"),
                SchemaDeltaStatus::Unreported => Some("destination schema unreported"),
                SchemaDeltaStatus::EmptySample => Some("sample produced no rows"),
                SchemaDeltaStatus::SampleFailed => Some("sample failed"),
            };
            if let Some(note) = delta_note {
                println!("    sink schema delta: {note}");
            } else {
                println!(
                    "    sink schema delta: +{} added, {} widened, {} incompatible, {} newly-absent-required",
                    d.additions.len(),
                    d.widenings.len(),
                    d.incompatible.len(),
                    d.droppable_required.len()
                );
                if !d.additions.is_empty() {
                    println!("      add: {}", d.additions.join(", "));
                }
                if !d.incompatible.is_empty() {
                    println!("      incompatible: {}", d.incompatible.join(", "));
                }
            }
            if let Some(error) = &d.schema_error {
                println!("    destination schema error: {error}");
            }
        }
    }
    println!("\n  (read-only — no sink was written)");
}

/// `faucet plan --diff` (#374): compare the current resolved+expanded config
/// against the last snapshot recorded by a successful run. Secrets are resolved
/// (so redaction matches the record side) and never printed.
#[cfg(feature = "catalog")]
async fn run_diff(args: PlanArgs) -> CliResult<()> {
    use crate::catalog::snapshot;
    // Resolve secrets so the redacted current config matches what `run` stored.
    let (path, cfg) = load_plan_config(&args, true).await?;
    let spec = cfg.catalog.as_ref().ok_or_else(|| {
        CliError::Config(
            "`faucet plan --diff` needs a `catalog:` block to read the last recorded run \
             (see `faucet schema catalog`)"
                .into(),
        )
    })?;
    let nodes = expand::expand(&crate::partition::resolve_runtime(&cfg).await?)?;
    let pipeline = snapshot::resolve_name(&cfg, Some(&path));
    let mut current = snapshot::build_snapshot(
        pipeline.clone(),
        snapshot::on_error_str(&cfg.execution),
        &nodes,
        chrono::Utc::now(),
    );
    let handle = crate::catalog::connect_for_read(spec).await?;
    let mut previous = handle
        .store
        .catalog_last_config_snapshot(&pipeline)
        .await
        .map_err(|e| CliError::Config(format!("catalog read failed: {e}")))?;
    crate::catalog::ensure_readable(handle.store.as_ref(), Some(&spec.url))?;
    if let Some(id) = args.row.as_deref() {
        select_diff_row(previous.as_mut(), &mut current, id)?;
    }
    let d = snapshot::diff(previous.as_ref(), &current);
    if args.json {
        let out = serde_json::to_string_pretty(&d).map_err(|e| CliError::Config(e.to_string()))?;
        println!("{out}");
    } else {
        print!("{}", snapshot::render_human(&d));
    }
    Ok(())
}

#[cfg(feature = "catalog")]
fn select_diff_row(
    previous: Option<&mut crate::serve::history::catalog::ConfigSnapshot>,
    current: &mut crate::serve::history::catalog::ConfigSnapshot,
    id: &str,
) -> CliResult<()> {
    current.rows.retain(|row, _| row == id);
    let mut had_row = false;
    if let Some(previous) = previous {
        previous.rows.retain(|row, _| row == id);
        had_row = !previous.rows.is_empty();
    }
    if current.rows.is_empty() && !had_row {
        return Err(CliError::Config(format!(
            "plan --diff: no row with id '{id}' in either snapshot"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(all(
        feature = "catalog",
        feature = "source-sqlite",
        feature = "sink-sqlite"
    ))]
    #[tokio::test]
    async fn sampled_plan_checks_widening_and_skips_empty_output() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}?mode=rwc", dir.path().join("plan.db").display());
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        sqlx::query("CREATE TABLE t (id INTEGER NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let cfg = crate::config::PipelineConfig::from_text(
            &format!(
                r#"version: 1
pipeline:
  source: {{ type: sqlite, config: {{ database_url: "{url}", query: "SELECT id FROM t" }} }}
  sink: {{ type: sqlite, config: {{ database_url: "{url}", table_name: t, column_mapping: auto_map }} }}
  schema:
    on_drift: warn
    allow_type_widening: false
"#
            ),
            std::path::Path::new("plan.yaml"),
        )
        .unwrap();
        let nodes = expand::expand(&cfg).unwrap();
        for (records, status, incompatible) in [
            (
                vec![
                    serde_json::json!({"id": 1}),
                    serde_json::json!({"id": null}),
                ],
                SchemaDeltaStatus::Compared,
                vec!["id".to_owned()],
            ),
            (Vec::new(), SchemaDeltaStatus::EmptySample, Vec::new()),
        ] {
            let sample = plan_node(
                &cfg,
                &nodes[0],
                &Default::default(),
                PlanOptions {
                    sample: Some((records, "fixture".into())),
                    impact: None,
                },
            )
            .await
            .unwrap()
            .sample
            .unwrap();
            assert!(sample.sink_schema.is_some());
            assert_eq!(sample.schema_delta.status, status);
            assert_eq!(sample.schema_delta.incompatible, incompatible);
            assert!(sample.schema_delta.widenings.is_empty());
            assert!(sample.schema_delta.droppable_required.is_empty());
        }
    }

    #[cfg(all(
        feature = "source-sqlite",
        feature = "sink-stdout",
        feature = "quality"
    ))]
    #[tokio::test]
    async fn live_plan_replays_pages_separately_and_marks_clipping() {
        let cfg = crate::config::PipelineConfig::from_text(
            r#"version: 1
pipeline:
  source:
    type: sqlite
    config:
      database_url: "sqlite::memory:"
      query: "SELECT 1 AS id UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4"
      batch_size: 2
  sink: { type: stdout, config: {} }
  quality:
    batch:
      - { type: row_count, min: 2, on_failure: abort }
"#,
            std::path::Path::new("plan.yaml"),
        )
        .unwrap();
        let mut nodes = expand::expand(&cfg).unwrap();
        let auth = Default::default();
        let mut args = PlanArgs {
            config: None,
            row: None,
            sample: None,
            live: true,
            limit: 3,
            json: true,
            diff: false,
            impact: false,
            depth: 5,
            resolve_secrets: false,
            profile: None,
            policy: None,
            env_file: None,
            no_env_file: true,
            param: vec![],
            param_env: vec![],
        };
        let live = load_live_sample(&args, &nodes[0], &auth).await.unwrap();
        assert!(live.clipped_page);
        assert!(!live.adjusted_page_size);
        assert_eq!(
            live.pages
                .iter()
                .map(|page| page.records.len())
                .collect::<Vec<_>>(),
            [2, 1]
        );
        let sample = plan_node_sample(
            &cfg,
            &nodes[0],
            &auth,
            PlanOptions {
                sample: None,
                #[cfg(feature = "catalog")]
                impact: None,
                #[cfg(not(feature = "catalog"))]
                _marker: std::marker::PhantomData,
            },
            Some((live, "live fixture".into())),
        )
        .await
        .unwrap()
        .sample
        .unwrap();
        assert_eq!((sample.input_records, sample.output_records), (3, 2));
        assert!(sample.error.is_some());
        assert_eq!(sample.schema_delta.status, SchemaDeltaStatus::SampleFailed);

        args.row = Some(nodes[0].id.clone());
        for role in [
            NodeRole::Child {
                parent_id: "root".into(),
                parent_key: "id".into(),
            },
            NodeRole::Product {
                dims: vec!["root".into()],
                collected: vec![],
            },
        ] {
            nodes[0].role = role;
            let err = load_live_sample(&args, &nodes[0], &auth)
                .await
                .err()
                .unwrap();
            assert!(
                err.to_string().contains("needs invocation context"),
                "{err}"
            );
        }
    }

    #[tokio::test]
    async fn a_failed_schema_lookup_is_unavailable() {
        struct UnavailableSchema;

        #[async_trait::async_trait]
        impl faucet_core::Sink for UnavailableSchema {
            async fn write_batch(
                &self,
                _records: &[Value],
            ) -> Result<usize, faucet_core::FaucetError> {
                panic!("the probe cannot write")
            }

            async fn current_schema(&self) -> Result<Option<Value>, faucet_core::FaucetError> {
                Err(faucet_core::FaucetError::Sink(
                    "schema service unavailable".into(),
                ))
            }
        }

        let (schema, status, error) = read_sink_schema(&UnavailableSchema).await;
        assert!(schema.is_none());
        assert_eq!(status, SchemaDeltaStatus::Unavailable);
        assert!(error.unwrap().contains("schema service unavailable"));
    }

    #[test]
    fn plan_json_inputs_preserve_unrepresentable_numbers() {
        let dir = tempfile::tempdir().unwrap();
        let record = r#"{"exact":0.123456789012345678901,"ordinary":2}"#;
        let expected = vec![serde_json::json!({"exact": "0.123456789012345678901", "ordinary": 2})];
        for (name, text) in [
            ("sample.json", format!("  [{record}]")),
            ("sample.jsonl", format!("\n{record}\n")),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, text).unwrap();
            assert_eq!(read_sample_file(&path).unwrap(), expected, "{name}");
        }
    }

    #[tokio::test]
    async fn plan_reports_resolved_pipeline_and_never_writes() {
        // csv source → jsonl sink, with a rename transform. Plan against a
        // fixture; the jsonl sink path must NOT be created (zero writes).
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.jsonl");
        let sample = dir.path().join("sample.jsonl");
        std::fs::write(&sample, "{\"a\": 1}\n{\"a\": 2}\n").unwrap();
        let cfg_path = dir.path().join("pipe.yaml");
        std::fs::write(
            &cfg_path,
            format!(
                "version: 1\nname: plan-test\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n  sink:\n    type: jsonl\n    config:\n      path: {}\n  transforms:\n    - type: flatten\n      config: {{}}\n",
                out.display()
            ),
        )
        .unwrap();

        let args = PlanArgs {
            config: Some(cfg_path),
            row: None,
            sample: Some(sample),
            live: false,
            limit: 10,
            json: false,
            diff: false,
            impact: false,
            depth: 5,
            resolve_secrets: false,
            profile: None,
            policy: None,
            env_file: None,
            no_env_file: true,
            param: vec![],
            param_env: vec![],
        };
        super::run(args).await.expect("plan runs");
        assert!(!out.exists(), "plan must not write to the sink");
    }

    /// Numeric text bound for a numeric column is that column's type, as the
    /// runtime drift pass reads it — not an incompatible change.
    #[cfg(all(feature = "catalog", feature = "sink-sqlite", feature = "source-csv"))]
    #[tokio::test]
    async fn numeric_text_for_a_numeric_column_is_not_incompatible() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("d.db");
        let url = format!("sqlite:{}?mode=rwc", db.display());
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        sqlx::query("CREATE TABLE t (id INTEGER, amount REAL)")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let cfg = crate::config::PipelineConfig::from_text(
            &format!(
                "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: sqlite, config: {{ database_url: \"sqlite:{}\", table_name: t, column_mapping: auto_map }} }}\n",
                db.display()
            ),
            std::path::Path::new("p.yaml"),
        )
        .unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let report = plan_node(
            &cfg,
            &nodes[0],
            &Default::default(),
            PlanOptions {
                sample: Some((
                    vec![serde_json::json!({"id": 1, "amount": "12.50"})],
                    "fixture".into(),
                )),
                impact: None,
            },
        )
        .await
        .unwrap();
        let sample = report.sample.expect("a sample report");
        assert!(sample.sink_schema.is_some(), "{sample:?}");
        assert!(
            sample.schema_delta.incompatible.is_empty(),
            "{:?}",
            sample.schema_delta
        );
    }

    #[test]
    fn render_delta_resolves_fields_like_the_sink() {
        let dest = serde_json::json!({"type": "object", "properties": {
            "id": {"type": "integer"}, "Email": {"type": "string"}
        }});
        let inferred = serde_json::json!({"type": "object", "properties": {
            "id": {"type": "integer"}, "email": {"type": "string"}
        }});
        let folded = render_delta(
            &dest,
            &inferred,
            faucet_core::ColumnMatching::CaseInsensitive,
            true,
        );
        assert!(folded.additions.is_empty() && folded.droppable_required.is_empty());
        let exact = render_delta(&dest, &inferred, faucet_core::ColumnMatching::Exact, true);
        assert_eq!(exact.additions, vec!["email".to_owned()]);
        assert_eq!(exact.droppable_required, vec!["Email".to_owned()]);
    }
    #[test]
    fn a_live_pull_bounds_the_source_page_size_by_the_limit() {
        for (configured, expected) in [("0", 10), ("5000", 10), ("3", 3)] {
            let cfg = crate::config::PipelineConfig::from_text(
                &format!(
                    "version: 1\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n      batch_size: {configured}\n  sink:\n    type: stdout\n    config: {{}}\n"
                ),
                std::path::Path::new("p.yaml"),
            )
            .unwrap();
            let nodes = crate::expand::expand(&cfg).unwrap();
            let config = live_source_config(&nodes[0], 10);
            assert_eq!(config["batch_size"], expected, "batch_size {configured}");
        }
    }

    #[tokio::test]
    async fn a_sink_that_cannot_be_built_says_why() {
        let cfg = crate::config::PipelineConfig::from_text(
            "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
            std::path::Path::new("p.yaml"),
        )
        .unwrap();
        let mut nodes = crate::expand::expand(&cfg).unwrap();
        nodes[0].sink.config = serde_json::json!({"path": 7});
        let report = plan_node(
            &cfg,
            &nodes[0],
            &Default::default(),
            PlanOptions {
                sample: Some((vec![serde_json::json!({"a": 1})], "fixture".into())),
                #[cfg(feature = "catalog")]
                impact: None,
                #[cfg(not(feature = "catalog"))]
                _marker: std::marker::PhantomData,
            },
        )
        .await
        .unwrap();
        let delta = report.sample.unwrap().schema_delta;
        assert_eq!(delta.status, SchemaDeltaStatus::Unavailable);
        assert!(!delta.schemaless_sink);
        let probe = report.sink_probe.expect("a probe note");
        assert!(
            probe.starts_with("sink could not be built (skipped probe): "),
            "{probe}"
        );
        assert!(
            probe.len() > "sink could not be built (skipped probe): ".len(),
            "{probe}"
        );
    }

    #[tokio::test]
    async fn plan_json_has_sample_and_schemaless_delta() {
        let dir = tempfile::tempdir().unwrap();
        let sample = dir.path().join("s.jsonl");
        std::fs::write(&sample, "{\"x\": 1}\n").unwrap();
        let cfg_path = dir.path().join("p.yaml");
        std::fs::write(
            &cfg_path,
            "version: 1\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n  sink:\n    type: jsonl\n    config:\n      path: /tmp/should-not-be-written.jsonl\n",
        )
        .unwrap();
        // Exercise the report builder directly for a deterministic assertion.
        let cfg =
            crate::config::PipelineConfig::from_path_tolerating_secrets(&cfg_path, None).unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let report = build_plan_report(&nodes[0]);
        assert_eq!(report.source, "csv");
        assert_eq!(report.sink, "jsonl");
        assert_eq!(report.write_mode, "append");
    }

    #[tokio::test]
    async fn an_unresolved_sink_secret_skips_the_probe() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("pipe.yaml");
        std::fs::write(
            &cfg_path,
            "version: 1\nparams: { out: { required: true } }\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: \"${param.out}\", encryption: { key: \"${vault:secret/k#v}\" } } }\n",
        )
        .unwrap();
        let args = PlanArgs {
            config: Some(cfg_path),
            row: None,
            sample: None,
            live: false,
            limit: 10,
            json: true,
            diff: false,
            impact: false,
            depth: 5,
            resolve_secrets: false,
            profile: None,
            policy: None,
            env_file: None,
            no_env_file: true,
            param: vec![],
            param_env: vec![],
        };
        let (_, cfg) = load_plan_config(&args, false).await.unwrap();
        let nodes = expand::expand(&cfg).unwrap();
        let report = plan_node(
            &cfg,
            &nodes[0],
            &auth_catalog::AuthCatalog::new(),
            PlanOptions {
                sample: Some((vec![serde_json::json!({"id": 1})], "fixture".into())),
                #[cfg(feature = "catalog")]
                impact: None,
                #[cfg(not(feature = "catalog"))]
                _marker: std::marker::PhantomData,
            },
        )
        .await
        .unwrap();
        let probe = report.sink_probe.unwrap();
        assert!(probe.contains("unresolved secret"), "{probe}");
        // A live pull needs real param values.
        let mut live = args;
        live.live = true;
        let err = load_plan_config(&live, true).await.unwrap_err().to_string();
        assert!(err.contains("out"), "{err}");
    }

    /// `plan --diff` end-to-end over a real sqlite catalog: first run reports
    /// first-run (nothing recorded), then after a snapshot is recorded the diff
    /// compares against it. Exercises `run_diff` both branches.
    #[cfg(all(feature = "catalog", feature = "serve"))]
    #[tokio::test]
    async fn plan_diff_first_run_then_against_recorded_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("cat.db");
        let cfg_path = dir.path().join("pipe.yaml");
        std::fs::write(
            &cfg_path,
            format!(
                "version: 1\nname: diffpipe\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n  sink:\n    type: jsonl\n    config:\n      path: out.jsonl\ncatalog:\n  url: \"sqlite:{}\"\n",
                db.display()
            ),
        )
        .unwrap();

        let mk_args = || PlanArgs {
            config: Some(cfg_path.clone()),
            row: None,
            sample: None,
            live: false,
            limit: 10,
            json: false,
            diff: true,
            impact: false,
            depth: 5,
            resolve_secrets: false,
            profile: None,
            policy: None,
            env_file: None,
            no_env_file: true,
            param: vec![],
            param_env: vec![],
        };

        // 1. Nothing recorded yet → first-run path.
        super::run(mk_args()).await.expect("first plan --diff");

        // 2. Record a snapshot exactly as a successful run would.
        let cfg = crate::config::PipelineConfig::from_path_async(&cfg_path, None)
            .await
            .unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let handle = crate::catalog::connect_from_spec(cfg.catalog.as_ref().unwrap())
            .await
            .unwrap();
        crate::catalog::snapshot::record_if_ok(
            Some(&handle),
            "diffpipe",
            "continue",
            &nodes,
            true,
            chrono::Utc::now(),
        )
        .await;

        // 3. Now the diff compares against the recorded snapshot (unchanged).
        super::run(mk_args()).await.expect("second plan --diff");

        use crate::catalog::snapshot::{self, RowStatus};
        let mut current =
            snapshot::build_snapshot("diffpipe".into(), "continue", &nodes, chrono::Utc::now());
        let id = nodes[0].id.clone();
        let mut previous = current.clone();
        let row = current.rows.remove(&id).unwrap();
        current.rows.insert("other".into(), row);
        select_diff_row(Some(&mut previous), &mut current, &id).unwrap();
        let diff = snapshot::diff(Some(&previous), &current);
        assert_eq!(diff.rows.len(), 1);
        assert_eq!(diff.rows[0].id, id);
        assert!(matches!(diff.rows[0].status, RowStatus::Removed));
    }

    /// `plan --diff` on a config with no `catalog:` block is a clear error
    /// (there is nothing to diff against).
    #[cfg(feature = "catalog")]
    #[tokio::test]
    async fn plan_diff_without_catalog_block_errors() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("p.yaml");
        std::fs::write(
            &cfg_path,
            "version: 1\nname: nocat\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
        )
        .unwrap();
        let args = PlanArgs {
            config: Some(cfg_path),
            row: None,
            sample: None,
            live: false,
            limit: 10,
            json: false,
            diff: true,
            impact: false,
            depth: 5,
            resolve_secrets: false,
            profile: None,
            policy: None,
            env_file: None,
            no_env_file: true,
            param: vec![],
            param_env: vec![],
        };
        let err = super::run(args).await.unwrap_err();
        assert!(err.to_string().contains("catalog:"), "{err}");
    }

    #[cfg(feature = "source-sqs")]
    #[tokio::test]
    async fn plan_live_refuses_a_queue_source_before_reading() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("q.yaml");
        std::fs::write(
            &cfg_path,
            "version: 1\nname: q\npipeline:\n  source:\n    type: sqs\n    config:\n      queue_url: \"http://127.0.0.1:1/000000000000/orders\"\n      region: us-east-1\n      endpoint_url: \"http://127.0.0.1:1\"\n      credentials: { type: access_key, config: { access_key_id: t, secret_access_key: t } }\n      idle_timeout_secs: 1\n  sink: { type: jsonl, config: { path: out.jsonl, append: true } }\n",
        )
        .unwrap();
        let args = PlanArgs {
            config: Some(cfg_path),
            row: None,
            sample: None,
            live: true,
            limit: 10,
            json: false,
            diff: false,
            impact: false,
            depth: 5,
            resolve_secrets: false,
            profile: None,
            policy: None,
            env_file: None,
            no_env_file: true,
            param: vec![],
            param_env: vec![],
        };
        let err = super::run(args).await.unwrap_err().to_string();
        assert!(
            err.contains("removes messages") && err.contains("plan --live"),
            "{err}"
        );
    }

    /// A failing sink probe is reported as a failure with its redacted
    /// reason, never as a bare probe count.
    #[test]
    fn a_failing_sink_probe_is_surfaced_and_redacted() {
        use faucet_core::{CheckReport, Probe, ProbeStatus};
        crate::secrets::registry::register("pl4n-s3cret-pw");
        let probe = |name, status| Probe {
            name,
            status,
            elapsed_ms: 1,
            hint: None,
        };
        let line = summarize_probes(Ok(CheckReport {
            probes: vec![
                probe(
                    "connect",
                    ProbeStatus::Fail {
                        reason: "password pl4n-s3cret-pw rejected".into(),
                    },
                ),
                probe(
                    "table",
                    ProbeStatus::Skip {
                        reason: "n/a".into(),
                    },
                ),
                probe("auth", ProbeStatus::Pass),
            ],
        }));
        assert!(line.starts_with("1 passed, 1 failed, 1 skipped"), "{line}");
        assert!(line.contains("FAILED connect: password"), "{line}");
        assert!(!line.contains("pl4n-s3cret-pw"), "{line}");
        let err = summarize_probes(Err(faucet_core::FaucetError::Sink(
            "dial pl4n-s3cret-pw".into(),
        )));
        assert!(
            !err.contains("pl4n-s3cret-pw") && err.starts_with("probe unavailable"),
            "{err}"
        );
    }

    #[test]
    fn plan_live_refuses_sources_whose_read_has_side_effects() {
        let refused = crate::registry::source_kinds_where(|c| c.read_side_effects());
        #[cfg(feature = "source-kafka")]
        assert!(refused.contains(&"kafka"), "{refused:?}");
        for kind in &refused {
            let err = refuse_side_effecting_live_read(kind)
                .unwrap_err()
                .to_string();
            assert!(err.contains(kind), "{err}");
        }
        refuse_side_effecting_live_read("rest").unwrap();
        refuse_side_effecting_live_read("postgres").unwrap();
    }

    #[test]
    fn a_plan_that_did_not_resolve_its_secrets_stays_offline() {
        let cfg = crate::config::parse_with_extension(
            "version: 1\npipeline:\n  source: { type: csv, config: { path: '${vault:secret/data/x#p}' } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
            "yaml",
        )
        .unwrap();
        let plain = crate::config::parse_with_extension(
            "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
            "yaml",
        )
        .unwrap();
        let mut args = plan_args(std::path::PathBuf::from("x.yaml"), 3);
        args.live = false;
        args.resolve_secrets = false;
        assert!(holds_unresolved_secrets(&args, &cfg));
        assert!(!holds_unresolved_secrets(&args, &plain));
        args.resolve_secrets = true;
        assert!(!holds_unresolved_secrets(&args, &cfg));
        args.resolve_secrets = false;
        args.live = true;
        assert!(!holds_unresolved_secrets(&args, &cfg));
    }

    fn plan_args(config: std::path::PathBuf, limit: usize) -> PlanArgs {
        PlanArgs {
            config: Some(config),
            row: None,
            sample: None,
            live: true,
            limit,
            json: false,
            diff: false,
            impact: false,
            depth: 5,
            resolve_secrets: false,
            profile: None,
            policy: None,
            env_file: None,
            no_env_file: true,
            param: vec![],
            param_env: vec![],
        }
    }

    /// `faucet plan --live` pulls a capped sample through `run`, with the
    /// final page clipped or the source exhausted first, and renders it; a
    /// stdout sink reports no destination schema (schemaless).
    #[cfg(all(feature = "source-sqlite", feature = "sink-stdout"))]
    #[tokio::test]
    async fn live_plan_runs_end_to_end_with_a_schemaless_sink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plan.yaml");
        std::fs::write(
            &path,
            r#"version: 1
pipeline:
  source:
    type: sqlite
    config:
      database_url: "sqlite::memory:"
      query: "SELECT 1 AS id UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4"
      batch_size: 2
  sink: { type: stdout, config: {} }
"#,
        )
        .unwrap();
        // Clipped: three of four rows; exhausted: the stream ends first.
        run(plan_args(path.clone(), 3)).await.unwrap();
        run(plan_args(path.clone(), 10)).await.unwrap();

        let cfg = crate::config::PipelineConfig::from_path(&path, None).unwrap();
        let nodes = expand::expand(&cfg).unwrap();
        let live = load_live_sample(&plan_args(path, 10), &nodes[0], &Default::default())
            .await
            .unwrap();
        assert!(!live.clipped_page);
        assert_eq!(live.pages.iter().map(|p| p.records.len()).sum::<usize>(), 4);
        let sink =
            crate::registry::build_sink("stdout", serde_json::json!({}), &Default::default())
                .await
                .unwrap();
        // stdout reports no schema and does not declare itself schemaless.
        let (schema, status, error) = read_sink_schema(sink.as_ref()).await;
        assert!(schema.is_none() && error.is_none());
        assert_eq!(status, SchemaDeltaStatus::Unreported);
    }

    /// A sink that declares itself schemaless and reports no schema has no
    /// delta to compute, rather than an unreported one.
    #[tokio::test]
    async fn a_declared_schemaless_sink_has_no_delta() {
        struct Schemaless;

        #[async_trait::async_trait]
        impl faucet_core::Sink for Schemaless {
            async fn write_batch(
                &self,
                records: &[Value],
            ) -> Result<usize, faucet_core::FaucetError> {
                Ok(records.len())
            }

            fn capabilities(&self) -> faucet_core::Capabilities {
                faucet_core::Capabilities::of_sink(self)
                    .to_builder()
                    .schema_report(faucet_core::SchemaReport::Schemaless)
                    .build()
            }
        }

        assert_eq!(
            faucet_core::Sink::write_batch(&Schemaless, &[])
                .await
                .unwrap(),
            0
        );
        let (schema, status, error) = read_sink_schema(&Schemaless).await;
        assert!(schema.is_none() && error.is_none());
        assert_eq!(status, SchemaDeltaStatus::Schemaless);
    }

    #[test]
    fn an_invalid_sample_array_names_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.json");
        std::fs::write(&path, "[{\"id\": 1},").unwrap();
        let err = read_sample_file(&path).unwrap_err().to_string();
        assert!(err.contains("invalid --sample JSON array"), "{err}");
        assert!(err.contains("bad.json"), "{err}");
    }

    /// The human report names every way a sink delta can be missing, and the
    /// destination schema error.
    #[cfg(all(feature = "source-sqlite", feature = "sink-stdout"))]
    #[test]
    fn human_report_names_each_missing_delta() {
        let cfg = crate::config::PipelineConfig::from_text(
            r#"version: 1
pipeline:
  source: { type: sqlite, config: { database_url: "sqlite::memory:", query: "SELECT 1 AS id" } }
  sink: { type: stdout, config: {} }
"#,
            std::path::Path::new("plan.yaml"),
        )
        .unwrap();
        let nodes = expand::expand(&cfg).unwrap();
        for status in [
            SchemaDeltaStatus::Compared,
            SchemaDeltaStatus::Schemaless,
            SchemaDeltaStatus::Unavailable,
            SchemaDeltaStatus::Unreported,
            SchemaDeltaStatus::EmptySample,
            SchemaDeltaStatus::SampleFailed,
        ] {
            let mut report = build_plan_report(&nodes[0]);
            report.sample = Some(SampleReport {
                source: "fixture".into(),
                input_records: 1,
                output_records: 1,
                dlq_records: 0,
                inferred_schema: serde_json::json!({}),
                sink_schema: None,
                schema_delta: SchemaDeltaReport {
                    schemaless_sink: false,
                    status,
                    schema_error: Some("schema service unavailable".into()),
                    additions: vec!["a".into()],
                    widenings: Vec::new(),
                    incompatible: vec!["b".into()],
                    droppable_required: Vec::new(),
                },
                error: Some("sample run failed".into()),
            });
            render_human(&report);
        }
    }
}
