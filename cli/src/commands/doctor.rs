//! `faucet doctor` — preflight probes for every connector in a config (#126).
//!
//! Expands the config, builds each **root** invocation's source / sink / state
//! store, and runs their non-mutating `check()` probes concurrently (bounded by
//! a semaphore, each wrapped in a per-probe timeout). Prints a green/red
//! checklist (or `--json`) and exits with the number of failed probes
//! (clamped to 255).
//!
//! Child invocations are listed but not probed: their configs depend on parent
//! records that only exist at run time (same limitation as `faucet preview`).

use crate::auth_catalog::{AuthCatalog, build_auth_catalog};
use crate::cli::DoctorArgs;
use crate::config::{ConnectorSpec, PipelineConfig, StateStoreSpec};
use crate::error::{CliError, CliResult};
use crate::expand::{ExpandedNode, NodeRole, expand};
use crate::registry::{build_sink, build_source};
use crate::secrets::registry::redact;
use crate::state::build_state_store;
use faucet_core::check::{CheckContext, CheckReport, Probe, ProbeStatus};
use serde::Serialize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// A single probe enriched with the role + connector it came from. This is the
/// `--json` shape for each probe.
#[derive(Debug, Serialize)]
pub struct ProbeOut {
    pub role: &'static str,
    pub connector: String,
    pub name: &'static str,
    #[serde(flatten)]
    pub status: ProbeStatus,
    pub elapsed_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl ProbeOut {
    fn from_probe(role: &'static str, connector: String, p: Probe) -> Self {
        Self {
            role,
            connector,
            name: p.name,
            status: p.status,
            elapsed_ms: p.elapsed_ms,
            hint: p.hint,
        }
    }
}

/// One expanded invocation and its probes (the `--json` per-invocation shape).
#[derive(Debug, Serialize)]
pub struct InvocationOut {
    pub id: String,
    pub probes: Vec<ProbeOut>,
    /// The derived end-to-end delivery guarantee for this invocation (#292),
    /// e.g. `"effectively-once (atomic watermark)"`. `None` for synthetic
    /// entries (lineage transport).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
    // Connector kinds for the human header; not part of the JSON contract.
    #[serde(skip)]
    pub source_kind: String,
    #[serde(skip)]
    pub sink_kind: String,
}

/// Execute the `doctor` subcommand.
pub async fn run(args: DoctorArgs) -> CliResult<()> {
    let overall = Instant::now();
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;
    let profile = crate::env_loader::effective_profile(args.profile.as_deref());
    let path = match args.config {
        Some(p) => p,
        None => crate::env_loader::discover_config_path(&cwd).ok_or(CliError::NoConfigOrFromEnv)?,
    };

    let t_cfg = Instant::now();
    #[cfg_attr(not(feature = "policy"), allow(unused_mut))]
    let inputs = crate::config::RunInputs {
        params: crate::params::collect_cli_params(&args.param)?,
        env: crate::params::collect_env_overrides(&args.param_env)?
            .into_iter()
            .collect(),
        mode: if args.offline && args.param.is_empty() {
            crate::params::BindMode::Placeholder
        } else {
            crate::params::BindMode::Strict
        },
    };
    // `--offline` is credential-free: secret directives stay unresolved.
    #[cfg_attr(not(feature = "policy"), allow(unused_mut))]
    let mut cfg = if args.offline {
        PipelineConfig::from_path_tolerating_secrets_with(&path, profile.as_deref(), &inputs)?
    } else {
        PipelineConfig::from_path_async_with(&path, profile.as_deref(), &inputs).await?
    };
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
    let cfg_ms = t_cfg.elapsed().as_millis();

    // `--offline`: run only the static config lints — no connectors built, no
    // network (not even a partition probe), no credentials. Fast, CI-friendly,
    // and credential-free. The vars lint reads the composed document, so a
    // reference in an `extends:` / `!include` file counts.
    if args.offline {
        let nodes = expand(&crate::partition::offline(&cfg))?;
        let raw = crate::compose::compose(&path, profile.as_deref())
            .or_else(|_| std::fs::read_to_string(&path))
            .unwrap_or_default();
        let findings = lint_config(&cfg, &nodes, &raw);
        let errors = render_lints(&path, &findings, args.json);
        if errors > 0 {
            return Err(CliError::DoctorFailed { failed: errors });
        }
        return Ok(());
    }
    let nodes = expand(&crate::partition::resolve_runtime(&cfg).await?)?;

    let auth = build_auth_catalog(cfg.auth.as_ref())?;
    let ctx = CheckContext {
        timeout: Duration::from_secs(args.timeout_secs),
    };
    // Same derivation as `faucet run`, so the SLA probes read the same
    // state keys the executor writes.
    let pipeline_name = cfg.name.clone().unwrap_or_else(|| {
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("pipeline")
            .to_owned()
    });

    let roots: Vec<&ExpandedNode> = nodes
        .iter()
        .filter(|n| matches!(n.role, NodeRole::Root))
        .collect();
    let n_children = nodes.len() - roots.len();

    let mut invocations = probe_roots(
        &nodes,
        &auth,
        &ctx,
        cfg.sla.as_ref(),
        cfg.profiling.as_ref(),
        &pipeline_name,
    )
    .await;

    // Lineage transport reachability — one pipeline-wide probe (the `lineage:`
    // block is top-level, not per-row), rendered as its own invocation entry so
    // it isn't duplicated across roots.
    #[cfg(feature = "lineage")]
    if let Some(inv) = probe_lineage(cfg.lineage.as_ref()).await {
        invocations.push(inv);
    }

    if let Some(inv) = probe_auth_persist(cfg.auth.as_ref()).await {
        invocations.push(inv);
    }

    if let Some(inv) = probe_undescribed_plugins(&crate::registry::undescribed_plugins()) {
        invocations.push(inv);
    }

    redact_invocations(&mut invocations);
    let (_passed, failed, _skipped) = tally(&invocations);

    if args.json {
        let v = build_json(&path, overall.elapsed().as_millis(), &invocations);
        println!(
            "{}",
            serde_json::to_string_pretty(&v).expect("doctor json serializes")
        );
    } else {
        render_human(
            cfg_ms,
            roots.len(),
            n_children,
            overall.elapsed(),
            &invocations,
        );
    }

    if failed > 0 {
        return Err(CliError::DoctorFailed { failed });
    }
    Ok(())
}

/// Build the three connectors for one invocation and run their probes. When an
/// `sla:` block is configured, `sla` carries the spec plus the invocation's
/// base state key so the persisted SLA history can be probed read-only
/// (staleness vs `max_staleness_secs`, volume-baseline warm-up).
#[allow(clippy::too_many_arguments)]
pub async fn probe_invocation(
    id: String,
    source: ConnectorSpec,
    sink: ConnectorSpec,
    state: Option<StateStoreSpec>,
    auth: &AuthCatalog,
    ctx: &CheckContext,
    sla: Option<(crate::sla::SlaSpec, String)>,
    profiling: Option<(faucet_core::ProfilingSpec, String)>,
) -> InvocationOut {
    let mut probes = Vec::new();

    match bounded(
        ctx,
        build_source(&source.kind, source.config.clone(), auth, None),
    )
    .await
    {
        Ok(src) => {
            probes.extend(collect_probes("source", src.connector_name(), ctx, src.check(ctx)).await)
        }
        Err(e) => probes.push(construct_fail("source", &source.kind, &e)),
    }

    if let Some(path) = crate::registry::absent_local_sink_file(&sink.kind, &sink.config) {
        probes.push(absent_sink_probe(&sink.kind, &path));
    } else {
        match bounded(ctx, build_sink(&sink.kind, sink.config.clone(), auth)).await {
            Ok(snk) => probes
                .extend(collect_probes("sink", snk.connector_name(), ctx, snk.check(ctx)).await),
            Err(e) => probes.push(construct_fail("sink", &sink.kind, &e)),
        }
    }

    let mut store = None;
    if let Some(spec) = state {
        match bounded(ctx, build_state_store(&spec)).await {
            Ok(st) => {
                probes.extend(collect_probes("state", &spec.kind, ctx, st.check(ctx)).await);
                store = Some(st);
            }
            Err(e) => probes.push(construct_fail("state", &spec.kind, &e)),
        }
    }
    probes.extend(stateful_probes(ctx, store.as_ref(), sla, profiling).await);

    InvocationOut {
        id,
        probes,
        delivery: None,
        source_kind: source.kind,
        sink_kind: sink.kind,
    }
}

/// The read-only SLA and column-profiling probes over a row's state store.
async fn stateful_probes(
    ctx: &CheckContext,
    store: Option<&Arc<dyn faucet_core::StateStore>>,
    sla: Option<(crate::sla::SlaSpec, String)>,
    profiling: Option<(faucet_core::ProfilingSpec, String)>,
) -> Vec<ProbeOut> {
    let mut probes = Vec::new();
    if let Some((spec, base_key)) = sla {
        let now = chrono::Utc::now().timestamp();
        let sla_probes = tokio::time::timeout(
            ctx.timeout,
            crate::sla::doctor_probes(&spec, store, &base_key, now),
        )
        .await
        .unwrap_or_else(|_| {
            vec![Probe::fail(
                "history",
                ctx.timeout,
                "SLA state read timed out",
            )]
        });
        probes.extend(
            sla_probes
                .into_iter()
                .map(|p| ProbeOut::from_probe("sla", "sla".to_string(), p)),
        );
    }
    // Column-profiling baseline (#708): read-only depth / warm-up state.
    if let Some((spec, base_key)) = profiling {
        let probes_out = tokio::time::timeout(
            ctx.timeout,
            crate::profiling::doctor_probes(&spec, store, &base_key),
        )
        .await
        .unwrap_or_else(|_| {
            vec![Probe::fail(
                "baseline",
                ctx.timeout,
                "profiling state read timed out",
            )]
        });
        probes.extend(
            probes_out
                .into_iter()
                .map(|p| ProbeOut::from_probe("profiling", "profiling".to_string(), p)),
        );
    }
    probes
}

/// One probe per connector plugin registered without a descriptor (RFC 0014):
/// its capabilities are not checked at load time. A skip, so it informs
/// without failing the run.
pub fn probe_undescribed_plugins(plugins: &[String]) -> Option<InvocationOut> {
    if plugins.is_empty() {
        return None;
    }
    let probes = plugins
        .iter()
        .map(|plugin| {
            let mut probe = Probe::skip(
                "descriptor",
                "registered without a ConnectorDescriptor: its capabilities are not checked at \
                 load time and it is treated as a plain connector",
            );
            probe.hint =
                Some("register it with register_source_described / register_sink_described".into());
            ProbeOut::from_probe("plugins", plugin.clone(), probe)
        })
        .collect();
    Some(InvocationOut {
        id: "plugins".to_string(),
        delivery: None,
        probes,
        source_kind: "—".to_string(),
        sink_kind: "—".to_string(),
    })
}

/// One `persist` probe per `oauth2_refresh` provider with a `persist:` block:
/// it fails when the provider's refresh token is still stored only under the
/// shared key earlier versions used (#862 M-077). `None` when there is no such
/// provider.
pub async fn probe_auth_persist(
    specs: Option<&std::collections::HashMap<String, serde_json::Value>>,
) -> Option<InvocationOut> {
    let start = Instant::now();
    let status = crate::auth_catalog::legacy_persist_status(specs).await;
    if status.is_empty() {
        return None;
    }
    let probes = status
        .into_iter()
        .map(|(name, legacy)| {
            let probe = match legacy {
                None => Probe::pass("persist", start.elapsed()),
                Some(key) => Probe::fail_hint(
                    "persist",
                    start.elapsed(),
                    crate::auth_catalog::legacy_persist_message(&name, &key),
                    format!("persist: {{ path: …, key: {key} }}"),
                ),
            };
            ProbeOut::from_probe("auth", name, probe)
        })
        .collect();
    Some(InvocationOut {
        id: "auth".to_string(),
        delivery: None,
        probes,
        source_kind: "—".to_string(),
        sink_kind: "—".to_string(),
    })
}

/// Probe the pipeline-wide `lineage:` transport reachability, returning a
/// single-probe invocation (or `None` when no `lineage:` block is configured).
/// A failed probe is diagnostic only — lineage emission never blocks a run.
#[cfg(feature = "lineage")]
pub async fn probe_lineage(
    lineage: Option<&faucet_lineage::LineageConfig>,
) -> Option<InvocationOut> {
    let lc = lineage?;
    let start = Instant::now();
    let probe = match crate::lineage_glue::check_transport(lc).await {
        Ok(_) => Probe::pass("reachable", start.elapsed()),
        Err(reason) => Probe::fail("reachable", start.elapsed(), reason),
    };
    Some(InvocationOut {
        id: "lineage".to_string(),
        delivery: None,
        probes: vec![ProbeOut::from_probe(
            "lineage",
            "openlineage".to_string(),
            probe,
        )],
        source_kind: "—".to_string(),
        sink_kind: "—".to_string(),
    })
}

/// Probe every *root* invocation's source/sink/state concurrently (bounded).
/// Child invocations are skipped — their configs need parent records. Reused by
/// `faucet doctor` and serve's `doctor_first` preflight. `sla` /
/// `pipeline_name` come from the top-level config; when set, each root also
/// gets read-only SLA staleness/baseline probes against its state store.
pub async fn probe_roots(
    nodes: &[ExpandedNode],
    auth: &AuthCatalog,
    ctx: &CheckContext,
    sla: Option<&crate::sla::SlaSpec>,
    profiling: Option<&faucet_core::ProfilingSpec>,
    pipeline_name: &str,
) -> Vec<InvocationOut> {
    let sem = Arc::new(Semaphore::new(8));
    let clock = chrono::Utc::now().fixed_offset();
    let mut handles = Vec::new();
    for node in nodes.iter().filter(|n| matches!(n.role, NodeRole::Root)) {
        let id = node.id.clone();
        let source = node.source.clone();
        let sink = node.sink.clone();
        let state = node.state.clone();
        let auth = auth.clone();
        let ctx = ctx.clone();
        let sem = sem.clone();
        let sla = node.sla.as_ref().or(sla).map(|s| {
            (
                s.clone(),
                crate::executor::build_state_key(pipeline_name, &node.id, None),
            )
        });
        let profiling = node.profiling.as_ref().or(profiling).map(|p| {
            (
                p.clone(),
                crate::executor::build_state_key(pipeline_name, &node.id, None),
            )
        });
        let guarantee = node.delivery_guarantee.to_string();
        // Data-flow policy (#702): the static verdict for this row, as
        // `policy` probes — read-only, no connector needed.
        #[cfg(feature = "policy")]
        let policy_probes: Vec<ProbeOut> = node
            .policy
            .as_ref()
            .map(|spec| {
                crate::policy::doctor_probes(spec, node)
                    .into_iter()
                    .map(|p| ProbeOut::from_probe("policy", "policy".to_string(), p))
                    .collect()
            })
            .unwrap_or_default();
        #[cfg(not(feature = "policy"))]
        let policy_probes: Vec<ProbeOut> = Vec::new();
        let lag_sla = sla.as_ref().map(|(s, _)| s.clone());
        let lag_key = crate::executor::build_state_key(pipeline_name, &node.id, None);
        let kinds = (id.clone(), source.kind.clone(), sink.kind.clone());
        handles.push((
            kinds,
            tokio::spawn(faucet_core::http::inherit_reference_policy(async move {
                let _permit = sem.acquire_owned().await.expect("semaphore not closed");
                let (source, sink) = match resolve_probe_configs(source, sink, clock) {
                    Ok(pair) => pair,
                    Err(skipped) => {
                        let mut inv = skipped.into_invocation(id);
                        inv.delivery = Some(guarantee);
                        return inv;
                    }
                };
                let mut inv = probe_root(RootProbe {
                    id,
                    source,
                    sink,
                    state,
                    auth: &auth,
                    ctx: &ctx,
                    sla,
                    profiling,
                    lag_sla,
                    base_key: lag_key,
                })
                .await;
                inv.delivery = Some(guarantee);
                inv.probes.extend(policy_probes);
                inv
            })),
        ));
    }
    let mut out = Vec::with_capacity(handles.len());
    for ((id, source_kind, sink_kind), h) in handles {
        out.push(match h.await {
            Ok(inv) => inv,
            Err(e) => failed_join(id, source_kind, sink_kind, &e),
        });
    }
    out
}

/// A probe task that panicked (or was cancelled) is a failed probe, never a
/// crash of `doctor` or of the serve request that ran it.
fn failed_join(
    id: String,
    source_kind: String,
    sink_kind: String,
    e: &tokio::task::JoinError,
) -> InvocationOut {
    let reason = if e.is_panic() {
        "a probe panicked".to_string()
    } else {
        format!("the probe task stopped: {e}")
    };
    InvocationOut {
        id,
        probes: vec![ProbeOut::from_probe(
            "doctor",
            source_kind.clone(),
            Probe::fail("probe", Duration::ZERO, reason),
        )],
        delivery: None,
        source_kind,
        sink_kind,
    }
}

/// Why a root's connectors cannot be probed as configured.
enum Unprobeable {
    /// A token only a backfill unit / partition chunk resolves.
    RunTimeToken(&'static str, &'static str, String),
    /// `${now.*}` failed to render.
    Clock(String, String, String),
}

impl Unprobeable {
    fn into_invocation(self, id: String) -> InvocationOut {
        let (source_kind, sink_kind, probe) = match self {
            Self::RunTimeToken(role, token, kind) => {
                let probe = ProbeOut::from_probe(
                    role,
                    kind.clone(),
                    Probe::skip(
                        "construct",
                        format!("the config uses `{token}`, resolved only when a run plans it"),
                    ),
                );
                (kind.clone(), kind, probe)
            }
            Self::Clock(source_kind, sink_kind, e) => {
                let probe = ProbeOut::from_probe(
                    "source",
                    source_kind.clone(),
                    Probe::fail("construct", Duration::ZERO, e),
                );
                (source_kind, sink_kind, probe)
            }
        };
        InvocationOut {
            id,
            probes: vec![probe],
            delivery: None,
            source_kind,
            sink_kind,
        }
    }
}

/// Render `${now.*}` in a root's connector configs with the probe's clock,
/// as a run would — or say why the configs cannot be probed yet.
fn resolve_probe_configs(
    mut source: ConnectorSpec,
    mut sink: ConnectorSpec,
    clock: chrono::DateTime<chrono::FixedOffset>,
) -> Result<(ConnectorSpec, ConnectorSpec), Unprobeable> {
    for (role, spec) in [("source", &source), ("sink", &sink)] {
        for token in ["${backfill.", "${partition."] {
            if spec.config.to_string().contains(token) {
                let name = if token.contains("backfill") {
                    "${backfill.*}"
                } else {
                    "${partition.*}"
                };
                return Err(Unprobeable::RunTimeToken(role, name, spec.kind.clone()));
            }
        }
    }
    let (sk, kk) = (source.kind.clone(), sink.kind.clone());
    crate::executor::resolve_now_inplace(&mut source.config, clock)
        .and_then(|()| crate::executor::resolve_now_inplace(&mut sink.config, clock))
        .map_err(|e| Unprobeable::Clock(sk, kk, e.to_string()))?;
    Ok((source, sink))
}

/// One root's probe inputs.
struct RootProbe<'a> {
    id: String,
    source: ConnectorSpec,
    sink: ConnectorSpec,
    state: Option<StateStoreSpec>,
    auth: &'a AuthCatalog,
    ctx: &'a CheckContext,
    sla: Option<(crate::sla::SlaSpec, String)>,
    profiling: Option<(faucet_core::ProfilingSpec, String)>,
    lag_sla: Option<crate::sla::SlaSpec>,
    base_key: String,
}

/// Probe one root, building its source, sink and state store once each, every
/// build bounded by the probe timeout.
async fn probe_root(r: RootProbe<'_>) -> InvocationOut {
    let ctx = r.ctx;
    let mut probes = Vec::new();
    let source = bounded(
        ctx,
        build_source(&r.source.kind, r.source.config.clone(), r.auth, None),
    )
    .await;
    let absent_sink = crate::registry::absent_local_sink_file(&r.sink.kind, &r.sink.config);
    let sink = match &absent_sink {
        // Building it would create the file (GAP1-L3).
        Some(_) => Err(CliError::Config(
            "destination file does not exist yet".into(),
        )),
        None => bounded(ctx, build_sink(&r.sink.kind, r.sink.config.clone(), r.auth)).await,
    };
    let store = match &r.state {
        Some(spec) => Some(bounded(ctx, build_state_store(spec)).await),
        None => None,
    };
    let store_ok = store.as_ref().and_then(|s| s.as_ref().ok());

    if let Ok(src) = &source
        && let Some(lag) = lag_probe_built(
            &r.source,
            src.as_ref(),
            store_ok,
            &r.base_key,
            r.lag_sla.as_ref(),
            ctx,
        )
        .await
    {
        probes.push(lag);
    }
    match &source {
        Ok(src) => {
            probes.extend(collect_probes("source", src.connector_name(), ctx, src.check(ctx)).await)
        }
        Err(e) => probes.push(construct_fail("source", &r.source.kind, e)),
    }
    match &sink {
        Ok(snk) => {
            probes.extend(collect_probes("sink", snk.connector_name(), ctx, snk.check(ctx)).await)
        }
        Err(_) if absent_sink.is_some() => probes.push(absent_sink_probe(
            &r.sink.kind,
            absent_sink.as_deref().unwrap_or(std::path::Path::new("")),
        )),
        Err(e) => probes.push(construct_fail("sink", &r.sink.kind, e)),
    }
    if let (Some(spec), Some(store)) = (&r.state, &store) {
        match store {
            Ok(st) => probes.extend(collect_probes("state", &spec.kind, ctx, st.check(ctx)).await),
            Err(e) => probes.push(construct_fail("state", &spec.kind, e)),
        }
    }
    probes.extend(stateful_probes(ctx, store_ok, r.sla, r.profiling).await);
    if let (Some(spec), Some(st)) = (r.state.as_ref(), store_ok)
        && let Some(p) = state_format_probe_built(&r.source, spec, st.as_ref(), &r.base_key).await
    {
        probes.push(p);
    }
    InvocationOut {
        id: r.id,
        probes,
        delivery: None,
        source_kind: r.source.kind,
        sink_kind: r.sink.kind,
    }
}

/// A connector build bounded by the probe timeout.
async fn bounded<T>(
    ctx: &CheckContext,
    build: impl std::future::Future<Output = CliResult<T>>,
) -> CliResult<T> {
    tokio::time::timeout(ctx.timeout, build)
        .await
        .unwrap_or_else(|_| {
            Err(CliError::Config(format!(
                "building the connector timed out after {}s",
                ctx.timeout.as_secs()
            )))
        })
}

/// How far a lag-reporting source is behind its head (#733), measured from
/// the row's stored bookmark — the position the next run resumes from. Fails
/// only when an `sla:` `max_lag_*` threshold is exceeded; the reading is the
/// probe's note either way.
pub async fn lag_probe(
    source: &ConnectorSpec,
    state: Option<&StateStoreSpec>,
    base_key: &str,
    sla: Option<&crate::sla::SlaSpec>,
    auth: &AuthCatalog,
    ctx: &CheckContext,
) -> Option<ProbeOut> {
    if !crate::registry::source_capabilities(&source.kind, &source.config).reports_lag() {
        return None;
    }
    let start = Instant::now();
    let measured = tokio::time::timeout(ctx.timeout, async {
        let src = build_source(&source.kind, source.config.clone(), auth, None).await?;
        let store = match state {
            Some(spec) => Some(build_state_store(spec).await?),
            None => None,
        };
        measure_lag(src.as_ref(), store.as_ref(), base_key).await
    })
    .await;
    Some(lag_outcome(source, start, measured, sla))
}

/// [`lag_probe`] with the source and state store already built.
async fn lag_probe_built(
    source: &ConnectorSpec,
    src: &dyn faucet_core::Source,
    store: Option<&Arc<dyn faucet_core::StateStore>>,
    base_key: &str,
    sla: Option<&crate::sla::SlaSpec>,
    ctx: &CheckContext,
) -> Option<ProbeOut> {
    if !src.capabilities().reports_lag() {
        return None;
    }
    let start = Instant::now();
    let measured = tokio::time::timeout(ctx.timeout, measure_lag(src, store, base_key)).await;
    Some(lag_outcome(source, start, measured, sla))
}

async fn measure_lag(
    src: &dyn faucet_core::Source,
    store: Option<&Arc<dyn faucet_core::StateStore>>,
    base_key: &str,
) -> CliResult<Option<faucet_core::SourceLag>> {
    if let Some(store) = store
        && let Some(v) = store.get(base_key).await?
    {
        let (bookmark, _) = crate::pipeline_state::ops::decode_bookmark(&v);
        if let Some(bm) = bookmark {
            src.apply_start_bookmark(bm).await?;
        }
    }
    Ok(src.lag().await?)
}

fn lag_outcome(
    source: &ConnectorSpec,
    start: Instant,
    measured: Result<CliResult<Option<faucet_core::SourceLag>>, tokio::time::error::Elapsed>,
    sla: Option<&crate::sla::SlaSpec>,
) -> ProbeOut {
    let probe = match measured {
        Err(_) => Probe::fail("lag", start.elapsed(), "lag query timed out"),
        Ok(Err(e)) => Probe::fail(
            "lag",
            start.elapsed(),
            crate::secrets::registry::redact(&e.to_string()).into_owned(),
        ),
        Ok(Ok(None)) => Probe::skip("lag", "the source reported no lag"),
        Ok(Ok(Some(lag))) => {
            let breaches = sla
                .map(|s| crate::sla::eval::evaluate_lag(s, &lag))
                .unwrap_or_default();
            let mut p = if breaches.is_empty() {
                Probe::pass("lag", start.elapsed())
            } else {
                Probe::fail(
                    "lag",
                    start.elapsed(),
                    breaches
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join("; "),
                )
            };
            p.hint = Some(format!("behind by {}", lag.human()));
            p
        }
    };
    ProbeOut::from_probe("source", source.kind.clone(), probe)
}

/// Whether the row's stored bookmark is one this release's source reads
/// (#736): current, stored before versioning, due a migration, or refused.
pub async fn state_format_probe(
    source: &ConnectorSpec,
    state: Option<&StateStoreSpec>,
    base_key: &str,
) -> Option<ProbeOut> {
    let spec = state.filter(|s| s.kind != "memory")?;
    match build_state_store(spec).await {
        Err(e) => Some(ProbeOut::from_probe(
            "state",
            spec.kind.clone(),
            Probe::fail(
                "format",
                Duration::ZERO,
                redact(&e.to_string()).into_owned(),
            ),
        )),
        Ok(store) => state_format_probe_built(source, spec, store.as_ref(), base_key).await,
    }
}

/// [`state_format_probe`] over an already-built store.
async fn state_format_probe_built(
    source: &ConnectorSpec,
    spec: &StateStoreSpec,
    store: &dyn faucet_core::StateStore,
    base_key: &str,
) -> Option<ProbeOut> {
    use faucet_core::state_version::{StateCompat, StoredState, check_compat};
    if spec.kind == "memory" {
        return None;
    }
    let start = Instant::now();
    let codec = crate::registry::state_codec_for(Some((&source.kind, &source.config)));
    let probe = {
        match store.get(base_key).await {
            Err(e) => Probe::fail(
                "format",
                start.elapsed(),
                redact(&e.to_string()).into_owned(),
            ),
            Ok(None) => return None,
            Ok(Some(v)) => {
                let st = StoredState::parse(&v);
                match check_compat(&st, &codec.owner, codec.schema) {
                    StateCompat::Current if st.is_legacy() => {
                        let mut p = Probe::pass("format", start.elapsed());
                        p.hint = Some(
                            "stored before versioning — the next run rewrites it in the envelope"
                                .into(),
                        );
                        p
                    }
                    StateCompat::Current => Probe::pass("format", start.elapsed()),
                    StateCompat::Migrate { from, to } => Probe::skip(
                        "format",
                        format!(
                            "bookmark schema {from} → {to} pending: migrated by the next run, or \
                             now with `faucet migrate --state`"
                        ),
                    ),
                    StateCompat::Incompatible { found, expected } => Probe::fail_hint(
                        "format",
                        start.elapsed(),
                        format!("found {found}, expected {expected}"),
                        "run the release that wrote it, or `faucet state reset` the row after \
                         confirming where it should resume",
                    ),
                }
            }
        }
    };
    Some(ProbeOut::from_probe("state", spec.kind.clone(), probe))
}

/// Total number of failed probes across all invocations.
pub fn count_failures(invs: &[InvocationOut]) -> usize {
    invs.iter()
        .flat_map(|i| &i.probes)
        .filter(|p| matches!(p.status, ProbeStatus::Fail { .. }))
        .count()
}

/// Run one connector's `check()` future under the timeout, mapping the report
/// (or an outer error / timeout) into role-tagged [`ProbeOut`]s.
async fn collect_probes(
    role: &'static str,
    connector: &str,
    ctx: &CheckContext,
    fut: impl std::future::Future<Output = Result<CheckReport, faucet_core::FaucetError>>,
) -> Vec<ProbeOut> {
    let start = Instant::now();
    let report = match tokio::time::timeout(ctx.timeout, fut).await {
        Err(_) => CheckReport::single(Probe::fail("timeout", start.elapsed(), "check timed out")),
        Ok(Ok(r)) => r,
        Ok(Err(e)) => CheckReport::single(Probe::fail("check", start.elapsed(), e.to_string())),
    };
    report
        .probes
        .into_iter()
        .map(|p| ProbeOut::from_probe(role, connector.to_string(), p))
        .collect()
}

/// A `construct` failure: the connector could not even be built from its config.
/// Accepts any `Display` error (build errors are `CliError`; the unit test uses
/// `FaucetError`).
/// The sink's database file is not there yet: a probe must not create it, so
/// it is skipped (the first run creates it).
fn absent_sink_probe(kind: &str, path: &std::path::Path) -> ProbeOut {
    ProbeOut::from_probe(
        "sink",
        kind.to_string(),
        Probe::skip(
            "connect",
            format!(
                "'{}' does not exist yet; the first run creates it (a probe does not)",
                path.display()
            ),
        ),
    )
}

fn construct_fail(role: &'static str, kind: &str, e: impl std::fmt::Display) -> ProbeOut {
    ProbeOut::from_probe(
        role,
        kind.to_string(),
        Probe::fail("construct", Duration::ZERO, e.to_string()),
    )
}

/// Scrub resolved secrets out of every probe `reason` / `hint`.
pub fn redact_invocations(invs: &mut [InvocationOut]) {
    for inv in invs.iter_mut() {
        for p in inv.probes.iter_mut() {
            match &mut p.status {
                ProbeStatus::Fail { reason } | ProbeStatus::Skip { reason } => {
                    *reason = redact(reason).into_owned();
                }
                ProbeStatus::Pass => {}
            }
            if let Some(h) = &mut p.hint {
                *h = redact(h).into_owned();
            }
        }
    }
}

/// Count (passed, failed, skipped) probes across all invocations.
fn tally(invs: &[InvocationOut]) -> (usize, usize, usize) {
    let (mut p, mut f, mut s) = (0usize, 0usize, 0usize);
    for inv in invs {
        for pr in &inv.probes {
            match pr.status {
                ProbeStatus::Pass => p += 1,
                ProbeStatus::Fail { .. } => f += 1,
                ProbeStatus::Skip { .. } => s += 1,
            }
        }
    }
    (p, f, s)
}

/// Build the `--json` envelope.
fn build_json(config: &Path, total_ms: u128, invs: &[InvocationOut]) -> serde_json::Value {
    let (passed, failed, skipped) = tally(invs);
    serde_json::json!({
        "config": config.display().to_string(),
        "invocations": invs,
        "summary": {
            "passed": passed,
            "failed": failed,
            "skipped": skipped,
            "elapsed_ms": total_ms,
        }
    })
}

/// Render the human checklist to stdout.
fn render_human(
    cfg_ms: u128,
    n_roots: usize,
    n_children: usize,
    total: Duration,
    invs: &[InvocationOut],
) {
    println!("✓ Config parses and interpolates{:>34} ms", cfg_ms);
    println!(
        "✓ Matrix expands to {} invocation{}{:>22} skipped (children)",
        n_roots,
        if n_roots == 1 { "" } else { "s" },
        n_children
    );

    for inv in invs {
        println!();
        println!(
            "▸ Invocation {}  (source={}, sink={}{})",
            inv.id,
            inv.source_kind,
            inv.sink_kind,
            inv.delivery
                .as_deref()
                .map(|d| format!(", delivery={d}"))
                .unwrap_or_default()
        );
        for p in &inv.probes {
            let (sym, extra) = match &p.status {
                ProbeStatus::Pass => ("✓", String::new()),
                ProbeStatus::Fail { reason } => ("✗", format!(" ({reason})")),
                ProbeStatus::Skip { reason } => ("•", format!(" (skip: {reason})")),
            };
            println!(
                "  {} {:6} [{}] {}{}{:>8} ms",
                sym, p.role, p.connector, p.name, extra, p.elapsed_ms
            );
            if let Some(hint) = &p.hint {
                println!("        hint: {hint}");
            }
        }
    }

    let (passed, failed, skipped) = tally(invs);
    println!();
    println!(
        "Summary: {passed} passed, {failed} failed, {skipped} skipped       total elapsed {:.1}s",
        total.as_secs_f64()
    );
}

// ── Offline config linter (#392) ─────────────────────────────────────────────

/// Severity of a static config-lint finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LintSeverity {
    /// A likely-broken config; counts toward the non-zero exit code.
    Error,
    /// A smell worth flagging; does not fail the lint.
    Warning,
}

/// One static-lint finding: a severity, a short stable `code`, a message, and a
/// fix hint.
#[derive(Debug, Clone, Serialize)]
pub struct LintFinding {
    pub severity: LintSeverity,
    pub code: &'static str,
    pub message: String,
    pub hint: String,
}

impl LintFinding {
    fn error(code: &'static str, message: String, hint: impl Into<String>) -> Self {
        Self {
            severity: LintSeverity::Error,
            code,
            message,
            hint: hint.into(),
        }
    }
    fn warning(code: &'static str, message: String, hint: impl Into<String>) -> Self {
        Self {
            severity: LintSeverity::Warning,
            code,
            message,
            hint: hint.into(),
        }
    }
}

/// File/append sinks where `batch_size` is a documented no-op (they write
/// per-record regardless).
const NO_OP_BATCH_SINKS: [&str; 3] = ["jsonl", "csv", "stdout"];

/// Run the offline static lints over a resolved config + its expanded nodes.
/// Pure: no I/O beyond the `raw` config text passed in for `${vars.*}` usage
/// scanning. Reused by `faucet doctor --offline`.
pub(crate) fn lint_config(
    cfg: &PipelineConfig,
    nodes: &[ExpandedNode],
    raw: &str,
) -> Vec<LintFinding> {
    let mut out = Vec::new();

    // Every `auth: { ref: NAME }` anywhere in the config — rows, templates,
    // the DLQ sink, a mirror snapshot, topology nodes — plus every expanded
    // node's source and sink.
    let mut referenced: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for n in nodes {
        for spec in [&n.source, &n.sink] {
            if let Some(name) = crate::auth_catalog::auth_ref(&spec.config) {
                referenced.insert(name);
            }
        }
    }
    if let Ok(serde_json::Value::Object(mut doc)) = serde_json::to_value(cfg) {
        doc.remove("auth");
        collect_auth_refs(&serde_json::Value::Object(doc), &mut referenced);
    }
    let catalog: std::collections::BTreeSet<String> = cfg
        .auth
        .as_ref()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();

    // (1) Dangling auth ref — a connector references a provider not in `auth:`.
    for name in &referenced {
        if !catalog.contains(name) {
            out.push(LintFinding::error(
                "dangling-auth-ref",
                format!("a connector references auth provider '{name}', which is not defined in the top-level `auth:` catalog"),
                format!("add an `auth:` entry named '{name}', or fix the `auth: {{ ref: … }}` to match an existing provider"),
            ));
        }
    }

    // (2) Unreferenced auth provider — a catalog entry no connector uses.
    for name in &catalog {
        if !referenced.contains(name) {
            out.push(LintFinding::warning(
                "unreferenced-auth-provider",
                format!("auth provider '{name}' is defined in `auth:` but never referenced by any connector"),
                format!("reference it with `auth: {{ ref: {name} }}` on a connector, or remove the unused entry"),
            ));
        }
    }

    // (3) Unused vars — a `vars:` key never interpolated as `${vars.KEY}`.
    if let Some(vars) = &cfg.vars {
        for key in vars.keys() {
            let token = format!("${{vars.{key}}}");
            if !raw.contains(&token) {
                out.push(LintFinding::warning(
                    "unused-var",
                    format!("`vars.{key}` is defined but never used (no `${{vars.{key}}}` reference found)"),
                    "remove the unused variable, or reference it where intended",
                ));
            }
        }
    }

    // (4) No-op sink `batch_size: 0` on file/append sinks.
    for n in nodes {
        if NO_OP_BATCH_SINKS.contains(&n.sink.kind.as_str())
            && n.sink.config.get("batch_size").and_then(|v| v.as_u64()) == Some(0)
        {
            out.push(LintFinding::warning(
                "noop-batch-size",
                format!(
                    "row '{}': sink `{}` sets `batch_size: 0`, which has no effect (this sink writes per-record)",
                    n.id, n.sink.kind
                ),
                "drop `batch_size` from this sink — it only matters for batching sinks (databases, object stores, bulk APIs)",
            ));
        }
    }

    out
}

/// Collect every `auth: { ref: NAME }` under `v`.
fn collect_auth_refs(v: &serde_json::Value, out: &mut std::collections::BTreeSet<String>) {
    match v {
        serde_json::Value::Object(m) => {
            if let Some(name) = m
                .get("auth")
                .and_then(|a| a.get("ref"))
                .and_then(serde_json::Value::as_str)
            {
                out.insert(name.to_string());
            }
            m.values().for_each(|x| collect_auth_refs(x, out));
        }
        serde_json::Value::Array(a) => a.iter().for_each(|x| collect_auth_refs(x, out)),
        _ => {}
    }
}

/// Render lint findings (human or `--json`) and return the number of *errors*
/// (warnings don't count toward the exit code).
fn render_lints(path: &Path, findings: &[LintFinding], json: bool) -> usize {
    let errors = findings
        .iter()
        .filter(|f| f.severity == LintSeverity::Error)
        .count();
    let warnings = findings.len() - errors;

    if json {
        let v = serde_json::json!({
            "config": path.display().to_string(),
            "errors": errors,
            "warnings": warnings,
            "findings": findings,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&v).expect("lint json serializes")
        );
        return errors;
    }

    println!("Config lint: {}", path.display());
    if findings.is_empty() {
        println!("  ✓ no issues found");
        return 0;
    }
    for f in findings {
        let tag = match f.severity {
            LintSeverity::Error => "error",
            LintSeverity::Warning => "warn",
        };
        println!("  [{tag}] {} — {}", f.code, f.message);
        println!("         hint: {}", f.hint);
    }
    println!();
    println!("Lint: {errors} error(s), {warnings} warning(s)");
    errors
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    /// RFC 0014: each plugin without a descriptor is a skipped probe line.
    #[test]
    fn undescribed_plugins_are_listed_as_skips() {
        assert!(probe_undescribed_plugins(&[]).is_none());
        let inv = probe_undescribed_plugins(&["sink:acme".into()]).unwrap();
        assert_eq!(inv.id, "plugins");
        assert_eq!(inv.probes.len(), 1);
        assert_eq!(inv.probes[0].role, "plugins");
        assert_eq!(inv.probes[0].connector, "sink:acme");
        assert!(matches!(inv.probes[0].status, ProbeStatus::Skip { .. }));
        assert!(
            inv.probes[0]
                .hint
                .as_deref()
                .is_some_and(|h| h.contains("register_sink_described"))
        );
    }

    /// `${now.*}` is rendered with the probe's clock, so a dated path is
    /// probed where a run would read it; a backfill/partition token is
    /// skipped rather than probed literally (#789 CLI-70).
    #[tokio::test]
    async fn probes_render_the_clock_and_skip_run_time_tokens() {
        let dir = tempfile::tempdir().unwrap();
        let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
        std::fs::create_dir_all(dir.path().join(&today)).unwrap();
        std::fs::write(dir.path().join(&today).join("a.csv"), "id\n1\n").unwrap();
        let yaml = format!(
            "version: 1\nname: d\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}/${{now.date}}/a.csv\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}/o.jsonl\" }} }}\n",
            dir.path().display(),
            dir.path().display()
        );
        let cfg = PipelineConfig::from_text(&yaml, Path::new("d.yaml")).unwrap();
        let nodes = expand(&cfg).unwrap();
        let ctx = CheckContext {
            timeout: Duration::from_secs(10),
        };
        let invs = probe_roots(&nodes, &AuthCatalog::new(), &ctx, None, None, "d").await;
        assert_eq!(count_failures(&invs), 0, "{:?}", invs[0].probes);

        let source: ConnectorSpec = serde_json::from_value(
            serde_json::json!({"type": "csv", "config": {"path": "x-${backfill.start}.csv"}}),
        )
        .unwrap();
        let sink: ConnectorSpec = serde_json::from_value(
            serde_json::json!({"type": "jsonl", "config": {"path": "o.jsonl"}}),
        )
        .unwrap();
        let clock = chrono::Utc::now().fixed_offset();
        let inv = match resolve_probe_configs(source.clone(), sink.clone(), clock) {
            Err(u) => u.into_invocation("r".into()),
            Ok(_) => panic!("a backfill token cannot be probed"),
        };
        assert!(matches!(inv.probes[0].status, ProbeStatus::Skip { .. }));
        let mut bad = source;
        bad.config = serde_json::json!({"path": "${now.nope}"});
        let inv = match resolve_probe_configs(bad, sink, clock) {
            Err(u) => u.into_invocation("r".into()),
            Ok(_) => panic!("an unknown clock token fails"),
        };
        assert_eq!(count_failures(&[inv]), 1);
    }

    /// A panicking probe is a failed probe, not a crash (#789 CLI-126), and a
    /// connector build is bounded by the probe timeout (#789 CLI-127).
    #[tokio::test]
    async fn a_panicking_probe_fails_and_builds_are_bounded() {
        let e = tokio::spawn(async { panic!("boom") }).await.unwrap_err();
        let inv = failed_join("r".into(), "csv".into(), "jsonl".into(), &e);
        assert_eq!(count_failures(&[inv]), 1);
        let ctx = CheckContext {
            timeout: Duration::from_millis(20),
        };
        let err = bounded(&ctx, async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok::<(), CliError>(())
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
    }

    fn probe_out(role: &'static str, name: &'static str, status: ProbeStatus) -> ProbeOut {
        ProbeOut {
            role,
            connector: "x".into(),
            name,
            status,
            elapsed_ms: 1,
            hint: None,
        }
    }

    fn inv(probes: Vec<ProbeOut>) -> InvocationOut {
        InvocationOut {
            id: "default".into(),
            probes,
            delivery: None,
            source_kind: "rest".into(),
            sink_kind: "stdout".into(),
        }
    }

    #[test]
    fn tally_counts_each_status() {
        let invs = vec![inv(vec![
            probe_out("source", "read", ProbeStatus::Pass),
            probe_out("sink", "auth", ProbeStatus::Fail { reason: "x".into() }),
            probe_out(
                "state",
                "sentinel",
                ProbeStatus::Skip {
                    reason: "n/a".into(),
                },
            ),
            probe_out("sink", "schema", ProbeStatus::Fail { reason: "y".into() }),
        ])];
        assert_eq!(tally(&invs), (1, 2, 1));
    }

    #[test]
    fn json_has_summary_and_invocations() {
        let invs = vec![inv(vec![probe_out("source", "read", ProbeStatus::Pass)])];
        let v = build_json(Path::new("pipeline.yaml"), 100, &invs);
        assert_eq!(v["config"], "pipeline.yaml");
        assert_eq!(v["invocations"][0]["id"], "default");
        assert_eq!(v["invocations"][0]["probes"][0]["role"], "source");
        assert_eq!(v["invocations"][0]["probes"][0]["status"], "pass");
        assert_eq!(v["summary"]["passed"], 1);
        assert_eq!(v["summary"]["failed"], 0);
        assert_eq!(v["summary"]["elapsed_ms"], 100);
    }

    #[test]
    fn redaction_scrubs_secret_in_reason_and_hint() {
        crate::secrets::registry::register("supersecretvalue");
        let mut invs = vec![inv(vec![ProbeOut {
            role: "sink",
            connector: "postgres".into(),
            name: "auth",
            status: ProbeStatus::Fail {
                reason: "login failed for supersecretvalue".into(),
            },
            elapsed_ms: 5,
            hint: Some("token supersecretvalue rejected".into()),
        }])];
        redact_invocations(&mut invs);
        if let ProbeStatus::Fail { reason } = &invs[0].probes[0].status {
            assert!(
                !reason.contains("supersecretvalue"),
                "reason not redacted: {reason}"
            );
        } else {
            panic!("expected fail");
        }
        assert!(
            !invs[0].probes[0]
                .hint
                .as_ref()
                .unwrap()
                .contains("supersecretvalue")
        );
    }

    #[test]
    fn construct_fail_is_a_fail_probe() {
        let e = faucet_core::FaucetError::Config("bad".into());
        let p = construct_fail("sink", "postgres", &e);
        assert_eq!(p.name, "construct");
        assert!(matches!(p.status, ProbeStatus::Fail { .. }));
        assert_eq!(p.connector, "postgres");
    }

    #[test]
    fn count_failures_sums_across_invocations() {
        let invs = vec![
            inv(vec![
                probe_out("source", "read", ProbeStatus::Pass),
                probe_out("sink", "auth", ProbeStatus::Fail { reason: "x".into() }),
            ]),
            inv(vec![probe_out(
                "sink",
                "auth",
                ProbeStatus::Fail { reason: "y".into() },
            )]),
        ];
        assert_eq!(count_failures(&invs), 2);
    }

    // ── Offline linter (#392) ────────────────────────────────────────────────

    /// Parse a YAML config, expand it, and run the offline lints.
    fn lint_yaml(text: &str) -> Vec<LintFinding> {
        let cfg = crate::config::parse_with_extension(text, "yaml").expect("config parses");
        let nodes = expand(&cfg).expect("config expands");
        lint_config(&cfg, &nodes, text)
    }

    fn has(findings: &[LintFinding], code: &str) -> bool {
        findings.iter().any(|f| f.code == code)
    }

    #[test]
    fn clean_config_has_no_findings() {
        let cfg = r#"
version: 1
pipeline:
  source: { type: rest, config: { base_url: "https://x", auth: { ref: idp } } }
  sink: { type: jsonl, config: { path: out.jsonl } }
auth:
  idp: { type: static, config: { token: "${env:T}" } }
"#;
        assert!(lint_yaml(cfg).is_empty(), "{:?}", lint_yaml(cfg));
    }

    #[test]
    fn flags_dangling_auth_ref_as_error() {
        let cfg = r#"
version: 1
pipeline:
  source: { type: rest, config: { base_url: "https://x", auth: { ref: missing } } }
  sink: { type: jsonl, config: { path: out.jsonl } }
"#;
        let f = lint_yaml(cfg);
        assert!(has(&f, "dangling-auth-ref"));
        assert!(
            f.iter()
                .any(|x| x.code == "dangling-auth-ref" && x.severity == LintSeverity::Error)
        );
    }

    #[test]
    fn flags_unreferenced_auth_provider_as_warning() {
        let cfg = r#"
version: 1
pipeline:
  source: { type: rest, config: { base_url: "https://x" } }
  sink: { type: jsonl, config: { path: out.jsonl } }
auth:
  unused_idp: { type: static, config: { token: "t" } }
"#;
        let f = lint_yaml(cfg);
        let p = f.iter().find(|x| x.code == "unreferenced-auth-provider");
        assert!(p.is_some());
        assert_eq!(p.unwrap().severity, LintSeverity::Warning);
    }

    #[test]
    fn flags_unused_var() {
        let cfg = r#"
version: 1
vars:
  used: "https://x"
  never: 5
pipeline:
  source: { type: rest, config: { base_url: "${vars.used}" } }
  sink: { type: jsonl, config: { path: out.jsonl } }
"#;
        let f = lint_yaml(cfg);
        assert!(has(&f, "unused-var"));
        // Only `never` is flagged — `used` is referenced.
        assert!(
            f.iter()
                .any(|x| x.code == "unused-var" && x.message.contains("never"))
        );
        assert!(
            !f.iter()
                .any(|x| x.code == "unused-var" && x.message.contains("vars.used"))
        );
    }

    /// A var used only in an `extends:` base, and a provider used only by a
    /// mirror snapshot source, are not reported (#789 CLI-128).
    #[test]
    fn lints_see_auth_used_outside_rows() {
        let cfg = r#"
version: 1
vars:
  base: "https://x"
pipeline:
  source: { type: rest, config: { base_url: "${vars.base}" } }
  sink: { type: jsonl, config: { path: out.jsonl } }
replication:
  mode: snapshot_then_cdc
  snapshot:
    source: { type: rest, config: { base_url: "https://snap", auth: { ref: dlq_idp } } }
auth:
  dlq_idp: { type: static, config: { token: "t" } }
"#;
        let f = lint_yaml(cfg);
        assert!(!has(&f, "unused-var"), "{f:?}");
        assert!(!has(&f, "unreferenced-auth-provider"), "{f:?}");
    }

    #[tokio::test]
    async fn offline_lints_scan_the_composed_document() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("base.yaml"),
            "pipeline:\n  source: { type: rest, config: { base_url: \"${vars.host}\" } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
        )
        .unwrap();
        let path = dir.path().join("p.yaml");
        std::fs::write(
            &path,
            "extends: base.yaml\nversion: 1\nvars:\n  host: https://x\n",
        )
        .unwrap();
        let raw = crate::compose::compose(&path, None).unwrap();
        let cfg = PipelineConfig::from_path(&path, None).unwrap();
        let nodes = expand(&cfg).unwrap();
        assert!(!has(&lint_config(&cfg, &nodes, &raw), "unused-var"));
        super::run(offline_args(path)).await.expect("clean lint");
    }

    #[test]
    fn flags_noop_batch_size_on_file_sink() {
        let cfg = r#"
version: 1
pipeline:
  source: { type: rest, config: { base_url: "https://x" } }
  sink: { type: jsonl, config: { path: out.jsonl, batch_size: 0 } }
"#;
        let f = lint_yaml(cfg);
        let p = f.iter().find(|x| x.code == "noop-batch-size");
        assert!(p.is_some());
        assert_eq!(p.unwrap().severity, LintSeverity::Warning);
    }

    #[test]
    fn render_lints_counts_errors_only() {
        let findings = vec![
            LintFinding::error("dangling-auth-ref", "x".into(), "h"),
            LintFinding::warning("unused-var", "y".into(), "h"),
        ];
        // JSON branch.
        assert_eq!(render_lints(Path::new("faucet.yaml"), &findings, true), 1);
        // Human branch (also exercises the empty-findings path).
        assert_eq!(render_lints(Path::new("faucet.yaml"), &findings, false), 1);
        assert_eq!(render_lints(Path::new("faucet.yaml"), &[], false), 0);
    }

    fn write_cfg(body: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("faucet.yaml");
        std::fs::write(&path, body).expect("write");
        (dir, path)
    }

    fn offline_args(path: std::path::PathBuf) -> DoctorArgs {
        DoctorArgs {
            config: Some(path),
            env_file: None,
            no_env_file: true,
            timeout_secs: 5,
            json: false,
            offline: true,
            profile: None,
            policy: None,
            param: vec![],
            param_env: vec![],
        }
    }

    #[tokio::test]
    async fn offline_never_resolves_secrets_and_tolerates_required_params() {
        // Without credentials an attempted vault fetch fails; offline must not try.
        let (_d, path) = write_cfg(
            "version: 1\nparams: { base: { required: true } }\npipeline:\n  source: { type: rest, config: { base_url: \"${param.base}\", auth: { type: bearer, config: { token: \"${vault:secret/x#t}\" } } } }\n  sink: { type: jsonl, config: { path: o } }\n",
        );
        super::run(offline_args(path.clone()))
            .await
            .expect("offline lint ok");
        let mut args = offline_args(path);
        args.param = vec!["base=https://api".into()];
        args.param_env = vec!["X=1".into()];
        super::run(args).await.expect("offline lint ok with params");
    }

    #[tokio::test]
    async fn online_doctor_requires_required_params() {
        let (_d, path) = write_cfg(
            "version: 1\nparams: { base: { required: true } }\npipeline:\n  source: { type: rest, config: { base_url: \"${param.base}\" } }\n  sink: { type: jsonl, config: { path: o } }\n",
        );
        let mut args = offline_args(path);
        args.offline = false;
        let err = super::run(args).await.unwrap_err().to_string();
        assert!(err.contains("base"), "{err}");
    }

    #[tokio::test]
    async fn offline_run_ok_on_clean_config() {
        let (_d, path) = write_cfg(
            "version: 1\npipeline:\n  source: { type: rest, config: { base_url: x } }\n  sink: { type: jsonl, config: { path: o } }\n",
        );
        super::run(offline_args(path)).await.expect("clean lint ok");
    }

    #[tokio::test]
    async fn offline_run_errors_on_dangling_auth_ref() {
        let (_d, path) = write_cfg(
            "version: 1\npipeline:\n  source: { type: rest, config: { base_url: x, auth: { ref: nope } } }\n  sink: { type: jsonl, config: { path: o } }\n",
        );
        let err = super::run(offline_args(path)).await;
        assert!(matches!(err, Err(CliError::DoctorFailed { failed }) if failed >= 1));
    }

    fn spec(kind: &str, config: serde_json::Value) -> ConnectorSpec {
        ConnectorSpec {
            kind: kind.into(),
            config,
            transforms: None,
            inherit_transforms: true,
            status: None,
            tags: Vec::new(),
            complete_for: None,
            attributes: Default::default(),
        }
    }

    #[tokio::test]
    async fn lag_probe_only_asks_sources_with_a_head() {
        let auth = AuthCatalog::new();
        let ctx = CheckContext {
            timeout: Duration::from_millis(1500),
        };
        let csv = spec("csv", serde_json::json!({"path": "in.csv"}));
        assert!(
            lag_probe(&csv, None, "p::r", None, &auth, &ctx)
                .await
                .is_none()
        );

        #[cfg(feature = "source-kafka")]
        {
            let dir = tempfile::tempdir().unwrap();
            let state = StateStoreSpec {
                kind: "file".into(),
                config: serde_json::json!({"path": dir.path()}),
            };
            let kafka = spec(
                "kafka",
                serde_json::json!({"brokers": "127.0.0.1:1", "topics": ["t"], "group_id": "g"}),
            );
            let p = lag_probe(&kafka, Some(&state), "p::r", None, &auth, &ctx)
                .await
                .expect("a lag probe for kafka");
            assert_eq!(p.name, "lag");
            assert!(
                matches!(p.status, ProbeStatus::Fail { .. }),
                "{:?}",
                p.status
            );
        }
    }
}
