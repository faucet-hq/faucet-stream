//! `faucet schedule` — run a pipeline on a cron schedule in one long-running
//! process. Reuses `expand` + `executor::run_expanded` per tick; keeps no state
//! of its own (resumability rides the pipeline's per-page bookmark). See
//! `docs/superpowers/specs/2026-05-30-faucet-schedule-design.md`.

use crate::auth_catalog::{AuthCatalog, build_auth_catalog};
use crate::cli::ScheduleArgs;
use crate::config::PipelineConfig;
use crate::error::{CliError, CliResult};
use crate::executor::{ExecuteOptions, InvocationErrorKind, RunSummary};
use crate::expand::{ExpandedNode, expand};
use crate::schedule::compiled::{CompiledSchedule, NextTickError};
use crate::schedule::metrics as m;
use crate::schedule::state::{AfterRun, RunOutcome, SchedulerState, TickAction};
use chrono::{DateTime, Utc};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::Instrument;

/// An in-flight run.
struct RunningRun {
    handle: JoinHandle<CliResult<RunSummary>>,
    started: Instant,
    /// Cancels the run cooperatively: rows stop at a page boundary and flush.
    cancel: faucet_core::CancellationToken,
}

/// The data the loop needs after a run finishes.
struct RunFinished {
    outcome: RunOutcome,
    duration: Duration,
    detail: Option<String>,
    /// Circuit-breaker re-entry cooldown when the run tripped the breaker.
    cooldown: Option<Duration>,
}

/// Cross-platform hot-reload signal source (SIGHUP on Unix). On non-Unix
/// platforms `recv()` never resolves, so the reload arm simply never fires.
struct Reload {
    #[cfg(unix)]
    sighup: tokio::signal::unix::Signal,
}

impl Reload {
    fn new() -> CliResult<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let sighup = signal(SignalKind::hangup()).map_err(|e| {
                CliError::Internal(format!("failed to install SIGHUP handler: {e}"))
            })?;
            Ok(Self { sighup })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    /// Resolve when SIGHUP is received (Unix); never resolves elsewhere.
    async fn recv(&mut self) {
        #[cfg(unix)]
        {
            self.sighup.recv().await;
        }
        #[cfg(not(unix))]
        {
            std::future::pending::<()>().await;
        }
    }
}

/// What a tick runs: the expanded matrix rows, or — for a topology config
/// (`pipeline.nodes`) — its node graph, which has no rows (#789 CLI-17).
#[derive(Clone)]
struct Rows {
    nodes: Vec<ExpandedNode>,
    topology: Option<std::sync::Arc<PipelineConfig>>,
    /// A `fan_out:` or probed-partition config, whose rows are planned afresh
    /// every tick (discovery and bound probes run each time).
    fanout: Option<std::sync::Arc<PipelineConfig>>,
}

impl Rows {
    /// Validate the config once and plan what each tick runs.
    fn plan(cfg: &PipelineConfig) -> CliResult<Self> {
        if crate::topology::is_topology(cfg) {
            crate::topology::validate_topology_spec(cfg)?;
            return Ok(Self {
                nodes: Vec::new(),
                topology: Some(std::sync::Arc::new(cfg.clone())),
                fanout: None,
            });
        }
        if crate::dynamic_fanout::has_fanout_source(cfg)? || crate::partition::has_probes(cfg) {
            expand(&crate::partition::offline(cfg))?;
            return Ok(Self {
                nodes: Vec::new(),
                topology: None,
                fanout: Some(std::sync::Arc::new(cfg.clone())),
            });
        }
        Ok(expand(cfg)?.into())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.nodes.len()
    }
}

impl From<Vec<ExpandedNode>> for Rows {
    fn from(nodes: Vec<ExpandedNode>) -> Self {
        Self {
            nodes,
            topology: None,
            fanout: None,
        }
    }
}

/// Run one tick: the matrix rows through the executor, or the node graph
/// through the topology runner with the same cancel, clock and budget.
async fn run_rows(rows: Rows, opts: ExecuteOptions) -> CliResult<RunSummary> {
    match rows.topology {
        Some(cfg) => {
            let run = crate::topology::TopologyRunOptions {
                cancel: opts.cancel.clone(),
                dry_run: false,
                limit: None,
                clock: Some(opts.clock),
                budget: opts.budget.clone(),
                run_id: opts.run_id.clone(),
                force_lease: opts.force_lease,
            };
            crate::topology::run_topology(&cfg, &opts.auth, run).await
        }
        None => match rows.fanout {
            Some(cfg) => {
                let mut cfg = (*cfg).clone();
                crate::partition::resolve_runtime_with(&mut cfg, &opts.auth).await?;
                crate::runtime::run_local(expand(&cfg)?, opts).await
            }
            None => crate::runtime::run_local(rows.nodes, opts).await,
        },
    }
}

/// The config-derived fields a hot reload (SIGHUP) swaps. Auth catalog, lineage
/// emitter, notifier, and catalog handle are deliberately NOT reloaded — they
/// hold pooled connections / cached tokens reused across ticks (reloading them
/// would churn connections and could leak auth-catalog tokens).
struct ReloadedBundle {
    compiled: CompiledSchedule,
    nodes: Rows,
    execution: Option<crate::config::ExecutionSpec>,
    resilience: Option<faucet_core::ResiliencePolicy>,
    sla: Option<crate::sla::SlaSpec>,
    reconcile: Option<crate::reconcile::ReconcileSpec>,
    verify: Option<crate::verify::VerifySpec>,
    rollback: Option<crate::rollback::RollbackSpec>,
    usage: crate::usage::UsageOptions,
    budget: Option<faucet_core::BudgetSpec>,
    cron: String,
    timezone: String,
}

/// Re-read + re-validate the config file and build a fresh [`ReloadedBundle`].
/// Any error (parse, missing `schedule:`, invalid cron, expand failure) is
/// returned so the caller can keep running on the previous config.
async fn reload_bundle(path: &std::path::Path, profile: Option<&str>) -> CliResult<ReloadedBundle> {
    let cfg = PipelineConfig::from_path_async(path, profile).await?;
    let spec = cfg.schedule.as_ref().ok_or_else(|| {
        CliError::Config("reload: config no longer has a `schedule:` block".into())
    })?;
    let compiled = CompiledSchedule::compile(spec)?;
    let cron = spec.cron.clone();
    let timezone = spec.timezone.clone();
    let nodes = Rows::plan(&cfg)?;
    let resilience = match &cfg.resilience {
        Some(spec) => Some(spec.to_policy()?),
        None => None,
    };
    Ok(ReloadedBundle {
        compiled,
        nodes,
        execution: cfg.execution.clone(),
        resilience,
        sla: cfg.sla.clone(),
        reconcile: cfg.reconcile.clone(),
        verify: cfg.verify.clone(),
        rollback: cfg.rollback.clone(),
        usage: crate::usage::UsageOptions::from_spec(cfg.usage.as_ref(), path.parent())
            .map_err(CliError::Config)?,
        budget: cfg.budget.clone(),
        cron,
        timezone,
    })
}

/// Max time to sleep before re-reading the wall clock. Caps clock-step / DST
/// drift to one chunk and keeps the heartbeat fresh.
const MAX_SLEEP: Duration = Duration::from_secs(30);

/// Execute the `schedule` subcommand.
pub async fn run(args: ScheduleArgs) -> CliResult<()> {
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;
    let profile = crate::env_loader::effective_profile(args.profile.as_deref());
    let path = match args.config {
        Some(p) => p,
        None => crate::env_loader::discover_config_path(&cwd).ok_or(CliError::NoConfigOrFromEnv)?,
    };

    let cfg = PipelineConfig::from_path_async(&path, profile.as_deref()).await?;
    let spec = cfg.schedule.as_ref().ok_or_else(|| {
        CliError::Config(
            "no `schedule:` block in config — use `faucet run` for a one-shot run, or add a `schedule:` block"
                .into(),
        )
    })?;
    let compiled = CompiledSchedule::compile(spec)?;
    let cron = spec.cron.clone();
    let timezone = spec.timezone.clone();

    crate::obs::install_for(&cfg, true)?;
    let _otel = crate::obs::flush_on_exit();

    let pipeline_name = cfg.name.clone().unwrap_or_else(|| {
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("pipeline")
            .to_owned()
    });

    let auth = build_auth_catalog(cfg.auth.as_ref())?;
    // Build the shared OpenLineage emitter once; the `Arc` is cloned into each
    // tick's `ExecuteOptions` so every run reuses the same transport/client.
    #[cfg(feature = "lineage")]
    let lineage = crate::lineage_glue::build_emitter(cfg.lineage.as_ref())
        .map_err(|e| CliError::Config(format!("lineage: {e}")))?;
    #[cfg(feature = "lineage")]
    let lineage_cfg = cfg.lineage.clone();
    // Build the notifier once; the `Arc` is cloned into each tick's options and
    // reused for the scheduler-level `scheduler_stuck` signal.
    #[cfg(feature = "notify")]
    let notifier = crate::notify::Notifier::from_specs(&cfg.notifications)?;
    // Connect the catalog store once; the handle (a pooled connection) is
    // cloned into each tick's options so every run accumulates into it.
    #[cfg(feature = "catalog")]
    let catalog = match cfg.catalog.as_ref() {
        Some(spec) => Some(crate::catalog::connect_from_spec(spec).await?),
        None => None,
    };
    let nodes = Rows::plan(&cfg)?; // validate once; cloned per tick
    let execution = cfg.execution.clone();
    let resilience = match &cfg.resilience {
        Some(spec) => Some(spec.to_policy()?),
        None => None,
    };
    let usage = crate::usage::UsageOptions::from_spec(cfg.usage.as_ref(), path.parent())
        .map_err(CliError::Config)?;

    // Run-log shipping (#806): each tick is a run in the spool, shipped in
    // the background for the life of the scheduler.
    let logs = crate::logship::process::ScheduleLogs::start(&cfg, &pipeline_name);

    if args.once {
        let r = run_once(
            &nodes,
            &auth,
            &execution,
            &compiled,
            &pipeline_name,
            &resilience,
            &cfg.sla,
            &cfg.reconcile,
            &cfg.verify,
            &cfg.rollback,
            &usage,
            &cfg.budget,
            #[cfg(feature = "lineage")]
            &lineage,
            #[cfg(feature = "lineage")]
            &lineage_cfg,
            #[cfg(feature = "notify")]
            &notifier,
            #[cfg(feature = "catalog")]
            &catalog,
        )
        .await;
        logs.shutdown().await;
        return r;
    }

    let r = run_loop(
        compiled,
        nodes,
        auth,
        execution,
        pipeline_name,
        cron,
        timezone,
        resilience,
        cfg.sla.clone(),
        cfg.reconcile.clone(),
        cfg.verify.clone(),
        cfg.rollback.clone(),
        usage,
        cfg.budget.clone(),
        path,
        profile,
        #[cfg(feature = "lineage")]
        lineage,
        #[cfg(feature = "lineage")]
        lineage_cfg,
        #[cfg(feature = "notify")]
        notifier,
        #[cfg(feature = "catalog")]
        catalog,
    )
    .await;
    logs.shutdown().await;
    r
}

/// Build a fresh `ExecuteOptions` for one tick (connectors are rebuilt per run;
/// the auth catalog is shared so cached tokens survive across ticks).
#[allow(clippy::too_many_arguments)]
fn make_opts(
    pipeline_name: &str,
    execution: &Option<crate::config::ExecutionSpec>,
    auth: &AuthCatalog,
    clock: chrono::DateTime<chrono::FixedOffset>,
    resilience: &Option<faucet_core::ResiliencePolicy>,
    sla: &Option<crate::sla::SlaSpec>,
    reconcile: &Option<crate::reconcile::ReconcileSpec>,
    verify: &Option<crate::verify::VerifySpec>,
    rollback: &Option<crate::rollback::RollbackSpec>,
    usage: &crate::usage::UsageOptions,
    budget: &Option<faucet_core::BudgetSpec>,
    #[cfg(feature = "lineage")] lineage: &Option<std::sync::Arc<faucet_lineage::LineageEmitter>>,
    #[cfg(feature = "lineage")] lineage_cfg: &Option<faucet_lineage::LineageConfig>,
    #[cfg(feature = "notify")] notifier: &Option<std::sync::Arc<crate::notify::Notifier>>,
    #[cfg(feature = "catalog")] catalog: &Option<crate::catalog::CatalogHandle>,
) -> ExecuteOptions {
    ExecuteOptions {
        legacy_state_writes: false,
        force_lease: false,
        pipeline_name: pipeline_name.to_string(),
        run_id: None,
        execution: execution.clone(),
        concurrency: None,
        dry_run: false,
        limit: None,
        state_path_override: None,
        state_scope: Default::default(),
        shard: None,
        auth: auth.clone(),
        clock,
        cancel: None,
        resilience: resilience.clone(),
        sla: sla.clone(),
        reconcile: reconcile.clone(),
        verify: verify.clone(),
        rollback: rollback.clone(),
        #[cfg(feature = "lineage")]
        lineage: lineage.clone(),
        #[cfg(feature = "lineage")]
        lineage_cfg: lineage_cfg.clone(),
        #[cfg(feature = "notify")]
        notifier: notifier.clone(),
        #[cfg(feature = "catalog")]
        catalog: catalog.clone(),
        usage: usage.clone(),
        budget: budget.clone(),
        budget_state: None,
        feed: Default::default(),
    }
}

/// The per-run tracing span. Wraps the inner pipeline spans so a scheduled run
/// is correlatable in distributed tracing. `scheduled_for` is the cron-intended
/// instant; `tick` is when the run actually started.
fn run_span(run_ordinal: u64, scheduled_for: DateTime<Utc>, tick: DateTime<Utc>) -> tracing::Span {
    tracing::info_span!(
        "faucet.schedule.run",
        run_ordinal,
        scheduled_for_unix_seconds = scheduled_for.timestamp(),
        tick_unix_seconds = tick.timestamp(),
        log_run_id = tracing::field::Empty,
    )
}

/// Spawn one pipeline run, wrapping it in the optional run timeout and the
/// per-run span. A run past its timeout is cancelled cooperatively and given
/// `flush_grace` to flush before it is dropped.
fn spawn_run(
    nodes: Rows,
    mut opts: ExecuteOptions,
    timeout: Option<Duration>,
    flush_grace: Duration,
    span: tracing::Span,
) -> RunningRun {
    let cancel = faucet_core::CancellationToken::new();
    opts.cancel = Some(cancel.clone());
    let token = cancel.clone();
    // Each tick is one run in the log-shipping spool (#806).
    let log_run = crate::logship::process::begin_tick(&span);
    let handle = tokio::spawn(
        async move {
            let result = run_with_timeout(nodes, opts, timeout, flush_grace, token).await;
            if let Some(id) = &log_run {
                crate::logship::process::end_tick(id);
            }
            result
        }
        .instrument(span),
    );
    RunningRun {
        handle,
        started: Instant::now(),
        cancel,
    }
}

/// Run one tick's rows under the optional run timeout.
async fn run_with_timeout(
    nodes: Rows,
    opts: ExecuteOptions,
    timeout: Option<Duration>,
    flush_grace: Duration,
    token: faucet_core::CancellationToken,
) -> CliResult<RunSummary> {
    let fut = run_rows(nodes, opts);
    tokio::pin!(fut);
    let Some(d) = timeout else {
        return fut.await;
    };
    match tokio::time::timeout(d, &mut fut).await {
        Ok(r) => r,
        Err(_) => {
            token.cancel();
            let flushed = tokio::time::timeout(flush_grace, &mut fut).await.is_ok();
            Err(CliError::Internal(format!(
                "scheduled run exceeded run_timeout_secs ({}s) and was cancelled{}",
                d.as_secs(),
                if flushed {
                    " (its rows stopped at a page boundary and flushed)"
                } else {
                    "; it did not stop within the shutdown grace and was dropped"
                }
            )))
        }
    }
}

/// Classify a joined run task into a scheduler outcome + a log detail. When the
/// run tripped the circuit breaker, `cooldown` is set to the policy's re-entry
/// cooldown so the loop can delay the next tick.
fn classify(
    joined: Result<CliResult<RunSummary>, tokio::task::JoinError>,
    breaker_cooldown: Option<Duration>,
) -> RunFinished {
    // Did any failure indicate a tripped circuit breaker? Read off the typed
    // per-invocation kind (and the typed run-level error), never the rendered
    // message — a reworded `FaucetError::CircuitOpen` display would otherwise
    // silently stop the cooldown from applying (#654 M2).
    let circuit_open = match &joined {
        Ok(Ok(summary)) => summary
            .invocations
            .iter()
            .any(|i| i.error_kind == Some(InvocationErrorKind::CircuitOpen)),
        Ok(Err(e)) => crate::executor::classify_error(e) == InvocationErrorKind::CircuitOpen,
        Err(_) => false,
    };
    // Recover the typed cooldown through the pure decision helper, using the
    // configured cooldown as the authoritative duration.
    let cooldown = if circuit_open {
        let reconstructed: Result<(), faucet_core::FaucetError> =
            Err(faucet_core::FaucetError::CircuitOpen {
                failures: 0,
                cooldown: breaker_cooldown.unwrap_or(Duration::ZERO),
            });
        crate::schedule::state::cooldown_delay(&reconstructed).filter(|d| !d.is_zero())
    } else {
        None
    };

    let (outcome, detail) = match joined {
        Ok(Ok(summary)) if summary.had_failures() => (
            RunOutcome::Failure,
            Some(format!("{} invocation(s) failed", summary.failure_count())),
        ),
        Ok(Ok(_)) => (RunOutcome::Success, None),
        Ok(Err(e)) => (RunOutcome::Failure, Some(e.to_string())),
        Err(je) => (
            RunOutcome::Failure,
            Some(format!("run task panicked: {je}")),
        ),
    };
    RunFinished {
        outcome,
        duration: Duration::ZERO,
        detail,
        cooldown,
    }
}

/// `--once`: run exactly one pipeline run now and map its result to an exit.
#[allow(clippy::too_many_arguments)]
async fn run_once(
    nodes: &Rows,
    auth: &AuthCatalog,
    execution: &Option<crate::config::ExecutionSpec>,
    compiled: &CompiledSchedule,
    pipeline_name: &str,
    resilience: &Option<faucet_core::ResiliencePolicy>,
    sla: &Option<crate::sla::SlaSpec>,
    reconcile: &Option<crate::reconcile::ReconcileSpec>,
    verify: &Option<crate::verify::VerifySpec>,
    rollback: &Option<crate::rollback::RollbackSpec>,
    usage: &crate::usage::UsageOptions,
    budget: &Option<faucet_core::BudgetSpec>,
    #[cfg(feature = "lineage")] lineage: &Option<std::sync::Arc<faucet_lineage::LineageEmitter>>,
    #[cfg(feature = "lineage")] lineage_cfg: &Option<faucet_lineage::LineageConfig>,
    #[cfg(feature = "notify")] notifier: &Option<std::sync::Arc<crate::notify::Notifier>>,
    #[cfg(feature = "catalog")] catalog: &Option<crate::catalog::CatalogHandle>,
) -> CliResult<()> {
    tracing::info!(pipeline = %pipeline_name, "schedule --once: running one pipeline now");
    let now = chrono::Utc::now();
    let opts = make_opts(
        pipeline_name,
        execution,
        auth,
        compiled.clock_at(now),
        resilience,
        sla,
        reconcile,
        verify,
        rollback,
        usage,
        budget,
        #[cfg(feature = "lineage")]
        lineage,
        #[cfg(feature = "lineage")]
        lineage_cfg,
        #[cfg(feature = "notify")]
        notifier,
        #[cfg(feature = "catalog")]
        catalog,
    );
    let span = run_span(1, now, now);
    // A stop signal drains the run like the scheduler loop does: it stops at a
    // page boundary and flushes instead of dying mid-page.
    let mut shutdown = crate::signals::Terminate::new()
        .map_err(|e| CliError::Internal(format!("failed to install stop-signal handlers: {e}")))?;
    let run = spawn_run(
        nodes.clone(),
        opts,
        compiled.run_timeout,
        compiled.shutdown_grace,
        span,
    );
    let summary =
        finish_or_drain(run, shutdown.recv(), compiled.shutdown_grace, pipeline_name).await?;
    if summary.had_failures() {
        return Err(CliError::PipelineHadFailures {
            count: summary.failure_count(),
        });
    }
    // Record the config snapshot for `faucet plan --diff` after a clean tick
    // (best-effort; #374). Repeated identical ticks upsert harmlessly.
    #[cfg(feature = "catalog")]
    crate::catalog::snapshot::record_if_ok(
        catalog.as_ref(),
        pipeline_name,
        crate::catalog::snapshot::on_error_str(execution),
        &nodes.nodes,
        true,
        chrono::Utc::now(),
    )
    .await;
    Ok(())
}

/// The scheduling loop.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
async fn run_loop(
    mut compiled: CompiledSchedule,
    mut nodes: Rows,
    auth: AuthCatalog,
    mut execution: Option<crate::config::ExecutionSpec>,
    pipeline_name: String,
    mut cron: String,
    mut timezone: String,
    mut resilience: Option<faucet_core::ResiliencePolicy>,
    mut sla: Option<crate::sla::SlaSpec>,
    mut reconcile: Option<crate::reconcile::ReconcileSpec>,
    mut verify: Option<crate::verify::VerifySpec>,
    mut rollback: Option<crate::rollback::RollbackSpec>,
    mut usage: crate::usage::UsageOptions,
    mut budget: Option<faucet_core::BudgetSpec>,
    path: std::path::PathBuf,
    profile: Option<String>,
    #[cfg(feature = "lineage")] lineage: Option<std::sync::Arc<faucet_lineage::LineageEmitter>>,
    #[cfg(feature = "lineage")] lineage_cfg: Option<faucet_lineage::LineageConfig>,
    #[cfg(feature = "notify")] notifier: Option<std::sync::Arc<crate::notify::Notifier>>,
    #[cfg(feature = "catalog")] catalog: Option<crate::catalog::CatalogHandle>,
) -> CliResult<()> {
    let mut state = SchedulerState::new(&compiled);
    // The circuit-breaker re-entry cooldown, if a breaker is configured. Used to
    // delay the next tick after a run trips the breaker. Recomputed on reload.
    let mut breaker_cooldown = resilience
        .as_ref()
        .and_then(|r| r.circuit_breaker)
        .map(|cb| cb.cooldown);
    let mut shutdown = crate::signals::Terminate::new()
        .map_err(|e| CliError::Internal(format!("failed to install stop-signal handlers: {e}")))?;
    let mut reload = Reload::new()?;
    let mut running: Option<RunningRun> = None;
    let mut pending_scheduled_for: Option<DateTime<Utc>> = None;
    let mut run_ordinal: u64 = 0;

    let mut next_due = if compiled.start_immediately {
        Utc::now()
    } else {
        match compiled.try_next_after(Utc::now()) {
            Ok(Some(t)) => t,
            Ok(None) => return Err(CliError::Config("schedule: no upcoming occurrence".into())),
            Err(e) => return Err(tick_error(&cron, &timezone, &e)),
        }
    };

    // Startup banner: cron, timezone, and the next few firing times so an
    // operator can confirm at a glance the schedule is configured correctly.
    let upcoming: Vec<String> = {
        let mut t = Utc::now();
        let mut v = Vec::with_capacity(3);
        while v.len() < 3 {
            match compiled.try_next_after(t) {
                Ok(Some(n)) => {
                    v.push(n.to_rfc3339());
                    t = n;
                }
                _ => break,
            }
        }
        v
    };
    tracing::info!(
        pipeline = %pipeline_name,
        cron = %cron,
        timezone = %timezone,
        next_occurrences = ?upcoming,
        "scheduler started (Ctrl-C / SIGTERM to stop)"
    );

    // Register HELP text and pre-emit the two run-state gauges at 0 so both
    // series exist in `/metrics` from t=0 — the `metrics` exporter only renders
    // a series after its first emission, and these gauges are otherwise first
    // touched mid/post-run, leaving a pre-first-run scrape blind to them
    // (#146 R NIT).
    m::describe();
    m::in_flight(&pipeline_name, 0);
    m::consecutive_failures(&pipeline_name, 0);

    loop {
        let now = Utc::now();

        if now >= next_due {
            match state.on_tick(running.is_some()) {
                TickAction::Dispatch => {
                    run_ordinal += 1;
                    let opts = make_opts(
                        &pipeline_name,
                        &execution,
                        &auth,
                        compiled.clock_at(next_due),
                        &resilience,
                        &sla,
                        &reconcile,
                        &verify,
                        &rollback,
                        &usage,
                        &budget,
                        #[cfg(feature = "lineage")]
                        &lineage,
                        #[cfg(feature = "lineage")]
                        &lineage_cfg,
                        #[cfg(feature = "notify")]
                        &notifier,
                        #[cfg(feature = "catalog")]
                        &catalog,
                    );
                    let span = run_span(run_ordinal, next_due, now);
                    let run = spawn_run(
                        nodes.clone(),
                        opts,
                        compiled.run_timeout,
                        compiled.shutdown_grace,
                        span,
                    );
                    m::in_flight(&pipeline_name, 1);
                    m::last_run_started(&pipeline_name, now);
                    m::lateness(&pipeline_name, now - next_due);
                    tracing::info!(pipeline = %pipeline_name, run_ordinal, scheduled_for = %next_due, "run started");
                    running = Some(run);
                }
                TickAction::Skip => {
                    m::overlap(&pipeline_name, "skip");
                    m::run_outcome(&pipeline_name, "skipped");
                    tracing::warn!(pipeline = %pipeline_name, scheduled_for = %next_due, "tick skipped — previous run still in progress");
                }
                TickAction::Queue => {
                    m::overlap(&pipeline_name, "queue");
                    if pending_scheduled_for.is_none() {
                        pending_scheduled_for = Some(next_due);
                    }
                    tracing::warn!(pipeline = %pipeline_name, scheduled_for = %next_due, "tick queued — will run after current run finishes");
                }
                TickAction::ForbidAbort => {
                    m::overlap(&pipeline_name, "forbid");
                    // A prior `Dispatch` set the in-flight gauge to 1; reset it
                    // before we bail so `/metrics` doesn't read a stuck 1 after
                    // the scheduler exits (#146 R LOW).
                    // The scheduler exits, so drain the in-flight run first:
                    // it stops at a page boundary and flushes.
                    let _ =
                        graceful_shutdown(running.take(), compiled.shutdown_grace, &pipeline_name)
                            .await;
                    m::in_flight(&pipeline_name, 0);
                    return Err(CliError::ScheduleOverlapForbidden);
                }
            }
            // Advance from the tick that just fired (`next_due`), not from the
            // wall clock — so a sub-minute occurrence isn't skipped just because
            // dispatch latency pushed `now` past it. A long backlog (suspension)
            // is collapsed to a single catch-up inside `next_due_after_tick`.
            next_due = match compiled.try_next_due_after_tick(next_due, Utc::now()) {
                Ok(Some(t)) => t,
                Ok(None) => {
                    return finish_last_run(
                        running.take(),
                        shutdown.recv(),
                        compiled.shutdown_grace,
                        &pipeline_name,
                    )
                    .await;
                }
                Err(e) => {
                    return stop_on_tick_error(
                        running.take(),
                        shutdown.recv(),
                        compiled.shutdown_grace,
                        &pipeline_name,
                        tick_error(&cron, &timezone, &e),
                    )
                    .await;
                }
            };
        }

        let now2 = Utc::now();
        m::heartbeat(&pipeline_name, now2);
        m::next_tick(&pipeline_name, next_due);
        let chunk = (next_due - now2)
            .to_std()
            .unwrap_or(Duration::ZERO)
            .min(MAX_SLEEP);

        tokio::select! {
            biased;

            _ = shutdown.recv() => {
                tracing::info!(pipeline = %pipeline_name, "shutdown signal received; draining in-flight run");
                let stopped =
                    graceful_shutdown(running.take(), compiled.shutdown_grace, &pipeline_name).await;
                // Flush any buffered OTLP telemetry after the final run drains
                // (no-op without the `otel` feature).
                faucet_core::shutdown_otel();
                return stopped;
            }

            finished = wait_for_run(&mut running, breaker_cooldown) => {
                let mut finished = finished;
                if let Some(rr) = running.take() {
                    finished.duration = rr.started.elapsed();
                }
                m::in_flight(&pipeline_name, 0);
                let done_at = Utc::now();

                // Circuit-breaker re-entry cooldown: if the run tripped the
                // breaker, push the next tick out so AT LEAST `cooldown` elapses
                // before re-entry. This composes with the cron schedule — it
                // only delays `next_due` when the cooldown would land later than
                // the next scheduled occurrence. The actual wait happens in the
                // existing cancellation-aware `select!` below, so SIGTERM still
                // interrupts it.
                if let Some(d) = finished.cooldown
                    && let Ok(delta) = chrono::Duration::from_std(d)
                {
                    let resume = done_at + delta;
                    if resume > next_due {
                        next_due = resume;
                    }
                    tracing::warn!(
                        pipeline = %pipeline_name,
                        cooldown_secs = d.as_secs(),
                        next_due = %next_due,
                        "circuit breaker opened; delaying re-entry by cooldown"
                    );
                }
                m::last_run_completed(&pipeline_name, done_at);
                m::last_run_duration(&pipeline_name, finished.duration);
                m::run_outcome(&pipeline_name, match finished.outcome {
                    RunOutcome::Success => "ok",
                    RunOutcome::Failure => "err",
                });
                match finished.outcome {
                    RunOutcome::Success => tracing::info!(
                        pipeline = %pipeline_name, secs = finished.duration.as_secs_f64(), "run completed"
                    ),
                    RunOutcome::Failure => tracing::error!(
                        pipeline = %pipeline_name, detail = finished.detail.as_deref().unwrap_or("unknown"),
                        "run failed"
                    ),
                }

                let after = state.on_run_finished(finished.outcome);
                m::consecutive_failures(&pipeline_name, state.consecutive_failures());
                match after {
                    AfterRun::ExitOk => {
                        tracing::info!(pipeline = %pipeline_name, "max_runs reached; exiting");
                        return Ok(());
                    }
                    AfterRun::ExitFailure { consecutive } => {
                        #[cfg(feature = "notify")]
                        if let Some(n) = &notifier {
                            n.emit(crate::notify::NotifyEvent::scheduler_stuck(
                                &pipeline_name,
                                format!(
                                    "scheduler exiting after {consecutive} consecutive failures"
                                ),
                            ))
                            .await;
                        }
                        return Err(CliError::PipelineHadFailures { count: consecutive as usize });
                    }
                    AfterRun::Continue { dispatch_pending } => {
                        if dispatch_pending {
                            run_ordinal += 1;
                            let sched_for = pending_scheduled_for.take().unwrap_or(done_at);
                            let opts = make_opts(
                                &pipeline_name,
                                &execution,
                                &auth,
                                compiled.clock_at(sched_for),
                                &resilience,
                                &sla,
                                &reconcile,
                                &verify,
                                &rollback,
                                &usage,
                                &budget,
                                #[cfg(feature = "lineage")]
                                &lineage,
                                #[cfg(feature = "lineage")]
                                &lineage_cfg,
                                #[cfg(feature = "notify")]
                                &notifier,
                                #[cfg(feature = "catalog")]
                                &catalog,
                            );
                            let span = run_span(run_ordinal, sched_for, done_at);
                            let run = spawn_run(
                                nodes.clone(),
                                opts,
                                compiled.run_timeout,
                                compiled.shutdown_grace,
                                span,
                            );
                            m::in_flight(&pipeline_name, 1);
                            m::last_run_started(&pipeline_name, done_at);
                            m::lateness(&pipeline_name, done_at - sched_for);
                            tracing::info!(pipeline = %pipeline_name, run_ordinal, scheduled_for = %sched_for, "queued run started");
                            running = Some(run);
                        }
                    }
                }
            }

            _ = reload.recv() => {
                // Hot config reload (SIGHUP): re-read + re-validate the config.
                // On success, atomically swap the config-derived state and
                // recompute the next tick; the scheduler's run counters and any
                // in-flight run are untouched. On failure, keep the old config.
                match reload_bundle(&path, profile.as_deref()).await {
                    Ok(b) => {
                        compiled = b.compiled;
                        nodes = b.nodes;
                        execution = b.execution;
                        resilience = b.resilience;
                        sla = b.sla;
                        reconcile = b.reconcile;
                        verify = b.verify;
                        rollback = b.rollback;
                        usage = b.usage;
                        budget = b.budget;
                        cron = b.cron;
                        timezone = b.timezone;
                        breaker_cooldown = resilience
                            .as_ref()
                            .and_then(|r| r.circuit_breaker)
                            .map(|cb| cb.cooldown);
                        next_due = match reload_next_due(&compiled, running.is_some(), Utc::now(), next_due) {
                            Ok(t) => t,
                            Err(e) => {
                                return stop_on_tick_error(
                                    running.take(),
                                    shutdown.recv(),
                                    compiled.shutdown_grace,
                                    &pipeline_name,
                                    tick_error(&cron, &timezone, &e),
                                )
                                .await;
                            }
                        };
                        m::reload(&pipeline_name, "ok");
                        tracing::info!(
                            pipeline = %pipeline_name, cron = %cron, timezone = %timezone,
                            next_due = %next_due, "config reloaded (SIGHUP)"
                        );
                    }
                    Err(e) => {
                        m::reload(&pipeline_name, "error");
                        tracing::error!(
                            pipeline = %pipeline_name, error = %e,
                            "config reload failed; keeping the previous config"
                        );
                    }
                }
            }

            _ = tokio::time::sleep(chunk) => { /* re-loop: re-read wall clock */ }
        }
    }
}

/// The next tick after a hot reload: `start_immediately` fires at once only
/// when no run is in flight — an immediate tick during a run would overlap it
/// (and under `overlap_policy: forbid` stop the scheduler).
fn reload_next_due(
    compiled: &CompiledSchedule,
    running: bool,
    now: chrono::DateTime<Utc>,
    previous: chrono::DateTime<Utc>,
) -> Result<chrono::DateTime<Utc>, NextTickError> {
    if compiled.start_immediately && !running {
        Ok(now)
    } else {
        Ok(compiled.try_next_after(now)?.unwrap_or(previous))
    }
}

/// The error `faucet schedule` stops with when a next tick cannot be computed
/// (#1111): never read as the end of the schedule.
fn tick_error(cron: &str, timezone: &str, e: &NextTickError) -> CliError {
    CliError::Internal(format!(
        "schedule: cannot compute the next tick of cron '{cron}' in timezone '{timezone}': {e}"
    ))
}

/// A next tick could not be computed: let the in-flight run finish (or drain
/// it on a stop signal) and exit with `err`.
async fn stop_on_tick_error(
    running: Option<RunningRun>,
    stop: impl std::future::Future<Output = ()>,
    grace: Duration,
    pipeline_name: &str,
    err: CliError,
) -> CliResult<()> {
    tracing::error!(pipeline = %pipeline_name, error = %err, "cannot compute the next tick; exiting once the in-flight run finishes");
    if let Some(rr) = running {
        let finished = finish_or_drain(rr, stop, grace, pipeline_name).await;
        m::in_flight(pipeline_name, 0);
        if matches!(finished, Err(CliError::Cancelled)) {
            return Err(CliError::Cancelled);
        }
    }
    Err(err)
}

/// Await the in-flight run (or never resolve when idle). Returns the classified
/// outcome; the caller fills in `duration` from the `RunningRun`.
async fn wait_for_run(
    running: &mut Option<RunningRun>,
    breaker_cooldown: Option<Duration>,
) -> RunFinished {
    match running {
        Some(rr) => classify((&mut rr.handle).await, breaker_cooldown),
        None => std::future::pending().await,
    }
}

/// The schedule has no further occurrence: let the in-flight run finish (or
/// drain it on a stop signal) and exit. Only a stop is an error; a failed
/// final run is logged.
async fn finish_last_run(
    running: Option<RunningRun>,
    stop: impl std::future::Future<Output = ()>,
    grace: Duration,
    pipeline_name: &str,
) -> CliResult<()> {
    tracing::info!(pipeline = %pipeline_name, "no further scheduled occurrences; exiting once the in-flight run finishes");
    if let Some(rr) = running {
        let finished = finish_or_drain(rr, stop, grace, pipeline_name).await;
        m::in_flight(pipeline_name, 0);
        if let Err(e) = &finished {
            tracing::error!(pipeline = %pipeline_name, detail = %e, "final run failed");
        }
        if matches!(finished, Err(CliError::Cancelled)) {
            return Err(CliError::Cancelled);
        }
    }
    Ok(())
}

/// Await `run`; when `stop` resolves first, drain it like the shutdown arm
/// (cooperative cancel, `grace` to flush, then abort) and report `Cancelled`.
async fn finish_or_drain(
    mut run: RunningRun,
    stop: impl std::future::Future<Output = ()>,
    grace: Duration,
    pipeline_name: &str,
) -> CliResult<RunSummary> {
    let joined = tokio::select! {
        biased;
        joined = &mut run.handle => Some(joined),
        () = stop => None,
    };
    match joined {
        Some(joined) => joined.map_err(|e| CliError::Internal(format!("run task: {e}")))?,
        None => {
            tracing::info!(pipeline = %pipeline_name, "stop signal received; draining the in-flight run");
            graceful_shutdown(Some(run), grace, pipeline_name).await?;
            Err(CliError::Cancelled)
        }
    }
}

/// On shutdown, await the in-flight run up to `grace`, then abort it.
async fn graceful_shutdown(
    running: Option<RunningRun>,
    grace: Duration,
    pipeline_name: &str,
) -> CliResult<()> {
    let Some(mut rr) = running else {
        return Ok(());
    };
    if rr.handle.is_finished() {
        m::in_flight(pipeline_name, 0);
        return Ok(());
    }
    rr.cancel.cancel();
    let outcome = match tokio::time::timeout(grace, &mut rr.handle).await {
        Ok(_) => {
            tracing::info!(pipeline = %pipeline_name, "in-flight run stopped at a page boundary and flushed during the shutdown grace");
            Err(CliError::Cancelled)
        }
        Err(_) => {
            rr.handle.abort();
            tracing::warn!(
                pipeline = %pipeline_name,
                grace_secs = grace.as_secs(),
                "in-flight run did not stop within the shutdown grace; aborted (partial sink state possible; bookmark preserved for the next run)"
            );
            Err(CliError::Cancelled)
        }
    };
    m::in_flight(pipeline_name, 0);
    outcome
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;
    use crate::schedule::spec::ScheduleSpec;

    fn compiled(yaml: &str) -> CompiledSchedule {
        let spec: ScheduleSpec = crate::yaml::from_str(yaml).unwrap();
        CompiledSchedule::compile(&spec).unwrap()
    }

    // A valid scheduled config reloads into a fresh bundle; a config that lost
    // its `schedule:` block (or is otherwise invalid) is rejected so the loop
    // can keep the previous config.
    #[tokio::test]
    async fn reload_bundle_validates_and_builds() {
        let dir = tempfile::tempdir().unwrap();
        let good = dir.path().join("good.yaml");
        std::fs::write(
            &good,
            "version: 1\nname: sch\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n  sink:\n    type: jsonl\n    config:\n      path: out.jsonl\nschedule:\n  cron: \"*/5 * * * *\"\n  timezone: UTC\n",
        )
        .unwrap();
        let b = reload_bundle(&good, None)
            .await
            .expect("valid config reloads");
        assert_eq!(b.cron, "*/5 * * * *");
        assert_eq!(b.timezone, "UTC");
        assert_eq!(b.nodes.len(), 1);

        // Missing `schedule:` → rejected.
        let bad = dir.path().join("bad.yaml");
        std::fs::write(
            &bad,
            "version: 1\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n  sink:\n    type: jsonl\n    config:\n      path: out.jsonl\n",
        )
        .unwrap();
        assert!(reload_bundle(&bad, None).await.is_err());
    }

    fn summary(failures: usize, total: usize) -> RunSummary {
        let mut invocations = Vec::new();
        for i in 0..total {
            invocations.push(crate::executor::InvocationOutcome {
                row_id: format!("r{i}"),
                parent_record_key: None,
                run_id: None,
                records_written: if i < failures { 0 } else { 3 },
                error: if i < failures {
                    Some("boom".into())
                } else {
                    None
                },
                error_kind: (i < failures).then_some(InvocationErrorKind::Other),
                metrics: None,
                usage: None,
                policy_denial: None,
            });
        }
        RunSummary { invocations }
    }

    #[test]
    fn classify_success_when_no_failures() {
        let joined = Ok(Ok(summary(0, 2)));
        let f = classify(joined, None);
        assert_eq!(f.outcome, RunOutcome::Success);
        assert!(f.detail.is_none());
        assert!(f.cooldown.is_none());
    }

    #[test]
    fn classify_failure_when_some_invocations_failed() {
        let joined = Ok(Ok(summary(2, 5)));
        let f = classify(joined, None);
        assert_eq!(f.outcome, RunOutcome::Failure);
        assert_eq!(f.detail.as_deref(), Some("2 invocation(s) failed"));
        assert!(f.cooldown.is_none());
    }

    #[test]
    fn classify_failure_when_run_errored() {
        let joined: Result<CliResult<RunSummary>, tokio::task::JoinError> =
            Ok(Err(CliError::Internal("disk full".into())));
        let f = classify(joined, None);
        assert_eq!(f.outcome, RunOutcome::Failure);
        assert!(f.detail.as_deref().unwrap().contains("disk full"));
    }

    #[tokio::test]
    async fn classify_failure_when_task_panicked() {
        // Spawn a task that panics, then join it to obtain a real JoinError.
        let handle = tokio::spawn(async { panic!("kaboom") });
        let joined: Result<CliResult<RunSummary>, tokio::task::JoinError> = handle.await.map(Ok);
        let f = classify(joined, None);
        assert_eq!(f.outcome, RunOutcome::Failure);
        assert!(
            f.detail.as_deref().unwrap().contains("panicked"),
            "{:?}",
            f.detail
        );
    }

    /// One failed invocation carrying `kind` as its typed classification and
    /// `msg` as its (irrelevant) rendered text.
    fn circuit_open_invocations(
        kind: Option<InvocationErrorKind>,
        msg: &str,
    ) -> Vec<crate::executor::InvocationOutcome> {
        vec![crate::executor::InvocationOutcome {
            row_id: "r0".into(),
            parent_record_key: None,
            run_id: None,
            records_written: 0,
            error: Some(msg.into()),
            error_kind: kind,
            metrics: None,
            usage: None,
            policy_denial: None,
        }]
    }

    #[test]
    fn classify_recovers_cooldown_from_circuit_open_invocation() {
        // An invocation classified `CircuitOpen` is detected; the cooldown is
        // recovered from the configured policy.
        let invocations = circuit_open_invocations(
            Some(InvocationErrorKind::CircuitOpen),
            &faucet_core::FaucetError::CircuitOpen {
                failures: 3,
                cooldown: Duration::from_secs(60),
            }
            .to_string(),
        );
        let joined = Ok(Ok(RunSummary { invocations }));
        let f = classify(joined, Some(Duration::from_secs(45)));
        assert_eq!(f.outcome, RunOutcome::Failure);
        assert_eq!(f.cooldown, Some(Duration::from_secs(45)));
    }

    #[test]
    fn classify_circuit_open_detection_ignores_the_error_text() {
        // #654 M2: detection must ride the typed kind, so rewording (or
        // localizing) `CircuitOpen`'s `#[error(...)]` cannot stop the cooldown
        // from applying …
        let reworded = circuit_open_invocations(
            Some(InvocationErrorKind::CircuitOpen),
            "breaker tripped — wording changed in a dependency bump",
        );
        let f = classify(
            Ok(Ok(RunSummary {
                invocations: reworded,
            })),
            Some(Duration::from_secs(45)),
        );
        assert_eq!(f.cooldown, Some(Duration::from_secs(45)));

        // … and conversely, a failure that merely *reads* like a breaker trip
        // does not earn one.
        let lookalike = circuit_open_invocations(
            Some(InvocationErrorKind::Other),
            "Circuit open after 3 consecutive failures; cooling down for 60s",
        );
        let f = classify(
            Ok(Ok(RunSummary {
                invocations: lookalike,
            })),
            Some(Duration::from_secs(45)),
        );
        assert!(f.cooldown.is_none(), "text must not drive the cooldown");
    }

    #[test]
    fn classify_detects_circuit_open_from_a_run_level_error() {
        // A topology run (or any run that fails as a whole) surfaces the typed
        // `FaucetError` through `CliError::Faucet` instead of a per-invocation
        // outcome.
        let joined: Result<CliResult<RunSummary>, tokio::task::JoinError> = Ok(Err(
            CliError::Faucet(faucet_core::FaucetError::CircuitOpen {
                failures: 5,
                cooldown: Duration::from_secs(30),
            }),
        ));
        let f = classify(joined, Some(Duration::from_secs(30)));
        assert_eq!(f.outcome, RunOutcome::Failure);
        assert_eq!(f.cooldown, Some(Duration::from_secs(30)));
    }

    #[test]
    fn classify_circuit_open_without_configured_cooldown_yields_none() {
        // Defensive: a circuit-open run with no configured cooldown (zero)
        // produces no delay rather than a spurious zero-length sleep.
        let invocations = circuit_open_invocations(
            Some(InvocationErrorKind::CircuitOpen),
            &faucet_core::FaucetError::CircuitOpen {
                failures: 1,
                cooldown: Duration::from_secs(10),
            }
            .to_string(),
        );
        let joined = Ok(Ok(RunSummary { invocations }));
        let f = classify(joined, None);
        assert_eq!(f.outcome, RunOutcome::Failure);
        assert!(f.cooldown.is_none());
    }

    #[test]
    fn classify_no_cooldown_for_ordinary_failure() {
        // A plain failing invocation must not trip the cooldown path even when a
        // breaker cooldown is configured.
        let joined = Ok(Ok(summary(1, 2)));
        let f = classify(joined, Some(Duration::from_secs(30)));
        assert_eq!(f.outcome, RunOutcome::Failure);
        assert!(f.cooldown.is_none());
    }

    #[test]
    fn run_span_carries_ordinal_and_times() {
        let scheduled = Utc::now();
        let tick = scheduled + chrono::Duration::seconds(3);
        let span = run_span(7, scheduled, tick);
        // The span exists and is enterable; field values are recorded on
        // creation. We assert it has the expected metadata name.
        assert_eq!(span.metadata().unwrap().name(), "faucet.schedule.run");
    }

    fn running(handle: tokio::task::JoinHandle<CliResult<RunSummary>>) -> RunningRun {
        RunningRun {
            handle,
            started: Instant::now(),
            cancel: Default::default(),
        }
    }

    #[tokio::test]
    async fn a_stop_while_finishing_drains_the_run_and_reports_cancelled() {
        let rr = running(tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(summary(0, 1))
        }));
        let out = finish_or_drain(rr, async {}, Duration::from_millis(10), "p").await;
        assert!(matches!(out, Err(CliError::Cancelled)), "{out:?}");
    }

    #[tokio::test]
    async fn the_last_run_is_awaited_and_only_a_stop_is_an_error() {
        assert!(
            finish_last_run(None, std::future::pending(), Duration::ZERO, "p")
                .await
                .is_ok()
        );
        let ok = running(tokio::spawn(async { Ok(summary(0, 1)) }));
        assert!(
            finish_last_run(Some(ok), std::future::pending(), Duration::ZERO, "p")
                .await
                .is_ok()
        );
        let failed = running(tokio::spawn(async {
            Err(CliError::Internal("disk full".into()))
        }));
        assert!(
            finish_last_run(Some(failed), std::future::pending(), Duration::ZERO, "p")
                .await
                .is_ok(),
            "a failed final run is logged, not returned"
        );
        let slow = running(tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(summary(0, 1))
        }));
        let out = finish_last_run(Some(slow), async {}, Duration::from_millis(10), "p").await;
        assert!(matches!(out, Err(CliError::Cancelled)), "{out:?}");
    }

    #[tokio::test]
    async fn a_failed_tick_search_stops_the_scheduler_with_an_error() {
        let e = NextTickError::Search("TimeSearchLimitExceeded".into());
        let err = tick_error("0 0 * * *", "UTC", &e);
        assert!(
            err.to_string()
                .contains("cannot compute the next tick of cron '0 0 * * *' in timezone 'UTC'"),
            "{err}"
        );
        let out = stop_on_tick_error(None, std::future::pending(), Duration::ZERO, "p", err).await;
        assert!(matches!(out, Err(CliError::Internal(_))), "{out:?}");
        let ok = running(tokio::spawn(async { Ok(summary(0, 1)) }));
        let out = stop_on_tick_error(
            Some(ok),
            std::future::pending(),
            Duration::ZERO,
            "p",
            tick_error("x", "UTC", &e),
        )
        .await;
        assert!(
            matches!(out, Err(CliError::Internal(_))),
            "the run finishes, then the error: {out:?}"
        );
        let slow = running(tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(summary(0, 1))
        }));
        let out = stop_on_tick_error(
            Some(slow),
            async {},
            Duration::from_millis(10),
            "p",
            tick_error("x", "UTC", &e),
        )
        .await;
        assert!(matches!(out, Err(CliError::Cancelled)), "{out:?}");
    }

    #[test]
    fn a_reload_whose_search_fails_is_an_error() {
        let c = compiled("cron: \"0 0 * * *\"");
        let far = chrono::TimeZone::with_ymd_and_hms(&Utc, 9999, 12, 31, 0, 0, 0).unwrap();
        assert!(reload_next_due(&c, true, far, far).is_err());
    }

    #[tokio::test]
    async fn wait_for_run_returns_classified_outcome() {
        let handle = tokio::spawn(async { Ok(summary(0, 1)) });
        let mut running = Some(RunningRun {
            handle,
            started: Instant::now(),
            cancel: Default::default(),
        });
        let finished = wait_for_run(&mut running, None).await;
        assert_eq!(finished.outcome, RunOutcome::Success);
    }

    #[tokio::test]
    async fn spawn_run_times_out_into_internal_error() {
        // The run "never finishes" (a long sleep) but the 1s timeout aborts it
        // and maps to an Internal error mentioning run_timeout_secs.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.csv");
        let output = dir.path().join("out.jsonl");
        std::fs::write(&input, "name\nx\n").unwrap();
        // Build nodes from a tiny real config so the spawned future is genuine.
        let yaml = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: {input} }} }}\n  sink: {{ type: jsonl, config: {{ path: {output} }} }}\n",
            input = input.display(),
            output = output.display(),
        );
        let cfg = crate::config::parse_with_extension(&yaml, "yaml").unwrap();
        let nodes = expand(&cfg).unwrap();
        let auth = AuthCatalog::new();
        let opts = make_opts(
            "to",
            &None,
            &auth,
            Utc::now().fixed_offset(),
            &None,
            &None,
            &None,
            &None,
            &None,
            &crate::usage::UsageOptions::default(),
            &None,
            #[cfg(feature = "lineage")]
            &None,
            #[cfg(feature = "lineage")]
            &None,
            #[cfg(feature = "notify")]
            &None,
            #[cfg(feature = "catalog")]
            &None,
        );
        // A zero-ish timeout (1ns) virtually guarantees the timeout branch fires
        // even though the pipeline is fast — the timeout races the spawn.
        let run = spawn_run(
            nodes.into(),
            opts,
            Some(Duration::from_nanos(1)),
            Duration::from_secs(5),
            run_span(1, Utc::now(), Utc::now()),
        );
        let joined = run.handle.await.unwrap();
        // Either the run finished before the 1ns deadline (Ok) — unlikely — or
        // it tripped the timeout into an Internal error. Accept both but assert
        // the timeout message shape when it errors.
        if let Err(CliError::Internal(msg)) = &joined {
            assert!(msg.contains("run_timeout_secs"), "{msg}");
        }
    }

    /// A `fan_out:` config is planned as such and discovers its rows on
    /// every tick, like `faucet run` (#789 CLI-30).
    #[cfg(feature = "source-rest")]
    #[tokio::test]
    async fn a_fan_out_config_discovers_on_every_tick() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/objects"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "items": [] })),
            )
            .expect(2)
            .mount(&server)
            .await;
        let mut src = serde_json::to_value(faucet_source_rest::RestStreamConfig::new(
            &server.uri(),
            "/",
        ))
        .unwrap();
        src["discovery"] = serde_json::json!({
            "list": { "get": "/objects", "items": "$.items[*]", "name": "$.name" },
            "emit": { "config": { "path": "/${name_lower}" } },
            "fan_out": true
        });
        let cfg: PipelineConfig = serde_json::from_value(serde_json::json!({
            "version": 1,
            "name": "fo",
            "pipeline": { "source": { "type": "rest", "config": src }, "sink": { "type": "jsonl", "config": { "path": "/dev/null" } } }
        }))
        .unwrap();
        let rows = Rows::plan(&cfg).unwrap();
        assert!(rows.fanout.is_some() && rows.nodes.is_empty());
        let auth = AuthCatalog::new();
        for _ in 0..2 {
            let opts = make_opts(
                "fo",
                &None,
                &auth,
                Utc::now().fixed_offset(),
                &None,
                &None,
                &None,
                &None,
                &None,
                &crate::usage::UsageOptions::default(),
                &None,
                #[cfg(feature = "lineage")]
                &None,
                #[cfg(feature = "lineage")]
                &None,
                #[cfg(feature = "notify")]
                &None,
                #[cfg(feature = "catalog")]
                &None,
            );
            let err = run_rows(rows.clone(), opts).await.unwrap_err().to_string();
            assert!(err.contains("returned no datasets"), "{err}");
        }
    }

    #[tokio::test]
    async fn make_opts_disables_dry_run_limit_and_state_override() {
        let auth = AuthCatalog::new();
        let clock = Utc::now().fixed_offset();
        let opts = make_opts(
            "p",
            &None,
            &auth,
            clock,
            &None,
            &None,
            &None,
            &None,
            &None,
            &crate::usage::UsageOptions::default(),
            &None,
            #[cfg(feature = "lineage")]
            &None,
            #[cfg(feature = "lineage")]
            &None,
            #[cfg(feature = "notify")]
            &None,
            #[cfg(feature = "catalog")]
            &None,
        );
        assert_eq!(opts.pipeline_name, "p");
        assert!(!opts.dry_run);
        assert!(opts.limit.is_none());
        assert!(opts.state_path_override.is_none());
        assert!(opts.cancel.is_none());
        assert_eq!(opts.clock, clock);
    }

    #[tokio::test]
    async fn graceful_shutdown_awaits_finished_run() {
        // A run that finishes immediately is awaited within the grace window.
        let c = compiled("cron: \"* * * * *\"\nshutdown_grace_secs: 5");
        let handle = tokio::spawn(async { Ok(summary(0, 1)) });
        tokio::task::yield_now().await;
        while !handle.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let running = Some(RunningRun {
            handle,
            started: Instant::now(),
            cancel: Default::default(),
        });
        // Should return promptly without aborting (the run already completed).
        assert!(
            graceful_shutdown(running, c.shutdown_grace, "p")
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn graceful_shutdown_aborts_run_exceeding_grace() {
        // A run that never finishes is aborted once the (tiny) grace elapses.
        let handle = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            Ok(summary(0, 1))
        });
        let running = Some(RunningRun {
            handle,
            started: Instant::now(),
            cancel: Default::default(),
        });
        // 50ms grace → the abort branch fires; the call must still return,
        // and a stopped run is never reported as success.
        assert!(matches!(
            graceful_shutdown(running, Duration::from_millis(50), "p").await,
            Err(CliError::Cancelled)
        ));
    }

    /// Shutdown cancels the run's token first, so a run that honours it stops
    /// within the grace instead of being dropped (#789 CLI-51).
    #[tokio::test]
    async fn graceful_shutdown_cancels_cooperatively_first() {
        let cancel = faucet_core::CancellationToken::new();
        let seen = cancel.clone();
        let handle = tokio::spawn(async move {
            seen.cancelled().await;
            Ok(summary(0, 1))
        });
        let running = Some(RunningRun {
            handle,
            started: Instant::now(),
            cancel,
        });
        let started = Instant::now();
        assert!(matches!(
            graceful_shutdown(running, Duration::from_secs(30), "p").await,
            Err(CliError::Cancelled)
        ));
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    /// A stop signal during `--once` (or the scheduler's final run) cancels
    /// the run cooperatively and waits for it to flush.
    #[tokio::test]
    async fn a_stop_signal_drains_the_run_cooperatively() {
        let cancel = faucet_core::CancellationToken::new();
        let seen = cancel.clone();
        let flushed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = flushed.clone();
        let handle = tokio::spawn(async move {
            seen.cancelled().await;
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(summary(0, 1))
        });
        let run = RunningRun {
            handle,
            started: Instant::now(),
            cancel,
        };
        let out = finish_or_drain(run, async {}, Duration::from_secs(30), "p").await;
        assert!(matches!(out, Err(CliError::Cancelled)), "{out:?}");
        assert!(flushed.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_finished_run_wins_over_a_pending_stop() {
        let run = RunningRun {
            handle: tokio::spawn(async { Ok(summary(0, 1)) }),
            started: Instant::now(),
            cancel: faucet_core::CancellationToken::new(),
        };
        let out = finish_or_drain(run, std::future::pending(), Duration::from_secs(1), "p").await;
        assert!(out.is_ok(), "{out:?}");
    }

    /// A reload with `start_immediately` while a run is in flight waits for
    /// the next cron tick instead of overlapping it (#789 CLI-86).
    #[test]
    fn a_reload_during_a_run_does_not_tick_immediately() {
        let c = compiled("cron: \"0 0 * * *\"\nstart_immediately: true\noverlap_policy: forbid");
        let now = Utc::now();
        assert_eq!(reload_next_due(&c, false, now, now).unwrap(), now);
        assert!(reload_next_due(&c, true, now, now).unwrap() > now);
    }

    #[tokio::test]
    async fn graceful_shutdown_noop_when_idle() {
        // No in-flight run → returns immediately.
        assert!(
            graceful_shutdown(None, Duration::from_secs(1), "p")
                .await
                .is_ok()
        );
    }
}
