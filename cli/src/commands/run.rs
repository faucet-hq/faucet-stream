//! `faucet run` — load a pipeline config, expand the matrix, execute every
//! invocation under bounded concurrency.

use crate::cli::{RunArgs, RunOutput};
use crate::config::PipelineConfig;
use crate::error::{CliError, CliResult};
use crate::executor::{ExecuteOptions, RunSummary};
use crate::expand::expand;
use chrono::{DateTime, Utc};
use serde::Serialize;

/// Parse the optional `--clock` override (RFC3339 or `YYYY-MM-DD`), or default
/// to process start. Returned as a UTC fixed-offset clock for `${now.*}`.
/// Shared with `faucet test` (the `--clock` flag and per-case `clock:` field).
pub(crate) fn resolve_run_clock(
    flag: Option<&str>,
) -> CliResult<chrono::DateTime<chrono::FixedOffset>> {
    use chrono::{DateTime, NaiveDate, TimeZone, Utc};
    match flag {
        None => Ok(Utc::now().fixed_offset()),
        Some(s) => {
            if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
                return Ok(dt);
            }
            if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
                let ndt = d.and_hms_opt(0, 0, 0).expect("00:00:00 is valid");
                return Ok(Utc.from_utc_datetime(&ndt).fixed_offset());
            }
            Err(CliError::Config(format!(
                "--clock '{s}' is not RFC3339 (2026-01-31T00:00:00Z) or a date (2026-01-31)"
            )))
        }
    }
}

/// Drive the run future under the inline progress line when a recorder handle
/// is present (interactive terminal, not `--quiet`/`--tui`), else await it
/// plainly. Keeps the two summary call sites in `run` free of nested cfgs.
#[cfg(feature = "cli-progress")]
async fn drive_progress_or_plain<T>(
    run: impl Future<Output = T>,
    pipeline: &str,
    handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
) -> T {
    // Boxed: the executor future is large enough to overflow a test thread's
    // stack when held inline in this frame.
    let run = Box::pin(run);
    match handle {
        Some(h) => crate::progress::drive(run, pipeline, h).await,
        None => run.await,
    }
}

/// Execute the `run` subcommand.
pub async fn run(args: RunArgs) -> CliResult<()> {
    // Rejected up front rather than silently clamped: `--concurrency 0` reads
    // as "unlimited" under the house `0` sentinel but would mean "no
    // connections" here, and the two readings are far enough apart that
    // guessing would be wrong either way (#610).
    if args.concurrency == Some(0) {
        return Err(CliError::Config(
            "--concurrency must be greater than 0 (it is a connection/fetch count, \
             not a `0 = unlimited` sentinel)"
                .into(),
        ));
    }
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;
    let profile = crate::env_loader::effective_profile(args.profile.as_deref());

    // Template Hub (#571): `--source X --sink Y` composes two hub templates
    // into a config document and runs it through the identical path a file
    // would take — params binding, secret resolution, expand, execute.
    // (One `execute` await below, not an early return here: the run future is
    // large, and awaiting it twice doubles the frame — enough to overflow a
    // test thread's stack.)
    let hub_pair = match (&args.source, &args.sink) {
        (Some(s), Some(k)) => Some((s.clone(), k.clone())),
        _ => None,
    };

    let resolved_config_path: Option<std::path::PathBuf> = if args.from_env || hub_pair.is_some() {
        None
    } else {
        Some(match args.config.as_ref() {
            Some(p) => p.clone(),
            None => {
                crate::env_loader::discover_config_path(&cwd).ok_or(CliError::NoConfigOrFromEnv)?
            }
        })
    };

    let cfg = if let Some((source, sink)) = hub_pair {
        let mut sides = crate::hub::resolve_sides(
            &args.hub,
            args.source_hub.as_deref(),
            args.sink_hub.as_deref(),
            args.overlay_hub.as_deref(),
        )
        .await?;
        sides.trusted = args.trust.clone();
        let inputs = crate::config::RunInputs {
            params: crate::params::collect_cli_params(&args.param)?,
            env: crate::params::collect_env_overrides(&args.param_env)?
                .into_iter()
                .collect(),
            mode: crate::params::BindMode::Strict,
        };
        let composition = crate::hub::compose_across_with(
            &source,
            &sink,
            args.overlay.as_deref(),
            &sides,
            Some(crate::hub::ExpandWith::inputs(&inputs)),
        )
        .await?;
        tracing::info!(
            source = %composition.source,
            source_hub = composition.source_hub.as_deref().unwrap_or("(file)"),
            sink = %composition.sink,
            sink_hub = composition.sink_hub.as_deref().unwrap_or("(file)"),
            "hub: composed pairing"
        );
        for w in &composition.warnings {
            crate::commands::emit_diagnostic("warning", w, &[]);
        }
        // Heap-pin the secret-resolving load so the hub branch adds no stack
        // to the run future.
        Box::pin(crate::hub::load_composed_async(&composition, &inputs)).await?
    } else if args.from_env {
        if profile.is_some() {
            tracing::warn!(
                "--profile / FAUCET_PROFILE has no effect in --from-env mode (no config file to compose); ignoring"
            );
        }
        if !args.param.is_empty() || !args.param_env.is_empty() {
            return Err(CliError::Config(
                "--param / --param-env have no effect in --from-env mode: the `params:` block \
                 lives in a config file, and every value already comes from the environment"
                    .into(),
            ));
        }
        Box::pin(crate::env_config::load_from_process_env()).await?
    } else {
        // Typed run params (#444): `--param name=value` / `--param-env NAME[=V]`
        // are bound before the typed parse, so `${param.*}` never reaches a
        // connector. A config with no `params:` block is unaffected.
        let inputs = crate::config::RunInputs {
            params: crate::params::collect_cli_params(&args.param)?,
            env: crate::params::collect_env_overrides(&args.param_env)?
                .into_iter()
                .collect(),
            mode: crate::params::BindMode::Strict,
        };
        let path = resolved_config_path
            .as_ref()
            .expect("YAML mode always resolves a path above");
        // A hub template handed to `run` directly would fail on `kind:` as an
        // unknown field; say what it is and how to run it instead.
        if let Some(msg) = crate::hub::misplaced_document(path, "run") {
            return Err(CliError::Config(msg));
        }
        PipelineConfig::from_path_async_with(path, profile.as_deref(), &inputs).await?
    };

    // Boxed so `run`'s (and `run_command`'s) future stays small; see
    // `commands::template::tests::command_futures_stay_small`.
    Box::pin(execute(cfg, args, resolved_config_path)).await
}

/// Execute an already-loaded config: install observability, build the auth
/// catalog, expand + select rows, run, and report.
///
/// Split out of [`run`] so a caller that obtains its config some other way runs
/// through the *identical* path — `faucet template run` materializes a
/// registered template and hands it straight here, rather than re-implementing
/// (and inevitably under-implementing) the lineage / notification / catalog /
/// SLA / progress wiring below.
pub(crate) async fn execute(
    cfg: PipelineConfig,
    args: RunArgs,
    resolved_config_path: Option<std::path::PathBuf>,
) -> CliResult<()> {
    if let Some(notice) = crate::budget::run_scope_notice(&cfg) {
        tracing::warn!("{notice}");
    }
    // A relative `usage.pricing_file` resolves against the config's directory.
    let config_dir = resolved_config_path
        .as_ref()
        .and_then(|p| p.parent().map(std::path::Path::to_path_buf));
    // Data-flow policy (#702): `--policy <file>` merges over the config's own
    // block before anything is planned, so the static gate below and the
    // runtime backstop the executor installs see one policy.
    #[cfg(feature = "policy")]
    let cfg = {
        let mut cfg = cfg;
        crate::policy::apply_to_config(&mut cfg, args.policy.as_deref())?;
        cfg
    };
    #[cfg(not(feature = "policy"))]
    if args.policy.is_some() {
        return Err(CliError::Config(
            "--policy requires a binary built with the `policy` feature \
             (e.g. `cargo install faucet-cli --features policy`)"
                .into(),
        ));
    }
    #[cfg(not(feature = "cli-tui"))]
    if args.tui {
        return Err(CliError::Config(
            "--tui requires a binary built with the `cli-tui` feature \
             (e.g. `cargo install faucet-cli --features cli-tui`)"
                .into(),
        ));
    }
    #[cfg(feature = "cli-tui")]
    let tui_active = crate::tui::is_tui_session(args.tui);
    #[cfg(not(feature = "cli-tui"))]
    #[cfg_attr(not(feature = "cli-progress"), allow(unused_variables))]
    let tui_active = false;

    // Exactly one observability install. A live view (the full-screen `--tui`
    // or the inline `--progress` line) owns the Prometheus recorder so it can
    // render the recorder's output; otherwise the standard install runs. The
    // TUI supersedes the inline line when both are eligible.
    #[cfg_attr(
        not(any(feature = "cli-tui", feature = "cli-progress")),
        allow(unused_mut)
    )]
    let mut live_view_owns_recorder = false;

    #[cfg(feature = "cli-tui")]
    let tui_handle = if tui_active {
        let h = crate::tui::setup_observability(&cfg)?;
        live_view_owns_recorder = true;
        Some(h)
    } else {
        if args.tui {
            tracing::info!("--tui: stdout is not a terminal; running without the TUI");
        }
        None
    };

    // Inline progress line (#385): only when the TUI isn't taking over, stdout
    // is a terminal, and the operator did not pass `--quiet`. On a non-TTY /
    // `--quiet` this is `None` and the run falls back to periodic log lines.
    #[cfg(feature = "cli-progress")]
    let progress_handle =
        if !tui_active && crate::progress::is_progress_session(args.quiet, args.tui) {
            let h = crate::livemetrics::setup_observability(&cfg)?;
            live_view_owns_recorder = true;
            Some(h)
        } else {
            None
        };

    if !live_view_owns_recorder {
        crate::obs::install(&cfg)?;
    }
    // Flush buffered OTLP telemetry on every exit path, early errors included.
    let _otel = crate::obs::flush_on_exit();

    let pipeline_name = cfg.name.clone().unwrap_or_else(|| {
        resolved_config_path
            .as_ref()
            .and_then(|p| p.file_stem())
            .and_then(|s| s.to_str())
            .unwrap_or("pipeline")
            .to_owned()
    });

    let auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())?;

    // Run-log shipping (#806): every line this process logs is spooled
    // locally first and shipped over OTLP; flushed (bounded) before exit.
    let mut run_logs = crate::logship::process::RunLogs::start(&cfg, &pipeline_name);
    let result: CliResult<()> = async {

    // Topology mode (#71/#72): an explicit `pipeline.nodes` graph replaces the
    // matrix entirely. Run it directly and report through the same summary
    // surfaces (`--output text|json|ndjson`), then return.
    if crate::topology::is_topology(&cfg) {
        if crate::select::SelectionRequest::from_flags(&args.selection)?.is_some() {
            return Err(CliError::Config(crate::select::TOPOLOGY_REFUSAL.into()));
        }
        if let Some(flag) = topology_refused_flag(&args) {
            return Err(CliError::Config(format!(
                "{flag} does not apply to a topology config (`pipeline.nodes`): the graph keeps \
                 its own `state:` store and runs every node concurrently — remove the flag"
            )));
        }
        #[cfg(feature = "policy")]
        if let Some(spec) = cfg.policy.as_ref() {
            let report = crate::policy::evaluate_topology(spec, &cfg)?;
            crate::policy::record_metrics(&pipeline_name, &report);
            if report.violated() {
                crate::commands::emit_block("error", &crate::policy::render_human(&report));
                return Err(report.error());
            }
        }
        let started_at = Utc::now();
        let stop = crate::signals::StopSignal::install();
        let summary = crate::topology::run_topology(
            &cfg,
            &auth,
            crate::topology::TopologyRunOptions {
                cancel: Some(stop.token()),
                dry_run: args.dry_run,
                limit: args.limit,
                clock: Some(resolve_run_clock(args.clock.as_deref())?),
                budget: crate::budget::effective_budget_with_kinds(
                    cfg.budget.as_ref(),
                    crate::budget::BudgetFlags {
                        max_records: args.max_records,
                        max_bytes: args.max_bytes,
                        max_duration_secs: args.max_duration_secs,
                        allowed_sinks: args.allowed_sinks.clone(),
                    }
                    .into_spec(),
                    &crate::budget::sink_template_kinds(&cfg),
                )
                .map_err(CliError::Config)?,
                run_id: None,
                force_lease: args.force,
            },
        )
        .await?;
        let finished_at = Utc::now();
        let log_export = run_logs.finish().await;
        let outcome = finish_topology_run(
            &pipeline_name,
            started_at,
            finished_at,
            &summary,
            args.output,
            log_export,
            stop.token().is_cancelled(),
        );
        return stop.finish(outcome);
    }

    #[cfg(feature = "lineage")]
    let lineage = crate::lineage_glue::build_emitter(cfg.lineage.as_ref())
        .map_err(|e| CliError::Config(format!("lineage: {e}")))?;
    let resilience = match &cfg.resilience {
        Some(spec) => Some(spec.to_policy()?),
        None => None,
    };
    #[cfg(feature = "notify")]
    let notifier = crate::notify::Notifier::from_specs(&cfg.notifications)?;
    #[cfg(feature = "catalog")]
    let catalog = match cfg.catalog.as_ref() {
        Some(spec) => Some(crate::catalog::connect_from_spec(spec).await?),
        None => None,
    };
    // Resolve discoverable partition bounds before planning (#479): `expand` is
    // synchronous and has no registry access, and it needs concrete bounds. A
    // config with no probes does no I/O here.
    // Discovery-driven matrix fan-out (#647) follows: a source with a discovery
    // block + `fan_out` generates the matrix before planning.
    let mut cfg = cfg;
    crate::partition::resolve_runtime_with(&mut cfg, &auth).await?;
    let nodes = expand(&cfg)?;
    // Capture the config-snapshot inputs (#374) before `nodes` / `catalog` are
    // moved into the executor; recorded after a fully-successful run below. The
    // snapshot represents the fully-resolved config (all rows) — runtime row
    // selection is a per-invocation concern, so it is captured pre-selection.
    #[cfg(feature = "catalog")]
    let snapshot_inputs = catalog
        .as_ref()
        .filter(|_| records_snapshot(&args))
        .map(|handle| (handle.clone(), nodes.clone(), pipeline_name.clone()));
    // Runtime matrix-row selection (#370/#371/#376/#377): status gate → tag
    // narrowing → parent policy → skip. A plain config (no `status`/`tags`, no
    // selection flags) returns every row unchanged.
    let selection =
        crate::select::RunSelection::from_args(&args.selection, cfg.selection.as_ref())?;
    let all_nodes = nodes.clone();
    let nodes = crate::select::select_nodes(
        nodes,
        &selection,
        !cfg.matrix.is_empty() || cfg.partition.is_some(),
    )?;
    crate::destination::check_overwrite_selection(&all_nodes, &nodes)?;
    crate::destination::check_overwrite_selection_resolved(&all_nodes, &nodes, &auth).await?;
    drop(all_nodes);
    // Data-flow policy static gate (#702): a labelled column heading for a
    // sink its rules forbid refuses the whole run before any connector is
    // built. Rows the runtime selection dropped are not judged.
    #[cfg(feature = "policy")]
    if let Some(spec) = cfg.policy.as_ref() {
        let report = crate::policy::evaluate_nodes(spec, &nodes, &Default::default())?;
        crate::policy::record_metrics(&pipeline_name, &report);
        if report.violated() {
            crate::commands::emit_block("error", &crate::policy::render_human(&report));
            return Err(report.error());
        }
    }
    // SIGTERM / Ctrl-C (and the TUI's `q`) cancel this token: in-flight
    // invocations stop at their next page boundary and flush (#146 H16).
    let stop = crate::signals::StopSignal::install();
    #[cfg(feature = "cli-tui")]
    let tui_cancel = tui_active.then(|| stop.token());
    let started_at = Utc::now();
    let run_fut = crate::runtime::run_local(
        nodes,
        ExecuteOptions {
            legacy_state_writes: false,
            force_lease: args.force,
            pipeline_name: pipeline_name.clone(),
            run_id: None,
            execution: cfg.execution.clone(),
            concurrency: args.concurrency,
            dry_run: args.dry_run,
            limit: args.limit,
            state_path_override: args.state_path.clone(),
            state_scope: Default::default(),
            shard: None,
            auth,
            clock: resolve_run_clock(args.clock.as_deref())?,
            cancel: Some(stop.token()),
            resilience,
            sla: cfg.sla.clone(),
            reconcile: cfg.reconcile.clone(),
            verify: cfg.verify.clone(),
            rollback: cfg.rollback.clone(),
            #[cfg(feature = "lineage")]
            lineage,
            #[cfg(feature = "lineage")]
            lineage_cfg: cfg.lineage.clone(),
            #[cfg(feature = "notify")]
            notifier,
            #[cfg(feature = "catalog")]
            catalog,
            usage: crate::usage::UsageOptions::from_spec(cfg.usage.as_ref(), config_dir.as_deref())
                .map_err(CliError::Config)?,
            budget: crate::budget::effective_budget_with_kinds(
                cfg.budget.as_ref(),
                crate::budget::BudgetFlags {
                    max_records: args.max_records,
                    max_bytes: args.max_bytes,
                    max_duration_secs: args.max_duration_secs,
                    allowed_sinks: args.allowed_sinks.clone(),
                }
                .into_spec(),
                &crate::budget::sink_template_kinds(&cfg),
            )
            .map_err(CliError::Config)?,
            budget_state: None,
            feed: Default::default(),
        },
    );
    #[cfg(feature = "cli-tui")]
    let summary = match (tui_handle, tui_cancel) {
        (Some(handle), Some(cancel)) => {
            let result = crate::tui::drive(run_fut, &pipeline_name, handle, cancel).await;
            if result
                .as_ref()
                .map(|s| s.failure_count() > 0)
                .unwrap_or(true)
            {
                // The failure context lived on the alternate screen — replay
                // the tail of the log ring to stderr now that it's gone.
                crate::tui::flush_logs_to_stderr(25);
            }
            result?
        }
        _ => {
            #[cfg(feature = "cli-progress")]
            let s = drive_progress_or_plain(run_fut, &pipeline_name, progress_handle).await?;
            #[cfg(not(feature = "cli-progress"))]
            let s = run_fut.await?;
            s
        }
    };
    #[cfg(not(feature = "cli-tui"))]
    let summary = {
        #[cfg(feature = "cli-progress")]
        let s = drive_progress_or_plain(run_fut, &pipeline_name, progress_handle).await?;
        #[cfg(not(feature = "cli-progress"))]
        let s = run_fut.await?;
        s
    };

    let finished_at = Utc::now();
    let total_written: usize = summary.invocations.iter().map(|i| i.records_written).sum();
    let success = summary
        .invocations
        .iter()
        .filter(|i| i.error.is_none())
        .count();
    let failed = summary.failure_count();

    // Record the resolved config snapshot for `faucet plan --diff` (best-effort;
    // #374 / #279) — only on a fully-successful run.
    #[cfg(feature = "catalog")]
    if let Some((handle, snap_nodes, name)) = snapshot_inputs {
        crate::catalog::snapshot::record_if_ok(
            Some(&handle),
            &name,
            crate::catalog::snapshot::on_error_str(&cfg.execution),
            &snap_nodes,
            failed == 0,
            chrono::Utc::now(),
        )
        .await;
    }

    tracing::info!(
        pipeline = %pipeline_name,
        invocations = summary.invocations.len(),
        succeeded = success,
        failed,
        records_written = total_written,
        "pipeline completed"
    );
    // Reliable process-level peak RSS (#631). For a one-shot `faucet run` this
    // process runs exactly this sync, so it is the sync's true memory high-water
    // mark (not the in-flight serialized proxy). Emitted as a metric always;
    // printed after the summary for text output.
    let peak_rss = crate::memstat::process_peak_rss_bytes();
    if let Some(bytes) = peak_rss {
        metrics::describe_gauge!(
            "faucet_process_peak_rss_bytes",
            "Peak resident set size of the faucet process (getrusage high-water mark, bytes). \
             Process-scoped: equals the run's peak only for one-shot `faucet run`."
        );
        metrics::gauge!("faucet_process_peak_rss_bytes").set(bytes as f64);
    }
    let log_export = run_logs.finish().await;
    // End-of-run summary. `text` is the human line (default); `json` / `ndjson`
    // emit a machine-readable summary and keep stdout otherwise clean so
    // `faucet run` is scriptable in CI / cron / Slack (#390). Logs are on stderr.
    match args.output {
        // Human status → stderr, so stdout belongs exclusively to the sink /
        // the machine-readable json|ndjson contract (#424). Piping a
        // stdout-sink run stays clean.
        // Under `--log-format json` every stderr line must be one JSON object,
        // or a strict consumer chokes on the human status block. The same
        // numbers already left as the structured `pipeline completed` event
        // above, so nothing is lost — and text mode is untouched (#634).
        RunOutput::Text if crate::cli::log_format() == crate::cli::LogFormat::Json => {
            for i in &summary.invocations {
                tracing::info!(
                    pipeline = %pipeline_name,
                    row = %i.row_id,
                    records_written = i.records_written,
                    duration_ms = i.metrics.as_ref().map(|m| m.duration_ms).unwrap_or(0),
                    failed = i.error.is_some() && !is_skipped(i),
                    skipped = is_skipped(i),
                    "row completed"
                );
            }
            if let Some(v) = &log_export {
                tracing::info!(
                    pipeline = %pipeline_name,
                    status = v.status.as_str(),
                    pending_lines = v.pending_lines,
                    dropped_lines = v.dropped_lines,
                    "log export"
                );
            }
        }
        RunOutput::Text => {
            // text-mode only: the JSON-log arm above carries these as events.
            eprintln!(
                "{}: {} invocation{}, {} ok, {} failed, wrote {} record{}",
                pipeline_name,
                summary.invocations.len(),
                if summary.invocations.len() == 1 {
                    ""
                } else {
                    "s"
                },
                success,
                failed,
                total_written,
                if total_written == 1 { "" } else { "s" }
            );
            if let Some(v) = &log_export {
                eprintln!("  {}", v.summary_line());
            }
            // Cost & usage (#704): one line per invocation, estimates
            // labelled as such.
            for i in &summary.invocations {
                if let Some(u) = &i.usage {
                    eprintln!("  {:<30} {}", i.row_id, crate::usage::summary_line(u));
                }
            }
            // Row accounting (#879): where every offered row went.
            for i in &summary.invocations {
                if let Some(r) = i.metrics.as_ref().and_then(|m| m.rows.as_ref()) {
                    eprintln!("  {:<30} {}", i.row_id, r.summary_line());
                }
                if let Some(line) = committed_before_failure(i) {
                    eprintln!("  {:<30} {line}", i.row_id);
                }
            }
            // Undoable runs (#706): print each invocation's run id so the
            // operator can `faucet rollback --run <id>` without digging it
            // out of the destination's `_faucet_run_id` column.
            if cfg.rollback.as_ref().is_some_and(|r| r.enabled) {
                eprintln!("  run ids (undo with `faucet rollback --run <id>`):");
                for i in summary.invocations.iter().filter(|i| i.error.is_none()) {
                    if let Some(id) = &i.run_id {
                        eprintln!("    {:<30} {id}", i.row_id);
                    }
                }
            }
            // Per-row timing breakdown (slowest first) — the wall-clock each
            // matrix row's work took. Only for multi-row runs, where the
            // scheduling tail matters; a single invocation adds no signal.
            if summary.invocations.len() > 1 {
                let mut rows: Vec<(u64, &str, usize)> = summary
                    .invocations
                    .iter()
                    .map(|i| {
                        (
                            i.metrics.as_ref().map(|m| m.duration_ms).unwrap_or(0),
                            i.row_id.as_str(),
                            i.records_written,
                        )
                    })
                    .collect();
                rows.sort_by_key(|r| std::cmp::Reverse(r.0));
                eprintln!("  per-row timing (slowest first):");
                for (ms, row, recs) in rows {
                    eprintln!(
                        "    {:<30} {:>8.1}s  {:>12} record{}",
                        row,
                        ms as f64 / 1000.0,
                        recs,
                        if recs == 1 { "" } else { "s" }
                    );
                }
            }
        }
        RunOutput::Json => {
            let mut doc = summary_document_with(
                &pipeline_name,
                started_at,
                finished_at,
                &summary,
                stop.token().is_cancelled(),
            );
            doc.log_export = log_export.clone();
            let rendered = serde_json::to_string_pretty(&doc).unwrap_or_else(|_| "{}".to_string());
            // Belt-and-suspenders: scrub any resolved secret that reached an
            // error string before it hits stdout (#390 secret-redaction AC).
            print_line(&crate::secrets::registry::redact(&rendered));
        }
        RunOutput::Ndjson => {
            for row in summary_rows(&summary) {
                let line = serde_json::to_string(&row).unwrap_or_else(|_| "{}".to_string());
                print_line(&crate::secrets::registry::redact(&line));
            }
        }
    }

    if matches!(args.output, RunOutput::Text)
        && crate::cli::log_format() == crate::cli::LogFormat::Text
        && let Some(bytes) = peak_rss
    {
        // text-mode only
        eprintln!(
            "  peak process RSS {} (whole process; exact for a one-shot run)",
            crate::memstat::fmt_mb(bytes)
        );
    }

    // Under JSON the same number travels as a field rather than a prose line,
    // so nothing is lost and every stderr line stays one object (#634).
    if crate::cli::log_format() == crate::cli::LogFormat::Json
        && let Some(bytes) = peak_rss
    {
        tracing::info!(
            pipeline = %pipeline_name,
            peak_rss_bytes = bytes,
            "process peak rss"
        );
    }

    // Flush any buffered OTLP telemetry before the summary is returned (no-op
    // without the `otel` feature); early error returns flush through `_otel`.
    faucet_core::shutdown_otel();

    let outcome = if summary.is_quiet_stop() {
        // Every failure was a closed consumer (`faucet run ... | head`): the
        // page in flight was not checkpointed, and that is the whole story.
        tracing::info!(pipeline = %pipeline_name, "stopped: the output consumer closed");
        Ok(())
    } else if summary.had_failures() {
        Err(CliError::PipelineHadFailures { count: failed })
    } else {
        Ok(())
    };
    stop.finish(outcome)
    }
    .await;
    // A run that stopped early still flushes and ships its final lines,
    // the ones that say why it stopped.
    if result.is_err() {
        run_logs.finish().await;
    }
    result
}

/// Print one line to stdout without panicking when the reader has gone away.
/// `println!` panics on `BrokenPipe`; a closed pipe is the ordinary end of
/// `faucet run --output json | head`, so the failure is ignored (#1168 R251).
fn print_line(line: &str) {
    use std::io::Write as _;
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
}

/// Whether this run may stand as the config's last successful run for
/// `plan --diff` / impact analysis: a dry run or a `--limit` sample never
/// does (#789 CLI-130).
#[cfg(feature = "catalog")]
fn records_snapshot(args: &RunArgs) -> bool {
    !args.dry_run && args.limit.is_none()
}

/// A `run` flag that matrix mode honours and a topology run cannot, so it is
/// refused instead of silently ignored (#789 CLI-64).
fn topology_refused_flag(args: &RunArgs) -> Option<&'static str> {
    if args.state_path.is_some() {
        Some("--state-path")
    } else if args.concurrency.is_some() {
        Some("--concurrency")
    } else {
        None
    }
}

/// One matrix row's line in a `--output json`/`ndjson` summary (#390). Every
/// field is a counter the pipeline already maintains; `rows_in` is `null` when
/// input sampling was not active (no `lineage:` / `catalog:` block).
#[derive(Debug, Serialize)]
pub(crate) struct RunRowSummary {
    pub row_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_key: Option<String>,
    /// The invocation's run id — what `faucet rollback --run` undoes (#706).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub source: String,
    pub sink: String,
    pub status: &'static str,
    pub rows_in: Option<u64>,
    pub rows_out: u64,
    pub duration_ms: u64,
    pub dlq_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bookmark: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Cost & usage of the invocation (#704), estimates labelled as such.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<crate::usage::UsageRecord>,
    /// How the sink writes ended (#737).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batches: Option<faucet_core::BatchOutcomes>,
    /// The source's lag at the end of the run (#733).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_lag: Option<faucet_core::SourceLag>,
    /// Where every row went (#879).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<faucet_core::RowAccountsSnapshot>,
}

/// Aggregate counters across every row.
#[derive(Debug, Serialize)]
pub(crate) struct RunTotals {
    pub rows: usize,
    pub rows_out: u64,
    pub dlq_count: u64,
    pub ok: usize,
    pub failed: usize,
    /// Rows that never ran because a parent or `depends_on` row failed.
    pub skipped: usize,
}

/// The full `--output json` document.
#[derive(Debug, Serialize)]
pub(crate) struct RunSummaryDocument {
    pub pipeline: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub status: &'static str,
    pub totals: RunTotals,
    pub rows: Vec<RunRowSummary>,
    /// Whether the run's logs reached the log service (#806); absent when log
    /// shipping is off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_export: Option<crate::logship::LogExportView>,
}

/// For a failed invocation whose completed checkpoints made rows durable:
/// how many, at least, the destination holds.
pub(crate) fn committed_before_failure(i: &crate::executor::InvocationOutcome) -> Option<String> {
    let confirmed = i.metrics.as_ref()?.rows.as_ref()?.confirmed;
    (i.error.is_some() && confirmed > 0).then(|| {
        format!(
            "at least {confirmed} row{} {} committed before the failure",
            if confirmed == 1 { "" } else { "s" },
            if confirmed == 1 { "was" } else { "were" }
        )
    })
}

/// Whether an invocation never ran because a parent or `depends_on` row failed.
fn is_skipped(o: &crate::executor::InvocationOutcome) -> bool {
    o.error_kind == Some(crate::executor::InvocationErrorKind::Skipped)
}

/// Project one invocation outcome into its summary row.
pub(crate) fn summary_rows(summary: &RunSummary) -> Vec<RunRowSummary> {
    summary
        .invocations
        .iter()
        .map(|o| {
            let m = o.metrics.clone().unwrap_or_default();
            RunRowSummary {
                row_id: o.row_id.clone(),
                parent_key: o.parent_record_key.clone(),
                run_id: o.run_id.clone(),
                source: m.source_kind,
                sink: m.sink_kind,
                status: if is_skipped(o) {
                    "skipped"
                } else if o.error.is_some() {
                    "failed"
                } else {
                    "ok"
                },
                rows_in: m.records_read,
                rows_out: o.records_written as u64,
                duration_ms: m.duration_ms,
                dlq_count: m.dlq_count,
                bookmark: m.bookmark,
                error: o.error.clone(),
                usage: o.usage.clone(),
                batches: m.batches,
                source_lag: m.source_lag,
                rows: m.rows,
            }
        })
        .collect()
}

/// Build the top-level `--output json` document from a run summary.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn summary_document(
    pipeline: &str,
    started_at: DateTime<Utc>,
    finished_at: DateTime<Utc>,
    summary: &RunSummary,
) -> RunSummaryDocument {
    summary_document_with(pipeline, started_at, finished_at, summary, false)
}

/// [`summary_document`] for a run that may have been cancelled: `cancelled`
/// wins over `failed` and `ok`, so the document says what the exit code (130)
/// says (R202). Row-level statuses are untouched.
pub(crate) fn summary_document_with(
    pipeline: &str,
    started_at: DateTime<Utc>,
    finished_at: DateTime<Utc>,
    summary: &RunSummary,
    cancelled: bool,
) -> RunSummaryDocument {
    let rows = summary_rows(summary);
    let failed = rows.iter().filter(|r| r.status == "failed").count();
    let skipped = rows.iter().filter(|r| r.status == "skipped").count();
    let totals = RunTotals {
        rows: rows.len(),
        rows_out: rows.iter().map(|r| r.rows_out).sum(),
        dlq_count: rows.iter().map(|r| r.dlq_count).sum(),
        ok: rows.len() - failed - skipped,
        failed,
        skipped,
    };
    RunSummaryDocument {
        pipeline: pipeline.to_string(),
        started_at,
        finished_at,
        status: if cancelled {
            "cancelled"
        } else if failed > 0 {
            "failed"
        } else {
            "ok"
        },
        totals,
        rows,
        log_export: None,
    }
}

/// Report a topology-mode run through the same `--output` surfaces as a matrix
/// run, then map any node failures to the process exit code (#71/#72).
fn finish_topology_run(
    pipeline_name: &str,
    started_at: DateTime<Utc>,
    finished_at: DateTime<Utc>,
    summary: &RunSummary,
    output: RunOutput,
    log_export: Option<crate::logship::LogExportView>,
    cancelled: bool,
) -> CliResult<()> {
    let total_written: usize = summary.invocations.iter().map(|i| i.records_written).sum();
    let failed = summary.failure_count();
    let success = summary.invocations.len() - failed;

    tracing::info!(
        pipeline = %pipeline_name,
        nodes = summary.invocations.len(),
        succeeded = success,
        failed,
        records_written = total_written,
        "topology completed"
    );

    match output {
        // Under JSON the `topology completed` event above already carries these
        // numbers as fields; emitting the prose line too would break a strict
        // stderr consumer (#634).
        RunOutput::Text if crate::cli::log_format() == crate::cli::LogFormat::Json => {}
        // Human status → stderr; stdout stays clean for the sink / json|ndjson (#424).
        // text-mode only (the JSON arm above is empty).
        RunOutput::Text => eprintln!(
            "{}: {} sink node{}, {} ok, {} failed, wrote {} record{}",
            pipeline_name,
            summary.invocations.len(),
            if summary.invocations.len() == 1 {
                ""
            } else {
                "s"
            },
            success,
            failed,
            total_written,
            if total_written == 1 { "" } else { "s" }
        ),
        RunOutput::Json => {
            let mut doc =
                summary_document_with(pipeline_name, started_at, finished_at, summary, cancelled);
            doc.log_export = log_export.clone();
            let rendered = serde_json::to_string_pretty(&doc).unwrap_or_else(|_| "{}".to_string());
            print_line(&crate::secrets::registry::redact(&rendered));
        }
        RunOutput::Ndjson => {
            for row in summary_rows(summary) {
                let line = serde_json::to_string(&row).unwrap_or_else(|_| "{}".to_string());
                print_line(&crate::secrets::registry::redact(&line));
            }
        }
    }

    if matches!(output, RunOutput::Text)
        && crate::cli::log_format() == crate::cli::LogFormat::Text
        && let Some(v) = &log_export
    {
        // text-mode only
        eprintln!("  {}", v.summary_line());
    }

    faucet_core::shutdown_otel();

    if summary.is_quiet_stop() {
        tracing::info!(pipeline = %pipeline_name, "stopped: the output consumer closed");
        return Ok(());
    }
    if summary.had_failures() {
        return Err(CliError::TopologyHadFailures { count: failed });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "catalog")]
    #[test]
    fn only_a_full_real_run_records_the_config_snapshot() {
        assert!(records_snapshot(&RunArgs::default()));
        assert!(!records_snapshot(&RunArgs {
            dry_run: true,
            ..Default::default()
        }));
        assert!(!records_snapshot(&RunArgs {
            limit: Some(5),
            ..Default::default()
        }));
    }

    /// `--state-path` / `--concurrency` are refused for a topology config
    /// rather than silently ignored (#789 CLI-64).
    #[tokio::test]
    async fn topology_refuses_state_path_and_concurrency() {
        let cfg = crate::config::PipelineConfig::from_text(
            "version: 1\nname: p\npipeline:\n  sources:\n    a: { type: csv, config: { path: /nonexistent/a.csv } }\n  sinks:\n    o: { type: jsonl, config: { path: /nonexistent/o.jsonl } }\n  nodes:\n    s: { kind: source, ref: a }\n    w: { kind: sink, ref: o }\n  edges:\n    - { from: s, to: w }\n",
            std::path::Path::new("p.yaml"),
        )
        .unwrap();
        for (args, flag) in [
            (
                RunArgs {
                    state_path: Some("/tmp/scratch".into()),
                    ..Default::default()
                },
                "--state-path",
            ),
            (
                RunArgs {
                    concurrency: Some(2),
                    ..Default::default()
                },
                "--concurrency",
            ),
        ] {
            let err = Box::pin(execute(cfg.clone(), args, None))
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains(flag), "{err}");
        }
        assert_eq!(topology_refused_flag(&RunArgs::default()), None);
    }

    /// A cancelled run reports `Cancelled` (exit 130) whatever its rows did
    /// (#789 CLI-169). The signal path itself is tested in `tests/signals.rs`.
    #[test]
    fn a_cancelled_run_reports_cancelled() {
        use crate::signals::cancelled_outcome;
        assert!(cancelled_outcome(false, Ok(())).is_ok());
        assert!(matches!(
            cancelled_outcome(true, Err(CliError::PipelineHadFailures { count: 1 })),
            Err(CliError::Cancelled)
        ));
    }

    /// A `faucet run` invocation's future is awaited on the caller's stack —
    /// a 2 MiB test thread in CI. Keep it well under that whatever passes are
    /// compiled in (#725: an inlined post-run pass overflowed it).
    #[test]
    fn execute_future_size_is_bounded() {
        let cfg = crate::config::PipelineConfig::from_text(
            "version: 1\nname: p\npipeline:\n  source: {type: csv, config: {path: in.csv}}\n  sink: {type: jsonl, config: {path: out.jsonl}}\n",
            std::path::Path::new("p.yaml"),
        )
        .unwrap();
        let fut = execute(cfg.clone(), RunArgs::default(), None);
        let size = std::mem::size_of_val(&fut);
        drop(fut);
        eprintln!("commands::run::execute future: {size} bytes");
        let nodes = crate::expand::expand(&cfg).unwrap();
        let opts = crate::executor::ExecuteOptions {
            legacy_state_writes: false,
            force_lease: false,
            pipeline_name: "p".into(),
            run_id: None,
            execution: None,
            concurrency: None,
            dry_run: true,
            limit: None,
            state_path_override: None,
            state_scope: Default::default(),
            shard: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
            cancel: None,
            resilience: None,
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
            usage: Default::default(),
            budget: None,
            budget_state: None,
            feed: Default::default(),
        };
        let fut = crate::executor::run_expanded(nodes, opts);
        let exp = std::mem::size_of_val(&fut);
        drop(fut);
        eprintln!("run_expanded future: {exp} bytes");
        assert!(size < 1_000_000, "execute future is {size} bytes");
        assert!(exp < 1_000_000, "run_expanded future is {exp} bytes");
    }
    use crate::executor::{InvocationMetrics, InvocationOutcome};

    fn outcome(id: &str, written: usize, err: Option<&str>) -> InvocationOutcome {
        InvocationOutcome {
            row_id: id.into(),
            parent_record_key: None,
            run_id: None,
            records_written: written,
            error: err.map(|s| s.to_string()),
            error_kind: None,
            metrics: Some(InvocationMetrics {
                source_kind: "rest".into(),
                sink_kind: "jsonl".into(),
                duration_ms: 12,
                records_read: Some(written as u64),
                dlq_count: 0,
                bookmark: None,
                batches: None,
                source_lag: None,
                rows: None,
            }),
            usage: None,
            policy_denial: None,
            dataset: None,
        }
    }

    #[test]
    fn a_failed_row_names_the_rows_its_checkpoints_committed() {
        let with_rows = |err: Option<&str>, confirmed: u64| {
            let mut o = outcome("a", 0, err);
            let mut rows = faucet_core::RowAccountsSnapshot::default();
            rows.confirmed = confirmed;
            o.metrics.as_mut().unwrap().rows = Some(rows);
            o
        };
        assert_eq!(
            committed_before_failure(&with_rows(Some("boom"), 3)).as_deref(),
            Some("at least 3 rows were committed before the failure")
        );
        assert_eq!(
            committed_before_failure(&with_rows(Some("boom"), 1)).as_deref(),
            Some("at least 1 row was committed before the failure")
        );
        assert!(committed_before_failure(&with_rows(Some("boom"), 0)).is_none());
        assert!(committed_before_failure(&with_rows(None, 3)).is_none());
        assert!(committed_before_failure(&outcome("b", 0, Some("boom"))).is_none());
    }

    #[test]
    fn summary_document_aggregates_rows_and_status() {
        let summary = RunSummary {
            invocations: vec![outcome("a", 3, None), outcome("b", 0, Some("boom"))],
        };
        let now = Utc::now();
        let doc = summary_document("demo", now, now, &summary);
        assert_eq!(doc.status, "failed");
        assert_eq!(doc.totals.rows, 2);
        assert_eq!(doc.totals.rows_out, 3);
        assert_eq!(doc.totals.ok, 1);
        assert_eq!(doc.totals.failed, 1);
        assert_eq!(doc.rows[0].source, "rest");
        assert_eq!(doc.rows[0].rows_in, Some(3));
        assert_eq!(doc.rows[1].status, "failed");
        assert_eq!(doc.rows[1].error.as_deref(), Some("boom"));
        assert_eq!(doc.totals.skipped, 0);
        // Serializes cleanly.
        let json = serde_json::to_string(&doc).unwrap();
        assert!(json.contains("\"pipeline\":\"demo\""), "{json}");
    }

    /// A cancelled run's JSON document says `cancelled`, whatever its rows did,
    /// matching exit 130 (R202).
    #[test]
    fn a_cancelled_run_reports_cancelled_status() {
        let summary = RunSummary {
            invocations: vec![outcome("a", 3, None), outcome("b", 0, Some("boom"))],
        };
        let now = Utc::now();
        let doc = summary_document_with("demo", now, now, &summary, true);
        assert_eq!(doc.status, "cancelled");
        // Row-level statuses are untouched.
        assert_eq!(doc.rows[0].status, "ok");
        assert_eq!(doc.rows[1].status, "failed");
        let ok = RunSummary {
            invocations: vec![outcome("a", 3, None)],
        };
        assert_eq!(
            summary_document_with("demo", now, now, &ok, true).status,
            "cancelled"
        );
        assert_eq!(
            summary_document_with("demo", now, now, &ok, false).status,
            "ok"
        );
    }

    /// Every direct stderr print in this file's non-test code sits in a block
    /// marked `// text-mode only`, so `--log-format json` never gets a plain
    /// text line (R203). Diagnostics go through `commands::emit_diagnostic`.
    #[test]
    fn every_eprintln_is_in_a_text_mode_block() {
        let source = include_str!("run.rs");
        let code = source
            .split("#[cfg(test)]\nmod tests")
            .next()
            .expect("non-test section");
        let lines: Vec<&str> = code.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            let t = line.trim_start();
            if t.starts_with("//") || !(t.contains("eprintln!(") || t.contains("eprint!(")) {
                continue;
            }
            let from = i.saturating_sub(100);
            // The nearest marker above the print, with no other match arm
            // between them: a marker in an earlier arm must not excuse a print
            // in a JSON arm further down.
            let marker = (from..=i)
                .rev()
                .find(|&j| lines[j].contains("// text-mode only"));
            assert!(
                marker.is_some_and(|m| lines[m..=i].iter().all(|l| {
                    !(l.contains("RunOutput::Json =>") || l.trim_end().ends_with("Json => {}"))
                })),
                "line {}: `{}` is not in a `// text-mode only` block",
                i + 1,
                t
            );
        }
    }

    /// #862 L-037: a row skipped under a failed parent is reported as
    /// skipped, not as a second failure.
    #[test]
    fn skipped_rows_are_reported_as_skipped() {
        let mut child = outcome("c", 0, Some("skipped: parent row 'a' failed"));
        child.error_kind = Some(crate::executor::InvocationErrorKind::Skipped);
        let summary = RunSummary {
            invocations: vec![outcome("a", 0, Some("boom")), child],
        };
        let now = Utc::now();
        let doc = summary_document("demo", now, now, &summary);
        assert_eq!(doc.status, "failed");
        assert_eq!(doc.rows[1].status, "skipped");
        assert_eq!(
            (doc.totals.ok, doc.totals.failed, doc.totals.skipped),
            (0, 1, 1)
        );
        #[cfg(feature = "serve")]
        {
            use crate::serve::history::InvocationRecord;
            assert!(InvocationRecord::from(&summary.invocations[1]).skipped);
            assert!(!InvocationRecord::from(&summary.invocations[0]).skipped);
        }
    }

    #[test]
    fn all_ok_run_reports_ok_status() {
        let summary = RunSummary {
            invocations: vec![outcome("only", 5, None)],
        };
        let now = Utc::now();
        let doc = summary_document("p", now, now, &summary);
        assert_eq!(doc.status, "ok");
        assert_eq!(doc.totals.failed, 0);
    }

    #[cfg(feature = "cli-progress")]
    #[tokio::test]
    async fn drive_progress_or_plain_without_handle_just_awaits() {
        // No recorder handle (non-TTY / --quiet) → the future is awaited plainly.
        let out = super::drive_progress_or_plain(async { 7_usize }, "p", None).await;
        assert_eq!(out, 7);
    }

    /// A run that fails before its summary still flushes OTLP telemetry.
    #[tokio::test(flavor = "current_thread")]
    async fn an_early_failure_still_flushes_telemetry() {
        let cfg = crate::config::PipelineConfig::from_text(
            "version: 1\nname: t\npipeline:\n  sources: { src: { type: csv, config: { path: in.csv } } }\n  sinks: { out: { type: jsonl, config: { path: out.jsonl } } }\n  nodes:\n    s: { kind: source, ref: src }\n    w: { kind: sink, ref: out }\n  edges:\n    - { from: s, to: w }\n",
            std::path::Path::new("t.yaml"),
        )
        .unwrap();
        let mut args = RunArgs::default();
        args.selection.only = vec!["a".into()];
        let before = crate::obs::FLUSHES.with(|n| n.get());
        let err = execute(cfg, args, None).await.unwrap_err();
        assert!(err.to_string().contains("topology"), "{err}");
        assert_eq!(crate::obs::FLUSHES.with(|n| n.get()), before + 1);
    }

    #[test]
    fn run_clock_parses_rfc3339_date_and_defaults() {
        // RFC3339
        let c = resolve_run_clock(Some("2026-01-31T12:00:00Z")).unwrap();
        assert_eq!(c.format("%Y-%m-%d %H:%M").to_string(), "2026-01-31 12:00");
        // date-only → midnight UTC
        let c = resolve_run_clock(Some("2026-01-31")).unwrap();
        assert_eq!(c.format("%Y-%m-%d %H:%M").to_string(), "2026-01-31 00:00");
        // default = now (just assert it's Ok / recent year)
        let c = resolve_run_clock(None).unwrap();
        assert!(c.format("%Y").to_string().parse::<i32>().unwrap() >= 2025);
        // bad input errors
        assert!(resolve_run_clock(Some("not-a-date")).is_err());
    }
}
