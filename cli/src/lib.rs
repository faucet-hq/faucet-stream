#![cfg_attr(docsrs, feature(doc_cfg))]

//! # faucet-cli
//!
//! A config-driven runner for [`faucet-stream`](https://docs.rs/faucet-stream)
//! pipelines.  Define a source, optional transforms, a sink, and (optionally)
//! a state store in a YAML or JSON file, then run it with the `faucet` binary —
//! no Rust code required.
//!
//! The library half of this crate exposes the same building blocks the binary
//! uses (config parsing, env interpolation, the connector registry) so that
//! integrations and tests can reuse them.

pub mod auth_catalog;
pub mod backfill;
pub mod budget;
#[cfg(feature = "catalog")]
pub mod catalog;
pub mod chunking;
pub mod cli;
pub mod commands;
pub mod compose;
pub mod config;
pub mod conformance;
pub mod connector_export;
pub mod dataset_uri;
pub mod destination;
pub mod discovery_matrix;
pub mod dlq_replay;
pub mod dynamic_fanout;
pub mod env_config;
pub mod env_loader;
pub mod error;
pub mod exec_metrics;
pub mod executor;
pub mod expand;
pub mod governance;
pub mod hub;
#[cfg(feature = "catalog")]
pub mod impact;
pub mod init_template;
pub mod interpolate;
mod json_document;
#[cfg(feature = "lineage")]
pub mod lineage_glue;
/// Shared live-view metrics plumbing (recorder install + Prometheus-text
/// sampler), compiled when either live-view feature is on.
#[cfg(any(feature = "cli-tui", feature = "cli-progress"))]
pub mod livemetrics;
#[cfg(feature = "serve")]
pub mod local_outputs;
pub mod logship;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod memstat;
pub mod merge;
#[cfg(feature = "notify")]
pub mod notify;
pub mod obs;
pub mod params;
pub mod partition;
pub mod pipeline_state;
pub mod pipeline_test;
#[cfg(feature = "policy")]
pub mod policy;
pub mod preview_sample;
pub mod profiling;
#[cfg(feature = "cli-progress")]
pub mod progress;
pub mod reconcile;
pub mod registry;
pub mod registry_index;
pub mod replication;
pub mod requires;
pub mod resources;
pub mod rollback;
pub mod run_deps;
pub mod runtime;
pub mod scaffold;
#[cfg(feature = "schedule")]
pub mod schedule;
pub mod schema_compose;
pub mod secrets;
pub mod select;
#[cfg(feature = "serve")]
pub mod serve;
pub mod signals;
pub mod sla;
pub mod sql_bind;
pub mod state;
pub mod status;
pub(crate) mod sub_run;
pub mod template_tests;
#[cfg(feature = "templates")]
pub mod templates;
pub mod tenant_tokens;
pub mod term;
pub mod topology;
pub mod transforms;
#[cfg(feature = "cli-tui")]
pub mod tui;
pub mod usage;
pub mod verify;
pub mod vocabulary;
pub mod yaml;

pub use error::{CliError, CliResult};

use crate::cli::{Cli, Command};
use crate::registry::PluginRegistry;

/// Make `faucet_build_info{version}` report this binary's version, not
/// `faucet-core`'s — they differ whenever only the CLI was released (#832).
/// Called before every observability install; the first call wins.
pub fn set_build_version() {
    faucet_core::set_build_version(env!("CARGO_PKG_VERSION"));
}

/// Stack size of the runtime's worker threads. A pipeline run nests many
/// connector and governance futures; tokio's 2 MiB default leaves little
/// headroom in debug builds with every connector compiled in.
pub const RUNTIME_THREAD_STACK: usize = 8 << 20;

/// Entry point for a custom `faucet` binary that bundles third-party
/// connectors.
///
/// A custom-CLI author writes a tiny `main.rs` that builds a [`PluginRegistry`]
/// with their connectors registered on top of the built-ins and hands it here:
///
/// ```no_run
/// use faucet_cli::registry::PluginRegistry;
/// fn main() -> std::process::ExitCode {
///     faucet_cli::run_main(PluginRegistry::with_builtins())
/// }
/// ```
///
/// This installs `registry` as the process-global connector registry (so every
/// command — `run`, `validate`, `schema`, `list`, `preview`, `serve`, … — sees
/// the custom connectors), parses argv, installs the tracing subscriber, and
/// dispatches. The return value is the process exit code (the failed-probe /
/// failed-case / failed-unit count for `doctor` / `test` / `backfill`, `1` for
/// any other error, `0` on success). The stock `faucet` binary calls this with
/// `PluginRegistry::with_builtins()`.
pub fn run_main(registry: PluginRegistry) -> std::process::ExitCode {
    use clap::Parser;
    use std::process::ExitCode;

    set_build_version();
    faucet_core::ensure_crypto_provider();

    if let Err(err) = registry.install() {
        commands::report(&CliError::from(err));
        return ExitCode::from(1);
    }

    // Hand `faucet-core` the secret scrubber before anything can produce output.
    // Core builds two things that leave the process and that it cannot redact on
    // its own: the DLQ envelope's `error.message`, and error text a caller
    // forwards on. Installed here, at the single entry point, so every subcommand
    // and runtime gets it (#456 H5).
    faucet_core::redact::install(Box::new(|s: &str| {
        secrets::registry::redact(s).into_owned()
    }));
    // And the registry the secrets it finds while building connectors (#995).
    registry::install_secret_registrar();

    // Dynamic shell completion (#383): when the shell invokes us with the
    // `COMPLETE` env var set, compute and print candidates, then exit — before
    // any normal parsing/tracing/runtime setup. A no-op otherwise. The registry
    // is installed above so connector-kind candidates reflect the live binary.
    clap_complete::env::CompleteEnv::with_factory(<Cli as clap::CommandFactory>::command)
        .complete();

    let cli = Cli::parse();
    #[cfg(feature = "serve")]
    let is_serve = matches!(cli.command, Command::Serve(_));
    #[cfg(not(feature = "serve"))]
    let is_serve = false;
    // A `--tui` run on a real terminal routes logs into the TUI's in-memory
    // ring (the stdout subscriber would corrupt the alternate screen).
    #[cfg(feature = "cli-tui")]
    let is_tui = matches!(&cli.command, Command::Run(a) if tui::is_tui_session(a.tui));
    #[cfg(not(feature = "cli-tui"))]
    let is_tui = false;
    // `faucet mcp` (stdio) writes JSON-RPC on stdout, so its logs must go to
    // stderr — never the default subscriber.
    #[cfg(feature = "mcp")]
    let is_mcp = matches!(cli.command, Command::Mcp(_));
    #[cfg(not(feature = "mcp"))]
    let is_mcp = false;
    // `serve` installs its own (redacting, run-scoped) subscriber; every other
    // command uses the plain redacting fmt subscriber.
    if !is_serve && !is_tui && !is_mcp {
        crate::cli::set_log_format(cli.log_format);
        install_tracing(&cli.log_level, cli.log_format);
    }
    #[cfg(feature = "cli-tui")]
    if is_tui {
        crate::cli::set_log_format(cli.log_format);
        tui::install_tui_tracing_with(&cli.log_level, cli.log_format);
    }
    #[cfg(feature = "mcp")]
    if is_mcp {
        crate::cli::set_log_format(cli.log_format);
        mcp::install_stderr_tracing(&cli.log_level, cli.log_format);
    }
    // `serve` warns once its own subscriber is in place.
    if !is_serve {
        registry::warn_undescribed_plugins();
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(RUNTIME_THREAD_STACK)
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: failed to start async runtime: {e}");
            return ExitCode::from(1);
        }
    };

    runtime.block_on(async move {
        match run_command(cli).await {
            Ok(()) => ExitCode::SUCCESS,
            // `doctor` / `test` / `backfill` already printed their report; the
            // exit code is the failed count (clamped to 255).
            Err(CliError::DoctorFailed { failed }) => ExitCode::from(failed.min(255) as u8),
            Err(CliError::TestsFailed { failed }) => ExitCode::from(failed.min(255) as u8),
            Err(CliError::BackfillFailed { failed }) => ExitCode::from(failed.min(255) as u8),
            Err(CliError::SchemaQualityFailed { findings }) => {
                ExitCode::from(findings.clamp(1, 255) as u8)
            }
            // `verify` printed its report; the exit code is the differing-key
            // count. A blocked `rollback` exits with the conflict count.
            Err(CliError::PolicyViolations { violations }) => {
                ExitCode::from(violations.clamp(1, 255) as u8)
            }
            Err(CliError::LogsUndelivered { runs }) => ExitCode::from(runs.clamp(1, 255) as u8),
            Err(CliError::VerifyFailed { differences }) => {
                ExitCode::from(differences.clamp(1, 255) as u8)
            }
            Err(CliError::RollbackBlocked { conflicts }) => {
                ExitCode::from(conflicts.clamp(1, 255) as u8)
            }
            // `status` printed its screen; 1 = degraded / unknown, 2 = failed.
            Err(CliError::StatusUnhealthy { code, .. }) => ExitCode::from(code),
            Err(CliError::Cancelled) => {
                commands::emit_diagnostic(
                    "info",
                    "cancelled — rows stopped at a page boundary and flushed",
                    &[],
                );
                ExitCode::from(130)
            }
            Err(err) => {
                commands::report(&err);
                ExitCode::from(1)
            }
        }
    })
}

/// Dispatch a parsed [`Cli`] to the matching command. Public so custom hosts and
/// integration tests can drive the exact same code path as [`run_main`] with a
/// programmatically-built `Cli` (and a registry installed via
/// [`PluginRegistry::install`]).
///
/// Notifications are delivered in the background; this waits for the pending
/// ones (up to 30 s, 3 s after a Ctrl-C) before returning, on every outcome.
pub async fn run_command(cli: Cli) -> CliResult<()> {
    let result = Box::pin(dispatch(cli)).await;
    // A refresh-token rotation running detached from a cancelled run finishes
    // (its rotated token is stored) before the process exits (CORE-IO-M3).
    if !faucet_auth::wait_for_refreshes(std::time::Duration::from_secs(10)).await {
        tracing::warn!("a refresh-token rotation was still in flight at exit");
    }
    #[cfg(feature = "notify")]
    notify::flush(match &result {
        Err(CliError::Cancelled) => notify::queue::INTERRUPTED_FLUSH_TIMEOUT,
        _ => notify::queue::FLUSH_TIMEOUT,
    })
    .await;
    result
}

async fn dispatch(cli: Cli) -> CliResult<()> {
    #[cfg(feature = "serve")]
    let serve_log_level = cli.log_level.clone();
    #[cfg(feature = "serve")]
    let log_format = cli.log_format;
    match cli.command {
        Command::Run(args) => commands::run::run(args).await,
        Command::Backfill(args) => commands::backfill::run(args).await,
        Command::Replicate(args) => commands::replicate::run(args).await,
        Command::Discover(args) => commands::discover::run(args).await,
        Command::Validate(args) => commands::validate::run(args).await,
        Command::Schema(args) => commands::schema::run(args).await,
        Command::List(args) => commands::list::run(args).await,
        Command::Search(args) => commands::search::run(args).await,
        Command::Conformance(args) => commands::conformance::run(args).await,
        Command::Install(args) => commands::install::run(args).await,
        Command::Preview(args) => commands::preview::run(args).await,
        Command::Plan(args) => commands::plan::run(args).await,
        #[cfg(feature = "cli-dev")]
        Command::Dev(args) => commands::dev::run(args).await,
        Command::Init(args) => commands::init::run(args).await,
        Command::New(args) => commands::new::run(args).await,
        Command::Doctor(args) => commands::doctor::run(args).await,
        Command::Test(args) => commands::test::run(args).await,
        Command::Dlq(args) => commands::dlq::run(args).await,
        Command::Verify(args) => commands::verify::run(args).await,
        Command::Rollback(args) => commands::rollback::run(args).await,
        Command::Profiling(args) => commands::profiling::run(args).await,
        Command::State(args) => commands::state::run(args).await,
        Command::Status(args) => commands::status::run(args).await,
        Command::Hub(args) => commands::hub::run(args).await,
        #[cfg(feature = "contract")]
        Command::Contract(args) => commands::contract::run(args).await,
        #[cfg(feature = "masking")]
        Command::Masking(args) => commands::masking::run(args).await,
        #[cfg(feature = "policy")]
        Command::Policy(args) => commands::policy::run(args).await,
        #[cfg(feature = "schedule")]
        Command::Schedule(args) => commands::schedule::run(args).await,
        #[cfg(feature = "serve")]
        Command::Serve(args) => commands::serve::run(*args, serve_log_level, log_format).await,
        #[cfg(feature = "mcp")]
        Command::Mcp(args) => commands::mcp::run(args).await,
        #[cfg(feature = "notify")]
        Command::Notify(args) => commands::notify::run(args).await,
        #[cfg(feature = "otel")]
        Command::Logs(args) => commands::logs::run(args).await,
        #[cfg(feature = "catalog")]
        Command::Catalog(args) => commands::catalog::run(args).await,
        #[cfg(feature = "catalog")]
        Command::Usage(args) => commands::usage::run(args).await,
        #[cfg(feature = "templates")]
        Command::Template(args) => commands::template::run(args).await,
        #[cfg(feature = "feeds")]
        Command::Feed(args) => commands::feed::run(args).await,
        Command::Completions(args) => commands::completions::run(args.shell),
        Command::Migrate(args) => commands::migrate::run(args).await,
        Command::Fmt(args) => commands::fmt::run(args).await,
        Command::Explain(args) => commands::explain::run(args).await,
        #[cfg(feature = "catalog")]
        Command::History(args) => commands::history::run(args).await,
        #[cfg(feature = "catalog")]
        Command::Cleanup(args) => commands::cleanup::run(args).await,
    }
}

#[cfg(feature = "observability")]
fn install_tracing(level: &str, format: crate::cli::LogFormat) {
    use crate::secrets::registry::RedactingMakeWriter;
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    // The bottom of the stack is a reload slot the OTLP trace layer is placed
    // in once a config with `observability.otel` is loaded.
    let registry = tracing_subscriber::registry().with(trace_layer_slot());
    match format {
        crate::cli::LogFormat::Text => {
            // Redaction wraps the *serialized bytes*, so it keeps working
            // under JSON: a resolved secret in a field value is still scrubbed.
            let _ = registry
                .with(filter)
                .with(tracing_subscriber::fmt::layer().with_writer(RedactingMakeWriter))
                .with(spool_layer())
                .try_init();
        }
        crate::cli::LogFormat::Json => {
            let _ = registry
                .with(filter)
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_writer(RedactingMakeWriter)
                        .json()
                        // Event fields at the top level rather than nested under
                        // `fields`, which is what log pipelines index on.
                        .flatten_event(true)
                        // Span context (`pipeline`, `row`, `run_id`, …) as
                        // fields; the full ancestor list is noise once the
                        // current span's fields are present.
                        .with_current_span(true)
                        .with_span_list(false),
                )
                .with(spool_layer())
                .try_init();
        }
    }
}

/// The run-log capture layer feeding the log-shipping spool (#806); inert
/// until a `faucet run` / `faucet schedule` session starts shipping.
#[cfg(feature = "otel")]
pub(crate) fn spool_layer() -> crate::logship::session::SpoolLayer {
    crate::logship::session::SpoolLayer
}

#[cfg(all(feature = "observability", not(feature = "otel")))]
pub(crate) fn spool_layer() -> tracing_subscriber::layer::Identity {
    tracing_subscriber::layer::Identity::new()
}

/// An empty reload layer registered with faucet-core as the home of the OTLP
/// trace layer (`install_observability` builds it after this subscriber is
/// already global, so it could not install its own).
#[cfg(feature = "otel")]
pub(crate) fn trace_layer_slot() -> tracing_subscriber::reload::Layer<
    Option<faucet_core::observability::otel::TraceLayer>,
    tracing_subscriber::Registry,
> {
    let (layer, handle) = tracing_subscriber::reload::Layer::new(None);
    faucet_core::observability::otel::register_trace_layer_slot(move |l| {
        let mut slot = Some(l);
        match handle.modify(|s| *s = slot.take()) {
            Ok(()) => Ok(()),
            Err(_) => Err(slot
                .take()
                .expect("a failed reload leaves the layer unused")),
        }
    });
    layer
}

#[cfg(all(feature = "observability", not(feature = "otel")))]
pub(crate) fn trace_layer_slot() -> tracing_subscriber::layer::Identity {
    tracing_subscriber::layer::Identity::new()
}

/// Stub used when the `observability` feature is disabled. Logging falls back to
/// whatever the host environment has wired (or nothing).
#[cfg(not(feature = "observability"))]
fn install_tracing(_level: &str, _format: crate::cli::LogFormat) {}

/// Convenience entry point for integration tests and custom hosts: parse a
/// YAML config string, expand the matrix, and run all rows.
///
/// This skips the `install_observability` call that [`commands::run::run`]
/// performs — callers can wire their own `metrics` recorder / tracing
/// subscriber before calling this function (or not at all).
pub async fn run_from_yaml_str(yaml: &str) -> CliResult<executor::RunSummary> {
    run_from_yaml_str_selected(yaml, None).await
}

/// [`run_from_yaml_str`] over a subset of the config's matrix rows (#741).
pub async fn run_from_yaml_str_selected(
    yaml: &str,
    selection: Option<&select::SelectionRequest>,
) -> CliResult<executor::RunSummary> {
    run_from_yaml_str_cancellable(yaml, selection, None).await
}

/// [`run_from_yaml_str_selected`] that stops at the next page boundary, and
/// flushes, when `cancel` fires (the flush-completing cancellation `faucet
/// serve` uses), so a stopped stdio MCP run leaves committed output rather
/// than a dropped future (#1190 MCP-L12).
pub async fn run_from_yaml_str_cancellable(
    yaml: &str,
    selection: Option<&select::SelectionRequest>,
    cancel: Option<tokio_util::sync::CancellationToken>,
) -> CliResult<executor::RunSummary> {
    let result = Box::pin(run_yaml_str(yaml, selection, cancel)).await;
    #[cfg(feature = "notify")]
    notify::flush(notify::queue::FLUSH_TIMEOUT).await;
    result
}

async fn run_yaml_str(
    yaml: &str,
    selection: Option<&select::SelectionRequest>,
    cancel: Option<tokio_util::sync::CancellationToken>,
) -> CliResult<executor::RunSummary> {
    // The same load a YAML file goes through.
    let cfg = config::PipelineConfig::from_text_async_with(
        yaml,
        std::path::Path::new("<yaml-string>.yaml"),
        &config::RunInputs::default(),
    )
    .await?;
    let pipeline_name = cfg.name.clone().unwrap_or_else(|| "unnamed".to_string());
    let auth = auth_catalog::build_auth_catalog(cfg.auth.as_ref())?;
    let resilience = match &cfg.resilience {
        Some(spec) => Some(spec.to_policy()?),
        None => None,
    };
    #[cfg(feature = "catalog")]
    let catalog = match cfg.catalog.as_ref() {
        Some(spec) => Some(catalog::connect_from_spec(spec).await?),
        None => None,
    };
    // A topology config runs as its node graph (#789 CLI-17); expanding it
    // would run a synthetic default-template row instead.
    if topology::is_topology(&cfg) {
        if selection.is_some() {
            return Err(CliError::Config(select::TOPOLOGY_REFUSAL.into()));
        }
        return topology::run_topology(
            &cfg,
            &auth,
            topology::TopologyRunOptions {
                budget: crate::budget::effective_budget(cfg.budget.as_ref(), None)
                    .map_err(CliError::Config)?,
                cancel,
                ..Default::default()
            },
        )
        .await;
    }
    let cfg = crate::partition::resolve_runtime(&cfg).await?;
    let nodes = expand::expand(&cfg)?;
    let default_selection = select::SelectionRequest::default();
    let nodes = selection
        .unwrap_or(&default_selection)
        .apply_resolved(&cfg, nodes, &auth)
        .await?;
    crate::runtime::run_local(
        nodes,
        executor::ExecuteOptions {
            legacy_state_writes: false,
            force_lease: false,
            pipeline_name,
            run_id: None,
            execution: cfg.execution.clone(),
            concurrency: None,
            dry_run: false,
            limit: None,
            state_path_override: None,
            state_scope: Default::default(),
            shard: None,
            auth,
            clock: chrono::Utc::now().fixed_offset(),
            cancel,
            resilience,
            sla: cfg.sla.clone(),
            reconcile: cfg.reconcile.clone(),
            verify: cfg.verify.clone(),
            rollback: cfg.rollback.clone(),
            #[cfg(feature = "lineage")]
            lineage: None,
            #[cfg(feature = "lineage")]
            lineage_cfg: None,
            #[cfg(feature = "notify")]
            notifier: None,
            #[cfg(feature = "catalog")]
            catalog,
            usage: usage::UsageOptions::from_spec(cfg.usage.as_ref(), None)
                .map_err(CliError::Config)?,
            budget: cfg.budget.clone(),
            budget_state: None,
            feed: Default::default(),
        },
    )
    .await
}
