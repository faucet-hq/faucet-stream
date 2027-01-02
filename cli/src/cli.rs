//! Argument parser shared by `main.rs` and the integration tests.

use crate::commands::completions;
use clap::{Args, Parser, Subcommand};
use clap_complete::engine::ArgValueCandidates;
use std::path::PathBuf;

/// Runtime matrix-row selection flags, shared by `run`/`validate`/`preview`/
/// `plan` via `#[command(flatten)]`. Implements the selection model of
/// #370 (identity), #371 (status), #376 (tags), and #377 (include_parents).
#[derive(Debug, Args, Default, Clone)]
pub struct SelectionArgs {
    /// Run only matrix rows whose id exactly matches. Repeatable and/or
    /// comma-joined (`--select people --select time_off` or `--select a,b`).
    /// Force-includes by name, bypassing the `status` gate. (#370)
    #[arg(long = "select", value_delimiter = ',', env = "FAUCET_SELECT",
          add = ArgValueCandidates::new(completions::matrix_id_candidates))]
    pub select: Vec<String>,

    /// Like `--select` but glob-matched against row ids (`--only 'timeoff_*'`).
    /// Also bypasses the `status` gate. Repeatable / comma-joined. (#370)
    #[arg(long = "only", value_delimiter = ',',
          add = ArgValueCandidates::new(completions::matrix_id_candidates))]
    pub only: Vec<String>,

    /// Remove matching rows (exact id or glob) from the run set, applied last.
    /// A `mandatory` row is removable only by an exact `--skip <id>`. (#370)
    #[arg(long = "skip", value_delimiter = ',', env = "FAUCET_SKIP",
          add = ArgValueCandidates::new(completions::matrix_id_candidates))]
    pub skip: Vec<String>,

    /// Additively include a readiness tier beyond the default
    /// `{mandatory, active}` set: `available` / `draft` / `archived`.
    /// Repeatable / comma-joined. (#371)
    #[arg(long = "status", value_delimiter = ',', env = "FAUCET_STATUS",
          add = ArgValueCandidates::new(completions::status_candidates))]
    pub status: Vec<String>,

    /// Narrow the eligible set to rows carrying any listed tag (union).
    /// Cannot resurrect a non-eligible row — raise `--status` for that.
    /// Repeatable / comma-joined. (#376)
    #[arg(long = "tag", value_delimiter = ',', env = "FAUCET_TAGS",
          add = ArgValueCandidates::new(completions::tag_candidates))]
    pub tags: Vec<String>,

    /// How a selected row's `parent:` / `depends_on:` ancestors are resolved
    /// when not independently selected: `off` (default, strict — error on a
    /// missing ancestor), `eligible`, or `all`. Overrides
    /// `selection.include_parents` in the config. (#377)
    #[arg(long = "include-parents", env = "FAUCET_INCLUDE_PARENTS")]
    pub include_parents: Option<String>,
}

/// How log records are rendered (#634).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum LogFormat {
    /// Human-readable text — the default, byte-identical to previous releases.
    #[default]
    Text,
    /// Line-delimited JSON, one object per record.
    Json,
}

/// The process-wide resolved log format, set once when the subscriber is
/// installed (#634).
///
/// Output rendering is a process-level mode, exactly like the subscriber it
/// accompanies, so it is read here rather than threaded through every command
/// signature. Defaults to [`LogFormat::Text`] when nothing set it — which is
/// what library callers and tests get.
static RESOLVED_LOG_FORMAT: std::sync::OnceLock<LogFormat> = std::sync::OnceLock::new();

/// Record the resolved format. First call wins, mirroring `try_init` on the
/// subscriber.
pub fn set_log_format(format: LogFormat) {
    let _ = RESOLVED_LOG_FORMAT.set(format);
}

/// The resolved log format for this process.
pub fn log_format() -> LogFormat {
    RESOLVED_LOG_FORMAT.get().copied().unwrap_or_default()
}

/// `faucet` — config-driven runner for faucet-stream pipelines.
#[derive(Debug, Parser)]
#[command(name = "faucet", version, long_version = long_version(), about, long_about = None)]
pub struct Cli {
    /// Override the global log level (also honors `FAUCET_LOG`).
    #[arg(long, global = true, env = "FAUCET_LOG", default_value = "info")]
    pub log_level: String,

    /// Log output format (also honors `FAUCET_LOG_FORMAT`).
    ///
    /// `json` emits one object per line for ingestion by Datadog / Elastic /
    /// Loki / CloudWatch without regex parsing; the span fields faucet already
    /// records (`pipeline`, `row`, `run_id`, `connector`, …) become first-class
    /// fields instead of being rendered into a message.
    #[arg(long, global = true, env = "FAUCET_LOG_FORMAT", value_enum, default_value_t = LogFormat::Text)]
    pub log_format: LogFormat,

    #[command(subcommand)]
    pub command: Command,
}

/// Top-level subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Execute a pipeline config end-to-end.
    Run(RunArgs),
    /// Replay a bounded historical window of a pipeline: chunk --from/--to
    /// into window units, run them with bounded parallelism, and record
    /// durable, resumable progress. Exits non-zero if any unit fails.
    Backfill(BackfillArgs),
    /// Bulk-snapshot a database table, then stream CDC from a position captured
    /// before the snapshot (a true mirror with `write_mode: upsert`).
    /// Long-running when `mirror.continuous` is true (Ctrl-C / SIGTERM to stop).
    /// `faucet replicate` is the pre-#670 spelling, still accepted.
    #[command(name = "mirror", alias = "replicate")]
    Replicate(ReplicateArgs),
    /// Connect to a config's source, enumerate the datasets behind it
    /// (tables / collections / indices / prefixes), and emit a ready-to-run
    /// config with one matrix row per dataset.
    Discover(DiscoverArgs),
    /// Parse + validate a pipeline config without running it.
    Validate(ValidateArgs),
    /// Print the JSON Schema for a specific connector.
    Schema(SchemaArgs),
    /// List every compiled-in source, sink, and transform with a one-line
    /// description (`--available` lists the whole connector registry instead).
    List(ListArgs),
    /// Search the connector registry index for connectors by name / keyword.
    Search(SearchArgs),
    /// Score each connector's conformance to the faucet SDK contract and print
    /// its maturity tier (Stable / Experimental / Beta / Draft) + capabilities.
    Conformance(ConformanceArgs),
    /// Show how to install or enable a connector from the registry index
    /// (prints the recipe; never executes anything).
    Install(InstallArgs),
    /// Run only the source side and print records to stdout (uses the stdout sink).
    Preview(PreviewArgs),
    /// Read-only preview of what a config would do: resolved pipeline, inferred
    /// output schema, sink schema delta, lineage, and target sinks — zero writes.
    Plan(PlanArgs),
    /// Watch a config and re-run a sample offline on every save, printing a
    /// live diff of the output. Requires the `cli-dev` build feature.
    #[cfg(feature = "cli-dev")]
    Dev(DevArgs),
    /// Scaffold a starter `pipeline.yaml` to disk.
    Init(InitArgs),
    /// Scaffold a new artifact — currently a third-party connector crate.
    New(NewArgs),
    /// Probe every connector in a config (auth / network / permissions) and
    /// print a green/red checklist. Exits non-zero if any probe fails.
    Doctor(DoctorArgs),
    /// Run fixture-based offline pipeline tests from one or more spec files.
    /// No real source or sink is touched. Exits non-zero if any case fails.
    Test(TestArgs),
    /// Inspect, replay, or discard dead-letter-queue envelopes written by a
    /// pipeline's `dlq:` sink.
    Dlq(DlqArgs),
    /// Prove a destination matches its source by content: compare key ranges
    /// by digest, bisect to the differing keys, report them — and with
    /// `--repair`, re-sync exactly those keys. Exit code = differing keys.
    Verify(VerifyArgs),
    /// Undo a run: delete the rows it appended, restore the before-images of
    /// the keys it upserted, or swap back the table it overwrote — and rewind
    /// the bookmark so the next run re-reads what was undone.
    Rollback(RollbackArgs),
    /// Inspect or re-baseline the learned column profiles a config's
    /// `profiling:` block keeps in its state store.
    Profiling(ProfilingArgs),
    /// Inspect and operate on a pipeline's durable state: show each row's
    /// bookmark, exactly-once watermark and markers; move or reset a row's
    /// bookmark; export / import all of it for backup, restore, or a move to
    /// another state backend.
    State(StateArgs),
    /// One screen of pipeline health per row — last success and failure,
    /// bookmark, where the next run resumes, DLQ backlog, SLA / profiling
    /// verdicts — read without running anything. Exit code: 0 healthy,
    /// 1 degraded or unknown, 2 failed.
    Status(StatusArgs),
    /// Template Hub: compose a `source-template` with a `sink-template`, check
    /// a pairing, list a catalog, render its compatibility matrix, or lint
    /// templates for publication.
    Hub(HubArgs),
    /// Validate a config's `contract:` block and print a summary, or export
    /// it in a machine-readable format (`--export`).
    #[cfg(feature = "contract")]
    Contract(ContractArgs),
    /// Validate a config's `masking:` block and print which rules apply to
    /// each destination sink.
    #[cfg(feature = "masking")]
    Masking(MaskingArgs),
    /// Evaluate a data-flow policy against a config: which labelled columns
    /// reach which sinks, and every violated rule. Exit code = violations.
    #[cfg(feature = "policy")]
    Policy(PolicyArgs),
    /// Run a pipeline on a cron schedule (long-running; Ctrl-C / SIGTERM to stop).
    #[cfg(feature = "schedule")]
    Schedule(ScheduleArgs),
    /// Run a long-running HTTP control plane (submit / poll / cancel pipeline runs).
    #[cfg(feature = "serve")]
    Serve(Box<ServeArgs>),
    /// Run an MCP (Model Context Protocol) server over stdio, exposing faucet's
    /// introspection surfaces as agent tool calls (for Claude Desktop / Code).
    #[cfg(feature = "mcp")]
    Mcp(McpArgs),
    /// Send a synthetic notification through a config's `notifications:` rules
    /// to validate channel setup end-to-end (no pipeline runs).
    #[cfg(feature = "notify")]
    Notify(NotifyArgs),
    /// Ship the run logs `faucet run` / `faucet schedule` left in the local
    /// spool to the OTLP collector (#806).
    #[cfg(feature = "otel")]
    Logs(LogsArgs),
    /// Browse the Data Movement Catalog accumulated by a config's `catalog:`
    /// store — datasets, schema timelines, volume/freshness, lineage.
    #[cfg(feature = "catalog")]
    Catalog(CatalogArgs),
    /// Report cost & usage (#704) — records, estimated bytes, round trips,
    /// connector cost signals and priced estimates — from a config's
    /// `catalog:` store, grouped by pipeline / row / dataset / sink / day.
    #[cfg(feature = "catalog")]
    Usage(UsageArgs),
    /// Register a parameterized config once, then trigger runs by id + params.
    /// The registry is shared with `faucet serve` — point both at the same
    /// store URL and templates registered here are triggerable over HTTP.
    #[cfg(feature = "templates")]
    Template(TemplateArgs),
    /// Manage feeds (durable event logs senders push into) straight in their
    /// stores: definitions, deliveries, positions, tokens and events. Point
    /// `--store` at the run history `faucet serve` uses.
    #[cfg(feature = "feeds")]
    Feed(FeedArgs),
    /// Generate a shell tab-completion script (bash / zsh / fish / powershell /
    /// elvish). For registry- and config-aware *dynamic* completion, enable the
    /// `COMPLETE` hook instead, e.g. `source <(COMPLETE=zsh faucet)`.
    Completions(CompletionsArgs),
    /// Upgrade a config written against an older `faucet` grammar to the current
    /// shape (e.g. pre-`pipeline:` top-level source/sink, legacy inline auth).
    /// Idempotent; rewrites in place unless `--check` / `--stdout`.
    Migrate(MigrateArgs),
    /// Canonicalize a config: stable key order, normalized style. Idempotent;
    /// rewrites in place unless `--check` / `--stdout`. Comments are not
    /// preserved (the config is parsed and re-serialized).
    Fmt(FmtArgs),
    /// Explain, in plain English, what a pipeline config does — source →
    /// transforms → sink, matrix expansion, replication, delivery guarantee,
    /// and state store. Read-only and fully offline (no source is touched).
    Explain(ExplainArgs),
    /// Show recent run history recorded in a config's `catalog:` store —
    /// status, duration, throughput, and bookmark. Read-only; requires the
    /// `catalog` build feature.
    #[cfg(feature = "catalog")]
    History(HistoryArgs),
    /// Reclaim the local files a pipeline's sinks wrote (jsonl / csv / parquet)
    /// — the manual half of the retention GC `faucet serve` runs on a timer.
    /// Deletes only paths faucet recorded as its own outputs; run history,
    /// catalog entries, and lineage are untouched. Requires the `catalog` build
    /// feature.
    #[cfg(feature = "catalog")]
    Cleanup(CleanupArgs),
}

/// `faucet cleanup` arguments (#587).
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct CleanupArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config whose `catalog:`
    /// block names the store holding the local-output ledger. If omitted,
    /// auto-discover `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Emit the machine-readable sweep report instead of the human summary.
    #[arg(long)]
    pub json: bool,
    /// Only clean outputs of this pipeline (its `name:`, or the config file's
    /// stem). Defaults to the config's own pipeline when the ledger comes from a
    /// config; with `--store` and no `--pipeline`, every pipeline is swept.
    #[arg(long)]
    pub pipeline: Option<String>,
    /// Ledger store URL (`sqlite:<path>`, `postgres://…`, or `memory`), instead
    /// of reading it from a config's `catalog:` block. Point this at the same URL
    /// `faucet serve --history` uses to clean a server's outputs.
    #[arg(long)]
    pub store: Option<String>,
    /// Delete outputs older than this many days, ignoring per-pipeline
    /// `local_outputs.retention_days` overrides.
    #[arg(long, conflicts_with_all = ["dataset", "output", "all", "run"])]
    pub older_than_days: Option<u32>,
    /// Delete every tracked output of one dataset (a catalog dataset id).
    #[arg(long, conflicts_with_all = ["output", "all", "run"])]
    pub dataset: Option<String>,
    /// Delete the outputs one run most recently wrote — "clean up after that
    /// run". The run's history record is untouched.
    #[arg(long, conflicts_with_all = ["output", "all"])]
    pub run: Option<String>,
    /// Delete one output, by the id `faucet cleanup --json` / the console shows.
    #[arg(long, conflicts_with = "all")]
    pub output: Option<String>,
    /// Delete **every** tracked output, including ones still inside their
    /// retention window. Requires `--yes` (or `--dry-run`).
    #[arg(long)]
    pub all: bool,
    /// Retention window in days for the default (expired-only) sweep, overriding
    /// the config's `local_outputs.retention_days`. Applies only to outputs that
    /// recorded no window of their own — a pipeline whose run recorded
    /// `retention_days` keeps it (use `--older-than-days` to purge regardless).
    /// `0` = keep forever. Distinct
    /// from `--older-than-days`, which is a *scope selector* that ignores every
    /// retention setting.
    ///
    /// Reads `FAUCET_LOCAL_SINK_OUTPUT_RETENTION_DAYS` when unset, so the runtime
    /// default is the same number here and under `faucet serve` rather than the
    /// env being silently serve-only.
    #[arg(long, env = "FAUCET_LOCAL_SINK_OUTPUT_RETENTION_DAYS")]
    pub retention_days: Option<u32>,
    /// Never delete an output touched within this many seconds — the guard
    /// against unlinking a file a run is still writing (including one in another
    /// process, e.g. a live `faucet serve` sharing this store). `0` disables it
    /// when you know nothing is running. Default: 60.
    #[arg(long, default_value_t = 60)]
    pub in_flight_grace_secs: u64,
    /// Report what would be deleted without touching anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Confirm a sweep that ignores retention windows (`--all`, or
    /// `--older-than-days 0`).
    #[arg(long)]
    pub yes: bool,
}

/// `faucet migrate` arguments.
#[derive(Debug, Args)]
pub struct MigrateArgs {
    /// Config file to migrate. Auto-discovered (`faucet.yaml` → `.yml` →
    /// `.json`) when omitted.
    #[arg(value_hint = clap::ValueHint::FilePath)]
    pub config: Option<PathBuf>,
    /// Report whether a migration is needed without writing (exits non-zero if
    /// the config is not current). For CI / pre-upgrade checks.
    #[arg(long)]
    pub check: bool,
    /// Write the migrated config to stdout instead of rewriting the file.
    #[arg(long, conflicts_with = "check")]
    pub stdout: bool,
    /// Migrate the pipeline's **stored state** instead of the config (#736):
    /// rewrite every row's bookmark into the current versioned envelope and
    /// bookmark schema. With `--check`, only report (exit non-zero when a key
    /// needs work).
    #[arg(long, conflicts_with = "stdout")]
    pub state: bool,
    /// With `--state`: only this row.
    #[arg(long, requires = "state")]
    pub row: Option<String>,
    /// With `--state`: emit the report as JSON.
    #[arg(long, requires = "state")]
    pub json: bool,
    /// Accepted for compatibility. State migration still requires an idle pipeline.
    #[arg(long, requires = "state")]
    pub force: bool,
    /// With `--state`: path to a `.env` file for `${env:VAR}` interpolation.
    #[arg(long, requires = "state", conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// With `--state`: skip auto-loading `.env` from cwd.
    #[arg(long, requires = "state")]
    pub no_env_file: bool,
    /// With `--state`: select a named overlay from the config's `profiles:`
    /// block, so the deployed state store is the one migrated.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
}

/// `faucet fmt` arguments.
#[derive(Debug, Args)]
pub struct FmtArgs {
    /// Config file(s) to format. Auto-discovered (`faucet.yaml` → `.yml` →
    /// `.json`) when none are given.
    #[arg(value_hint = clap::ValueHint::FilePath)]
    pub configs: Vec<PathBuf>,
    /// Report whether each file is already canonical without writing (exits
    /// non-zero and prints a unified diff for any file that is not). For CI.
    #[arg(long)]
    pub check: bool,
    /// Write the formatted result to stdout instead of rewriting the file(s).
    #[arg(long, conflicts_with = "check")]
    pub stdout: bool,
}

/// `faucet explain` arguments.
#[derive(Debug, Args)]
pub struct ExplainArgs {
    /// Path to a `.yaml`/`.yml`/`.json` config (auto-discovered if omitted).
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Emit the narration as structured JSON instead of prose.
    #[arg(long)]
    pub json: bool,
    /// Narrate every matrix row instead of summarizing a large matrix.
    #[arg(long)]
    pub rows: bool,
}

/// `faucet history` arguments.
#[cfg(feature = "catalog")]
#[derive(Debug, Args)]
pub struct HistoryArgs {
    /// Path to a config carrying a `catalog:` block (auto-discovered if omitted).
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Maximum number of runs to show, newest first.
    #[arg(long, default_value_t = 20)]
    pub limit: usize,
    /// Show only runs that contain an invocation for this matrix row id.
    #[arg(long)]
    pub row: Option<String>,
    /// Show only runs carrying this label: `key=value` (or `key:value`), or a
    /// bare `key` for "has the label". Repeatable; every one must match.
    #[arg(long = "label", value_name = "KEY=VALUE")]
    pub label: Vec<String>,
    /// Emit the history as JSON instead of a table.
    #[arg(long)]
    pub json: bool,
}

/// `faucet completions` arguments.
#[derive(Debug, Args)]
pub struct CompletionsArgs {
    /// Target shell.
    pub shell: clap_complete::aot::Shell,
}

/// `faucet catalog` arguments.
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct CatalogArgs {
    #[command(subcommand)]
    pub command: CatalogCommand,
}

/// `faucet usage` (#704).
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct UsageArgs {
    #[command(flatten)]
    pub common: CatalogConfigArgs,
    /// Only invocations recorded at or after this instant (RFC 3339, or a
    /// `YYYY-MM-DD` date at midnight UTC).
    #[arg(long, value_name = "WHEN")]
    pub since: Option<String>,
    /// Only invocations recorded before this instant (RFC 3339 or date).
    #[arg(long, value_name = "WHEN")]
    pub until: Option<String>,
    /// Only this pipeline (the config `name`).
    #[arg(long)]
    pub pipeline: Option<String>,
    /// Only invocations run for this tenant (`faucet serve` tenants, #709).
    #[arg(long)]
    pub tenant: Option<String>,
    /// Group rows by `pipeline` (default), `row`, `dataset`, `sink`, `day` or
    /// `tenant`.
    #[arg(long, default_value = "pipeline")]
    pub by: String,
    /// Most invocation records to read (newest first).
    #[arg(long, default_value_t = 5000)]
    pub limit: usize,
}

/// `faucet catalog` subcommands.
#[cfg(feature = "catalog")]
#[derive(Debug, Subcommand)]
pub enum CatalogCommand {
    /// List every catalogued dataset (newest activity first).
    Datasets(CatalogDatasetsArgs),
    /// Show one dataset's detail: schema timeline, volume points, edges.
    Show(CatalogShowArgs),
    /// Print the dataset lineage graph (optionally rooted at a dataset).
    Lineage(CatalogLineageArgs),
    /// Set a dataset's owners and declared consumers (#707), so
    /// `faucet plan --impact` can name who a change affects.
    Annotate(CatalogAnnotateArgs),
}

/// Shared config-loading flags for the `faucet catalog` subcommands.
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct CatalogConfigArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config with a
    /// `catalog:` block naming the store. If omitted, auto-discover
    /// `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    /// Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Emit machine-readable JSON instead of the human summary.
    #[arg(long)]
    pub json: bool,
}

/// `faucet catalog datasets` arguments.
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct CatalogDatasetsArgs {
    #[command(flatten)]
    pub common: CatalogConfigArgs,
    /// Only datasets of this connector kind (e.g. `postgres`, `csv`).
    #[arg(long)]
    pub kind: Option<String>,
    /// Case-insensitive substring match on the dataset URI.
    #[arg(long)]
    pub q: Option<String>,
    /// Max datasets to list.
    #[arg(long, default_value_t = 100)]
    pub limit: usize,
}

/// `faucet catalog show <id>` arguments.
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct CatalogShowArgs {
    /// Dataset id (from `faucet catalog datasets`), or a unique prefix of one.
    pub id: String,
    #[command(flatten)]
    pub common: CatalogConfigArgs,
}

/// `faucet catalog annotate` arguments (#707).
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct CatalogAnnotateArgs {
    /// Dataset id (from `faucet catalog datasets`), or a unique prefix of one.
    pub id: String,
    #[command(flatten)]
    pub common: CatalogConfigArgs,
    /// Replace the owner list with these (repeatable). `--owner ""` clears it.
    #[arg(long = "owner", value_name = "OWNER")]
    pub owners: Vec<String>,
    /// Upsert a consumer by name (repeatable): `NAME` or `NAME=KIND`
    /// (e.g. `revenue-dashboard=dashboard`).
    #[arg(long = "consumer", value_name = "NAME[=KIND]")]
    pub consumers: Vec<String>,
    /// Contact for the consumers named in this call (an email, a channel).
    #[arg(long)]
    pub contact: Option<String>,
    /// The columns the consumers named in this call read (comma-separated).
    /// Omitted = every column.
    #[arg(long, value_delimiter = ',')]
    pub columns: Vec<String>,
    /// Drop every consumer not named in this call.
    #[arg(long)]
    pub replace: bool,
}

/// `faucet catalog lineage` arguments.
#[cfg(feature = "catalog")]
#[derive(Debug, Parser)]
pub struct CatalogLineageArgs {
    #[command(flatten)]
    pub common: CatalogConfigArgs,
    /// Dataset id to root the graph at (whole graph when omitted).
    #[arg(long)]
    pub root: Option<String>,
    /// BFS hop bound around --root.
    #[arg(long, default_value_t = 5)]
    pub depth: u32,
}

/// `faucet feed` arguments (#1034).
#[cfg(feature = "feeds")]
#[derive(Debug, Parser)]
pub struct FeedArgs {
    #[command(subcommand)]
    pub command: FeedCommand,
    /// The run history the server keeps its feeds in: `sqlite:<path>` or
    /// `postgres://…`. The feed store follows it (a `feeds.db` beside a
    /// SQLite history, or the same PostgreSQL database).
    #[arg(
        long,
        global = true,
        value_name = "URL",
        env = "FAUCET_FEED_STORE",
        hide_env_values = true
    )]
    pub store: Option<String>,
    /// A named feed store a feed may use: `NAME=sqlite:<path>` or
    /// `NAME=postgres://…` (repeatable), as given to `faucet serve`.
    #[arg(long = "feed-store", global = true, value_name = "NAME=URL")]
    pub feed_store: Vec<String>,
    /// The feeds file the server runs with (`faucet serve --feeds`), so its
    /// feeds can be read, pushed to, given tokens and have their deliveries
    /// paused, replayed, skipped or recovered. A file feed is changed by
    /// editing the file: `create`, `apply` and `delete` refuse one.
    #[arg(long, global = true, value_name = "PATH")]
    pub feeds: Option<PathBuf>,
    /// The server's vault key: needed for a feed with a signature secret,
    /// secret delivery params or sealed events.
    #[arg(long, global = true, env = "FAUCET_VAULT_KEY", hide_env_values = true)]
    pub vault_key: Option<String>,
    /// The tenant whose feeds are meant.
    #[arg(long, global = true)]
    pub tenant: Option<String>,
    /// Print JSON.
    #[arg(long, global = true)]
    pub json: bool,
}

/// `faucet feed` subcommands.
#[cfg(feature = "feeds")]
#[derive(Debug, Subcommand)]
pub enum FeedCommand {
    /// List feeds with their status, size and pending events.
    List,
    /// Show one feed: deliveries and their positions, gaps, tokens.
    Show { name: String },
    /// Create a feed from a definition file (YAML or JSON; `-` = stdin).
    Create {
        #[arg(short = 'f', long, value_name = "FILE")]
        file: PathBuf,
    },
    /// Create the feed a definition file names, or replace it when it exists.
    Apply {
        #[arg(short = 'f', long, value_name = "FILE")]
        file: PathBuf,
    },
    /// Delete a feed with its events, positions and tokens.
    Delete { name: String },
    /// Pause a delivery: it keeps its position and starts no runs.
    Pause {
        name: String,
        delivery: String,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Resume a delivery and clear a stall.
    Resume { name: String, delivery: String },
    /// Have a server start the delivery's next run without waiting for its
    /// flush policy.
    DeliverNow { name: String, delivery: String },
    /// Move a delivery back to deliver retained events again.
    Replay {
        name: String,
        delivery: String,
        /// The event to deliver next.
        #[arg(long, value_name = "SEQ")]
        to_seq: Option<u64>,
        /// The first event stored at or after this time (RFC 3339).
        #[arg(long, value_name = "TIME")]
        to_time: Option<String>,
    },
    /// Move a delivery forward past events that will not be delivered,
    /// leaving a gap that names them.
    Skip {
        name: String,
        delivery: String,
        /// The delivery's position you read (`faucet feed status`). The skip
        /// applies only while the delivery is still there, so running the
        /// command again cannot skip a second event.
        #[arg(long, value_name = "SEQ")]
        from: Option<u64>,
        /// The next event to read (default: one event past the position).
        #[arg(long, value_name = "SEQ")]
        to: Option<u64>,
        /// Why; kept with the gap.
        #[arg(long)]
        reason: String,
    },
    /// Put a held delivery back on a valid position after its store was
    /// restored from a backup.
    Recover { name: String, delivery: String },
    /// Start a feed whose definition now names another feed store than the
    /// one holding its events empty in the store it names; its events in the
    /// old store are not delivered. `--all` adopts every such feed (of the
    /// store `--in` names).
    AdoptStore {
        /// The feed (omit with `--all`).
        name: Option<String>,
        /// Every feed whose events are in another store.
        #[arg(long, conflicts_with = "name")]
        all: bool,
        /// With `--all`: only feeds naming this store.
        #[arg(long = "in", value_name = "STORE", requires = "all")]
        in_store: Option<String>,
    },
    /// List a feed's retained events (never their payloads), newest first.
    Events {
        name: String,
        #[arg(long)]
        before: Option<u64>,
        #[arg(long)]
        from: Option<u64>,
        #[arg(long)]
        limit: Option<u64>,
    },
    /// Append events from a file or stdin straight to the feed's store, with
    /// the checks, dedupe and sealing the ingest route applies. An operator
    /// tool: no sender credential, rate limit or tenant quota applies.
    Push {
        name: String,
        /// The body: one JSON value, a JSON array or NDJSON (`-` or omitted
        /// = stdin).
        file: Option<PathBuf>,
        #[arg(long, default_value = "application/json")]
        content_type: String,
        /// The value the feed's dedupe header would carry.
        #[arg(long)]
        dedupe_key: Option<String>,
    },
    /// Print a feed's newest retained events, oldest first; with `--follow`
    /// keep printing events as they are stored (on a PostgreSQL feed store:
    /// nothing else can write to a SQLite store while this runs).
    Tail {
        name: String,
        /// How many of the newest events to start with (at most 200).
        #[arg(short = 'n', long, default_value_t = 10, value_name = "N")]
        lines: u64,
        /// Keep running and print each new event.
        #[arg(short = 'f', long)]
        follow: bool,
        /// How often `--follow` looks for new events.
        #[arg(long, default_value_t = 2, value_name = "SECS")]
        interval_secs: u64,
        /// Print each event's payload too (never a sealed event's).
        #[arg(long)]
        payload: bool,
    },
    /// A feed's size and what the last 24 hours brought, with each delivery's
    /// backlog.
    Stats { name: String },
    /// Where each delivery of a feed reads next: its position, epoch,
    /// pending events, live claim and gaps. Read-only; `replay`, `skip` and
    /// `recover` move a position.
    Cursor {
        name: String,
        /// Only this delivery.
        delivery: Option<String>,
    },
    /// Post events to a running server's ingest route over HTTP, as a sender
    /// does: with the feed's token, its signature, or both. Needs no
    /// `--store`.
    Send(Box<FeedSendArgs>),
    /// Issue, list and revoke the feed's ingest tokens.
    #[command(subcommand)]
    Token(FeedTokenCommand),
}

/// `faucet feed send` arguments.
#[cfg(feature = "feeds")]
#[derive(Debug, clap::Args)]
pub struct FeedSendArgs {
    /// The feed's ingest URL, e.g.
    /// `https://faucet.example.com/v1/feeds/orders/events`.
    #[arg(long, value_name = "URL")]
    pub url: String,
    /// The body: one JSON value, a JSON array or NDJSON (`-` or omitted =
    /// stdin).
    #[arg(short = 'f', long, value_name = "FILE")]
    pub file: Option<PathBuf>,
    #[arg(long, default_value = "application/json")]
    pub content_type: String,
    /// The feed token. Prefer `--token-env`: an argument is visible to other
    /// processes on the host.
    #[arg(long, value_name = "TOKEN", conflicts_with = "token_env")]
    pub token: Option<String>,
    /// The environment variable that holds the feed token.
    #[arg(long, value_name = "VAR")]
    pub token_env: Option<String>,
    /// The environment variable that holds the feed's signing secret; the
    /// body is signed as the feed's `ingest.auth.signature` describes.
    #[arg(long, value_name = "VAR", requires = "signature_header")]
    pub signature_secret_env: Option<String>,
    /// The header the feed reads the signature from.
    #[arg(long, value_name = "NAME", requires = "signature_secret_env")]
    pub signature_header: Option<String>,
    /// `sha256` or `sha512`.
    #[arg(long, default_value = "sha256", value_name = "ALGORITHM")]
    pub signature_algorithm: String,
    /// `hex` or `base64`.
    #[arg(long, default_value = "hex", value_name = "ENCODING")]
    pub signature_encoding: String,
    /// Text the feed expects before the digest (e.g. `sha256=`).
    #[arg(long, value_name = "TEXT")]
    pub signature_prefix: Option<String>,
    /// The header that carries the signed Unix-seconds timestamp, when the
    /// feed sets one.
    #[arg(long, value_name = "NAME")]
    pub signature_timestamp_header: Option<String>,
    /// Another request header, e.g. the feed's dedupe header (repeatable).
    #[arg(long = "header", value_name = "NAME=VALUE")]
    pub headers: Vec<String>,
    /// Send the body gzip-compressed.
    #[arg(long)]
    pub gzip: bool,
    /// How long the request may take.
    #[arg(long, default_value_t = 30, value_name = "SECS")]
    pub timeout_secs: u64,
}

/// `faucet feed token` subcommands.
#[cfg(feature = "feeds")]
#[derive(Debug, Subcommand)]
pub enum FeedTokenCommand {
    /// Issue a token; its text is printed once.
    Create {
        name: String,
        token_name: String,
        /// When it stops working (RFC 3339).
        #[arg(long, value_name = "TIME")]
        expires_at: Option<String>,
    },
    /// List the feed's tokens (never their text).
    List { name: String },
    /// Revoke a token by its id.
    Revoke { name: String, id: String },
}

/// `faucet template` arguments (#444).
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateArgs {
    #[command(subcommand)]
    pub command: TemplateCommand,
}

/// `faucet template` subcommands.
#[cfg(feature = "templates")]
#[derive(Debug, Subcommand)]
pub enum TemplateCommand {
    /// Validate a config and register it as a new template version.
    Register(TemplateRegisterArgs),
    /// List registered templates (newest version of each, plus its release state).
    List(TemplateListArgs),
    /// Show one template: its params, config body, and versions.
    Show(TemplateShowArgs),
    /// Make a version live — what unpinned runs will use. The one action that
    /// moves existing callers; registering a build never does.
    Launch(TemplateLaunchArgs),
    /// Re-launch the previously launched version.
    Rollback(TemplateRollbackArgs),
    /// Retire a template (or revive one with `--undo`).
    Deprecate(TemplateDeprecateArgs),
    /// Point a named environment channel (`prod`, `staging`, …) at a version.
    Promote(TemplatePromoteArgs),
    /// Delete one version, or every version, of a template.
    Delete(TemplateDeleteArgs),
    /// Materialize a template with the given params and run it locally.
    Run(TemplateRunArgs),
    /// List a template's selectable rows (streams / matrix rows) with their
    /// metadata; with selection flags, preview what a run would execute.
    Rows(TemplateRowsArgs),
    /// Run a parameter-combination test suite against a template (#648).
    Test(TemplateTestArgs),
    /// Re-run the tests of every version that holds a label or is a rollback
    /// target, under this faucet release (#856). Records results only; never
    /// moves a label.
    Revalidate(TemplateRevalidateArgs),
    /// Pull templates from the origins in a `--config` sync file into the
    /// registry (RFC 0006). Appends new versions, never deletes.
    #[cfg(feature = "templates-sync")]
    Sync(TemplateSyncArgs),
    /// Write one registered version back to an origin (the manual reverse of
    /// `sync`).
    #[cfg(feature = "templates-sync")]
    Publish(TemplatePublishArgs),
}

/// `faucet template sync` — pull remote origins into the registry.
#[cfg(feature = "templates-sync")]
#[derive(Debug, Parser)]
pub struct TemplateSyncArgs {
    /// Sync file listing the origins (`faucet schema templates-sync`). The same
    /// file `faucet serve --templates-sync` takes.
    #[arg(long, value_hint = clap::ValueHint::FilePath)]
    pub config: PathBuf,
    /// Pull only this origin (by `name`). Default: every origin in the file.
    #[arg(long)]
    pub origin: Option<String>,
    /// Plan and print what would change without touching the registry.
    #[arg(long)]
    pub dry_run: bool,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template publish <id>` — push one version to an origin.
#[cfg(feature = "templates-sync")]
#[derive(Debug, Parser)]
pub struct TemplatePublishArgs {
    /// Template id. Must carry the origin's `prefix`, which is stripped to form
    /// the file name.
    pub id: String,
    /// Sync file naming the origins.
    #[arg(long, value_hint = clap::ValueHint::FilePath)]
    pub config: PathBuf,
    /// Origin `name` to publish to.
    #[arg(long)]
    pub origin: String,
    /// Version to publish: a number or a channel. Defaults to `stable`.
    #[arg(long, default_value = "stable")]
    pub version: String,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template test` — run a suite across a template's parameter space.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateTestArgs {
    /// What to test: a suite file (YAML or JSON, `faucet schema
    /// template-test`); a template file carrying a `tests:` bundle (run
    /// offline, companions read from `--hub`); or a registered version
    /// `<id>@<version>` (`<id>` alone = `newest`), whose bundle runs and whose
    /// result is recorded on the version (#856).
    pub suite: PathBuf,
    /// Registry store URL. Omit when the suite's `template:` is a path to a
    /// config file — that form needs no registry, which is what lets a
    /// template be tested before it is ever registered. Required for
    /// `<id>@<version>`.
    #[arg(long, env = "FAUCET_TEMPLATE_STORE", hide_env_values = true)]
    pub store: Option<String>,
    /// Override the suite's `select:` version selector.
    #[arg(long)]
    pub select: Option<String>,
    /// For `<id>@<version>`: run the bundle without recording the result.
    #[arg(long)]
    pub no_record: bool,
    /// For a template file: the hub its bundle's companions (`sink:`,
    /// `source:`, `overlay:`) and shared suites are read from. Default: the
    /// hub the file lives in, else `--hub` / `$FAUCET_HUB` / `./hub`.
    #[arg(long, env = "FAUCET_HUB")]
    pub hub: Option<String>,
    /// Run only cases whose name matches this pattern (`*` wildcards).
    #[arg(long)]
    pub filter: Option<String>,
    /// Emit machine-readable JSON instead of the human checklist.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
}

/// Where the template registry lives — shared by every `faucet template`
/// subcommand.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateStoreArgs {
    /// Registry store URL: `sqlite:<path>`, a `postgres://…` URL, or `memory`
    /// (process-lifetime only — useful for a smoke test). Point
    /// `faucet serve --history` at the same URL to trigger these templates over
    /// HTTP. SQL backends need the matching `serve-history-sqlite` /
    /// `serve-history-postgres` build feature.
    #[arg(long, env = "FAUCET_TEMPLATE_STORE", hide_env_values = true)]
    pub store: String,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Emit machine-readable JSON instead of the human summary.
    #[arg(long)]
    pub json: bool,
}

/// `faucet template register <config>` arguments. Registering always runs the
/// version's `tests:` bundle and records the result; a launch or channel then
/// needs it to pass.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateRegisterArgs {
    /// Path to the `.yaml`, `.yml`, or `.json` config to register. Stored
    /// verbatim, so `${env:…}` / `${vault:…}` stay unresolved and are resolved
    /// when a run is triggered.
    #[arg(value_hint = clap::ValueHint::FilePath)]
    pub config: PathBuf,
    /// Registry id. Derived from the config's `name:` when omitted.
    #[arg(long)]
    pub id: Option<String>,
    /// Free-text description shown by `list` / `show`.
    #[arg(long)]
    pub description: Option<String>,
    /// Point a named channel at the newly registered version, e.g.
    /// `--tag dev --tag test`. The version number itself always auto-increments;
    /// assignable channels are `dev`, `test`, `staging`, `pre-prod`, `canary`
    /// and `prod`. `stable`, `previous` and `newest` are derived and cannot be
    /// assigned — `stable` moves only with `--launch` / `faucet template launch`.
    #[arg(long = "tag", value_name = "CHANNEL")]
    pub tag: Vec<String>,
    /// Launch the new version immediately, making it the one unpinned runs use.
    /// Without this the version is registered but inert — a new build never moves
    /// existing callers until you launch it.
    #[arg(long)]
    pub launch: bool,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template promote <id>` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplatePromoteArgs {
    /// Template id.
    pub id: String,
    /// Channel to move: `dev`, `test`, `staging`, `pre-prod`, `canary`, or
    /// `prod`. The derived channels (`stable`, `previous`, `newest`) cannot be
    /// promoted — `stable` moves with `faucet template launch`.
    #[arg(long = "tag", value_name = "CHANNEL")]
    pub tag: String,
    /// What to point it at: a version number, or another channel whose current
    /// target should be copied (`--tag prod --version pre-prod`). Defaults to
    /// `stable`, the currently launched version.
    #[arg(long, default_value = "stable")]
    pub version: String,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template launch <id>` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateLaunchArgs {
    /// Template id.
    pub id: String,
    /// Which version to make live: a number, or a channel whose current target to
    /// copy (`--version pre-prod` launches whatever passed pre-prod). Defaults to
    /// `newest` — launching what you just registered is the common case.
    #[arg(long, default_value = "newest")]
    pub version: String,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template rollback <id>` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateRollbackArgs {
    /// Template id.
    pub id: String,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template deprecate <id>` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateDeprecateArgs {
    /// Template id.
    pub id: String,
    /// Why it is being retired — shown to anyone who triggers it.
    #[arg(long)]
    pub reason: Option<String>,
    /// Revive a deprecated template instead of retiring it.
    #[arg(long)]
    pub undo: bool,
    /// Retire (or with `--undo`, revive) only this version — a number or a
    /// channel name — instead of the whole template.
    #[arg(long)]
    pub version: Option<String>,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template list` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateListArgs {
    #[command(flatten)]
    pub common: TemplateStoreArgs,
    /// Show only templates of this kind.
    #[arg(long, value_enum)]
    pub kind: Option<TemplateKindArg>,
}

/// `faucet template revalidate`.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateRevalidateArgs {
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `--kind` filter for `faucet template list`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum TemplateKindArg {
    SourceTemplate,
    SinkTemplate,
    Pipeline,
    Deployment,
}

impl From<TemplateKindArg> for crate::hub::TemplateKind {
    fn from(k: TemplateKindArg) -> Self {
        match k {
            TemplateKindArg::SourceTemplate => Self::SourceTemplate,
            TemplateKindArg::SinkTemplate => Self::SinkTemplate,
            TemplateKindArg::Pipeline => Self::Pipeline,
            TemplateKindArg::Deployment => Self::Deployment,
        }
    }
}

/// `faucet template show <id>` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateShowArgs {
    /// Template id.
    pub id: String,
    /// Version to show: a number, or a named channel (`stable` — the default,
    /// i.e. the launched version — `newest`, `previous`, `prod`, `dev`, …).
    #[arg(long, default_value = "stable")]
    pub version: String,
    /// Print ONLY the pure template config — comments stripped, re-emitted as
    /// canonical YAML — so it pipes cleanly to a file. Suppresses the metadata
    /// report. Ignored with `--json`.
    #[arg(long)]
    pub clean: bool,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template delete <id>` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateDeleteArgs {
    /// Template id.
    pub id: String,
    /// Delete only this version — a number, or a named channel (`newest`,
    /// `prod`, …) resolved to the version it points at. Omitted = delete every
    /// version of the template.
    #[arg(long)]
    pub version: Option<String>,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template run <id>` arguments.
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateRunArgs {
    /// Template id.
    pub id: String,
    /// Version to run: a number, or a named channel. Defaults to `stable` — the
    /// launched version — so an unpinned run never picks up a build that has not
    /// been launched. Use `newest` to run the most recent build regardless.
    #[arg(long, default_value = "stable")]
    pub version: String,
    /// Supply a declared param: `--param tenant_id=acme`, or bare `--param
    /// api_token` to read it from `$API_TOKEN`. Repeatable.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,
    /// Override an environment variable for this materialization only:
    /// `--param-env REGION=eu`, or bare `--param-env TOKEN` to take it from the
    /// caller's environment. Repeatable.
    #[arg(long = "param-env", value_name = "NAME[=VALUE]")]
    pub param_env: Vec<String>,
    /// Materialize and validate without running (prints the resolved config).
    #[arg(long)]
    pub dry_run: bool,
    /// Stop after writing this many records to the sink.
    #[arg(long)]
    pub limit: Option<usize>,
    /// For a `source-template`: the registered `sink-template` to compose in
    /// (required for a source template; a `pipeline` template takes none).
    #[arg(long)]
    pub sink: Option<String>,
    /// Version of the sink template: a number or a channel. Default `stable`.
    #[arg(long, default_value = "stable", requires = "sink")]
    pub sink_version: String,
    /// Deployment overlay for the composed run (#679): a registered
    /// `kind: deployment` id, or a path to a deployment file.
    #[arg(long, requires = "sink")]
    pub overlay: Option<String>,
    /// Version of a registered overlay: a number or a channel. Default `stable`.
    #[arg(long, default_value = "stable", requires = "overlay")]
    pub overlay_version: String,
    /// Run only some of the template's rows (#741): streams of a source
    /// template, matrix rows of a pipeline. `faucet template rows` lists them.
    #[command(flatten)]
    pub selection: SelectionArgs,
    /// Run a version whose tests are not `passing` (#856). Once the template
    /// has been launched such a run is refused without this; a draft template
    /// needs none.
    #[arg(long)]
    pub allow_untested: bool,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet template rows <id>` arguments (#741).
#[cfg(feature = "templates")]
#[derive(Debug, Parser)]
pub struct TemplateRowsArgs {
    /// Template id: a `source-template` or a `pipeline`.
    pub id: String,
    /// Version: a number or a channel. Default `stable`.
    #[arg(long, default_value = "stable")]
    pub version: String,
    /// For a source template: the sink template to resolve write modes,
    /// delivery guarantees and cleanup against.
    #[arg(long)]
    pub sink: Option<String>,
    /// Version of the sink template. Default `stable`.
    #[arg(long, default_value = "stable", requires = "sink")]
    pub sink_version: String,
    /// Deployment overlay applied over the pairing (a registered id or a
    /// file) — its `state:` backs the state columns.
    #[arg(long, requires = "sink")]
    pub overlay: Option<String>,
    /// Version of a registered overlay. Default `stable`.
    #[arg(long, default_value = "stable", requires = "overlay")]
    pub overlay_version: String,
    /// Param values `for_each` streams are listed with (#952):
    /// `--param tables='["orders","customers"]'`. Without one, a repeated
    /// stream is listed as placeholder items. Repeatable.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,
    /// Skip reading each row's state (last success / failure, bookmark age).
    #[arg(long)]
    pub no_state: bool,
    /// Preview a selection: which rows would run, which ancestors are pulled
    /// in, which are blocked.
    #[command(flatten)]
    pub selection: SelectionArgs,
    #[command(flatten)]
    pub common: TemplateStoreArgs,
}

/// `faucet logs` arguments.
#[cfg(feature = "otel")]
#[derive(Debug, Parser)]
pub struct LogsArgs {
    #[command(subcommand)]
    pub command: LogsCommand,
}

/// `faucet logs` subcommands.
#[cfg(feature = "otel")]
#[derive(Debug, Subcommand)]
pub enum LogsCommand {
    /// Deliver every undelivered run-log line in a spool directory. The exit
    /// code is the number of runs still undelivered (0 = all shipped).
    Ship(LogsShipArgs),
}

/// `faucet logs ship` arguments.
#[cfg(feature = "otel")]
#[derive(Debug, Parser)]
pub struct LogsShipArgs {
    /// Pipeline config whose `observability.otel` (collector) and
    /// `observability.logs` (spool, bounds) blocks to use. If omitted,
    /// auto-discovered in cwd; with none found, `--endpoint` is required.
    pub config: Option<PathBuf>,
    /// The spool directory (default: the config's `observability.logs.spool_dir`,
    /// else `$XDG_STATE_HOME/faucet/logs`).
    #[arg(long, value_name = "DIR")]
    pub spool: Option<PathBuf>,
    /// OTLP collector endpoint, overriding the config's.
    #[arg(long, value_name = "URL")]
    pub endpoint: Option<String>,
    /// OTLP protocol (`grpc` or `http`), overriding the config's.
    #[arg(long, value_parser = ["grpc", "http"])]
    pub protocol: Option<String>,
    /// Stop after this many seconds even if lines remain.
    #[arg(long, default_value_t = 60)]
    pub timeout_secs: u64,
    /// Print the per-run report as JSON.
    #[arg(long)]
    pub json: bool,
    #[arg(long)]
    pub env_file: Option<PathBuf>,
    #[arg(long, conflicts_with = "env_file")]
    pub no_env_file: bool,
    #[arg(long)]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet notify test` arguments.
#[cfg(feature = "notify")]
#[derive(Debug, Parser)]
pub struct NotifyArgs {
    #[command(subcommand)]
    pub command: NotifyCommand,
}

/// `faucet notify` subcommands.
#[cfg(feature = "notify")]
#[derive(Debug, Subcommand)]
pub enum NotifyCommand {
    /// Fire one synthetic event at every matching rule in the config.
    Test(NotifyTestArgs),
}

/// `faucet notify test <config>` arguments.
#[cfg(feature = "notify")]
#[derive(Debug, Parser)]
pub struct NotifyTestArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config with a
    /// `notifications:` block. If omitted, auto-discover in cwd.
    pub config: Option<PathBuf>,
    /// Which event to synthesize (defaults to `run_failure`). One of
    /// `run_failure`, `run_success`, `sla_breach`, `circuit_open`,
    /// `contract_abort`, `dlq_threshold`, `scheduler_stuck`, `profile_drift`,
    /// `change_requested`, `budget_exceeded`, `connection_needs_reauth`,
    /// `log_export_failed`, `feed_near_full`, `feed_stalled`.
    #[arg(long, default_value = "run_failure")]
    pub event: String,
    /// Leave the PagerDuty incident a failure-class test event opens. By
    /// default it is resolved right after the trigger.
    #[arg(long)]
    pub keep_open: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Path to a `.env` file for `${env:VAR}` interpolation.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Disable `.env` auto-discovery.
    #[arg(long)]
    pub no_env_file: bool,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet test` arguments.
#[derive(Debug, Parser)]
pub struct TestArgs {
    /// One or more test-spec files (`.yaml`, `.yml`, or `.json`), e.g.
    /// `faucet test tests/*.yaml`.
    #[arg(required = true)]
    pub specs: Vec<PathBuf>,
    /// Run only cases whose name contains this substring.
    #[arg(long)]
    pub filter: Option<String>,
    /// Emit a machine-readable JSON report instead of the human checklist.
    #[arg(long)]
    pub json: bool,
    /// Default `${now.*}` clock for cases without their own `clock:` field
    /// (RFC3339 like `2026-01-31T00:00:00Z`, or a date `2026-01-31`).
    /// Defaults to process start (UTC).
    #[arg(long)]
    pub clock: Option<String>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation in
    /// referenced pipeline configs. Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from each referenced config's `profiles:` block.
    /// Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Resolve `${vault:…}` / `${aws-sm:…}` / … secret directives in
    /// referenced configs (requires network + credentials). By default tests
    /// load configs offline and leave secret directives unresolved — safe
    /// because the real source/sink configs holding them are never used.
    #[arg(long)]
    pub resolve_secrets: bool,
}

/// `faucet hub …` — the Template Hub (#571).
#[derive(Debug, Parser)]
pub struct HubArgs {
    #[command(subcommand)]
    pub command: HubCommand,
}

#[derive(Debug, Subcommand)]
pub enum HubCommand {
    /// Compose a source template with a sink template and print (or write)
    /// the resulting pipeline config.
    Compose(HubComposeArgs),
    /// Show how each stream of a source resolves against a sink's write
    /// modes; exits non-zero if any stream has no viable mode.
    Check(HubCheckArgs),
    /// List the source and sink templates in a hub catalog.
    List(HubListArgs),
    /// Render the source × sink compatibility matrix (table, markdown, or the
    /// machine-readable index).
    Matrix(HubMatrixArgs),
    /// Publishability lint: no literal credentials, no private
    /// infrastructure, secrets marked, descriptions present.
    Lint(HubLintArgs),
    /// List a catalog source template's streams (or a pipeline file's rows)
    /// with their metadata; with selection flags, preview a run's rows.
    Rows(HubRowsArgs),
    /// Create a draft source template (and its test suite) from an API's
    /// machine-readable description.
    #[cfg(feature = "source-rest")]
    Import(HubImportArgs),
}

/// `faucet hub import <format> …` (#899).
#[cfg(feature = "source-rest")]
#[derive(Debug, Parser)]
pub struct HubImportArgs {
    #[command(subcommand)]
    pub command: HubImportCommand,
}

#[cfg(feature = "source-rest")]
#[derive(Debug, Subcommand)]
pub enum HubImportCommand {
    /// Import an OpenAPI 3.x or Swagger 2.0 document: one stream per GET
    /// operation that returns a list, with auth, pagination, keys, cursors
    /// and write preferences mapped where the spec settles them. Anything it
    /// does not settle is left unset and listed in the report.
    Openapi(HubImportOpenapiArgs),
}

/// How `faucet hub import` reports.
#[cfg(feature = "source-rest")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum ImportFormat {
    /// The report on stderr; with `--dry-run`, the files on stdout.
    #[default]
    Yaml,
    /// One JSON document on stdout: the report, both files' contents and
    /// their paths.
    Json,
}

#[cfg(feature = "source-rest")]
#[derive(Debug, Parser)]
pub struct HubImportOpenapiArgs {
    /// The spec: a file path or an `http(s)://` URL.
    #[arg(value_name = "URL|PATH")]
    pub spec: String,
    /// Publisher namespace: becomes `owner:` and the directory.
    #[arg(long)]
    pub owner: String,
    /// Template name. Default: a slug of the spec's `info.title`.
    #[arg(long)]
    pub name: Option<String>,
    /// Hub root to write `source-templates/<owner>/<name>.yaml` and
    /// `tests/<owner>/<name>/suite.yaml` under.
    #[arg(long, default_value = ".", value_hint = clap::ValueHint::DirPath)]
    pub out: PathBuf,
    /// Only import paths matching this glob (`*`, `?`). Repeatable.
    #[arg(long)]
    pub include: Vec<String>,
    /// Skip paths matching this glob. Repeatable.
    #[arg(long)]
    pub exclude: Vec<String>,
    /// Which `servers[]` entry (an index) or URL becomes the `api_root`
    /// param's default. Default: the first.
    #[arg(long)]
    pub server: Option<String>,
    /// The sink template the draft suite composes with, as a path from the
    /// hub root.
    #[arg(long, default_value = "sink-templates/faucet-hq/sqlite.yaml")]
    pub test_sink: String,
    /// Print the files instead of writing them.
    #[arg(long)]
    pub dry_run: bool,
    /// Replace existing files that differ (the diff is printed).
    #[arg(long)]
    pub force: bool,
    /// Follow `$ref`s to other hosts and absolute locations.
    #[arg(long)]
    pub allow_remote_refs: bool,
    #[arg(long, value_enum, default_value_t = ImportFormat::Yaml)]
    pub format: ImportFormat,
}

/// `faucet hub rows <source>` arguments (#741).
#[derive(Debug, Parser)]
pub struct HubRowsArgs {
    /// Source template (a path or a catalog id), or a pipeline config file.
    pub source: String,
    /// Sink template to resolve write modes and guarantees against.
    #[arg(long)]
    pub sink: Option<String>,
    /// Deployment overlay applied over the pairing.
    #[arg(long, requires = "sink")]
    pub overlay: Option<String>,
    /// Hub catalog(s), as for `faucet hub compose`.
    #[arg(long, env = "FAUCET_HUB", value_delimiter = ',')]
    pub hub: Vec<String>,
    #[arg(long)]
    pub source_hub: Option<String>,
    #[arg(long)]
    pub sink_hub: Option<String>,
    #[arg(long)]
    pub overlay_hub: Option<String>,
    /// Param values `for_each` streams are listed with (#952):
    /// `--param tables='["orders","customers"]'`. Without one, a repeated
    /// stream is listed as placeholder items. Repeatable.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,
    /// Also read each row's state from the composed run's state store.
    #[arg(long)]
    pub state: bool,
    #[command(flatten)]
    pub selection: SelectionArgs,
    #[arg(long)]
    pub json: bool,
}

/// The pairing every hub verb takes.
#[derive(Debug, Parser)]
pub struct HubPairArgs {
    /// Source template: a path, or an id (`owner/name`, or a bare name for the
    /// official `faucet-hq/name`) resolved under `<hub>/source-templates/`.
    #[arg(long)]
    pub source: String,
    /// Sink template: a path, or an id (`owner/name`, or a bare name for the
    /// official `faucet-hq/name`) resolved under `<hub>/sink-templates/`.
    #[arg(long)]
    pub sink: String,
    /// Deployment overlay (#679): a `kind: deployment` file, or an id under
    /// `<hub>/deployments/`, applied over the pairing — `state:`, `dlq:`,
    /// `notifications:`, `sla:` and other operational blocks.
    #[arg(long)]
    pub overlay: Option<String>,
    /// Hub catalog: a directory, `github:owner/repo[@ref][/path]`, or a GitHub
    /// URL. Repeat it (or separate with commas) to search several hubs in
    /// order — a bare id resolves in the first that has it. Default:
    /// `$FAUCET_HUB`, else `./hub` when it exists, else the public hub
    /// `github:faucet-hq/template-hub` (cached under `~/.cache/faucet/hub`).
    #[arg(long, env = "FAUCET_HUB", value_delimiter = ',')]
    pub hub: Vec<String>,
    /// Hub for `--source` only (e.g. a private catalog); overrides `--hub` for it.
    #[arg(long)]
    pub source_hub: Option<String>,
    /// Hub for `--sink` only; overrides `--hub` for it.
    #[arg(long)]
    pub sink_hub: Option<String>,
    /// Hub for `--overlay` only; overrides `--hub` for it.
    #[arg(long)]
    pub overlay_hub: Option<String>,
    /// Trust hub templates from this owner (or this exact template id) to
    /// read the environment, files and secrets on this machine, the other
    /// template's config and to run a program. Templates outside `faucet-hq`
    /// are refused when they do, unless trusted; the owner is the template's
    /// namespace directory. `--trust '*'` trusts every one. Repeatable.
    #[arg(long = "trust", value_name = "OWNER|ID")]
    pub trust: Vec<String>,
}

#[derive(Debug, Parser)]
pub struct HubComposeArgs {
    #[command(flatten)]
    pub pair: HubPairArgs,
    /// Supply a declared param (#952): a `for_each` stream repeats over a
    /// list param, so composing it needs that list —
    /// `--param tables='["orders","customers"]'`. Repeatable.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,
    /// Write the composed config here instead of stdout.
    #[arg(long, value_hint = clap::ValueHint::FilePath)]
    pub out: Option<PathBuf>,
    /// Emit the composition as JSON (document + per-stream write modes).
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Parser)]
pub struct HubCheckArgs {
    #[command(flatten)]
    pub pair: HubPairArgs,
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Parser)]
pub struct HubListArgs {
    /// Hub catalog: a directory, `github:owner/repo[@ref][/path]`, or a GitHub
    /// URL. Default: `$FAUCET_HUB`, else `./hub` when it exists, else the
    /// public hub `github:faucet-hq/template-hub` (cached under
    /// `~/.cache/faucet/hub`).
    #[arg(long, env = "FAUCET_HUB")]
    pub hub: Option<String>,
    #[arg(long)]
    pub json: bool,
    /// Order: `name`, `stars` (most starred first), or `updated` (most
    /// recently changed first). Stars and dates come from the catalog's
    /// `index.json`; a hub without them sorts those last.
    #[arg(long, value_enum, default_value_t = HubSort::Name)]
    pub sort: HubSort,
}

/// Ordering for `faucet hub list`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum HubSort {
    #[default]
    Name,
    #[value(hide = true)]
    Posts,
    Stars,
    Updated,
}

impl From<HubSort> for crate::hub::trust::SortBy {
    fn from(s: HubSort) -> Self {
        match s {
            HubSort::Name => Self::Name,
            HubSort::Posts | HubSort::Stars => Self::Stars,
            HubSort::Updated => Self::Updated,
        }
    }
}

/// Output format for `faucet hub matrix`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum MatrixFormat {
    /// Compact terminal table.
    #[default]
    Table,
    /// The docs-site page (matrix + per-source sections with run commands).
    Markdown,
    /// `index.json` — the machine-readable catalog + matrix.
    Json,
}

#[derive(Debug, Parser)]
pub struct HubMatrixArgs {
    /// Hub catalog: a directory, `github:owner/repo[@ref][/path]`, or a GitHub
    /// URL. Default: `$FAUCET_HUB`, else `./hub` when it exists, else the
    /// public hub `github:faucet-hq/template-hub` (cached under
    /// `~/.cache/faucet/hub`).
    #[arg(long, env = "FAUCET_HUB")]
    pub hub: Option<String>,
    #[arg(long, value_enum, default_value_t = MatrixFormat::Table)]
    pub format: MatrixFormat,
    /// Write to this file instead of stdout.
    #[arg(long, value_hint = clap::ValueHint::FilePath)]
    pub out: Option<PathBuf>,
}

#[derive(Debug, Parser)]
pub struct HubLintArgs {
    /// Hub catalog: a directory, `github:owner/repo[@ref][/path]`, or a GitHub
    /// URL. Default: `$FAUCET_HUB`, else `./hub` when it exists, else the
    /// public hub `github:faucet-hq/template-hub` (cached under
    /// `~/.cache/faucet/hub`).
    #[arg(long, env = "FAUCET_HUB")]
    pub hub: Option<String>,
    /// Template files to lint (kind read from `kind:`). Default: the whole catalog.
    #[arg(value_hint = clap::ValueHint::FilePath)]
    pub files: Vec<PathBuf>,
    #[arg(long)]
    pub json: bool,
}

/// `faucet dlq` arguments.
#[derive(Debug, Parser)]
pub struct DlqArgs {
    #[command(subcommand)]
    pub command: DlqCommand,
}

/// `faucet dlq` subcommands.
#[derive(Debug, Subcommand)]
pub enum DlqCommand {
    /// Read a DLQ location back and print a per-reason / per-error-kind
    /// breakdown plus a sample of quarantined records.
    Inspect(DlqInspectArgs),
    /// Re-feed quarantined records through a pipeline config (transforms →
    /// quality → contract → sink). Rows that fail again land in a *fresh* DLQ.
    Replay(DlqReplayArgs),
    /// Remove processed envelopes from a DLQ location (archive by default,
    /// or `--delete`), filtered by reason and/or age.
    Discard(DlqDiscardArgs),
}

/// `faucet dlq inspect <location>` arguments.
#[derive(Debug, Parser)]
pub struct DlqInspectArgs {
    /// DLQ location: a `.jsonl` file, a directory of `*.jsonl` files, or a glob.
    pub location: String,
    /// Only include envelopes with this DLQ reason (`partial` / `dlq_all` /
    /// `quality` / `schema_drift` / `contract`).
    #[arg(long)]
    pub reason: Option<String>,
    /// Number of sample records to show. Default: 5.
    #[arg(long, default_value_t = 5)]
    pub limit: usize,
    /// Key for a DLQ sealed at rest by its sink's `encryption` block (a `file`
    /// sink writing JSON Lines, or the deprecated `jsonl` sink).
    /// Repeat the flag to also try older (rotated) keys. Requires a build
    /// with the `encryption` feature. Prefer `FAUCET_DLQ_ENCRYPTION_KEY` or
    /// `--encryption-key-file`: an argv value is visible in `ps` and history.
    #[arg(
        long = "encryption-key",
        env = "FAUCET_DLQ_ENCRYPTION_KEY",
        hide_env_values = true
    )]
    pub encryption_key: Vec<String>,
    /// File holding a DLQ key (trailing whitespace trimmed); repeatable, tried
    /// after any `--encryption-key`.
    #[arg(long = "encryption-key-file")]
    pub encryption_key_file: Vec<std::path::PathBuf>,
    /// Emit a machine-readable JSON summary instead of the human report.
    #[arg(long)]
    pub json: bool,
}

/// `faucet dlq replay <config> --from <location>` arguments.
#[derive(Debug, Parser)]
pub struct DlqReplayArgs {
    /// Path to the pipeline config whose sink / transforms / quality / contract
    /// the replayed records flow through. If omitted, auto-discover in cwd.
    pub config: Option<PathBuf>,
    /// DLQ location to replay from: a `.jsonl` file, a directory, or a glob.
    #[arg(long)]
    pub from: String,
    /// Only replay envelopes with this DLQ reason.
    #[arg(long)]
    pub reason: Option<String>,
    /// Where replayed rows that fail *again* are quarantined. Defaults to a
    /// `replay-failed.jsonl` sibling of the source (never the source itself).
    #[arg(long)]
    pub failed_dlq: Option<String>,
    /// Which root row of the config to replay through. Defaults to the first root.
    #[arg(long)]
    pub row: Option<String>,
    /// Replay every envelope through the row, whichever pipeline and row
    /// wrote it. By default a replay keeps only the envelopes the selected
    /// row (of this config's `name:`) dead-lettered, because a shared DLQ
    /// holds other rows' records too.
    #[arg(long)]
    pub all_rows: bool,
    /// Report what would be replayed without writing to the sink.
    #[arg(long)]
    pub dry_run: bool,
    /// Key for a DLQ sealed at rest by its sink's `encryption` block (a `file`
    /// sink writing JSON Lines, or the deprecated `jsonl` sink).
    /// Repeat the flag to also try older (rotated) keys. Requires a build
    /// with the `encryption` feature. Prefer `FAUCET_DLQ_ENCRYPTION_KEY` or
    /// `--encryption-key-file`: an argv value is visible in `ps` and history.
    #[arg(
        long = "encryption-key",
        env = "FAUCET_DLQ_ENCRYPTION_KEY",
        hide_env_values = true
    )]
    pub encryption_key: Vec<String>,
    /// File holding a DLQ key (trailing whitespace trimmed); repeatable, tried
    /// after any `--encryption-key`.
    #[arg(long = "encryption-key-file")]
    pub encryption_key_file: Vec<std::path::PathBuf>,
    /// (Replay picks up the config's own dlq `encryption` block automatically
    /// when no key is passed.)
    /// Emit a machine-readable JSON result instead of the human summary.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file for `${env:VAR}` interpolation in the config.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
}

/// `faucet verify` arguments.
#[derive(Debug, Parser)]
pub struct VerifyArgs {
    /// Path to the pipeline config whose source and sink to compare. If
    /// omitted, auto-discover `faucet.yaml` / `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// Which root row to verify. Defaults to the first root.
    #[arg(long)]
    pub row: Option<String>,
    /// Re-sync the differing keys through the row's sink (`write_mode:
    /// upsert`). Rows only the destination has are left alone unless
    /// `--allow-delete`.
    #[arg(long)]
    pub repair: bool,
    /// With `--repair`, also delete destination rows the source no longer has.
    #[arg(long, requires = "repair")]
    pub allow_delete: bool,
    /// With `--repair`, plan the repair without writing.
    #[arg(long)]
    pub dry_run: bool,
    /// Report at most this many differences (the count keeps going).
    #[arg(long)]
    pub max_differences: Option<usize>,
    /// The `${now.*}` clock the compared run used (RFC3339 like
    /// `2026-01-31T00:00:00Z`, or a date `2026-01-31`), so a dated
    /// destination from an earlier run can be verified. Default: now (UTC).
    #[arg(long)]
    pub clock: Option<String>,
    /// Emit the machine-readable report instead of the human summary.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file for `${env:VAR}` interpolation in the config.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet rollback` arguments.
#[derive(Debug, Parser)]
pub struct RollbackArgs {
    /// Path to the pipeline config the run was made with. If omitted,
    /// auto-discover `faucet.yaml` / `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// The run to undo — the id `faucet run` prints per row (and the value of
    /// the `_faucet_run_id` column). Required unless `--list`.
    #[arg(long, required_unless_present_any = ["list", "resume"])]
    pub run: Option<String>,
    /// The row the run wrote. Defaults to searching every root row's state
    /// for the run.
    #[arg(long)]
    pub row: Option<String>,
    /// List the undoable runs instead of undoing one.
    #[arg(long, conflicts_with_all = ["dry_run", "force", "resume"])]
    pub list: bool,
    /// Finish every interrupted rollback of the config's root rows (or of
    /// `--row`): each is completed exactly as it was requested, `--force`
    /// only if it was. A run of the row does this by itself before it starts
    /// when it can; this is for the ones it may not (older markers, changed
    /// sink settings, failed attempts).
    #[arg(long, conflicts_with_all = ["run", "dry_run", "force"])]
    pub resume: bool,
    /// Show what would change without changing anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Restore keys a later run changed since (they are otherwise conflicts
    /// that block the whole rollback).
    #[arg(long)]
    pub force: bool,
    /// Emit a machine-readable JSON report instead of the human summary.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file for `${env:VAR}` interpolation in the config.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet profiling` arguments.
#[derive(Debug, Parser)]
pub struct ProfilingArgs {
    #[command(subcommand)]
    pub command: ProfilingCommand,
}

/// `faucet profiling` subcommands.
#[derive(Debug, Subcommand)]
pub enum ProfilingCommand {
    /// Print the latest column profile and drift findings per root row, plus
    /// the baseline depth.
    Show(ProfilingShowArgs),
    /// Re-baseline: forget the stored profile history (or one column's) so
    /// the next `min_history` runs learn the new normal — for a planned
    /// migration or a legitimate step change.
    Reset(ProfilingResetArgs),
}

/// Shared config-loading flags for `faucet profiling`.
#[derive(Debug, Parser)]
pub struct ProfilingConfigArgs {
    /// Path to the pipeline config. If omitted, auto-discover `faucet.yaml` /
    /// `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// Only this root row (default: every root row).
    #[arg(long)]
    pub row: Option<String>,
    /// Emit machine-readable JSON instead of the human summary.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file for `${env:VAR}` interpolation in the config.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet profiling show` arguments.
#[derive(Debug, Parser)]
pub struct ProfilingShowArgs {
    #[command(flatten)]
    pub common: ProfilingConfigArgs,
    /// Print every column's full profile, not just the summary line per column.
    #[arg(long)]
    pub full: bool,
}

/// `faucet profiling reset` arguments.
#[derive(Debug, Parser)]
pub struct ProfilingResetArgs {
    #[command(flatten)]
    pub common: ProfilingConfigArgs,
    /// Re-baseline only this column, keeping the rest of the history.
    #[arg(long)]
    pub column: Option<String>,
}

/// `--param` / `--param-env` for a command that loads a config declaring
/// `params:` (G-CLI-CMD-L5): without them a required param cannot be bound and
/// the load fails. Binding is strict, as for `faucet run`.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct ParamArgs {
    /// Supply a declared param: `--param tenant_id=acme`, or bare `--param
    /// api_token` to read it from `$API_TOKEN`. Repeatable.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,
    /// Override an environment variable for `${env:}` in this load only:
    /// `--param-env REGION=eu`, or bare `--param-env TOKEN` to take it from the
    /// caller's environment. Repeatable.
    #[arg(long = "param-env", value_name = "NAME[=VALUE]")]
    pub param_env: Vec<String>,
}

impl ParamArgs {
    /// The loader inputs these flags describe (strict binding).
    pub fn inputs(&self) -> crate::error::CliResult<crate::config::RunInputs> {
        Ok(crate::config::RunInputs {
            params: crate::params::collect_cli_params(&self.param)?,
            env: crate::params::collect_env_overrides(&self.param_env)?
                .into_iter()
                .collect(),
            mode: crate::params::BindMode::Strict,
        })
    }
}

/// Config-loading flags shared by `faucet state` subcommands.
#[derive(Debug, Parser)]
pub struct StateLoadArgs {
    /// Emit machine-readable JSON instead of the human summary.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file for `${env:VAR}` interpolation in the config.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// Safety flags shared by the mutating `faucet state` subcommands.
#[derive(Debug, Parser)]
pub struct StateMutateArgs {
    /// Apply without the interactive confirmation.
    #[arg(long, short = 'y')]
    pub yes: bool,
    /// Print what would change and exit without writing.
    #[arg(long)]
    pub dry_run: bool,
    /// Ignore a stale run-history record or inspect a dry-run plan under a lease.
    /// An active state-store lease still blocks writes.
    #[arg(long)]
    pub force: bool,
    /// Proceed although the catalog run history cannot be read (an unreachable
    /// store). `--force` does not imply this: it means "the run is gone", which
    /// an unreadable history cannot confirm. The state-store lease check still
    /// applies.
    #[arg(long)]
    pub ignore_unreadable_history: bool,
}

/// `faucet state` arguments.
#[derive(Debug, Parser)]
pub struct StateArgs {
    #[command(subcommand)]
    pub command: StateCommand,
}

/// `faucet state` subcommands.
#[derive(Debug, Subcommand)]
pub enum StateCommand {
    /// Print each row's bookmark, exactly-once sequence, and markers (SLA,
    /// profiling, rollback, run outcomes, a live run lease), plus the
    /// pipeline's replication / backfill markers.
    Show(StateShowArgs),
    /// Move one row's bookmark. On an exactly-once row the envelope's sequence
    /// is kept (and raised to the sink's watermark when that is ahead) so the
    /// new position is honoured.
    Set(StateSetArgs),
    /// Forget one row's bookmark so its next run re-syncs from the start.
    Reset(StateResetArgs),
    /// Write every key under the pipeline's namespace as a versioned JSON
    /// document (`{version, pipeline, exported_at, keys}`).
    Export(StateExportArgs),
    /// Restore an export into the config's state store (or `--to-state`).
    Import(StateImportArgs),
}

/// `faucet state show` arguments.
#[derive(Debug, Parser)]
pub struct StateShowArgs {
    /// Path to the pipeline config. If omitted, auto-discover `faucet.yaml` /
    /// `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// Only this row.
    #[arg(long)]
    pub row: Option<String>,
    #[command(flatten)]
    pub load: StateLoadArgs,
}

/// `faucet state set` arguments.
#[derive(Debug, Parser)]
pub struct StateSetArgs {
    /// Path to the pipeline config (auto-discovered when omitted).
    pub config: Option<PathBuf>,
    /// The row whose bookmark to move.
    #[arg(long)]
    pub row: String,
    /// For a child row: the parent-record key whose bookmark to move.
    #[arg(long)]
    pub parent_key: Option<String>,
    /// The new bookmark, as JSON (`'{"updated_at":"2026-09-19T00:00:00Z"}'`).
    #[arg(long)]
    pub bookmark: String,
    /// Exactly-once rows: write without reading the sink's watermark. If the
    /// sink has committed past the state store, the next run re-anchors to
    /// the sink's position instead of this bookmark.
    #[arg(long)]
    pub skip_watermark_check: bool,
    /// Write the pre-versioning bookmark shape, for a rolling upgrade while a
    /// cluster member older than the state envelope is still running.
    #[arg(long)]
    pub legacy_format: bool,
    #[command(flatten)]
    pub mutate: StateMutateArgs,
    #[command(flatten)]
    pub load: StateLoadArgs,
}

/// `faucet state reset` arguments.
#[derive(Debug, Parser)]
pub struct StateResetArgs {
    /// Path to the pipeline config (auto-discovered when omitted).
    pub config: Option<PathBuf>,
    /// The row to reset.
    #[arg(long)]
    pub row: String,
    /// For a child row: reset only this parent-record key's bookmark
    /// (default: all of them).
    #[arg(long)]
    pub parent_key: Option<String>,
    /// Also forget the row's markers: SLA and profiling baselines, run
    /// outcomes, rollback markers.
    #[arg(long)]
    pub include_markers: bool,
    /// Exactly-once rows: also delete the sink's commit token (sinks that
    /// support it), instead of keeping the committed sequence in the state
    /// store.
    #[arg(long)]
    pub rewind_token: bool,
    /// Exactly-once rows: skip reading the sink's watermark.
    #[arg(long)]
    pub skip_watermark_check: bool,
    /// Write the pre-versioning bookmark shape, for a rolling upgrade while a
    /// cluster member older than the state envelope is still running.
    #[arg(long)]
    pub legacy_format: bool,
    #[command(flatten)]
    pub mutate: StateMutateArgs,
    #[command(flatten)]
    pub load: StateLoadArgs,
}

/// `faucet state export` arguments.
#[derive(Debug, Parser)]
pub struct StateExportArgs {
    /// Path to the pipeline config (auto-discovered when omitted).
    pub config: Option<PathBuf>,
    /// Write the export here instead of stdout.
    #[arg(long, short = 'o')]
    pub output: Option<PathBuf>,
    #[command(flatten)]
    pub load: StateLoadArgs,
}

/// `faucet state import` arguments.
#[derive(Debug, Parser)]
pub struct StateImportArgs {
    /// Path to the pipeline config the export belongs to.
    pub config: PathBuf,
    /// The export document (`faucet state export` output).
    pub file: PathBuf,
    /// Use a different persistent store for the import. Accepts `postgres://…`,
    /// `redis://…`, `file:DIR`, a directory path, or a `{type, config}` document.
    #[arg(long)]
    pub to_state: Option<String>,
    /// Replace a namespace that already holds state: keys absent from the
    /// export are deleted.
    #[arg(long)]
    pub overwrite: bool,
    #[command(flatten)]
    pub mutate: StateMutateArgs,
    #[command(flatten)]
    pub load: StateLoadArgs,
}

/// `faucet status` arguments.
#[derive(Debug, Parser)]
pub struct StatusArgs {
    /// Path to the pipeline config. If omitted, auto-discover `faucet.yaml` /
    /// `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// Only this row (default: every row; child rows aggregate under their
    /// parent).
    #[arg(long)]
    pub row: Option<String>,
    /// Also read each exactly-once row's sink watermark (read-only) and say
    /// whether it agrees with the state store.
    #[arg(long)]
    pub probe: bool,
    #[command(flatten)]
    pub load: StateLoadArgs,
}

/// `faucet dlq discard <location>` arguments.
#[derive(Debug, Parser)]
pub struct DlqDiscardArgs {
    /// DLQ location: a `.jsonl` file, a directory of `*.jsonl` files, or a glob.
    pub location: String,
    /// Only discard envelopes with this DLQ reason.
    #[arg(long)]
    pub reason: Option<String>,
    /// Only discard envelopes older than this: an RFC3339 timestamp
    /// (`2026-06-01T00:00:00Z`) or a relative age (`7d`, `24h`, `30m`).
    #[arg(long)]
    pub before: Option<String>,
    /// Do not copy matching envelopes to a `<file>.archived` sibling. The
    /// envelopes are only marked discarded (hidden from readers); their
    /// payloads stay in the DLQ file until `--purge`.
    #[arg(long)]
    pub delete: bool,
    /// Physically remove every discarded envelope from the DLQ files
    /// (implies `--delete`). Rewrites each file; run it while nothing writes
    /// the DLQ. An encrypted file is re-sealed, which needs the key.
    #[arg(long)]
    pub purge: bool,
    /// Record again, sealed with the key, the discard entries of a sealed DLQ
    /// that were written without it (before the file was sealed). Those are
    /// otherwise ignored and their lines read. Only this is done: no other
    /// envelope is discarded.
    #[arg(long, conflicts_with_all = ["reason", "before", "delete", "purge"])]
    pub reseal_plain: bool,
    /// Key for a DLQ sealed at rest by its sink's `encryption` block (a `file`
    /// sink writing JSON Lines, or the deprecated `jsonl` sink).
    /// Repeat the flag to also try older (rotated) keys. Requires a build
    /// with the `encryption` feature. Prefer `FAUCET_DLQ_ENCRYPTION_KEY` or
    /// `--encryption-key-file`: an argv value is visible in `ps` and history.
    #[arg(
        long = "encryption-key",
        env = "FAUCET_DLQ_ENCRYPTION_KEY",
        hide_env_values = true
    )]
    pub encryption_key: Vec<String>,
    /// File holding a DLQ key (trailing whitespace trimmed); repeatable, tried
    /// after any `--encryption-key`.
    #[arg(long = "encryption-key-file")]
    pub encryption_key_file: Vec<std::path::PathBuf>,
    /// Emit a machine-readable JSON result instead of the human summary.
    #[arg(long)]
    pub json: bool,
}

/// `faucet doctor` arguments.
#[derive(Debug, Parser)]
pub struct DoctorArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config. If omitted,
    /// auto-discover `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Per-probe timeout in seconds.
    #[arg(long, default_value_t = 10)]
    pub timeout_secs: u64,
    /// Emit machine-readable JSON instead of the human checklist.
    #[arg(long)]
    pub json: bool,
    /// Run only the offline static config lints (no network probes): dangling /
    /// unreferenced `auth:` providers, unused `vars:`, and no-op sink
    /// `batch_size: 0`. Fast and credential-free — ideal for CI. Exits non-zero
    /// on any lint *error* (warnings don't fail).
    #[arg(long)]
    pub offline: bool,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Evaluate this data-flow policy file (#702) on top of the config's own
    /// `policy:` block: classifications label columns, rules say which sinks
    /// a labelled column may reach. Violations are reported and refuse a run.
    #[arg(long, value_name = "PATH")]
    pub policy: Option<PathBuf>,
    /// Supply a declared param: `--param tenant_id=acme`, or bare `--param
    /// api_token` to read it from `$API_TOKEN`. Repeatable. With
    /// `--offline` an unsupplied required param gets a placeholder.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,
    /// Override an environment variable for this check only:
    /// `--param-env REGION=eu`, or bare `--param-env TOKEN` to take it from the
    /// caller's environment. Repeatable.
    #[arg(long = "param-env", value_name = "NAME[=VALUE]")]
    pub param_env: Vec<String>,
}

/// `faucet contract` arguments.
#[cfg(feature = "contract")]
#[derive(Debug, Parser)]
pub struct ContractArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config with a
    /// `pipeline.contract:` block. If omitted, auto-discover
    /// `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Export the contract in a machine-readable format instead of the
    /// human summary: the canonical contract JSON, a standalone JSON Schema,
    /// or an OpenLineage schema facet.
    #[arg(long, value_enum)]
    pub export: Option<ContractExportFormat>,
}

/// Arguments for `faucet masking`.
#[cfg(feature = "masking")]
#[derive(Debug, Parser)]
pub struct MaskingArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config with a
    /// `pipeline.masking:` block. If omitted, auto-discover
    /// `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
}

/// `faucet policy` arguments.
#[cfg(feature = "policy")]
#[derive(Debug, Parser)]
pub struct PolicyArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config. If omitted,
    /// auto-discover `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// The policy file (merged over the config's own `policy:` block).
    #[arg(long, value_name = "PATH")]
    pub policy: Option<PathBuf>,
    /// Only this row (default: every row).
    #[arg(long)]
    pub row: Option<String>,
    /// Emit the report as JSON.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
}

/// Export format for `faucet contract --export`.
#[cfg(feature = "contract")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ContractExportFormat {
    /// The canonical contract document as JSON.
    Contract,
    /// A standalone JSON Schema (draft 2020-12) for the promised records.
    JsonSchema,
    /// An OpenLineage `SchemaDatasetFacet` JSON document.
    Openlineage,
}

/// `faucet schedule` arguments.
#[cfg(feature = "schedule")]
#[derive(Debug, Parser)]
pub struct ScheduleArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config with a `schedule:`
    /// block. If omitted, auto-discover `faucet.yaml` / `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Run exactly one pipeline run immediately, then exit (ignores cron timing).
    /// Useful for platform-driven invocation (k8s CronJob / systemd OnCalendar).
    #[arg(long)]
    pub once: bool,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
}

/// `faucet serve` schedules (#1044).
#[cfg(feature = "serve")]
#[derive(Debug, Clone, clap::Args)]
pub struct ServeScheduleArgs {
    /// Path to a schedules file (YAML/JSON): registered templates to run on a
    /// cron schedule, read-only at runtime (schedules made through the API or
    /// the console are stored in the run history). Requires a build with the
    /// `schedule` and `templates` features. See `faucet schema schedules`.
    #[arg(long, value_name = "PATH")]
    pub schedules: Option<std::path::PathBuf>,
    /// The shortest gap allowed between the ticks of a schedule a tenant owns
    /// (seconds), so one tenant cannot flood the server. At least `300`: no
    /// schedule ticks more often than every 5 minutes.
    #[arg(long, default_value_t = 300)]
    pub tenant_schedule_min_interval_secs: u64,
}

#[cfg(feature = "serve")]
impl Default for ServeScheduleArgs {
    fn default() -> Self {
        Self {
            schedules: None,
            tenant_schedule_min_interval_secs: 300,
        }
    }
}

/// `faucet serve` feeds (#1034).
#[cfg(feature = "serve")]
#[derive(Debug, Clone, clap::Args)]
pub struct ServeFeedArgs {
    /// Path to a feeds file (YAML/JSON): event feeds senders push into and
    /// the deliveries that run pipelines over them, read-only at runtime
    /// (feeds made through the API are stored in the run history). Requires a
    /// build with the `feeds` feature and a run history that survives a
    /// restart.
    #[arg(long, value_name = "PATH")]
    pub feeds: Option<std::path::PathBuf>,
    /// Define a named feed store: `NAME=sqlite:<path>` or
    /// `NAME=postgres://…` (repeatable). The `default` store follows the run
    /// history: a `feeds.db` beside a SQLite history file, or the history's
    /// PostgreSQL database.
    #[arg(long = "feed-store", value_name = "NAME=URL")]
    pub feed_store: Vec<String>,
    /// The shortest gap allowed between two runs of a delivery of a tenant's
    /// feed (seconds), so one tenant cannot flood the server.
    #[arg(long, default_value_t = 10)]
    pub tenant_delivery_min_interval_secs: u64,
    /// Serve the feed ingest routes (`POST /v1/feeds/{name}/events` and the
    /// tenant form) on their own listener, with `/healthz`, so senders reach
    /// only them; the main listener then serves no ingest route. Unset: the
    /// main listener serves them.
    #[arg(long, value_name = "ADDR", env = "FAUCET_SERVE_FEEDS_LISTEN")]
    pub feeds_listen: Option<String>,
    /// A host name the feeds listener answers for (repeatable; `*` = any).
    /// Without one it answers for any host.
    #[arg(long = "feeds-allowed-host", value_name = "HOST")]
    pub feeds_allowed_host: Vec<String>,
    /// The largest ingest request body the server reads, whatever a feed's
    /// `ingest.max_request_bytes` says. Default 64 MiB.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    pub feeds_max_request_bytes: u64,
    /// How long an ingest request may take to send its body (seconds).
    #[arg(long, default_value_t = 30)]
    pub feeds_request_timeout_secs: u64,
    /// Ingest requests handled at once; past it senders get 503 and retry.
    #[arg(long, default_value_t = 256)]
    pub feeds_max_concurrent_requests: usize,
}

#[cfg(feature = "serve")]
impl Default for ServeFeedArgs {
    fn default() -> Self {
        Self {
            feeds: None,
            feed_store: Vec::new(),
            tenant_delivery_min_interval_secs: 10,
            feeds_listen: None,
            feeds_allowed_host: Vec::new(),
            feeds_max_request_bytes: 64 * 1024 * 1024,
            feeds_request_timeout_secs: 30,
            feeds_max_concurrent_requests: 256,
        }
    }
}

/// `faucet serve` log-shipping buffer bounds (#806).
#[cfg(feature = "serve")]
#[derive(Debug, Clone, clap::Args)]
pub struct LogBufferArgs {
    /// Undelivered run-log lines older than this are dropped (counted, and the
    /// run marked `partially_dropped`). Only with log shipping on. Default: 7 days.
    #[arg(
        long,
        default_value_t = 604_800,
        env = "FAUCET_SERVE_LOG_BUFFER_MAX_AGE_SECS"
    )]
    pub log_buffer_max_age_secs: u64,
    /// Upper bound on undelivered run-log bytes in the history backend; past
    /// it the oldest undelivered lines are dropped. Only with log shipping on.
    /// Default: 1 GiB.
    #[arg(
        long,
        default_value_t = 1_073_741_824,
        env = "FAUCET_SERVE_LOG_BUFFER_MAX_BYTES"
    )]
    pub log_buffer_max_bytes: u64,
    /// A link to a run's logs in the log service, shown in the console and
    /// returned by the log endpoint once the local copy aged out. Placeholders:
    /// `{run_id} {pipeline} {row} {tenant} {started_at} {ended_at}`.
    #[arg(long, value_name = "URL", env = "FAUCET_SERVE_LOG_LINK_TEMPLATE")]
    pub log_link_template: Option<String>,
    /// Emit `log_export_failed` once a run's log export has been failing this
    /// many seconds. Default: 300.
    #[arg(
        long,
        default_value_t = 300,
        env = "FAUCET_SERVE_LOG_EXPORT_NOTIFY_AFTER_SECS"
    )]
    pub log_export_notify_after_secs: u64,
}

#[cfg(feature = "serve")]
impl Default for LogBufferArgs {
    fn default() -> Self {
        Self {
            log_buffer_max_age_secs: 604_800,
            log_buffer_max_bytes: 1_073_741_824,
            log_link_template: None,
            log_export_notify_after_secs: 300,
        }
    }
}

/// Which `Host` and `Origin` headers `faucet serve` answers.
#[cfg(feature = "serve")]
#[derive(Debug, Clone, Default, clap::Args)]
pub struct RequestOriginArgs {
    /// A host name clients reach this server by. Repeatable or
    /// comma-separated; `*` accepts any. When set, a request whose `Host`
    /// names another host is refused (403). Without it the check applies
    /// only to a `--no-auth` server on loopback, which then answers
    /// `localhost`, `127.0.0.1`, `[::1]` and its listen address.
    #[arg(
        long = "allowed-host",
        value_name = "HOST",
        value_delimiter = ',',
        env = "FAUCET_SERVE_ALLOWED_HOSTS"
    )]
    pub allowed_host: Vec<String>,
    /// A browser origin (`https://app.example`) that may send state-changing
    /// requests besides this server's own and the `--cors-origin` list.
    /// Repeatable or comma-separated. Any other `Origin` on a `POST`, `PUT`,
    /// `PATCH` or `DELETE` is refused (403).
    #[arg(
        long = "allowed-origin",
        value_name = "ORIGIN",
        value_delimiter = ',',
        env = "FAUCET_SERVE_ALLOWED_ORIGINS"
    )]
    pub allowed_origin: Vec<String>,
}

/// Bounds and switches of `faucet serve` that guard against runaway
/// requests, log volume and trigger loops (#1190).
#[cfg(feature = "serve")]
#[derive(Debug, Clone, Default, clap::Args)]
pub struct LimitArgs {
    /// The most concurrent connections or fetches a single run may ask for
    /// (`concurrency` on a submit). A larger request is refused (422); a
    /// stored run above it is clamped when it executes. Default: 1024.
    #[arg(long, value_name = "N", env = "FAUCET_SERVE_MAX_RUN_CONCURRENCY")]
    pub max_run_concurrency: Option<usize>,
    /// The level per-run logs (the live tail, the durable store and OTLP
    /// shipping) are captured at: `error`, `warn`, `info`, `debug`, `trace`
    /// or `off`. Default: the server's own `--log-level`.
    #[arg(long, value_name = "LEVEL", env = "FAUCET_SERVE_RUN_LOG_LEVEL")]
    pub run_log_level: Option<String>,
    /// Refuse to start when the catalog suggests a `dataset_updated` trigger
    /// loop (a loop the triggers file declares outright is always refused).
    /// Default: warn and let the runtime chain-depth and fire-rate guards
    /// enforce.
    #[arg(long, env = "FAUCET_SERVE_REFUSE_TRIGGER_LOOPS")]
    pub refuse_trigger_loops: bool,
    /// A client has this long, from the first byte of a request head, to send
    /// all of it; a slower one is disconnected. Must be > 0. Default: 15.
    #[arg(
        long,
        value_name = "SECS",
        env = "FAUCET_SERVE_HEADER_READ_TIMEOUT_SECS"
    )]
    pub header_read_timeout_secs: Option<u64>,
    /// A request body may stall this long between reads before the request is
    /// cut (responses such as the log tail are not affected). Must be > 0.
    /// Default: 30.
    #[arg(
        long,
        value_name = "SECS",
        env = "FAUCET_SERVE_REQUEST_BODY_IDLE_TIMEOUT_SECS"
    )]
    pub request_body_idle_timeout_secs: Option<u64>,
    /// A request body must be complete this long after the request reached its
    /// handler, however steadily it trickles in (the idle timeout above only
    /// bounds the gaps). A large upload over a slow link needs more. Must be
    /// > 0. Default: 300.
    #[arg(
        long,
        value_name = "SECS",
        env = "FAUCET_SERVE_REQUEST_BODY_TOTAL_TIMEOUT_SECS"
    )]
    pub request_body_total_timeout_secs: Option<u64>,
    /// A response write may make no progress this long (the client stopped
    /// reading) before the connection is dropped. Must be > 0. Default: 30.
    #[arg(long, value_name = "SECS", env = "FAUCET_SERVE_WRITE_TIMEOUT_SECS")]
    pub write_timeout_secs: Option<u64>,
    /// Connections served at once; further ones are answered 503 and closed.
    /// Must be >= 1. Default: 4096.
    #[arg(long, value_name = "N", env = "FAUCET_SERVE_MAX_CONNECTIONS")]
    pub max_connections: Option<usize>,
    /// Connections one client address may hold at once; further ones are
    /// answered 503 and closed. 0 disables the cap. Behind a proxy every
    /// client shares the proxy's address, so leave this high or 0 there.
    /// Default: half of --max-connections.
    #[arg(long, value_name = "N", env = "FAUCET_SERVE_MAX_CONNECTIONS_PER_PEER")]
    pub max_connections_per_peer: Option<usize>,
    /// After a shutdown signal, connections still open this long after the
    /// runs drained are dropped. Default: 10.
    #[arg(
        long,
        value_name = "SECS",
        env = "FAUCET_SERVE_SHUTDOWN_CONNECTION_GRACE_SECS"
    )]
    pub shutdown_connection_grace_secs: Option<u64>,
    /// Completion callbacks this replica delivers at once. Must be >= 1.
    /// Default: 8.
    #[arg(long, value_name = "N", env = "FAUCET_SERVE_CALLBACK_CONCURRENCY")]
    pub callback_concurrency: Option<usize>,
    /// Completion callbacks delivered at once to one receiver host, counted
    /// per replica. 1 serializes deliveries to a receiver from one replica
    /// (the order is best effort: a retry or a deferral can reorder, and
    /// replicas do not coordinate). Must be >= 1. Default: 1.
    #[arg(long, value_name = "N", env = "FAUCET_SERVE_CALLBACK_HOST_CONCURRENCY")]
    pub callback_host_concurrency: Option<usize>,
}

/// Execution pools (#957): which runs this replica executes.
#[cfg(feature = "serve")]
#[derive(Debug, Clone, Default, clap::Args)]
pub struct PoolArgs {
    /// An execution pool this replica serves. Repeatable or comma-separated.
    /// A run carries one pool (the request's `pool`, else the config's
    /// `pool:`, else `default`); a clustered replica claims only runs in its
    /// pools, and a submission to a pool no live member serves is refused.
    /// Default: `default` only.
    #[arg(
        long = "pool",
        value_name = "NAME",
        value_delimiter = ',',
        env = "FAUCET_SERVE_POOLS"
    )]
    pub pool: Vec<String>,
    /// Fail a pending run whose pool no live cluster member has served for
    /// this many seconds (error `pool_unavailable`). Unset: such runs stay
    /// pending until a replica of their pool returns. Must be > 0.
    #[arg(long, value_name = "SECS")]
    pub pool_wait_timeout_secs: Option<u64>,
}

/// The reference policy for configs a client submits to `faucet serve`
/// (#881). Anything not listed is refused; templates and the triggers file
/// are not restricted.
#[cfg(feature = "serve")]
#[derive(Debug, Clone, Default, clap::Args)]
pub struct ReferenceArgs {
    /// Directory a submitted config may read or write local files under
    /// (connector paths and `${file:}`). Repeatable. Default: the server's
    /// working directory and the system temp directory.
    #[arg(long = "allow-path-root", value_name = "DIR")]
    pub allow_path_root: Vec<PathBuf>,
    /// URL scheme a submitted config may connect with (`https`, `postgres`,
    /// …). Repeatable or comma-separated. Default: any scheme.
    #[arg(
        long = "allow-url-scheme",
        value_name = "SCHEME",
        value_delimiter = ','
    )]
    pub allow_url_scheme: Vec<String>,
    /// Host a submitted config may connect to (`api.example.com`,
    /// `*.example.com`). Repeatable or comma-separated. Default: any host
    /// except link-local and cloud-metadata addresses, which are reachable
    /// only when named here.
    #[arg(long = "allow-url-host", value_name = "HOST", value_delimiter = ',')]
    pub allow_url_host: Vec<String>,
    /// Environment variable a submitted config may read through `${env:}` /
    /// `${secret:}` (`NAME`, or `PREFIX*`). Repeatable or comma-separated.
    /// Default: none. The server's own credential variables are never
    /// readable.
    #[arg(long = "allow-env", value_name = "NAME", value_delimiter = ',')]
    pub allow_env: Vec<String>,
    /// Secret-manager scheme a submitted config may resolve with the
    /// server's credentials (`vault`, `aws-sm`, `gcp-sm`, `azure-kv`).
    /// Repeatable or comma-separated. Default: none.
    #[arg(
        long = "allow-secret-scheme",
        value_name = "SCHEME",
        value_delimiter = ','
    )]
    pub allow_secret_scheme: Vec<String>,
    /// Confine the local paths of a config submitted for a tenant to
    /// `<DIR>/<tenant id>`. Default: `<data dir>/tenants` (`$FAUCET_DATA_DIR`,
    /// else `~/.faucet`), so a tenant never shares a directory with another
    /// tenant or with the server's working and temp directories.
    #[arg(long = "tenant-path-root", value_name = "DIR")]
    pub tenant_path_root: Option<PathBuf>,
    /// Host or CIDR network (`10.1.0.0/16`) that a tenant's runs may reach
    /// although it is loopback or private. Repeatable or comma-separated;
    /// exact hosts and CIDR networks only, no wildcards. Default: none — a
    /// tenant's config cannot reach the network the server runs in. Separate
    /// from `--allow-url-host`, which lists hosts for every submitted config.
    #[arg(
        long = "tenant-allow-internal-host",
        value_name = "HOST|CIDR",
        value_delimiter = ',',
        env = "FAUCET_SERVE_TENANT_ALLOW_INTERNAL_HOST"
    )]
    pub tenant_allow_internal_host: Vec<String>,
    /// Let a submitted config turn off certificate or host-key verification
    /// (`insecure_skip_verify`, `trust_server_certificate`, an SFTP
    /// `known_hosts: {mode: insecure}`, …). Default: refused. Never for a
    /// tenant.
    #[arg(long = "allow-unverified-tls")]
    pub allow_unverified_tls: bool,
    /// Let a submitted config authenticate with the server's own identity:
    /// its environment, instance or workload role (IRSA, workload identity,
    /// managed identity), application-default credentials, local credential
    /// files, OS authentication. Default: refused. Never for a tenant.
    #[arg(
        long = "allow-host-credentials",
        env = "FAUCET_SERVE_ALLOW_HOST_CREDENTIALS"
    )]
    pub allow_host_credentials: bool,
    /// Where a submitted config may open a listener (a `webhook` source's
    /// `listen_addr`, any field annotated `x-faucet-resource: listen`):
    /// `ADDR:PORT` or `ADDR:FIRST-LAST`, an IPv6 address in brackets
    /// (`[::]` also covers `0.0.0.0`). Repeatable or comma-separated.
    /// Default: `127.0.0.1:29100-29199,[::1]:29100-29199`; `none` allows no
    /// listener. Never for a tenant.
    #[arg(
        long = "allow-listen",
        value_name = "ADDR:PORTS",
        value_delimiter = ',',
        env = "FAUCET_SERVE_ALLOW_LISTEN"
    )]
    pub allow_listen: Vec<String>,
    /// Trust the sink `attributes` of submitted configs (and of template
    /// sinks a caller's param values choose) for data-flow policy, as if the
    /// operator wrote them. Default: untrusted — such attributes never
    /// satisfy a policy `require` rule, and every `when.sink`-scoped rule
    /// applies to such a sink. Only for a server whose every caller is the
    /// policy owner.
    #[arg(
        long = "policy-trust-caller-attributes",
        env = "FAUCET_SERVE_POLICY_TRUST_CALLER_ATTRIBUTES"
    )]
    pub policy_trust_caller_attributes: bool,
}

/// `faucet serve` arguments.
#[cfg(feature = "serve")]
#[derive(Debug, Clone, Parser)]
pub struct ServeArgs {
    /// Bind address. Defaults to loopback; set 0.0.0.0:PORT to expose externally.
    #[arg(long, env = "FAUCET_SERVE_LISTEN", default_value = "127.0.0.1:8080")]
    pub listen: String,
    /// Bearer token required on /v1/* requests. Prefer the env var (avoids `ps` leakage).
    #[arg(
        long,
        env = "FAUCET_SERVE_AUTH_TOKEN",
        hide_env_values = true,
        conflicts_with = "no_auth"
    )]
    pub auth_token: Option<String>,
    /// Explicitly disable authentication. Required if no token is set, so an
    /// unauthenticated server is never accidental.
    #[arg(long)]
    pub no_auth: bool,
    /// With `--no-auth`, allow listening on a non-loopback address. Without
    /// it an unauthenticated server refuses to bind anything but loopback,
    /// because anyone who can reach the port can run pipelines.
    #[arg(long, env = "FAUCET_SERVE_ALLOW_UNAUTHENTICATED_NETWORK")]
    pub allow_unauthenticated_network: bool,
    /// Path to an RBAC auth config (YAML/JSON) defining principals — each a
    /// `{ name, token, role }` where role is `viewer` / `operator` / `admin`.
    /// Enables role-based access control + an audit log. Mutually exclusive with
    /// `--auth-token` / `--no-auth`.
    #[arg(long, conflicts_with_all = ["auth_token", "no_auth"])]
    pub auth_config: Option<std::path::PathBuf>,
    /// Bearer token granting the **read-only** `viewer` role (#608). The
    /// ergonomic form of an `--auth-config` with one `viewer` principal: hand
    /// this to dashboards and people who must never be able to change
    /// anything. Any subset of the three token flags may be set; together they
    /// synthesize an in-memory RBAC config. Prefer the env var over the flag
    /// (a flag value is visible in `ps`).
    #[arg(
        long,
        env = "FAUCET_SERVE_READ_TOKEN",
        hide_env_values = true,
        conflicts_with_all = ["auth_token", "no_auth", "auth_config"]
    )]
    pub read_token: Option<String>,
    /// Bearer token granting the `operator` role (#608): everything a viewer
    /// can do, plus submitting/cancelling runs, firing triggers, and
    /// registering or launching templates — but **not** the audit log.
    #[arg(
        long,
        env = "FAUCET_SERVE_WRITE_TOKEN",
        hide_env_values = true,
        conflicts_with_all = ["auth_token", "no_auth", "auth_config"]
    )]
    pub write_token: Option<String>,
    /// Bearer token granting the `admin` role (#608): everything, including the
    /// audit log and any route not explicitly classified (which stays
    /// admin-only by design).
    #[arg(
        long,
        env = "FAUCET_SERVE_ADMIN_TOKEN",
        hide_env_values = true,
        conflicts_with_all = ["auth_token", "no_auth", "auth_config"]
    )]
    pub admin_token: Option<String>,
    /// Max pipeline runs executing at once. Default: min(16, cpu count).
    #[arg(long)]
    pub max_concurrent_runs: Option<usize>,
    /// Max queued (not-yet-running) runs before POST /v1/runs returns 429.
    /// Default: 8 × max-concurrent-runs.
    #[arg(long)]
    pub max_queued_runs: Option<usize>,
    /// Workspace-default config merged under every submitted run.
    #[arg(long)]
    pub default_config: Option<std::path::PathBuf>,
    /// Run-history backend: omitted = a SQLite file, $FAUCET_DATA_DIR/history.db
    /// (~/.faucet/history.db); `sqlite:<path>`; `postgres://…`; `memory` keeps
    /// nothing across a restart. Prefer the env var for a URL with a password
    /// (keeps it out of `ps`).
    #[arg(long, env = "FAUCET_SERVE_HISTORY", hide_env_values = true)]
    pub history: Option<String>,
    /// CORS allow-list origin (repeatable). Omitted = CORS disabled.
    #[arg(long)]
    pub cors_origin: Vec<String>,
    /// Max POST /v1/runs body size in bytes (413 on exceed).
    #[arg(long, default_value_t = 1_048_576)]
    pub body_limit_bytes: usize,
    /// SIGTERM/SIGINT drain window in seconds.
    #[arg(long, default_value_t = 60)]
    pub shutdown_grace_secs: u64,
    /// After the drain window, how long shutdown still waits for rollback,
    /// verify-repair and DLQ-replay operations that run inside a request (they
    /// have no cancel signal and must finish their rewind). Raise it together
    /// with the Helm `terminationGracePeriodSeconds`.
    #[arg(long, default_value_t = 30)]
    pub shutdown_inline_grace_secs: u64,
    /// Retain terminal run records this long (seconds).
    #[arg(long, default_value_t = 604_800)]
    pub retain_terminal_runs_secs: u64,
    /// Idempotency-key replay window (seconds).
    #[arg(long, default_value_t = 86_400)]
    pub idempotency_retention_secs: u64,
    /// How long persisted run logs are kept (seconds, #529), independent of run
    /// records. With log shipping on (`export: [logs]` in `--otel-config`,
    /// #806) this is how long lines are kept *after delivery*; undelivered
    /// lines are kept until delivered, bounded by `--log-buffer-max-age-secs`
    /// and `--log-buffer-max-bytes`. Requires a persistent `--history` backend
    /// unless shipping is on; `0` disables durable log persistence (ephemeral
    /// SSE only). Default (`auto`): 24 hours with log shipping on, 7 days
    /// otherwise.
    #[arg(
        long,
        default_value = "auto",
        value_parser = parse_log_retention,
        env = "FAUCET_SERVE_LOG_RETENTION_SECS"
    )]
    pub log_retention_secs: u64,
    /// Per-run cap on persisted log lines (#529). Past it a truncation marker is
    /// recorded and further lines are dropped.
    #[arg(long, default_value_t = 100_000)]
    pub log_max_lines_per_run: usize,
    #[command(flatten)]
    pub log_buffer: LogBufferArgs,
    /// How long the **local files** a run's sinks wrote (jsonl / csv / parquet)
    /// are kept before the retention GC reclaims them, in days (#587). `0`
    /// disables the automatic sweep — outputs are still tracked and can be
    /// cleaned on demand from the Datasets page or `faucet cleanup`. A pipeline's
    /// `local_outputs.retention_days` overrides this per pipeline. Default: 7
    /// days.
    ///
    /// The GC only ever deletes files faucet recorded as its own sink outputs —
    /// never a glob or a directory, and never a file it merely appended to.
    #[arg(
        long,
        env = "FAUCET_LOCAL_SINK_OUTPUT_RETENTION_DAYS",
        default_value_t = crate::local_outputs::DEFAULT_RETENTION_DAYS
    )]
    pub local_output_retention_days: u32,
    /// Never delete a local sink output touched within this many seconds (#587) —
    /// the guard against unlinking a file a run is still writing, including a run
    /// the ledger has not recorded yet. Raise it above the longest expected gap
    /// between a slow source's pages; `0` disables it. Default: 60.
    #[arg(
        long,
        env = "FAUCET_LOCAL_SINK_OUTPUT_IN_FLIGHT_GRACE_SECS",
        default_value_t = 60
    )]
    pub local_output_in_flight_grace_secs: u64,
    /// Serve **dataset previews** of the local files this server's sinks wrote
    /// — read the first N rows of a tracked jsonl / csv / parquet output back
    /// into the console's Datasets page (#586).
    ///
    /// Off by default, and deliberately so: it returns the *contents* of files
    /// on the server's disk over HTTP. It is a local-testing convenience, not
    /// something a normally-exposed `serve` should offer. Only paths the
    /// local-output ledger recorded as faucet's own sink outputs can ever be
    /// read — never a path from the request.
    #[arg(long, env = "FAUCET_SERVE_PREVIEW_LOCAL_OUTPUTS")]
    pub preview_local_outputs: bool,
    /// Rows a preview loads when the request omits `row_count_to_load` (#586) —
    /// the *soft* cap. `0` = the whole dataset by default. Bounded by
    /// `--preview-max-rows`.
    #[arg(
        long,
        env = "FAUCET_SERVE_PREVIEW_DEFAULT_ROWS",
        default_value_t = crate::serve::preview::DEFAULT_PREVIEW_ROWS
    )]
    pub preview_default_rows: usize,
    /// Ceiling on the rows one preview request may load (#586) — the *hard* cap.
    /// A larger `row_count_to_load` is clamped to it, never honoured.
    ///
    /// `0` lifts the ceiling, which is what makes `row_count_to_load=all`
    /// actually load an entire dataset. Do that only where reading a whole output
    /// file into one HTTP response is acceptable — the read is still bounded by a
    /// response-size budget and a deadline, and a dataset that exceeds either
    /// comes back as a partial answer that says so.
    #[arg(
        long,
        env = "FAUCET_SERVE_PREVIEW_MAX_ROWS",
        default_value_t = crate::serve::preview::MAX_PREVIEW_ROWS
    )]
    pub preview_max_rows: usize,
    /// Run-ownership lease TTL in seconds (multi-instance orphan fencing). A run
    /// is owned by the instance executing it and its lease is heartbeated at
    /// ~⅓ of this interval; only a run whose lease has expired (owner presumed
    /// dead) is recovered as failed. Make this comfortably larger than expected
    /// GC/IO stalls so a healthy-but-slow instance is never falsely reclaimed.
    /// Only relevant with a persistent (postgres/sqlite) history backend.
    #[arg(long, default_value_t = 30)]
    pub lease_ttl_secs: u64,
    /// Drop counter and histogram series not updated for this many seconds
    /// from `/metrics` until they are emitted again (gauges never expire).
    /// Bounds the memory and scrape size of a long-running server. `0` keeps
    /// every series.
    #[arg(
        long,
        env = "FAUCET_SERVE_METRICS_IDLE_TIMEOUT_SECS",
        default_value_t = 86_400
    )]
    pub metrics_idle_timeout_secs: u64,
    /// Per-probe timeout for `doctor_first` preflight (seconds).
    #[arg(long, default_value_t = 10)]
    pub probe_timeout_secs: u64,
    /// Path to a `.env` file loaded for the server's own startup interpolation.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<std::path::PathBuf>,
    /// Skip auto-loading `.env` from cwd at startup.
    #[arg(long)]
    pub no_env_file: bool,
    /// Disable serving the embedded web console (only meaningful in a build that
    /// includes the `serve-ui` feature; the API is unaffected).
    #[arg(long)]
    pub no_ui: bool,
    /// Enable clustered execution: run a claim loop that pulls Pending runs from
    /// the shared history DB so N instances pull-balance and fail over. Requires
    /// a postgres/sqlite --history backend.
    #[arg(long)]
    pub cluster: bool,
    /// Claim-loop poll interval (seconds) in cluster mode. Also the
    /// cross-instance cancel-propagation lag. Must be > 0.
    #[arg(long, default_value_t = 2)]
    pub cluster_poll_secs: u64,
    /// Max failover re-runs of an orphaned run before it is marked Failed
    /// (poison). Must be > 0.
    #[arg(long, default_value_t = 3)]
    pub cluster_max_attempts: u32,
    /// Path to a triggers file (YAML/JSON) defining event-driven pipeline
    /// triggers (object-arrival / webhook / queue-depth). Requires a build with
    /// the `triggers` feature. See `faucet schema triggers`. Cron schedules
    /// are `--schedules`.
    #[arg(long)]
    pub triggers: Option<std::path::PathBuf>,
    #[command(flatten)]
    pub schedules: ServeScheduleArgs,
    #[command(flatten)]
    pub feeds: ServeFeedArgs,
    /// Path to a template-sync file (YAML/JSON) listing remote origins to pull
    /// pipeline templates from (GitHub / S3 / GCS / Azure Blob). Pulled on
    /// start, on `POST /v1/templates/sync`, and on each origin's
    /// `interval_secs`. Requires a build with the `templates-sync` feature.
    /// See `faucet schema templates-sync`.
    #[arg(long)]
    pub templates_sync: Option<std::path::PathBuf>,
    /// Data-flow policy file (#702) every submission is checked against
    /// before it is queued (a violation is a 422 + a `policy.denied` audit
    /// entry) and merged into each run for the runtime backstop. Requires a
    /// build with the `policy` feature.
    #[arg(long, value_name = "PATH")]
    pub policy: Option<std::path::PathBuf>,
    /// Where the policy lives (#1043). `server` (default): the newest approved
    /// version in the run-history store is in force and a `--policy` file
    /// only seeds an empty store. `file`: the `--policy` file is in force,
    /// re-read on every start, and the console shows it read-only.
    #[arg(long, value_enum, default_value_t = crate::serve::config::PolicyStore::Server)]
    pub policy_store: crate::serve::config::PolicyStore,
    /// OTLP export for the server (a YAML/JSON file in the shape of a
    /// pipeline config's `observability.otel` block): traces of every run and
    /// request, and — with `export: [metrics]` — the metrics `/metrics` serves.
    /// Requires a build with the `otel` feature.
    #[arg(long, value_name = "PATH", env = "FAUCET_SERVE_OTEL_CONFIG")]
    pub otel_config: Option<std::path::PathBuf>,
    /// Require an approved change request (#703) before these kinds of
    /// actions happen: `run` (`POST /v1/runs` and template triggers answer
    /// with a pending change request instead of a run; backfills are
    /// refused), `template_register`, `template_launch`, `template_delete`,
    /// `template_deprecate` (the last two are also gated by
    /// `template_launch`), `schedule`, `feed` (creating, editing or deleting
    /// a feed or one of its deliveries; under `run`, a feed change that adds
    /// or edits a delivery is gated too). Repeatable or comma-separated. Who
    /// may approve is the `approvals:` block of `--auth-config`.
    #[arg(long = "require-approval", value_name = "KIND")]
    pub require_approval: Vec<String>,
    /// How long a pending change request stays approvable (seconds) when the
    /// `--auth-config` `approvals.expire_secs` does not say. Default 24h.
    #[arg(long, default_value_t = 86_400)]
    pub approval_expiry_secs: u64,
    /// Key that seals secrets at rest (AES-256-GCM): tenant connection
    /// credentials (#709) and, on a `--cluster` server, the `secret: true`
    /// param values of a template trigger (#956). At least 32 bytes of random
    /// key material; every cluster member needs the same key. Prefer the env
    /// var (avoids `ps` leakage). Without it the server refuses to store or
    /// open tenant connections, and a clustered server refuses template
    /// triggers that supply a `secret: true` param.
    #[arg(long, env = "FAUCET_VAULT_KEY", hide_env_values = true)]
    pub vault_key: Option<String>,
    /// A previous vault key, tried when opening credentials sealed before a
    /// rotation (never used to seal). Repeatable; the env var takes a
    /// comma-separated list and keeps the keys out of the process arguments.
    #[arg(
        long = "vault-previous-key",
        value_name = "KEY",
        env = "FAUCET_VAULT_PREVIOUS_KEYS",
        value_delimiter = ',',
        hide_env_values = true
    )]
    pub vault_previous_key: Vec<String>,
    /// Hosted OAuth connect providers (#709): a YAML/JSON file of
    /// authorization-code providers tenants can connect through.
    #[arg(long, value_name = "PATH")]
    pub connect_providers: Option<PathBuf>,
    /// Let a config submitted over HTTP or MCP use connectors that run a
    /// program on this host (`singer`). Off by default: such a config would run
    /// any executable with the server's environment. Configs submitted for a
    /// tenant are refused regardless; registered templates are always allowed.
    #[arg(long)]
    pub allow_subprocess_connectors: bool,
    /// Base URL of a Grafana that has faucet's dashboards imported
    /// (`observability/grafana/`). The console's Overview page links each
    /// section to the matching dashboard, over the same time range.
    #[arg(long, value_name = "URL", env = "FAUCET_SERVE_GRAFANA_URL")]
    pub grafana_url: Option<String>,
    /// What a config submitted over HTTP or MCP may reach (#881): the
    /// `--allow-*` reference-policy flags.
    #[command(flatten)]
    pub references: ReferenceArgs,
    /// Execution pools (`--pool`, `--pool-wait-timeout-secs`, #957).
    #[command(flatten)]
    pub pools: PoolArgs,
    /// Request bounds, per-run log level and trigger-loop switch (#1190).
    #[command(flatten)]
    pub limits: LimitArgs,
    /// Restrict per-run completion callbacks (`callback` on a submit) to these
    /// hosts. Repeatable. When unset, any host is permitted **except**
    /// link-local / cloud-metadata addresses, which are always refused unless
    /// named here. See the HTTP API reference for the egress posture.
    #[arg(long = "callback-allow-host")]
    pub callback_allow_host: Vec<String>,
    /// `--allowed-host` / `--allowed-origin`.
    #[command(flatten)]
    pub origins: RequestOriginArgs,
    /// Mount the MCP (Model Context Protocol) endpoint at `/mcp`, exposing
    /// faucet as agent tool calls. Effective only in a build with the `mcp`
    /// feature; the endpoint inherits serve's bearer-auth + RBAC + audit.
    #[arg(long)]
    pub mcp: bool,
    /// Allow the MCP endpoint's *mutating* tools (`run_pipeline`). Off by
    /// default: only read-only tools are exposed. A caller still needs the
    /// `RunWrite` RBAC scope. Only meaningful together with `--mcp`.
    #[arg(long)]
    pub mcp_allow_mutations: bool,
}

/// `faucet mcp` arguments — run an MCP server over stdio (#420).
#[cfg(feature = "mcp")]
#[derive(Debug, Clone, Parser)]
pub struct McpArgs {
    /// Allow mutating tools (`run_pipeline`) and trust the client's configs.
    /// Off by default — only read-only tools (list / schema / scaffold /
    /// validate / preview) are exposed, and configs are screened like a body
    /// submitted to `faucet serve` (no subprocess connectors, `${env:}` /
    /// `${file:}` / secret directives or local paths). Enable only for a
    /// trusted local agent.
    #[arg(long)]
    pub allow_mutations: bool,
    /// Optional `.env` file to load before starting (for `${env:…}` in configs
    /// passed to `validate`/`preview`/`run_pipeline`).
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<std::path::PathBuf>,
    /// Skip auto-loading `.env` from cwd at startup.
    #[arg(long)]
    pub no_env_file: bool,
    /// Pipeline-template registry to expose (#444): `sqlite:<path>`, a
    /// `postgres://…` URL, or `memory`. Enables the `list_templates` /
    /// `get_template` tools (plus `register_template` / `run_template` with
    /// `--allow-mutations`). Omitted = no template tools are advertised.
    #[cfg(feature = "templates")]
    #[arg(long, env = "FAUCET_TEMPLATE_STORE", hide_env_values = true)]
    pub template_store: Option<String>,
}

/// `faucet run` arguments.
///
/// `Default` is derived so callers that execute an already-loaded config through
/// `commands::run::execute` (notably `faucet template run`) can build a
/// plain-run argument set without restating every flag.
#[derive(Debug, Parser, Default)]
pub struct RunArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config.
    /// If omitted (and `--from-env` is not set), auto-discover
    /// `faucet.yaml` / `faucet.yml` / `faucet.json` in the current directory.
    /// Mutually exclusive with `--from-env`.
    #[arg(conflicts_with = "from_env")]
    pub config: Option<PathBuf>,
    /// Build the pipeline entirely from `FAUCET_*` environment variables —
    /// no YAML required. See `cli/README.md` for the variable schema.
    #[arg(long)]
    pub from_env: bool,
    /// Path to a `.env` file to load before reading variables. Works in both
    /// YAML mode (for `${env:VAR}` interpolation) and `--from-env` mode.
    /// When omitted, `.env` in the current directory is auto-loaded if present.
    /// Existing process-env values always win over file-supplied ones.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from the current directory.
    #[arg(long)]
    pub no_env_file: bool,
    /// Stop after fetching from the source — write nothing to the sink.
    #[arg(long)]
    pub dry_run: bool,
    /// Start even though another process holds a row's live run lease. Two
    /// runs of one row start from the same bookmark and race it, so use this
    /// only when that run is known to be gone (a lease also expires on its own
    /// a minute after its run stops renewing it).
    #[arg(long)]
    pub force: bool,
    /// Stop after writing this many records to the sink. Default: unlimited.
    /// A `write_mode: overwrite` destination is left unchanged (the sample is
    /// discarded).
    #[arg(long)]
    pub limit: Option<usize>,
    /// Override the state-store directory (file backend only).
    #[arg(long)]
    pub state_path: Option<PathBuf>,
    /// Override this run's **connector** concurrency — how many concurrent
    /// connections/fetches the source and sink may use — whatever the config
    /// says. Maps onto whichever knob the connector declares
    /// (`max_connections` / `request_concurrency` / `partition_concurrency` / `shard_concurrency` /
    /// `concurrency`); a connector with none ignores it. Does not change
    /// matrix parallelism (`execution.max_concurrent`). Must be > 0.
    #[arg(long, value_name = "N")]
    pub concurrency: Option<usize>,
    /// Override the `${now.*}` interpolation clock (RFC3339 like
    /// `2026-01-31T00:00:00Z`, or a date `2026-01-31`). Default: process start (UTC).
    /// Use for backfills.
    #[arg(long)]
    pub clock: Option<String>,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    /// Not applicable in `--from-env` mode (no config file to compose).
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Evaluate this data-flow policy file (#702) on top of the config's own
    /// `policy:` block: classifications label columns, rules say which sinks
    /// a labelled column may reach. Violations are reported and refuse a run.
    #[arg(long, value_name = "PATH")]
    pub policy: Option<PathBuf>,
    /// Run budget (#703): refuse the page that would take an invocation past
    /// this many records written (the stricter of this and the config's
    /// `budget.max_records` applies).
    #[arg(long, value_name = "N")]
    pub max_records: Option<u64>,
    /// Run budget: refuse the page that would take an invocation past this
    /// many estimated bytes written.
    #[arg(long, value_name = "BYTES")]
    pub max_bytes: Option<u64>,
    /// Run budget: cancel an invocation (cooperatively, at its next page
    /// boundary) once it has run this long.
    #[arg(long, value_name = "SECS")]
    pub max_duration_secs: Option<u64>,
    /// Run budget: only these sink templates / connector kinds may be written
    /// to (repeatable). Checked before anything runs.
    #[arg(long = "allowed-sink", value_name = "SINK")]
    pub allowed_sinks: Vec<String>,
    /// Show a live full-screen terminal UI (per-invocation throughput, errors,
    /// DLQ counts, bookmark age) while the pipeline runs. Requires a binary
    /// built with the `cli-tui` feature and a real terminal on stdout —
    /// on a non-TTY (CI, pipes) the run proceeds normally with a notice.
    /// Press `q` to cancel cooperatively (in-flight work flushes at the next
    /// page boundary).
    #[arg(long)]
    pub tui: bool,

    /// Suppress the inline live progress line (records in/out, rows/s, pages,
    /// elapsed) that `faucet run` shows on an interactive terminal. The
    /// progress line is already auto-disabled on a non-TTY stdout (CI, pipes)
    /// and when `--tui` is used; `--quiet` turns it off explicitly, keeping
    /// only the periodic log output.
    #[arg(long)]
    pub quiet: bool,

    /// Format for the end-of-run summary: `text` (default, human — written to
    /// **stderr** so stdout stays clean for the sink), `json` (a single
    /// machine-readable document on **stdout**), or `ndjson` (one JSON object
    /// per matrix row on **stdout**). With `json`/`ndjson`, stdout carries only
    /// the summary — logs stay on stderr — so `faucet run` is scriptable.
    #[arg(long, value_enum, default_value_t = RunOutput::Text)]
    pub output: RunOutput,

    /// Supply a value for a `params:` entry declared by the config (#444):
    /// `--param tenant_id=acme`, or bare `--param api_token` to read it from
    /// `$API_TOKEN` (the name upper-cased). Repeatable. Values are coerced to the declared
    /// type, so `--param page=50` satisfies a `type: int` param. A param with a
    /// `default` needs no flag; a `required` one errors when unsupplied.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,

    /// Override an environment variable for this run's `${env:VAR}` resolution
    /// only (#444): `--param-env REGION=eu` sets it, bare `--param-env TOKEN`
    /// takes the value from the caller's environment. Repeatable. The process
    /// environment is not modified.
    #[arg(long = "param-env", value_name = "NAME[=VALUE]")]
    pub param_env: Vec<String>,

    /// Runtime matrix-row selection (`--select`/`--only`/`--skip`/`--status`/
    /// `--tag`/`--include-parents`).
    #[command(flatten)]
    pub selection: SelectionArgs,

    /// Template Hub (#571): compose this `source-template` (path or hub id)
    /// with `--sink` instead of loading a config file.
    #[arg(long, requires = "sink", conflicts_with_all = ["config", "from_env"])]
    pub source: Option<String>,
    /// Template Hub: the `sink-template` (path or hub id) to compose with `--source`.
    #[arg(long, requires = "source")]
    pub sink: Option<String>,
    /// Deployment overlay (#679): a `kind: deployment` file, or an id under
    /// `<hub>/deployments/`, applied over the pairing — `state:`, `dlq:`,
    /// `notifications:`, `sla:` and other operational blocks.
    #[arg(long, requires = "source")]
    pub overlay: Option<String>,
    /// Hub catalog for `--source` / `--sink` ids: a directory,
    /// `github:owner/repo[@ref][/path]`, or a GitHub URL. Repeat it (or
    /// separate with commas) to search several hubs in order. Default:
    /// `$FAUCET_HUB`, else `./hub` when it exists, else the public hub
    /// `github:faucet-hq/template-hub`.
    #[arg(long, env = "FAUCET_HUB", value_delimiter = ',')]
    pub hub: Vec<String>,
    /// Hub for `--source` only (e.g. a private catalog); overrides `--hub` for it.
    #[arg(long)]
    pub source_hub: Option<String>,
    /// Hub for `--sink` only; overrides `--hub` for it.
    #[arg(long)]
    pub sink_hub: Option<String>,
    /// Hub for `--overlay` only; overrides `--hub` for it.
    #[arg(long)]
    pub overlay_hub: Option<String>,
    /// Trust hub templates from this owner (or this exact template id) to
    /// read the environment, files and secrets on this machine, the other
    /// template's config and to run a program. Templates outside `faucet-hq`
    /// are refused when they do, unless trusted; the owner is the template's
    /// namespace directory. `--trust '*'` trusts every one. Repeatable.
    #[arg(long = "trust", value_name = "OWNER|ID")]
    pub trust: Vec<String>,
}

/// Format for `faucet run`'s end-of-run summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum RunOutput {
    /// Human-readable one-line summary (default).
    #[default]
    Text,
    /// A single machine-readable JSON document with per-row + total stats.
    Json,
    /// One JSON object per matrix row (newline-delimited) for streaming consumers.
    Ndjson,
}

/// `faucet backfill` arguments.
#[derive(Debug, Parser)]
pub struct BackfillArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config. If omitted,
    /// auto-discover `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// Window start (inclusive): RFC3339 (`2026-06-01T00:00:00Z`) or a date
    /// (`2026-06-01`, midnight in --timezone). Requires --to.
    #[arg(long, requires = "to", conflicts_with = "from_bookmark")]
    pub from: Option<String>,
    /// Window end (exclusive): RFC3339 or a date.
    #[arg(long, requires = "from", conflicts_with = "from_bookmark")]
    pub to: Option<String>,
    /// Chunk the range into windows of this duration (`45s`, `30m`, `6h`,
    /// `1d`, `1w`) so each chunk is an independent, resumable unit. Defaults
    /// to the config's `backfill.window`; omitted = one unit for the whole
    /// range.
    #[arg(long)]
    pub window: Option<String>,
    /// Replay from this explicit bookmark value instead of a wall-clock
    /// range (seeded into the backfill's scoped state key; the source's own
    /// incremental logic reads forward from it). JSON or a bare string.
    #[arg(long)]
    pub from_bookmark: Option<String>,
    /// Upper bookmark bound: records whose --bookmark-field orders after
    /// this value are dropped before the sink.
    #[arg(long, requires_all = ["from_bookmark", "bookmark_field"])]
    pub to_bookmark: Option<String>,
    /// Record field the --to-bookmark bound applies to.
    #[arg(long)]
    pub bookmark_field: Option<String>,
    /// Max concurrently-running window units. Defaults to the config's
    /// `backfill.concurrency`, else 1 (sequential).
    #[arg(long)]
    pub concurrency: Option<usize>,
    /// IANA timezone for date boundaries and `${now.*}` rendering. Defaults
    /// to the config's `backfill.timezone`, else UTC.
    #[arg(long)]
    pub timezone: Option<String>,
    /// Root row of the config to backfill. Defaults to the only root.
    #[arg(long)]
    pub row: Option<String>,
    /// Redirect writes to this named sink template under `pipeline.sinks`
    /// (backfill into a staging table first).
    #[arg(long)]
    pub into: Option<String>,
    /// Print the planned units without running anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Continue a previously-interrupted backfill of the same range: skip
    /// units already done, re-run failed and pending ones.
    #[arg(long, conflicts_with = "restart")]
    pub resume: bool,
    /// Discard a previous progress marker for this range and start over.
    #[arg(long)]
    pub restart: bool,
    /// Emit a machine-readable JSON report instead of the human summary.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    /// Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet replicate` arguments.
#[derive(Debug, Parser)]
#[command(args_conflicts_with_subcommands = true)]
pub struct ReplicateArgs {
    /// `status` — show the mirror's per-table state instead of running it.
    #[command(subcommand)]
    pub action: Option<MirrorAction>,
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config with a
    /// `replication:` block. If omitted, auto-discover
    /// `faucet.yaml` / `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet mirror <action>`.
#[derive(Debug, Subcommand)]
pub enum MirrorAction {
    /// Per-table phase, snapshot progress, change counts, committed position,
    /// lag and last error, read from the mirror's state store (#731).
    Status(MirrorStatusArgs),
}

/// `faucet mirror status` arguments.
#[derive(Debug, Parser)]
pub struct MirrorStatusArgs {
    /// Path to the mirror's config. If omitted, auto-discover
    /// `faucet.yaml` / `.yml` / `.json` in cwd.
    pub config: Option<PathBuf>,
    /// Emit the status as JSON.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet discover` arguments.
#[derive(Debug, Parser)]
pub struct DiscoverArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config whose source
    /// points at the system to introspect. If omitted, auto-discover
    /// `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// Which source template to introspect (an entry under `pipeline.sources`).
    /// Defaults to `default` (the legacy singular `pipeline.source`).
    #[arg(long)]
    pub source: Option<String>,
    /// Sink template each generated matrix row should target (an entry under
    /// `pipeline.sinks`). Needed when the config selects a named sink (see
    /// `cli/examples/discovery_matrix.yaml`); omit for a single default sink.
    #[arg(long)]
    pub sink: Option<String>,
    /// Only include datasets whose name matches this `*`-wildcard pattern
    /// (repeatable; no patterns = include everything).
    #[arg(long)]
    pub include: Vec<String>,
    /// Exclude datasets whose name matches this `*`-wildcard pattern
    /// (repeatable; applied after --include).
    #[arg(long)]
    pub exclude: Vec<String>,
    /// Write the generated config to this file instead of stdout.
    #[arg(long, short = 'o')]
    pub output: Option<PathBuf>,
    /// Overwrite the --output file if it already exists.
    #[arg(long)]
    pub force: bool,
    /// Emit the discovered datasets as machine-readable JSON instead of a
    /// generated config.
    #[arg(long)]
    pub json: bool,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block.
    /// Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    #[command(flatten)]
    pub params: ParamArgs,
}

/// `faucet validate` arguments.
#[derive(Debug, Parser)]
pub struct ValidateArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config. If omitted,
    /// auto-discover `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Validate grammar and structure only — skip fetching from secrets
    /// managers (no network / credentials needed).
    #[arg(long)]
    pub no_secrets: bool,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Evaluate this data-flow policy file (#702) on top of the config's own
    /// `policy:` block: classifications label columns, rules say which sinks
    /// a labelled column may reach. Violations are reported and refuse a run.
    #[arg(long, value_name = "PATH")]
    pub policy: Option<PathBuf>,
    /// Print the fully-composed config (after extends/!include/profile, before
    /// `${...}` interpolation) and exit. For debugging composition precedence.
    /// `--no-secrets` is redundant here (no interpolation or secret fetch occurs).
    #[arg(long)]
    pub show_composed: bool,

    /// Supply a value for a declared `params:` entry (#444), e.g.
    /// `--param tenant_id=acme`, or bare `--param api_token` to read it from
    /// `$API_TOKEN` (the name upper-cased). Repeatable. Without any `--param`, a `required`
    /// param is validated against a type-shaped placeholder — so a
    /// parameterized config validates in CI without inventing real values.
    /// Passing at least one `--param` switches to strict binding, checking that
    /// every required param is supplied and every value has the declared type.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,

    /// Override an environment variable for this validation only:
    /// `--param-env REGION=eu`, or bare `--param-env TOKEN` to take it from the
    /// caller's environment. Repeatable.
    #[arg(long = "param-env", value_name = "NAME[=VALUE]")]
    pub param_env: Vec<String>,

    /// Runtime matrix-row selection — `validate` reports each row's resolved
    /// status/tags and whether the selection would run or skip it.
    #[command(flatten)]
    pub selection: SelectionArgs,

    /// Emit a structured JSON validation summary instead of the prose report,
    /// so CI can assert on it programmatically. Suppresses the human lines.
    #[arg(long)]
    pub json: bool,

    /// Validate a `faucet serve --schedules` file instead of a pipeline config:
    /// every schedule's cron, time zone, minimum interval and template
    /// reference shape, offline. Lists every problem; exits non-zero on any.
    /// Run it with a new release before upgrading a server.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["config", "source", "show_composed"])]
    pub schedules: Option<PathBuf>,

    /// Template Hub (#571): compose this `source-template` (path or hub id)
    /// with `--sink` and validate the result instead of loading a config file.
    #[arg(long, requires = "sink", conflicts_with = "config")]
    pub source: Option<String>,
    /// Template Hub: the `sink-template` (path or hub id) to compose with `--source`.
    #[arg(long, requires = "source")]
    pub sink: Option<String>,
    /// Deployment overlay (#679): a `kind: deployment` file, or an id under
    /// `<hub>/deployments/`, applied over the pairing — `state:`, `dlq:`,
    /// `notifications:`, `sla:` and other operational blocks.
    #[arg(long, requires = "source")]
    pub overlay: Option<String>,
    /// Hub catalog for `--source` / `--sink` ids: a directory,
    /// `github:owner/repo[@ref][/path]`, or a GitHub URL. Repeat it (or
    /// separate with commas) to search several hubs in order. Default:
    /// `$FAUCET_HUB`, else `./hub` when it exists, else the public hub
    /// `github:faucet-hq/template-hub`.
    #[arg(long, env = "FAUCET_HUB", value_delimiter = ',')]
    pub hub: Vec<String>,
    /// Hub for `--source` only (e.g. a private catalog); overrides `--hub` for it.
    #[arg(long)]
    pub source_hub: Option<String>,
    /// Hub for `--sink` only; overrides `--hub` for it.
    #[arg(long)]
    pub sink_hub: Option<String>,
    /// Hub for `--overlay` only; overrides `--hub` for it.
    #[arg(long)]
    pub overlay_hub: Option<String>,
    /// Trust hub templates from this owner (or this exact template id) to
    /// read the environment, files and secrets on this machine, the other
    /// template's config and to run a program. Templates outside `faucet-hq`
    /// are refused when they do, unless trusted; the owner is the template's
    /// namespace directory. `--trust '*'` trusts every one. Repeatable.
    #[arg(long = "trust", value_name = "OWNER|ID")]
    pub trust: Vec<String>,
}

/// `faucet schema` arguments.
#[derive(Debug, Parser)]
pub struct SchemaArgs {
    #[command(subcommand)]
    pub target: Option<SchemaTarget>,
    /// List every valid schema target and exit, instead of printing a schema.
    #[arg(long)]
    pub list: bool,
    /// With `--list`: print every concrete target (each connector, transform,
    /// state store and block by name) as a JSON array.
    #[arg(long, requires = "list")]
    pub json: bool,
}

/// Schema subcommand target — which connector or system component to describe.
#[derive(Debug, Subcommand)]
pub enum SchemaTarget {
    /// Composed JSON Schema for the **entire** `faucet.yaml` / `faucet.json`
    /// config document (top-level grammar + per-connector `type` discrimination).
    /// Point an editor at it with a `# yaml-language-server: $schema=…` header.
    Config,
    /// JSON Schema for a source connector config.
    Source {
        /// Connector name (e.g. `rest`, `graphql`, `postgres`).
        #[arg(add = ArgValueCandidates::new(completions::source_kind_candidates))]
        name: String,
    },
    /// JSON Schema for a sink connector config.
    Sink {
        /// Connector name (e.g. `jsonl`, `bigquery`, `postgres`).
        #[arg(add = ArgValueCandidates::new(completions::sink_kind_candidates))]
        name: String,
    },
    /// JSON Schema for a transform's inline config.
    Transform {
        /// Transform name (e.g. `flatten`, `keys_case`, `cast`).
        /// Run `faucet list` to see what is compiled in.
        #[arg(add = ArgValueCandidates::new(completions::transform_candidates))]
        name: String,
    },
    /// JSON Schema for a state store's `config` (`file`, `memory`, `redis`,
    /// `postgres`).
    State {
        /// State store kind. Run `faucet list` to see what is compiled in.
        name: String,
    },
    /// JSON Schema for the DLQ (Dead Letter Queue) specification.
    Dlq,
    /// JSON Schema for the top-level `delivery:` setting.
    Delivery,
    /// JSON Schema for the `schema:` (schema-drift policy) block.
    #[command(name = "schema")]
    SchemaDrift,
    /// JSON Schema for the top-level `verify:` (content verification) block.
    Verify,
    /// JSON Schema for the top-level `rollback:` (undoable runs) block.
    Rollback,
    /// The top-level `usage:` block (#704): the pricing table cost estimates
    /// are computed from.
    Usage,
    /// The top-level `budget:` block (#703): run ceilings.
    Budget,
    /// JSON Schema for the `mirror:` (snapshot→CDC) block; `replication` is
    /// the pre-#670 name, still accepted.
    #[command(name = "mirror", alias = "replication")]
    Replication,
    /// JSON Schema for the `backfill:` (window replay defaults) block.
    Backfill,
    /// JSON Schema for the `partition:` (range partitioning) block.
    Partition,
    /// JSON Schema for the top-level `execution:` block.
    Execution,
    /// JSON Schema for the top-level `resilience:` block.
    Resilience,
    /// JSON Schema for the top-level `sla:` (freshness/volume SLA) block.
    Sla,
    /// JSON Schema for the top-level `profiling:` (learned column profiles +
    /// drift detection) block.
    Profiling,
    /// JSON Schema for a data-flow policy (`policy:` block / `--policy` file).
    #[cfg(feature = "policy")]
    Policy,
    /// JSON Schema for the `quality:` block.
    #[cfg(feature = "quality")]
    Quality,
    /// JSON Schema for the `contract:` block.
    #[cfg(feature = "contract")]
    Contract,
    /// JSON Schema for the `masking:` (PII masking) block.
    #[cfg(feature = "masking")]
    Masking,
    /// JSON Schema for the `faucet test` spec file.
    Test,
    /// JSON Schema for a Template Hub `kind: source-template` document (#571).
    SourceTemplate,
    /// JSON Schema for a Template Hub `kind: sink-template` document (#571).
    SinkTemplate,
    /// JSON Schema for a `kind: deployment` overlay (#679).
    Deployment,
    /// JSON Schema for the `tests:` block a template version carries (#856).
    TemplateTests,
    /// JSON Schema for a shared `kind: test-suite` document (#856).
    TestSuite,
    /// JSON Schema for a `faucet template test` suite file (#648).
    #[cfg(feature = "templates")]
    TemplateTest,
    /// JSON Schema for the `--templates-sync` file (template origins, RFC 0006).
    #[cfg(feature = "templates-sync")]
    TemplatesSync,
    /// Grammar reference for secrets-manager interpolation directives.
    Secrets,
    /// JSON Schema for the `schedule:` block.
    #[cfg(feature = "schedule")]
    Schedule,
    /// JSON Schema for the `lineage:` (OpenLineage) block.
    #[cfg(feature = "lineage")]
    Lineage,
    /// JSON Schema for the `--triggers` file (event-driven pipeline triggers).
    #[cfg(feature = "triggers")]
    Triggers,
    /// JSON Schema for the `faucet serve --schedules` file (registered
    /// templates run on a cron schedule).
    #[cfg(all(feature = "schedule", feature = "templates"))]
    Schedules,
    /// JSON Schema for one feed definition (`faucet feed create -f`, the
    /// body of `POST /v1/feeds`).
    #[cfg(feature = "feeds")]
    Feed,
    /// JSON Schema for the `faucet serve --feeds` file.
    #[cfg(feature = "feeds")]
    Feeds,
    /// JSON Schema for the `notifications:` (incident-routing) block.
    #[cfg(feature = "notify")]
    Notifications,
    /// JSON Schema for the `catalog:` (Data Movement Catalog store) block.
    #[cfg(feature = "catalog")]
    Catalog,
    /// JSON Schema for the `local_outputs:` (local sink output retention) block.
    #[cfg(feature = "catalog")]
    LocalOutputs,
    /// JSON Schema for one entry of the `params:` (typed run parameters) block.
    /// A config's `params:` maps names to entries of this shape; values are
    /// supplied per run via `--param` or a template trigger.
    Params,
}

/// `faucet preview` arguments.
#[derive(Debug, Parser)]
pub struct PreviewArgs {
    /// Path to a `.yaml`, `.yml`, or `.json` pipeline config. If omitted,
    /// auto-discover `faucet.yaml` / `faucet.yml` / `faucet.json` in cwd.
    pub config: Option<PathBuf>,
    /// Stop after this many records. Default: 10.
    #[arg(long, default_value_t = 10)]
    pub limit: usize,
    /// Path to a `.env` file to load for `${env:VAR}` interpolation.
    /// Defaults to `.env` in cwd if present.
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip auto-loading `.env` from cwd.
    #[arg(long)]
    pub no_env_file: bool,
    /// Select a named overlay from the config's `profiles:` block and deep-merge
    /// it over the composed base. Overrides the `FAUCET_PROFILE` env var.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,

    /// Runtime matrix-row selection — `preview` previews the first root row of
    /// the selected run set.
    #[command(flatten)]
    pub selection: SelectionArgs,
    /// Read a source whose read has side effects (a CDC source creates or
    /// advances its replication slot, a Kafka source joins its consumer
    /// group, a webhook / websocket source opens a listener). Refused without
    /// this flag.
    #[arg(long)]
    pub allow_side_effects: bool,
}

/// `faucet init` arguments.
#[derive(Debug, Parser)]
pub struct InitArgs {
    /// Name written into the generated file's `name:` field. Defaults to
    /// `my-pipeline` when omitted.
    pub name: Option<String>,
    /// Source connector kind to scaffold (e.g. `rest`, `postgres`, `s3`).
    /// Defaults to `rest`. Run `faucet list` to see what is compiled in.
    #[arg(long)]
    pub source: Option<String>,
    /// Sink connector kind to scaffold (e.g. `file`, `bigquery`).
    /// Defaults to `file`. Run `faucet list` to see what is compiled in.
    #[arg(long)]
    pub sink: Option<String>,
    /// Output file path. Defaults to `pipeline.yaml`.
    #[arg(long, short = 'o', default_value = "pipeline.yaml")]
    pub output: PathBuf,
    /// Overwrite the output file if it already exists.
    #[arg(long)]
    pub force: bool,
    /// Prompt for the source and sink kinds interactively instead of using
    /// `--source` / `--sink`. Requires the `cli-interactive` build feature
    /// and a TTY on stdin; falls back to the arg-driven path otherwise.
    #[arg(long)]
    pub interactive: bool,
    /// Name of the template under which to register the scaffolded source
    /// and sink. The generated config uses `pipeline.sources.<TEMPLATE>` and
    /// `pipeline.sinks.<TEMPLATE>`. Defaults to `default` so a matrix row
    /// without a `ref:` field still resolves through the new schema.
    #[arg(long, default_value = "default")]
    pub template: String,
    /// (singer only) Run `<executable> --discover` to fetch the tap's catalog,
    /// write it next to the output, and scaffold the config with the discovered
    /// streams listed. Requires `--source singer` and `--executable`.
    #[arg(long)]
    pub discover: bool,
    /// (singer only) The Singer tap executable to discover with (used by
    /// `--discover`), e.g. `tap-github` or `/opt/taps/tap-csv`.
    #[arg(long)]
    pub executable: Option<String>,
    /// (singer only) The target stream to emit. When given with `--discover`,
    /// the written catalog marks this stream — and any inferable parent
    /// streams (e.g. a parent-keyed tap's parent) — `selected`, and the
    /// scaffolded config's `stream:` is set to it. Most DB / SDK taps sync
    /// nothing unless a stream is selected in the catalog.
    #[arg(long)]
    pub stream: Option<String>,
    /// Do not pin this faucet version in the project's `mise.toml`. By
    /// default `faucet init` adds the pin next to the output file unless one
    /// is already there.
    #[arg(long)]
    pub no_pin: bool,
}

/// `faucet plan` arguments.
#[derive(Debug, Parser)]
pub struct PlanArgs {
    /// Path to a `.yaml`/`.yml`/`.json` config (auto-discovered if omitted).
    pub config: Option<PathBuf>,
    /// Which row to plan (default: the first root row).
    #[arg(long)]
    pub row: Option<String>,
    /// Offline sample of input records (`.jsonl` or a `.json` array) to preview
    /// the output schema, volume, and sink delta through — no source is touched.
    #[arg(long)]
    pub sample: Option<PathBuf>,
    /// Pull a capped, read-only sample from the real source instead of a
    /// fixture (bounded by `--limit`; no bookmark is advanced).
    #[arg(long)]
    pub live: bool,
    /// Cap for `--live` sampling.
    #[arg(long, default_value_t = 10)]
    pub limit: usize,
    /// Emit the plan as JSON.
    #[arg(long)]
    pub json: bool,
    /// Show a `terraform plan`-style diff of the current config against the last
    /// recorded run, instead of the resolved-pipeline preview (#374). Requires a
    /// `catalog:` block. Resolves secrets so the diff matches what `run` records.
    #[arg(long)]
    pub diff: bool,
    /// Resolve secrets-manager directives (needs network/credentials). Off by
    /// default so `plan` works offline like `faucet test`. Implied by `--diff`.
    #[arg(long)]
    pub resolve_secrets: bool,
    /// Change impact analysis (#707): walk the catalog's lineage graph
    /// downstream of this row's sink and report the datasets, contracts,
    /// owners and declared consumers a schema change would affect, with a
    /// severity per item (breaking / additive / unknown). Requires a
    /// `catalog:` block; pass `--sample` for the most precise planned schema.
    #[arg(long)]
    pub impact: bool,
    /// Downstream hop bound for `--impact`.
    #[arg(long, default_value_t = 5)]
    pub depth: u32,
    /// Select a `profiles:` overlay.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
    /// Evaluate this data-flow policy file (#702) on top of the config's own
    /// `policy:` block: classifications label columns, rules say which sinks
    /// a labelled column may reach. Violations are reported and refuse a run.
    #[arg(long, value_name = "PATH")]
    pub policy: Option<PathBuf>,
    /// Load a dotenv file before reading the config (default: `./.env` if present).
    #[arg(long, conflicts_with = "no_env_file")]
    pub env_file: Option<PathBuf>,
    /// Skip loading any dotenv file.
    #[arg(long)]
    pub no_env_file: bool,
    /// Supply a declared param: `--param tenant_id=acme`, or bare `--param
    /// api_token` to read it from `$API_TOKEN`. Repeatable. Without
    /// `--live`, an unsupplied required param gets a placeholder.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    pub param: Vec<String>,
    /// Override an environment variable for this plan only:
    /// `--param-env REGION=eu`, or bare `--param-env TOKEN`. Repeatable.
    #[arg(long = "param-env", value_name = "NAME[=VALUE]")]
    pub param_env: Vec<String>,
}

/// `faucet dev` arguments.
#[derive(Debug, Parser)]
pub struct DevArgs {
    /// Path to the `.yaml`/`.yml`/`.json` config to watch.
    pub config: PathBuf,
    /// Which row to run (default: the first root row).
    #[arg(long)]
    pub row: Option<String>,
    /// Offline sample of input records (`.jsonl` or `.json` array). Required
    /// for the offline loop.
    #[arg(long)]
    pub sample: Option<PathBuf>,
    /// Pull a capped, read-only sample (`--limit` records) from the real
    /// source once at start, instead of `--sample`. Sources that consume
    /// destructively or whose read has side effects are refused.
    #[arg(long, conflicts_with = "sample")]
    pub live: bool,
    /// Cap for `--live` sampling.
    #[arg(long, default_value_t = 10)]
    pub limit: usize,
    /// Run once and exit instead of watching (also the non-TTY fallback).
    #[arg(long)]
    pub once: bool,
    /// Debounce window between re-runs, in milliseconds.
    #[arg(long, default_value_t = 300)]
    pub debounce_ms: u64,
    /// Select a `profiles:` overlay.
    #[arg(long, env = "FAUCET_PROFILE")]
    pub profile: Option<String>,
}

/// `faucet list` arguments.
#[derive(Debug, Parser)]
pub struct ListArgs {
    /// List every connector in the registry index (not just the compiled-in
    /// ones), marking which are already in this binary.
    #[arg(long)]
    pub available: bool,
    /// Read a custom registry index instead of the built-in one.
    #[arg(long)]
    pub index: Option<PathBuf>,
    /// Emit the listing as JSON instead of the human-readable columns.
    #[arg(long)]
    pub json: bool,
}

/// `faucet conformance` arguments.
#[derive(Debug, Parser)]
pub struct ConformanceArgs {
    /// Only score the connector with this system name (e.g. `postgres`); prints
    /// a detailed scorecard. Omit to score every compiled-in connector.
    pub name: Option<String>,
    /// Restrict to `source` or `sink`.
    #[arg(long)]
    pub kind: Option<String>,
    /// Score every compiled-in connector (the default when no NAME is given;
    /// accepted explicitly for clarity in CI).
    #[arg(long)]
    pub all: bool,
    /// Emit the full scorecards as JSON.
    #[arg(long)]
    pub json: bool,
    /// Fail (exit non-zero) if any scored connector is below this maturity tier
    /// — an opt-in CI gate. One of `stable` / `experimental` / `beta` / `draft`.
    #[arg(long, value_name = "TIER")]
    pub min_tier: Option<String>,
    /// Print the connector capability matrix (Markdown) derived from the
    /// registry allowlists and exit — the generated source for the docs-site
    /// capability matrix. Ignores the scoring flags.
    #[arg(long)]
    pub matrix: bool,
    /// Print the Connector Hub export (JSON) for every connector in the
    /// registry index — identity, install coordinates, derived capabilities,
    /// conformance, config schema and a `faucet init` snippet — and exit.
    /// Ignores the scoring flags.
    #[arg(long)]
    pub export: bool,
    /// With `--export`: fail when a registry connector is not compiled into
    /// this binary (its schema would be missing from the export).
    #[arg(long, requires = "export")]
    pub require_all: bool,
    /// Check every compiled-in connector's config schema (plugins included)
    /// against the schema quality rules instead of scoring: typed fields,
    /// descriptions, discriminated unions, unit and format hints. NAME,
    /// `--kind` and `--json` apply; the exit code is the finding count.
    #[arg(long, conflicts_with_all = ["matrix", "export", "min_tier"])]
    pub schema: bool,
}

/// `faucet search` arguments.
#[derive(Debug, Parser)]
pub struct SearchArgs {
    /// Term to match against connector name / description / keywords / crate.
    pub term: String,
    /// Read a custom registry index instead of the built-in one.
    #[arg(long)]
    pub index: Option<PathBuf>,
    /// Emit matches as JSON.
    #[arg(long)]
    pub json: bool,
}

/// `faucet install` arguments.
#[derive(Debug, Parser)]
pub struct InstallArgs {
    /// Connector system name (e.g. `kafka`).
    pub name: String,
    /// Disambiguate when a name exists as both a source and a sink.
    #[arg(long)]
    pub kind: Option<String>,
    /// Read a custom registry index instead of the built-in one.
    #[arg(long)]
    pub index: Option<PathBuf>,
}

/// `faucet new` arguments.
#[derive(Debug, Parser)]
pub struct NewArgs {
    #[command(subcommand)]
    pub target: NewTarget,
}

/// What `faucet new` scaffolds.
#[derive(Debug, Subcommand)]
pub enum NewTarget {
    /// Scaffold a ready-to-build `faucet-source-<name>` / `faucet-sink-<name>`
    /// connector crate following every repo convention.
    Connector(NewConnectorArgs),
}

/// `faucet new connector` arguments.
#[derive(Debug, Parser)]
pub struct NewConnectorArgs {
    /// Connector system name (lowercase, e.g. `acme` or `acme-widgets`). Becomes
    /// the crate name `faucet-<kind>-<name>` and the YAML `type:` value.
    pub name: String,
    /// Whether to scaffold a `source` or a `sink`.
    #[arg(long)]
    pub kind: String,
    /// Also scaffold a `faucet-common-<name>` crate for config shared between a
    /// source/sink pair.
    #[arg(long)]
    pub common: bool,
    /// Directory to write the new crate(s) into. Defaults to the current dir.
    #[arg(long, short = 'o', default_value = ".")]
    pub output: PathBuf,
    /// Overwrite any existing files.
    #[arg(long)]
    pub force: bool,
}
/// `--log-retention-secs` value meaning "pick by whether logs are shipped".
pub const LOG_RETENTION_AUTO: u64 = u64::MAX;

/// Parse `--log-retention-secs`: seconds, or `auto` ([`LOG_RETENTION_AUTO`]).
pub fn parse_log_retention(raw: &str) -> Result<u64, String> {
    if raw.trim().eq_ignore_ascii_case("auto") {
        return Ok(LOG_RETENTION_AUTO);
    }
    raw.trim()
        .parse()
        .map_err(|e| format!("expected seconds or `auto`: {e}"))
}

/// `faucet --version`: the release and the tzdata named zones resolve with
/// (#1116). `-V` prints the release alone.
pub fn long_version() -> &'static str {
    static VERSION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    VERSION.get_or_init(|| {
        format!(
            "{} (tzdata {})",
            env!("CARGO_PKG_VERSION"),
            faucet_core::time::TZDATA_VERSION
        )
    })
}

#[cfg(test)]
mod long_version_tests {
    #[test]
    fn long_version_names_the_tzdata_release() {
        assert_eq!(
            super::long_version(),
            format!(
                "{} (tzdata {})",
                env!("CARGO_PKG_VERSION"),
                faucet_core::time::TZDATA_VERSION
            )
        );
    }
}
