//! `faucet dev` — a watch-and-diff authoring loop (#283, `cli-dev` feature).
//!
//! Re-runs a bounded sample through the offline pipeline harness
//! (`pipeline_test::run_case` — transforms → quality → contract, zero real sink
//! writes) on every config save and prints the resulting schema, quality/DLQ
//! counts, errors, and a **diff vs the previous run**. Fast and offline by
//! default (`--sample <fixture>`); `--live --limit N` pulls a capped, read-only
//! sample from the real source instead.
//!
//! Only the filesystem-watch glue touches the OS; the decision logic
//! (`diff_records`, `referenced_paths`, `should_refire`) is pure and unit-tested.

use crate::cli::DevArgs;
use crate::error::{CliError, CliResult};
use crate::pipeline_test::runner::run_case;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// A record-level diff between two runs' output.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RecordDiff {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub kept: usize,
}

/// Diff two output record sets by their canonical JSON (order-insensitive),
/// counting duplicates: a record that appears twice in one run and once in the
/// other shows one added or removed, and `kept` plus `added` always equals the
/// current run's record count (#1190 CLI-CMD-L10).
pub fn diff_records(prev: &[Value], curr: &[Value]) -> RecordDiff {
    let count = |records: &[Value]| {
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for r in records {
            *counts
                .entry(serde_json::to_string(r).unwrap_or_default())
                .or_default() += 1;
        }
        counts
    };
    let (prev_counts, curr_counts) = (count(prev), count(curr));
    let mut diff = RecordDiff::default();
    for (record, &now) in &curr_counts {
        let before = prev_counts.get(record).copied().unwrap_or(0);
        diff.kept += now.min(before);
        diff.added.extend(std::iter::repeat_n(
            record.clone(),
            now.saturating_sub(before),
        ));
    }
    for (record, &before) in &prev_counts {
        let now = curr_counts.get(record).copied().unwrap_or(0);
        diff.removed.extend(std::iter::repeat_n(
            record.clone(),
            before.saturating_sub(now),
        ));
    }
    diff
}

/// Shallowly extract the paths a config references so we can watch them too:
/// `extends:` targets (string or list) and `!include <path>` tags. Relative
/// paths resolve against `dir`. Pure over `(dir, text)`.
pub fn referenced_paths(dir: &Path, text: &str) -> Vec<PathBuf> {
    crate::compose::scan_references(text)
        .into_iter()
        .map(|rel| dir.join(rel))
        .collect()
}

/// Whether a filesystem event can mean the watched content changed (R188).
/// Create / modify / remove / rename and a write-close count; open, read,
/// execute and read-close do not (inotify reports them when the rerun itself
/// reads the config, which would retrigger forever). `Any` / `Other` fail open
/// so a backend that reports coarsely never misses a save.
pub fn is_change(kind: &notify_fs::EventKind) -> bool {
    use notify_fs::EventKind;
    use notify_fs::event::{AccessKind, AccessMode};
    match kind {
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) => true,
        EventKind::Any | EventKind::Other => true,
        EventKind::Access(AccessKind::Close(AccessMode::Write)) => true,
        EventKind::Access(_) => false,
    }
}

/// A path in the form used to compare watched files with event paths:
/// canonical when the file exists, else the canonical parent plus the file
/// name (an atomic save may briefly remove the target), else as given; folded
/// to lower case on case-insensitive platforms.
pub fn norm_path(p: &Path) -> PathBuf {
    let canon = p.canonicalize().ok().or_else(|| {
        let parent = p.parent()?.canonicalize().ok()?;
        Some(parent.join(p.file_name()?))
    });
    fold_case(canon.unwrap_or_else(|| p.to_path_buf()))
}

#[cfg(any(target_os = "macos", target_os = "windows"))]
fn fold_case(p: PathBuf) -> PathBuf {
    PathBuf::from(p.to_string_lossy().to_lowercase())
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
fn fold_case(p: PathBuf) -> PathBuf {
    p
}

/// Whether an event touching `paths` concerns a watched file. An event with no
/// paths fails open.
pub fn touches_watched(paths: &[PathBuf], watched: &std::collections::HashSet<PathBuf>) -> bool {
    paths.is_empty() || paths.iter().any(|p| watched.contains(&norm_path(p)))
}

/// Directories to start and stop watching when the watch set changes (R199).
pub fn diff_dirs(old: &BTreeSet<PathBuf>, new: &BTreeSet<PathBuf>) -> (Vec<PathBuf>, Vec<PathBuf>) {
    (
        new.difference(old).cloned().collect(),
        old.difference(new).cloned().collect(),
    )
}

/// The files and directories to watch for `config`: its composition closure.
#[cfg(test)]
fn watch_set(config: &Path) -> (std::collections::HashSet<PathBuf>, BTreeSet<PathBuf>) {
    watch_set_with(config, &[])
}

/// [`watch_set`] plus `extra` data files (the `--sample` fixture, the env file
/// beside the config): editing one reruns the sample like editing the config.
/// The path filter still applies, so a sibling nobody reads stays ignored.
fn watch_set_with(
    config: &Path,
    extra: &[PathBuf],
) -> (std::collections::HashSet<PathBuf>, BTreeSet<PathBuf>) {
    let mut files = std::collections::HashSet::new();
    let mut dirs = BTreeSet::new();
    let own = crate::compose::dependencies(config);
    for f in own.iter().chain(extra) {
        let dir = f
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        dirs.insert(dir);
        files.insert(norm_path(f));
    }
    (files, dirs)
}

/// The non-composition files a rerun reads: the offline sample fixture and the
/// `.env` beside the config (watched even before it exists, so creating it
/// reruns).
fn data_files(args: &DevArgs) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Some(sample) = &args.sample {
        out.push(sample.clone());
    }
    let dir = args
        .config
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    out.push(dir.join(".env"));
    out
}

/// The one-shot / non-interactive ending: a sample run that errored is a
/// failure exit (R189); watch mode keeps showing errors and loops.
pub fn finish_one_shot(err: &Option<String>) -> CliResult<()> {
    match err {
        Some(_) => Err(CliError::PipelineHadFailures { count: 1 }),
        None => Ok(()),
    }
}

/// Leading-edge debounce: fire only if at least `min_gap` has elapsed since the
/// last fire. Pure.
pub fn should_refire(last: Option<Instant>, now: Instant, min_gap: Duration) -> bool {
    match last {
        None => true,
        Some(t) => now.duration_since(t) >= min_gap,
    }
}

/// Wait until no event has arrived for `quiet`. `false` when the watcher
/// channel closed.
async fn wait_quiet(rx: &mut tokio::sync::mpsc::UnboundedReceiver<()>, quiet: Duration) -> bool {
    loop {
        match tokio::time::timeout(quiet, rx.recv()).await {
            Ok(Some(())) => continue,
            Ok(None) => return false,
            Err(_) => return true,
        }
    }
}

/// Load an offline sample fixture (`.jsonl` or `.json` array).
fn read_sample(path: &Path) -> CliResult<Vec<Value>> {
    let text = std::fs::read_to_string(path)?;
    let t = text.trim_start();
    if t.starts_with('[') {
        serde_json::from_str(t)
            .map_err(|e| CliError::Config(format!("invalid --sample `{}`: {e}", path.display())))
    } else {
        text.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| CliError::Config(e.to_string())))
            .collect()
    }
}

/// Pull a capped, read-only sample (`--live --limit N`) from the selected
/// row's real source, once: every re-run on save replays the same records.
/// A source that consumes destructively, or whose read has side effects, is
/// refused before any read.
async fn live_sample(args: &DevArgs) -> CliResult<Vec<Value>> {
    let cfg = crate::config::PipelineConfig::from_path_async(&args.config, args.profile.as_deref())
        .await?;
    let auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())?;
    let nodes = crate::expand::expand(&cfg)?;
    let node = crate::commands::plan::select_root(&nodes, args.row.as_deref())?;
    let mut config = node.source.config.clone();
    crate::preview_sample::bound_batch_size(&node.source.kind, &mut config, args.limit);
    let source = crate::registry::build_source(&node.source.kind, config, &auth, None).await?;
    let sample = crate::preview_sample::sample(
        source.as_ref(),
        &[],
        args.limit,
        crate::preview_sample::PREVIEW_TIMEOUT,
    )
    .await?;
    if sample.timed_out {
        println!(
            "(live sample stopped after {}s with {} record(s))",
            crate::preview_sample::PREVIEW_TIMEOUT.as_secs(),
            sample.records.len()
        );
    }
    Ok(sample.records)
}

/// Run the selected row once through the offline harness and return its output
/// records (+ any run error string). Reused for the initial run and each save.
async fn run_once(
    args: &DevArgs,
    sample: &[Value],
) -> CliResult<(Vec<Value>, Option<String>, usize)> {
    let cfg = crate::config::PipelineConfig::from_path_tolerating_secrets(
        &args.config,
        args.profile.as_deref(),
    )?;
    let nodes = crate::expand::expand(&cfg)?;
    let node = crate::commands::plan::select_root(&nodes, args.row.as_deref())?;
    let clock = chrono::Utc::now().fixed_offset();
    let case = crate::commands::plan::resolved_case_from_node(node, sample.to_vec(), clock);
    let run = run_case(&case).await?;
    Ok((run.written, run.error, run.dlq_payloads.len()))
}

fn render(prev: Option<&[Value]>, curr: &[Value], error: &Option<String>, dlq: usize) {
    let schema = faucet_core::schema::infer_schema(curr);
    let cols = schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|o| o.keys().cloned().collect::<Vec<_>>().join(", "))
        .unwrap_or_default();
    println!("── run @ {} ─────────────", short_now());
    println!("  {} record(s) out, {} to DLQ", curr.len(), dlq);
    println!("  schema: {{ {cols} }}");
    if let Some(err) = error {
        println!("  ⚠ run error: {err}");
    }
    if let Some(prev) = prev {
        let d = diff_records(prev, curr);
        println!(
            "  diff vs previous: +{} -{} ={}",
            d.added.len(),
            d.removed.len(),
            d.kept
        );
        for a in d.added.iter().take(3) {
            println!("    + {a}");
        }
        for r in d.removed.iter().take(3) {
            println!("    - {r}");
        }
    }
}

fn short_now() -> String {
    chrono::Utc::now().format("%H:%M:%S").to_string()
}

/// Execute the `dev` subcommand.
pub async fn run(args: DevArgs) -> CliResult<()> {
    use std::io::IsTerminal;

    let sample = match &args.sample {
        Some(p) => read_sample(p)?,
        None if args.live => live_sample(&args).await?,
        None => {
            return Err(CliError::Config(
                "faucet dev needs a sample: pass --sample <fixture.jsonl>, or --live [--limit N] \
                 to pull one from the real source"
                    .to_owned(),
            ));
        }
    };

    // Initial run.
    let (mut prev, err, dlq) = run_once(&args, &sample).await?;
    render(None, &prev, &err, dlq);

    // Non-interactive or --once: single shot.
    if args.once || !std::io::stdin().is_terminal() {
        println!("(single run — not watching: pass a TTY and omit --once to watch)");
        return finish_one_shot(&err);
    }

    watch_loop(args, sample, &mut prev).await
}

/// The filesystem-watch loop (the only OS-touching part).
async fn watch_loop(args: DevArgs, sample: Vec<Value>, prev: &mut Vec<Value>) -> CliResult<()> {
    use notify_fs::{RecursiveMode, Watcher};

    // Watch the directories of the config and of every file its composition
    // reads (nested `extends:` / `!include`), recomputed after each reload so
    // a newly added fragment is watched too.
    let (files, mut dirs) = watch_set_with(&args.config, &data_files(&args));
    let watched = std::sync::Arc::new(std::sync::RwLock::new(files));

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let cb_watched = watched.clone();
    let mut watcher =
        notify_fs::recommended_watcher(move |res: notify_fs::Result<notify_fs::Event>| {
            if let Ok(ev) = res
                && is_change(&ev.kind)
                && cb_watched
                    .read()
                    .map(|w| touches_watched(&ev.paths, &w))
                    .unwrap_or(true)
            {
                let _ = tx.send(());
            }
        })
        .map_err(|e| CliError::Config(format!("failed to start file watcher: {e}")))?;
    for d in &dirs {
        watcher
            .watch(d, RecursiveMode::NonRecursive)
            .map_err(|e| CliError::Config(format!("failed to watch {}: {e}", d.display())))?;
    }

    println!(
        "\nwatching {} director{} — edit the config to re-run (Ctrl-C to stop)",
        dirs.len(),
        if dirs.len() == 1 { "y" } else { "ies" }
    );

    let debounce = Duration::from_millis(args.debounce_ms);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("\nstopping.");
                return Ok(());
            }
            recv = rx.recv() => {
                if recv.is_none() {
                    return Ok(());
                }
                // Trailing-edge debounce: run once the files have been quiet
                // for `debounce`, so the last save of a burst is what runs.
                // Events during the run stay queued and trigger another.
                if !wait_quiet(&mut rx, debounce).await {
                    return Ok(());
                }
                match run_once(&args, &sample).await {
                    Ok((curr, err, dlq)) => {
                        render(Some(prev), &curr, &err, dlq);
                        *prev = curr;
                    }
                    Err(e) => println!("  ⚠ reload failed: {e}"),
                }
                // The composition may have gained or lost fragments.
                let (files, new_dirs) = watch_set_with(&args.config, &data_files(&args));
                if let Ok(mut w) = watched.write() {
                    *w = files;
                }
                let (add, remove) = diff_dirs(&dirs, &new_dirs);
                for d in add {
                    match watcher.watch(&d, RecursiveMode::NonRecursive) {
                        Ok(()) => {
                            dirs.insert(d);
                        }
                        Err(e) => println!("  ⚠ failed to watch {}: {e}", d.display()),
                    }
                }
                for d in remove {
                    let _ = watcher.unwatch(&d);
                    dirs.remove(&d);
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests;
