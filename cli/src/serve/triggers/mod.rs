//! Event-driven pipeline triggers for `faucet serve` (#196).
//!
//! A static `--triggers <file>` defines watchers (object-arrival / webhook /
//! queue-depth) that, on fire, submit a run through [`crate::runtime::server::submit`]
//! — reusing the whole queue/executor/idempotency pipeline. Pure decision logic
//! (spec validation, `${trigger.*}` substitution, cursors, edge detection) is
//! separated from the IO shell (watchers, fire path, webhook route).
//!
//! Triggers react to events outside faucet; cron schedules are their own
//! feature (`crate::serve::schedules`, #1044).

pub mod compiled;
pub mod context;
#[cfg(feature = "catalog")]
pub mod cycles;
pub mod dataset_state;
pub mod dataset_updated;
pub mod enqueue;
pub mod health;
pub mod list;
pub mod metrics;
pub mod spec;
pub mod watcher;
pub mod webhook;

#[cfg(feature = "triggers-object-store")]
pub mod object_arrival;
#[cfg(any(feature = "triggers-redis", feature = "triggers-kafka"))]
pub mod queue_depth;

use crate::error::{CliError, CliResult};
use crate::serve::state::ServerState;
#[allow(unused_imports)]
use compiled::{CompiledTrigger, CompiledTriggers};
use std::sync::Arc;
#[cfg(any(
    feature = "triggers-object-store",
    feature = "triggers-redis",
    feature = "triggers-kafka"
))]
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Load + validate a triggers file. Surfaces a clear `CliError::Serve` on any
/// parse/validation failure (fail-fast at startup).
///
/// Relative `config:` paths in the parsed triggers are resolved relative to the
/// triggers file's parent directory (not the process CWD), matching the
/// behaviour of `!include`/`extends` in pipeline configs.
pub async fn load_triggers(path: &std::path::Path) -> CliResult<CompiledTriggers> {
    let text = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| CliError::Serve(format!("reading triggers file {}: {e}", path.display())))?;
    crate::serve::load::protect_file(path);
    let is_json = path
        .extension()
        .map(|e| e.eq_ignore_ascii_case("json"))
        .unwrap_or(false);
    let raw: serde_json::Value = if is_json {
        serde_json::from_str(&text)
            .map_err(|e| CliError::Serve(format!("parsing triggers JSON: {e}")))?
    } else {
        crate::yaml::from_str(&text)
            .map_err(|e| CliError::Serve(format!("parsing triggers YAML: {e}")))?
    };
    // A cron schedule is not a trigger any more (#1044): say where it went
    // rather than "unknown variant".
    if let Some(name) = spec::schedule_entry(&raw) {
        return Err(CliError::Serve(spec::schedule_moved(&name)));
    }
    let mut file: spec::TriggersFile = serde_json::from_value(raw.clone()).map_err(|e| {
        let format = if is_json { "JSON" } else { "YAML" };
        CliError::Serve(format!("parsing triggers {format}: {e}"))
    })?;

    // Reject unknown fields on a trigger entry. `TriggerSpec` cannot use
    // `deny_unknown_fields` because it carries a `#[serde(flatten)]` kind, so a
    // typo like `debounce_sec` (for `debounce_secs`) would otherwise be silently
    // dropped (#232). Diff the raw document against the typed re-serialization.
    if let Some((trigger, field)) = spec::unknown_trigger_fields(&raw, &file).into_iter().next() {
        return Err(CliError::Serve(format!(
            "triggers: unknown field `{field}` in trigger `{trigger}` \
             (check for a typo; run `faucet schema triggers` for the valid fields)"
        )));
    }

    // Resolve relative `config: <path>` entries relative to the triggers file's
    // directory. This makes `config: ../pipelines/load.yaml` work regardless of
    // the process CWD, consistent with `!include`/`extends` path semantics.
    if let Some(base_dir) = path.parent() {
        for trigger in &mut file.triggers {
            if let Some(spec::PipelineRef::Path(ref p)) = trigger.config {
                let p_path = std::path::Path::new(p);
                if p_path.is_relative() {
                    let resolved = base_dir.join(p_path);
                    trigger.config = Some(spec::PipelineRef::Path(
                        resolved.to_string_lossy().into_owned(),
                    ));
                }
            }
        }
    }

    CompiledTriggers::compile(file).map_err(CliError::Serve)
}

/// Spawn supervised watcher tasks for every enabled polling trigger. Webhook
/// triggers need no task (they are served by the route). Returns the join handles
/// (the caller aborts them on shutdown, like the maintenance/lease loops).
pub fn spawn_watchers(
    state: ServerState,
    compiled: &CompiledTriggers,
    #[cfg_attr(
        not(any(
            feature = "triggers-object-store",
            feature = "triggers-redis",
            feature = "triggers-kafka"
        )),
        allow(unused_variables)
    )]
    shutdown: CancellationToken,
) -> Vec<JoinHandle<()>> {
    #[cfg_attr(
        not(any(
            feature = "triggers-object-store",
            feature = "triggers-redis",
            feature = "triggers-kafka"
        )),
        allow(unused_mut)
    )]
    let mut handles = Vec::new();
    #[cfg_attr(
        not(any(
            feature = "triggers-object-store",
            feature = "triggers-redis",
            feature = "triggers-kafka"
        )),
        allow(unused_variables)
    )]
    let health = state.triggers().clone();
    let mut active = 0usize;
    for t in &compiled.triggers {
        if !t.spec.enabled {
            tracing::info!(trigger = t.name(), "trigger disabled; not spawning");
            continue;
        }
        // Pre-emit this trigger's per-trigger series at zero so they exist in
        // `/metrics` from startup (including webhooks, which spawn no task).
        metrics::preinit(t.name(), t.kind_label());
        match &t.spec.kind {
            spec::TriggerKind::Webhook { .. } => {
                active += 1; // served by the route, no task
                tracing::info!(trigger = t.name(), path = ?t.webhook_path, "webhook trigger registered");
            }
            #[cfg(feature = "triggers-object-store")]
            spec::TriggerKind::ObjectArrival {
                store,
                poll_interval_secs,
                mode,
                start_at,
                lookback_secs,
                poll_timeout_secs,
                max_objects_per_poll,
            } => match object_arrival::ObjectArrivalWatcher::build_paged_store(store) {
                Ok(((s, bucket, prefix), pager)) => {
                    let w = object_arrival::ObjectArrivalWatcher::new(
                        Arc::new(t.clone()),
                        s,
                        bucket,
                        prefix,
                        *mode,
                        Duration::from_secs(*poll_interval_secs),
                        *start_at,
                        chrono::Utc::now(),
                    )
                    .with_lookback(Duration::from_secs(*lookback_secs))
                    .with_poll_timeout(poll_timeout_secs.map(Duration::from_secs))
                    .with_max_objects(*max_objects_per_poll)
                    .with_pager(pager);
                    handles.push(tokio::spawn(watcher::run_supervised(
                        w,
                        state.clone(),
                        health.clone(),
                        shutdown.clone(),
                    )));
                    active += 1;
                }
                Err(e) => {
                    tracing::error!(trigger = t.name(), error = %e, "failed to build object store; skipping watcher");
                    mark_unbuildable(&health, t.name(), format!("object store: {e}"));
                }
            },
            #[cfg(any(feature = "triggers-redis", feature = "triggers-kafka"))]
            spec::TriggerKind::QueueDepth {
                queue,
                threshold,
                poll_interval_secs,
                poll_timeout_secs,
            } => match queue_depth::build_probe(
                queue,
                queue_depth::probe_budget(
                    poll_timeout_secs
                        .map(Duration::from_secs)
                        .unwrap_or_else(|| {
                            watcher::default_poll_timeout(Duration::from_secs(*poll_interval_secs))
                        }),
                ),
            ) {
                Ok(probe) => {
                    let w = queue_depth::QueueDepthWatcher::new(
                        Arc::new(t.clone()),
                        probe,
                        *threshold,
                        Duration::from_secs(*poll_interval_secs),
                    )
                    .with_poll_timeout(poll_timeout_secs.map(Duration::from_secs));
                    handles.push(tokio::spawn(watcher::run_supervised(
                        w,
                        state.clone(),
                        health.clone(),
                        shutdown.clone(),
                    )));
                    active += 1;
                }
                Err(e) => {
                    tracing::error!(trigger = t.name(), error = %e, "failed to build queue probe; skipping watcher");
                    mark_unbuildable(&health, t.name(), format!("queue probe: {e}"));
                }
            },
            spec::TriggerKind::DatasetUpdated { .. } => {
                match dataset_updated::DatasetUpdatedWatcher::new(Arc::new(t.clone())) {
                    Some(w) => {
                        let w = w.with_config_problem(
                            window_retention_problems(compiled, state.retain_terminal_runs())
                                .into_iter()
                                .find(|(name, _)| name == t.name())
                                .map(|(_, p)| p),
                        );
                        handles.push(tokio::spawn(watcher::run_supervised(
                            w,
                            state.clone(),
                            health.clone(),
                            shutdown.clone(),
                        )));
                        active += 1;
                    }
                    None => mark_unbuildable(
                        &health,
                        t.name(),
                        "not a dataset_updated trigger".to_string(),
                    ),
                }
            }
            // Backends not compiled in were already rejected by `compile`, but the
            // match must be exhaustive when their features are off.
            #[cfg(not(feature = "triggers-object-store"))]
            spec::TriggerKind::ObjectArrival { .. } => {}
            #[cfg(not(any(feature = "triggers-redis", feature = "triggers-kafka")))]
            spec::TriggerKind::QueueDepth { .. } => {}
        }
    }
    metrics::active(active);
    // The catalog learns edges as pipelines run, so a loop it did not show at
    // startup can appear later.
    #[cfg(feature = "catalog")]
    {
        let nodes = cycles::nodes_of(compiled);
        if !nodes.is_empty() {
            handles.push(tokio::spawn(cycles::recheck_loop(
                state.history(),
                nodes,
                shutdown.clone(),
            )));
        }
    }
    handles
}

/// A removed trigger's state is kept this long before it is pruned.
pub const REMOVED_STATE_KEEP: chrono::TimeDelta = chrono::TimeDelta::days(7);

/// Delete the stored state of dataset triggers the loaded file no longer
/// names (#1190, DSTRIG-L9). Only settled state goes (no pending fire), and
/// only after it has sat untouched for longer than both
/// [`REMOVED_STATE_KEEP`] and the run retention: by then the events it had
/// consumed are purged too, so a trigger added back later cannot re-read old
/// history through `start_at: beginning`. A failure is logged and skipped;
/// it never blocks startup. Returns how many states were deleted.
pub async fn prune_dataset_state(
    history: &dyn crate::serve::history::RunHistory,
    compiled: &CompiledTriggers,
    retain: std::time::Duration,
) -> usize {
    let prefix = dataset_state::STATE_PREFIX;
    let keep = chrono::TimeDelta::from_std(retain)
        .ok()
        .and_then(|r| r.checked_add(&chrono::TimeDelta::days(1)))
        .map_or(REMOVED_STATE_KEEP, |r| r.max(REMOVED_STATE_KEEP));
    let known: std::collections::HashSet<&str> =
        compiled.triggers.iter().map(|t| t.name()).collect();
    let keys = match history.meta_list(prefix).await {
        Ok(k) => k,
        Err(e) => {
            tracing::warn!(error = %e, "could not list dataset trigger state to prune it");
            return 0;
        }
    };
    let now = chrono::Utc::now();
    let mut pruned = 0;
    for (key, at) in keys {
        // `trigger_dataset:<trigger>` or `trigger_dataset:<trigger>:<tenant>`;
        // a trigger name never holds `:`.
        let name = key[prefix.len()..].split(':').next().unwrap_or("");
        if name.is_empty() || known.contains(name) || now.signed_duration_since(at) < keep {
            continue;
        }
        let settled = match history.meta_get(&key).await {
            Ok(Some(text)) => serde_json::from_str::<dataset_state::State>(&text)
                .map(|s| s.pending.is_none())
                .unwrap_or(true),
            Ok(None) => continue,
            Err(e) => {
                tracing::warn!(key = %key, error = %e, "could not read dataset trigger state to prune it");
                continue;
            }
        };
        if !settled {
            continue;
        }
        match history.meta_delete(&key).await {
            Ok(()) => {
                pruned += 1;
                tracing::info!(key = %key, "pruned the dataset state of a trigger that was removed");
            }
            Err(e) => {
                tracing::warn!(key = %key, error = %e, "could not prune dataset trigger state")
            }
        }
    }
    pruned
}

/// The dataset triggers whose join window or wait is longer than the run
/// retention: updates older than retention are purged before the join can
/// complete (#1190, DSTRIG-L7). Returns `(trigger, message)` per trigger.
pub fn window_retention_problems(
    compiled: &CompiledTriggers,
    retain: std::time::Duration,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for t in compiled.triggers.iter().filter(|t| t.spec.enabled) {
        let Some(p) = dataset_state::Params::from_kind(&t.spec.kind) else {
            continue;
        };
        let longest = p.within_secs.max(p.max_wait_secs);
        if longest > retain.as_secs() {
            out.push((
                t.name().to_string(),
                format!(
                    "within_secs / max_wait_secs ({longest} s) is longer than the run retention \
                     ({} s): updates older than retention are purged before the join can complete",
                    retain.as_secs()
                ),
            ));
        }
    }
    out
}

/// A watcher that could not be built never polls, so it must not keep the
/// healthy row it was seeded with (#789 SERVE-34): `/readyz` and
/// `faucet_serve_trigger_healthy` report it down with the reason.
pub fn mark_unbuildable(health: &health::TriggersHandle, name: &str, error: String) {
    health.record_err(name, error, 1);
    metrics::healthy(name, false);
}

// Bring the compiled types into the public surface for `server.rs`.
pub use compiled::CompiledTriggers as Compiled;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[tokio::test]
    async fn load_triggers_resolves_relative_config_path() {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = dir.path();

        // Create a minimal pipeline file that `CompiledTriggers::compile` won't
        // reject for being absent (compile only checks the spec, not the file).
        let pipeline_path = base.join("inner.yaml");
        std::fs::write(
            &pipeline_path,
            "version: 1\npipeline:\n  source:\n    type: rest\n    config: {url: 'http://x'}\n  sink:\n    type: stdout\n    config: {}\n",
        )
        .unwrap();

        // Triggers file lives in the temp dir and references inner.yaml relatively.
        let triggers_path = base.join("triggers.yaml");
        let yaml = "version: 1\ntriggers:\n  - name: t1\n    type: webhook\n    config: ./inner.yaml\n    methods: [POST]\n".to_string();
        {
            let mut f = std::fs::File::create(&triggers_path).unwrap();
            f.write_all(yaml.as_bytes()).unwrap();
        }

        let compiled = load_triggers(&triggers_path)
            .await
            .expect("load_triggers failed");
        assert_eq!(compiled.triggers.len(), 1);

        // The compiled trigger's config path must be absolute (starts with base_dir).
        match &compiled.triggers[0].spec.config {
            Some(crate::serve::triggers::spec::PipelineRef::Path(p)) => {
                let abs = std::path::Path::new(p);
                assert!(abs.is_absolute(), "expected absolute path, got: {p}");
                assert!(
                    abs.starts_with(base),
                    "expected path under temp dir {}, got: {p}",
                    base.display()
                );
            }
            _ => panic!("expected PipelineRef::Path"),
        }
    }

    #[tokio::test]
    async fn load_triggers_rejects_unknown_field() {
        let dir = tempfile::tempdir().expect("tempdir");
        let triggers_path = dir.path().join("triggers.yaml");
        // `debounce_sec` is a typo for `debounce_secs` — a flatten-bearing
        // `TriggerSpec` would silently drop it without the explicit check.
        let yaml = "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    config: ./inner.yaml\n    methods: [POST]\n    debounce_sec: 5\n";
        std::fs::write(&triggers_path, yaml).unwrap();

        let err = load_triggers(&triggers_path)
            .await
            .expect_err("expected unknown-field rejection");
        let msg = format!("{err}");
        assert!(
            msg.contains("debounce_sec"),
            "error must name the field: {msg}"
        );
        assert!(msg.contains("hook"), "error must name the trigger: {msg}");
    }

    #[tokio::test]
    async fn a_schedule_entry_points_to_the_schedules_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("triggers.yaml");
        std::fs::write(
            &path,
            "version: 1\ntriggers:\n  - name: nightly\n    type: schedule\n    cron: '0 2 * * *'\n    config: ./x.yaml\n",
        )
        .unwrap();
        let msg = load_triggers(&path).await.unwrap_err().to_string();
        assert!(
            msg.contains("'nightly'") && msg.contains("--schedules"),
            "{msg}"
        );

        let json = dir.path().join("triggers.json");
        std::fs::write(
            &json,
            r#"{"version": 1, "triggers": [{"type": "schedule"}]}"#,
        )
        .unwrap();
        let msg = load_triggers(&json).await.unwrap_err().to_string();
        assert!(msg.contains("'#0'"), "{msg}");

        std::fs::write(&json, r#"{"version": 1, "triggers": [{"name": 3}]}"#).unwrap();
        let msg = load_triggers(&json).await.unwrap_err().to_string();
        assert!(msg.contains("parsing triggers JSON"), "{msg}");
    }

    fn dataset_triggers(extra: &str) -> CompiledTriggers {
        let file: spec::TriggersFile = crate::yaml::from_str(&format!(
            "version: 1\ntriggers:\n  - name: keep\n    type: dataset_updated\n    datasets: [aaaaaaaaaaaaaaaa]\n    config: {{ version: 1, pipeline: {{ source: {{ type: csv, config: {{ path: a.csv }} }}, sink: {{ type: jsonl, config: {{ path: a.jsonl }} }} }} }}\n{extra}"
        ))
        .unwrap();
        CompiledTriggers::compile(file).unwrap()
    }

    /// PR #1194 review (A-2, DSTRIG-L9): state of a trigger the file no longer
    /// names is pruned only when it is settled and has sat untouched for the
    /// keep window; state of a known trigger, a fresh one and one with a
    /// pending fire stay; a tenant-suffixed key counts under its trigger name.
    #[tokio::test]
    async fn removed_trigger_state_is_pruned_only_when_old_and_settled() {
        use crate::serve::history::RunHistory as _;
        let dir = tempfile::tempdir().unwrap();
        let history = crate::serve::history::sqlite::SqliteHistory::connect(
            &format!("sqlite:{}", dir.path().join("h.db").display()),
            std::time::Duration::from_secs(300),
            std::time::Duration::from_secs(30),
            "prune".into(),
        )
        .await
        .unwrap();
        let settled = serde_json::json!({
            "spec": "s", "epoch": "e", "generation": 1, "cursor": 0, "used": {}, "pending": null
        })
        .to_string();
        let pending = serde_json::json!({
            "spec": "s", "epoch": "e", "generation": 1, "cursor": 0, "used": {},
            "pending": {"key": "trig:gone:e:1", "events": [], "depth": 1}
        })
        .to_string();
        let prefix = dataset_state::STATE_PREFIX;
        for (name, value) in [
            ("keep", &settled),
            ("gone-old", &settled),
            ("gone-old:acme", &settled),
            ("gone-fresh", &settled),
            ("gone-pending", &pending),
        ] {
            history
                .meta_put(&format!("{prefix}{name}"), value)
                .await
                .unwrap();
        }
        // Age three of them past the keep window.
        let old =
            crate::serve::history::sql::fmt_ts(chrono::Utc::now() - chrono::TimeDelta::days(30));
        for name in ["keep", "gone-old", "gone-old:acme", "gone-pending"] {
            sqlx::query("UPDATE faucet_serve_meta SET updated_at = ? WHERE key = ?")
                .bind(&old)
                .bind(format!("{prefix}{name}"))
                .execute(history.pool())
                .await
                .unwrap();
        }
        let compiled = dataset_triggers("");
        let pruned =
            prune_dataset_state(&history, &compiled, std::time::Duration::from_secs(86_400)).await;
        assert_eq!(pruned, 2, "the settled, old, unnamed states");
        let left: std::collections::BTreeSet<String> = history
            .meta_list(prefix)
            .await
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(
            left,
            [
                format!("{prefix}keep"),
                format!("{prefix}gone-fresh"),
                format!("{prefix}gone-pending"),
            ]
            .into_iter()
            .collect()
        );
    }

    /// PR #1194 review (A-2, DSTRIG-L7): a join window or wait longer than the
    /// run retention is reported by trigger name; a shorter one, and a
    /// disabled trigger, are not.
    #[test]
    fn a_window_longer_than_the_retention_is_reported() {
        let compiled = dataset_triggers("    within_secs: 7200\n");
        let retain = std::time::Duration::from_secs(3600);
        let problems = window_retention_problems(&compiled, retain);
        assert_eq!(problems.len(), 1);
        assert_eq!(problems[0].0, "keep");
        assert!(problems[0].1.contains("7200"), "{}", problems[0].1);
        assert!(
            window_retention_problems(&compiled, std::time::Duration::from_secs(86_400)).is_empty()
        );
        let mut disabled = dataset_triggers("    within_secs: 7200\n");
        disabled.triggers[0].spec.enabled = false;
        assert!(window_retention_problems(&disabled, retain).is_empty());
    }
}
