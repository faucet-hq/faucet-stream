//! Schedules for `faucet serve` (#1044): run a registered template on a cron
//! schedule. Separate from triggers (which react to events outside faucet):
//! a schedule fires on time alone.
//!
//! Schedules come from two places, merged by name:
//! - the `--schedules <file>` (read-only at runtime; edit the file and
//!   restart to change one), and
//! - the API / console (`/v1/schedules`), stored in the run history so every
//!   cluster member ticks the same set.
//!
//! [`runner`] is the tick loop, [`fire`] submits one tick, [`status`] is the
//! shared record of recent ticks, [`service`] holds the API's rules
//! (permissions, tenant scoping, limits, approval) and [`validate`] the
//! definition checks every path shares.

pub mod fire;
pub mod metrics;
pub mod runner;
pub mod secrets;
pub mod service;
pub mod status;
pub mod tzdata;
pub mod validate;

use crate::error::{CliError, CliResult};
use crate::serve::history::schedules::ScheduleSpec;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

/// Where a schedule is defined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// Made through the API or the console; stored in the run history.
    Console,
    /// Listed in the `--schedules` file; read-only at runtime.
    File,
}

/// The `--schedules` file.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SchedulesFile {
    /// Schema version; must be `1`.
    pub version: u32,
    /// The schedules. Names are unique.
    #[serde(default)]
    pub schedules: Vec<ScheduleSpec>,
}

/// Validate a parsed file. `Err` is user-facing: the first problem.
pub fn check_file(file: &SchedulesFile) -> Result<(), String> {
    match file_problems(file).into_iter().next() {
        Some(p) => Err(p),
        None => Ok(()),
    }
}

/// Every problem in a parsed file, in file order (#1111: an upgrade check
/// names them all, not just the first).
pub fn file_problems(file: &SchedulesFile) -> Vec<String> {
    if file.version != 1 {
        return vec![format!(
            "schedules: unsupported version {} (expected 1)",
            file.version
        )];
    }
    let mut out = Vec::new();
    let mut names = std::collections::HashSet::new();
    for s in &file.schedules {
        if let Err(e) = validate::validate(s) {
            out.push(format!("schedules: '{}': {e}", s.name));
        }
        if !names.insert(s.name.as_str()) {
            out.push(format!("schedules: duplicate schedule name '{}'", s.name));
        }
    }
    out
}

/// Parse a `--schedules` file's text, JSON or YAML.
pub fn parse_file(text: &str, is_json: bool) -> Result<SchedulesFile, String> {
    if is_json {
        serde_json::from_str(text).map_err(|e| format!("parsing schedules JSON: {e}"))
    } else {
        crate::yaml::from_str(text).map_err(|e| format!("parsing schedules YAML: {e}"))
    }
}

/// Whether a schedules file path is read as JSON.
pub fn is_json_path(path: &std::path::Path) -> bool {
    path.extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("json"))
}

/// Load + validate a `--schedules` file (YAML or JSON).
pub async fn load_file(path: &std::path::Path) -> CliResult<SchedulesFile> {
    let text = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| CliError::Serve(format!("reading schedules file {}: {e}", path.display())))?;
    crate::serve::load::protect_file(path);
    let file = parse_file(&text, is_json_path(path)).map_err(CliError::Serve)?;
    check_file(&file).map_err(CliError::Serve)?;
    Ok(file)
}

/// The schedules runtime a server carries: the file's schedules, the
/// tenant guardrail, and the signal that wakes the loop after a local change.
pub struct SchedulesRuntime {
    file: Vec<ScheduleSpec>,
    tenant_min_interval: Duration,
    changed: Arc<tokio::sync::Notify>,
    /// The last stored-schedule list read, with the change stamps it was read
    /// under: while the stamps are unchanged the list is not read again
    /// (#1190, SERVE-AUTO-L11).
    stored: std::sync::Mutex<Option<StoredList>>,
}

/// A stored-schedule read and the stamps that vouch for it.
#[derive(Clone)]
pub struct StoredList {
    pub stamps: Vec<(String, String)>,
    pub list: crate::serve::history::Lenient<crate::serve::history::schedules::ScheduleRecord>,
}

impl Default for SchedulesRuntime {
    fn default() -> Self {
        Self::new(
            Vec::new(),
            crate::serve::config::DEFAULT_TENANT_SCHEDULE_MIN_INTERVAL,
        )
    }
}

impl SchedulesRuntime {
    pub fn new(file: Vec<ScheduleSpec>, tenant_min_interval: Duration) -> Self {
        Self {
            file,
            tenant_min_interval,
            changed: Arc::new(tokio::sync::Notify::new()),
            stored: std::sync::Mutex::new(None),
        }
    }

    /// The cached stored-schedule list, when `stamps` are the ones it was
    /// read under.
    pub fn stored_if(&self, stamps: &[(String, String)]) -> Option<StoredList> {
        self.stored
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .filter(|c| c.stamps == stamps)
            .cloned()
    }

    /// Remember a stored-schedule read and its stamps.
    pub fn remember_stored(&self, cache: Option<StoredList>) {
        *self.stored.lock().unwrap_or_else(|e| e.into_inner()) = cache;
    }

    /// The `--schedules` file's schedules.
    pub fn file(&self) -> &[ScheduleSpec] {
        &self.file
    }

    pub fn file_schedule(&self, name: &str) -> Option<&ScheduleSpec> {
        self.file.iter().find(|s| s.name == name)
    }

    /// The shortest gap between a tenant-owned schedule's ticks.
    pub fn tenant_min_interval(&self) -> Duration {
        self.tenant_min_interval
    }

    /// The signal the loop waits on.
    pub fn changed(&self) -> Arc<tokio::sync::Notify> {
        self.changed.clone()
    }

    /// Wake the loop: a schedule changed on this server.
    pub fn notify(&self) {
        self.changed.notify_one();
    }
}

/// Start the tick loop, supervised: a panic restarts it instead of silently
/// ending every schedule.
pub fn spawn(
    state: crate::serve::state::ServerState,
    shutdown: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let stop = shutdown.clone();
    tokio::spawn(supervise(
        move || runner::run(state.clone(), shutdown.clone()),
        stop,
        Duration::from_secs(1),
    ))
}

/// Aborts a task when dropped.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Run `make()`'s task until it returns; restart it after `pause` when it
/// panics (counted in `faucet_serve_schedule_runner_restarts_total`).
#[allow(clippy::disallowed_methods)] // a restart back-off, not a connector backend call
pub async fn supervise<F, Fut>(
    mut make: F,
    shutdown: tokio_util::sync::CancellationToken,
    pause: Duration,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    loop {
        let task = tokio::spawn(make());
        // Aborting the supervisor aborts the loop it runs, and any tick in
        // flight with it (#1051).
        let _guard = AbortOnDrop(task.abort_handle());
        match task.await {
            Err(e) if e.is_panic() && !shutdown.is_cancelled() => {
                tracing::error!("the schedule loop panicked; restarting it");
                metrics::runner_restarted();
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(pause) => {}
                }
            }
            _ => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_problems_lists_every_problem_in_order() {
        let file = parse_file(
            "version: 1\nschedules:\n  - {name: a, cron: '0 0 * * SUN-SUN', template: {id: t}}\n  - {name: b, cron: 'mon * * * *', template: {id: t}}\n  - {name: a, cron: '0 * * * *', template: {id: t}}\n",
            false,
        )
        .unwrap();
        let p = file_problems(&file);
        assert_eq!(p.len(), 3, "{p:?}");
        assert!(
            p[0].contains("'a'") && p[0].contains("every day"),
            "{}",
            p[0]
        );
        assert!(
            p[1].contains("'b'") && p[1].contains("invalid cron"),
            "{}",
            p[1]
        );
        assert!(p[2].contains("duplicate schedule name 'a'"), "{}", p[2]);
        assert_eq!(check_file(&file).unwrap_err(), p[0]);
        assert!(parse_file("{", true).unwrap_err().contains("JSON"));
        assert!(is_json_path(std::path::Path::new("x.JSON")));
        assert!(!is_json_path(std::path::Path::new("x.yaml")));
    }

    #[tokio::test]
    async fn a_file_loads_and_every_problem_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let ok = dir.path().join("s.yaml");
        std::fs::write(
            &ok,
            "version: 1\nschedules:\n  - name: nightly\n    cron: '0 2 * * *'\n    timezone: Europe/Berlin\n    template: { id: acme/billing }\n",
        )
        .unwrap();
        let f = load_file(&ok).await.unwrap();
        assert_eq!(f.schedules[0].timezone, "Europe/Berlin");

        let json = dir.path().join("s.json");
        std::fs::write(&json, r#"{"version": 1, "schedules": []}"#).unwrap();
        assert!(load_file(&json).await.unwrap().schedules.is_empty());

        let cases = [
            ("version: 2\nschedules: []\n", "unsupported version 2"),
            (
                "version: 1\nschedules:\n  - {name: a, cron: 'x', template: {id: t}}\n",
                "'a'",
            ),
            (
                "version: 1\nschedules:\n  - {name: a, cron: '0 * * * *', template: {id: t}}\n  - {name: a, cron: '0 * * * *', template: {id: t}}\n",
                "duplicate schedule name 'a'",
            ),
            ("version: 1\nschedule: []\n", "parsing schedules YAML"),
        ];
        for (text, want) in cases {
            let p = dir.path().join("bad.yaml");
            std::fs::write(&p, text).unwrap();
            let err = load_file(&p).await.unwrap_err().to_string();
            assert!(err.contains(want), "{want}: {err}");
        }
        let bad_json = dir.path().join("bad.json");
        std::fs::write(&bad_json, "{").unwrap();
        assert!(
            load_file(&bad_json)
                .await
                .unwrap_err()
                .to_string()
                .contains("parsing schedules JSON")
        );
        assert!(
            load_file(&dir.path().join("missing.yaml"))
                .await
                .unwrap_err()
                .to_string()
                .contains("reading schedules file")
        );
    }

    #[test]
    fn the_runtime_exposes_the_file_and_the_guardrail() {
        let spec: ScheduleSpec = serde_json::from_value(serde_json::json!({
            "name": "n", "cron": "0 * * * *", "template": {"id": "t"}
        }))
        .unwrap();
        let rt = SchedulesRuntime::new(vec![spec], Duration::from_secs(60));
        assert_eq!(rt.file().len(), 1);
        assert!(rt.file_schedule("n").is_some());
        assert!(rt.file_schedule("x").is_none());
        assert_eq!(rt.tenant_min_interval(), Duration::from_secs(60));
        rt.notify();
        let d = SchedulesRuntime::default();
        assert!(d.file().is_empty());
        assert_eq!(
            d.tenant_min_interval(),
            crate::serve::config::DEFAULT_TENANT_SCHEDULE_MIN_INTERVAL
        );
    }

    #[tokio::test]
    async fn a_panicking_loop_is_restarted_and_a_clean_exit_ends_it() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let starts = Arc::new(AtomicUsize::new(0));
        let n = starts.clone();
        supervise(
            move || {
                let n = n.clone();
                async move {
                    if n.fetch_add(1, Ordering::SeqCst) == 0 {
                        panic!("first run panics");
                    }
                }
            },
            tokio_util::sync::CancellationToken::new(),
            Duration::from_millis(1),
        )
        .await;
        assert_eq!(starts.load(Ordering::SeqCst), 2);

        // Shut down: a panic is not restarted.
        let stop = tokio_util::sync::CancellationToken::new();
        stop.cancel();
        let once = Arc::new(AtomicUsize::new(0));
        let m = once.clone();
        supervise(
            move || {
                let m = m.clone();
                async move {
                    m.fetch_add(1, Ordering::SeqCst);
                    panic!("panics while stopping");
                }
            },
            stop,
            Duration::from_millis(1),
        )
        .await;
        assert_eq!(once.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn aborting_the_supervisor_stops_the_loop() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let beats = Arc::new(AtomicUsize::new(0));
        let n = beats.clone();
        let task = tokio::spawn(supervise(
            move || {
                let n = n.clone();
                // A loop that never looks at the shutdown token.
                async move {
                    loop {
                        n.fetch_add(1, Ordering::SeqCst);
                        #[allow(clippy::disallowed_methods)] // a test loop's pacing
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
            },
            tokio_util::sync::CancellationToken::new(),
            Duration::from_millis(1),
        ));
        #[allow(clippy::disallowed_methods)] // let the loop run a little
        tokio::time::sleep(Duration::from_millis(30)).await;
        task.abort();
        let _ = task.await;
        #[allow(clippy::disallowed_methods)] // settle the abort
        tokio::time::sleep(Duration::from_millis(20)).await;
        let stopped = beats.load(Ordering::SeqCst);
        #[allow(clippy::disallowed_methods)] // the loop must stay stopped
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            beats.load(Ordering::SeqCst),
            stopped,
            "the loop kept running"
        );
    }

    #[cfg(feature = "tenants")]
    #[tokio::test]
    async fn the_shipped_example_loads() {
        let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("examples/schedules/schedules.yaml");
        let f = load_file(&p).await.unwrap();
        assert_eq!(f.schedules.len(), 3);
        assert!(f.schedules[2].tenants.is_some());
    }
}
