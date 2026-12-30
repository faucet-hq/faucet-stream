//! End-to-end tests for `faucet schedule`. Gated on the feature so non-schedule
//! builds skip them.
#![cfg(feature = "schedule")]

use assert_cmd::Command;
use std::time::Duration;

/// Write a CSV + a schedule config into a temp dir; return (dir, config path).
fn fixture(schedule_block: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "name\nalice\nbob\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let cfg = dir.path().join("pipeline.yaml");
    std::fs::write(
        &cfg,
        format!(
            r#"version: 1
name: sched-test
schedule:
{schedule_block}
pipeline:
  source: {{ type: csv, config: {{ path: {csv} }} }}
  sink:   {{ type: jsonl, config: {{ path: {out} }} }}
"#,
            csv = csv.display(),
            out = out.display(),
        ),
    )
    .unwrap();
    (dir, cfg)
}

#[test]
fn once_runs_one_pipeline_and_exits_zero() {
    let (dir, cfg) = fixture("  cron: \"0 2 * * *\"\n");
    Command::cargo_bin("faucet")
        .unwrap()
        .arg("schedule")
        .arg(&cfg)
        .arg("--once")
        .assert()
        .success();
    let out = std::fs::read_to_string(dir.path().join("out.jsonl")).unwrap();
    assert_eq!(
        out.lines().count(),
        2,
        "expected the two CSV rows written once"
    );
}

#[test]
fn max_runs_stops_the_loop() {
    // Seconds-cron firing every second; stop after 2 successful runs.
    let (dir, cfg) =
        fixture("  cron: \"*/1 * * * * *\"\n  max_runs: 2\n  start_immediately: true\n");
    Command::cargo_bin("faucet")
        .unwrap()
        .arg("schedule")
        .arg(&cfg)
        .timeout(Duration::from_secs(20))
        .assert()
        .success();
    // The loop terminated on its own (max_runs) — the output file exists.
    assert!(dir.path().join("out.jsonl").exists());
}

#[test]
fn missing_schedule_block_is_a_clear_error() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "name\nx\n").unwrap();
    let cfg = dir.path().join("pipeline.yaml");
    std::fs::write(
        &cfg,
        format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: {csv} }} }}\n  sink: {{ type: stdout, config: {{}} }}\n",
            csv = csv.display()
        ),
    )
    .unwrap();
    Command::cargo_bin("faucet")
        .unwrap()
        .arg("schedule")
        .arg(&cfg)
        .arg("--once")
        .assert()
        .failure()
        .stderr(predicates::str::contains("schedule"));
}

#[test]
fn validate_rejects_bad_schedule_cron() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "name\nx\n").unwrap();
    let cfg = dir.path().join("pipeline.yaml");
    std::fs::write(
        &cfg,
        format!(
            "version: 1\nschedule:\n  cron: \"not a cron\"\npipeline:\n  source: {{ type: csv, config: {{ path: {csv} }} }}\n  sink: {{ type: jsonl, config: {{ path: {out} }} }}\n",
            csv = csv.display(),
            out = dir.path().join("o.jsonl").display(),
        ),
    )
    .unwrap();
    assert_cmd::Command::cargo_bin("faucet")
        .unwrap()
        .arg("validate")
        .arg(&cfg)
        .assert()
        .failure()
        .stderr(predicates::str::contains("cron"));
}

// ── schedule.catch_up (#1168 R345) ──────────────────────────────────────────

use chrono::{DateTime, Timelike, Utc};
use faucet_cli::schedule::cursor::{ScheduleCursor, cursor_key, schedule_hash};
use faucet_core::{FileStateStore, StateStore};

fn floor_hour(t: DateTime<Utc>) -> DateTime<Utc> {
    t.with_minute(0)
        .and_then(|t| t.with_second(0))
        .and_then(|t| t.with_nanosecond(0))
        .unwrap()
}

/// A config with the cursor on (or off), its state in `<dir>/state`.
fn catch_up_fixture(
    schedule_block: &str,
    state: &str,
) -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "name\nalice\nbob\n").unwrap();
    let state_dir = dir.path().join("state");
    let state_block = state.replace("{state}", &state_dir.display().to_string());
    let cfg = dir.path().join("pipeline.yaml");
    std::fs::write(
        &cfg,
        format!(
            "version: 1\nname: sched-test\nschedule:\n  cron: \"0 * * * *\"\n{schedule_block}\npipeline:\n  source: {{ type: csv, config: {{ path: {csv} }} }}\n  sink: {{ type: jsonl, config: {{ path: {out} }} }}\n{state_block}",
            csv = csv.display(),
            out = dir.path().join("out.jsonl").display(),
        ),
    )
    .unwrap();
    (dir, cfg, state_dir)
}

const FILE_STATE: &str = "  state: { type: file, config: { path: \"{state}\" } }\n";

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().unwrap()
}

/// Seed the cursor as a scheduler that last dispatched `last_tick` and ran
/// `successes` times would have left it.
fn seed_cursor(
    state_dir: &std::path::Path,
    last_tick: DateTime<Utc>,
    successes: u64,
) -> (FileStateStore, String) {
    let spec: faucet_cli::schedule::spec::ScheduleSpec =
        faucet_cli::yaml::from_str("cron: \"0 * * * *\"").unwrap();
    let compiled = faucet_cli::schedule::compiled::CompiledSchedule::compile(&spec).unwrap();
    let mut cur = ScheduleCursor::fresh(&compiled, last_tick);
    cur.successful_runs = successes;
    assert_eq!(cur.cron_hash, schedule_hash(&compiled));
    let store = FileStateStore::new(state_dir);
    let key = cursor_key("sched-test");
    runtime()
        .block_on(store.put(&key, &serde_json::to_value(&cur).unwrap()))
        .unwrap();
    (store, key)
}

fn read_cursor(store: &FileStateStore, key: &str) -> ScheduleCursor {
    let v = runtime().block_on(store.get(key)).unwrap().unwrap();
    ScheduleCursor::from_value(&v).unwrap()
}

#[test]
#[allow(clippy::disallowed_methods)] // waits on a real subprocess
fn catch_up_runs_the_latest_missed_tick_once_and_counts_it() {
    let (dir, cfg, state_dir) = catch_up_fixture("  catch_up: true\n  max_runs: 1", FILE_STATE);
    let seeded = floor_hour(Utc::now()) - chrono::Duration::hours(3);
    let (store, key) = seed_cursor(&state_dir, seeded, 0);
    // At `max_runs` the scheduler idles rather than exiting, so run it until
    // the run is counted in the cursor, then stop it.
    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("faucet"))
        .arg("schedule")
        .arg(&cfg)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let began = std::time::Instant::now();
    while began.elapsed() < Duration::from_secs(60) && read_cursor(&store, &key).successful_runs < 1
    {
        std::thread::sleep(Duration::from_millis(200));
    }
    // Idle after the cap: still running, not exited.
    std::thread::sleep(Duration::from_secs(2));
    let idling = child.try_wait().unwrap().is_none();
    child.kill().ok();
    child.wait().ok();
    assert!(idling, "the scheduler idles at max_runs");
    let out = std::fs::read_to_string(dir.path().join("out.jsonl")).unwrap();
    assert_eq!(
        out.lines().count(),
        2,
        "one catch-up run, not one per missed tick"
    );
    let cur = read_cursor(&store, &key);
    assert_eq!(cur.successful_runs, 1, "the run is counted in the cursor");
    assert!(cur.last_tick >= seeded + chrono::Duration::hours(3));
    assert_eq!(cur.missed.len(), 1);
    assert!(
        cur.missed[0].count >= 3 && cur.missed[0].caught_up,
        "{cur:?}"
    );
    assert_eq!(cur.claim.unwrap().tick, cur.last_tick);
}

#[test]
fn catch_up_off_leaves_the_cursor_alone() {
    // Off (the default): the cursor in the store is neither read nor written.
    let (_dir, cfg, state_dir) =
        catch_up_fixture("  max_runs: 1\n  start_immediately: true", FILE_STATE);
    let seeded = floor_hour(Utc::now()) - chrono::Duration::hours(3);
    let (store, key) = seed_cursor(&state_dir, seeded, 0);
    Command::cargo_bin("faucet")
        .unwrap()
        .arg("schedule")
        .arg(&cfg)
        .timeout(Duration::from_secs(60))
        .assert()
        .success();
    let cur = read_cursor(&store, &key);
    assert_eq!((cur.last_tick, cur.successful_runs), (seeded, 0));
}

#[test]
fn catch_up_refuses_a_missing_or_memory_state_store() {
    for (state, needle) in [("", "durable"), ("  state: { type: memory }\n", "memory")] {
        let (_dir, cfg, _) = catch_up_fixture("  catch_up: true", state);
        Command::cargo_bin("faucet")
            .unwrap()
            .arg("validate")
            .arg(&cfg)
            .assert()
            .failure()
            .stderr(predicates::str::contains(needle));
        Command::cargo_bin("faucet")
            .unwrap()
            .arg("schedule")
            .arg(&cfg)
            .timeout(Duration::from_secs(30))
            .assert()
            .failure()
            .stderr(predicates::str::contains(needle));
    }
}

#[test]
fn validate_reports_catch_up_and_its_at_most_once_claim() {
    let (_dir, cfg, _) = catch_up_fixture("  catch_up: true", FILE_STATE);
    Command::cargo_bin("faucet")
        .unwrap()
        .arg("validate")
        .arg(&cfg)
        .assert()
        .success()
        .stdout(predicates::str::contains("catch_up on (state: file)"))
        .stdout(predicates::str::contains("at most once"));
}

#[test]
fn a_damaged_cursor_stops_the_scheduler_before_its_first_tick() {
    let (_dir, cfg, state_dir) = catch_up_fixture("  catch_up: true", FILE_STATE);
    let store = FileStateStore::new(&state_dir);
    runtime()
        .block_on(store.put(
            &cursor_key("sched-test"),
            &serde_json::json!({"garbage": 1}),
        ))
        .unwrap();
    Command::cargo_bin("faucet")
        .unwrap()
        .arg("schedule")
        .arg(&cfg)
        .timeout(Duration::from_secs(30))
        .assert()
        .failure()
        .stderr(predicates::str::contains("unreadable"));
}

#[test]
#[allow(clippy::disallowed_methods)] // waits on a real subprocess
fn max_runs_already_reached_idles_instead_of_exiting() {
    let (_dir, cfg, state_dir) = catch_up_fixture("  catch_up: true\n  max_runs: 1", FILE_STATE);
    seed_cursor(&state_dir, Utc::now(), 1);
    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("faucet"))
        .arg("schedule")
        .arg(&cfg)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(4));
    let still_running = child.try_wait().unwrap().is_none();
    child.kill().ok();
    child.wait().ok();
    assert!(
        still_running,
        "the scheduler must idle, not exit into a restart loop"
    );
}

/// `start_immediately` with `catch_up`, end to end: the first process on a
/// fresh file store runs the latest occurrence once and claims it in the
/// cursor; a second process on the same store claims nothing and runs nothing.
#[test]
#[allow(clippy::disallowed_methods)] // waits on real subprocesses
fn start_immediately_with_catch_up_runs_once_across_two_starts() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "name\nalice\nbob\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let state_dir = dir.path().join("state");
    let cfg = dir.path().join("pipeline.yaml");
    std::fs::write(
        &cfg,
        format!(
            "version: 1\nname: sched-test\nschedule:\n  cron: \"0 0 1 1 *\"\n  catch_up: true\n  start_immediately: true\npipeline:\n  source: {{ type: csv, config: {{ path: {csv} }} }}\n  sink: {{ type: jsonl, config: {{ path: {out}, append: true }} }}\n  state: {{ type: file, config: {{ path: \"{state}\" }} }}\n",
            csv = csv.display(),
            out = out.display(),
            state = state_dir.display(),
        ),
    )
    .unwrap();
    let start = || {
        std::process::Command::new(assert_cmd::cargo::cargo_bin("faucet"))
            .arg("schedule")
            .arg(&cfg)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap()
    };
    let lines = || {
        std::fs::read_to_string(&out)
            .map(|t| t.lines().count())
            .unwrap_or(0)
    };

    // First start: the immediate run happens, once.
    let mut first = start();
    let began = std::time::Instant::now();
    while lines() < 2 && began.elapsed() < Duration::from_secs(60) {
        std::thread::sleep(Duration::from_millis(200));
    }
    // Let the run record its success in the cursor before stopping.
    std::thread::sleep(Duration::from_secs(3));
    first.kill().ok();
    first.wait().ok();
    assert_eq!(lines(), 2, "the immediate tick ran exactly once");
    let store = FileStateStore::new(&state_dir);
    let key = cursor_key("sched-test");
    let cur = read_cursor(&store, &key);
    assert_eq!(
        cur.claim
            .clone()
            .expect("the immediate tick was claimed")
            .tick,
        cur.last_tick
    );
    // The latest occurrence of the yearly cron: the next one is months away,
    // so nothing but the immediate run can happen during the test.
    {
        use chrono::Datelike;
        assert_eq!(
            (
                cur.last_tick.month(),
                cur.last_tick.day(),
                cur.last_tick.hour(),
                cur.last_tick.minute(),
                cur.last_tick.second()
            ),
            (1, 1, 0, 0, 0)
        );
    }

    // A second process on the same store: the occurrence is taken.
    let mut second = start();
    std::thread::sleep(Duration::from_secs(6));
    let alive = second.try_wait().unwrap().is_none();
    second.kill().ok();
    second.wait().ok();
    assert!(alive, "it waits for the next tick");
    assert_eq!(lines(), 2, "the second start ran nothing");
    assert_eq!(read_cursor(&store, &key).last_tick, cur.last_tick);
}

/// The cursor document a release wrote stays readable (frozen fixture).
#[test]
fn the_v1_cursor_fixture_still_reads() {
    let text =
        include_str!("../../crates/conformance/tests/fixtures/state/schedule-cursor-v1.json");
    let cur = ScheduleCursor::from_value(&serde_json::from_str(text).unwrap()).unwrap();
    assert_eq!(cur.version, 1);
    assert_eq!(cur.successful_runs, 4);
    assert_eq!(cur.missed.len(), 1);
    assert!(cur.missed[0].at_least && cur.missed[0].caught_up);
    assert_eq!(
        cur.claim.unwrap().owner,
        "0f6c3c1e-8c52-4a39-8f0e-2f1f5b9f7d11"
    );
}
