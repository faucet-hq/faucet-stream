//! End-to-end `faucet backfill` tests (#282) — fully offline (SQLite source →
//! SQLite upsert sink, file state store). Covers the acceptance criteria:
//! a real windowed replay writes rows and records a durable marker, `--resume`
//! completes only remaining units, overlapping replays into an upsert sink
//! produce no duplicates, and the forward-sync bookmark is provably untouched.

#![cfg(all(feature = "source-sqlite", feature = "sink-sqlite"))]

use faucet_cli::backfill::state::{BackfillState, marker_key, unit_state_key};
use faucet_cli::backfill::{BackfillOptions, BackfillRange, run_backfill};
use faucet_cli::config::PipelineConfig;
use serde_json::json;
use std::path::Path;

fn utc() -> faucet_core::time::ChronoZone {
    "UTC".parse().unwrap()
}

fn time_range(from: &str, to: &str, window_days: i64) -> BackfillRange {
    BackfillRange::Time {
        from: faucet_cli::backfill::plan::parse_boundary(from, utc()).unwrap(),
        to: faucet_cli::backfill::plan::parse_boundary(to, utc()).unwrap(),
        // `Days` (calendar) rather than an absolute 24h step — these ranges are
        // UTC, where the two coincide, but the calendar form is what `--window 1d`
        // now parses to (#461).
        window: Some(faucet_cli::backfill::plan::WindowStep::Days(window_days)),
        tz: utc(),
    }
}

fn opts(range: BackfillRange) -> BackfillOptions {
    BackfillOptions {
        pipeline_name: "bf".into(),
        execution: None,
        auth: faucet_cli::auth_catalog::AuthCatalog::default(),
        resilience: None,
        usage: Default::default(),
        range,
        // SQLite serializes writers at the file level, so parallel units
        // against one destination file would contend — run sequentially.
        concurrency: 1,
        row: None,
        into_sink: None,
        dry_run: false,
        resume: false,
        restart: false,
        cancel: None,
    }
}

/// Seed a source DB with two rows per day for 2026-06-01..03 and create the
/// (upsert-keyed) destination table.
async fn seed(dir: &Path) -> (String, String) {
    let src = dir.join("src.db").display().to_string();
    let dst = dir.join("dst.db").display().to_string();
    for (path, ddl) in [
        (
            &src,
            "CREATE TABLE events (id INTEGER PRIMARY KEY, day TEXT NOT NULL, amount INTEGER)",
        ),
        (
            &dst,
            "CREATE TABLE events_out (id INTEGER PRIMARY KEY, day TEXT NOT NULL, amount INTEGER)",
        ),
    ] {
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{path}?mode=rwc"))
            .await
            .expect("create db");
        sqlx::query(ddl).execute(&pool).await.expect("ddl");
        pool.close().await;
    }
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{src}"))
        .await
        .expect("open src");
    let mut id = 0;
    for day in ["2026-06-01", "2026-06-02", "2026-06-03"] {
        for _ in 0..2 {
            id += 1;
            sqlx::query("INSERT INTO events (id, day, amount) VALUES (?, ?, 10)")
                .bind(id)
                .bind(day)
                .execute(&pool)
                .await
                .expect("seed row");
        }
    }
    pool.close().await;
    (src, dst)
}

async fn dst_row_count(dst: &str) -> i64 {
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{dst}"))
        .await
        .expect("open dst");
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events_out")
        .fetch_one(&pool)
        .await
        .expect("count");
    pool.close().await;
    n
}

fn config(src: &str, dst: &str, state_dir: &Path) -> PipelineConfig {
    faucet_cli::config::parse_with_extension(&config_yaml(src, dst, state_dir), "yaml")
        .expect("config parses")
}

fn config_yaml(src: &str, dst: &str, state_dir: &Path) -> String {
    format!(
        r#"
version: 1
name: bf
pipeline:
  source:
    type: sqlite
    config:
      database_url: "sqlite://{src}"
      query: >-
        SELECT id, day, amount FROM events
        WHERE day >= '${{backfill.start_date}}' AND day < '${{backfill.end_date}}'
  sink:
    type: sqlite
    config:
      database_url: "sqlite://{dst}?mode=rwc"
      table_name: events_out
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
  state:
    type: file
    config: {{ path: "{state}" }}
"#,
        src = src,
        dst = dst,
        state = state_dir.display(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn backfill_runs_units_resumes_and_never_touches_the_live_bookmark() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let cfg = config(&src, &dst, &state_dir);

    let store = faucet_cli::state::build_state_store(cfg.pipeline.state.as_ref().unwrap())
        .await
        .expect("state store");

    // Plant a forward-sync bookmark at the live key — the single most
    // important invariant is that a backfill never clobbers it.
    let live_key = "bf::default";
    store.put(live_key, &json!("2026-07-04")).await.unwrap();

    // ── Full 3-day windowed run ───────────────────────────────────────────────
    let out = run_backfill(&cfg, opts(time_range("2026-06-01", "2026-06-04", 1)))
        .await
        .expect("backfill runs");
    assert_eq!(out.planned, 3);
    assert_eq!(out.succeeded, 3, "unit outcomes: {:?}", out.units);
    assert_eq!(out.failed, 0);
    assert_eq!(dst_row_count(&dst).await, 6, "two rows per day written");

    // Durable marker records all three units as done.
    let hash = faucet_cli::backfill::plan::range_hash(&out.descriptor);
    let marker_k = marker_key("bf", &hash);
    let marker = BackfillState::from_value(store.get(&marker_k).await.unwrap().expect("marker"))
        .expect("marker parses");
    assert_eq!(marker.done_count(), 3);
    assert_eq!(marker.failed_count(), 0);

    // The live bookmark is provably unchanged.
    assert_eq!(
        store.get(live_key).await.unwrap(),
        Some(json!("2026-07-04")),
        "forward-sync bookmark untouched by the backfill"
    );

    // ── Same range again without --resume/--restart → actionable error ──────
    let err = run_backfill(&cfg, opts(time_range("2026-06-01", "2026-06-04", 1)))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("--resume"), "{err}");

    // ── --resume with everything done is a no-op ────────────────────────────
    let mut o = opts(time_range("2026-06-01", "2026-06-04", 1));
    o.resume = true;
    let out = run_backfill(&cfg, o).await.expect("resume runs");
    assert_eq!(out.skipped, 3, "all units skipped");
    assert_eq!(out.succeeded, 0);
    assert_eq!(dst_row_count(&dst).await, 6, "no rewrites");

    // ── Interrupted-backfill resume: only remaining units run ───────────────
    // Simulate a crash after day 1 by rewriting the marker with only the
    // first unit done, then wiping the destination so writes are observable.
    let mut partial = BackfillState::new(marker.descriptor.clone());
    partial.mark_done("20260601T000000Z");
    partial.mark_failed("20260602T000000Z", "simulated crash");
    store
        .put(&marker_k, &partial.to_value().unwrap())
        .await
        .unwrap();
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{dst}"))
        .await
        .unwrap();
    sqlx::query("DELETE FROM events_out")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let mut o = opts(time_range("2026-06-01", "2026-06-04", 1));
    o.resume = true;
    let out = run_backfill(&cfg, o).await.expect("resume runs");
    assert_eq!(out.skipped, 1, "done unit skipped");
    assert_eq!(out.succeeded, 2, "failed + pending units re-run");
    assert_eq!(
        dst_row_count(&dst).await,
        4,
        "only days 2 and 3 replayed (day 1 was already done)"
    );

    // ── Overlapping replay into an upsert sink produces no duplicates ───────
    let mut o = opts(time_range("2026-06-01", "2026-06-04", 1));
    o.restart = true;
    let out = run_backfill(&cfg, o).await.expect("restart runs");
    assert_eq!(out.succeeded, 3);
    assert_eq!(
        dst_row_count(&dst).await,
        6,
        "full re-replay converges under write_mode: upsert — no duplicates"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dry_run_reports_plan_without_writing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (src, dst) = seed(dir.path()).await;
    let cfg = config(&src, &dst, &dir.path().join("state"));

    let mut o = opts(time_range("2026-06-01", "2026-07-02", 1));
    o.dry_run = true;
    let out = run_backfill(&cfg, o).await.expect("dry run");
    assert!(out.dry_run);
    assert_eq!(out.planned, 31, "31 one-day units planned");
    assert!(out.units.iter().all(|u| u.outcome == "pending"));
    assert_eq!(dst_row_count(&dst).await, 0, "nothing executed");
}

/// #789 CLI-07: two bookmark-mode backfills of different ranges keep separate
/// unit bookmarks, each seeded with its own `--from-bookmark`.
#[tokio::test(flavor = "multi_thread")]
async fn bookmark_backfills_of_different_ranges_never_share_a_unit_bookmark() {
    use faucet_core::StateStore;
    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let yaml = format!(
        r#"
version: 1
name: bf
pipeline:
  source:
    type: sqlite
    config:
      database_url: "sqlite://{src}"
      query: "SELECT id, day, amount FROM events"
  sink:
    type: sqlite
    config:
      database_url: "sqlite://{dst}?mode=rwc"
      table_name: events_out
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
  state:
    type: file
    config: {{ path: "{state}" }}
"#,
        state = state_dir.display(),
    );
    let cfg = faucet_cli::config::parse_with_extension(&yaml, "yaml").expect("config parses");
    let range = |from: i64| BackfillRange::Bookmark {
        from: json!(from),
        to: None,
        field: None,
    };
    let first = run_backfill(&cfg, opts(range(1))).await.expect("first");
    let second = run_backfill(&cfg, opts(range(500))).await.expect("second");
    assert_eq!((first.failed, second.failed), (0, 0));

    let store = faucet_core::FileStateStore::new(&state_dir);
    let unit = |out: &faucet_cli::backfill::BackfillOutcome| {
        faucet_cli::backfill::state::unit_state_key(
            "bf",
            &faucet_cli::backfill::plan::range_hash(&out.descriptor),
            "bookmark",
        )
    };
    assert_ne!(unit(&first), unit(&second));
    assert_eq!(store.get(&unit(&first)).await.unwrap(), Some(json!(1)));
    assert_eq!(store.get(&unit(&second)).await.unwrap(), Some(json!(500)));
}

/// A row's own `state:` block is the store the backfill seeds and marks
/// progress in — the one its unit runs read — not the pipeline's.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_level_state_block_holds_the_backfill_seed_and_marker() {
    use faucet_core::StateStore;
    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("row-state");
    let yaml = format!(
        r#"
version: 1
name: bf
pipeline:
  source:
    type: sqlite
    config:
      database_url: "sqlite://{src}"
      query: "SELECT id, day, amount FROM events"
  sink:
    type: sqlite
    config:
      database_url: "sqlite://{dst}?mode=rwc"
      table_name: events_out
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
matrix:
  - id: orders
    state:
      type: file
      config: {{ path: "{state}" }}
"#,
        state = state_dir.display(),
    );
    let cfg = faucet_cli::config::parse_with_extension(&yaml, "yaml").expect("config parses");
    let out = run_backfill(
        &cfg,
        opts(BackfillRange::Bookmark {
            from: json!(7),
            to: None,
            field: None,
        }),
    )
    .await
    .expect("backfill");
    assert_eq!(out.failed, 0);
    let hash = faucet_cli::backfill::plan::range_hash(&out.descriptor);
    let store = faucet_core::FileStateStore::new(&state_dir);
    assert_eq!(
        store
            .get(&unit_state_key("bf", &hash, "bookmark"))
            .await
            .unwrap(),
        Some(json!(7))
    );
    assert!(
        store
            .get(&faucet_cli::backfill::state::marker_key("bf", &hash))
            .await
            .unwrap()
            .is_some(),
        "the progress marker is durable in the row's store"
    );
}

/// #789: a unit refused by another run's live lease fails the whole backfill
/// rather than being recorded as one failed unit among successes.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_unit_lease_fails_the_whole_backfill() {
    use faucet_cli::pipeline_state::{keys::lease_key, lease::RunLease};
    use faucet_core::StateStore;
    let dir = tempfile::tempdir().expect("tempdir");
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let cfg = config(&src, &dst, &state_dir);
    let mut o = opts(time_range("2026-06-01", "2026-06-04", 1));
    o.dry_run = true;
    let plan = run_backfill(&cfg, o).await.expect("dry run");
    let hash = faucet_cli::backfill::plan::range_hash(&plan.descriptor);
    let store = faucet_core::FileStateStore::new(&state_dir);
    let now = chrono::Utc::now();
    let held = RunLease {
        run_id: "elsewhere".into(),
        pid: 1,
        host: Some("another-host.invalid".into()),
        pid_ns: None,
        acquired_at: now,
        expires_at: now + chrono::Duration::seconds(60),
    };
    store
        .put(
            &lease_key(&unit_state_key("bf", &hash, "20260602T000000Z")),
            &serde_json::to_value(&held).unwrap(),
        )
        .await
        .unwrap();
    let err = run_backfill(&cfg, opts(time_range("2026-06-01", "2026-06-04", 1)))
        .await
        .expect_err("a held lease fails the backfill");
    assert!(
        matches!(err, faucet_cli::error::CliError::LeaseHeld(_)),
        "{err}"
    );
    assert!(err.to_string().contains("elsewhere"), "{err}");
}

/// Each finished unit is recorded in the durable marker before the next unit
/// starts: while unit 2 hangs, unit 1 is already `done` in the store, so a
/// crash at that point keeps unit 1's outcome for `--resume`.
#[cfg(feature = "source-rest")]
#[tokio::test(flavor = "multi_thread")]
async fn backfill_marker_records_each_unit_as_it_finishes() {
    use wiremock::matchers::{method, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(query_param("day", "2026-06-02"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!([{"id": 2}]))
                .set_delay(std::time::Duration::from_secs(120)),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": 1}])))
        .mount(&server)
        .await;
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("state");
    let out = dir.path().join("out");
    let yaml = format!(
        r#"
version: 1
name: bf
pipeline:
  source:
    type: rest
    config:
      base_url: "{url}"
      path: /data
      query_params: {{ day: "${{backfill.start_date}}" }}
  sink:
    type: jsonl
    config: {{ path: "{out}/${{backfill.unit}}.jsonl" }}
  state:
    type: file
    config: {{ path: "{state}" }}
"#,
        url = server.uri(),
        out = out.display(),
        state = state_dir.display(),
    );
    let cfg: PipelineConfig = faucet_cli::config::parse_with_extension(&yaml, "yaml").unwrap();
    let range = || time_range("2026-06-01", "2026-06-04", 1);
    let mut plan_opts = opts(range());
    plan_opts.dry_run = true;
    let plan = run_backfill(&cfg, plan_opts).await.expect("plan");
    let marker_k = marker_key(
        "bf",
        &faucet_cli::backfill::plan::range_hash(&plan.descriptor),
    );

    let cancel = tokio_util::sync::CancellationToken::new();
    let mut run_opts = opts(range());
    run_opts.cancel = Some(cancel.clone());
    let cfg_run = cfg.clone();
    let task = tokio::spawn(async move { run_backfill(&cfg_run, run_opts).await });

    let store = faucet_core::FileStateStore::new(&state_dir);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let first = plan.units[0].unit.clone();
    loop {
        use faucet_core::StateStore as _;
        if let Some(v) = store.get(&marker_k).await.unwrap()
            && BackfillState::from_value(v).unwrap().is_done(&first)
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "unit 1's outcome was not persisted while unit 2 ran"
        );
        #[allow(clippy::disallowed_methods)] // polling a file-backed marker in a test
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    cancel.cancel();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(60), task).await;
}

/// A multi-window backfill into an overwrite table is refused: each unit is
/// its own run, so each would swap away every earlier window.
#[tokio::test(flavor = "multi_thread")]
async fn backfill_refuses_overwrite_sink_across_windows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let yaml = format!(
        r#"
version: 1
name: bf
pipeline:
  source:
    type: sqlite
    config:
      database_url: "sqlite://{src}"
      query: >-
        SELECT id, day, amount FROM events
        WHERE day >= '${{backfill.start_date}}' AND day < '${{backfill.end_date}}'
  sink:
    type: sqlite
    config:
      database_url: "sqlite://{dst}?mode=rwc"
      table_name: events_out
      column_mapping: auto_map
      write_mode: overwrite
  state:
    type: file
    config: {{ path: "{state}" }}
"#,
        state = state_dir.display(),
    );
    let cfg: PipelineConfig = faucet_cli::config::parse_with_extension(&yaml, "yaml").unwrap();
    let err = run_backfill(&cfg, opts(time_range("2026-06-01", "2026-06-04", 1)))
        .await
        .expect_err("refused")
        .to_string();
    assert!(err.contains("write_mode: overwrite"), "{err}");
    assert_eq!(dst_row_count(&dst).await, 0);
    // One window covering the range is one run, so it may overwrite.
    let one = run_backfill(&cfg, opts(time_range("2026-06-01", "2026-06-04", 3)))
        .await
        .expect("one window");
    assert_eq!(one.succeeded, 1);
    assert_eq!(dst_row_count(&dst).await, 6);
}

/// A backfill of a renamed row that follows another (`depends_on`) runs alone,
/// leaves the row's pre-rename bookmark for the live row to adopt, and runs no
/// per-unit SLA.
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_dependent_row_backfills_without_taking_its_old_bookmark() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (src, dst) = seed(dir.path()).await;
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{dst}"))
        .await
        .unwrap();
    sqlx::query("CREATE TABLE events_first (id INTEGER PRIMARY KEY, day TEXT, amount INTEGER)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let state_dir = dir.path().join("state");
    let mut yaml = config_yaml(&src, &dst, &state_dir);
    yaml.push_str(
        "matrix:\n  - id: first\n    sink: { config: { table_name: events_first } }\n  \
         - id: live\n    depends_on: [first]\n    legacy_state_ids: [old]\n    \
         sla: { min_rows_per_run: 1000 }\n",
    );
    let cfg = faucet_cli::config::parse_with_extension(&yaml, "yaml").expect("config parses");
    let store = faucet_cli::state::build_state_store(cfg.pipeline.state.as_ref().unwrap())
        .await
        .unwrap();
    store.put("bf::old", &json!("2026-07-04")).await.unwrap();

    let mut o = opts(time_range("2026-06-01", "2026-06-03", 1));
    o.row = Some("live".into());
    let out = run_backfill(&cfg, o)
        .await
        .expect("backfill of a dependent row runs");
    assert_eq!(
        (out.succeeded, out.failed),
        (2, 0),
        "unit outcomes: {:?}",
        out.units
    );
    assert_eq!(dst_row_count(&dst).await, 4);

    assert_eq!(
        store.get("bf::old").await.unwrap(),
        Some(json!("2026-07-04")),
        "the live row's pre-rename bookmark stays for the live row"
    );
    let hash = faucet_cli::backfill::plan::range_hash(&out.descriptor);
    for unit in &out.units {
        let key = unit_state_key("bf", &hash, &unit.unit);
        let held = store.get(&key).await.unwrap();
        assert_ne!(held, Some(json!("2026-07-04")), "{key}");
        assert!(
            store
                .get(&format!("{key}::__sla__"))
                .await
                .unwrap()
                .is_none(),
            "no per-unit SLA history under {key}"
        );
    }
}

fn bookmark_config(src: &str, dst: &str, state_dir: &Path) -> PipelineConfig {
    let mut cfg = config(src, dst, state_dir);
    cfg.pipeline.source.as_mut().unwrap().config["query"] =
        json!("SELECT id, day, amount FROM events");
    cfg
}

fn bounded_bookmark(field: &str) -> BackfillRange {
    BackfillRange::Bookmark {
        from: json!(1),
        to: Some(json!(10)),
        field: Some(field.into()),
    }
}

#[tokio::test]
async fn a_time_backfill_cannot_resume_into_a_different_destination() {
    let dir = tempfile::tempdir().unwrap();
    let (src, dst_a) = seed(dir.path()).await;
    let other = tempfile::tempdir().unwrap();
    let (_, dst_b) = seed(other.path()).await;
    let mut cfg = config(&src, &dst_a, &dir.path().join("state"));
    let mut staging = cfg.pipeline.sink.clone().unwrap();
    staging.config["database_url"] = json!(format!("sqlite://{dst_b}?mode=rwc"));
    cfg.pipeline.sinks.insert("staging".into(), staging);

    let range = time_range("2026-06-01", "2026-06-02", 1);
    let first = run_backfill(&cfg, opts(range.clone())).await.unwrap();
    assert_eq!(first.succeeded, 1);
    assert_eq!(dst_row_count(&dst_a).await, 2);

    let staging_options = || BackfillOptions {
        into_sink: Some("staging".into()),
        ..opts(range.clone())
    };
    let error = run_backfill(
        &cfg,
        BackfillOptions {
            resume: true,
            ..staging_options()
        },
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("no saved backfill progress"),
        "{error}"
    );
    assert_eq!(dst_row_count(&dst_b).await, 0);

    let second = run_backfill(&cfg, staging_options()).await.unwrap();
    assert_eq!((second.succeeded, second.skipped), (1, 0));
    assert_eq!(dst_row_count(&dst_b).await, 2);
    assert_ne!(first.descriptor, second.descriptor);
}

#[tokio::test]
async fn a_different_bookmark_field_cannot_inherit_an_interrupted_units_cursor() {
    use faucet_core::StateStore;
    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let cfg = bookmark_config(&src, &dst, &state_dir);
    let store = faucet_core::FileStateStore::new(&state_dir);

    let first = run_backfill(&cfg, opts(bounded_bookmark("id")))
        .await
        .unwrap();
    assert_eq!(first.succeeded, 1);
    let hash = faucet_cli::backfill::plan::range_hash(&first.descriptor);
    let old_marker_key = marker_key("bf", &hash);
    let old_unit_key = unit_state_key("bf", &hash, "bookmark");
    let mut marker =
        BackfillState::from_value(store.get(&old_marker_key).await.unwrap().unwrap()).unwrap();
    marker.mark_failed("bookmark", "interrupted after checkpoint");
    store
        .put(&old_marker_key, &marker.to_value().unwrap())
        .await
        .unwrap();
    store.put(&old_unit_key, &json!(500)).await.unwrap();

    let mut changed = opts(bounded_bookmark("amount"));
    changed.resume = true;
    let error = run_backfill(&cfg, changed).await.unwrap_err();
    assert!(
        error.to_string().contains("no saved backfill progress"),
        "{error}"
    );

    let second = run_backfill(&cfg, opts(bounded_bookmark("amount")))
        .await
        .unwrap();
    assert_eq!((second.succeeded, second.skipped), (1, 0));
    let hash = faucet_cli::backfill::plan::range_hash(&second.descriptor);
    let new_unit_key = unit_state_key("bf", &hash, "bookmark");
    assert_ne!(new_unit_key, old_unit_key);
    assert_eq!(store.get(&new_unit_key).await.unwrap(), Some(json!(1)));
    assert_eq!(store.get(&old_unit_key).await.unwrap(), Some(json!(500)));

    let mut original = opts(bounded_bookmark("id"));
    original.resume = true;
    let resumed = run_backfill(&cfg, original).await.unwrap();
    assert_eq!(resumed.succeeded, 1);
    assert_eq!(resumed.units[0].start, first.units[0].start);
    assert_eq!(store.get(&old_unit_key).await.unwrap(), Some(json!(500)));
}

#[tokio::test]
async fn a_completed_bounded_bookmark_resume_does_not_open_the_source() {
    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let cfg = bookmark_config(&src, &dst, &dir.path().join("state"));
    let first = run_backfill(&cfg, opts(bounded_bookmark("id")))
        .await
        .unwrap();
    assert_eq!(first.succeeded, 1);
    std::fs::rename(&src, dir.path().join("unavailable.db")).unwrap();

    let mut resume = opts(bounded_bookmark("id"));
    resume.resume = true;
    let outcome = run_backfill(&cfg, resume).await.unwrap();
    assert_eq!(
        (outcome.succeeded, outcome.skipped, outcome.failed),
        (0, 1, 0)
    );
    assert!(!Path::new(&src).exists());
    assert_eq!(dst_row_count(&dst).await, 6);

    let preview = BackfillOptions {
        resume: true,
        dry_run: true,
        ..opts(bounded_bookmark("id"))
    };
    let plan = run_backfill(&cfg, preview).await.unwrap();
    assert_eq!(plan.units[0].outcome, "skipped");
    assert_eq!(plan.units[0].start, first.units[0].start);
    assert_eq!(plan.units[0].end, first.units[0].end);
}

#[tokio::test]
async fn legacy_bookmark_progress_requires_restart_and_is_preserved() {
    use faucet_core::StateStore;
    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let cfg = bookmark_config(&src, &dst, &state_dir);
    let store = faucet_core::FileStateStore::new(&state_dir);
    let legacy_descriptor = "bookmark|1|10|row-0";
    let hash = faucet_cli::backfill::plan::range_hash(legacy_descriptor);
    let marker = marker_key("bf", &hash);
    let unit = unit_state_key("bf", &hash, "bookmark");
    let legacy = json!({
        "descriptor": legacy_descriptor,
        "units": {"bookmark": {"status": "done_range", "end": "2026-06-01T00:00:00Z"}}
    });
    store.put(&marker, &legacy).await.unwrap();
    store.put(&unit, &json!(500)).await.unwrap();

    let mut resume = opts(bounded_bookmark("id"));
    resume.resume = true;
    let error = run_backfill(&cfg, resume).await.unwrap_err();
    assert!(error.to_string().contains("--restart"), "{error}");
    assert_eq!(dst_row_count(&dst).await, 0);

    let restart = BackfillOptions {
        restart: true,
        ..opts(bounded_bookmark("id"))
    };
    let restarted = run_backfill(&cfg, restart).await.unwrap();
    assert_eq!((restarted.succeeded, restarted.skipped), (1, 0));
    assert_eq!(dst_row_count(&dst).await, 6);
    assert_eq!(store.get(&marker).await.unwrap(), Some(legacy));
    assert_eq!(store.get(&unit).await.unwrap(), Some(json!(500)));
}

#[cfg(feature = "sink-http")]
#[tokio::test]
async fn changed_resolved_sink_credentials_require_fresh_backfill_progress() {
    use faucet_core::StateStore;
    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let mut cfg = config(&src, &dst, &state_dir);
    let sink = cfg.pipeline.sink.as_mut().unwrap();
    sink.kind = "http".into();
    sink.config = json!({
        "url": "https://destination.invalid/records",
        "auth": {"type": "bearer", "config": {"token": "fixture-before-rotation"}}
    });
    let range = time_range("2026-06-01", "2026-06-02", 1);
    let preview = BackfillOptions {
        dry_run: true,
        ..opts(range.clone())
    };
    let first = run_backfill(&cfg, preview).await.unwrap();
    assert!(!first.descriptor.contains("fixture-before-rotation"));
    let store = faucet_core::FileStateStore::new(&state_dir);
    let hash = faucet_cli::backfill::plan::range_hash(&first.descriptor);
    let mut marker = BackfillState::new(first.descriptor);
    marker.mark_done(&first.units[0].unit);
    store
        .put(&marker_key("bf", &hash), &marker.to_value().unwrap())
        .await
        .unwrap();
    cfg.pipeline.sink.as_mut().unwrap().config["auth"]["config"]["token"] =
        json!("fixture-after-rotation");

    let resume = BackfillOptions {
        resume: true,
        ..opts(range)
    };
    let error = run_backfill(&cfg, resume).await.unwrap_err().to_string();
    assert!(error.contains("no saved backfill progress"), "{error}");
    assert!(!error.contains("fixture-after-rotation"));
}

#[tokio::test]
async fn a_held_progress_lease_blocks_restart_but_allows_preview() {
    use faucet_cli::pipeline_state::lease::try_acquire;
    use faucet_core::StateStore;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let cfg = bookmark_config(&src, &dst, &state_dir);
    let preview = || BackfillOptions {
        dry_run: true,
        ..opts(bounded_bookmark("id"))
    };

    let store = Arc::new(faucet_core::FileStateStore::new(&state_dir));
    let plan = run_backfill(&cfg, preview()).await.unwrap();
    let hash = faucet_cli::backfill::plan::range_hash(&plan.descriptor);
    let marker = marker_key("bf", &hash);
    let unit = unit_state_key("bf", &hash, "bookmark");
    store.put(&unit, &json!(500)).await.unwrap();
    let guard = try_acquire(store.clone(), &marker, "other-backfill", false)
        .await
        .unwrap()
        .unwrap();
    let restart = BackfillOptions {
        restart: true,
        ..opts(bounded_bookmark("id"))
    };
    let error = run_backfill(&cfg, restart).await.unwrap_err();
    assert!(matches!(error, faucet_cli::error::CliError::LeaseHeld(_)));
    let held_plan = run_backfill(&cfg, preview()).await.unwrap();
    assert_eq!(held_plan.descriptor, plan.descriptor);
    assert_eq!(held_plan.units[0].outcome, "pending");
    assert_eq!(store.get(&marker).await.unwrap(), None);
    assert_eq!(store.get(&unit).await.unwrap(), Some(json!(500)));
    assert_eq!(dst_row_count(&dst).await, 0);
    guard.release().await;
}

#[tokio::test]
async fn restart_refuses_a_marker_with_a_mismatched_identity_or_missing_clock() {
    use faucet_core::StateStore;

    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = seed(dir.path()).await;
    let state_dir = dir.path().join("state");
    let cfg = bookmark_config(&src, &dst, &state_dir);
    let range = bounded_bookmark("id");
    let preview = BackfillOptions {
        dry_run: true,
        ..opts(range.clone())
    };
    let plan = run_backfill(&cfg, preview).await.unwrap();
    let hash = faucet_cli::backfill::plan::range_hash(&plan.descriptor);
    let marker = marker_key("bf", &hash);
    let unit = unit_state_key("bf", &hash, "bookmark");
    let store = faucet_core::FileStateStore::new(&state_dir);
    store.put(&unit, &json!(500)).await.unwrap();

    for (descriptor, expected) in [
        ("another-backfill", "different identity"),
        (&plan.descriptor, "missing its bookmark clock"),
    ] {
        let stored = BackfillState::new(descriptor).to_value().unwrap();
        store.put(&marker, &stored).await.unwrap();
        let restart = BackfillOptions {
            restart: true,
            ..opts(range.clone())
        };
        let error = run_backfill(&cfg, restart).await.unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
        assert_eq!(store.get(&marker).await.unwrap(), Some(stored));
        assert_eq!(store.get(&unit).await.unwrap(), Some(json!(500)));
    }
    assert_eq!(dst_row_count(&dst).await, 0);
}
