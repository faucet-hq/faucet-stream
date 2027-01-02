//! End-to-end content verification (#701) and run rollback (#706) through the
//! real CLI path: config → `expand` → `run_expanded` → `verify` / `rollback`.
//!
//! SQLite on both sides, so no Docker. The sink-level SQL is covered by
//! `faucet-sink-sqlite`'s own tests and the pure diff/journal logic by
//! `faucet-core`'s; what these prove is the wiring in between — the executor
//! injects the rollback spec and marker, a run's rows come back out again, the
//! verifier finds an injected drift and repairs exactly it, and the load-time
//! gates fire.

use faucet_cli::config::PipelineConfig;
use faucet_cli::executor::{ExecuteOptions, RunSummary, run_expanded};
use faucet_cli::expand::expand;
use faucet_cli::rollback::{RollbackInputs, RollbackSpec};
use faucet_cli::verify::{VerifyInputs, VerifySpec};
use sqlx::Row;
use std::path::Path;

fn opts(name: &str, cfg: &PipelineConfig) -> ExecuteOptions {
    ExecuteOptions {
        legacy_state_writes: false,
        force_lease: false,
        pipeline_name: name.into(),
        run_id: None,
        execution: None,
        concurrency: None,
        dry_run: false,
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
        verify: cfg.verify.clone(),
        rollback: cfg.rollback.clone(),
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
    }
}

async fn exec(db: &str, sql: &str) {
    let pool = sqlx::SqlitePool::connect(db).await.unwrap();
    sqlx::query(sql).execute(&pool).await.unwrap();
    pool.close().await;
}

/// `(id, name)` rows of `dst`, by id.
async fn rows(db: &str) -> Vec<(i64, String)> {
    let pool = sqlx::SqlitePool::connect(db).await.unwrap();
    let out = sqlx::query("SELECT id, name FROM dst ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get::<i64, _>("id"), r.get::<String, _>("name")))
        .collect();
    pool.close().await;
    out
}

async fn count(db: &str, sql: &str) -> i64 {
    let pool = sqlx::SqlitePool::connect(db).await.unwrap();
    let n: i64 = sqlx::query_scalar(sql).fetch_one(&pool).await.unwrap();
    pool.close().await;
    n
}

/// A sqlite → sqlite upsert pipeline with a `file` state store, plus the
/// given extra top-level blocks.
fn config_yaml(src: &str, dst: &str, state_dir: &Path, write_mode: &str, extra: &str) -> String {
    let key = if write_mode == "append" {
        ""
    } else {
        "\n      key: [id]"
    };
    format!(
        r#"
version: 1
name: mirror
pipeline:
  source:
    type: sqlite
    config:
      database_url: "{src}"
      query: "SELECT id, name FROM src ORDER BY id"
  sink:
    type: sqlite
    config:
      database_url: "{dst}"
      table_name: dst
      column_mapping: auto_map
      write_mode: {write_mode}{key}
  state:
    type: file
    config:
      path: "{}"
{extra}
"#,
        state_dir.display()
    )
}

fn load(yaml: &str) -> PipelineConfig {
    PipelineConfig::from_text(yaml, Path::new("mirror.yaml")).unwrap()
}

async fn run(cfg: &PipelineConfig) -> RunSummary {
    run_expanded(expand(cfg).unwrap(), opts("mirror", cfg))
        .await
        .unwrap()
}

struct Dbs {
    _dir: tempfile::TempDir,
    src: String,
    dst: String,
    state: std::path::PathBuf,
}

async fn fresh() -> Dbs {
    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    exec(&src, "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)").await;
    exec(
        &src,
        "INSERT INTO src VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four')",
    )
    .await;
    exec(
        &dst,
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let state = dir.path().join("state");
    Dbs {
        _dir: dir,
        src,
        dst,
        state,
    }
}

// ───────────────────────────── verify ─────────────────────────────

#[tokio::test]
async fn verify_finds_and_repairs_injected_drift() {
    let d = fresh().await;
    let cfg = load(&config_yaml(&d.src, &d.dst, &d.state, "upsert", ""));
    let summary = run(&cfg).await;
    assert!(!summary.had_failures(), "{summary:?}");
    assert_eq!(rows(&d.dst).await.len(), 4);

    let inputs = || VerifyInputs {
        row: None,
        repair: false,
        allow_delete: false,
        dry_run: false,
        pipeline_name: "mirror".into(),
        execution: None,
        auth: Default::default(),
        clock: chrono::Utc::now().fixed_offset(),
    };
    // A faithful mirror verifies equal, in range mode, matching only digests.
    let ok = faucet_cli::verify::verify(&cfg, &VerifySpec::default(), inputs())
        .await
        .unwrap();
    assert!(ok.report.equal(), "{ok:?}");
    assert_eq!(ok.strategy, "range");
    assert_eq!(ok.key, vec!["id".to_string()]);

    // Inject drift downstream: a changed value, a deleted row, an extra row.
    exec(&d.dst, "UPDATE dst SET name = 'TWO' WHERE id = 2").await;
    exec(&d.dst, "DELETE FROM dst WHERE id = 3").await;
    exec(&d.dst, "INSERT INTO dst (id, name) VALUES (9, 'ghost')").await;

    let bad = faucet_cli::verify::verify(&cfg, &VerifySpec::default(), inputs())
        .await
        .unwrap();
    let (missing, extra, changed, dup) = bad.report.tally();
    assert_eq!((missing, extra, changed, dup), (1, 1, 1, 0), "{bad:?}");
    let changed_key = bad
        .report
        .differences
        .iter()
        .find(|df| matches!(df.kind, faucet_core::diff::DifferenceKind::Changed { .. }))
        .unwrap();
    assert_eq!(changed_key.key["id"], 2);
    assert!(bad.report.ranges_differing >= 1);

    // Repair without delete: the changed and missing keys are re-synced; the
    // ghost row stays.
    let repaired = faucet_cli::verify::verify(
        &cfg,
        &VerifySpec::default(),
        VerifyInputs {
            repair: true,
            ..inputs()
        },
    )
    .await
    .unwrap();
    assert_eq!(repaired.report.repaired_upserts, Some(2), "{repaired:?}");
    assert_eq!(repaired.report.repaired_deletes, Some(0));
    assert_eq!(
        rows(&d.dst).await,
        vec![
            (1, "one".into()),
            (2, "two".into()),
            (3, "three".into()),
            (4, "four".into()),
            (9, "ghost".into())
        ]
    );
    // Now with --allow-delete the ghost goes too, and a re-verify is clean.
    let repaired = faucet_cli::verify::verify(
        &cfg,
        &VerifySpec::default(),
        VerifyInputs {
            repair: true,
            allow_delete: true,
            ..inputs()
        },
    )
    .await
    .unwrap();
    assert_eq!(repaired.report.repaired_deletes, Some(1), "{repaired:?}");
    let clean = faucet_cli::verify::verify(&cfg, &VerifySpec::default(), inputs())
        .await
        .unwrap();
    assert!(clean.report.equal(), "{clean:?}");
}

/// A repair of a row that follows another (`depends_on`) runs on its own.
#[tokio::test]
async fn verify_repairs_a_row_that_depends_on_another() {
    let d = fresh().await;
    exec(
        &d.dst,
        "CREATE TABLE first_dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "matrix:\n  - id: first\n    sink: { config: { table_name: first_dst } }\n  \
         - id: second\n    depends_on: [first]",
    ));
    let summary = run(&cfg).await;
    assert!(!summary.had_failures(), "{summary:?}");
    exec(&d.dst, "DELETE FROM dst WHERE id = 3").await;
    let repaired = faucet_cli::verify::verify(
        &cfg,
        &VerifySpec::default(),
        VerifyInputs {
            row: Some("second".into()),
            repair: true,
            allow_delete: false,
            dry_run: false,
            pipeline_name: "mirror".into(),
            execution: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
        },
    )
    .await
    .expect("the repair of a dependent row runs");
    assert_eq!(repaired.report.repaired_upserts, Some(1), "{repaired:?}");
    assert_eq!(rows(&d.dst).await.len(), 4);
}

#[tokio::test]
async fn verify_post_run_fails_a_drifted_run_and_can_be_downgraded() {
    let d = fresh().await;
    // First a clean run so the destination exists, then drift it.
    let base = load(&config_yaml(&d.src, &d.dst, &d.state, "upsert", ""));
    assert!(!run(&base).await.had_failures());
    exec(&d.dst, "INSERT INTO dst (id, name) VALUES (9, 'ghost')").await;

    let strict = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "verify: {}",
    ));
    let summary = run(&strict).await;
    let err = summary.invocations[0].error.clone().expect("run must fail");
    assert!(
        err.contains("content verification found 1 differing key"),
        "{err}"
    );
    assert!(err.contains("1 extra in destination"), "{err}");

    let lenient = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "verify:\n  fail_on_difference: false",
    ));
    assert!(!run(&lenient).await.had_failures());

    // `repair: true` + `allow_delete: true` heals it inside the run itself —
    // and a fully repaired drift keeps the run green even when differences
    // would otherwise fail it.
    let healing = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "verify:\n  repair: true\n  allow_delete: true",
    ));
    let summary = run(&healing).await;
    assert!(!summary.had_failures(), "{summary:?}");
    assert_eq!(rows(&d.dst).await.len(), 4, "the ghost row was deleted");
    // Without `allow_delete` the ghost stays and the run fails: the repair
    // could not cover every difference.
    exec(&d.dst, "INSERT INTO dst (id, name) VALUES (9, 'ghost')").await;
    let partial = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "verify:\n  repair: true",
    ));
    let err = run(&partial).await.invocations[0]
        .error
        .clone()
        .expect("must fail");
    assert!(err.contains("repaired: 0 upsert(s), 0 delete(s)"), "{err}");
}

#[tokio::test]
async fn verify_refuses_a_keyless_row_and_validates_its_block() {
    let d = fresh().await;
    let cfg = load(&config_yaml(&d.src, &d.dst, &d.state, "append", ""));
    let err = faucet_cli::verify::verify(
        &cfg,
        &VerifySpec::default(),
        VerifyInputs {
            row: None,
            repair: false,
            allow_delete: false,
            dry_run: false,
            pipeline_name: "mirror".into(),
            execution: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("no key"), "{err}");

    // An explicit key over an append sink works (the key is only for matching).
    let keyed = VerifySpec {
        key: vec!["id".into()],
        ..VerifySpec::default()
    };
    exec(&d.dst, "INSERT INTO dst (id, name) VALUES (1, 'one')").await;
    let out = faucet_cli::verify::verify(
        &cfg,
        &keyed,
        VerifyInputs {
            row: None,
            repair: false,
            allow_delete: false,
            dry_run: false,
            pipeline_name: "mirror".into(),
            execution: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        out.report.tally().0,
        3,
        "three source rows missing downstream"
    );

    let bad = config_yaml(&d.src, &d.dst, &d.state, "append", "verify:\n  ranges: 0");
    let err = expand(&load(&bad)).unwrap_err();
    assert!(err.to_string().contains("ranges"), "{err}");
}

// ───────────────────────────── rollback ─────────────────────────────

#[tokio::test]
async fn upsert_run_is_undone_and_the_bookmark_rewound() {
    let d = fresh().await;
    // Seed a prior state of the destination the run will change.
    exec(
        &d.dst,
        "INSERT INTO dst VALUES (1, 'old-one', 'r0'), (2, 'old-two', 'r0')",
    )
    .await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let summary = run(&cfg).await;
    assert!(!summary.had_failures(), "{summary:?}");
    let run_id = summary.invocations[0].run_id.clone().expect("run id");
    assert_eq!(rows(&d.dst).await.len(), 4);
    assert_eq!(
        count(
            &d.dst,
            "SELECT count(*) FROM dst WHERE _faucet_run_id IS NOT NULL"
        )
        .await,
        4,
        "the run-id column was stamped without a metadata_columns block"
    );
    assert_eq!(
        count(&d.dst, "SELECT count(*) FROM _faucet_run_journal").await,
        4
    );

    let listed = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].run_id, run_id);
    assert_eq!(listed[0].mode, faucet_core::rollback::RollbackMode::Upsert);

    let inputs = |dry_run: bool, force: bool| RollbackInputs {
        run_id: run_id.clone(),
        row: None,
        dry_run,
        force,
        pipeline_name: "mirror".into(),
        auth: Default::default(),
    };
    let dry = faucet_cli::rollback::rollback(&cfg, inputs(true, false))
        .await
        .unwrap();
    assert!(!dry.outcome.applied && dry.dry_run);
    assert_eq!((dry.outcome.deleted, dry.outcome.restored), (2, 2));
    assert_eq!(rows(&d.dst).await.len(), 4, "dry run changed nothing");

    let report = faucet_cli::rollback::rollback(&cfg, inputs(false, false))
        .await
        .unwrap();
    assert!(report.outcome.applied, "{report:?}");
    assert!(report.bookmark_rewound && !report.token_rewound);
    assert_eq!(
        rows(&d.dst).await,
        vec![(1, "old-one".into()), (2, "old-two".into())]
    );
    assert_eq!(
        count(&d.dst, "SELECT count(*) FROM _faucet_run_journal").await,
        0
    );
    assert!(
        faucet_cli::rollback::list(&cfg, "mirror", None)
            .await
            .unwrap()
            .is_empty()
    );
    let again = faucet_cli::rollback::rollback(&cfg, inputs(false, false))
        .await
        .unwrap_err();
    assert!(again.to_string().contains("no undoable run"), "{again}");
}

#[tokio::test]
async fn undoing_the_newest_run_rewinds_its_bookmark_and_watermark() {
    use faucet_core::StateStore;
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let summary = run(&cfg).await;
    let run_id = summary.invocations[0].run_id.clone().unwrap();
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    // Model a run that started from a stored bookmark under exactly-once.
    let store = faucet_core::FileStateStore::new(&d.state);
    let key = faucet_cli::rollback::state::marker_key(&marker.state_key, &run_id);
    let mut stored = store.get(&key).await.unwrap().unwrap();
    stored["bookmark_before"] = serde_json::json!({"id": 2});
    stored["delivery"] = serde_json::json!("exactly_once");
    stored["token_before"] = serde_json::json!("00000000000000000001");
    store.put(&key, &stored).await.unwrap();

    let report = faucet_cli::rollback::rollback(
        &cfg,
        RollbackInputs {
            run_id,
            row: None,
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap();
    assert!(
        report.bookmark_rewound && report.token_rewound,
        "{report:?}"
    );
    assert_eq!(
        store.get(&marker.state_key).await.unwrap(),
        Some(serde_json::json!({"id": 2}))
    );
    assert_eq!(
        count(
            &d.dst,
            "SELECT count(*) FROM _faucet_commit_token WHERE token = '00000000000000000001'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn rollback_is_blocked_by_a_later_run_unless_forced() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let first = run(&cfg).await;
    let first_id = first.invocations[0].run_id.clone().unwrap();
    // A second run changes key 2 (and re-stamps every key it touches).
    exec(&d.src, "UPDATE src SET name = 'deux' WHERE id = 2").await;
    let second = run(&cfg).await;
    assert!(!second.had_failures());

    let report = faucet_cli::rollback::rollback(
        &cfg,
        RollbackInputs {
            run_id: first_id.clone(),
            row: Some("row-0".into()),
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap();
    assert!(report.blocked(), "{report:?}");
    assert_eq!(
        report.outcome.conflicts, 4,
        "every key was re-upserted by run 2"
    );
    assert_eq!(rows(&d.dst).await.len(), 4, "blocked: untouched");

    let forced = faucet_cli::rollback::rollback(
        &cfg,
        RollbackInputs {
            run_id: first_id,
            row: None,
            dry_run: false,
            force: true,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap();
    assert!(forced.outcome.applied);
    // The first run created every key (the table was empty) → all deleted.
    assert_eq!(forced.outcome.deleted, 4);
    assert!(rows(&d.dst).await.is_empty());
}

#[tokio::test]
async fn a_rollback_is_refused_while_a_run_of_the_row_holds_its_lease() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let first = run(&cfg).await;
    let run_id = first.invocations[0].run_id.clone().unwrap();
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let store: std::sync::Arc<dyn faucet_core::StateStore> =
        std::sync::Arc::new(faucet_core::FileStateStore::new(&d.state));
    let live = faucet_cli::pipeline_state::lease::try_acquire(
        std::sync::Arc::clone(&store),
        &marker.state_key,
        "a-live-run",
        false,
    )
    .await
    .unwrap()
    .expect("the test takes the lease");
    let inputs = |dry_run| RollbackInputs {
        run_id: run_id.clone(),
        row: None,
        dry_run,
        force: false,
        pipeline_name: "mirror".into(),
        auth: Default::default(),
    };
    let err = faucet_cli::rollback::rollback(&cfg, inputs(false))
        .await
        .unwrap_err();
    assert!(
        matches!(err, faucet_cli::error::CliError::LeaseHeld(_)),
        "{err}"
    );
    assert_eq!(rows(&d.dst).await.len(), 4, "refused: untouched");
    // A dry run changes nothing, so it needs no lease.
    faucet_cli::rollback::rollback(&cfg, inputs(true))
        .await
        .unwrap();
    live.release().await;
    let report = faucet_cli::rollback::rollback(&cfg, inputs(false))
        .await
        .unwrap();
    assert!(report.outcome.applied, "{report:?}");
}

#[tokio::test]
async fn append_and_overwrite_runs_are_undone() {
    let d = fresh().await;
    // An append destination has no primary key: the same ids land twice.
    exec(&d.dst, "DROP TABLE dst").await;
    exec(
        &d.dst,
        "CREATE TABLE dst (id INTEGER, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let append = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "append",
        "rollback: {}",
    ));
    let s1 = run(&append).await;
    let id1 = s1.invocations[0].run_id.clone().unwrap();
    let s2 = run(&append).await;
    assert!(!s2.had_failures());
    let id2 = s2.invocations[0].run_id.clone().unwrap();
    assert_eq!(rows(&d.dst).await.len(), 8, "append twice");
    let undo = |run_id: String, force: bool| RollbackInputs {
        run_id,
        row: None,
        dry_run: false,
        force,
        pipeline_name: "mirror".into(),
        auth: Default::default(),
    };
    // Run 1 is not the newest: undoing it would rewind the bookmark past run 2.
    let refused = faucet_cli::rollback::rollback(&append, undo(id1.clone(), false))
        .await
        .unwrap();
    assert!(refused.blocked(), "{refused:?}");
    assert_eq!(refused.later_runs, vec![id2.clone()]);
    assert!(!refused.outcome.applied);
    assert!(refused.outcome.note.as_deref().unwrap().contains(&id2));
    assert_eq!(rows(&d.dst).await.len(), 8, "refused: untouched");

    let report = faucet_cli::rollback::rollback(&append, undo(id1, true))
        .await
        .unwrap();
    assert_eq!((report.outcome.deleted, report.outcome.applied), (4, true));
    assert!(
        !report.bookmark_rewound,
        "a forced undo of an older run keeps the later run's bookmark"
    );
    assert_eq!(
        rows(&d.dst).await.len(),
        4,
        "only the first run's rows went"
    );
    // Run 2 is the newest: it would roll back without force.
    let mut dry = undo(id2, false);
    dry.dry_run = true;
    let newest = faucet_cli::rollback::rollback(&append, dry).await.unwrap();
    assert!(!newest.blocked(), "{newest:?}");
    assert!(newest.later_runs.is_empty());
    assert_eq!(newest.outcome.deleted, 4);

    // Overwrite: the replaced table is kept and swapped back.
    let overwrite = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "overwrite",
        "rollback: {}",
    ));
    exec(&d.src, "DELETE FROM src WHERE id > 1").await;
    let s3 = run(&overwrite).await;
    assert!(!s3.had_failures(), "{s3:?}");
    let id3 = s3.invocations[0].run_id.clone().unwrap();
    assert_eq!(rows(&d.dst).await.len(), 1);
    let report = faucet_cli::rollback::rollback(
        &overwrite,
        RollbackInputs {
            run_id: id3,
            row: None,
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(report.mode, faucet_core::rollback::RollbackMode::Overwrite);
    assert!(report.outcome.applied, "{report:?}");
    assert_eq!(
        rows(&d.dst).await.len(),
        4,
        "the four appended rows are back"
    );
    assert_eq!(
        count(
            &d.dst,
            "SELECT count(*) FROM sqlite_master WHERE name = 'dst__faucet_prev'"
        )
        .await,
        0
    );
}

/// A rollback whose config now names a different database is refused before
/// it touches anything: the bookmark stays, since the rows are still in the
/// old destination and an append run would load them twice.
#[tokio::test]
async fn a_refused_drifted_rollback_leaves_the_bookmark_and_marker() {
    use faucet_core::StateStore;
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let summary = run(&cfg).await;
    let run_id = summary.invocations[0].run_id.clone().unwrap();
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let store = faucet_core::FileStateStore::new(&d.state);
    store
        .put(&marker.state_key, &serde_json::json!({"seen": 4}))
        .await
        .unwrap();
    let other = format!(
        "sqlite://{}?mode=rwc",
        d.state.parent().unwrap().join("moved.db").display()
    );
    let drifted = load(&config_yaml(
        &d.src,
        &other,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let err = faucet_cli::rollback::rollback(
        &drifted,
        RollbackInputs {
            run_id: run_id.clone(),
            row: None,
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("but the sink config now addresses"),
        "{err}"
    );
    assert_eq!(
        store.get(&marker.state_key).await.unwrap(),
        Some(serde_json::json!({"seen": 4}))
    );
    assert_eq!(
        rows(&d.dst).await.len(),
        4,
        "the original rows are untouched"
    );
    let still = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap();
    assert_eq!(still[0].run_id, run_id, "the run stays undoable");
}

/// A failing run does not evict the oldest undoable run (#789 CLI-98).
#[tokio::test]
async fn a_failing_run_keeps_every_undoable_run() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback:\n  retain: 1",
    ));
    let first = run(&cfg).await.invocations[0].run_id.clone().unwrap();
    exec(&d.src, "DROP TABLE src").await;
    let failed = run(&cfg).await;
    assert!(failed.had_failures(), "{failed:?}");
    let listed: Vec<String> = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.run_id)
        .collect();
    assert!(listed.contains(&first), "{listed:?}");
    exec(
        &d.src,
        "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)",
    )
    .await;
    exec(&d.src, "INSERT INTO src VALUES (9, 'nine')").await;
    let ok = run(&cfg).await;
    assert!(!ok.had_failures(), "{ok:?}");
    let listed = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1, "a success prunes to `retain`");
    assert_eq!(listed[0].run_id, ok.invocations[0].run_id.clone().unwrap());
}

#[tokio::test]
async fn rollback_gates_fire_at_load_time() {
    let d = fresh().await;
    // No state block.
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "rollback: {}").replace(
        "  state:\n    type: file\n",
        "  state_disabled:\n    type: file\n",
    );
    let no_state = format!(
        r#"
version: 1
name: mirror
pipeline:
  source: {{ type: sqlite, config: {{ database_url: "{}", query: "SELECT 1 AS id" }} }}
  sink: {{ type: sqlite, config: {{ database_url: "{}", table_name: dst, column_mapping: auto_map }} }}
rollback: {{}}
"#,
        d.src, d.dst
    );
    let _ = yaml;
    let err = expand(&load(&no_state)).unwrap_err();
    assert!(err.to_string().contains("needs a `state:` block"), "{err}");

    let memory = no_state.replace("rollback: {}", "  state: { type: memory }\nrollback: {}");
    let err = expand(&load(&memory)).unwrap_err();
    assert!(err.to_string().contains("`memory` state store"), "{err}");

    let jsonl = format!(
        r#"
version: 1
name: mirror
pipeline:
  source: {{ type: sqlite, config: {{ database_url: "{}", query: "SELECT 1 AS id" }} }}
  sink: {{ type: jsonl, config: {{ path: "{}" }} }}
  state: {{ type: file, config: {{ path: "{}" }} }}
rollback: {{}}
"#,
        d.src,
        d.state.join("out.jsonl").display(),
        d.state.display()
    );
    let err = expand(&load(&jsonl)).unwrap_err();
    assert!(err.to_string().contains("cannot undo a run"), "{err}");

    let disabled_meta = config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}\nmetadata_columns:\n  enabled: false",
    );
    let err = expand(&load(&disabled_meta)).unwrap_err();
    assert!(err.to_string().contains("run_id"), "{err}");

    let retain0 = config_yaml(&d.src, &d.dst, &d.state, "upsert", "rollback:\n  retain: 0");
    let err = expand(&load(&retain0)).unwrap_err();
    assert!(err.to_string().contains("retain"), "{err}");

    // `enabled: false` switches everything off, gates included.
    let off = config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback:\n  enabled: false",
    );
    let nodes = expand(&load(&off)).unwrap();
    assert!(nodes[0].metadata_columns.is_none());
    let on = expand(&load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    )))
    .unwrap();
    assert_eq!(
        on[0].metadata_columns.as_ref().unwrap().columns,
        vec![faucet_core::MetadataColumn::RunId]
    );
    let _ = RollbackSpec::default();
}

// ───────────────────────── command layer ─────────────────────────

/// The `faucet verify` / `faucet rollback` entry points over a config file:
/// exit-code mapping (`VerifyFailed` / `RollbackBlocked`), `--json`, `--list`,
/// and the "no undoable run" refusal.
#[tokio::test]
async fn verify_and_rollback_commands_over_a_config_file() {
    use faucet_cli::cli::{RollbackArgs, VerifyArgs};
    use faucet_cli::error::CliError;

    let d = fresh().await;
    let path = d._dir.path().join("mirror.yaml");
    std::fs::write(
        &path,
        config_yaml(&d.src, &d.dst, &d.state, "upsert", "rollback: {}"),
    )
    .unwrap();
    let cfg = load(&std::fs::read_to_string(&path).unwrap());
    let summary = run(&cfg).await;
    let run_id = summary.invocations[0].run_id.clone().unwrap();

    let verify_args = |json: bool, repair: bool| VerifyArgs {
        params: Default::default(),
        config: Some(path.clone()),
        row: None,
        repair,
        allow_delete: repair,
        dry_run: false,
        max_differences: Some(10),
        clock: None,
        json,
        env_file: None,
        no_env_file: true,
        profile: None,
    };
    // Equal → Ok.
    faucet_cli::commands::verify::run(verify_args(false, false))
        .await
        .unwrap();
    // Drift → VerifyFailed with the differing-key count (human and --json).
    exec(&d.dst, "UPDATE dst SET name = 'TWO' WHERE id = 2").await;
    for json in [false, true] {
        let err = faucet_cli::commands::verify::run(verify_args(json, false))
            .await
            .unwrap_err();
        assert!(
            matches!(err, CliError::VerifyFailed { differences: 1 }),
            "{err}"
        );
    }
    // A repair heals it, but the command still reports what it found.
    let err = faucet_cli::commands::verify::run(verify_args(false, true))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CliError::VerifyFailed { differences: 1 }),
        "{err}"
    );
    faucet_cli::commands::verify::run(verify_args(false, false))
        .await
        .unwrap();

    let rollback_args = |run: Option<String>, list: bool, dry_run: bool, json: bool| RollbackArgs {
        params: Default::default(),
        config: Some(path.clone()),
        run,
        row: None,
        list,
        resume: false,
        dry_run,
        force: false,
        json,
        env_file: None,
        no_env_file: true,
        profile: None,
    };
    faucet_cli::commands::rollback::run(rollback_args(None, true, false, false))
        .await
        .unwrap();
    faucet_cli::commands::rollback::run(rollback_args(None, true, false, true))
        .await
        .unwrap();
    // The repair re-upserted key 2 under another run id → the first run's
    // rollback is blocked, and the command maps that to `RollbackBlocked`.
    let err = faucet_cli::commands::rollback::run(rollback_args(
        Some(run_id.clone()),
        false,
        false,
        true,
    ))
    .await
    .unwrap_err();
    assert!(
        matches!(err, CliError::RollbackBlocked { conflicts: 1 }),
        "{err}"
    );
    // A dry run of a forced rollback is fine and changes nothing.
    let mut forced = rollback_args(Some(run_id.clone()), false, true, false);
    forced.force = true;
    faucet_cli::commands::rollback::run(forced).await.unwrap();
    assert_eq!(rows(&d.dst).await.len(), 4);
    let mut forced = rollback_args(Some(run_id.clone()), false, false, false);
    forced.force = true;
    faucet_cli::commands::rollback::run(forced).await.unwrap();
    assert!(rows(&d.dst).await.is_empty(), "the run created every key");
    // Gone: undoing it again is a config error naming --list.
    let err = faucet_cli::commands::rollback::run(rollback_args(Some(run_id), false, false, false))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no undoable run"), "{err}");
    let err = faucet_cli::commands::rollback::run(rollback_args(None, false, false, false))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("--run"), "{err}");
}

// ───────────────────────── verify options ─────────────────────────

fn spec(yaml: &str) -> VerifySpec {
    faucet_cli::yaml::from_str(yaml).unwrap()
}

fn inputs() -> VerifyInputs {
    VerifyInputs {
        row: None,
        repair: false,
        allow_delete: false,
        dry_run: false,
        pipeline_name: "mirror".into(),
        execution: None,
        auth: Default::default(),
        clock: chrono::Utc::now().fixed_offset(),
    }
}

/// `columns`, an explicit `destination`, a composite key (full mode),
/// `max_differences` truncation and the `max_rows_scanned` budget.
#[tokio::test]
async fn verify_honours_columns_destination_key_and_limits() {
    let d = fresh().await;
    let cfg = load(&config_yaml(&d.src, &d.dst, &d.state, "upsert", ""));
    assert!(!run(&cfg).await.had_failures());

    let only_name = faucet_cli::verify::verify(&cfg, &spec("columns: [name]"), inputs())
        .await
        .unwrap();
    assert!(only_name.report.equal(), "{only_name:?}");

    let dest = format!(
        "destination:\n  type: sqlite\n  config:\n    database_url: \"{}\"\n    query: \"SELECT id, name FROM dst\"\n",
        d.dst
    );
    let explicit = faucet_cli::verify::verify(&cfg, &spec(&dest), inputs())
        .await
        .unwrap();
    assert!(explicit.report.equal(), "{explicit:?}");

    let composite = faucet_cli::verify::verify(&cfg, &spec("key: [id, name]"), inputs())
        .await
        .unwrap();
    assert_eq!(composite.strategy, "full");
    assert!(composite.report.equal());

    exec(&d.dst, "UPDATE dst SET name = upper(name)").await;
    let capped = faucet_cli::verify::verify(&cfg, &spec("max_differences: 1"), inputs())
        .await
        .unwrap();
    assert_eq!(capped.report.differences.len(), 1);
    // The reporting cap is not an incomplete scan: the count of every
    // differing key is kept in `differences_found` (#934 R2-010).
    assert!(!capped.report.truncated, "{capped:?}");
    assert_eq!(capped.report.differences_found, Some(4), "{capped:?}");
    assert_eq!(capped.report.differing_keys(), 4);

    let budget = faucet_cli::verify::verify(
        &cfg,
        &spec("max_rows_scanned: 1\nranges: 4\nleaf_rows: 1"),
        inputs(),
    )
    .await
    .unwrap();
    assert!(budget.report.truncated, "{budget:?}");
}

#[tokio::test]
async fn verify_selects_only_root_rows_with_its_own_diagnostic() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "matrix:\n  - { id: root }\n  - { id: child, parent: root, parent_key: id }",
    ));
    let err = faucet_cli::verify::verify(
        &cfg,
        &VerifySpec::default(),
        VerifyInputs {
            row: Some("child".into()),
            ..inputs()
        },
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("verify: row 'child' needs invocation context"),
        "{err}"
    );
}

#[tokio::test]
async fn verify_repair_keeps_rows_whose_transformed_keys_cross_ranges() {
    let d = fresh().await;
    exec(&d.src, "DELETE FROM src WHERE id > 2").await;
    exec(&d.src, "UPDATE src SET id = 100 WHERE id = 2").await;
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "")
        .replace(
            "SELECT id, name FROM src ORDER BY id",
            "SELECT id, name, CASE WHEN id = 1 THEN 100 ELSE 1 END AS mapped_id FROM src ORDER BY id",
        )
        .replace(
            "  state:\n",
            "  transforms:\n    - { type: select, config: { fields: [mapped_id, name] } }\n    - { type: rename_field, config: { fields: { mapped_id: id } } }\n  state:\n",
        );
    let cfg = load(&yaml);
    assert!(!run(&cfg).await.had_failures());
    let out = faucet_cli::verify::verify(
        &cfg,
        &spec("ranges: 2\nleaf_rows: 1"),
        VerifyInputs {
            repair: true,
            allow_delete: true,
            ..inputs()
        },
    )
    .await
    .unwrap();
    assert_eq!(out.strategy, "full");
    assert!(out.report.equal(), "{out:?}");
    assert_eq!(
        rows(&d.dst).await,
        vec![(1, "two".to_owned()), (100, "one".to_owned())]
    );
}

#[tokio::test]
async fn verify_checks_full_scan_keys_and_explicit_columns_before_repair() {
    let d = fresh().await;
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "");
    let cfg = load(&yaml);
    assert!(!run(&cfg).await.had_failures());

    for (query, verify_spec, expected) in [
        (
            "SELECT id, name FROM src",
            "columns: [typo]",
            "comparison column \"typo\" is absent",
        ),
        (
            "SELECT id, name FROM src",
            "key: [id, missing]",
            "source record has no usable scalar key in column \"missing\"",
        ),
        (
            "SELECT id, NULL AS name FROM src",
            "key: [id, name]",
            "source record has no usable scalar key in column \"name\"",
        ),
    ] {
        let cfg = load(&yaml.replace("SELECT id, name FROM src ORDER BY id", query));
        let err = faucet_cli::verify::verify(
            &cfg,
            &spec(verify_spec),
            VerifyInputs {
                repair: true,
                allow_delete: true,
                ..inputs()
            },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains(expected), "{err}");
    }
    assert_eq!(rows(&d.dst).await.len(), 4);
}

#[tokio::test]
async fn verify_reports_the_explicit_readback_dataset() {
    let d = fresh().await;
    let cfg = load(&config_yaml(&d.src, &d.dst, &d.state, "upsert", ""));
    let out = faucet_cli::verify::verify(
        &cfg,
        &spec(&format!(
            "destination: {{ type: sqlite, config: {{ database_url: \"{}\", query: \"SELECT id, name FROM src\" }} }}",
            d.src
        )),
        inputs(),
    )
    .await
    .unwrap();
    assert!(out.report.equal(), "{out:?}");
    assert!(out.destination.contains("src.db"), "{out:?}");
    assert!(!out.destination.contains("dst.db"), "{out:?}");
}

#[cfg(feature = "contract")]
#[tokio::test]
async fn verify_compares_contract_survivors_without_writing_the_dlq() {
    let d = fresh().await;
    let dlq = d.state.with_file_name("rejected.jsonl");
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "").replace(
        "  state:\n",
        &format!(
            r#"  contract:
    version: "1"
    on_breach: quarantine
    fields:
      - {{ name: name, type: string, required: true, min_length: 4 }}
  dlq:
    sink: {{ type: jsonl, config: {{ path: "{}" }} }}
  state:
"#,
            dlq.display()
        ),
    );
    let cfg = load(&yaml);
    assert!(!run(&cfg).await.had_failures());
    assert_eq!(rows(&d.dst).await.len(), 2);
    let rejected = std::fs::read(&dlq).unwrap();
    let out = faucet_cli::verify::verify(&cfg, &VerifySpec::default(), inputs())
        .await
        .unwrap();
    assert!(out.report.equal(), "{out:?}");
    assert_eq!(out.report.ranges_compared, 1);
    assert_eq!(std::fs::read(&dlq).unwrap(), rejected);

    exec(&d.dst, "INSERT INTO dst (id, name) VALUES (1, 'one')").await;
    let mut repair = inputs();
    repair.repair = true;
    repair.allow_delete = true;
    let out = faucet_cli::verify::verify(&cfg, &VerifySpec::default(), repair)
        .await
        .unwrap();
    assert_eq!(out.report.repaired_deletes, Some(1), "{out:?}");
    assert_eq!(rows(&d.dst).await.len(), 2);
    assert_eq!(
        count(&d.dst, "SELECT count(*) FROM dst WHERE id = 1").await,
        0
    );
    assert_eq!(std::fs::read(dlq).unwrap(), rejected);
}

#[tokio::test]
async fn verify_budget_cut_before_a_full_comparison_counts_no_ranges() {
    let d = fresh().await;
    let cfg = load(&config_yaml(&d.src, &d.dst, &d.state, "upsert", ""));
    assert!(!run(&cfg).await.had_failures());
    let out = faucet_cli::verify::verify(
        &cfg,
        &spec("key: [id, name]\nmax_rows_scanned: 5"),
        inputs(),
    )
    .await
    .unwrap();
    assert!(out.report.truncated);
    assert_eq!(out.report.ranges_compared, 0);
    assert_eq!(out.report.ranges_differing, 0);
    assert_eq!(out.report.differing_keys(), 0);
}

/// Masking is applied to the source side, so a deterministic mask matches
/// what the pipeline wrote instead of being reported as drift.
#[tokio::test]
async fn verify_masks_the_source_side_like_the_pipeline_did() {
    let d = fresh().await;
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "").replace(
        "  state:\n",
        "  masking:\n    rules:\n      - name: hide\n        match: { fields: [name] }\n        action: { type: redact, mask: \"x\" }\n  state:\n",
    );
    let cfg = load(&yaml);
    assert!(!run(&cfg).await.had_failures());
    assert_eq!(
        count(&d.dst, "SELECT count(*) FROM dst WHERE name = 'x'").await,
        4,
        "the pipeline wrote masked names"
    );
    let out = faucet_cli::verify::verify(&cfg, &VerifySpec::default(), inputs())
        .await
        .unwrap();
    assert!(out.report.equal(), "{out:?}");
}

/// A file sink cannot describe its own read-back (`verify.destination` is
/// required), a csv destination compares in full mode, and a repair through a
/// sink without keyed writes is refused.
#[tokio::test]
async fn verify_file_sinks_need_a_destination_and_cannot_repair() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    let out = dir.path().join("out.csv");
    std::fs::write(&input, "id,name\n1,one\n2,two\n").unwrap();
    let csv_yaml = format!(
        r#"
version: 1
name: files
pipeline:
  source: {{ type: csv, config: {{ path: "{}" }} }}
  sink: {{ type: csv, config: {{ path: "{}" }} }}
"#,
        input.display(),
        out.display()
    );
    let cfg = load(&csv_yaml);
    assert!(!run(&cfg).await.had_failures());

    let err = faucet_cli::verify::verify(&cfg, &spec("key: [id]"), inputs())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("cannot describe how to read"),
        "{err}"
    );

    let with_dest = format!(
        "key: [id]\ndestination:\n  type: csv\n  config:\n    path: \"{}\"\n",
        out.display()
    );
    let ok = faucet_cli::verify::verify(&cfg, &spec(&with_dest), inputs())
        .await
        .unwrap();
    assert_eq!(ok.strategy, "full");
    assert!(ok.report.equal(), "{ok:?}");

    std::fs::write(&input, "id,name\n1,one\n2,deux\n").unwrap();
    let err = faucet_cli::verify::verify(
        &cfg,
        &spec(&with_dest),
        VerifyInputs {
            repair: true,
            ..inputs()
        },
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("does not support keyed writes"),
        "{err}"
    );
}

#[tokio::test]
async fn rollback_locate_errors_name_the_row_and_the_missing_state() {
    let d = fresh().await;
    let with_state = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let err = faucet_cli::rollback::rollback(
        &with_state,
        RollbackInputs {
            run_id: "x".into(),
            row: Some("nope".into()),
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("not a root row"), "{err}");

    let no_state = load(&format!(
        r#"
version: 1
name: mirror
pipeline:
  source: {{ type: sqlite, config: {{ database_url: "{}", query: "SELECT id, name FROM src" }} }}
  sink: {{ type: sqlite, config: {{ database_url: "{}", table_name: dst, column_mapping: auto_map }} }}
"#,
        d.src, d.dst
    ));
    assert!(
        faucet_cli::rollback::list(&no_state, "mirror", None)
            .await
            .unwrap()
            .is_empty()
    );
    let err = faucet_cli::rollback::rollback(
        &no_state,
        RollbackInputs {
            run_id: "x".into(),
            row: None,
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("no undoable run 'x'"), "{err}");
}

/// A text key cannot be split into integer ranges: verify compares the whole
/// dataset instead of failing, and still finds the drift (#789 CLI-58).
#[tokio::test]
async fn verify_falls_back_to_a_full_comparison_for_a_text_key() {
    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    exec(&src, "CREATE TABLE src (id TEXT PRIMARY KEY, name TEXT)").await;
    exec(
        &src,
        "INSERT INTO src VALUES ('a-1', 'one'), ('b-2', 'two')",
    )
    .await;
    exec(&dst, "CREATE TABLE dst (id TEXT PRIMARY KEY, name TEXT)").await;
    let cfg = load(&config_yaml(
        &src,
        &dst,
        &dir.path().join("state"),
        "upsert",
        "",
    ));
    assert!(!run(&cfg).await.had_failures());
    exec(&dst, "UPDATE dst SET name = 'TWO' WHERE id = 'b-2'").await;
    let out = faucet_cli::verify::verify(
        &cfg,
        &VerifySpec::default(),
        VerifyInputs {
            row: None,
            repair: false,
            allow_delete: false,
            dry_run: false,
            pipeline_name: "mirror".into(),
            execution: None,
            auth: Default::default(),
            clock: chrono::Utc::now().fixed_offset(),
        },
    )
    .await
    .expect("a text key verifies");
    assert_eq!(out.strategy, "full");
    assert_eq!(out.report.tally(), (0, 0, 1, 0), "{out:?}");
}

/// `--clock` verifies a dated destination an earlier run wrote (#789 CLI-97).
#[tokio::test]
async fn verify_takes_the_run_clock_for_a_dated_destination() {
    let d = fresh().await;
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "").replace(
        "table_name: dst",
        "table_name: dst_${now.year}\n      create_table: true",
    );
    let path = d._dir.path().join("dated.yaml");
    std::fs::write(&path, &yaml).unwrap();
    let cfg = load(&yaml);
    let mut opts = opts("mirror", &cfg);
    opts.clock = chrono::DateTime::parse_from_rfc3339("2020-06-01T00:00:00Z").unwrap();
    let summary = run_expanded(expand(&cfg).unwrap(), opts).await.unwrap();
    assert!(!summary.had_failures(), "{summary:?}");
    let args = |clock: Option<&str>| faucet_cli::cli::VerifyArgs {
        params: Default::default(),
        config: Some(path.clone()),
        row: None,
        repair: false,
        allow_delete: false,
        dry_run: false,
        max_differences: None,
        clock: clock.map(str::to_string),
        json: false,
        env_file: None,
        no_env_file: true,
        profile: None,
    };
    faucet_cli::commands::verify::run(args(Some("2020-06-01")))
        .await
        .expect("the 2020 table matches its source");
    assert!(
        faucet_cli::commands::verify::run(args(None)).await.is_err(),
        "today's table was never written"
    );
}

/// A post-run repair runs under what is left of the run's budget (#871): a
/// generous ceiling lets the repair heal the drift.
#[tokio::test]
async fn a_post_run_repair_runs_under_the_remaining_budget() {
    let d = fresh().await;
    let base = load(&config_yaml(&d.src, &d.dst, &d.state, "upsert", ""));
    assert!(!run(&base).await.had_failures());
    exec(&d.dst, "INSERT INTO dst (id, name) VALUES (9, 'ghost')").await;
    let healing = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "verify:\n  repair: true\n  allow_delete: true",
    ));
    let mut o = opts("mirror", &healing);
    o.budget = Some(faucet_core::BudgetSpec {
        max_records: Some(1_000),
        ..Default::default()
    });
    let summary = run_expanded(expand(&healing).unwrap(), o).await.unwrap();
    assert!(!summary.had_failures(), "{summary:?}");
    assert_eq!(rows(&d.dst).await.len(), 4, "the ghost row was deleted");
}

/// A state store whose bookmark rewind fails once.
struct FailRewindOnce {
    inner: faucet_core::FileStateStore,
    key: String,
    failed: std::sync::atomic::AtomicBool,
}

#[faucet_core::async_trait]
impl faucet_core::StateStore for FailRewindOnce {
    async fn get(&self, key: &str) -> Result<Option<serde_json::Value>, faucet_core::FaucetError> {
        self.inner.get(key).await
    }
    async fn put(
        &self,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), faucet_core::FaucetError> {
        self.fail(key)?;
        self.inner.put(key, value).await
    }
    async fn delete(&self, key: &str) -> Result<(), faucet_core::FaucetError> {
        self.fail(key)?;
        self.inner.delete(key).await
    }
    fn supports_list(&self) -> bool {
        true
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, faucet_core::FaucetError> {
        self.inner.list(prefix).await
    }
    fn supports_compare_and_put(&self) -> bool {
        true
    }
    async fn compare_and_put(
        &self,
        key: &str,
        expected: Option<&serde_json::Value>,
        value: &serde_json::Value,
    ) -> Result<bool, faucet_core::FaucetError> {
        self.inner.compare_and_put(key, expected, value).await
    }
}

impl FailRewindOnce {
    fn fail(&self, key: &str) -> Result<(), faucet_core::FaucetError> {
        if key == self.key && !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Err(faucet_core::FaucetError::State(
                "state store timed out".into(),
            ));
        }
        Ok(())
    }
}

/// The destination undo commits, then the bookmark rewind fails: a retry
/// finishes the rewind instead of finding nothing to undo and leaving the
/// bookmark past the deleted rows.
#[tokio::test]
async fn a_rollback_interrupted_after_the_undo_finishes_on_retry() {
    use faucet_core::StateStore;
    let d = fresh().await;
    exec(&d.dst, "DROP TABLE dst").await;
    exec(
        &d.dst,
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "append",
        "rollback: {}",
    ));
    let run_id = run(&cfg).await.invocations[0].run_id.clone().unwrap();
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let file = faucet_core::FileStateStore::new(&d.state);
    file.put(&marker.state_key, &serde_json::json!({"seen": 4}))
        .await
        .unwrap();
    let undo = || RollbackInputs {
        run_id: run_id.clone(),
        row: None,
        dry_run: false,
        force: false,
        pipeline_name: "mirror".into(),
        auth: Default::default(),
    };
    let node = expand(&cfg).unwrap().remove(0);
    let flaky = std::sync::Arc::new(FailRewindOnce {
        inner: faucet_core::FileStateStore::new(&d.state),
        key: marker.state_key.clone(),
        failed: Default::default(),
    });
    let err = faucet_cli::rollback::rollback_node(&node, flaky, marker.clone(), &undo())
        .await
        .expect_err("the rewind fails");
    assert!(err.to_string().contains("timed out"), "{err}");
    assert!(rows(&d.dst).await.is_empty(), "the undo committed");
    assert_eq!(
        file.get(&marker.state_key).await.unwrap(),
        Some(serde_json::json!({"seen": 4})),
        "the bookmark was not rewound"
    );

    let unjournaled = config_yaml(&d.src, &d.dst, &d.state, "append", "");
    let unavailable_source = unjournaled.replace("FROM src ORDER BY id", "FROM absent_src");
    let refused = faucet_cli::run_from_yaml_str(&unavailable_source)
        .await
        .unwrap();
    assert!(refused.had_failures(), "{refused:?}");
    let error = refused.invocations[0].error.as_deref().unwrap();
    assert!(
        error.contains("interrupted undo") && error.contains(&run_id),
        "{error}"
    );
    assert!(rows(&d.dst).await.is_empty());
    assert_eq!(
        file.get(&marker.state_key).await.unwrap(),
        Some(serde_json::json!({"seen": 4}))
    );

    let repair_cfg = load(&config_yaml(&d.src, &d.dst, &d.state, "upsert", ""));
    let verify = || VerifyInputs {
        repair: true,
        ..inputs()
    };
    let comparison = faucet_cli::verify::verify(
        &repair_cfg,
        &VerifySpec::default(),
        VerifyInputs {
            dry_run: true,
            ..verify()
        },
    )
    .await
    .unwrap();
    assert_eq!(comparison.differing_keys(), 4);
    let error = faucet_cli::verify::verify(&repair_cfg, &VerifySpec::default(), verify())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("interrupted undo"), "{error}");

    let dlq = d.state.with_file_name("replay.jsonl");
    let envelope = faucet_core::build_envelope(
        &serde_json::json!({"id": 1, "name": "one"}),
        &faucet_core::FaucetError::Sink("test fixture".into()),
        faucet_core::DlqReason::Partial,
        "sqlite",
        "mirror",
        &node.id,
        0,
    );
    std::fs::write(&dlq, format!("{envelope}\n")).unwrap();
    let replay = |dry_run| faucet_cli::dlq_replay::ReplayInputs {
        reason: None,
        failed_dlq: None,
        row: None,
        all_rows: false,
        dry_run,
        pipeline_name: "mirror".into(),
        execution: None,
        auth: Default::default(),
        clock: chrono::Utc::now().fixed_offset(),
        decryptor: Default::default(),
        budget: None,
        cancel: None,
    };
    let location = dlq.to_str().unwrap();
    let preview = faucet_cli::dlq_replay::replay(&repair_cfg, location, replay(true))
        .await
        .unwrap();
    assert_eq!(preview.candidates, 1);
    let error = faucet_cli::dlq_replay::replay(&repair_cfg, location, replay(false))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("interrupted undo"), "{error}");

    let backfill_cfg = load(
        &config_yaml(&d.src, &d.dst, &d.state, "upsert", "").replace(
            "FROM src ORDER BY id",
            "FROM src WHERE '${backfill.start}' <> '' ORDER BY id",
        ),
    );
    let backfill = || {
        let tz = "UTC".parse().unwrap();
        faucet_cli::backfill::BackfillOptions {
            pipeline_name: "mirror".into(),
            execution: None,
            auth: Default::default(),
            resilience: None,
            usage: Default::default(),
            range: faucet_cli::backfill::BackfillRange::Time {
                from: faucet_cli::backfill::plan::parse_boundary("2026-06-01", tz).unwrap(),
                to: faucet_cli::backfill::plan::parse_boundary("2026-06-02", tz).unwrap(),
                window: None,
                tz,
            },
            concurrency: 1,
            row: None,
            into_sink: None,
            dry_run: false,
            resume: false,
            restart: false,
            cancel: Some(Default::default()),
        }
    };
    let error = faucet_cli::backfill::run_backfill(&backfill_cfg, backfill())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("interrupted undo"), "{error}");
    assert!(file.list("mirror::__backfill__").await.unwrap().is_empty());
    assert!(rows(&d.dst).await.is_empty());
    assert_eq!(
        file.get(&marker.state_key).await.unwrap(),
        Some(serde_json::json!({"seen": 4}))
    );

    // A dry run says what remains without changing anything.
    let mut dry = undo();
    dry.dry_run = true;
    let report = faucet_cli::rollback::rollback(&cfg, dry).await.unwrap();
    assert!(!report.outcome.applied);
    assert!(!report.bookmark_rewound);

    let report = faucet_cli::rollback::rollback(&cfg, undo()).await.unwrap();
    assert!(report.outcome.applied, "{report:?}");
    assert!(report.bookmark_rewound, "{report:?}");
    assert_eq!(report.outcome.deleted, 4);
    assert_eq!(file.get(&marker.state_key).await.unwrap(), None);
    assert!(
        faucet_cli::rollback::list(&cfg, "mirror", None)
            .await
            .unwrap()
            .is_empty(),
        "the marker is gone once the rewind finished"
    );
    let held = faucet_cli::pipeline_state::lease::try_acquire(
        std::sync::Arc::new(faucet_core::FileStateStore::new(&d.state)),
        &marker.state_key,
        "active-run",
        false,
    )
    .await
    .unwrap()
    .unwrap();
    let error = faucet_cli::verify::verify(&repair_cfg, &VerifySpec::default(), verify())
        .await
        .unwrap_err();
    assert!(
        matches!(error, faucet_cli::error::CliError::LeaseHeld(_)),
        "{error}"
    );
    held.release().await;

    let replayed = faucet_cli::dlq_replay::replay(&repair_cfg, location, replay(false))
        .await
        .unwrap();
    assert_eq!(replayed.records_written, 1);
    let backfilled = faucet_cli::backfill::run_backfill(&backfill_cfg, backfill())
        .await
        .unwrap();
    assert_eq!(backfilled.succeeded, 1, "{backfilled:?}");
    assert_eq!(rows(&d.dst).await.len(), 4);
    exec(&d.dst, "DELETE FROM dst").await;

    let repaired = faucet_cli::verify::verify(&repair_cfg, &VerifySpec::default(), verify())
        .await
        .unwrap();
    assert_eq!(repaired.report.repaired_upserts, Some(4));
    assert!(file.get(&marker.state_key).await.unwrap().is_none());
    assert_eq!(rows(&d.dst).await.len(), 4);
    exec(&d.dst, "DELETE FROM dst").await;
    let after = faucet_cli::run_from_yaml_str(&unjournaled).await.unwrap();
    assert_eq!(after.invocations[0].records_written, 4);
    assert_eq!(rows(&d.dst).await.len(), 4);
}

#[tokio::test]
async fn an_interrupted_watermark_rewind_fences_runs_even_without_an_index() {
    use faucet_core::StateStore;
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "append",
        "rollback: {}",
    ));
    let first = run(&cfg).await;
    assert!(!first.had_failures(), "{first:?}");
    let run_id = first.invocations[0].run_id.clone().unwrap();
    let mut marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let file = faucet_core::FileStateStore::new(&d.state);
    let scope = marker.state_key.clone();
    let key = faucet_cli::rollback::state::marker_key(&scope, &run_id);
    marker.bookmark_before = Some(serde_json::json!({"id": 2}));
    marker.delivery = faucet_core::DeliveryMode::ExactlyOnce;
    marker.token_before = Some(faucet_core::idempotency::format_token(1));
    file.put(&key, &serde_json::to_value(&marker).unwrap())
        .await
        .unwrap();
    exec(
        &d.dst,
        "CREATE TABLE _faucet_commit_token (scope TEXT PRIMARY KEY, token TEXT NOT NULL, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)",
    )
    .await;
    exec(&d.dst, "CREATE TRIGGER hold_token BEFORE INSERT ON _faucet_commit_token BEGIN SELECT RAISE(ABORT, 'watermark is paused'); END").await;

    let inputs = || RollbackInputs {
        run_id: run_id.clone(),
        row: None,
        dry_run: false,
        force: false,
        pipeline_name: "mirror".into(),
        auth: Default::default(),
    };
    let error = faucet_cli::rollback::rollback(&cfg, inputs())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("watermark is paused"), "{error}");
    assert_eq!(file.get(&scope).await.unwrap(), marker.bookmark_before);
    assert!(rows(&d.dst).await.is_empty());
    let mut legacy = file.get(&key).await.unwrap().unwrap();
    let progress = legacy["undo"].as_object_mut().unwrap();
    assert_eq!(progress.remove("rewind"), Some(serde_json::json!(true)));
    file.put(&key, &legacy).await.unwrap();
    file.delete(&faucet_cli::rollback::state::index_key(&scope))
        .await
        .unwrap();

    let mut other = marker.clone();
    other.run_id = "other".into();
    let other_key = faucet_cli::rollback::state::marker_key(&scope, &other.run_id);
    file.put(&other_key, &serde_json::to_value(&other).unwrap())
        .await
        .unwrap();
    let error = faucet_cli::rollback::rollback(
        &cfg,
        RollbackInputs {
            run_id: other.run_id,
            force: true,
            ..inputs()
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains(&run_id), "{error}");

    let unjournaled = load(&config_yaml(&d.src, &d.dst, &d.state, "append", ""));
    let rejected = run(&unjournaled).await;
    assert!(
        rejected.invocations[0]
            .error
            .as_deref()
            .unwrap()
            .contains(&run_id)
    );
    assert!(rows(&d.dst).await.is_empty());
    assert_eq!(file.get(&scope).await.unwrap(), marker.bookmark_before);

    let overwrite = load(&config_yaml(&d.src, &d.dst, &d.state, "overwrite", ""));
    let refused_overwrite = run(&overwrite).await;
    assert!(
        refused_overwrite.invocations[0]
            .error
            .as_deref()
            .unwrap()
            .contains(&run_id)
    );
    assert_eq!(
        count(
            &d.dst,
            "SELECT count(*) FROM sqlite_master WHERE name LIKE 'dst__faucet_ovw%'"
        )
        .await,
        0
    );

    exec(&d.dst, "DROP TRIGGER hold_token").await;
    let report = faucet_cli::rollback::rollback(&cfg, inputs())
        .await
        .unwrap();
    assert!(
        report.bookmark_rewound && report.token_rewound,
        "{report:?}"
    );
    assert!(file.get(&key).await.unwrap().is_none());
    assert_eq!(
        count(
            &d.dst,
            "SELECT count(*) FROM _faucet_commit_token WHERE token = '00000000000000000001'"
        )
        .await,
        1
    );
    let next = run(&unjournaled).await;
    assert!(!next.had_failures(), "{next:?}");
    assert_eq!(rows(&d.dst).await.len(), 4);
}

/// The process died after recording the pending undo and the sink's commit,
/// before recording that it committed: a retry that finds nothing of the run
/// still finishes the rewind.
#[tokio::test]
async fn a_pending_undo_that_finds_nothing_finishes_the_rewind() {
    use faucet_core::StateStore;
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "append",
        "rollback: {}",
    ));
    exec(&d.dst, "DROP TABLE dst").await;
    exec(
        &d.dst,
        "CREATE TABLE dst (id INTEGER, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let run_id = run(&cfg).await.invocations[0].run_id.clone().unwrap();
    let mut marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let file = faucet_core::FileStateStore::new(&d.state);
    exec(&d.dst, "DELETE FROM dst").await;
    marker.undo = Some(faucet_cli::rollback::UndoProgress::default());
    let mk = faucet_core::StateKey::from_rendered(&marker.state_key)
        .with_suffix(faucet_core::KeySuffix::RollbackRun(run_id.clone()))
        .render();
    file.put(&mk, &serde_json::to_value(&marker).unwrap())
        .await
        .unwrap();
    let report = faucet_cli::rollback::rollback(
        &cfg,
        RollbackInputs {
            run_id,
            row: None,
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap();
    assert!(report.outcome.applied, "{report:?}");
    assert!(report.bookmark_rewound);
    assert!(
        report
            .outcome
            .note
            .as_deref()
            .unwrap()
            .contains("interrupted"),
        "{report:?}"
    );
}

/// A failed sink undo that provably left the destination as it was (the dry
/// runs before and after count the same, here because the delete is one
/// transaction) does not fence the scope: it is retried like any rollback. A
/// partly applied or committed undo keeps its fence (unit tests in
/// `rollback::tests`).
#[tokio::test]
async fn a_failed_undo_that_changed_nothing_does_not_fence_the_scope() {
    let d = fresh().await;
    exec(&d.dst, "DROP TABLE dst").await;
    exec(
        &d.dst,
        "CREATE TABLE dst (id INTEGER, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "append",
        "rollback: {}",
    ));
    let run_id = run(&cfg).await.invocations[0].run_id.clone().unwrap();
    let inputs = || RollbackInputs {
        run_id: run_id.clone(),
        row: None,
        dry_run: false,
        force: false,
        pipeline_name: "mirror".into(),
        auth: Default::default(),
    };
    exec(
        &d.dst,
        "CREATE TRIGGER hold BEFORE DELETE ON dst BEGIN SELECT RAISE(ABORT, 'deletes are paused'); END",
    )
    .await;
    faucet_cli::rollback::rollback(&cfg, inputs())
        .await
        .expect_err("the undo fails before it commits");
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    assert!(
        marker.undo.is_none(),
        "an untouched destination leaves no pending undo: {marker:?}"
    );
    assert_eq!(rows(&d.dst).await.len(), 4);

    exec(&d.dst, "DROP TRIGGER hold").await;
    let report = faucet_cli::rollback::rollback(&cfg, inputs())
        .await
        .unwrap();
    assert!(
        report.outcome.applied && report.bookmark_rewound,
        "{report:?}"
    );
    assert_eq!(report.outcome.deleted, 4);
}

/// A run's scoped cleanup deletes are journaled in its transaction, so a
/// rollback restores the rows the cleanup removed (#706).
#[tokio::test]
async fn rollback_restores_rows_a_scoped_cleanup_deleted() {
    let d = fresh().await;
    exec(&d.dst, "DROP TABLE dst").await;
    exec(
        &d.dst,
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, acct INTEGER, _faucet_run_id TEXT)",
    )
    .await;
    exec(
        &d.dst,
        "INSERT INTO dst (id, name, acct) VALUES (1, 'old1', 7), (2, 'old2', 7), (3, 'three', 7), \
         (4, 'four', 7), (9, 'other', 8)",
    )
    .await;
    exec(&d.src, "DELETE FROM src WHERE id > 2").await;
    let yaml = format!(
        r#"
version: 1
name: mirror
pipeline:
  source:
    type: sqlite
    config:
      database_url: "{src}"
      query: "SELECT id, name, 7 AS acct FROM src ORDER BY id"
    complete_for: {{ scope: {{ acct: 7 }}, on_missing: delete }}
  sink:
    type: sqlite
    config:
      database_url: "{dst}"
      table_name: dst
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
  state:
    type: file
    config:
      path: "{state}"
rollback: {{}}
"#,
        src = d.src,
        dst = d.dst,
        state = d.state.display()
    );
    let cfg = load(&yaml);
    let summary = run(&cfg).await;
    assert!(!summary.had_failures(), "{summary:?}");
    let run_id = summary.invocations[0].run_id.clone().unwrap();
    assert_eq!(
        rows(&d.dst).await,
        vec![(1, "one".into()), (2, "two".into()), (9, "other".into())],
        "the cleanup removed 3 and 4"
    );
    let report = faucet_cli::rollback::rollback(
        &cfg,
        RollbackInputs {
            run_id,
            row: None,
            dry_run: false,
            force: false,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap();
    assert!(report.outcome.applied, "{report:?}");
    assert_eq!(
        rows(&d.dst).await,
        vec![
            (1, "old1".into()),
            (2, "old2".into()),
            (3, "three".into()),
            (4, "four".into()),
            (9, "other".into())
        ],
        "the upserts are reverted and the cleaned-up rows are back"
    );
}

#[tokio::test]
async fn a_rollback_against_another_destination_is_refused() {
    let d = fresh().await;
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "rollback: {}");
    let cfg = load(&yaml);
    let summary = run(&cfg).await;
    assert!(!summary.had_failures(), "{summary:?}");
    let run_id = summary.invocations[0].run_id.clone().expect("run id");
    let moved = load(&yaml.replace("table_name: dst", "table_name: dst_eu"));
    let err = faucet_cli::rollback::rollback(
        &moved,
        RollbackInputs {
            run_id,
            row: None,
            dry_run: false,
            force: true,
            pipeline_name: "mirror".into(),
            auth: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("now addresses"), "{err}");
    assert_eq!(rows(&d.dst).await.len(), 4, "nothing was undone");
}

struct OverwriteBookmarkSource {
    state: std::path::PathBuf,
    key: String,
    block_checkpoint: bool,
}

#[faucet_core::async_trait]
impl faucet_core::Source for OverwriteBookmarkSource {
    async fn fetch_with_context(
        &self,
        _: &std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>, faucet_core::FaucetError> {
        Ok(vec![serde_json::json!({"id": 1, "name": "new"})])
    }

    fn state_key(&self) -> Option<String> {
        Some("overwrite-fixture".into())
    }

    fn stream_pages<'a>(
        &'a self,
        _: &'a std::collections::HashMap<String, serde_json::Value>,
        _: usize,
    ) -> std::pin::Pin<
        Box<
            dyn faucet_core::Stream<
                    Item = Result<faucet_core::StreamPage, faucet_core::FaucetError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(faucet_core::async_stream::try_stream! {
            let store = std::sync::Arc::new(faucet_core::FileStateStore::new(&self.state));
            let conflict = faucet_cli::pipeline_state::lease::try_acquire(
                store.clone(), &self.key, "other-run", true,
            ).await;
            assert!(conflict.is_err(), "the original lease protects staging even from a forced run");
            yield faucet_core::StreamPage {
                records: vec![serde_json::json!({"id": 1, "name": "new"})],
                bookmark: Some(serde_json::json!({"id": 1})),
            };
            use faucet_core::StateStore;
            assert!(store.get(&self.key).await.unwrap().is_none(), "staging did not save the bookmark");
            if self.block_checkpoint {
                std::fs::create_dir(store.path_for(&self.key)).unwrap();
            }
        })
    }
}

#[tokio::test]
async fn grouped_overwrite_settles_the_bookmark_only_after_publishing() {
    use faucet_core::StateStore;
    let d = fresh().await;
    let cfg = load(&config_yaml(&d.src, &d.dst, &d.state, "overwrite", ""));
    let key = faucet_core::StateKey::invocation("mirror", "row-0").render();
    let nodes = |block_checkpoint| {
        let mut nodes = expand(&cfg).unwrap();
        nodes[0].source_override = Some(faucet_cli::dlq_replay::reader::SourceOverride::new(
            Box::new(OverwriteBookmarkSource {
                state: d.state.clone(),
                key: key.clone(),
                block_checkpoint,
            }),
        ));
        nodes
    };
    let store = faucet_core::FileStateStore::new(&d.state);
    exec(&d.dst, "INSERT INTO dst (id, name) VALUES (2, 'old')").await;
    exec(
        &d.dst,
        "CREATE TRIGGER pause_insert BEFORE INSERT ON dst BEGIN SELECT RAISE(ABORT, 'publication paused'); END",
    )
    .await;
    let failed = run_expanded(nodes(false), opts("mirror", &cfg))
        .await
        .unwrap();
    assert!(failed.had_failures(), "{failed:?}");
    assert_eq!(failed.invocations[0].records_written, 0);
    assert_eq!(rows(&d.dst).await, [(2, "old".into())]);
    assert!(store.get(&key).await.unwrap().is_none());
    let status = faucet_cli::pipeline_state::outcome::read(&store, &key)
        .await
        .unwrap();
    assert!(
        status.last_failure.is_some() && status.last_success.is_none(),
        "{status:?}"
    );

    exec(&d.dst, "DROP TRIGGER pause_insert").await;
    let published = run_expanded(nodes(true), opts("mirror", &cfg))
        .await
        .unwrap();
    let invocation = &published.invocations[0];
    assert!(
        invocation
            .error
            .as_deref()
            .unwrap()
            .contains("was published but checkpoint settlement failed"),
        "{invocation:?}"
    );
    assert_eq!(invocation.records_written, 1);
    assert_eq!(rows(&d.dst).await, [(1, "new".into())]);
    std::fs::remove_dir(store.path_for(&key)).unwrap();
    assert!(store.get(&key).await.unwrap().is_none());
    let status = faucet_cli::pipeline_state::outcome::read(&store, &key)
        .await
        .unwrap();
    assert!(status.last_success.is_none(), "{status:?}");

    let retried = run_expanded(nodes(false), opts("mirror", &cfg))
        .await
        .unwrap();
    assert!(!retried.had_failures(), "{retried:?}");
    assert_eq!(
        store.get(&key).await.unwrap(),
        Some(serde_json::json!({"id": 1}))
    );
    let status = faucet_cli::pipeline_state::outcome::read(&store, &key)
        .await
        .unwrap();
    assert_eq!(status.last_success.unwrap().records, 1);
    assert!(
        faucet_cli::pipeline_state::lease::read(&store, &key)
            .await
            .unwrap()
            .is_none()
    );
}

// ───────── interrupted rollbacks: tombstones and completion (#1168 O3) ─────────

/// The sink of the config's first row, built as a rollback builds it.
async fn undo_sink(cfg: &PipelineConfig) -> Box<dyn faucet_core::Sink> {
    let node = expand(cfg).unwrap().remove(0);
    let mut sink_cfg = node.sink.config.clone();
    sink_cfg.as_object_mut().unwrap().remove("rollback");
    faucet_cli::registry::build_sink(&node.sink.kind, sink_cfg, &Default::default())
        .await
        .unwrap()
}

fn undo_options(
    marker: &faucet_cli::rollback::RunMarker,
) -> faucet_core::rollback::RollbackOptions {
    faucet_core::rollback::RollbackOptions {
        run_id_column: marker.run_id_column.clone(),
        mode: marker.mode,
        force: false,
        dry_run: false,
        later_runs: false,
    }
}

const TOMBSTONES: &str =
    "SELECT count(*) FROM _faucet_run_journal WHERE table_name = '__faucet_tombstone__'";

/// Mark the run's stored marker as a rollback requested by `alice` that
/// committed its undo and died before the state rewind.
async fn interrupt(d: &Dbs, marker: &faucet_cli::rollback::RunMarker, keep_digest: bool) {
    use faucet_core::StateStore;
    let store = faucet_core::FileStateStore::new(&d.state);
    let key = faucet_cli::rollback::state::marker_key(&marker.state_key, &marker.run_id);
    let mut stored = store.get(&key).await.unwrap().unwrap();
    stored["undo"] = serde_json::json!({"rewind": true, "applied": false});
    stored["undo_request"] = serde_json::json!({
        "requested_by": "alice", "requested_at": chrono::Utc::now(), "force": false, "attempt": 1
    });
    if !keep_digest {
        stored.as_object_mut().unwrap().remove("sink_digest");
    }
    store.put(&key, &stored).await.unwrap();
}

/// A committed undo leaves a tombstone: repeating it answers from it, applied,
/// with the first undo's counts, and changes nothing. `forget_run` removes it.
#[tokio::test]
async fn a_committed_undo_answers_a_repeat_from_its_tombstone() {
    let d = fresh().await;
    exec(
        &d.dst,
        "INSERT INTO dst VALUES (1, 'old-one', 'r0'), (2, 'old-two', 'r0')",
    )
    .await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let summary = run(&cfg).await;
    let run_id = summary.invocations[0].run_id.clone().unwrap();
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let sink = undo_sink(&cfg).await;
    let opts = undo_options(&marker);

    let first = sink.rollback_run(&run_id, &opts).await.unwrap();
    assert!(
        first.applied && (first.deleted, first.restored) == (2, 2),
        "{first:?}"
    );
    assert_eq!(count(&d.dst, TOMBSTONES).await, 1);
    let after_one = rows(&d.dst).await;
    assert_eq!(
        after_one,
        vec![(1, "old-one".into()), (2, "old-two".into())]
    );

    // The journal rows went with the undo; the repeat does not read "no journal
    // rows" any more, it reads the tombstone.
    let again = sink.rollback_run(&run_id, &opts).await.unwrap();
    assert!(again.applied, "{again:?}");
    assert_eq!(
        again.note.as_deref(),
        Some(faucet_core::rollback::ALREADY_UNDONE_NOTE)
    );
    assert_eq!((again.deleted, again.restored), (2, 2));
    let mut dry = opts.clone();
    dry.dry_run = true;
    assert_eq!(
        sink.rollback_run(&run_id, &dry)
            .await
            .unwrap()
            .note
            .as_deref(),
        Some(faucet_core::rollback::ALREADY_UNDONE_NOTE)
    );
    assert_eq!(rows(&d.dst).await, after_one, "a repeat changed rows");

    // A tombstone for another run, and for another run's journal, is not this
    // run's: it still finds nothing of its own.
    sink.forget_run(&run_id).await.unwrap();
    assert_eq!(count(&d.dst, TOMBSTONES).await, 0);
}

/// An overwrite undo drops the kept previous table, so a repeat used to fail
/// with "no previous copy"; the tombstone answers it instead.
#[tokio::test]
async fn an_overwrite_undo_repeats_without_its_previous_table() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "overwrite",
        "rollback: {}",
    ));
    exec(&d.dst, "INSERT INTO dst VALUES (9, 'nine', 'r0')").await;
    let summary = run(&cfg).await;
    assert!(!summary.had_failures(), "{summary:?}");
    let run_id = summary.invocations[0].run_id.clone().unwrap();
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let sink = undo_sink(&cfg).await;
    let first = sink
        .rollback_run(&run_id, &undo_options(&marker))
        .await
        .unwrap();
    assert!(first.applied && first.note.is_none(), "{first:?}");
    assert_eq!(rows(&d.dst).await, vec![(9, "nine".into())]);
    assert_eq!(
        count(
            &d.dst,
            "SELECT count(*) FROM sqlite_master WHERE name = 'dst__faucet_prev'"
        )
        .await,
        0
    );
    let again = sink
        .rollback_run(&run_id, &undo_options(&marker))
        .await
        .expect("a repeat is not an error");
    assert!(again.applied, "{again:?}");
    assert_eq!(
        again.note.as_deref(),
        Some(faucet_core::rollback::ALREADY_UNDONE_NOTE)
    );
    assert_eq!(rows(&d.dst).await, vec![(9, "nine".into())]);
}

/// The run itself finishes an interrupted rollback before it reads its
/// bookmark: the state is rewound, the marker and tombstone go, and the run
/// then loads what was undone.
#[tokio::test]
async fn a_run_finishes_an_interrupted_undo_before_it_starts() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let first = run(&cfg).await;
    let run_id = first.invocations[0].run_id.clone().unwrap();
    assert_eq!(rows(&d.dst).await.len(), 4);
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    assert!(
        marker.sink_digest.is_some(),
        "the executor records the digest"
    );
    let sink = undo_sink(&cfg).await;
    sink.rollback_run(&run_id, &undo_options(&marker))
        .await
        .unwrap();
    assert_eq!(rows(&d.dst).await.len(), 0, "the undo committed");
    interrupt(&d, &marker, true).await;

    let second = run(&cfg).await;
    assert!(!second.had_failures(), "{second:?}");
    assert_eq!(
        rows(&d.dst).await.len(),
        4,
        "the run loaded the undone rows again"
    );
    let listed = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1, "only the new run is undoable now");
    assert_ne!(listed[0].run_id, run_id);
    assert!(listed[0].undo.is_none());
    assert_eq!(
        count(&d.dst, TOMBSTONES).await,
        0,
        "the intent's tombstone is gone"
    );
}

/// A marker without the digest (an older release's) is never completed by a
/// run: the run is refused with the usual message, and `--resume` finishes it.
#[tokio::test]
async fn a_marker_without_a_digest_waits_for_an_explicit_resume() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    let first = run(&cfg).await;
    let run_id = first.invocations[0].run_id.clone().unwrap();
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    let sink = undo_sink(&cfg).await;
    sink.rollback_run(&run_id, &undo_options(&marker))
        .await
        .unwrap();
    interrupt(&d, &marker, false).await;

    let refused = run(&cfg).await;
    assert!(refused.had_failures());
    let error = refused.invocations[0].error.clone().unwrap();
    assert!(error.contains("interrupted undo"), "{error}");
    assert_eq!(rows(&d.dst).await.len(), 0, "the refused run wrote nothing");

    let reports = faucet_cli::rollback::resume_all(&cfg, "mirror", None, &Default::default())
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert!(
        reports[0].outcome.applied && reports[0].bookmark_rewound,
        "{:?}",
        reports[0]
    );
    assert!(
        faucet_cli::rollback::resume_all(&cfg, "mirror", None, &Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    let after = run(&cfg).await;
    assert!(!after.had_failures(), "{after:?}");
    assert_eq!(rows(&d.dst).await.len(), 4);
}

/// `--list` says which interrupted rollbacks a run finishes and which need a
/// person.
#[tokio::test]
async fn the_list_marks_an_interrupted_rollback() {
    let d = fresh().await;
    let cfg = load(&config_yaml(
        &d.src,
        &d.dst,
        &d.state,
        "upsert",
        "rollback: {}",
    ));
    run(&cfg).await;
    let marker = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap()
        .remove(0);
    interrupt(&d, &marker, true).await;
    let with = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap();
    let text = faucet_cli::commands::rollback::render_list(&with);
    assert!(text.contains("the next run finishes it"), "{text}");
    interrupt(&d, &marker, false).await;
    let without = faucet_cli::rollback::list(&cfg, "mirror", None)
        .await
        .unwrap();
    let text = faucet_cli::commands::rollback::render_list(&without);
    assert!(text.contains("needs manual resume"), "{text}");
}

/// `faucet rollback --list` / `--resume` through the command layer.
#[tokio::test]
async fn rollback_command_lists_and_resumes() {
    use clap::Parser;
    let d = fresh().await;
    let yaml = config_yaml(&d.src, &d.dst, &d.state, "upsert", "rollback: {}");
    let cfg = load(&yaml);
    let summary = run(&cfg).await;
    assert!(!summary.had_failures(), "{summary:?}");
    let path = d._dir.path().join("mirror.yaml");
    std::fs::write(&path, yaml).unwrap();
    let p = path.to_str().unwrap();
    for extra in [
        vec!["--list"],
        vec!["--list", "--json"],
        vec!["--resume"],
        vec!["--resume", "--json"],
    ] {
        let mut argv = vec!["rollback", p, "--no-env-file"];
        argv.extend(extra);
        let args = faucet_cli::cli::RollbackArgs::try_parse_from(argv).unwrap();
        faucet_cli::commands::rollback::run(args).await.unwrap();
    }
}
