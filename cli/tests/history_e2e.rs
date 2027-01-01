#![cfg(all(feature = "catalog", feature = "serve-history-sqlite"))]
//! End-to-end for `faucet history` (#391): seed run records into a real sqlite
//! catalog store, then drive `history::run` over the table, `--json`, and
//! `--row` paths. Exercises the command's connect → fetch → filter → render
//! wiring that the pure unit tests can't reach.

use chrono::Utc;
use faucet_cli::cli::HistoryArgs;
use faucet_cli::serve::history::{InvocationRecord, RunRecord, RunStatus};
use std::path::PathBuf;

fn args(config: PathBuf, row: Option<String>, json: bool) -> HistoryArgs {
    HistoryArgs {
        config: Some(config),
        env_file: None,
        no_env_file: true,
        profile: None,
        limit: 20,
        row,
        label: Vec::new(),
        json,
    }
}

fn record(id: &str, row_id: &str) -> RunRecord {
    let t = Utc::now();
    RunRecord {
        concurrency: None,
        run_id: id.into(),
        name: Some("demo".into()),
        labels: Default::default(),
        status: RunStatus::Completed,
        submitted_at: t,
        started_at: Some(t),
        finished_at: Some(t),
        elapsed_secs: Some(1.0),
        records_written: 10,
        invocations: vec![InvocationRecord {
            row_id: row_id.into(),
            parent_record_key: None,
            run_id: None,
            records_written: 10,
            duration_ms: 0,
            error: None,
            usage: None,
            batches: None,
            source_lag: None,
            rows: None,
            skipped: false,
            status: None,
            feed_error: None,
            dataset: None,
        }],
        error: None,
        idempotency_key: None,
        doctor_report: None,
        config_body: None,
        config_format: None,
        timeout_secs: None,
        clock: None,
        attempt: 0,
        replay_of: None,
        callback: None,
        tenant: None,
        selection: None,
        dynamic_rows_digest: None,
        depends_on: None,
        host_access: false,
        caller_config: false,
        caller_params: Default::default(),
        operator_hosts: Vec::new(),
        pool: "default".into(),
        submitted_by: None,
        dlq_location: None,
        policy_pin: Default::default(),
        policy_projection: None,
        tzdata: None,
        feed: None,
        pipeline_name_suffix: None,
        upstream_runs: Vec::new(),
        claim: None,
        default_base_digest: None,
    }
}

#[tokio::test]
async fn history_reads_seeded_sqlite_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cat.db");
    let cfg = dir.path().join("faucet.yaml");
    std::fs::write(
        &cfg,
        format!(
            "version: 1\nname: demo\ncatalog:\n  url: \"sqlite:{db}\"\npipeline:\n  source: {{ type: rest, config: {{ path: /x }} }}\n  sink: {{ type: jsonl, config: {{ path: o }} }}\n",
            db = db.display(),
        ),
    )
    .unwrap();

    // Seed two run records under different matrix rows.
    let handle = faucet_cli::catalog::connect_from_spec(&faucet_cli::catalog::CatalogSpec {
        url: format!("sqlite:{}", db.display()),
        sample_records: 10,
        datasets: Vec::new(),
    })
    .await
    .unwrap();
    handle.store.upsert(&record("run-a", "us")).await.unwrap();
    handle.store.upsert(&record("run-b", "eu")).await.unwrap();

    // Table, JSON, and --row filter all drive `run()` to completion.
    faucet_cli::commands::history::run(args(cfg.clone(), None, false))
        .await
        .expect("table render");
    faucet_cli::commands::history::run(args(cfg.clone(), None, true))
        .await
        .expect("json render");
    faucet_cli::commands::history::run(args(cfg.clone(), Some("eu".into()), false))
        .await
        .expect("row filter");
}

#[tokio::test]
async fn history_label_flag_keeps_only_matching_runs() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cat.db");
    let cfg = dir.path().join("faucet.yaml");
    std::fs::write(
        &cfg,
        format!(
            "version: 1\nname: demo\ncatalog:\n  url: \"sqlite:{db}\"\npipeline:\n  source: {{ type: rest, config: {{ path: /x }} }}\n  sink: {{ type: jsonl, config: {{ path: o }} }}\n",
            db = db.display(),
        ),
    )
    .unwrap();
    let handle = faucet_cli::catalog::connect_from_spec(&faucet_cli::catalog::CatalogSpec {
        url: format!("sqlite:{}", db.display()),
        sample_records: 10,
        datasets: Vec::new(),
    })
    .await
    .unwrap();
    let mut a = record("run-a", "us");
    a.labels.insert("team".into(), "data".into());
    let mut b = record("run-b", "us");
    b.labels.insert("team".into(), "web".into());
    handle.store.upsert(&a).await.unwrap();
    handle.store.upsert(&b).await.unwrap();

    let mut with = args(cfg.clone(), None, false);
    with.label = vec!["team=data".into()];
    let runs = faucet_cli::commands::history::load(with).await.unwrap();
    assert_eq!(
        runs.iter().map(|r| r.run_id.as_str()).collect::<Vec<_>>(),
        ["run-a"]
    );
    let mut any = args(cfg, None, false);
    any.label = vec!["team".into()];
    assert_eq!(
        faucet_cli::commands::history::load(any)
            .await
            .unwrap()
            .len(),
        2
    );
}
