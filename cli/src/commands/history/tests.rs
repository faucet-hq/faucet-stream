use super::*;

/// The table output redacts error text like `--json` does (#789 CLI-162).
#[test]
fn the_table_redacts_run_errors() {
    crate::secrets::registry::register("s3cr3t-value-for-history");
    let mut r: RunRecord = serde_json::from_value(serde_json::json!({
        "run_id": "r1", "status": "failed", "submitted_at": "2026-01-01T00:00:00Z",
        "labels": {}, "invocations": [], "records_written": 0
    }))
    .unwrap();
    r.error = Some("auth failed with s3cr3t-value-for-history".into());
    let out = render_table(&[r]);
    assert!(!out.contains("s3cr3t-value-for-history"), "{out}");
}
use crate::serve::history::{InvocationRecord, RunStatus};
use chrono::{TimeZone, Utc};

/// A caller-chosen run id with a multibyte character at the truncation
/// point renders instead of panicking on a char boundary.
#[test]
fn a_multibyte_run_id_is_truncated_by_characters() {
    let r = record(
        "replay-2026-10-üüü-nightly-orders",
        RunStatus::Completed,
        1,
        Some(1.0),
    );
    let out = render_table(&[r]);
    assert!(out.contains("replay-2026-10-üüü-…"), "{out}");
}

fn record(id: &str, status: RunStatus, rows: u64, elapsed: Option<f64>) -> RunRecord {
    let t = Utc.with_ymd_and_hms(2026, 7, 1, 12, 0, 0).unwrap();
    RunRecord {
        run_id: id.into(),
        name: Some("demo".into()),
        labels: Default::default(),
        status,
        submitted_at: t,
        started_at: Some(t),
        finished_at: Some(t),
        elapsed_secs: elapsed,
        records_written: rows,
        invocations: vec![InvocationRecord {
            row_id: "us".into(),
            parent_record_key: None,
            run_id: None,
            records_written: rows as usize,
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
        error: (status == RunStatus::Failed).then(|| "boom".to_string()),
        idempotency_key: None,
        doctor_report: None,
        config_body: None,
        config_format: None,
        timeout_secs: None,
        clock: None,
        concurrency: None,
        attempt: 0,
        replay_of: None,
        callback: None,
        tenant: None,
        selection: None,
        dynamic_rows_digest: None,
        default_base_digest: None,
        depends_on: None,
        host_access: false,
        caller_config: false,
        caller_params: Default::default(),
        operator_hosts: Vec::new(),
        pool: "default".into(),
        submitted_by: None,
        dlq_location: None,
        policy_pin: None,
        policy_projection: None,
        tzdata: None,
        feed: None,
        pipeline_name_suffix: None,
        upstream_runs: Vec::new(),
        claim: None,
    }
}

#[test]
fn table_lists_runs_with_status_and_throughput() {
    let runs = vec![
        record("run-1", RunStatus::Completed, 1000, Some(2.0)),
        record("run-2", RunStatus::Failed, 0, Some(0.5)),
    ];
    let t = render_table(&runs);
    assert!(t.contains("RUN ID"), "{t}");
    assert!(t.contains("run-1"), "{t}");
    assert!(t.contains("completed"), "{t}");
    assert!(t.contains("500"), "rows/s = 1000/2 = 500: {t}");
    assert!(t.contains("failed"), "{t}");
    assert!(t.contains("error: boom"), "failed run shows its error: {t}");
}

#[test]
fn missing_elapsed_renders_dashes_not_a_panic() {
    let runs = vec![record("r", RunStatus::Running, 5, None)];
    let t = render_table(&runs);
    assert!(t.contains("running"), "{t}");
    // No division by zero / no NaN in the rate column.
    assert!(!t.contains("NaN") && !t.contains("inf"), "{t}");
}

#[tokio::test]
async fn reads_seeded_in_memory_catalog() {
    use crate::serve::history::RunHistory;
    // Seed a memory backend with two runs, then read them back via list().
    let store =
        crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(3600));
    store
        .upsert(&record("a", RunStatus::Completed, 10, Some(1.0)))
        .await
        .unwrap();
    store
        .upsert(&record("b", RunStatus::Completed, 20, Some(1.0)))
        .await
        .unwrap();
    let page = store
        .list(&ListFilter {
            name: Some("demo".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.runs.len(), 2);
    let t = render_table(&page.runs);
    assert!(t.contains("a") && t.contains("b"), "{t}");
}

#[test]
fn select_runs_filters_by_row_and_truncates() {
    let mut a = record("a", RunStatus::Completed, 1, Some(1.0));
    a.invocations[0].row_id = "us".into();
    let mut b = record("b", RunStatus::Completed, 1, Some(1.0));
    b.invocations[0].row_id = "eu".into();
    let all = vec![a.clone(), b.clone()];

    // --row keeps only matching invocations.
    let only_eu = select_runs(all.clone(), Some("eu"), 20);
    assert_eq!(only_eu.len(), 1);
    assert_eq!(only_eu[0].run_id, "b");
    // No filter, but --limit truncates.
    let capped = select_runs(all.clone(), None, 1);
    assert_eq!(capped.len(), 1);
    // A row nobody has → empty.
    assert!(select_runs(all, Some("apac"), 20).is_empty());
}

#[tokio::test]
async fn run_errors_without_a_catalog_block() {
    use crate::cli::HistoryArgs;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("faucet.yaml");
    std::fs::write(
            &path,
            "version: 1\nname: demo\npipeline:\n  source: { type: rest, config: { path: /x } }\n  sink: { type: jsonl, config: { path: o } }\n",
        )
        .unwrap();
    let err = super::run(HistoryArgs {
        config: Some(path),
        env_file: None,
        no_env_file: true,
        profile: None,
        limit: 20,
        row: None,
        label: Vec::new(),
        json: false,
    })
    .await;
    match err {
        Err(CliError::Config(m)) => assert!(m.contains("catalog"), "got: {m}"),
        other => panic!("expected a no-catalog Config error, got {other:?}"),
    }
    let err = super::load(HistoryArgs {
        config: None,
        env_file: None,
        no_env_file: true,
        profile: None,
        limit: 20,
        row: None,
        label: vec![":x".into()],
        json: false,
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("empty key"), "{err}");
}

/// The export never carries the policy projection a server keeps (#1051).
#[test]
fn the_json_export_drops_the_policy_projection() {
    let mut r = record("r1", RunStatus::Completed, 1, Some(1.0));
    r.policy_projection = Some(crate::serve::history::PolicyProjection {
        config: Some(serde_json::json!({"pipeline": {"sink": {"type": "jsonl"}}})),
        opaque: false,
    });
    let out = export_json(vec![r]).unwrap();
    assert!(!out.contains("policy_projection"), "{out}");
    assert!(out.contains("\"r1\""), "{out}");
}

fn seeded(name: &str, row: &str, id: &str, age_secs: i64) -> RunRecord {
    let mut r = record(id, RunStatus::Completed, 1, Some(1.0));
    r.name = Some(name.to_string());
    r.invocations[0].row_id = row.to_string();
    r.submitted_at =
        Utc.with_ymd_and_hms(2026, 7, 1, 12, 0, 0).unwrap() - chrono::Duration::seconds(age_secs);
    r
}

async fn store_with(runs: Vec<RunRecord>) -> crate::serve::history::memory::MemoryHistory {
    use crate::serve::history::RunHistory;
    let store =
        crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(3600));
    for r in runs {
        store.upsert(&r).await.unwrap();
    }
    store
}

/// Two matching runs sit behind 450 newer runs of another row: paging finds
/// both instead of stopping at the first over-fetched page (R191).
#[tokio::test]
async fn row_filter_pages_past_newer_runs_of_other_rows() {
    let mut runs: Vec<RunRecord> = (0..450)
        .map(|i| seeded("demo", "other", &format!("noise-{i}"), i))
        .collect();
    runs.push(seeded("demo", "eu", "old-1", 10_000));
    runs.push(seeded("demo", "eu", "old-2", 10_001));
    let store = store_with(runs).await;
    let (found, scan) = collect_runs(&store, Some("demo"), Some("eu"), 5, vec![])
        .await
        .unwrap();
    let ids: Vec<&str> = found.iter().map(|r| r.run_id.as_str()).collect();
    assert_eq!(ids, vec!["old-1", "old-2"]);
    assert!(scan.complete);
    assert_eq!(scan.scanned, 452);
}

/// A bounded scan reports that older runs were not searched (R191).
#[tokio::test]
async fn a_bounded_scan_says_it_did_not_finish() {
    let runs: Vec<RunRecord> = (0..450)
        .map(|i| seeded("demo", "other", &format!("noise-{i}"), i))
        .collect();
    let store = store_with(runs).await;
    let (found, scan) = collect_runs_bounded(&store, Some("demo"), Some("eu"), 5, vec![], 2)
        .await
        .unwrap();
    assert!(found.is_empty());
    assert!(!scan.complete);
    assert_eq!(scan.scanned, 400);
}

/// The pipeline is the run's `pipeline` label, else its name (R192).
#[tokio::test]
async fn pipeline_identity_is_the_label_then_the_name() {
    let mut by_label = seeded("a-display-name", "us", "by-label", 1);
    by_label
        .labels
        .insert(crate::serve::runner::LABEL_PIPELINE.into(), "demo".into());
    let by_name = seeded("demo", "us", "by-name", 2);
    // Named like the pipeline, but labelled as another: not this pipeline's.
    let mut other = seeded("demo", "us", "other-label", 3);
    other.labels.insert(
        crate::serve::runner::LABEL_PIPELINE.into(),
        "elsewhere".into(),
    );
    let mut unnamed = seeded("x", "us", "unnamed", 4);
    unnamed.name = None;
    let store = store_with(vec![by_label, by_name, other, unnamed]).await;
    let (found, _) = collect_runs(&store, Some("demo"), None, 10, vec![])
        .await
        .unwrap();
    let mut ids: Vec<&str> = found.iter().map(|r| r.run_id.as_str()).collect();
    ids.sort();
    assert_eq!(ids, vec!["by-label", "by-name"]);
    // An unnamed config keeps the no-filter behaviour.
    let (all, _) = collect_runs(&store, None, None, 10, vec![]).await.unwrap();
    assert_eq!(all.len(), 4);
}

/// A page that already fills the limit stops the scan with more runs left
/// unsearched, and says so.
#[tokio::test]
async fn a_full_page_stops_the_scan_before_the_end() {
    let runs: Vec<RunRecord> = (0..5)
        .map(|i| seeded("demo", "us", &format!("run-{i}"), i))
        .collect();
    let store = store_with(runs).await;
    let (found, scan) = collect_runs_bounded(&store, None, None, 2, vec![], 10)
        .await
        .unwrap();
    assert_eq!(found.len(), 2);
    assert!(!scan.complete, "older runs were not searched");
    assert_eq!(scan.scanned, 2);
}
