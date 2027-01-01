//! SERVE-14: `POST /v1/runs/{id}/cancel` on a source-sharded run in cluster mode
//! cancels the shards that have not started and ends the run `cancelled`.
#![cfg(all(feature = "serve", feature = "serve-history-sqlite"))]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_cli::serve::history::sqlite::SqliteHistory;
use faucet_cli::serve::history::{RunHistory, RunRecord, RunStatus, ShardInsert, ShardOutcome};
use std::time::Duration;

#[path = "support/ports.rs"]
mod ports;
use ports::free_port;

fn args(port: u16, history: String) -> faucet_cli::cli::ServeArgs {
    faucet_cli::cli::ServeArgs {
        listen: format!("127.0.0.1:{port}"),
        auth_token: None,
        auth_config: None,
        read_token: None,
        write_token: None,
        admin_token: None,
        no_auth: true,
        allow_unauthenticated_network: false,
        max_concurrent_runs: Some(4),
        max_queued_runs: Some(16),
        default_config: None,
        history: Some(history),
        cors_origin: vec![],
        body_limit_bytes: 1_048_576,
        shutdown_grace_secs: 5,
        shutdown_inline_grace_secs: 30,
        retain_terminal_runs_secs: 604_800,
        idempotency_retention_secs: 86_400,
        log_retention_secs: 0,
        log_max_lines_per_run: 100_000,
        log_buffer: Default::default(),
        local_output_retention_days: 7,
        local_output_in_flight_grace_secs: 60,
        preview_local_outputs: false,
        preview_default_rows: 500,
        preview_max_rows: 5_000,
        lease_ttl_secs: 30,
        metrics_idle_timeout_secs: 86_400,
        probe_timeout_secs: 5,
        env_file: None,
        no_env_file: true,
        no_ui: true,
        cluster: true,
        cluster_poll_secs: 3600,
        cluster_max_attempts: 3,
        triggers: None,
        schedules: Default::default(),
        feeds: Default::default(),
        templates_sync: None,
        policy: None,
        policy_store: Default::default(),
        otel_config: None,
        callback_allow_host: Vec::new(),
        origins: Default::default(),
        mcp: false,
        mcp_allow_mutations: false,
        require_approval: Vec::new(),
        approval_expiry_secs: 86_400,
        vault_key: None,
        vault_previous_key: Vec::new(),
        connect_providers: None,
        allow_subprocess_connectors: false,
        grafana_url: None,
        references: Default::default(),
        pools: Default::default(),
        limits: Default::default(),
    }
}

#[tokio::test]
async fn cancel_stops_unstarted_shards_and_the_run_ends_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("h.db").display());
    let ghost = SqliteHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        "ghost".into(),
    )
    .await
    .unwrap();

    let port = free_port();
    let mut config = faucet_cli::serve::ServeConfig::from_args(args(port, url)).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    for _ in 0..1200 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut run = RunRecord::queued(
        "big".into(),
        None,
        Default::default(),
        None,
        chrono::Utc::now(),
    );
    run.status = RunStatus::Sharded;
    run.config_body = Some("version: 1".into());
    ghost.upsert(&run).await.unwrap();
    let shards: Vec<ShardInsert> = (0..3)
        .map(|i| ShardInsert {
            shard_id: i.to_string(),
            descriptor: serde_json::json!({ "i": i }),
            size_estimate: Some(3 - i),
        })
        .collect();
    ghost.insert_shards("big", &shards).await.unwrap();
    let ghost_shard = ghost
        .claim_shards(1, &faucet_cli::serve::pools::default_only())
        .await
        .unwrap();
    assert_eq!(ghost_shard.len(), 1);
    assert!(
        ghost
            .finalize_shard(
                "big",
                "0",
                ShardOutcome::Completed,
                faucet_cli::serve::history::Fence::Claimed(&ghost_shard[0].claim),
            )
            .await
            .unwrap()
    );

    let r = client
        .post(format!("{base}/v1/runs/big/cancel"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 202);

    let body: serde_json::Value = client
        .get(format!("{base}/v1/runs/big"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(body["status"], "cancelled", "{body}");
    let p = ghost.shard_progress("big").await.unwrap();
    assert_eq!((p.completed, p.cancelled, p.pending), (1, 2, 0));
}

/// A source-sharded run submitted to a cluster runs every shard and ends
/// `completed`, its log stream closing once the last local shard finishes —
/// and the shards together read every row exactly once.
#[cfg(all(feature = "source-sqlite", feature = "sink-sqlite"))]
#[tokio::test]
async fn a_sharded_run_completes_across_its_shards() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("src.db");
    {
        use sqlx::Connection as _;
        let mut conn =
            sqlx::SqliteConnection::connect(&format!("sqlite:{}?mode=rwc", db.display()))
                .await
                .unwrap();
        sqlx::query("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .execute(&mut conn)
            .await
            .unwrap();
        for i in 1..=20 {
            sqlx::query("INSERT INTO t VALUES (?, 'x')")
                .bind(i)
                .execute(&mut conn)
                .await
                .unwrap();
        }
    }
    let out_db = dir.path().join("out.db");
    let url = format!("sqlite:{}", dir.path().join("h.db").display());
    let port = free_port();
    let mut config = faucet_cli::serve::ServeConfig::from_args(args(port, url)).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    for _ in 0..1200 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let yaml = format!(
        "version: 1\nname: sharded\nshard: {{ count: 2 }}\npipeline:\n  \
         source: {{ type: sqlite, config: {{ database_url: \"sqlite:{}\", query: \"SELECT id, v FROM t\", shard: {{ key: id }} }} }}\n  \
         sink: {{ type: sqlite, config: {{ database_url: \"sqlite:{}?mode=rwc\", table_name: out, create_table: true, column_mapping: auto_map }} }}\n",
        db.display(),
        out_db.display(),
    );
    let resp: serde_json::Value = client
        .post(format!("{base}/v1/runs"))
        .json(&serde_json::json!({ "config": yaml }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = resp["run_id"].as_str().expect("run id").to_string();
    let mut status = serde_json::Value::Null;
    for _ in 0..400 {
        let body: serde_json::Value = client
            .get(format!("{base}/v1/runs/{id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        status = body["status"].clone();
        if matches!(status.as_str(), Some("completed" | "failed" | "cancelled")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(status, "completed");
    // Both shards ran and the PK ranges partition the table: every id landed
    // once, none twice, none lost at a range boundary.
    use sqlx::Connection as _;
    let mut conn = sqlx::SqliteConnection::connect(&format!("sqlite:{}", out_db.display()))
        .await
        .unwrap();
    let (rows, distinct, lo, hi): (i64, i64, i64, i64) =
        sqlx::query_as("SELECT count(*), count(DISTINCT id), min(id), max(id) FROM out")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!((rows, distinct, lo, hi), (20, 20, 1, 20));
}

/// Review of #868 (cli F9): `shard:` takes effect only in a cluster, so the
/// sharding refusals (a shared file destination here) apply at a cluster
/// submission, while `faucet run` loads the same config and runs it whole.
#[cfg(all(feature = "source-sqlite", feature = "sink-file"))]
#[tokio::test]
async fn a_cluster_refuses_a_sharded_run_that_sharding_would_break() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = format!(
        "version: 1\nname: shared\nshard: {{ count: 2 }}\npipeline:\n  \
         source: {{ type: sqlite, config: {{ database_url: \"sqlite:{}\", query: \"SELECT 1 AS id\", shard: {{ key: id }} }} }}\n  \
         sink: {{ type: file, config: {{ path: \"{}\" }} }}\n",
        dir.path().join("src.db").display(),
        dir.path().join("out.jsonl").display(),
    );
    let cfg = faucet_cli::config::PipelineConfig::from_text(&yaml, std::path::Path::new("s.yaml"))
        .unwrap();
    let nodes = faucet_cli::expand::expand(&cfg).expect("outside a cluster `shard:` only warns");
    assert!(faucet_cli::expand::check_sharding(&cfg, &nodes).is_err());

    let url = format!("sqlite:{}", dir.path().join("h.db").display());
    let port = free_port();
    let mut config = faucet_cli::serve::ServeConfig::from_args(args(port, url)).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    for _ in 0..1200 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let r = client
        .post(format!("{base}/v1/runs"))
        .json(&serde_json::json!({ "config": yaml }))
        .send()
        .await
        .unwrap();
    let status = r.status().as_u16();
    let body: serde_json::Value = r.json().await.unwrap();
    assert_eq!(status, 422, "{body}");
    assert!(body.to_string().contains("`shard:`"), "{body}");
}

#[tokio::test]
async fn a_flagged_run_that_never_became_sharded_cancels_its_pending_shards() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("h.db").display());
    let history = SqliteHistory::connect(
        &url,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        "me".into(),
    )
    .await
    .unwrap();
    let mut run = RunRecord::queued(
        "half".into(),
        None,
        Default::default(),
        None,
        chrono::Utc::now(),
    );
    run.status = RunStatus::Running;
    history.upsert(&run).await.unwrap();
    let shards: Vec<ShardInsert> = (0..2)
        .map(|i| ShardInsert {
            shard_id: i.to_string(),
            descriptor: serde_json::json!({ "i": i }),
            size_estimate: None,
        })
        .collect();
    history.request_cancel("half").await.unwrap();
    history.insert_shards("half", &shards).await.unwrap();
    assert_eq!(history.cancel_flagged_shards().await.unwrap(), 2);
    assert_eq!(history.cancel_flagged_shards().await.unwrap(), 0);
}

#[tokio::test]
async fn a_budgeted_sharded_run_draws_on_one_run_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("src.db");
    {
        use sqlx::Connection as _;
        let mut conn =
            sqlx::SqliteConnection::connect(&format!("sqlite:{}?mode=rwc", db.display()))
                .await
                .unwrap();
        sqlx::query("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .execute(&mut conn)
            .await
            .unwrap();
        for i in 1..=20 {
            sqlx::query("INSERT INTO t VALUES (?, 'x')")
                .bind(i)
                .execute(&mut conn)
                .await
                .unwrap();
        }
    }
    let out_db = dir.path().join("out.db");
    let url = format!("sqlite:{}", dir.path().join("h.db").display());
    let port = free_port();
    let mut config = faucet_cli::serve::ServeConfig::from_args(args(port, url)).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    for _ in 0..1200 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let yaml = format!(
        "version: 1\nname: sharded\nshard: {{ count: 2 }}\nbudget: {{ max_records: 1000 }}\npipeline:\n  \
         source: {{ type: sqlite, config: {{ database_url: \"sqlite:{}\", query: \"SELECT id, v FROM t\", shard: {{ key: id }} }} }}\n  \
         sink: {{ type: sqlite, config: {{ database_url: \"sqlite:{}?mode=rwc\", table_name: out, create_table: true, column_mapping: auto_map }} }}\n",
        db.display(),
        out_db.display(),
    );
    let resp: serde_json::Value = client
        .post(format!("{base}/v1/runs"))
        .json(&serde_json::json!({ "config": yaml }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = resp["run_id"].as_str().expect("run id").to_string();
    let mut status = serde_json::Value::Null;
    for _ in 0..400 {
        let body: serde_json::Value = client
            .get(format!("{base}/v1/runs/{id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        status = body["status"].clone();
        if matches!(status.as_str(), Some("completed" | "failed" | "cancelled")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(status, "completed");
    let history = SqliteHistory::connect(
        &format!("sqlite:{}", dir.path().join("h.db").display()),
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        "reader".into(),
    )
    .await
    .unwrap();
    let (records, _) = history
        .budget_spent(&id)
        .await
        .unwrap()
        .expect("a run ledger");
    assert_eq!(records, 20, "the shards drew 20 records from one ledger");
    // Both shards ran and the PK ranges partition the table: every id landed
    // once, none twice, none lost at a range boundary.
    use sqlx::Connection as _;
    let mut conn = sqlx::SqliteConnection::connect(&format!("sqlite:{}", out_db.display()))
        .await
        .unwrap();
    let (rows, distinct, lo, hi): (i64, i64, i64, i64) =
        sqlx::query_as("SELECT count(*), count(DISTINCT id), min(id), max(id) FROM out")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!((rows, distinct, lo, hi), (20, 20, 1, 20));
}
