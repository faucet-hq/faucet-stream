//! Integration tests for `POST /v1/verify` (#701) and
//! `POST /v1/runs/{id}/rollback` (#706) over a real RBAC server: the handlers
//! run end to end against SQLite, verification reports differences, a run
//! submitted through the control plane is undone by its recorded invocation
//! id, and RBAC is enforced (viewer cannot verify; operator cannot roll back).
#![cfg(feature = "serve")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use serde_json::{Value, json};
use std::time::Duration;

#[path = "support/ports.rs"]
mod ports;
use ports::free_port;

const AUTH_CONFIG: &str = "principals:\n\
    \x20 - name: alice\n\
    \x20   token: admin-tok\n\
    \x20   role: admin\n\
    \x20 - name: bob\n\
    \x20   token: viewer-tok\n\
    \x20   role: viewer\n\
    \x20 - name: carol\n\
    \x20   token: op-tok\n\
    \x20   role: operator\n";

fn tenant_root() -> std::path::PathBuf {
    std::env::temp_dir().join("faucet-verify-rollback-tenants")
}

fn serve_args(port: u16, auth_config: std::path::PathBuf) -> faucet_cli::cli::ServeArgs {
    // A tenant is confined to `<root>/<tenant id>`. The inline routers read
    // the process-installed policy, so the root is one fixed directory.
    let tenant_root = Some(tenant_root());
    faucet_cli::cli::ServeArgs {
        listen: format!("127.0.0.1:{port}"),
        auth_token: None,
        auth_config: Some(auth_config),
        read_token: None,
        write_token: None,
        admin_token: None,
        no_auth: false,
        allow_unauthenticated_network: false,
        max_concurrent_runs: Some(4),
        max_queued_runs: Some(16),
        default_config: None,
        history: Some("memory".into()),
        cors_origin: vec![],
        body_limit_bytes: 1_048_576,
        shutdown_grace_secs: 5,
        shutdown_inline_grace_secs: 30,
        retain_terminal_runs_secs: 604_800,
        idempotency_retention_secs: 86_400,
        log_retention_secs: 604_800,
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
        no_ui: false,
        cluster: false,
        cluster_poll_secs: 2,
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
        references: faucet_cli::cli::ReferenceArgs {
            tenant_path_root: tenant_root,
            ..Default::default()
        },
        pools: Default::default(),
        limits: Default::default(),
    }
}

async fn spawn_server(port: u16, dir: &std::path::Path) {
    spawn_server_with(port, dir, None).await
}

async fn spawn_server_with(port: u16, dir: &std::path::Path, cluster_history: Option<String>) {
    let auth_path = dir.join("auth.yaml");
    std::fs::write(&auth_path, AUTH_CONFIG).unwrap();
    let mut args = serve_args(port, auth_path);
    if let Some(history) = cluster_history {
        args.history = Some(history);
        args.cluster = true;
    }
    let mut config = faucet_cli::serve::ServeConfig::from_args(args).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    for _ in 0..1200 {
        if client
            .get(format!("http://127.0.0.1:{port}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("server did not become healthy on port {port}");
}

async fn exec(db: &str, sql: &str) {
    let pool = sqlx::SqlitePool::connect(db).await.unwrap();
    sqlx::query(sql).execute(&pool).await.unwrap();
    pool.close().await;
}

async fn count(db: &str, sql: &str) -> i64 {
    let pool = sqlx::SqlitePool::connect(db).await.unwrap();
    let n: i64 = sqlx::query_scalar(sql).fetch_one(&pool).await.unwrap();
    pool.close().await;
    n
}

fn config_yaml(src: &str, dst: &str, state: &std::path::Path, extra: &str) -> String {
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
      write_mode: upsert
      key: [id]
  state:
    type: file
    config:
      path: "{}"
{extra}
"#,
        state.display()
    )
}

async fn wait_terminal(client: &reqwest::Client, base: &str, id: &str) -> Value {
    for _ in 0..400 {
        let rec: Value = client
            .get(format!("{base}/v1/runs/{id}"))
            .bearer_auth("admin-tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if ["completed", "failed", "cancelled"].contains(&rec["status"].as_str().unwrap_or("")) {
            return rec;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("run {id} did not finish");
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_and_rollback_endpoints_with_rbac() {
    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    exec(&src, "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)").await;
    exec(
        &src,
        "INSERT INTO src VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    )
    .await;
    exec(
        &dst,
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    exec(&dst, "INSERT INTO dst VALUES (1, 'old-one', 'r0')").await;
    let state = dir.path().join("state");
    let cfg = config_yaml(&src, &dst, &state, "rollback: {}");

    let port = free_port();
    spawn_server(port, dir.path()).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");

    // ── run the mirror through the control plane ──
    let submitted: Value = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = submitted["run_id"].as_str().unwrap().to_string();
    let rec = wait_terminal(&client, &base, &run_id).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    let inv_id = rec["invocations"][0]["run_id"]
        .as_str()
        .expect("invocation run id recorded")
        .to_string();
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 3);

    // ── verify: clean, then drifted ──
    let unauth = client
        .post(format!("{base}/v1/verify"))
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);
    let viewer = client
        .post(format!("{base}/v1/verify"))
        .bearer_auth("viewer-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        viewer.status(),
        403,
        "a viewer cannot verify (a repair writes)"
    );
    let clean = client
        .post(format!("{base}/v1/verify"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert_eq!(clean.status(), 200);
    let clean: Value = clean.json().await.unwrap();
    assert_eq!(clean["differences"].as_array().unwrap().len(), 0, "{clean}");
    assert_eq!(clean["strategy"], "range");

    // A verify that fails once admitted is audited too.
    let unknown_row = client
        .post(format!("{base}/v1/verify"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": cfg, "row": "no-such-row" }))
        .send()
        .await
        .unwrap();
    assert!(
        !unknown_row.status().is_success(),
        "{}",
        unknown_row.text().await.unwrap()
    );

    exec(&dst, "UPDATE dst SET name = 'TWO' WHERE id = 2").await;
    let drifted: Value = client
        .post(format!("{base}/v1/verify"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": cfg, "repair": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        drifted["differences"].as_array().unwrap().len(),
        1,
        "{drifted}"
    );
    assert_eq!(drifted["differences"][0]["kind"], "changed");
    assert_eq!(drifted["repaired_upserts"], 1);
    assert_eq!(
        count(&dst, "SELECT count(*) FROM dst WHERE name = 'two'").await,
        1,
        "repaired"
    );

    // ── rollback: RBAC, unknown run, dry run, real ──
    let op = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert_eq!(op.status(), 403, "rollback is admin-only");
    let missing = client
        .post(format!("{base}/v1/runs/nope/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    // No stored config on a non-cluster server, none supplied → 422.
    let no_cfg = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(no_cfg.status(), 422, "{}", no_cfg.text().await.unwrap());
    let bad_inv = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg, "invocation_id": "not-there" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_inv.status(), 400);

    let dry = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg, "dry_run": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(dry.status(), 200);
    let dry: Value = dry.json().await.unwrap();
    assert_eq!(dry["run_id"], inv_id);
    assert_eq!(dry["applied"], false);
    assert_eq!(dry["dry_run"], true);
    // The repair re-upserted key 2 under another run id → a conflict blocks.
    let blocked: Value = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg, "invocation_id": inv_id }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(blocked["applied"], false, "{blocked}");
    assert_eq!(blocked["conflicts"], 1);
    assert_eq!(
        count(&dst, "SELECT count(*) FROM dst").await,
        3,
        "blocked: untouched"
    );
    let forced: Value = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg, "force": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(forced["applied"], true, "{forced}");
    assert_eq!(forced["mode"], "upsert");
    assert_eq!(forced["restored"], 1);
    assert_eq!(forced["deleted"], 2);
    assert_eq!(forced["bookmark_rewound"], true);
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 1);
    assert_eq!(
        count(&dst, "SELECT count(*) FROM dst WHERE name = 'old-one'").await,
        1
    );
    // A rollback that errors (the run is already undone) is audited too.
    let again = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert!(
        !again.status().is_success(),
        "{}",
        again.text().await.unwrap()
    );

    // A run that recorded no invocation ids (it was accepted, then refused
    // before any pipeline ran — its budget does not allow the sink) cannot be
    // rolled back → 422; a matrix run with several invocations needs
    // `invocation_id` → 400.
    let plain = config_yaml(
        &src,
        &dst,
        &state,
        "rollback: {}\nbudget:\n  allowed_sinks: [nope]",
    );
    let resp = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": plain }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 202, "the run is accepted");
    let accepted: Value = resp.json().await.unwrap();
    let fid = accepted["run_id"].as_str().expect("a run id").to_string();
    let rec = wait_terminal(&client, &base, &fid).await;
    assert_eq!(rec["status"], "failed", "{rec}");
    let r = client
        .post(format!("{base}/v1/runs/{fid}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 422, "{}", r.text().await.unwrap());
    let two_rows = format!(
        "{cfg}matrix:\n  - id: a\n  - id: b\n    source:\n      config: {{ query: \"SELECT id, name FROM src WHERE id = 1\" }}\n"
    );
    let multi: Value = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": two_rows }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mid = multi["run_id"].as_str().expect("submitted").to_string();
    let rec = wait_terminal(&client, &base, &mid).await;
    assert_eq!(rec["invocations"].as_array().unwrap().len(), 2, "{rec}");
    let r = client
        .post(format!("{base}/v1/runs/{mid}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": two_rows, "dry_run": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400, "{}", r.text().await.unwrap());

    // The audit log saw both actions.
    let audit: Value = client
        .get(format!("{base}/v1/audit"))
        .bearer_auth("admin-tok")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let actions: Vec<&str> = audit["entries"]
        .as_array()
        .or_else(|| audit.as_array())
        .map(|a| a.iter().filter_map(|e| e["action"].as_str()).collect())
        .unwrap_or_default();
    assert!(actions.contains(&"verify"), "{audit}");
    assert!(actions.contains(&"run.rollback"), "{audit}");
    let results: Vec<&str> = audit["entries"]
        .as_array()
        .or_else(|| audit.as_array())
        .map(|a| {
            a.iter()
                .filter(|e| e["action"] == "run.rollback")
                .filter_map(|e| e["result"].as_str())
                .collect()
        })
        .unwrap_or_default();
    for r in ["blocked", "ok", "error"] {
        assert!(results.contains(&r), "{r}: {results:?}");
    }
    let verify_results: Vec<&str> = audit["entries"]
        .as_array()
        .or_else(|| audit.as_array())
        .map(|a| {
            a.iter()
                .filter(|e| e["action"] == "verify")
                .filter_map(|e| e["result"].as_str())
                .collect()
        })
        .unwrap_or_default();
    for r in ["equal", "error"] {
        assert!(verify_results.contains(&r), "{r}: {verify_results:?}");
    }
}

/// #789 SERVE-27: a run whose config has no `name:` executed under the
/// runner's `serve` name, so rollback must look its marker up there too.
#[tokio::test(flavor = "multi_thread")]
async fn rollback_finds_a_run_whose_config_has_no_name() {
    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    exec(&src, "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)").await;
    exec(&src, "INSERT INTO src VALUES (1, 'one'), (2, 'two')").await;
    exec(
        &dst,
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let state = dir.path().join("state");
    let cfg = config_yaml(&src, &dst, &state, "rollback: {}").replace("name: mirror\n", "");
    let port = free_port();
    spawn_server(port, dir.path()).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let submitted: Value = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": cfg, "name": "display-name" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = submitted["run_id"].as_str().unwrap().to_string();
    let rec = wait_terminal(&client, &base, &run_id).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    let undone = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap();
    assert_eq!(undone.status(), 200, "{}", undone.text().await.unwrap());
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 0);
}

fn inline_router(dir: &std::path::Path, require_approval: Vec<String>) -> axum::Router {
    use faucet_cli::serve::{self, history::memory::MemoryHistory, state::ServerState};
    let auth_path = dir.join("auth.yaml");
    std::fs::write(&auth_path, AUTH_CONFIG).unwrap();
    let mut args = serve_args(0, auth_path);
    args.require_approval = require_approval;
    let config = serve::ServeConfig::from_args(args).unwrap();
    serve::references::install(config.references.clone());
    let state = ServerState::new(
        &config,
        None,
        Default::default(),
        std::sync::Arc::new(MemoryHistory::new(config.idempotency_retention)),
        serve::logs::LogHub::new(),
        None,
        #[cfg(feature = "triggers")]
        serve::triggers::health::TriggersHandle::empty(),
    );
    serve::server::build_router(state, &config, &Default::default())
}

async fn post_inline(app: &axum::Router, route: &str, token: &str, body: Value) -> (u16, Value) {
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt as _;

    let response = app
        .clone()
        .oneshot(
            Request::post(route)
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, body)
}

#[tokio::test]
async fn config_driven_verify_repair_obeys_approval() {
    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    exec(&src, "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)").await;
    exec(&src, "INSERT INTO src VALUES (1, 'one')").await;
    exec(&dst, "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT)").await;
    let state = dir.path().join("state");
    let cfg = config_yaml(&src, &dst, &state, "verify: { repair: true }");
    let app = inline_router(dir.path(), vec!["run".into()]);
    let verify = |config: &str, dry_run| {
        post_inline(
            &app,
            "/v1/verify",
            "op-tok",
            json!({ "config": config, "dry_run": dry_run }),
        )
    };
    let (status, denied) = verify(&cfg, false).await;
    assert_eq!(status, 403, "{denied}");
    assert!(
        denied
            .to_string()
            .contains("requires an approved change request"),
        "{denied}"
    );

    let readonly = cfg.replace("repair: true", "repair: false");
    for (cfg, dry_run) in [(&readonly, false), (&cfg, true)] {
        let (status, report) = verify(cfg, dry_run).await;
        assert_eq!(status, 200, "{report}");
        assert_eq!(
            report["differences"].as_array().unwrap().len(),
            1,
            "{report}"
        );
    }
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 0);
}

#[tokio::test]
async fn unnamed_verify_and_dlq_replay_share_the_original_server_lease() {
    test_server_derived_write_lease(None).await;
}

#[cfg(feature = "tenants")]
#[tokio::test]
async fn tenant_dlq_replay_shares_its_original_server_lease() {
    test_server_derived_write_lease(Some("acme")).await;
}

async fn test_server_derived_write_lease(tenant: Option<&str>) {
    let dir = tempfile::tempdir().unwrap();
    // A tenant's databases, state and DLQ all live in its own directory.
    let base = match tenant {
        Some(t) => tenant_root().join(t).join(dir.path().file_name().unwrap()),
        None => dir.path().to_path_buf(),
    };
    std::fs::create_dir_all(&base).unwrap();
    let src = format!("sqlite://{}?mode=rwc", base.join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", base.join("dst.db").display());
    exec(&src, "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)").await;
    exec(&src, "INSERT INTO src VALUES (1, 'one')").await;
    exec(&dst, "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT)").await;
    let state = base.join("state");
    let dlq = base.join("replay.jsonl");
    std::fs::write(
        &dlq,
        format!(
            "{}\n",
            faucet_core::build_envelope(
                &json!({"id": 1, "name": "one"}),
                &faucet_core::FaucetError::Sink("test fixture".into()),
                faucet_core::DlqReason::Partial,
                "sqlite",
                "mirror",
                "row-0",
                0,
            )
        ),
    )
    .unwrap();
    let mut cfg = config_yaml(&src, &dst, &state, "");
    let scope = if let Some(tenant) = tenant {
        format!("{tenant}::mirror::row-0")
    } else {
        cfg = cfg.replace("name: mirror\n", "");
        "serve::row-0".into()
    };
    let app = inline_router(dir.path(), Vec::new());
    if let Some(tenant) = tenant {
        let (status, created) =
            post_inline(&app, "/v1/tenants", "admin-tok", json!({ "id": tenant })).await;
        assert_eq!(status, 201, "{created}");
    }
    let held = faucet_cli::pipeline_state::lease::try_acquire(
        std::sync::Arc::new(faucet_core::FileStateStore::new(&state)),
        &scope,
        "active-run",
        false,
    )
    .await
    .unwrap()
    .unwrap();
    let verify = |dry_run| {
        post_inline(
            &app,
            "/v1/verify",
            "op-tok",
            json!({ "config": cfg, "repair": true, "dry_run": dry_run }),
        )
    };
    let replay = |dry_run| {
        post_inline(
            &app,
            "/v1/dlq/replay",
            "op-tok",
            json!({ "config": cfg, "from": dlq, "tenant": tenant, "dry_run": dry_run }),
        )
    };
    if tenant.is_none() {
        let (status, report) = verify(true).await;
        assert_eq!(status, 200, "{report}");
        let (status, blocked) = verify(false).await;
        assert_eq!(status, 409, "{blocked}");
        let msg = blocked.to_string();
        assert!(msg.contains(&scope) && msg.contains("active-run"), "{msg}");
    }
    let (status, preview) = replay(true).await;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(preview["candidates"], 1, "{preview}");
    let (status, blocked) = replay(false).await;
    assert_eq!(status, 409, "{blocked}");
    let msg = blocked.to_string();
    assert!(msg.contains(&scope) && msg.contains("active-run"), "{msg}");
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 0);

    held.release().await;
    let (status, report) = replay(false).await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["records_written"], 1, "{report}");
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 1);
}

/// In cluster mode the run's config is stored with it, so rollback needs no
/// `config` in the request: it loads the stored body as the run was executed.
#[cfg(feature = "serve-history-sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn cluster_rollback_uses_the_stored_config() {
    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    exec(&src, "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)").await;
    exec(&src, "INSERT INTO src VALUES (1, 'one'), (2, 'two')").await;
    exec(
        &dst,
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    exec(&dst, "INSERT INTO dst VALUES (1, 'old-one', 'r0')").await;
    let state = dir.path().join("state");
    let cfg = config_yaml(&src, &dst, &state, "rollback: {}");
    let port = free_port();
    let history = format!("sqlite:{}", dir.path().join("history.db").display());
    spawn_server_with(port, dir.path(), Some(history)).await;
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let submitted: Value = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("op-tok")
        .json(&json!({ "config": cfg }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = submitted["run_id"].as_str().unwrap().to_string();
    let rec = wait_terminal(&client, &base, &run_id).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 2);

    let undone = client
        .post(format!("{base}/v1/runs/{run_id}/rollback"))
        .bearer_auth("admin-tok")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    let status = undone.status();
    let body = undone.text().await.unwrap();
    assert_eq!(status, 200, "{body}");
    let report: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(report["applied"], true, "{report}");
    assert_eq!(
        count(&dst, "SELECT count(*) FROM dst WHERE id = 2").await,
        0,
        "the run's insert is undone"
    );
    assert_eq!(
        count(
            &dst,
            "SELECT count(*) FROM dst WHERE id = 1 AND name = 'old-one'"
        )
        .await,
        1,
        "the row it overwrote is restored"
    );
}

/// A router over a history the test also holds, so it can read what the
/// server recorded and add a record the way a trigger's run would be stored.
fn inline_router_over(
    dir: &std::path::Path,
) -> (
    axum::Router,
    std::sync::Arc<faucet_cli::serve::history::memory::MemoryHistory>,
) {
    use faucet_cli::serve::{self, history::memory::MemoryHistory, state::ServerState};
    let auth_path = dir.join("auth.yaml");
    std::fs::write(&auth_path, AUTH_CONFIG).unwrap();
    let config = serve::ServeConfig::from_args(serve_args(0, auth_path)).unwrap();
    let history = std::sync::Arc::new(MemoryHistory::new(config.idempotency_retention));
    let state = ServerState::new(
        &config,
        None,
        Default::default(),
        history.clone(),
        serve::logs::LogHub::new(),
        None,
        #[cfg(feature = "triggers")]
        serve::triggers::health::TriggersHandle::empty(),
    );
    (
        serve::server::build_router(state, &config, &Default::default()),
        history,
    )
}

/// Rolling a run back lists the runs a `dataset_updated` trigger started from
/// its dataset updates (they are not undone), in the answer and in the audit
/// record of the rollback.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_lists_the_runs_triggered_by_the_undone_run() {
    use faucet_cli::serve::history::{AuditFilter, RunHistory as _, RunRecord};

    let dir = tempfile::tempdir().unwrap();
    let src = format!("sqlite://{}?mode=rwc", dir.path().join("src.db").display());
    let dst = format!("sqlite://{}?mode=rwc", dir.path().join("dst.db").display());
    exec(&src, "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)").await;
    exec(&src, "INSERT INTO src VALUES (1, 'one'), (2, 'two')").await;
    exec(
        &dst,
        "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, _faucet_run_id TEXT)",
    )
    .await;
    let state = dir.path().join("state");
    let cfg = config_yaml(&src, &dst, &state, "rollback: {}");
    let (app, history) = inline_router_over(dir.path());

    let (status, submitted) =
        post_inline(&app, "/v1/runs", "op-tok", json!({ "config": cfg })).await;
    assert_eq!(status, 202, "{submitted}");
    let run_id = submitted["run_id"].as_str().unwrap().to_string();
    let mut finished = false;
    for _ in 0..400 {
        if history
            .get(&run_id)
            .await
            .unwrap()
            .is_some_and(|r| r.status.is_terminal())
        {
            finished = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(finished, "the run finished");
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 2);

    // A run a trigger started from this run's update.
    let mut downstream = RunRecord::queued(
        "downstream-1".into(),
        None,
        Default::default(),
        None,
        chrono::Utc::now(),
    );
    downstream.upstream_runs = vec![run_id.clone()];
    history.upsert(&downstream).await.unwrap();

    let (status, report) = post_inline(
        &app,
        &format!("/v1/runs/{run_id}/rollback"),
        "admin-tok",
        json!({ "config": cfg }),
    )
    .await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["applied"], true, "{report}");
    assert_eq!(report["downstream_runs"], json!(["downstream-1"]));
    assert_eq!(count(&dst, "SELECT count(*) FROM dst").await, 0);

    let audit = history
        .list_audit(&AuditFilter {
            action: Some("run.rollback".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let detail = audit
        .iter()
        .find_map(|a| a.detail.clone())
        .expect("the rollback's audit record carries a detail");
    assert!(
        detail.contains("started by dataset_updated triggers") && detail.contains("downstream-1"),
        "{detail}"
    );
}
