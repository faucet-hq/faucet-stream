//! Embedded web-console serving + auth-boundary tests (serve-ui feature).
#![cfg(feature = "serve-ui")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_cli::cli::ServeArgs;
use faucet_cli::serve::ServeConfig;
use std::time::Duration;

#[path = "support/ports.rs"]
mod ports;
use ports::free_port;

fn args(port: u16) -> ServeArgs {
    ServeArgs {
        listen: format!("127.0.0.1:{port}"),
        auth_token: None,
        auth_config: None,
        read_token: None,
        write_token: None,
        admin_token: None,
        no_auth: true,
        allow_unauthenticated_network: false,
        max_concurrent_runs: Some(2),
        max_queued_runs: Some(8),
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
        references: Default::default(),
        pools: Default::default(),
        limits: Default::default(),
    }
}

async fn boot(args: ServeArgs) -> (String, reqwest::Client) {
    let port = args.listen.rsplit(':').next().unwrap().to_string();
    let mut config = ServeConfig::from_args(args).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    for _ in 0..200 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            return (base, client);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("server did not come up");
}

#[tokio::test(flavor = "multi_thread")]
async fn asset_paths_must_be_plain_relative_names() {
    let port = free_port();
    let (base, client) = boot(args(port)).await;
    for path in [
        "..%2Fui_assets.rs",
        "..%2F..%2F..%2FCargo.toml",
        "views%2F..%2Fapp.js",
        "views%5C..%5Capp.js",
        "%252F..%252Fui_assets.rs",
        "/app.js",
    ] {
        let r = client
            .get(format!("{base}/assets/{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 404, "{path}");
    }
    let r = client
        .get(format!("{base}/assets/views/runs.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_shell_assets_and_spa_fallback() {
    let port = free_port();
    let (base, client) = boot(args(port)).await;

    let r = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(
        r.headers()["content-type"]
            .to_str()
            .unwrap()
            .contains("text/html"),
        "index should be html"
    );

    let r = client
        .get(format!("{base}/assets/styles.css"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(
        r.headers()["content-type"]
            .to_str()
            .unwrap()
            .contains("css")
    );

    let r = client
        .get(format!("{base}/runs"))
        .header("accept", "text/html")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(
        r.headers()["content-type"]
            .to_str()
            .unwrap()
            .contains("text/html")
    );

    let r = client
        .get(format!("{base}/nope"))
        .header("accept", "application/json")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    assert!(r.text().await.unwrap().contains("\"error\""));
}

#[tokio::test(flavor = "multi_thread")]
async fn ui_is_public_but_api_is_gated() {
    let port = free_port();
    let mut a = args(port);
    a.no_auth = false;
    a.auth_token = Some("s3cret".into());
    let (base, client) = boot(a).await;

    let r = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(r.status(), 200);

    let r = client.get(format!("{base}/v1/runs")).send().await.unwrap();
    assert_eq!(r.status(), 401);

    // The new read/probe endpoints sit on the same gated sub-router.
    let r = client
        .get(format!("{base}/v1/schemas"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let r = client
        .post(format!("{base}/v1/doctor"))
        .json(&serde_json::json!({ "config": "version: 1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // `--auth-token` is one implicit admin.
    let me: serde_json::Value = client
        .get(format!("{base}/v1/whoami"))
        .bearer_auth("s3cret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        (me["principal"].as_str(), me["role"].as_str()),
        (Some("token"), Some("admin"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn whoami_without_auth_is_an_anonymous_admin() {
    let port = free_port();
    let (base, client) = boot(args(port)).await;
    let me: serde_json::Value = client
        .get(format!("{base}/v1/whoami"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(me["principal"], "anonymous");
    assert_eq!(me["role"], "admin");
    assert!(
        me["permissions"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("template_admin"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schemas_catalog_and_one_schema() {
    let port = free_port();
    let (base, client) = boot(args(port)).await;

    let r = client
        .get(format!("{base}/v1/schemas"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let body: serde_json::Value = r.json().await.unwrap();
    assert!(body["sources"].is_array() && body["sinks"].is_array());
    let blocks: Vec<&str> = body["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["name"].as_str().unwrap())
        .collect();
    for name in ["state", "dlq", "delivery", "resilience", "sla", "schema"] {
        assert!(blocks.contains(&name), "missing block {name}: {blocks:?}");
    }

    for name in &blocks {
        let r = client
            .get(format!("{base}/v1/schemas/block/{name}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "block {name}");
        assert!(r.json::<serde_json::Value>().await.unwrap().is_object());
    }
    let kinds: Vec<&str> = body["state"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k.as_str().unwrap())
        .collect();
    assert!(kinds.contains(&"file") && kinds.contains(&"memory"));
    for kind in &kinds {
        let r = client
            .get(format!("{base}/v1/schemas/state/{kind}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "state {kind}");
        let schema: serde_json::Value = r.json().await.unwrap();
        assert!(schema["properties"].is_object(), "state {kind}");
    }
    let file: serde_json::Value = client
        .get(format!("{base}/v1/schemas/state/file"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(file["required"], serde_json::json!(["path"]));
    let r = client
        .get(format!("{base}/v1/schemas/state/nope"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);

    let r = client
        .get(format!("{base}/v1/schemas/block/nope"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);

    let r = client
        .get(format!("{base}/v1/schemas/source/rest"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(r.json::<serde_json::Value>().await.unwrap().is_object());

    let r = client
        .get(format!("{base}/v1/schemas/source/nope"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn doctor_rejects_invalid_config() {
    let port = free_port();
    let (base, client) = boot(args(port)).await;
    let r = client
        .post(format!("{base}/v1/doctor"))
        .json(&serde_json::json!({ "config": "::: not yaml :::" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    assert!(r.text().await.unwrap().contains("\"error\""));
}
