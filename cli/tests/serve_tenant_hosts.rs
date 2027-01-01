//! What a tenant's run may reach with no `--tenant-allow-internal-host` (PR
//! #1194 review, S3). Its own test binary: the server installs its reference
//! policy process-wide, and the tenant suite in `serve_tenants.rs` runs with
//! its loopback mock servers allowed, which this policy must not share.
#![cfg(all(
    feature = "tenants",
    feature = "source-rest",
    feature = "sink-jsonl",
    feature = "serve-history-sqlite"
))]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
#![allow(dead_code)] // the client helpers are shared in shape with serve_tenants.rs

use serde_json::{Value, json};
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[path = "support/ports.rs"]
mod ports;
use ports::free_port;

const AUTH_CONFIG: &str = "principals:\n\
    \x20 - { name: alice, token: admin-tok, role: admin }\n\
    \x20 - { name: bob, token: op-tok, role: operator }\n\
    \x20 - { name: carol, token: view-tok, role: viewer }\n\
    \x20 - { name: acme-app, token: acme-tok, role: operator, tenant: acme }\n\
    \x20 - { name: acme-admin, token: acme-admin-tok, role: admin, tenant: acme }\n\
    \x20 - { name: globex-admin, token: globex-admin-tok, role: admin, tenant: globex }\n";

fn serve_args(
    port: u16,
    dir: &std::path::Path,
    history: Option<String>,
    providers: std::path::PathBuf,
    triggers: Option<std::path::PathBuf>,
    require_approval: Vec<String>,
) -> faucet_cli::cli::ServeArgs {
    let auth_path = dir.join("auth.yaml");
    std::fs::write(&auth_path, AUTH_CONFIG).unwrap();
    faucet_cli::cli::ServeArgs {
        listen: format!("127.0.0.1:{port}"),
        auth_token: None,
        auth_config: Some(auth_path),
        read_token: None,
        write_token: None,
        admin_token: None,
        no_auth: false,
        allow_unauthenticated_network: false,
        max_concurrent_runs: Some(4),
        max_queued_runs: Some(32),
        default_config: None,
        history: history.or_else(|| Some("memory".into())),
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
        no_ui: true,
        cluster: false,
        cluster_poll_secs: 2,
        cluster_max_attempts: 3,
        triggers,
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
        require_approval,
        approval_expiry_secs: 86_400,
        vault_key: Some("test-vault-key-0123456789abcdef0123".into()),
        vault_previous_key: Vec::new(),
        connect_providers: Some(providers),
        allow_subprocess_connectors: false,
        grafana_url: None,
        references: faucet_cli::cli::ReferenceArgs {
            // A tenant is confined to `<root>/<tenant id>`: tests put their
            // tenants' files there.
            tenant_path_root: Some(dir.join("tenants")),
            // Nothing internal is allowed for tenants: what a tenant's run may
            // reach is what its template names.
            ..Default::default()
        },
        pools: Default::default(),
        limits: Default::default(),
    }
}

struct Api {
    base: String,
    client: reqwest::Client,
}

impl Api {
    async fn send(
        &self,
        m: reqwest::Method,
        token: &str,
        p: &str,
        body: Option<Value>,
    ) -> (u16, Value) {
        let mut req = self
            .client
            .request(m, format!("{}{p}", self.base))
            .bearer_auth(token);
        if let Some(b) = body {
            req = req.json(&b);
        }
        let r = req.send().await.unwrap();
        let status = r.status().as_u16();
        let text = r.text().await.unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    }
    async fn post(&self, token: &str, p: &str, body: Value) -> (u16, Value) {
        self.send(reqwest::Method::POST, token, p, Some(body)).await
    }
    async fn get(&self, token: &str, p: &str) -> (u16, Value) {
        self.send(reqwest::Method::GET, token, p, None).await
    }
    async fn put(&self, token: &str, p: &str, body: Value) -> (u16, Value) {
        self.send(reqwest::Method::PUT, token, p, Some(body)).await
    }
    async fn delete(&self, token: &str, p: &str) -> (u16, Value) {
        self.send(reqwest::Method::DELETE, token, p, None).await
    }
    async fn wait_run(&self, run_id: &str) -> Value {
        for _ in 0..800 {
            let (_, rec) = self.get("admin-tok", &format!("/v1/runs/{run_id}")).await;
            match rec["status"].as_str().unwrap_or("") {
                "completed" | "failed" | "cancelled" => return rec,
                _ => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        }
        panic!("run {run_id} did not finish");
    }
}

async fn spawn(dir: &std::path::Path, idp: &str) -> Api {
    let providers = dir.join("providers.yaml");
    std::fs::write(
        &providers,
        format!(
            "version: 1\nproviders:\n  - name: crm\n    authorize_url: {idp}/authorize\n    token_url: {idp}/token\n    client_id: cid\n    client_secret: csecret\n    scopes: [read, offline_access]\n    redirect_base: https://faucet.example\n    allowed_redirects: [https://app.example]\n"
        ),
    )
    .unwrap();
    let port = free_port();
    let mut config = faucet_cli::serve::ServeConfig::from_args(serve_args(
        port,
        dir,
        None,
        providers,
        None,
        Vec::new(),
    ))
    .unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(
            config,
            faucet_cli::serve::McpServeSettings {
                enabled: false,
                allow_mutations: false,
            },
        )
        .await;
    });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    for _ in 0..1200 {
        if client
            .get(format!("http://127.0.0.1:{port}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Api {
        base: format!("http://127.0.0.1:{port}"),
        client,
    }
}

fn lines(p: &std::path::Path) -> usize {
    std::fs::read_to_string(p)
        .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0)
}

/// #1194 review (S3): with no `--tenant-allow-internal-host`, a tenant's run of
/// an operator's template still reaches the private host the operator wrote
/// into the template (it is the operator's choice), while the same private
/// host supplied through a param is refused at submit.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_run_reaches_the_host_its_template_names_but_not_one_a_param_supplies() {
    let dir = tempfile::tempdir().unwrap();
    let rows = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/rows"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": 1}])))
        .mount(&rows)
        .await;
    let api = spawn(dir.path(), &rows.uri()).await;
    let (code, t) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "acme"}))
        .await;
    assert_eq!(code, 201, "{t}");
    let out = dir.path().join("tenants/acme/out.jsonl");
    let written = format!(
        "version: 1\nkind: pipeline\nname: named-host\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{}\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        rows.uri(),
        out.display()
    );
    let by_param = format!(
        "version: 1\nkind: pipeline\nname: param-host\nparams:\n  base:\n    type: string\n    default: \"https://api.example.com\"\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"${{param.base}}\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        out.display()
    );
    for body in [written, by_param] {
        let (code, reg) = api
            .post(
                "admin-tok",
                "/v1/templates",
                json!({"config": body, "launch": true}),
            )
            .await;
        assert_eq!(code, 201, "{reg}");
    }
    let (code, run) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/templates/named-host/runs",
            json!({}),
        )
        .await;
    assert_eq!(code, 202, "{run}");
    let rec = api.wait_run(run["run_id"].as_str().unwrap()).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    assert_eq!(lines(&out), 1);

    let (code, refused) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/templates/param-host/runs",
            json!({"params": {"base": rows.uri()}}),
        )
        .await;
    assert_eq!(code, 403, "{refused}");
    assert!(
        refused.to_string().contains("a value a caller supplied"),
        "{refused}"
    );
}

/// #1190 SERVE-CORE-L13: a replay of a keyed request is answered from its
/// stored digest before the tenant's admission is counted, so a client that
/// retries while its tenant is at its run limit gets its run back, not a 429;
/// a different key is still refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_replayed_request_is_answered_before_the_tenants_admission() {
    let dir = tempfile::tempdir().unwrap();
    let rows = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/rows"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!([{"id": 1}]))
                .set_delay(Duration::from_secs(3)),
        )
        .mount(&rows)
        .await;
    let api = spawn(dir.path(), &rows.uri()).await;
    let (code, t) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "acme", "limits": {"max_concurrent_runs": 1}}),
        )
        .await;
    assert_eq!(code, 201, "{t}");
    let out = dir.path().join("tenants/acme/out.jsonl");
    let body = format!(
        "version: 1\nkind: pipeline\nname: slow-rows\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{}\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        rows.uri(),
        out.display()
    );
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": body, "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let url = "/v1/tenants/acme/templates/slow-rows/runs";
    let (code, first) = api
        .post("op-tok", url, json!({"idempotency_key": "k1"}))
        .await;
    assert_eq!(code, 202, "{first}");
    let (code, again) = api
        .post("op-tok", url, json!({"idempotency_key": "k1"}))
        .await;
    assert_eq!(code, 202, "a replay is not admitted again: {again}");
    assert_eq!(again["run_id"], first["run_id"], "{again}");
    let (code, other) = api
        .post("op-tok", url, json!({"idempotency_key": "k2"}))
        .await;
    assert_eq!(code, 429, "{other}");
    let rec = api.wait_run(first["run_id"].as_str().unwrap()).await;
    assert_eq!(rec["status"], "completed", "{rec}");
}
