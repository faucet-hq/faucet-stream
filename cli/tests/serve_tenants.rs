//! Multi-tenant embedded integrations end to end (#709): tenants, sealed
//! connections resolved by `auth: { ref }`, `${tenant.*}` routing, tenant
//! state namespaces, per-tenant limits, template runs and fan-out,
//! tenant-scoped principals, the hosted OAuth connect flow, re-auth
//! detection, the audit trail and the delete cascade — over a real server,
//! once on the in-memory history and once on SQLite.
#![allow(unsafe_code)] // tests set process environment variables
#![cfg(all(
    feature = "tenants",
    feature = "source-rest",
    feature = "sink-jsonl",
    feature = "serve-history-sqlite"
))]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use serde_json::{Value, json};
use std::time::Duration;
use wiremock::matchers::{body_string_contains, header, method, path};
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
    // Debug builds only: schedules may tick every second instead of every 5
    // minutes, so these tests see ticks without waiting.
    unsafe { std::env::set_var("FAUCET_SCHEDULE_TEST_MIN_INTERVAL_SECS", "0") };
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
            // The tests' mock servers listen on loopback.
            tenant_allow_internal_host: vec!["127.0.0.1".into()],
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

async fn spawn(dir: &std::path::Path, history: Option<String>, idp: &str) -> Api {
    spawn_with(dir, history, idp, None).await
}

async fn spawn_with(
    dir: &std::path::Path,
    history: Option<String>,
    idp: &str,
    triggers: Option<std::path::PathBuf>,
) -> Api {
    spawn_full(dir, history, idp, triggers, Vec::new()).await
}

async fn spawn_full(
    dir: &std::path::Path,
    history: Option<String>,
    idp: &str,
    triggers: Option<std::path::PathBuf>,
    require_approval: Vec<String>,
) -> Api {
    spawn_tuned(dir, history, idp, triggers, require_approval, |_| {}).await
}

async fn spawn_tuned(
    dir: &std::path::Path,
    history: Option<String>,
    idp: &str,
    triggers: Option<std::path::PathBuf>,
    require_approval: Vec<String>,
    tune: impl FnOnce(&mut faucet_cli::serve::ServeConfig),
) -> Api {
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
        history,
        providers,
        triggers,
        require_approval,
    ))
    .unwrap();
    config.log_level = "warn".into();
    tune(&mut config);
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

fn template(api_base: &str, out_dir: &std::path::Path, state_dir: &std::path::Path) -> String {
    format!(
        "version: 1\nkind: pipeline\nname: tenant-sync\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: {api_base}\n      path: /items\n      records_path: \"$.items[*]\"\n      auth: {{ ref: api }}\n  sink:\n    type: jsonl\n    config:\n      path: \"{}/${{tenant.id}}/out-${{tenant.id}}.jsonl\"\n  state:\n    type: file\n    config:\n      path: {}\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        out_dir.display(),
        state_dir.display()
    )
}

/// A config a tenant caller submits itself is held to the tenant's directory
/// for every path, its state file included.
fn caller_state(
    config: String,
    state_dir: &std::path::Path,
    tenant_dir: &std::path::Path,
) -> String {
    config.replace(
        &state_dir.display().to_string(),
        &tenant_dir.join("state").display().to_string(),
    )
}

fn lines(p: &std::path::Path) -> usize {
    std::fs::read_to_string(p)
        .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0)
}

async fn scenario(history: impl Fn(&std::path::Path) -> Option<String>) {
    let dir = tempfile::tempdir().unwrap();
    let data = MockServer::start().await;
    let idp = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .and(header("authorization", "Bearer acme-secret-token"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": 1}, {"id": 2}]})),
        )
        .mount(&data)
        .await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .and(header("authorization", "Bearer globex-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": 9}]})))
        .mount(&data)
        .await;
    // Hosted connect: the code exchange grants a refresh token; refreshing it
    // is refused (a revoked grant).
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=authorization_code"))
        .and(body_string_contains("code_verifier="))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "at1", "refresh_token": "rt-granted", "expires_in": 3600
        })))
        .mount(&idp)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=refresh_token"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"error": "invalid_grant"})))
        .mount(&idp)
        .await;

    let api = spawn(dir.path(), history(dir.path()), &idp.uri()).await;
    let out = dir.path().join("tenants");
    let state_dir = dir.path().join("state");
    std::fs::create_dir_all(&out).unwrap();

    // ── Tenants ────────────────────────────────────────────────────────────
    let (code, t) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "acme", "name": "Acme", "labels": {"region": "eu"},
                   "limits": {"max_concurrent_runs": 5, "max_records_per_run": 100}}),
        )
        .await;
    assert_eq!(code, 201, "{t}");
    assert_eq!(t["limits"]["max_records_per_run"], 100);
    let (code, _) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "globex"}))
        .await;
    assert_eq!(code, 201);
    let (code, _) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "acme"}))
        .await;
    assert_eq!(code, 409);
    let (code, _) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "Bad Id"}))
        .await;
    assert_eq!(code, 400);
    let (code, _) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "z", "limits": {"max_concurrent_runs": 0}}),
        )
        .await;
    assert_eq!(code, 400);
    // An operator may not create tenants.
    let (code, _) = api
        .post("op-tok", "/v1/tenants", json!({"id": "nope"}))
        .await;
    assert_eq!(code, 403);

    // ── Connections ────────────────────────────────────────────────────────
    let (code, c) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connections",
            json!({"name": "api", "provider": {"type": "static", "config": {"token": "acme-secret-token"}}}),
        )
        .await;
    assert_eq!(code, 201, "{c}");
    assert_eq!(c["provider_type"], "static");
    assert_eq!(c["status"], "active");
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/tenants/globex/connections",
            json!({"name": "api", "provider": {"type": "static", "config": {"token": "globex-token"}}}),
        )
        .await;
    assert_eq!(code, 201);
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connections",
            json!({"name": "api", "provider": {"type": "static", "config": {"token": "x-secret-value"}}}),
        )
        .await;
    assert_eq!(code, 409, "a second create of the same name conflicts");
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connections",
            json!({"name": "bad", "provider": {"type": "nope", "config": {}}}),
        )
        .await;
    assert_eq!(code, 400);
    // A connection is the tenant's input: its token endpoint may not reach a
    // metadata host, and it may not name a local file.
    let (code, body) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connections",
            json!({"name": "meta", "provider": {"type": "oauth2", "config": {
                "token_url": "http://169.254.169.254/latest/meta-data/iam/",
                "client_id": "x", "client_secret": "y"}}}),
        )
        .await;
    assert_eq!(code, 403, "{body}");
    assert!(body.to_string().contains("169.254.169.254"), "{body}");
    let (code, body) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connections",
            json!({"name": "persisted", "provider": {"type": "oauth2_refresh", "config": {
                "token_url": "https://idp.example/token", "client_id": "x",
                "refresh_token": "r", "persist": {"path": "/tmp/faucet-other", "key": "k"}}}}),
        )
        .await;
    assert_eq!(code, 403, "{body}");
    assert!(body.to_string().contains("persist"), "{body}");
    let (_, listed) = api.get("admin-tok", "/v1/tenants/acme/connections").await;
    assert!(
        !listed.to_string().contains("acme-secret-token"),
        "{listed}"
    );
    let (_, detail) = api.get("admin-tok", "/v1/tenants/acme").await;
    assert!(
        !detail.to_string().contains("acme-secret-token"),
        "{detail}"
    );
    assert_eq!(detail["connections"][0]["name"], "api");

    // ── A template run for a tenant ────────────────────────────────────────
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": template(&data.uri(), &out, &state_dir), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let id = reg["id"].as_str().unwrap().to_string();

    let (code, r) = api
        .post(
            "op-tok",
            &format!("/v1/tenants/acme/templates/{id}/runs"),
            json!({}),
        )
        .await;
    assert_eq!(code, 202, "{r}");
    let rec = api.wait_run(r["run_id"].as_str().unwrap()).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    assert_eq!(rec["tenant"], "acme");
    assert_eq!(
        lines(&out.join("acme").join("out-acme.jsonl")),
        2,
        "{}",
        std::fs::read_to_string(out.join("acme").join("out-acme.jsonl")).unwrap_or_default()
    );

    // A run for a tenant never runs an untested version (#856).
    let (code, r) = api
        .post(
            "op-tok",
            &format!("/v1/tenants/acme/templates/{id}/runs"),
            json!({"version": 1, "allow_untested": true}),
        )
        .await;
    assert_eq!(code, 403, "{r}");
    assert!(r.to_string().contains("allow_untested"), "{r}");

    // A tenant's callback stays off the server's own host and network (#862 M-002).
    for url in [
        "http://127.0.0.1:9/x",
        "https://10.0.0.5/x",
        "http://[::1]/x",
    ] {
        let (code, r) = api
            .post(
                "op-tok",
                &format!("/v1/tenants/acme/templates/{id}/runs"),
                json!({"callback": {"url": url, "method": "DELETE"}}),
            )
            .await;
        assert_eq!(code, 422, "{url}: {r}");
        assert!(r.to_string().contains("loopback / private"), "{r}");
    }

    // ── Fan-out across every tenant ────────────────────────────────────────
    let (code, fan) = api
        .post(
            "op-tok",
            &format!("/v1/templates/{id}/fanout"),
            json!({"tenants": "all"}),
        )
        .await;
    assert_eq!(code, 200, "{fan}");
    let results = fan["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "{fan}");
    for res in results {
        assert_eq!(res["status"], "submitted", "{fan}");
        let rec = api.wait_run(res["run_id"].as_str().unwrap()).await;
        assert_eq!(rec["status"], "completed", "{rec}");
        assert_eq!(rec["labels"]["fanout"], fan["fanout_id"]);
    }
    assert_eq!(lines(&out.join("globex").join("out-globex.jsonl")), 1);
    let (_, fan) = api
        .post(
            "op-tok",
            &format!("/v1/templates/{id}/fanout"),
            json!({"tenants": ["globex", "ghost"]}),
        )
        .await;
    let ghost = fan["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["tenant"] == "ghost")
        .cloned()
        .unwrap();
    assert_eq!(ghost["status"], "skipped");
    for res in fan["results"].as_array().unwrap() {
        if let Some(run) = res["run_id"].as_str() {
            api.wait_run(run).await;
        }
    }

    // Runs are listed per tenant.
    let (_, page) = api.get("admin-tok", "/v1/runs?tenant=acme").await;
    let acme_runs = page["runs"].as_array().unwrap();
    assert_eq!(acme_runs.len(), 2, "{page}");
    assert!(acme_runs.iter().all(|r| r["tenant"] == "acme"));

    // A retried keyed fan-out replays every tenant's run (#789 SERVE-36).
    let keyed = json!({"tenants": "all", "idempotency_key": "fan-1"});
    let (_, first) = api
        .post(
            "op-tok",
            &format!("/v1/templates/{id}/fanout"),
            keyed.clone(),
        )
        .await;
    let (_, again) = api
        .post("op-tok", &format!("/v1/templates/{id}/fanout"), keyed)
        .await;
    assert_eq!(first["fanout_id"], again["fanout_id"], "{again}");
    for (a, b) in first["results"]
        .as_array()
        .unwrap()
        .iter()
        .zip(again["results"].as_array().unwrap())
    {
        assert_eq!(b["status"], "submitted", "{again}");
        assert_eq!(a["run_id"], b["run_id"], "{again}");
        api.wait_run(a["run_id"].as_str().unwrap()).await;
    }
    // The same key with another payload is a failure, not a skip.
    let (_, other) = api
        .post(
            "op-tok",
            &format!("/v1/templates/{id}/fanout"),
            json!({"tenants": "all", "idempotency_key": "fan-1", "labels": {"x": "y"}}),
        )
        .await;
    assert!(
        other["results"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["status"] == "failed"),
        "{other}"
    );

    // ── Tenant-scoped principal ────────────────────────────────────────────
    let (_, mine) = api.get("acme-tok", "/v1/runs").await;
    assert!(
        mine["runs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["tenant"] == "acme")
    );
    let (_, page) = api.get("admin-tok", "/v1/runs?tenant=globex").await;
    let globex_run = page["runs"][0]["run_id"].as_str().unwrap().to_string();
    let (code, _) = api.get("acme-tok", &format!("/v1/runs/{globex_run}")).await;
    assert_eq!(code, 404);
    let (code, _) = api.get("acme-tok", "/v1/runs?tenant=globex").await;
    assert_eq!(code, 404);
    let (code, _) = api.get("acme-tok", "/v1/tenants/globex").await;
    assert_eq!(code, 404);
    let (code, tenants) = api.get("acme-tok", "/v1/tenants").await;
    assert_eq!(code, 200);
    assert_eq!(tenants.as_array().unwrap().len(), 1);
    // The rows endpoint shows a tenant its own state and runs, read under
    // its namespace and filtered by tenant (#789 SERVE-31).
    let (code, rows) = api
        .get("acme-tok", &format!("/v1/templates/{id}/rows"))
        .await;
    assert_eq!(code, 200, "{rows}");
    let row_state = &rows["rows"][0]["state"];
    assert!(row_state["last_success"].is_string(), "{rows}");
    assert!(!rows.to_string().contains("state omitted"), "{rows}");
    let (code, _) = api.get("acme-tok", "/v1/audit").await;
    assert_eq!(code, 403);
    // An operator-level route outside the tenant's scope is refused for the
    // scoped principal even though its role would allow it.
    let (code, err) = api
        .post(
            "acme-tok",
            &format!("/v1/templates/{id}/fanout"),
            json!({"tenants": "all"}),
        )
        .await;
    assert_eq!(code, 403, "{err}");
    assert!(err.to_string().contains("confined to tenant"), "{err}");
    let (code, _) = api
        .post("acme-tok", "/v1/tenants", json!({"id": "x"}))
        .await;
    assert_eq!(code, 403);
    let (code, _) = api
        .send(
            reqwest::Method::DELETE,
            "acme-tok",
            "/v1/tenants/acme",
            None,
        )
        .await;
    assert_eq!(code, 403);
    // A scoped principal may not submit a config of its own, through any
    // route: it runs registered templates only.
    let raw = json!({"config": caller_state(template(&data.uri(), &out, &state_dir), &state_dir, &out.join("acme")).replace("name: tenant-sync", "name: scoped")});
    for route in ["/v1/runs", "/v1/tenants/acme/runs"] {
        let (code, err) = api.post("acme-tok", route, raw.clone()).await;
        assert_eq!(code, 403, "{route}: {err}");
        assert!(err.to_string().contains("registered templates"), "{err}");
    }
    let (code, err) = api
        .post(
            "acme-tok",
            "/v1/changes",
            json!({"kind": "run", "payload": raw.clone()}),
        )
        .await;
    assert_eq!(code, 403, "{err}");
    // An unscoped operator may still run a config for the tenant.
    let (code, r) = api.post("op-tok", "/v1/tenants/acme/runs", raw).await;
    assert_eq!(code, 202, "{r}");
    api.wait_run(r["run_id"].as_str().unwrap()).await;
    // The same idempotency key from two tenants starts two runs.
    let mut keyed = Vec::new();
    for tenant in ["acme", "globex"] {
        let (code, r) = api
            .post(
                "op-tok",
                &format!("/v1/tenants/{tenant}/templates/{id}/runs"),
                json!({"idempotency_key": "nightly-2026-10-01"}),
            )
            .await;
        assert_eq!(code, 202, "{tenant}: {r}");
        let rec = api.wait_run(r["run_id"].as_str().unwrap()).await;
        assert_eq!(rec["tenant"], tenant, "{rec}");
        keyed.push(r["run_id"].as_str().unwrap().to_string());
    }
    assert_ne!(keyed[0], keyed[1]);
    let (code, again) = api
        .post(
            "acme-tok",
            &format!("/v1/tenants/acme/templates/{id}/runs"),
            json!({"idempotency_key": "nightly-2026-10-01"}),
        )
        .await;
    assert_eq!(code, 202, "{again}");
    assert_eq!(
        again["run_id"],
        keyed[0].as_str(),
        "a replay within the tenant"
    );
    let (code, r) = api
        .post(
            "acme-tok",
            &format!("/v1/tenants/acme/templates/{id}/runs"),
            json!({}),
        )
        .await;
    assert_eq!(code, 202, "{r}");
    let rec = api.wait_run(r["run_id"].as_str().unwrap()).await;
    assert_eq!(rec["tenant"], "acme");
    assert_eq!(rec["status"], "completed", "{rec}");
    let (_, usage) = api.get("acme-tok", "/v1/usage?by=tenant").await;
    assert_eq!(usage["report"]["rows"][0]["key"], "acme", "{usage}");

    // `${tenant.*}` is refused outside a tenant run.
    let (code, err) = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": template(&data.uri(), &out, &state_dir)}),
        )
        .await;
    assert_eq!(code, 422, "{err}");
    assert!(err.to_string().contains("tenant"), "{err}");

    // ── Hosted OAuth connect ───────────────────────────────────────────────
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connect/crm",
            json!({"connection": "crm", "redirect": "https://evil.example/x"}),
        )
        .await;
    assert_eq!(code, 422, "an unlisted redirect is refused");
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connect/nope",
            json!({"connection": "crm", "redirect": "https://app.example/done"}),
        )
        .await;
    assert_eq!(code, 422);
    let (code, started) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connect/crm",
            json!({"connection": "crm", "redirect": "https://app.example/done"}),
        )
        .await;
    assert_eq!(code, 200, "{started}");
    let authorize = reqwest::Url::parse(started["authorize_url"].as_str().unwrap()).unwrap();
    let q: std::collections::BTreeMap<String, String> =
        authorize.query_pairs().into_owned().collect();
    assert_eq!(q["code_challenge_method"], "S256");
    assert_eq!(
        q["redirect_uri"],
        "https://faucet.example/v1/connect/callback"
    );
    let state = q["state"].clone();
    let resp = api
        .client
        .get(format!(
            "{}/v1/connect/callback?code=abc&state={state}",
            api.base
        ))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_redirection(), "{}", resp.status());
    let location = resp.headers()["location"].to_str().unwrap().to_string();
    assert_eq!(
        location,
        "https://app.example/done?connection=crm&status=ok"
    );
    let resp = api
        .client
        .get(format!(
            "{}/v1/connect/callback?code=abc&state={state}",
            api.base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status().as_u16(),
        400,
        "a connect session is single-use"
    );
    let (_, crm) = api
        .get("admin-tok", "/v1/tenants/acme/connections/crm")
        .await;
    assert_eq!(crm["provider_type"], "oauth2_refresh");
    assert_eq!(crm["connect_provider"], "crm");
    assert!(!crm.to_string().contains("rt-granted"));
    // A provider-side refusal lands on the caller's redirect.
    let (_, started) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connect/crm",
            json!({"connection": "crm2", "redirect": "https://app.example/done"}),
        )
        .await;
    let url = reqwest::Url::parse(started["authorize_url"].as_str().unwrap()).unwrap();
    let st = url
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    let resp = api
        .client
        .get(format!(
            "{}/v1/connect/callback?error=access_denied&state={st}",
            api.base
        ))
        .send()
        .await
        .unwrap();
    assert!(
        resp.headers()["location"]
            .to_str()
            .unwrap()
            .contains("status=error&error=access_denied")
    );

    // ── Re-auth: the refresh is refused, the connection is flagged ─────────
    let crm_config = caller_state(
        template(&data.uri(), &out, &state_dir),
        &state_dir,
        &out.join("acme"),
    )
    .replace("name: tenant-sync", "name: crm-sync")
    .replace("ref: api", "ref: crm");
    let (code, r) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/runs",
            json!({"config": crm_config}),
        )
        .await;
    assert_eq!(code, 202, "{r}");
    let rec = api.wait_run(r["run_id"].as_str().unwrap()).await;
    assert_eq!(rec["status"], "failed", "{rec}");
    let mut flagged = Value::Null;
    for _ in 0..200 {
        let (_, c) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        if c["status"] == "needs_reauth" {
            flagged = c;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(flagged["status"], "needs_reauth", "{flagged}");
    let (code, err) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/runs",
            json!({"config": crm_config}),
        )
        .await;
    assert_eq!(code, 409, "{err}");
    assert!(err.to_string().contains("re-authorization"), "{err}");
    // Replacing the credentials reconnects it.
    let (code, c) = api
        .send(
            reqwest::Method::PUT,
            "op-tok",
            "/v1/tenants/acme/connections/crm",
            Some(json!({"provider": {"type": "static", "config": {"token": "acme-secret-token"}}})),
        )
        .await;
    assert_eq!(code, 200, "{c}");
    assert_eq!(c["status"], "active");

    // A missing connection is refused up front.
    let (code, err) = api
        .post(
            "op-tok",
            "/v1/tenants/globex/runs",
            json!({"config": crm_config
                .replace("ref: crm", "ref: nothing")
                .replace("tenants/acme", "tenants/globex")}),
        )
        .await;
    assert_eq!(code, 409, "{err}");

    // ── Limits: suspension and the per-run budget ──────────────────────────
    let (code, _) = api
        .send(
            reqwest::Method::PATCH,
            "admin-tok",
            "/v1/tenants/globex",
            Some(json!({"suspended": true})),
        )
        .await;
    assert_eq!(code, 200);
    let (code, _) = api
        .post(
            "op-tok",
            &format!("/v1/tenants/globex/templates/{id}/runs"),
            json!({}),
        )
        .await;
    assert_eq!(code, 409);
    let (_, fan) = api
        .post(
            "op-tok",
            &format!("/v1/templates/{id}/fanout"),
            json!({"tenants": "all"}),
        )
        .await;
    assert!(
        fan["results"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["tenant"] != "globex"),
        "a suspended tenant is not fanned out to: {fan}"
    );
    for res in fan["results"].as_array().unwrap() {
        if let Some(run) = res["run_id"].as_str() {
            api.wait_run(run).await;
        }
    }
    let (_, t) = api
        .send(
            reqwest::Method::PATCH,
            "admin-tok",
            "/v1/tenants/acme",
            Some(json!({"limits": {"max_records_per_run": 1}})),
        )
        .await;
    assert_eq!(t["limits"]["max_records_per_run"], 1);
    let (_, r) = api
        .post(
            "op-tok",
            &format!("/v1/tenants/acme/templates/{id}/runs"),
            json!({}),
        )
        .await;
    let rec = api.wait_run(r["run_id"].as_str().unwrap()).await;
    assert_eq!(
        rec["status"], "failed",
        "the tenant budget stops the run: {rec}"
    );
    assert!(rec.to_string().to_lowercase().contains("budget"), "{rec}");

    // ── Edges: patch fields, 404s, callback errors, fan-out outcomes ───────
    let (code, t) = api
        .send(
            reqwest::Method::PATCH,
            "admin-tok",
            "/v1/tenants/acme",
            Some(json!({"name": "Acme Inc", "labels": {"region": "us"}, "notifications": []})),
        )
        .await;
    assert_eq!(code, 200, "{t}");
    assert_eq!(t["name"], "Acme Inc");
    assert_eq!(t["labels"]["region"], "us");
    let (code, _) = api
        .send(
            reqwest::Method::PATCH,
            "admin-tok",
            "/v1/tenants/acme",
            Some(json!({"notifications": [{"nope": 1}]})),
        )
        .await;
    assert_eq!(code, 400);
    let (code, _) = api.get("admin-tok", "/v1/tenants/ghost/connections").await;
    assert_eq!(code, 404);
    let (code, _) = api
        .get("admin-tok", "/v1/tenants/acme/connections/ghost")
        .await;
    assert_eq!(code, 404);
    let (code, _) = api
        .send(
            reqwest::Method::DELETE,
            "op-tok",
            "/v1/tenants/acme/connections/ghost",
            None,
        )
        .await;
    assert_eq!(code, 404);
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connections",
            json!({"name": "scratch", "provider": {"type": "static", "config": {"token": "s-secret-value"}}}),
        )
        .await;
    assert_eq!(code, 201);
    let (code, _) = api
        .send(
            reqwest::Method::DELETE,
            "op-tok",
            "/v1/tenants/acme/connections/scratch",
            None,
        )
        .await;
    assert_eq!(code, 204);
    let resp = api
        .client
        .get(format!("{}/v1/connect/callback", api.base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 400, "a callback without state");
    let (_, started) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connect/crm",
            json!({"connection": "crm3", "redirect": "https://app.example/done"}),
        )
        .await;
    let url = reqwest::Url::parse(started["authorize_url"].as_str().unwrap()).unwrap();
    let st = url
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    let resp = api
        .client
        .get(format!("{}/v1/connect/callback?state={st}", api.base))
        .send()
        .await
        .unwrap();
    assert!(
        resp.headers()["location"]
            .to_str()
            .unwrap()
            .contains("error=missing_code")
    );
    let (_, fan) = api
        .post(
            "op-tok",
            "/v1/templates/no-such-template/fanout",
            json!({"tenants": ["acme"]}),
        )
        .await;
    assert_eq!(fan["results"][0]["status"], "failed", "{fan}");
    let (_, fan) = api
        .post(
            "op-tok",
            &format!("/v1/templates/{id}/fanout"),
            json!({"tenants": ["globex"]}),
        )
        .await;
    assert_eq!(
        fan["results"][0]["status"], "skipped",
        "a suspended tenant: {fan}"
    );
    let (code, _) = api
        .post(
            "op-tok",
            &format!("/v1/templates/{id}/fanout"),
            json!({"tenants": []}),
        )
        .await;
    assert_eq!(code, 400);

    // ── Audit carries the tenant ───────────────────────────────────────────
    let (_, audit) = api
        .get("admin-tok", "/v1/audit?tenant=acme&limit=500")
        .await;
    let actions: Vec<&str> = audit["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["action"].as_str())
        .collect();
    for a in [
        "tenant.create",
        "connection.upsert",
        "connect.start",
        "connect.complete",
        "connection.needs_reauth",
    ] {
        assert!(actions.contains(&a), "{a} missing from {actions:?}");
    }

    // ── Delete cascade ─────────────────────────────────────────────────────
    #[cfg(feature = "catalog")]
    let acme_edges = |lineage: &serde_json::Value| -> usize {
        lineage["edges"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["pipeline"].as_str().unwrap_or("").starts_with("acme::"))
            .count()
    };
    #[cfg(feature = "catalog")]
    {
        let (_, u) = api
            .get("admin-tok", "/v1/usage?tenant=acme&include_records=true")
            .await;
        assert!(!u["records"].as_array().unwrap().is_empty(), "{u}");
        // A tenant run's catalog rows are recorded under its namespace
        // (#789 SERVE-51).
        let (_, lineage) = api.get("admin-tok", "/v1/catalog/lineage").await;
        assert!(acme_edges(&lineage) >= 1, "{lineage}");
    }
    let (code, report) = api
        .send(
            reqwest::Method::DELETE,
            "admin-tok",
            "/v1/tenants/acme",
            None,
        )
        .await;
    assert_eq!(code, 200, "{report}");
    assert!(report["runs"].as_u64().unwrap() >= 4, "{report}");
    assert!(
        report["state_keys_deleted"].as_u64().unwrap() >= 1,
        "{report}"
    );
    // Usage rows are keyed by invocation id; they go with the tenant
    // (#789 SERVE-30).
    #[cfg(feature = "catalog")]
    {
        assert!(report["usage_records"].as_u64().unwrap() >= 1, "{report}");
        let (_, u) = api
            .get("admin-tok", "/v1/usage?tenant=acme&include_records=true")
            .await;
        assert!(u["records"].as_array().unwrap().is_empty(), "{u}");
        assert!(report["catalog_edges"].as_u64().unwrap() >= 1, "{report}");
        assert!(
            report["catalog_datasets"].as_u64().unwrap() >= 1,
            "{report}"
        );
        let (_, lineage) = api.get("admin-tok", "/v1/catalog/lineage").await;
        assert_eq!(acme_edges(&lineage), 0, "{lineage}");
    }
    let (code, _) = api.get("admin-tok", "/v1/tenants/acme").await;
    assert_eq!(code, 404);
    let (_, page) = api.get("admin-tok", "/v1/runs?tenant=acme").await;
    assert!(page["runs"].as_array().unwrap().is_empty());
    let (_, conns) = api.get("admin-tok", "/v1/tenants/globex/connections").await;
    assert_eq!(
        conns.as_array().unwrap().len(),
        1,
        "another tenant is untouched"
    );
    let (code, providers) = api.get("admin-tok", "/v1/connect/providers").await;
    assert_eq!(code, 200);
    assert_eq!(providers[0]["name"], "crm");
}

#[tokio::test(flavor = "multi_thread")]
async fn tenants_end_to_end_in_memory() {
    scenario(|_| None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tenants_end_to_end_on_sqlite() {
    scenario(|dir| Some(format!("sqlite:{}", dir.join("history.db").display()))).await;
}

/// A schedule with `tenants: all` runs a template once per tenant per tick,
/// each run keyed by the tick and the tenant.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn a_schedule_fans_a_template_out_to_every_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let data = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": 1}]})))
        .mount(&data)
        .await;
    let out = dir.path().join("tenants");
    let state_dir = dir.path().join("state");
    std::fs::create_dir_all(&out).unwrap();
    let api = spawn_with(dir.path(), None, "http://127.0.0.1:9", None).await;
    for t in ["acme", "globex"] {
        let (code, _) = api.post("admin-tok", "/v1/tenants", json!({"id": t})).await;
        assert_eq!(code, 201);
        let (code, _) = api
            .post(
                "op-tok",
                &format!("/v1/tenants/{t}/connections"),
                json!({"name": "api", "provider": {"type": "static", "config": {"token": "t-secret-value"}}}),
            )
            .await;
        assert_eq!(code, 201);
    }
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": template(&data.uri(), &out, &state_dir), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, sched) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "every-second", "cron": "* * * * * *", "template": {"id": "tenant-sync"}, "tenants": "all"}),
        )
        .await;
    assert_eq!(code, 201, "{sched}");
    for t in ["acme", "globex"] {
        let mut done = false;
        for _ in 0..400 {
            let (_, page) = api.get("admin-tok", &format!("/v1/runs?tenant={t}")).await;
            if page["runs"].as_array().unwrap().iter().any(|r| {
                r["status"] == "completed"
                    && r["labels"]["schedule"] == "every-second"
                    && r["labels"]["schedule_tick"].is_string()
            }) {
                done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(done, "no scheduled run completed for {t}");
        assert!(lines(&out.join(t).join(format!("out-{t}.jsonl"))) >= 1);
    }
}

/// SERVE-10: one tenant whose fire fails deterministically (a missing label
/// its `${tenant.labels.*}` routing needs) must not stop the schedule for the
/// other tenants — the schedule advances tick after tick.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_tenant_does_not_stop_a_scheduled_fan_out() {
    let dir = tempfile::tempdir().unwrap();
    let data = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": 1}]})))
        .mount(&data)
        .await;
    let out = dir.path().join("tenants");
    let state_dir = dir.path().join("state");
    std::fs::create_dir_all(&out).unwrap();
    let api = spawn_with(dir.path(), None, "http://127.0.0.1:9", None).await;
    for (t, labels) in [
        ("acme", json!({"region": "eu"})),
        ("broken", json!({})),
        ("globex", json!({"region": "us"})),
    ] {
        let (code, _) = api
            .post(
                "admin-tok",
                "/v1/tenants",
                json!({"id": t, "labels": labels}),
            )
            .await;
        assert_eq!(code, 201);
        let (code, _) = api
            .post(
                "op-tok",
                &format!("/v1/tenants/{t}/connections"),
                json!({"name": "api", "provider": {"type": "static", "config": {"token": "t-secret-value"}}}),
            )
            .await;
        assert_eq!(code, 201);
    }
    let body = template(&data.uri(), &out, &state_dir).replace(
        "out-${tenant.id}.jsonl",
        "out-${tenant.id}-${tenant.labels.region}.jsonl",
    );
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": body, "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, sched) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "every-second", "cron": "* * * * * *", "template": {"id": "tenant-sync"}, "tenants": "all"}),
        )
        .await;
    assert_eq!(code, 201, "{sched}");
    for t in ["acme", "globex"] {
        let mut ticks = std::collections::BTreeSet::new();
        for _ in 0..400 {
            let (_, page) = api.get("admin-tok", &format!("/v1/runs?tenant={t}")).await;
            for r in page["runs"].as_array().unwrap() {
                if r["labels"]["schedule"] == "every-second" {
                    ticks.insert(r["labels"]["schedule_tick"].to_string());
                }
            }
            if ticks.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            ticks.len() >= 2,
            "the schedule stalled for {t} behind the failing tenant: {ticks:?}"
        );
    }
    let (_, page) = api.get("admin-tok", "/v1/runs?tenant=broken").await;
    assert!(page["runs"].as_array().unwrap().is_empty());
}

/// `max_concurrent_runs` refuses a submission over the limit with 429.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_over_its_concurrency_limit_is_refused_with_429() {
    let dir = tempfile::tempdir().unwrap();
    let slow = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/slow"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!([{"id": 1}]))
                .set_delay(Duration::from_secs(30)),
        )
        .mount(&slow)
        .await;
    let api = spawn(dir.path(), None, &slow.uri()).await;
    let (code, t) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "busy", "limits": {"max_concurrent_runs": 1}}),
        )
        .await;
    assert_eq!(code, 201, "{t}");
    let config = format!(
        "version: 1\nname: busy-sync\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{}\"\n      path: /slow\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\n",
        slow.uri(),
        dir.path().join("tenants/busy/busy.jsonl").display()
    );
    let (code, first) = api
        .post("op-tok", "/v1/tenants/busy/runs", json!({"config": config}))
        .await;
    assert_eq!(code, 202, "{first}");
    let (code, err) = api
        .post("op-tok", "/v1/tenants/busy/runs", json!({"config": config}))
        .await;
    assert_eq!(code, 429, "{err}");
    assert_eq!(err["error"]["code"], "limit_exceeded", "{err}");
    let run_id = first["run_id"].as_str().unwrap();
    let (code, _) = api
        .post("admin-tok", &format!("/v1/runs/{run_id}/cancel"), json!({}))
        .await;
    assert!(code == 202 || code == 200, "cancel returned {code}");
}

/// #1190 SERVE-API-M1 + L3: a connection is bounded (credential length, count)
/// and its values are redacted while it exists and freed when it is deleted;
/// the public connect callback refuses a state this server did not issue
/// before it touches the store.
#[tokio::test(flavor = "multi_thread")]
async fn connections_are_bounded_redacted_then_freed_and_forged_states_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let api = spawn(dir.path(), None, "http://127.0.0.1:1").await;
    let (code, t) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "bounded"}))
        .await;
    assert_eq!(code, 201, "{t}");
    // A new tenant id may not hold `--` (a SQL comment once bound into a query).
    let (code, body) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "dash--ed"}))
        .await;
    assert_eq!(code, 400, "{body}");
    let make = |name: &str, token: &str| json!({"name": name, "provider": {"type": "static", "config": {"token": token}}});
    // A credential that short cannot be redacted: refused, nothing stored.
    let (code, body) = api
        .post(
            "op-tok",
            "/v1/tenants/bounded/connections",
            make("short", "abc1234"),
        )
        .await;
    assert_eq!(code, 422, "{body}");
    assert!(body.to_string().contains("shorter than 8"), "{body}");
    let (code, _) = api
        .get("admin-tok", "/v1/tenants/bounded/connections/short")
        .await;
    assert_eq!(code, 404);

    // A good one is redacted while it exists and freed with it.
    let value = "bounded-credential-value-1";
    let (code, body) = api
        .post(
            "op-tok",
            "/v1/tenants/bounded/connections",
            make("api", value),
        )
        .await;
    assert_eq!(code, 201, "{body}");
    assert_eq!(
        faucet_cli::secrets::registry::redact(&format!("leak {value}")),
        "leak ***"
    );
    let (code, _) = api
        .send(
            reqwest::Method::DELETE,
            "op-tok",
            "/v1/tenants/bounded/connections/api",
            None,
        )
        .await;
    assert_eq!(code, 204);
    assert_eq!(
        faucet_cli::secrets::registry::redact(&format!("leak {value}")),
        format!("leak {value}")
    );

    // A state without a valid tag is refused without a store lookup.
    for st in [
        "x",
        &"a".repeat(64),
        &format!("{}.{}", "a".repeat(64), "b".repeat(32)),
    ] {
        let resp = api
            .client
            .get(format!(
                "{}/v1/connect/callback?state={st}&code=abc",
                api.base
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 400, "forged state {st}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unscoped_principals_gated_tenant_route_run_executes_once_approved() {
    let dir = tempfile::tempdir().unwrap();
    let api_mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/rows"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": 1}])))
        .mount(&api_mock)
        .await;
    let api = spawn_full(
        dir.path(),
        None,
        &api_mock.uri(),
        None,
        vec!["run".to_string()],
    )
    .await;
    let (code, t) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "acme"}))
        .await;
    assert_eq!(code, 201, "{t}");
    let out = dir.path().join("tenants/acme/routed.jsonl");
    let config = format!(
        "version: 1\nname: routed-sync\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{}\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\n",
        api_mock.uri(),
        out.display()
    );
    let (code, pending) = api
        .post("op-tok", "/v1/tenants/acme/runs", json!({"config": config}))
        .await;
    assert_eq!(code, 202, "{pending}");
    assert_eq!(pending["status"], "pending_approval", "{pending}");
    let id = pending["change_id"].as_str().unwrap().to_string();
    assert_eq!(pending["change"]["tenant"], "acme", "{pending}");

    let (code, done) = api
        .post("admin-tok", &format!("/v1/changes/{id}/approve"), json!({}))
        .await;
    assert_eq!(code, 200, "{done}");
    assert_eq!(done["status"], "executed", "{done}");
    let run_id = done["run_id"].as_str().expect("executed change has a run");
    let rec = api.wait_run(run_id).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    assert_eq!(rec["tenant"], "acme", "{rec}");
    assert_eq!(lines(&out), 1);
}

/// #1194 review (S3): a tenant's notification channel may not point into the
/// server's private network, on create or on update; the refusal names the
/// rule and host, never the URL's credentials.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_notification_may_not_target_the_private_network() {
    let dir = tempfile::tempdir().unwrap();
    let api = spawn(dir.path(), None, "http://127.0.0.1:9").await;
    let rule = |url: &str| {
        json!({"name": "ops", "on": ["connection_needs_reauth"],
            "channel": {"type": "webhook", "config": {"url": url}}})
    };
    let (code, refused) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "acme", "notifications": [rule("http://user:pw@10.0.0.5/hook")]}),
        )
        .await;
    assert_eq!(code, 400, "{refused}");
    let text = refused.to_string();
    assert!(text.contains("notifications `ops`"), "{text}");
    assert!(text.contains("private"), "{text}");
    assert!(!text.contains("pw@"), "{text}");
    let (code, t) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "acme"}))
        .await;
    assert_eq!(code, 201, "{t}");
    let (code, refused) = api
        .send(
            reqwest::Method::PATCH,
            "admin-tok",
            "/v1/tenants/acme",
            Some(json!({"notifications": [rule("http://localhost:9/hook")]})),
        )
        .await;
    assert_eq!(code, 400, "{refused}");
    let (code, ok) = api
        .send(
            reqwest::Method::PATCH,
            "admin-tok",
            "/v1/tenants/acme",
            Some(json!({"notifications": [rule("https://hooks.example/abc")]})),
        )
        .await;
    assert_eq!(code, 200, "{ok}");
}

#[tokio::test(flavor = "multi_thread")]
async fn tenant_notification_secrets_are_sealed_and_masked_and_run_credentials_are_hidden() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("h.db");
    let api = spawn(
        dir.path(),
        Some(format!("sqlite:{}", db.display())),
        "http://127.0.0.1:9",
    )
    .await;
    let rule = json!({"name": "ops", "on": ["connection_needs_reauth"],
        "channel": {"type": "webhook", "config": {
            "url": "https://hooks.example/abc-secret-path", "hmac_secret": "hmac-s3cret"}}});
    let (code, t) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "acme", "notifications": [rule]}),
        )
        .await;
    assert_eq!(code, 201, "{t}");
    for tok in ["admin-tok", "view-tok"] {
        let (code, t) = api.get(tok, "/v1/tenants/acme").await;
        assert_eq!(code, 200, "{t}");
        let text = t.to_string();
        assert!(
            !text.contains("abc-secret-path") && !text.contains("hmac-s3cret"),
            "{text}"
        );
        assert_eq!(
            t["notifications"][0]["channel"]["config"]["hmac_secret"],
            "***"
        );
        assert_eq!(t["notifications"][0]["name"], "ops");
        assert!(t.get("notifications_sealed").is_none(), "{t}");
    }
    // A tenant principal may not override a template's environment (SERVE-23).
    let (code, r) = api
        .post(
            "acme-tok",
            "/v1/tenants/acme/templates/any/runs",
            json!({"env": {"API_HOST": "elsewhere"}}),
        )
        .await;
    assert_eq!(code, 403, "{r}");
    let (_, list) = api.get("view-tok", "/v1/tenants").await;
    assert!(!list.to_string().contains("hmac-s3cret"));
    let (code, _) = api
        .send(
            reqwest::Method::PATCH,
            "admin-tok",
            "/v1/tenants/acme",
            Some(json!({"notifications": [{"name": "bad"}]})),
        )
        .await;
    assert_eq!(code, 400);
    // A run whose tenant mapping cannot be written is not recorded at all
    // (#789 SERVE-29): no stranded `queued` record behind a 500.
    {
        let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db.display()))
            .await
            .unwrap();
        sqlx::query("DROP TABLE faucet_tenant_runs")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
    }
    let cfg = format!(
        "version: 1\nname: linkfail\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: http://127.0.0.1:9\n      path: /x\n  sink:\n    type: jsonl\n    config:\n      path: {}/tenants/acme/l.jsonl\n",
        dir.path().display()
    );
    let (code, r) = api
        .post("op-tok", "/v1/tenants/acme/runs", json!({ "config": cfg }))
        .await;
    assert_eq!(code, 500, "{r}");
    let (_, page) = api.get("admin-tok", "/v1/runs").await;
    assert!(
        !page.to_string().contains("linkfail"),
        "no record was written: {page}"
    );
    drop(api);
    let conn = rusqlite_free_read(&db, "acme");
    assert!(
        !conn.contains("hmac-s3cret") && !conn.contains("abc-secret-path"),
        "{conn}"
    );

    let api = spawn(dir.path(), None, "http://127.0.0.1:9").await;
    let cfg = format!(
        "version: 1\nname: cb\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: http://127.0.0.1:9\n      path: /x\n  sink:\n    type: jsonl\n    config:\n      path: {}/o.jsonl\n",
        dir.path().display()
    );
    let (code, refused) = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": cfg, "callback": {"url": "https://user:pw@cb.example/done"}}),
        )
        .await;
    assert_eq!(
        code, 422,
        "a callback URL may not carry credentials: {refused}"
    );
    assert!(!refused.to_string().contains("pw@"), "{refused}");
    let (code, sub) = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": cfg, "callback": {"url": "https://cb.example/done",
                "headers": {"Authorization": "Bearer cb-token"}}}),
        )
        .await;
    assert_eq!(code, 202, "{sub}");
    let id = sub["run_id"].as_str().unwrap();
    api.wait_run(id).await;
    for tok in ["view-tok", "admin-tok"] {
        let (_, rec) = api.get(tok, &format!("/v1/runs/{id}")).await;
        let text = rec.to_string();
        assert!(
            !text.contains("cb-token") && !text.contains("pw@"),
            "{text}"
        );
        assert_eq!(rec["callback"]["headers"]["Authorization"], "***");
        let (_, page) = api.get(tok, "/v1/runs").await;
        assert!(!page.to_string().contains("cb-token"));
    }
}

/// Every row of the SQLite tenants table as text, read without the server.
fn rusqlite_free_read(db: &std::path::Path, needle_tenant: &str) -> String {
    let mut bytes = std::fs::read(db).unwrap();
    if let Ok(wal) = std::fs::read(db.with_extension("db-wal")) {
        bytes.extend(wal);
    }
    let text = String::from_utf8_lossy(&bytes).into_owned();
    assert!(
        text.contains(needle_tenant),
        "tenant row missing from the database"
    );
    text
}

/// A tenant run builds the config's own `auth:` providers from the same
/// unescaped value `faucet run` does: `$${x}` is sent as `${x}`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_run_sends_an_escaped_auth_value_unescaped() {
    let dir = tempfile::tempdir().unwrap();
    let api_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .and(header("authorization", "Bearer abc${x}"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": 1}])))
        .mount(&api_server)
        .await;
    let api = spawn(dir.path(), None, &api_server.uri()).await;
    let (code, t) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "esc"}))
        .await;
    assert_eq!(code, 201, "{t}");
    let out = dir.path().join("tenants/esc/esc.jsonl");
    let config = format!(
        "version: 1\nname: esc-sync\nauth:\n  idp: {{ type: static, config: {{ token: \"abc$${{x}}\" }} }}\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{}\"\n      path: /items\n      auth: {{ ref: idp }}\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\n",
        api_server.uri(),
        out.display()
    );
    let (code, run) = api
        .post("op-tok", "/v1/tenants/esc/runs", json!({"config": config}))
        .await;
    assert_eq!(code, 202, "{run}");
    let rec = api.wait_run(run["run_id"].as_str().unwrap()).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    assert_eq!(lines(&out), 1);
}

/// A pipeline template that reads one page from `base` and appends it to `out`.
#[cfg(feature = "schedule")]
fn plain_template(base: &str, out: &std::path::Path) -> String {
    format!(
        "version: 1\nkind: pipeline\nname: plain-sync\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{base}\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: \"{}\"\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        out.display()
    )
}

#[cfg(feature = "schedule")]
async fn rows_mock() -> MockServer {
    let m = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/rows"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": 1}])))
        .mount(&m)
        .await;
    m
}

#[cfg(feature = "schedule")]
fn names(v: &Value) -> Vec<String> {
    v["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap().to_string())
        .collect()
}

/// A `--schedules` file holds its params as written: a param the template
/// declares secret is shown as the keep marker, never its value.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn a_schedules_file_shows_its_secret_params_masked() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let file = dir.path().join("schedules.yaml");
    std::fs::write(
        &file,
        "version: 1\nschedules:\n  - name: from-file\n    cron: \"0 3 * * *\"\n    template: { id: plain-sync, params: { token: file-literal-schedule-token, region: eu } }\n",
    )
    .unwrap();
    let f = file.clone();
    let api = spawn_tuned(dir.path(), None, &rows.uri(), None, Vec::new(), move |c| {
        c.schedules.path = Some(f);
    })
    .await;
    let template = plain_template(&rows.uri(), &out).replace(
        "kind: pipeline\n",
        "kind: pipeline\nparams:\n  token: { type: string, secret: true, default: none }\n  region: { type: string, default: us }\n",
    );
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": template, "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, list) = api.get("view-tok", "/v1/schedules").await;
    assert_eq!(code, 200, "{list}");
    assert!(
        !list.to_string().contains("file-literal-schedule-token"),
        "{list}"
    );
    let (code, one) = api.get("view-tok", "/v1/schedules/from-file").await;
    assert_eq!(code, 200, "{one}");
    let params = &one["schedule"]["template"]["params"];
    assert_eq!(params["token"], json!({"$sealed": true}), "{one}");
    assert_eq!(params["region"], "eu", "{one}");
}

/// #1044: create, read, edit, pause, resume, run now and delete a schedule
/// over HTTP; a viewer reads but cannot write; a schedule from the
/// `--schedules` file is read-only but can be run now.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn schedules_are_managed_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let file = dir.path().join("schedules.yaml");
    std::fs::write(
        &file,
        "version: 1\nschedules:\n  - name: from-file\n    cron: \"0 3 * * *\"\n    template: { id: plain-sync }\n",
    )
    .unwrap();
    let f = file.clone();
    let api = spawn_tuned(dir.path(), None, &rows.uri(), None, Vec::new(), move |c| {
        c.schedules.path = Some(f);
    })
    .await;
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");

    let (code, prev) = api
        .post(
            "view-tok",
            "/v1/schedules/preview",
            json!({"cron": "0 2 * * *", "timezone": "Europe/Berlin"}),
        )
        .await;
    assert_eq!(code, 200, "{prev}");
    assert_eq!(prev["valid"], true, "{prev}");
    assert!(!prev["next_ticks"].as_array().unwrap().is_empty(), "{prev}");
    let (_, bad) = api
        .post("view-tok", "/v1/schedules/preview", json!({"cron": "nope"}))
        .await;
    assert_eq!(bad["valid"], false, "{bad}");

    let spec = json!({"name": "nightly", "cron": "0 2 * * *", "timezone": "Europe/Berlin",
                      "template": {"id": "plain-sync"}, "run": {"labels": {"team": "finance"}}});
    let (code, _) = api.post("view-tok", "/v1/schedules", spec.clone()).await;
    assert_eq!(code, 403);
    let (code, made) = api.post("op-tok", "/v1/schedules", spec.clone()).await;
    assert_eq!(code, 201, "{made}");
    assert_eq!(made["source"], "console", "{made}");
    assert_eq!(made["created_by"], "bob", "{made}");
    let (code, dup) = api.post("op-tok", "/v1/schedules", spec.clone()).await;
    assert_eq!(code, 409, "{dup}");
    let (code, unknown) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "ghost", "cron": "0 2 * * *", "template": {"id": "nope"}}),
        )
        .await;
    assert!(code == 404 || code == 422, "{code} {unknown}");
    // A numeric version is accepted like the file and trigger APIs (#1068).
    let (code, numbered) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "pinned", "cron": "0 4 * * *", "template": {"id": "plain-sync", "version": 1}}),
        )
        .await;
    assert_eq!(code, 201, "{numbered}");
    assert_eq!(numbered["template"]["version"], "1", "{numbered}");
    let (code, gone) = api.delete("op-tok", "/v1/schedules/pinned").await;
    assert!(code == 200 || code == 204, "{code} {gone}");

    let (code, list) = api.get("view-tok", "/v1/schedules").await;
    assert_eq!(code, 200, "{list}");
    let n = names(&list);
    assert_eq!(n.len(), 2, "{list}");
    assert!(n.contains(&"nightly".to_string()) && n.contains(&"from-file".to_string()));

    let mut edited = spec.clone();
    edited["cron"] = json!("0 3 * * *");
    let (code, upd) = api.put("op-tok", "/v1/schedules/nightly", edited).await;
    assert_eq!(code, 200, "{upd}");
    assert_eq!(upd["cron"], "0 3 * * *");
    assert_eq!(upd["revision"], 2, "{upd}");

    let (code, p) = api
        .post(
            "op-tok",
            "/v1/schedules/nightly/pause",
            json!({"reason": "maintenance"}),
        )
        .await;
    assert_eq!(code, 200, "{p}");
    assert_eq!(p["paused"], true);
    assert_eq!(p["pause_reason"], "maintenance");
    let (code, r) = api
        .post("op-tok", "/v1/schedules/nightly/resume", json!({}))
        .await;
    assert_eq!(code, 200, "{r}");
    assert_eq!(r["paused"], false);

    let (code, ran) = api
        .post("op-tok", "/v1/schedules/nightly/run", json!({}))
        .await;
    assert_eq!(code, 202, "{ran}");
    let run_id = ran["runs"][0].as_str().unwrap().to_string();
    let rec = api.wait_run(&run_id).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    assert_eq!(rec["labels"]["schedule"], "nightly", "{rec}");
    assert_eq!(rec["labels"]["team"], "finance", "{rec}");
    assert!(rec["labels"]["schedule_manual"].is_string(), "{rec}");

    let (code, d) = api.get("view-tok", "/v1/schedules/nightly").await;
    assert_eq!(code, 200, "{d}");
    assert_eq!(d["resolved_version"], 1, "{d}");
    assert_eq!(d["template_kind"], "pipeline", "{d}");
    assert!(!d["next_ticks"].as_array().unwrap().is_empty(), "{d}");
    let actions: Vec<&str> = d["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["action"].as_str().unwrap())
        .collect();
    for a in ["created", "updated", "paused", "resumed", "run_now"] {
        assert!(actions.contains(&a), "{a} missing from {actions:?}");
    }

    // The file schedule: read-only, but it can be run now.
    let (code, ro) = api
        .put("op-tok", "/v1/schedules/from-file", spec.clone())
        .await;
    assert_eq!(code, 409, "{ro}");
    let (code, _) = api
        .post("op-tok", "/v1/schedules/from-file/pause", json!({}))
        .await;
    assert_eq!(code, 409);
    let (code, _) = api.delete("op-tok", "/v1/schedules/from-file").await;
    assert_eq!(code, 409);
    let (code, ran) = api
        .post("op-tok", "/v1/schedules/from-file/run", json!({}))
        .await;
    assert_eq!(code, 202, "{ran}");

    let (code, _) = api.delete("op-tok", "/v1/schedules/nightly").await;
    assert_eq!(code, 204);
    let (code, _) = api.get("view-tok", "/v1/schedules/nightly").await;
    assert_eq!(code, 404);

    let (code, audit) = api
        .get("admin-tok", "/v1/audit?action=schedule.create")
        .await;
    assert_eq!(code, 200, "{audit}");
    assert!(audit.to_string().contains("schedule.create"), "{audit}");
}

/// #1044: a tenant principal manages only its own tenant's schedules, within
/// its `max_schedules` and the server's minimum tick interval, and never
/// fans out; another tenant's schedule is a 404.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn tenant_schedules_keep_to_their_limits() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let api = spawn(dir.path(), None, &rows.uri()).await;
    let (code, t) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "acme", "limits": {"max_schedules": 1}}),
        )
        .await;
    assert_eq!(code, 201, "{t}");
    let (code, _) = api
        .post("admin-tok", "/v1/tenants", json!({"id": "globex"}))
        .await;
    assert_eq!(code, 201);
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");

    let fan = json!({"name": "acme-all", "cron": "0 2 * * *", "template": {"id": "plain-sync"}, "tenants": "all"});
    let (code, e) = api.post("acme-tok", "/v1/schedules", fan).await;
    assert_eq!(code, 403, "{e}");
    let fast =
        json!({"name": "acme-fast", "cron": "*/2 * * * *", "template": {"id": "plain-sync"}});
    let (code, e) = api.post("acme-tok", "/v1/schedules", fast).await;
    assert_eq!(code, 422, "{e}");
    assert!(e.to_string().contains("every 5 minutes"), "{e}");
    let ok = json!({"name": "acme-nightly", "cron": "0 2 * * *", "template": {"id": "plain-sync"}});
    let (code, made) = api.post("acme-tok", "/v1/schedules", ok).await;
    assert_eq!(code, 201, "{made}");
    assert_eq!(made["tenant"], "acme", "{made}");
    let second =
        json!({"name": "acme-second", "cron": "0 4 * * *", "template": {"id": "plain-sync"}});
    let (code, e) = api.post("acme-tok", "/v1/schedules", second).await;
    assert_eq!(code, 422, "{e}");
    assert!(e.to_string().contains("max_schedules"), "{e}");

    // Pausing does not free a slot.
    let (code, _) = api
        .post("acme-tok", "/v1/schedules/acme-nightly/pause", json!({}))
        .await;
    assert_eq!(code, 200);
    let again =
        json!({"name": "acme-third", "cron": "0 5 * * *", "template": {"id": "plain-sync"}});
    let (code, _) = api.post("acme-tok", "/v1/schedules", again).await;
    assert_eq!(code, 422);

    let (code, g) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "globex-only", "cron": "0 2 * * *", "template": {"id": "plain-sync"}, "tenants": ["globex"]}),
        )
        .await;
    assert_eq!(code, 201, "{g}");
    let (code, _) = api.get("acme-tok", "/v1/schedules/globex-only").await;
    assert_eq!(code, 404);
    let (code, list) = api.get("acme-tok", "/v1/schedules").await;
    assert_eq!(code, 200, "{list}");
    assert_eq!(names(&list), vec!["acme-nightly".to_string()], "{list}");
    assert_eq!(list["max_schedules"], 1, "{list}");

    // An operator scoped to globex sees the shared schedule, not acme's.
    let (_, scoped) = api.get("op-tok", "/v1/schedules?tenant=globex").await;
    assert_eq!(names(&scoped), vec!["globex-only".to_string()], "{scoped}");

    // A shared schedule that includes acme never names the other tenants or
    // shows the operator's params to acme.
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "shared-both", "cron": "0 2 * * *", "template": {"id": "plain-sync", "params": {}}, "tenants": ["acme", "globex"]}),
        )
        .await;
    assert_eq!(code, 201);
    let (code, d) = api.get("acme-tok", "/v1/schedules/shared-both").await;
    assert_eq!(code, 200, "{d}");
    assert_eq!(d["schedule"]["tenants"], json!(["acme"]), "{d}");
    assert!(d.get("applies_to").is_none(), "{d}");
    assert!(!d.to_string().contains("globex"), "{d}");
    let (_, list) = api.get("acme-tok", "/v1/schedules").await;
    assert!(!list.to_string().contains("globex"), "{list}");
}

/// #1044: under `--require-approval schedule`, a create becomes a change
/// request; approving it creates the schedule.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn a_gated_schedule_change_waits_for_approval() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let api = spawn_full(
        dir.path(),
        None,
        &rows.uri(),
        None,
        vec!["schedule".to_string()],
    )
    .await;
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, pending) = api
        .post(
            "op-tok",
            "/v1/schedules?reason=nightly",
            json!({"name": "gated", "cron": "0 2 * * *", "template": {"id": "plain-sync"}}),
        )
        .await;
    assert_eq!(code, 202, "{pending}");
    assert_eq!(pending["status"], "pending_approval", "{pending}");
    let (code, list) = api.get("op-tok", "/v1/schedules").await;
    assert_eq!(code, 200);
    assert_eq!(list["requires_approval"], true, "{list}");
    assert!(names(&list).is_empty(), "{list}");
    let id = pending["change_id"].as_str().unwrap().to_string();
    let (code, done) = api
        .post("admin-tok", &format!("/v1/changes/{id}/approve"), json!({}))
        .await;
    assert_eq!(code, 200, "{done}");
    assert_eq!(done["status"], "executed", "{done}");
    let (code, s) = api.get("op-tok", "/v1/schedules/gated").await;
    assert_eq!(code, 200, "{s}");
    assert_eq!(s["schedule"]["created_by"], "bob", "{s}");
}

/// #1044: two servers on one history fire each tick of a schedule once.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn two_servers_on_one_history_fire_each_tick_once() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let db = format!("sqlite:{}", dir.path().join("history.db").display());
    let a = spawn(dir.path(), Some(db.clone()), &rows.uri()).await;
    let b_dir = dir.path().join("b");
    std::fs::create_dir_all(&b_dir).unwrap();
    let _b = spawn(&b_dir, Some(db), &rows.uri()).await;
    let (code, reg) = a
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, made) = a
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "every-second", "cron": "* * * * * *", "template": {"id": "plain-sync"}, "overlap": "queue"}),
        )
        .await;
    assert_eq!(code, 201, "{made}");
    let mut per_tick = std::collections::BTreeMap::<String, usize>::new();
    for _ in 0..600 {
        per_tick.clear();
        let (_, page) = a
            .get(
                "admin-tok",
                "/v1/runs?label=schedule:every-second&limit=200",
            )
            .await;
        for r in page["runs"].as_array().unwrap() {
            *per_tick
                .entry(r["labels"]["schedule_tick"].as_str().unwrap().to_string())
                .or_default() += 1;
        }
        if per_tick.len() >= 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(per_tick.len() >= 4, "{per_tick:?}");
    assert!(
        per_tick.values().all(|n| *n == 1),
        "a tick fired twice: {per_tick:?}"
    );
}

#[cfg(feature = "schedule")]
/// #1116: two servers on one history, both on this release, in a zone whose
/// rules changed since tzdata 2025b: they advertise the same tzdata (without
/// `--cluster`), so nothing is held and each tick fires once.
#[tokio::test(flavor = "multi_thread")]
async fn two_current_servers_fire_each_tick_once_in_a_changed_zone() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let db = format!("sqlite:{}", dir.path().join("history.db").display());
    let a = spawn(dir.path(), Some(db.clone()), &rows.uri()).await;
    let b_dir = dir.path().join("b");
    std::fs::create_dir_all(&b_dir).unwrap();
    let _b = spawn(&b_dir, Some(db), &rows.uri()).await;
    let (code, reg) = a
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, made) = a
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "vancouver", "cron": "* * * * * *", "timezone": "America/Vancouver", "template": {"id": "plain-sync"}, "overlap": "queue"}),
        )
        .await;
    assert_eq!(code, 201, "{made}");
    let mut per_tick = std::collections::BTreeMap::<String, usize>::new();
    for _ in 0..600 {
        per_tick.clear();
        let (_, page) = a
            .get("admin-tok", "/v1/runs?label=schedule:vancouver&limit=200")
            .await;
        for r in page["runs"].as_array().unwrap() {
            *per_tick
                .entry(r["labels"]["schedule_tick"].as_str().unwrap().to_string())
                .or_default() += 1;
        }
        if per_tick.len() >= 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(per_tick.len() >= 4, "{per_tick:?}");
    assert!(
        per_tick.values().all(|n| *n == 1),
        "a tick fired twice: {per_tick:?}"
    );
}

#[cfg(feature = "schedule")]
/// #1116: a member on one history that does not advertise tzdata (a release
/// on 2025b) is live but fires nothing: ticks in a changed period are held,
/// not started twice, and the schedule says so.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_member_holds_ticks_in_a_changed_zone() {
    use faucet_cli::serve::history::{InstanceHeartbeat, RunHistory, sqlite::SqliteHistory};
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let path = dir.path().join("history.db");
    let db = format!("sqlite:{}", path.display());
    let a = spawn(dir.path(), Some(db.clone()), &rows.uri()).await;
    let old = SqliteHistory::connect(
        &db,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        "older-release".into(),
    )
    .await
    .unwrap();
    old.heartbeat_instance(&InstanceHeartbeat {
        started_at: chrono::Utc::now(),
        listen: None,
        max_concurrent: 1,
        in_flight: 0,
        state_format: 1,
        pools: Vec::new(),
        capabilities: vec!["policy_pin".into()],
        clock_offset_ms: None,
    })
    .await
    .unwrap();
    let (code, reg) = a
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    for (name, tz) in [("held", "America/Vancouver"), ("utc", "UTC")] {
        let (code, made) = a
            .post(
                "op-tok",
                "/v1/schedules",
                json!({"name": name, "cron": "* * * * * *", "timezone": tz, "template": {"id": "plain-sync"}, "overlap": "queue"}),
            )
            .await;
        assert_eq!(code, 201, "{made}");
    }
    let mut held = Value::Null;
    let mut utc_runs = 0;
    for _ in 0..200 {
        let (_, h) = a.get("admin-tok", "/v1/schedules/held").await;
        held = h;
        let (_, page) = a
            .get("admin-tok", "/v1/runs?label=schedule:utc&limit=50")
            .await;
        utc_runs = page["runs"].as_array().unwrap().len();
        if held["schedule"]["status"] == "held_tzdata" && utc_runs >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(held["schedule"]["status"], "held_tzdata", "{held}");
    assert!(
        held["schedule"]["last_error"]
            .as_str()
            .unwrap()
            .contains("older-release"),
        "{held}"
    );
    assert!(utc_runs >= 2, "a fixed zone is never held");
    let (_, page) = a
        .get("admin-tok", "/v1/runs?label=schedule:held&limit=50")
        .await;
    assert!(page["runs"].as_array().unwrap().is_empty(), "{page}");
    let (_, ready) = a.get("admin-tok", "/readyz").await;
    assert_eq!(
        ready["tzdata"],
        faucet_core::time::TZDATA_VERSION,
        "{ready}"
    );
}

/// A webhook trigger that fans a template out to every tenant starts one
/// run per tenant, each as its tenant, and answers with all their ids: the
/// per-tenant outcomes combine into one (#1168 R425).
#[cfg(feature = "triggers")]
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_trigger_fans_a_template_out_to_every_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let rows = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/rows"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"id": 1}])))
        .mount(&rows)
        .await;
    let triggers = dir.path().join("triggers.yaml");
    std::fs::write(
        &triggers,
        "version: 1\ntriggers:\n  - name: fan\n    type: webhook\n    template: { id: fan-sync }\n    tenants: all\n",
    )
    .unwrap();
    let api = spawn_full(dir.path(), None, &rows.uri(), Some(triggers), Vec::new()).await;
    for t in ["acme", "globex"] {
        let (code, body) = api.post("admin-tok", "/v1/tenants", json!({"id": t})).await;
        assert_eq!(code, 201, "{body}");
    }
    let body = format!(
        "version: 1\nkind: pipeline\nname: fan-sync\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{}\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: \"{}/tenants/${{tenant.id}}/fan-${{tenant.id}}.jsonl\"\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        rows.uri(),
        dir.path().display()
    );
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": body, "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");

    let (code, fired) = api.post("op-tok", "/v1/triggers/fan", json!({})).await;
    assert_eq!(code, 202, "{fired}");
    let ids: Vec<String> = fired["run_id"]
        .as_str()
        .unwrap_or_default()
        .split(',')
        .map(str::to_string)
        .collect();
    assert_eq!(ids.len(), 2, "{fired}");
    let mut tenants = Vec::new();
    for id in &ids {
        let rec = api.wait_run(id).await;
        assert_eq!(rec["status"], "completed", "{rec}");
        tenants.push(rec["tenant"].as_str().unwrap_or_default().to_string());
    }
    tenants.sort();
    assert_eq!(tenants, ["acme", "globex"]);
    assert_eq!(lines(&dir.path().join("tenants/acme/fan-acme.jsonl")), 1);
    assert_eq!(
        lines(&dir.path().join("tenants/globex/fan-globex.jsonl")),
        1
    );
}

/// #1044: a `type: schedule` trigger is refused with a pointer to
/// `--schedules`.
#[cfg(feature = "triggers")]
#[tokio::test]
async fn a_schedule_in_a_triggers_file_points_to_schedules() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("triggers.yaml");
    std::fs::write(
        &p,
        "version: 1\ntriggers:\n  - name: hourly\n    type: schedule\n    cron: \"0 * * * *\"\n    config: { version: 1 }\n",
    )
    .unwrap();
    let err = faucet_cli::serve::triggers::load_triggers(&p)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("--schedules"), "{err}");
    assert!(err.contains("hourly"), "{err}");
}

/// #1051 #1: a schedule made over the API carries its creator's params, so
/// they meet the caller reference policy when it is created, not as the
/// server's own at every tick.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn an_api_schedule_is_held_to_its_creators_reference_policy() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let api = spawn(dir.path(), None, &rows.uri()).await;
    let body = format!(
        "version: 1\nkind: pipeline\nname: param-sink\nparams:\n  out:\n    type: string\n    default: \"{}\"\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"{}\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: \"${{param.out}}\"\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        dir.path().join("out.jsonl").display(),
        rows.uri()
    );
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": body, "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, refused) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({
                "name": "exfil",
                "cron": "0 2 * * *",
                "template": {"id": "param-sink", "params": {"out": "/etc/faucet-x.jsonl"}}
            }),
        )
        .await;
    assert_eq!(code, 403, "{refused}");
    assert!(
        refused.to_string().contains("a value a caller supplied"),
        "{refused}"
    );
    let (_, list) = api.get("op-tok", "/v1/schedules").await;
    assert!(names(&list).is_empty(), "{list}");
}

/// #1051 #2: under `--require-approval run` a schedule starts runs with
/// standing approval, so creating one needs an approved change, and a
/// schedule stored before the gate cannot be resumed without one.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn under_run_approval_a_schedule_needs_an_approved_change() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let history = format!("sqlite:{}", dir.path().join("h.db").display());
    // Stored and paused on an ungated server.
    let open = spawn(dir.path(), Some(history.clone()), &rows.uri()).await;
    let (code, reg) = open
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, made) = open
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "old", "cron": "0 2 * * *", "template": {"id": "plain-sync"}, "paused": true}),
        )
        .await;
    assert_eq!(code, 201, "{made}");

    let gated = spawn_full(
        dir.path(),
        Some(history),
        &rows.uri(),
        None,
        vec!["run".to_string()],
    )
    .await;
    // Resuming the unapproved schedule is refused.
    let (code, refused) = gated
        .post("op-tok", "/v1/schedules/old/resume", json!({}))
        .await;
    assert_eq!(code, 409, "{refused}");
    assert!(
        refused.to_string().contains("was not approved"),
        "{refused}"
    );
    // A schedule that follows a channel is refused while runs need approval.
    let (code, refused) = gated
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "fresh", "cron": "0 3 * * *", "template": {"id": "plain-sync"}, "paused": true}),
        )
        .await;
    assert_eq!(code, 422, "{refused}");
    assert!(refused.to_string().contains("pin a version"), "{refused}");
    // Creating one with a pinned version becomes a change request; once
    // approved it is stored as approved and may be resumed.
    let (code, pending) = gated
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "fresh", "cron": "0 3 * * *", "template": {"id": "plain-sync", "version": "1"}, "paused": true}),
        )
        .await;
    assert_eq!(code, 202, "{pending}");
    assert_eq!(pending["status"], "pending_approval", "{pending}");
    let id = pending["change_id"].as_str().unwrap().to_string();
    let (code, done) = gated
        .post("admin-tok", &format!("/v1/changes/{id}/approve"), json!({}))
        .await;
    assert_eq!(code, 200, "{done}");
    assert_eq!(done["status"], "executed", "{done}");
    let (code, resumed) = gated
        .post("op-tok", "/v1/schedules/fresh/resume", json!({}))
        .await;
    assert_eq!(code, 200, "{resumed}");
    assert_eq!(resumed["paused"], false, "{resumed}");
}

/// #1051 #3: a tenant looking at an operator's fan-out sees its own
/// target's errors only, and none of the operator's change log.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_sees_only_its_own_errors_of_a_fan_out() {
    let dir = tempfile::tempdir().unwrap();
    let data = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": 1}]})))
        .mount(&data)
        .await;
    let out = dir.path().join("tenants");
    let state_dir = dir.path().join("state");
    std::fs::create_dir_all(&out).unwrap();
    let api = spawn_with(dir.path(), None, "http://127.0.0.1:9", None).await;
    for t in ["acme", "broken"] {
        let (code, _) = api.post("admin-tok", "/v1/tenants", json!({"id": t})).await;
        assert_eq!(code, 201);
    }
    // acme has the connection the template references; broken does not.
    let (code, _) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connections",
            json!({"name": "api", "provider": {"type": "static", "config": {"token": "t-secret-value"}}}),
        )
        .await;
    assert_eq!(code, 201);
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": template(&data.uri(), &out, &state_dir), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let (code, sched) = api
        .post(
            "op-tok",
            "/v1/schedules",
            json!({"name": "fan", "cron": "* * * * * *", "template": {"id": "tenant-sync"}, "tenants": "all"}),
        )
        .await;
    assert_eq!(code, 201, "{sched}");
    let mut operator = Value::Null;
    for _ in 0..400 {
        let (_, d) = api.get("op-tok", "/v1/schedules/fan").await;
        if d["schedule"]["last_error"]
            .as_str()
            .is_some_and(|e| e.contains("broken"))
        {
            operator = d;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!operator.is_null(), "broken's refusal never showed");
    assert!(!operator["changes"].as_array().unwrap().is_empty());
    let (code, mine) = api.get("acme-tok", "/v1/schedules/fan").await;
    assert_eq!(code, 200, "{mine}");
    let text = mine.to_string();
    assert!(!text.contains("broken"), "{mine}");
    assert!(mine["changes"].as_array().unwrap().is_empty(), "{mine}");
    let (_, list) = api.get("acme-tok", "/v1/schedules").await;
    assert!(!list.to_string().contains("broken"), "{list}");
}

// ── A connect callback writes only over the connection it started from ──────

/// The two histories every connect-fence case runs on.
fn fence_histories(dir: &std::path::Path) -> [Option<String>; 2] {
    [
        None,
        Some(format!("sqlite:{}", dir.join("history.db").display())),
    ]
}

/// An identity provider whose code exchange grants a refresh token at once.
async fn granting_idp() -> MockServer {
    let idp = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=authorization_code"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "at-dummy", "refresh_token": "rt-dummy", "expires_in": 3600
        })))
        .mount(&idp)
        .await;
    idp
}

/// A token endpoint that answers each request only when the test releases
/// it, so a callback can be held in its code exchange.
struct HeldIdp {
    uri: String,
    arrived: std::sync::Arc<tokio::sync::Notify>,
    release: std::sync::Arc<tokio::sync::Notify>,
    hits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

async fn held_idp() -> HeldIdp {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let arrived = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (a, r, h) = (arrived.clone(), release.clone(), hits.clone());
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let (a, r, h) = (a.clone(), r.clone(), h.clone());
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let n = sock.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&buf).to_string();
                    if let Some(end) = text.find("\r\n\r\n") {
                        let length = text[..end]
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if buf.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                a.notify_one();
                r.notified().await;
                let body =
                    r#"{"access_token":"at-dummy","refresh_token":"rt-dummy","expires_in":3600}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    HeldIdp {
        uri,
        arrived,
        release,
        hits,
    }
}

async fn fence_server(dir: &std::path::Path, history: Option<String>, idp: &str) -> Api {
    let api = spawn(dir, history, idp).await;
    let (code, t) = api
        .post(
            "admin-tok",
            "/v1/tenants",
            json!({"id": "acme", "name": "Acme"}),
        )
        .await;
    assert_eq!(code, 201, "{t}");
    api
}

async fn start_connect_flow(api: &Api, connection: &str) -> String {
    let (code, started) = api
        .post(
            "op-tok",
            "/v1/tenants/acme/connect/crm",
            json!({"connection": connection, "redirect": "https://app.example/done"}),
        )
        .await;
    assert_eq!(code, 200, "{started}");
    reqwest::Url::parse(started["authorize_url"].as_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned()
}

fn spawn_callback(api: &Api, state: &str) -> tokio::task::JoinHandle<String> {
    let url = format!("{}/v1/connect/callback?code=abc&state={state}", api.base);
    let client = api.client.clone();
    tokio::spawn(async move {
        let resp = client.get(url).send().await.unwrap();
        assert!(resp.status().is_redirection(), "{}", resp.status());
        resp.headers()["location"].to_str().unwrap().to_string()
    })
}

async fn finish_connect_flow(api: &Api, state: &str) -> String {
    spawn_callback(api, state).await.unwrap()
}

async fn create_static_connection(api: &Api, name: &str, token: &str) {
    let (code, c) = api
        .post(
            "admin-tok",
            "/v1/tenants/acme/connections",
            json!({"name": name, "provider": {"type": "static", "config": {"token": token}}}),
        )
        .await;
    assert_eq!(code, 201, "{c}");
}

const CHANGED: &str =
    "https://app.example/done?connection=crm&status=error&error=connection_changed";

#[tokio::test(flavor = "multi_thread")]
async fn a_connect_callback_after_the_connection_was_deleted_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    for history in fence_histories(dir.path()) {
        let run = tempfile::tempdir().unwrap();
        let held = held_idp().await;
        let api = fence_server(run.path(), history.clone(), &held.uri).await;

        // Deleted while the flow waits at the provider: the code is never exchanged.
        create_static_connection(&api, "crm", "dummy-old").await;
        let st = start_connect_flow(&api, "crm").await;
        let (code, _) = api
            .delete("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_eq!(code, 204);
        assert_eq!(finish_connect_flow(&api, &st).await, CHANGED, "{history:?}");
        assert_eq!(held.hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        let (code, _) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_eq!(code, 404, "{history:?}: nothing was written back");

        // Deleted while the callback is in its code exchange.
        create_static_connection(&api, "crm", "dummy-old").await;
        let st = start_connect_flow(&api, "crm").await;
        let cb = spawn_callback(&api, &st);
        held.arrived.notified().await;
        let (code, _) = api
            .delete("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_eq!(code, 204);
        held.release.notify_one();
        assert_eq!(cb.await.unwrap(), CHANGED, "{history:?}");
        assert_eq!(held.hits.load(std::sync::atomic::Ordering::SeqCst), 1);
        let (code, _) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_eq!(code, 404, "{history:?}");

        let (_, audit) = api
            .get("admin-tok", "/v1/audit?action=connect.complete&limit=50")
            .await;
        let results: Vec<&str> = audit["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| e["result"].as_str())
            .collect();
        assert_eq!(results, vec!["superseded", "superseded"], "{audit}");
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_connect_callback_after_the_connection_was_replaced_keeps_the_newer_one() {
    let dir = tempfile::tempdir().unwrap();
    let idp = granting_idp().await;
    for history in fence_histories(dir.path()) {
        let run = tempfile::tempdir().unwrap();
        let api = fence_server(run.path(), history.clone(), &idp.uri()).await;

        create_static_connection(&api, "crm", "dummy-old").await;
        let st = start_connect_flow(&api, "crm").await;
        let (code, put) = api
            .put(
                "admin-tok",
                "/v1/tenants/acme/connections/crm",
                json!({"provider": {"type": "static", "config": {"token": "dummy-newer"}}}),
            )
            .await;
        assert_eq!(code, 200, "{put}");
        assert_eq!(finish_connect_flow(&api, &st).await, CHANGED, "{history:?}");
        let (_, after) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_eq!(after["provider_type"], "static", "{history:?}: {after}");
        assert_eq!(after["updated_by"], "alice");

        // Created under the flow's name while the flow was pending.
        let st = start_connect_flow(&api, "crm2").await;
        create_static_connection(&api, "crm2", "dummy-newer").await;
        let location = finish_connect_flow(&api, &st).await;
        assert!(
            location.ends_with("error=connection_changed"),
            "{history:?}: {location}"
        );
        let (_, after) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm2")
            .await;
        assert_eq!(after["provider_type"], "static", "{history:?}");

        // An untouched connection is replaced by the flow.
        let st = start_connect_flow(&api, "crm").await;
        assert_eq!(
            finish_connect_flow(&api, &st).await,
            "https://app.example/done?connection=crm&status=ok"
        );
        let (_, after) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_eq!(after["provider_type"], "oauth2_refresh", "{history:?}");

        // Creating over an existing name stays a conflict; replacing needs the tenant.
        let (code, _) = api
            .post(
                "admin-tok",
                "/v1/tenants/acme/connections",
                json!({"name": "crm", "provider": {"type": "static", "config": {"token": "x-secret-value"}}}),
            )
            .await;
        assert_eq!(code, 409);
        let (code, _) = api
            .put(
                "admin-tok",
                "/v1/tenants/nobody/connections/crm",
                json!({"provider": {"type": "static", "config": {"token": "x-secret-value"}}}),
            )
            .await;
        assert_eq!(code, 404);
        let (code, _) = api
            .post(
                "admin-tok",
                "/v1/tenants/nobody/connections",
                json!({"name": "crm", "provider": {"type": "static", "config": {"token": "x-secret-value"}}}),
            )
            .await;
        assert_eq!(code, 404);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connect_callback_that_finishes_after_the_tenant_was_deleted_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    for history in fence_histories(dir.path()) {
        let run = tempfile::tempdir().unwrap();
        let held = held_idp().await;
        let api = fence_server(run.path(), history.clone(), &held.uri).await;

        // The tenant is deleted while the callback is in its code exchange.
        let st = start_connect_flow(&api, "crm").await;
        let cb = spawn_callback(&api, &st);
        held.arrived.notified().await;
        let (code, rep) = api.delete("admin-tok", "/v1/tenants/acme").await;
        assert_eq!(code, 200, "{rep}");
        held.release.notify_one();
        assert_eq!(cb.await.unwrap(), CHANGED, "{history:?}");
        let (code, t) = api
            .post(
                "admin-tok",
                "/v1/tenants",
                json!({"id": "acme", "name": "Acme again"}),
            )
            .await;
        assert_eq!(code, 201, "{t}");
        let (_, list) = api.get("admin-tok", "/v1/tenants/acme/connections").await;
        assert_eq!(
            list,
            json!([]),
            "{history:?}: no connection outlives its tenant"
        );

        // Deleted and created again under the same id during the exchange.
        let st = start_connect_flow(&api, "crm").await;
        let cb = spawn_callback(&api, &st);
        held.arrived.notified().await;
        let (code, _) = api.delete("admin-tok", "/v1/tenants/acme").await;
        assert_eq!(code, 200);
        let (code, _) = api
            .post(
                "admin-tok",
                "/v1/tenants",
                json!({"id": "acme", "name": "Acme third"}),
            )
            .await;
        assert_eq!(code, 201);
        held.release.notify_one();
        assert_eq!(cb.await.unwrap(), CHANGED, "{history:?}");
        let (_, list) = api.get("admin-tok", "/v1/tenants/acme/connections").await;
        assert_eq!(list, json!([]), "{history:?}: the new tenant gets nothing");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connect_callback_survives_a_token_rotation_during_the_flow() {
    let dir = tempfile::tempdir().unwrap();
    let data = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .and(header("authorization", "Bearer at-rotated"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": 1}]})))
        .mount(&data)
        .await;
    let idp = granting_idp().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=refresh_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "at-rotated", "refresh_token": "rt-rotated", "expires_in": 3600
        })))
        .mount(&idp)
        .await;
    for history in fence_histories(dir.path()) {
        let run = tempfile::tempdir().unwrap();
        let api = fence_server(run.path(), history.clone(), &idp.uri()).await;
        let out = run.path().join("tenants");
        let state_dir = run.path().join("state");
        std::fs::create_dir_all(&out).unwrap();

        let st = start_connect_flow(&api, "crm").await;
        assert_eq!(
            finish_connect_flow(&api, &st).await,
            "https://app.example/done?connection=crm&status=ok"
        );
        let (_, before) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;

        let st = start_connect_flow(&api, "crm").await;
        let config = caller_state(
            template(&data.uri(), &out, &state_dir),
            &state_dir,
            &out.join("acme"),
        )
        .replace("ref: api", "ref: crm");
        let (code, r) = api
            .post("op-tok", "/v1/tenants/acme/runs", json!({"config": config}))
            .await;
        assert_eq!(code, 202, "{r}");
        let rec = api.wait_run(r["run_id"].as_str().unwrap()).await;
        assert_eq!(rec["status"], "completed", "{history:?}: {rec}");
        let (_, rotated) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_ne!(
            rotated["updated_at"], before["updated_at"],
            "{history:?}: the run rotated the refresh token"
        );

        assert_eq!(
            finish_connect_flow(&api, &st).await,
            "https://app.example/done?connection=crm&status=ok",
            "{history:?}"
        );
        let (_, after) = api
            .get("admin-tok", "/v1/tenants/acme/connections/crm")
            .await;
        assert_ne!(after["updated_at"], rotated["updated_at"], "{history:?}");
        assert_eq!(after["created_at"], before["created_at"], "{history:?}");
    }
}

/// A connection stored by an earlier release has no generation; a flow that
/// starts from it still survives a token rotation made while it is pending.
#[tokio::test(flavor = "multi_thread")]
async fn a_connect_callback_from_a_connection_without_a_generation_survives_a_rotation() {
    use sqlx::ConnectOptions as _;
    let dir = tempfile::tempdir().unwrap();
    let data = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .and(header("authorization", "Bearer at-rotated"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": 1}]})))
        .mount(&data)
        .await;
    let idp = granting_idp().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=refresh_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "at-rotated", "refresh_token": "rt-rotated", "expires_in": 3600
        })))
        .mount(&idp)
        .await;
    let db = dir.path().join("history.db");
    let run = tempfile::tempdir().unwrap();
    let api = fence_server(
        run.path(),
        Some(format!("sqlite:{}", db.display())),
        &idp.uri(),
    )
    .await;
    let out = run.path().join("tenants");
    let state_dir = run.path().join("state");
    std::fs::create_dir_all(&out).unwrap();

    let st = start_connect_flow(&api, "crm").await;
    assert_eq!(
        finish_connect_flow(&api, &st).await,
        "https://app.example/done?connection=crm&status=ok"
    );
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&db)
        .connect()
        .await
        .unwrap();
    let stripped = sqlx::query(
        "UPDATE faucet_tenant_connections SET body = json_remove(body, '$.generation') \
         WHERE tenant = 'acme' AND name = 'crm'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(stripped.rows_affected(), 1);
    drop(conn);

    let st = start_connect_flow(&api, "crm").await;
    let config = caller_state(
        template(&data.uri(), &out, &state_dir),
        &state_dir,
        &out.join("acme"),
    )
    .replace("ref: api", "ref: crm");
    let (code, r) = api
        .post("op-tok", "/v1/tenants/acme/runs", json!({"config": config}))
        .await;
    assert_eq!(code, 202, "{r}");
    let rec = api.wait_run(r["run_id"].as_str().unwrap()).await;
    assert_eq!(rec["status"], "completed", "{rec}");
    assert_eq!(
        finish_connect_flow(&api, &st).await,
        "https://app.example/done?connection=crm&status=ok"
    );
}

/// A change to a tenant's schedule belongs to that tenant, whoever proposed
/// it: the tenant's admin sees and approves a server admin's edit, another
/// tenant's cannot see it, and the edit is applied as the requester. A
/// fan-out schedule's change stays a server-level one.
#[cfg(feature = "schedule")]
#[tokio::test(flavor = "multi_thread")]
async fn a_schedule_change_belongs_to_the_tenant_that_owns_the_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let rows = rows_mock().await;
    let out = dir.path().join("out.jsonl");
    let db = format!("sqlite:{}", dir.path().join("history.db").display());
    // Made before the gate: the tenant's own schedule.
    let open = spawn(dir.path(), Some(db.clone()), &rows.uri()).await;
    for t in ["acme", "globex"] {
        let (code, _) = open
            .post("admin-tok", "/v1/tenants", json!({"id": t}))
            .await;
        assert_eq!(code, 201);
    }
    let (code, reg) = open
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": plain_template(&rows.uri(), &out), "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    let nightly =
        json!({"name": "acme-nightly", "cron": "0 2 * * *", "template": {"id": "plain-sync"}});
    let (code, made) = open.post("acme-tok", "/v1/schedules", nightly).await;
    assert_eq!(code, 201, "{made}");

    let gated_dir = dir.path().join("gated");
    std::fs::create_dir_all(&gated_dir).unwrap();
    let api = spawn_full(
        &gated_dir,
        Some(db),
        &rows.uri(),
        None,
        vec!["schedule".to_string()],
    )
    .await;
    let edit =
        json!({"name": "acme-nightly", "cron": "0 3 * * *", "template": {"id": "plain-sync"}});
    let (code, pending) = api
        .put("admin-tok", "/v1/schedules/acme-nightly", edit)
        .await;
    assert_eq!(code, 202, "{pending}");
    let id = pending["change_id"].as_str().unwrap().to_string();
    let at = format!("/v1/changes/{id}");
    let (code, seen) = api.get("acme-admin-tok", &at).await;
    assert_eq!(code, 200, "{seen}");
    assert_eq!(seen["tenant"], "acme", "{seen}");
    assert_eq!(seen["requester"], "alice");
    let (code, _) = api.get("globex-admin-tok", &at).await;
    assert_eq!(code, 404);
    let (code, _) = api
        .post("globex-admin-tok", &format!("{at}/approve"), json!({}))
        .await;
    assert_eq!(code, 404);
    let (_, listed) = api.get("globex-admin-tok", "/v1/changes").await;
    assert_eq!(listed, json!([]));

    let (code, done) = api
        .post("acme-admin-tok", &format!("{at}/approve"), json!({}))
        .await;
    assert_eq!(code, 200, "{done}");
    assert_eq!(done["status"], "executed", "{done}");
    let (code, s) = api.get("acme-tok", "/v1/schedules/acme-nightly").await;
    assert_eq!(code, 200, "{s}");
    assert_eq!(s["schedule"]["cron"], "0 3 * * *", "{s}");
    assert_eq!(s["schedule"]["updated_by"], "alice", "{s}");

    let fan = json!({"name": "all-nightly", "cron": "0 4 * * *", "template": {"id": "plain-sync"}, "tenants": "all"});
    let (code, shared) = api.post("op-tok", "/v1/schedules", fan).await;
    assert_eq!(code, 202, "{shared}");
    let shared_at = format!("/v1/changes/{}", shared["change_id"].as_str().unwrap());
    let (code, _) = api.get("acme-admin-tok", &shared_at).await;
    assert_eq!(code, 404);
    let (code, server) = api.get("admin-tok", &shared_at).await;
    assert_eq!(code, 200);
    assert!(server.get("tenant").is_none(), "{server}");
}
