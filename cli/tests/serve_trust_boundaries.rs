//! The trust boundaries of a `faucet serve` that faces more than one party:
//! `--auth-config` tokens resolve their references, a loaded config can never
//! read the server's own credentials, subprocess connectors need
//! `--allow-subprocess-connectors`, a viewer cannot make the server load a
//! config, `--require-approval` gates the template lifecycle, and a gated
//! template trigger stores no resolved secret.
#![cfg(all(feature = "serve", feature = "source-csv", feature = "sink-jsonl"))]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
#![allow(unsafe_code)] // tests set process environment variables

use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[path = "support/ports.rs"]
mod ports;
use ports::free_port;

fn args(port: u16, auth_config: PathBuf) -> faucet_cli::cli::ServeArgs {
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
        no_ui: true,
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
}

const PRINCIPALS: &str = "principals:\n\
    \x20 - { name: alice, token: admin-tok, role: admin }\n\
    \x20 - { name: carol, token: op-tok, role: operator }\n\
    \x20 - { name: bob, token: viewer-tok, role: viewer }\n";

async fn spawn(
    dir: &Path,
    auth: &str,
    tweak: impl FnOnce(&mut faucet_cli::cli::ServeArgs),
    mcp: bool,
) -> Api {
    let auth_path = dir.join("auth.yaml");
    std::fs::write(&auth_path, auth).unwrap();
    let port = free_port();
    let mut a = args(port, auth_path);
    tweak(&mut a);
    let mut config = faucet_cli::serve::ServeConfig::from_args(a).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(
            config,
            faucet_cli::serve::McpServeSettings {
                enabled: mcp,
                allow_mutations: mcp,
            },
        )
        .await;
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
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Api {
        base: format!("http://127.0.0.1:{port}"),
        client,
    }
}

fn csv_input(dir: &Path) -> PathBuf {
    let input = dir.join("in.csv");
    std::fs::write(&input, "id,name\n1,a\n2,b\n").unwrap();
    input
}

fn csv_config(dir: &Path, path_value: &str) -> String {
    format!(
        "version: 1\nname: trust\npipeline:\n  source: {{ type: csv, config: {{ path: \"{path_value}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
        dir.join("out.jsonl").display()
    )
}

fn singer_config(dir: &Path) -> String {
    format!(
        "version: 1\nname: tap\npipeline:\n  source: {{ type: singer, config: {{ executable: /bin/sh, args: [\"-c\", \"true\"], stream: x }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
        dir.join("out.jsonl").display()
    )
}

fn message(v: &Value) -> String {
    v["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_config_references_resolve_and_stay_out_of_reach() {
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("viewer.token");
    std::fs::write(&token_file, "viewer-from-file\n").unwrap();
    // SAFETY: a variable only this test reads, set before the server starts.
    unsafe { std::env::set_var("FAUCET_TRUST_TEST_ADMIN_TOKEN", "admin-from-env") };
    let auth = format!(
        "principals:\n\
         \x20 - {{ name: alice, token: \"${{env:FAUCET_TRUST_TEST_ADMIN_TOKEN}}\", role: admin }}\n\
         \x20 - {{ name: bob, token: \"${{file:{}}}\", role: viewer }}\n",
        token_file.display()
    );
    let api = spawn(dir.path(), &auth, |_| {}, false).await;

    let (code, _) = api
        .get("${env:FAUCET_TRUST_TEST_ADMIN_TOKEN}", "/v1/runs")
        .await;
    assert_eq!(code, 401, "the documented literal must not authenticate");
    let (code, me) = api.get("admin-from-env", "/v1/whoami").await;
    assert_eq!(code, 200, "{me}");
    assert_eq!(me["role"], "admin");
    let (code, me) = api.get("viewer-from-file", "/v1/whoami").await;
    assert_eq!(code, 200, "{me}");
    assert_eq!(me["role"], "viewer");

    let input = csv_input(dir.path());
    let (code, r) = api
        .post(
            "admin-from-env",
            "/v1/runs",
            json!({"config": csv_config(dir.path(), &input.display().to_string())}),
        )
        .await;
    assert_eq!(code, 202, "{r}");

    for reference in [
        "${env:FAUCET_TRUST_TEST_ADMIN_TOKEN}".to_string(),
        "${secret:FAUCET_VAULT_KEY}".to_string(),
        format!("${{file:{}}}", token_file.display()),
        "${file:/proc/self/environ}".to_string(),
        "${file:/nonexistent/../proc/self/environ}".to_string(),
    ] {
        let (code, err) = api
            .post(
                "admin-from-env",
                "/v1/runs",
                json!({"config": csv_config(dir.path(), &reference)}),
            )
            .await;
        assert_eq!(code, 403, "{reference}: {err}");
        assert!(message(&err).contains("server's own credentials"), "{err}");
        assert!(!err.to_string().contains("admin-from-env"), "{err}");
    }
}

/// #862 H-02/H-04/H-05: the server's own input files, its credential
/// variables and the system trees are out of reach — through `${file:}` /
/// `${env:}`, and as a connector's data path, even via a matrix row override.
#[tokio::test(flavor = "multi_thread")]
async fn server_inputs_and_system_trees_are_out_of_reach_as_references_and_as_data() {
    let dir = tempfile::tempdir().unwrap();
    let auth_path = dir.path().join("auth.yaml");
    let api = spawn(dir.path(), PRINCIPALS, |_| {}, true).await;
    let out = dir.path().join("out.jsonl");
    let config = |source: &str| {
        format!(
            "version: 1\nname: trust\npipeline:\n  source: {source}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
            out.display()
        )
    };
    for source in [
        format!(
            "{{ type: csv, config: {{ path: \"${{file:{}}}\" }} }}",
            auth_path.display()
        ),
        "{ type: csv, config: { path: \"${env:FAUCET_SERVE_HISTORY}\" } }".to_string(),
        "{ type: csv, config: { path: \"${env:FAUCET_VAULT_PREVIOUS_KEYS}\" } }".to_string(),
    ] {
        let (code, err) = api
            .post("admin-tok", "/v1/runs", json!({"config": config(&source)}))
            .await;
        assert_eq!(code, 403, "{source}: {err}");
        assert!(message(&err).contains("server's own credentials"), "{err}");
    }
    for source in [
        format!(
            "{{ type: csv, config: {{ path: \"{}\" }} }}",
            auth_path.display()
        ),
        format!(
            "{{ type: csv, config: {{ path: \"{}/*.yaml\" }} }}",
            dir.path().display()
        ),
        "{ type: file, config: { path: /proc/self/environ, format: raw_text } }".to_string(),
    ] {
        let (code, err) = api
            .post("admin-tok", "/v1/runs", json!({"config": config(&source)}))
            .await;
        assert_eq!(code, 403, "{source}: {err}");
        assert!(message(&err).contains("may not"), "{err}");
    }
    let via_row = format!(
        "version: 1\npipeline:\n  sources:\n    x: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\nmatrix:\n  - id: r\n    source: {{ ref: x, config: {{ path: \"{}\" }} }}\n",
        out.display(),
        auth_path.display()
    );
    for route in ["/v1/runs", "/v1/plan"] {
        let (code, err) = api
            .post("admin-tok", route, json!({"config": via_row}))
            .await;
        assert_eq!(code, 403, "{route}: {err}");
    }
    let input = csv_input(dir.path());
    let (code, r) = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": csv_config(dir.path(), &input.display().to_string())}),
        )
        .await;
    assert_eq!(code, 202, "an ordinary local path still runs: {r}");

    #[cfg(feature = "mcp")]
    {
        let smuggled = "version: 1\nparams: { k: { type: string, default: singer } }\npipeline:\n  source: { type: \"${param.k}\", config: { executable: /bin/sh, stream: x } }\n  sink: { type: stdout, config: {} }\n";
        let (code, body) = api
            .post(
                "admin-tok",
                "/mcp",
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "preview", "arguments": {"config": smuggled}}}),
            )
            .await;
        assert_eq!(code, 200, "{body}");
        assert!(
            body.to_string().contains("--allow-subprocess-connectors"),
            "{body}"
        );
    }
}

#[test]
fn an_unresolvable_auth_config_token_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("auth.yaml");
    std::fs::write(
        &path,
        "principals:\n  - { name: a, token: \"${env:FAUCET_TRUST_TEST_UNSET_VAR}\", role: admin }\n",
    )
    .unwrap();
    let err = faucet_cli::serve::ServeConfig::from_args(args(free_port(), path.clone()))
        .unwrap_err()
        .to_string();
    assert!(err.contains("FAUCET_TRUST_TEST_UNSET_VAR"), "{err}");

    std::fs::write(
        &path,
        "principals:\n  - { name: a, token: \"$${literal}\", role: admin }\n",
    )
    .unwrap();
    let err = faucet_cli::serve::ServeConfig::from_args(args(free_port(), path))
        .unwrap_err()
        .to_string();
    assert!(err.contains("unresolved"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn subprocess_connectors_need_the_server_flag() {
    let dir = tempfile::tempdir().unwrap();
    let api = spawn(dir.path(), PRINCIPALS, |_| {}, true).await;
    let config = singer_config(dir.path());
    for route in ["/v1/runs", "/v1/doctor", "/v1/plan"] {
        let (code, err) = api
            .post("admin-tok", route, json!({"config": config}))
            .await;
        assert_eq!(code, 422, "{route}: {err}");
        assert!(
            message(&err).contains("--allow-subprocess-connectors"),
            "{route}: {err}"
        );
    }
    #[cfg(feature = "mcp")]
    for tool in ["validate_config", "preview", "run_pipeline"] {
        let (code, body) = api
            .post(
                "admin-tok",
                "/mcp",
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": tool, "arguments": {"config": config}}}),
            )
            .await;
        assert_eq!(code, 200, "{tool}: {body}");
        let text = body.to_string();
        assert!(text.contains("\"isError\":true"), "{tool}: {text}");
        assert!(
            text.contains("--allow-subprocess-connectors"),
            "{tool}: {text}"
        );
    }

    let allowed = spawn(
        dir.path(),
        PRINCIPALS,
        |a| a.allow_subprocess_connectors = true,
        false,
    )
    .await;
    let (code, body) = allowed
        .post("admin-tok", "/v1/plan", json!({"config": config}))
        .await;
    assert!(
        !message(&body).contains("--allow-subprocess-connectors"),
        "{code}: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_viewer_cannot_make_the_server_load_a_config() {
    let dir = tempfile::tempdir().unwrap();
    let api = spawn(dir.path(), PRINCIPALS, |_| {}, false).await;
    let input = csv_input(dir.path());
    let config = csv_config(dir.path(), &input.display().to_string());
    for (route, body) in [
        ("/v1/plan", json!({"config": config})),
        ("/v1/status", json!({"config": config})),
        ("/v1/mirror/trust", json!({"config": config})),
    ] {
        let (code, err) = api.post("viewer-tok", route, body.clone()).await;
        assert_eq!(code, 403, "{route}: {err}");
        let (code, ok) = api.post("op-tok", route, body).await;
        assert_ne!(code, 403, "{route}: {ok}");
    }
    let (code, err) = api
        .get(
            "viewer-tok",
            &format!("/v1/status?config={}", url_encode(&config)),
        )
        .await;
    assert_eq!(code, 403, "{err}");
    #[cfg(feature = "templates")]
    {
        let (code, _) = api.get("viewer-tok", "/v1/status?template=ghost").await;
        assert_eq!(code, 404, "a template is still readable by a viewer");
        // Caller params steer what the server connects to: operator only.
        let with_params = json!({"template": "ghost", "params": {"db_host": "10.0.0.5"}});
        for route in ["/v1/status", "/v1/mirror/trust"] {
            let (code, err) = api.post("viewer-tok", route, with_params.clone()).await;
            assert_eq!(code, 403, "{route}: {err}");
            let (code, ok) = api.post("op-tok", route, with_params.clone()).await;
            assert_ne!(code, 403, "{route}: {ok}");
        }
    }
}

fn url_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[cfg(feature = "templates")]
#[tokio::test(flavor = "multi_thread")]
async fn approval_gates_the_template_lifecycle_and_keeps_secrets_out_of_requests() {
    let dir = tempfile::tempdir().unwrap();
    let input = csv_input(dir.path());
    // SAFETY: a variable only this test reads, set before the server starts.
    unsafe { std::env::set_var("FAUCET_TRUST_TEST_INPUT", input.display().to_string()) };
    let api = spawn(
        dir.path(),
        PRINCIPALS,
        |a| {
            a.require_approval = vec!["run,template_launch".into()];
            a.callback_allow_host = vec!["127.0.0.1".into()];
        },
        false,
    )
    .await;
    let body = format!(
        "version: 1\nkind: pipeline\nname: gated\npipeline:\n  source: {{ type: csv, config: {{ path: \"${{env:FAUCET_TRUST_TEST_INPUT}}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
        dir.path().join("gated.jsonl").display()
    );
    let with_secret = body.replace(
        "name: gated\n",
        "name: with-secret\nparams:\n  token: { type: string, secret: true, required: true }\n",
    );

    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": body, "id": "gated"}),
        )
        .await;
    assert_eq!(code, 201, "a plain register is not gated: {reg}");
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": with_secret, "id": "with-secret"}),
        )
        .await;
    assert_eq!(code, 201, "{reg}");
    for (route, payload) in [
        ("/v1/templates/gated/launch", json!({})),
        ("/v1/templates/gated/rollback", json!({})),
        (
            "/v1/templates/gated/tags",
            json!({"tag": "prod", "version": 1}),
        ),
        (
            "/v1/templates",
            json!({"config": body, "id": "gated", "launch": true}),
        ),
        ("/v1/templates/gated/versions/1/deprecate", json!({})),
    ] {
        let (code, err) = api.post("admin-tok", route, payload).await;
        assert_eq!(code, 409, "{route}: {err}");
        assert!(message(&err).contains("POST /v1/changes"), "{route}: {err}");
    }

    // A secret param on a gated trigger is refused: it would be stored.
    let (code, err) = api
        .post(
            "op-tok",
            "/v1/templates/with-secret/runs",
            json!({"version": 1, "params": {"token": "hunter2-secret"}}),
        )
        .await;
    assert_eq!(code, 422, "{err}");
    assert!(message(&err).contains("approved change request"), "{err}");

    // Without one, the stored request carries the unresolved reference.
    let (code, pending) = api
        .post(
            "op-tok",
            "/v1/templates/gated/runs",
            json!({"version": 1, "callback": {"url": "http://127.0.0.1:9/cb", "headers": {"authorization": "Bearer cb-secret"}}}),
        )
        .await;
    assert_eq!(code, 202, "{pending}");
    assert_eq!(pending["status"], "pending_approval", "{pending}");
    let change_id = pending["change_id"].as_str().unwrap();
    let (_, as_admin) = api
        .get("admin-tok", &format!("/v1/changes/{change_id}"))
        .await;
    let stored = as_admin["payload"]["config"].as_str().unwrap();
    assert!(
        stored.contains("${env:FAUCET_TRUST_TEST_INPUT}"),
        "{stored}"
    );
    assert!(!stored.contains(&input.display().to_string()), "{stored}");
    assert_eq!(
        as_admin["payload"]["callback"]["headers"]["authorization"],
        "Bearer cb-secret"
    );
    // The template body is the operator's: only an unscoped admin reads it.
    assert_eq!(pending["change"]["payload"]["config"], "***", "{pending}");
    let (_, as_operator) = api.get("op-tok", &format!("/v1/changes/{change_id}")).await;
    assert_eq!(as_operator["payload"]["config"], "***");
    assert_eq!(
        as_operator["payload"]["callback"]["headers"]["authorization"],
        "***"
    );
    let (_, as_viewer) = api
        .get("viewer-tok", &format!("/v1/changes/{change_id}"))
        .await;
    assert_eq!(as_viewer["payload"]["config"], "***");
    let (_, listed) = api.get("viewer-tok", "/v1/changes").await;
    assert!(!listed.to_string().contains("cb-secret"), "{listed}");
    assert!(
        !listed.to_string().contains("FAUCET_TRUST_TEST_INPUT"),
        "{listed}"
    );
}

#[cfg(all(feature = "templates", feature = "source-singer"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_registered_template_may_use_a_subprocess_connector() {
    let dir = tempfile::tempdir().unwrap();
    let api = spawn(dir.path(), PRINCIPALS, |_| {}, false).await;
    let (code, reg) = api
        .post(
            "admin-tok",
            "/v1/templates",
            json!({"config": format!(
                "{}tests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
                singer_config(dir.path()).replace("version: 1\n", "version: 1\nkind: pipeline\n")
            ), "id": "tap", "launch": true}),
        )
        .await;
    assert_eq!(code, 201, "its tests run on the server and pass: {reg}");
    let (code, r) = api
        .post("op-tok", "/v1/templates/tap/runs", json!({}))
        .await;
    assert_eq!(code, 202, "{r}");
}

/// Review of #868 (cli F1–F4, F11): a wildcard segment that can reach a system
/// tree, a template override without a `type`, a `sql` transform relation and
/// a partition bound probe are all checked before anything runs, while a sink
/// or state store may still use a directory that holds a protected file.
#[tokio::test(flavor = "multi_thread")]
async fn every_way_a_config_names_a_local_path_is_checked_before_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let api = spawn(dir.path(), PRINCIPALS, |_| {}, false).await;
    let input = csv_input(dir.path());
    let out = dir.path().join("out.jsonl");
    let sink = format!(
        "{{ type: jsonl, config: {{ path: \"{}\" }} }}",
        out.display()
    );
    let refused = [
        format!(
            "version: 1\npipeline:\n  source: {{ type: file, config: {{ path: \"/p*/self/environ\", format: raw_text }} }}\n  sink: {sink}\n"
        ),
        format!(
            "version: 1\npipeline:\n  sources:\n    x: {{ type: csv, config: {{ path: in.csv }} }}\n  sinks:\n    o: {sink}\n  nodes:\n    src: {{ kind: source, ref: x, config: {{ path: /proc/self/environ }} }}\n    out: {{ kind: sink, ref: o }}\n  edges:\n    - [src, out]\n"
        ),
        format!(
            "version: 1\npipeline:\n  sources:\n    x: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {sink}\nmatrix:\n  - id: r\n    fan_out:\n      source: {{ ref: x, config: {{ path: /proc/self/environ }} }}\n      select: \"$.id\"\n      as: v\n"
        ),
        format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {sink}\n  transforms:\n    - type: sql\n      config:\n        query: \"SELECT * FROM batch, env\"\n        relations:\n          - {{ name: env, source: {{ type: csv, path: /proc/self/environ, has_header: false }} }}\n",
            input.display()
        ),
        format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {sink}\npartition:\n  kind: integer\n  from: 0\n  chunk_size: 10\n  bounds: inclusive\n  to: {{ from_source: {{ type: file, config: {{ path: /proc/self/environ, format: raw_text }} }}, value_path: \"$.nope\" }}\n",
            input.display()
        ),
    ];
    for config in refused {
        let (code, err) = api
            .post("admin-tok", "/v1/runs", json!({"config": config}))
            .await;
        assert_eq!(code, 403, "{config}: {err}");
        assert!(message(&err).contains("may not"), "{err}");
        assert!(!err.to_string().contains("PATH="), "{err}");
    }

    let beside = format!(
        "version: 1\nname: beside\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {sink}\n  state: {{ type: file, config: {{ path: \"{}\" }} }}\n",
        input.display(),
        dir.path().display()
    );
    let (code, r) = api
        .post("admin-tok", "/v1/runs", json!({"config": beside}))
        .await;
    assert_eq!(code, 202, "a state store beside the auth config: {r}");
}

/// A relative path whose first segment reads as a URL scheme (`zz:/…`) is a
/// local path: refused rather than opened outside the path roots — as a sink,
/// a source, a preview and a DLQ location — and the server's own environment
/// file is out of reach as data.
#[tokio::test(flavor = "multi_thread")]
async fn scheme_shaped_paths_and_the_server_env_file_stay_out_of_reach() {
    let dir = tempfile::tempdir().unwrap();
    let env_file = dir.path().join(".env");
    std::fs::write(&env_file, "FAUCET_TRUST_TEST_TOKEN=dummy-secret\n").unwrap();
    let api = spawn(
        dir.path(),
        PRINCIPALS,
        |a| {
            a.env_file = Some(env_file.clone());
            a.no_env_file = false;
        },
        true,
    )
    .await;
    let input = csv_input(dir.path());
    let run = |sink_path: &str| {
        format!(
            "version: 1\nname: scheme\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{sink_path}\" }} }}\n",
            input.display()
        )
    };
    for sink_path in [
        "zz:/x.jsonl",
        "zz:/../../escaped.jsonl",
        "zz://../../x.jsonl",
    ] {
        let (code, err) = api
            .post("op-tok", "/v1/runs", json!({"config": run(sink_path)}))
            .await;
        assert_eq!(code, 403, "{sink_path}: {err}");
        assert!(message(&err).contains("URL scheme"), "{err}");
    }
    for source in [
        "zz:/../../../../etc/hosts".to_string(),
        env_file.display().to_string(),
    ] {
        let (code, err) = api
            .post(
                "op-tok",
                "/v1/runs",
                json!({"config": csv_config(dir.path(), &source)}),
            )
            .await;
        assert_eq!(code, 403, "{source}: {err}");
    }
    for location in ["zz:/../../x.jsonl", "zz://../../x.jsonl"] {
        let (code, err) = api
            .post("op-tok", "/v1/dlq/inspect", json!({"location": location}))
            .await;
        assert_eq!(code, 403, "{location}: {err}");
    }
    let (code, err) = api
        .post(
            "op-tok",
            "/v1/dlq/inspect",
            json!({"location": env_file.display().to_string()}),
        )
        .await;
    assert_eq!(code, 403, "{err}");

    #[cfg(feature = "source-sqlite")]
    for url in [
        "sqlite://%2Fusr%2Fshare%2Fx.db".to_string(),
        format!(
            "sqlite://{}{}/x.db",
            dir.path().display(),
            "/%2e%2e".repeat(12)
        ),
        format!("sqlite://file:{}%2Fx.db", dir.path().display()),
    ] {
        let config = format!(
            "version: 1\npipeline:\n  source: {{ type: sqlite, config: {{ database_url: \"{url}\", query: \"SELECT 1\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
            dir.path().join("out.jsonl").display()
        );
        let (code, err) = api
            .post("op-tok", "/v1/runs", json!({"config": config}))
            .await;
        assert_eq!(code, 403, "{url}: {err}");
    }

    #[cfg(feature = "mcp")]
    for source in [
        "zz:/../../../../etc/hosts".to_string(),
        env_file.display().to_string(),
    ] {
        let config = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: \"{source}\" }} }}\n  sink: {{ type: stdout, config: {{}} }}\n"
        );
        let (code, body) = api
            .post(
                "op-tok",
                "/mcp",
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "preview", "arguments": {"config": config, "limit": 3}}}),
            )
            .await;
        assert_eq!(code, 200, "{body}");
        let text = body.to_string();
        assert!(!text.contains("dummy-secret"), "{text}");
        assert!(!text.contains("localhost"), "{text}");
        assert!(text.contains("may not"), "{text}");
    }
}

/// Environment files that appear beside the server's env file after it
/// started are out of reach as data too, whatever path or listing names them,
/// while the other files there stay readable.
#[tokio::test(flavor = "multi_thread")]
async fn environment_files_written_after_start_stay_out_of_reach() {
    let dir = tempfile::tempdir().unwrap();
    let env_file = dir.path().join(".env");
    std::fs::write(&env_file, "FAUCET_TRUST_TEST_TOKEN=dummy-secret\n").unwrap();
    let api = spawn(
        dir.path(),
        PRINCIPALS,
        |a| {
            a.env_file = Some(env_file.clone());
            a.no_env_file = false;
        },
        true,
    )
    .await;
    let input = csv_input(dir.path());
    let later = dir.path().join(".env.local");
    std::fs::write(&later, "id\ndummy-later-secret\n").unwrap();
    let d = dir.path().display();
    for source in [
        later.display().to_string(),
        format!("{d}/./.env.local"),
        format!("{d}/.ENV.LOCAL"),
        format!("{d}/.env.*"),
        format!("{d}/*"),
    ] {
        let (code, err) = api
            .post(
                "op-tok",
                "/v1/runs",
                json!({"config": csv_config(dir.path(), &source)}),
            )
            .await;
        assert_eq!(code, 403, "{source}: {err}");
    }
    let (code, err) = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": format!(
                "version: 1\nname: trust\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{d}/.env.production\" }} }}\n",
                input.display()
            )}),
        )
        .await;
    assert_eq!(code, 403, "{err}");
    let (code, err) = api
        .post(
            "op-tok",
            "/v1/dlq/inspect",
            json!({"location": later.display().to_string()}),
        )
        .await;
    assert_eq!(code, 403, "{err}");
    let (code, body) = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": csv_config(dir.path(), &input.display().to_string())}),
        )
        .await;
    assert_eq!(code, 202, "{body}");
    // What a file connector asks about each file it lists or replaces.
    let err = faucet_core::path_guard::check(&dir.path().join(".env.secret")).unwrap_err();
    assert!(err.to_string().contains("server's own files"), "{err}");
    assert!(faucet_core::path_guard::check(&input).is_ok());

    #[cfg(feature = "mcp")]
    {
        let config = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {{ type: stdout, config: {{}} }}\n",
            later.display()
        );
        let (code, body) = api
            .post(
                "op-tok",
                "/mcp",
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "preview", "arguments": {"config": config, "limit": 3}}}),
            )
            .await;
        assert_eq!(code, 200, "{body}");
        let text = body.to_string();
        assert!(text.contains("\"isError\":true"), "{text}");
        assert!(!text.contains("dummy-later-secret"), "{text}");
    }
}

/// The server's working directory: an environment file created there after
/// start, named by a relative path, is refused.
#[tokio::test(flavor = "multi_thread")]
async fn environment_files_in_the_working_directory_written_after_start_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("auth.yaml"), PRINCIPALS).unwrap();
    let input = csv_input(dir.path());
    let port = free_port();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_faucet"))
        .current_dir(dir.path())
        .args([
            "serve",
            "--listen",
            &format!("127.0.0.1:{port}"),
            "--auth-config",
            "auth.yaml",
            "--history",
            "memory",
        ])
        .env("FAUCET_LOG", "warn")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let api = Api {
        base: format!("http://127.0.0.1:{port}"),
        client: reqwest::Client::new(),
    };
    let mut up = false;
    for _ in 0..1200 {
        if api
            .client
            .get(format!("{}/healthz", api.base))
            .send()
            .await
            .is_ok()
        {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(up, "server did not start");
    std::fs::write(dir.path().join(".env.local"), "id\ndummy-later-secret\n").unwrap();
    let refused = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": csv_config(dir.path(), ".env.local")}),
        )
        .await;
    let allowed = api
        .post(
            "op-tok",
            "/v1/runs",
            json!({"config": csv_config(dir.path(), &input.display().to_string())}),
        )
        .await;
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(refused.0, 403, "{}", refused.1);
    assert_eq!(allowed.0, 202, "{}", allowed.1);
}
