//! Integration tests for per-run completion callbacks (#481).
//!
//! Boots a real `faucet serve`, submits runs over HTTP with a `callback`, and
//! asserts the callback lands at a wiremock receiver with the right body — plus
//! the refusals (bad egress target, backfill fan-out, reserved keys).
#![cfg(feature = "serve")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_cli::cli::ServeArgs;
use faucet_cli::serve::ServeConfig;
use serde_json::{Value, json};
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[path = "support/ports.rs"]
mod ports;
use ports::free_port;

fn args_on(port: u16) -> ServeArgs {
    ServeArgs {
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

async fn spawn_server(port: u16) {
    start_server(args_on(port)).await;
}

async fn start_server(args: ServeArgs) {
    let port = args
        .listen
        .rsplit_once(':')
        .unwrap()
        .1
        .parse::<u16>()
        .unwrap();
    let mut config = ServeConfig::from_args(args).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    // 30s: this polls a server starting up next to the whole
    // workspace test suite, so the budget has to survive a loaded
    // runner. Costs nothing when it is already up.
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

/// A pipeline that succeeds.
fn ok_yaml(input: &std::path::Path, output: &std::path::Path) -> String {
    format!(
        "version: 1\nname: cb\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
        input.display(),
        output.display()
    )
}

/// A pipeline that fails: the csv source points at a path that does not exist.
fn failing_yaml(output: &std::path::Path) -> String {
    format!(
        "version: 1\nname: cb_fail\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
        // Missing, but inside the temp dir the reference policy admits (#881).
        output.with_file_name("definitely-not-here.csv").display(),
        output.display()
    )
}

/// Poll the receiver until it has at least one request, or time out.
async fn wait_for_callback(server: &MockServer) -> Value {
    for _ in 0..200 {
        let reqs = server.received_requests().await.unwrap();
        if let Some(r) = reqs.first() {
            return serde_json::from_slice(&r.body).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no callback received within the timeout");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callback_fires_on_success_with_run_identity() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/cb"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let port = free_port();
    spawn_server(port).await;

    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    let output = dir.path().join("out.jsonl");
    std::fs::write(&input, "id,name\n1,alice\n2,bob\n").unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/runs"))
        .json(&json!({
            "config": ok_yaml(&input, &output),
            "callback": {
                "url": format!("{}/cb", receiver.uri()),
                "extra_fields": { "job_id": "caller-job-1" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 202, "submission accepted");
    let submitted: Value = resp.json().await.unwrap();
    let run_id = submitted["run_id"].as_str().unwrap().to_string();

    let body = wait_for_callback(&receiver).await;
    // The whole point: the callback correlates to the id the submission returned.
    assert_eq!(body["run_id"], run_id);
    assert_eq!(body["event"], "run.completed");
    assert_eq!(body["status"], "completed");
    assert_eq!(body["records_written"], 2);
    assert!(body["error"].is_null());
    assert!(body["finished_at"].is_string());
    assert!(body["elapsed_secs"].as_f64().unwrap() >= 0.0);
    // Caller-supplied metadata round-trips.
    assert_eq!(body["job_id"], "caller-job-1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callback_fires_on_failure() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/cb"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let port = free_port();
    spawn_server(port).await;
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("out.jsonl");

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/runs"))
        .json(&json!({
            "config": failing_yaml(&output),
            "callback": { "url": format!("{}/cb", receiver.uri()) }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 202);

    let body = wait_for_callback(&receiver).await;
    assert_eq!(body["event"], "run.failed");
    assert_eq!(body["status"], "failed");
    assert!(
        body["error"].is_string(),
        "a failed run must report its error: {body}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_filter_suppresses_unsubscribed_terminal_states() {
    // Subscribing only to `failed` must not deliver on a successful run.
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/cb"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    let port = free_port();
    spawn_server(port).await;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    let output = dir.path().join("out.jsonl");
    std::fs::write(&input, "id\n1\n").unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/runs"))
        .json(&json!({
            "config": ok_yaml(&input, &output),
            "callback": { "url": format!("{}/cb", receiver.uri()), "on": ["failed"] }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 202);
    let run_id = resp.json::<Value>().await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait for the run itself to reach a terminal state, then assert silence.
    for _ in 0..200 {
        let rec: Value = client
            .get(format!("http://127.0.0.1:{port}/v1/runs/{run_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if rec["status"] == "completed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        receiver.received_requests().await.unwrap().is_empty(),
        "a callback subscribed only to `failed` must not fire on success"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuses_link_local_callback_target_at_submit_time() {
    let port = free_port();
    spawn_server(port).await;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    let output = dir.path().join("out.jsonl");
    std::fs::write(&input, "id\n1\n").unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/runs"))
        .json(&json!({
            "config": ok_yaml(&input, &output),
            // The concrete SSRF risk documented for serve: cloud instance metadata.
            "callback": { "url": "https://169.254.169.254/latest/meta-data/" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        422,
        "a link-local callback target must be refused at submit time"
    );
    let err: Value = resp.json().await.unwrap();
    assert!(
        err.to_string().contains("link-local"),
        "error should explain why: {err}"
    );

    // Metadata endpoints outside the link-local ranges (#862 M-001).
    for url in [
        "https://[fd00:ec2::254]/latest/api/token",
        "https://100.100.100.200/latest/meta-data/",
    ] {
        let resp = client
            .post(format!("http://127.0.0.1:{port}/v1/runs"))
            .json(&json!({"config": ok_yaml(&input, &output), "callback": { "url": url }}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 422, "{url}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuses_invalid_callback_transport_and_reserved_extra_field() {
    let port = free_port();
    spawn_server(port).await;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    let output = dir.path().join("out.jsonl");
    std::fs::write(&input, "id\n1\n").unwrap();
    let cfg = ok_yaml(&input, &output);
    let client = reqwest::Client::new();

    for (cb, needle) in [
        (json!({ "url": "file:///etc/passwd" }), "scheme"),
        (
            json!({ "url": "http://receiver.example/cb" }),
            "requires HTTPS",
        ),
        (
            json!({ "url": "https://x.example/h", "extra_fields": { "status": "ok" } }),
            "status",
        ),
    ] {
        let resp = client
            .post(format!("http://127.0.0.1:{port}/v1/runs"))
            .json(&json!({ "config": cfg, "callback": cb }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 422, "must be refused: {cb}");
        let err: Value = resp.json().await.unwrap();
        assert!(
            err.to_string().contains(needle),
            "error should mention `{needle}`: {err}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backfill_refuses_a_callback_rather_than_dropping_it() {
    let port = free_port();
    spawn_server(port).await;
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("out.jsonl");

    // Window-scoped source so the backfill gate itself passes.
    let cfg = format!(
        "version: 1\nname: bf\npipeline:\n  source: {{ type: csv, config: {{ path: \"./data-${{backfill.start}}.csv\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
        output.display()
    );

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/backfill"))
        .json(&json!({
            "config": cfg,
            "from": "2026-01-01",
            "to": "2026-01-04",
            "window": "1d",
            "callback": { "url": "https://caller.example/hook" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        422,
        "one POST /v1/backfill fans out into N runs, so a single callback is ambiguous"
    );
    let err: Value = resp.json().await.unwrap();
    let text = err.to_string();
    assert!(
        text.contains("callback") && text.contains("window unit"),
        "error should explain the fan-out: {err}"
    );
}

/// #789 SERVE-41: a callback is delivered to a DNS name through the
/// resolved (and checked) address, and a redirect is not followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callbacks_resolve_names_and_never_follow_redirects() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/cb"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("location", format!("{}/elsewhere", receiver.uri())),
        )
        .mount(&receiver)
        .await;
    Mock::given(method("POST"))
        .and(path("/elsewhere"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver)
        .await;
    Mock::given(method("POST"))
        .and(path("/by-name"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;
    let port = free_port();
    spawn_server(port).await;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    std::fs::write(&input, "id,name\n1,alice\n").unwrap();
    let client = reqwest::Client::new();
    let by_name = receiver.uri().replace("127.0.0.1", "localhost");
    for (url, out) in [
        (format!("{}/cb", receiver.uri()), "o1.jsonl"),
        (format!("{by_name}/by-name"), "o2.jsonl"),
    ] {
        let resp = client
            .post(format!("http://127.0.0.1:{port}/v1/runs"))
            .json(&json!({
                "config": ok_yaml(&input, &dir.path().join(out)),
                "callback": { "url": url }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 202);
    }
    for _ in 0..200 {
        let reqs = receiver.received_requests().await.unwrap_or_default();
        if reqs.iter().any(|r| r.url.path() == "/by-name")
            && reqs.iter().any(|r| r.url.path() == "/cb")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let reqs = receiver.received_requests().await.unwrap_or_default();
    assert!(
        reqs.iter().any(|r| r.url.path() == "/by-name"),
        "delivered by name"
    );
    receiver.verify().await;
}

#[cfg(feature = "serve-history-sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_history_refuses_callback_headers() {
    let port = free_port();
    let dir = tempfile::tempdir().unwrap();
    let mut args = args_on(port);
    args.history = Some(format!("sqlite:{}", dir.path().join("h.db").display()));
    let mut config = ServeConfig::from_args(args).unwrap();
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
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let input = dir.path().join("in.csv");
    let output = dir.path().join("out.jsonl");
    std::fs::write(&input, "id\n1\n").unwrap();
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/runs"))
        .json(&json!({
            "config": ok_yaml(&input, &output),
            "callback": {
                "url": "https://caller.example/hook",
                "headers": { "authorization": "Bearer t" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 422);
    let err: Value = resp.json().await.unwrap();
    assert!(err.to_string().contains("persistent run history"), "{err}");
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/runs"))
        .json(&json!({
            "config": ok_yaml(&input, &output),
            "require_approval": true,
            "callback": {
                "url": "https://caller.example/hook",
                "headers": { "authorization": "Bearer t" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 422, "a change request is stored too");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_callback_retries_with_the_same_key_and_reports_delivery() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let receiver = MockServer::start().await;
    let attempts = AtomicUsize::new(0);
    Mock::given(method("POST"))
        .and(path("/cb"))
        .respond_with(move |_: &wiremock::Request| {
            let status = if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                503
            } else {
                200
            };
            ResponseTemplate::new(status)
        })
        .expect(2)
        .mount(&receiver)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    let output = dir.path().join("out.jsonl");
    std::fs::write(&input, "id\n1\n").unwrap();
    let port = free_port();
    let mut args = args_on(port);
    args.history = Some(format!(
        "sqlite:{}",
        dir.path().join("history.db").display()
    ));
    start_server(args).await;

    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}/v1/runs");
    let submitted: Value = client
        .post(&base)
        .json(&json!({
            "config": ok_yaml(&input, &output),
            "callback": {"url": format!("{}/cb", receiver.uri())},
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = submitted["run_id"].as_str().unwrap();
    let mut detail = Value::Null;
    for _ in 0..300 {
        detail = client
            .get(format!("{base}/{run_id}"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if detail["callback_delivery"]["state"] == "delivered" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(detail["status"], "completed", "{detail}");
    assert_eq!(
        detail["callback_delivery"]["state"], "delivered",
        "{detail}"
    );
    assert_eq!(detail["callback_delivery"]["attempts"], 2, "{detail}");
    let requests = receiver.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert_eq!(
            request.headers["idempotency-key"],
            format!("faucet-run-completion:{run_id}")
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap()["run_id"],
            run_id
        );
    }
    assert_eq!(requests[0].body, requests[1].body);

    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        dir.path().join("history.db").display()
    ))
    .await
    .unwrap();
    sqlx::query("DROP TABLE faucet_serve_completion_callbacks")
        .execute(&pool)
        .await
        .unwrap();
    let after: Value = client
        .get(format!("{base}/{run_id}"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after["status"], "completed", "{after}");
    assert!(after.get("callback_delivery").is_none(), "{after}");
}

/// #1190 SERVE-CORE-L9: the completion callback is part of an idempotency
/// key's identity. The same key with the same callback (or none) replays; the
/// same key with another destination is a 409, not a silent replay that drops
/// the new destination.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_callback_under_one_idempotency_key_is_a_conflict() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;
    let port = free_port();
    spawn_server(port).await;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    let output = dir.path().join("out.jsonl");
    std::fs::write(&input, "id\n1\n").unwrap();
    let client = reqwest::Client::new();
    let submit = |key: &'static str, callback: Option<Value>| {
        let mut body = json!({"config": ok_yaml(&input, &output), "idempotency_key": key});
        if let Some(cb) = callback {
            body["callback"] = cb;
        }
        let client = client.clone();
        async move {
            client
                .post(format!("http://127.0.0.1:{port}/v1/runs"))
                .json(&body)
                .send()
                .await
                .unwrap()
        }
    };
    let cb = |path: &str| json!({"url": format!("{}/{path}", receiver.uri())});

    let first = submit("k-cb", Some(cb("a"))).await;
    assert_eq!(first.status(), 202);
    let first: Value = first.json().await.unwrap();
    let same = submit("k-cb", Some(cb("a"))).await;
    assert!(same.status().is_success(), "{}", same.status());
    let same: Value = same.json().await.unwrap();
    assert_eq!(same["run_id"], first["run_id"], "the same request replays");
    let other = submit("k-cb", Some(cb("b"))).await;
    assert_eq!(other.status(), 409, "another callback is another request");
    let dropped = submit("k-cb", None).await;
    assert_eq!(
        dropped.status(),
        409,
        "dropping the callback is another request"
    );

    let plain = submit("k-plain", None).await;
    assert_eq!(plain.status(), 202);
    let plain: Value = plain.json().await.unwrap();
    let again = submit("k-plain", None).await;
    let again: Value = again.json().await.unwrap();
    assert_eq!(again["run_id"], plain["run_id"]);
}

/// #1190 SERVE-CORE-L16: a completion callback to a receiver that hangs is
/// delivered off the run's task, so with one execution slot the next run
/// starts as soon as the first finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hanging_callback_receiver_does_not_hold_the_execution_slot() {
    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
        .mount(&receiver)
        .await;
    let port = free_port();
    let mut args = args_on(port);
    args.max_concurrent_runs = Some(1);
    start_server(args).await;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.csv");
    std::fs::write(&input, "id\n1\n").unwrap();
    let client = reqwest::Client::new();
    let mut ids = Vec::new();
    for i in 0..2 {
        let output = dir.path().join(format!("out-{i}.jsonl"));
        let r: Value = client
            .post(format!("http://127.0.0.1:{port}/v1/runs"))
            .json(&json!({
                "config": ok_yaml(&input, &output),
                "callback": {"url": format!("{}/cb", receiver.uri())}
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        ids.push(r["run_id"].as_str().unwrap().to_string());
    }
    let started = std::time::Instant::now();
    for id in &ids {
        loop {
            let rec: Value = client
                .get(format!("http://127.0.0.1:{port}/v1/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if rec["status"] == "completed" {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "run {id} still {} after 10 s behind a hanging callback",
                rec["status"]
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
