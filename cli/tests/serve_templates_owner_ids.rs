//! Owner-scoped template ids (`acme/billing`, #682) over HTTP: the `/` in an id
//! is percent-encoded into one path segment (`/v1/templates/acme%2Fbilling`),
//! which every per-template route accepts; the raw two-segment form is not a
//! template route.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
#![cfg(feature = "templates")]

use std::time::Duration;

use faucet_cli::cli::ServeArgs;
use faucet_cli::serve::config::ServeConfig;
use serde_json::{Value, json};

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

async fn start(port: u16) -> (reqwest::Client, String) {
    let mut config = ServeConfig::from_args(args(port)).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let mut up = false;
    for _ in 0..400 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(up, "server did not come up");
    (client, base)
}

fn source(dir: &std::path::Path) -> String {
    std::fs::write(dir.join("invoices.csv"), "id,total\n1,10\n").unwrap();
    format!(
        "kind: source-template\nname: billing\nowner: acme\ndescription: Acme billing exports\nparams:\n  data_dir: {{ type: string, default: {} }}\nsource:\n  type: csv\n  config:\n    path: \"${{param.data_dir}}/invoices.csv\"\nstreams:\n  - name: invoices\n    write: [append]\ntests:\n  sink: faucet-hq/files\n  sink_select: newest\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        dir.display()
    )
}

fn sink(dir: &std::path::Path) -> String {
    format!(
        "kind: sink-template\nname: files\nowner: faucet-hq\ndescription: Local JSON Lines\nparams:\n  out_dir: {{ type: string, default: {} }}\nsink:\n  type: jsonl\n  config: {{}}\nper_stream:\n  path: \"${{param.out_dir}}/${{owner}}/${{source}}/${{stream}}.jsonl\"\ntests:\n  source: acme/billing\n  source_select: newest\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        dir.display()
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn owner_ids_are_addressed_as_one_percent_encoded_segment() {
    let dir = tempfile::tempdir().unwrap();
    let (client, base) = start(free_port()).await;
    for body in [source(dir.path()), sink(dir.path())] {
        let r = client
            .post(format!("{base}/v1/templates"))
            .json(&json!({ "config": body }))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "{}", r.text().await.unwrap());
    }
    // Each one's tests compose with the other, so test again now both are
    // registered, then launch (#856).
    for id in ["acme%2Fbilling", "faucet-hq%2Ffiles"] {
        for (path, body) in [
            (
                format!("{base}/v1/templates/{id}/versions/1/test"),
                json!({}),
            ),
            (
                format!("{base}/v1/templates/{id}/launch"),
                json!({ "version": 1 }),
            ),
        ] {
            let r = client.post(path).json(&body).send().await.unwrap();
            assert!(r.status().is_success(), "{}", r.text().await.unwrap());
        }
    }

    let got: Value = client
        .get(format!("{base}/v1/templates/acme%2Fbilling"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(got["id"], "acme/billing");

    let r = client
        .post(format!("{base}/v1/templates/acme%2Fbilling/runs"))
        .json(&json!({ "sink": "faucet-hq/files" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 202, "{}", r.text().await.unwrap());
    let run: Value = r.json().await.unwrap();
    assert_eq!(run["template_id"], "acme/billing");
    assert_eq!(run["sink_template"], "faucet-hq/files");

    // The unencoded form is two path segments, so it names no template route.
    let raw = client
        .get(format!("{base}/v1/templates/acme/billing"))
        .send()
        .await
        .unwrap();
    assert!(!raw.status().is_success(), "{}", raw.status());
}

/// A community template (a synced version of an owner no origin vouches for)
/// that names a local path is refused when triggered, even if it was synced
/// before the rule: 403 naming the class of resource, never its value.
#[cfg(all(
    feature = "serve-history-sqlite",
    feature = "source-csv",
    feature = "sink-stdout"
))]
#[tokio::test(flavor = "multi_thread")]
async fn a_synced_community_template_that_reads_this_machine_is_refused() {
    use faucet_cli::serve::history::RunHistory;
    use faucet_cli::serve::history::templates::{TemplateDraft, TemplateId};
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("h.db");
    let url = format!("sqlite:{}", db.display());
    {
        let h = faucet_cli::serve::history::sqlite::SqliteHistory::connect(
            &url,
            Duration::from_secs(60),
            Duration::from_secs(30),
            "seed".into(),
        )
        .await
        .unwrap();
        let body = "version: 1\nname: local\npipeline:\n  source: {type: csv, config: {path: \"/etc/hosts\"}}\n  sink: {type: stdout, config: {}}\n";
        h.template_register(&TemplateDraft {
            id: TemplateId::parse("beta/local").unwrap(),
            name: Some("local".into()),
            description: None,
            body: body.into(),
            format: faucet_cli::serve::load::ConfigFormat::Yaml,
            params: Default::default(),
            created_by: Some("sync:gone".into()),
            kind: faucet_cli::hub::TemplateKind::Pipeline,
        })
        .await
        .unwrap();
    }
    let port = free_port();
    let mut a = args(port);
    a.history = Some(url);
    let mut config = ServeConfig::from_args(a).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    for _ in 0..400 {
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
        .post(format!("{base}/v1/templates/beta%2Flocal/runs"))
        .json(&json!({ "version": 1, "allow_untested": true }))
        .send()
        .await
        .unwrap();
    let status = r.status().as_u16();
    let text = r.text().await.unwrap();
    assert_eq!(status, 403, "{text}");
    assert!(
        text.contains("community template") && text.contains("local path"),
        "{text}"
    );
    assert!(!text.contains("/etc/hosts"), "value-free: {text}");
}
