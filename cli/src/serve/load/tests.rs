#![allow(unsafe_code)] // tests set process environment variables
use super::*;

/// A caller-supplied fragment (an inline overlay) is screened like a
/// submitted config: references, subprocess connectors, paths and URLs.
#[test]
fn a_caller_fragment_is_screened_like_a_submitted_config() {
    let root = tempfile::tempdir().unwrap();
    let args = crate::cli::ReferenceArgs {
        allow_path_root: vec![root.path().to_path_buf()],
        allow_env: vec!["FAUCET_FRAGMENT_OK".into()],
        ..Default::default()
    };
    let refs = crate::serve::references::ServeReferencePolicy::from_args(&args).unwrap();
    let caller = refs.for_origin(
        BodyOrigin::Caller {
            allow_subprocess: false,
        },
        None,
    );
    let inside = root.path().join("state").display().to_string();
    let ok = serde_json::json!({
        "execution": { "max_concurrent": 1 },
        "state": { "type": "file", "config": { "path": inside } },
        "notifications": [{ "channel": { "type": "webhook", "config": {
            "url": "https://hooks.example/${env:FAUCET_FRAGMENT_OK}" } } }],
        "dlq": { "sink": { "type": "jsonl", "config": { "path": format!("{inside}/dlq.jsonl") } } },
    });
    screen_caller_fragment(&ok, &caller).expect("an allowed fragment passes");

    let forbidden = |doc: Value, needle: &str| {
        let err = screen_caller_fragment(&doc, &caller).unwrap_err();
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains(needle)),
            "{needle}: {err:?}"
        );
    };
    forbidden(
        serde_json::json!({ "state": { "type": "file", "config": { "path": "/proc/self" } } }),
        "/proc/self",
    );
    forbidden(
        serde_json::json!({ "dlq": { "sink": { "type": "jsonl", "config": {
                "path": "/var/faucet-elsewhere/dlq.jsonl" } } } }),
        "faucet-elsewhere",
    );
    forbidden(
        serde_json::json!({ "sla": { "note": "${file:/etc/hostname}" } }),
        "/etc/hostname",
    );
    forbidden(
        serde_json::json!({ "x": "http://169.254.169.254/latest" }),
        "metadata",
    );
    forbidden(
        serde_json::json!({ "x": "https://${env:FAUCET_FRAGMENT_OK}/hook" }),
        "may not come from a token",
    );
    // A value bound after screening (params, vars, row tokens) is refused
    // wherever it appears; the clock tokens stay usable.
    forbidden(
        serde_json::json!({ "notifications": [{ "channel": { "type": "webhook",
                "config": { "url": "${param.api_root}" } } }] }),
        "${param.api_root}",
    );
    forbidden(
        serde_json::json!({ "state": { "type": "postgres", "config": { "url": "${vars.db}" } } }),
        "${vars.db}",
    );
    screen_caller_fragment(
        &serde_json::json!({ "state": { "type": "file", "config": {
                "path": format!("{inside}/${{now.date}}") } } }),
        &caller,
    )
    .expect("a clock token is not a bound value");
    let err = screen_caller_fragment(
        &serde_json::json!({ "dlq": { "sink": { "type": "singer", "config": {} } } }),
        &caller,
    )
    .unwrap_err();
    assert!(matches!(err, ServeError::Unprocessable { .. }), "{err:?}");
    // Open (operator) policy still refuses the system trees.
    assert!(
        screen_caller_fragment(
            &serde_json::json!({ "state": { "type": "file", "config": { "path": "/sys/x" } } }),
            &ReferencePolicy::open()
        )
        .is_err()
    );
    assert!(!is_absolute_url("://x"));
    assert!(!is_absolute_url("1http://x"));
    assert!(!is_absolute_url("a b://x"));
    assert!(is_absolute_url("postgres+ssl://h/db"));
}

/// A path a request names directly (a DLQ location) is held to the
/// caller policy, the system trees and a tenant's root.
#[test]
fn a_request_path_is_screened_like_a_connector_path() {
    let base = tempfile::tempdir().unwrap();
    let tenants = base.path().join("tenants");
    std::fs::create_dir_all(tenants.join("acme")).unwrap();
    std::fs::create_dir_all(tenants.join("other")).unwrap();
    let args = crate::cli::ReferenceArgs {
        allow_path_root: vec![base.path().to_path_buf()],
        tenant_path_root: Some(tenants.clone()),
        ..Default::default()
    };
    let refs = crate::serve::references::ServeReferencePolicy::from_args(&args).unwrap();
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let acme = refs.for_origin(caller, Some("acme"));
    let own = tenants.join("acme/dlq.jsonl").display().to_string();
    let theirs = tenants.join("other/dlq.jsonl").display().to_string();
    assert!(refuse_request_path_with("from", &own, true, true, &acme).is_ok());
    let err = refuse_request_path_with("from", &theirs, false, true, &acme).unwrap_err();
    assert!(
        matches!(&err, ServeError::Forbidden(m) if m.contains("`from`") && m.contains("--tenant-path-root")),
        "{err:?}"
    );
    let open = ReferencePolicy::open();
    for bad in ["/proc/self/environ", "/sys/kernel", "/dev/sda"] {
        let err = refuse_request_path_with("location", bad, false, false, &open).unwrap_err();
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains("system tree")),
            "{bad}"
        );
    }
    let operator = refs.for_origin(caller, None);
    let outside = "/var/tmp-faucet-not-a-root/dlq.jsonl";
    let err = refuse_request_path_with("location", outside, true, false, &operator).unwrap_err();
    assert!(
        matches!(&err, ServeError::Forbidden(m) if m.contains("--allow-path-root") && !m.contains("tenant")),
        "{err:?}"
    );
    assert!(refuse_request_path("location", "/etc/shadow", true, None).is_err());
}

/// The sandbox switches come from the connector's schema (#876).
#[cfg(all(feature = "source-sqlite", feature = "sink-sqlite"))]
#[test]
fn sandboxed_kinds_are_read_from_the_schema() {
    assert_eq!(&*sandbox_fields(true, "sqlite"), &["sandbox".to_string()]);
    assert!(source_is_sandboxed("sqlite"));
    assert!(
        !sink_is_sandboxed("sqlite"),
        "the sqlite sink runs no caller SQL"
    );
    assert!(!source_is_sandboxed("no-such-kind"));
    let mut cfg = json!({});
    force_override_value(&mut cfg);
    assert!(cfg.as_object().unwrap().is_empty());
}

fn force_override_value(cfg: &mut Value) {
    let mut opt = Some(cfg.clone());
    force_override(&mut opt, true, "no-such-kind", Switch::Sandbox);
    *cfg = opt.unwrap();
    let mut none = None;
    force_override(&mut none, true, "no-such-kind", Switch::Sandbox);
    assert!(none.is_none(), "an unconfined kind gets no override block");
}

#[cfg(all(
    feature = "source-duckdb",
    feature = "sink-duckdb",
    feature = "source-sqlite"
))]
#[test]
fn every_sql_connector_position_is_sandboxed() {
    let doc = json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "duckdb", "config": { "database": ":memory:", "query": "SELECT 1", "sandbox": false } },
            "sources": {
                "lite": { "type": "sqlite", "config": { "database_url": "sqlite::memory:", "query": "SELECT 1" } },
                "csv": { "type": "csv", "config": { "path": "a.csv" } }
            },
            "sink": { "type": "duckdb", "config": { "database": ":memory:", "table_name": "t" } },
            "sinks": { "lite": { "type": "sqlite", "config": { "database_url": "sqlite::memory:", "table": "t" } } },
            "dlq": { "sink": { "type": "duckdb", "config": { "database": ":memory:", "table_name": "d" } } }
        },
        "matrix": [
            { "id": "a", "source": { "ref": "lite", "config": { "sandbox": false } } },
            { "id": "b", "source": { "ref": "csv" }, "sink": { "type": "duckdb", "config": { "database": ":memory:", "table_name": "u" } },
              "dlq": { "sink": { "type": "duckdb", "config": { "database": ":memory:", "table_name": "e" } } } },
            { "id": "c", "source": { "ref": "csv" }, "sink": { "ref": "lite" } }
        ]
    });
    let mut cfg = PipelineConfig::from_value(doc).unwrap();
    confine_sql(&mut cfg);
    let on = |v: &Value| v.get("sandbox") == Some(&Value::Bool(true));
    let p = &cfg.pipeline;
    assert!(on(&p.source.as_ref().unwrap().config));
    assert!(on(&p.sources["lite"].config));
    assert!(!on(&p.sources["csv"].config));
    assert!(on(&p.sink.as_ref().unwrap().config));
    assert!(
        !on(&p.sinks["lite"].config),
        "the sqlite sink runs no caller SQL"
    );
    assert!(on(&p.dlq.as_ref().unwrap().sink.config));
    assert!(on(cfg.matrix[0]
        .source
        .as_ref()
        .unwrap()
        .config
        .as_ref()
        .unwrap()));
    assert!(on(cfg.matrix[1]
        .sink
        .as_ref()
        .unwrap()
        .config
        .as_ref()
        .unwrap()));
    assert!(on(&cfg.matrix[1]
        .dlq
        .as_ref()
        .unwrap()
        .as_ref()
        .unwrap()
        .sink
        .config));
    assert!(cfg.matrix[2].sink.as_ref().unwrap().config.is_none());

    let mut nodes = expand(&cfg).unwrap();
    for n in &mut nodes {
        if let Some(m) = n.source.config.as_object_mut() {
            m.insert("sandbox".into(), Value::Bool(false));
        }
    }
    confine_sql_nodes(&mut nodes);
    let a = nodes.iter().find(|n| n.id == "a").unwrap();
    assert!(on(&a.source.config));
    let b = nodes.iter().find(|n| n.id == "b").unwrap();
    assert!(!on(&b.source.config));
    assert!(on(&b.sink.config));
    assert!(on(&b.dlq.as_ref().unwrap().sink.config));
}

#[cfg(all(
    feature = "source-duckdb",
    feature = "sink-duckdb",
    feature = "source-sqlite"
))]
#[test]
fn topology_nodes_fan_out_sources_and_the_mirror_snapshot_are_sandboxed() {
    let topo = json!({
        "version": 1,
        "pipeline": {
            "sources": { "d": { "type": "duckdb", "config": { "database": ":memory:", "query": "SELECT 1" } } },
            "sinks": { "default": { "type": "duckdb", "config": { "database": ":memory:", "table_name": "t" } } },
            "nodes": {
                "src": { "kind": "source", "ref": "d", "config": { "sandbox": false } },
                "lite": { "kind": "source", "type": "sqlite", "config": { "database_url": "sqlite::memory:", "query": "SELECT 1" } },
                "csv": { "kind": "source", "type": "csv", "config": { "path": "a.csv" } },
                "out": { "kind": "sink" },
                "m": { "kind": "merge" }
            },
            "edges": []
        }
    });
    let mut cfg: PipelineConfig = serde_json::from_value(topo).unwrap();
    confine_sql(&mut cfg);
    let node_cfg = |id: &str| match &cfg.pipeline.nodes[id] {
        crate::config::NodeSpec::Source { config, .. }
        | crate::config::NodeSpec::Sink { config, .. } => config.clone(),
        _ => None,
    };
    let on =
        |v: Option<Value>| v.and_then(|v| v.get("sandbox").cloned()) == Some(Value::Bool(true));
    assert!(on(node_cfg("src")));
    assert!(on(node_cfg("lite")));
    assert!(!on(node_cfg("csv")));
    assert!(on(node_cfg("out")));

    let fan = json!({
        "version": 1,
        "pipeline": {
            "sources": { "lite": { "type": "sqlite", "config": { "database_url": "sqlite::memory:", "query": "SELECT 1" } } },
            "sink": { "type": "jsonl", "config": { "path": "o.jsonl" } }
        },
        "matrix": [ { "id": "r", "source": { "ref": "lite" },
            "fan_out": { "source": { "type": "sqlite", "config": { "database_url": "sqlite::memory:", "query": "SELECT 1 AS id" } }, "select": "$.id", "as": "id" } } ]
    });
    let mut cfg: PipelineConfig = serde_json::from_value(fan).unwrap();
    confine_sql(&mut cfg);
    let d = cfg.matrix[0].discover.as_ref().unwrap();
    assert_eq!(d.source.config.as_ref().unwrap()["sandbox"], true);

    let mirror = json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "postgres-cdc", "config": {} },
            "sink": { "type": "jsonl", "config": { "path": "o.jsonl" } }
        },
        "mirror": { "mode": "snapshot_then_cdc",
            "snapshot": { "source": { "type": "sqlite", "config": { "database_url": "sqlite::memory:", "query": "SELECT 1" } } } }
    });
    let mut cfg: PipelineConfig = serde_json::from_value(mirror).unwrap();
    confine_sql(&mut cfg);
    assert_eq!(
        cfg.replication.as_ref().unwrap().snapshot.source.config["sandbox"],
        true
    );
}

#[test]
fn only_a_server_file_keeps_host_access() {
    assert!(BodyOrigin::Trusted.confines_sql());
    assert!(
        BodyOrigin::Caller {
            allow_subprocess: true
        }
        .confines_sql()
    );
    assert!(!BodyOrigin::ServerFile.confines_sql());
}

#[cfg(all(
    feature = "source-duckdb",
    feature = "sink-duckdb",
    feature = "source-sqlite"
))]
#[tokio::test]
async fn a_loaded_submission_is_sandboxed_unless_it_came_from_a_server_file() {
    let body = json!({
            "version": 1,
            "pipeline": {
                "source": { "type": "duckdb", "config": { "database": ":memory:", "query": "SELECT 1", "sandbox": false } },
                "sink": { "type": "jsonl", "config": { "path": "o.jsonl" } }
            }
        })
        .to_string();
    let caller = load_submission(&body, ConfigFormat::Json, None, None, BodyOrigin::Trusted)
        .await
        .unwrap();
    assert_eq!(caller.nodes[0].source.config["sandbox"], true);
    let file = load_submission(
        &body,
        ConfigFormat::Json,
        None,
        None,
        BodyOrigin::ServerFile,
    )
    .await
    .unwrap();
    assert_eq!(file.nodes[0].source.config["sandbox"], false);
}

/// Sink and DLQ attributes in a caller's body are not trusted for policy; a
/// trusted body is, except a sink whose subtree holds a caller-chosen value;
/// `--policy-trust-caller-attributes` trusts them all.
#[tokio::test]
async fn sink_attributes_are_trusted_only_where_the_operator_wrote_them() {
    let body = json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": "in.csv" } },
            "sinks": {
                "eu": { "type": "jsonl", "config": { "path": "eu.jsonl" }, "attributes": { "residency": "eu" } },
                "us": { "type": "jsonl", "config": { "path": "us.jsonl" }, "attributes": { "residency": "us" } }
            },
            "dlq": { "sink": { "type": "jsonl", "config": { "path": "dlq.jsonl" } } }
        },
        "matrix": [
            { "id": "a", "sink": { "ref": "eu" } },
            { "id": "b", "sink": { "ref": "us" } }
        ]
    })
    .to_string();
    let refs = crate::serve::references::ServeReferencePolicy::default();
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let loaded = load_submission_with(&body, ConfigFormat::Json, None, None, caller, None, &refs)
        .await
        .unwrap();
    assert_eq!(
        loaded.cfg.attribute_trust,
        crate::config::AttributeTrust::Untrusted
    );
    assert!(
        loaded
            .nodes
            .iter()
            .all(|n| !n.sink_attested && !n.dlq_attested)
    );

    let trusted = load_submission_with(
        &body,
        ConfigFormat::Json,
        None,
        None,
        BodyOrigin::Trusted,
        None,
        &refs,
    )
    .await
    .unwrap();
    assert!(
        trusted
            .nodes
            .iter()
            .all(|n| n.sink_attested && n.dlq_attested)
    );

    let mut fields = crate::params::CallerFields::default();
    fields.insert("/pipeline/sinks/us/config/path", "path");
    let template = load_submission_inputs(
        &body,
        ConfigFormat::Json,
        None,
        None,
        BodyOrigin::Trusted,
        None,
        &refs,
        Some(CallerParams {
            fields: &fields,
            origin: caller,
        }),
    )
    .await
    .unwrap();
    let by_id = |id: &str| template.nodes.iter().find(|n| n.id == id).unwrap();
    assert!(
        by_id("a").sink_attested,
        "the caller chose nothing under `eu`"
    );
    assert!(!by_id("b").sink_attested, "the caller chose `us`'s path");
    assert!(by_id("b").dlq_attested);

    let open =
        crate::serve::references::ServeReferencePolicy::from_args(&crate::cli::ReferenceArgs {
            policy_trust_caller_attributes: true,
            ..Default::default()
        })
        .unwrap();
    assert!(open.trusts_caller_attributes());
    let loaded = load_submission_with(&body, ConfigFormat::Json, None, None, caller, None, &open)
        .await
        .unwrap();
    assert!(
        loaded
            .nodes
            .iter()
            .all(|n| n.sink_attested && n.dlq_attested)
    );
}

#[test]
fn a_path_that_normalizes_into_proc_is_protected() {
    assert!(file_is_protected("/proc/self/environ"));
    assert!(file_is_protected("/tmp/../proc/self/environ"));
    assert!(file_is_protected("/nonexistent/./../proc/1/environ"));
    assert_eq!(
        lexical_normalize(std::path::Path::new("/a/./b/../c")),
        std::path::PathBuf::from("/a/c")
    );
}
use serde_json::json;

fn base() -> Value {
    json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": "DEFAULT.csv" } },
            "sink": { "type": "jsonl", "config": { "path": "out.jsonl" } }
        }
    })
}

#[tokio::test]
async fn submitted_overrides_default() {
    let body = r#"{ "pipeline": { "source": { "config": { "path": "OVERRIDE.csv" } } } }"#;
    let loaded = load_submission(
        body,
        ConfigFormat::Json,
        Some(&base()),
        None,
        BodyOrigin::Trusted,
    )
    .await
    .unwrap();
    // The override wins; the default sink survives the merge.
    let node = &loaded.nodes[0];
    assert_eq!(node.source.config["path"], "OVERRIDE.csv");
    assert_eq!(node.sink.config["path"], "out.jsonl");
}

#[tokio::test]
async fn missing_version_without_base_is_unprocessable() {
    // version defaults to 1 via serde, so this exercises the expand/validation
    // failure path (pipeline with no source/sink). Accept either layer's error.
    let body = r#"{ "pipeline": {} }"#;
    let err = load_submission(body, ConfigFormat::Json, None, None, BodyOrigin::Trusted)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ServeError::Unprocessable { .. } | ServeError::BadConfig(_)
    ));
}

#[cfg(feature = "schedule")]
#[tokio::test]
async fn schedule_block_is_rejected() {
    let body = r#"
version: 1
pipeline:
  source: { type: csv, config: { path: x.csv } }
  sink: { type: jsonl, config: { path: out.jsonl } }
schedule:
  cron: "0 * * * *"
  timezone: UTC
"#;
    let err = load_submission(body, ConfigFormat::Yaml, None, None, BodyOrigin::Trusted)
        .await
        .unwrap_err();
    match err {
        ServeError::BadConfig(m) => assert!(m.contains("schedule:")),
        other => panic!("expected BadConfig, got {other:?}"),
    }
}

#[tokio::test]
async fn invalid_yaml_is_bad_config() {
    let err = load_submission("{[bad", ConfigFormat::Yaml, None, None, BodyOrigin::Trusted)
        .await
        .unwrap_err();
    assert!(matches!(err, ServeError::BadConfig(_)));
}

#[tokio::test]
async fn submitted_extends_is_rejected_with_composition_hint() {
    // Composition must NOT run for HTTP-submitted bodies — otherwise a client
    // could read arbitrary server files via `extends`. `deny_unknown_fields`
    // rejects the key during `from_value` (no I/O), and `friendly_parse_error`
    // attaches the composition hint.
    let body = "version: 1\nextends: /etc/passwd\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\n";
    let err = load_submission(body, ConfigFormat::Yaml, None, None, BodyOrigin::Trusted)
        .await
        .unwrap_err();
    // ServeError doesn't implement Display; pull the inner message directly.
    let msg = match &err {
        ServeError::Unprocessable { message, .. } => message.clone(),
        ServeError::BadConfig(m) => m.clone(),
        other => format!("{other:?}"),
    };
    // Assert the hint fired (not merely that serde named the field) so a
    // regression in `friendly_parse_error` is caught.
    assert!(
        msg.contains("composition"),
        "submitted extends must be rejected with the composition hint, got: {msg}"
    );
}

fn csv_body(path: &str) -> String {
    format!(
        "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: \"{path}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: out.jsonl }} }}\n"
    )
}

const SINGER: &str = "version: 1\npipeline:\n  source: { type: singer, config: { executable: /bin/sh, stream: x } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n";

fn message(e: &ServeError) -> String {
    e.api_error().error.message
}

#[test]
fn server_secret_references_are_found() {
    let doc = json!({
        "a": "${env:FAUCET_VAULT_KEY}",
        "b": ["x ${secret:FAUCET_SERVE_ADMIN_TOKEN} y"],
        "c": {"${file:/proc/1/environ}": "${file:/proc/self/cmdline}"},
        "ok": "${env:HOME} ${file:./data.csv} ${vault:kv/x} ${users.id}"
    });
    let refs = server_secret_refs(&doc);
    assert_eq!(refs.len(), 4, "{refs:?}");
    assert!(refs.iter().all(|r| !r.contains("HOME")));

    protect_env("FAUCET_LOAD_TEST_PRINCIPAL");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("tok");
    std::fs::write(&file, "x").unwrap();
    protect_file(&file);
    let doc = json!([
        "${env:FAUCET_LOAD_TEST_PRINCIPAL}",
        format!("${{file:{}}}", file.display()),
        format!("${{file:{}/./tok}}", dir.path().display()),
    ]);
    assert_eq!(server_secret_refs(&doc).len(), 3);
    assert!(refuse_server_secrets(&json!({"x": "${env:HOME}"})).is_ok());
    let err = refuse_server_secrets(&doc).unwrap_err();
    assert!(matches!(err, ServeError::Forbidden(_)));
}

#[test]
fn secret_manager_references_the_server_resolved_are_protected() {
    protect_secret_ref("vault", "secret/load-test#admin");
    let refs = server_secret_refs(&json!([
        "${vault:secret/load-test}",
        "${vault:secret/load-test#other}",
        "${aws-sm:secret/load-test}",
        "${vault:secret/load-test-2}",
    ]));
    assert_eq!(
        refs,
        vec![
            "${vault:secret/load-test}".to_string(),
            "${vault:secret/load-test#other}".to_string()
        ]
    );
}

#[test]
fn protect_input_covers_the_file_and_everything_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("providers.yaml");
    std::fs::write(&input, "x").unwrap();
    let read = dir.path().join("client-secret");
    protect_input(
        &input,
        &json!({"a": "${env:LOAD_TEST_INPUT_VAR}", "b": format!("${{file:{}}}", read.display()),
                    "c": "${gcp-sm:projects/p/secrets/load-test/versions/1}"}),
    );
    let refs = server_secret_refs(&json!([
        format!("${{file:{}}}", input.display()),
        format!("${{file:{}}}", read.display()),
        "${env:LOAD_TEST_INPUT_VAR}",
        "${secret:LOAD_TEST_INPUT_VAR}",
        "${gcp-sm:projects/p/secrets/load-test/versions/1}",
    ]));
    assert_eq!(refs.len(), 5, "{refs:?}");
    for name in [
        "FAUCET_SERVE_HISTORY",
        "FAUCET_VAULT_PREVIOUS_KEYS",
        "FAUCET_SNAPSHOT_KEY",
    ] {
        assert!(env_is_protected(name), "{name}");
    }
}

#[test]
fn sqlite_urls_name_their_file() {
    assert_eq!(
        sqlite_path("sqlite:/var/h.db").as_deref(),
        Some("/var/h.db")
    );
    assert_eq!(
        sqlite_path("sqlite:///var/h.db?mode=rwc").as_deref(),
        Some("/var/h.db")
    );
    assert_eq!(sqlite_path("sqlite::memory:"), None);
    assert_eq!(sqlite_path("postgres://x"), None);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("history.db");
    protect_sqlite_url(&format!("sqlite:{}", db.display()));
    assert!(file_is_protected(db.to_str().unwrap()));
    assert!(file_is_protected(&format!("{}-wal", db.display())));
}

fn read_protected(path: &str) -> bool {
    data_path_is_protected(path, Access::Read { recursive: false })
}

#[test]
fn local_paths_and_globs_that_reach_protected_files_are_found() {
    let dir = tempfile::tempdir().unwrap();
    let secrets = dir.path().join("etc");
    std::fs::create_dir(&secrets).unwrap();
    let auth = secrets.join("auth.yaml");
    std::fs::write(&auth, "x").unwrap();
    protect_file(&auth);
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    let d = dir.path().display();

    assert!(read_protected("/proc/self/environ"));
    assert!(read_protected("/sys/kernel"));
    assert!(read_protected("/dev/stdin"));
    assert!(!read_protected("/dev/null"));
    assert!(read_protected(&auth.display().to_string()));
    assert!(read_protected(&format!("{d}/data/../etc/auth.yaml")));
    assert!(
        read_protected(&format!("{d}/etc")),
        "a directory holding one"
    );
    assert!(read_protected(&format!("{d}/etc/*.yaml")));
    assert!(
        read_protected(&format!("{d}/*")),
        "a glob that recurses into it"
    );
    assert!(read_protected(&format!("{d}/data/*/../../etc/auth.yaml")));
    assert!(read_protected(&format!("{d}/etc/${{now.date}}.yaml")));
    assert!(!read_protected(&format!("{d}/data/in.csv")));
    assert!(!read_protected(&format!("{d}/data/*.csv")));
    assert!(!read_protected(&format!("{d}/etc/*.csv")));
    assert!(!read_protected(&format!(
        "{d}/data/dt=${{now.date}}/x.jsonl"
    )));

    assert_eq!(local_path("sqlite:/x.db").as_deref(), Some("/x.db"));
    assert_eq!(local_path("file:///x").as_deref(), Some("/x"));
    assert_eq!(local_path("file:./x").as_deref(), Some("./x"));
    assert_eq!(local_path("s3://b/k"), None);
    assert_eq!(local_path(":memory:"), None);
    assert_eq!(replace_tokens("a/${now.date}/b${x"), "a/*/b*");
}

#[test]
fn data_paths_are_checked_only_in_local_kinds_and_path_keys() {
    let doc = json!({
        "pipeline": {
            "source": {"type": "file", "config": {"path": "/proc/self/environ", "format": "raw_text"}},
            "sink": {"type": "rest", "config": {"path": "/proc/x"}},
            "sources": {"q": {"type": "duckdb", "config": {"database": "/dev/zero", "query": "/proc"}}}
        },
        "state": {"type": "file", "config": {"dir": "/sys/x"}},
        "lineage": {"transport": {"type": "file", "config": {"path": "out.jsonl"}}}
    });
    let found = server_data_paths(&doc, false);
    assert_eq!(found.len(), 3, "{found:?}");
    assert!(found.iter().all(|f| !f.contains("/proc/x")));

    let caller = json!({"type": "jsonl", "config": {"path": "out/${parent.name}.jsonl"}});
    assert_eq!(server_data_paths(&caller, true).len(), 1);
    assert!(server_data_paths(&caller, false).is_empty());
    let clock = json!({"type": "jsonl", "config": {"path": "out/${now.date}.jsonl"}});
    assert!(server_data_paths(&clock, true).is_empty());
}

#[test]
fn a_wildcard_in_any_segment_that_can_reach_a_system_tree_is_refused() {
    for glob in [
        "/p*/self/environ",
        "/*/self/environ",
        "/**/environ",
        "/[p]roc/self/environ",
        "/pro?/self/environ",
        "/[/x",
        "/${x}/self/environ",
    ] {
        assert!(read_protected(glob), "{glob}");
    }
    assert!(segments_can_reach(&["**", "x"], &["proc"]));
    assert!(segments_can_reach(&["proc"], &["proc"]));
    assert!(!segments_can_reach(&[], &["proc"]));
    assert!(!segments_can_reach(&["data", "*"], &["proc"]));
    assert!(!pattern_can_reach_system_dir("/data/*/x.csv"));
    assert!(!read_protected("/no-such-faucet-dir/*/x.csv"));
}

#[cfg(unix)]
#[test]
fn a_glob_match_that_is_a_symlink_into_a_system_tree_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("/dev/zero", dir.path().join("link")).unwrap();
    std::fs::write(dir.path().join("plain.csv"), "a\n").unwrap();
    let d = dir.path().display();
    assert!(read_protected(&format!("{d}/l*")));
    assert!(!read_protected(&format!("{d}/*.csv")));
    assert!(
        !data_path_is_protected(&format!("{d}/l*"), Access::Write),
        "a sink path is never expanded"
    );
}

#[test]
fn writing_beside_a_protected_file_is_allowed_but_reading_it_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let deep = dir.path().join("a").join("b");
    std::fs::create_dir_all(&deep).unwrap();
    let db = deep.join("history.db");
    std::fs::write(&db, "x").unwrap();
    protect_file(&db);
    let d = dir.path().display();
    let b = deep.display();
    let write = |p: &str| data_path_is_protected(p, Access::Write);
    assert!(write(&db.display().to_string()));
    assert!(
        write(&format!("{b}/{{part}}.db")),
        "a template that can name it"
    );
    assert!(!write(&b.to_string()), "a state store directory holding it");
    assert!(!write(&format!("{b}/out.jsonl")));
    assert!(read_protected(&b.to_string()), "a listing of its directory");
    assert!(!read_protected(&format!("{d}/a")), "a listing one level up");
    assert!(data_path_is_protected(
        &format!("{d}/a"),
        Access::Read { recursive: true }
    ));
    assert_eq!(replace_templates("x/{part}/y{z"), "x/*/y*");

    let state = json!({"pipeline": {"state": {"type": "file", "config": {"path": b.to_string()}}}});
    assert!(server_data_paths(&state, true).is_empty());
    let recursive = json!({"pipeline": {"source": {"type": "file", "config": {"path": format!("{d}/a"), "recursive": true}}}});
    assert_eq!(server_data_paths(&recursive, true).len(), 1);
    let node = json!({"pipeline": {"nodes": {"out": {"kind": "sink", "type": "file", "config": {"path": b.to_string()}}}}});
    assert!(server_data_paths(&node, true).is_empty());
}

#[test]
fn sql_transform_relations_are_path_checked() {
    let doc = json!({"pipeline": {"transforms": [{"type": "sql", "config": {
    "query": "SELECT * FROM batch, env",
    "relations": [
        {"name": "env", "source": {"type": "csv", "path": "/proc/self/environ", "has_header": false}},
        {"name": "j", "source": {"type": "jsonl", "path": "/sys/x"}},
        {"name": "v", "source": {"type": "values", "columns": ["a"], "rows": [[1]]}}
    ]}}]}});
    let found = server_data_paths(&doc, true);
    assert_eq!(found, vec!["/proc/self/environ", "/sys/x"]);
}

fn cfg_of(yaml: &str) -> PipelineConfig {
    PipelineConfig::from_value(crate::yaml::from_str(yaml).unwrap()).unwrap()
}

#[test]
fn template_overrides_without_a_type_are_checked_against_the_template_kind() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let topology = cfg_of(
        "version: 1\npipeline:\n  sources:\n    x: { type: csv, config: { path: in.csv } }\n  sinks:\n    o: { type: jsonl, config: { path: out.jsonl } }\n  nodes:\n    src: { kind: source, ref: x, config: { path: /proc/self/environ } }\n    out: { kind: sink, ref: o }\n  edges:\n    - [src, out]\n",
    );
    let err = refuse_server_paths(&topology, &[], caller).unwrap_err();
    assert!(message(&err).contains("/proc/self/environ"), "{err:?}");

    let fan_out = cfg_of(
        "version: 1\npipeline:\n  sources:\n    x: { type: csv, config: { path: in.csv } }\n  sink: { type: stdout, config: {} }\nmatrix:\n  - id: r\n    fan_out:\n      source: { ref: x, config: { path: /sys/kernel } }\n      select: \"$.id\"\n      as: v\n  - id: standalone\n    fan_out:\n      source: { type: file, config: { path: /dev/stdin } }\n      select: \"$.id\"\n      as: w\n",
    );
    let err = refuse_server_paths(&fan_out, &[], caller).unwrap_err();
    assert!(message(&err).contains("/sys/kernel"), "{err:?}");
    assert!(message(&err).contains("/dev/stdin"), "{err:?}");

    let retyped = cfg_of(
        "version: 1\npipeline:\n  sources:\n    x: { type: rest, config: { path: /proc/self/environ } }\n  sink: { type: stdout, config: {} }\nmatrix:\n  - id: r\n    source: { ref: x, type: file }\n",
    );
    assert!(refuse_server_paths(&retyped, &[], caller).is_err());

    let sink = cfg_of(
        "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sinks:\n    o: { type: jsonl, config: { path: out.jsonl } }\nmatrix:\n  - id: r\n    sink: { ref: o, config: { path: /dev/stdout } }\n",
    );
    assert!(refuse_server_paths(&sink, &[], caller).is_err());

    let fine = cfg_of(
        "version: 1\npipeline:\n  sources:\n    x: { type: rest, config: { url: \"http://h\", path: /users } }\n  sink: { type: stdout, config: {} }\nmatrix:\n  - id: r\n    source: { ref: x, config: { path: \"/users/${now.date}\" } }\n  - id: missing\n    source: { ref: nope, config: { path: /proc/x } }\n",
    );
    assert!(refuse_server_paths(&fine, &[], caller).is_ok());
}

#[cfg(all(
    feature = "source-duckdb",
    feature = "sink-duckdb",
    feature = "source-sqlite"
))]
#[test]
fn bound_probes_and_the_verify_destination_are_sandboxed() {
    let mut cfg = cfg_of(
        "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: stdout, config: {} }\npartition:\n  kind: integer\n  from: 0\n  chunk_size: 10\n  bounds: inclusive\n  to: { from_source: { type: duckdb, config: { database: \":memory:\", query: \"SELECT 1 AS m\" } }, value_path: \"$.m\" }\nverify:\n  key: [id]\n  destination: { type: sqlite, config: { database: x.db, query: \"SELECT 1\" } }\nmatrix:\n  - id: r\n    partition:\n      kind: offset\n      chunk_size: 10\n      total: { from_source: { type: sqlite, config: { database: x.db, query: \"SELECT 1 AS n\" } }, value_path: \"$.n\" }\n  - id: plain\n    partition: { kind: integer, from: 0, to: 5, chunk_size: 1, bounds: inclusive }\n",
    );
    confine_sql(&mut cfg);
    let top = cfg.partition.as_mut().and_then(|p| p.probe_mut()).unwrap();
    assert_eq!(top.from_source.config["sandbox"], true);
    let row = cfg.matrix[0]
        .partition
        .as_mut()
        .and_then(|p| p.probe_mut())
        .unwrap();
    assert_eq!(row.from_source.config["sandbox"], true);
    assert!(
        cfg.matrix[1]
            .partition
            .as_mut()
            .unwrap()
            .probe_mut()
            .is_none()
    );
    let dest = cfg.verify.as_ref().unwrap().destination.as_ref().unwrap();
    assert_eq!(dest.config["sandbox"], true);
}

#[cfg(feature = "source-duckdb")]
#[test]
fn the_reconcile_count_probe_is_sandboxed() {
    let mut cfg = cfg_of(
        "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: stdout, config: {} }\nreconcile:\n  count: { type: duckdb, config: { database: \":memory:\", query: \"SELECT 1 AS n\" } }\n",
    );
    confine_sql(&mut cfg);
    assert_eq!(
        cfg.reconcile.as_ref().unwrap().count.config["sandbox"],
        true
    );
}

/// A transform that reads a file (`lookup`'s `jsonl`) is screened through
/// its schema's annotations like a connector.
#[tokio::test]
async fn a_lookup_transform_reading_outside_the_caller_roots_is_refused() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    for (path, protected) in [
        ("/var/faucet-not-a-root/ref.jsonl", false),
        ("/proc/self/environ", true),
    ] {
        let body = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: stdout, config: {{}} }}\n  transforms:\n    - {{ type: lookup, config: {{ jsonl: \"{path}\", on: {{ record: k, ref: k }}, add: {{ v: v }} }} }}\n"
        );
        let err = load_submission(&body, ConfigFormat::Yaml, None, None, caller)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains(path)
                    && (m.contains("system trees") == protected)),
            "{path}: {err:?}"
        );
    }
    let inside = std::env::temp_dir().join("faucet-lookup-ref.jsonl");
    let body = format!(
        "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: stdout, config: {{}} }}\n  transforms:\n    - {{ type: lookup, config: {{ jsonl: \"{}\", on: {{ record: k, ref: k }}, add: {{ v: v }} }} }}\n",
        inside.display()
    );
    let err = load_submission(&body, ConfigFormat::Yaml, None, None, caller).await;
    assert!(
        !matches!(err, Err(ServeError::Forbidden(_))),
        "a path under the caller roots passes the screen: {err:?}"
    );
}

/// A `wasm` transform's module path is screened like any other file a
/// caller's config names.
#[cfg(feature = "transform-wasm")]
#[tokio::test]
async fn a_wasm_module_outside_the_caller_roots_is_refused() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    for path in ["/var/faucet-not-a-root/t.wasm", "/proc/self/environ"] {
        let body = format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: stdout, config: {{}} }}\n  transforms:\n    - {{ type: wasm, config: {{ module: \"{path}\" }} }}\n"
        );
        let err = load_submission(&body, ConfigFormat::Yaml, None, None, caller)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains(path)),
            "{path}: {err:?}"
        );
    }
}

#[tokio::test]
async fn a_reconcile_probe_reading_a_protected_path_is_refused() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let body = "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: stdout, config: {} }\nreconcile:\n  count: { type: file, config: { path: /proc/self/environ, format: raw_text } }\n";
    let err = load_submission(body, ConfigFormat::Yaml, None, None, caller)
        .await
        .unwrap_err();
    assert!(matches!(err, ServeError::Forbidden(_)), "{err:?}");
}

#[tokio::test]
async fn a_probe_reading_a_protected_path_is_refused_before_it_runs() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let body = "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: stdout, config: {} }\npartition:\n  kind: integer\n  from: 0\n  chunk_size: 10\n  bounds: inclusive\n  to: { from_source: { type: file, config: { path: /proc/self/environ, format: raw_text } }, value_path: \"$.nope\" }\n";
    let err = load_submission(body, ConfigFormat::Yaml, None, None, caller)
        .await
        .unwrap_err();
    assert!(matches!(err, ServeError::Forbidden(_)), "{err:?}");
}

#[tokio::test]
async fn loading_refuses_local_paths_to_server_files_even_through_a_row_override() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let direct = "version: 1\npipeline:\n  source: { type: file, config: { path: /proc/self/environ, format: raw_text } }\n  sink: { type: stdout, config: {} }\n";
    let err = load_submission(direct, ConfigFormat::Yaml, None, None, caller)
        .await
        .unwrap_err();
    assert!(matches!(err, ServeError::Forbidden(_)), "{err:?}");
    assert!(message(&err).contains("/proc/self/environ"));

    let via_row = "version: 1\npipeline:\n  sources:\n    x: { type: csv, config: { path: in.csv } }\n  sink: { type: stdout, config: {} }\nmatrix:\n  - id: r\n    source: { ref: x, config: { path: /proc/self/environ } }\n";
    let err = load_submission(via_row, ConfigFormat::Yaml, None, None, caller)
        .await
        .unwrap_err();
    assert!(matches!(err, ServeError::Forbidden(_)), "{err:?}");
}

#[tokio::test]
async fn a_secret_reference_arriving_through_an_env_value_is_refused() {
    protect_secret_ref("vault", "secret/load-test-env");
    // SAFETY: test-only variable, read by this test alone.
    unsafe { std::env::set_var("LOAD_TEST_INDIRECT", "${vault:secret/load-test-env}") };
    let err = load_submission(
        &csv_body("${env:LOAD_TEST_INDIRECT}"),
        ConfigFormat::Yaml,
        None,
        None,
        BodyOrigin::Trusted,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ServeError::Forbidden(_)), "{err:?}");
}

#[test]
fn resolution_failures_that_may_pass_on_retry_are_unavailable() {
    use crate::error::CliError;
    let io = CliError::ReadInterpolatedFile {
        path: "/x".into(),
        source: std::io::Error::new(std::io::ErrorKind::NotFound, "gone"),
    };
    assert!(matches!(resolution_error(io), ServeError::Unavailable(_)));
    let fetch = CliError::SecretFetchFailed {
        scheme: "vault".into(),
        reference: "kv/x".into(),
        source: "503".into(),
    };
    assert!(matches!(
        resolution_error(fetch),
        ServeError::Unavailable(_)
    ));
    let auth = CliError::SecretAuthFailed {
        scheme: "vault".into(),
        hint: "token expired".into(),
    };
    assert!(matches!(resolution_error(auth), ServeError::Unavailable(_)));
    let missing = CliError::MissingEnvVar {
        var: "X".into(),
        location: "a".into(),
    };
    assert!(matches!(
        resolution_error(missing),
        ServeError::BadConfig(_)
    ));
    let absent = CliError::SecretNotFound {
        scheme: "vault".into(),
        reference: "kv/x".into(),
    };
    assert!(matches!(resolution_error(absent), ServeError::BadConfig(_)));
}

#[cfg(any(feature = "source-singer", feature = "sink-singer"))]
#[test]
fn subprocess_kinds_are_found_anywhere() {
    let doc = json!({
        "pipeline": {"sources": {"a": {"type": "singer"}}, "sink": {"type": "jsonl"}},
        "matrix": [{"sink": {"type": "singer"}}],
        "transforms": [{"type": "flatten"}]
    });
    assert_eq!(
        subprocess_kinds_in(&doc).into_iter().collect::<Vec<_>>(),
        vec!["singer".to_string()]
    );
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let allowed = BodyOrigin::Caller {
        allow_subprocess: true,
    };
    assert!(refuse_subprocess(&doc, BodyOrigin::Trusted, true).is_ok());
    assert!(refuse_subprocess(&doc, allowed, false).is_ok());
    assert!(refuse_subprocess(&json!({"type": "csv"}), caller, false).is_ok());
    let err = refuse_subprocess(&doc, caller, false).unwrap_err();
    assert!(message(&err).contains("--allow-subprocess-connectors"));
    let err = refuse_subprocess(&doc, allowed, true).unwrap_err();
    assert!(message(&err).contains("tenant"));
}

#[tokio::test]
async fn loading_refuses_server_secrets_and_unallowed_subprocesses() {
    let err = load_submission(
        &csv_body("${env:FAUCET_SERVE_AUTH_TOKEN}"),
        ConfigFormat::Yaml,
        None,
        None,
        BodyOrigin::Trusted,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ServeError::Forbidden(_)), "{err:?}");
    let err = load_submission(
        SINGER,
        ConfigFormat::Yaml,
        None,
        None,
        BodyOrigin::Caller {
            allow_subprocess: false,
        },
    )
    .await
    .unwrap_err();
    assert!(message(&err).contains("--allow-subprocess-connectors"));
    for origin in [
        BodyOrigin::Trusted,
        BodyOrigin::Caller {
            allow_subprocess: true,
        },
    ] {
        if let Err(e) = load_submission(SINGER, ConfigFormat::Yaml, None, None, origin).await {
            assert!(
                !message(&e).contains("--allow-subprocess-connectors"),
                "{e:?}"
            );
        }
    }
}

/// A `${scheme:…}` that is no credential reference is not screened, and a
/// load-time directive in a local path takes no value from records.
#[test]
fn unknown_schemes_pass_and_load_time_paths_are_static() {
    let deny = ReferencePolicy::deny_all();
    screen_references(&serde_json::json!({"a": "${nope:x}"}), &deny).unwrap();
    assert!(!takes_record_value("/data/${env:HOME}/x.jsonl"));
    assert!(!takes_record_value("/data/${now.date}/x.jsonl"));
    assert!(takes_record_value("/data/${parent.id}/x.jsonl"));
}

#[test]
fn references_go_through_the_policy_after_the_credential_overlay() {
    let deny = ReferencePolicy::deny_all();
    let doc = serde_json::json!({"a": "${env:SOME_VAR}", "b": "$${env:ESCAPED}"});
    let err = screen_references(&doc, &deny).unwrap_err().to_string();
    assert!(
        err.contains("${env:SOME_VAR}") && err.contains("--allow-env"),
        "{err}"
    );
    assert!(!err.contains("ESCAPED"), "{err}");
    screen_references(&doc, &ReferencePolicy::open()).unwrap();
    let skip: std::collections::BTreeSet<String> =
        ["${env:SOME_VAR}".to_string()].into_iter().collect();
    screen_references_except(&doc, &deny, &skip).unwrap();
    let err = screen_references(
        &serde_json::json!(["${file:/etc/hosts}", "${vault:a/b}"]),
        &deny,
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("${file:/etc/hosts}") && err.contains("${vault:a/b}"),
        "{err}"
    );
    let overlay = screen_references(
        &serde_json::json!("${env:FAUCET_VAULT_KEY}"),
        &ReferencePolicy::open(),
    )
    .unwrap_err()
    .to_string();
    assert!(overlay.contains("server's own credentials"), "{overlay}");
    refuse_server_secrets(&serde_json::json!("${env:ANY}")).unwrap();
    assert_eq!(
        load_time_tokens(&serde_json::json!({"x": "${env:A} ${row.b}"})),
        ["${env:A}".to_string()].into_iter().collect()
    );
}

#[test]
fn auth_catalog_endpoints_follow_the_url_policy() {
    let mut cfg = PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "auth": {
                "idp": {"type": "oauth2", "config": {"token_url": "https://idp.example.com/t"}},
                "meta": {"type": "token_endpoint", "config": {"url": "http://169.254.169.254/x"}},
                "plain": {"type": "static"}
            },
            "pipeline": {"source": {"type": "rest", "config": {}}, "sink": {"type": "stdout", "config": {}}}
        }))
        .unwrap();
    let open = ReferencePolicy::open();
    let err = screen_auth_catalog(&cfg, &open).unwrap_err().to_string();
    assert!(
        err.contains("auth.meta.config.url") && !err.contains("idp"),
        "{err}"
    );
    cfg.auth.as_mut().unwrap().remove("meta");
    screen_auth_catalog(&cfg, &open).unwrap();
    let hosts = ReferencePolicy::open().with_url_hosts(["other.example.com"]);
    assert!(screen_auth_catalog(&cfg, &hosts).is_err());
}

#[cfg(feature = "notify")]
#[test]
fn notification_channel_urls_follow_the_url_policy() {
    let cfg = PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "notifications": [
                {"name": "ok", "channel": {"type": "webhook", "config": {"url": "https://hooks.example.com/x"}}},
                {"name": "meta", "channel": {"type": "slack", "config": {"webhook_url": "http://169.254.169.254/x"}}},
                {"name": "pd", "channel": {"type": "pagerduty", "config": {"routing_key": "k"}}}
            ],
            "pipeline": {"source": {"type": "rest", "config": {}}, "sink": {"type": "stdout", "config": {}}}
        }))
        .unwrap();
    let hosts = ReferencePolicy::open().with_url_hosts(["hooks.example.com"]);
    let err = screen_notifications(&cfg, &hosts).unwrap_err().to_string();
    assert!(
        err.contains("notifications `meta` (slack)") && !err.contains("`ok`"),
        "{err}"
    );
    assert!(
        !err.contains("`pd`"),
        "the default endpoint is not a caller URL: {err}"
    );
}

#[test]
fn every_provider_endpoint_and_file_is_screened() {
    let caller = ReferencePolicy::deny_all()
        .any_url_scheme()
        .any_url_host()
        .with_path_roots([std::env::temp_dir()]);
    let one = |name: &str, spec: Value, policy: &ReferencePolicy, by_caller: bool| {
        screen_auth_providers([(format!("auth.{name}"), &spec)], policy, by_caller)
    };
    let flow = serde_json::json!({"type": "flow", "config": {"steps": [
            {"request": {"url": "https://login.example/x"}},
            {"request": {"url": "http://169.254.169.254/latest/meta-data/"}}]}});
    let err = one("f", flow, &caller, true).unwrap_err().to_string();
    assert!(err.contains("auth.f.config.steps.1.request.url"), "{err}");
    let sa = serde_json::json!({"type": "google_service_account", "config": {
            "key_json": {"token_uri": "http://metadata.google.internal/t"}}});
    let err = one("g", sa, &caller, true).unwrap_err().to_string();
    assert!(err.contains("key_json.token_uri"), "{err}");
    let tmp = std::env::temp_dir().join("k.json").display().to_string();
    let key_file = serde_json::json!({"type": "google_service_account", "config": {
            "key_file": tmp, "scopes": ["s"]}});
    let err = one("g", key_file.clone(), &caller, true)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("auth.g.config.key_file") && err.contains("key_json"),
        "{err}"
    );
    one("g", key_file, &ReferencePolicy::open(), false).expect("an operator's key file");
    let persist = serde_json::json!({"type": "oauth2_refresh", "config": {
            "token_url": "https://idp.example/t", "persist": {"path": tmp, "key": "k"}}});
    let err = one("p", persist, &caller, true).unwrap_err().to_string();
    assert!(err.contains("auth.p.config.persist.path"), "{err}");
    let sys = serde_json::json!({"type": "oauth2_refresh", "config": {
            "token_url": "https://idp.example/t", "persist": {"path": "/proc/self", "key": "k"}}});
    let err = one("p", sys, &ReferencePolicy::open(), false)
        .unwrap_err()
        .to_string();
    assert!(err.contains("system tree"), "{err}");
}

/// A caller's body may not name a file through an auth provider, while a
/// provider only the operator's `--default-config` declares may.
#[tokio::test]
async fn a_callers_auth_providers_are_screened_at_load() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let refs = crate::serve::references::ServeReferencePolicy::default();
    let pipeline = serde_json::json!({
        "source": { "type": "file", "config": { "path": "in.csv" } },
        "sink": { "type": "jsonl", "config": { "path": "out.jsonl" } }
    });
    let key = std::env::temp_dir().join("faucet-no-such-key.json");
    let provider = serde_json::json!({ "type": "google_service_account", "config": {
            "key_file": key.display().to_string(), "scopes": ["s"] } });
    let body = serde_json::json!({ "version": 1, "auth": { "g": provider },
            "pipeline": pipeline })
    .to_string();
    let err = load_submission_with(&body, ConfigFormat::Json, None, None, caller, None, &refs)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, ServeError::Forbidden(m) if m.contains("auth.g.config.key_file")),
        "{err:?}"
    );
    // The same provider in the operator's base is not the caller's: it gets
    // past the screen (and fails only because the key does not exist).
    let base = serde_json::json!({ "version": 1, "auth": { "g": provider } });
    let body = serde_json::json!({ "pipeline": pipeline }).to_string();
    let err = load_submission_with(
        &body,
        ConfigFormat::Json,
        Some(&base),
        None,
        caller,
        None,
        &refs,
    )
    .await
    .unwrap_err();
    assert!(
        !matches!(&err, ServeError::Forbidden(_)),
        "an operator's provider was screened as the caller's: {err:?}"
    );
}

#[test]
fn subprocess_screening_follows_origin_and_tenant() {
    let doc = serde_json::json!({"pipeline": {"source": {"type": "singer", "config": {}}}});
    refuse_subprocess(&doc, BodyOrigin::Trusted, true).unwrap();
    let allowed = BodyOrigin::Caller {
        allow_subprocess: true,
    };
    refuse_subprocess(&doc, allowed, false).unwrap();
    let err = refuse_subprocess(&doc, allowed, true)
        .unwrap_err()
        .to_string();
    assert!(err.contains("tenant"), "{err}");
    let err = screen_document(
        &doc,
        BodyOrigin::Caller {
            allow_subprocess: false,
        },
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("--allow-subprocess-connectors"), "{err}");
    screen_document(&serde_json::json!({}), allowed).unwrap();
}

#[test]
fn policy_refusals_name_the_flags() {
    let cfg = PipelineConfig::from_value(serde_json::json!({
        "version": 1,
        "pipeline": {
            "source": {"type": "csv", "config": {"path": "/srv/elsewhere/in.csv"}},
            "sink": {"type": "jsonl", "config": {"path": "/srv/elsewhere/out.jsonl"}},
            "state": {"type": "file", "config": {"path": "/srv/elsewhere/state"}}
        }
    }))
    .unwrap();
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let policy = ReferencePolicy::deny_all().with_path_roots(["/srv/data"]);
    let err = refuse_server_paths_with(&cfg, &[], caller, &policy)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("/srv/elsewhere/state") && err.contains("--allow-path-root"),
        "{err}"
    );
    refuse_server_paths_with(&cfg, &[], BodyOrigin::Trusted, &ReferencePolicy::open()).unwrap();
    let rows = PipelineConfig::from_value(serde_json::json!({
        "version": 1,
        "pipeline": {
            "source": {"type": "csv", "config": {"path": "/srv/data/${row.id}.csv"}},
            "sink": {"type": "jsonl", "config": {"path": "/srv/data/out.jsonl"}}
        }
    }))
    .unwrap();
    let err = refuse_server_paths_with(&rows, &[], caller, &policy)
        .unwrap_err()
        .to_string();
    assert!(err.contains("from records"), "{err}");
}

/// A URL host a submitted config takes from records cannot be checked
/// against any list, so it is refused for a caller even when the host
/// policy is open; a host fixed in the config, or a token in the path,
/// still passes.
#[cfg(all(feature = "source-rest", feature = "sink-stdout"))]
#[test]
fn a_caller_url_host_may_not_come_from_records() {
    let cfg = |base: &str| {
        PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "rest", "config": {"base_url": base}},
                "sink": {"type": "stdout", "config": {}}
            }
        }))
        .unwrap()
    };
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let open = ReferencePolicy::open();
    for bad in ["https://${parent.host}/v1", "${parent.next_url}"] {
        let err = refuse_server_paths_with(&cfg(bad), &[], caller, &open)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("rest/base_url") && err.contains("may not take a value from records"),
            "{bad}: {err}"
        );
        refuse_server_paths_with(&cfg(bad), &[], BodyOrigin::Trusted, &open).unwrap();
    }
    for ok in [
        "https://api.example.com/items/${parent.id}",
        "https://api.example.com/${now.date}",
    ] {
        refuse_server_paths_with(&cfg(ok), &[], caller, &open).unwrap();
    }
}

fn confined_policy() -> ReferencePolicy {
    ReferencePolicy::deny_all()
        .with_path_roots(["/srv/data"])
        .any_url_scheme()
        .any_url_host()
}

#[cfg(any(feature = "source-mssql", feature = "source-oracle"))]
fn source_cfg(kind: &str, config: Value) -> PipelineConfig {
    PipelineConfig::from_value(serde_json::json!({
        "version": 1,
        "pipeline": {
            "source": {"type": kind, "config": config},
            "sink": {"type": "stdout", "config": {}}
        }
    }))
    .unwrap()
}

/// The caller verdict (`Err` text) and whether the operator's own config
/// passes, for one source config.
#[cfg(any(feature = "source-mssql", feature = "source-oracle"))]
fn screened(kind: &str, config: Value) -> (Result<(), String>, bool) {
    let cfg = source_cfg(kind, config);
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let verdict =
        refuse_server_paths_with(&cfg, &[], caller, &confined_policy()).map_err(|e| e.to_string());
    let trusted =
        refuse_server_paths_with(&cfg, &[], BodyOrigin::Trusted, &ReferencePolicy::open()).is_ok();
    (verdict, trusted)
}

#[cfg(feature = "source-mssql")]
#[test]
fn mssql_connection_string_variants_are_screened() {
    let cfg = |cs: &str| serde_json::json!({"connection_string": cs, "query": "select 1"});
    for cs in [
        "Server=tcp:db.example.com,1433;User Id=sa;Password=x;TrustServerCertificateCA=/etc/x.pem",
        ";Server=tcp:db.example.com,1433;User Id=sa;Password=x;TrustServerCertificateCA=/etc/x.pem",
        "App.Name=x;Server=db.example.com;User Id=sa;Password=x;TrustServerCertificateCA=/etc/x.pem",
        "Server=db.example.com;TrustServerCertificateCA={/etc/x.pem}",
    ] {
        let (verdict, trusted) = screened("mssql", cfg(cs));
        let err = verdict.expect_err(cs);
        assert!(err.contains("trustservercertificateca"), "{cs}: {err}");
        assert!(trusted, "{cs}");
    }
    for cs in [
        ";Server=tcp:169.254.169.254,1433;User Id=sa;Password=x",
        "App.Name=x;Server=169.254.169.254;User Id=sa;Password=x",
    ] {
        let (verdict, trusted) = screened("mssql", cfg(cs));
        assert!(verdict.expect_err(cs).contains("169.254.169.254"), "{cs}");
        assert!(!trusted, "{cs}");
    }
    let (verdict, _) = screened("mssql", cfg("Server=h;junk"));
    assert!(verdict.unwrap_err().contains("the way the driver reads it"));
    let ok = "Server=tcp:db.example.com,1433;Database=x;User Id=sa;Password=x;\
              TrustServerCertificateCA=/srv/data/ca.pem";
    assert_eq!(screened("mssql", cfg(ok)), (Ok(()), true));
}

#[cfg(feature = "source-oracle")]
#[test]
fn oracle_connect_string_variants_are_screened() {
    let cfg = |cs: &str| {
        serde_json::json!({"connect_string": cs, "username": "u", "password": "p",
            "query": "select 1 from dual"})
    };
    for (cs, needle) in [
        ("//169.254.169.254:1521/svc", "169.254.169.254"),
        (
            "db.example.com:1521;169.254.169.254:1521/svc",
            "169.254.169.254",
        ),
        (
            "(DESCRIPTION=(ADDRESS=(HTTPS_PROXY=169.254.169.254)(PROTOCOL=TCPS)\
             (HOST=db.example.com)(PORT=443)))",
            "169.254.169.254",
        ),
    ] {
        let (verdict, trusted) = screened("oracle", cfg(cs));
        assert!(verdict.expect_err(cs).contains(needle), "{cs}");
        assert!(!trusted, "{cs}");
    }
    for (cs, needle) in [
        (
            "db.example.com:2484/svc?wallet_location=/etc/oracle/wallet",
            "wallet_location",
        ),
        (
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=db.example.com)(PORT=2484))\
             (SECURITY=(TOKEN_AUTH=OCI_TOKEN)(TOKEN_LOCATION=/etc/oci/tok)))",
            "token_auth",
        ),
        (
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=BEQ)(PROGRAM=/bin/sh)(ARGV0=sh)))",
            "bequeath",
        ),
        ("orclpdb_alias", "net service name"),
    ] {
        let (verdict, trusted) = screened("oracle", cfg(cs));
        assert!(verdict.expect_err(cs).contains(needle), "{cs}");
        assert!(trusted, "{cs}");
    }
    assert_eq!(
        screened("oracle", cfg("db.example.com:1521/FREEPDB1")),
        (Ok(()), true)
    );
}

#[cfg(feature = "source-mssql")]
#[test]
fn refusal_text_hides_connection_passwords() {
    let cs = ";Server=169.254.169.254;User Id=sa;Password=hunter2-secret";
    let (verdict, _) = screened(
        "mssql",
        serde_json::json!({"connection_string": cs, "query": "select 1"}),
    );
    let err = verdict.unwrap_err();
    assert!(!err.contains("hunter2-secret"), "{err}");
    assert!(err.contains("connection_string"), "{err}");
}

#[test]
fn refusal_text_hides_url_credentials() {
    let doc = serde_json::json!({
        "notes": {"endpoint": "postgres://u:hunter2-secret@169.254.169.254/db"}
    });
    let err = screen_caller_fragment(&doc, &confined_policy())
        .unwrap_err()
        .to_string();
    assert!(!err.contains("hunter2-secret"), "{err}");
    assert!(
        err.contains("notes.endpoint") && err.contains("169.254.169.254"),
        "{err}"
    );
}

fn caller_fields(entries: &[(&str, &str)]) -> crate::params::CallerFields {
    let mut f = crate::params::CallerFields::default();
    for (p, n) in entries {
        f.insert(*p, *n);
    }
    f
}

fn rooted(root: &std::path::Path) -> ReferencePolicy {
    ReferencePolicy::deny_all()
        .with_path_roots([root.to_path_buf()])
        .any_url_scheme()
        .any_url_host()
}

/// #989: a caller-supplied param value in a DLQ / sink path outside the
/// caller path roots is refused naming the param and the field; the same
/// path written by the template, or a value inside a root, passes.
#[cfg(all(feature = "source-rest", feature = "sink-file"))]
#[test]
fn a_caller_param_in_a_path_meets_the_caller_policy() {
    let root = tempfile::tempdir().unwrap();
    let inside = root.path().join("dlq.jsonl");
    let doc = |dlq: &str| {
        json!({
            "version": 1,
            "pipeline": {
                "source": { "type": "rest", "config": { "base_url": "https://api.example.com" } },
                "sink": { "type": "file", "config": { "path": "/etc/faucet-out.jsonl" } },
                "dlq": { "sink": { "type": "file", "config": { "path": dlq } } }
            }
        })
    };
    let check = |d: &Value, f: &crate::params::CallerFields, tenant: bool| {
        let cfg = PipelineConfig::from_value(d.clone()).unwrap();
        refuse_caller_params(d, &cfg, f, &rooted(root.path()), tenant)
    };
    let f = caller_fields(&[("/pipeline/dlq/sink/config/path", "x")]);
    let err = check(&doc("/etc/faucet-x"), &f, false)
        .unwrap_err()
        .to_string();
    assert!(err.contains(CALLER_PARAM_REFUSAL), "{err}");
    assert!(
        err.contains("param 'x' sets `pipeline.dlq.sink.config.path` to /etc/faucet-x"),
        "{err}"
    );
    assert!(err.contains("trusted: true"), "{err}");
    assert!(!err.contains("tenant"), "{err}");
    let err = check(&doc("/etc/faucet-x"), &f, true)
        .unwrap_err()
        .to_string();
    assert!(err.contains("--tenant-path-root"), "{err}");
    // The template's own /etc sink path is not the caller's.
    check(&doc(&inside.display().to_string()), &f, false).unwrap();
    check(&doc("/etc/faucet-x"), &Default::default(), false).unwrap();
    // A `..` cannot climb out of a root.
    let climb = format!("{}/../../etc/x", root.path().display());
    assert!(check(&doc(&climb), &f, false).is_err());
}

/// The caller's value reaches a field through `${vars.*}` and through a
/// matrix row's override of its template; a row that replaces the
/// template's caller value with its own drops it.
#[cfg(all(feature = "source-rest", feature = "sink-file"))]
#[test]
fn caller_values_follow_vars_and_row_overrides() {
    let root = tempfile::tempdir().unwrap();
    let policy = rooted(root.path());
    let inside = root.path().join("a.jsonl").display().to_string();
    let doc = json!({
        "version": 1,
        "vars": { "dir": "/etc" },
        "pipeline": {
            "source": { "type": "rest", "config": { "base_url": "https://api.example.com" } },
            "sinks": { "out": { "type": "file", "config": { "path": inside } } },
            "state": { "type": "file", "config": { "path": "${vars.dir}/state" } }
        },
        "matrix": [
            { "id": "a", "sink": { "ref": "out", "config": { "path": "/etc/row.jsonl" } } },
            { "id": "b", "sink": { "ref": "out" } }
        ]
    });
    let cfg = PipelineConfig::from_value(doc.clone()).unwrap();
    let err = refuse_caller_params(
        &doc,
        &cfg,
        &caller_fields(&[("/vars/dir", "d")]),
        &policy,
        false,
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("param 'd' sets `pipeline.state.config.path`"),
        "{err}"
    );
    let err = refuse_caller_params(
        &doc,
        &cfg,
        &caller_fields(&[("/matrix/0/sink/config/path", "p")]),
        &policy,
        false,
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("`matrix.0.sink.config.path` to /etc/row.jsonl"),
        "{err}"
    );
    // The template's value is the caller's; row `a` replaces it.
    let t = json!({ "path": "x", "nested": { "a": "1" } });
    let merged = merged_caller_fields(
        &t,
        &caller_fields(&[("/path", "p"), ("/nested/a", "q")]),
        &json!({ "path": "/own", "nested": { "b": "2" } }),
        &Default::default(),
    );
    assert!(!merged.covers("/path"));
    assert!(merged.covers("/nested/a"));
    let merged = merged_caller_fields(
        &t,
        &caller_fields(&[("/nested", "q")]),
        &json!({ "nested": "flat" }),
        &caller_fields(&[("/x", "r")]),
    );
    assert!(!merged.covers("/nested") && merged.covers("/x"));
    refuse_caller_params(
        &doc,
        &cfg,
        &caller_fields(&[("/pipeline/sinks/out/config/path", "p")]),
        &policy,
        false,
    )
    .unwrap();
}

/// A caller's URL meets the host rules (link-local / metadata refused),
/// wherever it lands; a caller-chosen auth provider file is refused; an
/// alias key is followed.
#[cfg(all(feature = "source-rest", feature = "sink-file"))]
#[test]
fn caller_urls_and_auth_files_meet_the_caller_policy() {
    let root = tempfile::tempdir().unwrap();
    let policy = rooted(root.path());
    let out = root.path().join("o.jsonl").display().to_string();
    let doc = |url: &str| {
        json!({
            "version": 1,
            "auth": { "svc": { "type": "oauth2_refresh", "config": {
                "token_url": "https://idp.example.com/token",
                "client_id": "c", "client_secret": "s", "refresh_token": "r",
                "persist": { "path": "/etc/tok.json" } } } },
            "pipeline": {
                "source": { "type": "rest", "config": { "base_url": url } },
                "sink": { "type": "file", "config": { "path": out } }
            }
        })
    };
    let check = |d: &Value, f: &crate::params::CallerFields| {
        let cfg = PipelineConfig::from_value(d.clone()).unwrap();
        refuse_caller_params(d, &cfg, f, &policy, false)
    };
    let f = caller_fields(&[("/pipeline/source/config/base_url", "api")]);
    let err = check(&doc("http://169.254.169.254/latest"), &f)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("param 'api' sets `pipeline.source.config.base_url`"),
        "{err}"
    );
    check(&doc("https://api.example.com/v1"), &f).unwrap();
    let f = caller_fields(&[("/auth/svc/config/persist/path", "tok")]);
    let err = check(&doc("https://api.example.com"), &f)
        .unwrap_err()
        .to_string();
    assert!(err.contains("`auth.svc.config.persist.path`"), "{err}");
    let aliased = propagate_caller_fields(
        &json!({}),
        &caller_fields(&[
            ("/replication/snapshot/source/config/x", "a"),
            ("/matrix/0/discover/source", "b"),
        ]),
    );
    assert!(aliased.covers("/mirror/snapshot/source/config/x"));
    assert!(aliased.covers("/matrix/0/fan_out/source/config"));
}

/// #989: a refusal shows only what the caller sent — never the
/// operator's `${env:}` / `${file:}` text resolved around it, in the
/// value or in the policy's reason — and is redacted.
#[cfg(all(feature = "source-rest", feature = "sink-file"))]
#[test]
fn a_refusal_shows_only_the_callers_own_text() {
    let root = tempfile::tempdir().unwrap();
    let policy = ReferencePolicy::deny_all()
        .with_path_roots([root.path().to_path_buf()])
        .any_url_scheme()
        .with_url_hosts(["api.example.com".to_string()]);
    let out = root.path().join("o.jsonl").display().to_string();
    let doc = json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "rest", "config": {
                "base_url": "https://evil.example.net/v1?key=svc-key-from-operator-env" } },
            "sink": { "type": "file", "config": { "path": out } }
        }
    });
    let cfg = PipelineConfig::from_value(doc.clone()).unwrap();
    let mut f = crate::params::CallerFields::default();
    f.insert_as(
        "/pipeline/source/config/base_url",
        "host",
        crate::params::caller::Wrote::Part,
    );
    f.add_text("host", "evil.example.net");
    let err = refuse_caller_params(&doc, &cfg, &f, &policy, false)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("param 'host' sets `pipeline.source.config.base_url`"),
        "{err}"
    );
    assert!(err.contains("to …evil.example.net…"), "{err}");
    assert!(!err.contains("svc-key-from-operator-env"), "{err}");
    // Without the caller's texts (a stored record), no value is shown.
    let mut bare = crate::params::CallerFields::default();
    bare.insert_as(
        "/pipeline/source/config/base_url",
        "host",
        crate::params::caller::Wrote::Part,
    );
    let err = refuse_caller_params(&doc, &cfg, &bare, &policy, false)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("sets `pipeline.source.config.base_url` ("),
        "{err}"
    );
    assert!(!err.contains("evil.example.net"), "{err}");
    assert!(!err.contains("svc-key-from-operator-env"), "{err}");
}

#[test]
fn a_secret_reference_is_screened_as_it_is_about_to_be_read() {
    protect_secret_ref("vault", "secret/screen-test#admin");
    let mut base = std::collections::BTreeSet::new();
    base.insert("${aws-sm:operator/base}".to_string());
    let screen = secret_screen(&ReferencePolicy::deny_all(), &base);
    assert!(screen("vault", "secret/screen-test#other").is_err());
    let err = screen("vault", "kv/caller").unwrap_err();
    assert!(err.contains("allow-list"), "{err}");
    assert!(screen("aws-sm", "operator/base").is_ok());
    let open = secret_screen(&ReferencePolicy::open(), &Default::default());
    assert!(open("vault", "kv/caller").is_ok());
    assert!(open("vault", "secret/screen-test").is_err());
    let refused = resolution_error(crate::error::CliError::SecretRefused {
        scheme: "vault".into(),
        reference: "kv/caller".into(),
        reason: "no".into(),
    });
    assert!(matches!(refused, ServeError::Forbidden(_)));
}

#[test]
fn environment_files_in_the_working_directory_are_protected() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".env"), "TOKEN=dummy-secret\n").unwrap();
    std::fs::write(dir.path().join(".env.local"), "X=1\n").unwrap();
    std::fs::write(dir.path().join("data.csv"), "id\n1\n").unwrap();
    let loaded = dir.path().join("elsewhere.env");
    std::fs::write(&loaded, "Y=1\n").unwrap();
    protect_env_files(dir.path(), Some(&loaded));
    let d = dir.path().display();
    assert!(read_protected(&format!("{d}/.env")));
    assert!(read_protected(&format!("{d}/.env.local")));
    assert!(read_protected(&loaded.display().to_string()));
    assert!(file_is_protected(&format!("{d}/.env")));
    assert!(!read_protected(&format!("{d}/data.csv")));
    protect_env_files(&dir.path().join("missing"), None);
}

#[test]
fn environment_files_created_later_are_protected() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("data.csv"), "id\n1\n").unwrap();
    protect_env_files(dir.path(), None);
    let d = dir.path().display();
    for name in [
        ".env",
        ".env.local",
        ".ENV.Local",
        ".envrc",
        ".env.production.local",
    ] {
        assert!(
            read_protected(&format!("{d}/{name}")),
            "{name} before it exists"
        );
        assert!(file_is_protected(&format!("{d}/{name}")), "{name}");
        assert!(
            data_path_is_protected(&format!("{d}/{name}"), Access::Write),
            "{name}"
        );
    }
    assert!(read_protected(&format!("{d}/.env/secret")));
    assert!(data_path_is_protected(
        &format!("{d}/.Env/x.jsonl"),
        Access::Write
    ));
    std::fs::write(dir.path().join(".env.local"), "X=dummy\n").unwrap();
    assert!(read_protected(&format!("{d}/.env.local")));
    assert!(read_protected(&format!("{d}/sub/../.env.local")));
    assert!(read_protected(&format!("{d}/./.env.local")));
    assert!(!read_protected(&format!("{d}/data.csv")));
    assert!(!read_protected(&format!("{d}/environment.csv")));
}

#[test]
fn working_directory_listings_and_globs_reach_environment_files() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(data.join("a.csv"), "id\n1\n").unwrap();
    protect_env_files(dir.path(), None);
    let d = dir.path().display();
    assert!(read_protected(&d.to_string()));
    assert!(read_protected(&format!("{d}/")));
    assert!(data_path_is_protected(
        &dir.path().parent().unwrap().display().to_string(),
        Access::Read { recursive: true }
    ));
    for glob in [
        "*", ".*", ".env*", "*local*", ".e*", ".[e]nv*", ".?nv", "[.]env", "**/*",
    ] {
        assert!(read_protected(&format!("{d}/{glob}")), "{glob}");
    }
    for glob in [
        "*.csv",
        "data/*",
        "data/**/*.csv",
        ".git*",
        "?",
        "*/x.jsonl",
        "*/*.csv",
    ] {
        assert!(!read_protected(&format!("{d}/{glob}")), "{glob}");
    }
    assert!(!read_protected(&data.display().to_string()));
    assert!(!data_path_is_protected(
        &data.display().to_string(),
        Access::Read { recursive: true }
    ));
    assert!(read_protected(&format!("{d}/.e*/x.csv")));
    assert!(!data_path_is_protected(
        &format!("{d}/${{now.date}}/x.jsonl"),
        Access::Write
    ));
    assert!(data_path_is_protected(
        &format!("{d}/.env{{part}}"),
        Access::Write
    ));
    assert!(!data_path_is_protected(
        &format!("{d}/out-{{part}}.jsonl"),
        Access::Write
    ));
    std::fs::write(dir.path().join(".env.csv"), "X=dummy\n").unwrap();
    assert!(
        read_protected(&format!("{d}/*.csv")),
        "an existing match is checked"
    );
}

#[test]
fn environment_files_beside_the_loaded_file_are_protected() {
    let cwd = tempfile::tempdir().unwrap();
    let conf = tempfile::tempdir().unwrap();
    let loaded = conf.path().join("prod.env");
    std::fs::write(&loaded, "Y=1\n").unwrap();
    protect_env_files(cwd.path(), Some(&loaded));
    assert!(read_protected(&loaded.display().to_string()));
    assert!(read_protected(&format!(
        "{}/.env.prod",
        conf.path().display()
    )));
    assert!(!read_protected(&format!(
        "{}/other.csv",
        conf.path().display()
    )));
}

#[cfg(unix)]
#[test]
fn a_protected_file_behind_a_swapped_link_stays_protected() {
    let dir = tempfile::tempdir().unwrap();
    for v in ["v1", "v2"] {
        std::fs::create_dir(dir.path().join(v)).unwrap();
        std::fs::write(dir.path().join(v).join("auth.yaml"), v).unwrap();
    }
    let current = dir.path().join("current");
    std::os::unix::fs::symlink(dir.path().join("v1"), &current).unwrap();
    protect_file(&current.join("auth.yaml"));
    assert!(read_protected(&format!(
        "{}/v1/auth.yaml",
        dir.path().display()
    )));
    std::fs::remove_file(&current).unwrap();
    std::os::unix::fs::symlink(dir.path().join("v2"), &current).unwrap();
    // The protected paths are resolved again once the cached snapshot ages out.
    #[allow(clippy::disallowed_methods)] // waits out the snapshot's real-time TTL
    std::thread::sleep(RESOLVED_TTL + std::time::Duration::from_millis(50));
    assert!(read_protected(
        &current.join("auth.yaml").display().to_string()
    ));
    assert!(read_protected(&format!(
        "{}/v2/auth.yaml",
        dir.path().display()
    )));
    assert!(read_protected(&format!(
        "{}/v1/auth.yaml",
        dir.path().display()
    )));
    assert!(file_is_protected(&format!(
        "{}/v2/auth.yaml",
        dir.path().display()
    )));
}

#[cfg(unix)]
#[test]
fn a_link_to_an_environment_file_not_yet_written_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    protect_env_files(dir.path(), None);
    let link = data.join("settings.txt");
    std::os::unix::fs::symlink("../.env.local", &link).unwrap();
    assert!(read_protected(&link.display().to_string()));
    let chain = data.join("chain.txt");
    std::os::unix::fs::symlink("settings.txt", &chain).unwrap();
    assert!(read_protected(&chain.display().to_string()));
}

#[test]
fn concrete_paths_are_refused_by_the_run_time_rule() {
    let dir = tempfile::tempdir().unwrap();
    protect_env_files(dir.path(), None);
    std::fs::write(dir.path().join("data.csv"), "id\n").unwrap();
    std::fs::write(dir.path().join(".env.csv"), "X=dummy\n").unwrap();
    let refusal = server_file_refusal(&dir.path().join(".env.csv")).unwrap();
    assert!(refusal.contains("server's own files"), "{refusal}");
    assert!(server_file_refusal(&dir.path().join(".env/inner")).is_some());
    assert!(server_file_refusal(std::path::Path::new("/proc/self/environ")).is_some());
    assert!(server_file_refusal(&dir.path().join("data.csv")).is_none());
}

#[cfg(unix)]
#[test]
fn another_spelling_of_an_environment_directory_is_recognised() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir(&real).unwrap();
    protect_env_files(&real, None);
    let r = resolved().unwrap();
    assert!(r.is_env_dir(&real));
    assert!(!r.is_env_dir(dir.path()));
}

#[test]
fn glob_segments_are_read_like_the_glob_crate() {
    for (seg, can) in [
        (".env*", true),
        (".e*", true),
        (".*", true),
        (".[a-f]nv", true),
        (".[!x]nv", true),
        (".[!e]nv", true),
        (".[!eE]nv", false),
        (".E?V", true),
        (".git*", false),
        (".[", false),
        (".x[", false),
        ("*", true),
        (".en", false),
    ] {
        assert_eq!(segment_can_start_with(seg, ".env"), can, "{seg}");
    }
}

#[test]
fn nothing_under_a_protected_directory_is_reachable() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::write(state.join("bookmark.json"), "{}").unwrap();
    protect_dir(&state);
    let d = dir.path().display();
    assert!(read_protected(&format!("{d}/state/bookmark.json")));
    assert!(data_path_is_protected(
        &format!("{d}/state/new.json"),
        Access::Write
    ));
    assert!(data_path_is_protected(
        &d.to_string(),
        Access::Read { recursive: true }
    ));
    assert!(!read_protected(&d.to_string()));
    assert!(read_protected(&format!("{d}/state/*.json")));
    assert!(read_protected(&format!("{d}/*/*.json")));
    assert!(file_is_protected(&format!("{d}/state/bookmark.json")));
    assert!(!read_protected(&format!("{d}/other/*.json")));
    #[cfg(unix)]
    {
        let other = dir.path().join("other");
        std::fs::create_dir(&other).unwrap();
        std::os::unix::fs::symlink(state.join("bookmark.json"), other.join("b.json")).unwrap();
        assert!(read_protected(&format!("{d}/other/*.json")));
    }
}

#[test]
fn encoded_and_prefixed_paths_are_read_as_their_connectors_read_them() {
    let enc = "sqlite://%2Fproc%2Fself%2Fenviron";
    assert_eq!(local_path(enc).as_deref(), Some("/proc/self/environ"));
    assert!(read_protected(&local_path(enc).unwrap()));
    assert_eq!(
        local_path("duckdb:///proc/self/x").as_deref(),
        Some("/proc/self/x")
    );
    assert_eq!(local_path("sqlite::memory:"), None);
}

#[test]
fn sql_transforms_get_bounded_resources_when_they_set_none() {
    let doc = json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": "a.csv" },
                "transforms": [ { "type": "sql", "config": { "query": "SELECT 1" } } ] },
            "sink": { "type": "jsonl", "config": { "path": "o.jsonl" } },
            "transforms": [
                { "type": "sql", "config": { "query": "SELECT 1", "memory_limit": "8GB", "threads": 16 } },
                { "type": "flatten" }
            ]
        },
        "matrix": [ { "id": "r", "transforms": [ { "type": "sql", "config": { "query": "SELECT 1", "threads": null } } ] } ]
    });
    let mut cfg: PipelineConfig = serde_json::from_value(doc).unwrap();
    confine_sql(&mut cfg);
    let own = &cfg.pipeline.transforms[0].config;
    assert_eq!(
        (own["memory_limit"].clone(), own["threads"].clone()),
        (json!("8GB"), json!(16))
    );
    assert!(
        cfg.pipeline.transforms[1]
            .config
            .get("memory_limit")
            .is_none()
    );
    let unset = [
        &cfg.pipeline
            .source
            .as_ref()
            .unwrap()
            .transforms
            .as_ref()
            .unwrap()[0]
            .config,
        &cfg.matrix[0].transforms.as_ref().unwrap()[0].config,
    ];
    for c in unset {
        assert_eq!(c["memory_limit"], SQL_TRANSFORM_MEMORY_LIMIT);
        let t = c["threads"].as_u64().unwrap() as usize;
        assert!((1..=SQL_TRANSFORM_MAX_THREADS).contains(&t), "{c}");
    }

    let topo = json!({
        "version": 1,
        "pipeline": {
            "nodes": { "t": { "kind": "transform", "transforms": [ { "type": "sql", "config": { "query": "SELECT 1" } } ] } },
            "edges": []
        }
    });
    let mut cfg: PipelineConfig = serde_json::from_value(topo).unwrap();
    confine_sql(&mut cfg);
    let crate::config::NodeSpec::Transform { transforms } = &cfg.pipeline.nodes["t"] else {
        panic!("transform node");
    };
    assert_eq!(
        transforms[0].config["memory_limit"],
        SQL_TRANSFORM_MEMORY_LIMIT
    );

    let mut nodes = expand(
        &serde_json::from_value(json!({
            "version": 1,
            "pipeline": {
                "source": { "type": "csv", "config": { "path": "a.csv" } },
                "sink": { "type": "jsonl", "config": { "path": "o.jsonl" } },
                "transforms": [ { "type": "sql", "config": { "query": "SELECT 1" } } ]
            }
        }))
        .unwrap(),
    )
    .unwrap();
    confine_sql_nodes(&mut nodes);
    assert_eq!(
        nodes[0].transforms[0].config["memory_limit"],
        SQL_TRANSFORM_MEMORY_LIMIT
    );
}

#[test]
fn a_provider_url_refusal_names_the_field_not_the_value() {
    let hosts = ReferencePolicy::open().with_url_hosts(["idp.example.com"]);
    let spec = serde_json::json!({"type": "oauth2", "config": {
            "token_url": "https://other.example.net/t?client_secret=dummy-secret-value"}});
    let err = screen_auth_providers([("auth.idp".to_string(), &spec)], &hosts, true)
        .unwrap_err()
        .to_string();
    assert!(err.contains("`auth.idp.config.token_url`"), "{err}");
    assert!(err.contains("other.example.net"), "{err}");
    assert!(!err.contains("dummy-secret-value"), "{err}");
    assert!(!err.contains("client_secret"), "{err}");
}

#[test]
fn a_path_protected_after_a_snapshot_is_refused_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("server-credential.yaml");
    std::fs::write(&file, "x").unwrap();
    assert!(server_file_refusal(&file).is_none());
    let before = resolved().unwrap();
    protect_file(&file);
    assert!(server_file_refusal(&file).is_some());
    assert!(!std::sync::Arc::ptr_eq(&before, &resolved().unwrap()));
    let other = dir.path().join("other.csv");
    std::fs::write(&other, "x").unwrap();
    protect_dir(dir.path());
    assert!(data_path_is_protected(
        &format!("{}/*.csv", dir.path().display()),
        Access::Read { recursive: false }
    ));
}

#[cfg(feature = "source-azure-blob")]
#[test]
fn azure_blob_hosts_come_from_the_whole_connection() {
    let cfg = |config: Value| {
        PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "azure-blob", "config": config},
                "sink": {"type": "stdout", "config": {}}
            }
        }))
        .unwrap()
    };
    let only = |host: &str| {
        ReferencePolicy::deny_all()
            .with_path_roots(["/srv/data"])
            .any_url_scheme()
            .with_url_hosts([host])
    };
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let string = |cs: &str| serde_json::json!({"type": "connection_string", "config": {"connection_string": cs}});
    let private = cfg(serde_json::json!({
        "container": "c",
        "endpoint": "https://10.1.2.3/acct",
        "auth": string("AccountName=acct;AccountKey=a2V5")
    }));
    refuse_server_paths_with(&private, &[], caller, &only("10.1.2.3")).unwrap();
    let overridden = cfg(serde_json::json!({
        "container": "c",
        "endpoint": "https://10.1.2.3/acct",
        "auth": string("AccountName=acct;BlobEndpoint=https://other.example/")
    }));
    let err = refuse_server_paths_with(&overridden, &[], caller, &only("10.1.2.3"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("other.example"), "{err}");
    let emulator = cfg(serde_json::json!({
        "container": "c",
        "use_emulator": true,
        "endpoint": "https://ignored.example/"
    }));
    refuse_server_paths_with(&emulator, &[], caller, &only("127.0.0.1")).unwrap();
    let cased = cfg(serde_json::json!({
        "container": "c",
        "auth": string("AccountName=acct;accountname=other;AccountKey=a2V5")
    }));
    let err = refuse_server_paths_with(&cased, &[], caller, &only("acct.blob.core.windows.net"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("`accountname`"), "{err}");
    refuse_server_paths_with(&cased, &[], BodyOrigin::Trusted, &ReferencePolicy::open()).unwrap();
}

#[cfg(feature = "source-mongodb")]
#[tokio::test]
async fn caller_mongodb_options_follow_the_reference_policy() {
    use crate::cli::ReferenceArgs;
    use crate::serve::references::ServeReferencePolicy;
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let body = |uri: &str| {
        serde_json::json!({ "version": 1, "pipeline": {
            "source": { "type": "mongodb", "config": {
                "connection_uri": uri, "database": "app", "collection": "c" } },
            "sink": { "type": "stdout", "config": {} }
        }})
        .to_string()
    };
    let refs = ServeReferencePolicy::default();
    let load = |uri: &str, origin: BodyOrigin, refs: &ServeReferencePolicy| {
        let body = body(uri);
        let refs = refs.clone();
        async move {
            load_submission_with(&body, ConfigFormat::Json, None, None, origin, None, &refs).await
        }
    };
    for (uri, says) in [
        (
            "mongodb://db.example.com/?directConnection=true&tlsCAFile=/etc/ssl/private/k.pem",
            "tlscafile",
        ),
        (
            "mongodb://db.example.com/?directConnection=true&tlsInsecure=true",
            "verification",
        ),
        (
            "mongodb://db.example.com/?directConnection=true&authMechanism=MONGODB-OIDC\
             &authMechanismProperties=ENVIRONMENT:k8s",
            "own identity",
        ),
        ("mongodb://db.example.com/app", "directConnection=true"),
        (
            "mongodb://a.example.com,b.example.com/?replicaSet=rs0",
            "directConnection=true",
        ),
    ] {
        let err = load(uri, caller, &refs).await.unwrap_err();
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains(says)),
            "{uri}: {err:?}"
        );
        load(uri, BodyOrigin::Trusted, &refs)
            .await
            .unwrap_or_else(|e| panic!("{uri} from a template: {e:?}"));
    }
    load(
        "mongodb://db.example.com/app?directConnection=true",
        caller,
        &refs,
    )
    .await
    .unwrap();
    let listed = ServeReferencePolicy::from_args(&ReferenceArgs {
        allow_url_host: vec!["*.example.com".into()],
        ..Default::default()
    })
    .unwrap();
    load(
        "mongodb://a.example.com,b.example.com/?replicaSet=rs0",
        caller,
        &listed,
    )
    .await
    .unwrap();
}

/// Text a caller splices into a template's MongoDB URI is judged with the
/// whole URI it lands in, so an option it appends is read as the driver reads
/// it.
#[cfg(feature = "source-mongodb")]
#[test]
fn sender_text_spliced_into_a_database_url_query_is_checked_whole() {
    let doc = |app: &str| {
        json!({ "version": 1, "pipeline": {
            "source": { "type": "mongodb", "config": {
                "connection_uri": format!(
                    "mongodb://db.example.com/?directConnection=true&appName={app}"
                ),
                "database": "app", "collection": "c" } },
            "sink": { "type": "stdout", "config": {} }
        }})
    };
    let f = caller_fields(&[("/pipeline/source/config/connection_uri", "app")]);
    let check = |d: &Value| {
        let cfg = PipelineConfig::from_value(d.clone()).unwrap();
        refuse_caller_params(d, &cfg, &f, &confined_policy(), false)
    };
    for app in [
        "x&tlsCertificateKeyFile=/etc/passwd",
        "x,nats://n&tlsCAFile=%2Fetc%2Fshadow",
        "x&authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:k8s",
    ] {
        let err = check(&doc(app)).unwrap_err().to_string();
        assert!(err.contains("connection_uri"), "{app}: {err}");
    }
    check(&doc("reports")).unwrap();
}

/// A state store and a lineage transport a caller names are held to the
/// caller reference policy through their own schemas, whichever connectors
/// the build compiles.
#[cfg(all(feature = "state-postgres", feature = "state-redis"))]
#[test]
fn caller_state_store_urls_follow_the_reference_policy() {
    use crate::cli::ReferenceArgs;
    use crate::serve::references::ServeReferencePolicy;
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let listed = ServeReferencePolicy::from_args(&ReferenceArgs {
        allow_url_host: vec!["db.example.com".into()],
        ..Default::default()
    })
    .unwrap()
    .for_origin(caller, None);
    let doc = |state: Value| {
        json!({ "version": 1, "pipeline": {
            "source": { "type": "file", "config": { "path": "in.csv" } },
            "sink": { "type": "stdout", "config": {} },
            "state": state
        }})
    };
    for (state, says) in [
        (
            json!({"type": "postgres", "config": {"url": "postgres://u:p@169.254.169.254/x"}}),
            "pipeline.state.config.url",
        ),
        (
            json!({"type": "postgres", "config": {"url": "postgres://u@evil.example/x"}}),
            "pipeline.state.config.url",
        ),
        (
            json!({"type": "redis", "config": {"url": "redis://169.254.169.254:6379/0"}}),
            "pipeline.state.config.url",
        ),
        (
            json!({"type": "redis", "config": {"url": "rediss://db.example.com:6380/0",
                "tls": {"ca_cert_path": "/etc/ssl/private/ca.pem"}}}),
            "/etc/ssl/private/ca.pem",
        ),
    ] {
        let cfg = PipelineConfig::from_value(doc(state.clone())).unwrap();
        let err = refuse_server_paths_with(&cfg, &[], caller, &listed)
            .unwrap_err()
            .to_string();
        assert!(err.contains(says), "{state}: {err}");
        let nodes = crate::expand::expand(&cfg).unwrap();
        let mut bare = cfg.clone();
        bare.pipeline.state = None;
        let err = refuse_server_paths_with(&bare, &nodes, caller, &listed)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(says) || err.contains("`url`"),
            "{state}: {err}"
        );
        if !says.contains("169.254") && !state.to_string().contains("169.254") {
            refuse_server_paths_with(&cfg, &nodes, BodyOrigin::Trusted, &ReferencePolicy::open())
                .unwrap();
        }
    }
    let ok = PipelineConfig::from_value(doc(
        json!({"type": "postgres", "config": {"url": "postgres://u@db.example.com/x"}}),
    ))
    .unwrap();
    refuse_server_paths_with(&ok, &[], caller, &listed).unwrap();
}

#[cfg(feature = "lineage")]
#[test]
fn caller_lineage_transport_urls_follow_the_reference_policy() {
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let policy = crate::serve::references::ServeReferencePolicy::default().for_origin(caller, None);
    let cfg = PipelineConfig::from_value(json!({ "version": 1,
        "pipeline": {
            "source": { "type": "file", "config": { "path": "in.csv" } },
            "sink": { "type": "stdout", "config": {} }
        },
        "lineage": { "namespace": "n", "transport": { "type": "http",
            "config": { "url": "http://169.254.169.254/api/v1/lineage" } } }
    }))
    .unwrap();
    let err = refuse_server_paths_with(&cfg, &[], caller, &policy)
        .unwrap_err()
        .to_string();
    assert!(err.contains("lineage.transport.config.url"), "{err}");
}

/// A caller-supplied value in a remote path field (`x-faucet-resource: key`)
/// may not hold a `..` segment; the template's own value may.
#[cfg(all(feature = "source-rest", feature = "sink-sftp"))]
#[test]
fn dotdot_in_a_key_field_is_refused_for_callers() {
    let root = tempfile::tempdir().unwrap();
    let doc = |name: &str| {
        json!({
            "version": 1,
            "pipeline": {
                "source": { "type": "rest", "config": { "base_url": "https://api.example.com" } },
                "sink": { "type": "sftp", "config": {
                    "host": "sftp.example.com", "username": "u",
                    "auth": { "type": "password", "config": { "password": "p" } },
                    "path": "/data/a", "file_name": name } }
            }
        })
    };
    let check = |d: &Value, f: &crate::params::CallerFields| {
        let cfg = PipelineConfig::from_value(d.clone()).unwrap();
        refuse_caller_params(d, &cfg, f, &rooted(root.path()), true)
    };
    let f = caller_fields(&[("/pipeline/sink/config/file_name", "report")]);
    let err = check(&doc("../b/x.csv"), &f).unwrap_err().to_string();
    assert!(
        err.contains("param 'report' sets `pipeline.sink.config.file_name`"),
        "{err}"
    );
    assert!(err.contains("`..`"), "{err}");
    check(&doc("b/x.csv"), &f).unwrap();
    check(&doc("../b/x.csv"), &Default::default()).unwrap();
}

/// A caller's config cannot pin the overwrite run token the executor
/// chooses; an operator's keeps it.
#[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
#[tokio::test]
async fn caller_overwrite_run_tokens_are_ignored() {
    let root = tempfile::tempdir().unwrap();
    let args = crate::cli::ReferenceArgs {
        allow_path_root: vec![root.path().to_path_buf()],
        ..Default::default()
    };
    let refs = crate::serve::references::ServeReferencePolicy::from_args(&args).unwrap();
    let input = root.path().join("in.csv");
    std::fs::write(&input, "id\n1\n").unwrap();
    let token = "0123456789abcdef0123456789abcdef";
    let body = serde_json::json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": input.display().to_string() } },
            "sink": { "type": "jsonl", "config": {
                "path": root.path().join("o.jsonl").display().to_string(),
                "_overwrite_run": token,
            } },
        },
        "matrix": [ { "id": "a", "sink": { "config": { "_overwrite_run": token } } } ],
    })
    .to_string();
    let load =
        |origin| load_submission_with(&body, ConfigFormat::Json, None, None, origin, None, &refs);
    let caller = load(BodyOrigin::Caller {
        allow_subprocess: false,
    })
    .await
    .unwrap();
    assert!(
        caller.nodes[0].sink.config.get("_overwrite_run").is_none(),
        "{}",
        caller.nodes[0].sink.config
    );
    let trusted = load(BodyOrigin::Trusted).await.unwrap();
    assert_eq!(trusted.nodes[0].sink.config["_overwrite_run"], token);
}

#[cfg(all(feature = "source-nats", feature = "sink-stdout"))]
#[tokio::test]
async fn nats_ignores_discovered_servers_for_callers() {
    use crate::cli::ReferenceArgs;
    use crate::serve::references::ServeReferencePolicy;
    let body = json!({ "version": 1, "pipeline": {
        "source": { "type": "nats", "config": {
            "servers": ["nats://n.example.com:4222"], "subject": "s",
            "ignore_discovered_servers": false, "max_messages": 1 } },
        "sink": { "type": "stdout", "config": {} }
    }})
    .to_string();
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let load = |origin: BodyOrigin, refs: ServeReferencePolicy| {
        let body = body.clone();
        async move {
            load_submission_with(&body, ConfigFormat::Json, None, None, origin, None, &refs)
                .await
                .unwrap()
        }
    };
    let pinned = load(caller, ServeReferencePolicy::default()).await;
    assert_eq!(
        pinned.nodes[0].source.config["ignore_discovered_servers"],
        true
    );
    assert!(uses_pin_switch(None, &pinned.nodes));
    let trusted = load(BodyOrigin::Trusted, ServeReferencePolicy::default()).await;
    assert_eq!(
        trusted.nodes[0].source.config["ignore_discovered_servers"],
        false
    );
    let listed = ServeReferencePolicy::from_args(&ReferenceArgs {
        allow_url_host: vec!["*.example.com".into()],
        ..Default::default()
    })
    .unwrap();
    let open = load(caller, listed).await;
    assert_eq!(
        open.nodes[0].source.config["ignore_discovered_servers"],
        false
    );
    assert!(uses_pin_switch(
        Some(&json!({ "nodes": { "a": { "type": "nats" } } })),
        &[]
    ));
    assert!(!uses_pin_switch(Some(&json!({ "type": "stdout" })), &[]));
}

#[cfg(all(
    feature = "source-kafka",
    feature = "sink-kafka",
    feature = "sink-stdout"
))]
#[tokio::test]
async fn caller_kafka_and_oracle_need_a_host_allow_list() {
    use crate::cli::ReferenceArgs;
    use crate::serve::references::ServeReferencePolicy;
    let kafka = json!({ "type": "kafka", "config": {
        "brokers": "k.example.com:9092", "topics": ["t"], "group_id": "g", "max_messages": 1 } });
    let kafka_sink = json!({ "type": "kafka", "config": {
        "brokers": "k.example.com:9092", "topic": "t" } });
    let stdout = json!({ "type": "stdout", "config": {} });
    let bodies = [
        json!({ "version": 1, "pipeline": { "source": kafka, "sink": stdout } }),
        json!({ "version": 1, "pipeline": { "source": kafka, "sink": kafka_sink } }),
        json!({ "version": 1, "pipeline": { "source": kafka, "sink": stdout,
            "dlq": { "sink": kafka_sink } } }),
    ];
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let listed = ServeReferencePolicy::from_args(&ReferenceArgs {
        allow_url_host: vec!["*.example.com".into()],
        ..Default::default()
    })
    .unwrap();
    for body in bodies {
        let body = body.to_string();
        let load = |origin: BodyOrigin, refs: &ServeReferencePolicy| {
            let body = body.clone();
            let refs = refs.clone();
            async move {
                load_submission_with(&body, ConfigFormat::Json, None, None, origin, None, &refs)
                    .await
            }
        };
        let err = load(caller, &ServeReferencePolicy::default())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains("`kafka` client") && m.contains("--allow-url-host")),
            "{body}: {err:?}"
        );
        load(caller, &listed).await.unwrap();
        load(BodyOrigin::Trusted, &ServeReferencePolicy::default())
            .await
            .unwrap();
    }
}

#[cfg(all(feature = "source-oracle", feature = "sink-stdout"))]
#[tokio::test]
async fn caller_oracle_needs_a_host_allow_list() {
    use crate::serve::references::ServeReferencePolicy;
    let body = json!({ "version": 1, "pipeline": {
        "source": { "type": "oracle", "config": {
            "host": "o.example.com", "service_name": "S", "username": "u", "password": "p",
            "query": "SELECT 1 FROM dual" } },
        "sink": { "type": "stdout", "config": {} }
    }})
    .to_string();
    let err = load_submission_with(
        &body,
        ConfigFormat::Json,
        None,
        None,
        BodyOrigin::Caller {
            allow_subprocess: false,
        },
        None,
        &ServeReferencePolicy::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, ServeError::Forbidden(m) if m.contains("`oracle` client")),
        "{err:?}"
    );
}

#[cfg(all(
    feature = "lineage-kafka",
    feature = "source-csv",
    feature = "sink-stdout"
))]
#[tokio::test]
async fn a_caller_kafka_lineage_transport_needs_a_host_allow_list() {
    use crate::serve::references::ServeReferencePolicy;
    let body = json!({ "version": 1,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": "in.csv" } },
            "sink": { "type": "stdout", "config": {} } },
        "lineage": { "namespace": "ns", "transport": { "type": "kafka", "config": {
            "brokers": "k.example.com:9092", "topic": "ol" } } }
    })
    .to_string();
    let err = load_submission_with(
        &body,
        ConfigFormat::Json,
        None,
        None,
        BodyOrigin::Caller {
            allow_subprocess: false,
        },
        None,
        &ServeReferencePolicy::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, ServeError::Forbidden(m) if m.contains("`kafka` client")),
        "{err:?}"
    );
}

/// A host in a submitted config is judged as the client dials it: a host
/// holding characters no host name can (a control character, a format
/// character the URL parser would drop, an IPv6 zone) is refused, whichever
/// grammar the field is written in.
#[cfg(all(
    feature = "source-mongodb",
    feature = "source-kafka",
    feature = "source-mssql",
    feature = "sink-stdout"
))]
#[tokio::test]
async fn caller_hosts_are_judged_as_the_client_dials_them() {
    use crate::cli::ReferenceArgs;
    use crate::serve::references::ServeReferencePolicy;
    let caller = BodyOrigin::Caller {
        allow_subprocess: false,
    };
    let listed = ServeReferencePolicy::from_args(&ReferenceArgs {
        allow_url_host: vec!["*.example.com".into()],
        ..Default::default()
    })
    .unwrap();
    let stdout = json!({ "type": "stdout", "config": {} });
    let body =
        |source: Value| json!({ "version": 1, "pipeline": { "source": source, "sink": stdout } });
    let mongo = |uri: &str| {
        body(json!({ "type": "mongodb", "config": {
            "connection_uri": uri, "database": "app", "collection": "c" } }))
    };
    let kafka = |brokers: &str| {
        body(json!({ "type": "kafka", "config": {
            "brokers": brokers, "topics": ["t"], "group_id": "g", "max_messages": 1 } }))
    };
    let mssql = |cs: &str| {
        body(json!({ "type": "mssql", "config": {
            "connection_string": cs, "query": "SELECT 1" } }))
    };
    for doc in [
        mongo("mongodb://a\u{AD}b.example.com/?directConnection=true"),
        mongo("mongodb://7\r\rcccc6\u{19D}&.7/?directConnection=true"),
        kafka("k.example.com:9092,a\u{AD}.example.com:9092"),
        kafka("k.example.com:9092,a\tb.example.com:9092"),
        mssql("Server=a\rb.example.com;Database=d;User Id=u;Password=p"),
        mssql("Server=x.example.co\u{200B}m;Database=d;User Id=u;Password=p"),
    ] {
        let text = doc.to_string();
        let err =
            load_submission_with(&text, ConfigFormat::Json, None, None, caller, None, &listed)
                .await
                .unwrap_err();
        assert!(matches!(&err, ServeError::Forbidden(_)), "{text}: {err:?}");
    }
    for doc in [
        mongo("mongodb://db.example.com/?directConnection=true"),
        kafka("k1.example.com:9092, k2.example.com:9092"),
        mssql("Server=tcp:db.example.com,1433;Database=d;User Id=u;Password=p"),
    ] {
        let text = doc.to_string();
        load_submission_with(&text, ConfigFormat::Json, None, None, caller, None, &listed)
            .await
            .unwrap_or_else(|e| panic!("{text}: {e:?}"));
    }
    let zone = mssql("Server=fd00:ec2::254%0;Database=d;User Id=u;Password=p").to_string();
    let open = ServeReferencePolicy::default();
    assert!(
        load_submission_with(&zone, ConfigFormat::Json, None, None, caller, None, &open)
            .await
            .is_err()
    );
}

/// A caller's ClickHouse password may not cross plain HTTP to a non-private
/// host; TLS, loopback and private addresses pass. The screen runs on the
/// expanded nodes (S2): variables, matrix-row overrides, and a password in the
/// URL's userinfo are judged as they will run, and a host it cannot read is
/// refused. (Replaces the raw-document test: the raw document is no longer the
/// judged form.)
#[test]
fn a_caller_clickhouse_password_is_not_sent_over_plain_http_to_a_public_host() {
    let screen = |doc: serde_json::Value| {
        let cfg = crate::config::PipelineConfig::from_value(doc).unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        screen_plaintext_credentials(&cfg, &nodes)
    };
    let cfg = |config: serde_json::Value| {
        serde_json::json!({
            "pipeline": {
                "source": { "type": "clickhouse", "config": config },
                "sink": { "type": "stdout", "config": {} }
            }
        })
    };
    for bad in [
        serde_json::json!({ "url": "http://ch.example.com:8123", "password": "p" }),
        serde_json::json!({ "host": "ch.example.com", "password": "p" }),
        // userinfo is a password too
        serde_json::json!({ "url": "http://u:pw@ch.example.com:8123" }),
        // private DNS names are not recognised as private
        serde_json::json!({ "url": "http://clickhouse:8123", "password": "p" }),
        // a host that cannot be read
        serde_json::json!({ "url": "not a url", "password": "p" }),
    ] {
        assert!(
            matches!(screen(cfg(bad.clone())), Err(ServeError::Forbidden(_))),
            "{bad}"
        );
    }
    for safe in [
        serde_json::json!({ "url": "https://ch.example.com", "password": "p" }),
        serde_json::json!({ "host": "ch.example.com", "tls": true, "password": "p" }),
        serde_json::json!({ "url": "http://127.0.0.1:8123", "password": "p" }),
        serde_json::json!({ "url": "http://10.0.0.5:8123", "password": "p" }),
        serde_json::json!({ "url": "http://ch.example.com:8123" }),
    ] {
        screen(cfg(safe.clone())).unwrap_or_else(|e| panic!("{safe}: {e:?}"));
    }
    // A variable that resolves to a public plain-HTTP url is judged resolved.
    let via_var = serde_json::json!({
        "vars": { "u": "http://public.example.com:8123" },
        "pipeline": {
            "source": { "type": "clickhouse",
                        "config": { "url": "${vars.u}", "password": "p" } },
            "sink": { "type": "stdout", "config": {} }
        }
    });
    assert!(matches!(screen(via_var), Err(ServeError::Forbidden(_))));
    // A matrix row that swaps the url under a template that was https.
    let via_row = serde_json::json!({
        "pipeline": {
            "sources": { "ch": { "type": "clickhouse",
                "config": { "url": "https://ch.example.com", "password": "p" } } },
            "sinks": { "out": { "type": "stdout", "config": {} } }
        },
        "matrix": [{ "id": "r", "source": { "ref": "ch",
                       "config": { "url": "http://public.example.com:8123" } },
                     "sink": { "ref": "out" } }]
    });
    assert!(matches!(screen(via_row), Err(ServeError::Forbidden(_))));
    // `#` in a bare host is refused by validate, and the screen derives the host
    // from the parsed URL, so it is not fooled into treating it as `.localhost`.
    let sneaky = cfg(serde_json::json!({ "host": "evil.example#.localhost", "password": "p" }));
    assert!(matches!(screen(sneaky), Err(ServeError::Forbidden(_))));
}

// ── #1190 SERVE-CORE-L28: a glob screen is bounded, memoized and off-worker ──

#[cfg(unix)]
#[test]
fn a_glob_wider_than_its_budget_is_refused_for_a_caller_and_left_to_the_guard_otherwise() {
    let dir = tempfile::tempdir().unwrap();
    // More entries than a walk may read, in one directory.
    let wide = dir.path().join("wide");
    std::fs::create_dir(&wide).unwrap();
    let r = resolved().expect("the protected set is ready");
    let d = dir.path().display().to_string();
    // A tiny tree is walked to the end.
    std::fs::write(wide.join("a.csv"), "x").unwrap();
    assert!(matches!(
        bounded_glob(&r, &format!("{d}/wide/*.csv")),
        Walked::Clear
    ));
    // A symlink escape is found well inside the budget.
    std::os::unix::fs::symlink("/dev/zero", wide.join("escape")).unwrap();
    assert!(matches!(
        bounded_glob(&r, &format!("{d}/wide/e*")),
        Walked::Escapes
    ));
    // The entry budget: walk with a budget of zero entries by making the
    // counter start spent.
    let mut walk = GlobWalk {
        r: &r,
        started: std::time::Instant::now(),
        entries: GLOB_WALK_ENTRY_LIMIT,
        matches: 0,
        exhausted: false,
    };
    assert!(
        !walk.walk(
            std::path::Path::new("/"),
            &d.split('/')
                .filter(|s| !s.is_empty())
                .chain(["wide", "*.csv"])
                .collect::<Vec<_>>()
        )
    );
    assert!(walk.exhausted, "reading past the entry limit ends the walk");
}

/// PR #1194 review: the glob walk budget belongs to the whole screening pass,
/// so a second wide glob of one submission meets what the first left.
#[cfg(unix)]
#[test]
fn glob_walks_of_one_pass_share_one_budget() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().canonicalize().unwrap().display().to_string();
    for i in 0..3 {
        let sub = dir.path().join(format!("s{i}"));
        std::fs::create_dir(&sub).unwrap();
        for j in 0..5 {
            std::fs::write(sub.join(format!("f{j}.csv")), "x").unwrap();
        }
    }
    let r = resolved().expect("the protected set is ready");
    let pattern = format!("{d}/*/*.csv");
    with_screen_memo(|| {
        assert!(matches!(bounded_glob(&r, &pattern), Walked::Clear));
        let (_, spent) = pass_budget().expect("inside a pass");
        assert!(spent > 0, "the walk's entries are charged to the pass");
        // A spent pass budget makes the next glob give up at once.
        spend_pass_budget(GLOB_WALK_ENTRY_LIMIT);
        assert!(matches!(bounded_glob(&r, &pattern), Walked::Exhausted));
    });
    assert!(pass_budget().is_none(), "the budget ends with the pass");
    // Outside a pass every walk has a budget of its own.
    assert!(matches!(bounded_glob(&r, &pattern), Walked::Clear));
}

/// PR #1194 review: a panic inside a pass does not leave its memo behind.
#[test]
fn a_panicking_screening_pass_clears_its_memo() {
    let caught = std::panic::catch_unwind(|| with_screen_memo(|| panic!("boom")));
    assert!(caught.is_err());
    assert!(screen_memo_get("/x", Access::Write, true).is_none());
    assert!(pass_budget().is_none());
    let outer = with_screen_memo(|| 1);
    assert_eq!(outer, 1);
}

#[test]
fn screening_memoizes_a_repeated_path_within_one_pass() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.csv").display().to_string();
    std::fs::write(&path, "x").unwrap();
    with_screen_memo(|| {
        assert!(screen_memo_get(&path, Access::Read { recursive: false }, true).is_none());
        let first = path_protected(&path, Access::Read { recursive: false }, true);
        assert_eq!(
            screen_memo_get(&path, Access::Read { recursive: false }, true),
            Some(first)
        );
        // Another access or origin is its own answer.
        assert!(screen_memo_get(&path, Access::Write, true).is_none());
        assert!(screen_memo_get(&path, Access::Read { recursive: false }, false).is_none());
    });
    assert!(
        screen_memo_get(&path, Access::Read { recursive: false }, true).is_none(),
        "the memo ends with the pass"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_screens_run_off_the_async_worker_on_a_multi_thread_runtime() {
    // block_in_place panics on a current-thread runtime, so reaching here
    // and returning the value proves the flavor guard and the offload.
    assert_eq!(offload(|| 7), 7);
}

#[tokio::test]
async fn blocking_screens_run_in_place_on_a_current_thread_runtime() {
    assert_eq!(offload(|| 7), 7);
}

/// #1194 review (S3): the hosts an operator wrote into a template body are
/// listed; a value a caller supplied, and a host from a token, never are.
#[test]
fn operator_written_hosts_skip_caller_values_and_tokens() {
    let doc = serde_json::json!({
        "pipeline": {
            "source": {"type": "rest", "config": {
                "url": "http://Billing.Internal:8080/v1",
                "auth": {"type": "oauth2", "config": {"token_url": "https://idp.corp.example/token"}},
                "other": "https://${param.host}/x",
            }},
            "sink": {"type": "http", "config": {"url": "http://10.9.9.9/in"}},
        }
    });
    let mut fields = crate::params::CallerFields::default();
    fields.insert("/pipeline/sink/config/url", "sink_url");
    let hosts = operator_written_hosts(&doc, &fields);
    assert!(hosts.contains(&"billing.internal".to_string()), "{hosts:?}");
    assert!(hosts.contains(&"idp.corp.example".to_string()), "{hosts:?}");
    assert!(!hosts.iter().any(|h| h.contains("10.9.9.9")), "{hosts:?}");
    assert!(!hosts.iter().any(|h| h.contains("${")), "{hosts:?}");
    // With no caller values the sink's host is the operator's.
    let all = operator_written_hosts(&doc, &crate::params::CallerFields::default());
    assert!(all.contains(&"10.9.9.9".to_string()), "{all:?}");
}

/// A tenant's connector host that is private is refused at submit, by literal
/// (and by resolution, which the core policy tests cover); a public or an
/// unresolvable name passes, and a policy that does not refuse private hosts
/// never resolves.
#[test]
fn a_dialled_host_is_checked_by_literal_and_resolution_for_a_tenant() {
    use faucet_core::resolve::{ReferencePolicy, ResourceKind, ResourceRef};
    let tenant = ReferencePolicy::open().with_local_hosts_refused([]);
    let r = |v: &str| ResourceRef::new("/host", ResourceKind::Url, v);
    assert!(check_resolving(&tenant, &r("postgres://10.1.2.3/db")).is_err());
    assert!(check_resolving(&tenant, &r("postgres://localhost/db")).is_err());
    assert!(check_resolving(&tenant, &r("http://faucet-no-such-host.invalid/x")).is_ok());
    assert!(check_url_resolving(&tenant, "http://192.168.0.5/x").is_err());
    assert!(check_url_resolving(&ReferencePolicy::open(), "http://192.168.0.5/x").is_ok());
}

/// PR #1194 round 3 (R3-2): with the memo active, the same text under two
/// grammars is resolved under each (a counting resolver sees both), and an
/// answer the memo holds for one grammar is not reused for the other.
#[test]
fn the_dns_memo_is_not_shared_between_grammars_in_one_pass() {
    use faucet_core::resolve::{ReferencePolicy, ResourceKind, ResourceRef, UrlSyntax};
    let seen = std::rc::Rc::new(std::cell::RefCell::new(Vec::<String>::new()));
    let log = seen.clone();
    let _lookup = set_test_lookup(std::rc::Rc::new(move |host: &str| {
        log.borrow_mut().push(host.to_string());
        Ok(vec!["93.184.216.34:0".parse().unwrap()])
    }));
    let tenant = ReferencePolicy::open().with_local_hosts_refused([]);
    let value = "http://pub.test:9092";
    with_screen_memo(|| {
        let plain = ResourceRef::new("/u", ResourceKind::Url, value);
        let list =
            ResourceRef::new("/u", ResourceKind::Url, value).with_syntax(Some(UrlSyntax::UrlList));
        check_resolving(&tenant, &plain).unwrap();
        check_resolving(&tenant, &plain).unwrap();
        assert_eq!(seen.borrow().len(), 1, "the same grammar reuses its answer");
        check_resolving(&tenant, &list).unwrap();
        assert_eq!(
            seen.borrow().len(),
            2,
            "another grammar is resolved again: {:?}",
            seen.borrow()
        );
    });
}

/// PR #1194 round 2 (R2S5): one value screened under two grammars is resolved
/// under each: the memo key carries the kind and the syntax.
#[test]
fn the_dns_memo_keeps_the_grammar_apart() {
    use faucet_core::resolve::{ResourceKind, UrlSyntax};
    let v = "db.example.com:5432";
    let plain = dns_memo_key(ResourceKind::Url, None, v);
    assert_ne!(
        plain,
        dns_memo_key(ResourceKind::Url, Some(UrlSyntax::UrlList), v)
    );
    assert_ne!(
        dns_memo_key(ResourceKind::Url, Some(UrlSyntax::Ado), v),
        dns_memo_key(ResourceKind::Url, Some(UrlSyntax::UrlList), v)
    );
    assert_ne!(plain, dns_memo_key(ResourceKind::Path, None, v));
    assert_eq!(plain, dns_memo_key(ResourceKind::Url, None, v));
}

/// `**` walks zero or more directories, a literal segment is followed only
/// when it exists, and a pattern that names nothing is clear.
#[cfg(unix)]
#[test]
fn a_recursive_glob_walks_every_directory_below_its_base() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().canonicalize().unwrap().display().to_string();
    let deep = dir.path().join("a").join("b");
    std::fs::create_dir_all(&deep).unwrap();
    std::fs::write(deep.join("f.csv"), "x").unwrap();
    std::fs::write(dir.path().join("top.csv"), "x").unwrap();
    let r = resolved().expect("the protected set is ready");
    assert!(matches!(
        bounded_glob(&r, &format!("{d}/**/*.csv")),
        Walked::Clear
    ));
    assert!(matches!(
        bounded_glob(&r, &format!("{d}/missing/*.csv")),
        Walked::Clear
    ));
    // An invalid segment pattern matches nothing.
    assert!(matches!(
        bounded_glob(&r, &format!("{d}/[/x")),
        Walked::Clear
    ));
    // A symlink to a system file below a `**` is found.
    std::os::unix::fs::symlink("/dev/zero", deep.join("escape")).unwrap();
    assert!(matches!(
        bounded_glob(&r, &format!("{d}/**/escape")),
        Walked::Escapes
    ));
}

/// A glob too wide to screen is refused for a caller and left to the
/// per-file guard for a trusted body; memo keys tell accesses apart.
#[cfg(unix)]
#[test]
fn an_exhausted_glob_is_refused_only_for_a_caller() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().canonicalize().unwrap().display().to_string();
    std::fs::write(dir.path().join("a.csv"), "x").unwrap();
    let r = resolved().expect("the protected set is ready");
    let pattern = format!("{d}/*.csv");
    with_screen_memo(|| {
        spend_pass_budget(GLOB_WALK_ENTRY_LIMIT);
        assert!(glob_match_escapes(&r, &pattern, true));
        assert!(!glob_match_escapes(&r, &pattern, false));
    });
    assert!(
        !glob_match_escapes(&r, &pattern, true),
        "a fresh walk is clear"
    );
    with_screen_memo(|| {
        screen_memo_put("p", Access::Read { recursive: false }, true, true);
        screen_memo_put("p", Access::Read { recursive: true }, true, false);
        screen_memo_put("p", Access::Write, true, true);
        assert_eq!(
            screen_memo_get("p", Access::Read { recursive: false }, true),
            Some(true)
        );
        assert_eq!(
            screen_memo_get("p", Access::Read { recursive: true }, true),
            Some(false)
        );
        assert_eq!(screen_memo_get("p", Access::Write, true), Some(true));
        assert_eq!(screen_memo_get("p", Access::Write, false), None);
    });
}
