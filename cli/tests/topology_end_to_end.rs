//! Topology mode (#71 / #72) end-to-end tests: fan-out (tee), fan-in (merge),
//! and cross-source join, plus the config-validation error paths.
//!
//! Binary-driven tests exercise the `run` / `validate` / `preview` command
//! wiring via `assert_cmd`; the error-path tests call
//! `faucet_cli::topology::build_topology` directly to assert the typed
//! `CliError` variants.
#![cfg(all(
    feature = "source-csv",
    feature = "sink-jsonl",
    feature = "sink-stdout",
    feature = "transforms"
))]

use assert_cmd::Command;
use predicates::str::contains;
use std::fs;
use std::path::Path;
use tempfile::TempDir;

fn write(path: &Path, body: &str) {
    fs::write(path, body).unwrap();
}

fn orders_csv(dir: &Path) -> std::path::PathBuf {
    let p = dir.join("orders.csv");
    write(
        &p,
        "order_id,country_code,amount\n1,US,10\n2,US,5\n3,IN,7\n4,DE,3\n",
    );
    p
}

fn countries_csv(dir: &Path) -> std::path::PathBuf {
    let p = dir.join("countries.csv");
    write(&p, "code,country\nUS,United States\nIN,India\nDE,Germany\n");
    p
}

// ── tee (fan-out) ─────────────────────────────────────────────────────────────

#[test]
fn tee_fans_out_to_two_sinks() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: tee_test
pipeline:
  sources:
    orders: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    a: {{ type: jsonl, config: {{ path: {a} }} }}
    b: {{ type: jsonl, config: {{ path: {b} }} }}
  nodes:
    # `config` inline override (deep-merged onto the template) + a transform node.
    src: {{ kind: source, ref: orders, config: {{ batch_size: 2 }} }}
    norm: {{ kind: transform, transforms: [ {{ type: keys_case, config: {{ mode: snake }} }} ] }}
    fan: {{ kind: tee, channel_capacity: 2, fanout: 2 }}
    # `type` inline override (same kind as the template — exercises the override path).
    wa: {{ kind: sink, ref: a, type: jsonl }}
    wb: {{ kind: sink, ref: b }}
  edges:
    - {{ from: src, to: norm }}
    - {{ from: norm, to: fan }}
    - {{ from: fan, to: wa }}
    - {{ from: fan, to: wb }}
"#,
            csv = csv.display(),
            a = a.display(),
            b = b.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run"])
        .arg(&cfg)
        .assert()
        .success()
        .stderr(contains("2 sink node"));

    assert_eq!(fs::read_to_string(&a).unwrap().lines().count(), 4);
    assert_eq!(fs::read_to_string(&b).unwrap().lines().count(), 4);
}

// ── merge (fan-in) ────────────────────────────────────────────────────────────

#[test]
fn merge_fans_in_two_sources() {
    let dir = TempDir::new().unwrap();
    let orders = orders_csv(dir.path());
    let countries = countries_csv(dir.path());
    let out = dir.path().join("combined.jsonl");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: merge_test
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {orders} }} }}
    c: {{ type: csv, config: {{ path: {countries} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    ro: {{ kind: source, ref: o }}
    rc: {{ kind: source, ref: c }}
    m: {{ kind: merge }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: ro, to: m }}
    - {{ from: rc, to: m }}
    - {{ from: m, to: w }}
"#,
            orders = orders.display(),
            countries = countries.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run"])
        .arg(&cfg)
        .assert()
        .success();

    // 4 orders + 3 countries.
    assert_eq!(fs::read_to_string(&out).unwrap().lines().count(), 7);
}

// ── join ───────────────────────────────────────────────────────────────────────

#[test]
fn join_enriches_orders_with_country() {
    let dir = TempDir::new().unwrap();
    let orders = orders_csv(dir.path());
    let countries = countries_csv(dir.path());
    let out = dir.path().join("enriched.jsonl");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: join_test
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {orders} }} }}
    c: {{ type: csv, config: {{ path: {countries} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    ro: {{ kind: source, ref: o }}
    rc: {{ kind: source, ref: c }}
    j:
      kind: join
      mode: left
      build: {{ edge: c_in, key: code }}
      probe: {{ edge: o_in, key: country_code }}
      project:
        - {{ from: country, as: country_name }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: rc, to: j, as: c_in }}
    - {{ from: ro, to: j, as: o_in }}
    - {{ from: j, to: w }}
"#,
            orders = orders.display(),
            countries = countries.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run"])
        .arg(&cfg)
        .assert()
        .success();

    let body = fs::read_to_string(&out).unwrap();
    assert_eq!(body.lines().count(), 4);
    assert!(body.contains("\"country_name\":\"United States\""));
    assert!(body.contains("\"country_name\":\"India\""));
    assert!(body.contains("\"country_name\":\"Germany\""));
}

// ── validate + preview ──────────────────────────────────────────────────────────

#[test]
fn validate_reports_topology_summary() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("o.jsonl");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: validate_test
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["validate"])
        .arg(&cfg)
        .assert()
        .success()
        .stdout(contains("2 node(s), 1 edge(s) — valid"));
}

/// #844: `validate --no-secrets` on a topology is offline — it checks each
/// node's connector config without building the connector, so an unreachable
/// Postgres host is never resolved and a SQLite database file is never created.
#[cfg(all(feature = "sink-postgres", feature = "sink-sqlite"))]
#[test]
fn validate_builds_no_sink_connector() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let db = dir.path().join("fresh.db");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: offline_validate
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    pg:
      type: postgres
      config:
        connection_url: postgres://u:p@faucet-844.invalid:5432/db
        table_name: orders
        column_mapping: auto_map
    lite:
      type: sqlite
      config:
        database_url: "sqlite:{db}?mode=rwc"
        table_name: orders
        column_mapping: auto_map
  nodes:
    s: {{ kind: source, ref: o }}
    t: {{ kind: tee }}
    a: {{ kind: sink, ref: pg }}
    b: {{ kind: sink, ref: lite }}
  edges:
    - {{ from: s, to: t }}
    - {{ from: t, to: a }}
    - {{ from: t, to: b }}
"#,
            csv = csv.display(),
            db = db.display(),
        ),
    );

    let started = std::time::Instant::now();
    Command::cargo_bin("faucet")
        .unwrap()
        .current_dir(dir.path())
        .args(["validate", "--no-secrets", "--no-env-file"])
        .arg(&cfg)
        .assert()
        .success()
        .stdout(contains("4 node(s), 3 edge(s) — valid"));
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "validation took {:?} — it must not wait on the network",
        started.elapsed()
    );
    assert!(!db.exists(), "validate created the SQLite database file");
    let leftovers: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n != "orders.csv" && n != "faucet.yaml")
        .collect();
    assert!(leftovers.is_empty(), "validate wrote files: {leftovers:?}");
}

#[test]
fn preview_prints_source_records() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("o.jsonl");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: preview_test
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["preview", "--limit", "2"])
        .arg(&cfg)
        .assert()
        .success()
        .stdout(contains("order_id"));
}

// ── error paths (direct calls) ───────────────────────────────────────────────────

use faucet_cli::auth_catalog::build_auth_catalog;
use faucet_cli::config::PipelineConfig;
use faucet_cli::error::CliError;
use faucet_cli::topology::build_topology;

fn parse(yaml: &str) -> PipelineConfig {
    PipelineConfig::from_text(yaml, Path::new("test.yaml")).expect("parses")
}

#[tokio::test]
async fn rejects_matrix_and_nodes_together() {
    let cfg = parse(
        r#"version: 1
name: both
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
matrix:
  - id: extra
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err();
    assert!(matches!(err, CliError::MatrixAndNodesBothPresent));
}

#[tokio::test]
async fn rejects_edge_to_unknown_node() {
    let cfg = parse(
        r#"version: 1
name: badedge
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: ghost }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err();
    assert!(
        matches!(err, CliError::EdgeEndpointMissing { ref name, .. } if name == "ghost"),
        "{err:?}"
    );
}

#[tokio::test]
async fn rejects_unknown_template_ref() {
    let cfg = parse(
        r#"version: 1
name: badref
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source, ref: nonexistent }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err();
    assert!(matches!(err, CliError::UnknownTemplate { .. }), "{err:?}");
}

#[tokio::test]
async fn rejects_edge_from_unknown_node() {
    let cfg = parse(
        r#"version: 1
name: badfrom
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: ghost, to: w }
    - { from: s, to: w }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err();
    assert!(
        matches!(err, CliError::EdgeEndpointMissing { ref name, .. } if name == "ghost"),
        "{err:?}"
    );
}

#[tokio::test]
async fn preview_rejects_matrix_and_nodes() {
    let cfg = parse(
        r#"version: 1
name: pv_both
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
matrix:
  - id: extra
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = faucet_cli::topology::preview(&cfg, &auth, 5, false)
        .await
        .unwrap_err();
    assert!(matches!(err, CliError::MatrixAndNodesBothPresent));
}

#[tokio::test]
async fn preview_errors_when_no_source_node() {
    // A nodes map with no `source` kind: preview finds nothing to emit.
    let cfg = parse(
        r#"version: 1
name: pv_nosrc
pipeline:
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    w: { kind: sink, ref: out }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = faucet_cli::topology::preview(&cfg, &auth, 5, false)
        .await
        .unwrap_err();
    assert!(matches!(err, CliError::InvalidTopology { .. }), "{err:?}");
}

#[tokio::test]
async fn run_topology_direct_with_uncancelled_token() {
    // Exercises `run_topology` directly (records-written mapping + the cancel
    // branch) with a non-cancelled token.
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("o.jsonl");
    let cfg = parse(&format!(
        r#"version: 1
name: direct_run
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
        csv = csv.display(),
        out = out.display()
    ));
    let auth = build_auth_catalog(None).unwrap();
    let cancel = faucet_core::CancellationToken::new();
    let summary = faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions {
            cancel: Some(cancel),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(summary.invocations.len(), 1);
    assert_eq!(summary.invocations[0].records_written, 4);
    assert_eq!(summary.invocations[0].row_id, "w");
}

/// A `profiling:` block applies per sink node in topology mode (#708): the
/// baseline is keyed `{pipeline}::{node}`, a drifted run is flagged, and
/// `on_drift: fail` marks that node failed in the summary.
#[tokio::test]
async fn profiling_applies_per_sink_node() {
    use faucet_core::StateStore;
    let dir = TempDir::new().unwrap();
    let csv = dir.path().join("orders.csv");
    let out = dir.path().join("o.jsonl");
    let state = dir.path().join("state");
    let config = |on_drift: &str| {
        parse(&format!(
            r#"version: 1
name: topo_prof
profiling: {{ min_history: 2, window: 5, on_drift: {on_drift} }}
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out}, append: false }} }}
  state: {{ type: file, config: {{ path: {state} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display(),
            state = state.display()
        ))
    };
    async fn run(cfg: PipelineConfig) -> faucet_cli::executor::RunSummary {
        let auth = build_auth_catalog(None).unwrap();
        faucet_cli::topology::run_topology(
            &cfg,
            &auth,
            faucet_cli::topology::TopologyRunOptions::default(),
        )
        .await
        .unwrap()
    }
    for _ in 0..2 {
        write(
            &csv,
            "order_id,country_code,amount\n1,US,10\n2,US,5\n3,IN,7\n4,DE,3\n",
        );
        let summary = run(config("warn")).await;
        assert!(!summary.had_failures(), "{summary:?}");
    }
    let store = faucet_core::FileStateStore::new(&state);
    let key = faucet_cli::profiling::profiling_state_key("topo_prof::w");
    let history = faucet_cli::profiling::ProfileHistory::from_value(
        store
            .get(&key)
            .await
            .unwrap()
            .expect("baseline keyed by sink node"),
    );
    assert_eq!(history.runs.len(), 2);
    assert!(
        history
            .latest()
            .unwrap()
            .profile
            .columns
            .contains_key("country_code")
    );

    // Every country changes: `country_code` drifts; under `fail` the node fails.
    write(
        &csv,
        "order_id,country_code,amount\n1,BR,10\n2,BR,5\n3,BR,7\n4,BR,3\n",
    );
    let summary = run(config("fail")).await;
    assert!(summary.had_failures(), "{summary:?}");
    let err = summary.invocations[0].error.clone().unwrap();
    assert!(
        err.contains("Profile drift") && err.contains("country_code"),
        "{err}"
    );
    assert_eq!(summary.invocations[0].row_id, "w");
    // The failing run stays out of the baseline (#789 CLI-173).
    let history =
        faucet_cli::profiling::ProfileHistory::from_value(store.get(&key).await.unwrap().unwrap());
    assert_eq!(history.runs.len(), 2);
    assert!(history.latest().unwrap().drift.is_empty());

    // A preview never touches the baseline.
    let auth = build_auth_catalog(None).unwrap();
    faucet_cli::topology::run_topology(
        &config("warn"),
        &auth,
        faucet_cli::topology::TopologyRunOptions {
            dry_run: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let history =
        faucet_cli::profiling::ProfileHistory::from_value(store.get(&key).await.unwrap().unwrap());
    assert_eq!(history.runs.len(), 2);
}

/// An `sla:` block is evaluated per sink node in topology mode (#459): the
/// node's history is kept under `{pipeline}::{node}`.
#[tokio::test]
async fn sla_history_is_kept_per_sink_node() {
    use faucet_core::StateStore;
    let dir = TempDir::new().unwrap();
    let csv = dir.path().join("orders.csv");
    write(&csv, "order_id,amount\n1,10\n2,5\n");
    let state = dir.path().join("state");
    let cfg = parse(&format!(
        r#"version: 1
name: topo_sla
sla: {{ max_staleness_secs: 3600, min_rows_per_run: 1 }}
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out}, append: false }} }}
  state: {{ type: file, config: {{ path: {state} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
        csv = csv.display(),
        out = dir.path().join("o.jsonl").display(),
        state = state.display()
    ));
    let auth = build_auth_catalog(None).unwrap();
    let summary = faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions::default(),
    )
    .await
    .unwrap();
    assert!(!summary.had_failures(), "{summary:?}");
    let store = faucet_core::FileStateStore::new(&state);
    let key = faucet_cli::sla::state::sla_state_key("topo_sla::w");
    assert!(
        store.get(&key).await.unwrap().is_some(),
        "SLA history keyed by sink node"
    );
}

#[tokio::test]
async fn rejects_missing_default_template() {
    // A source node with no `ref` defaults to the `default` template; with only
    // a named template and no legacy `pipeline.source`, that is a MissingTemplate.
    let cfg = parse(
        r#"version: 1
name: nodefault
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err();
    assert!(matches!(err, CliError::MissingTemplate { .. }), "{err:?}");
}

// ── run-command coverage: state, on_error, output formats, failures ──────────────

#[test]
fn run_with_state_and_stop_on_error() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("o.jsonl");
    let state = dir.path().join("state");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: state_stop
execution:
  on_error: stop
pipeline:
  state: {{ type: file, config: {{ path: {state} }} }}
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            state = state.display(),
            csv = csv.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run"])
        .arg(&cfg)
        .assert()
        .success();
    assert_eq!(fs::read_to_string(&out).unwrap().lines().count(), 4);
}

#[test]
fn run_output_json_and_ndjson() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("o.jsonl");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: outfmt
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", "--output", "json"])
        .arg(&cfg)
        .assert()
        .success()
        .stdout(contains("totals"));

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", "--output", "ndjson"])
        .arg(&cfg)
        .assert()
        .success()
        .stdout(contains("\"row_id\""));
}

#[test]
fn run_with_dlq_block() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("o.jsonl");
    let dlq = dir.path().join("dlq.jsonl");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: dlq_topo
pipeline:
  dlq:
    sink: {{ type: jsonl, config: {{ path: {dlq} }} }}
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            dlq = dlq.display(),
            csv = csv.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run"])
        .arg(&cfg)
        .assert()
        .success();
    // Happy path: everything written to the main sink, nothing to the DLQ.
    assert_eq!(fs::read_to_string(&out).unwrap().lines().count(), 4);
}

#[test]
fn run_reports_node_failure_under_continue() {
    // A source pointed at a missing file fails; under the default `continue`
    // policy the run exits non-zero with a TopologyHadFailures error.
    let dir = TempDir::new().unwrap();
    let out = dir.path().join("o.jsonl");
    let missing = dir.path().join("does_not_exist.csv");
    let cfg = dir.path().join("faucet.yaml");
    write(
        &cfg,
        &format!(
            r#"version: 1
name: failrun
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {missing} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            missing = missing.display(),
            out = out.display()
        ),
    );

    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run"])
        .arg(&cfg)
        .assert()
        .failure();
}

#[tokio::test]
async fn rejects_invalid_graph_arity() {
    // A source with an incoming edge is an arity violation caught by the core
    // validator and surfaced as InvalidTopology.
    let cfg = parse(
        r#"version: 1
name: badarity
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
    - { from: w, to: s }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err();
    assert!(matches!(err, CliError::InvalidTopology { .. }), "{err:?}");
}

// ── #456: topology mode must not bypass the governance layer ─────────────────

/// A topology dry run never builds the real sink: a SQLite sink would create
/// its database file (and directory) just to report its dataset URI.
#[tokio::test]
async fn a_topology_dry_run_does_not_build_the_sink() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let db = dir.path().join("out").join("prod.db");
    let cfg = parse(&format!(
        r#"version: 1
name: dry_sqlite
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: sqlite, config: {{ database_url: "sqlite:{db}", table_name: t, create_table: true, column_mapping: auto_map }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
        csv = csv.display(),
        db = db.display()
    ));
    let auth = build_auth_catalog(None).unwrap();
    faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions {
            dry_run: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!db.exists(), "the dry run created the database");
    assert!(
        !dir.path().join("out").exists(),
        "the dry run created its directory"
    );
}

/// #456 C2: `--dry-run` used to be silently ignored in topology mode, so it
/// performed real writes. It must now write nothing.
#[test]
fn dry_run_writes_nothing_in_topology_mode() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("out.jsonl");
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: dry
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display()
        ),
    );
    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", cfg_path.to_str().unwrap(), "--dry-run"])
        .assert()
        .success();
    assert!(
        !out.exists(),
        "--dry-run must not create the destination file"
    );
}

/// #862 H-06: `--limit` on a topology with a `write_mode: overwrite` sink is a
/// sample — it must discard the staged rows, never swap the destination for
/// them.
#[test]
#[cfg(feature = "sink-file")]
fn limit_never_commits_an_overwrite_sink_in_topology_mode() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("out.jsonl");
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: sample
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: file, config: {{ path: {out}, write_mode: overwrite }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display()
        ),
    );
    let lines = |p: &Path| fs::read_to_string(p).unwrap().lines().count();
    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", cfg_path.to_str().unwrap()])
        .assert()
        .success();
    assert_eq!(lines(&out), 4, "a full run replaces the destination");
    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", cfg_path.to_str().unwrap(), "--limit", "1"])
        .assert()
        .success();
    assert_eq!(
        lines(&out),
        4,
        "a --limit sample must leave the overwrite destination unchanged"
    );
}

/// #456 C3: a topology declaring `masking:` must actually mask. Before the fix
/// the block parsed, validated, ran — and PII reached the sink in the clear.
#[test]
#[cfg(feature = "masking")]
fn masking_applies_in_topology_mode() {
    let dir = TempDir::new().unwrap();
    let src = dir.path().join("people.csv");
    write(&src, "id,email\n1,a@b.c\n");
    let out = dir.path().join("masked.jsonl");
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: masked
pipeline:
  masking:
    rules:
      - name: hide-email
        match: {{ fields: [email] }}
        action: {{ type: redact, mask: "***" }}
  sources:
    o: {{ type: csv, config: {{ path: {src} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            src = src.display(),
            out = out.display()
        ),
    );
    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", cfg_path.to_str().unwrap()])
        .assert()
        .success();
    let body = fs::read_to_string(&out).unwrap();
    assert!(body.contains("***"), "email must be masked: {body}");
    assert!(
        !body.contains("a@b.c"),
        "raw PII must not reach the sink: {body}"
    );
}

/// #456 H2: an exactly-once config that cannot be honoured must be rejected
/// rather than silently downgraded to at-least-once. (Since #458 topology mode
/// *does* support exactly-once — this asserts the refusal path still holds when a
/// requirement is unmet.)
#[tokio::test]
async fn rejects_exactly_once_in_topology_mode() {
    let cfg = parse(
        r#"version: 1
name: eo
delivery: exactly_once
pipeline:
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: jsonl, config: { path: /tmp/y.jsonl } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err();
    let msg = err.to_string();
    // The invariant #456 H2 is about: an unsupportable exactly-once config is
    // *refused*, never silently downgraded to at-least-once. Since #458 the
    // refusal is per-node and names the limiting side (here the csv source)
    // instead of rejecting topology mode wholesale.
    assert!(msg.contains("exactly_once"), "{msg}");
    assert!(msg.contains("csv"), "names what is limiting: {msg}");
}

/// #456 H4: `${now.*}` was never resolved in topology mode, so the literal token
/// reached the connector and a dated path became a directory named `${now.date}`.
#[test]
fn now_tokens_resolve_in_topology_mode() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let cfg_path = dir.path().join("faucet.yaml");
    let out_dir = dir.path().join("dt=${now.date}");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: dated
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: "{base}/dt=${{now.date}}/part.jsonl" }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
    stamp:
      kind: transform
      transforms:
        - type: set
          config: {{ values: {{ stamp: "${{now.date}}" }} }}
  edges:
    - {{ from: s, to: stamp }}
    - {{ from: stamp, to: w }}
"#,
            csv = csv.display(),
            base = dir.path().display()
        ),
    );
    Command::cargo_bin("faucet")
        .unwrap()
        .args([
            "run",
            cfg_path.to_str().unwrap(),
            "--clock",
            "2026-03-04T00:00:00Z",
        ])
        .assert()
        .success();
    assert!(
        dir.path().join("dt=2026-03-04/part.jsonl").exists(),
        "the clock must be substituted into the sink path"
    );
    let output = fs::read_to_string(dir.path().join("dt=2026-03-04/part.jsonl")).unwrap();
    let stamps: Vec<_> = output
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["stamp"].clone())
        .collect();
    assert!(!stamps.is_empty());
    assert!(stamps.iter().all(|stamp| stamp == "2026-03-04"));
    assert!(
        !out_dir.exists(),
        "the literal `${{now.date}}` token must never reach the connector"
    );

    let matrix_path = dir.path().join("matrix.yaml");
    let matrix_output = dir.path().join("matrix.jsonl");
    write(
        &matrix_path,
        &format!(
            r#"version: 1
pipeline:
  source: {{ type: csv, config: {{ path: "{csv}" }} }}
  sink: {{ type: jsonl, config: {{ path: "{output}" }} }}
  transforms:
    - type: set
      config: {{ values: {{ stamp: "${{now.date}}" }} }}
"#,
            csv = csv.display(),
            output = matrix_output.display()
        ),
    );
    Command::cargo_bin("faucet")
        .unwrap()
        .args([
            "run",
            matrix_path.to_str().unwrap(),
            "--clock",
            "2026-03-04T00:00:00Z",
        ])
        .assert()
        .success();
    let matrix = fs::read_to_string(matrix_output).unwrap();
    assert_eq!(output, matrix);
}

/// #456 M2 + #459: `validate` must never print a clean bill of health for a
/// block it does not enforce. Every top-level block is applied per sink node
/// now, so the assertion inverts: none of them may be reported as ignored.
#[test]
#[cfg(feature = "lineage")]
fn validate_reports_no_ignored_blocks() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: inert
sla:
  max_staleness_secs: 3600
lineage:
  namespace: test
  transport: {{ type: file, config: {{ path: {ln} }} }}
pipeline:
  state: {{ type: file, config: {{ path: {st} }} }}
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: stdout, config: {{}} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            ln = dir.path().join("lineage.jsonl").display(),
            st = dir.path().join("state").display()
        ),
    );
    let out = Command::cargo_bin("faucet")
        .unwrap()
        .args(["validate", cfg_path.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&out.get_output().stdout).to_string();
    assert!(
        !stdout.contains("is ignored"),
        "no block may be reported inert: {stdout}"
    );
}

// ── #458 / #459: exactly-once + per-sink-node observability ─────────────────

/// #458: the four atomic-watermark requirements are checked per node at
/// config-load time. The message must name the *limiting* side.
#[tokio::test]
async fn exactly_once_gate_names_the_limiting_side() {
    // A non-deterministic source: csv cannot replay positionally.
    let cfg = parse(
        r#"version: 1
name: eo
delivery: exactly_once
pipeline:
  state: { type: file, config: { path: ./st } }
  sources:
    o: { type: csv, config: { path: /tmp/x.csv } }
  sinks:
    out: { type: sqlite, config: { connection_url: "sqlite::memory:", table: t } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err().to_string();
    assert!(err.contains("csv"), "names the source: {err}");
    assert!(err.contains("deterministic-replay"), "{err}");
}

/// A memory state store cannot carry a commit sequence across a restart.
#[tokio::test]
async fn exactly_once_requires_durable_state() {
    let cfg = parse(
        r#"version: 1
name: eo
delivery: exactly_once
pipeline:
  state: { type: memory, config: {} }
  sources:
    o: { type: postgres-cdc, config: { connection_url: "postgres://x/y", slot: s, publication: p } }
  sinks:
    out: { type: sqlite, config: { connection_url: "sqlite::memory:", table: t } }
  nodes:
    s: { kind: source, ref: o }
    w: { kind: sink, ref: out }
  edges:
    - { from: s, to: w }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err().to_string();
    assert!(err.contains("memory"), "{err}");
    assert!(err.contains("durable"), "{err}");
}

/// Several sources means no sound resume anchor for a watermark, so the gate
/// refuses and points at the keyed-upsert alternative.
#[tokio::test]
async fn exactly_once_refuses_a_multi_source_graph() {
    let cfg = parse(
        r#"version: 1
name: eo
delivery: exactly_once
pipeline:
  state: { type: file, config: { path: ./st } }
  sources:
    a: { type: postgres-cdc, config: { connection_url: "postgres://x/y", slot: s1, publication: p } }
    b: { type: postgres-cdc, config: { connection_url: "postgres://x/y", slot: s2, publication: p } }
  sinks:
    out: { type: sqlite, config: { connection_url: "sqlite::memory:", table: t } }
  nodes:
    sa: { kind: source, ref: a }
    sb: { kind: source, ref: b }
    m: { kind: merge }
    w: { kind: sink, ref: out }
  edges:
    - { from: sa, to: m }
    - { from: sb, to: m }
    - { from: m, to: w }
"#,
    );
    let auth = build_auth_catalog(None).unwrap();
    let err = build_topology(&cfg, &auth).await.unwrap_err().to_string();
    assert!(err.contains("exactly one source node"), "{err}");
    assert!(err.contains("upsert"), "offers the alternative: {err}");
}

/// #459: `resilience:` IS applied in topology mode (it rides the governance set),
/// so it must not be listed as ignored — the earlier warning was wrong.
#[test]
fn validate_does_not_claim_resilience_is_ignored() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: resil
resilience:
  retry: {{ max_attempts: 3 }}
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: stdout, config: {{}} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display()
        ),
    );
    let out = Command::cargo_bin("faucet")
        .unwrap()
        .args(["validate", cfg_path.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&out.get_output().stdout).to_string();
    assert!(
        !stdout.contains("`resilience:` is ignored"),
        "resilience is wired; must not be reported as ignored: {stdout}"
    );
}

/// #459: a sink's inputs are every source that reaches it — one for a linear or
/// tee graph, several for a merge/join. This is what lineage and the catalog now
/// model, so the traversal is asserted directly.
#[test]
fn reaching_sources_maps_each_sink_to_its_inputs() {
    let cfg = parse(
        r#"version: 1
name: reach
pipeline:
  sources:
    a: { type: csv, config: { path: /tmp/a.csv } }
    b: { type: csv, config: { path: /tmp/b.csv } }
  sinks:
    one: { type: jsonl, config: { path: /tmp/1.jsonl } }
    two: { type: jsonl, config: { path: /tmp/2.jsonl } }
  nodes:
    sa: { kind: source, ref: a }
    sb: { kind: source, ref: b }
    m: { kind: merge }
    fan: { kind: tee, fanout: 2 }
    w1: { kind: sink, ref: one }
    w2: { kind: sink, ref: two }
  edges:
    - { from: sa, to: m }
    - { from: sb, to: m }
    - { from: m, to: fan }
    - { from: fan, to: w1 }
    - { from: fan, to: w2 }
"#,
    );
    let reaching = faucet_cli::topology::reaching_sources(&cfg);
    // Both sinks sit downstream of the merge, so both have two inputs.
    assert_eq!(reaching["w1"], vec!["sa".to_string(), "sb".to_string()]);
    assert_eq!(reaching["w2"], vec!["sa".to_string(), "sb".to_string()]);
    // Only sink nodes are keyed.
    assert!(!reaching.contains_key("m"));
    assert!(!reaching.contains_key("sa"));
}

/// A linear graph gives exactly one input per sink — the shape every matrix
/// pipeline has, and the one where column lineage stays expressible.
#[test]
fn reaching_sources_is_one_input_for_a_linear_graph() {
    let cfg = parse(
        r#"version: 1
name: linear
pipeline:
  sources:
    a: { type: csv, config: { path: /tmp/a.csv } }
  sinks:
    one: { type: jsonl, config: { path: /tmp/1.jsonl } }
  nodes:
    s: { kind: source, ref: a }
    t: { kind: transform, transforms: [ { type: keys_case, config: { mode: snake } } ] }
    w: { kind: sink, ref: one }
  edges:
    - { from: s, to: t }
    - { from: t, to: w }
"#,
    );
    let reaching = faucet_cli::topology::reaching_sources(&cfg);
    assert_eq!(reaching["w"], vec!["s".to_string()]);
}

/// #459: with catalog and SLA wired, `validate` must no longer report them as
/// ignored — only genuinely-unwired blocks may appear.
#[test]
fn validate_no_longer_claims_sla_is_ignored() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: inert2
sla:
  max_staleness_secs: 3600
pipeline:
  state: {{ type: file, config: {{ path: {st} }} }}
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: stdout, config: {{}} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            st = dir.path().join("state").display()
        ),
    );
    let out = Command::cargo_bin("faucet")
        .unwrap()
        .args(["validate", cfg_path.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&out.get_output().stdout).to_string();
    assert!(
        !stdout.contains("`sla:` is ignored"),
        "sla is wired per sink node now: {stdout}"
    );
}

/// #459: a merge sink's OpenLineage job must name **both** sources as inputs.
///
/// This is the end-to-end proof, not a unit check of the context builder: it runs
/// a real two-source graph with a file transport and reads the emitted events
/// back. An earlier revision threaded node identities through the builder but
/// never populated them, so every event was silently suppressed — a test that
/// only asserted "the run succeeded" could not tell the difference.
#[test]
#[cfg(feature = "lineage")]
fn lineage_emits_a_job_per_sink_node_with_every_reaching_source() {
    let dir = TempDir::new().unwrap();
    let a = dir.path().join("a.csv");
    let b = dir.path().join("b.csv");
    write(&a, "id,v\n1,x\n2,y\n");
    write(&b, "id,v\n3,z\n");
    let out = dir.path().join("out.jsonl");
    let events = dir.path().join("lineage.jsonl");
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: merged
lineage:
  namespace: test-ns
  transport: {{ type: file, config: {{ path: {ev} }} }}
pipeline:
  sources:
    a: {{ type: csv, config: {{ path: {a} }} }}
    b: {{ type: csv, config: {{ path: {b} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    sa: {{ kind: source, ref: a }}
    sb: {{ kind: source, ref: b }}
    m: {{ kind: merge }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: sa, to: m }}
    - {{ from: sb, to: m }}
    - {{ from: m, to: w }}
"#,
            a = a.display(),
            b = b.display(),
            out = out.display(),
            ev = events.display()
        ),
    );
    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", cfg_path.to_str().unwrap()])
        .assert()
        .success();

    let body = fs::read_to_string(&events).expect("lineage transport wrote events");
    let evs: Vec<serde_json::Value> = body
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("each line is one RunEvent"))
        .collect();
    assert!(!evs.is_empty(), "at least one event: {body}");

    // One job per sink node, named `{pipeline}.{node_id}`.
    for e in &evs {
        assert_eq!(e["job"]["name"], "merged.w", "job per sink node: {e}");
        assert_eq!(e["job"]["namespace"], "test-ns");
    }
    let kinds: Vec<&str> = evs
        .iter()
        .map(|e| e["eventType"].as_str().unwrap_or_default())
        .collect();
    assert!(kinds.contains(&"START"), "START emitted: {kinds:?}");
    assert!(kinds.contains(&"COMPLETE"), "COMPLETE emitted: {kinds:?}");

    // The terminal event names both sources as inputs and carries no column
    // lineage (not derivable across a merge).
    let done = evs
        .iter()
        .find(|e| e["eventType"] == "COMPLETE")
        .expect("terminal event");
    let inputs = done["inputs"].as_array().expect("inputs array");
    assert_eq!(inputs.len(), 2, "both sources are inputs: {done}");
    let mut names: Vec<String> = inputs
        .iter()
        .map(|d| d["name"].as_str().unwrap_or_default().to_string())
        .collect();
    names.sort();
    assert!(
        names[0].ends_with("a.csv") && names[1].ends_with("b.csv"),
        "inputs name the real files: {names:?}"
    );
    assert_eq!(done["outputs"].as_array().map(Vec::len), Some(1));
    let facets = &done["outputs"][0]["facets"];
    assert!(
        facets.get("columnLineage").is_none(),
        "column lineage is not fabricated for a multi-input sink: {facets}"
    );
}

/// A single-source graph is the shape where column lineage stays expressible, so
/// the linear case must keep exactly one input — the check that the N-input
/// change did not turn every job into a fan-in.
#[test]
#[cfg(feature = "lineage")]
fn lineage_keeps_one_input_for_a_linear_graph() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("out.jsonl");
    let events = dir.path().join("lineage.jsonl");
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: linear
lineage:
  namespace: ns
  transport: {{ type: file, config: {{ path: {ev} }} }}
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display(),
            ev = events.display()
        ),
    );
    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", cfg_path.to_str().unwrap()])
        .assert()
        .success();
    let body = fs::read_to_string(&events).unwrap();
    let done: serde_json::Value = body
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|e| e["eventType"] == "COMPLETE")
        .expect("terminal event");
    assert_eq!(done["inputs"].as_array().map(Vec::len), Some(1));
    assert_eq!(done["job"]["name"], "linear.w");
}

/// #459: the catalog records a dataset per source and per sink, plus one edge per
/// (source, sink) pair the graph actually connects — so a merge produces two
/// edges into the same sink, each carrying its own source's volume.
///
/// Read back through `faucet catalog`, which is the surface an operator uses, so
/// the test fails if either the write path or the read path regresses.
#[test]
#[cfg(all(feature = "catalog", feature = "serve-history-sqlite"))]
fn catalog_records_a_dataset_per_node_and_an_edge_per_pair() {
    let dir = TempDir::new().unwrap();
    let a = dir.path().join("a.csv");
    let b = dir.path().join("b.csv");
    write(&a, "id,v\n1,x\n2,y\n");
    write(&b, "id,v\n3,z\n");
    let out = dir.path().join("out.jsonl");
    let store = dir.path().join("catalog.db");
    let cfg_path = dir.path().join("faucet.yaml");
    write(
        &cfg_path,
        &format!(
            r#"version: 1
name: cat-merge
catalog:
  url: sqlite:{store}
pipeline:
  sources:
    a: {{ type: csv, config: {{ path: {a} }} }}
    b: {{ type: csv, config: {{ path: {b} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    sa: {{ kind: source, ref: a }}
    sb: {{ kind: source, ref: b }}
    m: {{ kind: merge }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: sa, to: m }}
    - {{ from: sb, to: m }}
    - {{ from: m, to: w }}
"#,
            a = a.display(),
            b = b.display(),
            out = out.display(),
            store = store.display()
        ),
    );
    Command::cargo_bin("faucet")
        .unwrap()
        .args(["run", cfg_path.to_str().unwrap()])
        .assert()
        .success();

    let listed = Command::cargo_bin("faucet")
        .unwrap()
        .args([
            "catalog",
            "datasets",
            "--config",
            cfg_path.to_str().unwrap(),
            "--json",
        ])
        .assert()
        .success();
    let body = String::from_utf8_lossy(&listed.get_output().stdout).to_string();
    let json: serde_json::Value = serde_json::from_str(&body).expect("--json emits JSON");
    let rows = json
        .get("datasets")
        .and_then(|d| d.as_array())
        .or_else(|| json.as_array())
        .expect("a dataset list");
    let uris: Vec<String> = rows
        .iter()
        .map(|d| d["uri"].as_str().unwrap_or_default().to_string())
        .collect();
    // Both sources and the sink, not just the sink.
    for want in ["a.csv", "b.csv", "out.jsonl"] {
        assert!(
            uris.iter().any(|u| u.ends_with(want)),
            "{want} recorded: {uris:?}"
        );
    }

    // The lineage graph carries one edge per contributing source, and the volumes
    // are per-source (2 + 1) rather than the sink total repeated.
    let shown = Command::cargo_bin("faucet")
        .unwrap()
        .args([
            "catalog",
            "lineage",
            "--config",
            cfg_path.to_str().unwrap(),
            "--json",
        ])
        .assert()
        .success();
    let detail: serde_json::Value =
        serde_json::from_str(&String::from_utf8_lossy(&shown.get_output().stdout)).unwrap();
    let edges = detail["edges"].as_array().expect("edges array");
    assert_eq!(edges.len(), 2, "one edge per contributing source: {detail}");
    for e in edges {
        assert!(
            e["dst_uri"]
                .as_str()
                .unwrap_or_default()
                .ends_with("out.jsonl"),
            "both edges land on the sink: {e}"
        );
    }
    let mut vols: Vec<u64> = edges
        .iter()
        .map(|e| e["last_records"].as_u64().unwrap_or_default())
        .collect();
    vols.sort_unstable();
    assert_eq!(
        vols,
        vec![1, 2],
        "per-source volume, not the sink total: {edges:?}"
    );
}

/// #789 CLI-85: a sink node failed by `profiling.on_drift: fail` is not
/// catalogued as a successful run (its profile still is).
#[tokio::test]
#[cfg(all(feature = "catalog", feature = "serve-history-sqlite"))]
async fn a_node_failed_by_profile_drift_is_not_catalogued_as_a_run() {
    let dir = TempDir::new().unwrap();
    let csv = dir.path().join("orders.csv");
    let out = dir.path().join("o.jsonl");
    let state = dir.path().join("state");
    let store = dir.path().join("catalog.db");
    let config = |on_drift: &str| {
        parse(&format!(
            r#"version: 1
name: topo_prof_cat
catalog: {{ url: "sqlite:{store}" }}
profiling: {{ min_history: 2, window: 5, on_drift: {on_drift} }}
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out}, append: false }} }}
  state: {{ type: file, config: {{ path: {state} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display(),
            state = state.display(),
            store = store.display()
        ))
    };
    let auth = build_auth_catalog(None).unwrap();
    for _ in 0..2 {
        write(&csv, "id,country\n1,US\n2,US\n3,IN\n4,DE\n");
        let s = faucet_cli::topology::run_topology(&config("warn"), &auth, Default::default())
            .await
            .unwrap();
        assert!(!s.had_failures(), "{s:?}");
    }
    write(&csv, "id,country\n1,BR\n2,BR\n3,BR\n4,BR\n");
    let s = faucet_cli::topology::run_topology(&config("fail"), &auth, Default::default())
        .await
        .unwrap();
    assert!(s.had_failures(), "{s:?}");

    let cfg = config("warn");
    let handle = faucet_cli::catalog::connect_from_spec(cfg.catalog.as_ref().unwrap())
        .await
        .unwrap();
    let page = handle
        .store
        .catalog_list_datasets(&faucet_cli::serve::history::catalog::CatalogListFilter {
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    let sink = page
        .datasets
        .iter()
        .find(|d| d.uri.ends_with("o.jsonl"))
        .expect("sink dataset");
    assert_eq!(sink.runs, 2, "the drift-failed run is not counted");
}

/// #789 CLI-81: a topology `--dry-run` writes no dead letters.
#[tokio::test]
#[cfg(feature = "contract")]
async fn a_topology_dry_run_writes_no_dead_letters() {
    let dir = TempDir::new().unwrap();
    let csv = dir.path().join("in.csv");
    write(&csv, "status\nopen\nweird\n");
    let out = dir.path().join("o.jsonl");
    let dlq = dir.path().join("dlq.jsonl");
    let cfg = parse(&format!(
        r#"version: 1
name: topo_dry_dlq
pipeline:
  source: {{ type: csv, config: {{ path: {csv} }} }}
  sink: {{ type: jsonl, config: {{ path: {out} }} }}
  dlq: {{ sink: {{ type: jsonl, config: {{ path: {dlq} }} }} }}
  contract:
    version: "1"
    on_breach: quarantine
    fields:
      - {{ name: status, type: string, enum: [open] }}
  nodes:
    s: {{ kind: source }}
    w: {{ kind: sink }}
  edges:
    - {{ from: s, to: w }}
"#,
        csv = csv.display(),
        out = out.display(),
        dlq = dlq.display()
    ));
    let auth = build_auth_catalog(None).unwrap();
    let summary = faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions {
            dry_run: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!summary.had_failures(), "{summary:?}");
    assert!(!dlq.exists(), "a preview must not write the DLQ");
    assert!(!out.exists());
}

/// A preview emits no lineage; a cancelled run ends each sink node's lineage
/// run with ABORT instead of leaving it RUNNING.
#[tokio::test]
#[cfg(feature = "lineage")]
async fn lineage_skips_previews_and_aborts_cancelled_runs() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("out.jsonl");
    let events = dir.path().join("lineage.jsonl");
    let cfg = parse(&format!(
        r#"version: 1
name: linear
lineage:
  namespace: ns
  transport: {{ type: file, config: {{ path: {ev} }} }}
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
        csv = csv.display(),
        out = out.display(),
        ev = events.display()
    ));
    let auth = build_auth_catalog(None).unwrap();
    faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions {
            dry_run: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!events.exists(), "a preview emits no lineage");

    let cancel = faucet_core::CancellationToken::new();
    cancel.cancel();
    let _ = faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions {
            cancel: Some(cancel),
            ..Default::default()
        },
    )
    .await;
    let kinds: Vec<String> = fs::read_to_string(&events)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["eventType"].to_string())
        .collect();
    assert_eq!(kinds, vec!["\"START\"", "\"ABORT\""], "{kinds:?}");
}

#[tokio::test]
async fn topology_with_pending_undo_refuses_both_normal_and_limited_writes() {
    use faucet_cli::topology::{TopologyRunOptions, run_topology};
    use faucet_core::StateStore;

    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("out.jsonl");
    let state = dir.path().join("state");
    let cfg = parse(&format!(
        r#"version: 1
name: linear
pipeline:
  state: {{ type: file, config: {{ path: {state} }} }}
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
        state = state.display(),
        csv = csv.display(),
        out = out.display(),
    ));
    let store = faucet_core::FileStateStore::new(&state);
    let marker_key = faucet_cli::rollback::state::marker_key("linear::w", "run-one");
    store
        .put(
            &marker_key,
            &serde_json::json!({
                "run_id": "run-one",
                "pipeline": "linear",
                "row": "w",
                "state_key": "linear::w",
                "started_at": "2026-01-01T00:00:00Z",
                "clock": "2026-01-01T00:00:00Z",
                "sink_kind": "sqlite",
                "sink_uri": "sqlite:test",
                "mode": "append",
                "delivery": "at_least_once",
                "run_id_column": "_faucet_run_id",
                "undo": {"applied": true}
            }),
        )
        .await
        .unwrap();
    let auth = build_auth_catalog(None).unwrap();
    for limit in [None, Some(1)] {
        let Err(error) = run_topology(
            &cfg,
            &auth,
            TopologyRunOptions {
                limit,
                ..Default::default()
            },
        )
        .await
        else {
            panic!("a pending undo should refuse the write");
        };
        assert!(error.to_string().contains("interrupted undo"), "{error}");
        assert!(!out.exists());
    }
    let summary = run_topology(
        &cfg,
        &auth,
        TopologyRunOptions {
            dry_run: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!summary.had_failures());
    assert!(!out.exists());
}

/// R321 wiring: the CLI declares a topology's sink destinations static only
/// when nothing can move them (no `params:` and no run-time token in a sink).
#[tokio::test]
async fn topology_destination_static_follows_the_config() {
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let build = |sink_path: String, params: &str| {
        let text = format!(
            "version: 1\nname: t\n{params}pipeline:\n  sources:\n    orders: {{ type: csv, config: {{ path: {csv} }} }}\n  sinks:\n    out: {{ type: jsonl, config: {{ path: \"{sink_path}\" }} }}\n  nodes:\n    src: {{ kind: source, ref: orders }}\n    w: {{ kind: sink, ref: out }}\n  edges:\n    - {{ from: src, to: w }}\n",
            csv = csv.display()
        );
        faucet_cli::config::PipelineConfig::from_text(&text, Path::new("t.yaml")).unwrap()
    };
    let out = dir.path().join("o.jsonl").display().to_string();
    let auth = Default::default();
    let fixed = faucet_cli::topology::build_topology(&build(out.clone(), ""), &auth)
        .await
        .unwrap();
    assert!(fixed.destination_static());
    let dated =
        faucet_cli::topology::build_topology(&build(format!("{out}.${{now.date}}"), ""), &auth)
            .await
            .unwrap();
    assert!(!dated.destination_static());
}

// ── #1168 R168, R306, R307, R308: topology lineage ───────────────────────────

#[cfg(feature = "lineage")]
fn lineage_events(path: &Path) -> Vec<serde_json::Value> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("one RunEvent per line"))
        .collect()
}

/// R168 + R307: a node failed by `profiling.on_drift: fail` ends its lineage
/// run with FAIL (it was COMPLETE), and the terminal event keeps START's
/// nominal start and carries a nominal end.
#[tokio::test]
#[cfg(feature = "lineage")]
async fn profile_drift_failure_ends_the_lineage_run_with_fail_and_keeps_the_nominal_start() {
    let dir = TempDir::new().unwrap();
    let csv = dir.path().join("orders.csv");
    let out = dir.path().join("o.jsonl");
    let state = dir.path().join("state");
    let events = dir.path().join("lineage.jsonl");
    let config = |on_drift: &str| {
        parse(&format!(
            r#"version: 1
name: topo_lin
profiling: {{ min_history: 2, window: 5, on_drift: {on_drift} }}
lineage:
  namespace: ns
  transport: {{ type: file, config: {{ path: {ev} }} }}
pipeline:
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out}, append: false }} }}
  state: {{ type: file, config: {{ path: {state} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
            csv = csv.display(),
            out = out.display(),
            state = state.display(),
            ev = events.display(),
        ))
    };
    let auth = build_auth_catalog(None).unwrap();
    for _ in 0..2 {
        write(
            &csv,
            "order_id,country_code,amount\n1,US,10\n2,US,5\n3,IN,7\n4,DE,3\n",
        );
        let s = faucet_cli::topology::run_topology(
            &config("warn"),
            &auth,
            faucet_cli::topology::TopologyRunOptions::default(),
        )
        .await
        .unwrap();
        assert!(!s.had_failures(), "{s:?}");
    }
    let before = lineage_events(&events).len();
    write(
        &csv,
        "order_id,country_code,amount\n1,BR,10\n2,BR,5\n3,BR,7\n4,BR,3\n",
    );
    let s = faucet_cli::topology::run_topology(
        &config("fail"),
        &auth,
        faucet_cli::topology::TopologyRunOptions::default(),
    )
    .await
    .unwrap();
    assert!(s.had_failures(), "{s:?}");
    let evs: Vec<_> = lineage_events(&events).split_off(before);
    let kinds: Vec<&str> = evs
        .iter()
        .map(|e| e["eventType"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["START", "FAIL"], "{evs:?}");
    let fail = &evs[1];
    let message = fail["run"]["facets"]["errorMessage"]["message"]
        .as_str()
        .unwrap_or_default();
    assert!(message.contains("Profile drift"), "{fail}");
    let nominal = |e: &serde_json::Value| e["run"]["facets"]["nominalTime"].clone();
    assert_eq!(
        nominal(&evs[0])["nominalStartTime"],
        nominal(fail)["nominalStartTime"],
        "the terminal event keeps START's nominal start"
    );
    let start = chrono::DateTime::parse_from_rfc3339(
        nominal(&evs[0])["nominalStartTime"].as_str().unwrap(),
    )
    .unwrap();
    let end =
        chrono::DateTime::parse_from_rfc3339(nominal(fail)["nominalEndTime"].as_str().unwrap())
            .unwrap();
    assert!(end >= start);
}

/// R306: a run the lease refuses emits no lineage at all.
#[tokio::test]
#[cfg(feature = "lineage")]
async fn a_refused_lease_emits_no_lineage_start() {
    use faucet_core::StateStore;
    let dir = TempDir::new().unwrap();
    let csv = orders_csv(dir.path());
    let out = dir.path().join("out.jsonl");
    let state = dir.path().join("state");
    let events = dir.path().join("lineage.jsonl");
    let cfg = parse(&format!(
        r#"version: 1
name: linear
lineage:
  namespace: ns
  transport: {{ type: file, config: {{ path: {ev} }} }}
pipeline:
  state: {{ type: file, config: {{ path: {state} }} }}
  sources:
    o: {{ type: csv, config: {{ path: {csv} }} }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
        ev = events.display(),
        state = state.display(),
        csv = csv.display(),
        out = out.display(),
    ));
    let store: std::sync::Arc<dyn StateStore> =
        std::sync::Arc::new(faucet_core::FileStateStore::new(&state));
    let _held = faucet_cli::pipeline_state::lease::acquire(store, "linear::w", "someone-else")
        .await
        .unwrap();
    let auth = build_auth_catalog(None).unwrap();
    let err = faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, faucet_cli::error::CliError::StateBusy(_)),
        "{err}"
    );
    assert!(
        lineage_events(&events).is_empty(),
        "no START, ABORT or FAIL for a run that was never admitted"
    );
}

/// R308 (+ R307): `emit_on.running` sends a RUNNING heartbeat per sink node in
/// topology mode, with no `outputStatistics` (the graph has no live counter).
#[tokio::test(flavor = "multi_thread")]
#[cfg(all(feature = "lineage", feature = "source-rest"))]
async fn a_topology_sends_a_statistics_free_running_heartbeat() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"data": [{"id": 1}, {"id": 2}]}))
                .set_delay(std::time::Duration::from_millis(3200)),
        )
        .mount(&server)
        .await;
    let dir = TempDir::new().unwrap();
    let out = dir.path().join("out.jsonl");
    let events = dir.path().join("lineage.jsonl");
    let cfg = parse(&format!(
        r#"version: 1
name: beat
lineage:
  namespace: ns
  heartbeat_interval: 1
  emit_on: {{ start: true, running: true, complete: true }}
  transport: {{ type: file, config: {{ path: {ev} }} }}
pipeline:
  sources:
    o:
      type: rest
      config:
        base_url: "{url}"
        path: /items
        records_path: "$.data[*]"
        pagination: {{ type: None }}
  sinks:
    out: {{ type: jsonl, config: {{ path: {out} }} }}
  nodes:
    s: {{ kind: source, ref: o }}
    w: {{ kind: sink, ref: out }}
  edges:
    - {{ from: s, to: w }}
"#,
        url = server.uri(),
        ev = events.display(),
        out = out.display(),
    ));
    let auth = build_auth_catalog(None).unwrap();
    let s = faucet_cli::topology::run_topology(
        &cfg,
        &auth,
        faucet_cli::topology::TopologyRunOptions::default(),
    )
    .await
    .unwrap();
    assert!(!s.had_failures(), "{s:?}");
    let evs = lineage_events(&events);
    let running: Vec<_> = evs.iter().filter(|e| e["eventType"] == "RUNNING").collect();
    assert!(!running.is_empty(), "{evs:?}");
    for r in &running {
        assert_eq!(r["job"]["name"], "beat.w");
        assert!(r["outputs"][0].get("outputFacets").is_none(), "{r}");
    }
    let kinds: Vec<&str> = evs
        .iter()
        .map(|e| e["eventType"].as_str().unwrap())
        .collect();
    assert_eq!(kinds.first(), Some(&"START"));
    assert_eq!(kinds.last(), Some(&"COMPLETE"));
}
