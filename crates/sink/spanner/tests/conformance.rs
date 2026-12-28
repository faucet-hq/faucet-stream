//! `faucet-conformance` battery against the real Spanner sink (via the Cloud
//! Spanner emulator).
//!
//! - check 1 `assert_config_schema_valid_value` (offline);
//! - check 4 `assert_idempotent_replay` — the atomic-watermark path
//!   (`write_batch_idempotent` + `faucet_commit_token`);
//! - check 5 `assert_capabilities_truthful` — Append works, the idempotency
//!   mechanism dedups, and `evolve_schema` is callable.
//!
//! Checks 4–5 require Docker (the emulator via testcontainers).

mod support;

use faucet_conformance::assert_config_schema_valid_value;
use faucet_core::Sink as _;
use faucet_core::{DeleteMarker, WriteMode, WriteSpec};
use faucet_sink_spanner::{SpannerSink, SpannerSinkConfig};

#[test]
fn conformance_config_schema_valid() {
    // Check 1: config schema is structurally valid JSON Schema.
    let schema =
        serde_json::to_value(schemars::schema_for!(SpannerSinkConfig)).expect("schema to value");
    assert_config_schema_valid_value(&schema, "spanner");
}

// ── Descriptor agreement (RFC 0013, Docker) ─────────────────────────────────

/// `new()` opens a session pool, so the built sink needs the emulator.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_descriptor_matches_built_sink() {
    let conn = support::create_database("descriptor", Vec::new()).await;
    let base = serde_json::json!({
        "project_id": conn.project_id,
        "instance": conn.instance,
        "database": conn.database,
        "emulator_host": conn.emulator_host,
        "table_name": "t",
    });
    let mut upsert = base.clone();
    upsert["write_mode"] = serde_json::json!("upsert");
    upsert["key"] = serde_json::json!(["id"]);
    for v in [base, upsert] {
        let cfg: SpannerSinkConfig = serde_json::from_value(v.clone()).unwrap();
        let built = SpannerSink::new(cfg).await.expect("sink");
        faucet_conformance::assert_descriptor_matches_sink(
            &faucet_sink_spanner::DESCRIPTOR,
            "spanner",
            &v,
            &built,
        );
    }
}

/// A fresh database + upsert-configured sink (key = PK), mirroring the
/// postgres conformance setup.
async fn fresh_sink(database: &str) -> SpannerSink {
    let conn = support::create_database(
        database,
        vec!["CREATE TABLE t (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)".to_string()],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "t",
    )
    .with_batch_size(0);
    cfg.connection.emulator_host = conn.emulator_host.clone();
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    };
    SpannerSink::new(cfg).await.expect("sink")
}

/// Like [`fresh_sink`] but configured with the standard `cdc_unwrap` delete
/// marker, so the delete sub-check of `assert_write_modes_with_readback` can drive a
/// keyed removal through the trait.
async fn fresh_sink_delete(database: &str) -> SpannerSink {
    let conn = support::create_database(
        database,
        vec!["CREATE TABLE t (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)".to_string()],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "t",
    )
    .with_batch_size(0);
    cfg.connection.emulator_host = conn.emulator_host.clone();
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: Some(DeleteMarker {
            field: faucet_conformance::doubles::DELETE_MARKER_FIELD.to_string(),
            values: vec![faucet_conformance::doubles::DELETE_MARKER_VALUE.to_string()],
        }),
        rollback: None,
    };
    SpannerSink::new(cfg).await.expect("sink")
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_idempotent_replay() {
    // Check 4: re-delivering committed rows leaves no duplicates.
    let sink = fresh_sink("conf-idem").await;
    faucet_conformance::assert_batch_atomicity_declared(&sink);
    let conn = support::connection("conf-idem", &support::emulator_host().await);
    faucet_conformance::assert_idempotent_replay(&sink, || {
        let conn = conn.clone();
        async move { support::count_rows(&conn, "t").await }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_capabilities_truthful() {
    // Check 5: advertised capabilities match real behaviour.
    let sink = fresh_sink("conf-caps").await;
    // Check 10: connector_name() is non-empty (reuses this live instance).
    faucet_conformance::assert_connector_name_nonempty_value(
        sink.connector_name(),
        sink.connector_name(),
    );
    let conn = support::connection("conf-caps", &support::emulator_host().await);
    faucet_conformance::assert_capabilities_truthful(&sink, || {
        let conn = conn.clone();
        async move { support::count_rows(&conn, "t").await }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_schema_evolution_effective() {
    // Check 8: evolve_schema adds a column that then appears in a fresh
    // current_schema() (Spanner advertises schema evolution).
    let sink = fresh_sink("conf-evolve").await;
    faucet_conformance::assert_schema_evolution_effective(&sink).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_write_modes_truthful() {
    // Check 7: the advertised Upsert/Delete modes genuinely converge by key and
    // remove on the delete marker; missing/null keys are reported as failed.
    let sink = fresh_sink_delete("conf-wm").await;
    let conn = support::connection("conf-wm", &support::emulator_host().await);
    faucet_conformance::assert_write_modes_with_readback(
        &sink,
        || {
            let conn = conn.clone();
            async move { support::count_rows(&conn, "t").await }
        },
        |id| {
            let conn = conn.clone();
            async move { support::value_for_id(&conn, id).await }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_capabilities() {
    // #878: per-row outcomes are truthful and a replayed keyed write converges
    // on the primary key.
    let sink = fresh_sink_delete("conf-declared").await;
    let conn = support::connection("conf-declared", &support::emulator_host().await);
    let count = || {
        let conn = conn.clone();
        async move { support::count_rows(&conn, "t").await }
    };
    faucet_conformance::assert_partial_outcomes_truthful(&sink, count).await;
    faucet_conformance::assert_replay_safe(&sink, count).await;
}

// ── Check: backend calls honour the call deadline and cancel (#880) ──────────

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
}

/// The client opens its session pool while it is built, so the backend hangs
/// only once the sink exists: a proxy forwards to the emulator during `new()`
/// and then stops answering.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_call_deadline() {
    let conn = support::create_database(
        "deadline",
        vec!["CREATE TABLE t (id INT64 NOT NULL) PRIMARY KEY (id)".to_string()],
    )
    .await;
    let emulator = conn.emulator_host.clone().expect("emulator host");
    let proxy = faucet_conformance::hung::HangingProxy::start(&emulator)
        .await
        .expect("proxy");
    let host = proxy.addr().to_string();
    faucet_conformance::calls::assert_sink_call_deadline(
        || {
            proxy.resume();
            let mut cfg = SpannerSinkConfig::new(
                conn.project_id.clone(),
                conn.instance.clone(),
                conn.database.clone(),
                "t",
            );
            cfg.connection.emulator_host = Some(host.clone());
            let sink = block_on(SpannerSink::new(cfg)).expect("sink builds");
            proxy.hang();
            sink
        },
        &[serde_json::json!({"id": 1})],
    )
    .await;
}

/// RFC 0014: the sink runs on the family-neutral sink driver with the
/// commit-token, schema and cleanup groups.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_driver_truthful() {
    let sink = fresh_sink("conf-driver").await;
    faucet_conformance::assert_driver_declarations_truthful(&sink).await;
    faucet_conformance::assert_driver_row_paths_agree(&sink).await;
    let conn = support::connection("conf-driver", &support::emulator_host().await);
    assert_eq!(support::count_rows(&conn, "t").await, 12);
}

/// Check 23: scoped cleanup deletes only the unwritten rows of its scope.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_cleanup_scoped() {
    let conn = support::create_database(
        "conf-cleanup",
        vec![
            "CREATE TABLE c (id INT64 NOT NULL, tenant STRING(MAX), v STRING(MAX)) \
             PRIMARY KEY (id)"
                .to_string(),
        ],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "c",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    };
    let sink = SpannerSink::new(cfg).await.expect("sink");
    faucet_conformance::assert_cleanup_scoped(&sink, "tenant", || support::ids(&conn, "c")).await;
}

/// Check 26: a declaration creates the table, typed, for an empty run.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_declared_types_create() {
    let conn = support::create_database("declared", Vec::new()).await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "typed",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    };
    let sink = SpannerSink::new(cfg).await.expect("sink");
    faucet_conformance::assert_declared_types_create(
        &sink,
        &[
            ("id", "int64"),
            ("amount", "numeric"),
            ("day", "date"),
            ("at", "timestamp"),
        ],
        || support::column_types(&conn, "typed"),
    )
    .await;
}

/// Check 28: Spanner identifiers are case-insensitive — a lower-case field
/// lands in a mixed-case column, a mixed-case `table_name` finds the table,
/// and `on_drift: ignore` keeps the field.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_drift_resolves_like_writes() {
    let conn = support::create_database(
        "conf-case",
        vec![
            "CREATE TABLE Users (id INT64 NOT NULL, Email STRING(MAX)) PRIMARY KEY (id)"
                .to_string(),
        ],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "users",
    )
    .with_batch_size(0);
    cfg.connection.emulator_host = conn.emulator_host.clone();
    let sink = SpannerSink::new(cfg).await.expect("sink");
    faucet_conformance::assert_drift_resolves_like_writes(&sink, "Email", "email", |id| {
        let conn = conn.clone();
        async move {
            support::first_string(&conn, &format!("SELECT Email FROM Users WHERE id = {id}"))
                .await
                .map(serde_json::Value::from)
        }
    })
    .await;
}
