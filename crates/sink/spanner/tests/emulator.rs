//! Integration tests against the Cloud Spanner emulator (Docker via
//! testcontainers). One shared emulator per test binary; one database per
//! test.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
mod support;

use faucet_core::{DeleteMarker, FaucetError, Sink, WriteMode, WriteSpec};
use faucet_sink_spanner::{SpannerSink, SpannerSinkConfig};
use gcloud_spanner::statement::Statement;
use serde_json::json;

const TABLE_DDL: &str = "CREATE TABLE t (id INT64 NOT NULL, v STRING(MAX), score FLOAT64, \
                         ok BOOL, meta JSON, tags ARRAY<INT64>) PRIMARY KEY (id)";

async fn sink_for(
    database: &str,
    write: WriteSpec,
) -> (SpannerSink, faucet_common_spanner::SpannerConnection) {
    let conn = support::create_database(database, vec![TABLE_DDL.to_string()]).await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "t",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    cfg.write = write;
    (SpannerSink::new(cfg).await.expect("sink"), conn)
}

fn append_spec() -> WriteSpec {
    WriteSpec::default()
}

fn upsert_spec() -> WriteSpec {
    WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    }
}

async fn fetch_row(
    conn: &faucet_common_spanner::SpannerConnection,
    id: i64,
) -> Option<serde_json::Value> {
    let client = conn.connect().await.expect("client");
    let mut tx = client.single().await.expect("txn");
    let mut stmt = Statement::new("SELECT * FROM t WHERE id = @id");
    stmt.add_param("id", &id);
    let mut iter = tx.query(stmt).await.expect("query");
    let row = iter.next().await.expect("row read")?;
    let fields = iter.columns_metadata().clone();
    Some(faucet_common_spanner::decode::row_to_json(&row, &fields).expect("decode"))
}

#[tokio::test(flavor = "multi_thread")]
async fn append_round_trips_all_types() {
    let (sink, conn) = sink_for("em-append", append_spec()).await;
    let written = sink
        .write_batch(&[json!({
            "id": 9_007_199_254_740_993_i64,
            "v": "hello",
            "score": 1.5,
            "ok": true,
            "meta": {"a": [1, 2]},
            "tags": [1, 2, 3],
            "not_a_column": "dropped-with-warning"
        })])
        .await
        .expect("write");
    assert_eq!(written, 1);

    let row = fetch_row(&conn, 9_007_199_254_740_993_i64)
        .await
        .expect("row");
    assert_eq!(row["id"], json!(9_007_199_254_740_993_i64));
    assert_eq!(row["v"], json!("hello"));
    assert_eq!(row["score"], json!(1.5));
    assert_eq!(row["ok"], json!(true));
    assert_eq!(row["meta"], json!({"a": [1, 2]}));
    assert_eq!(row["tags"], json!([1, 2, 3]));
}

#[tokio::test(flavor = "multi_thread")]
async fn append_replay_of_committed_rows_converges() {
    // A replayed page (an earlier chunk committed, or a crash before the
    // bookmark) must not fail every retry on ALREADY_EXISTS (SQL-67).
    let (sink, conn) = sink_for("em-appdup", append_spec()).await;
    sink.write_batch(&[json!({"id": 1, "v": "a"})])
        .await
        .expect("first");
    sink.write_batch(&[json!({"id": 1, "v": "a"}), json!({"id": 2, "v": "b"})])
        .await
        .expect("replay converges");
    assert_eq!(fetch_row(&conn, 1).await.unwrap()["v"], json!("a"));
    assert_eq!(fetch_row(&conn, 2).await.unwrap()["v"], json!("b"));
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_are_metered_on_the_installed_recorder() {
    let (sink, _conn) = sink_for("em-metered", append_spec()).await;
    let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
    sink.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Sink,
            "p",
            "r",
            "spanner",
        )
        .with_meter(meter.clone()),
    ));
    sink.write_batch(&[json!({"id": 1, "v": "a"})])
        .await
        .expect("write");
    let trips = meter.snapshot().sink_roundtrips;
    assert!(trips.values().sum::<u64>() >= 1, "{trips:?}");
}

/// The check probe's query runs through the call context: a spent deadline
/// fails the auth probe instead of reaching the database.
#[tokio::test(flavor = "multi_thread")]
async fn check_fails_the_auth_probe_once_the_call_deadline_is_spent() {
    let (sink, _conn) = sink_for("em-checkdl", append_spec()).await;
    sink.set_call_context(
        faucet_core::CallContext::new().with_deadline(tokio::time::Instant::now()),
    );
    let report = sink
        .check(&faucet_core::check::CheckContext::default())
        .await
        .expect("check runs");
    let auth = report
        .probes
        .iter()
        .find(|p| p.name == "auth")
        .expect("auth probe");
    assert!(
        matches!(auth.status, faucet_core::check::ProbeStatus::Fail { .. }),
        "{report:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn auto_created_table_takes_numbers_without_drift() {
    // Auto-created columns are STRING(MAX); numbers and booleans encode into
    // them, so the drift diff must not call them incompatible (SQL-112).
    let conn = support::create_database("em-autodrift", vec![]).await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "auto",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    cfg.write = upsert_spec();
    let sink = SpannerSink::new(cfg).await.expect("sink");
    let page = vec![json!({"id": 1, "n": 2, "ok": true, "s": "x"})];
    sink.write_batch(&page).await.expect("auto-create + write");
    let dest = sink.current_schema().await.unwrap().unwrap();
    let inferred = faucet_core::schema::infer_schema(&page);
    let diff = faucet_core::drift::diff_schema(&dest, &inferred, true);
    assert!(diff.incompatible.is_empty(), "{diff:?}");
    assert!(
        diff.additions.is_empty() && diff.widenings.is_empty(),
        "{diff:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn upsert_converges_duplicates() {
    let (sink, conn) = sink_for("em-upsert", upsert_spec()).await;
    sink.write_batch(&[json!({"id": 1, "v": "first"}), json!({"id": 2, "v": "two"})])
        .await
        .expect("page 1");
    // Redelivery + change: converges, no duplicates.
    sink.write_batch(&[json!({"id": 1, "v": "second"})])
        .await
        .expect("page 2");
    assert_eq!(support::count_rows(&conn, "t").await, 2);
    let row = fetch_row(&conn, 1).await.expect("row");
    assert_eq!(row["v"], json!("second"));
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_marker_strips_marker_and_deletes() {
    let (sink, conn) = sink_for(
        "em-delmark",
        WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".to_string()],
            delete_marker: Some(DeleteMarker {
                field: "__op".into(),
                values: vec!["d".into()],
            }),
            rollback: None,
        },
    )
    .await;
    sink.write_batch(&[json!({"id": 1, "v": "keep"}), json!({"id": 2, "v": "gone"})])
        .await
        .expect("seed");
    sink.write_batch(&[
        json!({"id": 2, "__op": "d"}),
        json!({"id": 3, "v": "new", "__op": "u"}),
    ])
    .await
    .expect("mixed page");
    assert_eq!(support::count_rows(&conn, "t").await, 2);
    assert!(fetch_row(&conn, 2).await.is_none());
    // The marker field never lands as a column (and isn't a column here anyway).
    let row = fetch_row(&conn, 3).await.expect("row 3");
    assert_eq!(row["v"], json!("new"));
}

#[tokio::test(flavor = "multi_thread")]
async fn write_batch_partial_reports_failed_rows() {
    let (sink, conn) = sink_for("em-partial", upsert_spec()).await;
    let outcomes = sink
        .write_batch_partial(&[
            json!({"id": 1, "v": "ok"}),
            json!({"v": "missing key"}),
            json!({"id": 3, "v": "ok"}),
        ])
        .await
        .expect("partial write");
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes[0].is_ok());
    assert!(outcomes[1].is_err());
    assert!(outcomes[2].is_ok());
    assert_eq!(support::count_rows(&conn, "t").await, 2);
}

/// A row whose values cannot be encoded fails on its own on the per-row
/// path, in upsert and append mode; the rest are committed.
#[tokio::test(flavor = "multi_thread")]
async fn write_batch_partial_fails_only_an_unencodable_row() {
    for (db, write) in [
        ("em-enc-up", upsert_spec()),
        ("em-enc-ap", WriteSpec::default()),
    ] {
        let (sink, conn) = sink_for(db, write).await;
        let outcomes = sink
            .write_batch_partial(&[
                json!({"id": 1, "v": "ok"}),
                json!({"id": "not-an-int-at-all", "v": "bad"}),
                json!({"id": 3, "v": "ok"}),
            ])
            .await
            .expect("partial write");
        assert!(
            outcomes[0].is_ok() && outcomes[2].is_ok(),
            "{db}: {outcomes:?}"
        );
        let err = outcomes[1].as_ref().unwrap_err().to_string();
        assert!(err.contains("column `id`"), "{db}: {err}");
        assert_eq!(support::count_rows(&conn, "t").await, 2, "{db}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exactly_once_persists_data_and_token_atomically() {
    let (sink, conn) = sink_for("em-eo", upsert_spec()).await;
    let scope = "pipeline::row";

    // No token before the first write (the watermark table doesn't exist yet).
    assert_eq!(
        sink.last_committed_token(scope).await.expect("token pre"),
        None
    );

    let t1 = faucet_core::format_token(1);
    let written = sink
        .write_batch_idempotent(
            &[json!({"id": 1, "v": "a"}), json!({"id": 2, "v": "b"})],
            scope,
            &t1,
        )
        .await
        .expect("idempotent write");
    assert_eq!(written, 2);
    assert_eq!(support::count_rows(&conn, "t").await, 2);
    assert_eq!(
        sink.last_committed_token(scope).await.expect("token"),
        Some(t1.clone())
    );

    // A token with a bookmark suffix is stored verbatim, never parsed.
    let t2 = format!("{}#{{\"pos\":42}}", faucet_core::format_token(2));
    sink.write_batch_idempotent(&[json!({"id": 3, "v": "c"})], scope, &t2)
        .await
        .expect("second idempotent write");
    assert_eq!(
        sink.last_committed_token(scope).await.expect("token 2"),
        Some(t2)
    );
    assert_eq!(support::count_rows(&conn, "t").await, 3);

    // Scopes are isolated.
    assert_eq!(
        sink.last_committed_token("other::scope")
            .await
            .expect("other scope"),
        None
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn evolve_schema_adds_column_then_write_uses_it() {
    let (sink, conn) = sink_for("em-evolve", append_spec()).await;
    let evolution = faucet_core::SchemaEvolution {
        additions: vec![faucet_core::ColumnChange {
            name: "extra".into(),
            from: None,
            to: json!({"type": "string"}),
        }],
        widenings: vec![],
        relax_nullability: vec![],
    };
    sink.evolve_schema(&evolution).await.expect("evolve");
    sink.write_batch(&[json!({"id": 1, "extra": "landed"})])
        .await
        .expect("write with new column");
    let row = fetch_row(&conn, 1).await.expect("row");
    assert_eq!(row["extra"], json!("landed"));

    // current_schema reflects the evolved table.
    let schema = sink.current_schema().await.expect("schema").expect("some");
    assert_eq!(
        schema["properties"]["extra"]["type"],
        json!([
            "string", "number", "integer", "boolean", "object", "array", "null"
        ])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn upsert_key_must_match_pk() {
    let (sink, _conn) = sink_for(
        "em-badkey",
        WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["v".to_string()],
            delete_marker: None,
            rollback: None,
        },
    )
    .await;
    let err = sink
        .write_batch(&[json!({"id": 1, "v": "x"})])
        .await
        .expect_err("key != PK must be rejected");
    assert!(matches!(err, FaucetError::Config(_)), "got: {err}");
    assert!(err.to_string().contains("PRIMARY KEY"));
}

#[tokio::test(flavor = "multi_thread")]
async fn check_reports_auth_and_schema_probes() {
    let (sink, _conn) = sink_for("em-check", upsert_spec()).await;
    let report = sink
        .check(&faucet_core::check::CheckContext::default())
        .await
        .expect("check");
    assert_eq!(report.probes.len(), 2);
    assert_eq!(report.failed_count(), 0);

    // A sink pointed at a missing table fails the schema probe but not auth.
    let conn = support::connection("em-check", &support::emulator_host().await);
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "missing_table",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    // With the default `create_table: true` and a `key:` it is created on
    // the first write, so doctor must not fail it (SQL-138)…
    let mut keyed = cfg.clone();
    keyed.write.key = vec!["id".to_string()];
    let missing = SpannerSink::new(keyed).await.expect("sink");
    let report = missing
        .check(&faucet_core::check::CheckContext::default())
        .await
        .expect("check");
    assert_eq!(report.failed_count(), 0);
    // …but without a `key:` auto-create cannot run, so it fails (#862 L-102)…
    let keyless = SpannerSink::new(cfg.clone()).await.expect("sink");
    let report = keyless
        .check(&faucet_core::check::CheckContext::default())
        .await
        .expect("check");
    assert_eq!(report.failed_count(), 1);
    // …and without it the schema probe fails.
    cfg.create_table = false;
    let missing = SpannerSink::new(cfg).await.expect("sink");
    let report = missing
        .check(&faucet_core::check::CheckContext::default())
        .await
        .expect("check");
    assert_eq!(report.failed_count(), 1);
}

// ── Scoped cleanup (#478) ───────────────────────────────────────────────────

fn cleanup_spec() -> WriteSpec {
    WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
        rollback: None,
    }
}

/// The written-key set the pipeline accumulates as pages are written.
fn seen_ids(ids: &[i64]) -> faucet_core::SeenKeys {
    let page: Vec<serde_json::Value> = ids.iter().map(|i| json!({"id": i})).collect();
    let mut seen = faucet_core::SeenKeys::new();
    seen.record_page(&page, &["id".to_string()], 1000);
    seen
}

fn scope_v(v: &str) -> std::collections::BTreeMap<String, serde_json::Value> {
    std::collections::BTreeMap::from([("v".to_string(), json!(v))])
}

#[tokio::test(flavor = "multi_thread")]
async fn cleanup_deletes_only_unwritten_rows_inside_the_scope() {
    let (sink, conn) = sink_for("em-cleanup", cleanup_spec()).await;
    sink.write_batch(&[
        json!({"id": 1, "v": "acme"}),  // written this run
        json!({"id": 2, "v": "acme"}),  // stale — in scope, not written
        json!({"id": 3, "v": "other"}), // outside the scope
    ])
    .await
    .expect("seed");

    let deleted = sink
        .cleanup_scope(&scope_v("acme"), &seen_ids(&[1]))
        .await
        .expect("cleanup");
    assert_eq!(deleted, 1);
    assert!(fetch_row(&conn, 1).await.is_some(), "written row survives");
    assert!(fetch_row(&conn, 2).await.is_none(), "stale row is deleted");
    assert!(
        fetch_row(&conn, 3).await.is_some(),
        "a row outside the scope must never be touched"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cleanup_with_no_written_keys_empties_the_scope() {
    // The motivating case: the source reported the scope empty, so every row in
    // it is stale. An empty `seen` set must not short-circuit.
    let (sink, conn) = sink_for("em-cleanup-empty", cleanup_spec()).await;
    sink.write_batch(&[
        json!({"id": 1, "v": "acme"}),
        json!({"id": 2, "v": "acme"}),
        json!({"id": 3, "v": "other"}),
    ])
    .await
    .expect("seed");

    let deleted = sink
        .cleanup_scope(&scope_v("acme"), &faucet_core::SeenKeys::new())
        .await
        .expect("cleanup");
    assert_eq!(deleted, 2);
    assert_eq!(support::count_rows(&conn, "t").await, 1);
    assert!(fetch_row(&conn, 3).await.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_complete_read_cleanup_spans_the_whole_table() {
    let (sink, conn) = sink_for("em-cleanup-whole", cleanup_spec()).await;
    sink.write_batch(&[
        json!({"id": 1, "v": "acme"}),
        json!({"id": 2, "v": "acme"}),
        json!({"id": 3, "v": "other"}),
    ])
    .await
    .expect("seed");
    let deleted = sink
        .cleanup_scope(&std::collections::BTreeMap::new(), &seen_ids(&[1]))
        .await
        .expect("cleanup");
    assert_eq!(deleted, 2);
    assert!(fetch_row(&conn, 1).await.is_some());
    assert_eq!(support::count_rows(&conn, "t").await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn cleanup_is_a_no_op_when_the_run_wrote_everything_in_the_scope() {
    let (sink, conn) = sink_for("em-cleanup-noop", cleanup_spec()).await;
    sink.write_batch(&[json!({"id": 1, "v": "acme"}), json!({"id": 2, "v": "acme"})])
        .await
        .expect("seed");
    let deleted = sink
        .cleanup_scope(&scope_v("acme"), &seen_ids(&[1, 2]))
        .await
        .expect("cleanup");
    assert_eq!(deleted, 0);
    assert_eq!(support::count_rows(&conn, "t").await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn cleanup_rejects_a_scope_column_that_is_not_in_the_table() {
    let (sink, conn) = sink_for("em-cleanup-badcol", cleanup_spec()).await;
    sink.write_batch(&[json!({"id": 1, "v": "acme"})])
        .await
        .expect("seed");
    let err = sink
        .cleanup_scope(
            &std::collections::BTreeMap::from([("nope".to_string(), json!(1))]),
            &seen_ids(&[1]),
        )
        .await
        .expect_err("unknown scope column must be refused");
    assert!(
        err.to_string().contains("does not exist on table"),
        "got: {err}"
    );
    // Refused before any transaction ran — nothing was deleted.
    assert_eq!(support::count_rows(&conn, "t").await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn cleanup_requires_the_key_to_be_the_primary_key() {
    let (sink, _conn) = sink_for(
        "em-cleanup-badkey",
        WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["v".to_string()],
            delete_marker: None,
            rollback: None,
        },
    )
    .await;
    let err = sink
        .cleanup_scope(&scope_v("acme"), &faucet_core::SeenKeys::new())
        .await
        .expect_err("key != PK must be rejected");
    assert!(err.to_string().contains("PRIMARY KEY"), "got: {err}");
}

// ── Coverage: error paths, evolve widening/relax ─────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn missing_table_is_a_clear_error_and_current_schema_is_none() {
    let conn = support::create_database("em-missing", vec![]).await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "nope",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    let sink = SpannerSink::new(cfg).await.expect("sink");

    // A nonexistent target is drift-inert (no schema to diverge from)…
    assert!(sink.current_schema().await.expect("schema").is_none());
    // …but writing to it is a typed error naming the table.
    let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
    assert!(
        err.to_string().contains("does not exist"),
        "unexpected: {err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn append_encode_failure_names_the_row_and_column() {
    let (sink, _conn) = sink_for("em-encode-err", append_spec()).await;
    let err = sink
        .write_batch(&[json!({"id": 1, "ok": "not-a-bool"})])
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("row 0"), "unexpected: {msg}");
    assert!(msg.contains("ok"), "unexpected: {msg}");
}

#[tokio::test(flavor = "multi_thread")]
async fn evolve_widens_nullability_relaxes_not_null_and_rejects_base_type_change() {
    let conn = support::create_database(
        "em-evolve2",
        vec![
            "CREATE TABLE t (id INT64 NOT NULL, v STRING(MAX) NOT NULL) PRIMARY KEY (id)"
                .to_string(),
        ],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "t",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    let sink = SpannerSink::new(cfg).await.expect("sink");

    // A base-type change (INT64 → FLOAT64) is not something Spanner can do.
    let widen_base = faucet_core::SchemaEvolution {
        additions: vec![],
        widenings: vec![faucet_core::ColumnChange {
            name: "id".into(),
            from: Some(json!({"type": "integer"})),
            to: json!({"type": "number"}),
        }],
        relax_nullability: vec![],
    };
    let err = sink.evolve_schema(&widen_base).await.unwrap_err();
    assert!(
        err.to_string().contains("allow_type_widening"),
        "unexpected: {err}"
    );

    // A widening that only gains nullability re-emits the column at its
    // current type, and an explicit NOT NULL relax does the same.
    let relax = faucet_core::SchemaEvolution {
        additions: vec![],
        widenings: vec![faucet_core::ColumnChange {
            name: "v".into(),
            from: Some(json!({"type": "string"})),
            to: json!({"type": ["string", "null"]}),
        }],
        relax_nullability: vec!["v".into()],
    };
    sink.evolve_schema(&relax).await.expect("relax");
    sink.write_batch(&[json!({"id": 5, "v": null})])
        .await
        .expect("NULL lands after relax");
    let schema = sink.current_schema().await.expect("schema").expect("some");
    assert_eq!(
        schema["properties"]["v"]["type"],
        json!([
            "string", "number", "integer", "boolean", "object", "array", "null"
        ])
    );
}

/// SQL-31: keys written in a non-canonical text form (`"007"`, `"1.50"`,
/// `"…+00:00"`) still count as written, so the cleanup deletes only the stale
/// row — not the rows this run just upserted.
#[tokio::test(flavor = "multi_thread")]
async fn cleanup_matches_written_keys_in_any_text_form() {
    let conn = support::create_database(
        "em-cleanup-canon",
        vec![
            "CREATE TABLE k (id INT64 NOT NULL, ts TIMESTAMP NOT NULL, amt NUMERIC NOT NULL, \
             v STRING(MAX)) PRIMARY KEY (id, ts, amt)"
                .to_string(),
        ],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "k",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    let key = vec!["id".to_string(), "ts".to_string(), "amt".to_string()];
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: key.clone(),
        delete_marker: None,
        rollback: None,
    };
    let sink = SpannerSink::new(cfg).await.expect("sink");
    let written = vec![
        json!({"id": "007", "ts": "2024-01-01T00:00:00+00:00", "amt": "1.50", "v": "acme"}),
        json!({"id": 8, "ts": "2024-01-01T00:00:00.500Z", "amt": "2", "v": "acme"}),
    ];
    sink.write_batch(&written).await.expect("write");
    sink.write_batch(&[json!({"id": 9, "ts": "2024-01-01T00:00:00Z", "amt": "3", "v": "acme"})])
        .await
        .expect("stale row");

    let mut seen = faucet_core::SeenKeys::new();
    seen.record_page(&written, &key, 1000);
    let deleted = sink
        .cleanup_scope(&scope_v("acme"), &seen)
        .await
        .expect("cleanup");
    assert_eq!(deleted, 1, "only the row this run did not write");
    assert_eq!(support::count_rows(&conn, "k").await, 2);
}

/// GoogleSQL identifiers are case-insensitive: lower-case fields and key land
/// in mixed-case columns of a mixed-case table, two fields folding onto one
/// column fail that row, and an addition that already names a column adds
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn names_match_ignoring_case() {
    let conn = support::create_database(
        "em-case",
        vec![
            "CREATE TABLE Users (UserId INT64 NOT NULL, Email STRING(MAX)) PRIMARY KEY (UserId)"
                .to_string(),
        ],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "users",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["userid".to_string()],
        delete_marker: None,
        rollback: None,
    };
    let sink = SpannerSink::new(cfg).await.expect("sink");
    sink.write_batch(&[json!({"userid": 1, "email": "a@x"})])
        .await
        .expect("lower-case fields land");
    sink.write_batch(&[json!({"userid": 1, "email": "b@x"})])
        .await
        .expect("the upsert keys on the same row");
    assert_eq!(
        support::first_string(&conn, "SELECT Email FROM Users WHERE UserId = 1").await,
        Some("b@x".to_string())
    );
    assert_eq!(support::count_rows(&conn, "Users").await, 1);

    let outcomes = sink
        .write_batch_partial(&[
            json!({"userid": 2, "email": "a", "EMAIL": "b"}),
            json!({"userid": 3, "email": "c"}),
        ])
        .await
        .expect("page");
    let err = outcomes[0].as_ref().unwrap_err().to_string();
    assert!(err.contains("both name column `Email`"), "{err}");
    assert!(outcomes[1].is_ok());

    sink.evolve_schema(&faucet_core::SchemaEvolution {
        additions: vec![faucet_core::ColumnChange {
            name: "email".into(),
            from: None,
            to: json!({"type": "string"}),
        }],
        widenings: vec![],
        relax_nullability: vec![],
    })
    .await
    .expect("no ADD COLUMN for an existing column");
    assert_eq!(
        sink.column_matching(),
        faucet_core::ColumnMatching::CaseInsensitive
    );
}

/// R75: a delayed lower sequence from a same-scope writer must not commit after
/// a newer one (it would move the watermark backward and, for an append sink,
/// re-write rows); an exact replay of a committed page is a no-op success.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_exactly_once_writer_cannot_lower_the_watermark() {
    let (sink, conn) = sink_for("em-eo-stale", upsert_spec()).await;
    let scope = "pipeline::row";
    let t1 = faucet_core::format_token(1);
    let t2 = faucet_core::format_token(2);
    // The newer page lands first.
    sink.write_batch_idempotent(&[json!({"id": 2, "v": "new"})], scope, &t2)
        .await
        .expect("page 2");
    // The delayed older page arrives: refused, nothing written, watermark intact.
    let e = sink
        .write_batch_idempotent(&[json!({"id": 1, "v": "old"})], scope, &t1)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("already holds a commit"), "{e}");
    assert_eq!(support::count_rows(&conn, "t").await, 1);
    assert_eq!(
        sink.last_committed_token(scope).await.expect("token"),
        Some(t2.clone())
    );
    // An exact replay of the committed page succeeds without writing again.
    let n = sink
        .write_batch_idempotent(&[json!({"id": 2, "v": "new"})], scope, &t2)
        .await
        .expect("replay of the committed page");
    assert_eq!(n, 1);
    assert_eq!(support::count_rows(&conn, "t").await, 1);
}

/// R321: the watermark key is qualified by destination; a legacy row under the
/// bare scope is adopted, refused or ignored per `plan_adoption`.
#[tokio::test(flavor = "multi_thread")]
async fn legacy_watermark_is_adopted_refused_or_ignored() {
    let (sink, conn) = sink_for("em-legacy", upsert_spec()).await;
    // Creates the watermark table.
    sink.write_batch_idempotent(
        &[json!({"id": 100, "v": "warm"})],
        "warm",
        &faucet_core::format_token(1),
    )
    .await
    .expect("warm write");
    faucet_conformance::assert_legacy_watermark_adoption(&sink, |scope, token| {
        let conn = conn.clone();
        async move {
            let client = conn.connect().await.expect("client");
            client
                .apply(vec![gcloud_spanner::mutation::insert_or_update(
                    "faucet_commit_token",
                    &["scope", "token", "updated_at"],
                    &[
                        &scope,
                        &token,
                        &gcloud_spanner::value::CommitTimestamp::new(),
                    ],
                )])
                .await
                .expect("seed legacy token");
        }
    })
    .await;
}

/// A `GENERATED ALWAYS AS ... STORED` column carried by the records is dropped
/// with a warning instead of failing every commit (append, upsert and the
/// exactly-once page all go through the same row builder).
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_in_the_records_is_not_written() {
    let conn = support::create_database(
        "em-generated",
        vec![
            "CREATE TABLE t (id INT64 NOT NULL, qty INT64, doubled INT64 AS (qty * 2) STORED) \
             PRIMARY KEY (id)"
                .to_string(),
        ],
    )
    .await;
    let mut cfg = SpannerSinkConfig::new(
        conn.project_id.clone(),
        conn.instance.clone(),
        conn.database.clone(),
        "t",
    );
    cfg.connection.emulator_host = conn.emulator_host.clone();
    let sink = SpannerSink::new(cfg.clone()).await.expect("sink");
    let written = sink
        .write_batch(&[json!({"id": 1, "qty": 4, "doubled": 99})])
        .await
        .expect("append with a generated value must not fail the commit");
    assert_eq!(written, 1);
    let row = fetch_row(&conn, 1).await.expect("row");
    assert_eq!(row["qty"], json!(4));
    assert_eq!(row["doubled"], json!(8), "Spanner computes the column");

    cfg.write = upsert_spec();
    let upsert = SpannerSink::new(cfg).await.expect("sink");
    upsert
        .write_batch(&[json!({"id": 1, "qty": 5, "doubled": 99})])
        .await
        .expect("upsert");
    assert_eq!(fetch_row(&conn, 1).await.unwrap()["doubled"], json!(10));
}

/// A page of large rows is split into several commits by bytes and lands.
#[tokio::test(flavor = "multi_thread")]
async fn large_rows_are_split_into_commits_by_bytes() {
    let conn = support::create_database(
        "em-bytes",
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
    let sink = SpannerSink::new(cfg).await.expect("sink");
    // 30 x 2,000,000 characters (a STRING(MAX) cell holds at most 2,621,440):
    // about 60 MB, so one commit could not carry them (over the 50 MiB budget).
    let big = "x".repeat(2_000_000);
    let rows: Vec<_> = (1..=30).map(|id| json!({"id": id, "v": big})).collect();
    assert_eq!(sink.write_batch(&rows).await.expect("write"), 30);
    assert_eq!(support::count_rows(&conn, "t").await, 30);
}
