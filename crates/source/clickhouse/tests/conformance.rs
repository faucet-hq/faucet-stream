//! `faucet-conformance` battery for the ClickHouse source.
//!
//! Checks 1 (config schema) and 6 (errors, not panics) are pure/offline and
//! always run. Check 2 (bounded-memory streaming) **auto-starts** a real
//! `clickhouse/clickhouse-server` container via `testcontainers`; it skips
//! cleanly when Docker is unavailable (so `cargo test` passes on a Docker-less
//! host) and runs for real in CI, where Docker is present. Passing this battery
//! in CI is the Tier-1 (supported) criterion.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

mod common;

use faucet_conformance::{
    assert_bounded_memory, assert_config_schema_valid_value, assert_connector_name_nonempty,
    assert_errors_not_panics,
};
use faucet_source_clickhouse::{ClickHouseSource, ClickHouseSourceConfig};
use testcontainers_modules::clickhouse::ClickHouse;
use testcontainers_modules::testcontainers::ContainerAsync;

/// Start a ClickHouse container, or `None` (skip) when Docker is unavailable.
async fn start_clickhouse() -> Option<(ContainerAsync<ClickHouse>, String)> {
    common::start_clickhouse()
        .await
        .map_err(|e| faucet_conformance::containers::backend_missing(&e.to_string()))
        .ok()
}

async fn http_exec(base: &str, sql: &str) {
    let resp = reqwest::Client::new()
        .post(base)
        .body(sql.to_string())
        .send()
        .await
        .expect("http exec send");
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    assert!(
        status.is_success(),
        "statement failed ({status}): {sql}\n{body}"
    );
}

// ── Check 1: config schema validity (pure, offline) ──────────────────────────
#[test]
fn conformance_config_schema_valid() {
    let schema = serde_json::to_value(schemars::schema_for!(ClickHouseSourceConfig)).unwrap();
    assert_config_schema_valid_value(&schema, "clickhouse");
}

// ── Check 6: errors, not panics (offline, unreachable endpoint) ──────────────
#[tokio::test(flavor = "multi_thread")]
async fn conformance_errors_not_panics() {
    // `new()` is lazy (builds a reqwest client, no I/O); the query surfaces a
    // typed `FaucetError` against a refused connection, never a panic.
    let source = ClickHouseSource::new(ClickHouseSourceConfig::new(
        "http://127.0.0.1:1",
        "SELECT 1",
    ))
    .expect("source builds lazily");
    // Check 10: connector_name() is non-empty (reuses this offline instance).
    assert_connector_name_nonempty(&source);
    assert_errors_not_panics(&source).await;
}

// ── Check 2: bounded-memory streaming (real backend, skip if no Docker) ──────
#[tokio::test(flavor = "multi_thread")]
async fn conformance_bounded_memory() {
    let Some((_c, base)) = start_clickhouse().await else {
        return;
    };

    http_exec(
        &base,
        "CREATE TABLE nums (n UInt32) ENGINE = MergeTree ORDER BY n",
    )
    .await;
    // Seed 250 rows in one JSONEachRow insert.
    let vals: Vec<String> = (1..=250).map(|n| format!("{{\"n\":{n}}}")).collect();
    http_exec(
        &base,
        &format!("INSERT INTO nums FORMAT JSONEachRow {}", vals.join(" ")),
    )
    .await;

    // ClickHouse pages via its config `batch_size` (the stream_pages arg is a
    // hint), so set it to 50: 250 rows → pages of 50, bounded.
    let source = ClickHouseSource::new(
        ClickHouseSourceConfig::new(&base, "SELECT n FROM nums ORDER BY n").with_batch_size(50),
    )
    .expect("source");
    assert_bounded_memory(&source, 50, 250).await;
}

#[test]
fn descriptor_matches_the_built_source() {
    for v in [
        serde_json::json!({"url": "http://localhost:8123", "query": "SELECT 1"}),
        serde_json::json!({"host": "localhost", "query": "SELECT 1", "batch_size": 0}),
    ] {
        let cfg: ClickHouseSourceConfig = serde_json::from_value(v.clone()).unwrap();
        let built = ClickHouseSource::new(cfg).expect("source");
        faucet_conformance::assert_descriptor_matches_source(
            &faucet_source_clickhouse::DESCRIPTOR,
            "clickhouse",
            &v,
            &built,
        );
    }
}

// ── Check: backend calls honour the call deadline and cancel (#880) ──────────

#[tokio::test]
async fn conformance_call_deadline() {
    let hung = faucet_conformance::hung::SilentListener::start()
        .await
        .expect("listener");
    let uri = hung.http_url();
    faucet_conformance::calls::assert_source_call_deadline(|| {
        ClickHouseSource::new(ClickHouseSourceConfig::new(&uri, "SELECT 1")).unwrap()
    })
    .await;
}

#[tokio::test]
async fn conformance_first_page_before_exhaustion() {
    let total = 25_000;
    let batch = 500;
    let server = faucet_conformance::counting::CountingLinesServer::start(
        "",
        "application/x-ndjson",
        total + 2,
        |line| match line {
            0 => r#"["id","pad"]"#.to_string(),
            1 => r#"["UInt64","String"]"#.to_string(),
            _ => format!(r#"["{}","{}"]"#, line - 2, "x".repeat(1024)),
        },
    )
    .await
    .expect("counting server");
    let source = ClickHouseSource::new(
        ClickHouseSourceConfig::new(server.url(), "SELECT id, pad FROM events")
            .with_batch_size(batch),
    )
    .expect("source");

    faucet_conformance::assert_first_page_before_exhaustion(&source, batch, total, || {
        server.served().saturating_sub(2)
    })
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while server.served() < total + 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the counter saw every line");
    assert_eq!(server.served(), total + 2);
}

/// Check 29: the opt-in scalar columnar read equals the row read (#1191).
#[cfg(feature = "arrow")]
#[tokio::test(flavor = "multi_thread")]
async fn conformance_scalar_matches_rows() {
    let Some((_c, base)) = start_clickhouse().await else {
        return;
    };
    http_exec(
        &base,
        "CREATE TABLE nums (n UInt32) ENGINE = MergeTree ORDER BY n",
    )
    .await;
    let vals: Vec<String> = (1..=2_500).map(|n| format!("{{\"n\":{n}}}")).collect();
    http_exec(
        &base,
        &format!("INSERT INTO nums FORMAT JSONEachRow {}", vals.join(" ")),
    )
    .await;
    let mut config =
        ClickHouseSourceConfig::new(&base, "SELECT n FROM nums ORDER BY n").with_batch_size(1_000);
    config.columnar = true;
    let source = ClickHouseSource::new(config).expect("source");
    faucet_conformance::assert_scalar_matches_rows(&source, &["n"]).await;
    faucet_conformance::assert_column_order_lane();
}
