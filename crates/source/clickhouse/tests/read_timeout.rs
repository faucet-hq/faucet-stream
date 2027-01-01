//! `connection.read_timeout_secs` bounds the wait for the first response byte
//! (audit SQL-SRC-M1). A stalled server is a wiremock response delayed past it.

use std::time::{Duration, Instant};

use faucet_core::Source as _;
use faucet_source_clickhouse::{ClickHouseSource, ClickHouseSourceConfig};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn slow_server(delay: Duration) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(delay)
                .set_body_string("[\"id\"]\n[\"UInt32\"]\n[1]\n"),
        )
        .mount(&server)
        .await;
    server
}

fn config(server: &MockServer, read_timeout: Option<Option<u64>>) -> ClickHouseSourceConfig {
    let mut cfg = ClickHouseSourceConfig::new(server.uri(), "SELECT id FROM t");
    if let Some(t) = read_timeout {
        cfg.connection.read_timeout_secs = t;
    }
    cfg
}

#[tokio::test]
async fn a_server_slower_than_the_read_timeout_fails_the_read_within_it() {
    let server = slow_server(Duration::from_secs(5)).await;
    let source = ClickHouseSource::new(config(&server, Some(Some(1)))).unwrap();
    let started = Instant::now();
    let err = source.fetch_all().await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    // The client's read timeout surfaces as a failed request, not a result.
    assert!(err.to_string().contains("error sending request"), "{err}");
}

#[tokio::test]
async fn a_longer_read_timeout_lets_the_slow_query_finish() {
    let server = slow_server(Duration::from_millis(1500)).await;
    let source = ClickHouseSource::new(config(&server, Some(Some(10)))).unwrap();
    let rows = source.fetch_all().await.unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn null_removes_the_client_side_bound_for_a_source() {
    let server = slow_server(Duration::from_millis(1500)).await;
    let source = ClickHouseSource::new(config(&server, Some(None))).unwrap();
    assert_eq!(source.fetch_all().await.unwrap().len(), 1);
}

#[tokio::test]
async fn zero_is_refused_at_construction() {
    let server = slow_server(Duration::from_millis(1)).await;
    let err = ClickHouseSource::new(config(&server, Some(Some(0))))
        .err()
        .unwrap();
    assert!(err.to_string().contains("read_timeout_secs"), "{err}");
}
