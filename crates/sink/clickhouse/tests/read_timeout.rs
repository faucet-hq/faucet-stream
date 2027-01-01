//! The sink's `connection.read_timeout_secs`: a timed-out INSERT may have been
//! applied, so it fails typed (`OutcomeUnknown`, never dead-lettered or resent),
//! and `null` is refused (audit SQL-SRC-M1).

use std::time::Duration;

use faucet_core::{FaucetError, Sink};
use faucet_sink_clickhouse::{ClickHouseSink, ClickHouseSinkConfig};
use serde_json::json;
use wiremock::matchers::{method, query_param_contains};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn config(server: &MockServer) -> ClickHouseSinkConfig {
    ClickHouseSinkConfig::new(server.uri(), "events").with_create_table(false)
}

#[tokio::test]
async fn an_insert_that_times_out_is_an_unknown_outcome_and_is_sent_once() {
    let server = MockServer::start().await;
    // Only the INSERT stalls; metadata statements answer at once.
    Mock::given(method("POST"))
        .and(query_param_contains("query", "INSERT"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .with_priority(5)
        .mount(&server)
        .await;
    let mut cfg = config(&server);
    cfg.connection.read_timeout_secs = Some(1);
    let sink = ClickHouseSink::new(cfg).unwrap();
    let rows = [json!({"id": 1}), json!({"id": 2})];

    let err = sink.write_batch(&rows).await;
    let flush = sink.flush().await;
    let err = err.err().or(flush.err()).expect("the insert must fail");
    assert!(matches!(err, FaucetError::OutcomeUnknown { .. }), "{err:?}");
    assert!(!err.is_retriable());
    let partial = sink.write_batch_partial(&rows).await;
    // Nothing is resent once an outcome is unknown.
    let inserts = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.query().unwrap_or("").contains("INSERT"))
        .count();
    assert_eq!(
        inserts, 1,
        "the timed-out INSERT is never resent ({partial:?})"
    );
}

/// The DLQ-routing entry point: a page whose INSERT timed out fails whole and
/// typed on a fresh sink (not through the poisoned-sink refusal), so no row is
/// offered to a DLQ and the INSERT is sent once.
#[tokio::test]
async fn a_partial_write_that_times_out_fails_whole_as_an_unknown_outcome() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(query_param_contains("query", "INSERT"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .with_priority(5)
        .mount(&server)
        .await;
    let mut cfg = config(&server);
    cfg.connection.read_timeout_secs = Some(1);
    let sink = ClickHouseSink::new(cfg).unwrap();
    let err = sink
        .write_batch_partial(&[json!({"id": 1}), json!({"id": 2})])
        .await
        .expect_err("no per-row outcomes for a page whose outcome is unknown");
    assert!(matches!(err, FaucetError::OutcomeUnknown { .. }), "{err:?}");
    let inserts = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.query().unwrap_or("").contains("INSERT"))
        .count();
    assert_eq!(inserts, 1);
}

#[test]
fn null_is_refused_on_a_sink_and_zero_too() {
    let mut cfg = ClickHouseSinkConfig::new("http://db:8123", "events");
    cfg.connection.read_timeout_secs = None;
    let err = ClickHouseSink::new(cfg).err().unwrap().to_string();
    assert!(err.contains("not allowed on a sink"), "{err}");
    let mut cfg = ClickHouseSinkConfig::new("http://db:8123", "events");
    cfg.connection.read_timeout_secs = Some(0);
    assert!(ClickHouseSink::new(cfg).is_err());
}
