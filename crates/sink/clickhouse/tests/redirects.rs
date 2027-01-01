//! A redirect must never make an INSERT look delivered (PR #1194 review, B1-5).

use faucet_core::Sink;
use faucet_sink_clickhouse::{ClickHouseSink, ClickHouseSinkConfig};
use serde_json::json;
use wiremock::matchers::{method, path, query_param_contains};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn a_redirected_insert_fails_the_page_and_the_target_is_never_fetched() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(query_param_contains("query", "INSERT"))
        .respond_with(ResponseTemplate::new(302).insert_header("location", "/final"))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .with_priority(5)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/final"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let sink = ClickHouseSink::new(
        ClickHouseSinkConfig::new(server.uri(), "events").with_create_table(false),
    )
    .unwrap();
    let err = sink.write_batch(&[json!({"id": 1})]).await;
    let flush = sink.flush().await;
    let err = err
        .err()
        .or(flush.err())
        .expect("a redirected insert fails");
    assert!(err.to_string().contains("302"), "{err}");
    assert!(!err.is_retriable(), "{err}");
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests.iter().all(|r| r.url.path() != "/final"),
        "{requests:?}"
    );
}
