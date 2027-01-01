//! A redirect must never make a POST look delivered (audit API-CONN-H1).

use faucet_core::{FaucetError, Sink};
use faucet_sink_http::{HttpBatchMode, HttpSink, HttpSinkConfig};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn redirecting(status: u16, to: &str) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(ResponseTemplate::new(status).insert_header("location", to))
        .mount(&server)
        .await;
    // A GET of the target answers 200, like a login or landing page would.
    Mock::given(method("GET"))
        .and(path("/final"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn a_302_on_the_post_fails_the_page_and_the_target_is_never_fetched() {
    for status in [301u16, 302, 303] {
        let server = redirecting(status, "/final").await;
        let sink = HttpSink::new(
            HttpSinkConfig::new(format!("{}/ingest", server.uri()))
                .batch_mode(HttpBatchMode::Array),
        );
        let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains(&status.to_string()), "{text}");
        assert!(text.contains("not delivered"), "{text}");
        assert!(!err.is_retriable(), "{text}");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1, "one POST, no retry, no GET of /final");
        assert_eq!(requests[0].method.as_str(), "POST");
    }
}

#[tokio::test]
async fn a_308_to_the_same_origin_delivers_the_body_intact() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(ResponseTemplate::new(308).insert_header("location", "/final"))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/final"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let sink = HttpSink::new(
        HttpSinkConfig::new(format!("{}/ingest", server.uri())).batch_mode(HttpBatchMode::Array),
    );
    assert_eq!(sink.write_batch(&[json!({"id": 7})]).await.unwrap(), 1);
    let requests = server.received_requests().await.unwrap();
    let last = requests.last().unwrap();
    assert_eq!(last.url.path(), "/final");
    let body: serde_json::Value = serde_json::from_slice(&last.body).unwrap();
    assert_eq!(body, json!([{"id": 7}]));
}

#[tokio::test]
async fn a_redirect_is_a_typed_sink_failure_the_dlq_path_sees() {
    let server = redirecting(302, "/final").await;
    let sink = HttpSink::new(HttpSinkConfig::new(format!("{}/ingest", server.uri())));
    let outcomes = sink
        .write_batch_partial(&[json!({"id": 1}), json!({"id": 2})])
        .await
        .unwrap();
    assert!(outcomes.iter().all(|o| o.is_err()), "{outcomes:?}");
    assert!(matches!(
        outcomes[0].as_ref().unwrap_err(),
        FaucetError::HttpStatus { status: 302, .. } | FaucetError::Sink(_)
    ));
}
