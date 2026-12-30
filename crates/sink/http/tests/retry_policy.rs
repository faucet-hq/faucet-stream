//! #1168 R252: a `POST` / `PATCH` is not resent after an outcome that may mean
//! the endpoint already holds the body; a decline or a failed connect is.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use faucet_core::{FaucetError, Sink};
use faucet_sink_http::{HttpBatchMode, HttpSink, HttpSinkConfig};
use serde_json::json;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

fn cfg(server: &MockServer) -> HttpSinkConfig {
    HttpSinkConfig::new(format!("{}/ingest", server.uri())).max_retries(2)
}

async fn counting(server: &MockServer, http_method: &str, status: u16) -> Arc<AtomicUsize> {
    let hits = Arc::new(AtomicUsize::new(0));
    let seen = hits.clone();
    Mock::given(method(http_method))
        .respond_with(move |_: &Request| {
            seen.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(status)
        })
        .mount(server)
        .await;
    hits
}

#[tokio::test]
async fn post_is_not_retried_after_a_500() {
    let server = MockServer::start().await;
    let hits = counting(&server, "POST", 500).await;
    let err = HttpSink::new(cfg(&server))
        .write_batch(&[json!({"id": 1})])
        .await
        .unwrap_err();
    assert!(
        matches!(err, FaucetError::HttpStatus { status: 500, .. }),
        "{err:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1, "a POST 5xx is not resent");
}

#[tokio::test]
async fn post_is_retried_after_a_500_when_the_endpoint_is_idempotent() {
    let server = MockServer::start().await;
    let hits = counting(&server, "POST", 500).await;
    let err = HttpSink::new(cfg(&server).idempotent_endpoint(true))
        .write_batch(&[json!({"id": 1})])
        .await
        .unwrap_err();
    assert!(
        matches!(err, FaucetError::HttpStatus { status: 500, .. }),
        "{err:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 3, "1 attempt + 2 retries");
}

#[tokio::test]
async fn put_is_still_retried_after_a_500() {
    let server = MockServer::start().await;
    let hits = counting(&server, "PUT", 500).await;
    let _ = HttpSink::new(cfg(&server).method(reqwest::Method::PUT))
        .write_batch(&[json!({"id": 1})])
        .await
        .unwrap_err();
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn post_is_retried_after_429_and_503_retry_after() {
    for status in [429u16, 503] {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = hits.clone();
        Mock::given(method("POST"))
            .respond_with(move |_: &Request| {
                if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(status).insert_header("Retry-After", "0")
                } else {
                    ResponseTemplate::new(200)
                }
            })
            .mount(&server)
            .await;
        HttpSink::new(cfg(&server))
            .write_batch(&[json!({"id": 1})])
            .await
            .unwrap_or_else(|e| panic!("{status}: {e}"));
        assert_eq!(hits.load(Ordering::SeqCst), 2, "status {status}");
    }
}

#[tokio::test]
async fn array_mode_post_500_fails_the_page_without_resend() {
    let server = MockServer::start().await;
    let hits = counting(&server, "POST", 500).await;
    let sink = HttpSink::new(cfg(&server).batch_mode(HttpBatchMode::Array));
    let err = sink
        .write_batch(&[json!({"id": 1}), json!({"id": 2})])
        .await
        .unwrap_err();
    assert!(
        matches!(err, FaucetError::HttpStatus { status: 500, .. }),
        "{err:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_refused_connection_is_still_retried_for_a_post() {
    // Reserve a port, close it, and bring a server up on it after the first
    // attempt has failed to connect.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = tokio::spawn(async move {
        #[allow(clippy::disallowed_methods)] // test: delays the listener coming up
        tokio::time::sleep(Duration::from_millis(150)).await;
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let mut accepted = 0usize;
        while let Ok((mut socket, _)) = listener.accept().await {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            accepted += 1;
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await;
            if accepted >= 1 {
                return accepted;
            }
        }
        accepted
    });
    let sink = HttpSink::new(HttpSinkConfig::new(format!("http://{addr}/ingest")).max_retries(5));
    sink.write_batch(&[json!({"id": 1})])
        .await
        .expect("a failed connect is retried until the endpoint is up");
    assert_eq!(server.await.unwrap(), 1);
}
