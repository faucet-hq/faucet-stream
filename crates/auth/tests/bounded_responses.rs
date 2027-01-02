//! CORE-IO-L2/L10/L12: token replies are bounded, error text is bounded, and
//! no empty `scope=` is sent.

use faucet_auth::{OAuth2ClientCredentialsProvider, TokenEndpointProvider};
use faucet_core::AuthProvider;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn a_token_reply_above_one_mebibyte_is_refused() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; 2 << 20]))
        .mount(&server)
        .await;
    let p = TokenEndpointProvider::from_config(&serde_json::json!({
        "url": server.uri(), "token_path": "$.t",
    }))
    .unwrap();
    let err = p.credential().await.unwrap_err().to_string();
    assert!(err.contains("larger than the 1048576-byte limit"), "{err}");
}

#[tokio::test]
async fn a_large_error_body_is_truncated_not_fatal() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(403).set_body_bytes(vec![b'e'; 3 << 20]))
        .mount(&server)
        .await;
    let p = TokenEndpointProvider::from_config(&serde_json::json!({
        "url": server.uri(), "token_path": "$.t",
    }))
    .unwrap();
    let err = p.credential().await.unwrap_err().to_string();
    assert!(
        err.contains("HTTP 403") && err.len() < 2300,
        "{}",
        err.len()
    );
}

#[tokio::test]
async fn no_scope_parameter_is_sent_when_none_is_configured() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": "A", "expires_in": 3600,
        })))
        .mount(&server)
        .await;
    let p = OAuth2ClientCredentialsProvider::from_config(&serde_json::json!({
        "token_url": server.uri(), "client_id": "i", "client_secret": "s",
    }))
    .unwrap();
    p.credential().await.unwrap();
    let body =
        String::from_utf8(server.received_requests().await.unwrap()[0].body.clone()).unwrap();
    assert!(!body.contains("scope"), "{body}");
}
