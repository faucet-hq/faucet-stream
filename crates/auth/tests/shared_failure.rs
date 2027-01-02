//! CORE-IO-M4: callers queued behind a failed token fetch share its failure
//! instead of each running its own retry sequence against the IdP.

use faucet_auth::{OAuth2ClientCredentialsProvider, OAuth2RefreshProvider, TokenEndpointProvider};
use faucet_core::AuthProvider;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn hits(server: &MockServer) -> usize {
    server.received_requests().await.unwrap().len()
}

async fn eight_callers<P: AuthProvider>(p: &P) -> usize {
    futures::future::join_all((0..8).map(|_| p.credential()))
        .await
        .into_iter()
        .filter(Result::is_err)
        .count()
}

#[tokio::test]
async fn a_failed_client_credentials_fetch_is_one_request_sequence_not_eight() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "0"))
        .mount(&server)
        .await;
    let p = OAuth2ClientCredentialsProvider::from_config(&serde_json::json!({
        "token_url": server.uri(), "client_id": "i", "client_secret": "s",
    }))
    .unwrap();
    assert_eq!(eight_callers(&p).await, 8, "every caller errors");
    let first = hits(&server).await;
    assert!(
        first <= 4,
        "one retry sequence (<= 4 attempts), got {first}"
    );
    // A later caller is not covered by the old failure: it tries again.
    assert!(p.credential().await.is_err());
    assert!(hits(&server).await > first);
}

#[tokio::test]
async fn a_rejected_rotating_grant_is_sent_once_for_all_callers() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": "invalid_grant"})),
        )
        .mount(&server)
        .await;
    let p = OAuth2RefreshProvider::from_config(&serde_json::json!({
        "token_url": server.uri(), "client_id": "i", "client_secret": "s", "refresh_token": "rt0",
    }))
    .unwrap();
    assert_eq!(eight_callers(&p).await, 8);
    assert_eq!(
        hits(&server).await,
        1,
        "the revoked token must not be re-sent for each queued caller"
    );
}

#[tokio::test]
async fn a_failed_token_endpoint_fetch_is_shared() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "0"))
        .mount(&server)
        .await;
    let p = TokenEndpointProvider::from_config(&serde_json::json!({
        "url": server.uri(), "token_path": "$.t",
    }))
    .unwrap();
    assert_eq!(eight_callers(&p).await, 8);
    assert!(hits(&server).await <= 4);
}
