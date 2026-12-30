//! Integration tests for the shared `AuthProvider` injection path.

use std::sync::Arc;

use faucet_core::{AuthProvider, AuthReference, AuthSpec, Credential, FaucetError};
use faucet_source_graphql::{GraphqlStream, GraphqlStreamConfig};
use serde_json::json;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[derive(Debug)]
struct FixedBearer(&'static str);

#[async_trait::async_trait]
impl AuthProvider for FixedBearer {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        Ok(Credential::Bearer(self.0.to_string()))
    }
    fn provider_name(&self) -> &'static str {
        "fixed-bearer"
    }
}

#[tokio::test]
async fn injected_provider_supplies_bearer_token() {
    let server = MockServer::start().await;
    // The mock only matches when the injected provider's token is sent.
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .and(header("authorization", "Bearer INJECTED"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data": {"items": [{"id": 1}]}})),
        )
        .mount(&server)
        .await;

    let provider = Arc::new(FixedBearer("INJECTED"));
    let stream = GraphqlStream::new(
        GraphqlStreamConfig::new(
            format!("{}/graphql", server.uri()),
            "query { items { id } }",
        )
        .records_path("$.data.items[*]"),
    )
    .with_auth_provider(provider);

    let records = stream.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["id"], 1);
}

#[tokio::test]
async fn one_provider_shared_across_two_streams() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer SHARED"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data": {"items": [{"id": 1}]}})),
        )
        .mount(&server)
        .await;

    let provider: Arc<dyn AuthProvider> = Arc::new(FixedBearer("SHARED"));
    let a = GraphqlStream::new(
        GraphqlStreamConfig::new(format!("{}/a", server.uri()), "query { items { id } }")
            .records_path("$.data.items[*]"),
    )
    .with_auth_provider(provider.clone());
    let b = GraphqlStream::new(
        GraphqlStreamConfig::new(format!("{}/b", server.uri()), "query { items { id } }")
            .records_path("$.data.items[*]"),
    )
    .with_auth_provider(provider.clone());

    assert_eq!(a.fetch_all().await.unwrap().len(), 1);
    assert_eq!(b.fetch_all().await.unwrap().len(), 1);
}

#[tokio::test]
async fn unresolved_auth_reference_errors() {
    let server = MockServer::start().await;
    let mut config = GraphqlStreamConfig::new(
        format!("{}/graphql", server.uri()),
        "query { items { id } }",
    );
    // A reference with no provider supplied must error at request time.
    config.auth = AuthSpec::Reference(AuthReference {
        name: "missing".into(),
    });
    let stream = GraphqlStream::new(config);
    let err = stream.fetch_all().await.unwrap_err();
    assert!(matches!(err, FaucetError::Auth(_)), "got {err:?}");
}

/// A shared provider whose current token the server has revoked: `invalidate`
/// refreshes it (unless a newer token was already handed out), like the real
/// OAuth2 / token-endpoint providers (#789 API-06).
#[derive(Debug, Default)]
struct RevokedThenRefreshed {
    token: std::sync::Mutex<u32>,
}

#[async_trait::async_trait]
impl AuthProvider for RevokedThenRefreshed {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        Ok(Credential::Bearer(format!(
            "t{}",
            self.token.lock().unwrap()
        )))
    }
    async fn invalidate(&self, stale: &Credential) -> Result<Credential, FaucetError> {
        let mut t = self.token.lock().unwrap();
        let current = format!("t{t}");
        if !matches!(stale, Credential::Bearer(s) if *s != current) {
            *t += 1;
        }
        Ok(Credential::Bearer(format!("t{t}")))
    }
    fn provider_name(&self) -> &'static str {
        "revoked-then-refreshed"
    }
}

async fn mount_rejecting_t0(server: &MockServer, verb: &str, route: &str, ok: ResponseTemplate) {
    Mock::given(method(verb))
        .and(path(route))
        .and(header("authorization", "Bearer t0"))
        .respond_with(ResponseTemplate::new(401))
        .mount(server)
        .await;
    Mock::given(method(verb))
        .and(path(route))
        .and(header("authorization", "Bearer t1"))
        .respond_with(ok)
        .mount(server)
        .await;
}

#[tokio::test]
async fn a_revoked_shared_token_is_refreshed_and_the_request_retried() {
    let server = MockServer::start().await;
    mount_rejecting_t0(
        &server,
        "POST",
        "/graphql",
        ResponseTemplate::new(200).set_body_json(json!({"data": {"items": [{"id": 1}]}})),
    )
    .await;
    let stream = GraphqlStream::new(
        GraphqlStreamConfig::new(
            format!("{}/graphql", server.uri()),
            "query { items { id } }",
        )
        .records_path("$.data.items[*]"),
    )
    .with_auth_provider(Arc::new(RevokedThenRefreshed::default()));

    let records = stream.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
}

#[tokio::test]
async fn an_unauthenticated_graphql_error_refreshes_the_shared_token() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .and(header("authorization", "Bearer t0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "errors": [{"message": "Invalid token", "extensions": {"code": "UNAUTHENTICATED"}}]
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/graphql"))
        .and(header("authorization", "Bearer t1"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data": {"items": [{"id": 1}]}})),
        )
        .mount(&server)
        .await;
    let config = GraphqlStreamConfig::new(
        format!("{}/graphql", server.uri()),
        "query { items { id } }",
    )
    .records_path("$.data.items[*]");
    let stream = GraphqlStream::new(config.clone())
        .with_auth_provider(Arc::new(RevokedThenRefreshed::default()));
    assert_eq!(stream.fetch_all().await.unwrap().len(), 1);

    let unshared = GraphqlStream::new(
        config.auth(faucet_source_graphql::GraphqlAuth::Bearer { token: "t0".into() }),
    );
    let err = unshared.fetch_all().await.unwrap_err().to_string();
    assert!(err.contains("Invalid token"), "{err}");
}

#[derive(Debug)]
struct HungProvider;

#[async_trait::async_trait]
impl AuthProvider for HungProvider {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        std::future::pending().await
    }
    async fn invalidate(&self, _stale: &Credential) -> Result<Credential, FaucetError> {
        std::future::pending().await
    }
    fn provider_name(&self) -> &'static str {
        "hung"
    }
}

/// A provider that never answers is ended by the run's deadline (R512).
#[tokio::test]
async fn a_hung_provider_credential_is_bounded_by_the_call_deadline() {
    use faucet_core::Source;
    let stream = GraphqlStream::new(
        GraphqlStreamConfig::new("http://127.0.0.1:1/graphql", "query { items { id } }")
            .records_path("$.data.items[*]"),
    )
    .with_auth_provider(Arc::new(HungProvider));
    stream.set_call_context(
        faucet_core::CallContext::new()
            .with_deadline(tokio::time::Instant::now() + std::time::Duration::from_millis(100)),
    );
    let err = stream.fetch_all().await.unwrap_err();
    assert!(matches!(err, FaucetError::Timeout { .. }), "{err:?}");
}

/// A provider whose `invalidate` hangs after a 401 is bounded too (R512).
#[derive(Debug)]
struct HangOnInvalidate;

#[async_trait::async_trait]
impl AuthProvider for HangOnInvalidate {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        Ok(Credential::Bearer("old".into()))
    }
    async fn invalidate(&self, _stale: &Credential) -> Result<Credential, FaucetError> {
        std::future::pending().await
    }
    fn provider_name(&self) -> &'static str {
        "hang-on-invalidate"
    }
}

#[tokio::test]
async fn a_hung_invalidate_is_bounded() {
    use faucet_core::Source;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    let stream = GraphqlStream::new(
        GraphqlStreamConfig::new(server.uri(), "query { items { id } }")
            .records_path("$.data.items[*]"),
    )
    .with_auth_provider(Arc::new(HangOnInvalidate));
    stream.set_call_context(
        faucet_core::CallContext::new()
            .with_deadline(tokio::time::Instant::now() + std::time::Duration::from_millis(300)),
    );
    let err = stream.fetch_all().await.unwrap_err();
    assert!(matches!(err, FaucetError::Timeout { .. }), "{err:?}");
}
