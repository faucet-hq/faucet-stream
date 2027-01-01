//! A redirect must never make a statement look delivered (PR #1194 review,
//! B1-2): the sink's client follows none, so the statement is sent once and the
//! `3xx` is its definite failure.

use faucet_core::{FaucetError, Sink};
use faucet_sink_snowflake::{SnowflakeAuth, SnowflakeSink, SnowflakeSinkConfig};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn a_redirected_statement_is_sent_once_and_fails_definitely() {
    for status in [301u16, 302, 303, 307, 308] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v2/statements"))
            .respond_with(ResponseTemplate::new(status).insert_header("location", "/final"))
            .mount(&server)
            .await;
        // Where a client that followed would land: a replayed POST answers
        // success, a GET answers a landing page.
        Mock::given(path("/final"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"code": "090001"})))
            .mount(&server)
            .await;
        let sink = SnowflakeSink::new(SnowflakeSinkConfig::new(
            "xy12345",
            "WH",
            "DB",
            "PUBLIC",
            "events",
            SnowflakeAuth::OAuth {
                token: "tok".into(),
            },
        ))
        .unwrap()
        .with_endpoint(format!("{}/api/v2/statements", server.uri()));
        let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        assert!(
            !matches!(err, FaucetError::OutcomeUnknown { .. }),
            "{status}: a redirect is a definite failure: {err:?}"
        );
        assert!(err.to_string().contains(&status.to_string()), "{err}");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            1,
            "{status}: nothing was replayed or fetched"
        );
        assert_eq!(requests[0].method.as_str(), "POST");
    }
}
