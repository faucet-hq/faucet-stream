//! A redirect must never make a statement look delivered (PR #1194 review,
//! B1-2): the sink's client follows none, so the statement is sent once and the
//! `3xx` is its definite failure.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
mod common;

use common::{Warehouse, sink};
use faucet_core::{FaucetError, Sink};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, ResponseTemplate};

#[tokio::test]
async fn a_redirected_statement_is_sent_once_and_fails_definitely() {
    for status in [303u16, 307, 308] {
        let wh = Warehouse::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(status).insert_header("location", "/final"))
            .with_priority(1)
            .mount(&wh.server)
            .await;
        Mock::given(path("/final"))
            .respond_with(ResponseTemplate::new(200).set_body_json(common::ok()))
            .mount(&wh.server)
            .await;
        let s = sink(&wh, |_| {});
        let err = s.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        assert!(
            !matches!(err, FaucetError::OutcomeUnknown { .. }),
            "{status}: a redirect is a definite failure: {err:?}"
        );
        let requests = wh.server.received_requests().await.unwrap();
        assert!(
            requests.iter().all(|r| r.url.path() != "/final"),
            "{status}: nothing was replayed or fetched: {requests:?}"
        );
    }
}
