//! #1168 R78-SQS / R127 / R128: a request whose outcome is unknown is never
//! resent; a FIFO queue gets one message per request unless `fifo_batch` is
//! set; a group that failed definitively stays held across pages.

use faucet_core::{FaucetError, Sink};
use faucet_sink_sqs::{SqsCredentials, SqsSink, SqsSinkConfig};
use serde_json::{Value, json};
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const TARGET: &str = "AmazonSQS.SendMessageBatch";

fn config(endpoint: &str, queue: &str) -> SqsSinkConfig {
    let mut c: SqsSinkConfig = serde_json::from_value(json!({
        "queue_url": format!("{endpoint}/000000000000/{queue}"),
        "region": "us-east-1",
        "endpoint_url": endpoint,
        "message_group_id": "g",
        "message_deduplication_id_field": "n",
        "concurrency": 2,
        "retry_max_attempts": 3,
        "retry_initial_backoff_ms": 1,
        "retry_max_backoff_ms": 1
    }))
    .unwrap();
    c.credentials = SqsCredentials::AccessKey {
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    };
    c
}

fn ok_body(ids: &[String]) -> Value {
    let ok: Vec<Value> = ids
        .iter()
        .map(|id| json!({"Id": id, "MessageId": format!("m-{id}"), "MD5OfMessageBody": "x"}))
        .collect();
    json!({ "Successful": ok, "Failed": [] })
}

fn json_reply(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "application/x-amz-json-1.0")
        .set_body_json(body)
}

fn error_reply(status: u16, kind: &str) -> ResponseTemplate {
    ResponseTemplate::new(status)
        .insert_header("content-type", "application/x-amz-json-1.0")
        .set_body_json(json!({"__type": format!("com.amazonaws.sqs#{kind}"), "message": kind}))
}

/// Answer every request with all of its entries accepted.
async fn accept_everything(server: &MockServer) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let ids: Vec<String> = body["Entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["Id"].as_str().unwrap().to_string())
                .collect();
            json_reply(ok_body(&ids))
        })
        .mount(server)
        .await;
}

fn rows(n: usize) -> Vec<Value> {
    (0..n).map(|i| json!({"n": i})).collect()
}

async fn request_bodies(server: &MockServer) -> Vec<Value> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect()
}

#[tokio::test]
async fn strict_fifo_sends_one_message_per_request() {
    let server = MockServer::start().await;
    accept_everything(&server).await;
    let sink = SqsSink::new(config(&server.uri(), "orders.fifo"))
        .await
        .unwrap();
    let out = sink.write_batch_partial(&rows(3)).await.unwrap();
    assert!(out.iter().all(Result::is_ok), "{out:?}");
    let bodies = request_bodies(&server).await;
    assert_eq!(bodies.len(), 3);
    assert!(
        bodies
            .iter()
            .all(|b| b["Entries"].as_array().unwrap().len() == 1)
    );
}

#[tokio::test]
async fn batched_fifo_sends_several_messages_per_request() {
    let server = MockServer::start().await;
    accept_everything(&server).await;
    let mut cfg = config(&server.uri(), "orders.fifo");
    cfg.fifo_batch = true;
    let sink = SqsSink::new(cfg).await.unwrap();
    sink.write_batch(&rows(3)).await.unwrap();
    assert_eq!(request_bodies(&server).await.len(), 1);
}

/// A not-applied rejection is resent as the same message with the same
/// deduplication id.
#[tokio::test]
async fn a_retried_not_applied_fifo_request_reuses_the_dedup_id() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(error_reply(400, "RequestThrottled"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    accept_everything(&server).await;
    let sink = SqsSink::new(config(&server.uri(), "orders.fifo"))
        .await
        .unwrap();
    sink.write_batch(&rows(1)).await.unwrap();
    let bodies = request_bodies(&server).await;
    assert_eq!(bodies.len(), 2);
    assert_eq!(
        bodies[0]["Entries"][0]["MessageDeduplicationId"],
        bodies[1]["Entries"][0]["MessageDeduplicationId"]
    );
}

/// An unknown outcome on a standard queue fails that request's messages per
/// row and is never resent.
#[tokio::test]
async fn a_500_on_a_standard_queue_is_not_resent() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(error_reply(500, "InternalError"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    accept_everything(&server).await;
    let sink = SqsSink::new(config(&server.uri(), "orders")).await.unwrap();
    let out = sink.write_batch_partial(&rows(2)).await.unwrap();
    for o in &out {
        let msg = o.as_ref().unwrap_err().to_string();
        assert!(
            msg.contains("outcome unknown") && msg.contains("not re-sent"),
            "{msg}"
        );
    }
    assert_eq!(request_bodies(&server).await.len(), 1);
}

#[tokio::test]
async fn a_standard_queue_unknown_is_a_per_row_failure_without_resend() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(error_reply(503, "ServiceUnavailable"))
        .mount(&server)
        .await;
    let sink = SqsSink::new(config(&server.uri(), "orders")).await.unwrap();
    let out = sink.write_batch_partial(&rows(1)).await.unwrap();
    assert!(out[0].is_err());
    assert_eq!(request_bodies(&server).await.len(), 1);
}

/// A request dropped at the run deadline may have landed: it is not resent.
#[tokio::test]
async fn a_timeout_on_a_standard_queue_is_not_resent() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(
            json_reply(ok_body(&["0".into()])).set_delay(std::time::Duration::from_secs(5)),
        )
        .mount(&server)
        .await;
    let sink = SqsSink::new(config(&server.uri(), "orders")).await.unwrap();
    sink.set_call_context(
        faucet_core::CallContext::new()
            .with_deadline(tokio::time::Instant::now() + std::time::Duration::from_millis(300)),
    );
    let out = sink.write_batch_partial(&rows(1)).await;
    assert!(out.is_err() || out.unwrap()[0].is_err());
    assert_eq!(request_bodies(&server).await.len(), 1);
}

/// With the AWS SDK's own retry layer on, a 503 is resent inside `.send()`;
/// one request proves the layer is off.
#[tokio::test]
async fn sdk_retries_are_disabled() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(error_reply(503, "ServiceUnavailable"))
        .mount(&server)
        .await;
    let sink = SqsSink::new(config(&server.uri(), "orders")).await.unwrap();
    let _ = sink.write_batch_partial(&rows(1)).await;
    assert_eq!(request_bodies(&server).await.len(), 1);
}

/// A FIFO unknown outcome is not resent and fails the whole page with a typed,
/// non-DLQ-able error; the group is not held afterwards.
#[tokio::test]
async fn a_fifo_unknown_outcome_is_not_resent_and_fails_the_page() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(error_reply(500, "InternalError"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    accept_everything(&server).await;
    let sink = SqsSink::new(config(&server.uri(), "orders.fifo"))
        .await
        .unwrap();
    let err = sink.write_batch_partial(&rows(2)).await.unwrap_err();
    assert!(matches!(err, FaucetError::OutcomeUnknown { .. }), "{err:?}");
    assert_eq!(request_bodies(&server).await.len(), 1, "not resent");

    // an_unknown_outcome_does_not_populate_the_held_set: the next write is sent.
    let out = sink.write_batch_partial(&rows(2)).await.unwrap();
    assert!(out.iter().all(Result::is_ok), "{out:?}");
}

/// In batched FIFO mode, a retry that fails definitively keeps the message SQS
/// already accepted and fails only the open one.
#[tokio::test]
async fn batched_fifo_keeps_an_accepted_rows_ack_when_the_retry_fails_as_a_whole() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(json_reply(json!({
            "Successful": [{"Id": "1", "MessageId": "m", "MD5OfMessageBody": "x"}],
            "Failed": [{"Id": "0", "SenderFault": false, "Code": "InternalError", "Message": "later"}]
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(error_reply(400, "InvalidParameterValue"))
        .mount(&server)
        .await;
    let mut cfg = config(&server.uri(), "orders.fifo");
    cfg.fifo_batch = true;
    let sink = SqsSink::new(cfg).await.unwrap();
    let out = sink.write_batch_partial(&rows(2)).await.unwrap();
    assert!(out[0].is_err());
    assert!(
        out[1].is_ok(),
        "the accepted message keeps its ack: {out:?}"
    );
}

/// A 256 KiB-limited queue's parts are sent once each; only a failed entry is
/// resent in batched FIFO mode.
#[tokio::test]
async fn the_256kib_fallback_does_not_resend_accepted_entries() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(error_reply(400, "BatchRequestTooLong"))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    // The part carrying message 1 fails once (not sender fault), then lands.
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .and(wiremock::matchers::body_string_contains(r#""Id":"1""#))
        .respond_with(json_reply(json!({
            "Successful": [],
            "Failed": [{"Id": "1", "SenderFault": false, "Code": "InternalError", "Message": "x"}]
        })))
        .up_to_n_times(1)
        .with_priority(2)
        .mount(&server)
        .await;
    accept_everything(&server).await;
    let mut cfg = config(&server.uri(), "orders.fifo");
    cfg.fifo_batch = true;
    let sink = SqsSink::new(cfg).await.unwrap();
    let body = "x".repeat(150 * 1024);
    let rows: Vec<Value> = (0..3).map(|n| json!({"n": n, "body": body})).collect();
    let out = sink.write_batch_partial(&rows).await.unwrap();
    assert!(out.iter().all(Result::is_ok), "{out:?}");
    let bodies = request_bodies(&server).await;
    let count = |id: &str| {
        bodies
            .iter()
            .flat_map(|b| b["Entries"].as_array().unwrap().iter())
            .filter(|e| e["Id"] == id)
            .count()
    };
    // Message 0 and 2 are sent once in the parts (plus the too-long attempt,
    // which carried all three); message 1 once more for its retry.
    assert_eq!(count("0"), 2, "{bodies:?}");
    assert_eq!(count("2"), 2, "{bodies:?}");
    assert_eq!(count("1"), 3, "{bodies:?}");
}

// ─── R128: a failed group stays held across pages ────────────────────────────

async fn failing_first_message(server: &MockServer) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(json_reply(json!({
            "Successful": [],
            "Failed": [{"Id": "0", "SenderFault": true, "Code": "InvalidParameterValue", "Message": "bad"}]
        })))
        .up_to_n_times(1)
        .mount(server)
        .await;
    accept_everything(server).await;
}

#[tokio::test]
async fn a_failed_group_stays_held_across_pages() {
    let server = MockServer::start().await;
    failing_first_message(&server).await;
    let sink = SqsSink::new(config(&server.uri(), "orders.fifo"))
        .await
        .unwrap();
    let first = sink.write_batch_partial(&rows(1)).await.unwrap();
    assert!(first[0].is_err());
    let second = sink.write_batch_partial(&rows(2)).await.unwrap();
    for o in &second {
        assert!(
            o.as_ref()
                .unwrap_err()
                .to_string()
                .contains("an earlier message of its FIFO group failed")
        );
    }
    assert_eq!(
        request_bodies(&server).await.len(),
        1,
        "nothing more was sent"
    );
}

#[tokio::test]
async fn hold_failed_groups_false_restores_per_page_holdback() {
    let server = MockServer::start().await;
    failing_first_message(&server).await;
    let mut cfg = config(&server.uri(), "orders.fifo");
    cfg.hold_failed_groups = false;
    let sink = SqsSink::new(cfg).await.unwrap();
    assert!(sink.write_batch_partial(&rows(1)).await.unwrap()[0].is_err());
    let second = sink.write_batch_partial(&rows(2)).await.unwrap();
    assert!(second.iter().all(Result::is_ok), "{second:?}");
}
