//! #1168 R216 / R217 against a mock SQS endpoint: a buffered read settles only
//! after the whole read succeeded, a FIFO buffered read is refused, and a slow
//! consumer does not eat the idle window.
#![allow(clippy::disallowed_methods)] // tests drive time directly

use std::time::Duration;

use faucet_core::Source;
use faucet_source_sqs::{SqsCredentials, SqsSource, SqsSourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, ResponseTemplate};

const RECEIVE: &str = "AmazonSQS.ReceiveMessage";
const DELETE: &str = "AmazonSQS.DeleteMessageBatch";

fn config(server: &MockServer, queue: &str) -> SqsSourceConfig {
    let mut c = SqsSourceConfig::new(format!("{}/000000000000/{queue}", server.uri()));
    c.endpoint_url = Some(server.uri());
    c.region = Some("us-east-1".into());
    c.credentials = SqsCredentials::AccessKey {
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    };
    c.idle_timeout_secs = Some(1);
    c.wait_time_seconds = 0;
    c.visibility_extension_secs = 0;
    c.batch_size = 1;
    c
}

fn received(ids: &[&str]) -> ResponseTemplate {
    let messages: Vec<Value> = ids
        .iter()
        .map(|id| {
            json!({
                "MessageId": format!("m-{id}"),
                "ReceiptHandle": format!("rh-{id}"),
                "Body": format!(r#"{{"id":"{id}"}}"#),
                "MD5OfBody": "x",
            })
        })
        .collect();
    ResponseTemplate::new(200)
        .insert_header("content-type", "application/x-amz-json-1.0")
        .set_body_json(json!({ "Messages": messages }))
}

async fn mount_receive(server: &MockServer, response: ResponseTemplate, times: u64) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", RECEIVE))
        .respond_with(response)
        .up_to_n_times(times)
        .mount(server)
        .await;
}

async fn mount_delete(server: &MockServer) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", DELETE))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/x-amz-json-1.0")
                .set_body_json(json!({"Successful": [], "Failed": []})),
        )
        .mount(server)
        .await;
}

async fn deletes(server: &MockServer) -> usize {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| {
            r.headers
                .get("x-amz-target")
                .is_some_and(|v| v.to_str().unwrap_or("") == DELETE)
        })
        .count()
}

#[tokio::test]
async fn buffered_fetch_does_not_delete_when_a_later_receive_fails() {
    let server = MockServer::start().await;
    mount_receive(&server, received(&["a", "b"]), 1).await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", RECEIVE))
        .respond_with(ResponseTemplate::new(400).set_body_string("{}"))
        .mount(&server)
        .await;
    mount_delete(&server).await;
    let source = SqsSource::new(config(&server, "q")).await.unwrap();
    assert!(source.fetch_all().await.is_err());
    assert_eq!(deletes(&server).await, 0, "nothing deleted: SQS redelivers");
}

#[tokio::test]
async fn buffered_fetch_deletes_after_all_pages_are_collected() {
    let server = MockServer::start().await;
    mount_receive(&server, received(&["a"]), 1).await;
    mount_receive(&server, received(&["b"]), 1).await;
    mount_receive(
        &server,
        ResponseTemplate::new(200)
            .insert_header("content-type", "application/x-amz-json-1.0")
            .set_body_json(json!({})),
        100,
    )
    .await;
    mount_delete(&server).await;
    let source = SqsSource::new(config(&server, "q")).await.unwrap();
    let records = source.fetch_all().await.unwrap();
    assert_eq!(records, vec![json!({"id": "a"}), json!({"id": "b"})]);
    assert!(
        deletes(&server).await >= 1,
        "settled once the read succeeded"
    );
}

/// With no lease renewal a message's visibility lapses during a long buffered
/// read and SQS hands it out again with a new receipt handle. The read returns
/// it once and deletes it with the newest handle (the only one SQS honours).
#[tokio::test]
async fn a_message_received_again_is_returned_once_and_deleted_with_its_newest_handle() {
    let server = MockServer::start().await;
    mount_receive(&server, received(&["a", "b"]), 1).await;
    let again = ResponseTemplate::new(200)
        .insert_header("content-type", "application/x-amz-json-1.0")
        .set_body_json(json!({ "Messages": [{
            "MessageId": "m-a",
            "ReceiptHandle": "rh-a-again",
            "Body": r#"{"id":"a"}"#,
            "MD5OfBody": "x",
        }]}));
    mount_receive(&server, again, 1).await;
    mount_receive(
        &server,
        ResponseTemplate::new(200)
            .insert_header("content-type", "application/x-amz-json-1.0")
            .set_body_json(json!({})),
        100,
    )
    .await;
    mount_delete(&server).await;
    let source = SqsSource::new(config(&server, "q")).await.unwrap();
    let records = source.fetch_all().await.unwrap();
    assert_eq!(records, vec![json!({"id": "a"}), json!({"id": "b"})]);
    let bodies: Vec<String> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| {
            r.headers
                .get("x-amz-target")
                .is_some_and(|v| v.to_str().unwrap_or("") == DELETE)
        })
        .map(|r| String::from_utf8_lossy(&r.body).into_owned())
        .collect();
    let all = bodies.join("\n");
    assert!(all.contains("rh-a-again"), "newest handle deleted: {all}");
    assert!(all.contains("rh-b"), "{all}");
    assert!(!all.contains("\"rh-a\""), "stale handle not sent: {all}");
}

#[tokio::test]
async fn a_fifo_buffered_fetch_is_refused() {
    let server = MockServer::start().await;
    let source = SqsSource::new(config(&server, "orders.fifo"))
        .await
        .unwrap();
    let err = source.fetch_all().await.unwrap_err().to_string();
    assert!(
        err.contains("buffered read of a FIFO queue") && err.contains("stream_pages"),
        "{err}"
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

/// The consumer takes longer than the idle window on the first page. Idle
/// termination is measured from when the pipeline resumed the source, so the
/// message that arrives after one empty receive is still delivered.
#[tokio::test]
async fn a_slow_consumer_does_not_consume_the_idle_window() {
    let server = MockServer::start().await;
    mount_receive(&server, received(&["a"]), 1).await;
    mount_receive(
        &server,
        ResponseTemplate::new(200)
            .insert_header("content-type", "application/x-amz-json-1.0")
            .set_body_json(json!({})),
        1,
    )
    .await;
    mount_receive(&server, received(&["b"]), 1).await;
    mount_receive(
        &server,
        ResponseTemplate::new(200)
            .insert_header("content-type", "application/x-amz-json-1.0")
            .set_body_json(json!({})),
        100,
    )
    .await;
    mount_delete(&server).await;
    let source = SqsSource::new(config(&server, "q")).await.unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1);
    let mut seen = Vec::new();
    while let Some(page) = pages.next().await {
        seen.extend(page.unwrap().records);
        // A sink slower than the idle window.
        tokio::time::sleep(Duration::from_millis(1500)).await;
    }
    assert_eq!(seen, vec![json!({"id": "a"}), json!({"id": "b"})]);
}
