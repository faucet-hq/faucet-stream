//! Per-entry PutRecords failures, which LocalStack never produces, against a
//! mock Kinesis endpoint.

use faucet_core::Sink;
use faucet_sink_kinesis::{KinesisCredentials, KinesisSink, KinesisSinkConfig};
use serde_json::{Value, json};
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn config(endpoint: &str, batch_size: usize) -> KinesisSinkConfig {
    let mut c: KinesisSinkConfig = serde_json::from_value(json!({
        "stream_name": "orders",
        "region": "us-east-1",
        "endpoint_url": endpoint,
        "partition_key": { "type": "field", "name": "k" },
        "batch_size": batch_size,
        "concurrency": 1,
        "retry_max_attempts": 2,
        "retry_initial_backoff_ms": 1,
        "retry_max_backoff_ms": 1
    }))
    .unwrap();
    c.credentials = KinesisCredentials::AccessKey {
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    };
    c
}

fn reply(records: Value) -> ResponseTemplate {
    let failed = records
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r.get("ErrorCode").is_some())
        .count();
    ResponseTemplate::new(200)
        .insert_header("content-type", "application/x-amz-json-1.1")
        .set_body_json(json!({ "FailedRecordCount": failed, "Records": records }))
}

fn ok() -> Value {
    json!({ "SequenceNumber": "1", "ShardId": "shardId-000000000000" })
}

fn throttled() -> Value {
    json!({ "ErrorCode": "ProvisionedThroughputExceededException", "ErrorMessage": "slow down" })
}

async fn put_records(server: &MockServer, times: u64, records: Value) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", "Kinesis_20131202.PutRecords"))
        .respond_with(reply(records))
        .up_to_n_times(times)
        .mount(server)
        .await;
}

/// Kinesis does not order the entries of one request: an earlier entry of a key
/// that is accepted only on the resend lands after a later one. Both are
/// written; the inversion is warned and counted, never turned into a failure.
#[tokio::test]
async fn an_entry_accepted_after_a_later_entry_of_its_key_still_succeeds() {
    let server = MockServer::start().await;
    put_records(&server, 1, json!([throttled(), ok()])).await;
    put_records(&server, 1, json!([ok()])).await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();
    let out = sink
        .write_batch_partial(&[json!({"k": "same", "n": 1}), json!({"k": "same", "n": 2})])
        .await
        .unwrap();
    assert!(out.iter().all(Result::is_ok), "{out:?}");
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_throttled_entry_is_resent_alone_and_then_lands() {
    let server = MockServer::start().await;
    put_records(&server, 1, json!([throttled(), ok()])).await;
    put_records(&server, 1, json!([ok()])).await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();

    let out = sink
        .write_batch_partial(&[json!({"k": "a", "n": 1}), json!({"k": "b", "n": 2})])
        .await
        .unwrap();
    assert!(out.iter().all(Result::is_ok), "{out:?}");

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    let resent: Value = serde_json::from_slice(&requests[1].body).unwrap();
    let entries = resent["Records"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "only the throttled entry is resent");
    assert_eq!(entries[0]["PartitionKey"], "a");
}

#[tokio::test]
async fn an_entry_failing_every_attempt_fails_its_key_and_the_records_behind_it() {
    let server = MockServer::start().await;
    put_records(&server, 2, json!([throttled()])).await;
    put_records(&server, 1, json!([ok()])).await;
    let sink = KinesisSink::new(config(&server.uri(), 1)).await.unwrap();

    let out = sink
        .write_batch_partial(&[
            json!({"k": "a", "n": 1}),
            json!({"k": "a", "n": 2}),
            json!({"k": "b", "n": 3}),
        ])
        .await
        .unwrap();
    let first = out[0].as_ref().unwrap_err().to_string();
    assert!(
        first.contains("rejected after 2 attempt(s)")
            && first.contains("ProvisionedThroughputExceededException")
            && first.contains("slow down"),
        "{first}"
    );
    let second = out[1].as_ref().unwrap_err().to_string();
    assert!(
        second.contains("an earlier record with key 'a' failed"),
        "{second}"
    );
    assert!(out[2].is_ok(), "another key is unaffected: {:?}", out[2]);
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        3,
        "the record behind the failed one is never sent"
    );
}

#[tokio::test]
async fn an_unreadable_response_fails_the_write_without_retrying() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", "Kinesis_20131202.PutRecords"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/x-amz-json-1.1")
                .set_body_string("not json"),
        )
        .mount(&server)
        .await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();

    let err = sink
        .write_batch(&[json!({"k": "a", "n": 1})])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("outcome unknown after 1 attempt(s)") && err.contains("not re-sent"),
        "{err}"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn an_explicit_hash_key_outside_the_kinesis_range_fails_only_its_row() {
    let server = MockServer::start().await;
    put_records(&server, 1, json!([ok()])).await;
    let mut cfg = config(&server.uri(), 500);
    cfg.explicit_hash_key =
        serde_json::from_value(json!({ "type": "field", "name": "h" })).unwrap();
    let sink = KinesisSink::new(cfg).await.unwrap();

    let out = sink
        .write_batch_partial(&[
            json!({"k": "a", "h": "340282366920938463463374607431768211456"}),
            json!({"k": "b", "h": "not-a-number"}),
            json!({"k": "c", "h": "5"}),
        ])
        .await
        .unwrap();
    for bad in &out[..2] {
        let err = bad.as_ref().unwrap_err().to_string();
        assert!(
            err.contains("explicit hash key must be a decimal integer in [0, 2^128)"),
            "{err}"
        );
    }
    assert!(out[2].is_ok(), "{:?}", out[2]);

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let sent: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let entries = sent["Records"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "the rejected rows are never sent");
    assert_eq!(entries[0]["PartitionKey"], "c");
    assert_eq!(entries[0]["ExplicitHashKey"], "5");
}

/// A request the service declined with a throttling code (it did not act) is
/// sent again after the backoff, and the page lands on the retry.
#[tokio::test]
async fn a_throttled_request_is_resent() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", "Kinesis_20131202.PutRecords"))
        .respond_with(
            ResponseTemplate::new(400)
                .insert_header("content-type", "application/x-amz-json-1.1")
                .set_body_json(json!({
                    "__type": "ProvisionedThroughputExceededException",
                    "message": "slow down"
                })),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    put_records(&server, 1, json!([ok()])).await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();

    assert_eq!(
        sink.write_batch(&[json!({"k": "a", "n": 1})])
            .await
            .unwrap(),
        1
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

fn error_reply(status: u16, kind: &str) -> ResponseTemplate {
    ResponseTemplate::new(status)
        .insert_header("content-type", "application/x-amz-json-1.1")
        .set_body_json(json!({"__type": kind, "message": "boom"}))
}

async fn mount_error(server: &MockServer, status: u16, kind: &str, times: u64) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", "Kinesis_20131202.PutRecords"))
        .respond_with(error_reply(status, kind))
        .up_to_n_times(times)
        .mount(server)
        .await;
}

fn retrying(endpoint: &str) -> KinesisSinkConfig {
    let mut c = config(endpoint, 500);
    c.retry_max_attempts = 3;
    c
}

/// A 5xx may follow a write the service already applied: the records fail as
/// "outcome unknown" and the request is never resent (#1168 R78).
#[tokio::test]
async fn a_500_is_not_resent() {
    let server = MockServer::start().await;
    mount_error(&server, 500, "InternalFailure", 1).await;
    put_records(&server, 1, json!([ok()])).await;
    let sink = KinesisSink::new(retrying(&server.uri())).await.unwrap();

    let err = sink
        .write_batch(&[json!({"k": "a", "n": 1})])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("outcome unknown") && err.contains("not re-sent"),
        "{err}"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

/// With the AWS SDK's own retry layer on, a 503 is resent inside `.send()`;
/// one request proves the layer is off.
#[tokio::test]
async fn sdk_retries_are_disabled() {
    let server = MockServer::start().await;
    mount_error(&server, 503, "ServiceUnavailable", 5).await;
    let sink = KinesisSink::new(retrying(&server.uri())).await.unwrap();
    let _ = sink.write_batch(&[json!({"k": "a", "n": 1})]).await;
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_refused_request_is_labelled_refused_and_not_resent() {
    let server = MockServer::start().await;
    mount_error(&server, 400, "ResourceNotFoundException", 5).await;
    let sink = KinesisSink::new(retrying(&server.uri())).await.unwrap();
    let err = sink
        .write_batch(&[json!({"k": "a", "n": 1})])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("refused"), "{err}");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn an_expired_token_rejection_is_resent() {
    let server = MockServer::start().await;
    mount_error(&server, 400, "ExpiredTokenException", 1).await;
    put_records(&server, 1, json!([ok()])).await;
    let sink = KinesisSink::new(retrying(&server.uri())).await.unwrap();
    assert_eq!(
        sink.write_batch(&[json!({"k": "a", "n": 1})])
            .await
            .unwrap(),
        1
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

/// A server that reads the request and closes the connection without
/// answering: the body was written, so the outcome is unknown.
#[tokio::test]
async fn a_reset_after_the_body_is_not_resent() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8192];
            let _ = socket.read(&mut buf).await;
            drop(socket);
        }
    });
    let sink = KinesisSink::new(retrying(&format!("http://{addr}")))
        .await
        .unwrap();
    let err = sink
        .write_batch(&[json!({"k": "a", "n": 1})])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("outcome unknown"), "{err}");
    assert_eq!(accepted.load(Ordering::SeqCst), 1, "{err}");
}

/// A connection that could not be established never carried the request:
/// resend until the endpoint is up.
#[tokio::test]
async fn a_refused_connection_is_resent() {
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = reserved.local_addr().unwrap();
    drop(reserved);
    let late = tokio::spawn(async move {
        #[allow(clippy::disallowed_methods)] // test: the endpoint comes up after the first attempt
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let listener = std::net::TcpListener::bind(addr).unwrap();
        let server = MockServer::builder().listener(listener).start().await;
        put_records(&server, 1, json!([ok()])).await;
        server
    });
    let mut cfg = config(&format!("http://{addr}"), 500);
    cfg.retry_max_attempts = 20;
    cfg.retry_initial_backoff_ms = 100;
    cfg.retry_max_backoff_ms = 100;
    let sink = KinesisSink::new(cfg).await.unwrap();
    assert_eq!(
        sink.write_batch(&[json!({"k": "a", "n": 1})])
            .await
            .unwrap(),
        1
    );
    let server = late.await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

/// A name that does not resolve never reached a server, so it is resent until
/// the attempt budget runs out (not reported as an unknown outcome).
#[tokio::test]
async fn a_dns_failure_is_resent() {
    let mut cfg = config("http://faucet-no-such-host.invalid:4566", 500);
    cfg.retry_max_attempts = 2;
    let sink = KinesisSink::new(cfg).await.unwrap();
    let err = sink
        .write_batch(&[json!({"k": "a", "n": 1})])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("failed after 2 attempts") && !err.contains("outcome unknown"),
        "{err}"
    );
}

/// The engine's poison / retry path may resend a failed row only when the sink
/// says a plain write is replay safe. A row that failed as "outcome unknown"
/// (a timeout included) must never be resent that way, so the sink must not
/// claim it (#1168 L4).
#[tokio::test]
async fn a_timeout_unknown_row_is_never_resent_by_the_engine() {
    let sink = KinesisSink::new(config("http://127.0.0.1:1", 500))
        .await
        .unwrap();
    assert!(!sink.write_batch_is_replay_safe());
}

/// Rows confirmed by an earlier request are kept when a later request of the
/// same page fails, in one lane.
#[tokio::test]
async fn a_later_request_failure_keeps_the_earlier_requests_confirmed_rows() {
    let server = MockServer::start().await;
    put_records(&server, 1, json!([ok()])).await;
    mount_error(&server, 500, "InternalFailure", 5).await;
    let sink = KinesisSink::new(config(&server.uri(), 1)).await.unwrap();
    let out = sink
        .write_batch_partial(&[
            json!({"k": "a", "n": 1}),
            json!({"k": "b", "n": 2}),
            json!({"k": "c", "n": 3}),
        ])
        .await
        .expect("some rows were confirmed, so the page is not an outer error");
    assert!(out[0].is_ok(), "{:?}", out[0]);
    assert!(out[1].is_err() && out[2].is_err());
}

#[tokio::test]
async fn a_partial_response_then_a_failing_resend_keeps_the_confirmed_rows() {
    let server = MockServer::start().await;
    put_records(&server, 1, json!([throttled(), ok(), ok()])).await;
    mount_error(&server, 500, "InternalFailure", 5).await;
    let sink = KinesisSink::new(retrying(&server.uri())).await.unwrap();
    let out = sink
        .write_batch_partial(&[
            json!({"k": "a", "n": 1}),
            json!({"k": "b", "n": 2}),
            json!({"k": "c", "n": 3}),
        ])
        .await
        .unwrap();
    assert!(
        out[0]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("outcome unknown")
    );
    assert!(out[1].is_ok() && out[2].is_ok(), "{out:?}");
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn accepted_entries_of_a_failed_key_are_not_resent() {
    let server = MockServer::start().await;
    let mut first = vec![throttled()];
    first.extend((0..9).map(|_| ok()));
    put_records(&server, 1, json!(first)).await;
    mount_error(&server, 500, "InternalFailure", 5).await;
    let sink = KinesisSink::new(retrying(&server.uri())).await.unwrap();
    let rows: Vec<Value> = (0..10).map(|n| json!({"k": "same", "n": n})).collect();
    let out = sink.write_batch_partial(&rows).await.unwrap();
    assert!(out[0].is_err());
    assert!(out[1..].iter().all(Result::is_ok), "{out:?}");
    let requests = server.received_requests().await.unwrap();
    let resent: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(
        resent["Records"].as_array().unwrap().len(),
        1,
        "only the failed entry is resent"
    );
}

#[tokio::test]
async fn lanes_keep_each_others_outcomes_when_one_lane_fails() {
    // Two keys in two lanes (concurrency 2); the lane carrying "bad" fails as
    // a whole while the other lane's request succeeds.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|req: &wiremock::Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            if body["Records"][0]["PartitionKey"] == "bad" {
                error_reply(500, "InternalFailure")
            } else {
                reply(json!([ok()]))
            }
        })
        .mount(&server)
        .await;
    let mut cfg = config(&server.uri(), 500);
    cfg.concurrency = 8;
    let sink = KinesisSink::new(cfg).await.unwrap();
    // These keys hash to four different lanes of eight (a key that shared
    // "bad"'s lane would fail with it, by design).
    let rows: Vec<Value> = ["bad", "other", "fine", "also"]
        .iter()
        .map(|k| json!({"k": k, "n": 1}))
        .collect();
    let out = sink.write_batch_partial(&rows).await.unwrap();
    assert!(out[0].is_err(), "{:?}", out[0]);
    assert!(out[1..].iter().all(Result::is_ok), "{out:?}");
}

#[tokio::test]
async fn no_confirmed_row_keeps_the_outer_error() {
    let server = MockServer::start().await;
    mount_error(&server, 500, "InternalFailure", 5).await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();
    assert!(
        sink.write_batch_partial(&[json!({"k": "a", "n": 1})])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_response_with_fewer_results_than_entries_fails_every_entry() {
    let server = MockServer::start().await;
    put_records(&server, 1, json!([ok()])).await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();

    let out = sink
        .write_batch_partial(&[json!({"k": "a", "n": 1}), json!({"k": "b", "n": 2})])
        .await
        .unwrap();
    for o in &out {
        let msg = o.as_ref().unwrap_err().to_string();
        assert!(
            msg.contains("1 result(s)") && msg.contains("for 2 entries"),
            "{msg}"
        );
    }
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        1,
        "not resent"
    );
}

#[tokio::test]
async fn an_empty_records_array_is_not_reported_as_delivered() {
    let server = MockServer::start().await;
    put_records(&server, 1, json!([])).await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();

    assert!(
        sink.write_batch(&[json!({"k": "a", "n": 1})])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_failed_record_count_that_disagrees_with_the_results_fails_every_entry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", "Kinesis_20131202.PutRecords"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/x-amz-json-1.1")
                .set_body_json(json!({ "FailedRecordCount": 1, "Records": [ok()] })),
        )
        .mount(&server)
        .await;
    let sink = KinesisSink::new(config(&server.uri(), 500)).await.unwrap();

    let out = sink
        .write_batch_partial(&[json!({"k": "a", "n": 1})])
        .await
        .unwrap();
    let msg = out[0].as_ref().unwrap_err().to_string();
    assert!(msg.contains("FailedRecordCount 1"), "{msg}");
}
