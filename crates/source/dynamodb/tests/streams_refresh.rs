//! R336 end to end: when a finished shard's children cannot be found because
//! `DescribeStream` keeps failing, the run fails (rather than ending
//! "successfully" with the children unread). A fake DynamoDB Streams endpoint
//! answers the first listing, a shard that closes at once, and then errors.

mod common;

use faucet_core::Source;
use faucet_source_dynamodb::{DynamoDbSource, ReadMode};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

struct FakeStreams {
    describes: AtomicUsize,
}

impl Respond for FakeStreams {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let target = req
            .headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let json = |body: serde_json::Value| {
            ResponseTemplate::new(200).set_body_raw(body.to_string(), "application/x-amz-json-1.0")
        };
        if target.ends_with("DescribeStream") {
            // The first listing works; every later one (the refresh after the
            // shard closed) is a server error.
            if self.describes.fetch_add(1, Ordering::SeqCst) == 0 {
                return json(json!({"StreamDescription": {
                    "StreamArn": "arn:aws:dynamodb:us-east-1:1:table/t/stream/1",
                    "StreamStatus": "ENABLED",
                    "Shards": [{
                        "ShardId": "shard-1",
                        "SequenceNumberRange": {"StartingSequenceNumber": "1"}
                    }]
                }}));
            }
            return ResponseTemplate::new(500).set_body_raw(
                json!({"__type": "com.amazonaws.dynamodb.v20120810#InternalServerError",
                       "message": "down"})
                .to_string(),
                "application/x-amz-json-1.0",
            );
        }
        if target.ends_with("GetShardIterator") {
            return json(json!({"ShardIterator": "it-1"}));
        }
        if target.ends_with("GetRecords") {
            // No next iterator: the shard is closed and drained.
            return json(json!({"Records": []}));
        }
        ResponseTemplate::new(400)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_shard_refresh_fails_the_run() {
    let server = MockServer::start().await;
    let fake = FakeStreams {
        describes: AtomicUsize::new(0),
    };
    Mock::given(wiremock::matchers::any())
        .respond_with(fake)
        .mount(&server)
        .await;
    let mut cfg = common::config(&server.uri(), "t");
    cfg.mode = ReadMode::Streams;
    cfg.stream_arn = Some("arn:aws:dynamodb:us-east-1:1:table/t/stream/1".into());
    cfg.idle_termination_secs = Some(2);
    cfg.shard_concurrency = 1;
    cfg.retry.initial_backoff_ms = 1;
    cfg.retry.max_backoff_ms = 2;
    cfg.retry.max_retries = 1;
    let source = DynamoDbSource::new(cfg).await.expect("source");
    let err = source
        .fetch_all()
        .await
        .expect_err("the refresh keeps failing");
    assert!(err.to_string().contains("DescribeStream"), "{err}");
}
