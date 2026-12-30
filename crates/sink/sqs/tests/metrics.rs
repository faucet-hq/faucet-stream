//! #1168 R127 / R128: the order-inversion and held-group counters.

use std::future::Future;

use faucet_core::Sink;
use faucet_sink_sqs::{SqsCredentials, SqsSink, SqsSinkConfig};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use serde_json::{Value, json};
use wiremock::matchers::{header, method};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const TARGET: &str = "AmazonSQS.SendMessageBatch";

type Counter = (String, Vec<(String, String)>, u64);

/// Run `fut` on a current-thread runtime under a local recorder and return the
/// counters it emitted as `(name, labels, value)`.
fn counters<F: Future<Output = ()>>(fut: F) -> Vec<Counter> {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    metrics::with_local_recorder(&recorder, || rt.block_on(fut));
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, _, _, v)| match v {
            DebugValue::Counter(n) => Some((
                key.key().name().to_string(),
                key.key()
                    .labels()
                    .map(|l| (l.key().to_string(), l.value().to_string()))
                    .collect(),
                n,
            )),
            _ => None,
        })
        .collect()
}

fn value_of(all: &[Counter], name: &str, label: (&str, &str)) -> u64 {
    all.iter()
        .filter(|(n, labels, _)| {
            n == name
                && labels
                    .iter()
                    .any(|(k, v)| (k.as_str(), v.as_str()) == label)
        })
        .map(|(_, _, v)| *v)
        .sum()
}

fn config(endpoint: &str) -> SqsSinkConfig {
    let mut c: SqsSinkConfig = serde_json::from_value(json!({
        "queue_url": format!("{endpoint}/000000000000/orders.fifo"),
        "region": "us-east-1",
        "endpoint_url": endpoint,
        "message_group_id": "g",
        "message_deduplication_id_field": "n",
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

fn reply(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "application/x-amz-json-1.0")
        .set_body_json(body)
}

async fn accept_everything(server: &MockServer) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", TARGET))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let ok: Vec<Value> = body["Entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| json!({"Id": e["Id"], "MessageId": "m", "MD5OfMessageBody": "x"}))
                .collect();
            reply(json!({"Successful": ok, "Failed": []}))
        })
        .mount(server)
        .await;
}

#[test]
fn batched_fifo_order_inversion_is_counted() {
    let all = counters(async {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("x-amz-target", TARGET))
            .respond_with(reply(json!({
                "Successful": [{"Id": "1", "MessageId": "m", "MD5OfMessageBody": "x"}],
                "Failed": [{"Id": "0", "SenderFault": false, "Code": "InternalError", "Message": "x"}]
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        accept_everything(&server).await;
        let mut cfg = config(&server.uri());
        cfg.fifo_batch = true;
        let sink = SqsSink::new(cfg).await.unwrap();
        let rows: Vec<Value> = (0..2).map(|n| json!({"n": n})).collect();
        assert!(
            sink.write_batch_partial(&rows)
                .await
                .unwrap()
                .iter()
                .all(Result::is_ok)
        );
    });
    assert_eq!(
        value_of(
            &all,
            "faucet_sink_order_inversions_total",
            ("connector", "sqs")
        ),
        1
    );
}

#[test]
fn the_first_hold_warns_and_counts() {
    let all = counters(async {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("x-amz-target", TARGET))
            .respond_with(reply(json!({
                "Successful": [],
                "Failed": [{"Id": "0", "SenderFault": true, "Code": "InvalidParameterValue", "Message": "bad"}]
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        accept_everything(&server).await;
        let sink = SqsSink::new(config(&server.uri())).await.unwrap();
        let one = [json!({"n": 0})];
        assert!(sink.write_batch_partial(&one).await.unwrap()[0].is_err());
        let two: Vec<Value> = (1..3).map(|n| json!({"n": n})).collect();
        assert!(
            sink.write_batch_partial(&two)
                .await
                .unwrap()
                .iter()
                .all(Result::is_err)
        );
    });
    assert_eq!(
        value_of(&all, "faucet_sink_held_total", ("reason", "sender_fault")),
        2,
        "{all:?}"
    );
}
