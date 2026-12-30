//! #1168 R133 without a broker: every row of the page is skipped before any
//! record is enqueued, so the per-row and whole-page paths can be checked offline.

use faucet_core::Sink;
use faucet_sink_kafka::{KafkaSink, KafkaSinkConfig};
use serde_json::json;

fn config() -> KafkaSinkConfig {
    serde_json::from_value(json!({
        "brokers": "127.0.0.1:1",
        "topic": {"type": "fixed", "name": "t"},
        "key_path": "$.k",
        "key_format": {"type": "json"},
        "on_key_error": "skip"
    }))
    .unwrap()
}

#[tokio::test]
async fn skipped_rows_are_failures_on_the_per_row_path() {
    let sink = KafkaSink::new(config()).await.unwrap();
    let out = sink
        .write_batch_partial(&[json!({"v": 1}), json!({"v": 2})])
        .await
        .unwrap();
    assert!(out.iter().all(Result::is_err), "{out:?}");
    let msg = out[1].as_ref().unwrap_err().to_string();
    assert!(
        msg.contains("record skipped") && msg.contains("on_key_error=skip"),
        "{msg}"
    );
}

#[tokio::test]
async fn skipped_rows_stay_reported_skipped_without_a_dlq() {
    let sink = KafkaSink::new(config()).await.unwrap();
    let report = sink
        .write_batch_reported(&[json!({"v": 1}), json!({"v": 2})])
        .await
        .unwrap();
    assert_eq!((report.accepted, report.skipped), (0, 2), "{report:?}");
}
