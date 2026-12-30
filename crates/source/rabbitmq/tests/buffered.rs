//! #1168 R216: a buffered read (`fetch_all`) defers its ack until the whole
//! read has succeeded, and fails typed when `prefetch` stalls it. Needs Docker.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

mod common;

use common::*;
use faucet_core::Source;
use faucet_source_rabbitmq::{
    OnDecodeError, RabbitMqConnectionConfig, RabbitMqSource, RabbitMqSourceConfig,
    RabbitMqValueFormat,
};

fn cfg(url: &str, queue: &str) -> RabbitMqSourceConfig {
    let mut c = RabbitMqSourceConfig::new(queue);
    c.connection = RabbitMqConnectionConfig::from_url(url);
    c.idle_timeout_secs = Some(2);
    c.batch_size = 5;
    c.value_format = RabbitMqValueFormat::Json;
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_fetch_error_leaves_all_messages_on_the_queue() {
    let broker = start_broker().await;
    declare_queue(&broker.url, "boom").await;
    publish_json(&broker.url, "boom", 4).await;
    publish_raw(&broker.url, "", "boom", &[b"not json".to_vec()]).await;
    let mut c = cfg(&broker.url, "boom");
    c.on_decode_error = OnDecodeError::Fail;
    let source = RabbitMqSource::new(c).await.unwrap();
    assert!(source.fetch_all().await.is_err());
    // The error ends the read with nothing acknowledged: the broker requeues
    // every delivery.
    assert_eq!(wait_ready(&broker.url, "boom", 5).await, 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_buffered_fetch_stalled_at_prefetch_fails_typed() {
    let broker = start_broker().await;
    declare_queue(&broker.url, "capped").await;
    publish_json(&broker.url, "capped", 15).await;
    let mut c = cfg(&broker.url, "capped");
    c.prefetch = Some(10);
    let source = RabbitMqSource::new(c).await.unwrap();
    let err = source.fetch_all().await.unwrap_err().to_string();
    assert!(
        err.contains("stalled at 10 unacknowledged") && err.contains("stream_pages"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_buffered_fetch_of_exactly_prefetch_messages_completes() {
    let broker = start_broker().await;
    declare_queue(&broker.url, "exact").await;
    publish_json(&broker.url, "exact", 10).await;
    let mut c = cfg(&broker.url, "exact");
    c.prefetch = Some(10);
    let source = RabbitMqSource::new(c).await.unwrap();
    assert_eq!(source.fetch_all().await.unwrap().len(), 10);
    assert_eq!(wait_ready(&broker.url, "exact", 0).await, 0);
}
