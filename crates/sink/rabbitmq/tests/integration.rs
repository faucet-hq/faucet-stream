//! Integration tests against a real `rabbitmq:3-management` broker (Docker).
//! Published messages are read back through the RabbitMQ source.

mod common;

use common::*;
use faucet_core::Sink;
use faucet_core::check::{CheckContext, ProbeStatus};
use faucet_sink_rabbitmq::{
    RabbitMqConnectionConfig, RabbitMqExchangeKind, RabbitMqSink, RabbitMqSinkConfig,
};
use serde_json::json;

fn sink_cfg(url: &str, queue: &str) -> RabbitMqSinkConfig {
    let mut c = RabbitMqSinkConfig::to_queue(queue);
    c.connection = RabbitMqConnectionConfig::from_url(url);
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn publishes_without_confirms() {
    let broker = start_broker().await;
    declare_queue(&broker.url, "nc").await;
    let mut cfg = sink_cfg(&broker.url, "nc");
    cfg.confirm = false;
    let sink = RabbitMqSink::new(cfg).await.unwrap();
    sink.write_batch(&[json!({"a": 1})]).await.unwrap();
    assert_eq!(wait_ready(&broker.url, "nc", 1).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_exchange_fails_and_the_next_write_reconnects() {
    let broker = start_broker().await;
    let mut cfg = sink_cfg(&broker.url, "k");
    cfg.exchange = "ghost".into();
    let sink = RabbitMqSink::new(cfg).await.unwrap();
    let first = sink.write_batch(&[json!({"a": 1})]).await.unwrap_err();
    assert!(
        first.to_string().contains("ghost") || first.to_string().contains("NOT_FOUND"),
        "{first}"
    );
    let second = sink.write_batch(&[json!({"a": 1})]).await.unwrap_err();
    assert!(second.to_string().contains("rabbitmq"), "{second}");
}

/// A channel error in a later group keeps the earlier groups' confirmed
/// outcomes and fails only the rows it left undecided.
#[tokio::test(flavor = "multi_thread")]
async fn a_channel_error_in_a_later_group_keeps_earlier_outcomes() {
    let broker = start_broker_with(Some("-rabbit max_message_size 4096")).await;
    declare_queue(&broker.url, "big").await;
    let mut cfg = sink_cfg(&broker.url, "big");
    cfg.batch_size = 1;
    let sink = RabbitMqSink::new(cfg).await.unwrap();
    let rows = [
        json!({"a": 1}),
        json!({"blob": "x".repeat(8192)}),
        json!({"a": 3}),
    ];
    let outcomes = sink.write_batch_partial(&rows).await.unwrap();
    assert!(outcomes[0].is_ok(), "{outcomes:?}");
    assert!(outcomes[1].is_err() && outcomes[2].is_err(), "{outcomes:?}");
    assert_eq!(wait_ready(&broker.url, "big", 1).await, 1);
    sink.write_batch(&[json!({"a": 4})]).await.unwrap();
    assert_eq!(wait_ready(&broker.url, "big", 2).await, 2);
}

/// A channel error inside one publish group fails the rows from the
/// failing message on and never reports a row delivered that did not land.
/// Whether the broker's confirm for the first row arrives before the channel
/// closes is a race, so the row before the failing one may go either way.
#[tokio::test(flavor = "multi_thread")]
async fn a_channel_error_inside_a_group_fails_only_unconfirmed_rows() {
    let broker = start_broker_with(Some("-rabbit max_message_size 4096")).await;
    declare_queue(&broker.url, "big").await;
    let mut cfg = sink_cfg(&broker.url, "big");
    cfg.batch_size = 10;
    let sink = RabbitMqSink::new(cfg).await.unwrap();
    let rows = [
        json!({"a": 1}),
        json!({"blob": "x".repeat(8192)}),
        json!({"a": 3}),
    ];
    let outcomes = sink.write_batch_partial(&rows).await.unwrap();
    assert!(outcomes[1].is_err() && outcomes[2].is_err(), "{outcomes:?}");
    let delivered = outcomes.iter().filter(|o| o.is_ok()).count();
    assert!(wait_ready(&broker.url, "big", 1).await as usize >= delivered);
}

#[tokio::test(flavor = "multi_thread")]
async fn exchange_kind_mismatch_is_a_config_error() {
    let broker = start_broker().await;
    let mut cfg = sink_cfg(&broker.url, "k");
    cfg.exchange = "typed".into();
    cfg.exchange_kind = Some(RabbitMqExchangeKind::Fanout);
    // Nothing is bound to the exchange; `mandatory` (default true since #789
    // MSG-75) would turn the publish into a row error this test is not about.
    cfg.mandatory = false;
    RabbitMqSink::new(cfg.clone())
        .await
        .unwrap()
        .write_batch(&[json!({"a": 1})])
        .await
        .unwrap();
    cfg.exchange_kind = Some(RabbitMqExchangeKind::Topic);
    let err = RabbitMqSink::new(cfg)
        .await
        .unwrap()
        .write_batch(&[json!({"a": 1})])
        .await
        .unwrap_err();
    assert!(matches!(err, faucet_core::FaucetError::Config(_)), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn check_probes_connect_and_exchange() {
    let broker = start_broker().await;
    let ctx = CheckContext::default();

    let report = RabbitMqSink::new(sink_cfg(&broker.url, "q"))
        .await
        .unwrap()
        .check(&ctx)
        .await
        .unwrap();
    assert_eq!(report.failed_count(), 0);
    assert!(matches!(report.probes[1].status, ProbeStatus::Skip { .. }));

    let mut cfg = sink_cfg(&broker.url, "q");
    cfg.exchange = "amq.topic".into();
    let report = RabbitMqSink::new(cfg.clone())
        .await
        .unwrap()
        .check(&ctx)
        .await
        .unwrap();
    assert!(matches!(report.probes[1].status, ProbeStatus::Pass));

    cfg.exchange = "nope".into();
    let report = RabbitMqSink::new(cfg.clone())
        .await
        .unwrap()
        .check(&ctx)
        .await
        .unwrap();
    assert_eq!(report.failed_count(), 1);

    cfg.exchange_kind = Some(RabbitMqExchangeKind::Direct);
    let report = RabbitMqSink::new(cfg)
        .await
        .unwrap()
        .check(&ctx)
        .await
        .unwrap();
    assert_eq!(report.failed_count(), 0);
    assert!(matches!(report.probes[1].status, ProbeStatus::Skip { .. }));
}

/// With the default settings a message no queue receives is a row error, not
/// a confirmed-and-dropped publish (#789 MSG-75).
#[tokio::test(flavor = "multi_thread")]
async fn unroutable_messages_fail_by_default() {
    let broker = start_broker().await;
    let sink = RabbitMqSink::new(sink_cfg(&broker.url, "no-such-queue"))
        .await
        .unwrap();
    let outcomes = sink.write_batch_partial(&[json!({"a": 1})]).await.unwrap();
    assert!(
        outcomes[0]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("unroutable"),
        "{outcomes:?}"
    );
}

/// #1168 R129: an unroutable (mandatory-returned) message fails alone; the
/// messages published around it stay confirmed.
#[tokio::test(flavor = "multi_thread")]
async fn unroutable_mandatory_row_fails_alone_others_stay_confirmed() {
    let broker = start_broker().await;
    declare_queue(&broker.url, "mixed").await;
    let mut cfg = sink_cfg(&broker.url, "mixed");
    cfg.routing_key = None;
    cfg.routing_key_field = Some("rk".into());
    let sink = RabbitMqSink::new(cfg).await.unwrap();
    let outcomes = sink
        .write_batch_partial(&[
            json!({"rk": "mixed", "n": 1}),
            json!({"rk": "no-such-queue", "n": 2}),
            json!({"rk": "mixed", "n": 3}),
        ])
        .await
        .unwrap();
    assert!(outcomes[0].is_ok(), "{outcomes:?}");
    assert!(
        outcomes[1]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("unroutable"),
        "{outcomes:?}"
    );
    assert!(outcomes[2].is_ok(), "{outcomes:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn publishes_are_counted_on_the_installed_recorder() {
    let broker = start_broker().await;
    declare_queue(&broker.url, "rt").await;
    let sink = RabbitMqSink::new(sink_cfg(&broker.url, "rt"))
        .await
        .unwrap();
    faucet_conformance::calls::assert_sink_records_roundtrips(&sink, &[json!({"a": 1})]).await;
    assert_eq!(wait_ready(&broker.url, "rt", 1).await, 1);
}
