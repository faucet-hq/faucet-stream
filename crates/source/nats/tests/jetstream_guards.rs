//! #1168 R212 / R213 / R214 / R216: ack-policy refusal, a side-effect-free
//! `check`, partial pages for competing readers and deferred settlement of a
//! buffered read. Needs Docker (NATS with JetStream).
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use async_nats::jetstream::consumer::pull::Config as PullConfig;
use async_nats::jetstream::consumer::{AckPolicy, Consumer};
use faucet_core::Source;
use faucet_core::check::CheckContext;
use faucet_source_nats::{NatsSource, NatsSourceConfig};
use futures::StreamExt;
use std::time::Duration;
use testcontainers::ImageExt;
use testcontainers_modules::nats::{Nats, NatsServerCmd};

async fn start_jetstream() -> (testcontainers::ContainerAsync<Nats>, String) {
    let cmd = NatsServerCmd::default().with_jetstream();
    let container = faucet_conformance::containers::start(|| Nats::default().with_cmd(&cmd)).await;
    let host = container.get_host().await.expect("nats host");
    let port = container.get_host_port_ipv4(4222).await.expect("nats port");
    let url = format!("nats://{host}:{port}");
    for _ in 0..50 {
        if async_nats::connect(&url).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    (container, url)
}

struct Fixture {
    js: async_nats::jetstream::Context,
    consumer: Consumer<async_nats::jetstream::consumer::pull::Config>,
}

async fn fixture(server: &str, consumer: PullConfig, messages: usize) -> Fixture {
    let client = async_nats::connect(server).await.expect("connect");
    let js = async_nats::jetstream::new(client);
    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "EVENTS".into(),
            subjects: vec!["events.>".into()],
            ..Default::default()
        })
        .await
        .expect("stream");
    let consumer = stream.create_consumer(consumer).await.expect("consumer");
    for i in 0..messages {
        js.publish("events.x", format!(r#"{{"i":{i}}}"#).into())
            .await
            .expect("publish")
            .await
            .expect("ack");
    }
    Fixture { js, consumer }
}

fn durable(name: &str) -> PullConfig {
    PullConfig {
        durable_name: Some(name.into()),
        ack_wait: Duration::from_secs(3),
        ..Default::default()
    }
}

fn config(server: &str, consumer: &str) -> NatsSourceConfig {
    let mut cfg = NatsSourceConfig::new("events.>");
    cfg.connection.servers = vec![server.to_string()];
    cfg.jetstream_stream = Some("EVENTS".into());
    cfg.jetstream_consumer = Some(consumer.into());
    cfg.idle_timeout_secs = Some(2);
    cfg.batch_size = 100;
    cfg
}

async fn drain(source: &NatsSource) -> usize {
    let ctx = std::collections::HashMap::new();
    let mut pages = source.stream_pages(&ctx, 100);
    let mut n = 0;
    while let Some(page) = pages.next().await {
        n += page.expect("page").records.len();
    }
    n
}

/// `none` settles on delivery: the source cannot ack after the write.
#[tokio::test(flavor = "multi_thread")]
async fn an_ack_none_consumer_is_refused_before_any_pull() {
    let (_container, server) = start_jetstream().await;
    let mut cfg = durable("none");
    cfg.ack_policy = AckPolicy::None;
    let fx = fixture(&server, cfg, 2).await;
    let source = NatsSource::new(config(&server, "none")).await.unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = source.stream_pages(&ctx, 10);
    let err = pages
        .next()
        .await
        .expect("a result")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("ack_policy none") && err.contains("explicit"),
        "{err}"
    );
    let mut consumer = fx.consumer;
    let info = consumer.info().await.unwrap();
    assert_eq!(info.delivered.stream_sequence, 0, "nothing was pulled");
}

/// The preflight reads stream and consumer info; it never pulls.
#[tokio::test(flavor = "multi_thread")]
async fn check_does_not_consume_a_jetstream_message() {
    let (_container, server) = start_jetstream().await;
    let mut fx = fixture(&server, durable("faucet"), 1).await;
    let source = NatsSource::new(config(&server, "faucet")).await.unwrap();
    let report = source.check(&CheckContext::default()).await.unwrap();
    assert_eq!(report.failed_count(), 0, "{report:?}");
    let info = fx.consumer.info().await.unwrap();
    assert_eq!(
        info.delivered.consumer_sequence, 0,
        "check delivered nothing"
    );
    assert_eq!(info.num_pending, 1);
    assert_eq!(
        drain(&source).await,
        1,
        "a real read still gets the message"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn check_fails_an_ack_none_consumer() {
    let (_container, server) = start_jetstream().await;
    let mut cfg = durable("none");
    cfg.ack_policy = AckPolicy::None;
    let _fx = fixture(&server, cfg, 1).await;
    let source = NatsSource::new(config(&server, "none")).await.unwrap();
    let report = source.check(&CheckContext::default()).await.unwrap();
    assert_eq!(report.failed_count(), 1, "{report:?}");
}

/// A core queue-group subscription would steal deliveries: `check` opens none.
#[tokio::test(flavor = "multi_thread")]
async fn check_never_subscribes_in_core_mode() {
    let (_container, server) = start_jetstream().await;
    let client = async_nats::connect(&server).await.unwrap();
    let mut member = client
        .queue_subscribe("work.>".to_string(), "workers".to_string())
        .await
        .unwrap();
    let mut cfg = NatsSourceConfig::new("work.>");
    cfg.connection.servers = vec![server.clone()];
    cfg.queue_group = Some("workers".into());
    cfg.idle_timeout_secs = Some(1);
    let source = NatsSource::new(cfg).await.unwrap();
    let report = source.check(&CheckContext::default()).await.unwrap();
    assert_eq!(report.failed_count(), 0, "{report:?}");
    client.publish("work.1", "x".into()).await.unwrap();
    client.flush().await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), member.next())
        .await
        .expect("the real queue-group member receives the message");
    assert!(got.is_some());
}

/// Two readers sharing a consumer whose `max_ack_pending` is below the sum of
/// their page capacities must each yield what they hold instead of stalling.
#[tokio::test(flavor = "multi_thread")]
async fn two_readers_sharing_a_consumer_do_not_stall() {
    let (_container, server) = start_jetstream().await;
    let mut cfg = durable("shared");
    cfg.max_ack_pending = 10;
    let _fx = fixture(&server, cfg, 10).await;
    let reader = |server: String| async move {
        let mut cfg = config(&server, "shared");
        cfg.idle_timeout_secs = None;
        cfg.max_messages = Some(5);
        cfg.batch_size = 100;
        let source = NatsSource::new(cfg).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async move { drain(&source).await })
            .await
            .expect("the reader yields its partial page instead of stalling")
    };
    let (a, b) = tokio::join!(reader(server.clone()), reader(server.clone()));
    assert_eq!(a + b, 10);
}

// ─── buffered reads (R216) ───────────────────────────────────────────────────

/// A buffered read stalls at `max_ack_pending` while the consumer still has
/// messages to deliver: a typed error, never a silently short result.
#[tokio::test(flavor = "multi_thread")]
async fn a_buffered_fetch_stalled_at_max_ack_pending_fails_typed() {
    let (_container, server) = start_jetstream().await;
    let mut cfg = durable("capped");
    cfg.max_ack_pending = 5;
    let _fx = fixture(&server, cfg, 8).await;
    let mut c = config(&server, "capped");
    c.idle_timeout_secs = Some(3);
    let source = NatsSource::new(c).await.unwrap();
    let err = source.fetch_all().await.unwrap_err().to_string();
    assert!(
        err.contains("stalled with 3 message(s) still pending")
            && err.contains("max_ack_pending is 5")
            && err.contains("stream_pages"),
        "{err}"
    );
}

/// A buffered read of exactly `max_ack_pending` messages is provably complete
/// (nothing left to deliver) and succeeds.
#[tokio::test(flavor = "multi_thread")]
async fn a_buffered_fetch_of_exactly_max_ack_pending_messages_completes() {
    let (_container, server) = start_jetstream().await;
    let mut cfg = durable("exact");
    cfg.max_ack_pending = 5;
    let _fx = fixture(&server, cfg, 5).await;
    let mut c = config(&server, "exact");
    c.idle_timeout_secs = Some(3);
    let source = NatsSource::new(c).await.unwrap();
    assert_eq!(source.fetch_all().await.unwrap().len(), 5);
}

/// A later page error returns the error with nothing acked: the messages come
/// back after `ack_wait`.
#[tokio::test(flavor = "multi_thread")]
async fn a_buffered_fetch_error_leaves_every_message_unacked() {
    use faucet_source_nats::NatsOnDecodeError;
    let (_container, server) = start_jetstream().await;
    let fx = fixture(&server, durable("redeliver"), 2).await;
    fx.js
        .publish("events.x", vec![0xff_u8, 0xfe].into())
        .await
        .unwrap()
        .await
        .unwrap();
    let mut failing = config(&server, "redeliver");
    failing.batch_size = 1;
    failing.on_decode_error = NatsOnDecodeError::Fail;
    failing.value_format = faucet_source_nats::NatsValueFormat::String;
    let source = NatsSource::new(failing).await.unwrap();
    assert!(source.fetch_all().await.is_err());

    // Nothing was acked: after ack_wait the two good messages are redelivered.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let mut skipping = config(&server, "redeliver");
    skipping.on_decode_error = NatsOnDecodeError::Skip;
    skipping.value_format = faucet_source_nats::NatsValueFormat::String;
    skipping.idle_timeout_secs = Some(3);
    let again = NatsSource::new(skipping).await.unwrap();
    assert_eq!(drain(&again).await, 2, "the earlier pages were never acked");
}
