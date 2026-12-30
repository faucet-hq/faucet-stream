//! #1168 R132: JetStream acknowledgements are decided per row, as they arrive.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_core::Sink;
use faucet_sink_nats::{NatsSink, NatsSinkConfig};
use serde_json::json;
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
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    (container, url)
}

/// A subject the stream covers is acknowledged; one it does not cover has no
/// JetStream responder, so only that row fails.
#[tokio::test(flavor = "multi_thread")]
async fn jetstream_acks_are_per_row() {
    let (_container, url) = start_jetstream().await;
    let client = async_nats::connect(&url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "ACKS".into(),
        subjects: vec!["acks.>".into()],
        ..Default::default()
    })
    .await
    .unwrap();

    let mut cfg = NatsSinkConfig::new("acks.default");
    cfg.connection.servers = vec![url];
    cfg.jetstream = true;
    cfg.subject_field = Some("subject".into());
    cfg.publish_timeout_secs = 10;
    let sink = NatsSink::new(cfg).await.unwrap();

    let out = sink
        .write_batch_partial(&[
            json!({"subject": "acks.one", "n": 1}),
            json!({"subject": "nowhere.at.all", "n": 2}),
            json!({"subject": "acks.three", "n": 3}),
        ])
        .await
        .unwrap();
    assert!(out[0].is_ok(), "{out:?}");
    assert!(out[1].is_err(), "{out:?}");
    assert!(out[2].is_ok(), "{out:?}");
}
