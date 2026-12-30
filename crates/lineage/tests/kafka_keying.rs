//! Kafka lineage transport against a real broker (#1168 R309): every event of
//! a run is produced keyed by the run id, so one run's START, RUNNING and
//! terminal events share a partition and are read in order.
//!
//! Needs Docker; runs in the `Kafka integration tests (Docker)` CI job.
#![cfg(feature = "transport-kafka")]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_lineage::*;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use std::collections::BTreeMap;
use std::time::Duration;
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};

const TOPIC: &str = "lineage-events";
const RUNS: usize = 20;
const PARTITIONS: i32 = 3;

fn lifecycle(run_id: &str) -> RunLifecycle {
    RunLifecycle {
        job_namespace: "ns".into(),
        job_name: "j".into(),
        run_id: run_id.into(),
        parent: None,
        inputs: vec![DatasetRef {
            namespace: "ns".into(),
            name: "postgres://h/db".into(),
        }],
        output: DatasetRef {
            namespace: "ns".into(),
            name: "bigquery://p.d.t".into(),
        },
        started_at: chrono::Utc::now(),
        finished_at: None,
        records: 0,
        error: None,
        input_schemas: Vec::new(),
        output_schema: None,
        column_lineage: None,
        source_code: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_runs_events_share_a_partition_and_arrive_in_order() {
    let container = faucet_conformance::containers::start(Kafka::default).await;
    let port = container
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("kafka port");
    let brokers = format!("127.0.0.1:{port}");

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("admin client");
    admin
        .create_topics(
            &[NewTopic::new(TOPIC, PARTITIONS, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create topic");

    let mut cfg: LineageConfig = serde_json::from_value(serde_json::json!({
        "namespace": "ns",
        "transport": { "type": "kafka", "config": { "brokers": brokers, "topic": TOPIC } },
        "emit_on": { "start": true, "running": true, "complete": true }
    }))
    .unwrap();
    cfg.heartbeat_interval = Duration::from_secs(30);
    let em = LineageEmitter::new(cfg).unwrap();
    for i in 0..RUNS {
        let ctx = lifecycle(&format!("run-{i}"));
        em.emit(EventType::Start, &ctx).await;
        em.emit(EventType::Running, &ctx).await;
        em.emit(EventType::Complete, &ctx).await;
    }

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", "lineage-keying-test")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .expect("consumer");
    consumer.subscribe(&[TOPIC]).expect("subscribe");

    // run id -> [(partition, offset, event type)]
    let mut seen: BTreeMap<String, Vec<(i32, i64, String)>> = BTreeMap::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(90);
    let mut total = 0;
    while total < RUNS * 3 && std::time::Instant::now() < deadline {
        let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), consumer.recv()).await
        else {
            continue;
        };
        let body: serde_json::Value =
            serde_json::from_slice(msg.payload().expect("payload")).expect("json");
        let run = body["run"]["runId"].as_str().unwrap().to_string();
        assert_eq!(
            msg.key().map(|k| String::from_utf8_lossy(k).into_owned()),
            Some(run.clone()),
            "the message key is the run id"
        );
        seen.entry(run).or_default().push((
            msg.partition(),
            msg.offset(),
            body["eventType"].as_str().unwrap().to_string(),
        ));
        total += 1;
    }
    assert_eq!(total, RUNS * 3, "every event was consumed");
    let mut partitions_used = std::collections::BTreeSet::new();
    for (run, mut events) in seen {
        assert_eq!(events.len(), 3, "{run}: {events:?}");
        assert!(
            events.iter().all(|e| e.0 == events[0].0),
            "{run}: one partition: {events:?}"
        );
        partitions_used.insert(events[0].0);
        events.sort_by_key(|e| e.1);
        let order: Vec<&str> = events.iter().map(|e| e.2.as_str()).collect();
        assert_eq!(order, ["START", "RUNNING", "COMPLETE"], "{run}");
    }
    assert!(partitions_used.len() > 1, "runs spread over partitions");
}
