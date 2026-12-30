//! Exactly-once delivery integration tests for `KafkaSink` (#216).
//!
//! Covers the transactional write path and the commit-token round-trip:
//! `write_batch_idempotent` commits records + a token atomically; on a
//! simulated crash (sink dropped before any state persist) a rebuilt sink
//! reports the committed token via `last_committed_token`, so the pipeline
//! skips the replayed page — zero duplicates.
//!
//! Requires Docker. A single-broker container must enable transactions, so we
//! force the transaction-state-log replication/ISR + offsets replication to 1.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_common_kafka::{CompressionType, KafkaAuth, KafkaValueFormat, OnKeyError};
use faucet_core::idempotency::format_token;
use faucet_core::{DEFAULT_BATCH_SIZE, Sink};
use faucet_sink_kafka::config::KafkaExactlyOnceSpec;
use faucet_sink_kafka::{Acks, KafkaSink, KafkaSinkConfig, KafkaSinkTopic};
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use serde_json::json;
use std::collections::BTreeMap;
use std::time::Duration;
use testcontainers::ImageExt;
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};

async fn start_kafka() -> (testcontainers::ContainerAsync<Kafka>, String) {
    // Single-broker transactions need these replication/ISR settings at 1.
    let container = faucet_conformance::containers::start(|| {
        Kafka::default()
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
    })
    .await;
    let port = container
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("kafka port");
    (container, format!("127.0.0.1:{port}"))
}

fn eo_config(brokers: &str, topic: &str) -> KafkaSinkConfig {
    KafkaSinkConfig {
        brokers: brokers.into(),
        topic: KafkaSinkTopic::Fixed { name: topic.into() },
        auth: KafkaAuth::None,
        value_format: KafkaValueFormat::Json,
        key_format: None,
        value_schema: None,
        key_schema: None,
        key_path: None,
        partition_path: None,
        headers_path: None,
        on_key_error: OnKeyError::Fail,
        compression: CompressionType::None,
        acks: Acks::All,
        idempotent: true,
        linger: Duration::from_millis(5),
        batch_size: DEFAULT_BATCH_SIZE,
        message_timeout: Duration::from_secs(15),
        max_in_flight: 50,
        queue_full_backoff: Duration::from_millis(100),
        queue_full_max_retries: 3,
        transactional_id_prefix: None,
        exactly_once: None,
        commit_token_topic: "__faucet_commit_token".into(),
        commit_token_topic_partitions: 1,
        commit_token_topic_replication: 1,
        extra_client_config: BTreeMap::new(),
    }
}

/// Count messages on `topic` by draining from the beginning until idle.
async fn count_messages(brokers: &str, topic: &str) -> usize {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "verifier")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .create()
        .expect("verifier consumer");
    consumer.subscribe(&[topic]).expect("subscribe");
    let mut count = 0usize;
    loop {
        // The first record waits out the group join; later gaps mean done.
        let wait = if count == 0 { 30 } else { 5 };
        match tokio::time::timeout(Duration::from_secs(wait), consumer.recv()).await {
            Ok(Ok(_msg)) => count += 1,
            Ok(Err(e)) => panic!("verifier recv error: {e}"),
            Err(_) => break, // idle timeout — done
        }
    }
    count
}

#[tokio::test]
async fn exactly_once_round_trip_and_no_duplicates_on_resume() {
    let (_container, brokers) = start_kafka().await;
    let topic = "eo_dest";
    let scope = "pipe::row0";

    // ---- Run 1: write page seq=1, then "crash" (drop sink, no state persist).
    {
        let sink = KafkaSink::new(eo_config(&brokers, topic)).await.unwrap();
        assert!(sink.supports_idempotent_writes());
        // Fresh topic → no committed token yet.
        assert_eq!(sink.last_committed_token(scope).await.unwrap(), None);

        let page1 = vec![json!({"id": 1}), json!({"id": 2})];
        let n = sink
            .write_batch_idempotent(&page1, scope, &format_token(1))
            .await
            .unwrap();
        assert_eq!(n, 2);
        sink.flush().await.unwrap();
        // sink dropped here — simulating a crash BEFORE the pipeline persists state.
    }

    // ---- Run 2: rebuilt sink reports page 1 committed, so the pipeline would skip it.
    let sink2 = KafkaSink::new(eo_config(&brokers, topic)).await.unwrap();
    let committed = sink2.last_committed_token(scope).await.unwrap();
    assert_eq!(
        committed,
        Some(format_token(1)),
        "page 1 must read back as committed"
    );

    // Pipeline logic skips seq<=committed, then writes the genuinely-new page 2.
    let page2 = vec![json!({"id": 3})];
    sink2
        .write_batch_idempotent(&page2, scope, &format_token(2))
        .await
        .unwrap();
    sink2.flush().await.unwrap();

    // Destination must hold exactly 3 records (2 + 1), no duplicate of page 1.
    let total = count_messages(&brokers, topic).await;
    assert_eq!(total, 3, "expected zero duplicates on resume");

    // And the latest committed token is now seq=2.
    assert_eq!(
        sink2.last_committed_token(scope).await.unwrap(),
        Some(format_token(2))
    );
}

/// Two environments that share a pipeline/row scope on one cluster but use
/// distinct `transactional_id_prefix`es never read each other's commit token
/// (MSG-16). A migrating prefixed sink still reads a pre-prefix (bare-scope)
/// token as its legacy token.
#[tokio::test]
async fn a_transactional_id_prefix_isolates_commit_tokens() {
    let (_container, brokers) = start_kafka().await;
    let scope = "shared::row0";
    let with_prefix = |prefix: Option<&str>, migrate: bool| {
        let mut cfg = eo_config(&brokers, "eo_isolated");
        cfg.exactly_once = Some(KafkaExactlyOnceSpec {
            transactional_id_prefix: prefix.map(str::to_string),
            migrate_unprefixed_token: migrate,
            ..KafkaExactlyOnceSpec::default()
        });
        cfg
    };

    // A pre-prefix, pre-qualification release left its token under the bare
    // scope; this release keys by destination, so the record is seeded directly.
    let legacy = KafkaSink::new(with_prefix(None, false)).await.unwrap();
    legacy.last_committed_token(scope).await.unwrap(); // creates the side-topic
    let seed: rdkafka::producer::FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    seed.send(
        rdkafka::producer::FutureRecord::<str, str>::to("__faucet_commit_token")
            .key(scope)
            .payload(&format_token(3)),
        Duration::from_secs(10),
    )
    .await
    .map_err(|(e, _)| e)
    .unwrap();

    let staging = KafkaSink::new(with_prefix(Some("staging"), false))
        .await
        .unwrap();
    assert_eq!(
        staging.last_committed_token(scope).await.unwrap(),
        None,
        "a prefixed sink never adopts an unprefixed environment's token by default"
    );
    staging
        .write_batch_idempotent(&[json!({"id": 2})], scope, &format_token(7))
        .await
        .unwrap();
    staging.flush().await.unwrap();

    let prod = KafkaSink::new(with_prefix(Some("prod"), true))
        .await
        .unwrap();
    // The qualified key (R321) has no record yet; the bare-scope token is the
    // legacy token a migrating sink reads, never staging's.
    assert_eq!(prod.last_committed_token(scope).await.unwrap(), None);
    assert_eq!(
        prod.legacy_committed_token(scope).await.unwrap(),
        Some(format_token(3)),
        "a migrating sink reads the bare-scope token, never staging's"
    );
    prod.write_batch_idempotent(&[json!({"id": 3})], scope, &format_token(1))
        .await
        .unwrap();
    prod.flush().await.unwrap();
    assert_eq!(
        prod.last_committed_token(scope).await.unwrap(),
        Some(format_token(1)),
        "prod's own token wins over the legacy one"
    );
    assert_eq!(
        staging.last_committed_token(scope).await.unwrap(),
        Some(format_token(7))
    );
}

/// A page far larger than the sink's `batch_size` commits: the transactional
/// producer's queue is no longer capped at `batch_size`, and a full queue
/// waits for room instead of failing after `3 × 100 ms` (#789 MSG-56).
#[tokio::test]
async fn a_page_larger_than_batch_size_commits_in_one_transaction() {
    let (_container, brokers) = start_kafka().await;
    let mut cfg = eo_config(&brokers, "eo_big");
    cfg.batch_size = 10;
    let sink = KafkaSink::new(cfg).await.unwrap();
    let page: Vec<_> = (0..3000).map(|i| json!({"id": i})).collect();
    let n = sink
        .write_batch_idempotent(&page, "big::row", &format_token(1))
        .await
        .expect("a 3000-record page commits");
    assert_eq!(n, 3000);
    assert_eq!(count_messages(&brokers, "eo_big").await, 3000);
}

/// Another scope's open transaction on the shared side-topic holds the Last
/// Stable Offset below this scope's newer token. The reader waits for it to
/// end instead of returning the older token (#789 MSG-73), and a pre-created
/// side-topic is used without a create call (#789 MSG-57).
#[tokio::test]
async fn the_token_reader_waits_out_another_scopes_open_transaction() {
    use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
    let (_container, brokers) = start_kafka().await;
    let sink = KafkaSink::new(eo_config(&brokers, "eo_lso")).await.unwrap();
    sink.write_batch_idempotent(&[json!({"id": 1})], "a::row", &format_token(1))
        .await
        .unwrap();

    let other: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("transactional.id", "someone-else")
        .set("transaction.timeout.ms", "60000")
        .create()
        .unwrap();
    other.init_transactions(Duration::from_secs(15)).unwrap();
    other.begin_transaction().unwrap();
    other
        .send(
            FutureRecord::<str, str>::to("__faucet_commit_token")
                .key("b::row")
                .payload(&format_token(1)),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    sink.write_batch_idempotent(&[json!({"id": 2})], "a::row", &format_token(2))
        .await
        .unwrap();

    let aborter = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(3));
        other.abort_transaction(Duration::from_secs(15)).unwrap();
    });
    let reader = KafkaSink::new(eo_config(&brokers, "eo_lso")).await.unwrap();
    let started = std::time::Instant::now();
    let token = reader.last_committed_token("a::row").await.unwrap();
    aborter.join().unwrap();
    assert_eq!(
        token.as_deref(),
        Some(format_token(2).as_str()),
        "the newer token behind the open transaction must be read"
    );
    assert!(
        started.elapsed() >= Duration::from_secs(2),
        "the read waited for the open transaction"
    );
}

/// R321: the side-topic record key is qualified by destination; a legacy record
/// under the bare scope is adopted, refused or ignored per `plan_adoption`.
#[tokio::test]
async fn legacy_watermark_is_adopted_refused_or_ignored() {
    use rdkafka::producer::{FutureProducer, FutureRecord};
    let (_container, brokers) = start_kafka().await;
    let sink = KafkaSink::new(eo_config(&brokers, "eo_legacy"))
        .await
        .unwrap();
    // Creates the commit-token side-topic.
    sink.last_committed_token("warm").await.unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    faucet_conformance::assert_legacy_watermark_adoption(&sink, |scope, token| {
        let producer = producer.clone();
        async move {
            producer
                .send(
                    FutureRecord::<str, str>::to("__faucet_commit_token")
                        .key(scope.as_str())
                        .payload(token.as_str()),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(e, _)| e)
                .expect("seed legacy token");
        }
    })
    .await;
}

// ─── #1168 R125: injective token keys and transactional ids ──────────────────

fn prefixed(brokers: &str, topic: &str, prefix: &str) -> KafkaSinkConfig {
    let mut cfg = eo_config(brokers, topic);
    cfg.exactly_once = Some(KafkaExactlyOnceSpec {
        transactional_id_prefix: Some(prefix.to_string()),
        ..KafkaExactlyOnceSpec::default()
    });
    cfg
}

/// Seed a record on the commit-token side-topic (the topic must exist).
async fn seed(brokers: &str, key: &str, token: &str) {
    let producer: rdkafka::producer::FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    producer
        .send(
            rdkafka::producer::FutureRecord::<str, str>::to("__faucet_commit_token")
                .key(key)
                .payload(token),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)
        .expect("seed a token");
}

/// `("a", "b.c")` and `("a.b", "c")` used to share the token key `a.b.c` and the
/// transactional id: one environment's watermark overwrote the other's.
#[tokio::test]
async fn colliding_prefix_scope_pairs_do_not_share_a_watermark() {
    let (_container, brokers) = start_kafka().await;
    let first = KafkaSink::new(prefixed(&brokers, "eo_collide", "a"))
        .await
        .unwrap();
    let second = KafkaSink::new(prefixed(&brokers, "eo_collide", "a.b"))
        .await
        .unwrap();
    first
        .write_batch_idempotent(&[json!({"id": 1})], "b.c", &format_token(1))
        .await
        .unwrap();
    assert_eq!(second.last_committed_token("c").await.unwrap(), None);
    second
        .write_batch_idempotent(&[json!({"id": 2})], "c", &format_token(5))
        .await
        .unwrap();
    assert_eq!(
        first.last_committed_token("b.c").await.unwrap(),
        Some(format_token(1))
    );
    assert_eq!(
        second.last_committed_token("c").await.unwrap(),
        Some(format_token(5))
    );
}

fn qualified(sink: &KafkaSink, scope: &str) -> String {
    faucet_core::idempotency::token_store_scope(scope, Some(&sink.dataset_uri()))
}

/// The spelling just before the injective key (`{prefix}.{scope}\u{1f}{dest}`)
/// is read, adopted when exactly one page ahead of the state store, and refused
/// when further ahead.
#[tokio::test]
async fn an_earlier_dotted_token_is_adopted_under_the_new_key() {
    use faucet_core::idempotency::adopt_legacy_watermark;
    let (_container, brokers) = start_kafka().await;
    let scope = "pipe::row";
    let sink = KafkaSink::new(prefixed(&brokers, "eo_adopt", "acme"))
        .await
        .unwrap();
    sink.last_committed_token("warm").await.unwrap(); // creates the side-topic
    seed(
        &brokers,
        &format!("acme.{}", qualified(&sink, scope)),
        &format_token(3),
    )
    .await;
    assert_eq!(
        sink.legacy_committed_token(scope).await.unwrap(),
        Some(format_token(3))
    );
    // state + 1: the crash window of the earlier release: adopted.
    adopt_legacy_watermark(&sink, scope, 2, true).await.unwrap();
    assert_eq!(
        sink.last_committed_token(scope).await.unwrap(),
        Some(format_token(3)),
        "adopted under the new key"
    );

    // state + 5 (a second scope): refused.
    let far = "pipe::far";
    seed(
        &brokers,
        &format!("acme.{}", qualified(&sink, far)),
        &format_token(8),
    )
    .await;
    let err = adopt_legacy_watermark(&sink, far, 2, true)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("more than one page ahead"), "{err}");
}

/// The unqualified dotted spelling (before destinations qualified the key) is
/// adopted at state + 1 when its bookmark names no source.
#[tokio::test]
async fn the_crash_window_token_at_state_plus_one_is_adopted() {
    use faucet_core::idempotency::{adopt_legacy_watermark, format_token_with_bookmark};
    let (_container, brokers) = start_kafka().await;
    let scope = "pipe::cdc";
    let sink = KafkaSink::new(prefixed(&brokers, "eo_window", "acme"))
        .await
        .unwrap();
    sink.last_committed_token("warm").await.unwrap();
    let token = format_token_with_bookmark(3, Some(&json!({"lsn": "0/16B3748"})));
    seed(&brokers, &format!("acme.{scope}"), &token).await;
    adopt_legacy_watermark(&sink, scope, 2, true).await.unwrap();
    assert_eq!(sink.last_committed_token(scope).await.unwrap(), Some(token));
}

/// The unqualified dotted key can be shared by another destination; a token
/// whose bookmark names its source cannot be told apart from a foreign one and
/// is never adopted.
#[tokio::test]
async fn a_foreign_legacy_token_with_a_mismatched_identity_is_not_adopted() {
    use faucet_core::idempotency::format_token_with_bookmark;
    let (_container, brokers) = start_kafka().await;
    let scope = "pipe::shared";
    let sink = KafkaSink::new(prefixed(&brokers, "eo_foreign", "acme"))
        .await
        .unwrap();
    sink.last_committed_token("warm").await.unwrap();
    let token = format_token_with_bookmark(
        3,
        Some(&json!({"partition_offsets": [{"t": "other-topic", "p": 0, "offset": 9}]})),
    );
    seed(&brokers, &format!("acme.{scope}"), &token).await;
    assert_eq!(sink.legacy_committed_token(scope).await.unwrap(), None);
}

#[tokio::test]
async fn legacy_token_adoption_ignore_resumes_from_state() {
    use faucet_sink_kafka::LegacyTokenAdoption;
    let (_container, brokers) = start_kafka().await;
    let scope = "pipe::ignore";
    let mut cfg = prefixed(&brokers, "eo_ignore", "acme");
    cfg.exactly_once.as_mut().unwrap().legacy_token_adoption = LegacyTokenAdoption::Ignore;
    let sink = KafkaSink::new(cfg).await.unwrap();
    sink.last_committed_token("warm").await.unwrap();
    seed(
        &brokers,
        &format!("acme.{}", qualified(&sink, scope)),
        &format_token(9),
    )
    .await;
    assert_eq!(sink.legacy_committed_token(scope).await.unwrap(), None);
}

/// A producer an old release still runs under the previous id holds the
/// side-topic's stable offset with an open transaction. The new sink fences it
/// before reading, so the read does not wait out `stable_wait`.
#[tokio::test]
async fn the_legacy_producer_is_fenced_before_the_token_read_and_the_read_does_not_wait() {
    use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
    let (_container, brokers) = start_kafka().await;
    let scope = "pipe::row0";
    let sink = KafkaSink::new(eo_config(&brokers, "eo_fence"))
        .await
        .unwrap();
    sink.last_committed_token("warm").await.unwrap();

    // The id an old release derived: `faucet.pipe__row0`.
    let old: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("transactional.id", "faucet.pipe__row0")
        .set("transaction.timeout.ms", "60000")
        .create()
        .unwrap();
    old.init_transactions(Duration::from_secs(15)).unwrap();
    old.begin_transaction().unwrap();
    old.send(
        FutureRecord::<str, str>::to("__faucet_commit_token")
            .key("someone")
            .payload(&format_token(1)),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let started = std::time::Instant::now();
    let token = KafkaSink::new(eo_config(&brokers, "eo_fence"))
        .await
        .unwrap()
        .last_committed_token(scope)
        .await
        .unwrap();
    assert_eq!(token, None);
    assert!(
        started.elapsed() < Duration::from_secs(40),
        "the read waited for the old producer's transaction ({:?})",
        started.elapsed()
    );
    assert!(
        old.commit_transaction(Duration::from_secs(10)).is_err(),
        "the old producer was fenced"
    );
}

/// The legacy id is fenced once per process, not for every sink of the row.
#[tokio::test]
async fn the_fence_runs_once_per_process() {
    use rdkafka::producer::{FutureProducer, Producer};
    let (_container, brokers) = start_kafka().await;
    let scope = "pipe::once";
    let first = KafkaSink::new(eo_config(&brokers, "eo_once"))
        .await
        .unwrap();
    first.last_committed_token(scope).await.unwrap();

    // An old-release producer starts after the first fence...
    let old: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("transactional.id", "faucet.pipe__once")
        .set("transaction.timeout.ms", "60000")
        .create()
        .unwrap();
    old.init_transactions(Duration::from_secs(15)).unwrap();

    // ...and a second sink of the same row in this process does not fence it again.
    let second = KafkaSink::new(eo_config(&brokers, "eo_once"))
        .await
        .unwrap();
    second.last_committed_token(scope).await.unwrap();
    old.begin_transaction().unwrap();
    old.commit_transaction(Duration::from_secs(10))
        .expect("the second sink did not fence the legacy id again");
}

#[tokio::test]
async fn the_fence_can_be_disabled() {
    use rdkafka::producer::{FutureProducer, Producer};
    let (_container, brokers) = start_kafka().await;
    let mut cfg = eo_config(&brokers, "eo_nofence");
    cfg.exactly_once = Some(KafkaExactlyOnceSpec {
        fence_legacy_transactional_id: false,
        ..KafkaExactlyOnceSpec::default()
    });
    let old: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("transactional.id", "faucet.pipe__off")
        .set("transaction.timeout.ms", "60000")
        .create()
        .unwrap();
    old.init_transactions(Duration::from_secs(15)).unwrap();
    let sink = KafkaSink::new(cfg).await.unwrap();
    sink.last_committed_token("pipe::off").await.unwrap();
    old.begin_transaction().unwrap();
    old.commit_transaction(Duration::from_secs(10))
        .expect("nothing fenced the legacy id");
}
