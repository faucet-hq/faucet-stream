//! `queue_depth` trigger: poll a queue's depth and fire edge-triggered (once per
//! rising crossing of `threshold`, suppressed until it drains). The `Edge` is
//! pure; `DepthProbe` is the IO seam (Redis/Kafka impls + a fake in tests).

use super::context::TriggerEvent;
use super::enqueue::{self, FireOutcome};
use super::spec::QueueSpec;
use super::watcher::Watcher;
use crate::serve::state::ServerState;
use async_trait::async_trait;
use std::time::Duration;

/// The IO seam: returns the current depth of the queue.
#[async_trait]
pub trait DepthProbe: Send + Sync {
    async fn depth(&self) -> Result<u64, String>;
    fn queue_label(&self) -> String;
}

/// Polls a queue and fires once per rising crossing of `threshold`, re-arming
/// only after the depth drops below it. The edge (armed flag + ordinal) lives
/// in the run history, so the idempotency key `trig:<name>:edge:<ordinal>` is
/// never reused after a restart and every cluster instance agrees on which
/// instance fired a crossing.
pub struct QueueDepthWatcher {
    name: String,
    probe: Box<dyn DepthProbe>,
    threshold: u64,
    poll: Duration,
    compiled: std::sync::Arc<super::compiled::CompiledTrigger>,
    /// `poll_timeout_secs`; `None` = the default for the poll interval.
    poll_timeout: Option<Duration>,
}

impl QueueDepthWatcher {
    pub fn new(
        compiled: std::sync::Arc<super::compiled::CompiledTrigger>,
        probe: Box<dyn DepthProbe>,
        threshold: u64,
        poll: Duration,
    ) -> Self {
        Self {
            name: compiled.name().to_string(),
            probe,
            threshold,
            poll,
            compiled,
            poll_timeout: None,
        }
    }

    /// Bound each poll by `poll_timeout_secs` instead of the default.
    #[must_use]
    pub fn with_poll_timeout(mut self, limit: Option<Duration>) -> Self {
        self.poll_timeout = limit;
        self
    }
}

#[async_trait]
impl Watcher for QueueDepthWatcher {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &'static str {
        "queue_depth"
    }
    fn poll_interval(&self) -> Duration {
        self.poll
    }

    fn poll_timeout(&self) -> Option<Duration> {
        Some(
            self.poll_timeout
                .unwrap_or_else(|| super::watcher::default_poll_timeout(self.poll)),
        )
    }

    async fn poll(&mut self, state: &ServerState) -> Result<bool, super::watcher::PollError> {
        let depth = self.probe.depth().await?;
        let history = state.history();
        if depth < self.threshold {
            // Re-arm on every drained poll: the edge is shared, and another
            // replica may have risen it since this one last re-armed, so a
            // locally remembered "armed" would leave it disarmed when only
            // this replica sees the drain (#1168 R426). The statement is a
            // conditional update, a no-op on an armed edge.
            history
                .trigger_edge_rearm(&self.name)
                .await
                .map_err(|e| e.to_string())?;
            return Ok(false);
        }
        let (edge, refire) = match history
            .trigger_edge_rise(&self.name)
            .await
            .map_err(|e| e.to_string())?
        {
            Some(edge) => (edge, false),
            // Disarmed: a crossing already rose. Its fire may never have
            // committed (a crash between the rise and the fire), so re-fire it
            // under the same ordinal until a submission confirmed it. The
            // confirmation is stored with the edge, so it survives a restart
            // and the expiry of the run key: a settled crossing is never
            // fired again (#1168, CORE-R19).
            None => match history
                .trigger_edge_pending(&self.name)
                .await
                .map_err(|e| e.to_string())?
            {
                Some(pending) => (pending, true),
                None => return Ok(false),
            },
        };
        let event = TriggerEvent::QueueDepth {
            queue: self.probe.queue_label(),
            depth,
            edge,
        };
        let fired_at = chrono::Utc::now().to_rfc3339();
        let outcome = enqueue::fire(state, &self.compiled, event, &fired_at).await;
        if outcome.committed() || outcome.edge_already_fired() {
            self.confirm(state, edge).await?;
            // A re-fire mostly replays a run another poll already started.
            return Ok(outcome.committed() && !refire);
        }
        // Retract only when the fire definitely did not commit. A fire whose
        // outcome is unknown (the history failed after the submission, or
        // answered "unavailable" / in doubt about the idempotency key) leaves
        // the crossing pending: the next poll re-fires it under the same key,
        // which replays a run that did start. A refusal before any run key was
        // claimed is definite: retract it so the watcher backs off like any
        // other uncommitted fire.
        if keeps_edge(&outcome) {
            return uncommitted_result(outcome);
        }
        if let Err(e) = history.trigger_edge_retract(&self.name, edge).await {
            tracing::warn!(
                trigger = %self.name,
                edge,
                error = %e,
                "could not retract an uncommitted edge; it is re-fired on the next poll"
            );
        }
        uncommitted_result(outcome)
    }
}

impl QueueDepthWatcher {
    /// Store that crossing `edge` was submitted. Retried for up to the poll's
    /// limit; when it cannot be stored the poll fails (the watcher turns
    /// unhealthy and the next poll re-fires the crossing, a replay under the
    /// same key, and tries again) rather than reporting a settled crossing
    /// that a restart would fire twice.
    async fn confirm(
        &self,
        state: &ServerState,
        edge: u64,
    ) -> Result<(), super::watcher::PollError> {
        let history = state.history();
        let deadline = std::time::Instant::now()
            + self
                .poll_timeout
                .unwrap_or_else(|| super::watcher::default_poll_timeout(self.poll))
                .mul_f64(0.5);
        let mut pause = Duration::from_millis(100);
        loop {
            match history.trigger_edge_confirm(&self.name, edge).await {
                Ok(()) => return Ok(()),
                Err(e) if std::time::Instant::now() + pause < deadline => {
                    tracing::debug!(trigger = %self.name, edge, error = %e, "confirming a queue crossing failed; retrying");
                    #[allow(clippy::disallowed_methods)]
                    // a bounded retry pause between history writes
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_secs(5));
                }
                Err(e) => {
                    crate::serve::triggers::metrics::edge_confirm_failed(&self.name);
                    return Err(format!(
                        "could not record that crossing {edge} was submitted: {e}"
                    )
                    .into());
                }
            }
        }
    }
}

/// What a poll whose fire did not commit reports to the supervisor: a dropped
/// fire (backpressure) is retried quietly, a failed or erroring one is an
/// error, so the watcher backs off and turns unhealthy instead of refiring a
/// run that cannot start on every poll while reporting healthy.
/// Whether an uncommitted fire leaves its crossing pending (to be re-fired
/// under the same key) instead of retracting it.
fn keeps_edge(outcome: &FireOutcome) -> bool {
    match outcome {
        FireOutcome::Error(m) => !m.starts_with("submission refused"),
        FireOutcome::Dropped(reason) => *reason == "unavailable",
        _ => false,
    }
}

fn uncommitted_result(outcome: FireOutcome) -> Result<bool, super::watcher::PollError> {
    use super::watcher::PollError;
    match outcome {
        FireOutcome::Failed(e) | FireOutcome::Refused(e) => Err(PollError::fired(format!(
            "queue_depth run cannot start: {e}"
        ))),
        FireOutcome::Error(e) => Err(PollError::fired(format!("queue_depth fire failed: {e}"))),
        _ => Ok(false),
    }
}

/// How long one depth probe may take inside a poll bounded by `poll_timeout`:
/// most of it, so a slow backend fails the probe with its own error before
/// the poll's limit cuts it off.
pub fn probe_budget(poll_timeout: Duration) -> Duration {
    poll_timeout.mul_f64(0.9)
}

/// Build the depth probe for a queue spec (feature-gated backends). `budget`
/// bounds one probe end to end ([`probe_budget`] of the watcher's poll limit).
#[cfg_attr(not(feature = "triggers-kafka"), allow(unused_variables))]
pub fn build_probe(queue: &QueueSpec, budget: Duration) -> Result<Box<dyn DepthProbe>, String> {
    match queue {
        #[cfg(feature = "triggers-redis")]
        QueueSpec::Redis { url, key, kind } => Ok(Box::new(redis_probe::RedisProbe::new(
            url.clone(),
            key.clone(),
            *kind,
        ))),
        #[cfg(not(feature = "triggers-redis"))]
        QueueSpec::Redis { .. } => {
            Err("queue_depth redis requires the `triggers-redis` feature".into())
        }
        #[cfg(feature = "triggers-kafka")]
        QueueSpec::Kafka {
            brokers,
            topic,
            group,
        } => Ok(Box::new(kafka_probe::KafkaProbe::new(
            brokers.clone(),
            topic.clone(),
            group.clone(),
            budget,
        ))),
        #[cfg(not(feature = "triggers-kafka"))]
        QueueSpec::Kafka { .. } => {
            Err("queue_depth kafka requires the `triggers-kafka` feature".into())
        }
    }
}

#[cfg(feature = "triggers-redis")]
mod redis_probe {
    use super::DepthProbe;
    use crate::serve::triggers::spec::RedisQueueKind;
    use async_trait::async_trait;
    use redis::AsyncCommands;

    pub struct RedisProbe {
        url: String,
        key: String,
        kind: RedisQueueKind,
        /// The connection the last poll used: a multiplexed connection is
        /// cheap to share, so polls reuse it and reconnect only after an
        /// error (#1190, SERVE-AUTO-L14).
        conn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
    }
    impl RedisProbe {
        pub fn new(url: String, key: String, kind: RedisQueueKind) -> Self {
            Self {
                url,
                key,
                kind,
                conn: tokio::sync::Mutex::new(None),
            }
        }

        async fn connect(&self) -> Result<redis::aio::MultiplexedConnection, String> {
            let client = redis::Client::open(self.url.as_str())
                .map_err(|e| format!("invalid Redis URL: {e}"))?;
            client
                .get_multiplexed_async_connection()
                .await
                .map_err(|e| format!("Redis connect: {e}"))
        }

        async fn length(
            &self,
            conn: &mut redis::aio::MultiplexedConnection,
        ) -> Result<i64, String> {
            match self.kind {
                RedisQueueKind::List => {
                    conn.llen(&self.key).await.map_err(|e| format!("LLEN: {e}"))
                }
                RedisQueueKind::Stream => {
                    conn.xlen(&self.key).await.map_err(|e| format!("XLEN: {e}"))
                }
            }
        }
    }
    #[async_trait]
    impl DepthProbe for RedisProbe {
        async fn depth(&self) -> Result<u64, String> {
            let mut cached = self.conn.lock().await;
            // A cached connection that fails is dropped and one fresh
            // connection is tried before the poll reports an error.
            if let Some(mut conn) = cached.clone() {
                if let Ok(n) = self.length(&mut conn).await {
                    return Ok(n.max(0) as u64);
                }
                *cached = None;
            }
            let mut conn = self.connect().await?;
            let n = self.length(&mut conn).await?;
            *cached = Some(conn);
            Ok(n.max(0) as u64)
        }
        fn queue_label(&self) -> String {
            self.key.clone()
        }
    }
}

#[cfg(feature = "triggers-kafka")]
mod kafka_probe {
    use super::DepthProbe;
    use async_trait::async_trait;
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::{ClientConfig, Offset, TopicPartitionList};
    use std::time::Duration;

    /// One partition's lag. A group with no commit on it starts at the low
    /// watermark (what is still retained), not at offset 0.
    pub(super) fn partition_lag(low: i64, high: i64, committed: Offset) -> i64 {
        let from = match committed {
            Offset::Offset(n) => n.max(low),
            Offset::End => high,
            _ => low,
        };
        (high - from).max(0)
    }

    /// The broker calls share one budget: each gets what is left (at most
    /// the per-call limit), and none left is an error naming the budget.
    #[cfg(test)]
    #[test]
    fn broker_calls_share_one_budget() {
        let budget = Duration::from_secs(54);
        let far = std::time::Instant::now() + budget;
        assert_eq!(remaining(far, budget, "metadata").unwrap(), CALL_LIMIT);
        let near = std::time::Instant::now() + Duration::from_secs(2);
        assert!(remaining(near, budget, "metadata").unwrap() <= Duration::from_secs(2));
        let past = std::time::Instant::now() - Duration::from_secs(1);
        let err = remaining(past, budget, "partition watermarks").unwrap_err();
        assert!(
            err.contains("54s budget before partition watermarks"),
            "{err}"
        );
    }

    /// A probe whose blocking task is still running refuses to start a
    /// second one beside it, without touching a broker.
    #[cfg(test)]
    #[tokio::test]
    async fn a_probe_still_running_is_not_started_twice() {
        let probe = KafkaProbe::new(
            "127.0.0.1:1".into(),
            "t".into(),
            "g".into(),
            Duration::from_secs(5),
        );
        probe.busy.store(true, std::sync::atomic::Ordering::Release);
        let err = probe.depth().await.unwrap_err();
        assert!(err.contains("still running"), "{err}");
        assert!(probe.busy.load(std::sync::atomic::Ordering::Acquire));
        drop(Busy(probe.busy.clone()));
        assert!(!probe.busy.load(std::sync::atomic::Ordering::Acquire));
    }

    /// PR #1194 review (AUTO-L14): a partition list is reused while it is
    /// younger than its TTL and read again after.
    #[cfg(test)]
    #[test]
    fn a_partition_list_is_trusted_for_its_ttl() {
        let now = std::time::Instant::now();
        let cache = Some((now, vec![0, 1, 2]));
        assert_eq!(
            fresh_partitions(&cache, now + Duration::from_secs(59), PARTITIONS_TTL),
            Some(vec![0, 1, 2])
        );
        assert_eq!(
            fresh_partitions(&cache, now + Duration::from_secs(60), PARTITIONS_TTL),
            None
        );
        assert_eq!(fresh_partitions(&None, now, PARTITIONS_TTL), None);
    }

    #[cfg(test)]
    #[test]
    fn lag_starts_at_the_low_watermark_without_a_commit() {
        assert_eq!(partition_lag(9_000_000, 9_000_010, Offset::Invalid), 10);
        assert_eq!(partition_lag(9_000_000, 9_000_010, Offset::Beginning), 10);
        assert_eq!(partition_lag(0, 50, Offset::Offset(20)), 30);
        assert_eq!(partition_lag(40, 50, Offset::Offset(20)), 10);
        assert_eq!(partition_lag(0, 50, Offset::End), 0);
        assert_eq!(partition_lag(0, 50, Offset::Offset(60)), 0);
    }

    /// Longest single broker request.
    const CALL_LIMIT: Duration = Duration::from_secs(10);

    /// What is left of `budget` before `deadline`, at most [`CALL_LIMIT`];
    /// an error naming the budget once none is left.
    pub(super) fn remaining(
        deadline: std::time::Instant,
        budget: Duration,
        step: &str,
    ) -> Result<Duration, String> {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            return Err(format!(
                "kafka lag probe ran out of its {}s budget before {step}",
                budget.as_secs_f64()
            ));
        }
        Ok(left.min(CALL_LIMIT))
    }

    pub struct KafkaProbe {
        brokers: String,
        topic: String,
        group: String,
        /// One probe end to end: metadata, committed offsets and every
        /// partition's watermarks share it (#1168 R427).
        budget: Duration,
        /// A probe task still running: its blocking work cannot be stopped
        /// when a poll times out, so the next probe waits for it rather than
        /// starting a second one beside it.
        busy: std::sync::Arc<std::sync::atomic::AtomicBool>,
        /// The consumer the probe reads offsets with, created on first use and
        /// kept: it never subscribes, so it joins no group and triggers no
        /// rebalance; it only asks for committed offsets and watermarks
        /// (#1190, SERVE-AUTO-L14). Dropped after any error.
        consumer: std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<BaseConsumer>>>>,
        /// The topic's partitions and when they were read.
        partitions: std::sync::Arc<std::sync::Mutex<PartitionCache>>,
    }

    /// A topic's partitions and when they were read.
    type PartitionCache = Option<(std::time::Instant, Vec<i32>)>;

    /// How long a partition list is trusted before metadata is read again.
    pub(super) const PARTITIONS_TTL: Duration = Duration::from_secs(60);

    /// The cached partitions while they are younger than `ttl`.
    pub(super) fn fresh_partitions(
        cache: &PartitionCache,
        now: std::time::Instant,
        ttl: Duration,
    ) -> Option<Vec<i32>> {
        cache
            .as_ref()
            .filter(|(at, _)| now.saturating_duration_since(*at) < ttl)
            .map(|(_, parts)| parts.clone())
    }

    impl KafkaProbe {
        pub fn new(brokers: String, topic: String, group: String, budget: Duration) -> Self {
            Self {
                brokers,
                topic,
                group,
                budget,
                busy: Default::default(),
                consumer: Default::default(),
                partitions: Default::default(),
            }
        }
    }

    /// Clears the probe's busy flag when its blocking task ends, a panic too.
    struct Busy(std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl Drop for Busy {
        fn drop(&mut self) {
            self.0.store(false, std::sync::atomic::Ordering::Release);
        }
    }
    #[async_trait]
    impl DepthProbe for KafkaProbe {
        async fn depth(&self) -> Result<u64, String> {
            // rdkafka is sync; run on a blocking thread.
            if self.busy.swap(true, std::sync::atomic::Ordering::AcqRel) {
                return Err(
                    "the previous kafka lag probe is still running; not starting another".into(),
                );
            }
            let busy = Busy(self.busy.clone());
            let brokers = self.brokers.clone();
            let topic = self.topic.clone();
            let group = self.group.clone();
            let budget = self.budget;
            let consumer_slot = self.consumer.clone();
            let partitions_slot = self.partitions.clone();
            tokio::task::spawn_blocking(move || -> Result<u64, String> {
                let _busy = busy;
                let deadline = std::time::Instant::now() + budget;
                let consumer = {
                    let mut slot = consumer_slot.lock().unwrap_or_else(|e| e.into_inner());
                    match slot.as_ref() {
                        Some(c) => c.clone(),
                        None => {
                            let c: BaseConsumer = ClientConfig::new()
                                .set("bootstrap.servers", &brokers)
                                .set("group.id", &group)
                                .set("enable.auto.commit", "false")
                                .create()
                                .map_err(|e| format!("kafka consumer: {e}"))?;
                            let c = std::sync::Arc::new(c);
                            *slot = Some(c.clone());
                            c
                        }
                    }
                };
                let result = (|| -> Result<u64, String> {
                    let cached = partitions_slot
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    let parts = match fresh_partitions(&cached, std::time::Instant::now(), PARTITIONS_TTL) {
                        Some(parts) => parts,
                        None => {
                            let meta = consumer
                                .fetch_metadata(
                                    Some(&topic),
                                    remaining(deadline, budget, "metadata")?,
                                )
                                .map_err(|e| format!("kafka metadata: {e}"))?;
                            let parts: Vec<i32> = meta
                                .topics()
                                .iter()
                                .find(|t| t.name() == topic)
                                .map(|t| t.partitions().iter().map(|p| p.id()).collect())
                                .unwrap_or_default();
                            if parts.is_empty() {
                                return Err(format!(
                                    "kafka topic '{topic}' has no partitions in metadata (check the topic name / broker permissions)"
                                ));
                            }
                            *partitions_slot.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some((std::time::Instant::now(), parts.clone()));
                            parts
                        }
                    };
                    // Sum (high watermark - committed) across partitions = consumer lag.
                    let mut tpl = TopicPartitionList::new();
                    for p in &parts {
                        tpl.add_partition(&topic, *p);
                    }
                    let committed = consumer
                        .committed_offsets(tpl, remaining(deadline, budget, "committed offsets")?)
                        .map_err(|e| format!("kafka committed: {e}"))?;
                    // Watermarks in chunks of `WATERMARK_FANOUT` at once, each
                    // chunk under what is left of the one shared deadline: the
                    // probe is as slow as its slowest partition per chunk, and
                    // never starts a thread per partition.
                    let marks: Vec<Result<(i64, i64), String>> = super::watermark_chunks(
                        &parts,
                        super::WATERMARK_FANOUT,
                        || remaining(deadline, budget, "partition watermarks"),
                        |p, timeout| {
                            consumer
                                .fetch_watermarks(&topic, p, timeout)
                                .map_err(|e| format!("kafka watermarks: {e}"))
                        },
                    )?;
                    let mut lag: i64 = 0;
                    for (p, mark) in parts.iter().zip(marks) {
                        let (low, high) = mark?;
                        let committed_off = committed
                            .find_partition(&topic, *p)
                            .map(|e| e.offset())
                            .unwrap_or(Offset::Invalid);
                        lag += partition_lag(low, high, committed_off);
                    }
                    Ok(lag.max(0) as u64)
                })();
                if result.is_err() {
                    // Rebuild the client and re-read metadata on the next poll.
                    *consumer_slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
                    *partitions_slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
                }
                result
            })
            .await
            .map_err(|e| format!("kafka probe join: {e}"))?
        }
        fn queue_label(&self) -> String {
            self.topic.clone()
        }
    }
}

/// Partitions whose watermarks are fetched at once (one thread each).
#[cfg(feature = "triggers-kafka")]
const WATERMARK_FANOUT: usize = 16;

/// Run `fetch` for every partition, `chunk` at a time on scoped threads;
/// `timeout` is asked before each chunk, so every chunk runs under what is left
/// of one shared deadline (an error from it stops the probe). Results keep the
/// order of `parts`.
#[cfg(feature = "triggers-kafka")]
fn watermark_chunks<T: Send>(
    parts: &[i32],
    chunk: usize,
    mut timeout: impl FnMut() -> Result<Duration, String>,
    fetch: impl Fn(i32, Duration) -> Result<T, String> + Sync,
) -> Result<Vec<Result<T, String>>, String> {
    let mut out = Vec::with_capacity(parts.len());
    for group in parts.chunks(chunk.max(1)) {
        let timeout = timeout()?;
        let fetch = &fetch;
        std::thread::scope(|scope| {
            let handles: Vec<_> = group
                .iter()
                .map(|p| scope.spawn(move || fetch(*p, timeout)))
                .collect();
            out.extend(handles.into_iter().map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err("kafka watermarks: task panicked".into()))
            }));
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "triggers-redis")]
    #[tokio::test(flavor = "multi_thread")]
    async fn redis_probe_reads_list_and_stream_depth() {
        use crate::serve::triggers::spec::RedisQueueKind;
        use redis::AsyncCommands;
        let container =
            faucet_conformance::containers::start(testcontainers_modules::redis::Redis::default)
                .await;
        let port = container.get_host_port_ipv4(6379).await.unwrap();
        let url = format!("redis://127.0.0.1:{port}");
        let mut conn = redis::Client::open(url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let _: () = conn.rpush("jobs", &["a", "b", "c"]).await.unwrap();
        for i in 0..2 {
            let _: String = conn.xadd("events", "*", &[("n", i)]).await.unwrap();
        }
        let list = build_probe(
            &QueueSpec::Redis {
                url: url.clone(),
                key: "jobs".into(),
                kind: RedisQueueKind::List,
            },
            Duration::from_secs(30),
        )
        .unwrap();
        assert_eq!(list.depth().await.unwrap(), 3);
        // The second poll reuses the connection the first one opened.
        let _: () = conn.rpush("jobs", &["d"]).await.unwrap();
        assert_eq!(list.depth().await.unwrap(), 4);
        assert_eq!(list.queue_label(), "jobs");
        let stream = build_probe(
            &QueueSpec::Redis {
                url,
                key: "events".into(),
                kind: RedisQueueKind::Stream,
            },
            Duration::from_secs(30),
        )
        .unwrap();
        assert_eq!(stream.depth().await.unwrap(), 2);
    }

    /// The kafka probe reads lag against a live broker: with nothing committed
    /// the lag is the partition's whole log, a later commit lowers it, and the
    /// second poll reuses the cached consumer and partition list. A dead broker
    /// is an error that resets both caches.
    #[cfg(feature = "triggers-kafka")]
    #[tokio::test(flavor = "multi_thread")]
    async fn kafka_probe_reads_consumer_lag() {
        use rdkafka::ClientConfig;
        use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
        use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
        use rdkafka::{Offset, TopicPartitionList};
        use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};

        let container = faucet_conformance::containers::start(Kafka::default).await;
        let port = container.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
        let brokers = format!("127.0.0.1:{port}");
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("message.timeout.ms", "10000")
            .create()
            .unwrap();
        for i in 0..5 {
            producer
                .send(
                    FutureRecord::<str, str>::to("lagtopic").payload(&format!("m{i}")),
                    Duration::from_secs(10),
                )
                .await
                .unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();

        let spec = QueueSpec::Kafka {
            brokers: brokers.clone(),
            topic: "lagtopic".into(),
            group: "lag-group".into(),
        };
        let probe = build_probe(&spec, Duration::from_secs(40)).unwrap();
        // The group coordinator takes a moment to elect on a fresh broker; a
        // failed poll resets the probe and the next one tries again.
        let mut first = probe.depth().await;
        for _ in 0..30 {
            if first.is_ok() {
                break;
            }
            #[allow(clippy::disallowed_methods)] // test pacing while a broker elects a coordinator
            tokio::time::sleep(Duration::from_secs(1)).await;
            first = probe.depth().await;
        }
        assert_eq!(first.unwrap(), 5, "nothing committed yet");
        assert_eq!(
            probe.depth().await.unwrap(),
            5,
            "cached consumer and partitions"
        );

        // Commit two of the five for the group: the lag falls to three.
        let committer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", "lag-group")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("lagtopic", 0, Offset::Offset(2))
            .unwrap();
        tokio::task::spawn_blocking(move || {
            for _ in 0..30 {
                if committer.commit(&tpl, CommitMode::Sync).is_ok() {
                    return;
                }
                #[allow(clippy::disallowed_methods)]
                // test pacing while the group coordinator elects
                std::thread::sleep(Duration::from_secs(1));
            }
            panic!("the offset commit never succeeded");
        })
        .await
        .unwrap();
        assert_eq!(probe.depth().await.unwrap(), 3);

        // A broker that is not there fails within the budget.
        let dead = build_probe(
            &QueueSpec::Kafka {
                brokers: "127.0.0.1:1".into(),
                topic: "t".into(),
                group: "g".into(),
            },
            Duration::from_secs(3),
        )
        .unwrap();
        let err = dead.depth().await.unwrap_err();
        assert!(err.contains("kafka"), "{err}");
        // The failure leaves the probe usable: it tries again, not wedged.
        assert!(dead.depth().await.is_err());
    }

    #[tokio::test]
    async fn the_edge_fires_once_per_crossing_and_retracts_a_failed_fire() {
        use crate::serve::history::RunHistory;
        let h = crate::serve::history::memory::MemoryHistory::new(Duration::from_secs(60));
        assert_eq!(h.trigger_edge_rise("q").await.unwrap(), Some(1));
        assert_eq!(h.trigger_edge_rise("q").await.unwrap(), None);
        h.trigger_edge_rearm("q").await.unwrap();
        assert_eq!(h.trigger_edge_rise("q").await.unwrap(), Some(2));
        h.trigger_edge_retract("q", 1).await.unwrap();
        assert_eq!(
            h.trigger_edge_rise("q").await.unwrap(),
            None,
            "stale retract"
        );
        h.trigger_edge_retract("q", 2).await.unwrap();
        assert_eq!(h.trigger_edge_rise("q").await.unwrap(), Some(2), "retried");
        h.trigger_edge_rearm("other").await.unwrap();
    }

    struct Fixed(std::sync::Arc<std::sync::atomic::AtomicU64>);

    #[async_trait]
    impl DepthProbe for Fixed {
        async fn depth(&self) -> Result<u64, String> {
            Ok(self.0.load(std::sync::atomic::Ordering::Acquire))
        }
        fn queue_label(&self) -> String {
            "jobs".into()
        }
    }

    fn trigger() -> std::sync::Arc<super::super::compiled::CompiledTrigger> {
        use crate::serve::triggers::spec::{RunTemplate, TriggerKind, TriggerSpec};
        std::sync::Arc::new(super::super::compiled::CompiledTrigger {
            spec: TriggerSpec {
                name: "q".into(),
                enabled: true,
                config: None,
                template: None,
                tenants: None,
                run: RunTemplate {
                    name: None,
                    labels: Default::default(),
                    timeout_secs: None,
                    selection: None,
                    depends_on: None,
                    pool: None,
                },
                kind: TriggerKind::Webhook {
                    methods: vec!["POST".into()],
                    dedupe_header: None,
                    debounce_secs: 0,
                    content_types: super::super::spec::default_webhook_content_types(),
                },
            },
            webhook_path: None,
        })
    }

    /// A replica that sees the queue drain re-arms the shared edge even after
    /// it re-armed it before and a peer has since risen it, so the next
    /// crossing gets a new ordinal (R426).
    #[tokio::test]
    async fn a_drain_this_replica_sees_re_arms_an_edge_a_peer_rose() {
        let state = crate::serve::test_support::test_state();
        let depth = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut replica = QueueDepthWatcher::new(
            trigger(),
            Box::new(Fixed(depth.clone())),
            10,
            Duration::from_secs(30),
        );
        let history = state.history();
        assert!(!replica.poll(&state).await.unwrap());
        // A peer saw the crossing and rose the edge.
        let first = history.trigger_edge_rise("q").await.unwrap();
        assert!(first.is_some());
        // Only this replica sees the queue drain.
        assert!(!replica.poll(&state).await.unwrap());
        let next = history.trigger_edge_rise("q").await.unwrap();
        assert!(
            next.is_some_and(|n| Some(n) > first),
            "the next crossing has a new ordinal: {first:?} then {next:?}"
        );
    }

    /// A crossing whose confirmation the history keeps refusing is retried
    /// within the poll's limit, then fails the poll with the crossing named
    /// (the next poll re-fires it under the same key).
    #[tokio::test]
    async fn a_crossing_that_cannot_be_confirmed_fails_the_poll() {
        let history = std::sync::Arc::new(crate::serve::test_support::Flaky {
            inner: std::sync::Arc::new(crate::serve::history::memory::MemoryHistory::new(
                Duration::from_secs(60),
            )),
            down: Default::default(),
            writes_down: Default::default(),
        });
        let state = crate::serve::state::ServerState::new(
            &crate::serve::test_support::test_config(),
            None,
            tokio_util::sync::CancellationToken::new(),
            history,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let watcher = QueueDepthWatcher::new(
            trigger(),
            Box::new(Fixed(Default::default())),
            10,
            Duration::from_secs(30),
        )
        .with_poll_timeout(Some(Duration::from_secs(1)));
        let err = watcher.confirm(&state, 7).await.unwrap_err();
        assert!(
            err.message
                .contains("could not record that crossing 7 was submitted"),
            "{}",
            err.message
        );
    }

    #[test]
    fn a_probe_gets_most_of_the_poll_limit() {
        assert_eq!(
            probe_budget(Duration::from_secs(60)),
            Duration::from_secs(54)
        );
        assert!(probe_budget(Duration::from_secs(1)) < Duration::from_secs(1));
    }

    /// PR #1194 review (A-11): a submit the server could not take right now
    /// keeps the crossing (same key on the next poll); a definite refusal, a
    /// full queue and a tenant limit retract it.
    #[test]
    fn an_unavailable_submit_keeps_the_crossing_pending() {
        assert!(keeps_edge(&FireOutcome::Dropped("unavailable")));
        assert!(keeps_edge(&FireOutcome::Error("history failed".into())));
        assert!(!keeps_edge(&FireOutcome::Error(
            "submission refused, retrying: x".into()
        )));
        assert!(!keeps_edge(&FireOutcome::Dropped("queue_full")));
        assert!(!keeps_edge(&FireOutcome::Dropped("draining")));
        assert!(!keeps_edge(&FireOutcome::Coalesced));
    }

    #[test]
    fn a_failed_fire_is_a_poll_error_and_a_dropped_one_is_not() {
        assert!(
            uncommitted_result(FireOutcome::Failed("no such source".into()))
                .unwrap_err()
                .message
                .contains("no such source")
        );
        assert!(
            uncommitted_result(FireOutcome::Error("db".into()))
                .unwrap_err()
                .counted,
            "the fire path already counted it"
        );
        assert!(uncommitted_result(FireOutcome::Error("db".into())).is_err());
        assert_eq!(
            uncommitted_result(FireOutcome::Dropped("queue_full")),
            Ok(false)
        );
    }

    #[cfg(feature = "triggers-kafka")]
    #[test]
    fn watermarks_are_fetched_in_bounded_chunks_under_one_deadline() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let live = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let parts: Vec<i32> = (0..50).collect();
        let mut asked = 0;
        let out = watermark_chunks(
            &parts,
            16,
            || {
                asked += 1;
                Ok(Duration::from_secs(1))
            },
            |p, _| {
                let n = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(n, Ordering::SeqCst);
                #[allow(clippy::disallowed_methods)] // a blocking probe double, on its own thread
                std::thread::sleep(Duration::from_millis(5));
                live.fetch_sub(1, Ordering::SeqCst);
                Ok(p)
            },
        )
        .unwrap();
        assert_eq!(out.len(), 50);
        assert_eq!(*out[49].as_ref().unwrap(), 49, "order is kept");
        assert!(
            peak.load(Ordering::SeqCst) <= 16,
            "never a thread per partition"
        );
        assert_eq!(asked, 4, "the deadline is asked before each chunk");
        let err = watermark_chunks(&parts, 16, || Err("deadline".into()), |p, _| Ok(p));
        assert_eq!(err.err().as_deref(), Some("deadline"));
    }
}
