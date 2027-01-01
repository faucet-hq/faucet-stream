//! `KafkaSource` — the Kafka consumer implementation.

use crate::config::KafkaSourceConfig;
use crate::context::BookmarkContext;
use crate::decode;
use crate::shard::{MemberShard, commit_list, parse_member_shard, plan_member_shards};
use crate::state::{Bookmark, PartitionOffset, state_key};
use async_trait::async_trait;
use base64::Engine;
use faucet_common_kafka::OnDecodeError;
use faucet_core::shard::ShardSpec;
use faucet_core::{FaucetError, Source, Stream, StreamPage};
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Headers;
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

#[cfg(feature = "schema-registry")]
use faucet_common_kafka::KafkaValueFormat;
#[cfg(feature = "schema-registry")]
use faucet_common_kafka::schema_registry::client::SchemaRegistryClient;

pub struct KafkaSource {
    config: KafkaSourceConfig,
    consumer: Arc<StreamConsumer<BookmarkContext>>,
    context: BookmarkContext,
    state_key_value: String,
    /// Cache of watermark-derived floor offsets for assigned partitions that
    /// have produced no message (so `position()` reports no concrete offset).
    /// Resolved once per partition and reused so the streaming bookmark build
    /// doesn't issue a broker `fetch_watermarks` every page (#146 H9).
    assigned_floor: std::sync::Mutex<HashMap<(String, i32), i64>>,
    /// The group-member shard applied by a cluster coordinator (Mode B, #261),
    /// or `None` for a plain single-consumer run. `Mutex` so
    /// `apply_shard(&self, …)` can record it before streaming.
    member_shard: std::sync::Mutex<Option<MemberShard>>,
    /// The offsets last handed to the pipeline on a page bookmark — where
    /// [`Source::lag`] measures from (#733).
    emitted: std::sync::Mutex<Option<Bookmark>>,
    /// Whether the consumer has subscribed. Subscription is deferred to the
    /// first read, because subscribing joins the consumer group: a probe-only
    /// instance (`faucet doctor`, `status`, `lag`) must never trigger a
    /// rebalance of the group's running members (#789 MSG-73).
    subscribed: std::sync::Mutex<bool>,
    /// Set while a stream is open and cleared when it ends normally: a source
    /// reused after a stream that was dropped or failed holds an in-memory
    /// position past data nobody checkpointed, so it rejoins the group
    /// (R394).
    unclean: std::sync::atomic::AtomicBool,
    #[cfg(feature = "schema-registry")]
    sr_client: Option<SchemaRegistryClient>,
    /// The registry the key format names (it may differ from the value's),
    /// falling back to the value's (#789 MSG-95).
    #[cfg(feature = "schema-registry")]
    key_sr_client: Option<SchemaRegistryClient>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// round-trip recorder for the broker metadata calls, the terminal offset
    /// commit and the poll loop.
    calls: faucet_core::CallSlot,
}

/// The error a call context ends with: its cancel token firing or its
/// deadline passing. Pending while neither happens.
async fn call_end(ctx: &faucet_core::CallContext) -> FaucetError {
    loop {
        if let Err(e) = ctx.wait(Duration::from_secs(86_400)).await {
            return e;
        }
    }
}

/// Messages left in one partition: from the next offset to read (or, with no
/// position, where `auto_offset_reset` starts) up to the high watermark. A
/// position below the low watermark has been truncated away, so it counts
/// from the low watermark.
fn partition_lag(low: i64, high: i64, position: Option<i64>, earliest: bool) -> u64 {
    let from = match position {
        Some(p) => p.max(low),
        None if earliest => low,
        None => high,
    };
    high.saturating_sub(from).max(0) as u64
}

impl KafkaSource {
    pub async fn new(config: KafkaSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;

        let mut client_config = ClientConfig::new();
        client_config.set("bootstrap.servers", &config.brokers);
        client_config.set("group.id", &config.group_id);
        client_config.set("enable.auto.commit", "false");
        client_config.set("auto.offset.reset", config.auto_offset_reset.as_str());
        client_config.set(
            "session.timeout.ms",
            config.session_timeout.as_millis().to_string(),
        );
        client_config.set_log_level(RDKafkaLogLevel::Warning);

        config.auth.apply(&mut client_config)?;
        for (k, v) in &config.extra_client_config {
            client_config.set(k, v);
        }
        faucet_common_kafka::check_client_config(&client_config)?;

        let context = BookmarkContext::new().with_start_lookup(config.start_offset_lookup_secs);
        context.earliest.store(
            matches!(
                config.auto_offset_reset,
                crate::config::OffsetReset::Earliest
            ),
            Ordering::Release,
        );
        let consumer: StreamConsumer<BookmarkContext> = client_config
            .create_with_context(context.clone())
            .map_err(|e| FaucetError::Source(format!("kafka consumer init: {e}")))?;

        let state_key_value = state_key(&config.group_id, &config.topics);

        #[cfg(feature = "schema-registry")]
        let sr_client = build_sr_client(&config.value_format, config.key_format.as_ref())?;
        #[cfg(feature = "schema-registry")]
        let key_sr_client = match &config.key_format {
            Some(kf) => build_sr_client(kf, Some(&config.value_format))?,
            None => None,
        };

        Ok(Self {
            config,
            consumer: Arc::new(consumer),
            context,
            state_key_value,
            assigned_floor: std::sync::Mutex::new(HashMap::new()),
            member_shard: std::sync::Mutex::new(None),
            emitted: std::sync::Mutex::new(None),
            subscribed: std::sync::Mutex::new(false),
            unclean: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "schema-registry")]
            sr_client,
            #[cfg(feature = "schema-registry")]
            key_sr_client,
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    /// Subscribe to the configured topics on the first read (see
    /// [`Self::subscribed`]).
    fn ensure_subscribed(&self) -> Result<(), FaucetError> {
        let mut done = self
            .subscribed
            .lock()
            .map_err(|e| FaucetError::State(format!("kafka subscribe mutex poisoned: {e}")))?;
        let topics: Vec<&str> = self.config.topics.iter().map(String::as_str).collect();
        let pending = self
            .context
            .pending_bookmark
            .lock()
            .map(|g| g.is_some())
            .unwrap_or(false);
        if must_resubscribe(*done, pending, self.unclean.load(Ordering::Acquire)) {
            // An already-assigned consumer never rebalances, so a new start
            // bookmark (or an interrupted stream) would be ignored and its
            // in-memory position, past data nobody checkpointed, would carry
            // on. Rejoin so the rebalance path seeds it afresh (R394). The
            // cycle's `first_floors` are kept: a rewind within one cycle keeps
            // that cycle's start identity.
            self.consumer.unsubscribe();
            if let Ok(mut d) = self.context.delivered.lock() {
                d.clear();
            }
            if let Ok(mut f) = self.context.assign_floors.lock() {
                f.clear();
            }
            if let Ok(mut f) = self.assigned_floor.lock() {
                f.clear();
            }
            if let Ok(mut e) = self.emitted.lock() {
                *e = None;
            }
            *done = false;
        }
        if !*done {
            self.consumer
                .subscribe(&topics)
                .map_err(|e| FaucetError::Source(format!("kafka subscribe: {e}")))?;
            *done = true;
        }
        Ok(())
    }

    /// Whether the consumer has joined the group (test hook).
    #[cfg(test)]
    fn is_subscribed(&self) -> bool {
        *self.subscribed.lock().unwrap()
    }

    /// Drain the callback-error slot. Called once per poll iteration so
    /// rebalance-callback failures surface before any further messages are
    /// processed (matches the batch-mode invariant).
    fn check_callback_error(&self) -> Result<(), FaucetError> {
        let mut guard =
            self.context.callback_error.lock().map_err(|e| {
                FaucetError::State(format!("kafka callback_error mutex poisoned: {e}"))
            })?;
        if let Some(e) = guard.take() {
            return Err(e);
        }
        Ok(())
    }

    /// Resolve a starting offset for **every assigned partition**, so the
    /// persisted bookmark records partitions that produced no message this run
    /// — otherwise such a partition is absent on resume and resets to
    /// `auto.offset.reset` (default `latest`), silently skipping any records
    /// that arrived in the meantime (the H9 fix).
    ///
    /// For a partition that delivered messages, `position()` reports a concrete
    /// next-offset (cheap, local). For one that produced nothing, `position()`
    /// reports `Offset::Invalid` (librdkafka only tracks *consumed* offsets), so
    /// its floor is where the rebalance callback started it — a bookmark seek,
    /// or the watermark `auto.offset.reset` names, looked up and pinned at
    /// assignment. Only when that lookup failed (its budget ran out) does this
    /// fall back to the watermark now: under `latest` that can be newer than
    /// the real start, so the fallback warns.
    ///
    /// Returns `(positions, floors)`: concrete consumer positions, and the
    /// watermark floors of partitions without one, which rank below the prior
    /// bookmark in [`Bookmark::merged_with_floors`].
    async fn resolve_assigned_offsets(
        &self,
        consumed: &HashMap<(String, i32), i64>,
    ) -> Result<(Vec<PartitionOffset>, Vec<PartitionOffset>), FaucetError> {
        let assigned = match self.consumer.assignment() {
            Ok(tpl) => tpl,
            Err(e) => {
                tracing::warn!(error = %e, "kafka source: assignment() failed; bookmark falls back to consumed/carry-forward offsets");
                return Ok((Vec::new(), Vec::new()));
            }
        };
        let positions: HashMap<(String, i32), rdkafka::Offset> = self
            .consumer
            .position()
            .map(|tpl| {
                tpl.elements()
                    .iter()
                    .map(|e| ((e.topic().to_string(), e.partition()), e.offset()))
                    .collect()
            })
            .unwrap_or_default();

        let mut out: Vec<PartitionOffset> = Vec::new();
        let mut floors: Vec<PartitionOffset> = Vec::new();
        let mut need_watermark: Vec<(String, i32)> = Vec::new();
        {
            let cache = self.assigned_floor.lock().ok();
            let at_assign = self.context.assign_floors.lock().ok();
            for elem in assigned.elements() {
                let key = (elem.topic().to_string(), elem.partition());
                match positions.get(&key) {
                    // A delivered partition: its concrete next-offset.
                    Some(rdkafka::Offset::Offset(n)) => out.push(PartitionOffset {
                        topic: key.0,
                        partition: key.1,
                        offset: *n,
                    }),
                    // No concrete position → where the partition started
                    // fetching (resolved at assignment), else a cached
                    // watermark floor, else schedule a lookup for it.
                    _ => match at_assign
                        .as_ref()
                        .and_then(|f| f.get(&key))
                        .or_else(|| cache.as_ref().and_then(|c| c.get(&key)))
                    {
                        Some(&floor) => floors.push(PartitionOffset {
                            topic: key.0,
                            partition: key.1,
                            offset: floor,
                        }),
                        None => need_watermark.push(key),
                    },
                }
            }
        }

        if !need_watermark.is_empty() {
            let earliest = matches!(
                self.config.auto_offset_reset,
                crate::config::OffsetReset::Earliest
            );
            // Under `latest` (or `none`) a partition whose start was not
            // resolved at assignment has no safe floor: the watermark now is
            // the live tip, newer than where the partition really started, so
            // recording it would skip what arrived in between (R33). Fail
            // instead; the lookups were already retried within
            // `start_offset_lookup_secs`. Partitions the start bookmark or
            // this run's deliveries cover need no floor.
            if let Some(e) = unresolved_floor_error(
                &need_watermark,
                earliest,
                self.start_bookmark().as_ref(),
                consumed,
                self.config.start_offset_lookup_secs.as_secs(),
            ) {
                return Err(e);
            }
            if !earliest {
                return Ok((out, floors));
            }
            let consumer = Arc::clone(&self.consumer);
            let to_fetch = need_watermark.clone();
            // `fetch_watermarks` is a blocking librdkafka broker call — run it
            // off the async runtime.
            // A lookup is retried before giving up on a partition.
            let lookup = tokio::task::spawn_blocking(move || {
                to_fetch
                    .into_iter()
                    .filter_map(|(topic, partition)| {
                        let mut last = None;
                        for _ in 0..WATERMARK_ATTEMPTS {
                            match consumer.fetch_watermarks(
                                &topic,
                                partition,
                                Duration::from_secs(5),
                            ) {
                                Ok((low, high)) => {
                                    return Some((
                                        topic,
                                        partition,
                                        if earliest { low } else { high },
                                    ));
                                }
                                Err(e) => last = Some(e),
                            }
                        }
                        if let Some(e) = last {
                            tracing::warn!(
                                topic = %topic,
                                partition,
                                error = %e,
                                "kafka source: watermark lookup failed"
                            );
                        }
                        None
                    })
                    .collect::<Vec<_>>()
            });
            let resolved = self
                .calls
                .call_once("metadata", async {
                    lookup.await.map_err(|e| {
                        FaucetError::Source(format!(
                            "kafka source: watermark lookup task failed: {e}"
                        ))
                    })
                })
                .await?;
            let missing = unrecorded_partitions(
                &need_watermark,
                &resolved,
                self.start_bookmark().as_ref(),
                consumed,
            );
            if !missing.is_empty() {
                return Err(FaucetError::Source(format!(
                    "kafka source: could not resolve a start offset for assigned partition(s) \
                     {missing:?}; failing the page rather than persisting a bookmark without \
                     them (they would restart at `auto.offset.reset` and skip records)"
                )));
            }

            if let Ok(mut cache) = self.assigned_floor.lock() {
                for (topic, partition, floor) in resolved {
                    cache.insert((topic.clone(), partition), floor);
                    floors.push(PartitionOffset {
                        topic,
                        partition,
                        offset: floor,
                    });
                }
            }
        }
        Ok((out, floors))
    }

    /// The start bookmark applied via [`apply_start_bookmark`], retained for
    /// carry-forward (cloned, not consumed). `None` on a fresh run.
    fn note_emitted(&self, bookmark: Option<&Value>) {
        if let Some(b) = bookmark.and_then(|v| Bookmark::from_value(v.clone()).ok())
            && let Ok(mut g) = self.emitted.lock()
        {
            *g = Some(b);
        }
    }

    fn start_bookmark(&self) -> Option<Bookmark> {
        self.context
            .start_offsets
            .lock()
            .ok()
            .and_then(|g| g.clone())
    }

    /// Build the bookmark to persist from the offsets consumed this page/run,
    /// merging in the assigned-partition offsets and the carry-forward start
    /// bookmark. Returns `None` only when there is nothing at all to record (no
    /// partition assigned, nothing consumed, no prior state).
    async fn build_bookmark(
        &self,
        consumed: &HashMap<(String, i32), i64>,
    ) -> Result<Option<Value>, FaucetError> {
        let (positions, floors) = self.resolve_assigned_offsets(consumed).await?;
        let merged = Bookmark::merged_with_floors(
            self.start_bookmark().as_ref(),
            &floors,
            &positions,
            consumed,
        );
        if merged.partition_offsets.is_empty() {
            Ok(None)
        } else {
            Ok(Some(merged.to_value()?))
        }
    }

    /// Whether a cluster coordinator applied a group-member shard (Mode B,
    /// #261) — i.e. this consumer is one of N cooperating members of the group.
    fn member_mode(&self) -> bool {
        self.context.member_mode.load(Ordering::Acquire)
    }

    /// Group-member mode only: commit `offsets` (the cumulative
    /// `(topic, partition) -> next_offset` map of pages that are already
    /// durable — written to the sink and bookmark-persisted) to the consumer
    /// group, so a partition that migrates to another member on rebalance
    /// resumes from the last durable position instead of `auto.offset.reset`.
    ///
    /// Only currently-assigned partitions are committed — committing a stale
    /// offset for a partition that migrated away mid-page would regress the
    /// new owner's commit. Best-effort by design (warn on error): offsets are
    /// cumulative, so a failed commit is retried at the next durable boundary
    /// and the cost of a lost commit is a bounded re-read (at-least-once),
    /// never data loss.
    ///
    /// Mid-run commits are `CommitMode::Async` (no broker round-trip on the
    /// hot path). The `terminal` end-of-stream commit is synchronous (off the
    /// async runtime) so the group's next member sees the final position even
    /// when the process exits right after the run — the run-end handoff case.
    async fn commit_durable(&self, offsets: &HashMap<(String, i32), i64>, terminal: bool) {
        if !self.member_mode() || offsets.is_empty() {
            return;
        }
        let assigned: HashSet<(String, i32)> = match self.consumer.assignment() {
            Ok(tpl) => tpl
                .elements()
                .iter()
                .map(|e| (e.topic().to_string(), e.partition()))
                .collect(),
            Err(e) => {
                tracing::warn!(error = %e, "kafka member mode: assignment() failed; skipping offset commit");
                return;
            }
        };
        // Drop partitions revoked since this member last read them: their
        // offset is stale if another member advanced the group meanwhile.
        let fresh: HashMap<(String, i32), i64> = match self.context.events.lock() {
            Ok(ev) => offsets
                .iter()
                .filter(|(tp, _)| !ev.stale_since_revoke(tp))
                .map(|(tp, o)| (tp.clone(), *o))
                .collect(),
            Err(_) => offsets.clone(),
        };
        let list = commit_list(&fresh, &assigned);
        if list.is_empty() {
            return;
        }
        let mut tpl = TopicPartitionList::with_capacity(list.len());
        for (topic, partition, offset) in &list {
            if let Err(e) = tpl.add_partition_offset(topic, *partition, Offset::Offset(*offset)) {
                tracing::warn!(
                    topic,
                    partition,
                    offset,
                    error = %e,
                    "kafka member mode: building commit list failed; skipping offset commit"
                );
                return;
            }
        }
        if terminal {
            // `commit(…, Sync)` is a blocking broker round-trip — run it off
            // the async runtime.
            let consumer = Arc::clone(&self.consumer);
            let commit =
                tokio::task::spawn_blocking(move || consumer.commit(&tpl, CommitMode::Sync));
            match self
                .calls
                .call_once("commit", async { Ok(commit.await) })
                .await
            {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => tracing::warn!(
                    error = %e,
                    "kafka member mode: terminal offset commit failed; \
                     the group's next member may re-read the tail (at-least-once)"
                ),
                Ok(Err(join_err)) => tracing::warn!(
                    error = %join_err,
                    "kafka member mode: terminal offset commit task failed"
                ),
                Err(e) => tracing::warn!(
                    error = %e,
                    "kafka member mode: terminal offset commit cut short; \
                     the group's next member may re-read the tail (at-least-once)"
                ),
            }
        } else if let Err(e) = self.consumer.commit(&tpl, CommitMode::Async) {
            tracing::warn!(
                error = %e,
                "kafka member mode: offset commit failed (retried at the next durable boundary)"
            );
        }
    }

    /// Total partition count across the subscribed topics, used to cap the
    /// member-shard plan (a member beyond the partition count would sit idle).
    /// `None` when any topic's metadata cannot be resolved — enumeration then
    /// trusts the requested member count instead of failing the run.
    async fn total_partitions(&self) -> Option<usize> {
        let consumer = Arc::clone(&self.consumer);
        let topics = self.config.topics.clone();
        // `fetch_metadata` is a blocking librdkafka broker call — run it off
        // the async runtime.
        let lookup = tokio::task::spawn_blocking(move || {
            let mut total = 0usize;
            for topic in &topics {
                match consumer.fetch_metadata(Some(topic), Duration::from_secs(5)) {
                    Ok(md) => {
                        let n: usize = md
                            .topics()
                            .iter()
                            .filter(|t| t.name() == topic)
                            .map(|t| t.partitions().len())
                            .sum();
                        if n == 0 {
                            tracing::warn!(
                                topic,
                                "kafka enumerate_shards: topic has no partitions in metadata; \
                                 not capping the member count"
                            );
                            return None;
                        }
                        total += n;
                    }
                    Err(e) => {
                        tracing::warn!(
                            topic,
                            error = %e,
                            "kafka enumerate_shards: metadata fetch failed; \
                             not capping the member count"
                        );
                        return None;
                    }
                }
            }
            Some(total)
        });
        self.calls
            .call_once("metadata", async { Ok(lookup.await.ok().flatten()) })
            .await
            .ok()
            .flatten()
    }

    async fn message_to_value(
        &self,
        msg: &rdkafka::message::BorrowedMessage<'_>,
    ) -> Result<Value, FaucetError> {
        let value = decode::decode(
            msg.payload(),
            &self.config.value_format,
            #[cfg(feature = "schema-registry")]
            self.sr_client.as_ref(),
        )
        .await?;

        let key = match &self.config.key_format {
            Some(fmt) => {
                decode::decode(
                    msg.key(),
                    fmt,
                    #[cfg(feature = "schema-registry")]
                    self.key_sr_client.as_ref(),
                )
                .await?
            }
            None => raw_key(msg.key()),
        };
        let headers = msg
            .headers()
            .map(|h| h.iter().map(|h| (h.key, h.value)).collect::<Vec<_>>())
            .unwrap_or_default();

        Ok(json!({
            "key": key,
            "value": value,
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "timestamp": msg.timestamp().to_millis(),
            "headers": headers_value(&headers),
        }))
    }
}

/// A key with no `key_format`: its UTF-8 text, or base64 when the bytes are
/// not UTF-8 (a binary key used to fail the record, #789 MSG-95). Pure.
pub(crate) fn raw_key(bytes: Option<&[u8]>) -> Value {
    match bytes {
        None => Value::Null,
        Some(b) => match std::str::from_utf8(b) {
            Ok(s) => Value::String(s.to_string()),
            Err(_) => Value::String(base64::engine::general_purpose::STANDARD.encode(b)),
        },
    }
}

/// Message headers as JSON (#789 MSG-95): a valueless header is `null`
/// (it used to be dropped), a header repeated under one name becomes an
/// array of its values in order (only the last used to survive), and a
/// non-UTF-8 value is base64. Pure.
pub(crate) fn headers_value(headers: &[(&str, Option<&[u8]>)]) -> Value {
    let render = |v: Option<&[u8]>| match v {
        None => Value::Null,
        Some(b) => match std::str::from_utf8(b) {
            Ok(s) => Value::String(s.to_string()),
            Err(_) => Value::String(base64::engine::general_purpose::STANDARD.encode(b)),
        },
    };
    let mut grouped: Vec<(String, Vec<Value>)> = Vec::new();
    for (k, v) in headers {
        match grouped.iter_mut().find(|(n, _)| n == k) {
            Some((_, vs)) => vs.push(render(*v)),
            None => grouped.push(((*k).to_string(), vec![render(*v)])),
        }
    }
    let mut out = Map::new();
    for (k, mut vs) in grouped {
        let v = if vs.len() == 1 {
            vs.pop().unwrap_or(Value::Null)
        } else {
            Value::Array(vs)
        };
        out.insert(k, v);
    }
    Value::Object(out)
}

#[cfg(feature = "schema-registry")]
fn build_sr_client(
    value_format: &KafkaValueFormat,
    key_format: Option<&KafkaValueFormat>,
) -> Result<Option<SchemaRegistryClient>, FaucetError> {
    fn extract_cfg(f: &KafkaValueFormat) -> Option<&faucet_common_kafka::SchemaRegistryConfig> {
        match f {
            KafkaValueFormat::ConfluentAvro {
                schema_registry, ..
            }
            | KafkaValueFormat::ConfluentProtobuf { schema_registry } => Some(schema_registry),
            KafkaValueFormat::ConfluentJsonSchema {
                schema_registry, ..
            } => Some(schema_registry),
            _ => None,
        }
    }
    let cfg = extract_cfg(value_format).or_else(|| key_format.and_then(extract_cfg));
    cfg.map(SchemaRegistryClient::new).transpose()
}

/// What a failed decode does to the run.
#[derive(Debug, PartialEq, Eq)]
enum DecodeDecision {
    Skip,
    Fail,
}

/// `on_decode_error: skip` applies only to a failure of the message's own
/// bytes. A schema-registry or other infrastructure failure always fails the
/// run: skipping it would advance the bookmark past messages that were fine.
fn decide(policy: OnDecodeError, e: &FaucetError) -> DecodeDecision {
    #[cfg(feature = "schema-registry")]
    let payload = faucet_common_kafka::schema_registry::fault::is_payload_fault(e);
    #[cfg(not(feature = "schema-registry"))]
    let payload = matches!(e, FaucetError::Source(_) | FaucetError::Json(_));
    match policy {
        OnDecodeError::Skip if payload => DecodeDecision::Skip,
        _ => DecodeDecision::Fail,
    }
}

/// Whether a consumer error event is one librdkafka recovers from on its own
/// (a broker roll, a coordinator move, a timed-out request, a poll interval
/// overrun that the next poll rejoins from). Those are logged and the poll
/// loop continues; anything else, including every fatal error, fails the run.
pub(crate) fn is_transient_consume_error(e: &rdkafka::error::KafkaError) -> bool {
    use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};
    match e {
        KafkaError::PartitionEOF(_) => true,
        KafkaError::MessageConsumption(code) => matches!(
            code,
            C::BrokerTransportFailure
                | C::Resolve
                | C::AllBrokersDown
                | C::OperationTimedOut
                | C::PollExceeded
                | C::RequestTimedOut
                | C::BrokerNotAvailable
                | C::LeaderNotAvailable
                | C::NotLeaderForPartition
                | C::NetworkException
                | C::CoordinatorLoadInProgress
                | C::CoordinatorNotAvailable
                | C::NotCoordinator
        ),
        _ => false,
    }
}

#[async_trait]
impl Source for KafkaSource {
    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        #[cfg(feature = "schema-registry")]
        for client in [&self.sr_client, &self.key_sr_client].into_iter().flatten() {
            client.set_call_context(ctx.clone());
        }
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        #[cfg(feature = "schema-registry")]
        for client in [&self.sr_client, &self.key_sr_client].into_iter().flatten() {
            client.set_roundtrip_recorder(std::sync::Arc::clone(&recorder));
        }
        self.calls.install_recorder(recorder);
    }

    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let (records, _bookmark) = self.fetch_with_context_incremental(context).await?;
        Ok(records)
    }

    async fn fetch_with_context_incremental(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        self.ensure_subscribed()?;
        self.unclean.store(true, Ordering::Release);
        let mut records: Vec<Value> = Vec::new();
        let mut pending_offsets: HashMap<(String, i32), i64> = HashMap::new();
        let mut last_message_at = Instant::now();
        let max_messages = self.config.max_messages.unwrap_or(usize::MAX);
        let idle_timeout = self.config.idle_timeout;
        let calls = self.calls.get();

        loop {
            // Surface any error raised by the rebalance callback (e.g. a
            // failed seek). Done before the next poll so we don't process
            // additional messages after a bookmark application failure.
            self.check_callback_error()?;

            let idle_deadline = idle_timeout.map(|t| last_message_at + t);
            let poll_budget = match idle_deadline {
                Some(deadline) => deadline
                    .checked_duration_since(Instant::now())
                    .unwrap_or(Duration::ZERO),
                None => self.config.poll_timeout,
            };

            tokio::select! {
                biased;
                end = call_end(&calls) => return Err(end),
                recv = tokio::time::timeout(poll_budget, self.consumer.recv()) => {
                    match recv {
                        Ok(Ok(msg)) => {
                            match self.message_to_value(&msg).await {
                                Ok(record) => {
                                    crate::context::set_partition_value(
                                        &mut pending_offsets,
                                        msg.topic(),
                                        msg.partition(),
                                        msg.offset() + 1,
                                    );
                                    self.context.note_delivered(
                                        msg.topic(),
                                        msg.partition(),
                                        msg.offset() + 1,
                                    );
                                    records.push(record);
                                    last_message_at = Instant::now();
                                    if records.len() >= max_messages {
                                        break;
                                    }
                                }
                                Err(e) => match decide(self.config.on_decode_error, &e) {
                                    DecodeDecision::Skip => {
                                        tracing::warn!(error = %e, "kafka source: decode failed, skipping message");
                                    }
                                    DecodeDecision::Fail => return Err(e),
                                },
                            }
                        }
                        Ok(Err(e)) if is_transient_consume_error(&e) => {
                            tracing::warn!(error = %e, "kafka source: transient consumer error, continuing");
                        }
                        Ok(Err(e)) => {
                            return Err(FaucetError::Source(format!("kafka recv: {e}")));
                        }
                        Err(_timeout) => {
                            if let Some(deadline) = idle_deadline
                                && Instant::now() >= deadline
                            {
                                tracing::debug!("kafka source: idle_timeout reached, stopping");
                                break;
                            }
                        }
                    }
                }
            }
        }

        let bookmark_value = self.build_bookmark(&pending_offsets).await?;
        self.note_emitted(bookmark_value.as_ref());
        self.unclean.store(false, Ordering::Release);
        self.context.end_cycle();
        Ok((records, bookmark_value))
    }

    /// Stream Kafka messages page-by-page. Mirrors the
    /// [`fetch_with_context_incremental`](Self::fetch_with_context_incremental)
    /// poll loop but emits a [`StreamPage`] each time the in-memory buffer
    /// reaches [`KafkaSourceConfig::batch_size`] (or whenever the idle window
    /// flushes a partially-filled buffer), and continues polling until the
    /// configured `max_messages` / `idle_timeout` termination conditions are
    /// hit.
    ///
    /// The trait-level `batch_size` argument is intentionally ignored in
    /// favour of the config field — the config is the user-facing knob the
    /// README documents and routing the pipeline-supplied hint through it
    /// would silently override an explicit config value.
    ///
    /// **Per-page bookmark:** each yielded page carries a snapshot of the
    /// cumulative `(topic, partition) -> next_offset` map seen so far. The
    /// streaming pipeline persists this via the configured `StateStore`
    /// *after* the sink confirms the write, giving at-least-once delivery
    /// with per-page durability — a crash between pages re-reads only the
    /// uncommitted page on resume (the rebalance callback seeds the assigned
    /// partitions with the bookmarked offsets before any fetch happens).
    ///
    /// **`batch_size = 0`:** drains the entire run window (until
    /// `max_messages` or `idle_timeout` fires) into a single page. This
    /// negates the streaming benefit; prefer a finite `batch_size` in
    /// production so the state store advances with each successful sink
    /// write.
    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let batch_size = self.config.batch_size;
        let max_messages = self.config.max_messages.unwrap_or(usize::MAX);
        let idle_timeout = self.config.idle_timeout;
        let poll_timeout = self.config.poll_timeout;
        let on_decode_error = self.config.on_decode_error;

        // batch_size == 0 means "drain entire run window into one page" —
        // effectively no per-page flush boundary. Otherwise the page flushes
        // as soon as it accumulates `batch_size` messages.
        let page_chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };
        let initial_capacity = if batch_size == 0 { 1024 } else { batch_size };

        Box::pin(async_stream::try_stream! {
            self.ensure_subscribed()?;
            // Open until the stream ends normally (R394).
            self.unclean.store(true, Ordering::Release);
            let mut last_page_bookmark: Option<Value> =
                self.start_bookmark().and_then(|b| b.to_value().ok());
            let calls = self.calls.get();
            let mut buffer: Vec<Value> = Vec::with_capacity(initial_capacity);
            let mut pending_offsets: HashMap<(String, i32), i64> = HashMap::new();
            let mut last_message_at = Instant::now();
            let mut total: usize = 0;
            // Group-member mode (#261): offsets of the last yielded page,
            // committed to the consumer group once that page is DURABLE. The
            // generator resumes after a `yield` only when the pipeline polls
            // the next page — which happens after it has written the previous
            // page to the sink and persisted its bookmark — so committing at
            // resume time never advances the group past unwritten data.
            let mut to_commit: Option<HashMap<(String, i32), i64>> = None;

            loop {
                if let Some(durable) = to_commit.take() {
                    self.commit_durable(&durable, false).await;
                }

                // Surface any error raised by the rebalance callback (e.g. a
                // failed seek) before processing the next poll batch.
                self.check_callback_error()?;

                let idle_deadline = idle_timeout.map(|t| last_message_at + t);
                let poll_budget = match idle_deadline {
                    Some(deadline) => deadline
                        .checked_duration_since(Instant::now())
                        .unwrap_or(Duration::ZERO),
                    None => poll_timeout,
                };

                // Accumulators set by the select arm — `?` cannot cross the
                // select's match boundary into the outer `try_stream!`, so we
                // collect errors and termination flags here and act on them
                // after the select returns.
                let mut stop = false;
                let mut fatal: Option<FaucetError> = None;
                tokio::select! {
                    biased;
                    // The run's deadline and cancel token end the stream with
                    // an error (#880); the pipeline has already stopped reading.
                    end = call_end(&calls) => fatal = Some(end),
                    recv = tokio::time::timeout(poll_budget, self.consumer.recv()) => {
                        match recv {
                            Ok(Ok(msg)) => {
                                match self.message_to_value(&msg).await {
                                    Ok(record) => {
                                        crate::context::set_partition_value(
                                            &mut pending_offsets,
                                            msg.topic(),
                                            msg.partition(),
                                            msg.offset() + 1,
                                        );
                                        self.context.note_delivered(
                                            msg.topic(),
                                            msg.partition(),
                                            msg.offset() + 1,
                                        );
                                        buffer.push(record);
                                        last_message_at = Instant::now();
                                        total += 1;
                                        if total >= max_messages {
                                            stop = true;
                                        }
                                    }
                                    Err(e) => match decide(on_decode_error, &e) {
                                        DecodeDecision::Skip => {
                                            tracing::warn!(error = %e, "kafka source: decode failed, skipping message");
                                        }
                                        DecodeDecision::Fail => fatal = Some(e),
                                    },
                                }
                            }
                            Ok(Err(e)) if is_transient_consume_error(&e) => {
                                tracing::warn!(error = %e, "kafka source: transient consumer error, continuing");
                            }
                            Ok(Err(e)) => {
                                fatal = Some(FaucetError::Source(format!("kafka recv: {e}")));
                            }
                            Err(_timeout) => {
                                if let Some(deadline) = idle_deadline
                                    && Instant::now() >= deadline
                                {
                                    tracing::debug!("kafka source: idle_timeout reached, stopping");
                                    stop = true;
                                }
                            }
                        }
                    }
                }

                if let Some(e) = fatal {
                    Err(e)?;
                }

                // The rebalance callback runs while `recv()` waits: an error it
                // recorded (a failed start-offset lookup) must surface before a
                // page carrying a record read from the wrong start leaves the
                // source with a bookmark.
                self.check_callback_error()?;

                // Yield a full page as soon as the buffer hits `page_chunk`.
                // Bookmark = cumulative snapshot of pending_offsets after this
                // page's last message. Snapshot before flushing the buffer so
                // a crash between yield and the next loop iteration re-reads
                // only the uncommitted messages, not those already in this
                // page.
                if !buffer.is_empty() && buffer.len() >= page_chunk {
                    let page_records = std::mem::replace(
                        &mut buffer,
                        Vec::with_capacity(initial_capacity),
                    );
                    let bookmark = self.build_bookmark(&pending_offsets).await?;
                    self.note_emitted(bookmark.as_ref());
                    if bookmark.is_some() {
                        last_page_bookmark = bookmark.clone();
                    }
                    let durable_snapshot = pending_offsets.clone();
                    yield StreamPage { records: page_records, bookmark };
                    // Resumed ⇒ the page above is durable; commit its offsets
                    // to the group at the top of the next iteration.
                    to_commit = Some(durable_snapshot);
                }

                if stop {
                    break;
                }
            }

            // Flush the trailing buffer (may be empty if the run terminated
            // exactly on a page boundary). When non-empty, emit one final
            // page carrying the cumulative bookmark.
            self.check_callback_error()?;
            if !buffer.is_empty() {
                let bookmark = self.build_bookmark(&pending_offsets).await?;
                self.note_emitted(bookmark.as_ref());
                yield StreamPage { records: buffer, bookmark };
            } else {
                // A quiet run (or partitions assigned after the last full
                // page) still records where it started, so the next run does
                // not start at the then-current tip (R34).
                let bookmark = self.build_bookmark(&pending_offsets).await?;
                if needs_anchor_page(bookmark.as_ref(), last_page_bookmark.as_ref()) {
                    self.note_emitted(bookmark.as_ref());
                    yield StreamPage { records: Vec::new(), bookmark };
                }
            }

            // This code runs only when the pipeline polls past the final page
            // — i.e. after every yielded page has been written and its
            // bookmark persisted — so the whole cumulative offset map is
            // durable. Committing it hands the group's next member a clean
            // starting position (covers the tail the mid-loop commit missed).
            self.commit_durable(&pending_offsets, true).await;
            self.unclean.store(false, Ordering::Release);
            self.context.end_cycle();

            tracing::info!(
                messages = total,
                batch_size,
                "kafka source: stream complete",
            );
        })
    }

    fn config_schema(&self) -> Value {
        let schema = schemars::schema_for!(KafkaSourceConfig);
        serde_json::to_value(&schema).unwrap_or(Value::Null)
    }

    fn state_key(&self) -> Option<String> {
        Some(self.state_key_value.clone())
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        let parsed = Bookmark::from_value(bookmark)?;
        // A new durable position starts a new cycle: the previous cycle's
        // first-assignment floors no longer describe where it starts.
        self.context.start_cycle();
        // `pending_bookmark` is consumed by the rebalance callback to seed the
        // assigned partitions' starting offsets. `start_offsets` keeps a
        // retained copy so previously-known partitions that are empty this run
        // carry their offset forward into the next bookmark (the H9 fix).
        {
            let mut guard = self.context.start_offsets.lock().map_err(|e| {
                FaucetError::State(format!("kafka start_offsets mutex poisoned: {e}"))
            })?;
            *guard = Some(parsed.clone());
        }
        let mut guard = self.context.pending_bookmark.lock().map_err(|e| {
            FaucetError::State(format!("kafka pending_bookmark mutex poisoned: {e}"))
        })?;
        *guard = Some(parsed);
        Ok(())
    }

    /// Unconsumed messages across every partition of the subscribed topics
    /// (#733): each partition's high watermark minus the offset this source
    /// would read next.
    async fn lag(&self) -> Result<Option<faucet_core::SourceLag>, FaucetError> {
        let position = self
            .emitted
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .or_else(|| self.start_bookmark());
        let positions: HashMap<(String, i32), i64> = position
            .map(|b| {
                b.partition_offsets
                    .into_iter()
                    .map(|p| ((p.topic, p.partition), p.offset))
                    .collect()
            })
            .unwrap_or_default();
        let earliest = matches!(
            self.config.auto_offset_reset,
            crate::config::OffsetReset::Earliest
        );
        let consumer = Arc::clone(&self.consumer);
        let topics = self.config.topics.clone();
        let lookup = tokio::task::spawn_blocking(move || {
            let timeout = Duration::from_secs(5);
            let mut total = 0u64;
            for topic in &topics {
                let md = consumer
                    .fetch_metadata(Some(topic), timeout)
                    .map_err(|e| FaucetError::Source(format!("kafka lag metadata: {e}")))?;
                let partitions: Vec<i32> = md
                    .topics()
                    .iter()
                    .filter(|t| t.name() == topic)
                    .flat_map(|t| t.partitions().iter().map(|p| p.id()))
                    .collect();
                for partition in partitions {
                    let (low, high) = consumer
                        .fetch_watermarks(topic, partition, timeout)
                        .map_err(|e| FaucetError::Source(format!("kafka lag watermarks: {e}")))?;
                    total += partition_lag(
                        low,
                        high,
                        positions.get(&(topic.clone(), partition)).copied(),
                        earliest,
                    );
                }
            }
            Ok(Some(faucet_core::SourceLag::events(total)))
        });
        self.calls
            .call_once("metadata", async {
                lookup
                    .await
                    .map_err(|e| FaucetError::Source(format!("kafka lag task: {e}")))?
            })
            .await
    }

    /// Kafka partitions are immutable, ordered logs and every emitted page
    /// carries a complete per-partition next-offset bookmark, so resuming from
    /// any bookmark continues the record stream at exactly that position — no
    /// record before it is re-emitted, none after it is skipped. Page
    /// *boundaries* on replay may differ (idle-timeout cuts are timing-
    /// dependent), which is why the pipeline's atomic-watermark mechanism
    /// re-anchors from the bookmark embedded in the sink's committed token
    /// rather than skipping replayed pages by count. In plain (non-member)
    /// mode the source never commits consumer-group offsets, so the broker's
    /// group position can never run ahead of the durable bookmark.
    fn supports_exactly_once(&self) -> bool {
        true
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .reports_lag(true)
            .read_side_effects(true)
            .build()
    }

    fn position_le(&self, a: &Value, b: &Value) -> Option<bool> {
        crate::state::position_le(a, b)
    }

    fn position_min(&self, positions: &[Value]) -> Option<Value> {
        crate::state::position_min(positions)
    }

    fn record_covered(&self, record: &Value, position: &Value) -> Option<bool> {
        crate::state::record_covered(record, position)
    }

    fn connector_name(&self) -> &'static str {
        "kafka"
    }

    fn dataset_uri(&self) -> String {
        let broker = self
            .config
            .brokers
            .split(',')
            .next()
            .unwrap_or(&self.config.brokers)
            .trim();
        format!("kafka://{}?topic={}", broker, self.config.topics.join(","))
    }

    /// Preflight probe that does **not** consume any message.
    ///
    /// The default `Source::check` would call `stream_pages`, which polls for
    /// a message and would block on an empty topic until the idle/max-message
    /// terminator fires. Instead we fetch cluster metadata
    /// (`fetch_metadata(None, timeout)`), which validates broker connectivity +
    /// auth without consuming or committing anything.
    ///
    /// `fetch_metadata` is a blocking librdkafka call, so it runs on a blocking
    /// thread; the whole probe is additionally bounded by `ctx.timeout`.
    async fn check(
        &self,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        use rdkafka::util::Timeout;

        let start = std::time::Instant::now();
        let consumer = Arc::clone(&self.consumer);
        let rd_timeout = Timeout::After(ctx.timeout);

        // Run the blocking fetch_metadata off the async runtime, bounded by the
        // same wall-clock budget so an unreachable broker can't hang the probe.
        let fetch = tokio::task::spawn_blocking(move || {
            consumer
                .fetch_metadata(None, rd_timeout)
                .map(|md| md.brokers().len())
                .map_err(|e| e.to_string())
        });

        let probe = match tokio::time::timeout(ctx.timeout, fetch).await {
            Ok(Ok(Ok(broker_count))) => {
                tracing::debug!(broker_count, "kafka check: fetched cluster metadata");
                Probe::pass("metadata", start.elapsed())
            }
            Ok(Ok(Err(e))) => Probe::fail_hint(
                "metadata",
                start.elapsed(),
                e,
                "verify brokers, network reachability, and auth (SASL/TLS) settings",
            ),
            Ok(Err(join_err)) => Probe::fail(
                "metadata",
                start.elapsed(),
                format!("metadata fetch task failed: {join_err}"),
            ),
            Err(_elapsed) => Probe::fail_hint(
                "metadata",
                start.elapsed(),
                "metadata fetch timed out",
                "no broker responded within the check timeout",
            ),
        };
        Ok(CheckReport::single(probe))
    }

    /// The Kafka source is always shardable via **native consumer-group
    /// assignment** (#261): each shard is a membership slot in the shared
    /// group, and the broker — not faucet — assigns partitions across the
    /// members and rebalances on membership change. Sharding only takes
    /// effect when the cluster coordinator calls `apply_shard`; a plain
    /// `faucet run` consumes as a single group member, unchanged.
    fn is_shardable(&self) -> bool {
        true
    }

    /// Enumerate `target` group-membership slots, capped at the subscription's
    /// total partition count (extra members would never be assigned a
    /// partition). Falls back to the uncapped `target` when topic metadata
    /// cannot be resolved.
    async fn enumerate_shards(&self, target: usize) -> Result<Vec<ShardSpec>, FaucetError> {
        if target <= 1 {
            return Ok(vec![ShardSpec::whole()]);
        }
        let cap = self.total_partitions().await;
        Ok(plan_member_shards(target, cap))
    }

    /// Enter group-member mode for one membership slot (or leave it, for the
    /// whole-dataset shard). In member mode the source additionally:
    ///
    /// - **commits offsets to the consumer group at durable page boundaries**
    ///   (see [`stream_pages`](Self::stream_pages)), so partitions that
    ///   migrate between members resume from the last durably-written
    ///   position;
    /// - **defers bookmark seeks to the group's committed offsets** whenever
    ///   those are ahead (another member may have advanced a partition past
    ///   this member's bookmark).
    ///
    /// Only the streaming path (`stream_pages`, which every `Pipeline` run
    /// drives) commits; the batch `fetch_all` path never commits because its
    /// records are not durable until after the fetch returns.
    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        let parsed = parse_member_shard(shard)?;
        self.context
            .member_mode
            .store(parsed.is_some(), Ordering::Release);
        *self
            .member_shard
            .lock()
            .map_err(|e| FaucetError::State(format!("kafka member_shard mutex poisoned: {e}")))? =
            parsed;
        if let Some(m) = parsed {
            tracing::info!(
                member = m.member,
                members = m.members,
                group = %self.config.group_id,
                "kafka source: joining the consumer group as one of N cooperating members (Mode B)"
            );
        }
        Ok(())
    }
}

/// Whether a reused source must leave and rejoin the group before streaming:
/// it is already subscribed and either has a new start bookmark to apply (only
/// a rebalance consumes it) or its last stream did not end normally (R394).
pub(crate) fn must_resubscribe(subscribed: bool, pending_bookmark: bool, unclean: bool) -> bool {
    subscribed && (pending_bookmark || unclean)
}

/// Assigned partitions that have no start position to record and no safe
/// floor: under any reset other than `earliest`, a partition the assignment
/// did not resolve and neither the start bookmark nor this run's deliveries
/// cover (R33). Under `earliest` the log start is a safe floor.
pub(crate) fn latest_floor_unresolved(
    need: &[(String, i32)],
    earliest: bool,
    start: Option<&Bookmark>,
    consumed: &HashMap<(String, i32), i64>,
) -> Vec<(String, i32)> {
    if earliest {
        return Vec::new();
    }
    unrecorded_partitions(need, &[], start, consumed)
}

/// The failure for partitions whose start offset was not resolved and has no
/// safe floor (see [`latest_floor_unresolved`]); `None` when every partition
/// is covered.
pub(crate) fn unresolved_floor_error(
    need: &[(String, i32)],
    earliest: bool,
    start: Option<&Bookmark>,
    consumed: &HashMap<(String, i32), i64>,
    lookup_secs: u64,
) -> Option<FaucetError> {
    let unresolved = latest_floor_unresolved(need, earliest, start, consumed);
    if unresolved.is_empty() {
        return None;
    }
    Some(FaucetError::Source(format!(
        "kafka source: the start offset of assigned partition(s) {unresolved:?} was \
         not resolved at assignment within start_offset_lookup_secs ({lookup_secs}s); failing \
         rather than recording the live log tip, which would skip the records \
         produced since the run started. Check broker connectivity or raise \
         start_offset_lookup_secs (at most 60)"
    )))
}

/// Whether a quiet run must still emit its bookmark: a bookmark was built and
/// it differs from the last one emitted (or the start bookmark). Without this
/// a run that read nothing persists no position, and a later run starts at
/// the tip again (R34).
pub(crate) fn needs_anchor_page(new: Option<&Value>, last: Option<&Value>) -> bool {
    match new {
        None => false,
        Some(n) => Some(n) != last,
    }
}

/// Attempts per partition at a watermark lookup before giving up.
const WATERMARK_ATTEMPTS: usize = 3;

/// Assigned partitions whose position a bookmark would not record: no
/// watermark resolved, nothing consumed this run and no entry in the start
/// bookmark. Persisting a bookmark without them would restart them at
/// `auto.offset.reset`.
fn unrecorded_partitions(
    needed: &[(String, i32)],
    resolved: &[(String, i32, i64)],
    start: Option<&Bookmark>,
    consumed: &HashMap<(String, i32), i64>,
) -> Vec<(String, i32)> {
    needed
        .iter()
        .filter(|(t, p)| {
            !resolved.iter().any(|(rt, rp, _)| rt == t && rp == p)
                && !consumed.contains_key(&(t.clone(), *p))
                && !start.is_some_and(|b| {
                    b.partition_offsets
                        .iter()
                        .any(|o| &o.topic == t && o.partition == *p)
                })
        })
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn skip_applies_only_to_payload_faults() {
        use super::{DecodeDecision::*, decide};
        let payload = FaucetError::Source("avro decode: bad".into());
        let infra = FaucetError::HttpStatus {
            status: 503,
            url: "http://registry".into(),
            body: String::new(),
        };
        assert_eq!(decide(OnDecodeError::Skip, &payload), Skip);
        assert_eq!(decide(OnDecodeError::Fail, &payload), Fail);
        assert_eq!(decide(OnDecodeError::Skip, &infra), Fail);
        assert_eq!(
            decide(
                OnDecodeError::Skip,
                &FaucetError::Timeout {
                    operation: "schema call".into(),
                    after: std::time::Duration::from_secs(1)
                }
            ),
            Fail
        );
    }

    /// A partition whose watermark lookup failed is reported unless the
    /// bookmark records it anyway (consumed this run, or in the start
    /// bookmark).
    #[test]
    fn unresolved_partitions_without_any_position_are_reported() {
        let t = |p| ("t".to_string(), p);
        let needed = vec![t(0), t(1), t(2), t(3)];
        let resolved = vec![("t".to_string(), 0, 10)];
        let start = Bookmark {
            partition_offsets: vec![PartitionOffset {
                topic: "t".into(),
                partition: 2,
                offset: 5,
            }],
        };
        let consumed = HashMap::from([(t(1), 7)]);
        assert_eq!(
            unrecorded_partitions(&needed, &resolved, Some(&start), &consumed),
            vec![t(3)]
        );
        assert!(unrecorded_partitions(&needed[..1], &resolved, None, &HashMap::new()).is_empty());
    }

    #[test]
    fn a_reused_source_rejoins_only_for_a_new_position_or_an_interrupted_stream() {
        assert!(!must_resubscribe(false, true, true), "never joined yet");
        assert!(!must_resubscribe(true, false, false));
        assert!(must_resubscribe(true, true, false));
        assert!(must_resubscribe(true, false, true));
    }

    #[test]
    fn latest_has_no_safe_floor_for_a_partition_nothing_records() {
        let t = |p| ("t".to_string(), p);
        let need = vec![t(0), t(1), t(2)];
        let start = Bookmark {
            partition_offsets: vec![PartitionOffset {
                topic: "t".into(),
                partition: 1,
                offset: 5,
            }],
        };
        let consumed = HashMap::from([(t(2), 9)]);
        assert_eq!(
            latest_floor_unresolved(&need, false, Some(&start), &consumed),
            vec![t(0)]
        );
        assert!(latest_floor_unresolved(&need, true, None, &HashMap::new()).is_empty());
    }

    #[test]
    fn unresolved_start_offsets_fail_the_run_naming_the_partitions_and_the_budget() {
        let need = vec![("t".to_string(), 0), ("t".to_string(), 1)];
        let consumed = HashMap::from([(("t".to_string(), 1), 9)]);
        let e = unresolved_floor_error(&need, false, None, &consumed, 7)
            .expect("partition 0 is unresolved");
        let FaucetError::Source(msg) = e else {
            panic!("expected a source error");
        };
        assert!(msg.contains("(\"t\", 0)"), "{msg}");
        assert!(!msg.contains("(\"t\", 1)"), "{msg}");
        assert!(msg.contains("(7s)"), "{msg}");
        // Under earliest, or when everything is covered, there is no error.
        assert!(unresolved_floor_error(&need, true, None, &HashMap::new(), 7).is_none());
        let all = HashMap::from([(("t".to_string(), 0), 1), (("t".to_string(), 1), 2)]);
        assert!(unresolved_floor_error(&need, false, None, &all, 7).is_none());
    }

    #[test]
    fn a_quiet_run_emits_its_bookmark_only_when_it_changed() {
        let a = json!({"partition_offsets": [{"topic": "t", "partition": 0, "offset": 3}]});
        let b = json!({"partition_offsets": [{"topic": "t", "partition": 0, "offset": 4}]});
        assert!(!needs_anchor_page(None, Some(&a)));
        assert!(!needs_anchor_page(Some(&a), Some(&a)));
        assert!(needs_anchor_page(Some(&a), Some(&b)));
        assert!(needs_anchor_page(Some(&a), None));
    }

    #[test]
    fn partition_lag_counts_from_the_next_offset() {
        assert_eq!(partition_lag(0, 100, Some(40), false), 60);
        assert_eq!(partition_lag(50, 100, Some(10), false), 50);
        assert_eq!(partition_lag(0, 100, None, true), 100);
        assert_eq!(partition_lag(0, 100, None, false), 0);
        assert_eq!(partition_lag(0, 100, Some(150), false), 0);
    }

    use super::*;
    use crate::config::OffsetReset;
    use std::collections::BTreeMap;

    /// Build a source pointing at an unreachable broker. rdkafka client
    /// construction and `subscribe()` are local operations (no broker
    /// round-trip), so this constructs fine offline — only actual
    /// polls/metadata fetches would fail.
    async fn offline_source() -> KafkaSource {
        let config = KafkaSourceConfig {
            brokers: "127.0.0.1:1".into(),
            topics: vec!["orders".into()],
            group_id: "g".into(),
            auth: faucet_common_kafka::KafkaAuth::None,
            value_format: faucet_common_kafka::KafkaValueFormat::Json,
            key_format: None,
            auto_offset_reset: OffsetReset::Latest,
            max_messages: Some(1),
            idle_timeout: None,
            poll_timeout: Duration::from_secs(1),
            start_offset_lookup_secs: Duration::from_secs(15),
            session_timeout: Duration::from_secs(30),
            on_decode_error: OnDecodeError::Fail,
            extra_client_config: BTreeMap::new(),
            batch_size: 10,
        };
        KafkaSource::new(config)
            .await
            .expect("offline construction")
    }

    /// The start-lookup failure recorded by the rebalance callback surfaces
    /// from the check the page loop now runs before every yield, exactly once.
    #[tokio::test]
    async fn a_recorded_callback_error_is_returned_once_by_the_pre_yield_check() {
        let source = offline_source().await;
        source.check_callback_error().expect("nothing recorded");
        *source.context.callback_error.lock().unwrap() =
            Some(FaucetError::Source("start lookup failed".into()));
        let err = source.check_callback_error().unwrap_err();
        assert!(err.to_string().contains("start lookup failed"), "{err}");
        source.check_callback_error().expect("drained");
    }

    #[tokio::test]
    async fn the_client_build_refuses_unplain_kerberos_values() {
        let config = KafkaSourceConfig {
            brokers: "127.0.0.1:1".into(),
            topics: vec!["orders".into()],
            group_id: "g".into(),
            auth: faucet_common_kafka::KafkaAuth::None,
            value_format: faucet_common_kafka::KafkaValueFormat::Json,
            key_format: None,
            auto_offset_reset: OffsetReset::Latest,
            max_messages: Some(1),
            idle_timeout: None,
            poll_timeout: Duration::from_secs(1),
            start_offset_lookup_secs: Duration::from_secs(15),
            session_timeout: Duration::from_secs(30),
            on_decode_error: OnDecodeError::Fail,
            extra_client_config: BTreeMap::from([
                (
                    "security.protocol".to_string(),
                    "SASL_PLAINTEXT".to_string(),
                ),
                ("sasl.kerberos.principal".to_string(), "x; id #".to_string()),
                ("sasl.kerberos.keytab".to_string(), "/dev/null".to_string()),
            ]),
            batch_size: 10,
        };
        let err = KafkaSource::new(config.clone())
            .await
            .err()
            .expect("refused")
            .to_string();
        assert!(err.contains("sasl.kerberos.principal"), "{err}");
        let mut kerberos = config;
        kerberos.extra_client_config.insert(
            "sasl.kerberos.principal".into(),
            "faucet@EXAMPLE.COM".into(),
        );
        let err = faucet_core::resolve::with_host_credentials(false, KafkaSource::new(kerberos))
            .await
            .err()
            .expect("refused")
            .to_string();
        assert!(
            err.contains("kafka: `extra_client_config.security.protocol`"),
            "{err}"
        );
    }

    #[test]
    fn keys_and_headers_keep_their_fidelity() {
        assert_eq!(raw_key(None), Value::Null);
        assert_eq!(raw_key(Some(b"k1")), json!("k1"));
        assert_eq!(raw_key(Some(&[0xff, 0x00])), json!("/wA="));
        let h = headers_value(&[
            ("a", Some(b"1".as_slice())),
            ("empty", None),
            ("a", Some(b"2".as_slice())),
            ("bin", Some(&[0xff][..])),
            ("a", Some(b"3".as_slice())),
        ]);
        assert_eq!(
            h,
            json!({"a": ["1", "2", "3"], "empty": null, "bin": "/w=="})
        );
    }

    #[tokio::test]
    async fn construction_and_probes_never_join_the_group() {
        let source = offline_source().await;
        assert!(!source.is_subscribed(), "construction must not subscribe");
        source.ensure_subscribed().unwrap();
        source.ensure_subscribed().unwrap();
        assert!(source.is_subscribed());
    }

    #[tokio::test]
    async fn source_is_shardable() {
        assert!(offline_source().await.is_shardable());
    }

    #[tokio::test]
    async fn apply_shard_enters_and_leaves_member_mode() {
        let source = offline_source().await;
        assert!(!source.member_mode(), "plain run starts out of member mode");

        let member = ShardSpec::new("1", serde_json::json!({ "members": 3, "member": 1 }));
        source.apply_shard(&member).await.unwrap();
        assert!(source.member_mode());
        assert_eq!(
            *source.member_shard.lock().unwrap(),
            Some(MemberShard {
                members: 3,
                member: 1
            })
        );

        // The whole-dataset shard clears member mode (plain single consumer).
        source.apply_shard(&ShardSpec::whole()).await.unwrap();
        assert!(!source.member_mode());
        assert_eq!(*source.member_shard.lock().unwrap(), None);
    }

    #[tokio::test]
    async fn apply_shard_rejects_malformed_descriptor() {
        let source = offline_source().await;
        let err = source
            .apply_shard(&ShardSpec::new("0", serde_json::json!({ "member": 0 })))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("kafka"), "got: {err}");
        assert!(
            !source.member_mode(),
            "a rejected shard must not flip modes"
        );
    }

    #[tokio::test]
    async fn enumerate_shards_target_one_is_whole() {
        // target <= 1 short-circuits before any metadata fetch, so this is
        // fast offline.
        let source = offline_source().await;
        let shards = source.enumerate_shards(1).await.unwrap();
        assert_eq!(shards.len(), 1);
        assert!(shards[0].is_whole());
    }

    #[tokio::test]
    async fn enumerate_shards_uncapped_when_metadata_unreachable() {
        // fetch_metadata against the unreachable broker fails within its
        // bounded budget; enumeration falls back to the requested member
        // count (uncapped) instead of failing the run.
        let source = offline_source().await;
        let shards = source.enumerate_shards(3).await.unwrap();
        assert_eq!(shards.len(), 3);
        assert_eq!(shards[0].descriptor["members"], 3);
        assert_eq!(shards[2].descriptor["member"], 2);
    }

    #[tokio::test]
    async fn commit_durable_with_no_assignment_commits_nothing() {
        // Member mode + a non-empty offset map, but the consumer owns no
        // partitions (it never polled): the assigned-partition filter drops
        // everything and no commit is attempted — which would otherwise
        // block against the unreachable broker.
        let source = offline_source().await;
        source
            .apply_shard(&ShardSpec::new(
                "0",
                serde_json::json!({ "members": 2, "member": 0 }),
            ))
            .await
            .unwrap();
        let mut offsets = HashMap::new();
        offsets.insert(("orders".to_string(), 0), 10i64);
        source.commit_durable(&offsets, true).await;
    }

    #[tokio::test]
    async fn commit_durable_is_a_noop_outside_member_mode() {
        // Must not touch the (unreachable) broker: returns before any
        // assignment/commit call when member mode is off or offsets are empty.
        let source = offline_source().await;
        let mut offsets = HashMap::new();
        offsets.insert(("orders".to_string(), 0), 10i64);
        source.commit_durable(&offsets, false).await; // member mode off
        source
            .apply_shard(&ShardSpec::new(
                "0",
                serde_json::json!({ "members": 2, "member": 0 }),
            ))
            .await
            .unwrap();
        source.commit_durable(&HashMap::new(), true).await; // empty offsets
    }

    #[test]
    fn dataset_uri_single_broker_single_topic() {
        let brokers = "kafka.example.com:9092";
        let topics = ["orders"];
        let broker = brokers.split(',').next().unwrap_or(brokers).trim();
        let uri = format!("kafka://{}?topic={}", broker, topics.join(","));
        assert_eq!(uri, "kafka://kafka.example.com:9092?topic=orders");
    }

    #[test]
    fn dataset_uri_multi_broker_uses_first() {
        let brokers = "b1:9092,b2:9092,b3:9092";
        let topics = ["events", "logs"];
        let broker = brokers.split(',').next().unwrap_or(brokers).trim();
        let uri = format!("kafka://{}?topic={}", broker, topics.join(","));
        assert_eq!(uri, "kafka://b1:9092?topic=events,logs");
    }

    #[cfg(feature = "schema-registry")]
    mod sr_client {
        use crate::stream::build_sr_client;
        use faucet_common_kafka::{KafkaValueFormat, SchemaRegistryConfig};

        #[test]
        fn build_sr_client_none_for_plain_formats() {
            assert!(
                build_sr_client(&KafkaValueFormat::Json, None)
                    .unwrap()
                    .is_none()
            );
            assert!(
                build_sr_client(&KafkaValueFormat::RawString, Some(&KafkaValueFormat::Bytes))
                    .unwrap()
                    .is_none()
            );
        }

        #[test]
        fn build_sr_client_some_for_confluent_avro_value() {
            let format = KafkaValueFormat::ConfluentAvro {
                schema_registry: SchemaRegistryConfig::new("http://localhost:8081"),
                bytes_encoding: Default::default(),
            };
            assert!(build_sr_client(&format, None).unwrap().is_some());
        }

        #[test]
        fn build_sr_client_some_for_confluent_protobuf_value() {
            let format = KafkaValueFormat::ConfluentProtobuf {
                schema_registry: SchemaRegistryConfig::new("http://localhost:8081"),
            };
            assert!(build_sr_client(&format, None).unwrap().is_some());
        }

        #[test]
        fn build_sr_client_some_for_confluent_json_schema_value() {
            let format = KafkaValueFormat::ConfluentJsonSchema {
                schema_registry: SchemaRegistryConfig::new("http://localhost:8081"),
                validate: true,
            };
            assert!(build_sr_client(&format, None).unwrap().is_some());
        }

        #[test]
        fn build_sr_client_falls_back_to_key_format() {
            let key = KafkaValueFormat::ConfluentAvro {
                schema_registry: SchemaRegistryConfig::new("http://localhost:8081"),
                bytes_encoding: Default::default(),
            };
            assert!(
                build_sr_client(&KafkaValueFormat::Json, Some(&key))
                    .unwrap()
                    .is_some()
            );
        }

        #[test]
        fn build_sr_client_propagates_invalid_url() {
            let format = KafkaValueFormat::ConfluentAvro {
                schema_registry: SchemaRegistryConfig::new("not-a-url"),
                bytes_encoding: Default::default(),
            };
            assert!(build_sr_client(&format, None).is_err());
        }
    }

    #[test]
    fn transient_consumer_errors_do_not_fail_the_run() {
        use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};
        for code in [
            C::BrokerTransportFailure,
            C::AllBrokersDown,
            C::PollExceeded,
            C::NotCoordinator,
            C::RequestTimedOut,
        ] {
            assert!(
                is_transient_consume_error(&KafkaError::MessageConsumption(code)),
                "{code:?}"
            );
        }
        assert!(is_transient_consume_error(&KafkaError::PartitionEOF(0)));
        assert!(!is_transient_consume_error(
            &KafkaError::MessageConsumptionFatal(C::BrokerTransportFailure)
        ));
        assert!(!is_transient_consume_error(
            &KafkaError::MessageConsumption(C::TopicAuthorizationFailed)
        ));
        assert!(!is_transient_consume_error(&KafkaError::Canceled));
    }
}
