//! The Pub/Sub `Sink` implementation: encode → batched publish with bounded
//! concurrency → per-message partial-failure outcomes (DLQ-routable).
//!
//! **SDK-touching module.** All `gcloud-pubsub` calls live here (client
//! construction is in `faucet-common-pubsub`), so a real-compile fixup for a
//! differing SDK version is localised to `PubsubSink::new`, `publish_chunk`,
//! and `check`. The record→message logic (`encode_records`,
//! `assemble_row_outcomes`) is pure and unit-tested offline.
//!
//! Built on the messaging family driver (RFC 0014): `PubsubDriver` encodes one
//! record and publishes a page's messages; `MessageSinkDriver` reports each row
//! and serves the plain, reported and per-row write paths.

use crate::config::PubsubSinkConfig;
use crate::encode::{Prepared, prepare};
use faucet_common_pubsub::PubsubMessage;
use faucet_core::driver::{DriverSink, MessageDriver, MessageSinkDriver, OutboundMessage};
use faucet_core::{CallSlot, FaucetError, RowOutcome};
use gcloud_pubsub::client::Client;
use gcloud_pubsub::publisher::{Publisher, PublisherConfig};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

/// Bytes one publish chunk may hold. A `Publish` request is capped at 10 MB and
/// the SDK bundles by message count only, so a chunk stays under it with room
/// for the request framing.
pub(crate) const MAX_CHUNK_BYTES: usize = 9_000_000;

/// How long one message may wait for its publish confirmation.
const PUBLISH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// Google Cloud Pub/Sub sink. See the crate README for semantics.
///
/// Built on the messaging family driver (RFC 0014).
pub struct PubsubSink {
    inner: DriverSink<MessageSinkDriver<PubsubDriver>>,
}

/// The Pub/Sub I/O primitives the messaging driver runs on. Every publish
/// confirmation is awaited through the run's call slot (#880); the SDK bundles
/// messages into RPCs itself, so waits are not counted as round trips.
pub(crate) struct PubsubDriver {
    config: PubsubSinkConfig,
    client: Client,
    publisher: Publisher,
    /// Ordering keys that failed earlier in this sink's life (#1168 R128).
    held: Mutex<HeldKeys>,
}

/// The most ordering keys one sink holds before it fails the write instead.
pub(crate) const MAX_HELD_KEYS: usize = 100_000;

/// Ordering keys that failed earlier in this sink's life, so a later page cannot
/// publish a message of a key ahead of the failed one a dead-letter queue will
/// replay.
#[derive(Debug, Default)]
pub(crate) struct HeldKeys {
    keys: HashSet<String>,
}

impl HeldKeys {
    /// How many keys are held.
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    /// The keys held now.
    pub(crate) fn snapshot(&self) -> HashSet<String> {
        self.keys.clone()
    }

    /// Hold `failed` keys. Returns the ones newly held, or an error when the
    /// set would pass `cap`. Unkeyed messages are never held.
    pub(crate) fn note_failures(
        &mut self,
        failed: impl IntoIterator<Item = String>,
        cap: usize,
    ) -> Result<Vec<String>, FaucetError> {
        let mut added = Vec::new();
        for key in failed {
            if key.is_empty() || self.keys.contains(&key) {
                continue;
            }
            if self.keys.len() >= cap {
                return Err(FaucetError::Sink(format!(
                    "pubsub: more than {cap} ordering keys have failed and are held; refusing \
                     to hold more. Fix the failing keys or set hold_failed_ordering_keys: false"
                )));
            }
            self.keys.insert(key.clone());
            added.push(key);
        }
        Ok(added)
    }
}

/// Fail a page before anything is published when the held set is full and the
/// page has a message of a key not held yet: such a message could fail and have
/// no room to be held, and an error after publishing would discard outcomes of
/// messages the broker confirmed.
pub(crate) fn refuse_when_full(
    held_now: usize,
    cap: usize,
    rows: &[(Option<String>, bool)],
    held: &HashSet<String>,
) -> Result<(), FaucetError> {
    if held_now >= cap
        && rows
            .iter()
            .any(|(key, _)| key.as_ref().is_some_and(|k| !held.contains(k)))
    {
        return Err(FaucetError::Sink(format!(
            "pubsub: {cap} ordering keys have failed and are held; refusing a page with more \
             keys before publishing it. Fix the failing keys or set \
             hold_failed_ordering_keys: false"
        )));
    }
    Ok(())
}

/// Hold the keys that failed on a published page. Never an error: the page
/// is already published, so an overflow only stops holding (warned and
/// counted), and every per-row outcome is kept.
pub(crate) fn hold_failed(
    held: &Mutex<HeldKeys>,
    topic: &str,
    reasons: &BTreeMap<String, &'static str>,
    cap: usize,
) {
    let result = held
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .note_failures(reasons.keys().cloned(), cap);
    match result {
        Ok(added) => {
            for key in added {
                tracing::warn!(
                    topic = %topic,
                    ordering_key = %key,
                    reason = reasons.get(&key).copied().unwrap_or("publish"),
                    "pubsub: a message with this ordering key failed, so the key is held: no \
                     later message with it is published for the rest of this run (set \
                     hold_failed_ordering_keys: false to hold per write call only)"
                );
            }
        }
        Err(e) => {
            metrics::counter!("faucet_sink_held_overflow_total", "connector" => "pubsub")
                .increment(1);
            tracing::warn!(topic = %topic, error = %e, "pubsub: failed ordering keys could not all be held; the page's outcomes are kept");
        }
    }
}

/// Encode every record; per-record failures (bad payload, unresolvable
/// ordering key, malformed attributes) land in the error map keyed by input
/// index. Pure.
#[cfg(test)]
pub(crate) fn encode_records(
    records: &[Value],
    config: &PubsubSinkConfig,
) -> (Vec<(usize, Prepared)>, BTreeMap<usize, FaucetError>) {
    let mut prepared = Vec::with_capacity(records.len());
    let mut failures = BTreeMap::new();
    for (index, record) in records.iter().enumerate() {
        match prepare(
            record,
            config.value_format,
            &config.ordering_key,
            config.attributes_field.as_deref(),
        ) {
            Ok(p) => prepared.push((index, p)),
            Err(e) => {
                failures.insert(index, e);
            }
        }
    }
    (prepared, failures)
}

/// The SDK publisher sized from the config: `batch_size` messages per
/// `Publish` RPC and `concurrency` publishing workers. The SDK defaults (3 and
/// 3) turned a 1000-record page into ~334 RPCs whatever the config said
/// (#789 MSG-66).
pub(crate) fn publisher_config(config: &PubsubSinkConfig) -> PublisherConfig {
    PublisherConfig {
        bundle_size: config.batch_size.max(1),
        workers: config.concurrency.max(1),
        retry_setting: Some(publish_retry()),
        ..PublisherConfig::default()
    }
}

/// The SDK's own retry of a `Publish` RPC. Its default also resends after
/// `Unknown`, `Aborted`, `Cancelled`, `DeadlineExceeded` and `Internal`, which
/// can follow a request the service already applied. Only the two codes that
/// mean the service did not act are kept, three attempts (at most four
/// sends). A lost response on `Unavailable` can still duplicate: Pub/Sub is
/// at-least-once (#1168 R131).
pub(crate) fn publish_retry() -> gcloud_gax::retry::RetrySetting {
    use gcloud_gax::grpc::Code;
    gcloud_gax::retry::RetrySetting {
        codes: vec![Code::ResourceExhausted, Code::Unavailable],
        take: 3,
        ..Default::default()
    }
}

/// How one confirmation wait ended. A wait that elapsed is a typed
/// [`FaucetError::Timeout`]: the SDK worker keeps the message and may still
/// publish it, so the outcome is unknown, and the row must not be re-sent in
/// this run (#1168 R131).
pub(crate) fn confirm_outcome<E: std::fmt::Display>(
    confirmed: Result<Result<String, E>, tokio::time::error::Elapsed>,
) -> Result<(), FaucetError> {
    match confirmed {
        Ok(Ok(_message_id)) => Ok(()),
        Ok(Err(e)) => Err(FaucetError::Sink(format!("pubsub: publish failed: {e}"))),
        Err(_) => Err(FaucetError::Timeout {
            operation: "pubsub publish".into(),
            after: PUBLISH_TIMEOUT,
        }),
    }
}

/// Fail every row published after a failed row with the same ordering key.
/// Pub/Sub delivers same-key messages in publish order, and the SDK cannot
/// pause a key after a failure, so the later rows of that key reached the
/// topic *ahead of* the failed one; reporting them failed sends them to the
/// DLQ / retry together, keeping the key's order recoverable (#789 MSG-36).
pub(crate) fn fail_after_key_failure(
    keys: &BTreeMap<usize, String>,
    outcomes: &mut BTreeMap<usize, Result<(), FaucetError>>,
) {
    let mut first_failure: BTreeMap<&str, usize> = BTreeMap::new();
    for (index, result) in outcomes.iter() {
        if result.is_err()
            && let Some(key) = keys.get(index)
        {
            first_failure.entry(key.as_str()).or_insert(*index);
        }
    }
    for (index, result) in outcomes.iter_mut() {
        if let Some(key) = keys.get(index)
            && let Some(&failed) = first_failure.get(key.as_str())
            && *index > failed
            && result.is_ok()
        {
            *result = Err(FaucetError::Sink(format!(
                "pubsub: published after an earlier message with ordering key '{key}' failed; \
                 re-send it with that message to keep the key's order"
            )));
        }
    }
}

/// Bytes a prepared message adds to a `Publish` request.
pub(crate) fn message_bytes(p: &Prepared) -> usize {
    p.data.len()
        + p.ordering_key.len()
        + p.attributes
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>()
}

/// Split prepared messages into publish chunks of at most `max_count`
/// messages and `max_bytes` bytes (a message larger than `max_bytes` goes
/// alone, for Pub/Sub to refuse on its own). Order is kept. Pure.
pub(crate) fn chunk_prepared(
    prepared: Vec<(usize, Prepared)>,
    max_count: usize,
    max_bytes: usize,
) -> Vec<Vec<(usize, Prepared)>> {
    let mut chunks = Vec::new();
    let mut current: Vec<(usize, Prepared)> = Vec::new();
    let mut bytes = 0usize;
    for item in prepared {
        let size = message_bytes(&item.1);
        if !current.is_empty() && (current.len() >= max_count.max(1) || bytes + size > max_bytes) {
            chunks.push(std::mem::take(&mut current));
            bytes = 0;
        }
        bytes += size;
        current.push(item);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

/// Per-input-index publish outcomes.
pub(crate) type Outcomes = BTreeMap<usize, Result<(), FaucetError>>;

/// Hold back the messages whose ordering key already failed in an earlier
/// chunk: they are reported failed without being published, so none reaches
/// the topic ahead of the failed one (#862 M-083). Pure.
pub(crate) fn hold_failed_keys(
    chunk: Vec<(usize, Prepared)>,
    failed_keys: &HashSet<String>,
) -> (Vec<(usize, Prepared)>, Outcomes) {
    let mut send = Vec::with_capacity(chunk.len());
    let mut held = BTreeMap::new();
    for (index, p) in chunk {
        if !p.ordering_key.is_empty() && failed_keys.contains(&p.ordering_key) {
            held.insert(
                index,
                Err(FaucetError::Sink(format!(
                    "pubsub: not published — an earlier message with ordering key '{}' \
                     failed; re-send it with that message to keep the key's order",
                    p.ordering_key
                ))),
            );
        } else {
            send.push((index, p));
        }
    }
    (send, held)
}

/// Merge encode failures + publish outcomes into input-ordered per-row
/// results. Pure.
pub(crate) fn assemble_row_outcomes(
    len: usize,
    mut encode_failures: BTreeMap<usize, FaucetError>,
    mut shipped: BTreeMap<usize, Result<(), FaucetError>>,
) -> Vec<RowOutcome> {
    (0..len)
        .map(|i| {
            if let Some(err) = encode_failures.remove(&i) {
                Err(err)
            } else {
                shipped.remove(&i).unwrap_or(Ok(()))
            }
        })
        .collect()
}

impl PubsubSink {
    /// Create a new Pub/Sub sink. Validates the config, builds the client, and
    /// opens a reusable publisher. Ordered delivery is driven per-message: when
    /// an `ordering_key` strategy is configured, `encode` stamps each message's
    /// ordering key and the publisher sequences same-key messages automatically
    /// (the `gcloud-pubsub` publisher has no client-level ordering toggle).
    pub async fn new(config: PubsubSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = faucet_common_pubsub::build_client(&config.connection).await?;
        let publisher = client
            .topic(&config.topic)
            .new_publisher(Some(publisher_config(&config)));
        Ok(Self {
            inner: DriverSink::new(MessageSinkDriver::new(PubsubDriver {
                config,
                client,
                publisher,
                held: Mutex::new(HeldKeys::default()),
            })),
        })
    }
}

#[faucet_core::async_trait]
impl faucet_core::Sink for PubsubSink {
    faucet_core::forward_sink!(inner);
}

/// Bytes, ordering key and attributes of a message, back from
/// [`PubsubDriver::encode`]'s [`OutboundMessage`].
/// The destination of a keyed record `encode` could not build; its payload
/// is the error text.
const ENCODE_FAILED: &str = "\0faucet-encode-failed";

/// The group's sendable messages, and a failure for every keyed record that
/// could not be encoded and for each later message of that ordering key.
fn split_encode_failures(
    group: Vec<OutboundMessage>,
    held: &HashSet<String>,
) -> (Vec<(usize, Prepared)>, BTreeMap<usize, FaucetError>) {
    let mut failed_keys: HashSet<String> = held.clone();
    let mut failures = BTreeMap::new();
    let mut send = Vec::with_capacity(group.len());
    for (i, m) in group.into_iter().enumerate() {
        if m.destination == ENCODE_FAILED {
            let key = m
                .key
                .as_ref()
                .map(|k| String::from_utf8_lossy(k).into_owned());
            failed_keys.extend(key);
            let msg = String::from_utf8_lossy(&m.payload).into_owned();
            failures.insert(i, FaucetError::Sink(msg));
            continue;
        }
        let (mut keep, held) = hold_failed_keys(vec![(i, prepared_from(m))], &failed_keys);
        for (i, r) in held {
            if let Err(e) = r {
                failures.insert(i, e);
            }
        }
        send.append(&mut keep);
    }
    (send, failures)
}

fn prepared_from(m: OutboundMessage) -> Prepared {
    Prepared {
        data: m.payload,
        attributes: m.headers.into_iter().collect(),
        ordering_key: m
            .key
            .map(|k| String::from_utf8_lossy(&k).into_owned())
            .unwrap_or_default(),
    }
}

impl PubsubDriver {
    /// Publish one chunk of prepared records concurrently, returning per-index
    /// outcomes.
    async fn publish_chunk(
        &self,
        calls: &CallSlot,
        chunk: Vec<(usize, Prepared)>,
    ) -> BTreeMap<usize, Result<(), FaucetError>> {
        use futures::StreamExt;
        // Enqueue every message; the publisher bundles them internally.
        use faucet_core::CallExt as _;
        let calls = calls.get();
        let mut awaiters = Vec::with_capacity(chunk.len());
        let mut keys: BTreeMap<usize, String> = BTreeMap::new();
        let mut outcomes = BTreeMap::new();
        for (index, p) in chunk {
            if !p.ordering_key.is_empty() {
                keys.insert(index, p.ordering_key.clone());
            }
            let msg = PubsubMessage {
                data: p.data,
                attributes: p.attributes,
                ordering_key: p.ordering_key,
                ..Default::default()
            };
            match self
                .publisher
                .publish(msg)
                .within_ctx(&calls, "publish")
                .await
            {
                Ok(awaiter) => awaiters.push((index, awaiter)),
                Err(spent) => {
                    outcomes.insert(index, Err(spent));
                }
            }
        }
        let calls = &calls;
        let mut stream =
            futures::stream::iter(awaiters.into_iter().map(|(index, awaiter)| async move {
                // Bounded: a dropped connection must fail the row, not hang
                // the run (#789 MSG-60).
                let confirmed = tokio::time::timeout(PUBLISH_TIMEOUT, awaiter.get())
                    .within_ctx(calls, "publish")
                    .await;
                let result = match confirmed {
                    Err(spent) => Err(spent),
                    Ok(timed) => confirm_outcome(timed),
                };
                (index, result)
            }))
            .buffer_unordered(self.config.concurrency);
        while let Some((index, result)) = stream.next().await {
            outcomes.insert(index, result);
        }
        fail_after_key_failure(&keys, &mut outcomes);
        outcomes
    }

    /// Publish all prepared records in chunks of at most `batch_size`
    /// messages and [`MAX_CHUNK_BYTES`], merging outcomes. Once a message with
    /// an ordering key fails, later messages with that key are not published.
    async fn publish_all(
        &self,
        calls: &CallSlot,
        prepared: Vec<(usize, Prepared)>,
        held: &HashSet<String>,
    ) -> BTreeMap<usize, Result<(), FaucetError>> {
        let mut merged = BTreeMap::new();
        let mut failed_keys: HashSet<String> = held.clone();
        for chunk in chunk_prepared(prepared, self.config.batch_size, MAX_CHUNK_BYTES) {
            let (send, held) = hold_failed_keys(chunk, &failed_keys);
            merged.extend(held);
            if send.is_empty() {
                continue;
            }
            let keys: BTreeMap<usize, String> = send
                .iter()
                .filter(|(_, p)| !p.ordering_key.is_empty())
                .map(|(i, p)| (*i, p.ordering_key.clone()))
                .collect();
            let outcomes = self.publish_chunk(calls, send).await;
            // The publisher bundles messages itself; one page is one round trip.
            calls.record("publish");
            for (index, outcome) in &outcomes {
                if outcome.is_err()
                    && let Some(key) = keys.get(index)
                {
                    failed_keys.insert(key.clone());
                }
            }
            merged.extend(outcomes);
        }
        merged
    }
}

#[faucet_core::async_trait]
impl MessageDriver for PubsubDriver {
    fn connector_name(&self) -> &'static str {
        "pubsub"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(PubsubSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "pubsub://{}/topics/{}",
            self.config
                .connection
                .project_id
                .as_deref()
                .unwrap_or("default"),
            self.config.topic
        )
    }

    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new()
            .without_timeout()
            .without_retry()
            .with_roundtrip_metering(false)
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    /// A record with a bad payload, an unresolvable ordering key or malformed
    /// attributes fails alone.
    /// A keyed record that cannot be encoded still carries its ordering key
    /// to `publish`, which fails it and holds back the key's later messages.
    fn encode(&self, record: &Value) -> Result<OutboundMessage, FaucetError> {
        let p = match prepare(
            record,
            self.config.value_format,
            &self.config.ordering_key,
            self.config.attributes_field.as_deref(),
        ) {
            Ok(p) => p,
            Err(e) => {
                let key = crate::encode::derive_ordering_key(record, &self.config.ordering_key)
                    .ok()
                    .flatten()
                    .filter(|k| !k.is_empty());
                return match key {
                    Some(key) => Ok(OutboundMessage::new(
                        ENCODE_FAILED,
                        e.to_string().into_bytes(),
                    )
                    .with_key(key.into_bytes())),
                    None => Err(e),
                };
            }
        };
        let mut m = OutboundMessage::new(self.config.topic.clone(), p.data);
        if !p.ordering_key.is_empty() {
            m = m.with_key(p.ordering_key.into_bytes());
        }
        for (k, v) in p.attributes {
            m = m.with_header(k, v);
        }
        Ok(m)
    }

    /// `publish` awaits every confirmation through the slot itself.
    fn publish_is_one_call(&self) -> bool {
        false
    }

    /// The page's messages in chunks of at most `batch_size` messages and
    /// [`MAX_CHUNK_BYTES`]; per-message outcomes, with the later messages of
    /// a failed ordering key failed or held back.
    async fn publish(
        &self,
        calls: &CallSlot,
        group: Vec<OutboundMessage>,
    ) -> Result<Vec<RowOutcome>, FaucetError> {
        let n = group.len();
        let keep = self.config.hold_failed_ordering_keys;
        let held = if keep {
            self.held
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .snapshot()
        } else {
            HashSet::new()
        };
        // Each row's ordering key and whether it could not be encoded, for the
        // hold set below.
        let row_keys: Vec<(Option<String>, bool)> = group
            .iter()
            .map(|m| {
                (
                    m.key
                        .as_ref()
                        .map(|k| String::from_utf8_lossy(k).into_owned())
                        .filter(|k| !k.is_empty()),
                    m.destination == ENCODE_FAILED,
                )
            })
            .collect();
        if keep {
            let held_now = self.held.lock().unwrap_or_else(|p| p.into_inner()).len();
            refuse_when_full(held_now, MAX_HELD_KEYS, &row_keys, &held)?;
        }
        let (prepared, failures) = split_encode_failures(group, &held);
        let shipped = self.publish_all(calls, prepared, &held).await;
        let outcomes = assemble_row_outcomes(n, failures, shipped);
        let mut held_rows = 0usize;
        let mut failed_keys: Vec<(String, &'static str)> = Vec::new();
        for (outcome, (key, encode_failed)) in outcomes.iter().zip(&row_keys) {
            let (Err(_), Some(key)) = (outcome, key) else {
                continue;
            };
            if held.contains(key) {
                held_rows += 1;
                metrics::counter!(
                    "faucet_sink_held_total",
                    "connector" => "pubsub",
                    "reason" => if *encode_failed { "encode" } else { "publish" }
                )
                .increment(1);
            } else {
                failed_keys.push((
                    key.clone(),
                    if *encode_failed { "encode" } else { "publish" },
                ));
            }
        }
        if keep {
            let reasons: BTreeMap<String, &'static str> = failed_keys.iter().cloned().collect();
            hold_failed(&self.held, &self.config.topic, &reasons, MAX_HELD_KEYS);
        }
        if held_rows > 0 {
            tracing::warn!(
                topic = %self.config.topic,
                rows = held_rows,
                "pubsub: {held_rows} message(s) of this page were not published because their \
                 ordering key failed earlier"
            );
        }
        let delivered = outcomes.iter().filter(|o| o.is_ok()).count();
        tracing::info!(
            topic = %self.config.topic,
            records = delivered,
            "pubsub sink write complete"
        );
        Ok(outcomes)
    }

    fn page_error(&self, offered: usize, failed: &[(usize, FaucetError)]) -> Option<FaucetError> {
        let first = failed
            .first()
            .map(|(_, e)| e.to_string())
            .unwrap_or_default();
        Some(FaucetError::Sink(format!(
            "pubsub: {} of {offered} record(s) failed to publish (first: {first})",
            failed.len()
        )))
    }

    /// Side-effect-free probe: confirm the topic exists (no messages written).
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::CheckContext,
    ) -> Result<faucet_core::CheckReport, FaucetError> {
        use faucet_core::{CheckReport, Probe};
        let start = std::time::Instant::now();
        let topic = self.client.topic(&self.config.topic);
        let fut = faucet_core::CallExt::within(topic.exists(None), calls, "exists");
        let probe = match tokio::time::timeout(ctx.timeout, fut).await {
            Err(_) => Probe::fail("topic_exists", start.elapsed(), "timed out"),
            Ok(Err(e)) => Probe::fail("topic_exists", start.elapsed(), e.to_string()),
            Ok(Ok(Ok(true))) => Probe::pass("topic_exists", start.elapsed()),
            Ok(Ok(Ok(false))) => Probe::fail(
                "topic_exists",
                start.elapsed(),
                format!("topic '{}' does not exist", self.config.topic),
            ),
            Ok(Ok(Err(e))) => Probe::fail("topic_exists", start.elapsed(), e.to_string()),
        };
        Ok(CheckReport::single(probe))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{OrderingKey, ValueFormat};
    use serde_json::json;

    #[test]
    fn publisher_is_sized_from_batch_size_and_concurrency() {
        let mut cfg = PubsubSinkConfig::new("t");
        cfg.batch_size = 500;
        cfg.concurrency = 8;
        let p = publisher_config(&cfg);
        assert_eq!((p.bundle_size, p.workers), (500, 8));
    }

    fn prepared(data: usize, key: &str) -> Prepared {
        Prepared {
            data: vec![b'x'; data],
            attributes: [("a".to_string(), "bc".to_string())].into(),
            ordering_key: key.into(),
        }
    }

    #[test]
    fn chunks_are_cut_by_count_and_by_bytes() {
        assert_eq!(message_bytes(&prepared(10, "kk")), 15);
        let items: Vec<(usize, Prepared)> = (0..5).map(|i| (i, prepared(10, ""))).collect();
        let sizes = |c: &Vec<Vec<(usize, Prepared)>>| c.iter().map(Vec::len).collect::<Vec<_>>();
        assert_eq!(
            sizes(&chunk_prepared(items.clone(), 2, 1_000)),
            vec![2, 2, 1]
        );
        assert_eq!(
            sizes(&chunk_prepared(items.clone(), 100, 30)),
            vec![2, 2, 1]
        );
        assert_eq!(sizes(&chunk_prepared(items, 0, 1_000)), vec![1, 1, 1, 1, 1]);
        let big = vec![(0, prepared(100, "")), (1, prepared(1, ""))];
        let chunks = chunk_prepared(big, 10, 50);
        assert_eq!(sizes(&chunks), vec![1, 1]);
        assert_eq!(chunks[1][0].0, 1);
        assert!(chunk_prepared(Vec::new(), 10, 50).is_empty());
    }

    #[test]
    fn an_unencodable_keyed_record_holds_back_only_its_later_key_messages() {
        let ok =
            |key: &str| OutboundMessage::new("t", b"x".to_vec()).with_key(key.as_bytes().to_vec());
        let bad = |key: &str| {
            OutboundMessage::new(ENCODE_FAILED, b"pubsub: bad".to_vec())
                .with_key(key.as_bytes().to_vec())
        };
        let (send, failures) = split_encode_failures(
            vec![ok("a"), bad("a"), ok("b"), ok("a"), ok("")],
            &HashSet::new(),
        );
        assert_eq!(
            send.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            vec![0, 2, 4]
        );
        assert!(failures[&1].to_string().contains("pubsub: bad"));
        assert!(failures[&3].to_string().contains("ordering key 'a'"));
        assert_eq!(failures.len(), 2);
    }

    #[test]
    fn messages_of_a_failed_key_are_held_back() {
        let failed: HashSet<String> = ["a".to_string()].into();
        let chunk = vec![
            (0, prepared(1, "a")),
            (1, prepared(1, "b")),
            (2, prepared(1, "")),
        ];
        let (send, held) = hold_failed_keys(chunk, &failed);
        assert_eq!(send.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![1, 2]);
        let err = held[&0].as_ref().unwrap_err().to_string();
        assert!(
            err.contains("not published") && err.contains("'a'"),
            "{err}"
        );
        assert_eq!(held.len(), 1);
    }

    #[test]
    fn a_key_failure_fails_the_later_rows_of_that_key_only() {
        let keys: BTreeMap<usize, String> = [(0, "a"), (1, "a"), (2, "b"), (3, "a"), (4, "b")]
            .into_iter()
            .map(|(i, k)| (i, k.to_string()))
            .collect();
        let mut outcomes: BTreeMap<usize, Result<(), FaucetError>> =
            (0..6).map(|i| (i, Ok(()))).collect();
        outcomes.insert(1, Err(FaucetError::Sink("rejected".into())));
        fail_after_key_failure(&keys, &mut outcomes);
        assert!(outcomes[&0].is_ok(), "earlier same-key row is unaffected");
        assert!(outcomes[&1].is_err());
        assert!(
            outcomes[&3]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("'a'")
        );
        assert!(outcomes[&2].is_ok() && outcomes[&4].is_ok() && outcomes[&5].is_ok());
    }

    #[test]
    fn encode_records_partitions_failures_by_index() {
        let mut cfg = PubsubSinkConfig::new("orders");
        cfg.ordering_key = OrderingKey::Field { name: "id".into() };
        let records = vec![
            json!({"id": "a", "v": 1}), // ok
            json!({"v": 2}),            // no ordering-key field
            json!({"id": "c", "v": 3}), // ok
        ];
        let (prepared, failures) = encode_records(&records, &cfg);
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0].0, 0);
        assert_eq!(prepared[1].0, 2);
        assert_eq!(failures.len(), 1);
        assert!(failures[&1].to_string().contains("id"), "{}", failures[&1]);
    }

    #[test]
    fn encode_records_string_format_failure_is_per_record() {
        let mut cfg = PubsubSinkConfig::new("orders");
        cfg.value_format = ValueFormat::String;
        let (prepared, failures) = encode_records(&[json!({"not": "a string"}), json!("ok")], &cfg);
        assert_eq!(prepared.len(), 1, "only the string record encodes");
        assert_eq!(prepared[0].0, 1);
        assert_eq!(failures.len(), 1);
        assert!(failures.contains_key(&0));
    }

    #[test]
    fn assemble_row_outcomes_interleaves_encode_and_publish_results() {
        let mut encode_failures = BTreeMap::new();
        encode_failures.insert(1usize, FaucetError::Sink("bad encode".into()));
        let mut shipped = BTreeMap::new();
        shipped.insert(0usize, Ok(()));
        shipped.insert(2usize, Err(FaucetError::Sink("publish rejected".into())));
        // index 3 absent from both → defaults to Ok

        let outcomes = assemble_row_outcomes(4, encode_failures, shipped);
        assert_eq!(outcomes.len(), 4);
        assert!(outcomes[0].is_ok());
        assert!(
            outcomes[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("bad encode")
        );
        assert!(
            outcomes[2]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("publish rejected")
        );
        assert!(outcomes[3].is_ok());
    }

    #[test]
    fn config_schema_exposes_fields() {
        let schema = serde_json::to_value(faucet_core::schema_for!(PubsubSinkConfig)).unwrap();
        assert!(schema["properties"]["topic"].is_object());
        assert!(schema["properties"]["ordering_key"].is_object());
    }

    #[tokio::test]
    async fn new_rejects_invalid_config() {
        // Validation runs before any client build → offline config error.
        let mut cfg = PubsubSinkConfig::new("orders");
        cfg.batch_size = 0;
        // `PubsubSink` holds a non-`Debug` SDK publisher, so `unwrap_err` (which
        // needs the `Ok` type to be `Debug`) is unavailable — match instead.
        let err = match PubsubSink::new(cfg).await {
            Ok(_) => panic!("expected a config error for batch_size = 0"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("batch_size"), "{err}");
    }

    #[test]
    fn publisher_config_retries_only_pre_action_codes_with_take_three() {
        use gcloud_gax::grpc::Code;
        let cfg = publisher_config(&PubsubSinkConfig::new("t"));
        let retry = cfg.retry_setting.expect("an explicit retry setting");
        assert_eq!(retry.take, 3);
        assert_eq!(
            retry.codes,
            vec![Code::ResourceExhausted, Code::Unavailable]
        );
    }

    #[tokio::test]
    async fn confirm_outcome_maps_elapsed_to_a_typed_timeout() {
        let elapsed = tokio::time::timeout(
            std::time::Duration::from_millis(1),
            std::future::pending::<Result<String, String>>(),
        )
        .await;
        assert!(elapsed.is_err());
        assert!(matches!(
            confirm_outcome(elapsed),
            Err(FaucetError::Timeout { operation, .. }) if operation == "pubsub publish"
        ));
        assert!(confirm_outcome::<String>(Ok(Ok("id".into()))).is_ok());
        let failed = confirm_outcome(Ok(Err("rejected".to_string()))).unwrap_err();
        assert!(
            failed.to_string().contains("publish failed: rejected"),
            "{failed}"
        );
    }

    #[test]
    fn a_failed_key_stays_held_across_calls() {
        let mut held = HeldKeys::default();
        let added = held
            .note_failures(["a".to_string(), "b".to_string()], 10)
            .unwrap();
        assert_eq!(added.len(), 2);
        // Noting the same key again adds nothing.
        assert!(
            held.note_failures(["a".to_string()], 10)
                .unwrap()
                .is_empty()
        );
        assert!(held.snapshot().contains("a") && held.snapshot().contains("b"));
        // A held key holds back a later call's messages.
        let (send, failures) = split_encode_failures(
            vec![
                OutboundMessage::new("t", b"x".to_vec()).with_key(b"a".to_vec()),
                OutboundMessage::new("t", b"x".to_vec()).with_key(b"c".to_vec()),
            ],
            &held.snapshot(),
        );
        assert_eq!(send.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![1]);
        assert!(failures[&0].to_string().contains("ordering key 'a'"));
    }

    #[test]
    fn unkeyed_messages_are_never_held() {
        let mut held = HeldKeys::default();
        assert!(held.note_failures([String::new()], 10).unwrap().is_empty());
        assert!(held.snapshot().is_empty());
    }

    #[test]
    fn a_full_held_set_refuses_a_page_with_new_keys_before_it_is_published() {
        let held: HashSet<String> = ["a".to_string(), "b".to_string()].into();
        let rows = |k: &str| vec![(Some(k.to_string()), false), (None, false)];
        let err = refuse_when_full(2, 2, &rows("c"), &held).unwrap_err();
        assert!(err.to_string().contains("before publishing"), "{err}");
        // A page of held keys (or unkeyed rows) is fine, and so is room.
        refuse_when_full(2, 2, &rows("a"), &held).unwrap();
        refuse_when_full(1, 2, &rows("c"), &held).unwrap();
    }

    /// The page was published: an overflow never turns into an error.
    #[test]
    fn an_overflow_while_holding_keeps_every_outcome() {
        let held = Mutex::new(HeldKeys::default());
        held.lock()
            .unwrap()
            .note_failures(["a".to_string()], 2)
            .unwrap();
        let reasons: BTreeMap<String, &'static str> =
            [("b".to_string(), "publish"), ("c".to_string(), "publish")].into();
        hold_failed(&held, "t", &reasons, 2);
        let now = held.lock().unwrap();
        assert_eq!(now.len(), 2, "held up to the cap and no further");
        assert!(now.snapshot().contains("a") && now.snapshot().contains("b"));
    }

    #[test]
    fn the_set_is_capped() {
        let mut held = HeldKeys::default();
        held.note_failures(["a".to_string(), "b".to_string()], 2)
            .unwrap();
        let err = held
            .note_failures(["c".to_string()], 2)
            .unwrap_err()
            .to_string();
        assert!(err.contains("more than 2 ordering keys"), "{err}");
        // Keys already held do not count against the cap again.
        assert!(held.note_failures(["a".to_string()], 2).unwrap().is_empty());
    }
}
