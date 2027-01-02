//! Exactly-once delivery support for the Kafka sink.
//!
//! Implements the watermark mechanics behind the `Sink` idempotency hooks: a
//! transactional producer commits each page's records plus a commit-token
//! record into a compacted side-topic in one Kafka transaction, and the token
//! is read back on resume. See
//! `docs/superpowers/specs/2026-06-18-kafka-sink-exactly-once-design.md`.

use crate::config::KafkaSinkConfig;
use faucet_core::FaucetError;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::producer::{FutureProducer, Producer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use std::time::Duration;

/// Build the shared connection `ClientConfig` (brokers + auth) reused by the
/// producer, the transactional producer, the admin client, and the
/// token-reader consumer.
///
/// The `extra_client_config` entries that describe how to **connect**
/// ([`faucet_common_kafka::is_connection_key`]: `security.*`, `sasl.*`, `ssl.*`
/// …) are layered on top of the typed auth, so auth that only
/// `extra_client_config` can express (Kerberos, OAUTHBEARER) reaches the
/// side-topic clients exactly as it reaches the producer. Producer tuning
/// (compression, buffering, idempotence) stays off them: applying it would
/// make consumer and admin clients warn about properties they ignore. Such an
/// entry is reported once per process at WARN so it is not silently dropped
/// (called where the side-topic clients are built, so a sink that never builds
/// one, an at-least-once sink, is never told about clients it does not have).
pub(crate) fn client_config_base(config: &KafkaSinkConfig) -> Result<ClientConfig, FaucetError> {
    base_config(config, true)
}

/// [`client_config_base`]; `warn` reports the entries not layered on.
fn base_config(config: &KafkaSinkConfig, warn: bool) -> Result<ClientConfig, FaucetError> {
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", &config.brokers);
    config.auth.apply(&mut cfg)?;
    let mut judged = cfg.clone();
    let mut not_layered = Vec::new();
    for (k, v) in &config.extra_client_config {
        judged.set(k, v);
        if faucet_common_kafka::is_connection_key(k) {
            cfg.set(k, v);
        } else if warn {
            not_layered.push(k);
        }
    }
    faucet_common_kafka::check_client_config(&judged)?;
    // Reported only once the whole config validated: a key a tenant made up
    // in a config that is then refused is never remembered.
    for k in not_layered {
        warn_not_layered(&config.brokers, k);
    }
    Ok(cfg)
}

#[cfg(test)]
fn was_warned_not_layered(brokers: &str, key: &str) -> bool {
    not_layered_seen()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .is_some_and(|seen| {
            seen.contains(&format!("{brokers}|{}", key.trim().to_ascii_lowercase()))
        })
}

/// Most distinct (brokers, key) pairs remembered for the warn-once.
const NOT_LAYERED_CAP: usize = 1_024;

/// Record an entry; `true` only when it is new and within the cap. Bounded:
/// past the cap nothing more is remembered or reported, so caller-chosen keys
/// cannot grow the set without limit.
fn remember_not_layered(seen: &mut std::collections::HashSet<String>, entry: String) -> bool {
    if seen.len() >= NOT_LAYERED_CAP && !seen.contains(&entry) {
        return false;
    }
    seen.insert(entry)
}

fn not_layered_seen() -> &'static std::sync::Mutex<Option<std::collections::HashSet<String>>> {
    static SEEN: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
        std::sync::Mutex::new(None);
    &SEEN
}

/// Say once per (brokers, key) that an `extra_client_config` entry is applied
/// to the producer only and not to the commit-token side-topic clients.
fn warn_not_layered(brokers: &str, key: &str) {
    let first = {
        let mut guard = not_layered_seen().lock().unwrap_or_else(|p| p.into_inner());
        let seen = guard.get_or_insert_with(Default::default);
        remember_not_layered(
            seen,
            format!("{brokers}|{}", key.trim().to_ascii_lowercase()),
        )
    };
    if first {
        tracing::warn!(
            key = key.trim(),
            "kafka sink: extra_client_config.{} is applied to the producer only, not to the \
             exactly-once side-topic admin/consumer clients (it is not a connection setting); \
             if it is one, report the key so it can be classified",
            key.trim()
        );
    }
}

/// Full producer `ClientConfig`: the connection base plus producer tuning
/// (`acks`, idempotence, compression, linger, message timeout, buffer cap) and
/// the user's `extra_client_config` overrides (applied last so they win). Used
/// by both the at-least-once producer and the transactional producer; the
/// latter then force-sets the transactional invariants on top.
pub(crate) fn producer_client_config(
    config: &KafkaSinkConfig,
) -> Result<ClientConfig, FaucetError> {
    // No side-topic client is built from this config, so nothing is reported
    // as missing from one here.
    let mut cfg = base_config(config, false)?;
    cfg.set("acks", config.acks.as_str());
    cfg.set(
        "enable.idempotence",
        if config.idempotent { "true" } else { "false" },
    );
    cfg.set("compression.type", config.compression.as_str());
    cfg.set("linger.ms", config.linger.as_millis().to_string());
    cfg.set(
        "message.timeout.ms",
        config.message_timeout.as_millis().to_string(),
    );
    if config.batch_size > 0 {
        cfg.set(
            "queue.buffering.max.messages",
            config.batch_size.to_string(),
        );
    }
    for (k, v) in &config.extra_client_config {
        cfg.set(k, v);
    }
    Ok(cfg)
}

/// Auto-create the compacted commit-token side-topic if it does not exist.
/// Idempotent: an "already exists" result is treated as success.
///
/// The topic's metadata is read first and creation is attempted only when it
/// is absent, so a least-privilege principal without `CREATE` can use a
/// pre-created side-topic (#789 MSG-57).
pub(crate) async fn ensure_commit_topic(
    config: &KafkaSinkConfig,
    base: &ClientConfig,
) -> Result<(), FaucetError> {
    let eo = config.exactly_once_spec();
    if commit_topic_exists(base, &eo.commit_token_topic, config.message_timeout).await? {
        return Ok(());
    }
    let admin: AdminClient<DefaultClientContext> = base
        .create()
        .map_err(|e| FaucetError::Sink(format!("kafka admin client init: {e}")))?;
    let topic = NewTopic::new(
        &eo.commit_token_topic,
        eo.commit_token_topic_partitions,
        TopicReplication::Fixed(eo.commit_token_topic_replication),
    )
    .set("cleanup.policy", "compact");
    let results = admin
        .create_topics([&topic], &AdminOptions::new())
        .await
        .map_err(|e| FaucetError::Sink(format!("kafka create_topics request: {e}")))?;
    for r in results {
        match r {
            Ok(_) => {}
            Err((_t, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((t, code)) => {
                return Err(FaucetError::Sink(format!(
                    "kafka create commit-token topic '{t}': {code:?}"
                )));
            }
        }
    }
    Ok(())
}

/// Whether `topic` exists on the cluster, read from broker metadata with a
/// consumer that never auto-creates topics.
async fn commit_topic_exists(
    base: &ClientConfig,
    topic: &str,
    timeout: Duration,
) -> Result<bool, FaucetError> {
    let mut cfg = base.clone();
    cfg.set("allow.auto.create.topics", "false");
    let topic = topic.to_string();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = cfg
            .create()
            .map_err(|e| FaucetError::Sink(format!("kafka metadata client init: {e}")))?;
        let metadata = consumer
            .fetch_metadata(Some(&topic), timeout)
            .map_err(|e| FaucetError::Sink(format!("kafka commit-topic metadata: {e}")))?;
        Ok(metadata
            .topics()
            .iter()
            .any(|t| t.name() == topic && t.error().is_none() && !t.partitions().is_empty()))
    })
    .await
    .map_err(|e| FaucetError::Sink(format!("kafka metadata task: {e}")))?
}

/// Read the latest committed token for `scope` from the compacted side-topic.
/// Returns `None` when the topic is empty or has no token for the scope.
///
/// Builds a short-lived, non-committing consumer, assigns every side-topic
/// partition from the beginning, and drains up to each partition's high
/// watermark, folding each record into a running max and discarding it. Memory
/// is O(1) in the side-topic size, so a large or non-compacted topic cannot
/// blow up the startup read. Called once per run (at startup).
pub(crate) async fn read_last_token(
    config: &KafkaSinkConfig,
    base: &ClientConfig,
    keys: Vec<TokenKey>,
) -> Result<Option<String>, FaucetError> {
    let mut cfg = base.clone();
    cfg.set("group.id", "faucet-commit-token-reader");
    cfg.set("enable.auto.commit", "false");
    cfg.set("auto.offset.reset", "earliest");
    // The side-topic is written by a transactional producer, so we must only
    // read committed records — `read_committed` also makes `fetch_watermarks`
    // return the Last Stable Offset, keeping the drain target consistent with
    // what `poll` delivers. librdkafka defaults to this, but it is load-bearing
    // for exactly-once correctness, so pin it explicitly.
    cfg.set("isolation.level", "read_committed");
    let topic = config.exactly_once_spec().commit_token_topic;
    let timeout = config.message_timeout;

    tokio::task::spawn_blocking(move || read_last_token_blocking(&cfg, &topic, &keys, timeout))
        .await
        .map_err(|e| FaucetError::Sink(format!("kafka token read task: {e}")))?
}

/// Legacy transactional ids already fenced by this process, keyed
/// `"{brokers}|{id}"`. An id is inserted only after its fence attempt finished,
/// success or warning (#1168 N4).
static FENCED: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
    std::sync::Mutex::new(None);

/// Whether this process has already fenced `key`.
pub(crate) fn fence_already_done(key: &str) -> bool {
    FENCED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .is_some_and(|set| set.contains(key))
}

/// Record that the fence for `key` has been attempted.
pub(crate) fn mark_fence_done(key: String) {
    FENCED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_or_insert_with(Default::default)
        .insert(key);
}

/// One side-topic record key to read a token under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TokenKey {
    /// The exact record key.
    pub key: String,
    /// Skip a token whose embedded bookmark names its source (a topic, stream,
    /// consumer ...): the key is the unqualified dotted spelling, which a
    /// different destination of another pipeline can share, and the sink has no
    /// way to tell whose source the bookmark names (#1168 R125).
    pub skip_identity: bool,
}

impl TokenKey {
    pub(crate) fn plain(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            skip_identity: false,
        }
    }
}

/// The side-topic key a scope's commit token is written under. With an explicit
/// `transactional_id_prefix` it is `"{prefix}\u{1e}{scope}"` (the record
/// separator cannot occur in a validated prefix, so two `(prefix, scope)` pairs
/// never share a key: `("a", "b.c")` and `("a.b", "c")` used to collide as
/// `a.b.c`), so two environments that share pipeline/row names on one cluster
/// never read each other's watermark; without one it stays the bare scope.
pub(crate) fn token_key(prefix: Option<&str>, scope: &str) -> String {
    match prefix {
        Some(p) => format!("{p}\u{1e}{scope}"),
        None => scope.to_string(),
    }
}

/// The record keys an earlier release wrote this scope's token under, read when
/// resuming so an upgrade does not lose its watermark. `scope` is the raw
/// (unqualified) scope, `qualified` the destination-qualified one.
///
/// Without a prefix the only earlier spelling is the bare scope. With a prefix:
/// - A: `"{prefix}.{scope}"`, before the destination qualified the key;
/// - B: `"{prefix}.{qualified}"`, the spelling just before the injective key;
/// - C: the bare scope, when `migrate_unprefixed_token` is on.
pub(crate) fn legacy_token_keys(
    prefix: Option<&str>,
    migrate_unprefixed: bool,
    scope: &str,
    qualified: &str,
) -> Vec<TokenKey> {
    let Some(p) = prefix else {
        return vec![TokenKey::plain(scope)];
    };
    let mut keys = vec![
        TokenKey {
            key: format!("{p}.{scope}"),
            skip_identity: true,
        },
        TokenKey::plain(format!("{p}.{qualified}")),
    ];
    if migrate_unprefixed {
        keys.push(TokenKey::plain(scope));
    }
    keys
}

/// Whether a bookmark names the source it was read from. Pure.
///
/// A token's bookmark that carries a topic, stream, consumer, queue, slot,
/// collection, table or bucket belongs to one source; a bookmark made only of
/// positions (an LSN, a binlog file and offset) does not.
pub(crate) fn bookmark_carries_identity(bookmark: &serde_json::Value) -> bool {
    const IDENTITY_KEYS: &[&str] = &[
        "t",
        "topic",
        "topics",
        "stream",
        "stream_name",
        "consumer",
        "queue",
        "slot",
        "collection",
        "table",
        "bucket",
    ];
    match bookmark {
        serde_json::Value::Object(map) => map
            .iter()
            .any(|(k, v)| IDENTITY_KEYS.contains(&k.as_str()) || bookmark_carries_identity(v)),
        serde_json::Value::Array(items) => items.iter().any(bookmark_carries_identity),
        _ => false,
    }
}

/// How long the token reader waits for transactions that were open on the
/// side-topic when it started to finish. Another scope's open (or zombie)
/// transaction holds the Last Stable Offset below this scope's newer tokens
/// until it commits, aborts or times out (`transaction.timeout.ms`, at least
/// 60 s for faucet's producers).
pub(crate) fn stable_wait(timeout: Duration) -> Duration {
    timeout.max(Duration::from_secs(60)) + Duration::from_secs(10)
}

/// Whether every partition's committed (LSO) high watermark has reached the
/// log end measured when the read began.
pub(crate) fn offsets_stable(committed_high: &[i64], log_end: &[i64]) -> bool {
    committed_high.iter().zip(log_end).all(|(c, e)| c >= e)
}

/// Wait until the Last Stable Offset of every side-topic partition reaches the
/// log end offset observed now, then return each partition's `(low, LSO)`.
///
/// Under `read_committed` the reader only sees records below the LSO, and an
/// open transaction from another scope sharing the side-topic holds it there:
/// reading at that point returns an older token for this scope and the resume
/// rewrites a committed page (#789 MSG-73). Transactions opened after the
/// snapshot do not extend the wait.
#[allow(clippy::disallowed_methods)] // a poll on the blocking pool, bounded by stable_wait(timeout); the caller's call context ends the wait for it
fn wait_for_stable_offsets(
    cfg: &ClientConfig,
    committed: &BaseConsumer,
    topic: &str,
    partitions: &[i32],
    timeout: Duration,
) -> Result<Vec<(i64, i64)>, FaucetError> {
    let mut raw_cfg = cfg.clone();
    raw_cfg.set("isolation.level", "read_uncommitted");
    let raw: BaseConsumer = raw_cfg
        .create()
        .map_err(|e| FaucetError::Sink(format!("kafka token reader init: {e}")))?;
    let mut log_end = Vec::with_capacity(partitions.len());
    for pid in partitions {
        let (_, high) = raw
            .fetch_watermarks(topic, *pid, timeout)
            .map_err(|e| FaucetError::Sink(format!("kafka token reader watermarks: {e}")))?;
        log_end.push(high);
    }
    let deadline = std::time::Instant::now() + stable_wait(timeout);
    loop {
        let mut marks = Vec::with_capacity(partitions.len());
        for pid in partitions {
            marks.push(
                committed
                    .fetch_watermarks(topic, *pid, timeout)
                    .map_err(|e| {
                        FaucetError::Sink(format!("kafka token reader watermarks: {e}"))
                    })?,
            );
        }
        let highs: Vec<i64> = marks.iter().map(|(_, h)| *h).collect();
        if offsets_stable(&highs, &log_end) {
            return Ok(marks);
        }
        if std::time::Instant::now() >= deadline {
            return Err(FaucetError::Sink(format!(
                "kafka token reader: a transaction on side-topic '{topic}' stayed open for \
                 {:?}; refusing to read a possibly-stale commit token",
                stable_wait(timeout)
            )));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn read_last_token_blocking(
    cfg: &ClientConfig,
    topic: &str,
    keys: &[TokenKey],
    timeout: Duration,
) -> Result<Option<String>, FaucetError> {
    let consumer: BaseConsumer = cfg
        .create()
        .map_err(|e| FaucetError::Sink(format!("kafka token reader init: {e}")))?;

    let metadata = consumer
        .fetch_metadata(Some(topic), timeout)
        .map_err(|e| FaucetError::Sink(format!("kafka token reader metadata: {e}")))?;
    let topic_meta = match metadata.topics().iter().find(|t| t.name() == topic) {
        Some(t) if !t.partitions().is_empty() => t,
        _ => return Ok(None),
    };

    let mut tpl = TopicPartitionList::new();
    // (partition_id, high_watermark, is_empty). Under `read_committed`, `high` is
    // the Last Stable Offset — the offset *after* the last committed batch, including
    // any transaction commit/abort control markers — so the drain target is the
    // consumer's fetch *position* reaching `high`, NOT a count of delivered records
    // (a commit marker advances the log offset but is never delivered via `poll`).
    // `is_empty` (low == high) means the
    // partition has no readable records — true on a fresh topic AND on a fully
    // compacted partition whose log-start offset advanced past 0; either way it is
    // already drained and must never block the loop while we wait on a position
    // that will never be reported (nothing is ever fetched there).
    let partitions: Vec<i32> = topic_meta.partitions().iter().map(|p| p.id()).collect();
    let stable = wait_for_stable_offsets(cfg, &consumer, topic, &partitions, timeout)?;
    let mut ends: Vec<(i32, i64, bool)> = Vec::new();
    for (pid, (low, high)) in partitions.iter().zip(stable) {
        ends.push((*pid, high, low >= high));
    }
    for p in topic_meta.partitions() {
        tpl.add_partition_offset(topic, p.id(), Offset::Beginning)
            .map_err(|e| FaucetError::Sink(format!("kafka token reader tpl: {e}")))?;
    }
    consumer
        .assign(&tpl)
        .map_err(|e| FaucetError::Sink(format!("kafka token reader assign: {e}")))?;

    // Per-partition next-fetch position. A partition is drained once its position
    // reaches its high watermark (LSO). The consumer advances its position past a
    // control marker even though no record is delivered, so position — unlike a
    // delivered-record count — converges to `high` exactly. An empty partition has
    // nothing to fetch (no position is ever reported), so it counts as drained
    // outright.
    let position_reached = |consumer: &BaseConsumer, ends: &[(i32, i64, bool)]| -> bool {
        let Ok(pos) = consumer.position() else {
            return false;
        };
        ends.iter().all(|(pid, high, is_empty)| {
            if *is_empty {
                return true;
            }
            match pos
                .find_partition(topic, *pid)
                .and_then(|p| match p.offset() {
                    Offset::Offset(o) => Some(o),
                    _ => None,
                }) {
                Some(o) => o >= *high,
                // Non-empty partition with no fetched position yet ⇒ not drained.
                None => false,
            }
        })
    };

    // Keep only the running max token for `scope` (the FULL token string, so the
    // embedded resume bookmark survives — see `fold_token_for_scope`) and a count
    // of records drained (for the fail-loud message), never the records
    // themselves — so a non-compacted or not-yet-compacted side-topic with an
    // unbounded backlog cannot blow up memory at startup. Each polled record is
    // folded in and discarded.
    let mut found: Vec<Option<String>> = vec![None; keys.len()];
    let mut drained: u64 = 0;
    let mut seen_next: std::collections::HashMap<i32, i64> = std::collections::HashMap::new();
    if position_reached(&consumer, &ends) {
        // Every partition empty (or already at its watermark) — nothing to read.
        return Ok(None);
    }
    loop {
        match consumer.poll(timeout) {
            Some(Ok(msg)) => {
                let key = msg.key().unwrap_or(&[]);
                for (slot, wanted) in found.iter_mut().zip(keys) {
                    *slot = fold_token_for_key(slot.take(), key, msg.payload(), wanted);
                }
                drained += 1;
                let next = seen_next.entry(msg.partition()).or_insert(0);
                *next = (*next).max(msg.offset() + 1);
                // The position check allocates a partition list, so it runs
                // only when a partition could be near its end (trailing
                // commit markers are a few offsets) or now and then. The
                // position decides; this only rations the calls. A skipped
                // call is caught by the next record or the empty-poll arm.
                if (near_end(&seen_next, &ends) || drained.is_multiple_of(256))
                    && position_reached(&consumer, &ends)
                {
                    break;
                }
            }
            Some(Err(e)) => {
                return Err(FaucetError::Sink(format!("kafka token reader poll: {e}")));
            }
            // An empty poll means the broker delivered no record within `timeout`.
            // The consumer's fetch position still advances past control markers on
            // an empty fetch, so re-check it: if every partition has reached its
            // high watermark we are genuinely done (the remaining gap to `high` was
            // a transaction commit marker, which is never delivered). Only if the
            // position has NOT reached the watermark did the broker fail to deliver
            // committed data records in time — returning the max found so far could
            // yield a token *below* the true committed value, making the pipeline
            // re-write already-committed pages and produce duplicates. Fail loudly
            // there rather than silently degrading exactly-once.
            None => {
                if position_reached(&consumer, &ends) {
                    break;
                }
                return Err(FaucetError::Sink(format!(
                    "kafka token reader: drained {drained} record(s) but did not reach the high \
                     watermark on every partition within the {timeout:?} poll timeout — refusing \
                     to return a possibly-stale commit token"
                )));
            }
        }
    }

    Ok(highest_token(found))
}

/// Whether every non-empty partition has delivered a record within a few
/// offsets of its end (the gap left by transaction markers).
fn near_end(seen_next: &std::collections::HashMap<i32, i64>, ends: &[(i32, i64, bool)]) -> bool {
    const MARKER_GAP: i64 = 8;
    ends.iter().all(|(pid, high, is_empty)| {
        *is_empty
            || seen_next
                .get(pid)
                .is_some_and(|n| n.saturating_add(MARKER_GAP) >= *high)
    })
}

/// The token with the highest sequence among those found under each key.
fn highest_token(found: Vec<Option<String>>) -> Option<String> {
    found.into_iter().flatten().reduce(|best, next| {
        let seq = |t: &str| faucet_core::idempotency::parse_token(t).unwrap_or(0);
        if seq(&next) > seq(&best) { next } else { best }
    })
}

/// [`fold_token_for_scope`] for a [`TokenKey`]: a key that skips identity
/// carrying bookmarks ignores a token whose bookmark names its source.
pub(crate) fn fold_token_for_key(
    running: Option<String>,
    key: &[u8],
    value: Option<&[u8]>,
    wanted: &TokenKey,
) -> Option<String> {
    if wanted.skip_identity
        && key == wanted.key.as_bytes()
        && let Some(text) = value.and_then(|v| std::str::from_utf8(v).ok())
        && let Some((_, Some(bookmark))) = faucet_core::idempotency::parse_token_parts(text)
        && bookmark_carries_identity(&bookmark)
    {
        tracing::warn!(
            "kafka: ignoring a commit token under the legacy key {:?}: its bookmark names a \
             source and the key is shared by other destinations, so it cannot be adopted safely \
             (the last page may be delivered again)",
            wanted.key
        );
        return running;
    }
    fold_token_for_scope(running, key, value, &wanted.key)
}

/// Derive the producer `transactional.id` from a stable pipeline scope.
///
/// The result is `"{prefix}.{escaped}"`. `escaped` keeps `[A-Za-z0-9_-]` and
/// writes every other UTF-8 byte as `~HH` (so `~` itself is `~7E` and `.` is
/// `~2E`): the mapping is injective, and since `escaped` never holds a `.`, the
/// id splits at its last `.` into exactly one `(prefix, scope)` pair. Two
/// distinct pipelines can therefore never fence each other by accident, and a
/// restart of the same pipeline-row still derives the same id (so it fences its
/// own zombie). The prefix is validated at config load
/// ([`crate::config::KafkaExactlyOnceSpec`]).
pub(crate) fn derive_transactional_id(prefix: &str, scope: &str) -> String {
    let mut escaped = String::with_capacity(scope.len());
    for byte in scope.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
            escaped.push(byte as char);
        } else {
            escaped.push_str(&format!("~{byte:02X}"));
        }
    }
    format!("{prefix}.{escaped}")
}

/// The `transactional.id` earlier releases derived: every character outside
/// `[A-Za-z0-9._-]` mapped to `_` (many-to-one). Kept only so the new id can
/// fence a producer an old release still runs under it.
pub(crate) fn legacy_transactional_id(prefix: &str, scope: &str) -> String {
    let sanitized: String = scope
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{prefix}.{sanitized}")
}

/// Fold one side-topic record into the running maximum-sequence commit-token
/// **string** for `scope`.
///
/// Returns the updated running max: the record's token string replaces
/// `running` only when its key equals `scope`, its value parses as a commit
/// token, and that token's sequence meets or exceeds the current running
/// sequence. A tombstone (no value), a non-token value, or a record for a
/// different scope leaves `running` unchanged.
///
/// Crucially this keeps the **full** token string — including any
/// `#<bookmark-json>` suffix written by
/// [`faucet_core::idempotency::format_token_with_bookmark`] — so
/// `last_committed_token` can hand the embedded resume bookmark back to the
/// pipeline for sink-anchored exactly-once resume (audit #321 C1; the pre-fix
/// version returned only the parsed `u64`, stripping the bookmark). Comparison
/// is on the parsed sequence; a `>=` keeps the latest record in log order on an
/// equal sequence (the side-topic is keyed by `scope`, so compaction ultimately
/// collapses to the newest record anyway). O(1) per record — the reader keeps a
/// single running max instead of buffering the whole side-topic.
pub(crate) fn fold_token_for_scope(
    running: Option<String>,
    key: &[u8],
    value: Option<&[u8]>,
    scope: &str,
) -> Option<String> {
    if key != scope.as_bytes() {
        return running;
    }
    let Some(token_str) = value.and_then(|v| std::str::from_utf8(v).ok()) else {
        return running;
    };
    let Some(seq) = faucet_core::idempotency::parse_token(token_str) else {
        return running;
    };
    match &running {
        Some(cur) => {
            let cur_seq = faucet_core::idempotency::parse_token(cur).unwrap_or(0);
            if seq >= cur_seq {
                Some(token_str.to_string())
            } else {
                running
            }
        }
        None => Some(token_str.to_string()),
    }
}

/// Enqueue one record into the current transaction, retrying on `QueueFull`.
///
/// Unlike the at-least-once path, this does NOT await
/// the delivery future: inside a transaction, delivery only completes at
/// `commit_transaction`, so awaiting here would deadlock. Errors surface at
/// commit time.
///
/// A whole page plus its token is enqueued before anything is awaited, so a
/// full queue is expected on a slow cluster: the producer keeps delivering in
/// the background, and we wait for room for up to `budget` (the configured
/// `message_timeout`) rather than `max_retries × backoff` (#789 MSG-56).
pub(crate) async fn enqueue_in_txn(
    calls: &faucet_core::CallContext,
    producer: &FutureProducer,
    topic: &str,
    value_bytes: &[u8],
    routing: &crate::sink::RecordRouting,
    backoff: Duration,
    budget: Duration,
) -> Result<(), FaucetError> {
    let started = std::time::Instant::now();
    let backoff = backoff.max(Duration::from_millis(1));
    loop {
        if crate::sink::try_enqueue(producer, topic, value_bytes, routing)?.is_some() {
            return Ok(());
        }
        if started.elapsed() >= budget {
            return Err(FaucetError::Sink(format!(
                "kafka send: producer queue still full after {budget:?}"
            )));
        }
        tracing::debug!("kafka send: QueueFull inside a transaction, waiting for room");
        calls.wait(backoff).await?;
    }
}

/// The transactional producer's `queue.buffering.max.messages`. A transaction
/// enqueues a whole page plus its commit token before awaiting anything, so the
/// queue must not be capped at the sink's `batch_size` the way the
/// at-least-once producer's is (#789 MSG-56). librdkafka's own default (100k)
/// is kept as the floor; a user `extra_client_config` value still wins.
pub(crate) fn txn_queue_capacity(config: &KafkaSinkConfig) -> Option<String> {
    if config
        .extra_client_config
        .contains_key("queue.buffering.max.messages")
    {
        return None;
    }
    Some(config.batch_size.saturating_add(1).max(100_000).to_string())
}

/// Abort the current transaction (best-effort, on the blocking pool).
pub(crate) async fn abort_txn(
    producer: std::sync::Arc<FutureProducer>,
    timeout: Duration,
) -> Result<(), FaucetError> {
    tokio::task::spawn_blocking(move || producer.abort_transaction(timeout))
        .await
        .map_err(|e| FaucetError::Sink(format!("kafka abort task: {e}")))?
        .map_err(|e| FaucetError::Sink(format!("kafka abort_transaction: {e}")))
}

#[cfg(test)]
mod tests {
    #[test]
    fn near_end_needs_every_non_empty_partition_close_to_its_end() {
        use std::collections::HashMap;
        let ends = [(0, 100, false), (1, 50, true), (2, 10, false)];
        let mut seen = HashMap::new();
        assert!(!super::near_end(&seen, &ends), "nothing read yet");
        seen.insert(0, 99);
        assert!(!super::near_end(&seen, &ends), "partition 2 unread");
        seen.insert(2, 9);
        assert!(super::near_end(&seen, &ends));
        seen.insert(0, 50);
        assert!(!super::near_end(&seen, &ends), "partition 0 far from end");
    }

    use super::*;

    #[test]
    fn base_config_sets_brokers_only() {
        use crate::config::{Acks, KafkaSinkConfig, KafkaSinkTopic};
        use faucet_common_kafka::{CompressionType, KafkaAuth, KafkaValueFormat, OnKeyError};
        use std::collections::BTreeMap;
        use std::time::Duration;

        let config = KafkaSinkConfig {
            brokers: "host:9092".into(),
            topic: KafkaSinkTopic::Fixed { name: "out".into() },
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
            batch_size: faucet_core::DEFAULT_BATCH_SIZE,
            message_timeout: Duration::from_secs(30),
            max_in_flight: 100,
            queue_full_backoff: Duration::from_millis(100),
            queue_full_max_retries: 3,
            exactly_once: None,
            transactional_id_prefix: None,
            commit_token_topic: "__faucet_commit_token".into(),
            commit_token_topic_partitions: 1,
            commit_token_topic_replication: -1,
            extra_client_config: BTreeMap::new(),
        };
        let cfg = client_config_base(&config).unwrap();
        assert_eq!(cfg.get("bootstrap.servers"), Some("host:9092"));
        // compression is producer-only — layered by new(), not by the base.
        assert_eq!(cfg.get("compression.type"), None);
    }

    fn config_with_extras(extras: serde_json::Value) -> KafkaSinkConfig {
        serde_json::from_value(serde_json::json!({
            "brokers": "h:9092",
            "topic": {"type": "fixed", "name": "t"},
            "extra_client_config": extras,
        }))
        .unwrap()
    }

    /// PR #1194 review (B1-7): the producer's config never reports an entry as
    /// missing from side-topic clients (an at-least-once sink has none); the
    /// config the side-topic clients are built from does, once.
    #[test]
    fn only_the_side_topic_config_reports_entries_it_does_not_carry() {
        let mut config = config_with_extras(serde_json::json!({
            "linger.ms": "5",
            "security.protocol": "PLAINTEXT",
        }));
        config.brokers = "warn-test-host:9092".into();
        producer_client_config(&config).unwrap();
        assert!(!was_warned_not_layered("warn-test-host:9092", "linger.ms"));
        client_config_base(&config).unwrap();
        assert!(was_warned_not_layered("warn-test-host:9092", "linger.ms"));
        assert!(!was_warned_not_layered(
            "warn-test-host:9092",
            "security.protocol"
        ));
    }

    /// PR #1194 round 2 (R2P10): the warn-once set is bounded, and a key in a
    /// config that is then refused is never remembered.
    #[test]
    fn the_warn_once_set_is_bounded_and_skips_refused_configs() {
        let mut seen = std::collections::HashSet::new();
        for i in 0..NOT_LAYERED_CAP {
            assert!(remember_not_layered(&mut seen, format!("h|k{i}")));
        }
        assert!(!remember_not_layered(&mut seen, "h|one-more".into()));
        assert_eq!(seen.len(), NOT_LAYERED_CAP);

        let config = config_with_extras(serde_json::json!({
            "made.up.round2.key": "1",
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.kerberos.principal": "x; id #",
            "sasl.kerberos.keytab": "/dev/null",
        }));
        assert!(client_config_base(&config).is_err());
        assert!(!was_warned_not_layered("h:9092", "made.up.round2.key"));
    }

    /// GAP9-M1: connection keys given only through `extra_client_config` reach
    /// the side-topic clients; producer tuning does not.
    #[test]
    fn the_base_config_carries_connection_extras_and_not_producer_tuning() {
        let config = config_with_extras(serde_json::json!({
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "GSSAPI",
            "sasl.kerberos.service.name": "kafka",
            "enable.sasl.oauthbearer.unsecure.jwt": "true",
            "client.id": "faucet-x",
            "acks": "1",
            "compression.type": "lz4",
        }));
        let cfg = client_config_base(&config).unwrap();
        assert_eq!(cfg.get("security.protocol"), Some("SASL_PLAINTEXT"));
        assert_eq!(cfg.get("sasl.mechanism"), Some("GSSAPI"));
        assert_eq!(cfg.get("sasl.kerberos.service.name"), Some("kafka"));
        assert_eq!(
            cfg.get("enable.sasl.oauthbearer.unsecure.jwt"),
            Some("true")
        );
        assert_eq!(cfg.get("client.id"), Some("faucet-x"));
        assert_eq!(cfg.get("acks"), None);
        assert_eq!(cfg.get("compression.type"), None);
        // The producer still gets every extra, last.
        let producer = producer_client_config(&config).unwrap();
        assert_eq!(producer.get("acks"), Some("1"));
        assert_eq!(producer.get("sasl.mechanism"), Some("GSSAPI"));
    }

    /// The side-topic clients now receive the extras: a connection key the
    /// client library rejects fails client creation there, before any broker
    /// is contacted (proves the admin/metadata consumer got it).
    #[tokio::test]
    async fn a_bad_connection_extra_fails_the_side_topic_client() {
        let config = config_with_extras(serde_json::json!({
            "security.protocol": "not-a-protocol",
        }));
        let base = client_config_base(&config).unwrap();
        let err = ensure_commit_topic(&config, &base).await.unwrap_err();
        assert!(
            err.to_string().contains("kafka metadata client init"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn the_client_build_refuses_unplain_kerberos_values() {
        let mut config: KafkaSinkConfig = serde_json::from_value(serde_json::json!({
            "brokers": "h:9092",
            "topic": {"type": "fixed", "name": "t"},
            "extra_client_config": {
                "security.protocol": "SASL_PLAINTEXT",
                "sasl.kerberos.principal": "x; id #",
                "sasl.kerberos.keytab": "/dev/null"
            }
        }))
        .unwrap();
        for result in [
            producer_client_config(&config).map(|_| ()),
            client_config_base(&config).map(|_| ()),
        ] {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("sasl.kerberos.principal"), "{err}");
        }
        config.extra_client_config.insert(
            "sasl.kerberos.principal".into(),
            "faucet@EXAMPLE.COM".into(),
        );
        assert!(
            producer_client_config(&config).is_ok(),
            "trusted runs keep Kerberos"
        );
        let err = faucet_core::resolve::with_host_credentials(false, async {
            producer_client_config(&config).map(|_| ())
        })
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("kafka: `extra_client_config.security.protocol`"),
            "{err}"
        );
    }

    #[test]
    fn offsets_are_stable_only_once_every_partition_reaches_the_log_end() {
        assert!(offsets_stable(&[5, 9], &[5, 9]));
        assert!(offsets_stable(&[6, 9], &[5, 9]));
        assert!(!offsets_stable(&[4, 9], &[5, 9]));
        assert!(offsets_stable(&[], &[]));
        assert_eq!(stable_wait(Duration::from_secs(5)), Duration::from_secs(70));
        assert_eq!(
            stable_wait(Duration::from_secs(120)),
            Duration::from_secs(130)
        );
    }

    #[test]
    fn txn_queue_is_never_capped_at_the_sink_batch_size() {
        let mut config: KafkaSinkConfig = serde_json::from_value(serde_json::json!({
            "brokers": "h:9092",
            "topic": {"type": "fixed", "name": "t"},
            "batch_size": 1000
        }))
        .unwrap();
        assert_eq!(txn_queue_capacity(&config).as_deref(), Some("100000"));
        config.batch_size = 500_000;
        assert_eq!(txn_queue_capacity(&config).as_deref(), Some("500001"));
        config
            .extra_client_config
            .insert("queue.buffering.max.messages".into(), "10".into());
        assert_eq!(txn_queue_capacity(&config), None);
    }

    #[test]
    fn derive_escapes_scope_separators_injectively() {
        // (Replaces `derive_sanitizes_scope_separators`, which asserted the
        // lossy `_` mapping: the defect.)
        assert_eq!(
            derive_transactional_id("faucet", "pipe::row0"),
            "faucet.pipe~3A~3Arow0"
        );
    }

    #[test]
    fn derive_keeps_allowed_chars_and_prefix() {
        // (Replaces the old test of the same name, which asserted `.` was kept
        // and other bytes became `_`.)
        assert_eq!(derive_transactional_id("acme", "a-c_1"), "acme.a-c_1");
        assert_eq!(derive_transactional_id("acme", "a.b"), "acme.a~2Eb");
        assert_eq!(
            derive_transactional_id("faucet", "x/y z"),
            "faucet.x~2Fy~20z"
        );
        // Non-ASCII is escaped per UTF-8 byte.
        assert_eq!(derive_transactional_id("p", "é"), "p.~C3~A9");
        assert_eq!(derive_transactional_id("p", "~"), "p.~7E");
    }

    #[test]
    fn derive_transactional_id_is_injective_over_a_small_alphabet() {
        let alphabet = ['a', '.', '_', '-', ':', '~', ' '];
        let mut scopes = vec![String::new()];
        let mut frontier = vec![String::new()];
        for _ in 0..4 {
            let mut next = Vec::new();
            for s in &frontier {
                for c in alphabet {
                    let mut t = s.clone();
                    t.push(c);
                    next.push(t);
                }
            }
            scopes.extend(next.iter().cloned());
            frontier = next;
        }
        let mut seen = std::collections::HashMap::new();
        for prefix in ["a", "a.b", "ab"] {
            for scope in &scopes {
                let id = derive_transactional_id(prefix, scope);
                if let Some(prior) = seen.insert(id.clone(), (prefix, scope.clone())) {
                    panic!("{id:?} derived from {prior:?} and {:?}", (prefix, scope));
                }
            }
        }
    }

    #[test]
    fn legacy_transactional_id_matches_the_old_derivation() {
        // The old strings, frozen.
        assert_eq!(
            legacy_transactional_id("faucet", "pipe::row0"),
            "faucet.pipe__row0"
        );
        assert_eq!(legacy_transactional_id("acme", "a.b-c_1"), "acme.a.b-c_1");
        assert_eq!(legacy_transactional_id("faucet", "x/y z"), "faucet.x_y_z");
    }

    #[test]
    fn fold_returns_none_without_a_matching_scope() {
        let tok = |n| faucet_core::idempotency::format_token(n).into_bytes();
        // Only other-scope records seen ⇒ running max stays None (resume from start).
        let mut acc = None;
        acc = fold_token_for_scope(acc, b"s2", Some(&tok(99)), "s1");
        acc = fold_token_for_scope(acc, b"s3", Some(&tok(42)), "s1");
        assert_eq!(acc, None);
    }

    #[test]
    fn fold_keeps_running_max_for_scope_only() {
        let tok = |n| faucet_core::idempotency::format_token(n).into_bytes();
        let s = faucet_core::idempotency::format_token;
        // Out-of-order tokens for the target scope: running max only grows.
        let mut acc = None;
        acc = fold_token_for_scope(acc, b"s1", Some(&tok(3)), "s1");
        assert_eq!(acc.as_deref(), Some(s(3).as_str()));
        acc = fold_token_for_scope(acc, b"s1", Some(&tok(7)), "s1");
        assert_eq!(acc.as_deref(), Some(s(7).as_str()));
        // A lower token must not lower the running max.
        acc = fold_token_for_scope(acc, b"s1", Some(&tok(5)), "s1");
        assert_eq!(acc.as_deref(), Some(s(7).as_str()));
        // A record for a different scope is ignored (does not perturb the max).
        acc = fold_token_for_scope(acc, b"s2", Some(&tok(99)), "s1");
        assert_eq!(acc.as_deref(), Some(s(7).as_str()));
    }

    #[test]
    fn fold_ignores_tombstones_and_garbage() {
        let tok = |n| faucet_core::idempotency::format_token(n).into_bytes();
        let s = faucet_core::idempotency::format_token;
        let mut acc = None;
        // Tombstone (no value) for the scope: running max unchanged.
        acc = fold_token_for_scope(acc, b"s1", None, "s1");
        assert_eq!(acc, None);
        // Non-token value for the scope: ignored.
        acc = fold_token_for_scope(acc, b"s1", Some(b"not-a-token"), "s1");
        assert_eq!(acc, None);
        // A valid token then sets it.
        acc = fold_token_for_scope(acc, b"s1", Some(&tok(4)), "s1");
        assert_eq!(acc.as_deref(), Some(s(4).as_str()));
    }

    #[test]
    fn fold_preserves_embedded_bookmark_of_max_token() {
        // #321 C1: the running max must keep the FULL token string (with its
        // `#<bookmark-json>` suffix) so sink-anchored exactly-once resume can
        // recover the embedded resume position — not just the parsed sequence.
        use faucet_core::idempotency::{format_token_with_bookmark, parse_token_parts};
        let bm = serde_json::json!({"partition_offsets": [{"t": "x", "p": 0, "offset": 99}]});
        let with_bm = format_token_with_bookmark(7, Some(&bm)).into_bytes();
        let bare = faucet_core::idempotency::format_token(3).into_bytes();

        let mut acc = None;
        acc = fold_token_for_scope(acc, b"s1", Some(&bare), "s1");
        acc = fold_token_for_scope(acc, b"s1", Some(&with_bm), "s1");
        // The higher-sequence token (7, carrying the bookmark) wins, verbatim.
        let token = acc.expect("a token survives");
        let (seq, parsed_bm) = parse_token_parts(&token).expect("parses");
        assert_eq!(seq, 7);
        assert_eq!(
            parsed_bm,
            Some(bm),
            "embedded bookmark must survive the fold"
        );
    }

    #[test]
    fn token_key_is_namespaced_only_by_an_explicit_prefix() {
        // (The spelling assertion changed from `staging.p::row` to the
        // record-separator form: the dotted form was the collision.)
        assert_eq!(token_key(None, "p::row"), "p::row");
        assert_eq!(token_key(Some("staging"), "p::row"), "staging\u{1e}p::row");
        assert_ne!(
            token_key(Some("staging"), "p::row"),
            token_key(Some("prod"), "p::row"),
            "two environments sharing a scope never share a watermark key"
        );
        // The reader folds only its own key: another environment's token is
        // invisible to it.
        let theirs = fold_token_for_scope(
            None,
            token_key(Some("prod"), "p::row").as_bytes(),
            Some(faucet_core::idempotency::format_token(9).as_bytes()),
            &token_key(Some("staging"), "p::row"),
        );
        assert_eq!(theirs, None);
    }

    #[test]
    fn token_key_distinguishes_dotted_prefix_and_scope_pairs() {
        assert_ne!(token_key(Some("a"), "b.c"), token_key(Some("a.b"), "c"));
        assert_ne!(token_key(Some("a"), "b"), token_key(Some("ab"), ""));
    }

    #[test]
    fn token_key_without_prefix_is_the_bare_scope() {
        assert_eq!(
            token_key(None, "p::row\u{1f}kafka://h/t"),
            "p::row\u{1f}kafka://h/t"
        );
    }

    #[test]
    fn legacy_keys_cover_every_earlier_spelling() {
        let q = "s\u{1f}kafka://h/t";
        assert_eq!(
            legacy_token_keys(None, false, "s", q),
            vec![TokenKey::plain("s")]
        );
        let with = legacy_token_keys(Some("p"), false, "s", q);
        assert_eq!(with.len(), 2);
        assert_eq!(with[0].key, "p.s");
        assert!(with[0].skip_identity);
        assert_eq!(with[1], TokenKey::plain(format!("p.{q}")));
        let migrating = legacy_token_keys(Some("p"), true, "s", q);
        assert_eq!(migrating.last(), Some(&TokenKey::plain("s")));
    }

    #[test]
    fn an_identity_carrying_bookmark_is_recognised() {
        use serde_json::json;
        assert!(bookmark_carries_identity(
            &json!({"partition_offsets": [{"t": "x", "p": 0, "offset": 99}]})
        ));
        assert!(bookmark_carries_identity(&json!({"stream": "s"})));
        assert!(!bookmark_carries_identity(&json!({"lsn": "0/16B3748"})));
        assert!(!bookmark_carries_identity(
            &json!({"file": "bin.001", "pos": 4})
        ));
        assert!(!bookmark_carries_identity(&json!(null)));
    }

    #[test]
    fn an_unqualified_dotted_token_with_an_identity_bookmark_is_skipped() {
        use faucet_core::idempotency::format_token_with_bookmark;
        let key = TokenKey {
            key: "p.s".into(),
            skip_identity: true,
        };
        let with_identity = format_token_with_bookmark(
            4,
            Some(&serde_json::json!({"partition_offsets": [{"t": "x", "p": 0, "offset": 1}]})),
        );
        let positional = format_token_with_bookmark(3, Some(&serde_json::json!({"lsn": "0/1"})));
        let mut found = fold_token_for_key(None, b"p.s", Some(with_identity.as_bytes()), &key);
        assert_eq!(found, None, "skipped");
        found = fold_token_for_key(found, b"p.s", Some(positional.as_bytes()), &key);
        assert_eq!(found.as_deref(), Some(positional.as_str()));
        // A qualified key never skips.
        let plain = TokenKey::plain("p.s");
        assert_eq!(
            fold_token_for_key(None, b"p.s", Some(with_identity.as_bytes()), &plain).as_deref(),
            Some(with_identity.as_str())
        );
    }

    #[test]
    fn the_highest_sequence_across_keys_wins() {
        let t = faucet_core::idempotency::format_token;
        assert_eq!(
            highest_token(vec![Some(t(3)), None, Some(t(9)), Some(t(5))]).as_deref(),
            Some(t(9).as_str())
        );
        assert_eq!(highest_token(vec![None, None]), None);
    }
}
