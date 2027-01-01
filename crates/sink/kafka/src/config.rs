//! Configuration for the Kafka sink.

use faucet_common_kafka::{CompressionType, KafkaAuth, KafkaValueFormat, OnKeyError};
use faucet_core::{DEFAULT_BATCH_SIZE, FaucetError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// Configuration for the Kafka sink connector.
///
/// Only [`brokers`](Self::brokers) and [`topic`](Self::topic) are required;
/// everything else has a safe default (`acks: all` + `idempotent: true`).
/// Validated at config load by [`validate`](Self::validate).
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(extend("x-faucet-follows-servers" = true))]
pub struct KafkaSinkConfig {
    /// Comma-separated `host:port` bootstrap brokers, passed straight through
    /// as librdkafka's `bootstrap.servers` (e.g. `"b1:9092,b2:9092"`).
    /// Required; a blank value is rejected at config load.
    #[schemars(extend("x-faucet-resource" = "url", "x-faucet-url-syntax" = "url-list"))]
    pub brokers: String,
    /// Destination topic. Either a fixed name
    /// (`{ type: fixed, name: events }`) or a per-record JSONPath lookup
    /// (`{ type: from_path, path: "$.dest" }`) for multi-topic routing.
    /// Required.
    pub topic: KafkaSinkTopic,
    /// Broker authentication — SASL/PLAIN, SASL/SCRAM, SSL client certs, or
    /// SASL-over-SSL. Defaults to `{ type: none }` (plaintext brokers only).
    #[serde(default)]
    pub auth: KafkaAuth,
    /// Encoding applied to each record to produce the message **value**.
    /// Defaults to `{ type: json }`. The Confluent Schema Registry formats
    /// (`confluent_avro` / `confluent_protobuf` / `confluent_json_schema`)
    /// additionally require [`Self::value_schema`] and the crate's
    /// `schema-registry` feature.
    #[serde(default)]
    pub value_format: KafkaValueFormat,
    /// Encoding applied to the value extracted at [`Self::key_path`] to
    /// produce the message **key**. When unset, the extracted value is used
    /// verbatim as UTF-8 key bytes (numbers and booleans are stringified) —
    /// set this only when the key needs a real encoder, e.g. a Schema
    /// Registry format. Ignored when `key_path` is unset (no key is sent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_format: Option<KafkaValueFormat>,
    /// Schema text (Avro `.avsc` JSON, Protobuf `.proto`, or JSON Schema) for
    /// the **value** when `value_format` is a Confluent Schema Registry format
    /// (`confluent_avro` / `confluent_protobuf` / `confluent_json_schema`).
    /// Registered under the `{topic}-value` subject on first use. Required for
    /// those formats; ignored otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_schema: Option<String>,
    /// Schema text for the **key**, used when `key_format` is a Confluent
    /// Schema Registry format. Registered under `{topic}-key`. Required for
    /// those key formats; ignored otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_schema: Option<String>,
    /// JSONPath to the field that becomes each message's key (the first match
    /// wins). Unset — the default — produces keyless messages, so the broker
    /// partitions round-robin and log compaction cannot key on them. A path
    /// that resolves to nothing is handled per [`Self::on_key_error`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-format" = "jsonpath"))]
    pub key_path: Option<String>,
    /// JSONPath to an explicit destination partition for each message. The
    /// match must be an integer in `0..=i32::MAX`; anything else fails the
    /// record with [`FaucetError::Sink`]. Unset — the default — lets
    /// librdkafka pick the partition from the key (or round-robin when there
    /// is no key), which is almost always what you want.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-format" = "jsonpath"))]
    pub partition_path: Option<String>,
    /// JSONPath to a flat JSON object whose entries become Kafka message
    /// headers (values are stringified). Unset by default.
    ///
    /// Applied on both the at-least-once and the transactional (exactly-once)
    /// produce paths. A JSON `null` becomes a **valueless** header rather than
    /// the string `"null"`, which is what Kafka's header model actually
    /// expresses. The commit-token record on the side-topic never carries these
    /// — it is faucet's own watermark, not a user record.
    ///
    /// A path that resolves to nothing yields no headers; one that resolves to
    /// a non-object fails the batch, matching [`Self::partition_path`]'s
    /// strictness: a header map the operator asked for and did not get is not
    /// something to paper over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-format" = "jsonpath"))]
    pub headers_path: Option<String>,
    /// What to do when [`Self::key_path`] resolves to nothing for a record:
    /// `fail` (default) aborts the batch with [`FaucetError::Sink`], `skip`
    /// drops the record (counted and warned once per batch), `round_robin`
    /// sends it with no key and lets the broker place it. Only consulted when
    /// `key_path` is set.
    #[serde(default)]
    pub on_key_error: OnKeyError,
    /// Producer-side batch compression, set as librdkafka's
    /// `compression.type`: `none` (default), `gzip`, `snappy`, `lz4`, or
    /// `zstd`. `lz4` or `zstd` usually pays for itself on JSON payloads.
    #[serde(default)]
    pub compression: CompressionType,
    /// Broker acknowledgement level (librdkafka `acks`): `all` (default, every
    /// in-sync replica), `leader` (leader only), or `none` (fire-and-forget).
    /// Anything but `all` can lose data on a broker failure, and
    /// [`Self::idempotent`] requires `all` — that combination is rejected at
    /// config load.
    #[serde(default = "default_acks")]
    pub acks: Acks,
    /// Enable the librdkafka idempotent producer (`enable.idempotence`),
    /// which de-duplicates broker-side retries so a retried send cannot
    /// append the message twice. Defaults to `true` and requires
    /// `acks: all`. Independent of `delivery: exactly_once`, which adds a
    /// transactional producer plus a commit-token side-topic on top.
    #[serde(default = "default_idempotent")]
    pub idempotent: bool,
    /// How long the producer waits for more messages before sending a batch
    /// (librdkafka `linger.ms`). Raising it trades latency for larger,
    /// better-compressed batches. Defaults to 5 ms.
    ///
    /// **Config granularity is whole seconds**, so the sub-second default is
    /// not expressible in YAML — omit the key to keep 5 ms (writing
    /// `linger: 0` *disables* lingering), and set `linger.ms` through
    /// [`Self::extra_client_config`] for any other sub-second value.
    #[serde(
        default = "default_linger",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    pub linger: Duration,
    /// Page-level cap on records awaiting a delivery report during a single
    /// [`Sink::write_batch`](faucet_core::Sink::write_batch) call.
    /// Defaults to [`DEFAULT_BATCH_SIZE`].
    ///
    /// When `batch_size > 0`, the producer's `queue.buffering.max.messages`
    /// librdkafka property is also set to this value (so the producer's
    /// buffer matches the sink-side send window) unless the user has
    /// already set it via `extra_client_config`. `QueueFull` errors still
    /// flow through the existing retry path (`queue_full_backoff` /
    /// `queue_full_max_retries`) — the only effect of the in-flight cap is
    /// to apply backpressure earlier inside the sink loop instead of
    /// queueing the request and waiting for librdkafka to push back.
    ///
    /// `batch_size = 0` is the "no batching" sentinel: the window is bounded
    /// only by `max_in_flight` and the librdkafka
    /// `queue.buffering.max.messages` knob is left at its default. Use it
    /// for sources that emit a single page per run (small lookup tables,
    /// one-shot drains) where forcing additional backpressure adds latency.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Delivery deadline for a single message (librdkafka
    /// `message.timeout.ms`), in **whole seconds**. Defaults to 30 s. Also
    /// used as the timeout for `flush()`, for `init_transactions`, and as the
    /// floor for the exactly-once `transaction.timeout.ms` (which is raised to
    /// at least 60 s so a long `message_timeout` cannot make
    /// `init_transactions` reject the producer).
    #[serde(
        default = "default_message_timeout",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub message_timeout: Duration,
    /// Hard ceiling on records enqueued but not yet confirmed delivered
    /// inside one [`Sink::write_batch`](faucet_core::Sink::write_batch) call.
    /// Defaults to 1000 and must be at least 1. When [`Self::batch_size`] is
    /// non-zero the effective window is `min(max_in_flight, batch_size)`, so
    /// this is the cap that applies under the `batch_size = 0` sentinel. A
    /// small window caps how many records one produce request can carry;
    /// `1` sends one record at a time.
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
    /// How long to wait before retrying a send that librdkafka rejected with
    /// `QueueFull`. Defaults to 100 ms. See
    /// [`Self::queue_full_max_retries`].
    ///
    /// **Config granularity is whole seconds**, so the sub-second default is
    /// not expressible in YAML — omit the key to keep 100 ms (`0` retries
    /// immediately with no pause).
    #[serde(
        default = "default_queue_full_backoff",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub queue_full_backoff: Duration,
    /// How many times to retry a `QueueFull` send before failing the batch.
    /// Defaults to 3; `0` fails on the first `QueueFull`. `QueueFull` means
    /// the local producer buffer is saturated — raising
    /// `queue.buffering.max.messages` (via [`Self::extra_client_config`]) or
    /// lowering [`Self::batch_size`] treats the cause rather than the symptom.
    #[serde(default = "default_queue_full_max_retries")]
    pub queue_full_max_retries: u32,
    /// Exactly-once knobs, grouped (#654 M20). Only consulted under
    /// `delivery: exactly_once`; when present it supersedes the four
    /// deprecated flat keys below.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exactly_once: Option<KafkaExactlyOnceSpec>,
    /// **Deprecated** — use `exactly_once.transactional_id_prefix`.
    ///
    /// Optional namespace prefix for the producer's auto-derived
    /// `transactional.id` (exactly-once mode only). The id is
    /// `"{prefix}.{sanitized_scope}"`; `prefix` defaults to `"faucet"` when
    /// unset. Set this to isolate transactional ids across clusters or
    /// environments that share a pipeline scope namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transactional_id_prefix: Option<String>,
    /// **Deprecated** — use `exactly_once.commit_token_topic`.
    ///
    /// Compacted side-topic that holds one commit-token record per pipeline
    /// scope (exactly-once mode only). Auto-created with
    /// `cleanup.policy=compact` if absent.
    #[serde(default = "default_commit_token_topic")]
    pub commit_token_topic: String,
    /// **Deprecated** — use `exactly_once.commit_token_topic_partitions`.
    ///
    /// Partition count used when auto-creating the commit-token topic.
    #[serde(default = "default_commit_token_topic_partitions")]
    pub commit_token_topic_partitions: i32,
    /// **Deprecated** — use `exactly_once.commit_token_topic_replication`.
    ///
    /// Replication factor used when auto-creating the commit-token topic.
    /// `-1` means "use the broker default".
    #[serde(default = "default_commit_token_topic_replication")]
    pub commit_token_topic_replication: i32,
    /// Raw librdkafka producer properties, applied after everything this
    /// config derives. Empty by default. The escape hatch for a knob faucet
    /// does not model (`compression.level`, `batch.size`, …).
    ///
    /// Options faucet derives from a typed field are refused when their
    /// value disagrees with it: `bootstrap.servers` / `metadata.broker.list`
    /// (use `brokers`), `acks` / `request.required.acks` (use `acks`) and
    /// `enable.idempotence` (use `idempotent`). `transactional.id` is always
    /// refused: faucet derives it per pipeline under `delivery:
    /// exactly_once`. Restating faucet's own value is allowed. Other
    /// overrides (`compression.type`, `linger.ms`, `message.timeout.ms`,
    /// `queue.buffering.max.messages`, …) win over the typed fields.
    ///
    /// Keys that name a broker (`bootstrap.servers`, `metadata.broker.list`),
    /// a URL (`*.url`) or a local file (`*.location`, `*.file`,
    /// `sasl.kerberos.keytab`) are checked like the typed fields by a host
    /// that confines configs (`faucet serve`); keys that load or run a
    /// program (`plugin.library.paths`, `ssl.engine.location`,
    /// `ssl.providers`, `*.cmd`) are refused for configs it does not trust.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(extend("x-faucet-unverified" = {
        "enable.ssl.certificate.verification": ["false", "f", "0", "no", "n", "off"],
        "ssl.endpoint.identification.algorithm": ["none", ""]
    }, "x-faucet-resource-keys" = {
        "bootstrap.servers": {"kind": "url", "syntax": "url-list"},
        "metadata.broker.list": {"kind": "url", "syntax": "url-list"},
        "*.url": "url",
        "*.location": "path",
        "*.file": "path",
        "sasl.kerberos.keytab": "path",
        "ssl.engine.location": "command",
        "ssl.providers": "command",
        "plugin.library.paths": "command",
        "*.cmd": "command"
    }))]
    pub extra_client_config: BTreeMap<String, String>,
}

impl std::fmt::Debug for KafkaSinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        faucet_core::util::fmt_redacted(
            f,
            "KafkaSinkConfig",
            self,
            &["password", "key_password", "extra_client_config"],
        )
    }
}

/// Where each message's destination topic comes from.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum KafkaSinkTopic {
    /// One fixed topic for every record.
    Fixed {
        /// Topic name. Must not be blank.
        name: String,
    },
    /// Per-record routing: the topic is read from the record itself.
    FromPath {
        /// JSONPath to the topic name (first match wins). A record whose path
        /// does not resolve fails the batch. Must not be blank.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        path: String,
        /// Let records name internal topics (names starting with `__`, such
        /// as `__consumer_offsets`). Off by default: such a record fails its
        /// row. The configured exactly-once commit-token topic is refused
        /// either way, since a record written there would move another
        /// pipeline's committed position.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        allow_internal_topics: bool,
    },
}

impl Default for KafkaSinkTopic {
    fn default() -> Self {
        Self::Fixed {
            name: String::new(),
        }
    }
}

/// Broker acknowledgement level required before a send is considered
/// delivered — librdkafka's `acks`.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Acks {
    /// `acks=0` — fire-and-forget: no acknowledgement is awaited, so a send
    /// can be silently lost. Fastest and least safe.
    None,
    /// `acks=1` — the partition leader has written the message; it can still
    /// be lost if the leader fails before the followers replicate it.
    Leader,
    /// `acks=all` — every in-sync replica has written the message. The
    /// default, and the only level compatible with
    /// [`KafkaSinkConfig::idempotent`].
    #[default]
    All,
}

impl Acks {
    // Used by KafkaSink (Task 20) when building the rdkafka producer config.
    #[allow(dead_code)]
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Acks::None => "0",
            Acks::Leader => "1",
            Acks::All => "all",
        }
    }
}

/// A comma-separated broker list, entries trimmed.
fn broker_list(list: &str) -> Vec<&str> {
    list.split(',')
        .map(str::trim)
        .filter(|b| !b.is_empty())
        .collect()
}

fn default_acks() -> Acks {
    Acks::All
}
fn default_idempotent() -> bool {
    true
}
fn default_linger() -> Duration {
    Duration::from_millis(5)
}
fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}
fn default_message_timeout() -> Duration {
    Duration::from_secs(30)
}
fn default_max_in_flight() -> usize {
    DEFAULT_BATCH_SIZE
}
fn default_queue_full_backoff() -> Duration {
    Duration::from_millis(100)
}
fn default_queue_full_max_retries() -> u32 {
    3
}
// Double leading underscore mirrors Kafka's own internal-topic convention
// (__consumer_offsets / __transaction_state); intentionally distinct from the
// SQL sinks' `_faucet_commit_token` table constant in faucet_core::idempotency.
/// Exactly-once delivery knobs for the Kafka sink (#654 M20).
///
/// These apply **only** under `delivery: exactly_once` — the transactional
/// producer and its compacted commit-token side-topic. They used to sit flat
/// beside `brokers` / `linger_ms`, where nothing said they were inert in the
/// default at-least-once mode; grouping them is what makes that legible.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KafkaExactlyOnceSpec {
    /// Namespace prefix for the producer's auto-derived `transactional.id`.
    /// The id is `"{prefix}.{escaped_scope}"` (every byte of the scope outside
    /// `[A-Za-z0-9_-]` is written `~HH`, so distinct scopes never share an id);
    /// defaults to `"faucet"`. Set it to isolate transactional ids across
    /// clusters or environments that share a pipeline scope namespace. Must not
    /// contain control characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transactional_id_prefix: Option<String>,
    /// Compacted side-topic holding one commit-token record per pipeline
    /// scope. Auto-created with `cleanup.policy=compact` if absent.
    #[serde(default = "default_commit_token_topic")]
    pub commit_token_topic: String,
    /// Partition count used when auto-creating the commit-token topic.
    #[serde(default = "default_commit_token_topic_partitions")]
    pub commit_token_topic_partitions: i32,
    /// Replication factor used when auto-creating the commit-token topic.
    /// `-1` means "use the broker default".
    #[serde(default = "default_commit_token_topic_replication")]
    pub commit_token_topic_replication: i32,
    /// With a `transactional_id_prefix`, resume from the bare-scope token an
    /// unprefixed sink wrote until this sink commits its own (default `false`).
    /// Turn it on only for the one deployment that is adding a prefix to an
    /// existing pipeline; another environment's token would skip its pages.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub migrate_unprefixed_token: bool,
    /// On the first start of this process after upgrading, fence a producer
    /// still using the previous `transactional.id` spelling so it cannot commit
    /// or hold the side-topic's stable offset (default `true`). The fence needs
    /// `Write` on the previous id; when that is denied or the coordinator does
    /// not answer, a warning is logged and the run continues. Set `false` when
    /// the principal may use only the new id. Old-release instances sharing the
    /// prefix should be stopped first.
    #[serde(default = "default_true")]
    pub fence_legacy_transactional_id: bool,
    /// What to do about a watermark an earlier release wrote under an older
    /// spelling of the record key. `auto` (default) reads those spellings and
    /// adopts one that is exactly one page ahead of the state store; a token
    /// further ahead is refused (it may belong to another writer). `ignore`
    /// skips them and resumes from the state store: recovery from a refused
    /// adoption, at the price of delivering the last page again.
    #[serde(default)]
    pub legacy_token_adoption: LegacyTokenAdoption,
}

/// See [`KafkaExactlyOnceSpec::legacy_token_adoption`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LegacyTokenAdoption {
    /// Read the earlier key spellings and adopt a token one page ahead.
    #[default]
    Auto,
    /// Do not read the earlier spellings; resume from the state store.
    Ignore,
}

fn default_true() -> bool {
    true
}

impl Default for KafkaExactlyOnceSpec {
    fn default() -> Self {
        Self {
            transactional_id_prefix: None,
            commit_token_topic: default_commit_token_topic(),
            commit_token_topic_partitions: default_commit_token_topic_partitions(),
            commit_token_topic_replication: default_commit_token_topic_replication(),
            migrate_unprefixed_token: false,
            fence_legacy_transactional_id: true,
            legacy_token_adoption: LegacyTokenAdoption::Auto,
        }
    }
}

fn default_commit_token_topic() -> String {
    "__faucet_commit_token".to_string()
}
fn default_commit_token_topic_partitions() -> i32 {
    1
}
fn default_commit_token_topic_replication() -> i32 {
    -1
}

impl KafkaSinkConfig {
    /// The effective exactly-once knobs: the `exactly_once:` block when
    /// present, otherwise the four deprecated flat keys (#654 M20).
    ///
    /// The block wins wholesale rather than field-by-field — a flat key has a
    /// default, so "was it set?" is not observable, and a per-field merge would
    /// silently mix two spellings of the same setting.
    pub fn exactly_once_spec(&self) -> KafkaExactlyOnceSpec {
        self.exactly_once
            .clone()
            .unwrap_or_else(|| KafkaExactlyOnceSpec {
                transactional_id_prefix: self.transactional_id_prefix.clone(),
                commit_token_topic: self.commit_token_topic.clone(),
                commit_token_topic_partitions: self.commit_token_topic_partitions,
                commit_token_topic_replication: self.commit_token_topic_replication,
                migrate_unprefixed_token: false,
                fence_legacy_transactional_id: true,
                legacy_token_adoption: LegacyTokenAdoption::Auto,
            })
    }

    pub fn validate(&self) -> Result<(), FaucetError> {
        if self.brokers.trim().is_empty() {
            return Err(FaucetError::Config(
                "kafka sink: brokers must not be empty".into(),
            ));
        }
        if self.message_timeout.is_zero() {
            return Err(FaucetError::Config(
                "kafka sink: message_timeout must be greater than 0".into(),
            ));
        }
        match &self.topic {
            KafkaSinkTopic::Fixed { name } if name.trim().is_empty() => {
                return Err(FaucetError::Config(
                    "kafka sink: topic.name must not be empty".into(),
                ));
            }
            KafkaSinkTopic::Fixed { name }
                if *name == self.exactly_once_spec().commit_token_topic =>
            {
                return Err(FaucetError::Config(format!(
                    "kafka sink: topic.name `{name}` is the exactly-once commit-token topic; \
                     data records on that compacted watermark topic would collide with the \
                     watermark keys"
                )));
            }
            KafkaSinkTopic::FromPath { path, .. } if path.trim().is_empty() => {
                return Err(FaucetError::Config(
                    "kafka sink: topic.path must not be empty".into(),
                ));
            }
            _ => {}
        }
        if self.idempotent && self.acks != Acks::All {
            return Err(FaucetError::Config(
                "kafka sink: idempotent=true requires acks=all".into(),
            ));
        }
        if self.max_in_flight == 0 {
            return Err(FaucetError::Config(
                "kafka sink: max_in_flight must be at least 1".into(),
            ));
        }
        // Confluent Schema Registry formats need a schema to encode against;
        // without one the encoder fails on the first record (#78/#9). Catch it
        // at config-load time with a clear message. (Both checks are no-ops
        // when the schema-registry feature is off — `is_schema_registry`
        // returns false.)
        if self.value_format.is_schema_registry() && self.value_schema.is_none() {
            return Err(FaucetError::Config(
                "kafka sink: value_format is a Confluent Schema Registry format but \
                 value_schema is not set"
                    .into(),
            ));
        }
        if let Some(kf) = &self.key_format
            && kf.is_schema_registry()
            && self.key_schema.is_none()
        {
            return Err(FaucetError::Config(
                "kafka sink: key_format is a Confluent Schema Registry format but \
                 key_schema is not set"
                    .into(),
            ));
        }
        let eo = self.exactly_once_spec();
        if let Some(prefix) = &eo.transactional_id_prefix {
            if prefix.chars().any(char::is_control) {
                return Err(FaucetError::Config(
                    "kafka sink: transactional_id_prefix must not contain control characters"
                        .into(),
                ));
            }
            // The id is `{prefix}.{escaped scope}`, and Kafka caps a transactional.id
            // at 32 767 bytes. The escaped scope is at most three times its length;
            // leave room for a scope of a few hundred bytes.
            if prefix.len() > 1024 {
                return Err(FaucetError::Config(
                    "kafka sink: transactional_id_prefix must be at most 1024 bytes".into(),
                ));
            }
        }
        if eo.commit_token_topic.trim().is_empty() {
            return Err(FaucetError::Config(
                "kafka sink: commit_token_topic must not be empty".into(),
            ));
        }
        if eo.commit_token_topic_partitions < 1 {
            return Err(FaucetError::Config(
                "kafka sink: commit_token_topic_partitions must be at least 1".into(),
            ));
        }
        if eo.commit_token_topic_replication < 1 && eo.commit_token_topic_replication != -1 {
            return Err(FaucetError::Config(
                "kafka sink: commit_token_topic_replication must be -1 (broker default) or at least 1"
                    .into(),
            ));
        }
        faucet_core::validate_batch_size(self.batch_size)?;
        self.check_owned_client_keys()
    }

    /// Refuse `extra_client_config` entries that disagree with the options
    /// faucet derives from the typed fields.
    fn check_owned_client_keys(&self) -> Result<(), FaucetError> {
        use faucet_common_kafka::OwnedKey;
        let brokers = broker_list(&self.brokers);
        let acks = self.acks;
        let idempotent = self.idempotent;
        let same_brokers = |v: &str| broker_list(v) == brokers;
        let same_acks = |v: &str| {
            let v = v.to_ascii_lowercase();
            match acks {
                Acks::All => v == "all" || v == "-1",
                Acks::Leader => v == "1",
                Acks::None => v == "0",
            }
        };
        let same_idempotence =
            |v: &str| v.eq_ignore_ascii_case(if idempotent { "true" } else { "false" });
        let never = |_: &str| false;
        faucet_common_kafka::check_owned_keys(
            "kafka sink",
            &self.extra_client_config,
            &[
                OwnedKey {
                    keys: &["bootstrap.servers", "metadata.broker.list"],
                    accepts: &same_brokers,
                    owner: "set `brokers` instead",
                },
                OwnedKey {
                    keys: &["acks", "request.required.acks"],
                    accepts: &same_acks,
                    owner: "set the typed `acks` field instead",
                },
                OwnedKey {
                    keys: &["enable.idempotence"],
                    accepts: &same_idempotence,
                    owner: "set the typed `idempotent` field instead",
                },
                OwnedKey {
                    keys: &["transactional.id"],
                    accepts: &never,
                    owner: "faucet derives it per pipeline under `delivery: exactly_once`",
                },
            ],
        )
    }

    /// Refuse a topic a record names through `topic.path` when it is the
    /// exactly-once commit-token topic, or an internal topic (`__…`) without
    /// `allow_internal_topics`. A per-row error.
    pub(crate) fn check_record_topic(&self, topic: &str) -> Result<(), FaucetError> {
        let KafkaSinkTopic::FromPath {
            allow_internal_topics,
            ..
        } = &self.topic
        else {
            return Ok(());
        };
        let reason = if topic == self.exactly_once_spec().commit_token_topic {
            Some("it is the exactly-once commit-token topic")
        } else if topic.starts_with("__") && !allow_internal_topics {
            Some(
                "topics starting with `__` are internal; set `topic.allow_internal_topics` to write there",
            )
        } else {
            None
        };
        match reason {
            None => Ok(()),
            Some(reason) => Err(FaucetError::Sink(format!(
                "kafka sink: topic '{topic}' from topic.path is not allowed ({reason})"
            ))),
        }
    }

    /// Set the in-flight send-window cap for
    /// [`Sink::write_batch`](faucet_core::Sink::write_batch).
    ///
    /// Pass `0` to opt out of the explicit cap — the window is bounded only
    /// by `max_in_flight` and the librdkafka `queue.buffering.max.messages`
    /// knob is left at its default.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }
}

impl KafkaSinkConfig {
    /// Records one page may have enqueued and not yet confirmed.
    pub(crate) fn in_flight_window(&self) -> usize {
        if self.batch_size > 0 {
            self.max_in_flight.min(self.batch_size)
        } else {
            self.max_in_flight
        }
    }

    /// What a failed batch write leaves behind (#737): each record is its own send.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::BestEffort
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn every_false_spelling_turns_verification_off_and_is_gated() {
        let schema = serde_json::to_value(schemars::schema_for!(KafkaSinkConfig)).unwrap();
        for v in ["false", "F", " f ", "0", "no", "n", "off"] {
            let config = serde_json::json!({
                "extra_client_config": {"Enable.SSL.Certificate.Verification": v}
            });
            let refs = faucet_core::resolve::annotated_resources(&schema, &config);
            assert!(
                refs.iter()
                    .any(|r| r.kind == faucet_core::resolve::ResourceKind::Unverified),
                "{v:?} not flagged"
            );
        }
        for v in ["true", "t", "1"] {
            let config = serde_json::json!({
                "extra_client_config": {"enable.ssl.certificate.verification": v}
            });
            let refs = faucet_core::resolve::annotated_resources(&schema, &config);
            assert!(
                !refs
                    .iter()
                    .any(|r| r.kind == faucet_core::resolve::ResourceKind::Unverified),
                "{v:?} flagged"
            );
        }
    }

    use super::*;

    #[test]
    fn a_transactional_id_prefix_is_checked_for_control_characters_and_length() {
        let mut c = minimal();
        c.transactional_id_prefix = Some("faucet.prod".into());
        c.validate().unwrap();
        c.transactional_id_prefix = Some("bad\nprefix".into());
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("control characters"), "{err}");
        c.transactional_id_prefix = Some("p".repeat(1024));
        c.validate().unwrap();
        c.transactional_id_prefix = Some("p".repeat(1025));
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("at most 1024 bytes"), "{err}");
    }

    fn minimal() -> KafkaSinkConfig {
        KafkaSinkConfig {
            brokers: "b:9092".into(),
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
            batch_size: DEFAULT_BATCH_SIZE,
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
        }
    }

    #[test]
    fn a_zero_message_timeout_and_the_commit_token_topic_are_refused() {
        let mut c = minimal();
        c.message_timeout = Duration::ZERO;
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("message_timeout")
        );
        let mut c = minimal();
        c.topic = KafkaSinkTopic::Fixed {
            name: c.exactly_once_spec().commit_token_topic.clone(),
        };
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("commit-token")
        );
    }

    #[test]
    fn validate_accepts_minimal() {
        assert!(minimal().validate().is_ok());
    }

    #[cfg(feature = "schema-registry")]
    #[test]
    fn validate_requires_schema_for_confluent_value_format() {
        // Regression for #78/#9: a Confluent SR value_format with no
        // value_schema must be rejected at config load, not fail per-record.
        use faucet_common_kafka::SchemaRegistryConfig;
        let mut c = minimal();
        c.value_format = KafkaValueFormat::ConfluentAvro {
            schema_registry: SchemaRegistryConfig::new("http://localhost:8081"),
            bytes_encoding: Default::default(),
        };
        c.value_schema = None;
        let err = c.validate().unwrap_err();
        assert!(format!("{err}").contains("value_schema"), "{err}");

        // With a schema it validates.
        c.value_schema = Some(r#"{"type":"record","name":"R","fields":[]}"#.into());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_idempotent_without_acks_all() {
        let mut c = minimal();
        c.idempotent = true;
        c.acks = Acks::Leader;
        let err = c.validate().unwrap_err();
        assert!(format!("{err}").contains("idempotent"));
    }

    #[test]
    fn validate_rejects_empty_brokers() {
        let mut c = minimal();
        c.brokers = String::new();
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_empty_fixed_topic() {
        let mut c = minimal();
        c.topic = KafkaSinkTopic::Fixed {
            name: String::new(),
        };
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_empty_from_path() {
        let mut c = minimal();
        c.topic = KafkaSinkTopic::FromPath {
            path: String::new(),
            allow_internal_topics: false,
        };
        assert!(c.validate().is_err());
    }

    #[test]
    fn extra_client_config_may_not_disagree_with_owned_options() {
        let with = |k: &str, v: &str| {
            let mut c = minimal();
            c.extra_client_config.insert(k.into(), v.into());
            c.validate()
        };
        assert!(with("linger.ms", "50").is_ok());
        assert!(with("acks", "-1").is_ok());
        assert!(with("enable.idempotence", "true").is_ok());
        assert!(with("bootstrap.servers", &minimal().brokers).is_ok());
        assert!(with("acks", "0").is_err());
        assert!(with("request.required.acks", "1").is_err());
        assert!(with("enable.idempotence", "false").is_err());
        assert!(with("transactional.id", "x").is_err());
        assert!(with("metadata.broker.list", "elsewhere:9092").is_err());
        let mut c = minimal();
        c.idempotent = false;
        c.acks = Acks::None;
        c.extra_client_config.insert("acks".into(), "0".into());
        c.extra_client_config
            .insert("enable.idempotence".into(), "false".into());
        assert!(c.validate().is_ok(), "typed acks: none restated");
        c.acks = Acks::Leader;
        c.extra_client_config.insert("acks".into(), "1".into());
        assert!(c.validate().is_ok(), "typed acks: leader restated");
    }

    #[test]
    fn a_record_may_not_name_the_commit_token_or_an_internal_topic() {
        let mut c = minimal();
        assert!(
            c.check_record_topic("__faucet_commit_token").is_ok(),
            "fixed topic"
        );
        c.topic = KafkaSinkTopic::FromPath {
            path: "$.dest".into(),
            allow_internal_topics: false,
        };
        assert!(c.check_record_topic("orders").is_ok());
        let err = c
            .check_record_topic("__faucet_commit_token")
            .unwrap_err()
            .to_string();
        assert!(err.contains("commit-token"), "{err}");
        assert!(c.check_record_topic("__consumer_offsets").is_err());
        c.topic = KafkaSinkTopic::FromPath {
            path: "$.dest".into(),
            allow_internal_topics: true,
        };
        assert!(c.check_record_topic("__consumer_offsets").is_ok());
        assert!(c.check_record_topic("__faucet_commit_token").is_err());
    }

    #[test]
    fn validate_rejects_zero_max_in_flight() {
        let mut c = minimal();
        c.max_in_flight = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_accepts_non_idempotent_with_acks_leader() {
        let mut c = minimal();
        c.idempotent = false;
        c.acks = Acks::Leader;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn acks_as_str_returns_librdkafka_values() {
        assert_eq!(Acks::None.as_str(), "0");
        assert_eq!(Acks::Leader.as_str(), "1");
        assert_eq!(Acks::All.as_str(), "all");
    }

    #[test]
    fn from_path_topic_round_trips() {
        let t = KafkaSinkTopic::FromPath {
            path: "$.dest".into(),
            allow_internal_topics: false,
        };
        let v = serde_json::to_value(&t).unwrap();
        assert_eq!(v["type"], "from_path");
        assert_eq!(v["path"], "$.dest");
    }

    #[test]
    fn schema_compiles() {
        let _ = schemars::schema_for!(KafkaSinkConfig);
    }

    #[test]
    fn batch_size_defaults_to_default_batch_size() {
        let raw = r#"{
            "brokers": "b:9092",
            "topic": { "type": "fixed", "name": "out" }
        }"#;
        let parsed: KafkaSinkConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(parsed.batch_size, DEFAULT_BATCH_SIZE);
    }

    #[test]
    fn the_in_flight_window_defaults_to_a_whole_page() {
        let raw = r#"{
            "brokers": "b:9092",
            "topic": { "type": "fixed", "name": "out" }
        }"#;
        let parsed: KafkaSinkConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(parsed.max_in_flight, DEFAULT_BATCH_SIZE);
        assert_eq!(parsed.in_flight_window(), DEFAULT_BATCH_SIZE);
    }

    #[test]
    fn the_in_flight_window_is_the_smaller_of_both_caps() {
        let mut c = minimal().with_batch_size(500);
        c.max_in_flight = 1000;
        assert_eq!(c.in_flight_window(), 500);
        c.max_in_flight = 7;
        assert_eq!(c.in_flight_window(), 7);
        let mut unbatched = minimal().with_batch_size(0);
        unbatched.max_in_flight = 250;
        assert_eq!(unbatched.in_flight_window(), 250);
    }

    #[test]
    fn with_batch_size_overrides_default() {
        let c = minimal().with_batch_size(500);
        assert_eq!(c.batch_size, 500);
    }

    #[test]
    fn batch_size_zero_is_accepted_as_no_batching_sentinel() {
        let c = minimal().with_batch_size(0);
        assert_eq!(c.batch_size, 0);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_batch_size_above_max() {
        let c = minimal().with_batch_size(faucet_core::MAX_BATCH_SIZE + 1);
        assert!(c.validate().is_err());
    }

    #[test]
    fn commit_token_defaults_are_set() {
        let raw = r#"{
            "brokers": "b:9092",
            "topic": { "type": "fixed", "name": "out" }
        }"#;
        let c: KafkaSinkConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(c.commit_token_topic, "__faucet_commit_token");
        assert_eq!(c.commit_token_topic_partitions, 1);
        assert_eq!(c.commit_token_topic_replication, -1);
        assert!(c.transactional_id_prefix.is_none());
    }

    #[test]
    fn validate_rejects_empty_commit_token_topic() {
        let mut c = minimal();
        c.commit_token_topic = "  ".into();
        let err = c.validate().unwrap_err();
        assert!(format!("{err}").contains("commit_token_topic"), "{err}");
    }

    #[test]
    fn validate_rejects_zero_commit_token_partitions() {
        let mut c = minimal();
        c.commit_token_topic_partitions = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn commit_token_explicit_values_round_trip() {
        let raw = r#"{
            "brokers": "b:9092",
            "topic": { "type": "fixed", "name": "out" },
            "transactional_id_prefix": "acme",
            "commit_token_topic": "wm",
            "commit_token_topic_partitions": 3,
            "commit_token_topic_replication": 2
        }"#;
        let c: KafkaSinkConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(c.transactional_id_prefix.as_deref(), Some("acme"));
        assert_eq!(c.commit_token_topic, "wm");
        assert_eq!(c.commit_token_topic_partitions, 3);
        assert_eq!(c.commit_token_topic_replication, 2);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_invalid_commit_token_replication() {
        let mut c = minimal();
        c.commit_token_topic_replication = 0;
        assert!(c.validate().is_err());
        c.commit_token_topic_replication = -2;
        assert!(c.validate().is_err());
        c.commit_token_topic_replication = -1; // broker default — allowed
        assert!(c.validate().is_ok());
    }

    #[test]
    fn batch_size_deserializes_from_json() {
        let raw = r#"{
            "brokers": "b:9092",
            "topic": { "type": "fixed", "name": "out" },
            "batch_size": 250
        }"#;
        let parsed: KafkaSinkConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(parsed.batch_size, 250);
    }

    #[test]
    fn exactly_once_block_supersedes_the_deprecated_flat_keys() {
        // Flat-only (the pre-#654 shape) still works.
        let flat: KafkaSinkConfig = serde_json::from_value(serde_json::json!({
            "brokers": "b:9092", "topic": {"type": "fixed", "name": "t"},
            "transactional_id_prefix": "acme",
            "commit_token_topic": "wm",
            "commit_token_topic_partitions": 3
        }))
        .unwrap();
        let eo = flat.exactly_once_spec();
        assert_eq!(eo.transactional_id_prefix.as_deref(), Some("acme"));
        assert_eq!(eo.commit_token_topic, "wm");
        assert_eq!(eo.commit_token_topic_partitions, 3);

        // The block wins wholesale — including resetting a flat key to the
        // block's default, which is the point of "wholesale" rather than a
        // per-field merge that would mix two spellings of one setting.
        let blocked: KafkaSinkConfig = serde_json::from_value(serde_json::json!({
            "brokers": "b:9092", "topic": {"type": "fixed", "name": "t"},
            "commit_token_topic": "flat-wm",
            "exactly_once": { "commit_token_topic": "block-wm" }
        }))
        .unwrap();
        let eo = blocked.exactly_once_spec();
        assert_eq!(eo.commit_token_topic, "block-wm");
        assert!(eo.transactional_id_prefix.is_none());
        assert_eq!(eo.commit_token_topic_partitions, 1, "block default");
        blocked.validate().expect("the grouped shape validates");
    }

    #[test]
    fn validate_reads_the_block_not_the_flat_key() {
        let bad: KafkaSinkConfig = serde_json::from_value(serde_json::json!({
            "brokers": "b:9092", "topic": {"type": "fixed", "name": "t"},
            "exactly_once": { "commit_token_topic": "  " }
        }))
        .unwrap();
        let err = bad
            .validate()
            .expect_err("an empty topic in the block must fail");
        assert!(err.to_string().contains("commit_token_topic"), "{err}");
    }

    /// The exactly-once block is defaulted in two places — serde and
    /// `Default` — and they must agree, or a config that omits the block
    /// behaves differently from one that spells out the defaults.
    #[test]
    fn the_exactly_once_defaults_match_the_serde_defaults() {
        let d = KafkaExactlyOnceSpec::default();
        assert_eq!(d.transactional_id_prefix, None);
        assert_eq!(d.commit_token_topic, "__faucet_commit_token");
        assert_eq!(d.commit_token_topic_partitions, 1);
        // -1 means "use the broker default".
        assert_eq!(d.commit_token_topic_replication, -1);

        let from_serde: KafkaExactlyOnceSpec = serde_json::from_str("{}").expect("empty block");
        assert_eq!(
            from_serde.transactional_id_prefix,
            d.transactional_id_prefix
        );
        assert_eq!(from_serde.commit_token_topic, d.commit_token_topic);
        assert_eq!(
            from_serde.commit_token_topic_partitions,
            d.commit_token_topic_partitions
        );
        assert_eq!(
            from_serde.commit_token_topic_replication,
            d.commit_token_topic_replication
        );
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: KafkaSinkConfig = serde_json::from_value(
            serde_json::json!({"brokers": "b:9092", "topic": {"type": "fixed", "name": "out"}}),
        )
        .unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
    }
}

#[cfg(test)]
mod debug_redaction_tests {
    use super::*;

    #[test]
    fn debug_never_prints_secrets() {
        let v: KafkaSinkConfig = serde_json::from_str(r#"{"brokers":"b:9092","topic":{"type":"fixed","name":"t"},"auth":{"type":"sasl_plain","config":{"username":"u","password":"S3CRET-1"}},"extra_client_config":{"sasl.password":"S3CRET-2"}}"#).unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
    }
}

#[cfg(test)]
mod client_override_tests {
    use super::*;
    use faucet_core::resolve::{ReferencePolicy, ResourceKind, UrlSyntax, annotated_resources};

    #[test]
    fn kafka_client_overrides_follow_the_reference_policy() {
        let schema = serde_json::to_value(schemars::schema_for!(KafkaSinkConfig)).unwrap();
        let config = serde_json::json!({"extra_client_config": {
            "bootstrap.servers": "ok.example.com:9092,169.254.169.254:9092",
            "metadata.broker.list": "ok.example.com:9092",
            "sasl.oauthbearer.token.endpoint.url": "http://169.254.169.254/token",
            "ssl.ca.location": "/etc/ssl/ca.pem",
            "sasl.kerberos.keytab": "/etc/krb5.keytab",
            "plugin.library.paths": "/tmp/x.so",
            "sasl.kerberos.kinit.cmd": "kinit",
            "ssl.engine.location": "/tmp/engine.so",
            "linger.ms": "5"
        }});
        let found = annotated_resources(&schema, &config);
        let kind = |k: &str| {
            found
                .iter()
                .find(|r| r.pointer == format!("/extra_client_config/{k}"))
                .map(|r| (r.kind, r.syntax))
        };
        assert_eq!(
            kind("bootstrap.servers"),
            Some((ResourceKind::Url, Some(UrlSyntax::UrlList)))
        );
        assert_eq!(
            kind("metadata.broker.list"),
            Some((ResourceKind::Url, Some(UrlSyntax::UrlList)))
        );
        assert_eq!(
            kind("sasl.oauthbearer.token.endpoint.url"),
            Some((ResourceKind::Url, None))
        );
        assert_eq!(kind("ssl.ca.location"), Some((ResourceKind::Path, None)));
        assert_eq!(
            kind("sasl.kerberos.keytab"),
            Some((ResourceKind::Path, None))
        );
        for k in [
            "plugin.library.paths",
            "sasl.kerberos.kinit.cmd",
            "ssl.engine.location",
        ] {
            assert_eq!(kind(k), Some((ResourceKind::Command, None)), "{k}");
        }
        assert_eq!(kind("linger.ms"), None);
        let open = ReferencePolicy::open().with_subprocess(false);
        for r in &found {
            let refused = open.check(r).is_err();
            let expected = r.kind == ResourceKind::Command || r.value.contains("169.254.169.254");
            assert_eq!(refused, expected, "{}", r.pointer);
        }
        assert!(!faucet_core::resolve::declares(
            &schema,
            ResourceKind::Command
        ));
    }

    #[test]
    fn kafka_client_overrides_without_resources_still_load() {
        let schema = serde_json::to_value(schemars::schema_for!(KafkaSinkConfig)).unwrap();
        let config = serde_json::json!({"extra_client_config": {
            "linger.ms": "5",
            "ssl.endpoint.identification.algorithm": "https",
            "security.protocol": "SASL_SSL"
        }});
        assert!(annotated_resources(&schema, &config).is_empty());
    }
}
