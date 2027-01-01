//! Configuration types for the Kafka source.

use faucet_common_kafka::{KafkaAuth, KafkaValueFormat, OnDecodeError};
use faucet_core::{DEFAULT_BATCH_SIZE, FaucetError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(extend("x-faucet-follows-servers" = true))]
pub struct KafkaSourceConfig {
    /// Comma-separated bootstrap server list, e.g. `"broker1:9092,broker2:9092"`.
    #[schemars(extend("x-faucet-resource" = "url", "x-faucet-url-syntax" = "url-list"))]
    pub brokers: String,
    /// One or more topics to subscribe to.
    pub topics: Vec<String>,
    /// Consumer group ID; required by librdkafka and used for partition assignment.
    pub group_id: String,
    #[serde(default)]
    /// How to authenticate to the brokers. Defaults to `none` (PLAINTEXT) —
    /// override for SASL/TLS clusters.
    pub auth: KafkaAuth,
    #[serde(default)]
    /// How to decode the message **value**. Defaults to `json`; the
    /// schema-registry formats need the `kafka-schema-registry` feature.
    pub value_format: KafkaValueFormat,
    /// Format for the message key. `None` (the default) decodes key bytes as
    /// UTF-8 (or `null` if there is no key on the message).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_format: Option<KafkaValueFormat>,
    #[serde(default)]
    /// Where to start when the group has no committed offset: `latest`
    /// (default) consumes only new messages, `earliest` replays the retained
    /// log. Ignored once a bookmark or committed offset exists.
    pub auto_offset_reset: OffsetReset,
    /// Stop after this many messages have been consumed.
    /// At least one of `max_messages` and `idle_timeout` must be set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_messages: Option<usize>,
    /// Stop after this many seconds of no new messages.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "faucet_core::config::duration_secs_option"
    )]
    #[schemars(with = "Option<u64>")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub idle_timeout: Option<Duration>,
    /// Single-poll timeout (advisory). Default 1 second.
    #[serde(
        default = "default_poll_timeout",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub poll_timeout: Duration,
    /// How long, in seconds, partition assignment may keep retrying the
    /// broker lookups that decide where each partition starts (the group's
    /// committed offsets and, for a partition with none, the log start or
    /// end that `auto_offset_reset` names). Within this window a failed
    /// lookup is retried; once it passes the run fails with an error rather
    /// than start a partition at the live log tip, which would silently skip
    /// the records produced since the last bookmark. `0` makes exactly one
    /// attempt. The lookups run inside the group rebalance, so the value is
    /// capped at 60 to avoid holding it. Default 15.
    #[serde(
        default = "default_start_offset_lookup",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub start_offset_lookup_secs: Duration,
    /// Kafka `session.timeout.ms`. Default 30 seconds.
    #[serde(
        default = "default_session_timeout",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub session_timeout: Duration,
    #[serde(default)]
    /// What a message that fails to decode does: fail the run (default), or
    /// skip the message and continue.
    pub on_decode_error: OnDecodeError,
    /// Raw librdkafka client properties to pass through, applied after
    /// `auth` and the typed fields. Use with care.
    ///
    /// Options faucet sets itself are refused when their value disagrees
    /// with it: `bootstrap.servers` / `metadata.broker.list` (use `brokers`),
    /// `group.id` (use `group_id`), `auto.offset.reset` (use
    /// `auto_offset_reset`), `enable.auto.commit` (must stay `false`: offsets
    /// are committed only after a page is written) and `isolation.level`
    /// (must stay `read_committed`). Restating faucet's own value is allowed.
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
    /// Messages per emitted [`StreamPage`](faucet_core::StreamPage). Messages
    /// drained from the consumer are accumulated into an in-memory buffer and
    /// yielded whenever the buffer reaches this size or the idle window flushes
    /// a partially-filled buffer. Defaults to [`DEFAULT_BATCH_SIZE`].
    ///
    /// `batch_size = 0` is the "drain-entire-run-window" sentinel: the source
    /// accumulates **every** message produced by the run (until `max_messages`
    /// or `idle_timeout` fires) into a single page before yielding. This
    /// defeats the point of streaming and exists only for tests or one-shot
    /// drain scenarios; prefer a finite `batch_size` for production pipelines
    /// so each batch is durably committed via the state store as soon as the
    /// sink confirms the write.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
}

impl std::fmt::Debug for KafkaSourceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        faucet_core::util::fmt_redacted(
            f,
            "KafkaSourceConfig",
            self,
            &["password", "key_password", "extra_client_config"],
        )
    }
}

/// A comma-separated broker list, entries trimmed.
fn broker_list(list: &str) -> Vec<&str> {
    list.split(',')
        .map(str::trim)
        .filter(|b| !b.is_empty())
        .collect()
}

fn default_start_offset_lookup() -> Duration {
    Duration::from_secs(15)
}

/// The longest `start_offset_lookup_secs` accepted: the lookups run inside the
/// group rebalance callback.
pub const MAX_START_OFFSET_LOOKUP: Duration = Duration::from_secs(60);

fn default_poll_timeout() -> Duration {
    Duration::from_secs(1)
}

fn default_session_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OffsetReset {
    Earliest,
    #[default]
    Latest,
}

impl OffsetReset {
    #[allow(dead_code)] // used by KafkaSource::new in Task 13
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            OffsetReset::Earliest => "earliest",
            OffsetReset::Latest => "latest",
        }
    }
}

impl KafkaSourceConfig {
    /// Validate the config at construction time. Called by `KafkaSource::new`.
    pub fn validate(&self) -> Result<(), FaucetError> {
        if self.brokers.trim().is_empty() {
            return Err(FaucetError::Config(
                "kafka source: brokers must not be empty".into(),
            ));
        }
        if self.topics.is_empty() {
            return Err(FaucetError::Config(
                "kafka source: topics must contain at least one entry".into(),
            ));
        }
        if self.group_id.trim().is_empty() {
            return Err(FaucetError::Config(
                "kafka source: group_id must not be empty".into(),
            ));
        }
        if self.max_messages.is_none() && self.idle_timeout.is_none() {
            return Err(FaucetError::Config(
                "kafka source: at least one of max_messages or idle_timeout must be set".into(),
            ));
        }
        if self.max_messages == Some(0) {
            return Err(FaucetError::Config(
                "kafka source: max_messages must be greater than 0".into(),
            ));
        }
        if self.idle_timeout.is_some_and(|d| d.is_zero()) {
            return Err(FaucetError::Config(
                "kafka source: idle_timeout must be greater than 0".into(),
            ));
        }
        if self.poll_timeout.is_zero() {
            return Err(FaucetError::Config(
                "kafka source: poll_timeout must be greater than 0".into(),
            ));
        }
        if self.start_offset_lookup_secs > MAX_START_OFFSET_LOOKUP {
            return Err(FaucetError::Config(format!(
                "kafka source: start_offset_lookup_secs must be at most {} (the lookups hold \
                 the group rebalance while they retry)",
                MAX_START_OFFSET_LOOKUP.as_secs()
            )));
        }
        faucet_core::validate_batch_size(self.batch_size)?;
        self.check_owned_client_keys()
    }

    /// Refuse `extra_client_config` entries that disagree with the options
    /// faucet sets from the typed fields (or that delivery depends on).
    fn check_owned_client_keys(&self) -> Result<(), FaucetError> {
        use faucet_common_kafka::OwnedKey;
        let brokers = broker_list(&self.brokers);
        let group = self.group_id.trim();
        let reset = self.auto_offset_reset;
        let same_brokers = |v: &str| broker_list(v) == brokers;
        let same_group = |v: &str| v == group;
        let same_reset = |v: &str| {
            let v = v.to_ascii_lowercase();
            match reset {
                OffsetReset::Earliest => {
                    matches!(v.as_str(), "earliest" | "smallest" | "beginning")
                }
                OffsetReset::Latest => matches!(v.as_str(), "latest" | "largest" | "end"),
            }
        };
        let no_auto_commit = |v: &str| v.eq_ignore_ascii_case("false");
        let read_committed = |v: &str| v.eq_ignore_ascii_case("read_committed");
        faucet_common_kafka::check_owned_keys(
            "kafka source",
            &self.extra_client_config,
            &[
                OwnedKey {
                    keys: &["bootstrap.servers", "metadata.broker.list"],
                    accepts: &same_brokers,
                    owner: "set `brokers` instead",
                },
                OwnedKey {
                    keys: &["group.id"],
                    accepts: &same_group,
                    owner: "set `group_id` instead",
                },
                OwnedKey {
                    keys: &["auto.offset.reset"],
                    accepts: &same_reset,
                    owner: "set `auto_offset_reset` instead",
                },
                OwnedKey {
                    keys: &["enable.auto.commit"],
                    accepts: &no_auto_commit,
                    owner: "faucet commits offsets only after a page is written, so it must stay `false`",
                },
                OwnedKey {
                    keys: &["isolation.level"],
                    accepts: &read_committed,
                    owner: "faucet reads only committed transactional records, so it must stay `read_committed`",
                },
            ],
        )
    }

    /// Set the per-page message count for
    /// [`Source::stream_pages`](faucet_core::Source::stream_pages).
    ///
    /// Pass `0` to drain the entire run window (until `max_messages` or
    /// `idle_timeout` fires) into a single [`StreamPage`](faucet_core::StreamPage).
    /// This is only useful for tests or one-shot drain scenarios — it negates
    /// the streaming benefit of incremental sink writes plus per-page
    /// bookmark persistence.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn every_false_spelling_turns_verification_off_and_is_gated() {
        let schema = serde_json::to_value(schemars::schema_for!(KafkaSourceConfig)).unwrap();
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
    use serde_json::json;

    fn minimal_config() -> KafkaSourceConfig {
        KafkaSourceConfig {
            brokers: "localhost:9092".into(),
            topics: vec!["orders".into()],
            group_id: "test-group".into(),
            auth: KafkaAuth::None,
            value_format: KafkaValueFormat::Json,
            key_format: None,
            auto_offset_reset: OffsetReset::Latest,
            max_messages: Some(10),
            idle_timeout: None,
            poll_timeout: Duration::from_secs(1),
            start_offset_lookup_secs: Duration::from_secs(15),
            session_timeout: Duration::from_secs(30),
            on_decode_error: OnDecodeError::Fail,
            extra_client_config: BTreeMap::new(),
            batch_size: DEFAULT_BATCH_SIZE,
        }
    }

    #[test]
    fn extra_client_config_may_not_disagree_with_owned_options() {
        let with = |k: &str, v: &str| {
            let mut c = minimal_config();
            c.extra_client_config.insert(k.into(), v.into());
            c.validate()
        };
        assert!(with("fetch.min.bytes", "1").is_ok());
        assert!(with("enable.auto.commit", "false").is_ok());
        assert!(with("isolation.level", "READ_COMMITTED").is_ok());
        assert!(with("group.id", &minimal_config().group_id).is_ok());
        assert!(with("bootstrap.servers", &minimal_config().brokers).is_ok());
        let err = with("enable.auto.commit", "true").unwrap_err().to_string();
        assert!(
            err.contains("extra_client_config.enable.auto.commit"),
            "{err}"
        );
        assert!(with("isolation.level", "read_uncommitted").is_err());
        assert!(with("group.id", "someone-else").is_err());
        assert!(with("metadata.broker.list", "elsewhere:9092").is_err());
        assert!(with("auto.offset.reset", "flip-a-coin").is_err());
    }

    #[test]
    fn start_offset_lookup_defaults_to_fifteen_seconds_and_is_bounded() {
        let parsed: KafkaSourceConfig = serde_json::from_value(json!({
            "brokers": "b:9092", "topics": ["t"], "group_id": "g", "max_messages": 1
        }))
        .unwrap();
        assert_eq!(parsed.start_offset_lookup_secs, Duration::from_secs(15));

        let mut c = minimal_config();
        c.start_offset_lookup_secs = Duration::ZERO;
        assert!(c.validate().is_ok(), "0 = exactly one attempt");
        c.start_offset_lookup_secs = Duration::from_secs(60);
        assert!(c.validate().is_ok());
        c.start_offset_lookup_secs = Duration::from_secs(61);
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("start_offset_lookup_secs"), "{err}");

        let round: KafkaSourceConfig =
            serde_json::from_value(serde_json::to_value(minimal_config()).unwrap()).unwrap();
        assert_eq!(round.start_offset_lookup_secs, Duration::from_secs(15));
    }

    #[test]
    fn zero_limits_and_intervals_are_refused() {
        let mut c = minimal_config();
        c.max_messages = Some(0);
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("max_messages")
        );
        let mut c = minimal_config();
        c.idle_timeout = Some(Duration::ZERO);
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("idle_timeout")
        );
        let mut c = minimal_config();
        c.poll_timeout = Duration::ZERO;
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("poll_timeout")
        );
    }

    #[test]
    fn validate_accepts_minimal_config() {
        assert!(minimal_config().validate().is_ok());
    }

    #[test]
    fn validate_rejects_empty_brokers() {
        let mut c = minimal_config();
        c.brokers = "".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_empty_topics() {
        let mut c = minimal_config();
        c.topics = vec![];
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_empty_group_id() {
        let mut c = minimal_config();
        c.group_id = "  ".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_no_termination_condition() {
        let mut c = minimal_config();
        c.max_messages = None;
        c.idle_timeout = None;
        let err = c.validate().unwrap_err();
        assert!(format!("{err}").contains("max_messages or idle_timeout"));
    }

    #[test]
    fn validate_accepts_idle_timeout_only() {
        let mut c = minimal_config();
        c.max_messages = None;
        c.idle_timeout = Some(Duration::from_secs(5));
        assert!(c.validate().is_ok());
    }

    #[test]
    fn deserialize_from_yaml_like_json() {
        let j = json!({
            "brokers": "broker:9092",
            "topics": ["t1"],
            "group_id": "g",
            "value_format": {"type": "json"},
            "max_messages": 100
        });
        let parsed: KafkaSourceConfig = serde_json::from_value(j).unwrap();
        assert_eq!(parsed.topics, vec!["t1"]);
        assert_eq!(parsed.max_messages, Some(100));
        assert!(matches!(parsed.auth, KafkaAuth::None));
        assert_eq!(parsed.auto_offset_reset, OffsetReset::Latest);
    }

    #[test]
    fn schema_for_config_compiles() {
        let _ = schemars::schema_for!(KafkaSourceConfig);
    }

    #[test]
    fn offset_reset_as_str() {
        assert_eq!(OffsetReset::Earliest.as_str(), "earliest");
        assert_eq!(OffsetReset::Latest.as_str(), "latest");
    }

    #[test]
    fn batch_size_defaults_to_default_batch_size() {
        let j = json!({
            "brokers": "broker:9092",
            "topics": ["t1"],
            "group_id": "g",
            "max_messages": 100,
        });
        let parsed: KafkaSourceConfig = serde_json::from_value(j).unwrap();
        assert_eq!(parsed.batch_size, faucet_core::DEFAULT_BATCH_SIZE);
    }

    #[test]
    fn with_batch_size_overrides_default() {
        let config = minimal_config().with_batch_size(500);
        assert_eq!(config.batch_size, 500);
    }

    #[test]
    fn batch_size_zero_is_accepted_as_drain_window_sentinel() {
        let config = minimal_config().with_batch_size(0);
        assert_eq!(config.batch_size, 0);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn validate_rejects_batch_size_above_max() {
        let config = minimal_config().with_batch_size(faucet_core::MAX_BATCH_SIZE + 1);
        let err = config.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[test]
    fn batch_size_deserializes_from_json() {
        let j = json!({
            "brokers": "broker:9092",
            "topics": ["t1"],
            "group_id": "g",
            "max_messages": 100,
            "batch_size": 250,
        });
        let parsed: KafkaSourceConfig = serde_json::from_value(j).unwrap();
        assert_eq!(parsed.batch_size, 250);
    }
}

#[cfg(test)]
mod debug_redaction_tests {
    use super::*;

    #[test]
    fn debug_never_prints_secrets() {
        let v: KafkaSourceConfig = serde_json::from_str(r#"{"brokers":"b:9092","topics":["t"],"group_id":"g","auth":{"type":"sasl_plain","config":{"username":"u","password":"S3CRET-1"}},"extra_client_config":{"sasl.password":"S3CRET-2"}}"#).unwrap();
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
        let schema = serde_json::to_value(schemars::schema_for!(KafkaSourceConfig)).unwrap();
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
        let schema = serde_json::to_value(schemars::schema_for!(KafkaSourceConfig)).unwrap();
        let config = serde_json::json!({"extra_client_config": {
            "linger.ms": "5",
            "ssl.endpoint.identification.algorithm": "https",
            "security.protocol": "SASL_SSL"
        }});
        assert!(annotated_resources(&schema, &config).is_empty());
    }
}
