//! Configuration for the RabbitMQ sink.

use faucet_common_rabbitmq::{RabbitMqConnectionConfig, RabbitMqExchangeKind, RabbitMqValueFormat};
use faucet_core::{DEFAULT_BATCH_SIZE, FaucetError};
use jsonpath_rust::JsonPath;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

fn default_true() -> bool {
    true
}

/// Configuration for [`RabbitMqSink`](crate::RabbitMqSink).
///
/// Exactly one of `routing_key` (static), `routing_key_field` (top-level
/// record field) or `routing_key_jsonpath` (JSONPath into the record) selects
/// each message's routing key. With the default exchange (`""`) the routing
/// key is the destination queue name.
///
/// ```yaml
/// url: "amqp://guest:guest@127.0.0.1:5672/%2f"
/// exchange: events
/// exchange_kind: topic
/// routing_key_field: event_type
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RabbitMqSinkConfig {
    /// Connection settings.
    #[serde(flatten)]
    pub connection: RabbitMqConnectionConfig,

    /// Exchange to publish to. Defaults to `""`, the default exchange, which
    /// routes each message to the queue named by its routing key.
    #[serde(default)]
    pub exchange: String,

    /// When set, `exchange` is declared (durable) with this type before the
    /// first publish; otherwise it must already exist. Not allowed with the
    /// default exchange.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_kind: Option<RabbitMqExchangeKind>,

    /// Static routing key for every message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_key: Option<String>,

    /// Top-level record field whose value (string, number or bool) is the
    /// routing key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_key_field: Option<String>,

    /// JSONPath (e.g. `$.meta.route`) whose first match is the routing key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_key_jsonpath: Option<String>,

    /// How records encode into message bodies. Defaults to `json`.
    #[serde(default)]
    pub value_format: RabbitMqValueFormat,

    /// Publish with delivery mode 2 (persisted to disk on durable queues).
    /// Defaults to `true`.
    #[serde(default = "default_true")]
    pub persistent: bool,

    /// Publish with the `mandatory` flag: a message no queue is bound to
    /// receive is returned by the broker and surfaces as a per-row error
    /// (DLQ-routable) instead of being silently dropped. Takes effect with
    /// `confirm` (returns are matched to rows through the confirms) and is
    /// ignored without it. Defaults to `true`.
    #[serde(default = "default_true")]
    pub mandatory: bool,

    /// Seconds one publish group (its publishes and their confirms) may take
    /// — a broker under a memory or disk alarm blocks publishers indefinitely.
    /// On a timeout the rows not yet confirmed fail with a `timeout`-class row
    /// error: a `resilience.poison` policy resubmits them, otherwise they go
    /// to the DLQ; earlier groups keep their outcomes. Default `60`.
    #[serde(default = "default_publish_timeout_secs")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub publish_timeout_secs: u64,

    /// Enable publisher confirms: every batch waits for the broker to
    /// acknowledge each message before the write returns. Defaults to `true`
    /// (the reliable setting — without it a broker-side failure is invisible).
    #[serde(default = "default_true")]
    pub confirm: bool,

    /// Messages published before waiting on their confirms. Defaults to
    /// [`DEFAULT_BATCH_SIZE`]. `0` publishes the whole batch handed over by
    /// the pipeline at once.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
}

/// How the routing key is derived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RoutingKey {
    Static(String),
    Field(String),
    JsonPath(String),
}

fn default_publish_timeout_secs() -> u64 {
    60
}

impl RabbitMqSinkConfig {
    /// `mandatory` as published: only with publisher confirms, which is how
    /// a returned message is matched to its row (#789 MSG-75).
    pub fn effective_mandatory(&self) -> bool {
        self.mandatory && self.confirm
    }

    /// A sink publishing to the default exchange with a static routing key —
    /// i.e. straight into the queue named `queue`.
    pub fn to_queue(queue: impl Into<String>) -> Self {
        Self {
            connection: RabbitMqConnectionConfig::default(),
            exchange: String::new(),
            exchange_kind: None,
            routing_key: Some(queue.into()),
            routing_key_field: None,
            routing_key_jsonpath: None,
            value_format: RabbitMqValueFormat::default(),
            persistent: true,
            mandatory: true,
            publish_timeout_secs: default_publish_timeout_secs(),
            confirm: true,
            batch_size: DEFAULT_BATCH_SIZE,
        }
    }

    pub(crate) fn routing(&self) -> Result<RoutingKey, FaucetError> {
        match (
            &self.routing_key,
            &self.routing_key_field,
            &self.routing_key_jsonpath,
        ) {
            (Some(k), None, None) => Ok(RoutingKey::Static(k.clone())),
            (None, Some(f), None) => Ok(RoutingKey::Field(f.clone())),
            (None, None, Some(p)) => Ok(RoutingKey::JsonPath(p.clone())),
            _ => Err(FaucetError::Config(
                "rabbitmq sink: set exactly one of `routing_key`, `routing_key_field` or \
                 `routing_key_jsonpath`"
                    .into(),
            )),
        }
    }

    /// Validate the config (pure — no I/O).
    pub fn validate(&self) -> Result<(), FaucetError> {
        self.connection.validate()?;
        match self.routing()? {
            RoutingKey::Static(k) => {
                if k.is_empty() && self.exchange.is_empty() {
                    return Err(FaucetError::Config(
                        "rabbitmq sink: an empty `routing_key` on the default exchange routes \
                         nowhere — name the destination queue"
                            .into(),
                    ));
                }
                if k.len() > 255 {
                    return Err(FaucetError::Config(
                        "rabbitmq sink: `routing_key` exceeds 255 bytes".into(),
                    ));
                }
            }
            RoutingKey::Field(f) if f.trim().is_empty() => {
                return Err(FaucetError::Config(
                    "rabbitmq sink: `routing_key_field` must not be empty".into(),
                ));
            }
            RoutingKey::JsonPath(p) => {
                Value::Null.query(&p).map_err(|e| {
                    FaucetError::Config(format!(
                        "rabbitmq sink: invalid `routing_key_jsonpath` '{p}': {e}"
                    ))
                })?;
            }
            RoutingKey::Field(_) => {}
        }
        if self.exchange.len() > 255 {
            return Err(FaucetError::Config(
                "rabbitmq sink: `exchange` exceeds 255 bytes".into(),
            ));
        }
        if self.exchange.is_empty() && self.exchange_kind.is_some() {
            return Err(FaucetError::Config(
                "rabbitmq sink: `exchange_kind` cannot be set for the default exchange (`\"\"`)"
                    .into(),
            ));
        }
        if self.publish_timeout_secs == 0 {
            return Err(FaucetError::Config(
                "rabbitmq sink: `publish_timeout_secs` must be greater than 0".into(),
            ));
        }
        faucet_core::validate_batch_size(self.batch_size)?;
        Ok(())
    }
}

impl RabbitMqSinkConfig {
    /// What a failed batch write leaves behind (#737): publishes and confirms run per group.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::BestEffort
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn to_queue_is_valid() {
        let c = RabbitMqSinkConfig::to_queue("orders");
        assert!(c.validate().is_ok());
        assert_eq!(c.routing().unwrap(), RoutingKey::Static("orders".into()));
    }

    #[test]
    fn deserializes_with_defaults() {
        let c: RabbitMqSinkConfig = serde_json::from_value(json!({
            "url": "amqp://broker",
            "exchange": "events",
            "exchange_kind": "topic",
            "routing_key_field": "kind"
        }))
        .unwrap();
        assert!(c.persistent && c.confirm && c.mandatory);
        assert_eq!(c.publish_timeout_secs, 60);
        assert!(c.effective_mandatory());
        assert_eq!(c.value_format, RabbitMqValueFormat::Json);
        assert_eq!(c.batch_size, DEFAULT_BATCH_SIZE);
        assert_eq!(c.routing().unwrap(), RoutingKey::Field("kind".into()));
        assert!(c.validate().is_ok());
    }

    #[test]
    fn exactly_one_routing_source() {
        let mut c = RabbitMqSinkConfig::to_queue("q");
        c.routing_key_field = Some("f".into());
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("exactly one")
        );
        c.routing_key = None;
        c.routing_key_field = None;
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("exactly one")
        );
        c.routing_key_jsonpath = Some("$.a.b".into());
        assert_eq!(c.routing().unwrap(), RoutingKey::JsonPath("$.a.b".into()));
        assert!(c.validate().is_ok());
    }

    #[test]
    fn rejects_bad_routing_values() {
        let mut c = RabbitMqSinkConfig::to_queue("");
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("routes nowhere")
        );
        c.exchange = "fanout-ex".into();
        assert!(
            c.validate().is_ok(),
            "empty key is fine on a named exchange"
        );
        c.routing_key = Some("x".repeat(256));
        assert!(c.validate().unwrap_err().to_string().contains("255"));
        c.routing_key = None;
        c.routing_key_field = Some(" ".into());
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("routing_key_field")
        );
        c.routing_key_field = None;
        c.routing_key_jsonpath = Some("$[".into());
        assert!(c.validate().unwrap_err().to_string().contains("jsonpath"));
    }

    #[test]
    fn exchange_rules() {
        let mut c = RabbitMqSinkConfig::to_queue("q");
        c.exchange_kind = Some(RabbitMqExchangeKind::Direct);
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("default exchange")
        );
        c.exchange = "x".repeat(256);
        assert!(c.validate().unwrap_err().to_string().contains("255"));
    }

    // `mandatory` now defaults to true, so `confirm: false` with the default
    // must stay valid: mandatory is ignored without confirms instead of
    // refusing the config (the old `mandatory_requires_confirm`).
    #[test]
    fn mandatory_takes_effect_only_with_confirm() {
        let mut c = RabbitMqSinkConfig::to_queue("q");
        c.confirm = false;
        assert!(c.validate().is_ok());
        assert!(!c.effective_mandatory());
        c.confirm = true;
        assert!(c.effective_mandatory());
        c.publish_timeout_secs = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_batch_size_over_max_and_bad_connection() {
        let mut c = RabbitMqSinkConfig::to_queue("q");
        c.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        assert!(matches!(c.validate(), Err(FaucetError::Config(_))));
        let mut c = RabbitMqSinkConfig::to_queue("q");
        c.connection.connect_timeout_secs = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn schema_compiles() {
        let _ = schemars::schema_for!(RabbitMqSinkConfig);
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: RabbitMqSinkConfig = serde_json::from_value(
            serde_json::json!({"url": "amqp://broker", "exchange": "events"}),
        )
        .unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
    }
}
