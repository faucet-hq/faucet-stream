//! Configuration for the Kinesis sink. No I/O here.

use faucet_common_kinesis::KinesisCredentials;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Kinesis hard limit: `PutRecords` accepts at most 500 entries per request.
pub const MAX_ENTRIES_PER_REQUEST: usize = 500;
/// Kinesis hard limit: 1 MiB per record (data + partition key).
pub const MAX_RECORD_BYTES: usize = 1_048_576;
/// Kinesis hard limit: 5 MiB per `PutRecords` request.
pub const MAX_REQUEST_BYTES: usize = 5_242_880;

/// How each record's Kinesis partition key is derived.
///
/// Serializes as `{ type: <strategy>, … }` (snake_case discriminators).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PartitionKey {
    /// A fresh UUID v4 per record — uniform shard spread, no ordering.
    #[default]
    Random,
    /// A top-level field's value, stringified. A record missing the field
    /// (or with a null / container value) fails per-record (DLQ-routable).
    Field {
        /// Top-level field name.
        name: String,
    },
    /// A dot-path into the record (`a.b.c` — object keys only), stringified.
    Jsonpath {
        /// Dot path, e.g. `user.id`.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        path: String,
    },
    /// The dot-path value MD5-hashed for even distribution over hot keys.
    Hash {
        /// Dot path, e.g. `event.id`.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        path: String,
    },
    /// A constant key — every record lands in one shard (rarely correct).
    Static {
        /// The constant partition key.
        value: String,
    },
}

/// Optional explicit hash key override (routes by hash instead of the
/// partition key's MD5).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ExplicitHashKey {
    /// No override (route by the partition key).
    #[default]
    None,
    /// A top-level field's value (must stringify to a 0..2^128 integer).
    Field {
        /// Top-level field name.
        name: String,
    },
    /// A dot-path into the record.
    Jsonpath {
        /// Dot path, e.g. `routing.hash_key`.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        path: String,
    },
}

/// How each record is encoded into the Kinesis `Data` blob.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ValueFormat {
    /// Serialize the whole record as JSON bytes.
    #[default]
    Json,
    /// The record must be a JSON string → raw UTF-8 bytes.
    String,
    /// The record must be a base64 JSON string → decoded bytes.
    Bytes,
}

/// Configuration for [`KinesisSink`](crate::KinesisSink).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KinesisSinkConfig {
    /// Kinesis Data Stream name.
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub stream_name: String,
    /// AWS region. `None` uses the SDK default chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-destination" = "connection"))]
    pub region: Option<String>,
    /// Custom endpoint URL for LocalStack / VPC endpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-resource" = "url", "x-faucet-destination" = "connection"))]
    pub endpoint_url: Option<String>,
    /// AWS credentials. Defaults to the SDK default provider chain.
    #[serde(default)]
    pub credentials: KinesisCredentials,

    /// Partition-key derivation strategy. Default: `random`.
    #[serde(default)]
    pub partition_key: PartitionKey,
    /// Optional explicit hash-key override.
    #[serde(default)]
    pub explicit_hash_key: ExplicitHashKey,
    /// Record payload encoding. Default: `json`.
    #[serde(default)]
    pub value_format: ValueFormat,

    /// Max entries per `PutRecords` request (1–500). Default 500.
    ///
    /// **The house `batch_size = 0` "no batching" sentinel does not apply
    /// here** — `PutRecords` caps a request at 500 entries, so an unbatched
    /// whole-page request is not expressible. `0` (and anything above 500) is
    /// rejected at config load; pages larger than `batch_size` are re-chunked
    /// into several requests (also re-chunked to stay under
    /// [`Self::max_request_bytes`]).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Per-record size ceiling in bytes (data + partition key; ≤ 1 MiB).
    /// Oversized records fail per-record (DLQ-routable), never sent.
    #[serde(default = "default_max_record_bytes")]
    pub max_record_size_bytes: usize,
    /// Per-request size ceiling in bytes (≤ 5 MiB); batches re-chunk to it.
    #[serde(default = "default_max_request_bytes")]
    pub max_request_bytes: usize,

    /// Bounded concurrent in-flight `PutRecords` requests. Default 4.
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    /// Per-record retry for partial failures, grouped (#654 M20). When
    /// present it supersedes the three deprecated flat `retry_*` keys below.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<faucet_core::retry::PartialRetrySpec>,
    /// **Deprecated** — use `retry.max_attempts`.
    ///
    /// Per-record retry budget for partial failures. Default 5.
    #[serde(default = "default_retry_max_attempts")]
    pub retry_max_attempts: usize,
    /// **Deprecated** — use `retry.initial_backoff_ms`.
    ///
    /// Initial retry backoff (milliseconds). Default 100.
    #[serde(default = "default_retry_initial_backoff_ms")]
    #[schemars(extend("x-faucet-unit" = "milliseconds"))]
    pub retry_initial_backoff_ms: u64,
    /// **Deprecated** — use `retry.max_backoff_ms`.
    ///
    /// Backoff ceiling (milliseconds). Default 30000.
    #[serde(default = "default_retry_max_backoff_ms")]
    #[schemars(extend("x-faucet-unit" = "milliseconds"))]
    pub retry_max_backoff_ms: u64,
}

fn default_batch_size() -> usize {
    MAX_ENTRIES_PER_REQUEST
}
fn default_max_record_bytes() -> usize {
    MAX_RECORD_BYTES
}
fn default_max_request_bytes() -> usize {
    MAX_REQUEST_BYTES
}
fn default_concurrency() -> usize {
    4
}
fn default_retry_max_attempts() -> usize {
    5
}
fn default_retry_initial_backoff_ms() -> u64 {
    100
}
fn default_retry_max_backoff_ms() -> u64 {
    30_000
}

impl KinesisSinkConfig {
    /// The effective per-record retry budget: the `retry:` block when present,
    /// otherwise the three deprecated flat `retry_*` keys (#654 M20).
    ///
    /// The block wins wholesale — a flat key has a default, so "was it set?"
    /// is not observable, and a per-field merge would silently mix two
    /// spellings of one setting.
    pub fn retry_spec(&self) -> faucet_core::retry::PartialRetrySpec {
        self.retry
            .clone()
            .unwrap_or(faucet_core::retry::PartialRetrySpec {
                max_attempts: self.retry_max_attempts,
                initial_backoff_ms: self.retry_initial_backoff_ms,
                max_backoff_ms: self.retry_max_backoff_ms,
            })
    }

    /// Minimal config with defaults for everything but the stream name.
    pub fn new(stream_name: impl Into<String>) -> Self {
        Self {
            stream_name: stream_name.into(),
            region: None,
            endpoint_url: None,
            credentials: KinesisCredentials::default(),
            partition_key: PartitionKey::default(),
            explicit_hash_key: ExplicitHashKey::default(),
            value_format: ValueFormat::default(),
            batch_size: default_batch_size(),
            max_record_size_bytes: default_max_record_bytes(),
            max_request_bytes: default_max_request_bytes(),
            concurrency: default_concurrency(),
            retry: None,
            retry_max_attempts: default_retry_max_attempts(),
            retry_initial_backoff_ms: default_retry_initial_backoff_ms(),
            retry_max_backoff_ms: default_retry_max_backoff_ms(),
        }
    }

    /// Fail-fast validation, called from `KinesisSink::new`.
    pub fn validate(&self) -> Result<(), faucet_core::FaucetError> {
        use faucet_core::FaucetError;
        if self.stream_name.trim().is_empty() {
            return Err(FaucetError::Config(
                "kinesis sink: stream_name must not be empty".into(),
            ));
        }
        if self.batch_size == 0 || self.batch_size > MAX_ENTRIES_PER_REQUEST {
            return Err(FaucetError::Config(format!(
                "kinesis sink: batch_size must be 1..={MAX_ENTRIES_PER_REQUEST} (got {}) — \
                 the PutRecords API limit",
                self.batch_size
            )));
        }
        if self.max_record_size_bytes == 0 || self.max_record_size_bytes > MAX_RECORD_BYTES {
            return Err(FaucetError::Config(format!(
                "kinesis sink: max_record_size_bytes must be 1..={MAX_RECORD_BYTES} (got {})",
                self.max_record_size_bytes
            )));
        }
        if self.max_request_bytes < self.max_record_size_bytes
            || self.max_request_bytes > MAX_REQUEST_BYTES
        {
            return Err(FaucetError::Config(format!(
                "kinesis sink: max_request_bytes must be {}..={MAX_REQUEST_BYTES} (got {})",
                self.max_record_size_bytes, self.max_request_bytes
            )));
        }
        if self.concurrency == 0 {
            return Err(FaucetError::Config(
                "kinesis sink: concurrency must be at least 1".into(),
            ));
        }
        if let PartitionKey::Field { name } = &self.partition_key
            && name.is_empty()
        {
            return Err(FaucetError::Config(
                "kinesis sink: partition_key.name must not be empty".into(),
            ));
        }
        if let PartitionKey::Jsonpath { path } | PartitionKey::Hash { path } = &self.partition_key
            && path.is_empty()
        {
            return Err(FaucetError::Config(
                "kinesis sink: partition_key.path must not be empty".into(),
            ));
        }
        if let PartitionKey::Static { value } = &self.partition_key
            && (value.is_empty() || value.chars().count() > 256)
        {
            return Err(FaucetError::Config(
                "kinesis sink: partition_key.value must be 1..=256 characters".into(),
            ));
        }
        Ok(())
    }
}

impl KinesisSinkConfig {
    /// What a failed batch write leaves behind (#737): PutRecords requests run concurrently and retry per entry.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::BestEffort
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_static_partition_key_is_measured_in_characters() {
        let mut c = KinesisSinkConfig::new("events");
        c.partition_key = PartitionKey::Static {
            value: "é".repeat(200),
        };
        assert!(c.validate().is_ok());
        c.partition_key = PartitionKey::Static {
            value: "é".repeat(257),
        };
        assert!(c.validate().is_err());
    }

    #[test]
    fn defaults_are_the_api_limits() {
        let c = KinesisSinkConfig::new("events");
        c.validate().unwrap();
        assert_eq!(c.batch_size, 500);
        assert_eq!(c.max_record_size_bytes, 1_048_576);
        assert_eq!(c.max_request_bytes, 5_242_880);
        assert_eq!(c.partition_key, PartitionKey::Random);
        assert_eq!(c.value_format, ValueFormat::Json);
    }

    #[test]
    fn validation_bounds() {
        let mut c = KinesisSinkConfig::new("events");
        c.batch_size = 501;
        assert!(c.validate().is_err(), "PutRecords cap is 500");
        c.batch_size = 0;
        assert!(c.validate().is_err());

        let mut c = KinesisSinkConfig::new("events");
        c.max_record_size_bytes = MAX_RECORD_BYTES + 1;
        assert!(c.validate().is_err(), "1 MiB record cap");

        let mut c = KinesisSinkConfig::new("events");
        c.max_request_bytes = MAX_REQUEST_BYTES + 1;
        assert!(c.validate().is_err(), "5 MiB request cap");
        c.max_request_bytes = 10; // smaller than one max-size record
        assert!(c.validate().is_err());

        let mut c = KinesisSinkConfig::new("events");
        c.concurrency = 0;
        assert!(c.validate().is_err());

        let mut c = KinesisSinkConfig::new("events");
        c.partition_key = PartitionKey::Field { name: "".into() };
        assert!(c.validate().is_err());
        c.partition_key = PartitionKey::Static {
            value: "x".repeat(257),
        };
        assert!(c.validate().is_err());

        let mut c = KinesisSinkConfig::new("events");
        c.stream_name = " ".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn full_config_parses_from_yaml() {
        let yaml = r#"
stream_name: events
region: us-east-1
endpoint_url: http://127.0.0.1:4566
credentials: { type: default }
partition_key: { type: field, name: user_id }
explicit_hash_key: { type: jsonpath, path: routing.hash }
value_format: json
batch_size: 100
concurrency: 2
retry_max_attempts: 3
"#;
        let c: KinesisSinkConfig = yaml_serde::from_str(yaml).unwrap();
        c.validate().unwrap();
        assert_eq!(
            c.partition_key,
            PartitionKey::Field {
                name: "user_id".into()
            }
        );
        assert_eq!(
            c.explicit_hash_key,
            ExplicitHashKey::Jsonpath {
                path: "routing.hash".into()
            }
        );
    }

    #[test]
    fn retry_block_supersedes_the_deprecated_flat_keys() {
        // Flat-only (the pre-#654 shape) still works.
        let flat: KinesisSinkConfig = serde_json::from_value(serde_json::json!({
            "stream_name": "s",
            "retry_max_attempts": 9,
            "retry_initial_backoff_ms": 7
        }))
        .unwrap();
        let r = flat.retry_spec();
        assert_eq!(r.max_attempts, 9);
        assert_eq!(r.initial_backoff_ms, 7);

        // The block wins wholesale, so an unset block field falls back to the
        // block's own default rather than silently inheriting the flat key.
        let blocked: KinesisSinkConfig = serde_json::from_value(serde_json::json!({
            "stream_name": "s",
            "retry_max_attempts": 9,
            "retry": { "initial_backoff_ms": 25 }
        }))
        .unwrap();
        let r = blocked.retry_spec();
        assert_eq!(r.initial_backoff_ms, 25);
        assert_eq!(r.max_attempts, 5, "block default, not the flat 9");
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: KinesisSinkConfig =
            serde_json::from_value(serde_json::json!({"stream_name": "s"})).unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
    }
}
