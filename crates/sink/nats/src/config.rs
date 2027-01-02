//! Configuration for the NATS sink.

use faucet_common_nats::NatsConnectionConfig;
use faucet_core::{DEFAULT_BATCH_SIZE, FaucetError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

/// Configuration for [`NatsSink`](crate::NatsSink).
///
/// The [`NatsConnectionConfig`] surface (`servers` / `auth` / `tls` / `name`)
/// is flattened in.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct NatsSinkConfig {
    /// Connection settings (servers, auth, tls, name).
    #[serde(flatten)]
    pub connection: NatsConnectionConfig,

    /// Default subject every record is published to.
    pub subject: String,

    /// Optional top-level record field whose (string) value overrides
    /// [`subject`](Self::subject) on a per-record basis — the subject-per-record
    /// pattern. When the field is missing or is not a string the sink errors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject_field: Option<String>,

    /// NATS subject patterns (`*` = one token, `>` = the remaining tokens)
    /// that a subject taken from [`subject_field`](Self::subject_field) must
    /// match. Empty (the default) leaves ordinary subjects open. Subjects
    /// whose first token starts with `$` (`$JS.API…`, `$KV…`, `$SYS…`) or that
    /// start with `_INBOX.` belong to the server and are refused per row
    /// unless a pattern names that space literally (`$KV.cache.>`); `*` or
    /// `>` alone never opens it. A malformed record subject (whitespace, an
    /// empty token, a wildcard token) is always refused. The fixed
    /// [`subject`](Self::subject) is not checked.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_subjects: Vec<String>,

    /// Records per publish batch: the client is flushed (core NATS) or the
    /// acks awaited (JetStream) after every `batch_size` records. Defaults to
    /// [`DEFAULT_BATCH_SIZE`]. `0` publishes the whole page handed by the
    /// pipeline before flushing / awaiting once.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,

    /// Publish through JetStream and await each message's acknowledgement, so
    /// a publish no stream stores (no stream bound to the subject, a stream
    /// limit, a rejected message) fails its row instead of vanishing. Each row
    /// gets its own outcome, so failed rows can go to a DLQ. Default `false`:
    /// core NATS publish, which only confirms the server received the bytes.
    #[serde(default)]
    pub jetstream: bool,

    /// Seconds a publish batch (publishes plus the flush, or the JetStream
    /// acks) may take, so a server outage cannot wedge the run. On a timeout
    /// the rows not yet confirmed fail with a `timeout`-class row error: a
    /// `resilience.poison` policy resubmits them, otherwise they go to the
    /// DLQ; earlier batches keep their outcomes. A timed-out flush is retried
    /// by `resilience.retry`. Default `30`.
    #[serde(default = "default_publish_timeout_secs")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub publish_timeout_secs: u64,
}

fn default_publish_timeout_secs() -> u64 {
    30
}

impl NatsSinkConfig {
    /// Convenience constructor for a fixed-subject sink.
    pub fn new(subject: impl Into<String>) -> Self {
        Self {
            connection: NatsConnectionConfig::default(),
            subject: subject.into(),
            subject_field: None,
            allowed_subjects: Vec::new(),
            batch_size: DEFAULT_BATCH_SIZE,
            jetstream: false,
            publish_timeout_secs: default_publish_timeout_secs(),
        }
    }

    /// Validate the config at construction time.
    pub fn validate(&self) -> Result<(), FaucetError> {
        self.connection.validate()?;
        if self.subject.trim().is_empty() {
            return Err(FaucetError::Config(
                "nats sink: `subject` must not be empty".into(),
            ));
        }
        if let Some(problem) = crate::subject::syntax_problem(self.subject.trim()) {
            return Err(FaucetError::Config(format!(
                "nats sink: `subject` '{}' cannot be published: {problem}",
                self.subject
            )));
        }
        if let Some(field) = &self.subject_field
            && field.trim().is_empty()
        {
            return Err(FaucetError::Config(
                "nats sink: `subject_field` must not be empty when set".into(),
            ));
        }
        if !self.allowed_subjects.is_empty() && self.subject_field.is_none() {
            return Err(FaucetError::Config(
                "nats sink: `allowed_subjects` only applies with `subject_field`".into(),
            ));
        }
        for pattern in &self.allowed_subjects {
            if let Some(problem) = crate::subject::pattern_problem(pattern) {
                return Err(FaucetError::Config(format!(
                    "nats sink: allowed_subjects entry '{pattern}' is not a valid subject pattern: {problem}"
                )));
            }
        }
        faucet_core::validate_batch_size(self.batch_size)?;
        if self.publish_timeout_secs == 0 {
            return Err(FaucetError::Config(
                "nats sink: `publish_timeout_secs` must be greater than 0".into(),
            ));
        }
        Ok(())
    }
}

impl NatsSinkConfig {
    /// What a failed batch write leaves behind (#737): each record is its own
    /// publish; with `jetstream: true` every row has its own acknowledged
    /// outcome, without it a failure says nothing about the earlier rows.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        if self.jetstream {
            faucet_core::BatchAtomicity::PerRow
        } else {
            faucet_core::BatchAtomicity::BestEffort
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_fixed_subject_that_cannot_be_published_is_refused() {
        for bad in ["a.*", "a..b", "a b", "a.>"] {
            assert!(NatsSinkConfig::new(bad).validate().is_err(), "{bad}");
        }
        assert!(NatsSinkConfig::new("a.b.c").validate().is_ok());
    }

    #[test]
    fn validate_accepts_minimal() {
        assert!(NatsSinkConfig::new("events.out").validate().is_ok());
    }

    #[test]
    fn jetstream_is_per_row_and_timeouts_are_positive() {
        let mut c = NatsSinkConfig::new("x");
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
        c.jetstream = true;
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::PerRow);
        c.publish_timeout_secs = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_checks_allowed_subjects() {
        let mut c = NatsSinkConfig::new("x");
        c.allowed_subjects = vec!["orders.>".into()];
        assert!(c.validate().is_err(), "needs subject_field");
        c.subject_field = Some("topic".into());
        assert!(c.validate().is_ok());
        c.allowed_subjects = vec!["orders.>.x".into()];
        assert!(c.validate().is_err());
        c.allowed_subjects = vec!["".into()];
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_empty_subject() {
        let mut c = NatsSinkConfig::new("x");
        c.subject = " ".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_empty_subject_field() {
        let mut c = NatsSinkConfig::new("x");
        c.subject_field = Some("".into());
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_batch_size_over_max() {
        let mut c = NatsSinkConfig::new("x");
        c.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        assert!(matches!(c.validate(), Err(FaucetError::Config(_))));
    }

    #[test]
    fn deserialize_flattened() {
        let c: NatsSinkConfig = serde_json::from_value(json!({
            "servers": ["nats://a:4222"],
            "subject": "events.out",
            "subject_field": "topic"
        }))
        .unwrap();
        assert_eq!(c.subject, "events.out");
        assert_eq!(c.subject_field.as_deref(), Some("topic"));
        assert_eq!(c.batch_size, DEFAULT_BATCH_SIZE);
    }

    #[test]
    fn schema_compiles() {
        let _ = schemars::schema_for!(NatsSinkConfig);
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: NatsSinkConfig = serde_json::from_value(
            serde_json::json!({"servers": ["nats://a:4222"], "subject": "events.out"}),
        )
        .unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
    }
}
