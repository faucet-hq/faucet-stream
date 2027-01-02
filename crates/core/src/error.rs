//! Error types for faucet-stream.

use std::time::Duration;
use thiserror::Error;

/// What a [`FaucetError::PolicyViolation`] was decided on (#1051).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ViolationFacts {
    /// The label the rule matched on the column.
    pub label: Option<String>,
    /// The sink id the value was headed for (`dlq` for the dead-letter queue).
    pub sink: Option<String>,
    /// That sink's connector kind.
    pub sink_kind: Option<String>,
}

/// All possible errors returned by faucet-stream.
///
/// `#[non_exhaustive]`: this enum demonstrably grows (`QualityFailure`,
/// `CircuitOpen`, `SchemaDrift`, `ContractViolation` all arrived post-1.0) and
/// it is the one type every third-party connector author touches. Marking it
/// keeps the next variant a **minor** release instead of a forced major for
/// `faucet-core` and everything downstream. Match with a `_` arm.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum FaucetError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    /// An HTTP response with a non-success status code.
    ///
    /// Contains the status code, URL, and (truncated) response body for
    /// debugging.  Whether this error is retriable depends on the status code
    /// — see [`FaucetError::is_retriable`].
    #[error("HTTP {status} from {url}: {body}")]
    HttpStatus {
        status: u16,
        url: String,
        body: String,
    },

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("JSONPath error: {0}")]
    JsonPath(String),

    #[error("Auth error: {0}")]
    Auth(String),

    /// The server responded with HTTP 429 Too Many Requests.
    /// The inner value is the duration to wait before retrying,
    /// parsed from the `Retry-After` response header (default: 60 s).
    #[error("Rate limited: retry after {0:?}")]
    RateLimited(Duration),

    /// A URL could not be constructed or parsed.
    #[error("URL error: {0}")]
    Url(String),

    /// A record transform could not be compiled or applied (e.g. invalid regex).
    #[error("Transform error: {0}")]
    Transform(String),

    /// A configuration or validation error (e.g. invalid endpoint, missing descriptor).
    #[error("Config error: {0}")]
    Config(String),

    /// A source operation failed (e.g. database query error, file read error).
    #[error("Source error: {0}")]
    Source(String),

    /// A sink operation failed (e.g. BigQuery insert error).
    #[error("Sink error: {0}")]
    Sink(String),

    /// A data-quality check failed under an `abort` policy.
    #[error("Quality check '{check}' failed: {message}")]
    QualityFailure { check: String, message: String },

    /// An incoming page's shape diverged from the destination schema under an
    /// `on_drift: fail` (or `on_incompatible: fail`) policy.
    #[error("Schema drift on columns {columns:?}: {message}")]
    SchemaDrift {
        columns: Vec<String>,
        message: String,
    },

    /// A data-flow policy rule was violated (#702): at run time a labelled
    /// value headed for a sink the rule does not allow, or a static check
    /// refused the run before it started.
    #[error("Policy `{rule}` violated on column `{column}`: {message}")]
    PolicyViolation {
        rule: String,
        column: String,
        message: String,
        /// The label, sink and sink kind the verdict was decided on, when
        /// known (#1051).
        facts: Option<Box<ViolationFacts>>,
    },

    /// A run budget ceiling was crossed (#703): `budget` names the ceiling
    /// (`max_records` / `max_bytes` / `max_duration_secs`), `limit` its value
    /// and `actual` what the run reached or would have reached. A records /
    /// bytes crossing refuses the whole page **before** it is written, so
    /// the bookmark never advances past it; a duration crossing cancels the
    /// run cooperatively at the next page boundary.
    #[error("Budget `{budget}` exceeded: limit {limit}, actual {actual}")]
    BudgetExceeded {
        budget: String,
        limit: u64,
        actual: u64,
    },

    /// A sink accounted for fewer rows of a page than it was offered (#879):
    /// its write returned `accepted` for a page of `offered` rows, without
    /// per-row outcomes or a coalescing report
    /// ([`Sink::write_batch_reported`](crate::Sink::write_batch_reported))
    /// saying where the rest went. The page is not checkpointed, so a resumed
    /// run reads it again.
    #[error(
        "Rows unaccounted: the sink accepted {accepted} of {offered} offered rows and reported no per-row failure or coalescing for the rest"
    )]
    RowsUnaccounted { offered: u64, accepted: u64 },

    /// A run's learned column profile drifted from its baseline under a
    /// `profiling.on_drift: fail` policy (#708). Raised after the run's data
    /// is written: the failure marks the run, it does not undo it.
    #[error("Profile drift on columns {columns:?}: {message}")]
    ProfileDrift {
        columns: Vec<String>,
        message: String,
    },

    /// A record breached the pipeline's data contract under an
    /// `on_breach: fail` policy. `version` is the contract version the
    /// record was validated against.
    #[error("Contract v{version} violated: {message}")]
    ContractViolation { version: String, message: String },

    /// A state-store operation failed (read/write/delete of a replication
    /// bookmark, checkpoint, or other persisted pipeline state).
    #[error("State error: {0}")]
    State(String),

    /// A stored state value this release or this source cannot read (#736):
    /// written by a newer faucet (a newer state format or bookmark schema) or
    /// by a different source. Raised before anything is read from the source,
    /// instead of guessing at the shape — which would silently re-sync or skip.
    #[error(
        "state '{key}' is incompatible: found {found}, expected {expected} — it was written by a \
         newer faucet or by a different source; run the release that wrote it, or reset the row \
         (`faucet state reset`) after confirming where it should resume"
    )]
    StateIncompatible {
        /// The state key.
        key: String,
        /// What is stored.
        found: String,
        /// What this release and source read.
        expected: String,
    },

    /// The resilience circuit breaker opened after repeated failures; the run
    /// is aborted fast. `cooldown` is advisory for the orchestration layer
    /// (e.g. `faucet schedule` delays re-entry by this duration).
    #[error("Circuit open after {failures} consecutive failures; cooldown {cooldown:?}")]
    CircuitOpen { failures: u32, cooldown: Duration },

    /// An operation did not finish within its time bound (a publish waiting
    /// for broker confirms, a flush). Its outcome is unknown, so it is
    /// retriable: the resilience policy classifies it as
    /// [`RetryClass::Timeout`](crate::resilience::RetryClass::Timeout).
    #[error("{operation} timed out after {after:?}")]
    Timeout {
        /// What was being waited on, e.g. `"nats publish"`.
        operation: String,
        /// The bound that elapsed.
        after: Duration,
    },

    /// A backend call was abandoned because the run was cancelled
    /// ([`CallContext::call`](crate::io::CallContext::call)). Not retriable:
    /// the caller is stopping.
    #[error("{operation} cancelled")]
    Cancelled {
        /// What was being waited on, e.g. `"page call"`.
        operation: String,
    },

    /// The consumer at the far end of a sink closed (a shell pipeline whose
    /// reader exited: `BrokenPipe`). The page in flight was not delivered in
    /// full, so the run must stop before it is checkpointed (#1168 R251).
    ///
    /// Not retriable and never turned into dead-letter rows: it is exempt
    /// from `on_batch_error: dlq_all` like [`FaucetError::BudgetExceeded`].
    /// `faucet run` treats a run whose only failures are this one as a quiet
    /// stop (exit 0).
    #[error("{sink} consumer closed the pipe; stopping before this page is checkpointed")]
    ConsumerClosed {
        /// The sink whose consumer went away, e.g. `"stdout"`.
        sink: String,
    },

    /// A write whose outcome cannot be known and that must not be resent
    /// inside the run (#1168 N2): the request may have been applied. Raised
    /// where partial per-row failure is not safe (an ordered FIFO queue), so
    /// the page fails whole, nothing is dead-lettered and the bookmark does
    /// not advance; the next run resends the page and destination-side
    /// de-duplication collapses a copy that already landed.
    ///
    /// Not retriable; exempt from `on_batch_error: dlq_all`.
    #[error("{operation}: outcome unknown, not resent: {message}")]
    OutcomeUnknown {
        /// What was being done, e.g. `"sqs send"`.
        operation: String,
        /// The underlying failure.
        message: String,
    },

    /// A custom error from a third-party connector.
    ///
    /// Use this to wrap your own error types without losing the error chain:
    /// ```rust
    /// use faucet_core::FaucetError;
    /// let err = FaucetError::Custom(Box::new(std::io::Error::new(
    ///     std::io::ErrorKind::Other,
    ///     "my connector failed",
    /// )));
    /// ```
    #[error("Connector error: {0}")]
    Custom(#[from] Box<dyn std::error::Error + Send + Sync>),
}

impl FaucetError {
    /// A storage client's failure, typed by its HTTP status when it has one:
    /// a 429 or 5xx becomes [`HttpStatus`](Self::HttpStatus) (so the
    /// resilience policy retries it) with `message` as the body; anything
    /// else, including a failure with no response, is a
    /// [`Sink`](Self::Sink) error carrying `message`.
    pub fn sink_status(status: Option<u16>, url: impl Into<String>, message: String) -> Self {
        match status {
            Some(status) if status == 429 || status >= 500 => FaucetError::HttpStatus {
                status,
                url: url.into(),
                body: message,
            },
            _ => FaucetError::Sink(message),
        }
    }

    /// Whether this error is transient and the request should be retried.
    ///
    /// Retriable errors:
    /// - Network / connection errors (`Http` from reqwest)
    /// - Server errors (5xx status codes)
    /// - Rate limiting (429 — handled separately with `Retry-After`)
    ///
    /// Non-retriable errors:
    /// - Client errors (4xx except 429)
    /// - JSON parse / JSONPath / auth / transform errors
    pub fn is_retriable(&self) -> bool {
        match self {
            // reqwest errors: connection timeouts, DNS failures, etc. are retriable.
            FaucetError::Http(e) => {
                // A request that could not be built, or that the redirect
                // policy refused, fails the same way on every attempt.
                if e.is_builder() || e.is_redirect() {
                    false
                // If it's a status error that leaked through, check the code.
                } else if let Some(status) = e.status() {
                    status.is_server_error()
                } else {
                    // Connection errors, timeouts, etc.
                    true
                }
            }
            // 5xx are retriable; 429 (Too Many Requests) is too — sources that
            // surface a rate-limit as a plain HttpStatus rather than the
            // dedicated RateLimited variant (XML, GraphQL) would otherwise abort
            // on the first 429 (audit #146 H3).
            FaucetError::HttpStatus { status, .. } => *status >= 500 || *status == 429,
            FaucetError::RateLimited(_) => true,
            FaucetError::Timeout { .. } => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `is_retriable` keeps the results it has always had (the resilience
    /// classifier is a separate, narrower rule); pinned per case.
    #[test]
    fn is_retriable_results_are_pinned() {
        let status = |code: u16| {
            let response: reqwest::Response = axum::http::Response::builder()
                .status(code)
                .body("")
                .unwrap()
                .into();
            FaucetError::Http(response.error_for_status().unwrap_err())
        };
        // A status carried by a reqwest error: only 5xx retries (a 429 that
        // leaked through as a reqwest error does not).
        assert!(status(503).is_retriable());
        assert!(!status(429).is_retriable());
        assert!(!status(404).is_retriable());
        for (code, expected) in [(500, true), (429, true), (404, false), (400, false)] {
            let e = FaucetError::HttpStatus {
                status: code,
                url: String::new(),
                body: String::new(),
            };
            assert_eq!(e.is_retriable(), expected, "{code}");
        }
        assert!(FaucetError::RateLimited(std::time::Duration::from_secs(1)).is_retriable());
        assert!(!FaucetError::Config("x".into()).is_retriable());
    }

    #[test]
    fn rows_unaccounted_message_reads_as_one_sentence() {
        let msg = FaucetError::RowsUnaccounted {
            offered: 10,
            accepted: 9,
        }
        .to_string();
        assert!(!msg.contains("  "), "{msg}");
        assert!(msg.contains("accepted 9 of 10 offered rows and reported no per-row failure"));
    }

    #[test]
    fn sink_status_types_only_retryable_statuses() {
        for status in [429, 500, 503] {
            let e = FaucetError::sink_status(Some(status), "s3://b/k", "m".into());
            assert!(
                matches!(e, FaucetError::HttpStatus { status: s, ref url, ref body }
                    if s == status && url == "s3://b/k" && body == "m")
            );
            assert!(e.is_retriable());
        }
        for status in [None, Some(403), Some(404)] {
            let e = FaucetError::sink_status(status, "u", "m".into());
            assert!(matches!(e, FaucetError::Sink(ref m) if m == "m"), "{e:?}");
        }
    }

    #[test]
    fn http_status_5xx_is_retriable() {
        let err = FaucetError::HttpStatus {
            status: 500,
            url: "https://example.com".into(),
            body: "Internal Server Error".into(),
        };
        assert!(err.is_retriable());

        let err = FaucetError::HttpStatus {
            status: 503,
            url: "https://example.com".into(),
            body: "".into(),
        };
        assert!(err.is_retriable());
    }

    #[test]
    fn http_status_4xx_is_not_retriable() {
        let err = FaucetError::HttpStatus {
            status: 400,
            url: "https://example.com".into(),
            body: "Bad Request".into(),
        };
        assert!(!err.is_retriable());

        let err = FaucetError::HttpStatus {
            status: 404,
            url: "https://example.com".into(),
            body: "".into(),
        };
        assert!(!err.is_retriable());
    }

    #[test]
    fn http_status_429_is_retriable() {
        // H3 (audit #146): a 429 surfaced as a plain HttpStatus (XML/GraphQL
        // sources) must be retriable, not aborted on the first hit.
        let err = FaucetError::HttpStatus {
            status: 429,
            url: "https://example.com".into(),
            body: "Too Many Requests".into(),
        };
        assert!(err.is_retriable());
    }

    #[test]
    fn consumer_closed_and_outcome_unknown_are_not_retriable() {
        let closed = FaucetError::ConsumerClosed {
            sink: "stdout".into(),
        };
        assert!(!closed.is_retriable());
        assert!(closed.to_string().contains("stdout consumer closed"));
        let unknown = FaucetError::OutcomeUnknown {
            operation: "sqs send".into(),
            message: "timed out".into(),
        };
        assert!(!unknown.is_retriable());
        assert_eq!(
            unknown.to_string(),
            "sqs send: outcome unknown, not resent: timed out"
        );
    }

    #[test]
    fn cancelled_is_not_retriable() {
        let err = FaucetError::Cancelled {
            operation: "page call".into(),
        };
        assert!(!err.is_retriable());
        assert_eq!(err.to_string(), "page call cancelled");
    }

    #[test]
    fn timeout_is_retriable_and_names_the_operation() {
        let err = FaucetError::Timeout {
            operation: "nats publish".into(),
            after: Duration::from_secs(30),
        };
        assert!(err.is_retriable());
        assert_eq!(err.to_string(), "nats publish timed out after 30s");
    }

    #[test]
    fn rate_limited_is_retriable() {
        let err = FaucetError::RateLimited(Duration::from_secs(30));
        assert!(err.is_retriable());
    }

    #[test]
    fn json_error_is_not_retriable() {
        let serde_err = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
        let err = FaucetError::Json(serde_err);
        assert!(!err.is_retriable());
    }

    #[test]
    fn jsonpath_error_is_not_retriable() {
        let err = FaucetError::JsonPath("bad path".into());
        assert!(!err.is_retriable());
    }

    #[test]
    fn auth_error_is_not_retriable() {
        let err = FaucetError::Auth("invalid token".into());
        assert!(!err.is_retriable());
    }

    #[test]
    fn url_error_is_not_retriable() {
        let err = FaucetError::Url("bad url".into());
        assert!(!err.is_retriable());
    }

    #[test]
    fn transform_error_is_not_retriable() {
        let err = FaucetError::Transform("bad regex".into());
        assert!(!err.is_retriable());
    }

    #[test]
    fn http_status_display_includes_url_and_body() {
        let err = FaucetError::HttpStatus {
            status: 422,
            url: "https://api.example.com/test".into(),
            body: "Unprocessable Entity".into(),
        };
        let msg = err.to_string();
        assert!(msg.contains("422"));
        assert!(msg.contains("https://api.example.com/test"));
        assert!(msg.contains("Unprocessable Entity"));
    }

    #[test]
    fn config_error_is_not_retriable() {
        let err = FaucetError::Config("bad endpoint".into());
        assert!(!err.is_retriable());
    }

    #[test]
    fn config_error_display() {
        let err = FaucetError::Config("missing descriptor".into());
        assert_eq!(err.to_string(), "Config error: missing descriptor");
    }

    #[test]
    fn source_error_is_not_retriable() {
        let err = FaucetError::Source("query failed".into());
        assert!(!err.is_retriable());
    }

    #[test]
    fn source_error_display() {
        let err = FaucetError::Source("connection refused".into());
        assert_eq!(err.to_string(), "Source error: connection refused");
    }

    #[test]
    fn custom_error_is_not_retriable() {
        let err = FaucetError::Custom(Box::new(std::io::Error::other("custom failure")));
        assert!(!err.is_retriable());
    }

    #[test]
    fn custom_error_display() {
        let err = FaucetError::Custom(Box::new(std::io::Error::other("custom failure")));
        assert_eq!(err.to_string(), "Connector error: custom failure");
    }

    #[test]
    fn custom_error_from_boxed() {
        let io_err = std::io::Error::other("file missing");
        let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(io_err);
        let err: FaucetError = boxed.into();
        assert!(matches!(err, FaucetError::Custom(_)));
    }

    #[test]
    fn sink_error_is_not_retriable() {
        let err = FaucetError::Sink("BigQuery insert failed".into());
        assert!(!err.is_retriable());
    }

    #[test]
    fn sink_error_display() {
        let err = FaucetError::Sink("connection refused".into());
        assert_eq!(err.to_string(), "Sink error: connection refused");
    }

    #[test]
    fn quality_failure_is_not_retriable_and_displays() {
        let err = FaucetError::QualityFailure {
            check: "not_null".into(),
            message: "field 'user_id' was null".into(),
        };
        assert!(!err.is_retriable());
        let s = err.to_string();
        assert!(s.contains("not_null"));
        assert!(s.contains("user_id"));
    }

    #[test]
    fn schema_drift_is_not_retriable_and_displays() {
        let err = FaucetError::SchemaDrift {
            columns: vec!["email".into(), "score".into()],
            message: "2 new columns".into(),
        };
        assert!(!err.is_retriable());
        let s = err.to_string();
        assert!(s.contains("email"));
        assert!(s.contains("2 new columns"));
    }

    #[test]
    fn circuit_open_is_not_retriable_and_displays() {
        let err = FaucetError::CircuitOpen {
            failures: 5,
            cooldown: std::time::Duration::from_secs(60),
        };
        assert!(!err.is_retriable());
        let s = err.to_string();
        assert!(s.contains("5"));
        assert!(s.contains("Circuit open"));
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // a raw client only to make a builder error
mod builder_error_tests {
    use super::*;

    #[test]
    fn a_request_that_cannot_be_built_is_not_retriable() {
        let e = reqwest::Client::new()
            .get("http://a b/")
            .build()
            .unwrap_err();
        assert!(e.is_builder());
        let err = FaucetError::Http(e);
        assert!(!err.is_retriable());
        assert!(crate::resilience::classify(&err).is_none());
    }
}
