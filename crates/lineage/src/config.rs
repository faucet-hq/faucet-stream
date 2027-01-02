//! User-facing `lineage:` configuration types.

use faucet_core::FaucetError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;

/// Top-level `lineage:` block.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LineageConfig {
    /// Lineage format. Only `openlineage` in v1.
    #[serde(rename = "type", default)]
    pub kind: LineageKind,
    /// OpenLineage namespace for the emitted job/datasets.
    pub namespace: String,
    /// Where events are sent.
    pub transport: Transport,
    /// Job-name template. `${name}` / `${row_id}` / `${now.*}` are resolved
    /// per matrix row at run time.
    #[serde(default = "default_job_name")]
    pub job_name: String,
    /// Optional parent job (orchestrator linkage).
    #[serde(default)]
    pub parent_job: Option<ParentJob>,
    /// Emit column-level lineage facets where the transform chain is mappable.
    #[serde(default)]
    pub include_column_lineage: bool,
    /// Emit dataset schema facets (inferred from a record sample).
    #[serde(default)]
    pub include_schema_facet: bool,
    /// Emit the resolved config body as a SourceCode facet. Off by default —
    /// the resolved config may contain secrets; enabling warns.
    #[serde(default)]
    pub include_source_code_facet: bool,
    /// Which lifecycle events to emit.
    #[serde(default)]
    pub emit_on: EmitOn,
    /// Max records sampled for schema/column facets. Default 100.
    #[serde(default = "default_sample")]
    pub sample_records: usize,
    /// RUNNING heartbeat interval. Default 30s; only used when `emit_on.running`,
    /// and then it must be greater than 0.
    #[serde(
        with = "faucet_core::config::duration_secs",
        default = "default_heartbeat"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub heartbeat_interval: Duration,
}

impl LineageConfig {
    /// Refuse values that cannot work: a zero HTTP timeout fails every send, and
    /// a zero heartbeat interval (when heartbeats are on) cannot tick.
    pub fn validate(&self) -> Result<(), FaucetError> {
        if let Transport::Http { timeout_secs, .. } = &self.transport
            && timeout_secs.is_zero()
        {
            return Err(FaucetError::Config(
                "lineage.transport.config.timeout_secs must be greater than 0".into(),
            ));
        }
        if self.emit_on.running && self.heartbeat_interval.is_zero() {
            return Err(FaucetError::Config(
                "lineage.heartbeat_interval must be greater than 0 when emit_on.running is on"
                    .into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LineageKind {
    #[default]
    Openlineage,
}

/// Lineage event transport.
///
/// Uses the project-wide `{ type, config: { … } }` shape (adjacently tagged),
/// matching connectors and the shared auth catalog. `deny_unknown_fields` is
/// intentionally omitted — serde does not honor it on tagged enums (same as
/// `faucet-core` auth, websocket, grpc).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum Transport {
    /// POST each event to an OpenLineage HTTP endpoint (e.g. Marquez).
    Http {
        /// URL events are POSTed to (the OpenLineage endpoint, typically
        /// ending in `/api/v1/lineage`).
        #[schemars(extend("x-faucet-resource" = "url"))]
        url: String,
        /// Timeout of one POST, in seconds. Default 10; must be greater than 0.
        #[serde(
            with = "faucet_core::config::duration_secs",
            default = "default_http_timeout"
        )]
        #[schemars(with = "u64")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        timeout_secs: Duration,
        /// Credentials sent with each POST. Omit for an endpoint that needs none.
        #[serde(default)]
        auth: Option<HttpAuth>,
    },
    /// Append each event as one JSON line to a local file.
    File {
        /// Local file the events are appended to. Missing parent directories
        /// are created.
        #[schemars(extend("x-faucet-resource" = "path"))]
        path: PathBuf,
    },
    /// Produce each event as a JSON message to a Kafka topic.
    #[cfg(feature = "transport-kafka")]
    #[schemars(extend("x-faucet-follows-servers" = true))]
    Kafka {
        /// Comma-separated `host:port` list of bootstrap brokers.
        #[schemars(extend("x-faucet-resource" = "url", "x-faucet-url-syntax" = "url-list"))]
        brokers: String,
        /// Topic each event is produced to.
        topic: String,
    },
}

/// HTTP transport auth. Same `{ type, config: { … } }` shape as connector auth
/// (e.g. `{ type: bearer, config: { token: … } }`).
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum HttpAuth {
    /// Send `Authorization: Bearer <token>`.
    Bearer {
        /// The bearer token.
        token: String,
    },
}

impl std::fmt::Debug for HttpAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        faucet_core::util::fmt_redacted(f, "HttpAuth", self, &["token"])
    }
}

/// Parent-job linkage (Airflow, Dagster, …).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParentJob {
    /// Namespace of the parent job.
    pub namespace: String,
    /// Name of the parent job.
    pub name: String,
    /// The parent's run id. Without it no parent facet is emitted.
    #[serde(default)]
    pub run_id: Option<String>,
}

/// Per-event emit toggles.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmitOn {
    /// Emit a `START` event when a run begins. Default `true`.
    #[serde(default = "default_true")]
    pub start: bool,
    /// Emit `RUNNING` heartbeat events while a run is in progress, every
    /// `heartbeat_interval`. Default `false`.
    #[serde(default)]
    pub running: bool,
    /// Emit a `COMPLETE` event when a run succeeds. Default `true`.
    #[serde(default = "default_true")]
    pub complete: bool,
    /// Emit a `FAIL` event when a run fails. Default `true`.
    #[serde(default = "default_true")]
    pub fail: bool,
    /// Emit an `ABORT` event when a run is cancelled. Default `true`.
    #[serde(default = "default_true")]
    pub abort: bool,
}

impl Default for EmitOn {
    fn default() -> Self {
        Self {
            start: true,
            running: false,
            complete: true,
            fail: true,
            abort: true,
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_job_name() -> String {
    "${name}::${row_id}".to_string()
}
fn default_sample() -> usize {
    100
}
fn default_heartbeat() -> Duration {
    Duration::from_secs(30)
}
fn default_http_timeout() -> Duration {
    Duration::from_secs(10)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// PLATFORM-L2, L13: values that cannot work are refused up front.
    #[test]
    fn zero_timeout_and_zero_heartbeat_are_refused() {
        let mut cfg: LineageConfig = serde_json::from_value(serde_json::json!({
            "namespace": "n",
            "transport": { "type": "http", "config": { "url": "https://m/x", "timeout_secs": 0 } }
        }))
        .unwrap();
        assert!(
            cfg.validate()
                .unwrap_err()
                .to_string()
                .contains("timeout_secs")
        );
        cfg.transport = Transport::File {
            path: "/tmp/x".into(),
        };
        cfg.validate().unwrap();
        cfg.heartbeat_interval = Duration::ZERO;
        cfg.validate().unwrap(); // heartbeats off: a zero interval is never used
        cfg.emit_on.running = true;
        assert!(
            cfg.validate()
                .unwrap_err()
                .to_string()
                .contains("heartbeat_interval")
        );
    }

    #[test]
    fn deserializes_http_transport_with_defaults() {
        let json = serde_json::json!({
            "type": "openlineage",
            "namespace": "prod.warehouse",
            "transport": { "type": "http", "config": { "url": "https://marquez/api/v1/lineage" } }
        });
        let cfg: LineageConfig = serde_json::from_value(json).unwrap();
        assert_eq!(cfg.namespace, "prod.warehouse");
        assert_eq!(cfg.job_name, "${name}::${row_id}");
        assert!(cfg.emit_on.start && cfg.emit_on.complete && !cfg.emit_on.running);
        assert_eq!(cfg.sample_records, 100);
        assert!(matches!(cfg.transport, Transport::Http { .. }));
    }

    #[test]
    fn deserializes_file_transport() {
        let json = serde_json::json!({
            "namespace": "n",
            "transport": { "type": "file", "config": { "path": "/tmp/ol.jsonl" } }
        });
        let cfg: LineageConfig = serde_json::from_value(json).unwrap();
        assert!(matches!(cfg.transport, Transport::File { .. }));
    }

    #[test]
    fn deserializes_http_transport_with_bearer_auth() {
        // The nested auth uses the same { type, config } shape as connector auth.
        let json = serde_json::json!({
            "namespace": "n",
            "transport": {
                "type": "http",
                "config": {
                    "url": "https://marquez/api/v1/lineage",
                    "auth": { "type": "bearer", "config": { "token": "secret" } }
                }
            }
        });
        let cfg: LineageConfig = serde_json::from_value(json).unwrap();
        match cfg.transport {
            Transport::Http {
                auth: Some(HttpAuth::Bearer { token }),
                ..
            } => {
                assert_eq!(token, "secret");
            }
            _ => panic!("expected http transport with bearer auth"),
        }
    }

    #[test]
    fn rejects_unknown_field() {
        let json = serde_json::json!({
            "namespace": "n",
            "transport": { "type": "file", "config": { "path": "/tmp/ol.jsonl" } },
            "bogus": true
        });
        assert!(serde_json::from_value::<LineageConfig>(json).is_err());
    }

    #[test]
    fn schema_generates() {
        let _ = schemars::schema_for!(LineageConfig);
    }
}

#[cfg(test)]
mod debug_redaction_tests {
    use super::*;

    #[test]
    fn debug_never_prints_secrets() {
        let v: HttpAuth =
            serde_json::from_str(r#"{"type":"bearer","config":{"token":"S3CRET-1"}}"#).unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
    }
}
