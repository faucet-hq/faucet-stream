//! Confluent Schema Registry client and wire-envelope handling.
//!
//! All four moving pieces live behind the `schema-registry` Cargo feature:
//!
//! - [`SchemaRegistryConfig`] — connection settings.
//! - [`envelope`] — encode/decode the Confluent wire envelope
//!   `[magic_byte: 0x00][schema_id: be u32][payload bytes...]`.
//! - [`client::SchemaRegistryClient`] — HTTP client with an LRU schema cache.
//! - The per-format codecs (`avro`, `protobuf`, `json_schema`) live in
//!   sibling modules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::time::Duration;

use crate::BasicAuth;

pub mod avro;
pub mod client;
pub mod envelope;
pub mod fault;
pub mod json_schema;
pub mod protobuf;

/// Confluent Schema Registry connection settings.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
pub struct SchemaRegistryConfig {
    /// Base URL of the schema registry (`http://` or `https://`).
    #[schemars(extend("x-faucet-resource" = "url"))]
    pub url: String,
    /// HTTP basic credentials for the registry. Omit for a registry without
    /// authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<BasicAuth>,
    /// Most schemas kept in the in-memory cache; the least recently used is
    /// dropped first. At least 1. Default 1024.
    #[serde(default = "default_cache_capacity")]
    pub cache_capacity: usize,
    /// Timeout of one registry request, in seconds. Default 10.
    #[serde(
        default = "default_request_timeout",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub request_timeout: Duration,
}

impl std::fmt::Debug for SchemaRegistryConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaRegistryConfig")
            .field("url", &faucet_core::redact_uri_credentials(&self.url))
            .field("auth", &self.auth)
            .field("cache_capacity", &self.cache_capacity)
            .field("request_timeout", &self.request_timeout)
            .finish()
    }
}

fn default_cache_capacity() -> usize {
    1024
}

fn default_request_timeout() -> Duration {
    Duration::from_secs(10)
}

impl SchemaRegistryConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            auth: None,
            cache_capacity: default_cache_capacity(),
            request_timeout: default_request_timeout(),
        }
    }

    pub fn validate(&self) -> Result<(), faucet_core::FaucetError> {
        let parsed = url::Url::parse(&self.url).map_err(|e| {
            faucet_core::FaucetError::Config(format!(
                "schema_registry.url '{}' is not a valid URL: {e}",
                faucet_core::redact_uri_credentials(&self.url)
            ))
        })?;
        match parsed.scheme() {
            "http" | "https" => {}
            other => {
                return Err(faucet_core::FaucetError::Config(format!(
                    "schema_registry.url scheme must be http or https, got '{other}'"
                )));
            }
        }
        if self.request_timeout.is_zero() {
            return Err(faucet_core::FaucetError::Config(
                "schema_registry.request_timeout must be at least 1 second".into(),
            ));
        }
        if self.cache_capacity == 0 {
            return Err(faucet_core::FaucetError::Config(
                "schema_registry.cache_capacity must be at least 1".into(),
            ));
        }
        Ok(())
    }
}
