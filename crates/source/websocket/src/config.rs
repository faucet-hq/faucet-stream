//! Configuration types for the WebSocket source.

use base64::Engine;
use faucet_core::{AuthSpec, DEFAULT_BATCH_SIZE, FaucetError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

/// Configuration for the WebSocket source.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[schemars(extend("x-faucet-aliases" = ["max_reconnect_attempts", "reconnect_initial_backoff"]))]
#[serde(deny_unknown_fields)]
pub struct WebsocketSourceConfig {
    /// WebSocket endpoint, `ws://` or `wss://`. Supports `{placeholder}`
    /// parent-matrix context substitution.
    #[schemars(extend("x-faucet-resource" = "url"))]
    pub url: String,

    /// Authentication applied to the HTTP upgrade request. Either inline
    /// (`{ type, config }`) or a `{ ref: <name> }` pointer to a shared
    /// provider in the CLI's top-level `auth:` catalog.
    #[serde(default)]
    pub auth: AuthSpec<WebsocketAuth>,

    /// Subscription frames sent (in order) immediately after every
    /// (re)connect. Empty = send nothing.
    #[serde(default)]
    pub subscribe_messages: Vec<String>,

    /// How to interpret each incoming frame.
    #[serde(default)]
    pub message_format: WsMessageFormat,

    /// In `Json` mode, what to do when a frame is not valid JSON.
    #[serde(default)]
    pub on_parse_error: OnParseError,

    /// `false` (default) emits the record raw; `true` wraps it as
    /// `{ data, received_at, url }`.
    #[serde(default)]
    pub envelope: bool,

    /// If set, send a WebSocket Ping frame on this interval (seconds) to keep
    /// the connection alive through proxies/load balancers.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "faucet_core::config::duration_secs_option"
    )]
    #[schemars(with = "Option<u64>")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub ping_interval: Option<Duration>,

    /// Stop after this many messages. At least one of `max_messages` /
    /// `idle_timeout` must be set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_messages: Option<usize>,

    /// Stop after this many seconds with no message. The idle clock keeps
    /// ticking across reconnect gaps, so it also caps a connection outage.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "faucet_core::config::duration_secs_option"
    )]
    #[schemars(with = "Option<u64>")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub idle_timeout: Option<Duration>,

    /// Reconnect on transport error / non-1000 close.
    #[serde(default)]
    pub reconnect: bool,

    /// Base wait (seconds) for reconnect backoff. Default 1s.
    ///
    /// Retries grow **exponentially with jitter** from this base and are
    /// capped, so a dead endpoint is not dialled at a fixed rate forever.
    /// Set it to the delay you want before the *first* retry.
    /// Also accepted as `reconnect_initial_backoff` — the gRPC source's
    /// spelling for the same knob (#654 M20).
    #[serde(
        default = "default_backoff",
        alias = "reconnect_initial_backoff",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub reconnect_backoff: Duration,

    /// Cap on *consecutive* failed reconnects (resets on a received data
    /// frame — a handshake the server accepts and then closes still counts). `None` = unlimited (then `idle_timeout` is the natural cap).
    ///
    /// Spelled `reconnect_max_attempts` on the wire, matching the gRPC
    /// source's `reconnect_*` prefix; the historical `max_reconnect_attempts`
    /// stays accepted as an alias (#654 M20). The prefix used to be reversed
    /// between the two connectors, so a user who learned one spelling had the
    /// other silently ignored and reconnected without a bound.
    #[serde(
        default,
        rename = "reconnect_max_attempts",
        alias = "max_reconnect_attempts",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_reconnect_attempts: Option<usize>,

    /// Bound the max WebSocket message/frame size (bytes) to prevent runaway
    /// memory. `None` = tungstenite default (64 MiB message / 16 MiB frame).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-caller-max" = 67_108_864))]
    pub max_message_bytes: Option<usize>,

    /// Records per emitted [`StreamPage`](faucet_core::StreamPage). Default
    /// [`DEFAULT_BATCH_SIZE`]. `0` drains the entire run window into a single
    /// page (same sentinel as the Kafka source).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,

    /// Seconds allowed for the TCP connect + upgrade handshake and for sending
    /// the subscribe frames (default 30). Expiry counts as a connect failure,
    /// so `reconnect` retries it.
    #[serde(
        default = "default_connect_timeout",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub connect_timeout: Duration,
}

fn default_connect_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_backoff() -> Duration {
    Duration::from_secs(1)
}

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

/// Authentication for the WebSocket upgrade request.
#[derive(Clone, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum WebsocketAuth {
    /// No authentication (default).
    #[default]
    None,
    /// `Authorization: Bearer <token>`.
    Bearer {
        /// The token.
        token: String,
    },
    /// Arbitrary request headers.
    Custom {
        /// Header name to value; each is sent on the upgrade request.
        headers: BTreeMap<String, String>,
    },
}

impl std::fmt::Debug for WebsocketAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        faucet_core::util::fmt_redacted(f, "WebsocketAuth", self, &["token", "headers"])
    }
}

/// How each incoming frame is converted into a record.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WsMessageFormat {
    /// Parse the frame payload as JSON (default).
    #[default]
    Json,
    /// Emit the frame payload as a UTF-8 string (lossy for invalid UTF-8).
    RawString,
    /// Base64-encode the frame payload as a string.
    Binary,
}

/// What to do when a `Json`-mode frame is not valid JSON.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OnParseError {
    /// Abort the run with a [`FaucetError::Source`] (default).
    #[default]
    Fail,
    /// Log a warning and drop the frame.
    Skip,
}

impl WebsocketSourceConfig {
    /// Validate the config at construction time. Called by `WebsocketSource::new`.
    pub fn validate(&self) -> Result<(), FaucetError> {
        let url = self.url.trim();
        if url.is_empty() {
            return Err(FaucetError::Config(
                "websocket source: url must not be empty".into(),
            ));
        }
        if !(url.starts_with("ws://") || url.starts_with("wss://")) {
            return Err(FaucetError::Config(format!(
                "websocket source: url must start with ws:// or wss:// (got {})",
                envelope_url(url)
            )));
        }
        if self.max_messages.is_none() && self.idle_timeout.is_none() {
            return Err(FaucetError::Config(
                "websocket source: at least one of max_messages or idle_timeout must be set".into(),
            ));
        }
        if self.max_messages == Some(0) {
            return Err(FaucetError::Config(
                "websocket source: max_messages must be greater than 0".into(),
            ));
        }
        if self.idle_timeout.is_some_and(|d| d.is_zero()) {
            return Err(FaucetError::Config(
                "websocket source: idle_timeout must be greater than 0".into(),
            ));
        }
        if self.ping_interval.is_some_and(|d| d.is_zero()) {
            return Err(FaucetError::Config(
                "websocket source: ping_interval must be greater than 0 (omit it to send no \
                 pings)"
                    .into(),
            ));
        }
        if self.reconnect && self.reconnect_backoff.is_zero() {
            return Err(FaucetError::Config(
                "websocket source: reconnect_backoff must be greater than 0 when reconnect is \
                 on"
                .into(),
            ));
        }
        faucet_core::validate_batch_size(self.batch_size)?;
        if self.connect_timeout.is_zero() {
            return Err(FaucetError::Config(
                "websocket source: connect_timeout must be greater than 0".into(),
            ));
        }
        Ok(())
    }

    /// Set the per-page record count for
    /// [`Source::stream_pages`](faucet_core::Source::stream_pages). Pass `0` to
    /// drain the entire run window into a single page.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }
}

/// Convert a data-frame payload into a record value per `format`.
///
/// Returns `Ok(None)` only when `on_parse_error == Skip` swallows an invalid
/// `Json` frame; the caller drops it. Used for both Text and Binary frames —
/// `payload` is the raw frame bytes (for Text frames, the UTF-8 bytes).
pub(crate) fn decode_frame(
    format: WsMessageFormat,
    on_parse_error: OnParseError,
    payload: &[u8],
) -> Result<Option<Value>, FaucetError> {
    match format {
        WsMessageFormat::Json => match faucet_core::fidelity::from_slice(payload) {
            Ok(v) => Ok(Some(v)),
            Err(e) => match on_parse_error {
                OnParseError::Fail => {
                    Err(FaucetError::Source(format!("websocket json parse: {e}")))
                }
                OnParseError::Skip => {
                    tracing::warn!(error = %e, "websocket source: dropping non-JSON frame");
                    Ok(None)
                }
            },
        },
        WsMessageFormat::RawString => Ok(Some(Value::String(
            String::from_utf8_lossy(payload).into_owned(),
        ))),
        WsMessageFormat::Binary => {
            let encoded = base64::engine::general_purpose::STANDARD.encode(payload);
            Ok(Some(Value::String(encoded)))
        }
    }
}

/// The connection URL as written into an envelope: credentials redacted and
/// the query string and fragment dropped, since a URL token is the only way
/// some APIs take credentials and the envelope lands in every row.
pub(crate) fn envelope_url(url: &str) -> String {
    let redacted = faucet_core::redact_uri_credentials(url);
    let end = redacted.find(['?', '#']).unwrap_or(redacted.len());
    redacted[..end].to_string()
}

/// Wrap (or not) the decoded value into the emitted record shape.
///
/// `now_ms` is injected so the function stays pure and testable; the stream
/// loop passes `now_unix_ms()` only when `envelope` is true.
pub(crate) fn shape_record(value: Value, envelope: bool, url: &str, now_ms: u64) -> Value {
    if envelope {
        json!({ "data": value, "received_at": now_ms, "url": url })
    } else {
        value
    }
}

#[cfg(test)]
mod config_tests {
    use super::*;
    /// The value-fidelity corpus (#885): every record, serialized the way a
    /// producer sends it, decodes back unchanged.
    #[test]
    fn the_fidelity_corpus_decodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let mut landed = Vec::new();
        for record in &sent {
            let bytes = serde_json::to_vec(record).unwrap();
            landed.push(
                decode_frame(WsMessageFormat::Json, OnParseError::Fail, &bytes)
                    .unwrap()
                    .unwrap(),
            );
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    fn minimal() -> WebsocketSourceConfig {
        WebsocketSourceConfig {
            url: "wss://example.com/ws".into(),
            auth: AuthSpec::Inline(WebsocketAuth::None),
            subscribe_messages: vec![],
            message_format: WsMessageFormat::Json,
            on_parse_error: OnParseError::Fail,
            envelope: false,
            ping_interval: None,
            max_messages: Some(10),
            idle_timeout: None,
            reconnect: false,
            reconnect_backoff: Duration::from_secs(1),
            max_reconnect_attempts: None,
            max_message_bytes: None,
            batch_size: DEFAULT_BATCH_SIZE,
            connect_timeout: std::time::Duration::from_secs(30),
        }
    }

    #[test]
    fn zero_limits_and_intervals_are_refused() {
        let mut c = minimal();
        c.max_messages = Some(0);
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("max_messages")
        );
        let mut c = minimal();
        c.idle_timeout = Some(Duration::ZERO);
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("idle_timeout")
        );
        let mut c = minimal();
        c.ping_interval = Some(Duration::ZERO);
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("ping_interval")
        );
        let mut c = minimal();
        c.reconnect = true;
        c.reconnect_backoff = Duration::ZERO;
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("reconnect_backoff")
        );
        c.reconnect = false;
        assert!(c.validate().is_ok(), "an unused zero backoff keeps loading");
    }

    #[test]
    fn validate_accepts_minimal() {
        assert!(minimal().validate().is_ok());
    }

    #[test]
    fn validate_rejects_a_zero_connect_timeout() {
        let mut c = minimal();
        c.connect_timeout = Duration::ZERO;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("connect_timeout must be greater than 0"),
            "{err}"
        );
    }

    #[test]
    fn validate_rejects_empty_url() {
        let mut c = minimal();
        c.url = "  ".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_non_ws_scheme() {
        let mut c = minimal();
        c.url = "https://example.com".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_no_termination() {
        let mut c = minimal();
        c.max_messages = None;
        c.idle_timeout = None;
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_accepts_idle_only() {
        let mut c = minimal();
        c.max_messages = None;
        c.idle_timeout = Some(Duration::from_secs(5));
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_oversize_batch() {
        let mut c = minimal();
        c.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        assert!(c.validate().is_err());
    }

    #[test]
    fn auth_bearer_round_trips_as_adjacently_tagged() {
        // WebsocketAuth uses tag="type", content="config" (adjacent tagging).
        let json = serde_json::json!({"type": "bearer", "config": {"token": "abc"}});
        let auth: WebsocketAuth = serde_json::from_value(json).unwrap();
        assert_eq!(
            auth,
            WebsocketAuth::Bearer {
                token: "abc".into()
            }
        );
    }

    #[test]
    fn auth_spec_inline_round_trips() {
        // AuthSpec wraps WebsocketAuth; the inline shape uses the adjacent-tagged format.
        let json = serde_json::json!({"type": "bearer", "config": {"token": "tok"}});
        let spec: AuthSpec<WebsocketAuth> = serde_json::from_value(json).unwrap();
        assert!(matches!(
            spec,
            AuthSpec::Inline(WebsocketAuth::Bearer { .. })
        ));
    }

    #[test]
    fn auth_spec_ref_round_trips() {
        let json = serde_json::json!({"ref": "my-provider"});
        let spec: AuthSpec<WebsocketAuth> = serde_json::from_value(json).unwrap();
        assert_eq!(spec.reference_name(), Some("my-provider"));
    }
}

#[cfg(test)]
mod helper_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decode_json_object() {
        let v = decode_frame(WsMessageFormat::Json, OnParseError::Fail, br#"{"a":1}"#)
            .unwrap()
            .unwrap();
        assert_eq!(v, json!({"a": 1}));
    }

    #[test]
    fn decode_json_invalid_fails() {
        let r = decode_frame(WsMessageFormat::Json, OnParseError::Fail, b"not json");
        assert!(r.is_err());
    }

    #[test]
    fn decode_json_invalid_skipped_yields_none() {
        let r = decode_frame(WsMessageFormat::Json, OnParseError::Skip, b"not json").unwrap();
        assert!(r.is_none());
    }

    #[test]
    fn decode_raw_string() {
        let v = decode_frame(WsMessageFormat::RawString, OnParseError::Fail, b"hello")
            .unwrap()
            .unwrap();
        assert_eq!(v, json!("hello"));
    }

    #[test]
    fn decode_binary_base64() {
        let v = decode_frame(WsMessageFormat::Binary, OnParseError::Fail, b"hello")
            .unwrap()
            .unwrap();
        assert_eq!(v, json!("aGVsbG8=")); // base64("hello")
    }

    #[test]
    fn shape_raw_passthrough() {
        assert_eq!(
            envelope_url("wss://user:pw@stream.example.com/feed?token=abc#x"),
            "wss://stream.example.com/feed"
        );
        assert_eq!(envelope_url("wss://h/feed"), "wss://h/feed");
        let v = shape_record(json!({"a": 1}), false, "wss://x", 123);
        assert_eq!(v, json!({"a": 1}));
    }

    #[test]
    fn shape_enveloped() {
        let v = shape_record(json!({"a": 1}), true, "wss://x", 123);
        assert_eq!(
            v,
            json!({"data": {"a": 1}, "received_at": 123, "url": "wss://x"})
        );
    }

    #[test]
    fn both_reconnect_attempt_spellings_deserialize() {
        // The prefix used to be reversed between this source and the gRPC one,
        // so whichever spelling a user learned first was silently dropped on
        // the other connector and reconnects ran unbounded (#654 M20).
        let canonical: WebsocketSourceConfig = serde_json::from_value(serde_json::json!({
            "url": "wss://example.com/s", "reconnect_max_attempts": 4
        }))
        .unwrap();
        assert_eq!(canonical.max_reconnect_attempts, Some(4));

        let historical: WebsocketSourceConfig = serde_json::from_value(serde_json::json!({
            "url": "wss://example.com/s", "max_reconnect_attempts": 4
        }))
        .unwrap();
        assert_eq!(historical.max_reconnect_attempts, Some(4));

        // The gRPC source's backoff spelling is accepted here too.
        let aliased: WebsocketSourceConfig = serde_json::from_value(serde_json::json!({
            "url": "wss://example.com/s", "reconnect_initial_backoff": 9
        }))
        .unwrap();
        assert_eq!(aliased.reconnect_backoff, Duration::from_secs(9));
    }
}

#[cfg(test)]
mod debug_redaction_tests {
    use super::*;

    #[test]
    fn debug_never_prints_secrets() {
        let v: WebsocketAuth =
            serde_json::from_str(r#"{"type":"bearer","config":{"token":"S3CRET-1"}}"#).unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
        let v: WebsocketAuth =
            serde_json::from_str(r#"{"type":"custom","config":{"headers":{"X":"S3CRET-2"}}}"#)
                .unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
    }
}
