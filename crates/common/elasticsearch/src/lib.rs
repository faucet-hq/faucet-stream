#![cfg_attr(docsrs, feature(doc_cfg))]

//! # faucet-common-elasticsearch
//!
//! Shared configuration types for the [`faucet-stream`](https://crates.io/crates/faucet-stream)
//! Elasticsearch source and sink connectors.
//!
//! - [`ElasticsearchAuth`] — authentication modes (None, Basic, Bearer, ApiKey)
//! - [`ElasticsearchTls`] — the `tls:` block (private CA, client certificate,
//!   `insecure_skip_verify`) and [`build_client`], which applies it
//!
//! The enum derives `Serialize`, `Deserialize`, and `JsonSchema` so it round-trips
//! through YAML/JSON configs and CLI introspection. Its `Debug` impl masks
//! credentials (`password`, `token`, `key`) as `"***"` so accidental logging of a
//! config value never leaks secrets.

use faucet_core::{Credential, FaucetError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The `tls:` block of the Elasticsearch source and sink: a CA that signed
/// the cluster's certificate (`ca_cert_path` / `ca_cert_pem`, used in place
/// of the platform roots — self-managed Elasticsearch 8 ships a self-signed
/// CA), a client certificate for mutual TLS, and `insecure_skip_verify`.
pub type ElasticsearchTls = faucet_core::TlsOptions;

/// Build the HTTP client both connectors use: bounded connect and request
/// timeouts plus `tls`. `connector` prefixes errors (`"elasticsearch source"`).
pub fn build_client(
    connector: &str,
    connect_timeout: std::time::Duration,
    request_timeout: std::time::Duration,
    tls: &ElasticsearchTls,
) -> Result<faucet_core::http::Client, FaucetError> {
    let loaded = tls.load(connector)?;
    faucet_core::http::Client::builder()
        .connect_timeout(connect_timeout)
        .timeout(request_timeout)
        .tls(&loaded)
        // Bulk writes and delete-by-query are POSTs: a redirect must not turn
        // one into a GET that answers 200 without the writes.
        .refuse_method_changing_redirects(true)
        .build()
        .map_err(|e| match e {
            FaucetError::Config(m) => FaucetError::Config(format!("{connector}: {m}")),
            other => FaucetError::Config(format!("{connector} HTTP client: {other}")),
        })
}

/// Authentication method for Elasticsearch.
///
/// Serializes as `{ type: <method>, config: { … } }` (adjacent tagging,
/// snake_case discriminators) — the consistent auth wire shape shared by
/// every faucet connector.
#[derive(Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum ElasticsearchAuth {
    /// No authentication.
    #[default]
    None,
    /// HTTP Basic authentication.
    Basic {
        /// User name.
        username: String,
        /// Password.
        password: String,
    },
    /// Bearer token authentication.
    Bearer {
        /// The token, sent as `Authorization: Bearer <token>`.
        token: String,
    },
    /// API key authentication (sent as `ApiKey` in the `Authorization` header).
    ApiKey {
        /// The encoded API key, sent verbatim as
        /// `Authorization: ApiKey <key>`.
        key: String,
    },
}

/// Map a [`Credential`] from a shared [`faucet_core::AuthProvider`] onto an
/// [`ElasticsearchAuth`] variant.
///
/// Elasticsearch supports `Bearer` and `Basic` credentials. The `Header` and
/// `Token` credential variants have no equivalent Elasticsearch auth mode, so
/// they return [`FaucetError::Auth`].
pub fn credential_to_auth(cred: Credential) -> Result<ElasticsearchAuth, FaucetError> {
    match cred {
        Credential::Bearer(token) => Ok(ElasticsearchAuth::Bearer { token }),
        Credential::Basic { username, password } => {
            Ok(ElasticsearchAuth::Basic { username, password })
        }
        other => Err(FaucetError::Auth(format!(
            "Elasticsearch auth provider must yield a bearer or basic credential, got {other:?}"
        ))),
    }
}

impl std::fmt::Debug for ElasticsearchAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "None"),
            Self::Basic { username, .. } => f
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &"***")
                .finish(),
            Self::Bearer { .. } => write!(f, "Bearer(***)"),
            Self::ApiKey { .. } => write!(f, "ApiKey(***)"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_masks_basic_password() {
        let auth = ElasticsearchAuth::Basic {
            username: "user".into(),
            password: "secret".into(),
        };
        let debug = format!("{auth:?}");
        assert!(debug.contains("user"));
        assert!(debug.contains("***"));
        assert!(!debug.contains("secret"));
    }

    #[test]
    fn debug_masks_bearer_token() {
        let auth = ElasticsearchAuth::Bearer {
            token: "my-token".into(),
        };
        let debug = format!("{auth:?}");
        assert!(debug.contains("***"));
        assert!(!debug.contains("my-token"));
    }

    #[test]
    fn debug_masks_api_key() {
        let auth = ElasticsearchAuth::ApiKey {
            key: "my-key".into(),
        };
        let debug = format!("{auth:?}");
        assert!(debug.contains("***"));
        assert!(!debug.contains("my-key"));
    }

    #[test]
    fn debug_none_renders_unit() {
        let auth = ElasticsearchAuth::None;
        assert_eq!(format!("{auth:?}"), "None");
    }

    #[test]
    fn serde_round_trip_basic() {
        let auth = ElasticsearchAuth::Basic {
            username: "u".into(),
            password: "p".into(),
        };
        let json = serde_json::to_string(&auth).unwrap();
        assert_eq!(
            json,
            r#"{"type":"basic","config":{"username":"u","password":"p"}}"#
        );
        let parsed: ElasticsearchAuth = serde_json::from_str(&json).unwrap();
        assert!(matches!(parsed, ElasticsearchAuth::Basic { .. }));
    }

    #[test]
    fn serde_round_trip_none() {
        let json = serde_json::to_string(&ElasticsearchAuth::None).unwrap();
        assert_eq!(json, r#"{"type":"none"}"#);
        let parsed: ElasticsearchAuth = serde_json::from_str(&json).unwrap();
        assert!(matches!(parsed, ElasticsearchAuth::None));
    }

    #[test]
    fn serde_round_trip_bearer() {
        let auth = ElasticsearchAuth::Bearer { token: "t".into() };
        let json = serde_json::to_string(&auth).unwrap();
        assert_eq!(json, r#"{"type":"bearer","config":{"token":"t"}}"#);
        let parsed: ElasticsearchAuth = serde_json::from_str(&json).unwrap();
        assert!(matches!(parsed, ElasticsearchAuth::Bearer { .. }));
    }

    #[test]
    fn serde_round_trip_api_key() {
        let auth = ElasticsearchAuth::ApiKey { key: "k".into() };
        let json = serde_json::to_string(&auth).unwrap();
        assert_eq!(json, r#"{"type":"api_key","config":{"key":"k"}}"#);
        let parsed: ElasticsearchAuth = serde_json::from_str(&json).unwrap();
        assert!(matches!(parsed, ElasticsearchAuth::ApiKey { .. }));
    }

    #[test]
    fn build_client_applies_and_reports_tls() {
        let d = std::time::Duration::from_secs(1);
        assert!(build_client("elasticsearch source", d, d, &ElasticsearchTls::default()).is_ok());
        let missing = ElasticsearchTls {
            ca_cert_path: Some("/nonexistent/ca.pem".into()),
            ..Default::default()
        };
        let e = build_client("elasticsearch source", d, d, &missing)
            .unwrap_err()
            .to_string();
        assert!(e.contains("elasticsearch source: cannot read"), "{e}");
        let bad = ElasticsearchTls {
            ca_cert_pem: Some(
                "-----BEGIN CERTIFICATE-----\n!!\n-----END CERTIFICATE-----\n".into(),
            ),
            ..Default::default()
        };
        let e = build_client("elasticsearch sink", d, d, &bad)
            .unwrap_err()
            .to_string();
        assert!(e.contains("elasticsearch sink: tls:"), "{e}");
    }
}

/// Apply `auth` to a request. Basic and Bearer use reqwest's helpers, which
/// mark the value sensitive; an API key is marked the same way, so it is
/// redacted from `Debug` output, never indexed by HPACK and dropped on a
/// redirect to another origin (API-CONN-L10). A key that cannot be a header
/// value is left to reqwest, which fails the request with a builder error.
pub fn apply_auth(
    req: reqwest::RequestBuilder,
    auth: &ElasticsearchAuth,
) -> reqwest::RequestBuilder {
    match auth {
        ElasticsearchAuth::None => req,
        ElasticsearchAuth::Basic { username, password } => req.basic_auth(username, Some(password)),
        ElasticsearchAuth::Bearer { token } => req.bearer_auth(token),
        ElasticsearchAuth::ApiKey { key } => {
            let value = format!("ApiKey {key}");
            match reqwest::header::HeaderValue::from_str(&value) {
                Ok(mut v) => {
                    v.set_sensitive(true);
                    req.header(reqwest::header::AUTHORIZATION, v)
                }
                Err(_) => req.header(reqwest::header::AUTHORIZATION, value),
            }
        }
    }
}

/// The `Authorization` header value `auth` sends, marked sensitive, or `None`
/// for [`ElasticsearchAuth::None`] or a value that cannot be a header.
pub fn authorization_value(auth: &ElasticsearchAuth) -> Option<reqwest::header::HeaderValue> {
    let text = match auth {
        ElasticsearchAuth::None => return None,
        ElasticsearchAuth::Basic { username, password } => {
            use std::io::Write as _;
            let mut raw = Vec::new();
            let _ = write!(raw, "{username}:{password}");
            format!("Basic {}", base64_standard(&raw))
        }
        ElasticsearchAuth::Bearer { token } => format!("Bearer {token}"),
        ElasticsearchAuth::ApiKey { key } => format!("ApiKey {key}"),
    };
    let mut value = reqwest::header::HeaderValue::from_str(&text).ok()?;
    value.set_sensitive(true);
    Some(value)
}

/// Standard base64 with padding (RFC 4648), for `Basic` credentials.
fn base64_standard(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// Remembers the credential a connector last took from its shared provider, so
/// a `401` can tell the provider which credential the server rejected.
#[derive(Debug, Default)]
pub struct Reauth {
    sent: std::sync::Mutex<Option<Credential>>,
}

impl Reauth {
    /// Record the credential about to be sent.
    pub fn remember(&self, credential: &Credential) {
        if let Ok(mut sent) = self.sent.lock() {
            *sent = Some(credential.clone());
        }
    }

    /// `req` with a fresh credential in its `Authorization` header, after the
    /// provider was told the remembered one is stale (it refreshes once even
    /// when several requests hit the same `401`). The refresh runs inside the
    /// run's deadline and cancel scope, unmetered and without a per-attempt
    /// timeout, like the core helper. A `401` is issued before the request is
    /// processed, so sending it once more is safe.
    pub async fn refreshed(
        &self,
        calls: &faucet_core::CallContext,
        provider: &faucet_core::SharedAuthProvider,
        req: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, FaucetError> {
        let stale = self
            .sent
            .lock()
            .ok()
            .and_then(|sent| sent.clone())
            .ok_or_else(|| {
                FaucetError::Auth("the server rejected a credential that was never sent".into())
            })?;
        tracing::warn!(
            provider = provider.provider_name(),
            "the server rejected the shared credential; re-authenticating and retrying once"
        );
        let fresh = calls
            .clone()
            .with_roundtrip_metering(false)
            .without_timeout()
            .call_once("auth", provider.invalidate(&stale))
            .await?;
        self.remember(&fresh);
        let auth = credential_to_auth(fresh)?;
        let Some(value) = authorization_value(&auth) else {
            return Err(FaucetError::Auth(
                "the refreshed credential cannot be sent as an Authorization header".into(),
            ));
        };
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::AUTHORIZATION, value);
        // `headers` replaces an `Authorization` the request already carries.
        Ok(req.headers(headers))
    }
}

#[cfg(test)]
mod apply_auth_tests {
    use super::*;

    #[test]
    #[allow(clippy::disallowed_methods)] // builds a request only to read its headers
    fn an_api_key_header_is_sensitive() {
        let req = apply_auth(
            reqwest::Client::new().get("http://h/"),
            &ElasticsearchAuth::ApiKey { key: "abc".into() },
        )
        .build()
        .unwrap();
        let v = req.headers().get(reqwest::header::AUTHORIZATION).unwrap();
        assert!(v.is_sensitive());
        assert_eq!(v.to_str().unwrap(), "ApiKey abc");
    }

    #[test]
    fn base64_matches_the_rfc_vectors() {
        for (raw, want) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64_standard(raw.as_bytes()), want, "{raw}");
        }
    }

    #[test]
    fn every_scheme_has_a_sensitive_authorization_value() {
        let basic = authorization_value(&ElasticsearchAuth::Basic {
            username: "Aladdin".into(),
            password: "open sesame".into(),
        })
        .unwrap();
        assert_eq!(
            basic.to_str().unwrap(),
            "Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ=="
        );
        assert!(basic.is_sensitive());
        let bearer = authorization_value(&ElasticsearchAuth::Bearer { token: "t".into() }).unwrap();
        assert_eq!(bearer.to_str().unwrap(), "Bearer t");
        assert!(authorization_value(&ElasticsearchAuth::None).is_none());
        assert!(
            authorization_value(&ElasticsearchAuth::ApiKey {
                key: "bad\nkey".into()
            })
            .is_none()
        );
    }

    #[derive(Debug)]
    struct Rotating {
        invalidated: std::sync::Mutex<Vec<Credential>>,
    }

    #[faucet_core::async_trait]
    impl faucet_core::AuthProvider for Rotating {
        fn provider_name(&self) -> &'static str {
            "rotating"
        }
        async fn credential(&self) -> Result<Credential, FaucetError> {
            Ok(Credential::Bearer("old".into()))
        }
        async fn invalidate(&self, stale: &Credential) -> Result<Credential, FaucetError> {
            self.invalidated.lock().unwrap().push(stale.clone());
            Ok(Credential::Bearer("new".into()))
        }
    }

    #[tokio::test]
    #[allow(clippy::disallowed_methods)] // builds a request only to read its headers
    async fn a_refreshed_request_replaces_the_stale_credential() {
        let provider = std::sync::Arc::new(Rotating {
            invalidated: std::sync::Mutex::new(Vec::new()),
        });
        let shared: faucet_core::SharedAuthProvider = provider.clone();
        let reauth = Reauth::default();
        let sent = Credential::Bearer("old".into());
        reauth.remember(&sent);
        let req = reqwest::Client::new().get("http://h/").bearer_auth("old");
        let calls = faucet_core::CallContext::default();
        let refreshed = reauth.refreshed(&calls, &shared, req).await.unwrap();
        let built = refreshed.build().unwrap();
        let values: Vec<_> = built
            .headers()
            .get_all(reqwest::header::AUTHORIZATION)
            .iter()
            .collect();
        assert_eq!(
            values.len(),
            1,
            "the stale header is replaced, not added to"
        );
        assert_eq!(values[0].to_str().unwrap(), "Bearer new");
        assert!(values[0].is_sensitive());
        assert_eq!(*provider.invalidated.lock().unwrap(), vec![sent]);
        // Nothing sent yet: there is no credential to call stale.
        let fresh = Reauth::default();
        let req = reqwest::Client::new().get("http://h/");
        assert!(fresh.refreshed(&calls, &shared, req).await.is_err());
    }
}
