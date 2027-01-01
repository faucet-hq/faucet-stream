//! Authentication strategies for REST APIs.

pub mod api_key;
pub mod basic;
pub mod bearer;
pub mod custom;
pub mod oauth2;
pub mod token_endpoint;

use faucet_core::FaucetError;
use reqwest::header::HeaderMap;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
pub use token_endpoint::ResponseValidator;

/// Body encoding for the token-endpoint request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TokenBodyEncoding {
    /// JSON body (`application/json`) — the default (back-compat).
    #[default]
    Json,
    /// Form-urlencoded body (`application/x-www-form-urlencoded`) — required by
    /// RFC-6749 OAuth token endpoints (most OAuth servers),
    /// which reject a JSON body with `unsupported_grant_type`.
    Form,
}

/// The reqwest client a one-shot token fetch uses, built through
/// [`faucet_core::http`] (#880). It follows no redirects: a token request
/// carries its secret in the body, which must not be replayed elsewhere.
pub(crate) fn token_client() -> reqwest::Client {
    faucet_core::http::Client::new()
        .expect("a default HTTP client always builds")
        .inner()
        .clone()
}

/// JSON members whose values a token endpoint's error body may carry and an
/// error message must never repeat.
const SENSITIVE_MEMBERS: &[&str] = &[
    "access_token",
    "refresh_token",
    "id_token",
    "client_secret",
    "password",
];

/// Most of a token endpoint's reply that is read: a token reply is a few
/// hundred bytes, so a larger body is a misbehaving or hostile server.
pub(crate) const TOKEN_REPLY_MAX_BYTES: u64 = 1 << 20;

/// A bounded, masked excerpt of a failed token response's body for an error
/// message: at most [`faucet_core::util::DEFAULT_ERROR_BODY_MAX_LEN`] bytes
/// are read, string values of credential members are replaced with `***`,
/// and registered secrets are redacted.
pub(crate) async fn token_error_body(mut resp: reqwest::Response) -> String {
    let max = faucet_core::util::DEFAULT_ERROR_BODY_MAX_LEN;
    let mut raw: Vec<u8> = Vec::new();
    let mut more = false;
    while let Ok(Some(chunk)) = resp.chunk().await {
        raw.extend_from_slice(&chunk);
        if raw.len() > max {
            more = true;
            break;
        }
    }
    let text = mask_sensitive_members(&String::from_utf8_lossy(&raw));
    let text = if more || text.len() > max {
        let end = text.floor_char_boundary(max.min(text.len()));
        format!("{}...(truncated)", &text[..end])
    } else {
        text
    };
    faucet_core::redact::redact(&text)
}

/// `text` with the string value of every [`SENSITIVE_MEMBERS`] key replaced
/// by `***`. Works on a truncated document too (an unterminated value is
/// masked to the end).
fn mask_sensitive_members(text: &str) -> String {
    let mut out = text.to_string();
    for key in SENSITIVE_MEMBERS {
        let needle = format!("\"{key}\"");
        let mut from = 0;
        while let Some(found) = out[from..].find(&needle) {
            let after_key = from + found + needle.len();
            let rest = &out[after_key..];
            let trimmed = rest.trim_start();
            let Some(after_colon) = trimmed.strip_prefix(':') else {
                from = after_key;
                continue;
            };
            let value = after_colon.trim_start();
            if !value.starts_with('"') {
                from = after_key;
                continue;
            }
            let start = out.len() - value.len() + 1;
            let bytes = out.as_bytes();
            let mut end = start;
            while end < bytes.len() && bytes[end] != b'"' {
                end += if bytes[end] == b'\\' { 2 } else { 1 };
            }
            let end = end.min(out.len());
            out.replace_range(start..end, "***");
            from = start + 3;
        }
    }
    out
}

/// Supported authentication methods.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum Auth {
    /// No authentication.
    None,
    /// Bearer token in the `Authorization` header.
    Bearer {
        /// The token, sent as `Authorization: Bearer <token>`.
        token: String,
    },
    /// HTTP Basic authentication (`Authorization: Basic <base64 username:password>`).
    Basic {
        /// User name.
        username: String,
        /// Password.
        password: String,
    },
    /// API key sent in a request header.
    ApiKey {
        /// Name of the header that carries the key, e.g. `X-API-Key`.
        header: String,
        /// The API key.
        value: String,
    },
    /// API key sent as a query parameter (e.g. `?api_key=secret`).
    ///
    /// Some APIs require the key in the URL rather than a header. The `param`
    /// field is the query parameter name, and `value` is the key itself.
    ApiKeyQuery {
        /// Name of the query parameter that carries the key.
        param: String,
        /// The API key.
        value: String,
    },
    /// OAuth 2.0 client-credentials grant: a token is fetched from `token_url`
    /// and sent as a bearer token.
    #[serde(rename = "oauth2")]
    OAuth2 {
        /// URL of the token endpoint.
        #[schemars(extend("x-faucet-resource" = "url"))]
        token_url: String,
        /// OAuth client id.
        client_id: String,
        /// OAuth client secret.
        client_secret: String,
        /// Scopes to request, sent space-separated. May be empty.
        scopes: Vec<String>,
        /// Fraction of `expires_in` after which the cached token is considered
        /// expired and a new one is fetched. Must be in `(0.0, 1.0]`.
        /// Defaults to `0.9` (refresh after 90 % of the token lifetime).
        #[serde(default = "default_expiry_ratio")]
        expiry_ratio: f64,
    },
    /// Fetch a token from an arbitrary HTTP endpoint.
    ///
    /// The endpoint is called, the token is extracted from the JSON response
    /// using `token_path` (a JSONPath expression), and then used as a Bearer
    /// token (or in a custom header if `header_name` is set).
    ///
    /// Tokens are cached and refreshed automatically when `expiry_path`
    /// is provided and the server returns an expiry value.
    TokenEndpoint {
        /// URL of the token endpoint.
        #[schemars(extend("x-faucet-resource" = "url"))]
        url: String,
        /// HTTP method for the token request (e.g. GET, POST).
        #[serde(with = "crate::serde_helpers::http_method")]
        #[schemars(with = "String")]
        method: reqwest::Method,
        /// Headers to send with the token request (e.g. API keys, content type).
        #[serde(skip, default)]
        headers: HeaderMap,
        /// Optional JSON body for the token request.
        #[schemars(extend("x-faucet-opaque" = "arbitrary HTTP JSON body"))]
        body: Option<serde_json::Value>,
        /// JSONPath expression to extract the token string from the response.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        token_path: String,
        /// Optional JSONPath expression to extract the expiry (in seconds)
        /// from the response. When absent, the token is cached indefinitely.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        expiry_path: Option<String>,
        /// Fraction of the expiry after which the token is proactively refreshed.
        /// Must be in `(0.0, 1.0]`. Defaults to `0.9`.
        #[serde(default = "default_expiry_ratio")]
        expiry_ratio: f64,
        /// Body encoding: `json` (default) or `form`
        /// (`application/x-www-form-urlencoded`, required by RFC-6749 OAuth
        /// token endpoints).
        #[serde(default)]
        encoding: TokenBodyEncoding,
        /// Optional callback to decide whether the token endpoint response is
        /// successful. Receives the HTTP status code. When `None`, defaults to
        /// `status.is_success()` (2xx).
        #[serde(skip, default)]
        response_validator: Option<ResponseValidator>,
    },
    /// Arbitrary headers attached to every request (e.g. multi-tenant routing,
    /// API keys split across several headers).
    Custom {
        /// Header name to value; each is sent on every request.
        headers: HashMap<String, String>,
    },
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        faucet_core::util::fmt_redacted(
            f,
            "Auth",
            self,
            &[
                "token",
                "password",
                "value",
                "client_secret",
                "body",
                "headers",
            ],
        )
    }
}

impl Auth {
    /// Apply header-based auth to the request headers.
    ///
    /// `ApiKeyQuery` is a no-op here — it is applied as a query parameter by
    /// `RestStream::execute_request` instead.
    pub fn apply(&self, headers: &mut HeaderMap) -> Result<(), FaucetError> {
        match self {
            Auth::None | Auth::ApiKeyQuery { .. } => Ok(()),
            Auth::Bearer { token } => bearer::apply(headers, token),
            Auth::Basic { username, password } => basic::apply(headers, username, password),
            Auth::ApiKey { header, value } => api_key::apply(headers, header, value),
            // OAuth2 is resolved to Auth::Bearer by RestStream before apply() is called.
            // If apply() is reached with an OAuth2 variant, it means the caller bypassed
            // RestStream — return a clear error rather than silently sending no auth.
            Auth::OAuth2 { .. } => Err(FaucetError::Auth(
                "OAuth2 auth must be resolved to a bearer token before applying; \
                 use RestStream (which resolves it automatically) or call \
                 fetch_oauth2_token() and construct Auth::Bearer { token } directly"
                    .into(),
            )),
            // TokenEndpoint is resolved to Auth::Bearer by RestStream before apply().
            Auth::TokenEndpoint { .. } => Err(FaucetError::Auth(
                "TokenEndpoint auth must be resolved to a bearer token before applying; \
                 use RestStream (which resolves it automatically) or call \
                 fetch_token_from_endpoint() and construct Auth::Bearer { token } directly"
                    .into(),
            )),
            Auth::Custom { headers: extra } => custom::apply(headers, extra),
        }
    }
}

pub use oauth2::fetch_oauth2_token;
pub use token_endpoint::fetch_token_from_endpoint;

/// The documented `expiry_ratio` default: refresh after 90 % of the token lifetime.
fn default_expiry_ratio() -> f64 {
    0.9
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_serializes_as_type_config() {
        let a = Auth::Bearer { token: "t".into() };
        let v = serde_json::to_value(&a).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"type": "bearer", "config": {"token": "t"}})
        );
        let back: Auth = serde_json::from_value(v).unwrap();
        assert!(matches!(back, Auth::Bearer { token } if token == "t"));
    }

    #[test]
    fn auth_unit_variant_has_no_config() {
        let v = serde_json::to_value(Auth::None).unwrap();
        assert_eq!(v, serde_json::json!({"type": "none"}));
    }

    #[test]
    fn auth_snake_case_discriminators() {
        let a = Auth::ApiKey {
            header: "X-Key".into(),
            value: "v".into(),
        };
        let v = serde_json::to_value(&a).unwrap();
        assert_eq!(v["type"], "api_key");
        assert_eq!(v["config"]["header"], "X-Key");
    }

    #[test]
    fn auth_none_is_noop() {
        let mut headers = HeaderMap::new();
        Auth::None.apply(&mut headers).unwrap();
        assert!(headers.is_empty());
    }

    #[test]
    fn auth_bearer_sets_authorization_header() {
        let mut headers = HeaderMap::new();
        Auth::Bearer {
            token: "my-token".into(),
        }
        .apply(&mut headers)
        .unwrap();
        assert_eq!(headers.get("authorization").unwrap(), "Bearer my-token");
    }

    #[test]
    fn auth_basic_sets_authorization_header() {
        let mut headers = HeaderMap::new();
        Auth::Basic {
            username: "user".into(),
            password: "pass".into(),
        }
        .apply(&mut headers)
        .unwrap();
        let value = headers.get("authorization").unwrap().to_str().unwrap();
        assert!(value.starts_with("Basic "));
    }

    #[test]
    fn auth_api_key_sets_custom_header() {
        let mut headers = HeaderMap::new();
        Auth::ApiKey {
            header: "X-Api-Key".into(),
            value: "secret".into(),
        }
        .apply(&mut headers)
        .unwrap();
        assert_eq!(headers.get("x-api-key").unwrap(), "secret");
    }

    #[test]
    fn auth_api_key_query_is_noop_on_apply() {
        let mut headers = HeaderMap::new();
        Auth::ApiKeyQuery {
            param: "api_key".into(),
            value: "secret".into(),
        }
        .apply(&mut headers)
        .unwrap();
        assert!(headers.is_empty());
    }

    /// `expiry_ratio` is optional on the wire (an additive field must never
    /// break an existing config) and defaults to the documented 0.9.
    #[test]
    fn expiry_ratio_defaults_when_omitted() {
        let a: Auth = serde_json::from_value(serde_json::json!({
            "type": "oauth2",
            "config": {"token_url": "https://x/t", "client_id": "i", "client_secret": "s", "scopes": []}
        }))
        .unwrap();
        assert!(
            matches!(a, Auth::OAuth2 { expiry_ratio, .. } if (expiry_ratio - 0.9).abs() < f64::EPSILON)
        );
        let a: Auth = serde_json::from_value(serde_json::json!({
            "type": "token_endpoint",
            "config": {"url": "https://x/t", "method": "POST", "token_path": "$.token"}
        }))
        .unwrap();
        assert!(
            matches!(a, Auth::TokenEndpoint { expiry_ratio, .. } if (expiry_ratio - 0.9).abs() < f64::EPSILON)
        );
        let a: Auth = serde_json::from_value(serde_json::json!({
            "type": "oauth2",
            "config": {"token_url": "https://x/t", "client_id": "i", "client_secret": "s", "scopes": [], "expiry_ratio": 0.5}
        }))
        .unwrap();
        assert!(
            matches!(a, Auth::OAuth2 { expiry_ratio, .. } if (expiry_ratio - 0.5).abs() < f64::EPSILON)
        );
    }

    #[test]
    fn auth_oauth2_errors_on_direct_apply() {
        let mut headers = HeaderMap::new();
        let result = Auth::OAuth2 {
            token_url: "https://auth.example.com/token".into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
            scopes: vec![],
            expiry_ratio: 0.9,
        }
        .apply(&mut headers);
        assert!(result.is_err());
        assert!(matches!(result, Err(FaucetError::Auth(_))));
    }

    #[test]
    fn auth_token_endpoint_errors_on_direct_apply() {
        let mut headers = HeaderMap::new();
        let result = Auth::TokenEndpoint {
            url: "https://auth.example.com/token".into(),
            method: reqwest::Method::POST,
            headers: HeaderMap::new(),
            body: None,
            token_path: "$.token".into(),
            expiry_path: None,
            expiry_ratio: 0.9,
            encoding: TokenBodyEncoding::default(),
            response_validator: None,
        }
        .apply(&mut headers);
        assert!(result.is_err());
        assert!(matches!(result, Err(FaucetError::Auth(_))));
    }

    #[test]
    fn auth_custom_headers() {
        let mut headers = HeaderMap::new();
        let custom = Auth::Custom {
            headers: [("x-custom".to_string(), "value".to_string())]
                .into_iter()
                .collect(),
        };
        custom.apply(&mut headers).unwrap();
        assert_eq!(headers.get("x-custom").unwrap(), "value");
    }

    #[test]
    fn auth_custom_round_trips_through_json() {
        let auth = Auth::Custom {
            headers: [
                ("x-tenant".to_string(), "acme".to_string()),
                ("x-region".to_string(), "us".to_string()),
            ]
            .into_iter()
            .collect(),
        };
        let json = serde_json::to_value(&auth).unwrap();
        let restored: Auth = serde_json::from_value(json).unwrap();
        let mut headers = HeaderMap::new();
        restored.apply(&mut headers).unwrap();
        assert_eq!(headers.get("x-tenant").unwrap(), "acme");
        assert_eq!(headers.get("x-region").unwrap(), "us");
    }

    #[test]
    fn auth_bearer_round_trips_through_json() {
        let auth = Auth::Bearer {
            token: "tok".into(),
        };
        let json = serde_json::to_value(&auth).unwrap();
        let restored: Auth = serde_json::from_value(json).unwrap();
        let mut headers = HeaderMap::new();
        restored.apply(&mut headers).unwrap();
        assert_eq!(headers.get("authorization").unwrap(), "Bearer tok");
    }

    #[test]
    fn auth_debug_format() {
        let auth = Auth::None;
        assert_eq!(format!("{auth:?}"), r#"Auth({"type":"none"})"#);

        let auth = Auth::Bearer {
            token: "tok".into(),
        };
        let debug = format!("{auth:?}");
        assert!(
            debug.contains("bearer") && !debug.contains("tok\""),
            "{debug}"
        );
    }

    #[test]
    fn auth_clone() {
        let auth = Auth::Bearer {
            token: "token".into(),
        };
        let cloned = auth.clone();
        let mut h = HeaderMap::new();
        cloned.apply(&mut h).unwrap();
        assert_eq!(h.get("authorization").unwrap(), "Bearer token");
    }
}

#[cfg(test)]
mod debug_redaction_tests {
    #[test]
    fn mask_sensitive_members_hides_credential_values() {
        let masked = super::mask_sensitive_members(
            r#"{"error":"invalid","access_token" : "eyJ\"x","refresh_token":"r1","expires_in":5}"#,
        );
        assert_eq!(
            masked,
            r#"{"error":"invalid","access_token" : "***","refresh_token":"***","expires_in":5}"#
        );
        assert_eq!(
            super::mask_sensitive_members(r#"{"id_token":"abc"#),
            r#"{"id_token":"***"#
        );
        assert_eq!(
            super::mask_sensitive_members(r#"{"access_token":null,"password"}"#),
            r#"{"access_token":null,"password"}"#
        );
    }

    use super::*;

    #[test]
    fn debug_never_prints_secrets() {
        let v: Auth = serde_json::from_str(
            r#"{"type":"basic","config":{"username":"u","password":"S3CRET-1"}}"#,
        )
        .unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
        let v: Auth = serde_json::from_str(
            r#"{"type":"api_key","config":{"header":"X-K","value":"S3CRET-2"}}"#,
        )
        .unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
        let v: Auth =
            serde_json::from_str(r#"{"type":"custom","config":{"headers":{"X-A":"S3CRET-3"}}}"#)
                .unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
        let v: Auth = serde_json::from_str(r#"{"type":"oauth2","config":{"token_url":"http://t","client_id":"c","client_secret":"S3CRET-4","scopes":[]}}"#).unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
    }
}
