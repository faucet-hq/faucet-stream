//! HTTP sink executor.

use crate::config::{HttpBatchMode, HttpSinkAuth, HttpSinkConfig};
use async_trait::async_trait;
use faucet_core::driver::{DriverSink, HttpBatching, HttpDriver, HttpSinkDriver};
use faucet_core::http::Client;
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::util::{DEFAULT_ERROR_BODY_MAX_LEN, check_http_response_rate_limited};
use faucet_core::{AuthSpec, Credential, FaucetError, SharedAuthProvider};
use serde_json::Value;
use std::collections::HashMap;

/// Map a [`Credential`] from a shared provider onto the [`HttpSinkAuth`]
/// representation so the existing header-application path can be reused.
fn credential_to_auth(cred: Credential) -> HttpSinkAuth {
    match cred {
        Credential::Bearer(token) => HttpSinkAuth::Bearer { token },
        Credential::Token(token) => HttpSinkAuth::Custom {
            headers: HashMap::from([("Authorization".to_string(), token)]),
        },
        Credential::Basic { username, password } => HttpSinkAuth::Basic { username, password },
        Credential::Header { name, value } => HttpSinkAuth::Custom {
            headers: HashMap::from([(name, value)]),
        },
    }
}

/// An HTTP sink that sends records to an HTTP endpoint.
///
/// Built on the HTTP family driver (RFC 0014): `Endpoint` authenticates a
/// page and sends one body; [`HttpSinkDriver`] drives the batch mode, the
/// in-flight limit and which rows a failed request leaves undelivered.
pub struct HttpSink {
    inner: DriverSink<HttpSinkDriver<Endpoint>>,
}

/// The HTTP I/O primitives the HTTP family driver runs on.
pub(crate) struct Endpoint {
    config: HttpSinkConfig,
    client: Client,
    /// Optional shared auth provider. When set, it takes precedence over inline
    /// auth. Set via [`HttpSink::with_auth_provider`].
    auth_provider: Option<SharedAuthProvider>,
}

/// One page's credentials: the auth every request applies, and the shared
/// provider's credential it came from (so a rejected request can tell the
/// provider which one went stale).
pub(crate) struct Session {
    auth: HttpSinkAuth,
    sent: Option<Credential>,
}

/// Base delay for a retried request; the cap and jitter come from the core
/// retry runner, so this sink cannot drift from the rest of the repo's backoff
/// behaviour.
const RETRY_BASE: std::time::Duration = std::time::Duration::from_millis(250);

/// The retry policy for `max_retries`: a `RateLimited` error waits the
/// server's own `Retry-After`; everything else gets capped, jittered
/// exponential backoff. Retrying with **no** delay (the original behaviour)
/// turned a brief upstream 503 into an amplifying burst of requests within
/// microseconds — the thundering herd core's backoff exists to prevent.
///
/// A non-idempotent method is not retried after a 5xx or a timeout: the
/// endpoint may already have accepted the body, and a resend would deliver it
/// twice. The call context is marked
/// [`non_idempotent`](faucet_core::CallContext::non_idempotent) for it, so only
/// a decline the endpoint answered without acting on (429, 503 with
/// `Retry-After`) or a failure to connect is retried (#1168 R252).
fn retry_policy(max_retries: usize, idempotent: bool) -> faucet_core::RetryPolicy {
    use faucet_core::RetryClass;
    let retry_on = if idempotent {
        faucet_core::RetryClassSet::default()
    } else {
        [RetryClass::RateLimited, RetryClass::Connection]
            .into_iter()
            .collect()
    };
    faucet_core::RetryPolicy {
        max_attempts: u32::try_from(max_retries)
            .unwrap_or(u32::MAX)
            .saturating_add(1),
        backoff: faucet_core::BackoffKind::Exponential,
        base: RETRY_BASE,
        max: std::time::Duration::from_secs(60),
        jitter: true,
        retry_on,
    }
}

/// Added to the configured request timeout for the attempt bound, so reqwest's
/// own timeout fires first and the context bound is only a backstop.
const ATTEMPT_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// True for the methods RFC 9110 defines as idempotent.
fn is_idempotent(method: &reqwest::Method) -> bool {
    use reqwest::Method;
    [
        Method::GET,
        Method::HEAD,
        Method::PUT,
        Method::DELETE,
        Method::OPTIONS,
        Method::TRACE,
    ]
    .contains(method)
}

/// For a non-idempotent method, a transport error raised after the request
/// may have reached the endpoint (a reset mid-response) is reported without
/// a retry class; a failure to connect stays retriable.
fn classify_send_error(err: FaucetError, idempotent: bool) -> FaucetError {
    match err {
        FaucetError::Http(e)
            if !idempotent && !e.is_connect() && !e.is_timeout() && e.status().is_none() =>
        {
            FaucetError::Sink(format!(
                "http send failed after the request may have been delivered, not retried: {e}"
            ))
        }
        other => other,
    }
}

impl HttpSink {
    /// Create a new HTTP sink from the given configuration.
    pub fn new(config: HttpSinkConfig) -> Self {
        // A write must not be carried through a redirect that drops its body
        // (a 302 turning the POST into a GET answers 200 without the rows).
        let mut builder = Client::builder().refuse_method_changing_redirects(true);
        if let Some(t) = config.timeout {
            builder = builder.timeout(t);
        }
        if let Some(t) = config.connect_timeout {
            builder = builder.connect_timeout(t);
        }
        if let HttpSinkAuth::Custom { headers } = match &config.auth {
            AuthSpec::Inline(a) => a,
            AuthSpec::Reference(_) => &HttpSinkAuth::None,
        } {
            for name in headers.keys() {
                if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_ok() {
                    builder = builder.sensitive_header(name);
                }
            }
        }
        let endpoint = Endpoint {
            client: builder
                .build()
                .expect("an HTTP client with only timeouts set always builds"),
            config,
            auth_provider: None,
        };
        Self {
            inner: DriverSink::new(HttpSinkDriver::new(endpoint)),
        }
    }

    /// Attach a shared [`AuthProvider`](faucet_core::AuthProvider). When set,
    /// the provider supplies the credential for every request (taking
    /// precedence over inline auth), so several sinks can share one token with
    /// single-flight refresh. Used by the CLI to resolve `auth: { ref }`, and
    /// by library callers who construct one provider and inject it into many
    /// sinks.
    pub fn with_auth_provider(mut self, provider: SharedAuthProvider) -> Self {
        self.inner.driver_mut().driver_mut().auth_provider = Some(provider);
        self
    }

    #[cfg(test)]
    fn build_request_with_auth(
        &self,
        body: &Value,
        auth: &HttpSinkAuth,
    ) -> Result<reqwest::RequestBuilder, FaucetError> {
        self.inner
            .driver()
            .driver()
            .build_request_with_auth(body, auth)
    }
}

#[async_trait]
impl faucet_core::Sink for HttpSink {
    faucet_core::forward_sink!(inner);
}

impl Endpoint {
    /// True when a resent body is safe: an idempotent method, or an endpoint
    /// declared to de-duplicate (`idempotent_endpoint`).
    fn treats_as_idempotent(&self) -> bool {
        self.config.idempotent_endpoint || is_idempotent(&self.config.method)
    }

    /// Run a shared auth provider's future as one `auth` call: only the run's
    /// deadline and cancel token bound it. A provider (`faucet-auth`) bounds
    /// itself, and for a rotating refresh-token grant a request dropped by a
    /// shorter sink-side timer can lose a token the IdP already issued, so no
    /// attempt timeout is applied here (#1168 R253). A library-supplied
    /// provider must bound itself.
    async fn provider_call<T, Fut>(&self, calls: &CallSlot, fut: Fut) -> Result<T, FaucetError>
    where
        Fut: std::future::Future<Output = Result<T, FaucetError>>,
    {
        calls
            .get()
            .with_roundtrip_metering(false)
            .without_timeout()
            .call_once("auth", fut)
            .await
    }

    /// Resolve the effective auth for the current batch (the provider, if
    /// any, takes precedence over inline auth; a bare `AuthSpec::Reference`
    /// with no provider is an error), plus the shared provider's credential it
    /// came from, so a rejected request can tell the provider which one went
    /// stale.
    async fn resolve_auth_and_credential(
        &self,
        calls: &CallSlot,
    ) -> Result<(HttpSinkAuth, Option<Credential>), FaucetError> {
        if let Some(provider) = &self.auth_provider {
            let cred = self
                .provider_call(calls, async { provider.credential().await })
                .await?;
            Ok((credential_to_auth(cred.clone()), Some(cred)))
        } else {
            Ok((self.inline_auth()?, None))
        }
    }

    fn inline_auth(&self) -> Result<HttpSinkAuth, FaucetError> {
        match &self.config.auth {
            AuthSpec::Inline(a) => Ok(a.clone()),
            AuthSpec::Reference(r) => Err(FaucetError::Auth(format!(
                "auth references provider '{}' but no provider was supplied; \
                 set one via the CLI `auth:` catalog or `with_auth_provider`",
                r.name
            ))),
        }
    }

    /// Build an HTTP request with auth and headers applied.
    fn apply_auth(
        &self,
        mut req: reqwest::RequestBuilder,
        auth: &HttpSinkAuth,
    ) -> Result<reqwest::RequestBuilder, FaucetError> {
        match auth {
            HttpSinkAuth::None => {}
            HttpSinkAuth::Bearer { token } => {
                req = req.bearer_auth(token);
            }
            HttpSinkAuth::Basic { username, password } => {
                req = req.basic_auth(username, Some(password));
            }
            HttpSinkAuth::Custom { headers } => {
                let mut hm = reqwest::header::HeaderMap::new();
                for (name, value) in headers {
                    let n =
                        reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                            FaucetError::Auth(format!("invalid custom header name {name:?}: {e}"))
                        })?;
                    let mut v = reqwest::header::HeaderValue::from_str(value).map_err(|e| {
                        FaucetError::Auth(format!("invalid custom header value for {name:?}: {e}"))
                    })?;
                    v.set_sensitive(true);
                    hm.insert(n, v);
                }
                req = req.headers(hm);
            }
        }
        Ok(req)
    }

    /// Build an HTTP request with the given pre-resolved auth and body.
    #[cfg(test)]
    fn build_request_with_auth(
        &self,
        body: &Value,
        auth: &HttpSinkAuth,
    ) -> Result<reqwest::RequestBuilder, FaucetError> {
        self.request_with_body(json_body(body)?, auth)
    }

    /// The request for an already serialized JSON body: as `.json(..)` builds
    /// it (`Content-Type: application/json` unless the configured headers set
    /// one), without serializing again for every attempt.
    fn request_with_body(
        &self,
        body: bytes::Bytes,
        auth: &HttpSinkAuth,
    ) -> Result<reqwest::RequestBuilder, FaucetError> {
        let mut req = self
            .client
            .request(self.config.method.clone(), &self.config.url)
            .headers(self.config.headers.clone());
        if !self
            .config
            .headers
            .contains_key(reqwest::header::CONTENT_TYPE)
        {
            req = req.header(reqwest::header::CONTENT_TYPE, "application/json");
        }
        self.apply_auth(req.body(body), auth)
    }

    /// Send a single request with retry logic, using the pre-resolved `auth`.
    /// A transport error and a retriable status take the same retry path.
    async fn send_with_retry(
        &self,
        calls: &CallSlot,
        body: &bytes::Bytes,
        auth: &HttpSinkAuth,
    ) -> Result<(), FaucetError> {
        calls
            .call("send", || async {
                let req = self.request_with_body(body.clone(), auth)?;
                let resp = self
                    .client
                    .send(req)
                    .await
                    .map_err(|e| classify_send_error(e, self.treats_as_idempotent()))?;
                match check_http_response_rate_limited(resp, DEFAULT_ERROR_BODY_MAX_LEN).await {
                    Ok(_) => Ok(()),
                    Err(FaucetError::Source(message)) => Err(FaucetError::Sink(message)),
                    Err(e) => Err(e),
                }
            })
            .await
    }
}

#[async_trait]
impl HttpDriver for Endpoint {
    type Session = Session;

    fn connector_name(&self) -> &'static str {
        "http"
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(HttpSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        faucet_core::redact_uri_credentials(&self.config.url)
    }

    /// `max_retries` over the run's recorder and deadline; each `send` round
    /// trip is metered. The attempt bound follows `timeout` (#1168 R254): `null`
    /// lifts it, a value `t` bounds an attempt at `t` plus a grace period so
    /// the HTTP client's own timeout fires first and reports its typed error.
    /// A `POST` / `PATCH` on an endpoint not declared idempotent is marked
    /// non-idempotent: only failures that provably did not take effect are
    /// retried (#1168 R252).
    fn call_context(&self) -> CallContext {
        let idempotent = self.treats_as_idempotent();
        let ctx = CallContext::new().with_retry(retry_policy(self.config.max_retries, idempotent));
        let ctx = match self.config.timeout {
            Some(t) => ctx.with_timeout(t + ATTEMPT_GRACE),
            None => ctx.without_timeout(),
        };
        if idempotent {
            ctx
        } else {
            ctx.non_idempotent()
        }
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn batching(&self) -> HttpBatching {
        match &self.config.batch_mode {
            HttpBatchMode::Individual => HttpBatching::PerRecord {
                concurrency: self.config.concurrency,
            },
            HttpBatchMode::Array => HttpBatching::Array {
                batch_size: self.config.batch_size,
            },
        }
    }

    /// Resolve auth once per batch (provider-first, then inline).
    async fn session(&self, calls: &CallSlot) -> Result<Session, FaucetError> {
        let (auth, sent) = self.resolve_auth_and_credential(calls).await?;
        Ok(Session { auth, sent })
    }

    async fn send(
        &self,
        calls: &CallSlot,
        session: &Session,
        body: &Value,
    ) -> Result<(), FaucetError> {
        self.send_body(calls, session, json_body(body)?).await
    }

    /// The page chunk as one JSON array, serialized from the slice (no copy
    /// of the records).
    async fn send_rows(
        &self,
        calls: &CallSlot,
        session: &Session,
        rows: &[Value],
    ) -> Result<(), FaucetError> {
        self.send_body(calls, session, json_body(rows)?).await
    }

    /// Non-mutating preflight probe (probe name `"network"`).
    ///
    /// Issues a lightweight `HEAD` request to the configured endpoint over the
    /// existing reqwest client. We only care that the host is reachable — that
    /// DNS, TCP, TLS and the server all work — so **any** HTTP response (2xx,
    /// 4xx including `405 Method Not Allowed`, or 5xx) counts as a pass. Only a
    /// transport/connection error (no response at all) is a failure.
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        // Resolve auth so authenticated endpoints don't reject the connection
        // before we learn the host is reachable. An unresolvable auth ref is a
        // configuration failure surfaced on this probe. A provider that never
        // answers is bounded by the probe timeout like the request itself.
        let resolved = tokio::time::timeout(ctx.timeout, self.resolve_auth_and_credential(calls))
            .await
            .unwrap_or_else(|_| {
                Err(FaucetError::Timeout {
                    operation: "http auth".into(),
                    after: ctx.timeout,
                })
            });
        let auth = match resolved {
            Ok((a, _)) => a,
            Err(e) => {
                return Ok(CheckReport::single(Probe::fail_hint(
                    "network",
                    std::time::Duration::ZERO,
                    e.to_string(),
                    "check the configured auth / that a shared auth provider is wired up",
                )));
            }
        };
        let started = std::time::Instant::now();
        let hint = "check the url / DNS / TLS / that the host is reachable";
        let req = self
            .client
            .head(&self.config.url)
            .headers(self.config.headers.clone());
        let req = match self.apply_auth(req, &auth) {
            Ok(r) => r,
            Err(e) => {
                return Ok(CheckReport::single(Probe::fail_hint(
                    "network",
                    started.elapsed(),
                    e.to_string(),
                    hint,
                )));
            }
        };
        let probe = match tokio::time::timeout(ctx.timeout, self.client.send(req)).await {
            // Any HTTP response means DNS + TCP + TLS + the host all work.
            Ok(Ok(_)) => Probe::pass("network", started.elapsed()),
            // Transport/connection error: no response received.
            Ok(Err(e)) => Probe::fail_hint("network", started.elapsed(), e.to_string(), hint),
            Err(_) => Probe::fail_hint("network", started.elapsed(), "timed out", hint),
        };
        Ok(CheckReport::single(probe))
    }
}

impl Endpoint {
    /// [`send_with_retry`](Self::send_with_retry), re-authenticating once when
    /// the server rejects the shared provider's credential (#789 API-06). The
    /// provider refreshes once even when concurrent requests all hit the same
    /// rejection.
    async fn send_body(
        &self,
        calls: &CallSlot,
        session: &Session,
        body: bytes::Bytes,
    ) -> Result<(), FaucetError> {
        match self.send_with_retry(calls, &body, &session.auth).await {
            Err(e) => match (&self.auth_provider, session.sent.as_ref()) {
                (Some(provider), Some(sent))
                    if faucet_core::rejects_credential(&e, provider.as_ref()) =>
                {
                    let name = provider.provider_name();
                    tracing::warn!(
                        provider = name,
                        "the server rejected the shared credential; re-authenticating and \
                         retrying once"
                    );
                    let fresh = credential_to_auth(
                        self.provider_call(calls, async { provider.invalidate(sent).await })
                            .await?,
                    );
                    self.send_with_retry(calls, &body, &fresh).await
                }
                _ => Err(e),
            },
            ok => ok,
        }
    }
}

/// `body` as JSON bytes, exactly what `RequestBuilder::json` would send.
fn json_body<T: serde::Serialize + ?Sized>(body: &T) -> Result<bytes::Bytes, FaucetError> {
    serde_json::to_vec(body)
        .map(bytes::Bytes::from)
        .map_err(FaucetError::Json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HttpSinkConfig;
    use faucet_core::Sink as _;

    fn context_of(config: HttpSinkConfig) -> CallContext {
        let sink = HttpSink::new(config);
        sink.inner.driver().driver().call_context()
    }

    /// #1168 R254: the attempt bound follows `timeout` instead of the engine's
    /// 300 s default, in both directions.
    #[test]
    fn call_context_follows_the_configured_timeout() {
        use std::time::Duration;
        let url = "https://api.example.com/ingest";
        assert_eq!(
            context_of(HttpSinkConfig::new(url).timeout(None)).timeout(),
            None,
            "null lifts the bound"
        );
        assert_eq!(
            context_of(HttpSinkConfig::new(url).timeout(Some(Duration::from_secs(30)))).timeout(),
            Some(Duration::from_secs(35))
        );
        // Above the 300 s default it is not cut back to it.
        assert_eq!(
            context_of(HttpSinkConfig::new(url).timeout(Some(Duration::from_secs(600)))).timeout(),
            Some(Duration::from_secs(605))
        );
    }

    /// #1168 R252: only a non-idempotent method on an endpoint that is not
    /// declared idempotent is marked non-idempotent.
    #[test]
    fn only_an_undeclared_post_or_patch_is_non_idempotent() {
        let url = "https://api.example.com/ingest";
        assert!(context_of(HttpSinkConfig::new(url)).is_non_idempotent());
        assert!(
            context_of(HttpSinkConfig::new(url).method(reqwest::Method::PATCH)).is_non_idempotent()
        );
        assert!(
            !context_of(HttpSinkConfig::new(url).idempotent_endpoint(true)).is_non_idempotent()
        );
        assert!(
            !context_of(HttpSinkConfig::new(url).method(reqwest::Method::PUT)).is_non_idempotent()
        );
        assert!(
            !context_of(HttpSinkConfig::new(url).method(reqwest::Method::DELETE))
                .is_non_idempotent()
        );
    }

    #[test]
    fn a_non_idempotent_policy_never_lists_the_5xx_class() {
        use faucet_core::RetryClass;
        let policy = retry_policy(3, false);
        assert!(!policy.retry_on.contains(RetryClass::Http5xx));
        assert!(!policy.retry_on.contains(RetryClass::Timeout));
        assert!(policy.retry_on.contains(RetryClass::RateLimited));
        assert!(policy.retry_on.contains(RetryClass::Connection));
        assert!(retry_policy(3, true).retry_on.contains(RetryClass::Http5xx));
    }

    #[test]
    fn dataset_uri_redacts_credentials() {
        let config = HttpSinkConfig::new("https://user:secret@api.example.com/ingest");
        let sink = HttpSink::new(config);
        assert_eq!(sink.dataset_uri(), "https://api.example.com/ingest");
    }

    #[test]
    fn a_row_slice_and_a_json_body_serialize_to_what_the_json_builder_sent() {
        let rows = vec![
            serde_json::json!({"id": 1, "s": "a\"b", "n": [1.5, null]}),
            serde_json::json!("plain"),
        ];
        let array = Value::Array(rows.clone());
        assert_eq!(
            json_body(rows.as_slice()).unwrap(),
            json_body(&array).unwrap()
        );

        let sink = HttpSink::new(HttpSinkConfig::new("https://api.example.com/ingest"));
        let endpoint = sink.inner.driver().driver();
        let ours = endpoint
            .request_with_body(json_body(rows.as_slice()).unwrap(), &HttpSinkAuth::None)
            .unwrap()
            .build()
            .unwrap();
        let theirs = endpoint
            .client
            .request(endpoint.config.method.clone(), &endpoint.config.url)
            .headers(endpoint.config.headers.clone())
            .json(&array)
            .build()
            .unwrap();
        assert_eq!(
            ours.body().unwrap().as_bytes(),
            theirs.body().unwrap().as_bytes()
        );
        assert_eq!(ours.headers(), theirs.headers());
        assert_eq!(ours.method(), theirs.method());
        assert_eq!(ours.url(), theirs.url());

        let mut config = HttpSinkConfig::new("https://api.example.com/ingest");
        config.headers.insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/vnd.rows+json"),
        );
        let sink = HttpSink::new(config);
        let endpoint = sink.inner.driver().driver();
        let ours = endpoint
            .request_with_body(json_body(&array).unwrap(), &HttpSinkAuth::None)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            ours.headers()
                .get_all(reqwest::header::CONTENT_TYPE)
                .iter()
                .collect::<Vec<_>>(),
            vec!["application/vnd.rows+json"]
        );
    }

    #[test]
    fn creates_sink() {
        let config = HttpSinkConfig::new("https://api.example.com/ingest");
        let _sink = HttpSink::new(config);
    }

    #[test]
    fn http_sink_is_not_idempotent() {
        // F32: in Array mode `write_batch` POSTs chunk-by-chunk (non-atomic
        // forward progress). The HTTP sink must report it does NOT support
        // idempotent writes, so the pipeline's retry gate (F29) never replays a
        // partially-delivered page — which would re-POST already-delivered
        // chunks and silently duplicate rows against the live endpoint.
        let array = HttpSink::new(
            HttpSinkConfig::new("https://api.example.com/ingest")
                .batch_mode(crate::config::HttpBatchMode::Array),
        );
        assert!(!array.supports_idempotent_writes());
        let individual = HttpSink::new(HttpSinkConfig::new("https://api.example.com/ingest"));
        assert!(!individual.supports_idempotent_writes());
    }

    #[test]
    fn build_request_applies_bearer_auth() {
        let auth = HttpSinkAuth::Bearer {
            token: "my-token".into(),
        };
        let config = HttpSinkConfig::new("https://api.example.com/ingest").auth(auth.clone());
        let sink = HttpSink::new(config);

        let req = sink
            .build_request_with_auth(&serde_json::json!({"test": true}), &auth)
            .unwrap()
            .build()
            .unwrap();

        let auth_header = req
            .headers()
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(auth_header.starts_with("Bearer "));
        assert!(auth_header.contains("my-token"));
    }

    #[test]
    fn build_request_applies_basic_auth() {
        let auth = HttpSinkAuth::Basic {
            username: "user".into(),
            password: "pass".into(),
        };
        let config = HttpSinkConfig::new("https://api.example.com/ingest").auth(auth.clone());
        let sink = HttpSink::new(config);

        let req = sink
            .build_request_with_auth(&serde_json::json!({"test": true}), &auth)
            .unwrap()
            .build()
            .unwrap();

        let auth_header = req
            .headers()
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(auth_header.starts_with("Basic "));
    }

    #[test]
    fn build_request_uses_configured_method() {
        let config =
            HttpSinkConfig::new("https://api.example.com/ingest").method(reqwest::Method::PUT);
        let sink = HttpSink::new(config);

        let req = sink
            .build_request_with_auth(&serde_json::json!({"test": true}), &HttpSinkAuth::None)
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(req.method(), reqwest::Method::PUT);
    }

    #[test]
    fn retry_policy_backs_off_with_jitter_from_the_base() {
        use super::{RETRY_BASE, retry_policy};

        // `max_retries` counts retries after the first attempt; the backoff is
        // core's capped, jittered exponential from a non-zero base (a zero
        // delay turned a brief 503 into an amplifying burst). A `RateLimited`
        // error waits its own `Retry-After` in the core runner.
        let p = retry_policy(3, true);
        assert_eq!(p.max_attempts, 4);
        assert_eq!(p.base, RETRY_BASE);
        assert!(p.jitter);
        assert_eq!(p.backoff, faucet_core::BackoffKind::Exponential);
        assert_eq!(retry_policy(0, true).max_attempts, 1);
        assert_eq!(retry_policy(usize::MAX, true).max_attempts, u32::MAX);
    }

    #[test]
    fn non_idempotent_methods_do_not_retry_timeouts() {
        use super::{is_idempotent, retry_policy};
        use faucet_core::RetryClass;
        assert!(!is_idempotent(&reqwest::Method::POST));
        assert!(!is_idempotent(&reqwest::Method::PATCH));
        assert!(is_idempotent(&reqwest::Method::PUT));
        assert!(is_idempotent(&reqwest::Method::DELETE));
        let post = retry_policy(3, false).retry_on;
        assert!(!post.contains(RetryClass::Timeout));
        assert!(post.contains(RetryClass::Connection));
        // #1168 R252: a 5xx may follow an accepted body, so it is not resent either.
        assert!(!post.contains(RetryClass::Http5xx));
        assert!(post.contains(RetryClass::RateLimited));
        assert!(retry_policy(3, true).retry_on.contains(RetryClass::Timeout));
    }

    #[test]
    fn non_http_errors_pass_through_unchanged() {
        let err = super::classify_send_error(FaucetError::Sink("x".into()), false);
        assert!(matches!(err, FaucetError::Sink(m) if m == "x"));
    }
}
