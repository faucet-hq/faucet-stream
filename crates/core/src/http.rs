//! The HTTP client every HTTP connector uses (RFC 0013, #880).
//!
//! [`Client`] wraps a `reqwest::Client` and adds what each HTTP connector
//! used to write for itself, sometimes wrongly:
//!
//! - **Redirects that keep only standard headers.** Redirects are followed
//!   here, not by reqwest, so a hop to another origin (scheme, host or port)
//!   drops the `Authorization`, `Cookie` and `Proxy-Authorization` headers,
//!   every header marked sensitive, and every header named with
//!   [`ClientBuilder::sensitive_header`] (an API-key header), and then keeps
//!   only the headers in [`CROSS_ORIGIN_SAFE_HEADERS`]. Any other header may
//!   carry a credential under a name nobody registered, so it stays with the
//!   origin it was set for. A hop to a host declared with
//!   [`ClientBuilder::credential_hosts`] over the same scheme keeps every
//!   header. A body is never replayed to another origin.
//! - **Redirect targets are checked.** A redirect into a link-local or cloud
//!   instance-metadata address is always refused. A host *name* is judged by
//!   the addresses it resolves to, at connection time: the client's resolver
//!   drops link-local / metadata addresses ([`crate::resolve::screen_resolved`])
//!   unless the reference policy in effect names that host exactly, so a name
//!   pointing at the metadata service is never connected to, and the address
//!   checked is the address dialled. Through a proxy the proxy resolves the
//!   target, so under a reference policy the client resolves the name itself
//!   first and refuses it when any address is link-local / metadata (unless
//!   [`ClientBuilder::no_proxy`] makes every connection direct). Under a reference policy
//!   ([`ClientBuilder::reference_policy`], or one scoped over a run with
//!   [`with_reference_policy`]) the first request and every redirect hop must
//!   pass [`ReferencePolicy::check_url`](crate::resolve::ReferencePolicy::check_url).
//! - **Bounded response reads.** [`Client::bytes`] / [`text`](Client::text) /
//!   [`json`](Client::json) refuse a body above
//!   [`max_response_bytes`](ClientBuilder::max_response_bytes) instead of
//!   buffering it whole.
//! - **One error shape.** A non-2xx response becomes
//!   [`FaucetError::HttpStatus`] (body truncated, URL without credentials), a
//!   `429` / `503` with `Retry-After` becomes [`FaucetError::RateLimited`], and
//!   a transport error keeps reqwest's timeout / connect classification with
//!   the credentials removed from its URL.
//! - **Retries through [`CallContext`].** [`Client::execute`] runs a request
//!   under a context's timeout, deadline, retry policy, cancellation and
//!   metering.
//!
//! ```no_run
//! # async fn ex() -> Result<(), faucet_core::FaucetError> {
//! use faucet_core::http::Client;
//! use faucet_core::io::CallContext;
//! use std::time::Duration;
//!
//! let client = Client::builder()
//!     .timeout(Duration::from_secs(30))
//!     .sensitive_header("x-api-key")
//!     .build()?;
//! let ctx = CallContext::new().with_retry(faucet_core::RetryPolicy::default());
//! let resp = client
//!     .execute(&ctx, "page", || client.get("https://api.example.com/items"))
//!     .await?;
//! let body: serde_json::Value = client.json(resp).await?;
//! # Ok(())
//! # }
//! ```
//!
//! reqwest options this builder does not name (compression, mutual TLS, root
//! certificates) are set through [`ClientBuilder::configure`].

use crate::error::FaucetError;
use crate::io::CallContext;
use crate::resolve::ReferencePolicy;
use reqwest::header::{self, HeaderMap, HeaderName};
use reqwest::{Method, Request, RequestBuilder, Response, StatusCode, Url};
use serde::de::DeserializeOwned;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// The largest body [`Client::bytes`] buffers by default: 1 GiB.
pub const DEFAULT_MAX_RESPONSE_BYTES: u64 = 1 << 30;

/// The most redirects one request follows by default.
pub const DEFAULT_MAX_REDIRECTS: usize = 10;

/// The request headers a redirect to another origin keeps (lower-case names).
/// Every other header is dropped on such a hop, unless the target is a
/// [credential host](ClientBuilder::credential_hosts).
pub const CROSS_ORIGIN_SAFE_HEADERS: &[&str] = &[
    "accept",
    "accept-charset",
    "accept-encoding",
    "accept-language",
    "cache-control",
    "content-type",
    "user-agent",
    "range",
    "if-range",
    "if-match",
    "if-none-match",
    "if-modified-since",
    "if-unmodified-since",
    "prefer",
    "odata-version",
    "odata-maxversion",
    "traceparent",
    "tracestate",
];

/// Drop every header not in [`CROSS_ORIGIN_SAFE_HEADERS`].
pub fn retain_cross_origin_safe(headers: &mut HeaderMap) {
    let dropped: Vec<HeaderName> = headers
        .keys()
        .filter(|k| !CROSS_ORIGIN_SAFE_HEADERS.contains(&k.as_str()))
        .cloned()
        .collect();
    for name in dropped {
        headers.remove(&name);
    }
}

/// One [`ClientBuilder::credential_hosts`] entry: a host a request may carry
/// its credentials to.
///
/// A bare host (`files.example.net`) matches that host on any port; a host and
/// port (`files.example.net:443`) only that port, even when it is the scheme's
/// default; `*.suffix` any subdomain on any port. Any of them may be written
/// behind `scheme://`, which then has to match too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialHost {
    scheme: Option<String>,
    host: HostPattern,
    port: Option<u16>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HostPattern {
    Exact(String),
    Suffix(String),
}

impl CredentialHost {
    /// Parse `host`, `host:port`, `*.suffix`, or any of them behind
    /// `scheme://`; `None` for anything else.
    pub fn parse(entry: &str) -> Option<Self> {
        Self::check(entry).ok()
    }

    /// [`parse`](Self::parse) that says why an entry is refused.
    pub fn check(entry: &str) -> Result<Self, String> {
        let entry = entry.trim().to_ascii_lowercase();
        let (scheme, rest) = match entry.split_once("://") {
            Some((scheme, rest)) => (Some(scheme.to_string()), rest),
            None => (None, entry.as_str()),
        };
        if scheme.as_deref().is_some_and(str::is_empty) {
            return Err("the scheme before `://` is empty".into());
        }
        let rest = rest.strip_suffix('/').unwrap_or(rest);
        if rest.is_empty() {
            return Err("it names no host".into());
        }
        if rest.contains(['/', '?', '#', '@']) {
            return Err("it contains a path, query or `@`".into());
        }
        if let Some(suffix) = rest.strip_prefix("*.") {
            if suffix.is_empty() {
                return Err("the wildcard has no suffix".into());
            }
            if suffix.contains([':', '*']) {
                return Err("a wildcard takes no port and only one `*`".into());
            }
            return Ok(Self {
                scheme,
                host: HostPattern::Suffix(suffix.to_string()),
                port: None,
            });
        }
        let (host, port) =
            split_authority(rest).ok_or_else(|| "it is not `host` or `host:port`".to_string())?;
        let url = Url::parse(&format!(
            "{}://{host}",
            scheme.as_deref().unwrap_or("https")
        ))
        .map_err(|_| "it is not a valid host".to_string())?;
        Ok(Self {
            host: HostPattern::Exact(
                url.host_str()
                    .ok_or_else(|| "it names no host".to_string())?
                    .to_string(),
            ),
            port,
            scheme,
        })
    }

    /// Whether `to` is this host.
    pub fn matches(&self, to: &Url) -> bool {
        let Some(host) = to.host_str() else {
            return false;
        };
        if self.scheme.as_deref().is_some_and(|s| s != to.scheme()) {
            return false;
        }
        match &self.host {
            HostPattern::Suffix(suffix) => host
                .strip_suffix(suffix.as_str())
                .and_then(|label| label.strip_suffix('.'))
                .is_some_and(|label| !label.is_empty()),
            HostPattern::Exact(exact) => {
                host == exact
                    && self
                        .port
                        .is_none_or(|port| to.port_or_known_default() == Some(port))
            }
        }
    }
}

/// Split `host[:port]` (an IPv6 host in brackets), keeping a written port even
/// when it is the scheme's default. `None` for an empty or malformed port.
fn split_authority(authority: &str) -> Option<(&str, Option<u16>)> {
    let (host, port) = if authority.starts_with('[') {
        let end = authority.find(']')?;
        let (host, tail) = authority.split_at(end + 1);
        match tail {
            "" => (host, None),
            _ => (host, Some(tail.strip_prefix(':')?)),
        }
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    if host.is_empty() {
        return None;
    }
    let port = match port {
        Some(p) if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) => return None,
        Some(p) => Some(p.parse().ok()?),
        None => None,
    };
    Some((host, port))
}

/// Whether a request that started at `from` may carry its credentials to
/// `to`: the same origin, or one of `hosts` reached over the same scheme. The
/// rule a [`Client`] applies to a redirect, for callers that follow a
/// server-given link themselves.
pub fn keeps_credentials(hosts: &[CredentialHost], from: &Url, to: &Url) -> bool {
    !is_cross_origin(from, to) || keeps_headers(hosts, from, to)
}

/// A response body was larger than the client's
/// [`max_response_bytes`](ClientBuilder::max_response_bytes). Carried in
/// [`FaucetError::Custom`]; downcast to read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponseTooLarge {
    /// The response URL, without credentials.
    pub url: String,
    /// The limit that was exceeded, in bytes.
    pub limit: u64,
}

impl fmt::Display for ResponseTooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "response from {} is larger than the {}-byte limit",
            self.url, self.limit
        )
    }
}

impl std::error::Error for ResponseTooLarge {}

/// Builds a [`Client`].
#[must_use]
pub struct ClientBuilder {
    inner: reqwest::ClientBuilder,
    max_response_bytes: Option<u64>,
    max_redirects: usize,
    refuse_method_changing_redirects: bool,
    sensitive: Vec<HeaderName>,
    defaults: HeaderMap,
    credential_hosts: Vec<CredentialHost>,
    policy: Option<Arc<ReferencePolicy>>,
    lookup: Lookup,
    direct_only: bool,
    /// A proxy was configured explicitly (`proxy`, `configure`, `try_configure`).
    proxy_configured: bool,
    error: Option<FaucetError>,
}

impl fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_redirects", &self.max_redirects)
            .field("sensitive", &self.sensitive)
            .field("credential_hosts", &self.credential_hosts)
            .finish_non_exhaustive()
    }
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientBuilder {
    /// A builder with the defaults: no client-level timeout, a
    /// [`DEFAULT_MAX_RESPONSE_BYTES`] read limit, [`DEFAULT_MAX_REDIRECTS`].
    #[allow(clippy::disallowed_methods)] // the one sanctioned reqwest client constructor
    pub fn new() -> Self {
        Self {
            inner: reqwest::Client::builder(),
            max_response_bytes: Some(DEFAULT_MAX_RESPONSE_BYTES),
            max_redirects: DEFAULT_MAX_REDIRECTS,
            refuse_method_changing_redirects: false,
            sensitive: Vec::new(),
            defaults: HeaderMap::new(),
            credential_hosts: Vec::new(),
            policy: None,
            lookup: system_lookup(),
            direct_only: false,
            proxy_configured: false,
            error: None,
        }
    }

    /// Bound a whole request, body included.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.inner = self.inner.timeout(timeout);
        self
    }

    /// Bound connection setup.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.inner = self.inner.connect_timeout(timeout);
        self
    }

    /// Bound each idle read, so a long streamed body is not cut while it keeps
    /// arriving.
    pub fn read_timeout(mut self, timeout: Duration) -> Self {
        self.inner = self.inner.read_timeout(timeout);
        self
    }

    /// Send `user_agent` on every request.
    pub fn user_agent(mut self, user_agent: &str) -> Self {
        self.inner = self.inner.user_agent(user_agent.to_string());
        self
    }

    /// Send `headers` on every request that does not set them itself. They are
    /// part of the request like any other header, so a redirect to another
    /// origin keeps only the [standard ones](CROSS_ORIGIN_SAFE_HEADERS). A
    /// later call replaces the values of the names it repeats.
    pub fn default_headers(mut self, headers: HeaderMap) -> Self {
        for name in headers.keys() {
            self.defaults.remove(name);
            for value in headers.get_all(name) {
                self.defaults.append(name.clone(), value.clone());
            }
        }
        self
    }

    /// Hosts a redirect may carry every request header to, credentials
    /// included, when the hop keeps its scheme. Each entry is a host
    /// (`files.example.net`, any port), a host and port
    /// (`files.example.net:8443`, only that port), a subdomain pattern
    /// (`*.blob.example.org`, any port), or any of these behind a scheme
    /// (`https://files.example.net`). An entry of any other shape matches
    /// nothing. A same-origin hop always keeps every header; a hop that
    /// changes the scheme, such as https to http, never keeps more than the
    /// standard ones.
    pub fn credential_hosts<I, S>(mut self, hosts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for h in hosts {
            match CredentialHost::check(h.as_ref()) {
                Ok(host) => self.credential_hosts.push(host),
                Err(reason) => tracing::warn!(
                    entry = %shown_credential_host(h.as_ref()),
                    reason,
                    "credential host ignored: it can never match"
                ),
            }
        }
        self
    }

    /// Route every request through the proxy at `url`. A malformed URL fails
    /// [`build`](Self::build). Undoes an earlier [`no_proxy`](Self::no_proxy)
    /// for the reference-policy screening: requests may go through a proxy.
    pub fn proxy(mut self, url: &str) -> Self {
        self.direct_only = false;
        self.proxy_configured = true;
        match reqwest::Proxy::all(url) {
            Ok(p) => self.inner = self.inner.proxy(p),
            Err(e) => {
                self.error = Some(FaucetError::Config(format!(
                    "invalid proxy URL {}: {e}",
                    crate::util::redact_uri_credentials(url)
                )))
            }
        }
        self
    }

    /// Ignore proxy environment variables.
    pub fn no_proxy(mut self) -> Self {
        self.inner = self.inner.no_proxy();
        self.direct_only = true;
        self.proxy_configured = false;
        self
    }

    /// Follow at most `n` redirects (`0` returns the redirect response).
    pub fn max_redirects(mut self, n: usize) -> Self {
        self.max_redirects = n;
        self
    }

    /// Make this client safe for **writes**: a request whose method is not
    /// `GET` or `HEAD` is never carried through a redirect that would drop or
    /// change it. A `301`, `302` or `303` answer to such a request (a login
    /// page or an ingress turning a `POST` into a `GET` looks like a success
    /// to a status check), and any redirect whose body cannot be replayed
    /// (`307` / `308` to another origin, an unreadable `Location`), comes back
    /// as a non-retriable [`FaucetError::HttpStatus`] naming the status and the
    /// target origin. A same-origin `307` / `308` still replays the method and
    /// body. Off by default, so readers are unchanged.
    pub fn refuse_method_changing_redirects(mut self, on: bool) -> Self {
        self.refuse_method_changing_redirects = on;
        self
    }

    /// Refuse a buffered body above `limit` bytes; `None` lifts the limit.
    pub fn max_response_bytes(mut self, limit: Option<u64>) -> Self {
        self.max_response_bytes = limit;
        self
    }

    /// Check the first request and every redirect hop [`send`](Client::send)
    /// follows against `policy`, instead of the one scoped over the task
    /// ([`with_reference_policy`]).
    pub fn reference_policy(mut self, policy: Arc<ReferencePolicy>) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Resolve names with `lookup` instead of the system resolver.
    #[cfg(test)]
    fn lookup(mut self, lookup: Lookup) -> Self {
        self.lookup = lookup;
        self
    }

    /// Drop the header `name` on a redirect to another origin, like
    /// `Authorization`. Name every header that carries a credential (an API
    /// key, a session id). An invalid name fails [`build`](Self::build).
    pub fn sensitive_header(mut self, name: &str) -> Self {
        match HeaderName::from_bytes(name.as_bytes()) {
            Ok(n) => self.sensitive.push(n),
            Err(_) => {
                self.error = Some(FaucetError::Config(format!(
                    "invalid sensitive header name {name:?}"
                )))
            }
        }
        self
    }

    /// Apply loaded TLS settings: a configured CA becomes the only trust
    /// anchor, a client certificate is presented for mutual TLS, and
    /// `insecure_skip_verify` turns verification off. A malformed certificate
    /// or key fails [`build`](Self::build) with [`FaucetError::Config`].
    pub fn tls(mut self, tls: &crate::tls::LoadedTls) -> Self {
        if self.error.is_some() {
            return self;
        }
        let mut inner = self.inner;
        if tls.insecure_skip_verify {
            inner = inner.tls_danger_accept_invalid_certs(true);
        } else if let Some(ca) = &tls.ca_pem {
            match reqwest::Certificate::from_pem_bundle(ca) {
                Ok(certs) if !certs.is_empty() => inner = inner.tls_certs_only(certs),
                Ok(_) => {
                    self.error = Some(FaucetError::Config(
                        "tls: the CA PEM holds no certificate".into(),
                    ))
                }
                Err(e) => {
                    self.error = Some(FaucetError::Config(format!("tls: invalid CA PEM: {e}")))
                }
            }
        }
        if let Some(client) = &tls.client {
            let mut pem = client.cert.clone();
            pem.push(b'\n');
            pem.extend_from_slice(&client.key);
            match reqwest::Identity::from_pem(&pem) {
                Ok(id) => inner = inner.identity(id),
                Err(e) => {
                    self.error.get_or_insert(FaucetError::Config(format!(
                        "tls: invalid client certificate or key: {e}"
                    )));
                }
            }
        }
        self.inner = inner;
        self
    }

    /// Set any other reqwest option: `|b| b.gzip(true)`, an identity, root
    /// certificates. Don't set a redirect policy here — redirects are followed
    /// by [`Client::send`], which keeps only standard headers on a cross-origin
    /// hop. Don't set default headers here either: reqwest adds those to every
    /// request it sends, redirect hops included; use
    /// [`default_headers`](Self::default_headers).
    pub fn configure(
        mut self,
        f: impl FnOnce(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
    ) -> Self {
        // The step may add a proxy; screen as if one could apply.
        self.direct_only = false;
        self.proxy_configured = true;
        self.inner = f(self.inner);
        self
    }

    /// Like [`configure`](Self::configure) for a step that can fail.
    pub fn try_configure(
        mut self,
        f: impl FnOnce(reqwest::ClientBuilder) -> Result<reqwest::ClientBuilder, FaucetError>,
    ) -> Result<Self, FaucetError> {
        self.direct_only = false;
        self.proxy_configured = true;
        self.inner = f(self.inner)?;
        Ok(self)
    }

    /// Build a plain `reqwest::Client` with these settings, for a connector
    /// whose public API already hands out a reqwest client. It follows
    /// same-origin redirects only; prefer [`build`](Self::build), which also
    /// follows cross-origin hops safely and bounds reads.
    pub fn build_reqwest(mut self) -> Result<reqwest::Client, FaucetError> {
        let defaults = std::mem::take(&mut self.defaults);
        self.inner = self.inner.default_headers(defaults);
        Ok(self.build()?.inner)
    }

    /// Build the client.
    pub fn build(self) -> Result<Client, FaucetError> {
        crate::tls::ensure_crypto_provider();
        if let Some(e) = self.error {
            return Err(e);
        }
        // The resolver runs inside the connector, which may continue a
        // connection on a task of its own (off the run's task-locals); a
        // client built under a scoped policy therefore carries it with the
        // resolver (#1190).
        let resolver = GuardedResolver {
            policy: self.policy.clone(),
            captured: current_reference_policy(),
            lookup: self.lookup.clone(),
        };
        Ok(Client {
            inner: self
                .inner
                .dns_resolver(resolver)
                .redirect(same_origin_redirects(self.max_redirects))
                .build()?,
            max_response_bytes: self.max_response_bytes,
            max_redirects: self.max_redirects,
            refuse_method_changing_redirects: self.refuse_method_changing_redirects,
            sensitive: self.sensitive.into(),
            defaults: self.defaults,
            credential_hosts: self.credential_hosts.into(),
            policy: self.policy,
            lookup: self.lookup,
            screens_proxy: !self.direct_only && proxy_possible(self.proxy_configured, env_var),
            precheck: Arc::new(PrecheckCache::default()),
        })
    }
}

type LookupFuture = std::pin::Pin<
    Box<dyn std::future::Future<Output = std::io::Result<Vec<std::net::SocketAddr>>> + Send>,
>;

/// How a [`Client`] turns a host name into addresses.
type Lookup = Arc<dyn Fn(String) -> LookupFuture + Send + Sync>;

/// The system resolver (`getaddrinfo` on a blocking thread).
fn system_lookup() -> Lookup {
    Arc::new(|host: String| {
        Box::pin(async move { Ok(tokio::net::lookup_host((host.as_str(), 0)).await?.collect()) })
    })
}

/// The resolver every [`Client`] connects through: it resolves a name and
/// hands reqwest only the addresses [`crate::resolve::screen_resolved`]
/// keeps, so the address checked is the address connected to. The policy is
/// the client's own, else the one scoped over the task that started the
/// connection; a connection started off that task sees no policy, and then
/// no name may reach a metadata address.
#[derive(Clone)]
struct GuardedResolver {
    /// The policy the builder was given: always wins.
    policy: Option<Arc<ReferencePolicy>>,
    /// The scope the client was built under: used only when neither the
    /// builder nor the resolving task has a policy (a connect continued on a
    /// task of its own). The live scope wins over it, so a client built under
    /// a weaker scope and reused under a stricter one is held to the
    /// stricter.
    captured: Option<Arc<ReferencePolicy>>,
    lookup: Lookup,
}

/// The resolver's refusal, recognised in a transport error's source chain.
#[derive(Debug)]
struct MetadataRefused(String);

impl fmt::Display for MetadataRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MetadataRefused {}

/// The resolver's refusal behind a transport error, if that is what it was.
fn metadata_refusal(e: &reqwest::Error) -> Option<String> {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = cur {
        if let Some(r) = err.downcast_ref::<MetadataRefused>() {
            return Some(r.0.clone());
        }
        cur = err.source();
    }
    None
}

impl reqwest::dns::Resolve for GuardedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        let policy = self
            .policy
            .clone()
            .or_else(current_reference_policy)
            .or_else(|| self.captured.clone());
        let lookup = self.lookup.clone();
        Box::pin(async move {
            let addrs = lookup(host.clone()).await?;
            let kept = crate::resolve::screen_resolved(&host, addrs, policy.as_deref()).map_err(
                |reason| -> Box<dyn std::error::Error + Send + Sync> {
                    Box::new(MetadataRefused(reason))
                },
            )?;
            Ok(Box::new(kept.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

tokio::task_local! {
    static WRAPPED_REDIRECTS: ();
}

/// reqwest's own redirect policy for a [`Client`]: follow a same-origin hop
/// up to `max`, stop at a hop to another origin. [`Client::send`] follows that
/// one with the credentials stripped; a request sent straight from a
/// [`RequestBuilder`] gets the 3xx back, so nothing leaks either way.
fn same_origin_redirects(max: usize) -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(move |attempt| {
        let cross = attempt
            .previous()
            .last()
            .is_some_and(|prev| is_cross_origin(prev, attempt.url()));
        if WRAPPED_REDIRECTS.try_with(|()| ()).is_ok() || cross || attempt.previous().len() > max {
            attempt.stop()
        } else {
            attempt.follow()
        }
    })
}

/// An HTTP client for connectors. Cheap to clone; build one in `new()` and
/// reuse it. See the [module docs](self).
#[derive(Clone)]
pub struct Client {
    inner: reqwest::Client,
    max_response_bytes: Option<u64>,
    max_redirects: usize,
    refuse_method_changing_redirects: bool,
    sensitive: Arc<[HeaderName]>,
    defaults: HeaderMap,
    credential_hosts: Arc<[CredentialHost]>,
    policy: Option<Arc<ReferencePolicy>>,
    lookup: Lookup,
    /// Whether a proxy can apply to this client: the per-hop screen through
    /// the resolver is only needed then (or under a policy that refuses local
    /// hosts).
    screens_proxy: bool,
    precheck: Arc<PrecheckCache>,
}

/// The value of environment variable `name`, when set and non-empty.
fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// Whether a proxy can apply to a client: one was configured, a proxy
/// environment variable is set (reqwest reads them at `build()`, as this does),
/// or the platform has system proxy settings reqwest reads (macOS, Windows).
fn proxy_possible(configured: bool, env: impl Fn(&str) -> Option<String>) -> bool {
    configured
        || cfg!(any(target_os = "macos", windows))
        || [
            "HTTP_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "all_proxy",
        ]
        .iter()
        .any(|name| env(name).is_some())
}

/// How long a host's allowed pre-check answer is reused.
const PRECHECK_TTL: Duration = Duration::from_secs(5);
/// Hosts remembered at once; past it the oldest entry goes.
const PRECHECK_CAP: usize = 256;
/// The longest the pre-check waits for a name to resolve under a policy that
/// refuses private hosts; past it the request is refused. The blocking
/// resolver thread behind a hung name is not freed by this (a dropped
/// `getaddrinfo` keeps running), so it bounds the request, not the thread.
const PRECHECK_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Allowed answers of [`screen_through_proxy`], per (policy, host), for
/// [`PRECHECK_TTL`]. Only a pre-check that found every address acceptable is
/// kept, and only the pre-check: a new connection still resolves and screens
/// through [`GuardedResolver`] on every connect. The policy is held weakly and
/// compared by identity, so an entry never applies to a policy that merely
/// reuses a freed one's address.
#[derive(Default)]
struct PrecheckCache {
    entries: std::sync::Mutex<PrecheckEntries>,
}

/// Per host: the policies that found it allowed, and when.
type PrecheckEntries =
    std::collections::HashMap<String, Vec<(std::sync::Weak<ReferencePolicy>, Instant)>>;

impl PrecheckCache {
    fn allowed(&self, policy: &Arc<ReferencePolicy>, host: &str, now: Instant) -> bool {
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.get(host).is_some_and(|list| {
            list.iter().any(|(weak, at)| {
                now.saturating_duration_since(*at) < PRECHECK_TTL
                    && weak.upgrade().is_some_and(|p| Arc::ptr_eq(&p, policy))
            })
        })
    }

    fn remember(&self, policy: &Arc<ReferencePolicy>, host: &str, now: Instant) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if entries.len() >= PRECHECK_CAP && !entries.contains_key(host) {
            // Drop what has expired; if that frees nothing, the oldest host.
            entries.retain(|_, list| {
                list.retain(|(w, at)| {
                    now.saturating_duration_since(*at) < PRECHECK_TTL && w.strong_count() > 0
                });
                !list.is_empty()
            });
            if entries.len() >= PRECHECK_CAP
                && let Some(oldest) = entries
                    .iter()
                    .min_by_key(|(_, l)| l.iter().map(|(_, at)| *at).max())
                    .map(|(h, _)| h.clone())
            {
                entries.remove(&oldest);
            }
        }
        let list = entries.entry(host.to_string()).or_default();
        list.retain(|(w, at)| {
            now.saturating_duration_since(*at) < PRECHECK_TTL
                && w.upgrade().is_some_and(|p| !Arc::ptr_eq(&p, policy))
        });
        list.push((Arc::downgrade(policy), now));
    }
}

tokio::task_local! {
    static SCOPED_POLICY: Arc<ReferencePolicy>;
}

/// Run `fut` with `policy` as the reference policy every [`Client`] without
/// its own ([`ClientBuilder::reference_policy`]) checks its requests and
/// redirect hops against. A host scopes the policy that admitted a config
/// over that config's run; a task spawned from `fut` must be wrapped again
/// ([`current_reference_policy`]).
pub async fn with_reference_policy<F: std::future::Future>(
    policy: Arc<ReferencePolicy>,
    fut: F,
) -> F::Output {
    let host_credentials = policy.allows_host_credentials();
    SCOPED_POLICY
        .scope(
            policy,
            crate::resolve::with_host_credentials(host_credentials, fut),
        )
        .await
}

/// The reference policy scoped over the current task, if any.
pub fn current_reference_policy() -> Option<Arc<ReferencePolicy>> {
    SCOPED_POLICY.try_with(Arc::clone).ok()
}

/// `fut` under the reference policy (and the host-credentials grant,
/// [`crate::resolve::host_credentials_allowed`]) scoped over the current
/// task, for a future about to be spawned onto another task.
pub fn inherit_reference_policy<F: std::future::Future>(
    fut: F,
) -> impl std::future::Future<Output = F::Output> {
    let policy = current_reference_policy();
    let host_credentials = crate::resolve::scoped_host_credentials();
    async move {
        let fut = async move {
            match host_credentials {
                Some(allowed) => crate::resolve::with_host_credentials(allowed, fut).await,
                None => fut.await,
            }
        };
        match policy {
            Some(p) => SCOPED_POLICY.scope(p, fut).await,
            None => fut.await,
        }
    }
}

/// Refuse a request to `url`. Under a policy, `url` must pass it; without
/// one, a redirect hop (`hop > 0`) may not reach a link-local or metadata
/// address — a redirect there is never legitimate.
fn guard_target(
    policy: Option<&ReferencePolicy>,
    url: &Url,
    hop: usize,
) -> Result<(), FaucetError> {
    let shown = || crate::util::redact_uri_credentials(url.as_str());
    let refused = |reason: String| {
        let what = if hop == 0 { "request" } else { "redirect" };
        FaucetError::Config(format!("{what} to {} refused: {reason}", shown()))
    };
    match policy {
        Some(p) => p
            .check_url(url.as_str())
            .map_err(|e| refused(format!("{} (reference policy)", e.reason))),
        None if hop > 0 && url.host_str().is_some_and(crate::resolve::is_metadata_host) => Err(
            refused("the target is a link-local / cloud-metadata address".into()),
        ),
        None => Ok(()),
    }
}

/// Under a reference policy, a request that may go through a proxy (one set
/// on the builder, in the environment or in the system settings) is checked
/// here, since the proxy resolves the target and the client's resolver never
/// sees it: a host name that resolves to any link-local / metadata address is
/// refused unless the policy lists it exactly. A name this process cannot
/// resolve is left to the proxy. The address the proxy dials can still differ
/// from the one checked here (a DNS answer that changes in between).
async fn screen_through_proxy(
    lookup: &Lookup,
    precheck: &PrecheckCache,
    policy: &Arc<ReferencePolicy>,
    url: &Url,
    hop: usize,
) -> Result<(), FaucetError> {
    let Some(url::Host::Domain(host)) = url.host() else {
        return Ok(());
    };
    if policy.lists_host_exactly(host) {
        return Ok(());
    }
    let what = if hop == 0 { "request" } else { "redirect" };
    let now = Instant::now();
    if precheck.allowed(policy, host, now) {
        return Ok(());
    }
    let looked_up = if policy.refuses_local_hosts() {
        // Fail closed: a resolver that does not answer must not leave a pooled
        // connection unchecked. The request waits at most the timeout.
        match tokio::time::timeout(PRECHECK_LOOKUP_TIMEOUT, lookup(host.to_string())).await {
            Ok(answer) => answer,
            Err(_) => {
                return Err(FaucetError::Config(format!(
                    "{what} to {} refused: resolving host `{}` took too long",
                    crate::util::redact_uri_credentials(url.as_str()),
                    crate::resolve::canonical_host(host)
                )));
            }
        }
    } else {
        lookup(host.to_string()).await
    };
    let addrs = match looked_up {
        Ok(addrs) => addrs,
        // Under a private-network refusal a name that cannot be resolved here
        // fails closed, as a timeout does: the proxy may resolve it to a
        // private address this check never saw.
        Err(_) if policy.refuses_local_hosts() => {
            return Err(FaucetError::Config(format!(
                "{what} to {} refused: host `{}` could not be resolved to check it",
                crate::util::redact_uri_credentials(url.as_str()),
                crate::resolve::canonical_host(host)
            )));
        }
        Err(_) => return Ok(()),
    };
    if addrs.iter().any(|a| crate::resolve::is_metadata_ip(a.ip())) {
        return Err(FaucetError::Config(format!(
            "{what} to {} refused: host `{}` resolves to a link-local / metadata endpoint",
            crate::util::redact_uri_credentials(url.as_str()),
            crate::resolve::canonical_host(host)
        )));
    }
    // Under a private-network refusal any address the policy would drop refuses
    // the request: a pooled connection cannot be steered away from it.
    if policy.refuses_local_hosts() {
        for addr in &addrs {
            if let Err(reason) =
                crate::resolve::screen_resolved(host, [*addr], Some(policy.as_ref()))
            {
                return Err(FaucetError::Config(format!(
                    "{what} to {} refused: {reason}",
                    crate::util::redact_uri_credentials(url.as_str())
                )));
            }
        }
    }
    precheck.remember(policy, host, now);
    Ok(())
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_redirects", &self.max_redirects)
            .field("sensitive", &self.sensitive)
            .field("credential_hosts", &self.credential_hosts)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// A client with the [`ClientBuilder`] defaults.
    pub fn new() -> Result<Self, FaucetError> {
        ClientBuilder::new().build()
    }

    /// A builder.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    /// Whether a request sent from `from` carried its credentials to `to`
    /// when a redirect ended there ([`keeps_credentials`] over this client's
    /// [credential hosts](ClientBuilder::credential_hosts)).
    pub fn keeps_credentials(&self, from: &Url, to: &Url) -> bool {
        keeps_credentials(&self.credential_hosts, from, to)
    }

    /// The underlying reqwest client, for request shapes this type does not
    /// cover. It follows same-origin redirects only: a request sent straight
    /// from it gets a cross-origin 3xx back instead of following it, and it
    /// does not add the builder's
    /// [default headers](ClientBuilder::default_headers). Send through
    /// [`send`](Self::send) to follow those hops with only standard headers.
    pub fn inner(&self) -> &reqwest::Client {
        &self.inner
    }

    /// Start a request.
    pub fn request<U: reqwest::IntoUrl>(&self, method: Method, url: U) -> RequestBuilder {
        self.inner.request(method, url)
    }

    /// Start a `GET`.
    pub fn get<U: reqwest::IntoUrl>(&self, url: U) -> RequestBuilder {
        self.inner.get(url)
    }

    /// Start a `POST`.
    pub fn post<U: reqwest::IntoUrl>(&self, url: U) -> RequestBuilder {
        self.inner.post(url)
    }

    /// Start a `PUT`.
    pub fn put<U: reqwest::IntoUrl>(&self, url: U) -> RequestBuilder {
        self.inner.put(url)
    }

    /// Start a `DELETE`.
    pub fn delete<U: reqwest::IntoUrl>(&self, url: U) -> RequestBuilder {
        self.inner.delete(url)
    }

    /// Start a `HEAD`.
    pub fn head<U: reqwest::IntoUrl>(&self, url: U) -> RequestBuilder {
        self.inner.head(url)
    }

    /// The buffered-read limit.
    pub fn max_response_bytes(&self) -> Option<u64> {
        self.max_response_bytes
    }

    /// Send one attempt and follow its redirects. Any status comes back as a
    /// response; only a transport failure is an error.
    pub async fn send(&self, request: RequestBuilder) -> Result<Response, FaucetError> {
        let request = request.build().map_err(transport_error)?;
        self.send_request(request).await
    }

    /// [`send`](Self::send) for an already-built request.
    pub async fn send_request(&self, request: Request) -> Result<Response, FaucetError> {
        let policy = self.policy.clone().or_else(current_reference_policy);
        let mut current = request;
        for name in self.defaults.keys() {
            if !current.headers().contains_key(name) {
                for value in self.defaults.get_all(name) {
                    current.headers_mut().append(name.clone(), value.clone());
                }
            }
        }
        let mut hops = 0usize;
        loop {
            guard_target(policy.as_deref(), current.url(), hops)?;
            // A direct client's resolver screens a new connection, but a pooled
            // keep-alive connection made under a weaker scope never consults it:
            // under a policy that refuses private hosts every request and hop is
            // therefore resolved and screened here too.
            if let Some(p) = policy.as_ref()
                && (self.screens_proxy || p.refuses_local_hosts())
            {
                screen_through_proxy(&self.lookup, &self.precheck, p, current.url(), hops).await?;
            }
            let template = current.try_clone();
            let method = current.method().clone();
            let url = current.url().clone();
            let headers = current.headers().clone();
            // A hop rebuilt as a fresh GET would otherwise lose the request's
            // own timeout and HTTP version.
            let timeout = current.timeout().copied();
            let version = current.version();
            let resp = match WRAPPED_REDIRECTS
                .scope((), self.inner.execute(current))
                .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    return Err(match metadata_refusal(&e) {
                        Some(reason) => FaucetError::Config(format!(
                            "{} to {} refused: {reason}",
                            if hops == 0 { "request" } else { "redirect" },
                            crate::util::redact_uri_credentials(url.as_str())
                        )),
                        None => transport_error(e),
                    });
                }
            };
            let status = resp.status();
            if !matches!(
                status,
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) || self.max_redirects == 0
            {
                return Ok(resp);
            }
            let writes = self.refuse_method_changing_redirects
                && method != Method::GET
                && method != Method::HEAD;
            let Some(next_url) = resp
                .headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|loc| resp.url().join(loc).ok())
            else {
                if writes {
                    return Err(write_redirect_refused(status, &url, None));
                }
                return Ok(resp);
            };
            if writes
                && matches!(
                    status,
                    StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND | StatusCode::SEE_OTHER
                )
            {
                return Err(write_redirect_refused(status, &url, Some(&next_url)));
            }
            let from = resp.url().clone();
            if hops >= self.max_redirects {
                return Err(FaucetError::HttpStatus {
                    status: status.as_u16(),
                    url: crate::util::redact_uri_credentials(url.as_str()),
                    body: format!("too many redirects (more than {})", self.max_redirects),
                });
            }
            let next_url_seen = next_url.clone();
            let keep_headers = keeps_headers(&self.credential_hosts, &from, &next_url);
            let Some(mut next) = redirect_request(
                status,
                method,
                &from,
                next_url,
                headers,
                template,
                &self.sensitive,
                keep_headers,
            ) else {
                if writes {
                    return Err(write_redirect_refused(status, &url, Some(&next_url_seen)));
                }
                return Ok(resp);
            };
            hops += 1;
            if next.timeout().is_none() {
                *next.timeout_mut() = timeout;
            }
            *next.version_mut() = version;
            current = next;
        }
    }

    /// Run a request as one backend call under `ctx` ([`CallContext::call`]):
    /// `build` is invoked once per attempt, a non-2xx response is an error
    /// ([`status_error`]) so a `5xx` / `429` is retried by the context's
    /// policy, and the 2xx response is returned.
    pub async fn execute<F>(
        &self,
        ctx: &CallContext,
        op: &'static str,
        mut build: F,
    ) -> Result<Response, FaucetError>
    where
        F: FnMut() -> RequestBuilder,
    {
        ctx.call(op, || {
            let request = build();
            async move {
                let resp = self.send(request).await?;
                if resp.status().is_success() {
                    Ok(resp)
                } else {
                    Err(status_error(resp).await)
                }
            }
        })
        .await
    }

    /// Send `request` as one backend call under `ctx` and return the response
    /// whatever its status — for a connector that classifies statuses itself.
    /// Attempts are retried under the context's policy only while the request
    /// can be re-sent; a streamed body goes out once.
    pub async fn call(
        &self,
        ctx: &CallContext,
        op: &'static str,
        request: RequestBuilder,
    ) -> Result<Response, FaucetError> {
        let mut original = Some(request.build().map_err(transport_error)?);
        // A streamed body cannot be sent twice: run it under a context that
        // never retries, so the real failure of the one attempt is the error
        // (instead of "a streamed request body cannot be sent again").
        let replayable = original.as_ref().is_some_and(|r| r.try_clone().is_some());
        let single;
        let ctx = if replayable {
            ctx
        } else {
            single = ctx.clone().without_retry();
            &single
        };
        ctx.call(op, || {
            let attempt = original
                .as_ref()
                .and_then(Request::try_clone)
                .or_else(|| original.take());
            async move {
                match attempt {
                    Some(r) => self.send_request(r).await,
                    None => Err(FaucetError::Custom(Box::new(std::io::Error::other(
                        "a streamed request body cannot be sent again",
                    )))),
                }
            }
        })
        .await
    }

    /// Read the whole body, refusing one above the read limit.
    pub async fn bytes(&self, resp: Response) -> Result<Vec<u8>, FaucetError> {
        read_limited(resp, self.max_response_bytes).await
    }

    /// Read the whole body as text (invalid UTF-8 replaced).
    pub async fn text(&self, resp: Response) -> Result<String, FaucetError> {
        let bytes = self.bytes(resp).await?;
        Ok(match String::from_utf8(bytes) {
            Ok(s) => s,
            Err(e) => String::from_utf8_lossy(e.as_bytes()).into_owned(),
        })
    }

    /// Read the whole body as JSON into a typed value. For a body read as a
    /// `Value`, use [`json_value`](Self::json_value), which keeps numbers
    /// exact.
    pub async fn json<T: DeserializeOwned>(&self, resp: Response) -> Result<T, FaucetError> {
        let bytes = self.bytes(resp).await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// [`json`](Self::json) that decodes a body of [`BLOCKING_DECODE_BYTES`] or
    /// more on a blocking thread, so a large document does not hold an async
    /// worker. Plain `serde_json` semantics (no fidelity rendering).
    pub async fn json_typed<T>(&self, resp: Response) -> Result<T, FaucetError>
    where
        T: DeserializeOwned + Send + 'static,
    {
        decode_json(self.bytes(resp).await?).await
    }

    /// A JSON response body as a `Value` with exact numbers: a literal the
    /// value would not spell again stays a string of its digits
    /// ([`crate::fidelity::from_slice`]).
    pub async fn json_value(&self, resp: Response) -> Result<serde_json::Value, FaucetError> {
        let bytes = self.bytes(resp).await?;
        if bytes.len() < BLOCKING_DECODE_BYTES {
            return Ok(crate::fidelity::from_slice(&bytes)?);
        }
        let counter = crate::fidelity::NonFiniteCounter::current();
        let parsed = tokio::task::spawn_blocking(move || {
            crate::fidelity::propagate(&counter, || crate::fidelity::from_slice(&bytes))
        })
        .await
        .map_err(decode_task_error)?;
        Ok(parsed?)
    }
}

/// Whether a redirect from `from` to `to` keeps every header: `to` is a
/// credential host and the hop keeps its scheme.
fn keeps_headers(hosts: &[CredentialHost], from: &Url, to: &Url) -> bool {
    from.scheme() == to.scheme() && hosts.iter().any(|h| h.matches(to))
}

/// For a connector that hands out a plain [`reqwest::Client`]
/// ([`ClientBuilder::build_reqwest`]), which follows same-origin redirects
/// itself: fail a **write** whose answer came from another URL than the one it
/// was sent to, since a redirect may have turned it into a `GET` (`301` /
/// `302` / `303` on a `POST`) and the `2xx` is then no proof the body landed.
/// Call it on the response of every `POST` / `PUT` / `PATCH` / `DELETE`
/// before reading its status.
pub fn refuse_followed_redirect(
    sent: &str,
    response: &reqwest::Response,
) -> Result<(), FaucetError> {
    let Ok(sent_url) = Url::parse(sent) else {
        return Ok(());
    };
    if *response.url() == sent_url {
        return Ok(());
    }
    Err(FaucetError::HttpStatus {
        status: 302,
        url: crate::util::redact_uri_credentials(sent_url.as_str()),
        body: format!(
            "the request was redirected to {} before it was answered; a write is not trusted \
             across a redirect that may have changed its method or dropped its body, so it \
             was not counted as delivered. Point the connector at the final URL",
            response.url().origin().ascii_serialization()
        ),
    })
}

/// The error for a write a redirect would have changed or dropped. It names
/// the status and the origin only (never a path or credentials) and says how to
/// fix the configuration.
fn write_redirect_refused(status: StatusCode, sent: &Url, to: Option<&Url>) -> FaucetError {
    let target = match to {
        Some(u) => format!("redirecting to {}", u.origin().ascii_serialization()),
        None => "with a redirect that has no usable Location".to_string(),
    };
    FaucetError::HttpStatus {
        status: status.as_u16(),
        url: crate::util::redact_uri_credentials(sent.as_str()),
        body: format!(
            "the endpoint answered {} {target}; a write is not sent again through a redirect \
             that changes its method or leaves its origin, so it was not delivered. Point the \
             connector at the final URL (https, when the redirect is from http to https)",
            status.as_u16()
        ),
    }
}

/// The request for the next redirect hop, or `None` when the hop is not
/// followed: a streamed body cannot be replayed, and a body is never replayed
/// to another origin (it may carry credentials, like a token form). A hop to
/// another origin keeps only standard headers unless `keep_headers` (a
/// credential host reached over the same scheme).
#[allow(clippy::too_many_arguments)]
fn redirect_request(
    status: StatusCode,
    method: Method,
    from: &Url,
    to: Url,
    mut headers: HeaderMap,
    template: Option<Request>,
    sensitive: &[HeaderName],
    keep_headers: bool,
) -> Option<Request> {
    let to_get = status == StatusCode::SEE_OTHER
        || ((status == StatusCode::MOVED_PERMANENTLY || status == StatusCode::FOUND)
            && method == Method::POST);
    let cross = is_cross_origin(from, &to);
    if cross && !keep_headers {
        let before: Option<Vec<HeaderName>> =
            tracing::enabled!(tracing::Level::DEBUG).then(|| headers.keys().cloned().collect());
        strip_credentials(&mut headers, sensitive);
        retain_cross_origin_safe(&mut headers);
        if let Some(before) = before {
            let dropped: Vec<&str> = before
                .iter()
                .filter(|k| !headers.contains_key(*k))
                .map(HeaderName::as_str)
                .collect();
            if !dropped.is_empty() {
                tracing::debug!(
                    to = %to.origin().ascii_serialization(),
                    dropped = ?dropped,
                    "a redirect to another origin keeps only standard request headers"
                );
            }
        }
    }
    let mut next = if to_get {
        for h in [
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::CONTENT_ENCODING,
            header::TRANSFER_ENCODING,
        ] {
            headers.remove(h);
        }
        let method = if method == Method::HEAD {
            Method::HEAD
        } else {
            Method::GET
        };
        Request::new(method, to)
    } else {
        let mut next = template?;
        if cross && next.body().is_some() {
            return None;
        }
        *next.url_mut() = to;
        next
    };
    *next.headers_mut() = headers;
    Some(next)
}

/// A credential-host entry as it may be shown or logged: an entry that carries
/// userinfo (`user:secret@host`) is never echoed, any other is passed through
/// the URI redactor.
fn shown_credential_host(entry: &str) -> String {
    if entry.contains('@') {
        "<entry with userinfo omitted>".to_string()
    } else {
        crate::util::redact_uri_credentials(entry)
    }
}

/// Refuse a credential-host list holding an entry that could never match
/// (a path, a port on a wildcard, ...): the builder drops such entries, so the
/// credentials are then stripped on a redirect with no hint why.
pub fn validate_credential_hosts<I, S>(entries: I) -> Result<(), FaucetError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    for entry in entries {
        let entry = entry.as_ref();
        CredentialHost::check(entry).map_err(|reason| {
            FaucetError::Config(format!(
                "credential host `{}` can never match: {reason}",
                shown_credential_host(entry)
            ))
        })?;
    }
    Ok(())
}

/// Whether `b` is a different origin from `a`: another scheme, host or port.
pub fn is_cross_origin(a: &Url, b: &Url) -> bool {
    a.scheme() != b.scheme()
        || a.host_str() != b.host_str()
        || a.port_or_known_default() != b.port_or_known_default()
}

/// Remove every credential-bearing header: the standard ones, every value
/// marked sensitive, and the `extra` names.
pub fn strip_credentials(headers: &mut HeaderMap, extra: &[HeaderName]) {
    for h in [
        header::AUTHORIZATION,
        header::COOKIE,
        header::PROXY_AUTHORIZATION,
        header::WWW_AUTHENTICATE,
    ] {
        headers.remove(h);
    }
    for h in extra {
        headers.remove(h);
    }
    let marked: Vec<HeaderName> = headers
        .iter()
        .filter(|(_, v)| v.is_sensitive())
        .map(|(k, _)| k.clone())
        .collect();
    for h in marked {
        headers.remove(h);
    }
}

/// A transport error with the credentials removed from its URL.
pub fn transport_error(e: reqwest::Error) -> FaucetError {
    FaucetError::Http(crate::io::redact_reqwest_url(e, crate::redact::redact))
}

/// The text of an error response, read **at most** `max_bytes` bytes (a
/// multi-megabyte error page or a hostile server cannot make the connector
/// buffer it) and decoded lossily. A read failure yields what was read so far.
/// Consumes the response.
pub async fn bounded_error_text(mut resp: Response, max_bytes: usize) -> String {
    let mut out: Vec<u8> = Vec::new();
    while let Ok(Some(chunk)) = resp.chunk().await {
        let room = max_bytes.saturating_sub(out.len());
        out.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if out.len() >= max_bytes {
            break;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The error for a non-2xx response: [`FaucetError::RateLimited`] for a `429`
/// (or a `503` with `Retry-After`) that states its wait, otherwise
/// [`FaucetError::HttpStatus`] with the body truncated to
/// [`DEFAULT_ERROR_BODY_MAX_LEN`](crate::util::DEFAULT_ERROR_BODY_MAX_LEN)
/// bytes and the URL without credentials. Consumes the response.
pub async fn status_error(resp: Response) -> FaucetError {
    let status = resp.status().as_u16();
    let url = resp.url().to_string();
    match crate::util::check_http_response_rate_limited(
        resp,
        crate::util::DEFAULT_ERROR_BODY_MAX_LEN,
    )
    .await
    {
        Err(FaucetError::HttpStatus { status, url, body }) => FaucetError::HttpStatus {
            status,
            url: crate::util::redact_uri_credentials(&url),
            body,
        },
        Err(e) => e,
        Ok(_) => FaucetError::HttpStatus {
            status,
            url: crate::util::redact_uri_credentials(&url),
            body: String::new(),
        },
    }
}

/// Body size from which a JSON decode runs on a blocking thread instead of the
/// async worker.
pub const BLOCKING_DECODE_BYTES: usize = 1 << 20;

fn decode_task_error(e: tokio::task::JoinError) -> FaucetError {
    FaucetError::Source(format!("decoding a response body failed: {e}"))
}

/// Decode a JSON body into `T`; a body of [`BLOCKING_DECODE_BYTES`] or more is
/// decoded on a blocking thread so it does not hold an async worker.
pub async fn decode_json<T>(bytes: Vec<u8>) -> Result<T, FaucetError>
where
    T: DeserializeOwned + Send + 'static,
{
    if bytes.len() < BLOCKING_DECODE_BYTES {
        return Ok(serde_json::from_slice(&bytes)?);
    }
    let parsed = tokio::task::spawn_blocking(move || serde_json::from_slice(&bytes))
        .await
        .map_err(decode_task_error)?;
    Ok(parsed?)
}

/// Run `decode` over a response body; a body of [`BLOCKING_DECODE_BYTES`] or
/// more runs on a blocking thread so it does not hold an async worker
/// (API-CONN-L5). Below the threshold `decode` runs inline, so one function
/// gives one result either way. See [`offload_blocking`] for what the blocking
/// run carries and how it fails.
pub async fn decode_blocking<T, F>(bytes: Vec<u8>, decode: F) -> Result<T, FaucetError>
where
    T: Send + 'static,
    F: FnOnce(&[u8]) -> Result<T, FaucetError> + Send + 'static,
{
    if bytes.len() < BLOCKING_DECODE_BYTES {
        return decode(&bytes);
    }
    offload_blocking(move || decode(&bytes)).await
}

/// Run a CPU-bound `work` on a blocking thread and await it in place (so page
/// order is untouched). The blocking run carries the caller's
/// [`NonFiniteCounter`](crate::fidelity::NonFiniteCounter) and tracing span; a
/// panic inside `work` is re-raised in the caller (the pipeline's panic
/// isolation reports it as before) and a cancelled worker is
/// [`FaucetError::Cancelled`]. A future dropped while the worker runs leaves
/// it to finish on the blocking pool, holding only what `work` owns. The
/// caller decides when a body is large enough to be worth it
/// ([`BLOCKING_DECODE_BYTES`]).
pub async fn offload_blocking<T, F>(work: F) -> Result<T, FaucetError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, FaucetError> + Send + 'static,
{
    let counter = crate::fidelity::NonFiniteCounter::current();
    let span = tracing::Span::current();
    let joined = tokio::task::spawn_blocking(move || {
        let _entered = span.enter();
        crate::fidelity::propagate(&counter, work)
    })
    .await;
    match joined {
        Ok(result) => result,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(_) => Err(FaucetError::Cancelled {
            operation: "decode".into(),
        }),
    }
}

/// Read a whole response body under `limit` (as [`read_body_limited`]) and
/// decode it as JSON ([`decode_json`]) — the one bounded entry point for a
/// connector holding a raw `reqwest` response.
pub async fn read_json_limited<T>(resp: Response, limit: Option<u64>) -> Result<T, FaucetError>
where
    T: DeserializeOwned + Send + 'static,
{
    decode_json(read_limited(resp, limit).await?).await
}

/// Read a whole response body, refusing one above `limit` bytes (`None` lifts
/// the limit) — for a connector holding a raw `reqwest` response.
pub async fn read_body_limited(resp: Response, limit: Option<u64>) -> Result<Vec<u8>, FaucetError> {
    read_limited(resp, limit).await
}

async fn read_limited(mut resp: Response, limit: Option<u64>) -> Result<Vec<u8>, FaucetError> {
    let too_large = |resp: &Response, limit: u64| {
        FaucetError::Custom(Box::new(ResponseTooLarge {
            url: crate::util::redact_uri_credentials(resp.url().as_str()),
            limit,
        }))
    };
    if let (Some(limit), Some(len)) = (limit, resp.content_length())
        && len > limit
    {
        return Err(too_large(&resp, limit));
    }
    let capacity = resp
        .content_length()
        .map_or(0, |n| usize::try_from(n).unwrap_or(0).min(64 << 20));
    let mut out = Vec::with_capacity(capacity);
    while let Some(chunk) = resp.chunk().await.map_err(transport_error)? {
        out.extend_from_slice(&chunk);
        if let Some(limit) = limit
            && out.len() as u64 > limit
        {
            return Err(too_large(&resp, limit));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resilience::{BackoffKind, RetryPolicy};
    use axum::Router;
    use axum::http::{HeaderMap as AxHeaders, StatusCode as AxStatus};
    use axum::response::IntoResponse;
    use axum::routing::{any, get};
    use std::sync::Mutex;

    #[tokio::test]
    async fn a_decode_task_that_dies_is_a_source_error() {
        let join = tokio::task::spawn_blocking(|| {
            std::panic::panic_any("decoder died");
        })
        .await
        .unwrap_err();
        let err = decode_task_error(join);
        assert!(matches!(err, FaucetError::Source(_)), "{err:?}");
        assert!(
            err.to_string().contains("decoding a response body failed"),
            "{err}"
        );
    }

    #[derive(Debug)]
    struct DecodedOn(std::thread::ThreadId);

    impl<'de> serde::Deserialize<'de> for DecodedOn {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            serde::de::IgnoredAny::deserialize(d)?;
            Ok(Self(std::thread::current().id()))
        }
    }

    fn json_string_of(bytes: usize) -> Vec<u8> {
        let mut body = vec![b'a'; bytes];
        body[0] = b'"';
        body[bytes - 1] = b'"';
        body
    }

    #[tokio::test]
    async fn a_large_body_is_decoded_off_the_calling_thread() {
        let here = std::thread::current().id();
        let small: DecodedOn = decode_json(json_string_of(BLOCKING_DECODE_BYTES - 1))
            .await
            .unwrap();
        assert_eq!(small.0, here);
        let large: DecodedOn = decode_json(json_string_of(BLOCKING_DECODE_BYTES))
            .await
            .unwrap();
        assert_ne!(large.0, here);
    }

    /// API-CONN-L5: `decode_blocking` runs inline below the threshold and on a
    /// blocking thread above it, counts non-finite values into the caller's
    /// counter, and re-raises a worker panic.
    #[tokio::test]
    async fn decode_blocking_offloads_large_bodies_and_keeps_the_run_context() {
        let here = std::thread::current().id();
        let on = |b: Vec<u8>| decode_blocking(b, |_| Ok(std::thread::current().id()));
        assert_eq!(on(vec![b'x'; 10]).await.unwrap(), here);
        assert_ne!(on(vec![b'x'; BLOCKING_DECODE_BYTES]).await.unwrap(), here);

        let counter = crate::fidelity::NonFiniteCounter::new();
        let before = counter.count();
        counter
            .scope(async {
                decode_blocking(vec![b'x'; BLOCKING_DECODE_BYTES], |_| {
                    crate::fidelity::record_non_finite();
                    Ok(())
                })
                .await
                .unwrap();
            })
            .await;
        assert_eq!(counter.count(), before + 1);

        // The closure's own error comes back unchanged.
        let err = decode_blocking::<(), _>(vec![b'x'; BLOCKING_DECODE_BYTES], |_| {
            Err(FaucetError::Source("nope".into()))
        })
        .await
        .unwrap_err();
        assert!(matches!(err, FaucetError::Source(m) if m == "nope"));

        // A worker panic is a panic in the caller, with its payload.
        let task = tokio::spawn(decode_blocking::<(), _>(
            vec![b'x'; BLOCKING_DECODE_BYTES],
            |_| panic!("decoder exploded"),
        ));
        let join = task.await.unwrap_err();
        assert!(join.is_panic());
        let payload = join.into_panic();
        assert_eq!(
            payload.downcast_ref::<&str>().copied(),
            Some("decoder exploded")
        );
    }

    #[tokio::test]
    async fn a_large_body_decodes_to_the_same_value_and_error() {
        let n = BLOCKING_DECODE_BYTES / 8;
        let rows: Vec<Vec<serde_json::Value>> = (0..n)
            .map(|i| vec![serde_json::json!(i.to_string()), serde_json::Value::Null])
            .collect();
        let body = serde_json::to_vec(&rows).unwrap();
        assert!(body.len() >= BLOCKING_DECODE_BYTES);
        let decoded: Vec<Vec<serde_json::Value>> = decode_json(body.clone()).await.unwrap();
        assert_eq!(decoded, rows);

        let mut broken = body;
        broken.truncate(BLOCKING_DECODE_BYTES + 1);
        let inline = serde_json::from_slice::<Vec<Vec<serde_json::Value>>>(&broken).unwrap_err();
        let err = decode_json::<Vec<Vec<serde_json::Value>>>(broken)
            .await
            .unwrap_err();
        match err {
            FaucetError::Json(e) => assert_eq!(e.to_string(), inline.to_string()),
            other => panic!("{other:?}"),
        }
    }

    type Seen = Arc<Mutex<Vec<(String, Vec<(String, String)>)>>>;

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        format!("http://{addr}")
    }

    fn recorder(
        seen: Seen,
        name: &'static str,
    ) -> impl Fn(AxHeaders) -> std::future::Ready<&'static str> + Clone + Send + Sync + 'static
    {
        move |h: AxHeaders| {
            let pairs = h
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
                .collect();
            seen.lock().unwrap().push((name.to_string(), pairs));
            std::future::ready("ok")
        }
    }

    fn has(seen: &Seen, hop: &str, header: &str) -> bool {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(n, _)| n == hop)
            .any(|(_, h)| h.iter().any(|(k, _)| k == header))
    }

    #[tokio::test]
    async fn a_cross_origin_redirect_drops_credentials() {
        let seen: Seen = Arc::default();
        let other = serve(Router::new().route("/land", get(recorder(seen.clone(), "other")))).await;
        let to = format!("{other}/land");
        let keep_to = to.clone();
        let same_seen = seen.clone();
        let origin =
            serve(
                Router::new()
                    .route(
                        "/start",
                        get(move || {
                            let to = to.clone();
                            async move { (AxStatus::FOUND, [("location", to)]).into_response() }
                        }),
                    )
                    .route(
                        "/keep",
                        any(move || {
                            let to = keep_to.clone();
                            async move {
                                (AxStatus::TEMPORARY_REDIRECT, [("location", to)]).into_response()
                            }
                        }),
                    )
                    .route(
                        "/same",
                        get(|| async {
                            (AxStatus::FOUND, [("location", "/here")]).into_response()
                        }),
                    )
                    .route("/here", get(recorder(same_seen, "same"))),
            )
            .await;
        let client = Client::builder()
            .sensitive_header("x-api-key")
            .build()
            .unwrap();
        let mut secret = reqwest::header::HeaderValue::from_static("s3cr3t");
        secret.set_sensitive(true);
        let req = |path: &str| {
            client
                .get(format!("{origin}{path}"))
                .bearer_auth("tok")
                .header("x-api-key", "k")
                .header("x-session", secret.clone())
                .header("cookie", "a=b")
                .header("traceparent", "t")
        };
        let resp = client.send(req("/start")).await.unwrap();
        assert_eq!(resp.status(), 200);
        assert!(resp.url().as_str().ends_with("/land"));
        for h in ["authorization", "x-api-key", "x-session", "cookie"] {
            assert!(!has(&seen, "other", h), "{h} sent cross-origin");
        }
        assert!(has(&seen, "other", "traceparent"));
        let resp = client
            .send(
                client
                    .post(format!("{origin}/keep"))
                    .body("client_secret=s"),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            307,
            "a body is not replayed to another origin"
        );
        client.send(req("/same")).await.unwrap();
        for h in ["authorization", "x-api-key", "x-session", "cookie"] {
            assert!(has(&seen, "same", h), "{h} kept on a same-origin hop");
        }
    }

    /// `(origin, other)`: `origin/start` answers 302 to `other/land`, and
    /// `origin/here` records what it received under `"same"`.
    async fn origin_and_other(seen: &Seen) -> (String, String) {
        let other = serve(Router::new().route("/land", get(recorder(seen.clone(), "other")))).await;
        let to = format!("{other}/land");
        let origin = serve(
            Router::new()
                .route(
                    "/start",
                    get(move || {
                        let to = to.clone();
                        async move { (AxStatus::FOUND, [("location", to)]).into_response() }
                    }),
                )
                .route("/here", get(recorder(seen.clone(), "same"))),
        )
        .await;
        (origin, other)
    }

    fn header_names(seen: &Seen, hop: &str) -> Vec<String> {
        let mut names: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(n, _)| n == hop)
            .flat_map(|(_, h)| h.iter().map(|(k, _)| k.clone()))
            .collect();
        names.sort();
        names.dedup();
        names
    }

    #[tokio::test]
    async fn a_cross_origin_redirect_keeps_only_standard_headers() {
        let seen: Seen = Arc::default();
        let (origin, _) = origin_and_other(&seen).await;
        let client = Client::new().unwrap();
        let resp = client
            .send(
                client
                    .get(format!("{origin}/start"))
                    .header("x-custom-token", "dummy-config")
                    .header("x-provider-key", "dummy-provider")
                    .header("accept", "application/json")
                    .header("if-none-match", "\"v1\"")
                    .header("prefer", "odata.maxpagesize=10")
                    .header("odata-version", "4.0")
                    .header("tracestate", "k=v"),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let names = header_names(&seen, "other");
        for kept in [
            "accept",
            "if-none-match",
            "odata-version",
            "prefer",
            "tracestate",
        ] {
            assert!(names.iter().any(|n| n == kept), "{kept} missing: {names:?}");
        }
        for dropped in ["x-custom-token", "x-provider-key"] {
            assert!(
                !names.iter().any(|n| n == dropped),
                "{dropped} sent: {names:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_redirect_to_a_credential_host_keeps_headers() {
        let seen: Seen = Arc::default();
        let (origin, other) = origin_and_other(&seen).await;
        let other_url = Url::parse(&other).unwrap();
        let authority = format!(
            "{}:{}",
            other_url.host_str().unwrap(),
            other_url.port().unwrap()
        );
        for entry in [authority.clone(), format!("http://{authority}/")] {
            seen.lock().unwrap().clear();
            let client = Client::builder()
                .credential_hosts(["not a host/", entry.as_str()])
                .sensitive_header("x-api-key")
                .build()
                .unwrap();
            let resp = client
                .send(
                    client
                        .get(format!("{origin}/start"))
                        .bearer_auth("dummy-token")
                        .header("x-api-key", "dummy-key")
                        .header("x-custom-token", "dummy-config"),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            for h in ["authorization", "x-api-key", "x-custom-token"] {
                assert!(has(&seen, "other", h), "{h} dropped for {entry}");
            }
        }
        seen.lock().unwrap().clear();
        let client = Client::builder()
            .credential_hosts([format!("https://{authority}")])
            .build()
            .unwrap();
        client
            .send(
                client
                    .get(format!("{origin}/start"))
                    .header("x-custom-token", "dummy-config"),
            )
            .await
            .unwrap();
        assert!(
            !has(&seen, "other", "x-custom-token"),
            "an entry for another scheme does not match"
        );
    }

    #[test]
    fn a_downgrade_redirect_to_a_credential_host_strips_headers() {
        let hosts: Vec<CredentialHost> = ["files.example.net", "*.blob.example.org"]
            .iter()
            .filter_map(|h| CredentialHost::parse(h))
            .collect();
        let u = |s: &str| Url::parse(s).unwrap();
        let from = u("https://api.example.com/x");
        assert!(keeps_headers(
            &hosts,
            &from,
            &u("https://files.example.net/f")
        ));
        assert!(!keeps_headers(
            &hosts,
            &from,
            &u("http://files.example.net/f")
        ));
        assert!(keeps_headers(
            &hosts,
            &from,
            &u("https://a.blob.example.org:8443/f")
        ));
        assert!(!keeps_headers(
            &hosts,
            &from,
            &u("http://a.blob.example.org/f")
        ));
        let mut headers = HeaderMap::new();
        headers.insert("x-custom-token", "dummy".parse().unwrap());
        headers.insert("accept", "application/json".parse().unwrap());
        let next = redirect_request(
            StatusCode::SEE_OTHER,
            Method::GET,
            &from,
            u("http://files.example.net/f"),
            headers,
            None,
            &[],
            keeps_headers(&hosts, &from, &u("http://files.example.net/f")),
        )
        .unwrap();
        assert!(next.headers().get("x-custom-token").is_none());
        assert_eq!(next.headers().get("accept").unwrap(), "application/json");
    }

    /// Collects the `dropped` field of every event, at every level.
    struct DroppedFields(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

    impl tracing::Subscriber for DroppedFields {
        fn register_callsite(
            &self,
            _: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::sometimes()
        }
        fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
            Some(tracing::level_filters::LevelFilter::TRACE)
        }
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Visit<'a>(&'a std::sync::Mutex<Vec<String>>);
            impl tracing::field::Visit for Visit<'_> {
                fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                    if f.name() == "dropped" {
                        self.0.lock().unwrap().push(format!("{v:?}"));
                    }
                }
            }
            event.record(&mut Visit(&self.0));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn a_cross_origin_hop_names_the_headers_it_dropped_when_debug_is_on() {
        let u = |s: &str| Url::parse(s).unwrap();
        let hop = || {
            let mut headers = HeaderMap::new();
            headers.insert("x-custom-token", "dummy".parse().unwrap());
            headers.insert("accept", "application/json".parse().unwrap());
            redirect_request(
                StatusCode::SEE_OTHER,
                Method::GET,
                &u("https://api.example.com/x"),
                u("https://other.example.net/y"),
                headers,
                None,
                &[],
                false,
            )
            .unwrap()
        };
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let next = tracing::subscriber::with_default(DroppedFields(seen.clone()), || {
            tracing::callsite::rebuild_interest_cache();
            hop()
        });
        assert!(next.headers().get("x-custom-token").is_none());
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(seen[0].contains("x-custom-token"), "{seen:?}");
        assert!(!seen[0].contains("accept"), "{seen:?}");
        assert!(hop().headers().get("x-custom-token").is_none());
    }

    #[test]
    fn credential_host_entries_parse_and_match() {
        let m = |entry: &str, url: &str| {
            CredentialHost::parse(entry)
                .unwrap_or_else(|| panic!("{entry} did not parse"))
                .matches(&Url::parse(url).unwrap())
        };
        assert!(m("Files.Example.NET", "https://files.example.net/x"));
        assert!(m("files.example.net", "http://files.example.net/x"));
        assert!(m("files.example.net", "https://files.example.net:8443/x"));
        assert!(m(
            "files.example.net:8443",
            "https://files.example.net:8443/x"
        ));
        assert!(!m("files.example.net:8443", "https://files.example.net/x"));
        assert!(m(
            "https://files.example.net:443",
            "https://files.example.net/x"
        ));
        assert!(!m(
            "https://files.example.net",
            "http://files.example.net/x"
        ));
        assert!(m("*.blob.example.org", "https://a.b.blob.example.org:9/x"));
        assert!(!m("*.blob.example.org", "https://blob.example.org/x"));
        assert!(!m("*.blob.example.org", "https://ablob.example.org/x"));
        assert!(!m(
            "https://*.blob.example.org",
            "http://a.blob.example.org/x"
        ));
        assert!(!m("files.example.net", "data:text/plain,hi"));
        for bad in [
            "",
            "  ",
            "files.example.net/path",
            "user@files.example.net",
            "*.",
            "*.example.org:443",
            "*.*.example.org",
            "files.example.net?x",
            "https://",
            "bad host",
            "files.example.net:",
            "files.example.net:x1",
            "files.example.net:99999",
            "://files.example.net",
            "::1",
        ] {
            assert!(CredentialHost::parse(bad).is_none(), "{bad:?} parsed");
        }
    }

    #[test]
    fn an_explicit_port_is_kept_and_matched_exactly() {
        let host = CredentialHost::parse("files.example.net:443").unwrap();
        let u = |s: &str| Url::parse(s).unwrap();
        assert!(host.matches(&u("https://files.example.net/x")));
        assert!(!host.matches(&u("http://files.example.net/x")));
        assert!(!host.matches(&u("https://files.example.net:8443/x")));
        let http = CredentialHost::parse("http://files.example.net:80").unwrap();
        assert!(http.matches(&u("http://files.example.net/x")));
        assert!(!http.matches(&u("http://files.example.net:8080/x")));
        let v6 = CredentialHost::parse("[::1]:8443").unwrap();
        assert!(v6.matches(&u("https://[::1]:8443/x")));
        assert!(!v6.matches(&u("https://[::1]/x")));
        assert!(
            CredentialHost::parse("[::1]")
                .unwrap()
                .matches(&u("http://[::1]:9/x"))
        );
        assert!(CredentialHost::parse("[::1]x").is_none());
        assert!(CredentialHost::parse("[::1").is_none());

        let hosts = [host];
        let from = u("https://api.example.com/x");
        assert!(keeps_credentials(
            &hosts,
            &from,
            &u("https://files.example.net/f")
        ));
        assert!(!keeps_credentials(
            &hosts,
            &from,
            &u("http://files.example.net/f")
        ));
        assert!(!keeps_credentials(
            &hosts,
            &from,
            &u("https://files.example.net:8443/f")
        ));
        assert!(keeps_credentials(
            &hosts,
            &from,
            &u("https://api.example.com:443/y")
        ));
        let client = Client::builder()
            .credential_hosts(["files.example.net:443"])
            .build()
            .unwrap();
        assert!(client.keeps_credentials(&from, &u("https://files.example.net/f")));
        assert!(!client.keeps_credentials(&from, &u("http://files.example.net/f")));
    }

    #[tokio::test]
    async fn default_headers_are_not_sent_across_origins() {
        let seen: Seen = Arc::default();
        let (origin, _) = origin_and_other(&seen).await;
        let mut defaults = HeaderMap::new();
        defaults.insert("x-default-key", "dummy-default".parse().unwrap());
        defaults.insert("accept", "text/plain".parse().unwrap());
        let mut later = HeaderMap::new();
        later.insert("accept", "application/json".parse().unwrap());
        let builder = || {
            Client::builder()
                .default_headers(defaults.clone())
                .default_headers(later.clone())
        };
        let client = builder().build().unwrap();
        client
            .send(client.get(format!("{origin}/here")))
            .await
            .unwrap();
        assert!(has(&seen, "same", "x-default-key"));
        client
            .send(client.get(format!("{origin}/start")))
            .await
            .unwrap();
        let names = header_names(&seen, "other");
        assert!(!names.iter().any(|n| n == "x-default-key"), "{names:?}");
        let accept = seen
            .lock()
            .unwrap()
            .iter()
            .find(|(n, _)| n == "other")
            .and_then(|(_, h)| {
                h.iter()
                    .find(|(k, _)| k == "accept")
                    .map(|(_, v)| v.clone())
            });
        assert_eq!(accept.as_deref(), Some("application/json"));

        seen.lock().unwrap().clear();
        client
            .send(
                client
                    .get(format!("{origin}/here"))
                    .header("x-default-key", "dummy-own"),
            )
            .await
            .unwrap();
        let own = seen.lock().unwrap()[0]
            .1
            .iter()
            .filter(|(k, _)| k == "x-default-key")
            .map(|(_, v)| v.clone())
            .collect::<Vec<_>>();
        assert_eq!(own, vec!["dummy-own".to_string()]);

        seen.lock().unwrap().clear();
        let plain = builder().build_reqwest().unwrap();
        plain.get(format!("{origin}/here")).send().await.unwrap();
        assert!(has(&seen, "same", "x-default-key"));
    }

    fn redirector(to: String) -> Router {
        Router::new()
            .route(
                "/go",
                get(move || {
                    let to = to.clone();
                    async move { (AxStatus::SEE_OTHER, [("location", to)]).into_response() }
                }),
            )
            .route("/land", get(|| async { "landed" }))
    }

    #[tokio::test]
    async fn a_redirect_into_instance_metadata_is_always_refused() {
        for target in [
            "http://169.254.169.254/latest/meta-data",
            "http://2852039166/latest",
            "http://[fe80::1]/x",
            "http://metadata.google.internal./x",
        ] {
            let base = serve(redirector(target.to_string())).await;
            let client = Client::new().unwrap();
            let err = client
                .send(client.get(format!("{base}/go")))
                .await
                .unwrap_err();
            assert!(
                matches!(&err, FaucetError::Config(m) if m.starts_with("redirect to") && m.contains("metadata")),
                "{target}: {err}"
            );
        }
    }

    /// A lookup that answers `meta.test` with the metadata address,
    /// `mixed.test` with it and loopback, and anything else with loopback.
    fn fake_lookup() -> Lookup {
        Arc::new(|host: String| {
            Box::pin(async move {
                let meta: std::net::SocketAddr = "169.254.169.254:0".parse().unwrap();
                let local: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
                Ok(match host.as_str() {
                    "meta.test" => vec![meta],
                    "mixed.test" => vec![meta, local],
                    "missing.test" => Vec::new(),
                    _ => vec![local],
                })
            })
        })
    }

    #[tokio::test]
    async fn a_name_resolving_to_instance_metadata_is_refused_at_connection_time() {
        let land = serve(Router::new().route("/land", get(|| async { "landed" }))).await;
        let port = land.rsplit(':').next().unwrap().to_string();
        let client = Client::builder().lookup(fake_lookup()).build().unwrap();

        let err = client
            .send(client.get(format!("http://meta.test:{port}/land")))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, FaucetError::Config(m) if m.starts_with("request to") && m.contains("link-local / metadata endpoint")),
            "{err}"
        );
        // A request sent straight through the inner client fails too.
        let raw = client
            .inner()
            .get(format!("http://meta.test:{port}/land"))
            .send()
            .await
            .unwrap_err();
        assert!(metadata_refusal(&raw).is_some());

        // Only the metadata address is dropped; the name still connects.
        let resp = client
            .send(client.get(format!("http://mixed.test:{port}/land")))
            .await
            .unwrap();
        assert_eq!(client.text(resp).await.unwrap(), "landed");

        // A redirect to such a name is refused the same way.
        let base = serve(redirector(format!("http://meta.test:{port}/land"))).await;
        let err = client
            .send(client.get(format!("{base}/go")))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, FaucetError::Config(m) if m.starts_with("redirect to") && m.contains("metadata endpoint")),
            "{err}"
        );

        // The scoped policy reaches the resolver, and an exact entry for the
        // name lets it resolve to the metadata address.
        let listed = Arc::new(ReferencePolicy::open().with_url_hosts(["meta.test", "127.0.0.1"]));
        let resolver = GuardedResolver {
            policy: None,
            captured: None,
            lookup: fake_lookup(),
        };
        let name = |h: &str| h.parse::<reqwest::dns::Name>().unwrap();
        let addrs: Vec<_> = with_reference_policy(listed.clone(), async {
            reqwest::dns::Resolve::resolve(&resolver, name("meta.test")).await
        })
        .await
        .unwrap()
        .collect();
        assert_eq!(addrs, vec!["169.254.169.254:0".parse().unwrap()]);
        let own = GuardedResolver {
            policy: Some(Arc::new(ReferencePolicy::open().with_url_hosts(["*"]))),
            captured: None,
            lookup: fake_lookup(),
        };
        assert!(
            reqwest::dns::Resolve::resolve(&own, name("meta.test"))
                .await
                .is_err()
        );
        let none: Vec<_> = reqwest::dns::Resolve::resolve(&own, name("missing.test"))
            .await
            .unwrap()
            .collect();
        assert!(none.is_empty());
        let system = GuardedResolver {
            policy: None,
            captured: None,
            lookup: system_lookup(),
        };
        let local: Vec<_> = reqwest::dns::Resolve::resolve(&system, name("localhost"))
            .await
            .unwrap()
            .collect();
        assert!(local.iter().all(|a| a.ip().is_loopback()), "{local:?}");
    }

    /// #1190: a client built under a scoped policy that refuses local hosts
    /// keeps refusing after the scope ends (a connection continued on another
    /// task), and a redirect hop into a loopback host is refused too.
    #[tokio::test]
    async fn a_client_built_under_a_local_hosts_policy_keeps_it_off_task() {
        let land = serve(Router::new().route("/land", get(|| async { "landed" }))).await;
        let port = land.rsplit(':').next().unwrap().to_string();
        let policy = Arc::new(ReferencePolicy::open().with_local_hosts_refused([]));
        let client = with_reference_policy(policy, async {
            Client::builder().lookup(fake_lookup()).build().unwrap()
        })
        .await;
        // Outside any scope: the fake resolver answers 127.0.0.1.
        let err = client
            .send(client.get(format!("http://name.test:{port}/land")))
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("private-network"), "{err}");
        // A client built with no scope and no policy still reaches it.
        let plain = Client::builder().lookup(fake_lookup()).build().unwrap();
        let ok = plain
            .send(plain.get(format!("http://name.test:{port}/land")))
            .await
            .unwrap();
        assert!(ok.status().is_success());
    }

    /// PR #1194 review (D-7): a client built under a weaker scope and used
    /// under a stricter one is held to the stricter; off any scope the build
    /// scope still applies.
    #[tokio::test]
    async fn a_reused_client_is_held_to_the_stricter_live_scope() {
        let land = serve(Router::new().route("/land", get(|| async { "landed" }))).await;
        let port = land.rsplit(':').next().unwrap().to_string();
        let weak = Arc::new(ReferencePolicy::open());
        let strict = Arc::new(ReferencePolicy::open().with_local_hosts_refused([]));
        let client = with_reference_policy(weak, async {
            Client::builder().lookup(fake_lookup()).build().unwrap()
        })
        .await;
        // Off any scope the weak build scope applies: the local host connects.
        let ok = client
            .send(client.get(format!("http://name.test:{port}/land")))
            .await
            .unwrap();
        assert!(ok.status().is_success());
        // Reused under the stricter scope: refused.
        let err = with_reference_policy(strict, async {
            client
                .send(client.get(format!("http://name.test:{port}/land")))
                .await
        })
        .await
        .unwrap_err();
        assert!(format!("{err}").contains("private-network"), "{err}");
    }

    /// A request that completed under the weaker scope leaves a pooled
    /// connection; the stricter live scope still screens the next request
    /// before it is sent, and a redirect hop gets the same treatment.
    #[tokio::test]
    async fn a_pooled_connection_does_not_skip_the_stricter_live_scope() {
        let land = serve(Router::new().route("/land", get(|| async { "landed" }))).await;
        let port = land.rsplit(':').next().unwrap().to_string();
        let weak = Arc::new(ReferencePolicy::open());
        let strict = Arc::new(ReferencePolicy::open().with_local_hosts_refused([]));
        let client = with_reference_policy(weak, async {
            Client::builder().lookup(fake_lookup()).build().unwrap()
        })
        .await;
        for _ in 0..2 {
            let ok = client
                .send(client.get(format!("http://name.test:{port}/land")))
                .await
                .unwrap();
            assert!(ok.status().is_success());
            assert_eq!(ok.text().await.unwrap(), "landed");
        }
        let err = with_reference_policy(strict, async {
            client
                .send(client.get(format!("http://name.test:{port}/land")))
                .await
        })
        .await
        .unwrap_err();
        assert!(format!("{err}").contains("private-network"), "{err}");
    }

    /// PR #1194 round 2 (R2P2): the pre-check of a host is reused for a few
    /// seconds, per policy, only when it allowed the host; a refusal is looked
    /// up again every time, a different policy never reuses another's answer,
    /// the cache is bounded, and a resolver that never answers is refused.
    #[tokio::test(start_paused = true)]
    async fn the_precheck_is_cached_per_policy_and_only_when_allowed() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let count = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&count);
        let lookup: Lookup = Arc::new(move |host: String| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let public: std::net::SocketAddr = "93.184.216.34:0".parse().unwrap();
                let meta: std::net::SocketAddr = "169.254.169.254:0".parse().unwrap();
                match host.as_str() {
                    "meta.test" => Ok(vec![meta]),
                    "hang.test" => std::future::pending().await,
                    _ => Ok(vec![public]),
                }
            })
        });
        let cache = PrecheckCache::default();
        let policy = Arc::new(ReferencePolicy::open().with_local_hosts_refused([]));
        let url = |h: &str| Url::parse(&format!("http://{h}/x")).unwrap();
        for _ in 0..3 {
            screen_through_proxy(&lookup, &cache, &policy, &url("ok.test"), 0)
                .await
                .unwrap();
        }
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "one lookup serves three checks"
        );
        for _ in 0..2 {
            assert!(
                screen_through_proxy(&lookup, &cache, &policy, &url("meta.test"), 0)
                    .await
                    .is_err()
            );
        }
        assert_eq!(count.load(Ordering::SeqCst), 3, "a refusal is never cached");
        let other = Arc::new(ReferencePolicy::open().with_local_hosts_refused([]));
        screen_through_proxy(&lookup, &cache, &other, &url("ok.test"), 0)
            .await
            .unwrap();
        assert_eq!(
            count.load(Ordering::SeqCst),
            4,
            "another policy looks up again"
        );
        tokio::time::advance(PRECHECK_TTL + Duration::from_millis(1)).await;
        screen_through_proxy(&lookup, &cache, &policy, &url("ok.test"), 0)
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 5, "an answer expires");
        for i in 0..PRECHECK_CAP + 50 {
            screen_through_proxy(&lookup, &cache, &policy, &url(&format!("h{i}.test")), 0)
                .await
                .unwrap();
        }
        assert!(cache.entries.lock().unwrap().len() <= PRECHECK_CAP);
        let err = screen_through_proxy(&lookup, &cache, &policy, &url("hang.test"), 0)
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("took too long"), "{err}");
    }

    /// PR #1194 round 3 (R3-9): a resolver error fails closed under a policy
    /// that refuses private hosts (as a timeout does) and open without one.
    #[tokio::test]
    async fn a_resolver_error_fails_closed_under_a_private_host_refusal() {
        let lookup: Lookup = Arc::new(|_host: String| {
            Box::pin(async {
                Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "no such host",
                ))
            })
        });
        let cache = PrecheckCache::default();
        let url = Url::parse("http://gone.test/x").unwrap();
        let refusing = Arc::new(ReferencePolicy::open().with_local_hosts_refused([]));
        let err = screen_through_proxy(&lookup, &cache, &refusing, &url, 0)
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("could not be resolved"), "{err}");
        let open = Arc::new(ReferencePolicy::open());
        screen_through_proxy(&lookup, &cache, &open, &url, 0)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn under_a_policy_a_proxied_name_is_resolved_and_screened_first() {
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&hits);
        let proxy = serve(Router::new().fallback(move || {
            let counted = Arc::clone(&counted);
            async move {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                "proxied"
            }
        }))
        .await;
        let lookup: Lookup = Arc::new(|host: String| {
            let inner = fake_lookup();
            Box::pin(async move {
                if host == "nodns.test" {
                    return Err(std::io::Error::other("no such host"));
                }
                inner(host).await
            })
        });
        let build = |policy: ReferencePolicy| {
            Client::builder()
                .lookup(lookup.clone())
                .proxy(&proxy)
                .reference_policy(Arc::new(policy))
                .build()
                .unwrap()
        };
        let client = build(ReferencePolicy::open().with_url_hosts(["*"]));
        for host in ["meta.test", "mixed.test"] {
            let err = client
                .send(client.get(format!("http://{host}/x")))
                .await
                .unwrap_err();
            assert!(
                matches!(&err, FaucetError::Config(m) if m.contains("metadata endpoint")),
                "{host}: {err}"
            );
        }
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        for host in ["ok.test", "nodns.test"] {
            let resp = client
                .send(client.get(format!("http://{host}/x")))
                .await
                .unwrap();
            assert_eq!(client.text(resp).await.unwrap(), "proxied", "{host}");
        }
        let listed = build(ReferencePolicy::open().with_url_hosts(["meta.test"]));
        let resp = listed.send(listed.get("http://meta.test/x")).await.unwrap();
        assert_eq!(listed.text(resp).await.unwrap(), "proxied");
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_spawned_task_inherits_the_scoped_policy_only_when_asked() {
        let policy = Arc::new(ReferencePolicy::deny_all());
        let (inherited, plain) = with_reference_policy(policy, async {
            let inherited = tokio::spawn(inherit_reference_policy(async {
                current_reference_policy().is_some()
            }));
            let plain = tokio::spawn(async { current_reference_policy().is_some() });
            (inherited.await.unwrap(), plain.await.unwrap())
        })
        .await;
        assert!(inherited);
        assert!(!plain);
        assert!(!inherit_reference_policy(async { current_reference_policy().is_some() }).await);
    }

    #[tokio::test]
    async fn a_policy_checks_the_first_request_and_every_redirect_hop() {
        let land = serve(Router::new().route("/land", get(|| async { "landed" }))).await;
        let port = land.rsplit(':').next().unwrap().to_string();
        let to_localhost = format!("http://localhost:{port}/land");
        let base = serve(redirector(to_localhost.clone())).await;
        let policy = Arc::new(ReferencePolicy::open().with_url_hosts(["127.0.0.1"]));
        let client = Client::builder()
            .reference_policy(policy.clone())
            .build()
            .unwrap();
        let err = client
            .send(client.get(format!("{base}/go")))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, FaucetError::Config(m) if m.contains("host `localhost` not in the allow-list")),
            "{err}"
        );
        let err = client.send(client.get(&to_localhost)).await.unwrap_err();
        assert!(
            matches!(&err, FaucetError::Config(m) if m.starts_with("request to")),
            "{err}"
        );
        let allowed = serve(redirector(format!("{land}/land"))).await;
        let resp = client
            .send(client.get(format!("{allowed}/go")))
            .await
            .unwrap();
        assert_eq!(client.text(resp).await.unwrap(), "landed");

        let plain = Client::new().unwrap();
        let scoped = with_reference_policy(policy.clone(), async {
            assert!(current_reference_policy().is_some());
            plain.send(plain.get(format!("{base}/go"))).await
        })
        .await;
        assert!(scoped.is_err());
        assert!(current_reference_policy().is_none());
        let resp = plain.send(plain.get(format!("{base}/go"))).await.unwrap();
        assert_eq!(resp.status(), 200);
        let meta = Arc::new(ReferencePolicy::open().with_url_hosts(["169.254.169.254"]));
        assert!(
            guard_target(
                Some(&meta),
                &Url::parse("http://169.254.169.254/").unwrap(),
                1
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn wrapped_redirects_count_same_and_cross_origin_hops_together() {
        let end = serve(
            Router::new()
                .route(
                    "/next/first",
                    any(|| async { (AxStatus::FOUND, [("location", "last")]) }),
                )
                .route("/next/last", any(|| async { "done" })),
        )
        .await;
        let next = format!("{end}/next/first");
        let start = serve(
            Router::new()
                .route(
                    "/start",
                    any(|| async { (AxStatus::FOUND, [("location", "/second")]) }),
                )
                .route(
                    "/second",
                    any(move || async move { (AxStatus::FOUND, [("location", next)]) }),
                ),
        )
        .await;
        let url = format!("{start}/start");
        let limited = Client::builder().max_redirects(2).build().unwrap();
        let err = limited.send(limited.get(&url)).await.unwrap_err();
        assert!(
            matches!(err, FaucetError::HttpStatus { status: 302, body, .. } if body.contains("more than 2"))
        );
        let complete = Client::builder().max_redirects(3).build().unwrap();
        assert_eq!(
            complete
                .send(complete.get(&url))
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
            "done"
        );
        let raw = limited.inner().get(&url).send().await.unwrap();
        assert_eq!(raw.url().path(), "/second");
        assert_eq!(raw.status(), StatusCode::FOUND);
    }

    #[tokio::test]
    async fn redirects_rewrite_methods_and_respect_the_limit() {
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let s = seen.clone();
        let base = serve(
            Router::new()
                .route(
                    "/see-other",
                    any(|| async {
                        (AxStatus::SEE_OTHER, [("location", "/sink")]).into_response()
                    }),
                )
                .route(
                    "/temp",
                    any(|| async {
                        (AxStatus::TEMPORARY_REDIRECT, [("location", "/sink")]).into_response()
                    }),
                )
                .route(
                    "/loop",
                    any(|| async { (AxStatus::FOUND, [("location", "/loop")]).into_response() }),
                )
                .route(
                    "/nowhere",
                    any(|| async { AxStatus::MOVED_PERMANENTLY.into_response() }),
                )
                .route(
                    "/sink",
                    any(move |m: axum::http::Method, body: String| {
                        s.lock().unwrap().push(format!("{m} {body}"));
                        async { "done" }
                    }),
                ),
        )
        .await;
        let client = Client::builder().max_redirects(3).build().unwrap();
        client
            .send(client.post(format!("{base}/see-other")).body("payload"))
            .await
            .unwrap();
        client
            .send(client.post(format!("{base}/temp")).body("payload"))
            .await
            .unwrap();
        assert_eq!(*seen.lock().unwrap(), vec!["GET ", "POST payload"]);
        let err = client
            .send(client.get(format!("{base}/loop")))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, FaucetError::HttpStatus { status: 302, body, .. } if body.contains("too many")),
            "{err:?}"
        );
        let resp = client
            .send(client.get(format!("{base}/nowhere")))
            .await
            .unwrap();
        assert_eq!(resp.status(), 301, "no Location: returned as is");
        let none = Client::builder().max_redirects(0).build().unwrap();
        let resp = none.send(none.get(format!("{base}/loop"))).await.unwrap();
        assert_eq!(resp.status(), 302);
        let stream = reqwest::Body::wrap("x".to_string());
        let resp = client
            .send(client.post(format!("{base}/temp")).body(stream))
            .await
            .unwrap();
        assert_eq!(resp.status(), 307, "a streamed body cannot be replayed");
        let resp = client
            .send(client.head(format!("{base}/see-other")))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    #[tokio::test]
    async fn reads_are_bounded() {
        let base = serve(
            Router::new()
                .route("/big", get(|| async { "0123456789" }))
                .route(
                    "/chunked",
                    get(|| async {
                        axum::body::Body::from_stream(futures::stream::iter(vec![
                            Ok::<_, std::io::Error>("01234"),
                            Ok("56789"),
                        ]))
                    }),
                )
                .route("/json", get(|| async { r#"{"a":1}"# }))
                .route("/latin", get(|| async { vec![0xffu8, b'a'] })),
        )
        .await;
        let small = Client::builder()
            .max_response_bytes(Some(4))
            .build()
            .unwrap();
        for path in ["/big", "/chunked"] {
            let resp = small
                .send(small.get(format!("{base}{path}")))
                .await
                .unwrap();
            let err = small.bytes(resp).await.unwrap_err();
            let FaucetError::Custom(inner) = &err else {
                panic!("{err:?}")
            };
            let tl = inner.downcast_ref::<ResponseTooLarge>().unwrap();
            assert_eq!(tl.limit, 4);
            assert!(tl.to_string().contains("4-byte limit"));
        }
        let client = Client::new().unwrap();
        assert_eq!(
            client.max_response_bytes(),
            Some(DEFAULT_MAX_RESPONSE_BYTES)
        );
        let resp = client
            .send(client.get(format!("{base}/json")))
            .await
            .unwrap();
        let v: serde_json::Value = client.json(resp).await.unwrap();
        assert_eq!(v["a"], 1);
        let resp = client
            .send(client.get(format!("{base}/latin")))
            .await
            .unwrap();
        assert_eq!(client.text(resp).await.unwrap(), "\u{fffd}a");
        let unbounded = Client::builder().max_response_bytes(None).build().unwrap();
        let resp = unbounded
            .send(unbounded.get(format!("{base}/chunked")))
            .await
            .unwrap();
        assert_eq!(unbounded.text(resp).await.unwrap(), "0123456789");
    }

    #[tokio::test]
    async fn execute_retries_and_classifies_statuses() {
        let hits = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let h = hits.clone();
        let base = serve(
            Router::new()
                .route(
                    "/flaky",
                    get(move || {
                        let n = h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        async move {
                            if n == 0 {
                                AxStatus::BAD_GATEWAY.into_response()
                            } else {
                                "fine".into_response()
                            }
                        }
                    }),
                )
                .route(
                    "/limited",
                    get(|| async {
                        (AxStatus::TOO_MANY_REQUESTS, [("retry-after", "3")]).into_response()
                    }),
                )
                .route(
                    "/missing",
                    get(|| async { (AxStatus::NOT_FOUND, "nope").into_response() }),
                ),
        )
        .await;
        let client = Client::new().unwrap();
        let ctx = CallContext::new().with_retry(RetryPolicy {
            max_attempts: 3,
            backoff: BackoffKind::None,
            jitter: false,
            ..RetryPolicy::default()
        });
        let resp = client
            .execute(&ctx, "get", || client.get(format!("{base}/flaky")))
            .await
            .unwrap();
        assert_eq!(client.text(resp).await.unwrap(), "fine");
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
        let err = client
            .execute(&CallContext::new(), "get", || {
                client.get(format!("{base}/limited"))
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, FaucetError::RateLimited(d) if d == Duration::from_secs(3)),
            "{err:?}"
        );
        let err = client
            .execute(&ctx, "get", || {
                client.get(format!("http://u:pw@{}/missing", &base[7..]))
            })
            .await
            .unwrap_err();
        match err {
            FaucetError::HttpStatus { status, url, body } => {
                assert_eq!(status, 404);
                assert!(!url.contains("pw"), "{url}");
                assert_eq!(body, "nope");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_proxy_can_apply_only_when_configured_or_in_the_environment() {
        let none = |_: &str| None;
        let set = |name: &str| (name == "HTTPS_PROXY").then(|| "http://p:1".to_string());
        assert_eq!(
            proxy_possible(false, none),
            cfg!(any(target_os = "macos", windows))
        );
        assert!(proxy_possible(true, none));
        assert!(proxy_possible(false, set));
        let lower = |name: &str| (name == "all_proxy").then(|| "socks5://p:1".to_string());
        assert!(proxy_possible(false, lower));
    }

    #[test]
    fn a_proxy_after_no_proxy_is_screened_again() {
        let direct = |b: ClientBuilder| b.direct_only;
        assert!(direct(Client::builder().no_proxy()));
        assert!(!direct(Client::builder()));
        assert!(!direct(
            Client::builder()
                .no_proxy()
                .proxy("http://proxy.example:3128")
        ));
        assert!(!direct(Client::builder().no_proxy().configure(|b| b)));
        assert!(!direct(
            Client::builder().no_proxy().try_configure(Ok).unwrap()
        ));
        assert!(direct(Client::builder().configure(|b| b).no_proxy()));
    }

    #[tokio::test]
    async fn transport_errors_keep_their_class() {
        let client = Client::builder()
            .timeout(Duration::from_millis(50))
            .connect_timeout(Duration::from_millis(50))
            .read_timeout(Duration::from_millis(50))
            .user_agent("faucet-test")
            .default_headers(HeaderMap::new())
            .no_proxy()
            .configure(|b| b.pool_max_idle_per_host(1))
            .try_configure(Ok)
            .unwrap()
            .build()
            .unwrap();
        let base = serve(Router::new().route(
            "/slow",
            get(|| async {
                #[allow(clippy::disallowed_methods)]
                tokio::time::sleep(Duration::from_secs(5)).await;
                "late"
            }),
        ))
        .await;
        let err = client
            .send(client.get(format!("{base}/slow")))
            .await
            .unwrap_err();
        assert_eq!(
            crate::resilience::classify(&err),
            Some(crate::RetryClass::Timeout),
            "{err:?}"
        );
        let err = client
            .send(client.get("http://127.0.0.1:1/"))
            .await
            .unwrap_err();
        assert!(crate::resilience::classify(&err).is_some(), "{err:?}");
        let err = client.send(client.get("not a url")).await.unwrap_err();
        assert!(matches!(err, FaucetError::Http(_)));
        for m in [client.put("http://h/"), client.delete("http://h/")] {
            assert!(m.build().is_ok());
        }
        assert!(client.request(Method::PATCH, "http://h/").build().is_ok());
        assert!(format!("{client:?}").contains("Client"));
        assert!(format!("{:?}", Client::builder()).contains("ClientBuilder"));
        assert!(format!("{:?}", ClientBuilder::default()).contains("max_redirects"));
        let _ = client.inner();
    }

    #[test]
    fn invalid_builder_input_fails_build() {
        assert!(matches!(
            Client::builder().proxy("::not a url::").build(),
            Err(FaucetError::Config(_))
        ));
        assert!(matches!(
            Client::builder().sensitive_header("bad header").build(),
            Err(FaucetError::Config(_))
        ));
        assert!(
            Client::builder()
                .proxy("http://proxy.local:3128")
                .build()
                .is_ok()
        );
        assert!(Client::builder().build_reqwest().is_ok());
        assert!(
            Client::builder()
                .sensitive_header("bad header")
                .build_reqwest()
                .is_err()
        );
        assert!(
            Client::builder()
                .try_configure(|_| Err(FaucetError::Config("no".into())))
                .is_err()
        );
    }

    #[test]
    fn origins_compare_scheme_host_and_port() {
        let u = |s: &str| Url::parse(s).unwrap();
        assert!(!is_cross_origin(&u("https://a/x"), &u("https://a:443/y")));
        assert!(is_cross_origin(&u("https://a/x"), &u("http://a/x")));
        assert!(is_cross_origin(&u("https://a/x"), &u("https://b/x")));
        assert!(is_cross_origin(&u("https://a/x"), &u("https://a:8443/x")));
    }

    #[tokio::test]
    async fn call_returns_any_status_and_resends_only_replayable_bodies() {
        let hits = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let h = hits.clone();
        let base = serve(Router::new().route(
            "/x",
            any(move || {
                h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async { AxStatus::BAD_GATEWAY.into_response() }
            }),
        ))
        .await;
        let client = Client::new().unwrap();
        let resp = client
            .call(&CallContext::new(), "get", client.get(format!("{base}/x")))
            .await
            .unwrap();
        assert_eq!(resp.status(), 502, "statuses are the caller's to classify");
        let ctx = CallContext::new().with_retry(RetryPolicy {
            max_attempts: 3,
            backoff: BackoffKind::None,
            jitter: false,
            ..RetryPolicy::default()
        });
        let resp = client
            .call(&ctx, "get", client.get(format!("{base}/x")))
            .await
            .unwrap();
        assert_eq!(resp.status(), 502, "a status is not retried here");
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
        let refused = Client::new().unwrap();
        let err = refused
            .call(
                &ctx,
                "post",
                refused
                    .post("http://127.0.0.1:1/x")
                    .body(reqwest::Body::wrap("s".to_string())),
            )
            .await
            .unwrap_err();
        // The one attempt's own failure is the error (CORE-IO-L15), not a
        // synthetic "cannot be sent again" that hid it.
        assert!(matches!(err, FaucetError::Http(_)), "{err:?}");
        let err = refused
            .call(&ctx, "get", refused.get("http://127.0.0.1:1/x"))
            .await
            .unwrap_err();
        assert!(matches!(err, FaucetError::Http(_)), "{err:?}");
        assert!(
            refused
                .call(&ctx, "get", refused.get("not a url"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn status_error_without_a_failure_status() {
        let base = serve(Router::new().route("/ok", get(|| async { "fine" }))).await;
        let client = Client::new().unwrap();
        let resp = client.send(client.get(format!("{base}/ok"))).await.unwrap();
        assert!(matches!(
            status_error(resp).await,
            FaucetError::HttpStatus { status: 200, .. }
        ));
    }

    #[test]
    fn tls_hook_reports_bad_material_at_build() {
        use crate::tls::{ClientPem, LoadedTls};
        let no_cert = LoadedTls {
            ca_pem: Some(
                b"-----BEGIN PRIVATE KEY-----\nAA==\n-----END PRIVATE KEY-----\n".to_vec(),
            ),
            ..Default::default()
        };
        let e = ClientBuilder::new()
            .tls(&no_cert)
            .build()
            .unwrap_err()
            .to_string();
        assert!(e.contains("holds no certificate"), "{e}");
        let bad_ca = LoadedTls {
            ca_pem: Some(b"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n".to_vec()),
            ..Default::default()
        };
        let e = ClientBuilder::new()
            .tls(&bad_ca)
            .build()
            .unwrap_err()
            .to_string();
        assert!(e.contains("tls:"), "{e}");
        let bad_id = LoadedTls {
            client: Some(ClientPem {
                cert: b"junk".to_vec(),
                key: b"junk".to_vec(),
            }),
            ..Default::default()
        };
        let e = ClientBuilder::new()
            .tls(&bad_id)
            .tls(&LoadedTls::default())
            .build()
            .unwrap_err()
            .to_string();
        assert!(e.contains("invalid client certificate"), "{e}");
        let insecure = LoadedTls {
            insecure_skip_verify: true,
            ..Default::default()
        };
        assert!(ClientBuilder::new().tls(&insecure).build().is_ok());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn large_json_bodies_decode_off_the_worker_to_the_same_value() {
        let big: Vec<serde_json::Value> = (0..40_000)
            .map(|i| serde_json::json!({"id": i, "n": 12345678901234567890123u128.to_string(), "f": 1.5}))
            .collect();
        let big_text = format!(
            "{{\"rows\":{},\"wide\":123456789012345678901234567890}}",
            serde_json::to_string(&big).unwrap()
        );
        assert!(big_text.len() > BLOCKING_DECODE_BYTES);
        let served = big_text.clone();
        let base = serve(
            Router::new()
                .route(
                    "/big",
                    get(move || {
                        let body = served.clone();
                        async move { body }
                    }),
                )
                .route("/small", get(|| async { r#"{"a":[1,2]}"# }))
                .route(
                    "/bad",
                    get(|| async { "{".repeat(BLOCKING_DECODE_BYTES + 1) }),
                ),
        )
        .await;
        let client = Client::new().unwrap();
        let get_resp = |path: &'static str| {
            let client = client.clone();
            let url = format!("{base}{path}");
            async move { client.send(client.get(url)).await.unwrap() }
        };

        let value = client.json_value(get_resp("/big").await).await.unwrap();
        assert_eq!(
            value,
            crate::fidelity::from_slice(big_text.as_bytes()).unwrap()
        );
        assert_eq!(value["wide"], "123456789012345678901234567890");

        let typed: serde_json::Value = read_json_limited(get_resp("/big").await, None)
            .await
            .unwrap();
        assert_eq!(
            typed,
            serde_json::from_slice::<serde_json::Value>(big_text.as_bytes()).unwrap()
        );
        let small: serde_json::Value = read_json_limited(get_resp("/small").await, Some(64))
            .await
            .unwrap();
        assert_eq!(small, serde_json::json!({"a": [1, 2]}));

        let err = read_json_limited::<serde_json::Value>(get_resp("/big").await, Some(1024))
            .await
            .unwrap_err();
        let limit = match &err {
            FaucetError::Custom(inner) => inner.downcast_ref::<ResponseTooLarge>().map(|t| t.limit),
            _ => None,
        };
        assert_eq!(limit, Some(1024), "{err:?}");

        for bad in [
            read_json_limited::<serde_json::Value>(get_resp("/bad").await, None).await,
            decode_json::<serde_json::Value>(b"{".to_vec()).await,
            client.json_value(get_resp("/bad").await).await,
        ] {
            assert!(matches!(bad, Err(FaucetError::Json(_))), "{bad:?}");
        }
    }

    #[tokio::test]
    async fn an_error_body_is_read_only_up_to_the_cap() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = s.read(&mut buf).await;
            let head = "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 8000000\r\n\r\n";
            let _ = s.write_all(head.as_bytes()).await;
            let block = vec![b'a'; 64 * 1024];
            for _ in 0..100 {
                // The client stops reading at the cap; a write error ends this.
                if s.write_all(&block).await.is_err() {
                    break;
                }
            }
        });
        let resp = reqwest::get(format!("http://{addr}/")).await.unwrap();
        let text = bounded_error_text(resp, 2048).await;
        assert_eq!(text.len(), 2048);
        assert!(text.bytes().all(|b| b == b'a'));
        server.abort();
    }

    /// `POST /go` answers `status` with `Location: to`; `/final` records what
    /// arrives (method + body).
    fn post_redirector(status: AxStatus, to: String, hits: Arc<Mutex<Vec<String>>>) -> Router {
        let h = hits.clone();
        Router::new()
            .route(
                "/go",
                any(move || {
                    let to = to.clone();
                    async move { (status, [("location", to)]).into_response() }
                }),
            )
            .route(
                "/final",
                any(move |m: axum::http::Method, body: String| {
                    let h = h.clone();
                    async move {
                        h.lock().unwrap().push(format!("{m} {body}"));
                        "ok"
                    }
                }),
            )
    }

    #[tokio::test]
    async fn a_write_client_refuses_a_redirect_that_drops_the_body() {
        for status in [
            AxStatus::MOVED_PERMANENTLY,
            AxStatus::FOUND,
            AxStatus::SEE_OTHER,
        ] {
            let hits = Arc::new(Mutex::new(Vec::new()));
            let base = serve(post_redirector(status, "/final".into(), hits.clone())).await;
            let client = Client::builder()
                .refuse_method_changing_redirects(true)
                .build()
                .unwrap();
            let err = client
                .send(client.post(format!("{base}/go")).body("rows"))
                .await
                .unwrap_err();
            match &err {
                FaucetError::HttpStatus {
                    status: s, body, ..
                } => {
                    assert_eq!(*s, status.as_u16());
                    assert!(body.contains("was not delivered"), "{body}");
                    assert!(body.contains("127.0.0.1"), "{body}");
                }
                other => panic!("{other:?}"),
            }
            assert!(!err.is_retriable(), "{err}");
            assert!(
                hits.lock().unwrap().is_empty(),
                "/final must not be fetched"
            );
        }
    }

    #[tokio::test]
    async fn a_write_client_still_replays_a_same_origin_307_and_308() {
        for status in [AxStatus::TEMPORARY_REDIRECT, AxStatus::PERMANENT_REDIRECT] {
            let hits = Arc::new(Mutex::new(Vec::new()));
            let base = serve(post_redirector(status, "/final".into(), hits.clone())).await;
            let client = Client::builder()
                .refuse_method_changing_redirects(true)
                .build()
                .unwrap();
            let resp = client
                .send(client.post(format!("{base}/go")).body("rows"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            assert_eq!(*hits.lock().unwrap(), vec!["POST rows".to_string()]);
        }
    }

    #[tokio::test]
    async fn a_write_client_refuses_a_307_to_another_origin_and_a_missing_location() {
        let hits = Arc::new(Mutex::new(Vec::new()));
        let other = serve(post_redirector(AxStatus::OK, String::new(), hits.clone())).await;
        let base = serve(post_redirector(
            AxStatus::TEMPORARY_REDIRECT,
            format!("{other}/final"),
            hits.clone(),
        ))
        .await;
        let client = Client::builder()
            .refuse_method_changing_redirects(true)
            .build()
            .unwrap();
        let err = client
            .send(client.post(format!("{base}/go")).body("rows"))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, FaucetError::HttpStatus { status: 307, body, .. } if body.contains("not delivered")),
            "{err:?}"
        );
        assert!(hits.lock().unwrap().is_empty());

        let router = Router::new().route("/go", any(|| async { AxStatus::FOUND.into_response() }));
        let base = serve(router).await;
        let err = client
            .send(client.post(format!("{base}/go")).body("rows"))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, FaucetError::HttpStatus { status: 302, body, .. } if body.contains("no usable Location")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn reads_and_default_clients_are_unchanged_by_the_write_policy() {
        let hits = Arc::new(Mutex::new(Vec::new()));
        let base = serve(post_redirector(
            AxStatus::FOUND,
            "/final".into(),
            hits.clone(),
        ))
        .await;
        // Off by default: a POST answered 302 is followed as a GET.
        let plain = Client::new().unwrap();
        let resp = plain
            .send(plain.post(format!("{base}/go")).body("rows"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(*hits.lock().unwrap(), vec!["GET ".to_string()]);
        // On, a GET is still followed.
        hits.lock().unwrap().clear();
        let writer = Client::builder()
            .refuse_method_changing_redirects(true)
            .build()
            .unwrap();
        let resp = writer.send(writer.get(format!("{base}/go"))).await.unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(hits.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_plain_reqwest_write_answered_from_another_url_is_refused() {
        let hits = Arc::new(Mutex::new(Vec::new()));
        let base = serve(post_redirector(
            AxStatus::FOUND,
            "/final".into(),
            hits.clone(),
        ))
        .await;
        let raw = Client::builder().build_reqwest().unwrap();
        let sent = format!("{base}/go");
        let resp = raw.post(&sent).body("rows").send().await.unwrap();
        let err = refuse_followed_redirect(&sent, &resp).unwrap_err();
        assert!(!err.is_retriable());
        assert!(
            err.to_string().contains("not counted as delivered"),
            "{err}"
        );
        // An answer from the URL it was sent to passes.
        let direct = format!("{base}/final");
        let resp = raw.post(&direct).body("rows").send().await.unwrap();
        assert!(refuse_followed_redirect(&direct, &resp).is_ok());
        assert!(refuse_followed_redirect("not a url", &resp).is_ok());
    }
}

#[cfg(test)]
mod credential_host_reason_tests {
    use super::*;

    #[test]
    fn check_says_why_and_parse_agrees() {
        for (entry, why) in [
            ("a.b/v1", "path"),
            ("*.a.b:8443", "port"),
            ("https://", "no host"),
            ("://a.b", "scheme"),
        ] {
            let err = CredentialHost::check(entry).err().unwrap_or_default();
            assert!(err.contains(why), "{entry}: {err}");
            assert!(CredentialHost::parse(entry).is_none());
        }
        assert!(CredentialHost::check("*.a.b").is_ok());
        assert!(validate_credential_hosts(["a.b", "*.c.d"]).is_ok());
        assert!(validate_credential_hosts(["a.b/x"]).is_err());
        let shown = validate_credential_hosts(["user:s3cret@host.example/p"])
            .unwrap_err()
            .to_string();
        assert!(
            !shown.contains("s3cret") && !shown.contains("user:"),
            "{shown}"
        );
    }
}
