//! The main REST stream executor.

use crate::auth::Auth;
use crate::auth::oauth2::TokenCache;
use crate::auth::token_endpoint::TokenEndpointCache;
use crate::config::{RestStreamConfig, TlsClientConfig};
use crate::extract;
use crate::pagination::{PaginationState, PaginationStyle};
use async_trait::async_trait;
use faucet_core::replication::{
    BindTarget, OnMissingKey, PassEnd, ReplicationKey, ReplicationMethod, ResumeRules, Truncation,
    bookmark_after_pass, max_replication_value_path, max_value,
};
use faucet_core::schema;
use faucet_core::{AuthSpec, Credential, CredentialPlacement, FaucetError, SharedAuthProvider};

/// faucet-auth's `FLOW_SESSION_KEY`: the captured key naming a flow session.
const FLOW_SESSION_KEY: &str = "__session__";
use faucet_core::driver::{DriverSource, SourceDriver};
use faucet_core::http::Client;
use faucet_core::io::{CallContext, CallSlot};
use futures_core::Stream;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;

tokio::task_local! {
    /// Consecutive `retry_on_response` matches of the backend call being polled.
    static MATCHER_HITS: std::cell::Cell<u32>;
}

/// Run one backend call (all its attempts) with its own `retry_on_response`
/// match counter. A task-local scope follows the future, so two calls polled
/// concurrently in one task still count separately.
fn with_matcher_scope<F: std::future::Future>(
    fut: F,
) -> impl std::future::Future<Output = F::Output> {
    MATCHER_HITS.scope(std::cell::Cell::new(0), fut)
}

/// A configured REST API stream that handles pagination, auth, and extraction.
pub struct RestStream {
    inner: DriverSource<RestDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct RestDriver {
    config: RestStreamConfig,
    client: Client,
    /// Client for streamed result downloads: `timeout` bounds connect and each
    /// idle read, not the whole body.
    stream_client: Client,
    /// Shared OAuth2 token cache (only used when `config.auth` is `Auth::OAuth2`).
    token_cache: TokenCache,
    /// Shared token endpoint cache (only used when `config.auth` is `Auth::TokenEndpoint`).
    token_endpoint_cache: TokenEndpointCache,
    /// Optional shared auth provider. Set when `config.auth` is an
    /// `AuthSpec::Reference` resolved by the caller (e.g. the CLI `auth:`
    /// catalog), or injected directly by a library caller to share one token
    /// across multiple sources. When present it takes precedence over inline
    /// auth.
    auth_provider: Option<SharedAuthProvider>,
    /// Bookmark applied at runtime via
    /// [`Source::apply_start_bookmark`](faucet_core::Source::apply_start_bookmark).
    /// Takes precedence over `config.start_replication_value` when set.
    runtime_start: Arc<AsyncMutex<Option<Value>>>,
    /// Passes `max_pages` cut short. The partitioned stream compares it before
    /// and after its partitions: a truncated partition has unread pages, so no
    /// consolidated bookmark may be persisted over it.
    truncated_passes: Arc<std::sync::atomic::AtomicUsize>,
    /// Set once the "plain bookmark seeds several `requests:` entries" warning
    /// was logged (R285), so a run logs it once, not per entry.
    warned_shared_bookmark: Arc<std::sync::atomic::AtomicBool>,
    /// The run clock (#769): the "now" upper bound of datetime window slicing
    /// (#527) and the async-job lookback. Set by the pipeline from `--clock` /
    /// the schedule tick via [`faucet_core::Source::set_run_clock`]; `None` uses `Utc::now()`.
    run_clock: std::sync::Mutex<Option<chrono::DateTime<chrono::Utc>>>,
    /// Retry policy for transient request failures. Built in `new()` from the
    /// REST source's own `config.max_retries` / `config.retry_backoff`. Fed into
    /// [`call_ctx`](Self::call_ctx) (which keeps the 429 / `Retry-After`
    /// budget). Overridable via
    /// [`with_retry_policy`](Self::with_retry_policy) — but the REST connector's
    /// own legacy `max_retries` / `retry_backoff` fields take precedence when the
    /// user has set them away from their defaults.
    retry_policy: faucet_core::RetryPolicy,
    /// Static request headers (from `config.headers`, #539), validated once in
    /// [`new`](Self::new) into a [`HeaderMap`] and merged into **every** request
    /// (data pages, async-job requests, `$metadata` probes) *before* the auth
    /// provider's placements — so an auth header of the same name wins.
    static_headers: HeaderMap,
    /// The service `$metadata` CSDL, fetched lazily at most once per instance
    /// (see [`metadata_xml`](Self::metadata_xml)). Instance-owned by design —
    /// no process-global cache state.
    metadata_xml_cache: tokio::sync::OnceCell<Arc<String>>,
    /// Backend-call context (#880): the run's recorder (#638), cancel token
    /// and deadline, installed by the pipeline; the attempt timeout is
    /// `config.timeout`. Retries are layered on per call from
    /// [`retry_policy`](Self::retry_policy) by [`call_ctx`](Self::call_ctx).
    calls: CallSlot,
    /// `config.replication_key`, compiled once (#747).
    replication_key: Option<ReplicationKey>,
    /// Set once the missing-key warning has been logged (once per instance).
    missing_key_warned: std::sync::atomic::AtomicBool,
    /// Consecutive `retry_on_response` matches (#756); reset by any success.
    matcher_hits: std::sync::atomic::AtomicU32,
}

/// A bookmark or window bind rendered for the current request (#513/#527/#748).
#[derive(Debug, Clone)]
struct ResolvedBind {
    target: BindTarget,
    name: String,
    path: Option<String>,
    value_type: faucet_core::BindValueType,
    rendered: String,
}

impl ResolvedBind {
    fn window(bind: &faucet_core::WindowBind, rendered: String) -> Self {
        Self {
            target: bind.into,
            name: bind.name.clone(),
            path: bind.path.clone(),
            value_type: bind.value_type,
            rendered,
        }
    }
}

/// Default value of [`RestStreamConfig::max_retries`]. When the user leaves this
/// untouched, an injected [`RetryPolicy`](faucet_core::RetryPolicy) is allowed to
/// override it (see [`RestStream::with_retry_policy`]).
const DEFAULT_MAX_RETRIES: u32 = 3;
/// Default value of [`RestStreamConfig::retry_backoff`]. Same precedence rule as
/// [`DEFAULT_MAX_RETRIES`].
const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_secs(1);

/// Starting delay for async-job poll backoff (doubles each Pending poll, up to
/// the configured `poll.interval_secs` cap).
const POLL_BACKOFF_BASE_SECS: u64 = 1;

/// Next async-job poll delay: exponential backoff (double the current delay),
/// capped at `cap`. `interval_secs` is the ceiling, so a quick job is noticed in
/// ~1s while a long job settles at the configured interval. Saturating so a
/// large current delay never overflows.
fn next_poll_delay(current: Duration, cap: Duration) -> Duration {
    std::cmp::min(current.saturating_mul(2), cap)
}

/// The poll-delay ceiling: `interval_secs`, but never below one second — a zero
/// cadence would hammer the status endpoint back-to-back (API-55).
fn poll_cap(interval_secs: u64) -> Duration {
    Duration::from_secs(interval_secs.max(POLL_BACKOFF_BASE_SECS))
}

/// Attach a mutual-TLS client identity (from [`TlsClientConfig`]) to the HTTP
/// client builder. Only compiled with the `mtls` feature; the non-`mtls` stub
/// errors so a `tls:` block on a build without the feature fails loudly rather
/// than silently sending no client certificate.
#[cfg(feature = "mtls")]
fn apply_client_tls(
    builder: reqwest::ClientBuilder,
    tls: &TlsClientConfig,
) -> Result<reqwest::ClientBuilder, FaucetError> {
    let identity = build_identity(tls)?;
    // Use the native-tls backend explicitly: the identity is built with
    // native-tls constructors, and the workspace may also have rustls compiled
    // in (feature unification) which would otherwise be selected.
    let mut builder = builder.identity(identity).use_native_tls();
    if let Some(v) = &tls.min_version {
        // `TlsClientConfig::validate` guarantees `v` is "1.2" or "1.3".
        let version = if v == "1.3" {
            reqwest::tls::Version::TLS_1_3
        } else {
            reqwest::tls::Version::TLS_1_2
        };
        builder = builder.min_tls_version(version);
    }
    Ok(builder)
}

#[cfg(not(feature = "mtls"))]
fn apply_client_tls(
    _builder: reqwest::ClientBuilder,
    _tls: &TlsClientConfig,
) -> Result<reqwest::ClientBuilder, FaucetError> {
    Err(FaucetError::Config(
        "a `tls:` (mutual-TLS) block is configured, but this build of \
         faucet-source-rest lacks the `mtls` feature; rebuild with \
         `--features mtls`"
            .into(),
    ))
}

/// Build a [`reqwest::Identity`] from the PEM pair or the PKCS#12 file. Errors
/// never echo key material — only the backend's opaque parse message.
#[cfg(feature = "mtls")]
fn build_identity(tls: &TlsClientConfig) -> Result<reqwest::Identity, FaucetError> {
    if let Some(p12_path) = &tls.client_identity_pkcs12 {
        let der = std::fs::read(p12_path).map_err(|e| {
            FaucetError::Config(format!(
                "tls: could not read PKCS#12 file {p12_path:?}: {e}"
            ))
        })?;
        let password = tls.pkcs12_password.as_deref().unwrap_or("");
        reqwest::Identity::from_pkcs12_der(&der, password)
            .map_err(|e| FaucetError::Config(format!("tls: invalid PKCS#12 identity: {e}")))
    } else {
        // `validate()` guarantees both are present on the PEM path.
        let cert = tls.client_cert.as_deref().unwrap_or_default();
        let key = tls.client_key.as_deref().unwrap_or_default();
        reqwest::Identity::from_pkcs8_pem(cert.as_bytes(), key.as_bytes())
            .map_err(|e| FaucetError::Config(format!("tls: invalid PEM client identity: {e}")))
    }
}

/// Map a [`Credential`] from a shared provider onto the REST [`Auth`]
/// representation so the existing header-application path can be reused.
/// Substitute `${name}` tokens with flow-captured login values (#567). Only
/// exact `${name}` occurrences for a captured `name` are replaced; any other
/// `${...}` is left untouched. Applied to the URL and config header values so a
/// captured session value can travel there per request.
fn substitute_captured(s: &str, captured: &std::collections::BTreeMap<String, String>) -> String {
    if captured.is_empty() || !s.contains("${") {
        return s.to_string();
    }
    let mut out = s.to_string();
    for (k, v) in captured {
        out = out.replace(&format!("${{{k}}}"), v);
    }
    out
}

fn credential_to_auth(cred: Credential) -> Auth {
    match cred {
        Credential::Bearer(token) => Auth::Bearer { token },
        Credential::Token(token) => Auth::Custom {
            headers: std::iter::once(("Authorization".to_string(), token)).collect(),
        },
        Credential::Basic { username, password } => Auth::Basic { username, password },
        Credential::Header { name, value } => Auth::Custom {
            headers: std::iter::once((name, value)).collect(),
        },
    }
}

/// First JSONPath match rendered as a string (string verbatim, number as text).
/// Used by the async-job runner to read the job id / status from responses.
fn jsonpath_first_string(v: &Value, path: &str) -> Option<String> {
    use jsonpath_rust::JsonPath;
    let results = v.query(path).ok()?;
    match results.first()? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Read an async job's status from a poll response: `Some(text)` for a
/// string, number or boolean, `None` for an explicit `null` (not set yet).
/// A path that matches nothing or a non-scalar is an error naming the path
/// and the response's shape (its top-level member names), never its values:
/// a poll body can carry tokens and signed URLs.
fn poll_status(body: &Value, path: &str) -> Result<Option<String>, FaucetError> {
    match jsonpath_first_value(body, path) {
        Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(Value::Number(n)) => Ok(Some(n.to_string())),
        Some(Value::Bool(b)) => Ok(Some(b.to_string())),
        found => {
            let matched = match found {
                None => "matched nothing",
                Some(Value::Array(_)) => "matched an array",
                _ => "matched an object",
            };
            Err(FaucetError::Source(format!(
                "async_job: `status.path` {path:?} {matched} in the poll response ({}); it \
                 must select a string, number or boolean",
                json_shape(body)
            )))
        }
    }
}

/// A response's shape for an error message: its top-level member names (at
/// most 20), or its JSON type. No values.
fn json_shape(body: &Value) -> String {
    const MAX: usize = 20;
    match body {
        Value::Object(map) if map.is_empty() => "an empty object".to_string(),
        Value::Object(map) => {
            let mut keys: Vec<&str> = map.keys().take(MAX).map(String::as_str).collect();
            if map.len() > MAX {
                keys.push("…");
            }
            format!("top-level keys: {}", keys.join(", "))
        }
        Value::Array(a) => format!("an array of {} element(s)", a.len()),
        Value::String(_) => "a string".to_string(),
        Value::Number(_) => "a number".to_string(),
        Value::Bool(_) => "a boolean".to_string(),
        Value::Null => "null".to_string(),
    }
}

/// First JSONPath match as an owned [`Value`] (type-preserving). Used by the
/// resumable-cursor bookmark (#547) so a numeric cursor stays a number.
fn jsonpath_first_value(v: &Value, path: &str) -> Option<Value> {
    use jsonpath_rust::JsonPath;
    v.query(path).ok()?.first().map(|x| (*x).clone())
}

/// Name the likely cause when a signed `fetch.url_from` download is refused
/// (#768): transient failures were already retried, and the job is never
/// resubmitted behind the caller's back.
/// A streamed response body as a reader whose lines are capped at the HTTP
/// client's response size limit (`None` = no limit), so a body with no newline
/// fails instead of being buffered whole by the line decoder.
fn line_capped_body<S, E>(
    body: S,
    limit: Option<u64>,
) -> impl tokio::io::AsyncRead + Unpin + Send + 'static
where
    S: futures::Stream<Item = Result<tokio_util::bytes::Bytes, E>> + Unpin + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    use futures::TryStreamExt as _;
    faucet_core::file_format::line_capped(
        tokio_util::io::StreamReader::new(body.map_err(std::io::Error::other)),
        limit.unwrap_or(u64::MAX),
    )
}

/// The native path's CSV → NDJSON chunk stream over a response body, with the
/// same line cap as the row path (R71): a body with no newline, or a line past
/// the limit, fails instead of being buffered whole.
fn native_csv_chunks<S, E>(
    body: S,
    limit: Option<u64>,
    delimiter: u8,
    quote: u8,
    has_headers: bool,
    null_values: Vec<String>,
) -> impl futures::Stream<Item = Result<Vec<u8>, FaucetError>> + Send
where
    S: futures::Stream<Item = Result<tokio_util::bytes::Bytes, E>> + Unpin + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    crate::format::csv_reader_to_ndjson_stream_with_options(
        line_capped_body(body, limit),
        delimiter,
        quote,
        has_headers,
        null_values,
    )
}

/// The Arrow path's CSV → `RecordBatch` stream over a response body, with the
/// same line cap as the row path (R71).
#[cfg(feature = "arrow")]
fn arrow_csv_batches<S, E>(
    body: S,
    limit: Option<u64>,
    dialect: crate::format::CsvDialect,
    batch_size: usize,
    null_values: Vec<String>,
) -> impl futures::Stream<Item = Result<arrow::record_batch::RecordBatch, FaucetError>> + Send
where
    S: futures::Stream<Item = Result<tokio_util::bytes::Bytes, E>> + Unpin + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    crate::format::csv_reader_to_record_batches_with_nulls(
        line_capped_body(body, limit),
        dialect,
        batch_size,
        null_values,
    )
}

fn fetch_url_error(e: FaucetError, job: &crate::async_job::AsyncJobConfig) -> FaucetError {
    match e {
        FaucetError::HttpStatus { status, .. }
            if job.fetch.url_from.is_some() && matches!(status, 401 | 403 | 404 | 410) =>
        {
            FaucetError::Source(format!(
                "async_job: the result download from `fetch.url_from` was refused (HTTP \
                 {status}) — signed result URLs expire; the job is not resubmitted \
                 automatically, re-run the pipeline"
            ))
        }
        other => other,
    }
}

/// A locator value counts as "no more pages" when it is empty, or when it
/// matches one of the configured `locator_terminal_values` (default `["null"]`
/// — some bulk-export APIs send `X-Locator: null` when done). Comparison is
/// case-insensitive after trimming.
fn is_terminal_locator(value: &str, terminal: &[String]) -> bool {
    let v = value.trim();
    v.is_empty() || terminal.iter().any(|t| v.eq_ignore_ascii_case(t.trim()))
}

/// Derive the queried object name for an async-job source's `dataset_uri` (#640).
/// Looks for a `query` string in the submit body (a bulk export's SQL-like query, etc.) and
/// returns its `FROM <object>`. `None` when there's no query or it can't be parsed
/// (the caller then falls back to a hash of the submit body).
fn async_job_object(submit_json: Option<&Value>, query_path: &str) -> Option<String> {
    let query = submit_json?.pointer(query_path)?.as_str()?;
    sql_from_object(query)
}

/// Extract the driving object from a bulk-query SQL statement: the token after
/// the first **top-level** `FROM` (a subquery's `FROM` — e.g. a parent-child
/// relationship query in the SELECT list — is never mistaken for it).
/// Case-insensitive on the keyword; preserves the object's own casing. Returns
/// `None` if there's no top-level `FROM` or the following token is empty.
fn sql_from_object(query: &str) -> Option<String> {
    let toks = top_level_tokens(query);
    let mut after_from = false;
    for (_, tok) in toks {
        if after_from {
            let obj = tok.trim_matches(|c: char| !c.is_alphanumeric() && c != '_');
            return if obj.is_empty() {
                None
            } else {
                Some(obj.to_string())
            };
        }
        if tok.eq_ignore_ascii_case("from") {
            after_from = true;
        }
    }
    None
}

/// Whitespace-split tokens of a query with their byte offsets, **restricted to
/// tokens that sit entirely at paren depth 0 and outside single-quoted string
/// literals**. This is what makes clause detection safe for the mainstream
/// query shapes: a subquery's `WHERE`/`FROM` (inside parens) and a keyword that
/// merely appears inside a quoted value (`WHERE name = 'a limit b'`) are never
/// mistaken for the outer statement's own clauses. Quote handling honors
/// backslash escapes (the escaping convention of the bulk-query grammars this
/// path targets).
fn top_level_tokens(s: &str) -> Vec<(usize, &str)> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut depth: i64 = 0;
    let mut in_quote = false;
    let mut tok_start: Option<usize> = None;
    let mut tok_clean = true;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() && !in_quote {
            if let Some(start) = tok_start.take()
                && tok_clean
            {
                out.push((start, &s[start..i]));
            }
            tok_clean = true;
            i += 1;
            continue;
        }
        if tok_start.is_none() {
            tok_start = Some(i);
            tok_clean = depth == 0 && !in_quote;
        }
        if in_quote {
            match b {
                b'\\' => i += 1, // skip the escaped byte below
                b'\'' => in_quote = false,
                _ => {}
            }
        } else {
            match b {
                b'\'' => {
                    in_quote = true;
                    tok_clean = false;
                }
                b'(' => {
                    depth += 1;
                    tok_clean = false;
                }
                b')' => {
                    depth = depth.saturating_sub(1);
                    tok_clean = false;
                }
                _ => {}
            }
        }
        i += 1;
    }
    if let Some(start) = tok_start
        && tok_clean
        && !in_quote
    {
        out.push((start, &s[start..]));
    }
    out
}

/// Inject an incremental-replication predicate into a bulk-query SQL statement
/// (#630).
///
/// Adds `WHERE <predicate>` when there is no existing top-level `WHERE`, or
/// wraps the existing condition as `WHERE (<existing>) AND (<predicate>)` — the
/// parens keep operator precedence correct when the existing filter contains
/// `OR`. The predicate is placed *before* any trailing top-level clause
/// (`GROUP BY` / `HAVING` / `ORDER BY` / `LIMIT` / `OFFSET` / `WITH` / `FOR`),
/// which is where a `WHERE` must sit. Clause detection is whitespace-tolerant
/// (handles newlines) and, via [`top_level_tokens`], ignores keywords inside
/// subqueries and quoted literals.
fn inject_sql_predicate(query: &str, predicate: &str) -> String {
    let toks = top_level_tokens(query);
    let kw = |t: &str, k: &str| t.eq_ignore_ascii_case(k);
    let mut where_at: Option<usize> = None;
    let mut boundary: Option<usize> = None;
    let mut seen_from = false;
    let mut i = 0;
    while i < toks.len() {
        let (pos, t) = toks[i];
        let two = |a: &str, b: &str| kw(t, a) && i + 1 < toks.len() && kw(toks[i + 1].1, b);
        if !seen_from {
            seen_from = kw(t, "from");
        } else if where_at.is_none() && kw(t, "where") {
            where_at = Some(pos);
        } else if two("order", "by")
            || two("group", "by")
            || kw(t, "having")
            || kw(t, "limit")
            || kw(t, "offset")
            || kw(t, "with")
            || kw(t, "for")
        {
            boundary = Some(pos);
            break;
        }
        i += 1;
    }
    let boundary = boundary.unwrap_or(query.len());
    match where_at {
        Some(w) => {
            let head = query[..w + "where".len()].trim_end(); // "… WHERE"
            let cond = query[w + "where".len()..boundary].trim();
            let tail = query[boundary..].trim_start();
            let sep = if tail.is_empty() { "" } else { " " };
            format!("{head} ({cond}) AND ({predicate}){sep}{tail}")
        }
        None => {
            let head = query[..boundary].trim_end();
            let tail = query[boundary..].trim_start();
            let sep = if tail.is_empty() { "" } else { " " };
            format!("{head} WHERE {predicate}{sep}{tail}")
        }
    }
}

/// Render a bookmark value as a literal for the incremental predicate:
/// datetime/date values are **unquoted** (the datetime-literal convention of
/// the bulk-query grammars this path targets — replication keys are datetimes),
/// everything else is single-quoted with `'` backslash-escaped (same grammar
/// convention; standard-SQL `''` doubling can become a dialect knob if a second
/// grammar ever needs it).
fn sql_literal(v: &Value) -> String {
    match v {
        Value::String(s) if is_sql_datetime(s) => s.clone(),
        Value::String(s) if let Some(t) = offset_datetime_as_rfc3339(s) => t,
        Value::String(s) => quoted_literal(s),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        other => quoted_literal(&other.to_string()),
    }
}

/// `s` single-quoted with `\` and `'` backslash-escaped, so a value can never
/// end the literal early.
fn quoted_literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Fill `{key}` placeholders in a URL path with percent-encoded values, so a
/// parent value containing `/`, `?` or `#` stays inside its segment (API-58).
/// A value that is exactly `.` or `..` is refused: URL parsing would resolve it
/// as a dot-segment even encoded.
fn substitute_path(template: &str, ctx: &HashMap<String, Value>) -> Result<String, FaucetError> {
    let mut encoded = HashMap::with_capacity(ctx.len());
    for (k, v) in ctx {
        let raw = match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        if template.contains(&format!("{{{k}}}")) && (raw == "." || raw == "..") {
            return Err(FaucetError::Source(format!(
                "rest: path placeholder `{{{k}}}` resolved to `{raw}`, which would change the \
                 request path"
            )));
        }
        encoded.insert(
            k.clone(),
            Value::String(faucet_core::encode_url_component(&raw)),
        );
    }
    Ok(faucet_core::util::substitute_context(template, &encoded))
}

/// A timestamp with a colon-less UTC offset (`2026-08-28T12:00:00.000+0000`,
/// the shape many record payloads carry) rendered as RFC 3339, so a bookmark a
/// sync-routed run persisted is emitted as a datetime literal (API-57).
fn offset_datetime_as_rfc3339(s: &str) -> Option<String> {
    chrono::DateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f%z")
        .ok()
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
}

/// Whether a string is a datetime/date literal (RFC3339 or `YYYY-MM-DD`).
fn is_sql_datetime(s: &str) -> bool {
    chrono::DateTime::parse_from_rfc3339(s).is_ok()
        || chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
}

/// The most distinct locators one async-job read remembers. Beyond it the read
/// fails: evicting one would hide a cycle.
const MAX_SEEN_LOCATORS: usize = 1_000_000;

/// How the locator walk of an async-job fetch goes on (R69).
#[derive(Debug, PartialEq)]
enum LocatorStep {
    /// Fetch the next page with this locator.
    Next(String),
    /// The result is complete (no locator, a terminal value, or an echo the
    /// config declares to be the end).
    Done,
    /// The server returned the locator it was just sent; undeclared, that is a
    /// stalled server as much as an end, so the pass is not complete.
    Echoed,
    /// `max_pages` stopped the walk with more pages announced.
    Capped,
}

/// 128-bit digest of a locator: two independently seeded SipHash passes.
fn locator_digest(locator: &str) -> u128 {
    use std::hash::Hasher;
    let pass = |seed: u8| {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        h.write_u8(seed);
        h.write(locator.as_bytes());
        h.finish()
    };
    (u128::from(pass(1)) << 64) | u128::from(pass(2))
}

/// Loop guard for the locator walk of an async-job fetch, shared by the row,
/// native and Arrow loops.
struct LocatorWalk {
    /// 128-bit digests, so a long opaque locator costs 16 bytes, not its length.
    seen: std::collections::HashSet<u128>,
    pages: usize,
    max_pages: Option<usize>,
    echo_is_end: bool,
}

impl LocatorWalk {
    fn new(job: &crate::async_job::AsyncJobConfig, max_pages: Option<usize>) -> Self {
        Self {
            seen: std::collections::HashSet::new(),
            pages: 0,
            max_pages,
            echo_is_end: job.fetch.locator_echo_is_end,
        }
    }

    /// One page was fetched while `current` was the locator sent (`None` on the
    /// first) and the response carried `candidate`.
    fn step(
        &mut self,
        current: Option<&str>,
        candidate: Option<String>,
    ) -> Result<LocatorStep, FaucetError> {
        self.pages += 1;
        let Some(next) = candidate else {
            return Ok(LocatorStep::Done);
        };
        if current == Some(next.as_str()) {
            return Ok(if self.echo_is_end {
                LocatorStep::Done
            } else {
                LocatorStep::Echoed
            });
        }
        let digest = locator_digest(&next);
        if self.seen.contains(&digest) {
            return Err(FaucetError::Source(format!(
                "rest: async_job locator repeated an earlier locator ({}), so the result went \
                 round a loop and the pages behind it were never read; stopping rather than \
                 ending the run with rows missing",
                crate::pagination::token_digest(&next)
            )));
        }
        if self.max_pages.is_some_and(|max| self.pages >= max) {
            return Ok(LocatorStep::Capped);
        }
        if self.seen.len() >= MAX_SEEN_LOCATORS {
            return Err(FaucetError::Source(format!(
                "rest: async_job read more than {MAX_SEEN_LOCATORS} distinct locators; failing \
                 rather than forgetting one, which would hide a locator cycle"
            )));
        }
        self.seen.insert(digest);
        Ok(LocatorStep::Next(next))
    }
}

/// Read the next result-set locator (#557) from the fetch response header or
/// body, per the `fetch` config. Returns `None` when no locator source is
/// configured or the locator signals completion.
fn next_locator(
    headers: &HeaderMap,
    body: Option<&Value>,
    job: &crate::async_job::AsyncJobConfig,
) -> Option<String> {
    let terminal = &job.fetch.locator_terminal_values;
    if let Some(name) = &job.fetch.locator_header
        && let Some(raw) = headers.get(name).and_then(|v| v.to_str().ok())
        && !is_terminal_locator(raw, terminal)
    {
        return Some(raw.trim().to_string());
    }
    if let Some(path) = &job.fetch.locator_body
        && let Some(body) = body
        && let Some(raw) = jsonpath_first_string(body, path)
        && !is_terminal_locator(&raw, terminal)
    {
        return Some(raw.trim().to_string());
    }
    None
}

/// Insert a header from string parts, mapping invalid names/values to a typed
/// config error rather than panicking.
fn insert_header(headers: &mut HeaderMap, name: &str, value: &str) -> Result<(), FaucetError> {
    let hn = HeaderName::from_bytes(name.as_bytes())
        .map_err(|e| FaucetError::Config(format!("rest: invalid header name '{name}': {e}")))?;
    let hv = HeaderValue::from_str(value).map_err(|e| {
        FaucetError::Config(format!("rest: invalid value for header '{name}': {e}"))
    })?;
    headers.insert(hn, hv);
    Ok(())
}

/// What one data-page attempt tells `execute_request` about how
/// to react to its failure.
#[derive(Default)]
struct Attempt {
    /// The shared-provider credential the request carried.
    sent: Option<Credential>,
    /// The request ended with a 4xx at another origin (a redirect) that is
    /// not a credential host, so it went out without the credential.
    rejected_elsewhere: bool,
}

/// [`insert_header`] for a value that may carry a credential: it is marked
/// sensitive, so it is redacted from debug output and dropped on a redirect to
/// another origin.
/// Most of a non-success response body read so a `retry_on_response` rule can
/// match it. A larger body is cut; a rule that needs the missing tail does not
/// match, which falls through to the ordinary error (the safe direction).
const RETRY_RULE_BODY_MAX: usize = 1 << 20;

fn insert_sensitive_header(
    headers: &mut HeaderMap,
    name: &str,
    value: &str,
) -> Result<(), FaucetError> {
    insert_header(headers, name, value)?;
    if let Some(v) = headers.get_mut(name) {
        v.set_sensitive(true);
    }
    Ok(())
}

impl RestStream {
    /// Create a new stream from the given configuration.
    pub fn new(config: RestStreamConfig) -> Result<Self, FaucetError> {
        Ok(Self::wrap(RestDriver::new(config)?))
    }

    fn wrap(driver: RestDriver) -> Self {
        Self {
            inner: DriverSource::new(driver),
        }
    }

    /// Attach a shared [`AuthProvider`](faucet_core::AuthProvider). When set, the
    /// provider supplies the credential for every request (taking precedence
    /// over inline auth), so several sources can share one token with
    /// single-flight refresh. Used by the CLI to resolve `auth: { ref }`, and by
    /// library callers who construct one provider and inject it into many
    /// sources.
    pub fn with_auth_provider(self, provider: SharedAuthProvider) -> Self {
        Self::wrap(self.inner.into_driver().with_auth_provider(provider))
    }

    /// Pin the run clock — the "now" upper bound of datetime window slicing
    /// (#527) and the async-job lookback — to an RFC 3339 instant. An
    /// unparseable value leaves the wall clock in use. Takes a string so callers
    /// need not depend on `chrono`; the pipeline sets it via
    /// [`faucet_core::Source::set_run_clock`].
    pub fn with_run_clock_rfc3339(self, rfc3339: &str) -> Self {
        Self::wrap(self.inner.into_driver().with_run_clock_rfc3339(rfc3339))
    }

    /// Alias of [`with_run_clock_rfc3339`](Self::with_run_clock_rfc3339).
    #[doc(hidden)]
    pub fn with_now_override_rfc3339(self, rfc3339: &str) -> Self {
        self.with_run_clock_rfc3339(rfc3339)
    }

    /// Attach a custom [`RetryPolicy`](faucet_core::RetryPolicy) for transient
    /// request failures, used by the CLI to inject a pipeline-level
    /// `resilience:` policy.
    ///
    /// **Legacy-field precedence:** the REST connector predates the unified
    /// resilience policy and exposes its own `max_retries` / `retry_backoff`
    /// config fields. If the user has set either of those away from its default
    /// (`max_retries: 3`, `retry_backoff: 1s`), those explicit values win and the
    /// injected `policy` is ignored — an explicit per-connector setting is never
    /// silently overridden by a pipeline-wide default. When both fields are at
    /// their defaults, the injected policy takes effect.
    ///
    /// **Inert fields on REST:** because the REST source keeps its own
    /// `429`/`Retry-After`-aware retry runner, it honors only the injected
    /// policy's `max_attempts` (→ `max_retries`) and `base` (→ `retry_backoff`).
    /// The policy's `max` (per-sleep cap), `jitter`, and `retry_on` fields are
    /// **not** honored here — they apply on the `xml`/`graphql` sources and on
    /// every sink-side write.
    pub fn with_retry_policy(self, policy: faucet_core::RetryPolicy) -> Self {
        Self::wrap(self.inner.into_driver().with_retry_policy(policy))
    }

    /// Fetch all records across all pages as raw JSON values.
    ///
    /// When `partitions` are configured, the stream is executed once per
    /// partition and all results are concatenated.
    ///
    /// When `replication_method` is `Incremental` and `replication_key` +
    /// `start_replication_value` are both set, records at or before the
    /// bookmark are filtered out.
    pub async fn fetch_all(&self) -> Result<Vec<Value>, FaucetError> {
        self.inner.driver().fetch_all().await
    }

    /// Fetch all records and deserialize into typed structs.
    pub async fn fetch_all_as<T: for<'de> Deserialize<'de>>(&self) -> Result<Vec<T>, FaucetError> {
        self.inner.driver().fetch_all_as().await
    }

    /// Infer a JSON Schema for this stream's records.
    ///
    /// If a `schema` is already set on the config, it is returned immediately
    /// without making any HTTP requests.
    ///
    /// Otherwise the stream fetches up to `schema_sample_size` records
    /// (respecting `max_pages`) and derives a JSON Schema from them.  Fields
    /// that are absent in some records, or that carry a `null` value, are
    /// marked as nullable (`["<type>", "null"]`).
    ///
    /// Set `schema_sample_size` to `0` to sample all available records.
    pub async fn infer_schema(&self) -> Result<Value, FaucetError> {
        self.inner.driver().infer_schema().await
    }

    /// Fetch all records in incremental mode, returning the records along with
    /// the stream's bookmark. Its shape depends on the config: the largest
    /// `replication_key` value for a plain incremental read, the window end for
    /// a windowed one, the terminal cursor under `persist_cursor`, an
    /// `advance_from` value, or the per-entry `{"requests": ...}` object for a
    /// `requests:` source.
    ///
    /// The caller persists the bookmark and feeds it back through
    /// `apply_start_bookmark` (the state path), not through the
    /// `start_replication_value` config field, which binds a plain scalar.
    ///
    /// If no `replication_key` is configured, this behaves identically to
    /// [`fetch_all`](Self::fetch_all) and the bookmark is `None`.
    pub async fn fetch_all_incremental(&self) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        self.inner.driver().fetch_all_incremental().await
    }

    /// Stream API pages without buffering the full result set.
    ///
    /// This is a thin convenience wrapper around the
    /// [`Source::stream_pages`](faucet_core::Source::stream_pages) trait
    /// method — it discards bookmarks and yields one `Vec<Value>` per
    /// upstream API page. Use the trait method directly if you need
    /// per-page bookmarks for incremental replication.
    ///
    /// Note: this inherent convenience method does not fan out over
    /// `partitions`. The `Source::stream_pages` trait impl (what the pipeline
    /// drives) and [`fetch_all`](Self::fetch_all) do handle multi-partition
    /// streams (#535).
    ///
    /// ```rust,no_run
    /// use faucet_source_rest::{RestStream, RestStreamConfig};
    /// use futures::StreamExt;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = RestStream::new(RestStreamConfig::new("https://api.example.com", "/items"))?;
    /// let mut pages = stream.stream_pages();
    /// while let Some(page) = pages.next().await {
    ///     let records = page?;
    ///     println!("got {} records", records.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn stream_pages(
        &self,
    ) -> Pin<Box<dyn Stream<Item = Result<Vec<Value>, FaucetError>> + Send + '_>> {
        self.inner.driver().stream_pages()
    }

    #[cfg(test)]
    fn extract_page(&self, body: &Value) -> Result<Vec<Value>, FaucetError> {
        self.inner.driver().extract_page(body)
    }

    #[cfg(test)]
    fn take_page(&self, body: &mut Value) -> Result<Vec<Value>, FaucetError> {
        self.inner.driver().take_page(body)
    }

    #[cfg(test)]
    fn async_job_new_bookmark(&self) -> Option<Value> {
        self.inner.driver().async_job_new_bookmark()
    }

    #[cfg(test)]
    async fn incremental_submit_json(
        &self,
        job: &crate::async_job::AsyncJobConfig,
    ) -> Result<Option<Value>, FaucetError> {
        self.inner.driver().incremental_submit_json(job).await
    }
}

#[async_trait]
impl faucet_core::Source for RestStream {
    faucet_core::forward_source!(inner; except state_schema, migrate_state);

    fn state_schema(&self) -> u32 {
        crate::requests_bookmark::STATE_SCHEMA
    }

    fn migrate_state(&self, from: u32, data: Value) -> Result<Value, FaucetError> {
        crate::requests_bookmark::migrate_state(from, data)
    }
}

impl RestDriver {
    /// What this source's pass bookmark means, for [`bookmark_after_pass`].
    fn resume_rules(&self, windowed: bool) -> ResumeRules {
        ResumeRules::new()
            .incremental(
                self.config.replication_method == ReplicationMethod::Incremental
                    && self.config.replication_key.is_some(),
            )
            .cursor_bookmark(self.config.persist_cursor)
            .windowed(windowed)
            .ordered(self.config.assume_ordered)
            .pushes_bookmark(self.config.replication_bind.is_some())
    }

    /// The bookmark a read starts from: the stored one (for a `requests:`
    /// entry, that entry's), else `start_replication_value`.
    async fn entry_start(&self, entry: Option<&str>) -> Option<Value> {
        self.entry_stored(entry, true)
            .await
            .or_else(|| self.config.start_replication_value.clone())
    }

    /// The stored bookmark that belongs to `entry`, without the configured
    /// start: its own per-entry value; the one-entry marker while the source
    /// has a single entry; the plain bookmark of an earlier release. `warn`
    /// logs the cases worth an operator's attention.
    async fn entry_stored(&self, entry: Option<&str>, warn: bool) -> Option<Value> {
        let stored = self.runtime_start.lock().await.clone()?;
        match crate::requests_bookmark::Stored::parse(&stored) {
            crate::requests_bookmark::Stored::Shared(v) => {
                if warn
                    && self.config.partitions.len() > 1
                    && !self
                        .warned_shared_bookmark
                        .swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    tracing::warn!(
                        "rest: the stored bookmark is a plain value (written by a one-entry \
                         source or an earlier release), so every `requests:` entry starts \
                         from it; the first run rewrites it per entry"
                    );
                }
                Some(v)
            }
            crate::requests_bookmark::Stored::PerEntry(map) => {
                let id =
                    entry
                        .map(str::to_owned)
                        .or_else(|| match self.config.partitions.as_slice() {
                            [only] => Some(crate::requests_bookmark::entry_id(only)),
                            _ => None,
                        });
                if let Some(v) = id.as_ref().and_then(|id| map.get(id)) {
                    return Some(v.clone());
                }
                // A lone entry keeps its position under the marker, so editing
                // it, or a value that renders differently each run (a date),
                // does not lose it. A second entry never reads it.
                if self.config.partitions.len() == 1
                    && let Some(v) = map.get(crate::requests_bookmark::LONE_ENTRY_KEY)
                {
                    if warn {
                        tracing::warn!(
                            "rest: the single `requests:` entry changed or renders differently \
                             each run; resuming from the position it stored"
                        );
                    }
                    return Some(v.clone());
                }
                if warn {
                    tracing::warn!(
                        "rest: the stored bookmark holds per-entry positions, but none matches \
                         this `requests:` entry (a new entry, or one whose values render \
                         differently each run); it starts from start_replication_value"
                    );
                }
                None
            }
        }
    }

    /// The bookmark to store once every `requests:` entry finished. One entry
    /// stores its per-entry form plus the one-entry marker, so a second entry
    /// added later cannot inherit it; several store one per entry. Either way
    /// an entry that produced none this run carries its stored position
    /// forward (never a position invented from `start_replication_value`), so
    /// a plain bookmark of an earlier release converts on the first run even
    /// when it read no new rows.
    async fn consolidate_entries(&self, ids: &[String], last: Vec<Option<Value>>) -> Option<Value> {
        if let [id] = ids {
            let bm = match last.into_iter().next().flatten() {
                Some(bm) => Some(bm),
                None => self.entry_stored(Some(id), false).await,
            };
            return bm.map(|bm| crate::requests_bookmark::render_lone(id, bm));
        }
        let mut entries: std::collections::BTreeMap<String, Value> = Default::default();
        for (id, bm) in ids.iter().zip(last) {
            let bm = match bm {
                Some(bm) => Some(bm),
                None => self.entry_start(Some(id)).await,
            };
            if let Some(bm) = bm {
                let merged = value_max(entries.remove(id), bm).expect("value_max keeps a value");
                entries.insert(id.clone(), merged);
            }
        }
        (!entries.is_empty()).then(|| crate::requests_bookmark::render(entries))
    }

    /// Read every `requests:` entry (with `context` merged in) through the
    /// buffered path, each from its own start, `partition_concurrency` at a
    /// time and in entry order.
    async fn fetch_entries(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<(String, Vec<Value>, Option<Value>)>, FaucetError> {
        use futures::{StreamExt as _, TryStreamExt as _};
        let jobs: Vec<(String, HashMap<String, Value>)> = self
            .config
            .partitions
            .iter()
            .map(|partition| {
                let mut merged = context.clone();
                merged.extend(partition.iter().map(|(k, v)| (k.clone(), v.clone())));
                (crate::requests_bookmark::entry_id(partition), merged)
            })
            .collect();
        let concurrency = self.config.partition_concurrency.unwrap_or(1).max(1);
        futures::stream::iter(jobs)
            .map(|(id, merged)| async move {
                let (records, bookmark) = self
                    .fetch_partition_bookmarked(Some(&merged), None, Some(id.clone()))
                    .await?;
                Ok::<_, FaucetError>((id, records, bookmark))
            })
            .buffered(concurrency)
            .try_collect()
            .await
    }

    /// The buffered read with the bookmark the page stream would store: the
    /// window end, a persisted cursor, an `advance_from` position, a refused
    /// truncated pass, and for `requests:` the consolidated per-entry form
    /// (R286), instead of a maximum recomputed from the records.
    async fn fetch_bookmarked(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        if self.config.partitions.is_empty() {
            let ctx = (!context.is_empty()).then_some(context);
            return self.fetch_partition_bookmarked(ctx, None, None).await;
        }
        let mut ids = Vec::with_capacity(self.config.partitions.len());
        let mut last = Vec::with_capacity(self.config.partitions.len());
        let mut records = Vec::new();
        for (id, rows, bookmark) in self.fetch_entries(context).await? {
            last.push(bookmark);
            ids.push(id);
            records.extend(rows);
        }
        Ok((records, self.consolidate_entries(&ids, last).await))
    }

    /// What a finished locator walk may keep: the run-start bookmark after a
    /// complete read; after an echo or a `max_pages` stop only what
    /// [`bookmark_after_pass`] allows (an incremental pass keeps nothing, so the
    /// next run re-reads; a full-table pass has no bookmark and succeeds with a
    /// warning).
    fn locator_end(
        &self,
        step: &LocatorStep,
        pages: usize,
        new_bookmark: Option<Value>,
    ) -> Result<Option<Value>, FaucetError> {
        let incremental = new_bookmark.is_some();
        let truncation = match step {
            LocatorStep::Echoed => {
                if incremental {
                    return Err(FaucetError::Source(
                        "async_job: the server returned the locator it was just sent, so the end \
                         of the result cannot be told from a stalled server; if this server \
                         echoes the locator on completion set `fetch.locator_echo_is_end: true`; \
                         for a fixed end marker use `locator_terminal_values`"
                            .into(),
                    ));
                }
                tracing::warn!(
                    pages,
                    "async_job: the server returned the locator it was just sent; ending the \
                     read here (set `fetch.locator_echo_is_end: true` if that is how it signals \
                     completion)"
                );
                Truncation::RepeatedCursor
            }
            LocatorStep::Capped => {
                let max = self.config.max_pages.unwrap_or_default();
                tracing::warn!(
                    pages,
                    max_pages = max,
                    "async_job: max_pages stopped the result with locator pages still announced"
                );
                Truncation::MaxPages { max }
            }
            _ => return Ok(new_bookmark),
        };
        self.truncated_passes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        bookmark_after_pass(
            PassEnd::Truncated(truncation),
            ResumeRules::new().incremental(incremental),
            new_bookmark,
        )
        .map_err(|t| self.pass_refusal(t))
    }

    /// The error for a pass that ended early and cannot keep its bookmark.
    fn pass_refusal(&self, truncation: Truncation) -> FaucetError {
        match truncation {
            Truncation::Cycle => FaucetError::Source(format!(
                "rest: {} pagination repeated an earlier cursor or next link (not the one just \
                 used), so the pass went round a loop and the pages behind it were never \
                 read; stopping rather than ending the run with rows missing. When the feed \
                 is sorted by the replication key, assume_ordered together with a \
                 replication_bind keeps the bookmark of the pages read",
                self.config.pagination.style_name()
            )),
            Truncation::RepeatedCursor => FaucetError::Source(format!(
                "rest: {} pagination returned a page identical to the previous page and \
                 stopped, so the pages behind it may never have been read; a server that \
                 ignores the page parameter looks the same as one that clamps to its last \
                 page. Its bookmark cannot advance over rows that may be unread: when the \
                 feed is sorted by the replication key set assume_ordered together with a \
                 replication_bind, or use a paging style the server honours (total_path, \
                 allow_repeated_pages where it applies)",
                self.config.pagination.style_name()
            )),
            _ => FaucetError::Source(format!(
                "rest: max_pages ({}) cut an incremental pass short, so its bookmark cannot \
                 advance and every run would re-read the same pages. Raise or remove \
                 max_pages, set persist_cursor, or set assume_ordered together with a \
                 replication_bind when the feed is sorted by the replication key",
                self.config.max_pages.unwrap_or_default()
            )),
        }
    }

    pub fn new(mut config: RestStreamConfig) -> Result<Self, FaucetError> {
        // Derive OData request defaults (paging, `$.value`, query sugar, Prefer)
        // before validation so the checks see the effective request shape.
        config.apply_odata_defaults();
        // Cross-field config invariants (e.g. file response formats can't paginate).
        config.validate()?;
        // Validate expiry_ratio at construction time.
        let expiry_ratio_to_validate = match &config.auth {
            AuthSpec::Inline(Auth::OAuth2 { expiry_ratio, .. })
            | AuthSpec::Inline(Auth::TokenEndpoint { expiry_ratio, .. }) => Some(*expiry_ratio),
            _ => None,
        };
        if let Some(ratio) = expiry_ratio_to_validate
            && (ratio <= 0.0 || ratio > 1.0)
        {
            return Err(FaucetError::Auth(format!(
                "expiry_ratio must be in (0.0, 1.0], got {ratio}"
            )));
        }

        // Transparently request + decode gzip/brotli/deflate so large JSON APIs
        // (e.g. D365 F&O OData, which compresses ~5-10x) ship compressed bytes
        // instead of raw JSON. reqwest sets the `Accept-Encoding` header and
        // decompresses the body automatically. Mutual TLS: the client
        // certificate is presented on every request — data pages AND any
        // inline auth token request.
        if let Some(tls) = &config.tls {
            tls.validate()?;
        }
        let mut sensitive: Vec<&str> = config.headers.keys().map(String::as_str).collect();
        match &config.auth {
            AuthSpec::Inline(Auth::ApiKey { header, .. }) => sensitive.push(header),
            AuthSpec::Inline(Auth::Custom { headers }) => {
                sensitive.extend(headers.keys().map(String::as_str))
            }
            _ => {}
        }
        // The base origin with its port written out, so it matches that port
        // only (a bare host would match any port).
        let credential_hosts: Vec<String> = reqwest::Url::parse(&config.base_url)
            .ok()
            .and_then(|u| {
                let host = u.host_str()?.to_string();
                let port = u.port_or_known_default()?;
                Some(format!("{}://{host}:{port}", u.scheme()))
            })
            .into_iter()
            .chain(config.trusted_hosts.iter().cloned())
            .collect();
        let new_builder = || -> Result<faucet_core::http::ClientBuilder, FaucetError> {
            let mut builder = Client::builder()
                .configure(|b| b.gzip(true).brotli(true).deflate(true))
                .credential_hosts(&credential_hosts);
            for name in &sensitive {
                if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_ok() {
                    builder = builder.sensitive_header(name);
                }
            }
            match &config.tls {
                Some(tls) => builder.try_configure(|b| apply_client_tls(b, tls)),
                None => Ok(builder),
            }
        };
        let mut builder = new_builder()?;
        // The streaming client bounds connect and each idle read by `timeout`
        // rather than the whole body, so a multi-GB result download (and sink
        // back-pressure while consuming it) is not cut at `timeout` (API-24).
        let mut stream_builder = new_builder()?;
        if let Some(t) = config.timeout {
            builder = builder.timeout(t);
            stream_builder = stream_builder.connect_timeout(t).read_timeout(t);
        }
        // Build the default retry policy from REST's own legacy reliability
        // fields so behavior is unchanged when no policy is injected. The call
        // context is driven by `max_retries` (retries-after-first) + `base`, so
        // `max_attempts = max_retries + 1`.
        let retry_policy = faucet_core::RetryPolicy {
            max_attempts: config.max_retries.saturating_add(1),
            backoff: faucet_core::BackoffKind::Exponential,
            base: config.retry_backoff,
            ..faucet_core::RetryPolicy::default()
        };
        // Static custom headers (#539): validated once here (also validated in
        // `config.validate()` above, so this cannot fail) and reused per request.
        let static_headers = crate::config::build_header_map(&config.headers)?;
        let replication_key = config
            .replication_key
            .as_deref()
            .map(ReplicationKey::parse)
            .transpose()?;
        let calls = CallSlot::new(CallContext::new().with_request_timeout(config.timeout));
        Ok(Self {
            config,
            client: builder.build()?,
            stream_client: stream_builder.build()?,
            token_cache: TokenCache::new(),
            token_endpoint_cache: TokenEndpointCache::new(),
            auth_provider: None,
            runtime_start: Arc::new(AsyncMutex::new(None)),
            truncated_passes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            warned_shared_bookmark: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            run_clock: std::sync::Mutex::new(None),
            retry_policy,
            static_headers,
            metadata_xml_cache: tokio::sync::OnceCell::new(),
            calls,
            replication_key,
            missing_key_warned: std::sync::atomic::AtomicBool::new(false),
            matcher_hits: std::sync::atomic::AtomicU32::new(0),
        })
    }

    /// Map a non-2xx response to a rate limit when a `retry_on_response` rule
    /// matches (#756). `None` means no rule matched. A rule that matched past
    /// its retry budget is a terminal error (R289), never the original
    /// retriable status: handing that back would start the generic retry layer
    /// (and its own rate-limit budget) over for a response the rule already
    /// retried. A rule with a wait source (`backoff_from`, `backoff_secs` or a
    /// `Retry-After` header) keeps the [`MAX_CONSECUTIVE_RATE_LIMITS`] budget a
    /// plain 429 gets, so heavy throttling is still waited out; one that only
    /// has the exponential fallback stops after `max_retries` matches.
    fn classify_retry_response(
        &self,
        status: u16,
        url: &str,
        headers: &HeaderMap,
        body: &str,
    ) -> Option<FaucetError> {
        self.classify_retry_response_in(
            status,
            url,
            headers,
            &crate::retry::matcher::ResponseBody::new(body),
        )
    }

    /// [`classify_retry_response`](Self::classify_retry_response) over a body
    /// whose JSON is parsed at most once.
    fn classify_retry_response_in(
        &self,
        status: u16,
        url: &str,
        headers: &HeaderMap,
        body: &crate::retry::matcher::ResponseBody<'_>,
    ) -> Option<FaucetError> {
        let m = crate::retry::matcher::find_match_in(
            &self.config.retry_on_response,
            status,
            headers,
            body,
        )?;
        let hits = self.bump_matcher_hits();
        let has_wait_source = m.backoff_from.is_some()
            || m.backoff_secs.is_some()
            || headers.contains_key(reqwest::header::RETRY_AFTER);
        let budget = if has_wait_source {
            crate::retry::backoff::MAX_CONSECUTIVE_RATE_LIMITS
        } else {
            self.retry_policy.max_attempts.saturating_sub(1)
        };
        if hits >= budget {
            self.reset_matcher_hits();
            tracing::warn!(
                status,
                "retry_on_response matched {hits} consecutive time(s); retries exhausted"
            );
            let url = faucet_core::redact_uri_credentials(url);
            let shown = truncated_body(body.text());
            return Some(FaucetError::Source(if hits == 0 {
                format!(
                    "rest: HTTP {status} from {url} matched retry_on_response; not retried: \
                     {shown}"
                )
            } else {
                format!(
                    "rest: HTTP {status} from {url} still matched retry_on_response after \
                     {hits} retries: {shown}"
                )
            }));
        }
        let retry_after = headers
            .contains_key(reqwest::header::RETRY_AFTER)
            .then(|| parse_retry_after(headers));
        let wait = match m.wait_in(headers, body, retry_after, self.retry_policy.base, hits) {
            Ok(w) => w,
            Err(e) => {
                self.reset_matcher_hits();
                return Some(e);
            }
        };
        tracing::warn!(
            status,
            ?wait,
            "response matched retry_on_response; treating as throttling"
        );
        Some(FaucetError::RateLimited(wait))
    }

    fn has_success_rules(&self) -> bool {
        self.config
            .retry_on_response
            .iter()
            .any(|m| m.match_success)
    }

    /// A 2xx whose body/headers match a `match_success` rule, as a rate limit.
    fn classify_success_response(
        &self,
        status: u16,
        url: &str,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Option<FaucetError> {
        if !self.has_success_rules() {
            return None;
        }
        // One body, one JSON parse: the match, the retry verdict and the wait
        // all read it.
        let shared = crate::retry::matcher::ResponseBody::new(String::from_utf8_lossy(body));
        if crate::retry::matcher::find_match_in(
            &self.config.retry_on_response,
            status,
            headers,
            &shared,
        )
        .is_none()
        {
            self.reset_matcher_hits();
            return None;
        }
        // A rule matched just above, so `classify_retry_response_in` always answers.
        self.classify_retry_response_in(status, url, headers, &shared)
    }

    /// Count one `retry_on_response` match for the current backend call and
    /// return the matches before it. Each call runs inside its own
    /// [`with_matcher_scope`] counter, so concurrent requests (partitions,
    /// key ranges, a probe beside a job) never share one budget; the
    /// driver-wide counter only serves a path outside any scope.
    fn bump_matcher_hits(&self) -> u32 {
        MATCHER_HITS
            .try_with(|c| {
                let n = c.get();
                c.set(n.saturating_add(1));
                n
            })
            .unwrap_or_else(|_| {
                self.matcher_hits
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            })
    }

    fn reset_matcher_hits(&self) {
        if MATCHER_HITS.try_with(|c| c.set(0)).is_err() {
            self.matcher_hits
                .store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Count (and warn once about) records that lacked the replication key.
    fn note_missing_key(&self, missing: usize) {
        if missing == 0 {
            return;
        }
        if let Some(r) = self.calls.recorder() {
            r.replication_key_missing(missing as u64);
        }
        if !self
            .missing_key_warned
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            let key = self.config.replication_key.as_deref().unwrap_or_default();
            let action = match self.config.on_missing_key {
                OnMissingKey::Drop => "dropped (on_missing_key: drop)",
                _ => "kept to avoid silent data loss",
            };
            tracing::warn!(
                key,
                missing,
                "incremental replication: {missing} record(s) lacked replication_key '{key}'; \
                 {action} (further occurrences are counted in \
                 faucet_source_replication_key_missing_total)"
            );
        }
    }

    /// Client-side incremental filter over one page (#747).
    fn filter_incremental_page(
        &self,
        records: Vec<Value>,
        start: &Value,
    ) -> Result<Vec<Value>, FaucetError> {
        let Some(key) = &self.replication_key else {
            return Ok(records);
        };
        // Inclusive (`>=`): the bookmark is the previous run's max, and a row
        // sharing that value but written after the previous run read it would
        // otherwise be skipped forever (API-19).
        let out = faucet_core::replication::filter_incremental_path_inclusive(
            records,
            key,
            start,
            self.config.on_missing_key,
        )?;
        let (kept, missing) = (out.records, out.missing);
        self.note_missing_key(missing);
        Ok(kept)
    }

    /// The page's max replication value. `count_missing` reports records
    /// lacking the key when the filter did not already count them.
    fn page_replication_max(&self, records: &[Value], count_missing: bool) -> Option<Value> {
        let key = self.replication_key.as_ref()?;
        if count_missing {
            let missing = records
                .iter()
                .filter(|r| key.resolve(r).is_none_or(Value::is_null))
                .count();
            self.note_missing_key(missing);
        }
        max_replication_value_path(records, key).cloned()
    }

    pub fn with_auth_provider(mut self, provider: SharedAuthProvider) -> Self {
        self.auth_provider = Some(provider);
        self
    }

    pub fn with_run_clock_rfc3339(self, rfc3339: &str) -> Self {
        if let Ok(d) = chrono::DateTime::parse_from_rfc3339(rfc3339) {
            SourceDriver::set_run_clock(&self, d.with_timezone(&chrono::Utc));
        }
        self
    }

    /// The run clock, or the wall clock when none was set.
    fn run_now(&self) -> chrono::DateTime<chrono::Utc> {
        self.run_clock
            .lock()
            .ok()
            .and_then(|g| *g)
            .unwrap_or_else(chrono::Utc::now)
    }

    pub fn with_retry_policy(mut self, policy: faucet_core::RetryPolicy) -> Self {
        let user_changed_legacy_fields = self.config.max_retries != DEFAULT_MAX_RETRIES
            || self.config.retry_backoff != DEFAULT_RETRY_BACKOFF;
        if !user_changed_legacy_fields {
            self.retry_policy = policy;
        }
        self
    }

    pub async fn fetch_all(&self) -> Result<Vec<Value>, FaucetError> {
        if self.config.partitions.is_empty() {
            self.fetch_partition(None, None, None).await
        } else if let Some(concurrency) = self.config.partition_concurrency {
            // Bounded, order-preserving concurrency: each partition future
            // starts only when a slot frees, so more `requests:` than permits
            // can never deadlock (API-39).
            use futures::{StreamExt, TryStreamExt};
            let partitions = &self.config.partitions;
            let results: Vec<Vec<Value>> = futures::stream::iter(0..partitions.len())
                .map(|i| {
                    self.fetch_partition(
                        Some(&partitions[i]),
                        None,
                        Some(crate::requests_bookmark::entry_id(&partitions[i])),
                    )
                })
                .buffered(concurrency.max(1))
                .try_collect()
                .await?;
            Ok(results.into_iter().flatten().collect())
        } else {
            let mut all_records = Vec::new();
            for ctx in &self.config.partitions {
                let entry = Some(crate::requests_bookmark::entry_id(ctx));
                let records = self.fetch_partition(Some(ctx), None, entry).await?;
                all_records.extend(records);
            }
            Ok(all_records)
        }
    }

    pub async fn fetch_all_as<T: for<'de> Deserialize<'de>>(&self) -> Result<Vec<T>, FaucetError> {
        let values = self.fetch_all().await?;
        values
            .into_iter()
            .map(|v| serde_json::from_value(v).map_err(FaucetError::Json))
            .collect()
    }

    pub async fn infer_schema(&self) -> Result<Value, FaucetError> {
        if let Some(ref s) = self.config.schema {
            return Ok(s.clone());
        }
        let limit = match self.config.schema_sample_size {
            0 => None,
            n => Some(n),
        };
        let records = self.fetch_partition(None, limit, None).await?;
        Ok(schema::infer_schema(&records))
    }

    pub async fn fetch_all_incremental(&self) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        self.fetch_bookmarked(&HashMap::new()).await
    }

    pub fn stream_pages(
        &self,
    ) -> Pin<Box<dyn Stream<Item = Result<Vec<Value>, FaucetError>> + Send + '_>> {
        let mut inner = self.stream_pages_inner(None, None, faucet_core::DEFAULT_BATCH_SIZE, None);
        Box::pin(async_stream::try_stream! {
            loop {
                let page = std::future::poll_fn(|cx| inner.as_mut().poll_next(cx)).await;
                match page {
                    Some(Ok(p)) => yield p.records,
                    Some(Err(e)) => Err(e)?,
                    None => break,
                }
            }
        })
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    /// Extract a page's records from a parsed response body, honouring the
    /// configured extraction mode: `records_multi` (#548, op-stamped multi-array
    /// fan-out), `record_ancestors` (#549, nested path with lifted ancestor
    /// fields), or the classic single `records_path`.
    /// The per-record key prefixes to drop. An `odata:` block implies
    /// `@odata.`; explicit `drop_key_prefixes` are added to it.
    /// Count one upstream round trip, when the pipeline installed a recorder
    /// (#638). `op` is drawn from this connector's closed set:
    /// `submit` / `poll` / `fetch` / `page`.
    fn roundtrip(&self, op: &'static str) {
        self.calls.record(op);
    }

    /// The context a retried request runs under: the run's context with this
    /// source's retry policy (#880). A `RateLimited` outcome waits its stated
    /// time without using an attempt, up to [`MAX_CONSECUTIVE_RATE_LIMITS`]
    /// in a row; the policy's `max` (60 s), jitter and `retry_on` are fixed,
    /// which keeps REST's documented semantics. Round trips are counted by the
    /// request builders themselves, so the call does not count them again.
    fn call_ctx(&self, max_retries: u32) -> CallContext {
        self.calls
            .get()
            .with_retry(faucet_core::RetryPolicy {
                max_attempts: max_retries.saturating_add(1),
                backoff: faucet_core::BackoffKind::Exponential,
                base: self.retry_policy.base,
                max: Duration::from_secs(60),
                jitter: true,
                retry_on: faucet_core::RetryClassSet::default(),
            })
            .with_rate_limit_retries(crate::retry::backoff::MAX_CONSECUTIVE_RATE_LIMITS)
            .with_roundtrip_metering(false)
    }

    /// Run the row-count probe and read the count out of its response (#629).
    ///
    /// A probe that fails is **not** fatal: falling back to the async job is
    /// the pre-#629 behaviour and always correct, just slower — failing the
    /// run because an optimisation's probe 404'd would be the worse trade.
    async fn probe_row_count(
        &self,
        probe: &crate::async_job::RowCountProbe,
    ) -> Result<u64, FaucetError> {
        let base = &self.config.base_url;
        let url =
            crate::async_job::resolve_url(base, probe.request.url.as_deref().unwrap_or_default());
        let body = match self
            .job_request_json(
                "count",
                &probe.request.method,
                &url,
                &probe.request.headers,
                &probe.request.query,
                probe.request.json.as_ref(),
            )
            .await
        {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "rest: row-count probe failed; using the async job path"
                );
                return Ok(u64::MAX);
            }
        };
        let found = jsonpath_first_value(&body, &probe.count_path);
        match found {
            Some(Value::Number(n)) => Ok(n.as_u64().unwrap_or(u64::MAX)),
            // A count arriving as a string is common enough (and unambiguous)
            // to accept; anything else means the path is wrong, which is a
            // config error worth surfacing rather than silently guessing.
            Some(Value::String(t)) => t.trim().parse::<u64>().map_err(|_| {
                FaucetError::Config(format!(
                    "async_job: count_path '{}' matched '{t}', which is not a row count",
                    probe.count_path
                ))
            }),
            Some(other) => Err(FaucetError::Config(format!(
                "async_job: count_path '{}' matched {other}, which is not a row count",
                probe.count_path
            ))),
            None => Err(FaucetError::Config(format!(
                "async_job: count_path '{}' matched nothing in the probe response",
                probe.count_path
            ))),
        }
    }

    /// Page size for the whole-file tabular formats, or `None` when this is
    /// not file mode (#624).
    ///
    /// `response_format: csv | excel` fetches one body that is the entire
    /// table — `validate()` guarantees `pagination: none` — so the only place
    /// a page boundary can come from is here. `0` is the house "no batching"
    /// sentinel and keeps the single-page behaviour.
    fn file_mode_page_size(&self, csv_page_size: usize) -> Option<usize> {
        use crate::config::ResponseFormat;
        matches!(
            self.config.response_format,
            ResponseFormat::Csv | ResponseFormat::Excel | ResponseFormat::Jsonl
        )
        .then_some(csv_page_size)
        .filter(|n| *n > 0)
    }

    fn drop_key_prefixes(&self) -> Vec<String> {
        let mut out = self.config.drop_key_prefixes.clone();
        if self.config.odata.is_some() && !out.iter().any(|p| p == "@odata.") {
            out.push("@odata.".to_string());
        }
        out
    }

    fn extract_page(&self, body: &Value) -> Result<Vec<Value>, FaucetError> {
        let records = extract::extract_configured(
            body,
            self.config.records_path.as_deref(),
            self.config.record_ancestors.as_ref(),
            &self.config.records_multi,
            self.config.op_field.as_deref().unwrap_or("_op"),
        )?;
        self.finish_page(records, body)
    }

    /// Every JSONPath the page loop evaluates against a response body after
    /// its records were extracted.
    fn later_body_paths(&self) -> Vec<&str> {
        let mut paths = self.config.pagination.body_paths();
        paths.extend(
            self.config
                .replication_bind
                .as_ref()
                .and_then(|b| b.advance_from.as_deref()),
        );
        paths
    }

    /// [`extract_page`](Self::extract_page) for the page loop: the records
    /// are moved out of `body` when nothing the loop reads afterwards can see
    /// them, and copied otherwise.
    fn take_page(&self, body: &mut Value) -> Result<Vec<Value>, FaucetError> {
        let plain = self.config.records_multi.is_empty()
            && self
                .config
                .record_ancestors
                .as_ref()
                .is_none_or(|a| a.is_empty());
        if !plain {
            return self.extract_page(body);
        }
        let records = faucet_core::util::take_records(
            body,
            self.config.records_path.as_deref(),
            &self.later_body_paths(),
        )?;
        self.finish_page(records, body)
    }

    fn finish_page(
        &self,
        mut records: Vec<Value>,
        body: &Value,
    ) -> Result<Vec<Value>, FaucetError> {
        if records.is_empty()
            && !self.config.allow_missing_records_path
            && self.config.records_multi.is_empty()
            && let Some(path) = self.config.records_path.as_deref()
            && !records_path_resolves(body, path)
        {
            let mut excerpt = body.to_string();
            excerpt.truncate(excerpt.floor_char_boundary(300));
            return Err(FaucetError::Source(format!(
                "rest: `records_path` '{path}' matched nothing — the key is absent from the \
                 response, which is usually an error served with HTTP 200 or a renamed field \
                 (response: {excerpt}); set `allow_missing_records_path: true` if this API \
                 omits the key on an empty result"
            )));
        }
        // Protocol control fields stamped per record (`@odata.etag`, JSON:API's
        // `links`, HAL's `_links`, …) are metadata, not data, and are often
        // invalid column names downstream. Drop them so records carry only the
        // entity's own fields. The prefix list is configurable
        // (`drop_key_prefixes`); an `odata:` block implies `@odata.` so existing
        // configs keep working without naming it (#654 M24).
        let prefixes = self.drop_key_prefixes();
        if !prefixes.is_empty() {
            for rec in &mut records {
                if let Value::Object(map) = rec {
                    map.retain(|k, _| !prefixes.iter().any(|p| k.starts_with(p.as_str())));
                }
            }
        }
        Ok(records)
    }

    /// Core pagination loop shared by [`Source::stream_pages`] and
    /// [`fetch_partition`](Self::fetch_partition).
    ///
    /// Yields one [`faucet_core::StreamPage`] per page. The final page carries
    /// the consolidated replication bookmark (`Some(value)`); all intermediate
    /// pages carry `None`. When `context` is `Some`, path placeholders are
    /// substituted for partition support.
    fn stream_pages_inner(
        &self,
        context: Option<&HashMap<String, Value>>,
        range_filter: Option<String>,
        csv_page_size: usize,
        entry: Option<String>,
    ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::StreamPage, FaucetError>> + Send + '_>> {
        let inner = self.stream_pages_unrouted(context, range_filter, csv_page_size, entry);
        let Some(route) = self.config.records_route.as_ref() else {
            return inner;
        };
        // Row routing (#768) applies to every read path, after extraction.
        Box::pin(async_stream::try_stream! {
            use futures::StreamExt as _;
            let mut router = crate::route::Router::new(route);
            let mut inner = inner;
            while let Some(page) = inner.next().await {
                let page = page?;
                let records = router.route_page(page.records)?;
                yield faucet_core::StreamPage { records, bookmark: page.bookmark };
            }
            router.finish();
        })
    }

    fn stream_pages_unrouted(
        &self,
        context: Option<&HashMap<String, Value>>,
        range_filter: Option<String>,
        // Records per emitted page for the bounded-memory CSV path (#626).
        // `0` is the house "no batching" sentinel. Ignored by the HTTP-paged
        // paths, which chunk on upstream page boundaries.
        csv_page_size: usize,
        // The `requests:` entry this stream reads, for its own start bookmark.
        entry: Option<String>,
    ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::StreamPage, FaucetError>> + Send + '_>> {
        // Clone the context into an owned map so it can live inside the
        // `async_stream` generator without borrowing from the caller.
        let owned_context: Option<HashMap<String, Value>> = context.cloned();

        Box::pin(async_stream::try_stream! {
            // Async-job lifecycle (#514/#623): submit → poll → resolve the fetch
            // URL once, then stream one `StreamPage` per locator-paged result set
            // (#557) instead of buffering the entire extract into a single page.
            // Size-based routing (#629): when the object is small enough, skip
            // the job's async floor entirely and fall through to the ordinary
            // paginated read below. Decided per run from a probe rather than
            // from a guess baked into the config, because which objects are
            // "small" changes.
            let take_async_job = match self.config.async_job.as_ref() {
                None => false,
                Some(job) => match job.sync_routing() {
                    None => true,
                    Some((threshold, probe)) => {
                        let rows = self.probe_row_count(probe).await?;
                        let small = rows < threshold;
                        tracing::info!(
                            rows,
                            threshold,
                            path = %if small { "synchronous" } else { "async job" },
                            "rest: routed by row count"
                        );
                        !small
                    }
                },
            };
            if let Some(job) = self.config.async_job.as_ref().filter(|_| take_async_job) {
                // Capture the incremental bookmark (#630) BEFORE submitting, so it
                // reflects the query's start time (conservative — a small re-read
                // overlap next run, deduped by an upsert sink). `None` for full-table.
                let new_bookmark = self.async_job_new_bookmark();
                let Some(fetch_url) = self.prepare_async_job().await? else {
                    yield faucet_core::StreamPage { records: Vec::new(), bookmark: new_bookmark };
                    return;
                };
                let mut locator: Option<String> = None;
                let mut walk = LocatorWalk::new(job, self.config.max_pages);
                let walk_end;
                loop {
                    // Send the locator (when we have one) as the configured query param.
                    let mut query = job.fetch.query.clone();
                    if let (Some(loc), Some(param)) = (&locator, &job.fetch.locator_param) {
                        query.insert(param.clone(), loc.clone());
                    }
                    // Bounded-memory CSV (#626). A locator page is one HTTP
                    // response, and for a Bulk extract that response *is* the
                    // whole object — 3.96 GB peak for 838k rows once it is
                    // buffered and turned into one `Vec<Value>`. When the decode
                    // chain is a bare `parse: csv`, decode straight off the body
                    // and emit `batch_size` pages, so peak memory is one page.
                    //
                    // Requires the locator to come from a **header**: reading it
                    // from the body would need the parsed document this path
                    // deliberately never materializes.
                    let plan = crate::decode::csv_stream_plan(&self.config.decode)
                        .filter(|_| job.fetch.locator_body.is_none());
                    // Each branch returns the response headers (for the locator
                    // advance) and, for the buffered path only, the parsed body.
                    let jsonl_stream = self.config.decode.is_empty()
                        && self.config.response_format == crate::config::ResponseFormat::Jsonl
                        && job.fetch.locator_body.is_none();
                    let (body_value, resp_headers) = if jsonl_stream {
                        // JSONL (#768): decode line by line off the body so a
                        // multi-GB bulk result is never held whole.
                        let resp = self
                            .job_request_response(
                                "fetch",
                                &job.fetch.method,
                                &fetch_url,
                                &job.fetch.headers,
                                &query,
                                job.fetch.json.as_ref(),
                            )
                            .await
                            .map_err(|e| fetch_url_error(e, job))?;
                        let resp_headers_streamed = resp.headers().clone();
                        let reader = line_capped_body(
                            resp.bytes_stream(),
                            self.stream_client.max_response_bytes(),
                        );
                        let mut pages = Box::pin(crate::format::jsonl_reader_to_value_pages(
                            reader,
                            csv_page_size,
                        ));
                        use futures::StreamExt as _;
                        let mut emitted = false;
                        while let Some(page) = pages.next().await {
                            emitted = true;
                            yield faucet_core::StreamPage { records: page?, bookmark: None };
                        }
                        if !emitted {
                            yield faucet_core::StreamPage { records: Vec::new(), bookmark: None };
                        }
                        (None, resp_headers_streamed)
                    } else if let Some(plan) = plan {
                        let resp = self
                            .job_request_response(
                                "fetch",
                                &job.fetch.method,
                                &fetch_url,
                                &job.fetch.headers,
                                &query,
                                job.fetch.json.as_ref(),
                            )
                            .await
                            .map_err(|e| fetch_url_error(e, job))?;
                        // Read the locator before the body is consumed.
                        let resp_headers_streamed = resp.headers().clone();
                        let reader = line_capped_body(
                            resp.bytes_stream(),
                            self.stream_client.max_response_bytes(),
                        );
                        let mut pages =
                            Box::pin(crate::format::csv_reader_to_value_pages_with_nulls(
                                reader,
                                crate::format::CsvDialect {
                                    delimiter: plan.delimiter,
                                    has_headers: plan.has_headers,
                                    quote: self.config.csv_quote,
                                },
                                csv_page_size,
                                self.config.csv_null_values.clone(),
                            ));
                        use futures::StreamExt as _;
                        let mut emitted = false;
                        while let Some(page) = pages.next().await {
                            let records = page?;
                            emitted = true;
                            yield faucet_core::StreamPage { records, bookmark: None };
                        }
                        // A header-only (or empty) result still produces one
                        // page, matching the buffered path: every locator fetch
                        // yields at least one `StreamPage`, so a downstream that
                        // counts pages per fetch sees the same thing either way.
                        if !emitted {
                            yield faucet_core::StreamPage {
                                records: Vec::new(),
                                bookmark: None,
                            };
                        }
                        (None, resp_headers_streamed)
                    } else {
                        let (bytes, resp_headers_buffered) = self
                            .job_request_bytes(
                                "fetch",
                                &job.fetch.method,
                                &fetch_url,
                                &job.fetch.headers,
                                &query,
                                job.fetch.json.as_ref(),
                            )
                            .await
                            .map_err(|e| fetch_url_error(e, job))?;
                        let (records, body_value) =
                            self.parse_fetch_page(&bytes, job).await?;
                        // Stream this locator page immediately — peak memory is
                        // O(one page), not O(whole extract). Per-page bookmark
                        // stays `None`; the incremental bookmark is emitted once
                        // at the end.
                        yield faucet_core::StreamPage { records, bookmark: None };
                        (body_value, resp_headers_buffered)
                    };

                    // Advance to the next locator; stop when it is absent, empty,
                    // `"null"`, or repeats (loop guard) — matching the previous
                    // buffering behavior.
                    if job.fetch.locator_body.is_some() && body_value.is_none() {
                        // `validate` refuses this; a library caller that skipped it
                        // must not read one page and call it the whole result.
                        Err(FaucetError::Source(
                            "async_job: `fetch.locator_body` needs a parsed JSON response body, \
                             but this page produced none"
                                .into(),
                        ))?;
                    }
                    let next = next_locator(&resp_headers, body_value.as_ref(), job);
                    match walk.step(locator.as_deref(), next)? {
                        LocatorStep::Next(loc) => locator = Some(loc),
                        other => {
                            walk_end = other;
                            break;
                        }
                    }
                }
                let new_bookmark = self.locator_end(&walk_end, walk.pages, new_bookmark)?;
                // Incremental (#630): emit the run-start bookmark on a final empty
                // page so the pipeline persists it after the sink confirms — the
                // next run injects `WHERE <key> > <this>` and pulls only the delta.
                if let Some(bm) = new_bookmark {
                    yield faucet_core::StreamPage { records: Vec::new(), bookmark: Some(bm) };
                }
                return;
            }

            // Resolve the effective start-bookmark once at the top of the stream.
            // A runtime override (applied via `Source::apply_start_bookmark` —
            // typically by the pipeline reading from a `StateStore`) takes
            // precedence over the static config value.
            let effective_start: Option<Value> = self.entry_start(entry.as_deref()).await;
            let replication_bind = self.resolved_bind(effective_start.as_ref())?;


            // #527: build the pass plan. Without a `window:` block this is a
            // single "unbounded" pass with the classic record-derived bookmark.
            // With one, each rolling `[start, end)` window is its own pass whose
            // bookmark is the window's end boundary — so a mid-sweep crash resumes
            // from the last completed window (per-window durability).
            let windowed = self.config.window.is_some();
            let passes: Vec<Option<faucet_core::Window>> = if let Some(win) = &self.config.window {
                let start_val = effective_start.clone().ok_or_else(|| {
                    FaucetError::Config(
                        "rest: `window` slicing requires a start bookmark (from a `state:` store) \
                         or `start_replication_value` to anchor the first window".into(),
                    )
                })?;
                let start_instant = faucet_core::parse_instant(&start_val)?;
                let now = self.run_now();
                let step = win.step_duration()?;
                let lookback = win.lookback_duration()?;
                let (windows, truncated) = faucet_core::enumerate_windows_granular(
                    start_instant,
                    now,
                    step,
                    lookback,
                    win.max_windows,
                    win.granularity_duration()?,
                );
                if truncated {
                    tracing::warn!(
                        max_windows = win.max_windows,
                        "window slicing hit `max_windows`; this run's sweep is truncated — the next \
                         run resumes from the last completed window"
                    );
                }
                if windows.is_empty() {
                    tracing::debug!(
                        "window slicing: the bookmark is at or ahead of now; nothing to fetch"
                    );
                }
                windows.into_iter().map(Some).collect()
            } else {
                vec![None]
            };

            for pass in passes {
                // The window bounds every request of this pass carries — local to
                // this stream, so concurrent partitions never see each other's.
                let mut pass_window_binds: Vec<ResolvedBind> =
                    replication_bind.iter().cloned().collect();
                if let Some(w) = &pass {
                    pass_window_binds.extend(
                        self.config
                            .window
                            .as_ref()
                            .expect("a window pass implies a `window:` block")
                            .render_binds(w)?
                            .into_iter()
                            .map(|(bind, rendered)| ResolvedBind::window(bind, rendered)),
                    );
                }

                // The bookmark this pass persists on its final page: the window's
                // end (a half-open boundary, so resume neither gaps nor overlaps)
                // for a windowed pass, or the record-derived running max for the
                // classic unbounded pass.
                let window_bookmark: Option<Value> =
                    pass.as_ref().map(|w| Value::String(w.end.to_rfc3339()));

                let mut state = PaginationState {
                    allow_repeated_pages: self.config.allow_repeated_pages,
                    ..PaginationState::default()
                };
                // #547: on resume, seed the stored cursor into the first request
                // (query param for `Cursor`, body field for `CursorInBody`).
                if self.config.persist_cursor
                    && let Some(seed) = effective_start.as_ref()
                {
                    state.seed_cursor_value(seed);
                }
                let mut pages_fetched = 0usize;
                let mut running_max: Option<Value> = effective_start.clone();
                // Until a page observes a value, `running_max` is the seed.
                let mut running_is_seed = running_max.is_some();
                // #547: the terminal cursor to persist as this run's bookmark.
                let mut running_cursor: Option<Value> = effective_start.clone();
                let mut bookmark_emitted = false;
                let mut end = PassEnd::Complete;

                loop {
                    if let Some(max) = self.config.max_pages
                        && pages_fetched >= max
                    {
                        tracing::warn!(
                            max_pages = max,
                            "max_pages reached before the feed signalled its last page"
                        );
                        end = PassEnd::Truncated(Truncation::MaxPages { max });
                        self.truncated_passes
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        break;
                    }

                    let mut params = self.config.query_params.clone();
                    self.config.pagination.apply_params(&mut params, &state);

                    // Key-range partition filter: the first request of a range
                    // carries the half-open PK `$filter`; `@odata.nextLink`
                    // preserves it on every subsequent page, so it is applied once.
                    if let Some(range_filter) = range_filter.as_deref() {
                        let combined = match params.get("$filter") {
                            Some(existing) if !existing.is_empty() => {
                                format!("({existing}) and {range_filter}")
                            }
                            _ => range_filter.to_string(),
                        };
                        params.insert("$filter".to_string(), combined);
                    }

                    let url_override = match &self.config.pagination {
                        PaginationStyle::LinkHeader | PaginationStyle::NextLinkInBody { .. } => {
                            state.next_link.clone()
                        }
                        _ => None,
                    };

                    // Body-carrying pagination (CursorInBody / OffsetInBody /
                    // RecordFieldCursor into:body): fields injected into the
                    // request JSON body for this page.
                    let body_params = self.config.pagination.body_params(&state);

                    let params_clone = params.clone();
                    let ctx_ref = owned_context.as_ref();
                    let is_first_page = pages_fetched == 0;
                    // The resolved policy (an injected `resilience:` policy when the
                    // legacy fields are untouched) sets the retry budget + base
                    // backoff; rate limits keep their own budget.
                    let (body, resp_headers) = with_matcher_scope(
                        self.call_ctx(self.retry_policy.max_attempts.saturating_sub(1))
                            .call("page", || {
                                self.execute_request(
                                    &params_clone,
                                    url_override.as_deref(),
                                    ctx_ref,
                                    is_first_page,
                                    &body_params,
                                    &pass_window_binds,
                                )
                            }),
                    )
                    .await?;

                    let mut body = body;
                    let raw_records = self.take_page(&mut body)?;
                    let raw_count = raw_records.len();
                    state.current_records_fingerprint =
                        if self.config.pagination.reads_page_fingerprint() {
                            // With a `rows_path`, the upstream rows are the page:
                            // a parent with no children projects to nothing, so
                            // projected records alone would call two different
                            // pages identical.
                            Some(match self.config.pagination.rows_path() {
                                Some(rp) => crate::pagination::rows_fingerprint(&body, rp)?,
                                None => crate::pagination::records_fingerprint(&raw_records),
                            })
                        } else {
                            None
                        };

                    // #554: derive this page's keyset cursor (max/min of the
                    // configured field) from every record the page returned, before
                    // the incremental filter drops old ones — a page of only-old
                    // rows must still move the cursor. A no-op for every
                    // non-RecordFieldCursor style.
                    // An `inclusive` keyset also drops the rows the server
                    // re-returned at the boundary value (counted in `raw_count`,
                    // which the short-page rule still reads).
                    let raw_records = self
                        .config
                        .pagination
                        .keyset_page(raw_records, &mut state);

                    // #547: track the terminal cursor to persist as the bookmark.
                    if self.config.persist_cursor
                        && let Some(path) = self.config.pagination.cursor_path()
                        && let Some(cursor) = jsonpath_first_value(&body, path)
                    {
                        match &cursor {
                            Value::Null => {}
                            Value::String(s) if s.is_empty() => {}
                            _ => running_cursor = Some(cursor),
                        }
                    }

                    // Client-side incremental filter. Skipped for windowed passes:
                    // the server already bounds each window, and filtering by the
                    // overall start would drop `lookback` rows that fall before it.
                    let filtered = !windowed
                        && self.config.replication_method == ReplicationMethod::Incremental
                        && effective_start.is_some();
                    let records = match effective_start.as_ref() {
                        Some(start) if filtered => self.filter_incremental_page(raw_records, start)?,
                        _ => raw_records,
                    };

                    // Track the running max replication value across pages so the
                    // final page of an unbounded pass can carry the consolidated
                    // bookmark. When the replication bind declares `advance_from`,
                    // the next bookmark is read from that JSONPath in the response
                    // body (#513); otherwise it is `max(record[replication_key])`.
                    // Windowed passes ignore this — their bookmark is the window end.
                    if !windowed
                        && self.config.replication_method == ReplicationMethod::Incremental
                    {
                        let page_max: Option<Value> = match self
                            .config
                            .replication_bind
                            .as_ref()
                            .and_then(|b| b.advance_from.as_deref())
                        {
                            Some(path) => faucet_core::util::extract_records(&body, Some(path))
                                .ok()
                                .and_then(|vs| vs.into_iter().next()),
                            None => self.page_replication_max(&records, !filtered),
                        };
                        if let Some(page_max) = page_max {
                            running_max = Some(match running_max.take() {
                                Some(prev) if running_is_seed => {
                                    faucet_core::replication::max_over_seed(prev, page_max)
                                }
                                Some(prev) => max_value(prev, page_max),
                                None => page_max,
                            });
                            running_is_seed = false;
                        }
                    }


                    // Advance pagination state to learn whether there is a next
                    // page BEFORE yielding the current one. This way the bookmark
                    // is only attached to pages where `has_next == false`, and we
                    // never pre-fetch the next page just to classify the current
                    // one as "final" (which would prevent early exit in callers
                    // such as `fetch_partition` with `max_records`).
                    let has_next = self
                        .config
                        .pagination
                        .advance(&body, &resp_headers, &mut state, raw_count)?;
                    pages_fetched += 1;

                    if state.cycle {
                        end = PassEnd::Truncated(Truncation::Cycle);
                        self.truncated_passes
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        yield faucet_core::StreamPage { records, bookmark: None };
                        break;
                    }
                    if has_next {
                        // Intermediate page — yield without bookmark so the
                        // pipeline does not persist a partial checkpoint.
                        yield faucet_core::StreamPage { records, bookmark: None };
                    } else if state.current_page_is_duplicate {
                        // A page-number echo: the server re-returned its last
                        // page. DROP it (do not emit the repeated records to the
                        // sink) and stop (#321 L1), but classify the pass as
                        // truncated: a server that ignores the page parameter
                        // looks the same as a clamp, so an incremental pass must
                        // not keep a record-derived bookmark over rows it may
                        // never have read. The trailing checkpoint decides.
                        end = PassEnd::Truncated(Truncation::RepeatedCursor);
                        self.truncated_passes
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        break;
                    } else {
                        // Final page of this pass — attach the pass bookmark.
                        let bookmark = if self.config.persist_cursor {
                            running_cursor.clone()
                        } else if windowed {
                            window_bookmark.clone()
                        } else {
                            running_max.clone()
                        };
                        bookmark_emitted = bookmark.is_some();
                        // File mode (`response_format: csv | excel`) downloads
                        // the whole tabular body in one response, so without
                        // this the entire sheet lands in a single page and the
                        // pipeline holds every record at once (#624). The
                        // bytes are still whole — there is no ranged parse of
                        // a CSV over HTTP — but the *parsed* page is bounded.
                        let chunk = self.file_mode_page_size(csv_page_size);
                        if let Some(size) = chunk.filter(|s| records.len() > *s) {
                            let mut rest = records.into_iter();
                            loop {
                                let part: Vec<Value> = rest.by_ref().take(size).collect();
                                let last = rest.len() == 0;
                                yield faucet_core::StreamPage {
                                    records: part,
                                    // Only the final chunk carries the
                                    // bookmark: a mid-file checkpoint would
                                    // claim progress the sink has not been
                                    // handed yet.
                                    bookmark: if last { bookmark.clone() } else { None },
                                };
                                if last {
                                    break;
                                }
                            }
                        } else {
                            yield faucet_core::StreamPage { records, bookmark };
                        }
                        break;
                    }

                    if let Some(delay) = self.config.request_delay {
                        self.calls.wait(delay).await?;
                    }
                }

                // Trailing checkpoint: if the pass loop exited without carrying the
                // bookmark on a real page (a duplicate-page stop, or a `max_pages`
                // truncation), emit one empty page carrying the pass bookmark so
                // progress still persists. A truncated pass keeps only a cursor
                // bookmark — it names the next unread page. A record-derived or
                // window bookmark would claim the unread pages, so none is kept,
                // and a windowed sweep stops here rather than letting a later
                // window's end skip past the rest of this one.
                let pass_bookmark = bookmark_after_pass(
                    end,
                    self.resume_rules(windowed),
                    if self.config.persist_cursor {
                        running_cursor.clone()
                    } else if windowed {
                        window_bookmark.clone()
                    } else {
                        running_max.clone()
                    },
                )
                .map_err(|t| self.pass_refusal(t))?;
                if !bookmark_emitted && pass_bookmark.is_some() {
                    yield faucet_core::StreamPage {
                        records: Vec::new(),
                        bookmark: pass_bookmark,
                    };
                }
                if end != PassEnd::Complete && windowed {
                    break;
                }
            }

        })
    }

    /// Run the full pagination loop for a single partition context.
    ///
    /// `max_records`: when `Some(n)`, stop collecting after `n` records
    /// (used for schema sampling).
    async fn fetch_partition(
        &self,
        context: Option<&HashMap<String, Value>>,
        max_records: Option<usize>,
        entry: Option<String>,
    ) -> Result<Vec<Value>, FaucetError> {
        self.fetch_partition_bookmarked(context, max_records, entry)
            .await
            .map(|(records, _)| records)
    }

    /// [`fetch_partition`](Self::fetch_partition) with the pass bookmark the
    /// streaming read would store.
    async fn fetch_partition_bookmarked(
        &self,
        context: Option<&HashMap<String, Value>>,
        max_records: Option<usize>,
        entry: Option<String>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        let mut all_records = Vec::new();
        let mut bookmark = None;
        let mut pages_fetched = 0usize;
        let mut pages =
            self.stream_pages_inner(context, None, faucet_core::DEFAULT_BATCH_SIZE, entry);

        // Poll the stream without requiring StreamExt (avoids extra dependency).
        loop {
            let page = std::future::poll_fn(|cx: &mut std::task::Context<'_>| {
                pages.as_mut().poll_next(cx)
            })
            .await;

            match page {
                Some(Ok(page)) => {
                    pages_fetched += 1;
                    if page.bookmark.is_some() {
                        bookmark = page.bookmark;
                    }
                    let records = page.records;
                    match max_records {
                        Some(limit) => {
                            let remaining = limit.saturating_sub(all_records.len());
                            all_records.extend(records.into_iter().take(remaining));
                            if all_records.len() >= limit {
                                break;
                            }
                        }
                        None => all_records.extend(records),
                    }
                }
                Some(Err(e)) => return Err(e),
                None => break,
            }
        }

        tracing::info!(
            stream = self.config.name.as_deref().unwrap_or("(unnamed)"),
            records = all_records.len(),
            pages = pages_fetched,
            "fetch complete"
        );
        Ok((all_records, bookmark))
    }

    /// Execute a request, transparently refreshing an inline OAuth2 /
    /// TokenEndpoint token once on a 401.
    ///
    /// The cached token's validity is tracked purely by the server-reported
    /// `expires_in` (and a token with no `expires_in` is cached as valid
    /// forever), so a *server-side* expiry surfaces only as a 401 on a real
    /// request. The documented contract is "valid until a 401 forces a
    /// refresh" — so on a 401 with an inline cached token we invalidate the
    /// cache and retry exactly once with a freshly-fetched token (F57). A shared
    /// provider is re-authenticated the same way on a 401 or on a status it
    /// declared in `reauth_statuses` (#511, #789 API-06).
    async fn execute_request(
        &self,
        params: &HashMap<String, String>,
        url_override: Option<&str>,
        path_context: Option<&HashMap<String, Value>>,
        is_first_page: bool,
        body_params: &[(String, Value)],
        window_binds: &[ResolvedBind],
    ) -> Result<(Value, HeaderMap), FaucetError> {
        let mut attempt = Attempt::default();
        match self
            .execute_request_once(
                params,
                url_override,
                path_context,
                is_first_page,
                body_params,
                window_binds,
                &mut attempt,
            )
            .await
        {
            // A rejection by another origin, reached through a redirect, says
            // nothing about this source's credential when it went out without
            // it (the origin is not a credential host).
            Err(e @ FaucetError::HttpStatus { .. }) if attempt.rejected_elsewhere => {
                tracing::debug!(
                    "a redirect target on another origin rejected the request; \
                     keeping the current credential"
                );
                Err(e)
            }
            Err(FaucetError::HttpStatus { status: 401, .. }) if self.uses_inline_cached_token() => {
                tracing::warn!(
                    "401 Unauthorized with a cached inline OAuth2/TokenEndpoint token; \
                     invalidating the token cache and retrying once with a fresh token"
                );
                self.invalidate_inline_token_cache().await;
                self.execute_request_once(
                    params,
                    url_override,
                    path_context,
                    is_first_page,
                    body_params,
                    window_binds,
                    &mut Attempt::default(),
                )
                .await
            }
            // A shared provider whose credential the server rejected — a 401, or
            // a status the provider declared (a multi-step flow's `reauth_on`,
            // #511) — is re-authenticated and the request retried once.
            Err(FaucetError::HttpStatus { status, .. }) if self.provider_wants_reauth(status) => {
                if let Some(provider) = &self.auth_provider {
                    tracing::warn!(
                        status,
                        "the server rejected the shared credential; \
                         re-authenticating and retrying once"
                    );
                    let stale = attempt
                        .sent
                        .take()
                        .unwrap_or(Credential::Token(String::new()));
                    let _ = provider.invalidate(&stale).await;
                }
                self.execute_request_once(
                    params,
                    url_override,
                    path_context,
                    is_first_page,
                    body_params,
                    window_binds,
                    &mut Attempt::default(),
                )
                .await
            }
            other => other,
        }
    }

    /// `true` when a shared provider should re-authenticate on `status`: a `401`
    /// (the server rejected the credential — it may have expired or been revoked
    /// before its client-side expiry, #789 API-06) or a status the provider
    /// declared in its `reauth_statuses`.
    fn provider_wants_reauth(&self, status: u16) -> bool {
        self.auth_provider
            .as_ref()
            .is_some_and(|p| status == 401 || p.reauth_statuses().contains(&status))
    }

    /// `true` when this source resolves its bearer token from one of the inline
    /// time-cached auth modes (no shared provider) — the only case where a 401
    /// should trigger a cache invalidation + retry (F57).
    fn uses_inline_cached_token(&self) -> bool {
        self.auth_provider.is_none()
            && matches!(
                self.config.auth,
                AuthSpec::Inline(Auth::OAuth2 { .. })
                    | AuthSpec::Inline(Auth::TokenEndpoint { .. })
            )
    }

    /// Invalidate whichever inline token cache backs the current auth mode, so
    /// the next request fetches a fresh token (F57).
    async fn invalidate_inline_token_cache(&self) {
        match &self.config.auth {
            AuthSpec::Inline(Auth::OAuth2 { .. }) => self.token_cache.invalidate().await,
            AuthSpec::Inline(Auth::TokenEndpoint { .. }) => {
                self.token_endpoint_cache.invalidate().await
            }
            _ => {}
        }
    }

    /// Resolve the server-side push-down binding for this run:
    /// `(target, name, rendered-value)`. Returns `None` when no `replication_bind`
    /// is configured or there is no bookmark yet (first run — a full pull).
    fn resolved_bind(&self, bookmark: Option<&Value>) -> Result<Option<ResolvedBind>, FaucetError> {
        let Some(bind) = &self.config.replication_bind else {
            return Ok(None);
        };
        match bookmark {
            Some(bm) => Ok(Some(ResolvedBind {
                target: bind.into,
                name: bind.name.clone(),
                path: bind.path.clone(),
                value_type: bind.value_type,
                rendered: if bind.into == faucet_core::BindTarget::Path {
                    bind.render_path(bm)?
                } else {
                    bind.render(bm)?
                },
            })),
            None => Ok(None),
        }
    }

    /// Build + send one job-lifecycle request (auth via `metadata_headers`,
    /// plus the connector's static headers and the request's own headers/query/
    /// json). Returns the raw response bytes; errors on non-2xx.
    async fn job_request_bytes(
        &self,
        op: &'static str,
        method: &str,
        url: &str,
        headers: &HashMap<String, String>,
        query: &HashMap<String, String>,
        json: Option<&Value>,
    ) -> Result<(Vec<u8>, HeaderMap), FaucetError> {
        // Retry the request *and* the body read as one unit — a transient 502
        // on poll #40 of a 30-minute bulk job must not discard the whole
        // submitted job, and a connection dropped mid-body is retried the same
        // way the pagination path retries a page. Same policy knobs as the
        // pagination runner.
        with_matcher_scope(
            self.call_ctx(self.retry_policy.max_attempts.saturating_sub(1))
                .call(op, || async {
                    let resp = self
                        .job_request_response_once(op, method, url, headers, query, json, false)
                        .await?;
                    let status = resp.status().as_u16();
                    let resp_headers = resp.headers().clone();
                    let bytes = self.client.bytes(resp).await?;
                    if let Some(e) =
                        self.classify_success_response(status, url, &resp_headers, &bytes)
                    {
                        return Err(e);
                    }
                    Ok((bytes, resp_headers))
                }),
        )
        .await
    }

    /// Send a fetch request and return the raw [`reqwest::Response`] with its body
    /// **unconsumed** — the caller reads headers (e.g. the locator header) and
    /// then streams the body. Retries the request itself under the shared
    /// policy; a failure *while streaming the body* is not retried here (the
    /// caller owns what has already been consumed downstream). Note a retried
    /// submit may orphan a job the server created before the failure — harmless
    /// (never fetched, expires server-side) and at-least-once-consistent.
    async fn job_request_response(
        &self,
        op: &'static str,
        method: &str,
        url: &str,
        headers: &HashMap<String, String>,
        query: &HashMap<String, String>,
        json: Option<&Value>,
    ) -> Result<reqwest::Response, FaucetError> {
        with_matcher_scope(
            self.call_ctx(self.retry_policy.max_attempts.saturating_sub(1))
                .call(op, || {
                    self.job_request_response_once(op, method, url, headers, query, json, true)
                }),
        )
        .await
    }

    /// One unretried attempt — the shared request-building core of
    /// [`job_request_bytes`](Self::job_request_bytes) /
    /// [`job_request_response`](Self::job_request_response).
    #[allow(clippy::too_many_arguments)]
    async fn job_request_response_once(
        &self,
        op: &'static str,
        method: &str,
        url: &str,
        headers: &HashMap<String, String>,
        query: &HashMap<String, String>,
        json: Option<&Value>,
        streamed: bool,
    ) -> Result<reqwest::Response, FaucetError> {
        let m = reqwest::Method::from_bytes(method.to_uppercase().as_bytes()).map_err(|_| {
            FaucetError::Config(format!("async_job: invalid HTTP method '{method}'"))
        })?;
        // Precedence: static config headers (base) < auth < this request's own
        // headers — so an auth header always wins over a same-named config one.
        let mut hdrs = self.static_headers.clone();
        if crate::url_util::credentials_allowed(
            &self.config.base_url,
            url,
            &self.config.trusted_hosts,
        )? {
            for (k, v) in self.metadata_headers(url).await?.iter() {
                hdrs.insert(k.clone(), v.clone());
            }
        } else {
            crate::url_util::retain_cross_origin_safe(&mut hdrs);
        }
        for (k, v) in headers {
            insert_sensitive_header(&mut hdrs, k, v)?;
        }
        let client = if streamed {
            &self.stream_client
        } else {
            &self.client
        };
        let mut req = client.request(m, url).headers(hdrs);
        if !query.is_empty() {
            let pairs: Vec<(&str, &str)> = query
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            req = req.query(&pairs);
        }
        if let Some(j) = json {
            req = req.json(j);
        }
        // Counted here, at the one unretried attempt, so a retried call counts
        // again — a retry is a real round trip against the API's quota (#638).
        self.roundtrip(op);
        // Transport errors stay typed (`FaucetError::Http`) so the shared retry
        // runner's `is_retriable` classification sees connect/timeout failures —
        // stringifying them into `Source(...)` would silently make every
        // transient network blip fatal to a 30-minute bulk job.
        let resp = client.send(req).await?;
        let status = resp.status();
        if !status.is_success() && !self.config.retry_on_response.is_empty() {
            let headers = resp.headers().clone();
            let text = faucet_core::http::bounded_error_text(resp, RETRY_RULE_BODY_MAX).await;
            if let Some(e) = self.classify_retry_response(status.as_u16(), url, &headers, &text) {
                return Err(e);
            }
            return Err(FaucetError::HttpStatus {
                status: status.as_u16(),
                url: url.to_string(),
                body: format!("async_job: {url} returned HTTP {}", status.as_u16()),
            });
        }
        if status.is_success() && !self.has_success_rules() {
            self.reset_matcher_hits();
        }
        if !status.is_success() {
            return Err(FaucetError::HttpStatus {
                status: status.as_u16(),
                url: url.to_string(),
                body: format!("async_job: {url} returned HTTP {}", status.as_u16()),
            });
        }
        Ok(resp)
    }

    async fn job_request_json(
        &self,
        op: &'static str,
        method: &str,
        url: &str,
        headers: &HashMap<String, String>,
        query: &HashMap<String, String>,
        json: Option<&Value>,
    ) -> Result<Value, FaucetError> {
        let (bytes, _headers) = self
            .job_request_bytes(op, method, url, headers, query, json)
            .await?;
        faucet_core::fidelity::from_slice(&bytes)
            .map_err(|e| FaucetError::Source(format!("async_job: {url} returned non-JSON: {e}")))
    }

    /// Run the async-job lifecycle up to resolving the fetch URL (#514): submit
    /// → poll-to-terminal → resolve `fetch.url` / `fetch.url_from`. The caller
    /// then fetches the (possibly locator-paged, #557) result and streams one
    /// [`faucet_core::StreamPage`] per locator page, rather than buffering the
    /// whole extract into a single page (#623).
    /// Incremental replication for the async-job path (#630): if replicating
    /// incrementally with a start bookmark (from the state store via
    /// `apply_start_bookmark`, else `start_replication_value`), return a clone of
    /// the submit body with `WHERE <replication_key> > <bookmark>` injected into
    /// its `query`. Returns `None` (→ unmodified submit, full export) on the first
    /// run, for full-table replication, or when there is no `query` to amend.
    async fn incremental_submit_json(
        &self,
        job: &crate::async_job::AsyncJobConfig,
    ) -> Result<Option<Value>, FaucetError> {
        let start = self.entry_start(None).await;
        // Template mode (#768) always renders — `initial` when there is no
        // bookmark — so the placeholder never reaches the server verbatim.
        if let Some(inc) = job
            .incremental
            .as_ref()
            .filter(|i| i.inject.mode == crate::async_job::InjectMode::Template)
        {
            let Some(submit) = job.submit.json.as_ref() else {
                return Ok(None);
            };
            let filter = crate::async_job::render_filter(&inc.inject, start.as_ref())?;
            return Ok(Some(crate::async_job::substitute_in_value(
                submit,
                crate::async_job::FILTER_PLACEHOLDER,
                &filter,
            )));
        }
        if self.config.replication_method != ReplicationMethod::Incremental {
            return Ok(None);
        }
        let (Some(key), Some(start), Some(submit), Some(query)) = (
            self.config.replication_key.as_ref(),
            start,
            job.submit.json.as_ref(),
            job.submit_query(),
        ) else {
            return Ok(None);
        };
        let predicate = format!("{key} > {}", sql_literal(&start));
        let mut cloned = submit.clone();
        let Some(slot) = cloned.pointer_mut(&job.query_path) else {
            return Ok(None);
        };
        *slot = Value::String(inject_sql_predicate(query, &predicate));
        Ok(Some(cloned))
    }

    /// The bookmark to persist after an incremental async-job run: the run's
    /// start time (RFC3339) **minus the `lookback` margin**. Using the start
    /// time (not `max(replication_key)` scraped from the rows) keeps this
    /// native/streaming-compatible — no row parsing; the subtracted margin
    /// makes it safe against a client clock running ahead of the server, which
    /// would otherwise permanently exclude records stamped in the skew gap
    /// from every future `key > bookmark` predicate. The cost is a bounded
    /// re-read overlap next run (deduped by an upsert sink). `None` for
    /// full-table replication, and `None` when the submit body has no
    /// amendable `query` — a bookmark that advances while every run stays a
    /// full export would be a lie (`validate()` rejects that config shape;
    /// this is the backstop for callers that skipped validation).
    fn async_job_new_bookmark(&self) -> Option<Value> {
        if self.config.replication_method != ReplicationMethod::Incremental {
            return None;
        }
        let job = self.config.async_job.as_ref()?;
        let pushes_down = match job.inject_mode() {
            crate::async_job::InjectMode::Template => true,
            crate::async_job::InjectMode::Sql => {
                self.config.replication_key.is_some() && job.supports_incremental_query()
            }
        };
        if !pushes_down {
            return None;
        }
        let now = self.run_now() - job.lookback_duration();
        Some(Value::String(
            now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        ))
    }

    /// Submit the job and return its id. A `submit_errors` match fails with the
    /// server's messages; a "busy" match is retried until `retry_timeout_secs`
    /// (#768 — some APIs allow one bulk export job per account at a time).
    async fn submit_async_job(
        &self,
        job: &crate::async_job::AsyncJobConfig,
        submit_url: &str,
        submit_json: Option<&Value>,
    ) -> Result<String, FaucetError> {
        let started = tokio::time::Instant::now();
        loop {
            let body = self
                .job_request_json(
                    "submit",
                    &job.submit.method,
                    submit_url,
                    &job.submit.headers,
                    &job.submit.query,
                    submit_json,
                )
                .await?;
            let errors = job
                .submit_errors
                .as_ref()
                .map(|se| (se, crate::async_job::error_messages(&body, &se.path)))
                .filter(|(_, msgs)| !msgs.is_empty());
            let Some((se, msgs)) = errors else {
                return jsonpath_first_string(&body, &job.job_id).ok_or_else(|| {
                    FaucetError::Source(format!(
                        "async_job: submit response had no job id at '{}'",
                        job.job_id
                    ))
                });
            };
            let joined = msgs.join("; ");
            let waited = started.elapsed();
            let limit = Duration::from_secs(se.retry_timeout_secs);
            if !se.is_busy(&msgs) {
                return Err(FaucetError::Source(format!(
                    "async_job: submit was rejected: {joined}"
                )));
            }
            if waited >= limit {
                return Err(FaucetError::Source(format!(
                    "async_job: submit still rejected as busy after {}s: {joined}",
                    se.retry_timeout_secs
                )));
            }
            tracing::warn!(
                reason = %joined,
                retry_in_secs = se.retry_interval_secs,
                "async_job: submit rejected while another job runs; retrying"
            );
            let wait = Duration::from_secs(se.retry_interval_secs).min(limit - waited);
            self.calls.wait(wait).await?;
        }
    }

    async fn prepare_async_job(&self) -> Result<Option<String>, FaucetError> {
        use crate::async_job::{JobOutcome, resolve_url, substitute_job_id};
        let job = self
            .config
            .async_job
            .as_ref()
            .expect("run_async_job called with async_job set");
        let base = &self.config.base_url;

        // 1) Submit → capture the job id. Incremental (#630): inject a
        // `WHERE <replication_key> > <bookmark>` predicate into the submit query
        // when replicating incrementally with a start bookmark; falls back to the
        // unmodified submit body on the first run / full-table.
        let submit_url = resolve_url(base, job.submit.url.as_deref().unwrap_or_default());
        let injected = self.incremental_submit_json(job).await?;
        let submit_json = injected.as_ref().or(job.submit.json.as_ref());
        let job_id = self.submit_async_job(job, &submit_url, submit_json).await?;

        // 2) Poll until a terminal state (with interval + timeout).
        let poll_url = resolve_url(base, &substitute_job_id(&job.poll.url, &job_id));
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_secs(job.poll.timeout_secs);
        // Exponential poll backoff: start small so a job that finishes seconds
        // after submit is noticed in ~1s, doubling up to `interval_secs` (the
        // cap) so a long-running job doesn't hammer the API. `interval_secs` is
        // the ceiling, not a fixed wait — a fixed 15s made an instant job take
        // ~15s of dead poll-wait.
        let poll_cap = poll_cap(job.poll.interval_secs);
        let mut poll_delay = std::cmp::min(
            std::time::Duration::from_secs(POLL_BACKOFF_BASE_SECS),
            poll_cap,
        );
        // Retain the last poll response so `fetch.url_from` (#543) can source the
        // download URL from the terminal (success) poll body.
        let poll_json = job
            .poll
            .json
            .as_ref()
            .map(|j| crate::async_job::substitute_job_id_value(j, &job_id));
        let last_poll_body: Value = loop {
            let body = self
                .job_request_json(
                    "poll",
                    &job.poll.method,
                    &poll_url,
                    &job.poll.headers,
                    &job.poll.query,
                    poll_json.as_ref(),
                )
                .await?;
            // An explicit `null` is a status not set yet (a queued job), so it
            // keeps polling; a path matching nothing, or a non-scalar, fails.
            let status = poll_status(&body, &job.status.path)?;
            let outcome = match &status {
                Some(s) => job.status.classify(s),
                None => JobOutcome::Pending,
            };
            let status = status.unwrap_or_else(|| "null".to_string());
            match outcome {
                JobOutcome::Success => break body,
                JobOutcome::Failure => {
                    let detail = job
                        .status
                        .error_path
                        .as_deref()
                        .map(|p| crate::async_job::error_messages(&body, p).join("; "))
                        .filter(|d| !d.is_empty())
                        .map(|d| format!(" (error: {d})"))
                        .unwrap_or_default();
                    return Err(FaucetError::Source(format!(
                        "async_job: job failed with status '{status}'{detail}"
                    )));
                }
                JobOutcome::Pending => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(FaucetError::Source(format!(
                            "async_job: polling timed out after {}s (last status '{status}')",
                            job.poll.timeout_secs
                        )));
                    }
                    self.calls.wait(poll_delay).await?;
                    poll_delay = next_poll_delay(poll_delay, poll_cap);
                }
            }
        };

        // 3) Resolve the fetch URL (#543): from the poll body via `url_from`, or
        // by rendering the templated `url`. Exactly one is set (validated).
        let fetch_url = match (&job.fetch.url_from, &job.fetch.url) {
            (Some(path), _) => {
                // An explicit `null` is an empty result (a bulk export
                // job that matched nothing), not a misconfigured path.
                if jsonpath_first_value(&last_poll_body, path).is_some_and(|v| v.is_null()) {
                    tracing::info!(
                        url_from = %path,
                        "async_job: completed with no result file; zero records"
                    );
                    return Ok(None);
                }
                let resolved = jsonpath_first_string(&last_poll_body, path).ok_or_else(|| {
                    FaucetError::Source(format!(
                        "async_job: fetch.url_from '{path}' matched no string in the poll response"
                    ))
                })?;
                resolve_url(base, &resolved)
            }
            (None, Some(url)) => resolve_url(base, &substitute_job_id(url, &job_id)),
            (None, None) => {
                return Err(FaucetError::Config(
                    "async_job: `fetch` requires exactly one of `url` or `url_from`".into(),
                ));
            }
        };

        // Steps 1-3 done; the caller fetches the (locator-paged) result and
        // streams it page-by-page. See `stream_pages_inner` (#623).
        Ok(Some(fetch_url))
    }

    /// Parse one async-job fetch page into records, returning the parsed JSON
    /// body too (for `locator_body` extraction) when the result is JSON. Mirrors
    /// the single-fetch parsing: a `decode:` pipeline wins, else `response_format`
    /// (JSON honouring `fetch.records_path` or the source `records_path`).
    async fn parse_fetch_page(
        &self,
        bytes: &[u8],
        job: &crate::async_job::AsyncJobConfig,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        if !self.config.decode.is_empty() {
            let records = crate::decode::run_decode_with_csv(
                bytes,
                &self.config.decode,
                &self.config.csv_null_values,
                self.config.csv_quote,
            )
            .await?;
            return Ok((records, None));
        }
        match self.config.response_format {
            crate::config::ResponseFormat::Json => {
                let v: Value = faucet_core::fidelity::from_slice(bytes).map_err(|e| {
                    FaucetError::Source(format!("async_job: result is not JSON: {e}"))
                })?;
                let records = match job.fetch.records_path.as_deref() {
                    Some(rp) => extract::extract_records(&v, Some(rp))?,
                    None => self.extract_page(&v)?,
                };
                Ok((records, Some(v)))
            }
            crate::config::ResponseFormat::Csv => {
                let records = crate::format::parse_csv_with_nulls(
                    bytes,
                    crate::format::CsvDialect {
                        delimiter: self.config.csv_delimiter,
                        has_headers: self.config.csv_has_headers,
                        quote: self.config.csv_quote,
                    },
                    &self.config.csv_null_values,
                )
                .await?;
                Ok((records, None))
            }
            crate::config::ResponseFormat::Excel => {
                let records = crate::format::parse_excel(
                    bytes,
                    self.config.excel_sheet.as_deref(),
                    self.config.excel_header_row,
                )?;
                Ok((records, None))
            }
            crate::config::ResponseFormat::Jsonl => Ok((crate::format::parse_jsonl(bytes)?, None)),
        }
    }

    /// Resolve auth headers for a non-paginated preflight request (OData
    /// `$metadata`). Applies a flow provider's header/cookie placements or its
    /// credential; else the inline auth (bearer via cache for OAuth2/token
    /// endpoint). Query/body placements and `ApiKeyQuery` are not applied here.
    async fn metadata_headers(&self, url: &str) -> Result<HeaderMap, FaucetError> {
        let mut headers = HeaderMap::new();
        if let Some(provider) = &self.auth_provider {
            let ra = provider
                .request_auth("GET", url, &std::collections::BTreeMap::new())
                .await?;
            if ra.is_empty() {
                credential_to_auth(provider.credential().await?).apply(&mut headers)?;
            } else {
                for p in ra.placements {
                    match p {
                        CredentialPlacement::Header { name, value } => {
                            insert_sensitive_header(&mut headers, &name, &value)?
                        }
                        CredentialPlacement::Cookie { name, value } => {
                            insert_header(&mut headers, "Cookie", &format!("{name}={value}"))?
                        }
                        _ => {}
                    }
                }
            }
        } else {
            match &self.config.auth {
                AuthSpec::Inline(Auth::OAuth2 {
                    token_url,
                    client_id,
                    client_secret,
                    scopes,
                    expiry_ratio,
                }) => {
                    let token = self
                        .token_cache
                        .get_or_refresh(
                            self.client.inner(),
                            token_url,
                            client_id,
                            client_secret,
                            scopes,
                            *expiry_ratio,
                        )
                        .await?;
                    Auth::Bearer { token }.apply(&mut headers)?;
                }
                AuthSpec::Inline(Auth::TokenEndpoint {
                    url: token_url,
                    method: token_method,
                    headers: token_headers,
                    body: token_body,
                    token_path,
                    expiry_path,
                    expiry_ratio,
                    encoding,
                    response_validator,
                }) => {
                    let token = self
                        .token_endpoint_cache
                        .get_or_refresh_with_encoding(
                            self.client.inner(),
                            token_url,
                            token_method,
                            token_headers,
                            token_body.as_ref(),
                            token_path,
                            expiry_path.as_deref(),
                            *expiry_ratio,
                            *encoding,
                            response_validator.as_ref(),
                        )
                        .await?;
                    Auth::Bearer { token }.apply(&mut headers)?;
                }
                AuthSpec::Inline(other) => other.apply(&mut headers)?,
                AuthSpec::Reference(_) => {}
            }
        }
        Ok(headers)
    }

    /// Execute a single HTTP request and return the response body and headers.
    ///
    /// - When `url_override` is `Some`, that full URL is used and query params
    ///   are **not** appended (Link header pagination encodes them in the URL).
    /// - When `path_context` is `Some`, `{key}` placeholders in `config.path`
    ///   are substituted with values from the context map (partition support).
    #[allow(clippy::too_many_arguments)]
    async fn execute_request_once(
        &self,
        params: &HashMap<String, String>,
        url_override: Option<&str>,
        path_context: Option<&HashMap<String, Value>>,
        is_first_page: bool,
        body_params: &[(String, Value)],
        window_binds: &[ResolvedBind],
        attempt: &mut Attempt,
    ) -> Result<(Value, HeaderMap), FaucetError> {
        let use_override = url_override.is_some();

        // #513 server-side push-down + #527 window slicing: the outgoing request
        // carries the bookmark binding (0 or 1) plus the current window's rendered
        // lower/upper bounds (0 or 2). They apply at the same four placement sites.
        let binds: Vec<ResolvedBind> = window_binds.to_vec();

        let query_btree: std::collections::BTreeMap<String, String> =
            params.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

        // #511 rich per-request auth: a flow provider may place credentials
        // across header/query/cookie/body and override the base-URL for this
        // session. When it contributes anything, it supersedes the plain
        // credential()/sign_request() path below.
        let mut base_url = self.config.base_url.clone();
        let mut ra_headers: Vec<(String, String)> = Vec::new();
        let mut ra_query: Vec<(String, String)> = Vec::new();
        let mut ra_cookies: Vec<(String, String)> = Vec::new();
        let mut ra_body: Vec<(String, String)> = Vec::new();
        let mut captured: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        let mut used_request_auth = false;
        if let Some(provider) = &self.auth_provider {
            let ra = provider
                .request_auth(self.config.method.as_str(), &base_url, &query_btree)
                .await?;
            if !ra.is_empty() {
                used_request_auth = true;
                // What a flow provider's `invalidate` compares against (#789 API-21).
                attempt.sent = Some(Credential::Token(
                    ra.captured
                        .get(FLOW_SESSION_KEY)
                        .cloned()
                        .unwrap_or_default(),
                ));
                if let Some(b) = ra.base_url {
                    base_url = b;
                }
                captured = ra.captured;
                for p in ra.placements {
                    match p {
                        CredentialPlacement::Header { name, value } => {
                            ra_headers.push((name, value))
                        }
                        CredentialPlacement::Query { name, value } => ra_query.push((name, value)),
                        CredentialPlacement::Cookie { name, value } => {
                            ra_cookies.push((name, value))
                        }
                        CredentialPlacement::BodyField { name, value } => {
                            ra_body.push((name, value))
                        }
                        _ => {}
                    }
                }
            }
        }

        // Build the URL (honouring any dynamic base-URL) and apply a `path`-target
        // push-down binding.
        let mut url = match url_override {
            Some(u) => u.to_string(),
            None => {
                let path = match path_context {
                    Some(ctx) => substitute_path(&self.config.path, ctx)?,
                    None => self.config.path.clone(),
                };
                format!("{}/{}", base_url, path.trim_start_matches('/'))
            }
        };
        for b in &binds {
            if b.target == BindTarget::Path {
                url = url.replace(&format!("{{{}}}", b.name), &b.rendered);
            }
        }
        // #567: substitute flow-captured `${name}` values into the URL (a
        // captured session id in the path, say). No-op when nothing was captured.
        url = substitute_captured(&url, &captured);

        // A server-given URL to another origin is fetched without credentials
        // (and an https→http hop is refused), so a next-page or job link can
        // never hand them to a third-party host (#789 API-17).
        let send_credentials = match url_override {
            None => true,
            Some(_) => {
                crate::url_util::credentials_allowed(&base_url, &url, &self.config.trusted_hosts)?
            }
        };
        if !send_credentials {
            ra_headers.clear();
            ra_query.clear();
            ra_cookies.clear();
            ra_body.clear();
        }

        // Resolve inline / signed credentials — unless a flow provider already
        // supplied the request auth. A shared provider (from `auth: { ref }` or
        // a library caller) takes precedence over inline; inline OAuth2 /
        // TokenEndpoint resolve to a Bearer token via the per-source cache.
        let mut sign_with_provider = false;
        let resolved_auth: Option<Auth> = if used_request_auth || !send_credentials {
            None
        } else if self.auth_provider.is_some() {
            // Resolved once the whole query is assembled (below), so a
            // per-request signer covers exactly what is sent.
            sign_with_provider = true;
            None
        } else {
            match &self.config.auth {
                AuthSpec::Inline(Auth::OAuth2 {
                    token_url,
                    client_id,
                    client_secret,
                    scopes,
                    expiry_ratio,
                }) => {
                    let token = self
                        .token_cache
                        .get_or_refresh(
                            self.client.inner(),
                            token_url,
                            client_id,
                            client_secret,
                            scopes,
                            *expiry_ratio,
                        )
                        .await?;
                    Some(Auth::Bearer { token })
                }
                AuthSpec::Inline(Auth::TokenEndpoint {
                    url: token_url,
                    method: token_method,
                    headers: token_headers,
                    body: token_body,
                    token_path,
                    expiry_path,
                    expiry_ratio,
                    encoding,
                    response_validator,
                }) => {
                    let token = self
                        .token_endpoint_cache
                        .get_or_refresh_with_encoding(
                            self.client.inner(),
                            token_url,
                            token_method,
                            token_headers,
                            token_body.as_ref(),
                            token_path,
                            expiry_path.as_deref(),
                            *expiry_ratio,
                            *encoding,
                            response_validator.as_ref(),
                        )
                        .await?;
                    Some(Auth::Bearer { token })
                }
                AuthSpec::Inline(other) => Some(other.clone()),
                AuthSpec::Reference(r) => {
                    return Err(FaucetError::Auth(format!(
                        "auth references provider '{}' but no provider was supplied; \
                         set one via the CLI `auth:` catalog or `with_auth_provider`",
                        r.name
                    )));
                }
            }
        };

        // Static config headers form the base; auth (inline or provider) is
        // applied on top so an auth header of the same name wins (#539). A
        // flow-captured `${name}` in a header value is substituted per request
        // (#567); the map is empty (and this a plain clone) for non-flow auth.
        let mut headers = if captured.is_empty() {
            self.static_headers.clone()
        } else {
            let mut h = HeaderMap::new();
            for (name, value) in self.static_headers.iter() {
                let sv = substitute_captured(value.to_str().unwrap_or_default(), &captured);
                let hv =
                    reqwest::header::HeaderValue::from_str(&sv).unwrap_or_else(|_| value.clone());
                h.insert(name.clone(), hv);
            }
            h
        };
        if !send_credentials {
            crate::url_util::retain_cross_origin_safe(&mut headers);
        }
        if let Some(auth) = &resolved_auth {
            auth.apply(&mut headers)?;
        }
        // #511 header + cookie placements from the flow provider.
        for (name, value) in &ra_headers {
            insert_sensitive_header(&mut headers, name, value)?;
        }
        if !ra_cookies.is_empty() {
            let cookie = ra_cookies
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join("; ");
            insert_header(&mut headers, "Cookie", &cookie)?;
        }
        // #513/#527 header-target bindings.
        for b in &binds {
            if b.target == BindTarget::Header {
                insert_header(&mut headers, &b.name, &b.rendered)?;
            }
        }

        let mut req = self
            .client
            .request(self.config.method.clone(), &url)
            .headers(headers);

        if !use_override {
            // When parent context is available, substitute {placeholders} in
            // query param values so child sources can be parameterised.
            if let Some(ctx) = path_context {
                let substituted: HashMap<String, String> = params
                    .iter()
                    .map(|(k, v)| (k.clone(), faucet_core::util::substitute_context(v, ctx)))
                    .collect();
                req = req.query(&substituted.iter().collect::<Vec<_>>());
            } else {
                req = req.query(params);
            }
            // #536: repeated / array-valued query params, rendered as repeated
            // keys (`?k=a&k=b`). reqwest's `.query()` appends, so this composes
            // with the scalar params above.
            if !self.config.query_params_multi.is_empty() {
                let pairs: Vec<(String, String)> = self
                    .config
                    .query_params_multi
                    .iter()
                    .flat_map(|(k, vals)| {
                        vals.iter().map(move |v| {
                            let rendered = match path_context {
                                Some(ctx) => faucet_core::util::substitute_context(v, ctx),
                                None => v.clone(),
                            };
                            (k.clone(), rendered)
                        })
                    })
                    .collect();
                req = req.query(
                    &pairs
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str()))
                        .collect::<Vec<_>>(),
                );
            }
        }
        // #511 query placements from the flow provider.
        if !ra_query.is_empty() {
            let pairs: Vec<(&str, &str)> = ra_query
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            req = req.query(&pairs);
        }
        // #513/#527 query-target bindings — first requests only. A server-given
        // next-page URL already carries the filter from the first request, so
        // re-appending it duplicates (or, per window, contradicts) it and some
        // APIs reject any extra filter next to their page token (#749). Auth
        // placements (flow provider, ApiKeyQuery) are still sent on every page.
        for b in binds.iter().filter(|_| !use_override) {
            if b.target == BindTarget::Query {
                req = req.query(&[(b.name.as_str(), b.rendered.as_str())]);
            }
        }

        // ApiKeyQuery: inject the API key as a query parameter.
        // A next-page link that already echoes the key keeps its single copy.
        if let AuthSpec::Inline(Auth::ApiKeyQuery { param, value }) = &self.config.auth
            && send_credentials
        {
            let echoed = use_override
                && reqwest::Url::parse(&url)
                    .is_ok_and(|u| u.query_pairs().any(|(k, _)| k == param.as_str()));
            if !echoed {
                req = req.query(&[(param.as_str(), value.as_str())]);
            }
        }

        // A shared provider's credential. A per-request signer (OAuth1, #496)
        // signs the final URL — substituted params, repeated params, binds,
        // API-key and a next-page link's own query included; every other
        // provider returns `None` here and we apply its reusable credential.
        if sign_with_provider && let Some(provider) = &self.auth_provider {
            let signed_url = req
                .try_clone()
                .and_then(|b| b.build().ok())
                .map(|r| r.url().to_string())
                .unwrap_or_else(|| url.clone());
            let cred = match provider
                .sign_request(
                    self.config.method.as_str(),
                    &signed_url,
                    &std::collections::BTreeMap::new(),
                )
                .await?
            {
                Some(cred) => cred,
                None => provider.credential().await?,
            };
            attempt.sent = Some(cred.clone());
            let mut auth_headers = HeaderMap::new();
            credential_to_auth(cred).apply(&mut auth_headers)?;
            req = req.headers(auth_headers);
        }

        // Build the request JSON body, if any. Substitute context into body
        // string values when available. Use the JSON-safe variant:
        // `substitute_context` does NOT escape the value, so a context value
        // carrying a JSON metacharacter (`"`, `\`, newline) corrupts the
        // serialized body — the old `unwrap_or(Value::String(..))` fallback then
        // silently coerced the whole object into a bare string and POSTed garbage
        // (audit #321 H7). `substitute_context_json` JSON-escapes string values;
        // an un-parseable result is now a hard error rather than a silently-wrong
        // payload.
        let mut body_value: Option<Value> = match &self.config.body {
            Some(body) => match path_context {
                Some(ctx) => {
                    let body_str = body.to_string();
                    let substituted = faucet_core::util::substitute_context_json(&body_str, ctx);
                    let substituted_value: Value =
                        serde_json::from_str(&substituted).map_err(|e| {
                            FaucetError::Source(format!(
                                "REST source: context substitution produced an invalid JSON body: {e}"
                            ))
                        })?;
                    Some(substituted_value)
                }
                None => Some(body.clone()),
            },
            None => None,
        };
        // Body-carrying pagination (CursorInBody / OffsetInBody / RecordFieldCursor
        // with `into: body`): inject the pagination fields into the request body.
        // If no base body was configured, start from an empty object so the
        // fields still land somewhere.
        if !body_params.is_empty() {
            let obj = body_value.get_or_insert_with(|| Value::Object(serde_json::Map::new()));
            match obj.as_object_mut() {
                Some(_) => {
                    for (field, value) in body_params {
                        if field.starts_with('/') {
                            faucet_core::set_body_pointer(obj, field, value.clone())?;
                        } else if let Some(map) = obj.as_object_mut() {
                            map.insert(field.clone(), value.clone());
                        }
                    }
                }
                None => {
                    return Err(FaucetError::Source(
                        "REST source: body-carrying pagination requires a JSON object request \
                         body to inject the pagination fields into"
                            .into(),
                    ));
                }
            }
        }
        // #511 body-field placements + #513/#527 body-target bindings.
        let has_body_bind = binds.iter().any(|b| b.target == BindTarget::Body);
        if !ra_body.is_empty() || has_body_bind {
            let obj = body_value.get_or_insert_with(|| Value::Object(serde_json::Map::new()));
            match obj.as_object_mut() {
                Some(map) => {
                    for (name, value) in &ra_body {
                        map.insert(name.clone(), Value::String(value.clone()));
                    }
                    for b in binds.iter().filter(|b| b.target == BindTarget::Body) {
                        let value = b.value_type.to_value(&b.rendered)?;
                        match &b.path {
                            Some(pointer) => faucet_core::set_body_pointer(obj, pointer, value)?,
                            None => {
                                if let Some(map) = obj.as_object_mut() {
                                    map.insert(b.name.clone(), value);
                                }
                            }
                        }
                    }
                }
                None => {
                    return Err(FaucetError::Source(
                        "REST source: a body-target auth/replication binding requires a JSON \
                         object request body"
                            .into(),
                    ));
                }
            }
        }
        if let Some(body) = &body_value {
            req = req.json(body);
        }

        // One data-page request against the API (#638). Counted per attempt,
        // so a 429-then-retry counts twice — it consumed two calls of quota.
        self.roundtrip("page");
        let resp = self.client.send(req).await?;
        let status = resp.status();
        attempt.rejected_elsewhere = status.is_client_error()
            && reqwest::Url::parse(&url)
                .is_ok_and(|u| !self.client.keeps_credentials(&u, resp.url()));

        // 429 Too Many Requests: honour Retry-After before retrying, unless a
        // `retry_on_response` rule says where the wait is (#771).
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS
            && self.config.retry_on_response.is_empty()
        {
            return Err(plain_rate_limit(resp.headers()));
        }

        // #756: throttling signalled by another status + a body/header marker.
        // Checked before `tolerated_http_errors`; the body read here is reused
        // for the error below.
        if !status.is_success() && !self.config.retry_on_response.is_empty() {
            let headers = resp.headers().clone();
            let resp_url = redact_error_url(resp.url(), &self.config.auth);
            let text = faucet_core::http::bounded_error_text(resp, RETRY_RULE_BODY_MAX).await;
            if let Some(e) =
                self.classify_retry_response(status.as_u16(), &resp_url, &headers, &text)
            {
                return Err(e);
            }
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                return Err(plain_rate_limit(&headers));
            }
            if is_first_page && self.config.tolerated_http_errors.contains(&status.as_u16()) {
                return Ok((Value::Array(vec![]), HeaderMap::new()));
            }
            return Err(http_status_error(status.as_u16(), resp_url, text));
        }

        // Tolerated errors: treat as an empty page ONLY on the first request,
        // where they legitimately mean "this resource is absent/empty". Mid-
        // pagination, an empty page makes every pagination style read "last
        // page" and stop, silently dropping every remaining page as a
        // "successful" run (#78/#7). There we fall through to the real error
        // path: the retry executor retries 5xx, and a persistent error fails
        // loudly instead of truncating the stream.
        if is_first_page && self.config.tolerated_http_errors.contains(&status.as_u16()) {
            tracing::debug!(
                status = status.as_u16(),
                "tolerated HTTP error on first request; treating as empty page"
            );
            return Ok((Value::Array(vec![]), HeaderMap::new()));
        }
        if !is_first_page && self.config.tolerated_http_errors.contains(&status.as_u16()) {
            tracing::warn!(
                status = status.as_u16(),
                "tolerated HTTP error mid-pagination; surfacing as an error to avoid \
                 silently truncating the stream"
            );
        }

        // For non-success responses, capture the body for debugging before
        // returning the error. This gives callers (and logs) the server's
        // error message rather than just a status code.
        if !status.is_success() {
            // Redact any auth secret carried in the query string before it lands
            // in the error (which renders the URL in `Display` → logs). The
            // `api_key_query` value is user-configured, so it is not marked
            // sensitive like a Bearer/Basic header and would otherwise leak on
            // any 4xx/5xx (audit #321 L2).
            let resp_url = redact_error_url(resp.url(), &self.config.auth);
            let body_text = faucet_core::http::bounded_error_text(
                resp,
                faucet_core::util::DEFAULT_ERROR_BODY_MAX_LEN,
            )
            .await;
            return Err(http_status_error(status.as_u16(), resp_url, body_text));
        }
        if !self.has_success_rules() {
            self.reset_matcher_hits();
        }

        let ok_url = redact_error_url(resp.url(), &self.config.auth);
        let mut resp_headers = resp.headers().clone();
        if let Ok(v) = reqwest::header::HeaderValue::from_str(resp.url().as_str()) {
            resp_headers.insert(crate::url_util::REQUEST_URL_HEADER, v);
        }

        // A 204 No Content — or any 2xx with an empty / whitespace-only body —
        // carries no JSON to parse. `resp.json()` on such a response yields a
        // non-retriable decode error ("EOF while parsing a value") that aborts
        // the run; treat it as an empty page ("no data") instead (#146 M10). A
        // non-empty body that isn't valid JSON still surfaces as a parse error.
        let bytes = self.client.bytes(resp).await?;
        if let Some(e) =
            self.classify_success_response(status.as_u16(), &ok_url, &resp_headers, &bytes)
        {
            return Err(e);
        }
        if status == reqwest::StatusCode::NO_CONTENT {
            return Ok((Value::Array(vec![]), resp_headers));
        }
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return Ok((Value::Array(vec![]), resp_headers));
        }
        // A `decode:` pipeline (#515) takes the raw body and produces records
        // directly (extract → base64 → gunzip/unzip → parse). It replaces the
        // `response_format` parsing; `validate()` guarantees pagination is
        // `none`. The records land as an array the downstream
        // (records_path-less) extraction passes straight through.
        if !self.config.decode.is_empty() {
            let records = crate::decode::run_decode_with_csv(
                &bytes,
                &self.config.decode,
                &self.config.csv_null_values,
                self.config.csv_quote,
            )
            .await?;
            return Ok((Value::Array(records), resp_headers));
        }
        // For file response formats the whole body is a tabular file — parse it
        // into a record array here so the downstream (records_path-less)
        // extraction passes it straight through. `validate()` guarantees
        // pagination is `none`, so a single response is fetched.
        let body: Value = match self.config.response_format {
            // Json, Excel and Jsonl parse on a blocking thread from 1 MiB up
            // (the body is moved in; the parsers are the same functions).
            crate::config::ResponseFormat::Json => {
                faucet_core::http::decode_blocking(bytes, |b| {
                    faucet_core::fidelity::from_slice(b).map_err(FaucetError::from)
                })
                .await?
            }
            crate::config::ResponseFormat::Csv => Value::Array(
                crate::format::parse_csv_with_nulls(
                    &bytes,
                    crate::format::CsvDialect {
                        delimiter: self.config.csv_delimiter,
                        has_headers: self.config.csv_has_headers,
                        quote: self.config.csv_quote,
                    },
                    &self.config.csv_null_values,
                )
                .await?,
            ),
            crate::config::ResponseFormat::Excel => {
                let sheet = self.config.excel_sheet.clone();
                let header_row = self.config.excel_header_row;
                Value::Array(
                    faucet_core::http::decode_blocking(bytes, move |b| {
                        crate::format::parse_excel(b, sheet.as_deref(), header_row)
                    })
                    .await?,
                )
            }
            crate::config::ResponseFormat::Jsonl => Value::Array(
                faucet_core::http::decode_blocking(bytes, crate::format::parse_jsonl).await?,
            ),
        };
        Ok((body, resp_headers))
    }
}

/// Render a response URL for an error message with any auth secret in the query
/// string redacted (audit #321 L2). Redacts the user-configured
/// `api_key_query` parameter by name (which `redact_uri_credentials` cannot
/// know), then applies the shared credential/query-secret redaction for the
/// common key names and any URL userinfo.
fn redact_error_url(url: &reqwest::Url, auth: &AuthSpec<Auth>) -> String {
    let mut redacted = url.clone();
    if let AuthSpec::Inline(Auth::ApiKeyQuery { param, .. }) = auth {
        let pairs: Vec<(String, String)> = url
            .query_pairs()
            .map(|(k, v)| {
                if k == param.as_str() {
                    (k.into_owned(), "***".to_string())
                } else {
                    (k.into_owned(), v.into_owned())
                }
            })
            .collect();
        redacted.set_query(None);
        if !pairs.is_empty() {
            let mut qp = redacted.query_pairs_mut();
            for (k, v) in &pairs {
                qp.append_pair(k, v);
            }
        }
    }
    faucet_core::redact_uri_credentials(redacted.as_str())
}

/// Parse the `Retry-After` header. RFC 7231 permits **either** delta-seconds
/// **or** an HTTP-date; we honour both. An HTTP-date in the past yields a zero
/// wait (retry now). Falls back to 60 s only when the header is absent or in
/// neither form.
/// A non-2xx data-page error carrying the server's message, truncated to keep
/// logs bounded.
fn http_status_error(status: u16, url: String, body: String) -> FaucetError {
    let body = if body.len() > 1024 {
        truncated_body(&body)
    } else {
        body
    };
    FaucetError::HttpStatus { status, url, body }
}

/// A response body cut to 1 KiB on a character boundary, for error text.
fn truncated_body(body: &str) -> String {
    if body.len() > 1024 {
        let end = body.floor_char_boundary(1024);
        format!("{}...(truncated)", &body[..end])
    } else {
        body.to_string()
    }
}

/// A plain 429: its `Retry-After` (60 s when absent), failing the run above
/// [`faucet_core::DEFAULT_MAX_WAIT_SECS`] instead of sleeping for hours.
fn plain_rate_limit(headers: &HeaderMap) -> FaucetError {
    faucet_core::util::rate_limited(
        parse_retry_after(headers),
        Duration::from_secs(faucet_core::DEFAULT_MAX_WAIT_SECS),
    )
}

fn parse_retry_after(headers: &HeaderMap) -> Duration {
    const DEFAULT: Duration = Duration::from_secs(60);
    // Seconds, fractional seconds or an HTTP date measured against the
    // response's own `Date` (the shared core reader).
    faucet_core::util::retry_after(headers).unwrap_or(DEFAULT)
}

/// Whether `path` addresses something in `body`, telling "no records" from "the
/// records key is absent" (API-23). A path matching nothing still resolves when
/// the container before its first wildcard does (`$.items[*]` over
/// `{"items": []}`, `$.orders[*].lines[*]` over orders without lines), and an
/// empty body (a `204`, a tolerated error) always resolves.
fn records_path_resolves(body: &Value, path: &str) -> bool {
    use jsonpath_rust::JsonPath;
    let matches = |p: &str| body.query(p).map_or(true, |m| !m.is_empty());
    if matches!(body, Value::Null)
        || body.as_array().is_some_and(Vec::is_empty)
        || body.as_object().is_some_and(serde_json::Map::is_empty)
        || matches(path)
    {
        return true;
    }
    let first_multi = ["[*]", ".*", "[?", ".."]
        .iter()
        .filter_map(|t| path.find(t))
        .min();
    let parent = if let Some(i) = first_multi {
        &path[..i]
    } else if path.ends_with(']')
        && let Some(open) = path.rfind('[')
    {
        &path[..open]
    } else {
        return false;
    };
    parent != "$" && !parent.is_empty() && matches(parent)
}

/// An OData key-range run with a range cut short cannot persist the largest
/// range bookmark (the truncated range's unread rows may sort below it), so an
/// incremental read fails rather than skipping them or re-reading the same
/// pages every run; `assume_ordered` orders rows within one range, not across
/// ranges.
fn partitioned_truncation(config: &RestStreamConfig) -> Result<(), FaucetError> {
    let incremental = config.replication_method == ReplicationMethod::Incremental
        && config.replication_key.is_some();
    if incremental {
        return Err(FaucetError::Source(format!(
            "rest: a key range's incremental pass stopped before its last page (max_pages \
             ({}) or a pagination loop); the ranges' bookmarks cannot be consolidated, so the \
             run fails rather than skipping that range's unread rows. Raise or remove \
             max_pages",
            config.max_pages.unwrap_or_default()
        )));
    }
    Ok(())
}

type TaggedPages<'a> =
    Pin<Box<dyn Stream<Item = Result<(usize, faucet_core::StreamPage), FaucetError>> + Send + 'a>>;

/// Merge per-entry (or per-range) page streams, tagging each page with its
/// stream's index: one stream at a time when `concurrency` is 1, else up to
/// `concurrency` polled at once with pages interleaved.
fn merge_tagged<'a>(
    streams: Vec<faucet_core::driver::PageStream<'a>>,
    concurrency: usize,
) -> TaggedPages<'a> {
    use futures::StreamExt as _;
    let tagged: Vec<_> = streams
        .into_iter()
        .enumerate()
        .map(|(i, s)| s.map(move |page| page.map(|p| (i, p))))
        .collect();
    if concurrency <= 1 {
        Box::pin(futures::stream::iter(tagged).flatten())
    } else {
        Box::pin(futures::stream::iter(tagged).flatten_unordered(Some(concurrency)))
    }
}

/// Keep the larger of two bookmark values when consolidating per-partition
/// bookmarks in [`Source::stream_pages`] (#535). Numbers compare numerically,
/// strings lexicographically (the usual timestamp/id bookmark shapes); any
/// other or heterogeneous pair prefers the newer value.
fn value_max(current: Option<Value>, candidate: Value) -> Option<Value> {
    Some(match current {
        None => candidate,
        Some(cur) => faucet_core::replication::max_value(cur, candidate),
    })
}

#[async_trait]
impl SourceDriver for RestDriver {
    /// The buffered path (`fetch_all` with partitions, or a parent context
    /// merged into each partition), with the page's replication high-water
    /// mark as the bookmark.
    async fn fetch(
        &self,
        _calls: &CallSlot,
        context: &HashMap<String, Value>,
    ) -> Option<Result<(Vec<Value>, Option<Value>), FaucetError>> {
        Some(self.fetch_bookmarked(context).await)
    }

    fn connector_name(&self) -> &'static str {
        "rest"
    }

    fn set_run_clock(&self, now: chrono::DateTime<chrono::Utc>) {
        if let Ok(mut g) = self.run_clock.lock() {
            *g = Some(now);
        }
    }

    fn set_roundtrip_recorder(&self, recorder: Arc<faucet_core::observability::RoundtripRecorder>) {
        // First install wins; the pipeline installs exactly once per run, and
        // ignoring a second call keeps a re-used source instance from losing
        // the labels it is already counting under.
        self.calls.install_recorder(recorder);
    }

    fn set_call_context(&self, ctx: CallContext) {
        self.calls.install(ctx);
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(RestStreamConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        let base = format!(
            "{}{}",
            faucet_core::redact_uri_credentials(&self.config.base_url),
            self.config.path
        );
        // Async-job sources (bulk export APIs) address every object through the
        // *same* endpoint — the object lives in the query body, not the URL. So
        // without this, a 21-object matrix collapses to one catalog/lineage dataset
        // (#640). Derive a per-object URI from the query: the `FROM <object>` when
        // parseable, else a stable hash of the submit body (distinct query → distinct
        // dataset either way).
        if let Some(job) = &self.config.async_job {
            let sep = if base.ends_with('/') { "" } else { "/" };
            if let Some(obj) = async_job_object(job.submit.json.as_ref(), &job.query_path) {
                return format!("{base}{sep}objects/{obj}");
            }
            if let Some(j) = &job.submit.json {
                // FNV-1a from core (stable across Rust releases — this feeds persisted
                // catalog/lineage identity, so `DefaultHasher` would re-key it on a
                // toolchain bump).
                return format!(
                    "{base}{sep}job/{:016x}",
                    faucet_core::shard::shard_hash(&j.to_string())
                );
            }
        }
        base
    }

    fn state_key(&self) -> Option<String> {
        // A source is only made resumable (executor wraps it + persists the
        // bookmark) when it reports a state key. Incremental replication (#630)
        // and `persist_cursor` are meaningless without persistence, so opt in
        // automatically for either — otherwise `replication_method: incremental`
        // + a `state:` block would silently full-refresh every run. The CLI
        // executor overrides the concrete key per invocation (StateKeyOverride);
        // the fallback below matters for library callers driving `Pipeline`
        // directly, so it derives from the dataset identity — two REST sources
        // sharing one StateStore must never collide on a fixed literal and
        // resume from each other's bookmark. FNV-1a from core keeps the derived
        // key stable across Rust releases.
        self.config.state_key.clone().or_else(|| {
            (self.config.persist_cursor
                || (self.config.replication_method == ReplicationMethod::Incremental
                    && (self.config.replication_key.is_some()
                        || self.config.async_job.as_ref().is_some_and(|j| {
                            j.inject_mode() == crate::async_job::InjectMode::Template
                        }))))
            .then(|| {
                format!(
                    "rest:{:016x}",
                    faucet_core::shard::shard_hash(&SourceDriver::dataset_uri(self))
                )
            })
        })
    }

    fn read<'a>(
        &'a self,
        _calls: &'a CallSlot,
        context: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::StreamPage, FaucetError>> + Send + 'a>> {
        // RestStream chunks by upstream-API page boundaries for the HTTP-paged
        // modes. The hint *is* honoured by the bounded-memory CSV path (#626),
        // where there is no upstream page to chunk on and the whole result set
        // would otherwise land in one page.
        //
        // Key-range partitioning (#479): when an integer PK is configured, tile the
        // key space and stream the tiles concurrently (the fix for a huge OData
        // entity whose sequential `@odata.nextLink` paging dominates the run).
        if let Some(key) = self
            .config
            .odata
            .as_ref()
            .and_then(|o| o.partition.as_ref())
            .and_then(|p| p.key.clone())
        {
            return self.stream_key_range_partitions(context, key, batch_size);
        }
        // Partition fan-out (#535): when `partitions` are configured the stream
        // must run once per partition — mirroring `fetch_all` / `fetch_with_context`
        // — or every partition's records are silently dropped under `faucet run`
        // (the pipeline drives this method). Any parent `context` is merged into
        // each partition context, exactly as `fetch_with_context` does.
        if self.config.partitions.is_empty() {
            return self.stream_pages_inner(Some(context), None, batch_size, None);
        }
        let contexts: Vec<HashMap<String, Value>> = self
            .config
            .partitions
            .iter()
            .map(|p| {
                let mut merged = context.clone();
                merged.extend(p.iter().map(|(k, v)| (k.clone(), v.clone())));
                merged
            })
            .collect();
        // `partition_concurrency` used to be honoured only by the buffering
        // `fetch_all`, so the documented knob did nothing on the path the
        // pipeline actually drives (#624 — the same no-op class as the
        // object-store `concurrency` in #619). `1`, `0` and `None` all mean
        // "one at a time", which is the pre-#624 behaviour.
        let concurrency = self.config.partition_concurrency.unwrap_or(1).max(1);
        let ids: Vec<String> = self
            .config
            .partitions
            .iter()
            .map(crate::requests_bookmark::entry_id)
            .collect();
        Box::pin(async_stream::try_stream! {
            use futures::StreamExt as _;
            // Each entry reads from its own start and decides its own bookmark
            // (`bookmark_after_pass`); the bookmarks are held back and stored
            // together once every entry finished, so a crash mid-run persists
            // nothing new. `partition_concurrency` interleaves the entries'
            // pages (#624); the persisted position does not depend on order.
            let mut streams = Vec::with_capacity(contexts.len());
            for (ctx, id) in contexts.iter().zip(&ids) {
                streams.push(self.stream_pages_inner(Some(ctx), None, batch_size, Some(id.clone())));
            }
            let mut last: Vec<Option<Value>> = vec![None; streams.len()];
            let mut merged = merge_tagged(streams, concurrency);
            while let Some(page) = merged.next().await {
                let (i, p) = page?;
                if let Some(bm) = p.bookmark {
                    last[i] = Some(bm);
                    yield faucet_core::StreamPage { records: p.records, bookmark: None };
                } else {
                    yield p;
                }
            }
            if let Some(bookmark) = self.consolidate_entries(&ids, last).await {
                yield faucet_core::StreamPage { records: Vec::new(), bookmark: Some(bookmark) };
            }
        })
    }

    async fn resume_from(&self, bookmark: Value) -> Result<(), FaucetError> {
        *self.runtime_start.lock().await = Some(bookmark);
        Ok(())
    }

    /// Native byte-passthrough (#633): an `async_job` (bulk-export-style)
    /// source whose fetch pages are CSV can stream straight to a byte-loading sink
    /// (e.g. BigQuery's load job) as NDJSON, never building `Vec<Value>`. Advertised
    /// only for the CSV async-job path with no custom `decode` (JSON async jobs and
    /// the paginated non-job path keep the `Value` path). Emits `NdJson` — the
    /// converted bytes are identical to the `Value` path's, preserving the
    /// destination's autodetected schema (see [`crate::format::csv_to_ndjson`]).
    fn native_output_formats(&self) -> &'static [faucet_core::NativeFormat] {
        let csv_async_job = self.config.async_job.is_some()
            && self.config.response_format == crate::config::ResponseFormat::Csv
            && self.config.decode.is_empty();
        if csv_async_job {
            &[faucet_core::NativeFormat::NdJson]
        } else {
            &[]
        }
    }

    fn read_native<'a>(
        &'a self,
        _calls: &'a CallSlot,
        _context: &'a HashMap<String, Value>,
        format: faucet_core::NativeFormat,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::NativeBatch, FaucetError>> + Send + 'a>>
    {
        Box::pin(async_stream::try_stream! {
            let job = self.config.async_job.as_ref().ok_or_else(|| {
                FaucetError::Source(
                    "rest: stream_native invoked without an async_job config".into(),
                )
            })?;
            if format != faucet_core::NativeFormat::NdJson {
                Err(FaucetError::Source(format!(
                    "rest: stream_native only emits NdJson, got {format:?}"
                )))?;
            }
            // Mirror the async-job locator loop from `stream_pages_inner`, but
            // **stream** each CSV page's response body straight into the CSV→NDJSON
            // converter and emit a `NativePayload::Stream` — the full page is never
            // buffered on either side (source or sink), so peak memory is O(one
            // ~256 KiB chunk), independent of page/row count (#633).
            // Incremental bookmark (#630) captured before submit — same semantics
            // as the Value path; emitted on a final empty batch below.
            let new_bookmark = self.async_job_new_bookmark();
            let Some(fetch_url) = self.prepare_async_job().await? else {
                if let Some(bm) = new_bookmark {
                    yield faucet_core::NativeBatch::bytes(faucet_core::NativeFormat::NdJson, Vec::new())
                        .with_bookmark(Some(bm));
                }
                return;
            };
            let mut locator: Option<String> = None;
            let mut walk = LocatorWalk::new(job, self.config.max_pages);
            let walk_end;
            loop {
                let mut query = job.fetch.query.clone();
                if let (Some(loc), Some(param)) = (&locator, &job.fetch.locator_param) {
                    query.insert(param.clone(), loc.clone());
                }
                let resp = self
                    .job_request_response(
                        "fetch",
                        &job.fetch.method,
                        &fetch_url,
                        &job.fetch.headers,
                        &query,
                        job.fetch.json.as_ref(),
                    )
                    .await?;
                // Read the locator from headers *before* the body is consumed.
                let resp_headers = resp.headers().clone();
                let delimiter = self.config.csv_delimiter;
                let has_headers = self.config.csv_has_headers;
                // reqwest (tokio) byte stream → line-capped AsyncRead → the
                // CSV→NDJSON chunk stream. Owns `resp`, so it is `'static`.
                let ndjson_chunks = native_csv_chunks(
                    resp.bytes_stream(),
                    self.stream_client.max_response_bytes(),
                    delimiter,
                    self.config.csv_quote,
                    has_headers,
                    self.config.csv_null_values.clone(),
                );
                yield faucet_core::NativeBatch {
                    format: faucet_core::NativeFormat::NdJson,
                    payload: faucet_core::NativePayload::Stream(Box::pin(ndjson_chunks)),
                    csv: faucet_core::CsvDialect { has_header: has_headers, delimiter },
                    records: None,
                    bookmark: None,
                };

                // Per-page bookmark stays `None`; the incremental bookmark (#630)
                // is emitted once at the end. Advance the locator (same guard as
                // the Value path).
                let next = next_locator(&resp_headers, None, job);
                match walk.step(locator.as_deref(), next)? {
                    LocatorStep::Next(loc) => locator = Some(loc),
                    other => {
                        walk_end = other;
                        break;
                    }
                }
            }
            let new_bookmark = self.locator_end(&walk_end, walk.pages, new_bookmark)?;
            // Incremental (#630): final empty batch carrying the run-start bookmark
            // (load_native no-ops on empty bytes, then the pipeline flushes the
            // session + persists this bookmark). Native/streaming-compatible.
            if let Some(bm) = new_bookmark {
                yield faucet_core::NativeBatch::bytes(faucet_core::NativeFormat::NdJson, Vec::new())
                    .with_bookmark(Some(bm));
            }
        })
    }

    /// Arrow-columnar streaming (#635): the same CSV `async_job` shape the
    /// native byte path serves, but emitted as Arrow `RecordBatch`es so a
    /// columnar sink (BigQuery's Parquet load) receives typed columns instead
    /// of bytes it must re-parse.
    ///
    /// Gated on exactly the conditions under which a Bulk page can be decoded
    /// row-at-a-time: an `async_job`, `response_format: csv`, no custom
    /// `decode` chain, and the locator in a **header** — a body locator would
    /// need the parsed document this path deliberately never materializes.
    #[cfg(feature = "arrow")]
    fn supports_columnar(&self) -> bool {
        self.config.async_job.is_some()
            && self.config.response_format == crate::config::ResponseFormat::Csv
            && self.config.decode.is_empty()
            && self
                .config
                .async_job
                .as_ref()
                .is_some_and(|j| j.fetch.locator_body.is_none())
    }

    #[cfg(feature = "arrow")]
    fn read_columnar<'a>(
        &'a self,
        _calls: &'a CallSlot,
        _context: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<
        Box<
            dyn Stream<Item = Result<faucet_core::columnar::ColumnarPage, FaucetError>> + Send + 'a,
        >,
    > {
        Box::pin(async_stream::try_stream! {
            let job = self.config.async_job.as_ref().ok_or_else(|| {
                FaucetError::Source(
                    "rest: stream_batches invoked without an async_job config".into(),
                )
            })?;
            // Mirrors the locator loop in `stream_native` / `stream_pages_inner`;
            // only the per-page decoder differs.
            let new_bookmark = self.async_job_new_bookmark();
            let Some(fetch_url) = self.prepare_async_job().await? else {
                if let Some(bm) = new_bookmark {
                    let schema = std::sync::Arc::new(arrow::datatypes::Schema::empty());
                    let empty = arrow::record_batch::RecordBatch::new_empty(schema);
                    yield faucet_core::columnar::ColumnarPage::new(empty, Some(bm));
                }
                return;
            };
            let mut locator: Option<String> = None;
            let mut walk = LocatorWalk::new(job, self.config.max_pages);
            let walk_end;
            // `batch_size = 0` is the documented "no batching" sentinel: one
            // batch per locator page.
            let rows_per_batch = batch_size;
            loop {
                let mut query = job.fetch.query.clone();
                if let (Some(loc), Some(param)) = (&locator, &job.fetch.locator_param) {
                    query.insert(param.clone(), loc.clone());
                }
                let resp = self
                    .job_request_response(
                        "fetch",
                        &job.fetch.method,
                        &fetch_url,
                        &job.fetch.headers,
                        &query,
                        job.fetch.json.as_ref(),
                    )
                    .await?;
                // Read the locator from headers *before* the body is consumed.
                let resp_headers = resp.headers().clone();
                let delimiter = self.config.csv_delimiter;
                let has_headers = self.config.csv_has_headers;
                let quote = self.config.csv_quote;
                let batches = arrow_csv_batches(
                    resp.bytes_stream(),
                    self.stream_client.max_response_bytes(),
                    crate::format::CsvDialect { delimiter, has_headers, quote },
                    rows_per_batch,
                    self.config.csv_null_values.clone(),
                );
                futures::pin_mut!(batches);
                use futures::StreamExt as _;
                while let Some(batch) = batches.next().await {
                    // Per-page bookmark stays `None`; the incremental bookmark
                    // (#630) is emitted once at the end, as on every other path.
                    yield faucet_core::columnar::ColumnarPage::new(batch?, None);
                }
                // A header-only page yields no batch at all — unlike the `Value`
                // path there is no empty `RecordBatch` to emit without inventing
                // a schema, and a zero-row batch would give the sink a schema the
                // data never had. The locator loop below still advances.

                let next = next_locator(&resp_headers, None, job);
                match walk.step(locator.as_deref(), next)? {
                    LocatorStep::Next(loc) => locator = Some(loc),
                    other => {
                        walk_end = other;
                        break;
                    }
                }
            }
            let new_bookmark = self.locator_end(&walk_end, walk.pages, new_bookmark)?;
            // Incremental (#630): a final zero-row batch carrying the run-start
            // bookmark, so the pipeline checkpoints exactly as on the other paths.
            if let Some(bm) = new_bookmark {
                let schema = std::sync::Arc::new(arrow::datatypes::Schema::empty());
                let empty = arrow::record_batch::RecordBatch::new_empty(schema);
                yield faucet_core::columnar::ColumnarPage::new(empty, Some(bm));
            }
        })
    }

    fn supports_discover(&self) -> bool {
        // A generic `discovery:` recipe or an OData `$metadata` catalog. A plain
        // REST API has neither.
        self.config.discovery.is_some() || self.config.odata.is_some()
    }

    async fn discover(
        &self,
        _calls: &CallSlot,
    ) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        if let Some(spec) = &self.config.discovery {
            return self.discover_via_recipe(spec).await;
        }
        let Some(odata) = self.config.odata.as_ref() else {
            return Err(FaucetError::Source(
                "rest: discovery needs a `discovery:` recipe (config-driven API calls) or an \
                 `odata:` block (OData `$metadata`)"
                    .into(),
            ));
        };
        // Explicit object list (run-time fan-out): one descriptor per entity, its
        // sink `table_id` rendered from `emit.table_id` (default `${name_snake}`).
        // Type each entity's columns from the service `$metadata` (authoritative
        // EDM types → the sink declares the real column types instead of
        // autodetecting and rejecting a row that doesn't fit the guessed type).
        // `$metadata` is a single monolithic CSDL for the whole service, so it
        // cannot be scoped to the synced entities and some services regenerate
        // tens of MB on every call — hence it is fetched once per source instance
        // (see `metadata_xml`); only the requested entities are parsed out. On any
        // `$metadata` failure, fall back to untyped descriptors (sink autodetect)
        // so the run proceeds.
        if !odata.objects.is_empty() {
            let table_template = odata
                .emit
                .as_ref()
                .and_then(|e| e.table_id.as_deref())
                .unwrap_or("${name_snake}");
            let xml = match self.metadata_xml().await {
                Ok(xml) => xml,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "OData $metadata unavailable; fanning out untyped (sink autodetect)"
                    );
                    return Ok(crate::odata::descriptors_from_objects(
                        &odata.objects,
                        table_template,
                    ));
                }
            };
            let mut descs = crate::odata::descriptors_from_edmx_for_objects(
                &xml,
                &odata.objects,
                table_template,
            )?;
            // Key-range partitioning opt-in: for each entity in `partition.objects`
            // whose `$metadata` declares a single integer key, stamp a resolved
            // `partition` block onto its source `config_patch` so the run tiles it
            // concurrently. Entities without a single int key (or absent from
            // `$metadata`) are left to extract sequentially.
            if let Some(partition) = odata.partition.as_ref().filter(|p| !p.objects.is_empty()) {
                let targets: std::collections::HashSet<&str> =
                    partition.objects.iter().map(String::as_str).collect();
                for d in &mut descs {
                    if !targets.contains(d.name.as_str()) {
                        continue;
                    }
                    match crate::odata::single_int_key_from_edmx(&xml, &d.name) {
                        Some(key) => {
                            if let Some(o) = d
                                .config_patch
                                .get_mut("odata")
                                .and_then(Value::as_object_mut)
                            {
                                // Per-entity resolved block: the key is concrete;
                                // workers/count carry over only when set (the
                                // row's `PartitionSpec` applies the defaults).
                                let mut block = serde_json::Map::new();
                                block.insert("key".into(), Value::String(key));
                                if let Some(w) = partition.workers {
                                    block.insert("workers".into(), serde_json::json!(w));
                                }
                                if let Some(c) = partition.count {
                                    block.insert("count".into(), serde_json::json!(c));
                                }
                                o.insert("key_ranges".into(), Value::Object(block));
                            }
                        }
                        None => tracing::warn!(
                            entity = %d.name,
                            "partition.objects entity has no single integer key; \
                             extracting sequentially"
                        ),
                    }
                }
            }
            return Ok(descs);
        }
        let url = format!("{}/$metadata", self.config.base_url.trim_end_matches('/'));
        let xml = self.discover_get_text(&url, "OData $metadata").await?;
        crate::odata::descriptors_from_edmx(&xml)
    }
}

impl RestDriver {
    /// Authed GET for a discovery probe, returning the response body as text.
    /// Shared by the OData `$metadata` and describe-recipe paths.
    async fn discover_get_text(&self, url: &str, what: &str) -> Result<String, FaucetError> {
        self.discover_get_text_at(url, what).await.map(|(t, _)| t)
    }

    /// [`discover_get_text`](Self::discover_get_text) plus the FINAL url the
    /// response came from (after any redirect), so a listing's relative `next`
    /// link resolves against the page that carried it (R287). Runs through the
    /// call scope like a data page (R288): a `429`, a `503` with `Retry-After`
    /// and a 5xx are retried under the source's policy, a `retry_on_response`
    /// match is retried by its rule, and any other 4xx is terminal.
    async fn discover_get_text_at(
        &self,
        url: &str,
        what: &str,
    ) -> Result<(String, String), FaucetError> {
        with_matcher_scope(
            self.call_ctx(self.retry_policy.max_attempts.saturating_sub(1))
                .call("discover", || self.discover_get_text_once(url, what)),
        )
        .await
    }

    async fn discover_get_text_once(
        &self,
        url: &str,
        what: &str,
    ) -> Result<(String, String), FaucetError> {
        // Static config headers (#539) form the base; auth is applied on top —
        // only within the credential boundary, since a listing's `next` link is
        // server-given (#862 M-069).
        let mut headers = self.static_headers.clone();
        if crate::url_util::credentials_allowed(
            &self.config.base_url,
            url,
            &self.config.trusted_hosts,
        )? {
            for (k, v) in self.metadata_headers(url).await?.iter() {
                headers.insert(k.clone(), v.clone());
            }
        } else {
            crate::url_util::retain_cross_origin_safe(&mut headers);
        }
        self.roundtrip("discover");
        // A transport failure stays typed (a connect error or timeout is
        // retriable), with the URL's credentials already stripped.
        let resp = self
            .client
            .send(self.client.get(url).headers(headers))
            .await?;
        let status = resp.status();
        let final_url = resp.url().to_string();
        if !status.is_success() {
            let code = status.as_u16();
            let resp_headers = resp.headers().clone();
            if !self.config.retry_on_response.is_empty() {
                let text = faucet_core::http::bounded_error_text(resp, RETRY_RULE_BODY_MAX).await;
                if let Some(e) =
                    self.classify_retry_response(code, &final_url, &resp_headers, &text)
                {
                    return Err(e);
                }
            }
            if code == 429
                || (code == 503 && resp_headers.contains_key(reqwest::header::RETRY_AFTER))
            {
                return Err(plain_rate_limit(&resp_headers));
            }
            let message = format!("rest: {what} returned HTTP {code}");
            return Err(if code >= 500 {
                FaucetError::HttpStatus {
                    status: code,
                    url: faucet_core::redact_uri_credentials(url),
                    body: message,
                }
            } else {
                FaucetError::Source(message)
            });
        }
        let resp_headers = resp.headers().clone();
        let text = self
            .client
            .text(resp)
            .await
            .map_err(|e| FaucetError::Source(format!("rest: reading {what} failed: {e}")))?;
        if let Some(e) = self.classify_success_response(
            status.as_u16(),
            &final_url,
            &resp_headers,
            text.as_bytes(),
        ) {
            return Err(e);
        }
        self.reset_matcher_hits();
        Ok((text, final_url))
    }

    /// Authed GET returning a parsed JSON body (discovery probes).
    async fn discover_get_json(
        &self,
        url: &str,
        what: &str,
    ) -> Result<serde_json::Value, FaucetError> {
        self.discover_get_json_at(url, what).await.map(|(v, _)| v)
    }

    /// [`discover_get_json`](Self::discover_get_json) plus the final url.
    async fn discover_get_json_at(
        &self,
        url: &str,
        what: &str,
    ) -> Result<(serde_json::Value, String), FaucetError> {
        let (txt, final_url) = self.discover_get_text_at(url, what).await?;
        let value = serde_json::from_str(&txt)
            .map_err(|e| FaucetError::Source(format!("rest: {what} returned invalid JSON: {e}")))?;
        Ok((value, final_url))
    }

    /// The service `$metadata` CSDL, fetched at most once **per source instance**
    /// (an instance serves one `base_url`). Some services regenerate a very large
    /// CSDL on every call and it cannot be scoped to a subset of entities, so one
    /// fan-out/discover shares a single fetch. Deliberately instance-owned rather
    /// than process-global: no hidden cross-pipeline state, testable, and dropped
    /// with the source.
    async fn metadata_xml(&self) -> Result<Arc<String>, FaucetError> {
        self.metadata_xml_cache
            .get_or_try_init(|| async {
                let url = format!("{}/$metadata", self.config.base_url.trim_end_matches('/'));
                Ok(Arc::new(
                    self.discover_get_text(&url, "OData $metadata").await?,
                ))
            })
            .await
            .cloned()
    }

    /// Discover the inclusive `(min, max)` of an integer primary key for key-range
    /// partitioning — two cheap requests (`$orderby {key} asc|desc, $top=1,
    /// $select={key}`). Returns `None` when the entity is empty (nothing to
    /// partition). Mirrors the reference tap's `discover_key_bounds`.
    async fn discover_key_bounds(
        &self,
        entity: &str,
        key: &str,
    ) -> Result<Option<(i64, i64)>, FaucetError> {
        fn coerce_i64(v: &serde_json::Value) -> Option<i64> {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
        }
        let base = self.config.base_url.trim_end_matches('/');
        let url = format!("{base}/{entity}");
        let mut bounds = [0i64; 2];
        let order: Vec<String> = ["asc", "desc"]
            .iter()
            .map(|dir| format!("{key} {dir}"))
            .collect();
        for (i, orderby) in order.iter().enumerate() {
            let body = with_matcher_scope(
                self.call_ctx(self.retry_policy.max_attempts.saturating_sub(1))
                    .call("discover", || self.key_bounds_probe(&url, key, orderby)),
            )
            .await
            .map_err(|e| match e {
                FaucetError::Http(e) => {
                    FaucetError::Source(format!("rest: OData key-bounds request failed: {e}"))
                }
                FaucetError::HttpStatus { body, .. } => FaucetError::Source(body),
                other => other,
            })?;
            // Only a present, empty `value` array is an empty entity; a body
            // without one is usually an error document served with HTTP 200.
            let Some(rows) = body.get("value").and_then(|v| v.as_array()) else {
                return Err(FaucetError::Source(format!(
                    "rest: OData key-bounds response for '{entity}' has no `value` array (an \
                     error document served with HTTP 200?); refusing to treat it as an empty \
                     entity"
                )));
            };
            let Some(row) = rows.first() else {
                return Ok(None); // empty entity
            };
            bounds[i] = row.get(key).and_then(coerce_i64).ok_or_else(|| {
                FaucetError::Source(format!("rest: OData key '{key}' is not an integer"))
            })?;
        }
        Ok(Some((bounds[0], bounds[1])))
    }

    /// One key-bounds request (`$top=1` ordered by the key). A `429` or `5xx`
    /// is returned retriable, so the caller's retry policy covers it like any
    /// data page.
    async fn key_bounds_probe(
        &self,
        url: &str,
        key: &str,
        orderby: &str,
    ) -> Result<serde_json::Value, FaucetError> {
        let mut headers = self.static_headers.clone();
        for (k, v) in self.metadata_headers(url).await?.iter() {
            headers.insert(k.clone(), v.clone());
        }
        let mut query: Vec<(&str, &str)> = Vec::with_capacity(5);
        if let Some(scope) = self.config.query_params.get("cross-company") {
            query.push(("cross-company", scope));
        }
        query.extend([
            ("$orderby", orderby),
            ("$top", "1"),
            ("$select", key),
            ("$format", "json"),
        ]);
        let request = self.client.get(url).headers(headers).query(&query);
        self.roundtrip("discover");
        let resp = self.client.send(request).await?;
        let status = resp.status().as_u16();
        if status == 429 {
            return Err(plain_rate_limit(resp.headers()));
        }
        if !(200..300).contains(&status) {
            let message = format!("rest: OData key-bounds returned HTTP {status}");
            return Err(if status >= 500 {
                FaucetError::HttpStatus {
                    status,
                    url: faucet_core::redact_uri_credentials(url),
                    body: message,
                }
            } else {
                FaucetError::Source(message)
            });
        }
        self.client
            .json_value(resp)
            .await
            .map_err(|e| FaucetError::Source(format!("rest: OData key-bounds body: {e}")))
    }

    /// Stream an OData entity as concurrent key-range tiles: discover the key's
    /// min/max, plan contiguous ranges with the shared
    /// [`faucet_core::shard::plan_pk_shards`] primitive (i128-width math — a
    /// full-range i64 key cannot overflow — and unbounded first/last ranges so
    /// rows inserted outside `[MIN, MAX]` mid-run are still read), and page each
    /// range's `$filter` concurrently, bounded by `partition.workers`. Every run
    /// re-tiles; an incremental read persists the largest range bookmark once
    /// every range finished. An empty entity yields nothing.
    fn stream_key_range_partitions<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        key: String,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::StreamPage, FaucetError>> + Send + 'a>> {
        use futures::StreamExt as _;
        let odata = self.config.odata.as_ref().expect("odata configured");
        let partition = odata.partition.as_ref().expect("partition configured");
        let entity = odata.entity.clone().unwrap_or_default();
        let workers = partition.resolved_workers();
        let count = partition.resolved_count();
        let parent = context.clone();
        Box::pin(async_stream::try_stream! {
            let Some((low, high)) = self.discover_key_bounds(&entity, &key).await? else {
                return; // empty entity → no rows
            };
            let shards = faucet_core::shard::plan_pk_shards(&key, low, high, count);
            tracing::info!(
                entity = %entity, key = %key, low, high,
                ranges = shards.len(), workers,
                "OData key-range partitioned extraction"
            );
            // One filtered page-stream per range; poll up to `workers` concurrently.
            let streams: Vec<_> = shards
                .iter()
                .filter_map(faucet_core::shard::PkShardBounds::from_spec)
                .map(|bounds| {
                    let filter = crate::odata::key_range_filter(&bounds);
                    self.stream_pages_inner(Some(&parent), filter, batch_size, None)
                })
                .collect();
            // Ranges are disjoint slices of one entity under one replication
            // clock: once every range finished, the largest range bookmark is
            // the high-water mark. A truncated range read only part of its
            // slice, so its max could skip rows: an incremental read fails and
            // a full refresh persists nothing.
            let truncated_before = self
                .truncated_passes
                .load(std::sync::atomic::Ordering::SeqCst);
            let mut max_bookmark: Option<Value> = None;
            let mut merged = merge_tagged(streams, workers);
            while let Some(page) = merged.next().await {
                let (_, page) = page?;
                if let Some(bm) = page.bookmark {
                    max_bookmark = value_max(max_bookmark.take(), bm);
                }
                yield faucet_core::StreamPage { records: page.records, bookmark: None };
            }
            let truncated_after = self
                .truncated_passes
                .load(std::sync::atomic::Ordering::SeqCst);
            if truncated_after != truncated_before {
                partitioned_truncation(&self.config)?;
                tracing::warn!(
                    "a key range stopped before its last page; persisting no bookmark so its \
                     unread pages are read on the next run"
                );
            } else if max_bookmark.is_some() {
                yield faucet_core::StreamPage { records: Vec::new(), bookmark: max_bookmark };
            }
        })
    }

    /// Generic, config-driven discovery (#647): run the [`DiscoverySpec`]
    /// recipe — enumerate datasets (a `list` request or an explicit `objects`
    /// list), optionally `describe` each, and emit one
    /// [`DatasetDescriptor`](faucet_core::DatasetDescriptor) per dataset. All
    /// requests reuse this source's authenticated client; nothing here is
    /// connector-specific.
    async fn discover_via_recipe(
        &self,
        spec: &crate::discovery::DiscoverySpec,
    ) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        let base = self.config.base_url.trim_end_matches('/');
        // Dataset names: an explicit `objects:` list wins; else run the `list`
        // request and extract/filter names from it.
        let names = if !spec.objects.is_empty() {
            spec.objects.clone()
        } else if let Some(list) = &spec.list {
            let mut url = format!("{base}{}", list.get);
            let mut names = Vec::new();
            let mut seen = std::collections::HashSet::new();
            loop {
                if seen.len() >= crate::discovery::MAX_LIST_PAGES {
                    return Err(FaucetError::Source(format!(
                        "rest discovery: `list` followed {} pages without reaching the end",
                        crate::discovery::MAX_LIST_PAGES
                    )));
                }
                seen.insert(url.clone());
                let (resp, final_url) = self.discover_get_json_at(&url, "discovery list").await?;
                names.extend(crate::discovery::dataset_names_unsorted(&resp, list));
                match crate::discovery::next_list_url_from(&resp, list, base, Some(&final_url)) {
                    Some(next) if next == url => break,
                    Some(next) if seen.contains(&next) => {
                        return Err(FaucetError::Source(format!(
                            "rest discovery: `list` paging returned an earlier page's link \
                             ({}) again, so the listing went round a loop and some datasets \
                             were never listed",
                            crate::pagination::token_digest(&next)
                        )));
                    }
                    Some(next) => url = next,
                    None => break,
                }
            }
            names.sort();
            names.dedup();
            names
        } else {
            return Err(FaucetError::Source(
                "rest discovery: neither `list` nor `objects` produced any datasets".into(),
            ));
        };
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let describe_resp = match &spec.describe {
                Some(desc) => {
                    let url = format!("{base}{}", desc.get.replace("${name}", &name));
                    Some(self.discover_get_json(&url, "discovery describe").await?)
                }
                None => None,
            };
            if let Some(d) = crate::discovery::build_descriptor(&name, describe_resp.as_ref(), spec)
            {
                out.push(d);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    fn csv_chunks(
        n: usize,
        chunk: &'static [u8],
    ) -> impl futures::Stream<Item = Result<tokio_util::bytes::Bytes, std::io::Error>>
    + Unpin
    + Send
    + 'static {
        futures::stream::iter(
            (0..n).map(move |_| {
                Ok::<_, std::io::Error>(tokio_util::bytes::Bytes::from_static(chunk))
            }),
        )
    }

    /// R71: the native CSV path caps a line at the response limit, as the row
    /// path does, and a body within it still converts.
    #[tokio::test]
    async fn native_csv_line_over_limit_errors() {
        use futures::StreamExt as _;
        let mut chunks = Box::pin(native_csv_chunks(
            csv_chunks(10, b"xxxxxxxx"),
            Some(32),
            b',',
            b'"',
            true,
            Vec::new(),
        ));
        let err = chunks.next().await.unwrap().unwrap_err().to_string();
        assert!(err.contains("a CSV line is longer than 32 bytes"), "{err}");
        // Within the limit: a quoted multi-line field still parses.
        let ok = native_csv_chunks(
            csv_chunks(1, b"id,note\n1,\"a\nb\"\n"),
            Some(32),
            b',',
            b'"',
            true,
            Vec::new(),
        );
        let out: Vec<_> = ok.collect().await;
        assert!(out.iter().all(Result::is_ok), "{out:?}");
    }

    #[cfg(feature = "arrow")]
    #[tokio::test]
    async fn arrow_csv_line_over_limit_errors() {
        use futures::StreamExt as _;
        let mut batches = Box::pin(arrow_csv_batches(
            csv_chunks(10, b"xxxxxxxx"),
            Some(32),
            crate::format::CsvDialect::default(),
            10,
            Vec::new(),
        ));
        let err = batches.next().await.unwrap().unwrap_err().to_string();
        assert!(err.contains("a CSV line is longer than 32 bytes"), "{err}");
    }

    #[test]
    fn locator_walk_classifies_every_step() {
        let job: crate::async_job::AsyncJobConfig = serde_json::from_value(serde_json::json!({
            "submit": { "url": "/s" },
            "job_id": "$.id",
            "poll": { "url": "/p" },
            "status": { "path": "$.s", "success": ["ok"] },
            "fetch": { "url": "/f", "locator_header": "X", "locator_param": "l" }
        }))
        .unwrap();
        let mut walk = LocatorWalk::new(&job, Some(3));
        assert_eq!(
            walk.step(None, Some("a".into())).unwrap(),
            LocatorStep::Next("a".into())
        );
        assert_eq!(
            walk.step(Some("a"), Some("a".into())).unwrap(),
            LocatorStep::Echoed
        );
        assert!(
            walk.step(Some("b"), Some("a".into())).is_err(),
            "an earlier locator"
        );
        // Third page, another locator announced: capped.
        assert_eq!(
            walk.step(Some("a"), Some("c".into())).unwrap(),
            LocatorStep::Capped
        );
        assert_eq!(walk.step(Some("a"), None).unwrap(), LocatorStep::Done);
    }

    #[test]
    fn locator_walk_remembers_long_locators_by_digest() {
        let job: crate::async_job::AsyncJobConfig = serde_json::from_value(serde_json::json!({
            "submit": { "url": "/s" },
            "job_id": "$.id",
            "poll": { "url": "/p" },
            "status": { "path": "$.s", "success": ["ok"] },
            "fetch": { "url": "/f", "locator_header": "X", "locator_param": "l" }
        }))
        .unwrap();
        let long_a = "a".repeat(64 * 1024);
        let long_b = format!("{}b", "a".repeat(64 * 1024 - 1));
        let mut walk = LocatorWalk::new(&job, None);
        assert_eq!(
            walk.step(None, Some(long_a.clone())).unwrap(),
            LocatorStep::Next(long_a.clone())
        );
        assert_eq!(
            walk.step(Some(&long_a), Some(long_b.clone())).unwrap(),
            LocatorStep::Next(long_b.clone()),
            "a locator differing in its last byte is not a repeat"
        );
        assert!(walk.seen.len() == 2, "one 16-byte digest per locator");
        assert!(walk.step(Some(&long_b), Some(long_a)).is_err());
    }

    #[tokio::test]
    async fn a_streamed_body_without_newlines_fails_at_the_response_limit() {
        use futures::StreamExt as _;
        let chunks = |n: usize| {
            futures::stream::iter((0..n).map(|_| {
                Ok::<_, std::io::Error>(tokio_util::bytes::Bytes::from_static(b"xxxxxxxx"))
            }))
        };
        // 80 bytes on one line against a 32-byte limit: the line decoder stops
        // at the limit instead of collecting the whole body.
        let reader = line_capped_body(chunks(10), Some(32));
        let mut pages = Box::pin(crate::format::jsonl_reader_to_value_pages(reader, 10));
        let err = pages.next().await.unwrap().unwrap_err().to_string();
        assert!(err.contains("longer than 32 bytes"), "{err}");
        assert!(err.contains("response size limit"), "{err}");
        let reader = line_capped_body(chunks(10), Some(32));
        let mut pages = Box::pin(crate::format::csv_reader_to_value_pages_with_nulls(
            reader,
            crate::format::CsvDialect::default(),
            10,
            Vec::new(),
        ));
        let err = pages.next().await.unwrap().unwrap_err().to_string();
        assert!(err.contains("a CSV line is longer than 32 bytes"), "{err}");
        // No limit: the same body reads (and fails only as invalid JSON).
        let reader = line_capped_body(chunks(10), None);
        let mut pages = Box::pin(crate::format::jsonl_reader_to_value_pages(reader, 10));
        let err = pages.next().await.unwrap().unwrap_err().to_string();
        assert!(err.contains("not valid JSON"), "{err}");
    }

    #[test]
    fn poll_status_reads_scalars_treats_null_as_unset_and_names_only_the_shape() {
        let body = serde_json::json!({"s": "done", "n": 3, "b": true, "z": null, "o": {}, "a": []});
        assert_eq!(poll_status(&body, "$.s").unwrap().as_deref(), Some("done"));
        assert_eq!(poll_status(&body, "$.n").unwrap().as_deref(), Some("3"));
        assert_eq!(poll_status(&body, "$.b").unwrap().as_deref(), Some("true"));
        assert_eq!(poll_status(&body, "$.z").unwrap(), None);
        let e = poll_status(&body, "$.o").unwrap_err().to_string();
        assert!(
            e.contains("matched an object") && e.contains("top-level keys: "),
            "{e}"
        );
        let e = poll_status(&body, "$.a").unwrap_err().to_string();
        assert!(e.contains("matched an array"), "{e}");
        let e = poll_status(&body, "$.missing").unwrap_err().to_string();
        assert!(e.contains("matched nothing") && !e.contains("done"), "{e}");
    }

    #[test]
    fn json_shape_lists_at_most_twenty_keys_and_no_values() {
        let wide: serde_json::Map<String, Value> = (0..25)
            .map(|i| (format!("k{i:02}"), Value::from("v")))
            .collect();
        let shape = json_shape(&Value::Object(wide));
        assert!(
            shape.ends_with("k19, …") && !shape.contains("k20"),
            "{shape}"
        );
        assert_eq!(json_shape(&serde_json::json!({})), "an empty object");
        assert_eq!(
            json_shape(&serde_json::json!([1, 2])),
            "an array of 2 element(s)"
        );
        assert_eq!(json_shape(&serde_json::json!("x")), "a string");
        assert_eq!(json_shape(&serde_json::json!(1)), "a number");
        assert_eq!(json_shape(&serde_json::json!(false)), "a boolean");
        assert_eq!(json_shape(&Value::Null), "null");
    }

    #[tokio::test]
    async fn matcher_hits_count_per_call_scope() {
        let d = RestDriver::new(RestStreamConfig::new("http://x", "/r")).unwrap();
        let (a, b) = tokio::join!(
            with_matcher_scope(async {
                let first = d.bump_matcher_hits();
                tokio::task::yield_now().await;
                (first, d.bump_matcher_hits())
            }),
            with_matcher_scope(async {
                let first = d.bump_matcher_hits();
                tokio::task::yield_now().await;
                d.reset_matcher_hits();
                (first, d.bump_matcher_hits())
            }),
        );
        assert_eq!(
            a,
            (0, 1),
            "a sibling's reset must not touch this call's count"
        );
        assert_eq!(b, (0, 0));
        assert_eq!(
            d.bump_matcher_hits(),
            0,
            "outside a scope the driver counter is used"
        );
        assert_eq!(d.bump_matcher_hits(), 1);
        d.reset_matcher_hits();
        assert_eq!(d.bump_matcher_hits(), 0);
    }

    #[test]
    fn a_truncated_requests_run_fails_only_for_incremental_passes() {
        let base = RestStreamConfig::new("http://x", "/r").max_pages(2);
        assert!(partitioned_truncation(&base).is_ok());
        let incremental = base
            .clone()
            .replication_method(ReplicationMethod::Incremental)
            .replication_key("updated_at")
            .assume_ordered(true);
        let err = partitioned_truncation(&incremental)
            .unwrap_err()
            .to_string();
        assert!(err.contains("max_pages (2)"), "{err}");
    }

    #[test]
    fn a_truncated_incremental_pass_fails_unless_ordered() {
        let bm = Some(json!(5));
        let cut = RestStreamConfig::new("http://x", "/r")
            .max_pages(3)
            .replication_method(ReplicationMethod::Incremental)
            .replication_key("updated_at");
        let max = PassEnd::Truncated(Truncation::MaxPages { max: 3 });
        let driver = RestDriver::new(cut.clone()).unwrap();
        let err = bookmark_after_pass(max, driver.resume_rules(false), bm.clone())
            .map_err(|t| driver.pass_refusal(t))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("max_pages (3)") && err.contains("replication_bind"),
            "{err}"
        );
        let ordered = RestDriver::new(
            cut.clone()
                .assume_ordered(true)
                .replication_bind(serde_json::from_value(json!({"name": "since"})).unwrap()),
        )
        .unwrap();
        assert_eq!(
            bookmark_after_pass(max, ordered.resume_rules(false), bm.clone()).unwrap(),
            bm
        );
        assert!(bookmark_after_pass(max, ordered.resume_rules(true), bm.clone()).is_err());
        let err = ordered.pass_refusal(Truncation::Cycle).to_string();
        assert!(err.contains("None pagination repeated an earlier"), "{err}");
        let full = RestDriver::new(RestStreamConfig::new("http://x", "/r")).unwrap();
        assert_eq!(
            bookmark_after_pass(max, full.resume_rules(false), bm.clone()).unwrap(),
            None
        );
    }

    #[test]
    fn path_placeholders_are_percent_encoded() {
        let ctx: HashMap<String, Value> = [
            ("id".to_string(), json!("a/b?c#d e")),
            ("n".to_string(), json!(7)),
            ("dot".to_string(), json!("..")),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            substitute_path("/items/{id}/n/{n}", &ctx).unwrap(),
            "/items/a%2Fb%3Fc%23d%20e/n/7"
        );
        let err = substitute_path("/items/{dot}", &ctx).unwrap_err();
        assert!(err.to_string().contains("`{dot}`"), "{err}");
    }

    #[test]
    fn records_path_resolution_tells_absent_from_empty() {
        assert!(records_path_resolves(&json!({"items": []}), "$.items[*]"));
        assert!(records_path_resolves(
            &json!({"d": {"items": {}}}),
            "$.d.items.*"
        ));
        assert!(records_path_resolves(&json!({"items": [1]}), "$.items[*]"));
        assert!(records_path_resolves(&json!([]), "$.items[*]"));
        assert!(records_path_resolves(&Value::Null, "$.items[*]"));
        assert!(!records_path_resolves(
            &json!({"error": "busy"}),
            "$.items[*]"
        ));
        assert!(!records_path_resolves(&json!({"error": "busy"}), "$.items"));
        assert!(!records_path_resolves(&json!({"e": 1}), "$.d.items.*"));
        let nested = "$.orders[*].lines[*]";
        assert!(records_path_resolves(
            &json!({"orders": [{"id": 1}]}),
            nested
        ));
        assert!(records_path_resolves(&json!({"orders": []}), nested));
        assert!(!records_path_resolves(&json!({"error": "busy"}), nested));
        assert!(records_path_resolves(
            &json!({"orders": [{"id": 1}]}),
            "$.orders[*].lines[?(@.qty > 0)]"
        ));
        assert!(records_path_resolves(&json!({"items": []}), "$.items[0]"));
    }

    #[test]
    fn a_zero_poll_interval_is_clamped_to_one_second() {
        assert_eq!(poll_cap(0), Duration::from_secs(1));
        assert_eq!(poll_cap(5), Duration::from_secs(5));
        assert_eq!(
            next_poll_delay(poll_cap(0), poll_cap(0)),
            Duration::from_secs(1)
        );
    }
    use super::*;
    use serde_json::json;

    #[test]
    fn next_poll_delay_doubles_then_caps() {
        let cap = Duration::from_secs(15);
        // Exponential doubling below the cap.
        assert_eq!(
            next_poll_delay(Duration::from_secs(1), cap),
            Duration::from_secs(2)
        );
        assert_eq!(
            next_poll_delay(Duration::from_secs(2), cap),
            Duration::from_secs(4)
        );
        assert_eq!(
            next_poll_delay(Duration::from_secs(4), cap),
            Duration::from_secs(8)
        );
        // Doubling past the cap clamps to the cap.
        assert_eq!(next_poll_delay(Duration::from_secs(8), cap), cap);
        assert_eq!(next_poll_delay(cap, cap), cap);
        // A zero cap (interval_secs: 0) keeps the delay at zero (poll as fast as possible).
        assert_eq!(
            next_poll_delay(Duration::ZERO, Duration::ZERO),
            Duration::ZERO
        );
        // Saturating: a huge current delay never overflows.
        assert_eq!(next_poll_delay(Duration::from_secs(u64::MAX), cap), cap);
    }

    #[test]
    fn value_max_consolidates_partition_bookmarks() {
        // First value seeds the max.
        assert_eq!(
            value_max(None, json!("2026-01-01")),
            Some(json!("2026-01-01"))
        );
        // Strings compare lexicographically (ISO timestamps sort correctly).
        assert_eq!(
            value_max(Some(json!("2026-01-01")), json!("2026-03-01")),
            Some(json!("2026-03-01"))
        );
        assert_eq!(
            value_max(Some(json!("2026-03-01")), json!("2026-01-01")),
            Some(json!("2026-03-01"))
        );
        // Numbers compare numerically.
        assert_eq!(value_max(Some(json!(5)), json!(10)), Some(json!(10)));
        assert_eq!(value_max(Some(json!(10)), json!(5)), Some(json!(10)));
        // The same exact ordering the in-pass fold uses.
        assert_eq!(value_max(Some(json!("9")), json!("10")), Some(json!("10")));
        assert_eq!(value_max(Some(json!("10")), json!("9")), Some(json!("10")));
        assert_eq!(
            value_max(
                Some(json!(9_007_199_254_740_993_u64)),
                json!(9_007_199_254_740_992_u64)
            ),
            Some(json!(9_007_199_254_740_993_u64))
        );
        assert_eq!(
            value_max(Some(json!("10.5")), json!(3)),
            Some(json!("10.5"))
        );
        assert_eq!(value_max(Some(json!(3)), json!("2.5")), Some(json!(3)));
    }

    #[test]
    fn injected_policy_applies_when_legacy_fields_at_defaults() {
        // Config left at the default max_retries/retry_backoff → injection wins.
        let stream =
            RestStream::new(RestStreamConfig::new("https://api.example.com", "/items")).unwrap();
        let injected = faucet_core::RetryPolicy {
            max_attempts: 9,
            base: Duration::from_secs(7),
            ..faucet_core::RetryPolicy::default()
        };
        let stream = stream.with_retry_policy(injected);
        assert_eq!(stream.inner.driver().retry_policy.max_attempts, 9);
        assert_eq!(
            stream.inner.driver().retry_policy.base,
            Duration::from_secs(7)
        );
    }

    #[test]
    fn legacy_fields_take_precedence_over_injected_policy() {
        // User set max_retries explicitly → the injected policy is ignored and
        // the connector's own legacy fields keep governing retries.
        let config = RestStreamConfig::new("https://api.example.com", "/items").max_retries(7);
        let stream = RestStream::new(config).unwrap();
        // Default policy derived from legacy fields: max_attempts = 7 + 1.
        assert_eq!(stream.inner.driver().retry_policy.max_attempts, 8);
        let injected = faucet_core::RetryPolicy {
            max_attempts: 99,
            base: Duration::from_secs(42),
            ..faucet_core::RetryPolicy::default()
        };
        let stream = stream.with_retry_policy(injected);
        // Unchanged: the legacy max_retries(7) still wins.
        assert_eq!(stream.inner.driver().retry_policy.max_attempts, 8);
        assert_eq!(
            stream.inner.driver().retry_policy.base,
            DEFAULT_RETRY_BACKOFF
        );
    }

    #[test]
    fn redact_error_url_hides_api_key_query_param() {
        // #321 L2: a custom `api_key_query` param name is redacted by name.
        let auth = AuthSpec::Inline(Auth::ApiKeyQuery {
            param: "api_token".into(),
            value: "SUPERSECRET".into(),
        });
        let url =
            reqwest::Url::parse("https://api.example.com/v1/items?page=2&api_token=SUPERSECRET")
                .unwrap();
        let redacted = redact_error_url(&url, &auth);
        assert!(
            !redacted.contains("SUPERSECRET"),
            "secret must be gone: {redacted}"
        );
        assert!(redacted.contains("api_token=%2A%2A%2A") || redacted.contains("api_token=***"));
        assert!(
            redacted.contains("page=2"),
            "non-secret param kept: {redacted}"
        );
    }

    #[test]
    fn redact_error_url_without_api_key_query_still_scrubs_common_keys() {
        // Non-ApiKeyQuery auth: the shared redaction still strips common secret
        // query keys and userinfo.
        let auth: AuthSpec<Auth> = AuthSpec::Inline(Auth::None);
        let url = reqwest::Url::parse("https://u:pw@api.example.com/v1/items?token=abc").unwrap();
        let redacted = redact_error_url(&url, &auth);
        assert!(
            !redacted.contains("abc"),
            "common secret key redacted: {redacted}"
        );
        assert!(!redacted.contains("pw@"), "userinfo redacted: {redacted}");
    }

    #[test]
    fn test_substitute_context_substitutes_placeholders() {
        let mut ctx = HashMap::new();
        ctx.insert("org_id".to_string(), json!("acme"));
        ctx.insert("repo".to_string(), json!("myrepo"));
        let result =
            faucet_core::util::substitute_context("/orgs/{org_id}/repos/{repo}/issues", &ctx);
        assert_eq!(result, "/orgs/acme/repos/myrepo/issues");
    }

    #[test]
    fn test_substitute_context_no_placeholders() {
        let ctx = HashMap::new();
        let result = faucet_core::util::substitute_context("/api/users", &ctx);
        assert_eq!(result, "/api/users");
    }

    #[test]
    fn test_substitute_context_numeric_value() {
        let mut ctx = HashMap::new();
        ctx.insert("id".to_string(), json!(42));
        let result = faucet_core::util::substitute_context("/items/{id}", &ctx);
        assert_eq!(result, "/items/42");
    }

    #[test]
    fn test_parse_retry_after_valid() {
        let mut headers = HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("30"),
        );
        assert_eq!(parse_retry_after(&headers), Duration::from_secs(30));
    }

    #[test]
    fn test_parse_retry_after_missing_defaults_to_60() {
        assert_eq!(
            parse_retry_after(&HeaderMap::new()),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn test_parse_retry_after_non_numeric_defaults_to_60() {
        let mut headers = HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("not-a-number"),
        );
        assert_eq!(parse_retry_after(&headers), Duration::from_secs(60));
    }

    #[test]
    fn test_parse_retry_after_http_date() {
        // RFC 7231 permits an HTTP-date form instead of delta-seconds.
        let future = std::time::SystemTime::now() + Duration::from_secs(7200);
        let date = httpdate::fmt_http_date(future);
        let mut headers = HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_str(&date).unwrap(),
        );
        let d = parse_retry_after(&headers);
        // ~2 hours out — must not collapse to the 60s fallback.
        assert!(
            d > Duration::from_secs(3600),
            "expected ~2h from HTTP-date, got {d:?}"
        );
        assert!(
            d <= Duration::from_secs(7200),
            "should not exceed the target instant, got {d:?}"
        );
    }

    #[test]
    fn test_parse_retry_after_past_http_date_is_zero() {
        // A date already in the past → retry now (zero wait), not the fallback.
        let past = std::time::SystemTime::now() - Duration::from_secs(3600);
        let date = httpdate::fmt_http_date(past);
        let mut headers = HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_str(&date).unwrap(),
        );
        assert_eq!(parse_retry_after(&headers), Duration::ZERO);
    }

    #[test]
    fn test_new_rejects_invalid_expiry_ratio_zero() {
        let config = RestStreamConfig::new("https://example.com", "/data").auth(Auth::OAuth2 {
            token_url: "https://auth.example.com/token".into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
            scopes: vec![],
            expiry_ratio: 0.0,
        });
        let result = RestStream::new(config);
        assert!(result.is_err());
        assert!(matches!(result, Err(FaucetError::Auth(_))));
    }

    #[test]
    fn test_new_rejects_invalid_expiry_ratio_negative() {
        let config = RestStreamConfig::new("https://example.com", "/data").auth(Auth::OAuth2 {
            token_url: "https://auth.example.com/token".into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
            scopes: vec![],
            expiry_ratio: -0.5,
        });
        assert!(RestStream::new(config).is_err());
    }

    #[test]
    fn test_new_rejects_invalid_expiry_ratio_above_one() {
        let config = RestStreamConfig::new("https://example.com", "/data").auth(Auth::OAuth2 {
            token_url: "https://auth.example.com/token".into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
            scopes: vec![],
            expiry_ratio: 1.5,
        });
        assert!(RestStream::new(config).is_err());
    }

    #[test]
    fn test_new_accepts_valid_expiry_ratio() {
        let config = RestStreamConfig::new("https://example.com", "/data").auth(Auth::OAuth2 {
            token_url: "https://auth.example.com/token".into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
            scopes: vec![],
            expiry_ratio: 1.0,
        });
        assert!(RestStream::new(config).is_ok());
    }

    #[test]
    fn test_new_with_no_auth_succeeds() {
        let config = RestStreamConfig::new("https://example.com", "/data");
        assert!(RestStream::new(config).is_ok());
    }

    #[test]
    fn test_new_with_timeout() {
        let config =
            RestStreamConfig::new("https://example.com", "/data").timeout(Duration::from_secs(10));
        assert!(RestStream::new(config).is_ok());
    }

    #[test]
    fn test_substitute_context_missing_placeholder_unchanged() {
        let mut ctx = HashMap::new();
        ctx.insert("org".to_string(), json!("acme"));
        let result = faucet_core::util::substitute_context("/items/{missing}", &ctx);
        assert_eq!(result, "/items/{missing}");
    }

    #[test]
    fn test_substitute_context_boolean_value() {
        let mut ctx = HashMap::new();
        ctx.insert("flag".to_string(), json!(true));
        let result = faucet_core::util::substitute_context("/items/{flag}", &ctx);
        assert_eq!(result, "/items/true");
    }

    #[test]
    fn rest_source_connector_name_is_rest() {
        use faucet_core::Source;
        let source = RestStream::new(RestStreamConfig::new("https://example.com", "/data"))
            .expect("minimal RestStream construction");
        assert_eq!(source.connector_name(), "rest");
    }

    #[test]
    fn dataset_uri_combines_base_and_path() {
        use faucet_core::Source;
        let source = RestStream::new(RestStreamConfig::new(
            "https://api.example.com",
            "/v1/users",
        ))
        .unwrap();
        assert_eq!(source.dataset_uri(), "https://api.example.com/v1/users");
    }

    #[test]
    fn sql_from_object_parses_the_driving_object() {
        // Common shapes: with WHERE, with a leading newline/whitespace, lowercase
        // keyword, trailing clause, and a field literally containing "from".
        assert_eq!(
            sql_from_object("SELECT Id, Name FROM Account WHERE IsDeleted = false"),
            Some("Account".to_string())
        );
        assert_eq!(
            sql_from_object("SELECT Id\nFROM Custom_Quote__c\nORDER BY Id"),
            Some("Custom_Quote__c".to_string())
        );
        assert_eq!(
            sql_from_object("select id from contact"),
            Some("contact".to_string())
        );
        assert_eq!(
            sql_from_object("SELECT Id FROM Opportunity_Line_Item"),
            Some("Opportunity_Line_Item".to_string())
        );
        // No FROM → None (caller falls back to a hash).
        assert_eq!(sql_from_object("SELECT 1"), None);
    }

    #[test]
    fn sql_from_object_ignores_subquery_and_quoted_from() {
        // A parent-child relationship subquery in the SELECT list: its FROM is
        // inside parens and must not be mistaken for the driving object.
        assert_eq!(
            sql_from_object(
                "SELECT Id, (SELECT Id FROM Contacts WHERE IsDeleted = false) FROM Account"
            ),
            Some("Account".to_string())
        );
        // "from" inside a quoted literal is not a clause keyword.
        assert_eq!(
            sql_from_object("SELECT Id FROM Lead WHERE Source = 'from web'"),
            Some("Lead".to_string())
        );
    }

    #[test]
    fn async_job_object_reads_query_field() {
        assert_eq!(
            async_job_object(
                Some(&serde_json::json!({
                    "operation": "queryAll",
                    "query": "SELECT Id FROM Lead"
                })),
                "/query"
            ),
            Some("Lead".to_string())
        );
        // Missing query / missing body → None.
        assert_eq!(
            async_job_object(
                Some(&serde_json::json!({"operation": "queryAll"})),
                "/query"
            ),
            None
        );
        assert_eq!(async_job_object(None, "/query"), None);
    }

    #[test]
    fn async_job_object_follows_a_non_default_query_path() {
        // The statement need not sit at top-level `query`: a nested or
        // differently-named key used to silently collapse every object onto
        // one dataset identity (#654 M23).
        assert_eq!(
            async_job_object(
                Some(&serde_json::json!({"request": {"sql": "SELECT Id FROM Account"}})),
                "/request/sql"
            ),
            Some("Account".to_string())
        );
        // The default pointer finds nothing in that body.
        assert_eq!(
            async_job_object(
                Some(&serde_json::json!({"request": {"sql": "SELECT Id FROM Account"}})),
                "/query"
            ),
            None
        );
    }

    #[test]
    fn terminal_locator_honours_the_configured_sentinels() {
        let default = vec!["null".to_string()];
        // Empty is always terminal, whatever the list says.
        assert!(is_terminal_locator("", &default));
        assert!(is_terminal_locator("   ", &[]));
        // The default sentinel, case-insensitively and after trimming.
        assert!(is_terminal_locator(" NULL ", &default));
        assert!(!is_terminal_locator("abc123", &default));
        // A vendor signalling with its own sentinel is now expressible; the
        // default one stops being special once replaced.
        let custom = vec!["EOF".to_string(), "-1".to_string()];
        assert!(is_terminal_locator("eof", &custom));
        assert!(is_terminal_locator("-1", &custom));
        assert!(
            !is_terminal_locator("null", &custom),
            "replacing the list must replace it, not extend it"
        );
    }

    #[test]
    fn inject_sql_predicate_adds_or_wraps_where() {
        // No WHERE, no trailing clause → append WHERE.
        assert_eq!(
            inject_sql_predicate(
                "SELECT Id FROM Account",
                "SystemModstamp > 2026-01-01T00:00:00Z"
            ),
            "SELECT Id FROM Account WHERE SystemModstamp > 2026-01-01T00:00:00Z"
        );
        // Existing WHERE → wrap in parens + AND (keeps OR precedence correct).
        assert_eq!(
            inject_sql_predicate(
                "SELECT Id FROM Account WHERE IsActive = true OR Rating = 'Hot'",
                "SystemModstamp > 2026-01-01T00:00:00Z"
            ),
            "SELECT Id FROM Account WHERE (IsActive = true OR Rating = 'Hot') AND (SystemModstamp > 2026-01-01T00:00:00Z)"
        );
        // Trailing ORDER BY → predicate goes before it.
        assert_eq!(
            inject_sql_predicate("SELECT Id FROM Account ORDER BY Id", "X > 1"),
            "SELECT Id FROM Account WHERE X > 1 ORDER BY Id"
        );
        // WHERE + trailing LIMIT (newline-tolerant).
        assert_eq!(
            inject_sql_predicate("SELECT Id\nFROM Account\nWHERE A = 1\nLIMIT 10", "X > 1"),
            "SELECT Id\nFROM Account\nWHERE (A = 1) AND (X > 1) LIMIT 10"
        );
    }

    #[test]
    fn inject_sql_predicate_ignores_subquery_and_quoted_keywords() {
        // A subquery's WHERE (inside parens) is not the outer statement's WHERE:
        // the predicate must attach at the top level, after the subquery.
        assert_eq!(
            inject_sql_predicate(
                "SELECT Id, (SELECT Id FROM Contacts WHERE IsDeleted = false) FROM Account",
                "X > 1"
            ),
            "SELECT Id, (SELECT Id FROM Contacts WHERE IsDeleted = false) FROM Account WHERE X > 1"
        );
        // Outer WHERE + subquery WHERE: only the outer one is wrapped.
        assert_eq!(
            inject_sql_predicate(
                "SELECT Id, (SELECT Id FROM Contacts WHERE A = 1) FROM Account WHERE B = 2",
                "X > 1"
            ),
            "SELECT Id, (SELECT Id FROM Contacts WHERE A = 1) FROM Account WHERE (B = 2) AND (X > 1)"
        );
        // A clause keyword inside a quoted literal is data, not a boundary.
        assert_eq!(
            inject_sql_predicate("SELECT Id FROM A WHERE Name = 'a limit b'", "X > 1"),
            "SELECT Id FROM A WHERE (Name = 'a limit b') AND (X > 1)"
        );
    }

    #[test]
    fn incremental_source_auto_opts_into_state_key() {
        use faucet_core::{ReplicationMethod, Source};
        // Full-table + no explicit key → not resumable.
        let ft = RestStream::new(RestStreamConfig::new("https://api.example.com", "/x")).unwrap();
        assert_eq!(ft.state_key(), None);
        // Incremental + replication_key → auto-opts-in (Some), so the executor
        // wraps it and persists the bookmark (#630).
        let mut cfg = RestStreamConfig::new("https://api.example.com", "/x");
        cfg.replication_method = ReplicationMethod::Incremental;
        cfg.replication_key = Some("SystemModstamp".into());
        let inc = RestStream::new(cfg).unwrap();
        assert!(inc.state_key().is_some());
        // An explicit key always wins.
        let mut cfg2 = RestStreamConfig::new("https://api.example.com", "/x");
        cfg2.state_key = Some("mykey".into());
        let ex = RestStream::new(cfg2).unwrap();
        assert_eq!(ex.state_key().as_deref(), Some("mykey"));
    }

    #[test]
    fn a_persisted_cursor_opts_into_a_state_key() {
        use faucet_core::Source;
        let cfg = RestStreamConfig::new("https://api.example.com", "/x")
            .pagination(PaginationStyle::Cursor {
                next_token_path: "$.next".into(),
                param_name: "cursor".into(),
            })
            .persist_cursor(true);
        let key = RestStream::new(cfg).unwrap().state_key();
        assert!(key.is_some_and(|k| k.starts_with("rest:")));
    }

    fn template_job() -> crate::async_job::AsyncJobConfig {
        serde_json::from_value(json!({
            "submit": { "method": "POST", "url": "/g", "json": { "q": "orders(query: \"${faucet.filter}\")" } },
            "job_id": "$.id",
            "poll": { "url": "/g" },
            "status": { "path": "$.s", "success": ["COMPLETED"] },
            "fetch": { "url_from": "$.url" },
            "incremental": { "inject": { "mode": "template", "template": "updated_at:>${bookmark}" } }
        }))
        .unwrap()
    }

    #[test]
    fn template_push_down_opts_into_state_and_bookmarks_without_a_key() {
        use faucet_core::{ReplicationMethod, Source};
        let mut cfg = RestStreamConfig::new("https://shop.example", "/g");
        cfg.replication_method = ReplicationMethod::Incremental;
        cfg.async_job = Some(template_job());
        let s = RestStream::new(cfg)
            .unwrap()
            .with_now_override_rfc3339("2026-09-29T12:00:00Z");
        assert!(s.state_key().is_some());
        assert_eq!(
            s.async_job_new_bookmark(),
            Some(json!("2026-09-29T11:55:00Z"))
        );
    }

    #[tokio::test]
    async fn template_push_down_without_submit_body_is_untouched() {
        let mut job = template_job();
        job.submit.json = None;
        let mut cfg = RestStreamConfig::new("https://shop.example", "/g");
        cfg.replication_method = faucet_core::ReplicationMethod::Incremental;
        let s = RestStream::new(cfg).unwrap();
        assert_eq!(s.incremental_submit_json(&job).await.unwrap(), None);
        let bad = RestStream::new(RestStreamConfig::new("https://shop.example", "/g")).unwrap();
        *bad.inner.driver().runtime_start.lock().await = Some(json!({ "not": "a scalar" }));
        assert!(bad.incremental_submit_json(&template_job()).await.is_err());
    }

    #[test]
    fn fetch_url_error_names_an_expired_signed_url() {
        let job = template_job();
        let e = |status| FaucetError::HttpStatus {
            status,
            url: "u".into(),
            body: "b".into(),
        };
        for status in [401, 403, 404, 410] {
            let msg = fetch_url_error(e(status), &job).to_string();
            assert!(
                msg.contains("expire") && msg.contains(&status.to_string()),
                "{msg}"
            );
        }
        assert!(matches!(
            fetch_url_error(e(500), &job),
            FaucetError::HttpStatus { .. }
        ));
        let mut templated = job.clone();
        templated.fetch.url_from = None;
        templated.fetch.url = Some("/r".into());
        assert!(matches!(
            fetch_url_error(e(403), &templated),
            FaucetError::HttpStatus { .. }
        ));
    }

    #[test]
    fn sql_literal_quotes_by_type() {
        use serde_json::json;
        // Datetime / date → unquoted (datetime literal).
        assert_eq!(
            sql_literal(&json!("2026-08-28T12:00:00Z")),
            "2026-08-28T12:00:00Z"
        );
        assert_eq!(sql_literal(&json!("2026-08-28")), "2026-08-28");
        // Plain string → single-quoted.
        assert_eq!(sql_literal(&json!("Hot")), "'Hot'");
        // Number → bare.
        assert_eq!(sql_literal(&json!(42)), "42");
        assert!(is_sql_datetime("2026-08-28T00:00:00+05:30"));
        // API-57: a colon-less offset is normalised, not quoted.
        assert_eq!(
            sql_literal(&json!("2026-08-28T12:00:00.000+0000")),
            "2026-08-28T12:00:00Z"
        );
        assert_eq!(
            sql_literal(&json!("2026-08-28T12:00:00.250+0530")),
            "2026-08-28T12:00:00.250+05:30"
        );
        assert!(!is_sql_datetime("not-a-date"));
    }

    #[test]
    fn dataset_uri_redacts_credentials() {
        use faucet_core::Source;
        let source = RestStream::new(RestStreamConfig::new(
            "https://user:secret@api.example.com",
            "/v1/data",
        ))
        .unwrap();
        assert_eq!(source.dataset_uri(), "https://api.example.com/v1/data");
    }
}

/// Mutual-TLS unit tests (#495). Lib-level so llvm-cov attributes coverage of
/// `apply_client_tls` / `build_identity` / the `new()` TLS branch reliably.
#[cfg(all(test, feature = "mtls"))]
mod mtls_tests {
    use super::*;
    use crate::config::TlsClientConfig;

    const CERT: &str = include_str!("../tests/fixtures/mtls/cert.pem");
    const KEY: &str = include_str!("../tests/fixtures/mtls/key.pem");

    fn pem() -> TlsClientConfig {
        TlsClientConfig {
            client_cert: Some(CERT.to_string()),
            client_key: Some(KEY.to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn pem_identity_builds() {
        let cfg = RestStreamConfig::new("https://x.test", "/y").tls(pem());
        assert!(RestStream::new(cfg).is_ok());
    }

    #[test]
    fn min_version_branches_are_exercised() {
        // 1.2 is universally supported and must build.
        let mut tls = pem();
        tls.min_version = Some("1.2".into());
        assert!(RestStream::new(RestStreamConfig::new("https://x.test", "/y").tls(tls)).is_ok());
        // 1.3 exercises the other branch; some native-tls backends (e.g. macOS
        // SecureTransport) reject a 1.3 floor at client-build time, so only
        // require it not to panic.
        let mut tls = pem();
        tls.min_version = Some("1.3".into());
        let _ = RestStream::new(RestStreamConfig::new("https://x.test", "/y").tls(tls));
    }

    #[test]
    fn pkcs12_identity_builds() {
        let p12 = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/mtls/identity.p12"
        );
        let tls = TlsClientConfig {
            client_identity_pkcs12: Some(p12.to_string()),
            pkcs12_password: Some("changeit".into()),
            ..Default::default()
        };
        let cfg = RestStreamConfig::new("https://x.test", "/y").tls(tls);
        assert!(RestStream::new(cfg).is_ok());
    }

    #[test]
    fn invalid_pem_errors_without_leaking_key() {
        let tls = TlsClientConfig {
            client_cert: Some("-----BEGIN CERTIFICATE-----\nbad\n-----END CERTIFICATE-----".into()),
            client_key: Some("SUPERSECRETKEY".into()),
            ..Default::default()
        };
        let cfg = RestStreamConfig::new("https://x.test", "/y").tls(tls);
        let err = RestStream::new(cfg)
            .map(|_| ())
            .expect_err("bad PEM must error");
        assert!(!err.to_string().contains("SUPERSECRETKEY"));
    }

    #[test]
    fn missing_pkcs12_file_errors() {
        let tls = TlsClientConfig {
            client_identity_pkcs12: Some("/no/such.p12".into()),
            pkcs12_password: Some("x".into()),
            ..Default::default()
        };
        let cfg = RestStreamConfig::new("https://x.test", "/y").tls(tls);
        assert!(RestStream::new(cfg).is_err());
    }
}

#[cfg(test)]
mod patch_edge_tests {
    use super::*;
    use crate::config::RestStreamConfig;
    use serde_json::json;

    fn bulk_job_json(submit_json: Option<Value>) -> crate::async_job::AsyncJobConfig {
        let mut submit = json!({ "method": "POST", "url": "/jobs" });
        if let Some(j) = submit_json {
            submit["json"] = j;
        }
        serde_json::from_value(json!({
            "submit": submit,
            "job_id": "$.id",
            "poll": { "url": "/jobs/${job_id}", "interval_secs": 0, "timeout_secs": 1 },
            "status": { "path": "$.state", "success": ["ok"] },
            "fetch": { "url": "/jobs/${job_id}/result" }
        }))
        .unwrap()
    }

    #[test]
    fn sql_from_object_empty_identifier_is_none() {
        // The token after FROM strips to nothing → no driving object.
        assert_eq!(sql_from_object("SELECT Id FROM ,"), None);
    }

    #[test]
    fn top_level_tokens_honors_backslash_escaped_quotes() {
        // The escaped quote must not close the literal: the quoted `limit`
        // stays inside one dirty token and never surfaces as a clause keyword.
        let q = r"SELECT Id FROM A WHERE n = 'a\'limit\'b' LIMIT 5";
        let toks = top_level_tokens(q);
        assert!(toks.iter().any(|(_, t)| *t == "LIMIT"));
        assert!(toks.iter().all(|(_, t)| !t.contains('\'')));
        // …and the injector places the predicate before the REAL clause.
        assert_eq!(
            inject_sql_predicate(q, "X > 1"),
            r"SELECT Id FROM A WHERE (n = 'a\'limit\'b') AND (X > 1) LIMIT 5"
        );
    }

    #[test]
    fn sql_literal_bool_and_composite_values() {
        assert_eq!(sql_literal(&json!(true)), "true");
        assert_eq!(sql_literal(&json!(false)), "false");
        // Non-scalars stringify quoted (defensive; bookmarks are scalars).
        assert_eq!(sql_literal(&json!([1, 2])), "'[1,2]'");
        assert_eq!(
            sql_literal(&json!(r"a\' OR Name != '")),
            r"'a\\\' OR Name != \''"
        );
        assert_eq!(sql_literal(&json!(r"ends\")), r"'ends\\'");
    }

    #[test]
    fn inject_sql_predicate_ignores_clause_words_in_the_select_list() {
        assert_eq!(
            inject_sql_predicate("SELECT Id, Offset, Limit FROM T ORDER BY Id", "X > 1"),
            "SELECT Id, Offset, Limit FROM T WHERE X > 1 ORDER BY Id"
        );
    }

    #[test]
    fn full_table_async_job_emits_no_bookmark() {
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.async_job = Some(bulk_job_json(Some(json!({ "query": "SELECT Id FROM A" }))));
        let s = RestStream::new(cfg).unwrap();
        assert!(s.async_job_new_bookmark().is_none());
    }

    #[test]
    fn dataset_uri_uses_object_or_stable_job_hash() {
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.async_job = Some(bulk_job_json(Some(
            json!({ "query": "SELECT Id FROM Lead" }),
        )));
        let s = RestStream::new(cfg).unwrap();
        assert!(
            faucet_core::Source::dataset_uri(&s).ends_with("/objects/Lead"),
            "{}",
            faucet_core::Source::dataset_uri(&s)
        );

        // No parseable object → a stable 16-hex job hash, deterministic across
        // instances (it feeds persisted catalog/lineage identity).
        let mk = || {
            let mut cfg = RestStreamConfig::new("https://api.example.com", "");
            cfg.async_job = Some(bulk_job_json(Some(json!({ "report_type": "x" }))));
            RestStream::new(cfg).unwrap()
        };
        let (a, b) = (
            faucet_core::Source::dataset_uri(&mk()),
            faucet_core::Source::dataset_uri(&mk()),
        );
        assert_eq!(a, b);
        let suffix = a.rsplit("/job/").next().unwrap();
        assert_eq!(suffix.len(), 16, "{a}");
        assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn auto_state_key_derives_from_dataset_identity() {
        let mk = |query: &str| {
            let mut cfg = RestStreamConfig::new("https://api.example.com", "");
            cfg.replication_method = ReplicationMethod::Incremental;
            cfg.replication_key = Some("m".into());
            cfg.async_job = Some(bulk_job_json(Some(json!({ "query": query }))));
            faucet_core::Source::state_key(&RestStream::new(cfg).unwrap()).unwrap()
        };
        let (a, b) = (mk("SELECT Id FROM Lead"), mk("SELECT Id FROM Account"));
        assert!(a.starts_with("rest:"), "{a}");
        assert_ne!(a, b, "two sources must never collide on one bookmark key");
        assert_eq!(a, mk("SELECT Id FROM Lead"), "stable across constructions");
    }

    #[test]
    fn extract_page_strips_odata_control_fields() {
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.odata = Some(serde_json::from_value(json!({ "entity": "Orders" })).unwrap());
        cfg.records_path = Some("$.value[*]".into());
        let s = RestStream::new(cfg).unwrap();
        let body = json!({ "value": [
            { "@odata.etag": "W/\"1\"", "Id": 1, "Name": "a" },
        ]});
        let recs = s.extract_page(&body).unwrap();
        assert_eq!(recs, vec![json!({ "Id": 1, "Name": "a" })]);
    }

    fn paged(records_path: Option<&str>, pagination: Value) -> RestStream {
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.records_path = records_path.map(str::to_owned);
        cfg.pagination = serde_json::from_value(pagination).unwrap();
        RestStream::new(cfg).unwrap()
    }

    fn page_body() -> Value {
        json!({
            "data": [{ "id": 1, "next": "in-record" }, { "id": 2 }],
            "meta": { "next": "c2", "total": 2, "link": "https://api.example.com/p2" }
        })
    }

    #[test]
    fn take_page_moves_the_records_and_leaves_the_paths_read_later() {
        let styles = [
            json!({ "type": "None" }),
            json!({ "type": "LinkHeader" }),
            json!({ "type": "Cursor", "next_token_path": "$.meta.next", "param_name": "c" }),
            json!({ "type": "CursorInBody", "next_token_path": "$.meta.next",
                    "body_cursor_field": "after" }),
            json!({ "type": "NextLinkInBody", "next_link_path": "$.meta.link" }),
            json!({ "type": "PageNumber", "param_name": "p", "start_page": 1,
                    "page_size": null, "page_size_param": null }),
            json!({ "type": "Offset", "offset_param": "o", "limit_param": "l", "limit": 2,
                    "total_path": "$.meta.total" }),
            json!({ "type": "OffsetInBody", "offset_field": "o", "limit_field": "l",
                    "limit": 2, "total_path": "$.meta.total" }),
        ];
        for style in styles {
            let s = paged(Some("$.data[*]"), style.clone());
            let original = page_body();
            let mut body = original.clone();
            assert_eq!(
                s.take_page(&mut body).unwrap(),
                s.extract_page(&original).unwrap(),
                "{style}"
            );
            assert_eq!(body["data"], json!([]), "{style}: the records were moved");
            assert_eq!(body["meta"], original["meta"], "{style}");
        }
    }

    #[test]
    fn take_page_copies_when_a_later_path_can_see_the_records() {
        let inside = [
            (
                Some("$.data[*]"),
                json!({ "type": "Cursor", "next_token_path": "$.data[0].next",
                        "param_name": "c" }),
            ),
            (
                Some("$.data[*]"),
                json!({ "type": "Cursor", "next_token_path": "$..next", "param_name": "c" }),
            ),
            (
                Some("$.data[*]"),
                json!({ "type": "Offset", "offset_param": "o", "limit_param": "l", "limit": 2,
                        "total_path": null, "rows_path": "$.data" }),
            ),
            (
                Some("$.data[*]"),
                json!({ "type": "OffsetInBody", "offset_field": "o", "limit_field": "l",
                        "limit": 2, "rows_path": "$.data" }),
            ),
            (
                None,
                json!({ "type": "NextLinkInBody", "next_link_path": "$.meta.link" }),
            ),
            (Some("$.data[?(@.id > 0)]"), json!({ "type": "None" })),
        ];
        for (path, style) in inside {
            let s = paged(path, style.clone());
            let original = page_body();
            let mut body = original.clone();
            assert_eq!(
                s.take_page(&mut body).unwrap(),
                s.extract_page(&original).unwrap(),
                "{style}"
            );
            assert_eq!(body, original, "{style}: the body must stay whole");
        }

        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.records_multi =
            serde_json::from_value(json!([{ "path": "$.data[*]", "op": "u" }])).unwrap();
        let s = RestStream::new(cfg).unwrap();
        let mut body = page_body();
        assert_eq!(s.take_page(&mut body).unwrap().len(), 2);
        assert_eq!(body, page_body(), "records_multi keeps the copying path");
    }

    #[test]
    fn take_page_keeps_extract_page_errors_and_post_processing() {
        let s = paged(Some("$.rows[*]"), json!({ "type": "None" }));
        let mut body = page_body();
        let taken = s.take_page(&mut body).unwrap_err().to_string();
        assert_eq!(taken, s.extract_page(&page_body()).unwrap_err().to_string());
        assert!(taken.contains("matched nothing"), "{taken}");
        assert!(
            taken.contains("in-record"),
            "the excerpt shows the whole body: {taken}"
        );

        let s = paged(Some("$.data["), json!({ "type": "None" }));
        assert_eq!(
            s.take_page(&mut page_body()).unwrap_err().to_string(),
            s.extract_page(&page_body()).unwrap_err().to_string()
        );

        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.drop_key_prefixes = vec!["_".to_string()];
        cfg.records_path = Some("$.data[*]".into());
        let s = RestStream::new(cfg).unwrap();
        let mut body = json!({ "data": [{ "_links": 1, "id": 1 }] });
        assert_eq!(s.take_page(&mut body).unwrap(), vec![json!({ "id": 1 })]);

        let s = paged(None, json!({ "type": "None" }));
        let mut body = json!([{ "id": 1 }, { "id": 2 }]);
        assert_eq!(
            s.take_page(&mut body).unwrap(),
            vec![json!({ "id": 1 }), json!({ "id": 2 })]
        );
        assert_eq!(body, Value::Null);
    }

    #[test]
    fn the_advance_from_path_is_a_later_read() {
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.records_path = Some("$.data[*]".into());
        cfg.replication_bind = Some(
            serde_json::from_value(json!({
                "name": "since", "advance_from": "$.data[0].id"
            }))
            .unwrap(),
        );
        cfg.replication_method = ReplicationMethod::Incremental;
        cfg.replication_key = Some("id".into());
        let s = RestStream::new(cfg).unwrap();
        let mut body = page_body();
        assert_eq!(s.take_page(&mut body).unwrap().len(), 2);
        assert_eq!(body, page_body());
    }

    #[test]
    fn extract_page_drops_configured_prefixes_for_any_protocol() {
        // The need is generic; only the prefix was OData's. A JSON:API / HAL
        // envelope can now be stripped without a code change (#654 M24).
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.drop_key_prefixes = vec!["_".to_string(), "links".to_string()];
        cfg.records_path = Some("$.data[*]".into());
        let s = RestStream::new(cfg).unwrap();
        let body = json!({ "data": [
            { "_links": {"self": "/x"}, "links": {"next": "/y"}, "id": 1, "name": "a" },
        ]});
        assert_eq!(
            s.extract_page(&body).unwrap(),
            vec![json!({ "id": 1, "name": "a" })]
        );
    }

    #[test]
    fn an_odata_block_still_implies_the_odata_prefix_alongside_explicit_ones() {
        // Existing `odata:` configs must keep stripping `@odata.` without
        // naming it, even once the list is used for something else.
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.odata = Some(serde_json::from_value(json!({ "entity": "Orders" })).unwrap());
        cfg.drop_key_prefixes = vec!["x-".to_string()];
        cfg.records_path = Some("$.value[*]".into());
        let s = RestStream::new(cfg).unwrap();
        let body = json!({ "value": [
            { "@odata.etag": "W/\"1\"", "x-trace": "t", "Id": 1 },
        ]});
        assert_eq!(s.extract_page(&body).unwrap(), vec![json!({ "Id": 1 })]);
    }

    #[test]
    fn native_output_formats_gated_on_csv_async_job() {
        // CSV async-job with no decode → NDJSON advertised.
        let mut cfg = RestStreamConfig::new("https://api.example.com", "");
        cfg.async_job = Some(bulk_job_json(None));
        cfg.response_format = crate::config::ResponseFormat::Csv;
        let s = RestStream::new(cfg).unwrap();
        assert_eq!(
            faucet_core::Source::native_output_formats(&s),
            &[faucet_core::NativeFormat::NdJson]
        );
        // Plain paginated source → no native formats.
        let plain = RestStream::new(RestStreamConfig::new("https://api.example.com", "")).unwrap();
        assert!(faucet_core::Source::native_output_formats(&plain).is_empty());
    }
    #[test]
    fn a_locator_walk_refuses_to_forget_a_locator() {
        let job = bulk_job_json(None);
        let mut walk = LocatorWalk::new(&job, None);
        walk.seen = (0..MAX_SEEN_LOCATORS as u128).collect();
        let err = walk
            .step(None, Some("fresh".into()))
            .unwrap_err()
            .to_string();
        assert!(err.contains("more than 1000000 distinct locators"), "{err}");
    }

    #[test]
    fn a_status_error_body_is_cut_on_a_character_boundary() {
        // Under the limit: kept whole.
        match http_status_error(500, "u".into(), "short".into()) {
            FaucetError::HttpStatus { body, .. } => assert_eq!(body, "short"),
            other => panic!("{other:?}"),
        }
        // Over it: truncated, never inside a multi-byte character.
        let long = "é".repeat(700);
        match http_status_error(502, "u".into(), long.clone()) {
            FaucetError::HttpStatus { status, body, .. } => {
                assert_eq!(status, 502);
                assert!(body.ends_with("...(truncated)"), "{body}");
                assert!(body.len() < long.len());
                assert!(body.is_char_boundary(body.len() - "...(truncated)".len()));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(truncated_body("tiny"), "tiny");
    }
}
