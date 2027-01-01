//! A thin client over the Databricks SQL Statement Execution API.
//!
//! `POST /api/2.0/sql/statements` submits; `GET /api/2.0/sql/statements/{id}`
//! polls until the statement is terminal; `POST …/{id}/cancel` stops one that
//! outlived the client deadline. No SDK — plain `reqwest`.
//!
//! Retries are deliberately narrow, because a retried submit that the server
//! already accepted would run a non-idempotent statement twice:
//!
//! - a submit (`POST`) is retried only on `429` / `503` — the warehouse (or its
//!   gateway) refused it, so nothing ran — and once on `401` when a shared auth
//!   provider can mint a fresh token;
//! - a poll / chunk fetch (`GET`) is retried on `429`, any `5xx` and transport
//!   errors, since reading a statement's status has no side effects.

use std::time::{Duration, Instant};

use faucet_core::io::CallContext;
use faucet_core::{AuthSpec, Credential, FaucetError, SharedAuthProvider};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::auth::DatabricksAuth;

/// Which side of the pipeline a client serves — selects the [`FaucetError`]
/// variant errors are reported as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorSide {
    /// Errors surface as [`FaucetError::Source`].
    Source,
    /// Errors surface as [`FaucetError::Sink`].
    Sink,
}

impl ErrorSide {
    /// Wrap `msg` in this side's error variant.
    pub fn error(self, msg: impl Into<String>) -> FaucetError {
        match self {
            ErrorSide::Source => FaucetError::Source(msg.into()),
            ErrorSide::Sink => FaucetError::Sink(msg.into()),
        }
    }
}

/// Lifecycle state of a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementState {
    /// Queued (e.g. the warehouse is starting).
    Pending,
    /// Executing.
    Running,
    /// Finished successfully.
    Succeeded,
    /// Finished with an error.
    Failed,
    /// Cancelled.
    Canceled,
    /// Closed (results expired).
    Closed,
    /// A state this client does not know.
    Unknown,
}

impl StatementState {
    /// Parse the API's state string.
    pub fn parse(s: &str) -> Self {
        match s {
            "PENDING" => StatementState::Pending,
            "RUNNING" => StatementState::Running,
            "SUCCEEDED" => StatementState::Succeeded,
            "FAILED" => StatementState::Failed,
            "CANCELED" => StatementState::Canceled,
            "CLOSED" => StatementState::Closed,
            _ => StatementState::Unknown,
        }
    }
}

/// Error detail attached to a failed statement.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct StatementError {
    /// Databricks error code (e.g. `BAD_REQUEST`).
    #[serde(default)]
    pub error_code: Option<String>,
    /// Human-readable message.
    #[serde(default)]
    pub message: Option<String>,
}

/// `status` block of a statement response.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct StatementStatus {
    /// Raw state string (`PENDING`, `RUNNING`, `SUCCEEDED`, …).
    #[serde(default)]
    pub state: String,
    /// Error detail when the state is `FAILED`.
    #[serde(default)]
    pub error: Option<StatementError>,
}

/// One entry of `manifest.schema.columns`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ResultColumn {
    /// Column name (casing preserved).
    pub name: String,
    /// High-level Databricks type — `BOOLEAN`, `LONG`, `DECIMAL`, `STRING`, …
    #[serde(default)]
    pub type_name: String,
}

/// `manifest.schema`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ResultSchema {
    /// Result columns, in order.
    #[serde(default)]
    pub columns: Vec<ResultColumn>,
}

/// `manifest` block of a statement response.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Manifest {
    /// Result schema.
    #[serde(default)]
    pub schema: Option<ResultSchema>,
    /// The server cut the result at its row or byte limit.
    #[serde(default)]
    pub truncated: Option<bool>,
    /// Rows in the whole result, when the server says.
    #[serde(default)]
    pub total_row_count: Option<i64>,
    /// Chunks in the whole result, when the server says.
    #[serde(default)]
    pub total_chunk_count: Option<i64>,
}

/// A statement response (only the fields the connectors consume). `result`
/// is kept raw so each connector decodes the chunk shape it asked for.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct StatementResponse {
    /// Statement id (present once accepted).
    #[serde(default)]
    pub statement_id: Option<String>,
    /// Lifecycle status.
    #[serde(default)]
    pub status: Option<StatementStatus>,
    /// Result manifest (schema).
    #[serde(default)]
    pub manifest: Option<Manifest>,
    /// First result chunk, undecoded.
    #[serde(default)]
    pub result: Option<Value>,
}

impl StatementResponse {
    /// The parsed lifecycle state ([`StatementState::Unknown`] when absent).
    pub fn state(&self) -> StatementState {
        StatementState::parse(self.status.as_ref().map(|s| s.state.as_str()).unwrap_or(""))
    }

    /// Fail a response whose manifest says the server truncated the result:
    /// what follows would be a short read that looks complete. (The request
    /// sets no `row_limit`, so a truncation is always a server limit.)
    pub fn check_complete_manifest(&self) -> Result<(), FaucetError> {
        if self.manifest.as_ref().and_then(|m| m.truncated) == Some(true) {
            return Err(FaucetError::Source(
                "databricks: the server truncated the result at its row/byte limit, so it is \
                 incomplete; narrow the query or read it in ranges"
                    .into(),
            ));
        }
        Ok(())
    }

    /// The manifest's result columns (empty when absent).
    pub fn columns(&self) -> &[ResultColumn] {
        self.manifest
            .as_ref()
            .and_then(|m| m.schema.as_ref())
            .map(|s| s.columns.as_slice())
            .unwrap_or(&[])
    }

    /// The first chunk's `JSON_ARRAY` rows as string cells (`None` = SQL NULL).
    /// Non-string cells are rendered as their JSON text.
    pub fn string_rows(&self) -> Vec<Vec<Option<String>>> {
        let Some(rows) = self
            .result
            .as_ref()
            .and_then(|r| r.get("data_array"))
            .and_then(Value::as_array)
        else {
            return Vec::new();
        };
        rows.iter()
            .map(|row| {
                row.as_array()
                    .map(|cells| {
                        cells
                            .iter()
                            .map(|c| match c {
                                Value::Null => None,
                                Value::String(s) => Some(s.clone()),
                                other => Some(other.to_string()),
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            })
            .collect()
    }
}

/// A named statement parameter (`:name` marker in the SQL).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StatementParam {
    /// Marker name without the colon.
    pub name: String,
    /// String value, or `null` for a typed NULL.
    pub value: Value,
    /// Optional SQL type (defaults to `STRING` server-side).
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub param_type: Option<String>,
}

impl StatementParam {
    /// A `STRING` parameter.
    pub fn string(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: Value::String(value.into()),
            param_type: None,
        }
    }
}

/// A statement to run with the `INLINE` + `JSON_ARRAY` result format.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StatementRequest {
    /// SQL text.
    pub statement: String,
    /// Named parameters.
    pub parameters: Vec<StatementParam>,
    /// Default catalog.
    pub catalog: Option<String>,
    /// Default schema.
    pub schema: Option<String>,
}

impl StatementRequest {
    /// A statement with no parameters or defaults.
    pub fn new(statement: impl Into<String>) -> Self {
        Self {
            statement: statement.into(),
            ..Self::default()
        }
    }

    /// Add a named parameter.
    pub fn param(mut self, p: StatementParam) -> Self {
        self.parameters.push(p);
        self
    }

    /// The request body for `POST /api/2.0/sql/statements`.
    pub fn to_body(&self, warehouse_id: &str, wait_timeout_secs: u64) -> Value {
        let mut body = json!({
            "statement": self.statement,
            "warehouse_id": warehouse_id,
            "wait_timeout": format!("{wait_timeout_secs}s"),
            "on_wait_timeout": "CONTINUE",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        });
        if let Some(c) = &self.catalog {
            body["catalog"] = json!(c);
        }
        if let Some(s) = &self.schema {
            body["schema"] = json!(s);
        }
        if !self.parameters.is_empty() {
            body["parameters"] = json!(self.parameters);
        }
        body
    }
}

/// TCP connect timeout of [`http_client`].
pub const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Idle read timeout of [`http_client`]: longer than the 50 s a submit may
/// wait server-side, so only a stalled connection trips it.
pub const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(300);

/// The HTTP client the Databricks source and sink use (statements, result
/// chunks, presigned links, the Files API): connect and idle-read timeouts,
/// so a half-open connection fails the request instead of hanging the run.
pub fn http_client() -> Result<reqwest::Client, FaucetError> {
    faucet_core::http::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .read_timeout(HTTP_READ_TIMEOUT)
        .build_reqwest()
        .map_err(|e| FaucetError::Config(format!("databricks: cannot build HTTP client: {e}")))
}

/// The credential an `Authorization` header value was built from
/// ([`Credential::authorization_value`]): what a shared provider must be told
/// was rejected.
fn sent_credential(header: &str) -> Credential {
    match header.strip_prefix("Bearer ") {
        Some(token) => Credential::Bearer(token.to_string()),
        None => Credential::Token(header.to_string()),
    }
}

/// [`http_client`] for a sink: it follows no redirect, so a statement or a
/// Files API `PUT` / `DELETE` is never replayed by the client (a same-origin
/// `307` / `308` would re-send the body, a `301` / `302` / `303` would turn it
/// into a `GET` whose `2xx` proves nothing). The redirect answer itself is the
/// request's definite failure: the handler did not run.
pub fn http_client_for_writes() -> Result<reqwest::Client, FaucetError> {
    faucet_core::http::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .read_timeout(HTTP_READ_TIMEOUT)
        .max_redirects(0)
        .build_reqwest()
        .map_err(|e| FaucetError::Config(format!("databricks: cannot build HTTP client: {e}")))
}

/// Timing and retry knobs for a [`StatementClient`].
#[derive(Debug, Clone, PartialEq)]
pub struct StatementOptions {
    /// Server-side wait before a statement goes async (`0` or `5`–`50` s).
    pub wait_timeout_secs: u64,
    /// Client poll cadence while `PENDING` / `RUNNING`.
    pub poll_interval: Duration,
    /// Client deadline for one statement; on expiry it is cancelled and the
    /// call fails. `None` polls until terminal.
    pub statement_timeout: Option<Duration>,
    /// Retries for `429` / `503` (and, on reads, `5xx` / transport errors).
    pub max_retries: u32,
    /// Base of the exponential backoff between retries.
    pub retry_backoff: Duration,
}

impl Default for StatementOptions {
    fn default() -> Self {
        Self {
            wait_timeout_secs: 50,
            poll_interval: Duration::from_secs(1),
            statement_timeout: None,
            max_retries: 3,
            retry_backoff: Duration::from_secs(1),
        }
    }
}

/// Stop a pending cancel-on-drop guard.
fn disarm(guard: &mut Option<faucet_core::io::AbandonGuard>) {
    if let Some(g) = guard.as_mut() {
        g.disarm();
    }
}

/// How long the best-effort cancel of an abandoned statement may take.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on a single backoff sleep.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Exponential backoff: `base * 2^attempt`, capped at 30 s.
pub fn backoff_delay(base: Duration, attempt: u32) -> Duration {
    let factor = 1u32.checked_shl(attempt.min(16)).unwrap_or(u32::MAX);
    base.saturating_mul(factor).min(MAX_BACKOFF)
}

/// The longest server-stated `Retry-After` wait honoured before failing.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(600);

/// A `Retry-After` header (delta-seconds or HTTP date).
fn retry_after(resp: &reqwest::Response) -> Option<Duration> {
    faucet_core::util::retry_after(resp.headers())
}

/// An error response body, at most
/// [`DEFAULT_ERROR_BODY_MAX_LEN`](faucet_core::util::DEFAULT_ERROR_BODY_MAX_LEN) bytes.
async fn bounded_error_body(mut resp: reqwest::Response) -> String {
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
    let text = String::from_utf8_lossy(&raw);
    if more || text.len() > max {
        let end = text.floor_char_boundary(max.min(text.len()));
        format!("{}...(truncated)", &text[..end])
    } else {
        text.into_owned()
    }
}

/// Stringify a JSON value for a named parameter (`value` is a string or null).
pub fn value_to_param_string(v: &Value) -> Value {
    match v {
        Value::Null => Value::Null,
        Value::String(s) => Value::String(s.clone()),
        Value::Bool(b) => Value::String(b.to_string()),
        Value::Number(n) => Value::String(n.to_string()),
        other => Value::String(other.to_string()),
    }
}

fn parse_error(side: ErrorSide, e: FaucetError) -> FaucetError {
    let detail = match e {
        FaucetError::Json(e) => e.to_string(),
        other => other.to_string(),
    };
    side.error(format!("databricks: could not parse response: {detail}"))
}

fn statement_error(side: ErrorSide, state: &str, status: Option<&StatementStatus>) -> FaucetError {
    let detail = status.and_then(|s| s.error.as_ref()).map(|e| {
        format!(
            " [{}] {}",
            e.error_code.as_deref().unwrap_or("UNKNOWN"),
            e.message.as_deref().unwrap_or("")
        )
    });
    side.error(format!(
        "databricks: statement {state}{}",
        detail.unwrap_or_default()
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Verb {
    Get,
    Post,
}

/// Client for the Statement Execution API. Cheap to construct per run: the
/// `reqwest::Client` is reference-counted.
#[derive(Clone)]
pub struct StatementClient {
    http: reqwest::Client,
    base_url: String,
    warehouse_id: String,
    auth: AuthSpec<DatabricksAuth>,
    provider: Option<SharedAuthProvider>,
    options: StatementOptions,
    side: ErrorSide,
    calls: CallContext,
    max_response_bytes: Option<u64>,
    op: Option<&'static str>,
}

impl std::fmt::Debug for StatementClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementClient")
            .field("base_url", &self.base_url)
            .field("warehouse_id", &self.warehouse_id)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl StatementClient {
    /// Build a client. `base_url` is the workspace URL (or a test server),
    /// up to but excluding `/api/2.0/…`.
    pub fn new(
        http: reqwest::Client,
        base_url: impl Into<String>,
        warehouse_id: impl Into<String>,
        auth: AuthSpec<DatabricksAuth>,
        provider: Option<SharedAuthProvider>,
        options: StatementOptions,
        side: ErrorSide,
    ) -> Self {
        Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            warehouse_id: warehouse_id.into(),
            auth,
            provider,
            options,
            side,
            calls: CallContext::new().without_timeout(),
            max_response_bytes: Some(faucet_core::http::DEFAULT_MAX_RESPONSE_BYTES),
            op: None,
        }
    }

    /// Meter every request of this client as `op` instead of `submit` /
    /// `poll` (a probe that is not the read, such as a `describe`).
    pub fn with_op(mut self, op: &'static str) -> Self {
        self.op = Some(op);
        self
    }

    /// Run every request through `calls` (#880): each attempt bounded by its
    /// timeout and deadline, stopped by its cancel token, metered on its
    /// recorder; backoffs and polls wait through it. The default bounds
    /// nothing beyond the HTTP client's own connect / idle-read timeouts.
    pub fn with_call_context(mut self, calls: CallContext) -> Self {
        self.calls = calls;
        self
    }

    /// Refuse a response body above `limit` bytes (`None` lifts the limit).
    /// Defaults to [`faucet_core::http::DEFAULT_MAX_RESPONSE_BYTES`].
    pub fn with_max_response_bytes(mut self, limit: Option<u64>) -> Self {
        self.max_response_bytes = limit;
        self
    }

    /// The call context requests run through.
    pub fn call_context(&self) -> &CallContext {
        &self.calls
    }

    /// The base URL (no trailing slash).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The underlying HTTP client (for non-statement calls, e.g. the Files API).
    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    /// The configured options.
    pub fn options(&self) -> &StatementOptions {
        &self.options
    }

    /// `{base}/api/2.0/sql/statements`.
    pub fn statements_url(&self) -> String {
        format!("{}/api/2.0/sql/statements", self.base_url)
    }

    /// The current `Authorization` header value.
    pub async fn authorization(&self) -> Result<String, FaucetError> {
        crate::auth::resolve_authorization(&self.auth, self.provider.as_ref()).await
    }

    /// Submit a request and wait until it is terminal.
    pub async fn execute(&self, req: &StatementRequest) -> Result<StatementResponse, FaucetError> {
        let body = req.to_body(&self.warehouse_id, self.options.wait_timeout_secs);
        self.execute_body(&body).await
    }

    /// Submit a pre-built request body and wait until it is terminal.
    pub async fn execute_body(&self, body: &Value) -> Result<StatementResponse, FaucetError> {
        let mut auth = self.authorization().await?;
        let started = Instant::now();
        let url = self.statements_url();
        // Every request of this statement ends at the statement deadline (and no
        // later than the run's own), so a response arriving after it is not
        // taken as a result for a statement the caller has already given up on.
        let stmt_deadline = self
            .options
            .statement_timeout
            .map(|l| tokio::time::Instant::now() + l);
        let me = match stmt_deadline {
            Some(dl) => {
                let mut c = self.clone();
                let eff = self.calls.deadline().map_or(dl, |d| d.min(dl));
                c.calls = self.calls.clone().with_deadline(eff);
                c
            }
            None => self.clone(),
        };
        let resp = me.send(Verb::Post, &url, Some(body), &mut auth).await?;
        let mut current: StatementResponse = self.parse(resp).await?;
        // Armed once the statement is known to be running: if the caller drops
        // this future while it waits (a cancelled run drops the stream), the
        // statement is cancelled on a spawned task instead of running on.
        let mut guard: Option<faucet_core::io::AbandonGuard> = None;
        // The bearer the abandon guard cancels with: refreshed after every
        // request (a 401 re-reads the credential), so a token that rotated
        // mid-statement is not replaced by the stale one captured at arm time.
        let live_auth = std::sync::Arc::new(std::sync::Mutex::new(auth.clone()));
        loop {
            let raw_state = current
                .status
                .as_ref()
                .map(|s| s.state.clone())
                .unwrap_or_default();
            match StatementState::parse(&raw_state) {
                StatementState::Succeeded => {
                    disarm(&mut guard);
                    return Ok(current);
                }
                StatementState::Failed | StatementState::Canceled | StatementState::Closed => {
                    disarm(&mut guard);
                    return Err(statement_error(
                        self.side,
                        &raw_state,
                        current.status.as_ref(),
                    ));
                }
                StatementState::Pending | StatementState::Running => {
                    let id = current.statement_id.clone().ok_or_else(|| {
                        self.side
                            .error("databricks: pending statement without a statement_id to poll")
                    })?;
                    if guard.is_none() {
                        guard = Some(self.abandon_guard(&id, std::sync::Arc::clone(&live_auth)));
                    }
                    if let Some(limit) = self.options.statement_timeout
                        && started.elapsed() >= limit
                    {
                        disarm(&mut guard);
                        return self.settle_after_deadline(&id, &auth, &url, limit).await;
                    }
                    if let Err(spent) = self.calls.wait(self.options.poll_interval).await {
                        disarm(&mut guard);
                        self.cancel(&id, &auth).await;
                        return Err(spent);
                    }
                    let poll_url = format!("{url}/{id}");
                    let sent = me.send(Verb::Get, &poll_url, None, &mut auth).await;
                    *live_auth.lock().unwrap_or_else(|p| p.into_inner()) = auth.clone();
                    let polled = match sent {
                        Ok(resp) => self.parse(resp).await,
                        Err(e) => Err(e),
                    };
                    // A poll that fails (retries spent, cancelled, deadline,
                    // an unreadable reply) leaves the statement running on
                    // the warehouse unless it is cancelled here.
                    match polled {
                        Ok(next) => current = next,
                        Err(e) => {
                            disarm(&mut guard);
                            if let Some(limit) = self.options.statement_timeout
                                && stmt_deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
                            {
                                return self.settle_after_deadline(&id, &auth, &url, limit).await;
                            }
                            self.cancel(&id, &auth).await;
                            return Err(e);
                        }
                    }
                }
                StatementState::Unknown => {
                    disarm(&mut guard);
                    if let Some(id) = current.statement_id.as_deref() {
                        self.cancel(id, &auth).await;
                    }
                    return Err(self.side.error(format!(
                        "databricks: unexpected statement state '{raw_state}'"
                    )));
                }
            }
        }
    }

    /// The statement deadline passed: cancel it, then read its state once. A
    /// statement that finished anyway (`SUCCEEDED`) is returned as a success
    /// (for a write it applied, and rejecting it would invite a duplicate;
    /// for a read the data is complete); anything else is a `Timeout` naming
    /// the last known state.
    async fn settle_after_deadline(
        &self,
        id: &str,
        auth: &str,
        url: &str,
        limit: Duration,
    ) -> Result<StatementResponse, FaucetError> {
        self.cancel(id, auth).await;
        let mut reader = self.clone();
        let mut ctx = CallContext::new()
            .with_timeout(CANCEL_TIMEOUT)
            .without_retry();
        if let Some(r) = self.calls.recorder() {
            ctx = ctx.with_recorder(r.clone());
        }
        reader.calls = ctx;
        let mut auth = auth.to_string();
        let last = match reader
            .send(Verb::Get, &format!("{url}/{id}"), None, &mut auth)
            .await
        {
            Ok(resp) => reader.parse::<StatementResponse>(resp).await.ok(),
            Err(_) => None,
        };
        let state = last
            .as_ref()
            .and_then(|r| r.status.as_ref())
            .map(|s| s.state.clone())
            .unwrap_or_default();
        if StatementState::parse(&state) == StatementState::Succeeded
            && let Some(done) = last
        {
            return Ok(done);
        }
        Err(self.side.error(format!(
            "databricks: statement {id} did not finish within {} (cancel requested; last known \
             state {})",
            if limit.as_secs() == 0 {
                format!("{}ms", limit.as_millis())
            } else {
                format!("{}s", limit.as_secs())
            },
            if state.is_empty() {
                "unknown"
            } else {
                state.as_str()
            }
        )))
    }

    /// A guard that cancels statement `id` on a spawned task if dropped armed.
    fn abandon_guard(
        &self,
        id: &str,
        auth: std::sync::Arc<std::sync::Mutex<String>>,
    ) -> faucet_core::io::AbandonGuard {
        let client = self.clone();
        let id = id.to_string();
        faucet_core::io::AbandonGuard::new(move || {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                // Read at drop time: the credential may have rotated.
                let auth = auth.lock().unwrap_or_else(|p| p.into_inner()).clone();
                handle.spawn(async move { client.cancel(&id, &auth).await });
            }
        })
    }

    /// Fetch a follow-up result chunk by its `next_chunk_internal_link`
    /// (a full API path), returned undecoded. The link must stay on the
    /// workspace's scheme, host and port.
    pub async fn fetch_chunk(&self, link: &str) -> Result<Value, FaucetError> {
        let url = self.internal_link(link)?;
        let mut auth = self.authorization().await?;
        let resp = self.send(Verb::Get, url.as_str(), None, &mut auth).await?;
        self.parse(resp).await
    }

    /// `link` (an absolute path on the workspace) resolved against the base URL.
    pub fn internal_link(&self, link: &str) -> Result<reqwest::Url, FaucetError> {
        let refused = |why: &str| {
            self.side.error(format!(
                "databricks: result chunk link `{}` refused: {why}",
                faucet_core::util::redact_uri_credentials(link)
            ))
        };
        let base = reqwest::Url::parse(&format!("{}/", self.base_url))
            .map_err(|e| refused(&format!("the workspace URL does not parse: {e}")))?;
        let Some(rest) = link
            .strip_prefix('/')
            .filter(|r| !r.starts_with('/') && !r.starts_with('\\'))
        else {
            return Err(refused("it is not a path on the workspace"));
        };
        let url = base
            .join(rest)
            .map_err(|e| refused(&format!("it does not parse: {e}")))?;
        if url.scheme() != base.scheme()
            || url.host() != base.host()
            || url.port_or_known_default() != base.port_or_known_default()
        {
            return Err(refused("it leaves the workspace host"));
        }
        Ok(url)
    }

    /// Best-effort cancel; a failure is logged, never raised.
    async fn cancel(&self, id: &str, auth: &str) {
        let url = format!("{}/{id}/cancel", self.statements_url());
        // The run's cancel token and deadline may be what ended the statement,
        // so the cancel request gets its own short bound instead.
        let mut ctx = CallContext::new()
            .with_timeout(CANCEL_TIMEOUT)
            .without_retry();
        if let Some(r) = self.calls.recorder() {
            ctx = ctx.with_recorder(r.clone());
        }
        let sent = ctx
            .call("cancel", || async {
                Ok(self
                    .http
                    .post(&url)
                    .header("Authorization", auth)
                    .send()
                    .await)
            })
            .await;
        match sent {
            Ok(Ok(r)) if r.status().is_success() => {}
            Ok(Ok(r)) => {
                tracing::warn!(statement_id = id, status = %r.status(), "databricks: cancel failed")
            }
            Ok(Err(e)) => {
                tracing::warn!(statement_id = id, error = %e, "databricks: cancel failed")
            }
            Err(e) => tracing::warn!(statement_id = id, error = %e, "databricks: cancel failed"),
        }
    }

    async fn parse<T>(&self, resp: reqwest::Response) -> Result<T, FaucetError>
    where
        T: serde::de::DeserializeOwned + Send + 'static,
    {
        let body = faucet_core::http::read_body_limited(resp, self.max_response_bytes)
            .await
            .map_err(|e| match e {
                FaucetError::Custom(_) => e,
                e => self
                    .side
                    .error(format!("databricks: could not read response: {e}")),
            })?;
        faucet_core::http::decode_json(body)
            .await
            .map_err(|e| parse_error(self.side, e))
    }

    async fn send(
        &self,
        verb: Verb,
        url: &str,
        body: Option<&Value>,
        auth: &mut String,
    ) -> Result<reqwest::Response, FaucetError> {
        let mut attempt: u32 = 0;
        let mut refreshed = false;
        let op = self
            .op
            .unwrap_or(if verb == Verb::Get { "poll" } else { "submit" });
        loop {
            let header = auth.clone();
            let sent = self
                .calls
                .call(op, || {
                    let mut req = match verb {
                        Verb::Get => self.http.get(url),
                        Verb::Post => self.http.post(url),
                    }
                    .header("Authorization", header.as_str());
                    if let Some(b) = body {
                        req = req.json(b);
                    }
                    async move { Ok(req.send().await) }
                })
                .await?;
            let resp = match sent {
                Ok(r) => {
                    if verb == Verb::Post {
                        // A redirect may have turned the submit into a GET.
                        faucet_core::http::refuse_followed_redirect(url, &r)?;
                    }
                    r
                }
                Err(e) => {
                    if verb == Verb::Get && attempt < self.options.max_retries {
                        self.calls
                            .wait(backoff_delay(self.options.retry_backoff, attempt))
                            .await?;
                        attempt += 1;
                        continue;
                    }
                    let what = if verb == Verb::Get { "poll" } else { "submit" };
                    return Err(self
                        .side
                        .error(format!("databricks: {what} request failed: {e}")));
                }
            };
            let status = resp.status();
            if status.is_success() {
                return Ok(resp);
            }
            if status.as_u16() == 401
                && !refreshed
                && let Some(p) = &self.provider
            {
                refreshed = true;
                // Name the credential that was actually sent: the provider's
                // compare-and-set refreshes only when its cached token is the
                // rejected one, so naming the current one would force a second
                // rotation when another row already refreshed. Inside the
                // run's call scope, so its deadline and cancel token end a
                // hung token endpoint.
                let stale = sent_credential(&header);
                let fresh = self
                    .calls
                    .clone()
                    .with_roundtrip_metering(false)
                    .without_timeout()
                    .call_once("auth", p.invalidate(&stale))
                    .await?;
                if let Some(v) = fresh.authorization_value() {
                    *auth = v;
                }
                continue;
            }
            let code = status.as_u16();
            let retryable = code == 429 || code == 503 || (verb == Verb::Get && code >= 500);
            if retryable && attempt < self.options.max_retries {
                let stated = retry_after(&resp);
                if let Some(wait) = stated
                    && wait > MAX_RETRY_AFTER
                {
                    return Err(self.side.error(format!(
                        "databricks: HTTP {status}: the server asks to wait {}s, more than the {}s ceiling",
                        wait.as_secs(),
                        MAX_RETRY_AFTER.as_secs()
                    )));
                }
                let wait =
                    stated.unwrap_or_else(|| backoff_delay(self.options.retry_backoff, attempt));
                tracing::debug!(status = code, attempt, "databricks: retrying request");
                self.calls.wait(wait).await?;
                attempt += 1;
                continue;
            }
            let text = bounded_error_body(resp).await;
            return Err(self
                .side
                .error(format!("databricks: HTTP {status}: {text}")));
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    #[test]
    fn a_parse_failure_keeps_its_text_and_its_side() {
        let serde = serde_json::from_str::<Value>("{").unwrap_err();
        let text = format!("databricks: could not parse response: {serde}");
        let e = parse_error(ErrorSide::Sink, FaucetError::Json(serde));
        assert!(matches!(e, FaucetError::Sink(_)), "{e:?}");
        assert!(e.to_string().ends_with(&text), "{e}");

        let died = FaucetError::Source("decoding a response body failed: gone".into());
        let e = parse_error(ErrorSide::Sink, died);
        assert!(matches!(e, FaucetError::Sink(_)), "{e:?}");
        let msg = e.to_string();
        assert!(
            msg.contains("databricks: could not parse response: ")
                && msg.contains("decoding a response body failed: gone"),
            "{msg}"
        );
        let e = parse_error(ErrorSide::Source, FaucetError::Source("x".into()));
        assert!(matches!(e, FaucetError::Source(_)), "{e:?}");
    }

    #[test]
    fn state_parse_covers_every_variant() {
        for (s, v) in [
            ("PENDING", StatementState::Pending),
            ("RUNNING", StatementState::Running),
            ("SUCCEEDED", StatementState::Succeeded),
            ("FAILED", StatementState::Failed),
            ("CANCELED", StatementState::Canceled),
            ("CLOSED", StatementState::Closed),
            ("WAT", StatementState::Unknown),
        ] {
            assert_eq!(StatementState::parse(s), v);
        }
    }

    #[test]
    fn side_selects_variant() {
        assert!(matches!(
            ErrorSide::Source.error("x"),
            FaucetError::Source(_)
        ));
        assert!(matches!(ErrorSide::Sink.error("x"), FaucetError::Sink(_)));
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let b = Duration::from_millis(100);
        assert_eq!(backoff_delay(b, 0), Duration::from_millis(100));
        assert_eq!(backoff_delay(b, 3), Duration::from_millis(800));
        assert_eq!(backoff_delay(b, 40), MAX_BACKOFF);
    }

    #[test]
    fn request_body_shape() {
        let req = StatementRequest {
            statement: "SELECT :a".into(),
            parameters: vec![StatementParam::string("a", "1")],
            catalog: Some("main".into()),
            schema: Some("s".into()),
        };
        let b = req.to_body("wh", 30);
        assert_eq!(b["warehouse_id"], json!("wh"));
        assert_eq!(b["wait_timeout"], json!("30s"));
        assert_eq!(b["on_wait_timeout"], json!("CONTINUE"));
        assert_eq!(b["catalog"], json!("main"));
        assert_eq!(b["schema"], json!("s"));
        assert_eq!(b["parameters"][0], json!({"name": "a", "value": "1"}));
        let bare = StatementRequest::new("SELECT 1").to_body("wh", 0);
        assert!(bare.get("parameters").is_none() && bare.get("catalog").is_none());
    }

    #[test]
    fn typed_param_serializes_type() {
        let p = StatementParam {
            name: "n".into(),
            value: Value::Null,
            param_type: Some("INT".into()),
        };
        assert_eq!(
            serde_json::to_value(&p).unwrap(),
            json!({"name": "n", "value": null, "type": "INT"})
        );
        let req = StatementRequest::new("x").param(p.clone());
        assert_eq!(req.parameters, vec![p]);
    }

    #[test]
    fn value_to_param_string_stringifies() {
        assert_eq!(value_to_param_string(&json!(5)), json!("5"));
        assert_eq!(value_to_param_string(&json!(true)), json!("true"));
        assert_eq!(value_to_param_string(&json!("x")), json!("x"));
        assert_eq!(value_to_param_string(&json!({"a": 1})), json!("{\"a\":1}"));
        assert_eq!(value_to_param_string(&Value::Null), Value::Null);
    }

    #[test]
    fn response_accessors() {
        let r: StatementResponse = serde_json::from_value(json!({
            "statement_id": "s",
            "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": [{"name": "a", "type_name": "STRING"}]}},
            "result": {"data_array": [["x", null, 3], "bad"]}
        }))
        .unwrap();
        assert_eq!(r.state(), StatementState::Succeeded);
        assert_eq!(r.columns()[0].name, "a");
        assert_eq!(
            r.string_rows(),
            vec![
                vec![Some("x".into()), None, Some("3".into())],
                Vec::<Option<String>>::new()
            ]
        );
        let empty = StatementResponse::default();
        assert_eq!(empty.state(), StatementState::Unknown);
        assert!(empty.columns().is_empty());
        assert!(empty.string_rows().is_empty());
    }

    #[test]
    fn statement_error_formats_detail() {
        let st = StatementStatus {
            state: "FAILED".into(),
            error: Some(StatementError {
                error_code: None,
                message: Some("boom".into()),
            }),
        };
        let e = statement_error(ErrorSide::Sink, "FAILED", Some(&st));
        assert_eq!(
            e.to_string(),
            "Sink error: databricks: statement FAILED [UNKNOWN] boom"
        );
        let e = statement_error(ErrorSide::Source, "CLOSED", None);
        assert!(e.to_string().ends_with("databricks: statement CLOSED"));
    }

    #[test]
    fn debug_hides_auth() {
        let c = StatementClient::new(
            reqwest::Client::new(),
            "https://x/",
            "wh",
            AuthSpec::Inline(DatabricksAuth::Pat {
                token: "secret".into(),
            }),
            None,
            StatementOptions::default(),
            ErrorSide::Sink,
        );
        let d = format!("{c:?}");
        assert!(!d.contains("secret"));
        assert_eq!(c.base_url(), "https://x");
        assert_eq!(c.options().max_retries, 3);
        let _ = c.http();
    }
}
