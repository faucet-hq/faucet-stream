//! Per-run completion callbacks (#481).
//!
//! A caller that submits a run over HTTP usually owns a job record and wants to
//! be told when the run finishes, at an endpoint that varies per job. The
//! config-declared `notifications:` block cannot express that — it is static per
//! pipeline — so the callback destination rides the *submission* instead
//! (`POST /v1/runs`, `POST /v1/templates/{id}/runs`) and is stored on the run
//! record.
//!
//! Persistent run history records a delivery in the same transaction as the
//! terminal run state. The background worker claims it under a database lease
//! and retries transient failures using a stable receiver idempotency key.
//! Memory history delivers from the process that finalized the run.
//!
//! ## Egress
//!
//! [`CallbackSpec::validate`] requires HTTPS except for loopback and refuses
//! link-local / cloud-metadata targets, which is the concrete SSRF risk called
//! out in the serve cookbook. `--callback-allow-host` narrows it further to an
//! explicit allowlist. A caller who can submit a run can already point a `rest`
//! source anywhere, so for them this guard closes the metadata hole rather than
//! pretending to be a general egress control. A tenant-scoped principal cannot
//! submit a config, so its callbacks are also kept off the server's own host
//! and network (loopback, private, unique-local).

use crate::serve::history::{RunRecord, RunStatus};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// Per-attempt HTTP timeout for a callback POST.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
/// Total attempts (1 initial + retries) before giving up.
const MAX_ATTEMPTS: u32 = 3;
/// Base backoff between attempts.
const RETRY_BASE: Duration = Duration::from_millis(250);

/// Top-level keys the callback body always carries. `extra_fields` may not
/// shadow any of them — the same fail-fast rule the notify webhook uses, for the
/// same reason: a typo'd `status` key would otherwise let a submission spoof the
/// very signal the receiver keys off.
pub const RESERVED_BODY_KEYS: &[&str] = &[
    "event",
    "run_id",
    "status",
    "name",
    "labels",
    "submitted_at",
    "started_at",
    "finished_at",
    "elapsed_secs",
    "records_written",
    "error",
    "attempt",
];

/// A caller-supplied completion callback, carried on the run record.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CallbackSpec {
    /// HTTPS destination URL. HTTP is allowed for localhost and numeric loopback addresses.
    pub url: String,
    /// HTTP method — defaults to `POST`.
    #[serde(default = "default_method")]
    pub method: String,
    /// Extra headers sent with the request.
    ///
    /// These are **credentials** in practice, so a server with a persistent run
    /// history refuses them (see [`CallbackSpec::reject_persisted_headers`]): it
    /// stores the run record — including this map — in its history database,
    /// which would keep the value in clear text.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// Static fields merged into the callback body (e.g. the caller's own job
    /// id). A key colliding with a faucet-emitted field is rejected at submit
    /// time — see [`RESERVED_BODY_KEYS`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra_fields: BTreeMap<String, Value>,
    /// Terminal statuses to fire on. Empty (the default) means **all** of them,
    /// which is what a job-status callback wants — a caller that only subscribes
    /// to success will hang on a cancelled run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on: Vec<RunStatus>,
}

fn default_method() -> String {
    "POST".to_string()
}

impl CallbackSpec {
    /// Structural + egress validation, run at submit time so a bad callback is a
    /// `422` on the submission rather than a silent no-op an hour later when the
    /// run finishes.
    pub fn validate(&self, allow_hosts: &[String]) -> Result<(), String> {
        self.validate_for(allow_hosts, false)
    }

    /// [`CallbackSpec::validate`] for a submitter that may not reach the
    /// server's own network: `restricted` (a tenant-scoped principal) also
    /// refuses loopback, private, unique-local and unspecified addresses
    /// unless the host is allowlisted.
    pub fn validate_for(&self, allow_hosts: &[String], restricted: bool) -> Result<(), String> {
        if self.url.trim().is_empty() {
            return Err("callback.url must be non-empty".into());
        }
        if self.method.trim().is_empty() {
            return Err("callback.method must be non-empty".into());
        }
        if reqwest::Method::from_bytes(self.method.as_bytes()).is_err() {
            return Err(format!("callback.method `{}` is not valid", self.method));
        }
        for key in self.extra_fields.keys() {
            if RESERVED_BODY_KEYS.contains(&key.as_str()) {
                return Err(format!(
                    "callback.extra_fields.{key} collides with a field faucet emits — \
                     reserved keys are: {}",
                    RESERVED_BODY_KEYS.join(", ")
                ));
            }
        }
        for st in &self.on {
            if !st.is_terminal() {
                return Err(format!(
                    "callback.on contains non-terminal status `{}` — a callback \
                     only fires on a terminal state (completed, failed, cancelled)",
                    st.as_str()
                ));
            }
        }

        let url = self.parse_url()?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err(
                "callback.url may not carry credentials (`user:password@`): the URL is stored \
                 with the run and shown to its readers; authenticate the callback with a \
                 header or a capability token in the path"
                    .into(),
            );
        }
        let host = url
            .host_str()
            .ok_or_else(|| "callback.url has no host".to_string())?;

        if !allow_hosts.is_empty() {
            if !host_is_allowed(allow_hosts, host) {
                return Err(format!(
                    "callback.url host `{host}` is not in the server's callback allowlist \
                     ({}) — set --callback-allow-host to permit it",
                    allow_hosts.join(", ")
                ));
            }
            // An explicitly allowlisted host is trusted, metadata range or not.
            return Ok(());
        }

        if is_link_local(host) {
            return Err(format!(
                "callback.url host `{host}` is a link-local / cloud-metadata address, \
                 which the server refuses to call. Add it to --callback-allow-host if \
                 this is genuinely intended"
            ));
        }
        if restricted && is_internal(host) {
            return Err(format!(
                "callback.url host `{host}` is a loopback / private address, which a \
                 tenant's callback may not reach. Add it to --callback-allow-host if this \
                 is genuinely intended"
            ));
        }
        Ok(())
    }

    fn parse_url(&self) -> Result<reqwest::Url, String> {
        let url = reqwest::Url::parse(&self.url)
            .map_err(|e| format!("callback.url is not a valid URL: {e}"))?;
        match url.scheme() {
            "https" => Ok(url),
            "http" if url.host_str() == Some("localhost") || is_loopback_literal(&url) => Ok(url),
            "http" => Err(
                "callback.url requires HTTPS except on localhost and numeric loopback addresses"
                    .into(),
            ),
            scheme => Err(format!("callback.url scheme `{scheme}` is not allowed")),
        }
    }

    /// A server with a persistent run history (SQLite / PostgreSQL, clustered or
    /// not) stores the run record, so caller-supplied header values would land
    /// in the history database in clear text.
    pub fn reject_persisted_headers(&self, persistent_history: bool) -> Result<(), String> {
        if persistent_history && !self.headers.is_empty() {
            return Err(
                "this callback carries `headers`, and this server keeps a persistent run \
                 history that stores the run record — which would keep those values in the \
                 run-history database in clear text. Authenticate the callback without a \
                 request header (e.g. a capability token embedded in a single-use URL path), \
                 or submit to a server with in-memory run history"
                    .into(),
            );
        }
        Ok(())
    }

    /// Whether this spec subscribes to `status`.
    pub fn fires_on(&self, status: RunStatus) -> bool {
        status.is_terminal() && (self.on.is_empty() || self.on.contains(&status))
    }
}

fn is_loopback_literal(url: &reqwest::Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.to_canonical().is_loopback(),
        _ => false,
    }
}

/// Canonical form of one `--callback-allow-host` entry (#1190, SERVE-CORE-L7):
/// trimmed, brackets of an IPv6 literal removed and the address written in its
/// shortest form, a name lower-cased (IDNA) with one trailing dot removed.
/// A scheme, a path or a port is refused, so an entry that can never match a
/// URL host fails at start instead of silently allowing nothing.
pub fn canonical_allow_host(raw: &str) -> Result<String, String> {
    let entry = raw.trim();
    let bad = |why: &str| {
        Err(format!(
            "--callback-allow-host `{raw}` {why}: give a bare host name or address"
        ))
    };
    if entry.is_empty() {
        return bad("is empty");
    }
    let inner = entry
        .strip_prefix('[')
        .and_then(|e| e.strip_suffix(']'))
        .unwrap_or(entry);
    if let Ok(v6) = inner.parse::<std::net::Ipv6Addr>() {
        return Ok(v6.to_string());
    }
    if entry.contains('/')
        || entry.contains(':')
        || entry.contains('@')
        || entry.contains(char::is_whitespace)
    {
        return bad("carries a scheme, path, port or credentials");
    }
    let name = entry.strip_suffix('.').unwrap_or(entry);
    match url::Host::parse(name) {
        Ok(url::Host::Domain(d)) if !d.is_empty() => Ok(d),
        Ok(url::Host::Ipv4(v4)) => Ok(v4.to_string()),
        _ => bad("is not a valid host"),
    }
}

/// The canonical spelling of a URL's host, comparable with
/// [`canonical_allow_host`] output.
fn canonical_url_host(host: &str) -> String {
    let inner = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(v6) = inner.parse::<std::net::Ipv6Addr>() {
        return v6.to_string();
    }
    inner
        .strip_suffix('.')
        .unwrap_or(inner)
        .to_ascii_lowercase()
}

/// Whether a URL host is on the (canonical) allowlist.
fn host_is_allowed(allow_hosts: &[String], host: &str) -> bool {
    let host = canonical_url_host(host);
    allow_hosts.contains(&host)
}

/// The server's `--callback-allow-host` list, consulted again at delivery.
static ALLOW_HOSTS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();

/// Record the server's callback allowlist (once, at startup).
pub fn set_allow_hosts(hosts: Vec<String>) {
    let _ = ALLOW_HOSTS.set(hosts);
}

/// Whether an address is link-local or another known metadata address, in any
/// of its IPv6-embedded forms (IPv4-mapped, IPv4-compatible, NAT64). The
/// classifier is core's, the one the tenant runtime uses.
fn is_link_local_ip(ip: std::net::IpAddr) -> bool {
    faucet_core::resolve::is_metadata_ip(ip)
}

/// Whether an address belongs to the server's own host or network: core's
/// local-address rule (loopback, private, shared, unique-local, unspecified,
/// broadcast, link-local, metadata, in every embedded IPv6 form).
fn is_internal_ip(ip: std::net::IpAddr) -> bool {
    faucet_core::resolve::is_local_ip(ip)
}

/// Whether `host` names the server's own host or network.
fn is_internal(host: &str) -> bool {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse::<std::net::IpAddr>() {
        Ok(ip) => is_internal_ip(ip),
        Err(_) => faucet_core::resolve::is_local_host(host) || is_link_local(host),
    }
}

/// Whether `host` is a link-local address or a well-known metadata name.
fn is_link_local(host: &str) -> bool {
    // Strip an IPv6 literal's brackets if the caller passed them.
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse::<std::net::IpAddr>() {
        Ok(ip) => is_link_local_ip(ip),
        // Not an IP literal. The well-known metadata hostnames resolve into the
        // link-local range, so refuse them by name too rather than relying on
        // resolution at request time.
        Err(_) => {
            faucet_core::resolve::is_metadata_host(host)
                || matches!(
                    bare.to_ascii_lowercase().as_str(),
                    "metadata" | "metadata.google.internal" | "metadata.goog" | "instance-data"
                )
        }
    }
}

/// The body delivered to the callback URL.
fn payload(rec: &RunRecord, spec: &CallbackSpec) -> Value {
    let mut body = serde_json::json!({
        "event": format!("run.{}", rec.status.as_str()),
        "run_id": rec.run_id,
        "status": rec.status.as_str(),
        "name": rec.name.clone().map_or(Value::Null, Value::String),
        "labels": rec.labels.iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect::<serde_json::Map<String, Value>>(),
        "submitted_at": rec.submitted_at.to_rfc3339(),
        "started_at": rec.started_at.map_or(Value::Null, |t| Value::String(t.to_rfc3339())),
        "finished_at": rec.finished_at.map_or(Value::Null, |t| Value::String(t.to_rfc3339())),
        "elapsed_secs": rec.elapsed_secs
            .and_then(serde_json::Number::from_f64)
            .map_or(Value::Null, Value::Number),
        "records_written": rec.records_written,
        // Redacted: an error string frequently embeds the material that produced
        // it (a request URL with an API key in a query param), and a callback
        // leaves the trust boundary entirely.
        "error": rec.error.as_deref()
            .map(|e| Value::String(crate::secrets::registry::redact(e).into_owned()))
            .unwrap_or(Value::Null),
        "attempt": rec.attempt,
    });
    if let Some(map) = body.as_object_mut() {
        for (k, v) in &spec.extra_fields {
            map.insert(k.clone(), v.clone());
        }
    }
    body
}

/// Deliver the completion callback for `rec`, if it has one that subscribes to
/// its terminal status. Never propagates an error: a callback is best-effort and
/// must not affect the recorded outcome of a run that already finished.
pub async fn fire(rec: &RunRecord) {
    let Some(spec) = rec.callback.as_ref() else {
        return;
    };
    if !spec.fires_on(rec.status) {
        return;
    }
    let body = payload(rec, spec);
    match deliver(spec, &body, rec.tenant.is_some()).await {
        Ok(()) => tracing::debug!(run_id = %rec.run_id, "callback delivered"),
        Err(e) => tracing::warn!(
            run_id = %rec.run_id,
            error = %e,
            "callback delivery failed; the run outcome is unaffected \
             (reconcile via GET /v1/runs/<id>)"
        ),
    }
}

/// Deliveries running detached from the run that finished (#1190,
/// SERVE-CORE-L16): an in-process count the shutdown waits on.
static DETACHED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static DETACHED_IDLE: std::sync::OnceLock<tokio::sync::Notify> = std::sync::OnceLock::new();
/// At most this many deliveries run detached at once; past it a caller
/// delivers inline, which is the back-pressure a flood of dead receivers needs.
const MAX_DETACHED: usize = 256;

fn detached_idle() -> &'static tokio::sync::Notify {
    DETACHED_IDLE.get_or_init(tokio::sync::Notify::new)
}

/// How many non-durable completion callbacks are being delivered now.
pub fn detached_in_flight() -> usize {
    DETACHED.load(std::sync::atomic::Ordering::SeqCst)
}

/// [`fire`] off the caller's task: a run's execution slot and in-flight guard
/// are released when the run finishes, not after up to three 10 s attempts
/// against a receiver that hangs. Tracked, so shutdown can wait for pending
/// deliveries ([`drain_detached`]). Past `MAX_DETACHED` it delivers inline.
pub async fn fire_detached(rec: &RunRecord) {
    use std::sync::atomic::Ordering;
    if rec
        .callback
        .as_ref()
        .is_none_or(|s| !s.fires_on(rec.status))
    {
        return;
    }
    if DETACHED.fetch_add(1, Ordering::SeqCst) >= MAX_DETACHED {
        DETACHED.fetch_sub(1, Ordering::SeqCst);
        fire(rec).await;
        return;
    }
    crate::serve::metrics::set_callbacks_in_flight(detached_in_flight());
    let rec = rec.clone();
    tokio::spawn(async move {
        fire(&rec).await;
        if DETACHED.fetch_sub(1, Ordering::SeqCst) == 1 {
            detached_idle().notify_waiters();
        }
        crate::serve::metrics::set_callbacks_in_flight(detached_in_flight());
    });
}

/// Wait up to `wait` for detached deliveries to end (shutdown).
pub async fn drain_detached(wait: std::time::Duration) {
    let drained = async {
        loop {
            let idle = detached_idle().notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if detached_in_flight() == 0 {
                return;
            }
            idle.await;
        }
    };
    let _ = tokio::time::timeout(wait, drained).await;
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CompletionDelivery {
    pub(crate) spec: CallbackSpec,
    pub(crate) body: Value,
    pub(crate) tenant: Option<String>,
}

impl CompletionDelivery {
    pub(crate) fn from_run(run: &RunRecord) -> Option<Self> {
        let spec = run.callback.as_ref()?.clone();
        if !spec.fires_on(run.status) || !spec.headers.is_empty() {
            return None;
        }
        Some(Self {
            body: payload(run, &spec),
            spec,
            tenant: run.tenant.clone(),
        })
    }
}

pub struct ClaimedCompletion {
    pub run_id: String,
    pub claim: String,
    pub attempts: i32,
    pub delivery: Result<CompletionDelivery, serde_json::Error>,
}

#[derive(Debug, Serialize)]
pub struct CompletionStatus {
    pub state: String,
    pub attempts: i32,
    pub error: Option<String>,
}

pub enum CompletionOutcome {
    Delivered,
    /// The worker could not start the delivery (its receiver already has as
    /// many in flight as the limit allows): the row goes back, its attempt is
    /// given back, and it is due again after `delay`.
    Defer {
        delay: Duration,
    },
    Retry {
        delay: Duration,
        reason: &'static str,
    },
    Failed(&'static str),
}

impl CompletionOutcome {
    pub(crate) fn fields(&self) -> (&'static str, Duration, Option<&'static str>) {
        match self {
            Self::Delivered => ("delivered", Duration::ZERO, None),
            Self::Defer { delay } => ("pending", *delay, None),
            Self::Retry { delay, reason } => ("pending", *delay, Some(reason)),
            Self::Failed(reason) => ("failed", Duration::ZERO, Some(reason)),
        }
    }
}

impl CompletionOutcome {
    /// Attempts to hand back with this outcome (a deferral uses none).
    pub(crate) fn attempts_returned(&self) -> i32 {
        i32::from(matches!(self, Self::Defer { .. }))
    }
}

pub(crate) const CLAIM_LEASE_MICROS: i64 = 60_000_000;
const DELIVERY_DB_TIMEOUT: Duration = Duration::from_secs(5);
const DELIVERY_DEADLINE: Duration = Duration::from_secs(20);
const DELIVERY_POLL: Duration = Duration::from_secs(2);
pub(crate) const DELIVERY_ATTEMPTS: i32 = 8;

/// How many completion callbacks one replica delivers at once, and how many
/// of those may go to one receiver (`--callback-concurrency`,
/// `--callback-host-concurrency`).
#[derive(Debug, Clone, Copy)]
pub struct CallbackLimits {
    /// Deliveries in flight on this replica.
    pub overall: usize,
    /// Deliveries in flight to one receiver host, per replica; 1 serializes
    /// them (best effort order: a retry or a deferral can reorder).
    pub per_host: usize,
}

impl Default for CallbackLimits {
    fn default() -> Self {
        Self {
            overall: 8,
            per_host: 1,
        }
    }
}

static LIMITS: std::sync::OnceLock<CallbackLimits> = std::sync::OnceLock::new();

/// Record the server's delivery limits (once, at startup).
pub fn set_limits(limits: CallbackLimits) {
    let _ = LIMITS.set(limits);
}

/// Deliveries in flight per receiver host, on this replica.
#[derive(Default)]
pub(crate) struct HostLimiter {
    in_flight: std::sync::Mutex<std::collections::HashMap<String, usize>>,
}

pub(crate) struct HostPermit {
    limiter: std::sync::Arc<HostLimiter>,
    host: String,
}

impl HostLimiter {
    pub(crate) fn try_enter(
        self: &std::sync::Arc<Self>,
        host: &str,
        limit: usize,
    ) -> Option<HostPermit> {
        let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        let n = map.entry(host.to_string()).or_insert(0);
        if *n >= limit {
            return None;
        }
        *n += 1;
        Some(HostPermit {
            limiter: self.clone(),
            host: host.to_string(),
        })
    }

    /// The hosts already at `limit` deliveries in flight.
    pub(crate) fn saturated(&self, limit: usize) -> Vec<String> {
        let map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        map.iter()
            .filter(|(_, n)| **n >= limit)
            .map(|(h, _)| h.clone())
            .collect()
    }

    #[cfg(test)]
    fn hosts(&self) -> usize {
        self.in_flight.lock().unwrap().len()
    }
}

impl Drop for HostPermit {
    fn drop(&mut self) {
        let mut map = self
            .limiter
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(n) = map.get_mut(&self.host) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&self.host);
            }
        }
    }
}

/// The receiver host a stored delivery goes to, canonical as the allow-list
/// compares it.
pub(crate) fn delivery_host(delivery: &CompletionDelivery) -> String {
    delivery
        .spec
        .parse_url()
        .ok()
        .and_then(|u| u.host_str().map(canonical_url_host))
        .unwrap_or_default()
}

/// The host as stored beside the row (`None` for an unparseable URL).
pub(crate) fn delivery_host_column(delivery: &CompletionDelivery) -> Option<String> {
    Some(delivery_host(delivery)).filter(|h| !h.is_empty())
}

const DEFER_DELAY: Duration = Duration::from_secs(2);

/// How many claims one pass hands back because their receiver is at the host
/// limit before the worker stops claiming until the next poll.
const MAX_BUSY_SKIPS_PER_PASS: usize = 64;

pub(crate) async fn run_outbox(state: crate::serve::state::ServerState) {
    let shutdown = state.shutdown_token();
    let history = state.history();
    let limits = LIMITS.get().copied().unwrap_or_default();
    let limiter = std::sync::Arc::new(HostLimiter::default());
    let worker = async {
        let mut set = tokio::task::JoinSet::new();
        loop {
            let mut idle = false;
            // A claim that finds its receiver at the host limit is handed back
            // (deferred, attempt returned) and the loop goes on, so one hung
            // receiver's backlog never stops another receiver's rows being
            // reached: the deferral moves the busy row behind the others. The
            // number of such hand-backs per pass is bounded; past it the
            // worker waits (polling) instead of churning the backlog.
            let mut skips = 0usize;
            let mut saturated = false;
            while set.len() < limits.overall.max(1) && !saturated {
                // A host already at its limit is left out of the claim itself,
                // so its backlog is not claimed and handed back row by row.
                let busy = limiter.saturated(limits.per_host.max(1));
                let Some(claim) = claim_next(history.as_ref(), &busy).await else {
                    idle = true;
                    break;
                };
                match gate(&claim, &limiter, limits.per_host) {
                    Gate::Open(permit) => {
                        let (state, history) = (state.clone(), history.clone());
                        set.spawn(async move {
                            deliver_gated(&state, history.as_ref(), claim, permit).await;
                        });
                    }
                    Gate::Busy => {
                        skips += 1;
                        saturated = skips >= MAX_BUSY_SKIPS_PER_PASS;
                        let _ = deliver_busy(history.as_ref(), claim).await;
                    }
                }
            }
            metrics::gauge!("faucet_serve_callbacks_in_flight").set(set.len() as f64);
            if set.is_empty() {
                let _ = faucet_core::CallContext::new().wait(DELIVERY_POLL).await;
            } else if idle || saturated {
                let ctx = faucet_core::CallContext::new();
                tokio::select! {
                    _ = set.join_next() => {}
                    _ = ctx.wait(DELIVERY_POLL) => {}
                }
            } else {
                let _ = set.join_next().await;
            }
        }
    };
    tokio::select! {
        biased;
        () = shutdown.cancelled() => {}
        () = worker => {}
    };
}

/// Claim the next due completion callback, if any.
async fn claim_next(
    history: &dyn crate::serve::history::RunHistory,
    busy_hosts: &[String],
) -> Option<ClaimedCompletion> {
    match callback_history(history.claim_completion_callback_excluding(busy_hosts)).await {
        Ok(claim) => claim,
        Err(error) => {
            tracing::warn!(%error, "could not claim a completion callback");
            None
        }
    }
}

/// Claim one callback and deliver it with no per-host limit; `false` when
/// nothing was delivered (nothing due, or the history failed).
#[cfg(test)]
pub(crate) async fn deliver_next(
    state: &crate::serve::state::ServerState,
    history: &dyn crate::serve::history::RunHistory,
) -> bool {
    let Some(claim) = claim_next(history, &[]).await else {
        return false;
    };
    let limiter = std::sync::Arc::new(HostLimiter::default());
    deliver_claimed(state, history, claim, &limiter, usize::MAX).await
}

/// Whether a claimed delivery may start: it holds its receiver's slot, or
/// needs none (an unreadable or exhausted row), or its receiver is at the
/// limit.
enum Gate {
    Open(Option<HostPermit>),
    Busy,
}

fn gate(claim: &ClaimedCompletion, limiter: &std::sync::Arc<HostLimiter>, per_host: usize) -> Gate {
    match &claim.delivery {
        Ok(delivery) if (1..=DELIVERY_ATTEMPTS).contains(&claim.attempts) => {
            match limiter.try_enter(&delivery_host(delivery), per_host.max(1)) {
                Some(permit) => Gate::Open(Some(permit)),
                None => Gate::Busy,
            }
        }
        _ => Gate::Open(None),
    }
}

/// Hand a claim whose receiver is at the limit back (its attempt returned,
/// due again shortly).
async fn deliver_busy(
    history: &dyn crate::serve::history::RunHistory,
    claim: ClaimedCompletion,
) -> bool {
    settle(
        history,
        &claim,
        CompletionOutcome::Defer { delay: DEFER_DELAY },
    )
    .await
}

/// Deliver a claimed callback and settle it. Returns `false` when the history
/// failed to settle it.
#[cfg(test)]
async fn deliver_claimed(
    state: &crate::serve::state::ServerState,
    history: &dyn crate::serve::history::RunHistory,
    claim: ClaimedCompletion,
    limiter: &std::sync::Arc<HostLimiter>,
    per_host: usize,
) -> bool {
    match gate(&claim, limiter, per_host) {
        Gate::Open(permit) => deliver_gated(state, history, claim, permit).await,
        Gate::Busy => deliver_busy(history, claim).await,
    }
}

async fn deliver_gated(
    state: &crate::serve::state::ServerState,
    history: &dyn crate::serve::history::RunHistory,
    claim: ClaimedCompletion,
    _host_permit: Option<HostPermit>,
) -> bool {
    let outcome = match claim.delivery {
        Err(_) => CompletionOutcome::Failed("stored delivery is unreadable"),
        Ok(ref delivery) if (1..=DELIVERY_ATTEMPTS).contains(&claim.attempts) => {
            let result = tokio::time::timeout(
                DELIVERY_DEADLINE,
                deliver_persisted(state, delivery, &claim.run_id),
            )
            .await
            .unwrap_or(Err(AttemptFailure::Retry("delivery timed out")));
            match result {
                Ok(()) => CompletionOutcome::Delivered,
                Err(AttemptFailure::Permanent(reason)) => CompletionOutcome::Failed(reason),
                Err(AttemptFailure::Retry(reason)) if claim.attempts == DELIVERY_ATTEMPTS => {
                    CompletionOutcome::Failed(reason)
                }
                Err(AttemptFailure::Retry(reason)) => CompletionOutcome::Retry {
                    delay: Duration::from_secs(
                        5 * 2_u64.pow(claim.attempts.saturating_sub(1) as u32),
                    ),
                    reason,
                },
            }
        }
        Ok(_) => CompletionOutcome::Failed("delivery attempts exhausted"),
    };
    settle(history, &claim, outcome).await
}

async fn settle(
    history: &dyn crate::serve::history::RunHistory,
    claim: &ClaimedCompletion,
    outcome: CompletionOutcome,
) -> bool {
    match callback_history(history.settle_completion_callback(
        &claim.run_id,
        &claim.claim,
        &outcome,
    ))
    .await
    {
        Ok(true) => {}
        Ok(false) => return true,
        Err(error) => {
            tracing::warn!(run_id = %claim.run_id, %error, "could not settle a completion callback");
            return false;
        }
    }
    let label = match &outcome {
        CompletionOutcome::Delivered => "delivered",
        CompletionOutcome::Retry { .. } => "retry",
        CompletionOutcome::Defer { .. } => "deferred",
        CompletionOutcome::Failed(reason) => {
            tracing::warn!(run_id = %claim.run_id, %reason, "completion callback delivery failed");
            "failed"
        }
    };
    metrics::counter!("faucet_serve_callback_attempts_total", "outcome" => label).increment(1);
    true
}

async fn callback_history<T>(
    call: impl Future<Output = Result<T, crate::serve::history::HistoryError>>,
) -> Result<T, crate::serve::history::HistoryError> {
    tokio::time::timeout(DELIVERY_DB_TIMEOUT, call)
        .await
        .unwrap_or_else(|_| {
            Err(crate::serve::history::HistoryError::PoolTimedOut(
                "completion callback history operation timed out".into(),
            ))
        })
}

#[derive(Debug)]
enum AttemptFailure {
    Retry(&'static str),
    Permanent(&'static str),
}

async fn deliver_persisted(
    state: &crate::serve::state::ServerState,
    delivery: &CompletionDelivery,
    event: &str,
) -> Result<(), AttemptFailure> {
    let restricted = delivery.tenant.is_some();
    delivery
        .spec
        .validate_for(state.callback_allow_hosts(), restricted)
        .map_err(|_| AttemptFailure::Permanent("callback refused by current policy"))?;
    if let Some(tenant) = &delivery.tenant {
        match state.history().tenant_get(tenant).await {
            Ok(Some(_)) => {}
            Ok(None) => return Err(AttemptFailure::Permanent("callback tenant was removed")),
            Err(_) => return Err(AttemptFailure::Retry("callback history unavailable")),
        }
    }
    let (client, method, url) =
        delivery_client(&delivery.spec, restricted, state.callback_allow_hosts())
            .await
            .map_err(|e| match e {
                ClientFailure::Dns => AttemptFailure::Retry("callback DNS lookup failed"),
                ClientFailure::Setup(_) => {
                    AttemptFailure::Permanent("callback destination refused")
                }
            })?;
    let response = request(&client, method, url, &delivery.spec, &delivery.body)
        .header("Idempotency-Key", format!("faucet-run-completion:{event}"))
        .send()
        .await
        .map_err(|_| AttemptFailure::Retry("callback request failed"))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    if status.is_server_error()
        || status == reqwest::StatusCode::REQUEST_TIMEOUT
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
    {
        return Err(AttemptFailure::Retry(
            "callback receiver temporarily unavailable",
        ));
    }
    Err(AttemptFailure::Permanent(
        "callback receiver rejected the event",
    ))
}

/// Resolve the callback host and refuse it when any address is link-local
/// (#789 SERVE-41): a DNS name or a redirector can point anywhere, so the
/// submit-time check of the host text is not enough. Returns the addresses
/// to pin the connection to, so a second lookup cannot answer differently.
///
/// `restricted` (a tenant's run) also refuses the server's own host and
/// network, see [`CallbackSpec::validate_for`].
async fn checked_addrs(
    url: &reqwest::Url,
    restricted: bool,
    allow_hosts: &[String],
) -> Result<Vec<std::net::SocketAddr>, ClientFailure> {
    let host = url
        .host_str()
        .ok_or_else(|| ClientFailure::Setup("callback.url has no host".into()))?;
    let port = url.port_or_known_default().unwrap_or(443);
    let allowlisted = host_is_allowed(allow_hosts, host);
    if !allowlisted {
        if is_link_local(host) {
            return Err(ClientFailure::Setup(format!(
                "callback host `{host}` is link-local; refused"
            )));
        }
        if restricted && is_internal(host) {
            return Err(ClientFailure::Setup(format!(
                "callback host `{host}` is a loopback / private address; refused"
            )));
        }
    }
    if url.scheme() == "http" && host == "localhost" {
        use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
        return Ok(vec![
            SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
            SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
        ]);
    }
    if allowlisted {
        return Ok(Vec::new());
    }
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if bare.parse::<std::net::IpAddr>().is_ok() {
        return Ok(Vec::new());
    }
    let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((bare, port))
        .await
        .map_err(|_| ClientFailure::Dns)?
        .collect();
    if let Some(bad) = addrs.iter().find(|a| is_link_local_ip(a.ip())) {
        return Err(ClientFailure::Setup(format!(
            "callback host `{host}` resolves to the link-local address {}; refused",
            bad.ip()
        )));
    }
    if restricted && let Some(bad) = addrs.iter().find(|a| is_internal_ip(a.ip())) {
        return Err(ClientFailure::Setup(format!(
            "callback host `{host}` resolves to the loopback / private address {}; refused",
            bad.ip()
        )));
    }
    Ok(addrs)
}

#[derive(Debug, thiserror::Error)]
enum ClientFailure {
    #[error("resolving callback host failed")]
    Dns,
    #[error("{0}")]
    Setup(String),
}

async fn delivery_client(
    spec: &CallbackSpec,
    restricted: bool,
    allow_hosts: &[String],
) -> Result<(reqwest::Client, reqwest::Method, reqwest::Url), ClientFailure> {
    let url = spec.parse_url().map_err(ClientFailure::Setup)?;
    let pinned = checked_addrs(&url, restricted, allow_hosts).await?;
    let mut builder = faucet_core::http::Client::builder()
        .timeout(ATTEMPT_TIMEOUT)
        // A redirect would leave the checked host.
        .max_redirects(0);
    if let Some(host) = url.host_str()
        && !pinned.is_empty()
    {
        let host = host.to_string();
        builder = builder.configure(|b| b.resolve_to_addrs(&host, &pinned));
    }
    builder = if url.scheme() == "http" {
        builder.no_proxy()
    } else {
        builder.configure(|b| b.https_only(true))
    };
    let client = builder
        .build_reqwest()
        .map_err(|e| ClientFailure::Setup(format!("building callback client: {e}")))?;
    let method = reqwest::Method::from_bytes(spec.method.as_bytes())
        .map_err(|_| ClientFailure::Setup(format!("invalid method `{}`", spec.method)))?;

    Ok((client, method, url))
}

fn request(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: reqwest::Url,
    spec: &CallbackSpec,
    body: &Value,
) -> reqwest::RequestBuilder {
    let mut req = client
        .request(method, url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(body);
    for (k, v) in &spec.headers {
        req = req.header(k, v);
    }
    req
}

async fn deliver(spec: &CallbackSpec, body: &Value, restricted: bool) -> Result<(), String> {
    let (client, method, url) = delivery_client(
        spec,
        restricted,
        ALLOW_HOSTS.get().map_or(&[], Vec::as_slice),
    )
    .await
    .map_err(|e| e.to_string())?;
    let mut last = String::new();
    for attempt in 1..=MAX_ATTEMPTS {
        match request(&client, method.clone(), url.clone(), spec, body)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => return Ok(()),
            Ok(resp) => {
                let status = resp.status();
                last = format!("HTTP {status}");
                // 4xx other than 408/429 will not succeed on retry.
                if status.is_client_error()
                    && status != reqwest::StatusCode::REQUEST_TIMEOUT
                    && status != reqwest::StatusCode::TOO_MANY_REQUESTS
                {
                    return Err(last);
                }
            }
            Err(e) => last = format!("request failed: {e}"),
        }
        if attempt < MAX_ATTEMPTS {
            // No cancel token or deadline: the wait always completes.
            let _ = faucet_core::CallContext::new()
                .wait(RETRY_BASE * 2u32.pow(attempt - 1))
                .await;
        }
    }
    Err(last)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An allow-list entry is written in its canonical form, or refused with a
    /// reason that names the entry.
    #[test]
    fn allow_host_entries_are_canonicalised_or_refused() {
        assert_eq!(
            canonical_allow_host(" Example.COM. ").unwrap(),
            "example.com"
        );
        assert_eq!(canonical_allow_host("10.0.0.1").unwrap(), "10.0.0.1");
        assert_eq!(canonical_allow_host("[::1]").unwrap(), "::1");
        for bad in [
            "",
            "https://a.example",
            "a.example:8080",
            "u@a.example",
            "a b",
            "a/b",
        ] {
            let err = canonical_allow_host(bad).unwrap_err();
            assert!(err.contains("--callback-allow-host"), "{bad}: {err}");
        }
        // A name that is no host at all is refused as such.
        let err = canonical_allow_host("a<b").unwrap_err();
        assert!(err.contains("is not a valid host"), "{err}");
    }

    /// The well-known metadata names are internal by name, without a lookup.
    #[test]
    fn metadata_host_names_are_internal() {
        for host in [
            "metadata",
            "METADATA.google.internal",
            "metadata.goog",
            "instance-data",
        ] {
            assert!(is_link_local(host), "{host}");
            assert!(is_internal(host), "{host}");
        }
        assert!(is_internal("169.254.169.254"));
        assert!(!is_internal("hooks.example.com"));
    }

    fn spec(url: &str) -> CallbackSpec {
        CallbackSpec {
            url: url.into(),
            method: "POST".into(),
            headers: BTreeMap::new(),
            extra_fields: BTreeMap::new(),
            on: Vec::new(),
        }
    }

    async fn sqlite_worker(
        dir: &std::path::Path,
        allow_hosts: Vec<String>,
    ) -> (
        crate::serve::state::ServerState,
        std::sync::Arc<crate::serve::history::sqlite::SqliteHistory>,
    ) {
        use crate::serve::{history::sqlite::SqliteHistory, logs::LogHub, state::ServerState};

        let mut config = crate::serve::test_support::test_config();
        config.callback_allow_hosts = allow_hosts;
        let history = std::sync::Arc::new(
            SqliteHistory::connect(
                &format!("sqlite:{}", dir.join("history.db").display()),
                Duration::from_secs(300),
                Duration::from_secs(30),
                "callback-worker".into(),
            )
            .await
            .unwrap(),
        );
        let state = ServerState::new(
            &config,
            None,
            faucet_core::CancellationToken::new(),
            history.clone(),
            LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        (state, history)
    }

    #[tokio::test]
    async fn the_worker_records_permanent_delivery_failures() {
        use crate::serve::history::RunHistory as _;

        let dir = tempfile::tempdir().unwrap();
        let (state, history) = sqlite_worker(dir.path(), Vec::new()).await;
        let receiver = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(400))
            .expect(1)
            .mount(&receiver)
            .await;
        let body = |url: &str, tenant: Option<String>| {
            serde_json::to_string(&CompletionDelivery {
                spec: spec(url),
                body: Value::Null,
                tenant,
            })
            .unwrap()
        };
        let cases = [
            (
                "receiver",
                body(&receiver.uri(), None),
                0,
                "callback receiver rejected the event",
            ),
            ("damaged", "{".into(), 0, "stored delivery is unreadable"),
            (
                "exhausted",
                body(&receiver.uri(), None),
                DELIVERY_ATTEMPTS,
                "delivery attempts exhausted",
            ),
            (
                "legacy-http",
                body("http://receiver.example", None),
                0,
                "callback refused by current policy",
            ),
            (
                "policy",
                body(&receiver.uri(), Some("tenant".into())),
                0,
                "callback refused by current policy",
            ),
            (
                "removed",
                body("https://receiver.example", Some("removed".into())),
                0,
                "callback tenant was removed",
            ),
        ];
        for (id, value, attempts, reason) in cases {
            sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts) VALUES (?, 'pending', 0, ?, ?)")
                .bind(id)
                .bind(value)
                .bind(attempts)
                .execute(history.pool())
                .await
                .unwrap();
            assert!(deliver_next(&state, history.as_ref()).await);
            let status = history
                .completion_callback_status(id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(status.state, "failed");
            assert_eq!(status.attempts, attempts + 1);
            assert_eq!(status.error.as_deref(), Some(reason));
        }
        assert!(!deliver_next(&state, history.as_ref()).await);
        receiver.verify().await;
    }

    #[test]
    fn the_host_limiter_counts_per_host_and_forgets_idle_hosts() {
        let limiter = std::sync::Arc::new(HostLimiter::default());
        let a = limiter.try_enter("a.example", 1).expect("first");
        assert!(limiter.try_enter("a.example", 1).is_none());
        let b = limiter
            .try_enter("b.example", 1)
            .expect("another host is free");
        let a2 = limiter
            .try_enter("a.example", 2)
            .expect("a higher limit admits");
        assert_eq!(limiter.hosts(), 2);
        drop((a, a2, b));
        assert_eq!(limiter.hosts(), 0);
    }

    /// PR #1194 review (CORE-L10): a delivery whose receiver is at its limit is
    /// handed back with its attempt, not burned, and the next receiver is
    /// served.
    #[tokio::test]
    async fn a_delivery_to_a_busy_receiver_is_deferred_and_keeps_its_attempt() {
        use crate::serve::history::RunHistory as _;

        let dir = tempfile::tempdir().unwrap();
        let (state, history) = sqlite_worker(dir.path(), Vec::new()).await;
        let receiver = wiremock::MockServer::start().await;
        let delivery = CompletionDelivery {
            spec: spec(&receiver.uri()),
            body: Value::Null,
            tenant: None,
        };
        sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts) VALUES ('r', 'pending', 0, ?, 0)")
            .bind(serde_json::to_string(&delivery).unwrap())
            .execute(history.pool())
            .await
            .unwrap();
        let limiter = std::sync::Arc::new(HostLimiter::default());
        let _in_flight = limiter
            .try_enter(&delivery_host(&delivery), 1)
            .expect("the receiver is busy");
        let claim = claim_next(history.as_ref(), &[]).await.expect("due");
        assert_eq!(claim.attempts, 1);
        assert!(deliver_claimed(&state, history.as_ref(), claim, &limiter, 1).await);
        let status = history
            .completion_callback_status("r")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.state, "pending");
        assert_eq!(status.attempts, 0, "the deferral gave its attempt back");
        assert!(receiver.received_requests().await.unwrap().is_empty());
    }

    /// PR #1194 round 2 (R2P1): with one receiver busy the worker stops
    /// claiming until a delivery finishes, instead of claiming and handing
    /// back every due row of that receiver.
    #[tokio::test]
    #[allow(clippy::disallowed_methods)] // a test pause while the real worker runs
    async fn a_busy_receiver_gives_its_backlog_back_without_using_attempts() {
        let dir = tempfile::tempdir().unwrap();
        let (state, history) = sqlite_worker(dir.path(), Vec::new()).await;
        let receiver = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_delay(Duration::from_secs(2)))
            .mount(&receiver)
            .await;
        let delivery = CompletionDelivery {
            spec: spec(&receiver.uri()),
            body: Value::Null,
            tenant: None,
        };
        let body = serde_json::to_string(&delivery).unwrap();
        for i in 0..6 {
            sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts) VALUES (?, 'pending', 0, ?, 0)")
                .bind(format!("r{i}"))
                .bind(&body)
                .execute(history.pool())
                .await
                .unwrap();
        }
        let worker = tokio::spawn(run_outbox(state.clone()));
        tokio::time::sleep(Duration::from_millis(700)).await;
        let used: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM faucet_serve_completion_callbacks WHERE state = 'pending' AND attempts > 0",
        )
        .fetch_one(history.pool())
        .await
        .unwrap();
        state.shutdown_token().cancel();
        worker.await.unwrap();
        assert_eq!(
            used, 1,
            "only the delivery in flight holds an attempt; the rest were handed back"
        );
    }

    #[tokio::test]
    #[allow(clippy::disallowed_methods)] // a test pause while the real worker runs
    async fn a_hung_receivers_backlog_does_not_delay_another_receiver() {
        let dir = tempfile::tempdir().unwrap();
        let (state, history) =
            sqlite_worker(dir.path(), vec!["127.0.0.1".into(), "localhost".into()]).await;
        let slow = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_delay(Duration::from_secs(8)))
            .mount(&slow)
            .await;
        let fast = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200))
            .mount(&fast)
            .await;
        // The same mock reached under another host name: another receiver.
        let fast_url = fast.uri().replace("127.0.0.1", "localhost");
        for (id, url, due) in [
            ("a0", slow.uri(), 0),
            ("a1", slow.uri(), 0),
            ("a2", slow.uri(), 0),
            ("b0", fast_url, 1),
        ] {
            let delivery = CompletionDelivery {
                spec: spec(&url),
                body: Value::Null,
                tenant: None,
            };
            sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts) VALUES (?, 'pending', ?, ?, 0)")
                .bind(id)
                .bind(due)
                .bind(serde_json::to_string(&delivery).unwrap())
                .execute(history.pool())
                .await
                .unwrap();
        }
        let worker = tokio::spawn(run_outbox(state.clone()));
        let mut delivered = false;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let of_b: String = sqlx::query_scalar(
                "SELECT state FROM faucet_serve_completion_callbacks WHERE run_id = 'b0'",
            )
            .fetch_one(history.pool())
            .await
            .unwrap();
            if of_b == "delivered" {
                delivered = true;
                break;
            }
        }
        state.shutdown_token().cancel();
        worker.await.unwrap();
        assert!(
            delivered,
            "the other receiver's row is delivered while the hung receiver's first delivery is still in flight"
        );
    }

    /// PR #1194 round 4 (R4-4): a host at its limit is excluded by the claim
    /// statement itself, so its backlog is neither claimed nor deferred row by
    /// row; another receiver's row and a row stored without a host are still
    /// reached, and the excluded rows burn no attempt.
    #[tokio::test]
    async fn a_busy_hosts_backlog_is_excluded_by_the_claim_itself() {
        use crate::serve::history::RunHistory as _;

        let dir = tempfile::tempdir().unwrap();
        let (_state, history) = sqlite_worker(dir.path(), Vec::new()).await;
        for i in 0..200 {
            sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts, host) VALUES (?, 'pending', 0, 'x', 0, 'hung.test')")
                .bind(format!("a{i}"))
                .execute(history.pool())
                .await
                .unwrap();
        }
        for (id, due, host) in [("b", 1, Some("other.test")), ("legacy", 2, None)] {
            sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts, host) VALUES (?, 'pending', ?, 'x', 0, ?)")
                .bind(id)
                .bind(due)
                .bind(host)
                .execute(history.pool())
                .await
                .unwrap();
        }
        let busy = ["hung.test".to_string()];
        let first = history
            .claim_completion_callback_excluding(&busy)
            .await
            .unwrap()
            .expect("the other receiver is reached at once");
        assert_eq!(first.run_id, "b");
        let second = history
            .claim_completion_callback_excluding(&busy)
            .await
            .unwrap()
            .expect("a row without a host is never excluded");
        assert_eq!(second.run_id, "legacy");
        assert!(
            history
                .claim_completion_callback_excluding(&busy)
                .await
                .unwrap()
                .is_none(),
            "only the busy host's rows are left"
        );
        let touched: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM faucet_serve_completion_callbacks WHERE run_id LIKE 'a%' AND (attempts <> 0 OR claim IS NOT NULL)",
        )
        .fetch_one(history.pool())
        .await
        .unwrap();
        assert_eq!(touched, 0, "the busy host's backlog was never claimed");
        assert_eq!(
            history
                .claim_completion_callback()
                .await
                .unwrap()
                .expect("unfiltered, the backlog is claimable")
                .run_id[..1],
            *"a"
        );
    }

    /// PR #1194 review R5-3: a database already stamped at the current schema
    /// whose callback table has no `host` column (written by an earlier build
    /// of this schema version) gains the column and its claim index on
    /// connect, and a row stored without a host is still claimed.
    #[tokio::test]
    async fn a_callback_table_without_host_gains_it_on_connect() {
        use crate::serve::history::RunHistory as _;
        use crate::serve::history::sqlite::SqliteHistory;

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("history.db").display());
        let connect = || {
            SqliteHistory::connect(
                &url,
                Duration::from_secs(300),
                Duration::from_secs(30),
                "callback-upgrade".into(),
            )
        };
        let first = connect().await.unwrap();
        for stmt in [
            "DROP INDEX faucet_serve_completion_callbacks_claim_idx",
            "ALTER TABLE faucet_serve_completion_callbacks DROP COLUMN host",
            "INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts) VALUES ('old', 'pending', 0, 'x', 0)",
        ] {
            sqlx::query(stmt).execute(first.pool()).await.unwrap();
        }
        async fn has_host(pool: &sqlx::SqlitePool) -> i64 {
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM pragma_table_info('faucet_serve_completion_callbacks') WHERE name = 'host'",
            )
            .fetch_one(pool)
            .await
            .unwrap()
        }
        assert_eq!(has_host(first.pool()).await, 0, "the column is gone");
        drop(first);

        let second = connect().await.unwrap();
        assert_eq!(
            has_host(second.pool()).await,
            1,
            "connect adds the column back"
        );
        let indexed: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'faucet_serve_completion_callbacks_claim_idx'",
        )
        .fetch_one(second.pool())
        .await
        .unwrap();
        assert_eq!(indexed, 1, "and the claim index");
        let claimed = second
            .claim_completion_callback_excluding(&["busy.test".to_string()])
            .await
            .unwrap()
            .expect("a row stored without a host is claimed");
        assert_eq!(claimed.run_id, "old");
    }

    /// R4-4 through the worker: with a hung receiver's large backlog stored
    /// with its host, another receiver is delivered promptly and only the one
    /// delivery in flight holds an attempt.
    #[tokio::test]
    #[allow(clippy::disallowed_methods)] // a test pause while the real worker runs
    async fn a_large_hung_backlog_does_not_delay_another_receiver() {
        let dir = tempfile::tempdir().unwrap();
        let (state, history) =
            sqlite_worker(dir.path(), vec!["127.0.0.1".into(), "localhost".into()]).await;
        let slow = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_delay(Duration::from_secs(8)))
            .mount(&slow)
            .await;
        let fast = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200))
            .mount(&fast)
            .await;
        let fast_url = fast.uri().replace("127.0.0.1", "localhost");
        let rows = (0..300).map(|i| (format!("a{i}"), slow.uri(), 0)).chain([(
            "b0".to_string(),
            fast_url,
            1,
        )]);
        for (id, url, due) in rows {
            let delivery = CompletionDelivery {
                spec: spec(&url),
                body: Value::Null,
                tenant: None,
            };
            sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts, host) VALUES (?, 'pending', ?, ?, 0, ?)")
                .bind(id)
                .bind(due)
                .bind(serde_json::to_string(&delivery).unwrap())
                .bind(delivery_host_column(&delivery))
                .execute(history.pool())
                .await
                .unwrap();
        }
        let worker = tokio::spawn(run_outbox(state.clone()));
        let mut delivered = false;
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let of_b: String = sqlx::query_scalar(
                "SELECT state FROM faucet_serve_completion_callbacks WHERE run_id = 'b0'",
            )
            .fetch_one(history.pool())
            .await
            .unwrap();
            if of_b == "delivered" {
                delivered = true;
                break;
            }
        }
        let used: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM faucet_serve_completion_callbacks WHERE run_id LIKE 'a%' AND attempts > 0",
        )
        .fetch_one(history.pool())
        .await
        .unwrap();
        state.shutdown_token().cancel();
        worker.await.unwrap();
        assert!(delivered, "the other receiver is reached within 2 s");
        assert_eq!(used, 1, "no deferral churn: one delivery holds an attempt");
    }

    #[tokio::test]
    async fn the_worker_recovers_from_history_failures_and_exhausted_retries() {
        use crate::serve::history::RunHistory as _;

        let dir = tempfile::tempdir().unwrap();
        let (state, history) = sqlite_worker(dir.path(), Vec::new()).await;
        let receiver = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(429))
            .expect(2)
            .mount(&receiver)
            .await;

        let delivery = CompletionDelivery {
            spec: spec(&receiver.uri()),
            body: Value::Null,
            tenant: None,
        };
        let body = serde_json::to_string(&delivery).unwrap();
        sqlx::query("INSERT INTO faucet_serve_completion_callbacks (run_id, state, due_at, body, attempts) VALUES ('r', 'pending', 0, ?, ?)")
            .bind(&body)
            .bind(DELIVERY_ATTEMPTS - 2)
            .execute(history.pool())
            .await
            .unwrap();

        sqlx::query("CREATE TRIGGER fail_claim BEFORE UPDATE ON faucet_serve_completion_callbacks BEGIN SELECT RAISE(FAIL, 'claim failed'); END")
            .execute(history.pool()).await.unwrap();
        assert!(!deliver_next(&state, history.as_ref()).await);
        assert!(receiver.received_requests().await.unwrap().is_empty());
        sqlx::query("DROP TRIGGER fail_claim")
            .execute(history.pool())
            .await
            .unwrap();

        sqlx::query("CREATE TRIGGER fail_settle BEFORE UPDATE ON faucet_serve_completion_callbacks WHEN NEW.claim IS NULL BEGIN SELECT RAISE(FAIL, 'settlement failed'); END")
            .execute(history.pool()).await.unwrap();
        assert!(!deliver_next(&state, history.as_ref()).await);
        assert!(history.claim_completion_callback().await.unwrap().is_none());
        sqlx::query("DROP TRIGGER fail_settle")
            .execute(history.pool())
            .await
            .unwrap();

        sqlx::query("UPDATE faucet_serve_completion_callbacks SET lease_until = 0")
            .execute(history.pool())
            .await
            .unwrap();
        assert!(deliver_next(&state, history.as_ref()).await);
        let status = history
            .completion_callback_status("r")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.state, "failed");
        assert_eq!(status.attempts, DELIVERY_ATTEMPTS);
        assert_eq!(
            status.error.as_deref(),
            Some("callback receiver temporarily unavailable")
        );
        receiver.verify().await;
    }

    #[tokio::test]
    async fn the_worker_checks_the_tenant_before_delivery() {
        use crate::serve::history::{RunHistory as _, tenants::TenantRecord};

        let dir = tempfile::tempdir().unwrap();
        let receiver = wiremock::MockServer::start().await;
        let (state, history) = sqlite_worker(dir.path(), vec!["127.0.0.1".into()]).await;
        let now = chrono::Utc::now();
        history
            .tenant_upsert(&TenantRecord {
                id: "tenant".into(),
                name: None,
                labels: BTreeMap::new(),
                limits: Default::default(),
                notifications: Vec::new(),
                notifications_sealed: None,
                suspended: false,
                created_at: now,
                updated_at: now,
                created_by: "admin".into(),
            })
            .await
            .unwrap();
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200))
            .expect(1)
            .mount(&receiver)
            .await;
        let delivery = CompletionDelivery {
            spec: spec(&receiver.uri()),
            body: Value::Null,
            tenant: Some("tenant".into()),
        };
        assert!(deliver_persisted(&state, &delivery, "r").await.is_ok());
        sqlx::query("DROP TABLE faucet_tenants")
            .execute(history.pool())
            .await
            .unwrap();
        assert!(matches!(
            deliver_persisted(&state, &delivery, "r").await,
            Err(AttemptFailure::Retry("callback history unavailable"))
        ));
        receiver.verify().await;
    }

    #[tokio::test]
    async fn memory_history_uses_in_process_callbacks() {
        let state = crate::serve::test_support::test_state();
        let history = state.history();
        assert!(!history.durable_completion_callbacks());
        assert!(history.claim_completion_callback().await.unwrap().is_none());
        assert!(
            !history
                .settle_completion_callback("r", "claim", &CompletionOutcome::Delivered)
                .await
                .unwrap()
        );
        assert!(
            history
                .completion_callback_status("r")
                .await
                .unwrap()
                .is_none()
        );
        assert!(!history.withdraw_pending("r").await.unwrap());
    }

    #[tokio::test]
    async fn unreachable_callback_destinations_are_retryable() {
        let state = crate::serve::test_support::test_state();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let reset = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });
        let delivery = |url: &str| CompletionDelivery {
            spec: spec(url),
            body: Value::Null,
            tenant: None,
        };
        assert!(matches!(
            deliver_persisted(&state, &delivery(&format!("http://{addr}")), "r").await,
            Err(AttemptFailure::Retry("callback request failed"))
        ));
        reset.await.unwrap();
        assert!(matches!(
            deliver_persisted(&state, &delivery("https://no-such-host.invalid"), "r").await,
            Err(AttemptFailure::Retry("callback DNS lookup failed"))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn callback_history_calls_time_out_and_the_worker_can_stop() {
        let blocked = std::future::pending::<Result<(), crate::serve::history::HistoryError>>();
        let error = callback_history(blocked).await.unwrap_err();
        assert!(error.is_pool_timeout());

        let state = crate::serve::test_support::test_state();
        let worker = tokio::spawn(run_outbox(state.clone()));
        tokio::task::yield_now().await;
        tokio::time::advance(DELIVERY_POLL).await;
        assert!(!worker.is_finished());
        state.shutdown_token().cancel();
        worker.await.unwrap();
    }

    #[test]
    fn mapped_ipv6_metadata_addresses_are_refused() {
        for u in [
            "https://[::ffff:169.254.169.254]/latest",
            "https://[::ffff:a9fe:a9fe]/x",
            "https://[fe80::1]/x",
        ] {
            let err = spec(u).validate(&[]).expect_err(u);
            assert!(err.contains("link-local"), "{err}");
        }
        assert!(!is_link_local("[::ffff:10.0.0.1]"));
    }

    #[tokio::test]
    async fn delivery_resolves_and_checks_every_address() {
        let ok = checked_addrs(
            &reqwest::Url::parse("http://localhost:9/x").unwrap(),
            false,
            &[],
        )
        .await
        .unwrap();
        assert!(!ok.is_empty());
        assert!(ok.iter().all(|a| a.port() == 9 && a.ip().is_loopback()));
        let allowlisted = checked_addrs(
            &reqwest::Url::parse("http://localhost:9/x").unwrap(),
            true,
            &["localhost".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(ok, allowlisted);
        let literal = checked_addrs(
            &reqwest::Url::parse("http://127.0.0.1:9/").unwrap(),
            false,
            &[],
        )
        .await
        .unwrap();
        assert!(literal.is_empty(), "an IP literal needs no pinning");
        let err = checked_addrs(
            &reqwest::Url::parse("http://169.254.169.254/").unwrap(),
            false,
            &[],
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("link-local"), "{err}");
        let err = checked_addrs(
            &reqwest::Url::parse("http://no-such-host.invalid/").unwrap(),
            false,
            &[],
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("resolving"), "{err}");
    }

    #[test]
    fn non_link_local_metadata_addresses_are_refused() {
        for u in [
            "https://[fd00:ec2::254]/latest/api/token",
            "https://[::ffff:100.100.100.200]/x",
            "https://100.100.100.200/latest/meta-data/",
        ] {
            let err = spec(u).validate(&[]).expect_err(u);
            assert!(err.contains("link-local"), "{err}");
        }
        assert!(spec("https://[fd00:ec2::253]/x").validate(&[]).is_ok());
    }

    /// PR #1194 round 2 (R2S1): NAT64 and IPv4-compatible IPv6 forms name
    /// the IPv4 address they embed and are classified as it is.
    #[tokio::test]
    async fn ipv4_embedded_ipv6_forms_are_classified_as_their_ipv4_address() {
        for u in [
            "https://[64:ff9b::a9fe:a9fe]/latest",
            "https://[::a9fe:a9fe]/latest",
        ] {
            let err = spec(u).validate(&[]).expect_err(u);
            assert!(err.contains("link-local"), "{u}: {err}");
            let err = checked_addrs(&reqwest::Url::parse(u).unwrap(), false, &[])
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("link-local"), "{u}: {err}");
        }
        for u in ["https://[64:ff9b::a00:5]/x", "https://[::a00:1]/x"] {
            let err = spec(u).validate_for(&[], true).expect_err(u);
            assert!(err.contains("loopback / private"), "{u}: {err}");
            assert!(spec(u).validate(&[]).is_ok(), "{u} stays allowed");
            let err = checked_addrs(&reqwest::Url::parse(u).unwrap(), true, &[])
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("loopback / private"), "{u}: {err}");
        }
        assert!(
            spec("https://[64:ff9b::808:808]/x")
                .validate_for(&[], true)
                .is_ok(),
            "a NAT64 form of a public address stays allowed"
        );
    }

    #[test]
    fn a_tenant_callback_may_not_reach_the_servers_network() {
        for u in [
            "https://127.0.0.1:8080/v1/templates/crm",
            "https://localhost/x",
            "https://api.localhost/x",
            "https://0.0.0.0/x",
            "https://10.1.2.3/x",
            "https://172.16.0.1/x",
            "https://192.168.1.1/x",
            "https://100.64.0.1/x",
            "https://[::1]/x",
            "https://[::]/x",
            "https://[fd12::1]/x",
            "https://[::ffff:10.0.0.1]/x",
        ] {
            let err = spec(u).validate_for(&[], true).expect_err(u);
            assert!(err.contains("loopback / private"), "{u}: {err}");
            assert!(
                spec(u).validate(&[]).is_ok(),
                "{u} stays allowed for operators"
            );
        }
        assert!(
            spec("https://caller.example/hook")
                .validate_for(&[], true)
                .is_ok()
        );
        let allow = vec!["10.1.2.3".to_string()];
        assert!(
            spec("https://10.1.2.3/x")
                .validate_for(&allow, true)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn a_tenant_delivery_refuses_names_resolving_to_the_servers_network() {
        let url = reqwest::Url::parse("http://localhost:9/x").unwrap();
        let err = checked_addrs(&url, true, &[])
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("loopback / private"), "{err}");
        let url = reqwest::Url::parse("http://127.0.0.1:9/x").unwrap();
        assert!(checked_addrs(&url, true, &[]).await.is_err());
        let rec_url = reqwest::Url::parse("http://[fd00:ec2::254]/x").unwrap();
        assert!(checked_addrs(&rec_url, false, &[]).await.is_err());
    }

    #[test]
    fn accepts_a_plain_https_url() {
        assert!(spec("https://caller.example/hook").validate(&[]).is_ok());
    }

    #[test]
    fn rejects_non_http_schemes() {
        for u in ["file:///etc/passwd", "gopher://x/", "ftp://x/"] {
            let err = spec(u).validate(&[]).expect_err("scheme must be refused");
            assert!(err.contains("scheme"), "{err}");
        }
    }

    #[test]
    fn rejects_link_local_and_metadata_targets() {
        // The concrete SSRF risk documented for serve: cloud instance metadata.
        for u in [
            "https://169.254.169.254/latest/meta-data/",
            "https://metadata.google.internal/computeMetadata/v1/",
            "https://[fe80::1]/",
        ] {
            let err = spec(u).validate(&[]).expect_err("must be refused");
            assert!(err.contains("link-local"), "{err}");
        }
    }

    #[test]
    fn loopback_is_allowed_without_an_allowlist() {
        // Deliberate: the guard closes the metadata hole, it is not a general
        // egress control, and a local receiver is a legitimate deployment.
        assert!(spec("http://127.0.0.1:8080/cb").validate(&[]).is_ok());
    }

    #[test]
    fn callback_transport_requires_https_outside_loopback() {
        for host in ["localhost", "127.0.0.1", "[::1]", "[::ffff:127.0.0.1]"] {
            assert!(
                spec(&format!("http://{host}:8080/cb"))
                    .validate(&[])
                    .is_ok()
            );
        }
        for host in ["receiver.example", "receiver.localhost", "192.0.2.1"] {
            let callback = spec(&format!("http://{host}/cb"));
            let error = callback.validate(&[host.to_string()]).unwrap_err();
            assert!(error.contains("requires HTTPS"));
        }
    }

    #[test]
    fn allowlist_restricts_to_named_hosts() {
        let allow = vec!["caller.example".to_string()];
        assert!(spec("https://caller.example/hook").validate(&allow).is_ok());
        let err = spec("https://elsewhere.example/hook")
            .validate(&allow)
            .expect_err("must be refused");
        assert!(err.contains("allowlist"), "{err}");
    }

    #[test]
    fn allowlist_overrides_the_link_local_refusal() {
        let allow = vec!["169.254.169.254".to_string()];
        assert!(
            spec("https://169.254.169.254/x").validate(&allow).is_ok(),
            "an explicitly allowlisted host is trusted"
        );
    }

    #[test]
    fn rejects_reserved_extra_field_keys() {
        for key in RESERVED_BODY_KEYS {
            let mut s = spec("https://x.example/h");
            s.extra_fields
                .insert((*key).to_string(), Value::String("x".into()));
            let err = s.validate(&[]).expect_err("reserved key must be refused");
            assert!(err.contains(key), "{err}");
        }
    }

    #[test]
    fn rejects_a_non_terminal_on_filter() {
        let mut s = spec("https://x.example/h");
        s.on = vec![RunStatus::Running];
        let err = s.validate(&[]).expect_err("must be refused");
        assert!(err.contains("non-terminal"), "{err}");
    }

    #[test]
    fn rejects_bad_method_and_empty_url() {
        let mut s = spec("https://x.example/h");
        s.method = "NOT A METHOD".into();
        assert!(s.validate(&[]).is_err());
        assert!(spec("   ").validate(&[]).is_err());
    }

    #[test]
    fn persistent_history_refuses_caller_supplied_headers() {
        let mut s = spec("https://x.example/h");
        s.headers
            .insert("Authorization".into(), "Bearer t".to_string());
        assert!(s.reject_persisted_headers(false).is_ok());
        let err = s
            .reject_persisted_headers(true)
            .expect_err("persistent history must refuse");
        assert!(err.contains("persistent run history"), "{err}");
        assert!(
            spec("https://x.example/h")
                .reject_persisted_headers(true)
                .is_ok()
        );
    }

    #[test]
    fn fires_on_respects_the_filter_and_terminality() {
        let mut s = spec("https://x.example/h");
        // Empty filter = every terminal status.
        assert!(s.fires_on(RunStatus::Completed));
        assert!(s.fires_on(RunStatus::Failed));
        assert!(s.fires_on(RunStatus::Cancelled));
        assert!(!s.fires_on(RunStatus::Running));
        assert!(!s.fires_on(RunStatus::Queued));

        s.on = vec![RunStatus::Failed];
        assert!(s.fires_on(RunStatus::Failed));
        assert!(!s.fires_on(RunStatus::Completed));
    }

    #[test]
    fn payload_carries_run_identity_and_merges_extra_fields() {
        let mut rec = RunRecord::queued(
            "run-7".into(),
            Some("orders".into()),
            BTreeMap::from([("env".to_string(), "prod".to_string())]),
            None,
            chrono::Utc::now(),
        );
        rec.status = RunStatus::Completed;
        rec.records_written = 42;
        rec.finished_at = Some(chrono::Utc::now());
        rec.elapsed_secs = Some(1.5);

        let mut s = spec("https://x.example/h");
        s.extra_fields
            .insert("job_id".into(), Value::String("abc".into()));

        let body = payload(&rec, &s);
        assert_eq!(body["event"], "run.completed");
        assert_eq!(body["run_id"], "run-7");
        assert_eq!(body["status"], "completed");
        assert_eq!(body["name"], "orders");
        assert_eq!(body["labels"]["env"], "prod");
        assert_eq!(body["records_written"], 42);
        assert_eq!(body["elapsed_secs"], 1.5);
        assert!(body["error"].is_null());
        assert_eq!(body["job_id"], "abc");
    }

    #[test]
    fn payload_emits_null_for_absent_optional_fields() {
        let rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, chrono::Utc::now());
        let body = payload(&rec, &spec("https://x.example/h"));
        for k in ["name", "started_at", "finished_at", "elapsed_secs", "error"] {
            assert!(body.get(k).is_some(), "{k} key must exist");
            assert!(body[k].is_null(), "{k} must be null");
        }
    }
}
