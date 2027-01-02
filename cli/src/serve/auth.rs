//! Bearer-token authentication + RBAC authorization for `/v1/*` (#205).
//! Constant-time comparison via `subtle`; the `Authorization` header is the only
//! accepted credential. The bearer token resolves (via
//! [`AuthMode::resolve`](crate::serve::config::AuthMode::resolve)) to an
//! [`AuthContext`](crate::serve::rbac::AuthContext), the request's matched route declares the required
//! [`Permission`](crate::serve::rbac::Permission), and a role that lacks it is
//! denied (`403`) with an audit record.

use crate::serve::audit;
use crate::serve::error::ServeError;
use crate::serve::rbac::{self, Role};
use crate::serve::state::ServerState;
use axum::extract::{ConnectInfo, MatchedPath, Request, State};
use axum::middleware::Next;
use axum::response::Response;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;

/// Failed attempts one source address may make in [`FAILURE_WINDOW`] before
/// its requests are refused (429) until the window ends.
pub const MAX_FAILURES: u32 = 20;
/// The window failed attempts are counted over.
pub const FAILURE_WINDOW: Duration = Duration::from_secs(60);
/// Source addresses tracked at once; expired windows are dropped first.
const MAX_TRACKED: usize = 10_000;
/// `auth.failed` audit records written per window across all addresses.
const MAX_AUDITS_PER_WINDOW: u32 = 60;
/// Window over which repeated denials of one (principal, action) are coalesced.
pub const DENIAL_WINDOW: Duration = Duration::from_secs(60);
/// (principal, action) pairs tracked at once.
const MAX_DENIAL_KEYS: usize = 10_000;
/// Denial audit rows written per window across all principals.
pub const MAX_DENIAL_AUDITS_PER_WINDOW: u32 = 120;
/// A token shorter than this draws a startup warning.
pub const MIN_TOKEN_LEN: usize = 16;

#[derive(Debug, Clone, Copy)]
struct Window {
    start: Instant,
    failures: u32,
}

impl Window {
    fn open(&self, now: Instant) -> bool {
        self.open_for(now, FAILURE_WINDOW)
    }

    fn open_for(&self, now: Instant, window: Duration) -> bool {
        now.duration_since(self.start) < window
    }
}

/// Failed bearer-token attempts per source address, counted over a fixed
/// window.
#[derive(Debug, Default)]
pub struct FailedAuth {
    by_source: Mutex<HashMap<String, Window>>,
    audits: Mutex<Option<Window>>,
    denials: Mutex<DenialBook>,
}

#[derive(Debug, Clone, Copy)]
struct DenialWindow {
    start: Instant,
    suppressed: u64,
}

#[derive(Debug, Default)]
struct DenialBook {
    by_key: HashMap<(String, String), DenialWindow>,
    /// The first few distinct targets (run ids) of the denials a window
    /// suppressed, so the next row says what was probed, not only how often.
    targets: HashMap<(String, String), Vec<String>>,
    written: Option<Window>,
}

/// Most suppressed targets one (principal, action) remembers per window.
const MAX_SUPPRESSED_TARGETS: usize = 16;

/// What recording one authenticated denial decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DenialAudit {
    /// Write an audit row; `suppressed_before` denials of the previous window
    /// were counted but not written, and the row says so.
    Write { suppressed_before: u64 },
    /// Counted into the open window; the next window's row reports it.
    Skip,
}

/// What recording one failed attempt decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Failure {
    /// The attempt is worth an audit record: the first of its window, or the
    /// one that reached the limit.
    pub audit: bool,
}

impl FailedAuth {
    /// Whether `source` is refused until its window ends.
    pub fn locked(&self, source: &str, now: Instant) -> bool {
        let map = self.by_source.lock().unwrap_or_else(|e| e.into_inner());
        map.get(source)
            .is_some_and(|w| w.open(now) && w.failures >= MAX_FAILURES)
    }

    /// Count a failed attempt from `source`.
    pub fn record(&self, source: &str, now: Instant) -> Failure {
        self.record_capped(source, now, MAX_TRACKED)
    }

    /// [`record`](Self::record) tracking at most `cap` addresses. When full,
    /// expired windows go first, then the oldest addresses that are not
    /// locked; a locked address is never dropped. When every tracked address
    /// is locked, a new one is not tracked (its attempts still fail).
    fn record_capped(&self, source: &str, now: Instant, cap: usize) -> Failure {
        let mut map = self.by_source.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() >= cap && !map.contains_key(source) {
            map.retain(|_, w| w.open(now));
            if map.len() >= cap {
                let mut unlocked: Vec<(Instant, String)> = map
                    .iter()
                    .filter(|(_, w)| w.failures < MAX_FAILURES)
                    .map(|(k, w)| (w.start, k.clone()))
                    .collect();
                unlocked.sort();
                let excess = map.len() + 1 - cap;
                let drop = excess.max(cap / 10).min(unlocked.len());
                for (_, k) in unlocked.into_iter().take(drop) {
                    map.remove(&k);
                }
            }
            if map.len() >= cap {
                return Failure { audit: false };
            }
        }
        let w = map.entry(source.to_string()).or_insert(Window {
            start: now,
            failures: 0,
        });
        if !w.open(now) {
            *w = Window {
                start: now,
                failures: 0,
            };
        }
        w.failures = w.failures.saturating_add(1);
        let notable = w.failures == 1 || w.failures == MAX_FAILURES;
        drop(map);
        Failure {
            audit: notable && self.audit_budget(now),
        }
    }

    /// Decide whether an authenticated denial of `action` for `principal`
    /// gets its own audit row. The first denial of a (principal, action) in a
    /// [`DENIAL_WINDOW`] is written; later ones are counted, and the row of
    /// the next window carries that count, so none is lost silently. A global
    /// budget of [`MAX_DENIAL_AUDITS_PER_WINDOW`] rows bounds distinct keys.
    pub fn record_denial(&self, principal: &str, action: &str, now: Instant) -> DenialAudit {
        self.record_denial_capped(principal, action, now, MAX_DENIAL_KEYS)
    }

    fn record_denial_capped(
        &self,
        principal: &str,
        action: &str,
        now: Instant,
        cap: usize,
    ) -> DenialAudit {
        let mut book = self.denials.lock().unwrap_or_else(|e| e.into_inner());
        let key = (principal.to_string(), action.to_string());
        let open = |w: &DenialWindow| now.duration_since(w.start) < DENIAL_WINDOW;
        if let Some(w) = book.by_key.get_mut(&key)
            && open(w)
        {
            w.suppressed = w.suppressed.saturating_add(1);
            return DenialAudit::Skip;
        }
        if book.by_key.len() >= cap && !book.by_key.contains_key(&key) {
            book.by_key.retain(|_, w| open(w));
            let DenialBook {
                by_key, targets, ..
            } = &mut *book;
            targets.retain(|k, _| by_key.contains_key(k));
            if book.by_key.len() >= cap {
                return DenialAudit::Skip;
            }
        }
        let carried = book.by_key.get(&key).map_or(0, |w| w.suppressed);
        let budget = match book.written.as_mut() {
            Some(w) if w.open_for(now, DENIAL_WINDOW) => w,
            _ => book.written.insert(Window {
                start: now,
                failures: 0,
            }),
        };
        if budget.failures >= MAX_DENIAL_AUDITS_PER_WINDOW {
            // Over the global budget: keep the count for this key's next row.
            book.by_key.insert(
                key,
                DenialWindow {
                    start: now,
                    suppressed: carried.saturating_add(1),
                },
            );
            return DenialAudit::Skip;
        }
        budget.failures += 1;
        book.by_key.insert(
            key,
            DenialWindow {
                start: now,
                suppressed: 0,
            },
        );
        DenialAudit::Write {
            suppressed_before: carried,
        }
    }

    /// Remember `target` of a denial that was not written, for the next row
    /// of this (principal, action). Bounded per key and only for keys that
    /// have a window, so it holds no more keys than the window book.
    pub fn note_suppressed_target(&self, principal: &str, action: &str, target: &str) {
        let mut book = self.denials.lock().unwrap_or_else(|e| e.into_inner());
        let key = (principal.to_string(), action.to_string());
        if !book.by_key.contains_key(&key) {
            return;
        }
        let list = book.targets.entry(key).or_default();
        if list.len() < MAX_SUPPRESSED_TARGETS && !list.iter().any(|t| t == target) {
            list.push(target.chars().take(128).collect());
        }
    }

    /// The suppressed targets noted for this key, cleared.
    pub fn take_suppressed_targets(&self, principal: &str, action: &str) -> Vec<String> {
        let mut book = self.denials.lock().unwrap_or_else(|e| e.into_inner());
        book.targets
            .remove(&(principal.to_string(), action.to_string()))
            .unwrap_or_default()
    }

    fn audit_budget(&self, now: Instant) -> bool {
        let mut slot = self.audits.lock().unwrap_or_else(|e| e.into_inner());
        let w = match slot.as_mut() {
            Some(w) if w.open(now) => w,
            _ => slot.insert(Window {
                start: now,
                failures: 0,
            }),
        };
        if w.failures >= MAX_AUDITS_PER_WINDOW {
            return false;
        }
        w.failures += 1;
        true
    }
}

/// The configured bearer tokens shorter than [`MIN_TOKEN_LEN`].
pub fn short_tokens(mode: &crate::serve::config::AuthMode) -> usize {
    use crate::serve::config::AuthMode;
    match mode {
        AuthMode::Token(t) => usize::from(t.len() < MIN_TOKEN_LEN),
        AuthMode::Rbac(cfg) => cfg.tokens().filter(|t| t.len() < MIN_TOKEN_LEN).count(),
        AuthMode::None => 0,
    }
}

/// Timing-safe byte-slice equality. Differing lengths return `false` after a
/// constant-time length check (subtle short-circuits unequal lengths — this
/// leaks only the token *length*, never its content); equal-length inputs are
/// compared byte-by-byte with no early exit on the first mismatch.
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.ct_eq(b).into()
}

/// Validate a raw `Authorization` header value against the expected token.
pub fn authorize_header(header: Option<&str>, expected: &str) -> Result<(), ServeError> {
    let value = header.ok_or(ServeError::Unauthorized)?;
    let token = bearer_value(value).ok_or(ServeError::Unauthorized)?;
    if constant_time_eq(token.as_bytes(), expected.as_bytes()) {
        Ok(())
    } else {
        Err(ServeError::Unauthorized)
    }
}

/// The token of an `Authorization` header value: the scheme name is matched
/// case-insensitively (RFC 9110 section 11.1), extra spaces before the token
/// are skipped, and an empty token is `None`.
pub(crate) fn bearer_value(header: &str) -> Option<&str> {
    let (scheme, rest) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = rest.trim_start_matches(' ');
    (!token.is_empty()).then_some(token)
}

/// Extract the raw bearer token from an `Authorization: Bearer <token>` header.
fn bearer_token(headers: &axum::http::HeaderMap) -> Option<&str> {
    bearer_value(
        headers
            .get(axum::http::header::AUTHORIZATION)?
            .to_str()
            .ok()?,
    )
}

/// Best-effort `run_id` from a `/v1/runs/{id}[/…]` path (for denial audit
/// attribution). `None` for non-run routes.
fn extract_run_id(path: &str) -> Option<String> {
    let rest = path.strip_prefix("/v1/runs/")?;
    let id = rest.split('/').next()?;
    (!id.is_empty()).then(|| id.to_string())
}

/// Audit an authenticated denial, coalesced per (principal, action) and
/// window (see [`FailedAuth::record_denial`]). The 403 does not depend on it.
async fn audit_denial(
    state: &ServerState,
    ctx: &rbac::AuthContext,
    action: &str,
    run_id: Option<String>,
) {
    match state
        .failed_auth()
        .record_denial(&ctx.principal, action, Instant::now())
    {
        DenialAudit::Write {
            suppressed_before: 0,
        } => audit::write(state, ctx, action, run_id, None, "denied").await,
        DenialAudit::Write { suppressed_before } => {
            let targets = state
                .failed_auth()
                .take_suppressed_targets(&ctx.principal, action);
            let detail = if targets.is_empty() {
                serde_json::json!({ "suppressed": suppressed_before })
            } else {
                serde_json::json!({ "suppressed": suppressed_before, "targets": targets })
            }
            .to_string();
            audit::write_detail(state, ctx, action, run_id, detail, "denied").await;
        }
        DenialAudit::Skip => {
            if let Some(target) = &run_id {
                state
                    .failed_auth()
                    .note_suppressed_target(&ctx.principal, action, target);
            }
            metrics::counter!("faucet_serve_audit_suppressed_total", "kind" => "denied")
                .increment(1);
        }
    }
}

/// Axum middleware enforcing bearer auth + RBAC on `/v1/*`. Under `--no-auth`
/// every request resolves to an implicit `anonymous` admin (all permitted), so
/// the authz path is uniform. CORS preflight (`OPTIONS`) is allowed through so
/// browsers (which omit `Authorization` on preflight) work behind a CORS policy.
///
/// On success the resolved [`AuthContext`](crate::serve::rbac::AuthContext) is
/// inserted into the request extensions for handlers (and the audit writer). A
/// principal whose role lacks the route's required permission gets a `403` and a
/// `denied` audit record.
pub async fn require_auth(
    State(state): State<ServerState>,
    mut req: Request,
    next: Next,
) -> Result<Response, ServeError> {
    if req.method() == axum::http::Method::OPTIONS {
        return Ok(next.run(req).await);
    }

    let bearer = bearer_token(req.headers());
    // Best-effort source IP (present when the server is served with connect-info;
    // absent when a handler is called directly in tests).
    let source_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|c| c.0.ip().to_string());
    let source = source_ip.as_deref().unwrap_or("unknown");
    let presented = bearer.is_some_and(|t| !t.is_empty());
    let Some(mut ctx) = state.auth_mode().resolve(bearer) else {
        if presented && state.failed_auth().locked(source, Instant::now()) {
            return Err(ServeError::TooManyRequests(
                "too many failed authentication attempts from this address; retry in a minute"
                    .into(),
            ));
        }
        if presented && state.failed_auth().record(source, Instant::now()).audit {
            tracing::warn!(source = %source, "a request presented an invalid bearer token");
            let who = rbac::AuthContext {
                principal: "unauthenticated".into(),
                role: Role::Viewer,
                source_ip: source_ip.clone(),
                tenant: None,
            };
            audit::write(&state, &who, "auth.failed", None, None, "denied").await;
        }
        return Err(ServeError::Unauthorized);
    };
    ctx.source_ip = source_ip;

    let method = req.method().clone();
    let matched = req
        .extensions()
        .get::<MatchedPath>()
        .map(|m| m.as_str().to_string());

    // A mapped route requires its permission; an unmapped `/v1` route is
    // admin-only (fail closed for any endpoint added without an explicit entry).
    let allowed = match matched.as_deref() {
        Some(mp) => match rbac::required_permission(&method, mp) {
            Some(perm) => ctx.role.grants(perm),
            None => ctx.role == Role::Admin,
        },
        None => ctx.role == Role::Admin,
    };

    // A tenant-scoped principal (#709) reaches only its own tenant's routes
    // and the tenant-filtered reads; another tenant's route is a 404.
    if allowed && let Some(scoped) = ctx.tenant.clone() {
        match matched
            .as_deref()
            .map(|mp| rbac::tenant_scope_decision(&method, mp, req.uri().path(), &scoped))
        {
            Some(rbac::TenantScopeDecision::Allow) => {}
            Some(rbac::TenantScopeDecision::NotFound) => return Err(ServeError::NotFound),
            Some(rbac::TenantScopeDecision::Deny) | None => {
                let action = matched
                    .as_deref()
                    .map(|mp| rbac::audit_action(&method, mp))
                    .unwrap_or("unknown");
                audit_denial(&state, &ctx, action, None).await;
                return Err(ServeError::Forbidden(format!(
                    "principal '{}' is confined to tenant '{scoped}' and may not perform \
                     this action",
                    ctx.principal
                )));
            }
        }
    }

    if !allowed {
        let action = matched
            .as_deref()
            .map(|mp| rbac::audit_action(&method, mp))
            .unwrap_or("unknown");
        let run_id = extract_run_id(req.uri().path());
        tracing::warn!(
            principal = %ctx.principal, role = ctx.role.as_str(), action,
            "RBAC denied a control-plane action"
        );
        audit_denial(&state, &ctx, action, run_id).await;
        return Err(ServeError::Forbidden(format!(
            "principal '{}' (role {}) is not permitted to perform this action",
            ctx.principal,
            ctx.role.as_str()
        )));
    }

    req.extensions_mut().insert(ctx);
    Ok(next.run(req).await)
}

#[cfg(test)]
mod tests {
    #[test]
    fn bearer_scheme_is_case_insensitive() {
        use super::bearer_value;
        assert_eq!(bearer_value("Bearer abc"), Some("abc"));
        assert_eq!(bearer_value("bearer abc"), Some("abc"));
        assert_eq!(bearer_value("BEARER   abc"), Some("abc"));
        assert_eq!(bearer_value("Bearer "), None);
        assert_eq!(bearer_value("Basic abc"), None);
        assert_eq!(bearer_value("Bearer"), None);
        assert!(super::authorize_header(Some("bearer t0k"), "t0k").is_ok());
        assert!(super::authorize_header(Some("bearer nope"), "t0k").is_err());
    }

    use super::*;

    /// A principal probing many run ids in one window leaves the first ones
    /// behind for the next row, bounded (E-S-10).
    #[test]
    fn suppressed_denials_remember_a_bounded_set_of_distinct_targets() {
        let f = FailedAuth::default();
        let t0 = Instant::now();
        // No window yet: nothing is remembered.
        f.note_suppressed_target("v", "run.cancel", "early");
        assert!(f.take_suppressed_targets("v", "run.cancel").is_empty());
        assert!(matches!(
            f.record_denial("v", "run.cancel", t0),
            DenialAudit::Write { .. }
        ));
        for i in 0..40 {
            assert_eq!(f.record_denial("v", "run.cancel", t0), DenialAudit::Skip);
            f.note_suppressed_target("v", "run.cancel", &format!("run-{}", i % 20));
        }
        let targets = f.take_suppressed_targets("v", "run.cancel");
        assert_eq!(targets.len(), MAX_SUPPRESSED_TARGETS);
        assert_eq!(targets[0], "run-0");
        assert!(f.take_suppressed_targets("v", "run.cancel").is_empty());
    }

    #[test]
    fn repeated_denials_are_coalesced_and_the_next_window_reports_the_count() {
        let f = FailedAuth::default();
        let t0 = Instant::now();
        assert_eq!(
            f.record_denial("v", "run.submit", t0),
            DenialAudit::Write {
                suppressed_before: 0
            }
        );
        for _ in 0..499 {
            assert_eq!(f.record_denial("v", "run.submit", t0), DenialAudit::Skip);
        }
        // Another action or principal is its own key.
        assert!(matches!(
            f.record_denial("v", "run.cancel", t0),
            DenialAudit::Write { .. }
        ));
        assert!(matches!(
            f.record_denial("w", "run.submit", t0),
            DenialAudit::Write { .. }
        ));
        assert_eq!(
            f.record_denial("v", "run.submit", t0 + DENIAL_WINDOW),
            DenialAudit::Write {
                suppressed_before: 499
            }
        );
    }

    #[test]
    fn distinct_denial_keys_are_bounded_by_a_write_budget_and_a_map_cap() {
        let f = FailedAuth::default();
        let t0 = Instant::now();
        let mut written = 0;
        for i in 0..(MAX_DENIAL_AUDITS_PER_WINDOW + 50) {
            if matches!(
                f.record_denial(&format!("p{i}"), "a", t0),
                DenialAudit::Write { .. }
            ) {
                written += 1;
            }
        }
        assert_eq!(written, MAX_DENIAL_AUDITS_PER_WINDOW);
        // A key refused by the budget reports its count in the next window.
        assert_eq!(
            f.record_denial(
                &format!("p{}", MAX_DENIAL_AUDITS_PER_WINDOW),
                "a",
                t0 + DENIAL_WINDOW
            ),
            DenialAudit::Write {
                suppressed_before: 1
            }
        );
        // The map is capped: a full, all-open book tracks no new key.
        let g = FailedAuth::default();
        assert!(matches!(
            g.record_denial_capped("a", "x", t0, 1),
            DenialAudit::Write { .. }
        ));
        assert_eq!(g.record_denial_capped("b", "x", t0, 1), DenialAudit::Skip);
    }

    #[test]
    fn failed_attempts_lock_a_source_for_the_window() {
        let f = FailedAuth::default();
        let t0 = Instant::now();
        assert!(
            f.record("10.0.0.1", t0).audit,
            "the first failure is audited"
        );
        for _ in 1..MAX_FAILURES - 1 {
            assert!(!f.record("10.0.0.1", t0).audit);
        }
        assert!(!f.locked("10.0.0.1", t0));
        assert!(
            f.record("10.0.0.1", t0).audit,
            "reaching the limit is audited"
        );
        assert!(f.locked("10.0.0.1", t0));
        assert!(!f.locked("10.0.0.2", t0), "other sources are unaffected");
        let later = t0 + FAILURE_WINDOW;
        assert!(!f.locked("10.0.0.1", later));
        assert!(
            f.record("10.0.0.1", later).audit,
            "a new window starts over"
        );
    }

    #[test]
    fn a_full_tracker_keeps_locked_addresses() {
        let f = FailedAuth::default();
        let t0 = Instant::now();
        for _ in 0..MAX_FAILURES {
            f.record_capped("10.0.0.1", t0, 3);
        }
        assert!(f.locked("10.0.0.1", t0));
        f.record_capped("10.0.0.2", t0, 3);
        f.record_capped("10.0.0.3", t0 + Duration::from_secs(1), 3);
        f.record_capped("10.0.0.4", t0 + Duration::from_secs(2), 3);
        assert!(f.locked("10.0.0.1", t0), "a locked address is kept");
        let map = f.by_source.lock().unwrap();
        assert!(
            !map.contains_key("10.0.0.2"),
            "the oldest unlocked one goes"
        );
        assert!(map.contains_key("10.0.0.3") && map.contains_key("10.0.0.4"));
        drop(map);

        let full = FailedAuth::default();
        for a in ["10.1.0.1", "10.1.0.2"] {
            for _ in 0..MAX_FAILURES {
                full.record_capped(a, t0, 2);
            }
        }
        assert_eq!(
            full.record_capped("10.1.0.3", t0, 2),
            Failure { audit: false }
        );
        assert!(full.locked("10.1.0.1", t0) && full.locked("10.1.0.2", t0));
        assert!(!full.by_source.lock().unwrap().contains_key("10.1.0.3"));
        let later = t0 + FAILURE_WINDOW;
        assert!(full.record_capped("10.1.0.3", later, 2).audit);
    }

    #[test]
    fn failure_audits_are_bounded_across_sources() {
        let f = FailedAuth::default();
        let t0 = Instant::now();
        let audited = (0..MAX_AUDITS_PER_WINDOW + 10)
            .filter(|i| f.record(&format!("10.1.0.{i}"), t0).audit)
            .count();
        assert_eq!(audited as u32, MAX_AUDITS_PER_WINDOW);
        assert!(f.record("10.9.9.9", t0 + FAILURE_WINDOW).audit);
    }

    #[test]
    fn short_tokens_are_counted() {
        use crate::serve::config::AuthMode;
        assert_eq!(short_tokens(&AuthMode::Token("short".into())), 1);
        assert_eq!(short_tokens(&AuthMode::Token("x".repeat(MIN_TOKEN_LEN))), 0);
        assert_eq!(short_tokens(&AuthMode::None), 0);
    }

    #[test]
    fn constant_time_eq_matches_only_identical() {
        assert!(constant_time_eq(b"abc123", b"abc123"));
        assert!(!constant_time_eq(b"abc123", b"abc124"));
        assert!(!constant_time_eq(b"abc", b"abc123")); // length differs
    }

    #[test]
    fn authorize_accepts_correct_bearer() {
        assert!(authorize_header(Some("Bearer s3cret"), "s3cret").is_ok());
    }

    #[test]
    fn authorize_rejects_wrong_or_missing() {
        assert!(authorize_header(Some("Bearer nope"), "s3cret").is_err());
        assert!(authorize_header(None, "s3cret").is_err());
        assert!(authorize_header(Some("s3cret"), "s3cret").is_err()); // no "Bearer " prefix
        assert!(authorize_header(Some("Basic s3cret"), "s3cret").is_err());
    }
}
