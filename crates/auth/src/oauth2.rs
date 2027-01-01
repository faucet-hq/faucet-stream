//! OAuth2 providers: `client_credentials` and `refresh_token` (with rotation).
//!
//! Both hold a single [`Mutex`]-guarded cache and perform the token-endpoint
//! call **with the lock held**, so concurrent callers during a refresh await the
//! one in-flight fetch (single-flight). The refresh provider captures a rotated
//! `refresh_token` from each response in place, so a single active access token
//! plus a rotating refresh token can be shared across many connectors without
//! racing.

use crate::flight::Flight;
use async_trait::async_trait;
use faucet_core::http::Client;
use faucet_core::{AuthProvider, Credential, FaucetError, StateStore};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::expiry_instant;

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default, deserialize_with = "crate::lenient_seconds")]
    expires_in: Option<u64>,
    #[serde(default)]
    refresh_token: Option<String>,
    #[allow(dead_code)]
    #[serde(default)]
    token_type: Option<String>,
}

#[derive(Default)]
struct CachedToken {
    access_token: Option<String>,
    expires_at: Option<Instant>,
}

impl CachedToken {
    fn valid(&self) -> Option<&str> {
        match (&self.access_token, self.expires_at) {
            (Some(tok), Some(exp)) if Instant::now() < exp => Some(tok),
            (Some(tok), None) => Some(tok),
            _ => None,
        }
    }
}

/// OAuth2 `client_credentials` grant provider.
pub struct OAuth2ClientCredentialsProvider {
    http: Client,
    token_url: String,
    client_id: String,
    client_secret: String,
    scopes: Vec<String>,
    expiry_ratio: f64,
    state: Mutex<CachedToken>,
    flight: Flight,
}

// Hand-written so `{:?}` (the trait requires `AuthProvider: Debug`, and providers
// are shared as `Arc<dyn AuthProvider>`) never prints the `client_secret` or the
// cached access token in `state`.
impl std::fmt::Debug for OAuth2ClientCredentialsProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuth2ClientCredentialsProvider")
            .field("token_url", &self.token_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &"***")
            .field("scopes", &self.scopes)
            .field("expiry_ratio", &self.expiry_ratio)
            .finish_non_exhaustive()
    }
}

impl OAuth2ClientCredentialsProvider {
    /// Build from a config object with `token_url`, `client_id`,
    /// `client_secret`, optional `scopes` and `expiry_ratio`.
    pub fn from_config(config: &Value) -> Result<Self, FaucetError> {
        Ok(Self {
            http: crate::auth_http_client(),
            token_url: required_str(config, "token_url")?,
            client_id: required_str(config, "client_id")?,
            client_secret: required_str(config, "client_secret")?,
            scopes: string_array(config, "scopes"),
            expiry_ratio: crate::parse_expiry_ratio(config)?,
            state: Mutex::new(CachedToken::default()),
            flight: Flight::default(),
        })
    }

    async fn fetch(&self) -> Result<TokenResponse, FaucetError> {
        let scope = self.scopes.join(" ");
        let reply =
            crate::retry::send_token_request(&self.http, crate::retry::Grant::Idempotent, || {
                let mut form = vec![
                    ("grant_type", "client_credentials"),
                    ("client_id", self.client_id.as_str()),
                    ("client_secret", self.client_secret.as_str()),
                ];
                // Some IdPs reject an empty `scope=`: send it only when set.
                if !scope.is_empty() {
                    form.push(("scope", scope.as_str()));
                }
                Ok(self.http.post(&self.token_url).form(&form))
            })
            .await?;
        parse_token_response(&reply)
    }
}

#[async_trait]
impl AuthProvider for OAuth2ClientCredentialsProvider {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        let ticket = self.flight.ticket();
        let mut state = self.state.lock().await;
        if let Some(tok) = state.valid() {
            return Ok(Credential::Bearer(tok.to_string()));
        }
        if let Some(e) = self.flight.failed_since(&ticket, "oauth2") {
            return Err(e);
        }
        let body = self.flight.run(self.fetch()).await?;
        state.access_token = Some(body.access_token.clone());
        state.expires_at = expiry_instant(body.expires_in, self.expiry_ratio);
        Ok(Credential::Bearer(body.access_token))
    }

    async fn invalidate(&self, stale: &Credential) -> Result<Credential, FaucetError> {
        let ticket = self.flight.ticket();
        let mut state = self.state.lock().await;
        // CAS: only refresh if the cache still holds the stale token.
        if let (Some(cur), Credential::Bearer(stale_tok)) = (state.valid(), stale)
            && cur != stale_tok
        {
            return Ok(Credential::Bearer(cur.to_string()));
        }
        if let Some(e) = self.flight.failed_since(&ticket, "oauth2") {
            return Err(e);
        }
        let body = self.flight.run(self.fetch()).await?;
        state.access_token = Some(body.access_token.clone());
        state.expires_at = expiry_instant(body.expires_in, self.expiry_ratio);
        Ok(Credential::Bearer(body.access_token))
    }

    fn provider_name(&self) -> &'static str {
        "oauth2"
    }
}

#[derive(Default)]
struct RefreshState {
    access_token: Option<String>,
    expires_at: Option<Instant>,
    refresh_token: String,
    /// Whether the durable store has been consulted for a previously-rotated
    /// refresh token. Read lazily on first use so a persisted token overrides
    /// the config seed (a rotating provider's seed is stale after run 1).
    loaded: bool,
    /// Set when the last rotated refresh token could not be written to the
    /// durable store: the in-memory token is then the only copy of the live
    /// grant and the (older, revoked) stored entry must not overwrite it.
    unpersisted: Option<Unpersisted>,
}

/// What the store held when a write of the rotated refresh token failed.
enum Unpersisted {
    /// The store could not be read before the refresh, so there is no base to
    /// compare against; memory stays authoritative until a write succeeds.
    Unknown,
    /// The entry (or its absence) the failed write would have replaced. A
    /// different entry later means another holder wrote a newer token.
    Base(Option<Value>),
}

/// OAuth2 `refresh_token` grant provider with refresh-token rotation capture.
///
/// When a durable [`StateStore`] is attached (via `persist:` config, #499), the
/// rotated `refresh_token` is written back after every refresh and re-read on
/// startup — so a *second* scheduled run authenticates with the current token
/// instead of the now-invalidated config seed.
struct RefreshCore {
    http: Client,
    token_url: String,
    client_id: String,
    client_secret: String,
    expiry_ratio: f64,
    /// Optional `scope` sent on the refresh grant. Some IdPs
    /// require it on refresh — e.g. `https://api.example.com/.default
    /// offline_access`. `None` omits the parameter entirely (RFC 6749 §6 allows
    /// omitting `scope` on refresh to keep the original grant's scope).
    scope: Option<String>,
    /// Durable store for the rotated refresh token (`None` = in-memory only).
    store: Option<Arc<dyn StateStore>>,
    /// Key the rotated refresh token is stored under; stable across runs.
    store_key: String,
    /// Fingerprint of the configured seed refresh token: the grant a persisted
    /// token must belong to.
    seed: String,
    /// The pre-#789 default key (`token_url` + `client_id` only), checked once
    /// when the default key holds nothing so the upgrade path can be named.
    legacy_key: Option<String>,
    state: Arc<Mutex<RefreshState>>,
    flight: Flight,
}

/// A refresh-token grant: the access token is obtained by presenting a
/// (rotating) refresh token. The rotation step (grant request and store write)
/// runs to completion on its own task, so a caller that is dropped (a
/// cancelled run) cannot lose the rotated token the IdP already issued.
pub struct OAuth2RefreshProvider {
    core: Arc<RefreshCore>,
}

// Hand-written so `{:?}` never prints the `client_secret` or the `refresh_token`
// / cached access token held in `state`.
impl std::fmt::Debug for RefreshCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuth2RefreshProvider")
            .field("token_url", &self.token_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &"***")
            .field("scope", &self.scope)
            .field("expiry_ratio", &self.expiry_ratio)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for OAuth2RefreshProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.core.fmt(f)
    }
}

impl OAuth2RefreshProvider {
    /// Build from a config object with `token_url`, `client_id`,
    /// `client_secret`, `refresh_token`, and optional `scope` / `expiry_ratio` /
    /// `persist`.
    pub fn from_config(config: &Value) -> Result<Self, FaucetError> {
        Ok(Self {
            core: Arc::new(RefreshCore::from_config(config)?),
        })
    }

    /// Attach a durable store for the rotated refresh token (used by tests and
    /// library callers that supply their own [`StateStore`]). `key` must be
    /// stable across runs for the same logical provider.
    pub fn with_store(mut self, store: Arc<dyn StateStore>, key: impl Into<String>) -> Self {
        if let Some(core) = Arc::get_mut(&mut self.core) {
            core.store = Some(store);
            core.store_key = key.into();
            core.legacy_key = None;
        }
        self
    }

    /// The pre-#789 shared persist key, when an entry exists under it that this
    /// provider does not adopt (see the provider's persist notes).
    pub async fn unadopted_legacy_key(&self) -> Option<String> {
        self.core.unadopted_legacy_key().await
    }
}

impl RefreshCore {
    /// Build from a config object with `token_url`, `client_id`,
    /// `client_secret`, `refresh_token`, and optional `scope` / `expiry_ratio` /
    /// `persist`.
    fn from_config(config: &Value) -> Result<Self, FaucetError> {
        let refresh_token = required_str(config, "refresh_token")?;
        let token_url = required_str(config, "token_url")?;
        let client_id = required_str(config, "client_id")?;
        let seed = seed_fingerprint(&refresh_token);
        let (store, store_key, legacy_key) = parse_persist(config, &token_url, &client_id, &seed)?;
        Ok(Self {
            http: crate::auth_http_client(),
            token_url,
            client_id,
            client_secret: required_str(config, "client_secret")?,
            expiry_ratio: crate::parse_expiry_ratio(config)?,
            scope: optional_str(config, "scope"),
            store,
            store_key,
            seed,
            legacy_key,
            flight: Flight::default(),
            state: Arc::new(Mutex::new(RefreshState {
                refresh_token,
                ..Default::default()
            })),
        })
    }

    /// The pre-#789 shared persist key, when this provider uses the default key,
    /// nothing is stored under that key yet, and an entry exists under the old
    /// one (#862 M-077). Such an entry is never adopted — it may belong to
    /// another grant of the same app — so a deployment that relied on it must
    /// set `persist.key` to this value. `None` when nothing needs doing or the
    /// store cannot be read.
    pub async fn unadopted_legacy_key(&self) -> Option<String> {
        let (store, legacy) = (self.store.as_ref()?, self.legacy_key.as_ref()?);
        if !matches!(store.get(&self.store_key).await, Ok(None)) {
            return None;
        }
        matches!(store.get(legacy).await, Ok(Some(_))).then(|| legacy.clone())
    }

    /// Re-read the persisted refresh token before a refresh (#789 SERVE-16):
    /// another holder of this grant — an overlapping run, another instance —
    /// may have rotated it since this provider last looked. Returns what the
    /// store held, which the rotated token is compare-and-set against. A store
    /// read failure is logged and the in-memory token is used.
    async fn reload(&self, state: &mut RefreshState) -> Observed {
        let Some(store) = &self.store else {
            return Observed::Unknown;
        };
        let first = !state.loaded;
        state.loaded = true;
        match store.get(&self.store_key).await {
            Ok(Some(v)) => {
                match persisted_token(&v, &self.seed) {
                    PersistedToken::Usable(tok) => {
                        if tok != state.refresh_token {
                            let keep_memory = match &state.unpersisted {
                                None => false,
                                Some(Unpersisted::Unknown) => true,
                                Some(Unpersisted::Base(base)) => base.as_ref() == Some(&v),
                            };
                            if keep_memory {
                                tracing::warn!(
                                    key = %self.store_key,
                                    "oauth2_refresh: the persisted refresh token is older than \
                                     the one in memory (its write failed); keeping the one in \
                                     memory"
                                );
                            } else {
                                state.refresh_token = tok;
                                state.unpersisted = None;
                                tracing::debug!("oauth2_refresh: loaded persisted refresh token");
                            }
                        }
                    }
                    PersistedToken::OtherGrant if first => tracing::warn!(
                        key = %self.store_key,
                        "oauth2_refresh: the persisted refresh token belongs to a different grant \
                         than the configured refresh_token; ignoring it and using the config seed"
                    ),
                    _ => {}
                }
                Observed::Stored(Some(v))
            }
            Ok(None) => {
                if first
                    && let Some(legacy) = &self.legacy_key
                    && matches!(store.get(legacy).await, Ok(Some(_)))
                {
                    tracing::warn!(
                        legacy_key = %legacy,
                        "oauth2_refresh: a refresh token persisted under the pre-#789 shared key \
                         exists but is not adopted, since that key could hold another grant's \
                         token. If this provider is the only grant for its app, set \
                         `persist.key: {legacy}` to keep using it"
                    );
                }
                Observed::Stored(None)
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "oauth2_refresh: could not read persisted refresh token; using the one in memory"
                );
                Observed::Unknown
            }
        }
    }

    /// Persist the current refresh token, compare-and-set against what the
    /// store held before the refresh. When another holder rotated the grant
    /// in the meantime its token is left in place (both are valid: the token
    /// endpoint accepted both refreshes). A failure is an error: the server
    /// has already rotated the old token away, so a run that carried on would
    /// leave the next run holding a revoked token and needing a re-consent.
    async fn persist(&self, state: &RefreshState, observed: &Observed) -> Result<(), FaucetError> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        let value = serde_json::json!({ "refresh_token": state.refresh_token, "seed": self.seed });
        let written = match observed {
            Observed::Stored(expected) => {
                store
                    .compare_and_put(&self.store_key, expected.as_ref(), &value)
                    .await
            }
            Observed::Unknown => store.put(&self.store_key, &value).await.map(|()| true),
        };
        match written {
            Ok(true) => Ok(()),
            Ok(false) => {
                tracing::info!(
                    key = %self.store_key,
                    "oauth2_refresh: another holder of this grant stored a newer refresh token \
                     first; keeping it"
                );
                Ok(())
            }
            Err(e) => Err(FaucetError::Auth(format!(
                "oauth2_refresh: could not persist the rotated refresh token ({e}); the \
                 previous token is already revoked, so stopping rather than leaving the next \
                 run without a usable token"
            ))),
        }
    }

    /// Refresh with the newest stored refresh token. When the token endpoint
    /// rejects the grant and the store now holds a different token (another
    /// holder rotated it mid-flight), retry once with that one before
    /// reporting the grant as gone.
    async fn refresh(&self, state: &mut RefreshState) -> Result<String, FaucetError> {
        let observed = self.reload(state).await;
        match self.exchange(state, &observed).await {
            Err(e) if crate::is_rejected_grant(&e) && self.store.is_some() => {
                let used = state.refresh_token.clone();
                let observed = self.reload(state).await;
                if state.refresh_token == used {
                    return Err(e);
                }
                self.exchange(state, &observed).await
            }
            other => other,
        }
    }

    /// One `refresh_token` grant with the current token; captures rotation.
    async fn exchange(
        &self,
        state: &mut RefreshState,
        observed: &Observed,
    ) -> Result<String, FaucetError> {
        let mut form: Vec<(&str, &str)> = vec![
            ("grant_type", "refresh_token"),
            ("refresh_token", &state.refresh_token),
            ("client_id", &self.client_id),
            ("client_secret", &self.client_secret),
        ];
        // Only send `scope` when configured — RFC 6749 §6 lets a refresh omit it
        // to inherit the original grant's scope, and some IdPs reject an empty one.
        if let Some(scope) = &self.scope {
            form.push(("scope", scope));
        }
        let reply =
            crate::retry::send_token_request(&self.http, crate::retry::Grant::Rotating, || {
                Ok(self.http.post(&self.token_url).form(&form))
            })
            .await
            .map_err(|e| {
                if crate::retry::may_have_reached(&e) {
                    FaucetError::Auth(format!(
                        "oauth2_refresh: the refresh request failed after it may have reached the \
                     token endpoint ({e}); it is not resent, because the endpoint may already \
                     have rotated the refresh token. If the next refresh is rejected, reconnect \
                     the grant"
                    ))
                } else {
                    e
                }
            })?;
        let body = match parse_token_response(&reply) {
            Ok(body) => body,
            Err(e) => {
                // A reply the IdP accepted may carry a rotated refresh token
                // even when its access token is unreadable: the old token is
                // already revoked, so adopt the new one before failing.
                if reply.is_success()
                    && let Some(rotated) = rotated_refresh_token(&reply.body)
                    && let Err(persist_err) = self.adopt_rotation(state, observed, rotated).await
                {
                    tracing::warn!(error = %persist_err, "oauth2_refresh: rotation not persisted");
                }
                return Err(e);
            }
        };
        state.access_token = Some(body.access_token.clone());
        state.expires_at = expiry_instant(body.expires_in, self.expiry_ratio);
        if let Some(rotated) = body.refresh_token
            && let Err(e) = self.adopt_rotation(state, observed, rotated).await
        {
            state.access_token = None;
            return Err(e);
        }
        Ok(body.access_token)
    }

    /// Capture a rotated refresh token centrally and persist it. A failed
    /// write is remembered so the stale stored entry cannot replace it on the
    /// next reload.
    async fn adopt_rotation(
        &self,
        state: &mut RefreshState,
        observed: &Observed,
        rotated: String,
    ) -> Result<(), FaucetError> {
        state.refresh_token = rotated;
        match self.persist(state, observed).await {
            Ok(()) => {
                state.unpersisted = None;
                Ok(())
            }
            Err(e) => {
                state.unpersisted = Some(match observed {
                    Observed::Unknown => Unpersisted::Unknown,
                    Observed::Stored(base) => Unpersisted::Base(base.clone()),
                });
                Err(e)
            }
        }
    }
}

/// The `refresh_token` of a token reply, read on its own so it survives a
/// reply whose other fields do not parse.
fn rotated_refresh_token(body: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let token = value.get("refresh_token")?.as_str()?;
    (!token.is_empty()).then(|| token.to_string())
}

/// What the durable store held when a refresh started.
enum Observed {
    /// No store, or it could not be read: write unconditionally.
    Unknown,
    /// The entry (or its absence) the rotated token replaces.
    Stored(Option<Value>),
}

/// `(store, key, legacy_key)` of a `persist:` block.
type PersistSlot = (Option<Arc<dyn StateStore>>, String, Option<String>);

/// Parse the optional `persist:` block. Returns `(store, key, legacy_key)`. When
/// absent, the provider keeps rotation in memory only (`store = None`). When
/// present, `path` is the state-store root directory (file-backed via
/// [`FileStateStore`]) and the key defaults to a stable hash of `token_url`,
/// `client_id` **and the seed refresh token** — the grant — so two grants of one
/// app (one app connected to two accounts) never share a slot. `legacy_key` is
/// the pre-#789 default (app only), reported but never adopted.
fn parse_persist(
    config: &Value,
    token_url: &str,
    client_id: &str,
    seed: &str,
) -> Result<PersistSlot, FaucetError> {
    let default_key = format!(
        "oauth2_refresh_{:016x}",
        fnv1a_64(&format!("{token_url}\u{0}{client_id}\u{0}{seed}"))
    );
    let legacy_key = format!(
        "oauth2_refresh_{:016x}",
        fnv1a_64(&format!("{token_url}\u{0}{client_id}"))
    );
    let Some(persist) = config.get("persist").filter(|v| !v.is_null()) else {
        return Ok((None, default_key, None));
    };
    let path = persist
        .get("path")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            FaucetError::Config(
                "oauth2_refresh: `persist` requires a non-empty `path` (the state-store directory)"
                    .into(),
            )
        })?;
    let explicit = persist
        .get("key")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let store: Arc<dyn StateStore> = Arc::new(crate::private_store::PrivateFileStore::new(path));
    Ok(match explicit {
        Some(key) => (Some(store), key, None),
        None => (Some(store), default_key, Some(legacy_key)),
    })
}

/// Fingerprint of a refresh token that identifies its grant without storing it.
fn seed_fingerprint(refresh_token: &str) -> String {
    format!("{:016x}", fnv1a_64(refresh_token))
}

#[derive(Debug, PartialEq, Eq)]
enum PersistedToken {
    /// A token this grant may use.
    Usable(String),
    /// A token recorded for a different seed refresh token.
    OtherGrant,
    /// Nothing usable stored.
    Empty,
}

/// Decide whether a persisted entry belongs to the grant whose seed fingerprint
/// is `seed`. An entry without a recorded seed predates #789; it is accepted,
/// since it can only sit under a key chosen for this grant.
fn persisted_token(entry: &Value, seed: &str) -> PersistedToken {
    let Some(tok) = entry
        .get("refresh_token")
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
    else {
        return PersistedToken::Empty;
    };
    match entry.get("seed").and_then(Value::as_str) {
        Some(recorded) if recorded != seed => PersistedToken::OtherGrant,
        _ => PersistedToken::Usable(tok.to_string()),
    }
}

/// FNV-1a 64-bit — a tiny, dependency-free, cross-version-stable hash for the
/// default persist key (unlike `DefaultHasher`, whose value is not contractually
/// stable across std releases).
pub(crate) fn fnv1a_64(s: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Refreshes running detached from their callers (see [`wait_for_refreshes`]).
static IN_FLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static DRAINED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Counts one detached refresh while it lives.
struct InFlight;

impl InFlight {
    fn new() -> Self {
        IN_FLIGHT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        InFlight
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) == 1 {
            DRAINED.notify_waiters();
        }
    }
}

/// Wait until every refresh-token rotation running in the background has
/// finished (its rotated token is stored), or `timeout` passes. Returns whether
/// none is left. A process that cancels a run and then exits calls this so a
/// rotation the IdP already issued is not lost.
pub async fn wait_for_refreshes(timeout: std::time::Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        let notified = DRAINED.notified();
        if IN_FLIGHT.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            return true;
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return IN_FLIGHT.load(std::sync::atomic::Ordering::SeqCst) == 0;
        }
    }
}

impl OAuth2RefreshProvider {
    /// Run the rotation on its own task, holding the provider lock until the
    /// grant and its store write finish even if the caller is dropped: the IdP
    /// revokes the old refresh token as it issues the new one, so the new one
    /// must not be lost with the caller's future.
    async fn refresh_detached(
        &self,
        guard: tokio::sync::OwnedMutexGuard<RefreshState>,
    ) -> Result<Credential, FaucetError> {
        use tracing::Instrument as _;
        let core = self.core.clone();
        let inflight = InFlight::new();
        let task = tokio::spawn(
            faucet_core::http::inherit_reference_policy(async move {
                let _inflight = inflight;
                let mut guard = guard;
                core.flight.run(core.refresh(&mut guard)).await
            })
            .instrument(tracing::Span::current()),
        );
        let token = task.await.map_err(|e| {
            FaucetError::Auth(format!(
                "oauth2_refresh: the refresh task ended abnormally: {e}"
            ))
        })??;
        Ok(Credential::Bearer(token))
    }
}

#[async_trait]
impl AuthProvider for OAuth2RefreshProvider {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        let ticket = self.core.flight.ticket();
        let guard = self.core.state.clone().lock_owned().await;
        // A token without `expires_in` (optional in RFC 6749 §5.1) is reused
        // until a 401 invalidates it, like every other provider.
        match (&guard.access_token, guard.expires_at) {
            (Some(tok), Some(exp)) if Instant::now() < exp => {
                return Ok(Credential::Bearer(tok.clone()));
            }
            (Some(tok), None) => return Ok(Credential::Bearer(tok.clone())),
            _ => {}
        }
        if let Some(e) = self.core.flight.failed_since(&ticket, "oauth2_refresh") {
            return Err(e);
        }
        self.refresh_detached(guard).await
    }

    async fn invalidate(&self, stale: &Credential) -> Result<Credential, FaucetError> {
        let ticket = self.core.flight.ticket();
        let guard = self.core.state.clone().lock_owned().await;
        // CAS: another connector may have already refreshed; if the cached token
        // no longer equals the stale one, hand back the fresh token.
        if let (Some(cur), Credential::Bearer(stale_tok)) = (&guard.access_token, stale)
            && cur != stale_tok
        {
            return Ok(Credential::Bearer(cur.clone()));
        }
        if let Some(e) = self.core.flight.failed_since(&ticket, "oauth2_refresh") {
            return Err(e);
        }
        self.refresh_detached(guard).await
    }

    fn provider_name(&self) -> &'static str {
        "oauth2_refresh"
    }
}

fn required_str(config: &Value, key: &str) -> Result<String, FaucetError> {
    config
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| FaucetError::Config(format!("oauth2 auth provider: missing `{key}`")))
}

/// Read an optional non-empty string field; `None` when absent, null, or empty.
fn optional_str(config: &Value, key: &str) -> Option<String> {
    config
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn string_array(config: &Value, key: &str) -> Vec<String> {
    config
        .get(key)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn parse_token_response(reply: &crate::retry::TokenReply) -> Result<TokenResponse, FaucetError> {
    if !reply.is_success() {
        return Err(FaucetError::Auth(
            reply.failure_text("OAuth2 token request failed"),
        ));
    }
    serde_json::from_slice(&reply.body).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, Respond, ResponseTemplate};

    struct CountingToken {
        hits: Arc<AtomicUsize>,
        token_prefix: &'static str,
    }
    impl Respond for CountingToken {
        fn respond(&self, _: &wiremock::Request) -> ResponseTemplate {
            let n = self.hits.fetch_add(1, Ordering::SeqCst) + 1;
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": format!("{}{n}", self.token_prefix),
                "expires_in": 3600,
                "refresh_token": format!("rt{n}"),
            }))
        }
    }

    #[tokio::test]
    async fn refresh_provider_single_flight_one_fetch_for_concurrent_calls() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        Mock::given(method("POST"))
            .respond_with(CountingToken {
                hits: hits.clone(),
                token_prefix: "A",
            })
            .mount(&server)
            .await;

        let provider = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap();

        let results = futures::future::join_all((0..4).map(|_| provider.credential())).await;
        for r in &results {
            assert_eq!(r.as_ref().unwrap(), &Credential::Bearer("A1".into()));
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "expected exactly one token fetch"
        );
    }

    #[tokio::test]
    async fn a_refresh_lost_after_sending_is_not_resent() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"access_token": "A", "refresh_token": "rt1"}))
                    .set_delay(std::time::Duration::from_millis(400)),
            )
            .mount(&server)
            .await;
        let mut provider = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap();
        Arc::get_mut(&mut provider.core).unwrap().http = faucet_core::http::Client::builder()
            .timeout(std::time::Duration::from_millis(100))
            .build()
            .unwrap();
        let err = provider.credential().await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains("may already have rotated"), "{text}");
        assert!(
            !crate::is_rejected_grant(&err),
            "not reported as a revoked grant"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn refresh_provider_invalidate_cas_refetches_once() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        Mock::given(method("POST"))
            .respond_with(CountingToken {
                hits: hits.clone(),
                token_prefix: "A",
            })
            .mount(&server)
            .await;
        let provider = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap();

        let first = provider.credential().await.unwrap();
        assert_eq!(first, Credential::Bearer("A1".into()));
        // Invalidate the token we hold → one more fetch, rotated refresh token used.
        let second = provider.invalidate(&first).await.unwrap();
        assert_eq!(second, Credential::Bearer("A2".into()));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        // Invalidating a *stale* token that no longer matches → no fetch.
        let again = provider.invalidate(&first).await.unwrap();
        assert_eq!(again, Credential::Bearer("A2".into()));
        assert_eq!(hits.load(Ordering::SeqCst), 2, "stale CAS must not refetch");
    }

    #[tokio::test]
    async fn refresh_provider_reuses_a_token_without_expires_in() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        Mock::given(method("POST"))
            .respond_with(move |_: &wiremock::Request| {
                let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": format!("A{n}"),
                    "refresh_token": format!("rt{n}"),
                }))
            })
            .mount(&server)
            .await;
        let provider = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap();
        for _ in 0..5 {
            assert_eq!(
                provider.credential().await.unwrap(),
                Credential::Bearer("A1".into())
            );
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1, "no grant per credential()");
        let fresh = provider
            .invalidate(&Credential::Bearer("A1".into()))
            .await
            .unwrap();
        assert_eq!(fresh, Credential::Bearer("A2".into()));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn provider_debug_does_not_leak_secrets() {
        // `AuthProvider: Debug`, and providers are held as `Arc<dyn AuthProvider>`,
        // so a stray `{:?}` must never print the client secret / refresh token.
        let cc = OAuth2ClientCredentialsProvider::from_config(&serde_json::json!({
            "token_url": "https://idp.example/token",
            "client_id": "id",
            "client_secret": "topsecretclient",
        }))
        .unwrap();
        let s = format!("{cc:?}");
        assert!(!s.contains("topsecretclient"), "client_secret leaked: {s}");
        assert!(
            s.contains("client_id"),
            "non-secret fields should remain: {s}"
        );

        let rf = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": "https://idp.example/token",
            "client_id": "id",
            "client_secret": "topsecretclient",
            "refresh_token": "topsecretrefresh",
        }))
        .unwrap();
        let s = format!("{rf:?}");
        assert!(!s.contains("topsecretclient"), "client_secret leaked: {s}");
        assert!(!s.contains("topsecretrefresh"), "refresh_token leaked: {s}");
    }

    #[tokio::test]
    async fn client_credentials_single_flight() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        Mock::given(method("POST"))
            .respond_with(CountingToken {
                hits: hits.clone(),
                token_prefix: "C",
            })
            .mount(&server)
            .await;
        let provider = OAuth2ClientCredentialsProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "scopes": ["read"],
        }))
        .unwrap();
        let results = futures::future::join_all((0..4).map(|_| provider.credential())).await;
        for r in &results {
            assert_eq!(r.as_ref().unwrap(), &Credential::Bearer("C1".into()));
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn persists_rotated_refresh_token_across_providers() {
        use faucet_core::MemoryStateStore;
        use wiremock::matchers::body_string_contains;

        let server = MockServer::start().await;
        // Run 1 presents the seed rt0 and the server rotates it to rt1.
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=rt0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "A1",
                "expires_in": 3600,
                "refresh_token": "rt1",
            })))
            .mount(&server)
            .await;
        // Run 2 must present the *persisted* rt1 (not a stale seed) to succeed.
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=rt1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "B1",
                "expires_in": 3600,
                "refresh_token": "rt2",
            })))
            .mount(&server)
            .await;

        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let cfg = serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        });

        // Run 1: seed rt0 → A1, rotation rt1 persisted.
        let p1 = OAuth2RefreshProvider::from_config(&cfg)
            .unwrap()
            .with_store(store.clone(), "k");
        assert_eq!(
            p1.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );
        assert_eq!(
            store.get("k").await.unwrap().unwrap()["refresh_token"],
            "rt1"
        );

        // Run 2: a *fresh* provider from the same config — whose seed rt0 the
        // server has already rotated away — must read the persisted rt1 and
        // authenticate, proving cross-run rotation survival.
        let p2 = OAuth2RefreshProvider::from_config(&cfg)
            .unwrap()
            .with_store(store.clone(), "k");
        assert_eq!(
            p2.credential().await.unwrap(),
            Credential::Bearer("B1".into())
        );
        assert_eq!(
            store.get("k").await.unwrap().unwrap()["refresh_token"],
            "rt2"
        );
    }

    #[tokio::test]
    async fn a_dropped_caller_does_not_lose_the_rotated_refresh_token() {
        use faucet_core::MemoryStateStore;
        use std::time::Duration;

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_millis(300))
                    .set_body_json(serde_json::json!({
                        "access_token": "A1",
                        "expires_in": 3600,
                        "refresh_token": "rt1",
                    })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let p = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap()
        .with_store(store.clone(), "k");
        // The caller is cancelled 50 ms in, long before the IdP answers.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), p.credential())
                .await
                .is_err()
        );
        assert!(wait_for_refreshes(Duration::from_secs(5)).await);
        assert_eq!(
            store.get("k").await.unwrap().unwrap()["refresh_token"],
            "rt1",
            "the rotation the IdP issued must be stored even though its caller was dropped"
        );
        // The next caller reuses the token: no second grant (which would send
        // the revoked rt0 and fail `expect(1)`).
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );
    }

    #[tokio::test]
    async fn persists_to_a_file_backed_store_from_config_path() {
        use wiremock::matchers::body_string_contains;
        let dir = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=seed"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "A1",
                "expires_in": 3600,
                "refresh_token": "rotated",
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=rotated"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "A2",
                "expires_in": 3600,
            })))
            .mount(&server)
            .await;

        let cfg = serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "seed",
            "persist": { "path": dir.path().to_str().unwrap() },
        });
        let p1 = OAuth2RefreshProvider::from_config(&cfg).unwrap();
        assert_eq!(
            p1.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );

        // A brand-new provider (same path) reads the rotated token off disk.
        let p2 = OAuth2RefreshProvider::from_config(&cfg).unwrap();
        assert_eq!(
            p2.credential().await.unwrap(),
            Credential::Bearer("A2".into())
        );
    }

    #[tokio::test]
    async fn an_idp_503_is_retried_not_fatal() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503).insert_header("retry-after", "0"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(CountingToken {
                hits: Arc::new(AtomicUsize::new(0)),
                token_prefix: "A",
            })
            .mount(&server)
            .await;
        let p = OAuth2ClientCredentialsProvider::from_config(&serde_json::json!({
            "token_url": server.uri(), "client_id": "id", "client_secret": "s",
        }))
        .unwrap();
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );
    }

    #[tokio::test]
    async fn a_persist_write_failure_fails_the_refresh() {
        // A failed read degrades to the config seed; a failed write of the
        // rotated token is an error, so the run never ends holding the only
        // copy of the live token in memory.
        #[derive(Debug)]
        struct FailingStore;
        #[async_trait]
        impl StateStore for FailingStore {
            async fn get(&self, _key: &str) -> Result<Option<Value>, FaucetError> {
                Err(FaucetError::State("boom-read".into()))
            }
            async fn put(&self, _key: &str, _value: &Value) -> Result<(), FaucetError> {
                Err(FaucetError::State("boom-write".into()))
            }
            async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
                Ok(())
            }
        }

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(CountingToken {
                hits: Arc::new(AtomicUsize::new(0)),
                token_prefix: "A",
            })
            .mount(&server)
            .await;
        let store: Arc<dyn StateStore> = Arc::new(FailingStore);
        let p = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap()
        .with_store(store, "k");
        let err = p.credential().await.unwrap_err().to_string();
        assert!(err.contains("could not persist"), "{err}");
        assert!(err.contains("boom-write"), "{err}");
    }

    /// A token endpoint that accepts each refresh token once and rotates it.
    async fn rotating_idp(steps: &[(&str, &str, &str)]) -> MockServer {
        use wiremock::matchers::body_string_contains;
        let server = MockServer::start().await;
        for (used, access, next) in steps {
            Mock::given(method("POST"))
                .and(body_string_contains(format!("refresh_token={used}&")))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": access,
                    "expires_in": 0,
                    "refresh_token": next,
                })))
                .up_to_n_times(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(serde_json::json!({"error": "invalid_grant"})),
            )
            .mount(&server)
            .await;
        server
    }

    fn refresh_cfg(server: &MockServer) -> Value {
        serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        })
    }

    #[tokio::test]
    async fn overlapping_holders_refresh_with_the_newest_stored_token() {
        // #789 SERVE-16: two providers of one grant share a store; each
        // re-reads it before refreshing, so neither spends a rotated-away token.
        let server = rotating_idp(&[
            ("rt0", "A1", "rt1"),
            ("rt1", "A2", "rt2"),
            ("rt2", "A3", "rt3"),
        ])
        .await;
        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let p1 = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        let p2 = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        assert_eq!(
            p1.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );
        assert_eq!(
            p2.credential().await.unwrap(),
            Credential::Bearer("A2".into())
        );
        assert_eq!(
            p1.credential().await.unwrap(),
            Credential::Bearer("A3".into())
        );
        assert_eq!(
            store.get("k").await.unwrap().unwrap()["refresh_token"],
            "rt3"
        );
    }

    /// A store whose reads walk through `reads` (the last repeats) and whose
    /// compare-and-set answers `cas`.
    #[derive(Debug)]
    struct ScriptedStore {
        reads: std::sync::Mutex<Vec<Option<Value>>>,
        cas: bool,
        written: std::sync::Mutex<Vec<Value>>,
    }
    #[async_trait]
    impl StateStore for ScriptedStore {
        async fn get(&self, _key: &str) -> Result<Option<Value>, FaucetError> {
            let mut reads = self.reads.lock().unwrap();
            Ok(if reads.len() > 1 {
                reads.remove(0)
            } else {
                reads[0].clone()
            })
        }
        async fn put(&self, _key: &str, value: &Value) -> Result<(), FaucetError> {
            self.written.lock().unwrap().push(value.clone());
            Ok(())
        }
        async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
            Ok(())
        }
        async fn compare_and_put(
            &self,
            _key: &str,
            _expected: Option<&Value>,
            value: &Value,
        ) -> Result<bool, FaucetError> {
            if self.cas {
                self.written.lock().unwrap().push(value.clone());
            }
            Ok(self.cas)
        }
    }

    #[tokio::test]
    async fn a_rejected_grant_is_retried_once_with_a_newly_stored_token() {
        let server = rotating_idp(&[("rtB", "B1", "rtC")]).await;
        let store = Arc::new(ScriptedStore {
            reads: std::sync::Mutex::new(vec![
                Some(serde_json::json!({"refresh_token": "rtA"})),
                Some(serde_json::json!({"refresh_token": "rtB"})),
            ]),
            cas: true,
            written: Default::default(),
        });
        let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("B1".into())
        );
        assert_eq!(store.written.lock().unwrap()[0]["refresh_token"], "rtC");

        // Nothing newer stored: the rejection stands.
        let server = rotating_idp(&[]).await;
        let store = Arc::new(ScriptedStore {
            reads: std::sync::Mutex::new(vec![Some(serde_json::json!({"refresh_token": "rtA"}))]),
            cas: true,
            written: Default::default(),
        });
        let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store, "k");
        let err = p.credential().await.unwrap_err().to_string();
        assert!(err.contains("invalid_grant"), "{err}");
    }

    #[tokio::test]
    async fn a_lost_compare_and_set_keeps_the_other_holders_token() {
        let server = rotating_idp(&[("rt0", "A1", "rt1")]).await;
        let store = Arc::new(ScriptedStore {
            reads: std::sync::Mutex::new(vec![None]),
            cas: false,
            written: Default::default(),
        });
        let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );
        assert!(store.written.lock().unwrap().is_empty());
    }

    #[test]
    fn rejected_grants_are_401_or_invalid_grant() {
        let auth = |m: &str| FaucetError::Auth(m.into());
        assert!(crate::is_rejected_grant(&auth("x (HTTP 401): no")));
        assert!(crate::is_rejected_grant(&auth(
            "x (HTTP 400): {\"error\":\"invalid_grant\"}"
        )));
        assert!(!crate::is_rejected_grant(&auth(
            "x (HTTP 400): invalid_request"
        )));
        assert!(!crate::is_rejected_grant(&FaucetError::Config(
            "(HTTP 401)".into()
        )));
    }

    #[test]
    fn persist_requires_a_path() {
        assert!(
            OAuth2RefreshProvider::from_config(&serde_json::json!({
                "token_url": "http://x", "client_id": "i", "client_secret": "s",
                "refresh_token": "rt", "persist": {}
            }))
            .is_err()
        );
    }

    #[test]
    fn default_persist_key_is_stable_and_grant_scoped() {
        let none = serde_json::json!({});
        let (store, k1, legacy) = parse_persist(&none, "https://a/token", "id1", "s1").unwrap();
        let (_, k1b, _) = parse_persist(&none, "https://a/token", "id1", "s1").unwrap();
        let (_, k2, _) = parse_persist(&none, "https://a/token", "id2", "s1").unwrap();
        let (_, k3, _) = parse_persist(&none, "https://a/token", "id1", "s2").unwrap();
        assert_eq!(k1, k1b, "same grant → same key across calls");
        assert_ne!(k1, k2, "different client_id → different key");
        assert_ne!(k1, k3, "a second grant of the same app → different key");
        assert!(store.is_none(), "no persist block → no store");
        assert!(legacy.is_none());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let (_, _, legacy) = parse_persist(
            &serde_json::json!({"persist": {"path": path}}),
            "https://a/token",
            "id1",
            "s1",
        )
        .unwrap();
        assert!(legacy.is_some(), "the default key reports the pre-#789 key");
        let (_, key, legacy) = parse_persist(
            &serde_json::json!({"persist": {"path": path, "key": "mine"}}),
            "https://a/token",
            "id1",
            "s1",
        )
        .unwrap();
        assert_eq!(key, "mine");
        assert!(
            legacy.is_none(),
            "an explicit key is the user's identity choice"
        );
    }

    #[test]
    fn a_persisted_token_is_used_only_by_its_own_grant() {
        assert_eq!(
            persisted_token(
                &serde_json::json!({"refresh_token": "r", "seed": "s1"}),
                "s1"
            ),
            PersistedToken::Usable("r".into())
        );
        assert_eq!(
            persisted_token(
                &serde_json::json!({"refresh_token": "r", "seed": "s2"}),
                "s1"
            ),
            PersistedToken::OtherGrant
        );
        assert_eq!(
            persisted_token(&serde_json::json!({"refresh_token": "r"}), "s1"),
            PersistedToken::Usable("r".into()),
            "a pre-#789 entry under this grant's own key is accepted"
        );
        assert_eq!(
            persisted_token(&serde_json::json!({"refresh_token": ""}), "s1"),
            PersistedToken::Empty
        );
        assert_eq!(
            persisted_token(&serde_json::json!({}), "s1"),
            PersistedToken::Empty
        );
    }

    /// Two grants of one app (one app connected to two accounts) persisting
    /// into one directory keep their own rotated tokens (#789 API-07).
    #[tokio::test]
    async fn two_grants_of_one_app_do_not_swap_refresh_tokens() {
        use wiremock::matchers::body_string_contains;
        let dir = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        for (seed, rotated, access) in [
            ("seedA", "rtA1", "A1"),
            ("seedB", "rtB1", "B1"),
            ("rtA1", "rtA2", "A2"),
            ("rtB1", "rtB2", "B2"),
        ] {
            Mock::given(method("POST"))
                .and(body_string_contains(format!("refresh_token={seed}&")))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": access,
                    "expires_in": 3600,
                    "refresh_token": rotated,
                })))
                .mount(&server)
                .await;
        }
        let cfg = |seed: &str| {
            serde_json::json!({
                "token_url": server.uri(),
                "client_id": "same-app",
                "client_secret": "secret",
                "refresh_token": seed,
                "persist": { "path": dir.path().to_str().unwrap() },
            })
        };

        for (seed, access) in [("seedA", "A1"), ("seedB", "B1")] {
            let p = OAuth2RefreshProvider::from_config(&cfg(seed)).unwrap();
            assert_eq!(
                p.credential().await.unwrap(),
                Credential::Bearer(access.into())
            );
        }
        for (seed, access) in [("seedA", "A2"), ("seedB", "B2")] {
            let p = OAuth2RefreshProvider::from_config(&cfg(seed)).unwrap();
            assert_eq!(
                p.credential().await.unwrap(),
                Credential::Bearer(access.into()),
                "grant {seed} must authenticate with its own rotated token"
            );
        }
    }

    /// A token persisted under the pre-#789 app-wide key is reported, not
    /// adopted; naming that key explicitly adopts and upgrades it.
    #[tokio::test]
    async fn a_legacy_shared_entry_is_adopted_only_through_an_explicit_key() {
        use wiremock::matchers::body_string_contains;
        let dir = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=seed&"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "FROM_SEED",
                "expires_in": 3600,
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=legacy-rotated&"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "FROM_LEGACY",
                "expires_in": 3600,
                "refresh_token": "next",
            })))
            .mount(&server)
            .await;
        let path = dir.path().to_str().unwrap().to_string();
        let legacy_key = format!(
            "oauth2_refresh_{:016x}",
            fnv1a_64(&format!("{}\u{0}same-app", server.uri()))
        );
        faucet_core::FileStateStore::new(&path)
            .put(
                &legacy_key,
                &serde_json::json!({"refresh_token": "legacy-rotated"}),
            )
            .await
            .unwrap();
        let base = serde_json::json!({
            "token_url": server.uri(),
            "client_id": "same-app",
            "client_secret": "secret",
            "refresh_token": "seed",
        });

        let mut default_cfg = base.clone();
        default_cfg["persist"] = serde_json::json!({"path": path});
        let p = OAuth2RefreshProvider::from_config(&default_cfg).unwrap();
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("FROM_SEED".into()),
            "the shared entry may belong to another grant, so the default key leaves it"
        );

        let mut explicit = base;
        explicit["persist"] = serde_json::json!({"path": path, "key": legacy_key});
        let p = OAuth2RefreshProvider::from_config(&explicit).unwrap();
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("FROM_LEGACY".into())
        );
        let stored = faucet_core::FileStateStore::new(&path)
            .get(&legacy_key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored["refresh_token"], "next");
        assert_eq!(
            stored["seed"],
            seed_fingerprint("seed"),
            "upgraded with its grant"
        );
    }

    #[tokio::test]
    async fn an_entry_left_under_the_legacy_key_is_reported_until_the_default_key_holds_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let base = serde_json::json!({
            "token_url": "https://idp.example/token",
            "client_id": "app",
            "client_secret": "secret",
            "refresh_token": "seed",
        });
        let with = |persist: Value| {
            let mut c = base.clone();
            c["persist"] = persist;
            OAuth2RefreshProvider::from_config(&c).unwrap()
        };
        let legacy_key = format!(
            "oauth2_refresh_{:016x}",
            fnv1a_64("https://idp.example/token\u{0}app")
        );
        let default = with(serde_json::json!({"path": path}));
        assert_eq!(default.unadopted_legacy_key().await, None, "nothing stored");

        let store = faucet_core::FileStateStore::new(&path);
        store
            .put(&legacy_key, &serde_json::json!({"refresh_token": "old"}))
            .await
            .unwrap();
        assert_eq!(
            default.unadopted_legacy_key().await,
            Some(legacy_key.clone())
        );
        assert_eq!(
            with(serde_json::json!({"path": path, "key": legacy_key}))
                .unadopted_legacy_key()
                .await,
            None,
            "an explicit key is the fix"
        );
        assert_eq!(
            OAuth2RefreshProvider::from_config(&base)
                .unwrap()
                .unadopted_legacy_key()
                .await,
            None,
            "no persist block"
        );
        store
            .put(
                &default.core.store_key,
                &serde_json::json!({"refresh_token": "new"}),
            )
            .await
            .unwrap();
        assert_eq!(
            default.unadopted_legacy_key().await,
            None,
            "already persisting under its own key"
        );
    }

    #[tokio::test]
    async fn refresh_grant_includes_scope_when_configured() {
        use wiremock::matchers::body_string_contains;
        let server = MockServer::start().await;
        // The mock only matches when the POST body carries the configured scope,
        // so a passing assertion proves `scope=` was sent on the refresh grant.
        Mock::given(method("POST"))
            .and(body_string_contains("grant_type=refresh_token"))
            .and(body_string_contains(
                "scope=https%3A%2F%2Fapi.example.com%2F.default+offline_access",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "A1",
                "expires_in": 3600,
            })))
            .mount(&server)
            .await;
        let provider = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
            "scope": "https://api.example.com/.default offline_access",
        }))
        .unwrap();
        assert_eq!(
            provider.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );
    }

    #[tokio::test]
    async fn refresh_grant_omits_scope_when_not_configured() {
        use wiremock::matchers::body_string_contains;
        let server = MockServer::start().await;
        // A request carrying any `scope=` param must NOT match; only the
        // scope-free mock does, proving the parameter is omitted by default.
        Mock::given(method("POST"))
            .and(body_string_contains("grant_type=refresh_token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "A1",
                "expires_in": 3600,
            })))
            .mount(&server)
            .await;
        let provider = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap();
        assert_eq!(
            provider.credential().await.unwrap(),
            Credential::Bearer("A1".into())
        );
        // Verify no request body contained a scope parameter.
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body = String::from_utf8_lossy(&requests[0].body);
        assert!(
            !body.contains("scope="),
            "scope must be omitted when not configured: {body}"
        );
    }

    #[test]
    fn empty_scope_string_is_treated_as_absent() {
        // An empty `scope: ""` should be normalized to `None` so we never send an
        // empty `scope=` (which some IdPs reject).
        let p = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": "http://x",
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
            "scope": "",
        }))
        .unwrap();
        assert!(p.core.scope.is_none());
        let s = format!("{p:?}");
        assert!(
            s.contains("scope"),
            "debug should surface the scope field: {s}"
        );
    }

    #[tokio::test]
    async fn token_endpoint_failure_surfaces_auth_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(401).set_body_string("nope"))
            .mount(&server)
            .await;
        let provider = OAuth2RefreshProvider::from_config(&serde_json::json!({
            "token_url": server.uri(),
            "client_id": "id",
            "client_secret": "secret",
            "refresh_token": "rt0",
        }))
        .unwrap();
        assert!(matches!(
            provider.credential().await,
            Err(FaucetError::Auth(_))
        ));
    }

    #[tokio::test]
    async fn a_persisted_token_of_another_grant_or_an_empty_entry_is_not_used() {
        use faucet_core::MemoryStateStore;
        use wiremock::matchers::body_string_contains;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=seed"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "A", "expires_in": 3600
            })))
            .mount(&server)
            .await;
        let cfg = serde_json::json!({
            "token_url": server.uri(), "client_id": "id",
            "client_secret": "s", "refresh_token": "seed",
        });
        for entry in [
            serde_json::json!({"refresh_token": "theirs", "seed": "someone-else"}),
            serde_json::json!({"refresh_token": ""}),
        ] {
            let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
            store.put("k", &entry).await.unwrap();
            let p = OAuth2RefreshProvider::from_config(&cfg)
                .unwrap()
                .with_store(store, "k");
            assert_eq!(
                p.credential().await.unwrap(),
                Credential::Bearer("A".into())
            );
        }
    }

    /// A store over memory whose reads and writes can be failed on demand.
    #[derive(Default)]
    struct FlakyStore {
        inner: faucet_core::MemoryStateStore,
        fail_writes: std::sync::atomic::AtomicBool,
        fail_reads: std::sync::atomic::AtomicBool,
    }
    impl std::fmt::Debug for FlakyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FlakyStore")
        }
    }
    #[async_trait]
    impl StateStore for FlakyStore {
        async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError> {
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(FaucetError::State("read down".into()));
            }
            self.inner.get(key).await
        }
        async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError> {
            if self.fail_writes.load(Ordering::SeqCst) {
                return Err(FaucetError::State("write down".into()));
            }
            self.inner.put(key, value).await
        }
        async fn delete(&self, key: &str) -> Result<(), FaucetError> {
            self.inner.delete(key).await
        }
        async fn compare_and_put(
            &self,
            key: &str,
            expected: Option<&Value>,
            value: &Value,
        ) -> Result<bool, FaucetError> {
            if self.fail_writes.load(Ordering::SeqCst) {
                return Err(FaucetError::State("write down".into()));
            }
            self.inner.compare_and_put(key, expected, value).await
        }
    }

    fn stored(store: &FlakyStore, key: &str) -> Option<String> {
        futures::executor::block_on(store.inner.get(key))
            .unwrap()
            .map(|v| v["refresh_token"].as_str().unwrap().to_string())
    }

    #[tokio::test]
    async fn a_failed_persist_does_not_let_the_stale_stored_token_win_on_reload() {
        // rt0 -> rt1 with the store write failing, then the store recovers.
        // The next refresh must present rt1 (memory), not the revoked rt0
        // the store still holds, and persist rt2 over it.
        let server = rotating_idp(&[("rt0", "A1", "rt1"), ("rt1", "A2", "rt2")]).await;
        let store = Arc::new(FlakyStore::default());
        store
            .inner
            .put("k", &serde_json::json!({"refresh_token": "rt0"}))
            .await
            .unwrap();
        let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        store.fail_writes.store(true, Ordering::SeqCst);
        let err = p.credential().await.unwrap_err().to_string();
        assert!(err.contains("could not persist"), "{err}");
        assert_eq!(stored(&store, "k").as_deref(), Some("rt0"));

        store.fail_writes.store(false, Ordering::SeqCst);
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("A2".into())
        );
        assert_eq!(stored(&store, "k").as_deref(), Some("rt2"));
    }

    #[tokio::test]
    async fn an_unreadable_store_keeps_the_unpersisted_token_in_memory() {
        // The store could not be read at all on the failed refresh (no base to
        // compare), and later reads return the old entry: memory still wins.
        let server = rotating_idp(&[("rt0", "A1", "rt1"), ("rt1", "A2", "rt2")]).await;
        let store = Arc::new(FlakyStore::default());
        store
            .inner
            .put("k", &serde_json::json!({"refresh_token": "rt0"}))
            .await
            .unwrap();
        let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        store.fail_reads.store(true, Ordering::SeqCst);
        store.fail_writes.store(true, Ordering::SeqCst);
        assert!(p.credential().await.is_err());
        store.fail_reads.store(false, Ordering::SeqCst);
        store.fail_writes.store(false, Ordering::SeqCst);
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("A2".into())
        );
        assert_eq!(stored(&store, "k").as_deref(), Some("rt2"));
    }

    #[tokio::test]
    async fn another_holders_newer_token_replaces_an_unpersisted_one() {
        // After our failed write another holder stores rtX: it is newer than
        // the entry we observed, so it is adopted.
        let server = rotating_idp(&[("rt0", "A1", "rt1"), ("rtX", "A2", "rtY")]).await;
        let store = Arc::new(FlakyStore::default());
        store
            .inner
            .put("k", &serde_json::json!({"refresh_token": "rt0"}))
            .await
            .unwrap();
        let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        store.fail_writes.store(true, Ordering::SeqCst);
        assert!(p.credential().await.is_err());
        store.fail_writes.store(false, Ordering::SeqCst);
        store
            .inner
            .put("k", &serde_json::json!({"refresh_token": "rtX"}))
            .await
            .unwrap();
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("A2".into())
        );
        assert_eq!(stored(&store, "k").as_deref(), Some("rtY"));
    }

    #[tokio::test]
    async fn expires_in_as_a_string_or_float_is_accepted_and_junk_is_ignored() {
        for (expires_in, cached_until_401) in [
            (serde_json::json!("3599"), false),
            (serde_json::json!(3599.9), false),
            (serde_json::json!(null), true),
            (serde_json::json!({}), true),
            (serde_json::json!(-5), true),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": "T",
                    "expires_in": expires_in,
                    "refresh_token": "rt1",
                })))
                .mount(&server)
                .await;
            let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server)).unwrap();
            assert_eq!(
                p.credential().await.unwrap(),
                Credential::Bearer("T".into())
            );
            let state = p.core.state.lock().await;
            assert_eq!(state.expires_at.is_none(), cached_until_401, "{expires_in}");
            assert_eq!(state.refresh_token, "rt1");
        }
    }

    #[tokio::test]
    async fn client_credentials_accept_a_string_expires_in() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"access_token": "C", "expires_in": "3600"})),
            )
            .mount(&server)
            .await;
        let p = OAuth2ClientCredentialsProvider::from_config(&serde_json::json!({
            "token_url": server.uri(), "client_id": "id", "client_secret": "s",
        }))
        .unwrap();
        assert_eq!(
            p.credential().await.unwrap(),
            Credential::Bearer("C".into())
        );
        assert!(p.state.lock().await.expires_at.is_some());
    }

    #[tokio::test]
    async fn a_rotated_token_is_persisted_even_when_the_access_token_is_unreadable() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": {"not": "a string"},
                "refresh_token": "rt1",
            })))
            .mount(&server)
            .await;
        let store = Arc::new(FlakyStore::default());
        let p = OAuth2RefreshProvider::from_config(&refresh_cfg(&server))
            .unwrap()
            .with_store(store.clone(), "k");
        assert!(p.credential().await.is_err());
        assert_eq!(stored(&store, "k").as_deref(), Some("rt1"));
    }
}
