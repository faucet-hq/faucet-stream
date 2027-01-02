//! Multi-tenant embedded integrations (#709, RFC 0012).
//!
//! A tenant owns connections (credentials sealed under the server's vault
//! key). A run started for a tenant resolves `auth: { ref }` against those
//! connections first, namespaces its state under the tenant, carries the
//! tenant on its run record, usage, audit and change requests, and is held to
//! the tenant's limits. This module assembles the per-run [`TenantScope`],
//! admits runs against the tenant's limits, persists rotated refresh tokens
//! back into the vault, marks a connection `needs_reauth` when its grant is
//! revoked, and deletes a tenant with everything it owns.

pub mod connect;
pub mod metrics;
pub mod secrets;
pub use crate::serve::vault;

use crate::auth_catalog::AuthCatalog;
use crate::serve::error::ServeError;
use crate::serve::history::tenants::{
    ConnectionRecord, ConnectionStatus, TenantRecord, TenantStateRef,
};
use crate::serve::history::{ListFilter, RunStatus};
use crate::serve::load::{CatalogBuilder, TenantScope};
use crate::serve::rbac::AuthContext;
use crate::serve::state::ServerState;
use crate::tenant_tokens::TenantValues;
use chrono::Utc;
use dashmap::DashMap;
use faucet_core::{AuthProvider, Credential, FaucetError, SharedAuthProvider, StateStore};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use vault::Vault;

/// Statuses that count against a tenant's concurrency limit.
const ACTIVE_STATUSES: [RunStatus; 4] = [
    RunStatus::Queued,
    RunStatus::Pending,
    RunStatus::Running,
    RunStatus::Sharded,
];

/// Suffixes of the marker keys a run keeps next to its bookmark (SLA,
/// profiling, rollback index). Deleting a tenant deletes them too.
const MARKER_SUFFIXES: [faucet_core::KeySuffix; 5] = [
    faucet_core::KeySuffix::Sla,
    faucet_core::KeySuffix::Profiling,
    faucet_core::KeySuffix::RollbackIndex,
    faucet_core::KeySuffix::Status,
    faucet_core::KeySuffix::Lease,
];

/// The server's tenant runtime: the vault key, the hosted-OAuth providers,
/// and the per-tenant admission locks.
#[derive(Default)]
pub struct TenantsRuntime {
    pub vault: Option<Arc<Vault>>,
    pub providers: connect::ConnectProviders,
    admission: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

impl std::fmt::Debug for TenantsRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantsRuntime")
            .field("vault", &self.vault.is_some())
            .field("providers", &self.providers.names())
            .finish()
    }
}

impl TenantsRuntime {
    pub fn new(vault: Option<Vault>, providers: connect::ConnectProviders) -> Self {
        Self {
            vault: vault.map(Arc::new),
            providers,
            admission: DashMap::new(),
        }
    }

    /// The vault, or the 503 a server without `--vault-key` answers with.
    pub fn require_vault(&self) -> Result<&Arc<Vault>, ServeError> {
        self.vault.as_ref().ok_or_else(|| {
            ServeError::Unavailable(
                "this server has no vault key (start it with --vault-key or \
                 FAUCET_VAULT_KEY) — tenant connections cannot be stored or opened"
                    .into(),
            )
        })
    }
}

fn store_err(e: crate::serve::history::HistoryError) -> ServeError {
    ServeError::from(e)
}

/// A tenant's record, or 404.
pub async fn get_tenant(state: &ServerState, id: &str) -> Result<TenantRecord, ServeError> {
    state
        .history()
        .tenant_get(id)
        .await
        .map_err(store_err)?
        .ok_or(ServeError::NotFound)
}

/// Assemble the [`TenantScope`] a run for `tenant` loads and executes with.
pub async fn scope(state: &ServerState, tenant: &str) -> Result<TenantScope, ServeError> {
    let rt = state.tenants();
    let rec = get_tenant(state, tenant).await?;
    if rec.suspended {
        return Err(ServeError::Conflict(format!(
            "tenant '{tenant}' is suspended"
        )));
    }
    let mut connections = BTreeMap::new();
    let mut operator_connections = BTreeSet::new();
    let mut blocked = BTreeMap::new();
    for c in state
        .history()
        .connection_list(tenant)
        .await
        .map_err(store_err)?
    {
        match c.status {
            ConnectionStatus::NeedsReauth => {
                blocked.insert(
                    c.name.clone(),
                    c.reauth_reason
                        .clone()
                        .unwrap_or_else(|| "the provider revoked the grant".into()),
                );
            }
            ConnectionStatus::Active => {
                // No vault means no connection can be used: that stays an error.
                rt.require_vault()?;
                // One record that cannot be opened (damaged, sealed under
                // another key) blocks only the rows that name it (#1190
                // SERVE-API-L25); the record is left as it is, so fixing the
                // key heals it.
                match open_connection(&rt, &c) {
                    Ok((spec, hosted)) => {
                        if hosted {
                            operator_connections.insert(c.name.clone());
                        }
                        connections.insert(c.name.clone(), spec);
                    }
                    Err(e) => {
                        tracing::warn!(
                            tenant = %tenant,
                            connection = %c.name,
                            "a tenant connection cannot be opened: {e}"
                        );
                        blocked.insert(
                            c.name.clone(),
                            "cannot be opened (check --vault-key / --vault-previous-key)".into(),
                        );
                    }
                }
            }
        }
    }
    let names: BTreeSet<String> = connections.keys().cloned().collect();
    Ok(TenantScope {
        values: TenantValues {
            id: rec.id.clone(),
            name: rec.name.clone(),
            labels: rec.labels.clone(),
        },
        connections,
        operator_connections,
        blocked,
        budget: rec.limits.budget(),
        build_catalog: catalog_builder(state.clone(), tenant.to_string(), names),
        on_state_key: Some(state_key_hook(state.clone(), tenant.to_string())),
    })
}

/// Unseal a connection's provider spec, refresh its client credentials from
/// the current hosted-OAuth provider (so rotating a client secret in the
/// providers file reaches existing connections), and register its secrets
/// with the redaction registry for the life of the process. The flag is
/// whether the provider's endpoint came from the server's providers file.
fn open_connection(rt: &TenantsRuntime, c: &ConnectionRecord) -> Result<(Value, bool), ServeError> {
    let vault = rt.require_vault()?;
    let mut spec = vault
        .open_for(&c.sealed, &Vault::connection_context(&c.tenant, &c.name))
        .map_err(|e| {
            ServeError::Internal(format!(
                "connection '{}' of tenant '{}': {e}",
                c.name, c.tenant
            ))
        })?;
    let mut hosted = false;
    if let Some(provider) = c
        .connect_provider
        .as_deref()
        .and_then(|p| rt.providers.get(p))
        && let Some(cfg) = spec.get_mut("config").and_then(Value::as_object_mut)
    {
        hosted = true;
        cfg.insert(
            "token_url".into(),
            Value::String(provider.token_url.clone()),
        );
        cfg.insert(
            "client_id".into(),
            Value::String(provider.client_id.clone()),
        );
        cfg.insert(
            "client_secret".into(),
            Value::String(provider.client_secret.clone()),
        );
    }
    let values = collect_secret_values(&spec);
    secrets::warn_if_over_limits(&c.tenant, &c.name, &spec);
    secrets::hold_for_run(&c.tenant, &c.name, values);
    Ok((spec, hosted))
}

/// The shortest tenant-supplied string once registered for redaction.
#[deprecated(
    note = "no longer applied: every credential-looking value is registered unless it is a common word"
)]
pub const MIN_TENANT_SECRET_LEN: usize = 12;

#[cfg(test)]
use secrets::plausible_secret;
use secrets::{collect_secret_values, is_secret_key};

/// Hold every credential-looking string in a provider spec for redaction for
/// the life of the process (no owning connection; used where a spec is not
/// stored, and by tests). Connections go through [`secrets::set_connection`].
pub fn register_secrets(value: &Value) {
    for v in collect_secret_values(value) {
        crate::secrets::registry::register_protected(&v);
    }
}

fn catalog_builder(state: ServerState, tenant: String, names: BTreeSet<String>) -> CatalogBuilder {
    Arc::new(move |specs| {
        let mut catalog = AuthCatalog::new();
        let Some(specs) = specs else {
            return Ok(catalog);
        };
        for (name, spec) in specs {
            let provider = if names.contains(name) {
                connection_provider(&state, &tenant, name, spec)
            } else {
                crate::auth_catalog::build_provider(spec)
            }
            .map_err(|e| crate::error::CliError::AuthProviderBuild {
                name: name.clone(),
                message: e.to_string(),
            })?;
            catalog.insert(name.clone(), provider);
        }
        Ok(catalog)
    })
}

/// A connection's provider: an `oauth2_refresh` one persists every rotated
/// refresh token back into the sealed connection, and every one is watched
/// for a revoked grant.
///
/// Runs that overlap on this instance share one provider per stored
/// connection version (#789 SERVE-16), so its single-flight refresh rotates
/// the token once instead of every run refreshing with the same old token.
fn connection_provider(
    state: &ServerState,
    tenant: &str,
    name: &str,
    spec: &Value,
) -> Result<SharedAuthProvider, FaucetError> {
    use sha2::{Digest, Sha256};
    // A connection deleted or replaced while this tenant had runs in flight
    // keeps its values redacted until they are done (E-S-3).
    if secrets::has_retired(tenant) {
        secrets::watch_until_idle(state, tenant);
    }
    static SHARED: std::sync::LazyLock<DashMap<String, std::sync::Weak<ReauthWatch>>> =
        std::sync::LazyLock::new(DashMap::new);
    let digest = Sha256::digest(spec.to_string().as_bytes());
    let key = format!(
        "{tenant}/{name}/{}",
        digest
            .iter()
            .take(16)
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );
    if let Some(shared) = SHARED.get(&key).and_then(|w| w.upgrade()) {
        return Ok(shared);
    }
    SHARED.retain(|_, w| w.strong_count() > 0);
    // Look up and build under the entry's lock: two runs starting together
    // must not build two providers, each with its own refresh lock, for one
    // rotating grant (#1168 R268). Building is synchronous, so the lock is
    // never held across an await.
    let build = || -> Result<Arc<ReauthWatch>, FaucetError> {
        let inner = build_connection_inner(state, tenant, name, spec)?;
        Ok(Arc::new(ReauthWatch {
            statuses: inner.reauth_statuses().to_vec(),
            inner: std::sync::RwLock::new(inner),
            built_from: std::sync::RwLock::new(spec_digest(spec)),
            refreshes: spec.get("type").and_then(Value::as_str) == Some("oauth2_refresh"),
            state: state.clone(),
            tenant: tenant.to_string(),
            name: name.to_string(),
            fired: AtomicBool::new(false),
        }))
    };
    match SHARED.entry(key) {
        dashmap::mapref::entry::Entry::Occupied(mut e) => {
            if let Some(shared) = e.get().upgrade() {
                return Ok(shared);
            }
            let watch = build()?;
            e.insert(Arc::downgrade(&watch));
            Ok(watch)
        }
        dashmap::mapref::entry::Entry::Vacant(e) => {
            let watch = build()?;
            e.insert(Arc::downgrade(&watch));
            Ok(watch)
        }
    }
}

/// A connection spec's digest: which stored credentials a provider was
/// built from.
fn spec_digest(spec: &Value) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(spec.to_string().as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn build_connection_inner(
    state: &ServerState,
    tenant: &str,
    name: &str,
    spec: &Value,
) -> Result<SharedAuthProvider, FaucetError> {
    let kind = spec.get("type").and_then(Value::as_str).unwrap_or_default();
    if kind == "oauth2_refresh" {
        let config = spec.get("config").cloned().unwrap_or(Value::Null);
        Ok(Arc::new(
            faucet_auth::OAuth2RefreshProvider::from_config(&config)?.with_store(
                Arc::new(ConnectionTokenStore {
                    state: state.clone(),
                    tenant: tenant.to_string(),
                    name: name.to_string(),
                    last: std::sync::Mutex::new(
                        config
                            .get("refresh_token")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                    ),
                }),
                "refresh_token",
            ),
        ))
    } else {
        faucet_auth::build_provider(spec)
    }
}

/// A state store's identity without its credentials: secret-looking keys
/// dropped and URI credentials redacted, then fingerprinted. The fingerprint
/// only tells stores apart in the tenant's state-key ledger; it is not a
/// secret, so a fast non-cryptographic 128-bit hash (FNV-1a) is enough.
fn store_identity(spec: &Value) -> String {
    fn strip(v: &Value) -> Value {
        match v {
            Value::Object(m) => Value::Object(
                m.iter()
                    .filter(|(k, _)| !is_secret_key(k))
                    .map(|(k, v)| (k.clone(), strip(v)))
                    .collect(),
            ),
            Value::Array(a) => Value::Array(a.iter().map(strip).collect()),
            Value::String(s) => Value::String(faucet_core::redact_uri_credentials(s)),
            other => other.clone(),
        }
    }
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
    let hash = strip(spec)
        .to_string()
        .bytes()
        .fold(OFFSET, |h, b| (h ^ u128::from(b)).wrapping_mul(PRIME));
    format!("{hash:032x}")
}

fn state_key_hook(state: ServerState, tenant: String) -> crate::executor::StateKeyHook {
    Arc::new(move |spec, key| {
        let rt = state.tenants();
        let spec_value = serde_json::to_value(spec).unwrap_or(Value::Null);
        let store = Some(store_identity(&spec_value));
        let stored = match &rt.vault {
            Some(v) => Some(v.seal_for(&spec_value, &state_context(&tenant))),
            // Without a vault only a store with no credentials in its spec is
            // kept; any other key is reported, not deleted, on tenant delete.
            None if matches!(spec.kind.as_str(), "file" | "memory") => Some(spec_value.to_string()),
            None => None,
        };
        let state_ref = TenantStateRef {
            tenant: tenant.clone(),
            key: key.to_string(),
            spec: stored.map(|s| match &rt.vault {
                Some(_) => format!("sealed:{s}"),
                None => format!("plain:{s}"),
            }),
            store,
        };
        let history = state.history();
        // Recorded before the run writes the key, and a failure refuses the
        // run: a key the ledger lacks would survive the tenant's deletion
        // (#1168 R267).
        Box::pin(async move {
            history
                .tenant_state_ref_add(&state_ref)
                .await
                .map_err(|e| e.to_string())
        })
    })
}

/// Holds a tenant's admission lock until the run is recorded.
pub struct Admission {
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

/// Admit a run for `tenant`: it exists and is not suspended, it is under its
/// concurrency limit, and its per-run ceilings join the request's budget.
/// The returned guard serializes admissions for the tenant on this instance.
pub async fn admit(
    state: &ServerState,
    tenant: &str,
    req: &mut crate::serve::runner::SubmitRequest,
) -> Result<Admission, ServeError> {
    let (admission, budget) = admit_inline(state, tenant).await?;
    if let Some(b) = budget {
        req.budget = Some(match req.budget.take() {
            Some(own) => own.merge(&b),
            None => b,
        });
    }
    Ok(admission)
}

/// [`admit`] for work that is not a submitted run (a DLQ replay, #871):
/// the same existence, suspension and concurrency checks, returning the
/// tenant's per-run ceilings for the caller to apply.
pub async fn admit_inline(
    state: &ServerState,
    tenant: &str,
) -> Result<(Admission, Option<faucet_core::BudgetSpec>), ServeError> {
    let rec = get_tenant(state, tenant).await?;
    if rec.suspended {
        metrics::record_limit_rejection(tenant, "suspended");
        return Err(ServeError::Conflict(format!(
            "tenant '{tenant}' is suspended"
        )));
    }
    let lock = state
        .tenants()
        .admission
        .entry(tenant.to_string())
        .or_default()
        .clone();
    let guard = lock.lock_owned().await;
    // Re-read under the lock: a delete (or suspend) that ran while this
    // admission waited must win over it.
    let rec = get_tenant(state, tenant).await?;
    if rec.suspended {
        metrics::record_limit_rejection(tenant, "suspended");
        return Err(ServeError::Conflict(format!(
            "tenant '{tenant}' is suspended"
        )));
    }
    if let Some(max) = rec.limits.max_concurrent_runs {
        let active = active_runs(state, tenant, max as usize + 1).await?;
        if active >= max as usize {
            metrics::record_limit_rejection(tenant, "max_concurrent_runs");
            return Err(ServeError::TooManyRequests(format!(
                "tenant '{tenant}' already has {active} run(s) queued or running \
                 (limit max_concurrent_runs = {max})"
            )));
        }
    }
    Ok((Admission { _guard: guard }, rec.limits.budget()))
}

/// Whether a run just recorded for `tenant` must back out (the cluster
/// re-check after admission): `Some(refusal)` with the status admission
/// itself gives — 404 for a tenant that no longer exists, 409 for a
/// suspended one, 429 only for a tenant past its `max_concurrent_runs`.
pub async fn over_limit(
    state: &ServerState,
    tenant: &str,
) -> Result<Option<ServeError>, ServeError> {
    // Re-read after the record is written: a delete or suspension that began
    // on another instance before this record existed is seen here, so the
    // run backs out instead of landing for a tenant being deleted.
    let rec = match get_tenant(state, tenant).await {
        Ok(rec) => rec,
        Err(ServeError::NotFound) => {
            metrics::record_limit_rejection(tenant, "suspended");
            return Ok(Some(ServeError::NotFound));
        }
        Err(e) => return Err(e),
    };
    if rec.suspended {
        metrics::record_limit_rejection(tenant, "suspended");
        return Ok(Some(ServeError::Conflict(format!(
            "tenant '{tenant}' is suspended"
        ))));
    }
    let Some(max) = rec.limits.max_concurrent_runs else {
        return Ok(None);
    };
    let active = active_runs(state, tenant, max as usize + 1).await?;
    if active > max as usize {
        metrics::record_limit_rejection(tenant, "max_concurrent_runs");
        return Ok(Some(ServeError::TooManyRequests(format!(
            "tenant '{tenant}' already has {active} run(s) queued or running across the cluster \
             (limit max_concurrent_runs = {max})"
        ))));
    }
    Ok(None)
}

/// Runs for `tenant` that are queued, pending, running or sharded, counted
/// up to `cap`.
pub async fn active_runs(
    state: &ServerState,
    tenant: &str,
    cap: usize,
) -> Result<usize, ServeError> {
    let page = state
        .history()
        .list(&ListFilter {
            status: ACTIVE_STATUSES.to_vec(),
            tenant: Some(tenant.to_string()),
            limit: cap.max(1),
            ..Default::default()
        })
        .await
        .map_err(store_err)?;
    Ok(page.runs.len())
}

/// How many runs of `tenant` are queued, pending, running or sharded, for a
/// display: one grouped count, not a listing of whole run records (#1190,
/// SERVE-API-L12). Admission keeps [`active_runs`], which decides.
pub async fn active_run_count(state: &ServerState, tenant: &str) -> Result<usize, ServeError> {
    let counts = state
        .history()
        .count_by_status(&ListFilter {
            status: ACTIVE_STATUSES.to_vec(),
            tenant: Some(tenant.to_string()),
            ..Default::default()
        })
        .await
        .map_err(store_err)?;
    Ok(usize::try_from(counts.values().sum::<u64>()).unwrap_or(usize::MAX))
}

/// Persists an `oauth2_refresh` connection's rotated refresh token back into
/// its sealed record, so the next run — on any cluster instance — uses it.
struct ConnectionTokenStore {
    state: ServerState,
    tenant: String,
    name: String,
    /// The refresh token this provider last read or stored: what an
    /// unconditional `put` may replace (#1168 R265).
    last: std::sync::Mutex<Option<String>>,
}

impl std::fmt::Debug for ConnectionTokenStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionTokenStore")
            .field("tenant", &self.tenant)
            .field("name", &self.name)
            .finish()
    }
}

impl ConnectionTokenStore {
    /// `rec` re-sealed with the refresh token in `value`; `None` when `value`
    /// carries none.
    fn rotated(
        &self,
        mut rec: ConnectionRecord,
        mut spec: Value,
        value: &Value,
        retry: bool,
    ) -> Result<Option<ConnectionRecord>, FaucetError> {
        let Some(token) = value.get("refresh_token").and_then(Value::as_str) else {
            return Ok(None);
        };
        crate::secrets::registry::register_protected(token);
        if let Some(cfg) = spec.get_mut("config").and_then(Value::as_object_mut) {
            let old = cfg.insert("refresh_token".into(), Value::String(token.to_string()));
            // The rotated-away token is revoked; stop paying to scrub it.
            if let Some(Value::String(old)) = old
                && old != token
            {
                crate::secrets::registry::unregister(&old);
            }
        }
        let rt = self.state.tenants();
        let vault = rt
            .vault
            .as_ref()
            .ok_or_else(|| FaucetError::State("no vault key".into()))?;
        rec.sealed = vault.seal_for(&spec, &Vault::connection_context(&rec.tenant, &rec.name));
        rec.updated_at = Utc::now();
        // A refresh that succeeded proves the grant alive over a mark that raced it.
        if retry && rec.status == ConnectionStatus::NeedsReauth {
            rec.status = ConnectionStatus::Active;
            rec.reauth_reason = None;
        }
        Ok(Some(rec))
    }

    async fn store_rotated(
        &self,
        rec: ConnectionRecord,
        spec: Value,
        value: &Value,
    ) -> Result<bool, FaucetError> {
        replace_retrying(self.state.history().as_ref(), rec, |rec, retry| {
            self.rotated(rec, spec.clone(), value, retry)
        })
        .await
    }

    fn remember(&self, token: &str) {
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = Some(token.to_string());
    }

    async fn load(&self) -> Result<Option<(ConnectionRecord, Value)>, FaucetError> {
        let Some(rec) = self
            .state
            .history()
            .connection_get(&self.tenant, &self.name)
            .await
            .map_err(|e| FaucetError::State(e.to_string()))?
        else {
            return Ok(None);
        };
        let rt = self.state.tenants();
        let vault = rt
            .vault
            .as_ref()
            .ok_or_else(|| FaucetError::State("no vault key".into()))?;
        let spec = vault
            .open_for(
                &rec.sealed,
                &Vault::connection_context(&rec.tenant, &rec.name),
            )
            .map_err(FaucetError::State)?;
        Ok(Some((rec, spec)))
    }
}

#[faucet_core::async_trait]
impl StateStore for ConnectionTokenStore {
    async fn get(&self, _key: &str) -> Result<Option<Value>, FaucetError> {
        let token = self.load().await?.and_then(|(_, spec)| {
            spec.pointer("/config/refresh_token")
                .and_then(Value::as_str)
                .map(str::to_string)
        });
        if let Some(t) = &token {
            self.remember(t);
        }
        Ok(token.map(|t| serde_json::json!({ "refresh_token": t })))
    }

    /// An unconditional store, which the provider makes when it could not
    /// read the store before refreshing. It replaces only the grant this
    /// provider last saw: a reconnect that stored a new grant meanwhile (or
    /// another holder's newer rotation) is kept rather than overwritten with
    /// this provider's token (#1168 R265).
    async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError> {
        if value.get("refresh_token").and_then(Value::as_str).is_none() {
            return Ok(());
        }
        let last = self.last.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let stored = match last {
            Some(t) => {
                self.compare_and_put(key, Some(&serde_json::json!({ "refresh_token": t })), value)
                    .await?
            }
            None => match self.load().await? {
                Some((rec, spec)) => self.store_rotated(rec, spec, value).await?,
                None => return Ok(()),
            },
        };
        if !stored {
            tracing::info!(
                tenant = %self.tenant,
                connection = %self.name,
                "connection changed since it was read; not storing the rotated refresh token"
            );
        }
        Ok(())
    }

    fn supports_compare_and_put(&self) -> bool {
        true
    }

    async fn compare_and_put(
        &self,
        _key: &str,
        expected: Option<&Value>,
        value: &Value,
    ) -> Result<bool, FaucetError> {
        let Some((rec, spec)) = self.load().await? else {
            return Ok(false);
        };
        let stored = spec
            .pointer("/config/refresh_token")
            .and_then(Value::as_str);
        let wanted = expected.and_then(|v| v.get("refresh_token").and_then(Value::as_str));
        if stored != wanted {
            return Ok(false);
        }
        let done = self.store_rotated(rec, spec, value).await?;
        if done && let Some(t) = value.get("refresh_token").and_then(Value::as_str) {
            self.remember(t);
        }
        Ok(done)
    }

    async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
        Ok(())
    }
}

/// How many times a connection write is rebuilt after losing its
/// compare-and-set to a write that left the sealed grant as it was.
const REPLACE_RETRIES: usize = 3;

/// Write `build(read, false)` over `read` with a compare-and-set. When it
/// loses and the stored grant is still the one read (only metadata moved:
/// a generation, a status), rebuild on the fresh record with
/// `build(fresh, true)` and try again; otherwise the other write wins.
/// `build` returning `None` writes nothing.
async fn replace_retrying<F>(
    history: &dyn crate::serve::history::RunHistory,
    read: ConnectionRecord,
    mut build: F,
) -> Result<bool, FaucetError>
where
    F: FnMut(ConnectionRecord, bool) -> Result<Option<ConnectionRecord>, FaucetError>,
{
    let state_err = |e: crate::serve::history::HistoryError| FaucetError::State(e.to_string());
    let sealed = read.sealed.clone();
    let (tenant, name) = (read.tenant.clone(), read.name.clone());
    let mut current = read;
    let mut retry = false;
    for attempt in 0..=REPLACE_RETRIES {
        let since = current.updated_at;
        let Some(next) = build(current, retry)? else {
            return Ok(false);
        };
        if history
            .connection_replace(&next, since)
            .await
            .map_err(state_err)?
        {
            return Ok(true);
        }
        if attempt == REPLACE_RETRIES {
            break;
        }
        match history
            .connection_get(&tenant, &name)
            .await
            .map_err(state_err)?
        {
            Some(fresh) if fresh.sealed == sealed => current = fresh,
            _ => return Ok(false),
        }
        retry = true;
    }
    Ok(false)
}

/// Whether a provider failure means the grant is gone: the token endpoint
/// answered `401`, or `400` with `invalid_grant` (RFC 6749 §5.2 — revoked,
/// expired or already-rotated refresh token).
pub fn is_revoked(err: &FaucetError) -> bool {
    let FaucetError::Auth(msg) = err else {
        return false;
    };
    msg.contains("(HTTP 401)") || (msg.contains("(HTTP 400)") && msg.contains("invalid_grant"))
}

/// Wraps a connection's provider: a revoked grant marks the connection
/// `needs_reauth` (once per provider instance) and notifies the tenant.
///
/// Before declaring a refresh grant revoked it re-reads the stored
/// connection and tries once more with what is there (#789 SERVE-16):
/// another run or instance may have rotated the refresh token, which makes
/// the old one `invalid_grant` without the grant being gone.
struct ReauthWatch {
    inner: std::sync::RwLock<SharedAuthProvider>,
    /// [`spec_digest`] of the stored spec `inner` was built from: a revoked
    /// grant marks the connection only while it still holds that spec.
    built_from: std::sync::RwLock<String>,
    statuses: Vec<u16>,
    refreshes: bool,
    state: ServerState,
    tenant: String,
    name: String,
    fired: AtomicBool,
}

impl std::fmt::Debug for ReauthWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReauthWatch")
            .field("tenant", &self.tenant)
            .field("name", &self.name)
            .field("inner", &self.current())
            .finish()
    }
}

impl ReauthWatch {
    fn current(&self) -> SharedAuthProvider {
        Arc::clone(&self.inner.read().expect("reauth watch lock poisoned"))
    }

    /// Swap in a provider built from the stored connection. `false` when
    /// there is nothing newer to try.
    async fn reload(&self) -> bool {
        if !self.refreshes {
            return false;
        }
        let Ok(Some(rec)) = self
            .state
            .history()
            .connection_get(&self.tenant, &self.name)
            .await
        else {
            return false;
        };
        let Ok((spec, _)) = open_connection(&self.state.tenants(), &rec) else {
            return false;
        };
        match build_connection_inner(&self.state, &self.tenant, &self.name, &spec) {
            Ok(p) => {
                *self.inner.write().expect("reauth watch lock poisoned") = p;
                *self.built_from.write().expect("reauth watch lock poisoned") = spec_digest(&spec);
                true
            }
            Err(_) => false,
        }
    }

    async fn observe<T>(&self, r: Result<T, FaucetError>) -> Result<T, FaucetError> {
        if let Err(e) = &r
            && is_revoked(e)
            && !self.fired.swap(true, Ordering::SeqCst)
        {
            let reason = crate::secrets::registry::redact(&e.to_string()).into_owned();
            let built_from = self
                .built_from
                .read()
                .expect("reauth watch lock poisoned")
                .clone();
            mark_failed_grant(
                &self.state,
                &self.tenant,
                &self.name,
                &reason,
                Some(&built_from),
            )
            .await;
        }
        r
    }
}

/// Call `$op` on the current provider; on a revoked grant reload from the
/// store and call it once more before reporting.
macro_rules! with_reload {
    ($self:ident, |$p:ident| $op:expr) => {{
        let $p = $self.current();
        let first = $op;
        match first {
            Err(e) if is_revoked(&e) && $self.reload().await => {
                let $p = $self.current();
                $self.observe($op).await
            }
            other => $self.observe(other).await,
        }
    }};
}

#[faucet_core::async_trait]
impl AuthProvider for ReauthWatch {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        with_reload!(self, |p| p.credential().await)
    }

    async fn invalidate(&self, stale: &Credential) -> Result<Credential, FaucetError> {
        with_reload!(self, |p| p.invalidate(stale).await)
    }

    async fn sign_request(
        &self,
        method: &str,
        url: &str,
        query: &BTreeMap<String, String>,
    ) -> Result<Option<Credential>, FaucetError> {
        with_reload!(self, |p| p.sign_request(method, url, query).await)
    }

    async fn request_auth(
        &self,
        method: &str,
        url: &str,
        query: &BTreeMap<String, String>,
    ) -> Result<faucet_core::RequestAuth, FaucetError> {
        with_reload!(self, |p| p.request_auth(method, url, query).await)
    }

    fn reauth_statuses(&self) -> &[u16] {
        // The provider kind never changes on reload, so the first one's
        // statuses hold.
        &self.statuses
    }

    fn provider_name(&self) -> &'static str {
        self.current().provider_name()
    }
}

/// Mark a connection `needs_reauth`, audit it, count it, and notify the
/// tenant. Best-effort: a store failure is logged — the run already failed
/// with the provider's own error.
pub async fn mark_needs_reauth(state: &ServerState, tenant: &str, name: &str, reason: &str) {
    mark_failed_grant(state, tenant, name, reason, None).await;
}

/// [`mark_needs_reauth`] for the grant a provider built from the stored spec
/// with digest `built_from` failed with. When the stored connection now holds
/// other credentials (a repair completed before the failed request was
/// reported), the repaired connection is left as it is (#1168 R264). A stored
/// spec that cannot be opened is marked as before.
async fn mark_failed_grant(
    state: &ServerState,
    tenant: &str,
    name: &str,
    reason: &str,
    built_from: Option<&str>,
) {
    let history = state.history();
    let rt = state.tenants();
    let rec = match history.connection_get(tenant, name).await {
        Ok(Some(r)) => r,
        Ok(None) => return,
        Err(e) => {
            tracing::warn!(tenant, connection = name, error = %e, "could not read the connection to mark it needs_reauth");
            return;
        }
    };
    if rec.status == ConnectionStatus::NeedsReauth {
        return;
    }
    // Compare-and-set: a reconnect that stored fresh credentials since the
    // read wins, rather than being overwritten with the revoked ones.
    let marked = replace_retrying(history.as_ref(), rec, |mut rec, _| {
        if rec.status == ConnectionStatus::NeedsReauth {
            return Ok(None);
        }
        if let Some(built) = built_from
            && let Ok((stored, _)) = open_connection(&rt, &rec)
            && spec_digest(&stored) != built
        {
            return Ok(None);
        }
        rec.status = ConnectionStatus::NeedsReauth;
        rec.reauth_reason = Some(reason.to_string());
        rec.updated_at = Utc::now();
        rec.updated_by = "system:tenants".into();
        Ok(Some(rec))
    })
    .await;
    match marked {
        Ok(true) => {}
        Ok(false) => {
            tracing::info!(
                tenant,
                connection = name,
                "connection changed since the failed refresh; not marking it needs_reauth"
            );
            return;
        }
        Err(e) => {
            tracing::warn!(tenant, connection = name, error = %e, "could not mark the connection needs_reauth");
            return;
        }
    }
    tracing::warn!(
        tenant,
        connection = name,
        reason,
        "tenant connection needs re-authorization"
    );
    metrics::request_connection_gauge_refresh(state);
    let mut actor = AuthContext::system("tenants");
    actor.tenant = Some(tenant.to_string());
    crate::serve::audit::write_target(
        state,
        &actor,
        "connection.needs_reauth",
        format!("connection:{tenant}/{name}"),
        "ok",
    )
    .await;
    notify_tenant(
        state,
        tenant,
        crate::notify::NotifyEvent::connection_needs_reauth(tenant, name, reason),
    )
    .await;
}

fn notifications_context(tenant: &str) -> String {
    format!("notifications:{tenant}")
}

/// Store a tenant's `notifications:` list: sealed under the vault key, the
/// plain list left empty. An empty list needs no vault.
pub fn seal_notifications(
    rt: &TenantsRuntime,
    rec: &mut TenantRecord,
    list: Vec<Value>,
) -> Result<(), ServeError> {
    if list.is_empty() {
        rec.notifications = Vec::new();
        rec.notifications_sealed = None;
        return Ok(());
    }
    let vault = rt.require_vault()?;
    rec.notifications_sealed =
        Some(vault.seal_for(&Value::Array(list), &notifications_context(&rec.id)));
    rec.notifications = Vec::new();
    Ok(())
}

/// Seal every tenant's `notifications:` list still stored in clear (written
/// before lists were sealed), once a vault key is configured. Logged, never
/// fatal: a tenant that cannot be resealed keeps its plain list.
pub async fn reseal_plain_notifications(state: &ServerState) -> usize {
    let rt = state.tenants();
    if rt.vault.is_none() {
        return 0;
    }
    let tenants = match state.history().tenant_list().await {
        Ok(t) => t,
        Err(e) => {
            tracing::warn!(error = %e, "could not list tenants to seal their notifications");
            return 0;
        }
    };
    let mut sealed = 0;
    for mut rec in tenants {
        if rec.notifications.is_empty() || rec.notifications_sealed.is_some() {
            continue;
        }
        let list = std::mem::take(&mut rec.notifications);
        if seal_notifications(&rt, &mut rec, list).is_err() {
            continue;
        }
        match state.history().tenant_upsert(&rec).await {
            Ok(()) => sealed += 1,
            Err(e) => {
                tracing::warn!(tenant = %rec.id, error = %e, "could not seal the tenant's notifications")
            }
        }
    }
    if sealed > 0 {
        tracing::info!(
            tenants = sealed,
            "sealed tenant notifications stored in clear"
        );
    }
    sealed
}

/// A tenant's `notifications:` list in clear (a record written before
/// sealing keeps its plain list).
pub fn open_notifications(rt: &TenantsRuntime, rec: &TenantRecord) -> Result<Vec<Value>, String> {
    let Some(sealed) = &rec.notifications_sealed else {
        return Ok(rec.notifications.clone());
    };
    let vault = rt
        .vault
        .as_ref()
        .ok_or("the tenant's notifications are sealed and this server has no vault key")?;
    match vault.open_for(sealed, &notifications_context(&rec.id))? {
        Value::Array(list) => Ok(list),
        _ => Err("sealed notifications are not a list".into()),
    }
}

/// The `notifications:` list as an API response shows it: rule structure
/// kept, every string under a channel's `config` masked.
pub fn mask_notifications(list: &[Value]) -> Vec<Value> {
    fn mask(v: &mut Value) {
        match v {
            Value::String(s) => *s = "***".into(),
            Value::Array(a) => a.iter_mut().for_each(mask),
            Value::Object(o) => o.values_mut().for_each(mask),
            _ => {}
        }
    }
    list.iter()
        .cloned()
        .map(|mut rule| {
            if let Some(cfg) = rule.pointer_mut("/channel/config") {
                mask(cfg);
            }
            rule
        })
        .collect()
}

/// Emit an event through a tenant's own `notifications:` rules.
pub async fn notify_tenant(state: &ServerState, tenant: &str, event: crate::notify::NotifyEvent) {
    let Ok(Some(rec)) = state.history().tenant_get(tenant).await else {
        return;
    };
    let list = match open_notifications(&state.tenants(), &rec) {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!(tenant, error = %e, "tenant notifications skipped");
            return;
        }
    };
    let specs: Vec<crate::notify::NotificationSpec> =
        match serde_json::from_value(Value::Array(list)) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(tenant, error = %e, "tenant notifications are malformed; skipped");
                return;
            }
        };
    // Outside any run, so the tenant's private-network refusal rides the
    // notifier's own client.
    let policy = Some(std::sync::Arc::new(state.references().tenant_runtime()));
    match crate::notify::Notifier::from_specs_under(&specs, policy) {
        Ok(Some(n)) => n.emit(event).await,
        Ok(None) => {}
        Err(e) => tracing::warn!(tenant, error = %e, "tenant notifications skipped"),
    }
}

/// Validate a tenant's `notifications:` list the way a config's is.
pub fn validate_notifications(list: &[Value]) -> Result<(), String> {
    let specs: Vec<crate::notify::NotificationSpec> =
        serde_json::from_value(Value::Array(list.to_vec()))
            .map_err(|e| format!("notifications: {e}"))?;
    crate::notify::Notifier::from_specs(&specs)
        .map(|_| ())
        .map_err(|e| format!("notifications: {e}"))
}

/// Refuse a tenant `notifications:` list whose channel URLs the tenant
/// private-network refusal does not allow (a literal private or loopback
/// host, or a name that resolves to one), so the server never sends a
/// tenant's notification into its own network. A URL whose host is still a
/// `${…}` token is judged when it is sent, by the notifier's own policy.
#[cfg(feature = "notify")]
pub fn screen_notifications(state: &ServerState, list: &[Value]) -> Result<(), String> {
    let specs: Vec<crate::notify::NotificationSpec> =
        serde_json::from_value(Value::Array(list.to_vec()))
            .map_err(|e| format!("notifications: {e}"))?;
    let policy = state.references().tenant_runtime();
    let mut refused = Vec::new();
    for s in &specs {
        let Some(url) = s.channel.target_url() else {
            continue;
        };
        if let Err(e) = crate::serve::load::check_url_resolving(&policy, url) {
            refused.push(format!(
                "notifications `{}` ({}): {}",
                s.name,
                s.channel.kind(),
                e.reason
            ));
        }
    }
    if refused.is_empty() {
        return Ok(());
    }
    refused.sort();
    Err(format!(
        "a tenant's notification channels may not send into the server's private network: {}; \
         the operator can allow a host with --tenant-allow-internal-host",
        refused.join("; ")
    ))
}

/// What deleting a tenant removed.
#[derive(Debug, Default, serde::Serialize)]
pub struct DeleteReport {
    pub runs: usize,
    pub usage_records: usize,
    pub change_requests: usize,
    pub state_keys_deleted: usize,
    /// Data Movement Catalog rows recorded by the tenant's runs (#789
    /// SERVE-51): datasets only the tenant touched, lineage edges and config
    /// snapshots.
    pub catalog_datasets: usize,
    pub catalog_edges: usize,
    pub catalog_config_snapshots: usize,
    /// Versions of the tenant's own data-flow policy (#1043).
    pub policy_versions: u64,
    /// The tenant's feeds, purged from their stores with their events,
    /// positions and tokens (#1034).
    #[serde(default)]
    pub feeds: usize,
    /// `dataset_updated` trigger states kept for the tenant (its position and
    /// dataset URIs), deleted so a tenant re-created under the same id starts
    /// fresh (#1190, DSTRIG-L6).
    #[serde(default)]
    pub trigger_state: usize,
    /// State keys that could not be deleted, with why. The tenant is deleted
    /// anyway; these keys are left for the operator.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub state_keys_not_deleted: Vec<String>,
}

/// Undo the suspension a refused delete set — only while the record is
/// still exactly what the delete wrote. A record someone changed meanwhile
/// (a limits edit, a deliberate suspension) is left as it is: the delete
/// never writes an older snapshot over it.
async fn reopen_admission(
    state: &ServerState,
    tenant: &str,
    before: &TenantRecord,
) -> Result<(), ServeError> {
    let history = state.history();
    let mut closed = before.clone();
    closed.suspended = true;
    if !history
        .tenant_replace(&closed, before)
        .await
        .map_err(store_err)?
        && history
            .tenant_get(tenant)
            .await
            .map_err(store_err)?
            .is_some()
    {
        tracing::warn!(
            tenant,
            "tenant changed while its delete was refused; leaving it suspended for review"
        );
    }
    Ok(())
}

/// Delete a tenant and everything it owns in faucet: its runs, usage
/// records, change requests, catalog rows, state keys, connections and
/// connect sessions.
/// Destination data is never touched. Refused while a run is active.
pub async fn delete_tenant(state: &ServerState, tenant: &str) -> Result<DeleteReport, ServeError> {
    let rec = get_tenant(state, tenant).await?;
    if active_runs(state, tenant, 1).await? > 0 {
        return Err(ServeError::Conflict(format!(
            "tenant '{tenant}' has runs queued or running; cancel them before deleting it"
        )));
    }
    // Close admission before deleting: suspend the tenant (every instance's
    // admission refuses it from here on), wait out an admission already
    // holding the lock, then check again with any run it admitted recorded.
    let history = state.history();
    if !rec.suspended {
        let mut closed = rec.clone();
        closed.suspended = true;
        history.tenant_upsert(&closed).await.map_err(store_err)?;
    }
    let lock = state
        .tenants()
        .admission
        .entry(tenant.to_string())
        .or_default()
        .clone();
    let _admission = lock.lock_owned().await;
    if active_runs(state, tenant, 1).await? > 0 {
        if !rec.suspended {
            reopen_admission(state, tenant, &rec).await?;
        }
        return Err(ServeError::Conflict(format!(
            "tenant '{tenant}' has runs queued or running; cancel them before deleting it"
        )));
    }
    let mut report = DeleteReport::default();

    let mut run_ids = Vec::new();
    let mut cursor = None;
    loop {
        let page = history
            .list(&ListFilter {
                tenant: Some(tenant.to_string()),
                limit: 500,
                cursor: cursor.clone(),
                ..Default::default()
            })
            .await
            .map_err(store_err)?;
        run_ids.extend(page.runs.into_iter().map(|r| r.run_id));
        match page.next_cursor {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    report.usage_records = history
        .usage_delete_runs(&run_ids)
        .await
        .map_err(store_err)?
        + history
            .usage_delete_tenant(tenant)
            .await
            .map_err(store_err)?;
    // Everything keyed by a run goes before the run records themselves: a
    // retry after a failure here enumerates the runs again, so it still finds
    // their logs, shipping state and catalog entries (#1168 R266).
    // Concurrency 8 over chunks of 500 runs: the same statements as a serial
    // walk, so a crash part-way leaves what a retry enumerates again (#1190,
    // SERVE-API-L32).
    use futures::StreamExt as _;
    for chunk in run_ids.chunks(DELETE_CHUNK) {
        let done: Vec<Result<(), ServeError>> = futures::stream::iter(chunk.to_vec())
            .map(|id| {
                let history = history.clone();
                async move {
                    history
                        .delete_run_logs_through(&id, u64::MAX - 1)
                        .await
                        .map_err(store_err)?;
                    history.log_ship_forget(&id).await.map_err(store_err)
                }
            })
            .buffer_unordered(DELETE_CONCURRENCY)
            .collect()
            .await;
        done.into_iter().collect::<Result<Vec<_>, _>>()?;
    }

    let purged = history
        .catalog_purge(
            &faucet_core::StateKey::pipeline(tenant).children_prefix(),
            &run_ids,
        )
        .await
        .map_err(store_err)?;
    report.catalog_datasets = purged.datasets;
    report.catalog_edges = purged.edges;
    report.catalog_config_snapshots = purged.config_snapshots;

    for chunk in run_ids.chunks(DELETE_CHUNK) {
        let done: Vec<Result<bool, ServeError>> = futures::stream::iter(chunk.to_vec())
            .map(|id| {
                let history = history.clone();
                async move {
                    Ok(matches!(
                        history.delete(&id).await.map_err(store_err)?,
                        crate::serve::history::DeleteOutcome::Deleted
                    ))
                }
            })
            .buffer_unordered(DELETE_CONCURRENCY)
            .collect()
            .await;
        for deleted in done {
            if deleted? {
                report.runs += 1;
            }
        }
    }

    // Change requests, 500 at a time: a deleted page is gone from the next
    // listing, and a page that deletes nothing ends the walk.
    loop {
        let changes = history
            .change_list(&crate::serve::changes::ChangeListFilter {
                tenant: Some(tenant.to_string()),
                limit: DELETE_CHUNK,
                ..Default::default()
            })
            .await
            .map_err(store_err)?;
        let listed = changes.len();
        let mut removed = 0usize;
        for c in changes {
            if history.change_delete(&c.id).await.map_err(store_err)? {
                removed += 1;
            }
        }
        report.change_requests += removed;
        if removed == 0 || listed < DELETE_CHUNK {
            break;
        }
    }
    report.policy_versions = history
        .policy_versions_delete(&crate::serve::history::policies::tenant_scope(tenant))
        .await
        .map_err(store_err)?;

    // Feeds leave their stores before their definitions go (#1034).
    #[cfg(feature = "feeds")]
    {
        report.feeds = crate::serve::feeds::service::purge_tenant(state, tenant)
            .await
            .map_err(|e| ServeError::Unavailable(format!("purging the tenant's feeds: {e}")))?;
    }

    // Every dataset trigger's state for this tenant in the store, not only
    // the triggers this replica's file names (another replica's file, or a
    // trigger since removed, may have written one). A trigger name never
    // holds `:`, so `<name>:<tenant>` splits unambiguously.
    #[cfg(feature = "triggers")]
    {
        report.trigger_state += delete_dataset_trigger_state(history.as_ref(), tenant)
            .await
            .map_err(store_err)?;
    }

    let rt = state.tenants();
    // One state store per distinct recorded spec, not one per key.
    let mut stores: std::collections::HashMap<
        Option<String>,
        Result<Arc<dyn faucet_core::StateStore>, String>,
    > = std::collections::HashMap::new();
    for r in history.tenant_state_refs(tenant).await.map_err(store_err)? {
        if !stores.contains_key(&r.spec) {
            let built = open_state_store(rt.vault.as_deref(), &r).await;
            stores.insert(r.spec.clone(), built);
        }
        let outcome = match &stores[&r.spec] {
            Ok(store) => delete_state_key(store.as_ref(), &r).await,
            Err(why) => Err(why.clone()),
        };
        match outcome {
            Ok(()) => report.state_keys_deleted += 1,
            Err(why) => report
                .state_keys_not_deleted
                .push(format!("{}: {why}", r.key)),
        }
    }

    history.tenant_delete(tenant).await.map_err(store_err)?;
    secrets::clear_tenant(tenant);
    metrics::request_connection_gauge_refresh(state);
    Ok(report)
}

/// Delete one recorded state key and its markers from the store it lives in.
/// Delete the dataset-trigger state of `tenant` under every trigger name in
/// the settings store; returns how many keys went.
#[cfg(feature = "triggers")]
async fn delete_dataset_trigger_state(
    history: &dyn crate::serve::history::RunHistory,
    tenant: &str,
) -> Result<usize, crate::serve::history::HistoryError> {
    let prefix = crate::serve::triggers::dataset_state::STATE_PREFIX;
    let mut deleted = 0;
    for (key, _) in history.meta_list(prefix).await? {
        let Some((name, owner)) = key
            .strip_prefix(prefix)
            .and_then(|rest| rest.split_once(':'))
        else {
            continue;
        };
        if owner == tenant && !name.is_empty() {
            history.meta_delete(&key).await?;
            deleted += 1;
        }
    }
    Ok(deleted)
}

/// The state store a recorded spec names.
async fn open_state_store(
    vault: Option<&Vault>,
    r: &TenantStateRef,
) -> Result<Arc<dyn faucet_core::StateStore>, String> {
    let spec = decode_state_spec(vault, r.spec.as_deref(), &r.tenant)?;
    crate::state::build_state_store(&spec)
        .await
        .map_err(|e| format!("building its state store: {e}"))
}

/// Runs deleted at once, and runs per chunk, when a tenant is deleted.
const DELETE_CONCURRENCY: usize = 8;
const DELETE_CHUNK: usize = 500;

async fn delete_state_key(
    store: &dyn faucet_core::StateStore,
    r: &TenantStateRef,
) -> Result<(), String> {
    let mut keys = vec![r.key.clone()];
    let base = faucet_core::StateKey::from_rendered(r.key.as_str());
    keys.extend(
        MARKER_SUFFIXES
            .iter()
            .map(|s| base.clone().with_suffix(s.clone()).render()),
    );
    let rollback_index = base
        .clone()
        .with_suffix(faucet_core::KeySuffix::RollbackIndex)
        .render();
    if let Ok(Some(index)) = store.get(&rollback_index).await
        && let Some(runs) = index.get("runs").and_then(Value::as_array)
    {
        keys.extend(runs.iter().filter_map(Value::as_str).map(|id| {
            base.clone()
                .with_suffix(faucet_core::KeySuffix::RollbackRun(id.to_owned()))
                .render()
        }));
    }
    for k in keys {
        store
            .delete(&k)
            .await
            .map_err(|e| format!("deleting {k}: {e}"))?;
    }
    Ok(())
}

/// The binding context of a tenant's recorded state-store specs.
fn state_context(tenant: &str) -> String {
    format!("state:{tenant}")
}

fn decode_state_spec(
    vault: Option<&Vault>,
    stored: Option<&str>,
    tenant: &str,
) -> Result<crate::config::StateStoreSpec, String> {
    let Some(stored) = stored else {
        return Err("its state store was not recorded (no vault key when it ran)".into());
    };
    let value = if let Some(sealed) = stored.strip_prefix("sealed:") {
        vault
            .ok_or("its store spec is sealed and this server has no vault key")?
            .open_for(sealed, &state_context(tenant))?
    } else if let Some(plain) = stored.strip_prefix("plain:") {
        serde_json::from_str(plain).map_err(|e| e.to_string())?
    } else {
        return Err("unrecognized stored state spec".into());
    };
    serde_json::from_value(value).map_err(|e| format!("stored state spec: {e}"))
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    const TEST_VAULT_KEY: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn a_store_error_maps_to_a_serve_error_naming_the_tenant_store() {
        let err = store_err(crate::serve::history::HistoryError::Backend("boom".into()));
        assert!(format!("{err:?}").contains("boom"), "{err:?}");
    }

    use crate::serve::history::RunRecord;

    fn tenant(id: &str) -> TenantRecord {
        let now = Utc::now();
        TenantRecord {
            id: id.into(),
            name: None,
            labels: BTreeMap::new(),
            limits: Default::default(),
            notifications: Vec::new(),
            notifications_sealed: None,
            suspended: false,
            created_at: now,
            updated_at: now,
            created_by: "t".into(),
        }
    }

    fn conn(vault: &Vault, tenant: &str, name: &str, spec: Value) -> ConnectionRecord {
        let now = Utc::now();
        ConnectionRecord {
            tenant: tenant.into(),
            name: name.into(),
            provider_type: spec["type"].as_str().unwrap_or("static").into(),
            connect_provider: None,
            sealed: vault.seal_for(&spec, &Vault::connection_context(tenant, name)),
            status: ConnectionStatus::Active,
            reauth_reason: None,
            created_at: now,
            updated_at: now,
            updated_by: "t".into(),
            generation: crate::serve::history::tenants::new_generation(),
        }
    }

    #[tokio::test]
    async fn a_tenant_run_unescapes_config_authored_auth_like_faucet_run() {
        let build = catalog_builder(
            crate::serve::test_support::test_state(),
            "acme".into(),
            BTreeSet::new(),
        );
        let specs = std::collections::HashMap::from([(
            "idp".to_string(),
            serde_json::json!({"type": "static", "config": {"token": "abc$${x}"}}),
        )]);
        let catalog = build(Some(&specs)).unwrap();
        let cred = catalog["idp"].credential().await.unwrap();
        assert_eq!(cred, faucet_core::Credential::Bearer("abc${x}".into()));
        let cli = crate::auth_catalog::build_auth_catalog(Some(&specs)).unwrap();
        assert_eq!(cli["idp"].credential().await.unwrap(), cred);
    }

    fn state_with_vault() -> (ServerState, Arc<Vault>) {
        let state = crate::serve::test_support::test_state();
        state.set_tenants(TenantsRuntime::new(
            Some(Vault::new(TEST_VAULT_KEY, &[]).unwrap()),
            Default::default(),
        ));
        let v = state.tenants().vault.clone().unwrap();
        (state, v)
    }

    /// #1190 SERVE-API-L25: a connection sealed under another key blocks only
    /// the rows that name it; the tenant's other connections still open.
    #[tokio::test]
    async fn an_unopenable_connection_blocks_only_its_own_name() {
        let (state, v) = state_with_vault();
        state
            .history()
            .tenant_insert(&tenant("acme"))
            .await
            .unwrap();
        let good = serde_json::json!({"type": "static", "config": {"token": "abcdefgh-good"}});
        state
            .history()
            .connection_upsert(&conn(&v, "acme", "good", good))
            .await
            .unwrap();
        let other = Vault::new("fedcba9876543210fedcba9876543210", &[]).unwrap();
        let bad = serde_json::json!({"type": "static", "config": {"token": "abcdefgh-bad"}});
        state
            .history()
            .connection_upsert(&conn(&other, "acme", "bad", bad))
            .await
            .unwrap();
        let scope = scope(&state, "acme").await.expect("the tenant still loads");
        assert!(scope.connections.contains_key("good"));
        assert!(!scope.connections.contains_key("bad"));
        let why = scope.blocked.get("bad").expect("the bad one is blocked");
        assert!(why.contains("cannot be opened"), "{why}");
        assert!(!why.contains("abcdefgh"), "no secret in the reason: {why}");
    }

    /// Reads a connection as it was before a concurrent reconnect.
    struct StaleConnectionReads(crate::serve::history::memory::MemoryHistory);

    #[async_trait::async_trait]
    impl crate::serve::history::RunHistory for StaleConnectionReads {
        async fn claim_idempotency(
            &self,
            k: &str,
            f: &str,
            r: &str,
            w: std::time::Duration,
        ) -> Result<crate::serve::history::Claim, crate::serve::history::HistoryError> {
            self.0.claim_idempotency(k, f, r, w).await
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), crate::serve::history::HistoryError> {
            self.0.upsert(rec).await
        }
        async fn get(
            &self,
            id: &str,
        ) -> Result<Option<RunRecord>, crate::serve::history::HistoryError> {
            self.0.get(id).await
        }
        async fn list(
            &self,
            f: &crate::serve::history::ListFilter,
        ) -> Result<crate::serve::history::ListPage, crate::serve::history::HistoryError> {
            self.0.list(f).await
        }
        async fn delete(
            &self,
            id: &str,
        ) -> Result<crate::serve::history::DeleteOutcome, crate::serve::history::HistoryError>
        {
            self.0.delete(id).await
        }
        async fn purge_expired(
            &self,
            d: std::time::Duration,
        ) -> Result<usize, crate::serve::history::HistoryError> {
            self.0.purge_expired(d).await
        }
        async fn recover_orphans(&self) -> Result<usize, crate::serve::history::HistoryError> {
            Ok(0)
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn connection_get(
            &self,
            tenant: &str,
            name: &str,
        ) -> Result<Option<ConnectionRecord>, crate::serve::history::HistoryError> {
            Ok(self.0.connection_get(tenant, name).await?.map(|mut c| {
                c.updated_at -= chrono::Duration::seconds(1);
                c.status = ConnectionStatus::Active;
                c
            }))
        }
        async fn connection_replace(
            &self,
            c: &ConnectionRecord,
            expected: chrono::DateTime<Utc>,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            self.0.connection_replace(c, expected).await
        }
    }

    #[tokio::test]
    async fn a_reconnect_since_the_failed_refresh_is_not_overwritten() {
        let mem =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60));
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let fresh = conn(
            &v,
            "acme",
            "crm",
            serde_json::json!({"type": "static", "config": {"token": "new"}}),
        );
        crate::serve::history::RunHistory::connection_upsert(&mem, &fresh)
            .await
            .unwrap();
        let history =
            Arc::new(StaleConnectionReads(mem)) as Arc<dyn crate::serve::history::RunHistory>;
        let state = ServerState::new(
            &crate::serve::test_support::test_config(),
            None,
            tokio_util::sync::CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        mark_needs_reauth(&state, "acme", "crm", "invalid_grant").await;
        let stored = history
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.sealed, fresh.sealed,
            "the reconnect's credentials stay"
        );
        assert!(stored.reauth_reason.is_none());
    }

    #[tokio::test]
    async fn a_rotated_token_is_not_stored_over_a_connection_changed_since_it_was_read() {
        let mem =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60));
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let original = conn(
            &v,
            "acme",
            "crm",
            serde_json::json!({"type": "oauth2_refresh", "config": {"refresh_token": "rt1"}}),
        );
        crate::serve::history::RunHistory::connection_upsert(&mem, &original)
            .await
            .unwrap();
        let history =
            Arc::new(StaleConnectionReads(mem)) as Arc<dyn crate::serve::history::RunHistory>;
        let state = ServerState::new(
            &crate::serve::test_support::test_config(),
            None,
            tokio_util::sync::CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        state.set_tenants(TenantsRuntime::new(
            Some(Vault::new(TEST_VAULT_KEY, &[]).unwrap()),
            Default::default(),
        ));
        let store = ConnectionTokenStore {
            state: state.clone(),
            tenant: "acme".into(),
            name: "crm".into(),
            last: Default::default(),
        };
        store
            .put("k", &serde_json::json!({"refresh_token": "rt2"}))
            .await
            .unwrap();
        let stored = history
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.sealed, original.sealed, "nothing was written");
    }

    #[tokio::test]
    async fn a_token_rotation_keeps_the_connection_generation() {
        let (state, v) = state_with_vault();
        let original = conn(
            &v,
            "acme",
            "crm",
            serde_json::json!({"type": "oauth2_refresh", "config": {"refresh_token": "rt1"}}),
        );
        state.history().connection_upsert(&original).await.unwrap();
        let store = ConnectionTokenStore {
            state: state.clone(),
            tenant: "acme".into(),
            name: "crm".into(),
            last: Default::default(),
        };
        store
            .put("k", &serde_json::json!({"refresh_token": "rt2"}))
            .await
            .unwrap();
        let stored = state
            .history()
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        assert_ne!(stored.sealed, original.sealed);
        assert_eq!(stored.generation, original.generation);
    }

    /// A memory history where another writer replaces the connection just
    /// before the first compare-and-set lands.
    struct RacingWrite {
        mem: crate::serve::history::memory::MemoryHistory,
        racer: std::sync::Mutex<Option<ConnectionRecord>>,
    }

    #[async_trait::async_trait]
    impl crate::serve::history::RunHistory for RacingWrite {
        async fn claim_idempotency(
            &self,
            k: &str,
            f: &str,
            r: &str,
            w: std::time::Duration,
        ) -> Result<crate::serve::history::Claim, crate::serve::history::HistoryError> {
            self.mem.claim_idempotency(k, f, r, w).await
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), crate::serve::history::HistoryError> {
            self.mem.upsert(rec).await
        }
        async fn get(
            &self,
            id: &str,
        ) -> Result<Option<RunRecord>, crate::serve::history::HistoryError> {
            self.mem.get(id).await
        }
        async fn list(
            &self,
            f: &crate::serve::history::ListFilter,
        ) -> Result<crate::serve::history::ListPage, crate::serve::history::HistoryError> {
            self.mem.list(f).await
        }
        async fn delete(
            &self,
            id: &str,
        ) -> Result<crate::serve::history::DeleteOutcome, crate::serve::history::HistoryError>
        {
            self.mem.delete(id).await
        }
        async fn purge_expired(
            &self,
            d: std::time::Duration,
        ) -> Result<usize, crate::serve::history::HistoryError> {
            self.mem.purge_expired(d).await
        }
        async fn recover_orphans(&self) -> Result<usize, crate::serve::history::HistoryError> {
            Ok(0)
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn connection_get(
            &self,
            tenant: &str,
            name: &str,
        ) -> Result<Option<ConnectionRecord>, crate::serve::history::HistoryError> {
            self.mem.connection_get(tenant, name).await
        }
        async fn connection_upsert(
            &self,
            c: &ConnectionRecord,
        ) -> Result<(), crate::serve::history::HistoryError> {
            self.mem.connection_upsert(c).await
        }
        async fn connection_replace(
            &self,
            c: &ConnectionRecord,
            expected: chrono::DateTime<Utc>,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            let racer = self.racer.lock().unwrap().take();
            if let Some(racer) = racer {
                self.mem.connection_upsert(&racer).await?;
            }
            self.mem.connection_replace(c, expected).await
        }
    }

    /// A state over `original`, where `race(original)` lands just before the
    /// first compare-and-set.
    async fn raced(
        original: &ConnectionRecord,
        race: impl FnOnce(ConnectionRecord) -> ConnectionRecord,
    ) -> ServerState {
        let mem =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60));
        crate::serve::history::RunHistory::connection_upsert(&mem, original)
            .await
            .unwrap();
        let history = Arc::new(RacingWrite {
            mem,
            racer: std::sync::Mutex::new(Some(race(original.clone()))),
        });
        let state = ServerState::new(
            &crate::serve::test_support::test_config(),
            None,
            tokio_util::sync::CancellationToken::new(),
            history,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        state.set_tenants(TenantsRuntime::new(
            Some(Vault::new(TEST_VAULT_KEY, &[]).unwrap()),
            Default::default(),
        ));
        state
    }

    fn refresh_conn(v: &Vault, token: &str) -> ConnectionRecord {
        let mut c = conn(
            v,
            "acme",
            "crm",
            serde_json::json!({"type": "oauth2_refresh", "config": {"refresh_token": token}}),
        );
        c.generation = String::new();
        c
    }

    fn backfilled(c: ConnectionRecord) -> ConnectionRecord {
        ConnectionRecord {
            generation: "g-backfill".into(),
            updated_at: c.updated_at + chrono::Duration::milliseconds(1),
            ..c
        }
    }

    async fn stored_token(state: &ServerState) -> (ConnectionRecord, String) {
        let rec = state
            .history()
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        let (spec, _) = open_connection(&state.tenants(), &rec).unwrap();
        let token = spec["config"]["refresh_token"]
            .as_str()
            .unwrap()
            .to_string();
        (rec, token)
    }

    fn token_store(state: &ServerState) -> ConnectionTokenStore {
        ConnectionTokenStore {
            state: state.clone(),
            tenant: "acme".into(),
            name: "crm".into(),
            last: Default::default(),
        }
    }

    #[tokio::test]
    async fn a_rotation_that_read_before_the_generation_was_assigned_keeps_it_and_stores_the_token()
    {
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let original = refresh_conn(&v, "rt1");
        let state = raced(&original, backfilled).await;
        token_store(&state)
            .put("k", &serde_json::json!({"refresh_token": "rt2"}))
            .await
            .unwrap();
        let (rec, token) = stored_token(&state).await;
        assert_eq!(token, "rt2");
        assert_eq!(rec.generation, "g-backfill");

        let state = raced(&original, backfilled).await;
        assert!(
            token_store(&state)
                .compare_and_put(
                    "k",
                    Some(&serde_json::json!({"refresh_token": "rt1"})),
                    &serde_json::json!({"refresh_token": "rt3"}),
                )
                .await
                .unwrap()
        );
        let (rec, token) = stored_token(&state).await;
        assert_eq!(token, "rt3");
        assert_eq!(rec.generation, "g-backfill");
    }

    #[tokio::test]
    async fn a_reauth_mark_that_raced_a_generation_backfill_still_lands() {
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let original = refresh_conn(&v, "rt1");
        let state = raced(&original, backfilled).await;
        mark_needs_reauth(&state, "acme", "crm", "invalid_grant").await;
        let (rec, _) = stored_token(&state).await;
        assert_eq!(rec.status, ConnectionStatus::NeedsReauth);
        assert_eq!(rec.reauth_reason.as_deref(), Some("invalid_grant"));
        assert_eq!(rec.generation, "g-backfill");

        let state = raced(&original, |c| ConnectionRecord {
            status: ConnectionStatus::NeedsReauth,
            reauth_reason: Some("first".into()),
            ..backfilled(c)
        })
        .await;
        mark_needs_reauth(&state, "acme", "crm", "second").await;
        let (rec, _) = stored_token(&state).await;
        assert_eq!(rec.reauth_reason.as_deref(), Some("first"));
    }

    #[tokio::test]
    async fn a_successful_rotation_after_a_racing_reauth_mark_leaves_the_connection_active() {
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let original = refresh_conn(&v, "rt1");
        let state = raced(&original, |c| ConnectionRecord {
            status: ConnectionStatus::NeedsReauth,
            reauth_reason: Some("invalid_grant".into()),
            updated_at: c.updated_at + chrono::Duration::milliseconds(1),
            ..c
        })
        .await;
        token_store(&state)
            .put("k", &serde_json::json!({"refresh_token": "rt2"}))
            .await
            .unwrap();
        let (rec, token) = stored_token(&state).await;
        assert_eq!(token, "rt2");
        assert_eq!(rec.status, ConnectionStatus::Active);
        assert!(rec.reauth_reason.is_none());
    }

    #[tokio::test]
    async fn a_rotation_loses_to_a_reconnect() {
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let original = refresh_conn(&v, "rt1");
        let reconnect = refresh_conn(&v, "rt-reconnected");
        let state = raced(&original, |c| ConnectionRecord {
            sealed: reconnect.sealed.clone(),
            updated_at: c.updated_at + chrono::Duration::milliseconds(1),
            ..c
        })
        .await;
        token_store(&state)
            .put("k", &serde_json::json!({"refresh_token": "rt2"}))
            .await
            .unwrap();
        let (_, token) = stored_token(&state).await;
        assert_eq!(token, "rt-reconnected");
        let state = raced(&original, |c| ConnectionRecord {
            sealed: reconnect.sealed.clone(),
            updated_at: c.updated_at + chrono::Duration::milliseconds(1),
            ..c
        })
        .await;
        mark_needs_reauth(&state, "acme", "crm", "invalid_grant").await;
        let (rec, _) = stored_token(&state).await;
        assert_eq!(rec.status, ConnectionStatus::Active);
    }

    #[tokio::test]
    async fn over_limit_counts_runs_already_recorded_across_the_cluster() {
        let (state, _) = state_with_vault();
        let mut t = tenant("acme");
        state.history().tenant_upsert(&t).await.unwrap();
        assert!(
            over_limit(&state, "acme").await.unwrap().is_none(),
            "no limit"
        );
        t.limits.max_concurrent_runs = Some(1);
        state.history().tenant_upsert(&t).await.unwrap();
        for id in ["r1", "r2"] {
            let mut rec = RunRecord::queued(id.into(), None, Default::default(), None, Utc::now());
            rec.tenant = Some("acme".into());
            state.history().upsert(&rec).await.unwrap();
            state.history().tenant_run_link(id, "acme").await.unwrap();
        }
        let refusal = over_limit(&state, "acme")
            .await
            .unwrap()
            .expect("two runs, limit one");
        let ServeError::TooManyRequests(msg) = refusal else {
            panic!("a run past the limit is a 429: {refusal:?}");
        };
        assert!(msg.contains("across the cluster"), "{msg}");
        assert!(msg.contains("already has 2 run(s)"), "{msg}");
        t.limits.max_concurrent_runs = Some(5);
        state.history().tenant_upsert(&t).await.unwrap();
        assert!(over_limit(&state, "acme").await.unwrap().is_none());
    }

    /// The post-record re-check backs a run out when the tenant was
    /// suspended or deleted (by a delete on another instance) meanwhile.
    #[tokio::test]
    async fn over_limit_refuses_a_suspended_or_deleted_tenant() {
        let (state, _) = state_with_vault();
        let mut t = tenant("acme");
        t.suspended = true;
        state.history().tenant_upsert(&t).await.unwrap();
        let refusal = over_limit(&state, "acme")
            .await
            .unwrap()
            .expect("suspended");
        // The status admission gives, not a 429 that tells the client (or a
        // trigger fan-out) to retry a refusal no retry can clear.
        let ServeError::Conflict(msg) = refusal else {
            panic!("a suspended tenant is a 409: {refusal:?}");
        };
        assert!(msg.contains("is suspended"), "{msg}");
        let refusal = over_limit(&state, "gone").await.unwrap().expect("deleted");
        assert!(
            matches!(refusal, ServeError::NotFound),
            "a deleted tenant is a 404: {refusal:?}"
        );
    }

    /// A refused delete lifts only its own suspension, and never writes its
    /// starting snapshot over a record someone changed meanwhile.
    #[tokio::test]
    async fn a_refused_delete_does_not_revert_a_concurrent_edit() {
        let (state, _) = state_with_vault();
        let t = tenant("acme");
        state.history().tenant_upsert(&t).await.unwrap();
        // Untouched since the delete suspended it: the suspension is lifted.
        let mut closed = t.clone();
        closed.suspended = true;
        state.history().tenant_upsert(&closed).await.unwrap();
        reopen_admission(&state, "acme", &t).await.unwrap();
        let now = state.history().tenant_get("acme").await.unwrap().unwrap();
        assert!(!now.suspended);
        // Edited meanwhile: left as it is.
        let mut edited = closed.clone();
        edited.limits.max_concurrent_runs = Some(3);
        state.history().tenant_upsert(&edited).await.unwrap();
        reopen_admission(&state, "acme", &t).await.unwrap();
        let now = state.history().tenant_get("acme").await.unwrap().unwrap();
        assert_eq!(now, edited);
        // Gone: nothing is written back.
        state.history().tenant_delete("acme").await.unwrap();
        reopen_admission(&state, "acme", &t).await.unwrap();
        assert!(state.history().tenant_get("acme").await.unwrap().is_none());
    }

    /// Commits an edit to the tenant right after every read of it, the way
    /// an admin's change on another instance lands between a read and the
    /// write that follows it.
    struct EditAfterRead(crate::serve::history::memory::MemoryHistory, AtomicBool);

    #[async_trait::async_trait]
    impl crate::serve::history::RunHistory for EditAfterRead {
        async fn claim_idempotency(
            &self,
            k: &str,
            f: &str,
            r: &str,
            w: std::time::Duration,
        ) -> Result<crate::serve::history::Claim, crate::serve::history::HistoryError> {
            self.0.claim_idempotency(k, f, r, w).await
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), crate::serve::history::HistoryError> {
            self.0.upsert(rec).await
        }
        async fn get(
            &self,
            id: &str,
        ) -> Result<Option<RunRecord>, crate::serve::history::HistoryError> {
            self.0.get(id).await
        }
        async fn list(
            &self,
            f: &crate::serve::history::ListFilter,
        ) -> Result<crate::serve::history::ListPage, crate::serve::history::HistoryError> {
            self.0.list(f).await
        }
        async fn delete(
            &self,
            id: &str,
        ) -> Result<crate::serve::history::DeleteOutcome, crate::serve::history::HistoryError>
        {
            self.0.delete(id).await
        }
        async fn purge_expired(
            &self,
            d: std::time::Duration,
        ) -> Result<usize, crate::serve::history::HistoryError> {
            self.0.purge_expired(d).await
        }
        async fn recover_orphans(&self) -> Result<usize, crate::serve::history::HistoryError> {
            Ok(0)
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn tenant_upsert(
            &self,
            t: &TenantRecord,
        ) -> Result<(), crate::serve::history::HistoryError> {
            self.0.tenant_upsert(t).await
        }
        async fn tenant_get(
            &self,
            id: &str,
        ) -> Result<Option<TenantRecord>, crate::serve::history::HistoryError> {
            let read = self.0.tenant_get(id).await?;
            if let Some(mut edited) = read.clone() {
                edited.limits.max_concurrent_runs = Some(7);
                self.0.tenant_upsert(&edited).await?;
                self.1.store(true, Ordering::SeqCst);
            }
            Ok(read)
        }
        async fn tenant_replace(
            &self,
            expected: &TenantRecord,
            new: &TenantRecord,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            self.0.tenant_replace(expected, new).await
        }
    }

    /// Lifting a refused delete's suspension compares and writes in one
    /// step: an edit committed after any read the delete made survives.
    #[tokio::test]
    async fn reopening_admission_never_writes_over_an_edit_made_after_a_read() {
        use crate::serve::history::RunHistory as _;
        let config = crate::serve::test_support::test_config();
        let store = Arc::new(EditAfterRead(
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60)),
            AtomicBool::new(false),
        ));
        let state = ServerState::new(
            &config,
            None,
            tokio_util::sync::CancellationToken::new(),
            store.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let t = tenant("acme");
        let mut closed = t.clone();
        closed.suspended = true;
        store.0.tenant_upsert(&closed).await.unwrap();
        reopen_admission(&state, "acme", &t).await.unwrap();
        let now = store.0.tenant_get("acme").await.unwrap().unwrap();
        let edited = store.1.load(Ordering::SeqCst);
        assert!(
            !edited || now.limits.max_concurrent_runs == Some(7),
            "the delete's snapshot was written over an edit made after its read: {now:?}"
        );
        if !edited {
            assert_eq!(now, t, "the delete's own suspension is lifted");
        }
    }

    /// A create inserts only a free id, and a PATCH-style replace of a
    /// tenant deleted after its read does not recreate it (#1168 R263).
    #[tokio::test]
    async fn tenant_insert_is_exclusive_and_replace_never_recreates() {
        use crate::serve::history::RunHistory as _;
        let h =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60));
        let t = tenant("acme");
        assert!(h.tenant_insert(&t).await.unwrap());
        let mut other = t.clone();
        other.name = Some("other".into());
        assert!(!h.tenant_insert(&other).await.unwrap(), "id taken");
        assert_eq!(h.tenant_get("acme").await.unwrap().unwrap(), t);
        h.tenant_delete("acme").await.unwrap();
        assert!(!h.tenant_replace(&t, &other).await.unwrap());
        assert!(h.tenant_get("acme").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn tenant_replace_writes_only_over_the_expected_record() {
        use crate::serve::history::RunHistory as _;
        let h =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60));
        let t = tenant("acme");
        let mut other = t.clone();
        other.suspended = true;
        assert!(!h.tenant_replace(&t, &other).await.unwrap(), "missing");
        h.tenant_upsert(&t).await.unwrap();
        assert!(h.tenant_replace(&t, &other).await.unwrap());
        assert!(!h.tenant_replace(&t, &t).await.unwrap(), "changed");
        assert_eq!(h.tenant_get("acme").await.unwrap().unwrap(), other);
    }

    #[tokio::test]
    async fn a_token_rotated_elsewhere_is_reloaded_instead_of_marking_reauth() {
        use wiremock::matchers::{body_string_contains, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let idp = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=r0"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(serde_json::json!({"error": "invalid_grant"})),
            )
            .mount(&idp)
            .await;
        Mock::given(method("POST"))
            .and(body_string_contains("refresh_token=r1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "at-1", "refresh_token": "r2", "expires_in": 3600
            })))
            .mount(&idp)
            .await;
        let (state, v) = state_with_vault();
        state
            .history()
            .tenant_upsert(&tenant("acme"))
            .await
            .unwrap();
        let spec = |rt: &str| {
            serde_json::json!({"type": "oauth2_refresh", "config": {
                "token_url": format!("{}/token", idp.uri()),
                "client_id": "c", "client_secret": "s", "refresh_token": rt
            }})
        };
        state
            .history()
            .connection_upsert(&conn(&v, "acme", "crm", spec("r0")))
            .await
            .unwrap();
        let p = connection_provider(&state, "acme", "crm", &spec("r0")).unwrap();
        let again = connection_provider(&state, "acme", "crm", &spec("r0")).unwrap();
        assert!(
            Arc::ptr_eq(&p, &again),
            "overlapping runs share one provider"
        );
        // Another instance rotated the token to r1 meanwhile.
        state
            .history()
            .connection_upsert(&conn(&v, "acme", "crm", spec("r1")))
            .await
            .unwrap();
        let cred = p.credential().await.expect("reloaded and refreshed");
        assert!(
            matches!(cred, Credential::Bearer(ref t) if t == "at-1"),
            "{cred:?}"
        );
        let rec = state
            .history()
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec.status, ConnectionStatus::Active);
        assert!(format!("{p:?}").contains("ReauthWatch"));
        assert!(p.reauth_statuses().len() <= 2);
        assert!(!p.provider_name().is_empty());

        // A static connection has nothing to reload: revoked stays revoked.
        let st = connection_provider(
            &state,
            "acme",
            "static",
            &serde_json::json!({"type": "static", "config": {"token": "x"}}),
        )
        .unwrap();
        assert!(st.credential().await.is_ok());
    }

    /// A failure of the grant a provider was built from does not mark a
    /// connection a repair has since given other credentials; a failure of
    /// the stored grant still marks it (#1168 R264).
    #[tokio::test]
    async fn a_stale_failure_never_marks_a_repaired_connection() {
        let (state, v) = state_with_vault();
        state
            .history()
            .tenant_upsert(&tenant("acme"))
            .await
            .unwrap();
        let old = serde_json::json!({"type": "static", "config": {"token": "old"}});
        let repaired = serde_json::json!({"type": "static", "config": {"token": "new"}});
        state
            .history()
            .connection_upsert(&conn(&v, "acme", "crm", repaired.clone()))
            .await
            .unwrap();
        mark_failed_grant(
            &state,
            "acme",
            "crm",
            "invalid_grant",
            Some(&spec_digest(&old)),
        )
        .await;
        let rec = state
            .history()
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec.status, ConnectionStatus::Active);
        mark_failed_grant(
            &state,
            "acme",
            "crm",
            "invalid_grant",
            Some(&spec_digest(&repaired)),
        )
        .await;
        let rec = state
            .history()
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec.status, ConnectionStatus::NeedsReauth);
    }

    /// A blind store (the provider could not read before refreshing) replaces
    /// only the grant the provider last saw: a reconnect's new grant stays
    /// (#1168 R265).
    #[tokio::test]
    async fn a_blind_token_store_never_overwrites_a_new_grant() {
        let (state, v) = state_with_vault();
        state
            .history()
            .tenant_upsert(&tenant("acme"))
            .await
            .unwrap();
        let spec = |rt: &str| {
            serde_json::json!({"type": "oauth2_refresh", "config": {
                "token_url": "https://idp.invalid/token",
                "client_id": "c", "client_secret": "s", "refresh_token": rt
            }})
        };
        let store = ConnectionTokenStore {
            state: state.clone(),
            tenant: "acme".into(),
            name: "crm".into(),
            last: std::sync::Mutex::new(Some("r0".into())),
        };
        async fn stored_token(state: &ServerState) -> Value {
            let rec = state
                .history()
                .connection_get("acme", "crm")
                .await
                .unwrap()
                .unwrap();
            open_connection(&state.tenants(), &rec).unwrap().0["config"]["refresh_token"].clone()
        }
        // A reconnect stored another grant meanwhile: kept.
        state
            .history()
            .connection_upsert(&conn(&v, "acme", "crm", spec("fresh")))
            .await
            .unwrap();
        store
            .put("refresh_token", &serde_json::json!({"refresh_token": "r1"}))
            .await
            .unwrap();
        assert_eq!(stored_token(&state).await, "fresh");
        // The grant this provider holds: rotated.
        state
            .history()
            .connection_upsert(&conn(&v, "acme", "crm", spec("r0")))
            .await
            .unwrap();
        store
            .put("refresh_token", &serde_json::json!({"refresh_token": "r1"}))
            .await
            .unwrap();
        assert_eq!(stored_token(&state).await, "r1");
        assert_eq!(store.last.lock().unwrap().as_deref(), Some("r1"));
    }

    /// Runs starting together share one provider per connection version
    /// (#1168 R268).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_cold_starts_share_one_provider() {
        let (state, _v) = state_with_vault();
        let spec = serde_json::json!({"type": "static", "config": {"token": "shared-cold-start"}});
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let (state, spec, barrier) = (state.clone(), spec.clone(), Arc::clone(&barrier));
            handles.push(tokio::task::spawn_blocking(move || {
                barrier.wait();
                connection_provider(&state, "acme", "cold", &spec).unwrap()
            }));
        }
        let mut providers = Vec::new();
        for h in handles {
            providers.push(h.await.unwrap());
        }
        assert!(providers.iter().all(|p| Arc::ptr_eq(p, &providers[0])));
    }

    #[tokio::test]
    async fn a_revoked_grant_marks_reauth_when_the_stored_connection_cannot_be_reloaded() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let idp = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400).set_body_string("{\"error\":\"invalid_grant\"}"),
            )
            .mount(&idp)
            .await;
        let (state, v) = state_with_vault();
        state
            .history()
            .tenant_upsert(&tenant("acme"))
            .await
            .unwrap();
        let spec = serde_json::json!({"type": "oauth2_refresh", "config": {
            "token_url": format!("{}/token", idp.uri()), "client_id": "c",
            "client_secret": "s", "refresh_token": "rt"}});
        let mut wrong_owner = conn(&v, "acme", "sealed-elsewhere", spec.clone());
        wrong_owner.sealed = v.seal_for(&spec, &Vault::connection_context("other", "x"));
        state
            .history()
            .connection_upsert(&wrong_owner)
            .await
            .unwrap();
        let unbuildable = conn(
            &v,
            "acme",
            "unbuildable",
            serde_json::json!({"type": "nonsense", "config": {}}),
        );
        state
            .history()
            .connection_upsert(&unbuildable)
            .await
            .unwrap();
        for name in ["missing", "sealed-elsewhere", "unbuildable"] {
            let p = connection_provider(&state, "acme", name, &spec).unwrap();
            assert!(p.credential().await.is_err(), "{name}");
        }
        let err = open_connection(&state.tenants(), &wrong_owner).unwrap_err();
        assert!(format!("{err:?}").contains("sealed-elsewhere"), "{err:?}");
    }

    #[test]
    fn masking_keeps_the_shape_and_hides_every_string_under_a_channel_config() {
        let masked = mask_notifications(&[serde_json::json!({
            "on": ["run_failure"],
            "channel": {"type": "webhook", "config": {"url": "https://h/x", "headers": ["a", 3], "retries": 2}}
        })]);
        assert_eq!(
            masked[0]["channel"]["config"],
            serde_json::json!({"url": "***", "headers": ["***", 3], "retries": 2})
        );
        assert_eq!(masked[0]["on"][0], "run_failure");
    }

    #[tokio::test]
    async fn sealed_notifications_without_a_vault_are_skipped() {
        let state = crate::serve::test_support::test_state();
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let mut t = tenant("acme");
        t.notifications_sealed =
            Some(v.seal_for(&serde_json::json!([]), &notifications_context("acme")));
        state.history().tenant_upsert(&t).await.unwrap();
        notify_tenant(
            &state,
            "acme",
            crate::notify::NotifyEvent::connection_needs_reauth("acme", "c", "r"),
        )
        .await;
    }

    #[tokio::test]
    async fn plain_notifications_are_sealed_once_a_vault_key_is_configured() {
        let state = crate::serve::test_support::test_state();
        let mut plain = tenant("acme");
        plain.notifications = vec![serde_json::json!({"on": ["run_failure"]})];
        state.history().tenant_upsert(&plain).await.unwrap();
        state
            .history()
            .tenant_upsert(&tenant("empty"))
            .await
            .unwrap();
        assert_eq!(
            reseal_plain_notifications(&state).await,
            0,
            "no vault, nothing sealed"
        );
        state.set_tenants(TenantsRuntime::new(
            Some(Vault::new(TEST_VAULT_KEY, &[]).unwrap()),
            Default::default(),
        ));
        assert_eq!(reseal_plain_notifications(&state).await, 1);
        let rec = state.history().tenant_get("acme").await.unwrap().unwrap();
        assert!(rec.notifications.is_empty());
        assert!(rec.notifications_sealed.is_some());
        assert_eq!(
            open_notifications(&state.tenants(), &rec).unwrap(),
            vec![serde_json::json!({"on": ["run_failure"]})]
        );
        assert_eq!(reseal_plain_notifications(&state).await, 0, "idempotent");
    }

    #[test]
    fn sealed_notifications_open_only_with_the_vault_and_as_a_list() {
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let mut rec = tenant("acme");
        rec.notifications = vec![serde_json::json!({"plain": true})];
        let none = TenantsRuntime::new(None, Default::default());
        assert_eq!(open_notifications(&none, &rec).unwrap(), rec.notifications);
        rec.notifications_sealed = Some(v.seal_for(
            &serde_json::json!({"not": "a list"}),
            &notifications_context("acme"),
        ));
        assert!(
            open_notifications(&none, &rec)
                .unwrap_err()
                .contains("no vault key")
        );
        let with = TenantsRuntime::new(Some(v), Default::default());
        assert!(
            open_notifications(&with, &rec)
                .unwrap_err()
                .contains("not a list")
        );
    }

    #[tokio::test]
    async fn scope_refuses_missing_and_suspended_tenants_and_needs_a_vault() {
        let state = crate::serve::test_support::test_state();
        assert!(matches!(
            scope(&state, "nope").await,
            Err(ServeError::NotFound)
        ));
        let mut t = tenant("acme");
        t.suspended = true;
        state.history().tenant_upsert(&t).await.unwrap();
        assert!(matches!(
            scope(&state, "acme").await,
            Err(ServeError::Conflict(_))
        ));
        t.suspended = false;
        state.history().tenant_upsert(&t).await.unwrap();
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        state
            .history()
            .connection_upsert(&conn(
                &v,
                "acme",
                "api",
                serde_json::json!({"type": "static", "config": {"token": "x"}}),
            ))
            .await
            .unwrap();
        assert!(matches!(
            scope(&state, "acme").await,
            Err(ServeError::Unavailable(_))
        ));
        assert!(matches!(
            TenantsRuntime::default().require_vault(),
            Err(ServeError::Unavailable(_))
        ));
        assert!(format!("{:?}", TenantsRuntime::default()).contains("vault: false"));
    }

    #[tokio::test]
    async fn scope_unseals_connections_blocks_revoked_ones_and_refreshes_provider_creds() {
        let state = crate::serve::test_support::test_state();
        let providers = connect::ConnectProviders::from_file(connect::ConnectProvidersFile {
            version: 1,
            providers: vec![serde_json::from_value(serde_json::json!({
                "name": "crm", "authorize_url": "https://i/a", "token_url": "https://i/new-token",
                "client_id": "new-id", "client_secret": "new-secret",
                "redirect_base": "https://f", "allowed_redirects": ["https://app"]
            }))
            .unwrap()],
        })
        .unwrap();
        state.set_tenants(TenantsRuntime::new(
            Some(Vault::new(TEST_VAULT_KEY, &[]).unwrap()),
            providers,
        ));
        let v = state.tenants().vault.clone().unwrap();
        let mut t = tenant("acme");
        t.limits.max_records_per_run = Some(5);
        state.history().tenant_upsert(&t).await.unwrap();
        let mut oauth = conn(
            &v,
            "acme",
            "crm",
            serde_json::json!({"type": "oauth2_refresh", "config": {
                "token_url": "https://i/old", "client_id": "old", "client_secret": "old", "refresh_token": "rt"}}),
        );
        oauth.connect_provider = Some("crm".into());
        state.history().connection_upsert(&oauth).await.unwrap();
        let mut revoked = conn(
            &v,
            "acme",
            "gone",
            serde_json::json!({"type": "static", "config": {"token": "x"}}),
        );
        revoked.status = ConnectionStatus::NeedsReauth;
        state.history().connection_upsert(&revoked).await.unwrap();
        let sc = scope(&state, "acme").await.unwrap();
        assert_eq!(
            sc.connections["crm"]["config"]["client_secret"],
            "new-secret"
        );
        assert_eq!(
            sc.connections["crm"]["config"]["token_url"],
            "https://i/new-token"
        );
        assert!(sc.blocked["gone"].contains("revoked"));
        assert_eq!(sc.budget.as_ref().unwrap().max_records, Some(5));
        assert_eq!(sc.state_scope().prefix("p"), "acme::p");
        assert!(format!("{sc:?}").contains("acme"));
        // The catalog builder wraps connections and builds the rest plainly.
        let mut specs = std::collections::HashMap::new();
        specs.insert("crm".to_string(), sc.connections["crm"].clone());
        specs.insert(
            "plain".to_string(),
            serde_json::json!({"type": "static", "config": {"token": "p"}}),
        );
        let catalog = (sc.build_catalog)(Some(&specs)).unwrap();
        assert_eq!(catalog.len(), 2);
        assert!(format!("{:?}", catalog["crm"]).contains("ReauthWatch"));
        assert!((sc.build_catalog)(None).unwrap().is_empty());
        specs.insert("bad".to_string(), serde_json::json!({"type": "nope"}));
        assert!((sc.build_catalog)(Some(&specs)).is_err());
        // The hosted connection's endpoint is the operator's: a host allow-list
        // that omits the IdP does not refuse it, while a connection the tenant
        // wrote is still held to the list.
        assert!(sc.operator_connections.contains("crm"));
        let mut own = conn(
            &v,
            "acme",
            "own",
            serde_json::json!({"type": "oauth2", "config": {
                "token_url": "https://idp.elsewhere/token", "client_id": "c", "client_secret": "s"}}),
        );
        own.connect_provider = None;
        state.history().connection_upsert(&own).await.unwrap();
        let sc = std::sync::Arc::new(scope(&state, "acme").await.unwrap());
        assert!(!sc.operator_connections.contains("own"));
        // A tenant's files live under `<tenant root>/<tenant id>`.
        let root = tempfile::tempdir().unwrap();
        let out = root.path().join("acme").join("out.jsonl");
        let refs =
            crate::serve::references::ServeReferencePolicy::from_args(&crate::cli::ReferenceArgs {
                allow_url_host: vec!["data.example".into()],
                tenant_path_root: Some(root.path().to_path_buf()),
                ..Default::default()
            })
            .unwrap();
        let caller = crate::serve::load::BodyOrigin::Caller {
            allow_subprocess: false,
        };
        let body = |auth: &str| {
            serde_json::json!({ "version": 1, "pipeline": {
                "source": { "type": "rest", "config": {
                    "base_url": "https://data.example", "path": "/x", "auth": { "ref": auth } } },
                "sink": { "type": "jsonl", "config": { "path": out } } } })
            .to_string()
        };
        let load = |auth: &'static str| {
            let (sc, refs) = (sc.clone(), refs.clone());
            async move {
                crate::serve::load::load_submission_with(
                    &body(auth),
                    crate::serve::load::ConfigFormat::Json,
                    None,
                    None,
                    caller,
                    Some(sc),
                    &refs,
                )
                .await
            }
        };
        let err = load("own").await.unwrap_err();
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains("connection own")),
            "{err:?}"
        );
        // Drop the tenant-written one: the hosted one alone loads.
        state
            .history()
            .connection_delete("acme", "own")
            .await
            .unwrap();
        let sc2 = std::sync::Arc::new(scope(&state, "acme").await.unwrap());
        let loaded = crate::serve::load::load_submission_with(
            &body("crm"),
            crate::serve::load::ConfigFormat::Json,
            None,
            None,
            caller,
            Some(sc2),
            &refs,
        )
        .await;
        assert!(loaded.is_ok(), "{:?}", loaded.err());
    }

    #[tokio::test]
    async fn admission_enforces_suspension_concurrency_and_merges_the_budget() {
        let (state, _) = state_with_vault();
        let mut req: crate::serve::runner::SubmitRequest =
            serde_json::from_value(serde_json::json!({"config": "x"})).unwrap();
        assert!(matches!(
            admit(&state, "acme", &mut req).await,
            Err(ServeError::NotFound)
        ));
        let mut t = tenant("acme");
        t.suspended = true;
        state.history().tenant_upsert(&t).await.unwrap();
        assert!(matches!(
            admit(&state, "acme", &mut req).await,
            Err(ServeError::Conflict(_))
        ));
        t.suspended = false;
        t.limits.max_concurrent_runs = Some(1);
        t.limits.max_records_per_run = Some(10);
        state.history().tenant_upsert(&t).await.unwrap();
        req.budget = Some(faucet_core::BudgetSpec {
            max_records: Some(50),
            max_bytes: Some(7),
            ..Default::default()
        });
        drop(admit(&state, "acme", &mut req).await.unwrap());
        let b = req.budget.clone().unwrap();
        assert_eq!((b.max_records, b.max_bytes), (Some(10), Some(7)));
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, Utc::now());
        rec.tenant = Some("acme".into());
        state.history().upsert(&rec).await.unwrap();
        assert!(matches!(
            admit(&state, "acme", &mut req).await,
            Err(ServeError::TooManyRequests(_))
        ));
        assert!(matches!(
            delete_tenant(&state, "acme").await,
            Err(ServeError::Conflict(_))
        ));
    }

    /// A history whose catalog purge fails once, delegating the rest of a
    /// tenant deletion to a memory store.
    struct FailPurgeOnce(
        crate::serve::history::memory::MemoryHistory,
        std::sync::atomic::AtomicBool,
    );

    #[faucet_core::async_trait]
    impl crate::serve::history::RunHistory for FailPurgeOnce {
        async fn claim_idempotency(
            &self,
            k: &str,
            f: &str,
            r: &str,
            w: std::time::Duration,
        ) -> Result<crate::serve::history::Claim, crate::serve::history::HistoryError> {
            self.0.claim_idempotency(k, f, r, w).await
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), crate::serve::history::HistoryError> {
            self.0.upsert(rec).await
        }
        async fn get(
            &self,
            id: &str,
        ) -> Result<Option<RunRecord>, crate::serve::history::HistoryError> {
            self.0.get(id).await
        }
        async fn list(
            &self,
            f: &crate::serve::history::ListFilter,
        ) -> Result<crate::serve::history::ListPage, crate::serve::history::HistoryError> {
            self.0.list(f).await
        }
        async fn delete(
            &self,
            id: &str,
        ) -> Result<crate::serve::history::DeleteOutcome, crate::serve::history::HistoryError>
        {
            self.0.delete(id).await
        }
        async fn purge_expired(
            &self,
            d: std::time::Duration,
        ) -> Result<usize, crate::serve::history::HistoryError> {
            self.0.purge_expired(d).await
        }
        async fn recover_orphans(&self) -> Result<usize, crate::serve::history::HistoryError> {
            Ok(0)
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn tenant_upsert(
            &self,
            t: &TenantRecord,
        ) -> Result<(), crate::serve::history::HistoryError> {
            self.0.tenant_upsert(t).await
        }
        async fn tenant_get(
            &self,
            id: &str,
        ) -> Result<Option<TenantRecord>, crate::serve::history::HistoryError> {
            self.0.tenant_get(id).await
        }
        async fn tenant_delete(
            &self,
            id: &str,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            self.0.tenant_delete(id).await
        }
        async fn tenant_run_link(
            &self,
            run_id: &str,
            tenant: &str,
        ) -> Result<(), crate::serve::history::HistoryError> {
            self.0.tenant_run_link(run_id, tenant).await
        }
        async fn record_run_logs(
            &self,
            run_id: &str,
            lines: &[crate::serve::history::RunLogLine],
        ) -> Result<(), crate::serve::history::HistoryError> {
            self.0.record_run_logs(run_id, lines).await
        }
        async fn list_run_logs(
            &self,
            run_id: &str,
            after: Option<u64>,
            limit: usize,
        ) -> Result<crate::serve::history::RunLogPage, crate::serve::history::HistoryError>
        {
            self.0.list_run_logs(run_id, after, limit).await
        }
        async fn delete_run_logs_through(
            &self,
            run_id: &str,
            through: u64,
        ) -> Result<usize, crate::serve::history::HistoryError> {
            self.0.delete_run_logs_through(run_id, through).await
        }
        async fn catalog_purge(
            &self,
            prefix: &str,
            run_ids: &[String],
        ) -> Result<
            crate::serve::history::catalog::CatalogPurgeReport,
            crate::serve::history::HistoryError,
        > {
            if !self.1.swap(true, Ordering::SeqCst) {
                return Err(crate::serve::history::HistoryError::Backend(
                    "catalog down".into(),
                ));
            }
            self.0.catalog_purge(prefix, run_ids).await
        }
    }

    /// A tenant deletion that fails after its runs' logs went still finds the
    /// runs on retry, because run records are deleted last (#1168 R266).
    #[tokio::test]
    async fn a_retried_tenant_delete_still_finds_its_runs() {
        use crate::serve::history::RunHistory as _;
        let history = Arc::new(FailPurgeOnce(
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60)),
            std::sync::atomic::AtomicBool::new(false),
        ));
        let state = ServerState::new(
            &crate::serve::test_support::test_config(),
            None,
            tokio_util::sync::CancellationToken::new(),
            history.clone() as Arc<dyn crate::serve::history::RunHistory>,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        history.tenant_upsert(&tenant("acme")).await.unwrap();
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, Utc::now());
        rec.tenant = Some("acme".into());
        rec.status = crate::serve::history::RunStatus::Completed;
        history.upsert(&rec).await.unwrap();
        history.tenant_run_link("r1", "acme").await.unwrap();
        history
            .record_run_logs(
                "r1",
                &[crate::serve::history::RunLogLine {
                    seq: 1,
                    ts: "2026-01-01T00:00:00Z".into(),
                    level: "INFO".into(),
                    line: "hello".into(),
                    attrs: Default::default(),
                }],
            )
            .await
            .unwrap();
        assert!(
            delete_tenant(&state, "acme").await.is_err(),
            "the purge failed"
        );
        assert!(
            history.get("r1").await.unwrap().is_some(),
            "the run stays for the retry"
        );
        let report = delete_tenant(&state, "acme").await.unwrap();
        assert_eq!(report.runs, 1);
        assert!(history.get("r1").await.unwrap().is_none());
        assert!(
            history
                .list_run_logs("r1", None, 10)
                .await
                .unwrap()
                .lines
                .is_empty()
        );
    }

    /// A delete waits for an admission already in progress and then sees the
    /// run it admitted; once a delete has begun, new admissions are refused.
    #[tokio::test]
    async fn delete_closes_admission_and_sees_a_run_admitted_meanwhile() {
        let (state, _) = state_with_vault();
        state
            .history()
            .tenant_upsert(&tenant("acme"))
            .await
            .unwrap();
        let mut req: crate::serve::runner::SubmitRequest =
            serde_json::from_value(serde_json::json!({"config": "x"})).unwrap();
        let held = admit(&state, "acme", &mut req).await.unwrap();
        let deleting = {
            let state = state.clone();
            tokio::spawn(async move { delete_tenant(&state, "acme").await })
        };
        // The delete has suspended the tenant and waits for the admission.
        for _ in 0..100 {
            if state
                .history()
                .tenant_get("acme")
                .await
                .unwrap()
                .is_some_and(|t| t.suspended)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(!deleting.is_finished());
        // The admitted submit records its run, then releases the admission.
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, Utc::now());
        rec.tenant = Some("acme".into());
        state.history().upsert(&rec).await.unwrap();
        drop(held);
        assert!(matches!(
            deleting.await.unwrap(),
            Err(ServeError::Conflict(_))
        ));
        let t = state.history().tenant_get("acme").await.unwrap().unwrap();
        assert!(!t.suspended, "a refused delete reopens admission");
    }

    #[tokio::test]
    async fn the_token_store_persists_rotated_refresh_tokens() {
        let (state, v) = state_with_vault();
        let store = ConnectionTokenStore {
            state: state.clone(),
            tenant: "acme".into(),
            name: "crm".into(),
            last: Default::default(),
        };
        assert_eq!(store.get("k").await.unwrap(), None);
        store
            .put("k", &serde_json::json!({"refresh_token": "x"}))
            .await
            .unwrap();
        state
            .history()
            .connection_upsert(&conn(
                &v,
                "acme",
                "crm",
                serde_json::json!({"type": "oauth2_refresh", "config": {"refresh_token": "rt1"}}),
            ))
            .await
            .unwrap();
        assert_eq!(
            store.get("k").await.unwrap().unwrap()["refresh_token"],
            "rt1"
        );
        store
            .put("k", &serde_json::json!({"other": 1}))
            .await
            .unwrap();
        store
            .put("k", &serde_json::json!({"refresh_token": "rt2"}))
            .await
            .unwrap();
        assert_eq!(
            store.get("k").await.unwrap().unwrap()["refresh_token"],
            "rt2"
        );
        store.delete("k").await.unwrap();
        assert!(format!("{store:?}").contains("crm"));
    }

    #[tokio::test]
    async fn the_token_store_compare_and_sets_the_rotated_token() {
        // #789 SERVE-16: a rotated token replaces only the one it was
        // refreshed from; a writer that lost the race leaves the newer one.
        let (state, v) = state_with_vault();
        let store = ConnectionTokenStore {
            state: state.clone(),
            tenant: "acme".into(),
            name: "crm".into(),
            last: Default::default(),
        };
        assert!(store.supports_compare_and_put());
        let rt = |t: &str| serde_json::json!({"refresh_token": t});
        assert!(!store.compare_and_put("k", None, &rt("x")).await.unwrap());
        state
            .history()
            .connection_upsert(&conn(
                &v,
                "acme",
                "crm",
                serde_json::json!({"type": "oauth2_refresh", "config": {"refresh_token": "rt1"}}),
            ))
            .await
            .unwrap();
        assert!(
            store
                .compare_and_put("k", Some(&rt("rt1")), &rt("rt2"))
                .await
                .unwrap()
        );
        assert!(
            !store
                .compare_and_put("k", Some(&rt("rt1")), &rt("rt9"))
                .await
                .unwrap(),
            "rt1 was already rotated away"
        );
        assert!(
            !store
                .compare_and_put("k", Some(&rt("rt2")), &serde_json::json!({"other": 1}))
                .await
                .unwrap()
        );
        assert_eq!(store.get("k").await.unwrap(), Some(rt("rt2")));
    }

    #[tokio::test]
    async fn a_revoked_grant_marks_the_connection_once() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let idp = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400).set_body_string("{\"error\":\"invalid_grant\"}"),
            )
            .mount(&idp)
            .await;
        let (state, v) = state_with_vault();
        let mut t = tenant("acme");
        t.notifications = vec![serde_json::json!({"bad": true})];
        state.history().tenant_upsert(&t).await.unwrap();
        let spec = serde_json::json!({"type": "oauth2_refresh", "config": {
            "token_url": format!("{}/token", idp.uri()), "client_id": "c",
            "client_secret": "s", "refresh_token": "rt"}});
        state
            .history()
            .connection_upsert(&conn(&v, "acme", "crm", spec.clone()))
            .await
            .unwrap();
        let p = connection_provider(&state, "acme", "crm", &spec).unwrap();
        assert!(p.credential().await.is_err());
        let rec = state
            .history()
            .connection_get("acme", "crm")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec.status, ConnectionStatus::NeedsReauth);
        assert!(rec.reauth_reason.unwrap().contains("400"));
        // Forwarded surface.
        assert!(p.invalidate(&Credential::Bearer("x".into())).await.is_err());
        assert!(
            p.sign_request("GET", "https://x", &BTreeMap::new())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            p.request_auth("GET", "https://x", &BTreeMap::new())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(p.reauth_statuses().is_empty());
        assert!(!p.provider_name().is_empty());
        // Marking again, or a missing connection, is a no-op.
        mark_needs_reauth(&state, "acme", "crm", "again").await;
        mark_needs_reauth(&state, "acme", "ghost", "x").await;
        notify_tenant(
            &state,
            "ghost",
            crate::notify::NotifyEvent::connection_needs_reauth("g", "c", "r"),
        )
        .await;
    }

    #[test]
    fn notifications_validate_like_a_config() {
        assert!(validate_notifications(&[]).is_ok());
        assert!(
            validate_notifications(&[serde_json::json!({"x": 1})])
                .unwrap_err()
                .contains("notifications")
        );
    }

    #[tokio::test]
    async fn the_state_key_hook_records_what_it_can_safely_keep() {
        let state = crate::serve::test_support::test_state();
        let hook = state_key_hook(state.clone(), "acme".into());
        let file: crate::config::StateStoreSpec = serde_json::from_value(
            serde_json::json!({"type": "file", "config": {"path": "/tmp/x"}}),
        )
        .unwrap();
        let redis: crate::config::StateStoreSpec = serde_json::from_value(
            serde_json::json!({"type": "redis", "config": {"url": "redis://u:p@h"}}),
        )
        .unwrap();
        hook(&file, "acme::p::a").await.unwrap();
        hook(&redis, "acme::p::b").await.unwrap();
        let (vstate, _) = state_with_vault();
        let vhook = state_key_hook(vstate.clone(), "acme".into());
        vhook(&redis, "acme::p::c").await.unwrap();
        let mut refs = Vec::new();
        for _ in 0..100 {
            refs = state.history().tenant_state_refs("acme").await.unwrap();
            let v = vstate.history().tenant_state_refs("acme").await.unwrap();
            if refs.len() == 2 && v.len() == 1 {
                assert!(v[0].spec.as_deref().unwrap().starts_with("sealed:"));
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            refs.iter()
                .any(|r| r.spec.as_deref().is_some_and(|s| s.starts_with("plain:")))
        );
        assert!(refs.iter().any(|r| r.spec.is_none()));
    }

    /// The ledger records a key once per state store it is used in, so a
    /// key a migrated store also holds is deleted from both, and the store
    /// identity carries no credentials (#1168 R267).
    #[tokio::test]
    async fn a_key_in_two_stores_is_recorded_for_each() {
        let state = crate::serve::test_support::test_state();
        let hook = state_key_hook(state.clone(), "acme".into());
        let spec = |path: &str| -> crate::config::StateStoreSpec {
            serde_json::from_value(serde_json::json!({"type": "file", "config": {"path": path}}))
                .unwrap()
        };
        hook(&spec("/tmp/old"), "acme::p::a").await.unwrap();
        hook(&spec("/tmp/new"), "acme::p::a").await.unwrap();
        hook(&spec("/tmp/new"), "acme::p::a").await.unwrap();
        let refs = state.history().tenant_state_refs("acme").await.unwrap();
        assert_eq!(refs.len(), 2, "{refs:?}");
        assert!(
            refs.iter()
                .all(|r| r.key == "acme::p::a" && r.store.is_some())
        );
        let with_password = serde_json::json!({"type": "redis", "config": {"url": "redis://u:secret@h", "password": "p1"}});
        let other_password = serde_json::json!({"type": "redis", "config": {"url": "redis://u:other@h", "password": "p2"}});
        assert_eq!(
            store_identity(&with_password),
            store_identity(&other_password)
        );
        let at = |path: &str| {
            store_identity(&serde_json::json!({"type": "file", "config": {"path": path}}))
        };
        assert_ne!(at("/tmp/a"), at("/tmp/b"), "different stores differ");
        assert_eq!(at("/tmp/a").len(), 32);
        assert!(at("/tmp/a").chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[tokio::test]
    async fn delete_reports_keys_it_cannot_delete() {
        let (state, _) = state_with_vault();
        state
            .history()
            .tenant_upsert(&tenant("acme"))
            .await
            .unwrap();
        state
            .history()
            .tenant_state_ref_add(&TenantStateRef {
                tenant: "acme".into(),
                key: "acme::p::r".into(),
                spec: None,
                store: None,
            })
            .await
            .unwrap();
        let report = delete_tenant(&state, "acme").await.unwrap();
        assert_eq!(report.state_keys_deleted, 0);
        assert!(report.state_keys_not_deleted[0].starts_with("acme::p::r"));
        assert!(matches!(
            delete_tenant(&state, "acme").await,
            Err(ServeError::NotFound)
        ));
    }

    #[test]
    fn revocation_is_recognized_from_the_token_endpoint_error() {
        let e = |m: &str| FaucetError::Auth(m.to_string());
        assert!(is_revoked(&e(
            "OAuth2 token request failed (HTTP 400): {\"error\":\"invalid_grant\"}"
        )));
        assert!(is_revoked(&e(
            "OAuth2 token request failed (HTTP 401): nope"
        )));
        assert!(!is_revoked(&e(
            "OAuth2 token request failed (HTTP 400): {\"error\":\"invalid_request\"}"
        )));
        assert!(!is_revoked(&e(
            "OAuth2 token request failed (HTTP 503): down"
        )));
        assert!(!is_revoked(&FaucetError::Config("(HTTP 401)".into())));
    }

    #[test]
    fn secret_keys_are_recognized() {
        for k in [
            "token",
            "refresh_token",
            "client_secret",
            "password",
            "api_key",
            "private_key",
        ] {
            assert!(is_secret_key(k), "{k}");
        }
        for k in ["token_url", "client_id", "scope", "url", "token_type"] {
            assert!(!is_secret_key(k), "{k}");
        }
    }

    #[test]
    fn register_secrets_redacts_only_credentials() {
        register_secrets(&serde_json::json!({
            "type": "oauth2_refresh",
            "config": {
                "token_url": "https://idp.example/token",
                "client_id": "visible-client",
                "refresh_token": "rt-very-secret-1",
                "nested": {"password": ["pw-very-secret-2"]}
            }
        }));
        let out = crate::secrets::registry::redact(
            "rt-very-secret-1 pw-very-secret-2 visible-client https://idp.example/token",
        );
        assert!(!out.contains("rt-very-secret-1"), "{out}");
        assert!(!out.contains("pw-very-secret-2"), "{out}");
        assert!(out.contains("visible-client"), "{out}");
        assert!(out.contains("https://idp.example/token"), "{out}");
        // A common word under a secret key is not registered, so it cannot
        // mask that word for everyone …
        register_secrets(&serde_json::json!({"config": {"token": "https"}}));
        assert_eq!(
            crate::secrets::registry::redact("https://x").into_owned(),
            "https://x"
        );
        // … but a short real credential is.
        register_secrets(&serde_json::json!({"config": {"password": "pw9Zq"}}));
        assert!(!crate::secrets::registry::redact("login pw9Zq").contains("pw9Zq"));
        assert!(!plausible_secret(" TRUE "));
    }

    #[test]
    fn state_specs_decode_or_explain() {
        let v = Vault::new(TEST_VAULT_KEY, &[]).unwrap();
        let spec = serde_json::json!({"type": "file", "config": {"path": "/tmp/x"}});
        let sealed = format!("sealed:{}", v.seal_for(&spec, &state_context("t")));
        assert_eq!(
            decode_state_spec(Some(&v), Some(&sealed), "t")
                .unwrap()
                .kind,
            "file"
        );
        assert!(
            decode_state_spec(Some(&v), Some(&sealed), "other")
                .unwrap_err()
                .contains("another owner")
        );
        assert!(
            decode_state_spec(None, Some(&sealed), "t")
                .unwrap_err()
                .contains("no vault key")
        );
        let plain = format!("plain:{spec}");
        assert_eq!(
            decode_state_spec(None, Some(&plain), "t").unwrap().kind,
            "file"
        );
        assert!(
            decode_state_spec(None, None, "t")
                .unwrap_err()
                .contains("not recorded")
        );
        assert!(
            decode_state_spec(None, Some("other"), "t")
                .unwrap_err()
                .contains("unrecognized")
        );
        assert!(
            decode_state_spec(None, Some("plain:{"), "t")
                .unwrap_err()
                .contains("EOF")
        );
        assert!(
            decode_state_spec(None, Some("plain:{\"x\":1}"), "t")
                .unwrap_err()
                .contains("stored state spec")
        );
    }

    /// PR #1194 review (A-8): a tenant's dataset-trigger state goes under
    /// every trigger name in the store, and nothing else does.
    #[cfg(feature = "triggers")]
    #[tokio::test]
    async fn deleting_a_tenant_clears_its_trigger_state_under_every_trigger_name() {
        use crate::serve::history::RunHistory as _;
        let h =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60));
        let key = crate::serve::triggers::dataset_state::state_key;
        for k in [
            key("in-file", Some("acme")),
            key("removed-from-file", Some("acme")),
            key("in-file", Some("globex")),
            key("in-file", None),
            key("acme", None),
        ] {
            h.meta_put(&k, "{}").await.unwrap();
        }
        assert_eq!(delete_dataset_trigger_state(&h, "acme").await.unwrap(), 2);
        let left: Vec<String> = h
            .meta_list(crate::serve::triggers::dataset_state::STATE_PREFIX)
            .await
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(left.len(), 3, "{left:?}");
        assert!(left.contains(&key("in-file", Some("globex"))));
        assert!(
            left.contains(&key("acme", None)),
            "a trigger named like a tenant"
        );
    }

    #[tokio::test]
    async fn deleting_a_state_key_removes_its_markers_and_rollback_runs() {
        let dir = tempfile::tempdir().unwrap();
        let spec = serde_json::json!({"type": "file", "config": {"path": dir.path()}});
        let store = crate::state::build_state_store(&serde_json::from_value(spec.clone()).unwrap())
            .await
            .unwrap();
        let key = "acme::p::r";
        for k in [
            key.to_string(),
            format!("{key}::__sla__"),
            format!("{key}::__profiling__"),
            format!("{key}::__rollback__::run1"),
        ] {
            store.put(&k, &serde_json::json!({"v": 1})).await.unwrap();
        }
        store
            .put(
                &format!("{key}::__rollback__"),
                &serde_json::json!({"runs": ["run1"]}),
            )
            .await
            .unwrap();
        let r = TenantStateRef {
            tenant: "acme".into(),
            key: key.into(),
            spec: Some(format!("plain:{spec}")),
            store: None,
        };
        let opened = open_state_store(None, &r).await.unwrap();
        delete_state_key(opened.as_ref(), &r).await.unwrap();
        for k in [
            key.to_string(),
            format!("{key}::__sla__"),
            format!("{key}::__profiling__"),
            format!("{key}::__rollback__"),
            format!("{key}::__rollback__::run1"),
        ] {
            assert_eq!(store.get(&k).await.unwrap(), None, "{k}");
        }
        let unrecorded = TenantStateRef { spec: None, ..r };
        assert!(open_state_store(None, &unrecorded).await.is_err());
    }
}
