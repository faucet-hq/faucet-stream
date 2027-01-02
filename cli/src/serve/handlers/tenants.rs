//! `/v1/tenants*`, `/v1/connect/*` and `POST /v1/templates/{id}/fanout` —
//! multi-tenant embedded integrations (#709).
//!
//! | route | permission |
//! |---|---|
//! | `GET /v1/tenants`, `GET /v1/tenants/{tenant}` | `TenantRead` (viewer+) |
//! | `POST /v1/tenants`, `PATCH`/`DELETE /v1/tenants/{tenant}` | `TenantAdmin` (admin) |
//! | `GET /v1/tenants/{tenant}/connections[/{name}]`, `GET /v1/connect/providers` | `TenantRead` |
//! | `POST /v1/tenants/{tenant}/connections`, `PUT`/`DELETE …/connections/{name}`, `POST …/connect/{provider}` | `ConnectionManage` (operator+) |
//! | `POST /v1/tenants/{tenant}/runs`, `POST …/templates/{id}/runs`, `POST /v1/templates/{id}/fanout` | `RunWrite` (operator+) |
//! | `GET /v1/connect/callback` | public — the OAuth `state` is the credential |
//!
//! A tenant-scoped principal reaches only its own tenant's routes (the auth
//! middleware answers `404` for another tenant's, so existence does not leak).

use crate::runtime::server::{TriggerOutcome, trigger_template};
use crate::serve::error::ServeError;
use crate::serve::handlers::templates::TriggerBody;
use crate::serve::history::tenants::{
    ConnectionRecord, ConnectionStatus, TenantLimits, TenantRecord, TenantSelector,
    validate_connection_name, validate_tenant_id,
};
use crate::serve::rbac::AuthContext;
use crate::serve::runner::{self, SubmitOutcome, SubmitRequest};
use crate::serve::state::ServerState;
use crate::serve::tenants::{self, connect};
use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

const DEFAULT_FANOUT_CONCURRENCY: usize = 4;
const MAX_FANOUT_CONCURRENCY: usize = 64;

fn store_err(e: crate::serve::history::HistoryError) -> ServeError {
    ServeError::from(e)
}

/// The actor, acting for `tenant`.
fn for_tenant(actor: &AuthContext, tenant: &str) -> AuthContext {
    AuthContext {
        tenant: Some(tenant.to_string()),
        ..actor.clone()
    }
}

/// A connection as the API shows it — never the credentials.
#[derive(Debug, Clone, Serialize)]
pub struct ConnectionView {
    pub name: String,
    pub provider_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_provider: Option<String>,
    pub status: ConnectionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reauth_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub updated_by: String,
}

impl From<&ConnectionRecord> for ConnectionView {
    fn from(c: &ConnectionRecord) -> Self {
        Self {
            name: c.name.clone(),
            provider_type: c.provider_type.clone(),
            connect_provider: c.connect_provider.clone(),
            status: c.status,
            reauth_reason: c.reauth_reason.clone(),
            created_at: c.created_at,
            updated_at: c.updated_at,
            updated_by: c.updated_by.clone(),
        }
    }
}

/// A tenant with its connections' state.
#[derive(Debug, Clone, Serialize)]
pub struct TenantView {
    #[serde(flatten)]
    pub tenant: TenantRecord,
    pub connections: Vec<ConnectionView>,
    /// Runs queued, pending or running for the tenant.
    pub active_runs: usize,
    /// Why the tenant's sealed `notifications:` could not be shown (no vault
    /// key on this server, or a key that does not open them); the list then
    /// reads as empty.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notifications_error: Option<String>,
}

static WRITES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Mark the tenant list changed: a tenant or connection write made through
/// this process rebuilds the cached list at once.
fn touched() {
    WRITES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

async fn view(state: &ServerState, mut tenant: TenantRecord) -> Result<TenantView, ServeError> {
    let (plain, notifications_error) = match tenants::open_notifications(&state.tenants(), &tenant)
    {
        Ok(list) => (list, None),
        Err(e) => (Vec::new(), Some(e)),
    };
    tenant.notifications = tenants::mask_notifications(&plain);
    tenant.notifications_sealed = None;
    let connections = state
        .history()
        .connection_list(&tenant.id)
        .await
        .map_err(store_err)?
        .iter()
        .map(ConnectionView::from)
        .collect();
    let active_runs = tenants::active_run_count(state, &tenant.id).await?;
    Ok(TenantView {
        tenant,
        connections,
        active_runs,
        notifications_error,
    })
}

// ── Tenants CRUD ─────────────────────────────────────────────────────────────

/// `POST /v1/tenants` body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTenant {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub limits: TenantLimits,
    #[serde(default)]
    pub notifications: Vec<Value>,
}

fn check_fields(limits: &TenantLimits, notifications: &[Value]) -> Result<(), ServeError> {
    limits.validate().map_err(ServeError::BadConfig)?;
    tenants::validate_notifications(notifications).map_err(ServeError::BadConfig)
}

/// Refuse tenant notification URLs that reach the server's private network.
fn screen_notifications(state: &ServerState, list: &[Value]) -> Result<(), ServeError> {
    #[cfg(feature = "notify")]
    return tenants::screen_notifications(state, list).map_err(ServeError::BadConfig);
    #[cfg(not(feature = "notify"))]
    {
        let _ = (state, list);
        Ok(())
    }
}

pub async fn create_tenant(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Json(body): Json<CreateTenant>,
) -> Result<(StatusCode, Json<TenantView>), ServeError> {
    validate_tenant_id(&body.id).map_err(ServeError::BadConfig)?;
    // A new id may not hold `--` (a SQL line comment): the id is placed into
    // queries through `${tenant.id}`. Existing ids keep working everywhere
    // but in SQL text, where the binding refuses them by name (#1190 CLI-RUN-L9).
    if body.id.contains("--") {
        return Err(ServeError::BadConfig(format!(
            "tenant id '{}' must not contain `--`",
            body.id
        )));
    }
    check_fields(&body.limits, &body.notifications)?;
    screen_notifications(&state, &body.notifications)?;
    let history = state.history();
    let now = Utc::now();
    let mut rec = TenantRecord {
        id: body.id,
        name: body.name,
        labels: body.labels,
        limits: body.limits,
        notifications: Vec::new(),
        notifications_sealed: None,
        suspended: false,
        created_at: now,
        updated_at: now,
        created_by: actor.principal.clone(),
    };
    tenants::seal_notifications(&state.tenants(), &mut rec, body.notifications)?;
    // Insert only when the id is free: a concurrent create must not be
    // overwritten (#1168 R263).
    touched();
    if !history.tenant_insert(&rec).await.map_err(store_err)? {
        return Err(ServeError::Conflict(format!(
            "tenant '{}' already exists",
            rec.id
        )));
    }
    touched();
    crate::serve::audit::write(
        &state,
        &for_tenant(&actor, &rec.id),
        "tenant.create",
        None,
        None,
        "ok",
    )
    .await;
    Ok((StatusCode::CREATED, Json(view(&state, rec).await?)))
}

pub async fn list_tenants(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
) -> Result<Json<Value>, ServeError> {
    // Each tenant's view costs a few reads, and the console polls this every
    // 15 s per open tab: the composed list is kept for a few seconds per
    // scope and rebuilt at once by a write made through this process (a
    // display read; E-P-1).
    let scope = actor.tenant.clone().unwrap_or_else(|| "*".into());
    let views = state
        .caches()
        .tenant_views
        .get_within(
            scope,
            WRITES.load(std::sync::atomic::Ordering::SeqCst),
            crate::serve::read_cache::BUILD_LIMIT,
            || ServeError::Unavailable("the tenants could not be read in time".into()),
            || tenant_views(&state, &actor),
        )
        .await?;
    Ok(Json(views.as_ref().clone()))
}

async fn tenant_views(state: &ServerState, actor: &AuthContext) -> Result<Value, ServeError> {
    use futures::StreamExt;
    let visible: Vec<TenantRecord> = state
        .history()
        .tenant_list()
        .await
        .map_err(store_err)?
        .into_iter()
        .filter(|t| actor.sees_tenant(Some(&t.id)))
        .collect();
    // Each view costs a few reads: bounded concurrency, order kept (#1190, SERVE-API-L12).
    let views: Vec<Result<TenantView, ServeError>> = futures::stream::iter(visible)
        .map(|t| {
            let state = state.clone();
            async move { view(&state, t).await }
        })
        .buffered(8)
        .collect()
        .await;
    let views = views.into_iter().collect::<Result<Vec<_>, _>>()?;
    serde_json::to_value(views).map_err(|e| ServeError::Internal(format!("tenant list: {e}")))
}

pub async fn get_tenant(
    State(state): State<ServerState>,
    Path(tenant): Path<String>,
) -> Result<Json<TenantView>, ServeError> {
    let rec = tenants::get_tenant(&state, &tenant).await?;
    Ok(Json(view(&state, rec).await?))
}

/// `PATCH /v1/tenants/{tenant}` body: every field optional; a present field
/// replaces the stored one.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchTenant {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub labels: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub limits: Option<TenantLimits>,
    #[serde(default)]
    pub notifications: Option<Vec<Value>>,
    #[serde(default)]
    pub suspended: Option<bool>,
}

pub async fn patch_tenant(
    state: State<ServerState>,
    actor: Extension<AuthContext>,
    tenant: Path<String>,
    body: Json<PatchTenant>,
) -> Result<Json<TenantView>, ServeError> {
    let out = patch_tenant_inner(state, actor, tenant, body).await;
    touched();
    out
}

async fn patch_tenant_inner(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(tenant): Path<String>,
    Json(body): Json<PatchTenant>,
) -> Result<Json<TenantView>, ServeError> {
    if let Some(n) = &body.notifications {
        tenants::validate_notifications(n).map_err(ServeError::BadConfig)?;
        screen_notifications(&state, n)?;
    }
    // Compare-and-replace on the record read: a concurrent edit is re-read
    // and this patch applied over it, and a tenant deleted meanwhile is not
    // put back (#1168 R263).
    for _ in 0..PATCH_ATTEMPTS {
        let read = tenants::get_tenant(&state, &tenant).await?;
        let (rec, action) = apply_patch(&state, read.clone(), &body)?;
        if state
            .history()
            .tenant_replace(&read, &rec)
            .await
            .map_err(store_err)?
        {
            crate::serve::audit::write(
                &state,
                &for_tenant(&actor, &tenant),
                action,
                None,
                None,
                "ok",
            )
            .await;
            return Ok(Json(view(&state, rec).await?));
        }
    }
    Err(ServeError::Conflict(format!(
        "tenant '{tenant}' kept changing while it was being updated; retry"
    )))
}

/// How many times a PATCH re-reads a tenant another write changed.
const PATCH_ATTEMPTS: usize = 5;

/// `read` with the present fields of `body` applied, and the audit action.
fn apply_patch(
    state: &ServerState,
    mut rec: TenantRecord,
    body: &PatchTenant,
) -> Result<(TenantRecord, &'static str), ServeError> {
    if let Some(n) = body.name.clone() {
        rec.name = Some(n).filter(|n| !n.trim().is_empty());
    }
    if let Some(l) = body.labels.clone() {
        rec.labels = l;
    }
    if let Some(l) = body.limits.clone() {
        rec.limits = l;
    }
    let action = match body.suspended {
        Some(true) if !rec.suspended => "tenant.suspend",
        Some(false) if rec.suspended => "tenant.resume",
        _ => "tenant.update",
    };
    if let Some(s) = body.suspended {
        rec.suspended = s;
    }
    rec.limits.validate().map_err(ServeError::BadConfig)?;
    if let Some(n) = body.notifications.clone() {
        tenants::seal_notifications(&state.tenants(), &mut rec, n)?;
    }
    rec.updated_at = Utc::now();
    Ok((rec, action))
}

pub async fn delete_tenant(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(tenant): Path<String>,
) -> Result<Json<tenants::DeleteReport>, ServeError> {
    touched();
    let report = tenants::delete_tenant(&state, &tenant).await?;
    touched();
    crate::serve::audit::write(
        &state,
        &for_tenant(&actor, &tenant),
        "tenant.delete",
        None,
        None,
        "ok",
    )
    .await;
    Ok(Json(report))
}

// ── Connections ──────────────────────────────────────────────────────────────

/// `POST /v1/tenants/{tenant}/connections` body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateConnection {
    pub name: String,
    /// `{ type, config }` — the `auth:` catalog shape.
    pub provider: Value,
}

/// `PUT /v1/tenants/{tenant}/connections/{name}` body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutConnection {
    pub provider: Value,
}

/// Validate, seal and store a connection (create or replace). A replaced
/// connection is active again: storing new credentials is how a tenant
/// reconnects.
async fn store_connection(
    state: &ServerState,
    actor: &AuthContext,
    tenant: &str,
    name: &str,
    provider: Value,
    must_be_new: bool,
) -> Result<ConnectionRecord, ServeError> {
    tenants::get_tenant(state, tenant).await?;
    validate_connection_name(name).map_err(ServeError::BadConfig)?;
    let rt = state.tenants();
    let vault = rt.require_vault()?;
    let kind = provider
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| ServeError::BadConfig("provider: missing `type`".into()))?
        .to_string();
    // A connection is the tenant's input: its endpoints and files are held to
    // the tenant's caller policy before the provider is built (building one
    // may read a key file).
    let policy = state.references().for_origin(
        crate::serve::load::BodyOrigin::Caller {
            allow_subprocess: false,
        },
        Some(tenant),
    );
    crate::serve::load::screen_auth_providers(
        [(format!("connection {name}"), &provider)],
        &policy,
        true,
    )?;
    faucet_auth::build_provider(&provider)
        .map_err(|e| ServeError::BadConfig(format!("provider: {e}")))?;
    tenants::secrets::check_new_spec(tenant, name, &provider).map_err(|m| {
        if m.starts_with("credential capacity") {
            ServeError::Unavailable(m)
        } else {
            ServeError::Unprocessable {
                message: m,
                details: None,
            }
        }
    })?;
    let history = state.history();
    if must_be_new {
        let held = history
            .connection_list(tenant)
            .await
            .map_err(store_err)?
            .len();
        if held >= tenants::secrets::MAX_CONNECTIONS_PER_TENANT {
            return Err(ServeError::Unprocessable {
                message: format!(
                    "tenant '{tenant}' already has {held} connections; the limit is {}",
                    tenants::secrets::MAX_CONNECTIONS_PER_TENANT
                ),
                details: None,
            });
        }
    }
    let existing = if must_be_new {
        None
    } else {
        history
            .connection_get(tenant, name)
            .await
            .map_err(store_err)?
    };
    let now = Utc::now();
    let rec = ConnectionRecord {
        tenant: tenant.to_string(),
        name: name.to_string(),
        provider_type: kind,
        connect_provider: None,
        sealed: vault.seal_for(
            &provider,
            &crate::serve::tenants::vault::Vault::connection_context(tenant, name),
        ),
        status: ConnectionStatus::Active,
        reauth_reason: None,
        created_at: existing.map(|e| e.created_at).unwrap_or(now),
        updated_at: now,
        updated_by: actor.principal.clone(),
        generation: crate::serve::history::tenants::new_generation(),
    };
    let written = if must_be_new {
        history.connection_insert_new(&rec).await
    } else {
        history.connection_upsert_in_tenant(&rec).await
    }
    .map_err(store_err)?;
    if !written {
        if !must_be_new {
            return Err(ServeError::NotFound);
        }
        tenants::get_tenant(state, tenant).await?;
        return Err(ServeError::Conflict(format!(
            "tenant '{tenant}' already has a connection '{name}' (use PUT to replace it)"
        )));
    }
    // The stored record now holds these values: keep them redacted (and free
    // what a replaced record held).
    tenants::secrets::set_connection(
        tenant,
        name,
        tenants::secrets::collect_secret_values(&provider),
    );
    tenants::secrets::release_when_idle(state, tenant).await;
    touched();
    tenants::metrics::request_connection_gauge_refresh(state);
    crate::serve::audit::write_target(
        state,
        &for_tenant(actor, tenant),
        "connection.upsert",
        format!("connection:{tenant}/{name}"),
        "ok",
    )
    .await;
    Ok(rec)
}

pub async fn create_connection(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(tenant): Path<String>,
    Json(body): Json<CreateConnection>,
) -> Result<(StatusCode, Json<ConnectionView>), ServeError> {
    let rec = store_connection(&state, &actor, &tenant, &body.name, body.provider, true).await?;
    Ok((StatusCode::CREATED, Json(ConnectionView::from(&rec))))
}

pub async fn put_connection(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path((tenant, name)): Path<(String, String)>,
    Json(body): Json<PutConnection>,
) -> Result<Json<ConnectionView>, ServeError> {
    let rec = store_connection(&state, &actor, &tenant, &name, body.provider, false).await?;
    Ok(Json(ConnectionView::from(&rec)))
}

pub async fn list_connections(
    State(state): State<ServerState>,
    Path(tenant): Path<String>,
) -> Result<Json<Vec<ConnectionView>>, ServeError> {
    tenants::get_tenant(&state, &tenant).await?;
    Ok(Json(
        state
            .history()
            .connection_list(&tenant)
            .await
            .map_err(store_err)?
            .iter()
            .map(ConnectionView::from)
            .collect(),
    ))
}

pub async fn get_connection(
    State(state): State<ServerState>,
    Path((tenant, name)): Path<(String, String)>,
) -> Result<Json<ConnectionView>, ServeError> {
    let rec = state
        .history()
        .connection_get(&tenant, &name)
        .await
        .map_err(store_err)?
        .ok_or(ServeError::NotFound)?;
    Ok(Json(ConnectionView::from(&rec)))
}

pub async fn delete_connection(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path((tenant, name)): Path<(String, String)>,
) -> Result<StatusCode, ServeError> {
    if !state
        .history()
        .connection_delete(&tenant, &name)
        .await
        .map_err(store_err)?
    {
        return Err(ServeError::NotFound);
    }
    tenants::secrets::clear_connection(&tenant, &name);
    tenants::secrets::release_when_idle(&state, &tenant).await;
    touched();
    tenants::metrics::request_connection_gauge_refresh(&state);
    crate::serve::audit::write_target(
        &state,
        &for_tenant(&actor, &tenant),
        "connection.delete",
        format!("connection:{tenant}/{name}"),
        "ok",
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

// ── Hosted OAuth connect ─────────────────────────────────────────────────────

pub async fn start_connect(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path((tenant, provider)): Path<(String, String)>,
    Json(body): Json<connect::StartRequest>,
) -> Result<Json<connect::StartResponse>, ServeError> {
    let actor = for_tenant(&actor, &tenant);
    Ok(Json(
        connect::start(&state, &actor, &tenant, &provider, body).await?,
    ))
}

/// `GET /v1/connect/callback` — public; redirects the browser back to the
/// embedding product.
pub async fn connect_callback(
    State(state): State<ServerState>,
    Query(q): Query<connect::CallbackQuery>,
) -> Result<Response, ServeError> {
    let to = connect::callback(&state, q).await?;
    Ok(Redirect::to(&to).into_response())
}

/// `GET /v1/connect/providers` response element.
#[derive(Debug, Serialize)]
pub struct ProviderView {
    pub name: String,
    pub scopes: Vec<String>,
}

pub async fn list_connect_providers(State(state): State<ServerState>) -> Json<Vec<ProviderView>> {
    let rt = state.tenants();
    Json(
        rt.providers
            .names()
            .into_iter()
            .filter_map(|n| {
                rt.providers.get(&n).map(|p| ProviderView {
                    name: n.clone(),
                    scopes: p.scopes.clone(),
                })
            })
            .collect(),
    )
}

// ── Tenant runs ──────────────────────────────────────────────────────────────

pub async fn submit_tenant_run(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(tenant): Path<String>,
    Json(req): Json<SubmitRequest>,
) -> Result<Response, ServeError> {
    if actor.tenant.is_some() {
        return Err(ServeError::Forbidden(
            crate::serve::handlers::runs::TENANT_RAW_CONFIG.to_string(),
        ));
    }
    let actor = for_tenant(&actor, &tenant);
    let principal = crate::runtime::Principal::caller(&state, actor);
    match crate::runtime::server::submit(
        &state,
        &principal,
        req,
        crate::runtime::server::Approval::Required,
    )
    .await?
    {
        SubmitOutcome::Accepted(resp) => Ok((StatusCode::ACCEPTED, Json(resp)).into_response()),
        SubmitOutcome::PendingApproval(change) => Ok((
            StatusCode::ACCEPTED,
            Json(runner::pending_approval_body(&change)),
        )
            .into_response()),
    }
}

pub async fn trigger_tenant_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path((tenant, id)): Path<(String, String)>,
    Json(body): Json<TriggerBody>,
) -> Result<Response, ServeError> {
    let actor = for_tenant(&actor, &tenant);
    match trigger_template(
        state,
        crate::runtime::Principal::new(actor, crate::runtime::Origin::Trusted),
        id,
        body,
    )
    .await?
    {
        TriggerOutcome::Run(resp) => Ok((StatusCode::ACCEPTED, Json(resp)).into_response()),
        TriggerOutcome::PendingApproval(change) => Ok((
            StatusCode::ACCEPTED,
            Json(runner::pending_approval_body(&change)),
        )
            .into_response()),
    }
}

// ── Fan-out ──────────────────────────────────────────────────────────────────

/// Resolve a selector to tenant ids: `all` skips suspended tenants; a named
/// tenant that is suspended or does not exist is reported, not silently
/// dropped.
pub async fn resolve_tenants(
    state: &ServerState,
    selector: &TenantSelector,
) -> Result<(Vec<String>, Vec<FanoutResult>), ServeError> {
    let all = state.history().tenant_list().await.map_err(store_err)?;
    match selector {
        TenantSelector::All(_) => Ok((
            all.into_iter()
                .filter(|t| !t.suspended)
                .map(|t| t.id)
                .collect(),
            Vec::new(),
        )),
        TenantSelector::Named(ids) => {
            let known: BTreeMap<&str, &TenantRecord> =
                all.iter().map(|t| (t.id.as_str(), t)).collect();
            let mut run = Vec::new();
            let mut skipped = Vec::new();
            for id in ids {
                match known.get(id.as_str()) {
                    Some(t) if t.suspended => {
                        skipped.push(FanoutResult::skipped(id, "tenant is suspended"))
                    }
                    Some(_) => run.push(id.clone()),
                    None => skipped.push(FanoutResult::skipped(id, "no such tenant")),
                }
            }
            Ok((run, skipped))
        }
    }
}

/// `POST /v1/templates/{id}/fanout` body: a trigger body plus the tenants.
#[derive(Debug, Clone, Deserialize)]
pub struct FanoutBody {
    pub tenants: TenantSelector,
    /// Submissions in flight at once. Default 4. (`concurrency` belongs to the
    /// trigger body: each run's connector concurrency.)
    #[serde(default)]
    pub fanout_concurrency: Option<usize>,
    #[serde(flatten)]
    pub trigger: TriggerBody,
}

/// One tenant's outcome.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct FanoutResult {
    pub tenant: String,
    /// `submitted`, `pending_approval`, `skipped` or `failed`.
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl FanoutResult {
    pub fn skipped(tenant: &str, reason: impl Into<String>) -> Self {
        Self {
            tenant: tenant.to_string(),
            status: "skipped".into(),
            run_id: None,
            change_id: None,
            reason: Some(reason.into()),
        }
    }
}

/// `POST /v1/templates/{id}/fanout` response.
#[derive(Debug, Serialize)]
pub struct FanoutResponse {
    pub fanout_id: String,
    pub template_id: String,
    pub results: Vec<FanoutResult>,
}

/// Whether a trigger failure means "this tenant is not ready" (skip) rather
/// than a real failure: a missing or revoked connection, a suspended tenant,
/// or a tenant at its concurrency limit.
fn is_skip(e: &ServeError) -> bool {
    match e {
        // A reused idempotency key with another payload is a caller error,
        // not a tenant to skip (#789 SERVE-36).
        ServeError::Conflict(m) => m != crate::serve::runner::IDEMPOTENCY_CONFLICT,
        ServeError::TooManyRequests(_) => true,
        _ => false,
    }
}

/// The fan-out id: derived from the caller's idempotency key when one is
/// given, so a retried fan-out replays every tenant's run instead of
/// conflicting on a fresh label.
fn fanout_id_for(body: &FanoutBody) -> String {
    use sha2::{Digest, Sha256};
    match &body.trigger.idempotency_key {
        Some(k) => {
            let digest = Sha256::digest(k.as_bytes());
            let hex: String = digest.iter().take(16).map(|b| format!("{b:02x}")).collect();
            format!("key-{hex}")
        }
        None => uuid::Uuid::now_v7().to_string(),
    }
}

/// Trigger a template once per tenant, at most `concurrency` at a time.
pub async fn fan_out(
    state: &ServerState,
    actor: &AuthContext,
    template_id: &str,
    body: FanoutBody,
    fanout_id: &str,
) -> Result<Vec<FanoutResult>, ServeError> {
    body.tenants.validate().map_err(ServeError::BadConfig)?;
    crate::serve::runner::refuse_reserved_idempotency_key(body.trigger.idempotency_key.as_deref())?;
    let actor_scoped = actor.tenant.is_some();
    let concurrency = body
        .fanout_concurrency
        .unwrap_or(DEFAULT_FANOUT_CONCURRENCY)
        .clamp(1, MAX_FANOUT_CONCURRENCY);
    let (targets, mut results) = resolve_tenants(state, &body.tenants).await?;
    let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let mut set = tokio::task::JoinSet::new();
    let mut names: std::collections::HashMap<tokio::task::Id, String> = Default::default();
    for tenant in targets {
        let permit = sem
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore not closed");
        let state = state.clone();
        let actor = for_tenant(actor, &tenant);
        let id = template_id.to_string();
        let mut trigger = body.trigger.clone();
        trigger.pool_by_operator = !actor_scoped;
        trigger
            .labels
            .insert("fanout".to_string(), fanout_id.to_string());
        if let Some(k) = &trigger.idempotency_key {
            trigger.idempotency_key = Some(format!("{k}:{tenant}"));
        }
        let name = tenant.clone();
        let handle = set.spawn(async move {
            let _permit = permit;
            let outcome = trigger_template(
                state,
                crate::runtime::Principal::new(actor, crate::runtime::Origin::Trusted),
                id,
                trigger,
            )
            .await;
            match outcome {
                Ok(TriggerOutcome::Run(r)) => FanoutResult {
                    tenant,
                    status: "submitted".into(),
                    run_id: Some(r.run.run_id),
                    change_id: None,
                    reason: None,
                },
                Ok(TriggerOutcome::PendingApproval(c)) => FanoutResult {
                    tenant,
                    status: "pending_approval".into(),
                    run_id: None,
                    change_id: Some(c.id.clone()),
                    reason: None,
                },
                Err(e) if is_skip(&e) => {
                    FanoutResult::skipped(&tenant, e.api_error().error.message)
                }
                Err(e) => FanoutResult {
                    tenant,
                    status: "failed".into(),
                    run_id: None,
                    change_id: None,
                    reason: Some(e.api_error().error.message),
                },
            }
        });
        names.insert(handle.id(), name);
    }
    collect_fanout(set, names, &mut results).await;
    results.sort_by(|a, b| a.tenant.cmp(&b.tenant));
    Ok(results)
}

/// Drain a fan-out's tasks into `results`. A task that did not finish (a
/// panic) still yields its tenant's row: its run may or may not have been
/// accepted, so the row says so (the per-tenant idempotency key makes a retry
/// safe) instead of the tenant silently missing from the answer.
async fn collect_fanout(
    mut set: tokio::task::JoinSet<FanoutResult>,
    names: std::collections::HashMap<tokio::task::Id, String>,
    results: &mut Vec<FanoutResult>,
) {
    while let Some(r) = set.join_next_with_id().await {
        match r {
            Ok((_, res)) => results.push(res),
            Err(e) => {
                tracing::error!(error = %e, "fan-out task did not finish");
                let tenant = names.get(&e.id()).cloned().unwrap_or_default();
                results.push(FanoutResult {
                    tenant,
                    status: "failed".into(),
                    run_id: None,
                    change_id: None,
                    reason: Some(
                        "internal error: outcome unknown, the task for this tenant did not \
                         finish; check its runs (retrying with the same idempotency key is safe)"
                            .into(),
                    ),
                });
            }
        }
    }
}

pub async fn fanout_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Json(body): Json<FanoutBody>,
) -> Result<Json<FanoutResponse>, ServeError> {
    let fanout_id = fanout_id_for(&body);
    let results = fan_out(&state, &actor, &id, body, &fanout_id).await?;
    crate::serve::audit::write(
        &state,
        &actor,
        "template.fanout",
        None,
        Some(fanout_id.clone()),
        "ok",
    )
    .await;
    Ok(Json(FanoutResponse {
        fanout_id,
        template_id: id,
        results,
    }))
}

#[cfg(test)]
mod tests {
    #[test]
    fn fanout_concurrency_and_run_concurrency_are_separate_fields() {
        let body: super::FanoutBody = serde_json::from_value(serde_json::json!({
            "tenants": "all",
            "concurrency": 2,
            "fanout_concurrency": 8,
        }))
        .unwrap();
        assert_eq!(body.fanout_concurrency, Some(8));
        assert_eq!(body.trigger.concurrency, Some(2));
    }

    use super::*;

    #[test]
    fn a_store_error_maps_to_a_serve_error_naming_the_tenant_store() {
        let err = store_err(crate::serve::history::HistoryError::Backend("boom".into()));
        assert!(format!("{err:?}").contains("boom"), "{err:?}");
    }

    #[test]
    fn skips_are_readiness_errors() {
        assert!(is_skip(&ServeError::Conflict("x".into())));
        assert!(is_skip(&ServeError::TooManyRequests("x".into())));
        assert!(!is_skip(&ServeError::BadConfig("x".into())));
        let s = FanoutResult::skipped("a", "why");
        assert_eq!(
            (s.status.as_str(), s.reason.as_deref()),
            ("skipped", Some("why"))
        );
    }

    #[tokio::test]
    async fn a_panicked_fanout_task_still_reports_its_tenant() {
        let mut set = tokio::task::JoinSet::new();
        let mut names = std::collections::HashMap::new();
        let ok = set.spawn(async { FanoutResult::skipped("good", "fine") });
        names.insert(ok.id(), "good".to_string());
        let bad = set.spawn(async {
            if true {
                panic!("boom");
            }
            FanoutResult::skipped("bad", "unreachable")
        });
        names.insert(bad.id(), "bad".to_string());
        let mut results = Vec::new();
        collect_fanout(set, names, &mut results).await;
        results.sort_by(|a, b| a.tenant.cmp(&b.tenant));
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].tenant, "bad");
        assert_eq!(results[0].status, "failed");
        assert!(
            results[0]
                .reason
                .as_deref()
                .unwrap()
                .contains("outcome unknown")
        );
        assert_eq!(results[1].tenant, "good");
    }
}
