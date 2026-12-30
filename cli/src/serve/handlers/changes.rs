//! `/v1/changes*` — change requests (#703): propose, list, inspect, approve,
//! reject.
//!
//! | route | permission |
//! |---|---|
//! | `POST /v1/changes` | `ChangeRequest` (operator+) |
//! | `GET /v1/changes`, `GET /v1/changes/{id}` | `ChangeRead` (viewer+) |
//! | `POST /v1/changes/{id}/approve`, `POST /v1/changes/{id}/reject` | `ChangeApprove` (operator+; the `approvals:` policy narrows further) |
//!
//! The permission says who may *reach* the route; the approval policy in
//! `--auth-config` says who may approve which kind, how many approvals a
//! request needs, and whether a requester may approve their own. A refusal by
//! the policy is a `403` naming the rule.

use crate::serve::changes::{
    self, ChangeKind, ChangeListFilter, ChangeRequest, ChangeStatus, ChangeView, NewChange,
};
use crate::serve::error::ServeError;
use crate::serve::rbac::AuthContext;
use crate::serve::state::ServerState;
use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;

const DEFAULT_LIMIT: usize = 200;

/// Why a tenant-scoped principal may not propose a change directly.
const TENANT_PROPOSAL: &str = "a tenant-scoped principal runs registered templates only \
     (POST /v1/tenants/{tenant}/templates/{id}/runs); a run that needs approval becomes a \
     change request there";
const MAX_LIMIT: usize = 2000;

/// `POST /v1/changes` → 201 with the pending request (plan included).
pub async fn create_change(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Json(body): Json<NewChange>,
) -> Result<(StatusCode, Json<ChangeRequest>), ServeError> {
    if actor.tenant.is_some() {
        return Err(ServeError::Forbidden(TENANT_PROPOSAL.to_string()));
    }
    if body.kind.is_policy() {
        return Err(ServeError::BadConfig(
            "a policy change is proposed through POST /v1/policy (or \
             /v1/tenants/{tenant}/policy), which checks the draft against the policy in force"
                .into(),
        ));
    }
    let change = changes::create(&state, &actor, body).await?;
    Ok((StatusCode::CREATED, Json(change.redacted_for(&actor))))
}

/// `GET /v1/changes` query string.
#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub status: Option<String>,
    pub kind: Option<String>,
    pub requester: Option<String>,
    /// Only requests for this tenant (#709).
    pub tenant: Option<String>,
    pub limit: Option<usize>,
}

/// `GET /v1/changes` → newest first, plan rows omitted.
pub async fn list_changes(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Query(q): Query<ListQuery>,
) -> Result<Json<Vec<ChangeView>>, ServeError> {
    let status = q
        .status
        .as_deref()
        .map(str::parse::<ChangeStatus>)
        .transpose()
        .map_err(ServeError::BadConfig)?;
    let kind = q
        .kind
        .as_deref()
        .map(str::parse::<ChangeKind>)
        .transpose()
        .map_err(ServeError::BadConfig)?;
    let filter = ChangeListFilter {
        status,
        kind,
        requester: q.requester,
        tenant: actor.tenant_filter(q.tenant)?,
        limit: q.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT),
    };
    Ok(Json(
        changes::list(&state, &filter)
            .await?
            .into_iter()
            .map(|c| ChangeView::for_caller(&state, &actor, c))
            .collect(),
    ))
}

/// `GET /v1/changes/counts` query string: the list filters without `limit`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CountQuery {
    pub kind: Option<String>,
    pub requester: Option<String>,
    /// Only requests for this tenant (#709).
    pub tenant: Option<String>,
}

/// `GET /v1/changes/counts` → `{"counts": {status: n}}` over every request
/// the filter matches (#998), with lapsed pending requests expired first.
pub async fn count_changes(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Query(q): Query<CountQuery>,
) -> Result<Json<CountsResponse>, ServeError> {
    let kind = q
        .kind
        .as_deref()
        .map(str::parse::<ChangeKind>)
        .transpose()
        .map_err(ServeError::BadConfig)?;
    let filter = ChangeListFilter {
        status: None,
        kind,
        requester: q.requester,
        tenant: actor.tenant_filter(q.tenant)?,
        limit: 0,
    };
    Ok(Json(CountsResponse {
        counts: changes::counts(&state, &filter).await?,
    }))
}

/// `GET /v1/changes/counts` response body.
#[derive(Debug, serde::Serialize)]
pub struct CountsResponse {
    pub counts: crate::serve::history::StatusCounts,
}

/// A change request the principal may see, or 404 (#709).
async fn visible_change(
    state: &ServerState,
    actor: &AuthContext,
    id: &str,
) -> Result<ChangeRequest, ServeError> {
    let change = changes::get(state, id).await?;
    if !actor.sees_tenant(change.tenant.as_deref()) {
        return Err(ServeError::NotFound);
    }
    Ok(change)
}

/// `GET /v1/changes/{id}` → the full record, plan included, with what this
/// caller may do with it (`may_approve` / `may_reject` and the reasons).
pub async fn get_change(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
) -> Result<Json<ChangeView>, ServeError> {
    let change = visible_change(&state, &actor, &id).await?;
    Ok(Json(ChangeView::for_caller(&state, &actor, change)))
}

#[derive(Debug, Default, Deserialize)]
pub struct ApproveBody {
    #[serde(default)]
    pub comment: Option<String>,
}

/// `POST /v1/changes/{id}/approve` → 200 with the record: still `pending`
/// below quorum, else `executed` / `invalidated` / `failed`. `403` when the
/// approval policy refuses this approver, `409` when the request is not
/// pending or this approver already approved.
pub async fn approve_change(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    body: Option<Json<ApproveBody>>,
) -> Result<Json<ChangeView>, ServeError> {
    let comment = body.and_then(|b| b.0.comment);
    visible_change(&state, &actor, &id).await?;
    let change = changes::approve(&state, &actor, &id, comment).await?;
    Ok(Json(ChangeView::for_caller(&state, &actor, change)))
}

#[derive(Debug, Deserialize)]
pub struct RejectBody {
    pub reason: String,
}

/// `POST /v1/changes/{id}/reject` → 200 with the rejected record. The
/// requester may reject (withdraw) their own request.
pub async fn reject_change(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Json(body): Json<RejectBody>,
) -> Result<Json<ChangeView>, ServeError> {
    if body.reason.trim().is_empty() {
        return Err(ServeError::BadConfig("a rejection needs a reason".into()));
    }
    visible_change(&state, &actor, &id).await?;
    let change = changes::reject(&state, &actor, &id, body.reason).await?;
    Ok(Json(ChangeView::for_caller(&state, &actor, change)))
}
