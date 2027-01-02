//! `/v1/runs*` HTTP handlers. Thin glue: deserialize, call into `runner`/history,
//! map to status codes. All run-mutating logic lives in `runner.rs`.

use crate::serve::error::ServeError;
use crate::serve::history::{DeleteOutcome, ListFilter, RunRecord, RunStatus};
use crate::serve::rbac::AuthContext;
use crate::serve::runner::{self, ConfigFormatWire, SubmitOutcome, SubmitRequest};
use crate::serve::state::ServerState;
use axum::Json;
use axum::extract::{Extension, Path, Query, RawQuery, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Scrub what a run record must not hand back over HTTP: resolved secrets in
/// its error fields (the log redaction writer covers tracing output only),
/// the completion callback's header values and URL credentials, and — for
/// anyone but an admin — the stored config body, which can hold inline
/// credentials.
pub(crate) fn redact_record(rec: &mut RunRecord, actor: &AuthContext) {
    if let Some(e) = &rec.error {
        rec.error = Some(crate::secrets::registry::redact_message(e));
    }
    for inv in &mut rec.invocations {
        if let Some(e) = &inv.error {
            inv.error = Some(crate::secrets::registry::redact_message(e));
        }
    }
    if let Some(cb) = &mut rec.callback {
        cb.url = faucet_core::util::redact_uri_credentials(&cb.url);
        for v in cb.headers.values_mut() {
            *v = "***".to_string();
        }
    }
    if actor.role != crate::serve::rbac::Role::Admin || actor.tenant.is_some() {
        rec.config_body = None;
    }
    // Kept only for a policy change's impact (#1051); never shown.
    rec.policy_projection = None;
    rec.dynamic_rows_digest = None;
    rec.default_base_digest = None;
    // The operator's internal host names, for the run's own network policy.
    rec.operator_hosts = None;
}

/// Why a tenant-scoped principal may not submit a config of its own: loading
/// one resolves references and builds connectors on the server.
pub const TENANT_RAW_CONFIG: &str = "a tenant-scoped principal runs registered templates \
     only: trigger one with POST /v1/tenants/{tenant}/templates/{id}/runs";

/// `POST /v1/runs` → 202. The auth middleware injects the resolved
/// [`AuthContext`] so `submit` can attribute the `run.submit` audit record.
pub async fn submit_run(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Json(req): Json<SubmitRequest>,
) -> Result<axum::response::Response, ServeError> {
    if actor.tenant.is_some() {
        return Err(ServeError::Forbidden(TENANT_RAW_CONFIG.to_string()));
    }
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
        // The server (or the caller) wants approval first (#703): the body
        // is the pending change request, not a run.
        SubmitOutcome::PendingApproval(change) => Ok((
            StatusCode::ACCEPTED,
            Json(runner::pending_approval_body(&change)),
        )
            .into_response()),
    }
}

/// 404 unless a tenant-scoped principal (#709) owns the run. An unscoped
/// principal sees every run without a lookup.
pub(crate) async fn ensure_visible(
    state: &ServerState,
    actor: &AuthContext,
    id: &str,
) -> Result<(), ServeError> {
    if actor.tenant.is_none() {
        return Ok(());
    }
    let rec = state
        .history()
        .get(id)
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    if actor.sees_tenant(rec.tenant.as_deref()) {
        Ok(())
    } else {
        Err(ServeError::NotFound)
    }
}

/// The run record alone, as [`get_run_detail`] (which serves `GET /v1/runs/{id}`)
/// returns it without `log_export`. Fills live `elapsed_secs` for running runs.
pub async fn get_run(
    state: State<ServerState>,
    actor: Extension<AuthContext>,
    id: Path<String>,
) -> Result<Json<RunRecord>, ServeError> {
    get_run_detail(state, actor, id)
        .await
        .map(|Json(detail)| Json(detail.record))
}

/// `GET /v1/runs/{id}`: the run record plus its `log_export` status (#806).
pub async fn get_run_detail(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
) -> Result<Json<RunDetail>, ServeError> {
    let mut rec = state
        .history()
        .get(&id)
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    if !actor.sees_tenant(rec.tenant.as_deref()) {
        return Err(ServeError::NotFound);
    }
    if rec.status == RunStatus::Running
        && let Some(started) = rec.started_at
    {
        rec.elapsed_secs = (Utc::now() - started)
            .to_std()
            .ok()
            .map(|d| d.as_secs_f64());
    }
    redact_record(&mut rec, &actor);
    let log_export = state
        .log_export()
        .view(state.history().as_ref(), &rec)
        .await;
    let callback_delivery = if rec.callback.is_some() && !state.history().degraded() {
        match state
            .history()
            .completion_callback_status(&rec.run_id)
            .await
        {
            Ok(status) => status,
            Err(error) => {
                tracing::warn!(run_id = %rec.run_id, %error, "could not read completion callback status");
                None
            }
        }
    } else {
        None
    };
    Ok(Json(RunDetail {
        record: rec,
        log_export,
        callback_delivery,
    }))
}

/// `GET /v1/runs/{id}`: the run record plus whether its logs reached the log
/// service (#806).
#[derive(Debug, serde::Serialize)]
pub struct RunDetail {
    #[serde(flatten)]
    pub record: RunRecord,
    pub log_export: crate::logship::LogExportView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub callback_delivery: Option<crate::serve::callback::CompletionStatus>,
}

/// `POST /v1/runs/{id}/cancel` → 202 (cancel requested) / 200 (terminal no-op) / 404.
/// In cluster mode, cancel is best-effort: the run may complete on its owning
/// instance before that instance processes the flag. The runtime's `cancel`.
pub async fn cancel_run(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServeError> {
    let principal = crate::runtime::Principal::caller(&state, actor);
    Ok(
        match crate::runtime::server::cancel(&state, &principal, &id).await? {
            crate::runtime::server::CancelOutcome::Requested => StatusCode::ACCEPTED,
            crate::runtime::server::CancelOutcome::Finished => StatusCode::OK,
        },
    )
}

/// `DELETE /v1/runs/{id}` → 204 / 404 / 409 (still running).
pub async fn delete_run(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
) -> Result<StatusCode, ServeError> {
    ensure_visible(&state, &actor, &id).await?;
    match state
        .history()
        .delete(&id)
        .await
        .map_err(ServeError::from)?
    {
        DeleteOutcome::Deleted => {
            crate::serve::audit::write(&state, &actor, "run.delete", Some(id.clone()), None, "ok")
                .await;
            Ok(StatusCode::NO_CONTENT)
        }
        DeleteOutcome::NotFound => Err(ServeError::NotFound),
        DeleteOutcome::StillRunning => Err(ServeError::Conflict(
            "run is still in flight — cancel it before deleting".into(),
        )),
    }
}

/// Query-param wrapper for an RFC3339 timestamp. `application/x-www-form-urlencoded`
/// decodes `+` as a space, which corrupts explicit UTC offsets like `+05:30`; we
/// restore the `+` before parsing, so both `…Z` and `…+05:30` query values work.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DateTimeUtcParam(DateTime<Utc>);

impl<'de> Deserialize<'de> for DateTimeUtcParam {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(d)?;
        // Undo form-encoding's '+' → ' ' substitution before RFC3339 parsing.
        let restored = raw.replace(' ', "+");
        DateTime::parse_from_rfc3339(&restored)
            .map(|dt| DateTimeUtcParam(dt.to_utc()))
            .map_err(serde::de::Error::custom)
    }
}

/// `GET /v1/runs` query string. An unknown parameter is a 400 (#958): a
/// dropped one would hand back an unfiltered list.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListQuery {
    /// Comma-separated status names to include (e.g. `running,completed`); empty
    /// / absent = every status. An unknown token is a 400 — silently ignoring it
    /// would return *unfiltered* results to a caller who typo'd `failed`.
    pub status: Option<String>,
    pub name: Option<String>,
    pub(crate) since: Option<DateTimeUtcParam>,
    pub(crate) until: Option<DateTimeUtcParam>,
    pub limit: Option<usize>,
    pub cursor: Option<String>,
    /// Only runs started for this tenant (#709).
    pub tenant: Option<String>,
    /// Only runs this principal submitted (#998).
    pub submitted_by: Option<String>,
    /// `mine=true`: only runs the caller submitted (#998).
    #[serde(default)]
    pub mine: bool,
    /// Only runs that wrote this catalog dataset (its id) (#998).
    pub dataset_id: Option<String>,
    /// Only runs whose name contains this text, case-sensitively (#998).
    pub name_contains: Option<String>,
    /// Only runs in this execution pool (#957, #998).
    pub pool: Option<String>,
    /// `counts=true`: also return per-status totals over the whole filter
    /// (#998). Off by default: counting reads every matching run.
    #[serde(default)]
    pub counts: bool,
    /// Repeatable `label=key:value` / `label=key` filters, ANDed (#958).
    #[serde(skip)]
    pub label: Vec<String>,
    /// The comma-separated `labels=k:v,k2:v2` alias of `label`.
    #[serde(skip)]
    pub labels: Vec<String>,
}

impl ListQuery {
    /// Parse a raw query string: the repeatable `label` / `labels` pairs by
    /// hand (the form decoder takes one value per key), the rest by serde.
    pub fn from_raw(raw: Option<&str>) -> Result<Self, ServeError> {
        let raw = raw.unwrap_or_default();
        let mut label = Vec::new();
        let mut labels = Vec::new();
        let mut rest = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in url::form_urlencoded::parse(raw.as_bytes()) {
            match k.as_ref() {
                "label" => label.push(v.into_owned()),
                "labels" => labels.push(v.into_owned()),
                _ => {
                    rest.append_pair(&k, &v);
                }
            }
        }
        let uri: axum::http::Uri = format!("/?{}", rest.finish())
            .parse()
            .map_err(|e: axum::http::uri::InvalidUri| ServeError::BadConfig(e.to_string()))?;
        let Query(mut q) = Query::<ListQuery>::try_from_uri(&uri)
            .map_err(|e| ServeError::BadConfig(e.body_text()))?;
        q.label = label;
        q.labels = labels;
        Ok(q)
    }
}

/// `GET /v1/runs` response body.
#[derive(Debug, Serialize)]
pub struct ListResponse {
    pub runs: Vec<RunRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// Every run the filter matches, per status, ignoring `limit` and
    /// `cursor` (#998): exact totals, not just the page. Present only when
    /// the request asked for them (`counts=true`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub counts: Option<crate::serve::history::StatusCounts>,
}

/// The page for `filter`, plus its per-status totals when `with_counts`.
pub(crate) async fn list_page(
    history: &dyn crate::serve::history::RunHistory,
    filter: &ListFilter,
    with_counts: bool,
) -> Result<
    (
        crate::serve::history::ListPage,
        Option<crate::serve::history::StatusCounts>,
    ),
    ServeError,
> {
    // The page and its counts are two reads. When the history switches between
    // its persistent store and the in-memory fallback in between, they would
    // describe different stores: read both again, and fail the request if the
    // store keeps moving (#1168, R409).
    let state = || (history.store_generation(), history.degraded());
    for _ in 0..2 {
        let before = state();
        let page = history.list(filter).await.map_err(ServeError::from)?;
        if !with_counts {
            return Ok((page, None));
        }
        let counts = history
            .count_by_status(filter)
            .await
            .map_err(ServeError::from)?;
        if state() == before {
            return Ok((page, Some(counts)));
        }
    }
    Err(ServeError::Unavailable(
        "the run history switched stores while answering; retry shortly".into(),
    ))
}

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 500;

impl ListQuery {
    fn into_filter(self, actor: &AuthContext) -> Result<ListFilter, ServeError> {
        // Reject unknown status tokens instead of dropping them: a dropped
        // token leaves the vec empty, and an empty vec means "every status" —
        // a monitoring script that typo'd `?status=faild` would silently
        // receive ALL runs instead of an error.
        let status = match self.status.as_deref() {
            None => Vec::new(),
            Some(raw) => raw
                .split(',')
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(|t| {
                    RunStatus::parse(t).ok_or_else(|| {
                        ServeError::BadConfig(format!(
                            "unknown status '{t}' — valid values: queued, pending, running, \
                             sharded, completed, failed, cancelled"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        };
        let submitted_by = match (self.mine, self.submitted_by) {
            (false, by) => by,
            (true, None) => Some(actor.principal.clone()),
            (true, Some(_)) => {
                return Err(ServeError::BadConfig(
                    "set `mine` or `submitted_by`, not both".into(),
                ));
            }
        };
        if let Some(d) = self.dataset_id.as_deref()
            && !crate::serve::history::is_dataset_id(d)
        {
            return Err(ServeError::BadConfig(format!(
                "invalid `dataset_id` '{d}': a catalog dataset id is letters, digits and `-`"
            )));
        }
        let name_contains = self.name_contains.filter(|n| !n.is_empty());
        let pool = self.pool.filter(|p| !p.is_empty());
        if let Some(p) = pool.as_deref() {
            crate::serve::pools::validate_name(p).map_err(ServeError::BadConfig)?;
        }
        Ok(ListFilter {
            submitted_by,
            dataset_id: self.dataset_id,
            upstream_run: None,
            name_contains,
            pool,
            status,
            name: self.name,
            since: self.since.map(|p| p.0),
            until: self.until.map(|p| p.0),
            limit: self.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT),
            cursor: self.cursor,
            tenant: actor.tenant_filter(self.tenant)?,
            labels: crate::serve::history::labels::parse_filters(&self.label, &self.labels)
                .map_err(ServeError::BadConfig)?,
        })
    }
}

/// `GET /v1/runs` → 200.
pub async fn list_runs(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    RawQuery(raw): RawQuery,
) -> Result<Json<ListResponse>, ServeError> {
    let query = ListQuery::from_raw(raw.as_deref())?;
    let with_counts = query.counts;
    let filter = query.into_filter(&actor)?;
    let (page, counts) = list_page(state.history().as_ref(), &filter, with_counts).await?;
    let mut runs = page.runs;
    for rec in &mut runs {
        redact_record(rec, &actor);
        // A listing never carries the stored config (a clustered run's body
        // can be megabytes, and the console polls this every few seconds):
        // `GET /v1/runs/{id}` and `/config` give it (#1190, SERVE-API-L17).
        rec.config_body = None;
    }
    Ok(Json(ListResponse {
        runs,
        next_cursor: page.next_cursor,
        counts,
    }))
}

/// `GET /v1/runs/{id}/config` response body (#998).
#[derive(Debug, Serialize)]
pub struct RunConfigResponse {
    /// `yaml` or `json`, as submitted.
    pub format: crate::serve::load::ConfigFormat,
    /// The stored config. Sealed secret params stay `${sealed:N}` tokens.
    pub body: String,
    /// Whether values were masked: credential-looking keys for anyone but an
    /// unscoped admin, and registered secrets for everyone.
    pub redacted: bool,
}

/// The mask written over a credential-looking value.
const MASK: &str = "***";

/// Mask every string value under a credential-looking key (and every scalar
/// below one) in a parsed config, keeping whole `${…}` references, which name a
/// secret rather than hold it. Returns whether anything was masked.
fn mask_credentials(v: &mut serde_json::Value, under_secret: bool) -> bool {
    use serde_json::Value;
    match v {
        Value::Object(map) => {
            let mut masked = false;
            for (k, child) in map.iter_mut() {
                let secret = under_secret || crate::hub::catalog::is_secret_key(k);
                masked |= mask_credentials(child, secret);
            }
            masked
        }
        Value::Array(items) => items
            .iter_mut()
            .fold(false, |m, child| mask_credentials(child, under_secret) | m),
        Value::String(s) if under_secret && !s.is_empty() && !is_reference(s) => {
            *s = MASK.to_string();
            true
        }
        Value::Number(_) | Value::Bool(_) if under_secret => {
            *v = Value::String(MASK.to_string());
            true
        }
        _ => false,
    }
}

/// Whether `s` is exactly one `${…}` reference, which names a secret rather than holds it.
fn is_reference(s: &str) -> bool {
    s.strip_prefix("${")
        .and_then(|rest| rest.strip_suffix('}'))
        .is_some_and(|inner| !inner.contains(['{', '}']))
}

/// The stored body as a viewer may see it: re-rendered in its own format with
/// credentials masked, or `None` when it does not parse (then nothing of it
/// is shown).
fn masked_body(body: &str, format: crate::serve::load::ConfigFormat) -> Option<(String, bool)> {
    let mut doc: serde_json::Value = crate::yaml::from_str(body).ok()?;
    let masked = mask_credentials(&mut doc, false);
    let out = match format {
        crate::serve::load::ConfigFormat::Json => serde_json::to_string_pretty(&doc).ok()?,
        crate::serve::load::ConfigFormat::Yaml => crate::yaml::to_string(&doc).ok()?,
    };
    Some((out, masked))
}

/// `GET /v1/runs/{id}/config` → 200 the run's stored config / 404 when the
/// run is unknown, belongs to another tenant, or no config was stored (only
/// clustered runs store one). An unscoped admin gets the body as stored;
/// everyone else gets it with credential-looking values masked. Audited as
/// `run.config`.
pub async fn get_run_config(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
) -> Result<Json<RunConfigResponse>, ServeError> {
    let rec = state
        .history()
        .get(&id)
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    if !actor.sees_tenant(rec.tenant.as_deref()) {
        return Err(ServeError::NotFound);
    }
    let Some(stored) = rec.config_body.as_deref() else {
        return Err(ServeError::NotFound);
    };
    let stored = &*crate::serve::sealed::open_body(&state, &rec.run_id, stored)?;
    let format = rec.config_format.unwrap_or_default();
    let full = actor.role == crate::serve::rbac::Role::Admin && actor.tenant.is_none();
    let (body, masked) = if full {
        (stored.to_string(), false)
    } else {
        masked_body(stored, format).ok_or_else(|| {
            ServeError::Internal("the stored config does not parse; it is not shown".into())
        })?
    };
    let scrubbed = crate::secrets::registry::redact_message(&body);
    let redacted = masked || scrubbed != body;
    crate::serve::audit::write(&state, &actor, "run.config", Some(id), None, "ok").await;
    Ok(Json(RunConfigResponse {
        format,
        body: scrubbed,
        redacted,
    }))
}

/// `POST /v1/runs/{id}/rollback` request body (#706).
#[derive(Debug, Deserialize, Default)]
pub struct RollbackRequest {
    /// The invocation to undo — one of the run's `invocations[].run_id`.
    /// Optional when the run has exactly one invocation.
    #[serde(default)]
    pub invocation_id: Option<String>,
    /// The row that invocation wrote (default: search every root's state).
    #[serde(default)]
    pub row: Option<String>,
    /// The pipeline config the run was made with. Optional when the server
    /// stored the run's config (cluster mode); required otherwise.
    #[serde(default)]
    pub config: Option<String>,
    #[serde(default)]
    pub config_format: ConfigFormatWire,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub force: bool,
    /// Finish an interrupted rollback of this invocation (#1168): the same
    /// call as a retry, audited as `run.rollback.resume`. A completion adds
    /// nothing to what was recorded when the rollback began, so `force` here
    /// is only the original request's.
    #[serde(default)]
    pub resume: bool,
}

/// `POST /v1/runs/{id}/rollback` → 200 with the
/// [`RollbackReport`](crate::rollback::RollbackReport) (`applied: false` +
/// `conflicts > 0` means the rollback was refused because a later run changed
/// the keys — pass `force`). Admin-only; audited as `run.rollback`. The
/// runtime's `rollback`.
pub async fn rollback_run(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    body: Option<Json<RollbackRequest>>,
) -> Result<Json<crate::rollback::RollbackReport>, ServeError> {
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let principal = crate::runtime::Principal::caller(&state, actor);
    crate::runtime::server::rollback(&state, &principal, &id, req)
        .await
        .map(Json)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datetime_param_restores_form_encoded_plus() {
        // form-encoding turns the '+' of an offset into a space; the wrapper must
        // restore it so both offset and Z forms parse to the same UTC instant.
        let spaced: DateTimeUtcParam =
            serde_json::from_value(serde_json::json!("2026-01-01T00:00:00 05:30")).unwrap();
        let plus = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00+05:30")
            .unwrap()
            .to_utc();
        assert_eq!(spaced.0, plus);

        let zulu: DateTimeUtcParam =
            serde_json::from_value(serde_json::json!("2026-01-01T00:00:00Z")).unwrap();
        assert_eq!(
            zulu.0,
            chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .to_utc()
        );
    }

    fn global() -> AuthContext {
        AuthContext::system("test")
    }

    /// The run list leaves the stored config out; the single-run read of an
    /// admin keeps it (#1190, SERVE-API-L17).
    #[tokio::test]
    async fn the_run_list_never_carries_the_stored_config() {
        let state = crate::serve::test_support::test_state();
        let mut rec = RunRecord::queued(
            "r-body".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.status = RunStatus::Completed;
        rec.config_body = Some("version: 1".into());
        state.history().upsert(&rec).await.unwrap();
        let Json(listed) = list_runs(State(state.clone()), Extension(global()), RawQuery(None))
            .await
            .unwrap();
        assert_eq!(listed.runs.len(), 1);
        assert!(listed.runs[0].config_body.is_none());
        let Json(one) = get_run(State(state), Extension(global()), Path("r-body".into()))
            .await
            .unwrap();
        assert_eq!(one.config_body.as_deref(), Some("version: 1"));
    }

    /// #956: a finished run's stored body has only tokens left, so a rollback
    /// asks for the config rather than loading it.
    #[tokio::test]
    async fn a_rollback_of_a_sealed_run_asks_for_its_config() {
        let state = crate::serve::test_support::test_state();
        let mut rec = RunRecord::queued(
            "r-sealed".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.status = RunStatus::Completed;
        rec.config_body =
            Some(r#"{"version":1,"pipeline":{"source":{"config":{"p":"${sealed:0}"}}}}"#.into());
        state.history().upsert(&rec).await.unwrap();
        let err = rollback_run(
            State(state),
            Extension(global()),
            Path("r-sealed".into()),
            Some(Json(RollbackRequest {
                invocation_id: Some("inv-1".into()),
                dry_run: true,
                ..Default::default()
            })),
        )
        .await
        .unwrap_err();
        let ServeError::Unprocessable { message, .. } = &err else {
            panic!("{err:?}");
        };
        assert!(
            message.contains("sealed `secret: true`") && message.contains("pass `config`"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn a_rollback_is_disabled_under_require_approval_run_but_a_dry_run_answers() {
        let mut cfg = crate::serve::test_support::test_config();
        cfg.require_approval = vec![crate::serve::changes::ChangeKind::Run];
        let state = crate::serve::test_support::state_from(&cfg);
        let mut rec = RunRecord::queued(
            "r1".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.status = RunStatus::Completed;
        rec.invocations
            .push(crate::serve::history::InvocationRecord {
                row_id: "default".into(),
                parent_record_key: None,
                run_id: Some("inv-1".into()),
                records_written: 0,
                duration_ms: 0,
                error: None,
                usage: None,
                batches: None,
                source_lag: None,
                rows: None,
                skipped: false,
                status: None,
                feed_error: None,
                dataset: None,
            });
        state.history().upsert(&rec).await.unwrap();
        let config = "version: 1\nname: rb\npipeline:\n  source: { type: csv, config: { path: ./in.csv } }\n  sink: { type: jsonl, config: { path: ./out.jsonl } }\n".to_string();
        let req = |dry_run| RollbackRequest {
            config: Some(config.clone()),
            dry_run,
            ..Default::default()
        };
        let err = rollback_run(
            State(state.clone()),
            Extension(global()),
            Path("r1".into()),
            Some(Json(req(false))),
        )
        .await
        .unwrap_err();
        let ServeError::Forbidden(m) = &err else {
            panic!("{err:?}");
        };
        assert!(m.contains("run rollback") && m.contains("dry_run"), "{m}");
        let err = rollback_run(
            State(state),
            Extension(global()),
            Path("r1".into()),
            Some(Json(req(true))),
        )
        .await
        .unwrap_err();
        assert!(
            !matches!(err, ServeError::Forbidden(_)),
            "a dry run is not refused: {err:?}"
        );
    }

    #[test]
    fn list_query_scopes_a_tenant_principal() {
        let q = |tenant: Option<&str>| ListQuery {
            status: None,
            name: None,
            since: None,
            until: None,
            limit: None,
            cursor: None,
            tenant: tenant.map(str::to_string),
            ..Default::default()
        };
        let mut scoped = global();
        scoped.tenant = Some("acme".into());
        assert_eq!(
            q(None).into_filter(&scoped).unwrap().tenant.as_deref(),
            Some("acme")
        );
        assert!(q(Some("globex")).into_filter(&scoped).is_err());
        assert_eq!(
            q(Some("globex"))
                .into_filter(&global())
                .unwrap()
                .tenant
                .as_deref(),
            Some("globex")
        );
    }

    #[test]
    fn from_raw_collects_label_filters_and_refuses_unknown_keys() {
        let q = ListQuery::from_raw(Some(
            "label=team%3Adata&label=env:prod&labels=a:1,b&status=failed&limit=5&since=2026-10-01T00:00:00%2B05:30",
        ))
        .unwrap();
        assert_eq!(q.label, ["team:data", "env:prod"]);
        assert_eq!(q.labels, ["a:1,b"]);
        assert_eq!(q.limit, Some(5));
        let f = q.into_filter(&global()).unwrap();
        assert_eq!(f.labels.len(), 4);
        assert_eq!(f.labels[3].value, None);
        assert_eq!(f.status, vec![RunStatus::Failed]);
        assert_eq!(
            f.since.unwrap().to_rfc3339(),
            "2026-09-30T18:30:00+00:00",
            "an encoded '+' offset survives the re-encode"
        );
        assert!(ListQuery::from_raw(None).unwrap().label.is_empty());
        let err = ListQuery::from_raw(Some("lables=x")).unwrap_err();
        assert!(
            matches!(err, ServeError::BadConfig(ref m) if m.contains("lables")),
            "{err:?}"
        );
        let many = (0..11)
            .map(|i| format!("label=k{i}"))
            .collect::<Vec<_>>()
            .join("&");
        let err = ListQuery::from_raw(Some(&many))
            .unwrap()
            .into_filter(&global())
            .unwrap_err();
        assert!(matches!(err, ServeError::BadConfig(ref m) if m.contains("at most 10")));
    }

    #[test]
    fn list_query_clamps_limit() {
        let q = ListQuery {
            status: None,
            name: None,
            since: None,
            until: None,
            limit: Some(99999),
            cursor: None,
            tenant: None,
            ..Default::default()
        };
        assert_eq!(q.into_filter(&global()).unwrap().limit, MAX_LIMIT);
        let q = ListQuery {
            status: Some("failed, completed".to_string()),
            name: None,
            since: None,
            until: None,
            limit: None,
            cursor: None,
            tenant: None,
            ..Default::default()
        };
        let f = q.into_filter(&global()).unwrap();
        assert_eq!(f.limit, DEFAULT_LIMIT);
        assert_eq!(f.status, vec![RunStatus::Failed, RunStatus::Completed]);
    }

    #[test]
    fn list_query_rejects_unknown_status_token() {
        // A typo must be a 400, not a silently-unfiltered result: dropping the
        // token would leave the vec empty, and empty means "every status".
        let q = ListQuery {
            status: Some("faild".to_string()),
            name: None,
            since: None,
            until: None,
            limit: None,
            cursor: None,
            tenant: None,
            ..Default::default()
        };
        let err = q.into_filter(&global()).unwrap_err();
        assert!(matches!(err, ServeError::BadConfig(ref m) if m.contains("faild")));
        // …and one bad token among good ones still rejects the request.
        let q = ListQuery {
            status: Some("failed,Completed".to_string()),
            name: None,
            since: None,
            until: None,
            limit: None,
            cursor: None,
            tenant: None,
            ..Default::default()
        };
        assert!(q.into_filter(&global()).is_err(), "case-sensitive tokens");
        // A trailing comma (empty token) is tolerated.
        let q = ListQuery {
            status: Some("failed,".to_string()),
            name: None,
            since: None,
            until: None,
            limit: None,
            cursor: None,
            tenant: None,
            ..Default::default()
        };
        assert_eq!(
            q.into_filter(&global()).unwrap().status,
            vec![RunStatus::Failed]
        );
    }

    #[tokio::test]
    async fn get_run_returns_the_record_without_log_export() {
        use crate::serve::history::RunRecord;
        use crate::serve::test_support::test_state;

        let state = test_state();
        let rec = RunRecord::queued("r1".into(), None, Default::default(), None, Utc::now());
        state.history().upsert(&rec).await.unwrap();

        let Json(got) = get_run(
            axum::extract::State(state.clone()),
            axum::extract::Extension(global()),
            axum::extract::Path("r1".into()),
        )
        .await
        .unwrap();
        assert_eq!(got.run_id, "r1");
        assert!(
            serde_json::to_value(&got)
                .unwrap()
                .get("log_export")
                .is_none()
        );

        let missing = get_run(
            axum::extract::State(state),
            axum::extract::Extension(global()),
            axum::extract::Path("nope".into()),
        )
        .await;
        assert!(matches!(missing, Err(ServeError::NotFound)));
    }

    #[tokio::test]
    async fn cancel_pending_run_in_cluster_mode_cancels_it() {
        use crate::serve::history::{RunRecord, RunStatus};
        use crate::serve::test_support::test_state_clustered;
        use chrono::Utc;

        let state = test_state_clustered();
        // A pending run with no local token (simulating an unclaimed cluster run).
        let mut rec = RunRecord::queued("p1".into(), None, Default::default(), None, Utc::now());
        rec.status = RunStatus::Pending;
        state.history().upsert(&rec).await.unwrap();

        let resp = cancel_run(
            axum::extract::State(state.clone()),
            axum::extract::Extension(AuthContext {
                principal: "test".into(),
                role: crate::serve::rbac::Role::Admin,
                source_ip: None,
                tenant: None,
            }),
            axum::extract::Path("p1".into()),
        )
        .await
        .unwrap()
        .into_response();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(
            state.history().get("p1").await.unwrap().unwrap().status,
            RunStatus::Cancelled
        );
    }

    #[test]
    fn credentials_are_masked_and_references_kept() {
        use crate::serve::load::ConfigFormat;
        let body = "version: 1\nvars:\n  api_token: plain-secret\n  db_password: \"${env:PG_PASS}\"\n  port: 5432\n\
                    auth:\n  idp:\n    type: static\n    config:\n      secret: [s1, 7]\n      pin: 1234\n      enabled: true\n";
        let (out, masked) = masked_body(body, ConfigFormat::Yaml).unwrap();
        assert!(masked);
        assert!(
            !out.contains("plain-secret") && !out.contains("s1"),
            "{out}"
        );
        assert!(out.contains("${env:PG_PASS}"), "{out}");
        assert!(out.contains("5432"), "a port is not a credential: {out}");
        let (json, _) = masked_body(
            r#"{"vars":{"client_secret":"x","name":"orders"}}"#,
            ConfigFormat::Json,
        )
        .unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["vars"]["client_secret"], "***");
        assert_eq!(v["vars"]["name"], "orders");
        let (_, masked) = masked_body("version: 1\nname: plain\n", ConfigFormat::Yaml).unwrap();
        assert!(!masked);
        assert!(masked_body("a: [unclosed", ConfigFormat::Yaml).is_none());
    }

    #[test]
    fn a_secret_with_an_embedded_reference_is_masked() {
        use crate::serve::load::ConfigFormat;
        let body = "vars:\n  api_token: tok_live_abc${x}\n  db_password: \"${env:PG_PASS}\"\n";
        let (out, masked) = masked_body(body, ConfigFormat::Yaml).unwrap();
        assert!(masked);
        assert!(!out.contains("tok_live_abc"), "{out}");
        assert!(out.contains("${env:PG_PASS}"), "{out}");
        assert!(is_reference("${vault:a/b#c}"));
        assert!(!is_reference("${a}${b}"));
        assert!(!is_reference("x${a}"));
    }
}
