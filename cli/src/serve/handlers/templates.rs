//! `/v1/templates*` — the pipeline template registry + parameterized trigger
//! API (#444).
//!
//! Thin adapters over [`crate::templates`]: deserialize, call, map to a status
//! code. Registration/read/delete need the `TemplateAdmin` / `TemplateRead`
//! permissions; triggering a run needs **both** `TemplateRead` (to resolve the
//! template) and `RunWrite` (to start a run), and then flows through the very
//! same [`crate::serve::runner::submit`] as `POST /v1/runs` — so idempotency
//! keys, `doctor_first`, queue limits, cluster dispatch, metrics, and the audit
//! log all behave identically.

use crate::serve::error::ServeError;
use crate::serve::history::templates::{
    TemplateRecord, TemplateState, TemplateSummary, VersionChannel, VersionSelector,
};
use crate::serve::rbac::AuthContext;
use crate::serve::runner::{self, ConfigFormatWire, SubmitResponse};
use crate::serve::state::ServerState;
use crate::templates::{RegisterRequest, TemplateStore};
use axum::Json;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Map a `CliError` from the templates layer onto an HTTP status. A missing
/// template is a 404; anything the caller could have sent differently is a 422;
/// a registry failure is a 500.
pub(crate) fn map_err(e: crate::error::CliError) -> ServeError {
    use crate::error::CliError;
    match e {
        CliError::UnknownPipelineTemplate { .. } => ServeError::NotFound,
        CliError::Internal(m) => ServeError::Internal(m),
        CliError::HistoryUnavailable(m) => ServeError::Unavailable(m),
        refused @ CliError::VersionNotPassing { .. } => not_passing(refused),
        other
            if crate::select::is_selection_error(&other)
                || crate::run_deps::is_run_dependency_error(&other) =>
        {
            ServeError::BadConfig(other.to_string())
        }
        other => ServeError::Unprocessable {
            message: other.to_string(),
            details: None,
        },
    }
}

/// A label refused because the version is not `passing` (#856): 422 with the
/// status and failing cases under `details.tests`, so a client can list them
/// without parsing the message.
pub(crate) fn not_passing(e: crate::error::CliError) -> ServeError {
    let details = match &e {
        crate::error::CliError::VersionNotPassing {
            id,
            version,
            status,
            action,
            reason,
            failing,
        } => Some(serde_json::json!({
            "tests": {
                "id": id, "version": version, "status": status, "action": action,
                "reason": reason, "failing": failing
            }
        })),
        _ => None,
    };
    ServeError::Unprocessable {
        message: e.to_string(),
        details,
    }
}

/// The server's own run-history backend doubles as the template registry, so a
/// `--history sqlite:…`/`postgres://…` server persists templates across
/// restarts and shares them across a cluster.
fn store(state: &ServerState) -> TemplateStore {
    state.history()
}

/// Whether the server gates `kind` behind an approved change request: it, or
/// the kind that governs it, is in `--require-approval`.
fn gated(state: &ServerState, kind: crate::serve::changes::ChangeKind) -> bool {
    state.requires_approval(kind)
        || kind
            .governed_by()
            .is_some_and(|g| state.requires_approval(g))
}

/// Refuse a lifecycle call whose change kind the server gates behind an
/// approved change request (`--require-approval`, #703). An approved request
/// executes through the template store, not these handlers.
fn approval_gate(
    state: &ServerState,
    kinds: &[crate::serve::changes::ChangeKind],
) -> Result<(), ServeError> {
    match kinds.iter().find(|k| gated(state, **k)) {
        Some(k) => Err(ServeError::Conflict(format!(
            "this server requires an approved change request for {k} (--require-approval): \
             propose it with POST /v1/changes (kind `{k}`) and have it approved"
        ))),
        None => Ok(()),
    }
}

// ── POST /v1/templates ──────────────────────────────────────────────────────

/// `POST /v1/templates` request body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterBody {
    /// Registry id. Derived from the config's `name:` when omitted.
    #[serde(default)]
    pub id: Option<String>,
    /// The config document, stored verbatim.
    pub config: String,
    #[serde(default)]
    pub config_format: ConfigFormatWire,
    #[serde(default)]
    pub description: Option<String>,
    /// Named environment channels to point at the newly registered version
    /// (`dev`, `pre-prod`, …). Derived channels are rejected.
    #[serde(default)]
    pub tags: Vec<VersionChannel>,
    /// Launch the new version immediately, making it `stable`. Off by default: a
    /// register is inert so a new build never moves existing callers.
    #[serde(default)]
    pub launch: bool,
}

/// `POST /v1/templates` response: the version's summary, plus the bundle run
/// recorded on it (every version with a `tests:` block is tested as it is
/// registered) and where an inherited `tests:` block came from.
#[derive(Debug, Serialize)]
pub struct RegisterResponse {
    #[serde(flatten)]
    pub summary: TemplateSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tests: Option<crate::serve::history::templates::TemplateTestResult>,
    /// The version whose `tests:` block this one inherited (#856): a launched
    /// template's version registered without one takes the newest earlier
    /// block into its stored body.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tests_inherited_from: Option<u32>,
    /// Other templates re-tested because their newest version last failed
    /// for want of this one as a companion (#951).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub companions_retested: Vec<crate::serve::history::templates::TemplateTestResult>,
}

/// `POST /v1/templates` → 201 with the newly registered version's summary.
pub async fn register_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Json(body): Json<RegisterBody>,
) -> Result<(StatusCode, Json<RegisterResponse>), ServeError> {
    use crate::serve::changes::ChangeKind;
    if body.launch || !body.tags.is_empty() {
        approval_gate(
            &state,
            &[ChangeKind::TemplateRegister, ChangeKind::TemplateLaunch],
        )?;
    } else {
        approval_gate(&state, &[ChangeKind::TemplateRegister])?;
    }
    let mut registered = crate::templates::register_staged(
        &store(&state),
        RegisterRequest {
            id: body.id,
            body: body.config,
            format: body.config_format.into(),
            description: body.description,
            tags: body.tags,
            launch: body.launch,
            created_by: Some(actor.principal.clone()),
        },
    )
    .await
    .map_err(map_err)?;
    let after = registered.after.take();
    let after_stage = registered.after_stage;
    let record = registered.record;

    // `config_fingerprint` carries the sha256 of the registered document — a
    // genuine config fingerprint, and a stable identifier for exactly what was
    // stored. Which template/version it became is in the structured log line
    // below and, durably, in the registry record's own `created_by`/`created_at`.
    let fingerprint = crate::serve::idempotency::fingerprint(
        &serde_json::Value::String(record.body.clone()),
        record.name.as_deref(),
    );
    tracing::info!(
        principal = %actor.principal,
        template = %record.id,
        version = record.version,
        "registered pipeline template"
    );
    crate::serve::audit::record(
        &state,
        &actor,
        "template.register",
        None,
        Some(fingerprint),
        Some(format!("template:{}@{}", record.id, record.version)),
        "ok",
    )
    .await;
    // Stored and audited; a refused test run, channel or launch is still the
    // answer.
    if let Some(e) = after {
        let stage = after_stage.unwrap_or(crate::templates::RegistrationStage::Channel);
        return Err(refused_after_register(&state, &actor, &record, stage, e).await);
    }
    let mut summary = record.summary();
    summary
        .warnings
        .extend(register_warnings(&state, &record).await);
    Ok((
        StatusCode::CREATED,
        Json(RegisterResponse {
            summary,
            tests: registered.tests,
            tests_inherited_from: registered.tests_inherited_from,
            companions_retested: registered.companions_retested,
        }),
    ))
}

/// The warnings a registration carries: a pipeline that would violate the
/// server policy, a sink chosen by a caller, host-identity connectors behind
/// caller params. Shared by `POST /v1/templates` and the MCP `register_template`
/// tool so both answer the same (#1190 MCP-L1/L15).
pub(crate) async fn register_warnings(
    state: &ServerState,
    record: &crate::serve::history::templates::TemplateRecord,
) -> Vec<String> {
    #[cfg_attr(not(feature = "policy"), allow(unused_mut))]
    let mut warnings: Vec<String> = Vec::new();
    // Data-flow policy (#702): a registered pipeline that would violate the
    // server policy is warned about — it may be composed with a compliant sink
    // later — and refused at trigger time by the submit gate.
    #[cfg(feature = "policy")]
    if let Ok(layer) = crate::serve::policies::server_layer(state).await
        && let Some(policy) = layer.spec
        && record.kind == crate::hub::TemplateKind::Pipeline
    {
        let parsed: Result<serde_json::Value, String> = match record.format {
            crate::serve::load::ConfigFormat::Yaml => {
                crate::yaml::from_str(&record.body).map_err(|e| e.to_string())
            }
            crate::serve::load::ConfigFormat::Json => {
                serde_json::from_str(&record.body).map_err(|e| e.to_string())
            }
        };
        if let Ok(doc) = parsed
            && let Ok(cfg) = crate::templates::store::validate_pipeline_body(&doc)
            && let Ok(nodes) = crate::expand::expand(&crate::partition::offline(&cfg))
            && let Ok(report) = crate::policy::evaluate_nodes(&policy, &nodes, &Default::default())
            && report.violated()
        {
            for v in report.all_violations() {
                tracing::warn!(template = %record.id, "policy: {v}");
                warnings.push(format!("policy: {v}"));
            }
        }
    }
    #[cfg(feature = "policy")]
    {
        let parsed: Option<serde_json::Value> = match record.format {
            crate::serve::load::ConfigFormat::Yaml => crate::yaml::from_str(&record.body).ok(),
            crate::serve::load::ConfigFormat::Json => serde_json::from_str(&record.body).ok(),
        };
        for warning in parsed
            .as_ref()
            .map(crate::policy::caller_chosen_sink_warnings)
            .unwrap_or_default()
        {
            tracing::warn!(template = %record.id, "{warning}");
            warnings.push(warning);
        }
    }
    // Caller params reaching the server identity are refused at trigger time.
    if let Some(warning) = host_identity_warning(state, record) {
        tracing::warn!(template = %record.id, "{warning}");
        warnings.push(warning);
    }
    warnings
}

/// The warning for a registered pipeline template whose connectors use the
/// server's own identity and whose params a caller may supply, while the
/// server refuses host credentials to callers.
fn host_identity_warning(
    state: &ServerState,
    record: &crate::serve::history::templates::TemplateRecord,
) -> Option<String> {
    if record.kind != crate::hub::TemplateKind::Pipeline
        || state.references().caller().allows_host_credentials()
    {
        return None;
    }
    let doc: serde_json::Value = match record.format {
        crate::serve::load::ConfigFormat::Yaml => crate::yaml::from_str(&record.body).ok()?,
        crate::serve::load::ConfigFormat::Json => serde_json::from_str(&record.body).ok()?,
    };
    if doc
        .get("params")
        .and_then(serde_json::Value::as_object)
        .is_none_or(|p| p.is_empty())
    {
        return None;
    }
    let cfg = crate::templates::store::validate_pipeline_body(&doc).ok()?;
    let nodes = crate::expand::expand(&crate::partition::offline(&cfg)).ok()?;
    let found = crate::serve::host_identity::uses(&cfg, &nodes);
    let first = found.first()?;
    Some(format!(
        "host credentials: {} `{}` authenticates with the server's own identity, so a run whose \
         caller-supplied params land in its config is refused unless `faucet serve` runs with \
         `{}` (never for a tenant)",
        first.at,
        first.kind,
        crate::serve::host_identity::FLAG
    ))
}

// ── GET /v1/templates ───────────────────────────────────────────────────────

/// `GET /v1/templates` response body.
#[derive(Debug, Serialize)]
pub struct ListResponse {
    pub templates: Vec<TemplateSummary>,
    /// Remote origins this server pulls templates from (`--templates-sync`),
    /// so a client can offer "sync now" / "publish" only when they exist.
    /// Omitted when the server has no origins.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync: Option<SyncInfo>,
}

/// Summary of the server's template origins.
#[derive(Debug, Clone, Serialize)]
pub struct SyncInfo {
    pub origins: Vec<SyncOriginInfo>,
}

/// One origin, as the console shows it.
#[derive(Debug, Clone, Serialize)]
pub struct SyncOriginInfo {
    pub name: String,
    pub kind: &'static str,
    pub prefix: String,
    pub launch: String,
    pub prune: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

#[cfg(feature = "templates-sync")]
fn sync_info(state: &ServerState) -> Option<SyncInfo> {
    let file = state.templates_sync()?;
    Some(SyncInfo {
        origins: file
            .origins
            .iter()
            .map(|o| SyncOriginInfo {
                name: o.name.clone(),
                kind: o.source.kind(),
                prefix: o.prefix.clone(),
                launch: serde_json::to_value(o.launch)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default(),
                prune: serde_json::to_value(o.prune)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default(),
                interval_secs: o.interval_secs,
            })
            .collect(),
    })
}

#[cfg(not(feature = "templates-sync"))]
fn sync_info(_state: &ServerState) -> Option<SyncInfo> {
    None
}

/// `GET /v1/templates` query: `?kind=source-template|sink-template|pipeline`,
/// `?view=launches&limit=N` for the newest launches across templates.
#[derive(Debug, Default, Deserialize)]
pub struct ListQuery {
    #[serde(default)]
    pub kind: Option<crate::hub::TemplateKind>,
}

/// `GET /v1/templates?view=launches&limit=N` (read beside [`ListQuery`]).
#[derive(Debug, Default, Deserialize)]
pub struct ViewQuery {
    #[serde(default)]
    pub view: Option<ListView>,
    #[serde(default)]
    pub limit: Option<usize>,
}

/// The alternative shapes of `GET /v1/templates`.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ListView {
    /// The newest launch-log rows across templates.
    Launches,
}

/// The template list every list view shares: assembled with bounded
/// concurrency and cached for a few seconds, invalidated at once by a write
/// made through this process. A display read only; nothing that decides
/// (trigger, launch, gate) reads it (#1190, SERVE-API-M5).
pub(crate) async fn cached_list(
    state: &ServerState,
) -> Result<std::sync::Arc<Vec<TemplateSummary>>, ServeError> {
    // A cached registry view is never served while the history is degraded:
    // the registry is not served from the empty in-memory fallback.
    refuse_registry_while_degraded(state)?;
    let store = store(state);
    state
        .caches()
        .templates
        .get(crate::templates::generation(), || async {
            crate::templates::list_with_state(&store)
                .await
                .map_err(map_err)
        })
        .await
}

/// Refuse a registry read answered from a cache while the history is
/// degraded (a cache hit would otherwise hide that the store is unreachable).
pub(crate) fn refuse_registry_while_degraded(state: &ServerState) -> Result<(), ServeError> {
    if state.history().degraded() {
        return Err(ServeError::Unavailable(
            crate::runtime::server::HISTORY_UNAVAILABLE.into(),
        ));
    }
    Ok(())
}

/// Most launch rows `?view=launches` returns.
const LAUNCHES_MAX: usize = 200;
const LAUNCHES_DEFAULT: usize = 20;

/// One launch row of `?view=launches`: the template it belongs to and the log entry.
#[derive(Debug, Serialize)]
pub struct LaunchRow {
    pub id: String,
    #[serde(flatten)]
    pub launch: crate::serve::history::templates::LaunchRecord,
}

/// `GET /v1/templates?view=launches` → 200. The newest `limit` (default 20,
/// at most 200) launches across every launched template, newest first.
async fn list_launches(
    state: &ServerState,
    limit: Option<usize>,
) -> Result<Json<Value>, ServeError> {
    let limit = limit.unwrap_or(LAUNCHES_DEFAULT).clamp(1, LAUNCHES_MAX);
    refuse_registry_while_degraded(state)?;
    // One launch-log read per launched template, so the composed answer is
    // kept for a few seconds per limit and rebuilt at once by a registry
    // write made through this process (a display read; E-P-3).
    let rows = state
        .caches()
        .launches
        .get_within(
            limit,
            crate::templates::generation(),
            crate::serve::read_cache::BUILD_LIMIT,
            || ServeError::Unavailable("the launches could not be read in time".into()),
            || launches_newest(state, limit),
        )
        .await?;
    Ok(Json(rows.as_ref().clone()))
}

async fn launches_newest(state: &ServerState, limit: usize) -> Result<Value, ServeError> {
    use futures::StreamExt;
    let all = cached_list(state).await?;
    let store = store(state);
    let ids: Vec<String> = all
        .iter()
        .filter(|t| t.state.as_ref().is_some_and(|s| s.stable.is_some()))
        .map(|t| t.id.clone())
        .collect();
    let per: Vec<Result<Vec<LaunchRow>, ServeError>> = futures::stream::iter(ids)
        .map(|id| {
            let store = store.clone();
            async move {
                let launches = store
                    .template_launches(&id)
                    .await
                    .map_err(ServeError::from)?;
                Ok(launches
                    .into_iter()
                    .map(|launch| LaunchRow {
                        id: id.clone(),
                        launch,
                    })
                    .collect())
            }
        })
        .buffered(8)
        .collect()
        .await;
    let mut rows = Vec::new();
    for p in per {
        rows.extend(p?);
    }
    rows.sort_by(|a, b| {
        b.launch
            .launched_at
            .cmp(&a.launch.launched_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    rows.truncate(limit);
    Ok(serde_json::json!({ "launches": rows }))
}

/// `GET /v1/templates` → 200. Latest version of each registered template,
/// optionally filtered by kind.
pub async fn list_templates(
    State(state): State<ServerState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ListResponse>, ServeError> {
    let mut templates = cached_list(&state).await?.as_ref().clone();
    if let Some(kind) = query.kind {
        templates.retain(|t| t.kind == kind);
    }
    for t in &mut templates {
        crate::params::hide_secret_defaults(&mut t.params);
    }
    Ok(Json(ListResponse {
        templates,
        sync: sync_info(&state),
    }))
}

/// The `GET /v1/templates` route: the list, or `?view=launches`.
pub async fn templates_index(
    State(state): State<ServerState>,
    Query(query): Query<ListQuery>,
    Query(view): Query<ViewQuery>,
) -> Result<axum::response::Response, ServeError> {
    use axum::response::IntoResponse;
    if view.view == Some(ListView::Launches) {
        return Ok(list_launches(&state, view.limit).await?.into_response());
    }
    Ok(list_templates(State(state), Query(query))
        .await?
        .into_response())
}

// ── GET /v1/templates/matrix ────────────────────────────────────────────────

/// `GET /v1/templates/matrix` → 200. Composes every registered
/// `source-template` with every registered `sink-template` — each at its
/// `stable` version when launched, else its newest — and returns the hub
/// index shape (`sources`, `sinks`, `matrix[]`), with `command` set to the
/// `faucet template run … --sink …` invocation. Static route, matched ahead
/// of `{id}`, so no template can be addressed as `matrix`.
pub async fn template_matrix(State(state): State<ServerState>) -> Result<Json<Value>, ServeError> {
    use futures::StreamExt;
    let store = store(&state);
    let templates = cached_list(&state).await?;
    // What an unpinned trigger would compose: the launched build, else the tip.
    let hub: Vec<(String, crate::hub::TemplateKind, u32)> = templates
        .iter()
        .filter(|t| t.kind.is_hub())
        .map(|t| {
            let version = t.state.as_ref().and_then(|s| s.stable).unwrap_or(t.version);
            (t.id.clone(), t.kind, version)
        })
        .collect();
    // The key is the (id, kind, version) of every input. A stored version's
    // body never changes and its number is never reassigned (the registry keeps
    // a high-water mark), so a hit is valid by construction, and the bodies
    // are read only on a miss (E-P-9). Any new, launched or deleted version
    // changes the key; no TTL decides.
    let key = {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        for (id, kind, version) in &hub {
            h.update(id.as_bytes());
            h.update([0]);
            h.update(format!("{kind:?}:{version}").as_bytes());
            h.update([1]);
        }
        format!("{:x}", h.finalize())
    };
    let index = state
        .caches()
        .matrix
        .get(key, 0, || async move {
            let records: Vec<Result<Option<TemplateRecord>, ServeError>> =
                futures::stream::iter(hub.clone())
                    .map(|(id, _, version)| {
                        let store = store.clone();
                        async move {
                            store
                                .template_get(&id, Some(version))
                                .await
                                .map_err(ServeError::from)
                        }
                    })
                    .buffered(8)
                    .collect()
                    .await;
            let mut inputs = Vec::new();
            for ((id, kind, _), rec) in hub.iter().zip(records) {
                if let Some(rec) = rec? {
                    inputs.push((id.clone(), *kind, rec));
                }
            }
            tokio::task::spawn_blocking(move || compose_matrix(inputs))
                .await
                .map_err(|e| ServeError::Internal(format!("matrix composition failed: {e}")))?
        })
        .await?;
    Ok(Json(index.as_ref().clone()))
}

/// The CPU-bound half of `GET /v1/templates/matrix`: every source x sink
/// pairing is composed, so it runs off the async threads.
fn compose_matrix(
    inputs: Vec<(String, crate::hub::TemplateKind, TemplateRecord)>,
) -> Result<Value, ServeError> {
    let mut sources = Vec::new();
    let mut sinks = Vec::new();
    for (id, kind, rec) in inputs {
        let doc = crate::templates::parse_body(&rec.body, rec.format).map_err(map_err)?;
        let path = std::path::PathBuf::from(&id);
        match kind {
            crate::hub::TemplateKind::SourceTemplate => {
                let s: crate::hub::SourceTemplate = serde_json::from_value(doc).map_err(|e| {
                    ServeError::Internal(format!("stored source-template '{id}': {e}"))
                })?;
                sources.push((path, s));
            }
            crate::hub::TemplateKind::SinkTemplate => {
                let k: crate::hub::SinkTemplate = serde_json::from_value(doc).map_err(|e| {
                    ServeError::Internal(format!("stored sink-template '{id}': {e}"))
                })?;
                sinks.push((path, k));
            }
            crate::hub::TemplateKind::Pipeline
            | crate::hub::TemplateKind::Deployment
            | crate::hub::TemplateKind::TestSuite => {}
        }
    }
    sources.sort_by(|a, b| a.1.name.cmp(&b.1.name));
    sinks.sort_by(|a, b| a.1.name.cmp(&b.1.name));
    let cat = crate::hub::Catalog {
        root: std::path::PathBuf::new(),
        sources,
        sinks,
        incompatible: Vec::new(),
    };
    let mut hidden: std::collections::HashMap<String, crate::params::ParamsSpec> =
        std::collections::HashMap::new();
    for (_, s) in &cat.sources {
        hidden.insert(format!("source:{}", s.id()), s.params.clone());
    }
    for (_, k) in &cat.sinks {
        hidden.insert(format!("sink:{}", k.id()), k.params.clone());
    }
    hidden
        .values_mut()
        .for_each(crate::params::hide_secret_defaults);
    let mut index =
        crate::hub::catalog::index_json_with(&cat, crate::hub::catalog::registry_run_command);
    for (list, side) in [("sources", "source"), ("sinks", "sink")] {
        let entries = index.get_mut(list).and_then(Value::as_array_mut);
        for entry in entries.into_iter().flatten() {
            let id = entry.get("id").and_then(Value::as_str).unwrap_or_default();
            let Some(spec) = hidden.get(&format!("{side}:{id}")) else {
                continue;
            };
            let params = entry.get_mut("params").and_then(Value::as_array_mut);
            for p in params.into_iter().flatten() {
                let name = p.get("name").and_then(Value::as_str).unwrap_or_default();
                if let Some(ps) = spec.get(name) {
                    p["default"] = serde_json::to_value(&ps.default).unwrap_or(Value::Null);
                }
            }
        }
    }
    Ok(index)
}

// ── GET /v1/templates/{id} ──────────────────────────────────────────────────

/// Optional `?version=` selector shared by get + delete. Accepts a channel name
/// (`stable` — the default when omitted — `newest`, `previous`, `prod`, …) or an
/// exact version number.
#[derive(Debug, Default, Deserialize)]
pub struct VersionQuery {
    #[serde(default)]
    pub version: Option<VersionSelector>,
    /// `clean=true` returns the config body with comments stripped and re-emitted
    /// as canonical YAML (the pure template). Powers the console's "Clean" toggle.
    #[serde(default)]
    pub clean: bool,
}

impl VersionQuery {
    /// The selector to act on, defaulting to `stable` (the launched version).
    fn selector(&self) -> VersionSelector {
        self.version.unwrap_or_default()
    }
}

/// `GET /v1/templates/{id}` response body: one version, plus the template's whole
/// release state — so a client can pin, promote, launch, or roll back without a
/// second request.
#[derive(Debug, Serialize)]
pub struct GetResponse {
    #[serde(flatten)]
    pub template: TemplateRecord,
    /// Status, every stored version, the `stable` / `previous` / `newest`
    /// pointers, channel assignments, and any deprecation.
    #[serde(flatten)]
    pub state: TemplateState,
    /// Whether the returned version is the currently launched one.
    pub is_stable: bool,
    /// The launch log, newest first — who blessed which build, and when.
    pub launches: Vec<crate::serve::history::templates::LaunchRecord>,
    /// Each stored version's test status (#856) — `passing` / `failing` /
    /// `untested` / `no_tests` — with its recent runs.
    pub tests: TestsView,
    /// Set when `body` was withheld: the stored config can hold inline
    /// credentials, so only an unscoped admin reads it (as with a run's
    /// `config_body`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub body_withheld: bool,
    /// When and by whom each stored version was registered, newest first
    /// (#998).
    pub registrations: Vec<VersionRegistration>,
}

/// When and by whom one template version was registered (#998).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct VersionRegistration {
    pub version: u32,
    pub registered_at: chrono::DateTime<chrono::Utc>,
    /// The principal (`sync:<origin>` for a sync, `local:<user>` for the CLI);
    /// `None` for a version recorded without one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registered_by: Option<String>,
}

/// The test view of a template's versions.
#[derive(Debug, Serialize)]
pub struct TestsView {
    /// One entry per stored version, newest first.
    pub versions: Vec<crate::templates::bundle::VersionTests>,
}

/// How many recent runs the template detail carries per version.
const DETAIL_TEST_RUNS: usize = 5;
/// Store reads `GET /v1/templates/{id}` has in flight at once.
const DETAIL_READS: usize = 8;

/// `GET /v1/templates/{id}/runs` query string (#998).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplateRunsQuery {
    /// Page size, 1–500 (default 50).
    pub limit: Option<usize>,
    /// `next_cursor` of the previous page.
    pub cursor: Option<String>,
    /// `counts=true`: also return per-status totals (#998).
    #[serde(default)]
    pub counts: bool,
}

/// `GET /v1/templates/{id}/runs` → 200 the runs started from this template
/// (newest first; the `template` run label), paged like `GET /v1/runs` / 404
/// for an id that was never registered. A tenant-scoped caller sees only its
/// own tenant's runs.
pub async fn list_template_runs(
    State(server): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Query(q): Query<TemplateRunsQuery>,
) -> Result<Json<crate::serve::handlers::runs::ListResponse>, ServeError> {
    let s = store(&server);
    if s.template_get(&id, None)
        .await
        .map_err(ServeError::from)?
        .is_none()
    {
        return Err(ServeError::NotFound);
    }
    let filter = crate::serve::history::ListFilter {
        limit: q.limit.unwrap_or(50).clamp(1, 500),
        cursor: q.cursor,
        tenant: actor.tenant_filter(None)?,
        labels: vec![crate::serve::history::labels::LabelFilter {
            key: LABEL_TEMPLATE.to_string(),
            value: Some(id.clone()),
        }],
        ..Default::default()
    };
    let (page, counts) =
        crate::serve::handlers::runs::list_page(server.history().as_ref(), &filter, q.counts)
            .await?;
    let mut runs = page.runs;
    for rec in &mut runs {
        crate::serve::handlers::runs::redact_record(rec, &actor);
    }
    Ok(Json(crate::serve::handlers::runs::ListResponse {
        runs,
        next_cursor: page.next_cursor,
        counts,
    }))
}

/// `GET /v1/templates/{id}[?version=N]` → 200 / 404.
pub async fn get_template(
    State(server): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Query(q): Query<VersionQuery>,
) -> Result<Json<GetResponse>, ServeError> {
    let s = store(&server);
    let want = crate::templates::resolve_version(&s, &id, q.selector())
        .await
        .map_err(map_err)?;
    let mut template = s
        .template_get(&id, Some(want))
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    crate::params::hide_secret_defaults(&mut template.params);
    let body_withheld = !reads_template_body(&actor);
    if body_withheld {
        template.body.clear();
    } else if q.clean {
        template.body = crate::templates::clean_config_yaml(&template.body).map_err(map_err)?;
    }
    let state = crate::templates::template_state(&s, &id)
        .await
        .map_err(map_err)?;
    let launches = s.template_launches(&id).await.map_err(ServeError::from)?;
    let is_stable = state.stable == Some(template.version);
    // Every version's registration metadata and test history, read a few at
    // a time (a template keeps at most `VERSION_RETAIN` versions).
    use futures::{StreamExt as _, TryStreamExt as _};
    let current = VersionRegistration {
        version: template.version,
        registered_at: template.created_at,
        registered_by: template.created_by.clone(),
    };
    let reads: Vec<_> = state
        .versions
        .iter()
        .map(|&v| {
            let (s, id, current) = (s.clone(), id.clone(), current.clone());
            async move {
                if v == current.version {
                    return Ok(Some(current));
                }
                s.template_get(&id, Some(v)).await.map(|rec| {
                    rec.map(|rec| VersionRegistration {
                        version: rec.version,
                        registered_at: rec.created_at,
                        registered_by: rec.created_by,
                    })
                })
            }
        })
        .collect();
    let registrations: Vec<VersionRegistration> = futures::stream::iter(reads)
        .buffered(DETAIL_READS)
        .try_filter_map(|r| async move { Ok(r) })
        .try_collect()
        .await
        .map_err(ServeError::from)?;
    let tests: Vec<_> =
        state
            .versions
            .iter()
            .map(|&v| {
                let (s, id) = (s.clone(), id.clone());
                async move {
                    crate::templates::bundle::version_tests(&s, &id, v, DETAIL_TEST_RUNS).await
                }
            })
            .collect();
    let versions: Vec<_> = futures::stream::iter(tests)
        .buffered(DETAIL_READS)
        .try_collect()
        .await
        .map_err(map_err)?;
    Ok(Json(GetResponse {
        template,
        state,
        is_stable,
        launches,
        tests: TestsView { versions },
        body_withheld,
        registrations,
    }))
}

/// Whether `actor` may read a template's stored body.
pub(crate) fn reads_template_body(actor: &AuthContext) -> bool {
    actor.reads_template_bodies()
}

// ── GET /v1/templates/{id}/rows ─────────────────────────────────────────────

/// `GET /v1/templates/{id}/rows` query (#741). The selector params are the
/// trigger body's `selection`, comma-joined; any of them turns the listing
/// into a dry-run resolve.
#[derive(Debug, Default, Deserialize)]
pub struct RowsParams {
    #[serde(default)]
    pub version: Option<VersionSelector>,
    /// For a source template: the sink template to resolve write modes and
    /// guarantees against.
    #[serde(default)]
    pub sink: Option<String>,
    #[serde(default)]
    pub sink_version: Option<VersionSelector>,
    /// A registered deployment overlay applied over the pairing (its state
    /// store backs the `state` group).
    #[serde(default)]
    pub overlay: Option<String>,
    #[serde(default)]
    pub overlay_version: Option<VersionSelector>,
    #[serde(default)]
    pub select: Option<String>,
    #[serde(default)]
    pub only: Option<String>,
    #[serde(default)]
    pub skip: Option<String>,
    #[serde(default)]
    pub tags: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub include_parents: Option<String>,
    /// Read each row's status (default `true`).
    #[serde(default)]
    pub state: Option<bool>,
    /// Param values, as a JSON object (`{"tables": ["orders", "customers"]}`),
    /// that `for_each` streams are listed with (#952).
    #[serde(default)]
    pub params: Option<String>,
}

impl RowsParams {
    /// The `params` query value, parsed.
    pub fn supplied_params(&self) -> Result<crate::params::SuppliedParams, ServeError> {
        match self.params.as_deref().map(str::trim) {
            None | Some("") => Ok(Default::default()),
            Some(raw) => serde_json::from_str(raw).map_err(|e| {
                ServeError::BadConfig(format!(
                    "`params` must be a JSON object of param values: {e}"
                ))
            }),
        }
    }
}

fn csv(v: &Option<String>) -> Vec<String> {
    v.as_deref()
        .map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

impl RowsParams {
    /// The selection the query names, `None` when it names none.
    pub fn selection(&self) -> Result<Option<crate::select::SelectionRequest>, ServeError> {
        let any = [
            &self.select,
            &self.only,
            &self.skip,
            &self.tags,
            &self.status,
            &self.include_parents,
        ]
        .iter()
        .any(|v| v.is_some());
        if !any {
            return Ok(None);
        }
        let sel = crate::select::RunSelection::resolve(
            &csv(&self.select),
            &csv(&self.only),
            &csv(&self.skip),
            &csv(&self.status),
            &csv(&self.tags),
            self.include_parents.as_deref(),
            None,
        )
        .map_err(|e| ServeError::BadConfig(e.to_string()))?;
        let mut req = crate::select::SelectionRequest::from_run_selection(&sel);
        if self.include_parents.is_none() {
            req.include_parents = None;
        }
        Ok(Some(req))
    }
}

/// `GET /v1/templates/{id}/rows` → the template's rows with their metadata;
/// with selector params, also what a trigger with that selection would run.
pub async fn template_rows(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Query(q): Query<RowsParams>,
) -> Result<Json<crate::hub::rows::RowsReport>, ServeError> {
    let s = store(&state);
    let selection = q.selection()?;
    let params = q.supplied_params()?;
    let version = crate::templates::resolve_version(&s, &id, q.version.unwrap_or_default())
        .await
        .map_err(map_err)?;
    let sink_version = match &q.sink {
        Some(sid) => Some(
            crate::templates::resolve_version(&s, sid, q.sink_version.unwrap_or_default())
                .await
                .map_err(map_err)?,
        ),
        None => None,
    };
    let tenant = match actor.tenant.as_deref() {
        Some(t) => Some(crate::templates::rows::tenant_values(&s, t).await),
        None => None,
    };
    let report = crate::templates::rows::list_rows(
        &s,
        crate::templates::rows::RowsQuery {
            id: &id,
            version,
            sink: q.sink.as_deref().zip(sink_version),
            overlay: q
                .overlay
                .clone()
                .map(|oid| crate::templates::OverlayChoice::Registered {
                    id: oid,
                    version: q.overlay_version.unwrap_or_default(),
                }),
            selection: selection.as_ref(),
            state: q.state.unwrap_or(true),
            // A tenant-scoped principal sees its own state and runs, never
            // another tenant's (#789 SERVE-31).
            tenant: tenant.as_ref(),
            params: Some(&params),
        },
    )
    .await
    .map_err(map_err)?;
    crate::serve::audit::write(&state, &actor, "template.rows", None, None, "ok").await;
    Ok(Json(report))
}

// ── DELETE /v1/templates/{id} ───────────────────────────────────────────────

/// `DELETE /v1/templates/{id}[?version=N]` → 204 / 404. Without `version` every
/// version of the template is removed. Runs already produced by the template are
/// untouched — their records stand on their own.
pub async fn delete_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Query(q): Query<VersionQuery>,
) -> Result<StatusCode, ServeError> {
    let s = store(&state);
    // Unlike `GET`, an omitted selector and an explicit channel mean *different*
    // things here: no selector deletes the whole template, whereas a channel
    // deletes only the version it points at. So a channel must be resolved to a
    // number first rather than collapsing to the "all versions" `None`.
    let target = match q.version {
        None => None,
        // A selector always resolves to a concrete version, so `--version stable`
        // removes just the launched one rather than collapsing to "all versions".
        Some(selector) => Some(
            crate::templates::resolve_version(&s, &id, selector)
                .await
                .map_err(map_err)?,
        ),
    };
    // Deleting a launched version drops its launch-log entries (moving
    // `stable`), and deleting the `newest` version or a channel's target moves
    // what those callers resolve to, so each needs an approved
    // `template_delete` change when deletes are gated.
    let delete = crate::serve::changes::ChangeKind::TemplateDelete;
    if gated(&state, delete) {
        let st = crate::templates::template_state(&s, &id)
            .await
            .map_err(map_err)?;
        let launches = s.template_launches(&id).await.map_err(ServeError::from)?;
        let moves_a_pointer = match target {
            None => !st.versions.is_empty(),
            Some(v) => {
                launches.iter().any(|l| l.version == v)
                    || st.newest == Some(v)
                    || st.tags.values().any(|t| *t == v)
            }
        };
        if moves_a_pointer {
            approval_gate(&state, &[delete])?;
        }
    }
    let removed = crate::templates::store::delete(&s, &id, target)
        .await
        .map_err(ServeError::from)?;
    if removed == 0 {
        return Err(ServeError::NotFound);
    }
    tracing::info!(
        principal = %actor.principal,
        template = %id,
        version = ?target,
        removed,
        "deleted pipeline template version(s)"
    );
    crate::serve::audit::write_target(
        &state,
        &actor,
        "template.delete",
        match target {
            Some(v) => format!("template:{id}@{v}"),
            None => format!("template:{id}"),
        },
        "ok",
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

// ── POST /v1/templates/{id}/tags ────────────────────────────────────────────

/// `POST /v1/templates/{id}/tags` request body: point a named channel at a
/// version.
#[derive(Debug, Deserialize)]
pub struct PromoteBody {
    /// Channel to move — one of the closed set, and never the derived `latest`.
    pub tag: VersionChannel,
    /// Where to point it: a version number, or another channel whose current
    /// target should be copied (`{"tag":"prod","version":"stable"}` promotes
    /// whatever `stable` names today). Defaults to `latest`.
    #[serde(default)]
    pub version: Option<VersionSelector>,
}

/// `POST /v1/templates/{id}/tags` response body.
#[derive(Debug, Serialize)]
pub struct PromoteResponse {
    pub id: String,
    pub tag: String,
    /// The concrete version the channel now points at.
    pub version: u32,
}

/// `POST /v1/templates/{id}/tags` → 200 / 404 / 422.
///
/// Promotion is the whole point of the named channels: versions themselves are
/// immutable and auto-incrementing, and this is how `prod` moves from v3 to v4.
pub async fn promote_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Json(body): Json<PromoteBody>,
) -> Result<Json<PromoteResponse>, ServeError> {
    approval_gate(&state, &[crate::serve::changes::ChangeKind::TemplateLaunch])?;
    let version = match crate::templates::store::promote_by(
        &store(&state),
        &id,
        body.tag,
        body.version.unwrap_or_default(),
        Some(&actor.principal),
    )
    .await
    {
        Ok(v) => v,
        Err(e) => return Err(refused(&state, &actor, &id, "template.promote", e).await),
    };
    tracing::info!(
        principal = %actor.principal,
        template = %id,
        tag = body.tag.as_str(),
        version,
        "promoted pipeline template channel"
    );
    crate::serve::audit::write_target(
        &state,
        &actor,
        "template.promote",
        format!("template:{id}@{version}#{}", body.tag.as_str()),
        "ok",
    )
    .await;
    Ok(Json(PromoteResponse {
        id,
        tag: body.tag.as_str().to_string(),
        version,
    }))
}

// ── POST /v1/templates/{id}/launch  ·  /rollback  ·  /deprecate ─────────────

/// `POST /v1/templates/{id}/launch` request body.
#[derive(Debug, Default, Deserialize)]
pub struct LaunchBody {
    /// Which version to make live: a number, or a channel whose current target to
    /// copy. Defaults to `newest` — launching what you just registered is the
    /// common case.
    #[serde(default)]
    pub version: Option<VersionSelector>,
}

/// Response for launch / rollback.
#[derive(Debug, Serialize)]
pub struct LaunchResponse {
    pub id: String,
    /// The version now live.
    pub version: u32,
    /// The version it replaced — the new `previous`. `None` on a first launch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replaced: Option<u32>,
    /// True when the version was already live, so nothing changed.
    pub already_launched: bool,
    /// The template's status after the launch.
    pub status: String,
    /// The launched version's test status (#856).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tests: Option<crate::template_tests::VersionStatus>,
}

/// `POST /v1/templates/{id}/launch` → 200 / 404 / 422.
///
/// The one operation that moves unpinned callers. Registering a build does not;
/// that separation is what lets a nightly land without dragging anyone along.
/// Only a `passing` version can be launched (#856); anything else is a `422`
/// with `details.tests`, audited as `refused`.
pub async fn launch_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Json(body): Json<LaunchBody>,
) -> Result<Json<LaunchResponse>, ServeError> {
    approval_gate(&state, &[crate::serve::changes::ChangeKind::TemplateLaunch])?;
    let target = body.version.unwrap_or_else(VersionSelector::newest);
    let outcome =
        match crate::templates::launch(&store(&state), &id, target, Some(&actor.principal)).await {
            Ok(o) => o,
            Err(e) => return Err(refused(&state, &actor, &id, "template.launch", e).await),
        };
    finish_launch(&state, &actor, &id, outcome, "template.launch").await
}

/// Audit a refused label (`result: refused`) before answering with it.
async fn refused(
    state: &ServerState,
    actor: &AuthContext,
    id: &str,
    action: &str,
    e: crate::error::CliError,
) -> ServeError {
    if let crate::error::CliError::VersionNotPassing { version, .. } = &e {
        crate::serve::audit::write_target(
            state,
            actor,
            action,
            format!("template:{id}@{version}"),
            "refused",
        )
        .await;
    }
    map_err(e)
}

/// A step after a registration failed: audit it under that step's action and
/// say in the error that the version was stored.
async fn refused_after_register(
    state: &ServerState,
    actor: &AuthContext,
    record: &crate::serve::history::templates::TemplateRecord,
    stage: crate::templates::RegistrationStage,
    e: crate::error::CliError,
) -> ServeError {
    let outcome = if matches!(e, crate::error::CliError::VersionNotPassing { .. }) {
        "refused"
    } else {
        "error"
    };
    crate::serve::audit::write_target(
        state,
        actor,
        stage.audit_action(),
        format!("template:{}@{}", record.id, record.version),
        outcome,
    )
    .await;
    registered_note(map_err(e), record.version)
}

/// Prefix an error's message with the version a registration stored, unless
/// it already says so.
fn registered_note(err: ServeError, version: u32) -> ServeError {
    let note = |m: String| {
        if m.contains(&format!("registered as v{version}")) {
            m
        } else {
            format!("registered as v{version}, but {m}")
        }
    };
    match err {
        ServeError::Unprocessable { message, details } => ServeError::Unprocessable {
            message: note(message),
            details,
        },
        ServeError::Internal(m) => ServeError::Internal(note(m)),
        ServeError::Unavailable(m) => ServeError::Unavailable(note(m)),
        ServeError::BadConfig(m) => ServeError::BadConfig(note(m)),
        ServeError::Conflict(m) => ServeError::Conflict(note(m)),
        other => other,
    }
}

/// `POST /v1/templates/{id}/rollback` → 200 / 404 / 422. Re-launches `previous`.
pub async fn rollback_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
) -> Result<Json<LaunchResponse>, ServeError> {
    approval_gate(&state, &[crate::serve::changes::ChangeKind::TemplateLaunch])?;
    let outcome =
        match crate::templates::rollback(&store(&state), &id, Some(&actor.principal)).await {
            Ok(o) => o,
            Err(e) => return Err(refused(&state, &actor, &id, "template.rollback", e).await),
        };
    finish_launch(&state, &actor, &id, outcome, "template.rollback").await
}

/// Shared tail for launch + rollback: log, audit, and shape the response.
async fn finish_launch(
    state: &ServerState,
    actor: &AuthContext,
    id: &str,
    outcome: crate::templates::LaunchOutcome,
    action: &str,
) -> Result<Json<LaunchResponse>, ServeError> {
    let status = crate::templates::template_state(&store(state), id)
        .await
        .map_err(map_err)?
        .status;
    tracing::info!(
        principal = %actor.principal,
        template = %id,
        version = outcome.version,
        replaced = ?outcome.replaced,
        already_launched = outcome.already_launched,
        action,
        "pipeline template launch"
    );
    crate::serve::audit::write_target(
        state,
        actor,
        action,
        format!("template:{id}@{}", outcome.version),
        "ok",
    )
    .await;
    Ok(Json(LaunchResponse {
        id: id.to_string(),
        version: outcome.version,
        replaced: outcome.replaced,
        already_launched: outcome.already_launched,
        status: status.as_str().to_string(),
        tests: outcome.tests,
    }))
}

/// `POST /v1/templates/{id}/deprecate` request body.
#[derive(Debug, Default, Deserialize)]
pub struct DeprecateBody {
    /// Why it is being retired, surfaced to anyone who triggers it.
    #[serde(default)]
    pub reason: Option<String>,
    /// Revive instead of retire.
    #[serde(default)]
    pub undo: bool,
}

/// `POST /v1/templates/{id}/deprecate` → 200 / 404.
///
/// Deprecation is template-wide. A deprecated template keeps serving callers who
/// pin or ride `stable` — retiring must not hard-break them — but every trigger
/// warns and listings mark it. `DELETE` is the hard stop.
pub async fn deprecate_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Json(body): Json<DeprecateBody>,
) -> Result<Json<serde_json::Value>, ServeError> {
    let status = crate::templates::set_deprecated(
        &store(&state),
        &id,
        body.reason.clone(),
        Some(&actor.principal),
        !body.undo,
    )
    .await
    .map_err(map_err)?;
    let action = if body.undo {
        "template.undeprecate"
    } else {
        "template.deprecate"
    };
    tracing::info!(
        principal = %actor.principal,
        template = %id,
        status = status.as_str(),
        "pipeline template deprecation changed"
    );
    crate::serve::audit::write_target(&state, &actor, action, format!("template:{id}"), "ok").await;
    Ok(Json(
        serde_json::json!({ "id": id, "status": status.as_str() }),
    ))
}

/// `POST /v1/templates/{id}/versions/{version}/deprecate` → 200 / 404 / 422.
///
/// Retires (or, with `undo`, revives) one version (#697). It keeps running when
/// pinned or when `stable` or a channel points at it, but `newest` skips it,
/// `launch` refuses it, and every trigger of it carries a `deprecated` warning.
pub async fn deprecate_version(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path((id, version)): Path<(String, String)>,
    Json(body): Json<DeprecateBody>,
) -> Result<Json<serde_json::Value>, ServeError> {
    // Retiring (or reviving) a version moves `newest` for every caller that
    // selects it, so it needs an approved `template_deprecate` change when
    // that (or a launch) is gated.
    approval_gate(
        &state,
        &[crate::serve::changes::ChangeKind::TemplateDeprecate],
    )?;
    let s = store(&state);
    let selector = VersionSelector::parse(&version).map_err(map_err)?;
    let version = crate::templates::resolve_version(&s, &id, selector)
        .await
        .map_err(map_err)?;
    crate::templates::set_version_deprecated(
        &s,
        &id,
        version,
        body.reason.clone(),
        Some(&actor.principal),
        !body.undo,
    )
    .await
    .map_err(map_err)?;
    tracing::info!(
        principal = %actor.principal,
        template = %id,
        version,
        deprecated = !body.undo,
        "pipeline template version deprecation changed"
    );
    crate::serve::audit::write_target(
        &state,
        &actor,
        "template.version_deprecate",
        format!("template:{id}@{version}"),
        "ok",
    )
    .await;
    Ok(Json(serde_json::json!({
        "id": id,
        "version": version,
        "deprecated": !body.undo,
    })))
}

// ── /v1/templates/{id}/versions/{version}/test · /tests ─────────────────────

/// `POST /v1/templates/{id}/versions/{version}/test` → 200 / 404 / 422.
///
/// Runs the version's `tests:` bundle on this server and records the result
/// on the version (#856) — what a test-gated launch reads. `200` even when
/// cases fail: the result is the answer.
pub async fn test_version(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path((id, version)): Path<(String, String)>,
) -> Result<Json<crate::serve::history::templates::TemplateTestResult>, ServeError> {
    let s = store(&state);
    let selector = VersionSelector::parse(&version).map_err(map_err)?;
    let version = crate::templates::resolve_version(&s, &id, selector)
        .await
        .map_err(map_err)?;
    let result = crate::templates::bundle::test_version(&s, &id, version, Some(&actor.principal))
        .await
        .map_err(map_err)?;
    crate::serve::audit::write_target(
        &state,
        &actor,
        "template.test",
        format!("template:{id}@{version}"),
        if result.passed { "ok" } else { "failed" },
    )
    .await;
    Ok(Json(result))
}

/// `GET /v1/templates/{id}/versions/{version}/tests` query.
#[derive(Debug, Default, Deserialize)]
pub struct TestsQuery {
    /// How many recent runs to return (default 20, the stored maximum).
    #[serde(default)]
    pub limit: Option<usize>,
}

/// `GET /v1/templates/{id}/versions/{version}/tests` → 200 / 404. The
/// version's test-bundle standing: whether it has tests, the gate verdict
/// under this server's settings, and recent runs, newest first.
pub async fn version_tests(
    State(state): State<ServerState>,
    Path((id, version)): Path<(String, String)>,
    Query(q): Query<TestsQuery>,
) -> Result<Json<crate::templates::bundle::VersionTests>, ServeError> {
    let s = store(&state);
    let selector = VersionSelector::parse(&version).map_err(map_err)?;
    let version = crate::templates::resolve_version(&s, &id, selector)
        .await
        .map_err(map_err)?;
    let limit = q
        .limit
        .unwrap_or(crate::serve::history::templates::RESULTS_RETAIN)
        .clamp(1, crate::serve::history::templates::RESULTS_RETAIN);
    Ok(Json(
        crate::templates::bundle::version_tests(&s, &id, version, limit)
            .await
            .map_err(map_err)?,
    ))
}

// ── POST /v1/templates/{id}/runs ────────────────────────────────────────────

/// `POST /v1/templates/{id}/runs` request body. Everything after `params`/`env`
/// mirrors `POST /v1/runs`, because the run is submitted through the same path.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct TriggerBody {
    /// Values for the template's declared `params:`.
    #[serde(default)]
    pub params: BTreeMap<String, Value>,
    /// Values that win over the server's environment for `${env:VAR}` during
    /// this materialization only.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// For a `source-template`: the registered `sink-template` to compose in.
    /// Required for a source template; refused for a `pipeline`.
    #[serde(default)]
    pub sink: Option<String>,
    /// Version of the sink template (a number or a channel). Default `stable`.
    #[serde(default)]
    pub sink_version: Option<VersionSelector>,
    /// Deployment overlay for a composed run (#679): a registered
    /// `kind: deployment` id, or an inline mapping of operational blocks
    /// (`state`, `dlq`, `notifications`, `sla`, …).
    #[serde(default)]
    pub overlay: Option<OverlayRef>,
    /// Version of a registered overlay. Default `stable`.
    #[serde(default)]
    pub overlay_version: Option<VersionSelector>,
    /// Version to run: a number, or a named channel (`"latest"` — the default
    /// when omitted — `"prod"`, `"pre-prod"`, `"dev"`, …).
    #[serde(default)]
    pub version: Option<VersionSelector>,
    /// Run name override (default: the template's config `name:`).
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub doctor_first: bool,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// Override this run's **connector** concurrency (#610): how many
    /// concurrent connections/fetches the source and sink may use, whatever
    /// the config says.
    ///
    /// The multi-tenant knob — the same template driving a customer with beefy
    /// read replicas and one with a small instance, without per-customer
    /// copies of the config or the template author having to pre-declare a
    /// `${param.*}` for it. Mapped onto whichever knob the connector declares
    /// (`max_connections` / `request_concurrency` / `partition_concurrency` / `shard_concurrency` /
    /// `concurrency`); a connector with none ignores it. Does **not** change
    /// matrix parallelism or the server's own `--max-concurrent` slots, and it
    /// caps only the *client* side — it cannot exceed what the upstream will
    /// actually accept. Must be > 0. Per-shard for a sharded run.
    #[serde(default)]
    pub concurrency: Option<usize>,
    #[serde(default)]
    pub clock: Option<String>,
    /// Optional completion callback for this run (#481). The primary use case
    /// for a per-run callback: one registered template, many callers, each
    /// reporting to its own endpoint.
    #[serde(default)]
    pub callback: Option<crate::serve::callback::CallbackSpec>,
    /// Ask for an approved change request (#703) instead of a run.
    #[serde(default)]
    pub require_approval: bool,
    /// Run a version whose tests are not `passing` (#856). Once the template
    /// has been launched such a run is refused without it; with it the run is
    /// labelled `allow_untested=true` and audited. Never applies to launches.
    #[serde(default)]
    pub allow_untested: bool,
    /// Why, for the approvers (with `require_approval`).
    #[serde(default)]
    pub reason: Option<String>,
    /// Run budget (#703), merged with the materialized config's own.
    #[serde(default)]
    pub budget: Option<faucet_core::BudgetSpec>,
    /// Run only some of the template's rows (#741): streams of a source
    /// template, matrix rows of a pipeline. `GET /v1/templates/{id}/rows`
    /// lists them and previews what a selection resolves to.
    #[serde(default)]
    pub selection: Option<crate::select::SelectionRequest>,
    /// Completion dependencies between the template's rows / streams (#960),
    /// added to the template's own: `{"orders": ["customers"]}` starts
    /// `orders` after `customers` completes.
    #[serde(default)]
    pub depends_on: Option<crate::run_deps::RunDependencies>,
    /// The execution pool to run in (#957); wins over the template's `pool:`
    /// only where its `pool_override` allows the pool (a caller's or tenant's
    /// run; the operator's triggers, schedules and fan-outs always choose).
    #[serde(default)]
    pub pool: Option<String>,
    /// Set (never from the wire) by a fire of a trigger declared in the
    /// server's `--triggers` file: the declaration is a standing approval,
    /// so the fire runs without a change request.
    #[serde(skip)]
    pub standing_approval: bool,
    /// Set (never from the wire) when the params are the operator's own: a
    /// `--triggers` or `--schedules` file entry. Otherwise the param values
    /// are a caller's and are held to the caller reference policy (#989),
    /// even when the run itself carries a standing approval (#1051).
    #[serde(skip)]
    pub operator_params: bool,
    /// Set (never from the wire) where the server wrote the whole
    /// `idempotency_key` (a trigger fire, a schedule tick).
    #[serde(skip)]
    pub server_key: bool,
    /// Set (never from the wire) when the server's operator chose `pool` (a
    /// triggers-file trigger, an operator's schedule or fan-out): the
    /// template's `pool_override` does not apply.
    #[serde(skip)]
    pub pool_by_operator: bool,
    /// Set (never from the wire) by a trigger fire: the params whose value
    /// holds text the event's sender chose. Even with `operator_params`,
    /// those are held to the caller reference policy.
    #[serde(skip)]
    pub sender_params: std::collections::BTreeSet<String>,
    /// Set (never from the wire) by the feed scheduler (#1034): the claimed
    /// range the run's `feed` source reads.
    #[serde(skip)]
    pub feed: Option<crate::serve::history::feeds::RunFeedBinding>,
    /// Set (never from the wire) by a `dataset_updated` trigger fire (#1184):
    /// the run is a downstream run of these upstream runs, so the
    /// `trigger_*` provenance labels are kept.
    #[serde(skip)]
    pub dataset_event: Option<DatasetEventRun>,
    /// Set (never from the wire) by the feed scheduler: appended to the
    /// config's pipeline name when it is loaded.
    #[serde(skip)]
    pub pipeline_name_suffix: Option<String>,
}

/// The upstream runs a `dataset_updated` fire consumed (#1184); set by the
/// server only, so a caller cannot claim the provenance labels.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DatasetEventRun {
    /// The upstream runs, newest update first.
    pub upstream_runs: Vec<String>,
}

/// A trigger's `overlay`: a registered deployment id, or an inline document.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum OverlayRef {
    Id(String),
    Inline(Value),
}

impl TriggerBody {
    pub(crate) fn overlay_choice(&self) -> Option<crate::templates::OverlayChoice> {
        self.overlay.as_ref().map(|o| match o {
            OverlayRef::Id(id) => crate::templates::OverlayChoice::Registered {
                id: id.clone(),
                version: self.overlay_version.unwrap_or_default(),
            },
            OverlayRef::Inline(v) => crate::templates::OverlayChoice::Inline(v.clone()),
        })
    }
}

/// `POST /v1/templates/{id}/runs` success body (202): the ordinary submit
/// response plus which template version produced it and the (redacted) params
/// it was bound with.
#[derive(Debug, Serialize)]
pub struct TriggerResponse {
    #[serde(flatten)]
    pub run: SubmitResponse,
    pub template_id: String,
    pub template_version: u32,
    /// The sink template composed in (a source-template run).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sink_template: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sink_template_version: Option<u32>,
    /// Per-stream write-mode resolution of a composed run.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub streams: Vec<crate::hub::compose::StreamPlan>,
    /// The deployment overlay applied (a registered id, or `inline`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overlay: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overlay_version: Option<u32>,
    /// What the overlay set (`pipeline.state`, `matrix.orders.dlq`, …).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub overlay_contributes: Vec<String>,
    /// Warnings about the composed run (e.g. incremental streams with no state).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Bound params with every `secret: true` value replaced by `"***"`.
    pub params: BTreeMap<String, Value>,
    /// Present only when the template is deprecated — the run still started, but
    /// the caller should migrate. Silently succeeding would hide the retirement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deprecated: Option<String>,
    /// The selection the run applies, as the caller sent it (#741).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selection: Option<crate::select::SelectionRequest>,
    /// The request's completion dependencies the run applies (#960).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<crate::run_deps::RunDependencies>,
}

/// Label keys stamped on a template-triggered run, so `GET /v1/runs` can filter
/// by provenance.
pub(crate) const LABEL_TEMPLATE: &str = "template";
pub(crate) const LABEL_TEMPLATE_VERSION: &str = "template_version";
/// Run label marking a run of a non-`passing` version (#856).
pub const LABEL_ALLOW_UNTESTED: &str = "allow_untested";
pub(crate) const LABEL_SINK_TEMPLATE: &str = "sink_template";
pub(crate) const LABEL_SINK_TEMPLATE_VERSION: &str = "sink_template_version";
pub(crate) const LABEL_OVERLAY: &str = "overlay";
pub(crate) const LABEL_OVERLAY_VERSION: &str = "overlay_version";
/// Labels only the server stamps on a template-triggered run.
pub(crate) const RESERVED_LABELS: &[&str] = crate::serve::history::labels::RESERVED_LABELS;

/// `POST /v1/templates/{id}/runs` → 202 / 404 / 422 / 429.
pub async fn trigger_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Json(body): Json<TriggerBody>,
) -> Result<axum::response::Response, ServeError> {
    use axum::response::IntoResponse;
    match trigger_template_outcome(state, actor, id, body).await? {
        TriggerOutcome::Run(resp) => Ok((StatusCode::ACCEPTED, Json(resp)).into_response()),
        // Approval first (#703): the trigger became a change request.
        TriggerOutcome::PendingApproval(change) => Ok((
            StatusCode::ACCEPTED,
            Json(runner::pending_approval_body(&change)),
        )
            .into_response()),
    }
}

/// What a trigger produced (see [`crate::runtime::server::trigger_template`]).
pub use crate::runtime::server::TriggerOutcome;

/// The trigger logic behind `POST /v1/templates/{id}/runs`: the runtime's
/// `trigger_template` as `actor`.
pub async fn trigger_template_outcome(
    state: ServerState,
    actor: AuthContext,
    id: String,
    body: TriggerBody,
) -> Result<TriggerOutcome, ServeError> {
    crate::runtime::server::trigger_template(
        state,
        crate::runtime::Principal::new(actor, crate::runtime::Origin::Trusted),
        id,
        body,
    )
    .await
}

#[cfg(test)]
#[allow(unsafe_code)] // tests set process environment variables
mod tests {
    #[test]
    fn every_provenance_label_is_reserved() {
        for k in [
            super::LABEL_TEMPLATE,
            super::LABEL_TEMPLATE_VERSION,
            super::LABEL_ALLOW_UNTESTED,
            super::LABEL_SINK_TEMPLATE,
            super::LABEL_SINK_TEMPLATE_VERSION,
            super::LABEL_OVERLAY,
            super::LABEL_OVERLAY_VERSION,
            crate::select::LABEL_SELECTION,
            crate::run_deps::LABEL_DEPENDS_ON,
            "schedule",
            "schedule_tick",
            "schedule_manual",
            "feed",
            "feed_delivery",
            "feed_claim",
            "trigger_upstream_run",
            "trigger_upstream_dataset",
            "trigger_depth",
        ] {
            assert!(super::RESERVED_LABELS.contains(&k), "{k}");
        }
        assert_eq!(super::RESERVED_LABELS.len(), 18);
    }

    /// The pre-#703 handler shape the tests were written against: a run, as
    /// `(status, body)`; a pending change request is a test failure.
    async fn trigger_pair(
        State(state): State<ServerState>,
        Extension(actor): Extension<AuthContext>,
        Path(id): Path<String>,
        Json(body): Json<TriggerBody>,
    ) -> Result<(StatusCode, Json<TriggerResponse>), ServeError> {
        match trigger_template_outcome(state, actor, id, body).await? {
            TriggerOutcome::Run(r) => Ok((StatusCode::ACCEPTED, Json(r))),
            TriggerOutcome::PendingApproval(c) => panic!("unexpected pending change {}", c.id),
        }
    }

    use super::*;
    use crate::serve::history::AuditFilter;
    use crate::serve::rbac::Role;
    use crate::serve::test_support::test_state;
    use serde_json::json;

    fn actor() -> AuthContext {
        AuthContext {
            principal: "tester".into(),
            role: Role::Admin,
            source_ip: None,
            tenant: None,
        }
    }

    fn template_yaml(out: &std::path::Path) -> String {
        format!(
            "version: 1\nname: tpl-demo\nparams:\n  tag: {{ required: true }}\n  page: {{ type: int, default: 7 }}\npipeline:\n  source:\n    type: csv\n    config:\n      path: ./missing-${{param.tag}}.csv\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            out.display()
        )
    }

    async fn register_demo_opts(
        state: &ServerState,
        out: &std::path::Path,
        launch: bool,
    ) -> TemplateSummary {
        register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: crate::templates::bundle::smoke(&template_yaml(out)),
                config_format: ConfigFormatWire::Yaml,
                description: Some("demo".into()),
                tags: vec![],
                launch,
            }),
        )
        .await
        .expect("register")
        .1
        .0
        .summary
    }

    /// Register **and launch**, for tests that just need a usable template.
    async fn register_demo(state: &ServerState, out: &std::path::Path) -> TemplateSummary {
        register_demo_opts(state, out, true).await
    }

    async fn get(
        state: &ServerState,
        id: &str,
        q: VersionQuery,
    ) -> Result<GetResponse, ServeError> {
        get_template(
            State(state.clone()),
            Extension(actor()),
            Path(id.into()),
            Query(q),
        )
        .await
        .map(|j| j.0)
    }

    #[tokio::test]
    async fn only_an_unscoped_admin_reads_the_stored_body() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("o.jsonl")).await;
        let as_admin = get(&state, "tpl-demo", VersionQuery::default())
            .await
            .unwrap();
        assert!(!as_admin.body_withheld);
        assert!(as_admin.template.body.contains("o.jsonl"));
        for (role, tenant) in [
            (Role::Viewer, None),
            (Role::Operator, None),
            (Role::Admin, Some("acme".to_string())),
        ] {
            let who = AuthContext {
                principal: "p".into(),
                role,
                source_ip: None,
                tenant,
            };
            let got = get_template(
                State(state.clone()),
                Extension(who),
                Path("tpl-demo".into()),
                Query(VersionQuery {
                    version: None,
                    clean: true,
                }),
            )
            .await
            .unwrap()
            .0;
            assert!(got.body_withheld);
            assert!(got.template.body.is_empty());
        }
    }

    #[tokio::test]
    async fn reads_never_return_a_secret_params_default() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        let yaml = template_yaml(&dir.path().join("o.jsonl")).replace(
            "  page: { type: int, default: 7 }\n",
            "  page: { type: int, default: 7 }\n  api_key: { secret: true, default: s3cr3t-default }\n",
        ).replace("missing-${param.tag}", "missing-${param.tag}-${param.api_key}");
        let _registered = register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: crate::templates::bundle::smoke(&yaml),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: true,
            }),
        )
        .await
        .expect("register");
        let got = get(&state, "tpl-demo", VersionQuery::default())
            .await
            .unwrap();
        assert_eq!(
            got.template.params["api_key"].default,
            Some(serde_json::json!(crate::params::HIDDEN_DEFAULT))
        );
        assert_eq!(
            got.template.params["page"].default,
            Some(serde_json::json!(7))
        );
        let listed = list_templates(State(state.clone()), Query(ListQuery::default()))
            .await
            .unwrap()
            .0;
        let text = serde_json::to_string(&listed.templates).unwrap();
        assert!(!text.contains("s3cr3t-default"), "{text}");
        assert!(text.contains(crate::params::HIDDEN_DEFAULT), "{text}");
    }

    #[tokio::test]
    async fn register_list_get_delete_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        let summary = register_demo(&state, &dir.path().join("o.jsonl")).await;
        assert_eq!(summary.id, "tpl-demo");
        assert_eq!(summary.version, 1);
        assert_eq!(summary.created_by.as_deref(), Some("tester"));
        assert!(summary.params["tag"].required);

        let listed = list_templates(State(state.clone()), Query(ListQuery::default()))
            .await
            .unwrap()
            .0;
        assert_eq!(listed.templates.len(), 1);
        let st = listed.templates[0]
            .state
            .as_ref()
            .expect("state on list rows");
        assert_eq!(st.status.as_str(), "launched");
        assert_eq!(st.stable, Some(1));

        let got = get(&state, "tpl-demo", VersionQuery::default())
            .await
            .unwrap();
        assert_eq!(got.template.version, 1);
        assert_eq!(got.state.versions, vec![1]);
        assert!(got.is_stable);
        assert_eq!(got.launches.len(), 1, "the launch is recorded");
        // The stored body is verbatim, so the interpolation token survives.
        assert!(got.template.body.contains("${param.tag}"));

        assert!(matches!(
            get(&state, "nope", VersionQuery::default()).await,
            Err(ServeError::NotFound)
        ));
        assert!(matches!(
            get(
                &state,
                "tpl-demo",
                VersionQuery {
                    version: Some(VersionSelector::Pinned(9)),
                    clean: false,
                },
            )
            .await,
            Err(ServeError::NotFound)
        ));

        let code = delete_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Query(VersionQuery::default()),
        )
        .await
        .unwrap();
        assert_eq!(code, StatusCode::NO_CONTENT);
        assert!(matches!(
            delete_template(
                State(state.clone()),
                Extension(actor()),
                Path("tpl-demo".into()),
                Query(VersionQuery::default())
            )
            .await,
            Err(ServeError::NotFound)
        ));

        let entries = state
            .history()
            .list_audit(&AuditFilter {
                limit: 20,
                ..Default::default()
            })
            .await
            .unwrap();
        let actions: Vec<&str> = entries.iter().map(|e| e.action.as_str()).collect();
        assert!(actions.contains(&"template.register"), "{actions:?}");
        assert!(actions.contains(&"template.delete"), "{actions:?}");
    }

    /// A runnable source template: two CSV exports become two streams.
    fn source_template(dir: &std::path::Path) -> String {
        std::fs::write(dir.join("orders.csv"), "id,total\n1,10\n2,20\n").unwrap();
        std::fs::write(dir.join("customers.csv"), "id,name\n1,alice\n").unwrap();
        format!(
            "kind: source-template
name: acme-exports
description: Acme — orders and customers exports
params:
  data_dir: {{ type: string, default: {} }}
source:
  type: csv
  config:
    path: \"${{param.data_dir}}/orders.csv\"
transforms:
  - {{ type: keys_case, config: {{ mode: snake }} }}
streams:
  - name: orders
    primary_keys: [id]
    write: [overwrite, upsert]
  - name: customers
    source: {{ config: {{ path: \"${{param.data_dir}}/customers.csv\" }} }}
    primary_keys: [id]
    write: [overwrite, upsert]
tests:
  sink: local-jsonl
  sink_select: newest
  suite:
    auto: {{ defaults_baseline: true }}
",
            dir.display()
        )
    }

    /// A local JSON Lines sink template; `overwrite` satisfied by rewriting the file.
    fn sink_template(dir: &std::path::Path) -> String {
        format!(
            "kind: sink-template
name: local-jsonl
description: Local JSON Lines files, one per stream
params:
  out_dir: {{ type: string, default: {} }}
sink:
  type: jsonl
  config:
    append: false
per_stream:
  path: \"${{param.out_dir}}/${{source}}/${{stream}}.jsonl\"
write_mode_aliases:
  overwrite: append
tests:
  source: acme-exports
  source_select: newest
  suite:
    auto: {{ defaults_baseline: true }}
",
            dir.display()
        )
    }

    async fn register_body(state: &ServerState, config: String) -> TemplateSummary {
        let summary = register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: crate::templates::bundle::smoke(&config),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: false,
            }),
        )
        .await
        .expect("register")
        .1
        .0
        .summary;
        settle(state).await;
        summary
    }

    /// Re-test every template's newest version (a pair's companion may have
    /// arrived after it) and launch each one that passes.
    async fn settle(state: &ServerState) {
        let s = store(state);
        for t in s.template_list().await.unwrap() {
            if t.kind == crate::hub::TemplateKind::TestSuite {
                continue;
            }
            let r = crate::templates::bundle::retest(&s, &t.id).await;
            if r.passed {
                crate::templates::launch(&s, &t.id, VersionSelector::Pinned(t.version), None)
                    .await
                    .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_source_template_triggers_composed_with_a_sink_and_lists_by_kind() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        let src = register_body(&state, source_template(dir.path())).await;
        assert_eq!(src.kind, crate::hub::TemplateKind::SourceTemplate);
        assert_eq!(
            src.description.as_deref(),
            Some("Acme — orders and customers exports")
        );
        register_body(&state, sink_template(dir.path())).await;
        register_demo(&state, &dir.path().join("o.jsonl")).await;

        // `?kind=` narrows the listing; no filter returns all three.
        let all = list_templates(State(state.clone()), Query(ListQuery::default()))
            .await
            .unwrap()
            .0;
        assert_eq!(all.templates.len(), 3);
        let sinks = list_templates(
            State(state.clone()),
            Query(ListQuery {
                kind: Some(crate::hub::TemplateKind::SinkTemplate),
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(sinks.templates.len(), 1);
        assert_eq!(sinks.templates[0].id, "local-jsonl");

        // Without a sink the source template is unprocessable, naming the field.
        let err = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("acme-exports".into()),
            Json(TriggerBody::default()),
        )
        .await
        .unwrap_err();
        match err {
            ServeError::Unprocessable { message, .. } => {
                assert!(message.contains("sink"), "{message}")
            }
            other => panic!("expected 422, got {other:?}"),
        }

        // A pipeline template refuses one.
        let err = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                sink: Some("local-jsonl".into()),
                params: [("tag".to_string(), json!("a"))].into(),
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        match err {
            ServeError::Unprocessable { message, .. } => {
                assert!(message.contains("takes no sink"), "{message}")
            }
            other => panic!("expected 422, got {other:?}"),
        }

        // The pairing runs: provenance carries both halves and the stream plan.
        let (code, resp) = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("acme-exports".into()),
            Json(TriggerBody {
                sink: Some("local-jsonl".into()),
                ..Default::default()
            }),
        )
        .await
        .expect("trigger");
        assert_eq!(code, StatusCode::ACCEPTED);
        assert_eq!(resp.0.template_id, "acme-exports");
        assert_eq!(resp.0.sink_template.as_deref(), Some("local-jsonl"));
        assert_eq!(resp.0.sink_template_version, Some(1));
        assert_eq!(resp.0.streams.len(), 2);
        let rec = state
            .history()
            .get(&resp.0.run.run_id)
            .await
            .unwrap()
            .expect("run record");
        assert_eq!(rec.labels[LABEL_TEMPLATE], "acme-exports");
        assert_eq!(rec.labels[LABEL_SINK_TEMPLATE], "local-jsonl");
        assert_eq!(rec.labels[LABEL_SINK_TEMPLATE_VERSION], "1");
        assert_eq!(rec.name.as_deref(), Some("acme-exports.local-jsonl"));

        // #679: a registered deployment overlay and an inline one both apply,
        // stamp provenance labels, and report what they set.
        register_body(
            &state,
            "kind: deployment\nname: ops\nstate: { type: memory }\ntests:\n  source: acme-exports\n  sink: local-jsonl\n  suite:\n    auto: { defaults_baseline: true }\n".into(),
        )
        .await;
        let (_, resp) = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("acme-exports".into()),
            Json(TriggerBody {
                sink: Some("local-jsonl".into()),
                overlay: Some(OverlayRef::Id("ops".into())),
                ..Default::default()
            }),
        )
        .await
        .expect("trigger with a registered overlay");
        assert_eq!(resp.0.overlay.as_deref(), Some("ops"));
        assert_eq!(resp.0.overlay_version, Some(1));
        assert_eq!(resp.0.overlay_contributes, vec!["pipeline.state"]);
        let rec = state
            .history()
            .get(&resp.0.run.run_id)
            .await
            .unwrap()
            .expect("run record");
        assert_eq!(rec.labels[LABEL_OVERLAY], "ops");
        assert_eq!(rec.labels[LABEL_OVERLAY_VERSION], "1");
        let body: TriggerBody = serde_json::from_value(json!({
            "sink": "local-jsonl",
            "overlay": { "execution": { "max_concurrent": 1 } }
        }))
        .unwrap();
        let (_, resp) = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("acme-exports".into()),
            Json(body),
        )
        .await
        .expect("trigger with an inline overlay");
        assert_eq!(resp.0.overlay.as_deref(), Some("inline"));
        assert_eq!(resp.0.overlay_contributes, vec!["execution"]);
        let rec = state
            .history()
            .get(&resp.0.run.run_id)
            .await
            .unwrap()
            .expect("run record");
        assert!(!rec.labels.contains_key(LABEL_OVERLAY_VERSION));
        // An inline overlay is the caller's document: it is screened like a
        // submitted config, and never accepted for a tenant.
        let refused = |overlay: Value| {
            let state = state.clone();
            async move {
                let body: TriggerBody = serde_json::from_value(json!({
                    "sink": "local-jsonl",
                    "overlay": overlay,
                }))
                .unwrap();
                trigger_template_outcome(state, actor(), "acme-exports".into(), body)
                    .await
                    .expect_err("inline overlay must be refused")
            }
        };
        let err = refused(json!({ "dlq": { "sink": { "type": "singer", "config": {
            "target_command": ["/bin/sh", "-c", "true"] } } } }))
        .await;
        assert!(
            matches!(&err, ServeError::Unprocessable { message, .. }
                if message.contains("inline `overlay`") && message.contains("singer")),
            "{err:?}"
        );
        let err = refused(
            json!({ "notifications": [{ "name": "n", "on": ["run_success"],
            "channel": { "type": "webhook", "config": {
                "url": "https://hooks.example/x?k=${env:FAUCET_TEST_NOT_ALLOWED}" } } }] }),
        )
        .await;
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains("FAUCET_TEST_NOT_ALLOWED")),
            "{err:?}"
        );
        let err = refused(
            json!({ "notifications": [{ "name": "n", "on": ["run_success"],
            "channel": { "type": "webhook", "config": {
                "url": "http://169.254.169.254/latest/meta-data/" } } }] }),
        )
        .await;
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains("169.254.169.254")),
            "{err:?}"
        );
        let err = refused(json!({ "state": { "type": "file", "config": {
            "path": "/var/faucet-not-an-allowed-root/state" } } }))
        .await;
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains("faucet-not-an-allowed-root")),
            "{err:?}"
        );
        let mut tenant_actor = actor();
        tenant_actor.tenant = Some("acme".into());
        let body: TriggerBody = serde_json::from_value(json!({
            "sink": "local-jsonl",
            "overlay": { "execution": { "max_concurrent": 1 } }
        }))
        .unwrap();
        let err =
            trigger_template_outcome(state.clone(), tenant_actor, "acme-exports".into(), body)
                .await
                .expect_err("a tenant may not send an inline overlay");
        assert!(
            matches!(&err, ServeError::Forbidden(m) if m.contains("tenant")),
            "{err:?}"
        );
        let denials = state
            .history()
            .list_audit(&AuditFilter {
                action: Some("template.run".into()),
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .filter(|e| e.result == "denied")
            .count();
        assert_eq!(denials, 5);
        // A deployment is part of neither side of the compatibility matrix.
        let idx = template_matrix(State(state.clone())).await.unwrap().0;
        assert!(
            idx["sources"]
                .as_array()
                .unwrap()
                .iter()
                .all(|s| s["name"] != "ops")
        );
        assert!(
            idx["sinks"]
                .as_array()
                .unwrap()
                .iter()
                .all(|s| s["name"] != "ops")
        );
    }

    #[tokio::test]
    async fn the_matrix_composes_registered_sources_with_registered_sinks() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        // Empty registry → an empty, well-formed index.
        let idx = template_matrix(State(state.clone())).await.unwrap().0;
        assert_eq!(idx["sources"].as_array().map(Vec::len), Some(0));
        assert_eq!(idx["matrix"].as_array().map(Vec::len), Some(0));

        register_body(&state, source_template(dir.path())).await;
        register_body(&state, sink_template(dir.path())).await;
        register_demo(&state, &dir.path().join("o.jsonl")).await; // a pipeline is not part of the matrix

        let idx = template_matrix(State(state.clone())).await.unwrap().0;
        assert_eq!(idx["sources"][0]["name"], json!("acme-exports"));
        assert_eq!(
            idx["sources"][0]["file"],
            json!("acme-exports"),
            "registry id where a catalog has a path"
        );
        assert_eq!(idx["sinks"][0]["name"], json!("local-jsonl"));
        let cell = &idx["matrix"][0];
        assert_eq!(cell["compatible"], json!(true));
        assert_eq!(cell["streams"][0]["write_mode"], json!("append"));
        assert_eq!(cell["streams"][0]["satisfies"], json!("overwrite"));
        let cmd = cell["command"].as_str().unwrap();
        assert!(
            cmd.starts_with("faucet template run acme-exports --sink local-jsonl"),
            "{cmd}"
        );
    }

    #[tokio::test]
    async fn register_rejects_an_invalid_config() {
        let state = test_state();
        let err = register_template(
            State(state),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: "version: 1\nname: x\nbogus_key: 1\npipeline: {}\n".into(),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: false,
            }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ServeError::Unprocessable { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn a_refused_launch_at_registration_is_audited_as_a_launch_and_names_the_version() {
        let state = test_state();
        let failing = "kind: pipeline\nversion: 1\nname: gated\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"https://example.com\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: ./out.jsonl\ntests:\n  fixtures:\n    - name: rows\n      input: [{ \"id\": 1 }]\n      expect: { records_written: 5 }\n";
        let err = register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: failing.into(),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: true,
            }),
        )
        .await
        .unwrap_err();
        let ServeError::Unprocessable { message, .. } = &err else {
            panic!("{err:?}");
        };
        assert!(message.contains("registered as v1"), "{message}");
        let entries = state
            .history()
            .list_audit(&AuditFilter {
                limit: 20,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            entries
                .iter()
                .any(|e| e.action == "template.launch" && e.result == "refused"),
            "{entries:?}"
        );
        assert!(!entries.iter().any(|e| e.action == "template.promote"));
    }

    #[test]
    fn a_registration_error_names_the_stored_version_once() {
        let note = |e| match registered_note(e, 3) {
            ServeError::Internal(m) | ServeError::Unavailable(m) | ServeError::Conflict(m) => m,
            ServeError::BadConfig(m) => m,
            ServeError::Unprocessable { message, .. } => message,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            note(ServeError::Internal("boom".into())),
            "registered as v3, but boom"
        );
        assert_eq!(
            note(ServeError::Unavailable("db".into())),
            "registered as v3, but db"
        );
        assert_eq!(
            note(ServeError::Conflict("c".into())),
            "registered as v3, but c"
        );
        assert_eq!(
            note(ServeError::BadConfig("b".into())),
            "registered as v3, but b"
        );
        assert_eq!(
            note(ServeError::Unprocessable {
                message: "registered as v3, but not labelled".into(),
                details: None
            }),
            "registered as v3, but not labelled"
        );
        assert!(matches!(
            registered_note(ServeError::NotFound, 3),
            ServeError::NotFound
        ));
        assert_eq!(
            crate::templates::RegistrationStage::Test.audit_action(),
            "template.test"
        );
        assert_eq!(
            crate::templates::RegistrationStage::Channel.audit_action(),
            "template.promote"
        );
    }

    #[tokio::test]
    async fn a_trigger_under_require_approval_becomes_a_change_request() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = crate::serve::test_support::test_config();
        cfg.require_approval = vec![crate::serve::changes::ChangeKind::Run];
        let state = crate::serve::test_support::state_from(&cfg);
        register_demo(&state, &dir.path().join("o.jsonl")).await;
        let resp = trigger_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                params: [("tag".to_string(), json!("alpha"))].into(),
                ..Default::default()
            }),
        )
        .await
        .expect("trigger");
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["status"], "pending_approval", "{v}");
        assert!(v["change_id"].is_string());

        // A fire of a declared `--triggers` entry is a standing approval: it
        // runs instead of filing one change request per event (#789 SERVE-19).
        let fired = trigger_template_outcome(
            state.clone(),
            AuthContext::trigger("nightly"),
            "tpl-demo".into(),
            TriggerBody {
                params: [("tag".to_string(), json!("gamma"))].into(),
                standing_approval: true,
                operator_params: true,
                ..Default::default()
            },
        )
        .await
        .expect("trigger fire");
        assert!(matches!(fired, TriggerOutcome::Run(_)), "{fired:?}");

        let ok = trigger_template(
            State(test_state_with(&dir).await),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                params: [("tag".to_string(), json!("beta"))].into(),
                ..Default::default()
            }),
        )
        .await
        .expect("trigger");
        assert_eq!(ok.status(), StatusCode::ACCEPTED);
    }

    /// #862 M-005 + review of #868 (cli F6, F7): under `--require-approval
    /// template_launch`, deleting a launched version, the `newest` version or
    /// a channel's target, or retiring any version (each moves what a request
    /// resolves to) needs a change request; any other version can still be
    /// deleted.
    #[tokio::test]
    async fn deleting_a_launched_version_or_retiring_one_is_gated_like_a_launch() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = crate::serve::test_support::test_config();
        cfg.require_approval = vec![crate::serve::changes::ChangeKind::TemplateLaunch];
        let state = crate::serve::test_support::state_from(&cfg);
        for _ in 0..5 {
            register_demo_opts(&state, &dir.path().join("o.jsonl"), false).await;
        }
        let s = store(&state);
        for v in [1, 2] {
            crate::templates::launch(&s, "tpl-demo", VersionSelector::Pinned(v), None)
                .await
                .unwrap();
        }
        let delete = |version: Option<VersionSelector>| {
            delete_template(
                State(state.clone()),
                Extension(actor()),
                Path("tpl-demo".into()),
                Query(VersionQuery {
                    version,
                    clean: false,
                }),
            )
        };
        for v in [
            Some(VersionSelector::Channel(VersionChannel::Stable)),
            Some(VersionSelector::Pinned(1)),
            None,
        ] {
            let err = delete(v).await.unwrap_err();
            assert!(matches!(err, ServeError::Conflict(_)), "{err:?}");
        }
        let err = deprecate_version(
            State(state.clone()),
            Extension(actor()),
            Path(("tpl-demo".into(), "3".into())),
            Json(DeprecateBody {
                reason: None,
                undo: false,
            }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ServeError::Conflict(_)), "{err:?}");
        assert!(err.to_string().contains("template_deprecate"), "{err}");
        crate::templates::promote(
            &s,
            "tpl-demo",
            VersionChannel::Canary,
            VersionSelector::Pinned(4),
        )
        .await
        .unwrap();
        for v in [4, 5] {
            let err = delete(Some(VersionSelector::Pinned(v))).await.unwrap_err();
            assert!(matches!(err, ServeError::Conflict(_)), "v{v}: {err:?}");
            assert!(err.to_string().contains("template_delete"), "{err}");
        }
        assert_eq!(
            delete(Some(VersionSelector::Pinned(3))).await.unwrap(),
            StatusCode::NO_CONTENT
        );
        let st = s.template_state("tpl-demo").await.unwrap();
        assert_eq!(st.stable, Some(2), "stable never moved");
        assert_eq!(st.newest, Some(5), "newest never moved");
    }

    async fn test_state_with(dir: &tempfile::TempDir) -> ServerState {
        let state = test_state();
        register_demo(&state, &dir.path().join("o2.jsonl")).await;
        state
    }

    #[tokio::test]
    async fn a_caller_cannot_preset_provenance_labels() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("o.jsonl")).await;
        let labels = [
            (LABEL_ALLOW_UNTESTED, "true"),
            (LABEL_OVERLAY, "forged"),
            (LABEL_TEMPLATE_VERSION, "99"),
            ("team", "data"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let (_, resp) = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                params: [("tag".to_string(), json!("alpha"))].into(),
                labels,
                ..Default::default()
            }),
        )
        .await
        .expect("trigger");
        let rec = state
            .history()
            .get(&resp.0.run.run_id)
            .await
            .unwrap()
            .expect("run record");
        assert!(
            !rec.labels.contains_key(LABEL_ALLOW_UNTESTED),
            "{:?}",
            rec.labels
        );
        assert!(!rec.labels.contains_key(LABEL_OVERLAY));
        assert_eq!(rec.labels[LABEL_TEMPLATE_VERSION], "1");
        assert_eq!(rec.labels["team"], "data");
    }

    #[tokio::test]
    async fn trigger_binds_params_and_stamps_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("o.jsonl")).await;

        let (code, resp) = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                params: [("tag".to_string(), json!("alpha"))].into(),
                ..Default::default()
            }),
        )
        .await
        .expect("trigger");
        assert_eq!(code, StatusCode::ACCEPTED);
        assert_eq!(resp.0.template_id, "tpl-demo");
        assert_eq!(resp.0.template_version, 1);
        assert_eq!(resp.0.params["tag"], json!("alpha"));
        assert_eq!(resp.0.params["page"], json!(7));
        assert!(resp.0.deprecated.is_none());

        let rec = state
            .history()
            .get(&resp.0.run.run_id)
            .await
            .unwrap()
            .expect("run record");
        assert_eq!(rec.labels[LABEL_TEMPLATE], "tpl-demo");
        assert_eq!(rec.labels[LABEL_TEMPLATE_VERSION], "1");
        assert_eq!(rec.name.as_deref(), Some("tpl-demo"));

        let entries = state
            .history()
            .list_audit(&AuditFilter {
                action: Some("template.run".into()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].run_id.as_deref(),
            Some(resp.0.run.run_id.as_str())
        );
    }

    #[tokio::test]
    async fn a_draft_template_cannot_be_triggered_unpinned() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        // Registered but NOT launched — the work-in-progress state.
        register_demo_opts(&state, &dir.path().join("o.jsonl"), false).await;

        let err = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                params: [("tag".to_string(), json!("x"))].into(),
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        match err {
            ServeError::Unprocessable { message, .. } => {
                assert!(message.contains("no launched version"), "{message}");
                assert!(message.contains("launch"), "{message}");
            }
            other => panic!("expected 422, got {other:?}"),
        }

        // …but an explicit selector runs it, so a draft is testable.
        let resp = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                params: [("tag".to_string(), json!("x"))].into(),
                version: Some(VersionSelector::newest()),
                ..Default::default()
            }),
        )
        .await
        .expect("explicit newest runs a draft")
        .1
        .0;
        assert_eq!(resp.template_version, 1);
    }

    #[tokio::test]
    async fn launch_moves_callers_and_registering_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("v1.jsonl")).await; // v1, launched
        register_demo_opts(&state, &dir.path().join("v2.jsonl"), false).await; // v2, a build

        // An unpinned trigger still runs v1 — this is the whole point.
        let trigger = |version: Option<VersionSelector>| {
            let state = state.clone();
            async move {
                trigger_pair(
                    State(state),
                    Extension(actor()),
                    Path("tpl-demo".into()),
                    Json(TriggerBody {
                        params: [("tag".to_string(), json!("x"))].into(),
                        version,
                        ..Default::default()
                    }),
                )
                .await
                .expect("trigger")
                .1
                .0
            }
        };
        assert_eq!(trigger(None).await.template_version, 1);
        assert_eq!(
            trigger(Some(VersionSelector::newest()))
                .await
                .template_version,
            2
        );

        // Launching v2 is the deliberate act that moves them.
        let resp = launch_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(LaunchBody::default()),
        )
        .await
        .unwrap()
        .0;
        assert_eq!((resp.version, resp.replaced), (2, Some(1)));
        assert_eq!(resp.status, "launched");
        assert!(!resp.already_launched);
        assert_eq!(trigger(None).await.template_version, 2);

        // Rollback returns to v1.
        let resp = rollback_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
        )
        .await
        .unwrap()
        .0;
        assert_eq!((resp.version, resp.replaced), (1, Some(2)));
        assert_eq!(trigger(None).await.template_version, 1);

        // Both are audited under their own action.
        for action in ["template.launch", "template.rollback"] {
            let entries = state
                .history()
                .list_audit(&AuditFilter {
                    action: Some(action.into()),
                    limit: 10,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(entries.len(), 1, "{action}");
        }
    }

    #[tokio::test]
    async fn deprecation_warns_but_keeps_serving() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("o.jsonl")).await;

        let body = deprecate_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(DeprecateBody {
                reason: Some("superseded by tenant-sync-v2".into()),
                undo: false,
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(body["status"], "deprecated");

        // Existing callers keep working — retiring must not hard-break them — but
        // the response says so, so the deprecation cannot pass unnoticed.
        let resp = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                params: [("tag".to_string(), json!("x"))].into(),
                ..Default::default()
            }),
        )
        .await
        .expect("a deprecated template still runs")
        .1
        .0;
        assert_eq!(resp.template_version, 1);
        assert_eq!(
            resp.deprecated.as_deref(),
            Some("superseded by tenant-sync-v2")
        );

        // Launching into a retired template is refused until it is revived.
        let err = launch_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(LaunchBody::default()),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ServeError::Unprocessable { .. }), "{err:?}");

        // `undo` restores the derived status.
        let body = deprecate_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(DeprecateBody {
                reason: None,
                undo: true,
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(body["status"], "launched");
    }

    #[tokio::test]
    async fn a_deprecated_version_warns_skips_newest_and_cannot_be_launched() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("v1.jsonl")).await; // v1 live
        register_demo_opts(&state, &dir.path().join("v2.jsonl"), false).await; // v2 build

        let body = deprecate_version(
            State(state.clone()),
            Extension(actor()),
            Path(("tpl-demo".into(), "newest".into())),
            Json(DeprecateBody {
                reason: Some("bad build".into()),
                undo: false,
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(
            (body["version"].as_u64(), body["deprecated"].as_bool()),
            (Some(2), Some(true))
        );

        let st = crate::templates::template_state(&store(&state), "tpl-demo")
            .await
            .unwrap();
        assert_eq!(st.newest, Some(1), "`newest` skips the retired v2");
        assert_eq!(
            st.status,
            crate::serve::history::templates::TemplateStatus::Launched
        );

        // A pinned run of it still starts, and says why it should not.
        let resp = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(TriggerBody {
                version: Some(VersionSelector::Pinned(2)),
                params: [("tag".to_string(), json!("x"))].into(),
                ..Default::default()
            }),
        )
        .await
        .expect("a pinned deprecated version still runs")
        .1
        .0;
        assert_eq!(
            resp.deprecated.as_deref(),
            Some("v2 is deprecated: bad build")
        );

        let err = launch_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(LaunchBody {
                version: Some(VersionSelector::Pinned(2)),
            }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ServeError::Unprocessable { .. }), "{err:?}");

        // Revive it; an unknown version or selector is a clear error.
        let revived = deprecate_version(
            State(state.clone()),
            Extension(actor()),
            Path(("tpl-demo".into(), "2".into())),
            Json(DeprecateBody {
                reason: None,
                undo: true,
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(revived["deprecated"], false);
        let st = crate::templates::template_state(&store(&state), "tpl-demo")
            .await
            .unwrap();
        assert_eq!(st.newest, Some(2));
        for bad in ["9", "latest"] {
            assert!(
                deprecate_version(
                    State(state.clone()),
                    Extension(actor()),
                    Path(("tpl-demo".into(), bad.into())),
                    Json(DeprecateBody::default()),
                )
                .await
                .is_err(),
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn promote_moves_a_channel_without_touching_what_is_live() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("v1.jsonl")).await; // v1 live
        register_demo_opts(&state, &dir.path().join("v2.jsonl"), false).await; // v2 build

        let resp = promote_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(PromoteBody {
                tag: VersionChannel::PreProd,
                version: Some(VersionSelector::newest()),
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!((resp.tag.as_str(), resp.version), ("pre-prod", 2));

        let got = get(&state, "tpl-demo", VersionQuery::default())
            .await
            .unwrap();
        assert_eq!(got.state.stable, Some(1), "promote must not move `stable`");
        assert_eq!(got.state.tags["pre-prod"], 2);
        assert!(
            !got.state.tags.contains_key("stable"),
            "derived, never stored"
        );

        // A derived channel is not a promote target; `latest` is not a channel.
        let err = promote_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Json(PromoteBody {
                tag: VersionChannel::Stable,
                version: Some(VersionSelector::Pinned(1)),
            }),
        )
        .await
        .unwrap_err();
        match err {
            ServeError::Unprocessable { message, .. } => {
                assert!(message.contains("derived"), "{message}")
            }
            other => panic!("expected 422, got {other:?}"),
        }
        assert!(
            serde_json::from_value::<PromoteBody>(json!({"tag": "latest", "version": 1})).is_err()
        );
    }

    #[tokio::test]
    async fn selecting_an_unset_channel_is_unprocessable() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("v1.jsonl")).await;
        // Never falls back to `stable` — running the wrong version silently is the
        // failure mode this guards.
        let err = get(
            &state,
            "tpl-demo",
            VersionQuery {
                version: Some(VersionSelector::Channel(VersionChannel::Canary)),
                clean: false,
            },
        )
        .await
        .unwrap_err();
        match err {
            ServeError::Unprocessable { message, .. } => {
                assert!(message.contains("no `canary` version"), "{message}")
            }
            other => panic!("expected 422, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn delete_by_selector_removes_one_version_but_omitted_removes_all() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("v1.jsonl")).await; // v1 launched
        register_demo_opts(&state, &dir.path().join("v2.jsonl"), false).await;
        register_demo_opts(&state, &dir.path().join("v3.jsonl"), false).await;

        // `?version=newest` peels off only v3.
        delete_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Query(VersionQuery {
                version: Some(VersionSelector::newest()),
                clean: false,
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            state.history().template_versions("tpl-demo").await.unwrap(),
            vec![2, 1]
        );

        // No selector removes the whole template.
        delete_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Query(VersionQuery::default()),
        )
        .await
        .unwrap();
        assert!(state.history().template_list().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn secret_params_are_refused_on_a_clustered_server() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::serve::test_support::test_state_clustered();
        let body = format!(
            "version: 1\nname: tpl-secret\nparams:\n  token: {{ required: true, secret: true }}\npipeline:\n  source:\n    type: csv\n    config:\n      path: ./x-${{param.token}}.csv\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            dir.path().join("o.jsonl").display()
        );
        let _registered = register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: crate::templates::bundle::smoke(&body),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: true,
            }),
        )
        .await
        .expect("register");

        let err = trigger_pair(
            State(state),
            Extension(actor()),
            Path("tpl-secret".into()),
            Json(TriggerBody {
                params: [("token".to_string(), json!("super-secret-value"))].into(),
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        match err {
            ServeError::Unprocessable { message, .. } => {
                assert!(message.contains("clustered"), "{message}");
                assert!(!message.contains("super-secret-value"), "leaked: {message}");
            }
            other => panic!("expected 422, got {other:?}"),
        }
    }

    #[cfg(feature = "encryption")]
    const VAULT_A: &str = "0000000000000000000000000000000000000000000000000000000000000a01";
    #[cfg(feature = "encryption")]
    const VAULT_B: &str = "0000000000000000000000000000000000000000000000000000000000000b02";

    #[cfg(feature = "encryption")]
    fn vault(key: &str, previous: &[&str]) -> Option<std::sync::Arc<crate::serve::vault::Vault>> {
        let previous: Vec<String> = previous.iter().map(|k| k.to_string()).collect();
        Some(std::sync::Arc::new(
            crate::serve::vault::Vault::new(key, &previous).unwrap(),
        ))
    }

    #[cfg(feature = "encryption")]
    async fn register_secret_template(state: &ServerState, dir: &std::path::Path, id: &str) {
        let body = format!(
            "version: 1\nname: {id}\nparams:\n  token: {{ required: true, secret: true }}\n  pin: {{ type: int, required: true, secret: true }}\npipeline:\n  source:\n    type: csv\n    config:\n      path: ./x-${{param.token}}.csv\n  sink:\n    type: jsonl\n    config:\n      path: {}\n      batch_size: ${{param.pin}}\n",
            dir.join("o.jsonl").display()
        );
        let _registered = register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: crate::templates::bundle::smoke(&body),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: true,
            }),
        )
        .await
        .expect("register");
    }

    #[cfg(feature = "encryption")]
    fn secret_trigger(token: &str) -> TriggerBody {
        TriggerBody {
            params: [
                ("token".to_string(), json!(token)),
                ("pin".to_string(), json!(48_271)),
            ]
            .into(),
            idempotency_key: Some("seal-key".into()),
            ..Default::default()
        }
    }

    /// #956: with a vault key a clustered server seals the values instead of
    /// refusing, stores only tokens in the run record, and the claiming member
    /// restores them — under the current key or a previous one, never without.
    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn a_clustered_server_with_a_vault_key_seals_secret_params() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::serve::test_support::test_state_clustered();
        state.set_vault(vault(VAULT_A, &[]));
        register_secret_template(&state, dir.path(), "tpl-sealed").await;
        let (code, resp) = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-sealed".into()),
            Json(secret_trigger("sealed-token-value")),
        )
        .await
        .expect("a sealed trigger runs");
        assert_eq!(code, StatusCode::ACCEPTED);
        assert_eq!(resp.0.params["token"], json!("***"));
        let run_id = resp.0.run.run_id.clone();

        let rec = state.history().get(&run_id).await.unwrap().unwrap();
        let stored = serde_json::to_string(&rec).unwrap();
        assert!(!stored.contains("sealed-token-value"), "{stored}");
        assert!(!stored.contains("48271"), "{stored}");
        let body = rec.config_body.clone().unwrap();
        assert!(
            crate::serve::sealed::is_sealed_body(&body) && !body.contains("${sealed:"),
            "the stored config is sealed whole: {body}"
        );
        let opened = crate::serve::sealed::open_body(&state, &run_id, &body).unwrap();
        assert!(opened.contains("${sealed:"), "{opened}");
        let sealed = state
            .history()
            .run_secrets_get(&run_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!sealed.contains("sealed-token-value"));

        // The executing member registers the opened values for redaction.
        crate::secrets::registry::unregister("sealed-token-value");
        let loaded = crate::runtime::server::reload(&state, &rec, &body)
            .await
            .expect("the vault key opens them");
        assert_eq!(
            crate::secrets::registry::redact("got sealed-token-value"),
            "got ***"
        );
        let cfg = serde_json::to_string(&loaded.cfg).unwrap();
        assert!(cfg.contains("x-sealed-token-value.csv"), "{cfg}");
        assert!(cfg.contains("48271"), "{cfg}");

        // A replay with the same key answers with the same run.
        let (_, again) = trigger_pair(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-sealed".into()),
            Json(secret_trigger("sealed-token-value")),
        )
        .await
        .expect("replay");
        assert_eq!(again.0.run.run_id, run_id);

        // Rotation: the new key opens values sealed under the previous one.
        state.set_vault(vault(VAULT_B, &[VAULT_A]));
        crate::runtime::server::reload(&state, &rec, &body)
            .await
            .expect("a previous key still opens them");

        let refusal = |e: ServeError| match e {
            ServeError::Unprocessable { message, .. } => message,
            other => panic!("expected 422, got {other:?}"),
        };
        state.set_vault(vault(VAULT_B, &[]));
        let m = refusal(
            crate::runtime::server::reload(&state, &rec, &body)
                .await
                .unwrap_err(),
        );
        assert!(m.contains("cannot open it"), "{m}");
        state.set_vault(None);
        let m = refusal(
            crate::runtime::server::reload(&state, &rec, &body)
                .await
                .unwrap_err(),
        );
        assert!(
            m.contains("without a vault key") && m.contains("--vault-key"),
            "{m}"
        );

        // Purged once the run is terminal; a later load explains why.
        let mut done = rec.clone();
        done.status = crate::serve::history::RunStatus::Completed;
        done.finished_at = Some(chrono::Utc::now());
        state.history().upsert(&done).await.unwrap();
        assert_eq!(
            state.history().run_secrets_purge_terminal().await.unwrap(),
            1
        );
        state.set_vault(vault(VAULT_A, &[]));
        let m = refusal(
            crate::runtime::server::reload(&state, &rec, &body)
                .await
                .unwrap_err(),
        );
        assert!(m.contains("no longer stored"), "{m}");
    }

    /// #956: without a vault key the clustered refusal stays and names the
    /// option; an approval-gated trigger is refused even with one.
    #[cfg(feature = "encryption")]
    #[tokio::test]
    async fn secret_params_without_a_vault_key_or_behind_approval_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::serve::test_support::test_state_clustered();
        register_secret_template(&state, dir.path(), "tpl-unsealed").await;
        let message = |e: ServeError| match e {
            ServeError::Unprocessable { message, .. } => message,
            other => panic!("expected 422, got {other:?}"),
        };
        let m = message(
            trigger_pair(
                State(state.clone()),
                Extension(actor()),
                Path("tpl-unsealed".into()),
                Json(secret_trigger("refused-token-value")),
            )
            .await
            .unwrap_err(),
        );
        assert!(
            m.contains("--vault-key") && m.contains("FAUCET_VAULT_KEY"),
            "{m}"
        );
        assert!(!m.contains("refused-token-value"), "{m}");

        state.set_vault(vault(VAULT_A, &[]));
        let mut gated = secret_trigger("refused-token-value");
        gated.require_approval = true;
        let m = message(
            trigger_template_outcome(state, actor(), "tpl-unsealed".into(), gated)
                .await
                .map(|_| ())
                .unwrap_err(),
        );
        assert!(m.contains("approved change request"), "{m}");
        assert!(!m.contains("--vault-key"), "{m}");
    }

    /// #789 CLI-118: a secret param bound from its deferred `${env:…}` default
    /// is not caller-supplied, so a clustered server accepts the trigger.
    #[tokio::test]
    #[serial_test::serial(env)]
    async fn a_secret_param_left_at_its_deferred_default_runs_on_a_clustered_server() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::serve::test_support::test_state_clustered();
        let body = format!(
            "version: 1\nname: tpl-secret-default\nparams:\n  token: {{ secret: true, default: \"${{env:TPL_DEFERRED_TOKEN}}\" }}\npipeline:\n  source:\n    type: csv\n    config:\n      path: ./x-${{param.token}}.csv\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            dir.path().join("o.jsonl").display()
        );
        let _registered = register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: crate::templates::bundle::smoke(&body),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: false,
            }),
        )
        .await
        .expect("register");
        unsafe { std::env::set_var("TPL_DEFERRED_TOKEN", "deferred-token-value") };
        let (code, resp) = trigger_pair(
            State(state),
            Extension(actor()),
            Path("tpl-secret-default".into()),
            Json(TriggerBody {
                version: Some(VersionSelector::newest()),
                ..Default::default()
            }),
        )
        .await
        .expect("a deferred default is not refused");
        assert_eq!(code, StatusCode::ACCEPTED);
        assert_eq!(resp.0.params["token"], json!("***"));
    }

    /// #456 M4: an `env` override substitutes into the config exactly like a
    /// param and is just as likely to be a credential, so on a clustered server —
    /// where the materialized body is persisted for a peer — it must be refused
    /// alongside `secret: true` params.
    #[tokio::test]
    async fn env_overrides_are_refused_on_a_clustered_server() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::serve::test_support::test_state_clustered();
        let body = format!(
            "version: 1\nname: tpl-env\npipeline:\n  source:\n    type: csv\n    config:\n      path: \"${{env:SRC_PATH}}\"\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            dir.path().join("o.jsonl").display()
        );
        let _registered = register_template(
            State(state.clone()),
            Extension(actor()),
            Json(RegisterBody {
                id: None,
                config: crate::templates::bundle::smoke(&body),
                config_format: ConfigFormatWire::Yaml,
                description: None,
                tags: vec![],
                launch: false,
            }),
        )
        .await
        .expect("register");

        let err = trigger_pair(
            State(state),
            Extension(actor()),
            Path("tpl-env".into()),
            Json(TriggerBody {
                version: Some(VersionSelector::newest()),
                env: [("SRC_PATH".to_string(), "s3cret-path".to_string())].into(),
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        match err {
            ServeError::Unprocessable { message, .. } => {
                assert!(message.contains("env"), "{message}");
                assert!(!message.contains("s3cret-path"), "leaked: {message}");
            }
            other => panic!("expected 422, got {other:?}"),
        }
    }

    /// #456 C5: on a clustered server the persisted body must still carry the
    /// load-time directives as *tokens* — resolving them here would serialise the
    /// server's own credentials into the shared run-history database. The
    /// executing instance resolves them instead.
    #[tokio::test]
    #[serial_test::serial(env)]
    async fn a_clustered_trigger_persists_tokens_not_resolved_values() {
        let dir = tempfile::tempdir().unwrap();
        // SAFETY: single-threaded test; the value is read back below only via the
        // materialize path we are asserting about.
        unsafe { std::env::set_var("FAUCET_TEST_C5_SECRET", "hunter2-should-not-persist") };
        let s = store(&crate::serve::test_support::test_state_clustered());
        let body = format!(
            "version: 1\nname: tpl-c5\npipeline:\n  source:\n    type: csv\n    config:\n      path: \"${{env:FAUCET_TEST_C5_SECRET}}\"\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            dir.path().join("o.jsonl").display()
        );
        crate::templates::register(
            &s,
            crate::templates::RegisterRequest {
                id: None,
                body,
                format: crate::serve::load::ConfigFormat::Yaml,
                description: None,
                tags: vec![],
                launch: false,
                created_by: None,
            },
        )
        .await
        .expect("register");

        let persisted = crate::templates::materialize(
            &s,
            "tpl-c5",
            1,
            &Default::default(),
            &Default::default(),
            crate::templates::Materialize::Persisted,
        )
        .await
        .expect("materialize");
        assert!(
            !persisted.body.contains("hunter2-should-not-persist"),
            "a resolved secret must never reach a persisted body: {}",
            persisted.body
        );
        assert!(
            persisted.body.contains("${env:FAUCET_TEST_C5_SECRET}"),
            "the directive must survive as a token for the executor: {}",
            persisted.body
        );

        // The local (non-clustered) path still resolves, so behaviour there is
        // unchanged — nothing is persisted in that mode.
        let local = crate::templates::materialize(
            &s,
            "tpl-c5",
            1,
            &Default::default(),
            &Default::default(),
            crate::templates::Materialize::Local,
        )
        .await
        .expect("materialize");
        assert!(
            local.body.contains("hunter2-should-not-persist"),
            "{}",
            local.body
        );
        unsafe { std::env::remove_var("FAUCET_TEST_C5_SECRET") };
    }

    #[test]
    fn version_query_deserializes_channels_and_numbers() {
        // A query string decodes every value as a string, so that is the shape
        // that matters here; a JSON body may send a bare number.
        assert!(
            serde_json::from_value::<VersionQuery>(json!({}))
                .unwrap()
                .selector()
                .is_stable(),
            "an omitted selector means `stable`"
        );
        assert!(
            serde_json::from_value::<VersionQuery>(json!({ "version": "stable" }))
                .unwrap()
                .selector()
                .is_stable()
        );
        for wire in [json!({ "version": "2" }), json!({ "version": 2 })] {
            let q: VersionQuery = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(q.selector().pinned(), Some(2), "{wire}");
        }
        for bad in [
            json!({ "version": "nope" }),
            json!({ "version": 0 }),
            json!({ "version": "latest" }),
        ] {
            assert!(
                serde_json::from_value::<VersionQuery>(bad.clone()).is_err(),
                "{bad} should be rejected"
            );
        }
    }

    #[tokio::test]
    async fn version_pinning_selects_an_older_body() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state();
        register_demo(&state, &dir.path().join("v1.jsonl")).await;
        let v2 = register_demo(&state, &dir.path().join("v2.jsonl")).await;
        assert_eq!(v2.version, 2);

        let got = get_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Query(VersionQuery {
                version: Some(VersionSelector::Pinned(1)),
                clean: false,
            }),
        )
        .await
        .unwrap()
        .0;
        assert!(got.template.body.contains("v1.jsonl"));
        assert_eq!(got.state.versions, vec![2, 1]);
        assert!(!got.is_stable, "v2 is live, so a pinned v1 is not");

        // Deleting one version leaves the other.
        delete_template(
            State(state.clone()),
            Extension(actor()),
            Path("tpl-demo".into()),
            Query(VersionQuery {
                version: Some(VersionSelector::Pinned(1)),
                clean: false,
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            state.history().template_versions("tpl-demo").await.unwrap(),
            vec![2]
        );
    }
}

// ── POST /v1/templates/sync · POST /v1/templates/{id}/publish ───────────────

/// `POST /v1/templates/sync` request body.
#[cfg(feature = "templates-sync")]
#[derive(Debug, Default, Deserialize)]
pub struct SyncBody {
    /// Pull only this origin. Default: every origin.
    #[serde(default)]
    pub origin: Option<String>,
    /// Plan without applying.
    #[serde(default)]
    pub dry_run: bool,
}

/// `POST /v1/templates/sync` response body.
#[cfg(feature = "templates-sync")]
#[derive(Debug, Serialize)]
pub struct SyncResponse {
    pub dry_run: bool,
    pub reports: Vec<crate::templates::sync::SyncReport>,
    /// Origins that could not be read at all (the others still synced).
    pub origin_errors: Vec<OriginError>,
}

/// An origin whose listing failed.
#[cfg(feature = "templates-sync")]
#[derive(Debug, Serialize)]
pub struct OriginError {
    pub origin: String,
    pub error: String,
}

#[cfg(feature = "templates-sync")]
fn require_sync(
    state: &ServerState,
) -> Result<std::sync::Arc<crate::templates::sync::SyncFile>, ServeError> {
    state
        .templates_sync()
        .ok_or_else(|| ServeError::Unprocessable {
            message:
                "this server has no template origins — start it with `--templates-sync <file>`"
                    .into(),
            details: None,
        })
}

/// `POST /v1/templates/sync` → 200 with one report per origin. Registers,
/// launches, and deprecations are attributed to the calling principal.
/// Requires `TemplateAdmin`; audited as `template.sync`.
#[cfg(feature = "templates-sync")]
pub async fn sync_templates(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    body: Option<Json<SyncBody>>,
) -> Result<Json<SyncResponse>, ServeError> {
    let body = body.map(|Json(b)| b).unwrap_or_default();
    let file = require_sync(&state)?;
    if !body.dry_run {
        approval_gate(
            &state,
            &[
                crate::serve::changes::ChangeKind::TemplateRegister,
                crate::serve::changes::ChangeKind::TemplateLaunch,
            ],
        )?;
    }
    let sync_origin = body.origin.clone();
    let results = crate::templates::sync::sync_all(
        &store(&state),
        &file,
        body.origin.as_deref(),
        body.dry_run,
        Some(&actor.principal),
    )
    .await
    .map_err(map_err)?;
    let mut reports = Vec::new();
    let mut origin_errors = Vec::new();
    for r in results {
        match r {
            Ok(rep) => reports.push(rep),
            Err((origin, e)) => origin_errors.push(OriginError {
                origin,
                error: e.to_string(),
            }),
        }
    }
    let result = if origin_errors.is_empty() && reports.iter().all(|r| r.failed() == 0) {
        "ok"
    } else {
        "partial"
    };
    tracing::info!(
        principal = %actor.principal,
        origins = reports.len(),
        errors = origin_errors.len(),
        dry_run = body.dry_run,
        "template sync requested"
    );
    for rep in &reports {
        for reg in rep.outcome.iter().flat_map(|o| o.registered.iter()) {
            crate::serve::audit::write_target(
                &state,
                &actor,
                "template.register",
                format!("template:{}@{}", reg.id, reg.version),
                "ok",
            )
            .await;
        }
    }
    crate::serve::audit::write_target(
        &state,
        &actor,
        "template.sync",
        format!("origin:{}", sync_origin.as_deref().unwrap_or("*")),
        result,
    )
    .await;
    Ok(Json(SyncResponse {
        dry_run: body.dry_run,
        reports,
        origin_errors,
    }))
}

/// `POST /v1/templates/{id}/publish` request body.
#[cfg(feature = "templates-sync")]
#[derive(Debug, Deserialize)]
pub struct PublishBody {
    /// Origin `name` to write to.
    pub origin: String,
    /// Version to publish (channel or number). Default `stable`.
    #[serde(default)]
    pub version: VersionSelector,
}

/// `POST /v1/templates/{id}/publish` → 200 with where the file landed.
/// Requires `TemplateAdmin`; audited as `template.publish`.
#[cfg(feature = "templates-sync")]
pub async fn publish_template(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Path(id): Path<String>,
    Json(body): Json<PublishBody>,
) -> Result<Json<crate::templates::sync::PublishReport>, ServeError> {
    let file = require_sync(&state)?;
    let report =
        crate::templates::sync::publish(&store(&state), &file, &id, &body.origin, body.version)
            .await
            .map_err(map_err)?;
    tracing::info!(
        principal = %actor.principal,
        template = %id,
        version = report.version,
        origin = %report.origin,
        "template published"
    );
    crate::serve::audit::write_target(
        &state,
        &actor,
        "template.publish",
        format!("template:{id}@{}", report.version),
        "ok",
    )
    .await;
    Ok(Json(report))
}
