//! `POST /v1/backfill` — submit a windowed backfill (#282) over the control
//! plane. The range is planned server-side (same pure planner as `faucet
//! backfill`) and **one tracked run is submitted per window unit** through the
//! standard runner path, so every unit gets the full run lifecycle: history
//! record, SSE logs, cancel, `timeout_secs`, cluster pull-balancing, and —
//! when the config carries `shard: { count }` — Mode-B sharding tracked via
//! `shard_progress` (a single wide window becomes one sharded run).
//!
//! Per unit, the submitted document is rewritten: `${backfill.*}` tokens are
//! substituted, the pipeline `name` is suffixed (`{name}-backfill-{range_hash}-{unit}`) so
//! unit state keys never touch the forward-sync bookmark, and `delivery` is
//! forced to `at_least_once` (pair with `write_mode: upsert` for idempotent
//! replays). Deterministic idempotency keys (`backfill:{hash}:{unit}`) make
//! re-POSTing the same backfill replay-safe: already-submitted units are
//! replayed, unsubmitted ones proceed. With a `state:` block, a range that was
//! submitted before is refused unless the request says `resume` (continue it)
//! or `restart` (clear each unit's state and run it again), because each unit
//! would otherwise resume its old bookmark and read nothing.
//!
//! Bookmark-range backfills (`--from-bookmark`) are CLI-only: they seed
//! scoped state and wrap the source in-process, which a fire-and-forget
//! submission cannot do.

use crate::backfill::plan::{parse_boundary, parse_window, range_hash, substitute_unit_tokens};
use crate::backfill::spec::{has_scoping_tokens, parse_timezone};
use crate::serve::error::ServeError;
use crate::serve::rbac::AuthContext;
use crate::serve::runner::{ConfigFormatWire, IDEMPOTENCY_CONFLICT, SubmitRequest};
use crate::serve::state::ServerState;
use axum::Json;
use axum::extract::{Extension, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// `POST /v1/backfill` request body.
#[derive(Debug, Clone, Deserialize)]
pub struct BackfillSubmitRequest {
    /// The pipeline config document (same body shape as `POST /v1/runs`).
    pub config: String,
    #[serde(default)]
    pub config_format: ConfigFormatWire,
    /// Window start (inclusive): RFC3339 or a date (midnight in `timezone`).
    pub from: String,
    /// Window end (exclusive): RFC3339 or a date.
    pub to: String,
    /// Chunk duration (`45s`, `30m`, `6h`, `1d`, `1w`). Defaults to the
    /// config's `backfill.window`; omitted = one unit for the whole range.
    #[serde(default)]
    pub window: Option<String>,
    /// IANA timezone for date boundaries / `${now.*}` rendering. Defaults to
    /// the config's `backfill.timezone`, else UTC.
    #[serde(default)]
    pub timezone: Option<String>,
    /// Base run name; unit runs are named `{name}-backfill-{range_hash}-{unit}`. Defaults
    /// to the config's `name`.
    #[serde(default)]
    pub name: Option<String>,
    /// Labels merged onto every unit run (plus the generated
    /// `backfill` / `backfill_unit` labels).
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Per-unit run timeout.
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// Accepted only so it can be **rejected** with an explanation (#481). One
    /// `POST /v1/backfill` submits one tracked run per window unit, so a single
    /// caller-supplied callback has no single run to attach to — firing it N
    /// times is almost never what the caller means, and silently dropping it
    /// would leave them waiting forever.
    #[serde(default)]
    pub callback: Option<crate::serve::callback::CallbackSpec>,
    /// The execution pool every unit run goes to (#957); wins over the
    /// config's `pool:`.
    #[serde(default)]
    pub pool: Option<String>,
    /// Continue a backfill of this exact range that was submitted before:
    /// already-submitted units replay, the rest are submitted.
    #[serde(default)]
    pub resume: bool,
    /// Run a previously submitted range again from scratch: each unit's scoped
    /// state is deleted and every unit is submitted as a new run.
    #[serde(default)]
    pub restart: bool,
}

/// The durable record that a range was submitted, kept in the pipeline's state
/// store so a later re-POST cannot silently resume each unit's old bookmark.
#[derive(Debug, Serialize, Deserialize)]
struct SubmittedRange {
    descriptor: String,
    submitted_at: chrono::DateTime<chrono::Utc>,
    #[serde(default)]
    generation: u32,
}

fn submitted_range_key(base_name: &str, hash: &str) -> String {
    faucet_core::StateKey::pipeline(base_name)
        .with_suffix(faucet_core::KeySuffix::ServeBackfill(hash.to_owned()))
        .render()
}

fn range_descriptor(
    from: chrono::DateTime<chrono::FixedOffset>,
    to: chrono::DateTime<chrono::FixedOffset>,
    window: Option<crate::backfill::plan::WindowStep>,
    base_name: &str,
) -> String {
    format!(
        "time|{}|{}|{}|{base_name}",
        from.to_rfc3339(),
        to.to_rfc3339(),
        window
            .map(|w| w.to_string())
            .unwrap_or_else(|| "whole".into()),
    )
}

fn unit_request(
    req: &BackfillSubmitRequest,
    config: String,
    name: &str,
    labels: BTreeMap<String, String>,
    unit: &crate::backfill::plan::BackfillUnit,
    key: String,
) -> SubmitRequest {
    SubmitRequest {
        config,
        config_format: ConfigFormatWire::Yaml,
        name: Some(name.to_string()),
        labels,
        timeout_secs: req.timeout_secs,
        doctor_first: false,
        callback: None,
        idempotency_key: Some(key),
        clock: Some(unit.start.to_rfc3339()),
        concurrency: None,
        require_approval: false,
        reason: None,
        budget: None,
        approved_change: None,
        selection: None,
        depends_on: None,
        pool: req.pool.clone(),
        trusted_config: false,
        server_file: false,
        sealed_params: None,
        caller_fields: Default::default(),
        request_digest: None,
        server_key: true,
        feed: None,
        pipeline_name_suffix: None,
        upstream_runs: Vec::new(),
    }
}

/// The label carrying a unit's planned end (UTC), so a resume can tell a unit
/// run over a shorter window by a release on older tzdata (#1116).
pub const LABEL_UNIT_END: &str = "backfill_unit_end";

fn unit_end_label(unit: &crate::backfill::plan::BackfillUnit) -> String {
    unit.end
        .with_timezone(&chrono::Utc)
        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

/// What the run already stored under a unit's key says about the unit.
#[derive(Debug, PartialEq, Eq)]
enum PriorUnit {
    /// It ran the same window: report it.
    Covers(String),
    /// It ran another window: submit the unit under a key naming its end.
    Differs,
    /// No such run, or it differs in something other than the window.
    Unknown,
}

async fn prior_unit_run(
    state: &ServerState,
    hash: &str,
    key: &str,
    unit: &crate::backfill::plan::BackfillUnit,
    zone: faucet_core::time::Zone,
) -> Result<PriorUnit, ServeError> {
    use crate::serve::history::{ListFilter, labels::LabelFilter};
    let filter = ListFilter {
        labels: vec![
            LabelFilter {
                key: "backfill".into(),
                value: Some(hash.into()),
            },
            LabelFilter {
                key: "backfill_unit".into(),
                value: Some(unit.id.clone()),
            },
        ],
        limit: 100,
        ..ListFilter::default()
    };
    let page = state.history().list(&filter).await?;
    let scoped = format!(":{key}");
    let Some(prior) = page.runs.into_iter().find(|r| {
        r.idempotency_key
            .as_deref()
            .is_some_and(|k| k == key || k.ends_with(&scoped))
    }) else {
        return Ok(PriorUnit::Unknown);
    };
    Ok(match prior.labels.get(LABEL_UNIT_END) {
        Some(end) if *end == unit_end_label(unit) => PriorUnit::Unknown,
        Some(_) => PriorUnit::Differs,
        None if zone.is_fixed()
            || !faucet_core::time::changed_since_2025b::overlaps(
                zone.name(),
                unit.start.timestamp(),
                unit.end.timestamp(),
            ) =>
        {
            PriorUnit::Covers(prior.run_id)
        }
        None => PriorUnit::Differs,
    })
}

fn unit_idempotency_key(hash: &str, generation: u32, unit: &str) -> String {
    match generation {
        0 => format!("backfill:{hash}:{unit}"),
        g => format!("backfill:{hash}:g{g}:{unit}"),
    }
}

/// One planned unit's submission outcome.
#[derive(Debug, Serialize)]
pub struct BackfillUnitRun {
    pub unit: String,
    pub start: String,
    pub end: String,
    /// `submitted` | `not_submitted` (queue full — re-POST to continue).
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `POST /v1/backfill` success body (202).
#[derive(Debug, Serialize)]
pub struct BackfillSubmitResponse {
    /// Stable range hash — the `backfill` label on every unit run.
    pub backfill: String,
    pub descriptor: String,
    pub planned: usize,
    pub submitted: usize,
    /// `true` when a unit was refused and the rest were not submitted: re-POST
    /// the same request with `resume: true` (the unit keys make that safe).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resume: bool,
    pub units: Vec<BackfillUnitRun>,
}

/// `POST /v1/backfill` → 202 with one tracked run per window unit.
pub async fn submit_backfill(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Json(req): Json<BackfillSubmitRequest>,
) -> Result<(StatusCode, Json<BackfillSubmitResponse>), ServeError> {
    // Nothing is admitted while the history is unreachable (#1050).
    crate::runtime::server::refuse_while_unavailable(&state)?;
    // A backfill is N runs; under `--require-approval run` each window is a
    // change request of its own, proposed through POST /v1/changes (#703).
    if state.requires_approval(crate::serve::changes::ChangeKind::Run) {
        return Err(ServeError::Forbidden(
            "this server requires an approved change request for runs (--require-approval run); \
             propose each backfill window as a `run` change through POST /v1/changes"
                .into(),
        ));
    }
    // A backfill fans out into one run per window unit, so a single completion
    // callback is ambiguous. Refuse it explicitly rather than dropping it: a
    // caller who set it would otherwise wait on a callback that never arrives.
    if req.callback.is_some() {
        return Err(ServeError::Unprocessable {
            message: "`callback` is not supported on /v1/backfill: this submits one run \
                      per window unit, so there is no single run for a completion callback \
                      to describe. Poll `GET /v1/runs?label=backfill:<hash>` for unit \
                      status, or submit the units individually via `POST /v1/runs` with a \
                      callback on each"
                .to_string(),
            details: None,
        });
    }

    crate::serve::history::labels::check_submitted(&req.labels, false).map_err(|message| {
        ServeError::Unprocessable {
            message,
            details: None,
        }
    })?;

    if req.resume && req.restart {
        return Err(ServeError::Unprocessable {
            message: "`resume` and `restart` are mutually exclusive".to_string(),
            details: None,
        });
    }

    // Validate the config loads/expands and gate the window scoping exactly
    // like the CLI: every root's source must reference a `${backfill.*}` /
    // `${now.*}` token or each unit would replay identical data.
    let loaded = crate::runtime::server::load(
        &state,
        &crate::runtime::Principal::caller(&state, actor.clone()),
        crate::runtime::server::Submission::new(&req.config, req.config_format.into()),
    )
    .await?;
    loaded.require_matrix()?;
    // A unit reads one window, so a `complete_for` cleanup would delete every
    // in-scope destination row outside it.
    let sweeping: Vec<&str> = loaded
        .nodes
        .iter()
        .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
        .filter(|n| n.cleanup_scope.is_some())
        .map(|n| n.id.as_str())
        .collect();
    if !sweeping.is_empty() {
        return Err(ServeError::Unprocessable {
            message: format!(
                "row(s) {} declare `complete_for` cleanup: a backfill unit reads one window, so \
                 the cleanup would delete every in-scope destination row outside it — remove \
                 `complete_for` from the config you backfill with",
                sweeping.join(", ")
            ),
            details: None,
        });
    }

    let spec = loaded.cfg.backfill.clone().unwrap_or_default();
    let tz = match req.timezone.as_deref().or(spec.timezone.as_deref()) {
        Some(name) => parse_timezone(name).map_err(|e| ServeError::BadConfig(e.to_string()))?,
        None => faucet_core::time::ChronoZone::UTC,
    };
    let window = match req.window.as_deref().or(spec.window.as_deref()) {
        Some(w) => Some(parse_window(w).map_err(|e| ServeError::BadConfig(e.to_string()))?),
        None => None,
    };
    let from = parse_boundary(&req.from, tz).map_err(|e| ServeError::BadConfig(e.to_string()))?;
    let to = parse_boundary(&req.to, tz).map_err(|e| ServeError::BadConfig(e.to_string()))?;
    let units = crate::backfill::plan::plan_windows(from, to, window, tz)
        .map_err(|e| ServeError::BadConfig(e.to_string()))?;
    let unscoped: Vec<&str> = loaded
        .nodes
        .iter()
        .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
        .filter(|n| {
            let source = n.source.config.to_string();
            !has_scoping_tokens(&source)
                || crate::backfill::spec::coarse_now_scope(&source, window).is_some()
        })
        .map(|n| n.id.as_str())
        .collect();
    if !unscoped.is_empty() {
        return Err(ServeError::BadConfig(format!(
            "root row(s) {} are not scoped to the backfill window — their source configs \
             reference no `${{backfill.start}}` / `${{backfill.end}}` / `${{now.*}}` token, \
             so every window would replay identical data (bookmark-positioned backfills \
             are CLI-only: `faucet backfill --from-bookmark`)",
            unscoped.join(", ")
        )));
    }
    if units.len() > 1
        && let Some((node, dest)) = loaded
            .nodes
            .iter()
            .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
            .find_map(|n| crate::backfill::spec::shared_unit_destination(n, window).map(|d| (n, d)))
    {
        let mut message =
            crate::backfill::spec::shared_destination_error(&node.id, &node.sink.kind, &dest);
        message
            .push_str(&crate::backfill::spec::coarse_scope_note(&dest, window).unwrap_or_default());
        return Err(ServeError::BadConfig(message));
    }
    if units.len() > 1
        && let Some((node, how)) = loaded
            .nodes
            .iter()
            .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
            .find_map(|n| {
                crate::backfill::spec::replacing_unit_destination(n, window).map(|h| (n, h))
            })
    {
        let mut message = crate::backfill::spec::replacing_destination_error(
            &node.id,
            &node.sink.kind,
            &how,
            units.len(),
        );
        message.push_str(
            &crate::backfill::spec::coarse_scope_note(&node.sink.config.to_string(), window)
                .unwrap_or_default(),
        );
        return Err(ServeError::BadConfig(message));
    }

    let base_name = req
        .name
        .clone()
        .or_else(|| loaded.cfg.name.clone())
        .unwrap_or_else(|| "pipeline".to_string());
    let descriptor = range_descriptor(from, to, window, &base_name);
    let hash = range_hash(&descriptor);

    let RangeGuard {
        generation,
        mut marker,
    } = guard_prior_range(&loaded, &req, &base_name, &hash, &descriptor, &units).await?;

    // Parse the RAW submitted document once; each unit rewrites a copy. The
    // raw body (not the default-merged config) is submitted so the runner's
    // own merge/validate path applies per unit.
    let doc: Value = crate::yaml::from_str(&req.config)
        .map_err(|e| ServeError::BadConfig(format!("config is not valid YAML/JSON: {e}")))?;

    crate::serve::audit::write(
        &state,
        &actor,
        "backfill.submit",
        None,
        Some(hash.clone()),
        "ok",
    )
    .await;

    let planned = units.len();
    let mut reports = Vec::with_capacity(planned);
    let mut submitted = 0usize;
    let mut stopped: Option<String> = None;
    // The refusal that stopped the range will be repeated by a re-POST.
    let mut permanent = false;
    for unit in units {
        if let Some(why) = &stopped {
            reports.push(BackfillUnitRun {
                unit: unit.id.clone(),
                start: unit.start.to_rfc3339(),
                end: unit.end.to_rfc3339(),
                status: "not_submitted".into(),
                run_id: None,
                error: Some(why.clone()),
            });
            continue;
        }
        let unit_name = unit_run_name(&base_name, &hash, &unit.id);
        let unit_doc = rewrite_unit_doc(&doc, &unit, &unit_name)
            .map_err(|e| ServeError::BadConfig(e.to_string()))?;
        let end = unit_end_label(&unit);
        let mut labels = req.labels.clone();
        labels.insert("backfill".into(), hash.clone());
        labels.insert("backfill_unit".into(), unit.id.clone());
        labels.insert(LABEL_UNIT_END.into(), end.clone());
        let key = unit_idempotency_key(&hash, generation, &unit.id);
        let submit = |key: String| {
            unit_request(
                &req,
                unit_doc.clone(),
                &unit_name,
                labels.clone(),
                &unit,
                key,
            )
        };
        let principal = crate::runtime::Principal::caller(&state, actor.clone());
        let send = |request: SubmitRequest| {
            crate::runtime::server::submit(
                &state,
                &principal,
                request,
                crate::runtime::server::Approval::Standing,
            )
        };
        let mut outcome = send(submit(key.clone())).await.and_then(|o| o.accepted());
        if matches!(&outcome, Err(ServeError::Conflict(m)) if m == IDEMPOTENCY_CONFLICT) {
            match prior_unit_run(&state, &hash, &key, &unit, tz.zone()).await? {
                PriorUnit::Covers(run_id) => {
                    reports.push(BackfillUnitRun {
                        unit: unit.id.clone(),
                        start: unit.start.to_rfc3339(),
                        end: unit.end.to_rfc3339(),
                        status: "submitted".into(),
                        run_id: Some(run_id),
                        error: None,
                    });
                    submitted += 1;
                    continue;
                }
                PriorUnit::Differs => {
                    outcome = send(submit(format!("{key}:{end}")))
                        .await
                        .and_then(|o| o.accepted());
                }
                PriorUnit::Unknown => {}
            }
        }
        match outcome {
            Ok(resp) => {
                if let Some((store, key, value)) = marker.take() {
                    store.put(&key, &value).await.map_err(|e| {
                        ServeError::Internal(format!(
                            "unit {} was submitted as run {} but recording the backfill \
                             range failed: {e}",
                            unit.id, resp.run_id
                        ))
                    })?;
                }
                submitted += 1;
                reports.push(BackfillUnitRun {
                    unit: unit.id.clone(),
                    start: unit.start.to_rfc3339(),
                    end: unit.end.to_rfc3339(),
                    status: "submitted".into(),
                    run_id: Some(resp.run_id),
                    error: None,
                });
            }
            Err(ServeError::QueueFull { .. }) => {
                // Deterministic idempotency keys make the whole request
                // re-POSTable: submitted units replay, the rest submit then.
                stopped = Some(QUEUE_FULL.to_string());
                reports.push(BackfillUnitRun {
                    unit: unit.id.clone(),
                    start: unit.start.to_rfc3339(),
                    end: unit.end.to_rfc3339(),
                    status: "not_submitted".into(),
                    run_id: None,
                    error: Some(QUEUE_FULL.into()),
                });
            }
            // Units already submitted keep their runs: a later refusal must not
            // turn the whole answer into a bare error that loses their ids.
            // The same deterministic keys make a re-POST resume the rest.
            Err(other) if submitted > 0 && resumable_refusal(&other) => {
                let transient = !matches!(other, ServeError::Unprocessable { .. });
                let why = if transient {
                    format!(
                        "{other} — re-POST the same request with `\"resume\": true` to continue"
                    )
                } else {
                    // A policy, budget or config refusal applies to this unit
                    // every time: a re-POST stops here again until it is fixed.
                    format!(
                        "{other} — this unit is refused until that is fixed; the units already \
                         submitted keep their runs"
                    )
                };
                permanent = !transient;
                stopped = Some(why.clone());
                reports.push(BackfillUnitRun {
                    unit: unit.id.clone(),
                    start: unit.start.to_rfc3339(),
                    end: unit.end.to_rfc3339(),
                    status: "not_submitted".into(),
                    run_id: None,
                    error: Some(why),
                });
            }
            Err(other) => return Err(other),
        }
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(BackfillSubmitResponse {
            backfill: hash,
            descriptor,
            planned,
            submitted,
            resume: stopped.is_some() && !permanent,
            units: reports,
        }),
    ))
}

/// A refusal after some units were submitted: the units already submitted stay
/// reported. A transient one (`resume: true` in the answer) clears on its own
/// and a re-POST resumes; a 422 is permanent until the caller fixes it, so the
/// answer does not invite a retry.
fn resumable_refusal(e: &ServeError) -> bool {
    matches!(
        e,
        ServeError::Draining
            | ServeError::Unavailable(_)
            | ServeError::TooManyRequests(_)
            | ServeError::Unprocessable { .. }
    )
}

const QUEUE_FULL: &str =
    "run queue full — re-POST the same request with `\"resume\": true` to continue";

/// The idempotency-key generation to submit with, and the range marker to
/// record once the first unit is accepted (a first request that submits
/// nothing leaves no marker behind; a `restart` records its marker up front).
struct RangeGuard {
    generation: u32,
    marker: Option<(std::sync::Arc<dyn faucet_core::StateStore>, String, Value)>,
}

/// Refuse a range that was submitted before unless the caller chose `resume`
/// or `restart` (audit #789 SERVE-13, the serve side of #321 H3). Without a
/// `state:` block no unit keeps a bookmark, so a re-run is always fresh and
/// nothing is recorded.
async fn guard_prior_range(
    loaded: &crate::serve::load::LoadedSubmission,
    req: &BackfillSubmitRequest,
    base_name: &str,
    hash: &str,
    descriptor: &str,
    units: &[crate::backfill::plan::BackfillUnit],
) -> Result<RangeGuard, ServeError> {
    let roots: Vec<&crate::expand::ExpandedNode> = loaded
        .nodes
        .iter()
        .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
        .collect();
    let Some(spec) = roots.iter().find_map(|n| n.state.as_ref()) else {
        return Ok(RangeGuard {
            generation: 0,
            marker: None,
        });
    };
    let internal = |e: crate::error::CliError| ServeError::Internal(e.to_string());
    let store = crate::state::build_state_store(spec)
        .await
        .map_err(internal)?;
    let key = submitted_range_key(base_name, hash);
    let prior = match store
        .get(&key)
        .await
        .map_err(|e| ServeError::Internal(e.to_string()))?
    {
        Some(v) => Some(
            serde_json::from_value::<SubmittedRange>(v)
                .map_err(|e| ServeError::Internal(format!("backfill range marker: {e}")))?,
        ),
        None => None,
    };
    let restart = prior.is_some() && req.restart;
    let generation = match prior {
        None => 0,
        Some(p) if req.resume => {
            return Ok(RangeGuard {
                generation: p.generation,
                marker: None,
            });
        }
        Some(p) if req.restart => {
            for node in &roots {
                let Some(node_spec) = node.state.as_ref() else {
                    continue;
                };
                let node_store = crate::state::build_state_store(node_spec)
                    .await
                    .map_err(internal)?;
                for unit in units {
                    let unit_name = unit_run_name(base_name, hash, &unit.id);
                    node_store
                        .delete(&crate::executor::build_state_key(
                            &unit_name, &node.id, None,
                        ))
                        .await
                        .map_err(|e| ServeError::Internal(e.to_string()))?;
                }
            }
            p.generation + 1
        }
        Some(p) => {
            return Err(ServeError::Conflict(format!(
                "this range was already backfilled (submitted {}); each unit would resume \
                 from its old bookmark and read nothing — pass `\"resume\": true` to continue \
                 that backfill or `\"restart\": true` to clear each unit's state and run it again",
                p.submitted_at.to_rfc3339()
            )));
        }
    };
    let marker = SubmittedRange {
        descriptor: descriptor.to_string(),
        submitted_at: chrono::Utc::now(),
        generation,
    };
    let value = serde_json::to_value(&marker)
        .map_err(|e| ServeError::Internal(format!("backfill range marker: {e}")))?;
    if restart {
        // The units' bookmarks are already gone, so the new generation is
        // recorded now: a restart that then submits nothing (queue full,
        // draining) must leave a `resume` on fresh idempotency keys, not on
        // the old runs' keys, which would replay them instead of re-running.
        store
            .put(&key, &value)
            .await
            .map_err(|e| ServeError::Internal(format!("backfill range marker: {e}")))?;
        return Ok(RangeGuard {
            generation,
            marker: None,
        });
    }
    Ok(RangeGuard {
        generation,
        marker: Some((store, key, value)),
    })
}

/// The run (and pipeline) name of one unit: the range hash keeps the units of
/// two overlapping ranges apart, so neither resumes the other's bookmark.
fn unit_run_name(base: &str, range_hash: &str, unit: &str) -> String {
    format!("{base}-backfill-{range_hash}-{unit}")
}

/// Rewrite the submitted document for one unit: substitute `${backfill.*}`
/// tokens across the whole document, namespace the pipeline `name` (so unit
/// state keys are `{name}-backfill-{range_hash}-{unit}::…`, never the live keys), and
/// force `delivery: at_least_once`. Pure.
fn rewrite_unit_doc(
    doc: &Value,
    unit: &crate::backfill::plan::BackfillUnit,
    unit_name: &str,
) -> crate::error::CliResult<String> {
    let mut d = doc.clone();
    substitute_unit_tokens(&mut d, unit)?;
    if let Some(map) = d.as_object_mut() {
        map.insert("name".into(), Value::String(unit_name.to_string()));
        map.insert("delivery".into(), Value::String("at_least_once".into()));
        // SLA and profiling baselines describe the forward sync; one window
        // is not a run of it.
        map.remove("sla");
        map.remove("profiling");
        if let Some(Value::Array(rows)) = map.get_mut("matrix") {
            for row in rows.iter_mut().filter_map(Value::as_object_mut) {
                row.remove("sla");
                row.remove("profiling");
            }
        }
    }
    crate::yaml::to_string(&d)
        .map_err(|e| crate::error::CliError::Internal(format!("unit config render: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A refusal that can clear leaves the submitted units reported (#1190,
    /// SERVE-API-L21); a permanent one is still an error.
    #[test]
    fn only_refusals_that_can_clear_leave_a_resumable_answer() {
        assert!(resumable_refusal(&ServeError::Draining));
        assert!(resumable_refusal(&ServeError::Unavailable("x".into())));
        assert!(resumable_refusal(&ServeError::TooManyRequests("x".into())));
        // Reported with the submitted ids, but never as a retry invitation.
        assert!(resumable_refusal(&ServeError::Unprocessable {
            message: "x".into(),
            details: None
        }));
        assert!(!resumable_refusal(&ServeError::Forbidden("x".into())));
        assert!(!resumable_refusal(&ServeError::NotFound));
        assert!(!resumable_refusal(&ServeError::Conflict("x".into())));
    }

    #[test]
    fn unit_names_differ_between_ranges() {
        let a = unit_run_name("orders", &range_hash("a"), "20260615T000000Z");
        let b = unit_run_name("orders", &range_hash("b"), "20260615T000000Z");
        assert_ne!(a, b);
        assert!(a.starts_with("orders-backfill-") && a.ends_with("-20260615T000000Z"));
    }

    #[test]
    fn rewrite_substitutes_namespaces_and_forces_at_least_once() {
        let utc: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let unit = crate::backfill::plan::BackfillUnit {
            id: "20260601T000000Z".into(),
            start: parse_boundary("2026-06-01T00:00:00Z", utc).unwrap(),
            end: parse_boundary("2026-06-02T00:00:00Z", utc).unwrap(),
        };
        let doc = json!({
            "version": 1,
            "name": "orders",
            "delivery": "exactly_once",
            "pipeline": {
                "source": {"type": "rest", "config": {"url": "https://x/o?s=${backfill.start}&e=${backfill.end}"}},
                "sink": {"type": "jsonl", "config": {"path": "./out-${backfill.start_date}.jsonl"}}
            }
        });
        let out = rewrite_unit_doc(&doc, &unit, "orders-backfill-20260601T000000Z").unwrap();
        let back: Value = crate::yaml::from_str(&out).unwrap();
        assert_eq!(back["name"], "orders-backfill-20260601T000000Z");
        assert_eq!(back["delivery"], "at_least_once");
        let url = back["pipeline"]["source"]["config"]["url"]
            .as_str()
            .unwrap();
        assert!(url.contains("s=2026-06-01T00:00:00+00:00"), "{url}");
        assert!(url.contains("e=2026-06-02T00:00:00+00:00"), "{url}");
        assert_eq!(
            back["pipeline"]["sink"]["config"]["path"],
            "./out-2026-06-01.jsonl"
        );
        // The rewritten document is itself a loadable pipeline config.
        crate::config::parse_with_extension(&out, "yaml").expect("unit doc parses");
    }

    #[test]
    fn rewrite_drops_sla_and_profiling_from_the_config_and_its_rows() {
        let utc: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let unit = crate::backfill::plan::BackfillUnit {
            id: "20260601T000000Z".into(),
            start: parse_boundary("2026-06-01T00:00:00Z", utc).unwrap(),
            end: parse_boundary("2026-06-02T00:00:00Z", utc).unwrap(),
        };
        let doc = json!({
            "version": 1,
            "name": "orders",
            "sla": {"min_rows_per_run": 100},
            "profiling": {"min_history": 2},
            "pipeline": {
                "source": {"type": "rest", "config": {"url": "https://x/o?s=${backfill.start}"}},
                "sink": {"type": "jsonl", "config": {"path": "./out.jsonl"}}
            },
            "matrix": [{"id": "a", "sla": {"min_rows_per_run": 5}, "profiling": {}}]
        });
        let out = rewrite_unit_doc(&doc, &unit, "u").unwrap();
        let back: Value = crate::yaml::from_str(&out).unwrap();
        assert!(back.get("sla").is_none() && back.get("profiling").is_none());
        assert!(back["matrix"][0].get("sla").is_none());
        assert!(back["matrix"][0].get("profiling").is_none());
        assert_eq!(back["matrix"][0]["id"], "a");
    }

    #[test]
    fn a_restart_generation_gives_every_unit_a_fresh_key() {
        assert_eq!(unit_idempotency_key("h", 0, "u"), "backfill:h:u");
        assert_eq!(unit_idempotency_key("h", 2, "u"), "backfill:h:g2:u");
        assert_eq!(
            submitted_range_key("orders", "h"),
            "orders::__serve_backfill__::h"
        );
        faucet_core::state::validate_state_key(&submitted_range_key("orders", "h")).unwrap();
    }

    #[test]
    fn rewrite_rejects_unknown_token() {
        let utc: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let unit = crate::backfill::plan::BackfillUnit {
            id: "u".into(),
            start: parse_boundary("2026-06-01", utc).unwrap(),
            end: parse_boundary("2026-06-02", utc).unwrap(),
        };
        let doc = json!({"pipeline": {"source": {"config": {"q": "${backfill.oops}"}}}});
        assert!(rewrite_unit_doc(&doc, &unit, "n").is_err());
    }

    /// Submit a unit exactly as a release before #1116 did: no end label.
    async fn old_release_unit(
        state: &ServerState,
        req: &BackfillSubmitRequest,
        unit: &crate::backfill::plan::BackfillUnit,
        hash: &str,
    ) -> Result<String, ServeError> {
        let doc: Value = crate::yaml::from_str(&req.config).unwrap();
        let name = unit_run_name("orders", hash, &unit.id);
        let config = rewrite_unit_doc(&doc, unit, &name).unwrap();
        let labels = BTreeMap::from([
            ("backfill".to_string(), hash.to_string()),
            ("backfill_unit".to_string(), unit.id.clone()),
        ]);
        let request = unit_request(
            req,
            config,
            &name,
            labels,
            unit,
            unit_idempotency_key(hash, 0, &unit.id),
        );
        crate::runtime::server::submit(
            state,
            &crate::runtime::Principal::caller(state, AuthContext::system("old-release")),
            request,
            crate::runtime::server::Approval::Standing,
        )
        .await
        .and_then(|o| o.accepted())
        .map(|r| r.run_id)
    }

    fn day_request(tz: &str, from: &str, to: &str) -> BackfillSubmitRequest {
        let out = std::env::temp_dir().join(format!("faucet-1116-{}", uuid::Uuid::new_v4()));
        serde_json::from_value(json!({
            "config": format!("version: 1\nname: orders\npipeline:\n  source:\n    type: rest\n    config:\n      url: \"http://127.0.0.1:9/o?s=${{backfill.start}}&e=${{backfill.end}}\"\n  sink:\n    type: jsonl\n    config:\n      path: \"{}/out-${{backfill.unit}}.jsonl\"\n", out.display()),
            "from": from,
            "to": to,
            "window": "1d",
            "timezone": tz,
        }))
        .unwrap()
    }

    fn planned(req: &BackfillSubmitRequest) -> (String, crate::backfill::plan::BackfillUnit) {
        let tz: faucet_core::time::ChronoZone = req.timezone.as_deref().unwrap().parse().unwrap();
        let from = parse_boundary(&req.from, tz).unwrap();
        let to = parse_boundary(&req.to, tz).unwrap();
        let window = parse_window(req.window.as_deref().unwrap()).unwrap();
        let units = crate::backfill::plan::plan_windows(from, to, Some(window), tz).unwrap();
        (
            range_hash(&range_descriptor(from, to, Some(window), "orders")),
            units[0].clone(),
        )
    }

    async fn post(
        state: &ServerState,
        req: BackfillSubmitRequest,
    ) -> Result<BackfillSubmitResponse, ServeError> {
        submit_backfill(
            State(state.clone()),
            Extension(AuthContext::system("test")),
            Json(req),
        )
        .await
        .map(|(_, Json(r))| r)
    }

    #[tokio::test]
    async fn a_legacy_unit_run_over_a_window_that_changed_is_run_again() {
        let state = crate::serve::test_support::test_state();
        let req = day_request("Africa/Casablanca", "2026-09-20", "2026-09-21");
        let (hash, unit) = planned(&req);
        assert_eq!(
            unit.end.with_timezone(&chrono::Utc).to_rfc3339(),
            "2026-09-21T00:00:00+00:00"
        );
        let legacy = old_release_unit(&state, &req, &unit, &hash).await.unwrap();
        let out = post(&state, req).await.unwrap();
        assert_eq!(out.backfill, hash);
        let run = out.units[0].run_id.clone().unwrap();
        assert_ne!(run, legacy, "the window that grew is read again");
        let rec = state.history().get(&run).await.unwrap().unwrap();
        assert_eq!(
            rec.idempotency_key.as_deref(),
            Some(format!("backfill:{hash}:20260919T230000Z:2026-09-21T00:00:00Z").as_str())
        );
        assert_eq!(rec.labels[LABEL_UNIT_END], "2026-09-21T00:00:00Z");
    }

    #[tokio::test]
    async fn a_legacy_unit_run_in_utc_is_reported_not_run_again() {
        let state = crate::serve::test_support::test_state();
        let req = day_request("UTC", "2026-06-01", "2026-06-02");
        let (hash, unit) = planned(&req);
        let legacy = old_release_unit(&state, &req, &unit, &hash).await.unwrap();
        let out = post(&state, req).await.unwrap();
        assert_eq!(out.units[0].run_id.as_deref(), Some(legacy.as_str()));
        assert_eq!(out.submitted, 1);
    }

    #[tokio::test]
    async fn an_older_replica_resuming_after_the_upgrade_gets_a_conflict() {
        let state = crate::serve::test_support::test_state();
        let req = day_request("UTC", "2026-06-01", "2026-06-03");
        let (hash, unit) = planned(&req);
        let out = post(&state, req.clone()).await.unwrap();
        assert_eq!(out.submitted, 2);
        let err = old_release_unit(&state, &req, &unit, &hash)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ServeError::Conflict(m) if m == IDEMPOTENCY_CONFLICT),
            "{err:?}"
        );
        let again = post(&state, req).await.unwrap();
        assert_eq!(
            again.units[0].run_id, out.units[0].run_id,
            "units already submitted stay"
        );
    }
}
